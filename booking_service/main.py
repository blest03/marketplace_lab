"""
Booking Service — Saga заявки на аренду.

Сценарий:
  поиск → заявка → проверка документов → депозит → подтверждение.

Саги (оркестрация в Booking + асинхронные шаги через RabbitMQ):
  1. Проверить объявление и зарезервировать его (REST → Listing Catalog).
  2. Проверить документы (REST → Document Service, Circuit Breaker).
  3. Запросить депозит (RabbitMQ → Payment/Deposit).
  4. Подтвердить заявку (deposit.completed) или компенсировать
     (deposit.failed / documents_rejected → booking.cancelled → Listing AVAILABLE).

Почему оркестрация: состояние заявки и компенсации проще контролировать
в одном месте; асинхронный депозит отделяет медленную платёжную операцию.
"""

import copy
import json
import logging
import os
import socket
import threading
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Dict, List, Optional

import grpc
import pika
import pybreaker
import requests
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Response
from fastapi.openapi.utils import get_openapi
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable
from pydantic import BaseModel, Field

import payment_pb2
import payment_pb2_grpc

from observability import (
    instrument_fastapi,
    inject,
    grpc_metadata,
    APPLICATIONS_CREATED,
    APPLICATIONS_CONFIRMED,
    APPLICATIONS_REJECTED,
    APPLICATIONS_CANCELLED,
    DEPOSITS_FAILED,
    CIRCUIT_STATE_CHANGES,
)

# ---------- Конфигурация ----------
CONSUL_URL = os.getenv("CONSUL_URL", "http://consul:8500")
CONSUL_REGISTER = f"{CONSUL_URL}/v1/agent/service/register"
CONSUL_DEREGISTER = f"{CONSUL_URL}/v1/agent/service/deregister"

SERVICE_ID = os.getenv("SERVICE_ID", "booking-1")
SERVICE_NAME = "booking-service"
PORT = int(os.getenv("PORT", "8000"))
HOST_IP = os.getenv("HOST_IP") or socket.gethostbyname(socket.gethostname())

LISTING_URL = os.getenv("LISTING_URL", "http://listing-1:8001")
DOCUMENT_URL = os.getenv("DOCUMENT_URL", "http://document:8000")
PAYMENT_GRPC_URL = os.getenv("PAYMENT_GRPC_URL", "payment:50051")
PAYMENT_GRPC_TIMEOUT = float(os.getenv("PAYMENT_GRPC_TIMEOUT", "2.0"))

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/%2F")
EXCHANGE = "rental_events"

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "booking-events")

DOCUMENT_TIMEOUT = float(os.getenv("DOCUMENT_TIMEOUT", "3.0"))
CB_FAIL_MAX = int(os.getenv("CB_FAIL_MAX", "3"))
CB_RESET_TIMEOUT = int(os.getenv("CB_RESET_TIMEOUT", "15"))
CB_SUCCESS_THRESHOLD = int(os.getenv("CB_SUCCESS_THRESHOLD", "1"))

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s [%(levelname)s] [booking] %(message)s")
log = logging.getLogger("booking")

# ---------- Состояние ----------
_apps_lock = threading.Lock()
applications_db: Dict[int, dict] = {}
_next_id = 2000

KAFKA_EVENTS = (
    "ApplicationSubmitted", "DocumentsVerified", "DocumentsRejected",
    "DocumentsPending", "DepositRequested", "BookingConfirmed",
    "BookingCancelled", "DepositFailed",
)


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _get_app(app_id: int) -> Optional[dict]:
    with _apps_lock:
        app = applications_db.get(app_id)
        return copy.deepcopy(app) if app else None


def _transition(app_id: int, status: str, step: str,
                details: str = "", **fields) -> Optional[dict]:
    with _apps_lock:
        app = applications_db.get(app_id)
        if app is None:
            return None
        app.update(fields)
        app["status"] = status
        app["sagaStep"] = step
        app["updatedAt"] = _now()
        app.setdefault("history", []).append({
            "at": app["updatedAt"], "step": step,
            "status": status, "details": details,
        })
        return copy.deepcopy(app)


def _history(app: dict, step: str, details: str = "") -> None:
    app.setdefault("history", []).append({
        "at": _now(), "step": step, "status": app.get("status"), "details": details,
    })


# ---------- Kafka producer ----------
producer: Optional[KafkaProducer] = None
_producer_lock = threading.Lock()


def get_producer() -> KafkaProducer:
    global producer
    with _producer_lock:
        if producer is None:
            last_err = None
            for attempt in range(30):
                try:
                    producer = KafkaProducer(
                        bootstrap_servers=KAFKA_BROKER,
                        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
                        acks="all",
                        retries=3,
                        api_version=(3, 7, 0),
                    )
                    log.info("Kafka producer connected to %s", KAFKA_BROKER)
                    break
                except NoBrokersAvailable as e:
                    last_err = e
                    log.warning("Kafka not ready (%d/30), retry in 2s", attempt + 1)
                    time.sleep(2)
            if producer is None:
                raise RuntimeError(f"Cannot connect to Kafka: {last_err}")
    return producer


def publish_kafka(event_type: str, app: dict, **extra) -> None:
    event = {
        "eventId": str(uuid.uuid4()),
        "eventType": event_type,
        "applicationId": str(app["id"]),
        "payload": {
            "tenantId": app["tenantId"], "listingId": app["listingId"],
            "listingTitle": app["listingTitle"], "city": app["city"],
            "monthlyRent": app["monthlyRent"], "depositAmount": app["depositAmount"],
            "status": app["status"], **extra,
        },
        "timestamp": _now(),
        "version": 1,
    }
    try:
        p = get_producer()
        p.send(KAFKA_TOPIC, key=str(app["id"]).encode("utf-8"), value=event)
        p.flush(timeout=5)
        log.info("Published %s application=%s → %s",
                 event_type, app["id"], KAFKA_TOPIC)
    except Exception as e:
        log.error("Kafka publish failed for application %s: %s", app["id"], e)


# ---------- RabbitMQ ----------
def _rabbit_params() -> pika.URLParameters:
    p = pika.URLParameters(RABBITMQ_URL)
    p.heartbeat = 0
    p.blocked_connection_timeout = 30
    return p


def publish_rabbit(routing_key: str, payload: dict) -> None:
    try:
        conn = pika.BlockingConnection(_rabbit_params())
        try:
            ch = conn.channel()
            ch.exchange_declare(exchange=EXCHANGE, exchange_type="topic", durable=True)
            ch.basic_publish(
                exchange=EXCHANGE, routing_key=routing_key,
                body=json.dumps(payload, ensure_ascii=False),
                properties=pika.BasicProperties(
                    delivery_mode=2, content_type="application/json",
                    headers=inject(),
                ),
            )
            log.info("Published %s application=%s", routing_key, payload.get("applicationId"))
        finally:
            conn.close()
    except Exception as e:
        log.error("Rabbit publish failed %s: %s", routing_key, e)


# ---------- Circuit Breaker: документооборот ----------
class CBListener(pybreaker.CircuitBreakerListener):
    def state_change(self, cb, old_state, new_state):
        log.warning("CircuitBreaker[%s]: %s -> %s",
                    cb.name, old_state.name, new_state.name)
        CIRCUIT_STATE_CHANGES.labels(
            service="booking-service", breaker=cb.name,
            state=new_state.name).inc()

    def failure(self, cb, exc):
        log.warning("CircuitBreaker[%s]: FAILURE %r; state=%s",
                    cb.name, exc, cb.current_state)

    def success(self, cb):
        log.info("CircuitBreaker[%s]: SUCCESS; state=%s",
                 cb.name, cb.current_state)


document_breaker = pybreaker.CircuitBreaker(
    fail_max=CB_FAIL_MAX,
    reset_timeout=CB_RESET_TIMEOUT,
    success_threshold=CB_SUCCESS_THRESHOLD,
    listeners=[CBListener()],
    name="document-service",
)

payment_breaker = pybreaker.CircuitBreaker(
    fail_max=5, reset_timeout=10, success_threshold=1,
    listeners=[CBListener()], name="payment-grpc",
)


def _call_document(app: dict, document_ids: List[str],
                   simulate_registry_failure: bool,
                   user_headers: dict) -> dict:
    r = requests.post(
        f"{DOCUMENT_URL}/check",
        json={
            "applicationId": str(app["id"]),
            "tenantId": app["tenantId"],
            "documentIds": document_ids,
            "simulateRegistryFailure": simulate_registry_failure,
        },
        headers={**user_headers, **inject()},
        timeout=DOCUMENT_TIMEOUT,
    )
    if r.status_code >= 500:
        raise requests.HTTPError(f"document service HTTP {r.status_code}")
    r.raise_for_status()
    return r.json()


def _call_payment_grpc(application_id: str, amount: float, simulate_failure: bool):
    with grpc.insecure_channel(PAYMENT_GRPC_URL) as channel:
        stub = payment_pb2_grpc.PaymentServiceStub(channel)
        req = payment_pb2.PaymentRequest(
            order_id=application_id, amount=amount,
            simulate_failure=simulate_failure,
        )
        return stub.CheckPaymentStatus(
            req, timeout=PAYMENT_GRPC_TIMEOUT, metadata=grpc_metadata())


# ---------- Синхронные вызовы Listing ----------
def _auth_headers(user: dict) -> dict:
    return {
        "X-User-Id": user["userId"],
        "X-User-Role": user["role"],
        **inject(),
    }


def _get_listing(listing_id: int, headers: dict) -> dict:
    r = requests.get(f"{LISTING_URL}/{listing_id}",
                     headers=headers, timeout=3)
    if r.status_code == 404:
        raise HTTPException(status_code=404, detail="Listing not found")
    r.raise_for_status()
    return r.json()["data"]


def _reserve_listing(listing_id: int, headers: dict) -> None:
    r = requests.post(f"{LISTING_URL}/{listing_id}/reserve",
                      headers=headers, timeout=3)
    if r.status_code == 409:
        raise HTTPException(status_code=409,
                            detail="Listing is already reserved or rented")
    if r.status_code >= 400:
        raise HTTPException(status_code=503,
                            detail=f"Listing service error: {r.status_code}")


def _release_listing(listing_id: int, headers: dict) -> None:
    try:
        requests.post(f"{LISTING_URL}/{listing_id}/release",
                      headers=headers, timeout=3)
    except requests.RequestException as e:
        log.warning("Listing release failed for %s: %s", listing_id, e)


# ---------- Компенсация ----------
def _compensate(app: dict, reason: str, user_headers: dict,
                status: str = "CANCELLED") -> dict:
    _release_listing(app["listingId"], user_headers)
    updated = _transition(app["id"], status, "COMPENSATED", reason,
                          cancelReason=reason)
    payload = {
        "applicationId": str(app["id"]), "listingId": app["listingId"],
        "tenantId": app["tenantId"], "reason": reason, "cancelledAt": _now(),
    }
    publish_rabbit("booking.cancelled", payload)
    if updated:
        publish_kafka("BookingCancelled", updated, reason=reason)
    return updated or app


def _start_deposit(app: dict, force_failure: bool) -> dict:
    updated = _transition(app["id"], "DEPOSIT_PENDING", "DEPOSIT_REQUESTED",
                          "Депозит отправлен в Payment/Deposit")
    publish_rabbit("deposit.requested", {
        "applicationId": str(app["id"]), "tenantId": app["tenantId"],
        "listingId": app["listingId"], "amount": app["depositAmount"],
        "forceFailure": force_failure, "requestedAt": _now(),
    })
    if updated:
        publish_kafka("DepositRequested", updated,
                      amount=app["depositAmount"], forceFailure=force_failure)
    return updated or app


def _check_documents_and_continue(app: dict, document_ids: List[str],
                                  simulate_registry_failure: bool,
                                  force_failure: bool,
                                  user: dict) -> tuple[dict, str]:
    """Возвращает (application, http_status)."""
    headers = _auth_headers(user)
    try:
        doc = document_breaker.call(
            _call_document, app, document_ids, simulate_registry_failure, headers)
    except pybreaker.CircuitBreakerError:
        log.warning("Document CircuitBreaker OPEN for application %s", app["id"])
        updated = _transition(
            app["id"], "DOCUMENTS_PENDING", "DOCUMENTS_PENDING",
            "Circuit Breaker OPEN: документооборот временно недоступен")
        if updated:
            publish_kafka("DocumentsPending", updated, reason="circuit_open")
        return updated or app, "202"
    except requests.RequestException as e:
        log.error("Document service unavailable for application %s: %s", app["id"], e)
        updated = _transition(
            app["id"], "DOCUMENTS_PENDING", "DOCUMENTS_PENDING",
            f"Документооборот недоступен: {type(e).__name__}")
        if updated:
            publish_kafka("DocumentsPending", updated, reason="unavailable")
        return updated or app, "202"

    decision = doc.get("decision")
    if decision == "VERIFIED":
        updated = _transition(
            app["id"], "DEPOSIT_PENDING", "DOCUMENTS_VERIFIED",
            f"Документы проверены, reference={doc.get('registryReference')}",
            documentDecision="VERIFIED", documentReason=None)
        if updated:
            publish_kafka("DocumentsVerified", updated,
                          registryReference=doc.get("registryReference"))
            return _start_deposit(updated, force_failure), "201"
        return app, "201"

    if decision == "REJECTED":
        reason = doc.get("reason") or "Документы отклонены"
        updated = _transition(
            app["id"], "REJECTED", "DOCUMENTS_REJECTED", reason,
            documentDecision="REJECTED", documentReason=reason)
        APPLICATIONS_REJECTED.labels(service="booking-service").inc()
        if updated:
            publish_kafka("DocumentsRejected", updated, reason=reason)
            updated = _compensate(updated, f"documents_rejected: {reason}",
                                  headers, status="REJECTED")
        return updated or app, "201"

    # decision == PENDING: внешний реестр недоступен, но цепь ещё не открыта
    reason = doc.get("reason") or "Проверка документов приостановлена"
    updated = _transition(app["id"], "DOCUMENTS_PENDING", "DOCUMENTS_PENDING",
                          reason, documentDecision="PENDING",
                          documentReason=reason)
    if updated:
        publish_kafka("DocumentsPending", updated, reason=reason)
    return updated or app, "202"


# ---------- RabbitMQ consumer: результаты депозита ----------
def _consume_loop() -> None:
    while True:
        try:
            conn = pika.BlockingConnection(_rabbit_params())
            ch = conn.channel()
            ch.exchange_declare(exchange=EXCHANGE, exchange_type="topic", durable=True)

            q_completed = ch.queue_declare(queue="booking_service.deposit_completed",
                                           durable=True).method.queue
            ch.queue_bind(exchange=EXCHANGE, queue=q_completed,
                          routing_key="deposit.completed")

            q_failed = ch.queue_declare(queue="booking_service.deposit_failed",
                                        durable=True).method.queue
            ch.queue_bind(exchange=EXCHANGE, queue=q_failed,
                          routing_key="deposit.failed")

            def on_completed(ch, method, properties, body):
                try:
                    ev = json.loads(body)
                    app_id = int(ev["applicationId"])
                except Exception as e:
                    log.error("Bad DepositCompleted: %s", e)
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
                    return
                app = _get_app(app_id)
                if app and app.get("status") == "DEPOSIT_PENDING":
                    updated = _transition(
                        app_id, "CONFIRMED", "CONFIRMED",
                        f"Депозит оплачен, transaction={ev.get('transactionId')}",
                        depositTransactionId=ev.get("transactionId"))
                    APPLICATIONS_CONFIRMED.labels(service="booking-service").inc()
                    if updated:
                        publish_rabbit("booking.confirmed", {
                            "applicationId": str(app_id),
                            "listingId": app["listingId"],
                            "tenantId": app["tenantId"],
                            "confirmedAt": _now(),
                        })
                        publish_kafka("BookingConfirmed", updated,
                                      transactionId=ev.get("transactionId"))
                    log.info("Application %s -> CONFIRMED", app_id)
                else:
                    log.info("DepositCompleted ignored for %s (status=%s)",
                             app_id, app.get("status") if app else None)
                ch.basic_ack(delivery_tag=method.delivery_tag)

            def on_failed(ch, method, properties, body):
                try:
                    ev = json.loads(body)
                    app_id = int(ev["applicationId"])
                except Exception as e:
                    log.error("Bad DepositFailed: %s", e)
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
                    return
                app = _get_app(app_id)
                if app and app.get("status") == "DEPOSIT_PENDING":
                    reason = ev.get("reason") or "deposit_failed"
                    DEPOSITS_FAILED.labels(service="booking-service").inc()
                    APPLICATIONS_CANCELLED.labels(service="booking-service").inc()
                    headers = {"X-User-Id": app["tenantId"],
                               "X-User-Role": "tenant", **inject()}
                    _compensate(app, f"deposit_failed: {reason}", headers)
                    if app:
                        publish_kafka("DepositFailed", app, reason=reason)
                    log.info("Application %s -> CANCELLED (deposit failed)", app_id)
                else:
                    log.info("DepositFailed ignored for %s (status=%s)",
                             app_id, app.get("status") if app else None)
                ch.basic_ack(delivery_tag=method.delivery_tag)

            ch.basic_qos(prefetch_count=1)
            ch.basic_consume(queue=q_completed, on_message_callback=on_completed)
            ch.basic_consume(queue=q_failed, on_message_callback=on_failed)
            log.info("Booking deposit consumer started")
            ch.start_consuming()
        except Exception as e:
            log.warning("Booking consumer error: %s; retry in 5s", e)
            time.sleep(5)


# ---------- Consul ----------
def consul_register_with_retry(payload: dict, retries: int = 15,
                               delay: float = 2.0) -> None:
    for attempt in range(1, retries + 1):
        try:
            if requests.put(CONSUL_REGISTER, json=payload,
                            timeout=3).status_code == 200:
                log.info("Registered in Consul as %s", SERVICE_ID)
                return
        except requests.RequestException as e:
            log.warning("Consul not ready (%d/%d): %s", attempt, retries, e)
        time.sleep(delay)
    raise RuntimeError("Failed to register in Consul after retries")


def consul_deregister() -> None:
    try:
        requests.put(f"{CONSUL_DEREGISTER}/{SERVICE_ID}", timeout=3)
    except requests.RequestException:
        pass


def build_consul_payload() -> dict:
    return {
        "ID": SERVICE_ID, "Name": SERVICE_NAME,
        "Address": HOST_IP, "Port": PORT,
        "Check": {"HTTP": f"http://{HOST_IP}:{PORT}/health",
                  "Interval": "5s", "Timeout": "2s",
                  "DeregisterCriticalServiceAfter": "30s"},
    }


@asynccontextmanager
async def lifespan(app: FastAPI):
    consul_register_with_retry(build_consul_payload())
    threading.Thread(target=_consume_loop, daemon=True).start()
    try:
        yield
    finally:
        consul_deregister()


app = FastAPI(
    title="Booking Service (Saga)",
    version="1.0.0",
    description=("Saga заявки на аренду: Listing → Document (CB) → "
                 "Deposit (RabbitMQ) → Confirmed/Compensated."),
    lifespan=lifespan,
    root_path="/api",
    docs_url="/docs",
    redoc_url="/redoc",
    openapi_url="/openapi.json",
)
instrument_fastapi(app, SERVICE_NAME)


def _custom_openapi():
    if app.openapi_schema:
        return app.openapi_schema
    schema = get_openapi(title=app.title, version=app.version,
                         description=app.description, routes=app.routes)
    schema.setdefault("components", {}).setdefault("securitySchemes", {})[
        "BearerAuth"] = {"type": "http", "scheme": "bearer", "bearerFormat": "JWT"}
    schema["security"] = [{"BearerAuth": []}]
    schema["servers"] = [{"url": "/api/applications"}]
    app.openapi_schema = schema
    return schema


app.openapi = _custom_openapi


class ApplicationIn(BaseModel):
    listingId: int = Field(..., ge=1)
    tenantId: Optional[str] = Field(None, description="По умолчанию — из JWT")
    documentIds: List[str] = Field(default_factory=lambda: ["passport", "income"])
    simulateRegistryFailure: bool = Field(
        False, description="Смоделировать недоступность внешнего реестра")
    forceFailure: bool = Field(
        False, description="Смоделировать отказ депозита (негативный сценарий)")


def require_tenant(
    x_user_id: Optional[str] = Header(None, alias="X-User-Id"),
    x_user_role: Optional[str] = Header(None, alias="X-User-Role"),
) -> dict:
    if not x_user_id or not x_user_role:
        raise HTTPException(status_code=401, detail="Missing gateway identity headers")
    if x_user_role not in ("tenant", "admin"):
        raise HTTPException(status_code=403,
                            detail="Forbidden: tenant or admin role required")
    return {"userId": x_user_id, "role": x_user_role}


@app.get("/", tags=["applications"])
def list_applications(
    tenantId: Optional[str] = Query(None),
    user: dict = Depends(require_tenant),
):
    target = tenantId or user["userId"]
    if user["role"] != "admin" and target != user["userId"]:
        raise HTTPException(status_code=403, detail="Forbidden")
    with _apps_lock:
        items = [copy.deepcopy(a) for a in applications_db.values()
                 if a["tenantId"] == target]
    items.sort(key=lambda a: a["id"], reverse=True)
    return {"tenantId": target, "count": len(items), "data": items}


@app.get("/{application_id:int}", tags=["applications"])
def get_application(application_id: int, user: dict = Depends(require_tenant)):
    app = _get_app(application_id)
    if app is None:
        raise HTTPException(status_code=404, detail="Application not found")
    if user["role"] != "admin" and app["tenantId"] != user["userId"]:
        raise HTTPException(status_code=403, detail="Forbidden")
    return {"data": app}


@app.get("/{application_id:int}/history", tags=["applications"])
def get_history(application_id: int, user: dict = Depends(require_tenant)):
    app = get_application(application_id, user)
    return {"applicationId": application_id, "history": app["data"].get("history", [])}


@app.post("/", status_code=201, tags=["applications"])
def create_application(body: ApplicationIn, response: Response,
                       user: dict = Depends(require_tenant)):
    tenant_id = body.tenantId or user["userId"]
    if user["role"] != "admin" and tenant_id != user["userId"]:
        raise HTTPException(status_code=403,
                            detail="Forbidden: cannot create application for another tenant")

    headers = _auth_headers(user)
    try:
        listing = _get_listing(body.listingId, headers)
        if listing.get("status") != "AVAILABLE":
            raise HTTPException(status_code=409,
                                detail=f"Listing is not available: {listing.get('status')}")
        _reserve_listing(body.listingId, headers)
    except requests.RequestException as e:
        raise HTTPException(status_code=503,
                            detail=f"Listing service unavailable: {type(e).__name__}")

    global _next_id
    with _apps_lock:
        app_id = _next_id
        _next_id += 1
        now = _now()
        app = {
            "id": app_id, "tenantId": tenant_id,
            "listingId": body.listingId,
            "listingTitle": listing.get("title"),
            "city": listing.get("city"),
            "address": listing.get("address"),
            "monthlyRent": float(listing.get("pricePerMonth", 0)),
            "depositAmount": float(listing.get("deposit", 0)),
            "status": "DOCUMENTS_CHECK", "sagaStep": "STARTED",
            "documentDecision": None, "documentReason": None,
            "depositTransactionId": None, "cancelReason": None,
            "createdAt": now, "updatedAt": now, "history": [],
        }
        _history(app, "APPLICATION_SUBMITTED",
                 f"Объявление {body.listingId} зарезервировано")
        applications_db[app_id] = app
        app_snapshot = copy.deepcopy(app)

    APPLICATIONS_CREATED.labels(service="booking-service").inc()
    publish_kafka("ApplicationSubmitted", app_snapshot)

    updated, http_status = _check_documents_and_continue(
        app_snapshot, body.documentIds, body.simulateRegistryFailure,
        body.forceFailure, user)
    response.status_code = int(http_status)
    return {"data": updated}


@app.post("/{application_id:int}/retry-documents", tags=["applications"])
def retry_documents(application_id: int, response: Response,
                    user: dict = Depends(require_tenant)):
    app = _get_app(application_id)
    if app is None:
        raise HTTPException(status_code=404, detail="Application not found")
    if user["role"] != "admin" and app["tenantId"] != user["userId"]:
        raise HTTPException(status_code=403, detail="Forbidden")
    if app["status"] != "DOCUMENTS_PENDING":
        raise HTTPException(status_code=409,
                            detail=f"Application status is {app['status']}")
    updated, http_status = _check_documents_and_continue(
        app, ["passport", "income"], False, False, user)
    response.status_code = int(http_status)
    return {"data": updated}


@app.post("/{application_id:int}/cancel", tags=["applications"])
def cancel_application(application_id: int, reason: str = Query("tenant_cancelled"),
                       user: dict = Depends(require_tenant)):
    app = _get_app(application_id)
    if app is None:
        raise HTTPException(status_code=404, detail="Application not found")
    if user["role"] != "admin" and app["tenantId"] != user["userId"]:
        raise HTTPException(status_code=403, detail="Forbidden")
    if app["status"] in ("CONFIRMED", "CANCELLED", "REJECTED"):
        raise HTTPException(status_code=409,
                            detail=f"Application already finished: {app['status']}")
    headers = _auth_headers(user)
    APPLICATIONS_CANCELLED.labels(service="booking-service").inc()
    updated = _compensate(app, reason, headers)
    return {"data": updated}


@app.get("/circuit/state", tags=["system"])
def circuit_state():
    return {
        "document": {
            "state": document_breaker.current_state.upper(),
            "fail_max": document_breaker.fail_max,
            "reset_timeout": document_breaker.reset_timeout,
            "success_threshold": document_breaker.success_threshold,
        },
        "payment": {
            "state": payment_breaker.current_state.upper(),
            "fail_max": payment_breaker.fail_max,
            "reset_timeout": payment_breaker.reset_timeout,
        },
    }


@app.post("/circuit/document/reset", tags=["system"])
def reset_document_circuit():
    try:
        document_breaker.close()
    except Exception as e:
        log.warning("Document circuit reset failed: %s", e)
    return {"state": document_breaker.current_state.upper(), "reset": True}


@app.get("/deposits/check/{application_id}", tags=["deposits"])
def check_deposit(application_id: int,
                  simulate_failure: bool = Query(False),
                  user: dict = Depends(require_tenant)):
    """Синхронная gRPC-проверка статуса депозита (демонстрация gRPC + CB)."""
    app = _get_app(application_id)
    if app is None:
        raise HTTPException(status_code=404, detail="Application not found")
    amount = float(app.get("depositAmount", 0))
    try:
        resp = payment_breaker.call(_call_payment_grpc, str(application_id),
                                    amount, simulate_failure)
        return {"applicationId": str(application_id), "amount": amount,
                "circuitState": payment_breaker.current_state.upper(),
                "fallback": False,
                "response": {"transactionId": resp.transaction_id,
                             "status": resp.status, "message": resp.message}}
    except pybreaker.CircuitBreakerError:
        return {"applicationId": str(application_id), "amount": amount,
                "circuitState": payment_breaker.current_state.upper(),
                "fallback": True,
                "response": {"transactionId": "fallback-tx",
                             "status": "PROCESSING",
                             "message": "Платёжная система временно недоступна"}}
    except grpc.RpcError as e:
        raise HTTPException(status_code=503, detail={
            "error": "payment_unavailable",
            "code": e.code().name if hasattr(e.code(), "name") else str(e.code()),
            "message": e.details(),
            "circuitState": payment_breaker.current_state.upper(),
        })


@app.get("/health", tags=["system"])
def health():
    with _apps_lock:
        by_status: Dict[str, int] = {}
        for a in applications_db.values():
            by_status[a["status"]] = by_status.get(a["status"], 0) + 1
        return {"status": "ok", "service": SERVICE_ID,
                "applications": len(applications_db),
                "byStatus": by_status,
                "documentCircuit": document_breaker.current_state.upper()}
