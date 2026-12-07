"""
Analytics Service — CQRS read-модель для бизнес-аналитики.

Подписывается на Kafka:
  * listing-events   — каталог объявлений;
  * booking-events   — события Saga заявки;
  * booking-es-events — события Event Store (демонстрация Event Sourcing).

Считает:
  * количество объявлений и распределение по статусам;
  * воронку заявок: submitted → documents → deposit → confirmed/cancelled;
  * сумму запрошенных и оплаченных депозитов, число отказов;
  * счётчики по типам событий.

Идемпотентность: дедупликация по eventId. Состояние — in-memory; при
рестарте проекция пересобирается из Kafka (earliest).
"""

import os
import json
import socket
import uuid
import time
import threading
import logging
from typing import Dict, Set
from contextlib import asynccontextmanager

import requests
from fastapi import FastAPI
from fastapi.openapi.utils import get_openapi
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

from observability import instrument_fastapi

CONSUL_URL = os.getenv("CONSUL_URL", "http://consul:8500")
CONSUL_REGISTER = f"{CONSUL_URL}/v1/agent/service/register"
CONSUL_DEREGISTER = f"{CONSUL_URL}/v1/agent/service/deregister"

SERVICE_ID = os.getenv("SERVICE_ID", "analytics-1")
SERVICE_NAME = "analytics-service"
PORT = int(os.getenv("PORT", "8000"))
HOST_IP = os.getenv("HOST_IP") or socket.gethostbyname(socket.gethostname())

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
KAFKA_TOPICS = [t.strip() for t in os.getenv(
    "KAFKA_TOPICS", "listing-events,booking-events,booking-es-events").split(",")
    if t.strip()]

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s [%(levelname)s] [analytics] %(message)s")
log = logging.getLogger("analytics")

_lock = threading.Lock()
_stats = {
    "listings": {},              # listingId -> status
    "applications": {},          # applicationId -> status
    "total_deposit_requested": 0.0,
    "total_deposit_paid": 0.0,
    "deposit_failures": 0,
    "es_applications": 0,
    "es_payments": 0,
    "processed_event_ids": set(),
    "event_type_counts": {},
}


def handle_listing(event: dict) -> None:
    et = event["eventType"]
    lid = str(event.get("listingId"))
    listing = (event.get("payload") or {}).get("listing") or {}
    if et in ("ListingCreated", "ListingUpdated"):
        _stats["listings"][lid] = listing.get("status", "AVAILABLE")
    elif et == "ListingDeleted":
        _stats["listings"].pop(lid, None)


def handle_booking(event: dict) -> None:
    et = event["eventType"]
    aid = str(event.get("applicationId"))
    p = event.get("payload") or {}
    if et == "ApplicationSubmitted":
        _stats["applications"][aid] = "SUBMITTED"
    elif et == "DocumentsVerified":
        _stats["applications"][aid] = "DOCUMENTS_VERIFIED"
    elif et == "DocumentsRejected":
        _stats["applications"][aid] = "REJECTED"
    elif et == "DocumentsPending":
        _stats["applications"][aid] = "DOCUMENTS_PENDING"
    elif et == "DepositRequested":
        _stats["applications"][aid] = "DEPOSIT_PENDING"
        _stats["total_deposit_requested"] += float(p.get("amount", 0))
    elif et == "BookingConfirmed":
        _stats["applications"][aid] = "CONFIRMED"
        _stats["total_deposit_paid"] += float(p.get("depositAmount", 0))
    elif et == "BookingCancelled":
        _stats["applications"][aid] = "CANCELLED"
    elif et == "DepositFailed":
        _stats["deposit_failures"] += 1


def handle_es(event: dict) -> None:
    et = event["eventType"]
    if et == "ApplicationCreated":
        _stats["es_applications"] += 1
    elif et == "ApplicationPaid":
        _stats["es_payments"] += 1


def handle_event(event: dict, topic: str = "") -> None:
    with _lock:
        eid = event.get("eventId")
        if eid and eid in _stats["processed_event_ids"]:
            return
        if eid:
            _stats["processed_event_ids"].add(eid)

        et = event.get("eventType", "Unknown")
        _stats["event_type_counts"][et] = _stats["event_type_counts"].get(et, 0) + 1

        if topic == "listing-events" or et.startswith("Listing"):
            handle_listing(event)
        elif topic == "booking-es-events":
            handle_es(event)
        elif et.startswith("Application") or et.startswith("Documents") \
                or et.startswith("Deposit") or et.startswith("Booking"):
            handle_booking(event)

        log.info("Processed %s from %s (events total=%d)",
                 et, topic or "-", len(_stats["processed_event_ids"]))


def consumer_loop() -> None:
    while True:
        try:
            consumer = KafkaConsumer(
                *KAFKA_TOPICS,
                bootstrap_servers=KAFKA_BROKER,
                group_id=f"analytics-{uuid.uuid4()}",
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                api_version=(3, 7, 0),
            )
            log.info("Analytics consumer started (topics=%s)", KAFKA_TOPICS)
            for msg in consumer:
                try:
                    handle_event(msg.value, msg.topic)
                except Exception as e:
                    log.error("Analytics handler error: %s", e)
        except NoBrokersAvailable:
            log.warning("Kafka not ready, retry in 3s")
            time.sleep(3)
        except Exception as e:
            log.warning("Analytics consumer error: %s; retry in 3s", e)
            time.sleep(3)


def consul_register() -> None:
    payload = {
        "ID": SERVICE_ID, "Name": SERVICE_NAME,
        "Address": HOST_IP, "Port": PORT,
        "Check": {"HTTP": f"http://{HOST_IP}:{PORT}/health",
                  "Interval": "5s", "Timeout": "2s",
                  "DeregisterCriticalServiceAfter": "30s"},
    }
    for _ in range(15):
        try:
            if requests.put(CONSUL_REGISTER, json=payload, timeout=3).status_code == 200:
                log.info("Registered in Consul as %s", SERVICE_ID)
                return
        except requests.RequestException:
            pass
        time.sleep(2)
    log.warning("Consul registration failed — continuing anyway")


@asynccontextmanager
async def lifespan(app: FastAPI):
    consul_register()
    threading.Thread(target=consumer_loop, daemon=True).start()
    try:
        yield
    finally:
        try:
            requests.put(f"{CONSUL_DEREGISTER}/{SERVICE_ID}", timeout=3)
        except Exception:
            pass


app = FastAPI(
    title="Analytics Service (CQRS read model)",
    version="1.0.0",
    description="Агрегаты по listing-events, booking-events и booking-es-events.",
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
    schema["servers"] = [{"url": "/api/analytics"}]
    app.openapi_schema = schema
    return schema


app.openapi = _custom_openapi


@app.get("/summary", tags=["analytics"])
def summary():
    with _lock:
        listings_by_status: Dict[str, int] = {}
        for status in _stats["listings"].values():
            listings_by_status[status] = listings_by_status.get(status, 0) + 1

        applications_by_status: Dict[str, int] = {}
        for status in _stats["applications"].values():
            applications_by_status[status] = applications_by_status.get(status, 0) + 1

        return {
            "totalListings": len(_stats["listings"]),
            "availableListings": listings_by_status.get("AVAILABLE", 0),
            "listingsByStatus": listings_by_status,
            "totalApplications": len(_stats["applications"]),
            "applicationsByStatus": applications_by_status,
            "confirmedApplications": applications_by_status.get("CONFIRMED", 0),
            "cancelledApplications": applications_by_status.get("CANCELLED", 0),
            "rejectedApplications": applications_by_status.get("REJECTED", 0),
            "totalDepositRequested": round(_stats["total_deposit_requested"], 2),
            "totalDepositPaid": round(_stats["total_deposit_paid"], 2),
            "depositFailures": _stats["deposit_failures"],
            "esApplications": _stats["es_applications"],
            "esPayments": _stats["es_payments"],
            "eventTypeCounts": dict(_stats["event_type_counts"]),
            "processedEvents": len(_stats["processed_event_ids"]),
        }


@app.get("/health", tags=["system"])
def health():
    with _lock:
        return {
            "status": "ok", "service": SERVICE_ID,
            "topics": KAFKA_TOPICS,
            "processed_events": len(_stats["processed_event_ids"]),
            "listings": len(_stats["listings"]),
            "applications": len(_stats["applications"]),
        }
