"""
Order Service
  ЛР4: Saga (хореография) через RabbitMQ.
  ЛР5: gRPC-клиент к Payment через Circuit Breaker (pybreaker).

Circuit Breaker:
  fail_max=5          — 5 подряд ошибок → OPEN
  reset_timeout=10    — через 10с OPEN → HALF-OPEN
  success_threshold=1 — 1 успех в HALF-OPEN → CLOSED
  timeout gRPC-вызова — 2.0с

Fallback (при OPEN): HTTP 200, status=PROCESSING, transactionId=fallback-tx.
"""

import os
import socket
import time
import json
import logging
import threading
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Dict, List, Optional

import pika
import requests
import grpc
import pybreaker
from fastapi import FastAPI, HTTPException, Query, Header, Depends
from pydantic import BaseModel, Field

import payment_pb2
import payment_pb2_grpc

from observability import (
    instrument_fastapi,
    amqp_headers,
    grpc_metadata,
    ORDERS_CREATED,
    ORDERS_CANCELLED,
)

# ---------- Consul ----------
CONSUL_URL = os.getenv("CONSUL_URL", "http://consul:8500")
CONSUL_REGISTER = f"{CONSUL_URL}/v1/agent/service/register"
CONSUL_DEREGISTER = f"{CONSUL_URL}/v1/agent/service/deregister"

SERVICE_ID = os.getenv("SERVICE_ID", "order-1")
SERVICE_NAME = "order-service"
PORT = int(os.getenv("PORT", "8000"))
HOST_IP = os.getenv("HOST_IP") or socket.gethostbyname(socket.gethostname())

# ---------- RabbitMQ ----------
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/%2F")
EXCHANGE = "marketplace_events"

# ---------- gRPC / CB ----------
PAYMENT_GRPC_URL    = os.getenv("PAYMENT_GRPC_URL", "payment:50051")
PAYMENT_GRPC_TIMEOUT = float(os.getenv("PAYMENT_GRPC_TIMEOUT", "2.0"))
CB_FAIL_MAX          = int(os.getenv("CB_FAIL_MAX", "5"))
CB_RESET_TIMEOUT     = int(os.getenv("CB_RESET_TIMEOUT", "10"))
CB_SUCCESS_THRESHOLD = int(os.getenv("CB_SUCCESS_THRESHOLD", "1"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(SERVICE_ID)

# ---------- In-memory заказы ----------
orders_db: Dict[int, dict] = {
    101: {"id": 101, "userId": "123", "createdAt": "2024-01-01T10:00:00Z",
          "status": "CONFIRMED", "totalAmount": 3150.0,
          "items": [{"productId": 1, "quantity": 2}, {"productId": 3, "quantity": 1}]},
    102: {"id": 102, "userId": "123", "createdAt": "2024-01-05T14:30:00Z",
          "status": "CONFIRMED", "totalAmount": 2200.0,
          "items": [{"productId": 1, "quantity": 1}, {"productId": 5, "quantity": 2}]},
    103: {"id": 103, "userId": "123", "createdAt": "2024-01-10T09:15:00Z",
          "status": "CONFIRMED", "totalAmount": 800.0,
          "items": [{"productId": 2, "quantity": 1}]},
    104: {"id": 104, "userId": "456", "createdAt": "2024-01-03T11:00:00Z",
          "status": "CONFIRMED", "totalAmount": 120.0,
          "items": [{"productId": 4, "quantity": 1}, {"productId": 6, "quantity": 1}]},
    105: {"id": 105, "userId": "789", "createdAt": "2024-01-07T16:45:00Z",
          "status": "CONFIRMED", "totalAmount": 970.0,
          "items": [{"productId": 7, "quantity": 1}, {"productId": 8, "quantity": 3},
                    {"productId": 10, "quantity": 1}]},
}


# ---------- Consul helpers ----------

def consul_register_with_retry(payload: dict, retries: int = 15, delay: float = 2.0) -> None:
    for attempt in range(1, retries + 1):
        try:
            r = requests.put(CONSUL_REGISTER, json=payload, timeout=3)
            if r.status_code == 200:
                log.info("Registered in Consul as %s", SERVICE_ID)
                return
        except requests.RequestException as e:
            log.warning("Consul not ready (%d/%d): %s", attempt, retries, e)
        time.sleep(delay)
    raise RuntimeError("Failed to register in Consul after retries")


def consul_deregister() -> None:
    try:
        requests.put(f"{CONSUL_DEREGISTER}/{SERVICE_ID}", timeout=3)
        log.info("Deregistered from Consul: %s", SERVICE_ID)
    except requests.RequestException as e:
        log.warning("Consul deregister failed: %s", e)


def build_consul_payload() -> dict:
    return {
        "ID": SERVICE_ID, "Name": SERVICE_NAME,
        "Address": HOST_IP, "Port": PORT,
        "Check": {"HTTP": f"http://{HOST_IP}:{PORT}/health",
                  "Interval": "5s", "Timeout": "2s",
                  "DeregisterCriticalServiceAfter": "30s"},
    }


# ---------- RabbitMQ helpers (ЛР4) ----------

def _params() -> pika.URLParameters:
    p = pika.URLParameters(RABBITMQ_URL)
    p.heartbeat = 0
    p.blocked_connection_timeout = 30
    return p


_pub_lock = threading.Lock()


def publish_event(routing_key: str, payload: dict) -> None:
    with _pub_lock:
        conn = pika.BlockingConnection(_params())
        try:
            ch = conn.channel()
            ch.exchange_declare(exchange=EXCHANGE, exchange_type="topic", durable=True)
            ch.basic_publish(
                exchange=EXCHANGE, routing_key=routing_key,
                body=json.dumps(payload),
                properties=pika.BasicProperties(delivery_mode=2,
                                                content_type="application/json",
                                                headers=amqp_headers()),
            )
        finally:
            try: conn.close()
            except Exception: pass


def _consume_loop() -> None:
    while True:
        try:
            conn = pika.BlockingConnection(_params())
            ch = conn.channel()
            ch.exchange_declare(exchange=EXCHANGE, exchange_type="topic", durable=True)

            q_completed = ch.queue_declare(queue="order_service.payment_completed",
                                           durable=True).method.queue
            ch.queue_bind(exchange=EXCHANGE, queue=q_completed,
                          routing_key="payment.completed")
            q_failed = ch.queue_declare(queue="order_service.payment_failed",
                                        durable=True).method.queue
            ch.queue_bind(exchange=EXCHANGE, queue=q_failed,
                          routing_key="payment.failed")

            def on_completed(ch, method, properties, body):
                try:
                    ev = json.loads(body); oid = int(ev["orderId"])
                except Exception as e:
                    log.error("Bad PaymentCompleted: %s", e)
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False); return
                log.info("Received PaymentCompleted orderId=%s transactionId=%s",
                         oid, ev.get("transactionId"))
                order = orders_db.get(oid)
                if order and order.get("status") == "PENDING":
                    order["status"] = "CONFIRMED"
                    log.info("Order %s -> CONFIRMED", oid)
                else:
                    log.info("Order %s ignored (status=%s) — idempotency",
                             oid, order.get("status") if order else None)
                ch.basic_ack(delivery_tag=method.delivery_tag)

            def on_failed(ch, method, properties, body):
                try:
                    ev = json.loads(body); oid = int(ev["orderId"])
                except Exception as e:
                    log.error("Bad PaymentFailed: %s", e)
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False); return
                log.info("Received PaymentFailed orderId=%s reason=%s", oid, ev.get("reason"))
                order = orders_db.get(oid)
                if order and order.get("status") == "PENDING":
                    order["status"] = "CANCELLED"
                    ORDERS_CANCELLED.labels(service="order-service").inc()
                    log.info("Order %s -> CANCELLED (compensation)", oid)
                    cancel_ev = {"orderId": str(oid), "userId": order["userId"],
                                 "reason": ev.get("reason"),
                                 "cancelledAt": datetime.now(timezone.utc)
                                 .strftime("%Y-%m-%dT%H:%M:%SZ")}
                    try:
                        ch.basic_publish(
                            exchange=EXCHANGE, routing_key="order.cancelled",
                            body=json.dumps(cancel_ev),
                            properties=pika.BasicProperties(delivery_mode=2,
                                                            content_type="application/json"))
                        log.info("Published OrderCancelled orderId=%s", oid)
                    except Exception as e:
                        log.error("Failed to publish OrderCancelled: %s", e)
                else:
                    log.info("Order %s ignored (status=%s) — idempotency",
                             oid, order.get("status") if order else None)
                ch.basic_ack(delivery_tag=method.delivery_tag)

            ch.basic_qos(prefetch_count=1)
            ch.basic_consume(queue=q_completed, on_message_callback=on_completed)
            ch.basic_consume(queue=q_failed, on_message_callback=on_failed)
            log.info("Order consumer started (queues: %s, %s)", q_completed, q_failed)
            ch.start_consuming()
        except Exception as e:
            log.warning("Consumer error: %s; retry in 5s", e)
            time.sleep(5)


# ---------- Circuit Breaker (ЛР5) ----------

class CBListener(pybreaker.CircuitBreakerListener):
    def state_change(self, cb, old_state, new_state):
        log.warning("CircuitBreaker[%s]: %s -> %s",
                    cb.name, old_state.name, new_state.name)

    def failure(self, cb, exc):
        log.warning("CircuitBreaker[%s]: FAILURE %r; state=%s",
                    cb.name, exc, cb.current_state)

    def success(self, cb):
        log.info("CircuitBreaker[%s]: SUCCESS; state=%s",
                 cb.name, cb.current_state)


payment_breaker = pybreaker.CircuitBreaker(
    fail_max=CB_FAIL_MAX,
    reset_timeout=CB_RESET_TIMEOUT,
    success_threshold=CB_SUCCESS_THRESHOLD,
    listeners=[CBListener()],
    name="payment-grpc",
)


def _grpc_call(order_id: str, amount: float, simulate_failure: bool):
    """Один gRPC-вызов Payment.CheckPaymentStatus."""
    with grpc.insecure_channel(PAYMENT_GRPC_URL) as channel:
        stub = payment_pb2_grpc.PaymentServiceStub(channel)
        req = payment_pb2.PaymentRequest(
            order_id=order_id, amount=amount, simulate_failure=simulate_failure)
        return stub.CheckPaymentStatus(
            req, timeout=PAYMENT_GRPC_TIMEOUT, metadata=grpc_metadata()
        )


def _fallback(order_id: str, amount: float):
    return {
        "orderId": order_id,
        "amount": amount,
        "circuitState": payment_breaker.current_state.upper(),
        "fallback": True,
        "response": {
            "transactionId": "fallback-tx",
            "status": "PROCESSING",
            "message": "Платёжная система временно недоступна, попробуйте позже",
        },
    }


# ---------- FastAPI ----------

@asynccontextmanager
async def lifespan(app: FastAPI):
    consul_register_with_retry(build_consul_payload())
    threading.Thread(target=_consume_loop, daemon=True).start()
    try:
        yield
    finally:
        consul_deregister()


app = FastAPI(
    title="Order Service",
    version="3.0.0",
    description=("ЛР4: Saga (хореография) через RabbitMQ. "
                 "ЛР5: gRPC-клиент к Payment через Circuit Breaker "
                 "(pybreaker, fail_max=5, reset_timeout=10с)."),
    lifespan=lifespan,
    root_path="/api/orders",
)
instrument_fastapi(app, "order-service")


class OrderItemIn(BaseModel):
    productId: int = Field(..., description="ID товара из Catalog")
    quantity: int = Field(..., ge=1, description="Количество")


class OrderIn(BaseModel):
    userId: str = Field(..., min_length=1, description="ID пользователя")
    items: List[OrderItemIn] = Field(..., description="Позиции заказа")
    totalAmount: float = Field(..., description="Сумма заказа")
    forceFailure: bool = Field(False, description="Детерминированно провалить оплату")


# ---------- RBAC (ЛР7) ----------
def require_authenticated_user(
    x_user_id: Optional[str] = Header(None, alias="X-User-Id"),
    x_user_role: Optional[str] = Header(None, alias="X-User-Role"),
) -> dict:
    """
    Создавать заказы может любая авторизованная роль (user или admin).

    JWT не проверяется: его валидирует API Gateway и передаёт
    X-User-Id / X-User-Role. Заголовки приходят только из внутренней сети.
    """
    if not x_user_id or not x_user_role:
        raise HTTPException(status_code=401, detail="Missing gateway identity headers")
    if x_user_role not in ("user", "admin"):
        raise HTTPException(status_code=403, detail="Forbidden: unknown role")
    return {"userId": x_user_id, "role": x_user_role}


@app.get("/health", tags=["system"])
def health_check():
    return {"status": "ok", "service": SERVICE_ID}


@app.get("/orders", tags=["orders"])
def list_orders(userId: str = Query(..., description="ID пользователя")):
    user_orders = sorted((o for o in orders_db.values() if o["userId"] == userId),
                         key=lambda o: o["createdAt"])
    return {"userId": userId, "count": len(user_orders), "data": user_orders}


@app.get("/orders/{order_id}", tags=["orders"])
def get_order(order_id: int):
    if order_id not in orders_db:
        raise HTTPException(status_code=404, detail="Order not found")
    return {"data": orders_db[order_id]}


@app.post("/orders", status_code=201, tags=["orders"])
def create_order(order: OrderIn, user: dict = Depends(require_authenticated_user)):
    # Пользователь может создать заказ только от своего имени;
    # admin вправе создать заказ для любого userId.
    if user["role"] != "admin" and order.userId != user["userId"]:
        raise HTTPException(
            status_code=403,
            detail="Forbidden: cannot create an order for another user",
        )

    new_id = (max(orders_db.keys()) + 1) if orders_db else 1001
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    new_order = {
        "id": new_id, "userId": order.userId, "createdAt": now,
        "status": "PENDING", "totalAmount": order.totalAmount,
        "items": [{"productId": it.productId, "quantity": it.quantity}
                  for it in order.items],
    }
    orders_db[new_id] = new_order
    ORDERS_CREATED.labels(service="order-service").inc()
    event = {"orderId": str(new_id), "userId": order.userId,
             "items": new_order["items"], "totalAmount": order.totalAmount,
             "forceFailure": order.forceFailure, "createdAt": now}
    try:
        publish_event("order.created", event)
        log.info("Published OrderCreated orderId=%s", new_id)
    except Exception as e:
        log.error("Failed to publish OrderCreated orderId=%s: %s", new_id, e)
    return {"data": new_order}


@app.get("/check-payment/{order_id}", tags=["payments"])
def check_payment(
    order_id: int,
    simulate_failure: bool = Query(False, description="Имитировать сбой Payment"),
    amount: Optional[float] = Query(None, description="Сумма; иначе — из заказа"),
):
    """
    Проверить статус платежа через gRPC + Circuit Breaker.

    * CB CLOSED + Payment OK     → 200, status=SUCCESS, fallback=false
    * CB CLOSED + Payment FAIL   → 503 (CB фиксирует failure и копит счётчик)
    * CB OPEN                    → 200, fallback=true, status=PROCESSING
    """
    order = orders_db.get(order_id)
    actual_amount = amount if amount is not None else (order["totalAmount"] if order else 0.0)

    try:
        resp = payment_breaker.call(_grpc_call, str(order_id), actual_amount, simulate_failure)
        return {
            "orderId": str(order_id),
            "amount": actual_amount,
            "circuitState": payment_breaker.current_state.upper(),
            "fallback": False,
            "response": {
                "transactionId": resp.transaction_id,
                "status": resp.status,
                "message": resp.message,
            },
        }
    except pybreaker.CircuitBreakerError:
        log.warning("CircuitBreaker OPEN — returning fallback for order %s", order_id)
        return _fallback(str(order_id), actual_amount)
    except grpc.RpcError as e:
        log.error("gRPC error on order %s: %s %s", order_id, e.code(), e.details())
        raise HTTPException(
            status_code=503,
            detail={
                "error": "payment_unavailable",
                "code": e.code().name if hasattr(e.code(), "name") else str(e.code()),
                "message": e.details(),
                "circuitState": payment_breaker.current_state.upper(),
            },
        )


@app.get("/circuit/state", tags=["system"])
def circuit_state():
    return {
        "name": payment_breaker.name,
        "state": payment_breaker.current_state.upper(),
        "fail_max": payment_breaker.fail_max,
        "reset_timeout": payment_breaker.reset_timeout,
        "success_threshold": payment_breaker.success_threshold,
    }