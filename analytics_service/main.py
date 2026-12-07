"""
Analytics Service (ЛР6).

Подписывается на Kafka topic orders-events и агрегирует статистику:
  - общее количество заказов;
  - сумма всех оплаченных заказов;
  - количество заказов по текущим статусам;
  - средняя сумма заказа;
  - счётчики по типам событий.

GET /analytics/summary отдаёт агрегаты.

Идемпотентность: дедупликация по eventId (set). Это спасает от повторной
обработки при пересборке consumer group с earliest.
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
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

from observability import instrument_fastapi

CONSUL_URL        = os.getenv("CONSUL_URL", "http://consul:8500")
CONSUL_REGISTER   = f"{CONSUL_URL}/v1/agent/service/register"
CONSUL_DEREGISTER = f"{CONSUL_URL}/v1/agent/service/deregister"

SERVICE_ID   = os.getenv("SERVICE_ID", "analytics-1")
SERVICE_NAME = "analytics-service"
PORT         = int(os.getenv("PORT", "8000"))
HOST_IP      = os.getenv("HOST_IP") or socket.gethostbyname(socket.gethostname())

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
KAFKA_TOPIC  = os.getenv("KAFKA_TOPIC", "orders-events")

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s [%(levelname)s] [analytics] %(message)s")
log = logging.getLogger("analytics")

_lock = threading.Lock()
_stats = {
    "total_orders":        0,
    "total_created_amount": 0.0,
    "total_paid_amount":   0.0,
    "order_statuses":      {},          # orderId -> CREATED|PAID|CANCELLED
    "processed_event_ids": set(),       # для идемпотентности
    "event_type_counts":   {},          # "OrderCreated" -> n
}


def handle_event(event: dict) -> None:
    with _lock:
        eid = event.get("eventId")
        if eid and eid in _stats["processed_event_ids"]:
            return  # дубликат — игнорируем
        if eid:
            _stats["processed_event_ids"].add(eid)

        et  = event["eventType"]
        oid = event["orderId"]
        p   = event["payload"]

        _stats["event_type_counts"][et] = _stats["event_type_counts"].get(et, 0) + 1

        if et == "OrderCreated":
            _stats["total_orders"] += 1
            _stats["total_created_amount"] += float(p.get("totalAmount", 0))
            _stats["order_statuses"][oid] = "CREATED"
        elif et == "OrderPaid":
            _stats["total_paid_amount"] += float(p.get("amount", 0))
            _stats["order_statuses"][oid] = "PAID"
        elif et == "OrderCancelled":
            _stats["order_statuses"][oid] = "CANCELLED"

        log.info("Processed %s order=%s (events total=%d)",
                 et, oid, len(_stats["processed_event_ids"]))


def consumer_loop() -> None:
    while True:
        try:
            consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=KAFKA_BROKER,
                group_id=f"analytics-{uuid.uuid4()}",
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                api_version=(3, 7, 0),
            )
            log.info("Analytics consumer started (topic=%s)", KAFKA_TOPIC)
            for msg in consumer:
                try:
                    handle_event(msg.value)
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
    for attempt in range(15):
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
    title="Analytics Service (ЛР6)",
    version="1.0.0",
    description="Подписывается на Kafka orders-events и агрегирует статистику.",
    lifespan=lifespan,
    root_path="/api/analytics",
)
instrument_fastapi(app, SERVICE_NAME)


@app.get("/summary", tags=["analytics"])
def summary():
    with _lock:
        status_counts = {"CREATED": 0, "PAID": 0, "CANCELLED": 0}
        for s in _stats["order_statuses"].values():
            status_counts[s] = status_counts.get(s, 0) + 1

        avg = 0.0
        if _stats["total_orders"] > 0:
            avg = _stats["total_created_amount"] / _stats["total_orders"]

        return {
            "totalOrders":        _stats["total_orders"],
            "totalCreatedAmount": round(_stats["total_created_amount"], 2),
            "totalPaidAmount":    round(_stats["total_paid_amount"], 2),
            "ordersByStatus":     status_counts,
            "averageOrderAmount": round(avg, 2),
            "eventTypeCounts":    _stats["event_type_counts"],
            "processedEvents":    len(_stats["processed_event_ids"]),
        }


@app.get("/health", tags=["system"])
def health():
    with _lock:
        return {
            "status": "ok", "service": SERVICE_ID,
            "processed_events": len(_stats["processed_event_ids"]),
            "tracked_orders":   len(_stats["order_statuses"]),
        }