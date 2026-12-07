"""
Booking Event Store — CQRS + Event Sourcing для заявок на аренду.

Write side:
  POST /applications                 → ApplicationCreated
  POST /applications/{id}/pay        → ApplicationPaid
  POST /applications/{id}/cancel     → ApplicationCancelled

Event Store: in-memory Dict[applicationId, List[event]] + JSON-персистентность
в /data/events.json (переживает рестарт контейнера).

Read side: проекция обновляется асинхронно из Kafka `booking-es-events`.
GET /applications/{id} читает ТОЛЬКО из read-модели; если событие ещё не
спроецировано — 202 Retry-After (eventual consistency).
"""

import os
import json
import socket
import uuid
import time
import threading
import logging
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Dict, List, Optional

import requests
from fastapi import FastAPI, HTTPException, Query, Response
from fastapi.openapi.utils import get_openapi
from pydantic import BaseModel, Field
from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import NoBrokersAvailable

from observability import instrument_fastapi

CONSUL_URL = os.getenv("CONSUL_URL", "http://consul:8500")
CONSUL_REGISTER = f"{CONSUL_URL}/v1/agent/service/register"
CONSUL_DEREGISTER = f"{CONSUL_URL}/v1/agent/service/deregister"

SERVICE_ID = os.getenv("SERVICE_ID", "booking-es-1")
SERVICE_NAME = "booking-es-service"
PORT = int(os.getenv("PORT", "8000"))
HOST_IP = os.getenv("HOST_IP") or socket.gethostbyname(socket.gethostname())

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "booking-es-events")
EVENTS_FILE = os.getenv("EVENTS_FILE", "/data/events.json")

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s [%(levelname)s] [booking-es] %(message)s")
log = logging.getLogger("booking-es")

# ---------- Event Store ----------
events_store: Dict[str, List[dict]] = {}
_es_lock = threading.Lock()
_next_application_id = 3000


def _load_events() -> None:
    global events_store, _next_application_id
    if not os.path.exists(EVENTS_FILE):
        return
    try:
        with open(EVENTS_FILE, encoding="utf-8") as f:
            events_store = json.load(f)
        if events_store:
            _next_application_id = max(int(aid) for aid in events_store.keys()) + 1
        log.info("Loaded %d applications (%d events)",
                 len(events_store), sum(len(v) for v in events_store.values()))
    except Exception as e:
        log.warning("Failed to load events: %s", e)


def _save_events() -> None:
    try:
        os.makedirs(os.path.dirname(EVENTS_FILE), exist_ok=True)
        tmp = EVENTS_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(events_store, f, ensure_ascii=False, indent=2)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, EVENTS_FILE)
    except Exception as e:
        log.warning("Failed to save events: %s", e)


# ---------- Read model ----------
read_model: Dict[str, dict] = {}
_rm_lock = threading.Lock()


# ---------- Kafka ----------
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
                        acks="all", retries=3, api_version=(3, 7, 0),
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


def publish_event(event: dict) -> None:
    try:
        p = get_producer()
        p.send(KAFKA_TOPIC, key=str(event["applicationId"]).encode("utf-8"),
               value=event)
        p.flush(timeout=5)
        log.info("Published %s application=%s v%d → %s",
                 event["eventType"], event["applicationId"],
                 event["version"], KAFKA_TOPIC)
    except Exception as e:
        log.error("Kafka publish failed: %s", e)


# ---------- Aggregate ----------
class ApplicationAggregate:
    def __init__(self, application_id: str):
        self.id = application_id
        self.status: Optional[str] = None  # CREATED | PAID | CANCELLED
        self.tenant_id: Optional[str] = None
        self.listing_id: Optional[str] = None
        self.deposit_amount: float = 0.0
        self.created_at: Optional[str] = None
        self.version: int = 0
        self.pending_events: List[dict] = []

    @classmethod
    def from_events(cls, application_id: str, events: List[dict]) -> "ApplicationAggregate":
        agg = cls(application_id)
        for ev in events:
            agg.apply(ev)
        return agg

    def apply(self, event: dict) -> None:
        et = event["eventType"]
        p = event["payload"]
        if et == "ApplicationCreated":
            self.status = "CREATED"
            self.tenant_id = p["tenantId"]
            self.listing_id = str(p["listingId"])
            self.deposit_amount = float(p["depositAmount"])
            self.created_at = event["timestamp"]
        elif et == "ApplicationPaid":
            self.status = "PAID"
        elif et == "ApplicationCancelled":
            self.status = "CANCELLED"
        else:
            log.warning("Unknown event type: %s", et)
        self.version = event["version"]

    def _raise_event(self, event_type: str, payload: dict) -> None:
        event = {
            "eventId": str(uuid.uuid4()),
            "applicationId": self.id,
            "eventType": event_type,
            "payload": payload,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "version": self.version + 1,
        }
        self.pending_events.append(event)
        self.apply(event)

    def create(self, tenant_id: str, listing_id: int, deposit_amount: float) -> None:
        if self.status is not None:
            raise ValueError("Application already exists")
        if deposit_amount < 0:
            raise ValueError("depositAmount must be >= 0")
        self._raise_event("ApplicationCreated", {
            "tenantId": tenant_id, "listingId": listing_id,
            "depositAmount": deposit_amount,
        })

    def pay(self) -> None:
        if self.status is None:
            raise ValueError("Application not found")
        if self.status == "PAID":
            raise ValueError("Application already paid")
        if self.status == "CANCELLED":
            raise ValueError("Cannot pay cancelled application")
        self._raise_event("ApplicationPaid", {"amount": self.deposit_amount})

    def cancel(self, reason: str = "User requested") -> None:
        if self.status is None:
            raise ValueError("Application not found")
        if self.status == "CANCELLED":
            raise ValueError("Application already cancelled")
        self._raise_event("ApplicationCancelled", {"reason": reason})


class ConcurrencyError(Exception):
    pass


def load_aggregate(application_id: str) -> ApplicationAggregate:
    with _es_lock:
        events = list(events_store.get(application_id, []))
    return ApplicationAggregate.from_events(application_id, events)


def persist_events(agg: ApplicationAggregate) -> None:
    if not agg.pending_events:
        return
    with _es_lock:
        stored = events_store.get(agg.id, [])
        current_version = stored[-1]["version"] if stored else 0
        base_version = agg.version - len(agg.pending_events)
        if current_version != base_version:
            raise ConcurrencyError(
                f"Concurrent modification: based on v{base_version}, "
                f"Event Store has v{current_version}")
        events_store.setdefault(agg.id, []).extend(agg.pending_events)
        _save_events()
    for ev in agg.pending_events:
        publish_event(ev)
    agg.pending_events.clear()


# ---------- Projection ----------
def apply_to_read_model(event: dict) -> None:
    aid = event["applicationId"]
    et = event["eventType"]
    p = event["payload"]
    with _rm_lock:
        existing = read_model.get(aid)
        if existing is not None and event["version"] <= existing.get("version", 0):
            return
        if et == "ApplicationCreated":
            read_model[aid] = {
                "applicationId": aid,
                "tenantId": p["tenantId"],
                "listingId": str(p["listingId"]),
                "depositAmount": float(p["depositAmount"]),
                "status": "CREATED",
                "createdAt": event["timestamp"],
                "updatedAt": event["timestamp"],
                "version": event["version"],
            }
        elif et == "ApplicationPaid" and aid in read_model:
            read_model[aid].update(status="PAID", updatedAt=event["timestamp"],
                                   version=event["version"])
        elif et == "ApplicationCancelled" and aid in read_model:
            read_model[aid].update(status="CANCELLED", updatedAt=event["timestamp"],
                                   version=event["version"])
    log.info("Read model updated: application %s → %s (v%d)",
             aid, et, event["version"])


def rebuild_read_model() -> None:
    with _es_lock:
        snapshot = {aid: list(evs) for aid, evs in events_store.items()}
    for aid, evs in snapshot.items():
        for ev in sorted(evs, key=lambda e: e["version"]):
            apply_to_read_model(ev)
    log.info("Read model rebuilt: %d applications", len(snapshot))


def projection_loop() -> None:
    while True:
        try:
            consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=KAFKA_BROKER,
                group_id=f"booking-es-projection-{uuid.uuid4()}",
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                api_version=(3, 7, 0),
            )
            log.info("Projection consumer started (topic=%s)", KAFKA_TOPIC)
            for msg in consumer:
                try:
                    apply_to_read_model(msg.value)
                except Exception as e:
                    log.error("Projection error: %s", e)
        except Exception as e:
            log.warning("Projection consumer error: %s; retry in 3s", e)
            time.sleep(3)


# ---------- Consul ----------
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
    _load_events()
    rebuild_read_model()
    consul_register()
    threading.Thread(target=projection_loop, daemon=True).start()
    try:
        yield
    finally:
        try:
            requests.put(f"{CONSUL_DEREGISTER}/{SERVICE_ID}", timeout=3)
        except Exception:
            pass


app = FastAPI(
    title="Booking Event Store (CQRS + Event Sourcing)",
    version="1.0.0",
    description=("Write side: команды над заявкой; Read side: проекция из Kafka. "
                 "Event Store — источник истины."),
    lifespan=lifespan,
    root_path="/api/es",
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
    schema["servers"] = [{"url": "/api/es"}]
    app.openapi_schema = schema
    return schema


app.openapi = _custom_openapi


class ApplicationIn(BaseModel):
    tenantId: str = Field(..., min_length=1)
    listingId: int = Field(..., ge=1)
    depositAmount: float = Field(..., ge=0)


@app.post("/applications", status_code=201, tags=["commands"])
def create_application(body: ApplicationIn):
    global _next_application_id
    with _es_lock:
        new_id = str(_next_application_id)
        _next_application_id += 1
    agg = load_aggregate(new_id)
    try:
        agg.create(body.tenantId, body.listingId, body.depositAmount)
        persist_events(agg)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except ConcurrencyError as e:
        raise HTTPException(status_code=409, detail=str(e))
    return {"applicationId": new_id, "status": agg.status, "version": agg.version}


@app.post("/applications/{application_id}/pay", tags=["commands"])
def pay_application(application_id: str):
    agg = load_aggregate(application_id)
    if agg.status is None:
        raise HTTPException(status_code=404, detail="Application not found")
    try:
        agg.pay()
        persist_events(agg)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except ConcurrencyError as e:
        raise HTTPException(status_code=409, detail=str(e))
    return {"applicationId": application_id, "status": agg.status, "version": agg.version}


@app.post("/applications/{application_id}/cancel", tags=["commands"])
def cancel_application(application_id: str, reason: str = Query("User requested")):
    agg = load_aggregate(application_id)
    if agg.status is None:
        raise HTTPException(status_code=404, detail="Application not found")
    try:
        agg.cancel(reason)
        persist_events(agg)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except ConcurrencyError as e:
        raise HTTPException(status_code=409, detail=str(e))
    return {"applicationId": application_id, "status": agg.status, "version": agg.version}


@app.get("/applications/{application_id}", tags=["queries"])
def get_application(application_id: str, response: Response):
    with _rm_lock:
        if application_id in read_model:
            return {"data": read_model[application_id]}
    with _es_lock:
        has_events = application_id in events_store
    if has_events:
        response.headers["Retry-After"] = "1"
        raise HTTPException(status_code=202,
                            detail="Application exists but is not projected yet")
    raise HTTPException(status_code=404, detail="Application not found")


@app.get("/applications", tags=["queries"])
def list_applications(tenantId: Optional[str] = Query(None)):
    with _rm_lock:
        items = list(read_model.values())
    if tenantId:
        items = [a for a in items if a["tenantId"] == tenantId]
    items.sort(key=lambda a: a["createdAt"])
    return {"count": len(items), "data": items}


@app.get("/applications/{application_id}/events", tags=["debug"])
def get_events(application_id: str):
    with _es_lock:
        evs = list(events_store.get(application_id, []))
    if not evs:
        raise HTTPException(status_code=404, detail="No events for application")
    return {"applicationId": application_id, "count": len(evs), "events": evs}


@app.get("/applications/{application_id}/state", tags=["debug"])
def get_state(application_id: str):
    agg = load_aggregate(application_id)
    if agg.status is None:
        raise HTTPException(status_code=404, detail="Application not found")
    return {"applicationId": agg.id, "status": agg.status, "version": agg.version,
            "tenantId": agg.tenant_id, "listingId": agg.listing_id,
            "depositAmount": agg.deposit_amount}


@app.get("/health", tags=["system"])
def health():
    with _es_lock:
        total_events = sum(len(v) for v in events_store.values())
    with _rm_lock:
        rm_size = len(read_model)
    return {"status": "ok", "service": SERVICE_ID,
            "events": total_events, "applications": len(events_store),
            "read_model_size": rm_size}
