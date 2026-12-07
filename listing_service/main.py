"""
Listing Catalog Service — write-модель каталога объявлений об аренде.

Сервис отвечает за:
  * CRUD объявлений (квартиры, дома, комнаты);
  * состояние объявления: AVAILABLE / RESERVED / RENTED;
  * публикацию доменных событий ListingCreated / ListingUpdated / ListingDeleted
    в Kafka topic `listing-events` (CQRS: write side);
  * асинхронную реакцию на события Saga: booking.confirmed → RENTED,
    booking.cancelled → AVAILABLE (компенсация).

Два инстанса (listing-1 / listing-2) используют общий volume и общий файл
состояния, поэтому CRUD консистентен при работе через API Gateway.
"""

import json
import os
import socket
import tempfile
import threading
import time
import uuid
import logging
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime, timezone
from typing import Dict, Optional

try:
    import fcntl
except ImportError:  # Windows: межпроцессная блокировка недоступна локально
    fcntl = None

import pika
import requests
from fastapi import FastAPI, HTTPException, Query, Header, Depends
from fastapi.openapi.utils import get_openapi
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable
from pydantic import BaseModel, Field

from observability import (
    instrument_fastapi,
    LISTINGS_CREATED,
    LISTINGS_UPDATED,
)

# ---------- Конфигурация ----------
CONSUL_URL = os.getenv("CONSUL_URL", "http://consul:8500")
CONSUL_REGISTER = f"{CONSUL_URL}/v1/agent/service/register"
CONSUL_DEREGISTER = f"{CONSUL_URL}/v1/agent/service/deregister"

SERVICE_ID = os.getenv("SERVICE_ID", "listing-1")
INSTANCE_NAME = os.getenv("INSTANCE_NAME", SERVICE_ID)
SERVICE_NAME = "listing-service"
PORT = int(os.getenv("PORT", "8000"))
HOST_IP = os.getenv("HOST_IP") or socket.gethostbyname(socket.gethostname())

DATA_FILE = os.getenv("LISTING_DATA_FILE", "/data/listings.json")
LOCK_FILE = DATA_FILE + ".lock"

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "listing-events")
PUBLISH_SEED_EVENTS = os.getenv("PUBLISH_SEED_EVENTS", "false").lower() == "true"

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/%2F")
EXCHANGE = "rental_events"

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s [%(levelname)s] [listing] %(message)s")
log = logging.getLogger(SERVICE_ID)

# ---------- Seed: реалистичные объявления ----------
SEED_LISTINGS: Dict[int, dict] = {
    1: {
        "id": 1, "title": "2-комнатная квартира в Академгородке",
        "description": "Светлая квартира с ремонтом, балкон, рядом университет и парк.",
        "city": "Томск", "district": "Академгородок", "address": "пр. Академический, 16",
        "type": "apartment", "rooms": 2, "area": 54.0, "floor": 4,
        "pricePerMonth": 32000.0, "deposit": 32000.0, "ownerId": "seed-landlord-1",
        "status": "AVAILABLE", "image": "linear-gradient(135deg,#dbeafe,#93c5fd)",
        "createdAt": "2026-01-10T09:00:00Z", "updatedAt": "2026-01-10T09:00:00Z",
    },
    2: {
        "id": 2, "title": "Студия у ТГУ",
        "description": "Компактная студия для студента или молодой пары, вся мебель.",
        "city": "Томск", "district": "Кировский", "address": "ул. Ленина, 36",
        "type": "apartment", "rooms": 1, "area": 28.0, "floor": 2,
        "pricePerMonth": 22000.0, "deposit": 22000.0, "ownerId": "seed-landlord-1",
        "status": "AVAILABLE", "image": "linear-gradient(135deg,#fef3c7,#fcd34d)",
        "createdAt": "2026-01-11T10:30:00Z", "updatedAt": "2026-01-11T10:30:00Z",
    },
    3: {
        "id": 3, "title": "3-комнатная квартира на Каштаке",
        "description": "Просторная квартира для семьи, два санузла, кладовая.",
        "city": "Томск", "district": "Каштак", "address": "ул. Мира, 48",
        "type": "apartment", "rooms": 3, "area": 76.0, "floor": 7,
        "pricePerMonth": 48000.0, "deposit": 48000.0, "ownerId": "seed-landlord-2",
        "status": "AVAILABLE", "image": "linear-gradient(135deg,#dcfce7,#86efac)",
        "createdAt": "2026-01-12T12:00:00Z", "updatedAt": "2026-01-12T12:00:00Z",
    },
    4: {
        "id": 4, "title": "Дом с участком в Сосновом Бору",
        "description": "Деревянный дом, баня, участок 8 соток, подходит для семьи с детьми.",
        "city": "Томск", "district": "Сосновый Бор", "address": "ул. Кедровая, 7",
        "type": "house", "rooms": 4, "area": 120.0, "floor": 1,
        "pricePerMonth": 65000.0, "deposit": 65000.0, "ownerId": "seed-landlord-2",
        "status": "AVAILABLE", "image": "linear-gradient(135deg,#ede9fe,#c4b5fd)",
        "createdAt": "2026-01-13T14:15:00Z", "updatedAt": "2026-01-13T14:15:00Z",
    },
    5: {
        "id": 5, "title": "Комната в коммуналке на Фрунзе",
        "description": "Бюджетный вариант, мебель, интернет, общая кухня.",
        "city": "Томск", "district": "Ленинский", "address": "пр. Фрунзе, 112",
        "type": "room", "rooms": 1, "area": 14.0, "floor": 3,
        "pricePerMonth": 12000.0, "deposit": 6000.0, "ownerId": "seed-landlord-3",
        "status": "AVAILABLE", "image": "linear-gradient(135deg,#fee2e2,#fca5a5)",
        "createdAt": "2026-01-14T08:45:00Z", "updatedAt": "2026-01-14T08:45:00Z",
    },
    6: {
        "id": 6, "title": "1-комнатная квартира на Северске",
        "description": "Уютная квартира рядом с остановкой, свежий ремонт.",
        "city": "Северск", "district": "Центральный", "address": "ул. Крупской, 9",
        "type": "apartment", "rooms": 1, "area": 34.0, "floor": 5,
        "pricePerMonth": 18000.0, "deposit": 18000.0, "ownerId": "seed-landlord-3",
        "status": "AVAILABLE", "image": "linear-gradient(135deg,#e0f2fe,#7dd3fc)",
        "createdAt": "2026-01-15T11:20:00Z", "updatedAt": "2026-01-15T11:20:00Z",
    },
    7: {
        "id": 7, "title": "Апартаменты в центре Томска",
        "description": "Дизайнерский ремонт, панорамные окна, консьерж, парковка.",
        "city": "Томск", "district": "Центральный", "address": "пр. Ленина, 80",
        "type": "apartment", "rooms": 2, "area": 62.0, "floor": 12,
        "pricePerMonth": 55000.0, "deposit": 55000.0, "ownerId": "seed-landlord-1",
        "status": "AVAILABLE", "image": "linear-gradient(135deg,#fae8ff,#e879f9)",
        "createdAt": "2026-01-16T16:00:00Z", "updatedAt": "2026-01-16T16:00:00Z",
    },
    8: {
        "id": 8, "title": "Дом в Заварзино",
        "description": "Современный дом, теплый пол, гараж, лес рядом.",
        "city": "Томск", "district": "Заварзино", "address": "ул. Лесная, 21",
        "type": "house", "rooms": 3, "area": 95.0, "floor": 2,
        "pricePerMonth": 60000.0, "deposit": 60000.0, "ownerId": "seed-landlord-2",
        "status": "AVAILABLE", "image": "linear-gradient(135deg,#ecfccb,#bef264)",
        "createdAt": "2026-01-17T13:10:00Z", "updatedAt": "2026-01-17T13:10:00Z",
    },
}

listings_db: Dict[int, dict] = dict(SEED_LISTINGS)
_thread_lock = threading.Lock()


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# ---------- Файловое хранилище с блокировкой ----------
def _read_state() -> Optional[Dict[int, dict]]:
    try:
        with open(DATA_FILE, "r", encoding="utf-8") as f:
            raw = json.load(f)
        return {int(k): v for k, v in raw.items()}
    except FileNotFoundError:
        return None
    except (json.JSONDecodeError, OSError) as e:
        log.warning("Cannot read listings from %s: %s", DATA_FILE, e)
        return None


def _write_state(data: Dict[int, dict]) -> None:
    os.makedirs(os.path.dirname(DATA_FILE), exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(dir=os.path.dirname(DATA_FILE), prefix=".listings-")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump({str(k): v for k, v in data.items()}, f,
                      ensure_ascii=False, indent=1)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, DATA_FILE)
    finally:
        if os.path.exists(tmp_path):
            os.unlink(tmp_path)


@contextmanager
def _exclusive():
    with _thread_lock:
        os.makedirs(os.path.dirname(LOCK_FILE), exist_ok=True)
        with open(LOCK_FILE, "a+", encoding="utf-8") as lock_fh:
            if fcntl is not None:
                fcntl.flock(lock_fh, fcntl.LOCK_EX)
            try:
                yield
            finally:
                if fcntl is not None:
                    fcntl.flock(lock_fh, fcntl.LOCK_UN)


def _bootstrap_storage() -> None:
    with _exclusive():
        if _read_state() is None:
            _write_state(SEED_LISTINGS)
            log.info("Initialized listing storage at %s", DATA_FILE)


def _refresh() -> None:
    data = _read_state()
    if data is not None:
        listings_db.clear()
        listings_db.update(data)


def _mutate(mutator):
    with _exclusive():
        data = _read_state()
        if data is None:
            data = dict(listings_db)
        result = mutator(data)
        _write_state(data)
        listings_db.clear()
        listings_db.update(data)
        return result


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


def publish_listing_event(event_type: str, listing: dict, event_id: Optional[str] = None) -> None:
    """Публикует доменное событие в Kafka (write side CQRS)."""
    event = {
        "eventId": event_id or str(uuid.uuid4()),
        "eventType": event_type,
        "listingId": str(listing["id"]),
        "payload": {"listing": listing},
        "timestamp": _now(),
        "version": 1,
    }
    try:
        p = get_producer()
        p.send(KAFKA_TOPIC, key=str(listing["id"]).encode("utf-8"), value=event)
        p.flush(timeout=5)
        log.info("Published %s listing=%s → %s", event_type, listing["id"], KAFKA_TOPIC)
    except Exception as e:
        log.error("Kafka publish failed for listing %s: %s", listing["id"], e)


# ---------- Consul ----------
def consul_register_with_retry(payload: dict, retries: int = 15, delay: float = 2.0) -> None:
    for attempt in range(1, retries + 1):
        try:
            r = requests.put(CONSUL_REGISTER, json=payload, timeout=3)
            if r.status_code == 200:
                log.info("Registered in Consul as %s (instance=%s)", SERVICE_ID, INSTANCE_NAME)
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


# ---------- Асинхронная реакция на Saga ----------
def _rabbit_params() -> pika.URLParameters:
    p = pika.URLParameters(RABBITMQ_URL)
    p.heartbeat = 0
    p.blocked_connection_timeout = 30
    return p


def _set_status(listing_id: int, new_status: str, reason: str) -> None:
    def _update(data: Dict[int, dict]):
        listing = data.get(listing_id)
        if listing is None:
            return None
        if listing.get("status") == new_status:
            return listing
        listing["status"] = new_status
        listing["updatedAt"] = _now()
        return dict(listing)

    updated = _mutate(_update)
    if updated:
        publish_listing_event("ListingUpdated", updated)
        log.info("Listing %s → %s (%s)", listing_id, new_status, reason)


def _booking_consumer_loop() -> None:
    while True:
        try:
            conn = pika.BlockingConnection(_rabbit_params())
            ch = conn.channel()
            ch.exchange_declare(exchange=EXCHANGE, exchange_type="topic", durable=True)

            q_confirmed = ch.queue_declare(queue="listing_service.booking_confirmed",
                                           durable=True).method.queue
            ch.queue_bind(exchange=EXCHANGE, queue=q_confirmed,
                          routing_key="booking.confirmed")

            q_cancelled = ch.queue_declare(queue="listing_service.booking_cancelled",
                                           durable=True).method.queue
            ch.queue_bind(exchange=EXCHANGE, queue=q_cancelled,
                          routing_key="booking.cancelled")

            def on_confirmed(ch, method, properties, body):
                try:
                    ev = json.loads(body)
                    listing_id = int(ev["listingId"])
                except Exception as e:
                    log.error("Bad BookingConfirmed: %s", e)
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
                    return
                _set_status(listing_id, "RENTED", f"application {ev.get('applicationId')}")
                ch.basic_ack(delivery_tag=method.delivery_tag)

            def on_cancelled(ch, method, properties, body):
                try:
                    ev = json.loads(body)
                    listing_id = int(ev["listingId"])
                except Exception as e:
                    log.error("Bad BookingCancelled: %s", e)
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
                    return
                _set_status(listing_id, "AVAILABLE", f"compensation {ev.get('reason')}")
                ch.basic_ack(delivery_tag=method.delivery_tag)

            ch.basic_qos(prefetch_count=1)
            ch.basic_consume(queue=q_confirmed, on_message_callback=on_confirmed)
            ch.basic_consume(queue=q_cancelled, on_message_callback=on_cancelled)
            log.info("Listing saga consumer started")
            ch.start_consuming()
        except Exception as e:
            log.warning("Listing consumer error: %s; retry in 5s", e)
            time.sleep(5)


# ---------- Lifespan ----------
@asynccontextmanager
async def lifespan(app: FastAPI):
    _bootstrap_storage()
    consul_register_with_retry(build_consul_payload())
    threading.Thread(target=_booking_consumer_loop, daemon=True).start()
    if PUBLISH_SEED_EVENTS:
        _refresh()
        for listing in listings_db.values():
            publish_listing_event("ListingCreated", listing,
                                  event_id=f"seed-listing-{listing['id']}")
    try:
        yield
    finally:
        consul_deregister()


app = FastAPI(
    title=f"Listing Catalog Service ({INSTANCE_NAME})",
    version="1.0.0",
    description=("Write-модель каталога аренды: CRUD объявлений, резервирование, "
                 "публикация событий в Kafka. CQRS write side."),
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
    schema["servers"] = [{"url": "/api/listings"}]
    app.openapi_schema = schema
    return schema


app.openapi = _custom_openapi


class ListingIn(BaseModel):
    title: str = Field(..., min_length=3, max_length=120)
    description: str = Field("", max_length=1000)
    city: str = Field("Томск", min_length=2, max_length=80)
    district: str = Field("", max_length=80)
    address: str = Field("", max_length=160)
    type: str = Field("apartment", pattern="^(apartment|house|room)$")
    rooms: int = Field(1, ge=1, le=20)
    area: float = Field(..., gt=0, le=1000)
    floor: int = Field(1, ge=1, le=100)
    pricePerMonth: float = Field(..., gt=0)
    deposit: float = Field(..., ge=0)
    image: str = Field("linear-gradient(135deg,#dbeafe,#93c5fd)", max_length=200)


def require_landlord(
    x_user_id: Optional[str] = Header(None, alias="X-User-Id"),
    x_user_role: Optional[str] = Header(None, alias="X-User-Role"),
) -> dict:
    if not x_user_id or not x_user_role:
        raise HTTPException(status_code=401, detail="Missing gateway identity headers")
    if x_user_role not in ("landlord", "admin"):
        raise HTTPException(status_code=403, detail="Forbidden: landlord role required")
    return {"userId": x_user_id, "role": x_user_role}


def require_authenticated(
    x_user_id: Optional[str] = Header(None, alias="X-User-Id"),
    x_user_role: Optional[str] = Header(None, alias="X-User-Role"),
) -> dict:
    if not x_user_id or not x_user_role:
        raise HTTPException(status_code=401, detail="Missing gateway identity headers")
    return {"userId": x_user_id, "role": x_user_role}


@app.get("/health", tags=["system"])
def health_check():
    _refresh()
    counts: Dict[str, int] = {}
    for item in listings_db.values():
        counts[item.get("status", "UNKNOWN")] = counts.get(item.get("status", "UNKNOWN"), 0) + 1
    return {"status": "ok", "instance_name": INSTANCE_NAME,
            "listings": len(listings_db), "by_status": counts}


@app.get("/", tags=["listings"])
def get_listings(
    limit: int = Query(20, ge=1, le=100),
    offset: int = Query(0, ge=0),
    city: Optional[str] = Query(None),
    type: Optional[str] = Query(None),
    status: Optional[str] = Query(None),
    ownerId: Optional[str] = Query(None),
):
    _refresh()
    items = sorted(listings_db.values(), key=lambda x: x["id"], reverse=True)
    if city:
        items = [x for x in items if city.lower() in x.get("city", "").lower()]
    if type:
        items = [x for x in items if x.get("type") == type]
    if status:
        items = [x for x in items if x.get("status") == status]
    if ownerId:
        items = [x for x in items if x.get("ownerId") == ownerId]
    total = len(items)
    page = items[offset: offset + limit]
    return {"instance_id": INSTANCE_NAME, "total": total, "limit": limit,
            "offset": offset, "count": len(page), "data": page}


@app.get("/{listing_id:int}", tags=["listings"])
def get_listing(listing_id: int):
    _refresh()
    listing = listings_db.get(listing_id)
    if listing is None:
        raise HTTPException(status_code=404, detail="Listing not found")
    return {"instance_id": INSTANCE_NAME, "data": listing}


@app.post("/", status_code=201, tags=["listings"],
          dependencies=[Depends(require_landlord)])
def create_listing(listing: ListingIn, user: dict = Depends(require_landlord)):
    def _create(data: Dict[int, dict]):
        new_id = (max(data.keys()) + 1) if data else 1
        now = _now()
        item = {"id": new_id, **listing.model_dump(), "ownerId": user["userId"],
                "status": "AVAILABLE", "createdAt": now, "updatedAt": now}
        data[new_id] = item
        return dict(item)

    created = _mutate(_create)
    LISTINGS_CREATED.labels(service="listing-service").inc()
    publish_listing_event("ListingCreated", created)
    return {"instance_id": INSTANCE_NAME, "data": created}


@app.put("/{listing_id:int}", tags=["listings"])
def update_listing(listing_id: int, listing: ListingIn,
                   user: dict = Depends(require_landlord)):
    def _update(data: Dict[int, dict]):
        current = data.get(listing_id)
        if current is None:
            raise HTTPException(status_code=404, detail="Listing not found")
        if user["role"] != "admin" and current.get("ownerId") != user["userId"]:
            raise HTTPException(status_code=403, detail="Forbidden: not the owner")
        current.update(listing.model_dump())
        current["updatedAt"] = _now()
        return dict(current)

    updated = _mutate(_update)
    LISTINGS_UPDATED.labels(service="listing-service").inc()
    publish_listing_event("ListingUpdated", updated)
    return {"instance_id": INSTANCE_NAME, "data": updated}


@app.delete("/{listing_id:int}", tags=["listings"])
def delete_listing(listing_id: int, user: dict = Depends(require_landlord)):
    def _delete(data: Dict[int, dict]):
        current = data.get(listing_id)
        if current is None:
            raise HTTPException(status_code=404, detail="Listing not found")
        if user["role"] != "admin" and current.get("ownerId") != user["userId"]:
            raise HTTPException(status_code=403, detail="Forbidden: not the owner")
        del data[listing_id]
        return dict(current)

    deleted = _mutate(_delete)
    publish_listing_event("ListingDeleted", deleted)
    return {"instance_id": INSTANCE_NAME, "message": "Deleted", "data": deleted}


@app.post("/{listing_id:int}/reserve", tags=["internal"])
def reserve_listing(listing_id: int, _: dict = Depends(require_authenticated)):
    """Синхронный шаг Saga: зарезервировать объявление под заявку."""
    def _reserve(data: Dict[int, dict]):
        current = data.get(listing_id)
        if current is None:
            raise HTTPException(status_code=404, detail="Listing not found")
        if current.get("status") != "AVAILABLE":
            raise HTTPException(status_code=409,
                                detail=f"Listing is not available: {current.get('status')}")
        current["status"] = "RESERVED"
        current["updatedAt"] = _now()
        return dict(current)

    updated = _mutate(_reserve)
    publish_listing_event("ListingUpdated", updated)
    return {"instance_id": INSTANCE_NAME, "data": updated}


@app.post("/{listing_id:int}/release", tags=["internal"])
def release_listing(listing_id: int, _: dict = Depends(require_authenticated)):
    """Компенсация Saga: вернуть объявление в AVAILABLE."""
    def _release(data: Dict[int, dict]):
        current = data.get(listing_id)
        if current is None:
            raise HTTPException(status_code=404, detail="Listing not found")
        if current.get("status") == "AVAILABLE":
            return dict(current)
        current["status"] = "AVAILABLE"
        current["updatedAt"] = _now()
        return dict(current)

    updated = _mutate(_release)
    publish_listing_event("ListingUpdated", updated)
    return {"instance_id": INSTANCE_NAME, "data": updated}
