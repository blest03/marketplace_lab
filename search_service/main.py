"""
Search Service — CQRS read-модель поиска объявлений.

Write side: Listing Catalog публикует ListingCreated/Updated/Deleted в Kafka.
Read side:  этот сервис строит in-memory inverted index и обслуживает
            GET /search без обращения к write-модели.

При старте проекция:
  1) пересобирается из Kafka (auto_offset_reset=earliest, дедупликация eventId);
  2) при холодном старте подстраховывается snapshot-запросом к Listing Catalog.

Это позволяет пересобрать read-модель без изменения write-модели.
"""

import os
import re
import json
import socket
import time
import uuid
import threading
import logging
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Dict, List, Set, Optional

import requests
from fastapi import FastAPI, Query
from fastapi.openapi.utils import get_openapi
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

from observability import instrument_fastapi

CONSUL_URL = os.getenv("CONSUL_URL", "http://consul:8500")
CONSUL_REGISTER = f"{CONSUL_URL}/v1/agent/service/register"
CONSUL_DEREGISTER = f"{CONSUL_URL}/v1/agent/service/deregister"

SERVICE_ID = os.getenv("SERVICE_ID", "search-1")
SERVICE_NAME = "search-service"
PORT = int(os.getenv("PORT", "8000"))
HOST_IP = os.getenv("HOST_IP") or socket.gethostbyname(socket.gethostname())

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "listing-events")
LISTING_URL = os.getenv("LISTING_URL", "http://listing-1:8001")

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s [%(levelname)s] [search] %(message)s")
log = logging.getLogger("search")

# ---------- Read model ----------
_lock = threading.Lock()
listings: Dict[str, dict] = {}
index: Dict[str, Set[str]] = {}
listing_terms: Dict[str, Set[str]] = {}
processed_events: Set[str] = set()
last_event_at: Optional[str] = None
projected_events = 0

TOKEN_RE = re.compile(r"[A-Za-zА-Яа-яЁё0-9]+")
STOP_WORDS = {"в", "на", "и", "с", "для", "по", "от", "до", "у", "к", "о", "не", "из"}


def tokenize(text: str) -> List[str]:
    return [t.lower() for t in TOKEN_RE.findall(text or "")
            if len(t) >= 2 and t.lower() not in STOP_WORDS]


def terms_of(listing: dict) -> Set[str]:
    parts = [
        listing.get("title", ""), listing.get("description", ""),
        listing.get("city", ""), listing.get("district", ""),
        listing.get("address", ""),
    ]
    terms: Set[str] = set()
    for part in parts:
        terms.update(tokenize(part))
    return terms


def _remove_from_index(listing_id: str) -> None:
    for term in listing_terms.pop(listing_id, set()):
        ids = index.get(term)
        if ids is not None:
            ids.discard(listing_id)
            if not ids:
                index.pop(term, None)


def _index_listing(listing: dict) -> None:
    lid = str(listing["id"])
    _remove_from_index(lid)
    terms = terms_of(listing)
    listing_terms[lid] = terms
    for term in terms:
        index.setdefault(term, set()).add(lid)


def apply_event(event: dict) -> bool:
    """Идемпотентно применить событие каталога к read-модели."""
    global last_event_at, projected_events
    eid = event.get("eventId")
    et = event.get("eventType")
    lid = str(event.get("listingId"))
    payload = event.get("payload") or {}
    listing = payload.get("listing") or payload

    with _lock:
        if eid and eid in processed_events:
            return False
        if eid:
            processed_events.add(eid)

        if et in ("ListingCreated", "ListingUpdated"):
            if not listing or not listing.get("id"):
                return False
            listings[lid] = listing
            _index_listing(listing)
        elif et == "ListingDeleted":
            listings.pop(lid, None)
            _remove_from_index(lid)
        else:
            log.warning("Unknown listing event: %s", et)
            return False

        last_event_at = event.get("timestamp")
        projected_events += 1
    log.info("Projection applied %s listing=%s (listings=%d)", et, lid, len(listings))
    return True


def bootstrap_from_listing() -> None:
    """Холодный старт: снять snapshot с write-модели, затем жить на событиях."""
    for attempt in range(15):
        try:
            r = requests.get(f"{LISTING_URL}/",
                             params={"limit": 100}, timeout=3)
            if r.status_code == 200:
                data = r.json().get("data", [])
                with _lock:
                    for listing in data:
                        lid = str(listing["id"])
                        listings[lid] = listing
                        _index_listing(listing)
                log.info("Bootstrap snapshot: %d listings from %s", len(data), LISTING_URL)
                return
        except requests.RequestException as e:
            log.warning("Listing snapshot not ready (%d/15): %s", attempt + 1, e)
        time.sleep(2)
    log.warning("Snapshot bootstrap failed; projection will rely on Kafka replay")


def consumer_loop() -> None:
    while True:
        try:
            consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=KAFKA_BROKER,
                group_id=f"search-{uuid.uuid4()}",
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                api_version=(3, 7, 0),
            )
            log.info("Search projection consumer started (topic=%s)", KAFKA_TOPIC)
            for msg in consumer:
                try:
                    apply_event(msg.value)
                except Exception as e:
                    log.error("Projection error: %s", e)
        except NoBrokersAvailable:
            log.warning("Kafka not ready, retry in 3s")
            time.sleep(3)
        except Exception as e:
            log.warning("Search consumer error: %s; retry in 3s", e)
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
    threading.Thread(target=bootstrap_from_listing, daemon=True).start()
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
    title="Search Service (CQRS read model)",
    version="1.0.0",
    description=("Read-модель поиска: inverted index по объявлениям, "
                 "обновляется асинхронно из Kafka listing-events."),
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
    schema["servers"] = [{"url": "/api/search"}]
    app.openapi_schema = schema
    return schema


app.openapi = _custom_openapi


def _matches_common(listing: dict, city: Optional[str], type_: Optional[str],
                    rooms: Optional[int], min_price: Optional[float],
                    max_price: Optional[float], status: str) -> bool:
    if city and city.lower() not in (listing.get("city") or "").lower():
        return False
    if type_ and listing.get("type") != type_:
        return False
    if rooms is not None and int(listing.get("rooms", 0)) != rooms:
        return False
    price = float(listing.get("pricePerMonth", 0))
    if min_price is not None and price < min_price:
        return False
    if max_price is not None and price > max_price:
        return False
    if status != "all" and listing.get("status") != status:
        return False
    return True


@app.get("/", tags=["search"])
def search(
    q: str = Query("", description="Поисковый запрос: город, район, тип, ключевые слова"),
    city: Optional[str] = Query(None),
    type: Optional[str] = Query(None, pattern="^(apartment|house|room)$"),
    rooms: Optional[int] = Query(None, ge=1, le=20),
    minPrice: Optional[float] = Query(None, ge=0),
    maxPrice: Optional[float] = Query(None, ge=0),
    status: str = Query("AVAILABLE", description="AVAILABLE | RESERVED | RENTED | all"),
    limit: int = Query(20, ge=1, le=100),
    offset: int = Query(0, ge=0),
):
    started = time.perf_counter()
    tokens = tokenize(q)

    with _lock:
        candidates: Set[str] = set()
        if tokens:
            for token in tokens:
                ids = set(index.get(token, set()))
                # префиксный поиск: "академ" найдёт "академгородок"
                for term, term_ids in index.items():
                    if term.startswith(token):
                        ids |= term_ids
                candidates |= ids
        else:
            candidates = set(listings.keys())

        scored = []
        for lid in candidates:
            listing = listings.get(lid)
            if not listing:
                continue
            if not _matches_common(listing, city, type, rooms, minPrice, maxPrice, status):
                continue
            score = 0
            if tokens:
                title = (listing.get("title") or "").lower()
                desc = (listing.get("description") or "").lower()
                geo = " ".join([listing.get("city", ""), listing.get("district", ""),
                                listing.get("address", "")]).lower()
                for token in tokens:
                    if token in title:
                        score += 5
                    if token in desc:
                        score += 2
                    if token in geo:
                        score += 3
            scored.append((score, listing.get("createdAt", ""), listing))

        scored.sort(key=lambda x: (x[0], x[1]), reverse=True)
        total = len(scored)
        page = [item[2] for item in scored[offset:offset + limit]]

    took_ms = round((time.perf_counter() - started) * 1000, 2)
    return {
        "query": q, "total": total, "count": len(page),
        "limit": limit, "offset": offset, "tookMs": took_ms,
        "source": "cqrs-read-model", "data": page,
    }


@app.get("/suggestions", tags=["search"])
def suggestions(q: str = Query(..., min_length=1), limit: int = Query(6, ge=1, le=20)):
    tokens = tokenize(q)
    found: List[str] = []
    seen: Set[str] = set()
    with _lock:
        for listing in listings.values():
            haystack = " ".join([listing.get("title", ""), listing.get("city", ""),
                                 listing.get("district", "")])
            if all(t in haystack.lower() for t in tokens):
                for value in (listing.get("title", ""), listing.get("city", "")):
                    if value and value not in seen:
                        seen.add(value)
                        found.append(value)
            if len(found) >= limit:
                break
    return {"query": q, "count": len(found[:limit]), "data": found[:limit]}


@app.get("/stats", tags=["system"])
def stats():
    with _lock:
        by_status: Dict[str, int] = {}
        for listing in listings.values():
            s = listing.get("status", "UNKNOWN")
            by_status[s] = by_status.get(s, 0) + 1
        return {
            "service": SERVICE_ID, "topic": KAFKA_TOPIC,
            "indexedListings": len(listings), "terms": len(index),
            "projectedEvents": projected_events,
            "lastEventAt": last_event_at,
            "byStatus": by_status,
        }


@app.get("/health", tags=["system"])
def health():
    with _lock:
        return {"status": "ok", "service": SERVICE_ID,
                "indexed": len(listings), "events": projected_events}
