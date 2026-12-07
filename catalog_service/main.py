"""
Catalog Service — CRUD + пагинация + batch-загрузка товаров.
Студент B: Catalog & Infra.
"""

import json
import os
import socket
import tempfile
import threading
import time
import logging
from contextlib import asynccontextmanager, contextmanager
from typing import Dict, Optional

try:
    import fcntl
except ImportError:  # Windows: межпроцессная блокировка недоступна при локальном запуске
    fcntl = None

import requests
from fastapi import FastAPI, HTTPException, Query, Header, Depends
from fastapi.openapi.utils import get_openapi
from pydantic import BaseModel, Field

from observability import instrument_fastapi

CONSUL_URL = os.getenv("CONSUL_URL", "http://consul:8500")
CONSUL_REGISTER = f"{CONSUL_URL}/v1/agent/service/register"
CONSUL_DEREGISTER = f"{CONSUL_URL}/v1/agent/service/deregister"

SERVICE_ID = os.getenv("SERVICE_ID", "catalog-1")
INSTANCE_NAME = os.getenv("INSTANCE_NAME", SERVICE_ID)
SERVICE_NAME = "catalog-service"
PORT = int(os.getenv("PORT", "8000"))
HOST_IP = os.getenv("HOST_IP") or socket.gethostbyname(socket.gethostname())

# Оба инстанса каталога используют один и тот же файл на общем volume.
# Это делает CRUD консистентным при работе через балансировщик (ЛР2).
DATA_FILE = os.getenv("CATALOG_DATA_FILE", "/data/catalog.json")
LOCK_FILE = DATA_FILE + ".lock"

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(SERVICE_ID)

# Расширенный каталог — чтобы GraphQL-агрегация была наглядной
SEED_PRODUCTS: Dict[int, dict] = {
    1:  {"id": 1,  "name": "Laptop",       "price": 1500.0},
    2:  {"id": 2,  "name": "Smartphone",   "price": 800.0},
    3:  {"id": 3,  "name": "Headphones",   "price": 150.0},
    4:  {"id": 4,  "name": "Keyboard",     "price": 75.0},
    5:  {"id": 5,  "name": "Monitor",      "price": 350.0},
    6:  {"id": 6,  "name": "Mouse",        "price": 45.0},
    7:  {"id": 7,  "name": "Webcam",       "price": 120.0},
    8:  {"id": 8,  "name": "Microphone",   "price": 200.0},
    9:  {"id": 9,  "name": "Tablet",       "price": 600.0},
    10: {"id": 10, "name": "Smartwatch",   "price": 250.0},
}

products_db: Dict[int, dict] = dict(SEED_PRODUCTS)
_thread_lock = threading.Lock()


def _read_state() -> Optional[Dict[int, dict]]:
    """Прочитать состояние каталога с общего volume."""
    try:
        with open(DATA_FILE, "r", encoding="utf-8") as f:
            raw = json.load(f)
        return {int(k): v for k, v in raw.items()}
    except FileNotFoundError:
        return None
    except (json.JSONDecodeError, OSError) as e:
        log.warning("Cannot read catalog state from %s: %s", DATA_FILE, e)
        return None


def _write_state(data: Dict[int, dict]) -> None:
    """Атомарно записать состояние каталога (через временный файл)."""
    os.makedirs(os.path.dirname(DATA_FILE), exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(dir=os.path.dirname(DATA_FILE), prefix=".catalog-")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump({str(k): v for k, v in data.items()}, f, ensure_ascii=False)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, DATA_FILE)
    finally:
        if os.path.exists(tmp_path):
            os.unlink(tmp_path)


@contextmanager
def _exclusive():
    """Межпроцессная блокировка (flock) + внутрипроцессная блокировка."""
    with _thread_lock:
        with open(LOCK_FILE, "a+", encoding="utf-8") as lock_fh:
            if fcntl is not None:
                fcntl.flock(lock_fh, fcntl.LOCK_EX)
            try:
                yield
            finally:
                if fcntl is not None:
                    fcntl.flock(lock_fh, fcntl.LOCK_UN)


def _bootstrap_storage() -> None:
    """Инициализировать общий файл начальными данными при первом старте."""
    with _exclusive():
        if _read_state() is None:
            _write_state(SEED_PRODUCTS)
            log.info("Initialized shared catalog storage at %s", DATA_FILE)


def _refresh() -> None:
    """Подтянуть актуальные данные, записанные другим инстансом."""
    data = _read_state()
    if data is not None:
        products_db.clear()
        products_db.update(data)


def _mutate(mutator):
    """Выполнить изменение под блокировкой, перечитав актуальное состояние."""
    with _exclusive():
        data = _read_state()
        if data is None:
            data = dict(products_db)
        result = mutator(data)
        _write_state(data)
        products_db.clear()
        products_db.update(data)
        return result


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
        "ID": SERVICE_ID,
        "Name": SERVICE_NAME,
        "Address": HOST_IP,
        "Port": PORT,
        "Check": {
            "HTTP": f"http://{HOST_IP}:{PORT}/health",
            "Interval": "5s",
            "Timeout": "2s",
            "DeregisterCriticalServiceAfter": "30s",
        },
    }


@asynccontextmanager
async def lifespan(app: FastAPI):
    _bootstrap_storage()
    consul_register_with_retry(build_consul_payload())
    try:
        yield
    finally:
        consul_deregister()


app = FastAPI(
    title=f"Catalog Service ({INSTANCE_NAME})",
    version="2.0.0",
    description=(
        "Каталог товаров. Поддерживает CRUD, пагинацию и batch-выборку "
        "по списку ID (используется GraphQL Gateway для DataLoader'а)."
    ),
    lifespan=lifespan,
    root_path="/api/catalog",
)
instrument_fastapi(app, SERVICE_NAME)


# Схема Bearer добавляется только в OpenAPI, чтобы кнопкой Authorize в
# Swagger UI можно было передать токен. Сама проверка JWT выполняется в
# API Gateway; сервис по-прежнему доверяет заголовкам X-User-*.
def _custom_openapi():
    if app.openapi_schema:
        return app.openapi_schema
    schema = get_openapi(title=app.title, version=app.version,
                         description=app.description, routes=app.routes)
    schema.setdefault("components", {}).setdefault("securitySchemes", {})[
        "BearerAuth"] = {"type": "http", "scheme": "bearer",
                         "bearerFormat": "JWT"}
    schema["security"] = [{"BearerAuth": []}]
    schema["servers"] = [{"url": "/api/catalog"}]
    app.openapi_schema = schema
    return schema


app.openapi = _custom_openapi


class ProductIn(BaseModel):
    name: str = Field(..., min_length=1, description="Название товара")
    price: float = Field(..., ge=0, description="Цена, >= 0")


# ---------- RBAC (ЛР7) ----------
def require_admin(
    x_user_id: Optional[str] = Header(None, alias="X-User-Id", include_in_schema=False),
    x_user_role: Optional[str] = Header(None, alias="X-User-Role", include_in_schema=False),
) -> dict:
    """
    Изменять каталог может только роль admin.

    JWT здесь НЕ проверяется: токен валидирует API Gateway и передаёт
    внутрь заголовки X-User-Id / X-User-Role. Сервис доверяет им,
    потому что доступен только из внутренней docker-сети.
    """
    if not x_user_id or not x_user_role:
        raise HTTPException(status_code=401, detail="Missing gateway identity headers")
    if x_user_role != "admin":
        raise HTTPException(status_code=403, detail="Forbidden: admin role required")
    return {"userId": x_user_id, "role": x_user_role}


@app.get("/health", tags=["system"])
def health_check():
    """Health-check для Consul."""
    return {"status": "ok", "instance_name": INSTANCE_NAME}


@app.get("/products", tags=["products"])
def get_products(
    limit: int = Query(10, ge=1, le=100, description="Размер страницы"),
    offset: int = Query(0, ge=0, description="Смещение"),
    ids: Optional[str] = Query(
        None,
        description="CSV-список ID для batch-загрузки (например, `1,3,5`). "
                    "Если задан — пагинация игнорируется.",
    ),
):
    """
    Список товаров.

    * Без `ids` — постраничная выдача (`limit`, `offset`).
    * С `ids` — batch-выборка конкретных товаров (для DataLoader).
    """
    if ids is not None:
        _refresh()
        try:
            id_list = [int(x) for x in ids.split(",") if x.strip()]
        except ValueError:
            raise HTTPException(status_code=422, detail="ids must be comma-separated integers")
        data = [products_db[i] for i in id_list if i in products_db]
        return {"instance_id": INSTANCE_NAME, "count": len(data), "data": data}

    _refresh()
    all_items = sorted(products_db.values(), key=lambda p: p["id"])
    total = len(all_items)
    page = all_items[offset: offset + limit]
    return {
        "instance_id": INSTANCE_NAME,
        "total": total,
        "limit": limit,
        "offset": offset,
        "count": len(page),
        "data": page,
    }


@app.get("/products/{prod_id}", tags=["products"])
def get_product(prod_id: int):
    """Получить товар по ID."""
    _refresh()
    if prod_id not in products_db:
        raise HTTPException(status_code=404, detail="Product not found")
    return {"instance_id": INSTANCE_NAME, "data": products_db[prod_id]}


@app.post("/products", status_code=201, tags=["products"],
          dependencies=[Depends(require_admin)])
def create_product(product: ProductIn):
    """Создать товар."""
    def _create(data: Dict[int, dict]) -> dict:
        new_id = (max(data.keys()) + 1) if data else 1
        new_product = {"id": new_id, "name": product.name, "price": product.price}
        data[new_id] = new_product
        return new_product

    new_product = _mutate(_create)
    return {"instance_id": INSTANCE_NAME, "data": new_product}


@app.put("/products/{prod_id}", tags=["products"],
         dependencies=[Depends(require_admin)])
def update_product(prod_id: int, product: ProductIn):
    """Обновить товар."""
    def _update(data: Dict[int, dict]):
        if prod_id not in data:
            raise HTTPException(status_code=404, detail="Product not found")
        data[prod_id].update({"name": product.name, "price": product.price})
        return data[prod_id]

    updated = _mutate(_update)
    return {"instance_id": INSTANCE_NAME, "data": updated}


@app.delete("/products/{prod_id}", tags=["products"],
            dependencies=[Depends(require_admin)])
def delete_product(prod_id: int):
    """Удалить товар."""
    def _delete(data: Dict[int, dict]):
        if prod_id not in data:
            raise HTTPException(status_code=404, detail="Product not found")
        del data[prod_id]

    _mutate(_delete)
    return {"instance_id": INSTANCE_NAME, "message": "Deleted"}