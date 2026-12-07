"""
Document Service — проверка документов арендатора.

Сервис инкапсулирует интеграцию с внешней системой (ЕГРН/Госуслуги,
в стенде — registry-stub) и защищает её Circuit Breaker'ом:
  * fail_max=3     — после трёх ошибок цепь OPEN;
  * reset_timeout=15 — через 15 с пробуем HALF-OPEN;
  * success_threshold=1 — одного успеха достаточно для CLOSED.

Пока цепь OPEN, сервис отвечает 503 с decision=PENDING: Saga заявки
не отменяется, а приостанавливается и может быть продолжена повтором.
"""

import os
import socket
import time
import threading
import logging
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Dict, List, Optional

import pybreaker
import requests
from fastapi import FastAPI, HTTPException
from fastapi.openapi.utils import get_openapi
from pydantic import BaseModel, Field

from observability import (
    instrument_fastapi,
    inject,
    DOCUMENT_CHECKS,
    CIRCUIT_STATE_CHANGES,
)

CONSUL_URL = os.getenv("CONSUL_URL", "http://consul:8500")
CONSUL_REGISTER = f"{CONSUL_URL}/v1/agent/service/register"
CONSUL_DEREGISTER = f"{CONSUL_URL}/v1/agent/service/deregister"

SERVICE_ID = os.getenv("SERVICE_ID", "document-1")
SERVICE_NAME = "document-service"
PORT = int(os.getenv("PORT", "8000"))
HOST_IP = os.getenv("HOST_IP") or socket.gethostbyname(socket.gethostname())

REGISTRY_URL = os.getenv("REGISTRY_URL", "http://registry-stub:8000")
REGISTRY_TIMEOUT = float(os.getenv("REGISTRY_TIMEOUT", "2.5"))
CB_FAIL_MAX = int(os.getenv("CB_FAIL_MAX", "3"))
CB_RESET_TIMEOUT = int(os.getenv("CB_RESET_TIMEOUT", "15"))
CB_SUCCESS_THRESHOLD = int(os.getenv("CB_SUCCESS_THRESHOLD", "1"))

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s [%(levelname)s] [document] %(message)s")
log = logging.getLogger("document")

_lock = threading.Lock()
checks_db: Dict[str, dict] = {}


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class CBListener(pybreaker.CircuitBreakerListener):
    def state_change(self, cb, old_state, new_state):
        log.warning("CircuitBreaker[%s]: %s -> %s",
                    cb.name, old_state.name, new_state.name)
        CIRCUIT_STATE_CHANGES.labels(
            service="document-service", breaker=cb.name,
            state=new_state.name).inc()

    def failure(self, cb, exc):
        log.warning("CircuitBreaker[%s]: FAILURE %r; state=%s",
                    cb.name, exc, cb.current_state)

    def success(self, cb):
        log.info("CircuitBreaker[%s]: SUCCESS; state=%s",
                 cb.name, cb.current_state)


registry_breaker = pybreaker.CircuitBreaker(
    fail_max=CB_FAIL_MAX,
    reset_timeout=CB_RESET_TIMEOUT,
    success_threshold=CB_SUCCESS_THRESHOLD,
    listeners=[CBListener()],
    name="registry-egrn",
)


def _call_registry(application_id: str, tenant_id: str,
                   document_ids: List[str], simulate_failure: bool) -> dict:
    """Один вызов внешнего реестра. Любая ошибка считается failure для CB."""
    payload = {
        "applicationId": application_id,
        "tenantId": tenant_id,
        "documentIds": document_ids,
        "simulateFailure": simulate_failure,
    }
    r = requests.post(f"{REGISTRY_URL}/verify", json=payload,
                      headers=inject(), timeout=REGISTRY_TIMEOUT)
    if r.status_code >= 500:
        raise requests.HTTPError(f"registry HTTP {r.status_code}: {r.text[:200]}")
    r.raise_for_status()
    return r.json()


def _store_check(application_id: str, result: dict) -> dict:
    with _lock:
        checks_db[application_id] = result
    return result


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
    consul_register()
    try:
        yield
    finally:
        try:
            requests.put(f"{CONSUL_DEREGISTER}/{SERVICE_ID}", timeout=3)
        except Exception:
            pass


app = FastAPI(
    title="Document Service (Circuit Breaker)",
    version="1.0.0",
    description=("Проверка документов через внешний реестр. "
                 "Circuit Breaker: fail_max=3, reset_timeout=15s."),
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
    schema["servers"] = [{"url": "/api/documents"}]
    app.openapi_schema = schema
    return schema


app.openapi = _custom_openapi


class CheckIn(BaseModel):
    applicationId: str = Field(..., min_length=1)
    tenantId: str = Field(..., min_length=1)
    documentIds: List[str] = Field(default_factory=lambda: ["passport", "income"])
    simulateRegistryFailure: bool = Field(
        False, description="Смоделировать недоступность внешнего реестра")


class CheckOut(BaseModel):
    applicationId: str
    decision: str
    reason: Optional[str] = None
    circuitState: str
    checkedAt: str
    registryReference: Optional[str] = None
    elapsedMs: Optional[float] = None


@app.get("/circuit/state", tags=["system"])
def circuit_state():
    return {
        "name": registry_breaker.name,
        "state": registry_breaker.current_state.upper(),
        "fail_max": registry_breaker.fail_max,
        "reset_timeout": registry_breaker.reset_timeout,
        "success_threshold": registry_breaker.success_threshold,
        "registryUrl": REGISTRY_URL,
    }


@app.post("/circuit/reset", tags=["system"])
def circuit_reset():
    """Ручное закрытие цепи для демонстрации HALF-OPEN → CLOSED."""
    try:
        registry_breaker.close()
    except Exception as e:
        log.warning("Circuit reset failed: %s", e)
    return {"state": registry_breaker.current_state.upper(), "reset": True}


@app.post("/check", response_model=CheckOut, tags=["documents"])
def check_documents(body: CheckIn):
    started = time.perf_counter()
    now = _now()

    # Быстрые бизнес-правила без внешнего вызова.
    if not body.documentIds:
        result = {"applicationId": body.applicationId, "decision": "REJECTED",
                  "reason": "Не загружены документы", "circuitState":
                  registry_breaker.current_state.upper(), "checkedAt": now}
        DOCUMENT_CHECKS.labels(service="document-service", result="rejected").inc()
        return _store_check(body.applicationId, result)

    if "invalid" in body.documentIds:
        result = {"applicationId": body.applicationId, "decision": "REJECTED",
                  "reason": "Документ недействителен (проверка реестра)",
                  "circuitState": registry_breaker.current_state.upper(),
                  "checkedAt": now}
        DOCUMENT_CHECKS.labels(service="document-service", result="rejected").inc()
        return _store_check(body.applicationId, result)

    try:
        registry = registry_breaker.call(
            _call_registry, body.applicationId, body.tenantId,
            body.documentIds, body.simulateRegistryFailure,
        )
    except pybreaker.CircuitBreakerError:
        log.warning("Registry CircuitBreaker OPEN for application %s",
                    body.applicationId)
        result = {"applicationId": body.applicationId, "decision": "PENDING",
                  "reason": "Внешний реестр временно недоступен (Circuit Breaker OPEN)",
                  "circuitState": registry_breaker.current_state.upper(),
                  "checkedAt": now}
        DOCUMENT_CHECKS.labels(service="document-service", result="pending").inc()
        return _store_check(body.applicationId, result)
    except requests.RequestException as e:
        log.error("Registry call failed for application %s: %s",
                  body.applicationId, e)
        result = {"applicationId": body.applicationId, "decision": "PENDING",
                  "reason": f"Ошибка внешнего реестра: {type(e).__name__}",
                  "circuitState": registry_breaker.current_state.upper(),
                  "checkedAt": now}
        DOCUMENT_CHECKS.labels(service="document-service", result="pending").inc()
        return _store_check(body.applicationId, result)

    verified = bool(registry.get("verified"))
    decision = "VERIFIED" if verified else "REJECTED"
    result = {
        "applicationId": body.applicationId,
        "decision": decision,
        "reason": registry.get("reason") if not verified else None,
        "circuitState": registry_breaker.current_state.upper(),
        "checkedAt": now,
        "registryReference": registry.get("reference"),
        "elapsedMs": round((time.perf_counter() - started) * 1000, 2),
    }
    DOCUMENT_CHECKS.labels(service="document-service",
                           result=decision.lower()).inc()
    log.info("Document check application=%s decision=%s state=%s",
             body.applicationId, decision, registry_breaker.current_state.upper())
    return _store_check(body.applicationId, result)


@app.get("/checks/{application_id}", tags=["documents"])
def get_check(application_id: str):
    with _lock:
        result = checks_db.get(application_id)
    if result is None:
        raise HTTPException(status_code=404, detail="Check not found")
    return {"data": result}


@app.get("/health", tags=["system"])
def health():
    with _lock:
        return {"status": "ok", "service": SERVICE_ID,
                "checks": len(checks_db),
                "circuitState": registry_breaker.current_state.upper()}
