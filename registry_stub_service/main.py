"""
Registry Stub — имитация внешней системы ЕГРН/Госуслуг.

Нужен, чтобы на защите детерминированно показать:
  * недоступность внешнего сервиса (mode=fail) → Circuit Breaker;
  * отказ в проверке документов (mode=reject) → компенсация Saga;
  * медленный ответ (mode=slow) → таймаут и OPEN.

Это НЕ бизнес-микросервис платформы, а внешняя система-заглушка.
"""

import os
import time
import uuid
import logging
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from fastapi import FastAPI, Query
from fastapi.responses import JSONResponse

from observability import instrument_fastapi

PORT = int(os.getenv("PORT", "8000"))
MODE = os.getenv("REGISTRY_MODE", "ok")  # ok | fail | reject | slow

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s [%(levelname)s] [registry-stub] %(message)s")
log = logging.getLogger("registry-stub")


@asynccontextmanager
async def lifespan(app: FastAPI):
    log.info("Registry stub started, mode=%s", MODE)
    yield


app = FastAPI(title="ЕГРН Registry Stub", version="1.0.0", lifespan=lifespan)
instrument_fastapi(app, "registry-stub")


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


@app.get("/control", tags=["demo"])
def get_control():
    return {"mode": MODE, "modes": ["ok", "fail", "reject", "slow"]}


@app.post("/control", tags=["demo"])
def set_control(mode: str = Query(..., pattern="^(ok|fail|reject|slow)$")):
    global MODE
    MODE = mode
    log.warning("Registry mode changed to %s", MODE)
    return {"mode": MODE, "updatedAt": _now()}


@app.post("/verify", tags=["registry"])
def verify(payload: dict):
    global MODE
    application_id = str(payload.get("applicationId", ""))
    document_ids = payload.get("documentIds") or []
    simulate = bool(payload.get("simulateFailure"))

    log.info("Verify application=%s docs=%s mode=%s simulate=%s",
             application_id, document_ids, MODE, simulate)

    if MODE == "slow":
        time.sleep(3.0)
    if MODE == "fail" or simulate:
        return JSONResponse(
            status_code=503,
            content={"error": "registry_unavailable",
                     "message": "ЕГРН временно недоступен", "mode": MODE},
        )
    if MODE == "reject" or "invalid" in document_ids:
        return {
            "verified": False,
            "reason": "ЕГРН: документ недействителен или истёк срок действия",
            "reference": None,
            "checkedAt": _now(),
        }

    return {
        "verified": True,
        "reference": f"EGRN-{uuid.uuid4().hex[:10].upper()}",
        "checkedAt": _now(),
    }


@app.get("/health", tags=["system"])
def health():
    return {"status": "ok", "service": "registry-stub", "mode": MODE}
