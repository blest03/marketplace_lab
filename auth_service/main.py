"""
Auth Service (ЛР7) — регистрация, аутентификация, выпуск JWT.

Эндпоинты (внутри контейнера): /register, /login, /me, /health
Через API Gateway доступны как /api/auth/register, /api/auth/login, ...
  (алиас /auth/* также поддерживается Nginx).

JWT claims:
  sub   — идентификатор пользователя (UUID)
  email — e-mail пользователя
  role  — роль: tenant | landlord | admin
  iat   — время выпуска
  exp   — срок действия
  iss   — издатель токена (auth-service)

Пароли хранятся ТОЛЬКО в виде bcrypt-хеша. Секрет JWT берётся из
переменной окружения JWT_SECRET и не имеет значения по умолчанию:
без явно заданного секрета сервис не стартует.
"""

import os
import socket
import time
import uuid
import logging
from datetime import datetime, timedelta, timezone
from contextlib import asynccontextmanager
from typing import Dict, Literal

import requests
import jwt
from passlib.context import CryptContext
from fastapi import FastAPI, HTTPException, Header
from pydantic import BaseModel, Field

from observability import instrument_fastapi


# ---------- Настройки ----------
CONSUL_URL = os.getenv("CONSUL_URL", "http://consul:8500")
CONSUL_REGISTER = f"{CONSUL_URL}/v1/agent/service/register"
CONSUL_DEREGISTER = f"{CONSUL_URL}/v1/agent/service/deregister"

SERVICE_ID = os.getenv("SERVICE_ID", "auth-1")
SERVICE_NAME = "auth-service"
PORT = int(os.getenv("PORT", "8000"))
HOST_IP = os.getenv("HOST_IP") or socket.gethostbyname(socket.gethostname())

SECRET_KEY = os.getenv("JWT_SECRET", "")
JWT_ALGORITHM = "HS256"
JWT_ISSUER = "auth-service"
JWT_TTL_HOURS = int(os.getenv("JWT_TTL_HOURS", "1"))

if not SECRET_KEY:
    raise RuntimeError(
        "JWT_SECRET is not set. Define it in the environment (.env) — "
        "hardcoded secrets are not allowed."
    )

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(SERVICE_ID)

# ---------- Хэширование паролей (passlib + bcrypt) ----------
pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")

# ---------- In-memory хранилище: email -> запись пользователя ----------
# В production здесь была бы таблица users (PostgreSQL) с UNIQUE(email).
users_db: Dict[str, dict] = {}


# ---------- Service Discovery ----------
def consul_register_with_retry(payload: dict, retries: int = 15, delay: float = 2.0) -> None:
    for attempt in range(1, retries + 1):
        try:
            r = requests.put(CONSUL_REGISTER, json=payload, timeout=3)
            if r.status_code == 200:
                log.info("Registered in Consul as %s", SERVICE_ID)
                return
            log.warning("Consul register status=%s body=%s", r.status_code, r.text)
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


# ---------- Lifespan ----------
@asynccontextmanager
async def lifespan(app: FastAPI):
    consul_register_with_retry(build_consul_payload())
    try:
        yield
    finally:
        consul_deregister()


app = FastAPI(title="Auth Service (JWT)", lifespan=lifespan, root_path="/api/auth")
instrument_fastapi(app, SERVICE_NAME)


# ---------- Models ----------
class RegisterIn(BaseModel):
    email: str = Field(..., min_length=3, description="E-mail пользователя")
    password: str = Field(..., min_length=6, description="Пароль, минимум 6 символов")
    role: Literal["tenant", "landlord", "admin"] = Field(
        "tenant", description="Роль: tenant (арендатор), landlord (арендодатель), admin")


class LoginIn(BaseModel):
    email: str = Field(..., min_length=3)
    password: str = Field(..., min_length=1)


def _normalize_email(email: str) -> str:
    email = email.strip().lower()
    if "@" not in email or email.startswith("@") or email.endswith("@"):
        raise HTTPException(status_code=422, detail="Invalid email format")
    return email


# ---------- Routes ----------
@app.get("/health")
def health_check():
    return {"status": "ok", "service": SERVICE_ID, "users": len(users_db)}


@app.post("/register", status_code=201)
def register(user: RegisterIn):
    """Регистрация. Пароль хешируется bcrypt, plaintext не сохраняется."""
    email = _normalize_email(user.email)
    if email in users_db:
        raise HTTPException(status_code=409, detail="User with this email already exists")

    user_id = str(uuid.uuid4())
    users_db[email] = {
        "id": user_id,
        "email": email,
        "role": user.role,
        "password_hash": pwd_context.hash(user.password),
        "created_at": datetime.now(timezone.utc).isoformat(),
    }
    log.info("Registered user id=%s email=%s role=%s", user_id, email, user.role)
    return {"id": user_id, "email": email, "role": user.role, "service": SERVICE_ID}


@app.post("/login")
def login(user: LoginIn):
    """Проверка пароля и выпуск JWT с claims sub/email/role/exp/iss."""
    email = _normalize_email(user.email)
    record = users_db.get(email)
    if not record or not pwd_context.verify(user.password, record["password_hash"]):
        raise HTTPException(status_code=401, detail="Invalid email or password")

    now = datetime.now(timezone.utc)
    expires = now + timedelta(hours=JWT_TTL_HOURS)
    payload = {
        "sub": record["id"],
        "email": record["email"],
        "role": record["role"],
        "iat": int(now.timestamp()),
        "exp": int(expires.timestamp()),
        "iss": JWT_ISSUER,
    }
    token = jwt.encode(payload, SECRET_KEY, algorithm=JWT_ALGORITHM)
    log.info("Login ok email=%s role=%s", email, record["role"])
    return {
        "access_token": token,
        "token_type": "Bearer",
        "expires_in": JWT_TTL_HOURS * 3600,
        "role": record["role"],
        "service": SERVICE_ID,
    }


@app.get("/me")
def get_me(
    x_user_id: str = Header(None, alias="X-User-Id"),
    x_user_role: str = Header(None, alias="X-User-Role"),
    x_user_email: str = Header(None, alias="X-User-Email"),
):
    """
    Кто я. JWT здесь НЕ проверяется: заголовки проставляет API Gateway
    после валидации токена. Прямой доступ к сервису возможен только
    из внутренней docker-сети.
    """
    if not x_user_id or not x_user_role:
        raise HTTPException(status_code=401, detail="Missing gateway identity headers")
    return {
        "userId": x_user_id,
        "role": x_user_role,
        "email": x_user_email,
        "service": SERVICE_ID,
    }
