"""
API Gateway (ЛР7).

Единая точка входа для клиентских запросов:
  Client -> Nginx (edge) -> API Gateway -> Internal Service

Что делает шлюз:
  1. Rate limiting по IP (sliding window):
       - общий лимит:  RATE_LIMIT_MAX запросов за RATE_LIMIT_WINDOW секунд;
       - строгий лимит для /api/auth/login: LOGIN_RATE_LIMIT_MAX.
     На каждый ответ добавляются заголовки
       X-RateLimit-Limit, X-RateLimit-Remaining, X-RateLimit-Reset.
     При превышении — 429 Too Many Requests + Retry-After.
  2. Для защищённых маршрутов проверяет Authorization: Bearer <JWT>,
     валидирует подпись и срок действия (exp).
  3. Извлекает sub (userId) и role из токена и передаёт их внутренним
     сервисам через заголовки X-User-Id, X-User-Role, X-User-Email.
  4. Проксирует запрос в нужный сервис (Listing Catalog — round-robin по двум
     инстансам), снимая префикс /api/<service> (/api/listings/1 -> /1).

Внутренние сервисы JWT не проверяют: они доверяют заголовкам шлюза и
выполняют только RBAC-проверку роли.
"""

import os
import time
import logging
import threading
from collections import deque
from contextlib import asynccontextmanager
from typing import Deque, Dict, List, Optional, Tuple

import httpx
import jwt
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response

from observability import instrument_fastapi, inject

# ---------- Настройки ----------
SERVICE_ID = os.getenv("SERVICE_ID", "api-gateway-1")
PORT = int(os.getenv("PORT", "8000"))

JWT_SECRET = os.getenv("JWT_SECRET", "")
JWT_ALGORITHM = os.getenv("JWT_ALGORITHM", "HS256")
if not JWT_SECRET:
    raise RuntimeError("JWT_SECRET is not set")

AUTH_URL = os.getenv("AUTH_URL", "http://auth:8000")
LISTING_URLS = [u.strip() for u in os.getenv(
    "LISTING_URLS", "http://listing-1:8001,http://listing-2:8002").split(",") if u.strip()]
SEARCH_URL = os.getenv("SEARCH_URL", "http://search:8000")
BOOKING_URL = os.getenv("BOOKING_URL", "http://booking:8000")
DOCUMENT_URL = os.getenv("DOCUMENT_URL", "http://document:8000")
ES_URL = os.getenv("ES_URL", "http://booking-es:8000")
ANALYTICS_URL = os.getenv("ANALYTICS_URL", "http://analytics:8000")

RATE_LIMIT_MAX = int(os.getenv("RATE_LIMIT_MAX", "100"))
RATE_LIMIT_WINDOW = int(os.getenv("RATE_LIMIT_WINDOW", "900"))
LOGIN_RATE_LIMIT_MAX = int(os.getenv("LOGIN_RATE_LIMIT_MAX", "5"))

PROXY_TIMEOUT = float(os.getenv("PROXY_TIMEOUT", "10"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(SERVICE_ID)

# ---------- Маршрутизация ----------
# Порядок важен: проверяем самые длинные префиксы.
ROUTES: List[Tuple[str, List[str]]] = [
    ("/api/auth", [AUTH_URL]),
    ("/api/listings", LISTING_URLS),
    ("/api/search", [SEARCH_URL]),
    ("/api/applications", [BOOKING_URL]),
    ("/api/documents", [DOCUMENT_URL]),
    ("/api/es", [ES_URL]),
    ("/api/analytics", [ANALYTICS_URL]),
]

# Короткие алиасы для клиентов и демонстраций.
ALIASES = {
    "/auth": "/api/auth",
    "/listings": "/api/listings",
    "/search": "/api/search",
    "/applications": "/api/applications",
    "/documents": "/api/documents",
    "/es": "/api/es",
    "/analytics": "/api/analytics",
}

# Публичные маршруты — JWT не требуется.
PUBLIC_PATHS = {
    "/health",
    "/docs",
    "/openapi.json",
    "/redoc",
    "/api/auth/register",
    "/api/auth/login",
    "/api/auth/health",
}

# Каталог и поиск доступны без авторизации (GET). Заявки, документы,
# аналитика и Event Store — только с JWT.
PUBLIC_GET_PREFIXES = ("/api/listings", "/api/search", "/api/analytics")

# Страницы документации открыты без токена, чтобы Swagger UI можно было
# использовать для демонстрации: бизнес-эндпоинты при этом защищены.
DOC_SUFFIXES = ("/docs", "/redoc", "/openapi.json")

LOGIN_PATH = "/api/auth/login"

HOP_BY_HOP = {
    "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
    "te", "trailers", "transfer-encoding", "upgrade", "content-length",
    "content-encoding", "host",
}


class SlidingWindowLimiter:
    """Sliding-window счётчик запросов в памяти процесса."""

    def __init__(self, limit: int, window_seconds: int):
        self.limit = limit
        self.window = window_seconds
        self._hits: Dict[str, Deque[float]] = {}
        self._lock = threading.Lock()

    def check(self, key: str) -> Tuple[bool, int, int]:
        """
        Возвращает (allowed, remaining, reset_in_seconds).
        При отказе запрос в окно не добавляется.
        """
        now = time.time()
        with self._lock:
            q = self._hits.setdefault(key, deque())
            while q and q[0] <= now - self.window:
                q.popleft()

            if len(q) >= self.limit:
                reset = max(1, int(self.window - (now - q[0])))
                return False, 0, reset

            q.append(now)
            reset = max(1, int(self.window - (now - q[0])))
            return True, self.limit - len(q), reset


general_limiter = SlidingWindowLimiter(RATE_LIMIT_MAX, RATE_LIMIT_WINDOW)
login_limiter = SlidingWindowLimiter(LOGIN_RATE_LIMIT_MAX, RATE_LIMIT_WINDOW)

_rr_index: Dict[str, int] = {}
_rr_lock = threading.Lock()


def _next_backend(prefix: str, urls: List[str]) -> str:
    if len(urls) == 1:
        return urls[0]
    with _rr_lock:
        idx = _rr_index.get(prefix, 0)
        _rr_index[prefix] = (idx + 1) % len(urls)
    return urls[idx]


def normalize_path(path: str) -> str:
    for alias, real in ALIASES.items():
        if path == alias or path.startswith(alias + "/"):
            return real + path[len(alias):]
    return path


def rate_headers(limit: int, remaining: int, reset_in: int) -> Dict[str, str]:
    return {
        "X-RateLimit-Limit": str(limit),
        "X-RateLimit-Remaining": str(remaining),
        "X-RateLimit-Reset": str(int(time.time()) + reset_in),
    }


def client_ip(request: Request) -> str:
    xff = request.headers.get("x-forwarded-for")
    if xff:
        return xff.split(",")[0].strip()
    return request.client.host if request.client else "unknown"


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.client = httpx.AsyncClient(timeout=PROXY_TIMEOUT)
    log.info("Gateway started: rate limit %d/%ds, login %d/%ds",
             RATE_LIMIT_MAX, RATE_LIMIT_WINDOW,
             LOGIN_RATE_LIMIT_MAX, RATE_LIMIT_WINDOW)
    try:
        yield
    finally:
        await app.state.client.aclose()


app = FastAPI(title="API Gateway (JWT + RBAC + Rate Limiting + Failover)",
              lifespan=lifespan)
instrument_fastapi(app, "api-gateway")


@app.get("/health")
def health():
    return {
        "status": "ok",
        "service": SERVICE_ID,
        "rateLimit": {"limit": RATE_LIMIT_MAX, "window": RATE_LIMIT_WINDOW},
        "loginRateLimit": {"limit": LOGIN_RATE_LIMIT_MAX, "window": RATE_LIMIT_WINDOW},
    }


@app.api_route(
    "/{path:path}",
    methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "HEAD"],
)
async def gateway(path: str, request: Request):
    raw_path = "/" + path
    path = normalize_path(raw_path)
    ip = client_ip(request)
    is_login = path == LOGIN_PATH

    # ---------- 1. Rate limiting ----------
    if is_login:
        # Для логина действует отдельная, более строгая политика.
        allowed, remaining, reset_in = login_limiter.check(ip)
        limit_for_headers = LOGIN_RATE_LIMIT_MAX
    else:
        allowed, remaining, reset_in = general_limiter.check(ip)
        limit_for_headers = RATE_LIMIT_MAX

    headers = rate_headers(limit_for_headers, remaining, reset_in)
    if not allowed:
        headers["Retry-After"] = str(reset_in)
        log.warning("Rate limit exceeded ip=%s path=%s", ip, path)
        return JSONResponse(
            status_code=429,
            content={
                "detail": "Too Many Requests",
                "message": f"Limit {limit_for_headers} requests per "
                           f"{RATE_LIMIT_WINDOW}s exceeded. Retry later.",
                "retryAfter": reset_in,
            },
            headers=headers,
        )

    # ---------- 2. JWT validation ----------
    identity: Optional[dict] = None
    is_public_get = (
        request.method == "GET"
        and any(path == p or path.startswith(p + "/") for p in PUBLIC_GET_PREFIXES)
    )
    is_public_health = path.endswith("/health")
    if path not in PUBLIC_PATHS and not path.endswith(DOC_SUFFIXES) \
            and not is_public_get and not is_public_health:
        auth = request.headers.get("authorization", "")
        if not auth.startswith("Bearer "):
            return JSONResponse(
                status_code=401,
                content={"detail": "Unauthorized", "message": "Missing Bearer token"},
                headers=headers,
            )
        token = auth.split(" ", 1)[1].strip()
        try:
            identity = jwt.decode(
                token,
                JWT_SECRET,
                algorithms=[JWT_ALGORITHM],
                options={"require": ["exp", "sub"]},
            )
        except jwt.ExpiredSignatureError:
            return JSONResponse(
                status_code=401,
                content={"detail": "Unauthorized", "message": "Token expired"},
                headers=headers,
            )
        except jwt.InvalidTokenError as e:
            return JSONResponse(
                status_code=401,
                content={"detail": "Unauthorized", "message": f"Invalid token: {e}"},
                headers=headers,
            )

    # ---------- 3. Определяем целевой сервис ----------
    target_base = None
    rest = "/"
    candidates: List[str] = []
    for prefix, urls in ROUTES:
        if path == prefix or path.startswith(prefix + "/"):
            rest = path[len(prefix):] or "/"
            target_base = _next_backend(prefix, urls)
            # ЛР9: failover — пробуем выбранный бэкенд, затем остальные.
            candidates = [target_base] + [u for u in urls if u != target_base]
            break

    if target_base is None:
        return JSONResponse(
            status_code=404,
            content={"detail": "Not Found", "message": f"No route for {path}"},
            headers=headers,
        )

    url = target_base.rstrip("/") + rest

    # ---------- 4. Заголовки для внутреннего сервиса ----------
    fwd_headers = {
        k: v for k, v in request.headers.items()
        if k.lower() not in HOP_BY_HOP
        and not k.lower().startswith("x-user-")
        and k.lower() != "authorization"
    }
    # ЛР8: продолжаем trace context в исходящем запросе (W3C traceparent).
    fwd_headers.update(inject())
    if identity is not None:
        fwd_headers["X-User-Id"] = str(identity["sub"])
        fwd_headers["X-User-Role"] = str(identity.get("role", "user"))
        if identity.get("email"):
            fwd_headers["X-User-Email"] = str(identity["email"])

    body = await request.body()

    # ---------- 5. Проксирование (с failover по списку бэкендов) ----------
    url = target_base.rstrip("/") + rest
    resp = None
    for backend in candidates:
        url = backend.rstrip("/") + rest
        try:
            resp = await request.app.state.client.request(
                request.method,
                url,
                params=request.query_params,
                content=body,
                headers=fwd_headers,
            )
            break
        except httpx.HTTPError as e:
            log.warning("Upstream %s unavailable, trying next backend: %s", url, e)
    if resp is None:
        log.error("All upstreams failed for %s %s", request.method, path)
        return JSONResponse(
            status_code=502,
            content={"detail": "Bad Gateway", "message": "All upstreams unavailable"},
            headers=headers,
        )

    resp_headers = {
        k: v for k, v in resp.headers.items() if k.lower() not in HOP_BY_HOP
    }
    resp_headers.update(headers)

    log.info(
        "%s %s -> %s %d user=%s role=%s remaining=%s",
        request.method, path, url, resp.status_code,
        identity.get("sub") if identity else "-",
        identity.get("role") if identity else "-",
        resp_headers.get("X-RateLimit-Remaining"),
    )

    return Response(
        content=resp.content,
        status_code=resp.status_code,
        headers=resp_headers,
        media_type=resp.headers.get("content-type"),
    )
