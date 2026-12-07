"""
Observability module for marketplace lab (ЛР8).

Даёт три вещи:
  1. Структурированные JSON-логи с полями service_name / level / trace_id / span_id.
  2. Распределённую трассировку OpenTelemetry + W3C propagation (traceparent)
     с экспортом в Jaeger через OTLP/HTTP.
  3. Метрики Prometheus: http_requests_total, http_request_duration_seconds,
     errors_total и бизнес-счётчики заказов/оплат/отмен.

Использование:
    from observability import instrument_fastapi, setup, ...
    app = FastAPI(...)
    instrument_fastapi(app, "auth-service")     # логи, трейсинг, /metrics, middleware

Для сервисов без HTTP-сервера:
    setup("payment-service")
    start_metrics_server(9101)
"""

import os
import json
import re
import time
import logging
from datetime import datetime, timezone

from prometheus_client import (
    Counter,
    Histogram,
    generate_latest,
    CONTENT_TYPE_LATEST,
    start_http_server,
)

from opentelemetry import trace
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.sdk.trace.sampling import ALWAYS_ON
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from opentelemetry.baggage.propagation import W3CBaggagePropagator
from opentelemetry.propagators.composite import CompositePropagator
from opentelemetry.propagate import set_global_textmap
from opentelemetry.context import Context


OTLP_ENDPOINT = os.getenv(
    "OTEL_EXPORTER_OTLP_ENDPOINT", "http://jaeger:4318"
)
# HTTP-exporter использует endpoint как есть, поэтому добавляем путь сигналов.
if not OTLP_ENDPOINT.rstrip("/").endswith("/v1/traces"):
    OTLP_ENDPOINT = OTLP_ENDPOINT.rstrip("/") + "/v1/traces"

PROPAGATOR = CompositePropagator(
    [TraceContextTextMapPropagator(), W3CBaggagePropagator()]
)

# ---------- Метрики ----------
REQUEST_COUNT = Counter(
    "http_requests_total",
    "Total number of HTTP requests",
    ["method", "endpoint", "status"],
)
REQUEST_LATENCY = Histogram(
    "http_request_duration_seconds",
    "HTTP request latency in seconds",
    ["method", "endpoint"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10),
)
ERRORS_TOTAL = Counter(
    "errors_total",
    "Total number of errors",
    ["service", "type"],
)
ORDERS_CREATED = Counter(
    "orders_created_total", "Number of created orders", ["service"]
)
PAYMENTS_COMPLETED = Counter(
    "payments_completed_total", "Number of successfully processed payments", ["service"]
)
PAYMENTS_FAILED = Counter(
    "payments_failed_total", "Number of failed payments", ["service"]
)
ORDERS_CANCELLED = Counter(
    "orders_cancelled_total", "Number of cancelled orders", ["service"]
)

# ---------- Бизнес-метрики платформы аренды ----------
LISTINGS_CREATED = Counter(
    "listings_created_total", "Number of created listings", ["service"]
)
LISTINGS_UPDATED = Counter(
    "listings_updated_total", "Number of updated listings", ["service"]
)
APPLICATIONS_CREATED = Counter(
    "applications_created_total", "Number of created rental applications", ["service"]
)
APPLICATIONS_CONFIRMED = Counter(
    "applications_confirmed_total", "Number of confirmed rental applications", ["service"]
)
APPLICATIONS_REJECTED = Counter(
    "applications_rejected_total", "Number of rejected rental applications", ["service"]
)
APPLICATIONS_CANCELLED = Counter(
    "applications_cancelled_total", "Number of cancelled rental applications", ["service"]
)
DEPOSITS_COMPLETED = Counter(
    "deposits_completed_total", "Number of successfully charged deposits", ["service"]
)
DEPOSITS_FAILED = Counter(
    "deposits_failed_total", "Number of failed deposits", ["service"]
)
DOCUMENT_CHECKS = Counter(
    "document_checks_total", "Number of document verification checks", ["service", "result"]
)
CIRCUIT_STATE_CHANGES = Counter(
    "circuit_state_changes_total", "Circuit breaker state transitions",
    ["service", "breaker", "state"],
)


# ---------- JSON-логирование ----------
class JsonFormatter(logging.Formatter):
    """Один JSON-объект на строку; trace_id/span_id берутся из активного span."""

    def __init__(self, service_name: str):
        super().__init__()
        self.service_name = service_name

    def format(self, record: logging.LogRecord) -> str:
        span = trace.get_current_span()
        ctx = span.get_span_context()
        payload = {
            "timestamp": datetime.fromtimestamp(record.created, timezone.utc).isoformat(),
            "level": record.levelname.lower(),
            "service_name": self.service_name,
            "message": record.getMessage(),
            "logger": record.name,
        }
        if ctx.is_valid:
            payload["trace_id"] = format(ctx.trace_id, "032x")
            payload["span_id"] = format(ctx.span_id, "016x")
        else:
            payload["trace_id"] = None
            payload["span_id"] = None
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        extra = getattr(record, "obs_extra", None)
        if extra:
            payload.update(extra)
        return json.dumps(payload, ensure_ascii=False)


_SERVICE_NAME = "unknown"


def setup_logging(service_name: str) -> None:
    """Заменяем стандартные обработчики на JSON-форматтер."""
    global _SERVICE_NAME
    _SERVICE_NAME = service_name
    root = logging.getLogger()
    for h in list(root.handlers):
        root.removeHandler(h)
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter(service_name))
    root.addHandler(handler)
    root.setLevel(logging.INFO)


def setup_tracing(service_name: str) -> None:
    """TracerProvider + OTLP-экспортер + W3C propagation."""
    provider = TracerProvider(
        sampler=ALWAYS_ON,
        resource=Resource.create({"service.name": service_name}),
    )
    provider.add_span_processor(
        BatchSpanProcessor(OTLPSpanExporter(endpoint=OTLP_ENDPOINT))
    )
    trace.set_tracer_provider(provider)
    set_global_textmap(PROPAGATOR)


def setup(service_name: str) -> None:
    setup_logging(service_name)
    setup_tracing(service_name)


def start_metrics_server(port: int) -> None:
    """Отдаём /metrics для сервисов без FastAPI (payment, notification)."""
    start_http_server(port)


# ----------Propagation helpers ----------

def inject_headers(carrier: dict | None = None) -> dict:
    """Внедрить активный trace context в заголовки исходящего HTTP-запроса."""
    out = {} if carrier is None else carrier
    PROPAGATOR.inject(out)
    return out


def inject() -> dict:
    return inject_headers()


def extract_headers(headers: dict) -> Context:
    return PROPAGATOR.extract(dict(headers))


def grpc_metadata() -> list[tuple[str, str]]:
    carrier: dict[str, str] = {}
    PROPAGATOR.inject(carrier)
    return [(k, v) for k, v in carrier.items()]


def extract_grpc(metadata) -> Context:
    carrier = {
        k: v for k, v in dict(metadata or {}).items()
        if k.lower() in ("traceparent", "tracestate", "baggage")
    }
    return PROPAGATOR.extract(carrier)


def amqp_headers() -> dict[str, str]:
    carrier: dict[str, str] = {}
    PROPAGATOR.inject(carrier)
    return carrier


def extract_amqp(headers) -> Context:
    return PROPAGATOR.extract(dict(headers or {}))


def normalize_endpoint(path: str) -> str:
    """Снижаем кардинальность метки endpoint: /orders/123 -> /orders/{id}."""
    path = re.sub(r"/\d+(?=\b|/)", "/{id}", path)
    path = re.sub(r"/[0-9a-f]{8}-[0-9a-f-]{27,}", "/{uuid}", path)
    return path


def instrument_fastapi(app, service_name: str) -> None:
    """
    Логи + трассировка + /metrics + middleware для FastAPI-приложения.
    Вызывать сразу после создания app, ДО регистрации остальных маршрутов
    (иначе catch-all маршрут шлюза перехватит /metrics).
    """
    setup(service_name)
    tracer = trace.get_tracer(service_name)

    @app.middleware("http")
    async def observability_middleware(request, call_next):
        parent = PROPAGATOR.extract(dict(request.headers))
        endpoint = normalize_endpoint(request.url.path)
        with tracer.start_as_current_span(
            f"{request.method} {endpoint}", context=parent
        ) as span:
            started = time.perf_counter()
            status = 500
            response = None
            try:
                response = await call_next(request)
                status = response.status_code
            except Exception:
                ERRORS_TOTAL.labels(service=_SERVICE_NAME, type="unhandled").inc()
                raise
            finally:
                elapsed = time.perf_counter() - started
                REQUEST_COUNT.labels(
                    method=request.method, endpoint=endpoint, status=str(status)
                ).inc()
                REQUEST_LATENCY.labels(method=request.method, endpoint=endpoint).observe(
                    elapsed
                )
                if status >= 400:
                    ERRORS_TOTAL.labels(
                        service=_SERVICE_NAME, type=f"http_{status}"
                    ).inc()
                span.set_attribute("http.method", request.method)
                span.set_attribute("http.route", endpoint)
                span.set_attribute("http.status_code", status)
                span.set_attribute("service.name", _SERVICE_NAME)
                # Ответ тоже несёт traceparent — удобно для correlation.
                if response is not None:
                    carrier: dict[str, str] = {}
                    PROPAGATOR.inject(carrier)
                    for k, v in carrier.items():
                        response.headers.setdefault(k, v)
            return response

    @app.get("/metrics", include_in_schema=False)
    def metrics_endpoint():
        from fastapi.responses import Response

        return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)
