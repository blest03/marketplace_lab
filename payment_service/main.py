"""
Payment / Deposit Service.

Два интерфейса:
  * асинхронный RabbitMQ-консьюмер: deposit.requested → deposit.completed /
    deposit.failed (используется Saga заявки);
  * синхронный gRPC CheckPaymentStatus (:50051) — проверка статуса депозита
    из Booking Service (демонстрация gRPC и Circuit Breaker на клиенте).

Сервис идемпотентен по applicationId на уровне бизнес-операции: повторная
доставка сообщения не создаёт второй депозит (в стенде — проверка статуса
на стороне Booking).
"""

import os
import json
import time
import uuid
import logging
from datetime import datetime, timezone
from concurrent import futures

import pika
import grpc

import payment_pb2
import payment_pb2_grpc

from opentelemetry import trace

from observability import (
    setup,
    start_metrics_server,
    extract_grpc,
    extract_amqp,
    amqp_headers,
    PAYMENTS_COMPLETED,
    PAYMENTS_FAILED,
    DEPOSITS_COMPLETED,
    DEPOSITS_FAILED,
)

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/%2F")
EXCHANGE = "rental_events"
QUEUE = "payment_service.deposit_requested"
GRPC_PORT = int(os.getenv("GRPC_PORT", "50051"))

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s [%(levelname)s] [payment] %(message)s")
log = logging.getLogger("payment")

setup("payment-service")
start_metrics_server(9101)


# ============ gRPC server ============

class PaymentServicer(payment_pb2_grpc.PaymentServiceServicer):
    def CheckPaymentStatus(self, request, context):
        ctx = extract_grpc(dict(context.invocation_metadata() or []))
        with trace.get_tracer("payment-service").start_as_current_span(
            "process_deposit", context=ctx
        ) as span:
            span.set_attribute("application.id", str(request.order_id))
            span.set_attribute("deposit.amount", float(request.amount))
            log.info("[gRPC] CheckPaymentStatus application=%s amount=%s simulate_failure=%s",
                     request.order_id, request.amount, request.simulate_failure)

            if request.simulate_failure or request.amount <= 0:
                reason = ("Simulated failure" if request.simulate_failure
                          else "Deposit amount must be positive")
                PAYMENTS_FAILED.labels(service="payment-service").inc()
                DEPOSITS_FAILED.labels(service="payment-service").inc()
                span.set_attribute("deposit.status", "FAILED")
                log.error("[gRPC] Deposit failed: %s", reason)
                context.abort(grpc.StatusCode.UNAVAILABLE, reason)

            tx = str(uuid.uuid4())
            PAYMENTS_COMPLETED.labels(service="payment-service").inc()
            DEPOSITS_COMPLETED.labels(service="payment-service").inc()
            span.set_attribute("deposit.status", "SUCCESS")
            span.set_attribute("transaction.id", tx)
            log.info("[gRPC] Returning SUCCESS tx=%s", tx)
            return payment_pb2.PaymentResponse(
                transaction_id=tx,
                status="SUCCESS",
                message=f"Deposit for application {request.order_id} processed",
            )


def start_grpc_server():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=4))
    payment_pb2_grpc.add_PaymentServiceServicer_to_server(PaymentServicer(), server)
    server.add_insecure_port(f"[::]:{GRPC_PORT}")
    server.start()
    log.info("[gRPC] Server listening on :%d", GRPC_PORT)
    return server


# ============ RabbitMQ consumer (Saga) ============

def _params() -> pika.URLParameters:
    p = pika.URLParameters(RABBITMQ_URL)
    p.heartbeat = 0
    p.blocked_connection_timeout = 30
    return p


def _publish(ch, routing_key: str, payload: dict) -> None:
    ch.basic_publish(
        exchange=EXCHANGE,
        routing_key=routing_key,
        body=json.dumps(payload, ensure_ascii=False),
        properties=pika.BasicProperties(
            delivery_mode=2, content_type="application/json",
            headers=amqp_headers(),
        ),
    )


def on_message(ch, method, properties, body):
    ctx = extract_amqp(properties.headers)
    with trace.get_tracer("payment-service").start_as_current_span(
        "process_deposit_requested", context=ctx
    ) as span:
        try:
            event = json.loads(body)
            app_id = str(event["applicationId"])
            amount = float(event.get("amount", 0))
            force = bool(event.get("forceFailure", False))
        except Exception as e:
            log.error("Bad message: %s", e)
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
            return

        span.set_attribute("application.id", app_id)
        span.set_attribute("deposit.amount", amount)
        log.info("Received DepositRequested application=%s amount=%s forceFailure=%s",
                 app_id, amount, force)
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

        if amount <= 0 or force:
            reason = ("Deposit amount must be positive" if amount <= 0
                      else "Simulated deposit failure")
            PAYMENTS_FAILED.labels(service="payment-service").inc()
            DEPOSITS_FAILED.labels(service="payment-service").inc()
            span.set_attribute("deposit.status", "FAILED")
            _publish(ch, "deposit.failed", {
                "applicationId": app_id, "reason": reason, "failedAt": now})
            log.error("Deposit failed application=%s reason=%s", app_id, reason)
        else:
            tx = str(uuid.uuid4())
            PAYMENTS_COMPLETED.labels(service="payment-service").inc()
            DEPOSITS_COMPLETED.labels(service="payment-service").inc()
            span.set_attribute("deposit.status", "SUCCESS")
            span.set_attribute("transaction.id", tx)
            _publish(ch, "deposit.completed", {
                "applicationId": app_id, "transactionId": tx,
                "amount": amount, "completedAt": now})
            log.info("Deposit completed application=%s tx=%s", app_id, tx)

        ch.basic_ack(delivery_tag=method.delivery_tag)


def run_rabbitmq_consumer():
    while True:
        try:
            conn = pika.BlockingConnection(_params())
            ch = conn.channel()
            ch.exchange_declare(exchange=EXCHANGE, exchange_type="topic", durable=True)
            ch.queue_declare(queue=QUEUE, durable=True)
            ch.queue_bind(exchange=EXCHANGE, queue=QUEUE,
                          routing_key="deposit.requested")
            ch.basic_qos(prefetch_count=1)
            ch.basic_consume(queue=QUEUE, on_message_callback=on_message)
            log.info("RabbitMQ consumer started, queue=%s", QUEUE)
            ch.start_consuming()
        except Exception as e:
            log.warning("AMQP connection error: %s; retry in 5s", e)
            time.sleep(5)


def main():
    grpc_server = start_grpc_server()
    try:
        run_rabbitmq_consumer()
    except KeyboardInterrupt:
        grpc_server.stop(0)


if __name__ == "__main__":
    main()
