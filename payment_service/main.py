"""
Payment Service
  ЛР4: консьюмер RabbitMQ (Saga).
  ЛР5: gRPC-сервер CheckPaymentStatus на :50051 — параллельно.

simulate_failure=true → context.abort(UNAVAILABLE) — чтобы Circuit Breaker
на стороне Order зафиксировал ошибку и перешёл в OPEN.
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
)

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/%2F")
EXCHANGE     = "marketplace_events"
QUEUE        = "payment_service.order_created"
GRPC_PORT    = int(os.getenv("GRPC_PORT", "50051"))

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s [%(levelname)s] [payment] %(message)s")
log = logging.getLogger("payment")

setup("payment-service")
start_metrics_server(9101)


# ============ gRPC server ============

class PaymentServicer(payment_pb2_grpc.PaymentServiceServicer):
    """Реализация CheckPaymentStatus."""

    def CheckPaymentStatus(self, request, context):
        ctx = extract_grpc(dict(context.invocation_metadata() or []))
        with trace.get_tracer("payment-service").start_as_current_span(
            "process_payment", context=ctx
        ) as span:
            span.set_attribute("order.id", str(request.order_id))
            span.set_attribute("order.amount", float(request.amount))
            log.info("[gRPC] CheckPaymentStatus order_id=%s amount=%s simulate_failure=%s",
                     request.order_id, request.amount, request.simulate_failure)

            if request.simulate_failure or request.amount < 0:
                reason = ("Simulated failure" if request.simulate_failure
                          else "Negative amount")
                PAYMENTS_FAILED.labels(service="payment-service").inc()
                span.set_attribute("payment.status", "FAILED")
                log.error("[gRPC] Payment failed, aborting with UNAVAILABLE: %s", reason)
                context.abort(grpc.StatusCode.UNAVAILABLE, reason)

            tx = str(uuid.uuid4())
            PAYMENTS_COMPLETED.labels(service="payment-service").inc()
            span.set_attribute("payment.status", "SUCCESS")
            span.set_attribute("transaction.id", tx)
            log.info("[gRPC] Returning SUCCESS tx=%s", tx)
            return payment_pb2.PaymentResponse(
                transaction_id=tx,
                status="SUCCESS",
                message=f"Payment for order {request.order_id} processed",
            )


def start_grpc_server():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=4))
    payment_pb2_grpc.add_PaymentServiceServicer_to_server(PaymentServicer(), server)
    server.add_insecure_port(f"[::]:{GRPC_PORT}")
    server.start()
    log.info("[gRPC] Server listening on :%d", GRPC_PORT)
    return server


# ============ RabbitMQ consumer (ЛР4, не меняем) ============

def _params() -> pika.URLParameters:
    p = pika.URLParameters(RABBITMQ_URL)
    p.heartbeat = 0
    p.blocked_connection_timeout = 30
    return p


def _publish(ch, routing_key: str, payload: dict) -> None:
    ch.basic_publish(
        exchange=EXCHANGE,
        routing_key=routing_key,
        body=json.dumps(payload),
        properties=pika.BasicProperties(
            delivery_mode=2, content_type="application/json",
            headers=amqp_headers(),
        ),
    )


def on_message(ch, method, properties, body):
    ctx = extract_amqp(properties.headers)
    with trace.get_tracer("payment-service").start_as_current_span(
        "process_order_created", context=ctx
    ) as span:
        try:
            event = json.loads(body)
            order_id = event["orderId"]
            total = float(event.get("totalAmount", 0))
            force = bool(event.get("forceFailure", False))
        except Exception as e:
            log.error("Bad message: %s", e)
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
            return

        span.set_attribute("order.id", str(order_id))
        span.set_attribute("order.amount", total)
        log.info("Received OrderCreated orderId=%s totalAmount=%s forceFailure=%s",
                 order_id, total, force)
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

        if total < 0 or force:
            reason = "Negative amount" if total < 0 else "Simulated failure"
            PAYMENTS_FAILED.labels(service="payment-service").inc()
            span.set_attribute("payment.status", "FAILED")
            _publish(ch, "payment.failed",
                     {"orderId": order_id, "reason": reason, "failedAt": now})
            log.error("Payment failed orderId=%s reason=%s", order_id, reason)
        else:
            tx = str(uuid.uuid4())
            PAYMENTS_COMPLETED.labels(service="payment-service").inc()
            span.set_attribute("payment.status", "SUCCESS")
            span.set_attribute("transaction.id", tx)
            _publish(ch, "payment.completed",
                     {"orderId": order_id, "transactionId": tx,
                      "amount": total, "completedAt": now})
            log.info("Published PaymentCompleted orderId=%s transactionId=%s", order_id, tx)

        ch.basic_ack(delivery_tag=method.delivery_tag)


def run_rabbitmq_consumer():
    while True:
        try:
            conn = pika.BlockingConnection(_params())
            ch = conn.channel()
            ch.exchange_declare(exchange=EXCHANGE, exchange_type="topic", durable=True)
            ch.queue_declare(queue=QUEUE, durable=True)
            ch.queue_bind(exchange=EXCHANGE, queue=QUEUE, routing_key="order.created")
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