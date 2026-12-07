"""
Notification Service — уведомления по событиям Saga аренды.

Слушает RabbitMQ:
  * booking.confirmed  → арендатору и арендодателю: заявка подтверждена;
  * booking.cancelled  → компенсация: заявка отменена, объявление снова доступно;
  * deposit.failed     → арендатору: депозит не прошёл.

В реальной системе здесь были бы e-mail/SMS/push-провайдеры; в стенде
уведомления фиксируются в структурированных логах (Loki).
"""

import os
import json
import time
import logging
import pika

from opentelemetry import trace

from observability import setup, start_metrics_server, extract_amqp

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/%2F")
EXCHANGE = "rental_events"
QUEUE_CONFIRMED = "notification_service.booking_confirmed"
QUEUE_CANCELLED = "notification_service.booking_cancelled"
QUEUE_DEPOSIT_FAILED = "notification_service.deposit_failed"

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s [%(levelname)s] [notification] %(message)s")
log = logging.getLogger("notification")

setup("notification-service")
start_metrics_server(9102)


def _params() -> pika.URLParameters:
    p = pika.URLParameters(RABBITMQ_URL)
    p.heartbeat = 0
    p.blocked_connection_timeout = 30
    return p


def on_confirmed(ch, method, properties, body):
    ctx = extract_amqp(properties.headers)
    with trace.get_tracer("notification-service").start_as_current_span(
        "send_notification", context=ctx
    ) as span:
        try:
            ev = json.loads(body)
        except Exception as e:
            log.error("Bad BookingConfirmed: %s", e)
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
            return
        span.set_attribute("application.id", str(ev.get("applicationId")))
        span.set_attribute("notification.type", "booking_confirmed")
        log.info("Уведомление арендатору %s: заявка %s подтверждена, "
                 "объявление %s переходит в RENTED",
                 ev.get("tenantId"), ev.get("applicationId"), ev.get("listingId"))
        ch.basic_ack(delivery_tag=method.delivery_tag)


def on_cancelled(ch, method, properties, body):
    ctx = extract_amqp(properties.headers)
    with trace.get_tracer("notification-service").start_as_current_span(
        "send_notification", context=ctx
    ) as span:
        try:
            ev = json.loads(body)
        except Exception as e:
            log.error("Bad BookingCancelled: %s", e)
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
            return
        span.set_attribute("application.id", str(ev.get("applicationId")))
        span.set_attribute("notification.type", "booking_cancelled")
        log.info("Уведомление арендатору %s: заявка %s отменена, "
                 "объявление %s снова AVAILABLE (причина: %s)",
                 ev.get("tenantId"), ev.get("applicationId"),
                 ev.get("listingId"), ev.get("reason"))
        ch.basic_ack(delivery_tag=method.delivery_tag)


def on_deposit_failed(ch, method, properties, body):
    ctx = extract_amqp(properties.headers)
    with trace.get_tracer("notification-service").start_as_current_span(
        "send_notification", context=ctx
    ) as span:
        try:
            ev = json.loads(body)
        except Exception as e:
            log.error("Bad DepositFailed: %s", e)
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
            return
        span.set_attribute("application.id", str(ev.get("applicationId")))
        span.set_attribute("notification.type", "deposit_failed")
        log.info("Уведомление арендатору: депозит по заявке %s не прошёл (%s)",
                 ev.get("applicationId"), ev.get("reason"))
        ch.basic_ack(delivery_tag=method.delivery_tag)


def main():
    while True:
        try:
            conn = pika.BlockingConnection(_params())
            ch = conn.channel()
            ch.exchange_declare(exchange=EXCHANGE, exchange_type="topic", durable=True)

            ch.queue_declare(queue=QUEUE_CONFIRMED, durable=True)
            ch.queue_bind(exchange=EXCHANGE, queue=QUEUE_CONFIRMED,
                          routing_key="booking.confirmed")

            ch.queue_declare(queue=QUEUE_CANCELLED, durable=True)
            ch.queue_bind(exchange=EXCHANGE, queue=QUEUE_CANCELLED,
                          routing_key="booking.cancelled")

            ch.queue_declare(queue=QUEUE_DEPOSIT_FAILED, durable=True)
            ch.queue_bind(exchange=EXCHANGE, queue=QUEUE_DEPOSIT_FAILED,
                          routing_key="deposit.failed")

            ch.basic_qos(prefetch_count=1)
            ch.basic_consume(queue=QUEUE_CONFIRMED, on_message_callback=on_confirmed)
            ch.basic_consume(queue=QUEUE_CANCELLED, on_message_callback=on_cancelled)
            ch.basic_consume(queue=QUEUE_DEPOSIT_FAILED,
                             on_message_callback=on_deposit_failed)
            log.info("Notification consumer started")
            ch.start_consuming()
        except Exception as e:
            log.warning("Connection error: %s; retry in 5s", e)
            time.sleep(5)


if __name__ == "__main__":
    main()
