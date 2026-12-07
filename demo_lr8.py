"""
Демонстрационный сценарий ЛР8.

Генерирует трафик через Nginx -> API Gateway -> сервисы, чтобы в Jaeger
появился сквозной трейс, в Loki — структурированные логи, а в Prometheus —
значения метрик. Запуск:  python demo_lr8.py
"""

import base64
import json
import time
import uuid

import httpx

BASE = "http://localhost"
PASSWORD = "secret123"


def decode_payload(token: str) -> dict:
    part = token.split(".")[1]
    part += "=" * (-len(part) % 4)
    return json.loads(base64.urlsafe_b64decode(part))


def step(title: str, response: httpx.Response) -> None:
    body = response.text.replace("\n", " ")[:120]
    print(f"[{response.status_code}] {title}: {body}")


def main() -> None:
    client = httpx.Client(timeout=20)
    email = f"lr8_{uuid.uuid4().hex[:8]}@example.com"

    r = client.post(f"{BASE}/api/auth/register",
                    json={"email": email, "password": PASSWORD, "role": "user"})
    step("register", r)

    r = client.post(f"{BASE}/api/auth/login",
                    json={"email": email, "password": PASSWORD})
    step("login", r)
    token = r.json()["access_token"]
    user_id = decode_payload(token)["sub"]
    auth = {"Authorization": f"Bearer {token}"}
    print(f"    userId={user_id}")

    # 1. Нагрузка на каталог: наполняет http_requests_total и latency.
    for _ in range(15):
        r = client.get(f"{BASE}/api/catalog/products", headers=auth)
    step("catalog x15", r)

    # 2. Создание заказа: Gateway -> Order -> RabbitMQ -> Payment -> Notification.
    order = {
        "userId": user_id,
        "items": [{"productId": 1, "quantity": 2}],
        "totalAmount": 3150.0,
    }
    # Внутри Order Service маршрут /orders; шлюз сохраняет префикс /api/orders.
    r = client.post(f"{BASE}/api/orders/orders", headers=auth, json=order)
    step("create order (success path)", r)

    # 3. Синхронный gRPC-вызов Payment через Circuit Breaker.
    r = client.get(f"{BASE}/api/orders/check-payment/101", headers=auth)
    step("check-payment (gRPC OK)", r)

    # 4. Ошибка оплаты: 503, ERROR-лог в payment, рост errors_total.
    r = client.get(f"{BASE}/api/orders/check-payment/101?simulate_failure=true",
                   headers=auth)
    step("check-payment (simulated failure)", r)

    # 5. Заказ с принудительным сбоем оплаты: payment.failed -> order.cancelled.
    failing_order = {
        "userId": user_id,
        "items": [{"productId": 2, "quantity": 1}],
        "totalAmount": 100.0,
        "forceFailure": True,
    }
    r = client.post(f"{BASE}/api/orders/orders", headers=auth, json=failing_order)
    step("create order (failure path)", r)

    # 6. Негативные сценарии: без токена и с поддельным токеном.
    r = client.get(f"{BASE}/api/catalog/products")
    step("catalog without token", r)
    r = client.get(f"{BASE}/api/catalog/products",
                   headers={"Authorization": "Bearer invalid.token.value"})
    step("catalog with invalid token", r)
    r = client.get(f"{BASE}/api/auth/me", headers=auth)
    step("auth /me", r)

    # Даём BatchSpanProcessor и консьюмерам время доставить данные.
    time.sleep(4)

    for _ in range(20):
        client.get(f"{BASE}/api/catalog/products", headers=auth)
    print("done: traffic generated")


if __name__ == "__main__":
    main()
