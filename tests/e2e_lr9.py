"""
ЛР9: автоматический end-to-end сценарий маркетплейса.

Шаги (без ручных действий):
  1. Регистрация пользователя
  2. Логин и получение JWT
  3. Просмотр товаров каталога
  4. Создание заказа (RabbitMQ -> Payment -> Order)
  5. Ожидание статуса CONFIRMED
  6. Команды Event Sourcing (Order-ES -> Kafka -> Analytics)
  7. Проверка, что аналитика обновилась

Запуск: python tests/e2e_lr9.py
"""
import base64
import json
import os
import sys
import time
import uuid
from pathlib import Path

import httpx

BASE = os.getenv("BASE_URL", "http://localhost")
PASSWORD = "secret123"
TIMEOUT = 20
ARTIFACTS = Path(__file__).resolve().parent.parent / "artifacts"
ARTIFACTS.mkdir(exist_ok=True)


def step(title: str, response: httpx.Response, expect: int = 200) -> dict:
    ok = response.status_code == expect
    try:
        body = response.json()
    except Exception:
        body = {"raw": response.text[:200]}
    preview = json.dumps(body, ensure_ascii=False)
    print(f"[{'OK' if ok else 'FAIL'}] {title}: HTTP {response.status_code} {preview[:160]}")
    if not ok:
        raise RuntimeError(f"{title}: ожидался HTTP {expect}, получен {response.status_code}")
    return body


def decode_payload(token: str) -> dict:
    part = token.split(".")[1]
    part += "=" * (-len(part) % 4)
    return json.loads(base64.urlsafe_b64decode(part))


def wait_status(client: httpx.Client, headers: dict, order_id: int,
                target: str, timeout: int = 15) -> dict:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        r = client.get(f"{BASE}/api/orders/orders/{order_id}", headers=headers)
        if r.status_code == 200:
            last = r.json()["data"]
            if last.get("status") == target:
                return last
        time.sleep(0.5)
    raise RuntimeError(f"Заказ {order_id} не перешёл в {target}: {last}")


def main() -> int:
    client = httpx.Client(timeout=TIMEOUT)
    email = f"lr9_{uuid.uuid4().hex[:8]}@example.com"
    result = {"email": email, "steps": []}

    print(f"=== E2E ЛР9 === {BASE}  user={email}")

    # 1. Регистрация
    r = client.post(f"{BASE}/api/auth/register",
                    json={"email": email, "password": PASSWORD, "role": "user"})
    reg = step("1. Регистрация", r, 201)
    result["steps"].append({"step": "register", "status": r.status_code, "body": reg})

    # 2. Логин + JWT
    r = client.post(f"{BASE}/api/auth/login",
                    json={"email": email, "password": PASSWORD})
    login = step("2. Логин (JWT)", r)
    token = login["access_token"]
    user_id = decode_payload(token)["sub"]
    auth = {"Authorization": f"Bearer {token}"}
    print(f"    userId (JWT sub) = {user_id}")
    result["steps"].append({"step": "login", "status": r.status_code,
                            "userId": user_id})

    # 3. Каталог
    r = client.get(f"{BASE}/api/catalog/products", params={"limit": 10}, headers=auth)
    catalog = step("3. Просмотр каталога", r)
    products = catalog.get("data") or []
    if not products:
        raise RuntimeError("Каталог пуст")
    product = products[0]
    product_id, price = int(product["id"]), float(product["price"])
    print(f"    catalog instance={catalog.get('instance_id')}, "
          f"product={product_id}, price={price}")
    result["steps"].append({"step": "catalog", "status": r.status_code,
                            "instance_id": catalog.get("instance_id"),
                            "productId": product_id})

    # Базовые показатели аналитики до заказа
    base_summary = client.get(f"{BASE}/api/analytics/summary", headers=auth).json()

    # 4. Заказ (Saga: RabbitMQ -> Payment -> Order)
    payload = {
        "userId": user_id,
        "items": [{"productId": product_id, "quantity": 1}],
        "totalAmount": price,
        "forceFailure": False,
    }
    r = client.post(f"{BASE}/api/orders/orders", json=payload, headers=auth)
    created = step("4. Создание заказа", r, 201)["data"]
    order_id = created["id"]
    print(f"    order id={order_id}, status={created['status']}")

    # 5. Оплата через брокер и проверка CONFIRMED
    confirmed = wait_status(client, auth, order_id, "CONFIRMED")
    print(f"[OK] 5. Оплата через RabbitMQ: заказ {order_id} -> {confirmed['status']}")
    result["steps"].append({"step": "order_confirmed", "orderId": order_id,
                            "status": confirmed["status"]})

    # 6. Event Sourcing -> Kafka -> Analytics
    r = client.post(f"{BASE}/api/es/orders", json=payload, headers=auth)
    es_order = step("6a. Event Store: создать заказ", r, 201)
    es_id = es_order["orderId"]
    r = client.post(f"{BASE}/api/es/orders/{es_id}/pay", headers=auth)
    paid = step("6b. Event Store: оплатить", r)
    print(f"    ES order={es_id}, status={paid['status']}, version={paid['version']}")

    # 7. Аналитика должна обновиться
    deadline = time.time() + 20
    summary = None
    while time.time() < deadline:
        summary = client.get(f"{BASE}/api/analytics/summary", headers=auth).json()
        if (summary.get("totalOrders", 0) > base_summary.get("totalOrders", 0)
                and summary.get("processedEvents", 0) > base_summary.get("processedEvents", 0)):
            break
        time.sleep(0.5)
    else:
        raise RuntimeError(f"Аналитика не обновилась: {summary}")
    print(f"[OK] 7. Аналитика: totalOrders "
          f"{base_summary.get('totalOrders')} -> {summary['totalOrders']}, "
          f"processedEvents {base_summary.get('processedEvents')} -> {summary['processedEvents']}")

    result["steps"].append({"step": "analytics", "status": 200,
                            "before": base_summary, "after": summary})
    result["success"] = True
    result["trace_hint"] = "Jaeger: Service=api-gateway, Operation=POST /api/orders/orders"

    (ARTIFACTS / "lr9_e2e_result.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print("\n=== E2E ПРОЙДЕН ===")
    print("Результат сохранён:", ARTIFACTS / "lr9_e2e_result.json")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(f"\n=== E2E ПРОВАЛЕН: {exc} ===")
        sys.exit(1)
