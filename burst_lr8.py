"""Небольшой всплеск трафика перед снятием скриншотов, чтобы на графиках
rate(...) были свежие значения."""
import base64
import json
import uuid

import httpx

BASE = "http://localhost"
c = httpx.Client(timeout=20)

email = f"shot_{uuid.uuid4().hex[:8]}@example.com"
c.post(f"{BASE}/api/auth/register", json={"email": email, "password": "secret123", "role": "user"})
tok = c.post(f"{BASE}/api/auth/login", json={"email": email, "password": "secret123"}).json()["access_token"]
part = tok.split(".")[1]
part += "=" * (-len(part) % 4)
uid = json.loads(base64.urlsafe_b64decode(part))["sub"]
h = {"Authorization": f"Bearer {tok}"}

for i in range(8):
    c.get(f"{BASE}/api/catalog/products", headers=h)
    c.get(f"{BASE}/api/catalog/products/1", headers=h)
    c.get(f"{BASE}/api/orders/check-payment/{100 + i}", headers=h)
    c.post(f"{BASE}/api/orders/orders", headers=h,
           json={"userId": uid, "items": [{"productId": 1, "quantity": 1}],
                 "totalAmount": 1500.0})
    c.post(f"{BASE}/api/orders/orders", headers=h,
           json={"userId": uid, "items": [{"productId": 3, "quantity": 1}],
                 "totalAmount": 99.0, "forceFailure": True})
c.get(f"{BASE}/api/orders/check-payment/1?simulate_failure=true", headers=h)
print("burst done")
