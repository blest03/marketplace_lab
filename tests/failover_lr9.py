"""
ЛР9: проверка отказоустойчивости при остановке catalog-1.

Перед запуском: docker stop catalog-1
Затем:          python tests/failover_lr9.py
После:          docker start catalog-1

Gateway делает round-robin по [catalog-1, catalog-2] и при ошибке
подключения повторяет запрос на следующем инстансе.
"""
import json
import os
import time
import uuid
from pathlib import Path

import httpx

BASE = os.getenv("BASE_URL", "http://localhost")
ARTIFACTS = Path(__file__).resolve().parent.parent / "artifacts"
ARTIFACTS.mkdir(exist_ok=True)


def main() -> int:
    c = httpx.Client(timeout=15)
    email = f"lr9fo_{uuid.uuid4().hex[:8]}@example.com"
    c.post(f"{BASE}/api/auth/register",
           json={"email": email, "password": "secret123", "role": "user"})
    r = c.post(f"{BASE}/api/auth/login",
               json={"email": email, "password": "secret123"})
    token = r.json()["access_token"]
    h = {"Authorization": f"Bearer {token}"}

    ok, failed, instances = 0, 0, {}
    latencies = []
    for i in range(20):
        t0 = time.perf_counter()
        resp = c.get(f"{BASE}/api/catalog/products", params={"limit": 3}, headers=h)
        latencies.append((time.perf_counter() - t0) * 1000)
        if resp.status_code == 200:
            ok += 1
            iid = resp.json().get("instance_id", "unknown")
            instances[iid] = instances.get(iid, 0) + 1
        else:
            failed += 1
            print(f"  #{i + 1}: HTTP {resp.status_code}")

    result = {
        "scenario": "catalog-1 остановлен, 20 GET /api/catalog/products",
        "ok": ok, "failed": failed, "instances": instances,
        "avg_latency_ms": round(sum(latencies) / len(latencies), 2),
        "max_latency_ms": round(max(latencies), 2),
        "pass": failed == 0,
    }
    print(json.dumps(result, ensure_ascii=False, indent=2))
    (ARTIFACTS / "lr9_failover_result.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
