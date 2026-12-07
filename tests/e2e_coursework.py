"""E2E-сценарий курсовой работы «Платформа аренды недвижимости».

Проверяет через edge-точку (Nginx -> API Gateway):
  * health всех бизнес-сервисов;
  * RBAC и JWT (tenant / landlord / аноним);
  * CQRS: запись объявления -> Kafka -> read-модель поиска;
  * позитивную Saga: заявка -> документы -> депозит -> подтверждение;
  * негативные сценарии: отказ депозита, недействительный документ,
    недоступность внешнего реестра и Circuit Breaker;
  * Event Sourcing: команды, события, проекция чтения;
  * CQRS-аналитику по всем топикам.

Запуск (стенд должен быть поднят):
    python tests/e2e_coursework.py
"""

from __future__ import annotations

import json
import os
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

import httpx

BASE_URL = os.getenv("E2E_BASE_URL", "http://localhost")
REGISTRY_URL = os.getenv("E2E_REGISTRY_URL", "http://localhost:8010")
RUN = f"{int(time.time())}{uuid.uuid4().hex[:4]}"
TIMEOUT = 20.0
POLL_INTERVAL = 0.7
ARTIFACT_DIR = Path(__file__).resolve().parent.parent / "artifacts" / "coursework"

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

results: List[Dict[str, Any]] = []


class CheckFailed(AssertionError):
    pass


def now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def record(name: str, ok: bool, details: str = "", elapsed_ms: Optional[float] = None) -> None:
    results.append({
        "name": name, "ok": ok, "details": details,
        "elapsedMs": round(elapsed_ms, 2) if elapsed_ms is not None else None,
    })
    mark = "PASS" if ok else "FAIL"
    print(f"[{mark}] {name}" + (f" — {details}" if details else ""))


def step(name: str, fn: Callable[[], str]) -> None:
    started = time.perf_counter()
    try:
        details = fn() or ""
        record(name, True, details, (time.perf_counter() - started) * 1000)
    except Exception as exc:  # noqa: BLE001 - тест должен показать любую ошибку
        record(name, False, f"{type(exc).__name__}: {exc}",
               (time.perf_counter() - started) * 1000)
        raise


def require(condition: Any, message: str) -> None:
    if not condition:
        raise CheckFailed(message)


def wait_until(fn: Callable[[], Any], message: str,
               timeout: float = 35.0, interval: float = POLL_INTERVAL) -> Any:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = fn()
        if last:
            return last
        time.sleep(interval)
    raise CheckFailed(f"timeout: {message} (last={last!r})")


class Api:
    def __init__(self) -> None:
        self.client = httpx.Client(base_url=BASE_URL, timeout=TIMEOUT)
        self.tenant_token: Optional[str] = None
        self.landlord_token: Optional[str] = None

    def close(self) -> None:
        self.client.close()

    def _headers(self, token: Optional[str]) -> Dict[str, str]:
        return {"Authorization": f"Bearer {token}"} if token else {}

    def get(self, path: str, token: Optional[str] = None, **kwargs) -> httpx.Response:
        return self.client.get(path, headers=self._headers(token), **kwargs)

    def post(self, path: str, token: Optional[str] = None,
             json_body: Any = None, **kwargs) -> httpx.Response:
        return self.client.post(path, headers=self._headers(token),
                                json=json_body, **kwargs)

    def get_json(self, path: str, token: Optional[str] = None, **kwargs) -> Any:
        r = self.get(path, token, **kwargs)
        r.raise_for_status()
        return r.json()

    def post_json(self, path: str, token: Optional[str] = None,
                  json_body: Any = None, **kwargs) -> Any:
        r = self.post(path, token, json_body, **kwargs)
        r.raise_for_status()
        return r.json()

    def register(self, email: str, role: str) -> None:
        r = self.post("/api/auth/register",
                      json_body={"email": email, "password": "secret123", "role": role})
        require(r.status_code == 201, f"register {role}: HTTP {r.status_code} {r.text[:200]}")

    def login(self, email: str) -> str:
        data = self.post_json("/api/auth/login",
                              json_body={"email": email, "password": "secret123"})
        token = data.get("access_token")
        require(bool(token), "login: no access_token")
        return token

    def create_listing(self, token: str, marker: str) -> Dict[str, Any]:
        payload = {
            "title": f"E2E {marker} студия у университета",
            "description": (f"Автотест {RUN}. Проверка CQRS write -> read, "
                            f"Saga и Circuit Breaker."),
            "city": "Томск",
            "district": "Кировский",
            "address": f"ул. Тестовая, {RUN[-3:]}",
            "type": "apartment",
            "rooms": 1,
            "area": 33.5,
            "floor": 4,
            "pricePerMonth": 24000 + (int(RUN[-2:]) % 10) * 500,
            "deposit": 12000,
        }
        data = self.post_json("/api/listings", token, payload)
        return data["data"]


def application_state(api: Api, app_id: int) -> Dict[str, Any]:
    return api.get_json(f"/api/applications/{app_id}", api.tenant_token)["data"]


def listing_state(api: Api, listing_id: int) -> Dict[str, Any]:
    return api.get_json(f"/api/listings/{listing_id}")["data"]


def wait_application(api: Api, app_id: int, statuses: set[str],
                     timeout: float = 40.0) -> Dict[str, Any]:
    def probe():
        data = application_state(api, app_id)
        return data if data["status"] in statuses else None
    return wait_until(probe, f"application {app_id} -> {sorted(statuses)}", timeout)


def search_contains(api: Api, marker: str, listing_id: int) -> bool:
    data = api.get_json("/api/search", params={"q": marker, "status": "all", "limit": 50})
    return any(int(item["id"]) == listing_id for item in data.get("data", []))


def main() -> int:
    ARTIFACT_DIR.mkdir(parents=True, exist_ok=True)
    api = Api()
    started_at = now()
    summary: Dict[str, Any] = {}
    ids: Dict[str, int] = {}

    try:
        # ---------- 1. Health ----------
        def health() -> str:
            checks = {
                "auth": "/api/auth/health",
                "listing": "/api/listings/health",
                "search": "/api/search/health",
                "booking": "/api/applications/health",
                "document": "/api/documents/health",
                "analytics": "/api/analytics/health",
                "event-store": "/api/es/health",
            }
            states = {}
            for name, path in checks.items():
                r = api.get(path)
                require(r.status_code == 200, f"{name}: HTTP {r.status_code}")
                body = r.json()
                require(body.get("status") == "ok", f"{name}: status={body.get('status')}")
                states[name] = body.get("status")
            return ", ".join(f"{k}={v}" for k, v in states.items())
        step("health: все бизнес-сервисы доступны через Gateway", health)

        # ---------- 2. Регистрация и JWT/RBAC ----------
        tenant_email = f"e2e-tenant-{RUN}@example.com"
        landlord_email = f"e2e-landlord-{RUN}@example.com"

        def auth() -> str:
            api.register(tenant_email, "tenant")
            api.register(landlord_email, "landlord")
            api.tenant_token = api.login(tenant_email)
            api.landlord_token = api.login(landlord_email)
            me = api.get_json("/api/auth/me", api.tenant_token)
            require(me.get("role") == "tenant", f"me.role={me.get('role')}")
            return f"tenant={tenant_email}, landlord={landlord_email}"
        step("auth: регистрация tenant/landlord и выдача JWT", auth)

        def rbac() -> str:
            r_anon = api.post("/api/applications", json_body={"listingId": 1})
            require(r_anon.status_code == 401, f"anonymous expected 401, got {r_anon.status_code}")
            r_tenant = api.post("/api/listings", api.tenant_token, {
                "title": "tenant must fail", "area": 10, "pricePerMonth": 1000,
                "deposit": 0,
            })
            require(r_tenant.status_code == 403, f"tenant expected 403, got {r_tenant.status_code}")
            return "401 без токена, 403 для tenant на создание объявления"
        step("RBAC: аноним 401, tenant 403 на публикацию", rbac)

        # ---------- 3. CQRS: write -> Kafka -> read model ----------
        listings: Dict[str, Dict[str, Any]] = {}

        def create_listings() -> str:
            for key, marker in (
                ("positive", f"UNIT{RUN}A"),
                ("deposit_fail", f"UNIT{RUN}B"),
                ("bad_docs", f"UNIT{RUN}C"),
                ("cb", f"UNIT{RUN}D"),
            ):
                listings[key] = api.create_listing(api.landlord_token, marker)
                listings[key]["marker"] = marker
            return ", ".join(f"{k}=#{v['id']}" for k, v in listings.items())
        step("listing: арендодатель создал 4 объявления (write model)", create_listings)

        def cqrs_projection() -> str:
            for key, listing in listings.items():
                wait_until(
                    lambda lid=listing["id"], m=listing["marker"]: search_contains(api, m, lid),
                    f"search projection for {key} #{listing['id']}", timeout=25,
                )
            stats = api.get_json("/api/search/stats")
            require(stats["indexedListings"] >= 4, f"indexed={stats['indexedListings']}")
            return (f"read model содержит {stats['indexedListings']} объявлений, "
                    f"обработано {stats['projectedEvents']} событий")
        step("CQRS: Listing -> Kafka listing-events -> Search read model", cqrs_projection)

        def suggestions() -> str:
            data = api.get_json("/api/search/suggestions",
                                params={"q": f"unit{RUN}", "limit": 5})
            require(data["count"] >= 1, f"suggestions count={data['count']}")
            return f"подсказок: {data['count']}"
        step("CQRS: подсказки поиска по read-модели", suggestions)

        summary["listings"] = {
            k: {"id": v["id"], "marker": v["marker"], "status": v["status"]}
            for k, v in listings.items()
        }

        # ---------- 4. Позитивная Saga ----------
        def positive_saga() -> str:
            target = listings["positive"]
            data = api.post_json("/api/applications", api.tenant_token, {
                "listingId": target["id"],
                "documentIds": ["passport", "income"],
            })
            app_id = int(data["data"]["id"])
            ids["positive_app"] = app_id
            app = wait_application(api, app_id, {"CONFIRMED"})
            require(app["status"] == "CONFIRMED", f"status={app['status']}")
            require(app.get("depositTransactionId"), "no deposit transaction id")
            listing = listing_state(api, target["id"])
            require(listing["status"] == "RENTED",
                    f"listing status={listing['status']}")
            steps = [h["step"] for h in app.get("history", [])]
            for expected in ("APPLICATION_SUBMITTED", "DOCUMENTS_VERIFIED",
                             "DEPOSIT_REQUESTED", "CONFIRMED"):
                require(expected in steps, f"history missing {expected}: {steps}")
            return (f"application #{app_id}: CONFIRMED, listing #{target['id']} -> RENTED, "
                    f"tx={app['depositTransactionId'][:8]}…, шагов Saga={len(steps)}")
        step("Saga: заявка -> документы -> депозит -> CONFIRMED", positive_saga)

        # ---------- 5. Негативный сценарий: отказ депозита ----------
        def deposit_failure() -> str:
            target = listings["deposit_fail"]
            data = api.post_json("/api/applications", api.tenant_token, {
                "listingId": target["id"],
                "documentIds": ["passport", "income"],
                "forceFailure": True,
            })
            app_id = int(data["data"]["id"])
            ids["deposit_fail_app"] = app_id
            app = wait_application(api, app_id, {"CANCELLED"})
            require("deposit_failed" in (app.get("cancelReason") or ""),
                    f"cancelReason={app.get('cancelReason')}")
            listing = listing_state(api, target["id"])
            require(listing["status"] == "AVAILABLE",
                    f"compensation failed: listing={listing['status']}")
            return (f"application #{app_id}: CANCELLED ({app['cancelReason'][:42]}…), "
                    f"listing #{target['id']} -> AVAILABLE (компенсация)")
        step("Saga-компенсация: отказ депозита -> CANCELLED + listing AVAILABLE",
             deposit_failure)

        # ---------- 6. Негативный сценарий: документы отклонены ----------
        def invalid_documents() -> str:
            target = listings["bad_docs"]
            data = api.post_json("/api/applications", api.tenant_token, {
                "listingId": target["id"],
                "documentIds": ["passport", "invalid"],
            })
            app_id = int(data["data"]["id"])
            ids["bad_docs_app"] = app_id
            app = wait_application(api, app_id, {"REJECTED"})
            require(app.get("documentDecision") == "REJECTED",
                    f"documentDecision={app.get('documentDecision')}")
            listing = listing_state(api, target["id"])
            require(listing["status"] == "AVAILABLE",
                    f"compensation failed: listing={listing['status']}")
            return (f"application #{app_id}: REJECTED, документы отклонены реестром, "
                    f"listing #{target['id']} -> AVAILABLE")
        step("Saga-компенсация: недействительный документ -> REJECTED + AVAILABLE",
             invalid_documents)

        # ---------- 7. Circuit Breaker внешнего реестра ----------
        def circuit_breaker() -> str:
            api.post("/api/documents/circuit/reset", api.tenant_token)
            state = api.get_json("/api/documents/circuit/state", api.tenant_token)
            require(state["state"] == "CLOSED", f"initial circuit={state['state']}")

            decisions = []
            for i in range(3):
                check = api.post_json("/api/documents/check", api.tenant_token, {
                    "applicationId": f"cb-{RUN}-{i}",
                    "tenantId": "cb-tenant",
                    "documentIds": ["passport"],
                    "simulateRegistryFailure": True,
                })
                decisions.append((check["decision"], check["circuitState"]))
            state = api.get_json("/api/documents/circuit/state", api.tenant_token)
            require(state["state"] == "OPEN",
                    f"after 3 failures circuit={state['state']} ({decisions})")

            target = listings["cb"]
            data = api.post_json("/api/applications", api.tenant_token, {
                "listingId": target["id"],
                "documentIds": ["passport", "income"],
            })
            app_id = int(data["data"]["id"])
            ids["cb_app"] = app_id
            require(data["data"]["status"] == "DOCUMENTS_PENDING",
                    f"status={data['data']['status']}")
            listing = listing_state(api, target["id"])
            require(listing["status"] == "RESERVED",
                    f"listing should stay RESERVED, got {listing['status']}")
            pending = application_state(api, app_id)
            require(pending["status"] == "DOCUMENTS_PENDING",
                    f"pending status={pending['status']}")

            # Восстановление: закрываем цепь и повторяем проверку документов.
            api.post("/api/documents/circuit/reset", api.tenant_token)
            api.post_json(f"/api/applications/{app_id}/retry-documents", api.tenant_token, {})
            app = wait_application(api, app_id, {"CONFIRMED"}, timeout=40)
            listing = listing_state(api, target["id"])
            require(listing["status"] == "RENTED", f"listing={listing['status']}")
            return (f"CB OPEN после 3 ошибок; application #{app_id} осталась "
                    f"DOCUMENTS_PENDING; после reset+retry -> CONFIRMED, listing -> RENTED")
        step("Circuit Breaker: OPEN -> PENDING -> reset -> retry -> CONFIRMED", circuit_breaker)

        # ---------- 8. Event Sourcing ----------
        def event_sourcing() -> str:
            created = api.post_json("/api/es/applications", api.tenant_token, {
                "tenantId": f"es-tenant-{RUN}",
                "listingId": 999,
                "depositAmount": 15000,
            })
            es_id = str(created["applicationId"])
            ids["es_app"] = int(es_id)

            def projected():
                r = api.get(f"/api/es/applications/{es_id}", api.tenant_token)
                return r.json()["data"] if r.status_code == 200 else None
            model = wait_until(projected, f"ES projection {es_id}", timeout=25)
            require(model["status"] == "CREATED", f"ES status={model['status']}")

            api.post_json(f"/api/es/applications/{es_id}/pay", api.tenant_token, {})

            def paid():
                r = api.get(f"/api/es/applications/{es_id}", api.tenant_token)
                if r.status_code != 200:
                    return None
                body = r.json()["data"]
                return body if body["status"] == "PAID" else None
            paid_model = wait_until(paid, f"ES projection {es_id} paid", timeout=25)
            events = api.get_json(f"/api/es/applications/{es_id}/events",
                                  api.tenant_token)["events"]
            types = [e["eventType"] for e in events]
            require(types == ["ApplicationCreated", "ApplicationPaid"], f"events={types}")
            require(paid_model["version"] == 2, f"version={paid_model['version']}")
            return (f"ES application #{es_id}: 2 события {types}, "
                    f"read model version={paid_model['version']}")
        step("Event Sourcing: команды -> события -> проекция PAID", event_sourcing)

        # ---------- 9. CQRS-аналитика ----------
        def analytics() -> str:
            expected_apps = len([k for k in ids if k.endswith("_app")])

            def ready():
                data = api.get_json("/api/analytics/summary")
                counts = data.get("eventTypeCounts", {})
                if (data.get("totalApplications", 0) >= expected_apps
                        and data.get("confirmedApplications", 0) >= 2
                        and counts.get("BookingConfirmed", 0) >= 2
                        and counts.get("BookingCancelled", 0) >= 1
                        and counts.get("DocumentsRejected", 0) >= 1):
                    return data
                return None
            data = wait_until(ready, "analytics projection", timeout=35)
            summary["analytics"] = data
            return (f"applications={data['totalApplications']}, "
                    f"confirmed={data['confirmedApplications']}, "
                    f"cancelled={data['cancelledApplications']}, "
                    f"depositPaid={data['totalDepositPaid']}, "
                    f"events={data['processedEvents']}")
        step("CQRS-аналитика: воронка заявок и события Saga", analytics)

        summary["applications"] = ids
        summary["run"] = RUN
        summary["startedAt"] = started_at
        summary["finishedAt"] = now()
        summary["passed"] = sum(1 for r in results if r["ok"])
        summary["failed"] = sum(1 for r in results if not r["ok"])
        summary["checks"] = results

        artifact = ARTIFACT_DIR / "e2e_results.json"
        artifact.write_text(json.dumps(summary, ensure_ascii=False, indent=2),
                            encoding="utf-8")
        print(f"\nE2E: passed={summary['passed']} failed={summary['failed']}")
        print(f"Артефакт: {artifact}")
        return 0 if summary["failed"] == 0 else 1

    except Exception as exc:  # noqa: BLE001
        print(f"\nE2E прерван: {type(exc).__name__}: {exc}")
        summary["run"] = RUN
        summary["passed"] = sum(1 for r in results if r["ok"])
        summary["failed"] = sum(1 for r in results if not r["ok"]) + 1
        summary["checks"] = results
        summary["error"] = f"{type(exc).__name__}: {exc}"
        artifact = ARTIFACT_DIR / "e2e_results.json"
        artifact.write_text(json.dumps(summary, ensure_ascii=False, indent=2),
                            encoding="utf-8")
        print(f"Артефакт с ошибкой: {artifact}")
        return 1
    finally:
        api.close()


if __name__ == "__main__":
    raise SystemExit(main())
