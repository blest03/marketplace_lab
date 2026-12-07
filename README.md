# Marketplace Lab — ЛР2–ЛР6

Микросервисный прототип маркетплейса: Auth + Catalog ×2 + Order + Payment + Notification
+ GraphQL Gateway + Nginx + Consul + RabbitMQ + Kafka + Event-Sourced Order + Analytics.

## Запуск

    docker compose up --build -d

Проверить, что всё поднялось:

    docker compose ps

Остановить:

    docker compose down

## Адреса

| Компонент            | Адрес                                   |
|----------------------|-----------------------------------------|
| Nginx (API Gateway)  | http://localhost                        |
| Swagger-индекс       | http://localhost/api-docs               |
| GraphQL (Apollo)     | http://localhost/graphql                |
| Consul UI            | http://localhost:8500                   |
| RabbitMQ Management  | http://localhost:15672 (guest/guest)    |
| Kafka UI             | http://localhost:8090                   |
| Payment gRPC         | localhost:50051                         |

Наружу проброшен только Nginx; Auth/Catalog/Order доступны исключительно через Gateway.

## Что реализовано по лабораторным

### ЛР2 — Auth, Catalog, Consul, Gateway, балансировка

- **Auth**: `POST /register`, `POST /login` (JWT), защищённый `GET /me` (401 без токена).
- **Catalog**: полный CRUD (`POST/GET/PUT/DELETE /products`), `instance_id` в каждом ответе.
- **Два инстанса** `catalog-1` и `catalog-2` с общим хранилищем на Docker-volume
  (`catalog_data`), поэтому CRUD-операции, попавшие на разные инстансы через
  балансировщик, остаются консистентными.
- **Consul**: саморегистрация при старте и дерегистрация при остановке.
- **Балансировка и failover**: API Gateway чередует `catalog-1`/`catalog-2`
  (`CATALOG_URLS`) и при `ConnectError` повторяет запрос на другом инстансе.
  Проверка: `docker stop catalog-1` → 20/20 запросов к каталогу успешны.
- Поддерживаются и `/api/auth/*`, `/api/catalog/*`, и алиасы `/auth/*`, `/catalog/*`.

### ЛР3 — REST + GraphQL Gateway

- GraphQL-схема: `User`, `Order`, `OrderItem`, `Product` с описаниями полей.
- `ordersByUserId` / `userById` реально агрегируют данные: Order Service → Catalog Service.
- Batch-загрузка товаров через DataLoader (без N+1).
- OpenAPI/Swagger UI у каждого REST-сервиса, индекс — `/api-docs`.
- Apollo Sandbox и introspection доступны на `GET /graphql` (в браузере).

### ЛР4 — Saga на RabbitMQ

- Order публикует `OrderCreated`; Payment подписывается и отвечает
  `PaymentCompleted` или `PaymentFailed`; Order обновляет статус.
- Компенсация: при `PaymentFailed` заказ переходит в `CANCELLED` и публикуется
  `OrderCancelled`.
- Notification подписан на `PaymentCompleted` и `OrderCancelled`, пишет в лог
  «Отправлено уведомление клиенту».
- Проверка: `POST /api/orders/orders` (`forceFailure: true` → `CANCELLED`).

### ЛР5 — gRPC + Circuit Breaker

- Контракт `payment.proto`: `PaymentService/CheckPaymentStatus` + `simulate_failure`.
- Код генерируется при сборке образа (`grpc_tools.protoc`).
- gRPC-клиент Order обёрнут в `pybreaker` (`fail_max=5`, `reset_timeout=10s`).
- Fallback при `OPEN`: `200 {"status":"PROCESSING","message":"Платежная система временно недоступна, попробуйте позже"}`.
- Состояния: `GET /api/orders/circuit/state`, диагностический вызов
  `GET /api/orders/check-payment/{id}?simulate_failure=true|false`.

### ЛР6 — CQRS + Event Sourcing

- Event Store: `eventId`, `orderId`, `eventType`, `payload`, `timestamp`, `version`.
- Write Side: `POST /api/es/orders`, `POST /api/es/orders/{id}/pay`,
  `POST /api/es/orders/{id}/cancel` — состояние восстанавливается rehydration-функцией,
  проверяются бизнес-правила, команды только добавляют события.
- Read Side: read-модель обновляется асинхронно, `GET /api/es/orders/{id}` читает
  только из неё; `GET /api/es/orders/{id}/state` показывает rehydrated-состояние.
- Проекция восстанавливается из Event Store при старте, а события в Kafka
  публикуются с ключом `orderId` (порядок команд для одного заказа гарантирован).
- Конкурентные команды защищены проверкой `version` (409 Conflict).
- События публикуются в Kafka-топик `orders-events` (3 партиции).
- Analytics Service подписан на Kafka и отдаёт `GET /api/analytics/summary`
  (заказы, суммы, статусы, средний чек, счётчики типов событий).

## Проверка

    curl http://localhost/api/auth/health
    curl http://localhost/api/catalog/health
    curl http://localhost/api/orders/health
    curl http://localhost/api/es/health
    curl http://localhost/api/analytics/health

    # Балансировка: instance_id чередуется
    curl http://localhost/api/catalog/products

    # Регистрация / логин
    curl -X POST http://localhost/api/auth/register -H "Content-Type: application/json" -d "{\"email\":\"demo@example.com\",\"password\":\"demo123\"}"
    curl -X POST http://localhost/api/auth/login    -H "Content-Type: application/json" -d "{\"email\":\"demo@example.com\",\"password\":\"demo123\"}"

    # Saga
    curl -X POST http://localhost/api/orders/orders -H "Content-Type: application/json" -d "{\"userId\":\"u1\",\"items\":[{\"productId\":1,\"quantity\":1}],\"totalAmount\":50}"

    # Circuit Breaker
    curl http://localhost/api/orders/circuit/state

    # Event Sourcing
    curl -X POST http://localhost/api/es/orders -H "Content-Type: application/json" -d "{\"userId\":\"u1\",\"items\":[{\"productId\":1,\"quantity\":1}],\"totalAmount\":100}"
    curl http://localhost/api/es/orders/1003/events
    curl http://localhost/api/es/orders/1003/state
    curl http://localhost/api/analytics/summary

## Примечания

- Данные каталога хранятся в общем JSON-файле на volume `catalog_data`
  (атомарная запись + `flock`), поэтому оба инстанса видят одинаковые товары.
- Очереди/топики и логи сервисов удобно смотреть в RabbitMQ UI и Kafka UI
  (`docker compose logs order payment notification analytics`).

### ЛР8 — Observability

- Все сервисы инструментированы общим модулем `observability.py`: JSON-логи
  (`service_name`, `level`, `trace_id`), метрики Prometheus и трейсы
  OpenTelemetry → Jaeger через OTLP/HTTP.
- Grafana (`http://localhost:3000`): источники Prometheus/Loki/Jaeger,
  технический и бизнес-дашборды; логи — через Explore (Loki).

### ЛР9 — интеграция, E2E и нагрузка

```bash
# Автоматический E2E (7 шагов, без ручных действий)
python tests/e2e_lr9.py

# Нагрузочный тест k6 (20 → 50 → 100 VU, 2,5 минуты)
docker run --rm --network marketplace_lab_marketplace_net \
  -v "$PWD:/scripts" -w /scripts grafana/k6 run tests/load/k6_lr9.js

# Отказоустойчивость: остановить один инстанс каталога
docker stop catalog-1
python tests/failover_lr9.py
docker start catalog-1
```

Подробности — `ARCHITECTURE.md`; логи и скриншоты — `artifacts/`.
Результаты k6: 29 285 запросов, 194 RPS, 0 % ошибок, p50 180 мс,
p95 446 мс, p99 541 мс. Failover: 20/20 успешных запросов к `catalog-2`.
