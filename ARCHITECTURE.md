# ARCHITECTURE.md — ЛР9, микросервисный маркетплейс

Финальная интеграция всех сервисов, разработанных в ЛР2–ЛР8: единый
`docker-compose.yml`, автоматический E2E-сценарий, нагрузочное тестирование
k6 и наблюдаемость (логи, метрики, трейсы).

## 1. Запуск

```bash
cd marketplace_lab
docker compose up -d          # одна команда на чистой машине
docker compose ps             # все контейнеры Up / Healthy
```

Остановка: `docker compose down`. Секреты вынесены в `.env`
(`JWT_SECRET`, `RATE_LIMIT_MAX`, `LOGIN_RATE_LIMIT_MAX`).

Все контейнеры находятся в одной сети `marketplace_lab_marketplace_net`
(в compose — `marketplace_net`); сервисы обращаются друг к другу по именам.

## 2. Архитектурная схема

```mermaid
graph LR
    Client[Клиент / браузер] --> Nginx[Nginx :80]
    Nginx --> GW[API Gateway :8000<br/>JWT, RBAC, rate limit, failover]

    GW --> Auth[Auth :8000]
    GW --> Cat1[Catalog-1 :8001]
    GW --> Cat2[Catalog-2 :8002]
    GW --> Order[Order :8000<br/>Saga]
    GW --> ES[Order-ES :8000<br/>Event Sourcing]
    GW --> Analytics[Analytics :8000<br/>CQRS]

    GraphQL[GraphQL Gateway :8000] --> Order
    GraphQL --> Cat1

    Auth --> Consul[(Consul :8500)]
    Cat1 --> Consul
    Cat2 --> Consul
    Order --> Consul

    Cat1 --> PG[(PostgreSQL / общий volume)]
    Cat2 --> PG
    Order -->|order.created| RMQ[(RabbitMQ :5672)]
    RMQ -->|payment.order_created| Payment[Payment<br/>gRPC + Circuit Breaker]
    RMQ -->|payment.completed / failed| Order
    RMQ --> Notification[Notification]
    Order -.->|проверка оплаты gRPC| Payment

    ES -->|orders-events| Kafka[(Kafka :9092)]
    Kafka --> Analytics

    Observability[Prometheus / Grafana / Loki / Jaeger] --- GW
    Observability --- Order
    Observability --- Payment
```

Полная картинка (включая порты, Promtail и потоки данных): `docs/lr9_architecture.png`.

## 3. Описание сервисов

| Сервис | Зона ответственности | Порт | Технологии |
|---|---|---|---|
| Nginx | Входная точка, прокси `/api/*`, `/graphql`, `/api-docs` | 80 | nginx 1.25 |
| API Gateway | Маршрутизация, JWT/RBAC, rate limiting, W3C propagation, failover каталога | 8000 | FastAPI, httpx, PyJWT |
| Auth | Регистрация, логин, JWT, RBAC | 8000 | FastAPI, bcrypt, PyJWT |
| Catalog-1 / Catalog-2 | CRUD товаров, два инстанса с общим хранилищем | 8001 / 8002 | FastAPI, общий Docker-volume |
| Order | Заказы, Saga на RabbitMQ, компенсации | 8000 | FastAPI, pika, circuit breaker |
| Payment | Оплата по событию, gRPC-проверка, Circuit Breaker | 50051 (gRPC), 9101 (/metrics) | Python, grpcio, pika |
| Notification | Асинхронные уведомления о оплате/отмене | 9102 (/metrics) | Python, pika |
| Order-ES | Event Store для заказов, проекция, публикация в Kafka | 8000 | FastAPI, kafka-python |
| Analytics | CQRS-статистика по событиям Kafka | 8000 | FastAPI, kafka-python |
| GraphQL Gateway | Агрегация User/Order/Product, DataLoader | 8000 | Strawberry GraphQL |
| PostgreSQL / volume | Хранение данных каталога | — | PostgreSQL 16, Docker volume |
| RabbitMQ | События Saga (`order.*`, `payment.*`) | 5672 / UI 15672 | rabbitmq:3.13-management |
| Kafka | События Event Sourcing (`orders-events`) | 9092 / UI 8092 | apache/kafka 3.7 |
| Consul | Service discovery и health checks | 8500 | consul 1.15 |
| Prometheus | Pull-сбор метрик каждые 5 с | 9090 | prometheus 2.47 |
| Grafana | 3 datasource, технический и бизнес-дашборды | 3000 | grafana 10.1 |
| Loki + Promtail | Централизованные JSON-логи | 3100 / 9080 | loki/promtail 2.9 |
| Jaeger | Трейсы, OTLP/HTTP :4318, UI | 16686 | jaeger 1.50 |

## 4. Ключевые API

Префиксы снимаются шлюзом: `/api/auth` → `auth:8000`, `/api/catalog` →
`catalog-1/2`, `/api/orders` → `order:8000`, `/api/es` → `order-es:8000`,
`/api/analytics` → `analytics:8000`.

| Метод | URL | Назначение | JWT |
|---|---|---|---|
| POST | `/api/auth/register` | Регистрация (`email`, `password`, `role`) | нет |
| POST | `/api/auth/login` | Логин → `access_token` (JWT, claim `sub`) | нет |
| GET | `/api/catalog/products?limit=10` | Список товаров, `instance_id` в ответе | да |
| POST | `/api/orders/orders` | Создание заказа → `PENDING` | да |
| GET | `/api/orders/orders/{id}` | Статус заказа `PENDING/CONFIRMED/CANCELLED` | да |
| POST | `/api/es/orders` | Event Store: создать заказ | да |
| POST | `/api/es/orders/{id}/pay` | Event Store: оплатить → `PAID` | да |
| GET | `/api/analytics/summary` | Сводка: `totalOrders`, `processedEvents`, … | да |

Swagger открыт по адресу `http://localhost/api-docs`, Consul UI —
`http://localhost:8500`, RabbitMQ UI — `http://localhost:15672` (guest/guest).

## 5. Сквозные сценарии

### E2E (`tests/e2e_lr9.py`)

```
register → login (JWT) → GET catalog → POST order → RabbitMQ → Payment
→ order.status = CONFIRMED → POST /api/es/orders → POST /pay
→ Kafka → Analytics.summary обновился
```

Запуск: `python tests/e2e_lr9.py`. Результат — `artifacts/lr9_e2e_result.json`,
лог — `artifacts/e2e_lr9_output.txt`. Трейс сценария ищется в Jaeger по
сервису `api-gateway`, операции `POST /api/orders/orders`.

Идемпотентность: e-mail и userId уникальны для прогона (e-mail с UUID),
а обработчик `payment.completed` меняет статус только из `PENDING`;
Analytics дедуплицирует события по `eventId`.

### Нагрузочный тест (`tests/load/k6_lr9.js`)

Профиль: 30 с × 20 VU → 60 с × 50 VU → 30 с × 100 VU → 30 с × 0 VU
(итого 2,5 минуты). Сценарий каждого VU: логин один раз в `setup()`,
затем `GET /catalog` + `POST /orders` с `sleep(1)`.

```bash
docker run --rm --network marketplace_lab_marketplace_net \
  -v "$PWD:/scripts" -w /scripts grafana/k6 run tests/load/k6_lr9.js
```

Метрики: RPS, p50 (med), p95, p99, error rate; вывод k6 — в
`artifacts/lr9_k6_output.txt`. Фактический результат: 29 285 запросов за
2 мин 30 с, 194,3 RPS, 0 % ошибок, med 180 мс, p95 446 мс, p99 541 мс.
Графики Grafana во время теста — `artifacts/lr9_grafana_technical.jpg`,
`artifacts/lr9_grafana_business.jpg`.

### Отказоустойчивость (`tests/failover_lr9.py`)

```bash
docker stop catalog-1
python tests/failover_lr9.py     # 20 GET /api/catalog/products
docker start catalog-1
```

Шлюз получает список бэкендов из `CATALOG_URLS` и при `httpx.HTTPError`
повторяет запрос на следующем инстансе. Результат —
`artifacts/lr9_failover_result.json`: 20/20 успешных запросов, все отвечал
`catalog-2`; средняя задержка 2,0 с из-за ожидания таймаута мёртвого инстанса.

## 6. Документация и артефакты

- `README.md` — инструкция по запуску.
- `ARCHITECTURE.md`, `docs/lr9_architecture.png` — архитектура.
- `tests/e2e_lr9.py`, `tests/failover_lr9.py`, `tests/load/k6_lr9.js` — сценарии.
- `artifacts/` — логи, результаты и скриншоты.
- Word-отчёт: `АИС_ЛР9_Мацуков.docx`.

Github-репозиторий для сдачи не создан (проект сдаётся локально); при
наличии удалённого репозитория ссылка добавляется сюда и в отчёт.

## 7. Известные упрощения

- Хранилища в памяти: данные Auth/Order/Payment и трейсы Jaeger теряются
  при перезапуске контейнеров; для прода — PostgreSQL/Redis и постоянное
  хранилище трейсов.
- Лимиты шлюза в `.env` подняты до 100000 на время нагрузочного теста;
  в проде лимиты и ключ по IP/Nginx должны быть настроены осознанно.
- Prometheus хранит метрики 2 часа; Loki и Grafana в стенде не требуют
  внешних хранилищ.
