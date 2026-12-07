# Архитектура платформы аренды недвижимости

Документ описывает курсовой стенд `marketplace_lab`: контекст, контейнеры,
взаимодействия сервисов, API и принятые архитектурные решения. Диаграммы
лежат в `docs/diagrams/` (исходники SVG/HTML), растровые версии — в
`artifacts/coursework/diagrams/`.

## 1. Цели и ограничения

**Цель** — показать на работающем стенде полный сценарий аренды недвижимости и
применить ключевые паттерны распределённых систем:

- Saga с оркестрацией и компенсациями для заявки на аренду;
- Circuit Breaker для внешнего реестра документов;
- CQRS для каталога и поиска;
- Event Sourcing для аудита заявок;
- API Gateway с JWT, RBAC и rate limiting;
- наблюдаемость: логи, метрики, распределённые трейсы.

**Ограничения стенда:** данные бизнес-сервисов хранятся в памяти или в
JSON-файлах на Docker-volume, внешний реестр эмулируется сервисом
`registry-stub`, трейсы Jaeger хранятся в памяти. Это осознанные упрощения:
они не меняют архитектурные решения, но удешевляют запуск на ноутбуке.

## 2. Контекст (C4 Level 1)

Участники:

- **Арендатор** — ищет жильё, подаёт заявку, оплачивает депозит.
- **Арендодатель** — публикует объявления и видит статус аренды.
- **Администратор** — модерирует каталог и пользователей.

Внешние системы: **ЕГРН/Госуслуги** (проверка документов), **Email/SMS**
(уведомления), **платёжный эквайринг** (в стенде — Payment Service).

Ключевое проектное решение: внешние системы подключаются только через
адаптеры с таймаутами и Circuit Breaker. Недоступность реестра не отменяет
заявку, а переводит её в `DOCUMENTS_PENDING` с возможностью повтора.

Диаграмма: `docs/diagrams/d1_c4_l1.html`.

## 3. Контейнеры (C4 Level 2)

| Контейнер | Ответственность | Технологии |
|---|---|---|
| SPA-клиент | Поиск, карточка, заявка, статус Saga, вход | HTML/CSS/JS без сборки |
| Nginx | Статика SPA, reverse proxy `/api/*`, алиасы | nginx |
| API Gateway | JWT, RBAC, rate limit, round-robin Listing, failover | FastAPI, httpx, PyJWT |
| Auth Service | Регистрация, логин, JWT, роли | FastAPI, bcrypt |
| Listing Catalog | Write-модель объявлений, статусы, Kafka producer | FastAPI, kafka-python |
| Search Service | Read-модель, инвертированный индекс, фильтры | FastAPI, kafka-python |
| Booking Service | Saga-оркестратор, состояния заявки, компенсации | FastAPI, pika, pybreaker |
| Document Service | Проверка документов, Circuit Breaker реестра | FastAPI, requests, pybreaker |
| Payment / Deposit | Депозит по RabbitMQ, gRPC-проверка | Python, pika, grpcio |
| Notification | Уведомления по событиям Saga | Python, pika |
| Booking Event Store | Event Sourcing, append-only, проекция | FastAPI, kafka-python |
| Analytics | CQRS-агрегаты по трём Kafka-топикам | FastAPI, kafka-python |
| Registry stub | Эмуляция ЕГРН: `ok/fail/reject/slow` | FastAPI |

Инфраструктура: Kafka (3 партиции), RabbitMQ, Consul, Prometheus, Grafana,
Loki/Promtail, Jaeger. Диаграмма: `docs/diagrams/d2_c4_l2.html`.

### Порты и сеть

Все контейнеры — в сети `marketplace_lab_marketplace_net`, обращаются друг к
другу по DNS-именам. Наружу проброшены Nginx (`80`), Grafana (`3000`),
Prometheus (`9090`), Jaeger (`16686`), Loki (`3100`), Consul (`8500`),
RabbitMQ (`5672`, UI `15672`), Kafka UI (`8090`), registry-stub (`8010`),
Payment gRPC (`50051`).

## 4. Взаимодействия

### 4.1 Синхронные вызовы

Клиент → Nginx → Gateway → сервис. Gateway проверяет JWT и передаёт внутрь
`X-User-Id`, `X-User-Role`, `X-User-Email`; сервисы JWT не проверяют, а
доверяют шлюзу и выполняют RBAC. Префикс `/api/<service>` снимается:
`/api/applications/42` → `booking:8000/42`.

Внутренние синхронные вызовы:

- Booking → Listing: `GET /{id}`, `POST /{id}/reserve`, `POST /{id}/release`;
- Booking → Document: `POST /check` (CB, таймаут 3 с);
- Document → Registry stub: `POST /verify` (CB, таймаут 2,5 с);
- Booking → Payment: gRPC `CheckPaymentStatus` (диагностика, CB);
- Search → Listing: bootstrap read-модели при холодном старте.

### 4.2 Асинхронные события

**Kafka, `listing-events`** (ключ — `listingId`, 3 партиции):

- `ListingCreated`, `ListingUpdated`, `ListingDeleted`;
- потребители: Search (read-модель), Analytics.

**Kafka, `booking-events`** (ключ — `applicationId`):

- `ApplicationSubmitted`, `DocumentsPending`, `DocumentsVerified`,
  `DocumentsRejected`, `DepositRequested`, `DepositFailed`,
  `BookingConfirmed`, `BookingCancelled`;
- потребитель: Analytics.

**Kafka, `booking-es-events`**:

- события Event Store: `ApplicationCreated`, `ApplicationPaid`,
  `ApplicationCancelled`;
- потребитель: Analytics (аудит).

**RabbitMQ, topic-exchange `rental_events`**:

| Routing key | Producer | Consumer | Смысл |
|---|---|---|---|
| `deposit.requested` | Booking | Payment | запрос депозита |
| `deposit.completed` | Payment | Booking | депозит списан |
| `deposit.failed` | Payment | Booking, Notification | отказ платежа |
| `booking.confirmed` | Booking | Listing, Notification | аренда подтверждена |
| `booking.cancelled` | Booking | Listing, Notification | компенсация |

Очереди durable, имена привязаны к сервису-потребителю
(`booking_service.deposit_completed`, `listing_service.booking_confirmed` и т. д.).

## 5. Saga заявки

Оркестратор — Booking Service. Состояния:

```
DOCUMENTS_CHECK → DOCUMENTS_PENDING → DEPOSIT_PENDING → CONFIRMED
                              ↓                ↓
                           REJECTED         CANCELLED
```

Шаги:

1. `POST /applications` — валидация, `GET /{listingId}`, `POST /reserve`.
   Объявление становится `RESERVED`, заявка — `DOCUMENTS_CHECK`.
2. `POST /check` в Document. Ответ:
   - `VERIFIED` → `DEPOSIT_PENDING`, публикация `DocumentsVerified`;
   - `PENDING` (CB открыт или таймаут) → `DOCUMENTS_PENDING`, объявление
     остаётся `RESERVED`, Saga приостановлена;
   - `REJECTED` → `REJECTED` + компенсация.
3. `deposit.requested` в RabbitMQ. Payment списывает депозит и отвечает
   `deposit.completed` или `deposit.failed`.
4. Успех → `CONFIRMED`, `booking.confirmed`, Listing переводит объявление в
   `RENTED`. Ошибка → `CANCELLED`, `booking.cancelled`, Listing возвращает
   `AVAILABLE`.

Компенсация идемпотентна: повторное `booking.cancelled` не ломает статус, а
Payment не создаёт второй депозит. `POST /{id}/retry-documents` продолжает
приостановленную Saga после восстановления реестра.

Диаграмма: `docs/diagrams/d4_saga_sequence.html`.

## 6. Circuit Breaker

Два уровня защиты:

1. **Document → внешний реестр** (`registry-egrn`): `fail_max=3`,
   `reset_timeout=15 c`, `success_threshold=1`. При `OPEN` сервис не ходит в
   реестр и возвращает `decision=PENDING` (HTTP 503 внутри, наружу — понятный
   ответ).
2. **Booking → Document**: при недоступности Document заявка не отменяется, а
   остаётся `DOCUMENTS_PENDING`; объявление остаётся `RESERVED`.

Диагностика: `GET /api/documents/circuit/state`,
`POST /api/documents/circuit/reset`, `GET /api/applications/circuit/state`.
Режимы registry-stub переключаются через `POST :8010/control`
(`ok/fail/reject/slow`) — это позволяет воспроизвести отказ на защите.

Диаграмма: `docs/diagrams/d6_circuit_breaker.html`.

## 7. CQRS и Event Sourcing

### CQRS каталога

- **Write model** — Listing Catalog: CRUD, валидация, статусы
  (`AVAILABLE/RESERVED/RENTED`), публикация событий в `listing-events`.
- **Read model** — Search Service: инвертированный индекс по названию, городу,
  району, адресу, типу; фильтры `city`, `type`, `rooms`, `minPrice`,
  `maxPrice`, `status`; префиксные подсказки; статистика `indexedListings`,
  `projectedEvents`.
- **Проекция** пересобирается из Kafka (`auto_offset_reset=earliest`) и
  дедуплицирует события по `eventId`; при холодном старте возможен bootstrap
  из Listing.

Согласованность eventual: после публикации объявление появляется в поиске с
задержкой в доли секунды. E2E проверяет это ожиданием, а не `sleep`.

### Event Sourcing заявок

`booking_es_service` — отдельный внутренний сервис аудита:

- команды `POST /applications`, `/pay`, `/cancel`;
- агрегат восстанавливается rehydration из событий;
- проверка версии защищает от конкурентных команд (409);
- read-модель обновляется из Kafka, `GET /applications/{id}` читает только её;
- `GET /applications/{id}/events` отдаёт журнал событий.

## 8. API

### Внешний API (через Nginx/Gateway)

| Метод | Путь | Назначение | JWT |
|---|---|---|---|
| POST | `/api/auth/register` | регистрация (`email`, `password`, `role`) | нет |
| POST | `/api/auth/login` | логин → `access_token` | нет |
| GET | `/api/auth/me` | текущий пользователь | да |
| GET | `/api/listings` | список объявлений | нет |
| GET | `/api/listings/{id}` | карточка объявления | нет |
| POST | `/api/listings` | создать объявление | да, landlord/admin |
| PUT | `/api/listings/{id}` | изменить объявление | да, владелец/admin |
| DELETE | `/api/listings/{id}` | удалить объявление | да, владелец/admin |
| GET | `/api/search` | поиск по read-модели | нет |
| GET | `/api/search/suggestions` | подсказки | нет |
| GET | `/api/search/stats` | статистика индекса | нет |
| POST | `/api/applications` | подать заявку | да, tenant/admin |
| GET | `/api/applications/{id}` | статус и история Saga | да |
| GET | `/api/applications` | заявки пользователя | да |
| POST | `/api/applications/{id}/retry-documents` | повтор проверки | да |
| POST | `/api/applications/{id}/cancel` | отмена | да |
| POST | `/api/documents/check` | проверка документов | да |
| GET | `/api/documents/checks/{applicationId}` | результат проверки | да |
| GET | `/api/documents/circuit/state` | состояние CB | да |
| POST | `/api/documents/circuit/reset` | сброс CB | да |
| POST | `/api/es/applications` | команда Event Store | да |
| GET | `/api/es/applications/{id}` | проекция чтения | да |
| GET | `/api/es/applications/{id}/events` | журнал событий | да |
| GET | `/api/analytics/summary` | агрегаты | нет |

Публичные GET: `/api/listings*`, `/api/search*`, `/api/analytics*`; health и
Swagger — тоже без токена, сами бизнес-операции защищены.

### Внутренний API

- Listing: `POST /{id}/reserve`, `POST /{id}/release`.
- Document: `POST /check`, `GET /checks/{application_id}`.
- Payment gRPC (`payment.proto`):

```proto
service PaymentService {
  rpc CheckPaymentStatus(CheckRequest) returns (CheckResponse);
}
message CheckRequest {
  string order_id = 1;
  double amount = 2;
  bool simulate_failure = 3;
}
message CheckResponse {
  string status = 1;   // PAID | PROCESSING | FAILED
  string message = 2;
}
```

### Топики и очереди

- Kafka: `listing-events`, `booking-events`, `booking-es-events` (3 партиции,
  ключ — id агрегата, порядок для одного объекта гарантирован).
- RabbitMQ: exchange `rental_events`, routing keys из таблицы выше.

## 9. Архитектура микросервиса (Booking)

Booking построен по гексагональному принципу:

- **Домен**: `Saga Orchestrator`, `Application Aggregate`,
  `Compensation Policy`, state machine заявки — не зависят от HTTP, AMQP и
  Kafka.
- **Входящие адаптеры**: REST-контроллер, RabbitMQ listener
  (`deposit.completed/failed`), scheduler/retry.
- **Исходящие адаптеры**: HTTP-клиенты Listing и Document, RabbitMQ producer,
  Kafka publisher, gRPC-клиент Payment.
- **Порты**: `ApplicationServicePort`, `DepositPort`, `ListingPort`,
  `DocumentPort`, `PaymentPort`, `EventPublisherPort`.

Circuit Breaker и propagation трейсов живут в исходящих адаптерах, поэтому
домен остаётся чистым и тестируемым. Диаграмма:
`docs/diagrams/d3_hexagonal_booking.html`.

## 10. Надёжность и наблюдаемость

- **Таймауты** на всех внешних вызовах (2–3 с), чтобы поток не зависал.
- **Идемпотентность** обработчиков: переходы проверяют текущий статус;
  Analytics дедуплицирует события по `eventId`.
- **Health-эндпоинты** у всех сервисов + healthcheck в compose; Consul
  регистрирует сервисы.
- **Метрики** Prometheus: HTTP latencies, ошибки, бизнес-счётчики
  (`applications_created`, `applications_confirmed`, `documents_rejected`,
  `circuit_state`), дашборды Grafana «технический» и «бизнес».
- **Логи** — JSON в stdout с `trace_id`/`span_id`, собираются Promtail → Loki.
- **Трейсы** — OpenTelemetry → Jaeger; один E2E-сценарий виден как цепочка
  `api-gateway → booking → document → registry-stub → payment` и т. д.

## 11. Развёртывание

```bash
docker compose up -d --build
docker compose ps
python tests/e2e_coursework.py
```

Конфигурация — переменные окружения в `docker-compose.yml` и `.env`
(`JWT_SECRET`, лимиты). Секреты не коммитятся. Для чистой машины достаточно
Docker; Python нужен только для запуска E2E-теста.

## 12. Известные упрощения и направления развития

- Заменить in-memory/JSON-хранилища на PostgreSQL с отдельной БД на сервис.
- Вынести rate limiting в Redis (сейчас — в памяти инстанса Gateway).
- Добавить outbox для гарантированной публикации событий при сбое брокера.
- Перейти на постоянное хранилище трейсов и метрик.
- Реализовать реальные адаптеры ЕГРН, платежей и уведомлений.
- Добавить contract-тесты (Pact) и chaos-тесты для CB/Saga.
