# Платформа аренды недвижимости

Курсовой проект по дисциплине «Архитектура информационных систем»:
микросервисная платформа, в которой арендатор находит жильё, подаёт заявку,
проходит проверку документов, оплачивает депозит и получает подтверждение
аренды. Стенд развивает лабораторную архитектуру `marketplace_lab` (Auth,
Gateway, RabbitMQ, Kafka, Consul, Prometheus/Grafana/Loki/Jaeger) и добавляет
прикладные сервисы аренды.

Подробнее об устройстве системы читайте в [ARCHITECTURE.md](./ARCHITECTURE.md).


**Авторы:** Мацуков М.В., Верховцева Е.А. (группа 8И42).

## Что демонстрирует проект

| Архитектурный акцент | Где смотреть |
|---|---|
| **Saga (оркестрация)** | `booking_service/main.py`: заявка → документы → депозит → подтверждение, компенсации `booking.cancelled` |
| **Circuit Breaker** | `document_service/main.py` (внешний реестр ЕГРН), `booking_service/main.py` (Document), `payment_service` gRPC-клиент |
| **CQRS** | `listing_service` — write-модель и Kafka; `search_service` — read-модель и инвертированный индекс; `analytics_service` — агрегаты |
| **Event Sourcing** | `booking_es_service`: append-only Event Store, rehydration, проекция чтения |
| **API Gateway** | `api_gateway/main.py`: JWT, RBAC, rate limiting, публичные GET, failover |
| **Observability** | JSON-логи → Loki, метрики → Prometheus/Grafana, трейсы → Jaeger |

## Быстрый старт

```bash
cd marketplace_lab
docker compose up -d --build     # первый запуск собирает образы
docker compose ps                # все контейнеры Up / Healthy
```

Остановка:

```bash
docker compose down              # данные в памяти и volume сохраняются согласно compose
```

Секреты и лимиты — в `.env` (файл не коммитится):

```
JWT_SECRET=...
RATE_LIMIT_MAX=1000
RATE_LIMIT_WINDOW=900
LOGIN_RATE_LIMIT_MAX=100
```

## Адреса стенда

| Компонент | Адрес |
|---|---|
| SPA-клиент (Nginx) | http://localhost |
| Индекс Swagger | http://localhost/api-docs |
| Auth Service | http://localhost/api/auth/docs |
| Listing Catalog | http://localhost/api/listings/docs |
| Search Service | http://localhost/api/search/docs |
| Booking Service | http://localhost/api/applications/docs |
| Document Service | http://localhost/api/documents/docs |
| Booking Event Store | http://localhost/api/es/docs |
| Analytics Service | http://localhost/api/analytics/docs |
| Grafana | http://localhost:3000 (admin/admin) |
| Jaeger | http://localhost:16686 |
| Prometheus | http://localhost:9090 |
| Consul UI | http://localhost:8500 |
| RabbitMQ UI | http://localhost:15672 (guest/guest) |
| Kafka UI | http://localhost:8090 |
| Registry stub (ЕГРН) | http://localhost:8010 |

Наружу проброшены только Nginx, инфраструктурные UI, registry-stub и gRPC-порт
Payment (`50051`). Бизнес-сервисы доступны исключительно через Gateway.

## Роли и пользовательский сценарий

Роли Auth: `tenant` (арендатор), `landlord` (арендодатель), `admin`.

1. Арендатор ищет жильё на главной странице (поиск идёт в read-модель Search).
2. Открывает карточку и подаёт заявку с набором документов.
3. Booking резервирует объявление, проверяет документы и запускает депозит.
4. После успешного депозита заявка становится `CONFIRMED`, объявление — `RENTED`.
5. Арендодатель публикует объявление через «Сдать жильё»: запись попадает в
   Listing и через Kafka `listing-events` появляется в поиске (CQRS).

Демо-аккаунты не зашиты: пользователь регистрируется на странице входа.

## Проверка

Health-эндпоинты публичны, остальные операции требуют JWT:

```bash
curl http://localhost/api/auth/health
curl http://localhost/api/listings/health
curl http://localhost/api/search/health
curl http://localhost/api/applications/health
curl http://localhost/api/documents/health
curl http://localhost/api/analytics/health
curl http://localhost/api/es/health
```

Полный автоматический E2E (позитивный сценарий, три негативных, CQRS, ES,
аналитика):

```bash
python tests/e2e_coursework.py
```

Результат сохраняется в `artifacts/coursework/e2e_results.json`.

Полезные ручные проверки:

```bash
# Каталог и поиск (публично)
curl "http://localhost/api/listings?status=AVAILABLE"
curl "http://localhost/api/search?q=Томск&type=apartment&status=AVAILABLE"

# Состояние предохранителя документооборота
curl http://localhost/api/documents/circuit/state

# Переключение режима внешнего реестра: ok | fail | reject | slow
curl -X POST http://localhost:8010/control -H "Content-Type: application/json" -d "{\"mode\":\"fail\"}"
curl -X POST http://localhost:8010/control -H "Content-Type: application/json" -d "{\"mode\":\"ok\"}"

# Сброс предохранителя после восстановления реестра
curl -X POST http://localhost/api/documents/circuit/reset
```

## Негативные сценарии

| Сценарий | Как воспроизвести | Ожидаемое поведение |
|---|---|---|
| Отказ депозита | заявка с `forceFailure: true` | `deposit.failed` → компенсация `booking.cancelled` → заявка `CANCELLED`, объявление `AVAILABLE` |
| Недействительный документ | `documentIds` содержит `invalid` | реестр отклоняет → `REJECTED`, объявление возвращается в `AVAILABLE` |
| Недоступность реестра | registry-stub в режиме `fail`, 3 проверки | Circuit Breaker `OPEN`, заявка `DOCUMENTS_PENDING`, объявление `RESERVED`; после `circuit/reset` и `retry-documents` — `CONFIRMED`/`RENTED` |
| Недоступность Document | остановить контейнер `document` | Booking не отменяет заявку, а оставляет её в `DOCUMENTS_PENDING` для повтора |

## Структура репозитория

```
auth_service/            JWT, роли, регистрация
listing_service/         write-модель объявлений, Kafka producer, reserve/release
search_service/          CQRS read-модель, инвертированный индекс
booking_service/         Saga-оркестратор, компенсации, RabbitMQ, gRPC
document_service/        проверка документов, Circuit Breaker внешнего реестра
registry_stub_service/   эмуляция ЕГРН (ok/fail/reject/slow)
payment_service/         депозит по RabbitMQ, gRPC CheckPaymentStatus
booking_es_service/      Event Sourcing и проекция заявок
notification_service/    уведомления по событиям Saga
analytics_service/       CQRS-агрегаты по Kafka
api_gateway/             маршрутизация, JWT, RBAC, rate limit, failover
frontend/                SPA без сборки (HTML/CSS/JS)
nginx/                   входная точка и раздача SPA
grafana/, prometheus.yml observability
tests/e2e_coursework.py  сквозной автотест
docs/diagrams/           исходники диаграмм (SVG/HTML)
ARCHITECTURE.md          архитектурное описание
```

Лабораторные сервисы прошлых работ (`catalog_service`, `order_service`,
`order_es_service`, `graphql_gateway`) сохранены в репозитории, но не входят в
текущий compose-профиль.

## Ограничения стенда

- Хранилища сервисов в памяти или в JSON-файлах на volume: после пересоздания
  контейнеров данные могут быть потеряны.
- Jaeger хранит трейсы в памяти (`SPAN_STORAGE_TYPE=memory`).
- Registry stub — учебная эмуляция ЕГРН, а не реальная интеграция.
- Rate limit подобран под демонстрацию и E2E; для продакшена нужны другие
  значения и хранение счётчиков в Redis.
