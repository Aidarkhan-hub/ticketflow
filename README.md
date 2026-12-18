# TicketFlow — высоконагруженный сервис бронирования билетов

Финальный проект по курсу Data-Intensive Applications.
Сервис продаёт места на концерты и гарантирует, что одно место **никогда не будет продано дважды**,
даже при сотнях одновременных запросов, падении брокера сообщений или инстанса сервиса.

![Архитектура](docs/architecture.png)

## Стек

| Компонент | Технология | Зачем |
|---|---|---|
| Сервисы | Go 1.24 (stdlib `net/http`, `pgx/v5`, `kafka-go`, `hamba/avro`) | быстрые, простые бинарники, явная конкурентность |
| Основное хранилище | PostgreSQL 16, primary + streaming replica | ACID-транзакции для денег и мест, репликация для чтений |
| Брокер | Apache Kafka 3.9, 3 узла в режиме KRaft | лог событий с партициями, репликацией и consumer groups |
| Формат событий | Avro + schema id в заголовке (wire format Confluent) | компактно, строгая схема, эволюция схем |
| Балансировщик | nginx | распределяет запросы между 2 инстансами booking-service |

## Сервисы

- **booking-service** (×2 за nginx, `:8080`): каталог концертов, схема зала, брони. Пишет в primary, читает афишу с реплики.
  Один из инстансов — лидер (advisory lock): он публикует outbox в Kafka и снимает просроченные брони.
- **payment-service** (`:8082`): слушает `booking.events`, «списывает» деньги (эмуляция шлюза), публикует `payment.events`.
- **notification-service** (`:8083`): слушает `booking.events`, сохраняет уведомления и строит read-модель продаж.

### Сага бронирования

```
POST /bookings ──▶ [booking] места HELD, бронь PENDING, BookingCreated → outbox   (1 транзакция)
                         │ relay
                         ▼
                   booking.events ──▶ [payment] списание ──▶ PaymentSucceeded | PaymentFailed
                                                                      │
                   payment.events ◀───────────────────────────────────┘
                         ▼
                   [booking] CONFIRMED (места SOLD)  |  CANCELLED (места освобождаются — компенсация)
                         ▼
                   booking.events ──▶ [notification] уведомление + статистика
```
Если оплата не пришла за `HOLD_TTL` (2 минуты), бронь переходит в `EXPIRED`, а места освобождаются.
Если оплата пришла уже после истечения брони, сервис публикует `BookingCancelled{refund:true}`
и payment-service возвращает деньги.

## Запуск

Нужны Docker и Docker Compose (выделите Docker хотя бы 4 ГБ памяти).

```bash
docker compose up -d --build        # первый запуск ~2-4 мин (скачивание образов, сборка)
docker compose ps                   # все сервисы Up, kafka-init — Exited (0)
./scripts/demo.sh                   # пошаговая демонстрация основных сценариев
```

- API: http://localhost:8080  ·  Kafka UI: http://localhost:8090
- Primary БД: `localhost:5432`, реплика: `localhost:5433` (логин/пароль `app` / `app`)

> **go.sum** закоммичен: версии и хеши всех зависимостей зафиксированы, сборка воспроизводима.

### Примеры запросов

```bash
curl -s localhost:8080/events
curl -s localhost:8080/events/1/seats                        # с реплики
curl -s "localhost:8080/events/1/seats?consistency=strong"   # с primary

curl -s -X POST localhost:8080/bookings \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: my-key-1' \
  -d '{"event_id":1,"user_id":"alice","seats":["A-1","A-2"]}'

curl -s localhost:8080/bookings/<id>
curl -s localhost:8080/users/alice/bookings
curl -s localhost:8082/payments/<booking_id>
curl -s "localhost:8083/notifications?user_id=alice"
curl -s localhost:8083/stats/events/1

curl -s localhost:8080/admin/replication     # лаг репликации
curl -s localhost:8080/admin/leader          # кто лидер
curl -s localhost:8080/admin/encoding-demo   # JSON vs Avro
```

### Нагрузочный тест / гонка

```bash
# 300 человек одновременно бронируют ОДНО место → ровно один успех (202), остальные 409
go run ./cmd/loadtest -mode race -event 1 -seat B-7 -n 300 -c 100

# пропускная способность: 1000 броней случайных мест
go run ./cmd/loadtest -mode throughput -event 2 -n 1000 -c 50
```
Без локального Go: `docker compose run --rm --no-deps booking-1 loadtest -url http://gateway -mode race -event 1 -seat B-7 -n 300 -c 100`.
При `-c 300` на Windows в Docker Desktop часть запросов может получить сетевую ошибку клиента (лимит окружения), двойной продажи при этом нет.

### Сценарии отказов

```bash
./scripts/failures.sh kafka-broker    # падение 1 из 3 брокеров — работа продолжается
./scripts/failures.sh kafka-quorum    # падение 2 из 3 — события копятся в outbox, не теряются
./scripts/failures.sh payment-down    # платёжный сервис лежит — брони истекают по TTL
./scripts/failures.sh leader          # падение лидера — второй инстанс перехватывает задачи
./scripts/failures.sh replica         # падение реплики — чтения уходят на primary
```

## Структура

```
cmd/                     точки входа сервисов и loadtest
internal/booking/        бизнес-логика бронирования, сага, HTTP API
internal/payment/        платёжный сервис
internal/notification/   уведомления + CQRS-проекция
internal/events/         контракты событий, Avro-схемы, кодек
internal/outbox/         Transactional Outbox + relay
internal/kafkax/         producer (acks=all) и consumer group (at-least-once)
internal/leader/         выбор лидера через pg advisory lock
internal/platform/       конфиг, логгер, транзакции с retry, HTTP-утилиты
db/                      схемы БД (по базе на сервис) + демо-запросы EXPLAIN
deploy/                  скрипты репликации PostgreSQL, создание топиков, nginx
docs/                    архитектурная диаграмма, шпаргалка к защите
scripts/                 demo.sh, failures.sh
```

Подробный разбор по критериям оценки и вопросы к защите — в [docs/DEFENSE.md](docs/DEFENSE.md).

## Команда и вклад

Команда из двух человек: **Aidarkhan** и **Bakdaulet**.

- **Первая версия проекта** (архитектура, сервисы, схемы БД, Kafka, сага, outbox, docker compose) разработана
  совместно, без жёсткого деления по модулям. Код залит одним коммитом с аккаунта Aidarkhan.
- **Доработки после первой версии** (Bakdaulet):
  - dead-letter topics: «ядовитые» сообщения Kafka копируются в `<topic>.dlq`, а не теряются (`internal/kafkax`);
  - ретраи создания топиков в `kafka-init` и DLQ-топики (`deploy/kafka/create-topics.sh`);
  - интеграционные тесты: отсутствие двойного бронирования и идемпотентность (`internal/booking/service_test.go`);
  - исправления сборки: `GOSUMDB=off` в Dockerfile, `go.sum`, устранение гонки за тег образа у `booking-2`;
  - уточнения в [docs/DEFENSE.md](docs/DEFENSE.md).

Оба участника разбираются во всём проекте и готовы отвечать по любой его части.
