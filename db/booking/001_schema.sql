-- =====================================================================
-- booking_db — база сервиса бронирования (database-per-service)
-- Реляционная модель: строгие инварианты (место нельзя продать дважды)
-- проще всего гарантировать в ACID-СУБД с блокировками строк.
-- =====================================================================

CREATE TABLE venues (
    id         BIGSERIAL PRIMARY KEY,
    name       TEXT NOT NULL,
    city       TEXT NOT NULL
);

CREATE TABLE events (
    id          BIGSERIAL PRIMARY KEY,
    venue_id    BIGINT      NOT NULL REFERENCES venues(id),
    title       TEXT        NOT NULL,
    starts_at   TIMESTAMPTZ NOT NULL,
    price_cents INTEGER     NOT NULL CHECK (price_cents >= 0),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- B-tree индекс: афиша сортируется/фильтруется по дате начала.
CREATE INDEX idx_events_starts_at ON events (starts_at);

-- ---------------------------------------------------------------------
-- seats: горизонтальное партиционирование по HASH(event_id).
-- Все места одного концерта лежат в одной партиции → запрос схемы зала
-- (WHERE event_id = ?) читает ровно одну партицию (partition pruning).
-- Первичный ключ обязан включать ключ партиционирования.
-- ---------------------------------------------------------------------
CREATE TABLE seats (
    event_id    BIGINT      NOT NULL,
    seat_no     TEXT        NOT NULL,              -- например 'A-12'
    status      TEXT        NOT NULL DEFAULT 'AVAILABLE'
                CHECK (status IN ('AVAILABLE', 'HELD', 'SOLD')),
    booking_id  UUID,
    version     INTEGER     NOT NULL DEFAULT 0,    -- счётчик изменений (оптимистичная версия)
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (event_id, seat_no),
    -- инвариант: у занятого места всегда есть бронь, у свободного — нет
    CHECK ((status = 'AVAILABLE') = (booking_id IS NULL))
) PARTITION BY HASH (event_id);

CREATE TABLE seats_p0 PARTITION OF seats FOR VALUES WITH (MODULUS 4, REMAINDER 0);
CREATE TABLE seats_p1 PARTITION OF seats FOR VALUES WITH (MODULUS 4, REMAINDER 1);
CREATE TABLE seats_p2 PARTITION OF seats FOR VALUES WITH (MODULUS 4, REMAINDER 2);
CREATE TABLE seats_p3 PARTITION OF seats FOR VALUES WITH (MODULUS 4, REMAINDER 3);

CREATE INDEX idx_seats_booking ON seats (event_id, booking_id) WHERE booking_id IS NOT NULL;

-- ---------------------------------------------------------------------
-- bookings: тоже HASH(event_id) — бронь лежит рядом с местами концерта.
-- Жизненный цикл (state machine):
--   PENDING ──payment ok──▶ CONFIRMED
--   PENDING ──payment fail─▶ CANCELLED
--   PENDING ──TTL истёк────▶ EXPIRED
-- ---------------------------------------------------------------------
CREATE TABLE bookings (
    id           UUID        NOT NULL,
    event_id     BIGINT      NOT NULL,
    user_id      TEXT        NOT NULL,
    status       TEXT        NOT NULL
                 CHECK (status IN ('PENDING', 'CONFIRMED', 'CANCELLED', 'EXPIRED')),
    seat_nos     TEXT[]      NOT NULL,
    amount_cents INTEGER     NOT NULL CHECK (amount_cents >= 0),
    cancel_reason TEXT,
    expires_at   TIMESTAMPTZ NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (event_id, id)
) PARTITION BY HASH (event_id);

CREATE TABLE bookings_p0 PARTITION OF bookings FOR VALUES WITH (MODULUS 4, REMAINDER 0);
CREATE TABLE bookings_p1 PARTITION OF bookings FOR VALUES WITH (MODULUS 4, REMAINDER 1);
CREATE TABLE bookings_p2 PARTITION OF bookings FOR VALUES WITH (MODULUS 4, REMAINDER 2);
CREATE TABLE bookings_p3 PARTITION OF bookings FOR VALUES WITH (MODULUS 4, REMAINDER 3);

-- Поиск брони по id без event_id → индекс в каждой партиции (scatter-gather).
CREATE INDEX idx_bookings_id   ON bookings (id);
-- «Мои брони»: составной индекс под ORDER BY created_at DESC.
CREATE INDEX idx_bookings_user ON bookings (user_id, created_at DESC);
-- Частичный индекс: фоновой задаче нужны только просроченные PENDING.
CREATE INDEX idx_bookings_pending_exp ON bookings (expires_at) WHERE status = 'PENDING';

-- ---------------------------------------------------------------------
-- Идемпотентность HTTP-запросов: повтор POST /bookings с тем же
-- Idempotency-Key возвращает ту же бронь, а не создаёт вторую.
-- ---------------------------------------------------------------------
CREATE TABLE idempotency_keys (
    key        TEXT PRIMARY KEY,
    booking_id UUID   NOT NULL,
    event_id   BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------
-- Transactional Outbox: событие пишется в ту же транзакцию, что и
-- изменение данных. Relay потом публикует его в Kafka.
-- Это решает проблему dual write (БД + брокер без 2PC).
-- ---------------------------------------------------------------------
CREATE TABLE outbox (
    id           BIGSERIAL   PRIMARY KEY,
    topic        TEXT        NOT NULL,
    msg_key      TEXT        NOT NULL,   -- ключ партиционирования Kafka
    event_type   TEXT        NOT NULL,
    message_id   UUID        NOT NULL UNIQUE,
    payload      BYTEA       NOT NULL,   -- уже закодировано в Avro (wire format)
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);
CREATE INDEX idx_outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

-- Идемпотентный consumer: at-least-once доставка + дедупликация
-- = эффект exactly-once.
CREATE TABLE processed_messages (
    consumer     TEXT NOT NULL,
    message_id   UUID NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, message_id)
);

-- =====================================================================
-- Демо-данные
-- =====================================================================
INSERT INTO venues (name, city) VALUES
    ('Barys Arena', 'Astana'),
    ('Palace of the Republic', 'Almaty');

INSERT INTO events (venue_id, title, starts_at, price_cents) VALUES
    (1, 'Steppe Rock Festival', now() + interval '30 days', 1500000),
    (2, 'Jazz Night Almaty',    now() + interval '45 days',  900000),
    (1, 'Data Systems Meetup',  now() + interval '10 days',  100000);

-- Зал: ряды A..J по 20 мест (200 мест) для каждого концерта.
INSERT INTO seats (event_id, seat_no)
SELECT e.id, chr(64 + r) || '-' || s
FROM events e, generate_series(1, 10) AS r, generate_series(1, 20) AS s;
