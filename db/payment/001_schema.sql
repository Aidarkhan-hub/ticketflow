-- =====================================================================
-- payment_db — своя база у платёжного сервиса.
-- Сервисы не ходят в чужие таблицы: общаются только событиями.
-- =====================================================================

CREATE TABLE payments (
    id           UUID        PRIMARY KEY,
    booking_id   UUID        NOT NULL UNIQUE,   -- одна оплата на бронь (идемпотентность)
    event_id     BIGINT      NOT NULL,
    user_id      TEXT        NOT NULL,
    amount_cents INTEGER     NOT NULL,
    currency     TEXT        NOT NULL,
    status       TEXT        NOT NULL CHECK (status IN ('SUCCEEDED', 'FAILED', 'REFUNDED')),
    failure_reason TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_payments_user ON payments (user_id, created_at DESC);

CREATE TABLE outbox (
    id           BIGSERIAL   PRIMARY KEY,
    topic        TEXT        NOT NULL,
    msg_key      TEXT        NOT NULL,
    event_type   TEXT        NOT NULL,
    message_id   UUID        NOT NULL UNIQUE,
    payload      BYTEA       NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);
CREATE INDEX idx_outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

CREATE TABLE processed_messages (
    consumer     TEXT NOT NULL,
    message_id   UUID NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, message_id)
);
