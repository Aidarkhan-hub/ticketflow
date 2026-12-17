-- =====================================================================
-- notification_db — уведомления + read-модель продаж (CQRS-проекция).
-- Данные денормализованы и строятся из потока событий:
-- их всегда можно пересчитать, перечитав топик с начала (replay).
-- =====================================================================

CREATE TABLE notifications (
    id          BIGSERIAL   PRIMARY KEY,
    user_id     TEXT        NOT NULL,
    booking_id  UUID        NOT NULL,
    kind        TEXT        NOT NULL,   -- BOOKING_CONFIRMED / BOOKING_CANCELLED
    message     TEXT        NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_notifications_user ON notifications (user_id, created_at DESC);

-- Проекция: продажи по концерту (аналог materialized view, но event-driven).
CREATE TABLE event_sales (
    event_id         BIGINT PRIMARY KEY,
    confirmed_count  INTEGER NOT NULL DEFAULT 0,
    seats_sold       INTEGER NOT NULL DEFAULT 0,
    cancelled_count  INTEGER NOT NULL DEFAULT 0,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE processed_messages (
    consumer     TEXT NOT NULL,
    message_id   UUID NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, message_id)
);
