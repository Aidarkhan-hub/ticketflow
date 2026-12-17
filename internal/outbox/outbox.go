// Package outbox реализует паттерн Transactional Outbox.
//
// Проблема dual write: «записать в БД и отправить в Kafka» — две разные
// системы, общей транзакции нет. Если упасть между ними, получим либо
// событие без данных, либо данные без события.
//
// Решение: событие пишется в таблицу outbox В ТОЙ ЖЕ транзакции, что и
// бизнес-данные (атомарно). Отдельный relay читает outbox и публикует
// в Kafka. Гарантия — at-least-once (дубликаты отсекают consumer'ы).
package outbox

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
)

type Message struct {
	Topic     string
	Key       string
	EventType string
	MessageID string
	Payload   []byte
}

// Insert вызывается внутри бизнес-транзакции.
func Insert(ctx context.Context, tx pgx.Tx, m Message) error {
	_, err := tx.Exec(ctx,
		`INSERT INTO outbox (topic, msg_key, event_type, message_id, payload)
		 VALUES ($1, $2, $3, $4::uuid, $5)`,
		m.Topic, m.Key, m.EventType, m.MessageID, m.Payload)
	return err
}

type Relay struct {
	Pool      *pgxpool.Pool
	Writer    *kafka.Writer
	Log       *slog.Logger
	BatchSize int
	Interval  time.Duration
}

// Run публикует накопившиеся события, пока ctx не отменён
// (запускается только на инстансе-лидере, см. package leader).
func (r *Relay) Run(ctx context.Context) {
	if r.BatchSize == 0 {
		r.BatchSize = 200
	}
	if r.Interval == 0 {
		r.Interval = 200 * time.Millisecond
	}
	r.Log.Info("outbox relay started")
	defer r.Log.Info("outbox relay stopped")
	for {
		n, err := r.publishBatch(ctx)
		if err != nil && ctx.Err() == nil {
			// Kafka недоступна → события остаются в outbox и уйдут позже.
			r.Log.Warn("outbox publish failed, will retry", "err", err)
		}
		if n == r.BatchSize {
			continue // есть ещё — без паузы
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(r.Interval):
		}
	}
}

func (r *Relay) publishBatch(ctx context.Context) (int, error) {
	var published int
	err := pgx.BeginFunc(ctx, r.Pool, func(tx pgx.Tx) error {
		// SKIP LOCKED: если вдруг два relay работают одновременно
		// (например, в момент смены лидера), они не возьмут одни и те же строки.
		rows, err := tx.Query(ctx,
			`SELECT id, topic, msg_key, event_type, message_id::text, payload
			   FROM outbox
			  WHERE published_at IS NULL
			  ORDER BY id
			  LIMIT $1
			  FOR UPDATE SKIP LOCKED`, r.BatchSize)
		if err != nil {
			return err
		}
		var ids []int64
		var msgs []kafka.Message
		for rows.Next() {
			var id int64
			var m Message
			if err := rows.Scan(&id, &m.Topic, &m.Key, &m.EventType, &m.MessageID, &m.Payload); err != nil {
				rows.Close()
				return err
			}
			ids = append(ids, id)
			msgs = append(msgs, kafka.Message{
				Topic: m.Topic,
				Key:   []byte(m.Key),
				Value: m.Payload,
				Headers: []kafka.Header{
					{Key: "event-type", Value: []byte(m.EventType)},
					{Key: "message-id", Value: []byte(m.MessageID)},
					{Key: "content-type", Value: []byte("application/vnd.ticketflow.avro")},
				},
			})
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		if len(msgs) == 0 {
			return nil
		}
		// Сначала публикуем, потом помечаем. Если упадём после публикации,
		// но до COMMIT — событие уйдёт повторно (at-least-once).
		if err := r.Writer.WriteMessages(ctx, msgs...); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE outbox SET published_at = now() WHERE id = ANY($1)`, ids); err != nil {
			return err
		}
		published = len(msgs)
		return nil
	})
	if err == nil && published > 0 {
		r.Log.Debug("outbox published", "count", published)
	}
	return published, err
}
