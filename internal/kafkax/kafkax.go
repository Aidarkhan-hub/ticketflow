// Package kafkax — producer/consumer поверх segmentio/kafka-go.
package kafkax

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/segmentio/kafka-go"
)

// NewWriter создаёт producer.
//   - RequiredAcks=RequireAll: ждём подтверждения от всех in-sync реплик
//     (вместе с min.insync.replicas=2 запись не теряется при падении лидера партиции).
//   - Hash balancer: партиция = hash(key) % N → все события одной брони
//     попадают в одну партицию и читаются строго по порядку.
func NewWriter(brokers []string) *kafka.Writer {
	return &kafka.Writer{
		Addr:                   kafka.TCP(brokers...),
		Balancer:               &kafka.Hash{},
		RequiredAcks:           kafka.RequireAll,
		BatchTimeout:           5 * time.Millisecond,
		WriteTimeout:           10 * time.Second,
		MaxAttempts:            5,
		AllowAutoTopicCreation: false,
	}
}

func Header(m kafka.Message, key string) string {
	for _, h := range m.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

// ErrSkip — сообщение нельзя обработать никогда (битый формат, неизвестная схема).
// Его логируем и пропускаем, иначе одна «ядовитая» запись заблокирует партицию.
// В проде такие сообщения отправляют в dead-letter topic.
var ErrSkip = errors.New("skip message")

type Handler func(ctx context.Context, m kafka.Message) error

// Consume — consumer group с ручным коммитом offset'а ПОСЛЕ обработки.
// Это семантика at-least-once: при падении между обработкой и коммитом
// сообщение придёт снова → обработчики обязаны быть идемпотентными.
func Consume(ctx context.Context, log *slog.Logger, brokers []string, group, topic string, h Handler) {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		GroupID:        group,
		Topic:          topic,
		MinBytes:       1,
		MaxBytes:       10e6,
		MaxWait:        500 * time.Millisecond,
		StartOffset:    kafka.FirstOffset,
		CommitInterval: 0, // синхронный коммит
	})
	defer r.Close()
	log = log.With("group", group, "topic", topic)
	log.Info("consumer started")

	for {
		m, err := r.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Warn("fetch failed", "err", err)
			time.Sleep(time.Second)
			continue
		}

		// Транзиентные ошибки (БД недоступна и т.п.) — повторяем с backoff,
		// не коммитя offset. Порядок внутри партиции сохраняется.
		backoff := 200 * time.Millisecond
		for {
			err = h(ctx, m)
			if err == nil || errors.Is(err, ErrSkip) || ctx.Err() != nil {
				break
			}
			log.Error("handler failed, will retry", "partition", m.Partition, "offset", m.Offset, "err", err)
			time.Sleep(backoff)
			if backoff < 10*time.Second {
				backoff *= 2
			}
		}
		if ctx.Err() != nil {
			return
		}
		if errors.Is(err, ErrSkip) {
			log.Error("poison message skipped", "partition", m.Partition, "offset", m.Offset)
		}
		if err := r.CommitMessages(ctx, m); err != nil && ctx.Err() == nil {
			log.Warn("commit failed (message may be redelivered)", "err", err)
		}
	}
}
