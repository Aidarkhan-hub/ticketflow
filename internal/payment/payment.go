// Package payment — платёжный сервис (участник саги).
package payment

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"

	"ticketflow/internal/events"
	"ticketflow/internal/kafkax"
	"ticketflow/internal/outbox"
	"ticketflow/internal/platform"
)

const consumerName = "payment-service"

type Service struct {
	Pool        *pgxpool.Pool
	Log         *slog.Logger
	FailureRate float64 // доля случайных отказов «банка»
}

// HandleBookingEvent — обработчик booking.events.
func (s *Service) HandleBookingEvent(ctx context.Context, m kafka.Message) error {
	_, schemaID, v, err := events.Decode(m.Value)
	if err != nil {
		s.Log.Error("cannot decode", "err", err)
		return kafkax.ErrSkip
	}
	msgID := kafkax.Header(m, "message-id")
	switch e := v.(type) {
	case *events.BookingCreated:
		return s.charge(ctx, msgID, schemaID, e)
	case *events.BookingCancelled:
		if e.Refund {
			return s.refund(ctx, msgID, e)
		}
	}
	return nil // остальные события платёжному сервису не интересны
}

// gateway имитирует внешний платёжный шлюз. booking_id передаётся как
// idempotency key шлюза: повторный вызов для той же брони не спишет деньги дважды.
func (s *Service) gateway(ctx context.Context, bookingID, userID string, amount int32) (ok bool, reason string) {
	select {
	case <-ctx.Done():
		return false, "cancelled"
	case <-time.After(time.Duration(100+rand.IntN(300)) * time.Millisecond):
	}
	if strings.Contains(userID, "nofunds") {
		return false, "insufficient funds"
	}
	if rand.Float64() < s.FailureRate {
		return false, "bank declined"
	}
	return true, ""
}

func (s *Service) charge(ctx context.Context, msgID string, schemaID uint32, e *events.BookingCreated) error {
	channel := "n/a"
	if e.Channel != nil {
		channel = *e.Channel
	}
	s.Log.Info("charging", "booking_id", e.BookingID, "amount", e.AmountCents, "schema_id", schemaID, "channel", channel)

	// Внешний вызов — ВНЕ транзакции БД: нельзя держать транзакцию и блокировки
	// открытыми, пока ждём сеть.
	ok, reason := s.gateway(ctx, e.BookingID, e.UserID, e.AmountCents)
	paymentID := platform.NewUUID()

	return platform.WithTx(ctx, s.Pool, pgx.ReadCommitted, func(tx pgx.Tx) error {
		first, err := platform.MarkProcessed(ctx, tx, consumerName, msgID)
		if err != nil || !first {
			return err
		}
		status := "SUCCEEDED"
		var failure *string
		if !ok {
			status, failure = "FAILED", &reason
		}
		// UNIQUE(booking_id) — вторая линия защиты от двойного списания.
		tag, err := tx.Exec(ctx,
			`INSERT INTO payments (id, booking_id, event_id, user_id, amount_cents, currency, status, failure_reason)
			 VALUES ($1::uuid, $2::uuid, $3, $4, $5, $6, $7, $8)
			 ON CONFLICT (booking_id) DO NOTHING`,
			paymentID, e.BookingID, e.EventID, e.UserID, e.AmountCents, e.Currency, status, failure)
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}

		var eventType string
		var ev any
		if ok {
			eventType = events.TypePaymentSucceeded
			ev = events.PaymentSucceeded{MessageID: platform.NewUUID(), OccurredAt: time.Now().UnixMilli(),
				PaymentID: paymentID, BookingID: e.BookingID, EventID: e.EventID, AmountCents: e.AmountCents}
		} else {
			eventType = events.TypePaymentFailed
			ev = events.PaymentFailed{MessageID: platform.NewUUID(), OccurredAt: time.Now().UnixMilli(),
				PaymentID: paymentID, BookingID: e.BookingID, EventID: e.EventID, Reason: reason}
		}
		payload, err := events.Encode(eventType, ev)
		if err != nil {
			return err
		}
		var outMsgID string
		switch x := ev.(type) {
		case events.PaymentSucceeded:
			outMsgID = x.MessageID
		case events.PaymentFailed:
			outMsgID = x.MessageID
		}
		s.Log.Info("payment processed", "booking_id", e.BookingID, "status", status)
		return outbox.Insert(ctx, tx, outbox.Message{
			Topic: events.TopicPayment, Key: e.BookingID, EventType: eventType,
			MessageID: outMsgID, Payload: payload,
		})
	})
}

func (s *Service) refund(ctx context.Context, msgID string, e *events.BookingCancelled) error {
	return platform.WithTx(ctx, s.Pool, pgx.ReadCommitted, func(tx pgx.Tx) error {
		first, err := platform.MarkProcessed(ctx, tx, consumerName, msgID)
		if err != nil || !first {
			return err
		}
		tag, err := tx.Exec(ctx,
			`UPDATE payments SET status = 'REFUNDED', updated_at = now()
			  WHERE booking_id = $1::uuid AND status = 'SUCCEEDED'`, e.BookingID)
		if err == nil && tag.RowsAffected() == 1 {
			s.Log.Warn("payment refunded", "booking_id", e.BookingID, "reason", e.Reason)
		}
		return err
	})
}

// ---------------------------------------------------------------- HTTP

type Payment struct {
	ID            string    `json:"id"`
	BookingID     string    `json:"booking_id"`
	EventID       int64     `json:"event_id"`
	UserID        string    `json:"user_id"`
	AmountCents   int32     `json:"amount_cents"`
	Currency      string    `json:"currency"`
	Status        string    `json:"status"`
	FailureReason *string   `json:"failure_reason,omitempty"`
	CreatedAt     time.Time `json:"created_at"`
}

func (s *Service) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		platform.WriteJSON(w, 200, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /payments/{bookingID}", func(w http.ResponseWriter, r *http.Request) {
		var p Payment
		err := s.Pool.QueryRow(r.Context(),
			`SELECT id::text, booking_id::text, event_id, user_id, amount_cents, currency, status, failure_reason, created_at
			   FROM payments WHERE booking_id = $1::uuid`, r.PathValue("bookingID")).
			Scan(&p.ID, &p.BookingID, &p.EventID, &p.UserID, &p.AmountCents, &p.Currency, &p.Status, &p.FailureReason, &p.CreatedAt)
		if errors.Is(err, pgx.ErrNoRows) {
			platform.WriteError(w, 404, "payment not found (maybe not processed yet)")
			return
		}
		if err != nil {
			platform.WriteError(w, 500, err.Error())
			return
		}
		platform.WriteJSON(w, 200, p)
	})
	mux.HandleFunc("GET /payments/stats", func(w http.ResponseWriter, r *http.Request) {
		rows, err := s.Pool.Query(r.Context(),
			`SELECT status, count(*), coalesce(sum(amount_cents), 0) FROM payments GROUP BY status`)
		if err != nil {
			platform.WriteError(w, 500, err.Error())
			return
		}
		defer rows.Close()
		out := map[string]any{}
		for rows.Next() {
			var st string
			var cnt, sum int64
			if err := rows.Scan(&st, &cnt, &sum); err == nil {
				out[st] = map[string]int64{"count": cnt, "amount_cents": sum}
			}
		}
		platform.WriteJSON(w, 200, out)
	})
	return platform.Middleware(s.Log, mux)
}
