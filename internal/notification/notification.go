// Package notification — уведомления пользователям + CQRS read-модель продаж.
package notification

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"

	"ticketflow/internal/events"
	"ticketflow/internal/kafkax"
	"ticketflow/internal/platform"
)

const consumerName = "notification-service"

type Service struct {
	Pool *pgxpool.Pool
	Log  *slog.Logger
}

func (s *Service) HandleBookingEvent(ctx context.Context, m kafka.Message) error {
	_, _, v, err := events.Decode(m.Value)
	if err != nil {
		return kafkax.ErrSkip
	}
	msgID := kafkax.Header(m, "message-id")

	return platform.WithTx(ctx, s.Pool, pgx.ReadCommitted, func(tx pgx.Tx) error {
		switch e := v.(type) {
		case *events.BookingConfirmed:
			first, err := platform.MarkProcessed(ctx, tx, consumerName, msgID)
			if err != nil || !first {
				return err
			}
			text := fmt.Sprintf("Бронь %s подтверждена: концерт #%d, места %v", e.BookingID, e.EventID, e.SeatNos)
			if err := s.notify(ctx, tx, e.UserID, e.BookingID, "BOOKING_CONFIRMED", text); err != nil {
				return err
			}
			_, err = tx.Exec(ctx, `
				INSERT INTO event_sales (event_id, confirmed_count, seats_sold) VALUES ($1, 1, $2)
				ON CONFLICT (event_id) DO UPDATE
				   SET confirmed_count = event_sales.confirmed_count + 1,
				       seats_sold      = event_sales.seats_sold + EXCLUDED.seats_sold,
				       updated_at      = now()`, e.EventID, len(e.SeatNos))
			return err

		case *events.BookingCancelled:
			first, err := platform.MarkProcessed(ctx, tx, consumerName, msgID)
			if err != nil || !first {
				return err
			}
			text := fmt.Sprintf("Бронь %s отменена (%s)", e.BookingID, e.Reason)
			if e.Refund {
				text += ", деньги будут возвращены"
			}
			if err := s.notify(ctx, tx, e.UserID, e.BookingID, "BOOKING_CANCELLED", text); err != nil {
				return err
			}
			_, err = tx.Exec(ctx, `
				INSERT INTO event_sales (event_id, cancelled_count) VALUES ($1, 1)
				ON CONFLICT (event_id) DO UPDATE
				   SET cancelled_count = event_sales.cancelled_count + 1, updated_at = now()`, e.EventID)
			return err
		}
		return nil
	})
}

func (s *Service) notify(ctx context.Context, tx pgx.Tx, userID, bookingID, kind, text string) error {
	// В реальной системе здесь был бы вызов email/SMS/push-провайдера.
	s.Log.Info("📧 notification sent", "user_id", userID, "kind", kind, "text", text)
	_, err := tx.Exec(ctx,
		`INSERT INTO notifications (user_id, booking_id, kind, message) VALUES ($1, $2::uuid, $3, $4)`,
		userID, bookingID, kind, text)
	return err
}

// ---------------------------------------------------------------- HTTP

func (s *Service) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		platform.WriteJSON(w, 200, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /notifications", func(w http.ResponseWriter, r *http.Request) {
		rows, err := s.Pool.Query(r.Context(),
			`SELECT booking_id::text, kind, message, created_at FROM notifications
			  WHERE user_id = $1 ORDER BY created_at DESC LIMIT 50`, r.URL.Query().Get("user_id"))
		if err != nil {
			platform.WriteError(w, 500, err.Error())
			return
		}
		defer rows.Close()
		type item struct {
			BookingID string    `json:"booking_id"`
			Kind      string    `json:"kind"`
			Message   string    `json:"message"`
			CreatedAt time.Time `json:"created_at"`
		}
		out := []item{}
		for rows.Next() {
			var it item
			if err := rows.Scan(&it.BookingID, &it.Kind, &it.Message, &it.CreatedAt); err == nil {
				out = append(out, it)
			}
		}
		platform.WriteJSON(w, 200, out)
	})
	mux.HandleFunc("GET /stats/events/{id}", func(w http.ResponseWriter, r *http.Request) {
		id, _ := strconv.ParseInt(r.PathValue("id"), 10, 64)
		var confirmed, sold, cancelled int64
		err := s.Pool.QueryRow(r.Context(),
			`SELECT confirmed_count, seats_sold, cancelled_count FROM event_sales WHERE event_id = $1`, id).
			Scan(&confirmed, &sold, &cancelled)
		if err == pgx.ErrNoRows {
			platform.WriteJSON(w, 200, map[string]any{"event_id": id, "confirmed": 0, "seats_sold": 0, "cancelled": 0})
			return
		}
		if err != nil {
			platform.WriteError(w, 500, err.Error())
			return
		}
		platform.WriteJSON(w, 200, map[string]any{"event_id": id, "confirmed": confirmed, "seats_sold": sold, "cancelled": cancelled})
	})
	return platform.Middleware(s.Log, mux)
}
