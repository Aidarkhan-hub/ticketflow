package booking

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/segmentio/kafka-go"

	"ticketflow/internal/events"
	"ticketflow/internal/kafkax"
	"ticketflow/internal/platform"
)

// ======================================================================
// Сага бронирования (хореография, без центрального оркестратора):
//
//   booking:  BookingCreated   ──▶ booking.events
//   payment:  слушает BookingCreated → списывает деньги →
//             PaymentSucceeded | PaymentFailed  ──▶ payment.events
//   booking:  слушает payment.events →
//             CONFIRMED (места SOLD)  | CANCELLED (места освобождаются —
//             это компенсирующее действие саги)
//
// Распределённой транзакции (2PC) нет: каждый шаг — локальная ACID-
// транзакция + событие через outbox. Итоговая согласованность — eventual.
// ======================================================================

const consumerName = "booking-service"

// HandlePaymentEvent — обработчик сообщений из payment.events.
func (s *Service) HandlePaymentEvent(ctx context.Context, m kafka.Message) error {
	_, _, v, err := events.Decode(m.Value)
	if err != nil {
		s.Log.Error("cannot decode message", "err", err)
		return kafkax.ErrSkip
	}
	msgID := kafkax.Header(m, "message-id")
	if msgID == "" {
		return kafkax.ErrSkip
	}

	return platform.WithTx(ctx, s.Primary, pgx.ReadCommitted, func(tx pgx.Tx) error {
		first, err := platform.MarkProcessed(ctx, tx, consumerName, msgID)
		if err != nil || !first {
			return err // дубликат → уже обработано, ничего не делаем
		}
		switch e := v.(type) {
		case *events.PaymentSucceeded:
			return s.confirm(ctx, tx, e)
		case *events.PaymentFailed:
			_, err := s.cancel(ctx, tx, e.EventID, e.BookingID, "CANCELLED", "PAYMENT_FAILED: "+e.Reason, false)
			return err
		}
		return nil
	})
}

// confirm: PENDING → CONFIRMED, места HELD → SOLD.
// UPDATE ... WHERE status = 'PENDING' — «compare-and-set» на уровне строки:
// если бронь уже истекла (гонка с expirer'ом), обновится 0 строк.
func (s *Service) confirm(ctx context.Context, tx pgx.Tx, e *events.PaymentSucceeded) error {
	var userID string
	var seats []string
	err := tx.QueryRow(ctx,
		`UPDATE bookings SET status = 'CONFIRMED', updated_at = now()
		  WHERE event_id = $1 AND id = $2::uuid AND status = 'PENDING'
		  RETURNING user_id, seat_nos`, e.EventID, e.BookingID).Scan(&userID, &seats)

	if errors.Is(err, pgx.ErrNoRows) {
		// Оплата пришла, когда бронь уже истекла/отменена → места могли
		// уйти другому. Компенсация: просим платёжный сервис вернуть деньги.
		b, gerr := getBooking(ctx, tx, e.EventID, e.BookingID)
		if gerr != nil {
			return gerr
		}
		s.Log.Warn("payment arrived for non-pending booking → refund", "booking_id", e.BookingID, "status", b.Status)
		ev := events.BookingCancelled{
			MessageID: platform.NewUUID(), OccurredAt: time.Now().UnixMilli(),
			BookingID: b.ID, EventID: b.EventID, UserID: b.UserID, SeatNos: b.Seats,
			Reason: "PAID_AFTER_" + b.Status, Refund: true,
		}
		return emit(ctx, tx, events.TypeBookingCancelled, ev.MessageID, b.ID, ev)
	}
	if err != nil {
		return err
	}

	if _, err := tx.Exec(ctx,
		`UPDATE seats SET status = 'SOLD', version = version + 1, updated_at = now()
		  WHERE event_id = $1 AND booking_id = $2::uuid AND status = 'HELD'`, e.EventID, e.BookingID); err != nil {
		return err
	}
	ev := events.BookingConfirmed{
		MessageID: platform.NewUUID(), OccurredAt: time.Now().UnixMilli(),
		BookingID: e.BookingID, EventID: e.EventID, UserID: userID, SeatNos: seats,
	}
	s.Log.Info("booking confirmed", "booking_id", e.BookingID)
	return emit(ctx, tx, events.TypeBookingConfirmed, ev.MessageID, e.BookingID, ev)
}

// cancel: PENDING → CANCELLED/EXPIRED, места освобождаются (компенсация).
func (s *Service) cancel(ctx context.Context, tx pgx.Tx, eventID int64, bookingID, newStatus, reason string, refund bool) (bool, error) {
	var userID string
	var seats []string
	err := tx.QueryRow(ctx,
		`UPDATE bookings SET status = $3, cancel_reason = $4, updated_at = now()
		  WHERE event_id = $1 AND id = $2::uuid AND status = 'PENDING'
		  RETURNING user_id, seat_nos`, eventID, bookingID, newStatus, reason).Scan(&userID, &seats)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil // уже не PENDING — повторная обработка безопасна
	}
	if err != nil {
		return false, err
	}
	if _, err := tx.Exec(ctx,
		`UPDATE seats SET status = 'AVAILABLE', booking_id = NULL, version = version + 1, updated_at = now()
		  WHERE event_id = $1 AND booking_id = $2::uuid`, eventID, bookingID); err != nil {
		return false, err
	}
	ev := events.BookingCancelled{
		MessageID: platform.NewUUID(), OccurredAt: time.Now().UnixMilli(),
		BookingID: bookingID, EventID: eventID, UserID: userID, SeatNos: seats,
		Reason: reason, Refund: refund,
	}
	s.Log.Info("booking cancelled", "booking_id", bookingID, "status", newStatus, "reason", reason)
	return true, emit(ctx, tx, events.TypeBookingCancelled, ev.MessageID, bookingID, ev)
}

// RunExpirer — фоновая задача лидера: снимает удержание с мест,
// если оплата не пришла за HOLD_TTL (например, payment-service лежит).
func (s *Service) RunExpirer(ctx context.Context) {
	s.Log.Info("expirer started", "hold_ttl", s.HoldTTL.String())
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if err := s.expireBatch(ctx); err != nil && ctx.Err() == nil {
			s.Log.Warn("expire batch failed", "err", err)
		}
	}
}

func (s *Service) expireBatch(ctx context.Context) error {
	return platform.WithTx(ctx, s.Primary, pgx.ReadCommitted, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx,
			`SELECT event_id, id::text FROM bookings
			  WHERE status = 'PENDING' AND expires_at < now()
			  ORDER BY expires_at
			  LIMIT 100
			  FOR UPDATE SKIP LOCKED`)
		if err != nil {
			return err
		}
		type ref struct {
			eventID int64
			id      string
		}
		var refs []ref
		for rows.Next() {
			var r ref
			if err := rows.Scan(&r.eventID, &r.id); err != nil {
				rows.Close()
				return err
			}
			refs = append(refs, r)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		for _, r := range refs {
			if _, err := s.cancel(ctx, tx, r.eventID, r.id, "EXPIRED", "HOLD_EXPIRED", false); err != nil {
				return err
			}
		}
		return nil
	})
}
