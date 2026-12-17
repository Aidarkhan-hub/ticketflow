// Package booking — ядро системы: каталог концертов, места, брони.
package booking

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"ticketflow/internal/events"
	"ticketflow/internal/outbox"
	"ticketflow/internal/platform"
)

var (
	ErrValidation       = errors.New("validation error")
	ErrNotFound         = errors.New("not found")
	ErrSeatsUnavailable = errors.New("seats unavailable")
)

const maxSeatsPerBooking = 6

type Service struct {
	Primary *pgxpool.Pool // все записи + чтения, где нужна свежесть
	Replica *pgxpool.Pool // чтения, где допустима небольшая задержка (eventual consistency)
	Log     *slog.Logger
	HoldTTL time.Duration
}

type Booking struct {
	ID           string    `json:"id"`
	EventID      int64     `json:"event_id"`
	UserID       string    `json:"user_id"`
	Status       string    `json:"status"`
	Seats        []string  `json:"seats"`
	AmountCents  int32     `json:"amount_cents"`
	CancelReason *string   `json:"cancel_reason,omitempty"`
	ExpiresAt    time.Time `json:"expires_at"`
	CreatedAt    time.Time `json:"created_at"`
	UpdatedAt    time.Time `json:"updated_at"`
}

type CreateBookingRequest struct {
	EventID int64    `json:"event_id"`
	UserID  string   `json:"user_id"`
	Seats   []string `json:"seats"`
	Channel string   `json:"channel,omitempty"`
}

// ======================================================================
// Создание брони — главная транзакция системы.
//
// Инвариант: одно место не может принадлежать двум активным броням.
// Уровень изоляции READ COMMITTED + явные блокировки строк:
//  1. SELECT ... FOR UPDATE блокирует нужные места. Конкурирующая
//     транзакция на тех же местах будет ЖДАТЬ, а после нашего COMMIT
//     перечитает строки и увидит статус HELD → получит 409.
//  2. Места блокируются в ОДНОМ порядке (ORDER BY seat_no) — это
//     исключает взаимные блокировки (deadlock) между бронями
//     с пересекающимися наборами мест.
//  3. Бронь, перевод мест в HELD и событие в outbox — одна транзакция:
//     либо всё, либо ничего (atomicity).
//
// ======================================================================
func (s *Service) CreateBooking(ctx context.Context, req CreateBookingRequest, idemKey string) (Booking, bool, error) {
	if err := validate(&req); err != nil {
		return Booking{}, false, err
	}

	var result Booking
	replayed := false

	err := platform.WithTx(ctx, s.Primary, pgx.ReadCommitted, func(tx pgx.Tx) error {
		replayed = false
		bookingID := platform.NewUUID()

		// --- идемпотентность: повтор запроса вернёт уже созданную бронь
		if idemKey != "" {
			tag, err := tx.Exec(ctx,
				`INSERT INTO idempotency_keys (key, booking_id, event_id) VALUES ($1, $2::uuid, $3)
				 ON CONFLICT (key) DO NOTHING`, idemKey, bookingID, req.EventID)
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 0 {
				var existingID string
				var existingEvent int64
				if err := tx.QueryRow(ctx,
					`SELECT booking_id::text, event_id FROM idempotency_keys WHERE key = $1`, idemKey,
				).Scan(&existingID, &existingEvent); err != nil {
					return err
				}
				b, err := getBooking(ctx, tx, existingEvent, existingID)
				if err != nil {
					return err
				}
				result, replayed = b, true
				return nil
			}
		}

		var price int32
		err := tx.QueryRow(ctx, `SELECT price_cents FROM events WHERE id = $1`, req.EventID).Scan(&price)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("%w: event %d", ErrNotFound, req.EventID)
		}
		if err != nil {
			return err
		}

		// --- пессимистичная блокировка мест в детерминированном порядке
		rows, err := tx.Query(ctx,
			`SELECT seat_no, status FROM seats
			  WHERE event_id = $1 AND seat_no = ANY($2)
			  ORDER BY seat_no
			  FOR UPDATE`, req.EventID, req.Seats)
		if err != nil {
			return err
		}
		found := 0
		var taken []string
		for rows.Next() {
			var seat, status string
			if err := rows.Scan(&seat, &status); err != nil {
				rows.Close()
				return err
			}
			found++
			if status != "AVAILABLE" {
				taken = append(taken, seat)
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		if found != len(req.Seats) {
			return fmt.Errorf("%w: some seats do not exist", ErrValidation)
		}
		if len(taken) > 0 {
			return fmt.Errorf("%w: %s", ErrSeatsUnavailable, strings.Join(taken, ", "))
		}

		if _, err := tx.Exec(ctx,
			`UPDATE seats SET status = 'HELD', booking_id = $3::uuid, version = version + 1, updated_at = now()
			  WHERE event_id = $1 AND seat_no = ANY($2)`, req.EventID, req.Seats, bookingID); err != nil {
			return err
		}

		amount := price * int32(len(req.Seats))
		b := Booking{ID: bookingID, EventID: req.EventID, UserID: req.UserID, Status: "PENDING", Seats: req.Seats, AmountCents: amount}
		if err := tx.QueryRow(ctx,
			`INSERT INTO bookings (id, event_id, user_id, status, seat_nos, amount_cents, expires_at)
			 VALUES ($1::uuid, $2, $3, 'PENDING', $4, $5, now() + make_interval(secs => $6))
			 RETURNING expires_at, created_at, updated_at`,
			bookingID, req.EventID, req.UserID, req.Seats, amount, s.HoldTTL.Seconds(),
		).Scan(&b.ExpiresAt, &b.CreatedAt, &b.UpdatedAt); err != nil {
			return err
		}

		// --- событие в outbox (та же транзакция)
		ev := events.BookingCreated{
			MessageID:   platform.NewUUID(),
			OccurredAt:  time.Now().UnixMilli(),
			BookingID:   bookingID,
			EventID:     req.EventID,
			UserID:      req.UserID,
			SeatNos:     req.Seats,
			AmountCents: amount,
			Currency:    "KZT",
		}
		if req.Channel != "" {
			ch := req.Channel
			ev.Channel = &ch
		}
		if err := emit(ctx, tx, events.TypeBookingCreated, ev.MessageID, bookingID, ev); err != nil {
			return err
		}
		result = b
		return nil
	})
	return result, replayed, err
}

func validate(req *CreateBookingRequest) error {
	if req.EventID <= 0 || strings.TrimSpace(req.UserID) == "" {
		return fmt.Errorf("%w: event_id and user_id are required", ErrValidation)
	}
	if len(req.Seats) == 0 || len(req.Seats) > maxSeatsPerBooking {
		return fmt.Errorf("%w: 1..%d seats per booking", ErrValidation, maxSeatsPerBooking)
	}
	seen := map[string]bool{}
	for i, seat := range req.Seats {
		seat = strings.ToUpper(strings.TrimSpace(seat))
		if seen[seat] {
			return fmt.Errorf("%w: duplicate seat %s", ErrValidation, seat)
		}
		seen[seat] = true
		req.Seats[i] = seat
	}
	sort.Strings(req.Seats)
	return nil
}

// emit кодирует событие в Avro и кладёт в outbox. Ключ сообщения = booking_id:
// все события одной брони попадут в одну партицию Kafka → порядок сохранится.
func emit(ctx context.Context, tx pgx.Tx, eventType, messageID, bookingID string, v any) error {
	payload, err := events.Encode(eventType, v)
	if err != nil {
		return err
	}
	return outbox.Insert(ctx, tx, outbox.Message{
		Topic: events.TopicBooking, Key: bookingID, EventType: eventType,
		MessageID: messageID, Payload: payload,
	})
}

// ======================================================================
// Чтения
// ======================================================================

const bookingCols = `id::text, event_id, user_id, status, seat_nos, amount_cents, cancel_reason, expires_at, created_at, updated_at`

type rowScanner interface {
	Scan(dest ...any) error
}

func scanBooking(r rowScanner) (Booking, error) {
	var b Booking
	err := r.Scan(&b.ID, &b.EventID, &b.UserID, &b.Status, &b.Seats, &b.AmountCents,
		&b.CancelReason, &b.ExpiresAt, &b.CreatedAt, &b.UpdatedAt)
	return b, err
}

func getBooking(ctx context.Context, q pgx.Tx, eventID int64, id string) (Booking, error) {
	b, err := scanBooking(q.QueryRow(ctx,
		`SELECT `+bookingCols+` FROM bookings WHERE event_id = $1 AND id = $2::uuid`, eventID, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return b, ErrNotFound
	}
	return b, err
}

// GetBooking читает с PRIMARY: пользователь только что создал бронь и
// должен сразу её увидеть (read-your-writes). С реплики можно было бы
// получить 404 из-за лага репликации.
func (s *Service) GetBooking(ctx context.Context, id string) (Booking, error) {
	b, err := scanBooking(s.Primary.QueryRow(ctx,
		`SELECT `+bookingCols+` FROM bookings WHERE id = $1::uuid`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return b, ErrNotFound
	}
	return b, err
}

func (s *Service) ListUserBookings(ctx context.Context, userID string) ([]Booking, error) {
	rows, err := s.Primary.Query(ctx,
		`SELECT `+bookingCols+` FROM bookings WHERE user_id = $1 ORDER BY created_at DESC LIMIT 50`, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Booking{}
	for rows.Next() {
		b, err := scanBooking(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

type EventSummary struct {
	ID         int64     `json:"id"`
	Title      string    `json:"title"`
	Venue      string    `json:"venue"`
	City       string    `json:"city"`
	StartsAt   time.Time `json:"starts_at"`
	PriceCents int32     `json:"price_cents"`
	Available  int64     `json:"available_seats"`
	TotalSeats int64     `json:"total_seats"`
}

// readPool выбирает реплику для чтения; strong=true — читать с primary.
// Если реплика недоступна — деградируем на primary (availability > freshness).
func (s *Service) readPool(ctx context.Context, strong bool) (*pgxpool.Pool, string) {
	if strong || s.Replica == nil {
		return s.Primary, "primary"
	}
	pingCtx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	if err := s.Replica.Ping(pingCtx); err != nil {
		s.Log.Warn("replica unavailable, falling back to primary", "err", err)
		return s.Primary, "primary(fallback)"
	}
	return s.Replica, "replica"
}

func (s *Service) ListEvents(ctx context.Context, strong bool) ([]EventSummary, string, error) {
	pool, src := s.readPool(ctx, strong)
	rows, err := pool.Query(ctx, `
		SELECT e.id, e.title, v.name, v.city, e.starts_at, e.price_cents,
		       count(s.seat_no) FILTER (WHERE s.status = 'AVAILABLE'),
		       count(s.seat_no)
		  FROM events e
		  JOIN venues v ON v.id = e.venue_id
		  LEFT JOIN seats s ON s.event_id = e.id
		 GROUP BY e.id, v.id
		 ORDER BY e.starts_at`)
	if err != nil {
		return nil, src, err
	}
	defer rows.Close()
	out := []EventSummary{}
	for rows.Next() {
		var e EventSummary
		if err := rows.Scan(&e.ID, &e.Title, &e.Venue, &e.City, &e.StartsAt, &e.PriceCents, &e.Available, &e.TotalSeats); err != nil {
			return nil, src, err
		}
		out = append(out, e)
	}
	return out, src, rows.Err()
}

type Seat struct {
	SeatNo string `json:"seat_no"`
	Status string `json:"status"`
}

// SeatMap: WHERE event_id = $1 → partition pruning, читается одна партиция.
func (s *Service) SeatMap(ctx context.Context, eventID int64, strong bool) ([]Seat, string, error) {
	pool, src := s.readPool(ctx, strong)
	rows, err := pool.Query(ctx, `
		SELECT seat_no, status FROM seats
		 WHERE event_id = $1
		 ORDER BY split_part(seat_no, '-', 1), split_part(seat_no, '-', 2)::int`, eventID)
	if err != nil {
		return nil, src, err
	}
	defer rows.Close()
	out := []Seat{}
	for rows.Next() {
		var st Seat
		if err := rows.Scan(&st.SeatNo, &st.Status); err != nil {
			return nil, src, err
		}
		out = append(out, st)
	}
	if len(out) == 0 {
		return nil, src, ErrNotFound
	}
	return out, src, rows.Err()
}

type CreateEventRequest struct {
	VenueID     int64     `json:"venue_id"`
	Title       string    `json:"title"`
	StartsAt    time.Time `json:"starts_at"`
	PriceCents  int32     `json:"price_cents"`
	Rows        int       `json:"rows"`
	SeatsPerRow int       `json:"seats_per_row"`
}

// CreateEvent создаёт концерт и все его места одной транзакцией.
func (s *Service) CreateEvent(ctx context.Context, req CreateEventRequest) (int64, error) {
	if req.Title == "" || req.Rows < 1 || req.Rows > 26 || req.SeatsPerRow < 1 || req.SeatsPerRow > 100 || req.PriceCents < 0 {
		return 0, fmt.Errorf("%w: title, rows 1..26, seats_per_row 1..100 required", ErrValidation)
	}
	if req.VenueID == 0 {
		req.VenueID = 1
	}
	if req.StartsAt.IsZero() {
		req.StartsAt = time.Now().Add(30 * 24 * time.Hour)
	}
	var id int64
	err := platform.WithTx(ctx, s.Primary, pgx.ReadCommitted, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx,
			`INSERT INTO events (venue_id, title, starts_at, price_cents) VALUES ($1, $2, $3, $4) RETURNING id`,
			req.VenueID, req.Title, req.StartsAt, req.PriceCents).Scan(&id); err != nil {
			return err
		}
		_, err := tx.Exec(ctx,
			`INSERT INTO seats (event_id, seat_no)
			 SELECT $1, chr(64 + r) || '-' || n
			   FROM generate_series(1, $2::int) r, generate_series(1, $3::int) n`,
			id, req.Rows, req.SeatsPerRow)
		return err
	})
	return id, err
}
