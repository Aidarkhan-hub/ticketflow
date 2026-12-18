package booking

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"ticketflow/internal/platform"
)

// Интеграционные тесты: нужна запущенная БД из docker compose.
// Если DB_PRIMARY_DSN не задан, тесты пропускаются.
//
//	DB_PRIMARY_DSN=postgres://app:app@localhost:5432/booking_db go test ./internal/booking -v
func newTestService(t *testing.T) *Service {
	t.Helper()
	dsn := os.Getenv("DB_PRIMARY_DSN")
	if dsn == "" {
		t.Skip("DB_PRIMARY_DSN not set, skipping integration test")
	}
	ctx := context.Background()
	log := platform.NewLogger("test")
	pool, err := platform.ConnectPG(ctx, dsn, log)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(pool.Close)
	return &Service{Primary: pool, Log: log, HoldTTL: time.Minute}
}

// Главный инвариант системы: одно место нельзя продать дважды.
// 50 пользователей одновременно бронируют ОДНО место → ровно один успех.
func TestNoDoubleBooking(t *testing.T) {
	svc := newTestService(t)
	ctx := context.Background()

	eventID, err := svc.CreateEvent(ctx, CreateEventRequest{
		Title: "test-" + platform.NewUUID(), Rows: 1, SeatsPerRow: 1, PriceCents: 100,
	})
	if err != nil {
		t.Fatalf("create event: %v", err)
	}

	const n = 50
	var (
		wg        sync.WaitGroup
		mu        sync.Mutex
		ok        int
		conflicts int
		other     []error
	)
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			_, _, err := svc.CreateBooking(ctx, CreateBookingRequest{
				EventID: eventID, UserID: fmt.Sprintf("user-%d", i), Seats: []string{"A-1"},
			}, "")
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				ok++
			case errors.Is(err, ErrSeatsUnavailable):
				conflicts++
			default:
				other = append(other, err)
			}
		}(i)
	}
	close(start)
	wg.Wait()

	if len(other) > 0 {
		t.Fatalf("unexpected errors: %v", other[0])
	}
	if ok != 1 || conflicts != n-1 {
		t.Fatalf("want 1 success and %d conflicts, got ok=%d conflicts=%d", n-1, ok, conflicts)
	}

	// Инвариант в самой БД: место удерживается ровно одной бронью.
	var held int
	if err := svc.Primary.QueryRow(ctx,
		`SELECT count(*) FROM seats WHERE event_id = $1 AND status = 'HELD' AND booking_id IS NOT NULL`,
		eventID).Scan(&held); err != nil {
		t.Fatal(err)
	}
	if held != 1 {
		t.Fatalf("want 1 HELD seat in db, got %d", held)
	}
}

// Повтор запроса с тем же Idempotency-Key не создаёт вторую бронь.
func TestIdempotencyKey(t *testing.T) {
	svc := newTestService(t)
	ctx := context.Background()

	eventID, err := svc.CreateEvent(ctx, CreateEventRequest{
		Title: "test-" + platform.NewUUID(), Rows: 1, SeatsPerRow: 2, PriceCents: 100,
	})
	if err != nil {
		t.Fatalf("create event: %v", err)
	}
	req := CreateBookingRequest{EventID: eventID, UserID: "alice", Seats: []string{"A-1"}}
	key := "test-key-" + platform.NewUUID()

	first, replayed1, err := svc.CreateBooking(ctx, req, key)
	if err != nil || replayed1 {
		t.Fatalf("first call: err=%v replayed=%v", err, replayed1)
	}
	req2 := CreateBookingRequest{EventID: eventID, UserID: "alice", Seats: []string{"A-1"}}
	second, replayed2, err := svc.CreateBooking(ctx, req2, key)
	if err != nil || !replayed2 {
		t.Fatalf("second call: err=%v replayed=%v", err, replayed2)
	}
	if first.ID != second.ID {
		t.Fatalf("want same booking id, got %s and %s", first.ID, second.ID)
	}
}
