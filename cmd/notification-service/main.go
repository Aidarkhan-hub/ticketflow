// notification-service: слушает booking.events, шлёт уведомления и
// строит read-модель продаж (CQRS).
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"ticketflow/internal/events"
	"ticketflow/internal/kafkax"
	"ticketflow/internal/notification"
	"ticketflow/internal/platform"
)

func main() {
	log := platform.NewLogger("notification-service")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := platform.ConnectPG(ctx, platform.Env("DB_PRIMARY_DSN", "postgres://app:app@localhost:5432/notification_db"), log)
	if err != nil {
		log.Error("db", "err", err)
		os.Exit(1)
	}
	defer pool.Close()

	svc := &notification.Service{Pool: pool, Log: log}
	done := make(chan struct{})
	go func() {
		defer close(done)
		// Отдельная consumer group → получает ВСЕ события топика независимо
		// от payment-service (pub/sub поверх лога).
		kafkax.Consume(ctx, log, platform.Brokers(), "notification-service", events.TopicBooking, svc.HandleBookingEvent)
	}()

	if err := platform.Serve(ctx, platform.Env("HTTP_ADDR", ":8083"), svc.Routes(), log); err != nil {
		log.Error("http", "err", err)
		stop()
	}
	<-done
}
