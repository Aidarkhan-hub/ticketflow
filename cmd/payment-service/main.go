// payment-service: слушает booking.events, «списывает» деньги,
// публикует payment.events через собственный outbox.
package main

import (
	"context"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"ticketflow/internal/events"
	"ticketflow/internal/kafkax"
	"ticketflow/internal/leader"
	"ticketflow/internal/outbox"
	"ticketflow/internal/payment"
	"ticketflow/internal/platform"
)

func main() {
	log := platform.NewLogger("payment-service")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dsn := platform.Env("DB_PRIMARY_DSN", "postgres://app:app@localhost:5432/payment_db")
	pool, err := platform.ConnectPG(ctx, dsn, log)
	if err != nil {
		log.Error("db", "err", err)
		os.Exit(1)
	}
	defer pool.Close()

	brokers := platform.Brokers()
	writer := kafkax.NewWriter(brokers)
	defer writer.Close()

	svc := &payment.Service{Pool: pool, Log: log, FailureRate: platform.EnvFloat("PAYMENT_FAILURE_RATE", 0.1)}
	elector := &leader.Elector{DSN: dsn, LockID: 2001, Log: log}
	relay := &outbox.Relay{Pool: pool, Writer: writer, Log: log}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); elector.Run(ctx, relay.Run) }()
	go func() {
		defer wg.Done()
		kafkax.Consume(ctx, log, brokers, "payment-service", events.TopicBooking, svc.HandleBookingEvent)
	}()

	if err := platform.Serve(ctx, platform.Env("HTTP_ADDR", ":8082"), svc.Routes(), log); err != nil {
		log.Error("http", "err", err)
		stop()
	}
	wg.Wait()
}
