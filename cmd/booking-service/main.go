// booking-service: HTTP API бронирования + consumer платёжных событий
// + (на лидере) outbox relay и истечение броней.
package main

import (
	"context"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"ticketflow/internal/booking"
	"ticketflow/internal/events"
	"ticketflow/internal/kafkax"
	"ticketflow/internal/leader"
	"ticketflow/internal/outbox"
	"ticketflow/internal/platform"
)

func main() {
	log := platform.NewLogger("booking-service")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	primaryDSN := platform.Env("DB_PRIMARY_DSN", "postgres://app:app@localhost:5432/booking_db")
	primary, err := platform.ConnectPG(ctx, primaryDSN, log)
	if err != nil {
		log.Error("primary db", "err", err)
		os.Exit(1)
	}
	defer primary.Close()

	replica, err := platform.ConnectPG(ctx, platform.Env("DB_REPLICA_DSN", primaryDSN), log)
	if err != nil {
		log.Error("replica db", "err", err)
		os.Exit(1)
	}
	defer replica.Close()

	brokers := platform.Brokers()
	writer := kafkax.NewWriter(brokers)
	defer writer.Close()

	svc := &booking.Service{
		Primary: primary,
		Replica: replica,
		Log:     log,
		HoldTTL: platform.EnvDuration("HOLD_TTL", 2*time.Minute),
	}

	elector := &leader.Elector{DSN: primaryDSN, LockID: 1001, Log: log}
	relay := &outbox.Relay{Pool: primary, Writer: writer, Log: log}

	var wg sync.WaitGroup
	run := func(f func()) { wg.Add(1); go func() { defer wg.Done(); f() }() }

	// Фоновые задачи — только на лидере.
	run(func() {
		elector.Run(ctx, func(leaderCtx context.Context) {
			var inner sync.WaitGroup
			inner.Add(2)
			go func() { defer inner.Done(); relay.Run(leaderCtx) }()
			go func() { defer inner.Done(); svc.RunExpirer(leaderCtx) }()
			inner.Wait()
		})
	})

	// Consumer group: оба инстанса в группе "booking-service" делят партиции топика.
	run(func() {
		kafkax.Consume(ctx, log, brokers, "booking-service", events.TopicPayment, svc.HandlePaymentEvent)
	})

	api := &booking.API{Svc: svc, IsLeader: elector.IsLeader}
	if err := platform.Serve(ctx, platform.Env("HTTP_ADDR", ":8080"), api.Routes(), log); err != nil {
		log.Error("http", "err", err)
		stop()
	}
	wg.Wait()
	log.Info("shutdown complete")
}
