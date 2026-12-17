// Package leader — выбор лидера среди нескольких инстансов сервиса
// через advisory lock PostgreSQL.
//
// Фоновые задачи (outbox relay, истечение броней) должны выполняться
// одним инстансом. Лидер — тот, кто держит pg_try_advisory_lock(id).
// Лок привязан к сессии: если инстанс упал или потерял соединение,
// PostgreSQL снимает лок, и его забирает другой инстанс (failover).
//
// Важно: это не консенсус (как Raft), а «аренда» у одного арбитра — БД.
// Возможен короткий период двух лидеров (старый ещё не заметил потерю
// соединения). Поэтому сами задачи защищены на уровне данных:
// FOR UPDATE SKIP LOCKED и условные UPDATE ... WHERE status='PENDING'
// работают как fencing — двойного эффекта не будет.
package leader

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
)

type Elector struct {
	DSN    string
	LockID int64
	Log    *slog.Logger

	isLeader atomic.Bool
}

func (e *Elector) IsLeader() bool { return e.isLeader.Load() }

// Run пытается стать лидером; пока лидерство удерживается, выполняет work(leaderCtx).
// При потере лидерства leaderCtx отменяется.
func (e *Elector) Run(ctx context.Context, work func(ctx context.Context)) {
	for ctx.Err() == nil {
		e.campaign(ctx, work)
		select {
		case <-ctx.Done():
		case <-time.After(2 * time.Second):
		}
	}
}

func (e *Elector) campaign(ctx context.Context, work func(ctx context.Context)) {
	// Отдельное соединение (не из пула): лок живёт, пока живёт эта сессия.
	conn, err := pgx.Connect(ctx, e.DSN)
	if err != nil {
		e.Log.Warn("leader: connect failed", "err", err)
		return
	}
	defer conn.Close(context.Background())

	var acquired bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, e.LockID).Scan(&acquired); err != nil || !acquired {
		return // лидер уже есть — ждём и пробуем снова
	}

	e.isLeader.Store(true)
	e.Log.Info("leader: elected, starting background jobs", "lock_id", e.LockID)
	leaderCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); work(leaderCtx) }()

	// Heartbeat: проверяем, что сессия с локом жива.
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			cancel()
			<-done
			e.isLeader.Store(false)
			_, _ = conn.Exec(context.Background(), `SELECT pg_advisory_unlock($1)`, e.LockID)
			return
		case <-ticker.C:
			pingCtx, pc := context.WithTimeout(ctx, time.Second)
			err := conn.Ping(pingCtx)
			pc()
			if err != nil {
				e.Log.Error("leader: lost DB session, stepping down", "err", err)
				cancel()
				<-done
				e.isLeader.Store(false)
				return
			}
		}
	}
}
