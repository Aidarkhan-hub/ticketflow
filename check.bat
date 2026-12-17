@echo off
rem Проверяет работу: статус контейнеров, API, сага, гонка за место. Лог: logs\check.log
cd /d "%~dp0"
echo Running checks... (log: logs\check.log)
> logs\check.log (
  echo ===== containers
  docker compose ps -a
  echo ===== GET /events
  curl -s -i http://localhost:8080/events
  echo.
  echo ===== POST /bookings alice A-1,A-2
  curl -s -i -X POST http://localhost:8080/bookings -H "Content-Type: application/json" -H "Idempotency-Key: check-%RANDOM%%RANDOM%" -d "{\"event_id\":1,\"user_id\":\"alice\",\"seats\":[\"A-1\",\"A-2\"],\"channel\":\"web\"}"
  echo.
  echo ===== POST /bookings nofunds J-20
  curl -s -X POST http://localhost:8080/bookings -H "Content-Type: application/json" -d "{\"event_id\":1,\"user_id\":\"nofunds-carl\",\"seats\":[\"J-20\"]}"
  echo.
  timeout /t 4 /nobreak >nul
  echo ===== alice bookings after saga
  curl -s http://localhost:8080/users/alice/bookings
  echo.
  echo ===== carl bookings after saga
  curl -s http://localhost:8080/users/nofunds-carl/bookings
  echo.
  echo ===== payments stats
  curl -s http://localhost:8082/payments/stats
  echo.
  echo ===== notifications alice
  curl -s "http://localhost:8083/notifications?user_id=alice"
  echo.
  echo ===== stats event 1
  curl -s http://localhost:8083/stats/events/1
  echo.
  echo ===== replication
  curl -s http://localhost:8080/admin/replication
  echo.
  echo ===== leader x4
  curl -s http://localhost:8080/admin/leader
  curl -s http://localhost:8080/admin/leader
  curl -s http://localhost:8080/admin/leader
  curl -s http://localhost:8080/admin/leader
  echo ===== encoding demo
  curl -s http://localhost:8080/admin/encoding-demo
  echo.
  echo ===== race: 300 users, one seat B-7
  docker compose run --rm --no-deps booking-1 loadtest -url http://gateway -mode race -event 1 -seat B-7 -n 300 -c 300
  echo ===== throughput: 500 bookings, event 2
  docker compose run --rm --no-deps booking-1 loadtest -url http://gateway -mode throughput -event 2 -n 500 -c 50
  echo ===== outbox backlog
  docker compose exec -T postgres-primary psql -U app -d booking_db -c "SELECT count(*) FILTER (WHERE published_at IS NULL) AS unpublished, count(*) AS total FROM outbox"
  echo ===== service logs tail
  docker compose logs --tail 40 booking-1 booking-2 payment notification
) 2>&1
echo Done. You can close this window.
timeout /t 5 >nul
