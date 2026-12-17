#!/usr/bin/env bash
# Сценарий демонстрации на защите. Запускать после `docker compose up -d --build`.
# Каждый шаг ждёт Enter, чтобы можно было комментировать.
set -uo pipefail
API=${API:-http://localhost:8080}
PAY=${PAY:-http://localhost:8082}
NOTIF=${NOTIF:-http://localhost:8083}
pause() { echo; read -rp "⏎ $1 "; echo; }
j() { if command -v jq >/dev/null; then jq "$@"; else cat; fi; }

pause "1. Афиша (чтение с РЕПЛИКИ, смотрите заголовок X-Read-From)"
curl -si "$API/events" | grep -iE "x-read-from|x-instance"
curl -s "$API/events" | j .

pause "2. Бронируем места A-1, A-2 на концерт #1"
KEY="demo-$(date +%s)"
RESP=$(curl -s -X POST "$API/bookings" -H 'Content-Type: application/json' -H "Idempotency-Key: $KEY" \
  -d '{"event_id":1,"user_id":"alice","seats":["A-1","A-2"],"channel":"web"}')
echo "$RESP" | j .
BID=$(echo "$RESP" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')

pause "3. Повтор того же запроса с тем же Idempotency-Key → та же бронь, не дубль"
curl -si -X POST "$API/bookings" -H 'Content-Type: application/json' -H "Idempotency-Key: $KEY" \
  -d '{"event_id":1,"user_id":"alice","seats":["A-1","A-2"]}' | grep -iE "HTTP/|idempotent-replayed"

pause "4. Кто-то другой пытается взять A-2 → 409 Conflict"
curl -s -X POST "$API/bookings" -H 'Content-Type: application/json' \
  -d '{"event_id":1,"user_id":"bob","seats":["A-2","A-3"]}' | j .

pause "5. Через ~1 c сага завершилась: статус брони (с PRIMARY — read-your-writes)"
sleep 1
curl -s "$API/bookings/$BID" | j .
curl -s "$PAY/payments/$BID" | j .

pause "6. Неуспешная оплата (user_id содержит 'nofunds') → компенсация, места освобождаются"
R2=$(curl -s -X POST "$API/bookings" -H 'Content-Type: application/json' \
  -d '{"event_id":1,"user_id":"nofunds-carl","seats":["J-20"]}')
B2=$(echo "$R2" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
sleep 2
curl -s "$API/bookings/$B2" | j .

pause "7. Уведомления и read-модель продаж (notification-service, CQRS)"
curl -s "$NOTIF/notifications?user_id=alice" | j .
curl -s "$NOTIF/stats/events/1" | j .

pause "8. Репликация PostgreSQL: состояние и лаг"
curl -s "$API/admin/replication" | j .

pause "9. Кто лидер (outbox relay + expirer)?"
for i in 1 2 3 4; do curl -s "$API/admin/leader"; echo; done

pause "10. Кодирование: JSON vs Avro, эволюция схем"
curl -s "$API/admin/encoding-demo" | j 'del(.avro_v2_hex)'

echo "Готово. Дальше: гонка за место — go run ./cmd/loadtest -mode race -seat B-7 -n 300"
