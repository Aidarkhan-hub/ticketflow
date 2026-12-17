#!/usr/bin/env bash
# Сценарии отказов для защиты (Distributed Systems Fundamentals).
# Использование: ./scripts/failures.sh <сценарий>
set -uo pipefail
API=${API:-http://localhost:8080}

book() {
  curl -s -X POST "$API/bookings" -H 'Content-Type: application/json' \
    -d "{\"event_id\":2,\"user_id\":\"$1\",\"seats\":[\"$2\"]}"; echo
}

case "${1:-help}" in
  kafka-broker)
    echo "== Падение одного брокера Kafka (RF=3, min.insync=2): запись продолжается"
    docker compose stop kafka-2
    book failover-1 C-1
    sleep 2
    docker compose exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092 --describe --topic booking.events
    echo "Видно: лидеры партиций переехали, Isr сократился до 2 узлов."
    docker compose start kafka-2
    ;;

  kafka-quorum)
    echo "== Падение 2 из 3 брокеров: acks=all не выполнить → события копятся в outbox, но НЕ теряются"
    docker compose stop kafka-2 kafka-3
    book outage-1 C-2
    echo "Неопубликованные события в outbox:"
    docker compose exec postgres-primary psql -U app -d booking_db -c \
      "SELECT id, event_type, created_at FROM outbox WHERE published_at IS NULL ORDER BY id DESC LIMIT 5"
    read -rp "⏎ поднять брокеры обратно "
    docker compose start kafka-2 kafka-3
    echo "Через ~10-20 с relay догонит, проверьте снова таблицу outbox."
    ;;

  payment-down)
    echo "== payment-service недоступен: бронь висит в PENDING, затем истекает по TTL (HOLD_TTL)"
    docker compose stop payment
    book slowpay-1 C-3
    echo "Consumer lag растёт (Kafka UI → Consumers → payment-service). Поднимите сервис:"
    read -rp "⏎ "
    docker compose start payment
    ;;

  leader)
    echo "== Падение лидера: второй инстанс забирает advisory lock"
    for s in booking-1 booking-2; do
      echo -n "$s: "; docker compose exec "$s" wget -qO- localhost:8080/admin/leader; done
    read -rp "⏎ остановить текущего лидера (введите booking-1 или booking-2): " L
    docker compose stop "$L"
    sleep 6
    for s in booking-1 booking-2; do
      [ "$s" = "$L" ] && continue
      echo -n "$s: "; docker compose exec "$s" wget -qO- localhost:8080/admin/leader; done
    docker compose start "$L"
    ;;

  replica)
    echo "== Падение реплики БД: чтения деградируют на primary"
    docker compose stop postgres-replica
    curl -si "$API/events" | grep -i x-read-from
    docker compose start postgres-replica
    ;;

  replica-lag)
    echo "== Лаг репликации: пауза реплики (docker pause), пишем на primary, читаем с реплики"
    docker compose pause postgres-replica
    book lag-1 D-5
    echo "Реплика заморожена: ping не проходит за 300 мс → чтение уходит на primary:"
    curl -si "$API/events" | grep -i x-read-from
    docker compose unpause postgres-replica
    sleep 1
    echo "После разморозки реплика догоняет primary по WAL:"
    curl -s "$API/admin/replication"; echo
    ;;

  *)
    echo "Сценарии: kafka-broker | kafka-quorum | payment-down | leader | replica | replica-lag"
    ;;
esac
