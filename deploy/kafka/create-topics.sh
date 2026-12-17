#!/bin/bash
# Создаёт топики явно (auto.create отключён), чтобы контролировать
# количество партиций (параллелизм) и фактор репликации (надёжность).
set -euo pipefail
BS="kafka-1:19092,kafka-2:19092,kafka-3:19092"
KT=/opt/kafka/bin/kafka-topics.sh

echo "[kafka-init] waiting for cluster ..."
until $KT --bootstrap-server "$BS" --list >/dev/null 2>&1; do sleep 2; done

for topic in booking.events payment.events; do
  # 6 партиций → до 6 параллельных consumer'ов в группе.
  # RF=3 + min.insync.replicas=2 + acks=all у producer'а →
  # запись подтверждается, только когда она есть минимум на 2 брокерах;
  # кластер переживает падение 1 брокера без потери данных и без простоя.
  $KT --bootstrap-server "$BS" --create --if-not-exists \
      --topic "$topic" --partitions 6 --replication-factor 3 \
      --config min.insync.replicas=2 \
      --config retention.ms=604800000
done

$KT --bootstrap-server "$BS" --describe
echo "[kafka-init] topics ready"
