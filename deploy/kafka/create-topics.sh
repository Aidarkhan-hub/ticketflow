#!/bin/bash
# Создаёт топики явно (auto.create отключён), чтобы контролировать
# количество партиций (параллелизм) и фактор репликации (надёжность).
set -euo pipefail
BS="kafka-1:19092,kafka-2:19092,kafka-3:19092"
KT=/opt/kafka/bin/kafka-topics.sh

echo "[kafka-init] waiting for cluster ..."
until $KT --bootstrap-server "$BS" --list >/dev/null 2>&1; do sleep 2; done

# Кластер может ответить на --list раньше, чем зарегистрируются все 3 брокера,
# а RF=3 этого требует, поэтому создание повторяем, пока не получится.
create_topic() {
  until $KT --bootstrap-server "$BS" --create --if-not-exists \
      --topic "$1" --partitions "$2" --replication-factor 3 \
      --config min.insync.replicas=2 \
      --config retention.ms=604800000; do
    echo "[kafka-init] topic $1: not enough brokers yet, retrying in 3s"
    sleep 3
  done
}

# 6 партиций -> до 6 параллельных consumer'ов в группе.
# RF=3 + min.insync.replicas=2 + acks=all у producer'а ->
# запись подтверждается, только когда она есть минимум на 2 брокерах;
# кластер переживает падение 1 брокера без потери данных и без простоя.
for topic in booking.events payment.events; do
  create_topic "$topic" 6
done

# Dead-letter topics: сюда уходят сообщения, которые нельзя обработать никогда
# (битый формат, неизвестная схема), вместо молчаливого пропуска.
for topic in booking.events.dlq payment.events.dlq; do
  create_topic "$topic" 1
done

$KT --bootstrap-server "$BS" --describe
echo "[kafka-init] topics ready"
