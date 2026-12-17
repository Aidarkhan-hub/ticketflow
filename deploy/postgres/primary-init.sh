#!/bin/bash
# Выполняется ОДИН раз при первой инициализации primary
# (docker-entrypoint-initdb.d). Создаёт пользователя репликации,
# базы данных сервисов и применяет схемы.
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres <<-EOSQL
    CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD '${REPLICATION_PASSWORD}';
    CREATE DATABASE payment_db;
    CREATE DATABASE notification_db;
EOSQL

psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d booking_db      -f /schemas/booking/001_schema.sql
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d payment_db      -f /schemas/payment/001_schema.sql
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d notification_db -f /schemas/notification/001_schema.sql

# Разрешаем реплике подключаться по протоколу физической репликации.
echo "host replication replicator all scram-sha-256" >> "$PGDATA/pg_hba.conf"

echo "[primary] init done: databases + schemas + replication role"
