#!/bin/bash
# Read-реплика PostgreSQL (physical streaming replication, single-leader).
# 1. При первом старте клонирует primary через pg_basebackup (снимок + WAL).
# 2. Флаг -R создаёт standby.signal и primary_conninfo →
#    сервер стартует как hot standby и непрерывно применяет WAL с primary.
set -euo pipefail

PGDATA="${PGDATA:-/var/lib/postgresql/data}"
mkdir -p "$PGDATA"
chown -R postgres:postgres "$PGDATA"
chmod 700 "$PGDATA"

if [ ! -s "$PGDATA/PG_VERSION" ]; then
  echo "[replica] cloning ${PRIMARY_HOST} with pg_basebackup ..."
  until gosu postgres pg_basebackup \
      -d "host=${PRIMARY_HOST} port=5432 user=replicator password=${REPLICATION_PASSWORD} application_name=replica1" \
      -D "$PGDATA" -Fp -Xs -P -R; do
    echo "[replica] primary is not ready yet, retrying in 2s"
    rm -rf "${PGDATA:?}"/*
    sleep 2
  done
  echo "[replica] base backup done"
fi

exec gosu postgres postgres -c hot_standby=on
