-- =====================================================================
-- Демонстрация Storage & Retrieval для защиты.
-- Запуск:  docker compose exec postgres-primary psql -U app -d booking_db -f /demo/storage_and_retrieval.sql
-- =====================================================================

\echo '--- 1. Partition pruning: схема зала одного концерта читает ОДНУ партицию'
EXPLAIN (COSTS OFF)
SELECT seat_no, status FROM seats WHERE event_id = 1 ORDER BY seat_no;

\echo '--- 2. Без ключа партиционирования → обход всех партиций (scatter-gather)'
EXPLAIN (COSTS OFF)
SELECT * FROM bookings WHERE id = '00000000-0000-0000-0000-000000000000';

\echo '--- 3. Частичный индекс для фоновой задачи истечения броней'
EXPLAIN (COSTS OFF)
SELECT id FROM bookings WHERE status = 'PENDING' AND expires_at < now();

\echo '--- 4. Какие строки в какой партиции лежат'
SELECT tableoid::regclass AS partition, event_id, count(*) AS seats
FROM seats GROUP BY 1, 2 ORDER BY 1, 2;

\echo '--- 5. Размеры таблиц и индексов (heap + B-tree)'
SELECT relname, pg_size_pretty(pg_total_relation_size(oid)) AS total
FROM pg_class
WHERE relname LIKE 'seats%' OR relname LIKE 'bookings%' OR relname LIKE 'idx_%'
ORDER BY pg_total_relation_size(oid) DESC
LIMIT 15;

\echo '--- 6. WAL: позиция журнала (на нём построена и надёжность, и репликация)'
SELECT pg_current_wal_lsn();

\echo '--- 7. Состояние репликации (на primary)'
SELECT client_addr, state, sync_state, sent_lsn, replay_lsn, replay_lag
FROM pg_stat_replication;
