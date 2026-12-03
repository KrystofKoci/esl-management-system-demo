SELECT 'A', now()::timestamptz(0), backend_type, coalesce(state,'-'), count(*), count(*) FILTER (WHERE wait_event_type = 'Lock'),
  round(coalesce(max(extract(epoch FROM now() - xact_start)), 0)::numeric, 1)
  FROM pg_stat_activity WHERE pid <> pg_backend_pid() AND backend_type IN ('client backend', 'autovacuum worker') GROUP BY 3, 4;
SELECT 'K', now()::timestamptz(0), count(*) FILTER (WHERE NOT granted), count(*) FROM pg_locks;
SELECT 'T', now()::timestamptz(0), relname, n_tup_ins, n_tup_upd, n_tup_hot_upd, n_tup_del, n_live_tup, n_dead_tup,
  autovacuum_count, autoanalyze_count, coalesce(last_autovacuum::timestamptz(0)::text, ''), pg_relation_size(relid), pg_indexes_size(relid)
  FROM pg_stat_user_tables ORDER BY relname;
SELECT 'W', now()::timestamptz(0), pg_current_wal_lsn(), pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0'), count(*), sum(size) FROM pg_ls_waldir();
SELECT 'B', now()::timestamptz(0), checkpoints_timed, checkpoints_req, buffers_checkpoint, buffers_clean, buffers_backend FROM pg_stat_bgwriter;
SELECT 'X', now()::timestamptz(0), datname, age(datfrozenxid), (SELECT sum(xact_commit + xact_rollback) FROM pg_stat_database WHERE datname = current_database()) FROM pg_database WHERE datname = current_database();
