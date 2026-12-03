-- PERF-2A: EXPLAIN ANALYZE produkčních tvarů hot-path dotazů (jen bench DB, read-only).
-- Spouštět: psql -U esl_bench -d esl_bench -f explain_hot_paths.sql  (v bench stacku)
\pset pager off
SELECT set_config('bench.tenant', (SELECT tenant_id::text FROM esl_devices GROUP BY 1 ORDER BY count(*) DESC LIMIT 1), false);
SELECT set_config('bench.device', (SELECT id::text FROM esl_devices WHERE tenant_id = current_setting('bench.tenant')::uuid ORDER BY id LIMIT 1 OFFSET 100), false);

\echo '== find_active_event (dedupe / auto-resolve / poll lifecycle)'
EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM system_events
 WHERE tenant_id = current_setting('bench.tenant')::uuid AND event_type = 'ESL_OFFLINE'
   AND entity_type = 'ESLDevice' AND entity_id = current_setting('bench.device') AND is_resolved = false LIMIT 1;

\echo '== find_active_events (PERF-2A poll: 1 lookup / device)'
EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM system_events
 WHERE tenant_id = current_setting('bench.tenant')::uuid AND entity_type = 'ESLDevice'
   AND entity_id = current_setting('bench.device')
   AND event_type IN ('ESL_OFFLINE','LOW_BATTERY','PRICE_MISMATCH','UPDATE_FAILED') AND is_resolved = false
 ORDER BY timestamp, id;

\echo '== has_pending_update_job (_pending_item_filter)'
EXPLAIN (ANALYZE, BUFFERS) SELECT id FROM esl_update_job_items
 WHERE tenant_id = current_setting('bench.tenant')::uuid AND esl_device_id = current_setting('bench.device')::uuid
   AND (status IN ('QUEUED','PROCESSING')
        OR (status = 'RETRYING' AND coalesce(next_retry_at, updated_at) >= now() - interval '5 minutes'))
 LIMIT 1;

\echo '== _is_repeated_config_error'
EXPLAIN (ANALYZE, BUFFERS) SELECT i.* FROM esl_update_job_items i JOIN esl_update_jobs j ON j.id = i.job_id
 WHERE i.esl_device_id = current_setting('bench.device')::uuid AND i.tenant_id = current_setting('bench.tenant')::uuid
   AND i.status IN ('SUCCESS','FAILED') ORDER BY i.updated_at DESC LIMIT 1;

\echo '== recover_stale_retrying_items candidates'
EXPLAIN (ANALYZE, BUFFERS) SELECT id FROM esl_update_job_items
 WHERE status = 'RETRYING' AND coalesce(next_retry_at, updated_at) < now() - interval '5 minutes';

\echo '== index sizes'
SELECT indexrelname, pg_size_pretty(pg_relation_size(indexrelid)) AS size
  FROM pg_stat_user_indexes
 WHERE indexrelname IN ('ix_system_events_active_entity', 'ix_esl_update_job_items_device_updated_at',
                        'ix_esl_update_job_items_actionable', 'ix_system_events_tenant_id',
                        'ix_esl_update_job_items_tenant_id');
SELECT relname, n_live_tup, pg_size_pretty(pg_total_relation_size(relid)) FROM pg_stat_user_tables
 WHERE relname IN ('system_events', 'esl_update_job_items');
