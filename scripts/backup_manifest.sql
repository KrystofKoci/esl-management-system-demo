-- 8A-2B-12B: otisk obsahu databáze pro ověření obnovy (scripts/backup.sh ho pořizuje ve STEJNÉM snapshotu jako dump,
-- scripts/restore_drill.sh ho znovu spočítá nad obnovenou databází; oba JSONy se musí rovnat).
-- Jen čte. Jeden řádek JSON: verze schématu, počty řádků hlavních tabulek a otisky stavu zařízení a cenové historie.
SELECT json_build_object(
  'alembic', (SELECT version_num FROM alembic_version),
  'rows', json_build_object(
    'tenants', (SELECT count(*) FROM tenants), 'users', (SELECT count(*) FROM users),
    'stores', (SELECT count(*) FROM stores), 'gateways', (SELECT count(*) FROM gateways),
    'products', (SELECT count(*) FROM products), 'esl_devices', (SELECT count(*) FROM esl_devices),
    'esl_update_jobs', (SELECT count(*) FROM esl_update_jobs), 'esl_update_job_items', (SELECT count(*) FROM esl_update_job_items),
    'hardware_operations', (SELECT count(*) FROM hardware_operations),
    'hardware_operation_attempts', (SELECT count(*) FROM hardware_operation_attempts),
    'rendered_artifacts', (SELECT count(*) FROM rendered_artifacts), 'audit_logs', (SELECT count(*) FROM audit_logs),
    'system_events', (SELECT count(*) FROM system_events), 'shelf_price_history', (SELECT count(*) FROM shelf_price_history),
    'promotion_campaigns', (SELECT count(*) FROM promotion_campaigns), 'pos_prices', (SELECT count(*) FROM pos_prices),
    'refresh_sessions', (SELECT count(*) FROM refresh_sessions)
  ),
  'fingerprints', json_build_object(
    'devices', (SELECT md5(coalesce(string_agg(id::text || coalesce(desired_fingerprint, '-') || coalesce(confirmed_fingerprint, '-')
                           || desired_version::text || coalesce(display_sync_state, '-'), '' ORDER BY id), '')) FROM esl_devices),
    'shelf_price_history', (SELECT md5(coalesce(string_agg(id::text || content_fingerprint || coalesce(displayed_price::text, '-'),
                                                           '' ORDER BY id), '')) FROM shelf_price_history),
    'users', (SELECT md5(coalesce(string_agg(id::text || email || is_active::text || role_id::text, '' ORDER BY id), '')) FROM users)
  ),
  'invariants', json_build_object(
    'duplicate_open_set_display', (SELECT count(*) FROM (SELECT device_id FROM hardware_operations WHERE kind = 'SET_DISPLAY'
        AND finished_at IS NULL GROUP BY device_id HAVING count(*) > 1) x),
    'cross_tenant_operations', (SELECT count(*) FROM hardware_operations o JOIN esl_devices d ON d.id = o.device_id
        WHERE o.tenant_id <> d.tenant_id),
    'cross_tenant_devices', (SELECT count(*) FROM esl_devices d JOIN stores s ON s.id = d.store_id WHERE d.tenant_id <> s.tenant_id),
    'terminal_operations_with_lease', (SELECT count(*) FROM hardware_operations WHERE finished_at IS NOT NULL AND lease_expires_at IS NOT NULL),
    'confirmed_without_time', (SELECT count(*) FROM esl_devices WHERE (confirmed_fingerprint IS NULL) <> (confirmed_at IS NULL)),
    'stores_with_invalid_mode', (SELECT count(*) FROM stores WHERE dispatch_mode NOT IN ('LIVE', 'SHADOW', 'PAUSED')),
    'mfa_enabled_without_secret', (SELECT count(*) FROM users WHERE mfa_enabled AND mfa_secret IS NULL)
  )
)::text;
