"""PERF-2A: indexy hot paths pollingu/retry + evidence přeskočených periodických běhů

Nedestruktivní. Indexy odvozené z PŘESNÝCH tvarů dotazů (PERF-1 EXPLAIN):

1. ix_system_events_active_entity — system_events (tenant_id, entity_type, entity_id, event_type)
   WHERE is_resolved = false. Slouží `notification_service.find_active_event(s)` (dedupe, auto-resolve,
   poll lifecycle). Partial = obsahuje jen OTEVŘENÉ incidenty, takže velikost ani cena lookupu
   neroste s historií vyřešených eventů.
2. ix_esl_update_job_items_device_updated_at — esl_update_job_items (esl_device_id, updated_at).
   Slouží `_is_repeated_config_error` (device + ORDER BY updated_at DESC LIMIT 1) a device-scoped
   části `has_pending_update_job`; zároveň pokrývá dosud neindexovaný FK esl_device_id.
3. ix_esl_update_job_items_actionable — esl_update_job_items (esl_device_id)
   WHERE status IN ('QUEUED','PROCESSING','RETRYING'). Slouží `has_pending_update_job`
   (`_pending_item_filter`) a stale-retry sweeperu (`status = 'RETRYING'`) — jen actionable řádky.

Indexy se zakládají CONCURRENTLY (autocommit blok; alembic/env.py drží SESSION-level advisory lock,
takže commit uvnitř migrace lock neuvolní) — žádný dlouhý zámek zápisů na velkých tabulkách.
Nevalidní zbytek po přerušeném CONCURRENTLY buildu se před novým pokusem odstraní.

periodic_task_runs.last_skipped_at / last_skip_reason (nullable): přeskočený běh (overlap lock)
se NESMÍ tvářit jako úspěšný poll (last_succeeded_at zůstává beze změny).

Revision ID: d1e2f3a4b5c6
Revises: c0d1e2f3a4b5
Create Date: 2026-09-29
"""
import sqlalchemy as sa
from alembic import op

revision = "d1e2f3a4b5c6"
down_revision = "c0d1e2f3a4b5"
branch_labels = None
depends_on = None

INDEXES = (
    ("ix_system_events_active_entity",
     "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_system_events_active_entity ON system_events "
     "(tenant_id, entity_type, entity_id, event_type) WHERE is_resolved = false"),
    ("ix_esl_update_job_items_device_updated_at",
     "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_esl_update_job_items_device_updated_at ON esl_update_job_items "
     "(esl_device_id, updated_at)"),
    ("ix_esl_update_job_items_actionable",
     "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_esl_update_job_items_actionable ON esl_update_job_items "
     "(esl_device_id) WHERE status IN ('QUEUED', 'PROCESSING', 'RETRYING')"),
)


def _drop_invalid(conn, name: str) -> None:
    invalid = conn.execute(sa.text(
        "SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
        "WHERE c.relname = :n AND NOT i.indisvalid"), {"n": name}).scalar()
    if invalid:
        conn.execute(sa.text(f'DROP INDEX CONCURRENTLY IF EXISTS "{name}"'))


def upgrade() -> None:
    op.add_column("periodic_task_runs", sa.Column("last_skipped_at", sa.DateTime(timezone=True), nullable=True))
    op.add_column("periodic_task_runs", sa.Column("last_skip_reason", sa.String(64), nullable=True))
    with op.get_context().autocommit_block():
        conn = op.get_bind()
        for name, ddl in INDEXES:
            _drop_invalid(conn, name)
            conn.execute(sa.text(ddl))


def downgrade() -> None:
    with op.get_context().autocommit_block():
        conn = op.get_bind()
        for name, _ddl in INDEXES:
            conn.execute(sa.text(f'DROP INDEX CONCURRENTLY IF EXISTS "{name}"'))
    op.drop_column("periodic_task_runs", "last_skip_reason")
    op.drop_column("periodic_task_runs", "last_skipped_at")
