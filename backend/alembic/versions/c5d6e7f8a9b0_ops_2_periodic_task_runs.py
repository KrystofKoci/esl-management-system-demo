"""OPS-2: periodic_task_runs + dedupe index pro UPDATE_RETRY_EXHAUSTED

1) `periodic_task_runs` — jeden řádek na beat task (task_name PK), upsertovaný
   společným Celery signal hookem (app/core/celery_observability.py). Čte ho
   `GET /api/ops/status` (never_ran / stale / last_result.errors).
2) Partial unique index na `system_events` — nejvýš jeden
   `UPDATE_RETRY_EXHAUSTED` event na ESLUpdateJobItem (`payload->>'job_item_id'`),
   takže retry/souběh/manuální retry už vyčerpaného itemu nevytvoří duplicitu
   (insert používá ON CONFLICT DO NOTHING). Existující řádky se nemění —
   event_type UPDATE_RETRY_EXHAUSTED před touto migrací neexistoval.

Revision ID: c5d6e7f8a9b0
Revises: b4c5d6e7f8a9
Create Date: 2026-09-26
"""
import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "c5d6e7f8a9b0"
down_revision = "b4c5d6e7f8a9"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "periodic_task_runs",
        sa.Column("task_name", sa.String(length=255), primary_key=True),
        sa.Column("last_started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_succeeded_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_failed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("last_result", postgresql.JSONB(), nullable=True),
        sa.Column("last_duration_ms", sa.Integer(), nullable=True),
        sa.Column("hostname", sa.String(length=255), nullable=True),
        sa.Column("last_task_id", sa.String(length=255), nullable=True),
    )
    op.create_index(
        "uq_system_events_retry_exhausted_item",
        "system_events",
        [sa.text("(payload ->> 'job_item_id')")],
        unique=True,
        postgresql_where=sa.text("event_type = 'UPDATE_RETRY_EXHAUSTED'"),
    )


def downgrade() -> None:
    op.drop_index("uq_system_events_retry_exhausted_item", table_name="system_events")
    op.drop_table("periodic_task_runs")
