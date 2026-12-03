"""NOTIFY-2: SystemEvent.store_id (+ backfill), notification_preferences, notification_deliveries

1) `system_events.store_id` — FK stores ON DELETE SET NULL (smazání prodejny
   zachová historii eventu), indexy (tenant_id, store_id) a (tenant_id, timestamp).
   Backfill jen tam, kde je prodejna jednoznačně odvoditelná:
     - entity_type='ESLDevice' -> AKTUÁLNÍ store_id zařízení STEJNÉHO tenantu
       (historická prodejna v okamžiku vzniku se zpětně zjistit nedá — best effort),
     - entity_type='Store' -> entity_id, pokud prodejna tenantu existuje.
   Integration/tenant-wide eventy zůstávají NULL. Žádná data se nemažou.
2) `notification_preferences` (unique user+channel+category).
3) `notification_deliveries` — outbox (unique dedupe_key, partial unique index
   pro jeden PENDING e-mail digest na group_key).

Revision ID: e7f8a9b0c1d2
Revises: d6e7f8a9b0c1
Create Date: 2026-09-26
"""
import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "e7f8a9b0c1d2"
down_revision = "d6e7f8a9b0c1"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("system_events", sa.Column("store_id", postgresql.UUID(as_uuid=True), nullable=True))
    op.create_foreign_key(
        "fk_system_events_store_id_stores", "system_events", "stores", ["store_id"], ["id"], ondelete="SET NULL",
    )
    op.create_index("ix_system_events_tenant_store", "system_events", ["tenant_id", "store_id"])
    op.create_index("ix_system_events_tenant_timestamp", "system_events", ["tenant_id", "timestamp"])
    op.execute(
        """
        UPDATE system_events e SET store_id = d.store_id
        FROM esl_devices d
        WHERE e.entity_type = 'ESLDevice' AND e.store_id IS NULL
          AND d.id::text = e.entity_id AND d.tenant_id = e.tenant_id AND d.store_id IS NOT NULL
        """
    )
    op.execute(
        """
        UPDATE system_events e SET store_id = s.id
        FROM stores s
        WHERE e.entity_type = 'Store' AND e.store_id IS NULL
          AND s.id::text = e.entity_id AND s.tenant_id = e.tenant_id
        """
    )

    op.create_table(
        "notification_preferences",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("tenants.id"), nullable=False, index=True),
        sa.Column("user_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("users.id", ondelete="CASCADE"), nullable=False),
        sa.Column("channel", sa.String(16), nullable=False),
        sa.Column("category", sa.String(32), nullable=False),
        sa.Column("min_severity", sa.String(16), nullable=False),
        sa.Column("enabled", sa.Boolean(), nullable=False, server_default=sa.true()),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now()),
        sa.UniqueConstraint("user_id", "channel", "category", name="uq_notification_pref_user_channel_category"),
    )

    op.create_table(
        "notification_deliveries",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("tenants.id"), nullable=False, index=True),
        sa.Column("user_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("users.id", ondelete="CASCADE"), nullable=False),
        sa.Column("system_event_id", postgresql.UUID(as_uuid=True),
                  sa.ForeignKey("system_events.id", ondelete="SET NULL"), nullable=True, index=True),
        sa.Column("store_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("stores.id", ondelete="SET NULL"), nullable=True),
        sa.Column("channel", sa.String(16), nullable=False),
        sa.Column("category", sa.String(32), nullable=False),
        sa.Column("severity", sa.String(16), nullable=False),
        sa.Column("kind", sa.String(16), nullable=False),
        sa.Column("title", sa.String(300), nullable=False),
        sa.Column("group_key", sa.String(300), nullable=True),
        sa.Column("dedupe_key", sa.String(300), nullable=False),
        sa.Column("event_count", sa.Integer(), nullable=False, server_default="1"),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column("attempts", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("max_attempts", sa.Integer(), nullable=False, server_default="5"),
        sa.Column("next_attempt_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("sent_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("read_at", sa.DateTime(timezone=True), nullable=True),
        sa.UniqueConstraint("dedupe_key", name="uq_notification_deliveries_dedupe_key"),
    )
    op.create_index("ix_notification_deliveries_user_inapp", "notification_deliveries", ["user_id", "channel", "read_at"])
    op.create_index("ix_notification_deliveries_dispatch", "notification_deliveries", ["channel", "status", "next_attempt_at"])
    op.create_index(
        "uq_notification_deliveries_pending_email_group", "notification_deliveries", ["group_key"], unique=True,
        postgresql_where=sa.text("channel = 'EMAIL' AND status = 'PENDING'"),
    )


def downgrade() -> None:
    op.drop_table("notification_deliveries")
    op.drop_table("notification_preferences")
    op.drop_index("ix_system_events_tenant_timestamp", table_name="system_events")
    op.drop_index("ix_system_events_tenant_store", table_name="system_events")
    op.drop_constraint("fk_system_events_store_id_stores", "system_events", type_="foreignkey")
    op.drop_column("system_events", "store_id")
