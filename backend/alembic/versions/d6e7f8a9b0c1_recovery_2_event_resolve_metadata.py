"""RECOVERY-2: SystemEvent.resolved_at/resolved_by + AuditAction EVENT_RESOLVED

1) `system_events.resolved_at` (timestamptz, NULL) a `resolved_by` (FK users,
   ON DELETE SET NULL). Existující řádky zůstávají NULL — historické časy ani
   uživatele zpětně nevymýšlíme (is_resolved zůstává zdrojem pravdy o stavu).
2) Nová hodnota nativního Postgres enumu `auditaction`: EVENT_RESOLVED
   (stejný vzor jako f5a6b7c8d9e0 — `ADD VALUE IF NOT EXISTS`, hodnota se ve
   stejné transakci nepoužívá, PG16 to uvnitř Alembic transakce dovoluje).

Revision ID: d6e7f8a9b0c1
Revises: c5d6e7f8a9b0
Create Date: 2026-09-26
"""
import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "d6e7f8a9b0c1"
down_revision = "c5d6e7f8a9b0"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("system_events", sa.Column("resolved_at", sa.DateTime(timezone=True), nullable=True))
    op.add_column(
        "system_events",
        sa.Column("resolved_by", postgresql.UUID(as_uuid=True), nullable=True),
    )
    op.create_foreign_key(
        "fk_system_events_resolved_by_users", "system_events", "users",
        ["resolved_by"], ["id"], ondelete="SET NULL",
    )
    op.execute("ALTER TYPE auditaction ADD VALUE IF NOT EXISTS 'EVENT_RESOLVED'")


def downgrade() -> None:
    op.drop_constraint("fk_system_events_resolved_by_users", "system_events", type_="foreignkey")
    op.drop_column("system_events", "resolved_by")
    op.drop_column("system_events", "resolved_at")
    # Hodnotu enumu nelze v Postgres odebrat bez přetvoření typu — záměrně no-op
    # (stejně jako f5a6b7c8d9e0); nepoužitá hodnota enumu není škodlivá.
