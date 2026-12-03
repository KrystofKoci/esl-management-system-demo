"""PERF-3-FIX-02B: persistentní delivery backoff na ESL zařízení

esl_devices.delivery_failures (INT NOT NULL DEFAULT 0) — počet po sobě jdoucích vyčerpaných doručení,
esl_devices.delivery_retry_after (TIMESTAMPTZ NULL) — do kdy automatické reconciliace nezakládají nové
aktualizace (viz app/services/esl_update_service.py, register_delivery_exhausted / delivery_backoff_active),
esl_devices.delivery_backoff_reason (VARCHAR(32) NULL) — příčina (DEVICE_OFFLINE se ruší návratem online).

Nedestruktivní a bez přepisu tabulky: PostgreSQL 11+ přidává sloupec s konstantním DEFAULT jen v katalogu
(žádný table rewrite, jen krátký ACCESS EXCLUSIVE zámek na metadata). Existující zařízení dostanou
delivery_failures = 0 a delivery_retry_after = NULL => okamžitě způsobilá k aktualizaci.
Downgrade sloupce odstraní (backoff stav se ztratí — je jen provozní, ne obchodní data).

Revision ID: f3a4b5c6d7e8
Revises: e2f3a4b5c6d7
Create Date: 2026-10-02
"""
import sqlalchemy as sa
from alembic import op

revision = "f3a4b5c6d7e8"
down_revision = "e2f3a4b5c6d7"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("esl_devices", sa.Column("delivery_failures", sa.Integer(), nullable=False, server_default="0"))
    op.add_column("esl_devices", sa.Column("delivery_retry_after", sa.DateTime(timezone=True), nullable=True))
    op.add_column("esl_devices", sa.Column("delivery_backoff_reason", sa.String(length=32), nullable=True))


def downgrade() -> None:
    op.drop_column("esl_devices", "delivery_backoff_reason")
    op.drop_column("esl_devices", "delivery_retry_after")
    op.drop_column("esl_devices", "delivery_failures")
