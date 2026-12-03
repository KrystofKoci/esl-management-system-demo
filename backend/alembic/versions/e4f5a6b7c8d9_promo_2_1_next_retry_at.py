"""PROMO-2.1: next_retry_at pro stale RETRYING recovery

Přidává `esl_update_job_items.next_retry_at` (nullable timestamptz) — jediné
DB-backed místo pravdy o tom, KDY je naplánovaný další automatický Celery
retry dané položky. Bez toho neexistoval žádný záznam nezávislý na
broker/worker paměti, takže ztracená retry zpráva (např. restart
`celery_worker` mezi naplánováním a doručením) nechávala item navždy v
RETRYING (viz app/services/esl_update_service.py::recover_stale_retrying_items
a docstring `process_job_item`).

Nullable bez server_default: existující RETRYING řádky (z doby před touto
migrací) dostanou next_retry_at = NULL. To NENÍ interpretováno jako
"nikdy nekontroluj" — canonický "pending" filtr
(`esl_update_service._pending_item_filter`) i sweeper
(`recover_stale_retrying_items`) používají `COALESCE(next_retry_at, updated_at)`
jako zpětně kompatibilní referenční čas pro tyto starší řádky, takže se i ony
časem (po uplynutí grace intervalu) bezpečně zotaví nebo finalizují — žádný
backfill, žádný DELETE/UPDATE existujících řádků touto migrací.

Revision ID: e4f5a6b7c8d9
Revises: d3e4f5a6b7c8
Create Date: 2026-09-25
"""
from alembic import op
import sqlalchemy as sa

revision = "e4f5a6b7c8d9"
down_revision = "d3e4f5a6b7c8"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "esl_update_job_items",
        sa.Column("next_retry_at", sa.DateTime(timezone=True), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("esl_update_job_items", "next_retry_at")
