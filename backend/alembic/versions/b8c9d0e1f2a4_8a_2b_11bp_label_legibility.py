"""8A-2B-11BP: čítače výjimek „cenovka příliš malá“ v souhrnu prodejny

Revision ID: b8c9d0e1f2a4
Revises: a7b8c9d0e1f3

Dva nové čítače zařízení v store_operational_summary (čítač = seznam, definice ve store_summary_service):
  device_label_too_small_discount   cenovka příliš malá pro oznámení slevy (bit 8 esl_devices.price_compliance_issues)
  device_label_too_small_required   cenovka příliš malá pro povinné údaje (bit 16)
Konstantní výchozí hodnota 0 — bez přepisu tabulky; maska na zařízení (SMALLINT) se nemění.
Downgrade sloupce odstraní (souhrn je metrika, další přepočet ho založí znovu).
"""
from alembic import op

revision = "b8c9d0e1f2a4"
down_revision = "a7b8c9d0e1f3"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""ALTER TABLE store_operational_summary
                    ADD COLUMN device_label_too_small_discount INTEGER NOT NULL DEFAULT 0,
                    ADD COLUMN device_label_too_small_required INTEGER NOT NULL DEFAULT 0""")


def downgrade() -> None:
    op.execute("""ALTER TABLE store_operational_summary
                    DROP COLUMN device_label_too_small_required, DROP COLUMN device_label_too_small_discount""")
