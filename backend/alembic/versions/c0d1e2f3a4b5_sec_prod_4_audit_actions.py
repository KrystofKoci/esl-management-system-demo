"""SEC-PROD-4: nové AuditAction hodnoty (store create/delete, lokace, notifikační preference)

Nedestruktivní `ALTER TYPE auditaction ADD VALUE IF NOT EXISTS` (vzor f5a6b7c8d9e0).
Aplikační DB role (least privilege) se NEzakládá migrací — potřebuje heslo z prostředí;
provisioning dělá migrate job příkazem `python -m app.ops_cli db-roles` (app/db_roles.py).

Revision ID: c0d1e2f3a4b5
Revises: b9c0d1e2f3a4
Create Date: 2026-09-27
"""
from alembic import op

revision = "c0d1e2f3a4b5"
down_revision = "b9c0d1e2f3a4"
branch_labels = None
depends_on = None

NEW_VALUES = ("STORE_CREATED", "STORE_DELETED", "LOCATION_CREATED", "LOCATION_UPDATED", "LOCATION_DELETED",
              "NOTIFICATION_PREFERENCES_UPDATED")


def upgrade() -> None:
    for value in NEW_VALUES:
        op.execute(f"ALTER TYPE auditaction ADD VALUE IF NOT EXISTS '{value}'")


def downgrade() -> None:
    # ENUM hodnoty se neodebírají (append-only audit_logs, viz f5a6b7c8d9e0).
    pass
