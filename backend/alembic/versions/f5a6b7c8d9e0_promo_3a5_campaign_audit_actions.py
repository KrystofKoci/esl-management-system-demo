"""PROMO-3A5: nové AuditAction hodnoty pro Campaign API

`audit_logs.action` je nativní Postgres ENUM typ `auditaction` (viz initial
schema, `create_type=False` + explicitní `.create()`), takže nová jména akcí
nejde jen přidat do Python enumu — vyžaduje `ALTER TYPE ... ADD VALUE`.
Přidává VÝHRADNĚ 6 nových hodnot pro `write_audit_log` volané z nového
Campaign CRUD API (PROMO-3A5 zadání bod 19): CAMPAIGN_CREATED,
CAMPAIGN_UPDATED, CAMPAIGN_SCHEDULED, CAMPAIGN_CANCELLED, CAMPAIGN_CLONED,
CAMPAIGN_DRAFT_DELETED. Žádná jiná změna schématu.

`ADD VALUE` běží mimo transakci (PG16 to podporuje uvnitř Alembic transakce,
pokud se nová hodnota nepoužije ve STEJNÉ transakci — tahle migrace ji jen
přidává, nikde ji nepoužívá).

Revision ID: f5a6b7c8d9e0
Revises: e4f5a6b7c8d9
Create Date: 2026-09-24
"""
from alembic import op

revision = "f5a6b7c8d9e0"
down_revision = "e4f5a6b7c8d9"
branch_labels = None
depends_on = None

NEW_VALUES = (
    "CAMPAIGN_CREATED",
    "CAMPAIGN_UPDATED",
    "CAMPAIGN_SCHEDULED",
    "CAMPAIGN_CANCELLED",
    "CAMPAIGN_CLONED",
    "CAMPAIGN_DRAFT_DELETED",
)


def upgrade() -> None:
    for value in NEW_VALUES:
        op.execute(f"ALTER TYPE auditaction ADD VALUE IF NOT EXISTS '{value}'")


def downgrade() -> None:
    # Postgres nepodporuje DROP VALUE z existujícího enum typu bez jeho
    # úplného přetvoření (rename + CREATE TYPE + přemapování sloupce) — pro
    # pouhé přidání hodnot audit akcí by šlo o neúměrně riskantní downgrade
    # nad `audit_logs` (append-only, nikdy se nemaže/nepřepisuje, viz model).
    # Downgrade je záměrně no-op; nové hodnoty v enumu bez odpovídajících
    # řádků nejsou škodlivé.
    pass
