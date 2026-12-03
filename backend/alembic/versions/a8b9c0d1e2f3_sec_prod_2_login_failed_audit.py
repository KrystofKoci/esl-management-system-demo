"""SEC-PROD-2: AuditAction LOGIN_FAILED (audit neúspěšných přihlášení)

`audit_logs.action` je nativní Postgres ENUM `auditaction` — nová hodnota vyžaduje
`ALTER TYPE ... ADD VALUE` (stejný vzor jako f5a6b7c8d9e0). Nedestruktivní, žádná
jiná změna schématu. Neúspěšný login se do AuditLog zapisuje jen pro existující
tenant (tenant_id FK), bez user_id; pro neznámý tenant jen strukturovaný security log.

Revision ID: a8b9c0d1e2f3
Revises: e7f8a9b0c1d2
Create Date: 2026-09-27
"""
from alembic import op

revision = "a8b9c0d1e2f3"
down_revision = "e7f8a9b0c1d2"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("ALTER TYPE auditaction ADD VALUE IF NOT EXISTS 'LOGIN_FAILED'")


def downgrade() -> None:
    # Postgres neumí DROP VALUE bez přetvoření typu nad append-only audit_logs — záměrně no-op
    # (stejně jako f5a6b7c8d9e0); hodnota v enumu bez řádků není škodlivá.
    pass
