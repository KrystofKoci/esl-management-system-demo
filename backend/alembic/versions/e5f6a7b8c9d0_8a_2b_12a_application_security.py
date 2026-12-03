"""8A-2B-12A: MFA (TOTP + záložní kódy), kategorie bezpečnostních událostí v auditu

Revision ID: e5f6a7b8c9d0
Revises: d4e5f6a7b8c9

* users: stav MFA. Tajemství TOTP je uložené šifrovaně (app/core/secret_box.py, kontext `mfa:<user_id>`);
  `mfa_last_step` = poslední přijatý časový krok (kód jednoho kroku jde použít jen jednou).
* mfa_backup_codes: 10 jednorázových záložních kódů na uživatele, jen SHA-256 hash; `used_at` = spotřebovaný.
* audit_logs.category ('AUDIT' | 'SECURITY') + event_code: bezpečnostní události pro filtr v UI a export do SIEM.
  Stávající řádky se NEPŘEPISUJÍ — starší bezpečnostní akce (LOGIN, LOGIN_FAILED, …) filtr pozná podle `action`.
* auditaction += SECURITY_EVENT (jediná nová hodnota enumu; konkrétní událost nese `event_code`). PostgreSQL neumí
  hodnotu enumu odebrat: downgrade ji ponechá a řádky s ní převede na API_REQUEST (událost zůstane v `details`).
"""
import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "e5f6a7b8c9d0"
down_revision = "d4e5f6a7b8c9"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("ALTER TYPE auditaction ADD VALUE IF NOT EXISTS 'SECURITY_EVENT'")
    op.add_column("users", sa.Column("mfa_enabled", sa.Boolean(), nullable=False, server_default=sa.text("false")))
    op.add_column("users", sa.Column("mfa_secret", sa.Text(), nullable=True))
    op.add_column("users", sa.Column("mfa_pending_secret", sa.Text(), nullable=True))
    op.add_column("users", sa.Column("mfa_enrolled_at", sa.DateTime(timezone=True), nullable=True))
    op.add_column("users", sa.Column("mfa_last_step", sa.BigInteger(), nullable=True))
    op.create_check_constraint("ck_users_mfa_enabled_has_secret", "users", "NOT mfa_enabled OR mfa_secret IS NOT NULL")
    op.create_table(
        "mfa_backup_codes",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("tenants.id"), nullable=False),
        sa.Column("user_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("users.id", ondelete="CASCADE"), nullable=False),
        sa.Column("code_hash", sa.String(64), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("used_at", sa.DateTime(timezone=True), nullable=True),
        sa.UniqueConstraint("user_id", "code_hash", name="uq_mfa_backup_codes_user_hash"),
    )
    op.create_index("ix_mfa_backup_codes_user", "mfa_backup_codes", ["user_id"])
    op.add_column("audit_logs", sa.Column("category", sa.String(16), nullable=False, server_default="AUDIT"))
    op.add_column("audit_logs", sa.Column("event_code", sa.String(48), nullable=True))
    op.create_check_constraint("ck_audit_logs_category", "audit_logs", "category IN ('AUDIT', 'SECURITY')")
    op.create_index("ix_audit_logs_tenant_security_timestamp", "audit_logs", ["tenant_id", "timestamp", "id"],
                    postgresql_where=sa.text("category = 'SECURITY'"))


def downgrade() -> None:
    op.execute("""UPDATE audit_logs SET action = 'API_REQUEST',
                         details = COALESCE(details, '{}'::jsonb) || jsonb_build_object('security_event', event_code)
                  WHERE action::text = 'SECURITY_EVENT'""")
    op.drop_index("ix_audit_logs_tenant_security_timestamp", table_name="audit_logs")
    op.drop_constraint("ck_audit_logs_category", "audit_logs", type_="check")
    op.drop_column("audit_logs", "event_code")
    op.drop_column("audit_logs", "category")
    op.drop_index("ix_mfa_backup_codes_user", table_name="mfa_backup_codes")
    op.drop_table("mfa_backup_codes")
    op.drop_constraint("ck_users_mfa_enabled_has_secret", "users", type_="check")
    for column in ("mfa_last_step", "mfa_enrolled_at", "mfa_pending_secret", "mfa_secret", "mfa_enabled"):
        op.drop_column("users", column)
