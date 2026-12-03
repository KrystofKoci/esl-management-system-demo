"""SEC-PROD-3: refresh_sessions (server-side revokovatelné refresh sessions), must_change_password

Nedestruktivní:
- nová tabulka `refresh_sessions` (FK users/tenants ON DELETE CASCADE, index na user_id/tenant_id),
- `users.must_change_password` (NOT NULL, server_default false — bezpečné pro existující řádky),
- `users.password_changed_at` (nullable),
- nové hodnoty ENUM `auditaction` (PASSWORD_CHANGED, PASSWORD_RESET, SESSIONS_REVOKED,
  REFRESH_TOKEN_REUSE_DETECTED).
Legacy refresh tokeny (bez sid/jti) se nemigrují — po nasazení nejdou refreshnout (jednorázový re-login).

Revision ID: b9c0d1e2f3a4
Revises: a8b9c0d1e2f3
Create Date: 2026-09-27
"""
import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "b9c0d1e2f3a4"
down_revision = "a8b9c0d1e2f3"
branch_labels = None
depends_on = None

NEW_AUDIT_VALUES = ("PASSWORD_CHANGED", "PASSWORD_RESET", "SESSIONS_REVOKED", "REFRESH_TOKEN_REUSE_DETECTED")


def upgrade() -> None:
    for value in NEW_AUDIT_VALUES:
        op.execute(f"ALTER TYPE auditaction ADD VALUE IF NOT EXISTS '{value}'")

    op.add_column("users", sa.Column("must_change_password", sa.Boolean(), nullable=False, server_default=sa.false()))
    op.add_column("users", sa.Column("password_changed_at", sa.DateTime(timezone=True), nullable=True))

    op.create_table(
        "refresh_sessions",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True),
                  sa.ForeignKey("tenants.id", ondelete="CASCADE"), nullable=False),
        sa.Column("user_id", postgresql.UUID(as_uuid=True),
                  sa.ForeignKey("users.id", ondelete="CASCADE"), nullable=False),
        sa.Column("current_jti_hash", sa.String(64), nullable=False),
        sa.Column("rotation_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("last_used_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("revoked_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("revocation_reason", sa.String(50), nullable=True),
        sa.Column("created_ip", sa.String(64), nullable=True),
    )
    op.create_index("ix_refresh_sessions_user_id", "refresh_sessions", ["user_id"])
    op.create_index("ix_refresh_sessions_tenant_id", "refresh_sessions", ["tenant_id"])


def downgrade() -> None:
    op.drop_index("ix_refresh_sessions_tenant_id", table_name="refresh_sessions")
    op.drop_index("ix_refresh_sessions_user_id", table_name="refresh_sessions")
    op.drop_table("refresh_sessions")
    op.drop_column("users", "password_changed_at")
    op.drop_column("users", "must_change_password")
    # ENUM hodnoty auditaction se záměrně neodebírají (viz f5a6b7c8d9e0).
