"""users email unique per tenant

RBAC / user management (Fáze B, viz claude/rbac-and-user-management-esl.md):
`users.email` dosud měl jen obyčejný index (`ix_users_email`), ŽÁDNÝ unique
constraint — dva uživatelé stejného tenantu mohli mít identický e-mail (login),
což aplikační vrstva (POST /api/users) sama o sobě nemůže bezpečně vynutit bez
race condition mezi souběžnými requesty. Stejný e-mail napříč RŮZNÝMI tenanty
zůstává povolený (multi-tenant SaaS, spec bod 5) — constraint je proto na
dvojici (tenant_id, email), ne na email samotném.

Toto je JEDINÁ DB změna v celé RBAC/user management implementaci — všechny
ostatní modely (Role, Permission, role_permissions, user_stores) už
existovaly beze změny.

Revision ID: b7c1e2f3a4d5
Revises: a1b2c3d4e5f6
Create Date: 2026-09-13
"""
from alembic import op


revision = "b7c1e2f3a4d5"
down_revision = "a1b2c3d4e5f6"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_unique_constraint("uq_users_tenant_id_email", "users", ["tenant_id", "email"])


def downgrade() -> None:
    op.drop_constraint("uq_users_tenant_id_email", "users", type_="unique")
