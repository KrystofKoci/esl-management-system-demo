"""STORE-BE-1: audit_logs.store_id ON DELETE SET NULL

`DELETE /api/stores/{id}` (nový, tato feature) je konzervativní — blokuje se
409, pokud na prodejně závisí ESL zařízení, child location objekty (Department),
Campaign (PromotionCampaignStore) nebo přiřazení uživatelé (user_stores). Tyto
FK zůstávají BEZE ZMĚNY (výchozí RESTRICT), protože jde o skutečné provozní
závislosti, na které se má DELETE endpoint ptát explicitně (409), ne je tiše
zahodit.

`audit_logs.store_id` je jiný případ — `AuditLog` je append-only historický
záznam (viz model docstring), ne provozní data, a NESMÍ blokovat smazání
prodejny. Beze změny by ale smazání prodejny s jakoukoliv historií (prakticky
každá reálná prodejna) skončilo na raw `IntegrityError` z výchozí RESTRICT FK
(`audit_logs_store_id_fkey`, ověřeno `pg_constraint` proti aktuální DB) — tato
migrace mění FK na `ON DELETE SET NULL`, takže historický záznam přežije,
jen ztratí odkaz na již neexistující prodejnu (stejný ustálený vzor jako
`PromotionCampaign.created_by`/`scheduled_by`/`cancelled_by` -> `users.id
ON DELETE SET NULL`, viz d3e4f5a6b7c8/campaign.py).

Revision ID: b4c5d6e7f8a9
Revises: a3b4c5d6e7f8
Create Date: 2026-09-25
"""
from alembic import op

revision = "b4c5d6e7f8a9"
down_revision = "a3b4c5d6e7f8"
branch_labels = None
depends_on = None

_CONSTRAINT = "audit_logs_store_id_fkey"


def upgrade() -> None:
    op.drop_constraint(_CONSTRAINT, "audit_logs", type_="foreignkey")
    op.create_foreign_key(_CONSTRAINT, "audit_logs", "stores", ["store_id"], ["id"], ondelete="SET NULL")


def downgrade() -> None:
    op.drop_constraint(_CONSTRAINT, "audit_logs", type_="foreignkey")
    op.create_foreign_key(_CONSTRAINT, "audit_logs", "stores", ["store_id"], ["id"])
