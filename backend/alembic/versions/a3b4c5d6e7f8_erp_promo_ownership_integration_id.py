"""ERP-PROMO-OWNERSHIP-1: Promotion.integration_id (cross-integration ownership)

`_persist_feed` (promotion_sync.py) dosud matchovalo/deaktivovalo existující
`Promotion` řádky pouze podle `tenant_id` — sync KTERÉKOLIV integrace téhož
tenantu (např. MOCK/CSV s prázdným promotion feedem) tak mohl tiše deaktivovat
nebo přepsat promoci vlastněnou JINOU integrací (REST). Tato migrace přidává
`integration_id` (nullable FK na `integrations.id`, `ON DELETE SET NULL`) a
best-effort backfill z existujících `PROMOTION_CREATED` audit záznamů.

Backfill je záměrně konzervativní — NIKDY nehádá:
  - `entity_id` (Promotion.id) i `details->>'integration_id'` musí být validní
    UUID tvar (regex), jinak se řádek do backfillu vůbec nezahrne (žádný
    `::uuid` cast nad nevalidním textem, který by shodil celou migraci).
  - Pokud má jeden `entity_id` VÍCE `PROMOTION_CREATED` záznamů s RŮZNÝMI
    `integration_id` hodnotami (nejednoznačnost), `HAVING COUNT(DISTINCT ...) = 1`
    ho z backfillu vyřadí — zůstává `NULL` (legacy/unowned).
  - Cílová integrace musí existovat a musí patřit STEJNÉMU tenantu jako
    Promotion (`p.tenant_id = i.tenant_id`), jinak se řádek nepřepíše.
  - Backfill se aplikuje jen na `integration_id IS NULL` (idempotentní, i kdyby
    se migrace nějak spustila znovu).
Cokoliv, co těmto podmínkám nevyhoví, zůstává `NULL` — legacy/unowned podle
zadání ("Nikdy ownership nehádej").

Revision ID: a3b4c5d6e7f8
Revises: f5a6b7c8d9e0
Create Date: 2026-09-25
"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision = "a3b4c5d6e7f8"
down_revision = "f5a6b7c8d9e0"
branch_labels = None
depends_on = None


# Sdíleno s `backend/tests/test_promotion_sync.py` (načteno přes importlib ze
# souboru, ne dotovaný import — revize modulu nemá být importovatelná jako
# balíček), aby test ověřoval PŘESNĚ tuhle SQL, ne její přepsanou kopii.
BACKFILL_SQL = """
WITH created_events AS (
    SELECT
        entity_id,
        details->>'integration_id' AS raw_integration_id
    FROM audit_logs
    WHERE action = 'PROMOTION_CREATED'
      AND entity_type = 'Promotion'
      AND entity_id ~ '^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$'
      AND details->>'integration_id' ~ '^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$'
),
unambiguous AS (
    SELECT
        entity_id::uuid AS promotion_id,
        MIN(raw_integration_id)::uuid AS integration_id
    FROM created_events
    GROUP BY entity_id
    HAVING COUNT(DISTINCT raw_integration_id) = 1
)
UPDATE promotions p
SET integration_id = u.integration_id
FROM unambiguous u
JOIN integrations i ON i.id = u.integration_id
WHERE p.id = u.promotion_id
  AND p.integration_id IS NULL
  AND p.tenant_id = i.tenant_id
"""


def upgrade() -> None:
    op.add_column("promotions", sa.Column("integration_id", postgresql.UUID(as_uuid=True), nullable=True))
    op.create_index("ix_promotions_integration_id", "promotions", ["integration_id"])
    op.create_foreign_key(
        "fk_promotions_integration_id_integrations", "promotions", "integrations",
        ["integration_id"], ["id"], ondelete="SET NULL",
    )
    op.execute(sa.text(BACKFILL_SQL))


def downgrade() -> None:
    op.drop_constraint("fk_promotions_integration_id_integrations", "promotions", type_="foreignkey")
    op.drop_index("ix_promotions_integration_id", table_name="promotions")
    op.drop_column("promotions", "integration_id")
