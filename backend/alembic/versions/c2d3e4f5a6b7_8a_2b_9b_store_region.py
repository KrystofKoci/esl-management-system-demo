"""8A-2B-9B: stores.region — volitelný region prodejny pro seskupení dashboardu

Město (`stores.city`, VARCHAR(120) NOT NULL DEFAULT '') už existuje; přibývá jen region:
  stores.region VARCHAR(120) NULL          (NULL nebo '' = „Nezařazeno“)
  ix_stores_tenant_region (tenant_id, region)   — filtr seznamu prodejen podle regionu

Hierarchie se nevymýšlí: skutečné dělení dodá Demo Retail (8A-3). Nic se nebackfilluje (demo tenant plní
scripts/seed_demo_regions.py). ADD COLUMN bez defaultu je jen změna katalogu; index nad `stores` (stovky až
tisíce řádků) vzniká v transakci migrace — u opravdu velkých tabulek se indexy vytvářejí CONCURRENTLY mimo
transakci (DEVELOPMENT/DECISIONS.md), tady to potřeba není.

Downgrade: zruší index a sloupec (hodnoty regionu se ztratí).

Revision ID: c2d3e4f5a6b7
Revises: b1c2d3e4f5a6
Create Date: 2026-10-10
"""
from alembic import op

revision = "c2d3e4f5a6b7"
down_revision = "b1c2d3e4f5a6"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("ALTER TABLE stores ADD COLUMN region VARCHAR(120)")
    op.execute("CREATE INDEX ix_stores_tenant_region ON stores (tenant_id, region)")


def downgrade() -> None:
    op.execute("DROP INDEX ix_stores_tenant_region")
    op.execute("ALTER TABLE stores DROP COLUMN region")
