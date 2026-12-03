"""PERF-2D: indexy audit historie (keyset) a vyhledávání produktů (pg_trgm)

Nedestruktivní (jen CREATE EXTENSION IF NOT EXISTS + CREATE INDEX). Indexy odvozené z PŘESNÝCH tvarů
dotazů (PERF-2D EXPLAIN ANALYZE, viz perf-results/perf2d-*):

1. ix_audit_logs_tenant_timestamp_id — audit_logs (tenant_id, timestamp, id).
   GET /api/audit/page (keyset `(timestamp, id) < cursor ORDER BY timestamp DESC, id DESC`) i offset
   GET /api/audit: cena stránky nezávisí na hloubce historie (dřív scan celého tenantu + sort).
2. ix_audit_logs_tenant_action_timestamp — audit_logs (tenant_id, action, timestamp, id).
   Filtr akce (dropdown v UI) — i vzácná akce vrací první stránku bez průchodu celou historií tenantu.
3. ix_audit_logs_tenant_entity_timestamp — audit_logs (tenant_id, entity_type, entity_id, timestamp).
   Filtr entity v auditu + timeline zařízení (timeline_service: tenant + ESLDevice + entity_id) —
   dřív čtení celé audit historie tenantu při každém otevření detailu ESL.
4. pg_trgm + ix_products_{name,ean,sku}_trgm — GIN (gin_trgm_ops). GET /api/products?q= je substring
   ILIKE nad name/ean/sku (sémantika beze změny) — bez trigramů vždy Seq Scan celého katalogu.
   ERP import mění jen base_price (neindexovaný sloupec -> HOT update, GIN se neaktualizuje).
5. ix_products_tenant_name — products (tenant_id, name, id): výchozí seznam katalogu (ORDER BY name, id
   LIMIT n) bez řazení celého katalogu tenantu.

Indexy se zakládají CONCURRENTLY (autocommit blok; alembic/env.py drží SESSION-level advisory lock) —
žádný dlouhý zámek zápisů na velkých tabulkách (audit_logs je append-heavy). Nevalidní zbytek po
přerušeném CONCURRENTLY buildu se před novým pokusem odstraní. Downgrade indexy odstraní (CONCURRENTLY);
extenzi pg_trgm ponechá (její ponechání nic nemění a může ji používat i jiný objekt).

Redundantní po této migraci (NEODSTRAŇUJÍ se automaticky — viz PERF-2D report, plán odstranění):
ix_audit_logs_tenant_id (prefix 1.), ix_products_tenant_id (prefix 5.).

Revision ID: e2f3a4b5c6d7
Revises: d1e2f3a4b5c6
Create Date: 2026-09-29
"""
import sqlalchemy as sa
from alembic import op

revision = "e2f3a4b5c6d7"
down_revision = "d1e2f3a4b5c6"
branch_labels = None
depends_on = None

INDEXES = (
    ("ix_audit_logs_tenant_timestamp_id",
     "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_audit_logs_tenant_timestamp_id ON audit_logs "
     "(tenant_id, timestamp, id)"),
    ("ix_audit_logs_tenant_action_timestamp",
     "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_audit_logs_tenant_action_timestamp ON audit_logs "
     "(tenant_id, action, timestamp, id)"),
    ("ix_audit_logs_tenant_entity_timestamp",
     "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_audit_logs_tenant_entity_timestamp ON audit_logs "
     "(tenant_id, entity_type, entity_id, timestamp)"),
    ("ix_products_name_trgm",
     "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_products_name_trgm ON products USING gin (name gin_trgm_ops)"),
    ("ix_products_ean_trgm",
     "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_products_ean_trgm ON products USING gin (ean gin_trgm_ops)"),
    ("ix_products_sku_trgm",
     "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_products_sku_trgm ON products USING gin (sku gin_trgm_ops)"),
    ("ix_products_tenant_name",
     "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_products_tenant_name ON products (tenant_id, name, id)"),
)


def _drop_invalid(conn, name: str) -> None:
    invalid = conn.execute(sa.text(
        "SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
        "WHERE c.relname = :n AND NOT i.indisvalid"), {"n": name}).scalar()
    if invalid:
        conn.execute(sa.text(f'DROP INDEX CONCURRENTLY IF EXISTS "{name}"'))


def upgrade() -> None:
    # pg_trgm je "trusted" extenze (PostgreSQL 13+), součást oficiálního postgres image (contrib).
    op.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm")
    with op.get_context().autocommit_block():
        conn = op.get_bind()
        for name, ddl in INDEXES:
            _drop_invalid(conn, name)
            conn.execute(sa.text(ddl))


def downgrade() -> None:
    with op.get_context().autocommit_block():
        conn = op.get_bind()
        for name, _ddl in INDEXES:
            conn.execute(sa.text(f'DROP INDEX CONCURRENTLY IF EXISTS "{name}"'))
