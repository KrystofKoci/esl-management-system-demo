"""8A-2B-11: režim prodejny (LIVE / SHADOW / PAUSED), porovnání s pokladnou, důkaz ceny na regálu, inbox callbacků

1) stores.dispatch_mode VARCHAR(16) NOT NULL DEFAULT 'LIVE' (+ dispatch_mode_changed_at, dispatch_catchup_pending).
   ADD COLUMN s konstantním defaultem je jen změna katalogu — všechny existující prodejny jsou po migraci LIVE,
   chování se nemění. Částečný index jen nad prodejnami mimo LIVE (dispatcher a cache režimů čtou jen ty).
2) store_operational_summary: dispatch_mode, price_mismatch_count, shelf_pos_mismatch_count,
   oldest_shelf_pos_mismatch_at.
3) Porovnání s pokladnou: pos_price_sources (zdroj na tenant), pos_price_imports, pos_prices (ceny pokladny
   s platností od), pos_comparison_runs (běhy), pos_price_differences (rozdíly; otevřený rozdíl je na klíč nejvýš jeden).
4) shelf_price_history — APPEND-ONLY důkaz „kdy cenovka ukazovala jakou cenu“. Zapisuje ho TRIGGER nad
   esl_devices při každé změně potvrzeného obsahu (confirmed_fingerprint / confirmation_level): cenu bere
   z RenderInput potvrzeného CANONICAL artefaktu. Nezávislé na GC artefaktů (řádek historie obraz nepotřebuje).
   UPDATE řádku historie odmítá druhý trigger. Počáteční stav (potvrzený obsah existujících zařízení) se
   doplní jedním INSERT ... SELECT (origin = BACKFILL); zařízení se tím nemění.
5) callback_inbox (durable inbox, unikátní (source, event_id)) + callback_inbox_rejections (jen čítač odmítnutých).
6) ix_rendered_artifacts_canonical_fingerprint — lookup artefaktu podle otisku obsahu (trigger, porovnání
   regál ↔ pokladna). rendered_artifacts může být velká -> CONCURRENTLY mimo transakci (DECISIONS D-60).

Downgrade: zruší triggery, funkce, nové tabulky, index a sloupce. Data nových tabulek (včetně cenové historie)
se ztratí; prodejny mimo LIVE se vrátí do původního chování (bez režimu = vše se odesílá).

Revision ID: d4e5f6a7b8c9
Revises: c2d3e4f5a6b7
Create Date: 2026-10-10
"""
import sqlalchemy as sa
from alembic import op

revision = "d4e5f6a7b8c9"
down_revision = "c2d3e4f5a6b7"
branch_labels = None
depends_on = None

ARTIFACT_INDEX = "ix_rendered_artifacts_canonical_fingerprint"
_PRICE = r"CASE WHEN (a.render_input->>'price') ~ '^[0-9]+(\.[0-9]+)?$' THEN CAST(a.render_input->>'price' AS numeric(12,2)) END"

STATEMENTS = (
    # --- 1) režim prodejny -------------------------------------------------------------------------------
    "ALTER TABLE stores ADD COLUMN dispatch_mode VARCHAR(16) NOT NULL DEFAULT 'LIVE'",
    "ALTER TABLE stores ADD COLUMN dispatch_mode_changed_at TIMESTAMPTZ",
    "ALTER TABLE stores ADD COLUMN dispatch_catchup_pending BOOLEAN NOT NULL DEFAULT false",
    "ALTER TABLE stores ADD CONSTRAINT ck_stores_dispatch_mode CHECK (dispatch_mode IN ('LIVE', 'SHADOW', 'PAUSED'))",
    "CREATE INDEX ix_stores_dispatch_mode_not_live ON stores (dispatch_mode) WHERE dispatch_mode <> 'LIVE'",
    "CREATE INDEX ix_stores_dispatch_catchup_pending ON stores (id) WHERE dispatch_catchup_pending",
    # --- 2) souhrn prodejny ------------------------------------------------------------------------------
    """ALTER TABLE store_operational_summary
         ADD COLUMN dispatch_mode VARCHAR(16) NOT NULL DEFAULT 'LIVE',
         ADD COLUMN price_mismatch_count INTEGER NOT NULL DEFAULT 0,
         ADD COLUMN shelf_pos_mismatch_count INTEGER NOT NULL DEFAULT 0,
         ADD COLUMN oldest_shelf_pos_mismatch_at TIMESTAMPTZ""",
    # --- 3) porovnání s pokladnou ------------------------------------------------------------------------
    """CREATE TABLE pos_price_sources (
         id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
         tenant_id UUID NOT NULL CONSTRAINT fk_pos_price_sources_tenant REFERENCES tenants (id) ON DELETE CASCADE,
         kind VARCHAR(16) NOT NULL,
         config JSONB NOT NULL DEFAULT '{}'::jsonb,
         is_active BOOLEAN NOT NULL DEFAULT true,
         last_synced_at TIMESTAMPTZ,
         created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
         updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
         CONSTRAINT uq_pos_price_sources_tenant UNIQUE (tenant_id),
         CONSTRAINT ck_pos_price_sources_kind CHECK (kind IN ('CSV', 'SIMULATED')))""",
    """CREATE TABLE pos_price_imports (
         id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
         tenant_id UUID NOT NULL CONSTRAINT fk_pos_price_imports_tenant REFERENCES tenants (id) ON DELETE CASCADE,
         source VARCHAR(16) NOT NULL,
         requested_by UUID CONSTRAINT fk_pos_price_imports_user REFERENCES users (id) ON DELETE SET NULL,
         created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
         rows_total INTEGER NOT NULL DEFAULT 0,
         rows_inserted INTEGER NOT NULL DEFAULT 0,
         rows_unchanged INTEGER NOT NULL DEFAULT 0,
         rows_rejected INTEGER NOT NULL DEFAULT 0,
         errors JSONB NOT NULL DEFAULT '[]'::jsonb)""",
    "CREATE INDEX ix_pos_price_imports_tenant_created ON pos_price_imports (tenant_id, created_at)",
    """CREATE TABLE pos_prices (
         id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
         tenant_id UUID NOT NULL CONSTRAINT fk_pos_prices_tenant REFERENCES tenants (id) ON DELETE CASCADE,
         store_id UUID NOT NULL,
         product_id UUID CONSTRAINT fk_pos_prices_product REFERENCES products (id) ON DELETE SET NULL,
         product_code VARCHAR(100) NOT NULL,
         price NUMERIC(12, 2) NOT NULL,
         currency VARCHAR(3) NOT NULL DEFAULT 'CZK',
         valid_from TIMESTAMPTZ NOT NULL,
         source VARCHAR(16) NOT NULL,
         import_id UUID,
         created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
         CONSTRAINT fk_pos_prices_store_tenant FOREIGN KEY (store_id, tenant_id) REFERENCES stores (id, tenant_id) ON DELETE CASCADE,
         CONSTRAINT ck_pos_prices_price CHECK (price >= 0))""",
    # Aktuální cena pokladny = nejnovější řádek s valid_from <= čas; unikátní klíč dělá import idempotentním.
    "CREATE UNIQUE INDEX uq_pos_prices_key ON pos_prices (tenant_id, store_id, product_code, valid_from)",
    "CREATE INDEX ix_pos_prices_created_brin ON pos_prices USING brin (created_at)",
    """CREATE TABLE pos_comparison_runs (
         id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
         tenant_id UUID NOT NULL CONSTRAINT fk_pos_comparison_runs_tenant REFERENCES tenants (id) ON DELETE CASCADE,
         origin VARCHAR(16) NOT NULL,
         requested_by UUID CONSTRAINT fk_pos_comparison_runs_user REFERENCES users (id) ON DELETE SET NULL,
         started_at TIMESTAMPTZ NOT NULL,
         finished_at TIMESTAMPTZ,
         status VARCHAR(16) NOT NULL DEFAULT 'RUNNING',
         stores_compared INTEGER NOT NULL DEFAULT 0,
         pairs_compared INTEGER NOT NULL DEFAULT 0,
         differences_open INTEGER NOT NULL DEFAULT 0,
         differences_new INTEGER NOT NULL DEFAULT 0,
         differences_resolved INTEGER NOT NULL DEFAULT 0,
         counts JSONB NOT NULL DEFAULT '{}'::jsonb,
         statements INTEGER NOT NULL DEFAULT 0,
         duration_ms INTEGER NOT NULL DEFAULT 0,
         error VARCHAR(500),
         CONSTRAINT ck_pos_comparison_runs_origin CHECK (origin IN ('SCHEDULED', 'MANUAL')),
         CONSTRAINT ck_pos_comparison_runs_status CHECK (status IN ('RUNNING', 'DONE', 'FAILED')))""",
    "CREATE INDEX ix_pos_comparison_runs_tenant_started ON pos_comparison_runs (tenant_id, started_at)",
    """CREATE TABLE pos_price_differences (
         id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
         tenant_id UUID NOT NULL CONSTRAINT fk_pos_price_differences_tenant REFERENCES tenants (id) ON DELETE CASCADE,
         store_id UUID NOT NULL,
         kind VARCHAR(16) NOT NULL,
         category VARCHAR(16) NOT NULL,
         product_id UUID,
         product_code VARCHAR(100) NOT NULL,
         device_id UUID,
         our_price NUMERIC(12, 2),
         pos_price NUMERIC(12, 2),
         shelf_price NUMERIC(12, 2),
         difference NUMERIC(12, 2),
         pos_valid_from TIMESTAMPTZ,
         mismatch_since TIMESTAMPTZ NOT NULL,
         first_run_id UUID NOT NULL,
         last_run_id UUID NOT NULL,
         detected_at TIMESTAMPTZ NOT NULL,
         last_seen_at TIMESTAMPTZ NOT NULL,
         resolved_at TIMESTAMPTZ,
         window_seconds INTEGER,
         CONSTRAINT fk_pos_price_differences_store_tenant FOREIGN KEY (store_id, tenant_id)
             REFERENCES stores (id, tenant_id) ON DELETE CASCADE,
         CONSTRAINT ck_pos_price_differences_kind CHECK (kind IN ('PRICE_PARITY', 'SHELF_POS')),
         CONSTRAINT ck_pos_price_differences_category CHECK (category IN ('DIFFERS', 'ONLY_OURS', 'ONLY_POS', 'ROUNDING')))""",
    # Nejvýš JEDEN otevřený rozdíl na (prodejna, druh, produkt, zařízení) — cíl upsertu běhu porovnání.
    """CREATE UNIQUE INDEX uq_pos_price_differences_open ON pos_price_differences
         (tenant_id, store_id, kind, product_code, device_id) NULLS NOT DISTINCT WHERE resolved_at IS NULL""",
    "CREATE INDEX ix_pos_price_differences_store ON pos_price_differences (tenant_id, store_id, kind, mismatch_since)",
    "CREATE INDEX ix_pos_price_differences_resolved ON pos_price_differences (resolved_at) WHERE resolved_at IS NOT NULL",
    # --- 4) důkaz ceny na regálu -------------------------------------------------------------------------
    """CREATE TABLE shelf_price_history (
         id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
         tenant_id UUID NOT NULL CONSTRAINT fk_shelf_price_history_tenant REFERENCES tenants (id) ON DELETE CASCADE,
         store_id UUID,
         device_id UUID NOT NULL,
         product_id UUID,
         displayed_price NUMERIC(12, 2),
         currency VARCHAR(3),
         confirmed_at TIMESTAMPTZ NOT NULL,
         content_fingerprint VARCHAR(64) NOT NULL,
         content_hash VARCHAR(64),
         confirmation_level VARCHAR(32) NOT NULL,
         price_source VARCHAR(16) NOT NULL,
         origin VARCHAR(16) NOT NULL DEFAULT 'CONFIRMATION',
         recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
         CONSTRAINT ck_shelf_price_history_price_source CHECK (price_source IN ('RENDER_INPUT', 'UNKNOWN')),
         CONSTRAINT ck_shelf_price_history_origin CHECK (origin IN ('CONFIRMATION', 'BACKFILL')))""",
    "CREATE INDEX ix_shelf_price_history_store_confirmed ON shelf_price_history (tenant_id, store_id, confirmed_at)",
    "CREATE INDEX ix_shelf_price_history_device_confirmed ON shelf_price_history (device_id, confirmed_at)",
    "CREATE INDEX ix_shelf_price_history_recorded_brin ON shelf_price_history USING brin (recorded_at)",
    f"""CREATE FUNCTION esl_record_shelf_price() RETURNS trigger LANGUAGE plpgsql AS $fn$
DECLARE
    v_artifact uuid;
    v_hash varchar(64);
    v_price numeric(12, 2);
    v_currency varchar(3);
    v_product uuid;
BEGIN
    SELECT a.id, a.content_hash, {_PRICE}, left(a.render_input->>'currency', 3)
      INTO v_artifact, v_hash, v_price, v_currency
      FROM rendered_artifacts a
     WHERE a.tenant_id = NEW.tenant_id AND a.kind = 'CANONICAL' AND a.content_fingerprint = NEW.confirmed_fingerprint
     ORDER BY a.created_at DESC
     LIMIT 1;
    IF v_artifact IS NOT NULL THEN
        SELECT r.product_id INTO v_product
          FROM esl_renders r
         WHERE r.esl_device_id = NEW.id AND r.canonical_artifact_id = v_artifact
         ORDER BY r.created_at DESC
         LIMIT 1;
    END IF;
    INSERT INTO shelf_price_history (tenant_id, store_id, device_id, product_id, displayed_price, currency, confirmed_at,
                                     content_fingerprint, content_hash, confirmation_level, price_source, origin)
    VALUES (NEW.tenant_id, NEW.store_id, NEW.id, COALESCE(v_product, NEW.assigned_product_id), v_price, v_currency,
            COALESCE(NEW.confirmed_at, now()), NEW.confirmed_fingerprint, v_hash, NEW.confirmation_level,
            CASE WHEN v_price IS NULL THEN 'UNKNOWN' ELSE 'RENDER_INPUT' END, 'CONFIRMATION');
    RETURN NULL;
END
$fn$""",
    # Jen SKUTEČNÁ změna potvrzeného obsahu nebo síly důkazu — opakovaný readback téhož obsahu (poll) řádek nezakládá.
    """CREATE TRIGGER trg_esl_devices_shelf_price_update
         AFTER UPDATE OF confirmed_fingerprint, confirmation_level ON esl_devices
         FOR EACH ROW
         WHEN (NEW.confirmed_fingerprint IS NOT NULL
               AND (NEW.confirmed_fingerprint IS DISTINCT FROM OLD.confirmed_fingerprint
                    OR NEW.confirmation_level IS DISTINCT FROM OLD.confirmation_level))
         EXECUTE FUNCTION esl_record_shelf_price()""",
    """CREATE TRIGGER trg_esl_devices_shelf_price_insert
         AFTER INSERT ON esl_devices
         FOR EACH ROW WHEN (NEW.confirmed_fingerprint IS NOT NULL)
         EXECUTE FUNCTION esl_record_shelf_price()""",
    """CREATE FUNCTION shelf_price_history_append_only() RETURNS trigger LANGUAGE plpgsql AS $fn$
BEGIN
    RAISE EXCEPTION 'shelf_price_history je append-only: existující záznam nelze měnit';
END
$fn$""",
    """CREATE TRIGGER trg_shelf_price_history_append_only
         BEFORE UPDATE ON shelf_price_history
         FOR EACH ROW EXECUTE FUNCTION shelf_price_history_append_only()""",
    # Počáteční stav: co zařízení prokazatelně zobrazují v okamžiku migrace (hash join, bez smyčky; zařízení se nemění).
    f"""INSERT INTO shelf_price_history (tenant_id, store_id, device_id, product_id, displayed_price, currency, confirmed_at,
                                        content_fingerprint, content_hash, confirmation_level, price_source, origin)
        SELECT DISTINCT ON (d.id) d.tenant_id, d.store_id, d.id, d.assigned_product_id, {_PRICE},
               left(a.render_input->>'currency', 3), d.confirmed_at, d.confirmed_fingerprint, a.content_hash,
               d.confirmation_level, CASE WHEN {_PRICE} IS NULL THEN 'UNKNOWN' ELSE 'RENDER_INPUT' END, 'BACKFILL'
          FROM esl_devices d
          LEFT JOIN rendered_artifacts a
            ON a.tenant_id = d.tenant_id AND a.kind = 'CANONICAL' AND a.content_fingerprint = d.confirmed_fingerprint
         WHERE d.confirmed_fingerprint IS NOT NULL AND d.confirmed_at IS NOT NULL
         ORDER BY d.id, a.created_at DESC NULLS LAST""",
    # --- 5) inbox callbacků ------------------------------------------------------------------------------
    """CREATE TABLE callback_inbox (
         id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
         tenant_id UUID NOT NULL CONSTRAINT fk_callback_inbox_tenant REFERENCES tenants (id) ON DELETE CASCADE,
         source VARCHAR(64) NOT NULL,
         provider_connection_id UUID,
         event_id VARCHAR(128) NOT NULL,
         event_type VARCHAR(64),
         entity_key VARCHAR(160),
         sequence BIGINT,
         occurred_at TIMESTAMPTZ,
         received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
         status VARCHAR(16) NOT NULL DEFAULT 'RECEIVED',
         attempts INTEGER NOT NULL DEFAULT 0,
         next_attempt_at TIMESTAMPTZ,
         processed_at TIMESTAMPTZ,
         result VARCHAR(64),
         error VARCHAR(500),
         payload JSONB NOT NULL,
         body_sha256 VARCHAR(64) NOT NULL,
         CONSTRAINT fk_callback_inbox_provider_connection_tenant FOREIGN KEY (provider_connection_id, tenant_id)
             REFERENCES esl_provider_connections (id, tenant_id) ON DELETE CASCADE,
         CONSTRAINT ck_callback_inbox_status CHECK (status IN ('RECEIVED', 'PROCESSED', 'STALE', 'IGNORED', 'FAILED')))""",
    # Idempotence: stejná událost téhož zdroje se uloží právě jednou.
    "CREATE UNIQUE INDEX uq_callback_inbox_source_event ON callback_inbox (source, event_id)",
    "CREATE INDEX ix_callback_inbox_pending ON callback_inbox (received_at) WHERE status = 'RECEIVED'",
    # Pořadí: poslední APLIKOVANÁ událost entity (jen zpracované řádky).
    "CREATE INDEX ix_callback_inbox_applied ON callback_inbox (source, entity_key, sequence) WHERE status = 'PROCESSED'",
    "CREATE INDEX ix_callback_inbox_received_brin ON callback_inbox USING brin (received_at)",
    """CREATE TABLE callback_inbox_rejections (
         source VARCHAR(64) NOT NULL,
         reason VARCHAR(32) NOT NULL,
         day DATE NOT NULL,
         count BIGINT NOT NULL DEFAULT 0,
         last_at TIMESTAMPTZ NOT NULL,
         CONSTRAINT pk_callback_inbox_rejections PRIMARY KEY (source, reason, day))""",
)

DOWNGRADE = (
    "DROP TABLE callback_inbox_rejections",
    "DROP TABLE callback_inbox",
    "DROP TRIGGER trg_esl_devices_shelf_price_insert ON esl_devices",
    "DROP TRIGGER trg_esl_devices_shelf_price_update ON esl_devices",
    "DROP FUNCTION esl_record_shelf_price()",
    "DROP TABLE shelf_price_history",
    "DROP FUNCTION shelf_price_history_append_only()",
    "DROP TABLE pos_price_differences",
    "DROP TABLE pos_comparison_runs",
    "DROP TABLE pos_prices",
    "DROP TABLE pos_price_imports",
    "DROP TABLE pos_price_sources",
    """ALTER TABLE store_operational_summary
         DROP COLUMN oldest_shelf_pos_mismatch_at, DROP COLUMN shelf_pos_mismatch_count,
         DROP COLUMN price_mismatch_count, DROP COLUMN dispatch_mode""",
    "DROP INDEX ix_stores_dispatch_catchup_pending",
    "DROP INDEX ix_stores_dispatch_mode_not_live",
    "ALTER TABLE stores DROP CONSTRAINT ck_stores_dispatch_mode",
    "ALTER TABLE stores DROP COLUMN dispatch_catchup_pending",
    "ALTER TABLE stores DROP COLUMN dispatch_mode_changed_at",
    "ALTER TABLE stores DROP COLUMN dispatch_mode",
)


def _drop_invalid(conn, name: str) -> None:
    invalid = conn.execute(sa.text(
        "SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
        "WHERE c.relname = :n AND NOT i.indisvalid"), {"n": name}).scalar()
    if invalid:
        conn.execute(sa.text(f'DROP INDEX CONCURRENTLY IF EXISTS "{name}"'))


def upgrade() -> None:
    conn = op.get_bind()
    for statement in STATEMENTS:
        conn.exec_driver_sql(statement)
    with op.get_context().autocommit_block():
        conn = op.get_bind()
        _drop_invalid(conn, ARTIFACT_INDEX)
        conn.exec_driver_sql(
            f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {ARTIFACT_INDEX} ON rendered_artifacts "
            "(tenant_id, content_fingerprint) WHERE kind = 'CANONICAL'")


def downgrade() -> None:
    with op.get_context().autocommit_block():
        op.get_bind().exec_driver_sql(f"DROP INDEX CONCURRENTLY IF EXISTS {ARTIFACT_INDEX}")
    conn = op.get_bind()
    for statement in DOWNGRADE:
        conn.exec_driver_sql(statement)
