"""8A-2B-11B: zákonné náležitosti cenovky — historie prodejní ceny, konfigurace tenantu, údaje produktu

Revision ID: a7b8c9d0e1f3
Revises: f6a7b8c9d0e2

1) selling_price_history — APPEND-ONLY historie efektivní prodejní ceny pro (tenant, prodejna, produkt). Zapisuje ji
   výhradně pricing vrstva (pricing_service.record_effective_prices) při změně výsledné ceny. UPDATE řádku odmítá
   trigger. Bez backfillu: historie platí od nasazení. Index pro „nejnižší cena v okně 30 dní před datem“.
2) tenant_price_compliance — náležitosti se zapínají NA TENANT (enabled, výchozí false), zdroj referenční ceny
   (PLATFORM / ERP), časové pásmo tenantu a konfigurace kategorií. Tenant bez řádku = vypnuto.
3) products — kategorie, čisté množství balení a jednotka, vážené zboží (cena za jednotku), původ, třída jakosti,
   odrůda, rychle se kazící zboží, zařazení do prodeje, referenční cena z ERP. Vše volitelné; existující řádky se
   nemění (price_per_unit má konstantní výchozí hodnotu — bez přepisu tabulky).
4) esl_devices.price_compliance_issues — bitová maska výjimek cenovky (1 = chybí podklad pro oznámení slevy,
   2 = chybí údaj pro jednotkovou cenu, 4 = chybí povinný údaj o původu / jakosti). Konstantní výchozí hodnota 0.
5) store_operational_summary — tři čítače těchto výjimek.
6) pos_prices — volitelná jednotková a referenční cena z pokladny; pos_price_differences — informační druhy rozdílu
   UNIT_PRICE a REFERENCE_PRICE.

7) auditaction += PRICE_COMPLIANCE_UPDATED (změna konfigurace náležitostí tenantu).

Downgrade: zruší nové tabulky (včetně historie ceny), trigger, sloupce a vrátí původní CHECK. Otevřené rozdíly
nových druhů se před vrácením CHECK smažou. Hodnota ENUM zůstává.
"""
from alembic import op

revision = "a7b8c9d0e1f3"
down_revision = "f6a7b8c9d0e2"
branch_labels = None
depends_on = None

STATEMENTS = (
    # --- 1) historie prodejní ceny -------------------------------------------------------------------------
    """CREATE TABLE selling_price_history (
         id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
         tenant_id UUID NOT NULL CONSTRAINT fk_selling_price_history_tenant REFERENCES tenants (id) ON DELETE CASCADE,
         store_id UUID NOT NULL,
         product_id UUID NOT NULL,
         price NUMERIC(12, 2) NOT NULL,
         currency VARCHAR(3),
         valid_from TIMESTAMPTZ NOT NULL,
         source VARCHAR(16) NOT NULL,
         is_promo BOOLEAN NOT NULL DEFAULT false,
         promo_ref UUID,
         origin VARCHAR(8) NOT NULL DEFAULT 'LIVE',
         recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
         CONSTRAINT ck_selling_price_history_price CHECK (price > 0),
         CONSTRAINT ck_selling_price_history_source CHECK (source IN ('BASE', 'ERP', 'MANUAL', 'CAMPAIGN')),
         CONSTRAINT ck_selling_price_history_origin CHECK (origin IN ('LIVE', 'DEMO')))""",
    # „Poslední řádek dvojice“ i „řádky v okně před datem“ jedním průchodem indexu, bez čtení tabulky.
    """CREATE INDEX ix_selling_price_history_pair_valid
         ON selling_price_history (tenant_id, store_id, product_id, valid_from DESC) INCLUDE (price, is_promo)""",
    "CREATE INDEX ix_selling_price_history_valid_brin ON selling_price_history USING brin (valid_from)",
    """CREATE FUNCTION selling_price_history_append_only() RETURNS trigger LANGUAGE plpgsql AS $fn$
BEGIN
    RAISE EXCEPTION 'selling_price_history je append-only: existující záznam nelze měnit';
END
$fn$""",
    """CREATE TRIGGER trg_selling_price_history_append_only
         BEFORE UPDATE ON selling_price_history
         FOR EACH ROW EXECUTE FUNCTION selling_price_history_append_only()""",
    # --- 2) konfigurace náležitostí na tenant ---------------------------------------------------------------
    """CREATE TABLE tenant_price_compliance (
         tenant_id UUID PRIMARY KEY CONSTRAINT fk_tenant_price_compliance_tenant REFERENCES tenants (id) ON DELETE CASCADE,
         enabled BOOLEAN NOT NULL DEFAULT false,
         reference_source VARCHAR(16) NOT NULL DEFAULT 'PLATFORM',
         timezone VARCHAR(64),
         config JSONB NOT NULL DEFAULT '{}'::jsonb,
         updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
         CONSTRAINT ck_tenant_price_compliance_source CHECK (reference_source IN ('PLATFORM', 'ERP')))""",
    # --- 3) údaje produktu ----------------------------------------------------------------------------------
    """ALTER TABLE products
         ADD COLUMN category VARCHAR(100),
         ADD COLUMN package_quantity NUMERIC(12, 3),
         ADD COLUMN package_unit VARCHAR(8),
         ADD COLUMN price_per_unit BOOLEAN NOT NULL DEFAULT false,
         ADD COLUMN country_of_origin VARCHAR(100),
         ADD COLUMN quality_class VARCHAR(50),
         ADD COLUMN variety VARCHAR(100),
         ADD COLUMN perishable BOOLEAN,
         ADD COLUMN listed_at TIMESTAMPTZ,
         ADD COLUMN erp_reference_price_30d NUMERIC(12, 2),
         ADD CONSTRAINT ck_products_package_unit
             CHECK (package_unit IS NULL OR package_unit IN ('g', 'kg', 'ml', 'l', 'm', 'ks')),
         ADD CONSTRAINT ck_products_package_quantity CHECK (package_quantity IS NULL OR package_quantity > 0)""",
    # --- 4) výjimky cenovky na zařízení ---------------------------------------------------------------------
    "ALTER TABLE esl_devices ADD COLUMN price_compliance_issues SMALLINT NOT NULL DEFAULT 0",
    """CREATE INDEX ix_esl_devices_price_compliance_issues ON esl_devices (tenant_id, store_id)
         WHERE price_compliance_issues <> 0""",
    # --- 5) čítače souhrnu prodejny -------------------------------------------------------------------------
    """ALTER TABLE store_operational_summary
         ADD COLUMN device_reference_missing INTEGER NOT NULL DEFAULT 0,
         ADD COLUMN device_unit_price_missing INTEGER NOT NULL DEFAULT 0,
         ADD COLUMN device_produce_info_missing INTEGER NOT NULL DEFAULT 0""",
    # --- 6) volitelná pole pokladny -------------------------------------------------------------------------
    "ALTER TABLE pos_prices ADD COLUMN unit_price NUMERIC(12, 2), ADD COLUMN reference_price_30d NUMERIC(12, 2)",
    "ALTER TABLE pos_price_differences DROP CONSTRAINT ck_pos_price_differences_kind",
    """ALTER TABLE pos_price_differences ADD CONSTRAINT ck_pos_price_differences_kind
         CHECK (kind IN ('PRICE_PARITY', 'SHELF_POS', 'UNIT_PRICE', 'REFERENCE_PRICE'))""",
)

DOWNGRADE = (
    "DELETE FROM pos_price_differences WHERE kind IN ('UNIT_PRICE', 'REFERENCE_PRICE')",
    "ALTER TABLE pos_price_differences DROP CONSTRAINT ck_pos_price_differences_kind",
    """ALTER TABLE pos_price_differences ADD CONSTRAINT ck_pos_price_differences_kind
         CHECK (kind IN ('PRICE_PARITY', 'SHELF_POS'))""",
    "ALTER TABLE pos_prices DROP COLUMN reference_price_30d, DROP COLUMN unit_price",
    """ALTER TABLE store_operational_summary
         DROP COLUMN device_produce_info_missing, DROP COLUMN device_unit_price_missing,
         DROP COLUMN device_reference_missing""",
    "DROP INDEX ix_esl_devices_price_compliance_issues",
    "ALTER TABLE esl_devices DROP COLUMN price_compliance_issues",
    """ALTER TABLE products
         DROP CONSTRAINT ck_products_package_quantity, DROP CONSTRAINT ck_products_package_unit,
         DROP COLUMN erp_reference_price_30d, DROP COLUMN listed_at, DROP COLUMN perishable, DROP COLUMN variety,
         DROP COLUMN quality_class, DROP COLUMN country_of_origin, DROP COLUMN price_per_unit, DROP COLUMN package_unit,
         DROP COLUMN package_quantity, DROP COLUMN category""",
    "DROP TABLE tenant_price_compliance",
    "DROP TABLE selling_price_history",
    "DROP FUNCTION selling_price_history_append_only()",
)


def upgrade() -> None:
    # Nová akce auditu (nativní ENUM): přidává se, v této transakci se nepoužívá. Downgrade ji ponechává —
    # PostgreSQL hodnotu z ENUM odebrat neumí a nepoužitá hodnota neškodí (stejně jako f5a6b7c8d9e0).
    op.execute("ALTER TYPE auditaction ADD VALUE IF NOT EXISTS 'PRICE_COMPLIANCE_UPDATED'")
    conn = op.get_bind()
    for statement in STATEMENTS:
        conn.exec_driver_sql(statement)


def downgrade() -> None:
    conn = op.get_bind()
    for statement in DOWNGRADE:
        conn.exec_driver_sql(statement)
