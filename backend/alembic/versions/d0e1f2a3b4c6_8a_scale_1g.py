"""8A-SCALE-1G: inkrementální periodické úlohy, retence provozních dat

Revision ID: d0e1f2a3b4c6
Revises: c9d0e1f2a3b5

  periodic_task_cursors     nová tabulka: watermark a kurzor rolujícího průchodu periodických úloh (jen čas a klíč)
  tenant_data_retention     nová tabulka: lhůty retence provozních dat tenantu (JSON; chybějící řádek = výchozí lhůty)
  products / promotions /   trigger: updated_at se nastaví při KAŽDÉ změně řádku, i přímým SQL (ERP sync, nástroje) —
  promotion_campaigns       detekce změn periodických úloh na něj spoléhá; hodnotu nastavenou aplikací ponechá
  promotion_campaign_items  trigger: změna položky / prodejny kampaně posune updated_at kampaně
  / _stores
  indexy                    detekce změn (promotions: updated_at, starts_at, ends_at; products: updated_at), zařízení
                            podle produktu, rolující průchod zařízení s akcí (nahrazuje ix_esl_devices_applied_promo_true),
                            nezpracované plánované ceny, splatné RETRYING / nepřevzaté QUEUED položky, cizí klíče
                            render_id (mazání renderů), stáří renderů / jobů / přechodů zdraví brány / notifikací

Bez přepisu tabulek (nové tabulky, triggery a indexy). Downgrade vše odstraní a vrátí původní index applied_promo.
"""
from alembic import op

revision = "d0e1f2a3b4c6"
down_revision = "c9d0e1f2a3b5"
branch_labels = None
depends_on = None

_TOUCHED = ("products", "promotions", "promotion_campaigns")
_CAMPAIGN_CHILDREN = ("promotion_campaign_items", "promotion_campaign_stores")
_INDEXES = (
    ("ix_promotions_tenant_updated_at", "promotions (tenant_id, updated_at)"),
    ("ix_promotions_tenant_starts_at", "promotions (tenant_id, starts_at)"),
    ("ix_promotions_tenant_ends_at", "promotions (tenant_id, ends_at)"),
    ("ix_products_tenant_updated_at", "products (tenant_id, updated_at)"),
    ("ix_esl_devices_tenant_assigned_product", "esl_devices (tenant_id, assigned_product_id) "
                                               "WHERE assigned_product_id IS NOT NULL"),
    ("ix_esl_devices_applied_promo_sweep", "esl_devices (tenant_id, id) WHERE applied_promo"),
    ("ix_product_prices_pending", "product_prices (effective_from) WHERE NOT is_applied"),
    ("ix_esl_update_job_items_retrying_due", "esl_update_job_items ((COALESCE(next_retry_at, updated_at))) "
                                             "WHERE status = 'RETRYING'"),
    ("ix_esl_update_job_items_unclaimed", "esl_update_job_items (updated_at) "
                                          "WHERE status = 'QUEUED' AND claimed_until IS NULL"),
    ("ix_hardware_operations_render_id", "hardware_operations (render_id) WHERE render_id IS NOT NULL"),
    ("ix_esl_update_job_items_render_id", "esl_update_job_items (render_id) WHERE render_id IS NOT NULL"),
    ("ix_esl_renders_tenant_created_at", "esl_renders (tenant_id, created_at)"),
    ("ix_esl_update_jobs_tenant_created_at", "esl_update_jobs (tenant_id, created_at)"),
    ("ix_gateway_health_transitions_tenant_observed", "gateway_health_transitions (tenant_id, observed_at)"),
    ("ix_notification_deliveries_created_at", "notification_deliveries (created_at)"),
)


def upgrade() -> None:
    op.execute("""CREATE TABLE periodic_task_cursors (
                    name VARCHAR(160) PRIMARY KEY,
                    watermark TIMESTAMP WITH TIME ZONE NULL,
                    sweep_key VARCHAR(80) NULL,
                    sweep_completed_at TIMESTAMP WITH TIME ZONE NULL,
                    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now())""")
    op.execute("""CREATE TABLE tenant_data_retention (
                    tenant_id UUID PRIMARY KEY REFERENCES tenants(id) ON DELETE CASCADE,
                    config JSONB NOT NULL DEFAULT '{}'::jsonb,
                    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now())""")
    op.execute("""CREATE FUNCTION esl_touch_updated_at() RETURNS trigger LANGUAGE plpgsql AS $$
                  BEGIN
                    IF NEW.updated_at IS NOT DISTINCT FROM OLD.updated_at THEN
                      NEW.updated_at := now();
                    END IF;
                    RETURN NEW;
                  END $$""")
    for table in _TOUCHED:
        op.execute(f"""CREATE TRIGGER trg_{table}_touch_updated_at BEFORE UPDATE ON {table}
                       FOR EACH ROW WHEN (OLD.* IS DISTINCT FROM NEW.*) EXECUTE FUNCTION esl_touch_updated_at()""")
    op.execute("""CREATE FUNCTION esl_touch_campaign() RETURNS trigger LANGUAGE plpgsql AS $$
                  BEGIN
                    UPDATE promotion_campaigns SET updated_at = now()
                    WHERE id = COALESCE(NEW.campaign_id, OLD.campaign_id) AND updated_at < now();
                    RETURN NULL;
                  END $$""")
    for table in _CAMPAIGN_CHILDREN:
        op.execute(f"""CREATE TRIGGER trg_{table}_touch_campaign AFTER INSERT OR UPDATE OR DELETE ON {table}
                       FOR EACH ROW EXECUTE FUNCTION esl_touch_campaign()""")
    op.execute("DROP INDEX IF EXISTS ix_esl_devices_applied_promo_true")
    for name, definition in _INDEXES:
        op.execute(f"CREATE INDEX {name} ON {definition}")
    # ADR 8A-SCALE-1G/5: místo na stránce pro HOT update zařízení (stav doručení, telemetrie) — bez zápisu do 14 indexů.
    # Platí pro nově zapsané stránky; existující se přeskupí postupně (žádné přepsání tabulky v migraci).
    op.execute("ALTER TABLE esl_devices SET (fillfactor = 85)")


def downgrade() -> None:
    op.execute("ALTER TABLE esl_devices RESET (fillfactor)")
    for name, _definition in reversed(_INDEXES):
        op.execute(f"DROP INDEX IF EXISTS {name}")
    op.execute("CREATE INDEX ix_esl_devices_applied_promo_true ON esl_devices (tenant_id) WHERE applied_promo = true")
    for table in _CAMPAIGN_CHILDREN:
        op.execute(f"DROP TRIGGER IF EXISTS trg_{table}_touch_campaign ON {table}")
    op.execute("DROP FUNCTION IF EXISTS esl_touch_campaign()")
    for table in _TOUCHED:
        op.execute(f"DROP TRIGGER IF EXISTS trg_{table}_touch_updated_at ON {table}")
    op.execute("DROP FUNCTION IF EXISTS esl_touch_updated_at()")
    op.execute("DROP TABLE IF EXISTS tenant_data_retention")
    op.execute("DROP TABLE IF EXISTS periodic_task_cursors")
