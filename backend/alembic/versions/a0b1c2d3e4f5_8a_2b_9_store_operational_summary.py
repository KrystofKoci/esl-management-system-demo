"""8A-2B-9: store_operational_summary — persisted projekce provozního stavu prodejny

Jen schéma: jedna NOVÁ tabulka (app/models/store_summary.py). Žádná existující tabulka se nemění, žádný index
na esl_devices / hardware_operations nepřibývá, nic se nebackfilluje — řádky založí první přepočet
(app/services/store_summary_service.py::recompute, beat každých STORE_SUMMARY_INTERVAL_SECONDS).

store_operational_summary:
  id UUID PK DEFAULT gen_random_uuid(), tenant_id UUID NOT NULL -> tenants ON DELETE CASCADE, store_id UUID NULL
  (store_id, tenant_id) -> stores (id, tenant_id) ON DELETE CASCADE   (metrika: smazání prodejny / tenantu odstraní
  i jejich souhrn — nic jiného než odvozená čísla v tabulce není)
  čítače INTEGER NOT NULL DEFAULT 0: device_* (14), gateways_* (4), open_incidents, waiting_connectivity_ops
  store_health VARCHAR(16) NOT NULL DEFAULT 'UNKNOWN' + CHECK, oldest_pending_at / last_confirmed_update_at TIMESTAMPTZ,
  computed_at TIMESTAMPTZ NOT NULL, compute_duration_ms INTEGER NOT NULL DEFAULT 0
  fillfactor 70 (každý přepočet přepíše všechny řádky — HOT update bez zápisu do indexů)
Index:
  uq_store_operational_summary_tenant_store UNIQUE (tenant_id, store_id) NULLS NOT DISTINCT
    — jeden řádek na prodejnu a nejvýš jeden řádek "zařízení bez prodejny" (store_id NULL) na tenant;
      cíl ON CONFLICT přepočtu a jediný index, přes který API čte (tenant -> jeho prodejny).

Zámky: CREATE TABLE nové tabulky; krátký SHARE ROW EXCLUSIVE na stores a tenants kvůli cizím klíčům
(lock_timeout není nastaven, NF-5). Migrace je atomická (jedna transakce).

Downgrade: DROP TABLE store_operational_summary — nic jiného se nemění, žádná jiná tabulka na ni neodkazuje.

Revision ID: a0b1c2d3e4f5
Revises: f9a0b1c2d3e4
Create Date: 2026-10-09
"""
from alembic import op

revision = "a0b1c2d3e4f5"
down_revision = "f9a0b1c2d3e4"
branch_labels = None
depends_on = None

COUNTERS = (
    "device_total", "device_in_sync", "device_pending", "device_unconfirmed", "device_drift", "device_failed",
    "device_backoff", "device_unreachable", "device_low_battery", "device_offline", "device_online", "device_error",
    "device_out_of_sync", "device_pending_update",
    "gateways_total", "gateways_online", "gateways_degraded", "gateways_offline",
)


def upgrade() -> None:
    counters = "".join(f"    {name} INTEGER NOT NULL DEFAULT 0,\n" for name in COUNTERS)
    op.execute(f"""
CREATE TABLE store_operational_summary (
    id UUID NOT NULL DEFAULT gen_random_uuid(),
    tenant_id UUID NOT NULL,
    store_id UUID,
{counters}    store_health VARCHAR(16) NOT NULL DEFAULT 'UNKNOWN',
    oldest_pending_at TIMESTAMPTZ,
    last_confirmed_update_at TIMESTAMPTZ,
    open_incidents INTEGER NOT NULL DEFAULT 0,
    waiting_connectivity_ops INTEGER NOT NULL DEFAULT 0,
    computed_at TIMESTAMPTZ NOT NULL,
    compute_duration_ms INTEGER NOT NULL DEFAULT 0,
    CONSTRAINT store_operational_summary_pkey PRIMARY KEY (id),
    CONSTRAINT fk_store_operational_summary_tenant FOREIGN KEY (tenant_id) REFERENCES tenants (id) ON DELETE CASCADE,
    CONSTRAINT fk_store_operational_summary_store_tenant FOREIGN KEY (store_id, tenant_id)
        REFERENCES stores (id, tenant_id) ON DELETE CASCADE,
    CONSTRAINT ck_store_operational_summary_store_health
        CHECK (store_health IN ('UNKNOWN', 'ONLINE', 'DEGRADED', 'OFFLINE'))
) WITH (fillfactor = 70)""")
    op.execute("CREATE UNIQUE INDEX uq_store_operational_summary_tenant_store "
               "ON store_operational_summary (tenant_id, store_id) NULLS NOT DISTINCT")


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS store_operational_summary")
