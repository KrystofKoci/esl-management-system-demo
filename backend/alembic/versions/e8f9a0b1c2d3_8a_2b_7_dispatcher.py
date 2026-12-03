"""8A-2B-7: dispatcher hardware operací — priorita, indexy výběru, trvalý circuit breaker

Jen schéma a odvoditelný backfill. Žádný příkaz na hardware, žádná operace se nezakládá ani neruší.

hardware_operations.priority SMALLINT NOT NULL DEFAULT 20 (app/hardware/dispatch.py::Priority).
  BACKFILL jen OTEVŘENÝCH operací (historie zůstává na výchozí hodnotě, dispatcher ji nečte) —
  stejným pravidlem jako `priority_for`: příkaz 10, FIRMWARE_UPDATE 40, SET_DISPLAY podle
  parameters->>'source' (MANUAL 10, *RECONCILIATION* 40, jinak 20).
Nové tabulky (app/models/hardware_dispatch.py):
  hardware_circuits          prázdná; řádek vzniká až prvním selháním rozsahu konektivity
  hardware_dispatcher_state  jediný řádek (id = 1) s kurzorem round-robinu
Nové částečné indexy nad hardware_operations (zdůvodnění: EXPLAIN v 8A-2B-7, DEVELOPMENT/ESL-HARDWARE.md):
  ix_hardware_operations_dispatch  (COALESCE(gateway_id, store_id, tenant_id), priority, next_attempt_at)
                                   jen čekající operace s termínem — kandidátní dotaz dispatcheru
  ix_hardware_operations_parked    (provider_connection_id, store_id, gateway_id, priority, created_at)
                                   jen WAITING_CONNECTIVITY bez termínu — zkouška a uvolňování po rozsahu

Zámky:
  - ADD COLUMN s KONSTANTNÍM defaultem: v PostgreSQL 11+ jen změna katalogu — krátký ACCESS EXCLUSIVE
    na hardware_operations (čeká za běžícími transakcemi; lock_timeout není nastaven, NF-5).
  - UPDATE backfillu: řádkové zámky jen na otevřených operacích (řádově aktivní fronta, ne historie).
  - CREATE TABLE: nové tabulky; FK berou krátký SHARE ROW EXCLUSIVE na referencovaných tabulkách.
  - indexy CONCURRENTLY (SHARE UPDATE EXCLUSIVE, zápisy běží dál); CHECK jako NOT VALID + VALIDATE.
Druhá fáze běží v autocommit bloku, migrace proto není atomická; každý krok je idempotentní.

Downgrade: operace zaparkované za otevřeným circuitem (WAITING_CONNECTIVITY bez termínu) dostanou
termín "teď", aby je převzala recovery z 8A-2B-6 (ta hledá jen operace s termínem); přehledové sloupce
`esl_provider_connections.circuit_*` se vrátí na CLOSED. Stav circuitů a kurzor se ztratí, operace ne.

Revision ID: e8f9a0b1c2d3
Revises: d7e8f9a0b1c2
Create Date: 2026-10-07
"""
import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "e8f9a0b1c2d3"
down_revision = "d7e8f9a0b1c2"
branch_labels = None
depends_on = None

UUID = postgresql.UUID(as_uuid=True)
TZ = sa.DateTime(timezone=True)

# Slovníky jsou zafixované k této revizi (migrace neimportuje aplikační kód).
OPEN = "('QUEUED', 'DISPATCHING', 'SUBMITTED', 'ACCEPTED', 'WAITING_CONNECTIVITY', 'RETRY_WAIT', 'VERIFY_REQUIRED')"
WAITING = "('QUEUED', 'RETRY_WAIT', 'VERIFY_REQUIRED', 'ACCEPTED', 'WAITING_CONNECTIVITY')"
ATTENTION = "state <> 'CLOSED' OR release_pending OR throttled_until IS NOT NULL OR ramp_until IS NOT NULL"

PRIORITY_CHECK = "ck_hardware_operations_priority"
INDEXES = (
    ("ix_hardware_operations_dispatch",
     "ON hardware_operations (COALESCE(gateway_id, store_id, tenant_id), priority, next_attempt_at) "
     f"WHERE next_attempt_at IS NOT NULL AND status IN {WAITING}"),
    ("ix_hardware_operations_parked",
     "ON hardware_operations (provider_connection_id, store_id, gateway_id, priority, created_at) "
     "WHERE status = 'WAITING_CONNECTIVITY' AND next_attempt_at IS NULL"),
)


def _has_constraint(conn, name: str) -> bool:
    return conn.execute(sa.text("SELECT 1 FROM pg_constraint WHERE conname = :name"), {"name": name}).scalar() is not None


def _drop_invalid_index(conn, name: str) -> None:
    invalid = conn.execute(sa.text(
        "SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
        "WHERE c.relname = :n AND NOT i.indisvalid"), {"n": name}).scalar()
    if invalid:
        conn.execute(sa.text(f'DROP INDEX CONCURRENTLY IF EXISTS "{name}"'))


def _create_tables(existing: set[str]) -> None:
    if "hardware_circuits" not in existing:
        op.create_table(
            "hardware_circuits",
            sa.Column("id", UUID, primary_key=True),
            sa.Column("tenant_id", UUID, sa.ForeignKey("tenants.id"), nullable=False),
            sa.Column("scope_type", sa.String(24), nullable=False),
            sa.Column("scope_key", sa.String(120), nullable=False),
            sa.Column("provider_connection_id", UUID, nullable=False),
            sa.Column("store_id", UUID, nullable=True),
            sa.Column("gateway_id", UUID, nullable=True),
            sa.Column("state", sa.String(16), nullable=False, server_default="CLOSED"),
            sa.Column("reason", sa.String(255), nullable=True),
            sa.Column("failure_count", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("window_started_at", TZ, nullable=True),
            sa.Column("opened_at", TZ, nullable=True),
            sa.Column("open_until", TZ, nullable=True),
            sa.Column("open_count", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("probe_operation_id", UUID, nullable=True),
            sa.Column("probe_expires_at", TZ, nullable=True),
            sa.Column("closed_at", TZ, nullable=True),
            sa.Column("ramp_until", TZ, nullable=True),
            sa.Column("release_pending", sa.Boolean(), nullable=False, server_default=sa.text("false")),
            sa.Column("throttled_until", TZ, nullable=True),
            sa.Column("throttle_level", sa.SmallInteger(), nullable=False, server_default="0"),
            sa.Column("last_failure_at", TZ, nullable=True),
            sa.Column("last_failure_code", sa.String(64), nullable=True),
            sa.Column("last_success_at", TZ, nullable=True),
            sa.Column("created_at", TZ, nullable=False, server_default=sa.text("now()")),
            sa.Column("updated_at", TZ, nullable=False, server_default=sa.text("now()")),
            sa.UniqueConstraint("scope_key", name="uq_hardware_circuits_scope_key"),
            sa.ForeignKeyConstraint(
                ["provider_connection_id", "tenant_id"],
                ["esl_provider_connections.id", "esl_provider_connections.tenant_id"],
                name="fk_hardware_circuits_provider_connection_tenant", ondelete="CASCADE",
            ),
            sa.ForeignKeyConstraint(
                ["store_id", "tenant_id"], ["stores.id", "stores.tenant_id"], name="fk_hardware_circuits_store_tenant",
                ondelete="CASCADE",
            ),
            sa.ForeignKeyConstraint(
                ["gateway_id", "tenant_id", "store_id"], ["gateways.id", "gateways.tenant_id", "gateways.store_id"],
                name="fk_hardware_circuits_gateway_tenant_store", ondelete="CASCADE",
            ),
            sa.CheckConstraint(
                "scope_type IN ('PROVIDER_CONNECTION', 'STORE', 'GATEWAY')", name="ck_hardware_circuits_scope_type",
            ),
            sa.CheckConstraint("state IN ('CLOSED', 'OPEN', 'HALF_OPEN')", name="ck_hardware_circuits_state"),
            sa.CheckConstraint(
                "(scope_type = 'PROVIDER_CONNECTION' AND store_id IS NULL AND gateway_id IS NULL) OR "
                "(scope_type = 'STORE' AND store_id IS NOT NULL AND gateway_id IS NULL) OR "
                "(scope_type = 'GATEWAY' AND store_id IS NOT NULL AND gateway_id IS NOT NULL)",
                name="ck_hardware_circuits_scope_shape",
            ),
            sa.CheckConstraint(
                "failure_count >= 0 AND open_count >= 0 AND throttle_level >= 0", name="ck_hardware_circuits_counters",
            ),
            sa.CheckConstraint("state <> 'OPEN' OR open_until IS NOT NULL", name="ck_hardware_circuits_open_until"),
        )
        op.create_index(
            "ix_hardware_circuits_attention", "hardware_circuits", ["state"], postgresql_where=sa.text(ATTENTION),
        )
    if "hardware_dispatcher_state" not in existing:
        op.create_table(
            "hardware_dispatcher_state",
            sa.Column("id", sa.SmallInteger(), primary_key=True),
            sa.Column("store_cursor", UUID, nullable=True),
            sa.Column("last_tick_at", TZ, nullable=True),
            sa.CheckConstraint("id = 1", name="ck_hardware_dispatcher_state_singleton"),
        )


def upgrade() -> None:
    conn = op.get_bind()

    # --- Fáze 1 (transakční): sloupec (jen změna katalogu), backfill otevřených operací, nové tabulky ---
    op.execute("ALTER TABLE hardware_operations ADD COLUMN IF NOT EXISTS priority SMALLINT NOT NULL DEFAULT 20")
    op.execute(
        "UPDATE hardware_operations SET priority = CASE "
        "WHEN kind = 'FIRMWARE_UPDATE' THEN 40 "
        "WHEN kind <> 'SET_DISPLAY' THEN 10 "
        "WHEN parameters->>'source' = 'MANUAL' THEN 10 "
        "WHEN parameters->>'source' LIKE '%RECONCILIATION%' THEN 40 "
        f"ELSE 20 END WHERE status IN {OPEN}"
    )
    _create_tables(set(sa.inspect(conn).get_table_names()))
    op.execute("INSERT INTO hardware_dispatcher_state (id) VALUES (1) ON CONFLICT (id) DO NOTHING")

    # --- Fáze 2 (autocommit): indexy CONCURRENTLY, CHECK NOT VALID -> VALIDATE ---
    with op.get_context().autocommit_block():
        conn = op.get_bind()
        for name, definition in INDEXES:
            _drop_invalid_index(conn, name)
            conn.execute(sa.text(f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {name} {definition}"))
        if not _has_constraint(conn, PRIORITY_CHECK):
            conn.execute(sa.text(
                f"ALTER TABLE hardware_operations ADD CONSTRAINT {PRIORITY_CHECK} "
                "CHECK (priority IN (10, 20, 30, 40)) NOT VALID"
            ))
        conn.execute(sa.text(f"ALTER TABLE hardware_operations VALIDATE CONSTRAINT {PRIORITY_CHECK}"))


def downgrade() -> None:
    # Zaparkované operace by recovery z 8A-2B-6 (hledá jen operace s termínem) nikdy nenašla.
    op.execute(
        "UPDATE hardware_operations SET next_attempt_at = now() "
        "WHERE status = 'WAITING_CONNECTIVITY' AND next_attempt_at IS NULL"
    )
    op.execute(
        "UPDATE esl_provider_connections SET circuit_state = 'CLOSED', circuit_reason = NULL, circuit_opened_at = NULL, "
        "next_probe_at = NULL WHERE circuit_state <> 'CLOSED'"
    )
    op.execute(f"ALTER TABLE hardware_operations DROP CONSTRAINT IF EXISTS {PRIORITY_CHECK}")
    for name, _definition in INDEXES:
        op.execute(f'DROP INDEX IF EXISTS "{name}"')
    op.execute("ALTER TABLE hardware_operations DROP COLUMN IF EXISTS priority")
    op.execute("DROP TABLE IF EXISTS hardware_dispatcher_state")
    op.execute("DROP TABLE IF EXISTS hardware_circuits")
