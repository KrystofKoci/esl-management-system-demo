"""8A-2B-1: integrita tenant/store + doménový základ hardware vrstvy

Jen schéma a integrita — žádné runtime chování, žádný backfill, žádné mazání dat.

Nové tabulky (prázdné): esl_device_models, esl_provider_connections, gateways,
gateway_health_transitions (viz app/models/hardware.py).

esl_devices:
  - nové nullable sloupce (provider_connection_id, gateway_id, last_seen_gateway_id, device_model_id,
    external_device_id, capability_overrides, retired_at, replaced_by_device_id) — stávající řádky NULL,
  - UNIQUE(id, tenant_id) jako cíl tenant-aware composite FK,
  - composite FK (store_id, tenant_id) -> stores(id, tenant_id): DB pojistka pod 8A-1B,
  - tenant(-store)-aware FK na connection / gateway / náhradní zařízení + FK na katalog modelů,
  - částečný UNIQUE(provider_connection_id, hardware_id) pro ne-vyřazená zařízení s connection.
    Globální uq_esl_devices_hardware_id se NEODSTRAŇUJE (stávající zařízení mají connection NULL).

NEVALIDNÍ DATA SE NEMAŽOU. Pokud existuje zařízení s prodejnou jiného tenantu, upgrade selže
v prechecku dřív, než cokoliv změní; úklid je vždy samostatná, vědomá operace mimo migraci.

Zámky (esl_devices je velká, zapisovaná tabulka):
  - ADD COLUMN (nullable, bez defaultu) a ADD CONSTRAINT ... UNIQUE USING INDEX: krátký ACCESS EXCLUSIVE,
    jen změna katalogu, bez přepisu tabulky,
  - indexy CONCURRENTLY (SHARE UPDATE EXCLUSIVE, zápisy běží dál) — vzor z PERF-2A (d1e2f3a4b5c6),
  - FK/CHECK: ADD ... NOT VALID (krátký zámek bez skenu; FK = SHARE ROW EXCLUSIVE na obou tabulkách,
    CHECK = ACCESS EXCLUSIVE) a zvlášť VALIDATE CONSTRAINT (SHARE UPDATE EXCLUSIVE, sken bez blokování zápisů).
Druhá fáze běží v autocommit bloku (CONCURRENTLY nejde v transakci; NOT VALID a VALIDATE musí být
v oddělených transakcích, jinak by se silnější zámek držel přes celý sken). Migrace proto NENÍ
atomická — každý krok je idempotentní, takže přerušený upgrade lze bezpečně spustit znovu.

Downgrade odstraní nové sloupce i tabulky včetně jejich obsahu.

Revision ID: a4b5c6d7e8f9
Revises: f3a4b5c6d7e8
Create Date: 2026-10-04
"""
import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "a4b5c6d7e8f9"
down_revision = "f3a4b5c6d7e8"
branch_labels = None
depends_on = None

UUID = postgresql.UUID(as_uuid=True)

DEVICE_COLUMNS = (
    ("provider_connection_id", "uuid"),
    ("gateway_id", "uuid"),
    ("last_seen_gateway_id", "uuid"),
    ("device_model_id", "uuid"),
    ("external_device_id", "varchar(255)"),
    ("capability_overrides", "jsonb"),
    ("retired_at", "timestamptz"),
    ("replaced_by_device_id", "uuid"),
)

DEVICE_UNIQUE = "uq_esl_devices_id_tenant_id"

DEVICE_INDEXES = (
    (DEVICE_UNIQUE,
     f"CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS {DEVICE_UNIQUE} ON esl_devices (id, tenant_id)"),
    ("uq_esl_devices_provider_connection_hardware_id",
     "CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS uq_esl_devices_provider_connection_hardware_id ON esl_devices "
     "(provider_connection_id, hardware_id) WHERE provider_connection_id IS NOT NULL AND retired_at IS NULL"),
    ("ix_esl_devices_gateway_id",
     "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_esl_devices_gateway_id ON esl_devices (gateway_id) "
     "WHERE gateway_id IS NOT NULL"),
    ("ix_esl_devices_last_seen_gateway_id",
     "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_esl_devices_last_seen_gateway_id ON esl_devices (last_seen_gateway_id) "
     "WHERE last_seen_gateway_id IS NOT NULL"),
    ("ix_esl_devices_device_model_id",
     "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_esl_devices_device_model_id ON esl_devices (device_model_id) "
     "WHERE device_model_id IS NOT NULL"),
    ("ix_esl_devices_replaced_by_device_id",
     "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_esl_devices_replaced_by_device_id ON esl_devices (replaced_by_device_id) "
     "WHERE replaced_by_device_id IS NOT NULL"),
)

# Pořadí je závazné: fk_esl_devices_replaced_by_tenant potřebuje UNIQUE(id, tenant_id) výše.
DEVICE_CONSTRAINTS = (
    ("fk_esl_devices_store_tenant",
     "FOREIGN KEY (store_id, tenant_id) REFERENCES stores (id, tenant_id)"),
    ("fk_esl_devices_provider_connection_tenant",
     "FOREIGN KEY (provider_connection_id, tenant_id) REFERENCES esl_provider_connections (id, tenant_id)"),
    ("fk_esl_devices_gateway_tenant_store",
     "FOREIGN KEY (gateway_id, tenant_id, store_id) REFERENCES gateways (id, tenant_id, store_id)"),
    ("fk_esl_devices_last_seen_gateway_tenant_store",
     "FOREIGN KEY (last_seen_gateway_id, tenant_id, store_id) REFERENCES gateways (id, tenant_id, store_id)"),
    ("fk_esl_devices_replaced_by_tenant",
     "FOREIGN KEY (replaced_by_device_id, tenant_id) REFERENCES esl_devices (id, tenant_id)"),
    ("fk_esl_devices_device_model",
     "FOREIGN KEY (device_model_id) REFERENCES esl_device_models (id)"),
    ("ck_esl_devices_gateway_requires_store",
     "CHECK (gateway_id IS NULL OR store_id IS NOT NULL)"),
    ("ck_esl_devices_last_seen_gateway_requires_store",
     "CHECK (last_seen_gateway_id IS NULL OR store_id IS NOT NULL)"),
    ("ck_esl_devices_replaced_by_not_self",
     "CHECK (replaced_by_device_id IS NULL OR replaced_by_device_id <> id)"),
)

HEALTH = "('UNKNOWN', 'ONLINE', 'DEGRADED', 'OFFLINE')"


def _precheck_device_store_tenant(conn) -> None:
    bad = conn.execute(sa.text(
        "SELECT count(*) FROM esl_devices d JOIN stores s ON s.id = d.store_id WHERE d.tenant_id <> s.tenant_id"
    )).scalar()
    if bad:
        raise RuntimeError(
            f"8A-2B-1 precheck: {bad} řádků esl_devices odkazuje na prodejnu JINÉHO tenantu "
            "(esl_devices.tenant_id <> stores.tenant_id). Migrace data nemaže ani neopravuje — "
            "nekonzistentní řádky je nutné nejdřív vědomě vyřešit (po záloze) a upgrade spustit znovu."
        )


def _has_constraint(conn, name: str) -> bool:
    return bool(conn.execute(sa.text(
        "SELECT 1 FROM pg_constraint WHERE conname = :n AND conrelid = 'esl_devices'::regclass"), {"n": name}).scalar())


def _drop_invalid(conn, name: str) -> None:
    invalid = conn.execute(sa.text(
        "SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
        "WHERE c.relname = :n AND NOT i.indisvalid"), {"n": name}).scalar()
    if invalid:
        conn.execute(sa.text(f'DROP INDEX CONCURRENTLY IF EXISTS "{name}"'))


def _timestamps() -> tuple:
    return (
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
    )


def _create_tables(existing: set[str]) -> None:
    if "esl_device_models" not in existing:
        op.create_table(
            "esl_device_models",
            sa.Column("id", UUID, primary_key=True),
            sa.Column("adapter_key", sa.String(50), nullable=False),
            sa.Column("external_model_code", sa.String(100), nullable=False),
            sa.Column("name", sa.String(255), nullable=False),
            sa.Column("protocol_family", sa.String(50), nullable=True),
            sa.Column("display_width", sa.Integer(), nullable=False),
            sa.Column("display_height", sa.Integer(), nullable=False),
            sa.Column("dpi", sa.Integer(), nullable=True),
            sa.Column("color_palette", postgresql.JSONB(), nullable=False),
            sa.Column("max_pages", sa.Integer(), nullable=False),
            sa.Column("render_format", sa.String(32), nullable=False),
            sa.Column("capabilities", postgresql.JSONB(), nullable=False),
            sa.Column("capability_schema_version", sa.Integer(), nullable=False),
            *_timestamps(),
            sa.UniqueConstraint("adapter_key", "external_model_code", name="uq_esl_device_models_adapter_key_external_model_code"),
            sa.CheckConstraint("display_width > 0 AND display_height > 0", name="ck_esl_device_models_display_positive"),
            sa.CheckConstraint("max_pages >= 1", name="ck_esl_device_models_max_pages_positive"),
        )

    if "esl_provider_connections" not in existing:
        op.create_table(
            "esl_provider_connections",
            sa.Column("id", UUID, primary_key=True),
            sa.Column("tenant_id", UUID, sa.ForeignKey("tenants.id"), nullable=False),
            sa.Column("store_id", UUID, nullable=True),
            sa.Column("name", sa.String(255), nullable=False),
            sa.Column("adapter_key", sa.String(50), nullable=False),
            sa.Column("connection_mode", sa.String(32), nullable=False),
            sa.Column("endpoint", sa.String(500), nullable=True),
            sa.Column("config", postgresql.JSONB(), nullable=False),
            sa.Column("credential_ref", sa.String(255), nullable=True),
            sa.Column("admin_state", sa.String(16), nullable=False),
            sa.Column("required_confirmation_level", sa.String(32), nullable=True),
            sa.Column("limits", postgresql.JSONB(), nullable=False),
            sa.Column("circuit_state", sa.String(16), nullable=False),
            sa.Column("circuit_reason", sa.String(255), nullable=True),
            sa.Column("circuit_opened_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("next_probe_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("last_ok_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("last_error_class", sa.String(64), nullable=True),
            *_timestamps(),
            sa.UniqueConstraint("id", "tenant_id", name="uq_esl_provider_connections_id_tenant_id"),
            sa.UniqueConstraint("tenant_id", "name", name="uq_esl_provider_connections_tenant_id_name"),
            sa.ForeignKeyConstraint(
                ["store_id", "tenant_id"], ["stores.id", "stores.tenant_id"],
                name="fk_esl_provider_connections_store_tenant",
            ),
            sa.CheckConstraint(
                "connection_mode IN ('VENDOR_CLOUD', 'LOCAL_GATEWAY_API', 'LOCAL_SDK', 'EDGE_CONNECTOR', 'SIMULATED')",
                name="ck_esl_provider_connections_connection_mode",
            ),
            sa.CheckConstraint("admin_state IN ('ENABLED', 'DISABLED')", name="ck_esl_provider_connections_admin_state"),
            sa.CheckConstraint(
                "circuit_state IN ('CLOSED', 'OPEN', 'HALF_OPEN')", name="ck_esl_provider_connections_circuit_state",
            ),
        )
        op.create_index("ix_esl_provider_connections_tenant_id", "esl_provider_connections", ["tenant_id"])
        op.create_index("ix_esl_provider_connections_store_id", "esl_provider_connections", ["store_id"])

    if "gateways" not in existing:
        op.create_table(
            "gateways",
            sa.Column("id", UUID, primary_key=True),
            sa.Column("tenant_id", UUID, sa.ForeignKey("tenants.id"), nullable=False),
            sa.Column("store_id", UUID, nullable=False),
            sa.Column("provider_connection_id", UUID, nullable=False),
            sa.Column("name", sa.String(255), nullable=False),
            sa.Column("external_id", sa.String(255), nullable=True),
            sa.Column("serial_number", sa.String(100), nullable=True),
            sa.Column("kind", sa.String(32), nullable=False),
            sa.Column("model", sa.String(100), nullable=True),
            sa.Column("lifecycle_status", sa.String(16), nullable=False),
            sa.Column("health_status", sa.String(16), nullable=False),
            sa.Column("last_seen_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("last_heartbeat_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("lifecycle_changed_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("health_changed_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("firmware_version", sa.String(50), nullable=True),
            sa.Column("software_version", sa.String(50), nullable=True),
            sa.Column("reported_capabilities", postgresql.JSONB(), nullable=False),
            sa.Column("capabilities_reported_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("attributes", postgresql.JSONB(), nullable=False),
            sa.Column("reported_metrics", postgresql.JSONB(), nullable=False),
            sa.Column("enrolled_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("disabled_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("retired_at", sa.DateTime(timezone=True), nullable=True),
            *_timestamps(),
            sa.UniqueConstraint("id", "tenant_id", "store_id", name="uq_gateways_id_tenant_id_store_id"),
            sa.UniqueConstraint("store_id", "name", name="uq_gateways_store_id_name"),
            sa.ForeignKeyConstraint(
                ["store_id", "tenant_id"], ["stores.id", "stores.tenant_id"], name="fk_gateways_store_tenant",
            ),
            sa.ForeignKeyConstraint(
                ["provider_connection_id", "tenant_id"],
                ["esl_provider_connections.id", "esl_provider_connections.tenant_id"],
                name="fk_gateways_provider_connection_tenant",
            ),
            sa.CheckConstraint(
                "kind IN ('DEDICATED_GATEWAY', 'BASE_STATION', 'ACCESS_POINT', 'LOGICAL_CONTROLLER', 'VENDOR_MANAGED')",
                name="ck_gateways_kind",
            ),
            sa.CheckConstraint(
                "lifecycle_status IN ('PENDING', 'ENROLLED', 'ACTIVE', 'DISABLED', 'RETIRED')",
                name="ck_gateways_lifecycle_status",
            ),
            sa.CheckConstraint(f"health_status IN {HEALTH}", name="ck_gateways_health_status"),
        )
        op.create_index("ix_gateways_tenant_id", "gateways", ["tenant_id"])
        op.create_index("ix_gateways_provider_connection_id", "gateways", ["provider_connection_id"])

    if "gateway_health_transitions" not in existing:
        op.create_table(
            "gateway_health_transitions",
            sa.Column("id", UUID, primary_key=True),
            sa.Column("tenant_id", UUID, sa.ForeignKey("tenants.id"), nullable=False),
            sa.Column("gateway_id", UUID, nullable=False),
            sa.Column("store_id", UUID, nullable=False),
            sa.Column("from_status", sa.String(16), nullable=True),
            sa.Column("to_status", sa.String(16), nullable=False),
            sa.Column("observed_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("reason", sa.String(255), nullable=True),
            sa.Column("source", sa.String(32), nullable=True),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
            sa.ForeignKeyConstraint(
                ["gateway_id", "tenant_id", "store_id"], ["gateways.id", "gateways.tenant_id", "gateways.store_id"],
                name="fk_gateway_health_transitions_gateway_tenant_store",
            ),
            sa.CheckConstraint(
                f"from_status IS NULL OR from_status IN {HEALTH}", name="ck_gateway_health_transitions_from_status",
            ),
            sa.CheckConstraint(f"to_status IN {HEALTH}", name="ck_gateway_health_transitions_to_status"),
        )
        op.create_index("ix_gateway_health_transitions_tenant_id", "gateway_health_transitions", ["tenant_id"])
        op.create_index(
            "ix_gateway_health_transitions_gateway_observed_at", "gateway_health_transitions", ["gateway_id", "observed_at"],
        )


def upgrade() -> None:
    conn = op.get_bind()
    _precheck_device_store_tenant(conn)

    # --- Fáze 1 (transakční): nové tabulky + nullable sloupce ---
    _create_tables(set(sa.inspect(conn).get_table_names()))
    op.execute(
        "ALTER TABLE esl_devices "
        + ", ".join(f"ADD COLUMN IF NOT EXISTS {name} {sql_type}" for name, sql_type in DEVICE_COLUMNS)
    )

    # --- Fáze 2 (autocommit): indexy CONCURRENTLY, constrainty NOT VALID -> VALIDATE ---
    with op.get_context().autocommit_block():
        conn = op.get_bind()
        for name, ddl in DEVICE_INDEXES:
            _drop_invalid(conn, name)
            conn.execute(sa.text(ddl))
        if not _has_constraint(conn, DEVICE_UNIQUE):
            conn.execute(sa.text(
                f"ALTER TABLE esl_devices ADD CONSTRAINT {DEVICE_UNIQUE} UNIQUE USING INDEX {DEVICE_UNIQUE}"))
        for name, definition in DEVICE_CONSTRAINTS:
            if not _has_constraint(conn, name):
                conn.execute(sa.text(f"ALTER TABLE esl_devices ADD CONSTRAINT {name} {definition} NOT VALID"))
            # Selže, pokud existující řádky pravidlo porušují — nic se nemaže ani neopravuje.
            conn.execute(sa.text(f"ALTER TABLE esl_devices VALIDATE CONSTRAINT {name}"))


def downgrade() -> None:
    for name, _definition in reversed(DEVICE_CONSTRAINTS):
        op.execute(f"ALTER TABLE esl_devices DROP CONSTRAINT IF EXISTS {name}")
    op.execute(f"ALTER TABLE esl_devices DROP CONSTRAINT IF EXISTS {DEVICE_UNIQUE}")
    for name, _ddl in DEVICE_INDEXES:
        op.execute(f'DROP INDEX IF EXISTS "{name}"')
    op.execute(
        "ALTER TABLE esl_devices "
        + ", ".join(f"DROP COLUMN IF EXISTS {name}" for name, _sql_type in reversed(DEVICE_COLUMNS))
    )

    op.drop_table("gateway_health_transitions")
    op.drop_table("gateways")
    op.drop_table("esl_provider_connections")
    op.drop_table("esl_device_models")
