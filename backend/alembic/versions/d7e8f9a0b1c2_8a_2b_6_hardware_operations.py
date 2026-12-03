"""8A-2B-6: trvalé hardware operace, pokusy, lifecycle zařízení

Jen schéma. ŽÁDNÁ operace ani pokus se nezakládá, žádný příkaz na hardware — operace začnou vznikat
až novou fyzickou prací po nasazení kódu (viz app/hardware/operations.py).

Nové tabulky (prázdné): hardware_operations, hardware_operation_attempts (app/models/hardware_operation.py).

esl_devices.lifecycle_status VARCHAR(24) NOT NULL DEFAULT 'ACTIVE' (app/hardware/device_lifecycle.py).
  BACKFILL: existující zařízení dnes fungují jako provozní -> ACTIVE (konstantní default). Jediná
  odvoditelná výjimka je retired_at IS NOT NULL -> RETIRED (sloupec existuje od a4b5c6d7e8f9 a dosud
  ho nic nezapisuje). Nic dalšího se neodvozuje: ani ze status/sync_status, ani z přiřazení produktu.
esl_update_job_items.hardware_operation_id UUID NULL — existující položky zůstávají NULL.

Zámky:
  - CREATE TABLE: nové tabulky; FK na existující tabulky (tenants, stores, esl_devices, gateways,
    esl_provider_connections, esl_renders, users) berou při vzniku krátký SHARE ROW EXCLUSIVE na
    referencované tabulce (blokuje jen souběžné DDL a zápisy po dobu změny katalogu, žádný sken).
  - ADD COLUMN s KONSTANTNÍM defaultem / nullable: v PostgreSQL 11+ jen změna katalogu (bez přepisu
    tabulky) — krátký ACCESS EXCLUSIVE na esl_devices / esl_update_job_items. Čeká ve frontě za
    běžícími transakcemi a blokuje nové; lock_timeout není nastaven (NF-5, runbook pro produkci).
  - UPDATE ... WHERE retired_at IS NOT NULL: řádkové zámky jen na vyřazených zařízeních (dnes žádné).
  - index nad esl_update_job_items CONCURRENTLY (SHARE UPDATE EXCLUSIVE, zápisy běží dál),
  - CHECK / FK: ADD ... NOT VALID (krátký zámek bez skenu) a zvlášť VALIDATE CONSTRAINT
    (SHARE UPDATE EXCLUSIVE, sken bez blokování zápisů), každý ve vlastní transakci.
Druhá fáze běží v autocommit bloku, migrace proto není atomická; každý krok je idempotentní.

Downgrade odstraní odkaz z položek, lifecycle sloupec a obě tabulky včetně obsahu (historie operací
se ztratí; desired/confirmed stav displeje zůstává).

Revision ID: d7e8f9a0b1c2
Revises: c6d7e8f9a0b1
Create Date: 2026-10-05
"""
import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "d7e8f9a0b1c2"
down_revision = "c6d7e8f9a0b1"
branch_labels = None
depends_on = None

UUID = postgresql.UUID(as_uuid=True)
TZ = sa.DateTime(timezone=True)

# Slovníky jsou zafixované k této revizi (migrace neimportuje aplikační kód).
KINDS = "('SET_DISPLAY', 'PROVISION', 'DEPROVISION', 'IDENTIFY', 'FLASH_LED', 'FIRMWARE_UPDATE', 'CONFIGURE', 'RESET', 'VERIFY')"
STATE_KINDS = "('SET_DISPLAY', 'CONFIGURE')"
STATUSES = ("('QUEUED', 'DISPATCHING', 'SUBMITTED', 'ACCEPTED', 'CONFIRMED', 'WAITING_CONNECTIVITY', 'RETRY_WAIT', "
            "'VERIFY_REQUIRED', 'FAILED', 'CANCELLED', 'SUPERSEDED', 'EXPIRED')")
TERMINAL = "('CONFIRMED', 'FAILED', 'CANCELLED', 'SUPERSEDED', 'EXPIRED')"
OPEN = "('QUEUED', 'DISPATCHING', 'SUBMITTED', 'ACCEPTED', 'WAITING_CONNECTIVITY', 'RETRY_WAIT', 'VERIFY_REQUIRED')"
WAITING = "('QUEUED', 'RETRY_WAIT', 'VERIFY_REQUIRED', 'ACCEPTED', 'WAITING_CONNECTIVITY')"
FAILURES = ("('TRANSIENT_FAILURE', 'RATE_LIMITED', 'UNREACHABLE', 'UNKNOWN_OUTCOME', 'DEVICE_REJECTED', 'AUTH_FAILED', "
            "'PROVIDER_CONFIG_INVALID', 'CAPABILITY_MISMATCH', 'NOT_SUPPORTED', 'ADMIN_DISABLED', 'LIFECYCLE_BLOCKED', "
            "'CONTENT_MISMATCH', 'PAYLOAD_UNAVAILABLE', 'DEADLINE_EXCEEDED', 'INTERNAL_ERROR')")
OUTCOMES = ("('ACCEPTED', 'CONFIRMED', 'REJECTED_PERMANENT', 'REJECTED_TRANSIENT', 'UNREACHABLE', 'RATE_LIMITED', "
            "'AUTH_FAILED', 'UNKNOWN_OUTCOME')")
LEVELS = "('NONE', 'PROVIDER_ACCEPTED', 'GATEWAY_ACCEPTED', 'DEVICE_ACKNOWLEDGED', 'DISPLAY_CONFIRMED')"
LIFECYCLES = "('REGISTERED', 'PROVISIONING', 'ACTIVE', 'PROVISIONING_FAILED', 'SUSPENDED', 'DEPROVISIONING', 'RETIRED')"

ITEM_INDEX = "ix_esl_update_job_items_hardware_operation_id"

# (tabulka, název, definice) — existující tabulky: NOT VALID -> VALIDATE.
CONSTRAINTS = (
    ("esl_devices", "ck_esl_devices_lifecycle_status", f"CHECK (lifecycle_status IN {LIFECYCLES})"),
    ("esl_devices", "ck_esl_devices_retired_consistent",
     "CHECK ((lifecycle_status = 'RETIRED') = (retired_at IS NOT NULL))"),
    ("esl_update_job_items", "fk_esl_update_job_items_hardware_operation_tenant",
     "FOREIGN KEY (hardware_operation_id, tenant_id) REFERENCES hardware_operations (id, tenant_id)"),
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
    if "hardware_operations" not in existing:
        op.create_table(
            "hardware_operations",
            sa.Column("id", UUID, primary_key=True),
            sa.Column("tenant_id", UUID, sa.ForeignKey("tenants.id"), nullable=False),
            sa.Column("store_id", UUID, nullable=True),
            sa.Column("provider_connection_id", UUID, nullable=True),
            sa.Column("gateway_id", UUID, nullable=True),
            sa.Column("device_id", UUID, nullable=False),
            sa.Column("kind", sa.String(32), nullable=False),
            sa.Column("semantics_class", sa.String(16), nullable=False),
            sa.Column("status", sa.String(32), nullable=False),
            sa.Column("generation", sa.Integer(), nullable=False, server_default="1"),
            sa.Column("desired_version", sa.Integer(), nullable=True),
            sa.Column("desired_fingerprint", sa.String(64), nullable=True),
            sa.Column("render_id", UUID, sa.ForeignKey("esl_renders.id", name="fk_hardware_operations_render"), nullable=True),
            sa.Column("parameters", postgresql.JSONB(), nullable=False, server_default=sa.text("'{}'::jsonb")),
            sa.Column("idempotency_key", sa.String(80), nullable=False),
            sa.Column("provider_operation_id", sa.String(255), nullable=True),
            sa.Column("required_confirmation_level", sa.String(32), nullable=True),
            sa.Column("reached_confirmation_level", sa.String(32), nullable=False, server_default="NONE"),
            sa.Column("failure_class", sa.String(32), nullable=True),
            sa.Column("failure_code", sa.String(64), nullable=True),
            sa.Column("failure_message", sa.String(500), nullable=True),
            sa.Column("attempt_count", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("verify_count", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("attempt_seq", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("max_attempts", sa.Integer(), nullable=False, server_default="3"),
            sa.Column("next_attempt_at", TZ, nullable=True),
            sa.Column("deadline_at", TZ, nullable=True),
            sa.Column("lease_token", UUID, nullable=True),
            sa.Column("lease_owner", sa.String(128), nullable=True),
            sa.Column("lease_expires_at", TZ, nullable=True),
            sa.Column("created_by", UUID, sa.ForeignKey("users.id", name="fk_hardware_operations_created_by"), nullable=True),
            sa.Column("submitted_at", TZ, nullable=True),
            sa.Column("accepted_at", TZ, nullable=True),
            sa.Column("confirmed_at", TZ, nullable=True),
            sa.Column("finished_at", TZ, nullable=True),
            sa.Column("created_at", TZ, nullable=False, server_default=sa.text("now()")),
            sa.Column("updated_at", TZ, nullable=False, server_default=sa.text("now()")),
            sa.UniqueConstraint("id", "tenant_id", name="uq_hardware_operations_id_tenant_id"),
            sa.ForeignKeyConstraint(
                ["device_id", "tenant_id"], ["esl_devices.id", "esl_devices.tenant_id"],
                name="fk_hardware_operations_device_tenant",
            ),
            sa.ForeignKeyConstraint(
                ["store_id", "tenant_id"], ["stores.id", "stores.tenant_id"], name="fk_hardware_operations_store_tenant",
            ),
            sa.ForeignKeyConstraint(
                ["provider_connection_id", "tenant_id"],
                ["esl_provider_connections.id", "esl_provider_connections.tenant_id"],
                name="fk_hardware_operations_provider_connection_tenant",
            ),
            sa.ForeignKeyConstraint(
                ["gateway_id", "tenant_id", "store_id"], ["gateways.id", "gateways.tenant_id", "gateways.store_id"],
                name="fk_hardware_operations_gateway_tenant_store",
            ),
            sa.CheckConstraint(
                "gateway_id IS NULL OR store_id IS NOT NULL", name="ck_hardware_operations_gateway_requires_store",
            ),
            sa.CheckConstraint(f"kind IN {KINDS}", name="ck_hardware_operations_kind"),
            sa.CheckConstraint("semantics_class IN ('STATE', 'COMMAND')", name="ck_hardware_operations_semantics_class"),
            sa.CheckConstraint(
                f"(kind IN {STATE_KINDS}) = (semantics_class = 'STATE')", name="ck_hardware_operations_kind_semantics",
            ),
            sa.CheckConstraint(f"status IN {STATUSES}", name="ck_hardware_operations_status"),
            sa.CheckConstraint(
                f"failure_class IS NULL OR failure_class IN {FAILURES}", name="ck_hardware_operations_failure_class",
            ),
            sa.CheckConstraint(
                f"required_confirmation_level IS NULL OR required_confirmation_level IN {LEVELS}",
                name="ck_hardware_operations_required_confirmation_level",
            ),
            sa.CheckConstraint(
                f"reached_confirmation_level IN {LEVELS}", name="ck_hardware_operations_reached_confirmation_level",
            ),
            sa.CheckConstraint(
                "generation >= 1 AND attempt_count >= 0 AND verify_count >= 0 AND attempt_seq >= 0 AND max_attempts >= 1",
                name="ck_hardware_operations_counters",
            ),
            sa.CheckConstraint(
                "(lease_token IS NULL) = (lease_expires_at IS NULL)", name="ck_hardware_operations_lease_complete",
            ),
            sa.CheckConstraint(
                f"(status IN {TERMINAL}) = (finished_at IS NOT NULL)", name="ck_hardware_operations_terminal_finished",
            ),
            sa.CheckConstraint(
                "kind <> 'SET_DISPLAY' OR (desired_version IS NOT NULL AND desired_fingerprint IS NOT NULL)",
                name="ck_hardware_operations_set_display_target",
            ),
        )
        op.create_index(
            "uq_hardware_operations_open_set_display", "hardware_operations", ["device_id"], unique=True,
            postgresql_where=sa.text(f"kind = 'SET_DISPLAY' AND status IN {OPEN}"),
        )
        op.create_index(
            "ix_hardware_operations_due", "hardware_operations", ["next_attempt_at"],
            postgresql_where=sa.text(f"next_attempt_at IS NOT NULL AND status IN {WAITING}"),
        )
        op.create_index(
            "ix_hardware_operations_lease_expires_at", "hardware_operations", ["lease_expires_at"],
            postgresql_where=sa.text("lease_expires_at IS NOT NULL"),
        )
        op.create_index("ix_hardware_operations_device_created_at", "hardware_operations", ["device_id", "created_at"])
        op.create_index("ix_hardware_operations_tenant_created_at", "hardware_operations", ["tenant_id", "created_at"])

    if "hardware_operation_attempts" not in existing:
        op.create_table(
            "hardware_operation_attempts",
            sa.Column("id", UUID, primary_key=True),
            sa.Column("tenant_id", UUID, sa.ForeignKey("tenants.id"), nullable=False),
            sa.Column("operation_id", UUID, nullable=False),
            sa.Column("attempt_number", sa.Integer(), nullable=False),
            sa.Column("attempt_kind", sa.String(16), nullable=False),
            sa.Column("lease_token", UUID, nullable=False),
            sa.Column("started_at", TZ, nullable=False),
            sa.Column("send_boundary_at", TZ, nullable=True),
            sa.Column("finished_at", TZ, nullable=True),
            sa.Column("outcome_class", sa.String(32), nullable=True),
            sa.Column("confirmation_level", sa.String(32), nullable=False, server_default="NONE"),
            sa.Column("provider_operation_id", sa.String(255), nullable=True),
            sa.Column("failure_class", sa.String(32), nullable=True),
            sa.Column("error_code", sa.String(64), nullable=True),
            sa.Column("safe_message", sa.String(500), nullable=True),
            sa.Column("retry_after", sa.Float(), nullable=True),
            sa.Column("generation", sa.Integer(), nullable=False),
            sa.Column("desired_version", sa.Integer(), nullable=True),
            sa.Column("desired_fingerprint", sa.String(64), nullable=True),
            sa.Column("adapter_key", sa.String(50), nullable=True),
            sa.Column("provider_connection_id", UUID, nullable=True),
            sa.Column("store_id", UUID, nullable=True),
            sa.Column("gateway_id", UUID, nullable=True),
            sa.Column("gateway_serial_number", sa.String(100), nullable=True),
            sa.Column("gateway_external_id", sa.String(255), nullable=True),
            sa.Column("gateway_firmware_version", sa.String(50), nullable=True),
            sa.Column("created_at", TZ, nullable=False, server_default=sa.text("now()")),
            sa.UniqueConstraint("operation_id", "attempt_number", name="uq_hardware_operation_attempts_operation_number"),
            sa.ForeignKeyConstraint(
                ["operation_id", "tenant_id"], ["hardware_operations.id", "hardware_operations.tenant_id"],
                name="fk_hardware_operation_attempts_operation_tenant",
            ),
            sa.ForeignKeyConstraint(
                ["provider_connection_id", "tenant_id"],
                ["esl_provider_connections.id", "esl_provider_connections.tenant_id"],
                name="fk_hardware_operation_attempts_provider_connection_tenant",
            ),
            sa.ForeignKeyConstraint(
                ["gateway_id", "tenant_id", "store_id"], ["gateways.id", "gateways.tenant_id", "gateways.store_id"],
                name="fk_hardware_operation_attempts_gateway_tenant_store",
            ),
            sa.CheckConstraint(
                "gateway_id IS NULL OR store_id IS NOT NULL", name="ck_hardware_operation_attempts_gateway_requires_store",
            ),
            sa.CheckConstraint("attempt_number >= 1", name="ck_hardware_operation_attempts_number_positive"),
            sa.CheckConstraint("attempt_kind IN ('SUBMIT', 'QUERY')", name="ck_hardware_operation_attempts_kind"),
            sa.CheckConstraint(
                f"outcome_class IS NULL OR outcome_class IN {OUTCOMES}", name="ck_hardware_operation_attempts_outcome_class",
            ),
            sa.CheckConstraint(
                f"confirmation_level IN {LEVELS}", name="ck_hardware_operation_attempts_confirmation_level",
            ),
            sa.CheckConstraint(
                f"failure_class IS NULL OR failure_class IN {FAILURES}", name="ck_hardware_operation_attempts_failure_class",
            ),
        )


def upgrade() -> None:
    conn = op.get_bind()

    # --- Fáze 1 (transakční): nové tabulky + sloupce (jen změna katalogu) + odvoditelný backfill ---
    _create_tables(set(sa.inspect(conn).get_table_names()))
    op.execute("ALTER TABLE esl_devices ADD COLUMN IF NOT EXISTS lifecycle_status VARCHAR(24) NOT NULL DEFAULT 'ACTIVE'")
    op.execute(
        "UPDATE esl_devices SET lifecycle_status = 'RETIRED' "
        "WHERE retired_at IS NOT NULL AND lifecycle_status <> 'RETIRED'"
    )
    op.execute("ALTER TABLE esl_update_job_items ADD COLUMN IF NOT EXISTS hardware_operation_id UUID")

    # --- Fáze 2 (autocommit): index CONCURRENTLY, constrainty NOT VALID -> VALIDATE ---
    with op.get_context().autocommit_block():
        conn = op.get_bind()
        _drop_invalid_index(conn, ITEM_INDEX)
        conn.execute(sa.text(
            f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {ITEM_INDEX} ON esl_update_job_items (hardware_operation_id) "
            "WHERE hardware_operation_id IS NOT NULL"
        ))
        for table, name, definition in CONSTRAINTS:
            if not _has_constraint(conn, name):
                conn.execute(sa.text(f"ALTER TABLE {table} ADD CONSTRAINT {name} {definition} NOT VALID"))
            # Selže, pokud existující řádky pravidlo porušují — nic se nemaže ani neopravuje.
            conn.execute(sa.text(f"ALTER TABLE {table} VALIDATE CONSTRAINT {name}"))


def downgrade() -> None:
    for table, name, _definition in reversed(CONSTRAINTS):
        op.execute(f"ALTER TABLE {table} DROP CONSTRAINT IF EXISTS {name}")
    op.execute(f'DROP INDEX IF EXISTS "{ITEM_INDEX}"')
    op.execute("ALTER TABLE esl_update_job_items DROP COLUMN IF EXISTS hardware_operation_id")
    op.execute("ALTER TABLE esl_devices DROP COLUMN IF EXISTS lifecycle_status")
    op.drop_table("hardware_operation_attempts")
    op.drop_table("hardware_operations")
