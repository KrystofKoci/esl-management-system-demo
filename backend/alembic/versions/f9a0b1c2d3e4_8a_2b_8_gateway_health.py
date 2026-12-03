"""8A-2B-8: gateway health, incidenty a řízený reconnect — stavové sloupce a indexy

Jen schéma. Žádný příkaz na hardware, žádná operace ani incident se nezakládá.

gateways (app/models/hardware.py) — stav vyhodnocování health JEDNÉ gateway (poslední pozorování a čítače
okna; surová pozorování se neukládají):
  health_fail_streak / health_ok_streak INT NOT NULL DEFAULT 0, health_ok_since TIMESTAMPTZ,
  health_window_started_at TIMESTAMPTZ, health_window_ok / health_window_fail INT NOT NULL DEFAULT 0,
  health_latency_ms INT, health_source VARCHAR(24), health_reason VARCHAR(64)
hardware_circuits.probe_readonly BOOLEAN NOT NULL DEFAULT false — circuit otevřený odmítnutím přihlašovacích
  údajů se zkouší read-only dotazem, ne reálnou operací.
Částečné indexy (zdůvodnění: dotazy 8A-2B-8, DEVELOPMENT/ESL-HARDWARE.md):
  ix_hardware_operations_deadline          (deadline_at) čekající operace s termínem — včasná expirace i za OPEN circuitem
  ix_hardware_operations_failed_finished   (finished_at) WHERE status = 'FAILED' — okno pro DEVICE_FAILURE_SURGE
  ix_gateways_health_attention             (health_status) WHERE health_status IN ('OFFLINE', 'DEGRADED')
  ix_gateways_heartbeat_due                (last_heartbeat_at NULLS FIRST) WHERE lifecycle_status = 'ACTIVE' — dávka probe

Zámky: ADD COLUMN s konstantním defaultem / nullable = jen změna katalogu (krátký ACCESS EXCLUSIVE na gateways a
hardware_circuits; lock_timeout není nastaven, NF-5). Indexy CONCURRENTLY, CHECK NOT VALID + VALIDATE v autocommit
bloku — migrace proto není atomická, každý krok je idempotentní.

Downgrade: sloupce, indexy a CHECK zmizí; health_status / health_changed_at / last_seen_at (sloupce z 8A-2B-1)
a historie gateway_health_transitions zůstávají, jak jsou.

Revision ID: f9a0b1c2d3e4
Revises: e8f9a0b1c2d3
Create Date: 2026-10-08
"""
import sqlalchemy as sa
from alembic import op

revision = "f9a0b1c2d3e4"
down_revision = "e8f9a0b1c2d3"
branch_labels = None
depends_on = None

GATEWAY_COLUMNS = (
    ("health_fail_streak", "INTEGER NOT NULL DEFAULT 0"), ("health_ok_streak", "INTEGER NOT NULL DEFAULT 0"),
    ("health_ok_since", "TIMESTAMPTZ"), ("health_window_started_at", "TIMESTAMPTZ"),
    ("health_window_ok", "INTEGER NOT NULL DEFAULT 0"), ("health_window_fail", "INTEGER NOT NULL DEFAULT 0"),
    ("health_latency_ms", "INTEGER"), ("health_source", "VARCHAR(24)"), ("health_reason", "VARCHAR(64)"),
)
CHECK = ("gateways", "ck_gateways_health_counters",
         "CHECK (health_fail_streak >= 0 AND health_ok_streak >= 0 AND health_window_ok >= 0 AND health_window_fail >= 0)")
INDEXES = (
    ("ix_hardware_operations_deadline",
     "ON hardware_operations (deadline_at) WHERE deadline_at IS NOT NULL "
     "AND status IN ('QUEUED', 'RETRY_WAIT', 'WAITING_CONNECTIVITY')"),
    ("ix_hardware_operations_failed_finished", "ON hardware_operations (finished_at) WHERE status = 'FAILED'"),
    ("ix_gateways_health_attention", "ON gateways (health_status) WHERE health_status IN ('OFFLINE', 'DEGRADED')"),
    ("ix_gateways_heartbeat_due", "ON gateways (last_heartbeat_at NULLS FIRST) WHERE lifecycle_status = 'ACTIVE'"),
)


def upgrade() -> None:
    for name, definition in GATEWAY_COLUMNS:
        op.execute(f"ALTER TABLE gateways ADD COLUMN IF NOT EXISTS {name} {definition}")
    op.execute("ALTER TABLE hardware_circuits ADD COLUMN IF NOT EXISTS probe_readonly BOOLEAN NOT NULL DEFAULT false")
    with op.get_context().autocommit_block():
        conn = op.get_bind()
        for name, definition in INDEXES:
            invalid = conn.execute(sa.text(
                "SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid WHERE c.relname = :n AND NOT i.indisvalid"),
                {"n": name}).scalar()
            if invalid:
                conn.execute(sa.text(f'DROP INDEX CONCURRENTLY IF EXISTS "{name}"'))
            conn.execute(sa.text(f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {name} {definition}"))
        table, name, definition = CHECK
        if conn.execute(sa.text("SELECT 1 FROM pg_constraint WHERE conname = :n"), {"n": name}).scalar() is None:
            conn.execute(sa.text(f"ALTER TABLE {table} ADD CONSTRAINT {name} {definition} NOT VALID"))
        # Selže, pokud existující řádky pravidlo porušují — nic se nemaže ani neopravuje.
        conn.execute(sa.text(f"ALTER TABLE {table} VALIDATE CONSTRAINT {name}"))


def downgrade() -> None:
    op.execute(f"ALTER TABLE {CHECK[0]} DROP CONSTRAINT IF EXISTS {CHECK[1]}")
    for name, _definition in INDEXES:
        op.execute(f'DROP INDEX IF EXISTS "{name}"')
    op.execute("ALTER TABLE hardware_circuits DROP COLUMN IF EXISTS probe_readonly")
    for name, _definition in reversed(GATEWAY_COLUMNS):
        op.execute(f"ALTER TABLE gateways DROP COLUMN IF EXISTS {name}")
