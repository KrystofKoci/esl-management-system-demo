"""8A-2B-5: desired / confirmed stav displeje na esl_devices

Jen schéma. Žádný backfill, žádný příkaz na hardware.

esl_devices — nové sloupce (viz app/hardware/display_state.py):
  desired_fingerprint   VARCHAR(64) NULL
  desired_version       INTEGER NOT NULL DEFAULT 0
  desired_changed_at    TIMESTAMPTZ NULL
  confirmed_fingerprint VARCHAR(64) NULL
  confirmed_at          TIMESTAMPTZ NULL
  confirmation_level    VARCHAR(32) NOT NULL DEFAULT 'NONE'
  display_sync_state    VARCHAR(16) NOT NULL DEFAULT 'UNKNOWN'

EXISTUJÍCÍ ŘÁDKY dostanou NULL / 0 / NONE / UNKNOWN. Nic se neodvozuje:
  - z desired_price == actual_price ani ze sync_status = IN_SYNC (shoda ceny není shoda obsahu),
  - z applied_fingerprint (otisk obchodního rozhodnutí u PŘIJATÉ aktualizace — není to otisk obsahu
    ani potvrzení; jiný hashovací prostor než desired_fingerprint),
  - z esl_renders (uložený render nemusí být aktuální desired obsah a nic neříká o tom, co displej
    opravdu zobrazuje).
Zařízení se z UNKNOWN dostane běžným provozem: poll zapíše potvrzený otisk, aktualizace (nebo
no-send bootstrap `python -m app.ops_cli bootstrap-display-state`) zapíše desired otisk.

esl_provider_connections: CHECK na slovník required_confirmation_level (sloupec existuje od
a4b5c6d7e8f9, dosud bez omezení; NULL = DISPLAY_CONFIRMED). Upgrade selže, pokud v něm už je
neplatná hodnota — nic se neopravuje.

Zámky (esl_devices je velká, zapisovaná tabulka; vzor z a4b5c6d7e8f9):
  - ADD COLUMN: nullable sloupce a sloupce s KONSTANTNÍM defaultem jsou v PostgreSQL 11+ jen změna
    katalogu (žádný přepis tabulky) — krátký ACCESS EXCLUSIVE. Čeká ale ve frontě za běžícími
    transakcemi a blokuje nové; lock_timeout není nastaven (NF-5, runbook pro produkci).
  - CHECK: ADD ... NOT VALID (krátký ACCESS EXCLUSIVE bez skenu) a zvlášť VALIDATE CONSTRAINT
    (SHARE UPDATE EXCLUSIVE, sken bez blokování zápisů), každý ve vlastní transakci.
  - žádný index: nic v dnešním runtime podle nových sloupců nefiltruje (dotazy pro dispatcher a
    management-by-exception definují 2B-7 / 2B-9).
Druhá fáze běží v autocommit bloku, migrace proto není atomická; každý krok je idempotentní.

Downgrade odstraní constrainty a sloupce (stav displeje se ztratí; je odvoditelný provozem).

Revision ID: c6d7e8f9a0b1
Revises: b5c6d7e8f9a0
Create Date: 2026-10-05
"""
import sqlalchemy as sa
from alembic import op

revision = "c6d7e8f9a0b1"
down_revision = "b5c6d7e8f9a0"
branch_labels = None
depends_on = None

DEVICE_COLUMNS = (
    ("desired_fingerprint", "VARCHAR(64)"),
    ("desired_version", "INTEGER NOT NULL DEFAULT 0"),
    ("desired_changed_at", "TIMESTAMP WITH TIME ZONE"),
    ("confirmed_fingerprint", "VARCHAR(64)"),
    ("confirmed_at", "TIMESTAMP WITH TIME ZONE"),
    ("confirmation_level", "VARCHAR(32) NOT NULL DEFAULT 'NONE'"),
    ("display_sync_state", "VARCHAR(16) NOT NULL DEFAULT 'UNKNOWN'"),
)

LEVELS = "('NONE', 'PROVIDER_ACCEPTED', 'GATEWAY_ACCEPTED', 'DEVICE_ACKNOWLEDGED', 'DISPLAY_CONFIRMED')"
REQUIRABLE = "('PROVIDER_ACCEPTED', 'GATEWAY_ACCEPTED', 'DEVICE_ACKNOWLEDGED', 'DISPLAY_CONFIRMED')"
STATES = "('IN_SYNC', 'PENDING', 'UNCONFIRMED', 'DRIFT', 'FAILED', 'UNKNOWN')"
BOTH = "desired_fingerprint IS NOT NULL AND confirmed_fingerprint IS NOT NULL"

# (tabulka, název, definice)
CONSTRAINTS = (
    ("esl_devices", "ck_esl_devices_desired_version_non_negative", "CHECK (desired_version >= 0)"),
    ("esl_devices", "ck_esl_devices_confirmation_level", f"CHECK (confirmation_level IN {LEVELS})"),
    ("esl_devices", "ck_esl_devices_display_sync_state", f"CHECK (display_sync_state IN {STATES})"),
    ("esl_devices", "ck_esl_devices_in_sync_requires_matching_fingerprints",
     f"CHECK (display_sync_state <> 'IN_SYNC' OR ({BOTH} AND desired_fingerprint = confirmed_fingerprint))"),
    ("esl_devices", "ck_esl_devices_drift_requires_differing_fingerprints",
     f"CHECK (display_sync_state <> 'DRIFT' OR ({BOTH} AND desired_fingerprint <> confirmed_fingerprint))"),
    ("esl_devices", "ck_esl_devices_confirmed_evidence_complete",
     "CHECK ((confirmed_fingerprint IS NULL) = (confirmed_at IS NULL))"),
    ("esl_provider_connections", "ck_esl_provider_connections_required_confirmation_level",
     f"CHECK (required_confirmation_level IS NULL OR required_confirmation_level IN {REQUIRABLE})"),
)


def _has_constraint(conn, name: str) -> bool:
    return conn.execute(sa.text("SELECT 1 FROM pg_constraint WHERE conname = :name"), {"name": name}).scalar() is not None


def upgrade() -> None:
    # --- Fáze 1 (transakční): sloupce — jen změna katalogu ---
    op.execute(
        "ALTER TABLE esl_devices "
        + ", ".join(f"ADD COLUMN IF NOT EXISTS {name} {sql_type}" for name, sql_type in DEVICE_COLUMNS)
    )

    # --- Fáze 2 (autocommit): constrainty NOT VALID -> VALIDATE ---
    with op.get_context().autocommit_block():
        conn = op.get_bind()
        for table, name, definition in CONSTRAINTS:
            if not _has_constraint(conn, name):
                conn.execute(sa.text(f"ALTER TABLE {table} ADD CONSTRAINT {name} {definition} NOT VALID"))
            # Selže, pokud existující řádky pravidlo porušují — nic se nemaže ani neopravuje.
            conn.execute(sa.text(f"ALTER TABLE {table} VALIDATE CONSTRAINT {name}"))


def downgrade() -> None:
    for table, name, _definition in reversed(CONSTRAINTS):
        op.execute(f"ALTER TABLE {table} DROP CONSTRAINT IF EXISTS {name}")
    op.execute(
        "ALTER TABLE esl_devices "
        + ", ".join(f"DROP COLUMN IF EXISTS {name}" for name, _sql_type in reversed(DEVICE_COLUMNS))
    )
