"""8A-SCALE-1F: férový výběr dispatcheru, náběh po obnově, převzetí části dávky

Revision ID: c9d0e1f2a3b5
Revises: b8c9d0e1f2a4

  hardware_operations         částečný index ix_hardware_operations_fair (skupina rozpočtu, prodejna, řada, priorita)
                              — výběr dispatcheru čte jen prodejny za kurzorem; žádný přepis tabulky
  hardware_operation_attempts částečný index ix_hardware_operation_attempts_open (jen nedokončené pokusy) — sweep
                              pokusů mrtvých executorů (LOST_EXECUTOR) nečte historii
  hardware_dispatch_cursors   nová tabulka: kurzor rotace prodejen na skupinu rozpočtu (dřív jeden globální)
  hardware_circuits           ramp_rate, ramp_step_at, ramp_released_at, ramp_released, ramp_failures (náběh uvolňování)
  esl_update_job_items        claimed_until + částečný index (sweep ztracených částí dávky)

Všechny nové sloupce jsou NULL nebo mají konstantní výchozí hodnotu — bez přepisu tabulek. Index nad
hardware_operations je částečný (jen čekající operace s termínem), takže vzniká rychle i nad velkou historií.
Downgrade vše odstraní; běžící náběh se po downgrade dokončí bez řízení rychlosti (rozpočty platí dál).
"""
from alembic import op

revision = "c9d0e1f2a3b5"
down_revision = "b8c9d0e1f2a4"
branch_labels = None
depends_on = None

_WAITING = "('QUEUED', 'RETRY_WAIT', 'VERIFY_REQUIRED', 'ACCEPTED', 'WAITING_CONNECTIVITY')"


def upgrade() -> None:
    op.execute(f"""CREATE INDEX ix_hardware_operations_fair ON hardware_operations
                     (COALESCE(provider_connection_id, tenant_id), COALESCE(store_id, tenant_id),
                      COALESCE(gateway_id, store_id, tenant_id), priority)
                   WHERE next_attempt_at IS NOT NULL AND status IN {_WAITING}""")
    op.execute("""CREATE INDEX ix_hardware_operation_attempts_open ON hardware_operation_attempts (started_at)
                   WHERE finished_at IS NULL""")
    op.execute("""CREATE TABLE hardware_dispatch_cursors (
                    group_id UUID PRIMARY KEY,
                    store_cursor UUID NULL,
                    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now())""")
    op.execute("""ALTER TABLE hardware_circuits
                    ADD COLUMN ramp_rate DOUBLE PRECISION NULL,
                    ADD COLUMN ramp_step_at TIMESTAMP WITH TIME ZONE NULL,
                    ADD COLUMN ramp_released_at TIMESTAMP WITH TIME ZONE NULL,
                    ADD COLUMN ramp_released INTEGER NOT NULL DEFAULT 0,
                    ADD COLUMN ramp_failures INTEGER NOT NULL DEFAULT 0""")
    op.execute("ALTER TABLE esl_update_job_items ADD COLUMN claimed_until TIMESTAMP WITH TIME ZONE NULL")
    op.execute("""CREATE INDEX ix_esl_update_job_items_claimed_until ON esl_update_job_items (claimed_until)
                   WHERE status = 'QUEUED' AND claimed_until IS NOT NULL""")


def downgrade() -> None:
    op.execute("DROP INDEX ix_esl_update_job_items_claimed_until")
    op.execute("ALTER TABLE esl_update_job_items DROP COLUMN claimed_until")
    op.execute("""ALTER TABLE hardware_circuits
                    DROP COLUMN ramp_failures, DROP COLUMN ramp_released, DROP COLUMN ramp_released_at,
                    DROP COLUMN ramp_step_at, DROP COLUMN ramp_rate""")
    op.execute("DROP TABLE hardware_dispatch_cursors")
    op.execute("DROP INDEX ix_hardware_operation_attempts_open")
    op.execute("DROP INDEX ix_hardware_operations_fair")
