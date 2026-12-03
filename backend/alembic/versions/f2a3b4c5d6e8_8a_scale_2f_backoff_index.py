"""8A-SCALE-2F: index čítače „zařízení v backoffu“, který nezávisí na statistikách

Revision ID: f2a3b4c5d6e8
Revises: e1f2a3b4c5d7

  ix_hardware_operations_backoff_device   nahrazuje ix_hardware_operations_retry_wait_device. Predikát je zapsaný
                                          výrazem `(status::text || '')`, ze kterého NEPLYNE predikát
                                          ix_hardware_operations_fair ani _dispatch / _due. Korelovaná sonda
                                          `in_backoff` tak má jediný použitelný částečný index (ADR 8A-SCALE-2F/1,
                                          doplněk bodu 4). Dřív při zastaralých statistikách (ANALYZE ve chvíli,
                                          kdy nic nečekalo) planner volil celý ix_hardware_operations_fair s
                                          `device_id` jen ve Filter: 562 smyček × 50 940 řádků = 42,7 s na část.

Jen indexy, bez přepisu tabulek. Downgrade vrátí ix_hardware_operations_retry_wait_device.
"""
from alembic import op

revision = "f2a3b4c5d6e8"
down_revision = "e1f2a3b4c5d7"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("DROP INDEX IF EXISTS ix_hardware_operations_retry_wait_device")
    op.execute("CREATE INDEX ix_hardware_operations_backoff_device ON hardware_operations (device_id) "
               "WHERE (status::text || '') = 'RETRY_WAIT' AND next_attempt_at IS NOT NULL")


def downgrade() -> None:
    op.execute("DROP INDEX IF EXISTS ix_hardware_operations_backoff_device")
    op.execute("CREATE INDEX ix_hardware_operations_retry_wait_device ON hardware_operations (device_id) "
               "WHERE status = 'RETRY_WAIT' AND next_attempt_at IS NOT NULL")
