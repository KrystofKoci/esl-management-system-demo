"""8A-SCALE-2F: indexy pro souhrny prodejen a kandidátní dotaz dispatcheru

Revision ID: e1f2a3b4c5d7
Revises: d0e1f2a3b4c6

  ix_hardware_operations_dispatch          + druh kroku (ověření / odeslání) jako třetí sloupec: kandidátní dotaz
                                           sonduje podřady řady rozsahem indexu (ADR 8A-SCALE-2F/2)
  ix_hardware_operations_retry_wait_device nový částečný (device_id) jen pro RETRY_WAIT s termínem: korelovaný
                                           čítač „zařízení v backoffu“ souhrnu prodejen (ADR 8A-SCALE-2F/1)

Jen indexy, bez přepisu tabulek. Downgrade vrátí původní ix_hardware_operations_dispatch a nový index odstraní.
"""
from alembic import op

revision = "e1f2a3b4c5d7"
down_revision = "d0e1f2a3b4c6"
branch_labels = None
depends_on = None

_WAITING = "('QUEUED', 'RETRY_WAIT', 'VERIFY_REQUIRED', 'ACCEPTED', 'WAITING_CONNECTIVITY')"
_DISPATCH_WHERE = f"WHERE next_attempt_at IS NOT NULL AND status IN {_WAITING}"
_LANE = "(COALESCE(gateway_id, store_id, tenant_id))"
_VERIFY_STEP = "((status IN ('VERIFY_REQUIRED', 'ACCEPTED') OR kind = 'VERIFY'))"


def upgrade() -> None:
    op.execute("DROP INDEX IF EXISTS ix_hardware_operations_dispatch")
    op.execute(f"CREATE INDEX ix_hardware_operations_dispatch ON hardware_operations "
               f"({_LANE}, priority, {_VERIFY_STEP}, next_attempt_at) {_DISPATCH_WHERE}")
    op.execute("CREATE INDEX ix_hardware_operations_retry_wait_device ON hardware_operations (device_id) "
               "WHERE status = 'RETRY_WAIT' AND next_attempt_at IS NOT NULL")


def downgrade() -> None:
    op.execute("DROP INDEX IF EXISTS ix_hardware_operations_retry_wait_device")
    op.execute("DROP INDEX IF EXISTS ix_hardware_operations_dispatch")
    op.execute(f"CREATE INDEX ix_hardware_operations_dispatch ON hardware_operations "
               f"({_LANE}, priority, next_attempt_at) {_DISPATCH_WHERE}")
