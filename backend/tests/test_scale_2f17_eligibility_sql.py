"""8A-SCALE-2F ADR 2F/17 — dotaz vzorkovače na způsobilost po prodejnách (perf.scale_metrics.ELIGIBILITY_BY_STORE)
proti testovací DB: počty způsobilých / QUEUED operací a nejstarší splatnost, shoda s ELIGIBLE_STORES (definice 3.3)."""
import uuid
from datetime import datetime, timedelta, timezone

from sqlalchemy import text

from app.hardware.operations import idempotency_key
from app.models.hardware_operation import HardwareOperation
from perf import scale_metrics
from test_8a2b5_display_state import world  # noqa: F401 — sdílená fixtura


def _operation(device, **overrides) -> HardwareOperation:
    operation_id = uuid.uuid4()
    values = dict(id=operation_id, tenant_id=device.tenant_id, store_id=device.store_id,
                  provider_connection_id=device.provider_connection_id, gateway_id=device.gateway_id, device_id=device.id,
                  kind="IDENTIFY", semantics_class="COMMAND", status="QUEUED", idempotency_key=idempotency_key(operation_id, 1))
    return HardwareOperation(**{**values, **overrides})


def _row(db, store_id):
    at, rows = scale_metrics.eligibility_by_store(db)
    db.rollback()
    return at, next((row for row in rows if row[0] == str(store_id)), None)


def test_eligibility_by_store_counts_due_unleased_queued_operations_of_live_stores(db, world):
    now = datetime.now(timezone.utc)
    device = world.device
    oldest = now - timedelta(seconds=30)
    db.add_all([
        _operation(device, next_attempt_at=oldest),                                         # způsobilá
        _operation(device, next_attempt_at=now - timedelta(seconds=5)),                     # způsobilá
        _operation(device, next_attempt_at=now + timedelta(seconds=60)),                    # QUEUED, ještě nesplatná
        _operation(device, next_attempt_at=now - timedelta(seconds=10), lease_token=uuid.uuid4(), lease_owner="t",
                   lease_expires_at=now + timedelta(seconds=60)),                           # QUEUED, drží ji lease
        _operation(device, status="RETRY_WAIT", next_attempt_at=now - timedelta(seconds=40)),  # není QUEUED
    ])
    db.commit()
    at, row = _row(db, world.store.id)
    assert row is not None and row[1:3] == (2, 4)
    assert abs(row[3] - oldest.timestamp()) < 0.01
    assert abs(at - now.timestamp()) < 30
    assert str(world.store.id) in scale_metrics.eligible_stores(db)
    db.rollback()

    db.execute(text("UPDATE stores SET dispatch_mode = 'PAUSED' WHERE id = :s"), {"s": world.store.id})
    db.commit()
    _at, row = _row(db, world.store.id)
    assert row[1:3] == (0, 4)                                  # prodejna není LIVE -> nic způsobilého
    assert str(world.store.id) not in scale_metrics.eligible_stores(db)
    db.rollback()
    db.execute(text("UPDATE stores SET dispatch_mode = 'LIVE' WHERE id = :s"), {"s": world.store.id})
    db.execute(text("UPDATE hardware_operations SET status = 'CANCELLED', finished_at = now(), next_attempt_at = NULL, "
                    "lease_token = NULL, lease_owner = NULL, lease_expires_at = NULL WHERE store_id = :s"), {"s": world.store.id})
    db.commit()
    assert _row(db, world.store.id)[1] is None                 # bez QUEUED operací prodejna ve vzorku není
