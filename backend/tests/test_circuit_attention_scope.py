"""
8A-SCALE-2F (oprava CIRCUIT_ATTENTION) — dotazy na circuity drží svůj rozsah i při circuitech JINÝCH providerů.

`CIRCUIT_ATTENTION` a `CIRCUIT_SUCCESS_WRITES` jsou SQL fragmenty s OR. Složené holým `text()` s další podmínkou
(`... OR ramp_until IS NOT NULL AND provider_connection_id = :g`) platil filtr skupiny / tenantu / trasy jen pro
poslední člen OR. Testy záměrně NEčistí svět dispatcheru (`clean_dispatch_world`): cizí circuity jsou přesně ta data,
která musí dotazy ignorovat. Po sobě mažou jen své tenanty.

Spouštění: `docker compose exec backend python -m pytest tests/test_circuit_attention_scope.py -v`
"""
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import text

from app.db.session import SessionLocal
from app.hardware.dispatch import Candidate, DispatchLimits, RouteSignal, SignalKind
from app.models.hardware_dispatch import HardwareCircuit
from app.services import hardware_circuit_service as circuits
from app.services import hardware_dispatcher
from perf.dispatcher import open_circuit, purge, seed_operations
from perf.dispatcher import seed_topology as _seed_topology

_SEEDED: set = set()


@pytest.fixture(autouse=True)
def _purge_own_tenants():
    _SEEDED.clear()
    yield
    with SessionLocal() as session:
        purge(session, _SEEDED)


def seed_topology(db, **options):
    topology = _seed_topology(db, prefix="test-scope-", **options)
    _SEEDED.add(topology.tenant_id)
    return topology


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _limits() -> DispatchLimits:
    # Globální rozpočet nad rámec čehokoli, co mohly nechat jiné testy: rozhoduje jen circuit.
    return DispatchLimits(global_limit=100_000, provider_limit=100, store_limit=100, gateway_limit=100, verify_limit=100,
                          maintenance_share=1.0, aging_seconds=0)


def _circuit(db, key: str) -> HardwareCircuit:
    return db.query(HardwareCircuit).filter(HardwareCircuit.scope_key == key).populate_existing().one()


def _set(db, key: str, assignments: str, **params) -> None:
    db.execute(text(f"UPDATE hardware_circuits SET {assignments} WHERE scope_key = :key"), {"key": key, **params})
    db.commit()


def _throttle_provider(db, topology) -> str:
    """Circuit connection CLOSED, ale s aktivním omezením požadavků (rate limit providera)."""
    key = open_circuit(db, topology, state="CLOSED")
    _set(db, key, "open_until = NULL, throttle_level = 1, throttled_until = :until", until=_now() + timedelta(hours=1))
    return key


def test_throttled_provider_does_not_block_dispatch_of_another_provider(db):
    provider_a = seed_topology(db, stores=2)
    provider_b = seed_topology(db, stores=2)
    _throttle_provider(db, provider_a)
    seed_operations(db, provider_a, per_gateway=3)
    expected = set(seed_operations(db, provider_b, per_gateway=3))

    sent_b = []
    result_b = hardware_dispatcher.refill(db, lambda operation_id, _token: sent_b.append(operation_id),
                                          provider_b.provider_id, limits=_limits())
    assert set(sent_b) == expected and result_b.blocked.get("CONNECTIVITY", 0) == 0, result_b.as_dict()

    # Omezení providera A dál platí — jen pro A.
    sent_a = []
    result_a = hardware_dispatcher.refill(db, lambda operation_id, _token: sent_a.append(operation_id),
                                          provider_a.provider_id, limits=_limits())
    assert sent_a == [] and result_a.blocked["CONNECTIVITY"] == 1


def test_success_of_provider_b_does_not_touch_circuits_of_provider_a(db):
    provider_a = seed_topology(db, stores=1)
    provider_b = seed_topology(db, stores=1)
    a_gateway, b_gateway = provider_a.gateway_ids[0], provider_b.gateway_ids[0]
    a_closed = open_circuit(db, provider_a, gateway_id=a_gateway, state="CLOSED")
    _set(db, a_closed, "open_until = NULL, failure_count = 2, window_started_at = :since", since=_now())
    a_half_open = open_circuit(db, provider_a, store_id=provider_a.store_ids[0], state="HALF_OPEN")
    _set(db, a_half_open, "failure_count = 1, window_started_at = :since", since=_now())
    b_closed = open_circuit(db, provider_b, gateway_id=b_gateway, state="CLOSED")
    _set(db, b_closed, "open_until = NULL, failure_count = 1, window_started_at = :since", since=_now())

    route_b = circuits.Route(provider_b.tenant_id, provider_b.provider_id, provider_b.store_ids[0], b_gateway)
    circuits.record_route_signal(db, route_b, RouteSignal(SignalKind.SUCCESS), now=_now())
    db.commit()
    assert _circuit(db, b_closed).failure_count == 0                                   # úspěch B zapsal do B
    closed, half_open = _circuit(db, a_closed), _circuit(db, a_half_open)
    assert (closed.state, closed.failure_count, closed.last_success_at) == ("CLOSED", 2, None)
    assert (half_open.state, half_open.failure_count, half_open.last_success_at) == ("HALF_OPEN", 1, None)

    # Zamyká se jen trasa B (žádný cizí řádek circuitu pod FOR UPDATE).
    _set(db, b_closed, "failure_count = 1")
    assert [c.scope_key for c in circuits._locked(db, route_b.keys().values(), only_not_clean=True)] == [b_closed]
    db.rollback()


def test_circuit_overview_of_a_tenant_returns_only_its_circuits(db):
    tenant_x = seed_topology(db, stores=1)
    tenant_y = seed_topology(db, stores=1)
    own = open_circuit(db, tenant_x, gateway_id=tenant_x.gateway_ids[0])
    open_circuit(db, tenant_y, gateway_id=tenant_y.gateway_ids[0])
    _throttle_provider(db, tenant_y)

    overview = circuits.circuit_overview(db, tenant_id=tenant_x.tenant_id)
    assert [(c.scope_key, c.tenant_id) for c in overview] == [(own, tenant_x.tenant_id)]
    assert circuits.circuit_overview(db, tenant_id=uuid.uuid4()) == []


def test_route_checks_ignore_circuits_of_another_provider(db):
    """Strážní test míst, která skládala fragment přes `or_()` (zranitelná nebyla): admission a recheck trasy."""
    provider_a = seed_topology(db, stores=1)
    provider_b = seed_topology(db, stores=1)
    _throttle_provider(db, provider_a)
    open_circuit(db, provider_a, gateway_id=provider_a.gateway_ids[0])
    route_b = circuits.Route(provider_b.tenant_id, provider_b.provider_id, provider_b.store_ids[0], provider_b.gateway_ids[0])
    item = Candidate(
        id=uuid.uuid4(), tenant_id=route_b.tenant_id, store_id=route_b.store_id, provider_connection_id=route_b.provider_connection_id,
        gateway_id=route_b.gateway_id, device_id=uuid.uuid4(), priority=20, status="QUEUED", kind="IDENTIFY",
        next_attempt_at=_now(), created_at=_now(),
    )
    assert circuits.recheck_route(db, item, now=_now()) == circuits.RouteCheck(None, True)
    admission = circuits.admit_direct(db, item, now=_now(), limits=_limits())
    db.rollback()
    assert admission == circuits.DirectAdmission(None, True)
