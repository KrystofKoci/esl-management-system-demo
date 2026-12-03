"""
fix/release-limit (ADR 8A-SCALE-2F/20) — dávkové UPDATE dispatcheru nezmění víc řádků, než je dávka, ať planner zvolí
jakýkoli plán.

`UPDATE … WHERE id IN (SELECT … LIMIT :batch FOR UPDATE SKIP LOCKED)` nemá LIMIT pod kontrolou: při `Nested Loop Semi
Join` se poddotaz vyhodnocuje znovu pro každý vnější řádek, řádky už změněné tímtéž příkazem zámek přeskočí a LIMIT
vezme další (8A-SCALE-2F, batch 10 -> rowcount 18 přirozeně, 2000 s vynuceným plánem). Testy ten plán vynutí přes
`SET LOCAL enable_* = off` v transakci příkazu a ověřují počet, pořadí výběru a SKIP LOCKED. Svět dispatcheru nečistí;
po sobě mažou jen své tenanty.

Spouštění: `docker compose exec backend python -m pytest tests/test_release_limit.py -v`
"""
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import bindparam, text

from app.db.session import SessionLocal
from app.hardware.dispatch import CircuitScope
from app.services import hardware_dispatcher
from perf.dispatcher import purge, seed_operations
from perf.dispatcher import seed_topology as _seed_topology

# Bez hash/sort/merge variant zbývá pro `id IN (poddotaz)` jen Nested Loop Semi Join; bez Materialize se poddotaz
# opravdu vyhodnocuje znovu pro každý vnější řádek (s Materialize by proběhl jednou a chybu by zakryl).
FORCE_NESTED_LOOP = ("enable_hashagg", "enable_sort", "enable_hashjoin", "enable_mergejoin", "enable_material")
BATCH = 10
_LOCK = text("SELECT id FROM hardware_operations WHERE id = ANY(:ids) FOR UPDATE").bindparams(
    bindparam("ids", type_=hardware_dispatcher._UUIDS))
_SEEDED: set = set()


@pytest.fixture(autouse=True)
def _purge_own_tenants():
    _SEEDED.clear()
    yield
    with SessionLocal() as session:
        purge(session, _SEEDED)


def seed_topology(db, **options):
    topology = _seed_topology(db, prefix="test-limit-", **options)
    _SEEDED.add(topology.tenant_id)
    return topology


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _force_nested_loop(db) -> None:
    for setting in FORCE_NESTED_LOOP:
        db.execute(text(f"SET LOCAL {setting} = off"))


# Rozsah connection / prodejny: ix_hardware_operations_parked (connection, prodejna, gateway, priorita, vznik) pořadí výběru
# nedává, vnitřní Sort je pak v OBOU plánech a s enable_sort = off planner volí Unique + Nested Loop (poddotaz jednou).
# Index jen v transakci testu (ROLLBACK) pořadí dá — pak i tady vyjde Nested Loop Semi Join jako u gateway.
_ORDER_INDEX = {CircuitScope.PROVIDER_CONNECTION: "provider_connection_id", CircuitScope.STORE: "provider_connection_id, store_id"}


def _ordered_index_for(db, scope: CircuitScope) -> None:
    if scope in _ORDER_INDEX:
        db.execute(text(f"CREATE INDEX test_release_limit_order ON hardware_operations ({_ORDER_INDEX[scope]}, priority, "
                        "created_at) WHERE status = 'WAITING_CONNECTIVITY' AND next_attempt_at IS NULL"))


def _no_blocking() -> dict:
    return {"bg": [], "bp": [], "bs": []}


def _scope_params(topology, scope: CircuitScope) -> dict:
    store = topology.store_ids[0]
    return {
        "provider": topology.provider_id,
        "store": store if scope is not CircuitScope.PROVIDER_CONNECTION else None,
        "gateway": topology.gateways[store][0] if scope is CircuitScope.GATEWAY else None,
    }


def _released(db, tenant_id) -> set:
    return set(db.execute(text(
        "SELECT id FROM hardware_operations WHERE tenant_id = :t AND status = 'WAITING_CONNECTIVITY' "
        "AND next_attempt_at IS NOT NULL"), {"t": tenant_id}).scalars())


def _seed_parked(db, topology) -> tuple[list, list]:
    """Na jedné gateway 5 operací s prioritou 10 (nejmladší) a 40 s prioritou 30 (starší) — prvních 10 podle
    (priorita, vznik) je 5 prioritních + 5 libovolných z čtyřiceti."""
    gateway = [topology.gateways[topology.store_ids[0]][0]]
    now = _now()
    urgent = seed_operations(db, topology, per_gateway=5, gateways=gateway, parked=True, priority=10, created=now)
    rest = seed_operations(db, topology, per_gateway=40, gateways=gateway, parked=True, priority=30,
                           created=now - timedelta(hours=1))
    return urgent, rest


@pytest.mark.parametrize("scope", list(CircuitScope), ids=lambda scope: scope.value)
def test_release_never_exceeds_the_batch_under_a_nested_loop_semi_join(db, scope):
    topology = seed_topology(db, stores=1)
    urgent, rest = _seed_parked(db, topology)

    _ordered_index_for(db, scope)
    _force_nested_loop(db)
    count = db.execute(hardware_dispatcher._RELEASE[scope], {
        **_scope_params(topology, scope), **_no_blocking(), "now": _now(), "batch": BATCH, "jitter": 5.0,
    }).rowcount
    released = _released(db, topology.tenant_id)
    db.rollback()

    assert count == len(released) == BATCH
    assert set(urgent) <= released                     # pořadí výběru: nejdřív priorita
    assert released - set(urgent) <= set(rest)


def test_park_never_exceeds_the_batch_under_a_nested_loop_semi_join(db):
    topology = seed_topology(db, stores=1)
    gateway = topology.gateways[topology.store_ids[0]][0]
    queued = seed_operations(db, topology, per_gateway=40, gateways=[gateway])
    probe = queued[0]

    _force_nested_loop(db)
    parked = [row[0] for row in db.execute(hardware_dispatcher._PARK, {
        "bg": [gateway], "bp": [], "bs": [], "lanes": [gateway], "probes": [probe], "now": _now(), "batch": BATCH,
        "message": "test",
    })]
    waiting = db.execute(text("SELECT count(*) FROM hardware_operations WHERE tenant_id = :t "
                              "AND status = 'WAITING_CONNECTIVITY'"), {"t": topology.tenant_id}).scalar()
    db.rollback()

    assert len(parked) == len(set(parked)) == waiting == BATCH   # RETURNING vrací přesně zaparkované řádky
    assert probe not in parked
    assert set(parked) <= set(queued)


@pytest.mark.parametrize("forced", [False, True], ids=["default-plan", "nested-loop"])
def test_release_skips_rows_locked_by_another_transaction_and_still_fills_the_batch(db, forced):
    topology = seed_topology(db, stores=1)
    urgent, rest = _seed_parked(db, topology)
    locked = urgent[:3]
    with SessionLocal() as other:
        other.execute(_LOCK, {"ids": locked})
        if forced:
            _force_nested_loop(db)
        count = db.execute(hardware_dispatcher._RELEASE[CircuitScope.GATEWAY], {
            **_scope_params(topology, CircuitScope.GATEWAY), **_no_blocking(), "now": _now(), "batch": BATCH,
            "jitter": 5.0,
        }).rowcount
        released = _released(db, topology.tenant_id)
        db.rollback()
        other.rollback()

    assert count == len(released) == BATCH
    assert not released & set(locked)                  # SKIP LOCKED: zamčené se přeskočí, nečeká se na ně
    assert set(urgent[3:]) <= released
    assert released - set(urgent) <= set(rest)


def test_park_skips_rows_locked_by_another_transaction(db):
    topology = seed_topology(db, stores=1)
    gateway = topology.gateways[topology.store_ids[0]][0]
    queued = seed_operations(db, topology, per_gateway=15, gateways=[gateway])
    locked = queued[:8]
    with SessionLocal() as other:
        other.execute(_LOCK, {"ids": locked})
        _force_nested_loop(db)
        parked = [row[0] for row in db.execute(hardware_dispatcher._PARK, {
            "bg": [gateway], "bp": [], "bs": [], "lanes": [gateway], "probes": [], "now": _now(), "batch": BATCH,
            "message": "test",
        })]
        db.rollback()
        other.rollback()

    assert len(parked) == 7                            # 15 − 8 zamčených < dávka
    assert set(parked) == set(queued[8:])
