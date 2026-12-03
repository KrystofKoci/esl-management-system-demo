"""
8A-2B-7 — dispatcher hardware operací, rozpočty a circuit breaker.

POLITIKA (čisté funkce) · ZPŮSOBILÉ STAVY · FÉROVOST · ROZPOČTY (globální / provider / prodejna / gateway /
zařízení / ověřování / údržba) · PRIORITA A STÁRNUTÍ · HRANICE DISPATCHER–CELERY · SOUBĚŽNÉ DISPATCHERY ·
SELHÁNÍ BROKERU A DATABÁZE · CIRCUIT BREAKER NA SIMULÁTORU · RATE LIMIT · UVOLNĚNÍ PO OBNOVĚ · SQL A INDEXY ·
SCHÉMA

Spouštění: `docker compose exec backend python -m pytest tests/test_8a2b7_dispatcher.py -v`
"""
import logging
import threading
import uuid
from collections import Counter
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from app.core.config import settings
from app.db.session import SessionLocal, engine
from app.hardware import dispatch as policy
from app.hardware.contracts import OperationKind, OutcomeClass, SubmitOutcome
from app.hardware.dispatch import (
    BlockReason, Candidate, CircuitPolicy, CircuitScope, CircuitView, DispatchLimits, Priority, SignalKind, Usage,
    classify_route_signal, effective_priority, jitter_fraction, jittered, open_duration_seconds, priority_after_waiting,
    priority_for, select,
)
from app.hardware.operations import (
    NORMALIZED_FAILURES, HardwareOperationKind, OperationStatus, connectivity_scope_of, decide_after_submit,
    failure_class_of, normalized_failure_of, policy_for,
)
from app.hardware.registry import get_adapter_v2
from app.models.esl import ESLDevice, ESLStatus, ESLUpdateJobItem, JobStatus, SyncStatus, TemplateRole
from app.models.hardware import ESLProviderConnection, Gateway
from app.models.hardware_dispatch import HardwareCircuit
from app.models.hardware_operation import HardwareOperation, HardwareOperationAttempt
from app.services import hardware_circuit_service as circuits
from app.services import hardware_dispatcher
from app.services import hardware_operation_service as hw_ops
from app.services.esl_update_service import (
    create_update_job, dispatch_hardware_operations, process_update_job, run_operation_and_settle,
)
from app.services.hardware_dispatcher import TickConfig, dispatch_tick
from perf.dispatcher import SqlCount, _reset, active_usage, complete, open_circuit, purge, seed_operations
from perf.dispatcher import seed_topology as _seed_topology
from test_8a2b1_domain_foundations import _store
from test_8a2b6_hardware_operations import _Scripted, _command, admin, client, io, scripted  # noqa: F401 — sdílené fixtury
from test_process_job_item_effective_pricing import _device as _business_device
from test_process_job_item_effective_pricing import _product, _template

T0 = datetime(2026, 10, 7, 12, 0, tzinfo=timezone.utc)


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _sim():
    return get_adapter_v2("simulator")


def _sql(db, statement: str, **params) -> None:
    db.execute(text(statement), params)
    db.commit()


def _limits(**overrides) -> DispatchLimits:
    values = dict(global_limit=100, provider_limit=100, store_limit=100, gateway_limit=100, verify_limit=100,
                  maintenance_share=1.0, aging_seconds=0)
    return DispatchLimits(**{**values, **overrides})


def _tick(db, limits=None, *, now=None, release=None, **options):
    """Tick, který uvolněné operace jen zaznamená (žádné provedení). Vrací (výsledek, [ID uvolněných])."""
    sent = []
    result = dispatch_tick(db, release or (lambda operation_id, token: sent.append(operation_id)), now=now,
                           limits=limits or _limits(), **options)
    return result, sent


def _row(db, operation_id) -> HardwareOperation:
    return db.query(HardwareOperation).filter(HardwareOperation.id == operation_id).populate_existing().one()


def _circuit(db, key: str) -> HardwareCircuit | None:
    return db.query(HardwareCircuit).filter(HardwareCircuit.scope_key == key).populate_existing().one_or_none()


@pytest.fixture(autouse=True)
def _clean_dispatch_state():
    """Dispatcher je globální (všichni tenanti): každý test začíná bez cizích otevřených operací, circuitů a
    s kurzorem rotace na začátku; výchozí rozpočty z konfigurace."""
    with SessionLocal() as session:
        _reset(session)
    _SEEDED.clear()
    yield
    with SessionLocal() as session:
        _reset(session)
        purge(session, _SEEDED)      # syntetická zařízení nesmí zůstat dalším testům (poll prochází všechna)


_SEEDED: set = set()


def seed_topology(db, **options):
    """`perf.dispatcher.seed_topology` + evidence založeného tenantu pro úklid po testu."""
    topology = _seed_topology(db, **options)
    _SEEDED.add(topology.tenant_id)
    return topology


def _candidate(store, *, priority=20, gateway=None, provider=None, device=None, status="QUEUED", kind="IDENTIFY",
               due=None, tenant=None) -> Candidate:
    return Candidate(
        id=uuid.uuid4(), tenant_id=tenant or uuid.UUID(int=1), store_id=store, provider_connection_id=provider or uuid.UUID(int=2),
        gateway_id=gateway, device_id=device or uuid.uuid4(), priority=priority, status=status, kind=kind,
        next_attempt_at=due or T0 - timedelta(seconds=1), created_at=T0 - timedelta(seconds=1),
    )


# ======================================================================================== POLITIKA

def test_priority_is_derived_from_kind_and_source_in_one_place():
    assert policy.PRIORITIES == (10, 20, 30, 40)
    assert [int(p) for p in Priority] == [10, 20, 30, 40]
    assert priority_for(HardwareOperationKind.IDENTIFY) == Priority.OPERATOR_COMMAND
    assert priority_for(HardwareOperationKind.VERIFY) == Priority.OPERATOR_COMMAND
    assert priority_for(HardwareOperationKind.PROVISION) == Priority.OPERATOR_COMMAND
    assert priority_for(HardwareOperationKind.FIRMWARE_UPDATE) == Priority.MAINTENANCE
    assert priority_for(HardwareOperationKind.SET_DISPLAY, source="MANUAL") == Priority.OPERATOR_COMMAND
    for source in ("MANUAL_PRICE_CHANGE", "SCHEDULED_PRICE_CHANGE", "ERP_SYNC", "ERP_SYNC_PROMOTION", "ASSIGNMENT", None):
        assert priority_for(HardwareOperationKind.SET_DISPLAY, source=source) == Priority.LIVE_PRICE_CHANGE
    assert priority_for(HardwareOperationKind.SET_DISPLAY, source="AUTO_RECONCILIATION") == Priority.MAINTENANCE
    # Dohánění po obnově konektivity nepředbíhá čerstvé změny; příkaz operátora a údržba si třídu nechávají.
    assert priority_after_waiting(20) == 30 and priority_after_waiting(10) == 10 and priority_after_waiting(40) == 40


def test_aging_is_bounded_and_never_passes_operator_class():
    assert effective_priority(40, 0, 300) == 40
    assert effective_priority(40, 299, 300) == 40
    assert effective_priority(40, 300, 300) == 30
    assert effective_priority(40, 900, 300) == 10
    assert effective_priority(40, 10 ** 9, 300) == 10          # nikdy výš než příkaz operátora
    assert effective_priority(40, 10 ** 9, 0) == 40            # stárnutí lze vypnout


def test_jitter_is_deterministic_and_bounded():
    key = uuid.uuid4()
    assert jitter_fraction(key, 1) == jitter_fraction(key, 1) and 0 <= jitter_fraction(key, 1) < 1
    assert jitter_fraction(key, 1) != jitter_fraction(key, 2)
    for base in (0.0, 5.0, 30.0, 3600.0):
        value = jittered(base, key, max_jitter_seconds=5.0)
        assert base <= value <= base + min(5.0, base * 0.2)       # nikdy dřív, nikdy víc než mez
    spread = {round(jittered(30.0, uuid.uuid4(), max_jitter_seconds=5.0), 3) for _ in range(50)}
    assert len(spread) > 40                                        # různé operace se rozprostřou


@pytest.mark.parametrize("outcome_class, code, kind, scope, immediate", [
    (OutcomeClass.ACCEPTED, None, SignalKind.SUCCESS, None, False),
    (OutcomeClass.CONFIRMED, None, SignalKind.SUCCESS, None, False),
    (OutcomeClass.REJECTED_PERMANENT, "UPDATE_REJECTED", SignalKind.SUCCESS, None, False),       # DEVICE_REJECTED
    (OutcomeClass.UNREACHABLE, "DEVICE_OFFLINE", SignalKind.SUCCESS, None, False),               # DEVICE_UNRESPONSIVE
    (OutcomeClass.UNREACHABLE, "GATEWAY_OFFLINE", SignalKind.FAILURE, CircuitScope.GATEWAY, False),
    (OutcomeClass.UNREACHABLE, "GATEWAY_UNREACHABLE", SignalKind.FAILURE, CircuitScope.GATEWAY, False),
    (OutcomeClass.UNREACHABLE, "STORE_OFFLINE", SignalKind.FAILURE, CircuitScope.STORE, False),
    (OutcomeClass.UNREACHABLE, "PROVIDER_UNAVAILABLE", SignalKind.FAILURE, CircuitScope.PROVIDER_CONNECTION, False),
    (OutcomeClass.REJECTED_TRANSIENT, "TRANSPORT_ERROR", SignalKind.FAILURE, CircuitScope.PROVIDER_CONNECTION, False),
    (OutcomeClass.AUTH_FAILED, "AUTH_FAILED", SignalKind.FAILURE, CircuitScope.PROVIDER_CONNECTION, True),  # CREDENTIAL_INVALID
    (OutcomeClass.RATE_LIMITED, "RATE_LIMITED", SignalKind.THROTTLE, CircuitScope.PROVIDER_CONNECTION, False),
    (OutcomeClass.UNKNOWN_OUTCOME, "TIMEOUT", SignalKind.NEUTRAL, None, False),
    (OutcomeClass.UNREACHABLE, "SOMETHING_VENDOR_SPECIFIC", SignalKind.NEUTRAL, None, False),    # neznámý rozsah
    (OutcomeClass.REJECTED_TRANSIENT, "UPDATE_REJECTED", SignalKind.NEUTRAL, None, False),
    (OutcomeClass.REJECTED_PERMANENT, "NOT_SUPPORTED", SignalKind.SUCCESS, None, False),         # UNSUPPORTED_FIRMWARE
    (OutcomeClass.REJECTED_PERMANENT, "PROVIDER_CONNECTION_DISABLED", SignalKind.NEUTRAL, None, False),  # CONFIG_ERROR
    (OutcomeClass.REJECTED_PERMANENT, "CREDENTIALS_UNAVAILABLE", SignalKind.NEUTRAL, None, False),
    (OutcomeClass.REJECTED_PERMANENT, "GATEWAY_MISSING", SignalKind.NEUTRAL, None, False),       # PROVIDER_CONFIG_INVALID
])
def test_failure_classification_is_scoped(outcome_class, code, kind, scope, immediate):
    signal = classify_route_signal(outcome_class, code)
    assert (signal.kind, signal.scope if kind in (SignalKind.FAILURE, SignalKind.THROTTLE) else None, signal.immediate) == (
        kind, scope, immediate)


def test_route_unreachability_waits_for_connectivity_device_unreachability_retries():
    display = policy_for(HardwareOperationKind.SET_DISPLAY)

    def decide(code, attempts=1):
        outcome = SubmitOutcome("r", OutcomeClass.UNREACHABLE, error_code=code)
        return decide_after_submit(display, outcome, required=policy_for("IDENTIFY").completion_level,
                                   attempt_count=attempts, max_attempts=3)

    for code in ("GATEWAY_OFFLINE", "STORE_OFFLINE", "PROVIDER_UNAVAILABLE"):
        assert decide(code).status is OperationStatus.WAITING_CONNECTIVITY
        waiting = decide(code, attempts=50)                         # rozpočet odeslání ji neukončí
        assert waiting.status is OperationStatus.WAITING_CONNECTIVITY and waiting.delay_seconds <= 300
    assert decide("DEVICE_OFFLINE").status is OperationStatus.RETRY_WAIT
    assert decide("DEVICE_OFFLINE", attempts=3).status is OperationStatus.FAILED   # vlastnost zařízení: ohraničeno


def _fresh_circuit(key="GATEWAY:test"):
    return SimpleNamespace(
        scope_key=key, state="CLOSED", reason=None, failure_count=0, window_started_at=None, opened_at=None, open_until=None,
        open_count=0, probe_operation_id=None, probe_expires_at=None, closed_at=None, ramp_until=None, release_pending=False,
        throttled_until=None, throttle_level=0, last_failure_at=None, last_failure_code=None, last_success_at=None,
    )


def test_circuit_state_machine_window_threshold_half_open_and_backoff():
    rules = CircuitPolicy(failure_threshold=3, window_seconds=60, open_seconds=30, open_max_seconds=120, jitter_seconds=5,
                          ramp_seconds=60)
    circuit = _fresh_circuit()
    # Okno: dvě selhání, pak pauza delší než okno -> počítá se znovu od jedné (žádné "tři selhání kdykoliv").
    assert not policy.record_failure(circuit, rules, T0, reason="GATEWAY_OFFLINE")
    assert not policy.record_failure(circuit, rules, T0 + timedelta(seconds=10), reason="GATEWAY_OFFLINE")
    assert not policy.record_failure(circuit, rules, T0 + timedelta(seconds=100), reason="GATEWAY_OFFLINE")
    assert (circuit.state, circuit.failure_count) == ("CLOSED", 1)
    # Úspěch čítač nuluje.
    policy.record_success(circuit, rules, T0 + timedelta(seconds=101))
    assert (circuit.failure_count, circuit.window_started_at) == (0, None)
    # Tři selhání v okně -> OPEN s termínem zkoušky.
    start = T0 + timedelta(seconds=200)
    opened = [policy.record_failure(circuit, rules, start + timedelta(seconds=i), reason="GATEWAY_OFFLINE") for i in range(3)]
    assert opened == [False, False, True] and circuit.state == "OPEN" and circuit.open_count == 1
    first_open = (circuit.open_until - circuit.opened_at).total_seconds()
    assert 30 <= first_open <= 35
    # OPEN: opožděné výsledky stav nemění; před termínem se nic neděje.
    assert not policy.record_failure(circuit, rules, start + timedelta(seconds=5), reason="GATEWAY_OFFLINE")
    assert not policy.record_success(circuit, rules, start + timedelta(seconds=6)) and circuit.state == "OPEN"
    assert not policy.advance(circuit, rules, circuit.open_until - timedelta(seconds=1)) and circuit.state == "OPEN"
    # Po termínu HALF_OPEN; selhání zkoušky -> OPEN s DELŠÍM intervalem.
    assert policy.advance(circuit, rules, circuit.open_until) and circuit.state == "HALF_OPEN"
    moment = circuit.open_until
    assert policy.record_failure(circuit, rules, moment, reason="GATEWAY_OFFLINE") and circuit.open_count == 2
    second_open = (circuit.open_until - circuit.opened_at).total_seconds()
    assert 60 <= second_open <= 65
    # Backoff má strop.
    for _ in range(6):
        policy.advance(circuit, rules, circuit.open_until)
        policy.record_failure(circuit, rules, circuit.open_until, reason="GATEWAY_OFFLINE")
    assert (circuit.open_until - circuit.opened_at).total_seconds() <= 125
    # Úspěšná zkouška -> CLOSED, backoff od nuly, řízený náběh a ohraničené uvolňování.
    policy.advance(circuit, rules, circuit.open_until)
    closed_at = circuit.open_until
    assert policy.record_success(circuit, rules, closed_at)
    assert (circuit.state, circuit.open_count, circuit.release_pending) == ("CLOSED", 0, True)
    assert circuit.ramp_until == closed_at + timedelta(seconds=60)
    assert policy.effective_limit(10, circuit, rules, closed_at) == 1                      # náběh od jedné
    assert policy.effective_limit(10, circuit, rules, closed_at + timedelta(seconds=30)) == 5
    assert policy.effective_limit(10, circuit, rules, closed_at + timedelta(seconds=60)) == 10


def test_credential_failure_opens_the_provider_circuit_immediately():
    circuit = _fresh_circuit("PROVIDER_CONNECTION:x")
    assert policy.record_failure(circuit, CircuitPolicy(failure_threshold=5), T0, reason="AUTH_FAILED", immediate=True)
    assert circuit.state == "OPEN" and circuit.reason == "AUTH_FAILED"


def test_half_open_probe_that_never_reports_is_released():
    rules = CircuitPolicy(probe_timeout_seconds=60)
    circuit = _fresh_circuit()
    circuit.state, circuit.probe_operation_id, circuit.probe_expires_at = "HALF_OPEN", uuid.uuid4(), T0 + timedelta(seconds=60)
    assert not policy.advance(circuit, rules, T0 + timedelta(seconds=59)) and circuit.probe_operation_id is not None
    assert policy.advance(circuit, rules, T0 + timedelta(seconds=60))
    assert (circuit.state, circuit.probe_operation_id) == ("HALF_OPEN", None)


def test_rate_limit_throttle_respects_retry_after_and_reduces_pressure():
    rules = CircuitPolicy(throttle_max_level=3, throttle_decay_seconds=60)
    circuit = _fresh_circuit("PROVIDER_CONNECTION:x")
    policy.record_throttle(circuit, rules, T0, 30.0)
    assert circuit.throttled_until == T0 + timedelta(seconds=30) and circuit.throttle_level == 1
    # Sto souběžných odpovědí RATE_LIMITED je JEDNA epizoda; kratší retry_after termín nezkrátí.
    for _ in range(100):
        policy.record_throttle(circuit, rules, T0 + timedelta(seconds=1), 5.0)
    assert circuit.throttle_level == 1 and circuit.throttled_until == T0 + timedelta(seconds=30)
    item = _candidate(uuid.uuid4(), provider=uuid.UUID(int=9))
    circuit.scope_key = policy.scope_key(CircuitScope.PROVIDER_CONNECTION, item.provider_connection_id)
    view = CircuitView([circuit], rules)
    block = view.gate(item, T0 + timedelta(seconds=29))
    assert block.reason is BlockReason.PROVIDER_THROTTLED and block.until == circuit.throttled_until
    assert view.gate(item, T0 + timedelta(seconds=30)) is None
    assert policy.effective_limit(100, circuit, rules, T0 + timedelta(seconds=30)) == 50     # snížený tlak
    # Opakované omezení (nová epizoda) tlak dál snižuje — do stropu; časem vyprchá.
    policy.record_throttle(circuit, rules, T0 + timedelta(seconds=31), 30.0)
    policy.record_throttle(circuit, rules, T0 + timedelta(seconds=62), 30.0)
    policy.record_throttle(circuit, rules, T0 + timedelta(seconds=93), 30.0)
    assert circuit.throttle_level == 3
    end = circuit.throttled_until
    assert policy.effective_limit(100, circuit, rules, end) == 12
    assert policy.throttle_level_at(circuit, rules, end + timedelta(seconds=180)) == 0
    assert policy.advance(circuit, rules, end + timedelta(seconds=180)) and circuit.throttled_until is None
    # Nesmyslný retry_after providera má strop.
    policy.record_throttle(circuit, CircuitPolicy(max_retry_after_seconds=3600), T0, 10 ** 9)
    assert circuit.throttled_until == T0 + timedelta(seconds=3600)


def test_open_duration_is_bounded_with_bounded_jitter():
    rules = CircuitPolicy(open_seconds=30, open_max_seconds=900, jitter_seconds=5)
    durations = [open_duration_seconds(rules, count, "GATEWAY:x") for count in range(1, 12)]
    bases = [min(900, 30 * 2 ** (count - 1)) for count in range(1, 12)]
    assert all(base <= value <= base + 5 for base, value in zip(bases, durations))   # exponenciálně, se stropem a jitterem
    assert open_duration_seconds(rules, 3, "GATEWAY:x") == open_duration_seconds(rules, 3, "GATEWAY:x")


# ----------------------------------------------------------------------------- férový výběr (čistě)

def test_ten_backlogged_stores_share_ten_slots_without_starvation():
    stores = [uuid.uuid4() for _ in range(10)]
    limits, served, cursor = _limits(global_limit=10, store_limit=2), Counter(), None
    backlog = {store: [_candidate(store) for _ in range(40)] for store in stores}
    for _round in range(12):                                      # fronta se průběžně doplňuje, sloty se uvolňují
        usage = Usage()
        offered = [item for queue in backlog.values() for item in queue[:4]]
        selection = select(offered, usage, limits, CircuitView(), T0, cursor=cursor)
        cursor = selection.cursor
        assert len(selection.released) == 10 and max(usage.stores.values()) <= 2
        for item in selection.released:
            served[item.store_id] += 1
            backlog[item.store_id].remove(item)
    assert set(served) == set(stores)                             # nikdo nevyhladověl
    assert max(served.values()) - min(served.values()) <= 2       # a nikdo nedostal výrazně víc


def test_one_huge_store_cannot_dominate():
    hog, others = uuid.uuid4(), [uuid.uuid4() for _ in range(9)]
    offered = [_candidate(hog) for _ in range(500)] + [_candidate(store) for store in others for _ in range(1)]
    usage = Usage()
    selection = select(offered, usage, _limits(global_limit=10, store_limit=10), CircuitView(), T0)
    assert Counter(item.store_id for item in selection.released) == {hog: 1, **dict.fromkeys(others, 1)}


def test_small_budget_rotates_across_many_stores():
    stores = sorted((uuid.uuid4() for _ in range(25)), key=str)
    served, cursor = Counter(), None
    for _ in range(5):                                            # 5 ticků po 5 slotech = každá prodejna právě jednou
        offered = [_candidate(store) for store in stores for _ in range(3)]
        selection = select(offered, Usage(), _limits(global_limit=5), CircuitView(), T0, cursor=cursor)
        cursor = selection.cursor
        served.update(item.store_id for item in selection.released)
    assert set(served.values()) == {1} and len(served) == 25


def test_priority_is_strict_but_bounded_by_store_budget_so_others_progress():
    busy, quiet = uuid.uuid4(), [uuid.uuid4() for _ in range(4)]
    offered = ([_candidate(busy, priority=10) for _ in range(50)]
               + [_candidate(store, priority=20) for store in quiet for _ in range(5)])
    usage = Usage()
    selection = select(offered, usage, _limits(global_limit=10, store_limit=2), CircuitView(), T0)
    by_store = Counter(item.store_id for item in selection.released)
    assert by_store[busy] == 2                                    # příkazy operátora jdou první, ale v rozpočtu prodejny
    assert sum(by_store[store] for store in quiet) == 8 and all(by_store[store] == 2 for store in quiet)
    assert [d.candidate.priority for d in selection.decisions if d.released][:2] == [10, 10]


def test_operator_commands_do_not_bypass_any_budget():
    store, gateway, device = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    usage = Usage([_candidate(store, gateway=gateway, device=device)])            # jedna aktivní operace
    limits = _limits(global_limit=5, store_limit=5, gateway_limit=1)
    same_device = _candidate(store, priority=10, gateway=uuid.uuid4(), device=device)
    same_gateway = _candidate(store, priority=10, gateway=gateway)
    selection = select([same_device, same_gateway], usage, limits, CircuitView(), T0)
    assert {d.block.reason for d in selection.decisions} == {BlockReason.DEVICE_BUSY, BlockReason.GATEWAY_BUDGET}
    assert selection.released == []
    full = Usage([_candidate(uuid.uuid4()) for _ in range(5)])
    assert select([_candidate(store, priority=10)], full, limits, CircuitView(), T0).released == []


def test_aged_maintenance_eventually_beats_a_continuous_stream_of_live_work():
    store = uuid.uuid4()
    limits = _limits(global_limit=1, aging_seconds=300)
    fresh_live = [_candidate(store, priority=20) for _ in range(5)]
    young = _candidate(store, priority=40, due=T0 - timedelta(seconds=100))
    old = _candidate(store, priority=40, due=T0 - timedelta(seconds=700))        # 2 třídy výš -> 20... a starší
    assert select([*fresh_live, young], Usage(), limits, CircuitView(), T0).released[0].priority == 20
    assert select([*fresh_live, old], Usage(), limits, CircuitView(), T0).released[0] is old


def test_maintenance_share_and_verify_budget_are_separate_caps():
    stores = [uuid.uuid4() for _ in range(8)]
    limits = _limits(global_limit=20, maintenance_share=0.25, verify_limit=3)
    maintenance = [_candidate(store, priority=40) for store in stores for _ in range(5)]
    selection = select(maintenance, Usage(), limits, CircuitView(), T0)
    assert len(selection.released) == 5                            # 25 % z 20, zbytek kapacity zůstává volný
    live = [_candidate(store, priority=20) for store in stores for _ in range(5)]
    mixed = select([*maintenance, *live], Usage(), limits, CircuitView(), T0)
    assert Counter(item.priority for item in mixed.released) == {20: 20}          # vyšší priorita údržbu vytlačí
    verify = [_candidate(store, status="VERIFY_REQUIRED") for store in stores for _ in range(5)]
    queued = [_candidate(store) for store in stores for _ in range(5)]
    result = select([*verify, *queued], Usage(), limits, CircuitView(), T0)
    kinds = Counter(item.status for item in result.released)
    assert kinds["VERIFY_REQUIRED"] == 3 and kinds["QUEUED"] == 17                # bouře ověřování nevyčerpá odesílání


def test_hierarchical_budgets_and_scope_independence():
    provider_a, provider_b = uuid.uuid4(), uuid.uuid4()
    store, gateway_a, gateway_b = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    limits = _limits(global_limit=50, provider_overrides={provider_a: 3, provider_b: 2}, store_limit=4, gateway_limit=3)
    offered = ([_candidate(uuid.uuid4(), provider=provider_a) for _ in range(10)]
               + [_candidate(uuid.uuid4(), provider=provider_b) for _ in range(10)])
    by_provider = Counter(item.provider_connection_id for item in select(offered, Usage(), limits, CircuitView(), T0).released)
    assert by_provider == {provider_a: 3, provider_b: 2}           # A nečerpá kapacitu B
    # Dvě gateway jedné prodejny: A je plná, B jede dál — dokud nedojde rozpočet prodejny.
    usage = Usage([_candidate(store, gateway=gateway_a) for _ in range(3)])
    offered = [_candidate(store, gateway=gateway_a) for _ in range(5)] + [_candidate(store, gateway=gateway_b) for _ in range(5)]
    selection = select(offered, usage, _limits(store_limit=4, gateway_limit=3), CircuitView(), T0)
    assert [item.gateway_id for item in selection.released] == [gateway_b]        # 3 + 1 = rozpočet prodejny 4
    reasons = Counter(d.block.reason for d in selection.decisions if not d.released)
    assert reasons and set(reasons) <= {BlockReason.GATEWAY_BUDGET, BlockReason.STORE_BUDGET}


def test_open_circuit_blocks_only_its_scope_and_half_open_admits_one_probe():
    provider, store, gateway_a, gateway_b = uuid.uuid4(), uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    open_a = _fresh_circuit(f"GATEWAY:{gateway_a}")
    open_a.state, open_a.open_until = "OPEN", T0 + timedelta(seconds=30)
    behind_a = [_candidate(store, gateway=gateway_a, provider=provider) for _ in range(3)]
    behind_b = [_candidate(store, gateway=gateway_b, provider=provider) for _ in range(3)]
    selection = select([*behind_a, *behind_b], Usage(), _limits(), CircuitView([open_a]), T0)
    assert {item.gateway_id for item in selection.released} == {gateway_b} and len(selection.released) == 3
    assert {d.block.reason for d in selection.decisions if not d.released} == {BlockReason.CIRCUIT_OPEN}
    open_a.state, open_a.probe_operation_id = "HALF_OPEN", behind_a[1].id
    selection = select(behind_a, Usage(), _limits(), CircuitView([open_a]), T0)
    assert selection.released == [behind_a[1]]                    # právě jedna zkouška, nikdy "OPEN -> všechno"
    assert {d.block.reason for d in selection.decisions if not d.released} == {BlockReason.CIRCUIT_HALF_OPEN}


# ============================================================================== ZPŮSOBILÉ STAVY (DB)

def test_only_documented_states_are_eligible(db):
    topology = seed_topology(db, stores=1, gateways_per_store=12, prefix="test-")
    gateways = topology.gateway_ids
    future = _now() + timedelta(hours=1)

    def one(index, **options):
        return seed_operations(db, topology, per_gateway=1, gateways=[gateways[index]], **options)[0]

    eligible = {
        "queued_due": one(0), "retry_due": one(1, status="RETRY_WAIT"), "verify_due": one(2, status="VERIFY_REQUIRED"),
        "accepted_due": one(3, status="ACCEPTED"), "waiting_with_due_timer": one(4, status="WAITING_CONNECTIVITY"),
    }
    blocked = {
        "queued_not_due": one(5, due=future), "retry_not_due": one(6, status="RETRY_WAIT", due=future),
        "parked_waiting": one(7, parked=True), "verify_not_due": one(8, status="VERIFY_REQUIRED", due=future),
    }
    for index, status in enumerate(("FAILED", "CANCELLED", "CONFIRMED", "EXPIRED", "SUPERSEDED")):
        operation_id = one(9 if index < 3 else 10)
        _sql(db, "UPDATE hardware_operations SET status = :s, finished_at = now() WHERE id = :id", s=status, id=operation_id)
        blocked[status] = operation_id
    held = one(11)                                                # někdo ji právě drží (platný lease)
    _sql(db, "UPDATE hardware_operations SET lease_token = gen_random_uuid(), lease_owner = 'x', "
             "lease_expires_at = now() + interval '60 seconds' WHERE id = :id", id=held)

    result, sent = _tick(db)
    assert set(sent) == set(eligible.values())
    assert not set(sent) & (set(blocked.values()) | {held})
    assert _row(db, blocked["parked_waiting"]).status == "WAITING_CONNECTIVITY"
    # Uvolnění stav operace NEMĚNÍ — jen jí dá lease; o fyzickém kroku rozhodne executor.
    for name, operation_id in eligible.items():
        row = _row(db, operation_id)
        assert row.lease_token is not None and row.lease_owner.startswith("dispatcher:"), name
    assert _row(db, eligible["verify_due"]).status == "VERIFY_REQUIRED"


# ==================================================================================== FÉROVOST (DB)

def test_ten_stores_global_ten_store_two_no_starvation_no_overrun(db):
    topology = seed_topology(db, stores=10, prefix="test-")
    seed_operations(db, topology, per_gateway=30)
    limits = _limits(global_limit=10, store_limit=2)
    served, now, previous = Counter(), _now(), []
    for _ in range(12):
        complete(db, previous)                                    # executory doběhly, sloty jsou volné
        result, previous = _tick(db, limits, now=now)
        usage = active_usage(db, now)
        assert len(previous) == 10 and usage["total"] <= 10 and usage["store"] <= 2 and usage["device"] <= 1
        served.update(d.candidate.store_id for d in result.decisions if d.released)
        now += timedelta(seconds=5)
    assert set(served) == set(topology.store_ids)
    assert min(served.values()) == max(served.values()) == 12     # 120 slotů / 10 prodejen, přesně rovným dílem


def test_store_with_fifty_times_more_backlog_does_not_starve_the_rest(db):
    topology = seed_topology(db, stores=10, prefix="test-")
    hog = topology.store_ids[0]
    seed_operations(db, topology, per_gateway=4, gateways=[g for s in topology.store_ids[1:] for g in topology.gateways[s]])
    seed_operations(db, topology, per_gateway=9 * 4 * 50, gateways=topology.gateways[hog])      # 50x víc než ostatní dohromady
    limits = _limits(global_limit=10, store_limit=10, gateway_limit=10)
    served, now, previous = Counter(), _now(), []
    for _ in range(4):
        complete(db, previous)
        result, previous = _tick(db, limits, now=now)
        served.update(d.candidate.store_id for d in result.decisions if d.released)
        now += timedelta(seconds=5)
    assert all(served[store] == 4 for store in topology.store_ids[1:])            # malé fronty jsou celé odbavené
    assert served[hog] == 4                                       # velká dostala stejný díl, ne zbytek kapacity


def test_small_global_budget_reaches_every_one_of_150_stores(db):
    topology = seed_topology(db, stores=150, prefix="test-")
    seed_operations(db, topology, per_gateway=3)
    seed_operations(db, topology, per_gateway=600, gateways=topology.gateways[topology.store_ids[7]])
    limits = _limits(global_limit=10, store_limit=2)
    served, now, previous = Counter(), _now(), []
    for _ in range(30):                                           # 300 slotů pro 150 prodejen
        complete(db, previous)
        result, previous = _tick(db, limits, now=now)
        served.update(d.candidate.store_id for d in result.decisions if d.released)
        now += timedelta(seconds=5)
    counts = [served.get(store, 0) for store in topology.store_ids]
    print(f"\n[8A-2B-7 férovost] 150 prodejen: min {min(counts)}, max {max(counts)}, vyhladovělých {counts.count(0)}")
    assert counts.count(0) == 0 and min(counts) == 2 and max(counts) == 2


# ==================================================================================== ROZPOČTY (DB)

def test_global_budget_holds_without_completion_and_tick_is_bounded(db):
    topology = seed_topology(db, stores=20, gateways_per_store=2, prefix="test-")
    seed_operations(db, topology, per_gateway=15)                 # 600 způsobilých operací
    limits = _limits(global_limit=20)
    now = _now()
    first, sent = _tick(db, limits, now=now)
    assert len(sent) == 20 and len(first.released) == 20          # nikdy víc zpráv než volných slotů
    for _ in range(3):                                            # nic nedoběhlo -> nic dalšího se neuvolní
        again, more = _tick(db, limits, now=now)
        assert more == [] and again.active == 20
    assert active_usage(db, now)["total"] == 20
    complete(db, sent[:7])
    _result, refill = _tick(db, limits, now=now)
    assert len(refill) == 7 and active_usage(db, now)["total"] == 20


def test_provider_budgets_are_independent(db):
    provider_a = seed_topology(db, stores=4, prefix="test-", provider_limits={"max_concurrent_operations": 6})
    provider_b = seed_topology(db, stores=4, tenant_id=provider_a.tenant_id, prefix="test-",
                               provider_limits={"max_concurrent_operations": 2})
    seed_operations(db, provider_a, per_gateway=10)
    seed_operations(db, provider_b, per_gateway=10)
    result, _sent = _tick(db, _limits(global_limit=50, provider_limit=40))
    by_provider = Counter(d.candidate.provider_connection_id for d in result.decisions if d.released)
    assert by_provider == {provider_a.provider_id: 6, provider_b.provider_id: 2}
    # Další tick: oba providery jsou plné — jejich fronta se už ani nečte.
    again, more = _tick(db, _limits(global_limit=50, provider_limit=40))
    assert more == [] and again.candidates == 0 and again.blocked["PROVIDER_BUDGET"] > 0


def test_store_and_gateway_budgets_and_gateway_independence(db):
    topology = seed_topology(db, stores=2, gateways_per_store=2, prefix="test-")
    seed_operations(db, topology, per_gateway=10)
    now = _now()
    limits = _limits(global_limit=50, store_limit=3, gateway_limit=2)
    result, _sent = _tick(db, limits, now=now)
    released = [d.candidate for d in result.decisions if d.released]
    by_store = Counter(item.store_id for item in released)
    by_gateway = Counter(item.gateway_id for item in released)
    assert set(by_store.values()) == {3} and max(by_gateway.values()) <= 2
    usage = active_usage(db, now)
    assert usage["store"] <= 3 and usage["gateway"] <= 2
    # Gateway A prodejny je odstavená (OPEN): gateway B téže prodejny jede dál.
    complete(db, [item.id for item in released])
    store = topology.store_ids[0]
    gateway_a, gateway_b = topology.gateways[store]
    open_circuit(db, topology, gateway_id=gateway_a, now=now)
    result, _sent = _tick(db, limits, now=now)
    released = [d.candidate for d in result.decisions if d.released]
    assert gateway_a not in {item.gateway_id for item in released}
    assert Counter(item.gateway_id for item in released)[gateway_b] == 2


def test_one_physical_operation_per_device(db):
    topology = seed_topology(db, stores=1, prefix="test-")
    first = seed_operations(db, topology, per_gateway=1)[0]
    device_id = _row(db, first).device_id
    db.execute(text(
        "INSERT INTO hardware_operations (id, tenant_id, store_id, provider_connection_id, gateway_id, device_id, kind, "
        "semantics_class, status, priority, idempotency_key, next_attempt_at) SELECT gen_random_uuid(), tenant_id, store_id, "
        "provider_connection_id, gateway_id, device_id, 'RESET', 'COMMAND', 'QUEUED', 10, md5(random()::text), "
        "now() - interval '5 seconds' FROM hardware_operations WHERE id = :id"), {"id": first})
    db.commit()
    now = _now()
    result, sent = _tick(db, now=now)
    assert len(sent) == 1 and active_usage(db, now)["device"] == 1
    assert [d.block.reason for d in result.decisions if not d.released] == [BlockReason.DEVICE_BUSY]
    _again, more = _tick(db, now=now)                              # první stále běží -> druhá na zařízení nesmí
    assert more == []
    complete(db, sent)
    _third, last = _tick(db, now=now)
    assert len(last) == 1 and _row(db, last[0]).device_id == device_id


def test_verification_and_maintenance_caps_in_the_database(db):
    topology = seed_topology(db, stores=6, prefix="test-")
    seed_operations(db, topology, per_gateway=5, status="VERIFY_REQUIRED")
    seed_operations(db, topology, per_gateway=5)
    seed_operations(db, topology, per_gateway=5, priority=40)
    now = _now()
    limits = _limits(global_limit=20, verify_limit=4, maintenance_share=0.25)
    result, _sent = _tick(db, limits, now=now)
    released = [d.candidate for d in result.decisions if d.released]
    assert sum(1 for item in released if item.verification) == 4
    assert sum(1 for item in released if item.priority == 40) == 0 and len(released) == 20      # živé změny mají přednost
    again, _more = _tick(db, limits, now=now)
    assert again.released == []


# ============================================================================ HRANICE DISPATCHER–CELERY

def test_claim_is_committed_before_publish_and_no_lock_is_held(db):
    topology = seed_topology(db, stores=3, prefix="test-")
    operations = seed_operations(db, topology, per_gateway=2)
    seen = []

    def release(operation_id, token):
        # Jiné spojení vidí commitnutý lease a řádek není zamčený (NOWAIT by jinak selhal).
        with SessionLocal() as other:
            row = other.execute(text("SELECT lease_token, status FROM hardware_operations WHERE id = :id FOR UPDATE NOWAIT"),
                                {"id": operation_id}).one()
            seen.append((row.lease_token == token, row.status, db.in_transaction()))
            other.rollback()

    result = dispatch_tick(db, release, limits=_limits())
    assert len(seen) == len(operations) == result.published
    assert all(matches and status == "QUEUED" and not in_tx for matches, status, in_tx in seen)


def test_publish_failure_loses_nothing_and_the_next_tick_retries(db):
    topology = seed_topology(db, stores=4, prefix="test-")
    operations = set(seed_operations(db, topology, per_gateway=2))
    now = _now()

    def broken(_operation_id, _token):
        raise ConnectionError("broker down")

    result = dispatch_tick(db, broken, now=now, limits=_limits())
    assert (len(result.released), result.published, result.publish_failed) == (8, 0, 8)
    rows = db.query(HardwareOperation).filter(HardwareOperation.id.in_(operations)).populate_existing().all()
    assert {row.status for row in rows} == {"QUEUED"} and all(row.lease_token is None for row in rows)   # lease vrácen
    assert active_usage(db, now)["total"] == 0
    # Hned znovu nic (krátký odstup, žádná smyčka nad mrtvým brokerem); po odstupu vše znovu.
    _soon, none = _tick(db, now=_now())
    assert none == []
    _later, sent = _tick(db, now=_now() + timedelta(seconds=30))
    assert set(sent) == operations


def test_lost_message_is_recovered_by_lease_expiry_and_old_token_is_dead(db, caplog):
    topology = seed_topology(db, stores=1, prefix="test-")
    operation_id = seed_operations(db, topology, per_gateway=1)[0]
    now = _now()
    first = dispatch_tick(db, lambda *_: None, now=now, limits=_limits(), config=TickConfig(lease_seconds=60))
    old_token = first.released[0][1]
    _held, none = _tick(db, now=now + timedelta(seconds=59))
    assert none == []                                             # lease dispatcheru platí -> žádné druhé uvolnění
    with caplog.at_level(logging.WARNING, logger="app.services.hardware_dispatcher"):
        second = dispatch_tick(db, lambda *_: None, now=now + timedelta(seconds=61), limits=_limits())
    assert second.recovered == 1 and [op for op, _ in second.released] == [operation_id]
    # 8A-SCALE-1G/15: propadlé převzetí je v logu dohledatelné — ID a vlastník (dispatcher = executor ho nezačal).
    expired = [r for r in caplog.records if r.getMessage() == "hardware_dispatch_leases_expired"]
    assert len(expired) == 1 and expired[0].count == 1
    assert expired[0].operations[0]["id"] == str(operation_id) and expired[0].operations[0]["owner"].startswith("dispatcher:")
    new_token = second.released[0][1]
    assert new_token != old_token
    # Zpráva se starým tokenem (dorazila pozdě) operaci nepřevezme.
    assert hw_ops.claim_operation(db, operation_id, dispatch_token=old_token, now=now + timedelta(seconds=62)) is None
    assert _row(db, operation_id).lease_token == new_token


def test_database_failure_during_claim_releases_nothing(db, monkeypatch):
    topology = seed_topology(db, stores=3, prefix="test-")
    operations = seed_operations(db, topology, per_gateway=2)
    monkeypatch.setattr(hardware_dispatcher, "_CLAIM", text("SELECT 1 / (:owner::text = '')::int, :ids, :tokens, :expires"))
    sent = []
    with pytest.raises(Exception):
        dispatch_tick(db, lambda operation_id, token: sent.append(operation_id), limits=_limits())
    assert sent == []                                             # nic "uvolněného" jen v paměti
    rows = db.query(HardwareOperation).filter(HardwareOperation.id.in_(operations)).populate_existing().all()
    assert all(row.lease_token is None and row.status == "QUEUED" for row in rows)
    monkeypatch.undo()
    _result, recovered = _tick(db)
    assert set(recovered) == set(operations)                      # další tick pokračuje z PostgreSQL


def test_database_failure_during_candidate_selection_is_not_treated_as_dispatch(db, monkeypatch):
    topology = seed_topology(db, stores=2, prefix="test-")
    operations = seed_operations(db, topology, per_gateway=2)
    monkeypatch.setattr(hardware_dispatcher, "_CANDIDATES", text("SELECT 1 / 0"))
    with pytest.raises(Exception):
        _tick(db)
    assert db.query(HardwareOperation).filter(HardwareOperation.id.in_(operations), HardwareOperation.lease_token.isnot(None)).count() == 0


def test_three_concurrent_dispatchers_never_double_claim_or_overrun(db):
    topology = seed_topology(db, stores=12, gateways_per_store=2, prefix="test-")
    seed_operations(db, topology, per_gateway=10)                 # 240 operací
    limits = _limits(global_limit=15, store_limit=3, gateway_limit=2)
    now = _now()
    claimed, skipped, errors, barrier = [], [], [], threading.Barrier(3)
    lock = threading.Lock()

    def dispatcher(name):
        try:
            with SessionLocal() as session:
                barrier.wait(timeout=10)
                for _ in range(6):
                    result = dispatch_tick(session, lambda *_: None, now=now, limits=limits, owner=name)
                    with lock:
                        claimed.extend(operation_id for operation_id, _token in result.released)
                        skipped.append(result.skipped)
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=dispatcher, args=(f"dispatcher-{name}",)) for name in "ABC"]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=60)
    assert not errors
    assert len(claimed) == len(set(claimed)) == 15                # žádná operace dvakrát, nikdy přes rozpočet
    usage = active_usage(db, now)
    assert usage["total"] == 15 and usage["store"] <= 3 and usage["gateway"] <= 2 and usage["device"] <= 1


def test_concurrent_tick_is_skipped_not_queued(db):
    topology = seed_topology(db, stores=1, prefix="test-")
    seed_operations(db, topology, per_gateway=1)
    with SessionLocal() as holder:
        assert circuits.lock_sweep(holder)                        # jiný tick právě běží (8A-SCALE-1F: zámek sweepu)
        result, sent = _tick(db)
        assert result.skipped == "concurrent_tick" and sent == []
        holder.rollback()
    _result, sent = _tick(db)
    assert len(sent) == 1


def test_expired_leases_are_recovered_in_bounded_batches(db):
    topology = seed_topology(db, stores=2, prefix="test-")
    operations = seed_operations(db, topology, per_gateway=10)
    _sql(db, "UPDATE hardware_operations SET status = 'DISPATCHING', lease_token = gen_random_uuid(), lease_owner = 'dead', "
             "lease_expires_at = now() - interval '5 seconds', next_attempt_at = NULL WHERE id = ANY(:ids)", ids=operations)
    result = dispatch_tick(db, lambda *_: None, limits=_limits(global_limit=3), config=TickConfig(recovery_batch=8))
    assert result.recovered == 8 and len(result.released) == 3     # dávka, ne celý backlog; rozpočet dál platí
    statuses = Counter(row.status for row in db.query(HardwareOperation).filter(HardwareOperation.id.in_(operations)).populate_existing())
    assert statuses == {"QUEUED": 8, "DISPATCHING": 12}


# ================================================================ PŘÍMÉ PROVEDENÍ A PROVEDENÍ PŘES DISPATCHER

@pytest.fixture()
def site(db, tenant, store):
    """Prodejna A se dvěma gateway (a1, a2), prodejna B (b) — zařízení simulátoru s produktem a šablonou."""
    _template(db, tenant, "BASIC", TemplateRole.BASIC.value)
    product = _product(db, tenant, base_price=Decimal("20.00"))
    store_b = _store(db, tenant, "D7 B")
    a1 = _business_device(db, tenant, product=product, store=store)
    second = Gateway(tenant_id=tenant.id, store_id=store.id, provider_connection_id=a1.provider_connection_id,
                     name="D7 second gateway", kind="DEDICATED_GATEWAY", lifecycle_status="ACTIVE")
    db.add(second)
    db.commit()
    a2 = ESLDevice(tenant_id=tenant.id, hardware_id=f"D7-{uuid.uuid4().hex[:10]}", adapter_type="simulator", display_width=296,
                   display_height=128, display_colors=[], store_id=store.id, assigned_product_id=product.id,
                   status=ESLStatus.UNKNOWN, gateway_id=second.id)
    db.add(a2)
    db.commit()
    b = _business_device(db, tenant, product=product, store=store_b)
    site = SimpleNamespace(tenant=tenant, store_a=store, store_b=store_b, product=product, a1=a1, a2=a2, b=b,
                           cid=a1.provider_connection_id, gw_a1=a1.gateway_id, gw_a2=second.id)
    yield site
    for device in (a1, a2, b):
        _sim().clear_failure_injection(device.hardware_id, connection_id=site.cid)
        _sim().set_online(device.hardware_id, True, connection_id=site.cid)
    for store_id in (store.id, store_b.id):
        _sim().set_store_online(site.cid, store_id, True)
    for gateway_id in (site.gw_a1, site.gw_a2, b.gateway_id):
        _sim().set_gateway_online(site.cid, gateway_id, True)


def _job(db, site, *names, reason="TEST") -> dict:
    devices = [getattr(site, name) for name in names]
    job = create_update_job(db, tenant_id=site.tenant.id, device_ids=[d.id for d in devices], requested_by=None, reason=reason)
    process_update_job(db, job)
    items = {i.esl_device_id: i for i in db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).populate_existing()}
    for device in devices:
        db.refresh(device)
    return {name: items[getattr(site, name).id] for name in names}


def _open_operation(db, device) -> HardwareOperation:
    return (db.query(HardwareOperation).filter(HardwareOperation.device_id == device.id, HardwareOperation.kind == "SET_DISPLAY")
            .order_by(HardwareOperation.created_at.desc()).populate_existing().first())


def _submits(db, operation_id) -> int:
    return db.query(HardwareOperationAttempt).filter(
        HardwareOperationAttempt.operation_id == operation_id, HardwareOperationAttempt.attempt_kind == "SUBMIT",
        HardwareOperationAttempt.send_boundary_at.isnot(None)).count()


def test_normal_update_runs_directly_with_its_priority_and_leaves_no_circuit(db, site, io):
    items = _job(db, site, "a1", "a2", "b", reason="MANUAL_PRICE_CHANGE")
    assert {item.status for item in items.values()} == {JobStatus.SUCCESS}
    operation = _open_operation(db, site.a1)
    assert (operation.status, operation.priority) == ("CONFIRMED", Priority.LIVE_PRICE_CHANGE)
    assert io.clean() and db.query(HardwareCircuit).count() == 0
    manual = _job(db, site, "a1", reason="MANUAL")
    assert manual["a1"].status == JobStatus.SUCCESS


def test_direct_execution_is_deferred_when_budget_is_exhausted_and_dispatcher_delivers(db, site, io, monkeypatch):
    monkeypatch.setattr(settings, "HW_DISPATCH_STORE_LIMIT", 2)
    monkeypatch.setattr(settings, "HW_DISPATCH_DIRECT_SHARE", 0.5)    # přímo smí jen 1 ze 2 slotů prodejny
    # Slot prodejny A právě drží jiná fyzická operace (zařízení a2).
    busy = hw_ops.create_operation(db, site.a2, HardwareOperationKind.IDENTIFY)
    db.commit()
    assert hw_ops.claim_operation(db, busy.id) is not None
    io.calls.clear()
    items = _job(db, site, "a1", "b")
    assert items["b"].status == JobStatus.SUCCESS                  # jiná prodejna má kapacitu
    operation = _open_operation(db, site.a1)
    assert (operation.status, items["a1"].status) == ("QUEUED", JobStatus.PROCESSING)
    assert operation.next_attempt_at <= _now() and _submits(db, operation.id) == 0     # trvalá, neodeslaná, splatná hned
    # Dispatcher (plný rozpočet) ji doručí, jakmile to rozpočet dovolí — tady hned (2 sloty, 1 obsazený).
    result = dispatch_hardware_operations(db)
    assert [op for op, _ in result.released] == [operation.id]
    db.refresh(items["a1"])
    assert (_row(db, operation.id).status, items["a1"].status) == ("CONFIRMED", JobStatus.SUCCESS)
    assert io.clean()


def test_second_operation_on_a_busy_device_is_not_executed_directly(db, site, io):
    display = hw_ops.create_operation(db, site.a1, HardwareOperationKind.IDENTIFY)
    db.commit()
    assert hw_ops.claim_operation(db, display.id) is not None      # první operace na zařízení právě běží
    second = hw_ops.create_operation(db, site.a1, HardwareOperationKind.IDENTIFY)
    db.commit()
    io.calls.clear()
    run = hw_ops.run_operation(db, second.id)
    assert run.steps == 0 and io.calls == [] and _row(db, second.id).status == "QUEUED"


def test_duplicate_dispatch_delivery_submits_once(db, site, io):
    operation = hw_ops.create_operation(db, site.a1, HardwareOperationKind.IDENTIFY)
    db.commit()
    _sql(db, "UPDATE hardware_operations SET next_attempt_at = now() - interval '1 second' WHERE id = :id", id=operation.id)
    delivered = []
    dispatch_tick(db, lambda operation_id, token: delivered.append((operation_id, token)), limits=_limits())
    (operation_id, token), = delivered
    io.calls.clear()
    first = run_operation_and_settle(db, operation_id, dispatch_token=token)
    second = run_operation_and_settle(db, operation_id, dispatch_token=token)   # Celery doručil zprávu dvakrát
    assert (first.submits, second.steps) == (1, 0) and len(io.submits) == 1
    assert _row(db, operation_id).status == "CONFIRMED"


def test_celery_outage_keeps_operations_and_never_duplicates_a_send(db, site, io):
    operation = hw_ops.create_operation(db, site.a1, HardwareOperationKind.IDENTIFY)
    db.commit()
    _sql(db, "UPDATE hardware_operations SET next_attempt_at = now() - interval '1 second' WHERE id = :id", id=operation.id)
    now = _now()
    lost = []
    # Workery stojí: zprávy se "odešlou", ale nikdo je nezpracuje. Dispatcher dál respektuje rozpočty.
    for step in range(3):
        result = dispatch_tick(db, lambda operation_id, token: lost.append((operation_id, token)),
                               now=now + timedelta(seconds=70 * step), limits=_limits(), config=TickConfig(lease_seconds=60))
        assert len(result.released) == 1
    io.calls.clear()
    assert _row(db, operation.id).status == "QUEUED" and len(lost) == 3
    # Workery jsou zpět a zpracují VŠECHNY tři nahromaděné zprávy: provede se jen ta s platným tokenem.
    runs = [run_operation_and_settle(db, operation_id, dispatch_token=token) for operation_id, token in lost]
    assert sum(run.submits for run in runs) == 1 and len(io.submits) == 1
    assert _row(db, operation.id).status == "CONFIRMED"


def test_worker_crash_after_send_is_verified_by_the_dispatcher_never_resent(db, site, io):
    operation = hw_ops.create_operation(db, site.a1, HardwareOperationKind.PROVISION)
    _sql(db, "UPDATE esl_devices SET lifecycle_status = 'PROVISIONING' WHERE id = :id", id=site.a1.id)
    claim = hw_ops.claim_operation(db, operation.id, cross_boundary=True)       # hranice odeslání překročena...
    assert claim is not None and _row(db, operation.id).status == "SUBMITTED"
    _sql(db, "UPDATE hardware_operations SET lease_expires_at = now() - interval '1 second' WHERE id = :id", id=operation.id)
    io.calls.clear()                                                            # ...a worker spadl
    result = dispatch_hardware_operations(db)
    assert result.recovered == 1 and [op for op, _ in result.released] == [operation.id]
    assert io.submits == [] and "query" in io.kinds()                           # další krok byl DOTAZ


# ==================================================================== CIRCUIT BREAKER NA SIMULÁTORU

def test_gateway_outage_opens_only_its_circuit_parks_work_probes_once_and_recovers(db, site, io, monkeypatch):
    monkeypatch.setattr(settings, "HW_CIRCUIT_FAILURE_THRESHOLD", 2)
    monkeypatch.setattr(settings, "HW_DISPATCH_RAMP_SECONDS", 0.0)
    key = f"GATEWAY:{site.gw_a1}"
    _sim().set_gateway_online(site.cid, site.gw_a1, False)

    items = _job(db, site, "a1", "a2", "b")
    operation = _open_operation(db, site.a1)
    assert (items["a1"].status, items["a2"].status, items["b"].status) == (JobStatus.RETRYING, JobStatus.SUCCESS, JobStatus.SUCCESS)
    assert (operation.status, operation.failure_class, operation.failure_code) == ("WAITING_CONNECTIVITY", "UNREACHABLE", "GATEWAY_OFFLINE")
    assert operation.next_attempt_at is not None                   # circuit je zavřený: zkusí se znovu po termínu
    assert (_circuit(db, key).state, _circuit(db, key).failure_count) == ("CLOSED", 1)

    _job(db, site, "a1")                                           # druhé selhání v okně -> OPEN
    circuit = _circuit(db, key)
    assert circuit.state == "OPEN" and circuit.open_until > _now() and circuit.reason == "GATEWAY_OFFLINE"
    sends = _submits(db, operation.id)
    assert sends == 2

    # Další práce pro tento rozsah se fyzicky NEODEŠLE: zaparkuje se.
    io.calls.clear()
    parked = _job(db, site, "a1")
    operation = _row(db, operation.id)
    assert (operation.status, operation.next_attempt_at, operation.failure_code) == ("WAITING_CONNECTIVITY", None, "GATEWAY_CIRCUIT_OPEN")
    assert operation.priority == Priority.RECONNECT_CATCHUP and parked["a1"].status == JobStatus.RETRYING
    assert io.calls == [] and _submits(db, operation.id) == sends
    # Druhá gateway téže prodejny i jiná prodejna jedou dál; širší circuit se neotevřel.
    assert {item.status for item in _job(db, site, "a2", "b").values()} == {JobStatus.SUCCESS}
    assert [c.scope_key for c in circuits.circuit_overview(db)] == [key]
    assert db.get(ESLProviderConnection, site.cid).circuit_state == "CLOSED"

    # Dispatcher přes OPEN circuit nic nepustí — ani po obnově gateway, dokud nenastane termín zkoušky.
    _sim().set_gateway_online(site.cid, site.gw_a1, True)
    io.calls.clear()
    result = dispatch_hardware_operations(db)
    assert result.released == [] and io.calls == [] and _circuit(db, key).state == "OPEN"

    # Termín zkoušky: HALF_OPEN, právě JEDNA zkušební operace; úspěch circuit zavře.
    _sql(db, "UPDATE hardware_circuits SET open_until = now() - interval '1 second' WHERE scope_key = :k", k=key)
    result = dispatch_hardware_operations(db)
    assert result.probes == 1 and [op for op, _ in result.released] == [operation.id]
    assert len(io.submits) == 1 and _row(db, operation.id).status == "CONFIRMED"
    circuit = _circuit(db, key)
    assert (circuit.state, circuit.open_count, circuit.failure_count) == ("CLOSED", 0, 0)
    db.refresh(site.a1)
    assert site.a1.sync_status == SyncStatus.IN_SYNC and io.clean()


def test_failed_probe_reopens_the_circuit_with_backoff(db, site, io, monkeypatch):
    monkeypatch.setattr(settings, "HW_CIRCUIT_FAILURE_THRESHOLD", 1)
    key = f"GATEWAY:{site.gw_a1}"
    _sim().set_gateway_online(site.cid, site.gw_a1, False)
    _job(db, site, "a1")                                           # práh 1 -> OPEN
    first = _circuit(db, key)
    first_duration = (first.open_until - first.opened_at).total_seconds()
    assert first.state == "OPEN"
    _job(db, site, "a1")                                           # zaparkováno
    operation = _open_operation(db, site.a1)
    _sql(db, "UPDATE hardware_circuits SET open_until = now() - interval '1 second' WHERE scope_key = :k", k=key)
    io.calls.clear()
    result = dispatch_hardware_operations(db)                      # zkouška — gateway je stále offline
    assert result.probes == 1 and len(io.submits) == 1
    again = _circuit(db, key)
    assert again.state == "OPEN" and again.open_count == 2
    base = settings.HW_CIRCUIT_OPEN_SECONDS
    assert base <= first_duration <= base + 5 and 2 * base <= (again.open_until - again.opened_at).total_seconds() <= 2 * base + 5
    assert _row(db, operation.id).status == "WAITING_CONNECTIVITY"
    io.calls.clear()
    assert dispatch_hardware_operations(db).released == [] and io.calls == []   # žádné další pokusy do termínu


def test_store_outage_is_isolated_to_the_store(db, site, io, monkeypatch):
    monkeypatch.setattr(settings, "HW_CIRCUIT_FAILURE_THRESHOLD", 2)
    _sim().set_store_online(site.cid, site.store_a.id, False)
    items = _job(db, site, "a1", "a2", "b")                        # dvě selhání prodejny A (různé gateway)
    assert items["b"].status == JobStatus.SUCCESS
    key = f"STORE:{site.cid}:{site.store_a.id}"
    assert _circuit(db, key).state == "OPEN"
    assert [c.scope_key for c in circuits.circuit_overview(db)] == [key]         # žádná gateway ani provider
    io.calls.clear()
    blocked = _job(db, site, "a1", "a2")
    assert io.calls == [] and {item.status for item in blocked.values()} == {JobStatus.RETRYING}
    assert _job(db, site, "b")["b"].status == JobStatus.SUCCESS    # prodejna B jede dál


def test_one_failing_device_never_opens_a_circuit(db, site, io):
    _sim().set_always_fail(site.a1.hardware_id, True, connection_id=site.cid)
    for _ in range(settings.HW_CIRCUIT_FAILURE_THRESHOLD + 2):
        assert _job(db, site, "a1")["a1"].status == JobStatus.FAILED
    _sim().set_always_fail(site.a1.hardware_id, False, connection_id=site.cid)
    _sim().set_online(site.a1.hardware_id, False, connection_id=site.cid)        # a zařízení, které neodpovídá
    for _ in range(settings.HW_CIRCUIT_FAILURE_THRESHOLD + 2):
        _job(db, site, "a1")
    assert circuits.circuit_overview(db) == []
    assert db.query(HardwareCircuit).filter(HardwareCircuit.state != "CLOSED").count() == 0
    assert {item.status for item in _job(db, site, "a2", "b").values()} == {JobStatus.SUCCESS}


def test_provider_credential_failure_isolates_that_provider(db, site, io, scripted):  # noqa: F811
    world = scripted(_Scripted(
        operations={OperationKind.IDENTIFY},
        respond=lambda request: SubmitOutcome(request.request_id, OutcomeClass.AUTH_FAILED, error_code="AUTH_FAILED", message="401"),
    ))
    first = _command(db, world.device)
    hw_ops.run_operation(db, first)
    key = f"PROVIDER_CONNECTION:{world.connection.id}"
    circuit = _circuit(db, key)
    assert circuit.state == "OPEN" and circuit.reason == "AUTH_FAILED"
    db.refresh(world.connection)
    assert (world.connection.circuit_state, world.connection.last_error_class) == ("OPEN", "AUTH_FAILED")   # přehled pro správu
    # Další příkaz pro tohoto providera se neodešle; čeká na konektivitu.
    second = _command(db, world.device)
    run = hw_ops.run_operation(db, second)
    assert run.steps == 0 and len(world.adapter.submitted) == 1
    assert _row(db, second).status == "WAITING_CONNECTIVITY"
    # Provider simulátoru (jiná connection) funguje dál.
    assert _job(db, site, "a1")["a1"].status == JobStatus.SUCCESS


def test_rate_limit_is_never_retried_before_retry_after(db, site, io):
    _sim().set_rate_limit_next_n_updates(site.a1.hardware_id, 1, retry_after=30.0, connection_id=site.cid)
    start = _now()
    assert _job(db, site, "a1")["a1"].status == JobStatus.RETRYING
    operation = _open_operation(db, site.a1)
    assert (operation.status, operation.failure_class) == ("RETRY_WAIT", "RATE_LIMITED")
    assert operation.next_attempt_at >= start + timedelta(seconds=30)
    throttle = _circuit(db, f"PROVIDER_CONNECTION:{site.cid}")
    assert throttle.state == "CLOSED" and throttle.throttle_level == 1 and throttle.throttled_until >= start + timedelta(seconds=30)
    assert db.query(HardwareCircuit).filter(HardwareCircuit.state != "CLOSED").count() == 0   # rate limit není porucha
    io.calls.clear()
    # Před retry_after: žádný fyzický pokus — ani tickem, ani novým požadavkem, ani jiným zařízením téhož providera.
    for seconds in (0, 10, 29):
        assert dispatch_hardware_operations(db, now=start + timedelta(seconds=seconds)).released == []
    _job(db, site, "a1")
    deferred = _job(db, site, "a2")
    assert io.submits == [] and deferred["a2"].status == JobStatus.PROCESSING
    assert _open_operation(db, site.a2).next_attempt_at >= throttle.throttled_until
    # Po retry_after (+ ohraničený jitter) dispatcher obě doručí.
    result = dispatch_hardware_operations(db, now=_now() + timedelta(seconds=40))
    assert len(result.released) == 2 and len(io.submits) == 2, (result.as_dict(), [(d.candidate.status, d.block) for d in result.decisions])
    assert _row(db, operation.id).status == "CONFIRMED" and _open_operation(db, site.a2).status == "CONFIRMED"


def test_circuit_state_and_queue_survive_a_redis_flush(db):
    import redis

    topology = seed_topology(db, stores=2, prefix="test-")
    blocked_store, healthy_store = topology.store_ids
    blocked = seed_operations(db, topology, per_gateway=5, gateways=topology.gateways[blocked_store])
    healthy = seed_operations(db, topology, per_gateway=5, gateways=topology.gateways[healthy_store])
    key = open_circuit(db, topology, gateway_id=topology.gateways[blocked_store][0])
    redis.Redis.from_url(settings.REDIS_URL).flushdb()             # "restart" Redis: vše v něm je pryč
    redis.Redis.from_url(settings.CELERY_BROKER_URL).flushdb()
    result, sent = _tick(db)
    assert set(sent) == set(healthy) and result.parked == 5        # OPEN circuit dál platí
    assert _circuit(db, key).state == "OPEN"
    rows = db.query(HardwareOperation).filter(HardwareOperation.id.in_(blocked)).populate_existing().all()
    assert {(row.status, row.next_attempt_at) for row in rows} == {("WAITING_CONNECTIVITY", None)}
    assert len({*blocked, *healthy}) == 10                         # žádná operace nezmizela


# ================================================================================ UVOLNĚNÍ PO OBNOVĚ

def _close(db, key: str, now: datetime, *, ramp_seconds: float) -> None:
    _sql(db, "UPDATE hardware_circuits SET state = 'CLOSED', open_count = 0, open_until = NULL, closed_at = :now, "
             "ramp_until = :ramp, release_pending = true WHERE scope_key = :k",
         now=now, ramp=now + timedelta(seconds=ramp_seconds) if ramp_seconds else None, k=key)


def test_reconnect_release_is_bounded_jittered_and_ramped(db):
    topology = seed_topology(db, stores=1, prefix="test-")
    gateway = topology.gateway_ids[0]
    operations = seed_operations(db, topology, per_gateway=2000, parked=True)
    start = _now()
    key = open_circuit(db, topology, gateway_id=gateway, now=start)
    limits = _limits(global_limit=40, gateway_limit=20)
    # 8A-SCALE-1F: uvolňování NABÍHÁ — 10 operací/s, po 30 s bez chyb dvojnásobek, strop = rozpočet gateway (20/s).
    rules = CircuitPolicy(ramp_seconds=60, jitter_seconds=5, ramp_start_per_second=10, ramp_step_seconds=30)
    config = TickConfig(jitter_seconds=5, ramp_window_seconds=10)
    for _ in range(3):                                             # za otevřeným circuitem se neuvolní nic
        result, sent = _tick(db, limits, now=start, policy=rules, config=config)
        assert sent == [] and result.reconnect_released == 0

    _close(db, key, start, ramp_seconds=60)
    now, previous, timeline, total, released_per_tick = start, [], [], 0, []
    for _ in range(400):
        complete(db, previous)
        result, previous = _tick(db, limits, now=now, policy=rules, config=config)
        elapsed = (now - start).total_seconds()
        # rychlost × 5 s ticku: 10/s (první tick jen jedna sekunda práce), po 30 s 20/s — nikdy 2000 naráz
        assert result.reconnect_released <= (10 if elapsed == 0 else 50 if elapsed < 30 else 100)
        released_per_tick.append((elapsed, result.reconnect_released))
        assert len(previous) <= 20 and active_usage(db, now)["gateway"] <= 20
        timeline.append((round((now - start).total_seconds()), len(previous)))
        total += len(previous)
        if total == len(operations):
            break
        now += timedelta(seconds=5)
    assert total == len(operations)                                # všechno nakonec doručeno
    released = dict(timeline)
    assert released[0] <= 1 and released[5] <= 2 and released[30] <= 10      # náběh: 1 -> 20 během 60 s
    assert max(count for _second, count in timeline) == 20
    circuit = _circuit(db, key)
    assert circuit.release_pending is False and circuit.ramp_rate is None      # náběh skončil s poslední operací
    assert dict(released_per_tick)[0] == 10 and dict(released_per_tick)[5] == 50
    assert max(count for elapsed, count in released_per_tick if elapsed >= 30) == 100          # zdvojnásobeno
    # Jitter: uvolněné operace nedostaly stejný okamžik.
    complete(db, previous)
    _close(db, key, now, ramp_seconds=0)
    seed_operations(db, topology, per_gateway=50, parked=True)
    _tick(db, _limits(global_limit=1), now=now, policy=rules, config=config)
    _tick(db, _limits(global_limit=1), now=now + timedelta(seconds=5), policy=rules, config=config)
    due = [row.next_attempt_at for row in db.query(HardwareOperation).filter(
        HardwareOperation.status == "WAITING_CONNECTIVITY", HardwareOperation.next_attempt_at.isnot(None)).populate_existing()]
    assert len(set(due)) > 40 and all(now <= value <= now + timedelta(seconds=10) for value in due)


def test_reconnect_does_not_resurrect_superseded_or_cancelled_work(db):
    topology = seed_topology(db, stores=1, prefix="test-")
    operations = seed_operations(db, topology, per_gateway=6, parked=True)
    now = _now()
    key = open_circuit(db, topology, gateway_id=topology.gateway_ids[0], now=now)
    _sql(db, "UPDATE hardware_operations SET status = 'SUPERSEDED', finished_at = now() WHERE id = ANY(:ids)", ids=operations[:2])
    _sql(db, "UPDATE hardware_operations SET status = 'CANCELLED', finished_at = now() WHERE id = ANY(:ids)", ids=operations[2:4])
    _close(db, key, now, ramp_seconds=0)
    sent = []
    for step in range(4):
        _result, more = _tick(db, now=now + timedelta(seconds=10 * step))
        sent.extend(more)
    assert set(sent) == set(operations[4:])


def test_parked_work_behind_another_open_scope_stays_parked(db):
    topology = seed_topology(db, stores=1, gateways_per_store=2, prefix="test-")
    gateway_a, gateway_b = topology.gateway_ids
    seed_operations(db, topology, per_gateway=5, parked=True)
    now = _now()
    key_a = open_circuit(db, topology, gateway_id=gateway_a, now=now)
    open_circuit(db, topology, now=now)                            # i celá connection je odstavená
    _close(db, key_a, now, ramp_seconds=0)                         # gateway A už je v pořádku, connection ne
    result, sent = _tick(db, now=now + timedelta(seconds=10))
    assert sent == [] and result.reconnect_released == 0
    assert db.query(HardwareOperation).filter(HardwareOperation.status == "WAITING_CONNECTIVITY",
                                              HardwareOperation.next_attempt_at.is_(None)).count() == 10


# ====================================================================================== SQL A INDEXY

def test_tick_cost_does_not_grow_with_stores_or_backlog(db):
    def cost(stores: int, per_gateway: int) -> int:
        with SessionLocal() as session:
            _reset(session)
        topology = seed_topology(db, stores=stores, gateways_per_store=2, prefix="test-")
        seed_operations(db, topology, per_gateway=per_gateway)
        _tick(db, _limits(global_limit=10, store_limit=2))        # zahřátí
        with SqlCount(engine) as counter:
            result, sent = _tick(db, _limits(global_limit=20, store_limit=2))
        assert len(sent) == 10 and result.candidates <= 200
        per_table = [s for s in counter.statements if "FROM stores" in s or "esl_devices" in s]
        # 8A-2B-11: JEDINÝ dotaz nad `stores` je množinové čtení režimů prodejen mimo LIVE — jeden na tick
        # (částečný index), nikdy na prodejnu ani na zařízení. Nad `esl_devices` se dál nečte nic.
        # 8A-2B-11B: týž příkaz nese i konfiguraci zákonných náležitostí tenantů (UNION ALL) — pořád jeden na tick.
        assert len(per_table) == 1 and "FROM stores WHERE dispatch_mode <> 'LIVE'" in per_table[0]
        assert "tenant_price_compliance" in per_table[0] and "esl_devices" not in per_table[0]
        return counter.count

    small, large = cost(10, 5), cost(150, 20)                      # 100 vs. 6000 operací
    print(f"\n[8A-2B-7 SQL] tick: {small} příkazů při 10 prodejnách, {large} při 150 prodejnách")
    # 8A-SCALE-1F: 16 = sweep 5 (zámek sweepu, propadlá převzetí, osiřelé pokusy, termíny, circuity) + 2 (skupiny,
    # aktivní) + výběr skupiny 9 (stav skupiny, circuity, řady, kandidáti, zámek rozpočtů, aktivní pod zámkem,
    # režimy prodejen, převzetí, kurzor). Pevné číslo na skupinu rozpočtu — neroste s prodejnami ani s frontou.
    assert small == large == 16


def test_dispatcher_queries_use_their_partial_indexes(db):
    topology = seed_topology(db, stores=30, gateways_per_store=2, prefix="test-")
    seed_operations(db, topology, per_gateway=40)
    seed_operations(db, topology, per_gateway=40, parked=True)
    db.execute(text("ANALYZE hardware_operations"))
    db.commit()
    db.execute(text("SET LOCAL enable_seqscan = off"))

    def plan(statement, **params) -> str:
        return "\n".join(row[0] for row in db.execute(text("EXPLAIN " + statement), params))

    gateway, store = topology.gateway_ids[0], topology.store_ids[0]
    lanes = plan(str(hardware_dispatcher._LANES), g=topology.provider_id, after=uuid.UUID(int=0), low=uuid.UUID(int=0),
                 high=uuid.UUID(int=2 ** 128 - 1), limit=20, skip_stores=[], skip_lanes=[])
    groups = plan(str(hardware_dispatcher._GROUPS))
    candidates = plan(
        "SELECT o.id FROM hardware_operations o WHERE COALESCE(o.gateway_id, o.store_id, o.tenant_id) = :lane AND o.priority = 20 "
        "AND o.next_attempt_at IS NOT NULL AND o.next_attempt_at <= :now AND o.status IN ('QUEUED', 'RETRY_WAIT', "
        "'VERIFY_REQUIRED', 'ACCEPTED', 'WAITING_CONNECTIVITY') ORDER BY o.next_attempt_at LIMIT 5", lane=gateway, now=_now())
    parked = plan(
        "SELECT o.id FROM hardware_operations o WHERE o.status = 'WAITING_CONNECTIVITY' AND o.next_attempt_at IS NULL "
        "AND o.provider_connection_id = :p AND o.store_id = :s AND o.gateway_id = :g ORDER BY o.priority, o.created_at LIMIT 50",
        p=topology.provider_id, s=store, g=gateway)
    leases = plan("SELECT id FROM hardware_operations WHERE lease_expires_at IS NOT NULL AND lease_expires_at <= now() "
                  "ORDER BY lease_expires_at LIMIT 200")
    active = plan("SELECT id FROM hardware_operations WHERE lease_expires_at IS NOT NULL AND lease_expires_at > now()")
    attention = plan("SELECT id FROM hardware_circuits WHERE state <> 'CLOSED' OR release_pending OR throttled_until IS NOT NULL "
                     "OR ramp_until IS NOT NULL")
    db.rollback()
    # 8A-SCALE-1F: rotace prodejen a seznam skupin jdou skip-scanem přes ix_hardware_operations_fair.
    assert lanes.count("ix_hardware_operations_fair") >= 4 and "Seq Scan on hardware_operations" not in lanes
    assert groups.count("ix_hardware_operations_fair") >= 2 and "Seq Scan on hardware_operations" not in groups
    assert "ix_hardware_operations_dispatch" in candidates
    assert "ix_hardware_operations_parked" in parked
    assert "ix_hardware_operations_lease_expires_at" in leases and "ix_hardware_operations_lease_expires_at" in active
    assert "ix_hardware_circuits_attention" in attention


def test_ten_thousand_queued_operations_release_only_the_budget(db):
    topology = seed_topology(db, stores=150, gateways_per_store=2, prefix="test-")
    operations = seed_operations(db, topology, per_gateway=34)     # 10 200 trvalých operací
    assert len(operations) >= 10000
    limits = _limits(global_limit=100, store_limit=4, gateway_limit=2)
    now = _now()
    result, sent = _tick(db, limits, now=now)
    assert len(sent) == 100 and result.candidates <= 1000          # ne 10 000 zpráv, ne 10 000 načtených řádků
    usage = active_usage(db, now)
    assert usage["total"] == 100 and usage["store"] <= 4 and usage["gateway"] <= 2
    assert db.query(HardwareOperation).filter(HardwareOperation.id.in_(operations[:50]), HardwareOperation.status == "QUEUED").count() == 50


# ================================================================================= POZOROVATELNOST

def test_every_decision_is_logged_with_machine_readable_fields(db, caplog):
    topology = seed_topology(db, stores=2, gateways_per_store=1, prefix="test-")
    seed_operations(db, topology, per_gateway=3)
    with caplog.at_level(logging.DEBUG, logger="app.services.hardware_dispatcher"):
        result, _sent = _tick(db, _limits(global_limit=10, store_limit=1))
    records = [r for r in caplog.records if r.getMessage() == "hardware_dispatch_decision"]
    required = {"operation_id", "tenant_id", "store_id", "provider_connection_id", "gateway_id", "priority", "decision",
                "blocked_reason", "budget_scope", "circuit_state", "retry_at", "correlation_id"}
    assert records and all(required <= set(vars(record)) for record in records)
    decisions = Counter((record.decision, record.blocked_reason, record.budget_scope) for record in records)
    assert decisions[("RELEASED", None, None)] == 2
    assert decisions[("BLOCKED", "STORE_BUDGET", "STORE")] >= 2
    assert {record.correlation_id for record in records} == {result.tick_id}
    assert all(record.tenant_id == str(topology.tenant_id) for record in records)   # žádné míchání tenantů
    summary = [r for r in caplog.records if r.getMessage() == "hardware_dispatch_tick"]
    assert summary and summary[0].operations == 2 and summary[0].blocked["STORE_BUDGET"] >= 2


def test_dispatch_never_crosses_tenants(db):
    first = seed_topology(db, stores=2, prefix="test-")
    second = seed_topology(db, stores=2, prefix="test-")
    seed_operations(db, first, per_gateway=3)
    seed_operations(db, second, per_gateway=3)
    result, sent = _tick(db)
    rows = db.query(HardwareOperation).filter(HardwareOperation.id.in_(sent)).populate_existing().all()
    owners = {first.provider_id: first.tenant_id, second.provider_id: second.tenant_id}
    assert len(rows) == 12 and all(owners[row.provider_connection_id] == row.tenant_id for row in rows)
    assert {d.candidate.tenant_id for d in result.decisions} == {first.tenant_id, second.tenant_id}


# ========================================================================================== SCHÉMA

# ---------------------------------------------------------------- 8A-2B-7P: taxonomie selhání

_ALL_FAILING_OUTCOMES = (
    OutcomeClass.REJECTED_PERMANENT, OutcomeClass.REJECTED_TRANSIENT, OutcomeClass.UNREACHABLE, OutcomeClass.RATE_LIMITED,
    OutcomeClass.AUTH_FAILED, OutcomeClass.UNKNOWN_OUTCOME,
)


@pytest.mark.parametrize("failure_class, failure_code, expected", [
    ("TRANSIENT_FAILURE", "UPDATE_REJECTED", "TRANSIENT_TRANSPORT"),
    ("UNREACHABLE", "PROVIDER_UNAVAILABLE", "TRANSIENT_TRANSPORT"),
    ("UNREACHABLE", "TRANSPORT_ERROR", "TRANSIENT_TRANSPORT"),
    ("UNREACHABLE", "PROVIDER_CONNECTION_CIRCUIT_OPEN", "TRANSIENT_TRANSPORT"),
    ("RATE_LIMITED", "RATE_LIMITED", "RATE_LIMITED"),
    ("UNREACHABLE", "GATEWAY_OFFLINE", "GATEWAY_UNREACHABLE"),
    ("UNREACHABLE", "GATEWAY_UNREACHABLE", "GATEWAY_UNREACHABLE"),
    ("UNREACHABLE", "STORE_OFFLINE", "GATEWAY_UNREACHABLE"),
    ("UNREACHABLE", "GATEWAY_CIRCUIT_OPEN", "GATEWAY_UNREACHABLE"),
    ("UNREACHABLE", "CIRCUIT_OPEN", "GATEWAY_UNREACHABLE"),
    ("UNKNOWN_OUTCOME", "TIMEOUT", "UNKNOWN_OUTCOME"),
    ("UNKNOWN_OUTCOME", "LEASE_EXPIRED_AFTER_SEND", "UNKNOWN_OUTCOME"),
    ("DEVICE_REJECTED", "UPDATE_REJECTED", "DEVICE_REJECTED"),
    ("UNREACHABLE", "DEVICE_OFFLINE", "DEVICE_UNRESPONSIVE"),
    ("UNREACHABLE", "SOMETHING_VENDOR_SPECIFIC", "DEVICE_UNRESPONSIVE"),
    ("UNREACHABLE", None, "DEVICE_UNRESPONSIVE"),
    ("AUTH_FAILED", "AUTH_FAILED", "CREDENTIAL_INVALID"),
    ("AUTH_FAILED", "CREDENTIALS_UNAVAILABLE", "CREDENTIAL_INVALID"),
    ("PROVIDER_CONFIG_INVALID", "GATEWAY_MISSING", "PROVIDER_CONFIG_INVALID"),
    ("PROVIDER_CONFIG_INVALID", "DEVICE_NOT_LINKED", "PROVIDER_CONFIG_INVALID"),
    ("PROVIDER_CONFIG_INVALID", "TENANT_MAPPING_CONFLICT", "TENANT_MAPPING_CONFLICT"),
    ("NOT_SUPPORTED", "UNSUPPORTED_FIRMWARE", "UNSUPPORTED_FIRMWARE"),
    ("NOT_SUPPORTED", "OPERATION_NOT_SUPPORTED", "CAPABILITY_MISMATCH"),
    ("CAPABILITY_MISMATCH", "PAYLOAD_FORMAT_UNSUPPORTED", "CAPABILITY_MISMATCH"),
    ("ADMIN_DISABLED", "PROVIDER_CONNECTION_DISABLED", "CONFIG_ERROR"),
    ("LIFECYCLE_BLOCKED", "DEVICE_SUSPENDED", "CONFIG_ERROR"),
    ("PAYLOAD_UNAVAILABLE", "RENDER_IMAGE_MISSING", "CONFIG_ERROR"),
    ("CONTENT_MISMATCH", "READBACK_MISMATCH", "VERIFICATION_MISMATCH"),   # 8A-2B-8: žádný neúspěch bez třídy
    ("DEADLINE_EXCEEDED", "DEADLINE_EXCEEDED", "DEADLINE_EXCEEDED"),
    ("INTERNAL_ERROR", "DEVICE_MISSING", "INTERNAL_ERROR"),
    (None, None, None),
])
def test_normalized_failure_taxonomy_mapping(failure_class, failure_code, expected):
    result = normalized_failure_of(failure_class, failure_code)
    assert (result.value if result is not None else None) == expected


def test_taxonomy_has_exactly_the_required_classes_and_all_are_reachable():
    assert set(NORMALIZED_FAILURES) == {
        "TRANSIENT_TRANSPORT", "RATE_LIMITED", "GATEWAY_UNREACHABLE", "UNKNOWN_OUTCOME", "DEVICE_REJECTED",
        "DEVICE_UNRESPONSIVE", "CREDENTIAL_INVALID", "PROVIDER_CONFIG_INVALID", "TENANT_MAPPING_CONFLICT",
        "UNSUPPORTED_FIRMWARE", "CAPABILITY_MISMATCH", "CONFIG_ERROR",
        "VERIFICATION_MISMATCH", "DEADLINE_EXCEEDED", "INTERNAL_ERROR",   # 8A-2B-8
    }
    # Každá třída výsledku adaptéru (bez zvláštního kódu) má v taxonomii právě jedno místo.
    plain = {outcome: normalized_failure_of(failure_class_of(outcome, None), None).value for outcome in _ALL_FAILING_OUTCOMES}
    assert plain == {
        OutcomeClass.REJECTED_PERMANENT: "DEVICE_REJECTED", OutcomeClass.REJECTED_TRANSIENT: "TRANSIENT_TRANSPORT",
        OutcomeClass.UNREACHABLE: "DEVICE_UNRESPONSIVE", OutcomeClass.RATE_LIMITED: "RATE_LIMITED",
        OutcomeClass.AUTH_FAILED: "CREDENTIAL_INVALID", OutcomeClass.UNKNOWN_OUTCOME: "UNKNOWN_OUTCOME",
    }


@pytest.mark.parametrize("code, failure_class", [
    ("TENANT_MAPPING_CONFLICT", "PROVIDER_CONFIG_INVALID"), ("UNSUPPORTED_FIRMWARE", "NOT_SUPPORTED"),
])
@pytest.mark.parametrize("outcome_class", _ALL_FAILING_OUTCOMES)
@pytest.mark.parametrize("kind", [HardwareOperationKind.SET_DISPLAY, HardwareOperationKind.IDENTIFY, HardwareOperationKind.PROVISION])
def test_mapping_conflict_and_unsupported_firmware_are_permanent_whatever_the_adapter_wraps_them_in(
        code, failure_class, outcome_class, kind):
    """Ani kdyby adaptér kód zabalil do dočasné třídy (REJECTED_TRANSIENT, UNREACHABLE, RATE_LIMITED s
    retry_after, UNKNOWN_OUTCOME): žádné opakování, žádné ověřování, žádné čekání na konektivitu, žádný circuit."""
    outcome = SubmitOutcome("r", outcome_class, error_code=code, retry_after=30.0)
    for attempts in (1, 2):                                       # rozpočet odeslání na tom nic nemění
        transition = decide_after_submit(policy_for(kind), outcome, required=policy_for("IDENTIFY").completion_level,
                                         attempt_count=attempts, max_attempts=3)
        assert (transition.status, transition.terminal, transition.delay_seconds) == (OperationStatus.FAILED, True, None)
        assert (transition.failure_class.value, transition.failure_code) == (failure_class, code)
    assert failure_class_of(outcome_class, code).value == failure_class
    assert normalized_failure_of(failure_class, code).value == code
    assert connectivity_scope_of(outcome_class, code) is None
    signal = classify_route_signal(outcome_class, code, 30.0)
    assert (signal.kind, signal.scope, signal.immediate) == (SignalKind.NEUTRAL, None, False)


def _api_operation(admin, operation_id) -> dict:  # noqa: F811
    response = client.get(f"/api/hardware-operations/{operation_id}", headers=admin.headers)
    assert response.status_code == 200, response.text
    return response.json()


@pytest.mark.parametrize("code, outcome_class, failure_class", [
    ("TENANT_MAPPING_CONFLICT", OutcomeClass.REJECTED_PERMANENT, "PROVIDER_CONFIG_INVALID"),
    ("TENANT_MAPPING_CONFLICT", OutcomeClass.REJECTED_TRANSIENT, "PROVIDER_CONFIG_INVALID"),   # adaptér se spletl ve třídě
    ("TENANT_MAPPING_CONFLICT", OutcomeClass.UNREACHABLE, "PROVIDER_CONFIG_INVALID"),
    ("UNSUPPORTED_FIRMWARE", OutcomeClass.REJECTED_PERMANENT, "NOT_SUPPORTED"),
    ("UNSUPPORTED_FIRMWARE", OutcomeClass.REJECTED_TRANSIENT, "NOT_SUPPORTED"),
    ("UNSUPPORTED_FIRMWARE", OutcomeClass.UNKNOWN_OUTCOME, "NOT_SUPPORTED"),
])
def test_permanent_configuration_failures_fail_once_stay_distinguishable_and_open_no_circuit(
        db, site, io, scripted, admin, code, outcome_class, failure_class):  # noqa: F811
    world = scripted(_Scripted(
        operations={OperationKind.IDENTIFY},
        respond=lambda request: SubmitOutcome(request.request_id, outcome_class, error_code=code, message="simulated", retry_after=1.0),
    ))
    operations = []
    for _ in range(settings.HW_CIRCUIT_FAILURE_THRESHOLD + 2):    # víc selhání, než je práh circuitu
        operation_id = _command(db, world.device)
        run = hw_ops.run_operation(db, operation_id)
        assert (run.status, run.submits, run.queries) == ("FAILED", 1, 0)
        operations.append(operation_id)
    assert len(world.adapter.submitted) == len(operations) and world.adapter.queried == 0   # jedno odeslání na příkaz
    # Trvalé: žádný termín dalšího pokusu, dispatcher nemá co uvolnit — ani po libovolné době.
    rows = db.query(HardwareOperation).filter(HardwareOperation.id.in_(operations)).populate_existing().all()
    assert {(r.status, r.failure_class, r.failure_code, r.next_attempt_at, r.attempt_count) for r in rows} == {
        ("FAILED", failure_class, code, None, 1)}
    later = dispatch_hardware_operations(db, now=_now() + timedelta(hours=6))
    assert later.released == [] and len(world.adapter.submitted) == len(operations)
    # Jedno zařízení / jedna konfigurace neotevře žádný circuit a provider není "omezený".
    assert db.query(HardwareCircuit).filter(HardwareCircuit.provider_connection_id == world.connection.id).count() == 0
    db.refresh(world.connection)
    assert world.connection.circuit_state == "CLOSED"
    # Jiné zařízení téže connection i jiný provider pracují dál (žádná široká blokace).
    sibling = ESLDevice(
        tenant_id=world.device.tenant_id, hardware_id=f"SCR-{uuid.uuid4().hex[:8]}", adapter_type="scripted", display_width=296,
        display_height=128, display_colors=[], store_id=world.device.store_id, status=ESLStatus.UNKNOWN,
        provider_connection_id=world.connection.id, lifecycle_status="ACTIVE",
    )
    db.add(sibling)
    db.commit()
    before = len(world.adapter.submitted)
    assert hw_ops.run_operation(db, _command(db, sibling)).submits == 1 and len(world.adapter.submitted) == before + 1
    assert _job(db, site, "a1")["a1"].status == JobStatus.SUCCESS
    # V běžném provozu rozlišitelné: uložený kód + normalizovaná třída v API (operace i pokus).
    detail = _api_operation(admin, operations[0])
    assert (detail["failure_class"], detail["failure_code"], detail["normalized_failure"]) == (failure_class, code, code)
    assert [(a["error_code"], a["normalized_failure"]) for a in detail["attempts"]] == [(code, code)]
    listed = client.get("/api/hardware-operations", params={"device_id": str(world.device.id)}, headers=admin.headers).json()
    assert {item["normalized_failure"] for item in listed["items"]} == {code}


def test_step_failure_log_carries_the_normalized_class(db, site, io, scripted, caplog):  # noqa: F811
    world = scripted(_Scripted(
        operations={OperationKind.IDENTIFY},
        respond=lambda request: SubmitOutcome(request.request_id, OutcomeClass.REJECTED_PERMANENT, error_code="UNSUPPORTED_FIRMWARE"),
    ))
    with caplog.at_level(logging.INFO, logger="app.services.hardware_operation_service"):
        hw_ops.run_operation(db, _command(db, world.device))
        _sim().set_gateway_online(site.cid, site.gw_a1, False)
        _job(db, site, "a1")
    records = {r.normalized_failure: r for r in caplog.records if r.getMessage() == "hardware_operation_step_failed"}
    assert set(records) == {"UNSUPPORTED_FIRMWARE", "GATEWAY_UNREACHABLE"}
    assert (records["UNSUPPORTED_FIRMWARE"].failure_class, records["UNSUPPORTED_FIRMWARE"].operation_status) == ("NOT_SUPPORTED", "FAILED")
    assert records["GATEWAY_UNREACHABLE"].operation_status == "WAITING_CONNECTIVITY"


def test_healthy_operation_has_no_normalized_failure_in_the_api(db, site, io, admin):  # noqa: F811
    assert _job(db, site, "a1")["a1"].status == JobStatus.SUCCESS
    detail = _api_operation(admin, _open_operation(db, site.a1).id)
    assert detail["normalized_failure"] is None and {a["normalized_failure"] for a in detail["attempts"]} == {None}


def _rejected(db, statement: str, **params) -> bool:
    try:
        db.execute(text(statement), params)
        db.commit()
        return False
    except IntegrityError:
        db.rollback()
        return True


def test_schema_rejects_invalid_priority_and_circuit_rows(db):
    topology = seed_topology(db, stores=1, prefix="test-")
    operation_id = seed_operations(db, topology, per_gateway=1)[0]
    assert _rejected(db, "UPDATE hardware_operations SET priority = 15 WHERE id = :id", id=operation_id)
    assert db.execute(text("SELECT priority FROM hardware_operations WHERE id = :id"), {"id": operation_id}).scalar() == 20
    store, gateway = topology.store_ids[0], topology.gateway_ids[0]
    insert = ("INSERT INTO hardware_circuits (id, tenant_id, scope_type, scope_key, provider_connection_id, store_id, gateway_id, "
              "state, open_until) VALUES (gen_random_uuid(), :tenant, :scope, :key, :provider, :store, :gateway, :state, :until)")
    base = dict(tenant=topology.tenant_id, provider=topology.provider_id, store=store, gateway=gateway, state="CLOSED", until=None)
    assert not _rejected(db, insert, **base, scope="GATEWAY", key=f"GATEWAY:{gateway}")
    assert _rejected(db, insert, **base, scope="GATEWAY", key=f"GATEWAY:{gateway}")                       # duplicitní rozsah
    assert _rejected(db, insert, **{**base, "gateway": None}, scope="GATEWAY", key="GATEWAY:x")           # tvar rozsahu
    assert _rejected(db, insert, **base, scope="PROVIDER_CONNECTION", key="PROVIDER_CONNECTION:x")
    assert _rejected(db, insert, **base, scope="DEVICE", key="DEVICE:x")                                  # neznámý rozsah
    assert _rejected(db, insert, **{**base, "state": "BROKEN"}, scope="STORE", key="STORE:x")
    assert _rejected(db, insert, **{**base, "gateway": None, "state": "OPEN"}, scope="STORE", key="STORE:y")  # OPEN bez termínu
    other = seed_topology(db, stores=1, prefix="test-")                                                   # cizí tenant
    assert _rejected(db, insert, **{**base, "tenant": other.tenant_id}, scope="GATEWAY", key="GATEWAY:z")
    assert _rejected(db, "INSERT INTO hardware_dispatcher_state (id) VALUES (2)")                         # jediný řádek


def test_models_match_the_migrated_schema(db):
    indexes = {row[0]: row[1] for row in db.execute(text(
        "SELECT indexname, indexdef FROM pg_indexes WHERE tablename IN ('hardware_operations', 'hardware_circuits')"))}
    # 8A-SCALE-2F: + druh kroku (ověření / odeslání) mezi prioritou a termínem.
    assert "COALESCE(gateway_id, store_id, tenant_id), priority, " in indexes["ix_hardware_operations_dispatch"]
    dispatch = indexes["ix_hardware_operations_dispatch"]
    assert "((kind)::text = 'VERIFY'::text)" in dispatch and dispatch.index("'VERIFY'") < dispatch.index("next_attempt_at)")
    # 8A-SCALE-2F bod 4: predikát výrazem (status::text || ''), ze kterého neplyne predikát _fair.
    assert "ix_hardware_operations_retry_wait_device" not in indexes
    assert "(device_id) WHERE ((((status)::text || ''::text) = 'RETRY_WAIT'::text)" in indexes["ix_hardware_operations_backoff_device"]
    assert "next_attempt_at IS NOT NULL" in indexes["ix_hardware_operations_dispatch"]
    assert "(provider_connection_id, store_id, gateway_id, priority, created_at)" in indexes["ix_hardware_operations_parked"]
    assert "WAITING_CONNECTIVITY" in indexes["ix_hardware_operations_parked"]
    assert "ix_hardware_circuits_attention" in indexes and "uq_hardware_circuits_scope_key" in indexes
    assert db.execute(text("SELECT version_num FROM alembic_version")).scalar() == "f2a3b4c5d6e8"   # 8A-SCALE-2F
    db.rollback()
