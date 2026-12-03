"""
8A-SCALE-1F — opravy nálezů zátěžového testu SCALE-1.

FRONTY (směrování každé periodické úlohy, čekání ve frontě) · DOPLŇOVÁNÍ SLOTŮ (signál, rozpočty při souběhu) ·
FÉROVOST (kurzor prvního kola, střídání prodejen, prokládání částí dávky) · NÁBĚH PO OBNOVĚ · ZÁMKY (brány, poll) ·
NESOUHLAS ZPĚTNÉHO ČTENÍ · OBNOVA PO PÁDU (LOST_EXECUTOR, ztracená část dávky) · OTEVŘENÍ OKRUHU · EXECUTOR VE VLÁKNECH

Spouštění: `docker compose exec backend python -m pytest tests/test_scale_1f.py -v`
"""
import logging
import queue
import threading
import time
import uuid
from collections import Counter
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from sqlalchemy import text

from app import worker
from app.core import celery_observability as observability
from app.core.config import settings
from app.db.session import SessionLocal, engine
from app.hardware.contracts import OutcomeClass
from app.hardware.dispatch import (
    CircuitPolicy, CircuitScope, CircuitView, DispatchLimits, Priority, RouteSignal, SignalKind, Usage, ramp_allowance,
    ramp_step, record_failure, record_success, select,
)
from app.hardware.operations import HardwareOperationKind
from app.hardware.registry import get_adapter_v2
from app.models.esl import ESLUpdateJobItem, JobStatus
from app.models.hardware import ESLProviderConnection
from app.models.hardware_dispatch import HardwareCircuit, HardwareDispatchCursor
from app.models.hardware_operation import HardwareOperation, HardwareOperationAttempt
from app.services import dispatch_signal, hardware_dispatcher
from app.services import esl_update_service as svc
from app.services import gateway_health_service as health
from app.services import hardware_circuit_service as circuits
from app.services import hardware_operation_service as hw_ops
from app.services.esl_update_service import (
    create_update_job, dispatch_hardware_operations, dispatch_update_jobs, interleave_by_store, process_update_items,
    redispatch_stale_queued_items, run_operation_and_settle,
)
from perf.dispatcher import active_usage, complete, open_circuit
from test_8a2b5_display_state import _update, world  # noqa: F401 — sdílené fixtury
from test_8a2b6_hardware_operations import _attempts, _expire_lease, _op, _prepare, io  # noqa: F401
from test_8a2b7_dispatcher import (  # noqa: F401
    T0, _candidate, _clean_dispatch_state, _fresh_circuit, _job, _limits, _open_operation, _tick, seed_operations,
    seed_topology, site,
)


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _sim():
    return get_adapter_v2("simulator")


def _sql(db, statement: str, **params) -> None:
    db.execute(text(statement), params)
    db.commit()


# ============================================================================================ 1 FRONTY

# Každá periodická úloha a její fronta. Nová úloha v rozvrhu sem MUSÍ přibýt — jinak test selže a regrese
# (dispatcher zpět ve frontě s dávkami) se nevrátí potichu.
EXPECTED_QUEUES = {
    "app.worker.dispatch_hardware_operations": "dispatch",
    "app.worker.evaluate_gateway_health": "dispatch",
    "app.worker.redispatch_stale_queued_items": "dispatch",
    "app.worker.recover_stale_retrying_items": "dispatch",
    "app.worker.poll_device_states": "polling",
    "app.worker.activate_scheduled_prices": "celery",
    "app.worker.reconcile_promotion_prices": "celery",
    "app.worker.reconcile_campaign_render_state": "celery",
    "app.worker.dispatch_notifications": "celery",
    "app.worker.recompute_store_summaries": "celery",
    "app.worker.cleanup_refresh_sessions": "celery",
    "app.worker.gc_rendered_artifacts": "celery",
    "app.worker.apply_operational_retention": "celery",   # 8A-SCALE-1G
    "app.worker.compare_pos_prices": "celery",
    "app.worker.observe_selling_prices": "celery",
    "app.worker.sweep_callback_inbox": "celery",
    "app.worker.apply_price_data_retention": "celery",
    "app.worker.apply_privacy_retention": "celery",
}


def test_every_periodic_task_is_routed_to_its_queue():
    router = worker.celery_app.amqp.router
    scheduled = {entry["task"] for entry in worker.celery_app.conf.beat_schedule.values()}
    assert scheduled == set(EXPECTED_QUEUES)
    for task, expected in EXPECTED_QUEUES.items():
        assert router.route({}, task)["queue"].name == expected, task
    # Dispatcher nikdy ve frontě s dávkami / renderem (updates) ani s odesíláním (hardware).
    assert {EXPECTED_QUEUES[task] for task in worker.DISPATCH_QUEUE_TASKS} == {"dispatch"}
    assert router.route({}, "app.worker.refill_dispatch")["queue"].name == "dispatch"
    assert router.route({}, "app.worker.process_esl_update_items")["queue"].name == "updates"
    assert router.route({}, "app.worker.execute_hardware_operation")["queue"].name == "hardware"


def test_executor_queue_follows_adapter_thread_safety():
    assert _sim().describe().capabilities.thread_safe is True
    assert worker.hardware_queue_for("simulator") == "hardware"
    assert worker.hardware_queue_for(None) == worker.hardware_queue_for("no-such-adapter") == "hardware_serial"


def test_queue_wait_is_measured_from_publish_to_start(caplog):
    headers = {}
    observability.on_before_task_publish(headers=headers)
    assert abs(headers[observability.PUBLISHED_AT_HEADER] - time.time()) < 1
    task = SimpleNamespace(name="app.worker.refill_dispatch", request=SimpleNamespace(
        published_at=time.time() - 0.25, hostname="t", headers=None), app=worker.celery_app)
    with caplog.at_level(logging.INFO, logger="app.core.celery_observability"):
        observability.on_task_prerun(task_id="q-1", task=task)
        observability.on_task_postrun(task_id="q-1", task=task, retval={"operations": 0}, state="SUCCESS")
    record = next(r for r in caplog.records if r.getMessage() == "dispatch_task_finished")
    assert 200 <= record.queue_wait_ms <= 2000 and record.duration_ms is not None


# ============================================================================== 2 DOPLŇOVÁNÍ SLOTŮ

class _FakeRedis:
    def __init__(self):
        self.keys, self.fail = {}, False

    def set(self, key, value, nx=False, px=None):
        if self.fail:
            raise ConnectionError("redis down")
        if nx and key in self.keys and self.keys[key] > time.monotonic():
            return None
        self.keys[key] = time.monotonic() + (px or 0) / 1000
        return True


def test_refill_signal_is_coalesced_per_connection_and_never_blocks(monkeypatch):
    fake, sent = _FakeRedis(), []
    monkeypatch.setattr(settings, "ESL_UPDATE_DISPATCH", "async")
    monkeypatch.setattr(settings, "HW_DISPATCH_REFILL_INTERVAL_MS", 200)
    monkeypatch.setattr(dispatch_signal, "_redis", lambda: fake)
    monkeypatch.setattr(dispatch_signal, "_muted_until", 0.0)
    monkeypatch.setattr(worker, "enqueue_refill", sent.append)
    group_a, group_b = uuid.uuid4(), uuid.uuid4()
    assert [dispatch_signal.request_refill(group_a) for _ in range(50)].count(True) == 1     # 50 doběhnutí = 1 doplnění
    assert dispatch_signal.request_refill(group_b) is True                                    # jiné připojení zvlášť
    time.sleep(0.25)
    assert dispatch_signal.request_refill(group_a) is True                                    # po intervalu znovu
    assert sent == [str(group_a), str(group_b), str(group_a)]
    assert dispatch_signal.request_refill(None) is False
    # Výpadek Redisu: žádná výjimka, žádné čekání — a pár sekund se signál ani nezkouší (pojistkou je tick).
    fake.fail = True
    time.sleep(0.25)
    assert dispatch_signal.request_refill(group_a) is False
    fake.fail = False
    assert dispatch_signal.request_refill(group_b) is False and len(sent) == 3
    monkeypatch.setattr(dispatch_signal, "_muted_until", 0.0)
    monkeypatch.setattr(settings, "ESL_UPDATE_DISPATCH", "inline")                            # pytest / inline: vypnuto
    assert dispatch_signal.request_refill(uuid.uuid4()) is False


def test_refill_fills_only_its_connection_without_sweep(db):
    first = seed_topology(db, stores=3, prefix="test-")
    second = seed_topology(db, stores=3, prefix="test-")
    seed_operations(db, first, per_gateway=4)
    seed_operations(db, second, per_gateway=4)
    sent = []
    result = hardware_dispatcher.refill(db, lambda operation_id, token: sent.append(operation_id), first.provider_id,
                                        limits=_limits(global_limit=50))
    rows = db.query(HardwareOperation).filter(HardwareOperation.id.in_(sent)).populate_existing().all()
    assert result.refill and len(sent) == 12 and {row.provider_connection_id for row in rows} == {first.provider_id}
    assert all(row.lease_owner.startswith("dispatcher:") for row in rows)
    cursor = db.get(HardwareDispatchCursor, first.provider_id)
    assert cursor is not None and cursor.store_cursor in first.store_ids
    assert db.get(HardwareDispatchCursor, second.provider_id) is None            # kurzor je na připojení


def test_concurrent_refills_and_executors_never_exceed_any_budget(db):
    """Sekce 2.2: doplnění běží souběžně s doběhy executorů (4 doplňující vlákna, 6 executorů, 720 operací). Rozpočty
    (celkem, připojení, prodejna, brána, zařízení) nesmí být překročeny v ŽÁDNÉM okamžiku a nic se neuvolní dvakrát."""
    topology = seed_topology(db, stores=12, gateways_per_store=2, prefix="test-")
    operations = set(seed_operations(db, topology, per_gateway=30))
    limits = _limits(global_limit=24, provider_limit=20, store_limit=4, gateway_limit=3)
    released, done, peak, errors = queue.Queue(), [], Counter(), []
    stop, lock = threading.Event(), threading.Lock()

    def refiller(name):
        try:
            with SessionLocal() as session:
                while not stop.is_set():
                    hardware_dispatcher.refill(session, lambda operation_id, token: released.put(operation_id),
                                               topology.provider_id, limits=limits, owner=name)
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    def executor():
        try:
            with SessionLocal() as session:
                while not stop.is_set():
                    try:
                        operation_id = released.get(timeout=0.05)
                    except queue.Empty:
                        continue
                    time.sleep(0.002)                                  # "I/O"
                    complete(session, [operation_id])
                    with lock:
                        done.append(operation_id)
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    def watcher():
        with SessionLocal() as session:
            while not stop.is_set():
                usage = active_usage(session, _now())
                with lock:
                    for key, value in usage.items():
                        peak[key] = max(peak[key], value)

    threads = ([threading.Thread(target=refiller, args=(f"refill-{i}",)) for i in range(4)]
               + [threading.Thread(target=executor) for _ in range(6)] + [threading.Thread(target=watcher)])
    for thread in threads:
        thread.start()
    deadline = time.time() + 90
    while len(done) < len(operations) and time.time() < deadline and not errors:
        time.sleep(0.05)
    stop.set()
    for thread in threads:
        thread.join(timeout=30)
    assert not errors
    assert len(done) == len(set(done)) == len(operations) and set(done) == operations     # vše právě jednou
    assert peak["total"] <= 24 and peak["provider"] <= 20 and peak["store"] <= 4 and peak["gateway"] <= 3 and peak["device"] <= 1
    assert peak["provider"] >= 15                                                            # a rozpočet se opravdu využíval


def test_budget_lock_is_held_only_for_the_claim_and_bounded(db, monkeypatch):
    topology = seed_topology(db, stores=2, prefix="test-")
    seed_operations(db, topology, per_gateway=2)
    monkeypatch.setattr(settings, "HW_DISPATCH_LOCK_TIMEOUT_MS", 150)
    with SessionLocal() as holder:
        assert circuits.lock_dispatch(holder, wait=False)             # někdo právě přebírá (drží zámek rozpočtů)
        started = time.time()
        result, sent = _tick(db)
        assert sent == [] and result.blocked["BUDGET_LOCK_TIMEOUT"] == 1 and result.candidates == 4
        assert time.time() - started < 2 and not db.in_transaction()   # nečeká neomezeně a nic nedrží
        # Sweep (propadlá převzetí, circuity) zámek rozpočtů nepotřebuje — proběhl i tak.
        assert result.skipped is None
        holder.rollback()
    _result, sent = _tick(db)
    assert len(sent) == 4


# ====================================================================================== 3 FÉROVOST

def test_cursor_follows_the_first_round_not_the_last_slot():
    """Doložená příčina hladovění ze SCALE-1: kurzor = prodejna, která dostala slot jako POSLEDNÍ. Když volných slotů
    bylo víc než přečtených prodejen, poslední slot padl ve druhém kole na začátek rotace — kurzor se pak posouval jen
    o (sloty − prodejny) místo o počet obsloužených prodejen a konec pořadí čekal. Teď kurzor = konec PRVNÍHO kola."""
    stores = sorted((uuid.uuid4() for _ in range(10)), key=str)
    offered = [_candidate(store) for store in stores[:6] for _ in range(5)]          # přečteno 6 prodejen, volno 8 slotů
    selection = select(offered, Usage(), _limits(global_limit=8, store_limit=5), CircuitView(), T0)
    served = Counter(item.store_id for item in selection.released)
    assert sum(served.values()) == 8 and set(served) == set(stores[:6])
    assert selection.cursor == stores[5]                    # konec prvního kola; dřív by to byla stores[1]
    # Další výběr pokračuje ZA šestou prodejnou: během dvou výběrů dostane slot všech deset.
    offered = [_candidate(store) for store in stores for _ in range(5)]
    following = select(offered, Usage(), _limits(global_limit=8, store_limit=5), CircuitView(), T0, cursor=selection.cursor)
    assert set(stores[6:]) <= {item.store_id for item in following.released}


def test_each_store_gets_at_most_k_per_round_and_low_priority_store_is_not_starved():
    live = [uuid.uuid4() for _ in range(5)]
    quiet = uuid.uuid4()                                                    # jen údržba (nejnižší třída)
    offered = ([_candidate(store, priority=Priority.LIVE_PRICE_CHANGE) for store in live for _ in range(40)]
               + [_candidate(quiet, priority=Priority.MAINTENANCE) for _ in range(3)])
    selection = select(offered, Usage(), _limits(global_limit=12, store_limit=20), CircuitView(), T0, per_round=2)
    served = Counter(item.store_id for item in selection.released)
    assert served[quiet] == 2 and all(served[store] == 2 for store in live)          # kolo: každá prodejna nejvýš k = 2
    # Stárnutí rozhoduje jen uvnitř prodejny: starší fronta jiné prodejny mladší prodejnu nepředběhne.
    old, young = uuid.uuid4(), uuid.uuid4()
    offered = ([_candidate(old, due=T0 - timedelta(seconds=900)) for _ in range(30)]
               + [_candidate(young, due=T0 - timedelta(seconds=1)) for _ in range(30)])
    aged = select(offered, Usage(), _limits(global_limit=10, aging_seconds=300), CircuitView(), T0)
    assert Counter(item.store_id for item in aged.released) == {old: 5, young: 5}
    # Příkaz člověka jde první (třída přidělená při vzniku), ale jen v mezích rozpočtů.
    operator = _candidate(young, priority=Priority.OPERATOR_COMMAND)
    first = select([*offered, operator], Usage(), _limits(global_limit=3), CircuitView(), T0)
    assert first.released[0] is operator


def test_150_stores_with_backlog_are_all_served_every_three_selections(db):
    """Záznam k nálezu: 150 prodejen, rozpočet připojení 100, k = 2 operace na prodejnu a kolo. Jeden výběr obslouží
    50 prodejen (po dvou), takže každé TŘI výběry po sobě obslouží všech 150 a rotace je přesná (v SCALE-1 se okno
    posouvalo o ~14 prodejen na tick a prodejny na konci pořadí čekaly desítky sekund)."""
    topology = seed_topology(db, stores=150, gateways_per_store=2, prefix="test-")
    seed_operations(db, topology, per_gateway=12)
    limits = _limits(global_limit=200, provider_limit=100, store_limit=20, gateway_limit=10)
    now, previous, rounds = _now(), [], []
    for _ in range(6):
        complete(db, previous)
        result, previous = _tick(db, limits, now=now)
        assert len(previous) == 100
        rounds.append({d.candidate.store_id for d in result.decisions if d.released})
        now += timedelta(seconds=1)
    assert all(len(stores) == 50 for stores in rounds)
    for first, second, third in zip(rounds, rounds[1:], rounds[2:]):
        assert len(first | second | third) == 150
    served = Counter(store for stores in rounds for store in stores)
    assert min(served.values()) == max(served.values()) == 2          # 6 výběrů = dva celé oběhy kurzoru


def test_chunks_interleave_stores_and_reprocessing_is_idempotent():
    stores = [uuid.uuid4() for _ in range(3)]
    rows = [(uuid.uuid4(), uuid.uuid4(), store) for store in stores for _ in range(4)]      # prodejna po prodejně
    ordered = interleave_by_store(rows)
    store_of = {str(item_id): store for _job_id, item_id, store in rows}
    assert len(ordered) == 12 and {ref[1] for ref in ordered} == set(store_of)
    for start in range(0, 12, 3):                             # každá trojice = všechny tři prodejny (round-robin)
        assert {store_of[ref[1]] for ref in ordered[start:start + 3]} == set(stores)
    assert interleave_by_store(rows) == ordered               # deterministické
    assert settings.ESL_UPDATE_CHUNK_SIZE <= 200


# ============================================================================== 4 NÁBĚH PO OBNOVĚ

def test_ramp_doubles_without_errors_is_capped_by_the_budget_and_halves_on_errors():
    policy = CircuitPolicy(ramp_start_per_second=10, ramp_step_seconds=30, ramp_error_ratio=0.2)
    circuit = _fresh_circuit("PROVIDER_CONNECTION:x")
    circuit.state, circuit.probe_operation_id = "HALF_OPEN", None
    assert record_success(circuit, policy, T0) is True and circuit.ramp_rate == 10 and circuit.release_pending
    assert ramp_allowance(circuit, T0, max_window_seconds=10) == 10                  # první uvolnění = 1 s práce
    circuit.ramp_released_at = T0
    assert ramp_step(circuit, policy, T0 + timedelta(seconds=29), ceiling=100) == 10
    assert ramp_allowance(circuit, T0 + timedelta(seconds=5), max_window_seconds=10) == 50
    assert ramp_allowance(circuit, T0 + timedelta(seconds=300), max_window_seconds=10) == 100   # vynechaný tick se nedohání
    rates = []
    for step in range(1, 7):                                                          # bez chyb: 20, 40, 80, 100, 100
        circuit.ramp_released = 500
        rates.append(ramp_step(circuit, policy, T0 + timedelta(seconds=30 * step), ceiling=100))
    assert rates == [20, 40, 80, 100, 100, 100]
    # Chybovost nad prahem v posledním kroku -> polovina; pod prahem -> zase nahoru.
    circuit.ramp_released = 100
    for _ in range(30):
        record_failure(circuit, CircuitPolicy(failure_threshold=10 ** 6), T0, reason="GATEWAY_OFFLINE")
    assert circuit.ramp_failures == 30
    assert ramp_step(circuit, policy, T0 + timedelta(seconds=30 * 7), ceiling=100) == 50
    circuit.ramp_released, circuit.ramp_failures = 100, 5
    assert ramp_step(circuit, policy, T0 + timedelta(seconds=30 * 8), ceiling=100) == 100
    # Nové otevření náběh ruší.
    record_failure(circuit, CircuitPolicy(failure_threshold=1), T0, reason="GATEWAY_OFFLINE")
    assert circuit.state == "OPEN" and circuit.ramp_rate is None


# ====================================================================================== 5 ZÁMKY

def test_gateway_health_locks_do_not_block_foreign_key_checks_or_finalization(db, site):
    """Doložený držitel ze SCALE-1: vyhodnocení zdraví drželo řádky gateway (FOR UPDATE) a o ně se zasekávaly zápisy
    pokusů (FK -> KEY SHARE) i zápis pozorování z finalizace, která přitom držela řádek zařízení."""
    with SessionLocal() as holder:
        assert site.gw_a1 in health._locked_gateways(holder, [site.gw_a1])           # vyhodnocení drží řádek
        with SessionLocal() as other:
            other.execute(text("SET LOCAL lock_timeout = '300ms'"))
            # FK kontrola (zápis pokusu operace s odkazem na gateway) projde: FOR NO KEY UPDATE × KEY SHARE nekolidují.
            assert other.execute(text("SELECT 1 FROM gateways WHERE id = :g FOR KEY SHARE"), {"g": site.gw_a1}).scalar() == 1
            # Úspěšné pozorování z finalizace řádek jen ZKUSÍ (SKIP LOCKED): nezapíše nic a nečeká.
            started = time.time()
            _sql(other, "UPDATE gateways SET last_seen_at = now() - interval '1 hour' WHERE id = :g AND false", g=site.gw_a1)
            health.record_route_outcome(other, gateway_id=site.gw_a1, snapshot=None, signal=RouteSignal(SignalKind.SUCCESS), now=_now())
            assert time.time() - started < 0.25
            other.rollback()
            # Druhé vyhodnocení / poll tentýž řádek přeskočí.
            assert health._locked_gateways(other, [site.gw_a1], skip_locked=True) == {}
            other.rollback()
        holder.rollback()


def test_poll_skips_a_device_row_held_by_an_operation(db, world):  # noqa: F811
    result = {"errors": 0}
    with SessionLocal() as holder:
        holder.execute(text("SELECT id FROM esl_devices WHERE id = :d FOR UPDATE"), {"d": world.device.id})
        started = time.time()
        with SessionLocal() as session:
            worker.poll_one_device(session, world.tenant.id, world.device.id, result)
        assert time.time() - started < 3 and result == {"errors": 0, "skipped_locked": 1}
        holder.rollback()
    with SessionLocal() as session:
        worker.poll_one_device(session, world.tenant.id, world.device.id, result)
    assert result == {"errors": 0, "skipped_locked": 1}                 # bez zámku proběhne normálně


# ================================================================== 6 NESOUHLAS ZPĚTNÉHO ČTENÍ

def _mismatch_attempts(db, operation_id) -> list:
    return [a for a in _attempts(db, operation_id) if a.error_code == "READBACK_MISMATCH"]


def _submit_count(db, operation_id) -> int:
    return sum(1 for a in _attempts(db, operation_id) if a.attempt_kind == "SUBMIT" and a.send_boundary_at is not None)


def _due_tick(db, operation_id, seconds: int):
    _sql(db, "UPDATE hardware_operations SET next_attempt_at = now() - interval '1 second' WHERE id = :id", id=operation_id)
    return dispatch_hardware_operations(db, now=_now() + timedelta(seconds=seconds))


def test_one_mismatch_then_match_is_reread_without_resend(db, world, caplog):  # noqa: F811
    _sim().set_readback_mismatch(world.hw, True, connection_id=world.cid)
    with caplog.at_level(logging.WARNING, logger="app.services.esl_update_service"):
        item = _update(db, world)
    operation = _open_operation(db, world.device)
    # První nesouhlas: nic se neposílá znovu — operace čeká na druhé čtení (výchozí 3 s).
    assert item.status == JobStatus.SUCCESS and operation.status == "ACCEPTED" and operation.failure_code is None
    assert 2 <= (operation.next_attempt_at - _now()).total_seconds() <= 4.5
    assert operation.parameters["readback"] == {"mismatches": 1, "resends": 0} and _submit_count(db, operation.id) == 1
    trace = _mismatch_attempts(db, operation.id)
    assert len(trace) == 1 and trace[0].attempt_kind == "QUERY" and trace[0].failure_class == "CONTENT_MISMATCH"
    assert operation.desired_fingerprint[:16] in trace[0].safe_message and trace[0].safe_message.endswith("rozhodnutí RECHECK")
    record = next(r for r in caplog.records if r.getMessage() == "hardware_readback_mismatch")
    assert (record.decision, record.operation_id, record.device_id) == ("RECHECK", str(operation.id), str(world.device.id))
    assert record.expected_fingerprint == operation.desired_fingerprint and record.read_fingerprint != record.expected_fingerprint
    # Displej mezitím obsah dokreslil: druhé čtení souhlasí -> CONFIRMED, žádné druhé odeslání.
    _sim().set_readback_mismatch(world.hw, False, connection_id=world.cid)
    _sim().force_apply_pending(world.hw, connection_id=world.cid)
    assert len(_due_tick(db, operation.id, 5).released) == 1
    assert _op(db, operation.id).status == "CONFIRMED" and _submit_count(db, operation.id) == 1
    db.refresh(world.device)
    assert world.device.display_sync_state == "IN_SYNC"


def test_two_mismatches_mean_exactly_one_resend(db, world):  # noqa: F811
    _sim().set_readback_mismatch(world.hw, True, connection_id=world.cid)
    _update(db, world)
    operation = _open_operation(db, world.device)
    _due_tick(db, operation.id, 5)                                       # druhé čtení: stále nesouhlasí
    after = _op(db, operation.id)
    assert (after.status, after.failure_code) == ("RETRY_WAIT", "READBACK_MISMATCH") and _submit_count(db, operation.id) == 1
    assert after.parameters["readback"] == {"mismatches": 0, "resends": 1}
    assert [a.safe_message.rsplit(" ", 1)[1] for a in _mismatch_attempts(db, operation.id)] == ["RECHECK", "RESEND"]
    _sim().set_readback_mismatch(world.hw, False, connection_id=world.cid)
    _due_tick(db, operation.id, 30)                                      # opakované odeslání + čtení: souhlasí
    assert _op(db, operation.id).status == "CONFIRMED" and _submit_count(db, operation.id) == 2


def test_persistent_mismatch_fails_as_readback_mismatch_after_one_resend(db, world):  # noqa: F811
    _sim().set_readback_mismatch(world.hw, True, connection_id=world.cid)
    _update(db, world)
    operation = _open_operation(db, world.device)
    for seconds in (5, 30, 60, 90):                                      # čtení, odeslání + čtení, čtení
        _due_tick(db, operation.id, seconds)
        if _op(db, operation.id).status == "FAILED":
            break
    failed = _op(db, operation.id)
    assert (failed.status, failed.failure_class, failed.failure_code) == ("FAILED", "CONTENT_MISMATCH", "READBACK_MISMATCH")
    assert _submit_count(db, operation.id) == 2                          # původní + nejvýš JEDNO opakované odeslání
    assert [a.safe_message.rsplit(" ", 1)[1] for a in _mismatch_attempts(db, operation.id)] == ["RECHECK", "RESEND", "RECHECK", "FAILED"]
    from app.hardware.operations import normalized_failure_of
    assert normalized_failure_of(failed.failure_class, failed.failure_code, status=failed.status).value == "VERIFICATION_MISMATCH"
    db.refresh(world.device)
    assert world.device.display_sync_state == "DRIFT"


def test_recheck_delay_is_configurable_per_connection_and_survives_a_same_content_job(db, world):  # noqa: F811
    connection = db.get(ESLProviderConnection, world.cid)
    connection.limits = {**(connection.limits or {}), "readback_recheck_seconds": 9}
    db.commit()
    db.info.clear()
    _sim().set_readback_mismatch(world.hw, True, connection_id=world.cid)
    _update(db, world)
    operation = _open_operation(db, world.device)
    assert 7.5 <= (operation.next_attempt_at - _now()).total_seconds() <= 11
    # Nový job na TÝŽ obsah čítače nesouhlasů nenuluje (jinak by každý job dovolil další opakované odeslání).
    prepared = _prepare(db, world)[1]
    assert prepared == operation.id and _op(db, operation.id).parameters["readback"] == {"mismatches": 1, "resends": 0}


def test_simulator_state_changes_are_atomic_under_concurrent_reads(world):  # noqa: F811
    """Přímý test mechanismu ze SCALE-1 (tam 6 790 nesouhlasů z 20 000): zápis obrazu -> hned čtení, zatímco jiná
    vlákna totéž zařízení čerstvě čtou (poll). Čerstvé čtení už nesmí zápis obrazu přepsat starým stavem."""
    sim, route = _sim(), None
    from app.adapters.esl import simulator
    route = simulator._route(world.cid, world.store.id, world.device.gateway_id)
    stop, errors = threading.Event(), []

    def reader():
        try:
            while not stop.is_set():
                sim._read(route, world.hw, fresh=True)
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    readers = [threading.Thread(target=reader) for _ in range(4)]
    for thread in readers:
        thread.start()
    mismatches = 0
    try:
        for index in range(400):
            image = f"image-{index}".encode()
            assert sim._display(route, world.hw, image, None).outcome_class is OutcomeClass.ACCEPTED
            device, _blocked = sim._read(route, world.hw, fresh=True)
            mismatches += device.confirmed_checksum != device.pending_checksum or device.update_in_flight
    finally:
        stop.set()
        for thread in readers:
            thread.join(timeout=10)
    assert not errors and mismatches == 0


# ===================================================================================== 7 OBNOVA PO PÁDU

def test_dead_executor_attempt_is_closed_as_lost_executor(db, world, io):  # noqa: F811
    _item, operation_id = _prepare(db, world)
    claim = hw_ops.claim_operation(db, operation_id, cross_boundary=True)        # executor převzal, překročil hranici
    assert claim.request is not None and _op(db, operation_id).status == "SUBMITTED"
    _expire_lease(db, operation_id)                                               # ... a zemřel (kill -9)
    result, sent = _tick(db)
    attempt = _attempts(db, operation_id)[0]
    assert result.recovered == 1 and result.lost_attempts == 1
    assert (attempt.error_code, attempt.failure_class, attempt.outcome_class) == ("LOST_EXECUTOR", "UNKNOWN_OUTCOME", None)
    assert attempt.finished_at is not None and "nezapsal výsledek" in attempt.safe_message
    assert _op(db, operation_id).status == "VERIFY_REQUIRED" and sent == [operation_id]   # dál jde OVĚŘENÍ, ne odeslání
    run_operation_and_settle(db, operation_id, dispatch_token=result.released[0][1])
    assert io.kinds() == ["query"]
    assert db.query(HardwareOperationAttempt).filter(HardwareOperationAttempt.operation_id == operation_id,
                                                     HardwareOperationAttempt.finished_at.is_(None)).count() == 0


def test_no_attempt_stays_open_longer_than_lease_plus_grace(db, world):  # noqa: F811
    _item, operation_id = _prepare(db, world)
    claim = hw_ops.claim_operation(db, operation_id)
    limit = hw_ops.LEASE_SECONDS + settings.HW_ATTEMPT_ORPHAN_GRACE_SECONDS
    # Operaci mezitím převzal někdo jiný (lease má jiný token) a původní executor výsledek nikdy nezapsal.
    _sql(db, "UPDATE hardware_operations SET lease_token = gen_random_uuid() WHERE id = :id", id=operation_id)
    _sql(db, "UPDATE hardware_operation_attempts SET started_at = now() - make_interval(secs => :s) WHERE id = :id",
         s=limit - 5, id=claim.attempt_id)
    assert _tick(db)[0].lost_attempts == 0                                       # ještě v mezích
    _sql(db, "UPDATE hardware_operation_attempts SET started_at = now() - make_interval(secs => :s) WHERE id = :id",
         s=limit + 5, id=claim.attempt_id)
    assert _tick(db)[0].lost_attempts == 1
    attempt = db.get(HardwareOperationAttempt, claim.attempt_id)
    db.refresh(attempt)
    assert attempt.error_code == "LOST_EXECUTOR" and attempt.finished_at is not None
    # Pokus, jehož lease operace stále drží (executor pracuje), se nikdy neuzavírá.
    assert db.query(HardwareOperationAttempt).filter(HardwareOperationAttempt.operation_id == operation_id,
                                                     HardwareOperationAttempt.error_code == "LOST_EXECUTOR").count() == 1


@pytest.fixture()
def async_chunks(monkeypatch):
    sent, depth = [], {"value": 0}
    monkeypatch.setattr(settings, "ESL_UPDATE_DISPATCH", "async")
    monkeypatch.setattr(worker, "enqueue_update_chunk", lambda refs, user_id: sent.append([list(r) for r in refs]))
    monkeypatch.setattr(dispatch_signal, "request_refill", lambda group_id: False)
    monkeypatch.setattr(svc, "_updates_queue_depth", lambda: depth["value"])
    return SimpleNamespace(sent=sent, depth=depth)


def test_chunk_prepares_operations_for_the_dispatcher_and_does_not_send(db, site, io, async_chunks):  # noqa: F811
    job = create_update_job(db, tenant_id=site.tenant.id, device_ids=[site.a1.id, site.a2.id, site.b.id], requested_by=None, reason="BULK")
    assert dispatch_update_jobs(db, [job.id])["chunks"] == 1
    stats = process_update_items(db, async_chunks.sent[0])
    assert stats["processed"] == 3 and io.calls == []                             # žádné I/O v části dávky
    operations = db.query(HardwareOperation).filter(HardwareOperation.device_id.in_([site.a1.id, site.a2.id, site.b.id])).all()
    assert len(operations) == 3 and {o.status for o in operations} == {"QUEUED"}
    assert all(o.lease_token is None and o.next_attempt_at <= _now() for o in operations)        # splatné hned
    items = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).all()
    assert {i.status for i in items} == {JobStatus.PROCESSING} and all(i.claimed_until is not None for i in items)
    # Druhé doručení téže části (redelivery) nic nezaloží ani neodešle.
    again = process_update_items(db, async_chunks.sent[0])
    assert again["processed"] == 0 and again["skipped"] == 3
    assert db.query(HardwareOperation).filter(HardwareOperation.device_id.in_([site.a1.id, site.a2.id, site.b.id])).count() == 3
    # Odeslání: dispatcher -> executor (v testu synchronně).
    db.rollback()
    with SessionLocal() as session:
        hardware_dispatcher.refill(session, lambda operation_id, token: run_operation_and_settle(session, operation_id, dispatch_token=token),
                                   site.cid)
    assert len(io.submits) == 3 and io.clean()
    db.expire_all()
    assert {i.status for i in db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id)} == {JobStatus.SUCCESS}


def _drain_foreign_stale_items(db, async_chunks) -> None:
    """Sdílená testovací DB: staré QUEUED položky jiných testů sweep rozešle taky — vyřídit je předem (posune jim
    `updated_at`), aby test počítal jen své. Sweep „za 2 minuty“: vyřídí i cizí položky, které by lhůtu
    (ESL_UPDATE_UNCLAIMED_GRACE_SECONDS, převzetí) překročily až během testu — jinak je rozešle sweep testu."""
    redispatch_stale_queued_items(db, now=_now() + timedelta(minutes=2))
    async_chunks.sent.clear()


def test_lost_chunk_is_redispatched_by_the_sweep_within_two_minutes(db, site, async_chunks):  # noqa: F811
    _drain_foreign_stale_items(db, async_chunks)
    job = create_update_job(db, tenant_id=site.tenant.id, device_ids=[site.a1.id, site.a2.id], requested_by=None, reason="BULK")
    dispatch_update_jobs(db, [job.id])
    refs = async_chunks.sent.pop()
    ids = [uuid.UUID(ref[1]) for ref in refs]
    svc._ChunkClaim(db, ids)                                                      # worker část převzal ...
    claimed = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.id.in_(ids)).populate_existing().all()
    lease = settings.ESL_UPDATE_CHUNK_LEASE_SECONDS
    assert all(lease - 5 <= (item.claimed_until - _now()).total_seconds() <= lease + 1 for item in claimed)
    assert redispatch_stale_queued_items(db)["items"] == 0                        # převzetí platí: nic se neposílá
    # ... a spadl: převzetí přestal obnovovat. Sweep (každých 30 s) položky rozešle hned po vypršení.
    _sql(db, "UPDATE esl_update_job_items SET claimed_until = now() - interval '20 seconds' WHERE id = ANY(:ids)", ids=ids)
    result = redispatch_stale_queued_items(db)
    assert result["claim_expired"] == 2 and {ref[1] for chunk in async_chunks.sent for ref in chunk} == {str(i) for i in ids}
    assert lease + 15 <= result["lost_waited_s"] <= lease + 30
    assert lease + settings.ESL_UPDATE_SWEEP_SECONDS + 15 < 120                   # nejhorší případ: převzetí + perioda sweepu
    again = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.id.in_(ids)).populate_existing().all()
    assert all(item.claimed_until is None for item in again)                      # žádná bouře opakovaných rozeslání
    assert redispatch_stale_queued_items(db)["items"] == 0


def test_unclaimed_items_wait_while_the_queue_has_work_and_are_resent_when_it_is_empty(db, site, async_chunks):  # noqa: F811
    _drain_foreign_stale_items(db, async_chunks)
    job = create_update_job(db, tenant_id=site.tenant.id, device_ids=[site.a1.id], requested_by=None, reason="BULK")
    dispatch_update_jobs(db, [job.id])
    async_chunks.sent.clear()                                                     # zpráva se ztratila v brokeru
    _sql(db, "UPDATE esl_update_job_items SET updated_at = now() - interval '3 minutes' WHERE job_id = :j", j=job.id)
    async_chunks.depth["value"] = 40                                              # ve frontě čeká práce: není to ztráta
    assert redispatch_stale_queued_items(db)["items"] == 0 and async_chunks.sent == []
    async_chunks.depth["value"] = 0                                               # fronta je prázdná: položku nikdo nemá
    assert redispatch_stale_queued_items(db)["unclaimed"] == 1 and len(async_chunks.sent) == 1


# ================================================================================== 8 OTEVŘENÍ OKRUHU

def test_circuit_opening_time_is_taken_at_the_write_not_at_the_start_of_finalization(db, site):
    route = circuits.Route(site.tenant.id, site.cid, site.store_a.id, site.gw_a1)
    stale = _now() - timedelta(seconds=4)                                          # finalizace čekala 4 s na zámky
    signal = RouteSignal(SignalKind.FAILURE, CircuitScope.GATEWAY, immediate=True, reason="GATEWAY_OFFLINE")
    circuits.record_route_signal(db, route, signal, now=stale, commit_clock=True)
    db.commit()
    circuit = db.query(HardwareCircuit).filter(HardwareCircuit.scope_key == f"GATEWAY:{site.gw_a1}").one()
    assert circuit.state == "OPEN" and (_now() - circuit.opened_at).total_seconds() < 1.5
    # Bez commit_clock (simulovaný čas v testech / přehrávání) platí předaný čas.
    other = circuits.Route(site.tenant.id, site.cid, site.store_a.id, site.gw_a2)
    circuits.record_route_signal(db, other, signal, now=stale)
    db.commit()
    assert db.query(HardwareCircuit).filter(HardwareCircuit.scope_key == f"GATEWAY:{site.gw_a2}").one().opened_at == stale


def test_executor_rechecks_the_circuit_right_before_sending(db, site, io):  # noqa: F811
    """Dispatcher operaci uvolnil, zpráva čeká ve frontě a circuit trasy mezitím otevřel jiný krok. Executor to před
    fyzickým krokem ověří znovu: nic neodešle a operaci zaparkuje."""
    job = create_update_job(db, tenant_id=site.tenant.id, device_ids=[site.a1.id], requested_by=None, reason="TEST")
    item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).one()
    operation_id = svc.prepare_display_update(db, job, item)
    _sql(db, "UPDATE hardware_operations SET next_attempt_at = now() - interval '1 second' WHERE id = :id", id=operation_id)
    released = []
    hardware_dispatcher.refill(db, lambda op, token: released.append((op, token)), site.cid)
    assert [op for op, _token in released] == [operation_id]
    route = circuits.Route(site.tenant.id, site.cid, site.store_a.id, site.gw_a1)
    circuits.record_route_signal(db, route, RouteSignal(SignalKind.FAILURE, CircuitScope.GATEWAY, immediate=True,
                                                         reason="GATEWAY_OFFLINE"), now=_now(), commit_clock=True)
    db.commit()
    run = run_operation_and_settle(db, operation_id, dispatch_token=released[0][1])
    parked = _op(db, operation_id)
    assert run.steps == 0 and io.calls == []
    assert (parked.status, parked.next_attempt_at, parked.lease_token) == ("WAITING_CONNECTIVITY", None, None)


# ========================================================================== 2.3 EXECUTOR VE VLÁKNECH

def test_no_database_connection_is_held_during_adapter_io(db, site, io):  # noqa: F811
    """Sekce 2.3: během volání adaptéru nesmí úloha držet DB spojení ani transakci — jinak by pool vláken potřeboval
    spojení na každé vlákno. Měří se pool enginu v okamžiku I/O (vlastní session testu je vrácená)."""
    job = create_update_job(db, tenant_id=site.tenant.id, device_ids=[site.a1.id], requested_by=None, reason="TEST")
    item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).one()
    operation_id = svc.prepare_display_update(db, job, item)
    db.rollback()
    seen = []
    io.hooks.append(lambda operation, _payload: seen.append((operation, engine.pool.checkedout())))
    with SessionLocal() as session:
        run_operation_and_settle(session, operation_id)
    assert [operation for operation, _count in seen] == ["submit", "query"]
    assert all(count == 0 for _operation, count in seen) and io.clean()


def test_many_executor_threads_share_a_small_pool(db):
    """32 souběžných "odeslání" (vlákna) nad jedním procesem: každé má vlastní session, převzetí i výsledek se zapíšou
    a žádná operace se neprovede dvakrát."""
    topology = seed_topology(db, stores=8, gateways_per_store=2, prefix="test-")
    operations = seed_operations(db, topology, per_gateway=4)                     # 64 operací
    released = []
    hardware_dispatcher.refill(db, lambda operation_id, token: released.append((operation_id, token)), topology.provider_id,
                               limits=_limits(global_limit=64))
    assert len(released) == 64
    results, errors = [], []

    def execute(operation_id, token):
        try:
            with SessionLocal() as session:
                claim = hw_ops.claim_operation(session, operation_id, dispatch_token=token)
                time.sleep(0.01)                                          # I/O bez spojení
                results.append((operation_id, claim is not None))
                if claim is not None:
                    complete(session, [operation_id])
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=execute, args=pair) for pair in released + released[:16]]   # + 16 duplicitních zpráv
    for start in range(0, len(threads), 32):
        for thread in threads[start:start + 32]:
            thread.start()
        for thread in threads[start:start + 32]:
            thread.join(timeout=30)
    assert not errors
    assert sum(1 for _operation, claimed in results if claimed) == 64 and set(operations) == {op for op, claimed in results if claimed}


# ---------------------------------------------------------------------------------------------------------------
# ADR 8A-SCALE-1F/9 — application_name = původce transakce; harness dělí idle-in-transaction podle původce.

def test_application_name_is_derived_from_the_process_command(monkeypatch):
    from app.db.session import application_name
    monkeypatch.setattr(settings, "DB_APPLICATION_NAME", "")
    worker_cmd = ["/usr/local/bin/celery", "-A", "app.worker.celery_app", "worker", "--loglevel=INFO", "-Q", "dispatch"]
    assert application_name(worker_cmd) == "esl-worker:dispatch"
    assert application_name(["/usr/local/bin/celery", "-A", "x", "worker", "--queues=celery,polling,updates"]) \
        == "esl-worker:celery,polling,updates"
    assert application_name(["/usr/lib/python3/site-packages/celery/__main__.py", "-A", "x", "worker", "-Q", "hardware"]) \
        == "esl-worker:hardware"
    assert application_name(["/usr/local/bin/celery", "-A", "x", "beat", "--loglevel=INFO"]) == "esl-beat"
    assert application_name(["/usr/local/bin/celery", "-A", "x", "worker"]) == "esl-worker:celery"
    assert application_name(["/usr/local/bin/uvicorn", "app.main:app"]) == "esl-uvicorn"
    assert application_name(["/app/perf/scale_run.py", "s1"]) == "esl-scale_run"
    assert len(application_name(["celery", "worker", "-Q", ",".join(["hardware_serial"] * 10)])) <= 63
    monkeypatch.setattr(settings, "DB_APPLICATION_NAME", "esl-explicit")
    assert application_name(worker_cmd) == "esl-explicit"


def test_engine_connections_carry_the_application_name():
    from app.db.session import application_name
    with engine.connect() as connection:
        assert connection.execute(text("SELECT current_setting('application_name')")).scalar() == application_name()


def test_idle_in_transaction_origin_classification():
    from perf.scale_run import idle_origin
    for name in ("esl-worker:dispatch", "esl-worker:hardware", "esl-worker:updates", "esl-worker:hardware_serial",
                 "esl-worker:celery,polling,updates,hardware_serial", "", None, "pgadmin"):
        assert idle_origin(name) == "delivery", name           # tvrdé kritérium (i smíšený a neznámý = konzervativně)
    assert idle_origin("esl-worker:celery") == "minute_tasks"
    assert idle_origin("esl-beat") == "minute_tasks"
    assert idle_origin("esl-worker:polling") == "polling"
    assert idle_origin("esl-worker:celery,polling") == "minute_tasks"
    assert idle_origin("esl-uvicorn") == "api"
    assert idle_origin("esl-scale_run") == "harness"


# ---------------------------------------------------------------------------------------------------------------
# ADR 8A-SCALE-1F/10 — gap tracer prokazuje, že žádná transakce nepokračuje po I/O adaptéru.

def test_gap_tracer_flags_transaction_held_across_adapter_io(monkeypatch, caplog):
    from sqlalchemy import create_engine
    from app.core import sql_gap_trace
    from app.hardware import compat
    monkeypatch.setenv("ESL_SQL_GAP_TRACE_MS", "60000")
    traced = create_engine(settings.DATABASE_URL, poolclass=__import__("sqlalchemy.pool", fromlist=["NullPool"]).NullPool)
    try:
        assert sql_gap_trace.install(traced) is True
        flagged = lambda: [r for r in caplog.records if r.getMessage() == "adapter_io_in_open_transaction"]  # noqa: E731
        with caplog.at_level(logging.WARNING, logger="app.sql_gap_trace"):
            with traced.connect() as connection:          # I/O mezi dvěma příkazy jedné transakce -> nález
                connection.execute(text("SELECT 1"))
                compat.notify_io("submit")
                connection.execute(text("SELECT 1"))
                connection.rollback()
            assert len(flagged()) == 1 and flagged()[0].io_operation == "submit" and flagged()[0].io_calls == 1
            with traced.connect() as connection:          # I/O po COMMIT (správné pořadí) -> nic
                connection.execute(text("SELECT 1"))
                connection.commit()
                compat.notify_io("query")
                connection.execute(text("SELECT 1"))
                connection.commit()
            with traced.connect() as connection:          # I/O jiného vlákna během transakce -> nic
                connection.execute(text("SELECT 1"))
                worker = threading.Thread(target=compat.notify_io, args=("observe_health",))
                worker.start()
                worker.join()
                connection.execute(text("SELECT 1"))
                connection.commit()
            with traced.connect() as connection:          # I/O mezi posledním příkazem a COMMIT -> nález
                connection.execute(text("SELECT 1"))
                compat.notify_io("direct_query")
                connection.commit()
            assert [r.io_operation for r in flagged()] == ["submit", "direct_query"]
    finally:
        compat.io_observers[:] = [o for o in compat.io_observers if o is not sql_gap_trace._observe_io]
        traced.dispose()


def test_every_direct_adapter_call_notifies_io_observers():
    """Gap tracer vidí jen ohlášené I/O: každé volání adaptéru v aplikaci musí jít přes PreparedIO / přímé funkce
    compat (_notify) nebo mít těsně před sebou notify_io."""
    import pathlib
    import re
    root = pathlib.Path(__file__).resolve().parent.parent / "app"
    call = re.compile(r"\badapter\.(submit|query|query_gateway|observe_health)\((?!\))")   # 1G: + query_gateway
    missing = []
    for path in root.rglob("*.py"):
        lines = path.read_text(encoding="utf-8").splitlines()
        for index, line in enumerate(lines):
            if call.search(line) and not line.lstrip().startswith("#"):
                window = "\n".join(lines[max(0, index - 12):index])
                if "_notify(" not in window and "notify_io(" not in window:
                    missing.append(f"{path.relative_to(root)}:{index + 1}")
    assert missing == []


def test_lock_holder_coverage_pairs_postgres_log_with_lock_monitor(tmp_path):
    """Běh 3 (decision_2026-10-15): čekání > 500 ms z logu PostgreSQL se páruje s událostí monitoru zámků (držitel);
    nezachycené čekání se počítá do without_monitor_holder a čekání > 1 s rozhoduje pár běhů 2 + 3."""
    import json

    from perf import scale_gate_1f
    (tmp_path / "logs").mkdir()
    (tmp_path / "logs" / "postgres-locks.log").write_text("\n".join([
        "2026-10-15 10:00:01.000 UTC [294] LOG:  process 294 still waiting for ShareLock on transaction 5 after 100.1 ms",
        "2026-10-15 10:00:01.000 UTC [294] DETAIL:  Process holding the lock: 777. Wait queue: 294.",
        "2026-10-15 10:00:02.200 UTC [294] LOG:  process 294 acquired ShareLock on transaction 5 after 1295.1 ms",
        "2026-10-15 10:00:05.000 UTC [295] LOG:  process 295 still waiting for ShareLock on transaction 6 after 100.0 ms",
        "2026-10-15 10:00:05.000 UTC [295] DETAIL:  Process holding the lock: 778. Wait queue: 295.",
        "2026-10-15 10:00:05.600 UTC [295] LOG:  process 295 acquired ShareLock on transaction 6 after 700.0 ms",
        "2026-10-15 10:00:06.000 UTC [296] LOG:  process 296 acquired ShareLock on transaction 7 after 300.0 ms",
    ]) + "\n", encoding="utf-8")
    holder = {"pid": 777, "application_name": "esl-worker:hardware", "state": "idle in transaction", "xact_age_s": 1.3, "query": "UPDATE x"}
    monitor = {"events": [{"waiter_pid": 294, "at": "2026-10-15T10:00:01.200+00:00", "max_wait_s": 1.1, "holders": [holder]}],
               "pid_registry": {"778": ["esl-worker:updates"]}, "waits_over_500ms_without_holder": 0, "polls": 10}
    flows = {"s4": {"since": "2026-10-15T09:59:00", "until": "2026-10-15T10:01:00", "sampler": {"lock_monitor": monitor,
                                                                                               "lock_wait_samples_over_1s": 0}},
             "s1": None}
    coverage = scale_gate_1f.lock_holder_coverage(str(tmp_path), flows)
    assert coverage["log_waits_over_500ms_in_scenarios"] == 2
    assert coverage["with_monitor_holder"] == 1 and coverage["without_monitor_holder"] == 1
    assert coverage["without_holder"][0]["log_holder_apps"] == {"778": ["esl-worker:updates"]}
    assert coverage["holder_always_captured"] is False

    (tmp_path / "attempt2").mkdir()
    (tmp_path / "attempt2" / "summary.json").write_text(json.dumps(
        {"hard": [{"id": "no_lock_wait_over_1s", "status": "FAIL", "value": {"s4": {"samples_over_1s": 1}}}]}), encoding="utf-8")
    gates = {"lock_pair_run3": {"previous_run_dir": "attempt2", "rule": "r"}}
    checks = [{"id": "no_lock_wait_over_1s", "status": "PASS", "value": {}}]
    scale_gate_1f.apply_lock_pair(checks, str(tmp_path), flows, gates)
    assert checks[0]["status"] == "FAIL"                        # log 1295 ms v běhu 3 = výskyt se opakuje
    assert checks[0]["value"]["run2"]["status"] == "FAIL"
    assert checks[0]["value"]["run3"]["log_waits_over_1s"][0]["monitor_holders"] == [holder]
    (tmp_path / "logs" / "postgres-locks.log").write_text("", encoding="utf-8")
    monitor["events"] = []
    checks = [{"id": "no_lock_wait_over_1s", "status": "PASS", "value": {}}]
    scale_gate_1f.apply_lock_pair(checks, str(tmp_path), flows, gates)
    assert checks[0]["status"] == "PASS"


def test_chunk_projects_an_open_operation_of_the_same_content_into_the_item(db, site, io, async_chunks):  # noqa: F811
    """Smoke 28 na DEV: část dávky pro zařízení, jehož otevřená operace TÉHOŽ obsahu čeká (ACCEPTED bez termínu
    ověření, zaparkovaná WAITING_CONNECTIVITY), musí položku hned promítnout (SUCCESS / RETRYING) — dispatcher
    takovou operaci hned nevezme, takže PROCESSING by zůstalo napořád (na přímé cestě `_project_idle_operation`)."""
    devices = [site.a1.id, site.a2.id]
    first = create_update_job(db, tenant_id=site.tenant.id, device_ids=devices, requested_by=None, reason="BULK")
    dispatch_update_jobs(db, [first.id])
    process_update_items(db, async_chunks.sent.pop())
    operations = {o.device_id: o for o in db.query(HardwareOperation).filter(HardwareOperation.device_id.in_(devices))}
    operations[site.a1.id].status, operations[site.a1.id].next_attempt_at = "ACCEPTED", None
    operations[site.a2.id].status, operations[site.a2.id].next_attempt_at = "WAITING_CONNECTIVITY", None
    db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == first.id).update({"status": JobStatus.SUCCESS})
    db.commit()
    second = create_update_job(db, tenant_id=site.tenant.id, device_ids=devices, requested_by=None, reason="BULK")
    dispatch_update_jobs(db, [second.id])
    assert process_update_items(db, async_chunks.sent.pop())["processed"] == 2 and io.calls == []
    db.expire_all()
    items = {i.esl_device_id: i for i in db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == second.id)}
    assert items[site.a1.id].status == JobStatus.SUCCESS and items[site.a1.id].completed_at is not None
    assert items[site.a2.id].status == JobStatus.RETRYING
    assert {o.status for o in db.query(HardwareOperation).filter(HardwareOperation.device_id.in_(devices))} == {
        "ACCEPTED", "WAITING_CONNECTIVITY"}                                       # operace se nemění, nic se neposílá
