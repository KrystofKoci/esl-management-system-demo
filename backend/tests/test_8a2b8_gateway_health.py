"""
8A-2B-8 — gateway health, incidenty a řízený reconnect (+ body převzaté z review 8A-2B-7P).

POLITIKA HEALTH · PROJEKCE PRODEJNY · VÝPADEK GATEWAY -> INCIDENT -> RECONNECT · SLUČOVÁNÍ · VÝPADEK PRODEJNY ·
150 PRODEJEN · HROMADNÁ CHYBA KONFIGURACE · POLL · REVIEW 7P (taxonomie, read-only zkouška, položka jobu, termín,
jitter ověření) · API · SQL · SCHÉMA
"""
import uuid
from collections import Counter
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from app import worker
from app.core.config import settings
from app.db.session import SessionLocal, engine
from app.hardware.contracts import ConfirmationLevel, OperationKind, OutcomeClass, SubmitOutcome
from app.hardware.health import (
    GatewayObservation, HealthPolicy, ObservationSource, apply_observation, apply_staleness, store_health,
)
from app.hardware.operations import (
    NORMALIZED_FAILURES, FailureClass, HardwareOperationKind, OperationStatus, Transition, normalized_failure_of,
)
from app.models.audit import SystemEvent
from app.models.esl import ESLDevice, ESLStatus, ESLUpdateJob, ESLUpdateJobItem, JobStatus, SyncStatus
from app.models.hardware import Gateway, GatewayHealthTransition
from app.models.hardware_dispatch import HardwareCircuit
from app.models.hardware_operation import HardwareOperation
from app.services import gateway_health_service as health
from app.services import hardware_circuit_service as circuits
from app.services import hardware_operation_service as hw_ops
from app.services.esl_update_service import dispatch_hardware_operations
from perf.dispatcher import SqlCount, complete, seed_operations
from test_8a2b6_hardware_operations import _Scripted, _command, admin, client, io, scripted  # noqa: F401
from test_8a2b7_dispatcher import (  # noqa: F401 — sdílené fixtury a pomocníci
    _circuit, _clean_dispatch_state, _job, _limits, _open_operation, _row, _sim, _sql, _submits, _tick, seed_topology, site,
)

T0 = datetime(2026, 10, 8, 12, 0, tzinfo=timezone.utc)
POLICY = HealthPolicy(heartbeat_seconds=10, stale_multiplier=3, offline_failures=3, window_seconds=120,
                      degraded_failure_ratio=0.3, degraded_latency_ms=2000, stabilize_seconds=20, stabilize_successes=2)
DEVICE_EVENTS = ("UPDATE_FAILED", "ESL_OFFLINE", "UPDATE_RETRY_EXHAUSTED", "PRICE_MISMATCH")


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _obs(seconds: float, reachable: bool, **extra) -> GatewayObservation:
    return GatewayObservation(T0 + timedelta(seconds=seconds), ObservationSource.MANUAL, reachable, **extra)


def _gateway_state(status="UNKNOWN"):
    return SimpleNamespace(
        health_status=status, health_changed_at=None, health_reason=None, last_seen_at=None, last_heartbeat_at=None,
        health_fail_streak=0, health_ok_streak=0, health_ok_since=None, health_window_started_at=None, health_window_ok=0,
        health_window_fail=0, health_latency_ms=None, health_source=None, firmware_version=None, reported_capabilities={},
        capabilities_reported_at=None, reported_metrics={},
    )


@pytest.fixture(autouse=True)
def _isolate_health(monkeypatch):
    """Health vyhodnocení i incidenty jsou globální: každý test začíná bez cizích OFFLINE gateway, otevřených
    incidentů a s gateway ostatních testů "právě zkoušenými"; rychlá politika pro simulovaný čas."""
    with SessionLocal() as session:
        session.execute(text(
            "UPDATE gateways SET last_heartbeat_at = now() + interval '1 day', health_status = 'UNKNOWN', health_reason = NULL, "
            "health_fail_streak = 0, health_ok_streak = 0, health_ok_since = NULL, last_seen_at = NULL"))
        session.execute(text("UPDATE system_events SET is_resolved = true, resolved_at = now() WHERE NOT is_resolved "
                             "AND event_type = ANY(:types)"), {"types": list(health.INCIDENT_TYPES)})
        session.execute(text("UPDATE hardware_operations SET finished_at = finished_at - interval '2 hours' "
                             "WHERE status = 'FAILED' AND finished_at > now() - interval '1 hour'"))
        session.commit()
    monkeypatch.setattr(settings, "HW_HEALTH_HEARTBEAT_SECONDS", 10.0)
    monkeypatch.setattr(settings, "HW_HEALTH_STABILIZE_SECONDS", 20.0)
    yield


def _events(db, tenant_id, *types, open_only=True) -> list[SystemEvent]:
    query = db.query(SystemEvent).filter(SystemEvent.tenant_id == tenant_id, SystemEvent.event_type.in_(types))
    if open_only:
        query = query.filter(SystemEvent.is_resolved.is_(False))
    return query.populate_existing().all()


def _gw(db, gateway_id) -> Gateway:
    return db.query(Gateway).filter(Gateway.id == gateway_id).populate_existing().one()


def _history(db, gateway_id) -> list[tuple]:
    return [(t.from_status, t.to_status) for t in db.query(GatewayHealthTransition).filter(
        GatewayHealthTransition.gateway_id == gateway_id).order_by(GatewayHealthTransition.observed_at, GatewayHealthTransition.created_at)]


def _force_offline(db, gateway_id, at=None) -> None:
    at = at or _now()
    for index in range(settings.HW_HEALTH_OFFLINE_FAILURES):
        health.record_observation(db, gateway_id, GatewayObservation(at + timedelta(milliseconds=index), ObservationSource.MANUAL,
                                                                     False, reason="GATEWAY_OFFLINE"))
    db.commit()


# ============================================================================================ POLITIKA

def test_observation_sources_are_one_normalized_structure():
    assert {s.value for s in ObservationSource} == {"SIMULATOR", "ADAPTER_POLL", "OPERATION_OUTCOME", "MANUAL", "WEBHOOK"}
    fields = set(GatewayObservation.__dataclass_fields__)
    assert {"observed_at", "source", "reachable", "latency_ms", "status", "metrics", "firmware_version", "reported_capabilities"} <= fields


def test_health_transitions_with_hysteresis_and_no_transition_storm():
    gateway, transitions = _gateway_state(), []

    def feed(seconds, reachable, **extra):
        transition = apply_observation(gateway, _obs(seconds, reachable, **extra), POLICY)
        if transition is not None:
            transitions.append((transition.from_status, transition.to_status))

    feed(0, True, firmware_version="fw-1", reported_capabilities={"max_devices": 10})
    assert gateway.health_status == "ONLINE" and gateway.firmware_version == "fw-1" and gateway.reported_capabilities == {"max_devices": 10}
    feed(1, False)                                                 # jedno selhání: DEGRADED, ne OFFLINE
    feed(2, False)
    assert gateway.health_status == "DEGRADED"
    feed(3, False)                                                 # tři v řadě -> OFFLINE
    assert gateway.health_status == "OFFLINE"
    for second in range(4, 40):                                    # kmitání: úspěch / selhání — zůstává OFFLINE
        feed(second, second % 2 == 0)
    assert gateway.health_status == "OFFLINE"
    feed(40, True)
    feed(50, True)                                                 # dva úspěchy, ale jen 10 s < stabilizace 20 s
    assert gateway.health_status == "OFFLINE"
    feed(61, True)
    assert gateway.health_status == "ONLINE" and gateway.health_reason == "STABILIZED"
    assert transitions == [("UNKNOWN", "ONLINE"), ("ONLINE", "DEGRADED"), ("DEGRADED", "OFFLINE"), ("OFFLINE", "ONLINE")]
    # Latence nad prahem = DEGRADED; po čistém okně zpět ONLINE.
    feed(62, True, latency_ms=5000)
    assert gateway.health_status == "DEGRADED" and gateway.health_reason == "HIGH_LATENCY"
    feed(63, True, latency_ms=20)
    assert gateway.health_status == "ONLINE"


def test_staleness_and_open_circuit_mean_offline_but_unknown_stays_unknown():
    gateway = _gateway_state()
    assert apply_staleness(gateway, POLICY, T0) is None and gateway.health_status == "UNKNOWN"     # nikdy neviděná
    apply_observation(gateway, _obs(0, True, heartbeat=True), POLICY)
    # Monitor gateway dál zkouší (heartbeat), jen bez úspěchu: 3 x heartbeat bez úspěšného pozorování = OFFLINE.
    gateway.last_heartbeat_at = T0 + timedelta(seconds=25)
    assert apply_staleness(gateway, POLICY, T0 + timedelta(seconds=30)) is None
    assert apply_staleness(gateway, POLICY, T0 + timedelta(seconds=31)).to_status == "OFFLINE" and gateway.health_reason == "STALE"
    # Mezera monitoru (výpadek brokeru, deploy): starý je i poslední pokus -> nic se nevyvozuje.
    idle = _gateway_state()
    apply_observation(idle, _obs(0, True, heartbeat=True), POLICY)
    assert apply_staleness(idle, POLICY, T0 + timedelta(minutes=16)) is None and idle.health_status == "ONLINE"
    other = _gateway_state("ONLINE")
    assert apply_staleness(other, POLICY, T0, circuit_open=True).reason == "CIRCUIT_OPEN"
    assert apply_staleness(other, POLICY, T0, circuit_open=True) is None                            # jen jeden přechod


def test_store_health_is_a_projection_of_its_gateways():
    assert store_health([])["status"] == "UNKNOWN"
    assert store_health(["OFFLINE", "OFFLINE"]) == {"status": "OFFLINE", "gateways_total": 2, "gateways_online": 0,
                                                    "gateways_degraded": 0, "gateways_offline": 2, "gateways_unknown": 0}
    assert store_health(["ONLINE", "OFFLINE"])["status"] == "DEGRADED"
    assert store_health(["ONLINE", "DEGRADED"])["status"] == "DEGRADED"
    assert store_health(["ONLINE", "UNKNOWN"])["status"] == "ONLINE"
    assert store_health(["UNKNOWN"])["status"] == "UNKNOWN"


# ==================================================================== VÝPADEK GATEWAY -> RECONNECT

def test_gateway_outage_incident_parking_reconnect_and_resolution(db, site, io):
    tenant, gateway_id, key = site.tenant.id, site.gw_a1, f"GATEWAY:{site.gw_a1}"
    _sim().set_gateway_online(site.cid, gateway_id, False)
    for _ in range(3):                                             # 3 selhání trasy = pozorování zdarma -> OFFLINE
        _job(db, site, "a1")
    gateway = _gw(db, gateway_id)
    assert (gateway.health_status, gateway.health_source) == ("OFFLINE", "OPERATION_OUTCOME")
    circuit = _circuit(db, key)
    assert circuit.state == "OPEN" and circuit.reason.startswith("GATEWAY_HEALTH_")   # proaktivně, bez čekání na 5 selhání
    operation = _open_operation(db, site.a1)
    sends = _submits(db, operation.id)
    assert sends == 3

    start = _now()
    first = health.evaluate(db, now=start)
    assert first["incidents_opened"] == 1
    assert [(e.entity_type, e.entity_id) for e in _events(db, tenant, "GATEWAY_OFFLINE")] == [("Gateway", str(gateway_id))]
    assert health.evaluate(db, now=start + timedelta(seconds=11))["incidents_opened"] == 0          # žádná duplicita
    assert len(_events(db, tenant, "GATEWAY_OFFLINE", open_only=False)) == 1
    # Během výpadku: práce se parkuje bez odeslání, položka má viditelný stav, ŽÁDNÝ device incident.
    io.calls.clear()
    item = _job(db, site, "a1")["a1"]
    operation = _row(db, operation.id)
    assert (operation.status, operation.next_attempt_at) == ("WAITING_CONNECTIVITY", None) and io.calls == []
    assert item.status == JobStatus.RETRYING and "konektivit" in item.last_error
    assert _events(db, tenant, *DEVICE_EVENTS, open_only=False) == []
    assert _job(db, site, "a2", "b")["b"].status == JobStatus.SUCCESS                               # ostatní trasy jedou
    assert _history(db, gateway_id) == [("UNKNOWN", "OFFLINE")]

    # Obnova: úspěšné probe, ale před stabilizací se nic neuvolní — ani po termínu zkoušky circuitu.
    _sim().set_gateway_online(site.cid, gateway_id, True)
    _sim().set_gateway_latency(site.cid, gateway_id, 40)
    recovery = start + timedelta(seconds=30)
    health.evaluate(db, now=recovery)
    _sql(db, "UPDATE hardware_circuits SET open_until = :t WHERE scope_key = :k", t=recovery, k=key)
    io.calls.clear()
    assert dispatch_hardware_operations(db, now=recovery + timedelta(seconds=1)).released == [] and io.calls == []
    assert _gw(db, gateway_id).health_status == "OFFLINE"
    health.evaluate(db, now=recovery + timedelta(seconds=11))
    stabilized = recovery + timedelta(seconds=22)
    result = health.evaluate(db, now=stabilized)
    gateway = _gw(db, gateway_id)
    assert gateway.health_status == "ONLINE" and result["transitions"] == 1
    assert (gateway.firmware_version, gateway.health_latency_ms) == ("sim-gw-1.0", 40) and gateway.reported_capabilities
    assert _history(db, gateway_id) == [("UNKNOWN", "OFFLINE"), ("OFFLINE", "ONLINE")]              # žádná bouře přechodů
    assert len(_events(db, tenant, "GATEWAY_OFFLINE")) == 1                                         # circuit ještě není zavřený
    # Zavřít circuit smí jen zkouška: jedna operace, jeden submit s aktuálním obsahem.
    released = dispatch_hardware_operations(db, now=stabilized + timedelta(seconds=1))
    assert released.probes == 1 and len(io.submits) == 1, (released.as_dict(), io.calls, _circuit(db, key).state)
    assert _row(db, operation.id).status == "CONFIRMED" and _circuit(db, key).state == "CLOSED"
    dispatch_hardware_operations(db, now=stabilized + timedelta(seconds=6))   # další tick: nic zaparkovaného nezbylo
    final = health.evaluate(db, now=stabilized + timedelta(seconds=12))
    assert final["incidents_resolved"] == 1 and _events(db, tenant, "GATEWAY_OFFLINE") == []
    assert _gw(db, gateway_id).health_reason == "RECONCILED"
    db.refresh(site.a1)
    assert site.a1.sync_status == SyncStatus.IN_SYNC and io.clean()


def test_four_price_changes_during_outage_result_in_one_submit_of_the_last(db, site, io):
    circuits.open_gateway_circuit(db, circuits.Route(site.tenant.id, site.cid, site.store_a.id, site.gw_a1),
                                  reason="TEST_OUTAGE", now=_now())
    db.commit()
    version_before = site.a1.desired_version
    for price in ("100.00", "110.00", "95.00", "105.00"):
        site.product.base_price = Decimal(price)
        db.commit()
        _job(db, site, "a1")
    operation = _open_operation(db, site.a1)
    open_operations = db.query(HardwareOperation).filter(HardwareOperation.device_id == site.a1.id,
                                                         HardwareOperation.status.notin_(hw_ops.TERMINAL_STATUSES)).count()
    assert (open_operations, operation.status, operation.generation, _submits(db, operation.id)) == (1, "WAITING_CONNECTIVITY", 4, 0)
    assert io.submits == []
    # Historie zachovala všechny čtyři změny (záměr), hardware zatím nedostal nic.
    assert db.query(ESLUpdateJob).filter(ESLUpdateJob.tenant_id == site.tenant.id).count() == 4
    db.refresh(site.a1)
    assert site.a1.desired_version == version_before + 4 and site.a1.desired_price == 105.0
    _sql(db, "UPDATE hardware_circuits SET open_until = now() - interval '1 second' WHERE scope_key = :k", k=f"GATEWAY:{site.gw_a1}")
    assert dispatch_hardware_operations(db).probes == 1
    assert len(io.submits) == 1 and io.requests[-1].content_fingerprint == site.a1.desired_fingerprint
    operation = _row(db, operation.id)
    assert (operation.status, operation.attempt_count) == ("CONFIRMED", 1)
    db.refresh(site.a1)
    assert site.a1.sync_status == SyncStatus.IN_SYNC and site.a1.actual_price == 105.0


def test_inflight_operations_are_verified_after_reconnect_never_resent(db, site, io):
    _sql(db, "UPDATE esl_devices SET lifecycle_status = 'PROVISIONING' WHERE id = :id", id=site.a1.id)
    operation = hw_ops.create_operation(db, site.a1, HardwareOperationKind.PROVISION)
    db.commit()
    assert hw_ops.claim_operation(db, operation.id, cross_boundary=True) is not None       # odesláno, výsledek nepřišel
    start = _now()
    _force_offline(db, site.gw_a1, start)
    for seconds in (1, 12, 23):
        health.record_observation(db, site.gw_a1, GatewayObservation(start + timedelta(seconds=seconds), ObservationSource.MANUAL, True))
    db.commit()
    assert _gw(db, site.gw_a1).health_reason == "STABILIZED"
    io.calls.clear()
    result = health.evaluate(db, now=start + timedelta(seconds=24), probe=False)
    assert result["verify_marked"] == 1
    row = _row(db, operation.id)
    assert (row.status, row.lease_token, row.failure_code) == ("VERIFY_REQUIRED", None, "RECONNECT_VERIFY")
    _sql(db, "UPDATE hardware_circuits SET open_until = now() - interval '1 second'")
    dispatch_hardware_operations(db, now=start + timedelta(seconds=40))
    assert io.submits == [] and "query" in io.kinds()               # další krok je DOTAZ


# ============================================================================== VÝPADEK PRODEJNY

def test_store_outage_is_one_store_incident_and_no_device_incidents(db, site, io):
    _sim().set_store_online(site.cid, site.store_a.id, False)
    for _ in range(3):
        _job(db, site, "a1", "a2", "b")
    # Selhání obou gateway se sčítají v circuitu PRODEJNY (práh 5) -> ten se otevře dřív, než by obě gateway došly do OFFLINE.
    assert _circuit(db, f"STORE:{site.cid}:{site.store_a.id}").state == "OPEN"
    assert "OFFLINE" in {_gw(db, site.gw_a1).health_status, _gw(db, site.gw_a2).health_status}
    health.evaluate(db, probe=False)
    health.evaluate(db, probe=False)
    stores = _events(db, site.tenant.id, "STORE_OFFLINE", open_only=False)
    assert [(e.entity_type, e.entity_id) for e in stores] == [("Store", str(site.store_a.id))]
    assert _events(db, site.tenant.id, "GATEWAY_OFFLINE", open_only=False) == []           # zahrnuto do STORE_OFFLINE
    assert _events(db, site.tenant.id, *DEVICE_EVENTS, open_only=False) == []              # 0 device incidentů
    projection = health.store_health_map(db, [site.store_a.id, site.store_b.id])
    assert projection[site.store_a.id]["status"] in ("OFFLINE", "DEGRADED") and projection[site.store_a.id]["gateways_offline"] >= 1
    assert _job(db, site, "b")["b"].status == JobStatus.SUCCESS


def test_one_offline_store_among_150_does_not_change_throughput_of_the_others(db):
    topology = seed_topology(db, stores=150, prefix="test-")
    seed_operations(db, topology, per_gateway=3)
    offline_store = topology.store_ids[40]
    _force_offline(db, topology.gateways[offline_store][0])
    health.evaluate(db, probe=False)
    assert len(_events(db, topology.tenant_id, "STORE_OFFLINE")) == 1
    served, now, previous = Counter(), _now(), []
    for _ in range(30):
        complete(db, previous)
        result, previous = _tick(db, _limits(global_limit=10, store_limit=2), now=now)
        served.update(d.candidate.store_id for d in result.decisions if d.released)
        now += timedelta(seconds=5)
    healthy = [served.get(store, 0) for store in topology.store_ids if store != offline_store]
    assert served.get(offline_store, 0) == 0 and min(healthy) == 2 and max(healthy) <= 3   # 300 slotů / 149 zdravých prodejen
    assert db.query(HardwareOperation).filter(HardwareOperation.store_id == offline_store,
                                              HardwareOperation.status == "WAITING_CONNECTIVITY").count() == 3


# ======================================================================= HROMADNÁ CHYBA KONFIGURACE

def test_bulk_mapping_conflict_is_one_surge_incident_and_no_circuit(db, site, io, scripted, monkeypatch):  # noqa: F811
    monkeypatch.setattr(settings, "HW_INCIDENT_SURGE_THRESHOLD", 6)
    world = scripted(_Scripted(operations={OperationKind.IDENTIFY}, respond=lambda request: SubmitOutcome(
        request.request_id, OutcomeClass.REJECTED_PERMANENT, error_code="TENANT_MAPPING_CONFLICT")))
    for _ in range(7):
        assert hw_ops.run_operation(db, _command(db, world.device)).status == "FAILED"
    assert health.sync_incidents(db) == (1, 0) and health.sync_incidents(db) == (0, 0)
    (incident,) = _events(db, world.device.tenant_id, "DEVICE_FAILURE_SURGE", open_only=False)
    assert (incident.entity_type, incident.entity_id, incident.severity) == ("Store", str(world.device.store_id), "WARNING")
    assert incident.payload["normalized_failure"] == "TENANT_MAPPING_CONFLICT" and incident.payload["failed_operations"] == 7
    assert db.query(HardwareCircuit).filter(HardwareCircuit.provider_connection_id == world.connection.id).count() == 0
    _sql(db, "UPDATE hardware_operations SET finished_at = finished_at - interval '2 hours' WHERE device_id = :d", d=world.device.id)
    assert health.sync_incidents(db) == (0, 1)                      # okno vyprázdněno -> auto-resolve


# ================================================================================================ POLL

def test_poll_skips_devices_behind_offline_gateway_and_records_route_observations(db, site, io):
    _job(db, site, "a1", "a2", "b")
    _force_offline(db, site.gw_a1)
    _sim().set_gateway_online(site.cid, site.gw_a2, False)          # a2: gateway nedosažitelná, health to ještě neví
    # Po testu se obnoví PŮVODNÍ aktivita tenantů (dřív se aktivovali všichni, i ti, které jiný test záměrně vypnul).
    inactive = [str(row[0]) for row in db.execute(text("SELECT id FROM tenants WHERE NOT is_active"))]
    _sql(db, "UPDATE tenants SET is_active = (id = :t)", t=site.tenant.id)
    io.calls.clear()
    lock = SimpleNamespace(extend=lambda: True)
    try:
        with SqlCount(engine) as counter:
            result = worker._poll_all_devices({"tenants_checked": 0, "devices_checked": 0, "errors": 0, "recovery_suppressed": 0}, lock)
    finally:
        _sql(db, "UPDATE tenants SET is_active = NOT (id::text = ANY(CAST(:inactive AS text[])))", inactive=inactive)
    assert (result["skipped_connectivity"], result["devices_checked"], result["errors"]) == (1, 2, 0)
    assert len([call for call in io.calls if call[0] == "query"]) == 2                     # a1 se vůbec neoslovilo
    assert result["gateway_observations"] >= 1
    gateway = _gw(db, site.gw_a2)
    assert (gateway.health_source, gateway.health_fail_streak) == ("ADAPTER_POLL", 1)
    # Bounded: health / circuit stav = 2 dotazy na celý běh, žádný dotaz na gateway za zařízení.
    lookups = [s for s in counter.statements if "FROM gateways" in s or "FROM hardware_circuits" in s]
    assert len(lookups) <= 2 + 2 + 2                                 # stav tras + snímek topologie + zápis 1-2 pozorování
    assert _events(db, site.tenant.id, "ESL_OFFLINE", open_only=False) == []


# ========================================================================= PŘEVZATO Z REVIEW 8A-2B-7P

@pytest.mark.parametrize("status", ["FAILED", "EXPIRED"])
@pytest.mark.parametrize("failure_class", [None, *[item.value for item in FailureClass]])
def test_no_unsuccessful_operation_is_left_without_a_normalized_class(failure_class, status):
    normalized = normalized_failure_of(failure_class, None, status=status)
    assert normalized is not None and normalized.value in NORMALIZED_FAILURES
    assert normalized_failure_of(None, None, status="CONFIRMED") is None


def test_new_classes_are_explicit_and_stored_failures_all_resolve(db, site, io):
    assert normalized_failure_of("CONTENT_MISMATCH", "READBACK_MISMATCH").value == "VERIFICATION_MISMATCH"
    assert normalized_failure_of("DEADLINE_EXCEEDED", "DEADLINE_EXCEEDED").value == "DEADLINE_EXCEEDED"
    assert normalized_failure_of("INTERNAL_ERROR", "DEVICE_MISSING").value == "INTERNAL_ERROR"
    assert len(NORMALIZED_FAILURES) == 15
    rows = db.execute(text("SELECT DISTINCT failure_class, failure_code, status FROM hardware_operations WHERE status IN ('FAILED', 'EXPIRED')")).all()
    assert all(normalized_failure_of(r.failure_class, r.failure_code, status=r.status) is not None for r in rows)


def test_credential_circuit_is_probed_read_only_and_never_sacrifices_an_operation(db, site, io, scripted):  # noqa: F811
    world = scripted(_Scripted(operations={OperationKind.IDENTIFY}, respond=lambda request: SubmitOutcome(
        request.request_id, OutcomeClass.AUTH_FAILED, error_code="AUTH_FAILED", message="401")))
    hw_ops.run_operation(db, _command(db, world.device))
    key = f"PROVIDER_CONNECTION:{world.connection.id}"
    circuit = _circuit(db, key)
    assert circuit.state == "OPEN" and circuit.probe_readonly is True
    assert health.sync_incidents(db) == (1, 0)                      # jeden incident providera
    waiting = _command(db, world.device)
    hw_ops.run_operation(db, waiting)
    assert _row(db, waiting).status == "WAITING_CONNECTIVITY" and len(world.adapter.submitted) == 1
    _sql(db, "UPDATE hardware_circuits SET open_until = now() - interval '1 second' WHERE scope_key = :k", k=key)
    tick = dispatch_hardware_operations(db)
    assert (tick.probes, tick.released) == (0, []) and _circuit(db, key).state == "HALF_OPEN"     # žádná zkouška operací
    assert len(world.adapter.submitted) == 1 and _row(db, waiting).status == "WAITING_CONNECTIVITY"
    world.adapter.respond = lambda request: SubmitOutcome(   # údaje opraveny
        request.request_id, OutcomeClass.ACCEPTED, confirmation_level=ConfirmationLevel.DEVICE_ACKNOWLEDGED)
    assert health.evaluate(db, probe=False)["readonly_probes"] == 1
    assert world.adapter.queried == 1 and len(world.adapter.submitted) == 1                       # read-only dotaz, žádný příkaz
    circuit = _circuit(db, key)
    assert (circuit.state, circuit.probe_readonly) == ("CLOSED", False)
    _sql(db, "UPDATE hardware_circuits SET ramp_until = NULL")
    for _ in range(3):
        dispatch_hardware_operations(db, now=_now() + timedelta(seconds=10 * (_ + 1)))
    assert _row(db, waiting).status == "CONFIRMED" and len(world.adapter.submitted) == 2
    health.sync_incidents(db)
    (incident,) = _events(db, world.device.tenant_id, "PROVIDER_UNAVAILABLE", open_only=False)
    assert incident.is_resolved is True                             # auto-resolve po zavření circuitu


def test_parked_operation_with_a_deadline_expires_on_time_behind_an_open_circuit(db, site, io):
    circuits.open_gateway_circuit(db, circuits.Route(site.tenant.id, site.cid, site.store_a.id, site.gw_a1), reason="TEST", now=_now())
    db.commit()
    operation = hw_ops.create_operation(db, site.a1, HardwareOperationKind.IDENTIFY)
    db.commit()
    hw_ops.run_operation(db, operation.id)
    row = _row(db, operation.id)
    assert (row.status, row.next_attempt_at) == ("WAITING_CONNECTIVITY", None) and row.deadline_at is not None
    assert dispatch_hardware_operations(db).deadline_expired == []                                # termín ještě nenastal
    _sql(db, "UPDATE hardware_operations SET deadline_at = now() - interval '1 second' WHERE id = :id", id=operation.id)
    assert dispatch_hardware_operations(db).deadline_expired == [operation.id]
    row = _row(db, operation.id)
    assert (row.status, row.failure_class, row.finished_at is not None) == ("EXPIRED", "DEADLINE_EXCEEDED", True)
    assert io.submits == [] and normalized_failure_of(row.failure_class, row.failure_code, status=row.status).value == "DEADLINE_EXCEEDED"
    assert _circuit(db, f"GATEWAY:{site.gw_a1}").state == "OPEN"


def test_verification_retries_carry_bounded_jitter():
    delays = set()
    for _ in range(40):
        operation = SimpleNamespace(id=uuid.uuid4(), attempt_seq=2)
        for status in (OperationStatus.VERIFY_REQUIRED, OperationStatus.ACCEPTED, OperationStatus.RETRY_WAIT):
            jittered = hw_ops._with_retry_jitter(operation, Transition(status, delay_seconds=15.0))
            assert 15.0 <= jittered.delay_seconds <= 18.0
            assert jittered == hw_ops._with_retry_jitter(operation, Transition(status, delay_seconds=15.0))   # deterministické
            delays.add(round(jittered.delay_seconds, 3))
    assert len(delays) > 30
    immediate = Transition(OperationStatus.VERIFY_REQUIRED, delay_seconds=0.0)
    assert hw_ops._with_retry_jitter(SimpleNamespace(id=uuid.uuid4(), attempt_seq=1), immediate) is immediate


def test_job_item_of_a_tick_parked_operation_shows_waiting_for_connectivity(db, site, io):
    from test_8a2b6_hardware_operations import create_update_job, prepare_display_update

    job = create_update_job(db, tenant_id=site.tenant.id, device_ids=[site.a1.id], requested_by=None, reason="TEST")
    item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).one()
    operation_id = prepare_display_update(db, job, item)            # operace čeká ve frontě, položka PROCESSING
    db.refresh(item)
    assert item.status == JobStatus.PROCESSING
    _sql(db, "UPDATE hardware_operations SET next_attempt_at = now() - interval '1 second' WHERE id = :id", id=operation_id)
    circuits.open_gateway_circuit(db, circuits.Route(site.tenant.id, site.cid, site.store_a.id, site.gw_a1), reason="TEST", now=_now())
    db.commit()
    assert dispatch_hardware_operations(db).parked == 1 and io.submits == []
    db.refresh(item)
    assert item.status == JobStatus.RETRYING and item.last_error.startswith("Čeká na konektivitu")
    assert item.next_retry_at > _now() + timedelta(hours=23)        # sweeper "ztracených retry" ji nechá být


# ========================================================================================= API A SQL

def test_api_exposes_gateway_health_store_projection_and_incident_scope(db, site, io, admin):  # noqa: F811
    _force_offline(db, site.gw_a1)
    health.evaluate(db, probe=False)
    (incident,) = _events(db, site.tenant.id, "GATEWAY_OFFLINE")
    body = client.get(f"/api/gateways/{site.gw_a1}", headers=admin.headers).json()
    assert (body["health_status"], body["open_incident_id"]) == ("OFFLINE", str(incident.id))
    assert body["health_changed_at"] and "last_heartbeat_at" in body and "last_seen_at" in body
    listed = {g["id"]: g for g in client.get("/api/gateways", headers=admin.headers).json()["items"]}
    assert listed[str(site.gw_a1)]["open_incident_id"] == str(incident.id) and listed[str(site.gw_a2)]["open_incident_id"] is None
    stores = {s["id"]: s["hardware_health"] for s in client.get("/api/stores", headers=admin.headers).json()}
    assert stores[str(site.store_a.id)]["status"] == "DEGRADED" and stores[str(site.store_a.id)]["gateways_offline"] == 1
    page = client.get("/api/dashboard/events/page", params={"entity_type": "Gateway", "entity_id": str(site.gw_a1)},
                      headers=admin.headers).json()
    assert [e["event_type"] for e in page["items"]] == ["GATEWAY_OFFLINE"]


def test_evaluation_and_tick_sql_do_not_grow_with_gateway_count(db):
    def cost(stores: int) -> tuple[int, int]:
        topology = seed_topology(db, stores=stores, gateways_per_store=2, prefix="test-")
        seed_operations(db, topology, per_gateway=2)
        _sql(db, "UPDATE gateways SET health_status = 'ONLINE', last_seen_at = now() WHERE tenant_id = :t", t=topology.tenant_id)
        health.evaluate(db, probe=False)
        with SqlCount(engine) as evaluation:
            health.evaluate(db, probe=False)
        with SqlCount(engine) as tick:
            _result, sent = _tick(db, _limits(global_limit=10, store_limit=2))
        complete(db, sent)
        return evaluation.count, tick.count

    small, large = cost(5), cost(120)
    print(f"\n[8A-2B-8 SQL] evaluate: {small[0]} / {large[0]} příkazů, tick: {small[1]} / {large[1]} příkazů (5 / 120 prodejen)")
    # tick: 16 od 8A-SCALE-1F (sweep 5 + skupiny a aktivní 2 + výběr skupiny 9 — viz test_tick_cost_does_not_grow_with_stores_or_backlog)
    assert small[0] == large[0] <= 14 and small[1] == large[1] == 16


def test_schema_guards_health_counters(db, site):
    try:
        db.execute(text("UPDATE gateways SET health_fail_streak = -1 WHERE id = :id"), {"id": site.gw_a1})
        db.commit()
        rejected = False
    except IntegrityError:
        db.rollback()
        rejected = True
    assert rejected
    indexes = {row[0] for row in db.execute(text("SELECT indexname FROM pg_indexes WHERE tablename IN ('gateways', 'hardware_operations')"))}
    assert {"ix_gateways_health_attention", "ix_gateways_heartbeat_due", "ix_hardware_operations_deadline",
            "ix_hardware_operations_failed_finished"} <= indexes
    db.rollback()


def test_broker_outage_costs_one_publish_attempt_per_tick_and_returns_every_lease(db):
    """Drill v2: při zastaveném Redis trvalo jedno zveřejnění ~105 s a tick jich zkoušel desítky."""
    from kombu.exceptions import OperationalError

    from app.services.hardware_dispatcher import dispatch_tick

    topology = seed_topology(db, stores=4, prefix="test-")
    operations = set(seed_operations(db, topology, per_gateway=2))
    attempts = []

    def broker_down(operation_id, _token):
        attempts.append(operation_id)
        raise OperationalError("Error -2 connecting to redis:6379")

    result = dispatch_tick(db, broker_down, now=_now(), limits=_limits())
    assert (len(result.released), result.published, result.publish_failed, len(attempts)) == (8, 0, 8, 1)
    rows = db.query(HardwareOperation).filter(HardwareOperation.id.in_(operations)).populate_existing().all()
    assert {row.status for row in rows} == {"QUEUED"} and all(row.lease_token is None for row in rows)
    assert worker.execute_hardware_operation_task.ignore_result is True
    assert worker._PUBLISH_RETRY["max_retries"] == 1


def test_monitor_gap_and_provider_outage_do_not_take_gateways_offline(db, site, io, monkeypatch):
    """Drill v2, běh 1: po 16 min bez vyhodnocování označilo první vyhodnocení 500 gateway za STALE."""
    _sql(db, "UPDATE gateways SET health_status = 'ONLINE', last_seen_at = now() - interval '16 minutes', "
             "last_heartbeat_at = now() - interval '16 minutes' WHERE id IN (:a, :b)", a=site.gw_a1, b=site.gw_a2)
    result = health.evaluate(db, probe=False)                      # monitor gateway 16 min nezkoušel
    assert result["transitions"] == 0 and _gw(db, site.gw_a1).health_status == "ONLINE"
    assert db.query(HardwareCircuit).filter(HardwareCircuit.gateway_id == site.gw_a1).count() == 0
    # Nedostupný PROVIDER (simulátor bez Redis) není pozorování gateway: žádné selhání, žádný přechod.
    from app.adapters.esl import simulator

    def backend_down(*_args, **_kwargs):
        raise simulator.redis.RedisError("down")

    monkeypatch.setattr(simulator._redis_client, "mget", backend_down)
    for step in range(4):
        assert health.evaluate(db, now=_now() + timedelta(seconds=11 * step))["transitions"] == 0
    gateway = _gw(db, site.gw_a1)
    assert (gateway.health_status, gateway.health_fail_streak) == ("ONLINE", 0)
    assert _events(db, site.tenant.id, "GATEWAY_OFFLINE", "STORE_OFFLINE", open_only=False) == []


def test_idle_gateway_circuit_is_closed_by_a_read_only_probe_not_left_half_open(db, site, io):
    """Circuit otevřený proaktivně z health, za kterým nečeká žádná operace: dispatcher nemá čím zkoušet."""
    start, key = _now(), f"GATEWAY:{site.gw_a1}"
    _sim().set_gateway_online(site.cid, site.gw_a1, False)
    for step in range(3):
        health.evaluate(db, now=start + timedelta(seconds=11 * step))
    assert _gw(db, site.gw_a1).health_status == "OFFLINE" and _circuit(db, key).state == "OPEN"
    assert len(_events(db, site.tenant.id, "GATEWAY_OFFLINE")) == 1
    _sim().set_gateway_online(site.cid, site.gw_a1, True)
    for step in range(3, 7):                                       # stabilizace: 2 úspěchy po dobu >= 20 s
        health.evaluate(db, now=start + timedelta(seconds=11 * step))
    assert _gw(db, site.gw_a1).health_status == "ONLINE"
    tick = dispatch_hardware_operations(db, now=start + timedelta(seconds=80))
    assert tick.probes == 0 and _circuit(db, key).state == "HALF_OPEN" and io.submits == []
    final = health.evaluate(db, now=start + timedelta(seconds=88))
    assert final["readonly_probes"] == 1 and _circuit(db, key).state == "CLOSED"       # zavřela ho ZKOUŠKA (read-only)
    dispatch_hardware_operations(db, now=start + timedelta(seconds=93))   # tick po zavření: nic zaparkovaného k uvolnění
    health.evaluate(db, now=start + timedelta(seconds=99))
    assert _events(db, site.tenant.id, "GATEWAY_OFFLINE") == [] and _gw(db, site.gw_a1).health_reason == "RECONCILED"


# ================================================================ DOHÁNĚNÍ PO OBNOVĚ NEPOSTUPUJE (8A-2B-8P)

def test_stalled_catchup_is_one_gateway_incident_without_device_incidents_and_resolves_itself(db, site, io, monkeypatch):
    """Gateway je zpět ONLINE a její circuit zavřený, ale dohánění (priorita RECONNECT_CATCHUP) déle než práh
    nepostupuje, protože jediný slot gateway drží operace, jejíž executor neodpovídá."""
    monkeypatch.setattr(settings, "HW_DISPATCH_RAMP_SECONDS", 0.0)
    tenant, gateway_id, key = site.tenant.id, site.gw_a1, f"GATEWAY:{site.gw_a1}"
    site.a3 = ESLDevice(tenant_id=tenant, hardware_id=f"D8-{uuid.uuid4().hex[:10]}", adapter_type="simulator", display_width=296,
                        display_height=128, display_colors=[], store_id=site.store_a.id, assigned_product_id=site.product.id,
                        status=ESLStatus.UNKNOWN, gateway_id=gateway_id)
    db.add(site.a3)
    db.commit()

    # Výpadek: obě zařízení za gateway mají změnu, která čeká na konektivitu.
    _sim().set_gateway_online(site.cid, gateway_id, False)
    for _ in range(3):
        _job(db, site, "a1", "a3")
    assert _gw(db, gateway_id).health_status == "OFFLINE" and _circuit(db, key).state == "OPEN"
    operations = {name: _open_operation(db, getattr(site, name)) for name in ("a1", "a3")}
    assert {operation.status for operation in operations.values()} == {"WAITING_CONNECTIVITY"}
    start = _now()
    assert health.evaluate(db, now=start)["incidents_opened"] == 1                           # GATEWAY_OFFLINE

    # Obnova: stabilizace -> zkouška circuitu (jedna operace) -> CLOSED. Druhá operace je dohánění, které zbývá.
    _sim().set_gateway_online(site.cid, gateway_id, True)
    for seconds in (30, 41, 52):
        health.evaluate(db, now=start + timedelta(seconds=seconds))
    assert _gw(db, gateway_id).health_status == "ONLINE"
    probe = dispatch_hardware_operations(db, now=start + timedelta(seconds=53))
    assert probe.probes == 1 and _circuit(db, key).state == "CLOSED", probe.as_dict()
    (waiting_name,) = [name for name, operation in operations.items() if _row(db, operation.id).status != "CONFIRMED"]
    waiting, sends = operations[waiting_name], _submits(db, operations[waiting_name].id)
    # Zablokovaný rozpočet: jediný slot gateway drží operace s platným lease, jejíž executor se neozývá.
    monkeypatch.setattr(settings, "HW_DISPATCH_GATEWAY_LIMIT", 1)
    busy = hw_ops.create_operation(db, site.a1 if waiting_name == "a3" else site.a3, HardwareOperationKind.IDENTIFY)
    db.commit()
    assert hw_ops.claim_operation(db, busy.id) is not None
    _sql(db, "UPDATE hardware_operations SET lease_expires_at = now() + interval '2 hours', deadline_at = now() + interval '2 hours' "
             "WHERE id = :id", id=busy.id)
    blocked = start + timedelta(seconds=60)
    for step in range(3):
        tick = dispatch_hardware_operations(db, now=blocked + timedelta(seconds=10 * step))
        assert tick.released == [], tick.as_dict()
    row = _row(db, waiting.id)
    assert row.priority == 30 and row.next_attempt_at is not None and _submits(db, waiting.id) == sends
    health.evaluate(db, now=blocked + timedelta(seconds=30))
    assert _events(db, tenant, "GATEWAY_OFFLINE") == [] and _gw(db, gateway_id).health_reason == "RECONCILED"
    assert _events(db, tenant, "RECONCILIATION_STALLED", open_only=False) == []              # pod prahem žádný incident

    # Nad prahem: právě jeden incident na gateway, žádný incident zařízení; opakované ticky nic neduplikují.
    later = blocked + timedelta(seconds=settings.HW_INCIDENT_STALLED_SECONDS + 60)
    assert dispatch_hardware_operations(db, now=later).released == []
    assert health.evaluate(db, now=later)["incidents_opened"] == 1
    (incident,) = _events(db, tenant, "RECONCILIATION_STALLED")
    assert (incident.entity_type, incident.entity_id, incident.severity, incident.store_id) == ("Gateway", str(gateway_id), "WARNING", site.store_a.id)
    assert incident.payload == {"waiting_operations": 1}
    for step in (1, 2, 3):
        assert dispatch_hardware_operations(db, now=later + timedelta(seconds=11 * step)).released == []
        assert health.evaluate(db, now=later + timedelta(seconds=11 * step))["incidents_opened"] == 0
    assert len(_events(db, tenant, "RECONCILIATION_STALLED", open_only=False)) == 1
    assert _events(db, tenant, *DEVICE_EVENTS, open_only=False) == []
    assert _row(db, waiting.id).status != "CONFIRMED" and _submits(db, waiting.id) == sends

    # Odblokování: dohánění doběhne jedním odesláním a incident se uzavře sám.
    complete(db, [busy.id])
    released = dispatch_hardware_operations(db, now=later + timedelta(seconds=40))
    assert [operation_id for operation_id, _ in released.released] == [waiting.id]
    assert _row(db, waiting.id).status == "CONFIRMED" and _submits(db, waiting.id) == sends + 1
    assert health.evaluate(db, now=later + timedelta(seconds=50))["incidents_resolved"] == 1
    (resolved,) = _events(db, tenant, "RECONCILIATION_STALLED", open_only=False)
    assert resolved.is_resolved is True
    assert health.evaluate(db, now=later + timedelta(seconds=61))["incidents_opened"] == 0   # a neotevře se znovu
    device = getattr(site, waiting_name)
    db.refresh(device)
    assert device.sync_status == SyncStatus.IN_SYNC and _events(db, tenant, *DEVICE_EVENTS, open_only=False) == []
