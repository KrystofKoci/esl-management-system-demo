"""
8A-2B-9 — store_operational_summary, výjimkové pohledy a backoff visibility.

DEFINICE ČÍTAČŮ (souhrn == seznam) · PŘEPOČET (dávkový, idempotentní, bez zámků, staleness) · PŘEHLED VS. DOSAVADNÍ KPI ·
RBAC A TENANT IZOLACE · KONTRAKT API · POČET SQL (přepočet i request path) · BACKOFF VISIBILITY · SCHEDULE
"""
import itertools
import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import func, literal, select, text

from app import worker
from app.core.config import settings
from app.db.session import SessionLocal, engine
from app.hardware.health import store_health
from app.hardware.simulator_topology import ensure_simulator_connection
from app.main import app
from app.models.audit import AuditLog, SystemEvent
from app.models.auth import RoleName
from app.models.esl import ESLDevice, ESLStatus, ESLUpdateJob, ESLUpdateJobItem, JobStatus, SyncStatus
from app.models.hardware import Gateway
from app.models.hardware_operation import HardwareOperation
from app.models.store import Store
from app.models.store_summary import COUNTERS, DEVICE_COUNTERS, StoreOperationalSummary
from app.models.tenant import Tenant
from app.services import store_summary_service as service
from perf.dispatcher import SqlCount, purge, seed_operations, seed_topology
from test_recovery_2 import _auth, _user

client = TestClient(app, raise_server_exceptions=False)
FORBIDDEN_IN_REQUEST_PATH = ("esl_devices", "hardware_operations")


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _get(path: str, headers: dict, **params):
    response = client.get(path, headers=headers, params=params)
    assert response.status_code == 200, (path, params, response.status_code, response.text)
    return response.json()


def _device(db, tenant, cid, *, store=None, gateway=None, state="UNKNOWN", status=ESLStatus.ONLINE,
            sync=SyncStatus.UNKNOWN, desired_changed_at=None, confirmed_at=None) -> ESLDevice:
    """Zařízení ve zvoleném stavu (pole se zapisují přímo — testuje se počítání, ne cesta, kterou stav vznikl)."""
    desired = "a" * 64 if state != "UNKNOWN" else None
    confirmed = {"IN_SYNC": desired, "DRIFT": "b" * 64}.get(state)
    device = ESLDevice(
        tenant_id=tenant.id, hardware_id=f"S9-{uuid.uuid4().hex[:12]}", adapter_type="simulator", display_width=296,
        display_height=128, display_colors=[], status=status, sync_status=sync, provider_connection_id=cid,
        store_id=store.id if store else None, gateway_id=gateway.id if gateway else None,
        display_sync_state=state, desired_fingerprint=desired, desired_version=1 if desired else 0,
        desired_changed_at=desired_changed_at, confirmed_fingerprint=confirmed,
        confirmed_at=(confirmed_at or _now()) if confirmed else None,
        confirmation_level="DISPLAY_CONFIRMED" if confirmed else "NONE",
    )
    db.add(device)
    return device


def _operation(db, device, status, *, next_attempt_at=None, failure=(None, None), finished=False) -> HardwareOperation:
    operation_id = uuid.uuid4()
    operation = HardwareOperation(
        id=operation_id, tenant_id=device.tenant_id, store_id=device.store_id, gateway_id=device.gateway_id,
        provider_connection_id=device.provider_connection_id, device_id=device.id, kind="IDENTIFY", semantics_class="COMMAND",
        status=status, idempotency_key=f"{operation_id.hex}:1", next_attempt_at=next_attempt_at, attempt_count=1,
        failure_class=failure[0], failure_code=failure[1], finished_at=_now() if finished else None,
    )
    db.add(operation)
    return operation


def _event(db, tenant, *, store=None, entity_type="ESLDevice", entity_id="x", event_type="UPDATE_FAILED", resolved=False):
    db.add(SystemEvent(
        tenant_id=tenant.id, timestamp=_now(), event_type=event_type, severity="WARNING", entity_type=entity_type,
        entity_id=str(entity_id), store_id=store.id if store else None, message="8A-2B-9 test", is_resolved=resolved,
        resolved_at=_now() if resolved else None))


def _gateway(db, tenant, cid, store, name, *, health, lifecycle="ACTIVE") -> Gateway:
    gateway = Gateway(tenant_id=tenant.id, store_id=store.id, provider_connection_id=cid, name=name, kind="DEDICATED_GATEWAY",
                      lifecycle_status=lifecycle, health_status=health)
    db.add(gateway)
    return gateway


def _settle(tenant_ids) -> None:
    """Úklid po testu: nic z těchto dat nesmí zůstat "otevřené" pro globální úlohy dalších testů (sweeper, dispatcher,
    vyhodnocení health, incidenty)."""
    with SessionLocal() as session:
        params = {"t": list(tenant_ids)}
        for statement in (
            "UPDATE esl_update_job_items SET status = 'SUCCESS', next_retry_at = NULL, completed_at = now() "
            "WHERE tenant_id = ANY(:t) AND status IN ('QUEUED', 'PROCESSING', 'RETRYING')",
            "UPDATE esl_update_jobs SET status = 'SUCCESS', completed_at = now() WHERE tenant_id = ANY(:t)",
            "UPDATE hardware_operations SET status = 'CANCELLED', finished_at = now(), next_attempt_at = NULL "
            "WHERE tenant_id = ANY(:t) AND finished_at IS NULL",
            "UPDATE system_events SET is_resolved = true, resolved_at = now() WHERE tenant_id = ANY(:t) AND NOT is_resolved",
            "UPDATE gateways SET health_status = 'UNKNOWN' WHERE tenant_id = ANY(:t)",
            "DELETE FROM store_operational_summary WHERE tenant_id = ANY(:t)",
        ):
            session.execute(text(statement), params)
        session.commit()


@pytest.fixture()
def world(db, tenant):
    """
    Tenant se třemi prodejnami a rozloženým stavem (čísla jsou v EXPECTED):
      A  dvě gateway (ONLINE + OFFLINE -> DEGRADED), 12 zařízení ve všech stavech obsahu, 2 otevřené události
      B  jedna ONLINE gateway + jedna DISABLED, 7 zařízení, operace v RETRY_WAIT / WAITING_CONNECTIVITY, 1 událost
      C  prázdná prodejna bez gateway
    + 2 zařízení bez prodejny a druhý tenant s vlastní prodejnou.
    """
    cid = ensure_simulator_connection(db, tenant.id)
    a, b, c = (Store(tenant_id=tenant.id, name=f"S9 {name}", city="Kladno") for name in ("A", "B", "C"))
    db.add_all([a, b, c])
    db.flush()
    g1 = _gateway(db, tenant, cid, a, "g1", health="ONLINE")
    g2 = _gateway(db, tenant, cid, a, "g2", health="OFFLINE")
    g3 = _gateway(db, tenant, cid, b, "g3", health="ONLINE")
    g4 = _gateway(db, tenant, cid, b, "g4", health="OFFLINE", lifecycle="DISABLED")
    db.flush()
    t0, hour = _now(), timedelta(hours=1)
    device = lambda **kw: _device(db, tenant, cid, **kw)  # noqa: E731
    A = [
        *[device(store=a, gateway=g1, state="IN_SYNC", sync=SyncStatus.IN_SYNC, confirmed_at=t0 - 2 * hour) for _ in range(3)],
        device(store=a, gateway=g1, state="PENDING", desired_changed_at=t0 - 3 * hour),
        device(store=a, gateway=g1, state="PENDING", status=ESLStatus.UPDATING, sync=SyncStatus.OUT_OF_SYNC, desired_changed_at=t0 - hour),
        device(store=a, gateway=g1, state="UNCONFIRMED", desired_changed_at=t0 - hour),
        device(store=a, gateway=g1, state="DRIFT", sync=SyncStatus.OUT_OF_SYNC, desired_changed_at=t0 - hour, confirmed_at=t0 - 4 * hour),
        device(store=a, gateway=g1, state="FAILED", status=ESLStatus.ERROR, sync=SyncStatus.OUT_OF_SYNC, desired_changed_at=t0 - 5 * hour),
        device(store=a, gateway=g1, state="FAILED", desired_changed_at=t0 - hour),
        device(store=a, gateway=g1, state="IN_SYNC", status=ESLStatus.LOW_BATTERY, sync=SyncStatus.IN_SYNC, confirmed_at=t0 - timedelta(minutes=10)),
        device(store=a, gateway=g2, status=ESLStatus.OFFLINE),
        device(store=a, gateway=g2, status=ESLStatus.OFFLINE),
    ]
    B = [
        device(store=b, gateway=g3, state="IN_SYNC", sync=SyncStatus.IN_SYNC, confirmed_at=t0 - 2 * hour),
        device(store=b, gateway=g3, state="IN_SYNC", sync=SyncStatus.IN_SYNC, confirmed_at=t0 - 2 * hour),
        device(store=b, gateway=g3, state="PENDING", desired_changed_at=t0 - hour),
        device(store=b, gateway=g3, state="PENDING", desired_changed_at=t0 - hour),
        device(store=b, gateway=g3, state="PENDING", desired_changed_at=t0 - hour),
        device(store=b, gateway=g3, state="IN_SYNC", sync=SyncStatus.IN_SYNC, confirmed_at=t0 - 2 * hour),
        device(store=b, gateway=g4, status=ESLStatus.UNKNOWN),   # za DISABLED gateway: není "unreachable"
    ]
    storeless = [device(state="IN_SYNC", sync=SyncStatus.IN_SYNC), device(status=ESLStatus.UNKNOWN)]
    # 8A-2B-11B: výjimky zákonných náležitostí (bitová maska): 1 = podklad slevy, 2 = jednotková cena, 4 = původ / jakost.
    A[0].price_compliance_issues, A[1].price_compliance_issues, A[2].price_compliance_issues = 1, 1 | 2, 4
    B[0].price_compliance_issues = 2
    # 8A-2B-11BP: 8 = cenovka příliš malá pro oznámení slevy, 16 = pro povinné údaje.
    A[3].price_compliance_issues, B[1].price_compliance_issues, B[2].price_compliance_issues = 8, 16, 16
    db.flush()
    # Operace: backoff, čekání na konektivitu (zaparkovaná i s termínem) a historie, která se nepočítá.
    backoff = _operation(db, B[2], "RETRY_WAIT", next_attempt_at=t0 + timedelta(seconds=600), failure=("RATE_LIMITED", "RATE_LIMITED"))
    parked = _operation(db, B[3], "WAITING_CONNECTIVITY", failure=("UNREACHABLE", "GATEWAY_OFFLINE"))
    waiting = _operation(db, B[4], "WAITING_CONNECTIVITY", next_attempt_at=t0 + timedelta(seconds=300), failure=("UNREACHABLE", "GATEWAY_OFFLINE"))
    _operation(db, B[5], "CONFIRMED", finished=True)
    _operation(db, B[5], "FAILED", failure=("DEVICE_REJECTED", "UPDATE_REJECTED"), finished=True)
    # Položky update jobů: pending má dvě zařízení v A (jedno dvakrát); dokončená položka se nepočítá.
    job = ESLUpdateJob(tenant_id=tenant.id, status=JobStatus.PROCESSING, requested_at=t0, reason="TEST")
    db.add(job)
    db.flush()
    for target, status, retry_at in ((A[3], JobStatus.QUEUED, None), (A[3], JobStatus.RETRYING, t0 + timedelta(seconds=60)),
                                     (A[4], JobStatus.PROCESSING, None), (A[0], JobStatus.SUCCESS, None)):
        db.add(ESLUpdateJobItem(tenant_id=tenant.id, job_id=job.id, esl_device_id=target.id, status=status, next_retry_at=retry_at))
    # Události: otevřené se počítají jen s prodejnou.
    _event(db, tenant, store=a, entity_id=A[7].id)
    _event(db, tenant, store=a, entity_type="Gateway", entity_id=g2.id, event_type="GATEWAY_OFFLINE")
    _event(db, tenant, store=a, entity_id=A[8].id, resolved=True)
    _event(db, tenant, store=b, entity_id=B[2].id)
    _event(db, tenant, entity_type="Integration", event_type="ERP_SYNC_FAILED")

    other = Tenant(name="S9 other", slug=f"test-{uuid.uuid4().hex[:8]}")
    db.add(other)
    db.flush()
    other_cid = ensure_simulator_connection(db, other.id)
    other_store = Store(tenant_id=other.id, name="S9 cizí", city="Brno")
    db.add(other_store)
    db.flush()
    other_gateway = _gateway(db, other, other_cid, other_store, "gx", health="ONLINE")
    db.flush()
    _device(db, other, other_cid, store=other_store, gateway=other_gateway, state="FAILED")
    db.commit()

    headers = SimpleNamespace(
        admin=_auth(_user(db, tenant, RoleName.TENANT_ADMIN)), manager=_auth(_user(db, tenant, RoleName.STORE_MANAGER, [a])),
        readonly=_auth(_user(db, tenant, RoleName.READ_ONLY, [b])), nobody=_auth(_user(db, tenant, RoleName.STORE_OPERATOR)),
        other=_auth(_user(db, other, RoleName.TENANT_ADMIN)),
    )
    yield SimpleNamespace(tenant=tenant, other=other, a=a, b=b, c=c, other_store=other_store, A=A, B=B, storeless=storeless,
                          g1=g1, g2=g2, g3=g3, t0=t0, headers=headers, backoff=backoff, parked=parked, waiting=waiting)
    _settle([tenant.id, other.id])


# Nezávislý orákl: čísla odvozená ručně z dat fixtury `world`.
EXPECTED = {
    "a": dict(device_total=12, device_in_sync=4, device_pending=2, device_unconfirmed=1, device_drift=1, device_failed=2,
              device_backoff=0, device_unreachable=2, device_low_battery=1, device_offline=2, device_online=7, device_error=1,
              device_out_of_sync=3, device_pending_update=2, gateways_total=2, gateways_online=1, gateways_degraded=0,
              gateways_offline=1, open_incidents=2, waiting_connectivity_ops=0, price_mismatch_count=0, shelf_pos_mismatch_count=0,
              # 8A-2B-11B: výjimky zákonných náležitostí (viz device(..., issues=...) ve fixtuře)
              device_reference_missing=2, device_unit_price_missing=1, device_produce_info_missing=1,
              device_label_too_small_discount=1, device_label_too_small_required=0),
    "b": dict(device_total=7, device_in_sync=3, device_pending=3, device_unconfirmed=0, device_drift=0, device_failed=0,
              device_backoff=1, device_unreachable=0, device_low_battery=0, device_offline=0, device_online=6, device_error=0,
              device_out_of_sync=0, device_pending_update=0, gateways_total=1, gateways_online=1, gateways_degraded=0,
              gateways_offline=0, open_incidents=1, waiting_connectivity_ops=2, price_mismatch_count=0, shelf_pos_mismatch_count=0,
              device_reference_missing=0, device_unit_price_missing=1, device_produce_info_missing=0,
              device_label_too_small_discount=0, device_label_too_small_required=2),
    "c": {name: 0 for name in COUNTERS},
}
EXPECTED_HEALTH = {"a": "DEGRADED", "b": "ONLINE", "c": "UNKNOWN"}
EXPECTED_STORELESS = dict(device_total=2, device_in_sync=1, device_online=1)


def _row(db, tenant, store) -> StoreOperationalSummary:
    db.rollback()
    return db.execute(select(StoreOperationalSummary).where(
        StoreOperationalSummary.tenant_id == tenant.id,
        StoreOperationalSummary.store_id.is_not_distinct_from(store.id if store else None),
    ).execution_options(populate_existing=True)).scalar_one_or_none()


# ======================================================================================== DEFINICE ČÍTAČŮ

def test_recompute_writes_one_row_per_store_with_the_expected_counters(db, world):
    service.recompute(db)
    for key in ("a", "b", "c"):
        row = _row(db, world.tenant, getattr(world, key))
        assert {name: getattr(row, name) for name in COUNTERS} == EXPECTED[key], key
        assert row.store_health == EXPECTED_HEALTH[key]
    a = _row(db, world.tenant, world.a)
    assert a.oldest_pending_at == world.A[3].desired_changed_at          # nejstarší NEpotvrzený obsah (FAILED se nepočítá)
    assert a.last_confirmed_update_at == world.A[9].confirmed_at
    assert a.computed_at is not None and a.compute_duration_ms >= 0
    storeless = _row(db, world.tenant, None)
    assert {name: getattr(storeless, name) for name in EXPECTED_STORELESS} == EXPECTED_STORELESS
    assert storeless.gateways_total == 0 and storeless.store_health == "UNKNOWN"
    assert db.execute(select(StoreOperationalSummary).where(StoreOperationalSummary.tenant_id == world.tenant.id)).all().__len__() == 4


def test_every_counter_equals_the_total_of_the_list_it_links_to(db, world):
    """Kliknutí na číslo vede na seznam se stejným počtem: pro KAŽDÝ čítač, každou prodejnu i celý tenant."""
    service.recompute(db)
    checked = set()
    for key in ("a", "b", "c"):
        detail = _get(f"/api/stores/{getattr(world, key).id}/summary", world.headers.admin)
        assert set(detail["links"]) == set(COUNTERS)                     # žádný čítač bez seznamu
        for counter, link in detail["links"].items():
            total = _get(link["endpoint"], world.headers.admin, limit=1, **link["params"])["total"]
            assert total == detail[counter] == EXPECTED[key][counter], (key, counter, link)
            checked.add(counter)
    assert checked == set(COUNTERS)
    overview = _get("/api/dashboard/overview", world.headers.admin)
    for counter, link in overview["links"].items():                     # celý tenant včetně zařízení bez prodejny
        total = _get(link["endpoint"], world.headers.admin, limit=1, **link["params"])["total"]
        assert total == overview["counters"][counter], (counter, link)
    assert overview["counters"]["device_total"] == 12 + 7 + 2
    assert set(overview["links"]) == set(DEVICE_COUNTERS) | {"gateways_total", "gateways_online", "gateways_degraded", "gateways_offline"}


def test_counter_definitions_live_in_one_place_and_cover_every_device_column():
    assert tuple(counter.column for counter in service.DEVICE_COUNTERS) == DEVICE_COUNTERS
    # Parametry seznamu jsou jen ty, které GET /api/esl opravdu zná.
    known = {"display_sync_state", "backoff", "unreachable", "status_filter", "sync_status", "pending_update",
             "compliance_issue"}
    assert {name for counter in service.DEVICE_COUNTERS for name in counter.list_params} <= known


@pytest.mark.parametrize("total,online,degraded,offline", [
    combo for combo in itertools.product(range(4), repeat=4) if combo[1] + combo[2] + combo[3] <= combo[0]])
def test_sql_store_health_matches_the_python_projection(db, total, online, degraded, offline):
    statuses = ["ONLINE"] * online + ["DEGRADED"] * degraded + ["OFFLINE"] * offline + ["UNKNOWN"] * (total - online - degraded - offline)
    sql = db.execute(select(service.store_health_expression(literal(total), literal(online), literal(degraded), literal(offline)))).scalar()
    db.rollback()
    assert sql == store_health(statuses)["status"]


# ======================================================================================== PŘEPOČET

def test_recompute_is_idempotent_and_writes_no_events_or_audit(db, world):
    def snapshot():
        db.rollback()
        return {(row.store_id, name): getattr(row, name) for row in db.execute(select(StoreOperationalSummary).where(
            StoreOperationalSummary.tenant_id == world.tenant.id).execution_options(populate_existing=True)).scalars()
            for name in (*COUNTERS, "store_health", "oldest_pending_at", "last_confirmed_update_at")}

    def side_effects():
        counts = (db.query(SystemEvent).count(), db.query(AuditLog).count())
        db.rollback()
        return counts

    before = side_effects()
    first = service.recompute(db)
    values = snapshot()
    second = service.recompute(db)
    assert snapshot() == values and len(values) == 4 * (len(COUNTERS) + 3)
    assert first["rows"] == second["rows"] and second["removed"] == 0
    assert side_effects() == before                                      # metrika: žádný SystemEvent ani AuditLog


def test_recompute_follows_changes_and_drops_rows_that_no_longer_apply(db, world):
    service.recompute(db)
    assert _row(db, world.tenant, None) is not None
    for device in world.storeless:                                       # zařízení bez prodejny dostanou prodejnu C
        device.store_id = world.c.id
    world.g2.health_status = "ONLINE"
    db.commit()
    service.recompute(db)
    assert _row(db, world.tenant, None) is None                          # řádek "bez prodejny" už nemá co nést
    c, a = _row(db, world.tenant, world.c), _row(db, world.tenant, world.a)
    assert (c.device_total, c.device_in_sync) == (2, 1)
    assert (a.store_health, a.gateways_online, a.gateways_offline, a.device_unreachable) == ("ONLINE", 2, 0, 0)
    store_c = SimpleNamespace(id=world.c.id)
    db.execute(text("UPDATE esl_devices SET store_id = NULL WHERE store_id = :s"), {"s": store_c.id})
    db.execute(text("DELETE FROM stores WHERE id = :s"), {"s": store_c.id})   # smazání prodejny odstraní i její souhrn
    db.commit()
    assert _row(db, world.tenant, store_c) is None


def test_overlapping_recompute_is_skipped_not_queued(db, world):
    with SessionLocal() as other:
        other.execute(select(service.func.pg_advisory_xact_lock(service._RECOMPUTE_LOCK_KEY)))
        assert service.recompute(db) == {"rows": 0, "removed": 0, "skipped": "overlap"}
        other.rollback()
    assert service.recompute(db)["rows"] >= 4


def test_recompute_does_not_wait_for_locked_devices_operations_or_gateways(db, world):
    """Dispatcher / executor / health drží řádkové zámky zařízení, operací, gateway a circuitů — přepočet je jen čte
    a nečeká (zapisuje pouze řádky souhrnu). Platí i naopak: běžná úprava prodejny přepočet neblokuje."""
    service.recompute(db)
    with SessionLocal() as holder:
        for table in ("esl_devices", "hardware_operations", "gateways", "hardware_circuits"):
            holder.execute(text(f"SELECT 1 FROM {table} WHERE tenant_id = :t FOR UPDATE"), {"t": world.tenant.id})
        holder.execute(text("UPDATE stores SET city = city WHERE tenant_id = :t"), {"t": world.tenant.id})
        db.execute(text("SET lock_timeout = '2s'"))
        db.commit()
        try:
            result = service.recompute(db)
        finally:
            db.rollback()
            db.execute(text("RESET lock_timeout"))
            db.commit()
        holder.rollback()
    assert result["rows"] >= 4 and "skipped" not in result
    assert _row(db, world.tenant, world.a).device_total == 12


def test_summary_older_than_three_intervals_is_stale(db, world, monkeypatch):
    monkeypatch.setattr(settings, "STORE_SUMMARY_INTERVAL_SECONDS", 60.0)
    now = _now()
    assert service.is_stale(None) and not service.is_stale(now - timedelta(seconds=179), now)
    assert service.is_stale(now - timedelta(seconds=181), now)
    service.recompute(db)
    fresh = _get("/api/stores/summary", world.headers.admin)
    assert (fresh["stale"], fresh["interval_seconds"]) == (False, 60.0) and fresh["age_seconds"] < 30
    assert not any(item["stale"] for item in fresh["items"]) and not _get("/api/dashboard/overview", world.headers.admin)["stale"]
    db.execute(text("UPDATE store_operational_summary SET computed_at = now() - interval '4 minutes' WHERE tenant_id = :t"),
               {"t": world.tenant.id})
    db.commit()
    old = _get("/api/stores/summary", world.headers.admin)
    assert old["stale"] is True and 240 <= old["age_seconds"] < 300 and all(item["stale"] for item in old["items"])
    overview = _get("/api/dashboard/overview", world.headers.admin)
    assert overview["stale"] is True and overview["computed_at"] == old["computed_at"]
    assert _get(f"/api/stores/{world.a.id}/summary", world.headers.admin)["stale"] is True


def test_store_without_a_summary_row_reads_as_empty_and_stale(db, world):
    """Prodejna založená po posledním přepočtu: detail vrací nuly a `stale`, seznam ji ukáže až po přepočtu."""
    detail = _get(f"/api/stores/{world.a.id}/summary", world.headers.admin)
    assert detail["stale"] is True and detail["computed_at"] is None and detail["device_total"] == 0
    assert _get("/api/stores/summary", world.headers.admin)["total"] == 0
    overview = _get("/api/dashboard/overview", world.headers.admin)
    assert overview["stale"] is True and overview["stores"]["total"] == 0 and overview["esl_total"] == 0


# ======================================================================================== PŘEHLED VS. DOSAVADNÍ KPI

LEGACY_KEYS = ("esl_total", "esl_online", "esl_offline", "esl_low_battery", "esl_errors", "esl_out_of_sync", "pending_updates",
               "last_erp_sync", "last_erp_sync_status", "unresolved_events")


@pytest.mark.parametrize("role", ["admin", "manager", "readonly", "nobody"])
def test_overview_kpi_values_equal_the_existing_dashboard_summary(db, world, role):
    """KPI karty přepnuté na souhrn ukazují stejná čísla jako dosavadní živý COUNT — pro každou roli."""
    service.recompute(db)
    headers = getattr(world.headers, role)
    live, overview = _get("/api/dashboard/summary", headers), _get("/api/dashboard/overview", headers)
    assert {key: overview[key] for key in LEGACY_KEYS} == {key: live[key] for key in LEGACY_KEYS}
    assert overview["esl_total"] == {"admin": 21, "manager": 12, "readonly": 7, "nobody": 0}[role]


def test_overview_store_block(db, world):
    service.recompute(db)
    overview = _get("/api/dashboard/overview", world.headers.admin)
    assert overview["stores"] == {"total": 3, "healthy": 1, "degraded": 1, "offline": 0, "unknown": 1, "exceptions": 2, "shadow": 0, "paused": 0}
    assert overview["esl"] == {"total": 21, "confirmed": 8, "pending": 5, "unconfirmed": 1, "drift": 1, "failed": 2,
                               "backoff": 1, "unreachable": 2}
    assert overview["gateways"] == {"total": 3, "online": 2, "degraded": 0, "offline": 1}
    assert (overview["open_incidents"], overview["waiting_connectivity_ops"]) == (3, 2)
    assert overview["unresolved_events"] == 4                           # živý počet včetně události bez prodejny
    for health, expected in (("ONLINE", 1), ("DEGRADED", 1), ("OFFLINE", 0), ("UNKNOWN", 1)):   # blok -> seznam prodejen
        assert _get("/api/stores/summary", world.headers.admin, health=health)["total"] == expected
    assert _get("/api/stores/summary", world.headers.admin, exceptions_only=True)["total"] == overview["stores"]["exceptions"]


# ======================================================================================== SEZNAM PRODEJEN

def test_store_list_is_sorted_worst_first_and_filters_run_before_paging(db, world):
    service.recompute(db)
    page = _get("/api/stores/summary", world.headers.admin)
    assert [item["store_name"] for item in page["items"]] == ["S9 A", "S9 B", "S9 C"]      # degradovaná, s incidentem, zdravá
    assert (page["total"], page["limit"], page["offset"]) == (3, 50, 0)
    assert [item["is_exception"] for item in page["items"]] == [True, True, False]
    world.g1.health_status = "OFFLINE"                                  # A celá offline, B degradovaná
    world.g3.health_status = "DEGRADED"
    db.commit()
    service.recompute(db)
    assert [(item["store_name"], item["store_health"]) for item in _get("/api/stores/summary", world.headers.admin)["items"]] == [
        ("S9 A", "OFFLINE"), ("S9 B", "DEGRADED"), ("S9 C", "UNKNOWN")]
    names = lambda **params: [item["store_name"] for item in _get("/api/stores/summary", world.headers.admin, **params)["items"]]  # noqa: E731
    assert names(health="OFFLINE") == ["S9 A"] and names(has_failed=True) == ["S9 A"] and names(has_failed=False) == ["S9 B", "S9 C"]
    assert names(has_backoff=True) == ["S9 B"] and names(has_open_incidents=False) == ["S9 C"]
    assert names(exceptions_only=True) == ["S9 A", "S9 B"] and names(exceptions_only=True, health="UNKNOWN") == []
    second = _get("/api/stores/summary", world.headers.admin, limit=1, offset=1)
    assert [item["store_name"] for item in second["items"]] == ["S9 B"] and second["total"] == 3
    assert client.get("/api/stores/summary", headers=world.headers.admin, params={"health": "BROKEN"}).status_code == 422
    assert client.get("/api/stores/summary", headers=world.headers.admin, params={"limit": 500}).status_code == 422


def test_store_detail_contract(db, world):
    service.recompute(db)
    detail = _get(f"/api/stores/{world.a.id}/summary", world.headers.admin)
    assert detail["store_id"] == str(world.a.id) and detail["store_health"] == "DEGRADED" and detail["is_exception"] is True
    assert [(g["name"], g["health_status"], g["lifecycle_status"]) for g in detail["gateways"]] == [
        ("g1", "ONLINE", "ACTIVE"), ("g2", "OFFLINE", "ACTIVE")]
    assert {"last_seen_at", "health_changed_at", "open_incident_id"} <= set(detail["gateways"][0])
    assert sorted(event["event_type"] for event in detail["incidents"]) == ["GATEWAY_OFFLINE", "UPDATE_FAILED"]
    assert detail["links"]["device_failed"] == {"endpoint": "/api/esl", "params": {"store_id": str(world.a.id), "display_sync_state": "FAILED"}}
    assert detail["oldest_pending_at"] is not None and detail["interval_seconds"] == settings.STORE_SUMMARY_INTERVAL_SECONDS
    # Odpověď nenese nic z konfigurace connection ani přihlašovací údaje.
    assert not {"config", "credential_ref", "provider_connection_id"} & set(detail["gateways"][0])
    assert client.get("/api/stores/not-a-uuid/summary", headers=world.headers.admin).status_code == 422
    assert client.get("/api/stores/summary").status_code in (401, 403)
    assert client.get(f"/api/stores/{world.a.id}/summary").status_code in (401, 403)
    assert client.get("/api/dashboard/overview").status_code in (401, 403)


# ======================================================================================== RBAC A TENANT IZOLACE

def test_store_scoped_roles_see_only_their_stores(db, world):
    service.recompute(db)
    names = lambda headers: [item["store_name"] for item in _get("/api/stores/summary", headers)["items"]]  # noqa: E731
    assert names(world.headers.manager) == ["S9 A"] and names(world.headers.readonly) == ["S9 B"]
    assert names(world.headers.nobody) == [] and _get("/api/stores/summary", world.headers.nobody)["total"] == 0
    manager = _get("/api/dashboard/overview", world.headers.manager)
    assert manager["stores"] == {"total": 1, "healthy": 0, "degraded": 1, "offline": 0, "unknown": 0, "exceptions": 1, "shadow": 0, "paused": 0}
    assert manager["counters"] == EXPECTED["a"]                          # bez prodejny B i bez zařízení bez prodejny
    assert _get("/api/dashboard/overview", world.headers.nobody)["counters"] == {name: 0 for name in COUNTERS}
    assert _get(f"/api/stores/{world.a.id}/summary", world.headers.manager)["device_total"] == 12
    assert client.get(f"/api/stores/{world.b.id}/summary", headers=world.headers.manager).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
    assert client.get(f"/api/stores/{world.a.id}/summary", headers=world.headers.nobody).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
    # Filtr nejde použít k nahlédnutí mimo scope: prodejna B je pro managera A prostě prázdný výsledek.
    hidden = _get("/api/stores/summary", world.headers.manager, has_backoff=True)
    assert (hidden["items"], hidden["total"]) == ([], 0)
    # 8A-2B-10: incident gateway SVÉ prodejny manager vidí (dřív ne) — detail i seznam ukazují totéž, co počítá souhrn.
    incidents = _get(f"/api/stores/{world.a.id}/summary", world.headers.manager)["incidents"]
    assert sorted(event["event_type"] for event in incidents) == ["GATEWAY_OFFLINE", "UPDATE_FAILED"]


def test_other_tenant_gets_zero_rows_and_the_same_404_as_a_missing_store(db, world):
    service.recompute(db)
    own = _get("/api/stores/summary", world.headers.other)
    assert [item["store_name"] for item in own["items"]] == ["S9 cizí"] and own["total"] == 1
    foreign = _get("/api/dashboard/overview", world.headers.other)
    assert foreign["stores"]["total"] == 1 and foreign["counters"]["device_total"] == 1 and foreign["counters"]["device_failed"] == 1
    cross = client.get(f"/api/stores/{world.a.id}/summary", headers=world.headers.other)
    missing = client.get(f"/api/stores/{uuid.uuid4()}/summary", headers=world.headers.other)
    assert (cross.status_code, cross.json()) == (missing.status_code, missing.json()) == (404, {"detail": "Prodejna nenalezena"})
    # Seznamy, na které čítače vedou, cizí prodejnu nevrátí (0 řádků).
    assert _get("/api/esl", world.headers.other, store_id=str(world.a.id))["total"] == 0
    assert str(world.other_store.id) not in {item["store_id"] for item in _get("/api/stores/summary", world.headers.admin)["items"]}


# ======================================================================================== POČET SQL

@pytest.fixture()
def scaled(db):
    """Tenant s N prodejnami (2 gateway, 4 zařízení a 4 čekající operace na prodejnu) + administrátor; po testu smazán."""
    created = []

    def build(stores: int):
        topology = seed_topology(db, stores=stores, gateways_per_store=2, prefix="test-s9-")
        seed_operations(db, topology, per_gateway=2, status="RETRY_WAIT", due=_now() + timedelta(hours=1))
        created.append(topology.tenant_id)
        admin = _user(db, db.get(Tenant, topology.tenant_id), RoleName.TENANT_ADMIN)
        return SimpleNamespace(topology=topology, headers=_auth(admin))

    yield build
    with SessionLocal() as session:
        params = {"t": created}
        session.execute(text("UPDATE hardware_operations SET status = 'CANCELLED', finished_at = now(), next_attempt_at = NULL "
                             "WHERE tenant_id = ANY(:t)"), params)
        session.execute(text("DELETE FROM user_stores WHERE user_id IN (SELECT id FROM users WHERE tenant_id = ANY(:t))"), params)
        # 8A-2B-12A: „zobrazit jako“ zapisuje bezpečnostní událost (audit odkazuje na uživatele).
        session.execute(text("DELETE FROM audit_logs WHERE tenant_id = ANY(:t)"), params)
        session.execute(text("DELETE FROM users WHERE tenant_id = ANY(:t)"), params)
        session.execute(text("DELETE FROM role_permissions WHERE role_id IN (SELECT id FROM roles WHERE tenant_id = ANY(:t))"), params)
        session.execute(text("DELETE FROM roles WHERE tenant_id = ANY(:t)"), params)
        session.commit()
        purge(session, created)


def test_recompute_sql_count_does_not_depend_on_the_number_of_stores(db, scaled):
    counts = {}
    for stores in (3, 50):
        site = scaled(stores)
        with SqlCount(engine) as sql:
            result = service.recompute(db)
        counts[stores] = sql.count
        rows = db.execute(select(StoreOperationalSummary).where(StoreOperationalSummary.tenant_id == site.topology.tenant_id)).scalars().all()
        db.rollback()
        assert len(rows) == stores and {(row.device_total, row.device_backoff, row.gateways_total) for row in rows} == {(4, 4, 2)}
        assert result["rows"] >= stores
    # 8A-SCALE-1G: přepočet po částech STORE_SUMMARY_CHUNK prodejen (krátké transakce) — výběr prodejen, na část zámek +
    # upsert, nakonec „bez prodejny“ + úklid. Počet příkazů závisí jen na počtu ČÁSTÍ (prodejny celé testovací DB), ne
    # na počtu zařízení; žádný dotaz na prodejnu.
    from math import ceil
    from app.core.config import settings
    # 8A-SCALE-2F (ADR 8A-SCALE-2F/1): čítače zařízení části se čtou PŘED zámkem krátkými příkazy — 1 (zařízení bez
    # produktu) + ⌈zařízení části / STORE_SUMMARY_READ_DEVICES⌉; transakce zápisu (zámek + upsert) zařízení nečte.
    # Pořád žádný dotaz na prodejnu ani zařízení: počet roste jen s počtem částí a po STORE_SUMMARY_READ_DEVICES zařízeních.
    from app.services.store_summary_service import summary_parts
    known = db.execute(select(Store.id, StoreOperationalSummary.device_total).outerjoin(
        StoreOperationalSummary, StoreOperationalSummary.store_id == Store.id).order_by(Store.id)).all()
    db.rollback()
    devices = {store_id: int(total or 0) for store_id, total in known}
    parts = summary_parts([(store_id, devices[store_id]) for store_id, _ in known], max_stores=settings.STORE_SUMMARY_CHUNK,
                          max_devices=settings.STORE_SUMMARY_CHUNK_DEVICES)
    reads = sum(1 + max(1, ceil(sum(devices[store_id] for store_id in part) / settings.STORE_SUMMARY_READ_DEVICES))
                for part in parts)
    # 8A-SCALE-2F: +1 počet zařízení prodejen bez souhrnu (tady nové prodejny) — samostatný dotaz, ne podplán výběru.
    expected = 1 + 1 + reads + 2 * (len(parts) + 1) + 1
    added_parts = ceil(47 / settings.STORE_SUMMARY_CHUNK) + 1
    assert counts[50] <= expected and counts[50] - counts[3] <= (2 + 2) * added_parts, (counts, expected)


@pytest.mark.parametrize("path,params", [
    ("/api/dashboard/overview", {}), ("/api/stores/summary", {}), ("/api/stores/summary", {"exceptions_only": True, "limit": 10}),
])
def test_dashboard_request_path_reads_summaries_only(db, scaled, path, params):
    """Request path dashboardu a seznamu prodejen: žádný dotaz nad esl_devices / hardware_operations a stejný počet SQL
    při 3 i 50 prodejnách (12 a 200 zařízeních)."""
    counts = {}
    for stores in (3, 50):
        site = scaled(stores)
        service.recompute(db)
        _get(path, site.headers, **params)                              # zahřátí (první request spojení)
        with SqlCount(engine) as sql:
            body = _get(path, site.headers, **params)
        counts[stores] = sql.count
        touched = [statement for statement in sql.statements if any(table in statement for table in FORBIDDEN_IN_REQUEST_PATH)]
        assert touched == [], touched
        assert any("store_operational_summary" in statement for statement in sql.statements)
        total = body["stores"]["total"] if "stores" in body else body["total"]
        assert total == stores
    assert counts[3] == counts[50], counts


def test_store_detail_request_path_reads_no_devices_or_operations(db, world):
    service.recompute(db)
    _get(f"/api/stores/{world.a.id}/summary", world.headers.admin)
    with SqlCount(engine) as sql:
        _get(f"/api/stores/{world.a.id}/summary", world.headers.admin)
    assert not [s for s in sql.statements if any(table in s for table in FORBIDDEN_IN_REQUEST_PATH)]


# ======================================================================================== BACKOFF VISIBILITY

def test_esl_list_shows_why_and_until_when_a_device_waits(db, world):
    listing = _get("/api/esl", world.headers.admin, store_id=str(world.b.id), with_waiting=True, limit=200)
    waiting = {item["id"]: item["waiting_operation"] for item in listing["items"] if item["waiting_operation"]}
    assert set(waiting) == {str(world.B[2].id), str(world.B[3].id), str(world.B[4].id)}
    backoff = waiting[str(world.B[2].id)]
    assert (backoff["status"], backoff["normalized_failure"], backoff["kind"]) == ("RETRY_WAIT", "RATE_LIMITED", "IDENTIFY")
    assert datetime.fromisoformat(backoff["next_attempt_at"]) == world.backoff.next_attempt_at
    assert (backoff["attempt_count"], backoff["max_attempts"]) == (1, 3)
    parked = waiting[str(world.B[3].id)]
    assert (parked["status"], parked["normalized_failure"], parked["next_attempt_at"]) == ("WAITING_CONNECTIVITY", "GATEWAY_UNREACHABLE", None)
    assert waiting[str(world.B[4].id)]["next_attempt_at"] is not None
    # Bez with_waiting se nic nedotahuje (a nestojí to dotaz navíc).
    plain = _get("/api/esl", world.headers.admin, store_id=str(world.b.id))
    assert all(item["waiting_operation"] is None for item in plain["items"])
    only = _get("/api/esl", world.headers.admin, backoff=True, with_waiting=True)
    assert [item["id"] for item in only["items"]] == [str(world.B[2].id)] and only["total"] == 1
    assert _get("/api/esl", world.headers.admin, unreachable=True, store_id=str(world.a.id))["total"] == 2
    assert _get("/api/esl", world.headers.admin, display_sync_state="UNKNOWN", store_id=str(world.a.id))["total"] == 2
    assert client.get("/api/esl", headers=world.headers.admin, params={"display_sync_state": "NOPE"}).status_code == 422
    assert _get("/api/esl", world.headers.manager, backoff=True)["total"] == 0          # prodejna B je mimo scope managera A


def test_operations_list_filters_for_backoff_and_normalized_failure(db, world):
    store = str(world.b.id)
    waiting = _get("/api/hardware-operations", world.headers.admin, store_id=store, in_backoff=True)
    assert {item["id"] for item in waiting["items"]} == {str(world.backoff.id), str(world.parked.id), str(world.waiting.id)}
    assert waiting["total"] == 3 and {item["status"] for item in waiting["items"]} == {"RETRY_WAIT", "WAITING_CONNECTIVITY"}
    assert all("next_attempt_at" in item and item["normalized_failure"] for item in waiting["items"])
    assert _get("/api/hardware-operations", world.headers.admin, store_id=store, in_backoff=False)["total"] == 2
    unreachable = _get("/api/hardware-operations", world.headers.admin, store_id=store, normalized_failure="GATEWAY_UNREACHABLE")
    assert {item["id"] for item in unreachable["items"]} == {str(world.parked.id), str(world.waiting.id)} and unreachable["total"] == 2
    limited = _get("/api/hardware-operations", world.headers.admin, store_id=store, normalized_failure="RATE_LIMITED", in_backoff=True)
    assert [item["id"] for item in limited["items"]] == [str(world.backoff.id)]
    rejected = _get("/api/hardware-operations", world.headers.admin, store_id=store, normalized_failure="DEVICE_REJECTED")
    assert rejected["total"] == 1 and rejected["items"][0]["status"] == "FAILED"
    assert _get("/api/hardware-operations", world.headers.admin, store_id=store, normalized_failure="CREDENTIAL_INVALID") == {
        "items": [], "total": 0, "limit": 50, "offset": 0}
    assert client.get("/api/hardware-operations", headers=world.headers.admin, params={"normalized_failure": "X"}).status_code == 422
    assert client.get("/api/hardware-operations", headers=world.headers.manager, params={"store_id": store, "in_backoff": True}).status_code == 200  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
    assert _get("/api/hardware-operations", world.headers.manager, in_backoff=True)["total"] == 0


# ======================================================================================== SCHEDULE

def test_recompute_is_its_own_periodic_task_with_a_configurable_interval(monkeypatch):
    assert settings.STORE_SUMMARY_INTERVAL_SECONDS == 60.0 and service.STALE_MULTIPLIER == 3
    entry = worker.build_beat_schedule("development", False)["recompute-store-summaries"]
    assert (entry["task"], entry["schedule"], entry["options"]) == ("app.worker.recompute_store_summaries", 60.0, {"expires": 120.0})
    assert worker.build_beat_schedule("e2e", True)["recompute-store-summaries"]["schedule"] == 5.0
    monkeypatch.setattr(settings, "STORE_SUMMARY_INTERVAL_SECONDS", 15.0)
    assert worker.build_beat_schedule("production", False)["recompute-store-summaries"]["schedule"] == 15.0
    # Vlastní task ve výchozí frontě — ne ve frontě pollu ani update položek, a nic společného s tickem dispatcheru.
    assert "app.worker.recompute_store_summaries" not in worker.celery_app.conf.task_routes
    assert worker.recompute_store_summaries_task.name != worker.dispatch_hardware_operations_task.name
    assert worker.recompute_store_summaries_task.ignore_result is True


def test_periodic_task_runs_the_recompute(db, world):
    result = worker.recompute_store_summaries_task()
    assert result["rows"] >= 4 and _row(db, world.tenant, world.a).device_total == 12
