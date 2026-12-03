"""
8A-2B-11 — režim prodejny LIVE / SHADOW / PAUSED.
POLITIKA · ŽÁDNÁ OPERACE ANI SUBMIT MIMO LIVE · 409 PRO OPERÁTORA · PŘEPNUTÍ LIVE -> SHADOW (zrušení před hranicí,
doověření za ní) · ADMISSION JE AUTORITATIVNÍ · NÁVRAT DO LIVE (jen poslední cena, catch-up s rozpočty) · AUDIT A
OPRÁVNĚNÍ · SOUHRN · POLL
Spouštění: `docker compose exec backend python -m pytest tests/test_8a2b11_store_mode.py -v`
"""
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text

from app import worker
from app.core.config import settings
from app.hardware import compat, store_mode
from app.main import app
from app.models.audit import AuditAction, AuditLog
from app.models.auth import RoleName
from app.models.esl import ESLDevice, ESLRender, ESLUpdateJob, ESLUpdateJobItem, JobStatus
from app.models.hardware_dispatch import HardwareCircuit
from app.models.hardware_operation import HardwareOperation
from app.models.store import Store
from app.models.store_summary import StoreOperationalSummary
from app.services import hardware_operation_service as hw_ops
from app.services import store_mode_lookup, store_mode_service, store_summary_service
from app.services.esl_update_service import (
    create_update_job, dispatch_hardware_operations, prepare_display_update, recompute_job_status,
    reconcile_campaign_render_state,
)
from dispatch_isolation import clean_dispatch_world
from test_8a2b5_display_state import _sim, _update, world  # noqa: F401 — sdílená fixtura a pomocníci
from test_process_job_item_effective_pricing import _device as _business_device
from test_recovery_2 import _auth, _user

client = TestClient(app, raise_server_exceptions=False)
OPEN = ("QUEUED", "DISPATCHING", "SUBMITTED", "ACCEPTED", "WAITING_CONNECTIVITY", "RETRY_WAIT", "VERIFY_REQUIRED")


def _now() -> datetime:
    return datetime.now(timezone.utc)


@pytest.fixture(autouse=True)
def _fresh_mode_hint():
    """Nápověda režimů je paměť procesu — každý test začíná (a končí) bez ní a bez otevřených operací jiných testů.
    Tick dispatcheru je globální: cizí splatné operace jinak odejdou na hardware (`io.count("submit")`) a throttled
    circuit cizího providera zablokuje i skupinu testu — proto čistý svět dispatcheru (dispatch_isolation.py), před
    testem i po něm (prodejny SHADOW / PAUSED z tohoto souboru nezůstanou dalším testům)."""
    clean_dispatch_world()
    yield
    clean_dispatch_world()


class Io:
    """Počítá fyzické kroky (submit / query) nad zařízeními — důkaz, že mimo LIVE nic neodešlo."""

    def __init__(self):
        self.calls = []

    def _observe(self, operation, prepared):
        self.calls.append((operation, prepared.target.device_id if prepared is not None else None))

    def __enter__(self):
        compat.io_observers.append(self._observe)
        return self

    def __exit__(self, *_exc):
        compat.io_observers.remove(self._observe)

    def count(self, operation: str, device_id=None) -> int:
        return sum(1 for name, device in self.calls if name == operation and (device_id is None or device == device_id))


def _mode(db, world, mode: str, **kwargs) -> dict:
    db.rollback()
    return store_mode_service.change_mode(db, tenant_id=world.tenant.id, store_id=world.store.id, mode=mode, user_id=None,
                                          role_name="TENANT_ADMIN", **kwargs)


def _price(db, world, value: str) -> None:
    world.product.base_price = Decimal(value)
    db.commit()


def _operations(db, device_id) -> list[HardwareOperation]:
    return (db.query(HardwareOperation).filter(HardwareOperation.device_id == device_id)
            .order_by(HardwareOperation.created_at, HardwareOperation.id).populate_existing().all())


def _queued(db, world, device) -> HardwareOperation:
    """Operace PŘED hranicí odeslání: jen příprava (QUEUED), nic se neodeslalo."""
    job = create_update_job(db, tenant_id=world.tenant.id, device_ids=[device.id], requested_by=None, reason="TEST")
    item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).one()
    operation_id = prepare_display_update(db, job, item)
    return db.get(HardwareOperation, operation_id)


# ============================================================================================ POLITIKA

def test_policy_only_verification_past_the_send_boundary_may_run_outside_live():
    statuses = ("QUEUED", "DISPATCHING", "RETRY_WAIT", "WAITING_CONNECTIVITY", "ACCEPTED", "VERIFY_REQUIRED")
    for mode in (None, "LIVE"):
        assert all(store_mode.allows_step(mode, status=status, kind="SET_DISPLAY") for status in statuses)
    for mode in ("SHADOW", "PAUSED"):
        allowed = {status for status in statuses if store_mode.allows_step(mode, status=status, kind="SET_DISPLAY")}
        assert allowed == {"ACCEPTED", "VERIFY_REQUIRED"}                       # jen dotaz za hranicí odeslání
        assert not store_mode.allows_step(mode, status="QUEUED", kind="VERIFY")  # ruční VERIFY je nový příkaz
        assert not store_mode.allows_step(mode, status="QUEUED", kind="IDENTIFY")
    assert set(store_mode.PRE_BOUNDARY_STATUSES) == {"QUEUED", "DISPATCHING", "RETRY_WAIT", "WAITING_CONNECTIVITY"}
    assert store_mode.compares_with_pos("LIVE") and store_mode.compares_with_pos("SHADOW") and not store_mode.compares_with_pos("PAUSED")
    assert (store_mode.block_code("SHADOW"), store_mode.block_code("PAUSED")) == ("STORE_MODE_SHADOW", "STORE_MODE_PAUSED")


def test_new_store_defaults_to_live_and_setting_controls_new_stores(db, tenant, monkeypatch):
    admin = _auth(_user(db, tenant, RoleName.TENANT_ADMIN))
    assert client.post("/api/stores", headers=admin, json={"name": "M11 výchozí"}).json()["dispatch_mode"] == "LIVE"
    monkeypatch.setattr(settings, "STORE_DEFAULT_DISPATCH_MODE", "SHADOW")
    created = client.post("/api/stores", headers=admin, json={"name": "M11 stínová"}).json()
    assert created["dispatch_mode"] == "SHADOW"
    summary = db.query(StoreOperationalSummary).filter(StoreOperationalSummary.store_id == created["id"]).one()
    assert summary.dispatch_mode == "SHADOW"


# ============================================================================ ŽÁDNÁ OPERACE ANI SUBMIT MIMO LIVE

@pytest.mark.parametrize("mode", ["SHADOW", "PAUSED"])
def test_no_operation_and_no_submit_outside_live(db, world, mode):
    assert _update(db, world).status == JobStatus.SUCCESS and world.device.display_sync_state == "IN_SYNC"
    before = {operation.id for operation in _operations(db, world.device.id)}
    version, fingerprint = world.device.desired_version, world.device.desired_fingerprint
    assert _mode(db, world, mode)["changed"] is True
    _price(db, world, "23.50")
    with Io() as io:
        item = _update(db, world)
    device = world.device
    # Vše až po desired stav proběhlo: cena, otisk, verze, artefakt + render pro náhled...
    assert (device.desired_price, device.desired_version) == (23.5, version + 1) and device.desired_fingerprint != fingerprint
    assert device.display_sync_state == "PENDING" and device.confirmed_fingerprint == fingerprint      # displej se nezměnil
    render = db.query(ESLRender).filter(ESLRender.esl_device_id == device.id).order_by(ESLRender.created_at.desc()).first()
    assert render.canonical_artifact_id is not None and item.render_id == render.id
    # ...ale žádná hardware operace nevznikla a na hardware nešlo nic.
    assert {operation.id for operation in _operations(db, device.id)} == before
    assert io.calls == []
    assert item.status == JobStatus.CANCELLED and item.last_error.startswith(store_mode.block_code(mode))
    assert item.hardware_operation_id is None
    job = db.get(ESLUpdateJob, item.job_id)
    recompute_job_status(db, job)
    assert job.status == JobStatus.CANCELLED                                    # není to selhání
    # Opakovaný job na stejný obsah nic nepřidá (ani verzi, ani render).
    renders = db.query(ESLRender).filter(ESLRender.esl_device_id == device.id).count()
    _update(db, world)
    assert world.device.desired_version == version + 1
    assert db.query(ESLRender).filter(ESLRender.esl_device_id == device.id).count() == renders
    # Kampaňová reconciliace pro zařízení nezakládá nový job každou minutu (rozhodnutí je přípravou zpracované).
    jobs = db.query(ESLUpdateJob).filter(ESLUpdateJob.tenant_id == world.tenant.id).count()
    reconcile_campaign_render_state(db, tenant_id=world.tenant.id)
    assert db.query(ESLUpdateJob).filter(ESLUpdateJob.tenant_id == world.tenant.id).count() == jobs


@pytest.mark.parametrize("mode", ["SHADOW", "PAUSED"])
def test_operator_commands_get_409_with_reason(db, world, mode):
    _update(db, world)
    headers = _auth(_user(db, world.tenant, RoleName.TENANT_ADMIN))
    _mode(db, world, mode)
    before = len(_operations(db, world.device.id))
    with Io() as io:
        for path in ("identify", "refresh-status", "update"):
            response = client.post(f"/api/esl/{world.device.id}/{path}", headers=headers)
            assert response.status_code == 409, (path, response.text)
            body = response.json()
            assert (body["code"], body["store_mode"]) == (store_mode.block_code(mode), mode) and mode in body["detail"]
        registered = client.post("/api/esl", headers=headers, json={
            "hardware_id": f"M11-{mode}-{world.device.hardware_id}", "adapter_type": "simulator", "store_id": str(world.store.id)})
        assert registered.status_code == 409 and registered.json()["code"] == store_mode.block_code(mode)
    assert io.calls == [] and len(_operations(db, world.device.id)) == before
    assert db.query(ESLDevice).filter(ESLDevice.hardware_id.like(f"M11-{mode}-%")).count() == 0     # zařízení nevzniklo
    # Náhled připraveného obsahu funguje i bez operace.
    _price(db, world, "31.00")
    _update(db, world)
    preview = client.get(f"/api/esl/{world.device.id}/preview", headers=headers)
    assert preview.status_code == 200 and preview.headers["content-type"] == "image/png"
    # Zpět v LIVE příkazy zase procházejí.
    _mode(db, world, "LIVE")
    assert client.post(f"/api/esl/{world.device.id}/identify", headers=headers).status_code == 200


# ================================================================================== PŘEPNUTÍ LIVE -> SHADOW

def test_switch_cancels_before_the_send_boundary_and_only_verifies_after_it(db, world):
    _update(db, world)
    second = _business_device(db, world.tenant, product=world.product, store=world.store)
    _sim().set_confirm_delay(world.hw, 0.4, connection_id=world.cid)     # přijato, potvrzení přijde později -> ACCEPTED
    _price(db, world, "24.00")
    assert _update(db, world).status == JobStatus.SUCCESS
    accepted = _operations(db, world.device.id)[-1]
    queued = _queued(db, world, second)                                    # před hranicí odeslání
    assert (accepted.status, queued.status) == ("ACCEPTED", "QUEUED")
    queued_item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.hardware_operation_id == queued.id).one()

    with Io() as io:
        result = _mode(db, world, "SHADOW")
        assert (result["operations_cancelled"], result["operations_verifying"]) == (1, 1)
        db.expire_all()
        queued = db.get(HardwareOperation, queued.id)
        assert (queued.status, queued.failure_code, queued.lease_token) == ("CANCELLED", "STORE_MODE_SHADOW", None)
        db.refresh(queued_item)
        assert queued_item.status == JobStatus.CANCELLED and queued_item.last_error.startswith("STORE_MODE_SHADOW")
        assert db.get(ESLUpdateJob, queued_item.job_id).status == JobStatus.CANCELLED
        assert db.get(HardwareOperation, accepted.id).status == "ACCEPTED"          # za hranicí: nezrušeno
        # Operace za hranicí dokončí JEN ověření (dotaz) — žádný nový submit.
        time.sleep(0.5)
        run = hw_ops.run_operation(db, accepted.id, wake=True)
        assert (run.status, run.submits, run.queries) == ("CONFIRMED", 0, 1)
        assert io.count("submit") == 0 and io.count("query") == 1
    db.refresh(world.device)
    assert world.device.display_sync_state == "IN_SYNC" and world.device.actual_price == 24.0


# ============================================================================== ADMISSION JE AUTORITATIVNÍ

def _shadow_behind_the_hint(db, world) -> None:
    """Prodejna přepnutá mimo LIVE, o čemž nápověda tohoto procesu ještě neví (jako jiný proces těsně po přepnutí)."""
    db.rollback()
    store_mode_lookup.load_non_live(db)                                    # čerstvá nápověda: prodejna je LIVE
    db.execute(text("UPDATE stores SET dispatch_mode = 'SHADOW' WHERE id = :id"), {"id": world.store.id})
    db.commit()


def test_stale_hint_never_sends_admission_reads_the_mode_itself(db, world):
    _update(db, world)
    before = {operation.id for operation in _operations(db, world.device.id)}
    _shadow_behind_the_hint(db, world)
    _price(db, world, "26.00")
    with Io() as io:
        item = _update(db, world)                                          # příprava si myslí LIVE, admission ví SHADOW
    assert io.calls == [] and {operation.id for operation in _operations(db, world.device.id)} == before
    assert item.status == JobStatus.CANCELLED and item.last_error.startswith("STORE_MODE_SHADOW")
    assert world.device.desired_price == 26.0 and world.device.display_sync_state == "PENDING"


def test_admission_cancels_a_pending_send_in_direct_and_dispatched_path(db, world):
    _update(db, world)
    second = _business_device(db, world.tenant, product=world.product, store=world.store)
    direct, dispatched = _queued(db, world, world.device), _queued(db, world, second)
    # world.device má stejný obsah jako potvrzený -> vynutit otevřenou operaci změnou ceny
    assert dispatched.status == "QUEUED"
    _shadow_behind_the_hint(db, world)                                     # operace existují z doby před přepnutím
    due = _now() - timedelta(seconds=5)
    db.execute(text("UPDATE hardware_operations SET status = 'RETRY_WAIT', next_attempt_at = :due, attempt_count = 1 "
                    "WHERE id = :id"), {"id": dispatched.id, "due": due})
    db.commit()
    with Io() as io:
        if direct is not None and direct.status == "QUEUED":
            run = hw_ops.run_operation(db, direct.id)                      # přímé provedení
            assert run.status == "CANCELLED" and run.error_code == "STORE_MODE_SHADOW" and run.submits == 0
        tick = dispatch_hardware_operations(db)                            # tick dispatcheru
        assert dispatched.id in [operation_id for operation_id, _mode in tick.store_mode_blocked]
        assert dispatched.id not in [operation_id for operation_id, _token in tick.released]
    assert io.count("submit") == 0
    db.expire_all()
    cancelled = db.get(HardwareOperation, dispatched.id)
    assert (cancelled.status, cancelled.failure_code) == ("CANCELLED", "STORE_MODE_SHADOW")


# ====================================================================================== NÁVRAT DO LIVE

def test_return_to_live_sends_only_the_last_price_once(db, world):
    _update(db, world)                                                     # 20,00 potvrzeno
    _mode(db, world, "SHADOW")
    with Io() as io:
        for price in ("100.00", "110.00", "95.00", "105.00"):
            _price(db, world, price)
            assert _update(db, world).status == JobStatus.CANCELLED
        assert io.calls == [] and world.device.desired_price == 105.0
        before = len(_operations(db, world.device.id))
        preview = store_mode_service.preview(db, db.get(Store, world.store.id))
        assert (preview["devices_to_update"], preview["devices_total"]) == (1, 1)
        result = _mode(db, world, "LIVE")                                  # catch-up běží inline (pytest)
    assert (result["devices_to_update"], result["catchup_devices"], result["devices_affected"]) == (1, 1, 1)
    operations = _operations(db, world.device.id)[before:]
    assert len(operations) == 1 and io.count("submit", world.device.id) == 1          # JEDEN submit
    operation = operations[0]
    assert operation.status == "CONFIRMED" and operation.parameters["target_price"] == 105.0
    assert (operation.parameters["source"], operation.priority) == ("RECONNECT_CATCHUP", 30)   # dohánění, ne živá změna
    db.refresh(world.device)
    assert world.device.display_sync_state == "IN_SYNC" and world.device.actual_price == 105.0
    # Náběh rozpočtu prodejny = stejný mechanismus jako po zavření circuitu.
    circuit = db.query(HardwareCircuit).filter(HardwareCircuit.scope_type == "STORE", HardwareCircuit.store_id == world.store.id).one()
    assert circuit.state == "CLOSED" and circuit.ramp_until > circuit.closed_at
    # Další kroky dorovnání už nic nezakládají a po lhůtě příznak zmizí.
    store = db.get(Store, world.store.id)
    assert store.dispatch_catchup_pending is True
    assert store_mode_service.run_catchup(db)["devices"] == 0
    later = _now() + timedelta(seconds=store_mode_service.CATCHUP_GRACE_SECONDS + 5)
    assert store_mode_service.run_catchup(db, now=later)["devices"] == 0
    db.refresh(store)
    assert store.dispatch_catchup_pending is False and len(_operations(db, world.device.id)) == before + 1


def test_catchup_is_bounded_and_attempts_each_device_once(db, world, monkeypatch):
    devices = [world.device] + [_business_device(db, world.tenant, product=world.product, store=world.store) for _ in range(2)]
    _sim().set_always_fail(world.hw, True, connection_id=world.cid)        # první zařízení obsah trvale odmítá
    _mode(db, world, "SHADOW")
    job = create_update_job(db, tenant_id=world.tenant.id, device_ids=[d.id for d in devices], requested_by=None, reason="TEST")
    from app.services.esl_update_service import process_update_job
    process_update_job(db, job)
    assert all(not _operations(db, device.id) for device in devices)
    monkeypatch.setattr(settings, "HW_RECONNECT_DELTA_BATCH", 2)
    with Io() as io:
        first = _mode(db, world, "LIVE")
        assert (first["devices_to_update"], first["catchup_devices"]) == (3, 2)        # ohraničená dávka
        assert store_mode_service.run_catchup(db)["devices"] == 1                       # zbytek dalším krokem
        assert store_mode_service.run_catchup(db)["devices"] == 0                       # selhané zařízení se nezkouší znovu
    assert all(len(_operations(db, device.id)) == 1 for device in devices)
    assert io.count("submit", devices[1].id) == 1 and io.count("submit", devices[2].id) == 1


# ================================================================================== AUDIT A OPRÁVNĚNÍ

def test_mode_change_is_admin_only_audited_and_tenant_scoped(db, world, tenant):
    _update(db, world)
    admin_user = _user(db, tenant, RoleName.TENANT_ADMIN)
    admin, manager = _auth(admin_user), _auth(_user(db, tenant, RoleName.STORE_MANAGER, [world.store]))
    outsider = _auth(_user(db, tenant, RoleName.STORE_OPERATOR))
    from app.models.tenant import Tenant
    other = Tenant(name="M11 cizí", slug=f"m11-{world.device.hardware_id.lower()}")
    db.add(other)
    db.commit()
    stranger = _auth(_user(db, other, RoleName.TENANT_ADMIN))
    path = f"/api/stores/{world.store.id}/dispatch-mode"

    seen = client.get(path, headers=manager).json()
    assert (seen["dispatch_mode"], seen["can_change"], seen["devices_total"]) == ("LIVE", False, 1)
    assert client.get(path, headers=outsider).status_code == 404                       # mimo store scope  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
    assert client.get(path, headers=stranger).status_code == 404                       # cizí tenant
    assert client.put(path, headers=manager, json={"mode": "SHADOW"}).status_code == 403
    assert client.put(path, headers=stranger, json={"mode": "SHADOW"}).status_code == 404
    assert client.put(path, headers=admin, json={"mode": "MAINTENANCE"}).status_code == 422
    assert db.query(Store).filter(Store.id == world.store.id).populate_existing().one().dispatch_mode == "LIVE"

    _price(db, world, "27.00")
    changed = client.put(path, headers=admin, json={"mode": "SHADOW", "reason": "pilot"})
    assert changed.status_code == 200 and changed.json()["changed"] is True
    _update(db, world)
    back = client.put(path, headers=admin, json={"mode": "LIVE"}).json()
    assert (back["from"], back["to"], back["devices_to_update"]) == ("SHADOW", "LIVE", 1)
    again = client.put(path, headers=admin, json={"mode": "LIVE"}).json()
    assert again["changed"] is False                                                   # stejný režim: nic, žádný audit

    rows = (db.query(AuditLog).filter(AuditLog.tenant_id == tenant.id, AuditLog.action == AuditAction.STORE_UPDATED,
                                      AuditLog.entity_id == str(world.store.id)).order_by(AuditLog.timestamp).all())
    rows = [row for row in rows if (row.details or {}).get("change") == "DISPATCH_MODE"]
    assert [(row.old_value["dispatch_mode"], row.new_value["dispatch_mode"]) for row in rows] == [("LIVE", "SHADOW"), ("SHADOW", "LIVE")]
    first, second = rows
    assert first.user_id == admin_user.id and first.timestamp is not None and first.store_id == world.store.id   # kdo, kdy
    assert first.details["devices_affected"] == 1 and first.details["reason"] == "pilot"
    assert second.details["devices_affected"] == second.details["devices_to_update"] == 1          # počet zařízení


# ============================================================================================== SOUHRN

def test_summary_carries_the_mode_and_waiting_is_not_an_exception_outside_live(db, world):
    headers = _auth(_user(db, world.tenant, RoleName.TENANT_ADMIN))
    _update(db, world)
    store_summary_service.recompute(db)                                   # řádek souhrnu prodejny existuje
    _mode(db, world, "SHADOW")
    assert db.query(StoreOperationalSummary).filter(StoreOperationalSummary.store_id == world.store.id).one().dispatch_mode == "SHADOW"
    _price(db, world, "28.00")
    _update(db, world)
    db.execute(text("UPDATE store_operational_summary SET device_backoff = 3, waiting_connectivity_ops = 2 WHERE store_id = :s"),
               {"s": world.store.id})
    db.commit()

    def row(**params):
        page = client.get("/api/stores/summary", headers=headers, params={"limit": 200, **params}).json()
        return next((item for item in page["items"] if item["store_id"] == str(world.store.id)), None)

    listed = row()
    assert (listed["dispatch_mode"], listed["is_exception"]) == ("SHADOW", False)      # čekání ve stínu není výjimka
    assert row(exceptions_only="true") is None and row(mode="SHADOW") is not None and row(mode="LIVE") is None
    assert client.get("/api/stores/summary", headers=headers, params={"mode": "X"}).status_code == 422
    overview = client.get("/api/dashboard/overview", headers=headers).json()
    assert overview["stores"]["shadow"] == 1 and overview["stores"]["paused"] == 0
    assert client.get(f"/api/stores/{world.store.id}", headers=headers).json()["dispatch_mode"] == "SHADOW"
    # V LIVE je totéž čekání výjimkou jako dřív.
    db.execute(text("UPDATE store_operational_summary SET dispatch_mode = 'LIVE' WHERE store_id = :s"), {"s": world.store.id})
    db.commit()
    assert row(exceptions_only="true")["is_exception"] is True
    # Přepočet souhrnu režim drží podle prodejny.
    store_summary_service.recompute(db)
    assert row()["dispatch_mode"] == "SHADOW" and row(exceptions_only="true") is None


# ================================================================================================ POLL

class _Lock:
    def extend(self) -> bool:
        return True


def test_poll_does_not_read_devices_of_non_live_stores(db, world):
    _update(db, world)
    _mode(db, world, "PAUSED")
    _price(db, world, "29.00")
    _update(db, world)                                                     # desired se změnil, displej ne
    with Io() as io:
        result = worker._poll_all_devices({"tenants_checked": 0, "devices_checked": 0, "errors": 0}, _Lock())
    assert result["skipped_store_mode"] >= 1 and io.count("query", world.device.id) == 0
    db.refresh(world.device)
    assert world.device.display_sync_state == "PENDING"                    # žádný falešný DRIFT ani incident
    events = db.execute(text("SELECT count(*) FROM system_events WHERE tenant_id = :t AND event_type = 'PRICE_MISMATCH'"),
                        {"t": world.tenant.id}).scalar()
    assert events == 0
