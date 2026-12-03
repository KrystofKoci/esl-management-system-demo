"""
PERF-2A: poll_device_states po refaktoru session/transakcí + overlap lock + izolace front + indexy.

Kontrakt = dosavadní sémantika (existující lifecycle testy: offline/battery/recovery/update_failed
běží beze změny). Tady navíc:
- smíšená sada zařízení v JEDNOM pollu (in-sync s otevřenými incidenty, offline, low battery,
  hystereze) + opakovaný poll bez duplicit,
- izolace selhání jednoho zařízení (session zůstane použitelná, ostatní zařízení zpracována),
- čerstvá data pod zámkem (zastaralá ORM instance nepřepíše dokončený update),
- souběh dvou pollů nad stejným zařízením = jeden incident,
- overlap lock (acquire / skip / release po úspěchu i výjimce / stale TTL / ownership-safe unlock /
  ztráta locku uprostřed pollu / nedostupný Redis),
- observabilita přeskočeného běhu (nikdy jako úspěšný poll),
- routing front a expirace poll zprávy, backlog polling fronty v ops statusu,
- indexy: sémantika dotazů + plán (index skutečně použitelný), tenant isolation, pool nastavení.
"""
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import text
from sqlalchemy.orm import Session

from app.adapters.esl.registry import get_adapter
from app.core.task_lock import TaskLock
from app.models.audit import SystemEvent
from app.models.esl import (
    ESLDevice, ESLStatus, ESLTemplate, ESLTemplateVersion, ESLUpdateJob, ESLUpdateJobItem, JobStatus, SyncStatus,
)
from app.models.ops import PeriodicTaskRun
from app.models.product import Product
from app.models.tenant import Tenant
from app.services.esl_update_service import create_update_job, has_pending_update_job, process_update_job
from app.services.notification_service import emit_event, find_active_events
from app.services.ops_service import get_redis_client

PRICE_ELEMENTS = [{"type": "PRICE", "x": 5, "y": 40, "width": 100, "height": 30, "font": "default", "size": 18,
                   "alignment": "left", "data_binding": "PRICE", "visibility_condition": None, "static_text": None}]


@pytest.fixture()
def celery_eager():
    from app.worker import celery_app
    original = (celery_app.conf.task_always_eager, celery_app.conf.task_eager_propagates)
    celery_app.conf.task_always_eager = True
    celery_app.conf.task_eager_propagates = True
    try:
        yield
    finally:
        celery_app.conf.task_always_eager, celery_app.conf.task_eager_propagates = original


@pytest.fixture()
def poll_lock_free():
    """Žádný cizí poll lock z jiného testu/běhu."""
    client = get_redis_client()
    client.delete("esl:lock:task:poll_device_states")
    yield client
    client.delete("esl:lock:task:poll_device_states")


def _bare_device(db: Session, tenant, *, battery: int = 90, online: bool = True) -> ESLDevice:
    hw = f"PERF2A-{uuid.uuid4().hex[:10]}"
    device = ESLDevice(tenant_id=tenant.id, hardware_id=hw, adapter_type="simulator",
                       display_width=296, display_height=128, status=ESLStatus.UNKNOWN)
    db.add(device)
    db.commit()
    db.refresh(device)
    sim = get_adapter("simulator")
    sim.connect(hw, {})
    sim.set_online(hw, online)
    sim.set_battery(hw, battery)
    return device


def _synced_device(db: Session, tenant, price: float = 42.0) -> ESLDevice:
    product = Product(tenant_id=tenant.id, name=f"PERF2A {uuid.uuid4().hex[:6]}", base_price=price, currency="CZK")
    template = ESLTemplate(tenant_id=tenant.id, name=f"PERF2A T {uuid.uuid4().hex[:6]}", display_width=296, display_height=128)
    db.add_all([product, template])
    db.commit()
    db.add(ESLTemplateVersion(tenant_id=tenant.id, template_id=template.id, version=1, is_published=True,
                              elements=PRICE_ELEMENTS))
    db.commit()
    device = _bare_device(db, tenant)
    device.assigned_product_id = product.id
    device.assigned_template_id = template.id
    db.commit()
    job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=None, reason="MANUAL")
    process_update_job(db, job)
    db.refresh(device)
    assert device.sync_status == SyncStatus.IN_SYNC
    return device


def _events(db: Session, device_id, event_type: str) -> list[SystemEvent]:
    db.expire_all()
    return (db.query(SystemEvent)
            .filter(SystemEvent.entity_type == "ESLDevice", SystemEvent.entity_id == str(device_id),
                    SystemEvent.event_type == event_type)
            .all())


def _open(db, device_id, event_type) -> int:
    return sum(1 for e in _events(db, device_id, event_type) if not e.is_resolved)


# ============================================================================ sémantika

def test_mixed_devices_single_poll_semantics_and_idempotence(db, tenant, poll_lock_free, celery_eager):
    from app.worker import poll_device_states

    synced = _synced_device(db, tenant)
    # otevřené incidenty, které readback IN_SYNC musí vyřešit (RECOVERY-2 sémantika)
    for etype in ("PRICE_MISMATCH", "UPDATE_FAILED"):
        emit_event(db, tenant_id=tenant.id, event_type=etype, message="x", severity="WARNING",
                   entity_type="ESLDevice", entity_id=str(synced.id), dedupe=True)
    offline = _bare_device(db, tenant, online=False)
    low = _bare_device(db, tenant, battery=9)
    hyst = _bare_device(db, tenant, battery=17)
    emit_event(db, tenant_id=tenant.id, event_type="LOW_BATTERY", message="x", severity="WARNING",
               entity_type="ESLDevice", entity_id=str(hyst.id), dedupe=True)

    for _ in range(2):  # druhý poll nesmí nic zduplikovat
        result = poll_device_states()
        assert result.get("skipped") is None
        assert result["errors"] == 0

    assert _open(db, synced.id, "PRICE_MISMATCH") == 0 and _open(db, synced.id, "UPDATE_FAILED") == 0
    assert _open(db, offline.id, "ESL_OFFLINE") == 1 and len(_events(db, offline.id, "ESL_OFFLINE")) == 1
    assert _open(db, low.id, "LOW_BATTERY") == 1 and len(_events(db, low.id, "LOW_BATTERY")) == 1
    assert _open(db, hyst.id, "LOW_BATTERY") == 1  # hysterezní pásmo: incident trvá
    for d in (synced, offline, low, hyst):
        db.refresh(d)
    assert synced.status == ESLStatus.ONLINE and synced.sync_status == SyncStatus.IN_SYNC
    assert offline.status == ESLStatus.OFFLINE and offline.sync_status == SyncStatus.UNKNOWN
    assert low.status == ESLStatus.LOW_BATTERY
    assert hyst.status == ESLStatus.LOW_BATTERY

    # zotavení: offline zpět online, baterie nad RECOVERY -> auto-resolve + FYI eventy
    sim = get_adapter("simulator")
    sim.set_online(offline.hardware_id, True)
    sim.set_battery(hyst.hardware_id, 25)
    poll_device_states()
    assert _open(db, offline.id, "ESL_OFFLINE") == 0 and len(_events(db, offline.id, "DEVICE_ONLINE_RECOVERED")) == 1
    assert _open(db, hyst.id, "LOW_BATTERY") == 0 and len(_events(db, hyst.id, "BATTERY_RECOVERED")) == 1


def test_poll_skips_inactive_tenant_devices(db, tenant, poll_lock_free):
    from app.worker import poll_device_states

    inactive = Tenant(name="Inactive", slug=f"inactive-{uuid.uuid4().hex[:8]}", is_active=False)
    db.add(inactive)
    db.commit()
    device = _bare_device(db, inactive, online=False)
    poll_device_states()
    db.refresh(device)
    assert device.status == ESLStatus.UNKNOWN  # nikdy nepollováno
    assert _events(db, device.id, "ESL_OFFLINE") == []


def test_failing_device_is_isolated_and_session_stays_usable(db, tenant, poll_lock_free, monkeypatch):
    from app.adapters.esl.simulator import SimulatorAdapter
    from app.worker import poll_device_states

    bad = _bare_device(db, tenant)
    good = _bare_device(db, tenant, online=False)
    original = SimulatorAdapter.query  # 8A-2B-2: poll čte stav přes Adapter Contract v2

    def flaky(self, context, targets, *, fresh=True):
        if any(target.hardware_id == bad.hardware_id for target in targets):
            raise RuntimeError("adapter exploded")
        return original(self, context, targets, fresh=fresh)

    monkeypatch.setattr(SimulatorAdapter, "query", flaky)
    result = poll_device_states()
    assert result["errors"] >= 1
    assert _open(db, good.id, "ESL_OFFLINE") == 1  # následující zařízení zpracováno normálně
    db.refresh(bad)
    assert bad.status == ESLStatus.UNKNOWN  # selhané zařízení: rollback, žádný částečný zápis


def test_stale_orm_instance_does_not_overwrite_completed_update(db, tenant, poll_lock_free):
    """Zařízení předané jako ZASTARALÁ instance: poll pracuje s čerstvým řádkem pod zámkem."""
    from app.worker import poll_one_device

    device = _synced_device(db, tenant, price=10.0)
    stale = db.get(ESLDevice, device.id)
    other = Session(bind=db.get_bind())
    try:
        fresh = other.get(ESLDevice, device.id)
        fresh.desired_price = 12.0  # dokončený update: nová cena potvrzená zařízením
        other.commit()
    finally:
        other.close()
    sim = get_adapter("simulator")
    dev = sim._get_or_create(device.hardware_id)
    dev.pending_price = dev.confirmed_price = 12.0
    sim._persist(dev)

    result = {"errors": 0, "recovery_suppressed": 0}
    poll_one_device(db, tenant.id, stale, result)
    db.expire_all()
    device = db.get(ESLDevice, device.id)
    assert result["errors"] == 0
    assert device.desired_price == 12.0 and device.actual_price == 12.0
    assert device.sync_status == SyncStatus.IN_SYNC
    assert _open(db, device.id, "PRICE_MISMATCH") == 0


def test_concurrent_poll_of_same_offline_device_creates_single_incident(db, tenant):
    from app.db.session import SessionLocal
    from app.worker import poll_one_device

    device = _bare_device(db, tenant, online=False)
    barrier = threading.Barrier(2)
    errors = []

    def run():
        session = SessionLocal()
        try:
            barrier.wait()
            r = {"errors": 0, "recovery_suppressed": 0}
            poll_one_device(session, tenant.id, device.id, r)
            errors.append(r["errors"])
        finally:
            session.close()

    threads = [threading.Thread(target=run) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == [0, 0]
    assert _open(db, device.id, "ESL_OFFLINE") == 1


# ============================================================================ overlap lock

def test_task_lock_acquire_skip_release_and_ownership(poll_lock_free):
    client = poll_lock_free
    first = TaskLock(client, "poll_device_states", ttl_seconds=30)
    second = TaskLock(client, "poll_device_states", ttl_seconds=30)
    assert first.acquire() is True
    assert second.acquire() is False  # overlap
    assert second.release() is False  # nevlastní -> nic nemaže
    assert client.get(first.key) is not None
    assert first.extend() is True
    assert first.release() is True
    assert client.get(first.key) is None
    assert second.acquire() is True
    second.release()


def test_task_lock_stale_expiry_and_foreign_owner_safety(poll_lock_free):
    client = poll_lock_free
    crashed = TaskLock(client, "poll_device_states", ttl_seconds=1)
    assert crashed.acquire()
    time.sleep(1.3)  # "spadlý" vlastník už neprodlužuje -> lock vyprší, žádný trvalý lockout
    newer = TaskLock(client, "poll_device_states", ttl_seconds=30)
    assert newer.acquire() is True
    # probuzený původní vlastník NESMÍ prodloužit ani smazat cizí (novější) lock
    assert crashed.extend() is False
    crashed.acquired = True
    assert crashed.release() is False
    assert client.get(newer.key).decode() == newer.token
    newer.release()


def test_overlapping_poll_is_skipped_without_side_effects(db, tenant, poll_lock_free):
    from app.worker import poll_device_states

    device = _bare_device(db, tenant, online=False)
    holder = TaskLock(poll_lock_free, "poll_device_states", ttl_seconds=30)
    assert holder.acquire()
    try:
        result = poll_device_states()
    finally:
        holder.release()
    assert result["skipped"] == "overlap"
    assert result["devices_checked"] == 0
    db.refresh(device)
    assert device.status == ESLStatus.UNKNOWN
    assert _events(db, device.id, "ESL_OFFLINE") == []


def test_poll_releases_lock_after_success_and_after_exception(db, tenant, poll_lock_free, monkeypatch):
    import app.worker as worker

    worker.poll_device_states()
    assert poll_lock_free.get("esl:lock:task:poll_device_states") is None

    def boom(result, lock):
        raise RuntimeError("poll crashed")

    monkeypatch.setattr(worker, "_poll_all_devices", boom)
    with pytest.raises(RuntimeError):
        worker.poll_device_states()
    assert poll_lock_free.get("esl:lock:task:poll_device_states") is None


def test_lost_lock_stops_poll(db, tenant, poll_lock_free, monkeypatch):
    import app.worker as worker
    from app.core.config import settings
    from app.services import gateway_poll

    _bare_device(db, tenant)
    _bare_device(db, tenant)
    # Nezávisle na datech jiných testů (polling hygiena 2026-10-24): plán průchodu jen se skupinami tenantu testu a vlna
    # sekvenčně. V souběžné vlně skupina, která přijde o zámek, svá počítadla nesloučí (_poll_wave_concurrently) —
    # obě zařízení testu jsou jedna skupina, takže test dřív prošel jen tehdy, když první doběhla cizí skupina (bez
    # cizích dat, např. samostatně, selhával vždy s devices_checked 0).
    plan = gateway_poll.plan
    monkeypatch.setattr(gateway_poll, "plan", lambda session: [g for g in plan(session) if g.tenant_id == tenant.id])
    monkeypatch.setattr(settings, "POLL_GATEWAY_CONCURRENCY", 1)
    monkeypatch.setattr(worker, "POLL_BATCH_SIZE", 1)
    monkeypatch.setattr(TaskLock, "extend", lambda self: False)
    result = worker.poll_device_states()
    assert result["lock_lost"] is True
    # 8A-SCALE-1G: jednotka práce je gateway (hromadné čtení) nebo zařízení (cesta po zařízení) — poll skončí po první
    # jednotce, dřív než projde všechna zařízení: 1. zařízení projde, před 2. se zámek neprodlouží.
    assert result["devices_checked"] == 1
    assert result["errors"] >= 1


def test_lock_unavailable_skips_poll(monkeypatch):
    import app.services.ops_service as ops

    class Broken:
        def set(self, *a, **k):
            import redis
            raise redis.ConnectionError("down")

    monkeypatch.setattr(ops, "get_redis_client", lambda: Broken())
    from app.worker import poll_device_states
    result = poll_device_states()
    assert result["skipped"] == "lock_unavailable"
    assert result["errors"] == 1


# ============================================================================ observabilita

def test_skipped_run_is_recorded_as_skip_not_success(db):
    from app.core import celery_observability
    from app.services.ops_service import evaluate_periodic_tasks
    from app.worker import celery_app

    name = "app.worker.poll_device_states"
    succeeded_at = datetime.now(timezone.utc) - timedelta(minutes=2)
    db.query(PeriodicTaskRun).filter(PeriodicTaskRun.task_name == name).delete()
    db.add(PeriodicTaskRun(task_name=name, last_started_at=succeeded_at - timedelta(seconds=30),
                           last_succeeded_at=succeeded_at, last_result={"devices_checked": 5, "errors": 0}))
    db.commit()

    class _Task:
        name = "app.worker.poll_device_states"
        app = celery_app
        request = type("R", (), {"hostname": "celery@test", "headers": {}})()

    celery_observability.on_task_prerun(task_id="t-skip", task=_Task())
    celery_observability.on_task_postrun(task_id="t-skip", task=_Task(), state="SUCCESS",
                                         retval={"skipped": "overlap", "devices_checked": 0, "errors": 0})
    db.expire_all()
    row = db.get(PeriodicTaskRun, name)
    assert row.last_succeeded_at == succeeded_at
    assert row.last_result == {"devices_checked": 5, "errors": 0}
    assert row.last_skip_reason == "overlap" and row.last_skipped_at is not None
    entry = next(t for t in evaluate_periodic_tasks(db, celery_app, now=datetime.now(timezone.utc))
                 if t["task"] == name)
    assert entry["last_skip_reason"] == "overlap"
    assert entry["in_progress"] is False
    assert entry["stale"] is False


# ============================================================================ fronty

def test_poll_routed_to_polling_queue_others_default():
    from app.worker import DEFAULT_QUEUE, POLL_QUEUE, UPDATES_QUEUE, celery_app

    router = celery_app.amqp.router
    assert router.route({}, "app.worker.poll_device_states")["queue"].name == POLL_QUEUE
    from app.worker import DISPATCH_QUEUE, DISPATCH_QUEUE_TASKS
    for entry in celery_app.conf.beat_schedule.values():
        if entry["task"] in DISPATCH_QUEUE_TASKS:      # 8A-SCALE-1F: dispatcher, zdraví bran a sweepy mají vlastní frontu
            assert router.route({}, entry["task"])["queue"].name == DISPATCH_QUEUE
        elif entry["task"] != "app.worker.poll_device_states":
            assert router.route({}, entry["task"])["queue"].name == DEFAULT_QUEUE
    # PERF-2C: zpracování update položek (chunky, celé joby, retry) má vlastní frontu `updates`.
    for task in ("app.worker.process_esl_update_job", "app.worker.process_esl_update_job_item",
                 "app.worker.process_esl_update_items"):
        assert router.route({}, task)["queue"].name == UPDATES_QUEUE
    poll_entry = celery_app.conf.beat_schedule["poll-device-states-every-5-minutes"]
    assert poll_entry["options"]["expires"] == 270


def test_ops_reports_polling_queue_backlog_platform_only():
    from app.services.ops_service import evaluate_queues, tenant_safe_status
    from app.worker import celery_app

    class Broker:
        def __init__(self, lengths):
            self.lengths = lengths

        def llen(self, name):
            return self.lengths.get(name, 0)

    ok = evaluate_queues(celery_app, broker_client=Broker({"celery": 40, "polling": 1}))
    assert ok["status"] == "ok" and ok["problems"] == []
    assert ok["lengths"] == {"celery": 40, "polling": 1, "updates": 0, "dispatch": 0, "hardware": 0}   # + fronty 8A-SCALE-1F
    bad = evaluate_queues(celery_app, broker_client=Broker({"polling": 6}))
    assert bad["problems"] == ["queue_backlog:polling"]
    full = {"problems": bad["problems"], "worker": {"status": "reachable"}, "beat": {"status": "present"},
            "schedule": {"schedule_match": True}, "schema": {"match": True}, "periodic_tasks": []}
    assert tenant_safe_status(full)["problems"] == []


# ============================================================================ indexy + sémantika dotazů

def test_find_active_events_only_open_same_tenant_same_entity(db, tenant):
    device = _bare_device(db, tenant)
    other_tenant = Tenant(name="Other", slug=f"other-{uuid.uuid4().hex[:8]}")
    db.add(other_tenant)
    db.commit()
    emit_event(db, tenant_id=tenant.id, event_type="ESL_OFFLINE", message="open", entity_type="ESLDevice",
               entity_id=str(device.id), dedupe=True)
    emit_event(db, tenant_id=tenant.id, event_type="LOW_BATTERY", message="resolved", entity_type="ESLDevice",
               entity_id=str(device.id), resolved=True)
    emit_event(db, tenant_id=other_tenant.id, event_type="PRICE_MISMATCH", message="foreign", entity_type="ESLDevice",
               entity_id=str(device.id), dedupe=True)
    active = find_active_events(db, tenant_id=tenant.id, entity_type="ESLDevice", entity_id=str(device.id),
                                event_types=("ESL_OFFLINE", "LOW_BATTERY", "PRICE_MISMATCH", "UPDATE_FAILED"))
    assert set(active) == {"ESL_OFFLINE"}


def test_hot_path_indexes_match_query_predicates(db):
    """Definice indexů odpovídají predikátům hot-path dotazů (partial WHERE = přesně filtr dotazu).
    Že je planner na realistických datech skutečně používá, dokládá EXPLAIN ANALYZE na benchmark
    datasetu (perf/explain_hot_paths.sql) — na malé testovací DB smí zvolit i jiný index."""
    defs = dict(db.execute(text("SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = 'public'")).all())
    active = defs["ix_system_events_active_entity"]
    assert "(tenant_id, entity_type, entity_id, event_type)" in active
    assert "WHERE (is_resolved = false)" in active
    assert "(esl_device_id, updated_at)" in defs["ix_esl_update_job_items_device_updated_at"]
    actionable = defs["ix_esl_update_job_items_actionable"]
    assert "(esl_device_id)" in actionable
    for status in ("QUEUED", "PROCESSING", "RETRYING"):
        assert status in actionable
    assert "SUCCESS" not in actionable and "FAILED" not in actionable


def test_has_pending_update_job_semantics_unchanged(db, tenant):
    device = _bare_device(db, tenant)
    other = _bare_device(db, tenant)
    now = datetime.now(timezone.utc)
    job = ESLUpdateJob(tenant_id=tenant.id, status=JobStatus.RETRYING, requested_at=now, reason="TEST")
    db.add(job)
    db.flush()

    def item(dev, status, next_retry_at=None):
        it = ESLUpdateJobItem(tenant_id=tenant.id, job_id=job.id, esl_device_id=dev.id, status=status,
                              next_retry_at=next_retry_at)
        db.add(it)
        db.commit()
        return it

    done = item(device, JobStatus.SUCCESS)
    assert has_pending_update_job(db, tenant_id=tenant.id, device_id=device.id) is False
    stale = item(device, JobStatus.RETRYING, next_retry_at=now - timedelta(minutes=30))
    assert has_pending_update_job(db, tenant_id=tenant.id, device_id=device.id) is False  # stale RETRYING neblokuje
    fresh = item(device, JobStatus.RETRYING, next_retry_at=now + timedelta(seconds=10))
    assert has_pending_update_job(db, tenant_id=tenant.id, device_id=device.id) is True
    assert has_pending_update_job(db, tenant_id=tenant.id, device_id=other.id) is False
    other_tenant = Tenant(name="O", slug=f"o-{uuid.uuid4().hex[:8]}")
    db.add(other_tenant)
    db.commit()
    assert has_pending_update_job(db, tenant_id=other_tenant.id, device_id=device.id) is False
    for it in (done, stale, fresh):
        db.delete(it)
    db.commit()
    db.delete(job)
    db.commit()


def test_pending_update_device_ids_matches_has_pending_update_job(db, tenant):
    """8A-SCALE-1F: hromadná kontrola (reconciliace akčních cen) = stejná definice jako has_pending_update_job."""
    from app.services.esl_update_service import pending_update_device_ids
    devices = [_bare_device(db, tenant) for _ in range(4)]
    now = datetime.now(timezone.utc)
    job = ESLUpdateJob(tenant_id=tenant.id, status=JobStatus.RETRYING, requested_at=now, reason="TEST")
    db.add(job)
    db.flush()
    items = [
        ESLUpdateJobItem(tenant_id=tenant.id, job_id=job.id, esl_device_id=devices[0].id, status=JobStatus.SUCCESS),
        ESLUpdateJobItem(tenant_id=tenant.id, job_id=job.id, esl_device_id=devices[1].id, status=JobStatus.RETRYING,
                         next_retry_at=now - timedelta(minutes=30)),
        ESLUpdateJobItem(tenant_id=tenant.id, job_id=job.id, esl_device_id=devices[2].id, status=JobStatus.RETRYING,
                         next_retry_at=now + timedelta(seconds=10)),
        ESLUpdateJobItem(tenant_id=tenant.id, job_id=job.id, esl_device_id=devices[3].id, status=JobStatus.QUEUED),
        ESLUpdateJobItem(tenant_id=tenant.id, job_id=job.id, esl_device_id=devices[3].id, status=JobStatus.PROCESSING),
    ]
    db.add_all(items)
    db.commit()
    ids = [device.id for device in devices]
    expected = {d for d in ids if has_pending_update_job(db, tenant_id=tenant.id, device_id=d)}
    assert pending_update_device_ids(db, tenant_id=tenant.id, device_ids=ids) == expected == {devices[2].id, devices[3].id}
    assert pending_update_device_ids(db, tenant_id=uuid.uuid4(), device_ids=ids) == set()
    for it in items:
        db.delete(it)
    db.commit()
    db.delete(job)
    db.commit()


def test_db_pool_size_is_explicit_setting():
    from app.core.config import settings
    from app.db.session import engine

    assert engine.pool.size() == settings.DB_POOL_SIZE
    assert engine.pool._max_overflow == settings.DB_MAX_OVERFLOW
