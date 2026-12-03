"""
PERF-2C: asynchronní hromadný fan-out (chunky na frontě `updates`) — explicitně ASYNC režim
(pytest jinak běží inline, viz conftest). Chunky se "doručují" ručně voláním kanonického
`process_update_items`, takže lze deterministicky simulovat redelivery, pád workeru, ztrátu
zprávy, souběh a pořadí.

Spouštění: `docker compose exec backend python -m pytest tests/test_perf_2c_fanout.py -v`
"""
import threading
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from sqlalchemy import text

import app.worker as worker
from app.adapters.esl.registry import get_adapter
from app.core.config import settings
from app.models.audit import SystemEvent
from app.models.campaign import PromotionCampaign, PromotionCampaignItem, PromotionCampaignStore
from app.models.esl import (
    ESLDevice, ESLRender, ESLTemplate, ESLTemplateVersion, ESLUpdateJob, ESLUpdateJobItem, JobStatus, SyncStatus,
)
from app.models.product import Product, Promotion
from app.models.store import Store
from app.models.tenant import Tenant
from app.services import esl_update_service as svc
from app.services.esl_update_service import (
    create_update_job, dispatch_update_jobs, process_update_items, reconcile_campaign_render_state,
    redispatch_stale_queued_items,
)

PRICE_ELEMENTS = [{"type": "TEXT", "x": 5, "y": 40, "width": 200, "height": 30, "font": "default", "size": 18,
                   "alignment": "left", "data_binding": "PRICE", "visibility_condition": None, "static_text": None}]


@pytest.fixture()
def async_mode(monkeypatch):
    """ASYNC dispatch se zachytáváním chunků místo Celery (žádný worker v pytestu)."""
    sent: list[list] = []
    retries: list[str] = []
    monkeypatch.setattr(settings, "ESL_UPDATE_DISPATCH", "async")
    monkeypatch.setattr(settings, "ESL_UPDATE_CHUNK_SIZE", 3)
    monkeypatch.setattr(worker, "enqueue_update_chunk", lambda refs, user_id: sent.append([list(r) for r in refs]))
    monkeypatch.setattr(worker, "schedule_item_retry", lambda job_id, item_id, attempts: retries.append(str(item_id)))
    # 8A-SCALE-1F: část dávky v režimu async operace jen PŘIPRAVÍ; odešle je executor, kterému je uvolní dispatcher
    # (signál "doplň" -> doplnění slotů). Pytest nemá worker ani frontu, proto signál provede doplnění hned a
    # uvolněnou operaci rovnou vykoná executor — stejné kroky a stejné pořadí jako v produkci, jen synchronně.
    from app.db.session import SessionLocal
    from app.services import dispatch_signal, hardware_dispatcher

    busy = []

    def refill_now(group_id):
        if group_id is None or busy:
            return False
        busy.append(1)
        try:
            with SessionLocal() as session:
                while hardware_dispatcher.refill(      # dokud je co uvolnit (rozpočty platí i tady)
                        session, lambda operation_id, token: svc.run_operation_and_settle(session, operation_id, dispatch_token=token),
                        group_id).released:
                    pass
        finally:
            busy.clear()
        return True

    monkeypatch.setattr(dispatch_signal, "request_refill", refill_now)
    # Fronta `updates` je v testu "prázdná" (zachycené chunky nejsou v brokeru): sweep nepřevzatých položek smí běžet.
    monkeypatch.setattr(svc, "_updates_queue_depth", lambda: None)
    return {"sent": sent, "retries": retries}


def _templates(db, tenant):
    for role in ("BASIC", "PROMO"):
        tpl = ESLTemplate(tenant_id=tenant.id, name=f"{role} {uuid.uuid4().hex[:4]}", role=role,
                          display_width=296, display_height=128, is_active=True)
        db.add(tpl)
        db.flush()
        db.add(ESLTemplateVersion(tenant_id=tenant.id, template_id=tpl.id, version=1, is_published=True,
                                  elements=PRICE_ELEMENTS))
    db.commit()


def _world(db, tenant, n=4, price=100.0):
    store = Store(tenant_id=tenant.id, name=f"S {uuid.uuid4().hex[:4]}", city="Praha")
    db.add(store)
    db.commit()
    if not db.query(ESLTemplate).filter(ESLTemplate.tenant_id == tenant.id, ESLTemplate.role == "BASIC").first():
        _templates(db, tenant)
    products, devices = [], []
    sim = get_adapter("simulator")
    for i in range(n):
        p = Product(tenant_id=tenant.id, name=f"P2C {i} {uuid.uuid4().hex[:4]}", base_price=price + i, currency="CZK")
        db.add(p)
        db.flush()
        hw = f"P2C-{uuid.uuid4().hex[:10]}"
        d = ESLDevice(tenant_id=tenant.id, hardware_id=hw, adapter_type="simulator", store_id=store.id,
                      assigned_product_id=p.id, display_width=296, display_height=128, display_colors=[])
        db.add(d)
        db.commit()
        sim.connect(hw, {})
        products.append(p)
        devices.append(d)
    return store, products, devices


def _job(db, tenant, devices, reason="PERF2C"):
    return create_update_job(db, tenant_id=tenant.id, device_ids=[d.id for d in devices], requested_by=None, reason=reason)


def _deliver(db, sent):
    stats = [process_update_items(db, refs) for refs in list(sent)]
    sent.clear()
    return stats


def _items(db, job_id):
    db.expire_all()
    return db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job_id).all()


def _price(device):
    return float(device.desired_price) if device.desired_price is not None else None


# ============================================================================ dispatch + lifecycle

def test_async_dispatch_is_bounded_chunks_and_job_is_not_success_until_all_items(db, tenant, async_mode):
    _store, _products, devices = _world(db, tenant, n=7)
    job = _job(db, tenant, devices)
    summary = dispatch_update_jobs(db, [job.id])
    assert summary["mode"] == "async" and summary["items"] == 7 and summary["chunks"] == 3
    assert [len(c) for c in async_mode["sent"]] == [3, 3, 1]
    # fan-out durably queued: položky QUEUED v DB, nic nezpracováno
    assert {i.status for i in _items(db, job.id)} == {JobStatus.QUEUED}
    db.refresh(job)
    assert job.status == JobStatus.QUEUED

    first = async_mode["sent"].pop(0)
    assert process_update_items(db, first)["processed"] == 3
    db.refresh(job)
    assert job.status == JobStatus.PROCESSING  # rodič NENÍ SUCCESS, dokud zbývají položky
    _deliver(db, async_mode["sent"])
    db.refresh(job)
    assert job.status == JobStatus.SUCCESS and job.completed_at is not None
    for d in devices:
        db.refresh(d)
        assert d.sync_status == SyncStatus.IN_SYNC


def test_duplicate_delivery_and_redelivery_after_commit_are_noops(db, tenant, async_mode):
    _store, _products, devices = _world(db, tenant, n=3)
    job = _job(db, tenant, devices)
    dispatch_update_jobs(db, [job.id])
    chunk = async_mode["sent"][0]
    assert process_update_items(db, chunk)["processed"] == 3
    # stejná zpráva znovu (dvojí dispatch / redelivery po pádu po commitu, před ack)
    again = process_update_items(db, chunk)
    assert again["processed"] == 0 and again["skipped"] == 3 and again["errors"] == 0
    assert {i.attempts for i in _items(db, job.id)} == {1}
    renders = db.query(ESLRender).filter(ESLRender.esl_device_id.in_([d.id for d in devices])).count()
    assert renders == 3  # žádné druhé fyzické odeslání


def test_lost_message_is_redispatched_after_grace_only(db, tenant, async_mode):
    _store, _products, devices = _world(db, tenant, n=2)
    job = _job(db, tenant, devices)
    dispatch_update_jobs(db, [job.id])
    async_mode["sent"].clear()  # zpráva ztracena (pád workeru / výpadek brokeru)
    ids = {str(i.id) for i in _items(db, job.id)}

    def redispatched():
        return {r[1] for c in async_mode["sent"] for r in c}

    redispatch_stale_queued_items(db)
    assert not (ids & redispatched())  # čerstvé položky (< grace) se neposílají znovu
    db.execute(text("UPDATE esl_update_job_items SET updated_at = now() - interval '20 minutes' WHERE job_id = :j"),
               {"j": job.id})
    db.commit()
    result = redispatch_stale_queued_items(db)
    assert result["items"] >= 2 and not result["errors"]
    assert ids <= redispatched()
    refs = [r for c in async_mode["sent"] for r in c if r[1] in ids]
    async_mode["sent"].clear()
    redispatch_stale_queued_items(db)  # updated_at posunuto -> žádná bouře re-dispatchů
    assert not (ids & redispatched())
    process_update_items(db, refs)
    assert {i.status for i in _items(db, job.id)} == {JobStatus.SUCCESS}


def test_sync_job_loop_skips_items_completed_elsewhere_meanwhile(db, tenant, async_mode, monkeypatch):
    """Dlouhý synchronní `process_update_job` drží snímek položek (QUEUED); druhou položku mezitím
    zpracoval jiný proces (redispatch chunk) -> loop ji pod zámkem přeskočí, žádné druhé odeslání."""
    from app.db.session import SessionLocal

    _store, _products, devices = _world(db, tenant, n=2)
    job = _job(db, tenant, devices)
    items = sorted(_items(db, job.id), key=lambda i: str(i.id))
    original = svc.process_job_item
    state = {"done": False}

    def concurrent_worker_finishes_other_item(db_, job_, item, *args, **kw):
        if not state["done"]:
            state["done"] = True
            other_item = next(i for i in items if i.id != item.id)
            other = SessionLocal()
            try:
                assert process_update_items(other, [[str(job.id), str(other_item.id)]])["processed"] == 1
            finally:
                other.close()
        return original(db_, job_, item, *args, **kw)

    monkeypatch.setattr(svc, "process_job_item", concurrent_worker_finishes_other_item)
    svc.process_update_job(db, db.get(ESLUpdateJob, job.id))
    for d in devices:
        assert db.query(ESLRender).filter(ESLRender.esl_device_id == d.id).count() == 1
    assert {i.attempts for i in _items(db, job.id)} == {1}
    db.expire_all()
    assert db.get(ESLUpdateJob, job.id).status == JobStatus.SUCCESS


def test_enqueue_failure_keeps_intent_queued_for_recovery(db, tenant, monkeypatch):
    monkeypatch.setattr(settings, "ESL_UPDATE_DISPATCH", "async")

    def broken(refs, user_id):
        raise ConnectionError("broker down")

    monkeypatch.setattr(worker, "enqueue_update_chunk", broken)
    _store, _products, devices = _world(db, tenant, n=2)
    job = _job(db, tenant, devices)
    summary = dispatch_update_jobs(db, [job.id])
    assert summary["enqueue_failed_chunks"] == 1 and summary["chunks"] == 0
    assert {i.status for i in _items(db, job.id)} == {JobStatus.QUEUED}  # nic neztraceno -> sweeper


def test_partial_chunk_failure_does_not_abort_other_items(db, tenant, async_mode, monkeypatch):
    _store, _products, devices = _world(db, tenant, n=3)
    job = _job(db, tenant, devices)
    dispatch_update_jobs(db, [job.id])
    bad_device = devices[1].id
    original = svc.process_job_item

    def flaky(db_, job_, item, *args, **kw):
        if item.esl_device_id == bad_device:
            raise RuntimeError("worker crash mid-item")
        return original(db_, job_, item, *args, **kw)

    monkeypatch.setattr(svc, "process_job_item", flaky)
    stats = _deliver(db, async_mode["sent"])[0]
    assert stats["processed"] == 2 and stats["errors"] == 1
    by_device = {i.esl_device_id: i.status for i in _items(db, job.id)}
    assert by_device[bad_device] == JobStatus.QUEUED  # viditelné a obnovitelné (stale redispatch)
    assert sum(1 for s in by_device.values() if s == JobStatus.SUCCESS) == 2
    db.refresh(job)
    assert job.status == JobStatus.PROCESSING


# ============================================================================ ordering / stale state

def test_queued_job_applies_current_pricing_not_state_at_creation(db, tenant, async_mode):
    """Změna ceny mezi vznikem jobu a zpracováním: aplikuje se AKTUÁLNÍ stav (žádný zastaralý záměr)."""
    _store, products, devices = _world(db, tenant, n=1, price=50.0)
    job = _job(db, tenant, devices)
    dispatch_update_jobs(db, [job.id])
    products[0].base_price = 77.0
    db.commit()
    _deliver(db, async_mode["sent"])
    db.refresh(devices[0])
    assert _price(devices[0]) == 77.0 and float(devices[0].actual_price) == 77.0


def test_concurrent_items_for_same_device_are_serialized(db, tenant, async_mode):
    from app.db.session import SessionLocal

    _store, products, devices = _world(db, tenant, n=1, price=10.0)
    job_a = _job(db, tenant, devices)
    job_b = _job(db, tenant, devices)
    dispatch_update_jobs(db, [job_a.id, job_b.id])
    refs = [r for c in async_mode["sent"] for r in c]
    assert len(refs) == 2
    products[0].base_price = 12.0
    db.commit()
    barrier = threading.Barrier(2)
    errors = []

    def run(ref):
        s = SessionLocal()
        try:
            barrier.wait()
            errors.append(process_update_items(s, [ref])["errors"])
        finally:
            s.close()

    threads = [threading.Thread(target=run, args=(r,)) for r in refs]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == [0, 0]
    db.expire_all()
    db.refresh(devices[0])
    assert _price(devices[0]) == 12.0 and devices[0].sync_status == SyncStatus.IN_SYNC
    assert {i.status for i in _items(db, job_a.id) + _items(db, job_b.id)} == {JobStatus.SUCCESS}


def test_parallel_chunks_of_one_job_never_leave_parent_stuck_processing(db, tenant, async_mode):
    """Souběžné dokončení posledních chunků téhož jobu: přepočet stavu rodiče je serializovaný (zámek jobu)."""
    from app.db.session import SessionLocal

    _store, _products, devices = _world(db, tenant, n=4)
    for _round in range(3):
        job = _job(db, tenant, devices)
        dispatch_update_jobs(db, [job.id])
        refs = [r for c in async_mode["sent"] for r in c]
        async_mode["sent"].clear()
        halves = [refs[0::2], refs[1::2]]
        barrier = threading.Barrier(2)

        def run(part):
            s = SessionLocal()
            try:
                barrier.wait()
                process_update_items(s, part)
            finally:
                s.close()

        threads = [threading.Thread(target=run, args=(h,)) for h in halves]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        db.expire_all()
        assert db.get(ESLUpdateJob, job.id).status == JobStatus.SUCCESS


def test_retry_exhaustion_through_chunk_and_retry_task(db, tenant, async_mode):
    _store, _products, devices = _world(db, tenant, n=1)
    sim = get_adapter("simulator")
    sim.set_fail_next_n_updates(devices[0].hardware_id, 99)  # 8A-2B-6: opakuje se jen dočasné selhání
    try:
        job = _job(db, tenant, devices)
        dispatch_update_jobs(db, [job.id])
        _deliver(db, async_mode["sent"])
        item = _items(db, job.id)[0]
        # 8A-SCALE-1F: část dávky operaci jen připraví; neúspěšné odeslání (executor) nechá operaci v RETRY_WAIT a
        # další pokus uvolní dispatcher podle jejího termínu — retry úloha položky se už neplánuje.
        assert item.status == JobStatus.RETRYING and async_mode["retries"] == []
        db.refresh(job)
        assert job.status == JobStatus.RETRYING
        for _ in range(item.max_attempts - 1):  # automatické retry (fronta updates) až do vyčerpání
            worker.process_esl_update_job_item_task(str(job.id), str(item.id))
        item = _items(db, job.id)[0]
        assert item.status == JobStatus.FAILED and item.attempts == item.max_attempts
        db.refresh(job)
        assert job.status == JobStatus.FAILED
        # další (duplicitní) doručení retry tasku po vyčerpání = no-op
        worker.process_esl_update_job_item_task(str(job.id), str(item.id))
        assert _items(db, job.id)[0].attempts == item.max_attempts
        open_failed = db.query(SystemEvent).filter(
            SystemEvent.event_type == "UPDATE_FAILED", SystemEvent.entity_id == str(devices[0].id),
            SystemEvent.is_resolved.is_(False)).count()
        assert open_failed == 1  # dedupe incidentu zachována
    finally:
        sim.clear_failure_injection(devices[0].hardware_id)


# ============================================================================ campaign semantics (async)

def _campaign(db, tenant, store, product_prices, *, starts, ends, background="YELLOW"):
    c = PromotionCampaign(tenant_id=tenant.id, name=f"C {uuid.uuid4().hex[:4]}", status="SCHEDULED",
                          starts_at=starts, ends_at=ends, background=background)
    db.add(c)
    db.flush()
    db.add(PromotionCampaignStore(tenant_id=tenant.id, campaign_id=c.id, store_id=store.id))
    for product, price in product_prices:
        db.add(PromotionCampaignItem(tenant_id=tenant.id, campaign_id=c.id, product_id=product.id, promo_price=price))
    db.commit()
    return c


def _baseline(db, tenant, devices, async_mode):
    job = _job(db, tenant, devices)
    dispatch_update_jobs(db, [job.id])
    _deliver(db, async_mode["sent"])


def _reconcile(db, tenant):
    return reconcile_campaign_render_state(db, now=datetime.now(timezone.utc), tenant_id=tenant.id)


def test_campaign_precedence_overlap_cancel_and_expiry_with_async_fanout(db, tenant, async_mode):
    store, products, devices = _world(db, tenant, n=2, price=100.0)
    _baseline(db, tenant, devices, async_mode)
    now = datetime.now(timezone.utc)
    db.add(Promotion(tenant_id=tenant.id, product_id=products[0].id, promo_price=90, starts_at=now - timedelta(hours=1),
                     ends_at=now + timedelta(days=1), is_active=True))
    db.commit()
    older = _campaign(db, tenant, store, [(products[0], 80), (products[1], 81)],
                      starts=now - timedelta(hours=2), ends=now + timedelta(days=1))
    result = _reconcile(db, tenant)
    assert result["jobs_created"] == 2 and result["dispatch"]["mode"] == "async"
    db.refresh(devices[0])
    assert _price(devices[0]) == 100.0  # jen zařazeno — ještě NEaplikováno
    _deliver(db, async_mode["sent"])
    db.refresh(devices[0])
    assert _price(devices[0]) == 80.0  # MANUAL CAMPAIGN > ERP PROMOTION > BASE

    newer = _campaign(db, tenant, store, [(products[0], 70)], starts=now - timedelta(minutes=5),
                      ends=now + timedelta(days=1), background="RED")
    assert _reconcile(db, tenant)["jobs_created"] == 1
    second = _reconcile(db, tenant)  # opakovaná reconciliace před zpracováním -> žádné další joby
    assert second["jobs_created"] == 0 and second["skipped_pending"] >= 1
    _deliver(db, async_mode["sent"])
    db.refresh(devices[0])
    assert _price(devices[0]) == 70.0  # novější překrývající kampaň vyhrává

    newer.status = "CANCELLED"
    db.commit()
    _reconcile(db, tenant)
    # kampaň skončí, zatímco jsou joby ve frontě -> zpracování použije AKTUÁLNÍ stav
    older.ends_at = datetime.now(timezone.utc) - timedelta(seconds=1)
    older.starts_at = older.ends_at - timedelta(hours=3)
    db.commit()
    _deliver(db, async_mode["sent"])
    _reconcile(db, tenant)
    _deliver(db, async_mode["sent"])
    db.refresh(devices[0])
    db.refresh(devices[1])
    assert _price(devices[0]) == 90.0  # zpět na ERP promoci
    assert _price(devices[1]) == 101.0  # base

    steady = _reconcile(db, tenant)
    assert steady["jobs_created"] == 0 and async_mode["sent"] == []  # beze změny = nic


def test_campaign_prefilter_skips_only_truly_unchanged_devices(db, tenant, async_mode):
    store, products, devices = _world(db, tenant, n=4, price=100.0)
    _baseline(db, tenant, devices, async_mode)
    now = datetime.now(timezone.utc)
    _campaign(db, tenant, store, [(products[2], 50), (products[3], 51)],
              starts=now - timedelta(hours=1), ends=now + timedelta(days=1))
    assert _reconcile(db, tenant)["jobs_created"] == 2
    _deliver(db, async_mode["sent"])
    steady = _reconcile(db, tenant)  # aplikováno -> předfiltr (bez zámků) je vyhodnotí jako beze změny
    assert steady["jobs_created"] == 0 and steady["skipped_no_change"] == 2 and async_mode["sent"] == []
    # změna mimo cenu (pozadí) je drift, prefilter ji NESMÍ přeskočit
    item = db.query(PromotionCampaignItem).filter(PromotionCampaignItem.product_id == products[2].id).one()
    item.promo_price = 49
    db.commit()
    changed = _reconcile(db, tenant)  # drift jen u jednoho kandidáta -> jen ten jde zamčenou cestou
    assert changed["jobs_created"] == 1 and changed["skipped_no_change"] == 1


def test_prefetched_pricing_is_identical_to_canonical_per_call_resolution(db, tenant):
    """Hromadný prefetch vstupů nesmí změnit precedenci: MANUAL > ERP > BASE, novější platná kampaň
    vyhrává, neplatná (promo >= base) novější kampaň nezastíní platnou starší, jiná prodejna/tenant ne."""
    from app.services.pricing_service import prefetch_pricing_inputs, resolve_effective_pricing

    store, products, devices = _world(db, tenant, n=5, price=100.0)
    other_store = Store(tenant_id=tenant.id, name="Other store", city="Brno")
    other_tenant = Tenant(name="T2", slug=f"p2c-t2-{uuid.uuid4().hex[:8]}")
    db.add_all([other_store, other_tenant])
    db.commit()
    now = datetime.now(timezone.utc)
    _campaign(db, tenant, store, [(products[0], 80), (products[1], 85)], starts=now - timedelta(hours=3),
              ends=now + timedelta(days=1))
    _campaign(db, tenant, store, [(products[0], 70), (products[1], 150)], starts=now - timedelta(hours=1),
              ends=now + timedelta(days=1), background="RED")  # p1: novější, ale neplatná (>= base)
    _campaign(db, tenant, other_store, [(products[2], 50)], starts=now - timedelta(hours=1), ends=now + timedelta(days=1))
    _campaign(db, tenant, store, [(products[3], 60)], starts=now + timedelta(hours=1), ends=now + timedelta(days=1))
    db.add(Promotion(tenant_id=tenant.id, product_id=products[3].id, promo_price=90, starts_at=now - timedelta(hours=1),
                     ends_at=now + timedelta(days=1), is_active=True))
    db.commit()
    devices[4].gateway_id = None  # 8A-2B-3: zařízení bez prodejny nesmí mít gateway (CHECK z 2B-1)
    devices[4].store_id = None
    db.commit()

    pairs = {(d.store_id, d.assigned_product_id) for d in devices if d.store_id}
    prefetch = prefetch_pricing_inputs(db, tenant.id, pairs, now)
    for d, p in zip(devices, products):
        canonical = resolve_effective_pricing(db, tenant.id, d.store_id, p, now=now)
        prefetched = resolve_effective_pricing(db, tenant.id, d.store_id, p, now=now, prefetch=prefetch)
        assert prefetched == canonical
    by_product = {p.id: resolve_effective_pricing(db, tenant.id, d.store_id, p, now=now, prefetch=prefetch)
                  for d, p in zip(devices, products)}
    assert (by_product[products[0].id].source, by_product[products[0].id].effective_price) == ("CAMPAIGN", 70)
    assert (by_product[products[1].id].source, by_product[products[1].id].effective_price) == ("CAMPAIGN", 85)
    assert by_product[products[2].id].source == "BASE"  # kampaň jen pro jinou prodejnu
    assert (by_product[products[3].id].source, by_product[products[3].id].effective_price) == ("ERP_PROMOTION", 90)
    assert by_product[products[4].id].source == "BASE"  # bez prodejny

    from app.services.pricing_service import PricingTenantMismatchError

    with pytest.raises(PricingTenantMismatchError):  # cizí tenant: prefetch nic "nepovolí"
        resolve_effective_pricing(db, other_tenant.id, store.id, products[0], now=now, prefetch=prefetch)


# ============================================================================ ERP (async)

def test_erp_sync_async_fanout_idempotent_and_campaign_wins(db, tenant, async_mode):
    from app.models.integration import Integration, IntegrationType
    from app.services.providers.base import ProviderProduct, ProviderPromotion
    from app.services.sync_service import run_sync

    store, products, devices = _world(db, tenant, n=2, price=100.0)
    for p in products:
        p.external_erp_id = f"ERP-{uuid.uuid4().hex[:8]}"
    integ = Integration(tenant_id=tenant.id, name="p2c", type=IntegrationType.MOCK, config={}, is_active=True,
                        max_auto_price_change_percent=50.0)
    db.add(integ)
    db.commit()
    _baseline(db, tenant, devices, async_mode)
    now = datetime.now(timezone.utc)

    class Provider:
        def __init__(self, prices, promos):
            self.prices, self.promos = prices, promos

        def get_products(self):
            return [ProviderProduct(external_id=p.external_erp_id, ean=None, sku=None, name=p.name, price=price)
                    for p, price in self.prices]

        def get_promotions(self):
            return self.promos

    feed = [(products[0], 110.0), (products[1], 101.0)]
    run_sync(db, integ, Provider(feed, []))
    db.refresh(devices[0])
    assert _price(devices[0]) == 100.0  # import nečekal na zpracování zařízení
    _deliver(db, async_mode["sent"])
    db.refresh(devices[0])
    assert _price(devices[0]) == 110.0 and devices[0].sync_status == SyncStatus.IN_SYNC

    jobs_before = db.query(ESLUpdateJob).filter(ESLUpdateJob.tenant_id == tenant.id).count()
    run_sync(db, integ, Provider(feed, []))  # opakovaný identický import
    assert db.query(ESLUpdateJob).filter(ESLUpdateJob.tenant_id == tenant.id).count() == jobs_before
    assert async_mode["sent"] == []

    _campaign(db, tenant, store, [(products[1], 60)], starts=now - timedelta(hours=1), ends=now + timedelta(days=1))
    _reconcile(db, tenant)
    _deliver(db, async_mode["sent"])
    promo = [ProviderPromotion(product_external_id=products[1].external_erp_id, promo_price=90.0,
                               starts_at=(now - timedelta(hours=1)).isoformat(),
                               ends_at=(now + timedelta(days=1)).isoformat())]
    run_sync(db, integ, Provider(feed, promo))
    _deliver(db, async_mode["sent"])
    db.refresh(devices[1])
    assert _price(devices[1]) == 60.0  # ERP promoce nepřebije MANUAL kampaň
    assert db.query(Promotion).filter(Promotion.product_id == products[1].id).count() == 1


def test_tenant_isolation_of_chunk_processing(db, tenant, async_mode):
    other = Tenant(name="Other", slug=f"p2c-other-{uuid.uuid4().hex[:8]}")
    db.add(other)
    db.commit()
    _store, _products, devices = _world(db, tenant, n=1)
    foreign_job = ESLUpdateJob(tenant_id=other.id, status=JobStatus.QUEUED, requested_at=datetime.now(timezone.utc),
                               reason="PERF2C")
    db.add(foreign_job)
    db.flush()
    item = ESLUpdateJobItem(tenant_id=other.id, job_id=foreign_job.id, esl_device_id=devices[0].id,
                            status=JobStatus.QUEUED)
    db.add(item)
    db.commit()
    process_update_items(db, [[str(foreign_job.id), str(item.id)]])
    db.refresh(item)
    assert item.status == JobStatus.FAILED
    db.refresh(devices[0])
    assert devices[0].desired_price is None  # cizí job zařízení nezměnil


# ============================================================================ topology / budget

REPO = Path(__file__).resolve().parents[2]


def test_update_tasks_are_routed_to_dedicated_updates_queue():
    routes = worker.celery_app.conf.task_routes
    for task in ("process_esl_update_items", "process_esl_update_job", "process_esl_update_job_item"):
        assert routes[f"app.worker.{task}"]["queue"] == worker.UPDATES_QUEUE == "updates"


@pytest.mark.skipif(not (REPO / "docker-compose.prod.yml").exists(), reason="repo root není v kontejneru")
def test_updates_queue_has_guaranteed_consumer_in_every_topology():
    root = REPO
    prod = (root / "docker-compose.prod.yml").read_text(encoding="utf-8")
    assert "celery_worker_updates:" in prod and '"-Q", "updates"' in prod
    assert "--prefetch-multiplier=1" in prod.split("celery_worker_updates:")[1].split("celery_beat:")[0]
    for dev in ("docker-compose.yml", "docker-compose.e2e.yml"):
        assert "celery,polling,updates" in (root / dev).read_text(encoding="utf-8")
    # Statická (důvěryhodná) IP proxy nesmí připadnout jinému kontejneru: dynamický rozsah ji vylučuje.
    assert "ip_range: ${ESL_NETWORK_IP_RANGE:-172.30.57.128/25}" in prod
    assert "ipv4_address: ${ESL_PROXY_IP:-172.30.57.10}" in prod
    assert "ip_range: 172.31.199.128/25" in (root / "docker-compose.e2e.yml").read_text(encoding="utf-8")


def test_stale_queued_sweeper_is_scheduled_by_beat():
    schedule = worker.celery_app.conf.beat_schedule
    entry = schedule["redispatch-stale-queued-items-every-minute"]
    assert entry["task"] == "app.worker.redispatch_stale_queued_items"


def test_chunk_size_is_bounded_setting():
    from pydantic import ValidationError

    from app.core.config import Settings

    assert settings.ESL_UPDATE_CHUNK_SIZE <= 1000
    with pytest.raises(ValidationError):
        Settings(ESL_UPDATE_CHUNK_SIZE=0)
    with pytest.raises(ValidationError):
        Settings(ESL_UPDATE_CHUNK_SIZE=5000)
