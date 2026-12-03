"""
PERF-3-FIX-02B:
 E1 — `promotion_sync`: joby všech změněných produktů v JEDNÉ transakci (savepoint na produkt), jedním dotazem
      na zařízení, commit PŘED dispatchem (selže-li commit, žádný dispatch).
 G4 — persistentní delivery backoff na zařízení (delivery_failures / delivery_retry_after /
      delivery_backoff_reason): 2/4/8/16/32/60 min po VYČERPANÉM doručení; blokuje jen automatické zakládání
      NOVÝCH jobů (campaign reconcile, promotion reconcile, poll recovery); reset potvrzeným doručením a návratem
      online; ruční update, retry existujících item a sweeper ho nekontrolují.
"""
import threading
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from sqlalchemy import func

from app.adapters.esl.registry import get_adapter
from app.db.session import SessionLocal
from app.hardware.contracts import ConfirmationLevel
from app.hardware.display_state import set_desired_content
from app.models.campaign import CampaignStatus, PromotionCampaign, PromotionCampaignItem, PromotionCampaignStore
from app.models.esl import (
    ESLDevice, ESLStatus, ESLTemplate, ESLTemplateVersion, ESLUpdateJob, ESLUpdateJobItem, JobStatus, SyncStatus,
    TemplateRole,
)
from app.models.integration import Integration, IntegrationType
from app.models.product import Product, Promotion
from app.models.store import Store
from app.models.tenant import Tenant
from app.services import esl_update_service as svc
from app.services import promotion_sync
from app.services.esl_update_service import (
    PROMOTION_LIFECYCLE_REASON, create_update_job, delivery_backoff_minutes, process_job_item, process_update_job,
    reconcile_campaign_render_state, reconcile_promotion_prices, recover_stale_retrying_items,
    register_delivery_exhausted,
)
from app.services.pricing_service import resolve_effective_pricing
from app.services.providers.base import ProductProvider, ProviderPromotion
from app.worker import poll_one_device

DAY = timedelta(days=1)
PRICE_ELEMENT = [{"type": "PRICE", "x": 5, "y": 40, "width": 100, "height": 30, "font": "default", "size": 18,
                  "alignment": "left", "data_binding": "PRICE", "visibility_condition": None, "static_text": None}]


def _now():
    return datetime.now(timezone.utc)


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


# ------------------------------------------------------------------------------------------- helpers
def _templates(db, tenant):
    for role in (TemplateRole.BASIC, TemplateRole.PROMO):
        t = ESLTemplate(tenant_id=tenant.id, name=f"F02B {role.value} {uuid.uuid4().hex[:6]}", display_width=296,
                        display_height=128, role=role, is_active=True)
        db.add(t)
        db.commit()
        db.add(ESLTemplateVersion(tenant_id=tenant.id, template_id=t.id, version=1, is_published=True, elements=PRICE_ELEMENT))
        db.commit()


def _store(db, tenant):
    s = Store(tenant_id=tenant.id, name=f"F02B {uuid.uuid4().hex[:4]}", city="Praha")
    db.add(s)
    db.commit()
    db.refresh(s)
    return s


def _product(db, tenant, base="100.00", ext=None):
    p = Product(tenant_id=tenant.id, name=f"F02B {uuid.uuid4().hex[:6]}", base_price=Decimal(base), currency="CZK",
                external_erp_id=ext or f"F02B-{uuid.uuid4().hex[:8]}")
    db.add(p)
    db.commit()
    db.refresh(p)
    return p


def _device(db, tenant, product, store=None):
    hw = f"F02B-{uuid.uuid4().hex[:8]}"
    d = ESLDevice(tenant_id=tenant.id, hardware_id=hw, adapter_type="simulator", display_width=296, display_height=128,
                  display_colors=[], store_id=store.id if store else None, assigned_product_id=product.id,
                  status=ESLStatus.UNKNOWN)
    db.add(d)
    db.commit()
    db.refresh(d)
    get_adapter("simulator").connect(hw, {})
    return d


def _update(db, tenant, *devices, reason="MANUAL"):
    job = create_update_job(db, tenant_id=tenant.id, device_ids=[d.id for d in devices], requested_by=None, reason=reason)
    process_update_job(db, job)
    for d in devices:
        db.refresh(d)
    return job


def _campaign(db, product, stores, price):
    now = _now()
    c = PromotionCampaign(tenant_id=product.tenant_id, name=f"F02B {uuid.uuid4().hex[:6]}",
                          status=CampaignStatus.SCHEDULED.value, starts_at=now - DAY, ends_at=now + DAY, background="YELLOW")
    db.add(c)
    db.commit()
    for s in stores:
        db.add(PromotionCampaignStore(tenant_id=product.tenant_id, campaign_id=c.id, store_id=s.id))
    item = PromotionCampaignItem(tenant_id=product.tenant_id, campaign_id=c.id, product_id=product.id, promo_price=Decimal(price))
    db.add(item)
    db.commit()
    db.refresh(item)
    return c, item


def _jobs(db, device, reason=None):
    q = db.query(ESLUpdateJob).join(ESLUpdateJobItem, ESLUpdateJobItem.job_id == ESLUpdateJob.id).filter(
        ESLUpdateJobItem.esl_device_id == device.id)
    if reason:
        q = q.filter(ESLUpdateJob.reason == reason)
    return q.count()


def _set_backoff(db, device, minutes=10, failures=1, reason="UPDATE_REJECTED"):
    device.delivery_failures = failures
    device.delivery_retry_after = _now() + timedelta(minutes=minutes)
    device.delivery_backoff_reason = reason
    db.commit()
    db.refresh(device)


def _poll(db, tenant, device):
    result = {"errors": 0, "recovery_suppressed": 0}
    poll_one_device(db, tenant.id, device, result)
    db.refresh(device)
    return result


# ===================================================================================== E1: promotion sync
class _Provider(ProductProvider):
    def __init__(self, promotions):
        self._promotions = list(promotions)

    def get_products(self):
        return []

    def get_product(self, external_id):
        return None

    def get_prices(self):
        return []

    def get_stores(self):
        return []

    def get_promotions(self):
        return self._promotions

    def sync(self):
        return {}


def _integration(db, tenant):
    i = Integration(tenant_id=tenant.id, name="F02B ERP", type=IntegrationType.MOCK, max_auto_price_change_percent=50.0)
    db.add(i)
    db.commit()
    db.refresh(i)
    return i


def _promo(ext, price):
    now = _now()
    return ProviderPromotion(product_external_id=ext, promo_price=price, starts_at=(now - DAY).isoformat(),
                             ends_at=(now + DAY).isoformat())


def _world(db, tenant, n=4):
    _templates(db, tenant)
    store = _store(db, tenant)
    products = [_product(db, tenant) for _ in range(n)]
    devices = [_device(db, tenant, p, store) for p in products for _ in range(2)]
    _update(db, tenant, *devices)
    return store, products, devices


def _erp_jobs(db, tenant):
    return db.query(ESLUpdateJob).filter(ESLUpdateJob.tenant_id == tenant.id, ESLUpdateJob.reason == "ERP_SYNC_PROMOTION").all()


def test_e1_successful_batch_one_commit_jobs_items_and_parent_state(db, tenant, monkeypatch):
    store, products, devices = _world(db, tenant)
    integ = _integration(db, tenant)
    commits = {"n": 0}
    orig_commit = db.commit

    def counting_commit():
        commits["n"] += 1
        return orig_commit()
    monkeypatch.setattr(db, "commit", counting_commit)
    res = promotion_sync.sync_promotions(db, integ, _Provider([_promo(p.external_erp_id, 80.0) for p in products]))
    assert res["error"] is None and res["propagated_products"] == 4 and res["propagation_errors"] == 0
    jobs = _erp_jobs(db, tenant)
    assert len(jobs) == 4                                             # job na produkt (beze změny sémantiky)
    commits_sync = commits["n"]
    monkeypatch.setattr(db, "commit", orig_commit)
    assert commits_sync > 0
    items = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id.in_([j.id for j in jobs])).all()
    assert len(items) == 8 and {i.status for i in items} == {JobStatus.SUCCESS}
    assert {j.status for j in jobs} == {JobStatus.SUCCESS}            # rodičovský stav dle položek
    for d in devices:
        db.refresh(d)
        assert float(d.desired_price) == 80.0 and d.sync_status == SyncStatus.IN_SYNC


def test_e1_job_creation_uses_single_commit_before_dispatch(db, tenant, monkeypatch):
    store, products, devices = _world(db, tenant)
    integ = _integration(db, tenant)
    order = []
    orig_commit = db.commit
    monkeypatch.setattr(db, "commit", lambda: (order.append("commit"), orig_commit())[1])
    monkeypatch.setattr(promotion_sync, "dispatch_update_jobs", lambda db_, ids, **kw: order.append(f"dispatch:{len(ids)}"))
    real_create = promotion_sync._create_propagation_jobs

    def marked(*a, **kw):
        order.append("create_start")
        return real_create(*a, **kw)
    monkeypatch.setattr(promotion_sync, "_create_propagation_jobs", marked)
    promotion_sync.sync_promotions(db, integ, _Provider([_promo(p.external_erp_id, 80.0) for p in products]))
    tail = order[order.index("create_start"):]
    assert tail == ["create_start", "commit", "dispatch:4"]          # 4 joby, JEDEN commit, dispatch až po něm


def test_e1_one_product_failure_is_isolated_and_rolled_back(db, tenant, monkeypatch):
    store, products, devices = _world(db, tenant)
    integ = _integration(db, tenant)
    bad = {d.id for d in devices if d.assigned_product_id == products[1].id}
    real = promotion_sync.create_update_job

    def flaky(db_, *, device_ids, **kw):
        job = real(db_, device_ids=device_ids, **kw)
        if set(device_ids) & bad:
            db_.flush()
            raise RuntimeError("simulated product failure")   # po flushi -> savepoint MUSÍ vrátit job i items
        return job
    monkeypatch.setattr(promotion_sync, "create_update_job", flaky)
    since = _now()
    res = promotion_sync.sync_promotions(db, integ, _Provider([_promo(p.external_erp_id, 80.0) for p in products]))
    assert res["propagated_products"] == 3 and res["propagation_errors"] == 1
    jobs = _erp_jobs(db, tenant)
    assert len(jobs) == 3
    job_devices = {i.esl_device_id for i in db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id.in_([j.id for j in jobs]))}
    assert job_devices.isdisjoint(bad) and len(job_devices) == 6
    assert db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.esl_device_id.in_(bad),
                                             ESLUpdateJobItem.created_at >= since).count() == 0
    # promoce chybného produktu zůstává uložená (propagace je oddělená) -> drift dorovná promotion reconcile
    assert db.query(Promotion).filter(Promotion.product_id == products[1].id).count() == 1


def test_e1_dispatch_only_after_durable_commit(db, tenant, monkeypatch):
    store, products, devices = _world(db, tenant, n=2)
    integ = _integration(db, tenant)
    seen = {}

    def spy_dispatch(db_, job_ids, **kw):
        other = SessionLocal()                      # jiné spojení vidí jen COMMITnutá data
        try:
            seen["visible_jobs"] = other.query(ESLUpdateJob).filter(ESLUpdateJob.id.in_(job_ids)).count()
            seen["visible_items"] = other.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id.in_(job_ids)).count()
        finally:
            other.close()
        seen["job_ids"] = list(job_ids)
        return {"mode": "spy", "jobs": len(job_ids)}
    monkeypatch.setattr(promotion_sync, "dispatch_update_jobs", spy_dispatch)
    promotion_sync.sync_promotions(db, integ, _Provider([_promo(p.external_erp_id, 70.0) for p in products]))
    assert len(seen["job_ids"]) == 2 and seen["visible_jobs"] == 2 and seen["visible_items"] == 4


def test_e1_commit_failure_means_no_dispatch_and_no_jobs(db, tenant, monkeypatch):
    store, products, devices = _world(db, tenant, n=2)
    integ = _integration(db, tenant)
    dispatched = []
    monkeypatch.setattr(promotion_sync, "dispatch_update_jobs", lambda db_, ids, **kw: dispatched.append(ids))
    real_create = promotion_sync._create_propagation_jobs

    def create_then_break_commit(db_, *a, **kw):
        ids = real_create(db_, *a, **kw)
        orig = db_.commit

        def boom():
            db_.commit = orig
            raise RuntimeError("simulated commit failure")
        db_.commit = boom
        return ids
    monkeypatch.setattr(promotion_sync, "_create_propagation_jobs", create_then_break_commit)
    res = promotion_sync.sync_promotions(db, integ, _Provider([_promo(p.external_erp_id, 70.0) for p in products]))
    assert dispatched == []
    assert res["propagation_errors"] == 2 and res["propagated_products"] == 0
    assert _erp_jobs(db, tenant) == []


def test_e1_identical_import_creates_no_jobs(db, tenant):
    store, products, devices = _world(db, tenant, n=3)
    integ = _integration(db, tenant)
    feed = [_promo(p.external_erp_id, 80.0) for p in products]
    promotion_sync.sync_promotions(db, integ, _Provider(feed))
    before = len(_erp_jobs(db, tenant))
    res = promotion_sync.sync_promotions(db, integ, _Provider(feed))
    assert res["propagated_products"] == 0 and len(_erp_jobs(db, tenant)) == before == 3


def test_e1_manual_over_erp_over_base_and_tenant_store_isolation(db, tenant):
    _templates(db, tenant)
    s_a, s_b = _store(db, tenant), _store(db, tenant)
    p_camp, p_erp, p_base = _product(db, tenant), _product(db, tenant), _product(db, tenant)
    d_camp_a, d_camp_b = _device(db, tenant, p_camp, s_a), _device(db, tenant, p_camp, s_b)
    d_erp, d_base = _device(db, tenant, p_erp, s_a), _device(db, tenant, p_base, s_a)
    _update(db, tenant, d_camp_a, d_camp_b, d_erp, d_base)
    _campaign(db, p_camp, [s_a], "60.00")                          # MANUAL kampaň jen v prodejně A
    other = Tenant(name=f"O {uuid.uuid4().hex[:6]}", slug=f"f02b-o-{uuid.uuid4().hex[:8]}")
    db.add(other)
    db.commit()
    _templates(db, other)
    o_prod = _product(db, other, ext=p_erp.external_erp_id)        # stejný external id v cizím tenantu
    o_dev = _device(db, other, o_prod, _store(db, other))
    _update(db, other, o_dev)
    integ = _integration(db, tenant)
    promotion_sync.sync_promotions(db, integ, _Provider([_promo(p_camp.external_erp_id, 80.0), _promo(p_erp.external_erp_id, 85.0)]))
    for d in (d_camp_a, d_camp_b, d_erp, d_base, o_dev):
        db.refresh(d)
    assert float(d_camp_a.desired_price) == 60.0                    # MANUAL > ERP
    assert float(d_camp_b.desired_price) == 80.0                    # kampaň jiné prodejny neplatí -> ERP
    assert float(d_erp.desired_price) == 85.0                       # ERP > BASE
    assert float(d_base.desired_price) == 100.0                     # BASE, žádný job
    assert _jobs(db, d_base, "ERP_SYNC_PROMOTION") == 0
    assert float(o_dev.desired_price) == 100.0 and _jobs(db, o_dev, "ERP_SYNC_PROMOTION") == 0   # cizí tenant
    assert resolve_effective_pricing(db, tenant.id, s_a.id, p_camp, now=_now()).source == "CAMPAIGN"


# ===================================================================================== G4: delivery backoff
def test_g4_backoff_sequence_and_cap():
    assert [delivery_backoff_minutes(n) for n in range(0, 10)] == [0, 2, 4, 8, 16, 32, 60, 60, 60, 60]


def test_g4_register_sequence_is_deterministic_and_capped(db, tenant):
    _templates(db, tenant)
    d = _device(db, tenant, _product(db, tenant))
    t0 = datetime(2026, 10, 2, 8, 0, tzinfo=timezone.utc)
    seen = []
    for _ in range(8):
        register_delivery_exhausted(db, d, now=t0, reason="UPDATE_REJECTED")
        db.commit()
        db.refresh(d)
        seen.append(((d.delivery_retry_after - t0).total_seconds() / 60, d.delivery_failures))
    assert seen == [(2, 1), (4, 2), (8, 3), (16, 4), (32, 5), (60, 6), (60, 7), (60, 8)]


def test_g4_first_and_second_exhausted_delivery_failure_2_then_4_minutes(db, tenant, celery_eager):
    _templates(db, tenant)
    product = _product(db, tenant)
    d = _device(db, tenant, product)
    _update(db, tenant, d)
    sim = get_adapter("simulator")
    sim.set_always_fail(d.hardware_id, True)
    try:
        t = _now()
        _update(db, tenant, d)                                          # 3 pokusy -> FAILED (vyčerpáno)
        assert d.delivery_failures == 1 and d.delivery_backoff_reason == "UPDATE_REJECTED"
        assert timedelta(minutes=2) - timedelta(seconds=5) <= d.delivery_retry_after - t <= timedelta(minutes=2, seconds=30)
        t = _now()
        _update(db, tenant, d)
        assert d.delivery_failures == 2
        assert timedelta(minutes=4) - timedelta(seconds=5) <= d.delivery_retry_after - t <= timedelta(minutes=4, seconds=30)
    finally:
        sim.clear_failure_injection(d.hardware_id)


def test_g4_transient_retry_does_not_increment_until_exhausted(db, tenant, celery_eager):
    _templates(db, tenant)
    d = _device(db, tenant, _product(db, tenant))
    _update(db, tenant, d)
    sim = get_adapter("simulator")
    sim.set_fail_next_n_updates(d.hardware_id, 2)                       # 2 přechodná selhání, 3. pokus projde
    _update(db, tenant, d)
    assert d.delivery_failures == 0 and d.delivery_retry_after is None


def test_g4_campaign_reconcile_creates_no_job_during_backoff_then_exactly_one_after_expiry(db, tenant):
    _templates(db, tenant)
    store = _store(db, tenant)
    product = _product(db, tenant)
    d = _device(db, tenant, product, store)
    _update(db, tenant, d)
    _campaign(db, product, [store], "70.00")
    _set_backoff(db, d)
    for _ in range(3):
        r = reconcile_campaign_render_state(db, tenant_id=tenant.id)
        assert r["skipped_backoff"] == 1 and r["jobs_created"] == 0
    assert _jobs(db, d, "CAMPAIGN_LIFECYCLE") == 0
    d.delivery_retry_after = _now() - timedelta(seconds=1)
    db.commit()
    assert reconcile_campaign_render_state(db, tenant_id=tenant.id)["jobs_created"] == 1
    assert reconcile_campaign_render_state(db, tenant_id=tenant.id)["jobs_created"] == 0    # doručeno -> beze změny
    assert _jobs(db, d, "CAMPAIGN_LIFECYCLE") == 1


def test_g4_promotion_reconcile_creates_no_job_during_backoff(db, tenant):
    _templates(db, tenant)
    store = _store(db, tenant)
    product = _product(db, tenant)
    d = _device(db, tenant, product, store)
    _update(db, tenant, d)
    db.add(Promotion(tenant_id=tenant.id, product_id=product.id, promo_price=Decimal("80.00"), is_active=True,
                     starts_at=_now() - DAY, ends_at=_now() + DAY))
    db.commit()
    _set_backoff(db, d)
    r = reconcile_promotion_prices(db, tenant_id=tenant.id)
    assert r["skipped_backoff"] == 1 and r["jobs_created"] == 0
    assert _jobs(db, d, PROMOTION_LIFECYCLE_REASON) == 0
    d.delivery_retry_after = _now() - timedelta(seconds=1)
    db.commit()
    assert reconcile_promotion_prices(db, tenant_id=tenant.id)["jobs_created"] == 1


def test_g4_poll_auto_reconcile_creates_no_job_during_backoff(db, tenant):
    _templates(db, tenant)
    product = _product(db, tenant)
    d = _device(db, tenant, product)
    _update(db, tenant, d)
    # Zařízení drží starý OBSAH -> OUT_OF_SYNC. (8A-2B-5: samotná jiná desired_price by nestačila —
    # o synchronizaci rozhoduje otisk obsahu, ne cena.)
    d.desired_price = 123.0
    set_desired_content(d, "e" * 64, required=ConfirmationLevel.DISPLAY_CONFIRMED, now=_now())
    db.commit()
    _set_backoff(db, d, reason="UPDATE_REJECTED")
    r = _poll(db, tenant, d)
    assert d.sync_status == SyncStatus.OUT_OF_SYNC and d.status == ESLStatus.ONLINE
    assert r.get("recovery_backoff") == 1 and _jobs(db, d, "AUTO_RECONCILIATION") == 0


def test_g4_price_change_during_backoff_applies_newest_price_after_expiry(db, tenant):
    _templates(db, tenant)
    store = _store(db, tenant)
    product = _product(db, tenant)
    d = _device(db, tenant, product, store)
    _update(db, tenant, d)
    _c, item = _campaign(db, product, [store], "70.00")
    _set_backoff(db, d)
    assert reconcile_campaign_render_state(db, tenant_id=tenant.id)["skipped_backoff"] == 1
    item.promo_price = Decimal("65.00")                                 # změny během backoffu
    db.commit()
    item.promo_price = Decimal("61.00")
    db.commit()
    d.delivery_retry_after = _now() - timedelta(seconds=1)
    db.commit()
    assert reconcile_campaign_render_state(db, tenant_id=tenant.id)["jobs_created"] == 1
    db.refresh(d)
    assert float(d.desired_price) == 61.0 and float(d.actual_price) == 61.0   # nejnovější kanonický stav


def test_g4_confirmed_delivery_resets_backoff(db, tenant):
    _templates(db, tenant)
    product = _product(db, tenant)
    d = _device(db, tenant, product)
    _set_backoff(db, d, failures=3)
    product.base_price = Decimal("77.00")
    db.commit()
    _update(db, tenant, d)                                              # přijato + readback IN_SYNC
    assert d.sync_status == SyncStatus.IN_SYNC
    assert (d.delivery_failures, d.delivery_retry_after, d.delivery_backoff_reason) == (0, None, None)


def test_g4_accepted_but_unconfirmed_delivery_does_not_reset(db, tenant):
    _templates(db, tenant)
    product = _product(db, tenant)
    d = _device(db, tenant, product)
    _update(db, tenant, d)
    sim = get_adapter("simulator")
    sim.set_apply_probability(d.hardware_id, 0.0)                       # gateway příkaz přijme, obsah se nezmění
    try:
        _set_backoff(db, d, failures=2)
        product.base_price = Decimal("88.00")
        db.commit()
        _update(db, tenant, d)
        assert d.sync_status == SyncStatus.OUT_OF_SYNC and d.delivery_failures == 2   # přijetí != potvrzení
    finally:
        sim.set_apply_probability(d.hardware_id, 1.0)
        sim.clear_failure_injection(d.hardware_id)


def test_g4_offline_to_online_allows_immediate_sync(db, tenant, celery_eager):
    _templates(db, tenant)
    product = _product(db, tenant)
    d = _device(db, tenant, product)
    _update(db, tenant, d)
    sim = get_adapter("simulator")
    sim.set_online(d.hardware_id, False)
    product.base_price = Decimal("66.00")
    db.commit()
    _update(db, tenant, d)                                              # DEVICE_OFFLINE x3 -> backoff
    assert d.delivery_failures == 1 and d.delivery_backoff_reason == "DEVICE_OFFLINE"
    sim.set_online(d.hardware_id, True)                                 # návrat online MEZI polly
    r = _poll(db, tenant, d)
    assert r.get("recovery_backoff") is None
    assert _jobs(db, d, "AUTO_RECONCILIATION") == 1 and d.sync_status == SyncStatus.IN_SYNC
    assert float(d.actual_price) == 66.0 and d.delivery_failures == 0 and d.delivery_retry_after is None


def test_g4_offline_incident_resolution_resets_backoff(db, tenant):
    _templates(db, tenant)
    d = _device(db, tenant, _product(db, tenant))
    _update(db, tenant, d)
    sim = get_adapter("simulator")
    sim.set_online(d.hardware_id, False)
    _poll(db, tenant, d)                                                # ESL_OFFLINE incident
    _set_backoff(db, d, reason="UPDATE_REJECTED")                       # i jiná příčina: návrat online ruší
    sim.set_online(d.hardware_id, True)
    _poll(db, tenant, d)
    assert d.delivery_failures == 0 and d.delivery_retry_after is None


def test_g4_rejecting_reachable_device_is_not_reset_by_poll(db, tenant):
    _templates(db, tenant)
    d = _device(db, tenant, _product(db, tenant))
    _update(db, tenant, d)
    _set_backoff(db, d, reason="UPDATE_REJECTED")
    _poll(db, tenant, d)                                                # dosažitelné + cenový readback IN_SYNC
    assert d.delivery_failures == 1 and d.delivery_retry_after is not None


def test_g4_manual_update_bypasses_backoff(db, tenant):
    _templates(db, tenant)
    product = _product(db, tenant)
    d = _device(db, tenant, product)
    _set_backoff(db, d)
    product.base_price = Decimal("71.00")
    db.commit()
    _update(db, tenant, d, reason="MANUAL")
    assert _jobs(db, d, "MANUAL") == 1 and float(d.actual_price) == 71.0 and d.delivery_failures == 0


def test_g4_retry_of_existing_item_is_not_blocked(db, tenant):
    _templates(db, tenant)
    product = _product(db, tenant)
    d = _device(db, tenant, product)
    job = create_update_job(db, tenant_id=tenant.id, device_ids=[d.id], requested_by=None, reason="CAMPAIGN_LIFECYCLE")
    item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).one()
    item.status, item.attempts = JobStatus.RETRYING, 1
    db.commit()
    _set_backoff(db, d)
    process_job_item(db, job, item)
    db.refresh(item)
    assert item.status == JobStatus.SUCCESS and item.attempts == 2


def test_g4_sweeper_is_not_blocked(db, tenant, monkeypatch):
    _templates(db, tenant)
    d = _device(db, tenant, _product(db, tenant))
    job = create_update_job(db, tenant_id=tenant.id, device_ids=[d.id], requested_by=None, reason="CAMPAIGN_LIFECYCLE")
    item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).one()
    item.status, item.attempts = JobStatus.RETRYING, 1
    item.next_retry_at = _now() - timedelta(hours=1)                    # stale (ztracená retry zpráva)
    db.commit()
    _set_backoff(db, d)
    scheduled = []
    import app.worker as worker
    monkeypatch.setattr(worker, "schedule_item_retry", lambda *a, **k: scheduled.append(a))
    r = recover_stale_retrying_items(db)
    assert r["items_recovered"] >= 1 and any(a[1] == item.id for a in scheduled)


def test_g4_tenant_and_store_isolation(db, tenant):
    _templates(db, tenant)
    store = _store(db, tenant)
    product = _product(db, tenant)
    d_backoff, d_free = _device(db, tenant, product, store), _device(db, tenant, product, store)
    _update(db, tenant, d_backoff, d_free)
    other = Tenant(name=f"O {uuid.uuid4().hex[:6]}", slug=f"f02b-iso-{uuid.uuid4().hex[:8]}")
    db.add(other)
    db.commit()
    _templates(db, other)
    o_store = _store(db, other)
    o_prod = _product(db, other)
    o_dev = _device(db, other, o_prod, o_store)
    _update(db, other, o_dev)
    _campaign(db, product, [store], "70.00")
    _campaign(db, o_prod, [o_store], "70.00")
    _set_backoff(db, d_backoff)
    r1 = reconcile_campaign_render_state(db, tenant_id=tenant.id)
    r2 = reconcile_campaign_render_state(db, tenant_id=other.id)
    assert r1["skipped_backoff"] == 1 and r2["skipped_backoff"] == 0
    assert _jobs(db, d_backoff, "CAMPAIGN_LIFECYCLE") == 0
    assert _jobs(db, d_free, "CAMPAIGN_LIFECYCLE") == 1 and _jobs(db, o_dev, "CAMPAIGN_LIFECYCLE") == 1


def test_g4_concurrent_registrations_do_not_lose_updates(db, tenant):
    _templates(db, tenant)
    d = _device(db, tenant, _product(db, tenant))
    barrier = threading.Barrier(4)
    errors = []

    def worker():
        s = SessionLocal()
        try:
            dev = s.get(ESLDevice, d.id)                                  # všechny načtou failures=0 (stale)
            barrier.wait()
            register_delivery_exhausted(s, dev, now=_now(), reason="UPDATE_REJECTED")
            s.commit()
        except Exception as e:  # noqa: BLE001
            errors.append(e)
        finally:
            s.close()
    ts = [threading.Thread(target=worker) for _ in range(4)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    db.expire_all()
    assert errors == [] and db.get(ESLDevice, d.id).delivery_failures == 4


def test_g4_backoff_survives_restart_new_session(db, tenant):
    _templates(db, tenant)
    store = _store(db, tenant)
    product = _product(db, tenant)
    d = _device(db, tenant, product, store)
    _update(db, tenant, d)
    _campaign(db, product, [store], "70.00")
    register_delivery_exhausted(db, d, now=_now(), reason="DEVICE_OFFLINE")
    db.commit()
    fresh = SessionLocal()                                               # "restart": nová session, stav jen z DB
    try:
        dev = fresh.get(ESLDevice, d.id)
        assert dev.delivery_failures == 1 and dev.delivery_retry_after > _now()
        r = reconcile_campaign_render_state(fresh, tenant_id=tenant.id)
        assert r["skipped_backoff"] == 1 and r["jobs_created"] == 0
    finally:
        fresh.close()


def test_g4_migration_defaults_existing_devices_eligible(db, tenant):
    d = _device(db, tenant, _product(db, tenant))
    assert d.delivery_failures == 0 and d.delivery_retry_after is None and d.delivery_backoff_reason is None
    assert db.query(func.count(ESLDevice.id)).filter(ESLDevice.delivery_failures.is_(None)).scalar() == 0
    assert svc.delivery_backoff_active(d, _now()) is False
