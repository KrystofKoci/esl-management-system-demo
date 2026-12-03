"""
PERF-3-FIX-01: `reconcile_promotion_prices` počítá cíl kanonickým resolverem (MANUAL kampaň > ERP > BASE)
pro (produkt, prodejna) — stejná hodnota, jakou `process_job_item` zapíše do `desired_price`.

Dřív cíl = jen ERP promoce/base: zařízení s aktivní kampaní (správně na ceně kampaně) vypadalo jako drift
a dostávalo nový PROMOTION_LIFECYCLE job KAŽDOU minutu (PERF-3, perf-results/perf3-churn-repro.log).

Scénáře: 1 MANUAL přes ERP · 2 MANUAL přes BASE · 3 jen ERP · 4 jen BASE · 5 změna kampaně ·
6 konec kampaně · 7 opakovaný reconcile (více zařízení/prodejen, AUTO i FIXED) · 8 nedokončená
aktualizace · 9 tenant/store izolace · + počet SQL nezávislý na počtu cenovek.
"""
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from sqlalchemy import event

from app.adapters.esl.registry import get_adapter
from app.models.campaign import CampaignStatus, PromotionCampaign, PromotionCampaignItem, PromotionCampaignStore
from app.models.esl import ESLDevice, ESLStatus, ESLTemplate, ESLTemplateVersion, ESLUpdateJob, JobStatus, TemplateRole
from app.models.product import Product, Promotion
from app.models.store import Store
from app.models.tenant import Tenant
from app.services.esl_update_service import (
    PROMOTION_LIFECYCLE_REASON, create_update_job, process_update_job, reconcile_promotion_prices,
)
from app.services.pricing_service import resolve_effective_pricing

DAY = timedelta(days=1)


def _now():
    return datetime.now(timezone.utc)


def _templates(db, tenant):
    out = {}
    for role in (TemplateRole.BASIC, TemplateRole.PROMO):
        t = ESLTemplate(tenant_id=tenant.id, name=f"FIX01 {role.value} {uuid.uuid4().hex[:6]}",
                        display_width=296, display_height=128, role=role)
        db.add(t)
        db.commit()
        db.add(ESLTemplateVersion(tenant_id=tenant.id, template_id=t.id, version=1, is_published=True, elements=[
            {"type": "TEXT", "x": 5, "y": 30, "width": 250, "height": 40, "font": "default", "size": 20,
             "alignment": "left", "data_binding": "PRICE", "visibility_condition": None, "static_text": None}]))
        db.commit()
        out[role] = t
    return out


def _store(db, tenant, name="S"):
    s = Store(tenant_id=tenant.id, name=f"{name} {uuid.uuid4().hex[:4]}", city="Praha")
    db.add(s)
    db.commit()
    db.refresh(s)
    return s


def _product(db, tenant, base="100.00"):
    p = Product(tenant_id=tenant.id, name=f"FIX01 {uuid.uuid4().hex[:6]}", base_price=Decimal(base), currency="CZK")
    db.add(p)
    db.commit()
    db.refresh(p)
    return p


def _promo(db, product, price="80.00", *, active=True, expired=False):
    now = _now()
    row = Promotion(tenant_id=product.tenant_id, product_id=product.id, promo_price=Decimal(price), is_active=active,
                    starts_at=now - 2 * DAY, ends_at=(now - DAY) if expired else (now + DAY))
    db.add(row)
    db.commit()
    return row


def _campaign(db, product, stores, price, *, starts=None, ends=None):
    now = _now()
    c = PromotionCampaign(tenant_id=product.tenant_id, name=f"FIX01 {uuid.uuid4().hex[:6]}",
                          status=CampaignStatus.SCHEDULED.value, starts_at=starts or now - DAY, ends_at=ends or now + DAY,
                          background="YELLOW")
    db.add(c)
    db.commit()
    for s in stores:
        db.add(PromotionCampaignStore(tenant_id=product.tenant_id, campaign_id=c.id, store_id=s.id))
    item = PromotionCampaignItem(tenant_id=product.tenant_id, campaign_id=c.id, product_id=product.id,
                                 promo_price=Decimal(price))
    db.add(item)
    db.commit()
    db.refresh(c)
    db.refresh(item)
    return c, item


def _device(db, tenant, product, store, template=None):
    hw = f"FIX01-{uuid.uuid4().hex[:8]}"
    d = ESLDevice(tenant_id=tenant.id, hardware_id=hw, adapter_type="simulator", display_width=296, display_height=128,
                  display_colors=[], store_id=store.id if store else None, assigned_product_id=product.id,
                  assigned_template_id=template.id if template else None, status=ESLStatus.UNKNOWN)
    db.add(d)
    db.commit()
    db.refresh(d)
    get_adapter("simulator").connect(hw, {})
    return d


def _settle(db, tenant, *devices):
    """Standardní update (stejná cesta jako každý job) -> desired_price = kanonická cena."""
    job = create_update_job(db, tenant_id=tenant.id, device_ids=[d.id for d in devices], requested_by=None, reason="TEST")
    process_update_job(db, job)
    for d in devices:
        db.refresh(d)


def _run(db, tenant=None):
    return reconcile_promotion_prices(db, tenant_id=tenant.id if tenant else None)


def _lifecycle_jobs(db, tenant):
    return db.query(ESLUpdateJob).filter(ESLUpdateJob.tenant_id == tenant.id,
                                         ESLUpdateJob.reason == PROMOTION_LIFECYCLE_REASON).count()


def _canonical(db, device):
    product = db.get(Product, device.assigned_product_id)
    return resolve_effective_pricing(db, device.tenant_id, device.store_id, product, now=_now())


def _assert_stable(db, tenant, runs=3):
    for _ in range(runs):
        before = _lifecycle_jobs(db, tenant)
        r = _run(db, tenant)
        assert r["jobs_created"] == 0 and r["devices_drifted"] == 0, r
        assert _lifecycle_jobs(db, tenant) == before


# --- 1 MANUAL přes ERP -------------------------------------------------------------------------

def test_manual_campaign_over_active_erp_promotion_is_not_reupdated(db, tenant):
    _templates(db, tenant)
    store, product = _store(db, tenant), _product(db, tenant)
    _promo(db, product, "80.00")
    _campaign(db, product, [store], "70.00")
    d = _device(db, tenant, product, store)
    _settle(db, tenant, d)
    assert float(d.desired_price) == 70.0 and _canonical(db, d).source == "CAMPAIGN"
    _assert_stable(db, tenant)  # dřív: nový job při každém běhu


# --- 2 MANUAL přes BASE (produkt má jen neaktivní/prošlou ERP promoci) -----------------------------

def test_manual_campaign_over_base_with_inactive_promotion_history_is_not_reupdated(db, tenant):
    _templates(db, tenant)
    store, product = _store(db, tenant), _product(db, tenant)
    _promo(db, product, "80.00", expired=True)
    _promo(db, product, "60.00", active=False)
    _campaign(db, product, [store], "75.00")
    d = _device(db, tenant, product, store)
    _settle(db, tenant, d)
    assert float(d.desired_price) == 75.0 and _canonical(db, d).source == "CAMPAIGN"
    _assert_stable(db, tenant)


# --- 3 jen ERP / 4 jen BASE (beze změny chování) -------------------------------------------------

def test_erp_promotion_only_reaches_promo_price_once_then_stable(db, tenant):
    _templates(db, tenant)
    store, product = _store(db, tenant), _product(db, tenant)
    d = _device(db, tenant, product, store)
    _settle(db, tenant, d)
    assert float(d.desired_price) == 100.0
    _promo(db, product, "80.00")
    r = _run(db, tenant)
    assert r["jobs_created"] == 1
    db.refresh(d)
    assert float(d.desired_price) == 80.0 and _canonical(db, d).source == "ERP_PROMOTION"
    _assert_stable(db, tenant)


def test_base_only_after_promotion_expiry_returns_to_base_once_then_stable(db, tenant):
    _templates(db, tenant)
    store, product = _store(db, tenant), _product(db, tenant)
    promo = _promo(db, product, "80.00")
    d = _device(db, tenant, product, store)
    _settle(db, tenant, d)
    assert float(d.desired_price) == 80.0
    promo.ends_at = _now() - timedelta(minutes=1)
    db.commit()
    assert _run(db, tenant)["jobs_created"] == 1
    db.refresh(d)
    assert float(d.desired_price) == 100.0 and _canonical(db, d).source == "BASE"
    _assert_stable(db, tenant)


# --- 5 změna kampaně / 6 konec kampaně (skutečná změna MUSÍ vytvořit update) ----------------------

def test_campaign_price_change_creates_exactly_one_update(db, tenant):
    _templates(db, tenant)
    store, product = _store(db, tenant), _product(db, tenant)
    _promo(db, product, "80.00")
    _c, item = _campaign(db, product, [store], "70.00")
    d = _device(db, tenant, product, store)
    _settle(db, tenant, d)
    item.promo_price = Decimal("65.00")
    db.commit()
    assert _run(db, tenant)["jobs_created"] == 1
    db.refresh(d)
    assert float(d.desired_price) == 65.0
    _assert_stable(db, tenant)


def test_campaign_end_returns_device_to_erp_promotion_once(db, tenant):
    _templates(db, tenant)
    store, product = _store(db, tenant), _product(db, tenant)
    _promo(db, product, "80.00")
    campaign, _item = _campaign(db, product, [store], "70.00")
    d = _device(db, tenant, product, store)
    _settle(db, tenant, d)
    assert float(d.desired_price) == 70.0
    campaign.ends_at = _now() - timedelta(seconds=1)
    db.commit()
    assert _run(db, tenant)["jobs_created"] == 1
    db.refresh(d)
    assert float(d.desired_price) == 80.0 and _canonical(db, d).source == "ERP_PROMOTION"
    _assert_stable(db, tenant)


# --- 7 opakovaný reconcile: více prodejen, AUTO i FIXED, smíšené zdroje --------------------------

def test_repeated_reconcile_mixed_sources_and_template_modes_creates_no_extra_jobs(db, tenant):
    templates = _templates(db, tenant)
    store_a, store_b = _store(db, tenant, "A"), _store(db, tenant, "B")
    product = _product(db, tenant)
    _promo(db, product, "80.00")
    _campaign(db, product, [store_a], "70.00")             # kampaň jen v prodejně A
    devices = [_device(db, tenant, product, store_a), _device(db, tenant, product, store_a, templates[TemplateRole.PROMO]),
               _device(db, tenant, product, store_b), _device(db, tenant, product, store_b, templates[TemplateRole.BASIC]),
               _device(db, tenant, product, None)]          # bez prodejny -> nikdy kampaň
    _settle(db, tenant, *devices)
    assert [float(d.desired_price) for d in devices] == [70.0, 70.0, 80.0, 80.0, 80.0]
    _assert_stable(db, tenant, runs=3)


# --- 8 nedokončená aktualizace ----------------------------------------------------------------------

def test_pending_update_is_not_duplicated_and_drift_is_handled_after_it_finishes(db, tenant):
    _templates(db, tenant)
    store, product = _store(db, tenant), _product(db, tenant)
    d = _device(db, tenant, product, store)
    _settle(db, tenant, d)
    _promo(db, product, "80.00")
    pending = create_update_job(db, tenant_id=tenant.id, device_ids=[d.id], requested_by=None, reason="MANUAL")
    r = _run(db, tenant)
    assert r["jobs_created"] == 0 and r["skipped_pending"] == 1
    process_update_job(db, pending)                      # nedokončená aktualizace doběhne -> kanonická cena
    db.refresh(d)
    assert float(d.desired_price) == 80.0
    _assert_stable(db, tenant)
    assert db.get(ESLUpdateJob, pending.id).status == JobStatus.SUCCESS


# --- 9 tenant / store izolace ------------------------------------------------------------------------

def test_campaign_of_other_store_and_other_tenant_never_leaks(db, tenant):
    _templates(db, tenant)
    store_a, store_b = _store(db, tenant, "A"), _store(db, tenant, "B")
    product = _product(db, tenant)
    _promo(db, product, "80.00")
    _campaign(db, product, [store_a], "70.00")
    d_b = _device(db, tenant, product, store_b)
    other = Tenant(name=f"Other {uuid.uuid4().hex[:6]}", slug=f"fix01-other-{uuid.uuid4().hex[:8]}")
    db.add(other)
    db.commit()
    _templates(db, other)
    o_store, o_product = _store(db, other), _product(db, other, "50.00")
    _promo(db, o_product, "45.00")
    _campaign(db, o_product, [o_store], "40.00")
    o_dev = _device(db, other, o_product, o_store)
    _settle(db, tenant, d_b)
    _settle(db, other, o_dev)
    assert float(d_b.desired_price) == 80.0      # kampaň prodejny A neplatí pro prodejnu B
    assert float(o_dev.desired_price) == 40.0    # kampaň jiného tenantu jen u něj
    # Produkční volání bez tenant_id (všichni tenanti). Sdílená testovací DB obsahuje i data jiných testů,
    # proto se počítají joby jen těchto dvou tenantů (globální `jobs_created` by zahrnul cizí zbytky).
    for _ in range(3):
        _run(db)
        assert (_lifecycle_jobs(db, tenant), _lifecycle_jobs(db, other)) == (0, 0)
    o_product.base_price = Decimal("30.00")      # kampaň 40 ani promo 45 už nejsou sleva -> BASE 30
    db.commit()
    assert _run(db, tenant)["jobs_created"] == 0                # běh omezený na tenant nesahá na cizí zařízení
    db.refresh(o_dev)
    assert float(o_dev.desired_price) == 40.0
    _run(db)                                                    # skutečná změna u druhého tenantu
    assert (_lifecycle_jobs(db, tenant), _lifecycle_jobs(db, other)) == (0, 1)
    db.refresh(o_dev)
    assert float(o_dev.desired_price) == 30.0 and _canonical(db, o_dev).source == "BASE"
    jobs = db.query(ESLUpdateJob).filter(ESLUpdateJob.reason == PROMOTION_LIFECYCLE_REASON,
                                         ESLUpdateJob.tenant_id.in_([tenant.id, other.id])).all()
    assert {j.tenant_id for j in jobs} == {other.id}


# --- SQL: počet dotazů nezávislý na počtu cenovek (kampaně z hromadného prefetchu) --------------------

def _count_statements(db, fn):
    n = {"n": 0}
    bind = db.get_bind()

    def cb(*_a, **_k):
        n["n"] += 1
    event.listen(bind, "before_cursor_execute", cb)
    try:
        fn()
    finally:
        event.remove(bind, "before_cursor_execute", cb)
    return n["n"]


def test_statement_count_does_not_grow_with_number_of_tags(db, tenant):
    _templates(db, tenant)
    store = _store(db, tenant)
    product = _product(db, tenant)
    _promo(db, product, "80.00")
    _campaign(db, product, [store], "70.00")
    first = [_device(db, tenant, product, store)]
    _settle(db, tenant, *first)
    one = _count_statements(db, lambda: _run(db, tenant))
    more = [_device(db, tenant, product, store) for _ in range(9)]
    _settle(db, tenant, *more)
    ten = _count_statements(db, lambda: _run(db, tenant))
    assert one == ten, (one, ten)
