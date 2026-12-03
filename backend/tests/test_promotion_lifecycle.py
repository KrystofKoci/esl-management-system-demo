"""
PROMO-2: automatický promotion lifecycle (esl_update_service.reconcile_promotion_prices +
Celery task app.worker.reconcile_promotion_prices).

A start · B konec (kritické) · C budoucí · D už správná promo · E už správná base ·
F is_active=False · G změna promo_price · H jiný tenant · I překryv (výsledek resolveru) ·
J pending · K running · L opakované spuštění · M více zařízení · N bez produktu ·
O base_price <= 0 · + oddělený test "job vznikne" vs "job se zpracuje", beat/task wiring.

Časové hranice se simulují posunem oken promoce vůči SKUTEČNÉMU "teď" (job používá
get_active_promotion s reálným časem), ne mockováním hodin.
"""
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from celery.schedules import crontab

from app import worker
from app.adapters.esl.registry import get_adapter
from app.models.audit import AuditAction, AuditLog
from app.models.esl import (
    ESLDevice, ESLRender, ESLStatus, ESLTemplate, ESLTemplateVersion, ESLUpdateJob, ESLUpdateJobItem, JobStatus,
)
from app.models.product import Product, Promotion
from app.models.tenant import Tenant
from app.services import esl_update_service
from app.services.esl_update_service import (
    PROMOTION_LIFECYCLE_REASON, create_update_job, process_update_job, reconcile_promotion_prices,
)
from app.services.promotion_service import get_active_promotion

HOUR = timedelta(hours=1)


def _now():
    return datetime.now(timezone.utc)


def _product(db, tenant, base="100.00", name="Produkt"):
    p = Product(tenant_id=tenant.id, name=name, base_price=Decimal(base), currency="CZK")
    db.add(p)
    db.commit()
    db.refresh(p)
    return p


def _promo(db, tenant_id, product, price="80.00", starts=None, ends=None, active=True):
    now = _now()
    row = Promotion(
        tenant_id=tenant_id, product_id=product.id, promo_price=Decimal(price),
        starts_at=starts or now - HOUR, ends_at=ends or now + HOUR, is_active=active,
    )
    db.add(row)
    db.commit()
    db.refresh(row)
    return row


def _template(db, tenant):
    t = ESLTemplate(tenant_id=tenant.id, name=f"Life T {uuid.uuid4().hex[:6]}", display_width=296, display_height=128)
    db.add(t)
    db.commit()
    db.refresh(t)
    db.add(ESLTemplateVersion(
        tenant_id=tenant.id, template_id=t.id, version=1, is_published=True,
        elements=[
            {"type": "PRICE", "x": 5, "y": 40, "width": 200, "height": 30, "font": "default", "size": 18,
             "alignment": "left", "data_binding": "PRICE", "visibility_condition": None, "static_text": None},
            {"type": "TEXT", "x": 5, "y": 5, "width": 60, "height": 20, "font": "default", "size": 14,
             "alignment": "left", "data_binding": None, "visibility_condition": "promotion.exists", "static_text": "AKCE"},
        ],
    ))
    db.commit()
    return t


def _device(db, tenant, product, template=None):
    template = template or _template(db, tenant)
    hw = f"LIFE-{uuid.uuid4().hex[:8]}"
    d = ESLDevice(
        tenant_id=tenant.id, hardware_id=hw, adapter_type="simulator", display_width=296, display_height=128,
        assigned_product_id=product.id if product else None, assigned_template_id=template.id, status=ESLStatus.UNKNOWN,
    )
    db.add(d)
    db.commit()
    db.refresh(d)
    get_adapter("simulator").connect(hw, {})
    return d


def _first_update(db, tenant, device):
    job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=None, reason="TEST")
    process_update_job(db, job)
    db.refresh(device)
    return device


def _texts(db, device):
    render = db.query(ESLRender).filter(ESLRender.esl_device_id == device.id).order_by(ESLRender.created_at.desc()).first()
    return [e["text"] for e in render.rendered_data["elements"]], render


def _lifecycle_jobs(db, tenant):
    return db.query(ESLUpdateJob).filter(
        ESLUpdateJob.tenant_id == tenant.id, ESLUpdateJob.reason == PROMOTION_LIFECYCLE_REASON
    ).count()


def _run(db, tenant, **kw):
    return reconcile_promotion_prices(db, tenant_id=tenant.id, **kw)


def _other_tenant(db):
    t = Tenant(name=f"Other {uuid.uuid4().hex[:6]}", slug=f"life-other-{uuid.uuid4().hex[:8]}")
    db.add(t)
    db.commit()
    db.refresh(t)
    return t


def _pending_manual_job(db, tenant, device, status=JobStatus.QUEUED):
    job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=None, reason="MANUAL")
    if status != JobStatus.QUEUED:
        job.status = status
        for item in db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).all():
            item.status = status
        db.commit()
    return job


# --- A: start promoce -----------------------------------------------------------------------

def test_promotion_start_moves_device_from_base_to_promo_through_standard_update(db, tenant):
    p = _product(db, tenant, base="100.00")
    device = _first_update(db, tenant, _device(db, tenant, p))
    assert device.desired_price == 100.0 and "AKCE" not in _texts(db, device)[0]
    promo = _promo(db, tenant.id, p, price="80.00")            # promoce právě začala

    result = _run(db, tenant)

    db.refresh(device)
    texts, render = _texts(db, device)
    assert (result["jobs_created"], result["devices_updated"]) == (1, 1)
    assert device.desired_price == 80.0
    assert "AKCE" in texts and "80.00 CZK" in texts
    assert render.rendered_data["promotion_id"] == str(promo.id)
    job = db.query(ESLUpdateJob).filter(ESLUpdateJob.tenant_id == tenant.id, ESLUpdateJob.reason == PROMOTION_LIFECYCLE_REASON).one()
    assert [i.status for i in db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id)] == [JobStatus.SUCCESS]
    audit = db.query(AuditLog).filter(AuditLog.tenant_id == tenant.id, AuditLog.source == PROMOTION_LIFECYCLE_REASON).all()
    assert {a.action for a in audit} == {AuditAction.ESL_UPDATE_REQUESTED, AuditAction.ESL_UPDATE_SUCCEEDED}
    requested = next(a for a in audit if a.action == AuditAction.ESL_UPDATE_REQUESTED)
    assert requested.details["previous_desired_price"] == 100.0 and requested.details["target_price"] == 80.0
    assert requested.details["promotion_id"] == str(promo.id)


# --- B: konec promoce (kritické) ------------------------------------------------------------

def test_promotion_end_returns_device_to_base_price_and_render_drops_promo_elements(db, tenant):
    p = _product(db, tenant, base="100.00")
    promo = _promo(db, tenant.id, p, price="80.00")
    device = _first_update(db, tenant, _device(db, tenant, p))
    texts, _ = _texts(db, device)
    assert device.desired_price == 80.0 and "AKCE" in texts

    promo.ends_at = _now() - timedelta(minutes=1)              # promoce skončila
    db.commit()
    result = _run(db, tenant)

    db.refresh(device)
    texts, render = _texts(db, device)
    assert (result["jobs_created"], result["devices_updated"]) == (1, 1)
    assert device.desired_price == 100.0
    assert "AKCE" not in texts and "100.00 CZK" in texts and "80.00 CZK" not in texts
    assert render.rendered_data["promotion_id"] is None


# --- C/D/E: žádná změna -> žádný job --------------------------------------------------------------

def test_future_promotion_creates_no_job(db, tenant):
    p = _product(db, tenant)
    device = _first_update(db, tenant, _device(db, tenant, p))
    _promo(db, tenant.id, p, starts=_now() + HOUR, ends=_now() + 2 * HOUR)

    result = _run(db, tenant)

    assert result["jobs_created"] == 0 and _lifecycle_jobs(db, tenant) == 0
    db.refresh(device)
    assert device.desired_price == 100.0


def test_device_already_on_correct_promo_price_gets_no_job(db, tenant):
    p = _product(db, tenant)
    _promo(db, tenant.id, p, price="80.00")
    device = _first_update(db, tenant, _device(db, tenant, p))
    assert device.desired_price == 80.0

    result = _run(db, tenant)

    assert result["jobs_created"] == 0 and result["devices_drifted"] == 0 and _lifecycle_jobs(db, tenant) == 0


def test_device_already_on_correct_base_price_gets_no_job(db, tenant):
    p = _product(db, tenant)
    _promo(db, tenant.id, p, starts=_now() - 3 * HOUR, ends=_now() - HOUR)       # dávno skončila
    device = _first_update(db, tenant, _device(db, tenant, p))
    assert device.desired_price == 100.0

    result = _run(db, tenant)

    assert result["jobs_created"] == 0 and result["devices_drifted"] == 0 and _lifecycle_jobs(db, tenant) == 0


def test_promotion_not_lower_than_base_is_no_drift(db, tenant):
    p = _product(db, tenant, base="100.00")
    _promo(db, tenant.id, p, price="120.00")
    device = _first_update(db, tenant, _device(db, tenant, p))

    result = _run(db, tenant)

    assert result["jobs_created"] == 0
    db.refresh(device)
    assert device.desired_price == 100.0


# --- F: deaktivace ------------------------------------------------------------------------------------

def test_deactivated_promotion_returns_device_to_base_price(db, tenant):
    p = _product(db, tenant)
    promo = _promo(db, tenant.id, p, price="80.00")
    device = _first_update(db, tenant, _device(db, tenant, p))
    assert device.desired_price == 80.0

    promo.is_active = False                                        # v platném okně, ale deaktivovaná
    db.commit()
    _run(db, tenant)

    db.refresh(device)
    texts, _ = _texts(db, device)
    assert device.desired_price == 100.0 and "AKCE" not in texts


def test_inactive_promotion_in_valid_window_is_never_applied(db, tenant):
    p = _product(db, tenant)
    device = _first_update(db, tenant, _device(db, tenant, p))
    _promo(db, tenant.id, p, active=False)

    result = _run(db, tenant)

    assert result["jobs_created"] == 0
    db.refresh(device)
    assert device.desired_price == 100.0


# --- G: změna promo_price -------------------------------------------------------------------------------

def test_changed_promo_price_moves_device_to_new_promo_price(db, tenant):
    p = _product(db, tenant)
    promo = _promo(db, tenant.id, p, price="80.00")
    device = _first_update(db, tenant, _device(db, tenant, p))
    assert device.desired_price == 80.0

    promo.promo_price = Decimal("70.00")
    db.commit()
    result = _run(db, tenant)

    db.refresh(device)
    texts, _ = _texts(db, device)
    assert result["jobs_created"] == 1
    assert device.desired_price == 70.0 and "70.00 CZK" in texts


# --- H: tenant isolation --------------------------------------------------------------------------------------

def test_promotion_row_of_other_tenant_is_ignored(db, tenant):
    other = _other_tenant(db)
    p = _product(db, tenant)
    device = _first_update(db, tenant, _device(db, tenant, p))
    _promo(db, other.id, p, price="10.00")                         # cizí tenant, produkt tohoto tenantu

    result = _run(db, tenant)

    assert result["jobs_created"] == 0 and result["devices_checked"] == 0
    db.refresh(device)
    assert device.desired_price == 100.0


def test_lifecycle_of_one_tenant_never_touches_devices_of_another(db, tenant):
    other = _other_tenant(db)
    mine, theirs = _product(db, tenant), _product(db, other)
    my_device = _first_update(db, tenant, _device(db, tenant, mine))
    their_device = _first_update(db, other, _device(db, other, theirs))
    _promo(db, tenant.id, mine, price="80.00")
    _promo(db, other.id, theirs, price="60.00")

    _run(db, tenant)                                               # jen můj tenant

    db.refresh(my_device)
    db.refresh(their_device)
    assert my_device.desired_price == 80.0
    assert their_device.desired_price == 100.0                     # cizí tenant nedotčen


def test_inactive_tenant_is_skipped(db, tenant):
    p = _product(db, tenant)
    device = _first_update(db, tenant, _device(db, tenant, p))
    _promo(db, tenant.id, p)
    tenant.is_active = False
    db.commit()

    result = _run(db, tenant)

    assert result["devices_checked"] == 0
    db.refresh(device)
    assert device.desired_price == 100.0


# --- I: překryv = výsledek centrálního resolveru ------------------------------------------------------------------

def test_overlapping_promotions_use_central_resolver_result(db, tenant):
    p = _product(db, tenant)
    _promo(db, tenant.id, p, price="60.00", starts=_now() - 2 * HOUR)
    _promo(db, tenant.id, p, price="85.00", starts=_now() - HOUR)      # nejnovější starts_at vyhrává
    device = _first_update(db, tenant, _device(db, tenant, p))
    db.refresh(device)
    device.desired_price = 100.0                                        # simulace driftu
    db.commit()

    _run(db, tenant)

    db.refresh(device)
    expected = float(get_active_promotion(db, tenant.id, p).promo_price)
    assert expected == 85.0 and device.desired_price == expected


# --- J/K: rozdělaný update -> žádná duplicita -------------------------------------------------------------------------

@pytest.mark.parametrize("status", [JobStatus.QUEUED, JobStatus.PROCESSING, JobStatus.RETRYING])
def test_device_with_pending_or_running_update_is_not_duplicated(db, tenant, status):
    p = _product(db, tenant)
    device = _first_update(db, tenant, _device(db, tenant, p))
    _promo(db, tenant.id, p, price="80.00")                            # drift existuje
    manual = _pending_manual_job(db, tenant, device, status)

    result = _run(db, tenant)

    assert (result["jobs_created"], result["skipped_pending"]) == (0, 1)
    assert _lifecycle_jobs(db, tenant) == 0
    db.refresh(device)
    assert device.desired_price == 100.0                               # čeká se na rozdělaný job
    assert db.query(ESLUpdateJob).filter(ESLUpdateJob.id == manual.id).one().status == status


def test_finished_update_does_not_block_lifecycle(db, tenant):
    p = _product(db, tenant)
    device = _first_update(db, tenant, _device(db, tenant, p))          # job je SUCCESS, ne pending
    _promo(db, tenant.id, p, price="80.00")

    assert _run(db, tenant)["jobs_created"] == 1


# --- L: idempotence ------------------------------------------------------------------------------------------------------

def test_repeated_runs_are_idempotent(db, tenant):
    p = _product(db, tenant)
    device = _first_update(db, tenant, _device(db, tenant, p))
    _promo(db, tenant.id, p, price="80.00")

    first = _run(db, tenant)
    second = _run(db, tenant)
    third = _run(db, tenant)

    assert first["jobs_created"] == 1 and second["jobs_created"] == 0 and third["jobs_created"] == 0
    assert _lifecycle_jobs(db, tenant) == 1
    db.refresh(device)
    assert device.desired_price == 80.0


# --- M: více zařízení stejného produktu ---------------------------------------------------------------------------------------

def test_multiple_devices_of_same_product_get_one_job_without_duplicates(db, tenant):
    p = _product(db, tenant)
    template = _template(db, tenant)
    d1, d2, d3 = (_first_update(db, tenant, _device(db, tenant, p, template)) for _ in range(3))
    _promo(db, tenant.id, p, price="80.00")
    _pending_manual_job(db, tenant, d3)                                 # d3 má rozdělaný update

    result = _run(db, tenant)

    assert (result["jobs_created"], result["devices_updated"], result["skipped_pending"]) == (1, 2, 1)
    for d in (d1, d2, d3):
        db.refresh(d)
    assert (d1.desired_price, d2.desired_price, d3.desired_price) == (80.0, 80.0, 100.0)
    job = db.query(ESLUpdateJob).filter(ESLUpdateJob.tenant_id == tenant.id, ESLUpdateJob.reason == PROMOTION_LIFECYCLE_REASON).one()
    items = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).all()
    assert sorted(str(i.esl_device_id) for i in items) == sorted([str(d1.id), str(d2.id)])
    assert _run(db, tenant)["jobs_created"] == 0


def test_device_that_never_had_desired_price_is_updated_when_product_has_promotion(db, tenant):
    p = _product(db, tenant)
    device = _device(db, tenant, p)                                     # ještě nikdy neaktualizováno
    _promo(db, tenant.id, p, price="80.00")

    _run(db, tenant)

    db.refresh(device)
    assert device.desired_price == 80.0


# --- N: zařízení bez produktu / produkty bez promocí -------------------------------------------------------------------------

def test_device_without_assigned_product_is_ignored(db, tenant):
    p = _product(db, tenant)
    _promo(db, tenant.id, p)
    orphan = _device(db, tenant, None)

    result = _run(db, tenant)

    assert result["devices_checked"] == 0 and result["jobs_created"] == 0
    db.refresh(orphan)
    assert orphan.desired_price is None


def test_product_that_never_had_a_promotion_is_never_touched(db, tenant):
    p = _product(db, tenant, base="100.00")
    device = _device(db, tenant, p)
    device.desired_price = 55.0                                          # záměrně jiná než base
    db.commit()

    result = _run(db, tenant)

    assert result["devices_checked"] == 0 and _lifecycle_jobs(db, tenant) == 0
    db.refresh(device)
    assert device.desired_price == 55.0


# --- O: neplatná base cena ---------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("base", ["0.00", "-5.00"])
def test_non_positive_base_price_is_skipped_safely(db, tenant, base):
    p = _product(db, tenant, base=base)
    _promo(db, tenant.id, p, price="0.50")
    device = _device(db, tenant, p)
    device.desired_price = 5.0
    db.commit()

    result = _run(db, tenant)

    assert result["skipped_invalid_price"] == 1 and result["jobs_created"] == 0
    assert _lifecycle_jobs(db, tenant) == 0
    db.refresh(device)
    assert device.desired_price == 5.0


# --- job vznikne (1) a zpracuje se (2) odděleně ----------------------------------------------------------------------------------------

def test_job_creation_and_job_processing_are_separately_correct(db, tenant, monkeypatch):
    p = _product(db, tenant)
    device = _first_update(db, tenant, _device(db, tenant, p))
    promo = _promo(db, tenant.id, p, price="80.00")

    # 1) jen vznik jobu (zpracování vypnuté)
    monkeypatch.setattr(esl_update_service, "process_update_job", lambda db_, job: job)
    result = _run(db, tenant)
    monkeypatch.undo()

    job = db.query(ESLUpdateJob).filter(ESLUpdateJob.tenant_id == tenant.id, ESLUpdateJob.reason == PROMOTION_LIFECYCLE_REASON).one()
    items = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).all()
    assert result["jobs_created"] == 1 and job.status == JobStatus.QUEUED and job.requested_by is None
    assert [(i.esl_device_id, i.status) for i in items] == [(device.id, JobStatus.QUEUED)]
    db.refresh(device)
    assert device.desired_price == 100.0                                # zatím nezpracováno

    # 2) následné zpracování standardní pipeline -> desired i render ze stejné promoce
    process_update_job(db, job)
    db.refresh(device)
    texts, render = _texts(db, device)
    assert device.desired_price == 80.0 and "80.00 CZK" in texts and render.rendered_data["promotion_id"] == str(promo.id)


# --- Celery task + beat ------------------------------------------------------------------------------------------------------------------

def test_celery_task_is_registered_and_beat_references_it_every_minute():
    name = "app.worker.reconcile_promotion_prices"
    assert name in worker.celery_app.tasks
    entry = worker.celery_app.conf.beat_schedule["reconcile-promotion-prices-every-minute"]
    assert entry["task"] == name and entry["schedule"] == crontab(minute="*")
    assert all(e["task"] in worker.celery_app.tasks for e in worker.celery_app.conf.beat_schedule.values())


def test_celery_task_delegates_to_service_and_closes_session(monkeypatch):
    class _Db:
        closed = False

        def close(self):
            self.closed = True

    fake_db, seen = _Db(), {}
    monkeypatch.setattr(worker, "SessionLocal", lambda: fake_db)
    # 8A-SCALE-1G: task deleguje na inkrementální běh (změny + rolující průchod), ten na reconcile_promotion_prices.
    from app.services import incremental_jobs
    monkeypatch.setattr(incremental_jobs, "run_promotion_reconcile",
                        lambda db: seen.setdefault("db", db) and {"jobs_created": 0})

    assert worker.reconcile_promotion_prices_task() == {"jobs_created": 0}
    assert seen["db"] is fake_db and fake_db.closed is True
