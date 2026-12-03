"""
Testy retry/failure workflow update ceny na ESL zařízení
(viz app/services/esl_update_service.py::process_update_job/retry_job_item
a app/adapters/esl/simulator.py::set_fail_next_n_updates/set_always_fail).

Ověřuje dva scénáře:
A) dočasné selhání -> retry přes skutečný mechanismus aplikace -> úspěch
B) trvalé selhání -> vyčerpání povoleného počtu retry (max_attempts) -> FAILED,
   bez falešného přepsání actual_price a beze zacyklení

Failure injection je deterministická (žádná náhoda, žádný sleep) — viz
set_fail_next_n_updates / set_always_fail v simulator.py.
"""
import uuid

from sqlalchemy.orm import Session

from app.models.esl import ESLDevice, ESLTemplate, ESLTemplateVersion, ESLStatus, JobStatus, SyncStatus, ESLUpdateJobItem
from app.models.product import Product
from app.services.esl_update_service import create_update_job, process_update_job, retry_job_item
from app.adapters.esl.registry import get_adapter
from app.adapters.esl.simulator import SimulatorAdapter


def _make_device_with_product(db: Session, tenant, price: float):
    product = Product(tenant_id=tenant.id, name="Retry Test Product", base_price=price, currency="CZK")
    db.add(product)
    template = ESLTemplate(tenant_id=tenant.id, name="Retry Test Template", display_width=296, display_height=128)
    db.add(template)
    db.commit()
    db.refresh(product)
    db.refresh(template)

    db.add(ESLTemplateVersion(
        tenant_id=tenant.id, template_id=template.id, version=1, is_published=True,
        elements=[{"type": "PRICE", "x": 5, "y": 40, "width": 100, "height": 30, "font": "default",
                   "size": 18, "alignment": "left", "data_binding": "PRICE", "visibility_condition": None, "static_text": None}],
    ))
    db.commit()

    hw_id = f"RETRY-TEST-{uuid.uuid4().hex[:8]}"
    device = ESLDevice(
        tenant_id=tenant.id, hardware_id=hw_id, adapter_type="simulator",
        display_width=296, display_height=128, assigned_product_id=product.id,
        assigned_template_id=template.id, status=ESLStatus.UNKNOWN,
    )
    db.add(device)
    db.commit()
    db.refresh(device)
    return product, device


def test_scenario_a_temporary_failure_then_retry_succeeds(db: Session, tenant, admin_user):
    product, device = _make_device_with_product(db, tenant, price=66.66)
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        # Přesně JEDEN příští update selže — deterministicky, bez náhody a bez sleep.
        simulator.set_fail_next_n_updates(device.hardware_id, 1)

        job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=admin_user.id, reason="MANUAL")
        process_update_job(db, job, user_id=admin_user.id)
        db.refresh(device)

        item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).first()
        assert item.status in (JobStatus.RETRYING, JobStatus.FAILED)
        assert item.attempts == 1
        assert device.sync_status == SyncStatus.OUT_OF_SYNC
        assert device.last_error is not None
        assert device.actual_price != 66.66  # nesmí se falešně přepsat, dokud nepřijde potvrzení

        # Retry přes SKUTEČNÝ mechanismus aplikace (retry_job_item / API endpoint),
        # ne ruční opakování celého /update requestu.
        retried_item = retry_job_item(db, item, user_id=admin_user.id)
        db.refresh(device)

        assert retried_item.status == JobStatus.SUCCESS
        assert device.sync_status == SyncStatus.IN_SYNC
        assert device.actual_price == 66.66 == device.desired_price
        assert device.last_error is None
        assert retried_item.last_error is None
    finally:
        simulator.clear_failure_injection(device.hardware_id)


def test_scenario_b_permanent_failure_exhausts_retries_and_stays_failed(db: Session, tenant, admin_user):
    product, device = _make_device_with_product(db, tenant, price=44.40)
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        # Trvalý failure mode — nezávislý na tom, kolik pokusů max_attempts povoluje,
        # takže test nemusí uhodnout přesný počet a zůstává deterministický.
        # 8A-2B-6: retry rozpočet čerpá jen DOČASNÉ selhání (REJECTED_TRANSIENT); trvalé odmítnutí
        # (always_fail = REJECTED_PERMANENT) se už neopakuje vůbec — viz tests/test_8a2b6_hardware_operations.py.
        simulator.set_fail_next_n_updates(device.hardware_id, 99)

        job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=admin_user.id, reason="MANUAL")
        process_update_job(db, job, user_id=admin_user.id)
        db.refresh(device)
        item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).first()

        # Retry přes skutečný mechanismus aplikace, dokud item nedosáhne terminálního
        # stavu. `safety_limit` je jen pojistka, aby TEST sám neuvázl, kdyby aplikace
        # zacyklila — assert níže dokazuje, že k zacyklení nedošlo.
        safety_limit = item.max_attempts + 2
        loops = 0
        while item.status == JobStatus.RETRYING and loops < safety_limit:
            item = retry_job_item(db, item, user_id=admin_user.id)
            loops += 1

        db.refresh(device)

        assert item.status == JobStatus.FAILED
        assert item.attempts == item.max_attempts  # přesně povolený počet pokusů, ne víc, ne nekonečně
        assert loops < safety_limit  # nedošlo k vyčerpání pojistky -> žádný infinite retry loop
        assert item.last_error  # smysluplný důvod selhání, ne prázdné/None
        assert "fail_next_n_updates" in item.last_error

        assert device.sync_status == SyncStatus.OUT_OF_SYNC
        assert device.actual_price != 44.40  # NIKDY se nesmí falešně přepsat na desired_price
        assert device.desired_price == 44.40  # záměr backendu zůstává viditelný i po selhání
        assert device.last_error
    finally:
        simulator.clear_failure_injection(device.hardware_id)
