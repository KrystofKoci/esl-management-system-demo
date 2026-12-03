"""
Testy AUTOMATICKÉHO offline recovery: zařízení je OFFLINE, cena se mezitím
změní, automatický retry (viz tests/test_esl_automatic_retry.py) se vyčerpá do
FAILED, zařízení se PAK vrátí ONLINE a systém ho má SÁM dosynchronizovat —
beze zásahu uživatele, přes stejnou `process_update_job` pipeline jako
manuální/automatický update (viz app/worker.py::poll_device_states a
app/services/esl_update_service.py::reconcile_device_after_recovery).

Žádný z testů níže nevolá `/retry`, `retry_job_item`, ani ručně nenastavuje
`actual_price` — recovery musí vzniknout SÁM z volání `poll_device_states()`
(reálný Celery beat task, zde volaný přímo jako Python funkce, stejně jako to
dělá `tests/test_esl_automatic_retry.py::test_duplicate_item_task_delivery...`
u item-level tasku — beze změny produkční logiky, jen bez čekání na reálný
broker/schedule).

TEST A: hlavní scénář — offline, cena se změní, retry se vyčerpá do FAILED,
        zařízení se vrátí online, `poll_device_states()` sám založí a doběhne
        NOVÝ recovery job -> IN_SYNC. Původní FAILED job/item zůstává FAILED.
TEST B: návrat online BEZ cenového rozdílu (desired == actual) -> žádný nový
        job nevznikne.
TEST C: duplicate protection — dokud existuje aktivní (QUEUED/PROCESSING/
        RETRYING) recovery item pro dané zařízení, opakované volání
        reconciliace nesmí vytvořit druhý recovery job.
TEST D: multi-device bezpečnost — A (ONLINE+IN_SYNC) a C (OFFLINE+OUT_OF_SYNC)
        se jedním poll cyklem nesmí dotknout, recovery vznikne JEN pro B.
TEST E: race/idempotence — dva SKUTEČNĚ souběžné běhy reconciliace (dvě
        nezávislé DB session ve dvou threadech) nad STEJNÝM OUT_OF_SYNC
        zařízením smí vytvořit nejvýš JEDEN recovery job (řádkový zámek na
        ESLDevice, viz reconcile_device_after_recovery).
"""
import uuid

import pytest
from sqlalchemy.orm import Session

from app.models.esl import (
    ESLDevice, ESLTemplate, ESLTemplateVersion, ESLStatus, JobStatus, SyncStatus,
    ESLUpdateJob, ESLUpdateJobItem,
)
from app.models.product import Product
from app.services.esl_update_service import create_update_job, process_update_job, reconcile_device_after_recovery
from app.adapters.esl.registry import get_adapter
from app.adapters.esl.simulator import SimulatorAdapter


@pytest.fixture()
def celery_eager():
    """Stejná fixtura jako v tests/test_esl_automatic_retry.py — viz tam pro zdůvodnění."""
    from app.worker import celery_app
    original_eager = celery_app.conf.task_always_eager
    original_propagates = celery_app.conf.task_eager_propagates
    celery_app.conf.task_always_eager = True
    celery_app.conf.task_eager_propagates = True
    try:
        yield
    finally:
        celery_app.conf.task_always_eager = original_eager
        celery_app.conf.task_eager_propagates = original_propagates


def _make_device_with_product(db: Session, tenant, price: float, *, suffix: str = ""):
    product = Product(tenant_id=tenant.id, name=f"Offline Recovery Product {suffix}", base_price=price, currency="CZK")
    db.add(product)
    template = ESLTemplate(tenant_id=tenant.id, name=f"Offline Recovery Template {suffix}", display_width=296, display_height=128)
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

    hw_id = f"OFFLINE-RECOVERY-{suffix}-{uuid.uuid4().hex[:8]}"
    device = ESLDevice(
        tenant_id=tenant.id, hardware_id=hw_id, adapter_type="simulator",
        display_width=296, display_height=128, assigned_product_id=product.id,
        assigned_template_id=template.id, status=ESLStatus.UNKNOWN,
    )
    db.add(device)
    db.commit()
    db.refresh(device)
    return product, device


def _pending_job_count_for_device(db: Session, device_id) -> int:
    return (
        db.query(ESLUpdateJob)
        .join(ESLUpdateJobItem, ESLUpdateJobItem.job_id == ESLUpdateJob.id)
        .filter(ESLUpdateJobItem.esl_device_id == device_id)
        .count()
    )


# --- TEST A ---------------------------------------------------------------

def test_offline_recovery_creates_new_job_and_resyncs(db: Session, tenant, admin_user, celery_eager):
    from app.worker import poll_device_states

    product, device = _make_device_with_product(db, tenant, price=50.0, suffix="A")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        # --- baseline: zařízení ONLINE + IN_SYNC ---
        job1 = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=admin_user.id, reason="MANUAL")
        process_update_job(db, job1, user_id=admin_user.id)
        db.refresh(device)
        assert device.sync_status == SyncStatus.IN_SYNC
        assert device.actual_price == 50.0

        # --- zařízení přejde OFFLINE (poll_device_states to promítne i do DB) ---
        simulator.set_online(device.hardware_id, False)
        poll_device_states()
        db.refresh(device)
        assert device.status == ESLStatus.OFFLINE

        # --- dojde ke změně ceny; update selže (zařízení offline), retry se vyčerpá ---
        new_price = 77.70
        product.base_price = new_price
        db.commit()

        job2 = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=admin_user.id, reason="MANUAL")
        process_update_job(db, job2, user_id=admin_user.id)  # celery_eager: automatické retry proběhnou synchronně

        db.refresh(device)
        db.refresh(job2)
        item2 = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job2.id).first()
        db.refresh(item2)

        assert item2.status == JobStatus.FAILED
        assert item2.attempts == item2.max_attempts == 3
        assert job2.status == JobStatus.FAILED
        assert device.desired_price == new_price
        assert device.actual_price == 50.0  # NIKDY se nesmí falešně přepsat
        assert device.sync_status == SyncStatus.OUT_OF_SYNC
        assert device.last_error

        # --- POZDĚJI: zařízení se vrátí ONLINE ---
        simulator.set_online(device.hardware_id, True)

        # ŽÁDNÉ /retry, ŽÁDNÉ ruční nastavení actual_price — jen zavoláme
        # periodický reconciliation task, přesně jak by ho spustil celery_beat.
        poll_device_states()

        db.refresh(device)
        assert device.status == ESLStatus.ONLINE
        assert device.sync_status == SyncStatus.IN_SYNC
        assert device.actual_price == new_price == device.desired_price
        assert device.last_error is None

        recovery_item = (
            db.query(ESLUpdateJobItem)
            .filter(ESLUpdateJobItem.esl_device_id == device.id)
            .order_by(ESLUpdateJobItem.created_at.desc())
            .first()
        )
        db.refresh(recovery_item)
        recovery_job = db.get(ESLUpdateJob, recovery_item.job_id)

        # Recovery MUSÍ být NOVÝ job, ne přepsaný starý FAILED job.
        assert recovery_job.id != job2.id
        assert recovery_job.reason == "AUTO_RECONCILIATION"
        assert recovery_job.status == JobStatus.SUCCESS

        # Původní FAILED job/item zůstává FAILED — auditovatelná historie incidentu.
        db.refresh(job2)
        db.refresh(item2)
        assert job2.status == JobStatus.FAILED
        assert item2.status == JobStatus.FAILED
        assert item2.attempts == 3
    finally:
        simulator.clear_failure_injection(device.hardware_id)
        simulator.set_online(device.hardware_id, True)


# --- TEST B ---------------------------------------------------------------

def test_offline_recovery_no_op_when_prices_already_match(db: Session, tenant, admin_user, celery_eager):
    from app.worker import poll_device_states

    product, device = _make_device_with_product(db, tenant, price=12.34, suffix="B")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=admin_user.id, reason="MANUAL")
        process_update_job(db, job, user_id=admin_user.id)
        db.refresh(device)
        assert device.sync_status == SyncStatus.IN_SYNC

        simulator.set_online(device.hardware_id, False)
        poll_device_states()
        db.refresh(device)
        assert device.status == ESLStatus.OFFLINE

        simulator.set_online(device.hardware_id, True)

        jobs_before = _pending_job_count_for_device(db, device.id)
        poll_device_states()
        jobs_after = _pending_job_count_for_device(db, device.id)

        db.refresh(device)
        assert device.status == ESLStatus.ONLINE
        assert device.sync_status == SyncStatus.IN_SYNC
        assert device.actual_price == device.desired_price == 12.34
        # Žádný nový (recovery) job nevznikl — desired == actual, nebylo co opravovat.
        assert jobs_after == jobs_before
    finally:
        simulator.clear_failure_injection(device.hardware_id)
        simulator.set_online(device.hardware_id, True)


# --- TEST C ---------------------------------------------------------------

def test_reconciliation_skips_when_recovery_job_already_active(db: Session, tenant, admin_user):
    """
    Přímý test idempotence `reconcile_device_after_recovery` (bez čekání na
    celery_eager/poll cyklus): zařízení je uměle nastaveno do stavu
    ONLINE + OUT_OF_SYNC a MÁ už rozdělaný (QUEUED) job. Opakované volání
    reconciliace nesmí vytvořit druhý.
    """
    product, device = _make_device_with_product(db, tenant, price=9.99, suffix="C")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        device.status = ESLStatus.ONLINE
        device.desired_price = 19.99
        device.actual_price = 9.99
        device.sync_status = SyncStatus.OUT_OF_SYNC
        db.commit()

        # Simulace "už existuje aktivní recovery item" — job zůstává QUEUED,
        # záměrně NEZPRACOVÁN (process_update_job se nevolá).
        create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=admin_user.id, reason="MANUAL")
        assert _pending_job_count_for_device(db, device.id) == 1

        result1 = reconcile_device_after_recovery(db, device)
        assert result1 is None
        assert _pending_job_count_for_device(db, device.id) == 1

        # Opakovaný běh (simuluje další poll cyklus, dokud item stále běží) —
        # pořád jen jeden job.
        db.refresh(device)
        result2 = reconcile_device_after_recovery(db, device)
        assert result2 is None
        assert _pending_job_count_for_device(db, device.id) == 1
    finally:
        simulator.clear_failure_injection(device.hardware_id)


# --- TEST D ---------------------------------------------------------------

def test_reconciliation_multi_device_only_recovers_out_of_sync_online_device(db: Session, tenant, admin_user, celery_eager):
    from app.worker import poll_device_states

    _, device_a = _make_device_with_product(db, tenant, price=11.0, suffix="D-A")
    _, device_b = _make_device_with_product(db, tenant, price=22.0, suffix="D-B")
    _, device_c = _make_device_with_product(db, tenant, price=33.0, suffix="D-C")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        for d in (device_a, device_b, device_c):
            job = create_update_job(db, tenant_id=tenant.id, device_ids=[d.id], requested_by=admin_user.id, reason="MANUAL")
            process_update_job(db, job, user_id=admin_user.id)
        db.refresh(device_a)
        db.refresh(device_b)
        db.refresh(device_c)
        assert device_a.sync_status == device_b.sync_status == device_c.sync_status == SyncStatus.IN_SYNC

        # B: offline -> cena se zmeni -> retry se vycerpa -> FAILED -> pak zpet ONLINE.
        simulator.set_online(device_b.hardware_id, False)
        product_b = db.get(Product, device_b.assigned_product_id)
        product_b.base_price = 222.0
        db.commit()
        job_b = create_update_job(db, tenant_id=tenant.id, device_ids=[device_b.id], requested_by=admin_user.id, reason="MANUAL")
        process_update_job(db, job_b, user_id=admin_user.id)
        db.refresh(device_b)
        assert device_b.sync_status == SyncStatus.OUT_OF_SYNC
        simulator.set_online(device_b.hardware_id, True)  # B se vraci zpet online

        # C: offline -> cena se zmeni -> retry se vycerpa -> FAILED -> ZUSTAVA offline.
        simulator.set_online(device_c.hardware_id, False)
        product_c = db.get(Product, device_c.assigned_product_id)
        product_c.base_price = 333.0
        db.commit()
        job_c = create_update_job(db, tenant_id=tenant.id, device_ids=[device_c.id], requested_by=admin_user.id, reason="MANUAL")
        process_update_job(db, job_c, user_id=admin_user.id)
        db.refresh(device_c)
        assert device_c.sync_status == SyncStatus.OUT_OF_SYNC
        # (device_c ZUSTAVA offline - zadne dalsi set_online volani)

        jobs_before_a = _pending_job_count_for_device(db, device_a.id)

        # JEDEN reconciliation pruchod pres VSECHNA zarizeni tenantu.
        poll_device_states()

        db.refresh(device_a)
        db.refresh(device_b)
        db.refresh(device_c)

        # A: online+in_sync po celou dobu -> naprosto nedotcene.
        assert _pending_job_count_for_device(db, device_a.id) == jobs_before_a
        assert device_a.sync_status == SyncStatus.IN_SYNC
        assert device_a.actual_price == 11.0

        # B: melo se samo zotavit.
        assert device_b.status == ESLStatus.ONLINE
        assert device_b.sync_status == SyncStatus.IN_SYNC
        assert device_b.actual_price == 222.0 == device_b.desired_price

        # C: zustava offline, recovery se ho NESMI dotknout (zadny update neposlan).
        assert device_c.status == ESLStatus.OFFLINE
        assert device_c.sync_status == SyncStatus.UNKNOWN  # readback nejde, dokud je offline
        assert device_c.desired_price == 333.0
        assert device_c.actual_price == 33.0  # nezmeneno - zadny update se C nikdy nedoruc il
    finally:
        for d in (device_a, device_b, device_c):
            simulator.clear_failure_injection(d.hardware_id)
            simulator.set_online(d.hardware_id, True)


# --- TEST E ---------------------------------------------------------------

def test_reconciliation_race_two_concurrent_runs_create_only_one_recovery_job(db: Session, tenant, admin_user):
    """
    Ověřuje ochranu proti souběhu DVOU reconciliation běhů nad STEJNÝM
    OUT_OF_SYNC zařízením. Používá dvě SKUTEČNĚ samostatné DB session
    (SessionLocal) ve dvou threadech, synchronizované přes threading.Barrier,
    aby obě volání `reconcile_device_after_recovery()` opravdu závodila o
    stejný řádek zařízení v Postgres (na rozdíl od sekvenčního volání ve
    stejné session, které by řádkový zámek vůbec netestovalo).
    """
    import threading

    from app.db.session import SessionLocal

    product, device = _make_device_with_product(db, tenant, price=5.0, suffix="E")
    device_id = device.id
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        device.status = ESLStatus.ONLINE
        device.desired_price = 15.0
        device.actual_price = 5.0
        device.sync_status = SyncStatus.OUT_OF_SYNC
        db.commit()

        results: list = []
        errors: list = []
        barrier = threading.Barrier(2)

        def worker() -> None:
            session = SessionLocal()
            try:
                dev = session.get(ESLDevice, device_id)
                barrier.wait(timeout=5)
                job = reconcile_device_after_recovery(session, dev)
                results.append(job.id if job is not None else None)
            except Exception as exc:  # noqa: BLE001 — chceme selhani threadu zachytit v hlavnim vlaknu
                errors.append(exc)
            finally:
                session.close()

        t1 = threading.Thread(target=worker)
        t2 = threading.Thread(target=worker)
        t1.start()
        t2.start()
        t1.join(timeout=15)
        t2.join(timeout=15)

        assert not errors, f"Reconciliation thread(y) selhaly: {errors}"

        created = [r for r in results if r is not None]
        assert len(created) == 1, f"Ocekavan prave jeden vytvoreny recovery job, skutecnost: {results}"

        assert _pending_job_count_for_device(db, device_id) == 1
    finally:
        simulator.clear_failure_injection(device.hardware_id)
