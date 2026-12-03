"""
Testy AUTOMATICKÉHO retry update ceny na ESL zařízení přes Celery
(viz app/worker.py::process_esl_update_job_item_task / schedule_item_retry
a app/services/esl_update_service.py::process_job_item/recompute_job_status).

Na rozdíl od tests/test_esl_update_retry_and_failure.py (které ověřuje MANUÁLNÍ
retry přes retry_job_item / API endpoint), tyto testy NIKDY nevolají
retry_job_item ani /retry — ověřují, že systém sám naplánuje a provede další
pokus po dočasném selhání, bez zásahu uživatele.

TEST A: dočasné selhání (fail_next_n_updates=1) -> první pokus RETRYING ->
        Celery automaticky provede další pokus -> SUCCESS.
TEST B: trvalé selhání (always_fail=True) -> automatické pokusy přesně do
        max_attempts=3 -> FAILED -> žádný 4. pokus.
TEST C: job se dvěma zařízeními — zařízení 1 uspěje hned, zařízení 2 selže a
        automaticky se zotaví; automatický retry zařízení 2 nesmí znovu
        aktualizovat už úspěšné zařízení 1; celý job skončí SUCCESS.
TEST D: duplicitní/race ochrana — stejný item-level task doručený znovu po
        dosažení terminálního stavu (FAILED) musí být bezpečný no-op (žádné
        překročení max_attempts, žádná změna stavu).

Aby testy nemusely čekat na reálný countdown a na běžící `celery_worker`
kontejner, používají fixturu `celery_eager`, která pro dobu testu zapne
Celery `task_always_eager` (task se provede synchronně, ve vlastní DB
session, přesně podle stejné logiky jako v produkci — jen bez reálného
zpoždění). Produkční `celery -A app.worker.celery_app worker` tento soubor
neimportuje, takže reálné nasazení zůstává beze změny. Skutečné ověření, že
to funguje i s doopravdy běžícím `celery_worker` kontejnerem a reálným
countdownem, je v samostatném integračním skriptu (viz README/zpráva k této
implementaci), ne v této pytest sadě.
"""
import uuid

import pytest
from sqlalchemy.orm import Session

from app.models.esl import ESLDevice, ESLTemplate, ESLTemplateVersion, ESLStatus, JobStatus, SyncStatus, ESLUpdateJobItem
from app.models.product import Product
from app.services.esl_update_service import create_update_job, process_update_job
from app.adapters.esl.registry import get_adapter
from app.adapters.esl.simulator import SimulatorAdapter


@pytest.fixture()
def celery_eager():
    """
    Zapne Celery `task_always_eager` jen pro dobu jednoho testu a po něm
    nastavení vrátí zpět — jiné testy v téže pytest session (např.
    tests/test_esl_update_retry_and_failure.py, které záměrně ověřují
    MEZISTAV RETRYING před manuálním retry) na reálném (non-eager) chování
    nesmí záviset na pořadí spouštění testů.
    """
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
    product = Product(tenant_id=tenant.id, name=f"Auto Retry Product {suffix}", base_price=price, currency="CZK")
    db.add(product)
    template = ESLTemplate(tenant_id=tenant.id, name=f"Auto Retry Template {suffix}", display_width=296, display_height=128)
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

    hw_id = f"AUTO-RETRY-{suffix}-{uuid.uuid4().hex[:8]}"
    device = ESLDevice(
        tenant_id=tenant.id, hardware_id=hw_id, adapter_type="simulator",
        display_width=296, display_height=128, assigned_product_id=product.id,
        assigned_template_id=template.id, status=ESLStatus.UNKNOWN,
    )
    db.add(device)
    db.commit()
    db.refresh(device)
    return product, device


# --- TEST A ---------------------------------------------------------------

def test_automatic_retry_recovers_after_temporary_failure(db: Session, tenant, admin_user, celery_eager):
    product, device = _make_device_with_product(db, tenant, price=66.66, suffix="A")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        simulator.set_fail_next_n_updates(device.hardware_id, 1)

        job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=admin_user.id, reason="MANUAL")
        # ŽÁDNÉ volání retry_job_item / API /retry níže — jen tento jediný
        # (synchronní, první) průchod. Automatický retry proběhne SÁM, protože
        # `celery_eager` fixtura ho provede synchronně na pozadí.
        process_update_job(db, job, user_id=admin_user.id)

        db.refresh(device)
        db.refresh(job)
        item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).first()
        db.refresh(item)

        assert item.status == JobStatus.SUCCESS
        assert item.attempts == 2  # 1 selhání + 1 automatický retry
        assert item.last_error is None

        assert job.status == JobStatus.SUCCESS

        assert device.sync_status == SyncStatus.IN_SYNC
        assert device.actual_price == 66.66 == device.desired_price
        assert device.last_error is None
    finally:
        simulator.clear_failure_injection(device.hardware_id)


# --- TEST B ---------------------------------------------------------------

def test_automatic_retry_stops_exactly_at_max_attempts(db: Session, tenant, admin_user, celery_eager):
    product, device = _make_device_with_product(db, tenant, price=44.40, suffix="B")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        # 8A-2B-6: opakuje se jen DOČASNÉ odmítnutí. Trvalé (always_fail = REJECTED_PERMANENT) končí
        # FAILED hned po prvním odeslání — viz tests/test_8a2b6_hardware_operations.py.
        simulator.set_fail_next_n_updates(device.hardware_id, 99)

        job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=admin_user.id, reason="MANUAL")
        # Jeden synchronní vstupní bod — s trvajícím dočasným selháním a eager Celery se tu
        # "v jednom volání" odehrají VŠECHNY automatické pokusy až do
        # max_attempts (žádná nekonečná rekurze — item.status == RETRYING je
        # jediná podmínka dalšího naplánování a při FAILED se zastaví).
        process_update_job(db, job, user_id=admin_user.id)

        db.refresh(device)
        db.refresh(job)
        item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).first()
        db.refresh(item)

        assert item.status == JobStatus.FAILED
        assert item.attempts == item.max_attempts == 3
        assert item.last_error
        assert "fail_next_n_updates" in item.last_error

        assert job.status == JobStatus.FAILED

        assert device.sync_status == SyncStatus.OUT_OF_SYNC
        assert device.actual_price != 44.40  # NIKDY se nesmí falešně přepsat
        assert device.desired_price == 44.40
        assert device.last_error
    finally:
        simulator.clear_failure_injection(device.hardware_id)

        # Bonus-ověření "žádný 4. pokus": po vyčerpání retry a návratu do
        # normálu už žádný task čekající na 4. pokus neexistuje — item zůstává
        # FAILED i po delší době (simulováno přímým opětovným zavoláním
        # item-level tasku, viz TEST D, kde se toto ověřuje explicitně).


# --- TEST C ---------------------------------------------------------------

def test_multi_device_job_automatic_retry_does_not_resend_to_succeeded_device(db: Session, tenant, admin_user, celery_eager):
    _, device_ok = _make_device_with_product(db, tenant, price=10.0, suffix="C-OK")
    _, device_retry = _make_device_with_product(db, tenant, price=20.0, suffix="C-RETRY")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        # device_ok nemá žádnou failure injection -> uspěje hned na 1. pokus.
        # device_retry selže přesně jednou -> automatický retry ho zachrání.
        simulator.set_fail_next_n_updates(device_retry.hardware_id, 1)

        job = create_update_job(
            db, tenant_id=tenant.id, device_ids=[device_ok.id, device_retry.id],
            requested_by=admin_user.id, reason="MANUAL",
        )
        process_update_job(db, job, user_id=admin_user.id)

        db.refresh(device_ok)
        db.refresh(device_retry)
        db.refresh(job)

        item_ok = db.query(ESLUpdateJobItem).filter(
            ESLUpdateJobItem.job_id == job.id, ESLUpdateJobItem.esl_device_id == device_ok.id
        ).first()
        item_retry = db.query(ESLUpdateJobItem).filter(
            ESLUpdateJobItem.job_id == job.id, ESLUpdateJobItem.esl_device_id == device_retry.id
        ).first()
        db.refresh(item_ok)
        db.refresh(item_retry)

        # KLÍČOVÉ: item_ok.attempts musí zůstat 1 — automatický retry
        # naplánovaný pro item_retry NESMÍ znovu poslat update na device_ok.
        assert item_ok.status == JobStatus.SUCCESS
        assert item_ok.attempts == 1
        assert device_ok.sync_status == SyncStatus.IN_SYNC
        assert device_ok.actual_price == 10.0

        assert item_retry.status == JobStatus.SUCCESS
        assert item_retry.attempts == 2  # 1 selhání + 1 automatický retry
        assert device_retry.sync_status == SyncStatus.IN_SYNC
        assert device_retry.actual_price == 20.0

        assert job.status == JobStatus.SUCCESS
    finally:
        simulator.clear_failure_injection(device_ok.hardware_id)
        simulator.clear_failure_injection(device_retry.hardware_id)


# --- TEST D ---------------------------------------------------------------

def test_duplicate_item_task_delivery_after_failed_is_safe_noop(db: Session, tenant, admin_user):
    """
    Bez `celery_eager` — item-level task voláme napřímo jako obyčejnou Python
    funkci, abychom simulovali OPAKOVANÉ doručení STEJNÉ úlohy (Celery
    redelivery) sekvenčně, deterministicky a bez závislosti na reálném
    brokeru/workeru.

    Skutečná SOUČASNÁ (paralelní) duplicita je chráněná na úrovni DB řádkovým
    zámkem (`SELECT ... FOR UPDATE` v `process_esl_update_job_item_task`) —
    to ověřit spolehlivým, neflaky pytest testem bez reálného vícevláknového/
    vícepricesového běhu proti stejné Postgres session by vyžadovalo
    neúměrně velký (a časově nejistý) test infrastructure refactor, proto tu
    ověřujeme přímo pozorovatelný důsledek ochrany: OPAKOVANÉ doručení téhož
    tasku (ať už souběžné nebo sekvenční) nikdy nezpůsobí zpracování nad
    rámec toho, co status itemu v danou chvíli dovoluje.
    """
    from app.worker import process_esl_update_job_item_task

    product, device = _make_device_with_product(db, tenant, price=15.0, suffix="D")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        simulator.set_fail_next_n_updates(device.hardware_id, 99)  # 8A-2B-6: opakuje se jen dočasné selhání

        job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=admin_user.id, reason="MANUAL")
        process_update_job(db, job, user_id=admin_user.id)  # pokus 1/3 -> RETRYING

        item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).first()
        db.refresh(item)
        assert item.status == JobStatus.RETRYING
        assert item.attempts == 1

        # Přímé zavolání item-level tasku = "doručení" naplánovaného retry,
        # bez čekání na countdown/broker. Pokus 2/3.
        process_esl_update_job_item_task(str(job.id), str(item.id))
        db.refresh(item)
        assert item.status == JobStatus.RETRYING
        assert item.attempts == 2

        # Pokus 3/3 -> vyčerpání max_attempts -> FAILED (terminální).
        process_esl_update_job_item_task(str(job.id), str(item.id))
        db.refresh(item)
        assert item.status == JobStatus.FAILED
        assert item.attempts == 3

        # DUPLICITNÍ doručení STEJNÉHO tasku znovu, po dosažení terminálního
        # stavu — musí být bezpečný no-op: žádný další pokus, attempts se
        # nezmění, status zůstane FAILED (item.status not in
        # (QUEUED, RETRYING) je přesně ta kontrola, co tomu zabrání).
        process_esl_update_job_item_task(str(job.id), str(item.id))
        db.refresh(item)
        assert item.status == JobStatus.FAILED
        assert item.attempts == 3  # NESMÍ překročit max_attempts

        db.refresh(job)
        assert job.status == JobStatus.FAILED
    finally:
        simulator.clear_failure_injection(device.hardware_id)
