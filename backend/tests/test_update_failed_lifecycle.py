"""
Testy UPDATE_FAILED recovery lifecycle (manuální acceptance test — "UPDATE_FAILED
lifecycle"): předtím žádný kód nikdy UPDATE_FAILED SystemEvent nevyřešil
(notify_update_failed má jen dedupe=True, žádný resolve) — i po prokazatelně
úspěšné nápravě zůstával dashboard "Provozní stav" navždy ukazovat starý
incident jako otevřený. Auto-resolve je teď implementovaný VÝHRADNĚ uvnitř
`process_job_item`, ve větvi `if device.sync_status == SyncStatus.IN_SYNC:`
(viz app/services/esl_update_service.py) — tedy jen po úspěšném doručení
příkazu A nezávislém confirm_device_state readbacku, který potvrdil
actual_price == desired_price.

TEST 1: update selže -> UPDATE_FAILED vznikne, is_resolved=False.
TEST 2: opakované selhání PŘED recovery -> pořád jen 1 aktivní UPDATE_FAILED
        (dedupe v notify_update_failed, beze změny).
TEST 3: update selže, pak SKUTEČNĚ uspěje (confirm_device_state potvrdí
        IN_SYNC) -> původní UPDATE_FAILED je_resolved=True, řádek dál existuje.
TEST 4: update selže, retry OPĚT selže -> UPDATE_FAILED zůstává unresolved
        (žádný předčasný resolve jen kvůli pokusu).
TEST 5: zařízení selže kvůli OFFLINE, pak se vrátí ONLINE čistě přes
        reconcile_offline_state (bez jakéhokoliv nového update pokusu) ->
        UPDATE_FAILED zůstává unresolved i když ESL_OFFLINE se korektně
        resolvne — dokazuje, že resolve UPDATE_FAILED je svázaný výhradně
        s potvrzeným update workflow, ne s pouhým návratem ONLINE.
"""
import uuid

from sqlalchemy.orm import Session

from app.models.esl import ESLDevice, ESLTemplate, ESLTemplateVersion, ESLStatus, JobStatus, SyncStatus, ESLUpdateJobItem
from app.models.product import Product
from app.models.audit import SystemEvent
from app.services.esl_update_service import (
    create_update_job, process_update_job, retry_job_item,
    confirm_device_state, reconcile_offline_state,
)
from app.adapters.esl.registry import get_adapter
from app.adapters.esl.simulator import SimulatorAdapter


def _make_device_with_product(db: Session, tenant, price: float, *, suffix: str = ""):
    product = Product(tenant_id=tenant.id, name=f"Update Failed Lifecycle Product {suffix}", base_price=price, currency="CZK")
    db.add(product)
    template = ESLTemplate(tenant_id=tenant.id, name=f"Update Failed Lifecycle Template {suffix}", display_width=296, display_height=128)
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

    hw_id = f"UPDATE-FAILED-{suffix}-{uuid.uuid4().hex[:8]}"
    device = ESLDevice(
        tenant_id=tenant.id, hardware_id=hw_id, adapter_type="simulator",
        display_width=296, display_height=128, assigned_product_id=product.id,
        assigned_template_id=template.id, status=ESLStatus.UNKNOWN,
    )
    db.add(device)
    db.commit()
    db.refresh(device)
    return product, device


def _update_failed_events(db: Session, device_id) -> list[SystemEvent]:
    return (
        db.query(SystemEvent)
        .filter(
            SystemEvent.entity_type == "ESLDevice",
            SystemEvent.entity_id == str(device_id),
            SystemEvent.event_type == "UPDATE_FAILED",
        )
        .order_by(SystemEvent.timestamp.asc())
        .all()
    )


def _unresolved_update_failed_count(db: Session, device_id) -> int:
    return sum(1 for e in _update_failed_events(db, device_id) if not e.is_resolved)


# --- TEST 1 -----------------------------------------------------------------

def test_update_failure_creates_unresolved_event(db: Session, tenant, admin_user):
    product, device = _make_device_with_product(db, tenant, price=66.66, suffix="1")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        simulator.set_always_fail(device.hardware_id, True)

        job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=admin_user.id, reason="MANUAL")
        process_update_job(db, job, user_id=admin_user.id)
        db.refresh(device)

        assert device.sync_status == SyncStatus.OUT_OF_SYNC
        events = _update_failed_events(db, device.id)
        assert len(events) == 1
        assert events[0].is_resolved is False
    finally:
        simulator.clear_failure_injection(device.hardware_id)


# --- TEST 2 -----------------------------------------------------------------

def test_repeated_failure_before_recovery_does_not_duplicate_event(db: Session, tenant, admin_user):
    product, device = _make_device_with_product(db, tenant, price=50.0, suffix="2")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        simulator.set_always_fail(device.hardware_id, True)

        job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=admin_user.id, reason="MANUAL")
        process_update_job(db, job, user_id=admin_user.id)
        item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).first()

        assert _unresolved_update_failed_count(db, device.id) == 1

        # Několik dalších neúspěšných pokusů PŘED recovery — dedupe v
        # notify_update_failed nesmí založit další aktivní event.
        for _ in range(3):
            if item.status != JobStatus.RETRYING:
                break
            item = retry_job_item(db, item, user_id=admin_user.id)

        events = _update_failed_events(db, device.id)
        assert len(events) == 1, f"Ocekavan prave 1 UPDATE_FAILED radek (dedupe), skutecnost: {len(events)}"
        assert events[0].is_resolved is False
    finally:
        simulator.clear_failure_injection(device.hardware_id)


# --- TEST 3 -----------------------------------------------------------------

def test_successful_recovery_resolves_original_update_failed(db: Session, tenant, admin_user):
    product, device = _make_device_with_product(db, tenant, price=66.66, suffix="3")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        # Přesně JEDEN příští update selže — deterministicky (stejný vzor jako
        # tests/test_esl_update_retry_and_failure.py::test_scenario_a).
        simulator.set_fail_next_n_updates(device.hardware_id, 1)

        job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=admin_user.id, reason="MANUAL")
        process_update_job(db, job, user_id=admin_user.id)
        db.refresh(device)
        item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).first()

        assert device.sync_status == SyncStatus.OUT_OF_SYNC
        events = _update_failed_events(db, device.id)
        assert len(events) == 1
        original_event_id = events[0].id
        assert events[0].is_resolved is False

        # Skutečný retry, který TEĎ uspěje (failure injection byla jen na 1 pokus).
        retried_item = retry_job_item(db, item, user_id=admin_user.id)
        db.refresh(device)

        assert retried_item.status == JobStatus.SUCCESS
        assert device.sync_status == SyncStatus.IN_SYNC
        assert device.actual_price == 66.66 == device.desired_price

        events = _update_failed_events(db, device.id)
        assert len(events) == 1, "Historicky radek se nesmi smazat ani zdvojit"
        assert events[0].id == original_event_id, "Musi jit o STEJNY (puvodni) radek, ne novy"
        assert events[0].is_resolved is True
    finally:
        simulator.clear_failure_injection(device.hardware_id)


# --- TEST 4 -----------------------------------------------------------------

def test_failed_retry_does_not_resolve_update_failed(db: Session, tenant, admin_user):
    product, device = _make_device_with_product(db, tenant, price=44.40, suffix="4")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        simulator.set_always_fail(device.hardware_id, True)

        job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=admin_user.id, reason="MANUAL")
        process_update_job(db, job, user_id=admin_user.id)
        item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).first()

        assert _unresolved_update_failed_count(db, device.id) == 1

        # Další retry, který OPĚT selže (always_fail zůstává zapnuté) —
        # nesmí předčasně resolvnout UPDATE_FAILED jen proto, že proběhl pokus.
        retried_item = retry_job_item(db, item, user_id=admin_user.id)
        db.refresh(device)

        assert retried_item.status in (JobStatus.RETRYING, JobStatus.FAILED)
        assert device.sync_status == SyncStatus.OUT_OF_SYNC

        events = _update_failed_events(db, device.id)
        assert len(events) == 1
        assert events[0].is_resolved is False
    finally:
        simulator.clear_failure_injection(device.hardware_id)


# --- TEST 5 -----------------------------------------------------------------

def test_mere_return_online_without_update_workflow_does_not_resolve(db: Session, tenant, admin_user):
    """
    Přesně scénář z manuálního acceptance testu (SIM-DEV-0001): zařízení je
    OFFLINE, update selže kvůli offline (UPDATE_FAILED vznikne), zařízení se
    pak vrátí ONLINE čistě přes reconcile_offline_state (stejný mechanismus
    jako `celery_beat` poll) — BEZ jakéhokoliv nového update pokusu. ESL_OFFLINE
    se korektně resolvne, ale UPDATE_FAILED musí zůstat unresolved, protože
    resolve je svázaný výhradně s `process_job_item`'s potvrzeným IN_SYNC
    výsledkem, ne s reconciliací offline stavu.
    """
    product, device = _make_device_with_product(db, tenant, price=30.0, suffix="5")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        simulator.set_online(device.hardware_id, False)
        # process_job_item samo o sobě device.status nikdy nenastavuje (to dělá
        # výhradně confirm_device_state) — reálný scénář SIM-DEV-0001 měl
        # device.status už OFFLINE z dřívějšího pollu PŘED pokusem o update,
        # proto totéž zopakujeme zde.
        confirm_device_state(db, device)
        db.commit()
        assert device.status == ESLStatus.OFFLINE

        job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=admin_user.id, reason="MANUAL")
        process_update_job(db, job, user_id=admin_user.id)
        db.refresh(device)

        assert device.status == ESLStatus.OFFLINE
        assert device.sync_status == SyncStatus.OUT_OF_SYNC
        update_failed_events = _update_failed_events(db, device.id)
        assert len(update_failed_events) == 1
        assert update_failed_events[0].is_resolved is False

        # Zařízení se vrací ONLINE stejným mechanismem jako celery_beat poll —
        # ŽÁDNÝ nový update pokus se neposílá.
        simulator.set_online(device.hardware_id, True)
        confirm_device_state(db, device)
        db.commit()
        reconcile_offline_state(db, device)
        db.refresh(device)

        assert device.status == ESLStatus.ONLINE

        update_failed_events = _update_failed_events(db, device.id)
        assert len(update_failed_events) == 1
        assert update_failed_events[0].is_resolved is False, (
            "UPDATE_FAILED se NESMI resolvnout jen navratem ONLINE bez potvrzeneho update workflow"
        )
    finally:
        simulator.set_online(device.hardware_id, True)
