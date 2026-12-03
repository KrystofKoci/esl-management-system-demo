"""
Testy BATTERY MONITORING + ALERT LIFECYCLE (viz
app/services/esl_update_service.py::reconcile_battery_state a
app/worker.py::poll_device_states).

Reprodukují a ověřují opravu dvou historicky pozorovaných problémů:
  1) DUPLICITNÍ LOW_BATTERY eventy pro stejný nevyřešený incident (race mezi
     dvěma souběžnými health-checky — viz TEST I).
  2) Chybějící automatické vyřešení (`is_resolved`) při zotavení baterie,
     kvůli kterému by starý event mohl být omylem znovupoužit jako nový
     incident (viz TEST D).

Většina testů volá `confirm_device_state` + `reconcile_battery_state` PŘÍMO
(přes lokální helper `_poll_one_device`) — jsou to STEJNÉ produkční funkce,
jaké volá `app.worker.poll_device_states` pro KAŽDÉ zařízení, jen bez
zbytečného iterování přes všechna (napříč běhy nasbíraná) zařízení v testovací
DB. TEST A navíc jednou zavolá `poll_device_states()` jako celek, aby ověřil
i samotné zapojení (wiring) do beat tasku.

TEST A: základní detekce — pokles pod warning threshold -> LOW_BATTERY status
        + právě 1 nevyřešený event.
TEST B: dedup — opakovaný poll při stále nízké baterii nevytváří duplicity.
TEST C: recovery — baterie nad recovery threshold -> ONLINE, původní event
        resolved.
TEST D: nový incident — po recovery baterie znovu klesne -> nový event,
        starý resolved zůstává zachovaný (nepřepsaný/znovupoužitý).
TEST E: hystereze — mezi warning a recovery threshold zůstává LOW_BATTERY,
        žádný nový event.
TEST F: LOW_BATTERY neblokuje update ceny (regresní test existujícího,
        již správného chování).
TEST G: OFFLINE má přednost — offline zařízení se battery lifecycle vůbec
        nedotkne; po návratu online se stejný nevyřešený incident nezdvojí.
TEST H: multi-device — jeden reconciliation průchod vyhodnotí každé zařízení
        nezávisle.
TEST I (bonus, nad rámec A–H, viz bod 7 zprávy): race — dva SKUTEČNĚ
        souběžné běhy `reconcile_battery_state` (dvě nezávislé DB session ve
        dvou threadech) nad stejným zařízením vytvoří nejvýš JEDEN event.
"""
import uuid

import pytest
from sqlalchemy.orm import Session

from app.models.esl import (
    ESLDevice, ESLTemplate, ESLTemplateVersion, ESLStatus, JobStatus, SyncStatus, ESLUpdateJobItem,
)
from app.models.product import Product
from app.models.audit import SystemEvent
from app.services.esl_update_service import (
    create_update_job, process_update_job, confirm_device_state, reconcile_battery_state,
)
from app.adapters.esl.registry import get_adapter
from app.adapters.esl.simulator import SimulatorAdapter


def _make_bare_device(db: Session, tenant, *, suffix: str = "") -> ESLDevice:
    """Zařízení BEZ přiřazeného produktu — pro testy, které se týkají pouze
    battery lifecycle a nepotřebují cenovou synchronizaci (viz TEST F pro
    opačný případ)."""
    hw_id = f"BATTERY-{suffix}-{uuid.uuid4().hex[:8]}"
    device = ESLDevice(
        tenant_id=tenant.id, hardware_id=hw_id, adapter_type="simulator",
        display_width=296, display_height=128, status=ESLStatus.UNKNOWN,
    )
    db.add(device)
    db.commit()
    db.refresh(device)
    return device


def _make_device_with_product(db: Session, tenant, price: float, *, suffix: str = ""):
    product = Product(tenant_id=tenant.id, name=f"Battery Lifecycle Product {suffix}", base_price=price, currency="CZK")
    db.add(product)
    template = ESLTemplate(tenant_id=tenant.id, name=f"Battery Lifecycle Template {suffix}", display_width=296, display_height=128)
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

    hw_id = f"BATTERY-{suffix}-{uuid.uuid4().hex[:8]}"
    device = ESLDevice(
        tenant_id=tenant.id, hardware_id=hw_id, adapter_type="simulator",
        display_width=296, display_height=128, assigned_product_id=product.id,
        assigned_template_id=template.id, status=ESLStatus.UNKNOWN,
    )
    db.add(device)
    db.commit()
    db.refresh(device)
    return product, device


def _poll_one_device(db: Session, device: ESLDevice) -> None:
    """Přesně ta samá dvojice volání, jakou `app.worker.poll_device_states`
    dělá pro KAŽDÉ zařízení (confirm_device_state -> reconcile_battery_state),
    jen bez iterování přes všechna ostatní (napříč běhy nasbíraná) zařízení."""
    confirm_device_state(db, device)
    db.commit()
    reconcile_battery_state(db, device)


def _low_battery_events(db: Session, device_id) -> list[SystemEvent]:
    return (
        db.query(SystemEvent)
        .filter(
            SystemEvent.entity_type == "ESLDevice",
            SystemEvent.entity_id == str(device_id),
            SystemEvent.event_type == "LOW_BATTERY",
        )
        .order_by(SystemEvent.timestamp.asc())
        .all()
    )


def _unresolved_low_battery_count(db: Session, device_id) -> int:
    return sum(1 for e in _low_battery_events(db, device_id) if not e.is_resolved)


def _battery_recovered_events(db: Session, device_id) -> list[SystemEvent]:
    return (
        db.query(SystemEvent)
        .filter(
            SystemEvent.entity_type == "ESLDevice",
            SystemEvent.entity_id == str(device_id),
            SystemEvent.event_type == "BATTERY_RECOVERED",
        )
        .order_by(SystemEvent.timestamp.asc())
        .all()
    )


# --- TEST A ---------------------------------------------------------------

def test_low_battery_detection_creates_status_and_event(db: Session, tenant, admin_user):
    from app.worker import poll_device_states

    device = _make_bare_device(db, tenant, suffix="A")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        simulator.set_online(device.hardware_id, True)
        simulator.set_battery(device.hardware_id, 90)
        poll_device_states()  # celý produkční task — ověří i wiring

        db.refresh(device)
        assert device.status == ESLStatus.ONLINE
        assert device.battery_percentage == 90
        assert _unresolved_low_battery_count(db, device.id) == 0

        simulator.set_battery(device.hardware_id, 9)
        poll_device_states()

        db.refresh(device)
        assert device.status == ESLStatus.LOW_BATTERY
        assert device.battery_percentage == 9
        events = _low_battery_events(db, device.id)
        assert len(events) == 1
        assert events[0].is_resolved is False
        assert events[0].payload.get("battery_percentage") == 9
    finally:
        simulator.set_online(device.hardware_id, True)
        simulator.set_battery(device.hardware_id, 90)


# --- TEST B ---------------------------------------------------------------

def test_low_battery_repeated_poll_does_not_duplicate_event(db: Session, tenant, admin_user):
    device = _make_bare_device(db, tenant, suffix="B")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        simulator.set_battery(device.hardware_id, 8)
        _poll_one_device(db, device)
        db.refresh(device)
        assert device.status == ESLStatus.LOW_BATTERY
        assert _unresolved_low_battery_count(db, device.id) == 1

        for _ in range(3):
            _poll_one_device(db, device)
            db.refresh(device)
            assert device.status == ESLStatus.LOW_BATTERY
            assert _unresolved_low_battery_count(db, device.id) == 1
    finally:
        simulator.set_online(device.hardware_id, True)
        simulator.set_battery(device.hardware_id, 90)


# --- TEST C ---------------------------------------------------------------

def test_low_battery_recovers_and_resolves_event(db: Session, tenant, admin_user):
    device = _make_bare_device(db, tenant, suffix="C")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        simulator.set_battery(device.hardware_id, 9)
        _poll_one_device(db, device)
        db.refresh(device)
        assert device.status == ESLStatus.LOW_BATTERY
        events = _low_battery_events(db, device.id)
        assert len(events) == 1
        original_event_id = events[0].id
        assert events[0].is_resolved is False

        simulator.set_battery(device.hardware_id, 30)  # >= RECOVERY(20)
        _poll_one_device(db, device)
        db.refresh(device)
        assert device.status == ESLStatus.ONLINE

        events = _low_battery_events(db, device.id)
        assert len(events) == 1
        assert events[0].id == original_event_id
        assert events[0].is_resolved is True

        recovered = _battery_recovered_events(db, device.id)
        assert len(recovered) == 1, "Ocekavana prave jedna BATTERY_RECOVERED notifikace"
        assert recovered[0].is_resolved is True, (
            "BATTERY_RECOVERED je jednorazove FYI o JIZ hotove naprave, "
            "nesmi vzniknout jako otevreny incident (viz notify_battery_recovered)"
        )
    finally:
        simulator.set_online(device.hardware_id, True)
        simulator.set_battery(device.hardware_id, 90)


# --- TEST D ---------------------------------------------------------------

def test_low_battery_new_drop_after_recovery_creates_new_incident(db: Session, tenant, admin_user):
    device = _make_bare_device(db, tenant, suffix="D")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        simulator.set_battery(device.hardware_id, 9)
        _poll_one_device(db, device)
        old_event_id = _low_battery_events(db, device.id)[0].id

        simulator.set_battery(device.hardware_id, 30)
        _poll_one_device(db, device)
        db.refresh(device)
        assert device.status == ESLStatus.ONLINE

        simulator.set_battery(device.hardware_id, 7)
        _poll_one_device(db, device)
        db.refresh(device)
        assert device.status == ESLStatus.LOW_BATTERY

        events = _low_battery_events(db, device.id)
        assert len(events) == 2, "Ocekavany PRESNE 2 eventy (stary resolved + novy unresolved)"
        by_id = {e.id: e for e in events}
        assert old_event_id in by_id
        assert by_id[old_event_id].is_resolved is True  # stary zustava resolved, NEPREPSANY

        new_events = [e for e in events if e.id != old_event_id]
        assert len(new_events) == 1
        assert new_events[0].is_resolved is False

        # dve nezavisle epizody -> dve BATTERY_RECOVERED notifikace (jedna z prvni recovery).
        recovered = _battery_recovered_events(db, device.id)
        assert len(recovered) == 1
        assert recovered[0].is_resolved is True
    finally:
        simulator.set_online(device.hardware_id, True)
        simulator.set_battery(device.hardware_id, 90)


# --- TEST E ---------------------------------------------------------------

def test_low_battery_hysteresis_keeps_low_between_thresholds(db: Session, tenant, admin_user):
    device = _make_bare_device(db, tenant, suffix="E")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        # tesne pod warning(15) -> LOW
        simulator.set_battery(device.hardware_id, 14)
        _poll_one_device(db, device)
        db.refresh(device)
        assert device.status == ESLStatus.LOW_BATTERY
        assert _unresolved_low_battery_count(db, device.id) == 1
        event_id = _low_battery_events(db, device.id)[0].id

        # mezi warning(15) a recovery(20) -> STALE LOW BATTERY, zadny novy event
        simulator.set_battery(device.hardware_id, 17)
        _poll_one_device(db, device)
        db.refresh(device)
        assert device.status == ESLStatus.LOW_BATTERY
        events = _low_battery_events(db, device.id)
        assert len(events) == 1
        assert events[0].id == event_id
        assert events[0].is_resolved is False

        # >= recovery(20) -> ONLINE, event resolved
        simulator.set_battery(device.hardware_id, 21)
        _poll_one_device(db, device)
        db.refresh(device)
        assert device.status == ESLStatus.ONLINE
        events = _low_battery_events(db, device.id)
        assert len(events) == 1
        assert events[0].id == event_id
        assert events[0].is_resolved is True

        recovered = _battery_recovered_events(db, device.id)
        assert len(recovered) == 1
        assert recovered[0].is_resolved is True
    finally:
        simulator.set_online(device.hardware_id, True)
        simulator.set_battery(device.hardware_id, 90)


# --- TEST F ---------------------------------------------------------------

def test_low_battery_device_still_accepts_price_update(db: Session, tenant, admin_user):
    """Regresní test: LOW_BATTERY NESMÍ blokovat update ceny (bod 4 zprávy —
    dnes už tak funguje, tento test to zamyká jako garanci do budoucna)."""
    product, device = _make_device_with_product(db, tenant, price=45.0, suffix="F")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        job1 = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=admin_user.id, reason="MANUAL")
        process_update_job(db, job1, user_id=admin_user.id)
        db.refresh(device)
        assert device.sync_status == SyncStatus.IN_SYNC

        simulator.set_battery(device.hardware_id, 9)
        _poll_one_device(db, device)
        db.refresh(device)
        assert device.status == ESLStatus.LOW_BATTERY

        new_price = 55.0
        product.base_price = new_price
        db.commit()
        job2 = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=admin_user.id, reason="MANUAL")
        process_update_job(db, job2, user_id=admin_user.id)

        db.refresh(device)
        db.refresh(job2)
        item2 = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job2.id).first()
        db.refresh(item2)

        assert item2.status == JobStatus.SUCCESS, f"LOW_BATTERY zarizeni MUSI dal prijimat update: {item2.last_error}"
        assert device.actual_price == new_price == device.desired_price
        assert device.sync_status == SyncStatus.IN_SYNC
        # battery health a sync_status jsou nezavisle rozmery — status
        # zustava LOW_BATTERY, i kdyz update ceny uspel.
        assert device.status == ESLStatus.LOW_BATTERY
    finally:
        simulator.clear_failure_injection(device.hardware_id)
        simulator.set_battery(device.hardware_id, 90)


# --- TEST G ---------------------------------------------------------------

def test_offline_takes_precedence_and_no_duplicate_incident_on_return(db: Session, tenant, admin_user):
    device = _make_bare_device(db, tenant, suffix="G")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        simulator.set_battery(device.hardware_id, 9)
        _poll_one_device(db, device)
        db.refresh(device)
        assert device.status == ESLStatus.LOW_BATTERY
        assert _unresolved_low_battery_count(db, device.id) == 1
        event_id = _low_battery_events(db, device.id)[0].id

        simulator.set_online(device.hardware_id, False)
        _poll_one_device(db, device)
        db.refresh(device)
        assert device.status == ESLStatus.OFFLINE
        # existujici LOW_BATTERY incident se NEDOTKL (ani nevznikl novy, ani se neresolvnul)
        events = _low_battery_events(db, device.id)
        assert len(events) == 1
        assert events[0].id == event_id
        assert events[0].is_resolved is False

        simulator.set_online(device.hardware_id, True)  # baterie porad 9 %
        _poll_one_device(db, device)
        db.refresh(device)
        assert device.status == ESLStatus.LOW_BATTERY
        events = _low_battery_events(db, device.id)
        # STALE STEJNY incident — zadny duplicate
        assert len(events) == 1
        assert events[0].id == event_id
    finally:
        simulator.set_online(device.hardware_id, True)
        simulator.set_battery(device.hardware_id, 90)


# --- TEST H ---------------------------------------------------------------

def test_multi_device_battery_reconciliation_is_independent(db: Session, tenant, admin_user):
    device_a = _make_bare_device(db, tenant, suffix="H-A")
    device_b = _make_bare_device(db, tenant, suffix="H-B")
    device_c = _make_bare_device(db, tenant, suffix="H-C")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        simulator.set_battery(device_a.hardware_id, 90)
        simulator.set_battery(device_b.hardware_id, 8)
        simulator.set_battery(device_c.hardware_id, 8)
        simulator.set_online(device_c.hardware_id, False)

        for d in (device_a, device_b, device_c):
            _poll_one_device(db, d)

        db.refresh(device_a)
        db.refresh(device_b)
        db.refresh(device_c)

        assert device_a.status == ESLStatus.ONLINE
        assert _unresolved_low_battery_count(db, device_a.id) == 0

        assert device_b.status == ESLStatus.LOW_BATTERY
        assert _unresolved_low_battery_count(db, device_b.id) == 1

        assert device_c.status == ESLStatus.OFFLINE
        assert _unresolved_low_battery_count(db, device_c.id) == 0  # offline -> vubec se nevyhodnocuje
    finally:
        for d in (device_a, device_b, device_c):
            simulator.set_online(d.hardware_id, True)
            simulator.set_battery(d.hardware_id, 90)


# --- TEST I (bonus, viz bod 7 zprávy) --------------------------------------

def test_battery_reconciliation_race_two_concurrent_runs_create_only_one_event(db: Session, tenant, admin_user):
    """
    Nad rámec explicitně vyjmenovaných testů A–H (viz bod 7 zprávy: "Prověř
    situaci, kdy dva health-checky zpracují stejné zařízení téměř současně").
    Dvě SKUTEČNĚ samostatné DB session (SessionLocal) ve dvou threadech,
    synchronizované přes threading.Barrier, aby obě volání
    `reconcile_battery_state()` opravdu závodila o stejný řádek zařízení
    v Postgres.
    """
    import threading

    from app.db.session import SessionLocal

    device = _make_bare_device(db, tenant, suffix="I")
    device_id = device.id
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        simulator.set_online(device.hardware_id, True)
        simulator.set_battery(device.hardware_id, 8)
        device.status = ESLStatus.ONLINE
        device.battery_percentage = 8
        db.commit()

        results: list = []
        errors: list = []
        barrier = threading.Barrier(2)

        def worker() -> None:
            session = SessionLocal()
            try:
                dev = session.get(ESLDevice, device_id)
                barrier.wait(timeout=5)
                reconcile_battery_state(session, dev)
                results.append(True)
            except Exception as exc:  # noqa: BLE001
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
        assert len(results) == 2

        events = _low_battery_events(db, device_id)
        assert len(events) == 1, f"Ocekavan prave jeden LOW_BATTERY event, skutecnost: {len(events)}"
        assert events[0].is_resolved is False
    finally:
        simulator.set_online(device.hardware_id, True)
        simulator.set_battery(device.hardware_id, 90)
