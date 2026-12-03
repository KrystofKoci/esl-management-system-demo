"""
Testy OFFLINE ALERT LIFECYCLE (viz
app/services/esl_update_service.py::reconcile_offline_state a
app/worker.py::poll_device_states).

Reprodukují a ověřují opravu STEJNÉ třídy problému jako u battery lifecycle
(viz tests/test_esl_battery_lifecycle.py), tentokrát pro `ESL_OFFLINE`:
  1) DUPLICITNÍ ESL_OFFLINE eventy pro stejný nevyřešený incident (race mezi
     dvěma souběžnými health-checky — viz TEST G).
  2) Chybějící automatické vyřešení (`is_resolved`) při návratu zařízení
     online, kvůli kterému by starý event mohl být omylem znovupoužit jako
     nový incident (viz TEST D) a nová epizoda výpadku by se vůbec neprojevila.

Na rozdíl od battery lifecycle je OFFLINE/ONLINE binární stav (žádná
hystereze mezi dvěma prahy) — `reconcile_offline_state` navíc NIKDY
nezasahuje do `device.status`/`sync_status`, ty už nastavil
`confirm_device_state` PŘED jejím zavoláním.

Většina testů volá `confirm_device_state` + `reconcile_offline_state` PŘÍMO
(přes lokální helper `_poll_one_device`) — jsou to STEJNÉ produkční funkce,
jaké volá `app.worker.poll_device_states` pro KAŽDÉ zařízení. TEST A navíc
jednou zavolá `poll_device_states()` jako celek, aby ověřil i samotné
zapojení (wiring) do beat tasku.

TEST A: základní detekce — zařízení jde OFFLINE -> status OFFLINE + právě
        1 nevyřešený ESL_OFFLINE event.
TEST B: dedup — opakovaný poll při zařízení stále OFFLINE nevytváří duplicity.
TEST C: recovery — zařízení se vrátí ONLINE -> původní event resolved +
        vznikne jednorázová DEVICE_ONLINE_RECOVERED notifikace.
TEST D: nový incident — po recovery zařízení znovu vypadne -> nový event,
        starý resolved zůstává zachovaný (nepřepsaný/znovupoužitý).
TEST E: nezávislost na battery lifecycle — zařízení se vrátí online, zatímco
        je STÁLE LOW_BATTERY: ESL_OFFLINE se resolvne a DEVICE_ONLINE_RECOVERED
        se pošle, ale device.status je LOW_BATTERY (ne ONLINE) a LOW_BATTERY
        event zůstává nedotčený (dvě nezávislé dimenze, viz docstring
        `reconcile_offline_state`: "PROČ PŘED reconcile_battery_state...").
TEST F: multi-device — jeden reconciliation průchod vyhodnotí každé zařízení
        nezávisle.
TEST G (bonus, analogicky k TEST I u battery): race — dva SKUTEČNĚ souběžné
        běhy `reconcile_offline_state` (dvě nezávislé DB session ve dvou
        threadech) nad stejným OFFLINE zařízením vytvoří nejvýš JEDEN event.
"""
import uuid

import pytest
from sqlalchemy.orm import Session

from app.models.esl import ESLDevice, ESLStatus
from app.models.audit import SystemEvent
from app.services.esl_update_service import confirm_device_state, reconcile_offline_state, reconcile_battery_state
from app.adapters.esl.registry import get_adapter
from app.adapters.esl.simulator import SimulatorAdapter


def _make_bare_device(db: Session, tenant, *, suffix: str = "") -> ESLDevice:
    """Zařízení BEZ přiřazeného produktu — offline alert lifecycle se ceny
    vůbec netýká (na rozdíl od offline RECOVERY, viz tests/test_esl_offline_recovery.py)."""
    hw_id = f"OFFLINE-ALERT-{suffix}-{uuid.uuid4().hex[:8]}"
    device = ESLDevice(
        tenant_id=tenant.id, hardware_id=hw_id, adapter_type="simulator",
        display_width=296, display_height=128, status=ESLStatus.UNKNOWN,
    )
    db.add(device)
    db.commit()
    db.refresh(device)
    return device


def _poll_one_device(db: Session, device: ESLDevice) -> None:
    """Přesně ta samá dvojice volání, jakou `app.worker.poll_device_states`
    dělá pro KAŽDÉ zařízení (confirm_device_state -> reconcile_offline_state),
    jen bez iterování přes všechna ostatní (napříč běhy nasbíraná) zařízení."""
    confirm_device_state(db, device)
    db.commit()
    reconcile_offline_state(db, device)


def _offline_events(db: Session, device_id) -> list[SystemEvent]:
    return (
        db.query(SystemEvent)
        .filter(
            SystemEvent.entity_type == "ESLDevice",
            SystemEvent.entity_id == str(device_id),
            SystemEvent.event_type == "ESL_OFFLINE",
        )
        .order_by(SystemEvent.timestamp.asc())
        .all()
    )


def _unresolved_offline_count(db: Session, device_id) -> int:
    return sum(1 for e in _offline_events(db, device_id) if not e.is_resolved)


def _recovered_events(db: Session, device_id) -> list[SystemEvent]:
    return (
        db.query(SystemEvent)
        .filter(
            SystemEvent.entity_type == "ESLDevice",
            SystemEvent.entity_id == str(device_id),
            SystemEvent.event_type == "DEVICE_ONLINE_RECOVERED",
        )
        .order_by(SystemEvent.timestamp.asc())
        .all()
    )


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


# --- TEST A ---------------------------------------------------------------

def test_offline_detection_creates_status_and_event(db: Session, tenant, admin_user):
    from app.worker import poll_device_states

    device = _make_bare_device(db, tenant, suffix="A")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        simulator.set_online(device.hardware_id, True)
        poll_device_states()  # celý produkční task — ověří i wiring

        db.refresh(device)
        assert device.status == ESLStatus.ONLINE
        assert _unresolved_offline_count(db, device.id) == 0

        simulator.set_online(device.hardware_id, False)
        poll_device_states()

        db.refresh(device)
        assert device.status == ESLStatus.OFFLINE
        events = _offline_events(db, device.id)
        assert len(events) == 1
        assert events[0].is_resolved is False
    finally:
        simulator.set_online(device.hardware_id, True)


# --- TEST B ---------------------------------------------------------------

def test_offline_repeated_poll_does_not_duplicate_event(db: Session, tenant, admin_user):
    device = _make_bare_device(db, tenant, suffix="B")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        simulator.set_online(device.hardware_id, False)
        _poll_one_device(db, device)
        db.refresh(device)
        assert device.status == ESLStatus.OFFLINE
        assert _unresolved_offline_count(db, device.id) == 1

        for _ in range(3):
            _poll_one_device(db, device)
            db.refresh(device)
            assert device.status == ESLStatus.OFFLINE
            assert _unresolved_offline_count(db, device.id) == 1
    finally:
        simulator.set_online(device.hardware_id, True)


# --- TEST C ---------------------------------------------------------------

def test_offline_recovers_and_resolves_event(db: Session, tenant, admin_user):
    device = _make_bare_device(db, tenant, suffix="C")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        simulator.set_online(device.hardware_id, False)
        _poll_one_device(db, device)
        db.refresh(device)
        assert device.status == ESLStatus.OFFLINE
        events = _offline_events(db, device.id)
        assert len(events) == 1
        original_event_id = events[0].id
        assert events[0].is_resolved is False
        assert len(_recovered_events(db, device.id)) == 0

        simulator.set_online(device.hardware_id, True)
        _poll_one_device(db, device)
        db.refresh(device)
        assert device.status == ESLStatus.ONLINE

        events = _offline_events(db, device.id)
        assert len(events) == 1
        assert events[0].id == original_event_id
        assert events[0].is_resolved is True

        recovered = _recovered_events(db, device.id)
        assert len(recovered) == 1, "Ocekavana prave jedna DEVICE_ONLINE_RECOVERED notifikace"
        assert recovered[0].is_resolved is True, (
            "DEVICE_ONLINE_RECOVERED je jednorazove FYI o JIZ hotove naprave, "
            "nesmi vzniknout jako otevreny incident (viz notify_offline_recovered)"
        )
    finally:
        simulator.set_online(device.hardware_id, True)


# --- TEST D ---------------------------------------------------------------

def test_offline_new_outage_after_recovery_creates_new_incident(db: Session, tenant, admin_user):
    device = _make_bare_device(db, tenant, suffix="D")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        simulator.set_online(device.hardware_id, False)
        _poll_one_device(db, device)
        old_event_id = _offline_events(db, device.id)[0].id

        simulator.set_online(device.hardware_id, True)
        _poll_one_device(db, device)
        db.refresh(device)
        assert device.status == ESLStatus.ONLINE

        simulator.set_online(device.hardware_id, False)
        _poll_one_device(db, device)
        db.refresh(device)
        assert device.status == ESLStatus.OFFLINE

        events = _offline_events(db, device.id)
        assert len(events) == 2, "Ocekavany PRESNE 2 eventy (stary resolved + novy unresolved)"
        by_id = {e.id: e for e in events}
        assert old_event_id in by_id
        assert by_id[old_event_id].is_resolved is True  # stary zustava resolved, NEPREPSANY

        new_events = [e for e in events if e.id != old_event_id]
        assert len(new_events) == 1
        assert new_events[0].is_resolved is False

        # dve nezavisle epizody -> dve DEVICE_ONLINE_RECOVERED notifikace (jedna z prvni recovery).
        recovered = _recovered_events(db, device.id)
        assert len(recovered) == 1
        assert recovered[0].is_resolved is True
    finally:
        simulator.set_online(device.hardware_id, True)


# --- TEST E ---------------------------------------------------------------

def test_offline_recovery_independent_of_battery_lifecycle(db: Session, tenant, admin_user):
    """
    Zařízení je OFFLINE a MÁ (z dřívějška, viz nastavení níže) baterii pod
    warning thresholdem. Návrat online musí ESL_OFFLINE vyřešit a poslat
    DEVICE_ONLINE_RECOVERED, ALE `device.status` skončí LOW_BATTERY (ne
    ONLINE) a LOW_BATTERY event zůstává nedotčený — obě dimenze (offline
    lifecycle, battery lifecycle) se navzájem NESMÍ blokovat ani přepisovat
    (viz docstring `reconcile_offline_state`, sekce "PROČ PŘED
    reconcile_battery_state/reconcile_device_after_recovery").
    """
    device = _make_bare_device(db, tenant, suffix="E")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        simulator.set_battery(device.hardware_id, 9)  # pod warning(15)
        simulator.set_online(device.hardware_id, False)
        confirm_device_state(db, device)
        db.commit()
        reconcile_offline_state(db, device)
        db.refresh(device)
        assert device.status == ESLStatus.OFFLINE
        assert _unresolved_offline_count(db, device.id) == 1
        # battery lifecycle se OFFLINE zarizeni vubec netyka (reconcile_battery_state
        # ma vlastni OFFLINE guard) — v tomto testu ji ani nevolame, presne jako worker.py.

        simulator.set_online(device.hardware_id, True)  # baterie porad 9 %
        confirm_device_state(db, device)
        db.commit()
        reconcile_offline_state(db, device)
        reconcile_battery_state(db, device)

        db.refresh(device)
        assert device.status == ESLStatus.LOW_BATTERY, "Zarizeni je zpet dosazitelne, ale porad s nizkou baterii"
        assert _unresolved_offline_count(db, device.id) == 0
        recovered = _recovered_events(db, device.id)
        assert len(recovered) == 1
        assert recovered[0].is_resolved is True

        battery_events = _low_battery_events(db, device.id)
        assert len(battery_events) == 1
        assert battery_events[0].is_resolved is False
    finally:
        simulator.set_online(device.hardware_id, True)
        simulator.set_battery(device.hardware_id, 90)


# --- TEST F ---------------------------------------------------------------

def test_multi_device_offline_reconciliation_is_independent(db: Session, tenant, admin_user):
    device_a = _make_bare_device(db, tenant, suffix="F-A")
    device_b = _make_bare_device(db, tenant, suffix="F-B")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        simulator.set_online(device_a.hardware_id, True)
        simulator.set_online(device_b.hardware_id, False)

        for d in (device_a, device_b):
            _poll_one_device(db, d)

        db.refresh(device_a)
        db.refresh(device_b)

        assert device_a.status == ESLStatus.ONLINE
        assert _unresolved_offline_count(db, device_a.id) == 0

        assert device_b.status == ESLStatus.OFFLINE
        assert _unresolved_offline_count(db, device_b.id) == 1
    finally:
        for d in (device_a, device_b):
            simulator.set_online(d.hardware_id, True)


# --- TEST G (bonus, analogicky k TEST I u battery) -------------------------

def test_offline_reconciliation_race_two_concurrent_runs_create_only_one_event(db: Session, tenant, admin_user):
    """
    Dvě SKUTEČNĚ samostatné DB session (SessionLocal) ve dvou threadech,
    synchronizované přes threading.Barrier, aby obě volání
    `reconcile_offline_state()` opravdu závodila o stejný řádek zařízení
    v Postgres.
    """
    import threading

    from app.db.session import SessionLocal

    device = _make_bare_device(db, tenant, suffix="G")
    device_id = device.id
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        simulator.set_online(device.hardware_id, False)
        device.status = ESLStatus.OFFLINE
        db.commit()

        results: list = []
        errors: list = []
        barrier = threading.Barrier(2)

        def worker() -> None:
            session = SessionLocal()
            try:
                dev = session.get(ESLDevice, device_id)
                barrier.wait(timeout=5)
                reconcile_offline_state(session, dev)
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

        events = _offline_events(db, device_id)
        assert len(events) == 1, f"Ocekavan prave jeden ESL_OFFLINE event, skutecnost: {len(events)}"
        assert events[0].is_resolved is False
    finally:
        simulator.set_online(device.hardware_id, True)
