"""
Regresni testy pro opravu "recovery eventy nesmi byt otevrene incidenty"
(viz app/services/notification_service.py::emit_event `resolved` parametr a
notify_device_recovered/notify_battery_recovered/notify_offline_recovered).

TEST A: emit_event() beze zmeny — bez `resolved` parametru vznika stale
        is_resolved=False (zadne existujici volani se nesmi zmenit chovani).
TEST B: emit_event(resolved=True) vytvori rovnou vyresenou udalost.
TEST C: vsechny tri recovery/FYI notify funkce vytvareji is_resolved=True.
TEST D: aktivni-incident notify funkce (ESL_OFFLINE, LOW_BATTERY) nadale
        vytvareji is_resolved=False beze zmeny.
TEST E: GET /api/dashboard/events?unresolved_only=true NEVRACI recovery
        notifikace (jsou uz od vzniku resolved), ale VRACI stale otevreny
        incident.
TEST F: GET /api/dashboard/events (bez unresolved_only) recovery notifikaci
        stale obsahuje jako historicky resolved zaznam — nic se neztraci.
TEST G: GET /api/dashboard/summary.unresolved_events recovery notifikaci
        nezapocitava.
"""
import uuid

import pytest
from fastapi.testclient import TestClient

from app.main import app
from app.services.notification_service import (
    emit_event, notify_esl_offline, notify_low_battery,
    notify_device_recovered, notify_battery_recovered, notify_offline_recovered,
)

client = TestClient(app)


def _login(tenant_slug: str, email: str, password: str) -> str:
    resp = client.post("/api/auth/login", json={"tenant_slug": tenant_slug, "email": email, "password": password})
    assert resp.status_code == 200, resp.text
    return resp.json()["access_token"]


def _auth_headers(tenant, admin_user) -> dict:
    token = _login(tenant.slug, admin_user.email, "test1234")
    return {"Authorization": f"Bearer {token}"}


# --- TEST A/B ---------------------------------------------------------------

def test_emit_event_without_resolved_param_stays_unresolved(db, tenant):
    event = emit_event(
        db, tenant_id=tenant.id, event_type="DASHBOARD_TEST_DEFAULT",
        message="beze zmeny existujiciho volani", entity_type="ESLDevice", entity_id=str(uuid.uuid4()),
    )
    assert event.is_resolved is False


def test_emit_event_resolved_true_creates_already_resolved_row(db, tenant):
    event = emit_event(
        db, tenant_id=tenant.id, event_type="DASHBOARD_TEST_RESOLVED",
        message="jednorazova FYI", entity_type="ESLDevice", entity_id=str(uuid.uuid4()), resolved=True,
    )
    assert event.is_resolved is True


# --- TEST C -------------------------------------------------------------

def test_recovery_notify_functions_create_resolved_events(db, tenant):
    device_id = str(uuid.uuid4())

    device_recovered = notify_device_recovered(
        db, tenant_id=tenant.id, device_id=device_id, hardware_id="DASH-HW-C1", price=42.0,
    )
    assert device_recovered.is_resolved is True

    battery_recovered = notify_battery_recovered(
        db, tenant_id=tenant.id, device_id=device_id, hardware_id="DASH-HW-C1", percentage=80,
    )
    assert battery_recovered.is_resolved is True

    offline_recovered = notify_offline_recovered(
        db, tenant_id=tenant.id, device_id=device_id, hardware_id="DASH-HW-C1",
    )
    assert offline_recovered.is_resolved is True


# --- TEST D -------------------------------------------------------------

def test_active_incident_notify_functions_stay_unresolved(db, tenant):
    device_id = str(uuid.uuid4())

    offline_event = notify_esl_offline(db, tenant_id=tenant.id, device_id=device_id, hardware_id="DASH-HW-D1")
    assert offline_event.is_resolved is False

    low_battery_event = notify_low_battery(
        db, tenant_id=tenant.id, device_id=device_id, hardware_id="DASH-HW-D1", percentage=5,
    )
    assert low_battery_event.is_resolved is False


# --- TEST E/F/G -----------------------------------------------------------

def test_dashboard_unresolved_events_excludes_recovery_but_keeps_open_incident(db, tenant, admin_user):
    headers = _auth_headers(tenant, admin_user)
    device_id = str(uuid.uuid4())

    notify_esl_offline(db, tenant_id=tenant.id, device_id=device_id, hardware_id="DASH-HW-E1")
    notify_offline_recovered(db, tenant_id=tenant.id, device_id=device_id, hardware_id="DASH-HW-E1")

    resp = client.get("/api/dashboard/events?unresolved_only=true&limit=200", headers=headers)
    assert resp.status_code == 200
    rows_for_device = [e for e in resp.json() if e["entity_id"] == device_id]
    types = {e["event_type"] for e in rows_for_device}

    assert "ESL_OFFLINE" in types, "Skutecny otevreny incident musi v nevyresenych zustat viditelny"
    assert "DEVICE_ONLINE_RECOVERED" not in types, (
        "Recovery notifikace vznika rovnou jako resolved a NESMI se objevit "
        "v unresolved_only vypisu (byla by nesmyslna 'otevrena udalost' k rucnimu Vyreseno)"
    )


def test_dashboard_all_events_still_contains_resolved_recovery_row(db, tenant, admin_user):
    headers = _auth_headers(tenant, admin_user)
    device_id = str(uuid.uuid4())

    notify_offline_recovered(db, tenant_id=tenant.id, device_id=device_id, hardware_id="DASH-HW-F1")

    resp = client.get("/api/dashboard/events?limit=200", headers=headers)
    assert resp.status_code == 200
    matching = [e for e in resp.json() if e["entity_id"] == device_id and e["event_type"] == "DEVICE_ONLINE_RECOVERED"]
    assert len(matching) == 1, "Recovery udalost se nesmi ztratit z historie, jen uz vznika jako resolved"
    assert matching[0]["is_resolved"] is True


def test_dashboard_summary_unresolved_count_excludes_recovery_notification(db, tenant, admin_user):
    headers = _auth_headers(tenant, admin_user)

    before = client.get("/api/dashboard/summary", headers=headers)
    assert before.status_code == 200
    before_count = before.json()["unresolved_events"]

    notify_offline_recovered(db, tenant_id=tenant.id, device_id=str(uuid.uuid4()), hardware_id="DASH-HW-G1")

    after = client.get("/api/dashboard/summary", headers=headers)
    assert after.status_code == 200
    assert after.json()["unresolved_events"] == before_count, (
        "Jednorazova recovery notifikace nesmi zvysit pocet 'Nevyresenych udalosti' na dashboardu"
    )
