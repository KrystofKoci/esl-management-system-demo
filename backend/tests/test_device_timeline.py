"""
Testy DEVICE HISTORY / EVENT TIMELINE (viz app/services/timeline_service.py
a GET /api/esl/{device_id}/timeline v app/api/routes/esl.py).

Timeline se skládá VÝHRADNĚ ze dvou už existujících zdrojů — SystemEvent
(provozní alerty s lifecyclem) a AuditLog (append-only, teď obohacený o
job_id/job_item_id/attempt v `esl_update_service.process_job_item`, viz
claude/device-history-timeline-esl.md) — ŽÁDNÝ nový model/tabulka/migrace.

TEST A: timeline combines sources — SystemEvent + AuditLog pro jedno zařízení,
        endpoint (service funkce) vrátí obojí, správné chronologické řazení.
TEST B: newest first.
TEST C: pagination (limit/offset), total odpovídá součtu, stránky se nepřekrývají.
TEST D: device isolation — timeline zařízení A neobsahuje data zařízení B.
TEST E: tenant isolation — tenant 1 nesmí přes HTTP endpoint přečíst timeline
        zařízení tenantu 2 (404, ne prázdný seznam).
TEST F: resolved events stay visible — resolved LOW_BATTERY/OFFLINE event
        zůstává v timeline i po vyřešení.
TEST G: failed + recovery history — původní FAILED update (vyčerpaný retry)
        a pozdější AUTO_RECONCILIATION SUCCESS jsou OBA v timeline zároveň.
TEST H: retry/attempt history — každý pokus (i failed) je samostatná položka
        se správným attempt číslem, následný SUCCESS viditelný.
"""
import uuid

import pytest
from sqlalchemy.orm import Session

from app.models.esl import (
    ESLDevice, ESLTemplate, ESLTemplateVersion, ESLStatus, JobStatus, SyncStatus,
)
from app.models.tenant import Tenant
from app.services.esl_update_service import (
    create_update_job, process_update_job, retry_job_item,
    confirm_device_state, reconcile_offline_state, reconcile_battery_state,
)
from app.services.timeline_service import build_device_timeline, SOURCE_SYSTEM_EVENT, SOURCE_AUDIT_LOG
from app.adapters.esl.registry import get_adapter
from app.adapters.esl.simulator import SimulatorAdapter


def _make_device_with_product(db: Session, tenant, price: float, *, suffix: str = ""):
    from app.models.product import Product

    product = Product(tenant_id=tenant.id, name=f"Timeline Product {suffix}", base_price=price, currency="CZK")
    db.add(product)
    template = ESLTemplate(tenant_id=tenant.id, name=f"Timeline Template {suffix}", display_width=296, display_height=128)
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

    hw_id = f"TIMELINE-{suffix}-{uuid.uuid4().hex[:8]}"
    device = ESLDevice(
        tenant_id=tenant.id, hardware_id=hw_id, adapter_type="simulator",
        display_width=296, display_height=128, assigned_product_id=product.id,
        assigned_template_id=template.id, status=ESLStatus.UNKNOWN,
    )
    db.add(device)
    db.commit()
    db.refresh(device)
    return product, device


def _make_bare_device(db: Session, tenant, *, suffix: str = "") -> ESLDevice:
    hw_id = f"TIMELINE-BARE-{suffix}-{uuid.uuid4().hex[:8]}"
    device = ESLDevice(
        tenant_id=tenant.id, hardware_id=hw_id, adapter_type="simulator",
        display_width=296, display_height=128, status=ESLStatus.UNKNOWN,
    )
    db.add(device)
    db.commit()
    db.refresh(device)
    return device


# --- TEST A ---------------------------------------------------------------

def test_timeline_combines_system_event_and_audit_log_sources(db: Session, tenant, admin_user):
    product, device = _make_device_with_product(db, tenant, price=42.0, suffix="A")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=admin_user.id, reason="MANUAL")
        process_update_job(db, job, user_id=admin_user.id)
        db.refresh(device)
        assert device.sync_status == SyncStatus.IN_SYNC

        simulator.set_online(device.hardware_id, False)
        confirm_device_state(db, device)
        db.commit()
        reconcile_offline_state(db, device)

        result = build_device_timeline(db, tenant_id=tenant.id, device_id=device.id, limit=50, offset=0)
        assert result["device_id"] == str(device.id)
        sources = {i["source"] for i in result["items"]}
        assert sources == {SOURCE_SYSTEM_EVENT, SOURCE_AUDIT_LOG}

        types = [i["type"] for i in result["items"]]
        assert "ESL_OFFLINE" in types
        assert "ESL_UPDATE_SUCCEEDED" in types
    finally:
        simulator.set_online(device.hardware_id, True)


# --- TEST B ---------------------------------------------------------------

def test_timeline_newest_first(db: Session, tenant, admin_user):
    device = _make_bare_device(db, tenant, suffix="B")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        simulator.set_online(device.hardware_id, False)
        confirm_device_state(db, device)
        db.commit()
        reconcile_offline_state(db, device)

        simulator.set_online(device.hardware_id, True)
        confirm_device_state(db, device)
        db.commit()
        reconcile_offline_state(db, device)

        result = build_device_timeline(db, tenant_id=tenant.id, device_id=device.id, limit=50, offset=0)
        timestamps = [i["timestamp"] for i in result["items"]]
        assert timestamps == sorted(timestamps, reverse=True)
        assert len(result["items"]) >= 2
        # nejnovejsi polozka je recovery (DEVICE_ONLINE_RECOVERED), ne puvodni ESL_OFFLINE
        assert result["items"][0]["type"] == "DEVICE_ONLINE_RECOVERED"
    finally:
        simulator.set_online(device.hardware_id, True)


# --- TEST C ---------------------------------------------------------------

def test_timeline_pagination(db: Session, tenant, admin_user):
    device = _make_bare_device(db, tenant, suffix="C")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        # 4 nezavisle udalosti: offline/online/offline/online (kazda epizoda ->
        # 1 ESL_OFFLINE + 1 DEVICE_ONLINE_RECOVERED, tedy 4 polozky celkem).
        for _ in range(2):
            simulator.set_online(device.hardware_id, False)
            confirm_device_state(db, device)
            db.commit()
            reconcile_offline_state(db, device)

            simulator.set_online(device.hardware_id, True)
            confirm_device_state(db, device)
            db.commit()
            reconcile_offline_state(db, device)

        full = build_device_timeline(db, tenant_id=tenant.id, device_id=device.id, limit=200, offset=0)
        assert full["total"] == 4
        assert len(full["items"]) == 4

        page1 = build_device_timeline(db, tenant_id=tenant.id, device_id=device.id, limit=2, offset=0)
        page2 = build_device_timeline(db, tenant_id=tenant.id, device_id=device.id, limit=2, offset=2)

        assert page1["total"] == page2["total"] == 4
        assert len(page1["items"]) == 2
        assert len(page2["items"]) == 2
        ids_p1 = {i["id"] for i in page1["items"]}
        ids_p2 = {i["id"] for i in page2["items"]}
        assert ids_p1.isdisjoint(ids_p2)
        assert ids_p1 | ids_p2 == {i["id"] for i in full["items"]}
        # spojene stranky odpovidaji poradi z plneho vypisu
        assert page1["items"] + page2["items"] == full["items"]
    finally:
        simulator.set_online(device.hardware_id, True)


# --- TEST D ---------------------------------------------------------------

def test_timeline_device_isolation(db: Session, tenant, admin_user):
    device_a = _make_bare_device(db, tenant, suffix="D-A")
    device_b = _make_bare_device(db, tenant, suffix="D-B")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        simulator.set_online(device_a.hardware_id, False)
        confirm_device_state(db, device_a)
        db.commit()
        reconcile_offline_state(db, device_a)

        simulator.set_online(device_b.hardware_id, False)
        confirm_device_state(db, device_b)
        db.commit()
        reconcile_offline_state(db, device_b)

        result_a = build_device_timeline(db, tenant_id=tenant.id, device_id=device_a.id, limit=50, offset=0)
        result_b = build_device_timeline(db, tenant_id=tenant.id, device_id=device_b.id, limit=50, offset=0)

        assert result_a["total"] == 1
        assert result_b["total"] == 1
        ids_a = {i["id"] for i in result_a["items"]}
        ids_b = {i["id"] for i in result_b["items"]}
        assert ids_a.isdisjoint(ids_b)
    finally:
        simulator.set_online(device_a.hardware_id, True)
        simulator.set_online(device_b.hardware_id, True)


# --- TEST E ---------------------------------------------------------------

def test_timeline_tenant_isolation_via_http(db: Session, tenant, admin_user):
    """
    Na rozdíl od TEST A-D (přímé volání service funkce) tady musíme projít
    přes SKUTEČNÝ HTTP endpoint — `build_device_timeline` samo tenant
    neověřuje (to dělá až routa, viz `get_device_timeline` v esl.py, stejný
    vzor jako `GET /{device_id}`), takže tenant isolation je vlastnost ROUTY,
    ne service funkce.
    """
    from fastapi.testclient import TestClient
    from app.main import app
    from app.core.security import hash_password
    from app.models.auth import User, Role, RoleName, Permission, PermissionCode

    other_tenant = Tenant(name="Timeline Other Tenant", slug=f"timeline-other-{uuid.uuid4().hex[:8]}")
    db.add(other_tenant)
    db.commit()
    db.refresh(other_tenant)

    all_codes = [p.value for p in PermissionCode]
    perms = []
    for code in all_codes:
        perm = db.query(Permission).filter(Permission.code == code).first()
        if not perm:
            perm = Permission(code=code)
            db.add(perm)
            db.commit()
            db.refresh(perm)
        perms.append(perm)
    role = Role(tenant_id=tenant.id, name=RoleName.TENANT_ADMIN.value)
    role.permissions = perms
    db.add(role)
    db.commit()
    db.refresh(role)

    attacker = User(
        tenant_id=tenant.id, email=f"attacker-{uuid.uuid4().hex[:6]}@test.local",
        hashed_password=hash_password("test1234"), full_name="Attacker", role_id=role.id, is_active=True,
    )
    db.add(attacker)
    db.commit()
    db.refresh(attacker)

    victim_device = _make_bare_device(db, other_tenant, suffix="E-VICTIM")

    client = TestClient(app)
    login_resp = client.post("/api/auth/login", json={
        "tenant_slug": tenant.slug, "email": attacker.email, "password": "test1234",
    })
    assert login_resp.status_code == 200, login_resp.text
    token = login_resp.json()["access_token"]

    resp = client.get(
        f"/api/esl/{victim_device.id}/timeline",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 404, f"Tenant 1 NESMI videt zarizeni tenantu 2, dostal: {resp.status_code} {resp.text}"


# --- TEST F ---------------------------------------------------------------

def test_timeline_resolved_events_stay_visible(db: Session, tenant, admin_user):
    device = _make_bare_device(db, tenant, suffix="F")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        simulator.set_online(device.hardware_id, True)
        simulator.set_battery(device.hardware_id, 9)
        confirm_device_state(db, device)
        db.commit()
        reconcile_battery_state(db, device)
        db.refresh(device)
        assert device.status == ESLStatus.LOW_BATTERY

        simulator.set_battery(device.hardware_id, 90)
        confirm_device_state(db, device)
        db.commit()
        reconcile_battery_state(db, device)
        db.refresh(device)
        assert device.status == ESLStatus.ONLINE

        result = build_device_timeline(db, tenant_id=tenant.id, device_id=device.id, limit=50, offset=0)
        low_battery_items = [i for i in result["items"] if i["type"] == "LOW_BATTERY"]
        recovered_items = [i for i in result["items"] if i["type"] == "BATTERY_RECOVERED"]

        assert len(low_battery_items) == 1
        assert low_battery_items[0]["is_resolved"] is True, "Resolved LOW_BATTERY event MUSI zustat v timeline viditelny"
        assert len(recovered_items) == 1
    finally:
        simulator.set_battery(device.hardware_id, 90)


# --- TEST G ---------------------------------------------------------------

def test_timeline_shows_failed_update_and_later_recovery_together(db: Session, tenant, admin_user):
    product, device = _make_device_with_product(db, tenant, price=50.0, suffix="G")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        job1 = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=admin_user.id, reason="MANUAL")
        process_update_job(db, job1, user_id=admin_user.id)
        db.refresh(device)
        assert device.sync_status == SyncStatus.IN_SYNC

        simulator.set_online(device.hardware_id, False)
        confirm_device_state(db, device)
        db.commit()
        db.refresh(device)
        assert device.status == ESLStatus.OFFLINE

        product.base_price = 77.70
        db.commit()
        job2 = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=admin_user.id, reason="MANUAL")
        process_update_job(db, job2, user_id=admin_user.id)

        item2 = None
        from app.models.esl import ESLUpdateJobItem
        while True:
            item2 = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job2.id).first()
            if item2.status != JobStatus.RETRYING:
                break
            item2 = retry_job_item(db, item2, user_id=admin_user.id)
        assert item2.status == JobStatus.FAILED

        simulator.set_online(device.hardware_id, True)
        from app.services.esl_update_service import reconcile_device_after_recovery
        confirm_device_state(db, device)
        db.commit()
        recovery_job = reconcile_device_after_recovery(db, device)
        assert recovery_job is not None
        process_update_job(db, recovery_job, user_id=None)
        db.refresh(device)
        assert device.sync_status == SyncStatus.IN_SYNC

        result = build_device_timeline(db, tenant_id=tenant.id, device_id=device.id, limit=200, offset=0)
        failed_entries = [i for i in result["items"] if i["type"] == "ESL_UPDATE_FAILED"]
        recon_requested = [i for i in result["items"] if i["type"] == "ESL_UPDATE_REQUESTED"]
        succeeded_entries = [i for i in result["items"] if i["type"] == "ESL_UPDATE_SUCCEEDED"]

        assert len(failed_entries) >= 1, "Puvodni FAILED pokusy MUSI zustat v timeline"
        assert any(e["job_id"] == str(job2.id) for e in failed_entries)
        assert any("AUTO_RECONCILIATION" in r["message"] for r in recon_requested), (
            "Automaticka reconciliace MUSI byt v timeline rozpoznatelna od manualniho requestu"
        )
        assert any(e["job_id"] == str(recovery_job.id) for e in succeeded_entries)
    finally:
        simulator.clear_failure_injection(device.hardware_id)
        simulator.set_online(device.hardware_id, True)


# --- TEST H ---------------------------------------------------------------

def test_timeline_retry_attempt_history_via_enriched_audit_log(db: Session, tenant, admin_user):
    """
    Bez noveho ESLUpdateAttempt modelu — kazdy pokus je uz dnes samostatny
    AuditLog radek (viz process_job_item), timeline test jen overuje, ze
    obohaceni o job_id/job_item_id/attempt (tato zmena) funguje spravne.
    """
    product, device = _make_device_with_product(db, tenant, price=33.0, suffix="H")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        simulator.set_fail_next_n_updates(device.hardware_id, 2)

        job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=admin_user.id, reason="MANUAL")
        process_update_job(db, job, user_id=admin_user.id)

        from app.models.esl import ESLUpdateJobItem
        item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).first()
        while item.status == JobStatus.RETRYING:
            item = retry_job_item(db, item, user_id=admin_user.id)
        assert item.status == JobStatus.SUCCESS
        assert item.attempts == 3

        result = build_device_timeline(db, tenant_id=tenant.id, device_id=device.id, limit=200, offset=0)
        attempts_for_job = sorted(
            (i for i in result["items"] if i["job_id"] == str(job.id)),
            key=lambda i: i["attempt"],
        )
        assert len(attempts_for_job) == 3
        assert [a["attempt"] for a in attempts_for_job] == [1, 2, 3]
        assert attempts_for_job[0]["type"] == "ESL_UPDATE_FAILED"
        assert attempts_for_job[1]["type"] == "ESL_UPDATE_FAILED"
        assert attempts_for_job[2]["type"] == "ESL_UPDATE_SUCCEEDED"
        assert "fail_next_n_updates" in attempts_for_job[0]["message"]
    finally:
        simulator.clear_failure_injection(device.hardware_id)
