"""
Testy USER ATTRIBUTION / "KDO PROVEDL ZMĚNU" v device timeline
(viz app/services/timeline_service.py, app/services/audit_service.py a
claude/user-attribution-esl.md pro plnou analýzu).

ŽÁDNÝ nový audit framework, žádná DB migrace — AuditLog už měl `user_id` a
`user_display_name` (viz audit_service.write_audit_log), jen se teď:
  1) `write_audit_log` sama dohledá `user_display_name` z `user_id`, když jí ho
     volající (typicky service vrstva, ne API routa) nedodá,
  2) `timeline_service.build_device_timeline` z toho pro každou položku
     odvodí `actor` = {"type": USER|SYSTEM|UNKNOWN, "user_id", "display_name"}.

HUMAN vs SYSTEM rozlišení je čistě podle přítomnosti `user_id` na AuditLog
řádku (žádný fiktivní "SYSTEM" DB uživatel) a SystemEvent položky jsou VŽDY
SYSTEM (viz docstring timeline_service.py).

TEST A: manuální změna ceny (propagace na přiřazené ESL) uživatelem A ->
        AuditLog obsahuje uživatele A -> timeline ukazuje uživatele A.
TEST B: manuální retry uživatelem B -> timeline ukazuje uživatele B.
TEST C: přiřazení produktu uživatelem A -> actor = uživatel A.
TEST D: automatický retry (skutečný Celery task, bez usera) -> actor = SYSTEM.
TEST E: automatická reconciliace (AUTO_RECONCILIATION) -> actor = SYSTEM.
TEST F: SystemEvent OFFLINE/LOW_BATTERY se v timeline renderuje jako SYSTEM.
TEST G: tenant isolation — actor/uživatel tenantu A se nesmí objevit v
        timeline zařízení tenantu B (přes skutečný HTTP endpoint).
TEST H: starší AuditLog záznam bez dohledatelného jména (smazaný/neexistující
        uživatel) timeline nerozbije — vykreslí se jako UNKNOWN/"Neznámý".
"""
import uuid
from datetime import datetime, timezone

import pytest
from sqlalchemy.orm import Session

from app.core.security import hash_password
from app.models.esl import ESLDevice, ESLTemplate, ESLTemplateVersion, ESLStatus, JobStatus, SyncStatus, ESLUpdateJobItem
from app.models.tenant import Tenant
from app.models.auth import User, Role, RoleName, Permission, PermissionCode
from app.models.audit import AuditLog, AuditAction
from app.services.esl_update_service import (
    create_update_job, process_update_job, retry_job_item, confirm_device_state,
    reconcile_offline_state, reconcile_battery_state, reconcile_device_after_recovery,
    propagate_price_change_to_assigned_devices,
)
from app.services.timeline_service import build_device_timeline
from app.adapters.esl.registry import get_adapter
from app.adapters.esl.simulator import SimulatorAdapter


def _make_device_with_product(db: Session, tenant, price: float, *, suffix: str = ""):
    from app.models.product import Product

    product = Product(tenant_id=tenant.id, name=f"Actor Product {suffix}", base_price=price, currency="CZK")
    db.add(product)
    template = ESLTemplate(tenant_id=tenant.id, name=f"Actor Template {suffix}", display_width=296, display_height=128)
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

    hw_id = f"ACTOR-{suffix}-{uuid.uuid4().hex[:8]}"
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
    hw_id = f"ACTOR-BARE-{suffix}-{uuid.uuid4().hex[:8]}"
    device = ESLDevice(
        tenant_id=tenant.id, hardware_id=hw_id, adapter_type="simulator",
        display_width=296, display_height=128, status=ESLStatus.UNKNOWN,
    )
    db.add(device)
    db.commit()
    db.refresh(device)
    return device


def _make_user(db: Session, tenant, role, *, full_name: str, suffix: str) -> User:
    u = User(
        tenant_id=tenant.id, email=f"{suffix}-{uuid.uuid4().hex[:6]}@test.local",
        hashed_password=hash_password("test1234"), full_name=full_name, role_id=role.id, is_active=True,
    )
    db.add(u)
    db.commit()
    db.refresh(u)
    return u


def _actor_for(result: dict, item_id: str) -> dict:
    item = next(i for i in result["items"] if i["id"] == item_id)
    return item["actor"]


# --- TEST A -----------------------------------------------------------------

def test_manual_price_change_actor_is_user_a(db: Session, tenant, tenant_admin_role):
    """
    Manuální (okamžitá) změna ceny produktu uživatelem A propaguje update na
    přiřazené ESL stejnou cestou jako `products.py::change_price`
    (`propagate_price_change_to_assigned_devices` -> `process_update_job`) —
    výsledný ESL_UPDATE_SUCCEEDED záznam v timeline MUSÍ ukazovat uživatele A,
    ne SYSTEM, přestože `process_job_item` dostane jen `user_id` (display
    name si doplní `write_audit_log` sám, viz analýza).
    """
    user_a = _make_user(db, tenant, tenant_admin_role, full_name="Jana Nováková", suffix="usera")
    product, device = _make_device_with_product(db, tenant, price=59.90, suffix="A")

    product.base_price = 69.90
    db.commit()
    propagate_price_change_to_assigned_devices(
        db, tenant_id=tenant.id, product_id=product.id, requested_by=user_a.id, reason="MANUAL_PRICE_CHANGE",
    )
    db.refresh(device)
    assert device.sync_status == SyncStatus.IN_SYNC

    result = build_device_timeline(db, tenant_id=tenant.id, device_id=device.id, limit=200, offset=0)
    succeeded = [i for i in result["items"] if i["type"] == "ESL_UPDATE_SUCCEEDED"]
    assert len(succeeded) >= 1
    for item in succeeded:
        assert item["actor"]["type"] == "USER"
        assert item["actor"]["display_name"] == "Jana Nováková"
        assert item["actor"]["user_id"] == str(user_a.id)


# --- TEST B -----------------------------------------------------------------

def test_manual_retry_actor_is_user_b(db: Session, tenant, tenant_admin_role):
    """Manuální retry (operátorský zásah) uživatelem B -> timeline ukazuje B."""
    user_b = _make_user(db, tenant, tenant_admin_role, full_name="Petr Svoboda", suffix="userb")
    product, device = _make_device_with_product(db, tenant, price=12.50, suffix="B")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        simulator.set_fail_next_n_updates(device.hardware_id, 1)
        job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=user_b.id, reason="MANUAL")
        process_update_job(db, job, user_id=user_b.id)

        item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).first()
        assert item.status == JobStatus.RETRYING

        retried_item = retry_job_item(db, item, user_id=user_b.id)
        assert retried_item.status == JobStatus.SUCCESS

        result = build_device_timeline(db, tenant_id=tenant.id, device_id=device.id, limit=200, offset=0)
        attempts_for_job = [i for i in result["items"] if i["job_id"] == str(job.id)]
        assert len(attempts_for_job) == 2  # 1x FAILED (auto pokus #1) + 1x SUCCEEDED (manuální retry, pokus #2)
        for item in attempts_for_job:
            assert item["actor"]["type"] == "USER"
            assert item["actor"]["display_name"] == "Petr Svoboda"
            assert item["actor"]["user_id"] == str(user_b.id)
    finally:
        simulator.clear_failure_injection(device.hardware_id)


# --- TEST C -----------------------------------------------------------------

def test_assign_product_actor_is_user_a(db: Session, tenant, tenant_admin_role):
    """
    Přiřazení produktu uživatelem A — jak samotný ESL_ASSIGNED záznam (routa
    už `user_display_name` posílá přímo), tak navazující ESL_UPDATE_SUCCEEDED
    z automaticky spuštěného update jobu (jen `user_id`, viz `assign_device`
    v esl.py) MUSÍ v timeline ukazovat STEJNÉHO uživatele A.
    """
    user_a = _make_user(db, tenant, tenant_admin_role, full_name="Karel Dvořák", suffix="assign")
    product, device = _make_device_with_product(db, tenant, price=25.0, suffix="C")
    # Simuluje přesně to, co dělá `assign_device` v esl.py: ESL_ASSIGNED audit
    # (s display_name) + navazující update job (jen s user_id).
    from app.services.audit_service import write_audit_log
    write_audit_log(
        db, tenant_id=tenant.id, action=AuditAction.ESL_ASSIGNED, user_id=user_a.id,
        user_display_name=user_a.full_name, entity_type="ESLDevice", entity_id=str(device.id),
        source="MANUAL", new_value={"product_id": str(product.id)},
    )
    job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=user_a.id, reason="ASSIGNMENT")
    process_update_job(db, job, user_id=user_a.id)
    db.refresh(device)
    assert device.sync_status == SyncStatus.IN_SYNC

    result = build_device_timeline(db, tenant_id=tenant.id, device_id=device.id, limit=200, offset=0)
    assigned = [i for i in result["items"] if i["type"] == "ESL_ASSIGNED"]
    succeeded = [i for i in result["items"] if i["type"] == "ESL_UPDATE_SUCCEEDED"]
    assert len(assigned) == 1
    assert len(succeeded) >= 1
    for item in assigned + succeeded:
        assert item["actor"]["type"] == "USER"
        assert item["actor"]["display_name"] == "Karel Dvořák"
        assert item["actor"]["user_id"] == str(user_a.id)


# --- TEST D -----------------------------------------------------------------

def test_automatic_retry_actor_is_system(db: Session, tenant, tenant_admin_role):
    """
    Automatický retry přes SKUTEČNÝ Celery task (`process_esl_update_job_item_task`,
    volaný přímo jako funkce — stejný vzor jako u ostatních testů automatického
    retry v této sadě) nikdy nedostane `user_id` -> `process_job_item` ho zapíše
    jako None -> timeline MUSÍ ukázat SYSTEM, i když job původně založil
    (lidský) `requested_by`.
    """
    from app.worker import process_esl_update_job_item_task

    user_a = _make_user(db, tenant, tenant_admin_role, full_name="Automat Test", suffix="autoretry")
    product, device = _make_device_with_product(db, tenant, price=18.0, suffix="D")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        simulator.set_fail_next_n_updates(device.hardware_id, 1)
        job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=user_a.id, reason="MANUAL")
        process_update_job(db, job, user_id=user_a.id)  # 1. pokus (clovek) -> FAILED/RETRYING

        item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).first()
        assert item.status == JobStatus.RETRYING

        # Automatický retry BEZ user_id — přesně to, co dělá Celery task.
        process_esl_update_job_item_task(str(job.id), str(item.id))
        db.refresh(item)
        assert item.status == JobStatus.SUCCESS

        result = build_device_timeline(db, tenant_id=tenant.id, device_id=device.id, limit=200, offset=0)
        attempts_for_job = sorted(
            (i for i in result["items"] if i["job_id"] == str(job.id)), key=lambda i: i["attempt"],
        )
        assert len(attempts_for_job) == 2
        assert attempts_for_job[0]["actor"]["type"] == "USER"  # 1. pokus - clovek
        assert attempts_for_job[1]["actor"]["type"] == "SYSTEM"  # 2. pokus - automaticky retry
        assert attempts_for_job[1]["actor"]["display_name"] == "SYSTEM"
        assert attempts_for_job[1]["actor"]["user_id"] is None
    finally:
        simulator.clear_failure_injection(device.hardware_id)


# --- TEST E -----------------------------------------------------------------

def test_automatic_reconciliation_actor_is_system(db: Session, tenant, tenant_admin_role):
    """AUTO_RECONCILIATION (offline recovery) nikdy nemá user_id -> SYSTEM."""
    user_a = _make_user(db, tenant, tenant_admin_role, full_name="Recon Test", suffix="recon")
    product, device = _make_device_with_product(db, tenant, price=50.0, suffix="E")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        job1 = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=user_a.id, reason="MANUAL")
        process_update_job(db, job1, user_id=user_a.id)
        db.refresh(device)
        assert device.sync_status == SyncStatus.IN_SYNC

        simulator.set_online(device.hardware_id, False)
        confirm_device_state(db, device)
        db.commit()

        product.base_price = 88.80
        db.commit()
        # Cena se zmenila, zarizeni je offline -> update selze/zustane OUT_OF_SYNC
        # (adapter odmita, dokud device.online == False, viz simulator.py).
        job2 = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=user_a.id, reason="MANUAL")
        process_update_job(db, job2, user_id=user_a.id)

        item2 = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job2.id).first()
        while item2.status == JobStatus.RETRYING:
            item2 = retry_job_item(db, item2, user_id=user_a.id)
        assert item2.status == JobStatus.FAILED

        simulator.set_online(device.hardware_id, True)
        confirm_device_state(db, device)
        db.commit()
        recovery_job = reconcile_device_after_recovery(db, device)
        assert recovery_job is not None
        process_update_job(db, recovery_job, user_id=None)
        db.refresh(device)
        assert device.sync_status == SyncStatus.IN_SYNC

        result = build_device_timeline(db, tenant_id=tenant.id, device_id=device.id, limit=200, offset=0)
        recon_items = [i for i in result["items"] if i["job_id"] == str(recovery_job.id)]
        assert len(recon_items) >= 1
        for item in recon_items:
            assert item["actor"]["type"] == "SYSTEM", f"AUTO_RECONCILIATION MUSI byt SYSTEM, ne {item['actor']}"
            assert item["actor"]["display_name"] == "SYSTEM"
    finally:
        simulator.clear_failure_injection(device.hardware_id)
        simulator.set_online(device.hardware_id, True)


# --- TEST F -----------------------------------------------------------------

def test_system_event_offline_and_low_battery_render_as_system(db: Session, tenant, tenant_admin_role):
    """SystemEvent (ESL_OFFLINE, LOW_BATTERY) nemá actor pole v DB vůbec —
    timeline ho VŽDY odvodí jako SYSTEM (viz docstring timeline_service.py)."""
    device = _make_bare_device(db, tenant, suffix="F")
    simulator: SimulatorAdapter = get_adapter("simulator")

    try:
        simulator.set_online(device.hardware_id, False)
        confirm_device_state(db, device)
        db.commit()
        reconcile_offline_state(db, device)

        simulator.set_online(device.hardware_id, True)
        simulator.set_battery(device.hardware_id, 9)
        confirm_device_state(db, device)
        db.commit()
        reconcile_battery_state(db, device)

        result = build_device_timeline(db, tenant_id=tenant.id, device_id=device.id, limit=200, offset=0)
        offline_items = [i for i in result["items"] if i["type"] == "ESL_OFFLINE"]
        low_battery_items = [i for i in result["items"] if i["type"] == "LOW_BATTERY"]
        assert len(offline_items) == 1
        assert len(low_battery_items) == 1
        for item in offline_items + low_battery_items:
            assert item["source"] == "SYSTEM_EVENT"
            assert item["actor"]["type"] == "SYSTEM"
            assert item["actor"]["display_name"] == "SYSTEM"
            assert item["actor"]["user_id"] is None
    finally:
        simulator.set_online(device.hardware_id, True)
        simulator.set_battery(device.hardware_id, 90)


# --- TEST G -----------------------------------------------------------------

def test_actor_tenant_isolation_via_http(db: Session, tenant, tenant_admin_role):
    """
    Uživatel/actor tenantu A se nesmí objevit v timeline zařízení tenantu B —
    a stejně jako u TEST E v `test_device_timeline.py`, request cizího
    tenantu na zařízení jiného tenantu musí dostat 404 (ne prázdnou/cizí
    timeline), přes SKUTEČNÝ HTTP endpoint, ne jen přímé volání service funkce.
    """
    from fastapi.testclient import TestClient
    from app.main import app

    user_a = _make_user(db, tenant, tenant_admin_role, full_name="Tenant A Actor", suffix="tenantiso")

    other_tenant = Tenant(name="Actor Other Tenant", slug=f"actor-other-{uuid.uuid4().hex[:8]}")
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
    other_role = Role(tenant_id=other_tenant.id, name=RoleName.TENANT_ADMIN.value)
    other_role.permissions = perms
    db.add(other_role)
    db.commit()
    db.refresh(other_role)

    attacker = _make_user(db, other_tenant, other_role, full_name="Attacker Actor", suffix="attacker")

    # Zarizeni + audit zaznam s actorem `user_a` v puvodnim tenantu.
    device = _make_bare_device(db, tenant, suffix="G")
    from app.services.audit_service import write_audit_log
    write_audit_log(
        db, tenant_id=tenant.id, action=AuditAction.ESL_UPDATE_REQUESTED, user_id=user_a.id,
        user_display_name=user_a.full_name, entity_type="ESLDevice", entity_id=str(device.id), source="MANUAL",
    )

    client = TestClient(app)
    login_resp = client.post("/api/auth/login", json={
        "tenant_slug": other_tenant.slug, "email": attacker.email, "password": "test1234",
    })
    assert login_resp.status_code == 200, login_resp.text
    token = login_resp.json()["access_token"]

    resp = client.get(
        f"/api/esl/{device.id}/timeline",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 404, (
        f"Tenant B NESMI videt zarizeni ani actora tenantu A, dostal: {resp.status_code} {resp.text}"
    )


# --- TEST H -----------------------------------------------------------------

def test_legacy_audit_entry_without_resolvable_actor_renders_as_unknown(db: Session, tenant, tenant_admin_role):
    """
    Realistický legacy případ: AuditLog záznam zapsaný PŘED zavedením actor
    attribution vůbec — `user_id = NULL`, `user_display_name = NULL` — a
    `source="MANUAL"` (job.reason, který používají i LIDSKY iniciované joby,
    tedy NENÍ v `_SYSTEM_SOURCES` a nemůže se bezpečně vydávat za SYSTEM).

    DŮLEŽITÉ (oprava po nálezu): `user_id=NULL` NENÍ totéž jako "vymyšlené
    neexistující UUID" — `AuditLog.user_id` má FK na `users.id`
    (`ForeignKey("users.id")`, sloupec je nullable, ale KAŽDÁ nenulová
    hodnota musí odkazovat na existující řádek). Vložení náhodného UUID by
    porušilo FK integritu (`ForeignKeyViolation`) a navíc by to testovalo
    databázově nemožný stav, ne skutečný legacy scénář. Skutečný legacy
    scénář je přesně toto: řádek NIKDY neměl žádnou identitu zachycenou,
    `user_id` je legitimně NULL.

    Timeline se NESMÍ zhroutit, actor musí být UNKNOWN/"Neznámý" — NE SYSTEM,
    protože bez `user_id`, bez explicitního `system_actor` markeru a bez
    jednoznačného `source` nelze SYSTEM tvrdit spolehlivě (mohl to totiž
    provést i člověk, jehož identita se tehdy ještě nezaznamenávala).
    """
    device = _make_bare_device(db, tenant, suffix="H")

    legacy_entry = AuditLog(
        tenant_id=tenant.id, timestamp=datetime.now(timezone.utc), user_id=None,
        user_display_name=None, action=AuditAction.ESL_UPDATE_REQUESTED,
        entity_type="ESLDevice", entity_id=str(device.id), source="MANUAL", success=True,
    )
    db.add(legacy_entry)
    db.commit()
    db.refresh(legacy_entry)

    result = build_device_timeline(db, tenant_id=tenant.id, device_id=device.id, limit=50, offset=0)
    actor = _actor_for(result, str(legacy_entry.id))
    assert actor["type"] == "UNKNOWN"
    assert actor["display_name"] == "Neznámý"
    assert actor["user_id"] is None


def test_explicit_system_actor_marker_overrides_ambiguous_source(db: Session, tenant, tenant_admin_role):
    """
    Cílený test na samotný `system_actor` mechanismus (viz `audit_service.py`),
    oddělený od celé job pipeline: `source="MANUAL"` je samo o sobě
    NEJEDNOZNAČNÉ (používají ho i lidsky iniciované joby), ale explicitní
    `write_audit_log(..., system_actor=True)` MUSÍ i tak vynutit SYSTEM —
    přesně tohle rozlišuje "starý řádek bez zachycené identity" (TEST H,
    žádný marker -> UNKNOWN) od "nový řádek, o kterém aplikace SPOLEHLIVĚ ví,
    že je systémový" (marker přítomen -> SYSTEM), i když mají stejný `source`.
    """
    from app.services.audit_service import write_audit_log, SYSTEM_ACTOR_DETAILS_KEY, SYSTEM_ACTOR_MARKER

    device = _make_bare_device(db, tenant, suffix="marker")
    entry = write_audit_log(
        db, tenant_id=tenant.id, action=AuditAction.ESL_UPDATE_REQUESTED, user_id=None,
        entity_type="ESLDevice", entity_id=str(device.id), source="MANUAL", system_actor=True,
    )
    assert entry.details.get(SYSTEM_ACTOR_DETAILS_KEY) == SYSTEM_ACTOR_MARKER

    result = build_device_timeline(db, tenant_id=tenant.id, device_id=device.id, limit=50, offset=0)
    actor = _actor_for(result, str(entry.id))
    assert actor["type"] == "SYSTEM"
    assert actor["display_name"] == "SYSTEM"
    assert actor["user_id"] is None
