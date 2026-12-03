"""
RECOVERY-2 — recovery storm suppression + SystemEvent lifecycle/authorization.

A) Deterministická konfigurační chyba (RenderDecisionFailed) po vyčerpání retry
   už nezakládá každý polling nový AUTO_RECONCILIATION job; živá konfigurace se
   vyhodnocuje při každém pollingu (oprava / jiná chyba -> právě jeden pokus).
B) PRICE_MISMATCH: vzniká až z nezávislého readbacku, IN_SYNC ho (i UPDATE_FAILED) vyřeší.
C) ERP_SYNC_FAILED: vyřeší ho SUCCESS stejné integrace.
D/E) POST /api/dashboard/events/{id}/resolve: UUID, 404, server-side scope, audit, idempotence.

Polling = produkční `app.worker.poll_one_device` (přesně tělo poll_device_states
pro jedno zařízení), Celery retry běží eager (stejná fixtura jako ostatní retry testy).

Spouštění: `docker compose exec backend python -m pytest tests/test_recovery_2.py -v`
"""
import threading
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from app.adapters.esl.registry import get_adapter
from app.core.security import create_access_token, hash_password
from app.db.session import SessionLocal
from app.main import app
from app.models.audit import AuditAction, AuditLog, SystemEvent
from app.models.auth import Permission, Role, RoleName, User
from app.models.esl import (
    ESLDevice, ESLStatus, ESLTemplate, ESLTemplateVersion, ESLUpdateJob, ESLUpdateJobItem, JobStatus, SyncStatus,
    TemplateRole,
)
from app.models.integration import Integration, IntegrationType
from app.models.product import Product
from app.models.store import Store
from app.models.tenant import Tenant
from app.seed import ROLE_PERMISSION_MAP
from app.services.esl_update_service import (
    create_update_job, process_update_job, reconcile_device_after_recovery, retry_job_item,
)
from app.services.notification_service import notify_erp_sync_failed, notify_update_failed
from app.services.providers.base import ProductProvider, ProviderProduct
from app.services.sync_service import run_sync
from app.worker import poll_one_device

client = TestClient(app)

PRICE_ELEMENT = [{"type": "PRICE", "x": 5, "y": 40, "width": 100, "height": 30, "font": "default", "size": 18,
                  "alignment": "left", "data_binding": "PRICE", "visibility_condition": None, "static_text": None}]


@pytest.fixture()
def celery_eager():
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


# =====================================================================================
# Helpers
# =====================================================================================

def _basic_template(db: Session, tenant) -> ESLTemplate:
    t = ESLTemplate(tenant_id=tenant.id, name=f"R2 BASIC {uuid.uuid4().hex[:6]}", display_width=296,
                    display_height=128, role=TemplateRole.BASIC.value, is_active=True)
    db.add(t)
    db.commit()
    db.add(ESLTemplateVersion(tenant_id=tenant.id, template_id=t.id, version=1, is_published=True, elements=PRICE_ELEMENT))
    db.commit()
    db.refresh(t)
    return t


def _device(db: Session, tenant, price: float = 50.0, store: Store | None = None) -> tuple[Product, ESLDevice]:
    product = Product(tenant_id=tenant.id, name=f"R2 {uuid.uuid4().hex[:6]}", base_price=Decimal(str(price)), currency="CZK")
    db.add(product)
    db.commit()
    hw = f"R2-{uuid.uuid4().hex[:8]}"
    device = ESLDevice(
        tenant_id=tenant.id, hardware_id=hw, adapter_type="simulator", display_width=296, display_height=128,
        assigned_product_id=product.id, status=ESLStatus.UNKNOWN, store_id=store.id if store else None,
    )
    db.add(device)
    db.commit()
    db.refresh(device)
    get_adapter("simulator").connect(hw, {})
    return product, device


def _update(db, tenant, device, user_id=None) -> ESLUpdateJob:
    job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=user_id, reason="MANUAL")
    process_update_job(db, job, user_id=user_id)
    db.refresh(device)
    return job


def _poll(db, tenant, device) -> dict:
    result = {"errors": 0, "recovery_suppressed": 0}
    poll_one_device(db, tenant.id, device, result)
    db.refresh(device)
    return result


def _count(db, model, *criteria) -> int:
    return db.query(model).filter(*criteria).count()


def _recovery_jobs(db, device) -> int:
    return (
        db.query(ESLUpdateJob)
        .join(ESLUpdateJobItem, ESLUpdateJobItem.job_id == ESLUpdateJob.id)
        .filter(ESLUpdateJobItem.esl_device_id == device.id, ESLUpdateJob.reason == "AUTO_RECONCILIATION")
        .count()
    )


def _device_audits(db, device, action) -> int:
    return _count(db, AuditLog, AuditLog.entity_id == str(device.id), AuditLog.action == action)


def _open_events(db, device, event_type) -> list[SystemEvent]:
    return db.query(SystemEvent).filter(
        SystemEvent.entity_id == str(device.id), SystemEvent.event_type == event_type,
        SystemEvent.is_resolved == False,  # noqa: E712
    ).all()


def _storm_device(db, tenant):
    """
    Realistický původ bouře: zařízení IN_SYNC (50), výpadek, změna ceny (60) selže
    PŘECHODNĚ (DEVICE_OFFLINE, 3 pokusy -> FAILED), mezitím se rozbije konfigurace
    (BASIC šablona deaktivována), zařízení se vrátí online -> ONLINE + OUT_OF_SYNC,
    poslední terminální chyba = offline (ne config).
    """
    template = _basic_template(db, tenant)
    product, device = _device(db, tenant, price=50.0)
    sim = get_adapter("simulator")
    _update(db, tenant, device)
    assert device.sync_status == SyncStatus.IN_SYNC

    sim.set_online(device.hardware_id, False)
    product.base_price = Decimal("60.00")
    db.commit()
    _update(db, tenant, device)
    last = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.esl_device_id == device.id).order_by(
        ESLUpdateJobItem.updated_at.desc()).first()
    assert last.status == JobStatus.FAILED and "offline" in (last.last_error or "").lower()

    template.is_active = False
    db.commit()
    sim.set_online(device.hardware_id, True)
    return template, product, device


# =====================================================================================
# A. Recovery storm suppression
# =====================================================================================

def test_config_error_recovery_runs_once_then_is_suppressed(db, tenant, celery_eager):
    template, product, device = _storm_device(db, tenant)
    # Přechodné offline selhání v _storm_device už vyčerpalo retry -> 1 marker.
    exhausted_before = _count(db, SystemEvent, SystemEvent.entity_id == str(device.id),
                              SystemEvent.event_type == "UPDATE_RETRY_EXHAUSTED")

    # 1+2: první recovery založí job, retry doběhnou do FAILED (no_template_available).
    first = _poll(db, tenant, device)
    assert first["recovery_suppressed"] == 0
    assert _recovery_jobs(db, device) == 1
    item = db.query(ESLUpdateJobItem).join(ESLUpdateJob).filter(
        ESLUpdateJobItem.esl_device_id == device.id, ESLUpdateJob.reason == "AUTO_RECONCILIATION").one()
    assert item.status == JobStatus.FAILED and item.attempts == item.max_attempts
    assert device.status == ESLStatus.ONLINE and device.sync_status == SyncStatus.OUT_OF_SYNC

    exhausted = _count(db, SystemEvent, SystemEvent.entity_id == str(device.id), SystemEvent.event_type == "UPDATE_RETRY_EXHAUSTED")
    requested = _device_audits(db, device, AuditAction.ESL_UPDATE_REQUESTED)
    failed = _device_audits(db, device, AuditAction.ESL_UPDATE_FAILED)
    assert exhausted == exhausted_before + 1  # první recovery epizoda vyčerpala retry právě jednou

    # 3+4+5: další pollingy nový job nezaloží, počítadlo roste.
    second = _poll(db, tenant, device)
    third = _poll(db, tenant, device)
    assert second["recovery_suppressed"] == 1 and third["recovery_suppressed"] == 1
    assert _recovery_jobs(db, device) == 1

    # 6+7: žádný nový UPDATE_RETRY_EXHAUSTED ani ESL_UPDATE_REQUESTED/FAILED.
    assert _count(db, SystemEvent, SystemEvent.entity_id == str(device.id), SystemEvent.event_type == "UPDATE_RETRY_EXHAUSTED") == exhausted
    assert _device_audits(db, device, AuditAction.ESL_UPDATE_REQUESTED) == requested
    assert _device_audits(db, device, AuditAction.ESL_UPDATE_FAILED) == failed
    # Skutečný incident zůstává otevřený (žádné tiché skrytí).
    assert len(_open_events(db, device, "UPDATE_FAILED")) == 1


def test_suppression_is_logged_structurally(db, tenant, celery_eager, caplog):
    import logging

    _, _, device = _storm_device(db, tenant)
    _poll(db, tenant, device)
    caplog.set_level(logging.INFO)
    _poll(db, tenant, device)
    recs = [r for r in caplog.records if r.getMessage() == "recovery_suppressed_config_error"]
    assert len(recs) == 1
    assert recs[0].device_id == str(device.id) and recs[0].stage == "no_template_available"
    assert recs[0].tenant_id == str(tenant.id)


def test_fixing_configuration_reenables_recovery_and_resolves_incident(db, tenant, celery_eager):
    template, product, device = _storm_device(db, tenant)
    _poll(db, tenant, device)
    _poll(db, tenant, device)
    assert _recovery_jobs(db, device) == 1

    template.is_active = True  # publikovaná BASIC šablona je zase použitelná
    db.commit()
    result = _poll(db, tenant, device)

    assert result["recovery_suppressed"] == 0
    assert _recovery_jobs(db, device) == 2
    assert device.sync_status == SyncStatus.IN_SYNC and float(device.actual_price) == 60.0
    assert _open_events(db, device, "UPDATE_FAILED") == []
    resolved = db.query(SystemEvent).filter(SystemEvent.entity_id == str(device.id),
                                            SystemEvent.event_type == "UPDATE_FAILED").one()
    assert resolved.resolved_at is not None and resolved.resolved_by is None


def test_different_deterministic_error_allows_exactly_one_new_attempt(db, tenant, celery_eager):
    template, product, device = _storm_device(db, tenant)
    _poll(db, tenant, device)
    _poll(db, tenant, device)
    assert _recovery_jobs(db, device) == 1

    # Jiná deterministická chyba (neplatná base_price -> pricing_resolution_failed).
    product.base_price = Decimal("0")
    db.commit()
    first = _poll(db, tenant, device)
    assert first["recovery_suppressed"] == 0
    assert _recovery_jobs(db, device) == 2
    second = _poll(db, tenant, device)
    assert second["recovery_suppressed"] == 1
    assert _recovery_jobs(db, device) == 2


def test_new_episode_after_success_is_not_suppressed(db, tenant, celery_eager):
    """Stará stejná chyba PŘED úspěchem nesmí potlačit novou epizodu (poslední terminální item = SUCCESS)."""
    template, product, device = _storm_device(db, tenant)
    _poll(db, tenant, device)                       # config error FAILED
    template.is_active = True
    db.commit()
    _poll(db, tenant, device)                       # oprava -> SUCCESS, IN_SYNC
    assert device.sync_status == SyncStatus.IN_SYNC

    sim = get_adapter("simulator")
    sim.set_online(device.hardware_id, False)
    product.base_price = Decimal("70.00")
    db.commit()
    _update(db, tenant, device)                     # přechodná chyba (offline)
    template.is_active = False                      # stejná config chyba jako minule
    db.commit()
    sim.set_online(device.hardware_id, True)
    jobs_before = _recovery_jobs(db, device)
    result = _poll(db, tenant, device)
    assert result["recovery_suppressed"] == 0
    assert _recovery_jobs(db, device) == jobs_before + 1


def test_manual_retry_and_manual_update_are_not_blocked(db, tenant, celery_eager, admin_user):
    _, _, device = _storm_device(db, tenant)
    _poll(db, tenant, device)
    _poll(db, tenant, device)
    last = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.esl_device_id == device.id).order_by(
        ESLUpdateJobItem.updated_at.desc()).first()
    attempts_before = last.attempts
    failed_before = _device_audits(db, device, AuditAction.ESL_UPDATE_FAILED)

    retried = retry_job_item(db, last, user_id=admin_user.id)
    assert retried.attempts == attempts_before + 1  # skutečný nový pokus proběhl
    manual = _update(db, tenant, device, user_id=admin_user.id)
    assert manual.id is not None
    assert _device_audits(db, device, AuditAction.ESL_UPDATE_FAILED) > failed_before + 1


def test_transient_failure_keeps_recovering_every_poll(db, tenant, celery_eager):
    _basic_template(db, tenant)
    product, device = _device(db, tenant, price=50.0)
    sim = get_adapter("simulator")
    _update(db, tenant, device)
    sim.set_always_fail(device.hardware_id, True)
    try:
        product.base_price = Decimal("55.00")
        db.commit()
        _update(db, tenant, device)  # UPDATE_REJECTED ×3 -> FAILED
        first = _poll(db, tenant, device)
        second = _poll(db, tenant, device)
        assert first["recovery_suppressed"] == 0 and second["recovery_suppressed"] == 0
        # PERF-3-FIX-02B (záměrná změna sémantiky): přechodné selhání NENÍ config suppression, ale vyčerpané
        # doručení zapne persistentní delivery backoff — během něj poll nezakládá nové recovery joby
        # (dřív: nový job každý poll). Po expiraci backoffu poll pokus zopakuje (právě 1 nový job).
        db.refresh(device)
        assert device.delivery_failures == 1 and device.delivery_backoff_reason == "UPDATE_REJECTED"
        assert first.get("recovery_backoff") == 1 and second.get("recovery_backoff") == 1
        assert _recovery_jobs(db, device) == 0
        device.delivery_retry_after = datetime.now(timezone.utc) - timedelta(seconds=1)
        db.commit()
        _poll(db, tenant, device)
        assert _recovery_jobs(db, device) == 1
    finally:
        sim.clear_failure_injection(device.hardware_id)


def test_concurrent_recovery_creates_single_job(db, tenant):
    """Existující device lock + has_pending_update_job: dva souběžné běhy -> 1 job (bez zpracování)."""
    _basic_template(db, tenant)
    product, device = _device(db, tenant, price=50.0)
    _update(db, tenant, device)
    sim = get_adapter("simulator")
    sim.set_apply_probability(device.hardware_id, 0.0)
    try:
        product.base_price = Decimal("65.00")
        db.commit()
        _update(db, tenant, device)  # přijato, ale nepotvrzeno -> OUT_OF_SYNC, item SUCCESS
        assert device.sync_status == SyncStatus.OUT_OF_SYNC
        results = []

        def _run():
            s = SessionLocal()
            try:
                d = s.get(ESLDevice, device.id)
                results.append(reconcile_device_after_recovery(s, d))
            finally:
                s.close()

        threads = [threading.Thread(target=_run) for _ in range(2)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(30)
        assert sum(1 for r in results if r is not None) == 1
        assert _recovery_jobs(db, device) == 1
    finally:
        sim.set_apply_probability(device.hardware_id, 1.0)


# =====================================================================================
# B. PRICE_MISMATCH / UPDATE_FAILED lifecycle
# =====================================================================================

def test_no_price_mismatch_right_after_accepted_command_but_after_independent_readback(db, tenant, celery_eager):
    _basic_template(db, tenant)
    product, device = _device(db, tenant, price=50.0)
    sim = get_adapter("simulator")
    _update(db, tenant, device)
    sim.set_apply_probability(device.hardware_id, 0.0)
    try:
        product.base_price = Decimal("52.00")
        db.commit()
        _update(db, tenant, device)
        assert device.sync_status == SyncStatus.OUT_OF_SYNC
        assert _open_events(db, device, "PRICE_MISMATCH") == []  # jen probíhající EPD refresh

        _poll(db, tenant, device)  # nezávislý readback: neshoda trvá -> incident
        _poll(db, tenant, device)
        assert len(_open_events(db, device, "PRICE_MISMATCH")) == 1  # skutečný mismatch zůstává (dedupe)

        sim.force_apply_pending(device.hardware_id)
        _poll(db, tenant, device)
        assert device.sync_status == SyncStatus.IN_SYNC
        assert _open_events(db, device, "PRICE_MISMATCH") == []
        ev = db.query(SystemEvent).filter(SystemEvent.entity_id == str(device.id),
                                          SystemEvent.event_type == "PRICE_MISMATCH").one()
        assert ev.resolved_at is not None and ev.resolved_by is None
    finally:
        sim.set_apply_probability(device.hardware_id, 1.0)


def test_later_in_sync_readback_resolves_update_failed(db, tenant, celery_eager):
    _basic_template(db, tenant)
    product, device = _device(db, tenant, price=50.0)
    sim = get_adapter("simulator")
    _update(db, tenant, device)
    sim.set_fail_next_n_updates(device.hardware_id, 1)
    sim.set_apply_probability(device.hardware_id, 0.0)
    try:
        product.base_price = Decimal("57.00")
        db.commit()
        _update(db, tenant, device)  # pokus 1 selže -> UPDATE_FAILED; retry přijat, ale nepotvrzen
        assert len(_open_events(db, device, "UPDATE_FAILED")) == 1
        assert device.sync_status == SyncStatus.OUT_OF_SYNC

        sim.force_apply_pending(device.hardware_id)
        _poll(db, tenant, device)
        assert device.sync_status == SyncStatus.IN_SYNC
        assert _open_events(db, device, "UPDATE_FAILED") == []
    finally:
        sim.clear_failure_injection(device.hardware_id)
        sim.set_apply_probability(device.hardware_id, 1.0)


# =====================================================================================
# C. ERP_SYNC_FAILED lifecycle
# =====================================================================================

class _Provider(ProductProvider):
    def __init__(self, external_id: str, price: float, fail: bool = False):
        self.external_id, self.price, self.fail = external_id, price, fail

    def get_products(self):
        if self.fail:
            raise RuntimeError("ERP nedostupné")
        return [ProviderProduct(external_id=self.external_id, ean=None, sku=None, name="R2 ERP", price=self.price)]

    def get_product(self, external_id):
        return self.get_products()[0]

    def get_prices(self):
        return self.get_products()

    def get_stores(self):
        return []

    def get_promotions(self):
        return []

    def sync(self):
        return {}


def _integration(db, tenant, name) -> Integration:
    i = Integration(tenant_id=tenant.id, name=name, type=IntegrationType.MOCK, max_auto_price_change_percent=50.0)
    db.add(i)
    db.commit()
    db.refresh(i)
    return i


def _erp_open(db, integration) -> list[SystemEvent]:
    return db.query(SystemEvent).filter(
        SystemEvent.event_type == "ERP_SYNC_FAILED", SystemEvent.entity_id == str(integration.id),
        SystemEvent.is_resolved == False,  # noqa: E712
    ).all()


def test_erp_sync_failed_lifecycle(db, tenant):
    ext = f"R2-ERP-{uuid.uuid4().hex[:6]}"
    a, b = _integration(db, tenant, "A"), _integration(db, tenant, "B")

    failed = run_sync(db, a, _Provider(ext, 100.0, fail=True))
    assert failed.status.value == "FAILED"
    notify_erp_sync_failed(db, tenant_id=tenant.id, integration_id=str(a.id), error="x")  # jako API routa
    assert len(_erp_open(db, a)) == 1

    assert run_sync(db, b, _Provider(ext + "-b", 10.0)).status.value == "SUCCESS"
    assert len(_erp_open(db, a)) == 1  # SUCCESS jiné integrace nic nevyřeší

    assert run_sync(db, a, _Provider(ext, 100.0)).status.value == "SUCCESS"
    assert _erp_open(db, a) == []
    ev = db.query(SystemEvent).filter(SystemEvent.event_type == "ERP_SYNC_FAILED",
                                      SystemEvent.entity_id == str(a.id)).one()
    assert ev.resolved_at is not None and ev.resolved_by is None


def test_erp_partial_failure_keeps_incident_open(db, tenant):
    ext = f"R2-ERP-{uuid.uuid4().hex[:6]}"
    a = _integration(db, tenant, "Partial")
    assert run_sync(db, a, _Provider(ext, 100.0)).status.value == "SUCCESS"
    notify_erp_sync_failed(db, tenant_id=tenant.id, integration_id=str(a.id), error="x")
    partial = run_sync(db, a, _Provider(ext, 400.0))  # podezřelá změna > 50 % -> errors=1
    assert partial.status.value == "FAILED" and partial.errors == 1
    assert len(_erp_open(db, a)) == 1


# =====================================================================================
# D/E. Event resolve authorization, metadata, audit
# =====================================================================================

def _role(db, tenant, role_name: RoleName) -> Role:
    perms = []
    for code in ROLE_PERMISSION_MAP[role_name]:
        perm = db.query(Permission).filter(Permission.code == code).first()
        if perm is None:
            perm = Permission(code=code)
            db.add(perm)
            db.commit()
        perms.append(perm)
    role = Role(tenant_id=tenant.id, name=role_name.value)
    role.permissions = perms
    db.add(role)
    db.commit()
    return role


def _user(db, tenant, role_name: RoleName, stores=()) -> User:
    u = User(tenant_id=tenant.id, email=f"{role_name.value.lower()}-{uuid.uuid4().hex[:6]}@r2.test",
             hashed_password=hash_password("x"), full_name=role_name.value,
             role_id=_role(db, tenant, role_name).id, is_active=True)
    u.stores = list(stores)
    db.add(u)
    db.commit()
    db.refresh(u)
    return u


def _auth(user: User) -> dict:
    return {"Authorization": f"Bearer {create_access_token(str(user.id), str(user.tenant_id))}"}


def _event(db, tenant, entity_type, entity_id, event_type="UPDATE_FAILED", payload=None) -> SystemEvent:
    e = SystemEvent(tenant_id=tenant.id, timestamp=datetime.now(timezone.utc), event_type=event_type,
                    severity="CRITICAL", entity_type=entity_type, entity_id=entity_id,
                    message="ESL X: desired 99.90 ≠ actual 12.30", payload=payload, is_resolved=False)
    db.add(e)
    db.commit()
    db.refresh(e)
    return e


@pytest.fixture()
def world(db, tenant):
    own = Store(tenant_id=tenant.id, name="R2 Own", city="Kladno")
    foreign = Store(tenant_id=tenant.id, name="R2 Foreign", city="Brno")
    db.add_all([own, foreign])
    db.commit()
    _, own_device = _device(db, tenant, store=own)
    _, foreign_device = _device(db, tenant, store=foreign)
    integration = _integration(db, tenant, "R2 Sec")
    return {
        "own": own, "foreign": foreign, "own_device": own_device, "foreign_device": foreign_device,
        "integration": integration,
        "admin": _user(db, tenant, RoleName.TENANT_ADMIN),
        "super": _user(db, tenant, RoleName.SUPER_ADMIN),
        "manager": _user(db, tenant, RoleName.STORE_MANAGER, [own]),
        "operator": _user(db, tenant, RoleName.STORE_OPERATOR, [own]),
        "readonly": _user(db, tenant, RoleName.READ_ONLY, [own]),
    }


def _resolve(user, event_id):
    return client.post(f"/api/dashboard/events/{event_id}/resolve", headers=_auth(user))


def test_resolve_invalid_uuid_is_422(world):
    assert _resolve(world["admin"], "not-a-uuid").status_code == 422


def test_resolve_nonexistent_and_cross_tenant_are_404(db, world):
    assert _resolve(world["admin"], uuid.uuid4()).status_code == 404
    other = Tenant(name="R2 Other", slug=f"r2-other-{uuid.uuid4().hex[:8]}")
    db.add(other)
    db.commit()
    foreign_event = _event(db, other, "Store", str(uuid.uuid4()))
    assert _resolve(world["admin"], foreign_event.id).status_code == 404
    db.refresh(foreign_event)
    assert foreign_event.is_resolved is False


def test_read_only_cannot_resolve_and_sees_no_button(db, tenant, world):
    ev = _event(db, tenant, "ESLDevice", str(world["own_device"].id))
    assert _resolve(world["readonly"], ev.id).status_code == 403
    listed = {e["id"]: e for e in client.get("/api/dashboard/events", headers=_auth(world["readonly"])).json()}
    assert listed[str(ev.id)]["can_resolve"] is False  # vidí vlastní prodejnu, ale nesmí resolve


@pytest.mark.parametrize("who", ["manager", "operator"])
def test_store_scoped_user_resolves_own_store_but_not_foreign(db, tenant, world, who):
    own_ev = _event(db, tenant, "ESLDevice", str(world["own_device"].id))
    foreign_ev = _event(db, tenant, "ESLDevice", str(world["foreign_device"].id))
    own_store_ev = _event(db, tenant, "Store", str(world["own"].id), event_type="GATEWAY_OFFLINE")
    foreign_store_ev = _event(db, tenant, "Store", str(world["foreign"].id), event_type="GATEWAY_OFFLINE")
    assert _resolve(world[who], own_ev.id).status_code == 200
    assert _resolve(world[who], own_store_ev.id).status_code == 200
    assert _resolve(world[who], foreign_ev.id).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
    assert _resolve(world[who], foreign_store_ev.id).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
    db.refresh(foreign_ev)
    assert foreign_ev.is_resolved is False


def test_integration_event_requires_integration_manage(db, tenant, world):
    ev = _event(db, tenant, "Integration", str(world["integration"].id), event_type="ERP_SYNC_FAILED")
    assert _resolve(world["operator"], ev.id).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
    assert _resolve(world["manager"], ev.id).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
    listed_ids = {e["id"] for e in client.get("/api/dashboard/events", headers=_auth(world["operator"])).json()}
    assert str(ev.id) not in listed_ids  # store-scoped bez INTEGRATION_MANAGE ho ani nevidí
    admin_listed = {e["id"]: e for e in client.get("/api/dashboard/events", headers=_auth(world["admin"])).json()}
    assert admin_listed[str(ev.id)]["can_resolve"] is True
    assert _resolve(world["admin"], ev.id).status_code == 200


def test_unknown_or_missing_entity_fails_closed(db, tenant, world):
    unknown = _event(db, tenant, "Weird", "x")
    missing_device = _event(db, tenant, "ESLDevice", str(uuid.uuid4()))
    for ev in (unknown, missing_device):
        assert _resolve(world["manager"], ev.id).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
    assert _resolve(world["admin"], unknown.id).status_code == 200
    assert _resolve(world["super"], missing_device.id).status_code == 200


def test_list_visibility_matches_resolve_scope(db, tenant, world):
    own_ev = _event(db, tenant, "ESLDevice", str(world["own_device"].id))
    foreign_ev = _event(db, tenant, "ESLDevice", str(world["foreign_device"].id))
    # SEC-PROD-4: limit je omezen na 200 (max stránka); právě vytvořené eventy jsou nejnovější -> v první stránce.
    resp = client.get("/api/dashboard/events?limit=200", headers=_auth(world["manager"]))
    assert resp.status_code == 200, (resp.status_code, resp.text)
    listed = {e["id"]: e for e in resp.json()}
    assert str(own_ev.id) in listed and listed[str(own_ev.id)]["can_resolve"] is True
    assert str(foreign_ev.id) not in listed


def test_manual_resolve_metadata_audit_and_idempotence(db, tenant, world):
    ev = _event(db, tenant, "ESLDevice", str(world["own_device"].id), event_type="PRICE_MISMATCH",
                payload={"desired": 99.9, "actual": 12.3})
    first = _resolve(world["manager"], ev.id)
    assert first.status_code == 200
    body = first.json()
    assert body["is_resolved"] is True and body["resolved_by"] == str(world["manager"].id)
    db.refresh(ev)
    assert ev.resolved_at is not None and ev.resolved_by == world["manager"].id
    resolved_at = ev.resolved_at

    second = _resolve(world["admin"], ev.id)  # druhý resolve jiným uživatelem
    assert second.status_code == 200 and second.json()["resolved_by"] == str(world["manager"].id)
    db.refresh(ev)
    assert ev.resolved_at == resolved_at and ev.resolved_by == world["manager"].id

    audits = db.query(AuditLog).filter(AuditLog.action == AuditAction.EVENT_RESOLVED,
                                       AuditLog.entity_id == str(ev.id)).all()
    assert len(audits) == 1
    a = audits[0]
    assert a.user_id == world["manager"].id and a.tenant_id == tenant.id
    assert a.entity_type == "SystemEvent" and a.store_id == world["own"].id
    assert a.details["event_type"] == "PRICE_MISMATCH" and a.details["severity"] == "CRITICAL"
    assert a.details["event_entity_type"] == "ESLDevice" and a.details["event_entity_id"] == str(world["own_device"].id)
    serialized = str(a.details) + str(a.old_value) + str(a.new_value)
    for forbidden in ("message", "payload", "99.9", "12.3", "desired"):
        assert forbidden not in serialized


def test_auto_resolve_has_null_resolved_by(db, tenant, world):
    device = world["own_device"]
    notify_update_failed(db, tenant_id=tenant.id, device_id=str(device.id), hardware_id=device.hardware_id, error="x")
    from app.services.notification_service import resolve_active_event
    assert resolve_active_event(db, tenant_id=tenant.id, event_type="UPDATE_FAILED",
                                entity_type="ESLDevice", entity_id=str(device.id)) is True
    db.commit()
    ev = db.query(SystemEvent).filter(SystemEvent.entity_id == str(device.id),
                                      SystemEvent.event_type == "UPDATE_FAILED").one()
    assert ev.is_resolved and ev.resolved_at is not None and ev.resolved_by is None
    assert db.query(AuditLog).filter(AuditLog.action == AuditAction.EVENT_RESOLVED,
                                     AuditLog.entity_id == str(ev.id)).count() == 0
