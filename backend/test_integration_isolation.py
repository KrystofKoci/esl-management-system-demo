"""
Sdilena test-isolation infrastruktura pro root-level "*_automatic.py"/"*_integration.py"
skripty (test_offline_alert_lifecycle_automatic.py, test_device_timeline_integration.py,
test_battery_lifecycle_automatic.py).

DUVOD: tyto skripty testuji pres SKUTECNE HTTP (+ u offline/timeline skriptu i
skutecne bezici celery_beat), ne izolovanou test DB jako pytest (viz
tests/conftest.py, ktery si pro kazdy test vytvari vlastni nahodny tenant).
Drive se proto prihlasovaly rovnou jako sdileny demo ucet
(tenant_slug="demo", admin@demo.example), cimz vytvarely TEST-* zarizeni a
SystemEvent PRIMO ve sdilenem dev prostredi, ktere normalni uzivatel dema videl
na /dashboard (viz diagnostika "Provozni stav - otevrene udalosti", resena
timto issue).

RESENI: kazdy beh skriptu si vytvori VLASTNI, jednorazovy tenant (nahodny slug)
+ TENANT_ADMIN ucet primo v DB (stejny vzor jako tests/conftest.py fixtures
`tenant`/`tenant_admin_role`/`admin_user`) + minimalni publikovanou sablonu
(bez ni by libovolny update/assign job selhal - viz
esl_update_service.py::_get_default_template_version, "Architektonicky
invariant: ESLRender.template_version_id je vzdy povinne"). Skript se pak
prihlasi k TOMUTO tenantu pres HTTP (login samotny zustava skutecny HTTP
endpoint, jen cilovy tenant uz neni demo) a po skonceni scenare (i pri
CHYBE - volajici skript pouziva try/finally) provede best-effort likvidaci
vseho, co si sam vytvoril.

Permission radky jsou SDILENE/globalni (Permission.code je unique napric
tenanty, viz app/models/auth.py) - `cleanup_tenant` je proto nikdy nemaze,
jen odpoji z `role_permissions` pro smazavanou roli.
"""
import uuid

from sqlalchemy.orm import Session

from app.core.security import hash_password
from app.models.tenant import Tenant
from app.models.auth import User, Role, Permission, PermissionCode, RoleName
from app.models.audit import SystemEvent, AuditLog
from app.models.esl import (
    ESLDevice, ESLUpdateJob, ESLUpdateJobItem, ESLRender, ESLAssignment,
    ESLTemplate, ESLTemplateVersion,
)
from app.models.product import Product, ProductPrice

ISOLATED_TEST_PASSWORD = "IsolatedTest123!"


def create_isolated_tenant(db: Session, *, label: str) -> tuple[uuid.UUID, str, str, str]:
    """
    Vytvori jednorazovy tenant + TENANT_ADMIN ucet + minimalni publikovanou
    sablonu pro jeden beh integracniho skriptu. Vraci (tenant_id, tenant_slug,
    email, password) — `tenant_id` pro nasledny `cleanup_tenant`, zbytek pro
    HTTP login. Stejny vzor jako tests/conftest.py fixtures
    tenant/tenant_admin_role/admin_user, jen volany primo ze standalone
    skriptu (ne pres pytest fixture injection).
    """
    slug = f"itest-{label}-{uuid.uuid4().hex[:8]}"
    tenant = Tenant(name=f"Integration Test ({label})", slug=slug, is_active=True)
    db.add(tenant)
    db.commit()
    db.refresh(tenant)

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

    email = f"itest-{label}@isolated.test"
    user = User(
        tenant_id=tenant.id, email=email, hashed_password=hash_password(ISOLATED_TEST_PASSWORD),
        full_name=f"Integration Test ({label})", role_id=role.id, is_active=True,
    )
    db.add(user)
    db.commit()

    # Bez alespon jedne publikovane sablony by KAZDY update/assign job v
    # tomto tenantu selhal (viz esl_update_service.py::_get_default_template_version) —
    # scenare, ktere assign/price change pouzivaji (timeline, battery), by jinak
    # neprosly beze zmeny sve vlastni logiky. Minimalni kopie seed.py struktury.
    template = ESLTemplate(
        tenant_id=tenant.id, name="Isolated Test Template",
        display_width=296, display_height=128, is_active=True,
    )
    db.add(template)
    db.flush()
    db.add(ESLTemplateVersion(
        tenant_id=tenant.id, template_id=template.id, version=1, is_published=True,
        elements=[
            {"type": "PRODUCT_NAME", "x": 8, "y": 8, "width": 280, "height": 24,
             "font": "default", "size": 14, "alignment": "left",
             "data_binding": "PRODUCT_NAME", "visibility_condition": None, "static_text": None},
            {"type": "PRICE", "x": 8, "y": 60, "width": 200, "height": 40,
             "font": "default", "size": 24, "alignment": "left",
             "data_binding": "PRICE", "visibility_condition": None, "static_text": None},
        ],
    ))
    db.commit()

    return tenant.id, slug, email, ISOLATED_TEST_PASSWORD


def cleanup_tenant(db: Session, tenant_id) -> list[str]:
    """
    Best-effort likvidace VSECH radku vytvorenych pod timto jednorazovym
    tenantem, v FK-bezpecnem poradi (deti pred rodici). Musi se volat z
    `finally` ve volajicim skriptu, tedy i po neuspesnem/prerusenem scenari —
    proto kazdy krok bezi nezavisle (vlastni try/except + rollback), aby
    selhani jednoho kroku (napr. neocekavana zavislost pridana pozdeji)
    nezablokovalo uklizeni zbytku.

    Vraci seznam kroku, ktere se NEPOVEDLY (prazdny seznam = uplny uspesny
    uklid). Volajici skript tento seznam vypise, aby pripadny neuplny cleanup
    nebyl tichy.
    """
    tid = tenant_id if isinstance(tenant_id, uuid.UUID) else uuid.UUID(str(tenant_id))
    failures: list[str] = []

    def _step(label, fn):
        try:
            fn()
            db.commit()
        except Exception as exc:  # noqa: BLE001 — cleanup nesmi shodit skript, jen se nahlasi
            db.rollback()
            failures.append(f"{label}: {exc}")

    # Poradi: nejdriv radky, na ktere neco jineho odkazuje FK, az pak to, na
    # co odkazuji (esl_devices/products az po vsem, co na ne ma FK; role/user/
    # tenant uplne nakonec).
    _step("system_events", lambda: db.query(SystemEvent).filter(SystemEvent.tenant_id == tid).delete())
    _step("audit_logs", lambda: db.query(AuditLog).filter(AuditLog.tenant_id == tid).delete())
    _step("esl_update_job_items", lambda: db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.tenant_id == tid).delete())
    _step("esl_renders", lambda: db.query(ESLRender).filter(ESLRender.tenant_id == tid).delete())
    _step("esl_update_jobs", lambda: db.query(ESLUpdateJob).filter(ESLUpdateJob.tenant_id == tid).delete())
    _step("esl_assignments", lambda: db.query(ESLAssignment).filter(ESLAssignment.tenant_id == tid).delete())
    _step("esl_devices", lambda: db.query(ESLDevice).filter(ESLDevice.tenant_id == tid).delete())
    _step("product_prices", lambda: db.query(ProductPrice).filter(ProductPrice.tenant_id == tid).delete())
    _step("products", lambda: db.query(Product).filter(Product.tenant_id == tid).delete())
    _step("esl_template_versions", lambda: db.query(ESLTemplateVersion).filter(ESLTemplateVersion.tenant_id == tid).delete())
    _step("esl_templates", lambda: db.query(ESLTemplate).filter(ESLTemplate.tenant_id == tid).delete())

    def _delete_users_and_roles():
        for user in db.query(User).filter(User.tenant_id == tid).all():
            db.delete(user)
        db.flush()
        for role in db.query(Role).filter(Role.tenant_id == tid).all():
            role.permissions = []  # jen odpoji sdilene Permission radky z role_permissions, nemaze je
            db.flush()
            db.delete(role)
    _step("users_and_roles", _delete_users_and_roles)

    _step("tenant", lambda: db.query(Tenant).filter(Tenant.id == tid).delete())

    return failures
