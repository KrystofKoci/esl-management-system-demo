"""
E2E-2: seed izolovaného E2E stacku (`docker-compose.e2e.yml`, služba `e2e-seed`).

FAIL CLOSED — odmítne běžet, pokud neplatí VŠE:
- ENVIRONMENT=e2e (nikdy development/test/production),
- ESL_E2E_STACK=esl-e2e (marker nastavený jen v E2E compose),
- DATABASE_URL míří na host `db-e2e` a databázi `esl_e2e`, a připojená DB to
  skutečně potvrzuje (`current_database()`),
- Redis/Celery URL míří na host `redis-e2e`,
- DB je na Alembic head (schéma výhradně z migrate jobu, žádný create_all),
- v DB nejsou žádní jiní tenanti než E2E (ochrana proti záměně s dev/prod DB),
- E2E_USER_PASSWORD je nastavené (min. 12 znaků) — heslo se nikdy nevypisuje.

Data (deterministická, idempotentní get-or-create; druhé spuštění nic neduplikuje):
- Tenant A `e2e-a` (prodejny A1, A2) a Tenant B `e2e-b` (prodejna B1),
- uživatelé a-admin, a-super, a1-manager, a2-manager, a1-operator, a1-readonly, b-admin,
- produkty s pevnou cenou a EAN, BASIC/PROMO šablony pro oba tenanty,
- lokační strom v A1, MOCK integrace,
- dedikovaná simulator zařízení per P0 scénář, uvedená do IN_SYNC skutečným
  update workflow (create_update_job + process_update_job), ne přepsáním stavu.

Spouštět: `python -m app.e2e.seed` (jen uvnitř E2E stacku).
"""
from __future__ import annotations

import os
import sys
from dataclasses import dataclass
from urllib.parse import urlsplit

from sqlalchemy import text
from sqlalchemy.engine.url import make_url

from app.core.config import Settings, settings as default_settings

E2E_ENVIRONMENT = "e2e"
E2E_STACK_MARKER = "esl-e2e"
E2E_DB_NAME = "esl_e2e"
E2E_DB_HOST = "db-e2e"
E2E_REDIS_HOST = "redis-e2e"
PASSWORD_MIN_LENGTH = 12
MFA_ENROLL_EMAIL = "a-mfa-new@e2e.example.com"

TENANT_A = ("e2e-a", "E2E Tenant A")
TENANT_B = ("e2e-b", "E2E Tenant B")
E2E_TENANT_SLUGS = {TENANT_A[0], TENANT_B[0]}

# (tenant slug, external_id, name, city)
STORES = [
    # 8A-2B-9B: region pro seskupení dashboardu (pohled sítě).
    ("e2e-a", "E2E-A1", "E2E Prodejna A1", "Kladno", "Středočeský kraj"),
    ("e2e-a", "E2E-A2", "E2E Prodejna A2", "Praha", "Hlavní město Praha"),
    ("e2e-b", "E2E-B1", "E2E Prodejna B1", "Brno", "Jihomoravský kraj"),
]

# (tenant slug, email, full name, role, store external_ids)
USERS = [
    ("e2e-a", "a-admin@e2e.example.com", "E2E A Admin", "TENANT_ADMIN", []),
    ("e2e-a", "a-super@e2e.example.com", "E2E A Super", "SUPER_ADMIN", []),
    ("e2e-a", "a1-manager@e2e.example.com", "E2E A1 Manager", "STORE_MANAGER", ["E2E-A1"]),
    ("e2e-a", "a2-manager@e2e.example.com", "E2E A2 Manager", "STORE_MANAGER", ["E2E-A2"]),
    ("e2e-a", "a1-operator@e2e.example.com", "E2E A1 Operator", "STORE_OPERATOR", ["E2E-A1"]),
    ("e2e-a", "a1-readonly@e2e.example.com", "E2E A1 ReadOnly", "READ_ONLY", ["E2E-A1"]),
    ("e2e-b", "b-admin@e2e.example.com", "E2E B Admin", "TENANT_ADMIN", []),
    # SEC-PROD-3: vyhrazení uživatelé pro password P0 (změna hesla / admin reset) — ostatní role
    # tím zůstanou nedotčené (sdílené storageState sessions).
    ("e2e-a", "a1-pwchange@e2e.example.com", "E2E A1 PwChange", "READ_ONLY", ["E2E-A1"]),
    ("e2e-a", "a1-pwreset@e2e.example.com", "E2E A1 PwReset", "READ_ONLY", ["E2E-A1"]),
    # 8A-2B-9B: pohled OBLASTI (2 prodejny) a prázdný stav dashboardu (žádná prodejna).
    ("e2e-a", "a-area@e2e.example.com", "E2E A Area Manager", "STORE_MANAGER", ["E2E-A1", "E2E-A2"]),
    ("e2e-a", "a-nostore@e2e.example.com", "E2E A No Store", "STORE_OPERATOR", []),
    ("e2e-a", MFA_ENROLL_EMAIL, "E2E A Nový správce", "TENANT_ADMIN", []),
    # 8A-2B-12B: vyhrazení uživatelé — správa vlastního MFA a zapomenutí / export osobních údajů.
    ("e2e-a", "a1-mfa@e2e.example.com", "E2E A1 MFA", "READ_ONLY", ["E2E-A1"]),
    ("e2e-a", "a1-forget@e2e.example.com", "E2E A1 Zapomenout", "READ_ONLY", ["E2E-A1"]),      # 8A-2B-12A: první zápis MFA
]

# (tenant slug, external_erp_id, name, base_price, ean)
PRODUCTS = [
    ("e2e-a", "E2E-P-ESL", "E2E Registrace produkt", "19.90", "8590000000163"),
    ("e2e-a", "E2E-P-PRICE", "E2E Chléb kmínový", "39.90", "8590000000101"),
    ("e2e-a", "E2E-P-TPL", "E2E Máslo 250 g", "54.90", "8590000000118"),
    ("e2e-a", "E2E-P-CAMP", "E2E Káva mletá 250 g", "129.90", "8590000000125"),
    ("e2e-a", "E2E-P-NOTIF", "E2E Jogurt bílý", "14.90", "8590000000132"),
    ("e2e-a", "E2E-P-RBAC1", "E2E Mléko 1 l", "24.90", "8590000000149"),
    ("e2e-a", "E2E-P-RBAC2", "E2E Rohlík", "3.90", "8590000000156"),
    ("e2e-a", "E2E-P-OPER", "E2E Voda 1,5 l", "12.90", "8590000000170"),
    ("e2e-b", "E2E-P-B", "E2E B Sýr eidam", "79.90", "8590000000200"),
]

# (tenant slug, hardware_id, store external_id, product external_erp_id)
DEVICES = [
    ("e2e-a", "E2E-A1-PRICE", "E2E-A1", "E2E-P-PRICE"),
    ("e2e-a", "E2E-A1-TPL", "E2E-A1", "E2E-P-TPL"),
    ("e2e-a", "E2E-A1-CAMP", "E2E-A1", "E2E-P-CAMP"),
    ("e2e-a", "E2E-A1-NOTIF", "E2E-A1", "E2E-P-NOTIF"),
    ("e2e-a", "E2E-A1-RBAC", "E2E-A1", "E2E-P-RBAC1"),
    ("e2e-a", "E2E-A2-RBAC", "E2E-A2", "E2E-P-RBAC2"),
    ("e2e-b", "E2E-B1-ISO", "E2E-B1", "E2E-P-B"),
]

# Lokační strom v A1: oddělení -> ulička -> regál -> pozice
LOCATION_A1 = ("Potraviny E2E", "Ulička 1", "Regál A", [f"Pozice {i:02d}" for i in range(1, 7)])


class E2ESeedRefused(SystemExit):
    """Seed odmítnut. Zpráva nikdy neobsahuje hodnoty secretů/URL."""


@dataclass(frozen=True)
class GuardResult:
    problems: list[str]

    @property
    def ok(self) -> bool:
        return not self.problems


def check_e2e_config(s: Settings, env: dict[str, str]) -> GuardResult:
    """Čistě konfigurační kontrola (bez DB). Prázdný seznam = OK."""
    problems: list[str] = []
    if s.ENVIRONMENT != E2E_ENVIRONMENT:
        problems.append("ENVIRONMENT musí být přesně 'e2e'")
    if s.is_production:
        problems.append("production prostředí je pro E2E seed zakázané")
    if env.get("ESL_E2E_STACK", "") != E2E_STACK_MARKER:
        problems.append("ESL_E2E_STACK marker chybí nebo nesouhlasí (seed běží jen v E2E compose)")
    try:
        url = make_url(s.DATABASE_URL)
        if url.database != E2E_DB_NAME:
            problems.append(f"DATABASE_URL musí mířit na databázi '{E2E_DB_NAME}'")
        if url.host != E2E_DB_HOST:
            problems.append(f"DATABASE_URL musí mířit na host '{E2E_DB_HOST}'")
    except Exception:  # noqa: BLE001
        problems.append("DATABASE_URL nelze zparsovat")
    for name in ("REDIS_URL", "CELERY_BROKER_URL", "CELERY_RESULT_BACKEND"):
        if urlsplit(getattr(s, name) or "").hostname != E2E_REDIS_HOST:
            problems.append(f"{name} musí mířit na host '{E2E_REDIS_HOST}'")
    if s.NOTIFY_EMAIL_ENABLED:
        problems.append("NOTIFY_EMAIL_ENABLED musí být v E2E vypnuté")
    if len(env.get("E2E_USER_PASSWORD", "")) < PASSWORD_MIN_LENGTH:
        problems.append(f"E2E_USER_PASSWORD chybí nebo je kratší než {PASSWORD_MIN_LENGTH} znaků")
    return GuardResult(problems)


def check_e2e_database(db) -> GuardResult:
    """Kontrola skutečně připojené DB: jméno, Alembic head, žádní cizí tenanti."""
    from app.core.production_guard import check_schema_at_head

    current_db = db.execute(text("SELECT current_database()")).scalar()
    if current_db != E2E_DB_NAME:
        return GuardResult([f"připojená databáze není '{E2E_DB_NAME}'"])
    problems = check_schema_at_head(db.get_bind())
    if problems:
        return GuardResult(problems)
    slugs = {row[0] for row in db.execute(text("SELECT slug FROM tenants"))}
    foreign = slugs - E2E_TENANT_SLUGS
    if foreign:
        return GuardResult([f"DB obsahuje {len(foreign)} ne-E2E tenant(y) — nejde o čistou E2E databázi"])
    return GuardResult([])


def _refuse(problems: list[str]) -> None:
    raise E2ESeedRefused("[e2e-seed] ODMÍTNUTO:\n  - " + "\n  - ".join(problems))


def _get_or_create(db, model, filters: dict, **values):
    obj = db.query(model).filter_by(**filters).first()
    if obj is None:
        obj = model(**filters, **values)
        db.add(obj)
        db.flush()
    return obj


def _seed_data(db, password: str, mfa_secret: str | None = None) -> dict[str, int]:
    from app.hardware.registry import get_registered_adapter
    from app.hardware.simulator_topology import SIMULATOR_ADAPTER_KEY, attach_device
    from app.services import mfa_service
    from app.services.device_lifecycle_service import provision_now
    from app.core.security import hash_password, verify_password
    from app.models.auth import Permission, Role, User
    from app.models.esl import ESLAssignment, ESLDevice, SyncStatus
    from app.models.integration import Integration, IntegrationType
    from app.models.product import Product
    from app.models.store import Aisle, Department, Shelf, ShelfPosition, Store
    from app.models.tenant import Tenant
    from app.seed import ALL_PERMISSIONS, ROLE_PERMISSION_MAP, ensure_default_templates
    from app.services.esl_update_service import create_update_job, process_update_job

    tenants: dict[str, Tenant] = {}
    for slug, name in (TENANT_A, TENANT_B):
        tenants[slug] = _get_or_create(db, Tenant, {"slug": slug}, name=name, is_active=True)
    db.commit()

    perms = {code: _get_or_create(db, Permission, {"code": code}) for code in ALL_PERMISSIONS}
    roles: dict[tuple[str, str], Role] = {}
    for slug, tenant in tenants.items():
        for role_name, codes in ROLE_PERMISSION_MAP.items():
            role = _get_or_create(db, Role, {"tenant_id": tenant.id, "name": role_name.value})
            role.permissions = [perms[c] for c in codes]
            roles[(slug, role_name.value)] = role
    db.commit()

    stores: dict[str, Store] = {}
    for slug, ext, name, city, region in STORES:
        stores[ext] = _get_or_create(
            db, Store, {"tenant_id": tenants[slug].id, "external_id": ext},
            name=name, city=city, region=region, address="E2E 1", postal_code="10000", is_active=True,
        )
    db.commit()

    for slug, email, full_name, role_name, store_exts in USERS:
        user = db.query(User).filter_by(tenant_id=tenants[slug].id, email=email).first()
        if user is None:
            user = User(tenant_id=tenants[slug].id, email=email, hashed_password=hash_password(password),
                        full_name=full_name, role_id=roles[(slug, role_name)].id, is_active=True)
            db.add(user)
        elif not verify_password(password, user.hashed_password):
            user.hashed_password = hash_password(password)
        user.role_id = roles[(slug, role_name)].id
        user.is_active = True
        user.stores = [stores[e] for e in store_exts]
        # 8A-2B-12A: správci mají MFA povinné — seed jim zapíše TOTP tajemství běhu (E2E_MFA_SECRET), aby se testy
        # přihlásily kódem. Účet MFA_ENROLL_EMAIL zůstává záměrně BEZ MFA: na něm E2E prochází první zápis.
        db.flush()
        if mfa_secret and role_name in mfa_service.ADMIN_ROLES and email != MFA_ENROLL_EMAIL and not user.mfa_enabled:
            mfa_service.enable_with_secret(db, user, mfa_secret)
    db.commit()

    dept_name, aisle_name, shelf_name, positions = LOCATION_A1
    a1 = stores["E2E-A1"]
    dept = _get_or_create(db, Department, {"tenant_id": a1.tenant_id, "store_id": a1.id, "name": dept_name})
    aisle = _get_or_create(db, Aisle, {"tenant_id": a1.tenant_id, "department_id": dept.id, "name": aisle_name})
    shelf = _get_or_create(db, Shelf, {"tenant_id": a1.tenant_id, "aisle_id": aisle.id, "name": shelf_name})
    for label in positions:
        _get_or_create(db, ShelfPosition, {"tenant_id": a1.tenant_id, "shelf_id": shelf.id, "label": label})
    db.commit()

    products: dict[str, Product] = {}
    for slug, ext, name, price, ean in PRODUCTS:
        products[ext] = _get_or_create(
            db, Product, {"tenant_id": tenants[slug].id, "external_erp_id": ext},
            name=name, base_price=price, currency="CZK", ean=ean, sku=ext,
        )
    db.commit()

    for tenant in tenants.values():
        for line in ensure_default_templates(db, tenant):
            print(f"[e2e-seed] {tenant.slug}: {line}")
        _get_or_create(db, Integration, {"tenant_id": tenant.id, "type": IntegrationType.MOCK},
                       name="E2E ERP (Mock)", config={}, is_active=True, max_auto_price_change_percent=50.0)
    db.commit()

    # 8A-2B-11B: tenant B má ZAPNUTÉ zákonné náležitosti cenovky (tenant A je má vypnuté). Jeho produkt nemá údaje
    # o balení -> cenovka E2E-B1-ISO dostane při doručení výjimku „chybí údaj pro jednotkovou cenu“ (UI: čítače výjimek).
    from app.services import price_compliance_service

    price_compliance_service.configure(db, tenants[TENANT_B[0]].id, enabled=True, source="E2E_SEED")

    simulator = get_registered_adapter(SIMULATOR_ADAPTER_KEY)
    synced = 0
    for slug, hw_id, store_ext, product_ext in DEVICES:
        tenant = tenants[slug]
        product = products[product_ext]
        device = db.query(ESLDevice).filter_by(hardware_id=hw_id).first()
        if device is not None and device.tenant_id != tenant.id:
            _refuse([f"zařízení {hw_id} patří jinému tenantu"])
        created = device is None
        if created:
            device = ESLDevice(
                tenant_id=tenant.id, hardware_id=hw_id, manufacturer="simulator", model="SIM-1",
                adapter_type="simulator", display_width=296, display_height=128,
                display_colors=["black", "white"],
                capabilities={"display": True, "colors": ["black", "white"], "battery": True},
                store_id=stores[store_ext].id,
            )
            db.add(device)
        # 8A-2B-3: simulátorová connection tenantu + výchozí gateway prodejny (stejný helper jako runtime).
        attach_device(db, device)
        db.flush()
        if created:
            # 8A-2B-6: nové zařízení projde stejnou trvalou PROVISION operací jako registrace přes API
            # (commit -> executor -> ACTIVE). Existující zařízení se znovu neprovisionuje.
            provision_now(db, device)
        simulator.set_online(hw_id, True, connection_id=device.provider_connection_id)
        simulator.set_battery(hw_id, 95, connection_id=device.provider_connection_id)
        if device.assigned_product_id != product.id:
            device.assigned_product_id = product.id
            device.desired_price = float(product.base_price)
            db.add(ESLAssignment(tenant_id=tenant.id, esl_device_id=device.id, product_id=product.id,
                                 template_id=device.assigned_template_id))
        db.commit()
        if device.sync_status != SyncStatus.IN_SYNC:
            # Skutečný update workflow (stejný jako POST /api/esl/{id}/update), žádné přepsání stavu.
            job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=None, reason="E2E_SEED")
            process_update_job(db, job)
            db.refresh(device)
        if device.sync_status != SyncStatus.IN_SYNC:
            _refuse([f"zařízení {hw_id} se po seedu nedostalo do IN_SYNC ({device.sync_status.value})"])
        synced += 1

    # 8A-2B-3: seedovaná zařízení MUSÍ běžet nad simulátorovou topologií — jinak seed odmítne.
    from sqlalchemy import func

    from app.models.hardware import ESLProviderConnection, Gateway

    seeded = db.query(ESLDevice).filter(ESLDevice.hardware_id.in_([hw for _slug, hw, _store, _product in DEVICES]))
    linked = seeded.filter(ESLDevice.provider_connection_id.isnot(None)).count()
    with_gateway = seeded.filter(ESLDevice.store_id.isnot(None), ESLDevice.gateway_id.isnot(None)).count()
    store_bound = seeded.filter(ESLDevice.store_id.isnot(None)).count()
    connections = db.query(func.count(ESLProviderConnection.id)).filter(
        ESLProviderConnection.connection_mode == "SIMULATED",
        ESLProviderConnection.id.in_(seeded.with_entities(ESLDevice.provider_connection_id))).scalar()
    gateways = db.query(func.count(Gateway.id)).filter(Gateway.id.in_(seeded.with_entities(ESLDevice.gateway_id))).scalar()
    if linked != len(DEVICES) or with_gateway != store_bound:
        _refuse([f"simulátorová topologie není úplná: {linked}/{len(DEVICES)} zařízení s connection, "
                 f"{with_gateway}/{store_bound} zařízení prodejen s gateway"])

    # 8A-2B-5: IN_SYNC seedovaných zařízení musí stát na potvrzeném OTISKU obsahu, ne na shodě cen.
    confirmed = seeded.filter(
        ESLDevice.display_sync_state == "IN_SYNC", ESLDevice.desired_version >= 1,
        ESLDevice.desired_fingerprint.isnot(None), ESLDevice.desired_fingerprint == ESLDevice.confirmed_fingerprint,
        ESLDevice.confirmation_level == "DISPLAY_CONFIRMED", ESLDevice.confirmed_at.isnot(None),
    ).count()
    if confirmed != len(DEVICES):
        _refuse([f"stav displeje není potvrzený otiskem: {confirmed}/{len(DEVICES)} zařízení"])

    return {"tenants": len(tenants), "stores": len(stores), "users": len(USERS),
            "products": len(products), "devices_in_sync": synced, "devices_display_confirmed": confirmed,
            "simulator_connections": connections, "simulator_gateways": gateways,
            "devices_linked": linked, "devices_with_gateway": with_gateway}


def run(s: Settings | None = None, env: dict[str, str] | None = None) -> dict[str, int]:
    s = s or default_settings
    env = dict(os.environ) if env is None else env
    guard = check_e2e_config(s, env)
    if not guard.ok:
        _refuse(guard.problems)

    from app.db.session import SessionLocal
    import app.models  # noqa: F401

    db = SessionLocal()
    try:
        guard = check_e2e_database(db)
        if not guard.ok:
            _refuse(guard.problems)
        summary = _seed_data(db, env["E2E_USER_PASSWORD"], env.get("E2E_MFA_SECRET") or None)
    finally:
        db.close()
    print(f"[e2e-seed] HOTOVO: {summary} (heslo z E2E_USER_PASSWORD, nevypisuje se)")
    return summary


if __name__ == "__main__":
    try:
        run()
    except E2ESeedRefused as exc:
        print(str(exc), file=sys.stderr)
        sys.exit(2)
