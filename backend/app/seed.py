"""
Seed script (spec bod 41, 46 Phase 1-3).

Vytvoří:
- schéma DB (pro rychlý dev start; v produkci se používá výhradně `alembic upgrade head`)
- 5 rolí + permissions (RBAC, spec bod 5)
- tenant "Demo Retail" (slug: demo)
- admin uživatele
- 3 demo prodejny (Demo Retail Kladno, Demo Retail Praha, Demo Retail Brno)
- lokační hierarchii Store→Department→Aisle→Shelf→ShelfPosition pro každou prodejnu
  (Potraviny→Pečivo→Regál 01→Pozice 01), nutnou pro ESL assignment flow
- 30 demo produktů (přes MockProductProvider, žádná reálná data Demo Retail)
- demo šablony "Základní šablona" (výchozí pro ESL bez vlastní šablony) a "Akční šablona",
  obě s publikovanou verzí (viz ensure_default_templates)
- 20 simulator ESL zařízení
- jednu MOCK integraci

Spouštět: `python -m app.seed` uvnitř backend kontejneru.
Idempotentní — lze spustit opakovaně bez duplicit.

Nový layout šablon pro EXISTUJÍCÍ tenant (opt-in, append-only, ručně upravené
šablony nepřepisuje): `python -m app.seed --upgrade-templates`.

DEPLOY-2 — PRODUCTION (ENVIRONMENT=production) je jiný, bezpečný režim:
- vyžaduje explicitní opt-in `ESL_SEED_ALLOW_PRODUCTION=true`,
- admin heslo VÝHRADNĚ z `ESL_SEED_ADMIN_PASSWORD` (min. 12 znaků, ne
  placeholder), nikdy se nevypisuje; žádné známé výchozí heslo,
- NEVOLÁ `Base.metadata.create_all` — schéma musí být na Alembic head
  (migrate job), jinak seed odmítne běžet,
- vytvoří jen bootstrap: tenant, RBAC role, admin, výchozí šablony — žádné
  demo prodejny/produkty/simulator zařízení/MOCK integraci.
Development chování je beze změny.
"""
import os
import uuid

from app.db.session import Base, engine, SessionLocal
import app.models  # noqa: F401
from app.core.config import settings
from app.core.security import hash_password
from app.models.tenant import Tenant
from app.models.auth import User, Role, Permission, PermissionCode, RoleName
from app.models.store import Store, Department, Aisle, Shelf, ShelfPosition
from app.models.product import Product
from app.models.esl import ESLDevice, ESLTemplate, ESLTemplateVersion, TemplateRole
from app.models.integration import Integration, IntegrationType
from app.services.providers.mock_provider import MockProductProvider
from app.hardware.registry import get_registered_adapter
from app.hardware.simulator_topology import SIMULATOR_ADAPTER_KEY, attach_device
from app.services.device_lifecycle_service import provision_now

ALL_PERMISSIONS = [p.value for p in PermissionCode]

# Výchozí mapování rolí na permissions (spec bod 5)
ROLE_PERMISSION_MAP = {
    RoleName.SUPER_ADMIN: ALL_PERMISSIONS,
    RoleName.TENANT_ADMIN: ALL_PERMISSIONS,
    RoleName.STORE_MANAGER: [
        PermissionCode.PRODUCT_READ.value, PermissionCode.PRICE_WRITE.value,
        PermissionCode.ESL_ASSIGN.value, PermissionCode.ESL_UPDATE.value, PermissionCode.AUDIT_READ.value,
        # PROMO-3A1 bod 9 (AS-IS od PROMO-3A5): campaign API vynucuje navíc store-scope —
        # mutace jen pokud všechny prodejny kampaně leží ve scope (`campaign_service.can_mutate_campaign`).
        PermissionCode.PROMOTION_READ.value, PermissionCode.PROMOTION_WRITE.value, PermissionCode.PROMOTION_SCHEDULE.value,
    ],
    RoleName.STORE_OPERATOR: [
        PermissionCode.PRODUCT_READ.value, PermissionCode.ESL_ASSIGN.value, PermissionCode.ESL_UPDATE.value,
        PermissionCode.PROMOTION_READ.value,
    ],
    RoleName.READ_ONLY: [PermissionCode.PRODUCT_READ.value, PermissionCode.PROMOTION_READ.value],
}

BASIC_TEMPLATE_NAME = "Základní šablona"
PROMO_TEMPLATE_NAME = "Akční šablona"


def _el(type_, x, y, width, height, *, size, binding=None, static_text=None, alignment="left", visibility=None):
    return {
        "type": type_, "x": x, "y": y, "width": width, "height": height,
        "font": "default", "size": size, "alignment": alignment,
        "data_binding": binding, "visibility_condition": visibility, "static_text": static_text,
    }


# Původní seedovaná "Základní šablona" (verze 1 před layoutem s EAN). Slouží JEN k
# rozpoznání netknutého seedu při `--upgrade-templates` — ručně upravená šablona
# se s ní nerovná a nikdy se automaticky nepřepisuje.
LEGACY_BASIC_ELEMENTS = [
    _el("PRODUCT_NAME", 8, 8, 280, 24, size=14, binding="PRODUCT_NAME"),
    _el("PRICE", 8, 60, 200, 40, size=24, binding="PRICE"),
]

# Displej 296×128 px. Cena je nejvýraznější prvek (největší `size`). Text se při
# přetečení `width` zmenšuje (render_service._draw_text), takže dlouhé názvy/ceny
# nepřetečou displej. `PRICE` je promo-aware: s aktivní promocí ukáže promo cenu,
# jinak základní — stejná hodnota, jaká se posílá jako desired_price.
BASIC_TEMPLATE_ELEMENTS = [
    _el("PRODUCT_NAME", 8, 6, 280, 22, size=16, binding="PRODUCT_NAME"),
    _el("PRICE", 8, 34, 280, 62, size=46, binding="PRICE", alignment="right"),
    _el("TEXT", 8, 112, 28, 14, size=10, static_text="EAN", visibility="ean.exists"),
    _el("EAN", 38, 112, 180, 14, size=10, binding="EAN", visibility="ean.exists"),
]

# Horní část: název + jednotková cena; vlevo AKCE / původní cena / procento slevy;
# vpravo dominantní cena; dole EAN. Prvky s promo informací se zobrazí jen při
# skutečné promoci/slevě. Bez promoce zůstane název, cena (základní) a EAN.
PROMO_TEMPLATE_ELEMENTS = [
    _el("PRODUCT_NAME", 8, 3, 280, 20, size=16, binding="PRODUCT_NAME"),
    _el("UNIT_PRICE", 8, 23, 280, 13, size=10, binding="UNIT_PRICE", visibility="unit_price.exists"),
    _el("TEXT", 8, 40, 100, 26, size=22, static_text="AKCE", visibility="promotion.exists"),
    _el("TEXT", 8, 70, 32, 13, size=10, static_text="dříve", visibility="discount.exists"),
    _el("ORIGINAL_PRICE", 44, 70, 64, 13, size=10, binding="ORIGINAL_PRICE", visibility="discount.exists"),
    _el("DISCOUNT_PERCENT", 8, 88, 100, 20, size=18, binding="DISCOUNT_PERCENT", visibility="discount.exists"),
    _el("PRICE", 112, 44, 176, 60, size=36, binding="PRICE", alignment="right"),
    _el("TEXT", 8, 112, 28, 14, size=10, static_text="EAN", visibility="ean.exists"),
    _el("EAN", 38, 112, 180, 14, size=10, binding="EAN", visibility="ean.exists"),
]


def _get_template(db, tenant, name):
    return db.query(ESLTemplate).filter(ESLTemplate.tenant_id == tenant.id, ESLTemplate.name == name).first()


def _publish_new_version(db, template, elements) -> int:
    """Append-only: nová verze, ostatní se odpublikují (stejně jako POST /templates/{id}/versions)."""
    last = (
        db.query(ESLTemplateVersion).filter(ESLTemplateVersion.template_id == template.id)
        .order_by(ESLTemplateVersion.version.desc()).first()
    )
    number = (last.version + 1) if last else 1
    db.query(ESLTemplateVersion).filter(ESLTemplateVersion.template_id == template.id).update({"is_published": False})
    db.add(ESLTemplateVersion(
        tenant_id=template.tenant_id, template_id=template.id, version=number,
        elements=[dict(e) for e in elements], is_published=True,
    ))
    db.commit()
    return number


# --- 8A-2B-11B: varianty výchozích šablon se zákonnými náležitostmi --------------------------------------------
# Publikují se JEN na vyžádání (ops CLI price-compliance --publish-templates) jako nová verze kanonické BASIC /
# PROMO šablony tenantu, který náležitosti zapíná; výchozí šablony ostatních tenantů se nemění. Ceny česky
# ("29,90 Kč"), jednotková cena pod cenou, u slevy „Nejnižší cena za 30 dní před slevou: X Kč“ a „−Y %“, u ovoce
# a zeleniny původ / jakost / odrůda. Prvek bez hodnoty se nekreslí.
def _legal(binding, x, y, width, height, *, size, alignment="left", prefix=None, **extra):
    element = _el("TEXT", x, y, width, height, size=size, binding=binding, alignment=alignment, **extra)
    if prefix:
        element["prefix"] = prefix
    return element


def _cs(element: dict) -> dict:
    return {**element, "price_format": "cs"}


_PRODUCE_ROW = [
    # 8A-2B-11BP: šířky podle kontroly čitelnosti — „Jakost: II.“ se do původních 62 px písmem 10 px nevešlo.
    _legal("LEGAL_COUNTRY_OF_ORIGIN", 8, 24, 146, 12, size=10, prefix="Původ: "),
    _legal("LEGAL_QUALITY_CLASS", 158, 24, 70, 12, size=10, prefix="Jakost: "),
    _legal("LEGAL_VARIETY", 232, 24, 56, 12, size=10, alignment="right"),
]
_EAN_ROW = [
    _el("TEXT", 8, 114, 28, 12, size=10, static_text="EAN", visibility="ean.exists"),
    _el("EAN", 38, 114, 104, 12, size=10, binding="EAN", visibility="ean.exists"),
]
COMPLIANCE_BASIC_TEMPLATE_ELEMENTS = [
    _el("PRODUCT_NAME", 8, 4, 280, 20, size=16, binding="PRODUCT_NAME"),
    *_PRODUCE_ROW,
    _cs(_el("PRICE", 8, 40, 280, 52, size=42, binding="PRICE", alignment="right")),
    _legal("LEGAL_UNIT_PRICE", 8, 96, 280, 14, size=11, alignment="right"),
    *_EAN_ROW,
]
COMPLIANCE_PROMO_TEMPLATE_ELEMENTS = [
    _el("PRODUCT_NAME", 8, 3, 280, 20, size=16, binding="PRODUCT_NAME"),
    *_PRODUCE_ROW,
    _el("TEXT", 8, 38, 96, 26, size=22, static_text="AKCE", visibility="promotion.exists"),
    _cs(_el("DISCOUNT_PERCENT", 8, 66, 96, 22, size=20, binding="DISCOUNT_PERCENT", visibility="discount.exists")),
    _cs(_el("PRICE", 108, 38, 180, 42, size=34, binding="PRICE", alignment="right")),
    _legal("LEGAL_UNIT_PRICE", 108, 82, 180, 13, size=10, alignment="right"),
    # Kratší znění (prefix_short) se použije, když ho tenant zvolí (reference_wording = SHORT); právní schválení: Demo Retail.
    {**_legal("LEGAL_REFERENCE_PRICE_30D", 8, 98, 280, 13, size=10, prefix="Nejnižší cena za 30 dní před slevou: "),
     "prefix_short": "Nejnižší cena 30 dní: "},
    _legal("LEGAL_PRIOR_PRICE", 8, 98, 280, 13, size=10, prefix="Původní cena: "),
    *_EAN_ROW,
    _el("TEXT", 150, 114, 60, 12, size=10, static_text="Akce do", alignment="right", visibility="promotion.exists"),
    _el("PROMOTION_DATE", 214, 114, 74, 12, size=10, binding="PROMOTION_DATE", alignment="right",
        visibility="promotion.exists"),
]


def publish_compliance_templates(db, tenant) -> list[str]:
    """Publikuje varianty se zákonnými náležitostmi jako novou verzi kanonické BASIC a PROMO šablony tenantu
    (výběr podle role, stejně jako update pipeline). Idempotentní: už publikovaná varianta se znovu nevydává.
    Commituje (po verzích). Vrací log provedených kroků."""
    log: list[str] = []
    for role, elements in ((TemplateRole.BASIC.value, COMPLIANCE_BASIC_TEMPLATE_ELEMENTS),
                           (TemplateRole.PROMO.value, COMPLIANCE_PROMO_TEMPLATE_ELEMENTS)):
        template = (
            db.query(ESLTemplate)
            .filter(ESLTemplate.tenant_id == tenant.id, ESLTemplate.is_active.is_(True), ESLTemplate.role == role)
            .order_by(ESLTemplate.created_at.asc(), ESLTemplate.id.asc()).first()
        )
        if template is None:
            log.append(f"Tenant nemá aktivní šablonu role {role} — nic nepublikováno")
            continue
        published = (
            db.query(ESLTemplateVersion)
            .filter(ESLTemplateVersion.template_id == template.id, ESLTemplateVersion.is_published == True)  # noqa: E712
            .order_by(ESLTemplateVersion.version.desc()).first()
        )
        if published is not None and published.elements == [dict(e) for e in elements]:
            log.append(f"Šablona '{template.name}' ({role}) už variantu s náležitostmi má (verze {published.version})")
            continue
        number = _publish_new_version(db, template, elements)
        log.append(f"Šablona '{template.name}' ({role}): publikována verze {number} se zákonnými náležitostmi")
    return log


def _ensure_template(db, tenant, name, elements, *, role: str) -> list[str]:
    """
    Get-or-create šablony (tenant_id, name) + publikovaná verze, jen pokud žádná
    publikovaná není. PROMO-3A1: canonická `role` (BASIC/PROMO) se nastaví i na
    JIŽ EXISTUJÍCÍ šablonu, pokud ji ještě nemá (např. řádek založený před touto
    fází, nebo legacy test fixture) — idempotentní, druhé volání už žádnou změnu
    neprovede/nezaloguje.
    """
    log = []
    template = _get_template(db, tenant, name)
    if not template:
        template = ESLTemplate(tenant_id=tenant.id, name=name, display_width=296, display_height=128, is_active=True, role=role)
        db.add(template)
        db.commit()  # commit hned: created_at určuje pořadí výchozí šablony
        db.refresh(template)
        log.append(f"Vytvořena šablona: {name}")
    elif template.role != role:
        template.role = role
        db.commit()
        log.append(f"Šabloně '{name}' nastavena role {role}")
    has_published = (
        db.query(ESLTemplateVersion)
        .filter(ESLTemplateVersion.template_id == template.id, ESLTemplateVersion.is_published == True)  # noqa: E712
        .first()
    )
    if not has_published:
        number = _publish_new_version(db, template, elements)
        log.append(f"Publikována verze {number} šablony '{name}'")
    return log


def ensure_default_templates(db, tenant) -> list[str]:
    """
    Idempotentní výchozí šablony tenantu: "Základní šablona" (vznikne první → je
    výchozí pro ESL bez vlastní šablony) a "Akční šablona". Existující šablony
    a jejich verze nemění.
    """
    return _ensure_template(db, tenant, BASIC_TEMPLATE_NAME, BASIC_TEMPLATE_ELEMENTS, role=TemplateRole.BASIC.value) + \
        _ensure_template(db, tenant, PROMO_TEMPLATE_NAME, PROMO_TEMPLATE_ELEMENTS, role=TemplateRole.PROMO.value)


def upgrade_default_templates(db, tenant) -> list[str]:
    """
    Opt-in (`python -m app.seed --upgrade-templates`): dostane nový layout do
    EXISTUJÍCÍHO tenantu. Přidá chybějící "Akční šablonu" a publikuje novou verzi
    "Základní šablony" — ale JEN pokud je aktuálně publikovaná verze přesně původní
    seed (LEGACY_BASIC_ELEMENTS). Ručně upravená šablona se nepřepíše. Stará verze
    zůstává v DB (append-only), takže je možný návrat.
    """
    log = []
    basic = _get_template(db, tenant, BASIC_TEMPLATE_NAME)
    if basic is not None:
        published = (
            db.query(ESLTemplateVersion)
            .filter(ESLTemplateVersion.template_id == basic.id, ESLTemplateVersion.is_published == True)  # noqa: E712
            .order_by(ESLTemplateVersion.version.desc()).first()
        )
        if published is not None and published.elements == LEGACY_BASIC_ELEMENTS:
            number = _publish_new_version(db, basic, BASIC_TEMPLATE_ELEMENTS)
            log.append(f"'{BASIC_TEMPLATE_NAME}': publikována verze {number} (nový layout); předchozí verze zůstává v historii")
        elif published is not None and published.elements == BASIC_TEMPLATE_ELEMENTS:
            log.append(f"'{BASIC_TEMPLATE_NAME}': už má nový layout, beze změny")
        elif published is not None:
            log.append(f"'{BASIC_TEMPLATE_NAME}': publikovaná verze je ručně upravená — NEPŘEPISUJI")
    return log + ensure_default_templates(db, tenant)


DEV_ADMIN_PASSWORD = "ChangeMe123!"
PRODUCTION_ADMIN_PASSWORD_MIN_LENGTH = 12


class ProductionSeedRefused(SystemExit):
    pass


def _production_seed_admin_password() -> str:
    """Opt-in + admin heslo z prostředí. Hodnotu hesla nikdy nevypisuje."""
    if os.environ.get("ESL_SEED_ALLOW_PRODUCTION", "").strip().lower() != "true":
        raise ProductionSeedRefused(
            "[seed] ENVIRONMENT=production: seed je zakázaný bez explicitního ESL_SEED_ALLOW_PRODUCTION=true"
        )
    password = os.environ.get("ESL_SEED_ADMIN_PASSWORD", "")
    lowered = password.lower()
    # SEC-PROD-3: stejná password policy jako create/change/reset (min. 12 znaků, max. 72 bajtů UTF-8).
    from app.core.password_policy import PasswordPolicyError, validate_password
    try:
        validate_password(password)
        policy_ok = True
    except PasswordPolicyError:
        policy_ok = False
    if (
        not policy_ok
        or password == DEV_ADMIN_PASSWORD
        or any(m in lowered for m in ("changeme", "change_me", "change-me", "placeholder", "example"))
    ):
        raise ProductionSeedRefused(
            f"[seed] ENVIRONMENT=production: ESL_SEED_ADMIN_PASSWORD chybí, je výchozí/placeholder nebo "
            f"nesplňuje password policy ({PRODUCTION_ADMIN_PASSWORD_MIN_LENGTH}–72 bajtů)"
        )
    return password


def seed(upgrade_templates: bool = False):
    production = settings.is_production
    if production:
        admin_password = _production_seed_admin_password()
        # Schéma VÝHRADNĚ z migrací — žádný create_all; DB musí být na Alembic head.
        from app.core.production_guard import enforce_production_guard
        enforce_production_guard(check_schema=True)
    else:
        Base.metadata.create_all(bind=engine)
        admin_password = DEV_ADMIN_PASSWORD
    db = SessionLocal()
    try:
        # --- Tenant ---
        tenant = db.query(Tenant).filter(Tenant.slug == settings.DEFAULT_TENANT_SLUG).first()
        if not tenant:
            tenant = Tenant(name="Demo Retail", slug=settings.DEFAULT_TENANT_SLUG, is_active=True)
            db.add(tenant)
            db.commit()
            db.refresh(tenant)
            print(f"[seed] Vytvořen tenant: {tenant.name} ({tenant.slug})")

        # --- Permissions (globální, sdílené napříč tenanty) ---
        code_to_permission: dict[str, Permission] = {}
        for code in ALL_PERMISSIONS:
            perm = db.query(Permission).filter(Permission.code == code).first()
            if not perm:
                perm = Permission(code=code)
                db.add(perm)
                db.commit()
                db.refresh(perm)
            code_to_permission[code] = perm

        # --- Roles (per tenant) ---
        role_by_name: dict[str, Role] = {}
        for role_name, perm_codes in ROLE_PERMISSION_MAP.items():
            role = db.query(Role).filter(Role.tenant_id == tenant.id, Role.name == role_name.value).first()
            if not role:
                role = Role(tenant_id=tenant.id, name=role_name.value)
                db.add(role)
                db.commit()
                db.refresh(role)
            role.permissions = [code_to_permission[c] for c in perm_codes]
            db.commit()
            role_by_name[role_name.value] = role
        print("[seed] RBAC role a oprávnění vytvořeny/aktualizovány")

        # --- Admin user ---
        admin_email = (
            os.environ.get("ESL_SEED_ADMIN_EMAIL", "").strip() or "admin@demo.example"
        ) if production else "admin@demo.example"
        admin = db.query(User).filter(User.tenant_id == tenant.id, User.email == admin_email).first()
        if not admin:
            admin = User(
                tenant_id=tenant.id, email=admin_email, hashed_password=hash_password(admin_password),
                full_name="Administrátor", role_id=role_by_name[RoleName.TENANT_ADMIN.value].id, is_active=True,
            )
            db.add(admin)
            db.commit()
            if production:
                print(f"[seed] Vytvořen admin uživatel: {admin_email} (heslo z ESL_SEED_ADMIN_PASSWORD, nevypisuje se)")
            else:
                print(f"[seed] Vytvořen admin uživatel: {admin_email} / heslo: {DEV_ADMIN_PASSWORD}  (ZMĚŇTE po prvním přihlášení)")

        if production:
            # Bootstrap only — výchozí šablony (nutné pro rendering), žádná demo data.
            for line in ensure_default_templates(db, tenant):
                print(f"[seed] {line}")
            print("[seed] HOTOVO (production bootstrap: tenant, role, admin, výchozí šablony).")
            return

        # --- Demo stores ---
        provider = MockProductProvider()
        stores_by_ext: dict[str, Store] = {}
        for ps in provider.get_stores():
            store = db.query(Store).filter(Store.tenant_id == tenant.id, Store.external_id == ps.external_id).first()
            if not store:
                store = Store(
                    tenant_id=tenant.id, external_id=ps.external_id, name=ps.name,
                    address=ps.address, city=ps.city, postal_code=ps.postal_code, is_active=True,
                )
                db.add(store)
                db.commit()
                db.refresh(store)
            stores_by_ext[ps.external_id] = store
        print(f"[seed] Prodejny: {[s.name for s in stores_by_ext.values()]}")

        # Admin má přístup ke všem demo prodejnám
        admin.stores = list(stores_by_ext.values())
        db.commit()

        # --- Demo lokační hierarchie: Store -> Department -> Aisle -> Shelf -> ShelfPosition ---
        # Nutné pro funkční ESL assignment flow (Store→Oddělení→Ulička→Regál→Pozice→ESL→Produkt,
        # spec bod 10). Vytváří se stejná základní 1-větevní struktura pro každou demo prodejnu
        # (tedy minimálně pro Demo Retail Kladno, ale bez extra námahy i pro Praha/Brno). Get-or-create
        # na každé úrovni podle (tenant_id, parent_id, name/label) — idempotentní, stejně jako
        # zbytek tohoto souboru; opakované spuštění nic neduplikuje ani nemaže.
        created_departments = 0
        for store in stores_by_ext.values():
            department = (
                db.query(Department)
                .filter(Department.tenant_id == tenant.id, Department.store_id == store.id, Department.name == "Potraviny")
                .first()
            )
            if not department:
                department = Department(tenant_id=tenant.id, store_id=store.id, name="Potraviny")
                db.add(department)
                db.flush()
                created_departments += 1

            aisle = (
                db.query(Aisle)
                .filter(Aisle.tenant_id == tenant.id, Aisle.department_id == department.id, Aisle.name == "Pečivo")
                .first()
            )
            if not aisle:
                aisle = Aisle(tenant_id=tenant.id, department_id=department.id, name="Pečivo")
                db.add(aisle)
                db.flush()

            shelf = (
                db.query(Shelf)
                .filter(Shelf.tenant_id == tenant.id, Shelf.aisle_id == aisle.id, Shelf.name == "Regál 01")
                .first()
            )
            if not shelf:
                shelf = Shelf(tenant_id=tenant.id, aisle_id=aisle.id, name="Regál 01")
                db.add(shelf)
                db.flush()

            position = (
                db.query(ShelfPosition)
                .filter(ShelfPosition.tenant_id == tenant.id, ShelfPosition.shelf_id == shelf.id, ShelfPosition.label == "Pozice 01")
                .first()
            )
            if not position:
                position = ShelfPosition(tenant_id=tenant.id, shelf_id=shelf.id, label="Pozice 01")
                db.add(position)
                db.flush()
        db.commit()
        print(f"[seed] Lokační hierarchie Oddělení→Ulička→Regál→Pozice: {created_departments} nových větví "
              f"(Potraviny→Pečivo→Regál 01→Pozice 01, po jedné na prodejnu)")

        # --- Demo products (min. 30, spec bod 41) ---
        created_products = 0
        products = []
        for pp in provider.get_products():
            product = db.query(Product).filter(Product.tenant_id == tenant.id, Product.external_erp_id == pp.external_id).first()
            if not product:
                product = Product(
                    tenant_id=tenant.id, external_erp_id=pp.external_id, ean=pp.ean, sku=pp.sku,
                    name=pp.name, base_price=pp.price, currency=pp.currency,
                    unit_price=pp.unit_price, unit_price_unit=pp.unit_price_unit,
                )
                db.add(product)
                created_products += 1
            products.append(product)
        db.commit()
        for p in products:
            db.refresh(p)
        print(f"[seed] Produkty: {len(products)} celkem ({created_products} nově vytvořeno)")

        # --- Demo šablona s publikovanou verzí ---
        # Nutné, aby ESL update job měl co renderovat (ESLRender.template_version_id
        # je vždy povinné — žádný neperzistovaný fallback render bez šablony).
        # Slouží zároveň jako tenantova výchozí šablona pro zařízení bez vlastní
        # `assigned_template_id` (viz esl_update_service.py::_get_default_template_version).
        # Get-or-create podle (tenant_id, name) / (template_id, is_published) — idempotentní.
        # POŘADÍ JE DŮLEŽITÉ: "Základní šablona" musí vzniknout (a být commitnutá)
        # PŘED "Akční šablonou" — výchozí šablona tenantu je nejstarší aktivní
        # publikovaná, viz _get_default_template_version.
        for line in (upgrade_default_templates if upgrade_templates else ensure_default_templates)(db, tenant):
            print(f"[seed] {line}")

        # --- Demo ESL simulator devices (min. 20, spec bod 41; min. 10 dle bodu 4 zprávy) ---
        # Několik zařízení je záměrně nastaveno do neideálního stavu (offline, nízká
        # baterie), aby dashboard i seznam ESL hned po seedu ukazoval reálnou variabilitu
        # stavů, ne jen samé "všechno je perfektní" (spec bod 4, 34, 37).
        first_store = list(stores_by_ext.values())[0]
        created_devices = 0
        simulator = get_registered_adapter(SIMULATOR_ADAPTER_KEY)
        for i in range(20):
            hw_id = f"SIM-DEV-{i+1:04d}"
            device = db.query(ESLDevice).filter(ESLDevice.tenant_id == tenant.id, ESLDevice.hardware_id == hw_id).first()
            if not device:
                # Vzorová distribuce stavů: index 3 (SIM-DEV-0004) offline,
                # index 8 (SIM-DEV-0009) nízká baterie, zbytek zdravý.
                if i == 3:
                    battery, status_value = 42, "OFFLINE"
                elif i == 8:
                    battery, status_value = 9, "LOW_BATTERY"
                else:
                    battery, status_value = 95 - (i % 5) * 3, "ONLINE"

                device = ESLDevice(
                    tenant_id=tenant.id, hardware_id=hw_id, manufacturer="simulator", model="SIM-1",
                    adapter_type="simulator", display_width=296, display_height=128,
                    display_colors=["black", "white"],
                    capabilities={
                        "display": True, "colors": ["black", "white"], "qr": True, "barcode": True,
                        "nfc": False, "led": True, "temperature_sensor": False, "battery": True, "ota": False,
                    },
                    store_id=first_store.id, battery_percentage=battery, status=status_value,
                )
                # 8A-2B-3: stejná pravidla jako registrace — connection tenantu + výchozí gateway prodejny,
                # stav simulátoru pod klíčem té connection.
                attach_device(db, device)
                # 8A-2B-6: stejná trvalá cesta jako registrace přes API — zařízení + PROVISION operace
                # se commitnou a teprve potom executor osloví simulátor (zařízení skončí ACTIVE).
                provision_now(db, device)
                simulator.set_battery(hw_id, battery, connection_id=device.provider_connection_id)
                if status_value == "OFFLINE":
                    simulator.set_online(hw_id, False, connection_id=device.provider_connection_id)

                created_devices += 1
        db.commit()
        print(f"[seed] ESL simulator zařízení: 20 celkem ({created_devices} nově vytvořeno, vč. 1 offline a 1 low-battery pro demonstraci)")

        # --- Demo MOCK integration ---
        integration = db.query(Integration).filter(Integration.tenant_id == tenant.id, Integration.type == IntegrationType.MOCK).first()
        if not integration:
            integration = Integration(
                tenant_id=tenant.id, name="Demo ERP (Mock)", type=IntegrationType.MOCK,
                config={}, is_active=True, max_auto_price_change_percent=settings.MAX_AUTO_PRICE_CHANGE_PERCENT,
            )
            db.add(integration)
            db.commit()
            print("[seed] Vytvořena MOCK integrace")

        print("\n[seed] HOTOVO.")
        print(f"[seed] Přihlášení: tenant_slug='{settings.DEFAULT_TENANT_SLUG}', email='{admin_email}', heslo='{DEV_ADMIN_PASSWORD}'")
    finally:
        db.close()


if __name__ == "__main__":
    import sys

    seed(upgrade_templates="--upgrade-templates" in sys.argv[1:])
