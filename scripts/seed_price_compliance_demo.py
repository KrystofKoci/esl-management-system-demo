"""8A-2B-11B: demo data pro zákonné náležitosti cenovky — JEN tenant demo-retail-* (nikdy demo, nikdy produkce).

    docker compose exec -T backend python - < scripts/seed_price_compliance_demo.py              # dry-run (výchozí)
    docker compose exec -T -e APPLY=1 backend python - < scripts/seed_price_compliance_demo.py   # zápis

Deterministické a idempotentní (druhý běh nic nepřidá). Co udělá v tenantu DEMO_TENANT (výchozí demo-retail-42):
  1. doplní produktům katalogu kategorii a balení (podle prvního slova názvu); ZÁMĚRNĚ nechá několik produktů bez
     údajů o balení (výjimka „chybí údaj pro jednotkovou cenu“),
  2. založí demo produkty: ovoce a zelenina (část s původem / jakostí / odrůdou, část záměrně bez) a zboží pro ukázku
     slev, a přiřadí je několika cenovkám ve dvou posledních prodejnách (podle názvu),
  3. vytvoří jim HISTORII CENY ZPĚTNÝM DATEM (selling_price_history, origin = DEMO) — jen pro demo, v produkci
     historie vzniká výhradně průběžným záznamem a zpětně se nedoplňuje,
  4. založí akce (kampaně) v těchto dvou prodejnách: kontrolní příklad 1590 / 1470 / 1190 / 1990 -> 990 (referenční
     1190, −16 %), postupné zvyšování slevy, zboží v prodeji kratší než 30 dní, nedoložitelnou slevu a rychle se
     kazící zboží,
  5. publikuje varianty šablon se zákonnými náležitostmi a zapíše konfiguraci kategorií (náležitosti NEZAPÍNÁ a
     cenovky NEMĚNÍ — zapnutí a řízené dorovnání dělá `python -m app.ops_cli price-compliance`).
Pojistky (fail closed): ENVIRONMENT=development, slug tenantu začíná demo-retail-.
"""
import json
import os
import uuid
from datetime import datetime, time, timedelta, timezone
from decimal import Decimal

from sqlalchemy import func, select

from app.core.config import settings
from app.db.session import SessionLocal
from app.models.audit import AuditAction
from app.models.campaign import PromotionCampaign, PromotionCampaignItem, PromotionCampaignStore
from app.models.esl import ESLAssignment, ESLDevice
from app.models.price_compliance import SellingPriceHistory
from app.models.product import Product
from app.models.shelf_price import ShelfPriceHistory
from app.models.store import Store
from app.models.store_summary import StoreOperationalSummary
from app.seed import publish_compliance_templates
from app.services import price_compliance_service
from app.services.audit_service import write_audit_log

APPLY = os.environ.get("APPLY") == "1"
SLUG = os.environ.get("DEMO_TENANT", "demo-retail-42")
NAMESPACE = uuid.UUID("8a2b11b0-0000-4000-8000-00000000d3e0")
assert settings.ENVIRONMENT == "development", "jen DEV"
assert SLUG.startswith("demo-retail-"), "jen demo tenant (demo-retail-*)"

CONFIG = {
    # 8A-2B-11BP: kratší znění věty o nejnižší ceně — plné se na cenovku 296×128 v minimálním písmu (2,2 mm) nevejde.
    "reference_wording": "SHORT",
    "perishable_categories": ["pečivo"],
    "unit_price": {"per_100_categories": ["čaj a káva"]},
    "produce": {"origin_categories": ["ovoce", "zelenina"], "quality_class_categories": ["ovoce"],
                "variety_categories": ["ovoce"]},
}
# první slovo názvu -> (kategorie, čisté množství, jednotka)
CATALOG = {
    "Mléko": ("mléčné", "1", "l"), "Jogurt": ("mléčné", "150", "g"), "Máslo": ("mléčné", "250", "g"),
    "Sýr": ("mléčné", "100", "g"), "Tvaroh": ("mléčné", "250", "g"), "Chléb": ("pečivo", "500", "g"),
    "Rohlík": ("pečivo", "43", "g"), "Káva": ("čaj a káva", "250", "g"), "Čaj": ("čaj a káva", "40", "g"),
    "Čokoláda": ("cukrovinky", "100", "g"), "Sušenky": ("cukrovinky", "200", "g"), "Limonáda": ("nápoje", "1.5", "l"),
    "Voda": ("nápoje", "1.5", "l"), "Mouka": ("trvanlivé", "1", "kg"), "Cukr": ("trvanlivé", "1", "kg"),
    "Rýže": ("trvanlivé", "500", "g"), "Těstoviny": ("trvanlivé", "500", "g"), "Olej": ("trvanlivé", "1", "l"),
    "Kečup": ("trvanlivé", "450", "g"), "Müsli": ("trvanlivé", "375", "g"),
}
MISSING_NOUN, MISSING_EVERY = "Kečup", 5           # každý 5. kečup zůstane záměrně bez balení
# Demo produkty: klíč -> (název, cena, pole produktu). Ovoce / zelenina: část záměrně bez povinných údajů.
PRODUCE = {
    "jablka": ("Jablka Jonagold demo", "39.90", dict(category="ovoce", package_unit="kg", price_per_unit=True,
                                                    country_of_origin="Česká republika", quality_class="I.", variety="Jonagold")),
    "banany": ("Banány demo", "34.90", dict(category="ovoce", package_unit="kg", price_per_unit=True,
                                           country_of_origin="Ekvádor", quality_class="I.", variety="Cavendish")),
    "hrusky": ("Hrušky demo", "49.90", dict(category="ovoce", package_unit="kg", price_per_unit=True, quality_class="II.")),
    "mrkev": ("Mrkev demo", "19.90", dict(category="zelenina", package_unit="kg", price_per_unit=True,
                                         country_of_origin="Česká republika")),
    "rajcata": ("Rajčata cherry demo", "44.90", dict(category="zelenina", package_quantity=Decimal("250"), package_unit="g",
                                                    country_of_origin="Španělsko")),
    "brambory": ("Brambory demo", "24.90", dict(category="zelenina", package_quantity=Decimal("2"), package_unit="kg")),
}
# Ukázky slev: klíč -> (název, základní cena, akční cena, pole produktu, historie [(dní zpět, cena, akce?)], zařazeno před N dny)
SALES = {
    "golden": ("Kávovar pákový demo", "1990.00", "990.00", dict(category="elektro", package_quantity=Decimal("1"), package_unit="ks"),
               [(45, "1590.00", False), (28, "1470.00", False), (20, "1190.00", False), (5, "1990.00", False)], None),
    "progressive": ("Čokoláda hořká 70 % demo", "49.90", "29.90", dict(category="cukrovinky", package_quantity=Decimal("100"), package_unit="g"),
                    [(60, "49.90", False), (10, "39.90", True), (4, "34.90", True)], None),
    "new": ("Limonáda bezová demo", "31.90", "24.90", dict(category="nápoje", package_quantity=Decimal("0.5"), package_unit="l"),
            [(12, "34.90", False), (7, "31.90", False)], 12),
    "unprovable": ("Prací gel demo", "199.90", "149.90", dict(category="drogerie", package_quantity=Decimal("2"), package_unit="l"),
                   [(6, "199.90", False)], None),
    "perishable": ("Chléb kváskový demo", "59.90", "44.90", dict(category="pečivo", package_quantity=Decimal("500"), package_unit="g"),
                   [], None),
}

db = SessionLocal()
now = datetime.now(timezone.utc)
tenant = price_compliance_service.tenant_by_slug(db, SLUG)
assert tenant is not None and tenant.slug.startswith("demo-retail-"), f"tenant {SLUG} neexistuje"
report: dict = {"tenant": tenant.slug, "apply": APPLY}


# Konec akcí ve 23:30 UTC = po půlnoci pražského času (letního i zimního): na cenovce musí být pražské datum
# (o den vyšší než datum v UTC) — viditelná kontrola časového pásma.
CAMPAIGN_END = datetime.combine((now + timedelta(days=21)).date(), time(23, 30), tzinfo=timezone.utc)


def demo_id(kind: str, key: str) -> uuid.UUID:
    return uuid.uuid5(NAMESPACE, f"{tenant.slug}:{kind}:{key}")


# --- 1) katalog: kategorie a balení ---------------------------------------------------------------------
updated = missing = 0
for product in db.query(Product).filter(Product.tenant_id == tenant.id).order_by(Product.name, Product.id):
    noun = product.name.split(" ", 1)[0]
    if noun not in CATALOG or " demo " not in f" {product.name} " or product.id in {demo_id("product", k) for k in (*PRODUCE, *SALES)}:
        continue
    category, quantity, unit = CATALOG[noun]
    index = int(product.name.rsplit(" ", 1)[-1]) if product.name.rsplit(" ", 1)[-1].isdigit() else 0
    wanted = dict(category=category, package_quantity=Decimal(quantity), package_unit=unit)
    if noun == MISSING_NOUN and (index // 20) % MISSING_EVERY == 0:
        wanted.update(package_quantity=None, package_unit=None)
        missing += 1
    if any(getattr(product, field) != value for field, value in wanted.items()):
        updated += 1
        for field, value in wanted.items():
            setattr(product, field, value)
report["catalog"] = {"products_updated": updated, "deliberately_without_package": missing}

# --- 2) demo produkty + přiřazení cenovkám ve dvou posledních prodejnách -----------------------------------
# Prodejny: ty, kde demo produkty už jsou (druhý běh); jinak dvě poslední ZDRAVÉ prodejny v ostrém provozu.
special_ids = [demo_id("product", key) for key in (*PRODUCE, *SALES)]
used = select(ESLDevice.store_id).where(ESLDevice.tenant_id == tenant.id, ESLDevice.assigned_product_id.in_(special_ids))
stores = db.execute(select(Store).where(Store.tenant_id == tenant.id, Store.id.in_(used)).order_by(Store.name.desc())).scalars().all()
if not stores:
    healthy = select(StoreOperationalSummary.store_id).where(
        StoreOperationalSummary.tenant_id == tenant.id, StoreOperationalSummary.store_health == "ONLINE",
        StoreOperationalSummary.dispatch_mode == "LIVE", StoreOperationalSummary.open_incidents == 0,
        StoreOperationalSummary.device_failed == 0)
    stores = db.execute(select(Store).where(Store.tenant_id == tenant.id, Store.id.in_(healthy))
                        .order_by(Store.name.desc(), Store.id).limit(2)).scalars().all()
assert len(stores) == 2, "demo tenant nemá dvě zdravé prodejny v ostrém provozu"
specials = {key: (name, price, fields, None, [], None) for key, (name, price, fields) in PRODUCE.items()}
specials.update({key: (name, base, fields, promo, history, listed) for key, (name, base, promo, fields, history, listed) in SALES.items()})
def free_device(store):
    """Potvrzená cenovka prodejny, jejíž dosavadní produkt má v prodejně ještě jinou cenovku — žádný produkt tak
    o svou poslední cenovku nepřijde (jinak by ho porovnání s pokladnou hlásilo jako „v pokladně bez cenovky“)."""
    other = ESLDevice.__table__.alias("other")
    labels = select(func.count()).select_from(other).where(
        other.c.store_id == ESLDevice.store_id, other.c.assigned_product_id == ESLDevice.assigned_product_id).scalar_subquery()
    return select(ESLDevice).where(
        ESLDevice.tenant_id == tenant.id, ESLDevice.store_id == store.id, ESLDevice.lifecycle_status == "ACTIVE",
        ESLDevice.display_sync_state == "IN_SYNC", ESLDevice.assigned_product_id.notin_(special_ids), labels >= 2,
    ).order_by(ESLDevice.hardware_id).limit(1)


def assign(device, product, store) -> None:
    device.assigned_product_id, device.desired_price = product.id, float(product.base_price)
    db.add(ESLAssignment(tenant_id=tenant.id, esl_device_id=device.id, product_id=product.id,
                         template_id=device.assigned_template_id))
    write_audit_log(db, tenant_id=tenant.id, action=AuditAction.ESL_ASSIGNED, entity_type="ESLDevice",
                    entity_id=str(device.id), store_id=store.id, source="DEMO_SEED", system_actor=True,
                    new_value={"product_id": str(product.id)}, commit=False)
    db.flush()


# Oprava dřívějšího běhu: demo produkt nesmí sedět na cenovce, jejíž původní produkt tím v prodejně přišel o poslední
# cenovku. Taková cenovka dostane původní produkt zpět a demo produkt se přesune na cenovku, kde to nevadí.
repaired = 0
for device in db.execute(select(ESLDevice).where(ESLDevice.tenant_id == tenant.id, ESLDevice.assigned_product_id.in_(special_ids))
                         .order_by(ESLDevice.hardware_id)).scalars().all():
    # Původní produkt cenovky: poslední potvrzený obsah před demo produktem (důkaz ceny na regálu).
    previous = db.execute(select(ShelfPriceHistory.product_id).where(
        ShelfPriceHistory.device_id == device.id, ShelfPriceHistory.product_id.isnot(None),
        ShelfPriceHistory.product_id.notin_(special_ids))
        .order_by(ShelfPriceHistory.confirmed_at.desc()).limit(1)).scalar_one_or_none()
    if previous is None or db.execute(select(func.count()).select_from(ESLDevice).where(
            ESLDevice.store_id == device.store_id, ESLDevice.assigned_product_id == previous)).scalar():
        continue
    store = next(s for s in stores if s.id == device.store_id)
    special = db.get(Product, device.assigned_product_id)
    replacement = db.execute(free_device(store)).scalar_one_or_none()
    assert replacement is not None, f"prodejna {store.name} nemá cenovku s produktem na více cenovkách"
    assign(replacement, special, store)
    assign(device, db.get(Product, previous), store)
    repaired += 1

created_products = assigned = history_rows = campaigns = 0
for position, (key, (name, base, fields, promo, history, listed)) in enumerate(specials.items()):
    product = db.get(Product, demo_id("product", key))
    if product is None:
        product = Product(id=demo_id("product", key), tenant_id=tenant.id, name=name, base_price=Decimal(base), currency="CZK",
                          ean=f"85904299{position:05d}", sku=f"DEMO-11B-{key}", **fields)
        if listed is not None:
            product.listed_at = now - timedelta(days=listed)
        db.add(product)
        db.flush()
        created_products += 1
    for store in stores:
        # Historie zpětným datem (jen demo): vloží se jednou, dokud dvojice žádnou historii nemá.
        has_history = db.execute(select(func.count()).select_from(SellingPriceHistory).where(
            SellingPriceHistory.tenant_id == tenant.id, SellingPriceHistory.store_id == store.id,
            SellingPriceHistory.product_id == product.id)).scalar()
        if not has_history:
            for days, price, is_promo in history:
                db.add(SellingPriceHistory(
                    tenant_id=tenant.id, store_id=store.id, product_id=product.id, price=Decimal(price), currency="CZK",
                    valid_from=now - timedelta(days=days), source="MANUAL", is_promo=is_promo, origin="DEMO"))
                history_rows += 1
        # Cenovka: (position + 1). ACTIVE zařízení prodejny podle hardware_id; přiřazení standardní evidencí.
        already = db.execute(select(func.count()).select_from(ESLDevice).where(
            ESLDevice.store_id == store.id, ESLDevice.assigned_product_id == product.id)).scalar()
        if not already:
            device = db.execute(free_device(store)).scalar_one_or_none()
            assert device is not None, f"prodejna {store.name} nemá volnou potvrzenou cenovku"
            assign(device, product, store)
            assigned += 1
    # --- 4) akce v obou prodejnách ---------------------------------------------------------------------
    if promo is not None and db.get(PromotionCampaign, demo_id("campaign", key)) is None:
        campaign = PromotionCampaign(
            id=demo_id("campaign", key), tenant_id=tenant.id, name=f"Demo 11B: {name}", status="SCHEDULED",
            starts_at=now - timedelta(minutes=1), ends_at=CAMPAIGN_END, background="RED", scheduled_at=now)
        db.add(campaign)
        db.flush()
        for store in stores:
            db.add(PromotionCampaignStore(campaign_id=campaign.id, tenant_id=tenant.id, store_id=store.id))
        db.add(PromotionCampaignItem(campaign_id=campaign.id, tenant_id=tenant.id, product_id=product.id, promo_price=Decimal(promo)))
        campaigns += 1
report["demo"] = {"stores": [store.name for store in stores], "products_created": created_products,
                  "devices_assigned": assigned, "devices_repaired": repaired, "history_rows_backdated": history_rows, "campaigns_created": campaigns}

if APPLY:
    db.commit()                                     # produkty, historie, akce a přiřazení JEDNOU transakcí
    report["templates"] = publish_compliance_templates(db, tenant)
    report["config"] = price_compliance_service.configure(db, tenant.id, config=CONFIG, source="DEMO_SEED")["changed"]
else:
    db.rollback()
report["status"] = price_compliance_service.status(db, tenant.id)
db.close()
print("[seed-11b] " + json.dumps(report, ensure_ascii=False, indent=1, default=str))
