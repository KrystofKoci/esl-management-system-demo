"""
8A-2B-11B — zákonné náležitosti cenovky nad databází.
HISTORIE CENY (append-only, jen změny, množinový zápis i čtení, retence) · PŘÍPRAVA OBSAHU (vypnuto = beze změny a bez
dotazu, zapnuto = nejvýš +1 dotaz; jednotková cena, sleva s referencí, nedoložitelná sleva, výjimky = seznamy) · RENDER
(časové pásmo, přetékání) · SPRÁVA (zapnutí na tenant, dorovnání) · API, ERP, POKLADNA
Spouštění: `docker compose exec backend python -m pytest tests/test_8a2b11b_price_compliance.py -v`
"""
import io
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from PIL import Image
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from app.main import app
from app.models.audit import AuditAction, AuditLog
from app.models.auth import RoleName
from app.models.esl import ESLDevice, ESLUpdateJob, ESLUpdateJobItem, JobStatus
from app.models.pos import PosPrice, PosPriceDifference
from app.models.price_compliance import SellingPriceHistory, TenantPriceCompliance
from app.models.product import Product
from app.models.rendered_artifact import RenderedArtifact
from app.models.store import Store
from app.models.store_summary import StoreOperationalSummary
from app.models.tenant import Tenant
from app.render.canonical import render_canonical
from app.render.formatting import NBSP
from app.render.model import RenderElement, RenderInput, RenderProfile
from app.seed import ensure_default_templates, publish_compliance_templates
from app.services import pos_comparison_service, pos_price_source, price_compliance as pc
from app.services import price_compliance_service, pricing_service, store_mode_lookup, store_summary_service
from app.services import render_service
from app.services.esl_update_service import create_update_job, process_job_item
from app.services.promotion_service import get_active_promotion
from test_8a2b10_render_pipeline import SqlLog, _fresh_render_state  # noqa: F401 — sdílená fixtura (čistá cache artefaktů)
from test_process_job_item_effective_pricing import _device as _business_device
from test_process_job_item_effective_pricing import _full_campaign, _product, _promotion
from test_recovery_2 import _auth, _user

client = TestClient(app, raise_server_exceptions=False)
MINUS = chr(0x2212)
# 8A-2B-11BP: kratší znění věty o nejnižší ceně — plné se na cenovku 296×128 v minimálním písmu nevejde.
CONFIG = {"reference_wording": "SHORT",
          "perishable_categories": ["pečivo"], "unit_price": {"per_100_categories": ["koření"]},
          "produce": {"origin_categories": ["ovoce"], "quality_class_categories": ["ovoce"], "variety_categories": ["ovoce"]}}


def _now() -> datetime:
    return datetime.now(timezone.utc)


@pytest.fixture(autouse=True)
def _fresh_hints():
    store_mode_lookup.invalidate()
    yield
    store_mode_lookup.invalidate()


@pytest.fixture()
def world(db, tenant, store):
    """Tenant s výchozími šablonami a jejich variantami s náležitostmi, prodejna, produkt 250 g za 59,90 na cenovce.
    Náležitosti jsou VYPNUTÉ (tenant nemá řádek konfigurace) — zapíná je `_enable`."""
    ensure_default_templates(db, tenant)
    publish_compliance_templates(db, tenant)
    product = _product(db, tenant, base_price=Decimal("59.90"), name="Máslo 250 g")
    product.package_quantity, product.package_unit, product.ean = Decimal("250"), "g", "8590000123457"
    device = _business_device(db, tenant, product=product, store=store)
    db.commit()
    return SimpleNamespace(tenant=tenant, store=store, product=product, device=device)


def _enable(db, world, **kwargs) -> None:
    price_compliance_service.configure(db, world.tenant.id, enabled=True, config=kwargs.pop("config", CONFIG), **kwargs)


def _update(db, world, device=None) -> ESLUpdateJobItem:
    """Jeden pokus o aktualizaci přesně produkční funkcí."""
    device = device or world.device
    job = create_update_job(db, tenant_id=world.tenant.id, device_ids=[device.id], requested_by=None, reason="TEST")
    item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).one()
    process_job_item(db, job, item)
    db.refresh(item)
    db.refresh(device)
    return item


def _shown(db, device) -> dict:
    """RenderInput desired obsahu zařízení (uložený u kanonického artefaktu)."""
    db.rollback()
    row = db.query(RenderedArtifact).filter(
        RenderedArtifact.tenant_id == device.tenant_id, RenderedArtifact.kind == "CANONICAL",
        RenderedArtifact.content_fingerprint == device.desired_fingerprint,
    ).order_by(RenderedArtifact.created_at.desc()).first()
    assert row is not None, "desired obsah nemá kanonický artefakt"
    return row.render_input


def _texts(render_input: dict) -> list[str]:
    return [element["text"] for element in render_input["elements"] if element.get("text")]


def _history(db, world, *points, product=None, origin="DEMO") -> None:
    """[(dní zpět, cena, akce?)] -> řádky historie dvojice (prodejna, produkt)."""
    for days, price, promo in points:
        db.add(SellingPriceHistory(
            tenant_id=world.tenant.id, store_id=world.store.id, product_id=(product or world.product).id,
            price=Decimal(price), currency="CZK", valid_from=_now() - timedelta(days=days),
            source="CAMPAIGN" if promo else "BASE", is_promo=promo, origin=origin))
    db.commit()


def _rows(db, world, product=None) -> list[SellingPriceHistory]:
    db.rollback()
    return db.query(SellingPriceHistory).filter(
        SellingPriceHistory.tenant_id == world.tenant.id, SellingPriceHistory.store_id == world.store.id,
        SellingPriceHistory.product_id == (product or world.product).id,
    ).order_by(SellingPriceHistory.valid_from).populate_existing().all()


# ============================================================================================ HISTORIE CENY

def _observe(db, world, now=None) -> dict:
    db.rollback()
    return pricing_service.observe_selling_prices(db, tenant_id=world.tenant.id, now=now)


def test_history_is_written_only_when_the_resulting_price_changes(db, world):
    t0 = _now() - timedelta(hours=3)
    assert _observe(db, world, t0)["recorded"] == 1
    first = _rows(db, world)
    assert [(row.price, row.source, row.is_promo, row.origin, row.valid_from) for row in first] == [
        (Decimal("59.90"), "BASE", False, "LIVE", t0)]
    assert _observe(db, world, t0 + timedelta(minutes=1))["recorded"] == 0          # stejná cena: žádný řádek
    world.product.base_price = Decimal("64.90")
    db.commit()
    t1 = t0 + timedelta(minutes=2)
    assert _observe(db, world, t1)["recorded"] == 1
    # Kampaň začala v 10. minutě, průchod ji zaznamená ve 12.: platnost od začátku kampaně, ne od zjištění.
    campaign, _item = _full_campaign(db, world.tenant, world.store, world.product, Decimal("49.90"),
                                     starts_at=t0 + timedelta(minutes=10), ends_at=_now() + timedelta(days=5))
    assert _observe(db, world, t0 + timedelta(minutes=12))["recorded"] == 1
    rows = _rows(db, world)
    assert [(row.price, row.source, row.is_promo) for row in rows] == [
        (Decimal("59.90"), "BASE", False), (Decimal("64.90"), "BASE", False), (Decimal("49.90"), "CAMPAIGN", True)]
    assert rows[1].valid_from == t1 and rows[2].valid_from == t0 + timedelta(minutes=10)
    assert rows[2].promo_ref == campaign.id
    assert _observe(db, world, t0 + timedelta(minutes=13))["recorded"] == 0


def test_first_row_is_never_backdated_and_history_is_append_only(db, world):
    start = _now() - timedelta(days=9)
    _promotion(db, world.tenant, world.product, Decimal("39.90"), starts_at=start, ends_at=_now() + timedelta(days=1))
    seen = _now() - timedelta(minutes=5)
    assert _observe(db, world, seen)["recorded"] == 1
    row = _rows(db, world)[0]
    # Akce běží 9 dní, ale historie ji poprvé viděla až teď: platnost od zjištění (žádný backfill).
    assert (row.price, row.source, row.is_promo, row.valid_from) == (Decimal("39.90"), "ERP", True, seen)
    with pytest.raises(DBAPIError, match="append-only"):
        db.execute(text("UPDATE selling_price_history SET price = 1 WHERE id = :id"), {"id": row.id})
        db.commit()
    db.rollback()
    assert _rows(db, world)[0].price == Decimal("39.90")


def test_history_covers_tenants_with_compliance_disabled_and_costs_a_fixed_number_of_statements(db, world):
    """Průchod běží pro všechny aktivní tenanty (i s vypnutými náležitostmi) a počet příkazů nezávisí na počtu dvojic."""
    tenant_id = world.tenant.id
    assert db.get(TenantPriceCompliance, tenant_id) is None                        # vypnuto
    db.rollback()
    with SqlLog() as small:
        assert pricing_service.observe_selling_prices(db, tenant_id=tenant_id)["pairs"] == 1
    for index in range(30):
        product = _product(db, world.tenant, base_price=Decimal(f"{10 + index}.90"), name=f"H {index}")
        _business_device(db, world.tenant, product=product, store=world.store)
        if index % 3 == 0:
            _promotion(db, world.tenant, product, Decimal("5.90"))
    db.rollback()
    with SqlLog() as large:
        result = pricing_service.observe_selling_prices(db, tenant_id=tenant_id)
    assert (result["pairs"], result["recorded"]) == (31, 30)
    assert len(large.statements) == len(small.statements) <= 8
    assert len(large.touching("INSERT INTO selling_price_history")) == 1          # jeden množinový zápis
    promos = db.query(SellingPriceHistory).filter(
        SellingPriceHistory.tenant_id == world.tenant.id, SellingPriceHistory.is_promo.is_(True)).count()
    assert promos == 10


def test_bulk_promotion_lookup_matches_the_canonical_resolver(db, world):
    now = _now()
    cases = [("a", "100", ["90"]), ("b", "100", ["120"]), ("c", "100", ["80", "70"]), ("d", "100", [])]
    products = {}
    for name, base, promos in cases:
        product = _product(db, world.tenant, base_price=Decimal(base), name=name)
        for offset, price in enumerate(promos):
            _promotion(db, world.tenant, product, Decimal(price), starts_at=now - timedelta(days=2 - offset))
        products[name] = product
    _promotion(db, world.tenant, products["d"], Decimal("50"), is_active=False)
    _promotion(db, world.tenant, products["d"], Decimal("40"), starts_at=now + timedelta(days=1), ends_at=now + timedelta(days=2))
    prefetch = pricing_service.PricingPrefetch(now=now, valid_store_ids={}, campaign_rows={}, covered=set())
    pricing_service.prefetch_promotions(db, world.tenant.id, prefetch)
    for product in products.values():
        single = get_active_promotion(db, world.tenant.id, product, now)
        with SqlLog() as log:
            bulk = pricing_service._active_promotion(db, world.tenant.id, product, now, Decimal(str(product.base_price)), prefetch)
        assert (bulk.id if bulk else None) == (single.id if single else None) and log.statements == []


def test_history_is_read_for_many_pairs_with_one_statement_and_retention_keeps_the_price_in_force(db, world):
    other = _product(db, world.tenant, base_price=Decimal("10.00"), name="Jiný")
    _history(db, world, (500, "50", False), (400, "55", False), (20, "45", True), (1, "55", False))
    _history(db, world, (5, "10", False), product=other)
    now = _now()
    tenant_id, pairs = world.tenant.id, [(world.store.id, world.product.id), (world.store.id, other.id), (world.store.id, uuid.uuid4())]
    with SqlLog() as log:
        loaded = pricing_service.load_price_history(db, tenant_id, pairs, now=now)
    assert len(log.statements) == 1 and len(loaded) == 2
    mine = loaded[(world.store.id, world.product.id)]
    # Čte se rok zpět + cena platná na jeho začátku (55 z doby před 400 dny); starší řádek (50) už ne.
    assert [point.price for point in mine.points] == [Decimal("55"), Decimal("45"), Decimal("55")]
    assert abs((now - mine.started_at).days - 500) <= 1 and [p.is_promo for p in mine.points] == [False, True, False]

    old = now - timedelta(days=1200)
    for days, price in ((1300, "30"), (1250, "31"), (1200, "32")):
        db.add(SellingPriceHistory(tenant_id=world.tenant.id, store_id=world.store.id, product_id=other.id,
                                   price=Decimal(price), valid_from=now - timedelta(days=days), source="BASE"))
    db.commit()
    result = pricing_service.apply_price_history_retention(db, now=now)
    assert result["retention_days"] >= 1095 and result["deleted"] == 2
    kept = [row.price for row in _rows(db, world, other)]
    assert kept == [Decimal("32"), Decimal("10")] and old is not None            # cena platná na hranici retence zůstává
    assert len(_rows(db, world)) == 4                                           # mladší než 3 roky: nic se nemaže


# ============================================================================================ PŘÍPRAVA OBSAHU

def _statements(db, world, device=None) -> list[str]:
    """SQL jedné přípravy obsahu s už načtenou nápovědou procesu a renderem v paměti (běžný provoz)."""
    _update(db, world, device)                      # zahřátí: nápověda režimů / náležitostí, artefakt v paměti procesu
    db.rollback()
    with SqlLog() as log:
        _update(db, world, device)
    return log.statements


def test_disabled_tenant_gets_the_same_label_and_no_extra_statement(db, world):
    """Vypnuté náležitosti: žádné zákonné pole, žádná výjimka, žádný dotaz navíc — ani když tenant řádek má."""
    assert _update(db, world).status == JobStatus.SUCCESS
    before = _shown(db, world.device)
    fingerprint = world.device.desired_fingerprint
    assert not set(before) & set(render_service.LEGAL_FIELDS) and world.device.price_compliance_issues == 0
    # Šablona náležitosti umí, ale vypnutý tenant žádnou hodnotu nedostane: jen název, cena a EAN.
    assert _texts(before) == ["Máslo 250 g", f"59,90{NBSP}Kč", "EAN", "8590000123457"]
    baseline = _statements(db, world)
    assert not [s for s in baseline if "selling_price_history" in s or "tenant_price_compliance" in s]

    price_compliance_service.configure(db, world.tenant.id, enabled=False, config=CONFIG)   # řádek existuje, vypnuto
    assert _update(db, world).status == JobStatus.SUCCESS
    assert world.device.desired_fingerprint == fingerprint and _shown(db, world.device) == before
    assert len(_statements(db, world)) == len(baseline)
    tenant_id, store_id, product = world.tenant.id, world.store.id, world.product
    pricing = pricing_service.resolve_effective_pricing(db, tenant_id, None, product)
    with SqlLog() as log:
        assert pricing_service.resolve_label_compliance(db, tenant_id, store_id, product, pricing, now=_now()) is None
    assert log.statements == []                                                 # vypnuto = žádný dotaz


def test_enabled_tenant_shows_the_unit_price_without_an_extra_statement(db, world):
    baseline = len(_statements(db, world))
    _enable(db, world)
    assert _update(db, world).status == JobStatus.SUCCESS
    shown = _shown(db, world.device)
    assert (shown["unit_price"], shown["unit_price_unit"]) == ("239.60", "kg")
    assert f"239,60{NBSP}Kč/kg" in _texts(shown) and f"59,90{NBSP}Kč" in _texts(shown)
    assert "reference_price_30d" not in shown and "discount_pct" not in shown and world.device.price_compliance_issues == 0
    # Cena, která není akce: historie se nečte — počet příkazů je stejný jako s vypnutými náležitostmi.
    statements = _statements(db, world)
    assert len(statements) == baseline and not [s for s in statements if "selling_price_history" in s]


def test_provable_discount_shows_reference_price_and_percent_for_one_extra_statement(db, world):
    """Kontrolní příklad: 1590 / 1470 / 1190 / 1990, akce 990 -> „Nejnižší cena 30 dní: 1 190,00 Kč“, −16 %."""
    world.product.base_price, world.product.package_quantity, world.product.package_unit = Decimal("1990"), Decimal("1"), "ks"
    db.commit()
    _history(db, world, (45, "1590", False), (28, "1470", False), (20, "1190", False), (5, "1990", False))
    _full_campaign(db, world.tenant, world.store, world.product, Decimal("990"),
                   starts_at=_now() - timedelta(hours=1), ends_at=_now() + timedelta(days=3))
    baseline = len(_statements(db, world))          # stejná akční cena, náležitosti ještě vypnuté
    _enable(db, world)
    item = _update(db, world)
    assert item.status == JobStatus.SUCCESS and world.device.price_compliance_issues == 0
    shown = _shown(db, world.device)
    assert (shown["price"], shown["reference_price_30d"], shown["discount_pct"]) == ("990.00", "1190.00", 16)
    texts = _texts(shown)
    assert f"Nejnižší cena 30 dní: 1{NBSP}190,00{NBSP}Kč" in texts and f"{MINUS}16{NBSP}%" in texts
    assert f"990,00{NBSP}Kč" in texts and "AKCE" in texts
    assert not [t for t in texts if "1" + NBSP + "990" in t or "1990" in t]     # základní cena 1990 se jako „původní“ neukáže
    snapshot = db.get(ESLUpdateJobItem, item.id).render_id
    from app.models.esl import ESLRender
    compliance = db.get(ESLRender, snapshot).rendered_data["price_compliance"]
    assert compliance["discount_state"] == "ANNOUNCED" and compliance["issues"] == []
    statements = _statements(db, world)
    history_reads = [s for s in statements if "selling_price_history" in s]
    assert len(history_reads) == 1 and len(statements) == baseline + 1          # nejvýš +1 dotaz na zařízení
    assert "INSERT" not in history_reads[0]                                     # příprava obsahu do historie nezapisuje


def test_unprovable_discount_is_not_announced_and_raises_an_exception(db, world):
    """Historie kratší než 30 dní u dříve prodávaného zboží: jen aktuální cena, bez přeškrtnutí a procenta + výjimka."""
    _history(db, world, (6, "59.90", False))
    _full_campaign(db, world.tenant, world.store, world.product, Decimal("44.90"),
                   starts_at=_now() - timedelta(hours=1), ends_at=_now() + timedelta(days=3))
    _enable(db, world)
    item = _update(db, world)
    assert item.status == JobStatus.SUCCESS                                  # cenovka se vyrenderuje (cena má přednost)
    shown = _shown(db, world.device)
    texts = _texts(shown)
    assert shown["price"] == "44.90" and "reference_price_30d" not in shown and "discount_pct" not in shown
    assert f"44,90{NBSP}Kč" in texts and "AKCE" in texts
    assert not [t for t in texts if "%" in t or "59,90" in t or "Nejnižší" in t or "Původní" in t]
    assert world.device.price_compliance_issues == pc.ISSUE_REFERENCE_MISSING
    # Zdroj ERP bez dodaného pole: stejné chování, stav ERP_MISSING.
    _enable(db, world, reference_source="ERP")
    world.product.name = "Máslo 250 g *"                                         # jiný obsah -> nový snapshot
    db.commit()
    item = _update(db, world)
    from app.models.esl import ESLRender
    assert db.get(ESLRender, item.render_id).rendered_data["price_compliance"]["discount_state"] == "ERP_MISSING"
    assert world.device.price_compliance_issues == pc.ISSUE_REFERENCE_MISSING
    world.product.erp_reference_price_30d = Decimal("54.90")
    db.commit()
    _update(db, world)
    shown = _shown(db, world.device)
    assert (shown["reference_price_30d"], shown["discount_pct"]) == ("54.90", 18) and world.device.price_compliance_issues == 0


def test_missing_product_data_renders_the_price_and_counters_equal_lists(db, world):
    """Chybějící údaje: cenovka se vyrenderuje s cenou a dostupnými údaji; výjimky jsou na zařízení, v souhrnu prodejny
    (čítač = seznam) a prodejna je výjimkou."""
    no_unit = _product(db, world.tenant, base_price=Decimal("14.90"), name="Jogurt bílý")               # chybí balení
    apples = _product(db, world.tenant, base_price=Decimal("39.90"), name="Jablka")
    apples.category, apples.package_unit, apples.price_per_unit, apples.country_of_origin = "ovoce", "kg", True, "Itálie"
    carrot = _product(db, world.tenant, base_price=Decimal("19.90"), name="Mrkev")                      # chybí vše
    carrot.category = "Ovoce"
    devices = [_business_device(db, world.tenant, product=product, store=world.store) for product in (no_unit, apples, carrot)]
    db.commit()
    _enable(db, world)
    for device in (world.device, *devices):
        assert _update(db, world, device).status == JobStatus.SUCCESS
    assert [device.price_compliance_issues for device in devices] == [
        pc.ISSUE_UNIT_PRICE_MISSING, pc.ISSUE_PRODUCE_INFO_MISSING, pc.ISSUE_UNIT_PRICE_MISSING | pc.ISSUE_PRODUCE_INFO_MISSING]
    assert world.device.price_compliance_issues == 0
    fruit = _shown(db, devices[1])
    assert fruit["country_of_origin"] == "Itálie" and "quality_class" not in fruit and "variety" not in fruit
    assert "Původ: Itálie" in _texts(fruit) and f"39,90{NBSP}Kč/kg" in _texts(fruit)
    bare = _shown(db, devices[2])
    assert bare["price"] == "19.90" and "unit_price" not in bare and "country_of_origin" not in bare
    assert f"19,90{NBSP}Kč" in _texts(bare)

    db.rollback()
    store_summary_service.recompute(db)
    summary = db.query(StoreOperationalSummary).filter(StoreOperationalSummary.store_id == world.store.id).one()
    assert (summary.device_reference_missing, summary.device_unit_price_missing, summary.device_produce_info_missing) == (0, 2, 2)
    assert store_summary_service.is_exception_row(summary)
    headers = _auth(_user(db, world.tenant, RoleName.TENANT_ADMIN))
    links = store_summary_service.counter_links(world.store.id)
    for code, column in store_summary_service.COMPLIANCE_COUNTERS.items():
        assert links[column]["params"]["compliance_issue"] == code
        page = client.get(links[column]["endpoint"], params=links[column]["params"], headers=headers).json()
        assert page["total"] == getattr(summary, column), code
        assert all(code in item["price_compliance_issues"] for item in page["items"])
    detail = client.get(f"/api/stores/{world.store.id}/summary", headers=headers).json()
    assert (detail["device_unit_price_missing"], detail["device_produce_info_missing"], detail["is_exception"]) == (2, 2, True)
    assert detail["links"]["device_produce_info_missing"]["params"]["compliance_issue"] == "PRODUCE_INFO_MISSING"
    for params in ({"exceptions_only": "true"}, {"has_compliance_issue": "true"}):     # pohled sítě: seznam prodejen
        listed = client.get("/api/stores/summary", params=params, headers=headers).json()
        assert [row["store_id"] for row in listed["items"]] == [str(world.store.id)], params
    assert client.get("/api/stores/summary", params={"has_compliance_issue": "false"}, headers=headers).json()["total"] == 0
    overview = client.get("/api/dashboard/overview", headers=headers).json()
    assert (overview["counters"]["device_unit_price_missing"], overview["counters"]["device_produce_info_missing"]) == (2, 2)
    assert overview["links"]["device_unit_price_missing"]["params"] == {"compliance_issue": "UNIT_PRICE_MISSING"}

    # Doplnění údaje výjimku zruší; vypnutí náležitostí vrátí původní cenovku a výjimky vynuluje.
    no_unit.package_quantity, no_unit.package_unit = Decimal("150"), "g"
    db.commit()
    _update(db, world, devices[0])
    assert devices[0].price_compliance_issues == 0 and _shown(db, devices[0])["unit_price"] == "99.33"
    price_compliance_service.configure(db, world.tenant.id, enabled=False)
    _update(db, world, devices[2])
    assert devices[2].price_compliance_issues == 0
    assert not set(_shown(db, devices[2])) & set(render_service.LEGAL_FIELDS)


def test_perishable_goods_show_the_prior_price_without_the_30_day_reference(db, world):
    world.product.category = "Pečivo"
    db.commit()
    _full_campaign(db, world.tenant, world.store, world.product, Decimal("44.90"),
                   starts_at=_now() - timedelta(hours=1), ends_at=_now() + timedelta(days=3))
    _enable(db, world)
    statements = _statements(db, world)
    assert not [s for s in statements if "selling_price_history" in s]           # 30denní pravidlo se nepoužije
    shown = _shown(db, world.device)
    texts = _texts(shown)
    assert "reference_price_30d" not in shown and "discount_pct" not in shown
    assert f"Původní cena: 59,90{NBSP}Kč" in texts and f"{MINUS}25{NBSP}%" in texts and world.device.price_compliance_issues == 0
    assert not [t for t in texts if "Nejnižší" in t]


# ============================================================================================ RENDER

PRAGUE = pc.zone("Europe/Prague")


@pytest.mark.parametrize("ends_at,expected", [
    (datetime(2026, 10, 31, 23, 0, tzinfo=timezone.utc), "31.10.2026"),      # 1. 11. 00:00 SEČ: platí do konce 31. 10.
    (datetime(2026, 10, 31, 23, 0, 1, tzinfo=timezone.utc), "01.11.2026"),   # vteřinu po půlnoci: už 1. 11.
    (datetime(2026, 6, 30, 22, 30, tzinfo=timezone.utc), "01.07.2026"),      # 1. 7. 00:30 SELČ (v UTC ještě 30. 6.)
    (datetime(2026, 6, 30, 21, 59, 59, tzinfo=timezone.utc), "30.06.2026"),  # 30. 6. 23:59:59 SELČ
    (datetime(2026, 12, 31, 23, 30, tzinfo=timezone.utc), "01.01.2027"),     # 1. 1. 00:30 SEČ (v UTC ještě 31. 12.)
    # Změna času: 29. 3. 2026 se ve 2:00 SEČ posouvá na 3:00 SELČ, 25. 10. 2026 ve 3:00 SELČ zpět na 2:00 SEČ.
    (datetime(2026, 3, 28, 23, 0, tzinfo=timezone.utc), "28.03.2026"),       # 29. 3. 00:00 SEČ -> do 28. 3.
    (datetime(2026, 3, 29, 22, 0, tzinfo=timezone.utc), "29.03.2026"),       # 30. 3. 00:00 SELČ -> do 29. 3. (den má 23 h)
    (datetime(2026, 3, 29, 22, 30, tzinfo=timezone.utc), "30.03.2026"),      # 30. 3. 00:30 SELČ (v UTC ještě 29. 3.)
    (datetime(2026, 10, 24, 22, 0, tzinfo=timezone.utc), "24.10.2026"),      # 25. 10. 00:00 SELČ -> do 24. 10.
    (datetime(2026, 10, 25, 23, 0, tzinfo=timezone.utc), "25.10.2026"),      # 26. 10. 00:00 SEČ -> do 25. 10. (den má 25 h)
    (datetime(2026, 10, 25, 22, 30, tzinfo=timezone.utc), "25.10.2026"),     # 25. 10. 23:30 SEČ
])
def test_dates_on_the_label_use_the_tenant_time_zone(ends_at, expected):
    assert render_service.format_end_date(ends_at, PRAGUE) == expected
    assert render_service.format_end_date(ends_at) == expected                   # výchozí pásmo = TENANT_TIMEZONE


def test_end_date_and_today_bindings_are_local_in_every_render_path(db, world):
    """Konec akce 1. 7. 00:30 pražského času: UTC by ukázalo 30. 6. — všechny cesty rendereru ukazují 1. 7."""
    ends_at = datetime(2026, 6, 30, 22, 30, tzinfo=timezone.utc)
    element = {"type": "TEXT", "x": 1, "y": 1, "width": 100, "height": 10, "size": 10, "data_binding": "PROMOTION_DATE"}
    pricing = pricing_service.EffectivePricing(
        base_price=Decimal("10"), effective_price=Decimal("8"), source="CAMPAIGN", promo_active=True, campaign_id=None,
        campaign_item_id=None, promotion_id=None, starts_at=None, ends_at=ends_at, background="WHITE", display_options={},
        template_id=None, discount_percent=20, unit_price_effective=None)
    assert render_service._resolve_binding_effective(element, world.product, pricing) == "01.07.2026"
    assert render_service._resolve_binding_effective(element, world.product, pricing, pc.zone("America/New_York")) == "30.06.2026"
    promotion = SimpleNamespace(ends_at=ends_at, promo_price=Decimal("8"))
    assert render_service._resolve_binding(element, world.product, promotion) == "01.07.2026"
    late = datetime(2026, 12, 31, 23, 30, tzinfo=timezone.utc)                      # v Praze už 1. 1. 2027
    assert render_service.format_today(PRAGUE, late) == "01.01.2027" and render_service.format_today(None, late) == "01.01.2027"


def _ink(render_input: RenderInput) -> tuple[int, int, int, int]:
    image = Image.open(io.BytesIO(render_canonical(render_input))).convert("RGB")
    points = [(index % image.width, index // image.width) for index, pixel in enumerate(image.getdata()) if pixel != (255, 255, 255)]
    return min(x for x, _ in points), max(x for x, _ in points), min(y for _, y in points), max(y for _, y in points)


def _input(*elements, width=296, height=128) -> RenderInput:
    return RenderInput(template_version_id="t", elements=tuple(elements), profile=RenderProfile(width=width, height=height),
                       price="1.00", currency="CZK")


LONG = "Jogurt bílý smetanový s příchutí lesních plodů a vanilky v ekologickém kelímku 4 x 125 g"


def test_text_without_width_never_overflows_the_display():
    """Prvek bez zadané šířky: delší text se zkrátí s výpustkou (nebo zalomí) do okraje displeje."""
    single = _input(RenderElement(kind="TEXT", x=10, y=6, text=LONG, size=16))
    left, right, _top, _bottom = _ink(single)
    assert 10 <= left and right <= 295
    wrapped = _input(RenderElement(kind="TEXT", x=10, y=6, text=LONG, size=14, wrap=True))
    left, right, top, bottom = _ink(wrapped)
    assert 10 <= left and right <= 295 and bottom <= 127 and bottom - top > 30          # víc řádků, nic mimo displej
    assert render_canonical(single) != render_canonical(wrapped)
    # Úzký displej: totéž pravidlo, jiná šířka.
    narrow = _input(RenderElement(kind="TEXT", x=4, y=4, text=LONG, size=12), width=152, height=152)
    assert _ink(narrow)[1] <= 151


def test_overflow_fix_changes_only_images_whose_text_really_overflowed():
    """Text, který se vejde, se kreslí bajtově stejně jako před opravou (přímé vykreslení stejným fontem)."""
    from PIL import ImageDraw

    from app.render.canonical import encode_png
    from app.render.fonts import load_font

    for text_value, x, size, wrap in (("Mléko 1 l", 8, 16, None), ("29,90" + NBSP + "Kč", 120, 24, None), ("Rohlík", 8, 12, True)):
        rendered = render_canonical(_input(RenderElement(kind="TEXT", x=x, y=20, text=text_value, size=size, wrap=wrap)))
        reference = Image.new("RGB", (296, 128), (255, 255, 255))
        ImageDraw.Draw(reference).text((x, 20), text_value, fill=(0, 0, 0), font=load_font(size))
        assert rendered == encode_png(reference), text_value
    # Prvek SE šířkou se chová jako dřív (zmenšení, pak výpustka) — oprava se ho netýká.
    with_width = _input(RenderElement(kind="TEXT", x=10, y=6, text=LONG, size=16, width=200))
    assert _ink(with_width)[1] <= 210


# ============================================================================================ SPRÁVA

def test_compliance_is_enabled_per_tenant_with_validation_and_audit(db, world, tenant_admin_role):
    other = Tenant(name="Jiný", slug=f"test-{uuid.uuid4().hex[:8]}")
    db.add(other)
    db.commit()
    assert price_compliance_service.status(db, world.tenant.id)["enabled"] is False     # výchozí stav: vypnuto
    with pytest.raises(ValueError):
        price_compliance_service.configure(db, world.tenant.id, enabled=True, config={"nonsense": True})
    with pytest.raises(ValueError):
        price_compliance_service.configure(db, world.tenant.id, enabled=True, timezone_name="Nowhere/Never")
    db.rollback()
    assert db.get(TenantPriceCompliance, world.tenant.id) is None                        # neplatná konfigurace nic nezapíše

    result = price_compliance_service.configure(db, world.tenant.id, enabled=True, config=CONFIG, reference_source="PLATFORM")
    assert result["changed"] and result["after"]["enabled"] is True
    assert pricing_service.compliance_rules(db, world.tenant.id).enabled is True
    assert pricing_service.compliance_rules(db, other.id).enabled is False              # jiný tenant zůstává vypnutý
    assert pricing_service.compliance_rules(db, other.id).timezone == "Europe/Prague"
    audit = db.query(AuditLog).filter(AuditLog.tenant_id == world.tenant.id,
                                      AuditLog.action == AuditAction.PRICE_COMPLIANCE_UPDATED).all()
    assert len(audit) == 1 and audit[0].new_value["enabled"] is True and audit[0].old_value["enabled"] is False
    assert price_compliance_service.configure(db, world.tenant.id, enabled=True)["changed"] is False    # idempotentní
    assert db.query(AuditLog).filter(AuditLog.action == AuditAction.PRICE_COMPLIANCE_UPDATED,
                                     AuditLog.tenant_id == world.tenant.id).count() == 1

    # Dorovnání: update joby pro ACTIVE zařízení s produktem; cenovka bez produktu a vyřazená se nezakládá.
    spare = _business_device(db, world.tenant, store=world.store)
    retired = _business_device(db, world.tenant, product=world.product, store=world.store)
    retired.lifecycle_status, retired.retired_at = "RETIRED", _now()
    extra = [_business_device(db, world.tenant, product=world.product, store=world.store) for _ in range(4)]
    db.commit()
    refreshed = price_compliance_service.refresh_labels(db, world.tenant.id, batch=2)
    assert (refreshed["devices"], refreshed["jobs"]) == (5, 3)
    jobs = db.query(ESLUpdateJob).filter(ESLUpdateJob.tenant_id == world.tenant.id, ESLUpdateJob.reason == "PRICE_COMPLIANCE").all()
    targets = {item.esl_device_id for job in jobs for item in db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id)}
    assert targets == {world.device.id, *(device.id for device in extra)} and spare.id not in targets and retired.id not in targets
    db.refresh(world.device)
    assert _shown(db, world.device)["unit_price"] == "239.60"                           # dorovnání obsah přepočítalo
    # Opakované dorovnání: obraz se nezměnil a je potvrzený -> žádná nová hardware operace (cenovky se neposílají znovu).
    from app.models.hardware_operation import HardwareOperation
    count = lambda: db.query(HardwareOperation).filter(HardwareOperation.tenant_id == world.tenant.id).count()  # noqa: E731
    db.rollback()
    before_repeat = count()
    assert before_repeat >= 5
    again = price_compliance_service.refresh_labels(db, world.tenant.id, batch=10)
    db.rollback()
    assert again["devices"] == 5 and count() == before_repeat
    done = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id.in_([uuid.UUID(j) for j in again["job_ids"]])).all()
    assert len(done) == 5 and {item.status for item in done} == {JobStatus.SUCCESS}
    # Změna údaje, která obraz změní, operaci založí jen pro dotčené cenovky.
    world.product.package_quantity = Decimal("500")
    db.commit()
    price_compliance_service.refresh_labels(db, world.tenant.id)
    db.rollback()
    assert count() == before_repeat + 5
    status = price_compliance_service.status(db, world.tenant.id)
    assert status["enabled"] and status["device_issues"] == dict.fromkeys(pc.ISSUES, 0)


def test_ops_cli_enables_only_the_named_tenant_and_requires_confirmation(db, world, capsys):
    from app import ops_cli

    slug = world.tenant.slug
    assert ops_cli.main(["price-compliance", "--tenant", "neexistuje"]) == 1
    assert ops_cli.main(["price-compliance", "--tenant", slug, "--enable"]) == 1                 # bez potvrzení nic
    assert ops_cli.main(["price-compliance", "--tenant", slug, "--enable", "--confirm", "ENABLE:jiny"]) == 1
    db.rollback()
    assert db.get(TenantPriceCompliance, world.tenant.id) is None
    assert ops_cli.main(["price-compliance", "--tenant", slug, "--enable", "--confirm", f"ENABLE:{slug}", "--refresh"]) == 0
    capsys.readouterr()
    db.rollback()
    assert db.get(TenantPriceCompliance, world.tenant.id).enabled is True
    db.refresh(world.device)
    assert _shown(db, world.device)["unit_price"] == "239.60"
    assert ops_cli.main(["price-compliance", "--tenant", slug, "--disable"]) == 0
    db.rollback()
    assert db.get(TenantPriceCompliance, world.tenant.id).enabled is False


# ============================================================================================ API, ERP, POKLADNA

def test_product_api_stores_compliance_fields_and_propagates_changes_to_labels(db, world):
    headers = _auth(_user(db, world.tenant, RoleName.TENANT_ADMIN))
    _enable(db, world)
    _update(db, world)
    url = f"/api/products/{world.product.id}"
    body = client.get(url, headers=headers).json()
    assert (body["package_quantity"], body["package_unit"], body["price_per_unit"]) == (250.0, "g", False)
    assert client.patch(url, json={"package_unit": "lb"}, headers=headers).status_code == 422       # neznámá jednotka
    assert client.patch(url, json={"package_quantity": 0}, headers=headers).status_code == 422
    changed = client.patch(url, json={"package_quantity": 500, "category": "ovoce", "country_of_origin": "Česká republika",
                                      "quality_class": "I.", "variety": "Jonagold"}, headers=headers)
    assert changed.status_code == 200 and changed.json()["country_of_origin"] == "Česká republika"
    job = db.query(ESLUpdateJob).filter(ESLUpdateJob.tenant_id == world.tenant.id, ESLUpdateJob.reason == "PRODUCT_DATA_CHANGE").one()
    assert job is not None
    db.refresh(world.device)
    shown = _shown(db, world.device)                                                # změna došla na cenovku
    assert (shown["unit_price"], shown["country_of_origin"], shown["variety"]) == ("119.80", "Česká republika", "Jonagold")
    # Změna pole, které náležitosti neovlivní, žádný update nezakládá.
    assert client.patch(url, json={"description": "x"}, headers=headers).status_code == 200
    assert client.patch(url, json={"category": "ovoce"}, headers=headers).status_code == 200          # stejná hodnota
    assert db.query(ESLUpdateJob).filter(ESLUpdateJob.tenant_id == world.tenant.id,
                                         ESLUpdateJob.reason == "PRODUCT_DATA_CHANGE").count() == 1
    created = client.post("/api/products", json={"name": "Nový", "base_price": 10, "package_quantity": 1.5,
                                                 "package_unit": "l", "perishable": True}, headers=headers)
    assert created.status_code == 201 and created.json()["package_unit"] == "l" and created.json()["perishable"] is True


def test_erp_sync_helper_applies_only_supplied_compliance_fields(db, world):
    from app.services.providers.csv_provider import _compliance
    from app.services.sync_service import apply_compliance_fields

    row = {"external_id": "1", "name": "x", "price": "1", "category": " Ovoce ", "package_quantity": "0,5", "package_unit": "kg",
           "price_per_unit": "ano", "perishable": "", "reference_price_30d": "49,90", "country_of_origin": ""}
    data = _compliance(row)
    assert data == {"category": "Ovoce", "package_unit": "kg", "country_of_origin": None, "package_quantity": 0.5,
                    "reference_price_30d": 49.9, "price_per_unit": True, "perishable": None}
    assert _compliance({"external_id": "1"}) == {}                                   # sloupce nejsou -> nic se nepřenáší
    with pytest.raises(ValueError):
        _compliance({"package_unit": "lb"})
    with pytest.raises(ValueError):
        _compliance({"perishable": "možná"})
    world.product.variety = "Zůstane"
    assert apply_compliance_fields(world.product, data) is True
    assert (world.product.category, world.product.package_quantity, world.product.price_per_unit) == ("Ovoce", Decimal("0.500"), True)
    assert world.product.erp_reference_price_30d == Decimal("49.90") and world.product.variety == "Zůstane"
    db.commit()
    db.refresh(world.product)
    assert apply_compliance_fields(world.product, data) is False                     # beze změny
    assert apply_compliance_fields(world.product, {}) is False and apply_compliance_fields(world.product, None) is False


def test_pos_optional_unit_and_reference_price_are_compared_without_enforcement(db, world):
    """Dodá-li pokladna jednotkovou / referenční cenu, porovná se s cenovkou jako informační rozdíl: žádný čítač souhrnu,
    žádný incident, mimo výchozí výpis."""
    from app.worker import poll_one_device

    world.store.external_id = f"S11B-{uuid.uuid4().hex[:6]}"
    db.commit()
    _enable(db, world)
    _update(db, world)
    db.rollback()
    poll_one_device(db, world.tenant.id, world.device.id, {})
    db.refresh(world.device)
    assert world.device.confirmed_fingerprint == world.device.desired_fingerprint        # cenovka potvrzeně ukazuje 239,60 Kč/kg
    ext, ean = world.store.external_id, world.product.ean
    header = "store_external_id;ean;price;valid_from;unit_price;reference_price_30d\n"
    first = pos_price_source.import_csv(db, world.tenant.id, (
        header + f"{ext};{ean};59,90;2026-10-01T06:00:00Z;249,00;\n"
        + f"{ext};9990000000002;5,00;2026-10-01T06:00:00Z;abc;\n").encode("utf-8"))        # neplatné volitelné pole
    assert (first["rows_inserted"], first["rows_rejected"]) == (1, 1)
    row = db.query(PosPrice).filter(PosPrice.tenant_id == world.tenant.id, PosPrice.product_code == ean).one()
    assert (row.unit_price, row.reference_price_30d) == (Decimal("249.00"), None)

    def run() -> dict:
        db.rollback()
        return pos_comparison_service.run_for_tenant(db, world.tenant.id, origin="MANUAL", sync_source=False)

    def open_rows() -> dict:
        return {(d.kind, d.category): d for d in db.query(PosPriceDifference).filter(
            PosPriceDifference.tenant_id == world.tenant.id, PosPriceDifference.resolved_at.is_(None)).populate_existing()}

    result = run()
    differences = open_rows()
    assert set(differences) == {("UNIT_PRICE", "DIFFERS")}                              # cena sedí, liší se jen jednotková
    unit = differences[("UNIT_PRICE", "DIFFERS")]
    assert (unit.shelf_price, unit.pos_price, unit.device_id) == (Decimal("239.60"), Decimal("249.00"), world.device.id)
    assert result["incidents_opened"] == 0 and result["differences_open"] == 0           # nic se nevynucuje
    summary = db.query(StoreOperationalSummary).filter(StoreOperationalSummary.store_id == world.store.id).one_or_none()
    assert summary is None or (summary.price_mismatch_count, summary.shelf_pos_mismatch_count) == (0, 0)
    headers = _auth(_user(db, world.tenant, RoleName.TENANT_ADMIN))
    url = f"/api/stores/{world.store.id}/pos-comparison"
    assert client.get(url, headers=headers).json()["total"] == 0                         # výchozí výpis: jen skutečné nesoulady
    listed = client.get(url, params={"kind": "UNIT_PRICE"}, headers=headers).json()
    assert listed["total"] == 1 and listed["items"][0]["kind"] == "UNIT_PRICE"

    # Pokladna dodá i referenční cenu, cenovka žádnou neukazuje (není sleva) -> ONLY_POS; opravená jednotková cena se uzavře.
    pos_price_source.import_csv(db, world.tenant.id, (
        header + f"{ext};{ean};59,90;2026-10-02T06:00:00Z;239,60;54,90\n").encode("utf-8"))
    run()
    assert set(open_rows()) == {("REFERENCE_PRICE", "ONLY_POS")}
    # Zdroj bez volitelných polí: žádný informační rozdíl nevzniká.
    pos_price_source.import_csv(db, world.tenant.id, f"store_external_id;ean;price;valid_from\n{ext};{ean};59,90;2026-10-03T06:00:00Z\n".encode())
    run()
    assert open_rows() == {}
