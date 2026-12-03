"""
8A-2B-10 (doplněk C): golden katalog okrajových případů cenovky.

Každý případ = (šablona, produkt, vyřešená cena, volitelně zákonná pole) -> RenderInput přes PRODUKČNÍ
`build_render_input`, pro každou paletu (BW, BWR). Referenční obrazy a hashe jsou v
tests/golden/render_catalog/ (manifest.json + PNG panel artefaktu). Šablony se zákonnými poli jsou jen
testovací fixture — žádná produkční šablona je nepoužívá a hodnoty dodává přímo test.

Přegenerování referencí po ZÁMĚRNÉ změně rendereru (zvednout RENDERER_VERSION!):
    docker compose exec -T -e UPDATE_GOLDEN=1 backend python -m pytest tests/test_8a2b10_golden_catalog.py
"""
from __future__ import annotations

import hashlib
import io
import json
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

from PIL import Image

from app.render.model import RenderInput, RenderProfile
from app.seed import COMPLIANCE_BASIC_TEMPLATE_ELEMENTS, COMPLIANCE_PROMO_TEMPLATE_ELEMENTS
from app.services import price_compliance
from app.services.price_compliance import PriceHistory, PricePoint, TenantRules
from app.services.pricing_service import EffectivePricing
from app.render.model import PALETTES as MODEL_PALETTES
from app.services.render_profile import legacy_profile, profile_of_model
from app.services.render_service import build_render_input

GOLDEN_DIR = Path(__file__).resolve().parent / "golden" / "render_catalog"
MANIFEST = GOLDEN_DIR / "manifest.json"
DIFF_DIR = Path(__file__).resolve().parent / "_golden_diff"
PALETTES = ("BW", "BWR")
ALL_PALETTES = ("BW", "BWR", "BWY", "BWRY")      # 8A-2B-11B: nové případy pro všechny palety
SALE_BACKGROUND = {"BW": "WHITE", "BWR": "RED", "BWY": "YELLOW", "BWRY": "RED"}
WIDTH, HEIGHT = 296, 128
CZECH = "ěščřžýáíéůú ĚŠČŘŽÝÁÍÉŮÚ ďťň ĎŤŇ"


def _text(binding, x, y, width, size, **extra) -> dict:
    return {"type": "TEXT", "x": x, "y": y, "width": width, "size": size, "alignment": extra.pop("alignment", "left"),
            "data_binding": binding, "visibility_condition": extra.pop("visible", None), "static_text": None, **extra}


NAME = _text("PRODUCT_NAME", 6, 6, 284, 16)
PRICE_CS = _text("PRICE", 6, 44, 284, 36, price_format="cs")
BASIC = [NAME, PRICE_CS, _text("EAN", 6, 108, 200, 10, visible="ean.exists")]
WRAP = [_text("PRODUCT_NAME", 6, 4, 284, 14, wrap=True, height=38), _text("PRICE", 6, 52, 284, 36, price_format="cs")]
LEGACY = [NAME, _text("PRICE", 6, 44, 284, 36)]
PROMO = [
    NAME,
    _text("ORIGINAL_PRICE", 6, 30, 140, 14, price_format="cs"),
    _text("DISCOUNT_PERCENT", 150, 30, 140, 14, alignment="right"),
    _text("PRICE", 6, 50, 284, 36, price_format="cs"),
    {**_text(None, 6, 104, 60, 11, visible="promotion.exists"), "static_text": "Akce do"},
    _text("PROMOTION_DATE", 70, 104, 120, 11, visible="promotion.exists"),
]
LEGAL = [
    NAME,
    _text("PRICE", 6, 28, 180, 30, price_format="cs"),
    _text("LEGAL_UNIT_PRICE", 190, 34, 100, 12, alignment="right"),
    _text("LEGAL_REFERENCE_PRICE_30D", 6, 66, 140, 12),
    _text("LEGAL_DISCOUNT_PCT", 150, 66, 140, 12, alignment="right"),
    _text("LEGAL_COUNTRY_OF_ORIGIN", 6, 84, 120, 11),
    _text("LEGAL_QUALITY_CLASS", 130, 84, 60, 11),
    _text("LEGAL_VARIETY", 194, 84, 96, 11, alignment="right"),
    _text("LEGAL_ALLERGENS", 6, 104, 284, 10),
]


def _template(number: int, elements: list) -> SimpleNamespace:
    return SimpleNamespace(id=uuid.UUID(int=0x8A2B10000 + number), elements=elements)


def _product(name: str, *, ean: str | None = "8590000000017", unit: str | None = None, **compliance) -> SimpleNamespace:
    fields = dict(category=None, package_quantity=None, package_unit=None, price_per_unit=False, country_of_origin=None,
                  quality_class=None, variety=None, perishable=None, listed_at=None, erp_reference_price_30d=None)
    fields.update(compliance)
    return SimpleNamespace(id=uuid.UUID(int=0x10), name=name, ean=ean, currency="CZK", image_url=None,
                           unit_price=None, unit_price_unit=unit, base_price=Decimal("0"), **fields)


def _pricing(base: str, effective: str | None = None, *, ends_at=None, background="WHITE", starts_at=None) -> EffectivePricing:
    promo = effective is not None
    base_d, eff_d = Decimal(base), Decimal(effective or base)
    percent = int((base_d - eff_d) / base_d * 100) if promo else 0
    return EffectivePricing(
        base_price=base_d, effective_price=eff_d, source="CAMPAIGN" if promo else "BASE", promo_active=promo,
        campaign_id=None, campaign_item_id=None, promotion_id=None, starts_at=starts_at, ends_at=ends_at,
        background=background, display_options={}, template_id=None, discount_percent=percent, unit_price_effective=None,
    )


MIDNIGHT = datetime(2026, 12, 31, 0, 0, tzinfo=timezone.utc)
LONG_NAME = "Jogurt bílý smetanový s příchutí lesních plodů a vanilky v ekologickém kelímku 4 x 125 g akční balení"

# název případu -> (šablona, produkt, pricing podle pozadí, zákonná pole, sleva = na BWR červené pozadí)
CASES: dict[str, dict] = {
    "long_name_ellipsis": dict(template=_template(1, BASIC), product=_product(LONG_NAME), price=("49.90", None)),
    "long_name_wrap": dict(template=_template(2, WRAP), product=_product(LONG_NAME), price=("49.90", None)),
    "czech_diacritics": dict(template=_template(3, WRAP), product=_product(f"Žluťoučký kůň {CZECH} Řeřicha Žížala"),
                             price=("12.50", None)),
    "price_cs": dict(template=_template(4, BASIC), product=_product("Mléko polotučné 1 l"), price=("29.90", None)),
    "price_four_digits": dict(template=_template(5, BASIC), product=_product("Kávovar pákový"), price=("1299.90", None)),
    "promo_without_end": dict(template=_template(6, PROMO), product=_product("Máslo 250 g"), price=("59.90", "44.90"),
                              sale=True),
    "promo_ends_at_midnight": dict(template=_template(7, PROMO), product=_product("Máslo 250 g"), price=("59.90", "44.90"),
                                   ends_at=MIDNIGHT, sale=True),
    "unit_price": dict(template=_template(8, LEGAL), product=_product("Sýr eidam 30 % plátky 100 g"), price=("24.90", None),
                       legal={"unit_price": "249.00", "unit_price_unit": "kg"}),
    "discount_with_30d_reference": dict(
        template=_template(9, LEGAL), product=_product("Prací gel 2 l"), price=("199.90", "149.90"), sale=True,
        legal={"unit_price": "74.95", "unit_price_unit": "l", "reference_price_30d": "189.90", "discount_pct": 21}),
    "fruit_origin_and_class": dict(
        template=_template(10, LEGAL), product=_product("Jablka červená", ean=None), price=("39.90", None),
        legal={"unit_price": "39.90", "unit_price_unit": "kg", "country_of_origin": "Česká republika",
               "quality_class": "I.", "variety": "Jonagold"}),
    "allergens": dict(template=_template(11, LEGAL), product=_product("Chléb konzumní", ean=None), price=("32.90", None),
                      legal={"unit_price": "65.80", "unit_price_unit": "kg", "allergens": ["lepek", "sezam"]}),
    "legacy_device_without_model": dict(template=_template(12, LEGACY), product=_product("Rohlík tukový"),
                                        price=("2.90", None), legacy=True),
}


# --- 8A-2B-11B: zákonné náležitosti — šablony z app.seed (varianty s náležitostmi), hodnoty z pricing vrstvy ----------
NOW = datetime(2026, 10, 12, 10, 0, tzinfo=timezone.utc)
_CONFIG = {"perishable_categories": ["pečivo"],
           "unit_price": {"per_100_categories": ["koření"], "exempt_categories": ["tisk"]},
           "produce": {"origin_categories": ["ovoce", "zelenina"], "quality_class_categories": ["ovoce"],
                       "variety_categories": ["ovoce"]}}


def _rules(wording: str) -> TenantRules:
    return price_compliance.parse_rules(
        enabled=True, reference_source="PLATFORM", timezone_name="Europe/Prague", default_timezone="Europe/Prague",
        config={**_CONFIG, "reference_wording": wording})


# 8A-2B-11BP: případy c_* jdou přes kontrolu čitelnosti jako v provozu (minimum 2,2 mm = 10 px na 296×128). Plné znění
# věty o nejnižší ceně se na 296 px v minimu nevejde, proto mají kratší znění; plné znění pokrývají případy l_*.
RULES = _rules("SHORT")
RULES_FULL = _rules("FULL")
C_BASIC = _template(20, COMPLIANCE_BASIC_TEMPLATE_ELEMENTS)
C_PROMO = _template(21, COMPLIANCE_PROMO_TEMPLATE_ELEMENTS)
NO_WIDTH = [{**_text("PRODUCT_NAME", 6, 6, None, 16), "width": None}, PRICE_CS]
NO_WIDTH_WRAP = [{**_text("PRODUCT_NAME", 6, 4, None, 14, wrap=True), "width": None, "height": 34},
                 _text("PRICE", 6, 52, 284, 36, price_format="cs")]


def _days(*points) -> list:
    """[(dní před NOW, cena, akce?)] -> řádky historie vzestupně."""
    return [PricePoint(NOW - timedelta(days=days), Decimal(price), promo) for days, price, promo in points]


GOLDEN_HISTORY = _days((45, "1590", False), (28, "1470", False), (20, "1190", False), (5, "1990", False))
END_OF_OCTOBER = datetime(2026, 10, 31, 23, 0, tzinfo=timezone.utc)      # 1. 11. 00:00 v Praze -> platí do 31. 10.
AFTER_LOCAL_MIDNIGHT = datetime(2026, 6, 30, 22, 30, tzinfo=timezone.utc)  # 1. 7. 00:30 v Praze (UTC je ještě 30. 6.)


def _compliance_case(template, product, price, **extra) -> dict:
    return dict(template=template, product=product, price=price, rules=RULES, palettes=ALL_PALETTES,
                sale=price[1] is not None, **extra)


CASES.update({
    "c_unit_price_package": _compliance_case(
        C_BASIC, _product("Máslo 250 g", package_quantity=Decimal("250"), package_unit="g"), ("59.90", None)),
    "c_unit_price_per_100g": _compliance_case(
        C_BASIC, _product("Pepř černý mletý 20 g", category="Koření", package_quantity=Decimal("20"), package_unit="g"),
        ("24.90", None)),
    "c_unit_price_missing_data": _compliance_case(C_BASIC, _product("Jogurt bílý"), ("14.90", None)),
    "c_produce_weighed_with_origin": _compliance_case(
        C_BASIC, _product("Jablka červená", ean=None, category="ovoce", package_unit="kg", price_per_unit=True,
                          country_of_origin="Česká republika", quality_class="I.", variety="Jonagold"), ("39.90", None)),
    "c_produce_missing_origin": _compliance_case(
        C_BASIC, _product("Mrkev", ean=None, category="zelenina", package_unit="kg", price_per_unit=True), ("19.90", None)),
    "c_discount_with_reference": _compliance_case(
        C_PROMO, _product("Kávovar pákový", package_quantity=Decimal("1"), package_unit="ks"), ("1990.00", "990.00"),
        history=GOLDEN_HISTORY, starts_at=NOW - timedelta(hours=2), ends_at=END_OF_OCTOBER),
    "c_discount_unprovable": _compliance_case(
        C_PROMO, _product("Prací gel 2 l", package_quantity=Decimal("2"), package_unit="l"), ("199.90", "149.90"),
        history=_days((6, "199.90", False)), starts_at=NOW - timedelta(hours=2), ends_at=END_OF_OCTOBER),
    "c_discount_progressive": _compliance_case(
        C_PROMO, _product("Čokoláda hořká 100 g", package_quantity=Decimal("100"), package_unit="g"), ("49.90", "29.90"),
        history=_days((60, "49.90", False), (10, "39.90", True), (4, "34.90", True)),
        starts_at=NOW - timedelta(hours=2), ends_at=AFTER_LOCAL_MIDNIGHT + timedelta(days=365)),
    "c_discount_new_product": _compliance_case(
        C_PROMO, _product("Limonáda bezová 0,5 l", package_quantity=Decimal("0.5"), package_unit="l",
                          listed_at=NOW - timedelta(days=12)), ("34.90", "24.90"),
        history=_days((12, "34.90", False), (7, "31.90", False)), starts_at=NOW - timedelta(hours=2)),
    "c_discount_perishable": _compliance_case(
        C_PROMO, _product("Chléb konzumní 500 g", category="pečivo", package_quantity=Decimal("500"), package_unit="g"),
        ("39.90", "29.90"), starts_at=NOW - timedelta(hours=2), ends_at=END_OF_OCTOBER),
    "c_promo_end_after_local_midnight": _compliance_case(
        C_PROMO, _product("Sýr eidam 100 g", package_quantity=Decimal("100"), package_unit="g"), ("29.90", "24.90"),
        history=_days((60, "29.90", False)), starts_at=NOW - timedelta(hours=2), ends_at=AFTER_LOCAL_MIDNIGHT),
    "text_without_width_ellipsis": dict(template=_template(22, NO_WIDTH), product=_product(LONG_NAME),
                                        price=("49.90", None), palettes=ALL_PALETTES),
    "text_without_width_wrap": dict(template=_template(23, NO_WIDTH_WRAP), product=_product(LONG_NAME),
                                    price=("49.90", None), palettes=ALL_PALETTES),
})


# --- 8A-2B-11BP: čitelnost zákonných údajů — legacy 296×128 a testovací model 400×300 (120 dpi) ------------------
MODEL_400 = (400, 300, 120)


def _big(binding, x, y, width, size, **extra) -> dict:
    return _text(binding, x, y, width, size, **extra)


PROMO_400 = [
    _big("PRODUCT_NAME", 12, 10, 376, 22),
    {**_big(None, 12, 60, 140, 34, visible="promotion.exists"), "static_text": "AKCE"},
    _big("DISCOUNT_PERCENT", 12, 106, 140, 30, visible="discount.exists", price_format="cs"),
    _big("PRICE", 150, 56, 238, 52, alignment="right", price_format="cs"),
    _big("LEGAL_UNIT_PRICE", 150, 134, 238, 14, alignment="right"),
    {**_big("LEGAL_REFERENCE_PRICE_30D", 12, 172, 376, 12), "prefix": "Nejnižší cena za 30 dní před slevou: ",
     "prefix_short": "Nejnižší cena 30 dní: "},
    {**_big("LEGAL_COUNTRY_OF_ORIGIN", 12, 200, 220, 13), "prefix": "Původ: "},
    _big("EAN", 12, 272, 200, 12, visible="ean.exists"),
    _big("PROMOTION_DATE", 250, 272, 138, 12, alignment="right", visible="promotion.exists"),
]
NARROW_UNIT = [NAME, _text("PRICE", 6, 40, 284, 36, price_format="cs"),
               _text("LEGAL_UNIT_PRICE", 6, 96, 40, 11), _text("LEGAL_COUNTRY_OF_ORIGIN", 60, 96, 230, 8)]
_GOLDEN_PRODUCT = dict(package_quantity=Decimal("1"), package_unit="ks")


def _legibility_case(template, product, price, rules, **extra) -> dict:
    return dict(template=template, product=product, price=price, rules=rules, palettes=ALL_PALETTES,
                sale=price[1] is not None, history=GOLDEN_HISTORY, starts_at=NOW - timedelta(hours=2), **extra)


CASES.update({
    # Plné znění se na 296×128 v minimálním písmu nevejde -> sleva se neoznamuje (jen cena) + výjimka.
    "l_full_wording_too_small_legacy": _legibility_case(
        C_PROMO, _product("Kávovar pákový", **_GOLDEN_PRODUCT), ("1990.00", "990.00"), RULES_FULL, ends_at=END_OF_OCTOBER),
    # Totéž na větším modelu: plné znění se vejde písmem nad minimem.
    "l_full_wording_model_400x300": _legibility_case(
        _template(30, PROMO_400), _product("Kávovar pákový", **_GOLDEN_PRODUCT), ("1990.00", "990.00"), RULES_FULL,
        ends_at=END_OF_OCTOBER, model=MODEL_400),
    "l_short_wording_model_400x300": _legibility_case(
        _template(30, PROMO_400), _product("Kávovar pákový", **_GOLDEN_PRODUCT), ("1990.00", "990.00"), RULES,
        ends_at=END_OF_OCTOBER, model=MODEL_400),
    # Povinné údaje se zobrazí vždy; když se v minimu nevejdou (úzký prvek, písmo šablony pod minimem), výjimka.
    "l_required_info_too_small_legacy": dict(
        template=_template(31, NARROW_UNIT), palettes=ALL_PALETTES, rules=RULES, price=("39.90", None),
        product=_product("Jablka červená", ean=None, category="ovoce", package_unit="kg", price_per_unit=True,
                         country_of_origin="Česká republika", quality_class="I.", variety="Jonagold")),
})


def pairs() -> list[tuple[str, str]]:
    return [(name, palette) for name, case in CASES.items() for palette in case.get("palettes", PALETTES)]


def compliance_for(case: dict, pricing: EffectivePricing):
    """Zákonné náležitosti případu PRODUKČNÍ pricing funkcí (price_compliance.evaluate); None = případ je nemá."""
    if "rules" not in case:
        return None
    history = PriceHistory(tuple(case["history"]), case["history"][0].valid_from) if case.get("history") else None
    return price_compliance.evaluate(case["product"], pricing, case["rules"], history=history, now=NOW)


def profile_for(case: dict, palette: str) -> RenderProfile:
    if case.get("model"):
        # Zařízení S modelem z katalogu DeviceModel (testovací model 400×300, 120 dpi): profil z modelu.
        width, height, dpi = case["model"]
        return profile_of_model(SimpleNamespace(display_width=width, display_height=height, dpi=dpi, render_format="PNG",
                                                color_palette=list(MODEL_PALETTES[palette]), capabilities={}))
    if case.get("legacy"):
        # Zařízení bez DeviceModel: profil z jeho vlastních rozměrů a barev (dnešní zdroj).
        colors = ["black", "white"] + (["red"] if palette == "BWR" else [])
        return legacy_profile(SimpleNamespace(display_width=WIDTH, display_height=HEIGHT, display_colors=colors))
    return RenderProfile(width=WIDTH, height=HEIGHT, palette=palette)


def build(name: str, palette: str) -> RenderInput:
    case = CASES[name]
    background = SALE_BACKGROUND[palette] if case.get("sale") else "WHITE"
    base, effective = case["price"]
    pricing = _pricing(base, effective, ends_at=case.get("ends_at"), background=background, starts_at=case.get("starts_at"))
    render_input, _snapshot = build_render_input(
        case["template"], case["product"], pricing, profile=profile_for(case, palette), background=background,
        legal=case.get("legal"), compliance=compliance_for(case, pricing), rules=case.get("rules"),
    )
    return render_input


def texts(render_input: RenderInput) -> list[str]:
    return [element.text for element in render_input.elements if element.text]


def load_manifest() -> dict:
    return json.loads(MANIFEST.read_text(encoding="utf-8")) if MANIFEST.exists() else {}


def panel_pixels_sha256(png: bytes) -> str:
    """Otisk panelu nezávislý na PNG kodéru (ticket Pillow 13): mode + rozměry + paleta (getpalette) + indexy pixelů.
    Bajty PNG (panel_sha256) se mezi verzemi Pillow liší kompresí (filtry řádků), obsah panelu ne."""
    with Image.open(io.BytesIO(png)) as image:
        image.load()
        digest = hashlib.sha256(b"esl-panel-pixels/v1\0%s\0%dx%d\0" % (image.mode.encode(), *image.size))
        digest.update(bytes(image.getpalette() or ()))
        digest.update(b"\0")
        digest.update(image.tobytes())
    return digest.hexdigest()


def rgb_pixels(image: Image.Image) -> list[tuple[int, int, int]]:
    """Pixely jako RGB n-tice po řádcích (místo deprecated Image.getdata)."""
    data = image.convert("RGB").tobytes()
    return [tuple(data[i:i + 3]) for i in range(0, len(data), 3)]


def golden_path(name: str, palette: str) -> Path:
    return GOLDEN_DIR / f"{name}__{palette}.png"


def write_diff(name: str, palette: str, expected: bytes | None, actual: bytes) -> Path:
    """Rozdílový obrázek při neshodě: očekávaný | skutečný | rozdíl (lišící se pixely červeně)."""
    DIFF_DIR.mkdir(parents=True, exist_ok=True)
    got = Image.open(io.BytesIO(actual)).convert("RGB")
    want = Image.open(io.BytesIO(expected)).convert("RGB") if expected else Image.new("RGB", got.size, (128, 128, 128))
    if want.size != got.size:
        want = want.resize(got.size)
    diff = Image.new("RGB", got.size, (255, 255, 255))
    want_px, got_px, diff_px = want.load(), got.load(), diff.load()
    changed = 0
    for y in range(got.height):
        for x in range(got.width):
            if want_px[x, y] != got_px[x, y]:
                diff_px[x, y] = (255, 0, 0)
                changed += 1
    sheet = Image.new("RGB", (got.width * 3 + 8, got.height), (64, 64, 64))
    for index, image in enumerate((want, got, diff)):
        sheet.paste(image, (index * (got.width + 4), 0))
    path = DIFF_DIR / f"{name}__{palette}__diff_{changed}px.png"
    sheet.save(path, format="PNG")
    return path
