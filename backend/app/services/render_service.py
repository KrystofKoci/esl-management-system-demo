"""
Rendering vrstva (spec bod 15). Vstup: produkt + verze šablony + volitelně promoce.
Výstup: PNG bitmapa + JSON snapshot dat, ze kterých render vznikl.

Tato vrstva je zcela oddělená od ESL komunikace — nikdy sama nevolá adapter.

PROMO-3A3A: `render_template` teď umí DVĚ nezávislé cesty:

  1. LEGACY: `promotion` (ORM `Promotion` nebo None) — beze změny chování,
     beze změny snapshotu. Nic z toho, co používá `process_job_item`, se
     v této fázi nemění (`pricing=None`).
  2. KANONICKÁ: `pricing` (`EffectivePricing` z `app.services.pricing_service`)
     — cena/sleva/pozadí/viditelnost/rendered_data snapshot se odvozují
     VÝHRADNĚ z tohoto jednoho objektu. Žádný druhý resolver promoce/kampaně
     se tady nevolá.

AS-IS (8A-0): `process_job_item` dodává kanonické `pricing` (z
`esl_update_service.resolve_render_decision`, PROMO-3A3B/3A4B). Legacy cesta
`promotion=` zůstává jen kvůli zpětné kompatibilitě volajících/testů.
"""
import hashlib
import json
import base64
from decimal import Decimal, InvalidOperation, ROUND_DOWN
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from zoneinfo import ZoneInfo

from app.core.config import settings
from app.models.campaign import CampaignBackground
from app.models.product import Product, Promotion
from app.models.esl import ESLTemplateVersion
from app.render.canonical import DEFAULT_FONT_SIZE, draw_elements, encode_png, fits_at
from app.render.formatting import NBSP, format_price_cs
from app.render.model import RenderElement, RenderInput, RenderProfile, normalize_price
from app.services.price_compliance import (
    ISSUE_LABEL_TOO_SMALL_REQUIRED, WORDING_SHORT, LabelCompliance, TenantRules, zone,
)
from app.services.pricing_service import EffectivePricing

# Centralizovaná paleta (bod 5): jen tři podporovaná sémantická pozadí, žádná
# libovolná RGB konfigurace. Čisté primární barvy — stabilní a snadno ověřitelné
# v pixelových testech (žádný "skoro žlutý" odstín, který by test musel tolerovat).
_BACKGROUND_RGB = {
    CampaignBackground.WHITE.value: (255, 255, 255),
    CampaignBackground.YELLOW.value: (255, 255, 0),
    CampaignBackground.RED.value: (255, 0, 0),
}

# Kontrast textu (bod 6): černá na bílé/žluté, bílá na červené.
_TEXT_RGB_FOR_BACKGROUND = {
    CampaignBackground.WHITE.value: (0, 0, 0),
    CampaignBackground.YELLOW.value: (0, 0, 0),
    CampaignBackground.RED.value: (255, 255, 255),
}

# display_options (bod 8): jen bezpečné on/off přepínače pro existující vázané
# elementy — NIKDY souřadnice/font/binding. Element se pozná podle `data_binding`
# (u EAN popisku, který binding nemá, i podle `visibility_condition`), aby
# `show_ean=false` schoval jak popisek "EAN", tak samotnou hodnotu.
_DISPLAY_OPTION_MATCHERS = {
    "show_original_price": lambda el: el.get("data_binding") == "ORIGINAL_PRICE",
    "show_discount": lambda el: el.get("data_binding") == "DISCOUNT_PERCENT",
    "show_ean": lambda el: el.get("data_binding") == "EAN" or el.get("visibility_condition") in ("ean.exists", "ean_exists"),
    "show_validity": lambda el: el.get("data_binding") in ("PROMOTION_DATE", "Promotion.endDate"),
}


# 8A-2B-11B: data na cenovce jsou v ČASOVÉM PÁSMU TENANTU (ne v UTC). Konec akce je okamžik, od kterého už cena
# neplatí (ends_at vyjma): na cenovce je proto POSLEDNÍ DEN platnosti — akce končící o půlnoci platí „do“ předchozího dne.
_MICROSECOND = timedelta(microseconds=1)


@lru_cache(maxsize=8)
def _zone(name: str) -> ZoneInfo:
    return zone(name)


def _tz(tz: ZoneInfo | None) -> ZoneInfo:
    return tz if tz is not None else _zone(settings.TENANT_TIMEZONE)


def format_end_date(ends_at: datetime, tz: ZoneInfo | None = None) -> str:
    """Poslední den platnosti akce v čase tenantu (dd.mm.rrrr)."""
    return (ends_at - _MICROSECOND).astimezone(_tz(tz)).strftime("%d.%m.%Y")


def format_today(tz: ZoneInfo | None = None, now: datetime | None = None) -> str:
    return (now or datetime.now(timezone.utc)).astimezone(_tz(tz)).strftime("%d.%m.%Y")


def _discount(product: Product, promotion: Promotion | None) -> tuple[Decimal, Decimal] | None:
    """
    (původní cena, promo cena), POKUD promoce cenu skutečně snižuje; jinak None.

    Původní cena = `Product.base_price` — stejný základ, ze kterého `PRICE` /
    `_resolve_target_price` počítají cenu bez promoce. None se vrací pro: žádnou
    promoci, neplatnou/nulovou původní cenu a promo cenu >= původní (žádná sleva,
    nebo chybná data) — takové případy se nesmí prezentovat jako sleva.
    """
    if promotion is None:
        return None
    try:
        base = Decimal(str(product.base_price))
        promo = Decimal(str(promotion.promo_price))
    except (InvalidOperation, TypeError):
        return None
    if base <= 0 or promo < 0 or promo >= base:
        return None
    return base, promo


def _discount_percent(base: Decimal, promo: Decimal) -> int:
    # ROUND_DOWN: zákazníkovi nikdy nezobrazíme vyšší slevu, než jaká skutečně je.
    return int(((base - promo) / base * 100).to_integral_value(rounding=ROUND_DOWN))


def _resolve_binding(element: dict, product: Product, promotion: Promotion | None) -> str:
    binding = element.get("data_binding")
    if element.get("static_text"):
        return element["static_text"]
    if binding in ("Product.name", "PRODUCT_NAME", "name"):
        return product.name
    if binding in ("Product.ean", "EAN", "ean"):
        return (product.ean or "").strip()
    if binding == "ORIGINAL_PRICE":
        discount = _discount(product, promotion)
        return f"{discount[0]:.2f} {product.currency}" if discount else ""
    if binding == "DISCOUNT_PERCENT":
        discount = _discount(product, promotion)
        percent = _discount_percent(*discount) if discount else 0
        return f"-{percent} %" if percent > 0 else ""
    if binding in ("Product.currentPrice", "PRICE", "base_price"):
        if promotion:
            return f"{promotion.promo_price:.2f} {product.currency}"
        return f"{product.base_price:.2f} {product.currency}"
    if binding in ("Product.unitPrice", "UNIT_PRICE") and product.unit_price:
        return f"{product.unit_price:.2f} {product.currency}/{product.unit_price_unit or ''}"
    if binding in ("Product.promotion.price", "PROMOTION_PRICE") and promotion:
        return f"{promotion.promo_price:.2f} {product.currency}"
    if binding in ("Promotion.endDate", "PROMOTION_DATE") and promotion:
        return format_end_date(promotion.ends_at)
    if binding == "DATE":
        return format_today()
    return ""


def _element_visible(element: dict, product: Product, promotion: Promotion | None) -> bool:
    condition = element.get("visibility_condition")
    if not condition:
        return True
    if condition in ("promotion.exists", "promotion_exists"):
        return promotion is not None
    if condition in ("unit_price.exists", "unit_price_exists"):
        return product.unit_price is not None
    if condition in ("image.exists", "image_exists"):
        return bool(product.image_url)
    if condition in ("ean.exists", "ean_exists"):
        return bool((product.ean or "").strip())
    if condition in ("discount.exists", "discount_exists"):
        return _discount(product, promotion) is not None
    return True


# --- KANONICKÁ (EffectivePricing) cesta -------------------------------------------------
#
# Záměrně SAMOSTATNÉ funkce, ne refaktor `_resolve_binding`/`_element_visible` na
# sdílený "render context": obě výše jsou přímo unit-testované (test_render_service_
# bindings.py, test_render_promo_bindings.py) se svým dnešním podpisem
# `(element, product, promotion)` — jejich chování/signatura se v této fázi NESMÍ
# změnit ani o jednotku. Cena/sleva/viditelnost tu proto vychází výhradně
# z `EffectivePricing` (bod "Do not independently recompute or re-resolve campaign
# selection") a nikdy z `Promotion` ORM objektu.

def _resolve_binding_effective(element: dict, product: Product, pricing: EffectivePricing,
                               tz: ZoneInfo | None = None) -> str:
    binding = element.get("data_binding")
    if element.get("static_text"):
        return element["static_text"]
    if binding in ("Product.name", "PRODUCT_NAME", "name"):
        return product.name
    if binding in ("Product.ean", "EAN", "ean"):
        return (product.ean or "").strip()
    if binding == "ORIGINAL_PRICE":
        # Bod 3: viditelné jen při aktivní promo/kampani, hodnota vždy base_price
        # (na rozdíl od legacy `_discount()` tu není podmínka na kladné procento).
        return f"{pricing.base_price:.2f} {product.currency}" if pricing.promo_active else ""
    if binding == "DISCOUNT_PERCENT":
        percent = pricing.discount_percent
        return f"-{percent} %" if percent > 0 else ""
    if binding in ("Product.currentPrice", "PRICE", "base_price"):
        return f"{pricing.effective_price:.2f} {product.currency}"
    if binding in ("Product.unitPrice", "UNIT_PRICE") and pricing.unit_price_effective:
        return f"{pricing.unit_price_effective:.2f} {product.currency}/{product.unit_price_unit or ''}"
    if binding in ("Product.promotion.price", "PROMOTION_PRICE") and pricing.promo_active:
        return f"{pricing.effective_price:.2f} {product.currency}"
    if binding in ("Promotion.endDate", "PROMOTION_DATE") and pricing.promo_active and pricing.ends_at:
        return format_end_date(pricing.ends_at, tz)
    if binding == "DATE":
        return format_today(tz)
    return ""


def _display_options_allow(element: dict, display_options: dict) -> bool:
    """False jen když je klíč explicitně `false` A element na něj mapuje (bod 8).
    Chybějící klíč nebo `true` nikdy nic nepotlačí — normální viditelnost šablony
    zůstává zachována."""
    for key, matches in _DISPLAY_OPTION_MATCHERS.items():
        if display_options.get(key) is False and matches(element):
            return False
    return True


def _element_visible_effective(element: dict, product: Product, pricing: EffectivePricing) -> bool:
    condition = element.get("visibility_condition")
    if not condition:
        visible = True
    elif condition in ("promotion.exists", "promotion_exists"):
        visible = pricing.promo_active
    elif condition in ("unit_price.exists", "unit_price_exists"):
        visible = pricing.unit_price_effective is not None
    elif condition in ("image.exists", "image_exists"):
        visible = bool(product.image_url)
    elif condition in ("ean.exists", "ean_exists"):
        visible = bool((product.ean or "").strip())
    elif condition in ("discount.exists", "discount_exists"):
        # Bod 4: na rozdíl od legacy (cena skutečně nižší) je tu podmínka na
        # kladné zaokrouhlené procento — konzistentní s tím, co se fakticky vykreslí.
        visible = pricing.promo_active and pricing.discount_percent > 0
    else:
        visible = True
    if not visible:
        return False
    return _display_options_allow(element, pricing.display_options)


_GRAPHIC_TYPES = ("IMAGE", "QR", "BARCODE")


def _font_size(element: dict) -> int:
    try:
        return int(element.get("size") or DEFAULT_FONT_SIZE)
    except (TypeError, ValueError):
        return DEFAULT_FONT_SIZE


def _render_element(element: dict, text: str) -> RenderElement:
    """Prvek šablony + už vyřešený text -> prvek pro kreslení (app/render/canonical.py, 8A-2B-10).
    Grafické prvky (IMAGE / QR / BARCODE) jsou v MVP zástupný rámeček."""
    kind = element.get("type")
    if kind in _GRAPHIC_TYPES:
        return RenderElement(kind="BOX", x=element["x"], y=element["y"], width=element["width"],
                             height=element["height"], source_type=kind)
    if not text:
        # Prázdný text se nekreslí; souřadnice se proto nevyžadují (stejně jako před 2B-10).
        return RenderElement(kind="TEXT", x=element.get("x") or 0, y=element.get("y") or 0, source_type=kind)
    alignment = element.get("alignment")
    return RenderElement(
        kind="TEXT", x=element["x"], y=element["y"], text=text, width=element.get("width") or None,
        height=element.get("height") or None, size=_font_size(element),
        alignment=alignment if alignment in ("right", "center") else None,
        wrap=True if element.get("wrap") else None, source_type=kind,
    )


def _pricing_snapshot_fields(
    product: Product, pricing: EffectivePricing, template_version: ESLTemplateVersion,
    *, background_requested: str, background_applied: str,
) -> dict:
    """Bod 10: rozšíření rendered_data snapshotu jen na kanonické (pricing) cestě.
    Vše JSON-serializable (UUID/Decimal -> str, datetime -> ISO 8601) — žádné ORM objekty."""
    template_version_id = getattr(template_version, "id", None)
    return {
        "pricing_source": pricing.source,
        "effective_price": str(pricing.effective_price),
        "promo_active": pricing.promo_active,
        "campaign_id": str(pricing.campaign_id) if pricing.campaign_id else None,
        "campaign_item_id": str(pricing.campaign_item_id) if pricing.campaign_item_id else None,
        "promotion_id": str(pricing.promotion_id) if pricing.promotion_id else None,
        "starts_at": pricing.starts_at.isoformat() if pricing.starts_at else None,
        "ends_at": pricing.ends_at.isoformat() if pricing.ends_at else None,
        "background_requested": background_requested,
        "background_applied": background_applied,
        "discount_percent": pricing.discount_percent,
        "unit_price_effective": str(pricing.unit_price_effective) if pricing.unit_price_effective is not None else None,
        "template_version_id": str(template_version_id) if template_version_id else None,
        "display_options": dict(pricing.display_options),
    }


def render_template(
    template_version: ESLTemplateVersion,
    product: Product,
    promotion: Promotion | None,
    width: int,
    height: int,
    *,
    pricing: EffectivePricing | None = None,
    background_override: str | None = None,
) -> tuple[bytes, dict]:
    """Vrátí (png_bytes, rendered_data_snapshot).

    `pricing=None` (výchozí): LEGACY cesta — chování i snapshot beze změny,
    `promotion` se použije přesně jako dřív. Nic tu se pro dnešní
    `process_job_item` volání nemění.

    `pricing=<EffectivePricing>`: KANONICKÁ cesta (3A3A) — `promotion` se
    IGNORUJE, vše se odvodí z `pricing`. `background_override` (bod 7) dovoluje
    volajícímu dodat už vyřešené pozadí (např. downgrade YELLOW/RED -> WHITE
    podle schopností konkrétního zařízení) — renderer sám ESLDevice nikdy
    nedotazuje ani nic tiše nedegraduje.
    """
    use_pricing = pricing is not None
    if use_pricing:
        background = background_override or pricing.background
        snapshot = _canonical_snapshot(product, pricing, template_version, background)
    else:
        background = CampaignBackground.WHITE.value
        snapshot = {
            "product_id": str(product.id),
            "product_name": product.name,
            "base_price": float(product.base_price),
            "promotion_id": str(promotion.id) if promotion else None,
            "rendered_at": datetime.now(timezone.utc).isoformat(),
            "elements": [],
        }

    drawn = []
    for element in template_version.elements:
        if use_pricing:
            visible = _element_visible_effective(element, product, pricing)
            text = _resolve_binding_effective(element, product, pricing)
        else:
            visible = _element_visible(element, product, promotion)
            text = _resolve_binding(element, product, promotion)
        if not visible:
            continue
        drawn.append(_render_element(element, text))
        snapshot["elements"].append({"type": element.get("type"), "text": text})

    return encode_png(draw_elements(width, height, background, drawn)), snapshot


def _canonical_snapshot(product: Product, pricing: EffectivePricing, template_version: ESLTemplateVersion,
                        background: str) -> dict:
    return {
        "product_id": str(product.id),
        "product_name": product.name,
        "base_price": str(pricing.base_price),
        "promotion_id": str(pricing.promotion_id) if pricing.promotion_id else None,
        "rendered_at": datetime.now(timezone.utc).isoformat(),
        "elements": [],
        **_pricing_snapshot_fields(
            product, pricing, template_version,
            background_requested=pricing.background, background_applied=background,
        ),
    }


# --- 8A-2B-10: RenderInput (vstup render pipeline) ------------------------------------------------------
#
# Zákonná pole (doplněk 2B-10) si šablona zobrazí vazbami LEGAL_*. Hodnoty dodává volající — od 8A-2B-11B
# pricing vrstva jako `LabelCompliance` (jen pro tenant se zapnutými náležitostmi); tady se jen ZAPISUJÍ —
# žádné cenové pravidlo se v rendereru nepočítá. Bez `compliance` se nic z toho nezobrazuje a obraz se nemění.
# Prvek s vazbou LEGAL_* smí mít `prefix` / `suffix` (např. "Nejnižší cena za 30 dní před slevou: "); použijí se
# jen když má pole hodnotu.
MINUS = chr(0x2212)
LEGAL_FIELDS = ("unit_price", "unit_price_unit", "reference_price_30d", "discount_pct", "country_of_origin",
                "quality_class", "variety", "allergens")
LEGAL_BINDINGS = frozenset({
    "LEGAL_UNIT_PRICE", "LEGAL_REFERENCE_PRICE_30D", "LEGAL_DISCOUNT_PCT", "LEGAL_COUNTRY_OF_ORIGIN",
    "LEGAL_QUALITY_CLASS", "LEGAL_VARIETY", "LEGAL_ALLERGENS",
})
# 8A-2B-11B: cena před slevou u zboží, kde se referenční (30denní) cena neuvádí (rychle se kazící zboží). Není to
# pole RenderInput — text prvku; hodnotu dodává pricing vrstva (LabelCompliance), bez ní je prvek prázdný.
PRIOR_PRICE_BINDING = "LEGAL_PRIOR_PRICE"
# 8A-2B-11BP (ADR 8A-2B-11BP/3): zákonné údaje, u kterých se hlídá nejmenší písmo. Oznámení slevy, které se čitelně
# nevejde, se NEOZNAMUJE; povinné údaje se zobrazí vždy a zařízení dostane výjimku.
DISCOUNT_BINDINGS = frozenset({"LEGAL_REFERENCE_PRICE_30D", "LEGAL_DISCOUNT_PCT", PRIOR_PRICE_BINDING, "DISCOUNT_PERCENT",
                               "ORIGINAL_PRICE"})
REQUIRED_BINDINGS = frozenset({"LEGAL_UNIT_PRICE", "LEGAL_COUNTRY_OF_ORIGIN", "LEGAL_QUALITY_CLASS", "LEGAL_VARIETY"})


def _prefix(element: dict, wording: str | None) -> str:
    """Úvodní text zákonného údaje: kratší znění (`prefix_short`), když ho tenant zvolil a šablona ho má."""
    if wording == WORDING_SHORT and element.get("prefix_short"):
        return element["prefix_short"]
    return element.get("prefix") or ""
_PRICE_BINDINGS = ("Product.currentPrice", "PRICE", "base_price")


def _legal_text(binding: str, legal: dict, currency: str) -> str:
    if binding == "LEGAL_UNIT_PRICE":
        if legal.get("unit_price") is None or not legal.get("unit_price_unit"):
            return ""
        return f"{format_price_cs(legal['unit_price'], currency)}/{legal['unit_price_unit']}"
    if binding == "LEGAL_REFERENCE_PRICE_30D":
        value = legal.get("reference_price_30d")
        return format_price_cs(value, currency) if value is not None else ""
    if binding == "LEGAL_DISCOUNT_PCT":
        value = legal.get("discount_pct")
        return f"{MINUS}{int(value)}{NBSP}%" if value is not None else ""
    if binding == "LEGAL_ALLERGENS":
        return ", ".join(str(a) for a in (legal.get("allergens") or ()))
    value = legal.get({"LEGAL_COUNTRY_OF_ORIGIN": "country_of_origin", "LEGAL_QUALITY_CLASS": "quality_class",
                       "LEGAL_VARIETY": "variety"}[binding])
    return str(value) if value else ""


def _price_text_cs(binding, product: Product, pricing: EffectivePricing) -> str | None:
    """Český zápis ceny pro prvek s `"price_format": "cs"`; None = vazba není cena (platí běžný text)."""
    if binding in _PRICE_BINDINGS:
        return format_price_cs(pricing.effective_price, product.currency)
    if binding == "ORIGINAL_PRICE":
        return format_price_cs(pricing.base_price, product.currency) if pricing.promo_active else ""
    if binding in ("Product.promotion.price", "PROMOTION_PRICE"):
        return format_price_cs(pricing.effective_price, product.currency) if pricing.promo_active else ""
    if binding in ("Product.unitPrice", "UNIT_PRICE"):
        if not pricing.unit_price_effective:
            return ""
        return f"{format_price_cs(pricing.unit_price_effective, product.currency)}/{product.unit_price_unit or ''}"
    return None


def _element_text(element: dict, product: Product, pricing: EffectivePricing, legal: dict,
                  compliance: LabelCompliance | None = None, tz: ZoneInfo | None = None,
                  wording: str | None = None) -> tuple[bool, str]:
    binding = element.get("data_binding")
    static = bool(element.get("static_text"))
    if binding == PRIOR_PRICE_BINDING and not static:
        prior = None
        if compliance is not None and compliance.announce_discount and compliance.reference_price_30d is None:
            prior = compliance.original_price
        text = format_price_cs(prior, product.currency) if prior is not None else ""
        if text:
            text = f"{_prefix(element, wording)}{text}{element.get('suffix') or ''}"
        return bool(text), text
    if binding in LEGAL_BINDINGS and not static:
        text = _legal_text(binding, legal, product.currency)
        if text:
            text = f"{_prefix(element, wording)}{text}{element.get('suffix') or ''}"
        return bool(text), text
    visible = _element_visible_effective(element, product, pricing)
    text = _resolve_binding_effective(element, product, pricing, tz)
    cs = element.get("price_format") == "cs"
    if visible and cs and not static:
        formatted = _price_text_cs(binding, product, pricing)
        if formatted is not None:
            text = formatted
    if compliance is not None:
        # 8A-2B-11B: se zapnutými náležitostmi smí cenovka cenu prezentovat jako slevu JEN když je sleva doložená.
        # Přeškrtnutá cena = referenční cena, procento = procento z ní; jinak se obojí vynechá (zůstane jen cena).
        percent = compliance.shown_discount_pct if compliance.announce_discount else None
        if element.get("visibility_condition") in ("discount.exists", "discount_exists"):
            visible = bool(percent) and _display_options_allow(element, pricing.display_options)
        if not static and binding == "ORIGINAL_PRICE":
            original = compliance.original_price if compliance.announce_discount else None
            if original is None:
                text = ""
            else:
                text = format_price_cs(original, product.currency) if cs else f"{original:.2f} {product.currency}"
        elif not static and binding == "DISCOUNT_PERCENT":
            if not percent:
                text = ""
            else:
                text = f"{MINUS}{percent}{NBSP}%" if cs else f"-{percent} %"
    return visible, text


def _too_small(placed: list, bindings: frozenset, min_px: int, canvas_width: int) -> bool:
    """Je mezi zobrazenými prvky s danými vazbami text, který se písmem aspoň `min_px` nevejde do svého místa?"""
    for element, text in placed:
        if text and not element.get("static_text") and element.get("data_binding") in bindings:
            width = element.get("width") or max(0, canvas_width - (element.get("x") or 0))
            if not fits_at(text, _font_size(element), width, min_px):
                return True
    return False


def _legal_values(legal: dict) -> dict:
    unknown = set(legal) - set(LEGAL_FIELDS)
    if unknown:
        raise ValueError(f"Neznámá zákonná pole: {sorted(unknown)}")
    values = {name: legal.get(name) for name in LEGAL_FIELDS if legal.get(name) is not None}
    for name in ("unit_price", "reference_price_30d"):
        if name in values:
            values[name] = normalize_price(values[name])
    if "discount_pct" in values:
        values["discount_pct"] = int(values["discount_pct"])
    if "allergens" in values:
        values["allergens"] = tuple(str(a) for a in values["allergens"])
    return values


def build_render_input(
    template_version: ESLTemplateVersion, product: Product, pricing: EffectivePricing, *,
    profile: RenderProfile, background: str | None = None, legal: dict | None = None,
    compliance: LabelCompliance | None = None, tz: ZoneInfo | None = None, rules: TenantRules | None = None,
) -> tuple[RenderInput, dict]:
    """
    8A-2B-10: (RenderInput, rendered_data snapshot) pro kanonickou cestu — JEDINÉ místo, kde z vyřešené
    ceny, produktu a šablony vzniká vstup render pipeline. Nic nekreslí a nesahá do DB.

    Do vstupu jdou jen prvky, které šablona skutečně zobrazí (viditelné, s vyřešeným textem): změna pole
    produktu, které šablona nepoužívá, render_key nezmění. Chybějící / nulová cena = RenderError
    (PRICE_MISSING); chybějící verze šablony = RenderError (TEMPLATE_VERSION_MISSING).

    8A-2B-11B: `compliance` = hotové zákonné náležitosti z pricing vrstvy (None = tenant je nemá zapnuté: vstup i
    obraz jsou stejné jako dřív). `tz` = časové pásmo tenantu pro data na cenovce (None = výchozí TENANT_TIMEZONE).
    """
    if compliance is not None:
        if legal:
            raise ValueError("build_render_input: zadejte buď legal, nebo compliance")
        legal = compliance.legal()
    legal = _legal_values(legal or {})
    background = background or pricing.background
    price = normalize_price(pricing.effective_price)
    snapshot = _canonical_snapshot(product, pricing, template_version, background)
    if rules is not None and tz is None:
        tz = rules.tz
    wording = rules.reference_wording if rules is not None else None

    def layout(current: LabelCompliance | None, values: dict) -> list[tuple[dict, str]]:
        out = []
        for element in template_version.elements:
            visible, text = _element_text(element, product, pricing, values, current, tz, wording)
            if visible:
                out.append((element, text))
        return out

    placed = layout(compliance, legal)
    if compliance is not None:
        # 8A-2B-11BP: čitelnost zákonných údajů. Minimum je ve fyzických jednotkách (mm, konfigurace tenantu) a přepočítá
        # se podle dpi profilu zařízení. Renderer jen měří šířku textu; co se neoznámí, určuje pravidlo (ADR /3).
        min_px = rules.min_font_px(profile.dpi) if rules is not None else None
        if min_px is not None:
            if compliance.announce_discount and _too_small(placed, DISCOUNT_BINDINGS, min_px, profile.width):
                compliance = compliance.without_discount()
                placed = layout(compliance, _legal_values(compliance.legal()))
            if _too_small(placed, REQUIRED_BINDINGS, min_px, profile.width):
                compliance = compliance.with_issue(ISSUE_LABEL_TOO_SMALL_REQUIRED)
        legal = _legal_values(compliance.legal())
        snapshot["price_compliance"] = {**compliance.snapshot(), "min_font_px": min_px}
    elements = []
    for element, text in placed:
        elements.append(_render_element(element, text))
        snapshot["elements"].append({"type": element.get("type"), "text": text})
    template_version_id = getattr(template_version, "id", None)
    render_input = RenderInput(
        template_version_id=str(template_version_id) if template_version_id else "",
        elements=tuple(elements), profile=profile, price=price, currency=product.currency or "",
        background=background, **legal,
    )
    return render_input, snapshot


def _json_default(value):
    if isinstance(value, Decimal):
        return str(value)
    raise TypeError(f"build_render_fingerprint: neserializovatelná hodnota {value!r}")


def build_render_fingerprint(
    *,
    product_id,
    pricing: EffectivePricing,
    template_version_id,
    background_applied: str,
    display_options: dict | None = None,
) -> str:
    """
    Bod 11: čistá deterministická funkce -> SHA-256 hex (64 malých znaků),
    vhodná pro `ESLDevice.applied_fingerprint` (VARCHAR(64)). NEZAPISUJE nic
    do DB — jen počítá hash z explicitních vstupů (žádné ORM objekty, žádný
    skrytý globální stav), takže stejný sémantický vstup vždy dá stejný hash.

    Identita kampaně/promoce (bod 12): `campaign_id` / `campaign_item_id` /
    `promotion_id` se ZÁMĚRNĚ počítají do otisku, i když by dvě různé kampaně
    daly vizuálně identický výsledek. Rozhodnutí: ANO, mají se lišit — pro
    lifecycle/audit potřebujeme umět detekovat přepnutí zdroje efektivní ceny,
    i když cena/pozadí zůstanou stejné.

    Zahrnutá pole: identita produktu, base_price (i mimo aktivní promo — nic
    to nekazí, jen sjednocuje payload), effective_price, unit_price_effective,
    promo_active, pricing_source, campaign/item/promotion identita,
    template_version_id, background_applied, display_options — tedy přesně to,
    co může ovlivnit vykreslený obraz nebo obchodní rozhodnutí o něm.
    Irelevantní věci (pořadí klíčů v dict, identita/adresa objektu v paměti)
    se NEPROJEVÍ: `json.dumps(..., sort_keys=True)` řadí klíče deterministicky
    v celé (i vnořené) struktuře.
    """
    payload = {
        "product_id": str(product_id),
        "pricing_source": pricing.source,
        "promo_active": pricing.promo_active,
        "base_price": pricing.base_price,
        "effective_price": pricing.effective_price,
        "unit_price_effective": pricing.unit_price_effective,
        "campaign_id": str(pricing.campaign_id) if pricing.campaign_id else None,
        "campaign_item_id": str(pricing.campaign_item_id) if pricing.campaign_item_id else None,
        "promotion_id": str(pricing.promotion_id) if pricing.promotion_id else None,
        "template_version_id": str(template_version_id) if template_version_id else None,
        "background_applied": background_applied,
        "display_options": display_options if display_options is not None else dict(pricing.display_options),
    }
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=_json_default)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def image_to_base64(image_bytes: bytes) -> str:
    return base64.b64encode(image_bytes).decode("ascii")
