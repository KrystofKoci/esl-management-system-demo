"""
8A-2B-11B: zákonné náležitosti cenovky — PRAVIDLA (součást pricing vrstvy; renderer dostává jen hotové hodnoty).

Čisté funkce bez databáze a bez hodin: jednotková cena, referenční cena „nejnižší za 30 dní před slevou“ a procento
slevy, údaje u ovoce a zeleniny. Data dodává `pricing_service` (historie ceny) a volající (produkt, konfigurace).
Právní výklad schvaluje právník Demo Retail; zvolené definice jsou v DECISIONS.md (ADR 8A-2B-11B/1–5).

Náležitosti se zapínají NA TENANT (`tenant_price_compliance.enabled`, výchozí false). Vypnuto = žádná z těchto
funkcí se nevolá a cenovka je bajtově stejná jako dřív.

KONFIGURACE TENANTU (`tenant_price_compliance.config`, JSON; kategorie se porovnávají bez ohledu na velikost písmen):
    {"perishable_categories": ["pečivo"],                  rychle se kazící zboží: 30denní pravidlo se nepoužije
     "unit_price": {"required_categories": "*",            "*" (výchozí) = všude, nebo seznam kategorií
                    "exempt_categories": ["tisk"],         jednotková cena se neuvádí ani nevyžaduje
                    "per_100_categories": ["koření"]},     zobrazení za 100 g / 100 ml místo 1 kg / 1 l
     "produce": {"origin_categories": ["ovoce", "zelenina"],
                 "quality_class_categories": ["ovoce"],
                 "variety_categories": ["jablka"]},
     "legibility": {"min_text_height_mm": 2.2,             8A-2B-11BP: nejmenší výška písma zákonných údajů (mm)
                    "default_dpi": 112},                   dpi pro zařízení bez modelu (displej 2,9" 296×128 px)
     "reference_wording": "FULL"}                          FULL = „Nejnižší cena za 30 dní před slevou: X Kč“ (výchozí),
                                                           SHORT = „Nejnižší cena 30 dní: X Kč“
"""
from __future__ import annotations

import math
from dataclasses import dataclass, replace
from datetime import datetime, time, timedelta, timezone
from decimal import ROUND_DOWN, ROUND_HALF_UP, Decimal, InvalidOperation
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

REFERENCE_WINDOW_DAYS = 30
REFERENCE_PLATFORM, REFERENCE_ERP = "PLATFORM", "ERP"

# Výjimky cenovky = bity `esl_devices.price_compliance_issues` (čítače souhrnu prodejny je sčítají).
ISSUE_REFERENCE_MISSING = 1        # chybí podklad pro oznámení slevy
ISSUE_UNIT_PRICE_MISSING = 2       # chybí údaj pro jednotkovou cenu
ISSUE_PRODUCE_INFO_MISSING = 4     # chybí povinný údaj o původu / jakosti
ISSUE_LABEL_TOO_SMALL_DISCOUNT = 8     # 8A-2B-11BP: cenovka příliš malá pro oznámení slevy (sleva se neoznamuje)
ISSUE_LABEL_TOO_SMALL_REQUIRED = 16    # 8A-2B-11BP: cenovka příliš malá pro povinné údaje (jednotková cena, původ)
ISSUES = {
    "REFERENCE_MISSING": ISSUE_REFERENCE_MISSING, "UNIT_PRICE_MISSING": ISSUE_UNIT_PRICE_MISSING,
    "PRODUCE_INFO_MISSING": ISSUE_PRODUCE_INFO_MISSING,
    "LABEL_TOO_SMALL_DISCOUNT": ISSUE_LABEL_TOO_SMALL_DISCOUNT, "LABEL_TOO_SMALL_REQUIRED": ISSUE_LABEL_TOO_SMALL_REQUIRED,
}
ISSUE_LABELS = {
    "REFERENCE_MISSING": "chybí podklad pro oznámení slevy",
    "UNIT_PRICE_MISSING": "chybí údaj pro jednotkovou cenu",
    "PRODUCE_INFO_MISSING": "chybí povinný údaj o původu/jakosti",
    "LABEL_TOO_SMALL_DISCOUNT": "cenovka příliš malá pro oznámení slevy",
    "LABEL_TOO_SMALL_REQUIRED": "cenovka příliš malá pro povinné údaje",
}
# 8A-2B-11BP (ADR 8A-2B-11BP/3): výchozí nejmenší výška písma zákonných údajů. 2,2 mm výšky písma odpovídá u použitého
# fontu střední výšce (x) zhruba 1,2 mm — hodnotě, kterou nařízení (EU) č. 1169/2011 žádá pro povinné údaje na obalu.
# Je to NÁVRH dodavatele; konečnou hodnotu určí Demo Retail. Na displeji 2,9" (296×128 px, ~112 dpi) to je písmo 10 px.
DEFAULT_MIN_TEXT_HEIGHT_MM = Decimal("2.2")
DEFAULT_DPI = 112
WORDING_FULL, WORDING_SHORT = "FULL", "SHORT"
LABEL_TOO_SMALL = "LABEL_TOO_SMALL"        # stav slevy: doložená, ale na cenovku se čitelně nevejde

# Stav výpočtu slevy (důvod, proč se sleva oznamuje / neoznamuje).
NOT_PROMO = "NOT_PROMO"                    # cena není označená jako akce
ANNOUNCED = "ANNOUNCED"                    # sleva doložena: referenční cena + procento
PERISHABLE = "PERISHABLE"                  # rychle se kazící zboží: 30denní pravidlo se nepoužije
NOT_A_DISCOUNT = "NOT_A_DISCOUNT"          # akční cena není nižší než cena před zlevněním / referenční cena
HISTORY_TOO_SHORT = "HISTORY_TOO_SHORT"    # historie nepokrývá 30 dní u dříve prodávaného zboží
NO_PRIOR_PRICE = "NO_PRIOR_PRICE"          # před zlevněním není doložena žádná cena
ERP_MISSING = "ERP_MISSING"                # zdroj ERP referenční cenu nedodal
UNPROVABLE_STATES = frozenset({HISTORY_TOO_SHORT, NO_PRIOR_PRICE, ERP_MISSING})

_CENT = Decimal("0.01")
# Jednotka balení -> (základní jednotka zobrazení, kolik základních jednotek je 1 jednotka balení).
_BASE_UNIT = {
    "g": ("kg", Decimal("0.001")), "kg": ("kg", Decimal(1)), "ml": ("l", Decimal("0.001")), "l": ("l", Decimal(1)),
    "m": ("m", Decimal(1)), "ks": ("ks", Decimal(1)),
}
_PER_100 = {"kg": "100 g", "l": "100 ml"}
_CONFIG_KEYS = {"perishable_categories", "unit_price", "produce", "legibility", "reference_wording"}
_LEGIBILITY_KEYS = {"min_text_height_mm", "default_dpi"}
_UNIT_PRICE_KEYS = {"required_categories", "exempt_categories", "per_100_categories"}
_PRODUCE_KEYS = {"origin_categories", "quality_class_categories", "variety_categories"}


def _norm(category) -> str:
    return str(category or "").strip().casefold()


def _categories(value, where: str) -> frozenset:
    if value is None:
        return frozenset()
    if not isinstance(value, (list, tuple)) or not all(isinstance(item, str) and item.strip() for item in value):
        raise ValueError(f"{where}: očekává se seznam názvů kategorií")
    return frozenset(_norm(item) for item in value)


@dataclass(frozen=True, slots=True)
class TenantRules:
    """Konfigurace náležitostí jednoho tenantu v podobě, se kterou pravidla pracují."""
    enabled: bool = False
    reference_source: str = REFERENCE_PLATFORM
    timezone: str = "Europe/Prague"
    perishable_categories: frozenset = frozenset()
    unit_price_required: frozenset | None = None      # None = všechny kategorie
    unit_price_exempt: frozenset = frozenset()
    unit_price_per_100: frozenset = frozenset()
    origin_categories: frozenset = frozenset()
    quality_class_categories: frozenset = frozenset()
    variety_categories: frozenset = frozenset()
    min_text_height_mm: Decimal = DEFAULT_MIN_TEXT_HEIGHT_MM
    default_dpi: int = DEFAULT_DPI
    reference_wording: str = WORDING_FULL

    @property
    def tz(self) -> ZoneInfo:
        return zone(self.timezone)

    def min_font_px(self, dpi: int | None) -> int:
        """Nejmenší písmo zákonných údajů v pixelech pro displej s daným dpi (bez dpi: `default_dpi`), zaokrouhleno
        NAHORU — písmo nikdy není menší než zadané minimum v milimetrech."""
        return max(1, math.ceil(float(self.min_text_height_mm) / 25.4 * (dpi or self.default_dpi) - 1e-9))


def zone(name: str | None) -> ZoneInfo:
    try:
        return ZoneInfo(name or "Europe/Prague")
    except (ZoneInfoNotFoundError, ValueError) as exc:
        raise ValueError(f"Neznámé časové pásmo: {name!r}") from exc


def parse_rules(*, enabled: bool, reference_source: str, timezone_name: str | None, config: dict | None,
                default_timezone: str) -> TenantRules:
    """Řádek `tenant_price_compliance` -> TenantRules. Neplatná konfigurace = ValueError (nikdy tichý odhad)."""
    config = config or {}
    if not isinstance(config, dict) or set(config) - _CONFIG_KEYS:
        raise ValueError(f"Konfigurace náležitostí: neznámé klíče {sorted(set(config) - _CONFIG_KEYS)}")
    if reference_source not in (REFERENCE_PLATFORM, REFERENCE_ERP):
        raise ValueError(f"Neznámý zdroj referenční ceny: {reference_source!r}")
    unit, produce = config.get("unit_price") or {}, config.get("produce") or {}
    if not isinstance(unit, dict) or set(unit) - _UNIT_PRICE_KEYS:
        raise ValueError("Konfigurace náležitostí: neplatná sekce unit_price")
    if not isinstance(produce, dict) or set(produce) - _PRODUCE_KEYS:
        raise ValueError("Konfigurace náležitostí: neplatná sekce produce")
    required = unit.get("required_categories", "*")
    tz_name = timezone_name or default_timezone
    zone(tz_name)
    legibility = config.get("legibility") or {}
    if not isinstance(legibility, dict) or set(legibility) - _LEGIBILITY_KEYS:
        raise ValueError("Konfigurace náležitostí: neplatná sekce legibility")
    try:
        min_mm = Decimal(str(legibility.get("min_text_height_mm", DEFAULT_MIN_TEXT_HEIGHT_MM)))
    except InvalidOperation as exc:
        raise ValueError("legibility.min_text_height_mm: očekává se číslo (mm)") from exc
    default_dpi = legibility.get("default_dpi", DEFAULT_DPI)
    if not min_mm.is_finite() or not Decimal("0.5") <= min_mm <= 20:
        raise ValueError("legibility.min_text_height_mm: povolený rozsah je 0,5 až 20 mm")
    if isinstance(default_dpi, bool) or not isinstance(default_dpi, int) or not 50 <= default_dpi <= 600:
        raise ValueError("legibility.default_dpi: očekává se celé číslo 50 až 600")
    wording = config.get("reference_wording", WORDING_FULL)
    if wording not in (WORDING_FULL, WORDING_SHORT):
        raise ValueError("reference_wording: povolené hodnoty jsou FULL a SHORT")
    return TenantRules(
        min_text_height_mm=min_mm, default_dpi=default_dpi, reference_wording=wording,
        enabled=bool(enabled), reference_source=reference_source, timezone=tz_name,
        perishable_categories=_categories(config.get("perishable_categories"), "perishable_categories"),
        unit_price_required=None if required == "*" else _categories(required, "unit_price.required_categories"),
        unit_price_exempt=_categories(unit.get("exempt_categories"), "unit_price.exempt_categories"),
        unit_price_per_100=_categories(unit.get("per_100_categories"), "unit_price.per_100_categories"),
        origin_categories=_categories(produce.get("origin_categories"), "produce.origin_categories"),
        quality_class_categories=_categories(produce.get("quality_class_categories"), "produce.quality_class_categories"),
        variety_categories=_categories(produce.get("variety_categories"), "produce.variety_categories"),
    )


# --- jednotková cena ------------------------------------------------------------------------------------

def unit_price_of(product, price: Decimal, rules: TenantRules) -> tuple[Decimal | None, str | None, bool]:
    """
    (jednotková cena, jednotka zobrazení, chybí_povinný_údaj).

    Cena za 1 kg / 1 l / 1 m / 1 ks (pro kategorie z `per_100_categories` za 100 g / 100 ml), zaokrouhlená na haléře
    matematicky (ROUND_HALF_UP). Vážené zboží (`price_per_unit`): prodejní cena už JE cena za jednotku. Kusové zboží
    po 1 ks má jednotkovou cenu shodnou s prodejní — neuvádí se. Kategorie z `exempt_categories` se neuvádí vůbec.
    """
    category = _norm(product.category)
    if category in rules.unit_price_exempt:
        return None, None, False
    required = rules.unit_price_required is None or category in rules.unit_price_required
    package_unit = product.package_unit
    quantity = Decimal(1) if product.price_per_unit else (
        Decimal(str(product.package_quantity)) if product.package_quantity is not None else None)
    if package_unit not in _BASE_UNIT or quantity is None or quantity <= 0:
        return None, None, required
    base_unit, factor = _BASE_UNIT[package_unit]
    if base_unit == "ks" and quantity == 1:
        return None, None, False
    value = Decimal(str(price)) / (quantity * factor)
    display_unit = base_unit
    if category in rules.unit_price_per_100 and base_unit in _PER_100:
        value, display_unit = value / 10, _PER_100[base_unit]
    return value.quantize(_CENT, rounding=ROUND_HALF_UP), display_unit, False


# --- ovoce a zelenina -----------------------------------------------------------------------------------

def produce_info(product, rules: TenantRules) -> tuple[dict, bool]:
    """({pole: hodnota} k zobrazení, chybí_povinný_údaj). Zobrazují se jen údaje, které kategorie vyžaduje."""
    category = _norm(product.category)
    shown, missing = {}, False
    for field, categories in (("country_of_origin", rules.origin_categories),
                              ("quality_class", rules.quality_class_categories),
                              ("variety", rules.variety_categories)):
        if category and category in categories:
            value = (getattr(product, field) or "").strip()
            if value:
                shown[field] = value
            else:
                missing = True
    return shown, missing


def is_perishable(product, rules: TenantRules) -> bool:
    if product.perishable is not None:
        return bool(product.perishable)
    return _norm(product.category) in rules.perishable_categories


# --- referenční cena a sleva ----------------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class PricePoint:
    """Jeden řádek historie prodejní ceny dvojice (prodejna, produkt)."""
    valid_from: datetime
    price: Decimal
    is_promo: bool


@dataclass(frozen=True, slots=True)
class PriceHistory:
    """Historie dvojice pro výpočet: řádky vzestupně podle `valid_from` + začátek celé historie dvojice."""
    points: tuple[PricePoint, ...] = ()
    started_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class Reference:
    state: str
    reference_price: Decimal | None = None
    discount_pct: int | None = None
    anchor: datetime | None = None           # začátek (první) slevy, ke kterému se okno vztahuje
    window_from: datetime | None = None


def discount_percent(reference: Decimal, price: Decimal) -> int:
    """(reference − cena) / reference, zaokrouhleno DOLŮ na celé procento — sleva se nikdy nepřehání."""
    return int(((reference - price) / reference * 100).to_integral_value(rounding=ROUND_DOWN))


def window_start(anchor: datetime, tz: ZoneInfo) -> datetime:
    """Začátek okna: půlnoc (čas tenantu) dne, který je 30 kalendářních dní před dnem začátku slevy."""
    day = anchor.astimezone(tz).date() - timedelta(days=REFERENCE_WINDOW_DAYS)
    return datetime.combine(day, time.min, tzinfo=tz).astimezone(timezone.utc)


def reference_from_history(
    history: PriceHistory, *, price: Decimal, discount_start: datetime | None, now: datetime, tz: ZoneInfo,
    listed_at: datetime | None = None,
) -> Reference:
    """
    Referenční cena pro AKČNÍ cenu `price` ze zdroje PLATFORM (ADR 8A-2B-11B/1–3).

    Okno je polootevřené [window_start(začátek slevy), začátek slevy): do okna patří cena, která v něm aspoň okamžik
    platila — tedy i cena nastavená dřív, která na začátku okna ještě platila. Cena platná PŘESNĚ v okamžiku začátku
    slevy je už cena akční a do okna nepatří.
    Postupné zvyšování slevy: nepřerušená řada akčních cen, z nichž každá další je nižší — okno se počítá k začátku
    PRVNÍ z nich. Návrat na neakční cenu nebo zdražení řadu přeruší a platí znovu obecné pravidlo.
    """
    price = Decimal(str(price))
    prior = [point for point in history.points if point.valid_from <= now]
    step_start = None
    while prior and prior[-1].is_promo and prior[-1].price == price:
        step_start = prior.pop().valid_from             # tento krok slevy už v historii je
    if step_start is None:
        last = prior[-1].valid_from if prior else None
        step_start = discount_start if discount_start is not None and (last is None or discount_start > last) else now
    prior = [point for point in prior if point.valid_from < step_start]
    if not prior:
        return Reference(NO_PRIOR_PRICE, anchor=step_start)
    if price >= prior[-1].price:
        return Reference(NOT_A_DISCOUNT, anchor=step_start)   # není nižší než cena těsně před zlevněním
    anchor, upper, index = step_start, price, len(prior) - 1
    while index >= 0 and prior[index].is_promo and prior[index].price > upper:
        anchor, upper = prior[index].valid_from, prior[index].price
        index -= 1
    before = prior[:index + 1]
    if not before:
        return Reference(NO_PRIOR_PRICE, anchor=anchor)       # před první slevou řady není doložena žádná cena
    start = window_start(anchor, tz)
    started_at = history.started_at or before[0].valid_from
    if started_at > start:
        # Historie nepokrývá celé okno: doložitelné jen u zboží zařazeného do prodeje v okně, je-li historie
        # vedena ode dne zařazení (nejnižší cena od zařazení). Jinak se sleva neoznamuje.
        recent = listed_at is not None and listed_at >= start and (
            started_at.astimezone(tz).date() <= listed_at.astimezone(tz).date())
        if not recent:
            return Reference(HISTORY_TOO_SHORT, anchor=anchor, window_from=start)
    in_window = [point.price for point in before if point.valid_from >= start]
    carried = [point for point in before if point.valid_from < start]
    if carried and not any(point.valid_from == start for point in before):
        in_window.append(carried[-1].price)                   # cena platná na začátku okna (nenahrazená přesně v něm)
    reference = min(in_window)
    if price >= reference:
        return Reference(NOT_A_DISCOUNT, reference_price=reference, anchor=anchor, window_from=start)
    return Reference(ANNOUNCED, reference_price=reference, discount_pct=discount_percent(reference, price),
                     anchor=anchor, window_from=start)


def reference_from_erp(erp_reference, *, price: Decimal) -> Reference:
    """Zdroj ERP: referenční cenu dodává integrace; bez ní se sleva neoznamuje (ERP_MISSING)."""
    if erp_reference is None:
        return Reference(ERP_MISSING)
    reference, price = Decimal(str(erp_reference)), Decimal(str(price))
    if reference <= 0:
        return Reference(ERP_MISSING)
    if price >= reference:
        return Reference(NOT_A_DISCOUNT, reference_price=reference)
    return Reference(ANNOUNCED, reference_price=reference, discount_pct=discount_percent(reference, price))


# --- výsledek pro jednu cenovku -------------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class LabelCompliance:
    """Hotové hodnoty zákonných náležitostí jedné cenovky. Renderer je jen zapíše; nic nepočítá."""
    discount_state: str = NOT_PROMO
    announce_discount: bool = False          # smí cenovka cenu prezentovat jako slevu (přeškrtnutí, procento)
    original_price: Decimal | None = None    # přeškrtnutá cena: referenční, u rychle se kazícího zboží cena před slevou
    shown_discount_pct: int | None = None    # procento u přeškrtnuté ceny
    reference_price_30d: Decimal | None = None
    discount_pct: int | None = None          # procento z referenční ceny (jen se stavem ANNOUNCED)
    unit_price: Decimal | None = None
    unit_price_unit: str | None = None
    country_of_origin: str | None = None
    quality_class: str | None = None
    variety: str | None = None
    issues: int = 0

    def legal(self) -> dict:
        """Zákonná pole RenderInput (None = nezobrazovat, nevstupuje do render_key)."""
        return {
            "unit_price": self.unit_price, "unit_price_unit": self.unit_price_unit,
            "reference_price_30d": self.reference_price_30d, "discount_pct": self.discount_pct,
            "country_of_origin": self.country_of_origin, "quality_class": self.quality_class, "variety": self.variety,
        }

    def issue_codes(self) -> list[str]:
        return [code for code, bit in ISSUES.items() if self.issues & bit]

    def with_issue(self, bit: int) -> "LabelCompliance":
        return replace(self, issues=self.issues | bit)

    def without_discount(self) -> "LabelCompliance":
        """8A-2B-11BP: sleva je doložená, ale oznámení se na cenovku čitelně nevejde — neoznamuje se (jen aktuální
        cena) a zařízení dostane výjimku „cenovka příliš malá pro oznámení slevy“. Ostatní údaje zůstávají."""
        return replace(self, discount_state=LABEL_TOO_SMALL, announce_discount=False, original_price=None,
                       shown_discount_pct=None, reference_price_30d=None, discount_pct=None,
                       issues=self.issues | ISSUE_LABEL_TOO_SMALL_DISCOUNT)

    def snapshot(self) -> dict:
        """Záznam do rendered_data (doložení, z čeho cenovka vznikla a proč sleva byla / nebyla oznámena)."""
        return {
            "discount_state": self.discount_state, "announce_discount": self.announce_discount,
            "reference_price_30d": str(self.reference_price_30d) if self.reference_price_30d is not None else None,
            "discount_pct": self.discount_pct,
            "unit_price": str(self.unit_price) if self.unit_price is not None else None,
            "unit_price_unit": self.unit_price_unit, "issues": self.issue_codes(), "issues_mask": self.issues,
        }


def needs_history(product, pricing, rules: TenantRules) -> bool:
    """Potřebuje výpočet historii ceny? Jen akční cena, zdroj PLATFORM, zboží, které se rychle nekazí."""
    return bool(rules.enabled and pricing.promo_active and rules.reference_source == REFERENCE_PLATFORM
                and not is_perishable(product, rules))


def evaluate(product, pricing, rules: TenantRules, *, history: PriceHistory | None, now: datetime) -> LabelCompliance:
    """
    Náležitosti jedné cenovky z vyřešené ceny (`EffectivePricing`), produktu, konfigurace tenantu a historie ceny.
    Nelze-li slevu doložit, NEOZNAMUJE se: cenovka ukáže jen aktuální cenu a zařízení dostane výjimku.
    """
    price = Decimal(str(pricing.effective_price))
    issues = 0
    unit_price, unit_price_unit, unit_missing = unit_price_of(product, price, rules)
    if unit_missing:
        issues |= ISSUE_UNIT_PRICE_MISSING
    produce, produce_missing = produce_info(product, rules)
    if produce_missing:
        issues |= ISSUE_PRODUCE_INFO_MISSING

    state, announce, original, shown_pct, reference_price, discount_pct = NOT_PROMO, False, None, None, None, None
    if pricing.promo_active:
        if is_perishable(product, rules):
            # 30denní pravidlo se nepoužije: sleva se uvádí proti ceně před zlevněním, referenční cena se neuvádí.
            state = PERISHABLE
            if pricing.discount_percent > 0:
                announce, original, shown_pct = True, Decimal(str(pricing.base_price)), int(pricing.discount_percent)
        else:
            if rules.reference_source == REFERENCE_ERP:
                reference = reference_from_erp(product.erp_reference_price_30d, price=price)
            else:
                reference = reference_from_history(
                    history or PriceHistory(), price=price, discount_start=pricing.starts_at, now=now, tz=rules.tz,
                    listed_at=product.listed_at)
            state = reference.state
            if state in UNPROVABLE_STATES:
                issues |= ISSUE_REFERENCE_MISSING
            elif state == ANNOUNCED:
                announce, original, reference_price = True, reference.reference_price, reference.reference_price
                discount_pct = shown_pct = reference.discount_pct if reference.discount_pct else None
    return LabelCompliance(
        discount_state=state, announce_discount=announce, original_price=original, shown_discount_pct=shown_pct,
        reference_price_30d=reference_price, discount_pct=discount_pct, unit_price=unit_price,
        unit_price_unit=unit_price_unit, country_of_origin=produce.get("country_of_origin"),
        quality_class=produce.get("quality_class"), variety=produce.get("variety"), issues=issues,
    )
