"""
PROMO-3A2: JEDINÝ kanonický resolver "efektivní ceny" ESL update pipeline.
Vrací neměnný `EffectivePricing` kontext — vše potřebné k JEDNOMU konzistentnímu
rozhodnutí o ceně/promoci/kampani.

AS-IS (8A-0): zapojeno. Zavedeno v PROMO-3A2 jako samostatná domain vrstva; od
PROMO-3A3B/3A4B ho volá `esl_update_service.resolve_render_decision` (tedy
`process_job_item`, campaign reconcile) a od PERF-3-FIX-01 i
`reconcile_promotion_prices`. `render_template` dostává výsledné `pricing`.

Precedence (zadání bod 5):
    MANUAL Campaign (store-scoped)  >  legacy ERP Promotion (tenant-wide)  >  BASE

`Promotion`/`get_active_promotion` (PROMO-1) se NEMĚNÍ — jen se volá beze změny
sémantiky, aby PROMO-1/PROMO-2 testy zůstaly beze změny platné.

Wrong-tenant chování (zadání bod 7, volba B): `get_base_price` — a tedy i
`resolve_effective_pricing`, který ho volá jako první krok — RAISUJE
`PricingTenantMismatchError` (podtřída ValueError) pro produkt i store jiného
tenantu, MÍSTO tichého fallbacku na BASE. Důvod: `get_base_price` už čte
`product.base_price` bez ohledu na to, jestli dál existuje promoce/kampaň —
tiché vrácení BASE kontextu z cizích dat by aktivně vypočítalo a vrátilo
cenu cizího produktu jako platnou, což je HORŠÍ než hlasitá chyba. Volající
(budoucí process_job_item) musí vždy dodat tenant-scoped `product`/`store_id`;
pokud ne, jde o bug volajícího, ne běžný vstup.
"""
import enum
import logging
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import ROUND_DOWN, ROUND_HALF_UP, Decimal, InvalidOperation

from sqlalchemy import BOOLEAN, NUMERIC, TIMESTAMP, VARCHAR, and_, bindparam, func, select, text
from sqlalchemy.dialects.postgresql import ARRAY, UUID as PG_UUID
from sqlalchemy.orm import Session

from app.core.config import settings
from app.models.campaign import CampaignBackground, CampaignStatus, PromotionCampaign, PromotionCampaignItem, PromotionCampaignStore
from app.models.esl import ESLDevice
from app.models.product import Product, Promotion
from app.models.store import Store
from app.models.tenant import Tenant
from app.services import price_compliance, store_mode_lookup
from app.services.price_compliance import LabelCompliance, PriceHistory, PricePoint, TenantRules
from app.services.promotion_service import get_active_promotion

logger = logging.getLogger(__name__)

_UNIT_PRICE_QUANT = Decimal("0.01")


class PricingTenantMismatchError(ValueError):
    """Produkt nebo store nepatří zadanému tenantu — nikdy se nesmí tiše ignorovat."""


class InvalidBasePriceError(ValueError):
    """Product.base_price chybí, není konečné číslo, nebo není kladné."""


class EffectivePricingSource(str, enum.Enum):
    """Zdroj efektivní ceny. Čistý Python enum — žádný DB sloupec, žádná migrace."""
    BASE = "BASE"
    CAMPAIGN = "CAMPAIGN"
    ERP_PROMOTION = "ERP_PROMOTION"


@dataclass(frozen=True, slots=True)
class EffectivePricing:
    """
    Neměnná hodnota — JEDNO konzistentní rozhodnutí o ceně/promoci/kampani.
    Obsahuje jen stabilní skalární ID, ne ORM objekty (viz zadání bod 2).

    `background`/`template_id`/`display_options` u BASE i ERP_PROMOTION jsou
    explicitně "žádný campaign override" (background=WHITE, template_id=None,
    display_options={}) — pozdější rendering vrstva (3A3) tak nemusí hádat.
    `discount_percent` je u BASE vždy 0 (ne None) — konzistentní s tím, jak
    dnešní `render_service._discount_percent` zachází s "žádná promoce" (viz
    `... if discount else 0`).
    """
    base_price: Decimal
    effective_price: Decimal
    source: str
    promo_active: bool
    campaign_id: uuid.UUID | None
    campaign_item_id: uuid.UUID | None
    promotion_id: uuid.UUID | None
    starts_at: datetime | None
    ends_at: datetime | None
    background: str
    display_options: dict
    template_id: uuid.UUID | None
    discount_percent: int
    unit_price_effective: Decimal | None


@dataclass
class PricingPrefetch:
    """
    PERF-2C: předem načtené VSTUPY kanonického resolveru pro hromadné vyhodnocení (campaign
    reconciliace nad stovkami zařízení v jednom běhu se stejným `now`). Obsahuje jen data, žádnou
    logiku precedence — tu dál provádí výhradně `resolve_effective_pricing` / `_pick_campaign_winner`.

    - `valid_store_ids[tenant_id]` — množina store ID daného tenantu mezi prefetchnutými,
    - `campaign_rows[(tenant_id, store_id, product_id)]` — kandidátní (campaign, item) řádky
      STEJNÉHO scoped dotazu (`_scoped_campaign_candidates`) ve STEJNÉM SQL pořadí,
    - `covered` — dvojice, pro které prefetch proběhl (i s prázdným výsledkem); pro ostatní se
      resolver dotazuje sám (per-call cesta).
    """
    now: datetime
    valid_store_ids: dict
    campaign_rows: dict
    covered: set
    # 8A-2B-11B: aktivní ERP promoce hromadně (`prefetch_promotions`): promotion_rows[(tenant_id, product_id)] v pořadí
    # `get_active_promotion`; `promotions_covered` = tenanti, pro které načtení proběhlo.
    promotion_rows: dict = field(default_factory=dict)
    promotions_covered: set = field(default_factory=set)


def prefetch_pricing_inputs(
    db: Session, tenant_id: uuid.UUID, pairs: set[tuple[uuid.UUID, uuid.UUID]], now: datetime,
    prefetch: "PricingPrefetch | None" = None,
) -> PricingPrefetch:
    """Hromadně načte vstupy resolveru pro (store_id, product_id) dvojice jednoho tenantu."""
    if prefetch is None:
        prefetch = PricingPrefetch(now=now, valid_store_ids={}, campaign_rows={}, covered=set())
    if prefetch.now != now:
        raise ValueError("prefetch_pricing_inputs: prefetch patří k jinému `now`")
    pairs = {(st, pr) for st, pr in pairs if st is not None}
    if not pairs:
        return prefetch
    store_ids = {st for st, _pr in pairs}
    product_ids = {pr for _st, pr in pairs}
    valid = prefetch.valid_store_ids.setdefault(tenant_id, set())
    valid.update(row.id for row in db.query(Store.id).filter(Store.id.in_(store_ids), Store.tenant_id == tenant_id))
    rows = (
        _scoped_campaign_candidates(db, tenant_id, now)
        .add_columns(PromotionCampaignStore.store_id)
        .filter(PromotionCampaignStore.store_id.in_(store_ids), PromotionCampaignItem.product_id.in_(product_ids))
        .all()
    )
    for campaign, item, store_id in rows:  # pořadí řádků = kanonické SQL pořadí
        if (store_id, item.product_id) in pairs:
            prefetch.campaign_rows.setdefault((tenant_id, store_id, item.product_id), []).append((campaign, item))
    prefetch.covered.update((tenant_id, st, pr) for st, pr in pairs)
    return prefetch


def prefetch_promotions(db: Session, tenant_id: uuid.UUID, prefetch: PricingPrefetch) -> PricingPrefetch:
    """8A-2B-11B: aktivní ERP promoce celého tenantu JEDNÍM dotazem (stejný filtr a pořadí jako
    `get_active_promotion`; podmínku „promo < základní cena“ dál vyhodnocuje `_active_promotion` nad produktem)."""
    rows = (
        db.query(Promotion)
        .filter(Promotion.tenant_id == tenant_id, Promotion.is_active.is_(True), Promotion.starts_at <= prefetch.now,
                Promotion.ends_at > prefetch.now, Promotion.promo_price > 0)
        .order_by(Promotion.starts_at.desc(), Promotion.created_at.desc(), Promotion.id.desc())
        .all()
    )
    for promotion in rows:
        prefetch.promotion_rows.setdefault((tenant_id, promotion.product_id), []).append(promotion)
    prefetch.promotions_covered.add(tenant_id)
    return prefetch


def _active_promotion(db: Session, tenant_id: uuid.UUID, product: Product, now: datetime, base_price: Decimal,
                      prefetch: "PricingPrefetch | None"):
    """Aktivní ERP promoce produktu: z hromadného načtení (stejné `now`), jinak `get_active_promotion`."""
    if prefetch is not None and prefetch.now == now and tenant_id in prefetch.promotions_covered:
        for promotion in prefetch.promotion_rows.get((tenant_id, product.id), ()):
            if Decimal(str(promotion.promo_price)) < base_price:
                return promotion
        return None
    return get_active_promotion(db, tenant_id, product, now)


def get_base_price(
    db: Session, tenant_id: uuid.UUID, store_id: uuid.UUID | None, product: Product,
    *, prefetch: PricingPrefetch | None = None,
) -> Decimal:
    """
    Aktuální verze vrací `Product.base_price`. `store_id` se zatím pro výpočet
    NEPOUŽÍVÁ (žádná store-specific cenová tabulka v této fázi — zadání
    výslovně zakazuje `StoreProductPrice`), ale validuje se PROTI tenantu, aby
    budoucí store-specific pricing mohl nahradit tělo této funkce beze změny
    signatury/volajících (bod 1 zadání).

    Raises:
        PricingTenantMismatchError: `product` nepatří `tenant_id`, nebo `store_id`
            (je-li zadané) nepatří `tenant_id`.
        InvalidBasePriceError: `Product.base_price` chybí/není číslo/není kladné.
    """
    if product.tenant_id != tenant_id:
        raise PricingTenantMismatchError("get_base_price: produkt nepatří zadanému tenantu")

    if store_id is not None:
        # Jediný dotaz navíc, jen když je store_id zadané (bod 1: "avoid unnecessary
        # DB queries where safe, but security/correctness wins").
        if prefetch is not None and tenant_id in prefetch.valid_store_ids and (
            store_id in prefetch.valid_store_ids[tenant_id]
        ):
            store_ok = True  # PERF-2C: stejná tenant validace, jen hromadně načtená předem
        else:
            store_ok = db.query(Store.id).filter(Store.id == store_id, Store.tenant_id == tenant_id).first() is not None
        if not store_ok:
            raise PricingTenantMismatchError("get_base_price: store nepatří zadanému tenantu")

    try:
        base_price = Decimal(str(product.base_price))
    except (InvalidOperation, TypeError):
        raise InvalidBasePriceError("get_base_price: Product.base_price není platné číslo")
    if not base_price.is_finite() or base_price <= 0:
        raise InvalidBasePriceError("get_base_price: Product.base_price musí být kladné konečné číslo")
    return base_price


def _discount_percent(base_price: Decimal, effective_price: Decimal) -> int:
    """
    Stejná ROUND_DOWN (floor) konvence jako `render_service._discount_percent`
    — zákazníkovi se nikdy nezobrazí vyšší sleva, než jaká skutečně je. Záměrně
    NEIMPORTUJE render_service (rendering vrstva má záviset na pricing, ne
    naopak) — logika je tu duplikovaná 1:1 a zdokumentovaná.
    """
    return int(((base_price - effective_price) / base_price * 100).to_integral_value(rounding=ROUND_DOWN))


def _unit_price_effective(product: Product, source: str, base_price: Decimal, effective_price: Decimal) -> Decimal | None:
    """
    Bod 11 zadání. `Product.unit_price` může být vůči `Product.base_price` už
    zastaralé (stale ERP data) — toto NENÍ oprava těch dat, jen renderovací
    přepočet: BASE vrací `unit_price` beze změny (žádný rounding drift), promo
    ho škáluje poměrem effective/base a zaokrouhlí ROUND_HALF_UP na 2 des. místa
    (stejná přesnost jako zobrazení `f"{unit_price:.2f}"`).
    """
    if product.unit_price is None:
        return None
    raw_unit_price = Decimal(str(product.unit_price))
    if source == EffectivePricingSource.BASE.value:
        return raw_unit_price
    return (raw_unit_price * (effective_price / base_price)).quantize(_UNIT_PRICE_QUANT, rounding=ROUND_HALF_UP)


def _scoped_campaign_candidates(db: Session, tenant_id: uuid.UUID, now: datetime):
    """
    Kandidátní (campaign, item) řádky: efektivní (SCHEDULED, starts_at <= now < ends_at) kampaně
    TOHOTO tenantu přes item+store membership, v kanonickém deterministickém pořadí. Sdílené
    per-call cestou (`_resolve_winning_campaign`) i hromadným prefetchem — jedna definice rozsahu.
    """
    return (
        db.query(PromotionCampaign, PromotionCampaignItem)
        .join(
            PromotionCampaignItem,
            and_(
                PromotionCampaignItem.campaign_id == PromotionCampaign.id,
                PromotionCampaignItem.tenant_id == PromotionCampaign.tenant_id,
            ),
        )
        .join(
            PromotionCampaignStore,
            and_(
                PromotionCampaignStore.campaign_id == PromotionCampaign.id,
                PromotionCampaignStore.tenant_id == PromotionCampaign.tenant_id,
            ),
        )
        .filter(
            PromotionCampaign.tenant_id == tenant_id,
            PromotionCampaignItem.tenant_id == tenant_id,
            PromotionCampaignStore.tenant_id == tenant_id,
            PromotionCampaign.status == CampaignStatus.SCHEDULED.value,
            PromotionCampaign.starts_at <= now,
            PromotionCampaign.ends_at > now,
        )
        .order_by(PromotionCampaign.starts_at.desc(), PromotionCampaign.created_at.desc(), PromotionCampaign.id.desc())
    )


def _pick_campaign_winner(rows, base_price: Decimal):
    """Jediná implementace platnosti ceny položky: první (v kanonickém pořadí) s 0 < promo < base."""
    for campaign, item in rows:
        if item.promo_price is not None and Decimal(str(item.promo_price)) > 0 and Decimal(str(item.promo_price)) < base_price:
            return campaign, item
    return None


def _resolve_winning_campaign(
    db: Session, tenant_id: uuid.UUID, store_id: uuid.UUID | None, product: Product, now: datetime, base_price: Decimal,
    *, prefetch: PricingPrefetch | None = None,
) -> tuple[PromotionCampaign, PromotionCampaignItem] | None:
    """
    Bod 3/4/13 zadání: JEDEN SQL dotaz (scope + deterministické řazení v SQL), filtrace platnosti
    ceny PŘED výběrem vítěze (neplatná novější kampaň nezastíní platnou starší), vrátí jen vítěze.
    PERF-2C: s `prefetch` (stejný scoped dotaz, hromadně) bez dalšího dotazu.

    `store_id is None` (bod 6 — zařízení bez prodejny) vrací None BEZ dotazu —
    manuální kampaň se nikdy nepoužije.
    """
    if store_id is None:
        return None
    key = (tenant_id, store_id, product.id)
    if prefetch is not None and prefetch.now == now and key in prefetch.covered:
        rows = prefetch.campaign_rows.get(key, [])
    else:
        rows = _scoped_campaign_candidates(db, tenant_id, now).filter(
            PromotionCampaignStore.store_id == store_id,
            PromotionCampaignItem.product_id == product.id,
        ).all()
    return _pick_campaign_winner(rows, base_price)


def resolve_effective_pricing(
    db: Session, tenant_id: uuid.UUID, store_id: uuid.UUID | None, product: Product, now: datetime | None = None,
    *, prefetch: PricingPrefetch | None = None,
) -> EffectivePricing:
    """
    JEDINÝ kanonický resolver efektivní ceny (bod "TARGET" zadání). Pořadí:
    1. platná MANUAL store-scoped Campaign, 2. jinak platná legacy ERP
    Promotion (`get_active_promotion`, beze změny sémantiky), 3. jinak BASE.

    Raises:
        ValueError: `now` je naivní (bez timezone) — stejná zásada jako
            `get_active_promotion`.
        PricingTenantMismatchError / InvalidBasePriceError: viz `get_base_price`.
    """
    if now is None:
        now = datetime.now(timezone.utc)
    elif now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("resolve_effective_pricing: `now` musí být timezone-aware")

    base_price = get_base_price(db, tenant_id, store_id, product, prefetch=prefetch)

    winner = _resolve_winning_campaign(db, tenant_id, store_id, product, now, base_price, prefetch=prefetch)
    if winner is not None:
        campaign, item = winner
        effective_price = Decimal(str(item.promo_price))
        return EffectivePricing(
            base_price=base_price,
            effective_price=effective_price,
            source=EffectivePricingSource.CAMPAIGN.value,
            promo_active=True,
            campaign_id=campaign.id,
            campaign_item_id=item.id,
            promotion_id=None,
            starts_at=campaign.starts_at,
            ends_at=campaign.ends_at,
            background=campaign.background,
            display_options=dict(campaign.display_options or {}),
            template_id=campaign.template_id,
            discount_percent=_discount_percent(base_price, effective_price),
            unit_price_effective=_unit_price_effective(product, EffectivePricingSource.CAMPAIGN.value, base_price, effective_price),
        )

    promotion = _active_promotion(db, tenant_id, product, now, base_price, prefetch)
    if promotion is not None:
        effective_price = Decimal(str(promotion.promo_price))
        return EffectivePricing(
            base_price=base_price,
            effective_price=effective_price,
            source=EffectivePricingSource.ERP_PROMOTION.value,
            promo_active=True,
            campaign_id=None,
            campaign_item_id=None,
            promotion_id=promotion.id,
            starts_at=promotion.starts_at,
            ends_at=promotion.ends_at,
            background=CampaignBackground.WHITE.value,
            display_options={},
            template_id=None,
            discount_percent=_discount_percent(base_price, effective_price),
            unit_price_effective=_unit_price_effective(product, EffectivePricingSource.ERP_PROMOTION.value, base_price, effective_price),
        )

    return EffectivePricing(
        base_price=base_price,
        effective_price=base_price,
        source=EffectivePricingSource.BASE.value,
        promo_active=False,
        campaign_id=None,
        campaign_item_id=None,
        promotion_id=None,
        starts_at=None,
        ends_at=None,
        background=CampaignBackground.WHITE.value,
        display_options={},
        template_id=None,
        discount_percent=0,
        unit_price_effective=_unit_price_effective(product, EffectivePricingSource.BASE.value, base_price, base_price),
    )


# =====================================================================================
# 8A-2B-11B: historie prodejní ceny a zákonné náležitosti cenovky.
#
# Výsledná cena vzniká v `resolve_effective_pricing`; její změny zapisuje do append-only
# `selling_price_history` JEN `record_effective_prices` níže (jediné místo zápisu), a to z
# periodického průchodu `observe_selling_prices`, který pro každou dvojici (prodejna, produkt)
# s cenovkou volá týž kanonický resolver. Hot path přípravy obsahu do historie nezapisuje —
# čte ji jedním množinovým dotazem (`load_price_history`), jen když je cena akční a tenant má
# náležitosti zapnuté. Pravidla (referenční cena, sleva, jednotková cena, ovoce a zelenina)
# jsou v `app/services/price_compliance.py`.
# =====================================================================================

HISTORY_SOURCE = {
    EffectivePricingSource.BASE.value: "BASE",
    EffectivePricingSource.ERP_PROMOTION.value: "ERP",
    EffectivePricingSource.CAMPAIGN.value: "CAMPAIGN",
}
_OBSERVE_LOCK_KEY = 8_122_912        # pg_try_advisory_xact_lock: nejvýš jeden zápis historie tenantu (klíč, tenant)
_rules_memo: dict = {}


def compliance_rules(db: Session, tenant_id: uuid.UUID) -> TenantRules:
    """
    Konfigurace náležitostí tenantu. Čte nápovědu procesu (`store_mode_lookup`, žádný vlastní dotaz); tenant bez
    řádku = vypnuto s výchozím časovým pásmem. Neplatná konfigurace = ValueError (zápis ji validuje předem).
    """
    row = store_mode_lookup.tenant_compliance(db, tenant_id)
    memo = _rules_memo.get(tenant_id)
    if memo is not None and memo[0] == (row, settings.TENANT_TIMEZONE):
        return memo[1]
    if row is None:
        rules = TenantRules(timezone=settings.TENANT_TIMEZONE)
    else:
        enabled, reference_source, timezone_name, config = row
        rules = price_compliance.parse_rules(
            enabled=enabled, reference_source=reference_source, timezone_name=timezone_name, config=config,
            default_timezone=settings.TENANT_TIMEZONE)
    _rules_memo[tenant_id] = ((row, settings.TENANT_TIMEZONE), rules)
    return rules


_RECORD = text("""
INSERT INTO selling_price_history (tenant_id, store_id, product_id, price, currency, valid_from, source, is_promo,
                                   promo_ref, origin)
SELECT :tenant, v.store_id, v.product_id, v.price, v.currency,
       CASE WHEN last.valid_from IS NOT NULL AND v.starts_at > last.valid_from AND v.starts_at <= :now
            THEN v.starts_at ELSE CAST(:now AS timestamptz) END,
       v.source, v.is_promo, v.promo_ref, 'LIVE'
FROM unnest(:stores, :products, :prices, :currencies, :sources, :promos, :refs, :starts)
     AS v(store_id, product_id, price, currency, source, is_promo, promo_ref, starts_at)
LEFT JOIN LATERAL (
    SELECT h.price, h.is_promo, h.valid_from FROM selling_price_history h
    WHERE h.tenant_id = :tenant AND h.store_id = v.store_id AND h.product_id = v.product_id
    ORDER BY h.valid_from DESC LIMIT 1
) last ON true
WHERE last.price IS NULL OR last.price <> v.price OR last.is_promo <> v.is_promo
""").bindparams(
    bindparam("stores", type_=ARRAY(PG_UUID(as_uuid=True))), bindparam("products", type_=ARRAY(PG_UUID(as_uuid=True))),
    bindparam("prices", type_=ARRAY(NUMERIC(12, 2))), bindparam("currencies", type_=ARRAY(VARCHAR(3))),
    bindparam("sources", type_=ARRAY(VARCHAR(16))), bindparam("promos", type_=ARRAY(BOOLEAN)),
    bindparam("refs", type_=ARRAY(PG_UUID(as_uuid=True))), bindparam("starts", type_=ARRAY(TIMESTAMP(timezone=True))),
)


def record_effective_prices(db: Session, tenant_id: uuid.UUID, observations: list, *, now: datetime) -> int:
    """
    JEDINÉ místo zápisu `selling_price_history`. `observations` = [(store_id, product_id, EffectivePricing, měna)]
    z kanonického resolveru. Jeden množinový příkaz bez ohledu na počet dvojic: řádek vznikne jen tam, kde se
    výsledná cena (nebo příznak akce) liší od posledního řádku dvojice. Začátek platnosti = začátek akce, je-li
    novější než poslední řádek; jinak okamžik zjištění (první řádek dvojice se nikdy nedatuje zpětně).
    Necommituje. Vrací počet nových řádků.
    """
    if not observations:
        return 0
    columns: tuple[list, ...] = ([], [], [], [], [], [], [], [])
    for store_id, product_id, pricing, currency in observations:
        ref = pricing.campaign_id or pricing.promotion_id
        for column, value in zip(columns, (
            store_id, product_id, Decimal(str(pricing.effective_price)).quantize(_UNIT_PRICE_QUANT),
            (currency or None), HISTORY_SOURCE[pricing.source], bool(pricing.promo_active), ref,
            pricing.starts_at if pricing.promo_active else None,
        )):
            column.append(value)
    names = ("stores", "products", "prices", "currencies", "sources", "promos", "refs", "starts")
    return db.execute(_RECORD, {"tenant": tenant_id, "now": now, **dict(zip(names, columns))}).rowcount


def observe_selling_prices(db: Session, *, now: datetime | None = None, tenant_id: uuid.UUID | None = None,
                           pairs_by_tenant: dict | None = None) -> dict:
    """
    Periodický záznam historie prodejní ceny (beat každých PRICE_HISTORY_INTERVAL_SECONDS; běží pro VŠECHNY aktivní
    tenanty bez ohledu na zapnutí náležitostí — historie musí existovat dřív, než se náležitosti zapnou).

    Pro dvojice (prodejna, produkt), které mají cenovku, spočítá výslednou cenu kanonickým resolverem nad hromadně
    načtenými vstupy a změny zapíše jedním příkazem na část. Přesnost začátku platnosti = perioda průchodu (začátek
    akce se datuje přesně, viz `record_effective_prices`).

    8A-SCALE-1G: `pairs_by_tenant` = {tenant_id: {(prodejna, produkt)}} řízené změnami (app/services/incremental_jobs.py);
    bez něj (nástroje, testy) všechny dvojice tenantu. Zpracování po částech PERIODIC_CHUNK dvojic: vstupy v krátké
    čtecí transakci, výpočet MIMO transakci, zápis v krátké transakci pod zámkem tenantu (souběžný zápis téhož tenantu
    se přeskočí). Pevný počet dotazů na část — nezávisí na počtu zařízení.
    """
    now = now or datetime.now(timezone.utc)
    result = {"tenants": 0, "pairs": 0, "recorded": 0, "skipped_invalid_price": 0, "skipped_overlap": 0, "chunks": 0}
    tenants = select(Tenant.id).where(Tenant.is_active.is_(True))
    if tenant_id is not None:
        tenants = tenants.where(Tenant.id == tenant_id)
    tenant_ids = [row.id for row in db.execute(tenants)]
    db.rollback()
    for tid in tenant_ids:
        if pairs_by_tenant is not None:
            pairs = set(pairs_by_tenant.get(tid, ()))
        else:
            assigned = (ESLDevice.tenant_id == tid, ESLDevice.store_id.isnot(None), ESLDevice.assigned_product_id.isnot(None))
            pairs = {(row.store_id, row.assigned_product_id) for row in db.execute(
                select(ESLDevice.store_id, ESLDevice.assigned_product_id).where(*assigned).distinct())}
            db.rollback()
        if not pairs:
            continue
        result["tenants"] += 1
        # 8A-SCALE-1G: části po PRODUKTECH (produkt × jeho prodejny) — produkt a jeho vstupy se načtou v jedné části,
        # ne v každé části znovu (po prodejnách: 500 různých produktů na část, 19 000 načtení na 3 000 produktů).
        ordered = sorted(pairs, key=lambda pair: (str(pair[1]), str(pair[0])))
        size = settings.PERIODIC_CHUNK
        for start in range(0, len(ordered), size):
            observations = _observe_chunk(db, tid, set(ordered[start:start + size]), now, result)
            if not db.execute(text("SELECT pg_try_advisory_xact_lock(:key, hashtext(:tenant))"),
                              {"key": _OBSERVE_LOCK_KEY, "tenant": str(tid)}).scalar():
                db.rollback()
                result["skipped_overlap"] += 1
                continue
            result["recorded"] += record_effective_prices(db, tid, observations, now=now)
            result["pairs"] += len(observations)
            result["chunks"] += 1
            db.commit()
    if result["recorded"]:
        logger.info("selling_prices_recorded", extra=result)
    return result


def _observe_chunk(db: Session, tenant_id: uuid.UUID, pairs: set, now: datetime, result: dict) -> list:
    """8A-SCALE-1G: vstupy části v krátké čtecí transakci, výsledné ceny spočítané MIMO transakci."""
    # 8A-SCALE-1G: čtení i výpočet ve VLASTNÍ session (objekty volajícího se neodpojí ani neexpirují).
    from app.db.session import SessionLocal

    read = SessionLocal()
    try:
        products = {product.id: product for product in read.query(Product).filter(
            Product.tenant_id == tenant_id, Product.id.in_({product_id for _store, product_id in pairs}))}
        prefetch = prefetch_pricing_inputs(read, tenant_id, pairs, now)
        prefetch_promotions(read, tenant_id, prefetch)
        read.expunge_all()
        read.rollback()
        observations = []
        for store_id, product_id in sorted(pairs, key=lambda pair: (str(pair[0]), str(pair[1]))):
            product = products.get(product_id)
            if product is None:
                continue                                  # produkt jiného tenantu / smazaný: cenovka se nevykreslí
            try:
                pricing = resolve_effective_pricing(read, tenant_id, store_id, product, now=now, prefetch=prefetch)
            except (PricingTenantMismatchError, InvalidBasePriceError):
                result["skipped_invalid_price"] += 1
                continue
            finally:
                if read.in_transaction():          # líné načtení (neplatná prodejna) — transakce skončí hned
                    read.expunge_all()
                    read.rollback()
            observations.append((store_id, product_id, pricing, product.currency))
        return observations
    finally:
        read.close()


_HISTORY = text("""
SELECT p.store_id, p.product_id, h.valid_from, h.price, h.is_promo, first.at AS started_at
FROM unnest(:stores, :products) AS p(store_id, product_id)
CROSS JOIN LATERAL (
    SELECT min(f.valid_from) AS at FROM selling_price_history f
    WHERE f.tenant_id = :tenant AND f.store_id = p.store_id AND f.product_id = p.product_id
) first
CROSS JOIN LATERAL (
    SELECT h.valid_from, h.price, h.is_promo FROM selling_price_history h
    WHERE h.tenant_id = :tenant AND h.store_id = p.store_id AND h.product_id = p.product_id AND h.valid_from <= :now
      AND h.valid_from >= COALESCE((
          SELECT max(b.valid_from) FROM selling_price_history b
          WHERE b.tenant_id = :tenant AND b.store_id = p.store_id AND b.product_id = p.product_id
            AND b.valid_from <= :since), CAST('-infinity' AS timestamptz))
) h
ORDER BY p.store_id, p.product_id, h.valid_from
""").bindparams(
    bindparam("stores", type_=ARRAY(PG_UUID(as_uuid=True))), bindparam("products", type_=ARRAY(PG_UUID(as_uuid=True))),
)


def load_price_history(db: Session, tenant_id: uuid.UUID, pairs, *, now: datetime) -> dict:
    """
    Historie ceny pro výpočet referenční ceny — MNOŽINOVĚ: jeden dotaz pro libovolný počet dvojic
    (prodejna, produkt). Vrací {(store_id, product_id): PriceHistory}; dvojice bez historie ve výsledku není.
    Čte řádky za PRICE_REFERENCE_LOOKBACK_DAYS a řádek platný na začátku tohoto období.
    """
    pairs = list(pairs)
    if not pairs:
        return {}
    rows = db.execute(_HISTORY, {
        "tenant": tenant_id, "now": now, "since": now - timedelta(days=settings.PRICE_REFERENCE_LOOKBACK_DAYS),
        "stores": [store_id for store_id, _ in pairs], "products": [product_id for _, product_id in pairs],
    })
    points: dict = {}
    started: dict = {}
    for row in rows:
        key = (row.store_id, row.product_id)
        points.setdefault(key, []).append(PricePoint(row.valid_from, row.price, row.is_promo))
        started[key] = row.started_at
    return {key: PriceHistory(tuple(values), started[key]) for key, values in points.items()}


def resolve_label_compliance(
    db: Session, tenant_id: uuid.UUID, store_id: uuid.UUID | None, product: Product, pricing: EffectivePricing, *,
    now: datetime,
) -> LabelCompliance | None:
    """
    Zákonné náležitosti jedné cenovky; None = tenant je nemá zapnuté (cenovka beze změny, žádný dotaz).
    Se zapnutými náležitostmi nejvýš JEDEN dotaz, a to jen pro akční cenu se zdrojem PLATFORM.
    """
    rules = compliance_rules(db, tenant_id)
    if not rules.enabled:
        return None
    history = None
    if store_id is not None and price_compliance.needs_history(product, pricing, rules):
        history = load_price_history(db, tenant_id, [(store_id, product.id)], now=now).get((store_id, product.id))
    return price_compliance.evaluate(product, pricing, rules, history=history, now=now)


_HISTORY_RETENTION = text("""
DELETE FROM selling_price_history WHERE id IN (
    SELECT h.id FROM selling_price_history h
    WHERE h.valid_from < :cutoff
      AND EXISTS (SELECT 1 FROM selling_price_history n
                  WHERE n.tenant_id = h.tenant_id AND n.store_id = h.store_id AND n.product_id = h.product_id
                    AND n.valid_from > h.valid_from AND n.valid_from <= :cutoff)
    LIMIT :batch)
""")


def apply_price_history_retention(db: Session, *, now: datetime | None = None, batch: int = 5000, max_batches: int = 20) -> dict:
    """Smaže řádky historie starší než retence (nejméně 3 roky), které k hranici retence už neplatily — cena platná
    na hranici retence zůstává. Po dávkách, commit na dávku."""
    now = now or datetime.now(timezone.utc)
    cutoff = now - timedelta(days=settings.SELLING_PRICE_HISTORY_RETENTION_DAYS)
    deleted = batches = 0
    for _ in range(max_batches):
        count = db.execute(_HISTORY_RETENTION, {"cutoff": cutoff, "batch": batch}).rowcount
        db.commit()
        deleted += count
        batches += 1
        if count < batch:
            break
    return {"deleted": deleted, "batches": batches, "cutoff": cutoff.isoformat(),
            "retention_days": settings.SELLING_PRICE_HISTORY_RETENTION_DAYS}
