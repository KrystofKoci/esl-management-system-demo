"""
PROMO-3A2: testy `app/services/pricing_service.py::resolve_effective_pricing`
(+ `get_base_price`). Čistě domain/resolver vrstva — ŽÁDNÉ HTTP, ŽÁDNÝ
process_job_item/render_template zapojení (ty se v této fázi nemění).

BASE (1-4) · CAMPAIGN STORE SCOPE (5-10) · CAMPAIGN PRODUCT SCOPE (11-13) ·
STATUS/TIME (14-20) · PRICE VALIDITY (21-24) · OVERLAP (25-27) ·
ERP FALLBACK (28-32) · CONTEXT CONSISTENCY (33-38) · UNIT PRICE (39-42) ·
TENANT ISOLATION (43-44)
"""
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from sqlalchemy.exc import IntegrityError

from app.models.campaign import CampaignBackground, CampaignStatus, PromotionCampaign, PromotionCampaignItem, PromotionCampaignStore
from app.models.esl import ESLTemplate
from app.models.product import Product, Promotion
from app.models.store import Store
from app.models.tenant import Tenant
from app.services.pricing_service import (
    EffectivePricingSource, InvalidBasePriceError, PricingTenantMismatchError, get_base_price, resolve_effective_pricing,
)

NOW = datetime.now(timezone.utc)


def _other_tenant(db):
    t = Tenant(name=f"Other {uuid.uuid4().hex[:6]}", slug=f"pricing-other-{uuid.uuid4().hex[:8]}")
    db.add(t)
    db.commit()
    db.refresh(t)
    return t


def _store(db, tenant, name="Store"):
    s = Store(tenant_id=tenant.id, name=name, city="Praha")
    db.add(s)
    db.commit()
    db.refresh(s)
    return s


def _product(db, tenant, *, base_price=Decimal("100.00"), unit_price=None, unit_price_unit=None, name="Produkt"):
    p = Product(
        tenant_id=tenant.id, name=name, base_price=base_price, currency="CZK",
        unit_price=unit_price, unit_price_unit=unit_price_unit,
    )
    db.add(p)
    db.commit()
    db.refresh(p)
    return p


def _template(db, tenant, name="Template"):
    t = ESLTemplate(tenant_id=tenant.id, name=name, display_width=296, display_height=128)
    db.add(t)
    db.commit()
    db.refresh(t)
    return t


def _campaign(db, tenant, *, status=CampaignStatus.SCHEDULED.value, starts_at=None, ends_at=None,
              background=CampaignBackground.YELLOW.value, template_id=None, display_options=None,
              created_at=None, name="Campaign"):
    c = PromotionCampaign(
        tenant_id=tenant.id, name=name, status=status,
        starts_at=starts_at or (NOW - timedelta(days=1)), ends_at=ends_at or (NOW + timedelta(days=1)),
        background=background, template_id=template_id, display_options=display_options or {},
    )
    if created_at is not None:
        c.created_at = created_at
    db.add(c)
    db.commit()
    db.refresh(c)
    return c


def _campaign_store(db, campaign, store):
    db.add(PromotionCampaignStore(campaign_id=campaign.id, tenant_id=campaign.tenant_id, store_id=store.id))
    db.commit()


def _campaign_item(db, campaign, product, promo_price):
    item = PromotionCampaignItem(campaign_id=campaign.id, tenant_id=campaign.tenant_id, product_id=product.id, promo_price=promo_price)
    db.add(item)
    db.commit()
    db.refresh(item)
    return item


def _full_campaign(db, tenant, store, product, promo_price, **kwargs):
    """Kampaň + store asociace + item pro jeden produkt/prodejnu — nejběžnější scénář testů."""
    campaign = _campaign(db, tenant, **kwargs)
    _campaign_store(db, campaign, store)
    item = _campaign_item(db, campaign, product, promo_price)
    return campaign, item


def _promotion(db, tenant, product, promo_price, *, starts_at=None, ends_at=None, is_active=True):
    p = Promotion(
        tenant_id=tenant.id, product_id=product.id, promo_price=promo_price,
        starts_at=starts_at or (NOW - timedelta(days=1)), ends_at=ends_at or (NOW + timedelta(days=1)), is_active=is_active,
    )
    db.add(p)
    db.commit()
    db.refresh(p)
    return p


# --- BASE -------------------------------------------------------------------------------------

def test_no_campaign_no_erp_resolves_base(db, tenant, store):
    product = _product(db, tenant)
    result = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)
    assert result.source == EffectivePricingSource.BASE.value
    assert result.effective_price == result.base_price


def test_base_price_preserved_exactly(db, tenant, store):
    product = _product(db, tenant, base_price=Decimal("123.45"))
    result = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)
    assert result.base_price == Decimal("123.45")
    assert result.effective_price == Decimal("123.45")


def test_invalid_non_positive_base_price_rejected(db, tenant, store):
    product = _product(db, tenant, base_price=Decimal("0.00"))
    with pytest.raises(InvalidBasePriceError):
        resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)


def test_product_wrong_tenant_cannot_resolve_foreign_pricing(db, tenant, store):
    other = _other_tenant(db)
    foreign_product = _product(db, other, base_price=Decimal("77.00"))
    with pytest.raises(PricingTenantMismatchError):
        resolve_effective_pricing(db, tenant.id, store.id, foreign_product, now=NOW)


# --- CAMPAIGN STORE SCOPE -----------------------------------------------------------------------

def test_campaign_store_a_applies_in_store_a(db, tenant):
    store_a = _store(db, tenant, "A")
    product = _product(db, tenant)
    _, item = _full_campaign(db, tenant, store_a, product, Decimal("50.00"))

    result = resolve_effective_pricing(db, tenant.id, store_a.id, product, now=NOW)
    assert result.source == EffectivePricingSource.CAMPAIGN.value
    assert result.campaign_item_id == item.id


def test_same_product_in_store_b_unaffected(db, tenant):
    store_a, store_b = _store(db, tenant, "A"), _store(db, tenant, "B")
    product = _product(db, tenant)
    _full_campaign(db, tenant, store_a, product, Decimal("50.00"))

    result = resolve_effective_pricing(db, tenant.id, store_b.id, product, now=NOW)
    assert result.source == EffectivePricingSource.BASE.value


def test_campaign_with_both_stores_applies_in_both(db, tenant):
    store_a, store_b = _store(db, tenant, "A"), _store(db, tenant, "B")
    product = _product(db, tenant)
    campaign = _campaign(db, tenant)
    _campaign_store(db, campaign, store_a)
    _campaign_store(db, campaign, store_b)
    _campaign_item(db, campaign, product, Decimal("50.00"))

    for store in (store_a, store_b):
        result = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)
        assert result.source == EffectivePricingSource.CAMPAIGN.value
        assert result.campaign_id == campaign.id


def test_store_id_none_does_not_use_campaign(db, tenant):
    store_a = _store(db, tenant, "A")
    product = _product(db, tenant)
    _full_campaign(db, tenant, store_a, product, Decimal("50.00"))

    result = resolve_effective_pricing(db, tenant.id, None, product, now=NOW)
    assert result.source == EffectivePricingSource.BASE.value


def test_foreign_tenant_store_cannot_use_campaign(db, tenant):
    other = _other_tenant(db)
    foreign_store = _store(db, other, "Foreign")
    product = _product(db, tenant)

    with pytest.raises(PricingTenantMismatchError):
        resolve_effective_pricing(db, tenant.id, foreign_store.id, product, now=NOW)


def test_campaign_missing_requested_store_not_used(db, tenant):
    store_a, store_c = _store(db, tenant, "A"), _store(db, tenant, "C")
    product = _product(db, tenant)
    _full_campaign(db, tenant, store_a, product, Decimal("50.00"))

    result = resolve_effective_pricing(db, tenant.id, store_c.id, product, now=NOW)
    assert result.source == EffectivePricingSource.BASE.value


# --- CAMPAIGN PRODUCT SCOPE ----------------------------------------------------------------------

def test_selected_product_applies(db, tenant, store):
    product = _product(db, tenant)
    _, item = _full_campaign(db, tenant, store, product, Decimal("60.00"))
    result = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)
    assert result.source == EffectivePricingSource.CAMPAIGN.value
    assert result.campaign_item_id == item.id


def test_another_product_unaffected(db, tenant, store):
    product = _product(db, tenant, name="P1")
    other_product = _product(db, tenant, name="P2")
    _full_campaign(db, tenant, store, product, Decimal("60.00"))

    result = resolve_effective_pricing(db, tenant.id, store.id, other_product, now=NOW)
    assert result.source == EffectivePricingSource.BASE.value


def test_multiple_items_return_correct_per_product_promo_price(db, tenant, store):
    p1, p2 = _product(db, tenant, name="P1"), _product(db, tenant, name="P2")
    campaign = _campaign(db, tenant)
    _campaign_store(db, campaign, store)
    _campaign_item(db, campaign, p1, Decimal("10.00"))
    _campaign_item(db, campaign, p2, Decimal("20.00"))

    r1 = resolve_effective_pricing(db, tenant.id, store.id, p1, now=NOW)
    r2 = resolve_effective_pricing(db, tenant.id, store.id, p2, now=NOW)
    assert r1.effective_price == Decimal("10.00")
    assert r2.effective_price == Decimal("20.00")


# --- STATUS/TIME ----------------------------------------------------------------------------------

def test_draft_campaign_ignored(db, tenant, store):
    product = _product(db, tenant)
    _full_campaign(db, tenant, store, product, Decimal("50.00"), status=CampaignStatus.DRAFT.value)
    result = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)
    assert result.source == EffectivePricingSource.BASE.value


def test_cancelled_campaign_ignored(db, tenant, store):
    product = _product(db, tenant)
    _full_campaign(db, tenant, store, product, Decimal("50.00"), status=CampaignStatus.CANCELLED.value)
    result = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)
    assert result.source == EffectivePricingSource.BASE.value


def test_future_scheduled_campaign_ignored(db, tenant, store):
    product = _product(db, tenant)
    _full_campaign(
        db, tenant, store, product, Decimal("50.00"),
        starts_at=NOW + timedelta(days=1), ends_at=NOW + timedelta(days=2),
    )
    result = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)
    assert result.source == EffectivePricingSource.BASE.value


def test_starts_at_equal_now_applies(db, tenant, store):
    product = _product(db, tenant)
    _full_campaign(db, tenant, store, product, Decimal("50.00"), starts_at=NOW, ends_at=NOW + timedelta(days=1))
    result = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)
    assert result.source == EffectivePricingSource.CAMPAIGN.value


def test_ends_at_equal_now_does_not_apply(db, tenant, store):
    product = _product(db, tenant)
    _full_campaign(db, tenant, store, product, Decimal("50.00"), starts_at=NOW - timedelta(days=1), ends_at=NOW)
    result = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)
    assert result.source == EffectivePricingSource.BASE.value


def test_expired_campaign_ignored(db, tenant, store):
    product = _product(db, tenant)
    _full_campaign(
        db, tenant, store, product, Decimal("50.00"),
        starts_at=NOW - timedelta(days=5), ends_at=NOW - timedelta(days=1),
    )
    result = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)
    assert result.source == EffectivePricingSource.BASE.value


def test_naive_now_rejected(db, tenant, store):
    product = _product(db, tenant)
    with pytest.raises(ValueError):
        resolve_effective_pricing(db, tenant.id, store.id, product, now=datetime(2026, 1, 1))


# --- PRICE VALIDITY --------------------------------------------------------------------------------

def test_db_check_prevents_persisting_non_positive_promo_price(db, tenant, store):
    """Dokumentuje DB prevenci (bod 21): CHECK promo_price > 0 na úrovni DB (PROMO-3A1)
    znemožňuje vůbec vytvořit neplatnou položku — resolver navíc filtruje `promo_price > 0`
    v SQL jako obranu do hloubky, i kdyby to DB CHECK v budoucnu neplatilo."""
    product = _product(db, tenant)
    campaign = _campaign(db, tenant)
    _campaign_store(db, campaign, store)
    bad_item = PromotionCampaignItem(campaign_id=campaign.id, tenant_id=tenant.id, product_id=product.id, promo_price=Decimal("0.00"))
    db.add(bad_item)
    with pytest.raises(IntegrityError):
        db.commit()
    db.rollback()


def test_promo_equal_base_ignored(db, tenant, store):
    product = _product(db, tenant, base_price=Decimal("100.00"))
    _full_campaign(db, tenant, store, product, Decimal("100.00"))
    result = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)
    assert result.source == EffectivePricingSource.BASE.value


def test_promo_greater_than_base_ignored(db, tenant, store):
    product = _product(db, tenant, base_price=Decimal("100.00"))
    _full_campaign(db, tenant, store, product, Decimal("150.00"))
    result = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)
    assert result.source == EffectivePricingSource.BASE.value


def test_valid_older_campaign_wins_when_newer_candidate_has_invalid_promo(db, tenant, store):
    product = _product(db, tenant, base_price=Decimal("100.00"))
    older = _campaign(db, tenant, starts_at=NOW - timedelta(days=5), ends_at=NOW + timedelta(days=5), name="Older valid")
    _campaign_store(db, older, store)
    older_item = _campaign_item(db, older, product, Decimal("80.00"))

    newer = _campaign(db, tenant, starts_at=NOW - timedelta(days=1), ends_at=NOW + timedelta(days=5), name="Newer invalid")
    _campaign_store(db, newer, store)
    _campaign_item(db, newer, product, Decimal("100.00"))  # promo == base -> invalid, must not shadow `older`

    result = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)
    assert result.source == EffectivePricingSource.CAMPAIGN.value
    assert result.campaign_id == older.id
    assert result.campaign_item_id == older_item.id


# --- OVERLAP ----------------------------------------------------------------------------------

def test_latest_starts_at_wins(db, tenant, store):
    product = _product(db, tenant)
    earlier = _campaign(db, tenant, starts_at=NOW - timedelta(days=5), ends_at=NOW + timedelta(days=5), name="Earlier")
    _campaign_store(db, earlier, store)
    _campaign_item(db, earlier, product, Decimal("70.00"))

    later = _campaign(db, tenant, starts_at=NOW - timedelta(days=1), ends_at=NOW + timedelta(days=5), name="Later")
    _campaign_store(db, later, store)
    later_item = _campaign_item(db, later, product, Decimal("60.00"))

    result = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)
    assert result.campaign_id == later.id
    assert result.campaign_item_id == later_item.id


def test_latest_starts_at_wins_regardless_of_price_and_insertion_order(db, tenant, store):
    """PROMO-3A9 bod 1: `test_latest_starts_at_wins` výše vkládá kampaň s pozdějším
    starts_at AŽ DRUHOU (insertion order == starts_at order), takže sama o sobě
    nevylučuje, že by vítězství bylo dané pořadím vložení/created_at místo
    starts_at. Tady je pořadí vložení schválně OBRÁCENÉ (kampaň s pozdějším
    starts_at se commitne PRVNÍ, tedy má nižší created_at) a navíc má NIŽŠÍ
    promo_price, aby žádný z těchto vedlejších faktorů nemohl vysvětlit
    výsledek — vítězí čistě podle starts_at.

    (`PromotionCampaign.id` je náhodné UUID, ne sekvenční — insertion pořadí
    tedy záměrně NEporovnáváme přes id, jen přes created_at.)
    """
    product = _product(db, tenant, base_price=Decimal("100.00"))

    later = _campaign(db, tenant, starts_at=NOW - timedelta(days=1), ends_at=NOW + timedelta(days=5), name="Later-inserted-first")
    _campaign_store(db, later, store)
    later_item = _campaign_item(db, later, product, Decimal("60.00"))

    earlier = _campaign(db, tenant, starts_at=NOW - timedelta(days=5), ends_at=NOW + timedelta(days=5), name="Earlier-inserted-second")
    _campaign_store(db, earlier, store)
    _campaign_item(db, earlier, product, Decimal("90.00"))  # vyšší (méně výhodná) cena i pozdější insert/created_at

    assert later.created_at <= earlier.created_at

    result = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)
    assert result.campaign_id == later.id
    assert result.campaign_item_id == later_item.id
    assert result.effective_price == Decimal("60.00")


def test_same_starts_at_latest_created_at_wins(db, tenant, store):
    product = _product(db, tenant)
    shared_starts_at = NOW - timedelta(days=1)
    t0 = datetime(2026, 1, 1, tzinfo=timezone.utc)

    c1 = _campaign(db, tenant, starts_at=shared_starts_at, ends_at=NOW + timedelta(days=5), created_at=t0, name="C1")
    _campaign_store(db, c1, store)
    _campaign_item(db, c1, product, Decimal("70.00"))

    c2 = _campaign(db, tenant, starts_at=shared_starts_at, ends_at=NOW + timedelta(days=5), created_at=t0 + timedelta(seconds=1), name="C2")
    _campaign_store(db, c2, store)
    item2 = _campaign_item(db, c2, product, Decimal("60.00"))

    result = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)
    assert result.campaign_id == c2.id
    assert result.campaign_item_id == item2.id


def test_same_starts_at_and_created_at_deterministic_id_tiebreak(db, tenant, store):
    product = _product(db, tenant)
    shared_starts_at = NOW - timedelta(days=1)
    shared_created_at = datetime(2026, 1, 1, tzinfo=timezone.utc)

    c1 = _campaign(db, tenant, starts_at=shared_starts_at, ends_at=NOW + timedelta(days=5), created_at=shared_created_at, name="C1")
    _campaign_store(db, c1, store)
    item1 = _campaign_item(db, c1, product, Decimal("70.00"))

    c2 = _campaign(db, tenant, starts_at=shared_starts_at, ends_at=NOW + timedelta(days=5), created_at=shared_created_at, name="C2")
    _campaign_store(db, c2, store)
    item2 = _campaign_item(db, c2, product, Decimal("60.00"))

    winner_campaign, winner_item = (c1, item1) if c1.id > c2.id else (c2, item2)
    result = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)
    assert result.campaign_id == winner_campaign.id
    assert result.campaign_item_id == winner_item.id


# --- ERP FALLBACK -----------------------------------------------------------------------------

def test_no_manual_campaign_valid_erp_promotion_resolves_erp(db, tenant, store):
    product = _product(db, tenant)
    promo = _promotion(db, tenant, product, Decimal("80.00"))
    result = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)
    assert result.source == EffectivePricingSource.ERP_PROMOTION.value
    assert result.promotion_id == promo.id


def test_valid_manual_campaign_and_erp_promotion_campaign_wins(db, tenant, store):
    product = _product(db, tenant, base_price=Decimal("100.00"))
    _promotion(db, tenant, product, Decimal("80.00"))
    _, item = _full_campaign(db, tenant, store, product, Decimal("70.00"))

    result = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)
    assert result.source == EffectivePricingSource.CAMPAIGN.value
    assert result.campaign_item_id == item.id
    assert result.promotion_id is None


def test_campaign_in_another_store_falls_back_to_erp(db, tenant):
    store_a, store_b = _store(db, tenant, "A"), _store(db, tenant, "B")
    product = _product(db, tenant, base_price=Decimal("100.00"))
    promo = _promotion(db, tenant, product, Decimal("80.00"))
    _full_campaign(db, tenant, store_a, product, Decimal("70.00"))

    result = resolve_effective_pricing(db, tenant.id, store_b.id, product, now=NOW)
    assert result.source == EffectivePricingSource.ERP_PROMOTION.value
    assert result.promotion_id == promo.id


def test_store_id_none_with_erp_promotion_resolves_erp(db, tenant):
    product = _product(db, tenant)
    promo = _promotion(db, tenant, product, Decimal("80.00"))
    result = resolve_effective_pricing(db, tenant.id, None, product, now=NOW)
    assert result.source == EffectivePricingSource.ERP_PROMOTION.value
    assert result.promotion_id == promo.id


def test_invalid_expired_manual_campaign_does_not_block_erp(db, tenant, store):
    product = _product(db, tenant, base_price=Decimal("100.00"))
    promo = _promotion(db, tenant, product, Decimal("80.00"))
    _full_campaign(
        db, tenant, store, product, Decimal("70.00"),
        starts_at=NOW - timedelta(days=5), ends_at=NOW - timedelta(days=1),  # expired
    )

    result = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)
    assert result.source == EffectivePricingSource.ERP_PROMOTION.value
    assert result.promotion_id == promo.id


# --- CONTEXT CONSISTENCY ----------------------------------------------------------------------

def test_campaign_context_fields_all_come_from_same_winning_campaign(db, tenant, store):
    product = _product(db, tenant, base_price=Decimal("100.00"))
    template = _template(db, tenant)
    campaign, item = _full_campaign(
        db, tenant, store, product, Decimal("70.00"),
        background=CampaignBackground.RED.value, template_id=template.id, display_options={"foo": "bar"},
    )

    result = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)
    assert result.campaign_id == campaign.id
    assert result.campaign_item_id == item.id
    assert result.template_id == template.id
    assert result.background == CampaignBackground.RED.value
    assert result.display_options == {"foo": "bar"}


def test_effective_price_equals_winning_campaign_item_promo_price(db, tenant, store):
    product = _product(db, tenant)
    _, item = _full_campaign(db, tenant, store, product, Decimal("42.42"))
    result = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)
    assert result.effective_price == item.promo_price == Decimal("42.42")


def test_discount_percent_5550_to_4440_is_20(db, tenant, store):
    product = _product(db, tenant, base_price=Decimal("55.50"))
    _full_campaign(db, tenant, store, product, Decimal("44.40"))
    result = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)
    assert result.discount_percent == 20


def test_base_discount_percent_is_zero(db, tenant, store):
    product = _product(db, tenant)
    result = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)
    assert result.source == EffectivePricingSource.BASE.value
    assert result.discount_percent == 0


def test_erp_promotion_id_populated_campaign_ids_empty(db, tenant, store):
    product = _product(db, tenant)
    promo = _promotion(db, tenant, product, Decimal("80.00"))
    result = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)
    assert result.promotion_id == promo.id
    assert result.campaign_id is None
    assert result.campaign_item_id is None


def test_base_has_no_campaign_or_promotion_ids(db, tenant, store):
    product = _product(db, tenant)
    result = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)
    assert result.campaign_id is None
    assert result.campaign_item_id is None
    assert result.promotion_id is None


# --- UNIT PRICE -------------------------------------------------------------------------------

def test_base_returns_product_unit_price_exactly(db, tenant, store):
    product = _product(db, tenant, unit_price=Decimal("12.34"), unit_price_unit="1 kg")
    result = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)
    assert result.source == EffectivePricingSource.BASE.value
    assert result.unit_price_effective == Decimal("12.34")


def test_promo_scales_unit_price_by_effective_over_base_ratio(db, tenant, store):
    product = _product(db, tenant, base_price=Decimal("100.00"), unit_price=Decimal("10.00"), unit_price_unit="1 kg")
    _full_campaign(db, tenant, store, product, Decimal("50.00"))
    result = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)
    assert result.unit_price_effective == Decimal("5.00")


def test_unit_price_none_remains_none(db, tenant, store):
    product = _product(db, tenant, unit_price=None)
    _full_campaign(db, tenant, store, product, Decimal("50.00"))
    result = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)
    assert result.unit_price_effective is None


def test_prices_are_decimal_no_float_drift(db, tenant, store):
    product = _product(db, tenant, base_price=Decimal("100.00"), unit_price=Decimal("10.00"))
    _full_campaign(db, tenant, store, product, Decimal("33.33"))
    result = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)
    assert isinstance(result.base_price, Decimal)
    assert isinstance(result.effective_price, Decimal)
    assert isinstance(result.unit_price_effective, Decimal)


# --- TENANT ISOLATION --------------------------------------------------------------------------

def test_foreign_campaign_template_cannot_leak_into_returned_context(db, tenant, store):
    other = _other_tenant(db)
    other_store = _store(db, other, "Foreign store")
    other_product = _product(db, other, name="Foreign product")
    foreign_template = _template(db, other, "Foreign template")
    _full_campaign(db, other, other_store, other_product, Decimal("10.00"), template_id=foreign_template.id)

    product = _product(db, tenant)  # tenant's own, unrelated product
    result = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)

    assert result.source == EffectivePricingSource.BASE.value
    assert result.campaign_id is None
    assert result.template_id is None


def test_mirrored_setups_in_two_tenants_stay_isolated(db, tenant, store):
    other = _other_tenant(db)
    other_store = _store(db, other, "Mirror store")

    product_a = _product(db, tenant, base_price=Decimal("100.00"), name="Mirrored product")
    campaign_a, item_a = _full_campaign(db, tenant, store, product_a, Decimal("50.00"), name="Mirrored campaign")

    product_b = _product(db, other, base_price=Decimal("100.00"), name="Mirrored product")
    campaign_b, item_b = _full_campaign(db, other, other_store, product_b, Decimal("50.00"), name="Mirrored campaign")

    result_a = resolve_effective_pricing(db, tenant.id, store.id, product_a, now=NOW)
    result_b = resolve_effective_pricing(db, other.id, other_store.id, product_b, now=NOW)

    assert result_a.campaign_id == campaign_a.id and result_a.campaign_item_id == item_a.id
    assert result_b.campaign_id == campaign_b.id and result_b.campaign_item_id == item_b.id
    assert result_a.campaign_id != result_b.campaign_id


# --- get_base_price (direct) -------------------------------------------------------------------

def test_get_base_price_rejects_wrong_tenant_store_directly(db, tenant):
    other = _other_tenant(db)
    foreign_store = _store(db, other, "Foreign")
    product = _product(db, tenant)
    with pytest.raises(PricingTenantMismatchError):
        get_base_price(db, tenant.id, foreign_store.id, product)


def test_get_base_price_accepts_none_store(db, tenant):
    product = _product(db, tenant, base_price=Decimal("42.00"))
    assert get_base_price(db, tenant.id, None, product) == Decimal("42.00")
