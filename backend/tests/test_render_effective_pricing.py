"""
PROMO-3A3A: testy kanonické (EffectivePricing) rendering cesty v render_service.py
— pozadí/kontrast, bindingy, viditelnost (+ display_options), rendered_data
snapshot a `build_render_fingerprint`. Plus regrese: existující LEGACY (Promotion)
cesta zůstává beze změny.

Většina testů je čistý unit test (SimpleNamespace product/template_version +
ručně sestavený `EffectivePricing`, bez DB) — stejná konvence jako
test_render_promo_bindings.py. Testy v sekci "INTEGRATION" použijí skutečný
`resolve_effective_pricing` (DB fixtures `db`/`tenant`/`store`), aby dokázaly,
že renderer je konzumovatelný přímo z 3A2 výstupu (bod 9 zadání).

Spouštění: `docker compose exec backend python -m pytest tests/test_render_effective_pricing.py -v`
"""
import io
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest
from PIL import Image

from app.models.campaign import CampaignBackground, CampaignStatus, PromotionCampaign, PromotionCampaignItem, PromotionCampaignStore
from app.models.esl import ESLTemplate
from app.models.product import Product, Promotion
from app.services.pricing_service import EffectivePricing, EffectivePricingSource, resolve_effective_pricing
from app.services.render_service import build_render_fingerprint, render_template

W, H = 296, 128
NOW = datetime.now(timezone.utc)


# --- fixtures / helpers -------------------------------------------------------------------

def _product(**over):
    base = dict(
        id="p1", name="Chléb kváskový 500 g", base_price=Decimal("100.00"), currency="CZK",
        ean="8591234567890", unit_price=None, unit_price_unit=None, image_url=None,
    )
    base.update(over)
    return SimpleNamespace(**base)


def _template_version(elements, template_version_id=None):
    return SimpleNamespace(id=template_version_id or uuid.uuid4(), elements=elements)


def _pricing(**over):
    base = dict(
        base_price=Decimal("100.00"), effective_price=Decimal("100.00"),
        source=EffectivePricingSource.BASE.value, promo_active=False,
        campaign_id=None, campaign_item_id=None, promotion_id=None,
        starts_at=None, ends_at=None,
        background=CampaignBackground.WHITE.value, display_options={}, template_id=None,
        discount_percent=0, unit_price_effective=None,
    )
    base.update(over)
    return EffectivePricing(**base)


def _campaign_pricing(**over):
    """Aktivní CAMPAIGN EffectivePricing s rozumnými výchozími hodnotami."""
    base = dict(
        base_price=Decimal("100.00"), effective_price=Decimal("75.00"),
        source=EffectivePricingSource.CAMPAIGN.value, promo_active=True,
        campaign_id=uuid.uuid4(), campaign_item_id=uuid.uuid4(), promotion_id=None,
        starts_at=NOW - timedelta(days=1), ends_at=NOW + timedelta(days=1),
        background=CampaignBackground.YELLOW.value, display_options={}, template_id=None,
        discount_percent=25, unit_price_effective=None,
    )
    base.update(over)
    return EffectivePricing(**base)


def _el(**over):
    base = dict(type="TEXT", x=8, y=8, width=280, height=100, font="default", size=20, alignment="left",
                data_binding=None, visibility_condition=None, static_text=None)
    base.update(over)
    return base


def _render(elements, product=None, pricing=None, promotion=None, template_version_id=None, **kwargs):
    tv = _template_version(elements, template_version_id)
    png, snapshot = render_template(tv, product or _product(), promotion, W, H, pricing=pricing, **kwargs)
    return Image.open(io.BytesIO(png)).convert("RGB"), snapshot


def _has_pixel_color(img: Image.Image, color: tuple[int, int, int]) -> bool:
    # Anti-aliasing dává na okrajích glyfů mezistupně (např. (254,254,0)) — proto
    # NEkontrolujeme "první odlišný pixel", ale jestli se plná barva inkoustu
    # (uprostřed tahů písma) v obraze vůbec vyskytuje.
    return any(c == color for _, c in img.getcolors(maxcolors=200000))


# --- BACKGROUND -----------------------------------------------------------------------------

def test_base_pricing_renders_white_background():
    img, _ = _render([], pricing=_pricing())
    assert img.getpixel((0, 0)) == (255, 255, 255)


def test_campaign_yellow_renders_yellow_background():
    img, _ = _render([], pricing=_campaign_pricing(background=CampaignBackground.YELLOW.value))
    assert img.getpixel((0, 0)) == (255, 255, 0)


def test_campaign_red_renders_red_background():
    img, _ = _render([], pricing=_campaign_pricing(background=CampaignBackground.RED.value))
    assert img.getpixel((0, 0)) == (255, 0, 0)


def test_yellow_background_uses_black_default_text():
    img, _ = _render(
        [_el(static_text="Ag 129", size=40)],
        pricing=_campaign_pricing(background=CampaignBackground.YELLOW.value),
    )
    assert _has_pixel_color(img, (0, 0, 0))


def test_red_background_uses_white_default_text():
    img, _ = _render(
        [_el(static_text="Ag 129", size=40)],
        pricing=_campaign_pricing(background=CampaignBackground.RED.value),
    )
    assert _has_pixel_color(img, (255, 255, 255))


def test_background_override_lets_caller_supply_already_resolved_background():
    # Bod 7: renderer sám ESLDevice nedotazuje, ale caller (budoucí 3A3B) může
    # předat už vyřešené pozadí (např. downgrade na WHITE pro monochrom).
    img, snapshot = _render(
        [], pricing=_campaign_pricing(background=CampaignBackground.RED.value), background_override="WHITE",
    )
    assert img.getpixel((0, 0)) == (255, 255, 255)
    assert snapshot["background_requested"] == "RED"
    assert snapshot["background_applied"] == "WHITE"


# --- BINDINGS ---------------------------------------------------------------------------------

def test_price_binding_uses_effective_price():
    pricing = _campaign_pricing(effective_price=Decimal("44.40"))
    _, snapshot = _render([_el(data_binding="PRICE")], pricing=pricing)
    assert snapshot["elements"][0]["text"] == "44.40 CZK"


def test_original_price_binding_uses_base_price_during_promo():
    pricing = _campaign_pricing(base_price=Decimal("100.00"), effective_price=Decimal("75.00"))
    _, snapshot = _render([_el(data_binding="ORIGINAL_PRICE")], pricing=pricing)
    assert snapshot["elements"][0]["text"] == "100.00 CZK"


def test_original_price_binding_empty_text_without_active_promo():
    _, snapshot = _render([_el(data_binding="ORIGINAL_PRICE")], pricing=_pricing())
    assert snapshot["elements"][0]["text"] == ""


def test_discount_percent_binding_uses_effective_pricing_value():
    pricing = _campaign_pricing(discount_percent=20)
    _, snapshot = _render([_el(data_binding="DISCOUNT_PERCENT")], pricing=pricing)
    assert snapshot["elements"][0]["text"] == "-20 %"


def test_unit_price_binding_uses_unit_price_effective_not_product_unit_price():
    product = _product(unit_price=Decimal("41.06"), unit_price_unit="1 kg")
    pricing = _campaign_pricing(unit_price_effective=Decimal("32.85"))
    _, snapshot = _render([_el(data_binding="UNIT_PRICE")], product=product, pricing=pricing)
    assert snapshot["elements"][0]["text"] == "32.85 CZK/1 kg"
    assert "41.06" not in snapshot["elements"][0]["text"]


def test_promotion_date_binding_uses_pricing_ends_at():
    ends = datetime(2026, 12, 24, tzinfo=timezone.utc)
    pricing = _campaign_pricing(ends_at=ends)
    _, snapshot = _render([_el(data_binding="PROMOTION_DATE")], pricing=pricing)
    assert snapshot["elements"][0]["text"] == ends.strftime("%d.%m.%Y")


def test_ean_binding_unchanged_on_pricing_path():
    product = _product(ean="8591234567890")
    _, snapshot = _render([_el(data_binding="EAN")], product=product, pricing=_pricing())
    assert snapshot["elements"][0]["text"] == "8591234567890"


def test_name_and_static_text_unchanged_on_pricing_path():
    product = _product(name="Testovací produkt")
    _, snapshot = _render(
        [_el(data_binding="PRODUCT_NAME"), _el(static_text="AKCE")], product=product, pricing=_pricing(),
    )
    texts = [e["text"] for e in snapshot["elements"]]
    assert product.name in texts
    assert "AKCE" in texts


# --- VISIBILITY ---------------------------------------------------------------------------------

def test_promotion_exists_false_for_base():
    _, snapshot = _render([_el(visibility_condition="promotion.exists", static_text="AKCE")], pricing=_pricing())
    assert snapshot["elements"] == []


def test_promotion_exists_true_for_campaign():
    _, snapshot = _render([_el(visibility_condition="promotion.exists", static_text="AKCE")], pricing=_campaign_pricing())
    assert snapshot["elements"][0]["text"] == "AKCE"


def test_promotion_exists_true_for_erp_promotion():
    pricing = _pricing(
        source=EffectivePricingSource.ERP_PROMOTION.value, promo_active=True,
        effective_price=Decimal("80.00"), promotion_id=uuid.uuid4(), discount_percent=20,
    )
    _, snapshot = _render([_el(visibility_condition="promotion.exists", static_text="AKCE")], pricing=pricing)
    assert snapshot["elements"][0]["text"] == "AKCE"


def test_discount_exists_requires_positive_discount_percent():
    zero_percent = _campaign_pricing(discount_percent=0)
    _, snapshot = _render([_el(visibility_condition="discount.exists", static_text="dříve")], pricing=zero_percent)
    assert snapshot["elements"] == []

    positive_percent = _campaign_pricing(discount_percent=1)
    _, snapshot2 = _render([_el(visibility_condition="discount.exists", static_text="dříve")], pricing=positive_percent)
    assert snapshot2["elements"][0]["text"] == "dříve"


def test_display_options_false_suppresses_corresponding_element():
    pricing = _campaign_pricing(display_options={"show_original_price": False})
    _, snapshot = _render([_el(data_binding="ORIGINAL_PRICE")], pricing=pricing)
    assert snapshot["elements"] == []


def test_display_options_show_discount_false_suppresses_discount_percent():
    pricing = _campaign_pricing(display_options={"show_discount": False})
    _, snapshot = _render([_el(data_binding="DISCOUNT_PERCENT")], pricing=pricing)
    assert snapshot["elements"] == []


def test_display_options_show_ean_false_suppresses_ean_element():
    pricing = _campaign_pricing(display_options={"show_ean": False})
    _, snapshot = _render([_el(data_binding="EAN", visibility_condition="ean.exists")], pricing=pricing)
    assert snapshot["elements"] == []


def test_display_options_absent_key_preserves_template_visibility():
    pricing = _campaign_pricing(display_options={})
    _, snapshot = _render([_el(data_binding="ORIGINAL_PRICE")], pricing=pricing)
    assert snapshot["elements"][0]["text"] == "100.00 CZK"


def test_display_options_true_preserves_normal_visibility():
    pricing = _campaign_pricing(display_options={"show_original_price": True})
    _, snapshot = _render([_el(data_binding="ORIGINAL_PRICE")], pricing=pricing)
    assert snapshot["elements"][0]["text"] == "100.00 CZK"


def test_display_options_never_override_unrelated_element():
    # show_original_price=False nesmí ovlivnit PRICE element.
    pricing = _campaign_pricing(display_options={"show_original_price": False})
    _, snapshot = _render([_el(data_binding="PRICE")], pricing=pricing)
    assert snapshot["elements"][0]["text"] == "75.00 CZK"


# --- SNAPSHOT -----------------------------------------------------------------------------------

def test_rendered_data_contains_pricing_source():
    _, snapshot = _render([], pricing=_campaign_pricing())
    assert snapshot["pricing_source"] == "CAMPAIGN"


def test_rendered_data_campaign_ids_populated_for_campaign():
    campaign_id, item_id = uuid.uuid4(), uuid.uuid4()
    pricing = _campaign_pricing(campaign_id=campaign_id, campaign_item_id=item_id)
    _, snapshot = _render([], pricing=pricing)
    assert snapshot["campaign_id"] == str(campaign_id)
    assert snapshot["campaign_item_id"] == str(item_id)
    assert snapshot["promotion_id"] is None


def test_rendered_data_promotion_id_populated_for_erp():
    promo_id = uuid.uuid4()
    pricing = _pricing(
        source=EffectivePricingSource.ERP_PROMOTION.value, promo_active=True,
        effective_price=Decimal("80.00"), promotion_id=promo_id, discount_percent=20,
    )
    _, snapshot = _render([], pricing=pricing)
    assert snapshot["promotion_id"] == str(promo_id)
    assert snapshot["campaign_id"] is None
    assert snapshot["campaign_item_id"] is None


def test_rendered_data_base_has_no_promo_or_campaign_ids():
    _, snapshot = _render([], pricing=_pricing())
    assert snapshot["campaign_id"] is None
    assert snapshot["campaign_item_id"] is None
    assert snapshot["promotion_id"] is None


def test_rendered_data_values_are_json_serializable():
    import json
    pricing = _campaign_pricing(
        unit_price_effective=Decimal("32.85"), starts_at=NOW - timedelta(days=1), ends_at=NOW + timedelta(days=1),
    )
    _, snapshot = _render([], product=_product(id=uuid.uuid4()), pricing=pricing)
    json.dumps(snapshot)  # nesmí vyhodit TypeError


def test_rendered_data_includes_template_version_id_and_display_options():
    tv_id = uuid.uuid4()
    pricing = _campaign_pricing(display_options={"show_ean": False})
    _, snapshot = _render([], pricing=pricing, template_version_id=tv_id)
    assert snapshot["template_version_id"] == str(tv_id)
    assert snapshot["display_options"] == {"show_ean": False}


# --- FINGERPRINT ---------------------------------------------------------------------------------

def _fp(pricing, **over):
    kwargs = dict(
        product_id="p1", pricing=pricing, template_version_id="tv1", background_applied=pricing.background,
    )
    kwargs.update(over)
    return build_render_fingerprint(**kwargs)


def test_fingerprint_identical_input_gives_identical_fingerprint():
    pricing = _campaign_pricing()
    assert _fp(pricing) == _fp(pricing)


def test_fingerprint_changes_when_price_changes():
    a = _campaign_pricing(effective_price=Decimal("75.00"))
    b = _campaign_pricing(effective_price=Decimal("70.00"), campaign_id=a.campaign_id, campaign_item_id=a.campaign_item_id)
    assert _fp(a) != _fp(b)


def test_fingerprint_changes_when_template_version_changes():
    pricing = _campaign_pricing()
    assert _fp(pricing, template_version_id="tv1") != _fp(pricing, template_version_id="tv2")


def test_fingerprint_changes_when_background_changes_yellow_to_red():
    pricing = _campaign_pricing()
    assert _fp(pricing, background_applied="YELLOW") != _fp(pricing, background_applied="RED")


def test_fingerprint_changes_when_campaign_identity_changes_even_if_price_identical():
    same_price = Decimal("75.00")
    a = _campaign_pricing(effective_price=same_price, campaign_id=uuid.uuid4(), campaign_item_id=uuid.uuid4())
    b = _campaign_pricing(effective_price=same_price, campaign_id=uuid.uuid4(), campaign_item_id=uuid.uuid4())
    assert _fp(a) != _fp(b)


def test_fingerprint_changes_when_display_options_change():
    pricing = _campaign_pricing()
    assert _fp(pricing, display_options={"show_ean": True}) != _fp(pricing, display_options={"show_ean": False})


def test_fingerprint_unaffected_by_dict_key_ordering():
    pricing = _campaign_pricing()
    a = _fp(pricing, display_options={"show_ean": True, "show_discount": False})
    b = _fp(pricing, display_options={"show_discount": False, "show_ean": True})
    assert a == b


def test_fingerprint_is_64_lowercase_hex_chars():
    fp = _fp(_campaign_pricing())
    assert len(fp) == 64
    assert fp == fp.lower()
    int(fp, 16)  # musí být platný hex


# --- BACKWARD COMPATIBILITY -----------------------------------------------------------------------

def test_legacy_promotion_object_still_renders():
    product = _product(unit_price=Decimal("25.00"), unit_price_unit="1 kg")
    promotion = SimpleNamespace(id="promo-1", promo_price=Decimal("75.00"), ends_at=None)
    elements = [_el(data_binding="PRICE"), _el(data_binding="ORIGINAL_PRICE", visibility_condition="discount.exists")]
    tv = _template_version(elements)

    png, snapshot = render_template(tv, product, promotion, W, H)  # pricing=None (výchozí)

    texts = [e["text"] for e in snapshot["elements"]]
    assert "75.00 CZK" in texts
    assert "100.00 CZK" in texts
    assert "pricing_source" not in snapshot  # legacy snapshot beze změny


def test_existing_basic_template_rendering_remains_compatible():
    from app.seed import BASIC_TEMPLATE_ELEMENTS
    product = _product(unit_price=Decimal("25.00"), unit_price_unit="1 kg")
    tv = _template_version(BASIC_TEMPLATE_ELEMENTS)
    _, snapshot = render_template(tv, product, None, W, H)
    texts = [e["text"] for e in snapshot["elements"]]
    assert product.name in texts and "100.00 CZK" in texts and product.ean in texts


def test_existing_promo_template_rendering_remains_compatible():
    from app.seed import PROMO_TEMPLATE_ELEMENTS
    product = _product(unit_price=Decimal("25.00"), unit_price_unit="1 kg")
    promotion = SimpleNamespace(id="promo-1", promo_price=Decimal("75.00"), ends_at=None)
    tv = _template_version(PROMO_TEMPLATE_ELEMENTS)
    _, snapshot = render_template(tv, product, promotion, W, H)
    texts = [e["text"] for e in snapshot["elements"]]
    assert "AKCE" in texts and "-25 %" in texts and "75.00 CZK" in texts


# --- INTEGRATION: skutečný resolve_effective_pricing výstup -----------------------------------

def _db_product(db, tenant, **over):
    kwargs = dict(name="Chléb", base_price=Decimal("55.50"), currency="CZK", unit_price=Decimal("41.06"), unit_price_unit="1 kg")
    kwargs.update(over)
    p = Product(tenant_id=tenant.id, **kwargs)
    db.add(p)
    db.commit()
    db.refresh(p)
    return p


def _db_campaign(db, tenant, store, product, promo_price, background=CampaignBackground.YELLOW.value):
    campaign = PromotionCampaign(
        tenant_id=tenant.id, name="Campaign", status=CampaignStatus.SCHEDULED.value,
        starts_at=NOW - timedelta(days=1), ends_at=NOW + timedelta(days=1), background=background,
    )
    db.add(campaign)
    db.commit()
    db.refresh(campaign)
    db.add(PromotionCampaignStore(campaign_id=campaign.id, tenant_id=tenant.id, store_id=store.id))
    item = PromotionCampaignItem(campaign_id=campaign.id, tenant_id=tenant.id, product_id=product.id, promo_price=promo_price)
    db.add(item)
    db.commit()
    db.refresh(item)
    return campaign, item


def test_integration_unit_price_uses_exact_pricing_service_result(db, tenant, store):
    product = _db_product(db, tenant, base_price=Decimal("55.50"), unit_price=Decimal("41.06"))
    _db_campaign(db, tenant, store, product, Decimal("44.40"))

    pricing = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)
    assert pricing.unit_price_effective == Decimal("32.85")  # 41.06 * (44.40/55.50), ROUND_HALF_UP

    tv = _template_version([_el(data_binding="UNIT_PRICE")])
    _, snapshot = render_template(tv, product, None, W, H, pricing=pricing)
    assert snapshot["elements"][0]["text"] == "32.85 CZK/1 kg"


def test_integration_campaign_background_reaches_renderer(db, tenant, store):
    product = _db_product(db, tenant)
    _db_campaign(db, tenant, store, product, Decimal("40.00"), background=CampaignBackground.RED.value)

    pricing = resolve_effective_pricing(db, tenant.id, store.id, product, now=NOW)
    img, snapshot = _render([], pricing=pricing)
    assert img.getpixel((0, 0)) == (255, 0, 0)
    assert snapshot["background_requested"] == "RED"
    assert snapshot["background_applied"] == "RED"
