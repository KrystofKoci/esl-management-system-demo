"""
PROMO-1: centrální resolver aktivní promoce (services/promotion_service.py) a jeho
použití v ESL update pipeline (desired_price + render ze STEJNÉ promoce).

Resolver:  1 aktivní se vybere · 2 starts_at == now aktivní · 3 ends_at == now už ne ·
           4 budoucí ne · 5 prošlá ne · 6 is_active=False ne · 7 jiný produkt ne ·
           8 jiný tenant ne · 9 promo == base ignorovat · 10 promo > base ignorovat ·
           11 překryv -> nejnovější starts_at · 12 tie-break created_at, pak id
ESL:       24 aktivní promoce -> desired = promo_price · 25 render používá stejnou
           promoci/cenu · 26 bez promoce -> base · 27 budoucí/prošlá -> base ·
           28 promo >= base -> base
"""
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from app.adapters.esl.registry import get_adapter
from app.models.esl import ESLDevice, ESLRender, ESLStatus, ESLTemplate, ESLTemplateVersion, SyncStatus
from app.models.product import Product, Promotion
from app.models.tenant import Tenant
from app.services.esl_update_service import create_update_job, process_update_job
from app.services.promotion_service import get_active_promotion

NOW = datetime(2030, 6, 15, 12, 0, tzinfo=timezone.utc)
HOUR = timedelta(hours=1)


def _product(db, tenant, base="100.00", name="Produkt"):
    p = Product(tenant_id=tenant.id, name=name, base_price=Decimal(base), currency="CZK")
    db.add(p)
    db.commit()
    db.refresh(p)
    return p


def _promo(db, tenant_id, product, price="80.00", starts=NOW - HOUR, ends=NOW + HOUR, active=True, **extra):
    row = Promotion(
        tenant_id=tenant_id, product_id=product.id, promo_price=Decimal(price),
        starts_at=starts, ends_at=ends, is_active=active, **extra,
    )
    db.add(row)
    db.commit()
    db.refresh(row)
    return row


def _other_tenant(db):
    t = Tenant(name=f"Other {uuid.uuid4().hex[:6]}", slug=f"promo-other-{uuid.uuid4().hex[:8]}")
    db.add(t)
    db.commit()
    db.refresh(t)
    return t


# --- resolver ---------------------------------------------------------------------

def test_active_promotion_is_selected(db, tenant):
    p = _product(db, tenant)
    promo = _promo(db, tenant.id, p)
    assert get_active_promotion(db, tenant.id, p, NOW).id == promo.id


def test_starts_at_equal_to_now_is_active(db, tenant):
    p = _product(db, tenant)
    promo = _promo(db, tenant.id, p, starts=NOW, ends=NOW + HOUR)
    assert get_active_promotion(db, tenant.id, p, NOW).id == promo.id


def test_ends_at_equal_to_now_is_not_active(db, tenant):
    p = _product(db, tenant)
    _promo(db, tenant.id, p, starts=NOW - HOUR, ends=NOW)
    assert get_active_promotion(db, tenant.id, p, NOW) is None


def test_future_promotion_is_not_active(db, tenant):
    p = _product(db, tenant)
    _promo(db, tenant.id, p, starts=NOW + HOUR, ends=NOW + 2 * HOUR)
    assert get_active_promotion(db, tenant.id, p, NOW) is None


def test_expired_promotion_is_not_active(db, tenant):
    p = _product(db, tenant)
    _promo(db, tenant.id, p, starts=NOW - 3 * HOUR, ends=NOW - HOUR)
    assert get_active_promotion(db, tenant.id, p, NOW) is None


def test_inactive_flag_is_not_active(db, tenant):
    p = _product(db, tenant)
    _promo(db, tenant.id, p, active=False)
    assert get_active_promotion(db, tenant.id, p, NOW) is None


def test_promotion_of_other_product_is_not_used(db, tenant):
    p1, p2 = _product(db, tenant, name="A"), _product(db, tenant, name="B")
    _promo(db, tenant.id, p2)
    assert get_active_promotion(db, tenant.id, p1, NOW) is None


def test_promotion_row_of_other_tenant_is_not_used(db, tenant):
    other = _other_tenant(db)
    p = _product(db, tenant)
    _promo(db, other.id, p)          # řádek cizího tenantu ukazující na produkt tohoto tenantu
    assert get_active_promotion(db, tenant.id, p, NOW) is None


def test_product_of_other_tenant_never_gets_promotion_in_this_tenants_context(db, tenant):
    other = _other_tenant(db)
    foreign_product = _product(db, other, name="Cizí")
    _promo(db, tenant.id, foreign_product)   # i kdyby takový řádek vznikl chybou
    assert get_active_promotion(db, tenant.id, foreign_product, NOW) is None
    assert get_active_promotion(db, other.id, foreign_product, NOW) is None  # tenant_id řádku se liší


@pytest.mark.parametrize("promo_price", ["100.00", "120.00"])
def test_promo_price_not_lower_than_base_is_ignored(db, tenant, promo_price):
    p = _product(db, tenant, base="100.00")
    _promo(db, tenant.id, p, price=promo_price)
    assert get_active_promotion(db, tenant.id, p, NOW) is None


def test_zero_promo_price_is_ignored(db, tenant):
    p = _product(db, tenant)
    _promo(db, tenant.id, p, price="0.00")
    assert get_active_promotion(db, tenant.id, p, NOW) is None


def test_product_with_zero_base_price_gets_no_promotion(db, tenant):
    p = _product(db, tenant, base="0.00")
    _promo(db, tenant.id, p, price="1.00")
    assert get_active_promotion(db, tenant.id, p, NOW) is None


def test_overlap_newest_starts_at_wins_regardless_of_price_or_insert_order(db, tenant):
    p = _product(db, tenant)
    newer = _promo(db, tenant.id, p, price="90.00", starts=NOW - HOUR)
    _promo(db, tenant.id, p, price="50.00", starts=NOW - 2 * HOUR)     # starší, ale levnější
    assert get_active_promotion(db, tenant.id, p, NOW).id == newer.id


def test_tie_on_starts_at_is_broken_by_created_at(db, tenant):
    p = _product(db, tenant)
    later = _promo(db, tenant.id, p, price="90.00", created_at=NOW - HOUR)
    _promo(db, tenant.id, p, price="50.00", created_at=NOW - 2 * HOUR)
    assert get_active_promotion(db, tenant.id, p, NOW).id == later.id


def test_tie_on_starts_at_and_created_at_is_broken_by_id_independent_of_insert_order(db, tenant):
    p = _product(db, tenant)
    # id musí být per-běh unikátní (DB se mezi běhy nečistí, viz conftest.py) a mít známé pořadí
    low_id, high_id = sorted([uuid.uuid4(), uuid.uuid4()])
    high = _promo(db, tenant.id, p, id=high_id, created_at=NOW - HOUR)   # vložena jako první
    _promo(db, tenant.id, p, id=low_id, created_at=NOW - HOUR)
    for _ in range(3):
        assert get_active_promotion(db, tenant.id, p, NOW).id == high.id


def test_naive_now_is_rejected(db, tenant):
    p = _product(db, tenant)
    with pytest.raises(ValueError):
        get_active_promotion(db, tenant.id, p, datetime(2030, 6, 15, 12, 0))


def test_default_now_is_current_time(db, tenant):
    p = _product(db, tenant)
    real_now = datetime.now(timezone.utc)
    promo = _promo(db, tenant.id, p, starts=real_now - HOUR, ends=real_now + HOUR)
    assert get_active_promotion(db, tenant.id, p).id == promo.id


# --- ESL update: desired_price + render ze stejné promoce --------------------------------

def _device_for(db, tenant, product):
    template = ESLTemplate(tenant_id=tenant.id, name=f"Promo T {uuid.uuid4().hex[:6]}", display_width=296, display_height=128)
    db.add(template)
    db.commit()
    db.refresh(template)
    db.add(ESLTemplateVersion(
        tenant_id=tenant.id, template_id=template.id, version=1, is_published=True,
        elements=[{"type": "PRICE", "x": 5, "y": 40, "width": 200, "height": 30, "font": "default", "size": 18,
                   "alignment": "left", "data_binding": "PRICE", "visibility_condition": None, "static_text": None}],
    ))
    db.commit()
    hw_id = f"PROMO-{uuid.uuid4().hex[:8]}"
    device = ESLDevice(
        tenant_id=tenant.id, hardware_id=hw_id, adapter_type="simulator", display_width=296, display_height=128,
        assigned_product_id=product.id, assigned_template_id=template.id, status=ESLStatus.UNKNOWN,
    )
    db.add(device)
    db.commit()
    db.refresh(device)
    get_adapter("simulator").connect(hw_id, {})
    return device


def _update(db, tenant, device):
    job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=None, reason="TEST")
    process_update_job(db, job)
    db.refresh(device)
    render = (
        db.query(ESLRender).filter(ESLRender.esl_device_id == device.id)
        .order_by(ESLRender.created_at.desc()).first()
    )
    price_text = next(e["text"] for e in render.rendered_data["elements"] if e["type"] == "PRICE")
    return render, price_text


def test_active_promotion_sets_desired_price_and_render_uses_same_promotion(db, tenant):
    p = _product(db, tenant, base="100.00")
    promo = _promo(db, tenant.id, p, price="80.00", starts=datetime.now(timezone.utc) - HOUR,
                   ends=datetime.now(timezone.utc) + HOUR)
    device = _device_for(db, tenant, p)

    render, price_text = _update(db, tenant, device)

    assert device.desired_price == 80.0
    assert price_text == f"{device.desired_price:.2f} CZK" == "80.00 CZK"
    assert render.rendered_data["promotion_id"] == str(promo.id)
    assert device.sync_status == SyncStatus.IN_SYNC


def test_overlapping_promotions_use_one_deterministic_promotion_for_price_and_render(db, tenant):
    now = datetime.now(timezone.utc)
    p = _product(db, tenant, base="100.00")
    _promo(db, tenant.id, p, price="60.00", starts=now - 2 * HOUR, ends=now + HOUR)
    newest = _promo(db, tenant.id, p, price="85.00", starts=now - HOUR, ends=now + HOUR)
    device = _device_for(db, tenant, p)

    render, price_text = _update(db, tenant, device)

    assert device.desired_price == 85.0
    assert price_text == "85.00 CZK"
    assert render.rendered_data["promotion_id"] == str(newest.id)


def test_without_promotion_desired_price_and_render_use_base_price(db, tenant):
    p = _product(db, tenant, base="100.00")
    device = _device_for(db, tenant, p)

    render, price_text = _update(db, tenant, device)

    assert device.desired_price == 100.0
    assert price_text == "100.00 CZK"
    assert render.rendered_data["promotion_id"] is None


@pytest.mark.parametrize("starts_delta,ends_delta", [(HOUR, 2 * HOUR), (-3 * HOUR, -HOUR)], ids=["future", "expired"])
def test_future_or_expired_promotion_falls_back_to_base_price(db, tenant, starts_delta, ends_delta):
    now = datetime.now(timezone.utc)
    p = _product(db, tenant, base="100.00")
    _promo(db, tenant.id, p, price="80.00", starts=now + starts_delta, ends=now + ends_delta)
    device = _device_for(db, tenant, p)

    render, price_text = _update(db, tenant, device)

    assert device.desired_price == 100.0
    assert price_text == "100.00 CZK"
    assert render.rendered_data["promotion_id"] is None


@pytest.mark.parametrize("promo_price", ["100.00", "130.00"])
def test_promotion_not_lower_than_base_falls_back_to_base_price(db, tenant, promo_price):
    now = datetime.now(timezone.utc)
    p = _product(db, tenant, base="100.00")
    _promo(db, tenant.id, p, price=promo_price, starts=now - HOUR, ends=now + HOUR)
    device = _device_for(db, tenant, p)

    render, price_text = _update(db, tenant, device)

    assert device.desired_price == 100.0
    assert price_text == "100.00 CZK"
    assert render.rendered_data["promotion_id"] is None


def test_promotion_row_of_other_tenant_does_not_affect_esl_price(db, tenant):
    now = datetime.now(timezone.utc)
    other = _other_tenant(db)
    p = _product(db, tenant, base="100.00")
    _promo(db, other.id, p, price="10.00", starts=now - HOUR, ends=now + HOUR)
    device = _device_for(db, tenant, p)

    _, price_text = _update(db, tenant, device)

    assert device.desired_price == 100.0
    assert price_text == "100.00 CZK"
