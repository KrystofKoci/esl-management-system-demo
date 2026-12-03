"""
PROMO-3A3B: `process_job_item` zapojuje `resolve_effective_pricing` (3A2) +
kanonickou (pricing) rendering cestu (3A3A) + `select_template_version`
(AUTO BASIC/PROMO podle role, FIXED s bezpečným fallbackem) +
`resolve_applied_background` (device-safe pozadí) + persist `applied_fingerprint`/
`applied_promo` po ověřeném úspěchu.

AUTO TEMPLATE · FIXED TEMPLATE · MISSING TEMPLATE · BACKGROUND CAPABILITY ·
DESIRED/RENDER CONSISTENCY · APPLIED STATE · RETRY/TIME BOUNDARY · TENANT ISOLATION ·
LEGACY PATHS REACH CANONICAL DECISION · PURE HELPER UNIT TESTS

Spouštění: `docker compose exec backend python -m pytest tests/test_process_job_item_effective_pricing.py -v`
"""
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from sqlalchemy.exc import IntegrityError

from app.adapters.esl.registry import get_adapter
from app.models.campaign import CampaignBackground, CampaignStatus, PromotionCampaign, PromotionCampaignItem, PromotionCampaignStore
from app.models.esl import ESLDevice, ESLRender, ESLStatus, ESLTemplate, ESLTemplateVersion, ESLUpdateJobItem, JobStatus, SyncStatus, TemplateRole
from app.models.product import Product, Promotion
from app.models.store import Store
from app.models.tenant import Tenant
from app.services import esl_update_service
from app.services.esl_update_service import (
    create_update_job, process_job_item, process_update_job, propagate_price_change_to_assigned_devices,
    resolve_applied_background,
)
from app.services.pricing_service import EffectivePricing

NOW = datetime.now(timezone.utc)


# --- fixtures / helpers -------------------------------------------------------------------

def _other_tenant(db):
    t = Tenant(name=f"Other {uuid.uuid4().hex[:6]}", slug=f"pji-other-{uuid.uuid4().hex[:8]}")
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


def _product(db, tenant, *, base_price=Decimal("100.00"), unit_price=None, name="Produkt"):
    p = Product(tenant_id=tenant.id, name=name, base_price=base_price, currency="CZK", unit_price=unit_price)
    db.add(p)
    db.commit()
    db.refresh(p)
    return p


def _template(db, tenant, marker, role, *, active=True, versions=((1, True),), created_at=None):
    """Šablona dané role s verzemi [(číslo, published)]; verze vykreslí f"{marker}-v{n}"."""
    t = ESLTemplate(
        tenant_id=tenant.id, name=f"{marker} {uuid.uuid4().hex[:6]}", display_width=296, display_height=128,
        is_active=active, role=role,
    )
    db.add(t)
    db.commit()
    if created_at is not None:
        t.created_at = created_at
        db.commit()
    db.refresh(t)
    version_rows = {}
    for number, published in versions:
        v = ESLTemplateVersion(
            tenant_id=tenant.id, template_id=t.id, version=number, is_published=published,
            elements=[
                {"type": "TEXT", "x": 5, "y": 5, "width": 250, "height": 20, "font": "default", "size": 12,
                 "alignment": "left", "data_binding": None, "visibility_condition": None, "static_text": f"{marker}-v{number}"},
                {"type": "TEXT", "x": 5, "y": 30, "width": 250, "height": 40, "font": "default", "size": 20,
                 "alignment": "left", "data_binding": "PRICE", "visibility_condition": None, "static_text": None},
            ],
        )
        db.add(v)
        db.commit()
        db.refresh(v)
        version_rows[number] = v
    return t, version_rows


def _device(db, tenant, *, product=None, template=None, store=None, display_colors=None):
    hw = f"PJI-{uuid.uuid4().hex[:8]}"
    d = ESLDevice(
        tenant_id=tenant.id, hardware_id=hw, adapter_type="simulator", display_width=296, display_height=128,
        display_colors=display_colors if display_colors is not None else [],
        store_id=store.id if store else None,
        assigned_product_id=product.id if product else None,
        assigned_template_id=template.id if template else None, status=ESLStatus.UNKNOWN,
    )
    db.add(d)
    db.commit()
    db.refresh(d)
    get_adapter("simulator").connect(hw, {})
    return d


def _campaign(db, tenant, *, status=CampaignStatus.SCHEDULED.value, starts_at=None, ends_at=None,
              background=CampaignBackground.YELLOW.value, template_id=None, name="Campaign"):
    c = PromotionCampaign(
        tenant_id=tenant.id, name=name, status=status,
        starts_at=starts_at or (NOW - timedelta(days=1)), ends_at=ends_at or (NOW + timedelta(days=1)),
        background=background, template_id=template_id,
    )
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


def _process(db, tenant, device):
    job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=None, reason="TEST")
    item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).one()
    process_job_item(db, job, item)
    db.refresh(item)
    db.refresh(device)
    return item


def _latest_render(db, device):
    return db.query(ESLRender).filter(ESLRender.esl_device_id == device.id).order_by(ESLRender.created_at.desc()).first()


def _texts(render):
    return [e["text"] for e in render.rendered_data["elements"]]


class _FrozenDatetime(datetime):
    """Monkeypatch helper: nahrazuje `datetime` v `esl_update_service` modulu, aby
    `process_job_item`'s `now = datetime.now(timezone.utc)` vrátilo řízenou hodnotu
    — jediný způsob, jak deterministicky otestovat "retry o kus později" bod 15
    zadání (jinak by test musel čekat skutečné hodiny/dny)."""
    _frozen = None

    @classmethod
    def now(cls, tz=None):
        return cls._frozen


def _freeze(monkeypatch, at: datetime):
    _FrozenDatetime._frozen = at
    monkeypatch.setattr(esl_update_service, "datetime", _FrozenDatetime)


# --- AUTO TEMPLATE --------------------------------------------------------------------------

def test_base_with_null_assigned_uses_canonical_basic(db, tenant, store):
    _template(db, tenant, "BASIC", TemplateRole.BASIC.value)
    product = _product(db, tenant)
    device = _device(db, tenant, product=product, store=store)

    item = _process(db, tenant, device)

    assert item.status == JobStatus.SUCCESS
    assert "BASIC-v1" in _texts(_latest_render(db, device))


def test_campaign_with_null_assigned_uses_canonical_promo(db, tenant, store):
    _template(db, tenant, "BASIC", TemplateRole.BASIC.value)
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant)
    _full_campaign(db, tenant, store, product, Decimal("70.00"))
    device = _device(db, tenant, product=product, store=store)

    item = _process(db, tenant, device)

    assert item.status == JobStatus.SUCCESS
    assert "PROMO-v1" in _texts(_latest_render(db, device))


def test_erp_promotion_with_null_assigned_uses_canonical_promo(db, tenant, store):
    _template(db, tenant, "BASIC", TemplateRole.BASIC.value)
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant)
    _promotion(db, tenant, product, Decimal("80.00"))
    device = _device(db, tenant, product=product, store=store)

    item = _process(db, tenant, device)

    assert item.status == JobStatus.SUCCESS
    assert "PROMO-v1" in _texts(_latest_render(db, device))


def test_campaign_explicit_promo_template_used(db, tenant, store):
    _template(db, tenant, "CANONICAL-PROMO", TemplateRole.PROMO.value)
    explicit, explicit_versions = _template(db, tenant, "EXPLICIT-PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant)
    _full_campaign(db, tenant, store, product, Decimal("70.00"), template_id=explicit.id)
    device = _device(db, tenant, product=product, store=store)

    item = _process(db, tenant, device)
    render = _latest_render(db, device)

    assert item.status == JobStatus.SUCCESS
    assert render.template_version_id == explicit_versions[1].id
    assert "EXPLICIT-PROMO-v1" in _texts(render)


def test_deterministic_canonical_promo_selection_with_multiple_promo_templates(db, tenant, store):
    older, older_versions = _template(db, tenant, "OLDER-PROMO", TemplateRole.PROMO.value, created_at=NOW - timedelta(days=5))
    _template(db, tenant, "NEWER-PROMO", TemplateRole.PROMO.value, created_at=NOW - timedelta(days=1))
    product = _product(db, tenant)
    _full_campaign(db, tenant, store, product, Decimal("70.00"))  # no explicit template_id
    device = _device(db, tenant, product=product, store=store)

    item = _process(db, tenant, device)
    render = _latest_render(db, device)

    assert item.status == JobStatus.SUCCESS
    assert render.template_version_id == older_versions[1].id
    assert "OLDER-PROMO-v1" in _texts(render)


def test_campaign_explicit_inactive_promo_falls_back_to_canonical_promo(db, tenant, store):
    canonical, canonical_versions = _template(db, tenant, "CANONICAL-PROMO", TemplateRole.PROMO.value)
    inactive_explicit, _ = _template(db, tenant, "INACTIVE-EXPLICIT", TemplateRole.PROMO.value, active=False)
    product = _product(db, tenant)
    _full_campaign(db, tenant, store, product, Decimal("70.00"), template_id=inactive_explicit.id)
    device = _device(db, tenant, product=product, store=store)

    item = _process(db, tenant, device)
    render = _latest_render(db, device)

    assert item.status == JobStatus.SUCCESS
    assert render.template_version_id == canonical_versions[1].id


def test_campaign_explicit_cross_tenant_template_falls_back_to_canonical_promo(db, tenant, store):
    """
    Bod 4/7 zadání ("campaign explicit cross-tenant template impossible to
    render"): DB composite FK `fk_promotion_campaigns_template_tenant`
    (template_id, tenant_id) -> esl_templates(id, tenant_id) už strukturálně
    znemožňuje, aby reálný `PromotionCampaign` řádek vůbec ukládal cizí
    `template_id` (ověřeno — pokus o `campaign.template_id = <cizí šablona>.id`
    + commit spadne na `ForeignKeyViolation`). Defense-in-depth test proto cílí
    o úroveň níž: `select_template_version` dostane RUČNĚ sestavené
    `EffectivePricing` (stejný vzor jako `test_render_effective_pricing.py`)
    s `template_id` cizí šablony — i kdyby tahle hodnota vznikla jinou cestou
    než z DB (např. budoucí in-memory refaktor), resolver ji NESMÍ vykreslit.
    """
    from app.services.esl_update_service import select_template_version
    from app.services.pricing_service import EffectivePricingSource
    from app.services.render_service import render_template

    other = _other_tenant(db)
    foreign, _ = _template(db, other, "FOREIGN-PROMO", TemplateRole.PROMO.value)
    canonical, canonical_versions = _template(db, tenant, "CANONICAL-PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant)
    device = _device(db, tenant, product=product, store=store)

    pricing = EffectivePricing(
        base_price=Decimal("100.00"), effective_price=Decimal("70.00"),
        source=EffectivePricingSource.CAMPAIGN.value, promo_active=True,
        campaign_id=uuid.uuid4(), campaign_item_id=uuid.uuid4(), promotion_id=None,
        starts_at=NOW - timedelta(days=1), ends_at=NOW + timedelta(days=1),
        background=CampaignBackground.YELLOW.value, display_options={}, template_id=foreign.id,
        discount_percent=30, unit_price_effective=None,
    )

    selected = select_template_version(db, tenant.id, device, pricing)

    assert selected is not None
    assert selected.id == canonical_versions[1].id
    _, snapshot = render_template(selected, product, None, 296, 128, pricing=pricing)
    assert not any(e["text"].startswith("FOREIGN") for e in snapshot["elements"])


def test_campaign_explicit_basic_role_falls_back_to_canonical_promo(db, tenant, store):
    canonical, canonical_versions = _template(db, tenant, "CANONICAL-PROMO", TemplateRole.PROMO.value)
    wrong_role, _ = _template(db, tenant, "WRONG-ROLE-BASIC", TemplateRole.BASIC.value)
    product = _product(db, tenant)
    _full_campaign(db, tenant, store, product, Decimal("70.00"), template_id=wrong_role.id)
    device = _device(db, tenant, product=product, store=store)

    item = _process(db, tenant, device)
    render = _latest_render(db, device)

    assert item.status == JobStatus.SUCCESS
    assert render.template_version_id == canonical_versions[1].id


def test_promo_active_with_no_promo_template_is_controlled_failure(db, tenant, store):
    _template(db, tenant, "BASIC", TemplateRole.BASIC.value)  # only BASIC exists
    product = _product(db, tenant)
    _full_campaign(db, tenant, store, product, Decimal("70.00"))
    device = _device(db, tenant, product=product, store=store)

    item = _process(db, tenant, device)

    assert _latest_render(db, device) is None
    assert item.status in (JobStatus.RETRYING, JobStatus.FAILED)
    assert device.desired_price == 70.0  # desired state stays the promo-aware intent


def test_base_with_no_basic_template_is_controlled_failure(db, tenant, store):
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)  # only PROMO exists
    product = _product(db, tenant)
    device = _device(db, tenant, product=product, store=store)

    item = _process(db, tenant, device)

    assert _latest_render(db, device) is None
    assert item.status in (JobStatus.RETRYING, JobStatus.FAILED)
    assert device.desired_price == 100.0


# --- FIXED TEMPLATE --------------------------------------------------------------------------

def test_fixed_custom_stays_custom_during_base(db, tenant, store):
    fixed, fixed_versions = _template(db, tenant, "FIXED-CUSTOM", TemplateRole.CUSTOM.value)
    product = _product(db, tenant)
    device = _device(db, tenant, product=product, template=fixed, store=store)

    item = _process(db, tenant, device)
    render = _latest_render(db, device)

    assert item.status == JobStatus.SUCCESS
    assert render.template_version_id == fixed_versions[1].id


def test_fixed_custom_stays_custom_during_campaign_price_bindings_use_pricing(db, tenant, store):
    fixed, fixed_versions = _template(db, tenant, "FIXED-CUSTOM", TemplateRole.CUSTOM.value)
    product = _product(db, tenant, base_price=Decimal("100.00"))
    _full_campaign(db, tenant, store, product, Decimal("70.00"))
    device = _device(db, tenant, product=product, template=fixed, store=store)

    item = _process(db, tenant, device)
    render = _latest_render(db, device)

    assert item.status == JobStatus.SUCCESS
    assert render.template_version_id == fixed_versions[1].id  # layout stays FIXED
    price_text = next(e["text"] for e in render.rendered_data["elements"] if e["type"] == "TEXT" and "70.00" in e["text"])
    assert price_text == "70.00 CZK"  # price is promo-aware via EffectivePricing
    assert device.desired_price == 70.0


def test_fixed_basic_stays_basic_during_campaign(db, tenant, store):
    fixed, fixed_versions = _template(db, tenant, "FIXED-BASIC", TemplateRole.BASIC.value)
    product = _product(db, tenant)
    _full_campaign(db, tenant, store, product, Decimal("70.00"))
    device = _device(db, tenant, product=product, template=fixed, store=store)

    item = _process(db, tenant, device)
    render = _latest_render(db, device)

    assert item.status == JobStatus.SUCCESS
    assert render.template_version_id == fixed_versions[1].id
    assert "FIXED-BASIC-v1" in _texts(render)


def test_invalid_fixed_template_falls_back_to_basic_during_base(db, tenant, store):
    _template(db, tenant, "CANONICAL-BASIC", TemplateRole.BASIC.value)
    inactive, _ = _template(db, tenant, "INACTIVE-FIXED", TemplateRole.CUSTOM.value, active=False)
    product = _product(db, tenant)
    device = _device(db, tenant, product=product, template=inactive, store=store)

    item = _process(db, tenant, device)
    render = _latest_render(db, device)

    assert item.status == JobStatus.SUCCESS
    assert "CANONICAL-BASIC-v1" in _texts(render)


def test_invalid_fixed_template_falls_back_to_promo_during_campaign(db, tenant, store):
    _template(db, tenant, "CANONICAL-PROMO", TemplateRole.PROMO.value)
    inactive, _ = _template(db, tenant, "INACTIVE-FIXED", TemplateRole.CUSTOM.value, active=False)
    product = _product(db, tenant)
    _full_campaign(db, tenant, store, product, Decimal("70.00"))
    device = _device(db, tenant, product=product, template=inactive, store=store)

    item = _process(db, tenant, device)
    render = _latest_render(db, device)

    assert item.status == JobStatus.SUCCESS
    assert "CANONICAL-PROMO-v1" in _texts(render)  # never falls back to BASIC during active promo


def test_cross_tenant_fixed_template_never_rendered(db, tenant, store):
    other = _other_tenant(db)
    foreign, _ = _template(db, other, "FOREIGN", TemplateRole.CUSTOM.value)
    _template(db, tenant, "CANONICAL-BASIC", TemplateRole.BASIC.value)
    product = _product(db, tenant)
    device = _device(db, tenant, product=product, template=foreign, store=store)

    item = _process(db, tenant, device)
    render = _latest_render(db, device)

    assert item.status == JobStatus.SUCCESS
    assert not any(t.startswith("FOREIGN") for t in _texts(render))
    assert "CANONICAL-BASIC-v1" in _texts(render)


# --- BACKGROUND CAPABILITY --------------------------------------------------------------------

def test_pure_resolve_applied_background_white_always_safe():
    assert resolve_applied_background([], "WHITE") == "WHITE"
    assert resolve_applied_background(["black", "white"], "WHITE") == "WHITE"


def test_pure_resolve_applied_background_yellow_requires_capability():
    assert resolve_applied_background(["black", "white"], "YELLOW") == "WHITE"
    assert resolve_applied_background(["black", "white", "yellow"], "YELLOW") == "YELLOW"
    assert resolve_applied_background(["Black", "White", "YELLOW"], "yellow") == "YELLOW"  # case-insensitive


def test_pure_resolve_applied_background_red_requires_capability():
    assert resolve_applied_background(["black", "white"], "RED") == "WHITE"
    assert resolve_applied_background(["black", "white", "red"], "RED") == "RED"


def test_campaign_yellow_with_yellow_capable_device_applies_yellow(db, tenant, store):
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant)
    _full_campaign(db, tenant, store, product, Decimal("70.00"), background=CampaignBackground.YELLOW.value)
    device = _device(db, tenant, product=product, store=store, display_colors=["black", "white", "yellow"])

    _process(db, tenant, device)
    render = _latest_render(db, device)

    assert render.rendered_data["background_requested"] == "YELLOW"
    assert render.rendered_data["background_applied"] == "YELLOW"


def test_campaign_red_with_red_capable_device_applies_red(db, tenant, store):
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant)
    _full_campaign(db, tenant, store, product, Decimal("70.00"), background=CampaignBackground.RED.value)
    device = _device(db, tenant, product=product, store=store, display_colors=["black", "white", "red"])

    _process(db, tenant, device)
    render = _latest_render(db, device)

    assert render.rendered_data["background_requested"] == "RED"
    assert render.rendered_data["background_applied"] == "RED"


def test_campaign_yellow_unsupported_device_falls_back_white(db, tenant, store):
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant)
    _full_campaign(db, tenant, store, product, Decimal("70.00"), background=CampaignBackground.YELLOW.value)
    device = _device(db, tenant, product=product, store=store, display_colors=["black", "white"])

    item = _process(db, tenant, device)
    render = _latest_render(db, device)

    assert item.status == JobStatus.SUCCESS  # unsupported background never fails the price update
    assert render.rendered_data["background_requested"] == "YELLOW"
    assert render.rendered_data["background_applied"] == "WHITE"


def test_campaign_red_unsupported_device_falls_back_white(db, tenant, store):
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant)
    _full_campaign(db, tenant, store, product, Decimal("70.00"), background=CampaignBackground.RED.value)
    device = _device(db, tenant, product=product, store=store, display_colors=["black", "white"])

    item = _process(db, tenant, device)
    render = _latest_render(db, device)

    assert item.status == JobStatus.SUCCESS
    assert render.rendered_data["background_requested"] == "RED"
    assert render.rendered_data["background_applied"] == "WHITE"


def test_base_background_always_white(db, tenant, store):
    _template(db, tenant, "BASIC", TemplateRole.BASIC.value)
    product = _product(db, tenant)
    device = _device(db, tenant, product=product, store=store, display_colors=["black", "white", "yellow", "red"])

    _process(db, tenant, device)
    render = _latest_render(db, device)

    assert render.rendered_data["background_requested"] == "WHITE"
    assert render.rendered_data["background_applied"] == "WHITE"


def test_erp_promotion_background_always_white(db, tenant, store):
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant)
    _promotion(db, tenant, product, Decimal("80.00"))
    device = _device(db, tenant, product=product, store=store, display_colors=["black", "white", "yellow", "red"])

    _process(db, tenant, device)
    render = _latest_render(db, device)

    assert render.rendered_data["background_requested"] == "WHITE"
    assert render.rendered_data["background_applied"] == "WHITE"


# --- DESIRED/RENDER CONSISTENCY -----------------------------------------------------------------

def test_desired_price_equals_rendered_effective_price(db, tenant, store):
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant, base_price=Decimal("55.50"))
    _full_campaign(db, tenant, store, product, Decimal("44.40"))
    device = _device(db, tenant, product=product, store=store)

    _process(db, tenant, device)
    render = _latest_render(db, device)

    assert device.desired_price == 44.40
    assert render.rendered_data["effective_price"] == "44.40"


def test_campaign_ids_in_render_match_pricing_decision(db, tenant, store):
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant)
    campaign, item_row = _full_campaign(db, tenant, store, product, Decimal("70.00"))
    device = _device(db, tenant, product=product, store=store)

    _process(db, tenant, device)
    render = _latest_render(db, device)

    assert render.rendered_data["campaign_id"] == str(campaign.id)
    assert render.rendered_data["campaign_item_id"] == str(item_row.id)


def test_unit_price_uses_same_effective_pricing(db, tenant, store):
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant, base_price=Decimal("100.00"), unit_price=Decimal("10.00"))
    _full_campaign(db, tenant, store, product, Decimal("50.00"))
    device = _device(db, tenant, product=product, store=store)

    _process(db, tenant, device)
    render = _latest_render(db, device)

    assert render.rendered_data["unit_price_effective"] == "5.00"


def test_selected_template_version_id_matches_rendered_data(db, tenant, store):
    _, versions = _template(db, tenant, "BASIC", TemplateRole.BASIC.value, versions=((1, True), (2, True)))
    product = _product(db, tenant)
    device = _device(db, tenant, product=product, store=store)

    _process(db, tenant, device)
    render = _latest_render(db, device)

    assert render.template_version_id == versions[2].id
    assert render.rendered_data["template_version_id"] == str(versions[2].id)


def test_fingerprint_persisted_matches_pricing_template_background(db, tenant, store):
    from app.services.render_service import build_render_fingerprint
    from app.services.pricing_service import resolve_effective_pricing

    _, versions = _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant)
    _full_campaign(db, tenant, store, product, Decimal("70.00"), background=CampaignBackground.YELLOW.value)
    device = _device(db, tenant, product=product, store=store, display_colors=["black", "white", "yellow"])

    _process(db, tenant, device)

    pricing = resolve_effective_pricing(db, tenant.id, store.id, product, now=datetime.now(timezone.utc))
    expected = build_render_fingerprint(
        product_id=product.id, pricing=pricing, template_version_id=versions[1].id,
        background_applied="YELLOW", display_options=pricing.display_options,
    )
    assert device.applied_fingerprint == expected


# --- APPLIED STATE --------------------------------------------------------------------------

def test_successful_campaign_sets_applied_promo_true_and_fingerprint(db, tenant, store):
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant)
    _full_campaign(db, tenant, store, product, Decimal("70.00"))
    device = _device(db, tenant, product=product, store=store)

    item = _process(db, tenant, device)

    assert item.status == JobStatus.SUCCESS
    assert device.applied_promo is True
    assert device.applied_fingerprint is not None and len(device.applied_fingerprint) == 64


def test_successful_erp_promo_sets_applied_promo_true(db, tenant, store):
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant)
    _promotion(db, tenant, product, Decimal("80.00"))
    device = _device(db, tenant, product=product, store=store)

    item = _process(db, tenant, device)

    assert item.status == JobStatus.SUCCESS
    assert device.applied_promo is True


def test_successful_base_sets_applied_promo_false(db, tenant, store):
    _template(db, tenant, "BASIC", TemplateRole.BASIC.value)
    product = _product(db, tenant)
    device = _device(db, tenant, product=product, store=store)

    item = _process(db, tenant, device)

    assert item.status == JobStatus.SUCCESS
    assert device.applied_promo is False
    assert device.applied_fingerprint is not None


def test_failed_delivery_does_not_set_applied_fingerprint_or_promo(db, tenant, store):
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant)
    _full_campaign(db, tenant, store, product, Decimal("70.00"))
    device = _device(db, tenant, product=product, store=store)
    get_adapter("simulator").set_always_fail(device.hardware_id, True)

    try:
        item = _process(db, tenant, device)
        assert item.status in (JobStatus.RETRYING, JobStatus.FAILED)
        assert device.applied_fingerprint is None
        assert device.applied_promo is False
    finally:
        get_adapter("simulator").set_always_fail(device.hardware_id, False)


def test_retry_success_after_failure_sets_current_applied_state(db, tenant, store):
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant)
    _full_campaign(db, tenant, store, product, Decimal("70.00"))
    device = _device(db, tenant, product=product, store=store)
    get_adapter("simulator").set_always_fail(device.hardware_id, True)

    job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=None, reason="TEST")
    item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).one()
    process_job_item(db, job, item)
    db.refresh(device)
    assert device.applied_fingerprint is None

    get_adapter("simulator").set_always_fail(device.hardware_id, False)
    process_job_item(db, job, item)
    db.refresh(item)
    db.refresh(device)

    assert item.status == JobStatus.SUCCESS
    assert device.applied_promo is True
    assert device.applied_fingerprint is not None


# --- TIME BOUNDARY (retry recomputes pricing with CURRENT time) -----------------------------

def test_retry_after_campaign_ends_resolves_base(db, tenant, store, monkeypatch):
    _template(db, tenant, "BASIC", TemplateRole.BASIC.value)
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant, base_price=Decimal("100.00"))
    campaign_start = NOW - timedelta(hours=2)
    campaign_end = NOW - timedelta(hours=1)
    _full_campaign(db, tenant, store, product, Decimal("70.00"), starts_at=campaign_start, ends_at=campaign_end)
    device = _device(db, tenant, product=product, store=store)

    job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=None, reason="TEST")
    item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).one()

    # 1st attempt: "job created during campaign" (frozen now inside the window)
    _freeze(monkeypatch, campaign_start + timedelta(minutes=30))
    process_job_item(db, job, item)
    db.refresh(device)
    assert device.applied_promo is True
    assert "PROMO-v1" in _texts(_latest_render(db, device))

    # 2nd attempt ("retry"): frozen now AFTER campaign end -> resolves BASE/BASIC
    _freeze(monkeypatch, campaign_end + timedelta(minutes=30))
    process_job_item(db, job, item)
    db.refresh(item)
    db.refresh(device)

    assert item.status == JobStatus.SUCCESS
    assert device.desired_price == 100.0
    assert device.applied_promo is False
    assert "BASIC-v1" in _texts(_latest_render(db, device))


def test_retry_after_campaign_begins_resolves_campaign(db, tenant, store, monkeypatch):
    _template(db, tenant, "BASIC", TemplateRole.BASIC.value)
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant, base_price=Decimal("100.00"))
    campaign_start = NOW
    campaign_end = NOW + timedelta(hours=2)
    _full_campaign(db, tenant, store, product, Decimal("70.00"), starts_at=campaign_start, ends_at=campaign_end)
    device = _device(db, tenant, product=product, store=store)

    job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=None, reason="TEST")
    item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).one()

    # 1st attempt: "job created before campaign starts"
    _freeze(monkeypatch, campaign_start - timedelta(minutes=30))
    process_job_item(db, job, item)
    db.refresh(device)
    assert device.applied_promo is False
    assert "BASIC-v1" in _texts(_latest_render(db, device))

    # 2nd attempt ("retry"): frozen now AFTER campaign start -> resolves CAMPAIGN/PROMO
    _freeze(monkeypatch, campaign_start + timedelta(minutes=30))
    process_job_item(db, job, item)
    db.refresh(item)
    db.refresh(device)

    assert item.status == JobStatus.SUCCESS
    assert device.desired_price == 70.0
    assert device.applied_promo is True
    assert "PROMO-v1" in _texts(_latest_render(db, device))


# --- TENANT ISOLATION --------------------------------------------------------------------------

def test_foreign_store_context_rejected_by_db(db, tenant, store):
    """
    8A-2B-1: zařízení odkazující na prodejnu jiného tenantu už nejde ani uložit — composite FK
    `fk_esl_devices_store_tenant` (store_id, tenant_id) -> stores(id, tenant_id). Dřív test takový
    řádek skutečně persistoval ("FK to dovolí") a ověřoval až selhání doručení; nevalidní stav teď
    nevznikne vůbec, takže se nemá co resolvovat ani renderovat. Service-level pojistku
    (`PricingTenantMismatchError` pro cizí store) dál kryje test_effective_pricing_resolver.py.
    """
    other = _other_tenant(db)
    foreign_store = _store(db, other, "Foreign")
    product = _product(db, tenant)

    with pytest.raises(IntegrityError):
        _device(db, tenant, product=product, store=foreign_store)
    db.rollback()

    assert db.query(ESLDevice).filter(ESLDevice.store_id == foreign_store.id).count() == 0


def test_foreign_product_context_cannot_resolve_or_render(db, tenant, store):
    other = _other_tenant(db)
    foreign_product = _product(db, other)
    _template(db, tenant, "BASIC", TemplateRole.BASIC.value)
    # nekonzistentní data: zařízení tenantu odkazuje na produkt jiného tenantu
    device = _device(db, tenant, product=foreign_product, store=store)

    item = _process(db, tenant, device)

    assert _latest_render(db, device) is None
    assert item.status in (JobStatus.RETRYING, JobStatus.FAILED)


# --- LEGACY PATHS REACH THE CANONICAL DECISION --------------------------------------------------

def test_erp_propagation_path_reaches_canonical_pricing_and_template(db, tenant, store):
    _template(db, tenant, "BASIC", TemplateRole.BASIC.value)
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant, base_price=Decimal("100.00"))
    _promotion(db, tenant, product, Decimal("80.00"))
    device = _device(db, tenant, product=product, store=store)

    propagate_price_change_to_assigned_devices(
        db, tenant_id=tenant.id, product_id=product.id, requested_by=None, reason="ERP_SYNC",
    )
    db.refresh(device)
    render = _latest_render(db, device)

    assert device.desired_price == 80.0
    assert device.applied_promo is True
    assert "PROMO-v1" in _texts(render)


def test_manual_process_update_job_path_reaches_canonical_pricing(db, tenant, store):
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant, base_price=Decimal("100.00"))
    _full_campaign(db, tenant, store, product, Decimal("65.00"))
    device = _device(db, tenant, product=product, store=store)

    job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=None, reason="MANUAL")
    process_update_job(db, job)
    db.refresh(device)

    assert device.desired_price == 65.0
    assert device.applied_promo is True


def test_null_assigned_template_no_longer_uses_arbitrary_generic_default(db, tenant, store):
    """
    Bod 43 zadání: dřívější PROMO-3A0 chování ("nejstarší publikovaná šablona
    tenantu, bez ohledu na roli") už NEPLATÍ. Tenant má jen CUSTOM šablonu (žádnou
    BASIC) — i když je nejstarší a publikovaná, AUTO/BASE výběr ji NESMÍ použít.
    """
    _template(db, tenant, "OLD-CUSTOM", TemplateRole.CUSTOM.value, created_at=NOW - timedelta(days=30))
    product = _product(db, tenant)
    device = _device(db, tenant, product=product, store=store)

    item = _process(db, tenant, device)

    assert _latest_render(db, device) is None
    assert item.status in (JobStatus.RETRYING, JobStatus.FAILED)
