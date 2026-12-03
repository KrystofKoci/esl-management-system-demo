"""
PROMO-3A4 / PROMO-3A4B: Campaign lifecycle / render-state reconciliation.

`reconcile_campaign_render_state` sleduje DESIRED (canonical
`resolve_effective_pricing` + `select_template_version` +
`resolve_applied_background` + `build_render_fingerprint`, sdíleno s
`process_job_item` přes jediný `resolve_render_decision`, viz
PROMO-3A4B bod 1) vs. APPLIED (`device.applied_fingerprint`) render state —
ne jen cenu jako starší `reconcile_promotion_prices` (PROMO-2). Drift beze
změny ceny (pozadí, šablona, verze, display_options) musí vytvořit update
stejně jako drift ceny.

PROMO-3A4B bod 3: trvalá konfigurační chyba (chybějící BASIC/PROMO šablona)
NESMÍ zakládat nový job na každý beat tick — `_is_repeated_campaign_config_error`
suppressuje opakování STEJNÉ chyby (`skipped_config_error_unchanged`), dokud
se konfigurace nezmění; reálné selhání doručení na zařízení (adaptér/síť)
tím není nijak ovlivněno (viz `test_real_adapter_failure_is_not_suppressed_and_remains_retryable`).

Spouštění: `docker compose exec backend python -m pytest tests/test_campaign_render_state_reconciliation.py -v`
"""
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from sqlalchemy.orm import Session

from app.adapters.esl.registry import get_adapter
from app.models.campaign import CampaignBackground, CampaignStatus, PromotionCampaign, PromotionCampaignItem, PromotionCampaignStore
from app.models.esl import ESLDevice, ESLRender, ESLStatus, ESLTemplate, ESLTemplateVersion, ESLUpdateJob, ESLUpdateJobItem, JobStatus, TemplateRole
from app.models.product import Product, Promotion
from app.models.store import Store
from app.models.tenant import Tenant
from app.services.esl_update_service import (
    STALE_RETRY_GRACE, create_update_job, process_update_job,
    reconcile_campaign_render_state, recover_stale_retrying_items,
)

NOW = datetime.now(timezone.utc)


def _other_tenant(db):
    t = Tenant(name=f"Other {uuid.uuid4().hex[:6]}", slug=f"camp-lifecycle-other-{uuid.uuid4().hex[:8]}")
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


def _product(db, tenant, *, base_price=Decimal("100.00"), name="Produkt"):
    p = Product(tenant_id=tenant.id, name=name, base_price=base_price, currency="CZK")
    db.add(p)
    db.commit()
    db.refresh(p)
    return p


def _template(db, tenant, marker, role, *, active=True, versions=((1, True),)):
    t = ESLTemplate(
        tenant_id=tenant.id, name=f"{marker} {uuid.uuid4().hex[:6]}", display_width=296, display_height=128,
        is_active=active, role=role,
    )
    db.add(t)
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
    hw = f"CAMP-{uuid.uuid4().hex[:8]}"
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


def _latest_render(db, device):
    return db.query(ESLRender).filter(ESLRender.esl_device_id == device.id).order_by(ESLRender.created_at.desc()).first()


def _texts(render):
    return [e["text"] for e in render.rendered_data["elements"]]


# --- 1. Campaign start: Base/BASIC -> Campaign/PROMO --------------------------------------

def test_campaign_start_moves_device_from_base_basic_to_campaign_promo(db: Session, tenant, store):
    _template(db, tenant, "BASIC", TemplateRole.BASIC.value)
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant, base_price=Decimal("100.00"))
    device = _device(db, tenant, product=product, store=store)

    job0 = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=None, reason="MANUAL")
    process_update_job(db, job0)
    db.refresh(device)
    assert device.applied_promo is False
    old_fingerprint = device.applied_fingerprint

    _full_campaign(db, tenant, store, product, Decimal("70.00"))

    now = datetime.now(timezone.utc)
    result = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)

    assert result["jobs_created"] == 1
    db.refresh(device)
    assert device.applied_promo is True
    assert device.desired_price == 70.0
    assert device.applied_fingerprint != old_fingerprint
    assert "PROMO-v1" in _texts(_latest_render(db, device))


# --- 2. Campaign end -> Base ----------------------------------------------------------------

def test_campaign_end_reconciles_to_base(db: Session, tenant, store):
    _template(db, tenant, "BASIC", TemplateRole.BASIC.value)
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant, base_price=Decimal("100.00"))
    device = _device(db, tenant, product=product, store=store)
    now = datetime.now(timezone.utc)

    _full_campaign(db, tenant, store, product, Decimal("70.00"), starts_at=now - timedelta(hours=2), ends_at=now - timedelta(hours=1))

    # Simuluje zařízení stále ukazující STARÝ campaign-applied stav (jako by
    # job proběhl, dokud byla kampaň ještě aktivní).
    device.applied_promo = True
    device.applied_fingerprint = "stale-campaign-fingerprint"
    db.commit()

    result = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)

    assert result["jobs_created"] == 1
    db.refresh(device)
    assert device.applied_promo is False
    assert device.desired_price == 100.0
    assert "BASIC-v1" in _texts(_latest_render(db, device))


# --- 3. Campaign end -> ERP Promotion (NE Base) ---------------------------------------------

def test_campaign_end_reconciles_to_erp_promotion_not_base(db: Session, tenant, store):
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant, base_price=Decimal("100.00"))
    device = _device(db, tenant, product=product, store=store)
    now = datetime.now(timezone.utc)

    _full_campaign(db, tenant, store, product, Decimal("70.00"), starts_at=now - timedelta(hours=2), ends_at=now - timedelta(hours=1))
    _promotion(db, tenant, product, Decimal("85.00"))

    device.applied_promo = True
    device.applied_fingerprint = "stale-campaign-fingerprint"
    db.commit()

    result = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)

    assert result["jobs_created"] == 1
    db.refresh(device)
    assert device.applied_promo is True  # pořád promo (ERP), NEvrátí se rovnou na False
    assert device.desired_price == 85.0


# --- 4. Campaign A end -> overlapping Campaign B --------------------------------------------

def test_campaign_a_end_switches_to_overlapping_campaign_b_not_base(db: Session, tenant, store):
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant, base_price=Decimal("100.00"))
    device = _device(db, tenant, product=product, store=store)
    now = datetime.now(timezone.utc)

    _full_campaign(db, tenant, store, product, Decimal("70.00"),
                   starts_at=now - timedelta(days=5), ends_at=now - timedelta(hours=1), name="A")
    _full_campaign(db, tenant, store, product, Decimal("60.00"),
                   starts_at=now - timedelta(days=1), ends_at=now + timedelta(days=1), name="B")

    device.applied_promo = True
    device.applied_fingerprint = "stale-a-fingerprint"
    db.commit()

    result = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)

    assert result["jobs_created"] == 1
    db.refresh(device)
    assert device.applied_promo is True
    assert device.desired_price == 60.0  # cena kampaně B, NIKDY vlastní priority logika


def test_campaign_a_cancel_switches_to_overlapping_campaign_b_not_base(db: Session, tenant, store):
    """PROMO-3A9 bod 5: rozšíření `test_campaign_a_end_switches_to_overlapping_campaign_b_not_base`
    o CANCELLED cestu — dosud byl overlap-fallthrough ověřen jen pro uplynutí
    ends_at, ne pro explicitní zrušení vítězné kampaně."""
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant, base_price=Decimal("100.00"))
    device = _device(db, tenant, product=product, store=store)
    now = datetime.now(timezone.utc)

    # A má NOVĚJŠÍ starts_at než B -> dokud je SCHEDULED, je to A, kdo vítězí
    # tie-break (viz test_latest_starts_at_wins) — teprve zrušení A ji z
    # resolveru vyřadí a musí se uplatnit B, ne base.
    campaign_a, _ = _full_campaign(db, tenant, store, product, Decimal("70.00"),
                                   starts_at=now - timedelta(days=1), ends_at=now + timedelta(days=5), name="A")
    _full_campaign(db, tenant, store, product, Decimal("60.00"),
                   starts_at=now - timedelta(days=5), ends_at=now + timedelta(days=1), name="B")

    campaign_a.status = CampaignStatus.CANCELLED.value
    db.commit()

    device.applied_promo = True
    device.applied_fingerprint = "stale-a-fingerprint"
    db.commit()

    result = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)

    assert result["jobs_created"] == 1
    db.refresh(device)
    assert device.applied_promo is True
    assert device.desired_price == 60.0  # cena kampaně B, NE base, i když A byla vítězná a je zrušená


# --- 5. cancel: Campaign -> next effective state --------------------------------------------

def test_campaign_cancel_reconciles_to_next_effective_state(db: Session, tenant, store):
    _template(db, tenant, "BASIC", TemplateRole.BASIC.value)
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant, base_price=Decimal("100.00"))
    device = _device(db, tenant, product=product, store=store)
    now = datetime.now(timezone.utc)

    campaign, _ = _full_campaign(db, tenant, store, product, Decimal("70.00"))
    campaign.status = CampaignStatus.CANCELLED.value
    db.commit()

    device.applied_promo = True
    device.applied_fingerprint = "stale-cancelled-fingerprint"
    db.commit()

    result = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)

    assert result["jobs_created"] == 1
    db.refresh(device)
    assert device.applied_promo is False
    assert device.desired_price == 100.0


# --- 6. promo_price edit -> update vznikne ---------------------------------------------------

def test_promo_price_edit_triggers_update(db: Session, tenant, store):
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant, base_price=Decimal("100.00"))
    device = _device(db, tenant, product=product, store=store)
    now = datetime.now(timezone.utc)

    campaign, item = _full_campaign(db, tenant, store, product, Decimal("70.00"))
    reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    db.refresh(device)
    assert device.desired_price == 70.0
    fp1 = device.applied_fingerprint

    item.promo_price = Decimal("60.00")
    db.commit()

    result = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    assert result["jobs_created"] == 1
    db.refresh(device)
    assert device.desired_price == 60.0
    assert device.applied_fingerprint != fp1


# --- 7. background YELLOW -> RED při stejné ceně: update vznikne ----------------------------

def test_background_change_same_price_triggers_update(db: Session, tenant, store):
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant, base_price=Decimal("100.00"))
    device = _device(db, tenant, product=product, store=store, display_colors=["black", "white", "yellow", "red"])
    now = datetime.now(timezone.utc)

    campaign, _ = _full_campaign(db, tenant, store, product, Decimal("70.00"), background=CampaignBackground.YELLOW.value)
    reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    db.refresh(device)
    fp1 = device.applied_fingerprint
    assert _latest_render(db, device).rendered_data["background_applied"] == "YELLOW"

    campaign.background = CampaignBackground.RED.value
    db.commit()

    result = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    assert result["jobs_created"] == 1
    db.refresh(device)
    assert device.desired_price == 70.0  # cena beze změny
    assert device.applied_fingerprint != fp1
    assert _latest_render(db, device).rendered_data["background_applied"] == "RED"


# --- 8. template change při stejné ceně: update vznikne -------------------------------------

def test_campaign_template_change_same_price_triggers_update(db: Session, tenant, store):
    promo1, promo1_versions = _template(db, tenant, "PROMO1", TemplateRole.PROMO.value)
    promo2, promo2_versions = _template(db, tenant, "PROMO2", TemplateRole.PROMO.value)
    product = _product(db, tenant, base_price=Decimal("100.00"))
    device = _device(db, tenant, product=product, store=store)
    now = datetime.now(timezone.utc)

    campaign, _ = _full_campaign(db, tenant, store, product, Decimal("70.00"), template_id=promo1.id)
    reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    db.refresh(device)
    fp1 = device.applied_fingerprint
    assert _latest_render(db, device).template_version_id == promo1_versions[1].id

    campaign.template_id = promo2.id
    db.commit()

    result = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    assert result["jobs_created"] == 1
    db.refresh(device)
    assert device.desired_price == 70.0
    assert device.applied_fingerprint != fp1
    assert _latest_render(db, device).template_version_id == promo2_versions[1].id


# --- 9. display_options change: update vznikne -----------------------------------------------

def test_display_options_change_triggers_update(db: Session, tenant, store):
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant, base_price=Decimal("100.00"))
    device = _device(db, tenant, product=product, store=store)
    now = datetime.now(timezone.utc)

    campaign = _campaign(db, tenant)
    _campaign_store(db, campaign, store)
    _campaign_item(db, campaign, product, Decimal("70.00"))
    reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    db.refresh(device)
    fp1 = device.applied_fingerprint

    campaign.display_options = {"show_original_price": False}
    db.commit()

    result = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    assert result["jobs_created"] == 1
    db.refresh(device)
    assert device.applied_fingerprint != fp1


# --- 10. store added: newly affected device dostane update ----------------------------------

def test_store_added_to_campaign_newly_affected_device_gets_update(db: Session, tenant):
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    store_a, store_b = _store(db, tenant, "A"), _store(db, tenant, "B")
    product = _product(db, tenant, base_price=Decimal("100.00"))
    device_b = _device(db, tenant, product=product, store=store_b)

    campaign = _campaign(db, tenant)
    _campaign_store(db, campaign, store_a)
    _campaign_item(db, campaign, product, Decimal("70.00"))

    now = datetime.now(timezone.utc)
    result = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    assert result["jobs_created"] == 0  # device_b zatím není v store_a
    db.refresh(device_b)
    assert device_b.applied_promo is False

    _campaign_store(db, campaign, store_b)  # store PŘIDÁN

    result2 = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    assert result2["jobs_created"] == 1
    db.refresh(device_b)
    assert device_b.applied_promo is True
    assert device_b.desired_price == 70.0


# --- 11. store removed: formerly affected device se vrátí na next effective state -----------

def test_store_removed_from_campaign_formerly_affected_device_reconciles(db: Session, tenant, store):
    _template(db, tenant, "BASIC", TemplateRole.BASIC.value)
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant, base_price=Decimal("100.00"))
    device = _device(db, tenant, product=product, store=store)
    now = datetime.now(timezone.utc)

    campaign, _ = _full_campaign(db, tenant, store, product, Decimal("70.00"))
    reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    db.refresh(device)
    assert device.applied_promo is True

    db.query(PromotionCampaignStore).filter(
        PromotionCampaignStore.campaign_id == campaign.id, PromotionCampaignStore.store_id == store.id,
    ).delete()
    db.commit()

    result = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    assert result["jobs_created"] == 1
    db.refresh(device)
    assert device.applied_promo is False
    assert device.desired_price == 100.0


# --- 12. product added -----------------------------------------------------------------------

def test_product_added_to_campaign_newly_affected_device_gets_update(db: Session, tenant, store):
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product_a = _product(db, tenant, base_price=Decimal("100.00"), name="A")
    product_b = _product(db, tenant, base_price=Decimal("50.00"), name="B")
    device_b = _device(db, tenant, product=product_b, store=store)

    campaign = _campaign(db, tenant)
    _campaign_store(db, campaign, store)
    _campaign_item(db, campaign, product_a, Decimal("70.00"))

    now = datetime.now(timezone.utc)
    result = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    assert result["jobs_created"] == 0
    db.refresh(device_b)
    assert device_b.applied_promo is False

    _campaign_item(db, campaign, product_b, Decimal("30.00"))  # produkt PŘIDÁN

    result2 = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    assert result2["jobs_created"] == 1
    db.refresh(device_b)
    assert device_b.applied_promo is True
    assert device_b.desired_price == 30.0


# --- 13. product removed ----------------------------------------------------------------------

def test_product_removed_from_campaign_formerly_affected_device_reconciles(db: Session, tenant, store):
    _template(db, tenant, "BASIC", TemplateRole.BASIC.value)
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant, base_price=Decimal("100.00"))
    device = _device(db, tenant, product=product, store=store)
    now = datetime.now(timezone.utc)

    campaign, item = _full_campaign(db, tenant, store, product, Decimal("70.00"))
    reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    db.refresh(device)
    assert device.applied_promo is True

    db.query(PromotionCampaignItem).filter(PromotionCampaignItem.id == item.id).delete()
    db.commit()

    result = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    assert result["jobs_created"] == 1
    db.refresh(device)
    assert device.applied_promo is False
    assert device.desired_price == 100.0


# --- 14. unsupported YELLOW -> WHITE: fingerprint stabilní, žádný job storm -----------------

def test_unsupported_background_fingerprint_stable_no_job_storm(db: Session, tenant, store):
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant, base_price=Decimal("100.00"))
    device = _device(db, tenant, product=product, store=store, display_colors=["black", "white"])  # bez yellow
    now = datetime.now(timezone.utc)

    _full_campaign(db, tenant, store, product, Decimal("70.00"), background=CampaignBackground.YELLOW.value)

    result1 = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    assert result1["jobs_created"] == 1
    db.refresh(device)
    render1 = _latest_render(db, device)
    assert render1.rendered_data["background_requested"] == "YELLOW"
    assert render1.rendered_data["background_applied"] == "WHITE"
    fp1 = device.applied_fingerprint

    result2 = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    assert result2["jobs_created"] == 0  # STABILNÍ, žádný job storm
    db.refresh(device)
    assert device.applied_fingerprint == fp1


# --- 15. identical repeated reconciliation: 0 duplicate jobs --------------------------------

def test_repeated_reconciliation_without_change_creates_no_jobs(db: Session, tenant, store):
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant, base_price=Decimal("100.00"))
    _device(db, tenant, product=product, store=store)
    now = datetime.now(timezone.utc)
    _full_campaign(db, tenant, store, product, Decimal("70.00"))

    first = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    assert first["jobs_created"] == 1
    second = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    assert second["jobs_created"] == 0
    assert second["skipped_no_change"] == 1


# --- 16. pending job: žádný duplicate ---------------------------------------------------------

def test_pending_job_blocks_duplicate_reconciliation(db: Session, tenant, store):
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant, base_price=Decimal("100.00"))
    device = _device(db, tenant, product=product, store=store)
    now = datetime.now(timezone.utc)
    _full_campaign(db, tenant, store, product, Decimal("70.00"))

    create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=None, reason="MANUAL")  # QUEUED, nezpracovaný

    result = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    assert result["jobs_created"] == 0
    assert result["skipped_pending"] == 1


# --- 17. stale RETRYING: PROMO-2.1 sémantika zůstává správná --------------------------------

def test_stale_retrying_item_does_not_block_campaign_reconciliation(db: Session, tenant, store):
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant, base_price=Decimal("100.00"))
    device = _device(db, tenant, product=product, store=store)
    now = datetime.now(timezone.utc)

    get_adapter("simulator").set_always_fail(device.hardware_id, True)
    job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=None, reason="MANUAL")
    process_update_job(db, job)
    item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).first()
    db.refresh(item)
    assert item.status == JobStatus.RETRYING
    item.next_retry_at = now - STALE_RETRY_GRACE - timedelta(seconds=30)
    db.commit()
    get_adapter("simulator").clear_failure_injection(device.hardware_id)

    try:
        _full_campaign(db, tenant, store, product, Decimal("70.00"))

        result = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
        assert result["jobs_created"] == 1  # stale item nezablokoval
        db.refresh(device)
        assert device.desired_price == 70.0
    finally:
        # Campaign reconciliation vytváří NOVÝ job, ale nikdy nesahá na starý
        # osiřelý stale RETRYING item (to není její odpovědnost — viz
        # PROMO-2.1 recover_stale_retrying_items). Úklid zde zabraňuje, aby
        # tento uměle "stale-ifikovaný" řádek zůstal jako věčný kandidát pro
        # JAKÝKOLI pozdější globální sweep ve stejné pytest session.
        recover_stale_retrying_items(db, now=now)


# --- 18/19. different store / different tenant: neovlivněn ----------------------------------

def test_different_store_unaffected(db: Session, tenant):
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    store_a, store_b = _store(db, tenant, "A"), _store(db, tenant, "B")
    product = _product(db, tenant, base_price=Decimal("100.00"))
    device_b = _device(db, tenant, product=product, store=store_b)

    _full_campaign(db, tenant, store_a, product, Decimal("70.00"))
    now = datetime.now(timezone.utc)
    result = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    assert result["jobs_created"] == 0
    db.refresh(device_b)
    assert device_b.applied_promo is False


def test_different_tenant_unaffected(db: Session, tenant, store):
    other = _other_tenant(db)
    other_store = _store(db, other, "OtherStore")
    _template(db, other, "PROMO", TemplateRole.PROMO.value)
    product_other = _product(db, other, base_price=Decimal("100.00"))
    device_other = _device(db, other, product=product_other, store=other_store)
    _full_campaign(db, other, other_store, product_other, Decimal("70.00"))

    now = datetime.now(timezone.utc)
    result = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)  # skopeno na NÁŠ tenant
    assert result["candidates_checked"] == 0
    db.refresh(device_other)
    assert device_other.applied_promo is False


# --- 20. storeless device: Campaign se nepoužije ---------------------------------------------

def test_storeless_device_campaign_not_applied(db: Session, tenant, store):
    _template(db, tenant, "BASIC", TemplateRole.BASIC.value)
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant, base_price=Decimal("100.00"))
    _device(db, tenant, product=product, store=None)  # bez store
    _full_campaign(db, tenant, store, product, Decimal("70.00"))

    now = datetime.now(timezone.utc)
    result = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    assert result["candidates_checked"] == 0  # storeless zařízení nikdy nematchne campaign_covered dotaz


# --- 21. fixed template device: layout zůstane fixed, effective promo price se změní --------

def test_fixed_template_device_layout_fixed_price_changes(db: Session, tenant, store):
    fixed, fixed_versions = _template(db, tenant, "FIXED", TemplateRole.CUSTOM.value)
    product = _product(db, tenant, base_price=Decimal("100.00"))
    device = _device(db, tenant, product=product, template=fixed, store=store)
    now = datetime.now(timezone.utc)

    _full_campaign(db, tenant, store, product, Decimal("70.00"))
    result = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    assert result["jobs_created"] == 1
    db.refresh(device)
    assert device.desired_price == 70.0
    render = _latest_render(db, device)
    assert render.template_version_id == fixed_versions[1].id
    assert "FIXED-v1" in _texts(render)


# --- 22. fingerprint NULL: bezpečné initial reconciliation chování --------------------------

def test_null_applied_fingerprint_gets_initial_reconciliation(db: Session, tenant, store):
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant, base_price=Decimal("100.00"))
    device = _device(db, tenant, product=product, store=store)
    assert device.applied_fingerprint is None
    _full_campaign(db, tenant, store, product, Decimal("70.00"))

    now = datetime.now(timezone.utc)
    result = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    assert result["jobs_created"] == 1
    db.refresh(device)
    assert device.applied_fingerprint is not None


# --- 23. concurrent reconciliation runs: max 1 executable update path per device ------------

def test_concurrent_reconciliation_runs_create_only_one_job(db: Session, tenant, store):
    import threading

    from app.db.session import SessionLocal

    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant, base_price=Decimal("100.00"))
    device = _device(db, tenant, product=product, store=store)
    device_id = device.id
    tenant_id = tenant.id
    _full_campaign(db, tenant, store, product, Decimal("70.00"))
    now = datetime.now(timezone.utc)

    errors: list = []
    barrier = threading.Barrier(2)

    def worker() -> None:
        session = SessionLocal()
        try:
            barrier.wait(timeout=5)
            reconcile_campaign_render_state(session, now=now, tenant_id=tenant_id)
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)
        finally:
            session.close()

    t1 = threading.Thread(target=worker)
    t2 = threading.Thread(target=worker)
    t1.start()
    t2.start()
    t1.join(timeout=15)
    t2.join(timeout=15)

    assert not errors, f"reconciliation thread(y) selhaly: {errors}"

    db.expire_all()
    items = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.esl_device_id == device_id).all()
    assert len(items) == 1, f"Očekáván přesně JEDEN job item, nalezeno {len(items)}"
    assert items[0].status == JobStatus.SUCCESS


# --- 24. campaign edit + same effective output: žádný zbytečný update -----------------------

def test_campaign_edit_with_identical_effective_output_creates_no_update(db: Session, tenant, store):
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant, base_price=Decimal("100.00"))
    device = _device(db, tenant, product=product, store=store)
    now = datetime.now(timezone.utc)

    campaign, _ = _full_campaign(db, tenant, store, product, Decimal("70.00"), name="Original Name")
    reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    db.refresh(device)
    fp1 = device.applied_fingerprint

    campaign.name = "Renamed Campaign"  # edit, který NEOVLIVNÍ rendered/fingerprintovaná pole
    db.commit()

    result = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    assert result["jobs_created"] == 0
    db.refresh(device)
    assert device.applied_fingerprint == fp1


# =================================================================================================
# PROMO-3A4B bod 2: fixed-template fingerprint round-trip (uzavírá jedinou chybějící round-trip
# mezeru identifikovanou v PROMO-3A4 final verifikaci — viz test_process_job_item_effective_pricing
# pro AUTO/unsupported-color round-trip, které už existovaly).
# =================================================================================================

def test_fixed_template_round_trip_no_duplicate_after_success(db: Session, tenant, store):
    fixed, fixed_versions = _template(db, tenant, "FIXED", TemplateRole.CUSTOM.value)
    product = _product(db, tenant, base_price=Decimal("100.00"))
    device = _device(db, tenant, product=product, template=fixed, store=store)
    now = datetime.now(timezone.utc)

    _full_campaign(db, tenant, store, product, Decimal("70.00"))

    first = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    assert first["jobs_created"] == 1
    db.refresh(device)
    assert device.desired_price == 70.0  # effective promo price je campaign-aware
    fp1 = device.applied_fingerprint
    assert fp1 is not None
    render1 = _latest_render(db, device)
    assert render1.template_version_id == fixed_versions[1].id  # layout zůstává FIXED
    assert "FIXED-v1" in _texts(render1)

    second = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    assert second["jobs_created"] == 0  # ZERO nových jobů
    assert second["skipped_no_change"] == 1
    db.refresh(device)
    assert device.applied_fingerprint == fp1  # stabilní round-trip


# =================================================================================================
# PROMO-3A4B bod 3/5: persistent config-error suppression — chybějící PROMO/BASIC šablona nesmí
# zakládat nový job na každý beat tick, ale skutečné selhání doručení (adaptér/síť) musí zůstat
# plně retryovatelné.
# =================================================================================================

def _exhaust_to_failed(db: Session, device_id: uuid.UUID) -> None:
    """
    Simuluje vyčerpání automatického Celery retry (deterministická config
    chyba selže identicky při každém pokusu, viz PROMO-3A4 final verifikace
    bod B: reálná retry chain — ~15-20s lineárního backoffu — se v testu
    nečeká, jen se její TERMINÁLNÍ výsledek napřímo nastaví, stejný vzor
    jako `test_stale_retrying_item_does_not_block_campaign_reconciliation`).
    """
    item = (
        db.query(ESLUpdateJobItem)
        .filter(ESLUpdateJobItem.esl_device_id == device_id)
        .order_by(ESLUpdateJobItem.created_at.desc())
        .first()
    )
    item.attempts = item.max_attempts
    item.status = JobStatus.FAILED
    item.next_retry_at = None
    db.commit()


def test_missing_promo_template_first_detection_creates_one_failure_path(db: Session, tenant, store):
    # (A) žádná PROMO šablona vůbec neexistuje — první detekce projde NORMÁLNÍ
    # execution+retry cestou (jeden job, jeden item, viditelná chyba), žádné tiché skrytí.
    product = _product(db, tenant, base_price=Decimal("100.00"))
    device = _device(db, tenant, product=product, store=store)
    now = datetime.now(timezone.utc)
    _full_campaign(db, tenant, store, product, Decimal("70.00"))

    result = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    assert result["jobs_created_config_error"] == 1
    assert result["jobs_created"] == 0

    items = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.esl_device_id == device.id).all()
    assert len(items) == 1  # AT MOST JEDNA failure/error cesta
    assert items[0].status == JobStatus.RETRYING  # attempts=1 < max_attempts=3, ještě ne terminální
    assert "PROMO" in (items[0].last_error or "")


def test_missing_promo_template_repeated_ticks_create_no_job_storm(db: Session, tenant, store):
    # (B) druhý/třetí tick beze změny configu -> žádné další ESLUpdateJob řádky
    product = _product(db, tenant, base_price=Decimal("100.00"))
    device = _device(db, tenant, product=product, store=store)
    now = datetime.now(timezone.utc)
    _full_campaign(db, tenant, store, product, Decimal("70.00"))

    first = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    assert first["jobs_created_config_error"] == 1
    _exhaust_to_failed(db, device.id)  # retry chain "doběhla" na terminální FAILED

    second = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    third = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)

    assert second["jobs_created_config_error"] == 0
    assert second["skipped_config_error_unchanged"] == 1
    assert third["jobs_created_config_error"] == 0
    assert third["skipped_config_error_unchanged"] == 1

    items = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.esl_device_id == device.id).all()
    assert len(items) == 1  # stále jen JEDEN job/item napříč třemi tiky


def test_missing_promo_template_recovers_once_template_published(db: Session, tenant, store):
    # (C) šablona se stane platnou -> další reconciliace vytvoří update a SUCCESS
    product = _product(db, tenant, base_price=Decimal("100.00"))
    device = _device(db, tenant, product=product, store=store)
    now = datetime.now(timezone.utc)
    _full_campaign(db, tenant, store, product, Decimal("70.00"))

    reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    _exhaust_to_failed(db, device.id)
    suppressed = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    assert suppressed["skipped_config_error_unchanged"] == 1

    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)  # config opraven

    result = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    assert result["jobs_created"] == 1
    assert result["jobs_created_config_error"] == 0
    assert result["skipped_config_error_unchanged"] == 0
    db.refresh(device)
    assert device.applied_promo is True
    assert device.desired_price == 70.0
    assert device.applied_fingerprint is not None


def test_missing_basic_template_after_campaign_end_is_suppressed_like_promo(db: Session, tenant, store):
    # (D) stejné chování i pro chybějící BASIC (po skončení kampaně, zařízení potřebuje BASE/BASIC)
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)  # existuje jen PROMO, žádná BASIC
    product = _product(db, tenant, base_price=Decimal("100.00"))
    device = _device(db, tenant, product=product, store=store)
    now = datetime.now(timezone.utc)

    _full_campaign(
        db, tenant, store, product, Decimal("70.00"),
        starts_at=now - timedelta(hours=2), ends_at=now - timedelta(hours=1),  # kampaň už skončila
    )
    device.applied_promo = True
    device.applied_fingerprint = "stale-campaign-fingerprint"
    db.commit()

    first = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    assert first["jobs_created_config_error"] == 1  # potřebuje BASIC, chybí
    _exhaust_to_failed(db, device.id)

    second = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    assert second["jobs_created_config_error"] == 0
    assert second["skipped_config_error_unchanged"] == 1

    items = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.esl_device_id == device.id).all()
    assert len(items) == 1
    assert "BASIC" in (items[0].last_error or "")

    _template(db, tenant, "BASIC", TemplateRole.BASIC.value)  # config opraven

    third = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
    assert third["jobs_created"] == 1
    db.refresh(device)
    assert device.applied_promo is False
    assert device.desired_price == 100.0


def test_real_adapter_failure_is_not_suppressed_and_remains_retryable(db: Session, tenant, store):
    # (E) skutečné selhání doručení (adaptér/síť) NENÍ konfigurační chyba — resolve_render_decision
    # ho vůbec nevidí (nastává až UVNITŘ process_job_item, PO úspěšném resolve_render_decision),
    # takže suppression se na něj strukturálně nemůže aplikovat.
    _template(db, tenant, "PROMO", TemplateRole.PROMO.value)
    product = _product(db, tenant, base_price=Decimal("100.00"))
    device = _device(db, tenant, product=product, store=store)
    now = datetime.now(timezone.utc)
    _full_campaign(db, tenant, store, product, Decimal("70.00"))

    # 8A-2B-6: "retryovatelné" selhání doručení je DOČASNÉ odmítnutí; trvalé se už neopakuje.
    get_adapter("simulator").set_fail_next_n_updates(device.hardware_id, 99)
    try:
        first = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
        assert first["jobs_created"] == 1  # skutečný delivery pokus, NE jobs_created_config_error
        assert first["jobs_created_config_error"] == 0

        item = (
            db.query(ESLUpdateJobItem)
            .filter(ESLUpdateJobItem.esl_device_id == device.id)
            .order_by(ESLUpdateJobItem.created_at.desc())
            .first()
        )
        assert item.status == JobStatus.RETRYING
        assert "PROMO" not in (item.last_error or "") and "BASIC" not in (item.last_error or "")

        # Simuluje vyčerpání automatického Celery retry (stejný vzor jako u
        # `test_stale_retrying_item_does_not_block_campaign_reconciliation`) —
        # bez závislosti na reálném čekání na broker countdown.
        item.attempts = item.max_attempts
        item.status = JobStatus.FAILED
        item.next_retry_at = None
        db.commit()

        get_adapter("simulator").clear_failure_injection(device.hardware_id)

        second = reconcile_campaign_render_state(db, now=now, tenant_id=tenant.id)
        assert second["jobs_created"] == 1  # normální retry, NE suppressed
        assert second["skipped_config_error_unchanged"] == 0
        db.refresh(device)
        assert device.applied_fingerprint is not None
        assert device.desired_price == 70.0
    finally:
        get_adapter("simulator").clear_failure_injection(device.hardware_id)
        recover_stale_retrying_items(db, now=now)
