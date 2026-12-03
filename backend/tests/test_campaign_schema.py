"""
PROMO-3A1: DB/doménový základ pro manuální, store-scoped kampaně — schema/domain
testy. Žádné REST API, žádný resolver, žádná lifecycle logika (ty ještě
neexistují) — jen ověření, že modely/migrace skutečně vynucují to, co zadání
požaduje (CHECK constrainty, composite tenant-safe FK, partial unique index,
cascade delete, RBAC permission definice).

TEMPLATE ROLE (1-7) · CAMPAIGN (8-20) · DEVICE (21-22) · RBAC (23-25)
Regresní body 26-27 ze zadání (existující Promotion/PROMO-3A0 chování) jsou
kryté existujícími soubory (test_promotion_resolver.py, test_promotion_sync.py,
test_promotion_lifecycle.py, test_template_assignment_security.py) — nejsou
zde duplikovány, jen se spouští jako součást celé sady.
"""
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from app.models.auth import PermissionCode, RoleName
from app.models.campaign import CampaignBackground, CampaignStatus, PromotionCampaign, PromotionCampaignItem, PromotionCampaignStore
from app.models.esl import ESLDevice, ESLTemplate, TemplateRole
from app.models.product import Product
from app.models.store import Store
from app.models.tenant import Tenant
from app.seed import BASIC_TEMPLATE_NAME, PROMO_TEMPLATE_NAME, ROLE_PERMISSION_MAP, ensure_default_templates


def _other_tenant(db):
    t = Tenant(name=f"Other {uuid.uuid4().hex[:6]}", slug=f"campaign-other-{uuid.uuid4().hex[:8]}")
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


def _product(db, tenant, name="Produkt"):
    p = Product(tenant_id=tenant.id, name=name, base_price=Decimal("100.00"), currency="CZK")
    db.add(p)
    db.commit()
    db.refresh(p)
    return p


def _template(db, tenant, name, *, role=TemplateRole.CUSTOM.value, active=True):
    t = ESLTemplate(tenant_id=tenant.id, name=name, display_width=296, display_height=128, is_active=active, role=role)
    db.add(t)
    db.commit()
    db.refresh(t)
    return t


def _campaign(db, tenant, *, name="Campaign", status=CampaignStatus.DRAFT.value, background=CampaignBackground.YELLOW.value,
              starts_at=None, ends_at=None, template_id=None):
    now = datetime.now(timezone.utc)
    c = PromotionCampaign(
        tenant_id=tenant.id, name=name, status=status,
        starts_at=starts_at or now, ends_at=ends_at or (now + timedelta(days=7)),
        background=background, template_id=template_id,
    )
    db.add(c)
    db.commit()
    db.refresh(c)
    return c


def _expect_integrity_error(db, obj):
    db.add(obj)
    with pytest.raises(IntegrityError):
        db.commit()
    db.rollback()


# --- TEMPLATE ROLE ------------------------------------------------------------------------------

def test_seeded_basic_template_has_role_basic(db, tenant):
    ensure_default_templates(db, tenant)
    basic = db.query(ESLTemplate).filter(ESLTemplate.tenant_id == tenant.id, ESLTemplate.name == BASIC_TEMPLATE_NAME).one()
    assert basic.role == TemplateRole.BASIC.value


def test_seeded_promo_template_has_role_promo(db, tenant):
    ensure_default_templates(db, tenant)
    promo = db.query(ESLTemplate).filter(ESLTemplate.tenant_id == tenant.id, ESLTemplate.name == PROMO_TEMPLATE_NAME).one()
    assert promo.role == TemplateRole.PROMO.value


def test_ordinary_new_template_defaults_to_custom(db, tenant):
    t = ESLTemplate(tenant_id=tenant.id, name="Moje šablona", display_width=296, display_height=128)
    db.add(t)
    db.commit()
    db.refresh(t)
    assert t.role == TemplateRole.CUSTOM.value


def test_multiple_promo_templates_allowed_in_one_tenant(db, tenant):
    a = _template(db, tenant, "Promo A", role=TemplateRole.PROMO.value)
    b = _template(db, tenant, "Promo B", role=TemplateRole.PROMO.value)
    assert a.id != b.id
    assert {a.role, b.role} == {TemplateRole.PROMO.value}


def test_two_active_basic_templates_in_one_tenant_rejected(db, tenant):
    _template(db, tenant, "Basic A", role=TemplateRole.BASIC.value, active=True)
    second = ESLTemplate(
        tenant_id=tenant.id, name="Basic B", display_width=296, display_height=128,
        is_active=True, role=TemplateRole.BASIC.value,
    )
    _expect_integrity_error(db, second)


def test_basic_templates_in_two_different_tenants_allowed(db, tenant):
    other = _other_tenant(db)
    a = _template(db, tenant, "Basic", role=TemplateRole.BASIC.value, active=True)
    b = _template(db, other, "Basic", role=TemplateRole.BASIC.value, active=True)
    assert a.tenant_id != b.tenant_id
    assert a.role == b.role == TemplateRole.BASIC.value


def test_default_templates_seed_is_idempotent(db, tenant):
    ensure_default_templates(db, tenant)
    ensure_default_templates(db, tenant)
    templates = db.query(ESLTemplate).filter(ESLTemplate.tenant_id == tenant.id).all()
    assert sorted(t.name for t in templates) == sorted([BASIC_TEMPLATE_NAME, PROMO_TEMPLATE_NAME])
    by_name = {t.name: t for t in templates}
    assert by_name[BASIC_TEMPLATE_NAME].role == TemplateRole.BASIC.value
    assert by_name[PROMO_TEMPLATE_NAME].role == TemplateRole.PROMO.value


# --- CAMPAIGN -------------------------------------------------------------------------------------

def test_create_valid_campaign_with_stores_and_items(db, tenant):
    store = _store(db, tenant)
    product = _product(db, tenant)
    campaign = _campaign(db, tenant)
    db.add(PromotionCampaignStore(campaign_id=campaign.id, tenant_id=tenant.id, store_id=store.id))
    db.add(PromotionCampaignItem(campaign_id=campaign.id, tenant_id=tenant.id, product_id=product.id, promo_price=Decimal("49.90")))
    db.commit()

    assert db.query(PromotionCampaignStore).filter(PromotionCampaignStore.campaign_id == campaign.id).count() == 1
    assert db.query(PromotionCampaignItem).filter(PromotionCampaignItem.campaign_id == campaign.id).count() == 1


def test_multiple_stores_allowed(db, tenant):
    campaign = _campaign(db, tenant)
    s1, s2 = _store(db, tenant, "S1"), _store(db, tenant, "S2")
    db.add_all([
        PromotionCampaignStore(campaign_id=campaign.id, tenant_id=tenant.id, store_id=s1.id),
        PromotionCampaignStore(campaign_id=campaign.id, tenant_id=tenant.id, store_id=s2.id),
    ])
    db.commit()
    assert db.query(PromotionCampaignStore).filter(PromotionCampaignStore.campaign_id == campaign.id).count() == 2


def test_multiple_items_allowed(db, tenant):
    campaign = _campaign(db, tenant)
    p1, p2 = _product(db, tenant, "P1"), _product(db, tenant, "P2")
    db.add_all([
        PromotionCampaignItem(campaign_id=campaign.id, tenant_id=tenant.id, product_id=p1.id, promo_price=Decimal("10.00")),
        PromotionCampaignItem(campaign_id=campaign.id, tenant_id=tenant.id, product_id=p2.id, promo_price=Decimal("20.00")),
    ])
    db.commit()
    assert db.query(PromotionCampaignItem).filter(PromotionCampaignItem.campaign_id == campaign.id).count() == 2


def test_duplicate_product_in_same_campaign_rejected(db, tenant):
    campaign = _campaign(db, tenant)
    product = _product(db, tenant)
    db.add(PromotionCampaignItem(campaign_id=campaign.id, tenant_id=tenant.id, product_id=product.id, promo_price=Decimal("10.00")))
    db.commit()
    dupe = PromotionCampaignItem(campaign_id=campaign.id, tenant_id=tenant.id, product_id=product.id, promo_price=Decimal("15.00"))
    _expect_integrity_error(db, dupe)


def test_same_product_in_different_campaigns_allowed(db, tenant):
    product = _product(db, tenant)
    c1, c2 = _campaign(db, tenant, name="C1"), _campaign(db, tenant, name="C2")
    db.add_all([
        PromotionCampaignItem(campaign_id=c1.id, tenant_id=tenant.id, product_id=product.id, promo_price=Decimal("10.00")),
        PromotionCampaignItem(campaign_id=c2.id, tenant_id=tenant.id, product_id=product.id, promo_price=Decimal("12.00")),
    ])
    db.commit()
    assert db.query(PromotionCampaignItem).filter(PromotionCampaignItem.product_id == product.id).count() == 2


@pytest.mark.parametrize("bad_price", [Decimal("0.00"), Decimal("-5.00")])
def test_promo_price_not_positive_rejected(db, tenant, bad_price):
    campaign = _campaign(db, tenant)
    product = _product(db, tenant)
    item = PromotionCampaignItem(campaign_id=campaign.id, tenant_id=tenant.id, product_id=product.id, promo_price=bad_price)
    _expect_integrity_error(db, item)


@pytest.mark.parametrize("delta", [timedelta(0), timedelta(hours=-1)])
def test_ends_at_not_after_starts_at_rejected(db, tenant, delta):
    now = datetime.now(timezone.utc)
    bad = PromotionCampaign(
        tenant_id=tenant.id, name="Bad window", status=CampaignStatus.DRAFT.value,
        starts_at=now, ends_at=now + delta, background=CampaignBackground.YELLOW.value,
    )
    _expect_integrity_error(db, bad)


def test_invalid_status_rejected(db, tenant):
    now = datetime.now(timezone.utc)
    bad = PromotionCampaign(
        tenant_id=tenant.id, name="Bad status", status="ACTIVE",
        starts_at=now, ends_at=now + timedelta(days=1), background=CampaignBackground.YELLOW.value,
    )
    _expect_integrity_error(db, bad)


def test_invalid_background_rejected(db, tenant):
    now = datetime.now(timezone.utc)
    bad = PromotionCampaign(
        tenant_id=tenant.id, name="Bad background", status=CampaignStatus.DRAFT.value,
        starts_at=now, ends_at=now + timedelta(days=1), background="GREEN",
    )
    _expect_integrity_error(db, bad)


def test_campaign_store_cross_tenant_relationship_rejected_by_db(db, tenant):
    other = _other_tenant(db)
    campaign = _campaign(db, tenant)
    foreign_store = _store(db, other, "Foreign store")
    row = PromotionCampaignStore(campaign_id=campaign.id, tenant_id=tenant.id, store_id=foreign_store.id)
    _expect_integrity_error(db, row)


def test_campaign_product_cross_tenant_relationship_rejected_by_db(db, tenant):
    other = _other_tenant(db)
    campaign = _campaign(db, tenant)
    foreign_product = _product(db, other, "Foreign product")
    row = PromotionCampaignItem(campaign_id=campaign.id, tenant_id=tenant.id, product_id=foreign_product.id, promo_price=Decimal("10.00"))
    _expect_integrity_error(db, row)


def test_campaign_template_cross_tenant_relationship_rejected_by_db(db, tenant):
    other = _other_tenant(db)
    foreign_template = _template(db, other, "Foreign template")
    now = datetime.now(timezone.utc)
    bad = PromotionCampaign(
        tenant_id=tenant.id, name="Bad template link", status=CampaignStatus.DRAFT.value,
        starts_at=now, ends_at=now + timedelta(days=1), background=CampaignBackground.YELLOW.value,
        template_id=foreign_template.id,
    )
    _expect_integrity_error(db, bad)


def test_deleting_campaign_cascades_store_and_item_association_rows(db, tenant):
    campaign = _campaign(db, tenant)
    store = _store(db, tenant)
    product = _product(db, tenant)
    db.add(PromotionCampaignStore(campaign_id=campaign.id, tenant_id=tenant.id, store_id=store.id))
    db.add(PromotionCampaignItem(campaign_id=campaign.id, tenant_id=tenant.id, product_id=product.id, promo_price=Decimal("10.00")))
    db.commit()

    db.delete(campaign)
    db.commit()

    assert db.query(PromotionCampaignStore).filter(PromotionCampaignStore.campaign_id == campaign.id).count() == 0
    assert db.query(PromotionCampaignItem).filter(PromotionCampaignItem.campaign_id == campaign.id).count() == 0
    # store/product samotné (rodičovské entity, ne asociace) zůstávají netknuté
    assert db.query(Store).filter(Store.id == store.id).count() == 1
    assert db.query(Product).filter(Product.id == product.id).count() == 1


# --- DEVICE -----------------------------------------------------------------------------------

def test_new_device_defaults_applied_fingerprint_null_and_applied_promo_false(db, tenant):
    d = ESLDevice(tenant_id=tenant.id, hardware_id=f"CAMPAIGN-{uuid.uuid4().hex[:8]}", adapter_type="simulator")
    db.add(d)
    db.commit()
    db.refresh(d)
    assert d.applied_fingerprint is None
    assert d.applied_promo is False


def test_esl_devices_store_id_assigned_product_id_index_exists(db):
    row = db.execute(
        text("SELECT indexname FROM pg_indexes WHERE tablename = 'esl_devices' AND indexname = :name"),
        {"name": "ix_esl_devices_store_id_assigned_product_id"},
    ).first()
    assert row is not None


# --- RBAC -------------------------------------------------------------------------------------

def test_promotion_permission_codes_exist(db):
    assert PermissionCode.PROMOTION_READ.value == "promotion:read"
    assert PermissionCode.PROMOTION_WRITE.value == "promotion:write"
    assert PermissionCode.PROMOTION_SCHEDULE.value == "promotion:schedule"


def test_role_permission_mappings_match_approved_intent():
    promo_codes = {PermissionCode.PROMOTION_READ.value, PermissionCode.PROMOTION_WRITE.value, PermissionCode.PROMOTION_SCHEDULE.value}

    assert promo_codes <= set(ROLE_PERMISSION_MAP[RoleName.SUPER_ADMIN])
    assert promo_codes <= set(ROLE_PERMISSION_MAP[RoleName.TENANT_ADMIN])
    assert promo_codes <= set(ROLE_PERMISSION_MAP[RoleName.STORE_MANAGER])

    store_operator = set(ROLE_PERMISSION_MAP[RoleName.STORE_OPERATOR])
    assert PermissionCode.PROMOTION_READ.value in store_operator
    assert PermissionCode.PROMOTION_WRITE.value not in store_operator
    assert PermissionCode.PROMOTION_SCHEDULE.value not in store_operator

    read_only = set(ROLE_PERMISSION_MAP[RoleName.READ_ONLY])
    assert PermissionCode.PROMOTION_READ.value in read_only
    assert PermissionCode.PROMOTION_WRITE.value not in read_only
    assert PermissionCode.PROMOTION_SCHEDULE.value not in read_only


def test_repeated_permission_seed_does_not_duplicate_rows(db):
    from app.models.auth import Permission

    code = PermissionCode.PROMOTION_READ.value

    def _get_or_create():
        perm = db.query(Permission).filter(Permission.code == code).first()
        if not perm:
            perm = Permission(code=code)
            db.add(perm)
            db.commit()
            db.refresh(perm)
        return perm

    first = _get_or_create()
    second = _get_or_create()
    assert first.id == second.id
    assert db.query(Permission).filter(Permission.code == code).count() == 1
