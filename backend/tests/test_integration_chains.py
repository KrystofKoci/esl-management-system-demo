"""
End-to-end integrační testy (spec bod 7 zprávy):
1) product price change -> update job -> adapter -> desired/actual state -> audit
2) failure/retry flow
3) ERP sync -> product change -> ESL update
4) audit log je vytvořen při KAŽDÉ sledované změně
"""
import uuid
from datetime import datetime, timezone

from sqlalchemy.orm import Session

from app.models.product import Product, ProductPrice, PriceSource
from app.models.esl import ESLDevice, ESLTemplate, ESLTemplateVersion, ESLStatus, JobStatus, SyncStatus
from app.models.audit import AuditLog, AuditAction
from app.models.integration import Integration, IntegrationType
from app.services.esl_update_service import create_update_job, process_update_job, retry_job_item
from app.services.audit_service import write_audit_log
from app.services.sync_service import run_sync
from app.services.providers.base import ProductProvider, ProviderProduct
from app.adapters.esl.registry import get_adapter
from app.adapters.esl.simulator import SimulatorAdapter


def _make_device_with_product(db: Session, tenant, price: float = 39.90):
    product = Product(tenant_id=tenant.id, name="Coca-Cola 1,5 l", base_price=price, currency="CZK")
    db.add(product)

    template = ESLTemplate(tenant_id=tenant.id, name="Basic", display_width=296, display_height=128)
    db.add(template)
    db.commit()
    db.refresh(product)
    db.refresh(template)

    version = ESLTemplateVersion(
        tenant_id=tenant.id, template_id=template.id, version=1, is_published=True,
        elements=[
            {"type": "PRICE", "x": 5, "y": 40, "width": 100, "height": 30, "font": "default",
             "size": 18, "alignment": "left", "data_binding": "PRICE", "visibility_condition": None, "static_text": None},
        ],
    )
    db.add(version)
    db.commit()

    hw_id = f"TEST-{uuid.uuid4().hex[:8]}"
    device = ESLDevice(
        tenant_id=tenant.id, hardware_id=hw_id, adapter_type="simulator",
        display_width=296, display_height=128, assigned_product_id=product.id,
        assigned_template_id=template.id, status=ESLStatus.UNKNOWN,
    )
    db.add(device)
    db.commit()
    db.refresh(device)

    get_adapter("simulator").connect(hw_id, {})
    return product, device


# --- 1) price change -> update job -> adapter -> desired/actual state -> audit ---

def test_full_chain_price_change_to_confirmed_esl_state_and_audit(db: Session, tenant, admin_user):
    product, device = _make_device_with_product(db, tenant, price=39.90)

    # Krok A: cenová změna na produktu (jako by ji provedl uživatel přes API).
    old_price = float(product.base_price)
    new_price = 34.90
    entry = ProductPrice(
        tenant_id=tenant.id, product_id=product.id, old_price=old_price, new_price=new_price,
        currency="CZK", effective_from=datetime.now(timezone.utc), source=PriceSource.MANUAL,
        changed_by=admin_user.id, changed_at=datetime.now(timezone.utc), is_applied=True,
    )
    db.add(entry)
    product.base_price = new_price
    db.commit()
    write_audit_log(
        db, tenant_id=tenant.id, action=AuditAction.PRICE_CHANGED, user_id=admin_user.id,
        entity_type="Product", entity_id=str(product.id), source="MANUAL",
        old_value={"price": old_price}, new_value={"price": new_price},
    )

    # Krok B: update job propaguje novou cenu na ESL.
    job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=admin_user.id, reason="MANUAL")
    result_job = process_update_job(db, job, user_id=admin_user.id)
    db.refresh(device)

    # Krok C: ověření desired/actual state — actual smí pocházet JEN z potvrzeného readbacku.
    assert result_job.status.value == "SUCCESS"
    assert device.desired_price == new_price
    assert device.sync_status == SyncStatus.IN_SYNC
    assert device.actual_price == new_price  # potvrzeno adapter.refresh_status() uvnitř confirm_device_state

    # Krok D: audit log obsahuje jak PRICE_CHANGED, tak ESL_UPDATE_SUCCEEDED s vazbou na entity.
    price_audit = db.query(AuditLog).filter(
        AuditLog.tenant_id == tenant.id, AuditLog.action == AuditAction.PRICE_CHANGED, AuditLog.entity_id == str(product.id)
    ).all()
    assert len(price_audit) == 1
    assert price_audit[0].old_value["price"] == old_price
    assert price_audit[0].new_value["price"] == new_price

    esl_audit = db.query(AuditLog).filter(
        AuditLog.tenant_id == tenant.id, AuditLog.action == AuditAction.ESL_UPDATE_SUCCEEDED, AuditLog.entity_id == str(device.id)
    ).all()
    assert len(esl_audit) == 1


# --- 2) failure/retry flow ---

def test_update_failure_then_retry_recovers(db: Session, tenant, admin_user):
    product, device = _make_device_with_product(db, tenant, price=19.90)
    simulator: SimulatorAdapter = get_adapter("simulator")

    # Vynutíme, že příští update_display na tomto zařízení selže (odmítnutý příkaz).
    simulator.force_next_update_failure(device.hardware_id)

    job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=admin_user.id, reason="MANUAL")
    result_job = process_update_job(db, job, user_id=admin_user.id)
    db.refresh(device)

    from app.models.esl import ESLUpdateJobItem
    item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).first()

    # Selhání MUSÍ být viditelné a auditované, actual_price se NESMÍ posunout.
    assert item.status.value in ("FAILED", "RETRYING")
    assert item.last_error is not None
    assert device.sync_status == SyncStatus.OUT_OF_SYNC

    failed_audit = db.query(AuditLog).filter(
        AuditLog.tenant_id == tenant.id, AuditLog.action == AuditAction.ESL_UPDATE_FAILED, AuditLog.entity_id == str(device.id)
    ).first()
    assert failed_audit is not None
    assert failed_audit.success is False

    # Retry bez vynuceného selhání -> musí se zotavit.
    retried_item = retry_job_item(db, item, user_id=admin_user.id)
    db.refresh(device)
    assert retried_item.status.value == "SUCCESS"
    assert device.sync_status == SyncStatus.IN_SYNC
    assert device.actual_price == float(product.base_price)


# --- 3) ERP sync -> product change -> ESL update ---

class _SinglePriceProvider(ProductProvider):
    def __init__(self, external_id: str, price: float):
        self.external_id = external_id
        self.price = price

    def get_products(self):
        return [ProviderProduct(external_id=self.external_id, ean=None, sku=None, name="ERP Product", price=self.price)]

    def get_product(self, external_id):
        return self.get_products()[0]

    def get_prices(self):
        return self.get_products()

    def get_stores(self):
        return []

    def get_promotions(self):
        return []

    def sync(self):
        return {}


def test_erp_sync_price_change_propagates_to_assigned_esl(db: Session, tenant, admin_user):
    integration = Integration(tenant_id=tenant.id, name="Test ERP", type=IntegrationType.MOCK, max_auto_price_change_percent=50.0)
    db.add(integration)
    db.commit()
    db.refresh(integration)

    # Nejprve vytvoříme produkt přes ERP sync (created), pak zařízení k němu přiřadíme.
    provider_v1 = _SinglePriceProvider("ERP-ESL-001", 49.90)
    run_sync(db, integration, provider_v1)

    product = db.query(Product).filter(Product.tenant_id == tenant.id, Product.external_erp_id == "ERP-ESL-001").first()
    assert product is not None

    template = ESLTemplate(tenant_id=tenant.id, name="ERP Template", display_width=296, display_height=128)
    db.add(template)
    db.commit()
    db.refresh(template)
    db.add(ESLTemplateVersion(
        tenant_id=tenant.id, template_id=template.id, version=1, is_published=True,
        elements=[{"type": "PRICE", "x": 5, "y": 5, "width": 100, "height": 20, "font": "default",
                   "size": 14, "alignment": "left", "data_binding": "PRICE", "visibility_condition": None, "static_text": None}],
    ))
    db.commit()

    hw_id = f"ERP-DEV-{uuid.uuid4().hex[:8]}"
    device = ESLDevice(
        tenant_id=tenant.id, hardware_id=hw_id, adapter_type="simulator",
        display_width=296, display_height=128, assigned_product_id=product.id,
        assigned_template_id=template.id,
    )
    db.add(device)
    db.commit()
    db.refresh(device)
    get_adapter("simulator").connect(hw_id, {})

    # Druhá synchronizace mění cenu v ERP -> musí se propagovat na přiřazené ESL.
    provider_v2 = _SinglePriceProvider("ERP-ESL-001", 44.90)
    run_sync(db, integration, provider_v2)

    db.refresh(device)
    db.refresh(product)
    assert float(product.base_price) == 44.90
    assert device.desired_price == 44.90
    assert device.actual_price == 44.90
    assert device.sync_status == SyncStatus.IN_SYNC

    # Auditováno jak PRICE_CHANGED (source=ERP), tak ESL_UPDATE_SUCCEEDED.
    price_audit = db.query(AuditLog).filter(
        AuditLog.tenant_id == tenant.id, AuditLog.action == AuditAction.PRICE_CHANGED,
        AuditLog.entity_id == str(product.id), AuditLog.source == "ERP",
    ).all()
    assert len(price_audit) == 1

    esl_audit = db.query(AuditLog).filter(
        AuditLog.tenant_id == tenant.id, AuditLog.action == AuditAction.ESL_UPDATE_SUCCEEDED, AuditLog.entity_id == str(device.id)
    ).all()
    assert len(esl_audit) == 1


# --- 4) audit log vytvořen při každé sledované změně ---

def test_audit_log_created_for_each_tracked_action(db: Session, tenant, admin_user):
    product, device = _make_device_with_product(db, tenant, price=10.0)

    write_audit_log(
        db, tenant_id=tenant.id, action=AuditAction.PRICE_CHANGED, user_id=admin_user.id,
        entity_type="Product", entity_id=str(product.id), source="MANUAL",
        old_value={"price": 10.0}, new_value={"price": 12.0},
    )
    write_audit_log(
        db, tenant_id=tenant.id, action=AuditAction.ESL_CREATED, user_id=admin_user.id,
        entity_type="ESLDevice", entity_id=str(device.id), source="MANUAL",
    )

    job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=admin_user.id, reason="MANUAL")
    process_update_job(db, job, user_id=admin_user.id)

    all_actions_present = {
        AuditAction.PRICE_CHANGED, AuditAction.ESL_CREATED, AuditAction.ESL_UPDATE_SUCCEEDED,
    }
    found_actions = {
        row.action for row in db.query(AuditLog).filter(AuditLog.tenant_id == tenant.id).all()
    }
    assert all_actions_present.issubset(found_actions)

    # Žádná z těchto akcí nesmí chybět entity_id (spec bod 20: KDO/CO/KDY/KDE/ZDROJ/VÝSLEDEK).
    for row in db.query(AuditLog).filter(AuditLog.tenant_id == tenant.id).all():
        assert row.entity_id is not None
        assert row.timestamp is not None
        assert row.source is not None
