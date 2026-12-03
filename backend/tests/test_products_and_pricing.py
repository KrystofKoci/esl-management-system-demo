from datetime import datetime, timezone

from sqlalchemy.orm import Session

from app.models.product import Product, ProductPrice, PriceSource
from app.models.audit import AuditLog, AuditAction
from app.services.audit_service import write_audit_log


def test_create_product(db: Session, tenant):
    product = Product(tenant_id=tenant.id, name="Coca-Cola 1,5 l", base_price=39.90, currency="CZK")
    db.add(product)
    db.commit()
    db.refresh(product)

    assert product.id is not None
    assert product.tenant_id == tenant.id
    assert float(product.base_price) == 39.90


def test_price_change_creates_history_and_audit_entry(db: Session, tenant, admin_user):
    product = Product(tenant_id=tenant.id, name="Coca-Cola 1,5 l", base_price=39.90, currency="CZK")
    db.add(product)
    db.commit()
    db.refresh(product)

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

    history = db.query(ProductPrice).filter(ProductPrice.product_id == product.id).all()
    assert len(history) == 1
    assert float(history[0].new_price) == 34.90

    audit_rows = db.query(AuditLog).filter(AuditLog.tenant_id == tenant.id, AuditLog.action == AuditAction.PRICE_CHANGED).all()
    assert len(audit_rows) == 1
    assert audit_rows[0].old_value["price"] == old_price
    assert audit_rows[0].new_value["price"] == new_price
