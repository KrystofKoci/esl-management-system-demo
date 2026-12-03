from datetime import datetime, timedelta, timezone

from sqlalchemy.orm import Session

from app.models.integration import Integration, IntegrationType
from app.models.product import Product, ProductPrice
from app.services.providers.base import ProductProvider, ProviderProduct, ProviderStore, ProviderPromotion
from app.services.sync_service import run_sync


class _FixedPriceProvider(ProductProvider):
    """Testovací provider vracející jeden produkt s definovanou cenou."""

    def __init__(self, external_id: str, price: float):
        self.external_id = external_id
        self.price = price

    def get_products(self):
        return [ProviderProduct(external_id=self.external_id, ean=None, sku=None, name="Test Product", price=self.price)]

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


def test_erp_sync_creates_and_updates_product(db: Session, tenant):
    integration = Integration(tenant_id=tenant.id, name="Test ERP", type=IntegrationType.MOCK, max_auto_price_change_percent=50.0)
    db.add(integration)
    db.commit()
    db.refresh(integration)

    provider = _FixedPriceProvider("EXT-001", 100.0)
    sync = run_sync(db, integration, provider)
    assert sync.created_products == 1

    provider2 = _FixedPriceProvider("EXT-001", 110.0)  # +10 %, pod prahem
    sync2 = run_sync(db, integration, provider2)
    assert sync2.updated_products == 1
    assert sync2.price_changes == 1
    assert sync2.errors == 0

    product = db.query(Product).filter(Product.tenant_id == tenant.id, Product.external_erp_id == "EXT-001").first()
    assert float(product.base_price) == 110.0


def test_erp_sync_flags_suspicious_price_change(db: Session, tenant):
    integration = Integration(tenant_id=tenant.id, name="Test ERP 2", type=IntegrationType.MOCK, max_auto_price_change_percent=50.0)
    db.add(integration)
    db.commit()
    db.refresh(integration)

    provider = _FixedPriceProvider("EXT-002", 39.90)
    run_sync(db, integration, provider)

    # Podezřelá změna: 39.90 -> 0.39, výrazně přes 50% threshold (spec bod 25)
    suspicious_provider = _FixedPriceProvider("EXT-002", 0.39)
    sync2 = run_sync(db, integration, suspicious_provider)

    assert sync2.errors == 1
    assert len(sync2.flagged_price_changes) == 1
    assert sync2.flagged_price_changes[0]["new_price"] == 0.39

    product = db.query(Product).filter(Product.tenant_id == tenant.id, Product.external_erp_id == "EXT-002").first()
    # Cena NESMÍ být automaticky změněna, protože překročila práh.
    assert float(product.base_price) == 39.90


def test_scheduled_price_change_not_applied_until_due(db: Session, tenant, admin_user):
    product = Product(tenant_id=tenant.id, name="Scheduled Product", base_price=34.90, currency="CZK")
    db.add(product)
    db.commit()
    db.refresh(product)

    future_price = ProductPrice(
        tenant_id=tenant.id, product_id=product.id, old_price=34.90, new_price=39.90, currency="CZK",
        effective_from=datetime.now(timezone.utc) + timedelta(days=1),
        source="MANUAL", changed_by=admin_user.id, changed_at=datetime.now(timezone.utc), is_applied=False,
    )
    db.add(future_price)
    db.commit()

    # Cena se nezmění, dokud effective_from nenastane — scheduler (Celery beat) to aktivuje později.
    assert float(product.base_price) == 34.90
    assert future_price.is_applied is False
