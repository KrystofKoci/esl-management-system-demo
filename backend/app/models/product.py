import uuid
import enum
from datetime import datetime, date

from sqlalchemy import Boolean, CheckConstraint, String, Numeric, ForeignKey, DateTime, Date, Enum, Index, UniqueConstraint, text
from sqlalchemy.dialects.postgresql import UUID, JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.db.session import Base
from app.models.mixins import UUIDPKMixin, TimestampMixin, TenantScopedMixin


class PriceSource(str, enum.Enum):
    MANUAL = "MANUAL"
    ERP = "ERP"
    API = "API"
    IMPORT = "IMPORT"
    PROMOTION = "PROMOTION"
    SYSTEM = "SYSTEM"


class Product(UUIDPKMixin, TenantScopedMixin, TimestampMixin, Base):
    __tablename__ = "products"
    __table_args__ = (
        # Umožňuje composite FK z promotion_campaign_items(product_id, tenant_id) —
        # tenant-safe vazba kampaň<->produkt na DB úrovni (PROMO-3A1 bod 6).
        UniqueConstraint("id", "tenant_id", name="uq_products_id_tenant_id"),
        # PERF-2D (migrace e2f3a4b5c6d7): substring ILIKE vyhledávání (pg_trgm) + výchozí řazení katalogu.
        Index("ix_products_name_trgm", "name", postgresql_using="gin", postgresql_ops={"name": "gin_trgm_ops"}),
        Index("ix_products_ean_trgm", "ean", postgresql_using="gin", postgresql_ops={"ean": "gin_trgm_ops"}),
        Index("ix_products_sku_trgm", "sku", postgresql_using="gin", postgresql_ops={"sku": "gin_trgm_ops"}),
        Index("ix_products_tenant_name", "tenant_id", "name", "id"),
        CheckConstraint("package_unit IS NULL OR package_unit IN ('g', 'kg', 'ml', 'l', 'm', 'ks')",
                        name="ck_products_package_unit"),
        CheckConstraint("package_quantity IS NULL OR package_quantity > 0", name="ck_products_package_quantity"),
    )

    external_erp_id: Mapped[str] = mapped_column(String(100), nullable=True, index=True)
    ean: Mapped[str] = mapped_column(String(20), nullable=True, index=True)
    sku: Mapped[str] = mapped_column(String(100), nullable=True, index=True)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    short_name: Mapped[str] = mapped_column(String(100), default="")
    description: Mapped[str] = mapped_column(String(2000), default="")
    unit: Mapped[str] = mapped_column(String(50), default="ks")

    base_price: Mapped[float] = mapped_column(Numeric(12, 2), nullable=False, default=0)
    currency: Mapped[str] = mapped_column(String(3), default="CZK")
    unit_price: Mapped[float] = mapped_column(Numeric(12, 2), nullable=True)
    unit_price_unit: Mapped[str] = mapped_column(String(20), nullable=True)  # např. "1 l", "1 kg"

    image_url: Mapped[str] = mapped_column(String(500), nullable=True)
    barcode: Mapped[str] = mapped_column(String(100), nullable=True)
    qr_data: Mapped[str] = mapped_column(String(500), nullable=True)

    # Custom fields per-tenant, viz spec bod 7 — řetězec může přidávat vlastní atributy
    custom_fields: Mapped[dict] = mapped_column(JSONB, default=dict)

    # --- 8A-2B-11B: údaje pro zákonné náležitosti cenovky (vše volitelné; pravidla: app/services/price_compliance.py)
    category: Mapped[str | None] = mapped_column(String(100), nullable=True)
    # Čisté množství balení a jeho jednotka (g, kg, ml, l, m, ks) — podklad jednotkové ceny.
    package_quantity: Mapped[float | None] = mapped_column(Numeric(12, 3), nullable=True)
    package_unit: Mapped[str | None] = mapped_column(String(8), nullable=True)
    # Vážené / měřené zboží: prodejní cena JE cena za 1 package_unit (kg, l, m) — jednotková cena se nepřepočítává.
    price_per_unit: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    country_of_origin: Mapped[str | None] = mapped_column(String(100), nullable=True)
    quality_class: Mapped[str | None] = mapped_column(String(50), nullable=True)
    variety: Mapped[str | None] = mapped_column(String(100), nullable=True)
    # Rychle se kazící zboží: True / False přebíjí kategorii, None = podle konfigurace kategorií tenantu.
    perishable: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    # Zařazení do prodeje (pravidlo „zboží v prodeji kratší než 30 dní“). None = neznámé.
    listed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    # Nejnižší cena za 30 dní dodaná integrací (použije se jen při zdroji referenční ceny ERP).
    erp_reference_price_30d: Mapped[float | None] = mapped_column(Numeric(12, 2), nullable=True)


class ProductPrice(UUIDPKMixin, TenantScopedMixin, Base):
    """
    Append-only historie cen. Nikdy needituje existující řádek — nová cena = nový řádek.
    """

    __tablename__ = "product_prices"

    product_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("products.id"), nullable=False, index=True)
    old_price: Mapped[float] = mapped_column(Numeric(12, 2), nullable=True)
    new_price: Mapped[float] = mapped_column(Numeric(12, 2), nullable=False)
    currency: Mapped[str] = mapped_column(String(3), default="CZK")

    effective_from: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    effective_to: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=True)

    source: Mapped[PriceSource] = mapped_column(Enum(PriceSource), default=PriceSource.MANUAL)
    changed_by: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("users.id"), nullable=True)
    changed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    # Byla tato změna aktivována (spuštěna) systémem, nebo teprve čeká naplánovaná? (spec bod 19)
    is_applied: Mapped[bool] = mapped_column(default=True)


class Promotion(UUIDPKMixin, TenantScopedMixin, TimestampMixin, Base):
    __tablename__ = "promotions"

    product_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("products.id"), nullable=False, index=True)
    promo_price: Mapped[float] = mapped_column(Numeric(12, 2), nullable=False)
    starts_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    ends_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    is_active: Mapped[bool] = mapped_column(default=True)

    # ERP-PROMO-OWNERSHIP-1: NULL = legacy/unowned (předchází zavedení tohoto
    # sloupce, nebo backfill nemohl vlastníka jednoznačně určit) — žádný
    # integration sync (`promotion_sync.py::_persist_feed`) smí takový řádek
    # matchnout/aktualizovat/deaktivovat, aby integrace nikdy tiše nepřevzala
    # promoci, kterou nezaložila.
    integration_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("integrations.id", ondelete="SET NULL"), nullable=True, index=True,
    )
