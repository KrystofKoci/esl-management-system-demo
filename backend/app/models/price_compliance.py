"""
8A-2B-11B: zákonné náležitosti cenovky — tabulky (migrace a7b8c9d0e1f3).

`SellingPriceHistory` — APPEND-ONLY historie efektivní prodejní ceny pro (tenant, prodejna, produkt). Zapisuje ji
JEN pricing vrstva (`pricing_service.record_effective_prices`), nový řádek jen při změně výsledné ceny. UPDATE řádku
odmítá databázový trigger. Slouží jako podklad „nejnižší ceny za 30 dní před slevou“ (zdroj PLATFORM) a jako cenová
evidence (retence nejméně 3 roky, `SELLING_PRICE_HISTORY_RETENTION_DAYS`). Bez backfillu — platí od nasazení.
`origin = DEMO` označuje řádky vytvořené zpětným datem skriptem pro demo tenant; v produkci nevznikají.

`TenantPriceCompliance` — náležitosti se zapínají na tenant (`enabled`, výchozí false; tenant bez řádku = vypnuto).
Význam `config` je popsán v `app/services/price_compliance.py` (jediné místo, které ho čte).
"""
import uuid
from datetime import datetime
from decimal import Decimal

from sqlalchemy import Boolean, CheckConstraint, DateTime, ForeignKey, Index, Numeric, String, func, text
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.db.session import Base

PRICE_SOURCES = ("BASE", "ERP", "MANUAL", "CAMPAIGN")
ORIGIN_LIVE, ORIGIN_DEMO = "LIVE", "DEMO"
REFERENCE_PLATFORM, REFERENCE_ERP = "PLATFORM", "ERP"


class SellingPriceHistory(Base):
    __tablename__ = "selling_price_history"
    __table_args__ = (
        CheckConstraint("price > 0", name="ck_selling_price_history_price"),
        CheckConstraint("source IN ('BASE', 'ERP', 'MANUAL', 'CAMPAIGN')", name="ck_selling_price_history_source"),
        CheckConstraint("origin IN ('LIVE', 'DEMO')", name="ck_selling_price_history_origin"),
        Index("ix_selling_price_history_pair_valid", "tenant_id", "store_id", "product_id", text("valid_from DESC"),
              postgresql_include=["price", "is_promo"]),
        Index("ix_selling_price_history_valid_brin", "valid_from", postgresql_using="brin"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4, server_default=text("gen_random_uuid()"))
    tenant_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("tenants.id", name="fk_selling_price_history_tenant", ondelete="CASCADE"),
        nullable=False)
    # Bez FK na prodejnu / produkt: cenová evidence má přežít jejich smazání.
    store_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    product_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    price: Mapped[Decimal] = mapped_column(Numeric(12, 2), nullable=False)
    currency: Mapped[str | None] = mapped_column(String(3), nullable=True)
    valid_from: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    # BASE = základní cena, ERP = akce z ERP, CAMPAIGN = kampaň, MANUAL = ručně zadaný řádek (demo / oprava evidence).
    source: Mapped[str] = mapped_column(String(16), nullable=False)
    is_promo: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    promo_ref: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)   # kampaň / ERP akce
    origin: Mapped[str] = mapped_column(String(8), nullable=False, default=ORIGIN_LIVE, server_default=ORIGIN_LIVE)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class TenantPriceCompliance(Base):
    __tablename__ = "tenant_price_compliance"
    __table_args__ = (
        CheckConstraint("reference_source IN ('PLATFORM', 'ERP')", name="ck_tenant_price_compliance_source"),
    )

    tenant_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("tenants.id", name="fk_tenant_price_compliance_tenant", ondelete="CASCADE"),
        primary_key=True)
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    reference_source: Mapped[str] = mapped_column(
        String(16), nullable=False, default=REFERENCE_PLATFORM, server_default=REFERENCE_PLATFORM)
    timezone: Mapped[str | None] = mapped_column(String(64), nullable=True)      # None = settings.TENANT_TIMEZONE
    config: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb"))
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now())
