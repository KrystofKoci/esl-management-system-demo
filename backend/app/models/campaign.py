"""
PROMO-3A1: DB/doménový základ pro manuální, store-scoped kampaně.

Existující `Promotion` (viz app/models/product.py) zůstává BEZE ZMĚNY a dál
představuje tenant-wide ERP promo tier (PROMO-1 `get_active_promotion`). Tyto
NOVÉ tabulky (promotion_campaigns / promotion_campaign_stores /
promotion_campaign_items) jsou pro manuální kampaně vázané na konkrétní
prodejny — nezávislý paralelní koncept, žádná migrace/repurpose existujících
`Promotion` řádků.

První verze sémantiky: Campaign -> N Stores, Campaign -> N Items (Product +
promo_price). Všechny vybrané produkty platí pro všechny vybrané prodejny
(žádný per-item store subset zatím — CampaignItemStore zůstává možné přidat
později bez zásahu do tohoto schématu).

PROMO-3A1 implementovala jen schéma a modely. AS-IS (8A-0): resolver efektivní
ceny (`app/services/pricing_service.py`), lifecycle/reconciliace
(`esl_update_service.reconcile_campaign_render_state`), REST API + RBAC
(`app/api/routes/campaigns.py`, `app/services/campaign_service.py`) i
renderování kampaní existují v pozdějších fázích PROMO-3A2 až PROMO-3A5B.
"""
import uuid
import enum
from datetime import datetime

from sqlalchemy import (
    String, ForeignKey, ForeignKeyConstraint, DateTime, Integer, Numeric,
    CheckConstraint, UniqueConstraint, Index,
)
from sqlalchemy.dialects.postgresql import UUID, JSONB
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.session import Base
from app.models.mixins import UUIDPKMixin, TimestampMixin, TenantScopedMixin


class CampaignStatus(str, enum.Enum):
    """Jen persistovatelné stavy. ACTIVE/ENDED jsou budoucí ODVOZENÉ fáze
    z (status, starts_at, ends_at, now) — nikdy se neukládají (zadání bod 1)."""
    DRAFT = "DRAFT"
    SCHEDULED = "SCHEDULED"
    CANCELLED = "CANCELLED"


class CampaignBackground(str, enum.Enum):
    WHITE = "WHITE"
    YELLOW = "YELLOW"
    RED = "RED"


class CampaignSource(str, enum.Enum):
    MANUAL = "MANUAL"


class PromotionCampaign(UUIDPKMixin, TenantScopedMixin, TimestampMixin, Base):
    __tablename__ = "promotion_campaigns"
    __table_args__ = (
        # Umožňuje composite FK z child tabulek (campaign_id, tenant_id) i z
        # template_id (PROMO-3A1 bod 6) — tenant-safe vazby na DB úrovni.
        UniqueConstraint("id", "tenant_id", name="uq_promotion_campaigns_id_tenant_id"),
        CheckConstraint("ends_at > starts_at", name="ck_promotion_campaigns_ends_after_starts"),
        CheckConstraint("status IN ('DRAFT', 'SCHEDULED', 'CANCELLED')", name="ck_promotion_campaigns_status"),
        CheckConstraint("background IN ('WHITE', 'YELLOW', 'RED')", name="ck_promotion_campaigns_background"),
        CheckConstraint("version >= 1", name="ck_promotion_campaigns_version_positive"),
        # template_id je nullable — composite FK je u NULL hodnoty automaticky
        # splněná (Postgres MATCH SIMPLE), takže kampaň bez šablony zůstává platná.
        ForeignKeyConstraint(
            ["template_id", "tenant_id"], ["esl_templates.id", "esl_templates.tenant_id"],
            name="fk_promotion_campaigns_template_tenant",
        ),
        # Budoucí scheduled/active campaign lookup (tenant + stav + časové okno).
        Index("ix_promotion_campaigns_tenant_status_time", "tenant_id", "status", "starts_at", "ends_at"),
    )

    name: Mapped[str] = mapped_column(String(255), nullable=False)
    status: Mapped[str] = mapped_column(String(20), nullable=False, default=CampaignStatus.DRAFT.value)
    starts_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    ends_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    background: Mapped[str] = mapped_column(String(10), nullable=False, default=CampaignBackground.YELLOW.value)
    # Bez inline ForeignKey — composite FK (template_id, tenant_id) je definován
    # výše v __table_args__ a je jediným zdrojem referenční integrity pro tento sloupec.
    template_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=True)
    # Obsah záměrně nedeliberován v této fázi (zadání bod 1) — {} je bezpečný,
    # deterministický default.
    display_options: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    source: Mapped[str] = mapped_column(String(20), nullable=False, default=CampaignSource.MANUAL.value)
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1)

    # ON DELETE SET NULL: smazání uživatele nesmí smazat historii kampaně.
    created_by: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True)
    scheduled_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=True)
    scheduled_by: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True)
    cancelled_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=True)
    cancelled_by: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True)

    stores: Mapped[list["PromotionCampaignStore"]] = relationship(back_populates="campaign", cascade="all, delete-orphan")
    items: Mapped[list["PromotionCampaignItem"]] = relationship(back_populates="campaign", cascade="all, delete-orphan")
    # viewonly: šablona má vlastní lifecycle nezávislý na kampani, žádný cascade sem nepatří.
    template = relationship(
        "ESLTemplate", primaryjoin="foreign(PromotionCampaign.template_id) == ESLTemplate.id", viewonly=True,
    )


class PromotionCampaignStore(TenantScopedMixin, Base):
    """
    Asociace kampaň<->prodejna. Composite PK (campaign_id, store_id) — zadání
    bod 2 výslovně žádné jiné id nepožaduje.
    """

    __tablename__ = "promotion_campaign_stores"
    __table_args__ = (
        ForeignKeyConstraint(
            ["campaign_id", "tenant_id"], ["promotion_campaigns.id", "promotion_campaigns.tenant_id"],
            name="fk_promotion_campaign_stores_campaign_tenant", ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["store_id", "tenant_id"], ["stores.id", "stores.tenant_id"],
            name="fk_promotion_campaign_stores_store_tenant",
        ),
        Index("ix_promotion_campaign_stores_store_id", "store_id"),
    )

    campaign_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    store_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)

    campaign: Mapped["PromotionCampaign"] = relationship(back_populates="stores")
    store = relationship("Store", viewonly=True)


class PromotionCampaignItem(UUIDPKMixin, TenantScopedMixin, TimestampMixin, Base):
    __tablename__ = "promotion_campaign_items"
    __table_args__ = (
        UniqueConstraint("campaign_id", "product_id", name="uq_promotion_campaign_items_campaign_id_product_id"),
        CheckConstraint("promo_price > 0", name="ck_promotion_campaign_items_promo_price_positive"),
        ForeignKeyConstraint(
            ["campaign_id", "tenant_id"], ["promotion_campaigns.id", "promotion_campaigns.tenant_id"],
            name="fk_promotion_campaign_items_campaign_tenant", ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["product_id", "tenant_id"], ["products.id", "products.tenant_id"],
            name="fk_promotion_campaign_items_product_tenant",
        ),
        Index("ix_promotion_campaign_items_product_id", "product_id"),
    )

    campaign_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    product_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    # Stejná přesnost jako Product.base_price / Promotion.promo_price (Numeric(12, 2)).
    # promo_price < Product.base_price je cross-row business validace — NEPATŘÍ sem
    # jako CHECK, bude v service/API vrstvě pozdější fáze (zadání bod 3).
    promo_price: Mapped[float] = mapped_column(Numeric(12, 2), nullable=False)

    campaign: Mapped["PromotionCampaign"] = relationship(back_populates="items")
    product = relationship("Product", viewonly=True)
