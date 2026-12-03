import uuid
from datetime import datetime

from sqlalchemy import String, Boolean, CheckConstraint, DateTime, ForeignKey, Float, Index, UniqueConstraint, text
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.session import Base
from app.models.mixins import UUIDPKMixin, TimestampMixin, TenantScopedMixin


class Store(UUIDPKMixin, TenantScopedMixin, TimestampMixin, Base):
    __tablename__ = "stores"
    __table_args__ = (
        # Umožňuje composite FK z promotion_campaign_stores(store_id, tenant_id) —
        # tenant-safe vazba kampaň<->prodejna na DB úrovni (PROMO-3A1 bod 6).
        UniqueConstraint("id", "tenant_id", name="uq_stores_id_tenant_id"),
        Index("ix_stores_tenant_region", "tenant_id", "region"),
        # 8A-2B-11 (migrace d4e5f6a7b8c9): režim prodejny. Částečné indexy obsahují jen prodejny mimo LIVE /
        # s rozpracovaným dorovnáním — dispatcher a nápověda režimů čtou jen ty.
        CheckConstraint("dispatch_mode IN ('LIVE', 'SHADOW', 'PAUSED')", name="ck_stores_dispatch_mode"),
        Index("ix_stores_dispatch_mode_not_live", "dispatch_mode", postgresql_where=text("dispatch_mode <> 'LIVE'")),
        Index("ix_stores_dispatch_catchup_pending", "id", postgresql_where=text("dispatch_catchup_pending")),
    )

    external_id: Mapped[str] = mapped_column(String(100), nullable=True, index=True)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    address: Mapped[str] = mapped_column(String(255), default="")
    city: Mapped[str] = mapped_column(String(120), default="")
    # 8A-2B-9B: volitelný region (kraj / oblast) pro seskupení dashboardu. NULL nebo "" = „Nezařazeno“.
    # Hierarchie se tu nevymýšlí — skutečné dělení sítě dodá Demo Retail (8A-3).
    region: Mapped[str | None] = mapped_column(String(120), nullable=True)
    postal_code: Mapped[str] = mapped_column(String(20), default="")
    gps_lat: Mapped[float] = mapped_column(Float, nullable=True)
    gps_lng: Mapped[float] = mapped_column(Float, nullable=True)
    is_active: Mapped[bool] = mapped_column(Boolean, default=True)
    # 8A-2B-11: režim prodejny vůči hardware (app/hardware/store_mode.py). LIVE = beze změny; SHADOW / PAUSED =
    # desired stav a render běží, na hardware nejde nic. Mění ho jen store_mode_service.change_mode (audit).
    dispatch_mode: Mapped[str] = mapped_column(String(16), nullable=False, default="LIVE", server_default="LIVE")
    dispatch_mode_changed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    # Po návratu do LIVE: delta desired != confirmed se ještě dorovnává (store_mode_service.run_catchup).
    dispatch_catchup_pending: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))


class Department(UUIDPKMixin, TenantScopedMixin, TimestampMixin, Base):
    __tablename__ = "departments"

    store_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("stores.id"), nullable=False)
    name: Mapped[str] = mapped_column(String(255), nullable=False)


class Aisle(UUIDPKMixin, TenantScopedMixin, TimestampMixin, Base):
    __tablename__ = "aisles"

    department_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("departments.id"), nullable=False)
    name: Mapped[str] = mapped_column(String(255), nullable=False)


class Shelf(UUIDPKMixin, TenantScopedMixin, TimestampMixin, Base):
    __tablename__ = "shelves"

    aisle_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("aisles.id"), nullable=False)
    name: Mapped[str] = mapped_column(String(100), nullable=False)


class ShelfPosition(UUIDPKMixin, TenantScopedMixin, TimestampMixin, Base):
    __tablename__ = "shelf_positions"

    shelf_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("shelves.id"), nullable=False)
    label: Mapped[str] = mapped_column(String(50), nullable=False)  # např. "Pozice 8"
