"""
8A-2B-11: `shelf_price_history` — důkaz „kdy cenovka ukazovala jakou cenu“ (zákon o cenách §11, LEGAL bod 1).

APPEND-ONLY. Řádky zapisuje databázový TRIGGER nad `esl_devices` při každé změně potvrzeného obsahu
(migrace d4e5f6a7b8c9) — ne aplikační kód: žádná cesta, která potvrzený obsah mění, tak zápis nemůže vynechat.
Cena pochází z RenderInput potvrzeného CANONICAL artefaktu (`price_source = RENDER_INPUT`); obsah, ke kterému
artefakt neexistuje (neznámý obsah na displeji), má cenu NULL a `price_source = UNKNOWN`.
Řádek nese vše potřebné sám — GC artefaktů smí obraz smazat, záznam zůstává. Retenci (výchozí 3 roky) dělá
`price_evidence_service.apply_retention`; UPDATE existujícího řádku odmítá trigger.
"""
import uuid
from datetime import datetime
from decimal import Decimal

from sqlalchemy import CheckConstraint, DateTime, ForeignKey, Index, Numeric, String, func, text
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.db.session import Base


class ShelfPriceHistory(Base):
    __tablename__ = "shelf_price_history"
    __table_args__ = (
        CheckConstraint("price_source IN ('RENDER_INPUT', 'UNKNOWN')", name="ck_shelf_price_history_price_source"),
        CheckConstraint("origin IN ('CONFIRMATION', 'BACKFILL')", name="ck_shelf_price_history_origin"),
        Index("ix_shelf_price_history_store_confirmed", "tenant_id", "store_id", "confirmed_at"),
        Index("ix_shelf_price_history_device_confirmed", "device_id", "confirmed_at"),
        Index("ix_shelf_price_history_recorded_brin", "recorded_at", postgresql_using="brin"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4, server_default=text("gen_random_uuid()"))
    tenant_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("tenants.id", name="fk_shelf_price_history_tenant", ondelete="CASCADE"), nullable=False)
    # Bez FK na prodejnu / zařízení / produkt: důkaz má přežít jejich změny.
    store_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    device_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    product_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    displayed_price: Mapped[Decimal | None] = mapped_column(Numeric(12, 2), nullable=True)
    currency: Mapped[str | None] = mapped_column(String(3), nullable=True)
    confirmed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    content_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    content_hash: Mapped[str | None] = mapped_column(String(64), nullable=True)      # content_hash artefaktu
    confirmation_level: Mapped[str] = mapped_column(String(32), nullable=False)
    price_source: Mapped[str] = mapped_column(String(16), nullable=False)
    origin: Mapped[str] = mapped_column(String(16), nullable=False, default="CONFIRMATION", server_default="CONFIRMATION")
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
