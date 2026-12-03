"""
8A-2B-11: porovnání s pokladnou (master specifikace §38, §67 bod 1).

- `PosPriceSource`      zdroj cen pokladny tenantu (jeden na tenant): CSV import nebo simulovaná pokladna.
- `PosPriceImport`      evidence jednoho importu (kdo, kolik řádků, co bylo odmítnuto).
- `PosPrice`            cena pokladny pro (prodejna, kód produktu) s platností OD. Řádky se jen přidávají;
                        cena platná v čase T je nejnovější řádek s `valid_from <= T`.
- `PosComparisonRun`    jeden běh porovnání (periodický nebo ruční) s počítadly.
- `PosPriceDifference`  nalezený rozdíl. Otevřený rozdíl je na (prodejna, druh, produkt, zařízení) nejvýš jeden
                        (částečný unikátní index) — běh ho obnovuje, vyřešený rozdíl dostane `resolved_at`.

Rozdíly se NIKDY neopravují automaticky: tabulky jsou jen report. Výčty jsou varchar + CHECK.
"""
import uuid
from datetime import datetime
from decimal import Decimal

from sqlalchemy import (
    Boolean, CheckConstraint, DateTime, ForeignKey, ForeignKeyConstraint, Index, Integer, Numeric, String,
    UniqueConstraint, func, text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.db.session import Base

POS_SOURCE_KINDS = ("CSV", "SIMULATED")
DIFFERENCE_KINDS = ("PRICE_PARITY", "SHELF_POS")
DIFFERENCE_CATEGORIES = ("DIFFERS", "ONLY_OURS", "ONLY_POS", "ROUNDING")


def _pk() -> Mapped[uuid.UUID]:
    return mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4, server_default=text("gen_random_uuid()"))


def _tenant(name: str) -> Mapped[uuid.UUID]:
    return mapped_column(UUID(as_uuid=True), ForeignKey("tenants.id", name=name, ondelete="CASCADE"), nullable=False)


def _count() -> Mapped[int]:
    return mapped_column(Integer, nullable=False, default=0, server_default="0")


def _user(name: str) -> Mapped[uuid.UUID | None]:
    return mapped_column(UUID(as_uuid=True), ForeignKey("users.id", name=name, ondelete="SET NULL"), nullable=True)


class PosPriceSource(Base):
    __tablename__ = "pos_price_sources"
    __table_args__ = (
        UniqueConstraint("tenant_id", name="uq_pos_price_sources_tenant"),
        CheckConstraint("kind IN ('CSV', 'SIMULATED')", name="ck_pos_price_sources_kind"),
    )

    id: Mapped[uuid.UUID] = _pk()
    tenant_id: Mapped[uuid.UUID] = _tenant("fk_pos_price_sources_tenant")
    kind: Mapped[str] = mapped_column(String(16), nullable=False)
    config: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb"))
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True, server_default=text("true"))
    last_synced_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now(),
                                                 onupdate=func.now())


class PosPriceImport(Base):
    __tablename__ = "pos_price_imports"
    __table_args__ = (Index("ix_pos_price_imports_tenant_created", "tenant_id", "created_at"),)

    id: Mapped[uuid.UUID] = _pk()
    tenant_id: Mapped[uuid.UUID] = _tenant("fk_pos_price_imports_tenant")
    source: Mapped[str] = mapped_column(String(16), nullable=False)
    requested_by: Mapped[uuid.UUID | None] = _user("fk_pos_price_imports_user")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    rows_total: Mapped[int] = _count()
    rows_inserted: Mapped[int] = _count()
    rows_unchanged: Mapped[int] = _count()
    rows_rejected: Mapped[int] = _count()
    errors: Mapped[list] = mapped_column(JSONB, nullable=False, default=list, server_default=text("'[]'::jsonb"))


class PosPrice(Base):
    __tablename__ = "pos_prices"
    __table_args__ = (
        ForeignKeyConstraint(["store_id", "tenant_id"], ["stores.id", "stores.tenant_id"],
                             name="fk_pos_prices_store_tenant", ondelete="CASCADE"),
        CheckConstraint("price >= 0", name="ck_pos_prices_price"),
        Index("uq_pos_prices_key", "tenant_id", "store_id", "product_code", "valid_from", unique=True),
        Index("ix_pos_prices_created_brin", "created_at", postgresql_using="brin"),
    )

    id: Mapped[uuid.UUID] = _pk()
    tenant_id: Mapped[uuid.UUID] = _tenant("fk_pos_prices_tenant")
    store_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    product_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("products.id", name="fk_pos_prices_product", ondelete="SET NULL"), nullable=True)
    # Kód produktu tak, jak ho pokladna dodala (EAN). Rozdíl "jen v pokladně" tak jde vykázat i u neznámého produktu.
    product_code: Mapped[str] = mapped_column(String(100), nullable=False)
    price: Mapped[Decimal] = mapped_column(Numeric(12, 2), nullable=False)     # prodejní cena VČETNĚ DPH
    # 8A-2B-11B: volitelná pole zdroje — jednotková cena a nejnižší cena za 30 dní tak, jak je eviduje pokladna.
    unit_price: Mapped[Decimal | None] = mapped_column(Numeric(12, 2), nullable=True)
    reference_price_30d: Mapped[Decimal | None] = mapped_column(Numeric(12, 2), nullable=True)
    currency: Mapped[str] = mapped_column(String(3), nullable=False, default="CZK", server_default="CZK")
    valid_from: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    source: Mapped[str] = mapped_column(String(16), nullable=False)
    import_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class PosComparisonRun(Base):
    __tablename__ = "pos_comparison_runs"
    __table_args__ = (
        CheckConstraint("origin IN ('SCHEDULED', 'MANUAL')", name="ck_pos_comparison_runs_origin"),
        CheckConstraint("status IN ('RUNNING', 'DONE', 'FAILED')", name="ck_pos_comparison_runs_status"),
        Index("ix_pos_comparison_runs_tenant_started", "tenant_id", "started_at"),
    )

    id: Mapped[uuid.UUID] = _pk()
    tenant_id: Mapped[uuid.UUID] = _tenant("fk_pos_comparison_runs_tenant")
    origin: Mapped[str] = mapped_column(String(16), nullable=False)
    requested_by: Mapped[uuid.UUID | None] = _user("fk_pos_comparison_runs_user")
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="RUNNING", server_default="RUNNING")
    stores_compared: Mapped[int] = _count()
    pairs_compared: Mapped[int] = _count()
    differences_open: Mapped[int] = _count()
    differences_new: Mapped[int] = _count()
    differences_resolved: Mapped[int] = _count()
    counts: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb"))
    statements: Mapped[int] = _count()          # počet SQL příkazů běhu (nesmí růst s počtem produktů ani prodejen)
    duration_ms: Mapped[int] = _count()
    error: Mapped[str | None] = mapped_column(String(500), nullable=True)


class PosPriceDifference(Base):
    __tablename__ = "pos_price_differences"
    __table_args__ = (
        ForeignKeyConstraint(["store_id", "tenant_id"], ["stores.id", "stores.tenant_id"],
                             name="fk_pos_price_differences_store_tenant", ondelete="CASCADE"),
        CheckConstraint("kind IN ('PRICE_PARITY', 'SHELF_POS', 'UNIT_PRICE', 'REFERENCE_PRICE')",
                        name="ck_pos_price_differences_kind"),
        CheckConstraint("category IN ('DIFFERS', 'ONLY_OURS', 'ONLY_POS', 'ROUNDING')",
                        name="ck_pos_price_differences_category"),
        Index("uq_pos_price_differences_open", "tenant_id", "store_id", "kind", "product_code", "device_id", unique=True,
              postgresql_nulls_not_distinct=True, postgresql_where=text("resolved_at IS NULL")),
        Index("ix_pos_price_differences_store", "tenant_id", "store_id", "kind", "mismatch_since"),
        Index("ix_pos_price_differences_resolved", "resolved_at", postgresql_where=text("resolved_at IS NOT NULL")),
    )

    id: Mapped[uuid.UUID] = _pk()
    tenant_id: Mapped[uuid.UUID] = _tenant("fk_pos_price_differences_tenant")
    store_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    kind: Mapped[str] = mapped_column(String(16), nullable=False)
    category: Mapped[str] = mapped_column(String(16), nullable=False)
    product_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    product_code: Mapped[str] = mapped_column(String(100), nullable=False)
    device_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)   # jen SHELF_POS
    our_price: Mapped[Decimal | None] = mapped_column(Numeric(12, 2), nullable=True)
    pos_price: Mapped[Decimal | None] = mapped_column(Numeric(12, 2), nullable=True)
    shelf_price: Mapped[Decimal | None] = mapped_column(Numeric(12, 2), nullable=True)
    difference: Mapped[Decimal | None] = mapped_column(Numeric(12, 2), nullable=True)
    pos_valid_from: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    # Od kdy nesoulad trvá (regál ↔ pokladna: začátek platnosti ceny v pokladně).
    mismatch_since: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    first_run_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    last_run_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    detected_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    last_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    resolved_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    # Délka okna nesouladu po vyřešení (regál ↔ pokladna: do potvrzení cenovky).
    window_seconds: Mapped[int | None] = mapped_column(Integer, nullable=True)
