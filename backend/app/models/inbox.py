"""
8A-2B-11: durable inbox callbacků dodavatelů (a později událostí Demo Retail).

`CallbackInboxEvent` — platná (podepsaná) událost se uloží DŘÍV, než se zpracuje. Unikátní (source, event_id)
dělá doručení idempotentním; `status` říká, co se s událostí stalo:
    RECEIVED   uložena, čeká na zpracování (worker / periodický sweep)
    PROCESSED  aplikována (viz `result`)
    STALE      starší než poslední aplikovaná událost téže entity — uložena, NEaplikována
    IGNORED    platná, ale není co s ní dělat (neznámé zařízení, operace už není otevřená)
    FAILED     zpracování opakovaně selhalo (viz `error`)
`CallbackInboxRejection` — jen ČÍTAČ odmítnutých požadavků (neplatný podpis, okno proti přehrání, velikost);
payload odmítnutého požadavku se neukládá.
"""
import uuid
from datetime import date, datetime

from sqlalchemy import (
    BigInteger, CheckConstraint, Date, DateTime, ForeignKey, ForeignKeyConstraint, Index, Integer, PrimaryKeyConstraint,
    String, func, text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.db.session import Base

INBOX_STATUSES = ("RECEIVED", "PROCESSED", "STALE", "IGNORED", "FAILED")


class CallbackInboxEvent(Base):
    __tablename__ = "callback_inbox"
    __table_args__ = (
        ForeignKeyConstraint(
            ["provider_connection_id", "tenant_id"], ["esl_provider_connections.id", "esl_provider_connections.tenant_id"],
            name="fk_callback_inbox_provider_connection_tenant", ondelete="CASCADE"),
        CheckConstraint("status IN ('RECEIVED', 'PROCESSED', 'STALE', 'IGNORED', 'FAILED')", name="ck_callback_inbox_status"),
        Index("uq_callback_inbox_source_event", "source", "event_id", unique=True),
        Index("ix_callback_inbox_pending", "received_at", postgresql_where=text("status = 'RECEIVED'")),
        Index("ix_callback_inbox_applied", "source", "entity_key", "sequence", postgresql_where=text("status = 'PROCESSED'")),
        Index("ix_callback_inbox_received_brin", "received_at", postgresql_using="brin"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4, server_default=text("gen_random_uuid()"))
    tenant_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("tenants.id", name="fk_callback_inbox_tenant", ondelete="CASCADE"), nullable=False)
    source: Mapped[str] = mapped_column(String(64), nullable=False)
    provider_connection_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    event_id: Mapped[str] = mapped_column(String(128), nullable=False)
    event_type: Mapped[str | None] = mapped_column(String(64), nullable=True)
    # Entita, pro kterou platí pořadí (zařízení / operace), a její pořadové číslo u zdroje.
    entity_key: Mapped[str | None] = mapped_column(String(160), nullable=True)
    sequence: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    occurred_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="RECEIVED", server_default="RECEIVED")
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
    next_attempt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    processed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    result: Mapped[str | None] = mapped_column(String(64), nullable=True)
    error: Mapped[str | None] = mapped_column(String(500), nullable=True)
    payload: Mapped[dict] = mapped_column(JSONB, nullable=False)
    body_sha256: Mapped[str] = mapped_column(String(64), nullable=False)


class CallbackInboxRejection(Base):
    __tablename__ = "callback_inbox_rejections"
    __table_args__ = (PrimaryKeyConstraint("source", "reason", "day", name="pk_callback_inbox_rejections"),)

    source: Mapped[str] = mapped_column(String(64), nullable=False)
    reason: Mapped[str] = mapped_column(String(32), nullable=False)
    day: Mapped[date] = mapped_column(Date, nullable=False)
    count: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0, server_default="0")
    last_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
