"""
NOTIFY-2: notifikační preference a persistentní outbox doručení.

- `NotificationPreference` — explicitní volba uživatele (kanál × kategorie ×
  minimální severity). Chybějící řádek = bezpečný default podle role
  (app/services/notifications.py::default_preference); EMAIL defaultně vypnutý.
- `NotificationDelivery` — outbox: jeden řádek = jedna notifikace jednomu
  uživateli jedním kanálem. IN_APP řádek JE in-app notifikace (vzniká rovnou
  SENT, `read_at` = per-user stav přečtení, nikdy nemění SystemEvent.is_resolved).
  EMAIL řádek = agregovaný digest (tenant, store, kategorie, příjemce), který
  odesílá Celery dispatcher (FOR UPDATE SKIP LOCKED) — zdrojem pravdy je DB,
  ne broker. SMTP credentials se sem nikdy neukládají.
"""
import uuid
from datetime import datetime

from sqlalchemy import Boolean, DateTime, ForeignKey, Index, Integer, String, Text, UniqueConstraint, func, text
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.db.session import Base
from app.models.mixins import UUIDPKMixin, TenantScopedMixin


class NotificationPreference(UUIDPKMixin, TenantScopedMixin, Base):
    __tablename__ = "notification_preferences"
    __table_args__ = (UniqueConstraint("user_id", "channel", "category", name="uq_notification_pref_user_channel_category"),)

    user_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("users.id", ondelete="CASCADE"), nullable=False)
    channel: Mapped[str] = mapped_column(String(16), nullable=False)        # IN_APP | EMAIL
    category: Mapped[str] = mapped_column(String(32), nullable=False)       # DEVICE_HEALTH | UPDATE_FAILURE | INTEGRATION | SYSTEM
    min_severity: Mapped[str] = mapped_column(String(16), nullable=False)   # INFO | WARNING | CRITICAL
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now())


class NotificationDelivery(UUIDPKMixin, TenantScopedMixin, Base):
    __tablename__ = "notification_deliveries"
    __table_args__ = (
        UniqueConstraint("dedupe_key", name="uq_notification_deliveries_dedupe_key"),
        Index("ix_notification_deliveries_user_inapp", "user_id", "channel", "read_at"),
        Index("ix_notification_deliveries_dispatch", "channel", "status", "next_attempt_at"),
        # Nejvýš JEDEN otevřený (PENDING) e-mail digest na skupinu (tenant, store,
        # kategorie, příjemce) — další události skupiny se do něj přičtou (ON CONFLICT).
        Index(
            "uq_notification_deliveries_pending_email_group", "group_key", unique=True,
            postgresql_where=text("channel = 'EMAIL' AND status = 'PENDING'"),
        ),
    )

    user_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("users.id", ondelete="CASCADE"), nullable=False)
    system_event_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("system_events.id", ondelete="SET NULL"), nullable=True, index=True,
    )
    store_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("stores.id", ondelete="SET NULL"), nullable=True,
    )
    channel: Mapped[str] = mapped_column(String(16), nullable=False)
    category: Mapped[str] = mapped_column(String(32), nullable=False)
    severity: Mapped[str] = mapped_column(String(16), nullable=False)
    kind: Mapped[str] = mapped_column(String(16), nullable=False, default="INCIDENT")  # INCIDENT | ESCALATION | DIGEST
    title: Mapped[str] = mapped_column(String(300), nullable=False)
    group_key: Mapped[str | None] = mapped_column(String(300), nullable=True)
    dedupe_key: Mapped[str] = mapped_column(String(300), nullable=False)
    event_count: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    status: Mapped[str] = mapped_column(String(16), nullable=False)  # PENDING/SENDING/SENT/FAILED/SKIPPED/SUPPRESSED
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    max_attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=5)
    next_attempt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False)
    sent_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    read_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
