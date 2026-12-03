import uuid
import enum
from datetime import datetime

from sqlalchemy import String, ForeignKey, DateTime, Enum, Index, text
from sqlalchemy.dialects.postgresql import UUID, JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.db.session import Base
from app.models.mixins import UUIDPKMixin, TenantScopedMixin


class AuditAction(str, enum.Enum):
    LOGIN = "LOGIN"
    LOGOUT = "LOGOUT"
    LOGIN_FAILED = "LOGIN_FAILED"  # SEC-PROD-2 (migrace a8b9c0d1e2f3)
    # SEC-PROD-3 (migrace b9c0d1e2f3a4)
    PASSWORD_CHANGED = "PASSWORD_CHANGED"
    PASSWORD_RESET = "PASSWORD_RESET"
    SESSIONS_REVOKED = "SESSIONS_REVOKED"
    REFRESH_TOKEN_REUSE_DETECTED = "REFRESH_TOKEN_REUSE_DETECTED"
    PRODUCT_CREATED = "PRODUCT_CREATED"
    PRODUCT_UPDATED = "PRODUCT_UPDATED"
    PRICE_CHANGED = "PRICE_CHANGED"
    PROMOTION_CREATED = "PROMOTION_CREATED"
    ESL_CREATED = "ESL_CREATED"
    ESL_UPDATED = "ESL_UPDATED"
    ESL_ASSIGNED = "ESL_ASSIGNED"
    ESL_UNASSIGNED = "ESL_UNASSIGNED"
    ESL_UPDATE_REQUESTED = "ESL_UPDATE_REQUESTED"
    ESL_UPDATE_SUCCEEDED = "ESL_UPDATE_SUCCEEDED"
    ESL_UPDATE_FAILED = "ESL_UPDATE_FAILED"
    TEMPLATE_CREATED = "TEMPLATE_CREATED"
    TEMPLATE_UPDATED = "TEMPLATE_UPDATED"
    STORE_UPDATED = "STORE_UPDATED"
    # SEC-PROD-4 (migrace c0d1e2f3a4b5)
    STORE_CREATED = "STORE_CREATED"
    STORE_DELETED = "STORE_DELETED"
    LOCATION_CREATED = "LOCATION_CREATED"
    LOCATION_UPDATED = "LOCATION_UPDATED"
    LOCATION_DELETED = "LOCATION_DELETED"
    NOTIFICATION_PREFERENCES_UPDATED = "NOTIFICATION_PREFERENCES_UPDATED"
    USER_CREATED = "USER_CREATED"
    USER_UPDATED = "USER_UPDATED"
    PERMISSION_CHANGED = "PERMISSION_CHANGED"
    ERP_SYNC_STARTED = "ERP_SYNC_STARTED"
    ERP_SYNC_FINISHED = "ERP_SYNC_FINISHED"
    ERP_SYNC_FAILED = "ERP_SYNC_FAILED"
    INTEGRATION_CREATED = "INTEGRATION_CREATED"
    INTEGRATION_UPDATED = "INTEGRATION_UPDATED"
    API_REQUEST = "API_REQUEST"
    # PROMO-3A5: Campaign CRUD/schedule/cancel/clone API — viz migrace
    # f5a6b7c8d9e0 (nativní Postgres enum `auditaction` musí mít hodnoty
    # přidané samostatnou ALTER TYPE migrací, ne jen zde v Pythonu).
    CAMPAIGN_CREATED = "CAMPAIGN_CREATED"
    CAMPAIGN_UPDATED = "CAMPAIGN_UPDATED"
    CAMPAIGN_SCHEDULED = "CAMPAIGN_SCHEDULED"
    CAMPAIGN_CANCELLED = "CAMPAIGN_CANCELLED"
    CAMPAIGN_CLONED = "CAMPAIGN_CLONED"
    CAMPAIGN_DRAFT_DELETED = "CAMPAIGN_DRAFT_DELETED"
    # RECOVERY-2: ruční vyřešení SystemEvent (POST /api/dashboard/events/{id}/resolve),
    # migrace d6e7f8a9b0c1 (ALTER TYPE auditaction ADD VALUE).
    EVENT_RESOLVED = "EVENT_RESOLVED"
    # 8A-2B-12A (migrace e5f6a7b8c9d0): bezpečnostní událost; konkrétní typ nese `AuditLog.event_code`
    # (app/services/security_events.py). Jediná nová hodnota enumu — PostgreSQL neumí hodnotu enumu odebrat.
    SECURITY_EVENT = "SECURITY_EVENT"
    # 8A-2B-11B: změna konfigurace zákonných náležitostí cenovky tenantu (zapnutí, zdroj referenční ceny, kategorie).
    PRICE_COMPLIANCE_UPDATED = "PRICE_COMPLIANCE_UPDATED"


# Starší akce, které jsou bezpečnostní událostí (vznikly před sloupcem `category`; filtr kategorie je zahrnuje).
SECURITY_ACTIONS = frozenset({
    "LOGIN", "LOGOUT", "LOGIN_FAILED", "PASSWORD_CHANGED", "PASSWORD_RESET", "SESSIONS_REVOKED",
    "REFRESH_TOKEN_REUSE_DETECTED", "PERMISSION_CHANGED", "SECURITY_EVENT",
})
CATEGORY_AUDIT, CATEGORY_SECURITY = "AUDIT", "SECURITY"


class AuditLog(UUIDPKMixin, TenantScopedMixin, Base):
    """
    APPEND-ONLY. Žádný endpoint v aplikaci nesmí nabízet UPDATE/DELETE nad touto tabulkou.
    Databázově je to dále vynuceno REVOKE UPDATE/DELETE pro aplikační DB roli (viz migrace).
    """

    __tablename__ = "audit_logs"
    __table_args__ = (
        # PERF-2D (migrace e2f3a4b5c6d7): keyset historie, filtr akce, filtr entity / timeline zařízení.
        Index("ix_audit_logs_tenant_timestamp_id", "tenant_id", "timestamp", "id"),
        Index("ix_audit_logs_tenant_action_timestamp", "tenant_id", "action", "timestamp", "id"),
        Index("ix_audit_logs_tenant_entity_timestamp", "tenant_id", "entity_type", "entity_id", "timestamp"),
    )

    timestamp: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    user_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("users.id"), nullable=True)
    user_display_name: Mapped[str] = mapped_column(String(255), nullable=True)

    action: Mapped[AuditAction] = mapped_column(Enum(AuditAction), nullable=False)
    entity_type: Mapped[str] = mapped_column(String(100), nullable=True)
    entity_id: Mapped[str] = mapped_column(String(100), nullable=True)

    store_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("stores.id", ondelete="SET NULL"), nullable=True,
    )  # STORE-BE-1: b4c5d6e7f8a9 — audit historie neblokuje smazání prodejny

    old_value: Mapped[dict] = mapped_column(JSONB, nullable=True)
    new_value: Mapped[dict] = mapped_column(JSONB, nullable=True)

    source: Mapped[str] = mapped_column(String(50), default="MANUAL")
    ip_address: Mapped[str] = mapped_column(String(64), nullable=True)
    request_id: Mapped[str] = mapped_column(String(64), nullable=True)
    success: Mapped[bool] = mapped_column(default=True)
    details: Mapped[dict] = mapped_column(JSONB, nullable=True)
    # 8A-2B-12A: kategorie (AUDIT | SECURITY) a kód bezpečnostní události (např. MFA_ENROLLED) — filtr v UI a SIEM.
    category: Mapped[str] = mapped_column(String(16), nullable=False, default=CATEGORY_AUDIT, server_default=CATEGORY_AUDIT)
    event_code: Mapped[str] = mapped_column(String(48), nullable=True)


class SystemEvent(UUIDPKMixin, TenantScopedMixin, Base):
    """Notifikační/systémové události (offline ESL, low battery, failed sync, ...) — spec bod 38."""

    __tablename__ = "system_events"
    __table_args__ = (
        # OPS-2: nejvýš jeden UPDATE_RETRY_EXHAUSTED signál na ESLUpdateJobItem
        # (dedupe proti retry/souběhu vynucený DB, viz migrace c5d6e7f8a9b0 a
        # notification_service.notify_update_retry_exhausted).
        Index(
            "uq_system_events_retry_exhausted_item",
            text("(payload ->> 'job_item_id')"),
            unique=True,
            postgresql_where=text("event_type = 'UPDATE_RETRY_EXHAUSTED'"),
        ),
        Index("ix_system_events_tenant_store", "tenant_id", "store_id"),
        Index("ix_system_events_tenant_timestamp", "tenant_id", "timestamp"),
        # PERF-2A (migrace d1e2f3a4b5c6): jen OTEVŘENÉ incidenty — find_active_event(s) nezávisí
        # na velikosti historie vyřešených eventů.
        Index(
            "ix_system_events_active_entity", "tenant_id", "entity_type", "entity_id", "event_type",
            postgresql_where=text("is_resolved = false"),
        ),
    )

    timestamp: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    event_type: Mapped[str] = mapped_column(String(100), nullable=False)
    severity: Mapped[str] = mapped_column(String(20), default="INFO")  # INFO | WARNING | CRITICAL
    entity_type: Mapped[str] = mapped_column(String(100), nullable=True)
    entity_id: Mapped[str] = mapped_column(String(100), nullable=True)
    message: Mapped[str] = mapped_column(String(500), nullable=False)
    is_resolved: Mapped[bool] = mapped_column(default=False)
    payload: Mapped[dict] = mapped_column(JSONB, nullable=True)
    # RECOVERY-2 (migrace d6e7f8a9b0c1): kdy/kdo událost vyřešil. Automatické
    # resolve (lifecycle v kódu, eventy vzniklé rovnou vyřešené) = resolved_by NULL,
    # ruční resolve přes API = uživatel. Historické řádky vyřešené před migrací mají
    # obě hodnoty NULL (nevymýšlíme zpětně čas/uživatele).
    resolved_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    resolved_by: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True,
    )
    # NOTIFY-2 (migrace e7f8a9b0c1d2): prodejna incidentu V OKAMŽIKU VZNIKU (historický
    # scope + SQL filtrování). Nastavuje emit_event automaticky (ESLDevice -> device.store_id,
    # Store -> entity_id). Tenant-wide eventy (Integration, SYSTEM) = NULL. Není náhradou
    # autorizace — tu dělá vždy server (app/services/event_access.py).
    store_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("stores.id", ondelete="SET NULL"), nullable=True,
    )
