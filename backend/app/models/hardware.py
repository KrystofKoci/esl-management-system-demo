"""
8A-2B-1: perzistentní doménový základ hardware vrstvy (architektura schválená v 8A-2A).

JEN datový model — žádné API, žádné runtime chování, žádné síťové volání, žádný worker.
Stávající cesta (`ESLDevice.adapter_type` + `app/adapters/esl/registry.py`) zůstává beze změny;
zařízení se na tyto tabulky začnou odkazovat až od 2B-3 (backfill simulátoru).

- `ESLProviderConnection` — JAK se platforma dostane k systému výrobce/poskytovatele
  (perzistentní konfigurace). Adapter sám je jen kód; `adapter_key` je klíč do registru adaptérů.
  Žádná plaintext tajemství: `credential_ref` je pouze odkaz do budoucího SecretStore (2B-4).
- `Gateway` — logický, na prodejnu vázaný "connectivity slot", přes který se ESL dosahují.
  NENÍ to nutně jedna fyzická krabička (viz `GATEWAY_KINDS`); fyzické atributy (serial_number,
  firmware) se při výměně kusu mění. Výrobce se neduplikuje — plyne z `provider_connection.adapter_key`.
- `GatewayHealthTransition` — append-only historie ZMĚN health stavu (ne každý heartbeat).
- `ESLDeviceModel` — GLOBÁLNÍ katalog modelů hardware (není tenant-owned).

Tenant/store invarianty drží PostgreSQL (composite FK na `UNIQUE(id, tenant_id[, store_id])`),
stejný vzor jako PROMO-3A1 (`app/models/campaign.py`). Výčtové sloupce jsou varchar + CHECK,
ne nativní enum — rozšíření o další hardware variantu nesmí vyžadovat `ALTER TYPE`.

Známé omezení (zadání bod 19): `ESLProviderConnection.store_id` je nullable (tenant-wide účet
u výrobce obsluhuje víc prodejen), takže "gateway store-scoped connection nesmí sloužit jiné
prodejně" nejde vynutit prostým FK. DB garantuje shodu tenantu; shodu prodejny u store-scoped
connection musí validovat service vrstva, až vznikne (2B-4).
"""
import uuid
from datetime import datetime

from sqlalchemy import (
    String, ForeignKeyConstraint, DateTime, Integer, CheckConstraint, UniqueConstraint, Index, func, text,
)
from sqlalchemy.dialects.postgresql import UUID, JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.db.session import Base
from app.hardware.display_state import REQUIRABLE_CONFIRMATION_LEVELS
from app.models.mixins import UUIDPKMixin, TimestampMixin, TenantScopedMixin

CONNECTION_MODES = ("VENDOR_CLOUD", "LOCAL_GATEWAY_API", "LOCAL_SDK", "EDGE_CONNECTOR", "SIMULATED")
CONNECTION_ADMIN_STATES = ("ENABLED", "DISABLED")
CIRCUIT_STATES = ("CLOSED", "OPEN", "HALF_OPEN")
GATEWAY_KINDS = ("DEDICATED_GATEWAY", "BASE_STATION", "ACCESS_POINT", "LOGICAL_CONTROLLER", "VENDOR_MANAGED")
GATEWAY_LIFECYCLE_STATUSES = ("PENDING", "ENROLLED", "ACTIVE", "DISABLED", "RETIRED")
GATEWAY_HEALTH_STATUSES = ("UNKNOWN", "ONLINE", "DEGRADED", "OFFLINE")


def _in(column: str, values: tuple[str, ...]) -> str:
    return f"{column} IN ({', '.join(repr(v) for v in values)})"


class ESLProviderConnection(UUIDPKMixin, TenantScopedMixin, TimestampMixin, Base):
    __tablename__ = "esl_provider_connections"
    __table_args__ = (
        # Cíl tenant-aware composite FK z gateways / esl_devices (a budoucích hardware_operations).
        UniqueConstraint("id", "tenant_id", name="uq_esl_provider_connections_id_tenant_id"),
        UniqueConstraint("tenant_id", "name", name="uq_esl_provider_connections_tenant_id_name"),
        # store_id je nullable — composite FK je u NULL automaticky splněný (MATCH SIMPLE),
        # takže tenant-wide connection zůstává platná; ne-NULL store musí být ze STEJNÉHO tenantu.
        ForeignKeyConstraint(
            ["store_id", "tenant_id"], ["stores.id", "stores.tenant_id"],
            name="fk_esl_provider_connections_store_tenant",
        ),
        CheckConstraint(_in("connection_mode", CONNECTION_MODES), name="ck_esl_provider_connections_connection_mode"),
        CheckConstraint(_in("admin_state", CONNECTION_ADMIN_STATES), name="ck_esl_provider_connections_admin_state"),
        CheckConstraint(_in("circuit_state", CIRCUIT_STATES), name="ck_esl_provider_connections_circuit_state"),
        CheckConstraint(
            f"required_confirmation_level IS NULL OR {_in('required_confirmation_level', REQUIRABLE_CONFIRMATION_LEVELS)}",
            name="ck_esl_provider_connections_required_confirmation_level",
        ),
        Index("ix_esl_provider_connections_store_id", "store_id"),
    )

    store_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)

    name: Mapped[str] = mapped_column(String(255), nullable=False)
    adapter_key: Mapped[str] = mapped_column(String(50), nullable=False)
    connection_mode: Mapped[str] = mapped_column(String(32), nullable=False)

    endpoint: Mapped[str | None] = mapped_column(String(500), nullable=True)
    config: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)  # NEtajná konfigurace
    credential_ref: Mapped[str | None] = mapped_column(String(255), nullable=True)

    # Bezpečný default: nová connection se musí výslovně povolit.
    admin_state: Mapped[str] = mapped_column(String(16), nullable=False, default="DISABLED")
    # 8A-2B-5: jak silný důkaz je potřeba, aby zařízení této connection bylo IN_SYNC.
    # NULL = DISPLAY_CONFIRMED (fail-safe, viz app/hardware/display_state.py::effective_required_level).
    required_confirmation_level: Mapped[str | None] = mapped_column(String(32), nullable=True)
    limits: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)

    # Stav circuit breakeru — jen sloupce; zapisovat je začne dispatcher v 2B-7.
    circuit_state: Mapped[str] = mapped_column(String(16), nullable=False, default="CLOSED")
    circuit_reason: Mapped[str | None] = mapped_column(String(255), nullable=True)
    circuit_opened_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    next_probe_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_ok_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_error_class: Mapped[str | None] = mapped_column(String(64), nullable=True)


class Gateway(UUIDPKMixin, TenantScopedMixin, TimestampMixin, Base):
    __tablename__ = "gateways"
    __table_args__ = (
        # Cíl composite FK (gateway_id, tenant_id, store_id) z esl_devices a
        # gateway_health_transitions — zařízení smí odkazovat jen gateway své prodejny.
        UniqueConstraint("id", "tenant_id", "store_id", name="uq_gateways_id_tenant_id_store_id"),
        UniqueConstraint("store_id", "name", name="uq_gateways_store_id_name"),
        ForeignKeyConstraint(
            ["store_id", "tenant_id"], ["stores.id", "stores.tenant_id"], name="fk_gateways_store_tenant",
        ),
        ForeignKeyConstraint(
            ["provider_connection_id", "tenant_id"],
            ["esl_provider_connections.id", "esl_provider_connections.tenant_id"],
            name="fk_gateways_provider_connection_tenant",
        ),
        CheckConstraint(_in("kind", GATEWAY_KINDS), name="ck_gateways_kind"),
        CheckConstraint(_in("lifecycle_status", GATEWAY_LIFECYCLE_STATUSES), name="ck_gateways_lifecycle_status"),
        CheckConstraint(_in("health_status", GATEWAY_HEALTH_STATUSES), name="ck_gateways_health_status"),
        Index("ix_gateways_provider_connection_id", "provider_connection_id"),
        CheckConstraint(
            "health_fail_streak >= 0 AND health_ok_streak >= 0 AND health_window_ok >= 0 AND health_window_fail >= 0",
            name="ck_gateways_health_counters",
        ),
        Index("ix_gateways_health_attention", "health_status", postgresql_where=text("health_status IN ('OFFLINE', 'DEGRADED')")),
        Index("ix_gateways_heartbeat_due", text("last_heartbeat_at NULLS FIRST"), postgresql_where=text("lifecycle_status = 'ACTIVE'")),
    )

    store_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    provider_connection_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)

    name: Mapped[str] = mapped_column(String(255), nullable=False)
    external_id: Mapped[str | None] = mapped_column(String(255), nullable=True)
    serial_number: Mapped[str | None] = mapped_column(String(100), nullable=True)
    kind: Mapped[str] = mapped_column(String(32), nullable=False)
    model: Mapped[str | None] = mapped_column(String(100), nullable=True)

    # Lifecycle (administrativní) a health (pozorovaný) jsou ZÁMĚRNĚ dva sloupce:
    # ACTIVE + OFFLINE je legitimní kombinace.
    lifecycle_status: Mapped[str] = mapped_column(String(16), nullable=False, default="PENDING")
    health_status: Mapped[str] = mapped_column(String(16), nullable=False, default="UNKNOWN")

    last_seen_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_heartbeat_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    lifecycle_changed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    health_changed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    # 8A-2B-8: stav vyhodnocování health (app/hardware/health.py). Surová pozorování se neukládají — jen
    # poslední hodnoty a čítače okna; `last_seen_at` = poslední ÚSPĚŠNÝ kontakt, `last_heartbeat_at` =
    # poslední pozorování na úrovni gateway (probe), ať dopadlo jakkoliv.
    health_fail_streak: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
    health_ok_streak: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
    health_ok_since: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    health_window_started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    health_window_ok: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
    health_window_fail: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
    health_latency_ms: Mapped[int | None] = mapped_column(Integer, nullable=True)
    health_source: Mapped[str | None] = mapped_column(String(24), nullable=True)
    health_reason: Mapped[str | None] = mapped_column(String(64), nullable=True)

    firmware_version: Mapped[str | None] = mapped_column(String(50), nullable=True)
    software_version: Mapped[str | None] = mapped_column(String(50), nullable=True)

    reported_capabilities: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    capabilities_reported_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    attributes: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    reported_metrics: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)

    enrolled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    disabled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    retired_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class GatewayHealthTransition(UUIDPKMixin, TenantScopedMixin, Base):
    """APPEND-ONLY. Jen přechody health stavu — heartbeaty sem nepatří. Zatím nic nezapisuje (2B-8)."""

    __tablename__ = "gateway_health_transitions"
    __table_args__ = (
        ForeignKeyConstraint(
            ["gateway_id", "tenant_id", "store_id"], ["gateways.id", "gateways.tenant_id", "gateways.store_id"],
            name="fk_gateway_health_transitions_gateway_tenant_store",
        ),
        CheckConstraint(
            f"from_status IS NULL OR {_in('from_status', GATEWAY_HEALTH_STATUSES)}",
            name="ck_gateway_health_transitions_from_status",
        ),
        CheckConstraint(_in("to_status", GATEWAY_HEALTH_STATUSES), name="ck_gateway_health_transitions_to_status"),
        Index("ix_gateway_health_transitions_gateway_observed_at", "gateway_id", "observed_at"),
    )

    gateway_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    store_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)

    from_status: Mapped[str | None] = mapped_column(String(16), nullable=True)  # NULL = první pozorování
    to_status: Mapped[str] = mapped_column(String(16), nullable=False)
    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    reason: Mapped[str | None] = mapped_column(String(255), nullable=True)
    source: Mapped[str | None] = mapped_column(String(32), nullable=True)

    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class ESLDeviceModel(UUIDPKMixin, TimestampMixin, Base):
    """Globální katalog modelů hardware. Záměrně BEZ tenant_id — není to obchodní data tenantu."""

    __tablename__ = "esl_device_models"
    __table_args__ = (
        UniqueConstraint("adapter_key", "external_model_code", name="uq_esl_device_models_adapter_key_external_model_code"),
        CheckConstraint("display_width > 0 AND display_height > 0", name="ck_esl_device_models_display_positive"),
        CheckConstraint("max_pages >= 1", name="ck_esl_device_models_max_pages_positive"),
    )

    adapter_key: Mapped[str] = mapped_column(String(50), nullable=False)
    external_model_code: Mapped[str] = mapped_column(String(100), nullable=False)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    protocol_family: Mapped[str | None] = mapped_column(String(50), nullable=True)

    # Render-kritická pole jsou typovaná (ne v JSONB), aby se na ně dalo spolehnout při renderu.
    display_width: Mapped[int] = mapped_column(Integer, nullable=False)
    display_height: Mapped[int] = mapped_column(Integer, nullable=False)
    dpi: Mapped[int | None] = mapped_column(Integer, nullable=True)
    color_palette: Mapped[list] = mapped_column(JSONB, nullable=False, default=list)  # ["black","white","red"]
    max_pages: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    render_format: Mapped[str] = mapped_column(String(32), nullable=False)

    capabilities: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    capability_schema_version: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
