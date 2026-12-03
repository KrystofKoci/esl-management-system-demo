"""8A-2B-4: schémata správy ProviderConnection / Gateway. Odpovědi NIKDY nenesou credential_ref ani tajemství.
8A-2B-6: read-only schémata hardware operací a pokusů (bez obsahu renderu, bez přihlašovacích údajů)."""
import uuid
from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")  # tenant_id, adapter_key v PATCH apod. = 422, ne tiché ignorování


def _reference(value: str | None) -> str | None:
    # Prázdný řetězec není "smazat" — smazání je výslovné null (viz ProviderConnectionUpdate).
    if value is not None and not value.strip():
        raise ValueError("credential_ref nesmí být prázdný řetězec; pro smazání pošlete null")
    return value.strip() if value is not None else None


class ProviderConnectionCreate(_Strict):
    name: str = Field(min_length=1, max_length=255)
    store_id: uuid.UUID | None = None
    adapter_key: str = Field(min_length=1, max_length=50)
    connection_mode: str = Field(min_length=1, max_length=32)
    endpoint: str | None = Field(default=None, max_length=500)
    config: dict[str, Any] = Field(default_factory=dict)
    credential_ref: str | None = Field(default=None, max_length=255)
    # 8A-2B-5: null = DISPLAY_CONFIRMED (fail-safe). Slovník a strop adaptéru ověřuje service.
    required_confirmation_level: str | None = Field(default=None, max_length=32)

    _ref = field_validator("credential_ref")(_reference)


class ProviderConnectionUpdate(_Strict):
    """Jen bezpečně měnitelná pole. Vynechané pole = beze změny; výslovné null u endpoint/store_id/
    credential_ref/required_confirmation_level = smazat (u úrovně potvrzení = zpět na výchozí
    DISPLAY_CONFIRMED). adapter_key a connection_mode jsou po vytvoření neměnné (nejsou ve schématu)."""
    name: str | None = Field(default=None, min_length=1, max_length=255)
    store_id: uuid.UUID | None = None
    endpoint: str | None = Field(default=None, max_length=500)
    config: dict[str, Any] | None = None
    credential_ref: str | None = Field(default=None, max_length=255)
    required_confirmation_level: str | None = Field(default=None, max_length=32)

    _ref = field_validator("credential_ref")(_reference)


class ProviderConnectionOut(BaseModel):
    id: uuid.UUID
    tenant_id: uuid.UUID
    store_id: uuid.UUID | None
    name: str
    adapter_key: str
    connection_mode: str
    endpoint: str | None
    config: dict[str, Any]
    admin_state: str
    circuit_state: str
    last_ok_at: datetime | None
    last_error_class: str | None
    credentials_configured: bool
    system_owned: bool
    required_confirmation_level: str | None = None     # nastavená hodnota (null = výchozí)
    effective_required_confirmation_level: str = "DISPLAY_CONFIRMED"  # co se skutečně vyžaduje pro IN_SYNC
    created_at: datetime
    updated_at: datetime


class ProviderConnectionPage(BaseModel):
    items: list[ProviderConnectionOut]
    total: int
    limit: int
    offset: int


class GatewayCreate(_Strict):
    store_id: uuid.UUID
    provider_connection_id: uuid.UUID
    name: str = Field(min_length=1, max_length=255)
    kind: str = Field(min_length=1, max_length=32)
    model: str | None = Field(default=None, max_length=100)
    external_id: str | None = Field(default=None, max_length=255)
    attributes: dict[str, Any] = Field(default_factory=dict)


class GatewayUpdate(_Strict):
    """Jen administrativní metadata. Prodejna, connection, druh, lifecycle, health ani telemetrie
    (serial, firmware, reported_*) tu záměrně nejsou."""
    name: str | None = Field(default=None, min_length=1, max_length=255)
    model: str | None = Field(default=None, max_length=100)
    attributes: dict[str, Any] | None = None


class GatewayOut(BaseModel):
    id: uuid.UUID
    tenant_id: uuid.UUID
    store_id: uuid.UUID
    provider_connection_id: uuid.UUID
    name: str
    kind: str
    model: str | None
    external_id: str | None
    serial_number: str | None
    lifecycle_status: str
    health_status: str
    last_seen_at: datetime | None
    health_changed_at: datetime | None = None
    last_heartbeat_at: datetime | None = None
    health_reason: str | None = None
    open_incident_id: uuid.UUID | None = None
    firmware_version: str | None
    software_version: str | None
    attributes: dict[str, Any]
    system_owned: bool
    enrolled_at: datetime | None
    disabled_at: datetime | None
    retired_at: datetime | None
    created_at: datetime
    updated_at: datetime


class GatewayPage(BaseModel):
    items: list[GatewayOut]
    total: int
    limit: int
    offset: int


class HardwareOperationOut(BaseModel):
    """Aktuální stav jedné fyzické operace. Bez obsahu renderu, bez `parameters`, bez lease tokenu."""
    id: uuid.UUID
    tenant_id: uuid.UUID
    store_id: uuid.UUID | None
    provider_connection_id: uuid.UUID | None
    gateway_id: uuid.UUID | None
    device_id: uuid.UUID
    kind: str
    semantics_class: str
    status: str
    generation: int
    desired_version: int | None
    desired_fingerprint: str | None
    render_id: uuid.UUID | None
    # 8A-2B-10: odkazy na artefakty render pipeline (obsah se nevydává; metadata jsou v detailu operace).
    wire_artifact_id: uuid.UUID | None = None
    canonical_artifact_id: uuid.UUID | None = None
    provider_operation_id: str | None
    required_confirmation_level: str | None
    reached_confirmation_level: str
    failure_class: str | None
    failure_code: str | None
    failure_message: str | None
    # 8A-2B-7P: třída provozní taxonomie selhání (operations.NormalizedFailure), odvozená z failure_class + failure_code.
    normalized_failure: str | None = None
    attempt_count: int
    verify_count: int
    max_attempts: int
    next_attempt_at: datetime | None
    deadline_at: datetime | None
    leased: bool
    lease_expires_at: datetime | None
    created_by: uuid.UUID | None
    created_at: datetime
    updated_at: datetime
    submitted_at: datetime | None
    accepted_at: datetime | None
    confirmed_at: datetime | None
    finished_at: datetime | None


class HardwareOperationAttemptOut(BaseModel):
    """Důkaz o jednom fyzickém kroku. `finished_at` null = executor výsledek nezapsal."""
    attempt_number: int
    attempt_kind: str
    started_at: datetime
    send_boundary_at: datetime | None
    finished_at: datetime | None
    outcome_class: str | None
    confirmation_level: str
    provider_operation_id: str | None
    failure_class: str | None
    error_code: str | None
    safe_message: str | None
    normalized_failure: str | None = None
    retry_after: float | None
    generation: int
    desired_version: int | None
    desired_fingerprint: str | None
    adapter_key: str | None
    provider_connection_id: uuid.UUID | None
    gateway_id: uuid.UUID | None
    gateway_serial_number: str | None
    gateway_external_id: str | None
    gateway_firmware_version: str | None


class ArtifactInfo(BaseModel):
    """8A-2B-10: metadata artefaktu (bez bajtů). `content_hash` = sha256 uložených bajtů."""
    id: uuid.UUID
    kind: str
    content_hash: str
    size_bytes: int
    format: str
    width: int
    height: int
    palette: str
    encoder_key: str | None = None
    encoder_version: str | None = None
    render_key: str


class HardwareOperationDetail(HardwareOperationOut):
    attempts: list[HardwareOperationAttemptOut]
    # 8A-2B-10: {"wire": ..., "canonical": ...}; None u operace bez artefaktu (starší, nebo po GC).
    artifacts: dict[str, ArtifactInfo | None] = {}


class HardwareOperationPage(BaseModel):
    items: list[HardwareOperationOut]
    total: int
    limit: int
    offset: int
