import uuid
import enum
from datetime import datetime

from sqlalchemy import (
    String, ForeignKey, ForeignKeyConstraint, DateTime, Enum, Integer, Float, Text, Boolean, CheckConstraint, Index,
    SmallInteger, UniqueConstraint, text,
)
from sqlalchemy.dialects.postgresql import UUID, JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.db.session import Base
from app.hardware.device_lifecycle import DEVICE_LIFECYCLE_STATES
from app.hardware.display_state import CONFIRMATION_LEVELS, DISPLAY_SYNC_STATES
from app.models.mixins import UUIDPKMixin, TimestampMixin, TenantScopedMixin


def _in(column: str, values: tuple[str, ...]) -> str:
    return f"{column} IN ({', '.join(repr(v) for v in values)})"


class ESLStatus(str, enum.Enum):
    ONLINE = "ONLINE"
    OFFLINE = "OFFLINE"
    LOW_BATTERY = "LOW_BATTERY"
    ERROR = "ERROR"
    UPDATING = "UPDATING"
    UNKNOWN = "UNKNOWN"


class SyncStatus(str, enum.Enum):
    IN_SYNC = "IN_SYNC"
    OUT_OF_SYNC = "OUT_OF_SYNC"
    UNKNOWN = "UNKNOWN"


class JobStatus(str, enum.Enum):
    QUEUED = "QUEUED"
    PROCESSING = "PROCESSING"
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    RETRYING = "RETRYING"
    CANCELLED = "CANCELLED"


class TemplateRole(str, enum.Enum):
    """PROMO-3A1: kanonická role šablony — budoucí domain kód se na roli ptá tímto
    sloupcem, NIKDY podle display name (viz zadání bod 4)."""
    BASIC = "BASIC"
    PROMO = "PROMO"
    CUSTOM = "CUSTOM"


class ESLDevice(UUIDPKMixin, TenantScopedMixin, TimestampMixin, Base):
    """
    Zařízení je vždy vázáno na konkrétní adapter_type (simulator, bluetooth_sig, ...),
    ale žádná business logika mimo adapter vrstvu se na výrobce/protokol neptá.
    """

    __tablename__ = "esl_devices"
    __table_args__ = (
        # Budoucí store-aware campaign reconciliation (PROMO-3A1 zadání bod 7) — zatím
        # bez business logiky, jen index pro pozdější lookup "zařízení prodejny s
        # konkrétním přiřazeným produktem".
        Index("ix_esl_devices_store_id_assigned_product_id", "store_id", "assigned_product_id"),
        # Částečný index pro budoucí "najdi zařízení s aplikovanou promo cenou"
        # (PROMO-3A1 zadání bod 8) — fingerprint/lifecycle logika ještě neexistuje.
        # 8A-SCALE-1G (migrace d0e1f2a3b4c6): (tenant_id, id) — rolující průchod reconciliace kampaní čte zařízení
        # s aplikovanou akcí seřazená podle ID (nahrazuje ix_esl_devices_applied_promo_true jen nad tenant_id).
        Index("ix_esl_devices_applied_promo_sweep", "tenant_id", "id", postgresql_where=text("applied_promo")),
        Index("ix_esl_devices_tenant_assigned_product", "tenant_id", "assigned_product_id",
              postgresql_where=text("assigned_product_id IS NOT NULL")),
        # --- 8A-2B-1 (migrace a4b5c6d7e8f9): tenant/store integrita na DB úrovni ---
        # Cíl tenant-aware composite FK (replaced_by_device_id, budoucí hardware_operations).
        UniqueConstraint("id", "tenant_id", name="uq_esl_devices_id_tenant_id"),
        # DB pojistka pod 8A-1B: zařízení nesmí odkazovat prodejnu jiného tenantu. store_id je
        # nullable — u NULL je composite FK splněný (MATCH SIMPLE), storeless zařízení zůstává platné.
        ForeignKeyConstraint(
            ["store_id", "tenant_id"], ["stores.id", "stores.tenant_id"], name="fk_esl_devices_store_tenant",
        ),
        ForeignKeyConstraint(
            ["provider_connection_id", "tenant_id"],
            ["esl_provider_connections.id", "esl_provider_connections.tenant_id"],
            name="fk_esl_devices_provider_connection_tenant",
        ),
        # Gateway musí být ze stejného tenantu A stejné prodejny. MATCH SIMPLE by u store_id NULL
        # kontrolu přeskočil, proto CHECK níže gateway u storeless zařízení zakazuje.
        ForeignKeyConstraint(
            ["gateway_id", "tenant_id", "store_id"], ["gateways.id", "gateways.tenant_id", "gateways.store_id"],
            name="fk_esl_devices_gateway_tenant_store",
        ),
        ForeignKeyConstraint(
            ["last_seen_gateway_id", "tenant_id", "store_id"], ["gateways.id", "gateways.tenant_id", "gateways.store_id"],
            name="fk_esl_devices_last_seen_gateway_tenant_store",
        ),
        ForeignKeyConstraint(
            ["replaced_by_device_id", "tenant_id"], ["esl_devices.id", "esl_devices.tenant_id"],
            name="fk_esl_devices_replaced_by_tenant",
        ),
        CheckConstraint("gateway_id IS NULL OR store_id IS NOT NULL", name="ck_esl_devices_gateway_requires_store"),
        CheckConstraint(
            "last_seen_gateway_id IS NULL OR store_id IS NOT NULL", name="ck_esl_devices_last_seen_gateway_requires_store",
        ),
        CheckConstraint(
            "replaced_by_device_id IS NULL OR replaced_by_device_id <> id", name="ck_esl_devices_replaced_by_not_self",
        ),
        # Budoucí unikátnost hardware_id v rámci connection (jen ne-vyřazená zařízení s connection).
        # Globální UNIQUE(hardware_id) níže ZŮSTÁVÁ, dokud nejsou zařízení backfillnutá (2B-3+).
        Index(
            "uq_esl_devices_provider_connection_hardware_id", "provider_connection_id", "hardware_id", unique=True,
            postgresql_where=text("provider_connection_id IS NOT NULL AND retired_at IS NULL"),
        ),
        # Podpůrné indexy FK — částečné, takže dokud jsou sloupce NULL, jsou prázdné.
        Index("ix_esl_devices_gateway_id", "gateway_id", postgresql_where=text("gateway_id IS NOT NULL")),
        Index(
            "ix_esl_devices_last_seen_gateway_id", "last_seen_gateway_id",
            postgresql_where=text("last_seen_gateway_id IS NOT NULL"),
        ),
        Index("ix_esl_devices_device_model_id", "device_model_id", postgresql_where=text("device_model_id IS NOT NULL")),
        # 8A-2B-11B (migrace a7b8c9d0e1f3): jen zařízení s výjimkou zákonných náležitostí cenovky.
        Index("ix_esl_devices_price_compliance_issues", "tenant_id", "store_id",
              postgresql_where=text("price_compliance_issues <> 0")),
        Index(
            "ix_esl_devices_replaced_by_device_id", "replaced_by_device_id",
            postgresql_where=text("replaced_by_device_id IS NOT NULL"),
        ),
        # --- 8A-2B-5 (migrace c6d7e8f9a0b1): pravda o displeji, viz app/hardware/display_state.py ---
        CheckConstraint("desired_version >= 0", name="ck_esl_devices_desired_version_non_negative"),
        CheckConstraint(_in("confirmation_level", CONFIRMATION_LEVELS), name="ck_esl_devices_confirmation_level"),
        CheckConstraint(_in("display_sync_state", DISPLAY_SYNC_STATES), name="ck_esl_devices_display_sync_state"),
        # IN_SYNC a DRIFT jsou tvrzení o DVOU otiscích — DB nedovolí je zapsat bez nich. Úroveň
        # potvrzení tu záměrně není: požadavek je na connection (jiná tabulka, měnitelná politika).
        CheckConstraint(
            "display_sync_state <> 'IN_SYNC' OR (desired_fingerprint IS NOT NULL"
            " AND confirmed_fingerprint IS NOT NULL AND desired_fingerprint = confirmed_fingerprint)",
            name="ck_esl_devices_in_sync_requires_matching_fingerprints",
        ),
        CheckConstraint(
            "display_sync_state <> 'DRIFT' OR (desired_fingerprint IS NOT NULL"
            " AND confirmed_fingerprint IS NOT NULL AND desired_fingerprint <> confirmed_fingerprint)",
            name="ck_esl_devices_drift_requires_differing_fingerprints",
        ),
        CheckConstraint(
            "(confirmed_fingerprint IS NULL) = (confirmed_at IS NULL)", name="ck_esl_devices_confirmed_evidence_complete",
        ),
        # --- 8A-2B-6 (migrace d7e8f9a0b1c2): lifecycle zařízení, viz app/hardware/device_lifecycle.py ---
        CheckConstraint(_in("lifecycle_status", DEVICE_LIFECYCLE_STATES), name="ck_esl_devices_lifecycle_status"),
        # RETIRED a retired_at říkají totéž (retired_at uvolňuje hardware_id v rámci connection, viz index výše).
        CheckConstraint(
            "(lifecycle_status = 'RETIRED') = (retired_at IS NOT NULL)", name="ck_esl_devices_retired_consistent",
        ),
    )

    hardware_id: Mapped[str] = mapped_column(String(100), nullable=False, unique=True, index=True)
    mac_address: Mapped[str] = mapped_column(String(50), nullable=True)
    serial_number: Mapped[str] = mapped_column(String(100), nullable=True)
    manufacturer: Mapped[str] = mapped_column(String(100), default="simulator")
    model: Mapped[str] = mapped_column(String(100), default="SIM-1")
    firmware_version: Mapped[str] = mapped_column(String(50), nullable=True)

    # Který adapter tohle zařízení obsluhuje — "simulator" | "bluetooth_sig" | "hanshow_oss" | ...
    adapter_type: Mapped[str] = mapped_column(String(50), default="simulator")

    display_width: Mapped[int] = mapped_column(Integer, nullable=True)
    display_height: Mapped[int] = mapped_column(Integer, nullable=True)
    display_colors: Mapped[dict] = mapped_column(JSONB, default=list)  # ["black","white","red"]

    # Deklarované schopnosti zařízení, viz spec bod 12 — frontend/backend nikdy nepředpokládá funkce
    capabilities: Mapped[dict] = mapped_column(JSONB, default=dict)

    battery_percentage: Mapped[int] = mapped_column(Integer, nullable=True)
    battery_voltage: Mapped[float] = mapped_column(Float, nullable=True)
    signal_strength: Mapped[int] = mapped_column(Integer, nullable=True)
    last_seen: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=True)
    status: Mapped[ESLStatus] = mapped_column(Enum(ESLStatus), default=ESLStatus.UNKNOWN)

    store_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("stores.id"), nullable=True)
    shelf_position_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("shelf_positions.id"), nullable=True)
    assigned_product_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("products.id"), nullable=True)
    assigned_template_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("esl_templates.id"), nullable=True)

    # Kompatibilní pole (API/UI) — od 8A-2B-5 NEJSOU pravdou o synchronizaci displeje:
    # desired_price = cílová cena posledního pokusu; actual_price = projekce desired_price ve chvíli,
    # kdy byl potvrzen přesně desired obsah; sync_status = projekce display_sync_state + dosažitelnost.
    desired_price: Mapped[float] = mapped_column(Float, nullable=True)
    actual_price: Mapped[float] = mapped_column(Float, nullable=True)
    sync_status: Mapped[SyncStatus] = mapped_column(Enum(SyncStatus), default=SyncStatus.UNKNOWN)

    # 8A-2B-5: autoritativní stav obsahu displeje. Zapisuje VÝHRADNĚ app/hardware/display_state.py.
    desired_fingerprint: Mapped[str | None] = mapped_column(String(64), nullable=True)
    desired_version: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
    desired_changed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    confirmed_fingerprint: Mapped[str | None] = mapped_column(String(64), nullable=True)
    confirmed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    confirmation_level: Mapped[str] = mapped_column(String(32), nullable=False, default="NONE", server_default="NONE")
    display_sync_state: Mapped[str] = mapped_column(String(16), nullable=False, default="UNKNOWN", server_default="UNKNOWN")

    last_error: Mapped[str] = mapped_column(String(500), nullable=True)

    # Otisk obchodního ROZHODNUTÍ o renderu (render_service.build_render_fingerprint: produkt, cena,
    # kampaň, verze šablony, pozadí) u poslední PŘIJATÉ aktualizace. Není to otisk obsahu ani
    # potvrzení — název produktu či EAN v něm nejsou. Slouží jen kampaňové reconciliaci
    # ("je potřeba nový job?"); o synchronizaci displeje nerozhoduje.
    applied_fingerprint: Mapped[str] = mapped_column(String(64), nullable=True)
    applied_promo: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)

    # PERF-3-FIX-02B: persistentní delivery backoff (viz esl_update_service.register_delivery_exhausted).
    # Počet po sobě jdoucích VYČERPANÝCH doručení (FAILED po max_attempts) a čas, do kdy automatické
    # reconciliace (kampaně, promoce, poll recovery) pro zařízení nezakládají NOVÉ aktualizace.
    # 0 / NULL = žádný backoff (výchozí stav i po migraci).
    delivery_failures: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
    delivery_retry_after: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=True)
    # Příčina posledního vyčerpaného doručení (adaptérový error_code, např. DEVICE_OFFLINE / UPDATE_REJECTED).
    # DEVICE_OFFLINE backoff se ruší, jakmile poll readback ukáže zařízení znovu dosažitelné (OFFLINE -> ONLINE
    # i mezi dvěma polly); trvalé odmítnutí (dosažitelné zařízení) se readbackem nezruší.
    delivery_backoff_reason: Mapped[str] = mapped_column(String(32), nullable=True)

    # 8A-2B-1: základ hardware domény (viz app/models/hardware.py). Vše nullable a zatím NEPOUŽITÉ —
    # stávající zařízení jedou dál přes adapter_type; backfill na connection/gateway přijde v 2B-3.
    # Bez inline ForeignKey: jediným zdrojem integrity jsou composite FK v __table_args__.
    provider_connection_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    gateway_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    last_seen_gateway_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    device_model_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("esl_device_models.id", name="fk_esl_devices_device_model"), nullable=True,
    )
    external_device_id: Mapped[str | None] = mapped_column(String(255), nullable=True)
    capability_overrides: Mapped[dict | None] = mapped_column(JSONB, nullable=True)
    # 8A-2B-6: administrativní stav vůči hardware. Běžné SET_DISPLAY dostává jen ACTIVE. Výchozí hodnota
    # ACTIVE drží chování zařízení založených mimo registraci (seedy, importy); registrace přes API
    # zakládá zařízení výslovně jako PROVISIONING spolu s trvalou PROVISION operací.
    lifecycle_status: Mapped[str] = mapped_column(String(24), nullable=False, default="ACTIVE", server_default="ACTIVE")
    retired_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    replaced_by_device_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    # 8A-2B-11B: výjimky zákonných náležitostí aktuálního desired obsahu (bitová maska, app/services/price_compliance.py
    # ISSUE_*). Zapisuje ji příprava obsahu spolu s desired otiskem; 0 = bez výjimky nebo náležitosti vypnuté.
    price_compliance_issues: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=0, server_default="0")


class ESLTemplate(UUIDPKMixin, TenantScopedMixin, TimestampMixin, Base):
    __tablename__ = "esl_templates"
    __table_args__ = (
        # Umožňuje composite FK z promotion_campaigns(template_id, tenant_id) —
        # id samo je už PK/unique, ale Postgres composite FK potřebuje unique
        # constraint přesně na referencovanou dvojici sloupců (PROMO-3A1 bod 6).
        UniqueConstraint("id", "tenant_id", name="uq_esl_templates_id_tenant_id"),
        CheckConstraint("role IN ('BASIC', 'PROMO', 'CUSTOM')", name="ck_esl_templates_role"),
        # Nejvýš jedna AKTIVNÍ BASIC šablona na tenant — PROMO i CUSTOM mohou být
        # libovolně mnoho (PROMO-3A1 bod 4). Částečný unique index, ne obyčejný
        # UniqueConstraint, protože podmínka platí jen pro role='BASIC' AND is_active.
        Index(
            "uq_esl_templates_one_active_basic_per_tenant", "tenant_id", unique=True,
            postgresql_where=text("role = 'BASIC' AND is_active = true"),
        ),
    )

    name: Mapped[str] = mapped_column(String(255), nullable=False)
    display_width: Mapped[int] = mapped_column(Integer, nullable=False, default=296)
    display_height: Mapped[int] = mapped_column(Integer, nullable=False, default=128)
    is_active: Mapped[bool] = mapped_column(Boolean, default=True)
    role: Mapped[str] = mapped_column(String(20), nullable=False, default=TemplateRole.CUSTOM.value)


class ESLTemplateVersion(UUIDPKMixin, TenantScopedMixin, TimestampMixin, Base):
    """
    Verzovaná definice šablony. `elements` je JSON pole elementů popsaných v bodu 13:
    [{type, x, y, width, height, font, size, alignment, data_binding, visibility_condition}, ...]
    """

    __tablename__ = "esl_template_versions"

    template_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("esl_templates.id"), nullable=False, index=True)
    version: Mapped[int] = mapped_column(Integer, nullable=False)
    elements: Mapped[list] = mapped_column(JSONB, default=list)
    is_published: Mapped[bool] = mapped_column(Boolean, default=False)


class ESLAssignment(UUIDPKMixin, TenantScopedMixin, TimestampMixin, Base):
    __tablename__ = "esl_assignments"

    esl_device_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("esl_devices.id"), nullable=False)
    product_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("products.id"), nullable=False)
    template_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("esl_templates.id"), nullable=True)
    unassigned_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=True)


class ESLRender(UUIDPKMixin, TenantScopedMixin, TimestampMixin, Base):
    """Výsledná vyrenderovaná bitmapa pro dané zařízení + kontext, ze kterého vznikla."""

    __tablename__ = "esl_renders"
    __table_args__ = (
        Index("ix_esl_renders_canonical_artifact", "canonical_artifact_id",
              postgresql_where=text("canonical_artifact_id IS NOT NULL")),
    )

    esl_device_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("esl_devices.id"), nullable=False, index=True)
    template_version_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("esl_template_versions.id"), nullable=False)
    product_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("products.id"), nullable=False)
    image_format: Mapped[str] = mapped_column(String(10), default="PNG")
    # 8A-2B-10: LEGACY. Nové řádky obraz neukládají (je v rendered_artifacts, viz canonical_artifact_id);
    # historické řádky zůstávají čitelné a operace založené před 2B-10 z nich dál odesílají.
    image_base64: Mapped[str] = mapped_column(Text, nullable=True)
    rendered_data: Mapped[dict] = mapped_column(JSONB, default=dict)  # snapshot dat použitých k renderu
    canonical_artifact_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("rendered_artifacts.id", name="fk_esl_renders_canonical_artifact", ondelete="SET NULL"),
        nullable=True,
    )


class ESLUpdateJob(UUIDPKMixin, TenantScopedMixin, TimestampMixin, Base):
    __tablename__ = "esl_update_jobs"

    status: Mapped[JobStatus] = mapped_column(Enum(JobStatus), default=JobStatus.QUEUED)
    requested_by: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("users.id"), nullable=True)
    requested_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    completed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=True)
    reason: Mapped[str] = mapped_column(String(100), default="MANUAL")  # co job vyvolalo


class ESLUpdateJobItem(UUIDPKMixin, TenantScopedMixin, TimestampMixin, Base):
    __tablename__ = "esl_update_job_items"
    __table_args__ = (
        # PERF-2A (migrace d1e2f3a4b5c6): device-scoped historie (_is_repeated_config_error:
        # ORDER BY updated_at DESC LIMIT 1) + FK esl_device_id.
        Index("ix_esl_update_job_items_device_updated_at", "esl_device_id", "updated_at"),
        # PERF-2A: jen actionable položky — has_pending_update_job a stale-retry sweeper.
        Index(
            "ix_esl_update_job_items_actionable", "esl_device_id",
            postgresql_where=text("status IN ('QUEUED', 'PROCESSING', 'RETRYING')"),
        ),
        # 8A-2B-6 (migrace d7e8f9a0b1c2): položka -> fyzická operace téhož tenantu. Částečný index
        # slouží promítnutí výsledku operace do položek, které na ni čekají.
        ForeignKeyConstraint(
            ["hardware_operation_id", "tenant_id"], ["hardware_operations.id", "hardware_operations.tenant_id"],
            name="fk_esl_update_job_items_hardware_operation_tenant",
        ),
        Index(
            "ix_esl_update_job_items_hardware_operation_id", "hardware_operation_id",
            postgresql_where=text("hardware_operation_id IS NOT NULL"),
        ),
        # 8A-SCALE-1F: sweep ztracených částí dávky — jen QUEUED položky, které worker převzal (a přestal obnovovat).
        Index(
            "ix_esl_update_job_items_claimed_until", "claimed_until",
            postgresql_where=text("status = 'QUEUED' AND claimed_until IS NOT NULL"),
        ),
    )

    job_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("esl_update_jobs.id"), nullable=False, index=True)
    esl_device_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("esl_devices.id"), nullable=False)
    render_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("esl_renders.id"), nullable=True)
    status: Mapped[JobStatus] = mapped_column(Enum(JobStatus), default=JobStatus.QUEUED)
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    max_attempts: Mapped[int] = mapped_column(Integer, default=3)
    last_error: Mapped[str] = mapped_column(String(500), nullable=True)
    completed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=True)

    # PROMO-2.1: kdy je naplánovaný automatický retry přes Celery (`apply_async(countdown=...)`).
    # Jediné DB-backed místo pravdy o "je tento RETRYING item ještě legitimně čekající,
    # nebo se ztratila jeho retry zpráva" — Celery/Redis samo o sobě žádný takový záznam
    # nedrží (viz esl_update_service.py::recover_stale_retrying_items). NULL u SUCCESS/FAILED
    # (žádný další retry naplánovaný) i u starých řádků z doby před touto migrací (viz
    # backward-compatible fallback na `updated_at` v canonickém "pending" filtru).
    next_retry_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=True)

    # 8A-2B-6: fyzická operace, která pro tuto položku doručuje aktuální obsah displeje. Víc položek
    # (i z různých jobů) smí sdílet JEDNU operaci. Jakmile je odkaz nastaven, fyzická opakování řídí
    # výhradně operace; status / last_error / next_retry_at položky jsou jen její projekce
    # (viz esl_update_service.project_operation_to_items). NULL = položka z doby před 2B-6 nebo
    # položka, která skončila dřív, než operace vznikla (chyba konfigurace renderu).
    hardware_operation_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)

    # 8A-SCALE-1F: do kdy drží QUEUED položku worker, který právě zpracovává její část dávky (obnovuje ho po dobu
    # zpracování). NULL = nikdo ji nepřevzal (zpráva čeká ve frontě, nebo se ztratila). Vypršelé převzetí = worker
    # spadl uprostřed části; položku znovu rozešle redispatch_stale_queued_items.
    claimed_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
