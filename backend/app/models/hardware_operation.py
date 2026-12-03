"""
8A-2B-6: trvalá fyzická exekuce (slovník a politika: app/hardware/operations.py).

- `HardwareOperation` — AKTUÁLNÍ stav jedné fyzické operace nad jedním zařízením. Vzniká a commituje se
  PŘED jakýmkoliv I/O adaptéru; Celery nese jen její ID.
- `HardwareOperationAttempt` — důkaz o JEDNOM fyzickém kroku (odeslání / dotaz). Řádek vznikne při
  převzetí lease a jeho výsledek doplní právě jednou executor, který krok provedl; dokončený řádek se
  už nemění a nic se nemaže. Nedokončený řádek (finished_at NULL) = executor výsledek nezapsal.

Tenant integrita je v DB (composite FK na `UNIQUE(id, tenant_id[, store_id])`, vzor 8A-2B-1): operace
tenantu A nemůže odkazovat zařízení, gateway ani connection tenantu B a gateway musí patřit prodejně
operace. Shodu prodejny operace s prodejnou zařízení drží služba (operace přebírá kontext ze zařízení
při vzniku) — zařízení se smí přesunout a historie operací má zůstat tam, kde vznikla.

Výčty jsou varchar + CHECK (žádný nativní enum): nový druh operace nesmí vyžadovat ALTER TYPE.
"""
import uuid
from datetime import datetime

from sqlalchemy import (
    CheckConstraint, DateTime, Float, ForeignKey, ForeignKeyConstraint, Index, Integer, SmallInteger, String,
    UniqueConstraint, func, text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.db.session import Base
from app.hardware.dispatch import DEFAULT_PRIORITY, PRIORITIES
from app.hardware.display_state import CONFIRMATION_LEVELS
from app.hardware.operations import (
    ATTEMPT_KINDS, FAILURE_CLASSES, HARDWARE_OPERATION_KINDS, OPEN_STATUSES, OPERATION_STATUSES, OUTCOME_CLASSES,
    SEMANTICS_CLASSES, STATE_KINDS, TERMINAL_STATUSES, WAITING_STATUSES,
)
from app.models.mixins import TimestampMixin, UUIDPKMixin


def _in(column: str, values: tuple[str, ...]) -> str:
    return f"{column} IN ({', '.join(repr(v) for v in values)})"


# 8A-SCALE-2F: druh dalšího kroku operace — ověření (dotaz na stav) vs. odeslání. Tentýž výraz je ve sloupci indexu
# ix_hardware_operations_dispatch a v kandidátním dotazu dispatcheru (shodu textu výrazu drží test plánu).
VERIFY_STEP_SQL = "({a}status IN ('VERIFY_REQUIRED', 'ACCEPTED') OR {a}kind = 'VERIFY')"
VERIFY_STEP = VERIFY_STEP_SQL.format(a="")


class HardwareOperation(UUIDPKMixin, TimestampMixin, Base):
    __tablename__ = "hardware_operations"
    __table_args__ = (
        # Cíl tenant-aware composite FK (pokusy, esl_update_job_items).
        UniqueConstraint("id", "tenant_id", name="uq_hardware_operations_id_tenant_id"),
        ForeignKeyConstraint(
            ["device_id", "tenant_id"], ["esl_devices.id", "esl_devices.tenant_id"],
            name="fk_hardware_operations_device_tenant",
        ),
        ForeignKeyConstraint(
            ["store_id", "tenant_id"], ["stores.id", "stores.tenant_id"], name="fk_hardware_operations_store_tenant",
        ),
        ForeignKeyConstraint(
            ["provider_connection_id", "tenant_id"],
            ["esl_provider_connections.id", "esl_provider_connections.tenant_id"],
            name="fk_hardware_operations_provider_connection_tenant",
        ),
        ForeignKeyConstraint(
            ["gateway_id", "tenant_id", "store_id"], ["gateways.id", "gateways.tenant_id", "gateways.store_id"],
            name="fk_hardware_operations_gateway_tenant_store",
        ),
        CheckConstraint("gateway_id IS NULL OR store_id IS NOT NULL", name="ck_hardware_operations_gateway_requires_store"),
        CheckConstraint(_in("kind", HARDWARE_OPERATION_KINDS), name="ck_hardware_operations_kind"),
        CheckConstraint(_in("semantics_class", SEMANTICS_CLASSES), name="ck_hardware_operations_semantics_class"),
        CheckConstraint(
            f"({_in('kind', STATE_KINDS)}) = (semantics_class = 'STATE')", name="ck_hardware_operations_kind_semantics",
        ),
        CheckConstraint(_in("status", OPERATION_STATUSES), name="ck_hardware_operations_status"),
        CheckConstraint(
            f"failure_class IS NULL OR {_in('failure_class', FAILURE_CLASSES)}", name="ck_hardware_operations_failure_class",
        ),
        CheckConstraint(
            f"required_confirmation_level IS NULL OR {_in('required_confirmation_level', CONFIRMATION_LEVELS)}",
            name="ck_hardware_operations_required_confirmation_level",
        ),
        CheckConstraint(
            _in("reached_confirmation_level", CONFIRMATION_LEVELS), name="ck_hardware_operations_reached_confirmation_level",
        ),
        CheckConstraint(
            "generation >= 1 AND attempt_count >= 0 AND verify_count >= 0 AND attempt_seq >= 0 AND max_attempts >= 1",
            name="ck_hardware_operations_counters",
        ),
        # Lease je buď celý, nebo žádný; víc se nevynucuje, aby recovery mohla lease kdykoliv převzít.
        CheckConstraint(
            "(lease_token IS NULL) = (lease_expires_at IS NULL)", name="ck_hardware_operations_lease_complete",
        ),
        CheckConstraint(
            f"({_in('status', TERMINAL_STATUSES)}) = (finished_at IS NOT NULL)",
            name="ck_hardware_operations_terminal_finished",
        ),
        CheckConstraint(
            "kind <> 'SET_DISPLAY' OR (desired_version IS NOT NULL AND desired_fingerprint IS NOT NULL)",
            name="ck_hardware_operations_set_display_target",
        ),
        # Nejvýš JEDNA otevřená SET_DISPLAY operace na zařízení — novější desired obsah ji přepíše,
        # nevzniká fronta starých cílů. Poslední pojistka proti souběhu dvou workerů.
        Index(
            "uq_hardware_operations_open_set_display", "device_id", unique=True,
            postgresql_where=text(f"kind = 'SET_DISPLAY' AND {_in('status', OPEN_STATUSES)}"),
        ),
        # Recovery sweep: čekající operace podle termínu a propadlé lease. Oba indexy jsou částečné —
        # obsahují jen otevřené operace, ne historii.
        Index(
            "ix_hardware_operations_due", "next_attempt_at",
            postgresql_where=text(f"next_attempt_at IS NOT NULL AND {_in('status', WAITING_STATUSES)}"),
        ),
        Index(
            "ix_hardware_operations_lease_expires_at", "lease_expires_at",
            postgresql_where=text("lease_expires_at IS NOT NULL"),
        ),
        # 8A-2B-7 — kandidátní dotaz dispatcheru. "Řada" (lane) = gateway, bez ní prodejna, bez ní tenant:
        # dispatcher z indexu přečte jen HLAVU každé řady a třídy priority (skip-scan) a pak pro vybrané
        # řady pár nejdéle čekajících operací. Velikost fronty jedné prodejny proto cenu ticku neurčuje.
        # Částečný: jen čekající operace s termínem (zaparkované a rozpracované v něm nejsou).
        # 8A-SCALE-2F (ADR 8A-SCALE-2F/2): + druh kroku (ověření / odeslání) — kandidátní dotaz sonduje obě podřady
        # řady zvlášť; bez druhu v indexu prošla sonda ověření všechny splatné operace řady (cena rostla s frontou).
        Index(
            "ix_hardware_operations_dispatch", text("COALESCE(gateway_id, store_id, tenant_id)"), "priority",
            text(VERIFY_STEP), "next_attempt_at",
            postgresql_where=text(f"next_attempt_at IS NOT NULL AND {_in('status', WAITING_STATUSES)}"),
        ),
        # 8A-SCALE-1F — FÉROVÝ výběr dispatcheru: skupina rozpočtu (provider connection, bez ní tenant) ->
        # prodejna (bez ní tenant) -> řada. Dispatcher z něj přečte prodejny s čekající prací v pořadí rotace ZA
        # kurzor a jejich řady (skip-scan: jen tolik dvojic, kolik je volných slotů); kandidáty vybraných řad pak
        # čte ix_hardware_operations_dispatch. Cena výběru proto neroste s počtem čekajících operací ani prodejen.
        Index(
            "ix_hardware_operations_fair", text("COALESCE(provider_connection_id, tenant_id)"),
            text("COALESCE(store_id, tenant_id)"), text("COALESCE(gateway_id, store_id, tenant_id)"), "priority",
            postgresql_where=text(f"next_attempt_at IS NOT NULL AND {_in('status', WAITING_STATUSES)}"),
        ),
        # Operace zaparkované za otevřeným circuitem (bez termínu): výběr zkušební operace a ohraničené
        # uvolňování po zavření circuitu jdou po rozsahu (provider [, prodejna [, gateway]]).
        Index(
            "ix_hardware_operations_parked", "provider_connection_id", "store_id", "gateway_id", "priority", "created_at",
            postgresql_where=text("status = 'WAITING_CONNECTIVITY' AND next_attempt_at IS NULL"),
        ),
        CheckConstraint(f"priority IN ({', '.join(str(p) for p in PRIORITIES)})", name="ck_hardware_operations_priority"),
        # 8A-2B-8: včasná expirace čekající operace s termínem (i zaparkované za OPEN circuitem) a okno
        # selhání pro incident DEVICE_FAILURE_SURGE.
        Index(
            "ix_hardware_operations_deadline", "deadline_at",
            postgresql_where=text("deadline_at IS NOT NULL AND status IN ('QUEUED', 'RETRY_WAIT', 'WAITING_CONNECTIVITY')"),
        ),
        Index("ix_hardware_operations_failed_finished", "finished_at", postgresql_where=text("status = 'FAILED'")),
        Index("ix_hardware_operations_device_created_at", "device_id", "created_at"),
        # 8A-2B-10: GC artefaktů a ON DELETE SET NULL (jen operace s artefaktem).
        Index("ix_hardware_operations_wire_artifact", "wire_artifact_id",
              postgresql_where=text("wire_artifact_id IS NOT NULL")),
        Index("ix_hardware_operations_canonical_artifact", "canonical_artifact_id",
              postgresql_where=text("canonical_artifact_id IS NOT NULL")),
        Index("ix_hardware_operations_tenant_created_at", "tenant_id", "created_at"),
        # 8A-SCALE-2F (ADR 8A-SCALE-2F/1): čítač „zařízení v backoffu“ souhrnu prodejen a filtr seznamu ESL — korelovaná
        # sonda na zařízení (index obsahuje jen operace čekající na další pokus, ne historii). Predikát je výraz
        # `(status::text || '')`, ze kterého neplyne predikát _fair / _dispatch / _due: planner nemůže při zastaralých
        # statistikách zvolit celý _fair s device_id jen ve Filter (migrace f2a3b4c5d6e8). Musí se shodovat
        # s `store_summary_service.in_backoff`.
        Index("ix_hardware_operations_backoff_device", "device_id",
              postgresql_where=text("(status::text || '') = 'RETRY_WAIT' AND next_attempt_at IS NOT NULL")),
    )

    # Bez TenantScopedMixin: ten by přidal samostatný index (tenant_id); čtení jde přes (tenant_id, created_at).
    tenant_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("tenants.id"), nullable=False)
    store_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    provider_connection_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    gateway_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    device_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)

    kind: Mapped[str] = mapped_column(String(32), nullable=False)
    semantics_class: Mapped[str] = mapped_column(String(16), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="QUEUED")
    # 8A-2B-7: třída priority pro dispatcher (menší = dřív) — určuje ji app/hardware/dispatch.py::priority_for.
    priority: Mapped[int] = mapped_column(
        SmallInteger, nullable=False, default=DEFAULT_PRIORITY, server_default=str(DEFAULT_PRIORITY),
    )

    # Cíl operace. `generation` se zvedne při každém sloučení na novější cíl (jen STATE operace);
    # executor podle ní pozná, že výsledek patří staršímu cíli.
    generation: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1")
    desired_version: Mapped[int | None] = mapped_column(Integer, nullable=True)
    desired_fingerprint: Mapped[str | None] = mapped_column(String(64), nullable=True)
    # Přechodný odkaz na payload (do 2B-10): uložený kanonický render přesně pro desired_fingerprint.
    render_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("esl_renders.id", name="fk_hardware_operations_render"), nullable=True,
    )
    # 8A-2B-10: payload operace = deduplikované artefakty render pipeline (rendered_artifacts). `wire` je
    # přesně to, co se odešle; `canonical` nese otisk obsahu (= desired_fingerprint) a slouží náhledu.
    # ON DELETE SET NULL: GC smí smazat jen artefakty, které už žádná živá operace nepotřebuje.
    wire_artifact_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("rendered_artifacts.id", name="fk_hardware_operations_wire_artifact", ondelete="SET NULL"),
        nullable=True,
    )
    canonical_artifact_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("rendered_artifacts.id", name="fk_hardware_operations_canonical_artifact", ondelete="SET NULL"),
        nullable=True,
    )
    # Netajné skalární parametry (korelace s obchodním rozhodnutím). Nikdy obsah ani přihlašovací údaje.
    parameters: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb"))
    idempotency_key: Mapped[str] = mapped_column(String(80), nullable=False)
    provider_operation_id: Mapped[str | None] = mapped_column(String(255), nullable=True)

    required_confirmation_level: Mapped[str | None] = mapped_column(String(32), nullable=True)
    reached_confirmation_level: Mapped[str] = mapped_column(String(32), nullable=False, default="NONE", server_default="NONE")

    failure_class: Mapped[str | None] = mapped_column(String(32), nullable=True)
    failure_code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    failure_message: Mapped[str | None] = mapped_column(String(500), nullable=True)

    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
    verify_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
    # Pořadové číslo posledního založeného pokusu — přiděluje se pod řádkovým zámkem operace.
    attempt_seq: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
    max_attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=3, server_default="3")
    next_attempt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    deadline_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    lease_token: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    lease_owner: Mapped[str | None] = mapped_column(String(128), nullable=True)
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    created_by: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", name="fk_hardware_operations_created_by"), nullable=True,
    )
    submitted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    accepted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    confirmed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class HardwareOperationAttempt(UUIDPKMixin, Base):
    __tablename__ = "hardware_operation_attempts"
    __table_args__ = (
        UniqueConstraint("operation_id", "attempt_number", name="uq_hardware_operation_attempts_operation_number"),
        ForeignKeyConstraint(
            ["operation_id", "tenant_id"], ["hardware_operations.id", "hardware_operations.tenant_id"],
            name="fk_hardware_operation_attempts_operation_tenant",
        ),
        ForeignKeyConstraint(
            ["provider_connection_id", "tenant_id"],
            ["esl_provider_connections.id", "esl_provider_connections.tenant_id"],
            name="fk_hardware_operation_attempts_provider_connection_tenant",
        ),
        ForeignKeyConstraint(
            ["gateway_id", "tenant_id", "store_id"], ["gateways.id", "gateways.tenant_id", "gateways.store_id"],
            name="fk_hardware_operation_attempts_gateway_tenant_store",
        ),
        CheckConstraint(
            "gateway_id IS NULL OR store_id IS NOT NULL", name="ck_hardware_operation_attempts_gateway_requires_store",
        ),
        CheckConstraint("attempt_number >= 1", name="ck_hardware_operation_attempts_number_positive"),
        # 8A-SCALE-1F: jen NEDOKONČENÉ pokusy — sweep pokusů mrtvých executorů (LOST_EXECUTOR) nečte historii.
        Index("ix_hardware_operation_attempts_open", "started_at", postgresql_where=text("finished_at IS NULL")),
        CheckConstraint(_in("attempt_kind", ATTEMPT_KINDS), name="ck_hardware_operation_attempts_kind"),
        CheckConstraint(
            f"outcome_class IS NULL OR {_in('outcome_class', OUTCOME_CLASSES)}",
            name="ck_hardware_operation_attempts_outcome_class",
        ),
        CheckConstraint(
            _in("confirmation_level", CONFIRMATION_LEVELS), name="ck_hardware_operation_attempts_confirmation_level",
        ),
        CheckConstraint(
            f"failure_class IS NULL OR {_in('failure_class', FAILURE_CLASSES)}",
            name="ck_hardware_operation_attempts_failure_class",
        ),
    )

    tenant_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("tenants.id"), nullable=False)
    operation_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    attempt_number: Mapped[int] = mapped_column(Integer, nullable=False)
    attempt_kind: Mapped[str] = mapped_column(String(16), nullable=False)
    lease_token: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)

    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    # Zapsáno a COMMITNUTO těsně před voláním adaptéru. NULL = k odeslání nedošlo.
    send_boundary_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    outcome_class: Mapped[str | None] = mapped_column(String(32), nullable=True)
    confirmation_level: Mapped[str] = mapped_column(String(32), nullable=False, default="NONE", server_default="NONE")
    provider_operation_id: Mapped[str | None] = mapped_column(String(255), nullable=True)
    failure_class: Mapped[str | None] = mapped_column(String(32), nullable=True)
    error_code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    safe_message: Mapped[str | None] = mapped_column(String(500), nullable=True)
    retry_after: Mapped[float | None] = mapped_column(Float, nullable=True)  # sekundy

    # Snímek cíle a trasy v okamžiku pokusu (operace se může sloučit na novější cíl, gateway vyměnit).
    generation: Mapped[int] = mapped_column(Integer, nullable=False)
    desired_version: Mapped[int | None] = mapped_column(Integer, nullable=True)
    desired_fingerprint: Mapped[str | None] = mapped_column(String(64), nullable=True)
    adapter_key: Mapped[str | None] = mapped_column(String(50), nullable=True)
    provider_connection_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    store_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    gateway_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    # Netajná FYZICKÁ identita gateway: logický řádek gateway může později představovat jiný kus.
    gateway_serial_number: Mapped[str | None] = mapped_column(String(100), nullable=True)
    gateway_external_id: Mapped[str | None] = mapped_column(String(255), nullable=True)
    gateway_firmware_version: Mapped[str | None] = mapped_column(String(50), nullable=True)

    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
