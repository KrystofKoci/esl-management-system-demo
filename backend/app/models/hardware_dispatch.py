"""
8A-2B-7: trvalý stav circuit breakeru a dispatcheru (politika: app/hardware/dispatch.py).

- `HardwareCircuit` — stav circuit breakeru JEDNOHO rozsahu konektivity (provider connection, prodejna
  za danou connection, gateway). Řádek vzniká až prvním selháním / omezením rozsahu; rozsah bez řádku je
  CLOSED. PostgreSQL je jediná pravda — Redis o circuitech neví nic, jeho restart stav nezmění.
  `esl_provider_connections.circuit_*` zůstávají jako přehled pro správu: zapisují se při ZMĚNĚ stavu
  circuitu connection (hardware_circuit_service), rozhoduje se podle této tabulky.
- `HardwareDispatcherState` — jediný řádek: kurzor round-robinu přes prodejny, aby férovost přežila
  restart a nezávisela na tom, který worker tick provedl.

Výčty jsou varchar + CHECK (žádný nativní enum).
"""
import uuid
from datetime import datetime

from sqlalchemy import (
    Boolean, CheckConstraint, DateTime, Float, ForeignKey, ForeignKeyConstraint, Index, Integer, SmallInteger, String,
    UniqueConstraint, func, text,
)
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.db.session import Base
from app.hardware.dispatch import CIRCUIT_SCOPES, CIRCUIT_STATES
from app.models.mixins import TimestampMixin, UUIDPKMixin


def _in(column: str, values: tuple[str, ...]) -> str:
    return f"{column} IN ({', '.join(repr(v) for v in values)})"


# Fragmenty s OR jsou VŽDY v závorkách: `text()` se při skládání s další podmínkou (`.filter(text(...), x == y)`)
# neuzávorkuje a AND má přednost před OR — bez závorek by filtr skupiny / tenantu / trasy platil jen pro poslední
# člen OR (8A-SCALE-2F, tests/test_circuit_attention_scope.py).
# Circuity, které právě něco omezují — jen ty čte dispatcher každý tick (částečný index).
CIRCUIT_ATTENTION = "(state <> 'CLOSED' OR release_pending OR throttled_until IS NOT NULL OR ramp_until IS NOT NULL)"
# 8A-SCALE-1F: circuit, do kterého musí ÚSPĚŠNÝ fyzický krok zapsat (zavřít zkoušku / vynulovat okno selhání).
# CLOSED circuit, který jen nabíhá nebo uvolňuje zaparkovanou práci a nemá žádné selhání, úspěch nemění — proto se
# kvůli němu řádek circuitu nezamyká (při dohánění by se na něm jinak serializovaly všechny finalizace rozsahu).
CIRCUIT_SUCCESS_WRITES = "(state <> 'CLOSED' OR failure_count > 0)"


class HardwareCircuit(UUIDPKMixin, TimestampMixin, Base):
    __tablename__ = "hardware_circuits"
    __table_args__ = (
        UniqueConstraint("scope_key", name="uq_hardware_circuits_scope_key"),
        ForeignKeyConstraint(
            ["provider_connection_id", "tenant_id"],
            ["esl_provider_connections.id", "esl_provider_connections.tenant_id"],
            name="fk_hardware_circuits_provider_connection_tenant", ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["store_id", "tenant_id"], ["stores.id", "stores.tenant_id"], name="fk_hardware_circuits_store_tenant",
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["gateway_id", "tenant_id", "store_id"], ["gateways.id", "gateways.tenant_id", "gateways.store_id"],
            name="fk_hardware_circuits_gateway_tenant_store", ondelete="CASCADE",
        ),
        CheckConstraint(_in("scope_type", CIRCUIT_SCOPES), name="ck_hardware_circuits_scope_type"),
        CheckConstraint(_in("state", CIRCUIT_STATES), name="ck_hardware_circuits_state"),
        # Tvar rozsahu: connection nemá prodejnu ani gateway, prodejna nemá gateway, gateway má obojí.
        CheckConstraint(
            "(scope_type = 'PROVIDER_CONNECTION' AND store_id IS NULL AND gateway_id IS NULL) OR "
            "(scope_type = 'STORE' AND store_id IS NOT NULL AND gateway_id IS NULL) OR "
            "(scope_type = 'GATEWAY' AND store_id IS NOT NULL AND gateway_id IS NOT NULL)",
            name="ck_hardware_circuits_scope_shape",
        ),
        CheckConstraint(
            "failure_count >= 0 AND open_count >= 0 AND throttle_level >= 0", name="ck_hardware_circuits_counters",
        ),
        # OPEN má vždy termín první zkoušky — circuit nikdy nezůstane otevřený "navždy".
        CheckConstraint("state <> 'OPEN' OR open_until IS NOT NULL", name="ck_hardware_circuits_open_until"),
        Index("ix_hardware_circuits_attention", "state", postgresql_where=text(CIRCUIT_ATTENTION)),
    )

    tenant_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("tenants.id"), nullable=False)
    scope_type: Mapped[str] = mapped_column(String(24), nullable=False)
    scope_key: Mapped[str] = mapped_column(String(120), nullable=False)
    provider_connection_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    store_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    gateway_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)

    state: Mapped[str] = mapped_column(String(16), nullable=False, default="CLOSED", server_default="CLOSED")
    reason: Mapped[str | None] = mapped_column(String(255), nullable=True)

    # Okno selhání (jen CLOSED): začíná prvním selháním, po `window_seconds` se zahazuje.
    failure_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
    window_started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    opened_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    open_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    # Počet otevření v řadě (backoff); nuluje ho úspěšná zkouška.
    open_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")

    # HALF_OPEN: zkušební operace a lhůta, do které se má ozvat.
    probe_operation_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    probe_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    # Po zavření: řízený náběh rozpočtu a ohraničené uvolňování zaparkovaných operací.
    closed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    ramp_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    release_pending: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    # 8A-SCALE-1F: NÁBĚH uvolňování zaparkovaných operací (jen CLOSED + release_pending). ramp_rate = kolik operací
    # za sekundu se právě smí uvolnit (NULL = náběh neběží); každý krok bez chyb ho zdvojnásobí, chybovost nad
    # prahem ho sníží na polovinu. ramp_released / ramp_failures se počítají od posledního kroku (ramp_step_at).
    ramp_rate: Mapped[float | None] = mapped_column(Float, nullable=True)
    ramp_step_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    ramp_released_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    ramp_released: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
    ramp_failures: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
    # 8A-2B-8: circuit otevřený odmítnutím přihlašovacích údajů se zkouší READ-ONLY dotazem (health probe /
    # readback), nikdy reálnou operací — zkouška nesmí obětovat práci operátora.
    probe_readonly: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))

    # RATE_LIMITED (jen rozsah connection): do `throttled_until` nic, potom rozpočet / 2^úroveň.
    throttled_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    throttle_level: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=0, server_default="0")

    last_failure_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_failure_code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    last_success_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class HardwareDispatcherState(Base):
    __tablename__ = "hardware_dispatcher_state"
    __table_args__ = (CheckConstraint("id = 1", name="ck_hardware_dispatcher_state_singleton"),)

    id: Mapped[int] = mapped_column(SmallInteger, primary_key=True, default=1)
    # Do 8A-SCALE-1F globální kurzor rotace prodejen; od 1F je kurzor na skupinu rozpočtu (HardwareDispatchCursor)
    # a tento sloupec se už nečte ani nezapisuje (zůstává kvůli downgrade).
    store_cursor: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    last_tick_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class HardwareDispatchCursor(Base):
    """
    8A-SCALE-1F: kurzor round-robinu přes prodejny JEDNÉ skupiny rozpočtu (provider connection; operace bez
    connection sdílí skupinu tenantu). Prodejna, která v posledním výběru dostala slot jako poslední v PRVNÍM kole —
    další výběr (tick i doplnění, kterýkoli worker) začíná za ní. Trvalý: férovost přežije restart i souběh workerů.
    """
    __tablename__ = "hardware_dispatch_cursors"

    group_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    store_cursor: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
