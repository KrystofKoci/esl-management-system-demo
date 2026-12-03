"""
8A-2B-9: persisted projekce provozního stavu prodejny (master specifikace §25).

`StoreOperationalSummary` — JEDEN řádek na prodejnu (`tenant_id`, `store_id` unikátní). Dashboard, seznam prodejen
a detail prodejny čtou výhradně tyto řádky; nad `esl_devices` ani `hardware_operations` se v request path nepočítá.
Řádky přepisuje jen periodický přepočet (`app/services/store_summary_service.py`), definice každého čítače je tam.

Je to METRIKA, ne událost ani audit (§26): žádná historie, žádný SystemEvent, žádný AuditLog. Smazáním řádků se
nic neztratí — další přepočet je založí znovu.

Řádek se `store_id IS NULL` nese zařízení tenantu BEZ prodejny (nejvýš jeden na tenant, vzniká jen když taková
zařízení existují). V seznamu prodejen se nezobrazuje; do přehledu ho dostávají jen tenant-wide role — stejně jako
dosavadní KPI karty počítaly zařízení bez prodejny jen jim.
"""
import uuid
from datetime import datetime

from sqlalchemy import CheckConstraint, DateTime, ForeignKey, ForeignKeyConstraint, Index, Integer, String, text
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.db.session import Base

# Čítače zařízení (definice: store_summary_service.device_counters) a ostatní celočíselné sloupce.
DEVICE_COUNTERS = (
    "device_total", "device_in_sync", "device_pending", "device_unconfirmed", "device_drift", "device_failed",
    "device_backoff", "device_unreachable", "device_low_battery", "device_offline", "device_online", "device_error",
    "device_out_of_sync", "device_pending_update",
    # 8A-2B-11B: výjimky zákonných náležitostí cenovky.
    "device_reference_missing", "device_unit_price_missing", "device_produce_info_missing",
    # 8A-2B-11BP: cenovka příliš malá pro čitelné zákonné údaje.
    "device_label_too_small_discount", "device_label_too_small_required",
)
GATEWAY_COUNTERS = ("gateways_total", "gateways_online", "gateways_degraded", "gateways_offline")
OTHER_COUNTERS = ("open_incidents", "waiting_connectivity_ops", "price_mismatch_count", "shelf_pos_mismatch_count")
COUNTERS = DEVICE_COUNTERS + GATEWAY_COUNTERS + OTHER_COUNTERS


def _counter() -> Mapped[int]:
    return mapped_column(Integer, nullable=False, default=0, server_default="0")


class StoreOperationalSummary(Base):
    __tablename__ = "store_operational_summary"
    __table_args__ = (
        # Prodejna téhož tenantu; smazání prodejny (i tenantu) odstraní i souhrn (metrika, žádná historie).
        ForeignKeyConstraint(
            ["store_id", "tenant_id"], ["stores.id", "stores.tenant_id"], name="fk_store_operational_summary_store_tenant",
            ondelete="CASCADE",
        ),
        # NULLS NOT DISTINCT: i řádek "bez prodejny" (store_id NULL) je na tenant nejvýš jeden.
        Index(
            "uq_store_operational_summary_tenant_store", "tenant_id", "store_id", unique=True,
            postgresql_nulls_not_distinct=True,
        ),
        CheckConstraint(
            "store_health IN ('UNKNOWN', 'ONLINE', 'DEGRADED', 'OFFLINE')", name="ck_store_operational_summary_store_health",
        ),
        # Tabulka má v DB fillfactor 70 (migrace a0b1c2d3e4f5): každý přepočet přepíše všechny řádky a volné místo
        # na stránce drží aktualizace HOT. SQLAlchemy tuhle volbu u tabulky nezná, proto je jen v migraci.
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4, server_default=text("gen_random_uuid()"),
    )
    # Bez TenantScopedMixin: samostatný index (tenant_id) by jen zdvojil unikátní index výše.
    tenant_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("tenants.id", name="fk_store_operational_summary_tenant", ondelete="CASCADE"),
        nullable=False,
    )
    store_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)

    device_total: Mapped[int] = _counter()
    # Stav obsahu displeje (esl_devices.display_sync_state, viz app/hardware/display_state.py).
    device_in_sync: Mapped[int] = _counter()
    device_pending: Mapped[int] = _counter()
    device_unconfirmed: Mapped[int] = _counter()
    device_drift: Mapped[int] = _counter()
    device_failed: Mapped[int] = _counter()
    # Zařízení s hardware operací čekající na další pokus (RETRY_WAIT) / za OFFLINE gateway.
    device_backoff: Mapped[int] = _counter()
    device_unreachable: Mapped[int] = _counter()
    # Stav zařízení (esl_devices.status) a kompatibilní projekce — zdroj dosavadních KPI karet dashboardu.
    device_low_battery: Mapped[int] = _counter()
    device_offline: Mapped[int] = _counter()
    device_online: Mapped[int] = _counter()
    device_error: Mapped[int] = _counter()
    device_out_of_sync: Mapped[int] = _counter()
    device_pending_update: Mapped[int] = _counter()
    # 8A-2B-11B: zařízení, jejichž cenovka má výjimku zákonných náležitostí (esl_devices.price_compliance_issues):
    # chybí podklad pro oznámení slevy / údaj pro jednotkovou cenu / povinný údaj o původu nebo jakosti.
    device_reference_missing: Mapped[int] = _counter()
    device_unit_price_missing: Mapped[int] = _counter()
    device_produce_info_missing: Mapped[int] = _counter()
    # 8A-2B-11BP (migrace b8c9d0e1f2a4): cenovka příliš malá pro oznámení slevy / pro povinné údaje v minimálním písmu.
    device_label_too_small_discount: Mapped[int] = _counter()
    device_label_too_small_required: Mapped[int] = _counter()

    # Jen ACTIVE gateway; health prodejny je projekce z nich (app/hardware/health.py::store_health).
    gateways_total: Mapped[int] = _counter()
    gateways_online: Mapped[int] = _counter()
    gateways_degraded: Mapped[int] = _counter()
    gateways_offline: Mapped[int] = _counter()
    store_health: Mapped[str] = mapped_column(String(16), nullable=False, default="UNKNOWN", server_default="UNKNOWN")

    # Nejstarší změna desired obsahu, která ještě není potvrzená / poslední potvrzení obsahu v prodejně.
    oldest_pending_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_confirmed_update_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    open_incidents: Mapped[int] = _counter()
    waiting_connectivity_ops: Mapped[int] = _counter()

    # 8A-2B-11: režim prodejny (kopie `stores.dispatch_mode` — přehled ho umí filtrovat bez joinu) a otevřené
    # rozdíly z porovnání s pokladnou (pos_price_differences): cenová parita (kategorie DIFFERS) a regál ↔
    # pokladna; `oldest_shelf_pos_mismatch_at` = od kdy trvá nejstarší nesoulad regálu.
    dispatch_mode: Mapped[str] = mapped_column(String(16), nullable=False, default="LIVE", server_default="LIVE")
    price_mismatch_count: Mapped[int] = _counter()
    shelf_pos_mismatch_count: Mapped[int] = _counter()
    oldest_shelf_pos_mismatch_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    computed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    compute_duration_ms: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
