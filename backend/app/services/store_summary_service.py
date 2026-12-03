"""
8A-2B-9: store_operational_summary — definice čítačů, dávkový přepočet a čtení pro API (master specifikace §24–§26).

DEFINICE ČÍTAČŮ JSOU JEN TADY. Každý čítač zařízení je dvojice (podmínka nad `esl_devices`, parametry seznamu
`GET /api/esl`, které vrátí přesně tatáž zařízení) — viz `DEVICE_COUNTERS`. Přepočet tytéž podmínky sčítá, seznam
je používá jako filtr; kliknutí na číslo proto vede na seznam se stejným počtem (testy: test_8a2b9_store_summary.py).

PŘEPOČET (`recompute`, beat každých STORE_SUMMARY_INTERVAL_SECONDS) je jeden průchod pro VŠECHNY prodejny všech
tenantů: jeden INSERT ... SELECT ... ON CONFLICT DO UPDATE složený z agregací GROUP BY prodejna (zařízení, gateway,
otevřené události, operace čekající na konektivitu). Počet příkazů nezávisí na počtu prodejen ani zařízení; žádná
smyčka po prodejnách. Zdrojové tabulky se jen čtou (MVCC, bez zámků), zapisují se pouze řádky souhrnu — dispatcher
ani executor na ničem nečekají. Souběžné přepočty se nehromadí (advisory zámek transakce).

Souhrn je METRIKA: žádný SystemEvent, žádný AuditLog, žádná historie. Čtení pro API (`overview`, `scoped`) sahá
jen na `store_operational_summary` (+ `stores` kvůli názvu) — nikdy na `esl_devices` ani `hardware_operations`.
"""
import logging
import re
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Callable

from sqlalchemy import (Integer, Text, and_, bindparam, case, cast, column, delete, exists, extract, false, func, literal,
                        literal_column, null, or_, select, text, values,
                        true, union_all)
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session
from sqlalchemy.sql.elements import ColumnElement, TextClause

from app.core.config import settings
from app.hardware.operations import WAITING_STATUSES
from app.models.audit import SystemEvent
from app.services.event_access import STORE_SCOPED_ENTITY_TYPES
from app.models.esl import ESLDevice, ESLStatus, ESLUpdateJobItem, JobStatus, SyncStatus
from app.models.hardware import Gateway
from app.models.hardware_operation import HardwareOperation
from app.models.pos import PosPriceDifference
from app.models.store import Store
from app.models.store_summary import COUNTERS, StoreOperationalSummary
from app.services import price_compliance
from app.services.esl_update_service import _pending_item_filter

logger = logging.getLogger(__name__)

# Souhrn starší než tolikanásobek intervalu přepočtu je "stale" (API i UI ho tak označí).
STALE_MULTIPLIER = 3
# pg_try_advisory_xact_lock: nejvýš jeden přepočet v celém nasazení.
_RECOMPUTE_LOCK_KEY = 8_122_909
# Stavy obsahu, ve kterých desired obsah ještě není potvrzený (pro oldest_pending_at).
_NOT_CONFIRMED_STATES = ("PENDING", "UNCONFIRMED", "DRIFT")
HEALTH_VALUES = ("ONLINE", "DEGRADED", "OFFLINE", "UNKNOWN")
NON_LIVE_MODES = ("SHADOW", "PAUSED")       # 8A-2B-11: režimy prodejny, které přehled počítá zvlášť

Summary = StoreOperationalSummary


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


# --- definice čítačů -----------------------------------------------------------------------------------

def backoff_device_ids():
    """Zařízení s hardware operací, která po neúspěchu čeká na další pokus (RETRY_WAIT s termínem). Podmínka
    kopíruje částečný index ix_hardware_operations_due — čtou se jen čekající operace, ne historie."""
    return select(HardwareOperation.device_id).where(
        HardwareOperation.status.in_(WAITING_STATUSES), HardwareOperation.next_attempt_at.isnot(None),
        HardwareOperation.status == "RETRY_WAIT",
    )


def in_backoff(device=ESLDevice):
    """8A-SCALE-2F (ADR 8A-SCALE-2F/1): totéž jako `id IN backoff_device_ids()`, ale KORELOVANĚ na zařízení — sonda
    částečného indexu ix_hardware_operations_backoff_device. Cena nezávisí na tom, kolik operací čeká celkem.

    Stav se porovnává výrazem `(status::text || '')`, přesně jako v predikátu indexu. Z něj neplyne predikát
    ix_hardware_operations_fair (`status IN (...)`), takže planner nemá na výběr: po ANALYZE ve chvíli, kdy nic
    nečekalo, dřív odhadl 1 řádek u obou indexů a sáhl po celém _fair s device_id jen ve Filter (42,7 s na část
    při 50 000 čekajících, bod 4 v SCALE-2F-PROGRESS). Výsledek se nemění: `x || ''` je pro text totéž co `x`."""
    op = HardwareOperation
    status_text = cast(op.status, Text).op("||")(literal_column("''"))
    return exists().where(op.device_id == device.id, status_text == literal_column("'RETRY_WAIT'"),
                          op.next_attempt_at.isnot(None))


def has_pending_update(now: datetime, device=ESLDevice):
    """8A-SCALE-2F (ADR 8A-SCALE-2F/1): totéž jako `id IN pending_update_device_ids(now)` (kanonický
    `_pending_item_filter`), korelovaně na zařízení přes ix_esl_update_job_items_actionable. Dřív nekorelovaný
    poddotaz: při ~250 000 čekajících položkách (první doručení) se nevešel do hash_mem a PostgreSQL ho četl celý
    znovu pro každé zařízení části — transakce přepočtu trvala minuty.

    Podmínka predikátu indexu (`status IN ('QUEUED', 'PROCESSING', 'RETRYING')`) je uvedená výslovně: z kanonického
    filtru (OR) ji planner sám nedokáže, sondoval by ix_esl_update_job_items_device_updated_at a četl heap KAŽDÉ položky
    zařízení včetně historie (vývojový běh 2F: 1 100–1 550 ms na prodejnu v S1). Výsledek se nemění — podmínka
    z filtru plyne."""
    item = ESLUpdateJobItem
    return exists().where(item.esl_device_id == device.id,
                          item.status.in_((JobStatus.QUEUED, JobStatus.PROCESSING, JobStatus.RETRYING)),
                          _pending_item_filter(now))


def offline_gateway_ids():
    """ACTIVE gateway, které health vyhodnotil jako OFFLINE (částečný index ix_gateways_health_attention)."""
    return select(Gateway.id).where(Gateway.health_status == "OFFLINE", Gateway.lifecycle_status == "ACTIVE")


def pending_update_device_ids(now: datetime):
    """Zařízení s pending položkou update jobu — tatáž kanonická definice jako KPI karta "Čekající aktualizace"
    (`esl_update_service._pending_item_filter`), jen bez omezení na jeden tenant."""
    return select(ESLUpdateJobItem.esl_device_id).where(_pending_item_filter(now))


@dataclass(frozen=True, slots=True)
class DeviceCounter:
    """Jeden čítač zařízení: sloupec souhrnu, podmínka nad `esl_devices` a parametry `GET /api/esl`, které vrátí
    přesně zařízení splňující tu podmínku (k nim se přidává `store_id` prodejny)."""
    column: str
    condition: Callable[[datetime], ColumnElement[bool]]
    list_params: dict


def _display_state(state: str) -> Callable[[datetime], ColumnElement[bool]]:
    return lambda now: ESLDevice.display_sync_state == state


def _status(status: ESLStatus) -> Callable[[datetime], ColumnElement[bool]]:
    return lambda now: ESLDevice.status == status


def _compliance_issue(code: str) -> Callable[[datetime], ColumnElement[bool]]:
    """8A-2B-11B: zařízení, jehož cenovka má danou výjimku zákonných náležitostí (bit masky na zařízení)."""
    bit = price_compliance.ISSUES[code]
    return lambda now: ESLDevice.price_compliance_issues.op("&")(bit) != 0


DEVICE_COUNTERS: tuple[DeviceCounter, ...] = (
    DeviceCounter("device_total", lambda now: true(), {}),
    # Pravda o obsahu displeje (app/hardware/display_state.py).
    DeviceCounter("device_in_sync", _display_state("IN_SYNC"), {"display_sync_state": "IN_SYNC"}),
    DeviceCounter("device_pending", _display_state("PENDING"), {"display_sync_state": "PENDING"}),
    DeviceCounter("device_unconfirmed", _display_state("UNCONFIRMED"), {"display_sync_state": "UNCONFIRMED"}),
    DeviceCounter("device_drift", _display_state("DRIFT"), {"display_sync_state": "DRIFT"}),
    DeviceCounter("device_failed", _display_state("FAILED"), {"display_sync_state": "FAILED"}),
    # Proč zařízení čeká: operace v backoffu / gateway zařízení je OFFLINE.
    DeviceCounter("device_backoff", lambda now: in_backoff(), {"backoff": "true"}),
    DeviceCounter("device_unreachable", lambda now: ESLDevice.gateway_id.in_(offline_gateway_ids()), {"unreachable": "true"}),
    # Stav zařízení a kompatibilní projekce — stejné filtry jako dosavadní KPI karty dashboardu.
    DeviceCounter("device_low_battery", _status(ESLStatus.LOW_BATTERY), {"status_filter": "LOW_BATTERY"}),
    DeviceCounter("device_offline", _status(ESLStatus.OFFLINE), {"status_filter": "OFFLINE"}),
    DeviceCounter("device_online", _status(ESLStatus.ONLINE), {"status_filter": "ONLINE"}),
    DeviceCounter("device_error", _status(ESLStatus.ERROR), {"status_filter": "ERROR"}),
    DeviceCounter("device_out_of_sync", lambda now: ESLDevice.sync_status == SyncStatus.OUT_OF_SYNC, {"sync_status": "OUT_OF_SYNC"}),
    DeviceCounter("device_pending_update", lambda now: has_pending_update(now), {"pending_update": "true"}),
    # 8A-2B-11B: výjimky zákonných náležitostí cenovky (chybí podklad slevy / jednotkové ceny / údaj o původu, jakosti).
    DeviceCounter("device_reference_missing", _compliance_issue("REFERENCE_MISSING"), {"compliance_issue": "REFERENCE_MISSING"}),
    DeviceCounter("device_unit_price_missing", _compliance_issue("UNIT_PRICE_MISSING"), {"compliance_issue": "UNIT_PRICE_MISSING"}),
    DeviceCounter("device_produce_info_missing", _compliance_issue("PRODUCE_INFO_MISSING"),
                  {"compliance_issue": "PRODUCE_INFO_MISSING"}),
    # 8A-2B-11BP: cenovka příliš malá — oznámení slevy se čitelně nevejde (neoznamuje se) / povinné údaje pod minimem.
    DeviceCounter("device_label_too_small_discount", _compliance_issue("LABEL_TOO_SMALL_DISCOUNT"),
                  {"compliance_issue": "LABEL_TOO_SMALL_DISCOUNT"}),
    DeviceCounter("device_label_too_small_required", _compliance_issue("LABEL_TOO_SMALL_REQUIRED"),
                  {"compliance_issue": "LABEL_TOO_SMALL_REQUIRED"}),
)
COMPLIANCE_COUNTERS = {"REFERENCE_MISSING": "device_reference_missing", "UNIT_PRICE_MISSING": "device_unit_price_missing",
                       "PRODUCE_INFO_MISSING": "device_produce_info_missing",
                       "LABEL_TOO_SMALL_DISCOUNT": "device_label_too_small_discount",
                       "LABEL_TOO_SMALL_REQUIRED": "device_label_too_small_required"}


def compliance_issue_total(row=Summary):
    """Součet čítačů výjimek zákonných náležitostí (SQL výraz nad souhrnem nebo číslo nad načteným řádkem)."""
    return sum((getattr(row, column) for column in COMPLIANCE_COUNTERS.values()), 0)
_DEVICE_COUNTER = {counter.column: counter for counter in DEVICE_COUNTERS}


def device_condition(column: str, now: datetime | None = None) -> ColumnElement[bool]:
    """Podmínka čítače `column` nad `esl_devices` — pro filtr seznamu ESL (stejná, jakou sčítá přepočet)."""
    return _DEVICE_COUNTER[column].condition(now or _utcnow())


def waiting_connectivity_operations():
    """Operace čekající na konektivitu (WAITING_CONNECTIVITY). Dvě větve = dva částečné indexy
    (zaparkované bez termínu: ix_hardware_operations_parked; s termínem: ix_hardware_operations_due)."""
    op = HardwareOperation
    parked = select(op.tenant_id, op.store_id).where(op.status == "WAITING_CONNECTIVITY", op.next_attempt_at.is_(None))
    due = select(op.tenant_id, op.store_id).where(
        op.status.in_(WAITING_STATUSES), op.next_attempt_at.isnot(None), op.status == "WAITING_CONNECTIVITY")
    return union_all(parked, due)


def store_health_expression(total, online, degraded, offline):
    """SQL podoba `app.hardware.health.store_health` (shodu drží test nad všemi kombinacemi)."""
    return case(
        (total == 0, "UNKNOWN"), (offline == total, "OFFLINE"), (offline + degraded > 0, "DEGRADED"), (online > 0, "ONLINE"),
        else_="UNKNOWN",
    )


def shelf_pos_cutoff(now: datetime | None = None) -> datetime:
    """Rozdíl regál ↔ pokladna, který trvá od dřívějška než tato mez, je výjimka (a v LIVE incident)."""
    return (now or _utcnow()) - timedelta(seconds=settings.SHELF_POS_MISMATCH_THRESHOLD_SECONDS)


def price_exception_of(store_health: str, shelf_pos_mismatch_count: int, oldest_shelf_pos_mismatch_at: datetime | None,
                       now: datetime | None = None) -> str | None:
    """
    8A-2B-11: cenová výjimka prodejny (Python podoba pravidla v `is_exception`):
        SHELF_PRICES_MAY_BE_STALE   prodejna je OFFLINE a v pokladně už platí cena, kterou cenovky nemají potvrzenou
                                    — „ceny na regálu mohou být neaktuální“ (hned, bez čekání na práh)
        SHELF_POS_MISMATCH          rozdíl regál ↔ pokladna trvá déle než práh
    """
    if not shelf_pos_mismatch_count:
        return None
    if store_health == "OFFLINE":
        return "SHELF_PRICES_MAY_BE_STALE"
    if oldest_shelf_pos_mismatch_at is not None and oldest_shelf_pos_mismatch_at <= shelf_pos_cutoff(now):
        return "SHELF_POS_MISMATCH"
    return None


def is_exception(now: datetime | None = None):
    """Prodejna vyžaduje pozornost (pohled "Jen výjimky").

    8A-2B-11: v prodejně mimo LIVE (SHADOW / PAUSED) zařízení ČEKAJÍ záměrně — nic se neodesílá — takže čekání
    (backoff, nedosažitelná zařízení, operace čekající na konektivitu) tam výjimkou není; health, incidenty a
    selhání ano. Nově je výjimkou rozdíl regál ↔ pokladna starší než práh (a jakýkoliv u OFFLINE prodejny —
    ta je ale výjimkou už svým health).

    8A-2B-11B: výjimkou je i cenovka s výjimkou zákonných náležitostí (chybí podklad pro oznámení slevy, údaj pro
    jednotkovou cenu nebo povinný údaj o původu / jakosti) — jen u tenantů, kteří mají náležitosti zapnuté."""
    return or_(
        compliance_issue_total() > 0,
        Summary.store_health.in_(("OFFLINE", "DEGRADED")), Summary.open_incidents > 0, Summary.device_failed > 0,
        and_(Summary.dispatch_mode == "LIVE",
             or_(Summary.device_backoff > 0, Summary.device_unreachable > 0, Summary.waiting_connectivity_ops > 0)),
        Summary.oldest_shelf_pos_mismatch_at <= shelf_pos_cutoff(now),
    )


def is_exception_row(summary, now: datetime | None = None) -> bool:
    """Totéž pravidlo nad načteným řádkem souhrnu (pro výstup API; shodu se SQL podobou drží test)."""
    if summary is None:
        return False
    waiting = summary.dispatch_mode == "LIVE" and bool(
        summary.device_backoff or summary.device_unreachable or summary.waiting_connectivity_ops)
    overdue = (summary.oldest_shelf_pos_mismatch_at is not None
               and summary.oldest_shelf_pos_mismatch_at <= shelf_pos_cutoff(now))
    compliance = compliance_issue_total(summary)
    return bool(summary.store_health in ("OFFLINE", "DEGRADED") or summary.open_incidents or summary.device_failed
                or waiting or overdue or compliance)


def severity_rank():
    """Řazení "nejhorší první": offline -> degradovaná -> s incidenty -> se selháním -> v pořádku."""
    return case(
        (Summary.store_health == "OFFLINE", 0), (Summary.store_health == "DEGRADED", 1), (Summary.open_incidents > 0, 2),
        (Summary.device_failed > 0, 3), else_=4,
    )


def counter_links(store_id: uuid.UUID | None) -> dict:
    """{čítač: {"endpoint", "params"}} — seznam, který pro čítač vrátí stejný počet řádků (`total`)."""
    scope = {"store_id": str(store_id)} if store_id is not None else {}
    links = {counter.column: {"endpoint": "/api/esl", "params": {**scope, **counter.list_params}} for counter in DEVICE_COUNTERS}
    gateways = {**scope, "lifecycle_status": "ACTIVE"}
    links["gateways_total"] = {"endpoint": "/api/gateways", "params": gateways}
    for status in ("ONLINE", "DEGRADED", "OFFLINE"):
        links[f"gateways_{status.lower()}"] = {"endpoint": "/api/gateways", "params": {**gateways, "health_status": status}}
    if store_id is not None:
        # Jen pro prodejnu: událost i operace bez prodejny do žádného souhrnu nepatří.
        links["open_incidents"] = {"endpoint": "/api/dashboard/events/page", "params": {**scope, "status": "open"}}
        links["waiting_connectivity_ops"] = {"endpoint": "/api/hardware-operations",
                                             "params": {**scope, "status": "WAITING_CONNECTIVITY"}}
        # 8A-2B-11: otevřené rozdíly proti pokladně — seznam prodejny se stejným filtrem, jaký čítač sčítá.
        comparison = f"/api/stores/{store_id}/pos-comparison"
        links["price_mismatch_count"] = {"endpoint": comparison, "params": {"kind": "PRICE_PARITY", "category": "DIFFERS"}}
        links["shelf_pos_mismatch_count"] = {"endpoint": comparison, "params": {"kind": "SHELF_POS"}}
    return links


# --- přepočet ------------------------------------------------------------------------------------------

_DEVICE_AGG_TIMES = ("oldest_pending_at", "last_confirmed_update_at")


def _device_select(now: datetime, *conditions):
    """Čítače zařízení po (tenant, prodejna) nad zařízeními splňujícími `conditions`."""
    device = ESLDevice
    return select(
        device.tenant_id, device.store_id,
        *[(func.count() if counter.column == "device_total" else func.count().filter(counter.condition(now))).label(counter.column)
          for counter in DEVICE_COUNTERS],
        func.min(device.desired_changed_at).filter(device.display_sync_state.in_(_NOT_CONFIRMED_STATES)).label("oldest_pending_at"),
        func.max(device.confirmed_at).label("last_confirmed_update_at"),
    ).where(*conditions).group_by(device.tenant_id, device.store_id)


def _product_ranges(count: int) -> list[tuple]:
    """`count` stejně širokých rozsahů prostoru UUID [od, do) — poslední bez horní meze."""
    step = 2 ** 128 // count
    bounds = [uuid.UUID(int=index * step) for index in range(count)]
    return [(bounds[index], bounds[index + 1] if index + 1 < count else None) for index in range(count)]


def device_counters(db: Session, now: datetime, store_ids: list, *, devices: int) -> list[dict]:
    """
    8A-SCALE-2F (ADR 8A-SCALE-2F/1): čítače zařízení části spočtené PŘEDEM krátkými čtecími příkazy, každý vlastní
    transakce. Část se dělí podle rozsahů `assigned_product_id` (druhý sloupec indexu (store_id, assigned_product_id) —
    každé čtení navštíví jen svá zařízení) na nejvýš STORE_SUMMARY_READ_DEVICES zařízení, + zařízení bez produktu.
    Čítače jsou součty, nejstarší / poslední čas minimum / maximum, takže se dílčí výsledky sečtou beze ztráty.
    Dřív agregace celé prodejny (~1 700 zařízení) běžela v transakci zápisu pod zámkem: pod zátěží 1,0–1,75 s
    (S1) a ve vývojovém běhu 4 až 28 s (začátek S4). Dílčí čtení jsou z různých okamžiků; souhrn je i dřív obraz
    z doby průchodu (správnost po doběhnutí toku hlídá harness, `sumcheck`).
    """
    device = ESLDevice
    scoped = device.store_id.in_(store_ids)
    ranges = _product_ranges(max(1, -(-int(devices) // settings.STORE_SUMMARY_READ_DEVICES)))
    conditions = [device.assigned_product_id.is_(None)]
    for low, high in ranges:
        conditions.append(and_(device.assigned_product_id >= low, device.assigned_product_id < high)
                          if high is not None else device.assigned_product_id >= low)
    merged: dict = {}
    columns = [counter.column for counter in DEVICE_COUNTERS]
    for condition in conditions:
        found = db.execute(_device_select(now, scoped, condition)).mappings().all()
        db.rollback()
        for row in found:
            key = (row["tenant_id"], row["store_id"])
            total = merged.setdefault(key, {"tenant_id": key[0], "store_id": key[1], **dict.fromkeys(columns, 0),
                                            "oldest_pending_at": None, "last_confirmed_update_at": None})
            for name in columns:
                total[name] += row[name]
            for name, pick in (("oldest_pending_at", min), ("last_confirmed_update_at", max)):
                found_values = [value for value in (total[name], row[name]) if value is not None]
                total[name] = pick(found_values) if found_values else None
    return list(merged.values())


def _device_values(rows: list[dict]):
    """Předem spočtené čítače zařízení jako CTE `device_agg` (stejné sloupce jako agregace)."""
    columns = [column("tenant_id", ESLDevice.tenant_id.type), column("store_id", ESLDevice.store_id.type),
               *[column(counter.column, Integer()) for counter in DEVICE_COUNTERS],
               *[column(name, ESLDevice.confirmed_at.type) for name in _DEVICE_AGG_TIMES]]
    if not rows:
        return select(*[cast(null(), col.type).label(col.name) for col in columns]).where(false()).cte("device_agg")
    names = [col.name for col in columns]
    data = values(*columns, name="device_values").data([tuple(row[name] for name in names) for row in rows])
    # Výslovné přetypování: sloupec VALUES jen s NULL by PostgreSQL odvodil jako text.
    return select(*[cast(data.c[col.name], col.type).label(col.name) for col in columns]).cte("device_agg")


def _recompute_statement(now: datetime, store_ids: list | None = None, device_rows: list[dict] | None = None):
    """`store_ids` = část prodejen (8A-SCALE-1G: přepočet po částech přes index store_id); None = jen řádky
    „bez prodejny“ (zařízení bez prodejny). `device_rows` = čítače zařízení spočtené předem (`device_counters`):
    příkaz pak zařízení nečte vůbec (8A-SCALE-2F)."""
    device, gateway, event = ESLDevice, Gateway, SystemEvent
    if device_rows is not None:
        devices = _device_values(device_rows)
    else:
        scoped = device.store_id.in_(store_ids) if store_ids is not None else device.store_id.is_(None)
        devices = _device_select(now, scoped).cte("device_agg")
    gateways = (
        select(
            gateway.tenant_id, gateway.store_id, func.count().label("gateways_total"),
            func.count().filter(gateway.health_status == "ONLINE").label("gateways_online"),
            func.count().filter(gateway.health_status == "DEGRADED").label("gateways_degraded"),
            func.count().filter(gateway.health_status == "OFFLINE").label("gateways_offline"),
        ).where(gateway.lifecycle_status == "ACTIVE", gateway.store_id.in_(store_ids or []))
        .group_by(gateway.tenant_id, gateway.store_id).cte("gateway_agg")
    )
    # Jen otevřené události (částečný index ix_system_events_active_entity), jen ty s prodejnou.
    events = (
        select(event.tenant_id, event.store_id, func.count().label("open_incidents"))
        .where(event.is_resolved.is_(False), event.store_id.isnot(None),
               # 8A-2B-10: jen typy, které role se store scope v seznamu vidí (event_access).
               event.entity_type.in_(STORE_SCOPED_ENTITY_TYPES), event.store_id.in_(store_ids or []))
        .group_by(event.tenant_id, event.store_id).cte("event_agg")
    )
    waiting = waiting_connectivity_operations().subquery("waiting")
    operations = (
        select(waiting.c.tenant_id, waiting.c.store_id, func.count().label("waiting_connectivity_ops"))
        .where(waiting.c.store_id.in_(store_ids or [])).group_by(waiting.c.tenant_id, waiting.c.store_id).cte("operation_agg")
    )
    # 8A-2B-11: otevřené rozdíly z porovnání s pokladnou (částečný unikátní index otevřených rozdílů — historie
    # vyřešených se nečte). Stejné definice jako pos_comparison_service.SUMMARY_COUNTS.
    # 8A-SCALE-2F: s tenantem prodejen části — oba indexy rozdílů začínají tenant_id. Samotné `store_id IN (...)` index
    # nepoužilo: seq scan všech otevřených rozdílů (~200 000) pro KAŽDOU část, 37 z 38 ms upsertu jedné prodejny na
    # nečinném benchi (bod 4 v SCALE-2F-PROGRESS).
    difference = PosPriceDifference
    differences = (
        select(
            difference.store_id,
            func.count().filter(difference.kind == "PRICE_PARITY", difference.category == "DIFFERS").label("price_mismatch_count"),
            func.count().filter(difference.kind == "SHELF_POS").label("shelf_pos_mismatch_count"),
            func.min(difference.mismatch_since).filter(difference.kind == "SHELF_POS").label("oldest_shelf_pos_mismatch_at"),
        ).where(difference.resolved_at.is_(None), difference.store_id.in_(store_ids or []),
                difference.tenant_id.in_(select(Store.tenant_id).where(Store.id.in_(store_ids or []))))
        .group_by(difference.store_id).cte("difference_agg")
    )
    # Cílové řádky: každá prodejna + jeden řádek "bez prodejny" pro tenant, který taková zařízení má.
    if store_ids is not None:
        target = select(Store.tenant_id, Store.id.label("store_id"), Store.dispatch_mode.label("dispatch_mode")).where(
            Store.id.in_(store_ids)).cte("target")
    else:
        target = select(devices.c.tenant_id, cast(null(), Store.id.type).label("store_id"),
                        literal("LIVE").label("dispatch_mode")).where(
            devices.c.store_id.is_(None)).cte("target")

    def zero(column):
        return func.coalesce(column, 0)

    gateway_counts = [zero(gateways.c[name]) for name in ("gateways_total", "gateways_online", "gateways_degraded", "gateways_offline")]
    columns = {
        "tenant_id": target.c.tenant_id, "store_id": target.c.store_id,
        **{counter.column: zero(devices.c[counter.column]) for counter in DEVICE_COUNTERS},
        "gateways_total": gateway_counts[0], "gateways_online": gateway_counts[1], "gateways_degraded": gateway_counts[2],
        "gateways_offline": gateway_counts[3], "store_health": store_health_expression(*gateway_counts),
        "oldest_pending_at": devices.c.oldest_pending_at, "last_confirmed_update_at": devices.c.last_confirmed_update_at,
        "open_incidents": zero(events.c.open_incidents), "waiting_connectivity_ops": zero(operations.c.waiting_connectivity_ops),
        "dispatch_mode": target.c.dispatch_mode,
        "price_mismatch_count": zero(differences.c.price_mismatch_count),
        "shelf_pos_mismatch_count": zero(differences.c.shelf_pos_mismatch_count),
        "oldest_shelf_pos_mismatch_at": differences.c.oldest_shelf_pos_mismatch_at,
        "computed_at": literal(now),
        # Čas od začátku příkazu po vydání řádku = doba agregací (řádky se vydávají až po nich).
        "compute_duration_ms": cast(extract("epoch", func.clock_timestamp() - func.statement_timestamp()) * 1000, Integer),
    }
    source = (
        select(*[expression.label(name) for name, expression in columns.items()])
        .select_from(target)
        .outerjoin(devices, and_(devices.c.tenant_id == target.c.tenant_id, devices.c.store_id.is_not_distinct_from(target.c.store_id)))
        .outerjoin(gateways, gateways.c.store_id == target.c.store_id)
        .outerjoin(events, events.c.store_id == target.c.store_id)
        .outerjoin(operations, operations.c.store_id == target.c.store_id)
        .outerjoin(differences, differences.c.store_id == target.c.store_id)
    )
    statement = pg_insert(Summary).from_select(list(columns), source, include_defaults=False)
    return statement.on_conflict_do_update(
        index_elements=[Summary.tenant_id, Summary.store_id],
        set_={name: statement.excluded[name] for name in columns if name not in ("tenant_id", "store_id")},
    )


_PARAM = re.compile(r"%\((\w+)\)s")


def _precompiled(statement, dialect) -> TextClause:
    """
    8A-SCALE-2F (ADR 8A-SCALE-2F/1): upsert části zkompilovaný PŘEDEM na text se stejnými typovanými parametry.
    PostgreSQL `INSERT … ON CONFLICT` SQLAlchemy z mezipaměti kompilace vyřazuje (`inherit_cache = False`), takže se
    kompiloval při každém provedení — až uvnitř transakce části pod zámkem (vývojový běh 2F: mezera zámek → příkaz
    200–275 ms pod zátěží). Text (`:jméno ` — mezera, aby `::typ` nesplynul se jménem) se kompiluje za zlomek ms.
    Rozvinuté parametry IN (`jméno_N`) mají typ původního parametru.
    """
    compiled = statement.compile(dialect=dialect, compile_kwargs={"render_postcompile": True})
    params = []
    for name, value in compiled.params.items():
        bind = compiled.binds.get(name)
        if bind is None:
            bind = compiled.binds.get(name.rsplit("_", 1)[0])
        params.append(bindparam(name, value, type_=bind.type if bind is not None else None))
    return text(_PARAM.sub(r":\1 ", str(compiled))).bindparams(*params)


def summary_parts(stores: list[tuple], *, max_stores: int, max_devices: int) -> list[list]:
    """
    8A-SCALE-2F (ADR 8A-SCALE-2F/1): rozdělení prodejen [(id, počet zařízení)] na části přepočtu — nejvýš `max_stores`
    prodejen a nejvýš `max_devices` zařízení v jedné transakci; prodejna větší než limit jde sama (menší část než
    jedna prodejna by rozdělila agregaci GROUP BY prodejna). Prodejna bez známého počtu (ještě nepřepočtená) jde také
    sama — může být libovolně velká. Pořadí prodejen se zachovává.
    """
    parts, part, devices = [], [], 0
    for store_id, count in stores:
        if count is None:
            if part:
                parts.append(part)
            parts.append([store_id])
            part, devices = [], 0
            continue
        count = int(count)
        if part and (len(part) >= max_stores or devices + count > max_devices):
            parts.append(part)
            part, devices = [], 0
        part.append(store_id)
        devices += count
    if part:
        parts.append(part)
    return parts


def recompute(db: Session, *, now: datetime | None = None) -> dict:
    """
    Přepočet všech souhrnů. 8A-SCALE-1G: po částech — každá část = zámek + upsert v krátké transakci (agregace přes
    index store_id, ne jedna transakce nad celou tabulkou zařízení); nakonec řádky „bez prodejny“ a úklid. Pevný počet
    příkazů na část bez ohledu na počet zařízení. 8A-SCALE-2F: část má nejvýš STORE_SUMMARY_CHUNK prodejen A nejvýš
    STORE_SUMMARY_CHUNK_DEVICES zařízení (podle počtu z minulého průchodu — bez dotazu navíc), čítače čekání se počítají
    korelovanou sondou indexu (`in_backoff`, `has_pending_update`), takže cena části nezávisí na délce front.
    Vrací počítadla pro periodic_task_runs; `skipped` = jiný přepočet právě běží. Commituje.

    SLUČOVÁNÍ: přepočet nespouští žádná událost — jen beat (STORE_SUMMARY_INTERVAL_SECONDS) a nejvýš jeden běh najednou
    (singleton úlohy + advisory zámek části). Příval událostí tak nikdy nevytvoří frontu přepočtů: všechny změny
    prodejny od minulého průchodu zachytí jeden přepočet její části.
    """
    now = now or _utcnow()
    if db.in_transaction():
        db.commit()
    # Počet zařízení z minulého průchodu; prodejna bez souhrnu (první průchod, nová prodejna) ho dostane počtem nad
    # indexem store_id ve druhém dotazu — jen když taková prodejna je. 8A-SCALE-2F: dřív korelovaný podplán ve stejném
    # dotazu; jeho odhad (počet prodejen × čtení zařízení prodejny) přes 500 000 zapnul JIT s inliningem
    # a optimalizací — 1,7–2,4 s pod zátěží na dotaz, který vrací 150 řádků (bez JIT 0,4 ms).
    stores = db.execute(
        select(Store.id, Summary.device_total)
        .outerjoin(Summary, and_(Summary.store_id == Store.id, Summary.tenant_id == Store.tenant_id))
        .order_by(Store.id)
    ).all()
    missing = [row[0] for row in stores if row[1] is None]
    if missing:
        found = dict(db.execute(select(ESLDevice.store_id, func.count()).where(ESLDevice.store_id.in_(missing))
                                .group_by(ESLDevice.store_id)).all())
        stores = [(row[0], row[1] if row[1] is not None else found.get(row[0], 0)) for row in stores]
    db.rollback()
    rows = 0
    parts = summary_parts([(row[0], row[1]) for row in stores], max_stores=settings.STORE_SUMMARY_CHUNK,
                          max_devices=settings.STORE_SUMMARY_CHUNK_DEVICES)
    counts = {row[0]: int(row[1] or 0) for row in stores}
    for part in parts + [None]:
        # 8A-SCALE-2F: čítače zařízení části se spočtou PŘED zámkem krátkými čtecími příkazy (`device_counters`);
        # transakce zápisu pak zařízení nečte. Část „bez prodejny“ (obvykle prázdná) se počítá jako dřív.
        rows_of_part = None if part is None else device_counters(db, now, part, devices=sum(counts[s] for s in part))
        # 8A-SCALE-1G (ADR 8A-SCALE-1G/13): příkaz se sestaví PŘED zámkem — sestavení velkého příkazu stálo pod zátěží
        # 160–260 ms CPU uvnitř transakce.
        statement = _precompiled(_recompute_statement(now, part, rows_of_part), db.get_bind().dialect)
        if not db.execute(select(func.pg_try_advisory_xact_lock(_RECOMPUTE_LOCK_KEY))).scalar():
            db.rollback()
            return {"rows": rows, "removed": 0, "skipped": "overlap"}
        rows += db.execute(statement).rowcount
        if part is None:
            # Co tento průchod nepřepsal, už neplatí (řádek "bez prodejny" tenantu, kterému taková zařízení nezbyla).
            # `<`, ne `!=`: řádek prodejny založené BĚHEM tohoto průchodu (ensure_store_row) je novější a zůstává.
            removed = db.execute(delete(Summary).where(Summary.computed_at < now)).rowcount
        db.commit()
    duration_ms = int((_utcnow() - now).total_seconds() * 1000)
    logger.info("store_summaries_recomputed", extra={"rows": rows, "removed": removed, "duration_ms": duration_ms})
    return {"rows": rows, "removed": removed, "duration_ms": duration_ms}


def ensure_store_row(db: Session, tenant_id, store_id, *, now: datetime | None = None, dispatch_mode: str = "LIVE") -> None:
    """
    8A-2B-10: souhrn NOVÉ prodejny hned při jejím založení (v transakci volajícího, necommituje): nulové
    čítače a store_health UNKNOWN — přesně to, co pro prodejnu bez zařízení a gateway spočítá přepočet.
    Existující řádek se nemění (ON CONFLICT DO NOTHING); další přepočet ho přepíše jako každý jiný.
    """
    db.execute(
        pg_insert(Summary).values(tenant_id=tenant_id, store_id=store_id, store_health="UNKNOWN", computed_at=now or _utcnow(),
                                  dispatch_mode=dispatch_mode)
        .on_conflict_do_nothing(index_elements=[Summary.tenant_id, Summary.store_id])
    )


# --- čtení pro API -------------------------------------------------------------------------------------

def interval_seconds() -> float:
    return float(settings.STORE_SUMMARY_INTERVAL_SECONDS)


def is_stale(computed_at: datetime | None, now: datetime | None = None) -> bool:
    """Souhrn chybí nebo je starší než STALE_MULTIPLIER × interval přepočtu."""
    if computed_at is None:
        return True
    return (now or _utcnow()) - computed_at > timedelta(seconds=STALE_MULTIPLIER * interval_seconds())


def freshness(computed_at: datetime | None, now: datetime | None = None) -> dict:
    now = now or _utcnow()
    return {
        "computed_at": computed_at.isoformat() if computed_at else None,
        "age_seconds": max(0, int((now - computed_at).total_seconds())) if computed_at else None,
        "stale": is_stale(computed_at, now), "interval_seconds": interval_seconds(),
    }


def scoped(query, tenant_id: uuid.UUID, scope: set | None, *, storeless: bool = False):
    """Řádky souhrnu tenantu ve store scope volajícího. `storeless` přidá tenant-wide rolím řádek bez prodejny."""
    query = query.where(Summary.tenant_id == tenant_id)
    if scope is not None:
        return query.where(Summary.store_id.in_(scope))   # NULL do IN nikdy nepatří
    return query if storeless else query.where(Summary.store_id.isnot(None))


# --- 8A-2B-9B: seskupení podle regionu / města ----------------------------------------------------------
GROUP_COLUMNS = {"region": Store.region, "city": Store.city}
UNASSIGNED_KEY = "__none__"          # hodnota filtru i klíč skupiny pro prodejny bez regionu / města
UNASSIGNED_LABEL = "Nezařazeno"


def group_key(group_by: str):
    """SQL výraz klíče skupiny: oříznutá hodnota sloupce, NULL pro prázdnou / chybějící („Nezařazeno“)."""
    return func.nullif(func.btrim(func.coalesce(GROUP_COLUMNS[group_by], "")), "")


def group_filter(group_by: str, value: str):
    """Podmínka „prodejna patří do skupiny `value`“ — stejný výraz, podle kterého `groups` seskupuje."""
    key = group_key(group_by)
    return key.is_(None) if value == UNASSIGNED_KEY else key == value.strip()


def groups(db: Session, tenant_id: uuid.UUID, scope: set | None, group_by: str) -> list[dict]:
    """
    Součty souhrnů po skupinách (region / město) JEDNÍM dotazem, jen nad prodejnami v rozsahu volajícího —
    skupina, ve které uživatel nemá žádnou prodejnu, ve výsledku vůbec není. Řazení od nejhorší.
    Zařízení bez prodejny do skupin nepatří (jsou jen v celkovém přehledu tenant-wide rolí).
    """
    key = group_key(group_by).label("group_key")
    statement = scoped(
        select(
            key, func.count().label("stores_total"),
            *[func.count().filter(Summary.store_health == health).label(f"stores_{health.lower()}") for health in HEALTH_VALUES],
            func.count().filter(is_exception()).label("stores_exceptions"),
            *[func.count().filter(Summary.dispatch_mode == mode).label(f"stores_{mode.lower()}") for mode in NON_LIVE_MODES],
            *[func.coalesce(func.sum(getattr(Summary, name)), 0).label(name) for name in COUNTERS],
        ).join(Store, and_(Store.id == Summary.store_id, Store.tenant_id == Summary.tenant_id)),
        tenant_id, scope,
    ).group_by(key)
    rows = [dict(row._mapping) for row in db.execute(statement)]
    rows.sort(key=lambda r: (-r["stores_offline"], -r["stores_degraded"], -r["stores_exceptions"],
                             r["group_key"] is None, r["group_key"] or ""))
    return rows


def overview(db: Session, tenant_id: uuid.UUID, scope: set | None) -> dict:
    """Agregát přes řádky souhrnu JEDNÍM dotazem: součty čítačů, prodejny podle health, nejstarší computed_at."""
    is_store = Summary.store_id.isnot(None)
    row = db.execute(scoped(select(
        func.count().filter(is_store).label("stores_total"),
        *[func.count().filter(is_store, Summary.store_health == health).label(f"stores_{health.lower()}") for health in HEALTH_VALUES],
        func.count().filter(is_store, is_exception()).label("stores_exceptions"),
        *[func.count().filter(is_store, Summary.dispatch_mode == mode).label(f"stores_{mode.lower()}") for mode in NON_LIVE_MODES],
        func.min(Summary.oldest_shelf_pos_mismatch_at).label("oldest_shelf_pos_mismatch_at"),
        *[func.coalesce(func.sum(getattr(Summary, name)), 0).label(name) for name in COUNTERS],
        func.min(Summary.oldest_pending_at).label("oldest_pending_at"),
        func.max(Summary.last_confirmed_update_at).label("last_confirmed_update_at"),
        func.min(Summary.computed_at).label("computed_at"),
        func.max(Summary.compute_duration_ms).label("compute_duration_ms"),
    ), tenant_id, scope, storeless=True)).one()
    return dict(row._mapping)
