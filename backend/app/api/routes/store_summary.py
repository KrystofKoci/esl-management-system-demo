"""
8A-2B-9: provozní souhrn prodejen (management by exception) — read-only.

    GET /api/stores/summary          seznam souhrnů prodejen: filtry, řazení "nejhorší první", stránkování
    GET /api/stores/{id}/summary     souhrn jedné prodejny + její gateway, otevřené incidenty a odkazy na seznamy

Čte se VÝHRADNĚ `store_operational_summary` (+ `stores` kvůli názvu; detail navíc gateway a otevřené události
prodejny). Nad `esl_devices` ani `hardware_operations` se tu nic nepočítá — čísla jsou z posledního přepočtu
(`computed_at`; souhrn starší než 3 intervaly je `stale`).

RBAC (existující model, stejná politika jako seznam ESL a gateway): každý přihlášený uživatel ve svém store scope
(`get_store_scope_ids`); tenant-wide role vidí všechny prodejny tenantu. Seznam prodejnu mimo scope ani cizího
tenantu prostě nevrátí (0 řádků); detail: cizí tenant i neexistující = 404, stejný tenant mimo scope = 403.
"""
import uuid

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import and_, func, select
from sqlalchemy.orm import Session

from app.core.deps import CurrentUser, get_current_user, get_store_scope_ids, require_store_access
from app.db.session import get_db
from app.models.audit import SystemEvent
from app.models.hardware import Gateway
from app.models.store import Store
from app.models.store_summary import COUNTERS, StoreOperationalSummary as Summary
from app.services import store_summary_service as service
from app.services.event_access import visible_events_clause
from app.services.gateway_health_service import open_incident_ids

router = APIRouter(prefix="/api/stores", tags=["store-summary"])
PAGE_DEFAULT, PAGE_MAX = 50, 200
INCIDENT_LIMIT = 50


def summary_out(summary: Summary | None, store: Store, *, now=None) -> dict:
    """Jeden řádek souhrnu. Prodejna, kterou přepočet ještě nezapsal, má nuly a `stale = true`."""
    computed_at = summary.computed_at if summary is not None else None
    data = {name: getattr(summary, name) if summary is not None else 0 for name in COUNTERS}
    # 8A-2B-11: pravidlo výjimky je jen ve službě (SQL podoba pro filtr, Python podoba pro řádek).
    exception = service.is_exception_row(summary, now)
    oldest_mismatch = summary.oldest_shelf_pos_mismatch_at if summary is not None else None
    return {
        "store_id": str(store.id), "store_name": store.name, "city": store.city, "region": store.region,
        "is_active": store.is_active, "dispatch_mode": store.dispatch_mode,
        "store_health": summary.store_health if summary is not None else "UNKNOWN", **data,
        "oldest_pending_at": summary.oldest_pending_at.isoformat() if summary is not None and summary.oldest_pending_at else None,
        "last_confirmed_update_at": (summary.last_confirmed_update_at.isoformat()
                                     if summary is not None and summary.last_confirmed_update_at else None),
        "is_exception": exception,
        # Od kdy trvá nejstarší rozdíl regál ↔ pokladna a cenová výjimka prodejny (SHELF_POS_MISMATCH = déle než
        # práh; SHELF_PRICES_MAY_BE_STALE = prodejna je offline a v pokladně už platí cena, kterou cenovky nemají).
        "oldest_shelf_pos_mismatch_at": oldest_mismatch.isoformat() if oldest_mismatch else None,
        "price_exception": service.price_exception_of(
            summary.store_health, summary.shelf_pos_mismatch_count, oldest_mismatch, now) if summary is not None else None,
        "compute_duration_ms": summary.compute_duration_ms if summary is not None else None,
        "computed_at": computed_at.isoformat() if computed_at else None, "stale": service.is_stale(computed_at, now),
    }


@router.get("/summary")
def list_store_summaries(
    health: str | None = Query(None, pattern="^(ONLINE|DEGRADED|OFFLINE|UNKNOWN)$"),
    has_open_incidents: bool | None = None, has_failed: bool | None = None, has_backoff: bool | None = None,
    exceptions_only: bool = False,
    mode: str | None = Query(None, pattern="^(LIVE|SHADOW|PAUSED)$"), has_price_mismatch: bool | None = None,
    has_compliance_issue: bool | None = None,
    region: str | None = Query(None, max_length=120), city: str | None = Query(None, max_length=120),
    limit: int = Query(PAGE_DEFAULT, ge=1, le=PAGE_MAX), offset: int = Query(0, ge=0),
    db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user),
):
    """
    Stránkovaný seznam `{items, total, limit, offset}` + stáří souhrnu. Řazení: offline -> degradované ->
    s incidenty -> se selháním -> ostatní, pak název. Filtry běží v SQL před stránkováním; `exceptions_only`
    nechá jen prodejny, které vyžadují pozornost. Dva dotazy na request bez ohledu na počet prodejen a zařízení.
    8A-2B-11: `mode` filtruje režim prodejny (LIVE / SHADOW / PAUSED), `has_price_mismatch` prodejny s otevřeným
    rozdílem cen proti pokladně.

    8A-2B-9B: `region` / `city` zúží seznam na skupinu z dashboardu (hodnota `__none__` = „Nezařazeno“) — stejný
    výraz, podle kterého `/api/dashboard/overview?group_by=` seskupuje, takže `total` = počet prodejen skupiny.
    Filtr se aplikuje UVNITŘ store scope: region, ve kterém uživatel žádnou prodejnu nemá, vrátí prázdný seznam.
    """
    scope = get_store_scope_ids(current)
    base = service.scoped(
        select(Summary, Store).join(Store, and_(Store.id == Summary.store_id, Store.tenant_id == Summary.tenant_id)),
        current.tenant_id, scope,
    )
    filters = []
    if health is not None:
        filters.append(Summary.store_health == health)
    if has_open_incidents is not None:
        filters.append((Summary.open_incidents > 0) if has_open_incidents else (Summary.open_incidents == 0))
    if has_failed is not None:
        filters.append((Summary.device_failed > 0) if has_failed else (Summary.device_failed == 0))
    if has_backoff is not None:
        filters.append((Summary.device_backoff > 0) if has_backoff else (Summary.device_backoff == 0))
    if exceptions_only:
        filters.append(service.is_exception())
    if has_compliance_issue is not None:
        # 8A-2B-11B: prodejny s cenovkou, která má výjimku zákonných náležitostí (kterýkoliv ze tří čítačů).
        issues = service.compliance_issue_total()
        filters.append((issues > 0) if has_compliance_issue else (issues == 0))
    if mode is not None:
        # 8A-2B-11: filtr režimu prodejny (souhrn nese kopii `stores.dispatch_mode`).
        filters.append(Summary.dispatch_mode == mode)
    if has_price_mismatch is not None:
        mismatch = (Summary.price_mismatch_count + Summary.shelf_pos_mismatch_count) > 0
        filters.append(mismatch if has_price_mismatch else ~mismatch)
    if region is not None:
        filters.append(service.group_filter("region", region))
    if city is not None:
        filters.append(service.group_filter("city", city))
    matching = func.count().filter(*filters) if filters else func.count()
    # Stáří se bere přes celý scope (ne jen přes vyfiltrované řádky): prázdný výsledek filtru není starý souhrn.
    total, computed_at = db.execute(base.with_only_columns(matching, func.min(Summary.computed_at))).one()
    rows = db.execute(
        base.where(*filters).order_by(service.severity_rank(), Store.name, Store.id).limit(limit).offset(offset)
    ).all()
    return {"items": [summary_out(summary, store) for summary, store in rows], "total": total, "limit": limit,
            "offset": offset, **service.freshness(computed_at)}


@router.get("/{store_id}/summary")
def get_store_summary(store_id: uuid.UUID, db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    """Souhrn jedné prodejny, její gateway s health a otevřeným incidentem, otevřené incidenty prodejny a
    `links` = pro každý čítač endpoint + parametry seznamu, který vrátí stejný počet řádků."""
    store = db.execute(select(Store).where(Store.tenant_id == current.tenant_id, Store.id == store_id)).scalar_one_or_none()
    if store is None:
        raise HTTPException(status_code=404, detail="Prodejna nenalezena")  # cizí tenant = stejné 404
    require_store_access(store_id, current, db)                              # stejný tenant mimo scope = 403
    summary = db.execute(select(Summary).where(Summary.tenant_id == current.tenant_id, Summary.store_id == store_id)).scalar_one_or_none()
    gateways = db.execute(select(Gateway).where(Gateway.tenant_id == current.tenant_id, Gateway.store_id == store_id)
                          .order_by(Gateway.name, Gateway.id)).scalars().all()
    gateway_incidents = open_incident_ids(db, current.tenant_id, "Gateway", [gateway.id for gateway in gateways])
    events = select(SystemEvent).where(
        SystemEvent.tenant_id == current.tenant_id, SystemEvent.store_id == store_id, SystemEvent.is_resolved.is_(False))
    visible = visible_events_clause(current)
    if visible is not None:
        events = events.where(visible)
    incidents = db.execute(events.order_by(SystemEvent.timestamp.desc()).limit(INCIDENT_LIMIT)).scalars().all()
    return {
        **summary_out(summary, store),
        "gateways": [{
            "id": str(gateway.id), "name": gateway.name, "kind": gateway.kind, "lifecycle_status": gateway.lifecycle_status,
            "health_status": gateway.health_status, "health_reason": gateway.health_reason,
            "health_changed_at": gateway.health_changed_at.isoformat() if gateway.health_changed_at else None,
            "last_seen_at": gateway.last_seen_at.isoformat() if gateway.last_seen_at else None,
            "open_incident_id": str(gateway_incidents[str(gateway.id)]) if str(gateway.id) in gateway_incidents else None,
        } for gateway in gateways],
        "incidents": [{
            "id": str(event.id), "timestamp": event.timestamp.isoformat(), "event_type": event.event_type,
            "severity": event.severity, "entity_type": event.entity_type, "entity_id": event.entity_id, "message": event.message,
        } for event in incidents],
        "links": service.counter_links(store.id),
        **{key: value for key, value in service.freshness(summary.computed_at if summary is not None else None).items()
           if key in ("age_seconds", "interval_seconds")},
    }
