import uuid

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.db.session import get_db
from app.core.deps import get_current_user, get_store_scope_ids, CurrentUser
from app.models.audit import AuditAction
from app.models.esl import ESLDevice, ESLStatus, SyncStatus, ESLUpdateJobItem
from app.models.integration import IntegrationSync
from app.models.audit import SystemEvent
from app.models.store_summary import COUNTERS
from app.models.store import Store
from app.services import dashboard_scope, store_summary_service
from app.services.audit_service import write_audit_log
from app.services.esl_update_service import get_pending_update_device_query
from app.services.event_access import (
    filter_visible_events,
    can_resolve_event, event_store_id, load_device_stores, visible_events_clause,
)
from app.services.notifications import EVENT_CATEGORY, category_for
from app.services.notification_service import resolve_event as notification_resolve_event

router = APIRouter(prefix="/api/dashboard", tags=["dashboard"])


def _visible_query(db: Session, current: CurrentUser):
    """
    NOTIFY-2: SQL scope filtr SystemEvent (dřív Python filtrování všech eventů tenantu).
    Stejná pravidla jako `event_access.can_view_event` (sdílený modul, RECOVERY-2).
    """
    q = db.query(SystemEvent).filter(SystemEvent.tenant_id == current.tenant_id)
    clause = visible_events_clause(current)
    return q if clause is None else q.filter(clause)


def _event_row(e: SystemEvent, current: CurrentUser, device_stores: dict) -> dict:
    return {
        "id": str(e.id), "timestamp": e.timestamp.isoformat(), "event_type": e.event_type,
        "category": category_for(e.event_type),
        "severity": e.severity, "entity_type": e.entity_type, "entity_id": e.entity_id,
        "store_id": str(e.store_id) if e.store_id else None,
        "message": e.message, "is_resolved": e.is_resolved, "payload": e.payload,
        "resolved_at": e.resolved_at.isoformat() if e.resolved_at else None,
        "resolved_by": str(e.resolved_by) if e.resolved_by else None,
        # RECOVERY-2: server-side rozhodnutí pro UI (stejná autorizace jako resolve endpoint).
        "can_resolve": (not e.is_resolved) and can_resolve_event(current, e, device_stores),
    }


def _note_view_as(db: Session, current: CurrentUser, store_id) -> None:
    """8A-2B-12A: „zobrazit jako prodejna“ je bezpečnostní událost VIEW_AS — jednou za 15 min na (uživatel, prodejna);
    dashboard se obnovuje každých 30 s a událost na každý dotaz by audit zahltila."""
    from app.core import rate_limit as rl
    from app.services import security_events

    try:
        first = rl.hit(f"sec:viewas:{current.user.id}:{store_id}", 1, 900).count == 1
    except rl.RateLimiterUnavailable:
        first = True
    if first:
        security_events.emit(
            db, security_events.VIEW_AS, tenant_id=current.tenant_id, user_id=current.user.id,
            user_display_name=current.user.full_name or current.user.email, entity_type="Store", entity_id=str(store_id),
            store_id=store_id, details={"view": "dashboard"},
        )


@router.get("/summary")
def summary(db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    # Store-scope (spec bod 6 zprávy — dashboard dřív filtroval jen tenant_id,
    # takže STORE_MANAGER/STORE_OPERATOR viděli agregáty napříč VŠEMI prodejnami
    # tenantu, ne jen svými). Stejná politika jako GET /api/esl
    # (app/api/routes/esl.py::_store_scope_read_filter), sdílená přes
    # `get_store_scope_ids` (app/core/deps.py).
    allowed_store_ids = get_store_scope_ids(current)

    # PERF-2D: všech šest ESL počtů jedním průchodem (COUNT ... FILTER) místo šesti COUNT dotazů.
    base = db.query(
        func.count(ESLDevice.id),
        func.count(ESLDevice.id).filter(ESLDevice.status == ESLStatus.ONLINE),
        func.count(ESLDevice.id).filter(ESLDevice.status == ESLStatus.OFFLINE),
        func.count(ESLDevice.id).filter(ESLDevice.status == ESLStatus.LOW_BATTERY),
        func.count(ESLDevice.id).filter(ESLDevice.status == ESLStatus.ERROR),
        func.count(ESLDevice.id).filter(ESLDevice.sync_status == SyncStatus.OUT_OF_SYNC),
    ).filter(ESLDevice.tenant_id == current.tenant_id)
    if allowed_store_ids is not None:
        base = base.filter(ESLDevice.store_id.in_(allowed_store_ids))
    total, online, offline, low_battery, errors, out_of_sync = base.one()
    # Počet ZAŘÍZENÍ, ne jobů — stejný dotaz (get_pending_update_device_query)
    # používá i GET /api/esl?pending_update=true, takže číslo na dashboard
    # kartě "Čekající aktualizace" vždy odpovídá počtu řádků, které se
    # zobrazí po prokliku (jeden job může mít víc položek/zařízení, takže
    # počet jobů a počet zařízení nejsou totéž).
    pending_q = get_pending_update_device_query(db, tenant_id=current.tenant_id)
    if allowed_store_ids is not None:
        pending_q = pending_q.join(ESLDevice, ESLDevice.id == ESLUpdateJobItem.esl_device_id).filter(
            ESLDevice.store_id.in_(allowed_store_ids)
        )
    pending = pending_q.count()
    last_sync = (
        db.query(IntegrationSync)
        .filter(IntegrationSync.tenant_id == current.tenant_id)
        .order_by(IntegrationSync.started_at.desc())
        .first()
    )
    unresolved_events = _visible_query(db, current).filter(SystemEvent.is_resolved == False).count()  # noqa: E712
    return {
        "esl_total": total, "esl_online": online, "esl_offline": offline,
        "esl_low_battery": low_battery, "esl_errors": errors, "esl_out_of_sync": out_of_sync,
        "pending_updates": pending,
        "last_erp_sync": last_sync.started_at.isoformat() if last_sync else None,
        "last_erp_sync_status": last_sync.status.value if last_sync else None,
        "unresolved_events": unresolved_events,
    }


def _blocks(data: dict) -> dict:
    """Store-level bloky (prodejny / ESL / gateway) z jednoho řádku součtů — stejný tvar pro celek i pro skupinu."""
    count = {name: int(data[name]) for name in COUNTERS}
    return {
        "stores": {
            "total": data["stores_total"], "healthy": data["stores_online"], "degraded": data["stores_degraded"],
            "offline": data["stores_offline"], "unknown": data["stores_unknown"], "exceptions": data["stores_exceptions"],
            # 8A-2B-11: prodejny mimo LIVE (na hardware se nic neodesílá).
            "shadow": data.get("stores_shadow", 0), "paused": data.get("stores_paused", 0),
        },
        "esl": {
            "total": count["device_total"], "confirmed": count["device_in_sync"], "pending": count["device_pending"],
            "unconfirmed": count["device_unconfirmed"], "drift": count["device_drift"], "failed": count["device_failed"],
            "backoff": count["device_backoff"], "unreachable": count["device_unreachable"],
        },
        "gateways": {
            "total": count["gateways_total"], "online": count["gateways_online"], "degraded": count["gateways_degraded"],
            "offline": count["gateways_offline"],
        },
        "open_incidents": count["open_incidents"], "waiting_connectivity_ops": count["waiting_connectivity_ops"],
        "counters": count,
    }


@router.get("/overview")
def overview(
    group_by: str = Query("none", pattern="^(region|city|none)$"), as_store: uuid.UUID | None = None,
    db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user),
):
    """
    8A-2B-9: přehled pro dashboard z PERSISTED souhrnů prodejen (`store_operational_summary`) — žádný dotaz nad
    `esl_devices` ani `hardware_operations`, počet dotazů nezávisí na počtu zařízení ani prodejen.

    Klíče `esl_*`, `pending_updates`, `last_erp_sync*` a `unresolved_events` mají stejný význam jako u
    `/summary` (KPI karty); čísla zařízení jsou ale z posledního přepočtu (`computed_at`, `stale`), ne živý
    COUNT. `stores` / `esl` / `gateways` nesou store-level pohled (§24). Store-scoped role dostane součet jen
    přes své prodejny; zařízení bez prodejny se počítají jen tenant-wide rolím — stejně jako u `/summary`.

    8A-2B-9B: odpověď nese `mode` (NETWORK | AREA | STORE | EMPTY) a `scope` (prodejny v rozsahu; u NETWORK jen
    počet) — rozsah určuje `dashboard_scope` z existujícího store scope. `group_by=region|city` přidá `groups`:
    součty po skupinách JEN nad prodejnami v rozsahu (skupina bez prodejny uživatele v odpovědi není).
    `as_store` („zobrazit jako prodejna“) zúží rozsah na jednu prodejnu: jen tenant-wide role (jinak 403),
    prodejna cizího tenantu 404; nic nezapisuje.
    """
    view = dashboard_scope.resolve(db, current, as_store)
    if view.viewing_as is not None:
        _note_view_as(db, current, view.viewing_as)
    data = store_summary_service.overview(db, current.tenant_id, view.scope)
    last_sync = (
        db.query(IntegrationSync)
        .filter(IntegrationSync.tenant_id == current.tenant_id)
        .order_by(IntegrationSync.started_at.desc())
        .first()
    )
    events = _visible_query(db, current).filter(SystemEvent.is_resolved == False)  # noqa: E712
    if view.viewing_as is not None:
        events = events.filter(SystemEvent.store_id == view.viewing_as)
    unresolved_events = events.count()
    blocks = _blocks(data)
    count = blocks["counters"]
    stores = None
    if view.store_ids:
        # Prodejny v rozsahu (STORE / AREA): počet je omezený přiřazením uživatele, ne velikostí sítě.
        stores = [
            {"id": str(row.id), "name": row.name, "city": row.city, "region": row.region}
            for row in db.execute(
                select(Store.id, Store.name, Store.city, Store.region)
                .where(Store.tenant_id == current.tenant_id, Store.id.in_(view.store_ids)).order_by(Store.name, Store.id)
            )
        ]
    groups = []
    if group_by != "none" and view.mode != dashboard_scope.MODE_EMPTY:
        for row in store_summary_service.groups(db, current.tenant_id, view.scope, group_by):
            key = row["group_key"]
            groups.append({
                "key": key if key is not None else store_summary_service.UNASSIGNED_KEY,
                "label": key if key is not None else store_summary_service.UNASSIGNED_LABEL, **_blocks(row),
            })
    single_store = next(iter(view.store_ids)) if view.mode == dashboard_scope.MODE_STORE else None
    return {
        **blocks,
        "oldest_pending_at": data["oldest_pending_at"].isoformat() if data["oldest_pending_at"] else None,
        "last_confirmed_update_at": data["last_confirmed_update_at"].isoformat() if data["last_confirmed_update_at"] else None,
        # KPI karty (stejné klíče a význam jako /summary).
        "esl_total": count["device_total"], "esl_online": count["device_online"], "esl_offline": count["device_offline"],
        "esl_low_battery": count["device_low_battery"], "esl_errors": count["device_error"],
        "esl_out_of_sync": count["device_out_of_sync"], "pending_updates": count["device_pending_update"],
        "last_erp_sync": last_sync.started_at.isoformat() if last_sync else None,
        "last_erp_sync_status": last_sync.status.value if last_sync else None,
        "unresolved_events": unresolved_events,
        # Ke každému čítači seznam, který vrátí stejný počet (`total`).
        "links": store_summary_service.counter_links(single_store),
        "mode": view.mode,
        "scope": {
            "mode": view.mode, "store_count": data["stores_total"], "stores": stores,
            "viewing_as": str(view.viewing_as) if view.viewing_as is not None else None,
        },
        "group_by": group_by, "groups": groups,
        **store_summary_service.freshness(data["computed_at"]),
    }


@router.get("/events")
def recent_events(
    limit: int = Query(50, ge=1, le=200), unresolved_only: bool = False,  # SEC-PROD-4: bounded
    db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user),
):
    """Provozní stav systému — poslední systémové události (spec bod 38). Scope filtr v SQL."""
    q = _visible_query(db, current)
    if unresolved_only:
        q = q.filter(SystemEvent.is_resolved == False)  # noqa: E712
    rows = q.order_by(SystemEvent.timestamp.desc()).limit(max(1, min(limit, 500))).all()
    device_stores = load_device_stores(db, current.tenant_id, rows)
    return [_event_row(e, current, device_stores) for e in rows]


@router.get("/events/page")
def events_page(
    limit: int = Query(25, ge=1, le=200), offset: int = Query(0, ge=0),
    status: str = Query("all", pattern="^(all|open|resolved)$"),
    severity: str | None = Query(None, pattern="^(INFO|WARNING|CRITICAL)$"),
    category: str | None = Query(None, pattern="^(DEVICE_HEALTH|UPDATE_FAILURE|INTEGRATION|SYSTEM)$"),
    event_type: str | None = Query(None, max_length=100),
    store_id: uuid.UUID | None = None,
    entity_type: str | None = Query(None, max_length=100), entity_id: str | None = Query(None, max_length=100),
    db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user),
):
    """NOTIFY-2: stránka všech událostí (stránkování + filtry), stejný SQL scope jako výše."""
    q = _visible_query(db, current)
    if status == "open":
        q = q.filter(SystemEvent.is_resolved == False)  # noqa: E712
    elif status == "resolved":
        q = q.filter(SystemEvent.is_resolved == True)  # noqa: E712
    if severity:
        q = q.filter(SystemEvent.severity == severity)
    if category:
        types = [t for t, c in EVENT_CATEGORY.items() if c == category]
        q = q.filter(SystemEvent.event_type.in_(types)) if category != "SYSTEM" else q.filter(
            SystemEvent.event_type.notin_(list(EVENT_CATEGORY)))
    if event_type:
        q = q.filter(SystemEvent.event_type == event_type)
    if store_id:
        q = q.filter(SystemEvent.store_id == store_id)
    if entity_type:  # 8A-2B-8: filtr podle rozsahu incidentu (Gateway / Store / ESLProviderConnection + id)
        q = q.filter(SystemEvent.entity_type == entity_type)
    if entity_id:
        q = q.filter(SystemEvent.entity_id == entity_id)
    total = q.count()
    rows = q.order_by(SystemEvent.timestamp.desc()).offset(offset).limit(limit).all()
    device_stores = load_device_stores(db, current.tenant_id, rows)
    return {"total": total, "limit": limit, "offset": offset,
            "items": [_event_row(e, current, device_stores) for e in rows]}


def _event_out(e: SystemEvent) -> dict:
    return {
        "id": str(e.id), "is_resolved": e.is_resolved,
        "resolved_at": e.resolved_at.isoformat() if e.resolved_at else None,
        "resolved_by": str(e.resolved_by) if e.resolved_by else None,
    }


@router.post("/events/{event_id}/resolve")
def resolve_event(
    event_id: uuid.UUID, request: Request, db: Session = Depends(get_db),
    current: CurrentUser = Depends(get_current_user),
):
    """
    Ruční vyřešení SystemEvent. RECOVERY-2 autorizace (sdílená s event listem,
    app/services/event_access.py):
      - `event_id` je UUID (nevalidní -> 422),
      - event hledán v tenantu uživatele: neexistující i cross-tenant -> 404,
      - ESLDevice/Store event: ESL_UPDATE + prodejna (server-side) ve scope, jinak 403,
      - Integration event: INTEGRATION_MANAGE, jinak 403,
      - neznámá/chybějící entita: jen SUPER_ADMIN/TENANT_ADMIN (fail closed), jinak 403.
    Idempotentní: už vyřešený event -> 200 s PŮVODNÍMI metadaty, bez dalšího auditu.
    Audit EVENT_RESOLVED jen při skutečném přechodu false -> true; bez message/payload.
    """
    event = (
        db.query(SystemEvent)
        .filter(SystemEvent.tenant_id == current.tenant_id, SystemEvent.id == event_id)
        .first()
    )
    if event is None:
        raise HTTPException(status_code=404, detail="Událost nenalezena")

    device_stores = load_device_stores(db, current.tenant_id, [event])
    if not can_resolve_event(current, event, device_stores):
        # 8A-2B-12A: událost, kterou uživatel vůbec nevidí (cizí prodejna), se chová jako neexistující.
        if not filter_visible_events(db, current, [event])[0]:
            raise HTTPException(status_code=404, detail="Událost nenalezena")
        raise HTTPException(status_code=403, detail="Nemáte oprávnění vyřešit tuto událost")

    if event.is_resolved:
        return {**_event_out(event), "detail": "Událost již byla vyřešena"}

    notification_resolve_event(db, event, commit=False, resolved_by=current.user.id)
    write_audit_log(
        db, tenant_id=current.tenant_id, action=AuditAction.EVENT_RESOLVED, user_id=current.user.id,
        entity_type="SystemEvent", entity_id=str(event.id), store_id=event_store_id(event, device_stores),
        source="MANUAL", ip_address=request.client.host if request.client else None,
        request_id=getattr(request.state, "request_id", None), commit=False,
        details={
            "event_type": event.event_type, "severity": event.severity,
            "event_entity_type": event.entity_type, "event_entity_id": event.entity_id,
            "resolution": "MANUAL",
        },
    )
    db.commit()
    db.refresh(event)
    return {**_event_out(event), "detail": "Událost označena jako vyřešená"}
