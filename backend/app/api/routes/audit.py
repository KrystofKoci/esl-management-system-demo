import uuid
from datetime import datetime

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import tuple_
from sqlalchemy.orm import Session

from app.db.session import get_db
from app.core.deps import require_permission, get_store_scope_ids, CurrentUser
from app.models.auth import PermissionCode
from app.models.audit import AuditAction, AuditLog
from app.models.audit import CATEGORY_SECURITY, SECURITY_ACTIONS
from sqlalchemy import not_, or_
from app.services.audit_service import InvalidAuditCursor, decode_audit_cursor, encode_audit_cursor

router = APIRouter(prefix="/api/audit", tags=["audit"])


def _filtered_query(
    db: Session, current: CurrentUser, *, date_from: datetime | None, date_to: datetime | None,
    user_id: uuid.UUID | None, store_id: uuid.UUID | None, entity_type: str | None, entity_id: str | None,
    action: str | None, source: str | None, success: bool | None, category: str | None = None,
):
    """
    Store-scope (spec bod 13 — "Tenant/store data nesmí unikat přes audit"):
    STORE_MANAGER má AUDIT_READ (viz seed.py ROLE_PERMISSION_MAP), ale bez
    tohoto filtru viděl audit záznamy VŠECH prodejen tenantu, ne jen svých —
    stejná store-scope politika jako GET /api/esl (`get_store_scope_ids`,
    app/core/deps.py). `AuditLog.store_id` je nullable (akce bez vazby na
    konkrétní prodejnu, např. USER_CREATED/TEMPLATE_CREATED) — `store_id=NULL`
    se pro store-scoped role vylučuje stejně jako NULL-store ESL zařízení
    (`.in_()` s NULL nikdy nesouhlasí), žádná asymetrie mezi entitami.
    PERF-2D: sdílené offset i cursor stránkováním, aby scope nemohl divergovat.
    """
    q = db.query(AuditLog).filter(AuditLog.tenant_id == current.tenant_id)
    allowed_store_ids = get_store_scope_ids(current)
    if allowed_store_ids is not None:
        q = q.filter(AuditLog.store_id.in_(allowed_store_ids))
    if date_from:
        q = q.filter(AuditLog.timestamp >= date_from)
    if date_to:
        q = q.filter(AuditLog.timestamp <= date_to)
    if user_id:
        q = q.filter(AuditLog.user_id == user_id)
    if store_id:
        q = q.filter(AuditLog.store_id == store_id)
    if entity_type:
        q = q.filter(AuditLog.entity_type == entity_type)
    if entity_id:
        q = q.filter(AuditLog.entity_id == entity_id)
    if action:
        q = q.filter(AuditLog.action == action)
    if source:
        q = q.filter(AuditLog.source == source)
    if success is not None:
        q = q.filter(AuditLog.success == success)
    if category is not None:
        # 8A-2B-12A: bezpečnostní událost = řádek s kategorií SECURITY nebo starší bezpečnostní akce (LOGIN, …),
        # která vznikla před zavedením sloupce — stávající řádky se nepřepisovaly.
        security = or_(AuditLog.category == CATEGORY_SECURITY, AuditLog.action.in_(sorted(SECURITY_ACTIONS)))
        q = q.filter(security if category == CATEGORY_SECURITY else not_(security))
    return q


def _security_fields(r: AuditLog) -> dict:
    security = r.category == CATEGORY_SECURITY or r.action.value in SECURITY_ACTIONS
    return {"category": CATEGORY_SECURITY if security else "AUDIT",
            "event_code": (r.event_code or r.action.value) if security else None}


def _row(r: AuditLog) -> dict:
    return {
        "id": str(r.id), "timestamp": r.timestamp.isoformat(), "user": r.user_display_name,
        "action": r.action.value, "entity_type": r.entity_type, "entity_id": r.entity_id,
        "store_id": str(r.store_id) if r.store_id else None, "old_value": r.old_value,
        "new_value": r.new_value, "source": r.source, "success": r.success, "details": r.details,
        **_security_fields(r),
    }


def _valid_action(action: str | None) -> str | None:
    """PERF-2D: neznámá akce = 422 (dřív 500 z castu na nativní Postgres ENUM `auditaction`)."""
    if action and action not in AuditAction.__members__:
        raise HTTPException(status_code=422, detail="Neznámá audit akce")
    return action


@router.get("")
def list_audit_logs(
    date_from: datetime | None = None, date_to: datetime | None = None,
    user_id: uuid.UUID | None = None, store_id: uuid.UUID | None = None,
    entity_type: str | None = None, entity_id: str | None = None,
    action: str | None = None, source: str | None = None, success: bool | None = None,
    category: str | None = Query(None, pattern="^(AUDIT|SECURITY)$"),
    limit: int = Query(100, ge=1, le=500), offset: int = Query(0, ge=0),  # SEC-PROD-4: bounded
    db: Session = Depends(get_db), current: CurrentUser = Depends(require_permission(PermissionCode.AUDIT_READ)),
):
    """
    Read-only. Žádný endpoint v systému nesmí umožnit UPDATE/DELETE audit záznamu (spec bod 20).

    Offset stránkování (zpětně kompatibilní kontrakt). Hlubokou historii čte GET /api/audit/page
    (keyset — cena nezávisí na hloubce). PERF-2D: pořadí má unikátní tiebreak `id`, takže offset
    stránky jsou deterministické i při shodném timestampu.
    """
    q = _filtered_query(
        db, current, date_from=date_from, date_to=date_to, user_id=user_id, store_id=store_id,
        entity_type=entity_type, entity_id=entity_id, action=_valid_action(action), source=source, success=success,
        category=category,
    )
    rows = q.order_by(AuditLog.timestamp.desc(), AuditLog.id.desc()).offset(offset).limit(limit).all()
    return [_row(r) for r in rows]


@router.get("/page")
def list_audit_page(
    date_from: datetime | None = None, date_to: datetime | None = None,
    user_id: uuid.UUID | None = None, store_id: uuid.UUID | None = None,
    entity_type: str | None = Query(None, max_length=100), entity_id: str | None = Query(None, max_length=100),
    action: str | None = None, source: str | None = Query(None, max_length=50), success: bool | None = None,
    category: str | None = Query(None, pattern="^(AUDIT|SECURITY)$"),
    limit: int = Query(50, ge=1, le=200), cursor: str | None = Query(None, max_length=200),
    db: Session = Depends(get_db), current: CurrentUser = Depends(require_permission(PermissionCode.AUDIT_READ)),
):
    """
    PERF-2D: keyset (cursor) stránkování audit historie — nejnovější první, pořadí VŽDY
    (timestamp DESC, id DESC) (žádné klientem řízené řazení). `cursor` = `next_cursor` z předchozí
    stránky; cena dotazu nezávisí na hloubce historie (index ix_audit_logs_tenant_timestamp_id).
    Bez `total` (COUNT nad statisíci řádků by byl dražší než samotná stránka) — `next_cursor=null`
    znamená konec historie. Stejný tenant/store scope a filtry jako GET /api/audit.
    """
    q = _filtered_query(
        db, current, date_from=date_from, date_to=date_to, user_id=user_id, store_id=store_id,
        entity_type=entity_type, entity_id=entity_id, action=_valid_action(action), source=source, success=success,
        category=category,
    )
    if cursor:
        try:
            after_ts, after_id = decode_audit_cursor(cursor)
        except InvalidAuditCursor:
            raise HTTPException(status_code=400, detail="Neplatný cursor") from None
        # Row comparison (timestamp, id) < (after_ts, after_id) = index range (ne OR filtr, který by
        # skenoval od začátku historie až k pozici cursoru).
        q = q.filter(tuple_(AuditLog.timestamp, AuditLog.id) < tuple_(after_ts, after_id))
    rows = q.order_by(AuditLog.timestamp.desc(), AuditLog.id.desc()).limit(limit + 1).all()
    has_more = len(rows) > limit
    rows = rows[:limit]
    next_cursor = encode_audit_cursor(rows[-1].timestamp, rows[-1].id) if has_more else None
    return {"items": [_row(r) for r in rows], "next_cursor": next_cursor, "limit": limit}


@router.get("/{audit_id}")
def get_audit_log(audit_id: uuid.UUID, db: Session = Depends(get_db), current: CurrentUser = Depends(require_permission(PermissionCode.AUDIT_READ))):
    q = db.query(AuditLog).filter(AuditLog.tenant_id == current.tenant_id, AuditLog.id == audit_id)
    allowed_store_ids = get_store_scope_ids(current)
    if allowed_store_ids is not None:
        q = q.filter(AuditLog.store_id.in_(allowed_store_ids))
    r = q.first()
    if not r:
        raise HTTPException(status_code=404, detail="Záznam nenalezen")
    return {
        "id": str(r.id), "timestamp": r.timestamp.isoformat(), "user": r.user_display_name,
        "action": r.action.value, "entity_type": r.entity_type, "entity_id": r.entity_id,
        "store_id": str(r.store_id) if r.store_id else None, "old_value": r.old_value,
        "new_value": r.new_value, "source": r.source, "ip_address": r.ip_address,
        "request_id": r.request_id, "success": r.success, "details": r.details,
        **_security_fields(r),
    }
