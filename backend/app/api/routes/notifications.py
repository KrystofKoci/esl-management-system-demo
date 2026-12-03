"""
NOTIFY-2: in-app notifikace a preference PŘIHLÁŠENÉHO uživatele.

Vše je omezené na (current.user.id, current.tenant_id). Feed/počty navíc znovu
aplikují SQL scope SystemEventu (`visible_events_clause`) — uživatel, kterému byla
odebrána prodejna, přestane vidět i starší notifikace té prodejny.
`read_at` je per-user stav notifikace; NIKDY nemění `SystemEvent.is_resolved`
(vyřešení incidentu = POST /api/dashboard/events/{id}/resolve).
"""
import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy import and_
from sqlalchemy.orm import Session

from app.core.config import settings
from app.core.deps import CurrentUser, get_current_user
from app.models.audit import AuditAction
from app.services.audit_service import write_audit_log
from app.db.session import get_db
from app.models.audit import SystemEvent
from app.models.notification import NotificationDelivery, NotificationPreference
from app.services.event_access import can_resolve_event, load_device_stores, visible_events_clause
from app.services.notifications import (
    CATEGORIES, CATEGORY_LABELS, CHANNEL_IN_APP, CHANNELS, SEVERITIES, effective_preference,
)

router = APIRouter(prefix="/api/notifications", tags=["notifications"])


def _feed_query(db: Session, current: CurrentUser):
    q = (
        db.query(NotificationDelivery, SystemEvent)
        .outerjoin(SystemEvent, SystemEvent.id == NotificationDelivery.system_event_id)
        .filter(
            NotificationDelivery.user_id == current.user.id,
            NotificationDelivery.tenant_id == current.tenant_id,
            NotificationDelivery.channel == CHANNEL_IN_APP,
        )
    )
    clause = visible_events_clause(current)
    if clause is not None:
        # Notifikace bez eventu (smazaný) vidí jen tenant-wide role; jinak aktuální scope eventu.
        q = q.filter(and_(SystemEvent.id.isnot(None), clause))
    return q


@router.get("/unread-count")
def unread_count(db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    count = _feed_query(db, current).filter(NotificationDelivery.read_at.is_(None)).count()
    return {"unread": count}


@router.get("")
def feed(
    limit: int = Query(20, ge=1, le=100), offset: int = Query(0, ge=0),
    read: str = Query("all", pattern="^(all|read|unread)$"),
    incident: str = Query("all", pattern="^(all|open|resolved)$"),
    severity: str | None = Query(None, pattern="^(INFO|WARNING|CRITICAL)$"),
    category: str | None = Query(None, pattern="^(DEVICE_HEALTH|UPDATE_FAILURE|INTEGRATION|SYSTEM)$"),
    store_id: uuid.UUID | None = None,
    db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user),
):
    q = _feed_query(db, current)
    if read == "unread":
        q = q.filter(NotificationDelivery.read_at.is_(None))
    elif read == "read":
        q = q.filter(NotificationDelivery.read_at.isnot(None))
    if incident == "open":
        q = q.filter(SystemEvent.is_resolved == False)  # noqa: E712
    elif incident == "resolved":
        q = q.filter(SystemEvent.is_resolved == True)  # noqa: E712
    if severity:
        q = q.filter(NotificationDelivery.severity == severity)
    if category:
        q = q.filter(NotificationDelivery.category == category)
    if store_id:
        q = q.filter(NotificationDelivery.store_id == store_id)
    total = q.count()
    rows = q.order_by(NotificationDelivery.created_at.desc()).offset(offset).limit(limit).all()
    events = [e for _, e in rows if e is not None]
    device_stores = load_device_stores(db, current.tenant_id, events)
    items = []
    for n, e in rows:
        items.append({
            "id": str(n.id), "created_at": n.created_at.isoformat(), "read_at": n.read_at.isoformat() if n.read_at else None,
            "kind": n.kind, "category": n.category, "severity": n.severity, "title": n.title,
            "store_id": str(n.store_id) if n.store_id else None,
            "event": None if e is None else {
                "id": str(e.id), "event_type": e.event_type, "message": e.message,
                "entity_type": e.entity_type, "entity_id": e.entity_id,
                "is_resolved": e.is_resolved, "resolved_at": e.resolved_at.isoformat() if e.resolved_at else None,
                "retry_exhausted": bool((e.payload or {}).get("retry_exhausted")),
                "can_resolve": (not e.is_resolved) and can_resolve_event(current, e, device_stores),
            },
        })
    return {"total": total, "limit": limit, "offset": offset, "items": items}


@router.post("/{notification_id}/read")
def mark_read(notification_id: uuid.UUID, db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    row = _feed_query(db, current).filter(NotificationDelivery.id == notification_id).first()
    if row is None:
        raise HTTPException(status_code=404, detail="Notifikace nenalezena")
    notification = row[0]
    if notification.read_at is None:
        notification.read_at = datetime.now(timezone.utc)
        db.commit()
    return {"id": str(notification.id), "read_at": notification.read_at.isoformat()}


@router.post("/read-all")
def mark_all_read(db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    now = datetime.now(timezone.utc)
    rows = _feed_query(db, current).filter(NotificationDelivery.read_at.is_(None)).all()
    for notification, _ in rows:
        notification.read_at = now
    db.commit()
    return {"marked": len(rows)}


class PreferenceIn(BaseModel):
    channel: str
    category: str
    enabled: bool
    min_severity: str


@router.get("/preferences")
def get_preferences(db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    stored = {
        (p.channel, p.category): p
        for p in db.query(NotificationPreference).filter(NotificationPreference.user_id == current.user.id).all()
    }
    items = []
    for channel in CHANNELS:
        for category in CATEGORIES:
            enabled, minimum, is_default = effective_preference(current.role_name, stored.get((channel, category)), channel, category)
            items.append({"channel": channel, "category": category, "category_label": CATEGORY_LABELS[category],
                          "enabled": enabled, "min_severity": minimum, "is_default": is_default})
    return {"email_server_enabled": settings.NOTIFY_EMAIL_ENABLED, "severities": list(SEVERITIES), "items": items}


@router.put("/preferences")
def put_preferences(body: list[PreferenceIn], db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    for item in body:
        if item.channel not in CHANNELS or item.category not in CATEGORIES or item.min_severity not in SEVERITIES:
            raise HTTPException(status_code=422, detail="Neplatný kanál, kategorie nebo severity")
    if len(body) > 50:
        raise HTTPException(status_code=422, detail="Příliš mnoho položek preferencí")
    changes = []
    for item in body:
        pref = db.query(NotificationPreference).filter(
            NotificationPreference.user_id == current.user.id,
            NotificationPreference.channel == item.channel, NotificationPreference.category == item.category,
        ).first()
        before = None if pref is None else {"enabled": pref.enabled, "min_severity": pref.min_severity}
        if pref is None:
            pref = NotificationPreference(tenant_id=current.tenant_id, user_id=current.user.id,
                                          channel=item.channel, category=item.category)
            db.add(pref)
        pref.enabled, pref.min_severity = item.enabled, item.min_severity
        after = {"enabled": item.enabled, "min_severity": item.min_severity}
        if before != after:
            changes.append({"channel": item.channel, "category": item.category, "old": before, "new": after})
    db.commit()
    if changes:
        # SEC-PROD-4: změna notifikačních preferencí (např. vypnutí CRITICAL upozornění) je auditovaná.
        write_audit_log(
            db, tenant_id=current.tenant_id, action=AuditAction.NOTIFICATION_PREFERENCES_UPDATED,
            user_id=current.user.id, user_display_name=current.user.full_name or current.user.email,
            entity_type="User", entity_id=str(current.user.id), source="MANUAL",
            new_value={"changes": changes},
        )
    return get_preferences(db, current)
