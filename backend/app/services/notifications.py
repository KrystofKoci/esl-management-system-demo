"""
NOTIFY-2: kategorie, preference, CENTRÁLNÍ recipient resolver a zápis do outboxu.

Tok:  emit_event (notification_service) -> SystemEvent + `enqueue_event_notifications`
      ve STEJNÉ DB transakci (savepoint) -> řádky `notification_deliveries`:
        IN_APP  = per-user notifikace, vzniká rovnou SENT (read_at = per-user stav)
        EMAIL   = agregovaný digest (tenant, store, kategorie, příjemce), PENDING;
                  odesílá ho výhradně Celery dispatcher mimo business transakci.
Žádné SMTP volání zde. Autorizace příjemce = stejná pravidla jako event list/resolve
(`event_access.can_view_event`), znovu ověřená dispatcherem těsně před odesláním.
"""
from __future__ import annotations

import logging
import uuid
from datetime import datetime, timedelta, timezone

from sqlalchemy import case, func, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session, selectinload

from app.core.config import settings
from app.core.deps import CurrentUser, get_store_scope_ids
from app.models.audit import SystemEvent
from app.models.auth import PermissionCode, Role, User
from app.models.esl import ESLDevice
from app.models.notification import NotificationDelivery, NotificationPreference
from app.services.event_access import (
    TENANT_WIDE_ROLES, can_view_event, current_user_for, has_permission, load_device_stores,
)

logger = logging.getLogger(__name__)

CHANNEL_IN_APP = "IN_APP"
CHANNEL_EMAIL = "EMAIL"
CHANNELS = (CHANNEL_IN_APP, CHANNEL_EMAIL)

CATEGORIES = ("DEVICE_HEALTH", "UPDATE_FAILURE", "INTEGRATION", "SYSTEM")
CATEGORY_LABELS = {
    "DEVICE_HEALTH": "Stav zařízení",
    "UPDATE_FAILURE": "Selhání aktualizací",
    "INTEGRATION": "Integrace (ERP)",
    "SYSTEM": "Systém",
}
SEVERITIES = ("INFO", "WARNING", "CRITICAL")
SEVERITY_RANK = {s: i for i, s in enumerate(SEVERITIES)}

EVENT_CATEGORY = {
    "ESL_OFFLINE": "DEVICE_HEALTH", "DEVICE_ONLINE_RECOVERED": "DEVICE_HEALTH",
    "LOW_BATTERY": "DEVICE_HEALTH", "BATTERY_RECOVERED": "DEVICE_HEALTH",
    "GATEWAY_OFFLINE": "DEVICE_HEALTH", "DEVICE_RECOVERED": "DEVICE_HEALTH",
    "STORE_OFFLINE": "DEVICE_HEALTH", "PROVIDER_UNAVAILABLE": "DEVICE_HEALTH", "RECONCILIATION_STALLED": "DEVICE_HEALTH",
    "DEVICE_FAILURE_SURGE": "UPDATE_FAILURE",
    "UPDATE_FAILED": "UPDATE_FAILURE", "UPDATE_RETRY_EXHAUSTED": "UPDATE_FAILURE",
    "PRICE_MISMATCH": "UPDATE_FAILURE",
    "ERP_SYNC_FAILED": "INTEGRATION",
}

# Krátké titulky bez cen/EAN/produktových dat (message eventu se ukazuje jen v aplikaci).
EVENT_TITLES = {
    "ESL_OFFLINE": "Zařízení offline",
    "GATEWAY_OFFLINE": "Gateway offline", "STORE_OFFLINE": "Prodejna offline",
    "PROVIDER_UNAVAILABLE": "Provider není dostupný", "DEVICE_FAILURE_SURGE": "Hromadné selhání zařízení",
    "RECONCILIATION_STALLED": "Dohánění po obnově nepostupuje",
    "LOW_BATTERY": "Nízká baterie",
    "UPDATE_FAILED": "Aktualizace ESL selhala",
    "PRICE_MISMATCH": "Neshoda zobrazené ceny",
    "ERP_SYNC_FAILED": "Synchronizace ERP selhala",
    "GATEWAY_OFFLINE": "Gateway offline",
}

EMAIL_MAX_ATTEMPTS = 5


def category_for(event_type: str) -> str:
    return EVENT_CATEGORY.get(event_type, "SYSTEM")


def severity_at_least(severity: str, minimum: str) -> bool:
    return SEVERITY_RANK.get(severity, 0) >= SEVERITY_RANK.get(minimum, 0)


def default_preference(role_name: str, channel: str, category: str) -> tuple[bool, str]:
    """
    Bezpečné defaulty (bez uloženého řádku). EMAIL: VŽDY vypnuto, dokud si ho uživatel
    explicitně nezapne. IN_APP: READ_ONLY jen CRITICAL, ostatní WARNING+ (scope řeší
    resolver — store-scoped role dostanou jen vlastní prodejny, SYSTEM jen admin).
    """
    if channel == CHANNEL_EMAIL:
        return False, "CRITICAL"
    if role_name == "READ_ONLY":
        return True, "CRITICAL"
    return True, "WARNING"


def effective_preference(role_name: str, pref: NotificationPreference | None, channel: str, category: str) -> tuple[bool, str, bool]:
    """(enabled, min_severity, is_default)."""
    if pref is not None:
        return pref.enabled, pref.min_severity, False
    enabled, minimum = default_preference(role_name, channel, category)
    return enabled, minimum, True


def derive_store_id(db: Session, tenant_id: uuid.UUID, entity_type: str | None, entity_id: str | None) -> uuid.UUID | None:
    """Prodejna nového eventu v okamžiku vzniku (jen v tenantu eventu)."""
    if not entity_id:
        return None
    try:
        parsed = uuid.UUID(str(entity_id))
    except ValueError:
        return None
    if entity_type == "ESLDevice":
        device = db.get(ESLDevice, parsed)
        return device.store_id if device is not None and device.tenant_id == tenant_id else None
    if entity_type == "Store":
        from app.models.store import Store
        store = db.get(Store, parsed)
        return store.id if store is not None and store.tenant_id == tenant_id else None
    return None


def _tenant_users(db: Session, tenant_id: uuid.UUID) -> list[User]:
    return (
        db.query(User)
        .options(selectinload(User.role).selectinload(Role.permissions), selectinload(User.stores))
        .filter(User.tenant_id == tenant_id, User.is_active.is_(True))
        .all()
    )


def _preferences(db: Session, user_ids: list[uuid.UUID], channel: str, category: str) -> dict[uuid.UUID, NotificationPreference]:
    if not user_ids:
        return {}
    rows = db.query(NotificationPreference).filter(
        NotificationPreference.user_id.in_(user_ids),
        NotificationPreference.channel == channel,
        NotificationPreference.category == category,
    ).all()
    return {r.user_id: r for r in rows}


# 8A-SCALE-1G (ADR 8A-SCALE-1G/10): klíč v `Session.info` — volající, který v JEDNÉ krátké transakci zakládá víc incidentů
# (poll po částech), tam vloží {}; uživatelé tenantu a jejich preference se pak v té transakci načtou jednou.
RECIPIENT_CACHE = "notifications.recipient_cache"


def resolve_recipients(db: Session, event: SystemEvent, channel: str) -> list[User]:
    """
    JEDINÝ výběr příjemců. Tenant = tenant eventu (žádný cross-tenant fan-out, ani pro
    SUPER_ADMIN), scope/oprávnění = `can_view_event` (event.store_id vs. AKTUÁLNÍ
    User.stores, Integration -> INTEGRATION_MANAGE, neznámé -> jen tenant-wide role),
    pak preference + severity threshold.
    """
    category = category_for(event.event_type)
    cache = db.info.get(RECIPIENT_CACHE)
    loaded = cache.get((event.tenant_id, channel, category)) if cache is not None else None
    if loaded is None:
        users = _tenant_users(db, event.tenant_id)
        loaded = (users, _preferences(db, [u.id for u in users], channel, category))
        if cache is not None:
            cache[(event.tenant_id, channel, category)] = loaded
    users, prefs = loaded
    device_stores = load_device_stores(db, event.tenant_id, [event]) if event.store_id is None else {}
    recipients = []
    for user in users:
        ctx = current_user_for(user)
        if not can_view_event(ctx, event, device_stores):
            continue
        enabled, minimum, _ = effective_preference(user.role.name, prefs.get(user.id), channel, category)
        if enabled and severity_at_least(event.severity, minimum):
            recipients.append(user)
    return recipients


def recipient_still_allowed(db: Session, delivery: NotificationDelivery) -> tuple[bool, str]:
    """Re-check těsně před odesláním e-mailu (uživateli mohl být odebrán Store/role/preference)."""
    user = db.query(User).options(
        selectinload(User.role).selectinload(Role.permissions), selectinload(User.stores),
    ).filter(User.id == delivery.user_id).first()
    if user is None or not user.is_active or user.tenant_id != delivery.tenant_id:
        return False, "recipient inactive or not in tenant"
    if not user.email or "@" not in user.email:
        return False, "recipient has no e-mail address"
    ctx: CurrentUser = current_user_for(user)
    if ctx.role_name not in TENANT_WIDE_ROLES:
        if delivery.category == "INTEGRATION":
            if not has_permission(ctx, PermissionCode.INTEGRATION_MANAGE.value):
                return False, "recipient lost INTEGRATION_MANAGE"
        elif delivery.category == "SYSTEM":
            return False, "SYSTEM category is tenant-admin only"
        else:
            scope = get_store_scope_ids(ctx) or set()
            if delivery.store_id is None or delivery.store_id not in scope:
                return False, "recipient no longer has access to the store"
    pref = _preferences(db, [user.id], CHANNEL_EMAIL, delivery.category).get(user.id)
    enabled, minimum, _ = effective_preference(user.role.name, pref, CHANNEL_EMAIL, delivery.category)
    if not enabled or not severity_at_least(delivery.severity, minimum):
        return False, "recipient disabled e-mail for this category/severity"
    return True, ""


def _title(event: SystemEvent, kind: str) -> str:
    if kind == "ESCALATION":
        return "Aktualizace ESL selhává — automatické retry vyčerpány"
    if kind == "RESOLVED":
        # 8A-2B-11: oznámení o vyřešení incidentu (zatím jen PRICE_MISMATCH prodejny).
        return "Vyřešeno: " + EVENT_TITLES.get(event.event_type, event.event_type.replace("_", " ").capitalize())
    return EVENT_TITLES.get(event.event_type, event.event_type.replace("_", " ").capitalize())


def _add_in_app(db: Session, event: SystemEvent, user: User, kind: str, now: datetime) -> None:
    values = dict(
        id=uuid.uuid4(), tenant_id=event.tenant_id, user_id=user.id, system_event_id=event.id,
        store_id=event.store_id, channel=CHANNEL_IN_APP, category=category_for(event.event_type),
        severity=event.severity, kind=kind, title=_title(event, kind), group_key=None,
        dedupe_key=f"inapp:{kind}:{event.id}:{user.id}", event_count=1, status="SENT",
        attempts=0, max_attempts=1, created_at=now, updated_at=now, sent_at=now,
    )
    if kind == "INCIDENT":
        # Nový event ještě nemusí být flushnutý -> ORM (unit of work vloží SystemEvent první).
        db.add(NotificationDelivery(**values))
    else:
        # Eskalace nad existujícím eventem: idempotentní i při souběhu dvou workerů.
        db.execute(pg_insert(NotificationDelivery).values(**values).on_conflict_do_nothing())


def email_group_key(tenant_id, store_id, category: str, user_id) -> str:
    return f"{tenant_id}:{store_id or 'tenant'}:{category}:{user_id}"


def _upsert_email_digest(db: Session, event: SystemEvent, user: User, now: datetime) -> None:
    """
    Storm protection: nejvýš JEDEN PENDING digest na (tenant, store, kategorie, příjemce)
    — další události se jen přičtou (`event_count`). První odeslání až po agregačním okně,
    další digest skupiny nejdřív po cooldownu od posledního odeslaného.
    """
    category = category_for(event.event_type)
    group_key = email_group_key(event.tenant_id, event.store_id, category, user.id)
    last_sent = db.query(func.max(NotificationDelivery.sent_at)).filter(
        NotificationDelivery.group_key == group_key, NotificationDelivery.channel == CHANNEL_EMAIL,
        NotificationDelivery.status == "SENT",
    ).scalar()
    due = now + timedelta(seconds=settings.NOTIFY_EMAIL_WINDOW_SECONDS)
    if last_sent is not None:
        due = max(due, last_sent + timedelta(seconds=settings.NOTIFY_EMAIL_COOLDOWN_SECONDS))
    stmt = pg_insert(NotificationDelivery).values(
        id=uuid.uuid4(), tenant_id=event.tenant_id, user_id=user.id, system_event_id=None,
        store_id=event.store_id, channel=CHANNEL_EMAIL, category=category, severity=event.severity,
        kind="DIGEST", title=CATEGORY_LABELS[category], group_key=group_key,
        dedupe_key=f"email:{group_key}:{uuid.uuid4().hex}", event_count=1, status="PENDING",
        attempts=0, max_attempts=EMAIL_MAX_ATTEMPTS, next_attempt_at=due, created_at=now, updated_at=now,
    )
    stmt = stmt.on_conflict_do_update(
        index_elements=["group_key"],
        index_where=text("channel = 'EMAIL' AND status = 'PENDING'"),
        set_={
            "event_count": NotificationDelivery.event_count + 1,
            "severity": case((stmt.excluded.severity == "CRITICAL", "CRITICAL"), else_=NotificationDelivery.severity),
            "updated_at": now,
        },
    )
    db.execute(stmt)


def email_eligible(event: SystemEvent) -> bool:
    """INFO nikdy e-mailem; vše ostatní jen jako agregovaný digest (nikdy per-event)."""
    return settings.NOTIFY_EMAIL_ENABLED and event.severity != "INFO"


def enqueue_event_notifications(db: Session, event: SystemEvent, *, kind: str = "INCIDENT") -> None:
    """
    Zapíše in-app notifikace (+ případně e-mail digesty) pro NOVÝ otevřený incident nebo
    eskalaci. Volající zajišťuje, že běží ve stejné transakci jako SystemEvent.
    E-mailový kanál vypnutý na serveru = žádné EMAIL řádky ani síťová spojení.
    """
    now = datetime.now(timezone.utc)
    for user in resolve_recipients(db, event, CHANNEL_IN_APP):
        _add_in_app(db, event, user, kind, now)
    if email_eligible(event):
        for user in resolve_recipients(db, event, CHANNEL_EMAIL):
            _upsert_email_digest(db, event, user, now)


def safe_enqueue(db: Session, event: SystemEvent, *, kind: str = "INCIDENT") -> None:
    """
    Savepoint: chyba notifikační vrstvy se zaloguje, ale NEZMĚNÍ business operaci ani
    samotný SystemEvent (ten zůstává v transakci volajícího).
    """
    try:
        with db.begin_nested():
            enqueue_event_notifications(db, event, kind=kind)
    except Exception:  # noqa: BLE001
        logger.exception("notification_enqueue_failed", extra={
            "tenant_id": str(event.tenant_id), "system_event_id": str(event.id),
            "event_type": event.event_type, "kind": kind,
        })


def escalate_retry_exhausted(
    db: Session, event: SystemEvent, *, attempts: int, max_attempts: int, stage: str,
    job_id: str, job_item_id: str,
) -> bool:
    """
    UPDATE_RETRY_EXHAUSTED -> stav JEDINÉHO otevřeného UPDATE_FAILED incidentu.
    Při PRVNÍM vyčerpání v epizodě doplní payload (retry_exhausted, exhausted_at,
    attempts, stage, job/item) a vytvoří eskalační notifikace; další vyčerpání ve
    stejné epizodě (dokud je incident otevřený) už nic nevytvoří. Vrací True při eskalaci.
    """
    payload = dict(event.payload or {})
    if payload.get("retry_exhausted"):
        return False
    payload.update({
        "retry_exhausted": True, "exhausted_at": datetime.now(timezone.utc).isoformat(),
        "attempts": attempts, "max_attempts": max_attempts, "stage": stage,
        "job_id": job_id, "job_item_id": job_item_id,
    })
    event.payload = payload
    safe_enqueue(db, event, kind="ESCALATION")
    return True
