"""
RECOVERY-2: JEDINÉ serverové místo autorizace nad SystemEvent — sdílí ho
seznam událostí (`GET /api/dashboard/events`, počet v `/summary`) i
`POST /api/dashboard/events/{id}/resolve`, aby scope logika nemohla mezi
čtením a zápisem tiše divergovat.

Vidět (`can_view_event`) a vyřešit (`can_resolve_event`) jsou ZÁMĚRNĚ dvě
pravidla — viditelnost neimplikuje právo změny:

| entity_type   | vidět                                         | vyřešit                                  |
|---------------|-----------------------------------------------|------------------------------------------|
| ESLDevice     | prodejna zařízení (server-side) ve scope      | + ESL_UPDATE                             |
| Store         | ta prodejna ve scope                          | + ESL_UPDATE                             |
| Integration   | INTEGRATION_MANAGE (tenant-wide data ERP)     | INTEGRATION_MANAGE                       |
| jiné/chybějící| jen SUPER_ADMIN/TENANT_ADMIN (fail closed)    | jen SUPER_ADMIN/TENANT_ADMIN             |

SUPER_ADMIN/TENANT_ADMIN = tenant-wide (stejně jako `require_permission`/
`get_store_scope_ids` v app/core/deps.py). Prodejna ESLDevice eventu se vždy
dohledává server-side z `esl_devices` v tenantu uživatele (nikdy z klienta);
zařízení bez prodejny / smazané = jen tenant-wide role. Tenant izolaci řeší
volající dotazem `SystemEvent.tenant_id == current.tenant_id`.
"""
from __future__ import annotations

import uuid

from sqlalchemy import String, and_, cast, false, or_, select
from sqlalchemy.orm import Session

from app.core.deps import CurrentUser, get_store_scope_ids
from app.models.audit import SystemEvent
from app.models.auth import PermissionCode
from app.models.esl import ESLDevice

TENANT_WIDE_ROLES = ("SUPER_ADMIN", "TENANT_ADMIN")


def has_permission(current: CurrentUser, code: str) -> bool:
    """Stejná sémantika jako `require_permission` (tenant-wide role procházejí)."""
    return current.role_name in TENANT_WIDE_ROLES or code in current.permission_codes


def _parse_uuid(value: str | None) -> uuid.UUID | None:
    try:
        return uuid.UUID(str(value)) if value else None
    except ValueError:
        return None


def load_device_stores(db: Session, tenant_id: uuid.UUID, events: list[SystemEvent]) -> dict[str, uuid.UUID | None]:
    """entity_id -> store_id pro ESLDevice eventy (jedním dotazem, jen v tenantu)."""
    ids = {
        parsed for e in events
        if e.entity_type == "ESLDevice" and (parsed := _parse_uuid(e.entity_id)) is not None
    }
    if not ids:
        return {}
    rows = db.query(ESLDevice.id, ESLDevice.store_id).filter(
        ESLDevice.tenant_id == tenant_id, ESLDevice.id.in_(ids),
    ).all()
    return {str(device_id): store_id for device_id, store_id in rows}


# 8A-2B-10: typy entit, jejichž události patří PRODEJNĚ (`SystemEvent.store_id`) a vidí je role se store
# scope. Stejnou množinu počítá souhrn prodejny (store_summary_service: open_incidents), takže číslo
# v souhrnu = počet řádků, které uživatel v seznamu vidí. Gateway incident vzniká vždy s prodejnou gateway.
STORE_SCOPED_ENTITY_TYPES = ("ESLDevice", "Store", "Gateway")


def event_store_id(event: SystemEvent, device_stores: dict[str, uuid.UUID | None]) -> uuid.UUID | None:
    """
    Prodejna, ke které událost patří (pro scope i audit), nebo None.
    NOTIFY-2: `SystemEvent.store_id` (prodejna v okamžiku vzniku) je autoritativní;
    fallback na aktuální prodejnu zařízení jen pro starší eventy bez store_id
    (stejná pravidla jako SQL filtr `visible_events_clause`).
    """
    if event.entity_type in STORE_SCOPED_ENTITY_TYPES and event.store_id is not None:
        return event.store_id
    if event.entity_type == "ESLDevice":
        return device_stores.get(event.entity_id or "")
    if event.entity_type == "Store":
        return _parse_uuid(event.entity_id)
    return None


def _store_in_scope(current: CurrentUser, store_id: uuid.UUID | None) -> bool:
    scope = get_store_scope_ids(current)
    if scope is None:
        return True
    return store_id is not None and store_id in scope


def can_view_event(current: CurrentUser, event: SystemEvent, device_stores: dict) -> bool:
    if current.role_name in TENANT_WIDE_ROLES:
        return True
    if event.entity_type in STORE_SCOPED_ENTITY_TYPES:
        # Gateway bez store_id (nemá fallback na aktuální prodejnu) zůstává fail closed.
        return _store_in_scope(current, event_store_id(event, device_stores))
    if event.entity_type == "Integration":
        return has_permission(current, PermissionCode.INTEGRATION_MANAGE.value)
    return False  # neznámý/chybějící typ entity — fail closed


def can_resolve_event(current: CurrentUser, event: SystemEvent, device_stores: dict) -> bool:
    if current.role_name in TENANT_WIDE_ROLES:
        return True
    if event.entity_type in ("ESLDevice", "Store"):
        return (
            has_permission(current, PermissionCode.ESL_UPDATE.value)
            and _store_in_scope(current, event_store_id(event, device_stores))
        )
    if event.entity_type == "Integration":
        return has_permission(current, PermissionCode.INTEGRATION_MANAGE.value)
    return False


def filter_visible_events(db: Session, current: CurrentUser, events: list[SystemEvent]) -> tuple[list[SystemEvent], dict]:
    """Vrací (viditelné eventy, device->store mapu pro následné can_resolve_event)."""
    device_stores = load_device_stores(db, current.tenant_id, events)
    if current.role_name in TENANT_WIDE_ROLES:
        return events, device_stores
    return [e for e in events if can_view_event(current, e, device_stores)], device_stores


def visible_events_clause(current: CurrentUser):
    """
    NOTIFY-2: SQL ekvivalent `can_view_event` (seznam, počty, in-app feed) — filtr
    probíhá v DB, ne v Pythonu. None = tenant-wide role (bez dalšího omezení).
    Tenant podmínku (`SystemEvent.tenant_id == current.tenant_id`) přidává volající.
    """
    if current.role_name in TENANT_WIDE_ROLES:
        return None
    scope = list(get_store_scope_ids(current) or [])
    conditions = []
    if scope:
        conditions.append(and_(
            SystemEvent.entity_type.in_(STORE_SCOPED_ENTITY_TYPES), SystemEvent.store_id.in_(scope),
        ))
        # Starší ESLDevice eventy bez store_id: aktuální prodejna zařízení (jako event_store_id).
        conditions.append(and_(
            SystemEvent.entity_type == "ESLDevice", SystemEvent.store_id.is_(None),
            SystemEvent.entity_id.in_(
                select(cast(ESLDevice.id, String)).where(
                    ESLDevice.tenant_id == current.tenant_id, ESLDevice.store_id.in_(scope),
                )
            ),
        ))
        conditions.append(and_(
            SystemEvent.entity_type == "Store", SystemEvent.store_id.is_(None),
            SystemEvent.entity_id.in_([str(sid) for sid in scope]),
        ))
    if has_permission(current, PermissionCode.INTEGRATION_MANAGE.value):
        conditions.append(SystemEvent.entity_type == "Integration")
    return or_(*conditions) if conditions else false()


def current_user_for(user) -> CurrentUser:
    """Autorizační kontext pro libovolného uživatele (recipient resolver, re-check před odesláním)."""
    return CurrentUser(user=user, tenant_id=user.tenant_id, permission_codes={p.code for p in user.role.permissions})
