"""
8A-2B-4: správa ESL provider connection — administrativní konfigurace infrastruktury.

RBAC: VŠE vyžaduje `integration:manage` (existující oprávnění; mají ho jen tenant-scoped
SUPER_ADMIN/TENANT_ADMIN). Store-scoped role se k endpointům, configu ani metadatům přihlašovacích
údajů nedostanou (403). Cizí tenant = 404 (žádný existence oracle).

Odpovědi nesou `credentials_configured`, NIKDY credential_ref ani tajemství.
"""
import uuid

from fastapi import APIRouter, Depends, Query, Request, Response
from sqlalchemy.orm import Session

from app.core.deps import CurrentUser, require_permission
from app.db.session import get_db
from app.hardware.display_state import effective_required_level
from app.hardware.simulator_topology import is_system_connection
from app.models.auth import PermissionCode
from app.models.hardware import ESLProviderConnection
from app.schemas.hardware import (
    ProviderConnectionCreate, ProviderConnectionOut, ProviderConnectionPage, ProviderConnectionUpdate,
)
from app.services import hardware_admin_service as service

router = APIRouter(prefix="/api/provider-connections", tags=["provider-connections"])
_admin = require_permission(PermissionCode.INTEGRATION_MANAGE)
PAGE_DEFAULT, PAGE_MAX = 50, 200


def _out(c: ESLProviderConnection) -> ProviderConnectionOut:
    return ProviderConnectionOut(
        id=c.id, tenant_id=c.tenant_id, store_id=c.store_id, name=c.name, adapter_key=c.adapter_key,
        connection_mode=c.connection_mode, endpoint=c.endpoint, config=c.config or {}, admin_state=c.admin_state,
        circuit_state=c.circuit_state, last_ok_at=c.last_ok_at, last_error_class=c.last_error_class,
        credentials_configured=c.credential_ref is not None, system_owned=is_system_connection(c),
        required_confirmation_level=c.required_confirmation_level,
        effective_required_confirmation_level=effective_required_level(c.required_confirmation_level).value,
        created_at=c.created_at, updated_at=c.updated_at,
    )


@router.get("", response_model=ProviderConnectionPage)
def list_connections(
    store_id: uuid.UUID | None = None, adapter_key: str | None = Query(None, max_length=50),
    connection_mode: str | None = Query(None, max_length=32), admin_state: str | None = Query(None, pattern="^(ENABLED|DISABLED)$"),
    limit: int = Query(PAGE_DEFAULT, ge=1, le=PAGE_MAX), offset: int = Query(0, ge=0),
    db: Session = Depends(get_db), current: CurrentUser = Depends(_admin),
):
    query = db.query(ESLProviderConnection).filter(ESLProviderConnection.tenant_id == current.tenant_id)
    if store_id is not None:
        query = query.filter(ESLProviderConnection.store_id == store_id)
    if adapter_key is not None:
        query = query.filter(ESLProviderConnection.adapter_key == adapter_key)
    if connection_mode is not None:
        query = query.filter(ESLProviderConnection.connection_mode == connection_mode)
    if admin_state is not None:
        query = query.filter(ESLProviderConnection.admin_state == admin_state)
    rows = query.order_by(ESLProviderConnection.name, ESLProviderConnection.id).limit(limit).offset(offset).all()
    return ProviderConnectionPage(items=[_out(c) for c in rows], total=query.count(), limit=limit, offset=offset)


@router.post("", response_model=ProviderConnectionOut, status_code=201)
def create_connection(payload: ProviderConnectionCreate, request: Request, db: Session = Depends(get_db),
                      current: CurrentUser = Depends(_admin)):
    return _out(service.create_connection(db, current, payload, request))


@router.get("/{connection_id}", response_model=ProviderConnectionOut)
def get_connection(connection_id: uuid.UUID, db: Session = Depends(get_db), current: CurrentUser = Depends(_admin)):
    return _out(service.get_connection(db, current, connection_id))


@router.patch("/{connection_id}", response_model=ProviderConnectionOut)
def update_connection(connection_id: uuid.UUID, payload: ProviderConnectionUpdate, request: Request,
                      db: Session = Depends(get_db), current: CurrentUser = Depends(_admin)):
    return _out(service.update_connection(db, current, connection_id, payload, request))


@router.delete("/{connection_id}", status_code=204)
def delete_connection(connection_id: uuid.UUID, request: Request, db: Session = Depends(get_db),
                      current: CurrentUser = Depends(_admin)):
    service.delete_connection(db, current, connection_id, request)
    return Response(status_code=204)


@router.post("/{connection_id}/enable", response_model=ProviderConnectionOut)
def enable_connection(connection_id: uuid.UUID, request: Request, db: Session = Depends(get_db),
                      current: CurrentUser = Depends(_admin)):
    """Povolí connection — až po kontrole adaptéru, režimu, configu a dostupnosti přihlašovacích údajů."""
    return _out(service.set_connection_state(db, current, connection_id, True, request))


@router.post("/{connection_id}/disable", response_model=ProviderConnectionOut)
def disable_connection(connection_id: uuid.UUID, request: Request, db: Session = Depends(get_db),
                       current: CurrentUser = Depends(_admin)):
    """Vypne connection: nové hardware I/O přes ni se zastaví ještě před adaptérem (řízená chyba, ne výpadek sítě)."""
    return _out(service.set_connection_state(db, current, connection_id, False, request))


@router.post("/{connection_id}/validate")
def validate_connection(connection_id: uuid.UUID, db: Session = Depends(get_db), current: CurrentUser = Depends(_admin)):
    """Kontrola konfigurace bez síťového I/O a beze změny stavu. Neříká nic o fyzické konektivitě."""
    return service.validate_connection(service.get_connection(db, current, connection_id), current.tenant_id)


@router.post("/{connection_id}/probe")
def probe_connection(connection_id: uuid.UUID, db: Session = Depends(get_db), current: CurrentUser = Depends(_admin)):
    """Ruční probe přes registrovaný adaptér nad ULOŽENOU connection (tělo požadavku se nepřijímá).
    Adaptér bez health observation = 409 NOT_SUPPORTED. Nic se nezapisuje."""
    return service.probe_connection(db, current, connection_id)
