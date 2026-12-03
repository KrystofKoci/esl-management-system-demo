"""
8A-2B-4: správa gateway — store-scoped konektivita, přes kterou se ESL dosahují.

RBAC (existující model, žádný nový):
- ČTENÍ: každý přihlášený uživatel v rámci svého store scope (`get_store_scope_ids`, stejná politika
  jako seznam ESL). Mimo scope 403, cizí tenant 404.
- ZMĚNY (create/patch/delete/disable/enable/retire/probe): jen `integration:manage`, tedy tenant
  administrátoři. Zda smí gateway vypnout STORE_MANAGER, je v architektuře otevřené rozhodnutí —
  tady se záměrně NEuděluje.

Odpověď nenese config ani přihlašovací údaje connection — jen její ID.
"""
import uuid

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from sqlalchemy import false
from sqlalchemy.orm import Session

from app.core.deps import CurrentUser, get_current_user, get_store_scope_ids, require_permission, require_store_access
from app.db.session import get_db
from app.hardware.simulator_topology import is_system_gateway
from app.models.auth import PermissionCode
from app.models.hardware import Gateway
from app.services.gateway_health_service import open_incident_ids
from app.schemas.hardware import GatewayCreate, GatewayOut, GatewayPage, GatewayUpdate
from app.services import hardware_admin_service as service

router = APIRouter(prefix="/api/gateways", tags=["gateways"])
_admin = require_permission(PermissionCode.INTEGRATION_MANAGE)
PAGE_DEFAULT, PAGE_MAX = 50, 200


def _out(g: Gateway, open_incident_id=None) -> GatewayOut:
    return GatewayOut(
        id=g.id, tenant_id=g.tenant_id, store_id=g.store_id, provider_connection_id=g.provider_connection_id,
        name=g.name, kind=g.kind, model=g.model, external_id=g.external_id, serial_number=g.serial_number,
        lifecycle_status=g.lifecycle_status, health_status=g.health_status, last_seen_at=g.last_seen_at,
        # 8A-2B-8: health jako provozní stav + otevřený incident gateway (GATEWAY_OFFLINE / RECONCILIATION_STALLED).
        health_changed_at=g.health_changed_at, last_heartbeat_at=g.last_heartbeat_at, health_reason=g.health_reason,
        open_incident_id=open_incident_id,
        firmware_version=g.firmware_version, software_version=g.software_version, attributes=g.attributes or {},
        system_owned=is_system_gateway(g), enrolled_at=g.enrolled_at, disabled_at=g.disabled_at,
        retired_at=g.retired_at, created_at=g.created_at, updated_at=g.updated_at,
    )


@router.get("", response_model=GatewayPage)
def list_gateways(
    store_id: uuid.UUID | None = None, provider_connection_id: uuid.UUID | None = None,
    lifecycle_status: str | None = Query(None, pattern="^(PENDING|ENROLLED|ACTIVE|DISABLED|RETIRED)$"),
    health_status: str | None = Query(None, pattern="^(UNKNOWN|ONLINE|DEGRADED|OFFLINE)$"),
    limit: int = Query(PAGE_DEFAULT, ge=1, le=PAGE_MAX), offset: int = Query(0, ge=0),
    db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user),
):
    query = db.query(Gateway).filter(Gateway.tenant_id == current.tenant_id)
    scope = get_store_scope_ids(current)
    if store_id is not None:
        if scope is not None and store_id not in scope:
            query = query.filter(false())            # 8A-2B-12A: prodejna mimo rozsah = prázdný výsledek, jako neexistující
        query = query.filter(Gateway.store_id == store_id)
    elif scope is not None:
        query = query.filter(Gateway.store_id.in_(scope))
    if provider_connection_id is not None:
        query = query.filter(Gateway.provider_connection_id == provider_connection_id)
    if lifecycle_status is not None:
        query = query.filter(Gateway.lifecycle_status == lifecycle_status)
    if health_status is not None:
        query = query.filter(Gateway.health_status == health_status)
    rows = query.order_by(Gateway.store_id, Gateway.name, Gateway.id).limit(limit).offset(offset).all()
    incidents = open_incident_ids(db, current.tenant_id, "Gateway", [g.id for g in rows])  # jeden dotaz na stránku
    return GatewayPage(items=[_out(g, incidents.get(str(g.id))) for g in rows], total=query.count(), limit=limit, offset=offset)


@router.post("", response_model=GatewayOut, status_code=201)
def create_gateway(payload: GatewayCreate, request: Request, db: Session = Depends(get_db),
                   current: CurrentUser = Depends(_admin)):
    return _out(service.create_gateway(db, current, payload, request))


@router.get("/{gateway_id}", response_model=GatewayOut)
def get_gateway(gateway_id: uuid.UUID, db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    gateway = service.get_gateway(db, current, gateway_id)  # cizí tenant = 404
    require_store_access(gateway.store_id, current, db, not_found="Gateway nenalezena")     # stejný tenant mimo scope = 403
    return _out(gateway, open_incident_ids(db, current.tenant_id, "Gateway", [gateway.id]).get(str(gateway.id)))


@router.patch("/{gateway_id}", response_model=GatewayOut)
def update_gateway(gateway_id: uuid.UUID, payload: GatewayUpdate, request: Request, db: Session = Depends(get_db),
                   current: CurrentUser = Depends(_admin)):
    return _out(service.update_gateway(db, current, gateway_id, payload, request))


@router.delete("/{gateway_id}", status_code=204)
def delete_gateway(gateway_id: uuid.UUID, request: Request, db: Session = Depends(get_db),
                   current: CurrentUser = Depends(_admin)):
    service.delete_gateway(db, current, gateway_id, request)
    return Response(status_code=204)


@router.post("/{gateway_id}/disable", response_model=GatewayOut)
def disable_gateway(gateway_id: uuid.UUID, request: Request, db: Session = Depends(get_db),
                    current: CurrentUser = Depends(_admin)):
    return _out(service.gateway_action(db, current, gateway_id, "disable", request))


@router.post("/{gateway_id}/enable", response_model=GatewayOut)
def enable_gateway(gateway_id: uuid.UUID, request: Request, db: Session = Depends(get_db),
                   current: CurrentUser = Depends(_admin)):
    return _out(service.gateway_action(db, current, gateway_id, "enable", request))


@router.post("/{gateway_id}/retire", response_model=GatewayOut)
def retire_gateway(gateway_id: uuid.UUID, request: Request, db: Session = Depends(get_db),
                   current: CurrentUser = Depends(_admin)):
    return _out(service.gateway_action(db, current, gateway_id, "retire", request))


@router.post("/{gateway_id}/probe")
def probe_gateway(gateway_id: uuid.UUID, db: Session = Depends(get_db), current: CurrentUser = Depends(_admin)):
    """Ruční probe jedné gateway přes registrovaný adaptér; bez podpory adaptéru 409 NOT_SUPPORTED."""
    return service.probe_gateway(db, current, gateway_id)
