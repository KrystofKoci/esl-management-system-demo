import uuid

from fastapi import APIRouter, Depends, HTTPException, Request
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.db.session import get_db
from app.core.deps import get_current_user, require_permission, require_store_access, CurrentUser
from app.models.auth import PermissionCode, user_stores
from app.models.campaign import PromotionCampaignStore
from app.models.esl import ESLDevice
from app.models.store import Department, Store
from app.core.config import settings
from app.services import store_mode_lookup, store_summary_service
from app.services.gateway_health_service import store_health_map
from app.schemas.store import StoreCreate, StoreOut, StoreUpdate
from app.services.audit_service import write_audit_log
from app.models.audit import AuditAction

router = APIRouter(prefix="/api/stores", tags=["stores"])


def _out(s: Store, health: dict | None = None) -> StoreOut:
    return StoreOut(id=str(s.id), external_id=s.external_id, name=s.name, address=s.address,
                     city=s.city, region=s.region, postal_code=s.postal_code, gps_lat=s.gps_lat, gps_lng=s.gps_lng,
                     is_active=s.is_active, hardware_health=health, dispatch_mode=s.dispatch_mode,
                     dispatch_mode_changed_at=s.dispatch_mode_changed_at.isoformat() if s.dispatch_mode_changed_at else None)


def _get_tenant_store_or_404(db: Session, tenant_id, store_id: uuid.UUID) -> Store:
    s = db.query(Store).filter(Store.tenant_id == tenant_id, Store.id == store_id).first()
    if not s:
        raise HTTPException(status_code=404, detail="Prodejna nenalezena")
    return s


@router.get("", response_model=list[StoreOut])
def list_stores(db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    """
    ZMĚNA (manuální acceptance test — "READ_ONLY store scope"): tato funkce má
    VLASTNÍ hardcoded roli-check, ne sdílený `get_store_scope_ids`/
    `require_store_access` (app/core/deps.py) — proto musela dostat READ_ONLY
    přidané SAMOSTATNĚ, jinak by tu READ_ONLY zůstal tenant-wide i po opravě
    sdílených helperů a viděl by přes tento endpoint prodejny mimo svůj scope.
    """
    query = db.query(Store).filter(Store.tenant_id == current.tenant_id)
    if current.role_name in ("STORE_MANAGER", "STORE_OPERATOR", "READ_ONLY"):
        allowed = {s.id for s in current.user.stores}
        query = query.filter(Store.id.in_(allowed)) if allowed else query.filter(Store.id == None)  # noqa: E711
    stores = query.order_by(Store.name).all()
    health = store_health_map(db, [s.id for s in stores])  # 8A-2B-8: projekce z gateway, jeden dotaz na seznam
    return [_out(s, health.get(s.id)) for s in stores]


@router.post("", response_model=StoreOut, status_code=201)
def create_store(
    payload: StoreCreate, request: Request, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.STORE_WRITE)),
):
    # 8A-2B-11: nová prodejna vzniká ve výchozím režimu nasazení (STORE_DEFAULT_DISPATCH_MODE, výchozí LIVE).
    store = Store(tenant_id=current.tenant_id, dispatch_mode=settings.STORE_DEFAULT_DISPATCH_MODE, **payload.model_dump())
    db.add(store)
    db.flush()
    # 8A-2B-10: prodejna má souhrn hned (seznam "Stav prodejen" ji ukáže bez čekání na přepočet).
    store_summary_service.ensure_store_row(db, current.tenant_id, store.id, dispatch_mode=store.dispatch_mode)
    db.commit()
    store_mode_lookup.invalidate()
    db.refresh(store)
    write_audit_log(
        db, tenant_id=current.tenant_id, action=AuditAction.STORE_CREATED, user_id=current.user.id,
        user_display_name=current.user.full_name or current.user.email,
        entity_type="Store", entity_id=str(store.id), store_id=store.id, source="MANUAL",
        ip_address=request.client.host if request.client else None,
        new_value={"name": store.name, "external_id": store.external_id, "city": store.city},
    )
    return _out(store)


@router.get("/{store_id}", response_model=StoreOut)
def get_store(store_id: uuid.UUID, db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    """
    QA audit finding (list/detail asymmetry): `list_stores` výše je store-scoped
    pro STORE_MANAGER/STORE_OPERATOR/READ_ONLY, ale detail dřív filtroval jen
    tenant_id — šlo tedy přímým UUID načíst i prodejnu mimo `current.user.stores`.
    Stejný vzor jako `GET /api/esl/{device_id}` (app/api/routes/esl.py): nejdřív
    tenant-scoped 404, teprve pak `require_store_access` (existující helper,
    žádná paralelní implementace) — SUPER_ADMIN/TENANT_ADMIN beze změny
    tenant-wide; READ_ONLY je od "READ_ONLY store scope" opravy store-scoped
    stejně jako STORE_MANAGER/STORE_OPERATOR (viz require_store_access v
    app/core/deps.py).
    """
    s = _get_tenant_store_or_404(db, current.tenant_id, store_id)
    require_store_access(store_id, current, db)
    return _out(s)


@router.patch("/{store_id}", response_model=StoreOut)
def update_store(
    store_id: uuid.UUID, payload: StoreUpdate, request: Request, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.STORE_WRITE)),
):
    """
    STORE-BE-1 bod 4: `require_store_access` navíc k `require_permission
    (STORE_WRITE)` — dnes ji má jen SUPER_ADMIN/TENANT_ADMIN (kde je no-op
    bypass), ale endpoint zůstává bezpečný i kdyby STORE_WRITE dostala v
    budoucnu store-scoped role (stejný vzor jako create_department níže).
    """
    store = _get_tenant_store_or_404(db, current.tenant_id, store_id)
    require_store_access(store_id, current, db)

    changes = payload.model_dump(exclude_unset=True)
    old_value = {field: getattr(store, field) for field in changes}
    for field, value in changes.items():
        setattr(store, field, value)
    db.commit()
    db.refresh(store)
    write_audit_log(
        db, tenant_id=current.tenant_id, action=AuditAction.STORE_UPDATED, user_id=current.user.id,
        user_display_name=current.user.full_name or current.user.email,
        entity_type="Store", entity_id=str(store.id), store_id=store.id, source="MANUAL",
        ip_address=request.client.host if request.client else None,
        old_value=old_value, new_value=changes,
    )
    return _out(store)


@router.delete("/{store_id}", status_code=204)
def delete_store(
    store_id: uuid.UUID, request: Request, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.STORE_WRITE)),
):
    """
    STORE-BE-1 bod 5: konzervativní DELETE — žádný cascade. Kontroluje se
    KAŽDÁ tabulka, která má reálnou FK vazbu na `stores.id` (ověřeno bod-po-bodu
    proti modelům, viz STORE-UI-1 audit), MIMO `audit_logs.store_id` — ten je
    čistě historický (append-only), proto má migrace `b4c5d6e7f8a9`
    `ON DELETE SET NULL` a NESMÍ blokovat smazání prodejny.

    Dependency checky záměrně NEfiltrují tenant_id — FK blokuje smazání bez
    ohledu na tenant odkazujícího řádku, takže se ptáme na jakoukoli referenci.
    """
    store = _get_tenant_store_or_404(db, current.tenant_id, store_id)
    require_store_access(store_id, current, db)

    blockers = []
    if db.query(ESLDevice.id).filter(ESLDevice.store_id == store_id).first():
        blockers.append("přiřazená ESL zařízení")
    if db.query(Department.id).filter(Department.store_id == store_id).first():
        blockers.append("oddělení (departments)")
    if db.query(PromotionCampaignStore.campaign_id).filter(PromotionCampaignStore.store_id == store_id).first():
        blockers.append("přiřazené kampaně")
    if db.execute(select(user_stores.c.user_id).where(user_stores.c.store_id == store_id)).first():
        blockers.append("přiřazení uživatelé")
    if blockers:
        raise HTTPException(
            status_code=409,
            detail=f"Prodejnu nelze smazat — existují na ní závislé záznamy: {', '.join(blockers)}.",
        )

    snapshot = {"name": store.name, "external_id": store.external_id, "city": store.city, "is_active": store.is_active}
    db.delete(store)
    try:
        db.commit()
    except IntegrityError:
        # Pojistka pro souběžně přidanou referenci mezi checkem a commitem —
        # čitelné 409 místo raw IntegrityError/500, nic se nekaskáduje.
        db.rollback()
        raise HTTPException(status_code=409, detail="Prodejnu nelze smazat — existují na ni závislé záznamy.")
    # SEC-PROD-4: audit smazání (store_id FK už neexistuje -> id jen v entity_id).
    write_audit_log(
        db, tenant_id=current.tenant_id, action=AuditAction.STORE_DELETED, user_id=current.user.id,
        user_display_name=current.user.full_name or current.user.email,
        entity_type="Store", entity_id=str(store_id), source="MANUAL",
        ip_address=request.client.host if request.client else None, old_value=snapshot,
    )
    return None
