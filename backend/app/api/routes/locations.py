import uuid

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.db.session import get_db
from app.core.deps import get_current_user, require_permission, require_store_access, store_in_scope, CurrentUser
from app.models.audit import AuditAction
from app.services.audit_service import write_audit_log
from app.models.auth import PermissionCode
from app.models.esl import ESLDevice
from app.models.store import Department, Aisle, Shelf, ShelfPosition, Store
from app.schemas.location import (
    AISLE_NAME_MAX, DEPARTMENT_NAME_MAX, POSITION_LABEL_MAX, SHELF_NAME_MAX,
    LocationRename, ShelfPositionRename, ShelfRename,
)

router = APIRouter(prefix="/api/locations", tags=["locations"])


def _reject_blank(value: str, message: str, max_length: int) -> str:
    """Validace `name`/`label` query parametru na create endpointech. 422 —
    stejná sémantika jako Pydantic validace PATCH body (LocationRename atd.)
    a StoreCreate, aby klient dostal pro stejnou chybu stejný status."""
    value = value.strip()
    if not value:
        raise HTTPException(status_code=422, detail=message)
    if len(value) > max_length:
        raise HTTPException(status_code=422, detail=f"Hodnota je příliš dlouhá (max {max_length} znaků)")
    return value


def _delete_or_409(db: Session, obj, conflict_detail: str) -> None:
    """Pojistka pod explicitními dependency checky v DELETE endpointech: kdyby
    FK referenci přidal souběžný request mezi checkem a commitem (nebo nová
    tabulka, kterou checky zatím neznají), vrátí se čitelné 409 místo raw
    IntegrityError/500. Nic se nekaskáduje — FK zůstávají RESTRICT."""
    db.delete(obj)
    try:
        db.commit()
    except IntegrityError:
        db.rollback()
        raise HTTPException(status_code=409, detail=conflict_detail)


# Struktura je záměrně plochá a jednoduchá (spec bod 10: Store -> Department -> Aisle ->
# Shelf -> ShelfPosition -> ESL). CRUD je minimální — hlavní účel je poskytnout
# hierarchii pro ESL assignment flow ve frontendu (Store → Aisle → Shelf → Position → ESL → Product).

# QA audit finding (locations store isolation): read endpointy níže dřív filtrovaly
# jen tenant_id, takže STORE_MANAGER/STORE_OPERATOR mohli přečíst department/aisle/
# shelf/position hierarchii JAKÉKOLIV prodejny tenantu, ne jen svých. Oprava používá
# VÝHRADNĚ existující `require_store_access` (app/core/deps.py) — stejný bypass
# (SUPER_ADMIN/TENANT_ADMIN/READ_ONLY tenant-wide) i stejná store-scope politika
# jako zbytek aplikace, žádná paralelní implementace.
#
# `store_id` je na Department/Aisle/Shelf/ShelfPosition všude `nullable=False`
# (app/models/store.py) — NULL-store bypass tedy na této úrovni hierarchie
# strukturálně nemůže nastat.
#
# Pro vnořené úrovně (aisle/shelf/position) se vlastnící store_id dohledává přes
# CELÝ rodičovský řetězec (Aisle -> Department.store_id, Shelf -> Aisle -> Department,
# ShelfPosition endpoint bere shelf_id -> stejný řetězec) — nestačí zabezpečit jen
# nejvyšší úroveň, direct-ID na vnořeném zdroji nesmí store-scope obejít.
# Když rodič v tomto tenantu neexistuje, `_*_store_id` vrátí None a require_store_access
# se nevolá — výsledný seznam je stejně prázdný (žádný Aisle/Shelf/Position nemůže
# FK odkazovat na neexistujícího rodiče), beze změny dosavadního chování pro
# neexistující/cizí-tenant rodiče.


def _audit(db: Session, current: CurrentUser, action: AuditAction, entity_type: str, entity_id, store_id,
           *, old: dict | None = None, new: dict | None = None) -> None:
    """SEC-PROD-4: audit CRUD lokací (aktér, tenant, prodejna, entita, bezpečné old/new — jen názvy)."""
    write_audit_log(
        db, tenant_id=current.tenant_id, action=action, user_id=current.user.id,
        user_display_name=current.user.full_name or current.user.email,
        entity_type=entity_type, entity_id=str(entity_id), store_id=store_id, source="MANUAL",
        old_value=old, new_value=new,
    )


def _department_store_id(db: Session, tenant_id, department_id: uuid.UUID) -> uuid.UUID | None:
    row = db.query(Department.store_id).filter(Department.tenant_id == tenant_id, Department.id == department_id).first()
    return row[0] if row else None


def _aisle_store_id(db: Session, tenant_id, aisle_id: uuid.UUID) -> uuid.UUID | None:
    row = (
        db.query(Department.store_id)
        .join(Aisle, Aisle.department_id == Department.id)
        .filter(Aisle.tenant_id == tenant_id, Aisle.id == aisle_id)
        .first()
    )
    return row[0] if row else None


def _shelf_store_id(db: Session, tenant_id, shelf_id: uuid.UUID) -> uuid.UUID | None:
    row = (
        db.query(Department.store_id)
        .join(Aisle, Aisle.department_id == Department.id)
        .join(Shelf, Shelf.aisle_id == Aisle.id)
        .filter(Shelf.tenant_id == tenant_id, Shelf.id == shelf_id)
        .first()
    )
    return row[0] if row else None


@router.get("/stores/{store_id}/departments")
def list_departments(store_id: uuid.UUID, db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    require_store_access(store_id, current, db)
    rows = db.query(Department).filter(Department.tenant_id == current.tenant_id, Department.store_id == store_id).all()
    return [{"id": str(r.id), "name": r.name} for r in rows]


@router.post("/stores/{store_id}/departments", status_code=201)
def create_department(
    store_id: uuid.UUID, name: str, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.STORE_WRITE)),
):
    """
    STORE-BE-1 bod 1: parent (Store) se MUSÍ načíst tenant-scoped PŘED
    insertem — dřív šel `store_id` vložit bez ověření (žádný check, žádný FK
    tenant-safe — `ForeignKey("stores.id")` kontroluje jen existenci ID,
    ne vlastnictví tenantem), takže cizí-tenant nebo neexistující store_id
    buď tiše prošel (cizí tenant), nebo spadl na nezachycený DB
    IntegrityError/500 (neexistující). Tenant-scoped 404 řeší oba případy
    stejně bezpečně — cizí-tenant store_id vypadá jako "neexistuje" (žádný
    leak, že v jiném tenantu existuje). `require_store_access` navíc chrání
    proti store-scoped roli, i kdyby STORE_WRITE v budoucnu dostala.
    """
    name = _reject_blank(name, "Název nesmí být prázdný", DEPARTMENT_NAME_MAX)
    store = db.query(Store).filter(Store.tenant_id == current.tenant_id, Store.id == store_id).first()
    if not store:
        raise HTTPException(status_code=404, detail="Prodejna nenalezena")
    require_store_access(store_id, current, db)

    d = Department(tenant_id=current.tenant_id, store_id=store_id, name=name)
    db.add(d)
    db.commit()
    db.refresh(d)
    _audit(db, current, AuditAction.LOCATION_CREATED, "Department", d.id, store_id, new={"name": d.name})
    return {"id": str(d.id), "name": d.name}


@router.patch("/departments/{department_id}")
def update_department(
    department_id: uuid.UUID, payload: LocationRename, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.STORE_WRITE)),
):
    d = db.query(Department).filter(Department.tenant_id == current.tenant_id, Department.id == department_id).first()
    if not d:
        raise HTTPException(status_code=404, detail="Oddělení nenalezeno")
    require_store_access(d.store_id, current, db, not_found="Oddělení nenalezeno")
    old_name = d.name
    d.name = payload.name
    db.commit()
    db.refresh(d)
    _audit(db, current, AuditAction.LOCATION_UPDATED, "Department", d.id, d.store_id,
           old={"name": old_name}, new={"name": d.name})
    return {"id": str(d.id), "name": d.name}


@router.delete("/departments/{department_id}", status_code=204)
def delete_department(
    department_id: uuid.UUID, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.STORE_WRITE)),
):
    d = db.query(Department).filter(Department.tenant_id == current.tenant_id, Department.id == department_id).first()
    if not d:
        raise HTTPException(status_code=404, detail="Oddělení nenalezeno")
    require_store_access(d.store_id, current, db, not_found="Oddělení nenalezeno")
    if db.query(Aisle.id).filter(Aisle.department_id == department_id).first():
        raise HTTPException(status_code=409, detail="Oddělení nelze smazat — obsahuje uličky (aisles).")
    snapshot = (d.id, d.store_id, d.name)
    _delete_or_409(db, d, "Oddělení nelze smazat — existují na něj závislé záznamy.")
    _audit(db, current, AuditAction.LOCATION_DELETED, "Department", snapshot[0], snapshot[1], old={"name": snapshot[2]})
    return None


@router.get("/departments/{department_id}/aisles")
def list_aisles(department_id: uuid.UUID, db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    store_id = _department_store_id(db, current.tenant_id, department_id)
    if store_id is not None and not store_in_scope(store_id, current):
        return []                                 # 8A-2B-12A: rodič mimo rozsah = prázdný seznam, jako neexistující
    rows = db.query(Aisle).filter(Aisle.tenant_id == current.tenant_id, Aisle.department_id == department_id).all()
    return [{"id": str(r.id), "name": r.name} for r in rows]


@router.post("/departments/{department_id}/aisles", status_code=201)
def create_aisle(
    department_id: uuid.UUID, name: str, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.STORE_WRITE)),
):
    name = _reject_blank(name, "Název nesmí být prázdný", AISLE_NAME_MAX)
    store_id = _department_store_id(db, current.tenant_id, department_id)
    if store_id is None:
        raise HTTPException(status_code=404, detail="Oddělení nenalezeno")
    require_store_access(store_id, current, db, not_found="Oddělení nenalezeno")

    a = Aisle(tenant_id=current.tenant_id, department_id=department_id, name=name)
    db.add(a)
    db.commit()
    db.refresh(a)
    _audit(db, current, AuditAction.LOCATION_CREATED, "Aisle", a.id, store_id, new={"name": a.name})
    return {"id": str(a.id), "name": a.name}


@router.patch("/aisles/{aisle_id}")
def update_aisle(
    aisle_id: uuid.UUID, payload: LocationRename, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.STORE_WRITE)),
):
    a = db.query(Aisle).filter(Aisle.tenant_id == current.tenant_id, Aisle.id == aisle_id).first()
    if not a:
        raise HTTPException(status_code=404, detail="Ulička nenalezena")
    store_id = _aisle_store_id(db, current.tenant_id, aisle_id)
    require_store_access(store_id, current, db, not_found="Ulička nenalezena")
    old_name = a.name
    a.name = payload.name
    db.commit()
    db.refresh(a)
    _audit(db, current, AuditAction.LOCATION_UPDATED, "Aisle", a.id, store_id, old={"name": old_name}, new={"name": a.name})
    return {"id": str(a.id), "name": a.name}


@router.delete("/aisles/{aisle_id}", status_code=204)
def delete_aisle(
    aisle_id: uuid.UUID, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.STORE_WRITE)),
):
    a = db.query(Aisle).filter(Aisle.tenant_id == current.tenant_id, Aisle.id == aisle_id).first()
    if not a:
        raise HTTPException(status_code=404, detail="Ulička nenalezena")
    store_id = _aisle_store_id(db, current.tenant_id, aisle_id)
    require_store_access(store_id, current, db, not_found="Ulička nenalezena")
    if db.query(Shelf.id).filter(Shelf.aisle_id == aisle_id).first():
        raise HTTPException(status_code=409, detail="Uličku nelze smazat — obsahuje regály (shelves).")
    snapshot = (a.id, a.name)
    _delete_or_409(db, a, "Uličku nelze smazat — existují na ni závislé záznamy.")
    _audit(db, current, AuditAction.LOCATION_DELETED, "Aisle", snapshot[0], store_id, old={"name": snapshot[1]})
    return None


@router.get("/aisles/{aisle_id}/shelves")
def list_shelves(aisle_id: uuid.UUID, db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    store_id = _aisle_store_id(db, current.tenant_id, aisle_id)
    if store_id is not None and not store_in_scope(store_id, current):
        return []                                 # 8A-2B-12A: rodič mimo rozsah = prázdný seznam, jako neexistující
    rows = db.query(Shelf).filter(Shelf.tenant_id == current.tenant_id, Shelf.aisle_id == aisle_id).all()
    return [{"id": str(r.id), "name": r.name} for r in rows]


@router.post("/aisles/{aisle_id}/shelves", status_code=201)
def create_shelf(
    aisle_id: uuid.UUID, name: str, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.STORE_WRITE)),
):
    name = _reject_blank(name, "Název nesmí být prázdný", SHELF_NAME_MAX)
    store_id = _aisle_store_id(db, current.tenant_id, aisle_id)
    if store_id is None:
        raise HTTPException(status_code=404, detail="Ulička nenalezena")
    require_store_access(store_id, current, db, not_found="Ulička nenalezena")

    s = Shelf(tenant_id=current.tenant_id, aisle_id=aisle_id, name=name)
    db.add(s)
    db.commit()
    db.refresh(s)
    _audit(db, current, AuditAction.LOCATION_CREATED, "Shelf", s.id, store_id, new={"name": s.name})
    return {"id": str(s.id), "name": s.name}


@router.patch("/shelves/{shelf_id}")
def update_shelf(
    shelf_id: uuid.UUID, payload: ShelfRename, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.STORE_WRITE)),
):
    s = db.query(Shelf).filter(Shelf.tenant_id == current.tenant_id, Shelf.id == shelf_id).first()
    if not s:
        raise HTTPException(status_code=404, detail="Regál nenalezen")
    store_id = _shelf_store_id(db, current.tenant_id, shelf_id)
    require_store_access(store_id, current, db, not_found="Regál nenalezen")
    old_name = s.name
    s.name = payload.name
    db.commit()
    db.refresh(s)
    _audit(db, current, AuditAction.LOCATION_UPDATED, "Shelf", s.id, store_id, old={"name": old_name}, new={"name": s.name})
    return {"id": str(s.id), "name": s.name}


@router.delete("/shelves/{shelf_id}", status_code=204)
def delete_shelf(
    shelf_id: uuid.UUID, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.STORE_WRITE)),
):
    s = db.query(Shelf).filter(Shelf.tenant_id == current.tenant_id, Shelf.id == shelf_id).first()
    if not s:
        raise HTTPException(status_code=404, detail="Regál nenalezen")
    store_id = _shelf_store_id(db, current.tenant_id, shelf_id)
    require_store_access(store_id, current, db, not_found="Regál nenalezen")
    if db.query(ShelfPosition.id).filter(ShelfPosition.shelf_id == shelf_id).first():
        raise HTTPException(status_code=409, detail="Regál nelze smazat — obsahuje pozice (positions).")
    snapshot = (s.id, s.name)
    _delete_or_409(db, s, "Regál nelze smazat — existují na něj závislé záznamy.")
    _audit(db, current, AuditAction.LOCATION_DELETED, "Shelf", snapshot[0], store_id, old={"name": snapshot[1]})
    return None


@router.get("/shelves/{shelf_id}/positions")
def list_positions(shelf_id: uuid.UUID, db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    store_id = _shelf_store_id(db, current.tenant_id, shelf_id)
    if store_id is not None and not store_in_scope(store_id, current):
        return []                                 # 8A-2B-12A: rodič mimo rozsah = prázdný seznam, jako neexistující
    rows = db.query(ShelfPosition).filter(ShelfPosition.tenant_id == current.tenant_id, ShelfPosition.shelf_id == shelf_id).all()
    return [{"id": str(r.id), "label": r.label} for r in rows]


@router.post("/shelves/{shelf_id}/positions", status_code=201)
def create_position(
    shelf_id: uuid.UUID, label: str, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.STORE_WRITE)),
):
    label = _reject_blank(label, "Popisek pozice nesmí být prázdný", POSITION_LABEL_MAX)
    store_id = _shelf_store_id(db, current.tenant_id, shelf_id)
    if store_id is None:
        raise HTTPException(status_code=404, detail="Regál nenalezen")
    require_store_access(store_id, current, db, not_found="Regál nenalezen")

    p = ShelfPosition(tenant_id=current.tenant_id, shelf_id=shelf_id, label=label)
    db.add(p)
    db.commit()
    db.refresh(p)
    _audit(db, current, AuditAction.LOCATION_CREATED, "ShelfPosition", p.id, store_id, new={"label": p.label})
    return {"id": str(p.id), "label": p.label}


@router.patch("/positions/{position_id}")
def update_position(
    position_id: uuid.UUID, payload: ShelfPositionRename, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.STORE_WRITE)),
):
    p = db.query(ShelfPosition).filter(ShelfPosition.tenant_id == current.tenant_id, ShelfPosition.id == position_id).first()
    if not p:
        raise HTTPException(status_code=404, detail="Pozice nenalezena")
    store_id = _shelf_store_id(db, current.tenant_id, p.shelf_id)
    require_store_access(store_id, current, db, not_found="Pozice nenalezena")
    old_label = p.label
    p.label = payload.label
    db.commit()
    db.refresh(p)
    _audit(db, current, AuditAction.LOCATION_UPDATED, "ShelfPosition", p.id, store_id,
           old={"label": old_label}, new={"label": p.label})
    return {"id": str(p.id), "label": p.label}


@router.delete("/positions/{position_id}", status_code=204)
def delete_position(
    position_id: uuid.UUID, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.STORE_WRITE)),
):
    p = db.query(ShelfPosition).filter(ShelfPosition.tenant_id == current.tenant_id, ShelfPosition.id == position_id).first()
    if not p:
        raise HTTPException(status_code=404, detail="Pozice nenalezena")
    store_id = _shelf_store_id(db, current.tenant_id, p.shelf_id)
    require_store_access(store_id, current, db, not_found="Pozice nenalezena")
    if db.query(ESLDevice.id).filter(ESLDevice.shelf_position_id == position_id).first():
        raise HTTPException(status_code=409, detail="Pozici nelze smazat — je přiřazena k ESL zařízení.")
    snapshot = (p.id, p.label)
    _delete_or_409(db, p, "Pozici nelze smazat — existují na ni závislé záznamy.")
    _audit(db, current, AuditAction.LOCATION_DELETED, "ShelfPosition", snapshot[0], store_id, old={"label": snapshot[1]})
    return None
