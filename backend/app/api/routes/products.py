import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from sqlalchemy.orm import Session, aliased

from app.db.session import get_db
from app.core.deps import get_current_user, require_permission, CurrentUser
from app.models.auth import PermissionCode
from app.models.product import Product, ProductPrice, PriceSource
from app.schemas.product import (
    COMPLIANCE_FIELDS, ProductCreate, ProductUpdate, ProductOut, PriceChangeRequest, PriceHistoryOut,
)
from app.services.audit_service import write_audit_log
from app.services.esl_update_service import propagate_price_change_to_assigned_devices
from app.models.audit import AuditAction

router = APIRouter(prefix="/api/products", tags=["products"])


def _escape_like(value: str) -> str:
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _scoped(db: Session, tenant_id: uuid.UUID):
    return db.query(Product).filter(Product.tenant_id == tenant_id)


def _out(p: Product) -> ProductOut:
    return ProductOut(
        id=str(p.id), ean=p.ean, sku=p.sku, name=p.name, base_price=float(p.base_price), currency=p.currency,
        unit_price=float(p.unit_price) if p.unit_price else None, unit_price_unit=p.unit_price_unit,
        category=p.category, package_quantity=float(p.package_quantity) if p.package_quantity is not None else None,
        package_unit=p.package_unit, price_per_unit=bool(p.price_per_unit), country_of_origin=p.country_of_origin,
        quality_class=p.quality_class, variety=p.variety, perishable=p.perishable, listed_at=p.listed_at,
    )


@router.get("", response_model=list[ProductOut])
def list_products(
    q: str | None = None, ean: str | None = None,
    limit: int = Query(50, ge=1, le=200), offset: int = Query(0, ge=0),  # SEC-PROD-4: bounded
    db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user),
):
    query = _scoped(db, current.tenant_id)
    if q and q.strip():
        # q hledá napříč názvem, EAN i SKU (spec bod 42 — pracovník hledá podle
        # čehokoliv, co má po ruce, ne jen podle názvu). Samostatný `ean` parametr
        # níže zůstává pro přesné dohledání podle EAN beze změny chování.
        # PERF-2D: `%`/`_`/`\` v dotazu jsou literály (dřív wildcard — "q=%" vracelo celý katalog),
        # okrajové mezery/CR ze skeneru se ořezávají. Substring ILIKE obsluhují trigram GIN indexy
        # (ix_products_{name,ean,sku}_trgm, migrace e2f3a4b5c6d7).
        like = f"%{_escape_like(q.strip())}%"
        query = query.filter(
            (Product.name.ilike(like, escape="\\")) |
            (Product.ean.ilike(like, escape="\\")) |
            (Product.sku.ilike(like, escape="\\"))
        )
    if ean:
        query = query.filter(Product.ean == ean)
    if q and len(q.strip()) >= 3:
        # PERF-2D: q s >= 3 znaky (trigram) se vyhodnotí PŘED řazením — `OFFSET 0` subquery je optimizer
        # fence, jinak planner s LIMIT volí průchod ix_products_tenant_name v pořadí názvu a filtruje
        # desetitisíce řádků, než najde shody soustředěné dál v abecedě (q=Mad @100k: 99 ms -> 9 ms).
        # Kratší q trigram nevyužije — tam je průchod v pořadí názvu naopak nejlevnější (bez fence).
        fenced = aliased(Product, query.offset(0).subquery())
        query = db.query(fenced)
        order = (fenced.name, fenced.id)
    else:
        order = (Product.name, Product.id)
    # PERF-2D: unikátní tiebreak — deterministické stránkování i při shodném názvu.
    products = query.order_by(*order).offset(offset).limit(limit).all()
    return [_out(p) for p in products]


@router.get("/{product_id}", response_model=ProductOut)
def get_product(product_id: uuid.UUID, db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    p = _scoped(db, current.tenant_id).filter(Product.id == product_id).first()
    if not p:
        raise HTTPException(status_code=404, detail="Produkt nenalezen")
    return _out(p)


@router.post("", response_model=ProductOut, status_code=201)
def create_product(
    payload: ProductCreate, request: Request, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.PRODUCT_WRITE)),
):
    data = payload.model_dump()
    data["price_per_unit"] = bool(data.get("price_per_unit"))
    product = Product(tenant_id=current.tenant_id, **data)
    db.add(product)
    db.commit()
    db.refresh(product)

    write_audit_log(
        db, tenant_id=current.tenant_id, action=AuditAction.PRODUCT_CREATED, user_id=current.user.id,
        user_display_name=current.user.full_name or current.user.email,
        entity_type="Product", entity_id=str(product.id), source="MANUAL",
        ip_address=request.client.host if request.client else None,
        new_value={"name": product.name, "base_price": float(product.base_price)},
    )
    return _out(product)


@router.patch("/{product_id}", response_model=ProductOut)
def update_product(
    product_id: uuid.UUID, payload: ProductUpdate, request: Request, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.PRODUCT_WRITE)),
):
    p = _scoped(db, current.tenant_id).filter(Product.id == product_id).first()
    if not p:
        raise HTTPException(status_code=404, detail="Produkt nenalezen")

    old_value = {"name": p.name}
    changes = payload.model_dump(exclude_unset=True)
    if "price_per_unit" in changes:
        changes["price_per_unit"] = bool(changes["price_per_unit"])
    # 8A-2B-11B: údaje, ze kterých vznikají zákonné náležitosti cenovky — jejich změna musí dojít na cenovky.
    compliance_changed = {field for field in COMPLIANCE_FIELDS if field in changes and getattr(p, field) != changes[field]}
    for field, value in changes.items():
        setattr(p, field, value)
    db.commit()
    db.refresh(p)

    write_audit_log(
        db, tenant_id=current.tenant_id, action=AuditAction.PRODUCT_UPDATED, user_id=current.user.id,
        user_display_name=current.user.full_name or current.user.email,
        entity_type="Product", entity_id=str(p.id), source="MANUAL",
        ip_address=request.client.host if request.client else None,
        old_value=old_value, new_value={"name": p.name},
        details={"compliance_fields_changed": sorted(compliance_changed)} if compliance_changed else None,
    )
    if compliance_changed:
        # Stejný update workflow jako u změny ceny; cenovka se změní jen tam, kde se změní obraz. Selhání propagace
        # nesmí shodit uložení údajů (zařízení dorovná další update / retry).
        try:
            propagate_price_change_to_assigned_devices(
                db, tenant_id=current.tenant_id, product_id=p.id, requested_by=current.user.id,
                reason="PRODUCT_DATA_CHANGE", inline=False,
            )
        except Exception as exc:  # noqa: BLE001
            db.rollback()
            write_audit_log(
                db, tenant_id=current.tenant_id, action=AuditAction.ESL_UPDATE_FAILED, user_id=current.user.id,
                user_display_name=current.user.full_name or current.user.email,
                entity_type="Product", entity_id=str(p.id), source="PRODUCT_DATA_CHANGE", success=False,
                details={"error": str(exc)},
            )
    return _out(p)


@router.post("/{product_id}/price", response_model=PriceHistoryOut)
def change_price(
    product_id: uuid.UUID, payload: PriceChangeRequest, request: Request, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.PRICE_WRITE)),
):
    """
    Okamžitá nebo naplánovaná změna ceny (spec bod 8, 19).
    effective_from v budoucnosti => is_applied=False, aktivuje ji scheduler (Celery beat).
    """
    p = _scoped(db, current.tenant_id).filter(Product.id == product_id).first()
    if not p:
        raise HTTPException(status_code=404, detail="Produkt nenalezen")

    now = datetime.now(timezone.utc)
    effective_from = payload.effective_from or now
    is_immediate = effective_from <= now

    entry = ProductPrice(
        tenant_id=current.tenant_id, product_id=p.id, old_price=float(p.base_price),
        new_price=payload.new_price, currency=payload.currency, effective_from=effective_from,
        effective_to=payload.effective_to, source=PriceSource.MANUAL,  # SEC-PROD-4: vždy MANUAL
        changed_by=current.user.id, changed_at=now, is_applied=is_immediate,
    )
    db.add(entry)

    if is_immediate:
        old_price = float(p.base_price)
        p.base_price = payload.new_price
        p.currency = payload.currency
        db.commit()
        write_audit_log(
            db, tenant_id=current.tenant_id, action=AuditAction.PRICE_CHANGED, user_id=current.user.id,
            user_display_name=current.user.full_name or current.user.email,
            entity_type="Product", entity_id=str(p.id), source=PriceSource.MANUAL.value,
            ip_address=request.client.host if request.client else None,
            old_value={"price": old_price}, new_value={"price": payload.new_price},
        )

        # Propaguj okamžitou cenovou změnu na všechna ESL přiřazená k tomuto produktu —
        # stejný existující update workflow jako u ERP syncu a naplánovaných cen
        # (viz esl_update_service.py::propagate_price_change_to_assigned_devices).
        # Cena je v tomto okamžiku už bezpečně uložená (commit proběhl výše), takže
        # selhání téhle propagace (např. zařízení offline, gateway nedostupná)
        # NESMÍ způsobit chybu API odpovědi pro samotnou změnu ceny — zařízení
        # zůstane OUT_OF_SYNC a lze ho dohnat retry/manuálním updatem později.
        try:
            propagate_price_change_to_assigned_devices(
                db, tenant_id=current.tenant_id, product_id=p.id,
                requested_by=current.user.id, reason="MANUAL_PRICE_CHANGE",
                # PERF-2C: interaktivní změna ceny JEDNOHO produktu zůstává synchronní (omezený počet
                # ESL, uživatel čeká výsledek) — hromadné ERP/kampaňové fan-outy jdou asynchronně.
                inline=True,
            )
        except Exception as exc:  # noqa: BLE001
            db.rollback()
            write_audit_log(
                db, tenant_id=current.tenant_id, action=AuditAction.ESL_UPDATE_FAILED, user_id=current.user.id,
                user_display_name=current.user.full_name or current.user.email,
                entity_type="Product", entity_id=str(p.id), source="MANUAL_PRICE_CHANGE", success=False,
                details={"error": str(exc)},
            )
    else:
        db.commit()

    db.refresh(entry)
    return PriceHistoryOut(id=str(entry.id), old_price=float(entry.old_price) if entry.old_price else None,
                            new_price=float(entry.new_price), currency=entry.currency,
                            effective_from=entry.effective_from, effective_to=entry.effective_to,
                            source=entry.source.value, changed_at=entry.changed_at, is_applied=entry.is_applied)


@router.get("/{product_id}/price-history", response_model=list[PriceHistoryOut])
def price_history(product_id: uuid.UUID, db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    rows = (
        db.query(ProductPrice)
        .filter(ProductPrice.tenant_id == current.tenant_id, ProductPrice.product_id == product_id)
        .order_by(ProductPrice.changed_at.desc())
        .all()
    )
    return [PriceHistoryOut(id=str(r.id), old_price=float(r.old_price) if r.old_price else None,
                             new_price=float(r.new_price), currency=r.currency, effective_from=r.effective_from,
                             effective_to=r.effective_to, source=r.source.value, changed_at=r.changed_at,
                             is_applied=r.is_applied) for r in rows]
