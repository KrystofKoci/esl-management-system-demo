"""
8A-2B-11: důkaz „kdy cenovka ukazovala jakou cenu“ (shelf_price_history) — jen pro správce.

    GET /api/stores/{id}/price-evidence          záznamy prodejny za období (volitelně jeden produkt), JSON
    GET /api/stores/{id}/price-evidence/export   totéž jako CSV (UTF-8, `;`)

Jen TENANT_ADMIN / SUPER_ADMIN (403 jinak), cizí tenant i neexistující prodejna = 404. Období je povinné
(ISO 8601 s časovou zónou, nejvýš 400 dní najednou). Každý export se zapisuje do AuditLogu (kdo, co, kolik řádků).
"""
import re
import uuid
from datetime import datetime, timedelta

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from sqlalchemy.orm import Session

from app.core.config import settings
from app.core.deps import CurrentUser, get_current_user
from app.db.session import get_db
from app.models.audit import AuditAction
from app.models.product import Product
from app.models.store import Store
from app.services import price_evidence_service as service
from app.services.audit_service import write_audit_log
from app.services.store_mode_service import can_change_mode

router = APIRouter(prefix="/api/stores", tags=["price-evidence"])
MAX_PERIOD = timedelta(days=400)
PREVIEW_LIMIT = 500


def _scope(db: Session, current: CurrentUser, store_id: uuid.UUID, since: datetime, until: datetime,
           product_id: uuid.UUID | None) -> Store:
    if not can_change_mode(current.role_name):
        raise HTTPException(status_code=403, detail="Cenovou evidenci smí zobrazit jen správce tenantu")
    store = db.query(Store).filter(Store.tenant_id == current.tenant_id, Store.id == store_id).first()
    if store is None:
        raise HTTPException(status_code=404, detail="Prodejna nenalezena")
    if since.tzinfo is None or until.tzinfo is None:
        raise HTTPException(status_code=422, detail="Období musí mít časovou zónu (ISO 8601)")
    if until <= since or until - since > MAX_PERIOD:
        raise HTTPException(status_code=422, detail="Neplatné období (od < do, nejvýš 400 dní)")
    if product_id is not None and db.query(Product.id).filter(
            Product.tenant_id == current.tenant_id, Product.id == product_id).first() is None:
        raise HTTPException(status_code=404, detail="Produkt nenalezen")
    return store


@router.get("/{store_id}/price-evidence")
def list_price_evidence(
    store_id: uuid.UUID, since: datetime = Query(..., alias="from"), until: datetime = Query(..., alias="to"),
    product_id: uuid.UUID | None = None, db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user),
):
    """Náhled záznamů (nejvýš PREVIEW_LIMIT) + příznak, že jich je víc; plný rozsah dává export."""
    store = _scope(db, current, store_id, since, until, product_id)
    rows = service.evidence_rows(db, current.tenant_id, store.id, since=since, until=until, product_id=product_id,
                                 limit=PREVIEW_LIMIT)
    return {
        "store_id": str(store.id), "store_name": store.name, "from": since.isoformat(), "to": until.isoformat(),
        "items": [service.row_out(row) for row in rows[:PREVIEW_LIMIT]], "truncated": len(rows) > PREVIEW_LIMIT,
        "retention_days": settings.SHELF_PRICE_HISTORY_RETENTION_DAYS,
    }


@router.get("/{store_id}/price-evidence/export")
def export_price_evidence(
    store_id: uuid.UUID, request: Request, since: datetime = Query(..., alias="from"),
    until: datetime = Query(..., alias="to"), product_id: uuid.UUID | None = None,
    db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user),
):
    store = _scope(db, current, store_id, since, until, product_id)
    limit = settings.PRICE_EVIDENCE_EXPORT_MAX_ROWS
    rows = service.evidence_rows(db, current.tenant_id, store.id, since=since, until=until, product_id=product_id, limit=limit)
    truncated = len(rows) > limit
    content = service.to_csv(rows[:limit], store.external_id or store.name)
    write_audit_log(
        db, tenant_id=current.tenant_id, action=AuditAction.API_REQUEST, user_id=current.user.id,
        user_display_name=current.user.full_name or current.user.email, entity_type="Store", entity_id=str(store.id),
        store_id=store.id, source="MANUAL", ip_address=request.client.host if request.client else None,
        details={"export": "SHELF_PRICE_HISTORY", "from": since.isoformat(), "to": until.isoformat(),
                 "product_id": str(product_id) if product_id else None, "rows": min(len(rows), limit), "truncated": truncated},
        # 8A-2B-12A: export důkazních dat je bezpečnostní událost (kdo, kdy, jaké období).
        category="SECURITY", event_code="PRICE_EVIDENCE_EXPORTED",
    )
    label = re.sub(r"[^A-Za-z0-9._-]", "_", store.external_id or str(store.id))
    filename = f"cenova-evidence-{label}-{since:%Y%m%d}-{until:%Y%m%d}.csv"
    return Response(content=content, media_type="text/csv; charset=utf-8", headers={
        "Content-Disposition": f'attachment; filename="{filename}"', "Cache-Control": "no-store",
        "X-Export-Rows": str(min(len(rows), limit)), "X-Export-Truncated": "true" if truncated else "false",
    })
