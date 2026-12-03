"""
8A-2B-11: režim prodejny vůči hardware (LIVE / SHADOW / PAUSED).

    GET /api/stores/{id}/dispatch-mode    aktuální režim + co by přepnutí znamenalo (počty pro potvrzovací dialog)
    PUT /api/stores/{id}/dispatch-mode    přepnutí — jen TENANT_ADMIN / SUPER_ADMIN; každá změna jde do AuditLogu

Čtení: každý přihlášený uživatel ve svém store scope (stejná politika jako detail prodejny): cizí tenant i
neexistující prodejna = 404, stejný tenant mimo scope = 403. Zápis: jiná role než správce = 403 (dřív, než se
cokoliv hledá), cizí tenant = 404.
"""
import uuid
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from app.core.deps import CurrentUser, get_current_user, require_store_access
from app.db.session import get_db
from app.models.store import Store
from app.services import store_mode_service

router = APIRouter(prefix="/api/stores", tags=["store-mode"])


class DispatchModeChange(BaseModel):
    mode: Literal["LIVE", "SHADOW", "PAUSED"]
    reason: str | None = Field(default=None, max_length=200)


def _store_or_404(db: Session, tenant_id, store_id: uuid.UUID) -> Store:
    store = db.query(Store).filter(Store.tenant_id == tenant_id, Store.id == store_id).first()
    if store is None:
        raise HTTPException(status_code=404, detail="Prodejna nenalezena")
    return store


@router.get("/{store_id}/dispatch-mode")
def get_dispatch_mode(store_id: uuid.UUID, db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    store = _store_or_404(db, current.tenant_id, store_id)
    require_store_access(store_id, current, db)
    return {**store_mode_service.preview(db, store), "can_change": store_mode_service.can_change_mode(current.role_name)}


@router.put("/{store_id}/dispatch-mode")
def put_dispatch_mode(
    store_id: uuid.UUID, payload: DispatchModeChange, request: Request, db: Session = Depends(get_db),
    current: CurrentUser = Depends(get_current_user),
):
    """
    Přepne režim. Mimo LIVE: ne-terminální operace prodejny před hranicí odeslání se zruší (STORE_MODE_*), operace
    za hranicí jen doověří. Do LIVE: rozdíl desired != confirmed se dorovná existujícím catch-up s náběhem a
    rozpočty — na cenovku jde jen poslední obsah. Odpověď nese počty (zařízení, zrušené operace).
    """
    if not store_mode_service.can_change_mode(current.role_name):
        raise HTTPException(status_code=403, detail="Režim prodejny smí měnit jen správce tenantu")
    result = store_mode_service.change_mode(
        db, tenant_id=current.tenant_id, store_id=store_id, mode=payload.mode, user_id=current.user.id,
        role_name=current.role_name, user_display_name=current.user.full_name or current.user.email,
        ip_address=request.client.host if request.client else None, reason=payload.reason,
    )
    if result is None:
        raise HTTPException(status_code=404, detail="Prodejna nenalezena")
    return result
