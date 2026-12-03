"""
PROMO-3A5: Campaign CRUD/schedule/cancel/clone/preview REST API.

RBAC (zadání bod 12): PROMOTION_READ / PROMOTION_WRITE / PROMOTION_SCHEDULE
(`require_permission`, existující `app/core/deps.py`, stejný vzor jako
ostatní routery). Store-scope (zadání bod 13) navíc přes
`get_store_scope_ids` (existující sdílená politika) + doménové
`can_view_campaign`/`can_mutate_campaign` (`campaign_service.py`) — STORE_MANAGER/
STORE_OPERATOR/READ_ONLY vidí kampaň jen s alespoň jednou store ve scope,
ale MUTOVAT smí jen pokud VŠECHNY current stores kampaně leží ve scope.

Cross-tenant (zadání bod 14): stejný vzor jako `app/api/routes/stores.py`
(`get_store`) — nejdřív tenant-scoped 404, teprve pak store-scope kontrola.

Lifecycle (zadání bod 20): žádný endpoint zde NIKDY přímo nevolá
`create_update_job`/`process_update_job` — mutace jen commitne, PROMO-3A4
`reconcile_campaign_render_state` beat convergence zajistí zařízení.
"""
import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from sqlalchemy.orm import Session

from app.core.deps import CurrentUser, get_current_user, get_store_scope_ids, require_permission
from app.db.session import get_db
from app.models.audit import AuditAction
from app.models.auth import PermissionCode
from app.models.campaign import PromotionCampaign
from app.schemas.campaign import (
    CampaignCloneRequest, CampaignCreate, CampaignDetailOut, CampaignOut, CampaignPreviewOut, CampaignUpdate,
)
from app.services import campaign_service as svc
from app.services.audit_service import write_audit_log

router = APIRouter(prefix="/api/promotions/campaigns", tags=["campaigns"])


def _scoped_query(db: Session, tenant_id: uuid.UUID):
    return db.query(PromotionCampaign).filter(PromotionCampaign.tenant_id == tenant_id)


def _get_tenant_scoped_or_404(db: Session, tenant_id: uuid.UUID, campaign_id: uuid.UUID) -> PromotionCampaign:
    campaign = _scoped_query(db, tenant_id).filter(PromotionCampaign.id == campaign_id).first()
    if campaign is None:
        raise HTTPException(status_code=404, detail="Kampaň nenalezena")
    return campaign


def _require_view_scope(current: CurrentUser, campaign: PromotionCampaign, db: Session) -> None:
    allowed = get_store_scope_ids(current)
    own_storeless_draft = svc.is_storeless_own_draft(campaign, user_id=current.user.id)
    if not svc.can_view_campaign(
        allowed_store_ids=allowed, campaign_stores=svc.campaign_store_ids(campaign),
        is_own_storeless_draft=own_storeless_draft,
    ):
        raise HTTPException(status_code=404, detail="Kampaň nenalezena")


def _require_mutate_scope(current: CurrentUser, campaign: PromotionCampaign) -> None:
    allowed = get_store_scope_ids(current)
    own_storeless_draft = svc.is_storeless_own_draft(campaign, user_id=current.user.id)
    if not svc.can_mutate_campaign(
        allowed_store_ids=allowed, campaign_stores=svc.campaign_store_ids(campaign),
        is_own_storeless_draft=own_storeless_draft,
    ):
        # 8A-2B-12A: kampaň, kterou uživatel NEVIDÍ (žádná její prodejna v jeho rozsahu), se chová jako neexistující;
        # 403 dostane jen u kampaně, kterou vidí, ale nesmí měnit (zasahuje i do cizích prodejen).
        if not svc.can_view_campaign(allowed_store_ids=allowed, campaign_stores=svc.campaign_store_ids(campaign),
                                     is_own_storeless_draft=own_storeless_draft):
            raise HTTPException(status_code=404, detail="Kampaň nenalezena")
        raise HTTPException(status_code=403, detail="Nemáte přístup ke všem prodejnám této kampaně")


def _raise_from_service_error(exc: svc.CampaignServiceError):
    if isinstance(exc, svc.CampaignScheduleValidationError):
        raise HTTPException(status_code=exc.status_code, detail={"message": exc.message, "errors": exc.errors})
    raise HTTPException(status_code=exc.status_code, detail=exc.message)


def _audit(
    db: Session, *, current: CurrentUser, request: Request, action: AuditAction,
    campaign: PromotionCampaign, old_value: dict | None = None, new_value: dict | None = None,
):
    write_audit_log(
        db, tenant_id=current.tenant_id, action=action, user_id=current.user.id,
        user_display_name=current.user.full_name or current.user.email,
        entity_type="PromotionCampaign", entity_id=str(campaign.id), source="MANUAL",
        ip_address=request.client.host if request.client else None,
        old_value=old_value, new_value=new_value,
    )


# --- LIST / DETAIL --------------------------------------------------------------------------

@router.get("", response_model=list[CampaignOut])
def list_campaigns(
    status: str | None = None, store_id: uuid.UUID | None = None, active_now: bool | None = None,
    q: str | None = None, limit: int = Query(50, ge=1, le=200), offset: int = Query(0, ge=0),  # SEC-PROD-4
    db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user),
):
    # PERF-2D: scope (can_view_campaign + storeless own draft), odvozený stav, filtry, řazení i
    # stránkování v SQL — žádné načítání všech kampaní tenantu, žádné N+1 (viz list_campaign_summaries).
    rows = svc.list_campaign_summaries(
        db, tenant_id=current.tenant_id, allowed_store_ids=get_store_scope_ids(current), user_id=current.user.id,
        status=status, store_id=store_id, q=q, active_now=active_now, limit=limit, offset=offset,
        now=datetime.now(timezone.utc),
    )
    return [CampaignOut(**row) for row in rows]


@router.get("/{campaign_id}", response_model=CampaignDetailOut)
def get_campaign(campaign_id: uuid.UUID, db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    campaign = _get_tenant_scoped_or_404(db, current.tenant_id, campaign_id)
    _require_view_scope(current, campaign, db)
    return CampaignDetailOut(**svc.serialize_campaign_detail(db, campaign))


# --- CREATE / PATCH / DELETE ------------------------------------------------------------------

@router.post("", response_model=CampaignDetailOut, status_code=201)
def create_campaign(
    payload: CampaignCreate, request: Request, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.PROMOTION_WRITE)),
):
    allowed = get_store_scope_ids(current)
    try:
        campaign = svc.create_campaign(
            db, tenant_id=current.tenant_id, user_id=current.user.id, allowed_store_ids=allowed, payload=payload,
        )
    except svc.CampaignServiceError as exc:
        _raise_from_service_error(exc)

    _audit(
        db, current=current, request=request, action=AuditAction.CAMPAIGN_CREATED, campaign=campaign,
        new_value={"name": campaign.name, "status": campaign.status},
    )
    return CampaignDetailOut(**svc.serialize_campaign_detail(db, campaign))


@router.patch("/{campaign_id}", response_model=CampaignDetailOut)
def update_campaign(
    campaign_id: uuid.UUID, payload: CampaignUpdate, request: Request, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.PROMOTION_WRITE)),
):
    campaign = _get_tenant_scoped_or_404(db, current.tenant_id, campaign_id)
    _require_mutate_scope(current, campaign)

    old_value = {"name": campaign.name, "version": campaign.version}
    allowed = get_store_scope_ids(current)
    try:
        campaign = svc.apply_campaign_update(
            db, campaign=campaign, tenant_id=current.tenant_id, allowed_store_ids=allowed, payload=payload,
        )
    except svc.CampaignServiceError as exc:
        _raise_from_service_error(exc)

    _audit(
        db, current=current, request=request, action=AuditAction.CAMPAIGN_UPDATED, campaign=campaign,
        old_value=old_value, new_value={"name": campaign.name, "version": campaign.version},
    )
    return CampaignDetailOut(**svc.serialize_campaign_detail(db, campaign))


@router.delete("/{campaign_id}", status_code=204)
def delete_campaign(
    campaign_id: uuid.UUID, request: Request, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.PROMOTION_WRITE)),
):
    campaign = _get_tenant_scoped_or_404(db, current.tenant_id, campaign_id)
    _require_mutate_scope(current, campaign)

    name = campaign.name
    try:
        svc.delete_campaign(db, campaign=campaign)
    except svc.CampaignServiceError as exc:
        _raise_from_service_error(exc)

    # Audit PO smazání: campaign.id/entity zůstávají použitelné jako reference
    # (AuditLog nikdy necaskaduje na smazanou entitu, viz app/models/audit.py) —
    # historie zůstává i po smazání DRAFT řádku (zadání bod 9).
    write_audit_log(
        db, tenant_id=current.tenant_id, action=AuditAction.CAMPAIGN_DRAFT_DELETED, user_id=current.user.id,
        user_display_name=current.user.full_name or current.user.email,
        entity_type="PromotionCampaign", entity_id=str(campaign_id), source="MANUAL",
        ip_address=request.client.host if request.client else None, old_value={"name": name},
    )
    return None


# --- SCHEDULE / CANCEL / CLONE ------------------------------------------------------------------

@router.post("/{campaign_id}/schedule", response_model=CampaignDetailOut)
def schedule_campaign(
    campaign_id: uuid.UUID, request: Request, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.PROMOTION_SCHEDULE)),
):
    campaign = _get_tenant_scoped_or_404(db, current.tenant_id, campaign_id)
    _require_mutate_scope(current, campaign)

    try:
        campaign = svc.schedule_campaign(db, campaign=campaign, tenant_id=current.tenant_id, user_id=current.user.id)
    except svc.CampaignServiceError as exc:
        _raise_from_service_error(exc)

    _audit(
        db, current=current, request=request, action=AuditAction.CAMPAIGN_SCHEDULED, campaign=campaign,
        new_value={"scheduled_at": campaign.scheduled_at.isoformat() if campaign.scheduled_at else None},
    )
    return CampaignDetailOut(**svc.serialize_campaign_detail(db, campaign))


@router.post("/{campaign_id}/cancel", response_model=CampaignDetailOut)
def cancel_campaign(
    campaign_id: uuid.UUID, request: Request, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.PROMOTION_SCHEDULE)),
):
    campaign = _get_tenant_scoped_or_404(db, current.tenant_id, campaign_id)
    _require_mutate_scope(current, campaign)

    try:
        campaign, changed = svc.cancel_campaign(db, campaign=campaign, user_id=current.user.id)
    except svc.CampaignServiceError as exc:
        _raise_from_service_error(exc)

    if changed:
        _audit(
            db, current=current, request=request, action=AuditAction.CAMPAIGN_CANCELLED, campaign=campaign,
            new_value={"cancelled_at": campaign.cancelled_at.isoformat() if campaign.cancelled_at else None},
        )
    return CampaignDetailOut(**svc.serialize_campaign_detail(db, campaign))


@router.post("/{campaign_id}/clone", response_model=CampaignDetailOut, status_code=201)
def clone_campaign(
    campaign_id: uuid.UUID, payload: CampaignCloneRequest, request: Request, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.PROMOTION_WRITE)),
):
    source = _get_tenant_scoped_or_404(db, current.tenant_id, campaign_id)
    # 8A-1 (G2): kampaň, kterou uživatel nesmí ani vidět, musí vrátit stejných 404 jako
    # neexistující — jinak 403 z clone_campaign() prozrazuje existenci kampaně mimo scope.
    # Viditelná, ale ne mutovatelná kampaň (mixed stores) dál končí 403 v service.
    _require_view_scope(current, source, db)
    allowed = get_store_scope_ids(current)

    try:
        clone = svc.clone_campaign(
            db, campaign=source, tenant_id=current.tenant_id, user_id=current.user.id,
            allowed_store_ids=allowed, new_name=payload.name,
        )
    except svc.CampaignServiceError as exc:
        _raise_from_service_error(exc)

    _audit(
        db, current=current, request=request, action=AuditAction.CAMPAIGN_CLONED, campaign=clone,
        old_value={"cloned_from": str(source.id)}, new_value={"name": clone.name},
    )
    return CampaignDetailOut(**svc.serialize_campaign_detail(db, clone))


# --- PREVIEW ----------------------------------------------------------------------------------

@router.post("/{campaign_id}/preview", response_model=CampaignPreviewOut)
def preview_campaign(
    campaign_id: uuid.UUID, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.PROMOTION_READ)),
):
    campaign = _get_tenant_scoped_or_404(db, current.tenant_id, campaign_id)
    _require_view_scope(current, campaign, db)
    return CampaignPreviewOut(**svc.build_preview(db, campaign=campaign, tenant_id=current.tenant_id))
