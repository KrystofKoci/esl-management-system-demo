"""
8A-2B-11B: správa zákonných náležitostí cenovky NA TENANT — zapnutí / vypnutí, konfigurace a řízené dorovnání cenovek.

Náležitosti jsou ve výchozím stavu vypnuté. Zapnutí je vědomý provozní krok (ops CLI `price-compliance`):
    1. `configure` zapíše řádek `tenant_price_compliance` (konfigurace se validuje předem) a audit,
    2. `refresh_labels` založí update joby pro cenovky tenantu — obsah se přepočítá běžnou cestou (pricing ->
       render -> desired obsah) a hardware operace odcházejí přes dispatcher v mezích jeho rozpočtů.
Cenovka, jejíž obraz se nezmění, žádnou operaci nedostane (stejný otisk obsahu = žádná nová verze).
"""
import logging
import uuid
from datetime import datetime, timezone

from sqlalchemy import and_, func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from app.core.config import settings
from app.models.audit import AuditAction
from app.models.esl import ESLDevice
from app.models.price_compliance import SellingPriceHistory, TenantPriceCompliance
from app.models.tenant import Tenant
from app.services import price_compliance, store_mode_lookup
from app.services.audit_service import write_audit_log

logger = logging.getLogger(__name__)
REFRESH_REASON = "PRICE_COMPLIANCE"
_UNSET = object()


def tenant_by_slug(db: Session, slug: str) -> Tenant | None:
    return db.execute(select(Tenant).where(Tenant.slug == slug)).scalar_one_or_none()


def status(db: Session, tenant_id: uuid.UUID) -> dict:
    """Stav náležitostí tenantu: konfigurace, počty výjimek na zařízeních a rozsah historie ceny."""
    row = db.get(TenantPriceCompliance, tenant_id)
    issues = {code: db.execute(select(func.count()).select_from(ESLDevice).where(
        ESLDevice.tenant_id == tenant_id, ESLDevice.price_compliance_issues.op("&")(bit) != 0)).scalar()
        for code, bit in price_compliance.ISSUES.items()}
    history = db.execute(select(func.count(), func.min(SellingPriceHistory.valid_from)).where(
        SellingPriceHistory.tenant_id == tenant_id)).one()
    return {
        "enabled": bool(row.enabled) if row else False,
        "reference_source": row.reference_source if row else price_compliance.REFERENCE_PLATFORM,
        "timezone": (row.timezone if row and row.timezone else settings.TENANT_TIMEZONE),
        "config": dict(row.config or {}) if row else {},
        "device_issues": issues,
        "price_history_rows": history[0], "price_history_since": history[1].isoformat() if history[1] else None,
    }


def configure(
    db: Session, tenant_id: uuid.UUID, *, enabled: bool | None = None, reference_source: str | None = None,
    timezone_name=_UNSET, config: dict | None = None, user_id: uuid.UUID | None = None, source: str = "OPS_CLI",
) -> dict:
    """
    Zapíše konfiguraci náležitostí tenantu (None = hodnotu neměnit). Neplatná konfigurace = ValueError a nic se
    nezapíše. Commituje a zahodí nápovědu tohoto procesu; ostatní procesy změnu uvidí do STORE_MODE_CACHE_SECONDS.
    Cenovky samo NEMĚNÍ — dorovnání spouští `refresh_labels`.
    """
    row = db.get(TenantPriceCompliance, tenant_id, with_for_update=True)
    before = {"enabled": bool(row.enabled) if row else False,
              "reference_source": row.reference_source if row else price_compliance.REFERENCE_PLATFORM,
              "timezone": row.timezone if row else None, "config": dict(row.config or {}) if row else {}}
    after = dict(before)
    if enabled is not None:
        after["enabled"] = bool(enabled)
    if reference_source is not None:
        after["reference_source"] = reference_source
    if timezone_name is not _UNSET:
        after["timezone"] = timezone_name or None
    if config is not None:
        after["config"] = config
    price_compliance.parse_rules(
        enabled=after["enabled"], reference_source=after["reference_source"], timezone_name=after["timezone"],
        config=after["config"], default_timezone=settings.TENANT_TIMEZONE)
    if after != before or row is None:
        statement = pg_insert(TenantPriceCompliance).values(tenant_id=tenant_id, **after)
        db.execute(statement.on_conflict_do_update(
            index_elements=[TenantPriceCompliance.tenant_id], set_={**after, "updated_at": datetime.now(timezone.utc)}))
        write_audit_log(
            db, tenant_id=tenant_id, action=AuditAction.PRICE_COMPLIANCE_UPDATED, user_id=user_id,
            entity_type="Tenant", entity_id=str(tenant_id), source=source, system_actor=(user_id is None),
            old_value=before, new_value=after, commit=False,
        )
        logger.warning("price_compliance_configured", extra={
            "tenant_id": str(tenant_id), "enabled": after["enabled"], "reference_source": after["reference_source"]})
    db.commit()
    store_mode_lookup.invalidate()
    return {"changed": after != before, "before": before, "after": after}


def refresh_labels(db: Session, tenant_id: uuid.UUID, *, batch: int = 500, user_id: uuid.UUID | None = None) -> dict:
    """
    Řízené dorovnání cenovek tenantu po zapnutí / změně náležitostí: update joby (po `batch` zařízeních) pro všechna
    ACTIVE zařízení s produktem. Obsah se přepočítá běžnou cestou; hardware operace vzniknou jen tam, kde se obraz
    změní nebo ještě není potvrzený (esl_update_service.REFRESH_REASONS), a odcházejí přes dispatcher (rozpočty,
    férovost mezi prodejnami). Vrací {"devices", "skipped_backoff", "jobs"}.
    """
    from app.services.esl_update_service import create_update_job, dispatch_update_jobs

    now = datetime.now(timezone.utc)
    active = (ESLDevice.tenant_id == tenant_id, ESLDevice.assigned_product_id.isnot(None),
              ESLDevice.lifecycle_status == "ACTIVE")
    # 8A-2B-11BP: zařízení v delivery backoffu (doručení opakovaně selhalo) se do dorovnání nezařadí — zkusí se až
    # po uplynutí backoffu (další dorovnání, retry nebo návrat zařízení online), ne v každém průchodu.
    in_backoff = and_(ESLDevice.delivery_retry_after.isnot(None), ESLDevice.delivery_retry_after > now)
    skipped_backoff = db.execute(select(func.count()).select_from(ESLDevice).where(*active, in_backoff)).scalar()
    device_ids = [row.id for row in db.execute(
        select(ESLDevice.id).where(*active, ~in_backoff).order_by(ESLDevice.store_id, ESLDevice.id))]
    db.rollback()
    job_ids = []
    for start in range(0, len(device_ids), batch):
        job = create_update_job(db, tenant_id=tenant_id, device_ids=device_ids[start:start + batch], requested_by=user_id,
                                reason=REFRESH_REASON, refresh=False)
        job_ids.append(job.id)
    dispatch = dispatch_update_jobs(db, job_ids, user_id=user_id) if job_ids else {}
    logger.warning("price_compliance_refresh", extra={"tenant_id": str(tenant_id), "devices": len(device_ids), "jobs": len(job_ids)})
    return {"devices": len(device_ids), "skipped_backoff": skipped_backoff, "jobs": len(job_ids), "job_ids": [str(job_id) for job_id in job_ids], "dispatch": dispatch}
