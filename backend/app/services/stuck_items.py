"""
8A-SCALE-1G (ops, RUNBOOK „Uvíznuté položky update jobů“): položky PROCESSING, které uvízly před opravou ADR
8A-SCALE-1F/12 — hromadná cesta je navázala na otevřenou operaci téhož obsahu, kterou dispatcher nevezme (ACCEPTED bez
termínu ověření, zaparkovaná), a do položky se stav operace nikdy nepromítl.

Uzavření = přesně to, co od opravy dělá aplikace sama: stav operace se do položky promítne kanonickou mapou
(`project_operation_to_items`: ACCEPTED/CONFIRMED -> SUCCESS, čekající -> RETRYING, FAILED -> FAILED, ...). Jen položky
tenantu z parametru, starší než `older_than`, jejichž operaci nedrží executor a není ve stavu, který executor ještě
provede (QUEUED / DISPATCHING / SUBMITTED). Každá položka = krátká transakce pod zámkem zařízení a položky + auditní
záznam (ESL_UPDATED, stage `ops_close_stuck_item`). Bez `apply` jen spočítá (dry-run).
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from sqlalchemy import text
from sqlalchemy.orm import Session

_CANDIDATES = text("""
SELECT i.id, i.job_id, i.esl_device_id, o.id AS operation_id, o.status, o.next_attempt_at, o.failure_message
FROM esl_update_job_items i JOIN hardware_operations o ON o.id = i.hardware_operation_id
WHERE i.tenant_id = :tenant AND i.status = 'PROCESSING' AND i.updated_at < :before
  AND o.status NOT IN ('QUEUED', 'DISPATCHING', 'SUBMITTED')
  AND (o.lease_token IS NULL OR o.lease_expires_at <= now())
ORDER BY i.updated_at
""")
_COUNT = text("SELECT count(*) FROM esl_update_job_items WHERE tenant_id = :tenant AND status = 'PROCESSING'")


def close(db: Session, tenant_slug: str, *, older_than: timedelta, apply: bool, now: datetime | None = None) -> dict:
    from app.hardware.operations import OperationStatus
    from app.models.audit import AuditAction
    from app.models.esl import ESLDevice, ESLUpdateJobItem
    from app.services.audit_service import write_audit_log
    from app.services.esl_update_service import project_operation_to_items, settle_job_statuses

    now = now or datetime.now(timezone.utc)
    tenant_id = db.execute(text("SELECT id FROM tenants WHERE slug = :s"), {"s": tenant_slug}).scalar()
    if tenant_id is None:
        raise ValueError(f"Tenant {tenant_slug!r} neexistuje")
    rows = db.execute(_CANDIDATES, {"tenant": tenant_id, "before": now - older_than}).all()
    processing_before = db.execute(_COUNT, {"tenant": tenant_id}).scalar()
    db.rollback()
    report = {"tenant": tenant_slug, "mode": "apply" if apply else "dry-run",
              "older_than_minutes": older_than.total_seconds() / 60, "processing_items_before": processing_before,
              "candidates": len(rows), "closed": 0, "skipped": 0, "by_operation_status": {}}
    for row in rows:
        report["by_operation_status"][row.status] = report["by_operation_status"].get(row.status, 0) + 1
    if not apply:
        return report
    for row in rows:
        db.query(ESLDevice.id).filter(ESLDevice.id == row.esl_device_id).with_for_update(key_share=True).first()
        item = (db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.id == row.id, ESLUpdateJobItem.status == "PROCESSING")
                .populate_existing().with_for_update().first())
        if item is None:
            db.rollback()
            report["skipped"] += 1
            continue
        project_operation_to_items(db, [item], OperationStatus(row.status), now=now, last_error=row.failure_message,
                                   next_attempt_at=row.next_attempt_at)
        write_audit_log(
            db, tenant_id=tenant_id, action=AuditAction.ESL_UPDATED, entity_type="ESLUpdateJobItem", entity_id=str(item.id),
            source="OPS", system_actor=True, commit=False,
            details={"stage": "ops_close_stuck_item", "job_id": str(row.job_id), "device_id": str(row.esl_device_id),
                     "operation_id": str(row.operation_id), "operation_status": row.status,
                     "item_status_after": item.status.value, "reason": "ADR 8A-SCALE-1F/12 (uvízlo před opravou)"},
        )
        db.commit()
        report["closed"] += 1
    settle_job_statuses(db)
    report["processing_items_after"] = db.execute(_COUNT, {"tenant": tenant_id}).scalar()
    db.rollback()
    return report
