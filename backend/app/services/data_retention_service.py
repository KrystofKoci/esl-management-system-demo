"""
8A-SCALE-1G: retence PROVOZNÍCH dat (ADR 8A-SCALE-1G/4). Odděleně od retence osobních údajů (privacy_service, 12B)
a od zákonné cenové evidence.

Kategorie (lhůta ve dnech; výchozí v nastavení, přepis na tenant v `tenant_data_retention.config`, 0 = vypnuto):

    jobs        update joby + jejich položky, které jsou celé dokončené a starší než lhůta
    operations  dokončené hardware operace + jejich pokusy starší než lhůta; NIKDY nejnovější operace daného druhu na
                zařízení (GC artefaktů a důkaz posledního obsahu se o ni opírá), operace, na kterou čeká otevřená
                položka, ani zkouška circuitu
    renders     rendery starší než lhůta, na které už neodkazuje žádná operace ani položka; NIKDY nejnovější render
                zařízení (artefakty pak uklidí hodinové GC)
    events      VYŘEŠENÉ provozní události (system_events) starší než lhůta; otevřené nikdy
    health      historie přechodů zdraví brány (gateway_health_transitions) starší než lhůta

NIKDY: shelf_price_history a selling_price_history (zákonná evidence, vlastní 3letá lhůta — 8A-2B-11), audit_logs
(append-only, bezpečnostní události s vlastní lhůtou z 12B), notifikace (řeší privacy retence). Seznam je v reportu.

Běh: po tenantech a kategoriích, dávka RETENTION_BATCH_SIZE v krátké transakci, nejvýš RETENTION_MAX_BATCHES dávek
na kategorii a tenant (zbytek příští noc). Bez RETENTION_ENABLED jen spočítá, co by smazal (dry-run).
"""
from __future__ import annotations

import json
import logging
import uuid
from datetime import datetime, timedelta, timezone

from sqlalchemy import bindparam, text
from sqlalchemy.dialects.postgresql import ARRAY, UUID as PG_UUID
from sqlalchemy.orm import Session

from app.core.config import settings

logger = logging.getLogger(__name__)

CATEGORIES = ("jobs", "operations", "renders", "events", "health")
NEVER_DELETED = ("shelf_price_history", "selling_price_history", "audit_logs")
MIN_DAYS = 7
_OPEN_ITEMS = "('QUEUED', 'PROCESSING', 'RETRYING')"
_TERMINAL_OPS = "('CONFIRMED', 'FAILED', 'CANCELLED', 'EXPIRED', 'SUPERSEDED')"

_IDS = {
    "jobs": f"""
        SELECT j.id FROM esl_update_jobs j
        WHERE j.tenant_id = :tenant AND j.created_at < :cutoff
          AND NOT EXISTS (SELECT 1 FROM esl_update_job_items i WHERE i.job_id = j.id AND i.status IN {_OPEN_ITEMS})
        ORDER BY j.created_at LIMIT :batch""",
    "operations": f"""
        SELECT o.id FROM hardware_operations o
        WHERE o.tenant_id = :tenant AND o.created_at < :cutoff AND o.finished_at < :cutoff AND o.status IN {_TERMINAL_OPS}
          AND EXISTS (SELECT 1 FROM hardware_operations n WHERE n.device_id = o.device_id AND n.kind = o.kind
                      AND n.created_at > o.created_at)
          AND NOT EXISTS (SELECT 1 FROM esl_update_job_items i WHERE i.hardware_operation_id = o.id AND i.status IN {_OPEN_ITEMS})
          AND NOT EXISTS (SELECT 1 FROM hardware_circuits c WHERE c.probe_operation_id = o.id)
        ORDER BY o.created_at LIMIT :batch""",
    "renders": """
        SELECT r.id FROM esl_renders r
        WHERE r.tenant_id = :tenant AND r.created_at < :cutoff
          AND EXISTS (SELECT 1 FROM esl_renders n WHERE n.esl_device_id = r.esl_device_id AND n.created_at > r.created_at)
          AND NOT EXISTS (SELECT 1 FROM hardware_operations o WHERE o.render_id = r.id)
          AND NOT EXISTS (SELECT 1 FROM esl_update_job_items i WHERE i.render_id = r.id)
        ORDER BY r.created_at LIMIT :batch""",
    "events": """
        SELECT e.id FROM system_events e
        WHERE e.tenant_id = :tenant AND e.is_resolved AND COALESCE(e.resolved_at, e."timestamp") < :cutoff
        ORDER BY e."timestamp" LIMIT :batch""",
    "health": """
        SELECT h.id FROM gateway_health_transitions h
        WHERE h.tenant_id = :tenant AND h.observed_at < :cutoff
        ORDER BY h.observed_at LIMIT :batch""",
}
_DELETE = {
    "jobs": ("DELETE FROM esl_update_job_items WHERE job_id = ANY(:ids)", "DELETE FROM esl_update_jobs WHERE id = ANY(:ids)"),
    "operations": ("DELETE FROM hardware_operation_attempts WHERE operation_id = ANY(:ids)",
                   "UPDATE esl_update_job_items SET hardware_operation_id = NULL WHERE hardware_operation_id = ANY(:ids)",
                   "DELETE FROM hardware_operations WHERE id = ANY(:ids)"),
    "renders": ("DELETE FROM esl_renders WHERE id = ANY(:ids)",),
    "events": ("DELETE FROM system_events WHERE id = ANY(:ids)",),
    "health": ("DELETE FROM gateway_health_transitions WHERE id = ANY(:ids)",),
}


def _default_days() -> dict:
    return {"jobs": settings.RETENTION_JOBS_DAYS, "operations": settings.RETENTION_OPERATIONS_DAYS,
            "renders": settings.RETENTION_RENDERS_DAYS, "events": settings.RETENTION_EVENTS_DAYS,
            "health": settings.RETENTION_HEALTH_DAYS}


def validate_config(config: dict) -> dict:
    """{kategorie_days: dny} -> normalizovaná konfigurace. 0 = kategorie vypnutá; jinak nejméně MIN_DAYS."""
    out = {}
    for key, value in (config or {}).items():
        name = key[:-5] if key.endswith("_days") else key
        if name not in CATEGORIES:
            raise ValueError(f"Neznámá kategorie retence: {key}")
        days = int(value)
        if days != 0 and days < MIN_DAYS:
            raise ValueError(f"Lhůta {key} musí být 0 (vypnuto) nebo nejméně {MIN_DAYS} dní")
        out[f"{name}_days"] = days
    return out


def tenant_days(db: Session, tenant_id: uuid.UUID) -> dict:
    row = db.execute(text("SELECT config FROM tenant_data_retention WHERE tenant_id = :t"), {"t": tenant_id}).first()
    days = _default_days()
    for key, value in validate_config(row[0] if row else {}).items():
        days[key[:-5]] = value
    return days


def configure(db: Session, tenant_id: uuid.UUID, config: dict) -> dict:
    """Uloží lhůty tenantu (ops_cli). Commituje."""
    normalized = validate_config(config)
    db.execute(text("""INSERT INTO tenant_data_retention (tenant_id, config, updated_at) VALUES (:t, CAST(:c AS jsonb), now())
                       ON CONFLICT (tenant_id) DO UPDATE SET config = EXCLUDED.config, updated_at = now()"""),
               {"t": tenant_id, "c": json.dumps(normalized)})
    db.commit()
    return normalized


def run(db: Session, *, dry_run: bool | None = None, now: datetime | None = None, tenant_id: uuid.UUID | None = None) -> dict:
    now = now or datetime.now(timezone.utc)
    dry = (not settings.RETENTION_ENABLED) if dry_run is None else dry_run
    report: dict = {"mode": "dry-run" if dry else "apply", "enabled": bool(settings.RETENTION_ENABLED), "at": now.isoformat(),
                    "batch_size": settings.RETENTION_BATCH_SIZE, "max_batches": settings.RETENTION_MAX_BATCHES,
                    "never_deleted": list(NEVER_DELETED), "notifications": "privacy_retention", "tenants": {}}
    tenants = [row[0] for row in db.execute(text("SELECT id FROM tenants ORDER BY id"))]
    db.rollback()
    for tid in tenants:
        if tenant_id is not None and tid != tenant_id:
            continue
        days = tenant_days(db, tid)
        db.rollback()
        report["tenants"][str(tid)] = {name: _category(db, tid, name, days[name], now, dry) for name in CATEGORIES}
    totals = {name: sum(t[name]["processed"] for t in report["tenants"].values()) for name in CATEGORIES}
    report["processed"] = totals
    logger.info("data_retention", extra={"mode": report["mode"], **{f"{k}_processed": v for k, v in totals.items()}})
    return report


def _category(db: Session, tenant_id, name: str, days: int, now: datetime, dry: bool) -> dict:
    entry = {"days": days, "eligible": 0, "processed": 0}
    if days <= 0:
        return entry
    cutoff = now - timedelta(days=days)
    entry["cutoff"] = cutoff.isoformat()
    select_ids = text(_IDS[name])
    deletes = [text(sql).bindparams(bindparam("ids", type_=ARRAY(PG_UUID(as_uuid=True)))) for sql in _DELETE[name]]
    for _ in range(settings.RETENTION_MAX_BATCHES):
        ids = [row[0] for row in db.execute(select_ids, {"tenant": tenant_id, "cutoff": cutoff,
                                                         "batch": settings.RETENTION_BATCH_SIZE})]
        entry["eligible"] += len(ids)
        if dry or not ids:
            db.rollback()
            break
        for statement in deletes:
            db.execute(statement, {"ids": ids})
        db.commit()
        entry["processed"] += len(ids)
        if len(ids) < settings.RETENTION_BATCH_SIZE:
            break
    return entry
