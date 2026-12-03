"""
PERF-2D: retence obrazových dat ESL renderů (`esl_renders.image_base64`) — VYPNUTO ve výchozím stavu.

Proč: každý pokus o update zařízení zakládá nový `ESLRender` s PNG v base64 (TEXT). Aplikace obrázek
po odeslání adapteru už nikdy nečte (detail ESL čte jen metadata šablony posledního renderu), takže
historie renderů roste lineárně s počtem updatů a tvoří převážnou část úložiště tabulky.

Co dělá: u ZPŮSOBILÝCH renderů nastaví `image_base64 = NULL`. Řádek, jeho metadata
(`template_version_id`, `product_id`, `rendered_data` snapshot, `created_at`) i všechny odkazy
(`esl_update_job_items.render_id`, audit) ZŮSTÁVAJÍ — žádné DELETE, žádná změna historie jobů/auditu.

Chráněné (nikdy se nečistí):
  1. nejnovější render každého zařízení (aktuální desired render),
  2. nejnovější render každého zařízení odkazovaný SUCCESS položkou (poslední potvrzený stav),
  3. render odkazovaný položkou QUEUED/PROCESSING/RETRYING (probíhající/čekající doručení),
  4. render odkazovaný FAILED položkou mladší než `failed_keep_days` (vyšetřování selhání),
  5. cokoliv mladšího než `retention_days`.
Náhledy kampaní se neukládají (build_preview je read-only), takže tu nejsou co chránit.

Bezpečnost provozu:
  - `dry_run=True` je výchozí a je vždy povolený (jen čte a počítá);
  - skutečný běh vyžaduje `RENDER_RETENTION_ENABLED=true` (výchozí false) — nebo explicitní
    `force_enabled=True` (izolovaný benchmark/testy); ŽÁDNÝ beat task ho automaticky nespouští;
  - minimální `retention_days` / `failed_keep_days` = 7; práce po dávkách (`batch_size`) s commitem
    na dávku (krátké zámky řádků, žádná dlouhá transakce nad velkou tabulkou).
Uvolněné místo se vrací do tabulky (autovacuum ho znovu použije); fyzické zmenšení souboru = ruční
`VACUUM FULL`/pg_repack v údržbovém okně (mimo tento kód).

Obchodní/právní délku retence tento kód NEURČUJE — výchozí hodnoty jsou technické a musí je potvrdit
provozovatel (viz PERF-2D report).
"""
from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone

from sqlalchemy import text
from sqlalchemy.orm import Session

from app.core.config import settings

MIN_DAYS = 7

_PROTECTED = """
    SELECT id FROM (
        SELECT DISTINCT ON (esl_device_id) id FROM esl_renders
        {tenant_filter_r}
        ORDER BY esl_device_id, created_at DESC, id DESC
    ) newest
    UNION
    SELECT render_id FROM (
        SELECT DISTINCT ON (esl_device_id) render_id FROM esl_update_job_items
        WHERE render_id IS NOT NULL AND status = 'SUCCESS' {tenant_filter_i}
        ORDER BY esl_device_id, updated_at DESC, id DESC
    ) confirmed
    UNION
    SELECT render_id FROM esl_update_job_items
    WHERE render_id IS NOT NULL AND status IN ('QUEUED', 'PROCESSING', 'RETRYING') {tenant_filter_i}
    UNION
    SELECT render_id FROM esl_update_job_items
    WHERE render_id IS NOT NULL AND status = 'FAILED' AND updated_at >= :failed_cutoff {tenant_filter_i}
"""


def _eligible_sql(tenant_id: uuid.UUID | None) -> str:
    r = "WHERE tenant_id = :tenant_id" if tenant_id else ""
    i = "AND tenant_id = :tenant_id" if tenant_id else ""
    t = "AND r.tenant_id = :tenant_id" if tenant_id else ""
    return f"""
        WITH protected AS ({_PROTECTED.format(tenant_filter_r=r, tenant_filter_i=i)})
        SELECT r.id, octet_length(r.image_base64) AS bytes, r.created_at FROM esl_renders r
        WHERE r.image_base64 IS NOT NULL AND r.created_at < :cutoff {t}
          AND NOT EXISTS (SELECT 1 FROM protected p WHERE p.id = r.id)
    """


def prune_render_images(
    db: Session, *, retention_days: int | None = None, failed_keep_days: int | None = None,
    dry_run: bool = True, force_enabled: bool = False, tenant_id: uuid.UUID | None = None,
    batch_size: int = 1000, now: datetime | None = None,
) -> dict:
    retention_days = settings.RENDER_RETENTION_DAYS if retention_days is None else retention_days
    failed_keep_days = settings.RENDER_RETENTION_FAILED_KEEP_DAYS if failed_keep_days is None else failed_keep_days
    if retention_days < MIN_DAYS or failed_keep_days < MIN_DAYS:
        raise ValueError(f"retention_days i failed_keep_days musí být >= {MIN_DAYS}")
    enabled = bool(settings.RENDER_RETENTION_ENABLED or force_enabled)
    now = now or datetime.now(timezone.utc)
    params: dict = {"cutoff": now - timedelta(days=retention_days),
                    "failed_cutoff": now - timedelta(days=failed_keep_days)}
    if tenant_id:
        params["tenant_id"] = tenant_id
    report = {
        "mode": "dry-run" if dry_run else "apply", "enabled": enabled, "retention_days": retention_days,
        "failed_keep_days": failed_keep_days, "cutoff": params["cutoff"].isoformat(),
        "tenant_id": str(tenant_id) if tenant_id else None,
    }
    sql = _eligible_sql(tenant_id)
    if dry_run:
        row = db.execute(text(f"SELECT count(*), coalesce(sum(bytes), 0) FROM ({sql}) e"), params).one()
        db.rollback()
        return {**report, "eligible_renders": int(row[0]), "eligible_image_bytes": int(row[1])}
    if not enabled:
        raise PermissionError("Render retention je vypnutá (RENDER_RETENTION_ENABLED=false) — povolen jen dry-run.")
    pruned = freed = batches = 0
    while True:
        batch = db.execute(text(f"{sql} ORDER BY r.created_at, r.id LIMIT :lim"),
                           {**params, "lim": batch_size}).all()
        if not batch:
            break
        db.execute(
            text("UPDATE esl_renders SET image_base64 = NULL, updated_at = now() "
                 "WHERE id = ANY(:ids) AND image_base64 IS NOT NULL"),
            {"ids": [row[0] for row in batch]},
        )
        db.commit()
        pruned += len(batch)
        freed += sum(int(row[1] or 0) for row in batch)
        batches += 1
    return {**report, "pruned_renders": pruned, "pruned_image_bytes": freed, "batches": batches}
