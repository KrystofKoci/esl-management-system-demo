"""
OPS-2: provozní diagnostika Celery runtime (worker / beat / periodic tasky).

Tři nezávislé zdroje pravdy, které `GET /api/ops/status` porovnává:

1) EXPECTED schedule — `celery_app.conf.beat_schedule` načtený z kódu, který
   PRÁVĚ běží v API procesu -> `schedule_fingerprint(...)`.
2) RUNTIME schedule — co skutečně běžící Beat proces načetl při svém startu.
   Beat ho publikuje do Redis (`BEAT_HEARTBEAT_KEY`) z vlastní scheduler
   smyčky (viz app/core/celery_observability.HeartbeatPersistentScheduler),
   nezávisle na tom, zda naplánuje nějaký task. Beat se starým kódem
   (historický incident: chyběl `reconcile_campaign_render_state`) publikuje
   jiný fingerprint -> `schedule_match = false`.
3) PERIODIC TASK EVIDENCE — tabulka `periodic_task_runs`, zapisovaná společným
   Celery signal hookem ve workeru (last_started/succeeded/failed, last_result).

Nic zde nečte ani nevrací tenant business data ani secrets.
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import socket
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from pathlib import Path
from typing import Any, Callable

from celery.schedules import crontab, schedule as celery_schedule
from sqlalchemy import text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from app.core.logging_config import redact_text
from app.models.ops import PeriodicTaskRun

logger = logging.getLogger(__name__)

BEAT_HEARTBEAT_KEY = "esl:ops:beat:heartbeat"
# Jak často Beat scheduler smyčka publikuje heartbeat (a zároveň maximální
# doba spánku scheduler smyčky — viz HeartbeatPersistentScheduler.tick).
BEAT_HEARTBEAT_INTERVAL_SECONDS = 15
# Heartbeat starší než 3× interval + grace = Beat proces/scheduler smyčka nežije.
BEAT_HEARTBEAT_STALE_AFTER_SECONDS = 3 * BEAT_HEARTBEAT_INTERVAL_SECONDS + 30
# TTL klíče — dlouhý záměrně, aby šlo rozlišit "stale" (běžel, přestal) od
# "missing" (nikdy neběžel / Redis vyprázdněn).
BEAT_HEARTBEAT_TTL_SECONDS = 24 * 3600

# Periodic task je stale, pokud poslední úspěch je starší než 3× interval + grace.
PERIODIC_STALE_MULTIPLIER = 3
PERIODIC_STALE_GRACE_SECONDS = 120

LAST_ERROR_MAX_LEN = 1000

# Automatické entries, které Celery Beat přidává sám (ne z našeho kódu).
_BUILTIN_BEAT_ENTRIES = frozenset({"celery.backend_cleanup"})


# --------------------------------------------------------------------------------------
# Schedule fingerprint
# --------------------------------------------------------------------------------------

def describe_schedule(sched: Any) -> str:
    """Deterministický textový popis schedule objektu (nezávislý na id()/pořadí)."""
    if isinstance(sched, crontab):
        return (
            f"crontab(minute={sched._orig_minute}, hour={sched._orig_hour}, "
            f"day_of_week={sched._orig_day_of_week}, day_of_month={sched._orig_day_of_month}, "
            f"month_of_year={sched._orig_month_of_year})"
        )
    if isinstance(sched, celery_schedule):
        return f"every({sched.run_every.total_seconds():g}s)"
    if isinstance(sched, timedelta):
        return f"every({sched.total_seconds():g}s)"
    if isinstance(sched, (int, float)):
        return f"every({float(sched):g}s)"
    return repr(sched)


def schedule_interval_seconds(sched: Any) -> int:
    """
    Nejdelší očekávaná mezera mezi dvěma běhy — základ pro stale threshold.
    crontab: přes minutové pole, pokud běží každou hodinu/den; jinak konzervativně 24 h.
    """
    if isinstance(sched, crontab):
        full_hours = len(sched.hour) == 24
        full_days = len(sched.day_of_week) == 7 and len(sched.day_of_month) >= 31 and len(sched.month_of_year) == 12
        if full_hours and full_days:
            minutes = sorted(sched.minute)
            if len(minutes) == 1:
                return 3600
            gaps = [b - a for a, b in zip(minutes, minutes[1:])] + [60 - minutes[-1] + minutes[0]]
            return max(gaps) * 60
        return 24 * 3600
    if isinstance(sched, celery_schedule):
        return int(sched.run_every.total_seconds())
    if isinstance(sched, timedelta):
        return int(sched.total_seconds())
    if isinstance(sched, (int, float)):
        return int(sched)
    return 24 * 3600


def stale_after_seconds(interval_seconds: int) -> int:
    return PERIODIC_STALE_MULTIPLIER * interval_seconds + PERIODIC_STALE_GRACE_SECONDS


def beat_schedule_entries(beat_schedule: dict) -> list[dict]:
    """Kanonický, seřazený seznam entries (vstup fingerprintu i ops výstupu)."""
    entries = []
    for name in sorted(beat_schedule):
        entry = beat_schedule[name]
        sched = entry.get("schedule")
        entries.append({
            "name": name,
            "task": entry.get("task"),
            "schedule": describe_schedule(sched),
            "args": list(entry.get("args") or []),
            "kwargs": dict(entry.get("kwargs") or {}),
            "options": dict(entry.get("options") or {}),
        })
    return entries


def schedule_fingerprint(entries: list[dict]) -> str:
    canonical = json.dumps(entries, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


def expected_schedule(celery_app) -> tuple[list[dict], str]:
    entries = beat_schedule_entries(celery_app.conf.beat_schedule or {})
    return entries, schedule_fingerprint(entries)


def beat_task_names(celery_app) -> set[str]:
    return {e.get("task") for e in (celery_app.conf.beat_schedule or {}).values() if e.get("task")}


# --------------------------------------------------------------------------------------
# Beat heartbeat (Redis)
# --------------------------------------------------------------------------------------

def build_beat_heartbeat(celery_app, *, started_at: datetime, scheduler_entries: list[str] | None = None,
                         now: datetime | None = None) -> dict:
    entries, fingerprint = expected_schedule(celery_app)
    now = now or datetime.now(timezone.utc)
    return {
        "started_at": started_at.isoformat(),
        "heartbeat_at": now.isoformat(),
        "hostname": socket.gethostname(),
        "pid": os.getpid(),
        "schedule_fingerprint": fingerprint,
        "entries": [{"name": e["name"], "task": e["task"], "schedule": e["schedule"]} for e in entries],
        "scheduler_entries": sorted(scheduler_entries or []),
        "heartbeat_interval_seconds": BEAT_HEARTBEAT_INTERVAL_SECONDS,
    }


def publish_beat_heartbeat(redis_client, payload: dict) -> None:
    redis_client.set(BEAT_HEARTBEAT_KEY, json.dumps(payload), ex=BEAT_HEARTBEAT_TTL_SECONDS)


def read_beat_heartbeat(redis_client) -> dict | None:
    raw = redis_client.get(BEAT_HEARTBEAT_KEY)
    if raw is None:
        return None
    try:
        return json.loads(raw)
    except (TypeError, ValueError):
        return None


def get_redis_client():
    import redis as redis_lib
    from app.core.config import settings
    return redis_lib.Redis.from_url(settings.REDIS_URL, socket_timeout=2, socket_connect_timeout=2)


# --------------------------------------------------------------------------------------
# Periodic task evidence (DB upsert)
# --------------------------------------------------------------------------------------

def _json_safe_result(result: Any) -> dict | None:
    if result is None:
        return None
    if isinstance(result, dict):
        try:
            return json.loads(json.dumps(result, default=str))
        except (TypeError, ValueError):
            return {"value": str(result)[:500]}
    return {"value": str(result)[:500]}


def _upsert_run(db: Session, task_name: str, values: dict) -> None:
    stmt = pg_insert(PeriodicTaskRun).values(task_name=task_name, **values)
    stmt = stmt.on_conflict_do_update(index_elements=[PeriodicTaskRun.task_name], set_=values)
    db.execute(stmt)
    db.commit()


def record_task_started(db: Session, task_name: str, *, task_id: str | None, hostname: str | None,
                        now: datetime | None = None) -> None:
    _upsert_run(db, task_name, {
        "last_started_at": now or datetime.now(timezone.utc),
        "hostname": hostname, "last_task_id": task_id,
    })


def record_task_succeeded(db: Session, task_name: str, *, result: Any, duration_ms: int | None,
                          now: datetime | None = None) -> None:
    _upsert_run(db, task_name, {
        "last_succeeded_at": now or datetime.now(timezone.utc),
        "last_result": _json_safe_result(result),
        "last_duration_ms": duration_ms,
    })


def record_task_skipped(db: Session, task_name: str, *, reason: str, now: datetime | None = None) -> None:
    """PERF-2A: běh přeskočený overlap lockem — last_succeeded_at/last_result se NEMĚNÍ."""
    _upsert_run(db, task_name, {
        "last_skipped_at": now or datetime.now(timezone.utc),
        "last_skip_reason": reason[:64],
    })


def record_task_failed(db: Session, task_name: str, *, error: BaseException | str, duration_ms: int | None,
                       now: datetime | None = None) -> None:
    message = error if isinstance(error, str) else f"{type(error).__name__}: {error}"
    _upsert_run(db, task_name, {
        "last_failed_at": now or datetime.now(timezone.utc),
        "last_error": redact_text(message)[:LAST_ERROR_MAX_LEN],
        "last_duration_ms": duration_ms,
    })


# --------------------------------------------------------------------------------------
# Alembic schema check (levné — head se čte ze souborů JEDNOU za proces)
# --------------------------------------------------------------------------------------

@lru_cache(maxsize=1)
def expected_alembic_heads() -> tuple[str, ...]:
    from alembic.script import ScriptDirectory
    script_dir = Path(__file__).resolve().parents[2] / "alembic"
    return tuple(sorted(ScriptDirectory(str(script_dir)).get_heads()))


def check_schema(db: Session) -> dict:
    try:
        current = [r[0] for r in db.execute(text("SELECT version_num FROM alembic_version")).all()]
    except Exception:  # noqa: BLE001 — diagnostika nesmí shodit endpoint
        logger.exception("ops_schema_check_failed")
        db.rollback()
        return {"status": "error", "current": None, "expected_heads": None, "match": False}
    try:
        heads = list(expected_alembic_heads())
    except Exception:  # noqa: BLE001
        logger.exception("ops_alembic_heads_failed")
        return {"status": "error", "current": sorted(current), "expected_heads": None, "match": False}
    match = sorted(current) == heads
    return {"status": "ok" if match else "mismatch", "current": sorted(current), "expected_heads": heads, "match": match}


# --------------------------------------------------------------------------------------
# Status evaluation
# --------------------------------------------------------------------------------------

def _parse_dt(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(value)
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _iso(dt: datetime | None) -> str | None:
    return dt.isoformat() if dt else None


def ping_workers(celery_app, timeout: float = 1.0) -> dict:
    try:
        replies = celery_app.control.ping(timeout=timeout) or []
    except Exception as exc:  # noqa: BLE001
        logger.warning("ops_worker_ping_failed", extra={"error": f"{type(exc).__name__}: {exc}"})
        return {"status": "unreachable", "workers": [], "error": type(exc).__name__}
    workers = sorted(name for reply in replies for name in reply)
    return {"status": "reachable" if workers else "unreachable", "workers": workers}


def evaluate_beat(heartbeat: dict | None, *, expected_entries: list[dict], expected_fp: str, now: datetime) -> dict:
    expected_names = [e["name"] for e in expected_entries]
    if heartbeat is None:
        return {
            "status": "missing", "heartbeat_at": None, "age_seconds": None, "started_at": None,
            "hostname": None, "pid": None, "runtime_fingerprint": None, "expected_fingerprint": expected_fp,
            "schedule_match": False, "runtime_entries": [], "missing_entries": expected_names,
            "unexpected_entries": [], "stale_after_seconds": BEAT_HEARTBEAT_STALE_AFTER_SECONDS,
        }
    heartbeat_at = _parse_dt(heartbeat.get("heartbeat_at"))
    age = (now - heartbeat_at).total_seconds() if heartbeat_at else None
    status = "present" if age is not None and age <= BEAT_HEARTBEAT_STALE_AFTER_SECONDS else "stale"
    runtime_entries = heartbeat.get("entries") or []
    runtime_names = [e.get("name") for e in runtime_entries]
    runtime_fp = heartbeat.get("schedule_fingerprint")
    return {
        "status": status,
        "heartbeat_at": heartbeat.get("heartbeat_at"),
        "age_seconds": round(age, 1) if age is not None else None,
        "started_at": heartbeat.get("started_at"),
        "hostname": heartbeat.get("hostname"),
        "pid": heartbeat.get("pid"),
        "runtime_fingerprint": runtime_fp,
        "expected_fingerprint": expected_fp,
        "schedule_match": runtime_fp == expected_fp,
        "runtime_entries": runtime_entries,
        "missing_entries": [n for n in expected_names if n not in runtime_names],
        "unexpected_entries": [n for n in runtime_names if n not in expected_names and n not in _BUILTIN_BEAT_ENTRIES],
        "stale_after_seconds": BEAT_HEARTBEAT_STALE_AFTER_SECONDS,
    }


def evaluate_periodic_tasks(db: Session, celery_app, *, now: datetime) -> list[dict]:
    rows = {r.task_name: r for r in db.query(PeriodicTaskRun).all()}
    out = []
    for name in sorted(celery_app.conf.beat_schedule or {}):
        entry = celery_app.conf.beat_schedule[name]
        task_name = entry.get("task")
        interval = schedule_interval_seconds(entry.get("schedule"))
        threshold = stale_after_seconds(interval)
        row = rows.get(task_name)
        warnings: list[str] = []
        never_ran = row is None or (row.last_started_at is None and row.last_succeeded_at is None and row.last_failed_at is None)
        last_ok = row.last_succeeded_at if row else None
        # Bez jediného úspěchu se stáří měří od posledního startu — první (dlouhý)
        # běh, který právě probíhá, tedy není okamžitě "stale".
        reference = last_ok or (row.last_started_at if row else None)
        stale = not never_ran and (reference is None or (now - reference).total_seconds() > threshold)
        failing = bool(row and row.last_failed_at and (last_ok is None or row.last_failed_at > last_ok))
        # PERF-2A: přeskočený běh (overlap) svůj prerun start ukončuje taky — jinak by vypadal jako
        # věčně probíhající. Stale/failing dál rozhoduje VÝHRADNĚ poslední skutečný úspěch/selhání.
        finished = [t for t in ((row.last_succeeded_at, row.last_failed_at, row.last_skipped_at) if row else ()) if t]
        in_progress = bool(row and row.last_started_at and all(row.last_started_at > t for t in finished))
        errors = None
        if row and isinstance(row.last_result, dict):
            raw_errors = row.last_result.get("errors")
            if isinstance(raw_errors, (int, float)) and raw_errors > 0:
                errors = int(raw_errors)
                warnings.append(f"last_result.errors={errors}")
        if never_ran:
            warnings.append("never_ran")
        if stale:
            warnings.append(f"stale: no success within {threshold}s")
        if failing:
            warnings.append("last run failed")
        out.append({
            "entry": name,
            "task": task_name,
            "interval_seconds": interval,
            "stale_after_seconds": threshold,
            "last_started_at": _iso(row.last_started_at) if row else None,
            "last_succeeded_at": _iso(last_ok),
            "last_failed_at": _iso(row.last_failed_at) if row else None,
            "last_duration_ms": row.last_duration_ms if row else None,
            "last_result": row.last_result if row else None,
            "last_error": (row.last_error if failing else None) if row else None,
            "hostname": row.hostname if row else None,
            "last_skipped_at": _iso(row.last_skipped_at) if row else None,
            "last_skip_reason": row.last_skip_reason if row else None,
            "never_ran": never_ran,
            "in_progress": in_progress,
            "stale": stale,
            "failing": failing,
            "errors": errors,
            "status": "warning" if warnings else "ok",
            "warnings": warnings,
        })
    return out


# NOTIFY-2: e-mail outbox je "stuck", pokud nejstarší SPLATNÝ PENDING čeká déle než toto.
NOTIFICATION_STUCK_AFTER_SECONDS = 600


def evaluate_notifications(db: Session, *, now: datetime) -> dict:
    """Stav outboxu (jen počty/časy — žádné adresy, obsah ani tenant data)."""
    from sqlalchemy import func

    from app.core.config import settings
    from app.models.notification import NotificationDelivery

    counts = dict(
        db.query(NotificationDelivery.status, func.count())
        .filter(NotificationDelivery.channel == "EMAIL")
        .group_by(NotificationDelivery.status).all()
    )
    oldest_due = db.query(func.min(NotificationDelivery.next_attempt_at)).filter(
        NotificationDelivery.channel == "EMAIL", NotificationDelivery.status == "PENDING",
        NotificationDelivery.next_attempt_at <= now,
    ).scalar()
    oldest_age = round((now - oldest_due).total_seconds(), 1) if oldest_due else None
    run = db.get(PeriodicTaskRun, "app.worker.dispatch_notifications")
    problems = []
    if counts.get("FAILED", 0) > 0:
        problems.append("notifications_failed")
    if oldest_age is not None and oldest_age > NOTIFICATION_STUCK_AFTER_SECONDS:
        problems.append("notifications_outbox_stuck")
    return {
        "email_enabled": settings.NOTIFY_EMAIL_ENABLED,
        "pending": counts.get("PENDING", 0), "sending": counts.get("SENDING", 0),
        "failed": counts.get("FAILED", 0), "sent": counts.get("SENT", 0),
        "suppressed": counts.get("SUPPRESSED", 0), "skipped": counts.get("SKIPPED", 0),
        "oldest_due_pending_age_seconds": oldest_age,
        "dispatcher_last_succeeded_at": _iso(run.last_succeeded_at) if run else None,
        "status": "warning" if problems else "ok",
        "problems": problems,
    }


# PERF-2A: poll zprávy expirují po 270 s a beat posílá 1 za 5 min — víc čekajících zpráv v polling
# frontě znamená, že ji žádný polling worker nevybírá (worker ping by to neodhalil, pokud běží
# výchozí worker).
POLL_QUEUE_BACKLOG_PROBLEM = 3


def evaluate_queues(celery_app, *, broker_client=None) -> dict:
    """Délky Celery front (Redis LLEN) — výchozí a polling. Chyba brokeru = status unknown."""
    names = sorted({celery_app.conf.task_default_queue or "celery"} | {
        r.get("queue") for r in (celery_app.conf.task_routes or {}).values() if isinstance(r, dict) and r.get("queue")})
    out = {"status": "ok", "lengths": {}, "problems": []}
    try:
        if broker_client is None:
            import redis as redis_lib
            from app.core.config import settings
            broker_client = redis_lib.Redis.from_url(settings.CELERY_BROKER_URL, socket_timeout=2, socket_connect_timeout=2)
        for name in names:
            out["lengths"][name] = int(broker_client.llen(name))
    except Exception as exc:  # noqa: BLE001
        logger.warning("ops_queue_length_failed", extra={"error": f"{type(exc).__name__}: {exc}"})
        out["status"] = "unknown"
        return out
    from app.worker import POLL_QUEUE
    if out["lengths"].get(POLL_QUEUE, 0) > POLL_QUEUE_BACKLOG_PROBLEM:
        out["status"] = "degraded"
        out["problems"].append(f"queue_backlog:{POLL_QUEUE}")
    return out


def build_ops_status(
    db: Session, celery_app, *, redis_client=None, now: datetime | None = None,
    worker_ping: Callable[[], dict] | None = None,
) -> dict:
    now = now or datetime.now(timezone.utc)
    expected_entries, expected_fp = expected_schedule(celery_app)

    worker = (worker_ping or (lambda: ping_workers(celery_app)))()

    heartbeat = None
    redis_error = None
    try:
        client = redis_client or get_redis_client()
        heartbeat = read_beat_heartbeat(client)
    except Exception as exc:  # noqa: BLE001
        logger.warning("ops_beat_heartbeat_read_failed", extra={"error": f"{type(exc).__name__}: {exc}"})
        redis_error = type(exc).__name__
    beat = evaluate_beat(heartbeat, expected_entries=expected_entries, expected_fp=expected_fp, now=now)
    if redis_error:
        beat["status"] = "unknown"
        beat["error"] = redis_error

    tasks = evaluate_periodic_tasks(db, celery_app, now=now)
    queues = evaluate_queues(celery_app)
    schema = check_schema(db)
    notifications = evaluate_notifications(db, now=now)

    problems: list[str] = []
    if worker["status"] != "reachable":
        problems.append("worker_unreachable")
    if beat["status"] != "present":
        problems.append(f"beat_{beat['status']}")
    if not beat["schedule_match"]:
        problems.append("beat_schedule_mismatch")
    for t in tasks:
        if t["warnings"]:
            problems.append(f"task:{t['entry']}")
    problems.extend(queues["problems"])
    if not schema["match"]:
        problems.append("schema_mismatch")
    problems.extend(notifications["problems"])

    return {
        "status": "ok" if not problems else "degraded",
        "checked_at": now.isoformat(),
        "problems": problems,
        "worker": worker,
        "beat": beat,
        "schedule": {
            "expected_fingerprint": expected_fp,
            "runtime_fingerprint": beat["runtime_fingerprint"],
            "schedule_match": beat["schedule_match"],
            "expected_entries": [
                {"name": e["name"], "task": e["task"], "schedule": e["schedule"]} for e in expected_entries
            ],
            "runtime_entries": beat["runtime_entries"],
        },
        "periodic_tasks": tasks,
        "queues": queues,
        "schema": schema,
        "notifications": notifications,
    }


# --------------------------------------------------------------------------------------
# SEC-PROD-4: tenant-facing souhrn
# --------------------------------------------------------------------------------------
# SUPER_ADMIN i TENANT_ADMIN jsou tenant-scoped role — platformní interní data (počty v
# notification outboxu napříč tenanty, výsledky/počítadla periodických tasků, jména workerů,
# revize schématu, schedule entries) se jim NEvracejí. Plný report: `python -m app.ops_cli status`
# (jen operátor s přístupem k hostu).
_PLATFORM_ONLY_PROBLEM_PREFIXES = ("notifications_", "queue_backlog")


def tenant_safe_status(full: dict) -> dict:
    problems = [p for p in full.get("problems", []) if not p.startswith(_PLATFORM_ONLY_PROBLEM_PREFIXES)]
    return {
        "status": "ok" if not problems else "degraded",
        "checked_at": full.get("checked_at"),
        "problems": problems,
        "components": {
            "worker": full["worker"]["status"],
            "beat": full["beat"]["status"],
            "schedule_match": bool(full["schedule"]["schedule_match"]),
            "schema_match": bool(full["schema"].get("match")),
        },
        "periodic_tasks": [
            {"entry": t["entry"], "status": t["status"], "stale": t["stale"]} for t in full.get("periodic_tasks", [])
        ],
    }
