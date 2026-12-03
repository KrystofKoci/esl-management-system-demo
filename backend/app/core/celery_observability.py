"""
OPS-2: Celery runtime observability — společné signal hooky + Beat heartbeat.

Nic zde nemění business logiku tasků ani retry/backoff/acks sémantiku; jde
výhradně o obal kolem vykonání:

- `before_task_publish`: task publikovaný v HTTP request contextu dostane
  `request_id` do message headers.
- `task_prerun`/`task_postrun`: obnoví request_id + nastaví task_id/task_name
  do logovacího kontextu; pro tasky z `beat_schedule` zapíše evidenci do
  `periodic_task_runs` (start / success + last_result / failure + last_error).
  Selhání zápisu evidence se jen zaloguje — nikdy neovlivní task.
- `setup_logging`: Celery nepřebije root logger vlastním formátem — worker i
  beat logují stejným JSON formátem jako API.

BEAT HEARTBEAT — proč vlastní scheduler třída a ne signál/periodic task:
Heartbeat nesmí záviset na tom, že Beat naplánuje nějaký task (task by
ukazoval živost workeru, ne Beatu), a Celery nemá signál "scheduler tick".
`beat_init` se vyšle jen jednou při startu. Nejmenší robustní mechanismus je
proto tenká podtřída výchozího `PersistentScheduler`, která:
  * po načtení schedule (`setup_schedule`) spočítá fingerprint a publikuje ho,
  * po KAŽDÉM `tick()` hlavní scheduler smyčky publikuje heartbeat (throttled),
  * omezí návratovou hodnotu `tick()` (dobu spánku smyčky) na
    BEAT_HEARTBEAT_INTERVAL_SECONDS — smyčka se tak probouzí nejpozději každých
    15 s i když další task je daleko; plánování tasků to nijak nemění (tick jen
    dřív zjistí, že zatím nic není due).
Heartbeat tedy vzniká přímo v scheduler smyčce: když smyčka zamrzne nebo proces
spadne, heartbeat stárne. Aktivace přes `celery_app.conf.beat_scheduler`
(app/worker.py) — docker-compose příkaz `celery ... beat` se nemění.
"""
from __future__ import annotations

import json
import logging
import os
import socket
import threading
import time
from datetime import datetime, timezone

from celery import signals
from celery.beat import PersistentScheduler

from app.core.logging_config import bind_context, configure_logging, get_request_id, reset_context
from app.services import ops_service

logger = logging.getLogger(__name__)

REQUEST_ID_HEADER = "request_id"
# 8A-SCALE-1F: čas zveřejnění zprávy (epoch s) -> ČEKÁNÍ VE FRONTĚ = start úlohy − zveřejnění. Měří se u všech úloh,
# loguje u periodických (periodic_task_finished.queue_wait_ms) a u doplnění slotů (dispatch_task_finished).
PUBLISHED_AT_HEADER = "published_at"
QUEUE_WAIT_LOGGED_TASKS = frozenset({"app.worker.refill_dispatch"})
EXECUTOR_TASK = "app.worker.execute_hardware_operation"
EXECUTOR_GAUGE_KEY = "esl:executor:gauge:{hostname}"

_task_started: dict[str, float] = {}
_task_ctx_tokens: dict[str, dict] = {}
_task_queue_wait: dict[str, float] = {}
# 8A-SCALE-2F (N5): RSS procesu na začátku periodické úlohy -> log `periodic_task_finished` nese rss_kib a rss_delta_kib,
# takže růst paměti workeru jde přiřadit k typům úloh (a ověřit recyklaci procesů).
_task_rss: dict[str, int | None] = {}
_PAGE_KIB = (os.sysconf("SC_PAGE_SIZE") // 1024) if hasattr(os, "sysconf") else 4


def _rss_kib() -> int | None:
    """RSS tohoto procesu v KiB z /proc/self/statm (Linux); jinde None. Jedno čtení malého souboru."""
    try:
        with open("/proc/self/statm", "rb") as handle:
            return int(handle.read().split()[1]) * _PAGE_KIB
    except (OSError, ValueError, IndexError):
        return None
# Obsazenost executoru (jen worker s poolem vláken — úlohy běží ve vláknech TOHOTO procesu).
_executor_lock = threading.Lock()
_executor_busy = 0


def _extract_request_id(task) -> str | None:
    """Protocol 2 dává custom headers přímo do task.request; eager `apply(headers=)` je vnoří."""
    req = getattr(task, "request", None)
    if req is None:
        return None
    rid = getattr(req, REQUEST_ID_HEADER, None)
    if not rid:
        headers = getattr(req, "headers", None)
        if isinstance(headers, dict):
            rid = headers.get(REQUEST_ID_HEADER)
    return rid


def _is_beat_task(task) -> bool:
    try:
        return task.name in ops_service.beat_task_names(task.app)
    except Exception:  # noqa: BLE001
        return False


def _record(fn, *args, **kwargs) -> None:
    from app.db.session import SessionLocal
    db = SessionLocal()
    try:
        fn(db, *args, **kwargs)
    except Exception:  # noqa: BLE001 — evidence nesmí shodit task
        db.rollback()
        logger.exception("periodic_task_evidence_write_failed")
    finally:
        db.close()


def _extract_header(task, name: str):
    req = getattr(task, "request", None)
    if req is None:
        return None
    value = getattr(req, name, None)
    if value is None:
        headers = getattr(req, "headers", None)
        if isinstance(headers, dict):
            value = headers.get(name)
    return value


def on_before_task_publish(sender=None, headers=None, **_kwargs) -> None:
    request_id = get_request_id()
    if request_id and isinstance(headers, dict) and not headers.get(REQUEST_ID_HEADER):
        headers[REQUEST_ID_HEADER] = request_id
    if isinstance(headers, dict):
        headers[PUBLISHED_AT_HEADER] = time.time()


def on_task_prerun(sender=None, task_id=None, task=None, **_kwargs) -> None:
    task = task or sender
    if task is None:
        return
    tokens = bind_context(task_id=task_id, task_name=task.name, request_id=_extract_request_id(task))
    if task_id:
        _task_ctx_tokens[task_id] = tokens
        _task_started[task_id] = time.monotonic()
        if _is_beat_task(task):
            _task_rss[task_id] = _rss_kib()
        published_at = _extract_header(task, PUBLISHED_AT_HEADER)
        if isinstance(published_at, (int, float)):
            _task_queue_wait[task_id] = max(0.0, (time.time() - float(published_at)) * 1000)
    if task.name == EXECUTOR_TASK:
        global _executor_busy
        with _executor_lock:
            _executor_busy += 1
    if _is_beat_task(task):
        hostname = getattr(task.request, "hostname", None) or socket.gethostname()
        _record(ops_service.record_task_started, task.name, task_id=task_id, hostname=hostname)


def on_task_postrun(sender=None, task_id=None, task=None, retval=None, state=None, **_kwargs) -> None:
    task = task or sender
    started = _task_started.pop(task_id, None) if task_id else None
    duration_ms = int((time.monotonic() - started) * 1000) if started is not None else None
    waited = _task_queue_wait.pop(task_id, None) if task_id else None
    queue_wait_ms = round(waited, 1) if waited is not None else None
    rss_before = _task_rss.pop(task_id, None) if task_id else None
    if task is not None and task.name == EXECUTOR_TASK:
        global _executor_busy
        with _executor_lock:
            _executor_busy = max(0, _executor_busy - 1)
    try:
        if task is not None and task.name in QUEUE_WAIT_LOGGED_TASKS:
            logger.info("dispatch_task_finished", extra={
                "state": state, "duration_ms": duration_ms, "queue_wait_ms": queue_wait_ms,
                "result": retval if isinstance(retval, dict) else None})
        if task is not None and _is_beat_task(task):
            skipped = retval.get("skipped") if isinstance(retval, dict) else None
            if state == "SUCCESS" and skipped:
                # PERF-2A: přeskočený běh (overlap lock) NENÍ úspěšný běh — last_succeeded_at /
                # last_result zůstávají od posledního skutečného běhu (stale detekce platí dál).
                _record(ops_service.record_task_skipped, task.name, reason=str(skipped))
                logger.warning("periodic_task_skipped", extra={"state": state, "reason": str(skipped),
                                                               "duration_ms": duration_ms, "queue_wait_ms": queue_wait_ms})
            elif state == "SUCCESS":
                _record(ops_service.record_task_succeeded, task.name, result=retval, duration_ms=duration_ms)
                errors = retval.get("errors") if isinstance(retval, dict) else None
                level = logging.WARNING if isinstance(errors, (int, float)) and errors > 0 else logging.INFO
                rss = _rss_kib()
                logger.log(level, "periodic_task_finished", extra={
                    "state": state, "duration_ms": duration_ms, "queue_wait_ms": queue_wait_ms,
                    "result": retval if isinstance(retval, dict) else None, "pid": os.getpid(), "rss_kib": rss,
                    "rss_delta_kib": rss - rss_before if rss is not None and rss_before is not None else None,
                })
            elif state == "FAILURE":
                _record(ops_service.record_task_failed, task.name, error=retval, duration_ms=duration_ms)
                logger.error("periodic_task_failed", extra={"state": state, "duration_ms": duration_ms,
                                                            "error": f"{type(retval).__name__}: {retval}"})
    finally:
        tokens = _task_ctx_tokens.pop(task_id, None) if task_id else None
        if tokens:
            reset_context(tokens)


def on_task_revoked(sender=None, request=None, expired=None, **_kwargs) -> None:
    """Polling hygiena po soaku A: zpráva, kterou worker vyzvedl až po `expires` (např. poll_device_states po 270 s),
    Celery jen zahodí (INFO / REVOKED). Propadnutí se loguje jako WARNING s názvem úlohy a stářím zprávy (od zveřejnění,
    hlavička published_at); ostatní odvolání (revoke / terminate) zůstávají beze změny."""
    if not expired:
        return
    name = getattr(sender, "name", None) or getattr(request, "task", None) or getattr(request, "name", None)
    published_at = getattr(request, PUBLISHED_AT_HEADER, None)
    if published_at is None:
        headers = getattr(request, "headers", None)
        published_at = headers.get(PUBLISHED_AT_HEADER) if isinstance(headers, dict) else None
    age = round(time.time() - float(published_at), 1) if isinstance(published_at, (int, float)) else None
    expires = getattr(request, "expires", None)
    logger.warning("celery_task_expired", extra={"task": name, "task_id": getattr(request, "id", None),
                                                 "message_age_s": age, "expires": str(expires) if expires else None})


def on_setup_logging(**kwargs) -> None:
    configure_logging(**kwargs)


def _executor_gauge_loop(hostname: str, capacity: int) -> None:
    """8A-SCALE-1F: obsazenost executoru s poolem vláken — jednou za sekundu {busy, capacity} do Redisu (TTL 5 s).
    Jen metrika pro měření a provoz; nic podle ní nerozhoduje a její výpadek ničemu nevadí."""
    import redis as redis_lib

    from app.core.config import settings
    client = redis_lib.Redis.from_url(settings.REDIS_URL, socket_timeout=0.5, socket_connect_timeout=0.5)
    key = EXECUTOR_GAUGE_KEY.format(hostname=hostname)
    while True:
        try:
            client.set(key, json.dumps({"busy": _executor_busy, "capacity": capacity, "t": time.time()}), ex=5)
        except Exception:  # noqa: BLE001
            pass
        time.sleep(1.0)


def on_worker_setup(sender=None, instance=None, **_kwargs) -> None:
    pool = str(getattr(instance, "pool_cls", "") or "")
    if "thread" in pool.lower():
        capacity = int(getattr(instance, "concurrency", 0) or 0)
        threading.Thread(target=_executor_gauge_loop, args=(str(sender), capacity), name="executor-gauge", daemon=True).start()
        logger.info("executor_thread_pool_ready", extra={"hostname": str(sender), "capacity": capacity})


def install_celery_observability(celery_app) -> None:
    signals.celeryd_after_setup.connect(on_worker_setup, weak=False, dispatch_uid="scale1f_worker_setup")
    signals.before_task_publish.connect(on_before_task_publish, weak=False, dispatch_uid="ops2_before_publish")
    signals.task_prerun.connect(on_task_prerun, weak=False, dispatch_uid="ops2_task_prerun")
    signals.task_postrun.connect(on_task_postrun, weak=False, dispatch_uid="ops2_task_postrun")
    signals.task_revoked.connect(on_task_revoked, weak=False, dispatch_uid="poll_hygiene_task_revoked")
    signals.setup_logging.connect(on_setup_logging, weak=False, dispatch_uid="ops2_setup_logging")
    celery_app.conf.beat_scheduler = "app.core.celery_observability:HeartbeatPersistentScheduler"


class HeartbeatPersistentScheduler(PersistentScheduler):
    """Výchozí PersistentScheduler + heartbeat/fingerprint publikovaný ze scheduler smyčky."""

    def __init__(self, *args, **kwargs):
        # Musí být nastaveno PŘED super().__init__ — ten volá setup_schedule().
        self._ops_started_at = datetime.now(timezone.utc)
        self._ops_last_publish = 0.0
        self._ops_last_failure_log = 0.0
        self._ops_redis = None
        super().__init__(*args, **kwargs)

    def setup_schedule(self):
        super().setup_schedule()
        entries, fingerprint = ops_service.expected_schedule(self.app)
        logger.info("beat_schedule_loaded", extra={
            "schedule_fingerprint": fingerprint, "entries": [e["name"] for e in entries],
        })
        self._ops_publish_heartbeat(force=True)

    def tick(self, *args, **kwargs):
        interval = super().tick(*args, **kwargs)
        self._ops_publish_heartbeat()
        if isinstance(interval, (int, float)):
            return min(interval, ops_service.BEAT_HEARTBEAT_INTERVAL_SECONDS)
        return interval

    def _ops_publish_heartbeat(self, *, force: bool = False) -> None:
        now_mono = time.monotonic()
        if not force and now_mono - self._ops_last_publish < ops_service.BEAT_HEARTBEAT_INTERVAL_SECONDS / 2:
            return
        try:
            if self._ops_redis is None:
                self._ops_redis = ops_service.get_redis_client()
            payload = ops_service.build_beat_heartbeat(
                self.app, started_at=self._ops_started_at,
                scheduler_entries=list(getattr(self, "schedule", {}) or {}),
            )
            ops_service.publish_beat_heartbeat(self._ops_redis, payload)
            self._ops_last_publish = now_mono
        except Exception:  # noqa: BLE001 — heartbeat nesmí shodit Beat
            self._ops_redis = None
            if now_mono - self._ops_last_failure_log >= 60:
                self._ops_last_failure_log = now_mono
                logger.warning("beat_heartbeat_publish_failed", exc_info=True)
