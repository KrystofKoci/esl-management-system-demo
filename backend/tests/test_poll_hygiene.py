"""
Polling hygiena po soaku A (2026-10-24):
1. periodické úlohy beatu mají ignore_result — výsledek nikdo nečte (evidence běhu je v periodic_task_runs), klíče
   celery-task-meta-* v Redisu jinak rostly ~1 465 / h až do výchozí expirace 1 den;
2. propadlá zpráva (expires, např. poll_device_states po 270 s) -> WARNING `celery_task_expired` s úlohou a stářím
   zprávy; průchod nespuštěný kvůli drženému zámku -> WARNING (`poll_device_states_skipped_overlap`).
"""
import io
import json
import logging
import pathlib
import re
import time
import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from celery.contrib.testing.mocks import TaskMessage
from celery.worker.request import Request

from app.core.celery_observability import on_task_revoked
from app.core.logging_config import build_handler
from app.core.task_lock import TaskLock
from app.services.ops_service import get_redis_client
from app.worker import build_beat_schedule, celery_app

BACKEND = pathlib.Path(__file__).resolve().parents[1]


@pytest.fixture()
def json_logs():
    stream = io.StringIO()
    handler = build_handler(stream)
    root = logging.getLogger()
    old_level = root.level
    root.addHandler(handler)
    root.setLevel(logging.INFO)
    yield lambda message: [r for r in (json.loads(line) for line in stream.getvalue().splitlines() if line.strip())
                           if r.get("message") == message]
    root.removeHandler(handler)
    root.setLevel(old_level)


@pytest.mark.parametrize("environment", ["production", "development"])
def test_every_beat_task_ignores_result(environment):
    tasks = {entry["task"] for entry in build_beat_schedule(environment, False).values()}
    assert "app.worker.poll_device_states" in tasks
    assert sorted(name for name in tasks if not celery_app.tasks[name].ignore_result) == []


def test_no_code_reads_celery_results():
    """ignore_result je bezpečné jen dokud žádný kód nečte AsyncResult (get / ready / state) — perf.run overlap čte
    konec běhu z periodic_task_runs."""
    pattern = re.compile(r"AsyncResult|\.get\(timeout=|\.ready\(\)|GroupResult|\bres\.state\b")
    hits = [f"{path.relative_to(BACKEND)}:{number}" for root in ("app", "perf") for path in (BACKEND / root).rglob("*.py")
            for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1) if pattern.search(line)]
    assert hits == []


def test_expired_poll_message_logs_warning_with_task_and_age(json_logs):
    task = celery_app.tasks["app.worker.poll_device_states"]
    message = TaskMessage(task.name, id=str(uuid.uuid4()), published_at=time.time() - 300,
                          expires=(datetime.now(timezone.utc) - timedelta(seconds=30)).isoformat())
    assert Request(message, app=celery_app, task=task).revoked() is True
    [record] = json_logs("celery_task_expired")
    assert record["level"] == "WARNING"
    assert record["task"] == "app.worker.poll_device_states"
    assert 299 <= record["message_age_s"] <= 330
    assert record["expires"]


def test_expired_message_without_publish_header_still_warns(json_logs):
    on_task_revoked(sender=SimpleNamespace(name="app.worker.dispatch_notifications"),
                    request=SimpleNamespace(id="t-1", headers={}, expires=None), expired=True)
    [record] = json_logs("celery_task_expired")
    assert record["task"] == "app.worker.dispatch_notifications"
    assert record["message_age_s"] is None


def test_revoke_without_expiry_is_not_reported_as_expired(json_logs):
    on_task_revoked(sender=SimpleNamespace(name="app.worker.poll_device_states"),
                    request=SimpleNamespace(id="t-2", published_at=time.time()), expired=False, terminated=True)
    assert json_logs("celery_task_expired") == []


def test_poll_skipped_by_held_lock_logs_warning(json_logs):
    from app.worker import poll_device_states

    client = get_redis_client()
    client.delete("esl:lock:task:poll_device_states")
    holder = TaskLock(client, "poll_device_states", ttl_seconds=30)
    assert holder.acquire()
    try:
        result = poll_device_states()
    finally:
        holder.release()
    assert result["skipped"] == "overlap"
    [record] = json_logs("poll_device_states_skipped_overlap")
    assert record["level"] == "WARNING"
    assert 0 < record["lock_ttl_ms"] <= 30_000
