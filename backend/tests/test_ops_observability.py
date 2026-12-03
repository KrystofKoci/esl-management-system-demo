"""
OPS-2 — structured logging + Celery runtime observability.

Pokrývá: JSON log formát, redakci secrets, request_id (response + log +
Celery headers + obnovení při execution), 500 s request_id bez tracebacku v
odpovědi, logování dříve tichých exception cest (poll_device_states,
promotion/campaign reconciliation, stale retry sweeper, unexpected ESL update
error), print() -> logger v notifikacích, periodic_task_runs evidence přes
Celery signály, Beat heartbeat/fingerprint (včetně historického "stale
schedule" incidentu), /api/ops/status, /api/health/*, UPDATE_RETRY_EXHAUSTED.

Spouštění: `docker compose exec backend python -m pytest tests/test_ops_observability.py -v`
"""
import io
import json
import logging
import os
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest
from celery.schedules import crontab
from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from app.adapters.esl.registry import get_adapter
from app.core.celery_observability import (
    HeartbeatPersistentScheduler, _extract_request_id, on_before_task_publish,
)
from app.core.config import settings
from app.core.logging_config import (
    REDACTED, JsonFormatter, bind_context, build_handler, get_context, redact, redact_text, reset_context,
)
from app.core.security import create_access_token
from app.main import app
from app.models.audit import AuditAction, AuditLog, SystemEvent
from app.models.auth import Role, RoleName, User
from app.models.esl import (
    ESLDevice, ESLStatus, ESLTemplate, ESLTemplateVersion, ESLUpdateJobItem, JobStatus, SyncStatus,
)
from app.models.ops import PeriodicTaskRun
from app.models.product import Product, Promotion
from app.services import esl_update_service, notification_service, ops_service
from app.services.esl_update_service import (
    STALE_RETRY_GRACE, create_update_job, process_update_job, reconcile_campaign_render_state,
    reconcile_promotion_prices, recover_stale_retrying_items, retry_job_item,
)
from app.worker import celery_app

client = TestClient(app)

CAMPAIGN_ENTRY = "reconcile-campaign-render-state-every-minute"


# =====================================================================================
# Helpers / fixtures
# =====================================================================================

@pytest.fixture()
def json_logs():
    """Zachytí VŠECHNY log záznamy root loggeru přes produkční JsonFormatter -> list dictů."""
    stream = io.StringIO()
    handler = build_handler(stream)
    root = logging.getLogger()
    old_level = root.level
    root.addHandler(handler)
    root.setLevel(logging.INFO)

    def _records():
        return [json.loads(line) for line in stream.getvalue().splitlines() if line.strip()]

    _records.raw = lambda: stream.getvalue()
    try:
        yield _records
    finally:
        root.removeHandler(handler)
        root.setLevel(old_level)


@pytest.fixture()
def redis_client():
    c = ops_service.get_redis_client()
    c.delete(ops_service.BEAT_HEARTBEAT_KEY)
    try:
        yield c
    finally:
        c.delete(ops_service.BEAT_HEARTBEAT_KEY)
        c.close()


@pytest.fixture()
def clean_periodic_runs(db: Session):
    db.query(PeriodicTaskRun).delete()
    db.commit()
    yield
    db.query(PeriodicTaskRun).delete()
    db.commit()


@pytest.fixture()
def worker_reachable(monkeypatch):
    monkeypatch.setattr(ops_service, "ping_workers", lambda *_a, **_k: {"status": "reachable", "workers": ["celery@test"]})


def _auth(user: User) -> dict:
    return {"Authorization": f"Bearer {create_access_token(str(user.id), str(user.tenant_id))}"}


def _read_only_user(db: Session, tenant) -> User:
    role = Role(tenant_id=tenant.id, name=RoleName.READ_ONLY.value)
    db.add(role)
    db.commit()
    u = User(tenant_id=tenant.id, email=f"ro-{uuid.uuid4().hex[:6]}@test.local", hashed_password="x",
             full_name="RO", role_id=role.id, is_active=True)
    db.add(u)
    db.commit()
    db.refresh(u)
    return u


def _device_with_product(db: Session, tenant, price: float = 50.0, *, with_promo: bool = False):
    product = Product(tenant_id=tenant.id, name=f"OPS2 {uuid.uuid4().hex[:6]}", base_price=Decimal(str(price)), currency="CZK")
    template = ESLTemplate(tenant_id=tenant.id, name=f"OPS2 T {uuid.uuid4().hex[:6]}", display_width=296, display_height=128)
    db.add_all([product, template])
    db.commit()
    db.add(ESLTemplateVersion(
        tenant_id=tenant.id, template_id=template.id, version=1, is_published=True,
        elements=[{"type": "PRICE", "x": 5, "y": 40, "width": 100, "height": 30, "font": "default", "size": 18,
                   "alignment": "left", "data_binding": "PRICE", "visibility_condition": None, "static_text": None}],
    ))
    if with_promo:
        now = datetime.now(timezone.utc)
        db.add(Promotion(tenant_id=tenant.id, product_id=product.id, promo_price=Decimal("10.00"),
                         starts_at=now - timedelta(hours=1), ends_at=now + timedelta(hours=1), is_active=True))
    hw = f"OPS2-{uuid.uuid4().hex[:8]}"
    device = ESLDevice(
        tenant_id=tenant.id, hardware_id=hw, adapter_type="simulator", display_width=296, display_height=128,
        assigned_product_id=product.id, assigned_template_id=template.id, status=ESLStatus.UNKNOWN,
    )
    db.add(device)
    db.commit()
    db.refresh(device)
    get_adapter("simulator").connect(hw, {})
    return product, device


def _by_message(records, message):
    return [r for r in records if r.get("message") == message]


# =====================================================================================
# 1. Structured JSON logging
# =====================================================================================

def test_json_formatter_emits_structured_fields_with_context_and_extras():
    record = logging.LogRecord("app.test", logging.WARNING, __file__, 1, "something %s", ("happened",), None)
    record.device_id = "dev-1"
    record.job_id = "job-1"
    tokens = bind_context(request_id="rid-1", tenant_id="ten-1", user_id="usr-1", task_id="t-1", task_name="app.x")
    try:
        out = json.loads(JsonFormatter().format(record))
    finally:
        reset_context(tokens)

    assert out["level"] == "WARNING"
    assert out["logger"] == "app.test"
    assert out["message"] == "something happened"
    assert datetime.fromisoformat(out["timestamp"]).tzinfo is not None
    for key, value in {"request_id": "rid-1", "tenant_id": "ten-1", "user_id": "usr-1", "task_id": "t-1",
                       "task_name": "app.x", "device_id": "dev-1", "job_id": "job-1"}.items():
        assert out[key] == value
    assert get_context() == {}  # reset_context uklidil


def test_logger_exception_keeps_traceback(json_logs):
    try:
        raise ValueError("kaboom")
    except ValueError:
        logging.getLogger("app.test").exception("failed_thing", extra={"job_item_id": "ji-1"})
    rec = _by_message(json_logs(), "failed_thing")[0]
    assert rec["level"] == "ERROR"
    assert rec["job_item_id"] == "ji-1"
    assert rec["exc_type"] == "ValueError"
    assert "Traceback (most recent call last)" in rec["exc_info"]
    assert "kaboom" in rec["exc_info"]


# =====================================================================================
# 2. Secret redaction
# =====================================================================================

@pytest.mark.parametrize("raw, secret", [
    ("Authorization: Bearer abc123.def456.ghi789", "abc123.def456.ghi789"),
    ("token eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.sig-nature_x", "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.sig-nature_x"),
    ("connect redis://user:s3cretpw@redis:6379/0 failed", "s3cretpw"),
    ("postgresql+psycopg2://esl:dbpass@db:5432/x", "dbpass"),
    ("login password=hunter2 ok", "hunter2"),
    ('{"access_token": "atok-999", "x": 1}', "atok-999"),
    ("refresh_token=rt-555&foo=bar", "rt-555"),
    ("api_key: KEY-777", "KEY-777"),
    ("client_secret=shh-444", "shh-444"),
])
def test_redact_text_removes_secrets(raw, secret):
    assert secret not in redact_text(raw)


def test_redact_nested_structures_by_key_name():
    out = redact({
        "Authorization": "Bearer x", "password": "p", "nested": {"refresh_token": "r", "api_key": "k", "ok": "keep"},
        "list": [{"client_secret": "s"}], "url": "https://u:pw@example.com/path",
    })
    assert out["Authorization"] == REDACTED
    assert out["password"] == REDACTED
    assert out["nested"] == {"refresh_token": REDACTED, "api_key": REDACTED, "ok": "keep"}
    assert out["list"] == [{"client_secret": REDACTED}]
    assert "pw" not in out["url"] and out["url"].endswith("@example.com/path")


def test_log_record_redacts_message_extras_and_traceback(json_logs):
    try:
        raise RuntimeError("cannot connect redis://admin:topsecret@redis:6379/0 password=hunter2")
    except RuntimeError:
        logging.getLogger("app.test").exception(
            "leaky Bearer my.jwt.token", extra={"password": "pw-1", "headers": {"Authorization": "Bearer zzz"}},
        )
    raw = json_logs.raw()
    for secret in ("topsecret", "hunter2", "my.jwt.token", "pw-1", "zzz"):
        assert secret not in raw
    rec = _by_message(json_logs(), "leaky Bearer [REDACTED]")[0]
    assert rec["password"] == REDACTED
    assert rec["headers"]["Authorization"] == REDACTED


# =====================================================================================
# 3. Request ID + request log
# =====================================================================================

def test_request_id_echoed_and_single_request_log_line_without_query(json_logs):
    resp = client.get("/api/health/live?token=supersecret&password=hunter2", headers={"X-Request-ID": "req-abc-123"})
    assert resp.status_code == 200
    assert resp.headers["X-Request-ID"] == "req-abc-123"

    lines = [r for r in _by_message(json_logs(), "http_request") if r.get("request_id") == "req-abc-123"]
    assert len(lines) == 1
    line = lines[0]
    assert line["method"] == "GET"
    assert line["path"] == "/api/health/live"
    assert line["status"] == 200
    assert isinstance(line["duration_ms"], (int, float))
    raw = json_logs.raw()
    assert "supersecret" not in raw and "hunter2" not in raw


def test_unsafe_request_id_is_replaced():
    resp = client.get("/api/health/live", headers={"X-Request-ID": "bad id with spaces" + "x" * 80})
    rid = resp.headers["X-Request-ID"]
    assert rid != "bad id with spaces" + "x" * 80
    assert uuid.UUID(rid)


def test_authenticated_request_log_contains_tenant_and_user_but_not_token(json_logs, db, admin_user, worker_reachable, redis_client):
    headers = _auth(admin_user)
    token = headers["Authorization"].split(" ", 1)[1]
    resp = client.get("/api/ops/status", headers={**headers, "X-Request-ID": "req-auth-1"})
    assert resp.status_code == 200
    line = [r for r in _by_message(json_logs(), "http_request") if r.get("request_id") == "req-auth-1"][0]
    assert line["tenant_id"] == str(admin_user.tenant_id)
    assert line["user_id"] == str(admin_user.id)
    assert token not in json_logs.raw()


def test_unhandled_500_returns_request_id_and_logs_traceback_only(json_logs):
    path = f"/api/__ops2_boom_{uuid.uuid4().hex[:6]}"

    def _boom():
        raise RuntimeError("boom Authorization: Bearer leak.leak.leak")

    app.add_api_route(path, _boom, methods=["GET"])
    resp = client.get(path, headers={"X-Request-ID": "req-500-1"})

    assert resp.status_code == 500
    body = resp.json()
    assert body == {"detail": "Internal Server Error", "request_id": "req-500-1"}
    assert resp.headers["X-Request-ID"] == "req-500-1"
    assert "Traceback" not in resp.text and "RuntimeError" not in resp.text

    records = json_logs()
    err = [r for r in _by_message(records, "unhandled_exception") if r.get("request_id") == "req-500-1"][0]
    assert "Traceback (most recent call last)" in err["exc_info"]
    assert "RuntimeError" in err["exc_info"]
    assert "leak.leak.leak" not in json_logs.raw()
    access = [r for r in _by_message(records, "http_request") if r.get("request_id") == "req-500-1"][0]
    assert access["status"] == 500


# =====================================================================================
# 4. request_id -> Celery headers -> execution context
# =====================================================================================

def test_before_task_publish_adds_request_id_only_in_request_context():
    headers: dict = {}
    on_before_task_publish(headers=headers)
    assert "request_id" not in headers

    tokens = bind_context(request_id="rid-pub-1")
    try:
        on_before_task_publish(headers=headers)
    finally:
        reset_context(tokens)
    assert headers["request_id"] == "rid-pub-1"


def test_request_id_travels_in_real_published_message_headers(monkeypatch):
    """Skutečný publish přes kombu memory transport — ověřuje, že signál je zapojený."""
    from celery import Celery

    # Celery `broker_url` dává env CELERY_BROKER_URL přednost před argumentem
    # konstruktoru — bez tohoto by se publikovalo do (testovacího) Redis brokeru.
    monkeypatch.delenv("CELERY_BROKER_URL", raising=False)
    pub_app = Celery("ops2-publish-test", broker="memory://")
    assert pub_app.conf.broker_url == "memory://"
    tokens = bind_context(request_id="rid-wire-1")
    try:
        pub_app.send_task("ops2.dummy", args=[1])
    finally:
        reset_context(tokens)
    with pub_app.connection_for_read() as conn:
        queue = conn.SimpleQueue("celery")
        try:
            message = queue.get(timeout=2)
            assert message.headers["request_id"] == "rid-wire-1"
            message.ack()
        finally:
            queue.close()


@celery_app.task(name="tests.ops2_capture_context")
def _capture_context_task():
    return get_context()


def test_request_id_restored_in_task_execution_context():
    ctx = _capture_context_task.apply(headers={"request_id": "rid-exec-1"}).get()
    assert ctx["request_id"] == "rid-exec-1"
    assert ctx["task_name"] == "tests.ops2_capture_context"
    assert ctx["task_id"]
    assert "request_id" not in get_context()  # po postrun uklizeno


def test_extract_request_id_supports_protocol2_top_level_header():
    task = SimpleNamespace(request=SimpleNamespace(request_id="rid-top", headers=None))
    assert _extract_request_id(task) == "rid-top"
    task = SimpleNamespace(request=SimpleNamespace(headers={"request_id": "rid-nested"}))
    assert _extract_request_id(task) == "rid-nested"


# =====================================================================================
# 5. Dříve tiché exception cesty
# =====================================================================================

def test_poll_device_states_logs_exception_with_device_ids(json_logs, db, tenant, monkeypatch):
    from app import worker

    _, device = _device_with_product(db, tenant)

    def _explode(*_a, **_k):
        raise RuntimeError("readback exploded password=hunter2")

    monkeypatch.setattr(worker, "confirm_device_state", _explode)
    result = worker.poll_device_states()

    assert result["errors"] >= 1
    recs = [r for r in _by_message(json_logs(), "poll_device_states_device_failed") if r.get("device_id") == str(device.id)]
    assert len(recs) == 1
    rec = recs[0]
    assert rec["level"] == "ERROR"
    assert rec["tenant_id"] == str(tenant.id)
    assert rec["hardware_id"] == device.hardware_id
    assert "RuntimeError: readback exploded" in rec["exc_info"]
    assert "hunter2" not in json_logs.raw()


def test_campaign_reconciliation_logs_exception(json_logs, db, monkeypatch):
    device_id = uuid.uuid4()
    monkeypatch.setattr(esl_update_service, "_campaign_reconciliation_candidate_device_ids", lambda *_a, **_k: [device_id])

    def _explode(*_a, **_k):
        raise RuntimeError("campaign boom")

    monkeypatch.setattr(esl_update_service, "_reconcile_one_device_render_state", _explode)
    result = reconcile_campaign_render_state(db)

    assert result["errors"] == 1
    rec = _by_message(json_logs(), "campaign_reconciliation_device_failed")[0]
    assert rec["device_id"] == str(device_id)
    assert "campaign boom" in rec["exc_info"]


def test_promotion_reconciliation_logs_exception(json_logs, db, tenant, monkeypatch):
    product, device = _device_with_product(db, tenant, price=50.0, with_promo=True)

    def _explode(*_a, **_k):
        raise RuntimeError("promo boom")

    # 8A-SCALE-1F: reconciliace akčních cen kontroluje rozdělané updaty hromadně (pending_update_device_ids)
    monkeypatch.setattr(esl_update_service, "pending_update_device_ids", _explode)
    result = reconcile_promotion_prices(db, tenant_id=tenant.id)

    assert result["errors"] == 1
    rec = _by_message(json_logs(), "promotion_reconciliation_product_failed")[0]
    assert rec["product_id"] == str(product.id)
    assert rec["tenant_id"] == str(tenant.id)
    assert str(device.id) in rec["device_ids"]
    assert "promo boom" in rec["exc_info"]


def test_stale_retry_sweeper_logs_exception_and_counts_errors(json_logs, db, tenant, admin_user, monkeypatch):
    _, device = _device_with_product(db, tenant)
    simulator = get_adapter("simulator")
    simulator.set_fail_next_n_updates(device.hardware_id, 99)  # 8A-2B-6: opakuje se jen dočasné selhání
    try:
        job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=admin_user.id, reason="MANUAL")
        process_update_job(db, job, user_id=admin_user.id)
        item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).one()
        assert item.status == JobStatus.RETRYING
        item.next_retry_at = datetime.now(timezone.utc) - STALE_RETRY_GRACE - timedelta(minutes=1)
        db.commit()

        def _explode(*_a, **_k):
            raise RuntimeError("sweeper boom")

        monkeypatch.setattr(esl_update_service, "_recover_one_stale_retrying_item", _explode)
        result = recover_stale_retrying_items(db)

        assert result["errors"] >= 1
        recs = [r for r in _by_message(json_logs(), "stale_retry_sweeper_item_failed") if r.get("job_item_id") == str(item.id)]
        assert len(recs) == 1 and "sweeper boom" in recs[0]["exc_info"]
    finally:
        simulator.clear_failure_injection(device.hardware_id)
        # Sweeper je globální (celá test DB) — stale RETRYING item by jinak
        # "prosákl" do pozdějších sweeper testů (test_stale_retry_recovery.py).
        db.rollback()
        for leftover in db.query(ESLUpdateJobItem).filter(
            ESLUpdateJobItem.esl_device_id == device.id, ESLUpdateJobItem.status == JobStatus.RETRYING,
        ).all():
            leftover.status = JobStatus.CANCELLED
            leftover.next_retry_at = None
        db.commit()


def test_unexpected_esl_update_error_logs_traceback_with_ids(json_logs, db, tenant, admin_user, monkeypatch):
    _, device = _device_with_product(db, tenant)

    def _explode(*_a, **_k):
        raise RuntimeError("render crashed")

    # 8A-2B-10: render běží v render pipeline mimo transakci (artifact_service.render -> render_artifacts).
    from app.services import artifact_service
    artifact_service.forget()
    monkeypatch.setattr(artifact_service, "render_artifacts", _explode)
    job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=admin_user.id, reason="MANUAL")
    process_update_job(db, job, user_id=admin_user.id)
    item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).one()

    rec = [r for r in _by_message(json_logs(), "esl_update_unexpected_error") if r.get("job_item_id") == str(item.id)][0]
    assert rec["job_id"] == str(job.id)
    assert rec["device_id"] == str(device.id)
    assert rec["tenant_id"] == str(tenant.id)
    assert rec["attempt"] == 1
    assert "RuntimeError: render crashed" in rec["exc_info"]
    # Existující chování zachováno: AuditLog unexpected_error.
    audit = db.query(AuditLog).filter(AuditLog.entity_id == str(device.id), AuditLog.action == AuditAction.ESL_UPDATE_FAILED).all()
    assert any(a.details.get("stage") == "unexpected_error" for a in audit)


# =====================================================================================
# 6. Notifikace: print() -> logger
# =====================================================================================

def test_log_channel_and_channel_failure_use_logger(json_logs, db, tenant, capsys):
    class _BrokenChannel(notification_service.NotificationChannel):
        def send(self, event):
            raise RuntimeError("smtp down password=pw123")

    broken = _BrokenChannel()
    notification_service.register_channel(broken)
    try:
        event = notification_service.emit_event(
            db, tenant_id=tenant.id, event_type="OPS2_TEST", severity="WARNING",
            entity_type="ESLDevice", entity_id="dev-x", message="hello",
        )
    finally:
        notification_service._CHANNELS.remove(broken)

    records = json_logs()
    sent = [r for r in _by_message(records, "notification_event") if r.get("event_type") == "OPS2_TEST"][0]
    assert sent["level"] == "WARNING"
    assert sent["tenant_id"] == str(tenant.id)
    assert sent["system_event_id"] == str(event.id)
    failed = [r for r in _by_message(records, "notification_channel_failed") if r.get("event_type") == "OPS2_TEST"][0]
    assert failed["channel"] == "_BrokenChannel"
    assert "smtp down" in failed["exc_info"]
    assert "pw123" not in json_logs.raw()
    assert "[notification]" not in capsys.readouterr().out  # žádný print


# =====================================================================================
# 7. periodic_task_runs evidence (Celery signály)
# =====================================================================================

def test_beat_task_success_records_evidence(db, clean_periodic_runs, monkeypatch):
    from app import worker

    from app.services import incremental_jobs   # 8A-SCALE-1G: task deleguje na inkrementální běh
    monkeypatch.setattr(incremental_jobs, "run_campaign_reconcile", lambda _db: {"errors": 2, "jobs_created": 0})
    worker.reconcile_campaign_render_state_task.apply()

    row = db.get(PeriodicTaskRun, "app.worker.reconcile_campaign_render_state")
    db.refresh(row)
    assert row.last_started_at is not None and row.last_succeeded_at is not None
    assert row.last_failed_at is None
    assert row.last_result == {"errors": 2, "jobs_created": 0}
    assert row.last_duration_ms is not None and row.last_duration_ms >= 0
    assert row.hostname
    assert row.last_task_id


def test_beat_task_failure_records_redacted_error(db, clean_periodic_runs, monkeypatch):
    from app import worker

    def _explode(_db):
        raise RuntimeError("db down redis://u:pw-secret@redis:6379/0")

    monkeypatch.setattr(worker, "recover_stale_retrying_items", _explode)
    result = worker.recover_stale_retrying_items_task.apply()
    assert result.failed()

    row = db.get(PeriodicTaskRun, "app.worker.recover_stale_retrying_items")
    db.refresh(row)
    assert row.last_failed_at is not None
    assert row.last_succeeded_at is None
    assert "RuntimeError: db down" in row.last_error
    assert "pw-secret" not in row.last_error


def test_non_beat_task_writes_no_evidence(db, clean_periodic_runs):
    _capture_context_task.apply()
    assert db.query(PeriodicTaskRun).count() == 0


# =====================================================================================
# 8. Beat fingerprint + heartbeat
# =====================================================================================

def test_schedule_fingerprint_is_deterministic_and_detects_changes():
    entries, fp = ops_service.expected_schedule(celery_app)
    assert fp == ops_service.expected_schedule(celery_app)[1]
    reordered = dict(reversed(list(celery_app.conf.beat_schedule.items())))
    assert ops_service.schedule_fingerprint(ops_service.beat_schedule_entries(reordered)) == fp

    without_campaign = {k: v for k, v in celery_app.conf.beat_schedule.items() if k != CAMPAIGN_ENTRY}
    assert ops_service.schedule_fingerprint(ops_service.beat_schedule_entries(without_campaign)) != fp

    changed = dict(celery_app.conf.beat_schedule)
    changed[CAMPAIGN_ENTRY] = {**changed[CAMPAIGN_ENTRY], "schedule": crontab(minute="*/2")}
    assert ops_service.schedule_fingerprint(ops_service.beat_schedule_entries(changed)) != fp


def test_schedule_interval_and_stale_threshold():
    assert ops_service.schedule_interval_seconds(crontab(minute="*")) == 60
    assert ops_service.schedule_interval_seconds(crontab(minute="*/5")) == 300
    assert ops_service.schedule_interval_seconds(timedelta(seconds=30)) == 30
    assert ops_service.stale_after_seconds(60) == 3 * 60 + ops_service.PERIODIC_STALE_GRACE_SECONDS


def test_heartbeat_scheduler_publishes_from_scheduler_loop(redis_client, tmp_path, monkeypatch):
    sched = HeartbeatPersistentScheduler(app=celery_app, schedule_filename=str(tmp_path / "beat-schedule"))
    monkeypatch.setattr(sched, "apply_entry", lambda *_a, **_k: None)  # žádné skutečné publikování tasků
    try:
        hb = ops_service.read_beat_heartbeat(redis_client)
        assert hb is not None, "heartbeat musí vzniknout už při načtení schedule"
        _, expected_fp = ops_service.expected_schedule(celery_app)
        assert hb["schedule_fingerprint"] == expected_fp
        assert hb["pid"] == os.getpid()
        assert hb["hostname"]
        assert {e["name"] for e in hb["entries"]} == set(celery_app.conf.beat_schedule)
        assert set(celery_app.conf.beat_schedule) <= set(hb["scheduler_entries"])

        # Heartbeat pochází z tick() scheduler smyčky — nezávisle na tom, zda se něco naplánovalo.
        redis_client.delete(ops_service.BEAT_HEARTBEAT_KEY)
        sched._ops_last_publish = 0.0
        interval = sched.tick()
        assert interval <= ops_service.BEAT_HEARTBEAT_INTERVAL_SECONDS
        assert ops_service.read_beat_heartbeat(redis_client)["schedule_fingerprint"] == expected_fp
    finally:
        sched.close()


# =====================================================================================
# 9. /api/ops/status
# =====================================================================================

def _status(user):
    """SEC-PROD-4: API vrací jen tenant-neutrální souhrn; interní detaily testujeme na PLNÉM reportu
    (stejná funkce, kterou volá API i `python -m app.ops_cli status`). API ale stále musí projít."""
    resp = client.get("/api/ops/status", headers=_auth(user))
    assert resp.status_code == 200, resp.text
    from app.db.session import SessionLocal
    session = SessionLocal()
    try:
        return ops_service.build_ops_status(session, celery_app)
    finally:
        session.close()


def test_ops_status_requires_admin(db, tenant, admin_user):
    assert client.get("/api/ops/status").status_code in (401, 403)
    assert client.get("/api/ops/status", headers=_auth(_read_only_user(db, tenant))).status_code == 403


def test_ops_status_beat_missing(db, admin_user, redis_client, worker_reachable):
    data = _status(admin_user)
    assert data["beat"]["status"] == "missing"
    assert data["schedule"]["schedule_match"] is False
    assert data["schedule"]["runtime_fingerprint"] is None
    assert data["status"] == "degraded"


def test_ops_status_detects_historical_stale_beat_schedule(db, admin_user, redis_client, worker_reachable):
    """Běžící Beat se STARÝM schedule bez reconcile_campaign_render_state -> schedule_match=false."""
    old_schedule = {k: v for k, v in celery_app.conf.beat_schedule.items() if k != CAMPAIGN_ENTRY}
    old_app = SimpleNamespace(conf=SimpleNamespace(beat_schedule=old_schedule))
    ops_service.publish_beat_heartbeat(
        redis_client, ops_service.build_beat_heartbeat(old_app, started_at=datetime.now(timezone.utc)),
    )

    data = _status(admin_user)
    assert data["beat"]["status"] == "present"  # Beat BĚŽÍ
    assert data["schedule"]["schedule_match"] is False  # ...ale se starým schedule
    assert data["schedule"]["runtime_fingerprint"] != data["schedule"]["expected_fingerprint"]
    assert data["beat"]["missing_entries"] == [CAMPAIGN_ENTRY]
    assert CAMPAIGN_ENTRY in {e["name"] for e in data["schedule"]["expected_entries"]}
    assert CAMPAIGN_ENTRY not in {e["name"] for e in data["schedule"]["runtime_entries"]}
    assert "beat_schedule_mismatch" in data["problems"]


def test_ops_status_beat_present_and_matching(db, admin_user, redis_client, worker_reachable):
    ops_service.publish_beat_heartbeat(
        redis_client, ops_service.build_beat_heartbeat(celery_app, started_at=datetime.now(timezone.utc)),
    )
    data = _status(admin_user)
    assert data["beat"]["status"] == "present"
    assert data["schedule"]["schedule_match"] is True
    assert data["beat"]["missing_entries"] == [] and data["beat"]["unexpected_entries"] == []
    assert data["worker"]["status"] == "reachable"


def test_ops_status_beat_stale(db, admin_user, redis_client, worker_reachable):
    old = datetime.now(timezone.utc) - timedelta(minutes=10)
    ops_service.publish_beat_heartbeat(
        redis_client, ops_service.build_beat_heartbeat(celery_app, started_at=old, now=old),
    )
    data = _status(admin_user)
    assert data["beat"]["status"] == "stale"
    assert data["beat"]["age_seconds"] > ops_service.BEAT_HEARTBEAT_STALE_AFTER_SECONDS


def test_ops_status_worker_unreachable(db, admin_user, redis_client, monkeypatch):
    monkeypatch.setattr(ops_service, "ping_workers", lambda *_a, **_k: {"status": "unreachable", "workers": []})
    data = _status(admin_user)
    assert data["worker"]["status"] == "unreachable"
    assert "worker_unreachable" in data["problems"]


def test_ops_status_periodic_tasks_never_ran_stale_and_errors(db, admin_user, redis_client, worker_reachable, clean_periodic_runs):
    now = datetime.now(timezone.utc)
    db.add_all([
        PeriodicTaskRun(task_name="app.worker.reconcile_promotion_prices", last_started_at=now,
                        last_succeeded_at=now, last_result={"errors": 0}),
        PeriodicTaskRun(task_name="app.worker.recover_stale_retrying_items", last_started_at=now - timedelta(hours=2),
                        last_succeeded_at=now - timedelta(hours=2), last_result={"errors": 0}),
        PeriodicTaskRun(task_name="app.worker.reconcile_campaign_render_state", last_started_at=now,
                        last_succeeded_at=now, last_result={"errors": 3}),
    ])
    db.commit()

    tasks = {t["entry"]: t for t in _status(admin_user)["periodic_tasks"]}
    assert set(tasks) == set(celery_app.conf.beat_schedule)

    ok = tasks["reconcile-promotion-prices-every-minute"]
    assert ok["never_ran"] is False and ok["stale"] is False and ok["status"] == "ok"
    assert ok["last_succeeded_at"] is not None

    stale = tasks["recover-stale-retrying-items-every-minute"]
    assert stale["stale"] is True and stale["status"] == "warning"
    assert stale["stale_after_seconds"] == 3 * 60 + ops_service.PERIODIC_STALE_GRACE_SECONDS

    errs = tasks[CAMPAIGN_ENTRY]
    assert errs["errors"] == 3 and "last_result.errors=3" in errs["warnings"]

    never = tasks["activate-scheduled-prices-every-minute"]
    assert never["never_ran"] is True and never["last_succeeded_at"] is None


def test_ops_status_first_run_in_progress_is_not_stale(db, admin_user, redis_client, worker_reachable, clean_periodic_runs):
    now = datetime.now(timezone.utc)
    db.add_all([
        # První (dlouhý) běh právě probíhá — žádný úspěch zatím, ale nesmí být "stale".
        PeriodicTaskRun(task_name="app.worker.poll_device_states", last_started_at=now - timedelta(seconds=30)),
        # Nikdy neuspěl a start je dávno za thresholdem -> stale.
        PeriodicTaskRun(task_name="app.worker.activate_scheduled_prices", last_started_at=now - timedelta(hours=1)),
    ])
    db.commit()
    tasks = {t["task"]: t for t in _status(admin_user)["periodic_tasks"]}
    running = tasks["app.worker.poll_device_states"]
    assert running["in_progress"] is True and running["stale"] is False and running["never_ran"] is False
    assert tasks["app.worker.activate_scheduled_prices"]["stale"] is True


def test_ops_status_contains_no_secrets_or_tenant_data(db, tenant, admin_user, redis_client, worker_reachable):
    _device_with_product(db, tenant)
    resp = client.get("/api/ops/status", headers=_auth(admin_user))
    assert resp.status_code == 200, resp.text
    text = resp.text
    for forbidden in (settings.JWT_SECRET_KEY, "esl:esl@", settings.DATABASE_URL, settings.REDIS_URL,
                      str(tenant.id), tenant.slug, "OPS2-"):
        assert forbidden not in text
    # SEC-PROD-4: API vrací tenant-neutrální souhrn — shoda schématu je components.schema_match.
    assert "schema_match" in json.loads(text)["components"]


# =====================================================================================
# 10. Health
# =====================================================================================

def test_health_live():
    resp = client.get("/api/health/live")
    assert resp.status_code == 200 and resp.json() == {"status": "alive"}


def test_health_ready_ok():
    resp = client.get("/api/health/ready")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ready", "checks": {"database": "ok", "redis": "ok"}}


def test_health_ready_reports_redis_failure(monkeypatch):
    def _broken():
        raise ConnectionError("redis://u:pw@redis unreachable")

    monkeypatch.setattr(ops_service, "get_redis_client", _broken)
    resp = client.get("/api/health/ready")
    assert resp.status_code == 503
    assert resp.json() == {"status": "not_ready", "checks": {"database": "ok", "redis": "error"}}
    assert "pw" not in resp.text


# =====================================================================================
# 11. UPDATE_RETRY_EXHAUSTED
# =====================================================================================

def _exhausted_events(db, device):
    return db.query(SystemEvent).filter(
        SystemEvent.event_type == "UPDATE_RETRY_EXHAUSTED", SystemEvent.entity_id == str(device.id),
    ).all()


def test_retry_exhaustion_emits_single_persistent_signal(json_logs, db, tenant, admin_user):
    _, device = _device_with_product(db, tenant, price=33.30)
    simulator = get_adapter("simulator")
    simulator.set_fail_next_n_updates(device.hardware_id, 99)  # 8A-2B-6: rozpočet čerpá jen dočasné selhání
    try:
        job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=admin_user.id, reason="MANUAL")
        process_update_job(db, job, user_id=admin_user.id)
        item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).one()
        assert item.status == JobStatus.RETRYING
        assert _exhausted_events(db, device) == []  # RETRYING pokus signál NEvytváří

        while item.status == JobStatus.RETRYING:
            item = retry_job_item(db, item, user_id=admin_user.id)
        assert item.status == JobStatus.FAILED and item.attempts == item.max_attempts

        events = _exhausted_events(db, device)
        assert len(events) == 1
        ev = events[0]
        assert ev.payload["job_id"] == str(job.id)
        assert ev.payload["job_item_id"] == str(item.id)
        assert ev.payload["attempts"] == item.max_attempts
        assert ev.payload["stage"] == "command_rejected"
        assert ev.severity == "CRITICAL"

        # Existující signály zachovány.
        db.refresh(device)
        assert device.sync_status == SyncStatus.OUT_OF_SYNC
        assert db.query(SystemEvent).filter(
            SystemEvent.event_type == "UPDATE_FAILED", SystemEvent.entity_id == str(device.id),
            SystemEvent.is_resolved == False,  # noqa: E712
        ).count() == 1
        assert db.query(AuditLog).filter(
            AuditLog.entity_id == str(device.id), AuditLog.action == AuditAction.ESL_UPDATE_FAILED,
        ).count() == item.max_attempts

        err = [r for r in _by_message(json_logs(), "update_retry_exhausted") if r.get("job_item_id") == str(item.id)]
        assert len(err) == 1 and err[0]["level"] == "ERROR" and err[0]["attempts"] == item.max_attempts

        # Manuální retry už vyčerpaného itemu -> znovu FAILED, ale žádná duplicita signálu.
        item = retry_job_item(db, item, user_id=admin_user.id)
        assert item.status == JobStatus.FAILED
        assert len(_exhausted_events(db, device)) == 1
    finally:
        simulator.clear_failure_injection(device.hardware_id)


def test_retry_exhausted_signal_is_idempotent_at_db_level(db, tenant):
    kwargs = dict(tenant_id=tenant.id, device_id=str(uuid.uuid4()), hardware_id="HW-X", job_id=str(uuid.uuid4()),
                  job_item_id=str(uuid.uuid4()), attempts=3, max_attempts=3, stage="command_rejected", error="x")
    assert notification_service.notify_update_retry_exhausted(db, **kwargs) is True
    db.commit()
    assert notification_service.notify_update_retry_exhausted(db, **kwargs) is False
    db.commit()
    assert db.query(SystemEvent).filter(
        SystemEvent.event_type == "UPDATE_RETRY_EXHAUSTED", SystemEvent.entity_id == kwargs["device_id"],
    ).count() == 1


# =====================================================================================
# 12. Final verification: RBAC matice /api/ops/status
# =====================================================================================

def _user_with_role(db: Session, tenant, role_name: RoleName) -> User:
    role = Role(tenant_id=tenant.id, name=role_name.value)
    db.add(role)
    db.commit()
    u = User(tenant_id=tenant.id, email=f"{role_name.value.lower()}-{uuid.uuid4().hex[:6]}@test.local",
             hashed_password="x", full_name=role_name.value, role_id=role.id, is_active=True)
    db.add(u)
    db.commit()
    db.refresh(u)
    return u


def test_ops_status_without_auth_is_rejected():
    # Celoaplikační chování (ne OPS-2 specifické): od FastAPI 0.143 (8A-2B-12A, oprava zranitelností starlette)
    # vrací HTTPBearer při CHYBĚJÍCÍ Authorization hlavičce 401 "Not authenticated" (dřív 403) —
    # stejně jako všechny ostatní chráněné endpointy (např. GET /api/esl).
    resp = client.get("/api/ops/status")
    assert resp.status_code == 401
    assert resp.json() == {"detail": "Not authenticated"}
    # Neplatný token -> 401 (get_current_user).
    bad = client.get("/api/ops/status", headers={"Authorization": "Bearer not-a-valid-jwt"})
    assert bad.status_code == 401


@pytest.mark.parametrize("role_name, expected", [
    (RoleName.STORE_MANAGER, 403),
    (RoleName.STORE_OPERATOR, 403),
    (RoleName.READ_ONLY, 403),
    (RoleName.TENANT_ADMIN, 200),
    (RoleName.SUPER_ADMIN, 200),
])
def test_ops_status_rbac_matrix(db, tenant, role_name, expected, redis_client, worker_reachable):
    user = _user_with_role(db, tenant, role_name)
    assert client.get("/api/ops/status", headers=_auth(user)).status_code == expected


# =====================================================================================
# 13. Final verification: redaction sanity (žádná over-redakce nevinných hodnot)
# =====================================================================================

@pytest.mark.parametrize("innocent", [
    "/api/auth/refresh-token",
    "/api/integrations/token-status",
    "GET /api/secrets-overview/list",
    "tokens_used=5",
    "token_count: 12",
    "password_changed=true",
    "secretary=Jana",
    "použije se basic šablona pro zařízení",
    "BASIC template selected for device",
    "reconcile_promotion_prices finished",
    "https://example.com/path/to/token",
])
def test_redaction_keeps_innocent_text(innocent):
    assert redact_text(innocent) == innocent


@pytest.mark.parametrize("key", [
    "token_count", "tokens_used", "password_changed", "password_reset_required", "secretary",
    "api_key_rotation_days", "stage", "path",
])
def test_redaction_keeps_innocent_extra_keys(key):
    assert redact({key: 5}) == {key: 5}


@pytest.mark.parametrize("key", [
    "Authorization", "authorization", "password", "db_password", "refresh_token", "access_token",
    "api_key", "X-Api-Key", "client_secret", "JWT_SECRET_KEY", "Cookie", "token", "credentials",
])
def test_redaction_still_hides_sensitive_keys(key):
    assert redact({key: "value-123"}) == {key: REDACTED}


@pytest.mark.parametrize("raw, secret", [
    ("Authorization: Bearer abcdefghijklmnop1234", "abcdefghijklmnop1234"),
    ("authorization: basic dXNlcjpwYXNzd29yZA==", "dXNlcjpwYXNzd29yZA=="),
    ("jwt eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.c2lnbmF0dXJl", "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.c2lnbmF0dXJl"),
    ("password=hunter2", "hunter2"),
    ("refresh_token=rt-555", "rt-555"),
    ('{"api_key": "KEY-777"}', "KEY-777"),
    ("redis://user:s3cretpw@redis:6379/0", "s3cretpw"),
])
def test_redaction_still_hides_real_secrets(raw, secret):
    assert secret not in redact_text(raw)
