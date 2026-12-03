"""
NOTIFY-2 — in-app notifikace, preference, recipient resolver, outbox, SMTP dispatcher.

Fake SMTP server běží jen na 127.0.0.1 uvnitř tohoto pytest procesu (stdlib socketserver)
— žádné spojení mimo testovací prostředí.

Spouštění: `docker compose exec backend python -m pytest tests/test_notifications.py -v`
"""
import socketserver
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.exc import IntegrityError

from app.core.config import Settings, settings
from app.core.production_guard import validate_production_config
from app.db.session import SessionLocal
from app.main import app
from app.models.audit import SystemEvent
from app.models.auth import RoleName
from app.models.esl import ESLDevice, ESLStatus
from app.models.notification import NotificationDelivery, NotificationPreference
from app.models.product import Product
from app.models.store import Store
from app.models.tenant import Tenant
from app.services import notification_dispatcher as dispatcher
from app.services.notification_service import (
    emit_event, notify_erp_sync_failed, notify_esl_offline, notify_low_battery, notify_update_failed,
    resolve_active_event,
)
from app.services.notifications import default_preference
from app.services.ops_service import evaluate_notifications
from app.services.timeline_service import _system_event_to_item
from test_recovery_2 import (  # noqa: F401 — sdílené helpery + fixtura celery_eager
    _auth, _device, _integration, _poll, _storm_device, _user, celery_eager,
)

client = TestClient(app)


# =====================================================================================
# Fixtures / helpers
# =====================================================================================

@pytest.fixture()
def world(db, tenant):
    own = Store(tenant_id=tenant.id, name="N2 Kladno", city="Kladno")
    foreign = Store(tenant_id=tenant.id, name="N2 Brno", city="Brno")
    db.add_all([own, foreign])
    db.commit()
    _, own_device = _device(db, tenant, store=own)
    _, foreign_device = _device(db, tenant, store=foreign)
    return {
        "tenant": tenant, "own": own, "foreign": foreign, "own_device": own_device, "foreign_device": foreign_device,
        "admin": _user(db, tenant, RoleName.TENANT_ADMIN),
        "super": _user(db, tenant, RoleName.SUPER_ADMIN),
        "manager": _user(db, tenant, RoleName.STORE_MANAGER, [own]),
        "operator": _user(db, tenant, RoleName.STORE_OPERATOR, [own]),
        "readonly": _user(db, tenant, RoleName.READ_ONLY, [own]),
    }


USER_KEYS = ("admin", "super", "manager", "operator", "readonly")


def _inapp(db, event_id=None, user=None, kind=None):
    q = db.query(NotificationDelivery).filter(NotificationDelivery.channel == "IN_APP")
    if event_id is not None:
        q = q.filter(NotificationDelivery.system_event_id == event_id)
    if user is not None:
        q = q.filter(NotificationDelivery.user_id == user.id)
    if kind is not None:
        q = q.filter(NotificationDelivery.kind == kind)
    return q.all()


def _recipients(db, event_id, world) -> set[str]:
    by_id = {world[k].id: k for k in USER_KEYS}
    return {by_id[n.user_id] for n in _inapp(db, event_id) if n.user_id in by_id}


def _offline(db, world, device_key="own_device"):
    d = world[device_key]
    return notify_esl_offline(db, tenant_id=d.tenant_id, device_id=str(d.id), hardware_id=d.hardware_id)


def _resolve_offline(db, world, device_key="own_device"):
    d = world[device_key]
    resolve_active_event(db, tenant_id=d.tenant_id, event_type="ESL_OFFLINE", entity_type="ESLDevice", entity_id=str(d.id))
    db.commit()


@pytest.fixture()
def email_on(monkeypatch):
    monkeypatch.setattr(settings, "NOTIFY_EMAIL_ENABLED", True)
    monkeypatch.setattr(settings, "NOTIFY_EMAIL_WINDOW_SECONDS", 0)
    monkeypatch.setattr(settings, "SMTP_FROM", "esl@test.local")
    monkeypatch.setattr(settings, "SMTP_SECURITY", "none")
    monkeypatch.setattr(settings, "SMTP_USERNAME", "")
    monkeypatch.setattr(settings, "SMTP_PASSWORD", "super-secret-smtp-pw")
    monkeypatch.setattr(settings, "SMTP_TIMEOUT_SECONDS", 1.0)
    monkeypatch.setattr(settings, "PUBLIC_BASE_URL", "https://esl.test")


def _enable_email(db, user, category="DEVICE_HEALTH", min_severity="WARNING"):
    db.add(NotificationPreference(tenant_id=user.tenant_id, user_id=user.id, channel="EMAIL",
                                  category=category, min_severity=min_severity, enabled=True))
    db.commit()


def _emails(db, user):
    return db.query(NotificationDelivery).filter(
        NotificationDelivery.channel == "EMAIL", NotificationDelivery.user_id == user.id,
    ).order_by(NotificationDelivery.created_at).all()


class FakeSMTP:
    """Minimální lokální SMTP server (127.0.0.1). mode: ok | reject | tempfail | stall."""

    def __init__(self, mode="ok"):
        self.mode = mode
        self.messages: list[dict] = []
        outer = self

        class Handler(socketserver.StreamRequestHandler):
            def handle(self):
                if outer.mode == "stall":
                    time.sleep(3)
                    return

                def w(s):
                    self.wfile.write((s + "\r\n").encode())

                w("220 fake.local ESMTP")
                rcpt, mail_from = [], None
                while True:
                    line = self.rfile.readline().decode(errors="replace").strip()
                    if not line:
                        return
                    cmd = line.upper()
                    if cmd.startswith(("EHLO", "HELO")):
                        w("250 fake.local")
                    elif cmd.startswith("MAIL FROM"):
                        mail_from = line
                        w("250 OK")
                    elif cmd.startswith("RCPT TO"):
                        if outer.mode == "reject":
                            w("550 5.1.1 no such user")
                        elif outer.mode == "tempfail":
                            w("451 4.3.0 try later")
                        else:
                            rcpt.append(line)
                            w("250 OK")
                    elif cmd == "DATA":
                        w("354 go ahead")
                        data = []
                        while True:
                            dl = self.rfile.readline().decode(errors="replace")
                            if dl.rstrip("\r\n") == ".":
                                break
                            data.append(dl)
                        outer.messages.append({"from": mail_from, "rcpt": list(rcpt), "data": "".join(data)})
                        w("250 queued")
                    elif cmd == "QUIT":
                        w("221 bye")
                        return
                    else:
                        w("250 OK")

        self.server = socketserver.ThreadingTCPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture()
def fake_smtp(monkeypatch, email_on):
    servers = []

    def _make(mode="ok"):
        s = FakeSMTP(mode)
        servers.append(s)
        monkeypatch.setattr(settings, "SMTP_HOST", "127.0.0.1")
        monkeypatch.setattr(settings, "SMTP_PORT", s.port)
        return s

    yield _make
    for s in servers:
        s.close()


def _dispatch(db):
    return dispatcher.dispatch_pending(db, now=datetime.now(timezone.utc) + timedelta(seconds=1))


# =====================================================================================
# Role defaults / recipients / scope
# =====================================================================================

def test_role_defaults_email_off_for_everyone():
    for role in ("TENANT_ADMIN", "SUPER_ADMIN", "STORE_MANAGER", "STORE_OPERATOR", "READ_ONLY"):
        for cat in ("DEVICE_HEALTH", "UPDATE_FAILURE", "INTEGRATION", "SYSTEM"):
            assert default_preference(role, "EMAIL", cat)[0] is False
    assert default_preference("TENANT_ADMIN", "IN_APP", "DEVICE_HEALTH") == (True, "WARNING")
    assert default_preference("SUPER_ADMIN", "IN_APP", "DEVICE_HEALTH") == (True, "WARNING")
    assert default_preference("STORE_MANAGER", "IN_APP", "DEVICE_HEALTH") == (True, "WARNING")
    assert default_preference("STORE_OPERATOR", "IN_APP", "DEVICE_HEALTH") == (True, "WARNING")
    assert default_preference("READ_ONLY", "IN_APP", "DEVICE_HEALTH") == (True, "CRITICAL")


def test_in_app_recipients_follow_store_scope_and_role_thresholds(db, world):
    own_ev = _offline(db, world, "own_device")              # WARNING, vlastní prodejna
    foreign_ev = _offline(db, world, "foreign_device")      # WARNING, cizí prodejna
    assert own_ev.store_id == world["own"].id               # store_id uložen při vzniku
    assert _recipients(db, own_ev.id, world) == {"admin", "super", "manager", "operator"}  # READ_ONLY jen CRITICAL
    assert _recipients(db, foreign_ev.id, world) == {"admin", "super"}


def test_read_only_gets_critical_of_own_store_only(db, world):
    d, f = world["own_device"], world["foreign_device"]
    ev = notify_update_failed(db, tenant_id=d.tenant_id, device_id=str(d.id), hardware_id=d.hardware_id, error="x")
    ev2 = notify_update_failed(db, tenant_id=f.tenant_id, device_id=str(f.id), hardware_id=f.hardware_id, error="x")
    assert "readonly" in _recipients(db, ev.id, world)
    assert "readonly" not in _recipients(db, ev2.id, world)


def test_integration_events_only_for_integration_managers(db, world):
    integ = _integration(db, world["tenant"], "N2 ERP")
    ev = notify_erp_sync_failed(db, tenant_id=world["tenant"].id, integration_id=str(integ.id), error="x")
    assert ev.store_id is None
    assert _recipients(db, ev.id, world) == {"admin", "super"}


def test_tenant_isolation_no_cross_tenant_fan_out(db, world):
    other = Tenant(name="N2 Other", slug=f"n2-other-{uuid.uuid4().hex[:8]}")
    db.add(other)
    db.commit()
    other_super = _user(db, other, RoleName.SUPER_ADMIN)
    ev = _offline(db, world)
    rows = _inapp(db, ev.id)
    assert rows and all(n.user_id != other_super.id and n.tenant_id == world["tenant"].id for n in rows)


def test_preferences_threshold_and_disable(db, world):
    db.add(NotificationPreference(tenant_id=world["tenant"].id, user_id=world["manager"].id, channel="IN_APP",
                                  category="DEVICE_HEALTH", min_severity="CRITICAL", enabled=True))
    db.add(NotificationPreference(tenant_id=world["tenant"].id, user_id=world["operator"].id, channel="IN_APP",
                                  category="DEVICE_HEALTH", min_severity="INFO", enabled=False))
    db.commit()
    ev = _offline(db, world)
    assert _recipients(db, ev.id, world) == {"admin", "super"}


def test_preferences_api_roundtrip(db, world):
    h = _auth(world["manager"])
    got = client.get("/api/notifications/preferences", headers=h).json()
    assert got["email_server_enabled"] is False
    email_dh = next(i for i in got["items"] if i["channel"] == "EMAIL" and i["category"] == "DEVICE_HEALTH")
    assert email_dh["enabled"] is False and email_dh["is_default"] is True
    put = client.put("/api/notifications/preferences", headers=h,
                     json=[{"channel": "EMAIL", "category": "DEVICE_HEALTH", "enabled": True, "min_severity": "CRITICAL"}])
    assert put.status_code == 200
    item = next(i for i in put.json()["items"] if i["channel"] == "EMAIL" and i["category"] == "DEVICE_HEALTH")
    assert item["enabled"] is True and item["min_severity"] == "CRITICAL" and item["is_default"] is False
    bad = client.put("/api/notifications/preferences", headers=h,
                     json=[{"channel": "SMS", "category": "DEVICE_HEALTH", "enabled": True, "min_severity": "INFO"}])
    assert bad.status_code == 422


# =====================================================================================
# Atomicity / dedupe
# =====================================================================================

def test_event_and_deliveries_are_atomic(db, world):
    d = world["own_device"]
    ev = emit_event(db, tenant_id=d.tenant_id, event_type="ESL_OFFLINE", severity="WARNING",
                    entity_type="ESLDevice", entity_id=str(d.id), message="x", commit=False)
    event_id = ev.id
    db.rollback()
    assert db.get(SystemEvent, event_id) is None
    assert _inapp(db, event_id) == []

    ev = emit_event(db, tenant_id=d.tenant_id, event_type="ESL_OFFLINE", severity="WARNING",
                    entity_type="ESLDevice", entity_id=str(d.id), message="x", commit=False)
    db.commit()
    assert db.get(SystemEvent, ev.id) is not None and len(_inapp(db, ev.id)) == 4


def test_notification_failure_never_breaks_business_event(db, world, monkeypatch):
    from app.services import notifications as notif

    def _boom(*_a, **_k):
        raise RuntimeError("resolver down")

    monkeypatch.setattr(notif, "resolve_recipients", _boom)
    ev = _offline(db, world)
    assert db.get(SystemEvent, ev.id) is not None
    assert _inapp(db, ev.id) == []


def test_dedupe_open_incident_and_unique_key(db, world):
    first = _offline(db, world)
    again = _offline(db, world)                    # stejný otevřený problém -> dedupe
    assert again.id == first.id
    assert len(_inapp(db, first.id)) == 4           # žádné nové notifikace
    n = _inapp(db, first.id)[0]
    db.add(NotificationDelivery(tenant_id=n.tenant_id, user_id=n.user_id, channel="IN_APP", category=n.category,
                                severity=n.severity, kind="INCIDENT", title="dup", dedupe_key=n.dedupe_key, status="SENT"))
    with pytest.raises(IntegrityError):
        db.commit()
    db.rollback()


# =====================================================================================
# In-app API: unread/read/resolve/pagination/filter/scope
# =====================================================================================

def test_in_app_unread_read_and_read_is_not_resolve(db, world):
    ev = _offline(db, world)
    h = _auth(world["manager"])
    assert client.get("/api/notifications/unread-count", headers=h).json()["unread"] == 1
    item = client.get("/api/notifications", headers=h).json()["items"][0]
    assert item["read_at"] is None and item["event"]["is_resolved"] is False and item["event"]["can_resolve"] is True

    assert client.post(f"/api/notifications/{item['id']}/read", headers=h).status_code == 200
    assert client.get("/api/notifications/unread-count", headers=h).json()["unread"] == 0
    db.refresh(ev)
    assert ev.is_resolved is False  # přečtení incident NEVYŘEŠÍ

    assert client.post(f"/api/dashboard/events/{ev.id}/resolve", headers=h).status_code == 200
    db.refresh(ev)
    assert ev.is_resolved is True
    assert client.get("/api/notifications/unread-count", headers=_auth(world["admin"])).json()["unread"] == 1  # vyřešení ≠ přečtení


def test_mark_read_is_scoped_to_own_notifications(db, world):
    ev = _offline(db, world)
    admin_notification = _inapp(db, ev.id, world["admin"])[0]
    h = _auth(world["manager"])
    assert client.post(f"/api/notifications/{admin_notification.id}/read", headers=h).status_code == 404
    assert client.post("/api/notifications/not-a-uuid/read", headers=h).status_code == 422


def test_read_all_and_pagination_and_filters(db, world):
    for _ in range(5):
        _offline(db, world)
        _resolve_offline(db, world)
    d = world["own_device"]
    notify_update_failed(db, tenant_id=d.tenant_id, device_id=str(d.id), hardware_id=d.hardware_id, error="x")
    h = _auth(world["manager"])
    page1 = client.get("/api/notifications?limit=2&offset=0", headers=h).json()
    page2 = client.get("/api/notifications?limit=2&offset=2", headers=h).json()
    assert page1["total"] == 6 and len(page1["items"]) == 2 and len(page2["items"]) == 2
    assert {i["id"] for i in page1["items"]}.isdisjoint({i["id"] for i in page2["items"]})
    assert client.get("/api/notifications?incident=open", headers=h).json()["total"] == 1
    assert client.get("/api/notifications?incident=resolved", headers=h).json()["total"] == 5
    assert client.get("/api/notifications?severity=CRITICAL", headers=h).json()["total"] == 1
    assert client.get("/api/notifications?category=UPDATE_FAILURE", headers=h).json()["total"] == 1
    assert client.get(f"/api/notifications?store_id={world['foreign'].id}", headers=h).json()["total"] == 0
    assert client.post("/api/notifications/read-all", headers=h).json()["marked"] == 6
    assert client.get("/api/notifications?read=unread", headers=h).json()["total"] == 0
    assert client.get("/api/notifications?read=read", headers=h).json()["total"] == 6


def test_store_scoped_user_never_sees_foreign_and_loses_access_on_store_removal(db, world):
    _offline(db, world, "foreign_device")
    _offline(db, world, "own_device")
    h = _auth(world["manager"])
    feed = client.get("/api/notifications", headers=h).json()
    assert feed["total"] == 1 and feed["items"][0]["store_id"] == str(world["own"].id)
    events = client.get("/api/dashboard/events/page", headers=h).json()
    assert events["items"] and all(e["store_id"] == str(world["own"].id) for e in events["items"])

    world["manager"].stores = []
    db.commit()
    assert client.get("/api/notifications", headers=h).json()["total"] == 0
    assert client.get("/api/notifications/unread-count", headers=h).json()["unread"] == 0


def test_events_page_filters_pagination_and_rbac(db, world):
    _offline(db, world, "own_device")
    d = world["own_device"]
    notify_low_battery(db, tenant_id=d.tenant_id, device_id=str(d.id), hardware_id=d.hardware_id, percentage=5)
    h = _auth(world["admin"])
    page = client.get("/api/dashboard/events/page?limit=1&offset=0", headers=h).json()
    assert page["total"] >= 2 and len(page["items"]) == 1
    only_battery = client.get("/api/dashboard/events/page?event_type=LOW_BATTERY", headers=h).json()
    assert only_battery["total"] == 1 and only_battery["items"][0]["category"] == "DEVICE_HEALTH"
    assert client.get("/api/dashboard/events/page?status=resolved", headers=h).json()["total"] == 0
    ro = client.get("/api/dashboard/events/page", headers=_auth(world["readonly"])).json()
    assert ro["items"] and all(not e["can_resolve"] for e in ro["items"])  # READ_ONLY nikdy nedostane resolve


# =====================================================================================
# UPDATE_FAILED retry-exhausted escalation
# =====================================================================================

def test_retry_exhaustion_escalates_once_per_episode_without_second_incident(db, tenant, celery_eager):
    admin = _user(db, tenant, RoleName.TENANT_ADMIN)
    _template, _product, device = _storm_device(db, tenant)   # offline epizoda: retry vyčerpány 1×
    incident = db.query(SystemEvent).filter(SystemEvent.entity_id == str(device.id),
                                            SystemEvent.event_type == "UPDATE_FAILED").one()
    assert incident.is_resolved is False and incident.payload["retry_exhausted"] is True
    for key in ("exhausted_at", "attempts", "stage", "job_id", "job_item_id"):
        assert key in incident.payload
    assert len(_inapp(db, incident.id, admin, kind="ESCALATION")) == 1

    _poll(db, tenant, device)   # recovery -> config chyba -> retry znovu vyčerpány ve STEJNÉ epizodě
    _poll(db, tenant, device)   # RECOVERY-2 suppression
    assert db.query(SystemEvent).filter(
        SystemEvent.entity_id == str(device.id), SystemEvent.event_type == "UPDATE_FAILED",
        SystemEvent.is_resolved == False,  # noqa: E712
    ).count() == 1
    assert len(_inapp(db, incident.id, admin, kind="ESCALATION")) == 1
    marker = db.query(SystemEvent).filter(SystemEvent.entity_id == str(device.id),
                                          SystemEvent.event_type == "UPDATE_RETRY_EXHAUSTED").first()
    assert _inapp(db, marker.id) == []                          # marker nevytváří notifikace
    assert _system_event_to_item(marker)["is_resolved"] is None  # timeline netvrdí „vyřešeno“


def test_recovery_suppression_regression_creates_no_new_notifications(db, tenant, celery_eager):
    _user(db, tenant, RoleName.TENANT_ADMIN)
    _t, _p, device = _storm_device(db, tenant)
    _poll(db, tenant, device)
    before = db.query(NotificationDelivery).filter(NotificationDelivery.tenant_id == tenant.id).count()
    results = [_poll(db, tenant, device) for _ in range(3)]
    assert all(r["recovery_suppressed"] == 1 for r in results)
    assert db.query(NotificationDelivery).filter(NotificationDelivery.tenant_id == tenant.id).count() == before


# =====================================================================================
# SMTP / dispatcher
# =====================================================================================

def test_email_disabled_creates_no_rows_and_no_connection(db, world, monkeypatch):
    _enable_email(db, world["manager"])

    def _no_network(*_a, **_k):
        raise AssertionError("SMTP connection attempted while e-mail channel disabled")

    monkeypatch.setattr(dispatcher.smtplib, "SMTP", _no_network)
    monkeypatch.setattr(dispatcher.smtplib, "SMTP_SSL", _no_network)
    _offline(db, world)
    assert _emails(db, world["manager"]) == []
    result = _dispatch(db)
    assert result["sent"] == 0 and result["claimed"] == 0


def test_email_storm_aggregates_into_single_digest_and_sends_privately(db, world, fake_smtp):
    smtp = fake_smtp("ok")
    manager = world["manager"]
    _enable_email(db, manager)
    tenant = world["tenant"]
    product = Product(tenant_id=tenant.id, name="Tajný produkt", base_price=Decimal("123.45"), currency="CZK", ean="8594000000001")
    db.add(product)
    db.commit()
    devices = [ESLDevice(tenant_id=tenant.id, hardware_id=f"N2-STORM-{uuid.uuid4().hex[:8]}", adapter_type="simulator",
                         store_id=world["own"].id, assigned_product_id=product.id, status=ESLStatus.ONLINE)
               for _ in range(300)]
    db.add_all(devices)
    db.commit()
    for d in devices:
        notify_esl_offline(db, tenant_id=tenant.id, device_id=str(d.id), hardware_id=d.hardware_id)

    emails = _emails(db, manager)
    assert len(emails) == 1 and emails[0].event_count == 300 and emails[0].status == "PENDING"
    assert len(_inapp(db, user=manager)) == 300  # in-app zůstává per incident

    _dispatch(db)
    db.refresh(emails[0])
    assert emails[0].status == "SENT" and emails[0].sent_at is not None
    mine = [m for m in smtp.messages if manager.email in " ".join(m["rcpt"])]
    assert len(mine) == 1 and len(mine[0]["rcpt"]) == 1          # jeden e-mail = jeden příjemce
    # Kontrola nad DEKÓDOVANÝM obsahem (MIME base64/utf-8), jinak by privacy check nic nedokazoval.
    import email as email_lib
    from email.header import decode_header, make_header
    parsed = email_lib.message_from_string(mine[0]["data"])
    subject = str(make_header(decode_header(parsed["Subject"])))
    body = subject + "\n" + parsed.get_payload(decode=True).decode("utf-8") + "\n" + mine[0]["data"]
    assert "300" in subject and "N2 Kladno" in subject
    assert "https://esl.test/notifications" in body
    for forbidden in ("123.45", "8594000000001", "Tajný produkt", "super-secret-smtp-pw", "N2-STORM"):
        assert forbidden not in body

    # Cooldown: další událost skupiny -> nový digest naplánovaný až po cooldownu.
    notify_esl_offline(db, tenant_id=tenant.id, device_id=str(world["own_device"].id),
                       hardware_id=world["own_device"].hardware_id)
    pending = [e for e in _emails(db, manager) if e.status == "PENDING"]
    assert len(pending) == 1
    assert pending[0].next_attempt_at >= emails[0].sent_at + timedelta(seconds=settings.NOTIFY_EMAIL_COOLDOWN_SECONDS - 5)


def test_info_never_emailed(db, world, email_on):
    _enable_email(db, world["manager"], min_severity="INFO")
    d = world["own_device"]
    emit_event(db, tenant_id=d.tenant_id, event_type="DEVICE_NOTE", severity="INFO", entity_type="ESLDevice",
               entity_id=str(d.id), message="info")
    assert _emails(db, world["manager"]) == []


def test_smtp_timeout_retries_with_backoff(db, world, fake_smtp):
    fake_smtp("stall")
    _enable_email(db, world["manager"])
    _offline(db, world)
    row = _emails(db, world["manager"])[0]
    before = datetime.now(timezone.utc)
    result = _dispatch(db)
    db.refresh(row)
    assert result["retrying"] >= 1
    assert row.status == "PENDING" and row.attempts == 1
    assert row.next_attempt_at >= before + timedelta(seconds=dispatcher.RETRY_BACKOFF_SECONDS[0] - 5)
    assert "super-secret-smtp-pw" not in (row.last_error or "")


def test_smtp_permanent_failure(db, world, fake_smtp):
    fake_smtp("reject")
    _enable_email(db, world["manager"])
    _offline(db, world)
    row = _emails(db, world["manager"])[0]
    _dispatch(db)
    db.refresh(row)
    assert row.status == "FAILED" and "550" in (row.last_error or "")


def test_temporary_failure_until_retry_budget_exhausted(db, world, fake_smtp):
    fake_smtp("tempfail")
    _enable_email(db, world["manager"])
    _offline(db, world)
    row = _emails(db, world["manager"])[0]
    _dispatch(db)
    db.refresh(row)
    assert row.status == "PENDING" and row.attempts == 1        # 451 = dočasné -> retry
    row.attempts = row.max_attempts - 1
    row.next_attempt_at = datetime.now(timezone.utc)
    db.commit()
    _dispatch(db)
    db.refresh(row)
    assert row.status == "FAILED" and row.attempts == row.max_attempts


def test_stuck_sending_is_recovered(db, world, fake_smtp):
    fake_smtp("ok")
    _enable_email(db, world["manager"])
    _offline(db, world)
    row = _emails(db, world["manager"])[0]
    row.status = "SENDING"
    row.attempts = 1
    row.updated_at = datetime.now(timezone.utc) - timedelta(seconds=dispatcher.STUCK_SENDING_SECONDS + 60)
    db.commit()
    result = _dispatch(db)
    db.refresh(row)
    assert result["recovered_stuck"] >= 1 and row.status == "SENT" and row.attempts == 2


def test_two_dispatchers_skip_locked(db, world, email_on):
    _enable_email(db, world["manager"])
    _offline(db, world)
    row = _emails(db, world["manager"])[0]
    holder = SessionLocal()
    try:
        locked = holder.query(NotificationDelivery).filter(NotificationDelivery.id == row.id).with_for_update().one()
        assert locked.status == "PENDING"
        other = SessionLocal()
        try:
            claimed = dispatcher.claim_batch(other, datetime.now(timezone.utc) + timedelta(seconds=1))
            assert row.id not in claimed          # zamčený řádek druhý dispatcher přeskočí
        finally:
            other.close()
    finally:
        holder.rollback()
        holder.close()
    db.refresh(row)
    assert row.status == "PENDING" and row.attempts == 0


def test_recipient_lost_store_before_send_is_suppressed(db, world, fake_smtp):
    smtp = fake_smtp("ok")
    manager = world["manager"]
    _enable_email(db, manager)
    _offline(db, world)
    row = _emails(db, manager)[0]
    manager.stores = []
    db.commit()
    _dispatch(db)
    db.refresh(row)
    assert row.status == "SUPPRESSED"
    assert not [m for m in smtp.messages if manager.email in " ".join(m["rcpt"])]


def test_no_smtp_inside_business_transaction(db, world, email_on, monkeypatch):
    calls = []
    monkeypatch.setattr(dispatcher.smtplib, "SMTP", lambda *a, **k: calls.append(a))
    _enable_email(db, world["manager"])
    _offline(db, world)
    d = world["own_device"]
    notify_update_failed(db, tenant_id=d.tenant_id, device_id=str(d.id), hardware_id=d.hardware_id, error="x")
    assert calls == []
    assert [e.status for e in _emails(db, world["manager"])] == ["PENDING"]  # jen DEVICE_HEALTH e-mail je zapnutý


# =====================================================================================
# Ops / guard
# =====================================================================================

def test_ops_status_reports_outbox_problems(db, world):
    def _row(status, **kw):
        return NotificationDelivery(tenant_id=world["tenant"].id, user_id=world["admin"].id, channel="EMAIL",
                                    category="DEVICE_HEALTH", severity="WARNING", kind="DIGEST", title="t",
                                    group_key=f"ops-{uuid.uuid4().hex}", dedupe_key=f"ops-{uuid.uuid4().hex}",
                                    status=status, **kw)
    failed = _row("FAILED", attempts=5)
    stuck = _row("PENDING", next_attempt_at=datetime.now(timezone.utc) - timedelta(hours=1))
    db.add_all([failed, stuck])
    db.commit()
    try:
        state = evaluate_notifications(db, now=datetime.now(timezone.utc))
        assert state["failed"] >= 1 and state["pending"] >= 1
        assert "notifications_failed" in state["problems"] and "notifications_outbox_stuck" in state["problems"]
        assert state["oldest_due_pending_age_seconds"] > 3000
    finally:
        failed.status = stuck.status = "SKIPPED"
        db.commit()


def test_ops_status_endpoint_contains_notification_section(db, world, monkeypatch):
    from app.services import ops_service
    monkeypatch.setattr(ops_service, "ping_workers", lambda *_a, **_k: {"status": "reachable", "workers": ["w"]})
    # SEC-PROD-4: počty outboxu jsou platformní data -> jen v plném reportu, ne v tenant API.
    assert "notifications" not in client.get("/api/ops/status", headers=_auth(world["admin"])).json()
    from app.worker import celery_app
    data = ops_service.build_ops_status(db, celery_app)
    assert {"pending", "failed", "oldest_due_pending_age_seconds", "email_enabled", "dispatcher_last_succeeded_at"} <= set(data["notifications"])
    assert "dispatch-notifications-every-30-seconds" in {t["entry"] for t in data["periodic_tasks"]}


@pytest.mark.parametrize("overrides, expected", [
    ({"SMTP_HOST": ""}, "SMTP_HOST"),
    ({"SMTP_SECURITY": "none"}, "SMTP_ALLOW_INSECURE"),
    ({"SMTP_USERNAME": "u", "SMTP_PASSWORD": ""}, "SMTP_PASSWORD"),
    ({"PUBLIC_BASE_URL": "http://esl.lan"}, "PUBLIC_BASE_URL"),
    ({"SMTP_FROM": "nope"}, "SMTP_FROM"),
])
def test_production_guard_validates_smtp_when_enabled(overrides, expected):
    base = dict(ENVIRONMENT="production", DEBUG=False, MFA_REQUIRED_FOR_ADMINS=True, RETENTION_ENABLED=True, JWT_SECRET_KEY="k" * 40,
                DATABASE_URL="postgresql+psycopg2://esl_app:Zq7xW2pL9vR4tY8u@db:5432/x",
                REDIS_URL="redis://:Rd5pQ8wE2rT6yU1i@redis:6379/0", CELERY_BROKER_URL="redis://:Rd5pQ8wE2rT6yU1i@redis:6379/0",
                CELERY_RESULT_BACKEND="redis://:Rd5pQ8wE2rT6yU1i@redis:6379/1", CORS_ORIGINS=[],
                INTEGRATION_ENCRYPTION_KEY="AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8",
                NOTIFY_EMAIL_ENABLED=True, SMTP_HOST="smtp.example.com", SMTP_FROM="esl@example.com",
                SMTP_SECURITY="starttls", PUBLIC_BASE_URL="https://esl.example.com")
    assert validate_production_config(Settings(_env_file=None, **base)) == []
    bad = {**base, **overrides}
    assert any(expected in p for p in validate_production_config(Settings(_env_file=None, **bad)))
    assert validate_production_config(Settings(_env_file=None, **{**bad, "NOTIFY_EMAIL_ENABLED": False})) == []
