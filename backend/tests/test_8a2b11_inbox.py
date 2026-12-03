"""
8A-2B-11 — durable inbox callbacků.
PODPIS · OKNO PROTI PŘEHRÁNÍ · VELIKOST · DUPLICITA · POŘADÍ (STALE) · VÝPADEK BROKERU (SWEEP) · CALLBACK NEPOTVRZUJE
NAPŘÍMO (readback provider) · STROP ÚROVNĚ PROVIDERA (provider bez readbacku) · SIMULÁTOR S FAULT INJECTION
Spouštění: `docker compose exec backend python -m pytest tests/test_8a2b11_inbox.py -v`
"""
import json
import time
import uuid
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text

from app import worker
from app.adapters.esl import simulator_callbacks
from app.core.config import settings
from app.hardware.contracts import ConfirmationLevel, OutcomeClass, QueryResult, SubmitOutcome
from app.hardware.registry import register_adapter
from app.adapters.esl import registry as v1_registry
from app.hardware.secrets import get_secret_resolver
from app.main import app
from app.models.auth import RoleName
from app.models.esl import JobStatus
from app.models.hardware import ESLProviderConnection
from app.models.hardware_operation import HardwareOperation
from app.models.inbox import CallbackInboxEvent, CallbackInboxRejection
from app.services import inbox_service
from test_8a2b5_display_state import _AckOnlyAdapter, _ack_world, _sim, _update, world  # noqa: F401
from test_recovery_2 import _auth, _user

client = TestClient(app, raise_server_exceptions=False)


@pytest.fixture()
def source(db, world):  # noqa: F811
    """Simulovaná connection zařízení s tajemstvím pro podpis callbacků (vývojový resolver, odkaz `dev:`)."""
    connection = db.get(ESLProviderConnection, world.cid)
    connection.credential_ref = f"dev:inbox-{uuid.uuid4().hex[:8]}"
    db.commit()
    secret = get_secret_resolver().resolve(connection.credential_ref, tenant_id=connection.tenant_id).reveal()
    return SimpleNamespace(id=str(connection.id), secret=secret, world=world, connection=connection)


def _post(source, payload: dict, *, secret: str | None = None, timestamp: int | None = None, body: bytes | None = None):
    body = body if body is not None else json.dumps(payload).encode("utf-8")
    timestamp = int(time.time()) if timestamp is None else timestamp
    headers = {"X-Inbox-Timestamp": str(timestamp), "X-Inbox-Signature": inbox_service.sign(secret or source.secret, timestamp, body)}
    return client.post(f"/api/inbox/{source.id}", content=body, headers=headers)


def _event(source, sequence: int, **fields) -> dict:
    return simulator_callbacks.build_event(source.world.hw, sequence=sequence, **fields)


def _rows(db, source) -> list[CallbackInboxEvent]:
    return (db.query(CallbackInboxEvent).filter(CallbackInboxEvent.source == source.id)
            .order_by(CallbackInboxEvent.received_at, CallbackInboxEvent.sequence).populate_existing().all())


def _rejections(db, key: str) -> dict:
    return {row.reason: row.count for row in db.query(CallbackInboxRejection).filter(CallbackInboxRejection.source == key).populate_existing()}


@pytest.fixture(autouse=True)
def _empty_inbox(db):
    """Sweep je globální (všechny zdroje) — každý test začíná s prázdným inboxem."""
    db.execute(text("DELETE FROM callback_inbox"))
    db.commit()


@pytest.fixture(autouse=True)
def _no_broker(monkeypatch):
    """Testy neposílají zprávy do Celery: zveřejnění se jen zaznamená (zpracování volá test sám)."""
    published = []
    monkeypatch.setattr(worker, "enqueue_inbox_event", lambda event_id: published.append(event_id))
    return published


# ======================================================================================= PŘÍJEM

def test_valid_request_is_stored_before_processing_and_published_after_commit(db, source, _no_broker):
    payload = _event(source, 1)
    response = _post(source, payload)
    assert response.status_code == 202 and response.json()["status"] == "accepted"
    row, = _rows(db, source)
    assert (row.status, row.event_id, row.entity_key, row.sequence) == ("RECEIVED", payload["event_id"], f"device:{source.world.hw}", 1)
    assert (row.tenant_id, str(row.provider_connection_id), row.payload["hardware_id"]) == (source.world.tenant.id, source.id, source.world.hw)
    assert _no_broker == [str(row.id)]                                         # zpráva nese jen ID uloženého řádku


def test_invalid_signature_replay_and_size_are_rejected_without_storing_the_payload(db, source):
    payload = _event(source, 1)
    now = int(time.time())
    assert _post(source, payload, secret="wrong").status_code == 401                          # špatný podpis
    assert _post(source, payload, timestamp=now - int(settings.INBOX_REPLAY_WINDOW_SECONDS) - 5).status_code == 401   # přehrání
    assert _post(source, payload, timestamp=now + int(settings.INBOX_REPLAY_WINDOW_SECONDS) + 60).status_code == 401
    assert client.post(f"/api/inbox/{source.id}", content=b"{}").status_code == 401            # bez hlaviček
    unknown = SimpleNamespace(id=str(uuid.uuid4()), secret=source.secret)
    assert _post(unknown, payload).status_code == 401 and _post(SimpleNamespace(id="není-uuid", secret="x"), payload).status_code == 401
    big = b"x" * (settings.INBOX_MAX_BODY_BYTES + 1)
    assert _post(source, {}, body=big).status_code == 413
    assert _post(source, {}, body=b"neni json").status_code == 400 and _post(source, {"type": "X"}).status_code == 400
    assert _rows(db, source) == []                                             # nic z toho se neuložilo
    counted = _rejections(db, source.id)
    assert counted == {"BAD_SIGNATURE": 1, "OUTSIDE_WINDOW": 2, "MALFORMED_HEADERS": 1, "BAD_PAYLOAD": 2}
    assert _rejections(db, "unknown")["UNKNOWN_SOURCE"] >= 2 and _rejections(db, "unknown")["TOO_LARGE"] >= 1
    # Connection bez tajemství nebo vypnutá nepřijme nic.
    source.connection.credential_ref = None
    db.commit()
    assert _post(source, payload).status_code == 401 and _rejections(db, source.id)["NO_SECRET"] == 1


def test_duplicate_event_is_acknowledged_and_never_processed_twice(db, source, _no_broker):
    payload = _event(source, 5)
    assert _post(source, payload).status_code == 202
    again = _post(source, payload)
    assert again.status_code == 200 and again.json()["status"] == "duplicate"
    row, = _rows(db, source)
    assert _no_broker == [str(row.id)]                                         # druhé doručení nic nezveřejnilo
    assert inbox_service.process_event(db, row.id) in ("IGNORED", "PROCESSED")
    assert inbox_service.process_event(db, row.id) == "SKIPPED"                # a zpracování proběhne jen jednou
    assert _post(source, payload).status_code == 200 and len(_rows(db, source)) == 1


# ================================================================================== POŘADÍ A SWEEP

def _accepted_operation(db, source) -> HardwareOperation:
    """Otevřená SET_DISPLAY operace, která čeká na potvrzení (zařízení obsah přijalo, ale ještě ho nevykreslilo)."""
    _sim().set_confirm_delay(source.world.hw, 600, connection_id=source.world.cid)
    assert _update(db, source.world).status == JobStatus.SUCCESS
    operation = (db.query(HardwareOperation).filter(HardwareOperation.device_id == source.world.device.id)
                 .order_by(HardwareOperation.created_at.desc()).first())
    assert operation.status == "ACCEPTED"
    return operation


def test_out_of_order_event_is_stored_as_stale_and_not_applied(db, source):
    operation = _accepted_operation(db, source)
    newer, older = _event(source, 20, content_fingerprint=operation.desired_fingerprint), _event(source, 10)
    assert _post(source, newer).status_code == 202 and _post(source, older).status_code == 202     # starší dorazila později
    first, second = sorted(_rows(db, source), key=lambda row: -row.sequence)
    assert inbox_service.process_event(db, first.id) == "PROCESSED"
    assert inbox_service.process_event(db, second.id) == "STALE"
    db.refresh(second)
    assert (second.status, second.result, second.processed_at is not None) == ("STALE", "OLDER_THAN_APPLIED", True)
    same = _event(source, 20)                                                  # stejné pořadové číslo = také ne novější
    _post(source, same)
    assert inbox_service.process_event(db, _rows(db, source)[-1].id) == "STALE"


def test_broker_outage_loses_nothing_the_sweep_processes_stored_events(db, source, monkeypatch):
    def broker_down(_event_id):
        raise ConnectionError("broker je dole")

    monkeypatch.setattr(worker, "enqueue_inbox_event", broker_down)
    assert _post(source, _event(source, 1)).status_code == 202                 # uloženo i bez brokeru
    assert _post(source, _event(source, 2)).status_code == 202
    assert [row.status for row in _rows(db, source)] == ["RECEIVED", "RECEIVED"]
    assert inbox_service.sweep(db)["candidates"] == 0                          # čerstvé řádky nechává workeru (lhůta)
    result = inbox_service.sweep(db, grace_seconds=0)
    assert result["candidates"] == 2 and result["errors"] == 0
    assert all(row.status != "RECEIVED" and row.processed_at is not None for row in _rows(db, source))
    assert inbox_service.sweep(db, grace_seconds=0)["candidates"] == 0


def test_failing_event_is_retried_and_ends_failed_after_the_limit(db, source, monkeypatch):
    _post(source, _event(source, 1))
    row, = _rows(db, source)

    def boom(*_args, **_kwargs):
        raise RuntimeError("chyba zpracování")

    monkeypatch.setattr(inbox_service, "_apply", boom)
    monkeypatch.setattr(settings, "INBOX_MAX_ATTEMPTS", 2)
    assert inbox_service.process_event(db, row.id) == "RETRY"
    db.refresh(row)
    assert (row.status, row.attempts) == ("RECEIVED", 1) and row.next_attempt_at is not None and "chyba" in row.error
    assert inbox_service.sweep(db, grace_seconds=0)["candidates"] == 0         # další pokus až po odstupu
    assert inbox_service.process_event(db, row.id) == "FAILED"
    db.refresh(row)
    assert (row.status, row.result) == ("FAILED", "MAX_ATTEMPTS")


# ======================================================================= CALLBACK NEPOTVRZUJE NAPŘÍMO

def test_callback_for_a_readback_provider_only_schedules_verification(db, source):
    operation = _accepted_operation(db, source)
    device = source.world.device
    before = (device.confirmed_fingerprint, device.confirmation_level, device.display_sync_state)
    assert before[2] == "UNCONFIRMED"
    _post(source, _event(source, 1, outcome="CONFIRMED", confirmation_level="DISPLAY_CONFIRMED",
                         content_fingerprint=operation.desired_fingerprint))
    row, = _rows(db, source)
    assert inbox_service.process_event(db, row.id) == "PROCESSED"
    db.refresh(row)
    db.refresh(device)
    db.refresh(operation)
    assert row.result == "VERIFY_SCHEDULED"
    # Tvrzení callbacku "DISPLAY_CONFIRMED" nic nepotvrdilo: stav displeje se nezměnil, jen se uspíšilo ověření.
    assert (device.confirmed_fingerprint, device.confirmation_level, device.display_sync_state) == before
    assert operation.status == "ACCEPTED" and operation.next_attempt_at <= datetime.now(timezone.utc)
    # Callback pro jiný obsah / cizí zařízení se neaplikuje.
    _post(source, _event(source, 2, content_fingerprint="0" * 64))
    _post(source, {**_event(source, 3), "hardware_id": "NEEXISTUJE"})
    results = [inbox_service.process_event(db, item.id) for item in _rows(db, source)[1:]]
    assert results == ["IGNORED", "IGNORED"]
    assert {item.result for item in _rows(db, source)[1:]} == {"CONTENT_NOT_CURRENT", "DEVICE_UNKNOWN"}


class _CallbackAdapter(_AckOnlyAdapter):
    """Provider bez readbacku s asynchronním potvrzením: odeslání jen PŘIJME, výsledek přijde callbackem.
    Deklaruje nejvýš DEVICE_ACKNOWLEDGED."""

    def submit(self, context, requests):
        return [SubmitOutcome(r.request_id, OutcomeClass.ACCEPTED, confirmation_level=ConfirmationLevel.PROVIDER_ACCEPTED)
                for r in requests]

    def query(self, context, targets, *, fresh=True):
        return [QueryResult(target=t, outcome_class=OutcomeClass.CONFIRMED, known=True, reachable=True, device_status="ONLINE")
                for t in targets]


@pytest.fixture()
def callback_adapter():
    register_adapter("ack_only", _CallbackAdapter())
    yield
    v1_registry._ADAPTERS.pop("ack_only")


@pytest.mark.parametrize("required, state, level", [
    ("DEVICE_ACKNOWLEDGED", "IN_SYNC", "DEVICE_ACKNOWLEDGED"),     # stačí úroveň, kterou provider deklaruje
    (None, "UNCONFIRMED", "NONE"),                                 # výchozí DISPLAY_CONFIRMED: callback ji nikdy nedosáhne
])
def test_callback_never_raises_confirmation_above_the_provider_level(db, tenant, store, callback_adapter, required, state, level):
    ack = _ack_world(db, tenant, store, required)
    ack.connection.credential_ref = f"dev:ack-{uuid.uuid4().hex[:8]}"
    db.commit()
    assert _update(db, ack).status == JobStatus.SUCCESS and ack.device.display_sync_state == "UNCONFIRMED"
    operation = db.query(HardwareOperation).filter(HardwareOperation.device_id == ack.device.id).one()
    assert operation.status == "ACCEPTED"
    secret = get_secret_resolver().resolve(ack.connection.credential_ref, tenant_id=tenant.id).reveal()
    source = SimpleNamespace(id=str(ack.connection.id), secret=secret)
    payload = simulator_callbacks.build_event(ack.device.hardware_id, sequence=1, outcome="CONFIRMED",
                                              confirmation_level="DISPLAY_CONFIRMED")          # tvrdí víc, než provider umí
    assert _post(source, payload).status_code == 202
    row = db.query(CallbackInboxEvent).filter(CallbackInboxEvent.source == source.id).one()
    assert inbox_service.process_event(db, row.id) == "PROCESSED"
    db.refresh(ack.device)
    db.refresh(operation)
    assert (ack.device.display_sync_state, ack.device.confirmation_level) == (state, level)
    assert ack.device.confirmation_level != "DISPLAY_CONFIRMED" and operation.reached_confirmation_level == "DEVICE_ACKNOWLEDGED"
    assert operation.status == ("CONFIRMED" if state == "IN_SYNC" else "ACCEPTED")
    if state == "IN_SYNC":
        assert ack.device.confirmed_fingerprint == ack.device.desired_fingerprint and ack.device.actual_price == 7.0
    else:
        assert ack.device.confirmed_fingerprint is None


# ============================================================================ SIMULÁTOR S FAULT INJECTION

def test_simulator_plans_faults_deterministically():
    events = [simulator_callbacks.build_event("HW", sequence=index) for index in (1, 2, 3)]
    order = lambda fault, **kw: [d.payload["sequence"] for d in simulator_callbacks.plan(events, fault, **kw)]  # noqa: E731
    assert order("none") == [1, 2, 3] and order("duplicate") == [1, 1, 2, 2, 3, 3] and order("reorder") == [3, 2, 1]
    assert all(d.bad_signature for d in simulator_callbacks.plan(events, "bad_signature"))
    assert {d.age_seconds for d in simulator_callbacks.plan(events, "delay", delay_seconds=42)} == {42}
    with pytest.raises(ValueError):
        simulator_callbacks.plan(events, "jine")
    headers, body = simulator_callbacks.signed_request("s3cret", simulator_callbacks.Delivery(events[0]), now=1000.0)
    assert headers["x-inbox-signature"] == inbox_service.sign("s3cret", 1000, body) and headers["x-inbox-timestamp"] == "1000"
    tampered, same_body = simulator_callbacks.signed_request("s3cret", simulator_callbacks.Delivery(events[0], bad_signature=True), now=1000.0)
    assert same_body == body and tampered["x-inbox-signature"] != headers["x-inbox-signature"]


def test_simulator_sends_callbacks_with_fault_injection(db, source):
    operation = _accepted_operation(db, source)
    headers = _auth(_user(db, source.world.tenant, RoleName.TENANT_ADMIN))
    path = f"/api/esl/{source.world.device.id}/simulate-callback"

    def send(**params) -> list[dict]:
        response = client.post(path, headers=headers, params=params)
        assert response.status_code == 200, response.text
        return response.json()["deliveries"]

    duplicate = send(fault="duplicate")                                        # duplicita: 202 a pak 200
    assert [(d["http_status"], d["status"]) for d in duplicate] == [(202, "accepted"), (200, "duplicate")]
    assert all(d["http_status"] == 401 for d in send(fault="bad_signature", count=2))          # špatný podpis
    assert all(d["http_status"] == 202 for d in send(fault="delay", delay_seconds=30))          # zpoždění uvnitř okna
    assert all(d["http_status"] == 401 for d in send(fault="delay", delay_seconds=3600))        # zpoždění mimo okno
    reordered = send(fault="reorder", count=3)                                 # přeházené pořadí: novější dorazí první
    assert [d["sequence"] for d in reordered] == sorted((d["sequence"] for d in reordered), reverse=True)
    stored = len(_rows(db, source))
    assert stored == 1 + 1 + 3                                                 # duplicita ani odmítnuté požadavky se neuložily
    result = inbox_service.sweep(db, grace_seconds=0)
    assert result["candidates"] == stored and result.get("stale", 0) == 2      # dvě starší události z přeházené trojice
    statuses = [row.status for row in _rows(db, source)]
    assert statuses.count("STALE") == 2 and "RECEIVED" not in statuses
    db.refresh(operation)
    assert operation.status == "ACCEPTED"                                      # callbacky samy nic nepotvrdily
    # Connection bez tajemství callbacky podepsat neumí.
    source.connection.credential_ref = None
    db.commit()
    assert client.post(path, headers=headers).status_code == 409
