"""
8A-2B-6 — trvalé hardware operace, exekuce mimo transakci a lifecycle provisioningu.

SCHÉMA A DB OBRANA · POLITIKA · TRVALOST (desired + operace před I/O) · LEASE · PÁDY A RECOVERY ·
VÝSLEDKY · OVĚŘENÍ · SLUČOVÁNÍ · JOB KOMPATIBILITA · PROVISIONING · IDENTIFY · VERIFY · DEPROVISION ·
ČTECÍ API + RBAC · TRANSAKČNÍ STRÁŽ · SQL · 8A-2B-6P (méně transakcí, stejná bezpečnost)

Spouštění: `docker compose exec backend python -m pytest tests/test_8a2b6_hardware_operations.py -v`
"""
import ast
import dataclasses
import hashlib
import json
import threading
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import event, text
from sqlalchemy.exc import IntegrityError

from app import worker
from app.adapters.esl import registry as v1_registry
from app.adapters.esl import simulator as simulator_module
from app.adapters.esl.simulator import SimulatorAdapter
from app.db.session import SessionLocal, engine
from app.hardware import compat
from app.hardware import operations as policy
from app.hardware.contracts import (
    AdapterDescriptor, ConfirmationLevel, EncodedPayload, ESLAdapterV2, OperationKind, OutcomeClass,
    ProviderCapabilities, QueryResult, SubmitOutcome, SubmitRequest,
)
from app.hardware.device_lifecycle import DEVICE_LIFECYCLE_STATES
from app.hardware.operations import (
    AttemptKind, FailureClass, HardwareOperationKind, OperationStatus, UnknownOutcomePolicy, decide_after_submit,
    idempotency_key, policy_for, verify_undetermined,
)
from app.hardware.registry import get_adapter_v2, register_adapter
from app.main import app
from app.models.audit import AuditLog
from app.models.auth import RoleName
from app.models.esl import ESLAssignment, ESLDevice, ESLRender, ESLStatus, ESLUpdateJob, ESLUpdateJobItem, JobStatus
from app.models.hardware import ESLProviderConnection
from app.models.hardware_operation import HardwareOperation, HardwareOperationAttempt
from app.models.product import Product
from app.models.store import Store
from app.models.tenant import Tenant
from app.services import hardware_operation_service as hw_ops
from app.services.device_lifecycle_service import (
    DeviceLifecycleError, begin_provisioning, request_deprovision, retry_provisioning,
)
from app.services.esl_update_service import (
    create_update_job, lock_item_for_processing, prepare_display_update, process_job_item, process_update_job,
    recover_hardware_operations, recover_stale_retrying_items, run_operation_and_settle,
)
from dispatch_isolation import clean_dispatch_world
from test_8a2b5_display_state import _poll, _update, world  # noqa: F401 — sdílená fixtura a pomocníci
from test_process_job_item_effective_pricing import _device as _business_device
from test_process_job_item_effective_pricing import _product
from test_recovery_2 import _auth, _user

client = TestClient(app, raise_server_exceptions=False)
_APP = Path(__file__).resolve().parents[1] / "app"
DISPLAY, DEVICE_ACK = ConfirmationLevel.DISPLAY_CONFIRMED, ConfirmationLevel.DEVICE_ACKNOWLEDGED


def _sim():
    return get_adapter_v2("simulator")


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _sql(db, statement: str, **params) -> None:
    db.execute(text(statement), params)
    db.commit()


def _op(db, operation_id) -> HardwareOperation:
    return db.query(HardwareOperation).filter(HardwareOperation.id == operation_id).populate_existing().one()


def _ops(db, device_id, kind: str | None = None) -> list[HardwareOperation]:
    query = db.query(HardwareOperation).filter(HardwareOperation.device_id == device_id).populate_existing()
    if kind is not None:
        query = query.filter(HardwareOperation.kind == kind)
    return query.order_by(HardwareOperation.created_at, HardwareOperation.id).all()


def _attempts(db, operation_id) -> list[HardwareOperationAttempt]:
    return (db.query(HardwareOperationAttempt).filter(HardwareOperationAttempt.operation_id == operation_id)
            .populate_existing().order_by(HardwareOperationAttempt.attempt_number).all())


def _trail(db, operation_id) -> list[tuple]:
    return [(a.attempt_kind, a.outcome_class) for a in _attempts(db, operation_id)]


def _expire_lease(db, operation_id) -> None:
    _sql(db, "UPDATE hardware_operations SET lease_expires_at = now() - interval '1 second' WHERE id = :id", id=operation_id)


def _make_due(db, operation_id) -> None:
    """Simulace "termín dalšího pokusu uplynul". 8A-2B-7: RATE_LIMITED drží do `retry_after` i celého
    providera (hardware_circuits.throttled_until) — uplynutí času se proto týká i jeho."""
    _sql(db, "UPDATE hardware_operations SET next_attempt_at = now() - interval '1 second' WHERE id = :id", id=operation_id)
    _sql(db, "UPDATE hardware_circuits SET throttled_until = now() - interval '1 second' "
             "WHERE throttled_until > now() AND provider_connection_id = "
             "(SELECT provider_connection_id FROM hardware_operations WHERE id = :id)", id=operation_id)


def _prepare(db, world, reason="TEST"):
    """Jen TRANSAKCE A (desired + operace + odkaz z položky), bez fyzického provedení."""
    job = create_update_job(db, tenant_id=world.tenant.id, device_ids=[world.device.id], requested_by=None, reason=reason)
    item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).one()
    operation_id = prepare_display_update(db, job, item)
    return item, operation_id


def _wake(db, item) -> ESLUpdateJobItem:
    """Doručení naplánovaného retry položky (probuzení její operace) — bez čekání na countdown."""
    worker.process_esl_update_job_item_task(str(item.job_id), str(item.id))
    db.refresh(item)
    return item


def _set_price(db, world, price: str) -> None:
    world.product.base_price = Decimal(price)
    db.commit()


@pytest.fixture(autouse=True)
def _quiesce_operations():
    """Každý test začíná (a končí) v čistém světě dispatcheru: bez cizích otevřených operací, circuitů, kurzorů,
    OFFLINE gateway a prodejen mimo LIVE. Recovery testy tvrdí přesné počty z GLOBÁLNÍHO ticku (`recover_hardware_operations`)
    — bez toho závisí na pořadí běhu (throttled circuit z test_8a2b3 -> dispatched 0; dispatch_isolation.py)."""
    clean_dispatch_world()
    yield
    clean_dispatch_world()


class _IOLog:
    """Záznam fyzického I/O simulátoru + počet DB transakcí otevřených VOLAJÍCÍM VLÁKNEM v okamžiku volání."""

    def __init__(self):
        self.calls: list[tuple] = []          # ("submit", "DISPLAY_UPDATE") / ("query", None)
        self.requests: list[SubmitRequest] = []
        self.open_transactions: list[int] = []
        self.hooks: list = []                 # fn(operation, request|target) — běží "během" I/O

    def kinds(self) -> list[str]:
        return [name for name, _kind in self.calls]

    @property
    def submits(self) -> list[tuple]:
        return [call for call in self.calls if call[0] == "submit"]

    def clean(self) -> bool:
        return bool(self.open_transactions) and not any(self.open_transactions)


@pytest.fixture()
def io(monkeypatch):
    """
    ZNOVUPOUŽITELNÁ TRANSAKČNÍ STRÁŽ. Sleduje na úrovni enginu, která DBAPI spojení mají otevřenou
    transakci a které vlákno ji otevřelo, a u každého volání adaptéru simulátoru si zapíše, kolik jich
    v tu chvíli držel volající. `io.clean()` = adaptér nebyl nikdy zavolán při otevřené transakci.
    Nezávislá na `PreparedIO` (ta hlídá jen svou session) — zachytí i cizí session téhož vlákna.
    """
    log, owners, lock = _IOLog(), {}, threading.Lock()

    def _key(connection):
        return id(connection.connection.dbapi_connection)

    def _begin(connection):
        with lock:
            owners[_key(connection)] = threading.get_ident()

    def _end(connection):
        with lock:
            owners.pop(_key(connection), None)

    def _checkin(dbapi_connection, _record):
        with lock:
            owners.pop(id(dbapi_connection), None)

    def _note(operation, kind, payload):
        with lock:
            held = sum(1 for thread in owners.values() if thread == threading.get_ident())
        log.calls.append((operation, kind))
        log.open_transactions.append(held)
        for hook in list(log.hooks):
            hook(operation, payload)

    real_submit, real_query = SimulatorAdapter.submit, SimulatorAdapter.query
    real_query_gateway = SimulatorAdapter.query_gateway
    inside_gateway = threading.local()

    def submit(self, context, requests):
        for request in requests:
            log.requests.append(request)
            _note("submit", request.kind.value, request)
        return real_submit(self, context, requests)

    def query(self, context, targets, *, fresh=True):
        if not getattr(inside_gateway, "active", False):
            for target in targets:
                _note("query", None, target)
        return real_query(self, context, targets, fresh=fresh)

    def query_gateway(self, context, gateway_id, targets, *, fresh=True):
        # 8A-SCALE-1G: hromadné čtení gateway = čtení každého targetu (zapíše se jednou, i když simulátor uvnitř
        # některé zařízení přečte cestou query()).
        for target in targets:
            _note("query", None, target)
        inside_gateway.active = True
        try:
            return real_query_gateway(self, context, gateway_id, targets, fresh=fresh)
        finally:
            inside_gateway.active = False

    event.listen(engine, "begin", _begin)
    event.listen(engine, "commit", _end)
    event.listen(engine, "rollback", _end)
    event.listen(engine, "checkin", _checkin)
    monkeypatch.setattr(SimulatorAdapter, "submit", submit)
    monkeypatch.setattr(SimulatorAdapter, "query", query)
    monkeypatch.setattr(SimulatorAdapter, "query_gateway", query_gateway)
    yield log
    event.remove(engine, "begin", _begin)
    event.remove(engine, "commit", _end)
    event.remove(engine, "rollback", _end)
    event.remove(engine, "checkin", _checkin)


@pytest.fixture()
def admin(db, tenant):
    user = _user(db, tenant, RoleName.TENANT_ADMIN)
    return SimpleNamespace(user=user, headers=_auth(user))


# ======================================================================== SCHÉMA A DB OBRANA

def test_vocabularies_are_the_approved_ones():
    assert policy.HARDWARE_OPERATION_KINDS == (
        "SET_DISPLAY", "PROVISION", "DEPROVISION", "IDENTIFY", "FLASH_LED", "FIRMWARE_UPDATE", "CONFIGURE", "RESET", "VERIFY")
    assert policy.OPERATION_STATUSES == (
        "QUEUED", "DISPATCHING", "SUBMITTED", "ACCEPTED", "CONFIRMED", "WAITING_CONNECTIVITY", "RETRY_WAIT",
        "VERIFY_REQUIRED", "FAILED", "CANCELLED", "SUPERSEDED", "EXPIRED")
    assert policy.TERMINAL_STATUSES == ("CONFIRMED", "FAILED", "CANCELLED", "SUPERSEDED", "EXPIRED")
    assert set(policy.OPEN_STATUSES) == set(policy.OPERATION_STATUSES) - set(policy.TERMINAL_STATUSES)
    assert policy.STATE_KINDS == ("SET_DISPLAY", "CONFIGURE")
    assert DEVICE_LIFECYCLE_STATES == (
        "REGISTERED", "PROVISIONING", "ACTIVE", "PROVISIONING_FAILED", "SUSPENDED", "DEPROVISIONING", "RETIRED")
    assert set(policy.KIND_POLICIES) == set(HardwareOperationKind)  # každý druh má výslovnou politiku


def test_new_enumerations_are_varchar_with_checks_not_native_enums(db):
    types = {row.column_name: row.data_type for row in db.execute(text(
        "SELECT column_name, data_type FROM information_schema.columns WHERE table_name = 'hardware_operations' "
        "AND column_name IN ('kind', 'status', 'semantics_class', 'failure_class')"))}
    assert set(types.values()) == {"character varying"} and len(types) == 4
    lifecycle = db.execute(text("SELECT data_type FROM information_schema.columns WHERE table_name = 'esl_devices' "
                                "AND column_name = 'lifecycle_status'")).scalar()
    assert lifecycle == "character varying"


def _raw_operation(device, **overrides) -> HardwareOperation:
    operation_id = uuid.uuid4()
    values = dict(
        id=operation_id, tenant_id=device.tenant_id, store_id=device.store_id,
        provider_connection_id=device.provider_connection_id, gateway_id=device.gateway_id, device_id=device.id,
        kind="IDENTIFY", semantics_class="COMMAND", status="QUEUED", idempotency_key=idempotency_key(operation_id, 1),
    )
    return HardwareOperation(**{**values, **overrides})


def _rejected(db, row) -> bool:
    db.add(row)
    try:
        db.commit()
        return False
    except IntegrityError:
        db.rollback()
        return True


def test_database_allows_one_open_set_display_per_device(db, world):
    device = world.device
    target = dict(kind="SET_DISPLAY", semantics_class="STATE", desired_version=1, desired_fingerprint="a" * 64)
    assert not _rejected(db, _raw_operation(device, **target))
    for status in ("QUEUED", "DISPATCHING", "SUBMITTED", "ACCEPTED", "RETRY_WAIT", "VERIFY_REQUIRED", "WAITING_CONNECTIVITY"):
        assert _rejected(db, _raw_operation(device, status=status, **target)), status
    # Terminální historie a příkazy vedle otevřené operace smí existovat libovolně.
    assert not _rejected(db, _raw_operation(device, status="FAILED", finished_at=_now(), **target))
    assert not _rejected(db, _raw_operation(device))
    assert not _rejected(db, _raw_operation(device))


def test_concurrent_creation_of_open_set_display_is_serialized_by_the_database(db, world):
    """Dva workery bez zámku zařízení: druhý INSERT počká na první a po jeho commitu selže na unikátnosti."""
    device = world.device
    target = dict(kind="SET_DISPLAY", semantics_class="STATE", desired_version=1, desired_fingerprint="b" * 64)
    db.add(_raw_operation(device, **target))
    db.flush()  # první worker drží nezacommitnutý řádek
    outcome = {}

    def second_worker():
        with SessionLocal() as other:
            other.add(_raw_operation(other.get(ESLDevice, device.id), **target))
            try:
                other.commit()
                outcome["result"] = "inserted"
            except IntegrityError:
                other.rollback()
                outcome["result"] = "rejected"

    thread = threading.Thread(target=second_worker)
    thread.start()
    thread.join(timeout=0.5)
    assert thread.is_alive()  # čeká na první transakci
    db.commit()
    thread.join(timeout=10)
    assert outcome == {"result": "rejected"}
    assert len([op for op in _ops(db, device.id, "SET_DISPLAY") if op.status == "QUEUED"]) == 1


def test_database_rejects_cross_tenant_and_cross_store_targets(db, world, tenant, store):
    device = world.device
    other_tenant = Tenant(name="Jiný tenant", slug=f"other-{uuid.uuid4().hex[:8]}")
    db.add(other_tenant)
    db.commit()
    other_store = Store(tenant_id=tenant.id, name="Druhá prodejna", city="Praha")
    foreign_store = Store(tenant_id=other_tenant.id, name="Cizí prodejna", city="Brno")
    db.add_all([other_store, foreign_store])
    db.commit()
    foreign_device = _business_device(db, other_tenant, store=foreign_store)

    assert _rejected(db, _raw_operation(device, tenant_id=other_tenant.id, store_id=None, gateway_id=None,
                                        provider_connection_id=None))                      # zařízení jiného tenantu
    assert _rejected(db, _raw_operation(device, provider_connection_id=foreign_device.provider_connection_id))
    assert _rejected(db, _raw_operation(device, gateway_id=foreign_device.gateway_id))      # gateway jiného tenantu
    assert _rejected(db, _raw_operation(device, store_id=other_store.id))                   # gateway není z této prodejny
    assert _rejected(db, _raw_operation(device, store_id=foreign_store.id, gateway_id=None))  # prodejna jiného tenantu
    assert _rejected(db, _raw_operation(device, store_id=None))                             # gateway bez prodejny
    assert not _rejected(db, _raw_operation(device))


@pytest.mark.parametrize("overrides", [
    {"kind": "TELEPORT"},
    {"status": "DONE"},
    {"semantics_class": "STATE"},                                   # IDENTIFY není STATE
    {"kind": "SET_DISPLAY", "semantics_class": "COMMAND", "desired_version": 1, "desired_fingerprint": "c" * 64},
    {"kind": "SET_DISPLAY", "semantics_class": "STATE"},            # SET_DISPLAY bez cíle
    {"failure_class": "MYSTERY"},
    {"reached_confirmation_level": "MAYBE"},
    {"status": "FAILED"},                                           # terminální bez finished_at
    {"finished_at": datetime(2026, 10, 5, tzinfo=timezone.utc)},    # finished_at u otevřené
    {"lease_token": uuid.uuid4()},                                  # lease bez expirace
    {"lease_expires_at": datetime(2026, 10, 5, tzinfo=timezone.utc)},
    {"attempt_count": -1},
    {"max_attempts": 0},
    {"generation": 0},
])
def test_database_rejects_invalid_operation_rows(db, world, overrides):
    assert _rejected(db, _raw_operation(world.device, **overrides))


def test_attempt_numbers_are_unique_and_attempts_are_tenant_bound(db, world, tenant):
    operation = _raw_operation(world.device)
    assert not _rejected(db, operation)

    def attempt(**overrides):
        values = dict(id=uuid.uuid4(), tenant_id=tenant.id, operation_id=operation.id, attempt_number=1,
                      attempt_kind="SUBMIT", lease_token=uuid.uuid4(), started_at=_now(), generation=1)
        return HardwareOperationAttempt(**{**values, **overrides})

    assert not _rejected(db, attempt())
    assert _rejected(db, attempt())                                   # stejné číslo pokusu
    assert _rejected(db, attempt(attempt_number=0))
    assert _rejected(db, attempt(attempt_number=2, attempt_kind="PING"))
    assert _rejected(db, attempt(attempt_number=2, outcome_class="FINE"))
    other_tenant = Tenant(name="Jiný", slug=f"att-{uuid.uuid4().hex[:8]}")
    db.add(other_tenant)
    db.commit()
    assert _rejected(db, attempt(attempt_number=2, tenant_id=other_tenant.id))  # pokus jiného tenantu než operace
    assert not _rejected(db, attempt(attempt_number=2, attempt_kind="QUERY"))


def test_device_lifecycle_is_persisted_and_checked(db, world):
    device = world.device
    assert device.lifecycle_status == "ACTIVE"  # výchozí pro zařízení založená mimo registraci
    raw = db.execute(text("SELECT column_default, is_nullable FROM information_schema.columns "
                          "WHERE table_name = 'esl_devices' AND column_name = 'lifecycle_status'")).one()
    assert "ACTIVE" in raw.column_default and raw.is_nullable == "NO"
    for statement in (
        "UPDATE esl_devices SET lifecycle_status = 'BROKEN' WHERE id = :id",
        "UPDATE esl_devices SET lifecycle_status = 'RETIRED' WHERE id = :id",              # RETIRED bez retired_at
        "UPDATE esl_devices SET retired_at = now() WHERE id = :id",                         # retired_at bez RETIRED
    ):
        with pytest.raises(IntegrityError):
            db.execute(text(statement), {"id": device.id})
        db.rollback()
    _sql(db, "UPDATE esl_devices SET lifecycle_status = 'RETIRED', retired_at = now() WHERE id = :id", id=device.id)


def test_job_item_link_is_nullable_and_tenant_safe(db, world, tenant):
    item, operation_id = _prepare(db, world)
    assert item.hardware_operation_id == operation_id
    other_tenant = Tenant(name="Jiný", slug=f"lnk-{uuid.uuid4().hex[:8]}")
    db.add(other_tenant)
    db.commit()
    foreign_device = _business_device(db, other_tenant, product=_product(db, other_tenant))
    foreign_job = create_update_job(db, tenant_id=other_tenant.id, device_ids=[foreign_device.id], requested_by=None)
    foreign_item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == foreign_job.id).one()
    assert foreign_item.hardware_operation_id is None
    with pytest.raises(IntegrityError):  # položka tenantu B nesmí odkazovat operaci tenantu A
        _sql(db, "UPDATE esl_update_job_items SET hardware_operation_id = :op WHERE id = :id", op=operation_id, id=foreign_item.id)
    db.rollback()


# ================================================================================== POLITIKA

def _outcome(outcome_class, level=ConfirmationLevel.NONE, **kwargs):
    error = None if outcome_class in (OutcomeClass.ACCEPTED, OutcomeClass.CONFIRMED) else kwargs.pop("error_code", "E")
    return SubmitOutcome("r", outcome_class, confirmation_level=level, error_code=error, **kwargs)


_SET = policy_for(HardwareOperationKind.SET_DISPLAY)


@pytest.mark.parametrize("outcome, expected_status, expected_failure, retry_permitted", [
    (_outcome(OutcomeClass.ACCEPTED, DEVICE_ACK), "ACCEPTED", None, False),              # přijetí není potvrzení
    (_outcome(OutcomeClass.CONFIRMED, DISPLAY), "CONFIRMED", None, False),
    (_outcome(OutcomeClass.CONFIRMED, DEVICE_ACK), "ACCEPTED", None, False),             # slabší důkaz než požadavek
    (_outcome(OutcomeClass.REJECTED_PERMANENT), "FAILED", "DEVICE_REJECTED", False),
    (_outcome(OutcomeClass.REJECTED_PERMANENT, error_code="NOT_SUPPORTED"), "FAILED", "NOT_SUPPORTED", False),
    (_outcome(OutcomeClass.REJECTED_TRANSIENT), "RETRY_WAIT", "TRANSIENT_FAILURE", True),
    (_outcome(OutcomeClass.UNREACHABLE), "RETRY_WAIT", "UNREACHABLE", True),
    (_outcome(OutcomeClass.RATE_LIMITED, retry_after=42.0), "RETRY_WAIT", "RATE_LIMITED", True),
    (_outcome(OutcomeClass.AUTH_FAILED), "FAILED", "AUTH_FAILED", False),
    (_outcome(OutcomeClass.UNKNOWN_OUTCOME), "VERIFY_REQUIRED", "UNKNOWN_OUTCOME", False),
])
def test_outcome_policy_matrix(outcome, expected_status, expected_failure, retry_permitted):
    transition = decide_after_submit(_SET, outcome, required=DISPLAY, attempt_count=1, max_attempts=3)
    assert transition.status.value == expected_status
    assert (transition.failure_class.value if transition.failure_class else None) == expected_failure
    assert (transition.status is OperationStatus.RETRY_WAIT) is retry_permitted
    # Vyčerpaný rozpočet: opakovatelné výsledky končí FAILED se STEJNÝM důvodem; ostatní se nemění.
    exhausted = decide_after_submit(_SET, outcome, required=DISPLAY, attempt_count=3, max_attempts=3)
    assert exhausted.status.value == ("FAILED" if retry_permitted else expected_status)
    assert (exhausted.failure_class.value if exhausted.failure_class else None) == expected_failure


def test_rate_limit_retry_after_takes_precedence_and_is_bounded():
    def delay(retry_after):
        return decide_after_submit(_SET, _outcome(OutcomeClass.RATE_LIMITED, retry_after=retry_after), required=DISPLAY,
                                   attempt_count=1, max_attempts=3).delay_seconds

    assert delay(42.0) == 42.0 and delay(0.0) == 0.0
    assert delay(None) == policy.retry_backoff_seconds(1) == 5
    assert delay(10 ** 9) == policy.MAX_RETRY_AFTER_SECONDS
    assert [policy.retry_backoff_seconds(n) for n in (0, 1, 2, 3)] == [5, 5, 10, 15]


def test_unknown_outcome_policy_is_one_explicit_table_per_kind():
    expected = {
        "SET_DISPLAY": UnknownOutcomePolicy.VERIFY_FIRST, "CONFIGURE": UnknownOutcomePolicy.VERIFY_FIRST,
        "PROVISION": UnknownOutcomePolicy.VERIFY_FIRST, "DEPROVISION": UnknownOutcomePolicy.VERIFY_FIRST,
        "IDENTIFY": UnknownOutcomePolicy.SAFE_REPEAT, "FLASH_LED": UnknownOutcomePolicy.SAFE_REPEAT,
        "VERIFY": UnknownOutcomePolicy.SAFE_REPEAT,
        "FIRMWARE_UPDATE": UnknownOutcomePolicy.NO_REPEAT, "RESET": UnknownOutcomePolicy.NO_REPEAT,
    }
    assert {kind.value: p.unknown_outcome for kind, p in policy.KIND_POLICIES.items()} == expected
    unknown = _outcome(OutcomeClass.UNKNOWN_OUTCOME)
    by_kind = {kind.value: decide_after_submit(p, unknown, required=DEVICE_ACK, attempt_count=1, max_attempts=3).status.value
               for kind, p in policy.KIND_POLICIES.items()}
    assert by_kind["PROVISION"] == by_kind["DEPROVISION"] == by_kind["SET_DISPLAY"] == "VERIFY_REQUIRED"
    assert by_kind["IDENTIFY"] == "RETRY_WAIT"             # bliknutí navíc je neškodné
    assert by_kind["FIRMWARE_UPDATE"] == by_kind["RESET"] == "FAILED"  # nic se samo neopakuje


def test_verification_is_bounded():
    for count in range(1, policy.MAX_VERIFY_ATTEMPTS):
        assert verify_undetermined(OperationStatus.VERIFY_REQUIRED, verify_count=count).status is OperationStatus.VERIFY_REQUIRED
    exhausted = verify_undetermined(OperationStatus.VERIFY_REQUIRED, verify_count=policy.MAX_VERIFY_ATTEMPTS)
    assert (exhausted.status, exhausted.failure_class, exhausted.failure_code) == (
        OperationStatus.FAILED, FailureClass.UNKNOWN_OUTCOME, "VERIFY_EXHAUSTED")
    parked = verify_undetermined(OperationStatus.ACCEPTED, verify_count=policy.MAX_VERIFY_ATTEMPTS)
    assert parked.status is OperationStatus.ACCEPTED and parked.delay_seconds is None  # dál už jen pasivní potvrzení


def test_idempotency_key_is_stable_per_generation():
    operation_id = uuid.uuid4()
    assert idempotency_key(operation_id, 1) == idempotency_key(operation_id, 1) == f"{operation_id.hex}:1"
    assert idempotency_key(operation_id, 2) != idempotency_key(operation_id, 1)
    assert idempotency_key(uuid.uuid4(), 1) != idempotency_key(operation_id, 1)


# ==================================================================================== TRVALOST

def test_set_display_runs_as_one_durable_operation(db, world, io):
    item = _update(db, world)
    device, operation = world.device, _op(db, item.hardware_operation_id)

    assert (item.status, item.attempts, item.render_id) == (JobStatus.SUCCESS, 1, operation.render_id)
    assert (operation.kind, operation.semantics_class, operation.status) == ("SET_DISPLAY", "STATE", "CONFIRMED")
    assert (operation.desired_version, operation.desired_fingerprint) == (1, device.desired_fingerprint)
    assert (operation.attempt_count, operation.verify_count, operation.generation) == (1, 1, 1)
    assert operation.lease_token is None and operation.next_attempt_at is None
    assert operation.submitted_at and operation.accepted_at and operation.confirmed_at and operation.finished_at
    assert operation.reached_confirmation_level == operation.required_confirmation_level == "DISPLAY_CONFIRMED"
    assert (operation.tenant_id, operation.store_id, operation.gateway_id, operation.provider_connection_id) == (
        device.tenant_id, device.store_id, device.gateway_id, device.provider_connection_id)

    submit, query = _attempts(db, operation.id)
    assert (submit.attempt_number, submit.attempt_kind, submit.outcome_class) == (1, "SUBMIT", "ACCEPTED")
    assert (query.attempt_number, query.attempt_kind, query.outcome_class) == (2, "QUERY", "CONFIRMED")
    assert submit.started_at <= submit.send_boundary_at <= submit.finished_at and query.send_boundary_at is None
    assert (submit.desired_version, submit.desired_fingerprint, submit.generation) == (1, device.desired_fingerprint, 1)
    assert (submit.adapter_key, submit.provider_connection_id, submit.gateway_id, submit.store_id) == (
        "simulator", device.provider_connection_id, device.gateway_id, device.store_id)
    assert submit.confirmation_level == "DEVICE_ACKNOWLEDGED" and query.confirmation_level == "DISPLAY_CONFIRMED"

    assert io.kinds() == ["submit", "query"] and io.clean()
    request = io.requests[0]
    assert request.idempotency_key == operation.idempotency_key == f"{operation.id.hex}:1"
    assert request.content_fingerprint == operation.desired_fingerprint and request.request_id == submit.id.hex
    assert device.display_sync_state == "IN_SYNC"


def test_desired_state_and_operation_are_committed_before_adapter_io(db, world, io):
    """NF-32 / NF-7: v okamžiku odeslání vidí JINÉ spojení commitnutý desired stav, operaci SUBMITTED
    s hranicí odeslání a položku PROCESSING — a volající nedrží žádnou transakci (tedy ani zámek)."""
    seen = {}

    def during_submit(operation, request):
        if operation != "submit" or seen:
            return
        with SessionLocal() as other:
            device = other.get(ESLDevice, world.device.id)
            op = other.query(HardwareOperation).filter(HardwareOperation.device_id == device.id).one()
            attempt = other.query(HardwareOperationAttempt).filter(HardwareOperationAttempt.operation_id == op.id).one()
            item = other.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.hardware_operation_id == op.id).one()
            # Řádek zařízení jde okamžitě zamknout: executor ho během I/O nedrží.
            other.execute(text("SELECT id FROM esl_devices WHERE id = :id FOR UPDATE NOWAIT"), {"id": device.id})
            seen.update(version=device.desired_version, fingerprint=device.desired_fingerprint,
                        state=device.display_sync_state, status=op.status, target=op.desired_fingerprint,
                        boundary=attempt.send_boundary_at, item=item.status, sent=request.content_fingerprint)
            other.rollback()

    io.hooks.append(during_submit)
    _update(db, world)

    assert seen["version"] == 1 and seen["fingerprint"] == seen["target"] == seen["sent"]
    assert (seen["state"], seen["status"], seen["item"]) == ("PENDING", "SUBMITTED", JobStatus.PROCESSING)
    assert seen["boundary"] is not None and io.clean()


def test_adapter_failure_keeps_desired_state_and_operation(db, world, io):
    _sim().set_online(world.hw, False, connection_id=world.cid)
    item = _update(db, world)
    operation = _op(db, item.hardware_operation_id)
    assert (world.device.desired_version, world.device.desired_fingerprint) == (1, operation.desired_fingerprint)
    assert (operation.status, operation.failure_class, operation.failure_code) == ("RETRY_WAIT", "UNREACHABLE", "DEVICE_OFFLINE")
    assert operation.next_attempt_at is not None and item.status == JobStatus.RETRYING


def test_failed_preparation_means_no_hardware_io(db, world, io, monkeypatch):
    def boom(*_args, **_kwargs):
        raise RuntimeError("commit přípravy selhal")

    monkeypatch.setattr(hw_ops, "upsert_set_display", boom)
    item = _update(db, world)
    assert io.calls == [] and _ops(db, world.device.id) == []
    assert (item.status, item.attempts, item.hardware_operation_id) == (JobStatus.RETRYING, 1, None)


def test_enqueue_failure_leaves_durable_queued_operation_for_recovery(db, world, io, monkeypatch):
    """Matice A + G: operace je commitnutá, Redis/Celery nedostupný -> zůstává QUEUED a najde ji recovery."""
    item, operation_id = _prepare(db, world)

    def redis_down(*_args, **_kwargs):
        raise ConnectionError("Error 111 connecting to redis:6379")

    monkeypatch.setattr(worker, "enqueue_hardware_operation", redis_down)
    assert hw_ops.enqueue_operation(operation_id) is False
    assert _op(db, operation_id).status == "QUEUED" and io.calls == []
    db.refresh(item)
    assert item.status == JobStatus.PROCESSING

    now = _now()
    assert operation_id not in hw_ops.find_recoverable_operation_ids(db, now=now)  # executor má ještě lhůtu
    later = now + timedelta(seconds=policy.ENQUEUE_GRACE_SECONDS + 1)
    assert hw_ops.find_recoverable_operation_ids(db, now=later) == [operation_id]

    monkeypatch.undo()
    result = recover_hardware_operations(db, now=later)
    assert result["operations"] == result["dispatched"] == 1 and result["errors"] == 0
    db.refresh(item)
    job = db.get(ESLUpdateJob, item.job_id)
    assert (_op(db, operation_id).status, item.status, job.status) == ("CONFIRMED", JobStatus.SUCCESS, JobStatus.SUCCESS)


def test_celery_message_carries_only_the_operation_id(db, world, monkeypatch):
    sent = []
    monkeypatch.setattr(worker.execute_hardware_operation_task, "apply_async",
                        lambda **kwargs: sent.append(kwargs))
    _item, operation_id = _prepare(db, world)
    assert hw_ops.enqueue_operation(operation_id) is True
    # 8A-2B-8: ke zprávě přibyla jen transportní volba (ohraničené opakování zveřejnění) — obsah je dál jen ID.
    # 8A-SCALE-1F: + fronta executoru (bez známého adaptéru procesy `hardware_serial`; vlákna jen pro thread-safe adaptér).
    assert sent == [{"args": [str(operation_id)], "countdown": None, "retry": True, "retry_policy": worker._PUBLISH_RETRY,
                     "queue": worker.HARDWARE_SERIAL_QUEUE}]
    assert worker.hardware_queue_for("simulator") == worker.HARDWARE_QUEUE
    assert len(json.dumps(sent[0]["args"])) < 64  # žádné bajty renderu, žádný kontext, žádná tajemství
    assert worker.celery_app.conf.task_routes["app.worker.execute_hardware_operation"] == {"queue": worker.HARDWARE_QUEUE}


# ======================================================================================= LEASE

def test_lease_is_atomic_exclusive_and_token_bound(db, world, io):
    _item, operation_id = _prepare(db, world)
    first = hw_ops.claim_operation(db, operation_id, owner="worker-A")
    assert first is not None and first.action is AttemptKind.SUBMIT
    assert hw_ops.claim_operation(db, operation_id, owner="worker-B") is None
    operation = _op(db, operation_id)
    assert (operation.status, operation.lease_token, operation.lease_owner) == ("DISPATCHING", first.token, "worker-A")
    assert operation.lease_expires_at > _now() and operation.attempt_seq == 1 and operation.attempt_count == 0
    assert [a.lease_token for a in _attempts(db, operation_id)] == [first.token]
    assert io.calls == []  # claim sám žádné I/O nedělá


def test_duplicate_delivery_results_in_one_physical_submit(db, world, io):
    """Matice D: stejný task doručený dvakrát souběžně -> jeden držitel lease, jedno odeslání."""
    item, operation_id = _prepare(db, world)
    barrier, errors = threading.Barrier(2), []

    def deliver():
        try:
            barrier.wait(timeout=10)
            worker.execute_hardware_operation_task(str(operation_id))
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=deliver) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
    assert errors == [] and len(io.submits) == 1 and io.clean()
    db.refresh(item)
    operation = _op(db, operation_id)
    assert (operation.status, operation.attempt_count, item.status) == ("CONFIRMED", 1, JobStatus.SUCCESS)
    assert worker.execute_hardware_operation_task(str(operation_id))["steps"] == 0  # třetí doručení: no-op
    assert len(io.submits) == 1


# ============================================================================ PÁDY A RECOVERY

class _Crash(BaseException):
    """Simulovaný pád procesu (není to Exception — neprojde žádným zachycením v aplikaci)."""


def test_crash_before_send_boundary_is_retried_without_verification(db, world, io):
    """Matice B: lease převzat, DISPATCHING, worker padne PŘED hranicí odeslání."""
    item, operation_id = _prepare(db, world)
    assert hw_ops.claim_operation(db, operation_id) is not None
    assert hw_ops.run_operation(db, operation_id).steps == 0     # platný lease: nikdo jiný se nedostane
    assert operation_id not in hw_ops.find_recoverable_operation_ids(db, now=_now())
    _expire_lease(db, operation_id)
    assert hw_ops.find_recoverable_operation_ids(db, now=_now()) == [operation_id]

    run_operation_and_settle(db, operation_id)
    assert io.kinds() == ["submit", "query"]                     # rovnou odeslání — nebylo co ověřovat
    assert _trail(db, operation_id) == [("SUBMIT", None), ("SUBMIT", "ACCEPTED"), ("QUERY", "CONFIRMED")]
    abandoned = _attempts(db, operation_id)[0]
    # důkaz: nic se neodeslalo; 8A-SCALE-1F: opuštěný pokus se s vypršením převzetí uzavře jako LOST_EXECUTOR
    assert abandoned.send_boundary_at is None and abandoned.outcome_class is None
    assert (abandoned.error_code, abandoned.failure_class) == ("LOST_EXECUTOR", None) and abandoned.finished_at is not None
    db.refresh(item)
    assert (_op(db, operation_id).status, _op(db, operation_id).attempt_count, item.status) == ("CONFIRMED", 1, JobStatus.SUCCESS)


def test_crash_after_send_requires_verification_and_never_resends_blindly(db, world, io, monkeypatch):
    """Matice C: SUBMITTED je commitnuté, adaptér příkaz přijal a aplikoval, worker padne před zápisem výsledku."""
    item, operation_id = _prepare(db, world)
    real_finalize = hw_ops._finalize_submit

    def crash(*_args, **_kwargs):
        raise _Crash()

    monkeypatch.setattr(hw_ops, "_finalize_submit", crash)
    with pytest.raises(_Crash):
        hw_ops.run_operation(db, operation_id)
    db.rollback()
    monkeypatch.setattr(hw_ops, "_finalize_submit", real_finalize)

    operation = _op(db, operation_id)
    assert (operation.status, operation.attempt_count) == ("SUBMITTED", 1) and operation.lease_token is not None
    assert io.kinds() == ["submit"]
    assert hw_ops.run_operation(db, operation_id).steps == 0     # lease drží: žádný souběžný zásah
    _expire_lease(db, operation_id)

    run_operation_and_settle(db, operation_id)
    assert io.kinds() == ["submit", "query"]                     # další fyzický krok byl DOTAZ, ne odeslání
    operation = _op(db, operation_id)
    assert (operation.status, operation.attempt_count, operation.verify_count) == ("CONFIRMED", 1, 1)
    assert _trail(db, operation_id) == [("SUBMIT", None), ("QUERY", "CONFIRMED")]
    assert _attempts(db, operation_id)[0].send_boundary_at is not None  # hranice byla překročena
    db.refresh(item)
    db.refresh(world.device)
    assert item.status == JobStatus.SUCCESS and world.device.display_sync_state == "IN_SYNC"


def test_crash_at_the_boundary_costs_only_an_unnecessary_verification(db, world, io, monkeypatch):
    """SUBMITTED je zapsané, ale bajty proces nikdy neopustily: ověření doloží, že obsah nedorazil,
    a teprve potom se odešle znovu. Zbytečné ověření je přijatelné, slepé odeslání ne."""
    _update(db, world)                 # displej drží starší obsah -> readback má s čím srovnávat
    _set_price(db, world, "24.00")
    _item, operation_id = _prepare(db, world)
    real_submit = SimulatorAdapter.submit

    def dies_before_sending(self, context, requests):
        raise _Crash()

    monkeypatch.setattr(SimulatorAdapter, "submit", dies_before_sending)
    with pytest.raises(_Crash):
        hw_ops.run_operation(db, operation_id)
    db.rollback()
    monkeypatch.setattr(SimulatorAdapter, "submit", real_submit)
    io.calls.clear()
    assert _op(db, operation_id).status == "SUBMITTED"
    _expire_lease(db, operation_id)

    run_operation_and_settle(db, operation_id)
    operation = _op(db, operation_id)
    assert io.kinds() == ["query"] and (operation.status, operation.failure_code) == ("RETRY_WAIT", "NOT_APPLIED")
    _make_due(db, operation_id)
    run_operation_and_settle(db, operation_id)
    assert io.kinds() == ["query", "submit", "query"] and _op(db, operation_id).status == "CONFIRMED"


def test_database_failure_after_hardware_response_is_recovered_by_verification(db, world, io, monkeypatch):
    """Matice F: hardware odpověděl, zápis výsledku selže. Položka zůstává PROCESSING, operace SUBMITTED;
    recovery ověří, nic neduplikuje."""
    real_finalize = hw_ops._finalize_submit

    def database_down(*_args, **_kwargs):
        raise RuntimeError("could not connect to server")

    monkeypatch.setattr(hw_ops, "_finalize_submit", database_down)
    item = _update(db, world)          # process_job_item výjimku executoru nepouští ven
    monkeypatch.setattr(hw_ops, "_finalize_submit", real_finalize)
    operation_id = item.hardware_operation_id
    assert (item.status, _op(db, operation_id).status) == (JobStatus.PROCESSING, "SUBMITTED")

    _expire_lease(db, operation_id)
    assert recover_hardware_operations(db)["dispatched"] == 1
    db.refresh(item)
    assert io.kinds() == ["submit", "query"] and len(io.submits) == 1
    assert (_op(db, operation_id).status, item.status) == ("CONFIRMED", JobStatus.SUCCESS)


def test_stale_worker_result_is_recorded_as_evidence_only(db, world, io):
    """Matice E: workeru A během I/O vyprší lease, operaci převezme B. Pozdní výsledek A operaci nezmění."""
    item, operation_id = _prepare(db, world)
    takeover = {}

    def lease_expires_during_io(operation, _request):
        if operation != "submit" or takeover:
            return
        takeover["started"] = True
        with SessionLocal() as other:
            _expire_lease(other, operation_id)
            takeover["run"] = hw_ops.run_operation(other, operation_id)  # worker B: nejdřív ověření

    io.hooks.append(lease_expires_during_io)
    run_a = hw_ops.run_operation(db, operation_id)

    assert run_a.stale and takeover["run"].queries == 1 and takeover["run"].submits == 0
    operation = _op(db, operation_id)
    assert operation.status == "VERIFY_REQUIRED" and operation.lease_token is None  # stav nechal B, A ho nepřepsal
    assert operation.accepted_at is None and operation.confirmed_at is None
    assert _trail(db, operation_id) == [("SUBMIT", "ACCEPTED"), ("QUERY", "CONFIRMED")]  # výsledek A = jen důkaz
    db.refresh(item)
    assert item.status == JobStatus.RETRYING

    _make_due(db, operation_id)
    run_operation_and_settle(db, operation_id)
    assert _op(db, operation_id).status == "CONFIRMED" and len(io.submits) == 1


def test_stale_result_cannot_overwrite_provider_id_or_confirm_anything(db, world, io):
    _item, operation_id = _prepare(db, world)
    claim_a = hw_ops.claim_operation(db, operation_id, owner="A")
    _sql(db, "UPDATE hardware_operations SET status = 'SUBMITTED', attempt_count = 1, submitted_at = now(), "
             "lease_expires_at = now() - interval '1 second' WHERE id = :id", id=operation_id)
    claim_b = hw_ops.claim_operation(db, operation_id, owner="B")
    assert claim_b is not None and claim_b.action is AttemptKind.QUERY and claim_b.token != claim_a.token

    late = SubmitOutcome(claim_a.attempt_id.hex, OutcomeClass.CONFIRMED, confirmation_level=DISPLAY,
                         provider_operation_id="late-from-A")
    run = hw_ops.RunResult(operation_id)
    assert hw_ops._finalize_submit(db, claim_a, late, run, actor_user_id=None, sent=True) is None

    operation = _op(db, operation_id)
    assert run.stale and (operation.status, operation.lease_token, operation.lease_owner) == ("VERIFY_REQUIRED", claim_b.token, "B")
    assert operation.provider_operation_id is None and operation.confirmed_at is None
    assert operation.reached_confirmation_level == "NONE"
    db.refresh(world.device)
    assert world.device.display_sync_state != "IN_SYNC" and world.device.confirmed_fingerprint is None
    evidence = _attempts(db, operation_id)[0]
    assert (evidence.outcome_class, evidence.provider_operation_id) == ("CONFIRMED", "late-from-A")
    # Dokončený pokus se už nepřepisuje ani dalším opožděným výsledkem.
    hw_ops._finalize_submit(db, claim_a, SubmitOutcome(claim_a.attempt_id.hex, OutcomeClass.REJECTED_PERMANENT, error_code="X"),
                            hw_ops.RunResult(operation_id), actor_user_id=None, sent=True)
    assert _attempts(db, operation_id)[0].outcome_class == "CONFIRMED"


def test_recovery_sweep_is_bounded_and_selective(db, world):
    device = world.device
    for _ in range(12):
        hw_ops.create_operation(db, device, HardwareOperationKind.IDENTIFY)
    db.commit()
    now = _now()
    assert hw_ops.find_recoverable_operation_ids(db, now=now) == []                     # ve lhůtě pro executor
    later = now + timedelta(seconds=policy.ENQUEUE_GRACE_SECONDS + 5)
    assert len(hw_ops.find_recoverable_operation_ids(db, now=later, limit=5)) == 5

    dispatched = []
    result = hw_ops.recover_operations(db, dispatched.append, now=later, limit=5)
    assert result == {"operations": 5, "dispatched": 5, "errors": 0, "truncated": True} and len(dispatched) == 5
    assert hw_ops.RECOVERY_BATCH == 100                                                 # pevná mez dávky

    # Operaci s platným lease a operaci, jejíž termín ještě nenastal, sweep nebere.
    leased, waiting = _ops(db, device.id, "IDENTIFY")[:2]
    _sql(db, "UPDATE hardware_operations SET lease_token = :t, lease_expires_at = :e WHERE id = :id",
         t=uuid.uuid4(), e=later + timedelta(minutes=5), id=leased.id)
    _sql(db, "UPDATE hardware_operations SET status = 'RETRY_WAIT', attempt_count = 1, next_attempt_at = :e WHERE id = :id",
         e=later + timedelta(minutes=5), id=waiting.id)
    eligible = hw_ops.find_recoverable_operation_ids(db, now=later)
    assert len(eligible) == 10 and leased.id not in eligible and waiting.id not in eligible

    def failing(_operation_id):
        raise RuntimeError("broker down")

    assert hw_ops.recover_operations(db, failing, now=later, limit=3)["errors"] == 3  # jedna chyba sweep nezastaví


def test_recovery_queries_use_the_partial_indexes(db):
    db.execute(text("SET LOCAL enable_seqscan = off"))
    due = "\n".join(row[0] for row in db.execute(text(
        "EXPLAIN SELECT id FROM hardware_operations WHERE next_attempt_at IS NOT NULL AND next_attempt_at <= now() "
        "AND status IN ('QUEUED', 'RETRY_WAIT', 'VERIFY_REQUIRED', 'ACCEPTED', 'WAITING_CONNECTIVITY') "
        "AND (lease_expires_at IS NULL OR lease_expires_at <= now()) ORDER BY next_attempt_at LIMIT 100")))
    expired = "\n".join(row[0] for row in db.execute(text(
        "EXPLAIN SELECT id FROM hardware_operations WHERE lease_expires_at IS NOT NULL AND lease_expires_at <= now() "
        "AND status IN ('DISPATCHING', 'SUBMITTED') ORDER BY lease_expires_at LIMIT 100")))
    open_display = "\n".join(row[0] for row in db.execute(text(
        "EXPLAIN SELECT id FROM hardware_operations WHERE device_id = :d AND kind = 'SET_DISPLAY' AND status IN "
        "('QUEUED', 'DISPATCHING', 'SUBMITTED', 'ACCEPTED', 'WAITING_CONNECTIVITY', 'RETRY_WAIT', 'VERIFY_REQUIRED')"),
        {"d": uuid.uuid4()}))
    indexes = dict(db.execute(text(
        "SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = 'public' AND tablename = 'hardware_operations'")).all())
    db.rollback()

    # 8A-2B-10: test nezávisí na tom, KTERÝ z rovnocenných indexů plánovač nad téměř prázdnou tabulkou
    # zvolí (stejná cena -> volba se mezi běhy lišila). Platí: dotaz nikdy nejde sekvenčně a použije
    # některý z indexů určených pro tento přístup; že částečné indexy existují se správným predikátem,
    # se ověřuje zvlášť z katalogu.
    def uses(plan: str, *allowed: str) -> bool:
        return "Seq Scan" not in plan and any(name in plan for name in allowed)

    # Čekající operace podle termínu: oba indexy jsou částečné nad stejným predikátem (termín + čekající stav).
    assert uses(due, "ix_hardware_operations_due", "ix_hardware_operations_dispatch", "ix_hardware_operations_fair"), due
    assert uses(expired, "ix_hardware_operations_lease_expires_at"), expired
    # Otevřená SET_DISPLAY operace zařízení: částečný UNIQUE index, nebo index (device_id, created_at) —
    # oba omezí čtení na řádky JEDNOHO zařízení.
    assert uses(open_display, "uq_hardware_operations_open_set_display", "ix_hardware_operations_device_created_at"), open_display
    for name, predicate in (("ix_hardware_operations_due", "next_attempt_at IS NOT NULL"),
                            ("ix_hardware_operations_lease_expires_at", "lease_expires_at IS NOT NULL"),
                            ("uq_hardware_operations_open_set_display", "SET_DISPLAY")):
        assert " WHERE " in indexes[name] and predicate in indexes[name], indexes.get(name)
    assert "UNIQUE" in indexes["uq_hardware_operations_open_set_display"]


# ==================================================================================== VÝSLEDKY

def test_transient_rejection_waits_and_retries_within_budget(db, world, io):
    _sim().set_fail_next_n_updates(world.hw, 5, connection_id=world.cid)
    before = _now()
    item = _update(db, world)
    operation = _op(db, item.hardware_operation_id)
    assert (operation.status, operation.failure_class, operation.attempt_count) == ("RETRY_WAIT", "TRANSIENT_FAILURE", 1)
    assert timedelta(seconds=3) < operation.next_attempt_at - before < timedelta(seconds=8)  # backoff 5 s v DB
    assert (item.status, item.attempts, item.next_retry_at) == (JobStatus.RETRYING, 1, operation.next_attempt_at)
    assert hw_ops.run_operation(db, operation.id).steps == 0  # termín ještě nenastal: recovery / task nic neodešle

    assert _wake(db, item).status == JobStatus.RETRYING and _op(db, operation.id).attempt_count == 2
    assert _wake(db, item).status == JobStatus.FAILED                   # rozpočet 3 odeslání vyčerpán
    operation = _op(db, operation.id)
    assert (operation.status, operation.failure_class, operation.attempt_count) == ("FAILED", "TRANSIENT_FAILURE", 3)
    assert item.attempts == 3 and len(io.submits) == 3 and io.kinds().count("query") == 0
    assert _wake(db, item).status == JobStatus.FAILED and len(io.submits) == 3  # žádný čtvrtý pokus


def test_permanent_rejection_fails_immediately_without_retry(db, world, io):
    _sim().set_always_fail(world.hw, True, connection_id=world.cid)
    item = _update(db, world)
    operation = _op(db, item.hardware_operation_id)
    assert (operation.status, operation.failure_class, operation.failure_code, operation.attempt_count) == (
        "FAILED", "DEVICE_REJECTED", "UPDATE_REJECTED", 1)
    assert operation.next_attempt_at is None and operation.finished_at is not None
    assert (item.status, item.attempts, item.next_retry_at) == (JobStatus.FAILED, 1, None)
    assert world.device.display_sync_state == "FAILED" and world.device.delivery_failures == 1  # backoff reconciliací
    assert hw_ops.run_operation(db, operation.id, wake=True).steps == 0 and len(io.submits) == 1
    assert recover_hardware_operations(db)["operations"] == 0


def test_unreachable_device_waits_for_retry_in_this_transitional_policy(db, world, io):
    _sim().set_online(world.hw, False, connection_id=world.cid)
    item = _update(db, world)
    operation = _op(db, item.hardware_operation_id)
    assert (operation.status, operation.failure_class) == ("RETRY_WAIT", "UNREACHABLE")  # ne WAITING_CONNECTIVITY (2B-7)
    _sim().set_online(world.hw, True, connection_id=world.cid)
    assert _wake(db, item).status == JobStatus.SUCCESS and _op(db, operation.id).status == "CONFIRMED"


def test_rate_limit_retry_after_is_persisted_and_respected(db, world, io):
    _sim().set_rate_limit_next_n_updates(world.hw, 1, retry_after=30.0, connection_id=world.cid)
    before = _now()
    item = _update(db, world)
    operation = _op(db, item.hardware_operation_id)
    assert (operation.status, operation.failure_class) == ("RETRY_WAIT", "RATE_LIMITED")
    # 8A-2B-7: retry_after providera (30 s) se nikdy nezkrátí; smí se jen prodloužit o ohraničený jitter (<= 5 s).
    assert timedelta(seconds=30) <= operation.next_attempt_at - before < timedelta(seconds=38)
    assert _attempts(db, operation.id)[0].retry_after == 30.0

    # Ani probuzení retry položky, ani task, ani sweep limit providera neobejdou.
    assert _wake(db, item).status == JobStatus.RETRYING
    worker.execute_hardware_operation_task(str(operation.id))
    assert recover_hardware_operations(db)["operations"] == 0
    assert len(io.submits) == 1 and item.attempts == 1

    _make_due(db, operation.id)
    worker.execute_hardware_operation_task(str(operation.id))
    db.refresh(item)
    assert (_op(db, operation.id).status, item.status, len(io.submits)) == ("CONFIRMED", JobStatus.SUCCESS, 2)


def test_accepted_without_confirmation_stays_accepted_until_evidence_arrives(db, world, io):
    _sim().set_apply_probability(world.hw, 0.0, connection_id=world.cid)  # přijme, ale nevykreslí
    item = _update(db, world)
    operation = _op(db, item.hardware_operation_id)
    assert (operation.status, operation.reached_confirmation_level) == ("ACCEPTED", "DEVICE_ACKNOWLEDGED")
    assert operation.confirmed_at is None and operation.next_attempt_at is not None and operation.verify_count == 1
    assert item.status == JobStatus.SUCCESS and world.device.display_sync_state == "UNCONFIRMED"  # SUCCESS != potvrzeno

    _sim().force_apply_pending(world.hw, connection_id=world.cid)
    device = _poll(db, world)                                            # pasivní pozorování doloží obsah
    operation = _op(db, operation.id)
    assert device.display_sync_state == "IN_SYNC"
    assert (operation.status, operation.reached_confirmation_level) == ("CONFIRMED", "DISPLAY_CONFIRMED")
    assert len(io.submits) == 1


# ---------------------------------------------------------------------- skriptovaný provider

class _Scripted(ESLAdapterV2):
    """Provider se zadaným chováním (AUTH_FAILED, ID operace, chybějící operace, asynchronní režim)."""

    def __init__(self, *, operations, respond=None, known=True, asynchronous=False):
        self.operations, self.respond, self.known, self.asynchronous = frozenset(operations), respond, known, asynchronous
        self.submitted, self.queried = [], 0

    def describe(self):
        return AdapterDescriptor("scripted", "Scripted", ProviderCapabilities(
            supports_batch_submit=False, supports_async_operations=self.asynchronous, supports_operation_id=True,
            supports_idempotency_key=True, supports_status_query=True, supports_readback=False, supports_webhooks=False,
            supports_discovery=False, supports_health_observation=False,
            max_confirmation_level=ConfirmationLevel.DEVICE_ACKNOWLEDGED, supported_operations=self.operations,
            supported_payload_formats=("PNG",), supported_connection_modes=("VENDOR_CLOUD",),
        ))

    def encode(self, image, model=None):
        return EncodedPayload(image.data, image.format, hashlib.sha256(image.data).hexdigest())

    def submit(self, context, requests):
        self.submitted.extend(requests)
        return [self.respond(request) for request in requests]

    def query(self, context, targets, *, fresh=True):
        self.queried += len(targets)
        return [QueryResult(target=target, outcome_class=OutcomeClass.CONFIRMED, known=self.known, reachable=True,
                            device_status="ONLINE") for target in targets]


@pytest.fixture()
def scripted(db, tenant, store):
    def build(adapter: _Scripted, *, required="DEVICE_ACKNOWLEDGED", lifecycle="ACTIVE"):
        register_adapter("scripted", adapter)
        connection = ESLProviderConnection(
            tenant_id=tenant.id, name=f"scripted-{uuid.uuid4().hex[:8]}", adapter_key="scripted",
            connection_mode="VENDOR_CLOUD", admin_state="ENABLED", required_confirmation_level=required,
        )
        db.add(connection)
        db.commit()
        device = ESLDevice(
            tenant_id=tenant.id, hardware_id=f"SCR-{uuid.uuid4().hex[:8]}", adapter_type="scripted", display_width=296,
            display_height=128, display_colors=[], store_id=store.id, status=ESLStatus.UNKNOWN,
            provider_connection_id=connection.id, lifecycle_status=lifecycle,
        )
        db.add(device)
        db.commit()
        return SimpleNamespace(device=device, connection=connection, adapter=adapter)

    yield build
    v1_registry._ADAPTERS.pop("scripted", None)


def _command(db, device, kind=HardwareOperationKind.IDENTIFY) -> uuid.UUID:
    operation_id = hw_ops.create_operation(db, device, kind).id
    db.commit()
    return operation_id


def test_auth_failure_is_permanent_and_not_retried(db, scripted):
    target = scripted(_Scripted(operations={OperationKind.IDENTIFY}, respond=lambda r: SubmitOutcome(
        r.request_id, OutcomeClass.AUTH_FAILED, error_code="TOKEN_REVOKED", message="Přístup odmítnut")))
    operation_id = _command(db, target.device)
    run = hw_ops.run_operation(db, operation_id)
    operation = _op(db, operation_id)
    assert (operation.status, operation.failure_class, operation.failure_code) == ("FAILED", "AUTH_FAILED", "TOKEN_REVOKED")
    assert run.accepted is False and len(target.adapter.submitted) == 1
    assert hw_ops.run_operation(db, operation_id, wake=True).steps == 0 and len(target.adapter.submitted) == 1


def test_provider_operation_id_and_idempotency_key_are_persisted(db, scripted):
    target = scripted(_Scripted(operations={OperationKind.IDENTIFY}, respond=lambda r: SubmitOutcome(
        r.request_id, OutcomeClass.ACCEPTED, confirmation_level=ConfirmationLevel.PROVIDER_ACCEPTED,
        provider_operation_id="prov-123")))
    operation_id = _command(db, target.device)
    hw_ops.run_operation(db, operation_id)
    operation = _op(db, operation_id)
    assert (operation.status, operation.provider_operation_id) == ("CONFIRMED", "prov-123")
    assert _attempts(db, operation_id)[0].provider_operation_id == "prov-123"
    request = target.adapter.submitted[0]
    assert request.idempotency_key == operation.idempotency_key and request.deadline == operation.deadline_at


def test_asynchronous_provider_is_never_executed_inside_the_request(db, scripted, monkeypatch):
    target = scripted(_Scripted(operations={OperationKind.IDENTIFY}, asynchronous=True, respond=lambda r: SubmitOutcome(
        r.request_id, OutcomeClass.ACCEPTED, confirmation_level=ConfirmationLevel.PROVIDER_ACCEPTED)))
    enqueued = []
    monkeypatch.setattr(worker, "enqueue_hardware_operation", lambda operation_id, countdown=None, **_route: enqueued.append(operation_id))
    operation = hw_ops.create_operation(db, target.device, HardwareOperationKind.IDENTIFY)
    db.commit()
    assert hw_ops.execute_or_enqueue(db, operation, target.device) is None
    assert enqueued == [str(operation.id)] and target.adapter.submitted == [] and _op(db, operation.id).status == "QUEUED"


@pytest.mark.parametrize("statement, code", [
    ("UPDATE esl_provider_connections SET admin_state = 'DISABLED' WHERE id = :c", "PROVIDER_CONNECTION_DISABLED"),
    ("UPDATE gateways SET lifecycle_status = 'DISABLED' WHERE id = :g", "GATEWAY_DISABLED"),
    ("UPDATE gateways SET lifecycle_status = 'RETIRED' WHERE id = :g", "GATEWAY_RETIRED"),
])
def test_administrative_block_is_a_precise_failure_without_io(db, world, io, statement, code):
    """NF-26: vypnutá infrastruktura není obecné "command_rejected" — operace nese přesný důvod."""
    _sql(db, statement, c=world.cid, g=world.device.gateway_id)
    item = _update(db, world)
    operation, attempt = _op(db, item.hardware_operation_id), _attempts(db, item.hardware_operation_id)[0]
    assert (operation.status, operation.failure_class, operation.failure_code) == ("FAILED", "ADMIN_DISABLED", code)
    assert operation.failure_message and operation.attempt_count == 0 and io.calls == []
    assert (attempt.outcome_class, attempt.failure_class, attempt.error_code, attempt.send_boundary_at) == (
        None, "ADMIN_DISABLED", code, None)
    assert attempt.adapter_key == "simulator"  # trasa je v důkazu, i když byla zablokovaná
    assert (item.status, item.attempts) == (JobStatus.FAILED, 1)


def test_device_lifecycle_blocks_normal_display_updates(db, world, io):
    for lifecycle in ("SUSPENDED", "PROVISIONING", "REGISTERED", "PROVISIONING_FAILED", "DEPROVISIONING"):
        _sql(db, "UPDATE esl_devices SET lifecycle_status = :s, delivery_retry_after = NULL WHERE id = :id",
             s=lifecycle, id=world.device.id)
        item = _update(db, world)
        assert item.status == JobStatus.FAILED and lifecycle in item.last_error and item.hardware_operation_id is None
    assert io.calls == [] and _ops(db, world.device.id) == []
    assert world.device.delivery_backoff_reason == "DEVICE_NOT_ACTIVE"


def test_lifecycle_change_after_queueing_fails_the_operation_with_the_reason(db, world, io):
    item, operation_id = _prepare(db, world)
    _sql(db, "UPDATE esl_devices SET lifecycle_status = 'SUSPENDED' WHERE id = :id", id=world.device.id)
    run_operation_and_settle(db, operation_id)
    operation = _op(db, operation_id)
    assert (operation.status, operation.failure_class, operation.failure_code) == ("FAILED", "LIFECYCLE_BLOCKED", "DEVICE_SUSPENDED")
    db.refresh(item)
    assert io.calls == [] and item.status == JobStatus.FAILED


# ===================================================================================== OVĚŘENÍ

def test_unknown_outcome_that_applied_is_confirmed_by_query_without_resend(db, world, io):
    _sim().set_timeout_next_n_updates(world.hw, 1, applies=True, connection_id=world.cid)
    item = _update(db, world)
    operation = _op(db, item.hardware_operation_id)
    assert _trail(db, operation.id) == [("SUBMIT", "UNKNOWN_OUTCOME"), ("QUERY", "CONFIRMED")]
    assert io.kinds() == ["submit", "query"]                      # žádné druhé odeslání před ověřením
    assert (operation.status, operation.attempt_count, operation.failure_class) == ("CONFIRMED", 1, None)
    assert (item.status, item.attempts) == (JobStatus.SUCCESS, 1) and world.device.display_sync_state == "IN_SYNC"


def test_unknown_outcome_that_did_not_apply_is_retried_only_after_proof(db, world, io):
    _update(db, world)                                            # displej zobrazuje starší obsah
    io.calls.clear()
    _set_price(db, world, "25.00")
    _sim().set_timeout_next_n_updates(world.hw, 1, applies=False, connection_id=world.cid)
    item = _update(db, world)
    operation = _op(db, item.hardware_operation_id)
    assert io.kinds() == ["submit", "query"]
    assert (operation.status, operation.failure_class, operation.failure_code) == ("RETRY_WAIT", "UNKNOWN_OUTCOME", "NOT_APPLIED")
    assert operation.next_attempt_at is not None and item.status == JobStatus.RETRYING
    assert world.device.display_sync_state == "DRIFT"             # doloženo: displej má jiný obsah

    assert _wake(db, item).status == JobStatus.SUCCESS
    operation = _op(db, operation.id)
    assert io.kinds() == ["submit", "query", "submit", "query"]
    assert (operation.status, operation.attempt_count, item.attempts) == ("CONFIRMED", 2, 2)


def test_unknown_outcome_that_cannot_be_determined_stays_bounded_and_never_resends(db, world, io):
    _sim().set_timeout_next_n_updates(world.hw, 1, applies=True, connection_id=world.cid)

    def goes_offline_before_the_query(operation, _payload):
        if operation == "query":  # odeslání "možná dorazilo", ověřovací dotaz už zařízení nezastihne
            _sim().set_online(world.hw, False, connection_id=world.cid)

    io.hooks.append(goes_offline_before_the_query)
    item = _update(db, world)
    operation = _op(db, item.hardware_operation_id)
    assert (operation.status, operation.verify_count) == ("VERIFY_REQUIRED", 1) and operation.next_attempt_at is not None
    assert item.status == JobStatus.RETRYING

    for expected in range(2, policy.MAX_VERIFY_ATTEMPTS + 1):
        _make_due(db, operation.id)
        run_operation_and_settle(db, operation.id)
        assert _op(db, operation.id).verify_count == expected
    operation = _op(db, operation.id)
    assert (operation.status, operation.failure_class, operation.failure_code) == ("FAILED", "UNKNOWN_OUTCOME", "VERIFY_EXHAUSTED")
    assert len(io.submits) == 1 and io.kinds().count("query") == policy.MAX_VERIFY_ATTEMPTS  # konečné, bez resendu
    db.refresh(item)
    assert item.status == JobStatus.FAILED
    assert recover_hardware_operations(db)["operations"] == 0


def test_pending_content_after_unknown_outcome_proves_the_command_arrived(db, world, io):
    _sim().set_timeout_next_n_updates(world.hw, 1, applies=True, connection_id=world.cid)
    _sim().set_apply_probability(world.hw, 0.0, connection_id=world.cid)
    item = _update(db, world)
    operation = _op(db, item.hardware_operation_id)
    assert (operation.status, item.status) == ("ACCEPTED", JobStatus.SUCCESS) and len(io.submits) == 1


# =================================================================================== SLUČOVÁNÍ

def _open_display_ops(db, device_id) -> list[HardwareOperation]:
    return [op for op in _ops(db, device_id, "SET_DISPLAY") if op.status in policy.OPEN_STATUSES]


def test_queued_target_is_replaced_by_the_newest_desired(db, world, io):
    first_item, operation_id = _prepare(db, world)
    first = _op(db, operation_id)
    first_fingerprint, first_render, first_key = first.desired_fingerprint, first.render_id, first.idempotency_key
    _set_price(db, world, "21.00")
    second_item, second_operation_id = _prepare(db, world)

    operation = _op(db, operation_id)
    assert second_operation_id == operation_id and len(_open_display_ops(db, world.device.id)) == 1
    assert (operation.generation, operation.desired_version, operation.status) == (2, 2, "QUEUED")
    assert operation.desired_fingerprint != first_fingerprint and operation.render_id != first_render
    assert operation.idempotency_key == f"{operation.id.hex}:2" != first_key  # nový cíl = nová idempotentní identita

    run_operation_and_settle(db, operation_id)
    assert len(io.submits) == 1 and io.requests[0].content_fingerprint == operation.desired_fingerprint
    for item in (first_item, second_item):
        db.refresh(item)
        assert item.status == JobStatus.SUCCESS and item.hardware_operation_id == operation_id
    db.refresh(world.device)
    assert world.device.display_sync_state == "IN_SYNC" and world.device.desired_price == 21.0


def test_four_desired_changes_produce_one_send_of_the_last_content(db, world, io):
    """100 -> 110 -> 95 -> 105, dokud operace není terminální: jedna operace, jedno odeslání posledního cíle."""
    items, operation_ids = [], set()
    for price in ("100.00", "110.00", "95.00", "105.00"):
        _set_price(db, world, price)
        item, operation_id = _prepare(db, world)
        items.append(item)
        operation_ids.add(operation_id)
    assert len(operation_ids) == 1 and len(_ops(db, world.device.id, "SET_DISPLAY")) == 1
    operation = _op(db, operation_ids.pop())
    assert (operation.generation, operation.desired_version) == (4, 4)

    run_operation_and_settle(db, operation.id)
    assert len(io.submits) == 1 and io.requests[0].content_fingerprint == operation.desired_fingerprint
    db.refresh(world.device)
    assert world.device.desired_price == 105.0 and world.device.display_sync_state == "IN_SYNC"
    for item in items:                                       # obchodní historie zůstává: čtyři joby, čtyři položky
        db.refresh(item)
        assert item.status == JobStatus.SUCCESS
    assert _op(db, operation.id).status == "CONFIRMED" and len(_attempts(db, operation.id)) == 2


def test_coalescing_during_retry_wait_never_sends_the_old_target(db, world, io):
    _sim().set_fail_next_n_updates(world.hw, 1, connection_id=world.cid)
    item_v1 = _update(db, world)
    operation = _op(db, item_v1.hardware_operation_id)
    old_fingerprint = operation.desired_fingerprint
    assert (operation.status, operation.attempt_count) == ("RETRY_WAIT", 1)

    _set_price(db, world, "26.00")
    item_v2, operation_id = _prepare(db, world)
    operation = _op(db, operation.id)
    assert operation_id == operation.id
    # Nový cíl: fronta, rozpočet pokusů od nuly, důvod selhání starého cíle pryč.
    assert (operation.status, operation.generation, operation.attempt_count, operation.failure_class) == ("QUEUED", 2, 0, None)

    _make_due(db, operation.id)                              # retry časovač starého cíle "vypršel"
    run_operation_and_settle(db, operation.id)
    sent = [request.content_fingerprint for request in io.requests]
    assert sent == [old_fingerprint, operation.desired_fingerprint] and old_fingerprint != operation.desired_fingerprint
    for item in (item_v1, item_v2):
        db.refresh(item)
        assert item.status == JobStatus.SUCCESS
    assert _op(db, operation.id).status == "CONFIRMED" and _op(db, operation.id).attempt_count == 1


def test_desired_change_while_submitted_requeues_for_the_new_target(db, world, io):
    """Generace 1 překročí hranici odeslání; než se zapíše výsledek, desired se změní. Pokus 1 zůstává
    důkazem o generaci 1 a NIKDY nepotvrdí generaci 2 — operace se vrátí do fronty a odešle nový cíl."""
    item, operation_id = _prepare(db, world)
    changed = {}

    def desired_changes_during_io(operation, _request):
        if operation != "submit" or changed:
            return
        changed["done"] = True
        with SessionLocal() as other:
            other.get(Product, world.product.id).base_price = Decimal("33.00")
            other.commit()
            job = create_update_job(other, tenant_id=world.tenant.id, device_ids=[world.device.id], requested_by=None)
            new_item = other.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).one()
            changed["operation_id"] = prepare_display_update(other, job, new_item)
            changed["status"] = other.get(HardwareOperation, operation_id).status

    io.hooks.append(desired_changes_during_io)
    run_operation_and_settle(db, operation_id)

    assert changed["operation_id"] == operation_id and changed["status"] == "SUBMITTED"  # lease i stav nedotčeny
    operation, attempts = _op(db, operation_id), _attempts(db, operation_id)
    # 8A-2B-6P: okamžité ověření synchronního providera běží hned po odeslání, ještě před transakcí
    # finalizace — o sloučení na novější cíl se executor dozví až v ní. Readback generace 1 je tedy
    # fyzicky proveden, ale jen jako čtení: do operace ani do pokusů se nezapíše (viz `attempts` níže).
    assert io.kinds() == ["submit", "query", "submit", "query"]
    assert [(a.attempt_kind, a.generation, a.desired_version, a.outcome_class) for a in attempts] == [
        ("SUBMIT", 1, 1, "ACCEPTED"), ("SUBMIT", 2, 2, "ACCEPTED"), ("QUERY", 2, 2, "CONFIRMED")]
    assert attempts[0].desired_fingerprint != attempts[1].desired_fingerprint == operation.desired_fingerprint
    assert [r.idempotency_key for r in io.requests] == [f"{operation.id.hex}:1", f"{operation.id.hex}:2"]
    assert (operation.status, operation.generation, operation.desired_version, operation.attempt_count) == ("CONFIRMED", 2, 2, 1)
    db.refresh(world.device)
    assert world.device.display_sync_state == "IN_SYNC" and world.device.desired_version == 2
    assert world.device.confirmed_fingerprint == operation.desired_fingerprint


def test_desired_change_before_the_boundary_sends_the_new_target(db, world, io):
    _item, operation_id = _prepare(db, world)
    claim = hw_ops.claim_operation(db, operation_id)             # executor drží lease, hranici ještě nepřekročil
    _set_price(db, world, "34.00")
    _prepare(db, world)
    operation = _op(db, operation_id)
    assert (operation.status, operation.generation, operation.lease_token) == ("DISPATCHING", 2, claim.token)

    hw_ops._submit_step(db, claim, hw_ops.RunResult(operation_id), actor_user_id=None, inline_verify=False)
    attempt = _attempts(db, operation_id)[0]
    assert io.requests[0].content_fingerprint == operation.desired_fingerprint == attempt.desired_fingerprint
    assert (attempt.generation, attempt.desired_version) == (2, 2)  # pokus nese to, co se SKUTEČNĚ odeslalo


def test_retry_reuses_the_same_render_and_idempotency_key(db, world, io):
    _sim().set_fail_next_n_updates(world.hw, 1, connection_id=world.cid)
    item = _update(db, world)
    render_id = item.render_id
    assert _wake(db, item).status == JobStatus.SUCCESS and item.render_id == render_id
    assert db.query(ESLRender).filter(ESLRender.esl_device_id == world.device.id).count() == 1  # retry nerenderuje
    assert len({request.idempotency_key for request in io.requests}) == 1 and len(io.requests) == 2
    assert len({request.payload.checksum for request in io.requests}) == 1
    # Další job se stejným obsahem po dokončení: nová operace, nový cíl -> nový render (ne při retry).
    assert _update(db, world).status == JobStatus.SUCCESS
    assert world.device.desired_version == 1


def test_late_confirmation_of_old_content_cannot_confirm_the_newer_desired(db, world, io):
    _sim().set_apply_probability(world.hw, 0.0, connection_id=world.cid)
    item_v1 = _update(db, world)                                  # v1 přijato, nevykresleno
    operation_id = item_v1.hardware_operation_id
    assert _op(db, operation_id).status == "ACCEPTED"
    _set_price(db, world, "27.00")
    _item_v2, same = _prepare(db, world)                          # v2 jen připraveno, ještě neodesláno
    assert same == operation_id and _op(db, operation_id).status == "QUEUED"

    _sim().force_apply_pending(world.hw, connection_id=world.cid)  # displej dodatečně vykreslí v1
    device = _poll(db, world)
    operation = _op(db, operation_id)
    assert device.confirmed_fingerprint is not None and device.confirmed_fingerprint != device.desired_fingerprint
    assert device.display_sync_state == "DRIFT"
    assert (operation.status, operation.confirmed_at, operation.desired_version) == ("QUEUED", None, 2)


def test_confirmed_set_display_always_matches_an_in_sync_generation(db, world, io):
    for price in ("30.00", "31.00", "32.00"):
        _set_price(db, world, price)
        _update(db, world)
    violations = db.execute(text("""
        SELECT o.id FROM hardware_operations o JOIN esl_devices d ON d.id = o.device_id
        WHERE o.kind = 'SET_DISPLAY' AND o.status = 'CONFIRMED' AND o.device_id = :d
          AND o.desired_version = d.desired_version
          AND (d.display_sync_state <> 'IN_SYNC' OR d.confirmed_fingerprint IS DISTINCT FROM o.desired_fingerprint)
    """), {"d": world.device.id}).all()
    assert violations == []
    confirmed = [op for op in _ops(db, world.device.id, "SET_DISPLAY") if op.status == "CONFIRMED"]
    assert len(confirmed) == 3 and len(_open_display_ops(db, world.device.id)) == 0


def test_commands_are_never_coalesced(db, world, io):
    first = _command(db, world.device)
    second = _command(db, world.device)
    assert first != second
    for operation_id in (first, second):
        hw_ops.run_operation(db, operation_id)
    assert [op.status for op in _ops(db, world.device.id, "IDENTIFY")] == ["CONFIRMED", "CONFIRMED"]
    assert io.kinds() == ["submit", "submit"]
    assert len({request.idempotency_key for request in io.requests}) == 2


# ============================================================================ JOB KOMPATIBILITA

def test_legacy_item_retry_and_operation_task_share_one_physical_path(db, world, io):
    """NF-9 / bod 101: starý retry položky i task operace vedou na TUTÉŽ operaci — žádné dvojí odeslání."""
    _sim().set_fail_next_n_updates(world.hw, 1, connection_id=world.cid)
    item = _update(db, world)
    operation_id = item.hardware_operation_id
    _make_due(db, operation_id)
    worker.execute_hardware_operation_task(str(operation_id))                      # task operace
    worker.process_esl_update_job_item_task(str(item.job_id), str(item.id))        # i starý retry položky
    worker.execute_hardware_operation_task(str(operation_id))
    db.refresh(item)
    assert len(io.submits) == 2                                  # 1 selhání + 1 opakování, nic navíc
    assert (_op(db, operation_id).status, _op(db, operation_id).attempt_count, item.status) == ("CONFIRMED", 2, JobStatus.SUCCESS)
    assert db.get(ESLUpdateJob, item.job_id).status == JobStatus.SUCCESS


def test_stale_retry_sweeper_wakes_the_operation_instead_of_sending(db, world, io, monkeypatch):
    """Bod 102: sweeper ztracených retry u položky s operací NIC neposílá — jen operaci probudí."""
    _sim().set_fail_next_n_updates(world.hw, 1, connection_id=world.cid)
    item = _update(db, world)
    _sql(db, "UPDATE esl_update_job_items SET next_retry_at = now() - interval '1 hour' WHERE id = :id", id=item.id)
    woken, calls_before = [], len(io.calls)
    monkeypatch.setattr(hw_ops, "enqueue_operation", lambda operation_id: woken.append(operation_id) or True)
    result = recover_stale_retrying_items(db)
    db.refresh(item)
    assert woken == [item.hardware_operation_id] and result["items_recovered"] >= 1
    assert len(io.calls) == calls_before and (item.status, item.attempts) == (JobStatus.RETRYING, 1)
    assert item.next_retry_at > _now() - timedelta(minutes=1)


def test_job_item_projection_follows_the_documented_mapping(db, world, io):
    from app.services.esl_update_service import _ITEM_STATUS_BY_OPERATION

    assert {status.value: mapped.value for status, mapped in _ITEM_STATUS_BY_OPERATION.items()} == {
        "ACCEPTED": "SUCCESS", "CONFIRMED": "SUCCESS", "RETRY_WAIT": "RETRYING", "VERIFY_REQUIRED": "RETRYING",
        "WAITING_CONNECTIVITY": "RETRYING", "FAILED": "FAILED", "CANCELLED": "CANCELLED", "EXPIRED": "CANCELLED",
        "SUPERSEDED": "CANCELLED",
    }
    item, _operation_id = _prepare(db, world)
    assert item.status == JobStatus.PROCESSING                   # QUEUED / DISPATCHING / SUBMITTED


# ================================================================================ PROVISIONING

def _register(admin, store=None, hardware_id=None):
    payload = {"hardware_id": hardware_id or f"REG-{uuid.uuid4().hex[:10]}"}
    if store is not None:
        payload["store_id"] = str(store.id)
    return client.post("/api/esl", json=payload, headers=admin.headers)


def test_registration_creates_device_and_provision_operation_atomically(db, tenant, store, admin, io):
    seen = {}

    def during_provision(operation, request):
        if operation == "submit" and request.kind is OperationKind.PROVISION:
            with SessionLocal() as other:  # jiné spojení: zařízení i operace jsou už commitnuté
                device = other.query(ESLDevice).filter(ESLDevice.hardware_id == request.target.hardware_id).one()
                op = other.query(HardwareOperation).filter(HardwareOperation.device_id == device.id).one()
                seen.update(lifecycle=device.lifecycle_status, status=op.status, kind=op.kind)

    io.hooks.append(during_provision)
    response = _register(admin, store)
    assert response.status_code == 201
    body = response.json()
    assert body["lifecycle_status"] == "ACTIVE" and body["store_id"] == str(store.id)
    assert seen == {"lifecycle": "PROVISIONING", "status": "SUBMITTED", "kind": "PROVISION"}

    operation = _ops(db, uuid.UUID(body["id"]))[0]
    assert (operation.kind, operation.semantics_class, operation.status) == ("PROVISION", "COMMAND", "CONFIRMED")
    assert operation.created_by == admin.user.id and operation.desired_version is None
    assert _trail(db, operation.id) == [("SUBMIT", "ACCEPTED")]
    assert io.kinds() == ["submit"] and io.clean()
    assert db.get(ESLDevice, uuid.UUID(body["id"])).external_device_id is None  # žádná vymyšlená identita


def test_rejected_registration_does_no_hardware_io(db, tenant, store, admin, io):
    hardware_id = f"DUP-{uuid.uuid4().hex[:10]}"
    assert _register(admin, store, hardware_id).status_code == 201
    calls, operations = len(io.calls), db.query(HardwareOperation).count()
    assert _register(admin, store, hardware_id).status_code == 409          # transakce registrace se vrátila
    assert _register(admin, None, f"X-{uuid.uuid4().hex[:6]}").status_code == 201  # tenant admin smí i bez prodejny
    assert client.post("/api/esl", json={"hardware_id": "Y", "adapter_type": "nope"}, headers=admin.headers).status_code == 422
    assert len(io.calls) == calls + 1 and db.query(HardwareOperation).count() == operations + 1


def test_definitive_provisioning_failure_keeps_the_device_for_diagnosis(db, tenant, store, admin, io, monkeypatch):
    real = SimulatorAdapter._provision
    monkeypatch.setattr(SimulatorAdapter, "_provision", lambda self, route, hardware_id: simulator_module._Result(
        OutcomeClass.REJECTED_PERMANENT, "PROVISION_REJECTED", "Provider zařízení odmítl"))
    response = _register(admin, store)
    assert response.status_code == 201 and response.json()["lifecycle_status"] == "PROVISIONING_FAILED"
    db.rollback()  # nová transakce testu (now() v PostgreSQL = začátek transakce -> pořadí created_at)
    device = db.get(ESLDevice, uuid.UUID(response.json()["id"]))
    failed = _ops(db, device.id)[0]
    assert (failed.status, failed.failure_class, failed.failure_code) == ("FAILED", "DEVICE_REJECTED", "PROVISION_REJECTED")
    assert device.lifecycle_status == "PROVISIONING_FAILED" and len(io.submits) == 1  # žádné opakování

    # Řízené zopakování: NOVÁ operace, stará zůstává v historii.
    monkeypatch.setattr(SimulatorAdapter, "_provision", real)
    retried = retry_provisioning(db, device)
    db.commit()
    hw_ops.execute_or_enqueue(db, retried, device)
    db.refresh(device)
    assert device.lifecycle_status == "ACTIVE" and [op.status for op in _ops(db, device.id)] == ["FAILED", "CONFIRMED"]
    with pytest.raises(DeviceLifecycleError):
        retry_provisioning(db, device)  # ACTIVE zařízení se znovu neprovisionuje
    db.rollback()


def test_unknown_provisioning_outcome_is_verified_before_any_resend(db, tenant, store, admin, io, monkeypatch):
    real = SimulatorAdapter._provision

    def applied_but_no_answer(self, route, hardware_id):
        real(self, route, hardware_id)
        return simulator_module._Result(OutcomeClass.UNKNOWN_OUTCOME, "TIMEOUT", "Odpověď nedorazila")

    monkeypatch.setattr(SimulatorAdapter, "_provision", applied_but_no_answer)
    response = _register(admin, store)
    assert response.status_code == 201 and response.json()["lifecycle_status"] == "ACTIVE"
    operation = _ops(db, uuid.UUID(response.json()["id"]))[0]
    assert _trail(db, operation.id) == [("SUBMIT", "UNKNOWN_OUTCOME"), ("QUERY", "CONFIRMED")]
    assert io.kinds() == ["submit", "query"] and operation.status == "CONFIRMED"   # provider zařízení zná


def test_unknown_provisioning_that_did_not_happen_is_retried_only_after_proof(db, tenant, store, admin, io, monkeypatch):
    real = SimulatorAdapter._provision
    monkeypatch.setattr(SimulatorAdapter, "_provision", lambda self, route, hardware_id: simulator_module._Result(
        OutcomeClass.UNKNOWN_OUTCOME, "TIMEOUT", "Odpověď nedorazila"))
    response = _register(admin, store)
    assert response.status_code == 201 and response.json()["lifecycle_status"] == "PROVISIONING"
    device = db.get(ESLDevice, uuid.UUID(response.json()["id"]))
    operation = _ops(db, device.id)[0]
    assert io.kinds() == ["submit", "query"]                                        # ověření PŘED opakováním
    assert (operation.status, operation.failure_class, operation.failure_code) == ("RETRY_WAIT", "UNKNOWN_OUTCOME", "NOT_PROVISIONED")

    monkeypatch.setattr(SimulatorAdapter, "_provision", real)
    _make_due(db, operation.id)
    hw_ops.run_operation(db, operation.id)
    db.refresh(device)
    assert (_op(db, operation.id).status, device.lifecycle_status) == ("CONFIRMED", "ACTIVE") and len(io.submits) == 2


def test_duplicate_executor_delivery_provisions_once(db, tenant, store, io):
    device = ESLDevice(tenant_id=tenant.id, hardware_id=f"PRV-{uuid.uuid4().hex[:8]}", adapter_type="simulator",
                       display_width=296, display_height=128, store_id=store.id)
    operation = begin_provisioning(db, device)
    operation_id = operation.id
    db.commit()
    assert device.lifecycle_status == "PROVISIONING" and _op(db, operation_id).status == "QUEUED" and io.calls == []
    db.rollback()

    threads = [threading.Thread(target=worker.execute_hardware_operation_task, args=(str(operation_id),)) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
    db.refresh(device)
    assert len(io.submits) == 1 and device.lifecycle_status == "ACTIVE" and _op(db, operation_id).status == "CONFIRMED"


def test_asynchronous_provisioning_returns_provisioning_and_completes_later(db, tenant, store, scripted, monkeypatch):
    """Registrace nesmí předpokládat synchronního výrobce: PROVISIONING -> (později) ACTIVE."""
    adapter = _Scripted(operations={OperationKind.PROVISION}, asynchronous=True, known=False, respond=lambda r: SubmitOutcome(
        r.request_id, OutcomeClass.ACCEPTED, confirmation_level=ConfirmationLevel.PROVIDER_ACCEPTED, provider_operation_id="job-7"))
    target = scripted(adapter, lifecycle="REGISTERED")
    monkeypatch.setattr(worker, "enqueue_hardware_operation", lambda *args, **kwargs: None)
    operation = begin_provisioning(db, target.device)
    db.commit()
    assert hw_ops.execute_or_enqueue(db, operation, target.device) is None        # request se vrací hned
    db.refresh(target.device)
    assert target.device.lifecycle_status == "PROVISIONING" and adapter.submitted == []

    hw_ops.run_operation(db, operation.id)                                        # worker: provider přijal, pracuje
    db.refresh(target.device)
    assert (_op(db, operation.id).status, target.device.lifecycle_status) == ("ACCEPTED", "PROVISIONING")
    assert adapter.queried == 1 and len(adapter.submitted) == 1                   # "zatím nezná" není důvod k resendu
    adapter.known = True                                                          # provider práci dokončil
    _make_due(db, operation.id)
    hw_ops.run_operation(db, operation.id)                                        # později: provider zařízení zná
    db.refresh(target.device)
    assert (_op(db, operation.id).status, target.device.lifecycle_status) == ("CONFIRMED", "ACTIVE")
    assert _op(db, operation.id).provider_operation_id == "job-7" and len(adapter.submitted) == 1


# ==================================================================================== IDENTIFY

def test_identify_is_a_durable_audited_command(db, world, admin, io):
    seen = {}

    def during_identify(operation, request):
        if operation == "submit":
            with SessionLocal() as other:
                op = other.query(HardwareOperation).filter(HardwareOperation.device_id == world.device.id).one()
                seen.update(status=op.status, kind=op.kind, created_by=op.created_by)

    io.hooks.append(during_identify)
    response = client.post(f"/api/esl/{world.device.id}/identify", headers=admin.headers)
    assert response.status_code == 200
    body = response.json()
    assert (body["success"], body["error_code"], body["status"]) == (True, None, "CONFIRMED") and body["message"]
    assert seen == {"status": "SUBMITTED", "kind": "IDENTIFY", "created_by": admin.user.id}  # operace před I/O

    operation = _op(db, uuid.UUID(body["operation_id"]))
    assert (operation.kind, operation.semantics_class, operation.status) == ("IDENTIFY", "COMMAND", "CONFIRMED")
    assert timedelta(seconds=50) < operation.deadline_at - operation.created_at <= timedelta(seconds=61)
    assert _trail(db, operation.id) == [("SUBMIT", "ACCEPTED")] and io.kinds() == ["submit"] and io.clean()
    audit = (db.query(AuditLog).filter(AuditLog.entity_id == str(world.device.id), AuditLog.user_id == admin.user.id)
             .order_by(AuditLog.timestamp.desc()).first())
    assert audit.details["operation"] == "IDENTIFY_REQUESTED"
    assert audit.details["hardware_operation_id"] == body["operation_id"]

    client.post(f"/api/esl/{world.device.id}/identify", headers=admin.headers)
    assert len(_ops(db, world.device.id, "IDENTIFY")) == 2 and len(_ops(db, world.device.id, "SET_DISPLAY")) == 0


def test_identify_keeps_existing_rbac_and_isolation(db, world, tenant, store, io):
    read_only = _user(db, tenant, RoleName.READ_ONLY, stores=[store])
    other_store = Store(tenant_id=tenant.id, name="Jiná prodejna", city="Plzeň")
    db.add(other_store)
    db.commit()
    outsider = _user(db, tenant, RoleName.STORE_MANAGER, stores=[other_store])
    other_tenant = Tenant(name="Cizí", slug=f"idn-{uuid.uuid4().hex[:8]}")
    db.add(other_tenant)
    db.commit()
    foreigner = _user(db, other_tenant, RoleName.TENANT_ADMIN)
    url = f"/api/esl/{world.device.id}/identify"
    assert client.post(url, headers=_auth(read_only)).status_code == 403     # chybí esl:update
    assert client.post(url, headers=_auth(outsider)).status_code == 404      # stejný tenant, cizí prodejna  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
    assert client.post(url, headers=_auth(foreigner)).status_code == 404     # cizí tenant
    assert client.post(url).status_code in (401, 403)
    assert io.calls == [] and _ops(db, world.device.id) == []
    # Obecné zakládání operací přes API neexistuje.
    assert client.post("/api/hardware-operations", json={"kind": "IDENTIFY", "device_id": str(world.device.id)},
                       headers=_auth(_user(db, tenant, RoleName.TENANT_ADMIN))).status_code == 405


def test_expired_command_is_never_sent(db, world, io):
    operation_id = _command(db, world.device)
    _sql(db, "UPDATE hardware_operations SET deadline_at = now() - interval '1 second' WHERE id = :id", id=operation_id)
    run = hw_ops.run_operation(db, operation_id)
    operation = _op(db, operation_id)
    assert (operation.status, operation.failure_class, operation.failure_code) == ("EXPIRED", "DEADLINE_EXCEEDED", "DEADLINE_EXCEEDED")
    assert run.status == "EXPIRED" and io.calls == [] and operation.finished_at is not None
    assert policy.IDENTIFY_DEADLINE_SECONDS == 60

    # Termín vyprší až mezi claimem a hranicí odeslání: stále se nic neodešle.
    late = _command(db, world.device)
    claim = hw_ops.claim_operation(db, late)
    _sql(db, "UPDATE hardware_operations SET deadline_at = now() - interval '1 second' WHERE id = :id", id=late)
    hw_ops._submit_step(db, claim, hw_ops.RunResult(late), actor_user_id=None, inline_verify=False)
    assert _op(db, late).status == "EXPIRED" and io.calls == []
    # SET_DISPLAY termín nemá: stavová operace nevyprší, nahradí ji novější cíl.
    _item, display_operation = _prepare(db, world)
    assert _op(db, display_operation).deadline_at is None


def test_unsupported_command_fails_cleanly_without_calling_the_adapter(db, world, io, scripted):
    target = scripted(_Scripted(operations={OperationKind.DISPLAY_UPDATE}, respond=lambda r: pytest.fail("adaptér zavolán")))
    unsupported = _command(db, target.device)                     # adaptér IDENTIFY nedeklaruje
    hw_ops.run_operation(db, unsupported)
    operation = _op(db, unsupported)
    assert (operation.status, operation.failure_class, operation.failure_code) == ("FAILED", "NOT_SUPPORTED", "OPERATION_NOT_SUPPORTED")
    assert target.adapter.submitted == []

    for kind in (HardwareOperationKind.FLASH_LED, HardwareOperationKind.CONFIGURE):  # kontrakt adaptéru je vůbec nemá
        no_contract = _command(db, world.device, kind) if kind is HardwareOperationKind.FLASH_LED else None
        if no_contract is not None:
            hw_ops.run_operation(db, no_contract)
            assert (_op(db, no_contract).status, _op(db, no_contract).failure_class) == ("FAILED", "NOT_SUPPORTED")
    assert io.calls == []


def test_identify_unknown_outcome_follows_its_own_policy(db, world, admin, io, monkeypatch):
    monkeypatch.setattr(SimulatorAdapter, "_identify", lambda self, route, hardware_id: simulator_module._Result(
        OutcomeClass.UNKNOWN_OUTCOME, "TIMEOUT", "Odpověď nedorazila"))
    body = client.post(f"/api/esl/{world.device.id}/identify", headers=admin.headers).json()
    operation = _op(db, uuid.UUID(body["operation_id"]))
    assert (body["success"], body["error_code"], body["status"]) == (False, "TIMEOUT", "RETRY_WAIT")
    assert (operation.status, operation.failure_class) == ("RETRY_WAIT", "UNKNOWN_OUTCOME")  # SAFE_REPEAT, ne VERIFY_REQUIRED
    assert io.kinds() == ["submit"] and operation.verify_count == 0


def test_duplicate_identify_task_blinks_once(db, world, io):
    operation_id = _command(db, world.device)
    threads = [threading.Thread(target=worker.execute_hardware_operation_task, args=(str(operation_id),)) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
    assert len(io.submits) == 1 and _op(db, operation_id).status == "CONFIRMED"


# ====================================================================================== VERIFY

def test_manual_refresh_is_a_verify_operation_and_never_a_set_display(db, world, admin, io):
    _update(db, world)
    io.calls.clear()
    before = _ops(db, world.device.id)
    response = client.post(f"/api/esl/{world.device.id}/refresh-status", headers=admin.headers)
    assert response.status_code == 200 and response.json()["display_sync_state"] == "IN_SYNC"
    created = [op for op in _ops(db, world.device.id) if op.id not in {existing.id for existing in before}]
    assert [(op.kind, op.status, op.created_by) for op in created] == [("VERIFY", "CONFIRMED", admin.user.id)]
    assert _trail(db, created[0].id) == [("QUERY", "CONFIRMED")] and io.kinds() == ["query"] and io.clean()
    assert created[0].attempt_count == 0 and created[0].verify_count == 1  # dotaz není fyzické odeslání


def test_refresh_of_blocked_infrastructure_reports_the_reason(db, world, admin, io):
    _sql(db, "UPDATE esl_provider_connections SET admin_state = 'DISABLED' WHERE id = :c", c=world.cid)
    response = client.post(f"/api/esl/{world.device.id}/refresh-status", headers=admin.headers)
    assert response.status_code == 200 and response.json()["sync_status"] == "UNKNOWN"
    operation = _ops(db, world.device.id, "VERIFY")[0]
    assert (operation.status, operation.failure_class, operation.failure_code) == ("FAILED", "ADMIN_DISABLED", "PROVIDER_CONNECTION_DISABLED")
    assert io.calls == []


def test_periodic_poll_is_an_observation_without_operation_rows(db, world, io):
    _update(db, world)
    io.calls.clear()
    io.open_transactions.clear()
    operations, attempts = db.query(HardwareOperation).count(), db.query(HardwareOperationAttempt).count()
    for _ in range(3):
        assert _poll(db, world).display_sync_state == "IN_SYNC"
    assert io.kinds() == ["query"] * 3 and io.clean()             # dotaz mimo transakci
    assert db.query(HardwareOperation).count() == operations and db.query(HardwareOperationAttempt).count() == attempts


def test_poll_result_obtained_before_a_newer_send_is_not_applied(db, world, io):
    """Dotaz běží bez zámku: během něj se desired obsah změní a odešle. Zastaralý readback nesmí
    novému záměru přiřknout DRIFT ani přepsat potvrzený otisk."""
    _update(db, world)
    confirmed_v1 = world.device.confirmed_fingerprint
    raced = {}

    def newer_update_during_poll(operation, _target):
        if operation != "query" or raced:
            return
        raced["done"] = True
        with SessionLocal() as other:
            other.get(Product, world.product.id).base_price = Decimal("41.00")
            other.commit()
            job = create_update_job(other, tenant_id=world.tenant.id, device_ids=[world.device.id], requested_by=None)
            process_update_job(other, job)

    io.hooks.append(newer_update_during_poll)
    device = _poll(db, world)
    assert raced and device.desired_version == 2 and device.display_sync_state == "IN_SYNC"
    assert device.confirmed_fingerprint == device.desired_fingerprint != confirmed_v1


# ================================================================================== DEPROVISION

def _deprovision(db, device, **kwargs):
    operation = request_deprovision(db, device, **kwargs)
    operation_id = operation.id
    db.commit()
    hw_ops.execute_or_enqueue(db, operation, device)
    db.refresh(device)
    return _op(db, operation_id)


def test_deprovision_retires_the_device_and_preserves_history(db, world, admin, io):
    device = world.device
    db.add(ESLAssignment(tenant_id=device.tenant_id, esl_device_id=device.id, product_id=world.product.id))
    db.commit()
    _update(db, world)
    history = len(_ops(db, device.id)), db.query(ESLRender).filter(ESLRender.esl_device_id == device.id).count()

    operation = _deprovision(db, device, created_by=admin.user.id)
    assert (operation.kind, operation.status, operation.created_by) == ("DEPROVISION", "CONFIRMED", admin.user.id)
    assert device.lifecycle_status == "RETIRED" and device.retired_at is not None and device.assigned_product_id is None
    assert db.query(ESLAssignment).filter(ESLAssignment.esl_device_id == device.id, ESLAssignment.unassigned_at.is_(None)).count() == 0
    # Záznam, operace, pokusy i rendery zůstávají; hardware_id je dál globálně obsazené.
    assert len(_ops(db, device.id)) == history[0] + 1
    assert db.query(ESLRender).filter(ESLRender.esl_device_id == device.id).count() == history[1]
    assert _register(admin, None, device.hardware_id).status_code == 409
    audit = db.query(AuditLog).filter(AuditLog.entity_id == str(device.id), AuditLog.user_id == admin.user.id).all()
    assert any((row.details or {}).get("operation") == "DEPROVISION_REQUESTED" for row in audit)

    with pytest.raises(DeviceLifecycleError):
        request_deprovision(db, device)                            # RETIRED je konečný
    db.rollback()
    with pytest.raises(DeviceLifecycleError):
        begin_provisioning(db, device)
    db.rollback()


def test_retired_device_receives_no_display_updates_or_commands(db, world, io):
    _deprovision(db, world.device)
    io.calls.clear()
    _sql(db, "UPDATE esl_devices SET assigned_product_id = :p, delivery_retry_after = NULL WHERE id = :id",
         p=world.product.id, id=world.device.id)
    item = _update(db, world)
    assert item.status == JobStatus.FAILED and item.hardware_operation_id is None and "RETIRED" in item.last_error
    identify = _command(db, world.device)
    hw_ops.run_operation(db, identify)
    assert (_op(db, identify).status, _op(db, identify).failure_code) == ("FAILED", "DEVICE_RETIRED")
    assert io.calls == []


def test_deprovision_cancels_pending_display_work_and_blocks_new(db, world, io):
    item, display_operation = _prepare(db, world)
    operation = request_deprovision(db, world.device)
    db.commit()
    db.refresh(item)
    assert world.device.lifecycle_status == "DEPROVISIONING" and _op(db, operation.id).status == "QUEUED"
    assert (_op(db, display_operation).status, _op(db, display_operation).failure_code) == ("CANCELLED", "DEVICE_DEPROVISIONING")
    assert item.status == JobStatus.CANCELLED and io.calls == []
    with pytest.raises(DeviceLifecycleError):
        request_deprovision(db, world.device)                      # vyřazení už probíhá
    db.rollback()
    assert _update(db, world).status == JobStatus.FAILED and len(io.submits) == 0


def test_deprovision_failure_preserves_diagnostics(db, world, io, monkeypatch):
    monkeypatch.setattr(SimulatorAdapter, "_deprovision", lambda self, route, hardware_id: simulator_module._Result(
        OutcomeClass.REJECTED_PERMANENT, "LOCKED_BY_VENDOR", "Zařízení nelze odhlásit"))
    operation = _deprovision(db, world.device)
    assert (operation.status, operation.failure_class, operation.failure_code) == ("FAILED", "DEVICE_REJECTED", "LOCKED_BY_VENDOR")
    assert world.device.lifecycle_status == "DEPROVISIONING" and world.device.retired_at is None
    assert _attempts(db, operation.id)[0].safe_message == "Zařízení nelze odhlásit"
    monkeypatch.undo()
    assert _deprovision(db, world.device).status == "CONFIRMED" and world.device.lifecycle_status == "RETIRED"


def test_unknown_deprovision_outcome_is_verified_first(db, world, io, monkeypatch):
    real = SimulatorAdapter._deprovision

    def removed_but_no_answer(self, route, hardware_id):
        real(self, route, hardware_id)
        return simulator_module._Result(OutcomeClass.UNKNOWN_OUTCOME, "TIMEOUT", "Odpověď nedorazila")

    monkeypatch.setattr(SimulatorAdapter, "_deprovision", removed_but_no_answer)
    operation = _deprovision(db, world.device)
    assert io.kinds() == ["submit", "query"] and operation.status == "CONFIRMED"    # provider zařízení už nezná
    assert world.device.lifecycle_status == "RETIRED" and len(io.submits) == 1


# ============================================================================ ČTECÍ API + RBAC

_SECRET_MARKERS = ("lease_token", "lease_owner", "parameters", "credential", "image_base64", "render_fingerprint",
                   "idempotency_key", "password", "secret")


def test_operation_read_api_lists_filters_and_details(db, world, admin, io):
    item = _update(db, world)
    identify = _command(db, world.device)
    operation_id = str(item.hardware_operation_id)
    base = {"device_id": str(world.device.id)}

    def listing(**params):
        response = client.get("/api/hardware-operations", params={**base, **params}, headers=admin.headers)
        assert response.status_code == 200
        return response.json()

    page = listing()
    assert (page["total"], page["limit"], page["offset"]) == (2, 50, 0)
    assert [row["id"] for row in page["items"]] == [str(identify), operation_id]  # nejnovější první
    assert listing(kind="SET_DISPLAY")["items"][0]["id"] == operation_id and listing(kind="PROVISION")["total"] == 0
    assert listing(status="CONFIRMED")["total"] == 1 and listing(status="QUEUED")["total"] == 1
    assert listing(store_id=str(world.store.id))["total"] == 2 and listing(provider_connection_id=str(world.cid))["total"] == 2
    assert listing(provider_connection_id=str(uuid.uuid4()))["total"] == 0
    assert [row["id"] for row in listing(limit=1, offset=1)["items"]] == [operation_id]
    for bad in ({"kind": "TELEPORT"}, {"status": "DONE"}, {"limit": 0}, {"limit": 201}, {"offset": -1}):
        assert client.get("/api/hardware-operations", params=bad, headers=admin.headers).status_code == 422

    detail = client.get(f"/api/hardware-operations/{operation_id}", headers=admin.headers).json()
    assert (detail["status"], detail["kind"], detail["attempt_count"], detail["leased"]) == ("CONFIRMED", "SET_DISPLAY", 1, False)
    assert detail["desired_fingerprint"] == world.device.desired_fingerprint
    assert [(a["attempt_number"], a["attempt_kind"], a["outcome_class"]) for a in detail["attempts"]] == [
        (1, "SUBMIT", "ACCEPTED"), (2, "QUERY", "CONFIRMED")]
    assert detail["attempts"][0]["adapter_key"] == "simulator" and detail["attempts"][0]["send_boundary_at"]
    serialized = json.dumps({"detail": detail, "page": page}).lower()
    assert not [marker for marker in _SECRET_MARKERS if marker in serialized]
    assert client.get("/api/hardware-operations", headers={}).status_code in (401, 403)


def test_operation_read_api_enforces_tenant_and_store_scope(db, world, tenant, store, io):
    item = _update(db, world)
    storeless_device = _business_device(db, tenant, product=_product(db, tenant))
    storeless = _command(db, storeless_device)
    operation_id = item.hardware_operation_id
    other_store = Store(tenant_id=tenant.id, name="Jiná prodejna", city="Ostrava")
    db.add(other_store)
    db.commit()
    insider = _auth(_user(db, tenant, RoleName.READ_ONLY, stores=[store]))
    outsider = _auth(_user(db, tenant, RoleName.STORE_MANAGER, stores=[other_store]))
    other_tenant = Tenant(name="Cizí", slug=f"api-{uuid.uuid4().hex[:8]}")
    db.add(other_tenant)
    db.commit()
    foreigner = _auth(_user(db, other_tenant, RoleName.TENANT_ADMIN))
    admin = _auth(_user(db, tenant, RoleName.TENANT_ADMIN))

    def ids(headers, **params):
        response = client.get("/api/hardware-operations", params=params, headers=headers)
        return response.status_code, {row["id"] for row in response.json().get("items", [])} if response.status_code == 200 else None

    assert ids(admin)[1] >= {str(operation_id), str(storeless)}                  # tenant admin vidí i zařízení bez prodejny
    assert ids(insider) == (200, {str(operation_id)})                            # jen své prodejny, bez storeless
    assert ids(outsider) == (200, set())
    assert ids(outsider, store_id=str(store.id)) == (200, set())  # 8A-2B-12A: prodejna mimo rozsah = prázdný výsledek jako u neexistující (dřív 403)
    assert ids(foreigner) == (200, set())                                        # cizí tenant nevidí nic
    assert client.get(f"/api/hardware-operations/{operation_id}", headers=insider).status_code == 200
    assert client.get(f"/api/hardware-operations/{operation_id}", headers=outsider).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
    assert client.get(f"/api/hardware-operations/{storeless}", headers=insider).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
    assert client.get(f"/api/hardware-operations/{operation_id}", headers=foreigner).status_code == 404
    assert client.get(f"/api/hardware-operations/{uuid.uuid4()}", headers=admin).status_code == 404


def test_device_api_exposes_lifecycle(db, world, admin):
    body = client.get(f"/api/esl/{world.device.id}", headers=admin.headers).json()
    assert body["lifecycle_status"] == "ACTIVE"


# ============================================================================ TRANSAKČNÍ STRÁŽ

def test_prepared_io_refuses_to_run_inside_an_open_transaction(db, world):
    device = db.get(ESLDevice, world.device.id)
    prepared = compat.prepare_device_io(device)
    assert db.in_transaction()
    with pytest.raises(compat.AdapterIOInTransactionError):
        prepared.query()
    with pytest.raises(compat.AdapterIOInTransactionError):
        prepared.submit(SubmitRequest("r", OperationKind.IDENTIFY, prepared.target))
    db.commit()
    assert prepared.query().known is True
    assert prepared.submit(SubmitRequest("r", OperationKind.IDENTIFY, prepared.target)).accepted
    assert "ESLDevice" not in {type(value).__name__ for value in (getattr(prepared, slot) for slot in prepared.__slots__)}


def test_every_normal_hardware_path_runs_its_io_outside_database_transactions(db, world, tenant, store, admin, io):
    """PASS GATE: SET_DISPLAY, PROVISION, IDENTIFY, ruční VERIFY i periodický poll."""
    assert _update(db, world).status == JobStatus.SUCCESS                                          # SET_DISPLAY + ověření
    assert _register(admin, store).status_code == 201                                              # PROVISION
    assert client.post(f"/api/esl/{world.device.id}/identify", headers=admin.headers).json()["success"]
    assert client.post(f"/api/esl/{world.device.id}/refresh-status", headers=admin.headers).status_code == 200
    _poll(db, world)                                                                               # periodický dotaz
    _set_price(db, world, "44.00")
    assert client.post(f"/api/esl/{world.device.id}/update", headers=admin.headers).status_code == 200
    assert [kind for name, kind in io.calls if name == "submit"] == ["DISPLAY_UPDATE", "PROVISION", "IDENTIFY", "DISPLAY_UPDATE"]
    assert io.kinds().count("query") == 4 and len(io.calls) == 8
    assert io.open_transactions == [0] * 8


def test_guard_detects_a_foreign_transaction_on_the_calling_thread(db, world, io):
    """Stráž není jen formální: cizí otevřená transakce téhož vlákna je při I/O vidět."""
    item, operation_id = _prepare(db, world)
    with SessionLocal() as bystander:
        bystander.execute(text("SELECT 1"))                      # otevřená transakce v tomtéž vlákně
        hw_ops.run_operation(db, operation_id)
        bystander.rollback()
    assert io.open_transactions and all(count == 1 for count in io.open_transactions) and not io.clean()


def test_application_code_never_calls_adapters_directly():
    """Jedna trvalá cesta: mimo compat.py nikdo nevolá přímé I/O funkce ani `adapter.submit/query`.
    Výjimky jsou jen READ-ONLY: ruční probe konektivity ve správě infrastruktury a (8A-2B-8) health service —
    probe gateway (observe_health) a read-only zkouška circuitu (observe_health, případně query jednoho zařízení)."""
    direct, raw = [], []
    for path in _APP.rglob("*.py"):
        if path.name == "compat.py":
            continue
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if not isinstance(node, ast.Call):
                continue
            name = getattr(node.func, "id", None) or getattr(node.func, "attr", None)
            if name in {"run_device_command", "submit_display_update", "query_device"}:
                direct.append(f"{path.relative_to(_APP)}:{node.lineno}")
            if (name in {"submit", "query", "observe_health"} and isinstance(node.func, ast.Attribute)
                    and isinstance(node.func.value, ast.Name) and node.func.value.id == "adapter"):
                raw.append(f"{path.relative_to(_APP).as_posix()}:{name}")
    assert direct == []
    assert sorted(set(raw)) == [
        "services/gateway_health_service.py:observe_health", "services/gateway_health_service.py:query",
        "services/hardware_admin_service.py:observe_health",
    ]


# ========================================================================================= SQL

def _count_statements(run) -> list[str]:
    statements = []

    def record(_conn, _cursor, statement, _parameters, _context, _many):
        statements.append(statement)

    event.listen(engine, "before_cursor_execute", record)
    try:
        run()
    finally:
        event.remove(engine, "before_cursor_execute", record)
    return statements


def test_bulk_update_has_no_per_item_topology_or_render_lookups(db, world, tenant, store):
    devices = [world.device] + [_business_device(db, tenant, product=world.product, store=store) for _ in range(7)]
    job = create_update_job(db, tenant_id=tenant.id, device_ids=[d.id for d in devices], requested_by=None, reason="BULK")
    statements = _count_statements(lambda: process_update_job(db, job))
    items = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).all()
    assert all(item.status == JobStatus.SUCCESS for item in items) and len(items) == 8
    topology = [s for s in statements if "FROM esl_provider_connections" in s or ("FROM gateways" in s and "SKIP LOCKED" not in s)]
    assert len(topology) <= 2                                    # snímek topologie session, ne dotaz na položku
    # 8A-2B-6P: render, operace a pokus vznikají jedním příkazem (`insert_rows`), takže se počítá výskyt
    # INSERTu v příkazu, ne jeho začátek. Pořád právě jeden render a jedna operace na položku.
    assert sum(s.count("INSERT INTO esl_renders") for s in statements) == 8
    assert sum(s.count("INSERT INTO hardware_operations ") for s in statements) == 8
    selects = [s for s in statements if s.lstrip().upper().startswith("SELECT")]
    print(f"\n[8A-2B-6 SQL] bulk update: {len(statements) / 8:.1f} statements/item, {len(selects) / 8:.1f} SELECT/item")
    assert len(selects) / 8 <= 28, len(selects) / 8             # strop dotazů na položku (regresní pojistka)
    # 8A-2B-6P (NF-35): strop VŠECH příkazů na položku — běžná úspěšná položka jich potřebuje 20
    # (2 zámky, 8 příprava, 8 finalizace + režie jobu); 2B-6 jich před opravou potřebovalo 43.
    assert len(statements) / 8 <= 25, len(statements) / 8


def test_poll_adds_no_operation_or_topology_query_per_device(db, world, tenant, store):
    devices = [world.device] + [_business_device(db, tenant, product=world.product, store=store) for _ in range(4)]
    job = create_update_job(db, tenant_id=tenant.id, device_ids=[d.id for d in devices], requested_by=None)
    process_update_job(db, job)
    tenant_id, device_ids = tenant.id, [d.id for d in devices]
    db.rollback()
    result = {}

    def poll_batch():  # stejné kroky jako worker._poll_all_devices pro jednu dávku
        prepared = worker._prepare_batch_observations(db, device_ids)
        for device_id in device_ids:
            worker.poll_one_device(db, tenant_id, device_id, result, prepared=prepared[device_id])

    statements = _count_statements(poll_batch)
    assert not result.get("errors")
    assert not [s for s in statements if "hardware_operations" in s]      # ustálený stav: žádný dotaz na operace
    assert len([s for s in statements if "FROM esl_provider_connections" in s or "FROM gateways" in s]) <= 2
    per_device = (len(statements) - 3) / len(device_ids)                  # 1 SELECT dávky + 2 dotazy topologie
    assert per_device <= 4, per_device                                    # zámek zařízení, incidenty, UPDATE (+ rezerva)


# ============================================================ 8A-2B-6P: MÉNĚ TRANSAKCÍ, STEJNÁ BEZPEČNOST

def _job_for(db, world) -> tuple[ESLUpdateJob, ESLUpdateJobItem]:
    job = create_update_job(db, tenant_id=world.tenant.id, device_ids=[world.device.id], requested_by=None, reason="TEST")
    return job, db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).one()


def test_update_item_makes_operation_lease_and_send_boundary_durable_before_io(db, world, io):
    """Příprava položky převezme krok ve SVÉ transakci. V okamžiku volání adaptéru je v PostgreSQL (viděno
    jinou session) desired obsah, operace SUBMITTED s lease, pokus s hranicí odeslání i odkaz z položky."""
    device_id, seen = world.device.id, {}

    def committed_state(operation, _payload):
        if operation != "submit" or seen:
            return
        with SessionLocal() as other:
            op = other.query(HardwareOperation).filter(HardwareOperation.device_id == device_id).one()
            attempt = other.query(HardwareOperationAttempt).filter(HardwareOperationAttempt.operation_id == op.id).one()
            device = other.get(ESLDevice, device_id)
            item = other.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.hardware_operation_id == op.id).one()
            render = other.get(ESLRender, op.render_id)
            seen.update(
                status=op.status, leased=op.lease_token is not None and op.lease_expires_at > _now(),
                attempt_count=op.attempt_count, attempt=(attempt.attempt_kind, attempt.attempt_number, attempt.lease_token == op.lease_token),
                boundary=attempt.send_boundary_at is not None, finished=attempt.finished_at,
                desired=(device.desired_version, device.desired_fingerprint == op.desired_fingerprint),
                item=(item.status, item.render_id == op.render_id), render=render is not None and render.canonical_artifact_id == op.canonical_artifact_id
                and op.wire_artifact_id is not None and render.image_base64 is None,
            )

    io.hooks.append(committed_state)
    item = _update(db, world)
    assert seen == dict(
        status="SUBMITTED", leased=True, attempt_count=1, attempt=("SUBMIT", 1, True), boundary=True, finished=None,
        desired=(1, True), item=(JobStatus.PROCESSING, True), render=True,
    )
    assert io.kinds() == ["submit", "query"] and io.clean()
    operation = _op(db, item.hardware_operation_id)
    assert (operation.status, operation.lease_token, item.status) == ("CONFIRMED", None, JobStatus.SUCCESS)
    assert _trail(db, operation.id) == [("SUBMIT", "ACCEPTED"), ("QUERY", "CONFIRMED")]
    assert [a.attempt_number for a in _attempts(db, operation.id)] == [1, 2]


def test_crash_after_the_merged_commit_before_the_adapter_call_is_verified_not_resent(db, world, io, monkeypatch):
    """Zadání 24: SUBMITTED je commitnuté spolu s operací, proces spadne DŘÍV, než adaptér vůbec zavolá.
    Recovery nepředpokládá, že nic neodešlo: nejdřív ověří (zbytečně), odešle až po doloženém nezdaru."""
    _update(db, world)                 # displej drží starší obsah -> readback má s čím srovnávat
    _set_price(db, world, "27.00")
    real_submit = SimulatorAdapter.submit

    def dies_before_sending(self, context, requests):
        raise _Crash()

    monkeypatch.setattr(SimulatorAdapter, "submit", dies_before_sending)
    job, item = _job_for(db, world)
    with pytest.raises(_Crash):
        process_job_item(db, job, item)
    db.rollback()
    monkeypatch.setattr(SimulatorAdapter, "submit", real_submit)
    io.calls.clear()

    db.refresh(item)
    operation = _op(db, item.hardware_operation_id)
    assert (operation.status, operation.attempt_count, item.status) == ("SUBMITTED", 1, JobStatus.PROCESSING)
    assert operation.lease_token is not None
    crashed = _attempts(db, operation.id)[0]
    assert crashed.send_boundary_at is not None and crashed.finished_at is None
    assert hw_ops.run_operation(db, operation.id).steps == 0     # lease drží: nikdo jiný se nedostane
    _expire_lease(db, operation.id)

    assert recover_hardware_operations(db)["dispatched"] == 1
    operation = _op(db, operation.id)
    assert io.kinds() == ["query"] and (operation.status, operation.failure_code) == ("RETRY_WAIT", "NOT_APPLIED")
    _make_due(db, operation.id)
    run_operation_and_settle(db, operation.id)
    db.refresh(item)
    assert io.kinds() == ["query", "submit", "query"] and len(io.submits) == 1
    assert (_op(db, operation.id).status, item.status) == ("CONFIRMED", JobStatus.SUCCESS)


def test_crash_during_inline_verification_keeps_submitted_and_recovery_verifies(db, world, io, monkeypatch):
    """Synchronní provider: výsledek odeslání a jeho ověření se zapisují jedním commitem. Pád mezi nimi tedy
    vypadá jako pád těsně po odeslání — operace je SUBMITTED s lease a dalším krokem je dotaz, ne odeslání."""
    real_query = SimulatorAdapter.query

    def dies_while_reading(self, context, targets, *, fresh=True):
        raise _Crash()

    monkeypatch.setattr(SimulatorAdapter, "query", dies_while_reading)
    job, item = _job_for(db, world)
    with pytest.raises(_Crash):
        process_job_item(db, job, item)
    db.rollback()
    monkeypatch.setattr(SimulatorAdapter, "query", real_query)

    db.refresh(item)
    operation = _op(db, item.hardware_operation_id)
    assert (operation.status, operation.attempt_count, operation.accepted_at) == ("SUBMITTED", 1, None)
    assert operation.lease_token is not None and item.status == JobStatus.PROCESSING
    assert _trail(db, operation.id) == [("SUBMIT", None)] and io.kinds() == ["submit"]
    _expire_lease(db, operation.id)

    run_operation_and_settle(db, operation.id)
    db.refresh(item)
    assert io.kinds() == ["submit", "query"] and len(io.submits) == 1     # žádné druhé odeslání
    assert _trail(db, operation.id) == [("SUBMIT", None), ("QUERY", "CONFIRMED")]
    assert (_op(db, operation.id).status, item.status) == ("CONFIRMED", JobStatus.SUCCESS)


def test_asynchronous_provider_commits_the_submit_result_before_verification(db, world, io, monkeypatch):
    """Sloučený zápis platí jen pro synchronního providera. Asynchronní (výsledek odeslání nese identitu, na
    kterou se teprve čeká) má výsledek odeslání trvalý DŘÍV, než se čeká na dotaz."""
    descriptor = simulator_module._DESCRIPTOR
    monkeypatch.setattr(simulator_module, "_DESCRIPTOR", dataclasses.replace(
        descriptor, capabilities=dataclasses.replace(descriptor.capabilities, supports_async_operations=True)))

    def dies_while_reading(self, context, targets, *, fresh=True):
        raise _Crash()

    monkeypatch.setattr(SimulatorAdapter, "query", dies_while_reading)
    job, item = _job_for(db, world)
    with pytest.raises(_Crash):
        process_job_item(db, job, item)
    db.rollback()

    db.refresh(item)
    operation = _op(db, item.hardware_operation_id)
    assert (operation.status, operation.attempt_count, item.status) == ("ACCEPTED", 1, JobStatus.SUCCESS)
    assert operation.accepted_at is not None and operation.lease_token is not None   # dotaz drží lease dál
    assert _trail(db, operation.id) == [("SUBMIT", "ACCEPTED"), ("QUERY", None)]


def test_run_operation_claims_and_crosses_the_boundary_in_one_commit(db, world, io):
    """Executor (Celery task, recovery, příkaz operátora): claim + hranice odeslání jedním commitem —
    v okamžiku volání adaptéru je operace SUBMITTED a celý běh stojí dvě transakce."""
    _item, operation_id = _prepare(db, world)
    seen, commits = [], []

    def status_at_io(operation, _payload):
        if operation == "submit":
            with SessionLocal() as other:
                seen.append(other.get(HardwareOperation, operation_id).status)

    def count(_connection):
        commits.append(threading.get_ident())

    io.hooks.append(status_at_io)
    caller = threading.get_ident()
    event.listen(engine, "commit", count)
    try:
        run = run_operation_and_settle(db, operation_id)
    finally:
        event.remove(engine, "commit", count)
    assert seen == ["SUBMITTED"] and (run.status, run.submits, run.queries) == ("CONFIRMED", 1, 1)
    assert commits.count(caller) == 3            # claim + hranice, finalizace, přepočet stavu jobu
    assert _trail(db, operation_id) == [("SUBMIT", "ACCEPTED"), ("QUERY", "CONFIRMED")] and io.clean()


def test_blocked_boundary_with_merged_claim_never_reaches_hardware(db, world, io):
    """Hranici, kterou něco blokuje, claim nepřekročí: operace jde přes DISPATCHING rovnou do výsledku,
    pokus nemá `send_boundary_at` a rozpočet odeslání se nečerpá."""
    _item, operation_id = _prepare(db, world)
    _sql(db, "UPDATE esl_provider_connections SET admin_state = 'DISABLED' WHERE id = :c", c=world.cid)
    try:
        compat.invalidate_topology_cache(db)
        claim = hw_ops.claim_operation(db, operation_id, cross_boundary=True)
        assert claim.blocked is not None and claim.request is None
        assert (_op(db, operation_id).status, _op(db, operation_id).attempt_count) == ("DISPATCHING", 0)
        hw_ops._submit_step(db, claim, hw_ops.RunResult(operation_id), actor_user_id=None, inline_verify=True)
    finally:
        _sql(db, "UPDATE esl_provider_connections SET admin_state = 'ENABLED' WHERE id = :c", c=world.cid)
    operation, attempt = _op(db, operation_id), _attempts(db, operation_id)[0]
    assert io.calls == [] and (operation.status, operation.failure_class, operation.attempt_count) == ("FAILED", "ADMIN_DISABLED", 0)
    assert attempt.send_boundary_at is None and attempt.finished_at is not None


def test_coalescing_while_an_earlier_generation_is_in_flight_from_the_update_path(db, world, io):
    """Zadání 28: generace 1 převzatá a odeslaná přímo z přípravy položky; během I/O přijde nový obsah.
    Výsledek generace 1 je jen důkaz, položky obou požadavků skončí na obsahu generace 2."""
    device_id, tenant_id, product_id, changed = world.device.id, world.tenant.id, world.product.id, {}

    def desired_changes_during_io(operation, _request):
        if operation != "submit" or changed:
            return
        changed["done"] = True
        with SessionLocal() as other:
            other.get(Product, product_id).base_price = Decimal("38.00")
            other.commit()
            job = create_update_job(other, tenant_id=tenant_id, device_ids=[device_id], requested_by=None)
            new_item = other.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).one()
            changed["operation_id"] = prepare_display_update(other, job, new_item)
            changed["item_id"] = new_item.id

    io.hooks.append(desired_changes_during_io)
    first = _update(db, world)
    operation = _op(db, first.hardware_operation_id)
    assert changed["operation_id"] == operation.id and len(_ops(db, device_id, "SET_DISPLAY")) == 1
    assert [(a.attempt_kind, a.generation, a.outcome_class) for a in _attempts(db, operation.id)] == [
        ("SUBMIT", 1, "ACCEPTED"), ("SUBMIT", 2, "ACCEPTED"), ("QUERY", 2, "CONFIRMED")]
    assert [r.idempotency_key for r in io.requests] == [f"{operation.id.hex}:1", f"{operation.id.hex}:2"]
    assert (operation.status, operation.generation, operation.attempt_count) == ("CONFIRMED", 2, 1)
    second = db.get(ESLUpdateJobItem, changed["item_id"])
    db.refresh(second)
    assert (first.status, second.status) == (JobStatus.SUCCESS, JobStatus.SUCCESS)
    assert world.device.display_sync_state == "IN_SYNC" and world.device.confirmed_fingerprint == operation.desired_fingerprint


def test_update_cost_is_two_transactions_and_flat_sql_per_item(db, world, tenant, store):
    """Zadání 19 + 21: SQL i transakce rostou lineárně a přírůstek na položku je pevný — 2 transakce
    (příprava + finalizace) a nejvýš 23 příkazů; žádný dotaz na topologii ani render na položku.
    8A-2B-7: +2 příkazy na položku proti 8A-2B-6P (21) = vstupní kontrola dispatcheru před převzetím kroku —
    advisory zámek rozpočtů a jeden agregát aktivních operací + circuitů trasy."""
    def cost(count: int) -> tuple[int, int, list[str]]:
        devices = [_business_device(db, tenant, product=world.product, store=store) for _ in range(count)]
        job = create_update_job(db, tenant_id=tenant.id, device_ids=[d.id for d in devices], requested_by=None, reason="SCALE")
        commits = []

        def count_commit(_connection):
            commits.append(1)

        event.listen(engine, "commit", count_commit)
        try:
            statements = _count_statements(lambda: process_update_job(db, job))
        finally:
            event.remove(engine, "commit", count_commit)
        assert {i.status for i in db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id)} == {JobStatus.SUCCESS}
        return len(statements), len(commits), statements

    cost(1)                                       # zahřátí: snímek topologie session
    small_sql, small_commits, _ = cost(2)
    large_sql, large_commits, statements = cost(12)
    per_item_sql, per_item_commits = (large_sql - small_sql) / 10, (large_commits - small_commits) / 10
    print(f"\n[8A-2B-6P SQL] update: {per_item_sql:.1f} statements/item, {per_item_commits:.1f} transactions/item "
          f"(1 job: {small_sql - 2 * per_item_sql:.0f} statements overhead)")
    assert per_item_commits == 2, per_item_commits
    assert per_item_sql <= 23, per_item_sql
    assert not [s for s in statements if "FROM esl_provider_connections" in s or "FROM gateways" in s]
    assert not [s for s in statements if "FROM esl_renders" in s]          # payload jde z paměti, ne z DB
    assert sum(s.count("INSERT INTO hardware_operation_attempts") for s in statements) == 24   # SUBMIT + QUERY
