"""
8A-2B-2 — simulátor na Adapter Contract v2, přechodná (legacy) vrstva a oddělení business kódu.

SIMULATOR V2 · V1 KOMPATIBILITA · LEGACY KONTEXT · REGISTRY · BUSINESS SEPARACE · N+1 · API

Obecné vlastnosti kontraktu ověřuje conformance kit (tests/adapter_conformance.py); tady je to, co
je specifické pro simulátor a pro napojení stávajícího update toku.

Spouštění: `docker compose exec backend python -m pytest tests/test_8a2b2_adapter_v2.py -v`
"""
import ast
import base64
import dataclasses
import hashlib
import json
import uuid
from decimal import Decimal
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import event, text

from adapter_conformance import _png, confirmed_content, content_image, fingerprint_of
from app.adapters.esl import registry as v1_registry
from app.adapters.esl.simulator import _REDIS_KEY_PREFIX, SimulatorAdapter, _redis_client, _VirtualDevice
from app.db.session import engine
from app.hardware import compat
from app.hardware.compat import build_device_target, query_device
from app.hardware.content_fingerprint import content_fingerprint
from app.hardware.contracts import (
    AdapterContext, AdapterDescriptor, CanonicalImage, ConfirmationLevel, DeviceTarget, EncodedPayload, ESLAdapterV2,
    OperationKind, OutcomeClass, ProviderCapabilities, QueryResult, SubmitOutcome, SubmitRequest,
)
from app.hardware.registry import UnknownAdapterError, get_adapter_v2, register_adapter
from app.main import app
from app.models.auth import RoleName
from app.models.esl import ESLDevice, ESLStatus, ESLUpdateJobItem, JobStatus, SyncStatus, TemplateRole
from app.models.hardware_operation import HardwareOperation
from app.services.esl_update_service import create_update_job, process_job_item, process_update_job
from test_process_job_item_effective_pricing import _device as _business_device
from test_process_job_item_effective_pricing import _product, _template
from test_recovery_2 import _auth, _user

client = TestClient(app, raise_server_exceptions=False)
PNG = _png()
PNG_SHA = hashlib.sha256(PNG).hexdigest()


def _sim() -> SimulatorAdapter:
    return get_adapter_v2("simulator")


def _context(tenant_id=None) -> AdapterContext:
    return AdapterContext(tenant_id=tenant_id or uuid.uuid4(), adapter_key="simulator", legacy=True)


def _command(target: DeviceTarget, kind: OperationKind) -> SubmitOutcome:
    return _sim().submit(_context(), [SubmitRequest(uuid.uuid4().hex, kind, target)])[0]


def _provisioned() -> DeviceTarget:
    target = DeviceTarget(hardware_id=f"V2-{uuid.uuid4().hex[:12]}", store_id=uuid.uuid4())
    assert _command(target, OperationKind.PROVISION).accepted
    return target


def _display(target: DeviceTarget, *, content: float | None = None, data: bytes = PNG) -> SubmitOutcome:
    """`content` = rozlišitelný obsah (content_image); bez něj se pošle výchozí PNG."""
    data = content_image(content) if content is not None else data
    request = SubmitRequest(
        request_id=uuid.uuid4().hex, kind=OperationKind.DISPLAY_UPDATE, target=target,
        payload=_sim().encode(CanonicalImage(data, "PNG", 296, 128)),
    )
    return _sim().submit(_context(), [request])[0]


def _query(target: DeviceTarget, *, fresh: bool = True) -> QueryResult:
    return _sim().query(_context(), [target], fresh=fresh)[0]


# --- SIMULATOR V2: deklarace a encode -----------------------------------------------------------

def test_simulator_declares_only_what_it_actually_does():
    descriptor = _sim().describe()
    capabilities = descriptor.capabilities
    assert (descriptor.adapter_key, descriptor.contract_version) == ("simulator", 2)
    declared = {f.name: getattr(capabilities, f.name) for f in dataclasses.fields(capabilities) if f.name.startswith("supports_")}
    assert declared == {
        "supports_batch_submit": False, "supports_async_operations": False, "supports_operation_id": False,
        "supports_idempotency_key": False, "supports_status_query": True, "supports_readback": True,
        "supports_webhooks": False, "supports_discovery": False, "supports_health_observation": True,
        "supports_gateway_query": True,   # 8A-SCALE-1G: stav celé gateway jedním MGET
    }
    assert capabilities.max_confirmation_level is ConfirmationLevel.DISPLAY_CONFIRMED
    assert capabilities.supported_operations == {
        OperationKind.PROVISION, OperationKind.DEPROVISION, OperationKind.DISPLAY_UPDATE, OperationKind.IDENTIFY,
        OperationKind.REBOOT,
    }
    assert not capabilities.supports(OperationKind.FIRMWARE_UPDATE)
    assert capabilities.supported_payload_formats == ("PNG",)
    assert capabilities.max_batch_size is None and capabilities.rate_limit is None and dict(capabilities.extensions) == {}


def test_simulator_encode_is_png_pass_through():
    payload = _sim().encode(CanonicalImage(PNG, "PNG", 296, 128))
    assert (payload.data, payload.format, payload.checksum) == (PNG, "PNG", PNG_SHA)
    with pytest.raises(ValueError):
        _sim().encode(CanonicalImage(b"\x00", "BMP", 1, 1))


# --- SIMULATOR V2: submit -----------------------------------------------------------------------

def test_successful_update_is_accepted_not_confirmed():
    """Submit jen PŘIJME příkaz. Zobrazení dokládá až readback — i když simulátor obsah hned aplikuje."""
    outcome = _display(_provisioned(), content=12.5)
    assert outcome.outcome_class is OutcomeClass.ACCEPTED
    assert outcome.confirmation_level is ConfirmationLevel.DEVICE_ACKNOWLEDGED
    assert outcome.error_code is None and outcome.provider_operation_id is None


def test_offline_device_is_unreachable():
    target = _provisioned()
    _sim().set_online(target.hardware_id, False)
    outcome = _display(target, content=1.0)
    assert (outcome.outcome_class, outcome.error_code) == (OutcomeClass.UNREACHABLE, "DEVICE_OFFLINE")
    assert outcome.confirmation_level is ConfirmationLevel.NONE


def test_temporary_failure_is_transient_and_recovers():
    target = _provisioned()
    _sim().set_fail_next_n_updates(target.hardware_id, 1)
    failed, retried = _display(target, content=2.0), _display(target, content=2.0)
    assert (failed.outcome_class, failed.error_code) == (OutcomeClass.REJECTED_TRANSIENT, "UPDATE_REJECTED")
    assert retried.outcome_class is OutcomeClass.ACCEPTED


def test_legacy_one_shot_failure_is_transient():
    target = _provisioned()
    _sim().force_next_update_failure(target.hardware_id)
    assert _display(target, content=2.0).outcome_class is OutcomeClass.REJECTED_TRANSIENT


def test_always_fail_is_permanent():
    target = _provisioned()
    _sim().set_always_fail(target.hardware_id, True)
    outcomes = [_display(target, content=3.0) for _ in range(2)]
    assert {(o.outcome_class, o.error_code) for o in outcomes} == {(OutcomeClass.REJECTED_PERMANENT, "UPDATE_REJECTED")}


def test_batch_shaped_submit_is_processed_per_request():
    targets = [_provisioned() for _ in range(3)]
    _sim().set_online(targets[1].hardware_id, False)
    requests = [
        SubmitRequest(f"req-{i}", OperationKind.DISPLAY_UPDATE, target, payload=EncodedPayload(PNG, "PNG", PNG_SHA))
        for i, target in enumerate(targets)
    ]
    outcomes = _sim().submit(_context(), requests)
    assert [o.request_id for o in outcomes] == ["req-0", "req-1", "req-2"]
    assert [o.outcome_class for o in outcomes] == [OutcomeClass.ACCEPTED, OutcomeClass.UNREACHABLE, OutcomeClass.ACCEPTED]


def test_commands_map_to_normalized_outcomes():
    target = _provisioned()
    assert _command(target, OperationKind.IDENTIFY).message == "Zařízení bliká (simulováno)"
    _sim().set_online(target.hardware_id, False)
    assert _command(target, OperationKind.REBOOT).accepted and _query(target).reachable is True
    assert _command(target, OperationKind.DEPROVISION).accepted
    missing = _command(target, OperationKind.IDENTIFY)
    assert (missing.outcome_class, missing.error_code) == (OutcomeClass.REJECTED_PERMANENT, "DEVICE_NOT_FOUND")
    unsupported = _command(target, OperationKind.FIRMWARE_UPDATE)
    assert (unsupported.outcome_class, unsupported.error_code) == (OutcomeClass.REJECTED_PERMANENT, "NOT_SUPPORTED")


# --- SIMULATOR V2: query / readback -------------------------------------------------------------

def test_query_reports_technical_state_and_content_evidence():
    target = _provisioned()
    _display(target)
    result = _query(target)
    assert (result.outcome_class, result.known, result.reachable, result.device_status) == (OutcomeClass.CONFIRMED, True, True, "ONLINE")
    assert (result.battery_percentage, result.signal_strength) == (95, -55)
    assert result.last_seen is not None and result.last_seen.tzinfo is not None
    # Simulátor čte potvrzený obsah vlastního virtuálního displeje — proto DISPLAY_CONFIRMED.
    assert result.confirmation_level is ConfirmationLevel.DISPLAY_CONFIRMED
    assert result.content.checksum == PNG_SHA and result.content.pending is False
    assert result.content.confirmed_at is not None


def test_price_readback_is_a_compat_attribute_not_a_contract_field():
    """8A-2B-5: cena v kontraktu není vůbec — ani jako pole, ani jako atribut potvrzeného obsahu.
    Potvrzení nese jen normalizovaný otisk (jiný prostor než wire checksum)."""
    target = _provisioned()
    _display(target, content=34.9)
    result = _query(target)
    assert not hasattr(result, "price") and not hasattr(result.content, "price")
    assert dict(result.content.attributes) == {}
    assert confirmed_content(result) == fingerprint_of(34.9)
    assert result.content.checksum == hashlib.sha256(content_image(34.9)).hexdigest() != confirmed_content(result)


def test_accepted_but_not_applied_content_stays_pending_until_confirmed():
    target = _provisioned()
    _sim().set_apply_probability(target.hardware_id, 0.0)
    assert _display(target, content=9.9).outcome_class is OutcomeClass.ACCEPTED

    pending = _query(target)
    assert pending.device_status == "UPDATING" and pending.content.pending is True
    assert pending.content.checksum is None and confirmed_content(pending) is None
    assert pending.confirmation_level is ConfirmationLevel.NONE  # nic potvrzeného — žádná nadsázka

    _sim().force_apply_pending(target.hardware_id)
    confirmed = _query(target)
    assert confirmed.content.pending is False
    assert confirmed_content(confirmed) == fingerprint_of(9.9)
    assert confirmed.confirmation_level is ConfirmationLevel.DISPLAY_CONFIRMED


def test_cached_query_carries_no_content_evidence():
    target = _provisioned()
    _display(target, content=5.0)
    cached = _query(target, fresh=False)
    assert cached.content is None and cached.confirmation_level is ConfirmationLevel.NONE
    assert cached.device_status == "ONLINE"


def test_offline_and_unknown_devices_are_normalized():
    target = _provisioned()
    _sim().set_online(target.hardware_id, False)
    offline = _query(target)
    assert (offline.outcome_class, offline.error_code, offline.device_status) == (OutcomeClass.UNREACHABLE, "DEVICE_OFFLINE", "OFFLINE")
    assert offline.reachable is False and offline.signal_strength is None and offline.content is None
    assert offline.battery_percentage == 95  # poslední známá hodnota

    unknown = _query(DeviceTarget(hardware_id=f"V2-NONE-{uuid.uuid4().hex[:8]}"))
    assert (unknown.known, unknown.device_status, unknown.error_code) == (False, "UNKNOWN", "DEVICE_NOT_FOUND")


# --- V1 KOMPATIBILITA (jedna implementace, dvě projekce) ------------------------------------------

def test_legacy_update_display_and_refresh_status_keep_their_contract():
    hw, sim = f"V1-{uuid.uuid4().hex[:12]}", _sim()
    assert sim.connect(hw, {}).success is True

    result = sim.update_display(hw, PNG, "PNG", price=19.9)
    assert (result.success, result.error_code) == (True, None)
    assert result.message == "Příkaz přijat zařízením (odeslání potvrzeno, ne provedení)"

    status = sim.refresh_status(hw)
    assert status.status == "ONLINE" and (status.battery_percentage, status.signal_strength) == (95, -55)
    # 8A-SCALE-1G: simulátor obraz nedrží — potvrzený obsah dokládá checksum + otisk.
    assert set(status.reported_state) == {"price", "checksum", "content_fingerprint", "confirmed_at", "in_sync"}
    assert status.reported_state["price"] == 19.9 and status.reported_state["in_sync"] is True

    assert sim.get_status(hw).reported_state is None  # cache nikdy nenese potvrzený obsah
    assert sim.get_status("V1-does-not-exist").status == "UNKNOWN"


def test_legacy_failures_keep_error_codes_and_messages():
    hw, sim = f"V1-{uuid.uuid4().hex[:12]}", _sim()
    sim.connect(hw, {})
    sim.set_online(hw, False)
    offline = sim.update_display(hw, PNG)
    assert (offline.success, offline.error_code, offline.message) == (False, "DEVICE_OFFLINE", "Zařízení je offline, příkaz nelze doručit")
    sim.set_online(hw, True)
    sim.set_always_fail(hw, True)
    rejected = sim.update_display(hw, PNG)
    assert (rejected.success, rejected.error_code) == (False, "UPDATE_REJECTED")


def test_legacy_identify_connect_disconnect_and_capabilities():
    hw, sim = f"V1-{uuid.uuid4().hex[:12]}", _sim()
    assert sim.identify(hw).error_code == "DEVICE_NOT_FOUND"
    assert sim.connect(hw, {"tenant_id": "x"}).message == "Zařízení připojeno k simulátoru"
    assert (sim.identify(hw).success, sim.identify(hw).message) == (True, "Zařízení bliká (simulováno)")
    assert sim.get_capabilities(hw)["display"] is True
    assert sim.reboot(hw).success is True
    assert sim.disconnect(hw).success is True and sim.disconnect(hw).error_code == "DEVICE_NOT_FOUND"


def test_v1_and_v2_are_two_views_of_one_behaviour():
    target = _provisioned()
    _sim().update_display(target.hardware_id, PNG, "PNG", price=7.7)  # v1 zápis
    v1_state = _sim().refresh_status(target.hardware_id).reported_state
    assert v1_state["price"] == 7.7 and v1_state["in_sync"] is True
    assert _query(target).content.checksum == PNG_SHA                   # v2 čtení téhož displeje
    _display(target, content=8.8)                                       # v2 zápis (cenu nenese)
    v1_state = _sim().refresh_status(target.hardware_id).reported_state  # v1 čtení
    assert v1_state["checksum"] == hashlib.sha256(content_image(8.8)).hexdigest() and v1_state["price"] is None


def test_redis_key_and_stored_shape_are_unchanged():
    """Zařízení BEZ connection (legacy kontext) dál používá původní klíč; tvar stavu = pole _VirtualDevice.
    8A-SCALE-1G: kompaktní záznam (pole s výchozí hodnotou chybí) a místo obrazu checksum + otisk."""
    target = _provisioned()
    _display(target, content=1.5)
    assert _REDIS_KEY_PREFIX == "esl:simulator:device:"
    stored = json.loads(_redis_client.get(f"esl:simulator:device:{target.hardware_id}"))
    assert {"hardware_id", "last_seen"} <= set(stored) <= {f.name for f in dataclasses.fields(_VirtualDevice)}
    checksum = hashlib.sha256(content_image(1.5)).hexdigest()
    assert (stored["pending_checksum"], stored["confirmed_checksum"]) == (checksum, checksum)
    assert stored["pending_fingerprint"] == stored["confirmed_fingerprint"] == content_fingerprint(content_image(1.5))
    assert (stored.get("pending_price"), stored.get("confirmed_price"), stored.get("update_in_flight", False)) == (None, None, False)
    assert not any("image" in key for key in stored)


# --- LEGACY KONTEXT -----------------------------------------------------------------------------

@pytest.fixture()
def sql_log():
    statements: list[str] = []

    def record(conn, cursor, statement, parameters, context, executemany):
        statements.append(statement)

    event.listen(engine, "before_cursor_execute", record)
    yield statements
    event.remove(engine, "before_cursor_execute", record)


def test_legacy_context_carries_device_identity_without_touching_db(db, tenant, store, sql_log):
    """8A-2B-4: legacy builder z aplikace zmizel; DeviceTarget se dál skládá jen z řádku zařízení, bez dotazu."""
    from app.hardware import compat

    assert not hasattr(compat, "build_legacy_adapter_context")
    device = _business_device(db, tenant, store=store)
    sql_log.clear()
    target = build_device_target(device)
    assert sql_log == []
    assert (target.device_id, target.hardware_id, target.store_id) == (device.id, device.hardware_id, store.id)
    assert (target.gateway_id, target.external_device_id) == (device.gateway_id, None)
    assert (target.model.display_width, target.model.display_height) == (296, 128)


def test_legacy_context_is_per_device_not_shared(db, tenant, store):
    from test_8a2b1_domain_foundations import _other_tenant, _store

    other = _other_tenant(db)
    device_a = _business_device(db, tenant, store=store)
    device_b = _business_device(db, other, store=_store(db, other))
    from app.hardware.compat import build_adapter_context

    context_a, context_b = build_adapter_context(device_a), build_adapter_context(device_b)
    assert (context_a.tenant_id, context_b.tenant_id) == (tenant.id, other.id)
    assert build_device_target(device_a).store_id != build_device_target(device_b).store_id
    assert query_device(device_a).target.device_id == device_a.id
    assert query_device(device_b).target.device_id == device_b.id


# --- REGISTRY -----------------------------------------------------------------------------------

def test_v1_registry_is_a_view_of_the_v2_registry():
    assert v1_registry.get_adapter("simulator") is get_adapter_v2("simulator")
    assert isinstance(get_adapter_v2("simulator"), ESLAdapterV2)


def test_unknown_adapter_is_a_controlled_error():
    with pytest.raises(UnknownAdapterError) as exc:
        get_adapter_v2("no-such-adapter")
    assert isinstance(exc.value, ValueError)
    assert str(exc.value) == "Neznámý nebo nenakonfigurovaný ESL adapter_type: 'no-such-adapter'"


def test_only_working_adapters_are_registered():
    assert set(v1_registry._ADAPTERS) == {"simulator"}  # žádné atrapy budoucích výrobců


def test_v1_only_adapter_is_not_usable_through_v2():
    from app.adapters.esl.minew import MinewAdapter

    register_adapter("minew", MinewAdapter())
    try:
        with pytest.raises(UnknownAdapterError):
            get_adapter_v2("minew")
    finally:
        v1_registry._ADAPTERS.pop("minew")


# --- BUSINESS SEPARACE --------------------------------------------------------------------------

class _RecordingAdapter(ESLAdapterV2):
    """Testovací v2 adaptér BEZ readbacku — zaznamená, co mu business tok skutečně předal."""

    def __init__(self):
        self.submitted: list[tuple[AdapterContext, SubmitRequest]] = []

    def describe(self):
        return AdapterDescriptor("recorder", "Recorder", ProviderCapabilities(
            supports_batch_submit=False, supports_async_operations=False, supports_operation_id=False,
            supports_idempotency_key=False, supports_status_query=True, supports_readback=False,
            supports_webhooks=False, supports_discovery=False, supports_health_observation=False,
            max_confirmation_level=ConfirmationLevel.DEVICE_ACKNOWLEDGED,
            supported_operations=frozenset({OperationKind.DISPLAY_UPDATE}), supported_payload_formats=("PNG",),
        ))

    def encode(self, image, model=None):
        return EncodedPayload(image.data, image.format, hashlib.sha256(image.data).hexdigest())

    def submit(self, context, requests):
        self.submitted.extend((context, request) for request in requests)
        return [SubmitOutcome(r.request_id, OutcomeClass.ACCEPTED, confirmation_level=ConfirmationLevel.DEVICE_ACKNOWLEDGED)
                for r in requests]

    def query(self, context, targets, *, fresh=True):
        return [QueryResult(target=t, outcome_class=OutcomeClass.CONFIRMED, known=True, reachable=True, device_status="ONLINE")
                for t in targets]


@pytest.fixture()
def recorder():
    adapter = _RecordingAdapter()
    register_adapter("recorder", adapter)
    yield adapter
    v1_registry._ADAPTERS.pop("recorder")


def _process_one(db, tenant, device):
    job = create_update_job(db, tenant_id=tenant.id, device_ids=[device.id], requested_by=None, reason="TEST")
    item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).one()
    process_job_item(db, job, item)
    db.refresh(item)
    db.refresh(device)
    return item


@pytest.fixture()
def foreign_adapter_device(db, tenant, store):
    """Zařízení s jiným klíčem adaptéru než simulátor. Testovací DB je sdílená celou session a pozdější
    testy pollují VŠECHNA zařízení — po testu se proto klíč vrátí na registrovaný adaptér."""
    created: list[ESLDevice] = []

    def make(adapter_type: str, product) -> ESLDevice:
        device = ESLDevice(
            tenant_id=tenant.id, hardware_id=f"FA-{uuid.uuid4().hex[:8]}", adapter_type=adapter_type,
            display_width=296, display_height=128, display_colors=["black", "white"], store_id=store.id,
            assigned_product_id=product.id, status=ESLStatus.UNKNOWN,
        )
        if adapter_type in v1_registry._ADAPTERS:  # 8A-2B-4: registrovaný adaptér = skutečná povolená connection
            from app.models.hardware import ESLProviderConnection

            connection = ESLProviderConnection(tenant_id=tenant.id, name=f"conn-{uuid.uuid4().hex[:8]}", adapter_key=adapter_type,
                                               connection_mode="VENDOR_CLOUD", admin_state="ENABLED")
            db.add(connection)
            db.commit()
            device.provider_connection_id = connection.id
        db.add(device)
        db.commit()
        created.append(device)
        return device

    yield make
    db.rollback()
    for device in created:
        device.adapter_type = "simulator"
    db.commit()


def test_update_flow_treats_every_adapter_the_same(db, tenant, store, recorder, foreign_adapter_device):
    """Ne-simulátorový adaptér jde STEJNOU cestou a dostane jen technický záměr — žádné ORM/pricing objekty."""
    _template(db, tenant, "BASIC", TemplateRole.BASIC.value)
    device = foreign_adapter_device("recorder", _product(db, tenant, base_price=Decimal("42.50")))

    item = _process_one(db, tenant, device)

    (context, request), = recorder.submitted
    assert (context.tenant_id, context.adapter_key, context.legacy) == (tenant.id, "recorder", False)
    assert context.provider_connection_id == device.provider_connection_id
    # 8A-2B-6: korelační ID volání je ID pokusu trvalé operace; idempotency klíč = operace + generace cíle.
    operation = db.get(HardwareOperation, item.hardware_operation_id)
    assert context.correlation_id == request.request_id and len(request.request_id) == 32
    assert request.idempotency_key == operation.idempotency_key == f"{operation.id.hex}:1"
    assert request.kind is OperationKind.DISPLAY_UPDATE
    assert (request.target.device_id, request.target.store_id) == (device.id, store.id)
    assert request.payload.format == "PNG" and request.payload.checksum == hashlib.sha256(request.payload.data).hexdigest()
    # 8A-2B-5: žádná cena — adaptér dostává obsah a jeho normalizovaný otisk (= desired otisk zařízení).
    assert dict(request.content_attributes) == {}
    assert request.content_fingerprint == content_fingerprint(request.payload.data) == device.desired_fingerprint

    # Přijatý příkaz bez readbacku: položka SUCCESS (doručeno), obsah nepotvrzen — nikdy IN_SYNC.
    assert item.status == JobStatus.SUCCESS
    assert device.desired_price == 42.5 and device.actual_price is None
    assert device.sync_status == SyncStatus.UNKNOWN
    assert (device.display_sync_state, device.confirmed_fingerprint, device.desired_version) == ("UNCONFIRMED", None, 1)
    # applied_fingerprint je otisk obchodního ROZHODNUTÍ (jiný prostor), ne otisk obsahu.
    assert len(device.applied_fingerprint) == 64 and device.applied_fingerprint != device.desired_fingerprint


def test_unknown_adapter_in_update_flow_fails_safely(db, tenant, store, foreign_adapter_device):
    _template(db, tenant, "BASIC", TemplateRole.BASIC.value)
    device = foreign_adapter_device("no-such-adapter", _product(db, tenant))

    item = _process_one(db, tenant, device)

    assert item.status in (JobStatus.RETRYING, JobStatus.FAILED)
    # 8A-2B-4: zařízení bez connection se k adaptéru vůbec nedostane (fail closed, žádný legacy kontext).
    assert item.last_error == "Zařízení není navázané na žádnou provider connection"
    assert device.applied_fingerprint is None and device.sync_status != SyncStatus.IN_SYNC


_APP = Path(__file__).resolve().parents[1] / "app"
_BUSINESS_MODULES = (
    "services/esl_update_service.py", "services/pricing_service.py", "services/campaign_service.py",
    "services/render_service.py", "services/promotion_service.py", "services/promotion_sync.py",
    "services/sync_service.py", "worker.py",
)
_VENDOR_NAMES = {"adapter_type", "adapter_key", "vendor", "manufacturer"}


def _vendor_branch_violations(source: str) -> list[str]:
    """Porovnání podle typu adaptéru/výrobce, duck-typing adaptéru a přímé importy app.adapters."""
    found = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Compare):
            names = {getattr(operand, "attr", None) or getattr(operand, "id", None) for operand in (node.left, *node.comparators)}
            if names & _VENDOR_NAMES:
                found.append(f"řádek {node.lineno}: porovnání podle {sorted(names & _VENDOR_NAMES)}")
        elif isinstance(node, ast.Call) and getattr(node.func, "id", None) in ("hasattr", "isinstance"):
            if node.args and getattr(node.args[0], "id", None) == "adapter":
                found.append(f"řádek {node.lineno}: {node.func.id}(adapter, ...)")
        elif isinstance(node, ast.ImportFrom) and (node.module or "").startswith("app.adapters"):
            found.append(f"řádek {node.lineno}: import {node.module}")
        elif isinstance(node, ast.Import) and any(alias.name.startswith("app.adapters") for alias in node.names):
            found.append(f"řádek {node.lineno}: import app.adapters")
    return found


@pytest.mark.parametrize("module", _BUSINESS_MODULES)
def test_business_code_has_no_vendor_branch(module):
    """Pojistka proti návratu `if device.adapter_type == "simulator"` do business toku."""
    assert _vendor_branch_violations((_APP / module).read_text(encoding="utf-8")) == []


def test_vendor_branch_guard_catches_the_removed_pattern():
    removed = (
        "from app.adapters.esl.registry import get_adapter\n"
        "def f(device, image_bytes, target_price):\n"
        "    adapter = get_adapter(device.adapter_type)\n"
        "    if hasattr(adapter, 'update_display') and device.adapter_type == 'simulator':\n"
        "        return adapter.update_display(device.hardware_id, image_bytes, 'PNG', price=target_price)\n"
        "    if adapter_key in ('minew', 'hanshow'):\n"
        "        return None\n"
    )
    assert len(_vendor_branch_violations(removed)) == 4
    assert _vendor_branch_violations("def f(device):\n    return device.adapter_type  # jen čtení, žádné větvení\n") == []


def test_contract_module_does_not_depend_on_business_code():
    tree = ast.parse((_APP / "hardware/contracts.py").read_text(encoding="utf-8"))
    imported = {node.module for node in ast.walk(tree) if isinstance(node, ast.ImportFrom)}
    imported |= {alias.name for node in ast.walk(tree) if isinstance(node, ast.Import) for alias in node.names}
    assert not [name for name in imported if name and name.startswith("app")]


# --- N+1 ----------------------------------------------------------------------------------------

def test_update_batch_issues_no_connection_or_gateway_queries(db, tenant, store, sql_log):
    """Žádný dotaz na topologii NA ZAŘÍZENÍ (8A-2B-3: snímek connection jednou za session)."""
    _template(db, tenant, "BASIC", TemplateRole.BASIC.value)
    product = _product(db, tenant)
    devices = [_business_device(db, tenant, product=product, store=store) for _ in range(5)]
    job = create_update_job(db, tenant_id=tenant.id, device_ids=[d.id for d in devices], requested_by=None, reason="TEST")
    db.info.clear()
    sql_log.clear()

    process_update_job(db, job)

    assert len([s for s in sql_log if "FROM esl_provider_connections" in s]) == 1  # jednou za job, ne na zařízení
    # 8A-2B-4: lifecycle gateway jednou za job (zápis pozorování health se SKIP LOCKED není dotaz na topologii)
    assert len([s for s in sql_log if "FROM gateways" in s and "SKIP LOCKED" not in s]) == 1
    assert [s for s in sql_log if any(m in s for m in ("FROM gateway_health_transitions", "FROM esl_device_models"))] == []
    for device in devices:
        db.refresh(device)
        assert device.sync_status == SyncStatus.IN_SYNC
        assert device.device_model_id is None and device.last_seen_gateway_id is None
    assert db.execute(text("SELECT count(*) FROM esl_provider_connections WHERE tenant_id = :t"), {"t": tenant.id}).scalar() == 1
    assert db.execute(text("SELECT count(*) FROM gateways WHERE tenant_id = :t"), {"t": tenant.id}).scalar() == 1


# --- API ----------------------------------------------------------------------------------------

@pytest.fixture()
def api_world(db, tenant, store):
    _template(db, tenant, "BASIC", TemplateRole.BASIC.value)
    product = _product(db, tenant, base_price=Decimal("15.00"))
    return {"admin": _user(db, tenant, RoleName.TENANT_ADMIN),
            "device": _business_device(db, tenant, product=product, store=store)}


def test_identify_endpoint_keeps_its_contract(api_world):
    device, headers = api_world["device"], _auth(api_world["admin"])
    def contract(response) -> dict:
        # 8A-2B-6: odpověď navíc nese operation_id / status trvalé operace; původní tři pole beze změny.
        return {key: response.json()[key] for key in ("success", "message", "error_code")}

    ok = client.post(f"/api/esl/{device.id}/identify", headers=headers)
    assert ok.status_code == 200
    assert contract(ok) == {"success": True, "message": "Zařízení bliká (simulováno)", "error_code": None}
    assert ok.json()["status"] == "CONFIRMED" and ok.json()["operation_id"]

    _sim().disconnect(device.hardware_id)
    missing = client.post(f"/api/esl/{device.id}/identify", headers=headers)
    assert missing.status_code == 200
    assert contract(missing) == {"success": False, "message": "", "error_code": "DEVICE_NOT_FOUND"}
    assert missing.json()["status"] == "FAILED"


def test_update_and_refresh_status_endpoints_keep_their_contract(db, api_world):
    device, headers = api_world["device"], _auth(api_world["admin"])
    updated = client.post(f"/api/esl/{device.id}/update", headers=headers)
    assert updated.status_code == 200, updated.text

    refreshed = client.post(f"/api/esl/{device.id}/refresh-status", headers=headers)
    assert refreshed.status_code == 200
    body = refreshed.json()
    assert (body["sync_status"], body["status"], body["actual_price"], body["desired_price"]) == ("IN_SYNC", "ONLINE", 15.0, 15.0)
    assert body["battery_percentage"] == 95
    db.refresh(device)
    assert device.signal_strength == -55

    _sim().set_online(device.hardware_id, False)
    offline = client.post(f"/api/esl/{device.id}/refresh-status", headers=headers).json()
    assert (offline["status"], offline["sync_status"]) == ("OFFLINE", "UNKNOWN")
    db.refresh(device)
    assert device.signal_strength is None


def test_registration_provisions_through_v2(db, api_world):
    hw = f"V2REG-{uuid.uuid4().hex[:10]}"
    created = client.post("/api/esl", json={"hardware_id": hw}, headers=_auth(api_world["admin"]))
    assert created.status_code == 201
    device = db.query(ESLDevice).filter(ESLDevice.hardware_id == hw).one()
    assert device.provider_connection_id is not None
    assert _sim().get_virtual_display(hw, connection_id=device.provider_connection_id) is not None
    assert query_device(device).known is True


def test_compat_module_is_the_only_place_naming_the_legacy_price_attribute():
    # 8A-2B-5: přechodný cenový postranní kanál je pryč — z compat vrstvy i z update toku.
    assert not hasattr(compat, "LEGACY_PRICE_ATTRIBUTE") and not hasattr(compat, "legacy_confirmed_price")
    source = (_APP / "services/esl_update_service.py").read_text(encoding="utf-8")
    assert "price=target_price" not in source and "content_attributes" not in source
