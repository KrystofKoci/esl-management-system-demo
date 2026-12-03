"""
8A-2B-3 — simulátor nad perzistentní topologií (ProviderConnection -> Gateway -> ESLDevice),
connection-scoped stav v Redis a model poruch.

TOPOLOGIE · KONTEXT · REDIS (legacy fallback, izolace) · DOMÉNY PORUCH · PORUCHY AKTUALIZACÍ ·
REGISTRACE/API · RBAC · N+1 · STATICKÉ POJISTKY

Spouštění: `docker compose exec backend python -m pytest tests/test_8a2b3_simulator_topology.py -v`
"""
import ast
import base64
import hashlib
import json
import threading
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import event, insert, text
from sqlalchemy.exc import IntegrityError

from adapter_conformance import _png, confirmed_content, content_image, fingerprint_of
from app.adapters.esl import simulator as simulator_module
from app.adapters.esl.simulator import (
    SimulatorAdapter, _redis_client, _VirtualDevice, device_state_key, gateway_offline_key, hardware_index_key,
    store_offline_key,
)
from app.db.session import SessionLocal, engine
from app.hardware.compat import (
    build_adapter_context, build_device_target, prefetch_provider_connections,
)
from app.hardware.contracts import (
    AdapterContext, CanonicalImage, ConfirmationLevel, DeviceTarget, OperationKind, OutcomeClass, SubmitRequest,
)
from app.hardware.registry import get_adapter_v2
from app.hardware.simulator_topology import (
    SYSTEM_CONNECTION_NAME, SYSTEM_GATEWAY_NAME, attach_device, backfill_unlinked_simulator_devices,
    ensure_default_gateway, ensure_simulator_connection, simulator_connection_id, simulator_gateway_id,
)
from app.main import app
from app.models.audit import AuditLog, SystemEvent
from app.models.auth import RoleName
from app.models.esl import ESLDevice, ESLStatus, ESLUpdateJobItem, JobStatus, SyncStatus, TemplateRole
from app.models.hardware import ESLProviderConnection, Gateway, GatewayHealthTransition
from app.services.esl_update_service import create_update_job, process_update_job
from test_8a2b1_domain_foundations import _other_tenant, _store
from dispatch_isolation import clean_dispatch_world
from test_process_job_item_effective_pricing import _device as _business_device
from test_process_job_item_effective_pricing import _product, _template
from test_recovery_2 import _auth, _user

client = TestClient(app, raise_server_exceptions=False)
PNG = _png()
_APP = Path(__file__).resolve().parents[1] / "app"


@pytest.fixture(autouse=True)
def _neutralize_foreign_adapter_devices():
    """Testovací DB je sdílená celou session a pozdější testy pollují VŠECHNA zařízení — zařízení
    s neregistrovaným adaptérem by jim způsobila chyby, proto se po testu vrátí na simulátor.
    8A-SCALE-2F: a po testu čistý svět dispatcheru — RATE_LIMITED odpověď simulátoru zde nechávala throttled circuit
    providera, se kterým globální tick v pozdějších testech nic nevydal (test_8a2b6 …recovered_by_verification)."""
    yield
    with engine.begin() as conn:
        conn.execute(text("UPDATE esl_devices SET adapter_type = 'simulator' WHERE adapter_type = 'othervendor'"))
    clean_dispatch_world()


def _sim() -> SimulatorAdapter:
    return get_adapter_v2("simulator")


def _hw() -> str:
    return f"T3-{uuid.uuid4().hex[:12]}"


def _ctx(connection_id=None) -> AdapterContext:
    return AdapterContext(
        tenant_id=uuid.uuid4(), adapter_key="simulator", provider_connection_id=connection_id or uuid.uuid4(),
        connection_mode="SIMULATED",
    )


def _legacy_ctx() -> AdapterContext:
    return AdapterContext(tenant_id=uuid.uuid4(), adapter_key="simulator", legacy=True)


def _provision(context, target):
    assert _sim().submit(context, [SubmitRequest(uuid.uuid4().hex, OperationKind.PROVISION, target)])[0].accepted


def _display(context, target, content=10.0):
    """`content` = rozlišitelný obsah (content_image): stejná hodnota = stejný obraz."""
    request = SubmitRequest(
        uuid.uuid4().hex, OperationKind.DISPLAY_UPDATE, target,
        payload=_sim().encode(CanonicalImage(content_image(content), "PNG", 296, 128)),
    )
    return _sim().submit(context, [request])[0]


def _query(context, target, fresh=True):
    return _sim().query(context, [target], fresh=fresh)[0]


def _raw_simulator_device(db, tenant, store=None) -> uuid.UUID:
    """Simulované zařízení vložené přímo SQL — jako historický řádek, mimo jakékoliv navazování."""
    device_id = uuid.uuid4()
    db.execute(insert(ESLDevice.__table__).values(
        id=device_id, tenant_id=tenant.id, hardware_id=_hw(), adapter_type="simulator", manufacturer="simulator",
        model="SIM-1", display_colors=[], capabilities={}, status="UNKNOWN", sync_status="UNKNOWN",
        applied_promo=False, store_id=store.id if store else None,
    ))
    db.commit()
    return device_id


# --- TOPOLOGIE ----------------------------------------------------------------------------------

def test_ensure_topology_is_idempotent_and_deterministic(db, tenant, store):
    first = (ensure_simulator_connection(db, tenant.id), ensure_default_gateway(db, tenant.id, store.id))
    second = (ensure_simulator_connection(db, tenant.id), ensure_default_gateway(db, tenant.id, store.id))
    db.commit()
    assert first == second == (simulator_connection_id(tenant.id), simulator_gateway_id(store.id))
    assert db.query(ESLProviderConnection).filter_by(tenant_id=tenant.id).count() == 1
    assert db.query(Gateway).filter_by(store_id=store.id).count() == 1


def test_system_topology_rows_have_approved_shape(db, tenant, store):
    ensure_default_gateway(db, tenant.id, store.id)
    db.commit()
    connection = db.get(ESLProviderConnection, simulator_connection_id(tenant.id))
    gateway = db.get(Gateway, simulator_gateway_id(store.id))
    assert (connection.name, connection.adapter_key, connection.connection_mode) == (SYSTEM_CONNECTION_NAME, "simulator", "SIMULATED")
    assert (connection.store_id, connection.credential_ref, connection.required_confirmation_level) == (None, None, None)
    assert (connection.admin_state, connection.circuit_state, connection.config["system_owned"]) == ("ENABLED", "CLOSED", True)
    assert (gateway.name, gateway.kind, gateway.provider_connection_id) == (SYSTEM_GATEWAY_NAME, "LOGICAL_CONTROLLER", connection.id)
    # lifecycle != health: systémem spravovaný slot je ACTIVE, ale žádné pozorování neproběhlo.
    assert (gateway.lifecycle_status, gateway.health_status, gateway.last_seen_at) == ("ACTIVE", "UNKNOWN", None)
    assert gateway.attributes["system_owned"] is True
    assert db.query(GatewayHealthTransition).filter_by(gateway_id=gateway.id).count() == 0


def test_store_bound_device_gets_connection_and_gateway(db, tenant, store):
    device = _business_device(db, tenant, store=store)
    assert device.provider_connection_id == simulator_connection_id(tenant.id)
    assert device.gateway_id == simulator_gateway_id(store.id)
    assert (device.last_seen_gateway_id, device.device_model_id) == (None, None)  # pozorování / model se nevymýšlí


def test_storeless_device_gets_connection_but_no_gateway(db, tenant):
    device = _business_device(db, tenant, store=None)
    assert device.provider_connection_id == simulator_connection_id(tenant.id)
    assert device.gateway_id is None
    assert db.query(Gateway).filter_by(tenant_id=tenant.id).count() == 0  # žádná falešná prodejna ani gateway


def test_devices_of_one_tenant_share_connection_and_stores_get_own_gateways(db, tenant, store):
    second_store = _store(db, tenant, "T3 second")
    a, b, c = (_business_device(db, tenant, store=s) for s in (store, store, second_store))
    assert a.provider_connection_id == b.provider_connection_id == c.provider_connection_id
    assert a.gateway_id == b.gateway_id != c.gateway_id
    assert db.query(ESLProviderConnection).filter_by(tenant_id=tenant.id).count() == 1
    assert db.query(Gateway).filter_by(tenant_id=tenant.id).count() == 2


def test_non_simulator_and_already_linked_devices_are_not_touched(db, tenant, store):
    other = ESLDevice(tenant_id=tenant.id, hardware_id=_hw(), adapter_type="othervendor", store_id=store.id, display_colors=[])
    attach_device(db, other)
    assert (other.provider_connection_id, other.gateway_id) == (None, None)

    manual = ESLProviderConnection(tenant_id=tenant.id, name="manual", adapter_key="simulator", connection_mode="SIMULATED")
    db.add(manual)
    db.commit()
    linked = ESLDevice(tenant_id=tenant.id, hardware_id=_hw(), adapter_type="simulator", display_colors=[],
                       provider_connection_id=manual.id)
    attach_device(db, linked)
    assert (linked.provider_connection_id, linked.gateway_id) == (manual.id, None)


def test_reserved_name_collision_is_never_overwritten(db, tenant, store):
    """Rezervované jméno drží cizí řádek -> nic se nepřepíše a navázání zařízení selže na cizím klíči."""
    squatter = ESLProviderConnection(tenant_id=tenant.id, name=SYSTEM_CONNECTION_NAME, adapter_key="othervendor",
                                     connection_mode="VENDOR_CLOUD")
    db.add(squatter)
    db.commit()
    db.add(ESLDevice(tenant_id=tenant.id, hardware_id=_hw(), adapter_type="simulator", store_id=store.id, display_colors=[]))
    with pytest.raises(IntegrityError):
        db.commit()
    db.rollback()
    db.refresh(squatter)
    assert (squatter.adapter_key, squatter.connection_mode) == ("othervendor", "VENDOR_CLOUD")
    assert db.get(ESLProviderConnection, simulator_connection_id(tenant.id)) is None


def test_concurrent_topology_creation_is_race_safe(db, tenant, store):
    """Dvě souběžné registrace do stejné prodejny: obě projdou, topologie vznikne právě jednou."""
    barrier, errors, ids = threading.Barrier(2), [], []

    def register():
        session = SessionLocal()
        try:
            barrier.wait(timeout=10)
            device = ESLDevice(tenant_id=tenant.id, hardware_id=_hw(), adapter_type="simulator", store_id=store.id, display_colors=[])
            session.add(device)
            session.commit()
            ids.append((device.provider_connection_id, device.gateway_id))
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)
        finally:
            session.close()

    threads = [threading.Thread(target=register) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)

    assert errors == []
    assert ids == [(simulator_connection_id(tenant.id), simulator_gateway_id(store.id))] * 2
    assert db.query(ESLProviderConnection).filter_by(tenant_id=tenant.id).count() == 1
    assert db.query(Gateway).filter_by(store_id=store.id).count() == 1


def test_backfill_links_existing_devices_and_is_idempotent(db, tenant, store):
    store_bound, storeless = _raw_simulator_device(db, tenant, store), _raw_simulator_device(db, tenant)
    foreign = ESLDevice(tenant_id=tenant.id, hardware_id=_hw(), adapter_type="othervendor", store_id=store.id, display_colors=[])
    db.add(foreign)
    db.commit()
    assert db.get(ESLDevice, store_bound).provider_connection_id is None

    assert backfill_unlinked_simulator_devices(db) >= 2
    db.commit()
    counts = (db.query(ESLProviderConnection).count(), db.query(Gateway).count())
    assert backfill_unlinked_simulator_devices(db) == 0  # druhý běh nic nezmění
    db.commit()
    assert (db.query(ESLProviderConnection).count(), db.query(Gateway).count()) == counts

    db.expire_all()
    bound, loose = db.get(ESLDevice, store_bound), db.get(ESLDevice, storeless)
    assert (bound.provider_connection_id, bound.gateway_id) == (simulator_connection_id(tenant.id), simulator_gateway_id(store.id))
    assert (loose.provider_connection_id, loose.gateway_id) == (simulator_connection_id(tenant.id), None)
    assert (bound.last_seen_gateway_id, loose.last_seen_gateway_id) == (None, None)
    db.refresh(foreign)
    assert (foreign.provider_connection_id, foreign.gateway_id, foreign.last_seen_gateway_id) == (None, None, None)


# --- KONTEXT ------------------------------------------------------------------------------------

def test_context_for_linked_device_is_non_legacy_and_from_persisted_topology(db, tenant, store):
    device = _business_device(db, tenant, store=store)
    context, target = build_adapter_context(device, correlation_id="c-1"), build_device_target(device)
    assert context.legacy is False
    assert (context.tenant_id, context.adapter_key, context.connection_mode) == (tenant.id, "simulator", "SIMULATED")
    assert context.provider_connection_id == simulator_connection_id(tenant.id)
    assert context.connection_config["system_owned"] is True and context.credentials is None
    assert (target.store_id, target.gateway_id, target.device_id) == (store.id, simulator_gateway_id(store.id), device.id)


def test_unlinked_device_falls_back_to_legacy_context_with_warning(db, tenant, caplog):
    """8A-2B-4 (NF-15): žádný fallback — nenavázané zařízení skončí řízenou chybou ještě před adaptérem."""
    from app.hardware.compat import DEVICE_NOT_LINKED, HardwareConfigurationError, query_device

    device = ESLDevice(tenant_id=tenant.id, hardware_id=_hw(), adapter_type="othervendor", display_colors=[])
    db.add(device)
    db.commit()
    with pytest.raises(HardwareConfigurationError) as error:
        build_adapter_context(device)
    assert error.value.code == DEVICE_NOT_LINKED
    assert query_device(device).error_code == DEVICE_NOT_LINKED


def test_linked_device_does_not_log_legacy_warning(db, tenant, store, caplog):
    device = _business_device(db, tenant, store=store)
    with caplog.at_level("WARNING", logger="app.hardware.compat"):
        build_adapter_context(device)
    assert "legacy_adapter_context_used" not in caplog.text


# --- REDIS: klíče, legacy fallback, izolace -----------------------------------------------------

def _legacy_state(hardware_id: str, displayed: float | None = None, **overrides) -> str:
    """Stav ve tvaru legacy klíče; `displayed` = obsah, který virtuální displej potvrzeně zobrazuje."""
    if displayed is not None:
        image = base64.b64encode(content_image(displayed)).decode("ascii")
        overrides = {"pending_image_base64": image, "confirmed_image_base64": image, **overrides}
    return json.dumps({**_VirtualDevice(hardware_id=hardware_id).__dict__, **overrides})


def test_case_a_only_legacy_key_is_read_and_materialized():
    hw, context = _hw(), _ctx()
    target = DeviceTarget(hardware_id=hw)
    legacy_value = _legacy_state(hw, displayed=12.3, battery_percentage=41)
    _redis_client.set(device_state_key(None, hw), legacy_value)

    result = _query(context, target)

    assert result.known and result.battery_percentage == 41 and confirmed_content(result) == fingerprint_of(12.3)
    new_key = device_state_key(context.provider_connection_id, hw)
    assert new_key == f"esl:simulator:conn:{context.provider_connection_id}:device:{hw}"
    # 8A-SCALE-1G: převedeno do nového tvaru — místo obrazu checksum + otisk téhož obsahu.
    copied = json.loads(_redis_client.get(new_key))
    assert copied["confirmed_checksum"] == hashlib.sha256(content_image(12.3)).hexdigest()
    assert copied["confirmed_fingerprint"] == fingerprint_of(12.3) and "confirmed_image_base64" not in copied
    assert _redis_client.get(hardware_index_key(hw)) == str(context.provider_connection_id)
    assert _redis_client.get(device_state_key(None, hw)) == legacy_value  # legacy klíč se nemaže ani nepřepisuje


def test_case_b_new_key_wins_over_legacy():
    hw, context = _hw(), _ctx()
    _redis_client.set(device_state_key(None, hw), _legacy_state(hw, battery_percentage=11))
    _redis_client.set(device_state_key(context.provider_connection_id, hw), _legacy_state(hw, battery_percentage=77))
    assert _query(context, DeviceTarget(hardware_id=hw)).battery_percentage == 77


def test_case_c_stale_legacy_key_never_overrides_new_state():
    hw, context = _hw(), _ctx()
    target = DeviceTarget(hardware_id=hw)
    _redis_client.set(device_state_key(None, hw), _legacy_state(hw, displayed=1.0))
    assert confirmed_content(_query(context, target)) == fingerprint_of(1.0)  # zkopírováno

    assert _display(context, target, content=2.0).accepted
    legacy_after = json.loads(_redis_client.get(device_state_key(None, hw)))
    assert base64.b64decode(legacy_after["confirmed_image_base64"]) == content_image(1.0)  # zápis jde jen do nového klíče
    assert confirmed_content(_query(context, target)) == fingerprint_of(2.0)   # a starý klíč ho nepřebije


def test_case_d_same_hardware_id_is_isolated_between_connections():
    hw, context_a, context_b = _hw(), _ctx(), _ctx()
    target = DeviceTarget(hardware_id=hw)
    _provision(context_a, target)
    _provision(context_b, target)
    _display(context_a, target, content=11.0)
    _display(context_b, target, content=22.0)
    _sim().set_online(hw, False, connection_id=context_a.provider_connection_id)

    result_a, result_b = _query(context_a, target), _query(context_b, target)
    assert (result_a.reachable, result_b.reachable) == (False, True)
    assert confirmed_content(result_b) == fingerprint_of(22.0)
    _sim().set_online(hw, True, connection_id=context_a.provider_connection_id)
    assert confirmed_content(_query(context_a, target)) == fingerprint_of(11.0)


def test_case_e_state_survives_process_restart():
    """Nová instance adaptéru (jiný proces / restart) vidí stejný stav — pravdou je Redis, ne paměť."""
    hw, context = _hw(), _ctx()
    target = DeviceTarget(hardware_id=hw)
    _provision(context, target)
    _display(context, target, content=5.5)
    _sim().set_always_fail(hw, True, connection_id=context.provider_connection_id)

    restarted = SimulatorAdapter()
    assert getattr(restarted, "__dict__", {}) == {}  # instance nedrží žádný stav
    assert confirmed_content(restarted.query(context, [target])[0]) == fingerprint_of(5.5)
    request = SubmitRequest("r", OperationKind.DISPLAY_UPDATE, target, payload=restarted.encode(CanonicalImage(PNG, "PNG", 296, 128)))
    assert restarted.submit(context, [request])[0].outcome_class is OutcomeClass.REJECTED_PERMANENT


def test_invalid_or_foreign_legacy_value_is_ignored():
    hw, context = _hw(), _ctx()
    _redis_client.set(device_state_key(None, hw), "not-json")
    assert _query(context, DeviceTarget(hardware_id=hw)).known is False
    _redis_client.set(device_state_key(None, hw), _legacy_state("SOMEONE-ELSE"))
    assert _query(context, DeviceTarget(hardware_id=hw)).known is False
    assert _redis_client.get(device_state_key(context.provider_connection_id, hw)) is None


def test_unknown_stored_fields_do_not_break_loading():
    hw, context = _hw(), _ctx()
    _redis_client.set(device_state_key(context.provider_connection_id, hw), _legacy_state(hw, some_future_field=1))
    assert _query(context, DeviceTarget(hardware_id=hw)).known is True


def test_legacy_context_keeps_using_legacy_key_only():
    hw, target = _hw(), DeviceTarget(hardware_id=_hw())
    _provision(_legacy_ctx(), target)
    assert _redis_client.exists(device_state_key(None, target.hardware_id)) == 1
    assert _redis_client.exists(hardware_index_key(target.hardware_id)) == 0
    assert hw != target.hardware_id


def test_deprovision_removes_every_trace_of_one_device():
    hw, context = _hw(), _ctx()
    target = DeviceTarget(hardware_id=hw)
    _redis_client.set(device_state_key(None, hw), _legacy_state(hw))
    assert _query(context, target).known
    assert _sim().submit(context, [SubmitRequest("d", OperationKind.DEPROVISION, target)])[0].accepted
    assert _redis_client.exists(device_state_key(context.provider_connection_id, hw), device_state_key(None, hw),
                                hardware_index_key(hw)) == 0
    assert _query(context, target).known is False


def test_v1_facade_resolves_connection_scoped_state_through_index():
    hw, context = _hw(), _ctx()
    target = DeviceTarget(hardware_id=hw)
    _provision(context, target)
    _display(context, target, content=3.3)
    # v1 čtení vidí connection-scoped stav
    assert _sim().refresh_status(hw).reported_state["checksum"] == hashlib.sha256(content_image(3.3)).hexdigest()
    _sim().set_online(hw, False)                                     # řídicí metoda bez connection_id
    assert _query(context, target).reachable is False


# --- DOMÉNY PORUCH: zařízení / gateway / prodejna -----------------------------------------------

@pytest.fixture()
def fleet():
    """Jedna connection, prodejna A se dvěma gateway (A1, A2) a prodejna B s jednou gateway."""
    context = _ctx()
    store_a, store_b, gw_a1, gw_a2, gw_b = (uuid.uuid4() for _ in range(5))
    targets = {
        "a1": DeviceTarget(hardware_id=_hw(), store_id=store_a, gateway_id=gw_a1),
        "a1b": DeviceTarget(hardware_id=_hw(), store_id=store_a, gateway_id=gw_a1),
        "a2": DeviceTarget(hardware_id=_hw(), store_id=store_a, gateway_id=gw_a2),
        "b": DeviceTarget(hardware_id=_hw(), store_id=store_b, gateway_id=gw_b),
    }
    for target in targets.values():
        _provision(context, target)
    yield {"context": context, "cid": context.provider_connection_id, "store_a": store_a, "store_b": store_b,
           "gw_a1": gw_a1, "gw_a2": gw_a2, "gw_b": gw_b, **targets}
    for store_id in (store_a, store_b):
        _sim().set_store_online(context.provider_connection_id, store_id, True)
    for gateway_id in (gw_a1, gw_a2, gw_b):
        _sim().set_gateway_online(context.provider_connection_id, gateway_id, True)


def _reach(fleet) -> dict[str, bool]:
    return {name: _query(fleet["context"], fleet[name]).reachable for name in ("a1", "a1b", "a2", "b")}


ALL_UP = {"a1": True, "a1b": True, "a2": True, "b": True}


def test_single_device_offline_affects_only_that_device(fleet):
    _sim().set_online(fleet["a1"].hardware_id, False, connection_id=fleet["cid"])
    assert _reach(fleet) == {**ALL_UP, "a1": False}
    outcome = _display(fleet["context"], fleet["a1"])
    assert (outcome.outcome_class, outcome.error_code) == (OutcomeClass.UNREACHABLE, "DEVICE_OFFLINE")
    assert _display(fleet["context"], fleet["a1b"]).accepted


def test_gateway_offline_affects_only_devices_routed_through_it(fleet):
    _sim().set_gateway_online(fleet["cid"], fleet["gw_a1"], False)
    assert _sim().is_gateway_online(fleet["cid"], fleet["gw_a1"]) is False
    assert _reach(fleet) == {"a1": False, "a1b": False, "a2": True, "b": True}  # A2 ve stejné prodejně běží dál

    outcome = _display(fleet["context"], fleet["a1"])
    assert (outcome.outcome_class, outcome.error_code, outcome.confirmation_level) == (
        OutcomeClass.UNREACHABLE, "GATEWAY_OFFLINE", ConfirmationLevel.NONE)
    assert _display(fleet["context"], fleet["a2"]).accepted
    unreachable = _query(fleet["context"], fleet["a1"])
    assert (unreachable.outcome_class, unreachable.error_code, unreachable.device_status) == (
        OutcomeClass.UNREACHABLE, "GATEWAY_OFFLINE", "OFFLINE")
    assert unreachable.content is None and unreachable.signal_strength is None


def test_store_offline_affects_whole_store_but_no_other_store(fleet):
    _sim().set_store_online(fleet["cid"], fleet["store_a"], False)
    assert _reach(fleet) == {"a1": False, "a1b": False, "a2": False, "b": True}
    for name in ("a1", "a2"):
        outcome = _display(fleet["context"], fleet[name])
        assert (outcome.outcome_class, outcome.error_code) == (OutcomeClass.UNREACHABLE, "STORE_OFFLINE")
    assert _display(fleet["context"], fleet["b"]).accepted
    identify = _sim().submit(fleet["context"], [SubmitRequest("i", OperationKind.IDENTIFY, fleet["a1"])])[0]
    assert identify.error_code == "STORE_OFFLINE"


def test_reachability_precedence_and_recovery(fleet):
    sim, cid = _sim(), fleet["cid"]
    sim.set_online(fleet["a1"].hardware_id, False, connection_id=cid)   # zařízení offline
    sim.set_gateway_online(cid, fleet["gw_a1"], False)                  # + gateway offline
    sim.set_store_online(cid, fleet["store_a"], False)                  # + prodejna offline

    assert _display(fleet["context"], fleet["a1"]).error_code == "STORE_OFFLINE"    # prodejna má přednost
    sim.set_store_online(cid, fleet["store_a"], True)
    assert _reach(fleet) == {"a1": False, "a1b": False, "a2": True, "b": True}      # gateway A1 dál platí
    assert _display(fleet["context"], fleet["a1"]).error_code == "GATEWAY_OFFLINE"  # gateway má přednost před zařízením

    sim.set_gateway_online(cid, fleet["gw_a1"], True)
    assert _reach(fleet) == {**ALL_UP, "a1": False}                                 # zařízení zůstává offline
    assert _display(fleet["context"], fleet["a1"]).error_code == "DEVICE_OFFLINE"

    sim.set_online(fleet["a1"].hardware_id, True, connection_id=cid)
    assert _reach(fleet) == ALL_UP
    assert all(_display(fleet["context"], fleet[name]).accepted for name in ALL_UP)
    assert confirmed_content(_query(fleet["context"], fleet["a1"])) == fingerprint_of(10.0)


def test_fault_domains_are_scoped_to_their_connection(fleet):
    """Stejné ID prodejny/gateway pod jinou connection (jiný tenant) nemá na tuto flotilu žádný vliv."""
    foreign_connection = uuid.uuid4()
    _sim().set_store_online(foreign_connection, fleet["store_a"], False)
    _sim().set_gateway_online(foreign_connection, fleet["gw_a1"], False)
    try:
        assert _reach(fleet) == ALL_UP
        assert _redis_client.exists(store_offline_key(foreign_connection, fleet["store_a"])) == 1
    finally:
        _sim().set_store_online(foreign_connection, fleet["store_a"], True)
        _sim().set_gateway_online(foreign_connection, fleet["gw_a1"], True)
    assert _redis_client.exists(store_offline_key(foreign_connection, fleet["store_a"]),
                                gateway_offline_key(foreign_connection, fleet["gw_a1"])) == 0


def test_unreachable_device_keeps_its_pending_content_untouched(fleet):
    _display(fleet["context"], fleet["a1"], content=10.0)
    _sim().set_store_online(fleet["cid"], fleet["store_a"], False)
    assert not _display(fleet["context"], fleet["a1"], content=99.0).accepted
    _sim().set_store_online(fleet["cid"], fleet["store_a"], True)
    assert confirmed_content(_query(fleet["context"], fleet["a1"])) == fingerprint_of(10.0)  # nedoručený obsah se neprojevil


# --- PORUCHY AKTUALIZACÍ ------------------------------------------------------------------------

@pytest.fixture()
def unit():
    context, target = _ctx(), DeviceTarget(hardware_id=_hw())
    _provision(context, target)
    _display(context, target, content=1.0)
    return context, target, context.provider_connection_id


def test_timeout_that_applied_is_unknown_outcome_and_query_reveals_the_truth(unit):
    context, target, cid = unit
    _sim().set_timeout_next_n_updates(target.hardware_id, 1, applies=True, connection_id=cid)

    outcome = _display(context, target, content=2.0)

    assert (outcome.outcome_class, outcome.error_code, outcome.accepted) == (OutcomeClass.UNKNOWN_OUTCOME, "TIMEOUT", False)
    assert outcome.confirmation_level is ConfirmationLevel.NONE and outcome.provider_operation_id is None
    result = _query(context, target)                       # až dotaz zjistí, že se obsah PŘESTO aplikoval
    assert confirmed_content(result) == fingerprint_of(2.0) and result.confirmation_level is ConfirmationLevel.DISPLAY_CONFIRMED
    assert _display(context, target, content=3.0).outcome_class is OutcomeClass.ACCEPTED  # porucha se vyčerpala


def test_timeout_that_did_not_apply_leaves_previous_content(unit):
    context, target, cid = unit
    _sim().set_timeout_next_n_updates(target.hardware_id, 1, applies=False, connection_id=cid)
    assert _display(context, target, content=2.0).outcome_class is OutcomeClass.UNKNOWN_OUTCOME
    result = _query(context, target)
    assert confirmed_content(result) == fingerprint_of(1.0) and result.content.pending is False


def test_delayed_confirmation_uses_injectable_clock(unit, monkeypatch):
    context, target, cid = unit
    now = [datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)]
    monkeypatch.setattr(simulator_module, "_utcnow", lambda: now[0])
    _sim().set_confirm_delay(target.hardware_id, 30, connection_id=cid)

    outcome = _display(context, target, content=2.0)
    assert outcome.outcome_class is OutcomeClass.ACCEPTED

    before = _query(context, target)
    assert confirmed_content(before) == fingerprint_of(1.0) and before.content.pending is True and before.device_status == "UPDATING"

    now[0] += timedelta(seconds=29)
    assert confirmed_content(_query(context, target)) == fingerprint_of(1.0)
    now[0] += timedelta(seconds=2)
    after = _query(context, target)
    assert confirmed_content(after) == fingerprint_of(2.0) and after.content.pending is False
    assert after.content.confirmed_at == now[0] and after.confirmation_level is ConfirmationLevel.DISPLAY_CONFIRMED


def test_readback_mismatch_reports_evidence_different_from_sent_content(unit):
    context, target, cid = unit
    _sim().set_readback_mismatch(target.hardware_id, True, connection_id=cid)
    payload = _sim().encode(CanonicalImage(content_image(2.0), "PNG", 296, 128))

    assert _display(context, target, content=2.0).outcome_class is OutcomeClass.ACCEPTED  # provider přijal

    result = _query(context, target)
    assert result.content.checksum is not None and result.content.checksum != payload.checksum
    # Displej VYKRESLIL (nic nečeká), ale jiný obsah, než byl odeslán — ani ten původní, ani nový.
    assert confirmed_content(result) not in (None, fingerprint_of(1.0), fingerprint_of(2.0))
    assert result.content.pending is False and result.confirmation_level is ConfirmationLevel.DISPLAY_CONFIRMED
    _sim().set_readback_mismatch(target.hardware_id, False, connection_id=cid)
    _display(context, target, content=2.0)
    assert _query(context, target).content.checksum == payload.checksum


def test_rate_limit_is_normalized_with_retry_after(unit):
    context, target, cid = unit
    _sim().set_rate_limit_next_n_updates(target.hardware_id, 2, retry_after=12.5, connection_id=cid)
    limited = [_display(context, target, content=2.0) for _ in range(2)]
    assert [(o.outcome_class, o.error_code, o.retry_after) for o in limited] == [(OutcomeClass.RATE_LIMITED, "RATE_LIMITED", 12.5)] * 2
    assert confirmed_content(_query(context, target)) == fingerprint_of(1.0)     # omezený požadavek se neaplikoval
    assert _display(context, target, content=2.0).outcome_class is OutcomeClass.ACCEPTED


def test_transient_and_permanent_failures_keep_their_classes(unit):
    context, target, cid = unit
    _sim().set_fail_next_n_updates(target.hardware_id, 1, connection_id=cid)
    assert _display(context, target).outcome_class is OutcomeClass.REJECTED_TRANSIENT
    assert _display(context, target).outcome_class is OutcomeClass.ACCEPTED
    _sim().set_always_fail(target.hardware_id, True, connection_id=cid)
    assert {_display(context, target).outcome_class for _ in range(3)} == {OutcomeClass.REJECTED_PERMANENT}


def test_clear_failure_injection_resets_every_update_fault(unit):
    context, target, cid = unit
    sim, hw = _sim(), target.hardware_id
    sim.set_always_fail(hw, True, connection_id=cid)
    sim.set_fail_next_n_updates(hw, 3, connection_id=cid)
    sim.set_timeout_next_n_updates(hw, 3, connection_id=cid)
    sim.set_rate_limit_next_n_updates(hw, 3, connection_id=cid)
    sim.set_confirm_delay(hw, 60, connection_id=cid)
    sim.set_readback_mismatch(hw, True, connection_id=cid)

    sim.clear_failure_injection(hw, connection_id=cid)

    display = sim.get_virtual_display(hw, connection_id=cid)
    assert (display["always_fail"], display["fail_next_n_updates"], display["timeout_next_n_updates"],
            display["rate_limit_next_n_updates"], display["confirm_delay_seconds"], display["readback_mismatch"]) == (
        False, 0, 0, 0, 0.0, False)
    assert _display(context, target, content=4.0).accepted and confirmed_content(_query(context, target)) == fingerprint_of(4.0)


def test_simulator_still_declares_no_native_batch():
    """Limit dávky se nemodeluje: simulátor nativní dávky nemá a nesmí je předstírat."""
    capabilities = _sim().describe().capabilities
    assert (capabilities.supports_batch_submit, capabilities.max_batch_size) == (False, None)


# --- UPDATE TOK NAD TOPOLOGIÍ (více gateway, více prodejen) -------------------------------------

@pytest.fixture()
def world(db, tenant, store):
    """Prodejna A se dvěma gateway (výchozí + druhá) a prodejna B; zařízení s produktem a šablonou."""
    _template(db, tenant, "BASIC", TemplateRole.BASIC.value)
    product = _product(db, tenant, base_price=Decimal("20.00"))
    store_b = _store(db, tenant, "T3 B")
    device_a1 = _business_device(db, tenant, product=product, store=store)
    second_gateway = Gateway(tenant_id=tenant.id, store_id=store.id, provider_connection_id=device_a1.provider_connection_id,
                             name="T3 second gateway", kind="DEDICATED_GATEWAY", lifecycle_status="ACTIVE")
    db.add(second_gateway)
    db.commit()
    device_a2 = ESLDevice(tenant_id=tenant.id, hardware_id=_hw(), adapter_type="simulator", display_width=296, display_height=128,
                          display_colors=[], store_id=store.id, assigned_product_id=product.id, status=ESLStatus.UNKNOWN,
                          gateway_id=second_gateway.id)
    db.add(device_a2)
    db.commit()
    device_b = _business_device(db, tenant, product=product, store=store_b)
    world = {
        "tenant": tenant, "store_a": store, "store_b": store_b, "product": product, "a1": device_a1, "a2": device_a2,
        "b": device_b, "gw_a1": device_a1.gateway_id, "gw_a2": second_gateway.id, "cid": device_a1.provider_connection_id,
        "admin": _user(db, tenant, RoleName.TENANT_ADMIN),
        "manager_a": _user(db, tenant, RoleName.STORE_MANAGER, [store]),
        "readonly_a": _user(db, tenant, RoleName.READ_ONLY, [store]),
    }
    yield world
    for store_id in (store.id, store_b.id):
        _sim().set_store_online(world["cid"], store_id, True)
    for gateway_id in (world["gw_a1"], world["gw_a2"]):
        _sim().set_gateway_online(world["cid"], gateway_id, True)


def _run_job(db, world, names=("a1", "a2", "b")) -> dict:
    job = create_update_job(db, tenant_id=world["tenant"].id, device_ids=[world[n].id for n in names], requested_by=None, reason="TEST")
    process_update_job(db, job)
    items = {i.esl_device_id: i for i in db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id)}
    for name in names:
        db.refresh(world[name])
    return {name: items[world[name].id] for name in names}


def test_devices_are_routed_through_their_own_gateways(db, world):
    assert world["a2"].provider_connection_id == world["cid"] and world["a2"].gateway_id == world["gw_a2"] != world["gw_a1"]
    items = _run_job(db, world)
    assert {name: item.status for name, item in items.items()} == dict.fromkeys(("a1", "a2", "b"), JobStatus.SUCCESS)
    assert all(world[name].sync_status == SyncStatus.IN_SYNC for name in ("a1", "a2", "b"))


def test_gateway_outage_fails_only_its_devices_in_update_job(db, world):
    response = client.post(f"/api/esl/simulator/gateways/{world['gw_a1']}/offline", headers=_auth(world["admin"]))
    assert response.status_code == 200 and response.json()["online"] is False

    items = _run_job(db, world)

    assert items["a1"].status in (JobStatus.RETRYING, JobStatus.FAILED)
    assert items["a1"].last_error == "Gateway je nedosažitelná, příkaz nelze doručit (simulováno)"
    assert (items["a2"].status, items["b"].status) == (JobStatus.SUCCESS, JobStatus.SUCCESS)
    assert world["a1"].desired_price == 20.0 and world["a1"].sync_status == SyncStatus.OUT_OF_SYNC  # záměr trvá

    assert client.post(f"/api/esl/simulator/gateways/{world['gw_a1']}/online", headers=_auth(world["admin"])).status_code == 200
    assert _run_job(db, world, ("a1",))["a1"].status == JobStatus.SUCCESS
    assert world["a1"].sync_status == SyncStatus.IN_SYNC


def test_store_outage_fails_whole_store_and_spares_other_store(db, world):
    assert client.post(f"/api/esl/simulator/stores/{world['store_a'].id}/offline", headers=_auth(world["admin"])).status_code == 200

    items = _run_job(db, world)

    assert all(items[n].status in (JobStatus.RETRYING, JobStatus.FAILED) for n in ("a1", "a2"))
    assert items["a1"].last_error == "Prodejna je nedosažitelná, příkaz nelze doručit (simulováno)"
    assert items["b"].status == JobStatus.SUCCESS and world["b"].sync_status == SyncStatus.IN_SYNC

    refreshed = client.post(f"/api/esl/{world['a1'].id}/refresh-status", headers=_auth(world["admin"])).json()
    assert (refreshed["status"], refreshed["sync_status"]) == ("OFFLINE", "UNKNOWN")
    display = client.get(f"/api/esl/{world['a1'].id}/simulator", headers=_auth(world["admin"])).json()["display"]
    assert (display["reachable"], display["unreachable_scope"], display["online"]) == (False, "STORE", True)

    assert client.post(f"/api/esl/simulator/stores/{world['store_a'].id}/online", headers=_auth(world["admin"])).status_code == 200
    recovered = _run_job(db, world, ("a1", "a2"))
    assert (recovered["a1"].status, recovered["a2"].status) == (JobStatus.SUCCESS, JobStatus.SUCCESS)


def test_fault_controls_write_no_audit_events_or_health_history(db, world):
    def counts():
        db.expire_all()
        return (db.query(AuditLog).filter_by(tenant_id=world["tenant"].id).count(),
                db.query(SystemEvent).filter_by(tenant_id=world["tenant"].id).count(),
                db.query(GatewayHealthTransition).filter_by(tenant_id=world["tenant"].id).count())

    before, headers = counts(), _auth(world["admin"])
    for path in (f"stores/{world['store_a'].id}/offline", f"stores/{world['store_a'].id}/online",
                 f"gateways/{world['gw_a2']}/offline", f"gateways/{world['gw_a2']}/online"):
        assert client.post(f"/api/esl/simulator/{path}", headers=headers).status_code == 200
    assert client.post(f"/api/esl/{world['a1'].id}/simulate-fault?kind=rate_limit&count=1", headers=headers).status_code == 200
    assert client.post(f"/api/esl/{world['a1'].id}/simulate-update-recovery", headers=headers).status_code == 200
    assert counts() == before
    db.refresh(world["a1"])
    assert world["a1"].last_seen_gateway_id is None
    assert db.get(Gateway, world["gw_a2"]).health_status == "UNKNOWN"  # health vyhodnocuje až 2B-8


def test_fault_endpoint_configures_each_kind(db, world):
    headers, device_id = _auth(world["admin"]), world["a1"].id

    def display():
        return client.get(f"/api/esl/{device_id}/simulator", headers=headers).json()["display"]

    assert client.post(f"/api/esl/{device_id}/simulate-fault?kind=timeout&count=2&applies=false", headers=headers).status_code == 200
    assert client.post(f"/api/esl/{device_id}/simulate-fault?kind=rate_limit&count=3&retry_after=7", headers=headers).status_code == 200
    assert client.post(f"/api/esl/{device_id}/simulate-fault?kind=delay&seconds=45", headers=headers).status_code == 200
    assert client.post(f"/api/esl/{device_id}/simulate-fault?kind=readback_mismatch", headers=headers).status_code == 200
    state = display()
    assert (state["timeout_next_n_updates"], state["rate_limit_next_n_updates"], state["confirm_delay_seconds"],
            state["readback_mismatch"]) == (2, 3, 45.0, True)
    assert client.post(f"/api/esl/{device_id}/simulate-fault?kind=nonsense", headers=headers).status_code == 422

    assert client.post(f"/api/esl/{device_id}/simulate-update-recovery", headers=headers).status_code == 200
    state = display()
    assert (state["timeout_next_n_updates"], state["rate_limit_next_n_updates"], state["confirm_delay_seconds"],
            state["readback_mismatch"]) == (0, 0, 0.0, False)


def test_rate_limited_update_is_a_retried_failure_in_legacy_flow(db, world):
    """Dnešní tok bere RATE_LIMITED/UNKNOWN_OUTCOME jako běžné selhání (NF-9) — politiku přinese 2B-6."""
    _sim().set_rate_limit_next_n_updates(world["a1"].hardware_id, 1, connection_id=world["cid"])
    item = _run_job(db, world, ("a1",))["a1"]
    assert item.status in (JobStatus.RETRYING, JobStatus.FAILED) and "omezuje" in item.last_error


# --- RBAC / TENANT IZOLACE ŘÍZENÍ PORUCH --------------------------------------------------------

def test_store_and_gateway_fault_controls_respect_store_scope(db, world):
    manager, readonly = _auth(world["manager_a"]), _auth(world["readonly_a"])
    # vlastní prodejna: manažer smí, read-only ne
    assert client.post(f"/api/esl/simulator/stores/{world['store_a'].id}/offline", headers=manager).status_code == 200
    assert client.post(f"/api/esl/simulator/stores/{world['store_a'].id}/online", headers=manager).status_code == 200
    assert client.post(f"/api/esl/simulator/gateways/{world['gw_a2']}/offline", headers=manager).status_code == 200
    assert client.post(f"/api/esl/simulator/gateways/{world['gw_a2']}/online", headers=manager).status_code == 200
    assert client.post(f"/api/esl/simulator/stores/{world['store_a'].id}/offline", headers=readonly).status_code == 403
    assert client.post(f"/api/esl/simulator/gateways/{world['gw_a1']}/offline", headers=readonly).status_code == 403
    # cizí prodejna téhož tenantu: 403 a stav se nezmění
    foreign_gateway = world["b"].gateway_id
    assert client.post(f"/api/esl/simulator/stores/{world['store_b'].id}/offline", headers=manager).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
    assert client.post(f"/api/esl/simulator/gateways/{foreign_gateway}/offline", headers=manager).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
    assert client.post(f"/api/esl/{world['b'].id}/simulate-fault?kind=timeout", headers=manager).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
    assert _sim().is_store_online(world["cid"], world["store_b"].id) and _sim().is_gateway_online(world["cid"], foreign_gateway)
    assert _sim().is_store_online(world["cid"], world["store_a"].id)


def test_fault_controls_are_tenant_isolated(db, world):
    other = _other_tenant(db)
    outsider = _auth(_user(db, other, RoleName.TENANT_ADMIN))
    for path in (f"stores/{world['store_a'].id}/offline", f"gateways/{world['gw_a1']}/offline"):
        assert client.post(f"/api/esl/simulator/{path}", headers=outsider).status_code == 404
    assert client.post(f"/api/esl/{world['a1'].id}/simulate-fault?kind=timeout", headers=outsider).status_code == 404
    assert _sim().is_store_online(world["cid"], world["store_a"].id) and _sim().is_gateway_online(world["cid"], world["gw_a1"])
    assert client.post(f"/api/esl/simulator/stores/{uuid.uuid4()}/offline", headers=_auth(world["admin"])).status_code == 404
    assert client.post("/api/esl/simulator/stores/not-a-uuid/offline", headers=_auth(world["admin"])).status_code == 422
    assert client.post(f"/api/esl/simulator/stores/{world['store_a'].id}/offline").status_code in (401, 403)


def test_non_simulated_gateway_and_tenant_without_simulator_are_rejected(db, world):
    vendor = ESLProviderConnection(tenant_id=world["tenant"].id, name="vendor cloud", adapter_key="othervendor",
                                   connection_mode="VENDOR_CLOUD")
    db.add(vendor)
    db.commit()
    real_gateway = Gateway(tenant_id=world["tenant"].id, store_id=world["store_a"].id, provider_connection_id=vendor.id,
                           name="real gateway", kind="DEDICATED_GATEWAY")
    db.add(real_gateway)
    db.commit()
    response = client.post(f"/api/esl/simulator/gateways/{real_gateway.id}/offline", headers=_auth(world["admin"]))
    assert response.status_code == 409

    empty = _other_tenant(db)
    empty_store = _store(db, empty)
    response = client.post(f"/api/esl/simulator/stores/{empty_store.id}/offline", headers=_auth(_user(db, empty, RoleName.TENANT_ADMIN)))
    assert response.status_code == 409


def test_simulator_access_follows_the_connection_not_adapter_type(db, world):
    """NF-14: rozhoduje connection zařízení. Zařízení na ne-simulované connection simulovat nejde,
    i kdyby mělo adapter_type 'simulator'."""
    vendor = ESLProviderConnection(tenant_id=world["tenant"].id, name="vendor 2", adapter_key="othervendor",
                                   connection_mode="VENDOR_CLOUD")
    db.add(vendor)
    db.commit()
    device = ESLDevice(tenant_id=world["tenant"].id, hardware_id=_hw(), adapter_type="simulator", display_colors=[],
                       store_id=world["store_a"].id, provider_connection_id=vendor.id)
    db.add(device)
    db.commit()
    headers = _auth(world["admin"])
    try:
        assert client.post(f"/api/esl/{device.id}/simulate-offline", headers=headers).status_code == 409
        assert client.get(f"/api/esl/{device.id}/simulator", headers=headers).status_code == 409
        detail = client.get(f"/api/esl/{device.id}", headers=headers).json()
        assert (detail["can_simulate"], detail["simulator_available"]) == (False, False)
        linked = client.get(f"/api/esl/{world['a1'].id}", headers=headers).json()
        assert (linked["can_simulate"], linked["simulator_available"]) == (True, True)
    finally:
        device.provider_connection_id = world["cid"]  # pozdější testy pollují všechna zařízení
        db.commit()


# --- REGISTRACE ---------------------------------------------------------------------------------

def test_registration_links_topology_without_new_request_fields(db, world):
    hw = _hw()
    response = client.post("/api/esl", json={"hardware_id": hw, "store_id": str(world["store_b"].id)}, headers=_auth(world["admin"]))
    assert response.status_code == 201
    assert not {"provider_connection_id", "gateway_id"} & set(response.json())  # topologie je interní
    device = db.query(ESLDevice).filter_by(hardware_id=hw).one()
    assert (device.provider_connection_id, device.gateway_id) == (world["cid"], simulator_gateway_id(world["store_b"].id))
    assert device.last_seen_gateway_id is None
    assert _redis_client.exists(device_state_key(device.provider_connection_id, hw)) == 1
    assert _redis_client.exists(device_state_key(None, hw)) == 0  # nová zařízení legacy klíč nedostávají


def test_storeless_registration_links_connection_only(db, world):
    hw = _hw()
    assert client.post("/api/esl", json={"hardware_id": hw}, headers=_auth(world["admin"])).status_code == 201
    device = db.query(ESLDevice).filter_by(hardware_id=hw).one()
    assert (device.provider_connection_id, device.gateway_id, device.store_id) == (world["cid"], None, None)


def test_internal_topology_ids_cannot_be_supplied_by_the_client(db, world):
    hw, forged = _hw(), str(uuid.uuid4())
    response = client.post("/api/esl", json={"hardware_id": hw, "provider_connection_id": forged, "gateway_id": forged},
                           headers=_auth(world["admin"]))
    assert response.status_code == 201
    device = db.query(ESLDevice).filter_by(hardware_id=hw).one()
    assert (device.provider_connection_id, device.gateway_id) == (world["cid"], None)


def test_failed_registration_leaves_no_partial_topology(db):
    """Duplicitní hardware_id -> 409 a rollback celé transakce včetně topologie nového tenantu."""
    fresh = _other_tenant(db)
    fresh_store = _store(db, fresh)
    admin = _user(db, fresh, RoleName.TENANT_ADMIN)
    taken = _business_device(db, _other_tenant(db))
    response = client.post("/api/esl", json={"hardware_id": taken.hardware_id, "store_id": str(fresh_store.id)}, headers=_auth(admin))
    assert response.status_code == 409
    assert db.query(ESLProviderConnection).filter_by(tenant_id=fresh.id).count() == 0
    assert db.query(Gateway).filter_by(tenant_id=fresh.id).count() == 0
    assert db.query(ESLDevice).filter_by(tenant_id=fresh.id).count() == 0


# --- N+1 ----------------------------------------------------------------------------------------

@pytest.fixture()
def sql_log():
    statements: list[str] = []

    def record(conn, cursor, statement, parameters, context, executemany):
        statements.append(statement)

    event.listen(engine, "before_cursor_execute", record)
    yield statements
    event.remove(engine, "before_cursor_execute", record)


def _topology_queries(statements: list[str]) -> list[str]:
    # 8A-SCALE-1F: zápis pozorování health z finalizace (jeden příkaz se SKIP LOCKED) není dotaz na topologii.
    return [s for s in statements if "esl_provider_connections" in s or ("FROM gateways" in s and "SKIP LOCKED" not in s)]


def test_update_batch_has_no_topology_query_per_device(db, tenant, store, sql_log):
    _template(db, tenant, "BASIC", TemplateRole.BASIC.value)
    product = _product(db, tenant)
    devices = [_business_device(db, tenant, product=product, store=store) for _ in range(6)]
    job = create_update_job(db, tenant_id=tenant.id, device_ids=[d.id for d in devices], requested_by=None, reason="TEST")
    db.info.clear()
    sql_log.clear()

    process_update_job(db, job)

    # Topologie tenantu JEDNOU za job (connection + gateway = 2 dotazy), ne na zařízení.
    assert len(_topology_queries(sql_log)) == 2
    assert not [s for s in sql_log if "JOIN esl_provider_connections" in s]  # zamykací dotaz zůstal beze změny
    for device in devices:
        db.refresh(device)
        assert device.sync_status == SyncStatus.IN_SYNC

    sql_log.clear()
    process_update_job(db, create_update_job(db, tenant_id=tenant.id, device_ids=[d.id for d in devices], requested_by=None, reason="TEST"))
    assert _topology_queries(sql_log) == []  # další job ve stejné session už snímek má


def test_polling_has_no_topology_query_per_device(db, tenant, store, sql_log):
    from app.worker import poll_one_device

    other = _other_tenant(db)
    devices = [_business_device(db, tenant, store=store) for _ in range(4)] + [_business_device(db, other) for _ in range(2)]
    pairs = [(d.tenant_id, d.id) for d in devices]
    db.info.clear()
    sql_log.clear()

    prefetch_provider_connections(db, {tenant_id for tenant_id, _ in pairs})  # jako dávka v poll_device_states
    assert len(_topology_queries(sql_log)) == 2                                # connection + gateway pro celou dávku
    result = {"errors": 0, "recovery_suppressed": 0}
    for tenant_id, device_id in pairs:
        poll_one_device(db, tenant_id, device_id, result)

    assert result["errors"] == 0
    assert len(_topology_queries(sql_log)) == 2                                # a žádný další na zařízení


def test_connection_snapshot_is_session_scoped_not_global(db, tenant, store):
    """Snímek connection žije jen v Session.info — nová session čte znovu z PostgreSQL."""
    device = _business_device(db, tenant, store=store)
    assert build_adapter_context(device).connection_mode == "SIMULATED"
    assert device.provider_connection_id in db.info["esl_hardware_topology"].connections

    other_session = SessionLocal()
    try:
        assert "esl_hardware_topology" not in other_session.info
        same_device = other_session.get(ESLDevice, device.id)
        assert build_adapter_context(same_device).provider_connection_id == device.provider_connection_id
    finally:
        other_session.close()


# --- STATICKÉ POJISTKY --------------------------------------------------------------------------

_RUNTIME = [p for p in _APP.rglob("*.py") if "adapters" not in p.parts and "__pycache__" not in p.parts]
_V1_METHODS = {"connect", "disconnect", "update_display", "refresh_status", "get_status", "get_capabilities"}
_ADAPTER_RECEIVERS = {"adapter", "simulator", "sim", "_simulator"}


def _receiver_name(node: ast.AST) -> str | None:
    if isinstance(node, ast.Call):
        node = node.func
    return getattr(node, "id", None) or getattr(node, "attr", None)


def test_runtime_never_builds_a_legacy_context_directly():
    """Legacy kontext smí vzniknout jen ve fallbacku uvnitř app/hardware/compat.py."""
    offenders = set()
    for path in _RUNTIME:
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):  # jen kód, ne zmínky v docstringu
            names = [alias.name for alias in node.names] if isinstance(node, ast.ImportFrom) else [
                getattr(node, "id", None), getattr(node, "attr", None), getattr(node, "name", None)]
            if "build_legacy_adapter_context" in names:
                offenders.add(str(path.relative_to(_APP)))
    assert offenders == set()  # 8A-2B-4: legacy builder v aplikaci už neexistuje


def test_runtime_has_no_v1_adapter_calls():
    offenders = []
    for path in _RUNTIME:
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr in _V1_METHODS
                    and _receiver_name(node.func.value) in _ADAPTER_RECEIVERS):
                offenders.append(f"{path.relative_to(_APP)}:{node.lineno} {node.func.attr}()")
    assert offenders == []


def test_adapter_type_is_not_the_simulator_routing_truth():
    """`adapter_type == "simulator"` smí zůstat jen v explicitním, krátkém allowlistu."""
    allowed = {
        str(Path("hardware/simulator_topology.py")),    # rozhodnutí, která NOVÁ zařízení dostanou topologii
    }
    offenders = set()
    for path in _RUNTIME:
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Compare):
                names = {getattr(o, "attr", None) or getattr(o, "id", None) for o in (node.left, *node.comparators)}
                if "adapter_type" in names:
                    offenders.add(str(path.relative_to(_APP)))
    assert offenders == allowed


def test_no_health_incident_or_orchestration_scope_creep(db):
    tables = set(db.execute(text("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")).scalars())
    # hardware_operations / hardware_operation_attempts přinesl 8A-2B-6 (migrace d7e8f9a0b1c2).
    # rendered_artifacts přinesl 8A-2B-10 (migrace b1c2d3e4f5a6).
    assert not tables & {"provider_events", "store_connectors"}
    # Sloupce stavu displeje (desired/confirmed fingerprint, display_sync_state...) přinesl 8A-2B-5.
    # lifecycle_status přinesl 8A-2B-6 (app/hardware/device_lifecycle.py).
    assert not {c.name for c in ESLDevice.__table__.columns} & {"routing_mode"}
