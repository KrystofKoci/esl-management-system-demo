"""
8A-2B-1 — integrita tenant/store + doménový základ hardware vrstvy (DB/model testy).

Ověřuje, že invarianty vynucuje PostgreSQL (composite FK / UNIQUE / CHECK z migrace
a4b5c6d7e8f9), ne jen aplikační validace. Žádné API ani runtime chování — to v 2B-1 neexistuje.

PROVIDER CONNECTION · GATEWAY · GATEWAY HEALTH TRANSITION · DEVICE MODEL · ESL DEVICE · SCHEMA

Spouštění: `docker compose exec backend python -m pytest tests/test_8a2b1_domain_foundations.py -v`
"""
import uuid
from datetime import datetime, timezone

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from app.models.esl import ESLDevice
from app.models.hardware import (
    CONNECTION_MODES, GATEWAY_KINDS, ESLDeviceModel, ESLProviderConnection, Gateway, GatewayHealthTransition,
)
from app.models.store import Store
from app.models.tenant import Tenant

NOW = datetime.now(timezone.utc)


# --- helpers ------------------------------------------------------------------------------

def _save(db, obj):
    db.add(obj)
    db.commit()
    db.refresh(obj)
    return obj


def _expect_integrity_error(db, obj):
    db.add(obj)
    with pytest.raises(IntegrityError):
        db.commit()
    db.rollback()


def _other_tenant(db):
    return _save(db, Tenant(name=f"2B1 Other {uuid.uuid4().hex[:6]}", slug=f"2b1-other-{uuid.uuid4().hex[:8]}"))


def _store(db, tenant, name="2B1 Store"):
    return _save(db, Store(tenant_id=tenant.id, name=name, city="Praha"))


def _connection(tenant, store=None, **overrides):
    values = dict(
        tenant_id=tenant.id, store_id=store.id if store else None, name=f"conn-{uuid.uuid4().hex[:8]}",
        adapter_key="simulator", connection_mode="SIMULATED",
    )
    values.update(overrides)
    return ESLProviderConnection(**values)


def _gateway(tenant, store, connection, **overrides):
    values = dict(
        tenant_id=tenant.id, store_id=store.id, provider_connection_id=connection.id,
        name=f"gw-{uuid.uuid4().hex[:8]}", kind="LOGICAL_CONTROLLER",
    )
    values.update(overrides)
    return Gateway(**values)


def _device(tenant, store=None, **overrides):
    values = dict(
        tenant_id=tenant.id, hardware_id=f"2B1-{uuid.uuid4().hex[:10]}", adapter_type="simulator",
        store_id=store.id if store else None, display_colors=[],
    )
    values.update(overrides)
    return ESLDevice(**values)


def _device_model(**overrides):
    values = dict(
        adapter_key="simulator", external_model_code=f"SIM-{uuid.uuid4().hex[:8]}", name="Simulated 2.9",
        display_width=296, display_height=128, color_palette=["black", "white"], render_format="PNG",
    )
    values.update(overrides)
    return ESLDeviceModel(**values)


@pytest.fixture()
def hw(db, tenant, store):
    """Tenant A se dvěma prodejnami + tenant B s jednou; v každém tenantu connection a gateway."""
    store_a2 = _store(db, tenant, "2B1 A2")
    other = _other_tenant(db)
    store_b = _store(db, other, "2B1 B")
    conn_a = _save(db, _connection(tenant))
    conn_b = _save(db, _connection(other))
    return {
        "tenant_a": tenant, "store_a1": store, "store_a2": store_a2, "tenant_b": other, "store_b": store_b,
        "conn_a": conn_a, "conn_b": conn_b,
        "gw_a1": _save(db, _gateway(tenant, store, conn_a)),
        "gw_a2": _save(db, _gateway(tenant, store_a2, conn_a)),
        "gw_b": _save(db, _gateway(other, store_b, conn_b)),
    }


# --- PROVIDER CONNECTION --------------------------------------------------------------------

def test_tenant_wide_connection_allowed(db, tenant):
    conn = _save(db, _connection(tenant))
    assert conn.store_id is None
    assert (conn.admin_state, conn.circuit_state, conn.config, conn.limits) == ("DISABLED", "CLOSED", {}, {})


def test_store_scoped_connection_same_tenant_allowed(db, tenant, store):
    conn = _save(db, _connection(tenant, store))
    assert conn.store_id == store.id


def test_connection_with_foreign_tenant_store_rejected(db, tenant):
    foreign_store = _store(db, _other_tenant(db))
    _expect_integrity_error(db, _connection(tenant, foreign_store))


def test_connection_name_unique_per_tenant_only(db, tenant):
    _save(db, _connection(tenant, name="Vendor cloud"))
    _expect_integrity_error(db, _connection(tenant, name="Vendor cloud"))
    assert _save(db, _connection(_other_tenant(db), name="Vendor cloud")).id is not None


@pytest.mark.parametrize("mode", CONNECTION_MODES)
def test_connection_modes_accepted(db, tenant, mode):
    assert _save(db, _connection(tenant, connection_mode=mode)).connection_mode == mode


@pytest.mark.parametrize("field,value", [
    ("connection_mode", "CARRIER_PIGEON"), ("admin_state", "MAYBE"), ("circuit_state", "MELTED"),
])
def test_connection_unknown_enum_value_rejected(db, tenant, field, value):
    _expect_integrity_error(db, _connection(tenant, **{field: value}))


# --- GATEWAY --------------------------------------------------------------------------------

def test_gateway_same_tenant_store_connection_valid(db, hw):
    gw = hw["gw_a1"]
    assert (gw.lifecycle_status, gw.health_status) == ("PENDING", "UNKNOWN")
    assert (gw.reported_capabilities, gw.attributes, gw.reported_metrics) == ({}, {}, {})


def test_gateway_cross_tenant_store_rejected(db, hw):
    _expect_integrity_error(db, _gateway(hw["tenant_a"], hw["store_b"], hw["conn_a"]))


def test_gateway_cross_tenant_provider_connection_rejected(db, hw):
    _expect_integrity_error(db, _gateway(hw["tenant_a"], hw["store_a1"], hw["conn_b"]))


def test_tenant_wide_connection_serves_multiple_stores(db, hw):
    assert hw["conn_a"].store_id is None
    assert hw["gw_a1"].provider_connection_id == hw["gw_a2"].provider_connection_id == hw["conn_a"].id
    assert hw["gw_a1"].store_id != hw["gw_a2"].store_id


def test_gateway_lifecycle_and_health_are_independent(db, hw):
    gw = _save(db, _gateway(hw["tenant_a"], hw["store_a1"], hw["conn_a"], lifecycle_status="ACTIVE", health_status="OFFLINE"))
    assert (gw.lifecycle_status, gw.health_status) == ("ACTIVE", "OFFLINE")


@pytest.mark.parametrize("kind", GATEWAY_KINDS)
def test_gateway_kinds_accepted(db, hw, kind):
    assert _save(db, _gateway(hw["tenant_a"], hw["store_a1"], hw["conn_a"], kind=kind)).kind == kind


@pytest.mark.parametrize("field,value", [
    ("kind", "TOASTER"), ("lifecycle_status", "ONLINE"), ("health_status", "ACTIVE"),
])
def test_gateway_unknown_enum_value_rejected(db, hw, field, value):
    _expect_integrity_error(db, _gateway(hw["tenant_a"], hw["store_a1"], hw["conn_a"], **{field: value}))


def test_gateway_name_unique_per_store(db, hw):
    _save(db, _gateway(hw["tenant_a"], hw["store_a1"], hw["conn_a"], name="Sklad"))
    _expect_integrity_error(db, _gateway(hw["tenant_a"], hw["store_a1"], hw["conn_a"], name="Sklad"))
    assert _save(db, _gateway(hw["tenant_a"], hw["store_a2"], hw["conn_a"], name="Sklad")).id is not None


def test_gateway_table_has_no_vendor_column(db):
    columns = {c.name for c in Gateway.__table__.columns}
    assert "vendor" not in columns and "manufacturer" not in columns


# --- GATEWAY HEALTH TRANSITION --------------------------------------------------------------

def _transition(gateway, **overrides):
    values = dict(
        tenant_id=gateway.tenant_id, store_id=gateway.store_id, gateway_id=gateway.id,
        from_status=None, to_status="ONLINE", observed_at=NOW,
    )
    values.update(overrides)
    return GatewayHealthTransition(**values)


def test_health_transition_valid(db, hw):
    first = _save(db, _transition(hw["gw_a1"]))
    second = _save(db, _transition(hw["gw_a1"], from_status="ONLINE", to_status="OFFLINE", reason="timeout", source="POLL"))
    assert first.from_status is None and first.created_at is not None
    assert (second.from_status, second.to_status) == ("ONLINE", "OFFLINE")


def test_health_transition_wrong_store_rejected(db, hw):
    _expect_integrity_error(db, _transition(hw["gw_a1"], store_id=hw["store_a2"].id))


def test_health_transition_wrong_tenant_rejected(db, hw):
    _expect_integrity_error(db, _transition(hw["gw_a1"], tenant_id=hw["tenant_b"].id))


@pytest.mark.parametrize("field,value", [("to_status", "ACTIVE"), ("from_status", "PENDING")])
def test_health_transition_unknown_status_rejected(db, hw, field, value):
    _expect_integrity_error(db, _transition(hw["gw_a1"], **{field: value}))


# --- DEVICE MODEL ---------------------------------------------------------------------------

def test_device_model_unique_adapter_key_and_model_code(db):
    model = _save(db, _device_model())
    assert (model.max_pages, model.capabilities, model.capability_schema_version) == (1, {}, 1)
    _expect_integrity_error(db, _device_model(external_model_code=model.external_model_code))
    # stejný kód modelu u JINÉHO adaptéru je jiný model
    assert _save(db, _device_model(adapter_key="other-vendor", external_model_code=model.external_model_code)).id


def test_device_model_is_global_not_tenant_owned():
    assert "tenant_id" not in {c.name for c in ESLDeviceModel.__table__.columns}


@pytest.mark.parametrize("overrides", [{"display_width": 0}, {"display_height": -1}, {"max_pages": 0}])
def test_device_model_invalid_dimensions_rejected(db, overrides):
    _expect_integrity_error(db, _device_model(**overrides))


# --- ESL DEVICE: store ----------------------------------------------------------------------

def test_device_same_tenant_store_valid(db, tenant, store):
    device = _save(db, _device(tenant, store))
    assert device.store_id == store.id
    # 8A-2B-3: simulované zařízení dostává systémovou connection + gateway (v testech přes conftest);
    # ostatní nové sloupce zůstávají prázdné — DB nic dalšího nevyžaduje.
    assert device.provider_connection_id is not None and device.gateway_id is not None
    assert (device.last_seen_gateway_id, device.device_model_id, device.external_device_id,
            device.capability_overrides, device.retired_at, device.replaced_by_device_id) == (None,) * 6


def test_device_cross_tenant_store_rejected_by_db(db, hw):
    _expect_integrity_error(db, _device(hw["tenant_a"], hw["store_b"]))


def test_device_cross_tenant_store_rejected_by_db_on_update(db, hw):
    device = _save(db, _device(hw["tenant_a"], hw["store_a1"]))
    device.store_id = hw["store_b"].id
    with pytest.raises(IntegrityError):
        db.commit()
    db.rollback()
    db.refresh(device)
    assert device.store_id == hw["store_a1"].id


def test_device_cross_tenant_store_rejected_by_raw_sql(db, hw):
    """Pojistka je v DB, ne v ORM: i přímý INSERT mimo aplikaci skončí na composite FK."""
    with pytest.raises(IntegrityError) as exc:
        db.execute(text(
            "INSERT INTO esl_devices (id, tenant_id, hardware_id, manufacturer, model, adapter_type, display_colors, "
            "capabilities, status, sync_status, applied_promo, store_id) VALUES (:id, :tenant, :hw, 'simulator', 'SIM-1', "
            "'simulator', '[]', '{}', 'UNKNOWN', 'UNKNOWN', false, :store)"
        ), {"id": uuid.uuid4(), "tenant": hw["tenant_a"].id, "hw": f"2B1-{uuid.uuid4().hex[:10]}", "store": hw["store_b"].id})
    db.rollback()
    assert "fk_esl_devices_store_tenant" in str(exc.value)


def test_storeless_device_valid(db, tenant):
    assert _save(db, _device(tenant)).store_id is None


# --- ESL DEVICE: provider connection ----------------------------------------------------------

def test_device_provider_connection_same_tenant_valid(db, hw):
    device = _save(db, _device(hw["tenant_a"], hw["store_a1"], provider_connection_id=hw["conn_a"].id))
    assert device.provider_connection_id == hw["conn_a"].id
    # tenant-wide connection smí mít i storeless zařízení
    assert _save(db, _device(hw["tenant_a"], provider_connection_id=hw["conn_a"].id)).id is not None


def test_device_provider_connection_cross_tenant_rejected(db, hw):
    _expect_integrity_error(db, _device(hw["tenant_a"], hw["store_a1"], provider_connection_id=hw["conn_b"].id))


# --- ESL DEVICE: gateway --------------------------------------------------------------------

def test_device_gateway_same_tenant_and_store_valid(db, hw):
    device = _save(db, _device(
        hw["tenant_a"], hw["store_a1"], gateway_id=hw["gw_a1"].id, last_seen_gateway_id=hw["gw_a1"].id,
    ))
    assert device.gateway_id == device.last_seen_gateway_id == hw["gw_a1"].id


@pytest.mark.parametrize("column", ["gateway_id", "last_seen_gateway_id"])
def test_device_gateway_cross_tenant_rejected(db, hw, column):
    _expect_integrity_error(db, _device(hw["tenant_a"], hw["store_a1"], **{column: hw["gw_b"].id}))


@pytest.mark.parametrize("column", ["gateway_id", "last_seen_gateway_id"])
def test_device_gateway_same_tenant_wrong_store_rejected(db, hw, column):
    _expect_integrity_error(db, _device(hw["tenant_a"], hw["store_a1"], **{column: hw["gw_a2"].id}))


@pytest.mark.parametrize("column", ["gateway_id", "last_seen_gateway_id"])
def test_storeless_device_cannot_have_gateway(db, hw, column):
    """MATCH SIMPLE by u store_id NULL composite FK přeskočil — drží to CHECK."""
    _expect_integrity_error(db, _device(hw["tenant_a"], **{column: hw["gw_a1"].id}))


# --- ESL DEVICE: device model / replacement / hardware_id -----------------------------------

def test_device_model_fk(db, tenant, store):
    model = _save(db, _device_model())
    assert _save(db, _device(tenant, store, device_model_id=model.id)).device_model_id == model.id
    _expect_integrity_error(db, _device(tenant, store, device_model_id=uuid.uuid4()))


def test_device_replacement_link_same_tenant_valid(db, tenant, store):
    new = _save(db, _device(tenant, store))
    # 8A-2B-6: retired_at a lifecycle RETIRED říkají totéž (CHECK ck_esl_devices_retired_consistent).
    old = _save(db, _device(tenant, store, replaced_by_device_id=new.id, retired_at=NOW, lifecycle_status="RETIRED"))
    assert old.replaced_by_device_id == new.id


def test_device_replacement_link_cross_tenant_rejected(db, hw):
    foreign = _save(db, _device(hw["tenant_b"], hw["store_b"]))
    _expect_integrity_error(db, _device(hw["tenant_a"], hw["store_a1"], replaced_by_device_id=foreign.id))


def test_device_cannot_replace_itself(db, tenant, store):
    device = _save(db, _device(tenant, store))
    device.replaced_by_device_id = device.id
    with pytest.raises(IntegrityError):
        db.commit()
    db.rollback()


def test_legacy_global_hardware_id_uniqueness_preserved(db, hw):
    """2B-1 globální unikátnost NEoslabuje — ani napříč tenanty, ani s různými connection."""
    hardware_id = f"2B1-{uuid.uuid4().hex[:10]}"
    _save(db, _device(hw["tenant_a"], hw["store_a1"], hardware_id=hardware_id, provider_connection_id=hw["conn_a"].id))
    _expect_integrity_error(db, _device(hw["tenant_b"], hw["store_b"], hardware_id=hardware_id, provider_connection_id=hw["conn_b"].id))
    _expect_integrity_error(db, _device(hw["tenant_a"], hw["store_a1"], hardware_id=hardware_id))


# --- SCHEMA (katalog PostgreSQL) ------------------------------------------------------------

def _constraints(db, table):
    rows = db.execute(text(
        "SELECT conname, contype, convalidated, pg_get_constraintdef(oid) FROM pg_constraint "
        "WHERE conrelid = CAST(:t AS regclass)"), {"t": table}).all()
    return {r[0]: (r[1], r[2], r[3]) for r in rows}


def test_device_store_composite_fk_exists_and_is_validated(db):
    contype, validated, definition = _constraints(db, "esl_devices")["fk_esl_devices_store_tenant"]
    assert (contype, validated) == ("f", True)
    assert definition == "FOREIGN KEY (store_id, tenant_id) REFERENCES stores(id, tenant_id)"


def test_composite_unique_targets_exist(db):
    assert _constraints(db, "stores")["uq_stores_id_tenant_id"][2] == "UNIQUE (id, tenant_id)"
    assert _constraints(db, "esl_devices")["uq_esl_devices_id_tenant_id"][2] == "UNIQUE (id, tenant_id)"
    assert _constraints(db, "esl_devices")["uq_esl_devices_hardware_id"][2] == "UNIQUE (hardware_id)"
    assert _constraints(db, "esl_provider_connections")["uq_esl_provider_connections_id_tenant_id"][2] == "UNIQUE (id, tenant_id)"
    assert _constraints(db, "gateways")["uq_gateways_id_tenant_id_store_id"][2] == "UNIQUE (id, tenant_id, store_id)"


def test_future_per_connection_hardware_uniqueness_index_prepared(db):
    definition = db.execute(text(
        "SELECT indexdef FROM pg_indexes WHERE indexname = 'uq_esl_devices_provider_connection_hardware_id'")).scalar()
    assert definition is not None and "UNIQUE" in definition
    assert "(provider_connection_id, hardware_id)" in definition
    assert "provider_connection_id IS NOT NULL" in definition and "retired_at IS NULL" in definition


def test_no_invalid_indexes_or_unvalidated_constraints(db):
    assert db.execute(text("SELECT count(*) FROM pg_index WHERE NOT indisvalid")).scalar() == 0
    assert db.execute(text("SELECT count(*) FROM pg_constraint WHERE NOT convalidated")).scalar() == 0


def test_out_of_scope_tables_not_created(db):
    """Zadání body 30–33: tyto tabulky/sloupce patří do pozdějších ticketů."""
    tables = set(db.execute(text("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")).scalars())
    # hardware_operations / hardware_operation_attempts přinesl 8A-2B-6 (migrace d7e8f9a0b1c2).
    # rendered_artifacts přinesl 8A-2B-10 (migrace b1c2d3e4f5a6).
    assert not tables & {"provider_events", "store_connectors", "gateway_hardware_history"}
    # Sloupce stavu displeje (desired/confirmed fingerprint, display_sync_state...) přinesl 8A-2B-5.
    device_columns = {c.name for c in ESLDevice.__table__.columns}
    # lifecycle_status přinesl 8A-2B-6; stav operace a lease žijí v hardware_operations, ne na zařízení.
    assert not device_columns & {"routing_mode", "operation_state", "lease_owner"}
