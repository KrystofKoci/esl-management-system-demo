"""
8A-2B-4 — správa ProviderConnection / Gateway, RBAC, tajemství, fail-closed runtime, čerstvost snímku.

PROVIDER CRUD · NF-4 · GATEWAY CRUD · RBAC · SYSTÉMOVÁ TOPOLOGIE · TAJEMSTVÍ · RUNTIME GATING · CACHE · AUDIT

Spouštění: `docker compose exec backend python -m pytest tests/test_8a2b4_hardware_management.py -v`
"""
import hashlib
import json
import uuid

import pytest
from fastapi.testclient import TestClient

from app.adapters.esl import registry as v1_registry
from app.db.session import SessionLocal
from app.hardware import compat
from app.hardware.compat import (
    CREDENTIALS_UNAVAILABLE, DEVICE_NOT_LINKED, GATEWAY_DISABLED, GATEWAY_NOT_ACTIVE, GATEWAY_RETIRED,
    PROVIDER_CONNECTION_DISABLED, build_adapter_context, query_device, submit_display_update,
)
from app.hardware.contracts import (
    AdapterDescriptor, ConfirmationLevel, EncodedPayload, ESLAdapterV2, HealthObservation, OperationKind, OutcomeClass,
    ProviderCapabilities, QueryResult, SecretHandle, SubmitOutcome,
)
from app.hardware.registry import register_adapter
from app.hardware.secrets import (  # noqa: I001
    raw_secret_resolver,
    SecretReferenceUnavailable, SecretStoreNotConfigured, UnconfiguredSecretResolver, get_secret_resolver,
    set_secret_resolver,
)
from app.hardware.simulator_topology import simulator_connection_id, simulator_gateway_id
from app.main import app
from app.models.audit import AuditLog
from app.models.auth import RoleName
from app.models.esl import ESLDevice, ESLUpdateJobItem, JobStatus, SyncStatus, TemplateRole
from app.models.hardware import ESLProviderConnection, Gateway
from app.services.esl_update_service import create_update_job, process_update_job
from test_8a2b1_domain_foundations import _other_tenant, _store
from test_process_job_item_effective_pricing import _device as _business_device
from test_process_job_item_effective_pricing import _product, _template
from test_recovery_2 import _auth, _user

client = TestClient(app, raise_server_exceptions=False)
SECRET, REF = "synthetic-secret-value-2b4", "vault://esl/test/ref-2b4"
PC, GW = "/api/provider-connections", "/api/gateways"


class _ManagedAdapter(ESLAdapterV2):
    """Testovací v2 adaptér: vyžaduje přihlašovací údaje, umí probe, zaznamenává volání."""

    def __init__(self):
        self.calls: list[tuple[str, object]] = []

    def describe(self):
        return AdapterDescriptor("mgmt_fake", "Managed fake", ProviderCapabilities(
            supports_batch_submit=False, supports_async_operations=False, supports_operation_id=False,
            supports_idempotency_key=False, supports_status_query=True, supports_readback=False, supports_webhooks=False,
            supports_discovery=False, supports_health_observation=True,
            max_confirmation_level=ConfirmationLevel.DEVICE_ACKNOWLEDGED,
            supported_operations=frozenset({OperationKind.DISPLAY_UPDATE}), supported_payload_formats=("PNG",),
            supported_connection_modes=("VENDOR_CLOUD", "LOCAL_GATEWAY_API"), requires_credentials=True,
        ))

    def validate_connection_config(self, connection_mode, config, endpoint):
        return ["config: region je povinný"] if "region" not in config else []

    def encode(self, image, model=None):
        return EncodedPayload(image.data, image.format, hashlib.sha256(image.data).hexdigest())

    def submit(self, context, requests):
        self.calls.append(("submit", context))
        return [SubmitOutcome(r.request_id, OutcomeClass.ACCEPTED, confirmation_level=ConfirmationLevel.DEVICE_ACKNOWLEDGED) for r in requests]

    def query(self, context, targets, *, fresh=True):
        self.calls.append(("query", context))
        return [QueryResult(target=t, outcome_class=OutcomeClass.CONFIRMED, known=True, reachable=True, device_status="ONLINE") for t in targets]

    def observe_health(self, context, gateway_ids=()):
        self.calls.append(("probe", context))
        return [HealthObservation(reachable=True, gateway_id=g, status="ONLINE") for g in gateway_ids] or [HealthObservation(reachable=True, status="ONLINE")]


class _FakeSecrets:
    def __init__(self, values):
        self.values = values

    def resolve(self, reference, *, tenant_id):
        if reference not in self.values:
            raise SecretReferenceUnavailable()
        return SecretHandle(self.values[reference])

    def exists(self, reference, *, tenant_id):
        return reference in self.values


@pytest.fixture()
def adapter():
    instance = _ManagedAdapter()
    register_adapter("mgmt_fake", instance)
    yield instance
    v1_registry._ADAPTERS.pop("mgmt_fake")


@pytest.fixture()
def secrets():
    previous = set_secret_resolver(_FakeSecrets({REF: SECRET}))
    yield
    set_secret_resolver(previous)


@pytest.fixture()
def w(db, tenant, store, adapter):
    store_b = _store(db, tenant, "2B4 B")
    other = _other_tenant(db)
    return {
        "tenant": tenant, "a": store, "b": store_b, "other": other, "other_store": _store(db, other, "2B4 other"),
        "admin": _auth(_user(db, tenant, RoleName.TENANT_ADMIN)), "super": _auth(_user(db, tenant, RoleName.SUPER_ADMIN)),
        "manager": _auth(_user(db, tenant, RoleName.STORE_MANAGER, [store])),
        "operator": _auth(_user(db, tenant, RoleName.STORE_OPERATOR, [store])),
        "readonly": _auth(_user(db, tenant, RoleName.READ_ONLY, [store])),
        "outsider": _auth(_user(db, other, RoleName.TENANT_ADMIN)),
    }


def _body(**overrides):
    # 8A-2B-5: mgmt_fake neumí readback (max DEVICE_ACKNOWLEDGED) — výchozí požadavek DISPLAY_CONFIRMED by
    # nikdy nesplnil, takže connection musí úroveň potvrzení snížit výslovně, jinak ji nejde povolit.
    body = {"name": f"conn-{uuid.uuid4().hex[:8]}", "adapter_key": "mgmt_fake", "connection_mode": "VENDOR_CLOUD",
            "endpoint": "https://provider.example.test/api", "config": {"region": "eu"},
            "required_confirmation_level": "DEVICE_ACKNOWLEDGED"}
    body.update(overrides)
    return body


def _conn(w, **overrides) -> dict:
    response = client.post(PC, json=_body(**overrides), headers=w["admin"])
    assert response.status_code == 201, response.text
    return response.json()


def _gw(w, connection_id, store, **overrides):
    body = {"store_id": str(store.id), "provider_connection_id": connection_id, "name": f"gw-{uuid.uuid4().hex[:8]}",
            "kind": "DEDICATED_GATEWAY"}
    body.update(overrides)
    return client.post(GW, json=body, headers=w["admin"])


def _audits(db, entity_id) -> list[AuditLog]:
    db.expire_all()
    return db.query(AuditLog).filter(AuditLog.entity_id == str(entity_id)).order_by(AuditLog.timestamp).all()


# --- PROVIDER CRUD ------------------------------------------------------------------------------

def test_create_connection_is_disabled_tenant_bound_and_sanitized(db, w):
    created = _conn(w, credential_ref=REF, store_id=str(w["a"].id))
    assert (created["admin_state"], created["credentials_configured"], created["system_owned"]) == ("DISABLED", True, False)
    assert (created["tenant_id"], created["store_id"]) == (str(w["tenant"].id), str(w["a"].id))
    assert "credential_ref" not in created and REF not in json.dumps(created)
    row = db.get(ESLProviderConnection, uuid.UUID(created["id"]))
    assert row.credential_ref == REF  # jen odkaz; hodnota tajemství se nikam neukládá
    # klient si tenant nevybírá
    assert client.post(PC, json=_body(tenant_id=str(w["other"].id)), headers=w["admin"]).status_code == 422
    detail = client.get(f"{PC}/{created['id']}", headers=w["super"]).json()
    assert "credential_ref" not in detail and detail["credentials_configured"] is True


@pytest.mark.parametrize("overrides,status", [
    ({"adapter_key": "no_such_adapter"}, 422), ({"adapter_key": "minew"}, 422), ({"connection_mode": "TELEPATHY"}, 422),
    ({"connection_mode": "SIMULATED"}, 422),            # platný režim, ale tento adaptér ho nepodporuje
    ({"config": {}}, 422),                               # validaci configu vlastní adaptér
    ({"name": "__system_simulator__"}, 422), ({"config": {"region": "eu", "system_owned": True}}, 422),
    ({"store_id": str(uuid.uuid4())}, 404), ({"credential_ref": "  "}, 422),
])
def test_create_connection_rejects_invalid_input(w, overrides, status):
    assert client.post(PC, json=_body(**overrides), headers=w["admin"]).status_code == status


def test_duplicate_name_and_foreign_store_are_rejected(w):
    created = _conn(w)
    assert client.post(PC, json=_body(name=created["name"]), headers=w["admin"]).status_code == 409
    assert client.post(PC, json=_body(store_id=str(w["other_store"].id)), headers=w["admin"]).status_code == 404


@pytest.mark.parametrize("config", [
    {"region": "eu", "password": "x"}, {"region": "eu", "API-Key": "x"}, {"region": "eu", "auth": {"client_secret": "x"}},
    {"region": "eu", "items": [{"access_token": "x"}]}, {"region": "eu", "db_password": "x"}, {"region": "eu", "Credentials": {}},
])
def test_secret_bearing_config_keys_are_rejected(w, config):
    response = client.post(PC, json=_body(config=config), headers=w["admin"])
    assert response.status_code == 422 and "credential_ref" in response.json()["detail"]


def test_harmless_config_keys_are_not_false_positives(w):
    config = {"region": "eu", "token_ttl_seconds": 30, "secret_rotation_days": 90, "password_policy": "strict", "timeout": 5}
    assert _conn(w, config=config)["config"] == config
    too_deep = {"region": "eu", "a": {"b": {"c": {"d": {"e": {"f": 1}}}}}}
    assert client.post(PC, json=_body(config=too_deep), headers=w["admin"]).status_code == 422
    assert client.post(PC, json=_body(config={"region": "eu", "blob": "x" * 20000}), headers=w["admin"]).status_code == 422


@pytest.mark.parametrize("endpoint,status", [
    ("https://user:pw@provider.example.test", 422), ("https://provider.example.test/a b", 422), ("provider.example.test", 422),
    ("https://", 422), ("https://provider.example.test:notaport/", 422),
    ("http://10.0.0.5:8080/gw", 201), ("mqtts://broker.example.test:8883", 201), (None, 201),
])
def test_endpoint_is_structurally_validated(w, endpoint, status):
    assert client.post(PC, json=_body(endpoint=endpoint), headers=w["admin"]).status_code == status


def test_safe_patch_structural_immutability_and_credential_semantics(db, w):
    created = _conn(w, credential_ref=REF)
    url = f"{PC}/{created['id']}"
    for field, value in (("adapter_key", "simulator"), ("connection_mode", "LOCAL_GATEWAY_API"), ("tenant_id", str(w["other"].id)),
                         ("admin_state", "ENABLED"), ("circuit_state", "OPEN")):
        assert client.patch(url, json={field: value}, headers=w["admin"]).status_code == 422  # není ve schématu
    patched = client.patch(url, json={"name": "renamed", "config": {"region": "us"}, "endpoint": None}, headers=w["admin"]).json()
    assert (patched["name"], patched["config"], patched["endpoint"], patched["credentials_configured"]) == ("renamed", {"region": "us"}, None, True)
    assert client.patch(url, json={"config": {"nope": 1}}, headers=w["admin"]).status_code == 422       # adaptér config odmítl
    assert client.get(url, headers=w["admin"]).json()["config"] == {"region": "us"}                      # a nic se nezměnilo
    assert client.patch(url, json={"credential_ref": ""}, headers=w["admin"]).status_code == 422         # nejednoznačné
    assert client.patch(url, json={"credential_ref": None}, headers=w["admin"]).json()["credentials_configured"] is False
    assert client.patch(url, json={"credential_ref": "vault://other"}, headers=w["admin"]).json()["credentials_configured"] is True


def test_enable_requires_valid_config_and_resolvable_credentials(db, w):
    created = _conn(w)
    url = f"{PC}/{created['id']}"
    missing = client.post(f"{url}/enable", headers=w["admin"])
    assert missing.status_code == 422 and "Adaptér vyžaduje přihlašovací údaje" in missing.json()["detail"]["problems"]
    client.patch(url, json={"credential_ref": REF}, headers=w["admin"])
    unresolved = client.post(f"{url}/enable", headers=w["admin"])                 # výchozí resolver nic nerozřeší
    assert unresolved.status_code == 422 and REF not in unresolved.text and SECRET not in unresolved.text
    # 8A-2B-12A: get_secret_resolver() vrací obal s evidencí přístupu; vnitřní resolver je beze změny.
    assert isinstance(raw_secret_resolver(), UnconfiguredSecretResolver)
    previous = set_secret_resolver(_FakeSecrets({REF: SECRET}))
    try:
        validation = client.post(f"{url}/validate", headers=w["admin"]).json()
        assert validation == {"valid": True, "problems": [], "credentials_configured": True, "credentials_required": True,
                              "credentials_resolvable": True}
        assert client.post(f"{url}/enable", headers=w["admin"]).json()["admin_state"] == "ENABLED"
        assert client.post(f"{url}/enable", headers=w["admin"]).json()["admin_state"] == "ENABLED"   # idempotentní
    finally:
        set_secret_resolver(previous)
    assert client.post(f"{url}/disable", headers=w["admin"]).json()["admin_state"] == "DISABLED"
    # 8A-2B-12A: změna odkazu na přihlašovací údaje zapisuje navíc bezpečnostní událost (bez `operation`).
    audits = _audits(db, created["id"])
    assert [a.event_code for a in audits if a.category == "SECURITY"] == ["CREDENTIAL_REF_CHANGED"]
    operations = [a.details["operation"] for a in audits if a.category != "SECURITY"]
    assert operations == ["PROVIDER_CONNECTION_CREATED", "PROVIDER_CONNECTION_UPDATED", "PROVIDER_CONNECTION_ENABLED",
                          "PROVIDER_CONNECTION_DISABLED"]


def test_delete_only_unused_disabled_connections(db, w, secrets):
    created = _conn(w, credential_ref=REF)
    url = f"{PC}/{created['id']}"
    client.post(f"{url}/enable", headers=w["admin"])
    assert client.delete(url, headers=w["admin"]).status_code == 409             # nejdřív vypnout
    client.post(f"{url}/disable", headers=w["admin"])
    gateway = _gw(w, created["id"], w["a"]).json()
    assert client.delete(url, headers=w["admin"]).status_code == 409             # odkazuje na ni gateway
    assert client.delete(f"{GW}/{gateway['id']}", headers=w["admin"]).status_code == 204
    assert client.delete(url, headers=w["admin"]).status_code == 204
    assert client.get(url, headers=w["admin"]).status_code == 404
    assert _audits(db, created["id"])[-1].details["operation"] == "PROVIDER_CONNECTION_DELETED"


def test_list_filters_and_pagination(w):
    a = _conn(w, store_id=str(w["a"].id))
    _conn(w, connection_mode="LOCAL_GATEWAY_API")
    page = client.get(f"{PC}?adapter_key=mgmt_fake&limit=1", headers=w["admin"]).json()
    assert (page["total"], len(page["items"]), page["limit"], page["offset"]) == (2, 1, 1, 0)
    assert [c["id"] for c in client.get(f"{PC}?store_id={w['a'].id}", headers=w["admin"]).json()["items"]] == [a["id"]]
    assert client.get(f"{PC}?connection_mode=LOCAL_GATEWAY_API&admin_state=DISABLED", headers=w["admin"]).json()["total"] == 1
    assert client.get(f"{PC}?limit=201", headers=w["admin"]).status_code == 422   # žádné neomezené výpisy
    assert client.get(f"{PC}?admin_state=MAYBE", headers=w["admin"]).status_code == 422


# --- RBAC ---------------------------------------------------------------------------------------

def test_provider_api_is_admin_only_and_tenant_isolated(db, w):
    created = _conn(w, credential_ref=REF)
    url = f"{PC}/{created['id']}"
    before = db.query(AuditLog).count()
    for role in ("manager", "operator", "readonly"):
        assert client.get(PC, headers=w[role]).status_code == 403
        assert client.get(url, headers=w[role]).status_code == 403
        assert client.post(PC, json=_body(), headers=w[role]).status_code == 403
        for action in ("enable", "disable", "validate", "probe"):
            assert client.post(f"{url}/{action}", headers=w[role]).status_code == 403
        assert client.patch(url, json={"name": "x"}, headers=w[role]).status_code == 403
        assert client.delete(url, headers=w[role]).status_code == 403
    # cizí tenant: stejné 404 jako neexistující ID (žádný existence oracle)
    missing = client.get(f"{PC}/{uuid.uuid4()}", headers=w["outsider"])
    for response in (client.get(url, headers=w["outsider"]), client.patch(url, json={"name": "x"}, headers=w["outsider"]),
                     client.post(f"{url}/disable", headers=w["outsider"]), client.delete(url, headers=w["outsider"])):
        assert (response.status_code, response.json()) == (missing.status_code, missing.json()) == (404, {"detail": "Provider connection nenalezena"})
    assert client.get(PC, headers=w["outsider"]).json()["total"] == 0
    assert client.get(PC).status_code in (401, 403)
    db.expire_all()
    assert db.query(AuditLog).count() == before                                   # neúspěšný pokus nevytvoří audit
    assert db.get(ESLProviderConnection, uuid.UUID(created["id"])).name == created["name"]


def test_gateway_reads_are_store_scoped_and_mutations_admin_only(db, w):
    connection = _conn(w)
    gw_a, gw_b = _gw(w, connection["id"], w["a"]).json(), _gw(w, connection["id"], w["b"]).json()
    for role in ("manager", "operator", "readonly"):
        listed = client.get(GW, headers=w[role]).json()
        assert [g["id"] for g in listed["items"]] == [gw_a["id"]]                 # jen vlastní prodejna
        assert client.get(f"{GW}/{gw_a['id']}", headers=w[role]).status_code == 200
        assert client.get(f"{GW}/{gw_b['id']}", headers=w[role]).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
        assert client.get(f"{GW}?store_id={w['b'].id}", headers=w[role]).status_code == 200  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
        # změny gateway store-scoped rolím NEpatří (otevřené rozhodnutí architektury se tu neřeší)
        assert _gw({**w, "admin": w[role]}, connection["id"], w["a"]).status_code == 403
        assert client.patch(f"{GW}/{gw_a['id']}", json={"name": "x"}, headers=w[role]).status_code == 403
        for action in ("disable", "enable", "retire", "probe"):
            assert client.post(f"{GW}/{gw_a['id']}/{action}", headers=w[role]).status_code == 403
        assert client.delete(f"{GW}/{gw_a['id']}", headers=w[role]).status_code == 403
    assert client.get(GW, headers=w["admin"]).json()["total"] == 2
    assert client.get(f"{GW}/{gw_a['id']}", headers=w["outsider"]).status_code == 404
    assert client.post(f"{GW}/{gw_a['id']}/retire", headers=w["outsider"]).status_code == 404
    # čtenář gateway nevidí konfiguraci connection
    visible = json.dumps(client.get(f"{GW}/{gw_a['id']}", headers=w["manager"]).json())
    assert not any(marker in visible for marker in ("config", "endpoint", "credential", "provider.example.test"))
    db.expire_all()
    assert db.get(Gateway, uuid.UUID(gw_a["id"])).lifecycle_status == "PENDING"


# --- NF-4 ---------------------------------------------------------------------------------------

def test_nf4_store_scoped_connection_serves_only_its_store(db, w):
    tenant_wide, scoped_a = _conn(w), _conn(w, store_id=str(w["a"].id))
    assert _gw(w, tenant_wide["id"], w["a"]).status_code == 201                    # 1) tenant-wide + A
    assert _gw(w, tenant_wide["id"], w["b"]).status_code == 201                    # 2) tenant-wide + B
    assert _gw(w, scoped_a["id"], w["a"]).status_code == 201                       # 3) scoped A + A
    wrong = _gw(w, scoped_a["id"], w["b"])                                         # 4) scoped A + B
    assert wrong.status_code == 409 and wrong.json()["detail"] == "Provider connection je vázaná na jinou prodejnu"
    assert _gw(w, scoped_a["id"], w["other_store"]).status_code == 404             # 5) cizí tenant (prodejna)
    foreign = client.post(GW, json={"store_id": str(w["other_store"].id), "provider_connection_id": tenant_wide["id"],
                                    "name": "x", "kind": "DEDICATED_GATEWAY"}, headers=w["outsider"])
    assert foreign.status_code == 404                                              # 5) cizí tenant (connection)
    narrowed = client.patch(f"{PC}/{tenant_wide['id']}", json={"store_id": str(w["a"].id)}, headers=w["admin"])
    assert narrowed.status_code == 409                                             # 6) zúžení by zneplatnilo gateway v B
    unused = _conn(w)
    assert client.patch(f"{PC}/{unused['id']}", json={"store_id": str(w["a"].id)}, headers=w["admin"]).json()["store_id"] == str(w["a"].id)  # 7)
    assert client.patch(f"{PC}/{unused['id']}", json={"store_id": None}, headers=w["admin"]).json()["store_id"] is None
    db.expire_all()
    assert db.query(Gateway).join(ESLProviderConnection, ESLProviderConnection.id == Gateway.provider_connection_id).filter(
        ESLProviderConnection.store_id.isnot(None), ESLProviderConnection.store_id != Gateway.store_id).count() == 0


# --- GATEWAY CRUD -------------------------------------------------------------------------------

def test_gateway_create_patch_and_protected_fields(db, w):
    connection = _conn(w)
    created = _gw(w, connection["id"], w["a"], model="GW-1", external_id="ext-1", attributes={"rack": "A3"}).json()
    assert (created["lifecycle_status"], created["health_status"], created["system_owned"]) == ("PENDING", "UNKNOWN", False)
    assert (created["last_seen_at"], created["serial_number"], created["enrolled_at"]) == (None, None, None)
    assert _gw(w, connection["id"], w["a"], name=created["name"]).status_code == 409           # duplicitní název v prodejně
    assert _gw(w, connection["id"], w["b"], name=created["name"]).status_code == 201           # jiná prodejna smí
    assert _gw(w, connection["id"], w["a"], kind="TOASTER").status_code == 422
    assert _gw(w, connection["id"], w["a"], attributes={"token": "x"}).status_code == 422
    url = f"{GW}/{created['id']}"
    for field, value in (("store_id", str(w["b"].id)), ("provider_connection_id", str(uuid.uuid4())), ("kind", "ACCESS_POINT"),
                         ("lifecycle_status", "ACTIVE"), ("health_status", "ONLINE"), ("serial_number", "SN1"),
                         ("firmware_version", "9.9"), ("reported_metrics", {}), ("last_seen_at", "2026-01-01T00:00:00Z")):
        assert client.patch(url, json={field: value}, headers=w["admin"]).status_code == 422   # strukturální / pozorovaná pole
        assert _gw(w, connection["id"], w["a"], **({field: value} if field not in ("store_id", "provider_connection_id", "kind") else {"health_status": "ONLINE"})).status_code == 422
    patched = client.patch(url, json={"name": "front", "model": "GW-2", "attributes": {"rack": "B1"}}, headers=w["admin"]).json()
    assert (patched["name"], patched["model"], patched["attributes"], patched["health_status"]) == ("front", "GW-2", {"rack": "B1"}, "UNKNOWN")
    audit = _audits(db, created["id"])[-1]
    assert (audit.details["operation"], audit.details["changed_fields"]) == ("GATEWAY_UPDATED", ["name", "model", "attributes"])
    assert "B1" not in json.dumps(audit.new_value) + json.dumps(audit.details)                 # hodnoty atributů v auditu nejsou


def test_gateway_lifecycle_actions_and_delete_rules(db, w):
    connection = _conn(w)
    gateway = _gw(w, connection["id"], w["a"]).json()
    url = f"{GW}/{gateway['id']}"
    assert client.post(f"{url}/enable", headers=w["admin"]).status_code == 409                 # není DISABLED
    disabled = client.post(f"{url}/disable", headers=w["admin"]).json()
    assert disabled["lifecycle_status"] == "DISABLED" and disabled["disabled_at"] is not None
    assert client.delete(url, headers=w["admin"]).status_code == 409                           # maže se jen PENDING
    reenabled = client.post(f"{url}/enable", headers=w["admin"]).json()
    assert (reenabled["lifecycle_status"], reenabled["disabled_at"]) == ("PENDING", None)       # nikdy enrollovaná -> PENDING, ne ACTIVE
    retired = client.post(f"{url}/retire", headers=w["admin"]).json()
    assert retired["lifecycle_status"] == "RETIRED" and retired["retired_at"] is not None
    for action in ("enable", "disable", "retire"):
        assert client.post(f"{url}/{action}", headers=w["admin"]).status_code == 409           # konečný stav
    assert client.patch(url, json={"name": "x"}, headers=w["admin"]).status_code == 409
    assert client.delete(url, headers=w["admin"]).status_code == 409                           # historie se nemaže
    assert [a.details["operation"] for a in _audits(db, gateway["id"])] == [
        "GATEWAY_CREATED", "GATEWAY_DISABLED", "GATEWAY_PENDING", "GATEWAY_RETIRED"]

    referenced = _gw(w, connection["id"], w["a"]).json()
    device = ESLDevice(tenant_id=w["tenant"].id, hardware_id=f"M4-{uuid.uuid4().hex[:8]}", adapter_type="mgmt_fake", display_colors=[],
                       store_id=w["a"].id, provider_connection_id=uuid.UUID(connection["id"]), gateway_id=uuid.UUID(referenced["id"]))
    db.add(device)
    db.commit()
    assert client.delete(f"{GW}/{referenced['id']}", headers=w["admin"]).status_code == 409   # odkazuje na ni zařízení
    unused = _gw(w, connection["id"], w["b"]).json()
    assert client.delete(f"{GW}/{unused['id']}", headers=w["admin"]).status_code == 204
    assert client.get(f"{GW}/{unused['id']}", headers=w["admin"]).status_code == 404


# --- SYSTÉMOVÁ TOPOLOGIE ------------------------------------------------------------------------

def test_system_simulator_topology_is_readable_but_immutable(db, w):
    device = _business_device(db, w["tenant"], store=w["a"])
    cid, gid = simulator_connection_id(w["tenant"].id), simulator_gateway_id(w["a"].id)
    connection = client.get(f"{PC}/{cid}", headers=w["admin"]).json()
    gateway = client.get(f"{GW}/{gid}", headers=w["manager"]).json()
    assert (connection["system_owned"], connection["admin_state"], gateway["system_owned"], gateway["lifecycle_status"]) == (True, "ENABLED", True, "ACTIVE")
    attempts = [
        client.patch(f"{PC}/{cid}", json={"name": "mine"}, headers=w["admin"]), client.patch(f"{PC}/{cid}", json={"store_id": str(w["a"].id)}, headers=w["admin"]),
        client.post(f"{PC}/{cid}/disable", headers=w["admin"]), client.post(f"{PC}/{cid}/enable", headers=w["admin"]),
        client.delete(f"{PC}/{cid}", headers=w["admin"]), client.patch(f"{GW}/{gid}", json={"name": "mine"}, headers=w["admin"]),
        client.post(f"{GW}/{gid}/disable", headers=w["admin"]), client.post(f"{GW}/{gid}/retire", headers=w["admin"]),
        client.delete(f"{GW}/{gid}", headers=w["admin"]),
    ]
    assert {r.status_code for r in attempts} == {409}
    assert "spravována platformou" in attempts[0].json()["detail"]
    assert client.post(f"{PC}/{cid}/validate", headers=w["admin"]).json()["valid"] is True     # čtecí kontrola je povolená
    db.expire_all()
    assert _audits(db, cid) == [] and _audits(db, gid) == []
    assert query_device(db.get(ESLDevice, device.id)).known is True                            # simulátor běží dál


# --- PROBE --------------------------------------------------------------------------------------

def test_probe_goes_only_through_registered_adapter(db, w, adapter, secrets):
    _business_device(db, w["tenant"], store=w["a"])
    unsupported = client.post(f"{PC}/{simulator_connection_id(w['tenant'].id)}/probe", headers=w["admin"])
    assert unsupported.status_code == 200, unsupported.text   # 8A-2B-8: simulátor health probe deklaruje (read-only)
    assert client.post(f"{GW}/{simulator_gateway_id(w['a'].id)}/probe", headers=w["admin"]).status_code == 200

    created = _conn(w, credential_ref=REF)
    url = f"{PC}/{created['id']}"
    assert client.post(f"{url}/probe", headers=w["admin"]).status_code == 409                  # DISABLED = žádné I/O
    assert adapter.calls == []
    client.post(f"{url}/enable", headers=w["admin"])
    # tělo požadavku se ignoruje: žádná URL/host z requestu, jen uložená connection
    probed = client.post(f"{url}/probe", json={"url": "http://169.254.169.254/latest", "host": "evil.example"}, headers=w["admin"])
    assert probed.status_code == 200 and probed.json()["observations"][0]["reachable"] is True
    kind, context = adapter.calls[-1]
    assert kind == "probe" and context.provider_connection_id == uuid.UUID(created["id"]) and context.credentials.reveal() == SECRET
    assert SECRET not in probed.text and REF not in probed.text
    gateway = _gw(w, created["id"], w["a"]).json()
    assert client.post(f"{GW}/{gateway['id']}/probe", headers=w["admin"]).status_code == 409   # PENDING gateway se neprobuje
    db.expire_all()
    row = db.get(ESLProviderConnection, uuid.UUID(created["id"]))
    assert (row.last_ok_at, row.circuit_state) == (None, "CLOSED")                             # probe nic nezapisuje


# --- RUNTIME: fail closed ------------------------------------------------------------------------

@pytest.fixture()
def linked(db, w, adapter, secrets):
    """Zařízení na povolené uživatelské connection + ACTIVE gateway (založená přímo — enrollment je budoucí)."""
    created = _conn(w, credential_ref=REF)
    client.post(f"{PC}/{created['id']}/enable", headers=w["admin"])
    gateway = Gateway(tenant_id=w["tenant"].id, store_id=w["a"].id, provider_connection_id=uuid.UUID(created["id"]),
                      name=f"active-{uuid.uuid4().hex[:6]}", kind="DEDICATED_GATEWAY", lifecycle_status="ACTIVE")
    db.add(gateway)
    db.commit()
    device = ESLDevice(tenant_id=w["tenant"].id, hardware_id=f"M4-{uuid.uuid4().hex[:8]}", adapter_type="mgmt_fake",
                       display_width=296, display_height=128, display_colors=[], store_id=w["a"].id,
                       provider_connection_id=uuid.UUID(created["id"]), gateway_id=gateway.id)
    db.add(device)
    db.commit()
    yield {"connection": created, "gateway": gateway, "device": device, "url": f"{PC}/{created['id']}"}
    device.adapter_type = "simulator"   # pozdější testy pollují všechna zařízení; bez adaptéru jde o řízený blok
    db.commit()


def _io(db, device):
    db.info.clear()
    db.refresh(device)
    return submit_display_update(device, b"png-bytes"), query_device(device)


def test_enabled_connection_passes_secret_handle_without_leaking(db, linked, adapter, caplog):
    with caplog.at_level("DEBUG"):
        outcome, result = _io(db, linked["device"])
    assert outcome.accepted and result.known and [c[0] for c in adapter.calls] == ["submit", "query"]
    context = adapter.calls[0][1]
    assert context.legacy is False and context.connection_config["region"] == "eu"
    assert isinstance(context.credentials, SecretHandle) and context.credentials.reveal() == SECRET
    snapshot = db.info["esl_hardware_topology"].connections[context.provider_connection_id]
    for rendered in (repr(context), str(context), repr(outcome), repr(result), repr(snapshot), repr(db.info), caplog.text):
        assert SECRET not in rendered                                                          # ani repr, ani snímek, ani log
    assert not [v for v in vars(compat).values() if isinstance(v, (dict, list, set)) and SECRET in repr(v)]   # žádná globální cache


def test_disabled_connection_blocks_io_before_the_adapter(db, w, linked, adapter):
    assert client.post(f"{linked['url']}/disable", headers=w["admin"]).status_code == 200
    outcome, result = _io(db, linked["device"])
    assert (outcome.outcome_class, outcome.error_code, outcome.accepted) == (OutcomeClass.REJECTED_PERMANENT, PROVIDER_CONNECTION_DISABLED, False)
    assert (result.error_code, result.reachable, result.device_status) == (PROVIDER_CONNECTION_DISABLED, None, None)
    assert outcome.outcome_class is not OutcomeClass.UNREACHABLE and adapter.calls == []       # není to výpadek sítě; 0 volání
    client.post(f"{linked['url']}/enable", headers=w["admin"])
    outcome, _ = _io(db, linked["device"])
    assert outcome.accepted and len(adapter.calls) == 2


def test_unresolvable_credentials_block_io(db, linked, adapter):
    previous = set_secret_resolver(UnconfiguredSecretResolver())
    try:
        outcome, result = _io(db, linked["device"])
    finally:
        set_secret_resolver(previous)
    assert outcome.error_code == result.error_code == CREDENTIALS_UNAVAILABLE and adapter.calls == []
    assert REF not in outcome.message and SECRET not in outcome.message
    with pytest.raises(SecretStoreNotConfigured) as error:
        UnconfiguredSecretResolver().resolve(REF, tenant_id=uuid.uuid4())
    assert REF not in str(error.value)


@pytest.mark.parametrize("lifecycle,code", [("DISABLED", GATEWAY_DISABLED), ("RETIRED", GATEWAY_RETIRED),
                                            ("PENDING", GATEWAY_NOT_ACTIVE), ("ENROLLED", GATEWAY_NOT_ACTIVE)])
def test_non_active_gateway_blocks_io_but_unknown_health_does_not(db, linked, adapter, lifecycle, code):
    assert linked["gateway"].health_status == "UNKNOWN"
    assert _io(db, linked["device"])[0].accepted and len(adapter.calls) == 2                   # ACTIVE + health UNKNOWN projde
    linked["gateway"].lifecycle_status = lifecycle
    db.commit()
    adapter.calls.clear()
    outcome, result = _io(db, linked["device"])
    assert outcome.error_code == result.error_code == code and adapter.calls == []


def test_unlinked_device_fails_closed_everywhere(db, w, caplog):
    from app.worker import poll_one_device

    _template(db, w["tenant"], "BASIC", TemplateRole.BASIC.value)
    device = _business_device(db, w["tenant"], product=_product(db, w["tenant"]), store=w["a"])
    device.provider_connection_id, device.gateway_id = None, None
    db.commit()
    calls = []
    simulator = v1_registry.get_adapter("simulator")
    original_submit, original_query = type(simulator).submit, type(simulator).query
    type(simulator).submit = lambda self, *a, **k: calls.append("submit") or original_submit(self, *a, **k)
    type(simulator).query = lambda self, *a, **k: calls.append("query") or original_query(self, *a, **k)
    try:
        with caplog.at_level("WARNING"):
            job = create_update_job(db, tenant_id=w["tenant"].id, device_ids=[device.id], requested_by=None, reason="TEST")
            process_update_job(db, job)
            result = {"errors": 0, "recovery_suppressed": 0}
            poll_one_device(db, w["tenant"].id, device.id, result)
            identify = client.post(f"/api/esl/{device.id}/identify", headers=w["admin"])
            refresh = client.post(f"/api/esl/{device.id}/refresh-status", headers=w["admin"])
    finally:
        type(simulator).submit, type(simulator).query = original_submit, original_query
        device.provider_connection_id = simulator_connection_id(w["tenant"].id)
        db.commit()
    item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).one()
    assert item.status in (JobStatus.RETRYING, JobStatus.FAILED)
    assert item.last_error == "Zařízení není navázané na žádnou provider connection"
    assert calls == [] and result["errors"] == 0                                               # žádné I/O, poll bez chyby
    # 8A-2B-6: odpověď navíc nese operation_id / status trvalé IDENTIFY operace; původní tři pole beze změny.
    assert {key: identify.json()[key] for key in ("success", "message", "error_code")} == {
        "success": False, "message": item.last_error, "error_code": DEVICE_NOT_LINKED}
    assert identify.json()["status"] == "FAILED"
    assert refresh.status_code == 200 and refresh.json()["sync_status"] == SyncStatus.UNKNOWN.value
    assert "legacy_adapter_context_used" not in caplog.text and not hasattr(compat, "build_legacy_adapter_context")


# --- NF-19: čerstvost snímku ----------------------------------------------------------------------

def test_connection_change_is_visible_to_the_next_operation(db, w, linked):
    device, url = linked["device"], linked["url"]
    db.info.clear()
    assert build_adapter_context(device).connection_config["region"] == "eu"
    assert client.patch(url, json={"config": {"region": "us"}}, headers=w["admin"]).status_code == 200
    # už běžící operace si drží svůj snímek (konzistence jedné operace) ...
    assert build_adapter_context(device).connection_config["region"] == "eu"
    # ... každá NOVÁ operace (nová session) čte z PostgreSQL
    fresh = SessionLocal()
    try:
        assert build_adapter_context(fresh.get(ESLDevice, device.id)).connection_config["region"] == "us"
    finally:
        fresh.close()
    # a session, která změnu sama provedla, má snímek zahozený hned
    from app.core.deps import CurrentUser
    from app.models.auth import User
    from app.schemas.hardware import ProviderConnectionUpdate
    from app.services import hardware_admin_service

    admin = db.query(User).filter(User.tenant_id == w["tenant"].id).first()
    current = CurrentUser(admin, w["tenant"].id, set())
    current.role_name = "TENANT_ADMIN"
    assert build_adapter_context(device).connection_config["region"] == "eu"
    hardware_admin_service.update_connection(db, current, uuid.UUID(linked["connection"]["id"]),
                                             ProviderConnectionUpdate(config={"region": "ap"}), None)
    assert "esl_hardware_topology" not in db.info
    assert build_adapter_context(device).connection_config["region"] == "ap"
    assert not [name for name, value in vars(compat).items() if isinstance(value, dict) and name != "_MESSAGES" and not name.startswith("__") and value and name != "_GATEWAY_BLOCK"]


# --- AUDIT / ODPOVĚDI ---------------------------------------------------------------------------

def test_audit_trail_and_responses_never_contain_secret_material(db, w, secrets):
    created = _conn(w, credential_ref=REF, config={"region": "eu", "tuning": "confidential-tuning-value"})
    url = f"{PC}/{created['id']}"
    client.patch(url, json={"credential_ref": "vault://esl/test/rotated", "config": {"region": "us", "tuning": "other-value"}}, headers=w["admin"])
    client.patch(url, json={"credential_ref": REF}, headers=w["admin"])
    client.post(f"{url}/enable", headers=w["admin"])
    audits = _audits(db, created["id"])
    dump = json.dumps([[a.old_value, a.new_value, a.details, a.entity_type, a.action.value] for a in audits], default=str)
    for forbidden in (SECRET, REF, "vault://", "confidential-tuning-value", "other-value"):
        assert forbidden not in dump
    update = audits[1]
    assert (update.details["changed_fields"], update.details["credentials_changed"], update.new_value["credentials_configured"]) == (["config"], True, True)
    assert all(a.user_id is not None and a.entity_type == "ESLProviderConnection" for a in audits)
    responses = json.dumps([client.get(url, headers=w["admin"]).json(), client.get(PC, headers=w["admin"]).json(),
                            client.post(f"{url}/validate", headers=w["admin"]).json()])
    assert SECRET not in responses and REF not in responses and "credential_ref" not in responses


def test_openapi_response_schemas_do_not_expose_credential_reference():
    schemas = app.openapi()["components"]["schemas"]
    for name in ("ProviderConnectionOut", "ProviderConnectionPage", "GatewayOut", "GatewayPage"):
        assert "credential_ref" not in json.dumps(schemas[name])
    assert "credential_ref" in schemas["ProviderConnectionCreate"]["properties"]              # jen na vstupu
    assert not {"config", "endpoint"} & set(schemas["GatewayOut"]["properties"])
