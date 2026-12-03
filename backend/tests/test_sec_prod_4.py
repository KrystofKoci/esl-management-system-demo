"""
SEC-PROD-4: final production hardening.

storeless ESL matice, DB role guard/provisioning, šifrování integration secrets (+ migrační nástroj),
skener historických audit secrets, validace vstupů (ceny, stránkování, šablony), audit mezery,
production guard, tenant-neutrální ops status, cleanup refresh sessions, proxy limity.
"""
import base64
import json
import logging
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

from app.core import secret_box
from app.core.config import Settings, settings
from app.core.production_guard import check_runtime_database, validate_production_config
from app.db_roles import RoleCheck, check_runtime_role, provision_app_role
from app.main import app
from app.models.audit import AuditAction, AuditLog
from app.models.auth import RefreshSession, RoleName
from app.models.esl import ESLDevice
from app.models.integration import Integration, IntegrationType
from app.models.store import Store
from app.models.tenant import Tenant
from app.security_tools import encrypt_integration_secrets, scan_audit_secrets
from app.services import session_service
from test_production_guard import _prod
from test_recovery_2 import _auth, _device, _update, _user

client = TestClient(app)
REPO = Path(__file__).resolve().parents[2]
K1 = base64.urlsafe_b64encode(bytes(range(32))).decode()
K2 = base64.urlsafe_b64encode(bytes(range(100, 132))).decode()
PLAIN = "Plain-Api-Key-Should-Never-Leak-7781"
# dev kontejner mountuje jen backend/ — kontroly repo souborů běží tam, kde je repo celé (host/CI);
# chování samotné ověřuje production compose smoke (413, role, docs 404).
needs_repo = pytest.mark.skipif(not (REPO / "docker-compose.prod.yml").exists(), reason="repo root není v kontejneru")


def _s(**kw) -> Settings:
    return Settings(_env_file=None, **kw)


def _audits(db, action, entity_id=None) -> list[AuditLog]:
    db.expire_all()
    q = db.query(AuditLog).filter(AuditLog.action == action)
    if entity_id is not None:
        q = q.filter(AuditLog.entity_id == str(entity_id))
    return q.order_by(AuditLog.timestamp).all()


# =============================================================================== 1. storeless ESL
@pytest.fixture()
def world(db, tenant):
    a1 = Store(tenant_id=tenant.id, name="S4 A1", city="Kladno")
    a2 = Store(tenant_id=tenant.id, name="S4 A2", city="Brno")
    db.add_all([a1, a2])
    db.commit()
    other = Tenant(name="S4 B", slug=f"s4-b-{uuid.uuid4().hex[:8]}")
    db.add(other)
    db.commit()
    devices = {}
    for key, store in (("storeless", None), ("a1", a1), ("a2", a2)):
        product, device = _device(db, tenant, store=store)
        devices[key] = device
        devices[f"{key}_product"] = product
    return {
        **devices, "tenant": tenant,
        "TENANT_ADMIN": _user(db, tenant, RoleName.TENANT_ADMIN),
        "STORE_MANAGER": _user(db, tenant, RoleName.STORE_MANAGER, [a1]),
        "STORE_OPERATOR": _user(db, tenant, RoleName.STORE_OPERATOR, [a1]),
        "READ_ONLY": _user(db, tenant, RoleName.READ_ONLY, [a1]),
        "B_ADMIN": _user(db, other, RoleName.TENANT_ADMIN),
    }


ACTIONS = ["update", "identify", "refresh-status", "unassign"]
EXPECTED = {
    #                 storeless  own(a1)  foreign(a2)
    "TENANT_ADMIN":   (200, 200, 200),
    # 8A-2B-12A: zařízení mimo rozsah (bez prodejny / cizí prodejna) se chová jako neexistující — 404, dřív 403.
    "STORE_MANAGER":  (404, 200, 404),
    "STORE_OPERATOR": (404, 200, 404),
    "READ_ONLY":      (403, 403, 403),
    "B_ADMIN":        (404, 404, 404),   # cross-tenant = 404 (neprozradí existenci)
}


@pytest.mark.parametrize("action", ACTIONS)
@pytest.mark.parametrize("role", list(EXPECTED))
def test_storeless_and_store_scoped_write_matrix(db, world, role, action):
    for key, expected in zip(("storeless", "a1", "a2"), EXPECTED[role]):
        device = world[key]
        before = device.assigned_product_id
        r = client.post(f"/api/esl/{device.id}/{action}", headers=_auth(world[role]))
        assert r.status_code == expected, (role, action, key, r.text)
        if expected != 200:
            db.expire_all()
            assert db.get(ESLDevice, device.id).assigned_product_id == before   # žádný side effect


@pytest.mark.parametrize("role, expected", [("TENANT_ADMIN", 200), ("STORE_MANAGER", 404),
                                            ("STORE_OPERATOR", 404), ("READ_ONLY", 403), ("B_ADMIN", 404)])
def test_assign_storeless_device(world, role, expected):
    device, product = world["storeless"], world["storeless_product"]
    r = client.post(f"/api/esl/{device.id}/assign", headers=_auth(world[role]), json={"product_id": str(product.id)})
    assert r.status_code == expected, r.text


def test_retry_item_on_storeless_device_is_tenant_wide_only(db, world):
    job = _update(db, world["tenant"], world["storeless"])
    from app.models.esl import ESLUpdateJobItem
    item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).first()
    url = f"/api/esl/jobs/{job.id}/items/{item.id}/retry"
    assert client.post(url, headers=_auth(world["STORE_MANAGER"])).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
    assert client.post(url, headers=_auth(world["STORE_OPERATOR"])).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
    assert client.post(url, headers=_auth(world["READ_ONLY"])).status_code == 403
    assert client.post(url, headers=_auth(world["B_ADMIN"])).status_code == 404
    assert client.post(url, headers=_auth(world["TENANT_ADMIN"])).status_code not in (403, 404)


# =============================================================================== 2. DB role
class _FakeResult:
    def __init__(self, row=None, rows=()):
        self.row, self.rows = row, rows

    def first(self):
        return self.row

    def __iter__(self):
        return iter(self.rows)


class _FakeConn:
    def __init__(self, row, configs=()):
        self.row, self.configs = row, configs

    def execute(self, statement):
        sql = str(statement)
        if "pg_roles" in sql:
            return _FakeResult(row=self.row)
        if "FROM integrations" in sql:
            return _FakeResult(rows=[(c,) for c in self.configs])
        raise AssertionError(sql)


class _FakeEngine:
    def __init__(self, conn=None, error=None):
        self.conn, self.error = conn, error

    @contextmanager
    def connect(self):
        if self.error:
            raise self.error
        yield self.conn


def test_runtime_role_check_flags_privileged_role():
    su = check_runtime_role(_FakeConn(("esl_owner", True, True, False, False, False)))
    assert su.role == "esl_owner"
    assert any("rolsuper" in p for p in su.problems) and any("rolcreatedb" in p for p in su.problems)
    assert check_runtime_role(_FakeConn(("esl_runtime", False, False, False, False, False))).problems == []


def test_runtime_role_check_against_test_database(db):
    result = check_runtime_role(db.connection())
    assert isinstance(result, RoleCheck) and result.role
    assert set(result.flags) == {"rolsuper", "rolcreatedb", "rolcreaterole", "rolbypassrls", "rolreplication"}


def test_guard_runtime_database_checks():
    good = _prod()
    ok = _FakeEngine(_FakeConn(("esl_runtime", False, False, False, False, False), [{"api_key": "enc:v1:k1:x"}]))
    assert check_runtime_database(ok, good) == []
    su = _FakeEngine(_FakeConn(("esl_owner", True, False, False, False, False)))
    assert any("rolsuper" in p for p in check_runtime_database(su, good))
    no_key = _prod(INTEGRATION_ENCRYPTION_KEY="")
    assert any("INTEGRATION_ENCRYPTION_KEY" in p for p in check_runtime_database(ok, no_key))
    problems = check_runtime_database(_FakeEngine(error=RuntimeError("password=secret")), good)
    assert problems and "nelze ověřit" in problems[0] and "secret" not in problems[0]


class _RecordingCursor:
    def __init__(self, exists=False):
        self.statements, self.exists = [], exists

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, statement, params=None):
        self.statements.append(statement)

    def fetchone(self):
        return (1,) if self.exists else None


class _RecordingConn:
    def __init__(self, exists=False):
        self.cursor_obj, self.committed = _RecordingCursor(exists), False

    def cursor(self):
        return self.cursor_obj

    def commit(self):
        self.committed = True


@pytest.mark.parametrize("exists, verb", [(False, "CREATE ROLE"), (True, "ALTER ROLE")])
def test_provision_app_role_statements(exists, verb):
    conn = _RecordingConn(exists)
    steps = provision_app_role(conn, app_user="esl_runtime", app_password="Pw-Never-In-Steps-1",
                               database="esl", owner="esl_owner")
    assert conn.committed and all("Pw-Never-In-Steps-1" not in s for s in steps)
    rendered = [repr(stmt) for stmt in conn.cursor_obj.statements]
    role_stmt = next(r for r in rendered if verb in r)
    for attr in ("NOSUPERUSER", "NOCREATEDB", "NOCREATEROLE", "NOREPLICATION", "NOBYPASSRLS"):
        assert attr in role_stmt
    joined = " ".join(rendered)
    assert "REVOKE UPDATE, DELETE, TRUNCATE ON TABLE audit_logs" in joined
    assert "REVOKE CREATE ON SCHEMA public" in joined and "ALTER DEFAULT PRIVILEGES" in joined


@pytest.mark.parametrize("user, pw, owner", [("", "x", "o"), ("app", "", "o"), ("same", "x", "same")])
def test_provision_app_role_rejects_bad_input(user, pw, owner):
    with pytest.raises(ValueError):
        provision_app_role(_RecordingConn(), app_user=user, app_password=pw, database="esl", owner=owner)


@needs_repo
def test_prod_compose_splits_owner_and_app_role():
    compose = (REPO / "docker-compose.prod.yml").read_text(encoding="utf-8")
    runtime_url = next(line for line in compose.splitlines() if line.strip().startswith("DATABASE_URL:"))
    assert "ESL_DB_APP_USER" in runtime_url and "POSTGRES_USER" not in runtime_url
    assert "alembic upgrade head && python -m app.ops_cli db-roles" in compose
    assert "INTEGRATION_ENCRYPTION_KEY: ${INTEGRATION_ENCRYPTION_KEY:?" in compose
    assert "Dockerfile.backup" in compose


# =============================================================================== 4. secret box
def test_secret_box_roundtrip_nonce_and_format():
    s = _s(INTEGRATION_ENCRYPTION_KEY=K1, INTEGRATION_ENCRYPTION_KEY_ID="k1")
    a, b = secret_box.encrypt(PLAIN, "iid:api_key", s), secret_box.encrypt(PLAIN, "iid:api_key", s)
    assert a != b and a.startswith("enc:v1:k1:") and PLAIN not in a
    assert secret_box.decrypt(a, "iid:api_key", s) == PLAIN == secret_box.reveal(a, "iid:api_key", s)
    assert secret_box.reveal("legacy-plain", "iid:api_key", s) == "legacy-plain"


def test_secret_box_rejects_tamper_wrong_context_wrong_key_unknown_kid():
    s = _s(INTEGRATION_ENCRYPTION_KEY=K1, INTEGRATION_ENCRYPTION_KEY_ID="k1")
    sealed = secret_box.encrypt(PLAIN, "iid:api_key", s)
    flipped = sealed[:-3] + ("A" if sealed[-3] != "A" else "B") + sealed[-2:]
    cases = {
        "decrypt_failed": [(sealed, "other-iid:api_key", s),                         # AAD swap
                           (flipped, "iid:api_key", s),                              # tamper
                           (sealed, "iid:api_key", _s(INTEGRATION_ENCRYPTION_KEY=K2, INTEGRATION_ENCRYPTION_KEY_ID="k1"))],
        "unknown_key": [(sealed, "iid:api_key", _s(INTEGRATION_ENCRYPTION_KEY=K2, INTEGRATION_ENCRYPTION_KEY_ID="k2"))],
        "malformed": [("enc:v9:k1:abc", "iid:api_key", s), ("enc:v1", "iid:api_key", s)],
        "not_configured": [(sealed, "iid:api_key", _s())],
    }
    for code, items in cases.items():
        for value, context, settings_ in items:
            with pytest.raises(secret_box.SecretBoxError) as exc:
                secret_box.decrypt(value, context, settings_)
            assert exc.value.code == code and PLAIN not in str(exc.value)


def test_secret_box_key_rotation():
    old = _s(INTEGRATION_ENCRYPTION_KEY=K1, INTEGRATION_ENCRYPTION_KEY_ID="k1")
    sealed = secret_box.encrypt(PLAIN, "c", old)
    new = _s(INTEGRATION_ENCRYPTION_KEY=K2, INTEGRATION_ENCRYPTION_KEY_ID="k2", INTEGRATION_ENCRYPTION_OLD_KEYS=f"k1:{K1}")
    assert secret_box.decrypt(sealed, "c", new) == PLAIN
    assert secret_box.needs_reencryption(sealed, new) and not secret_box.needs_reencryption(sealed, old)


@pytest.mark.parametrize("overrides, fragment", [
    ({"INTEGRATION_ENCRYPTION_KEY": ""}, "není nastaven"),
    ({"INTEGRATION_ENCRYPTION_KEY": base64.b64encode(b"\x00" * 32).decode()}, "slabý"),
    ({"INTEGRATION_ENCRYPTION_KEY": base64.b64encode(b"short").decode()}, "32bajtový"),
    ({"INTEGRATION_ENCRYPTION_KEY_ID": "a:b"}, "KEY_ID"),
    ({"INTEGRATION_ENCRYPTION_OLD_KEYS": "nokid"}, "OLD_KEYS"),
])
def test_guard_encryption_key_policy(overrides, fragment):
    problems = validate_production_config(_prod(**overrides))
    assert any(fragment in p for p in problems), problems
    key = overrides.get("INTEGRATION_ENCRYPTION_KEY")
    assert not key or all(key not in p for p in problems)


def test_guard_rejects_api_docs_and_e2e_flags():
    assert validate_production_config(_prod()) == []
    assert any("ENABLE_API_DOCS" in p for p in validate_production_config(_prod(ENABLE_API_DOCS=True)))
    assert any("E2E_FAST_SCHEDULE" in p for p in validate_production_config(_prod(E2E_FAST_SCHEDULE=True)))


# =============================================================================== 4b. integrace API
@pytest.fixture()
def with_key(monkeypatch):
    monkeypatch.setattr(settings, "INTEGRATION_ENCRYPTION_KEY", K1)
    monkeypatch.setattr(settings, "INTEGRATION_ENCRYPTION_KEY_ID", "k1")
    monkeypatch.setattr(settings, "INTEGRATION_ENCRYPTION_OLD_KEYS", "")


@pytest.fixture()
def admin(db, tenant):
    return _user(db, tenant, RoleName.TENANT_ADMIN)


def _create_rest(admin):
    r = client.post("/api/integrations", headers=_auth(admin), json={
        "name": "ERP", "type": "REST", "config": {"base_url": "https://erp.example.com/api", "api_key": PLAIN}})
    assert r.status_code == 201, r.text
    return r


def test_integration_secret_encrypted_at_rest_masked_and_revealed_only_for_provider(db, admin, with_key, caplog):
    from app.api.routes.integrations import _build_provider

    caplog.set_level(logging.DEBUG)
    r = _create_rest(admin)
    assert PLAIN not in r.text
    iid = uuid.UUID(r.json()["id"])
    db.expire_all()
    stored = db.get(Integration, iid).config["api_key"]
    assert stored.startswith("enc:v1:k1:") and PLAIN not in json.dumps(db.get(Integration, iid).config)

    # maska = ponechat -> ciphertext beze změny (žádné dvojité šifrování)
    r = client.patch(f"/api/integrations/{iid}", headers=_auth(admin),
                     json={"config": {"base_url": "https://erp2.example.com/api", "api_key": r.json()["config"]["api_key"]}})
    assert r.status_code == 200
    db.expire_all()
    assert db.get(Integration, iid).config["api_key"] == stored

    provider = _build_provider(db.get(Integration, iid))
    assert provider.headers == {"Authorization": f"Bearer {PLAIN}"}

    audit_dump = json.dumps([[a.old_value, a.new_value, a.details] for a in
                             db.query(AuditLog).filter(AuditLog.entity_id == str(iid)).all()], default=str)
    assert PLAIN not in audit_dump and PLAIN not in caplog.text
    assert PLAIN not in client.get("/api/integrations", headers=_auth(admin)).text


def test_integration_secret_unreadable_with_wrong_key_is_generic_422(admin, with_key, monkeypatch):
    iid = _create_rest(admin).json()["id"]
    monkeypatch.setattr(settings, "INTEGRATION_ENCRYPTION_KEY", K2)
    r = client.post(f"/api/integrations/{iid}/sync", headers=_auth(admin))
    assert r.status_code == 422 and PLAIN not in r.text and K1 not in r.text


def test_seal_secrets_fails_closed_in_production_without_key(monkeypatch):
    from app.api.routes.integrations import _seal_secrets

    monkeypatch.setattr(settings, "INTEGRATION_ENCRYPTION_KEY", "")
    monkeypatch.setattr(settings, "ENVIRONMENT", "production")
    with pytest.raises(HTTPException) as exc:
        _seal_secrets(uuid.uuid4(), {"api_key": PLAIN})
    assert exc.value.status_code == 422 and PLAIN not in str(exc.value.detail)
    assert _seal_secrets(uuid.uuid4(), {"base_url": "https://x"}) == {"base_url": "https://x"}


def test_encrypt_tool_dry_run_apply_idempotent_and_rotation(db, tenant, with_key, monkeypatch):
    legacy = Integration(tenant_id=tenant.id, name="legacy", type=IntegrationType.REST,
                         config={"base_url": "https://erp.example.com", "api_key": PLAIN, "password": ""})
    db.add(legacy)
    db.commit()

    dry = encrypt_integration_secrets(db, apply=False)
    assert dry.plaintext_values >= 1 and dry.encrypted == 0 and PLAIN not in json.dumps(dry.as_dict())
    db.expire_all()
    assert db.get(Integration, legacy.id).config["api_key"] == PLAIN               # dry-run nic nezměnil

    applied = encrypt_integration_secrets(db, apply=True)
    assert applied.encrypted >= 1 and applied.failed_integrations == []
    db.expire_all()
    cfg = db.get(Integration, legacy.id).config
    assert cfg["api_key"].startswith("enc:v1:k1:") and cfg["password"] == "" and cfg["base_url"] == "https://erp.example.com"
    assert secret_box.decrypt(cfg["api_key"], f"{legacy.id}:api_key") == PLAIN
    again = encrypt_integration_secrets(db, apply=True)
    assert again.plaintext_values == 0 and again.encrypted == 0                   # idempotentní

    monkeypatch.setattr(settings, "INTEGRATION_ENCRYPTION_KEY", K2)
    monkeypatch.setattr(settings, "INTEGRATION_ENCRYPTION_KEY_ID", "k2")
    monkeypatch.setattr(settings, "INTEGRATION_ENCRYPTION_OLD_KEYS", f"k1:{K1}")
    assert encrypt_integration_secrets(db, apply=False).reencrypt_values >= 1
    encrypt_integration_secrets(db, apply=True)
    db.expire_all()
    rotated = db.get(Integration, legacy.id).config["api_key"]
    assert rotated.startswith("enc:v1:k2:") and secret_box.decrypt(rotated, f"{legacy.id}:api_key") == PLAIN


def test_encrypt_tool_apply_without_key_refuses(db, monkeypatch):
    monkeypatch.setattr(settings, "INTEGRATION_ENCRYPTION_KEY", "")
    with pytest.raises(secret_box.SecretBoxError):
        encrypt_integration_secrets(db, apply=True)


# =============================================================================== 5. audit scanner
def test_audit_secret_scanner_dry_run_then_apply_idempotent(db, tenant, capsys):
    from app import ops_cli

    now = datetime.now(timezone.utc)
    leaky_entity, clean_entity = uuid.uuid4().hex, uuid.uuid4().hex
    # historický řádek zapsaný PŘED redakcí (write_audit_log by dnes secret redigoval) -> přímý insert
    leaky = AuditLog(tenant_id=tenant.id, timestamp=now, action=AuditAction.INTEGRATION_UPDATED,
                     entity_type="Integration", entity_id=leaky_entity, source="MANUAL",
                     new_value={"config": {"base_url": "https://erp", "api_key": PLAIN}},
                     old_value={"config": {"token": "[REDACTED]"}})
    clean = AuditLog(tenant_id=tenant.id, timestamp=now, action=AuditAction.STORE_UPDATED, entity_type="Store",
                     entity_id=clean_entity, source="MANUAL", new_value={"name": "Kladno"})
    db.add_all([leaky, clean])
    db.commit()

    assert ops_cli.main(["audit-secrets"]) == 0
    out = capsys.readouterr().out
    report = json.loads(out)
    assert report["mode"] == "dry-run" and report["rows_with_secrets"] >= 1 and report["by_key"].get("api_key", 0) >= 1
    assert str(leaky.id) in report["row_ids"] and PLAIN not in out
    db.expire_all()
    assert db.get(AuditLog, leaky.id).new_value["config"]["api_key"] == PLAIN      # dry-run nic nezměnil

    assert scan_audit_secrets(db, apply=True).redacted_rows >= 1
    db.expire_all()
    row = db.get(AuditLog, leaky.id)
    assert row.new_value == {"config": {"base_url": "https://erp", "api_key": "[REDACTED]"}}
    assert row.old_value == {"config": {"token": "[REDACTED]"}} and row.action == AuditAction.INTEGRATION_UPDATED
    assert db.get(AuditLog, clean.id).new_value == {"name": "Kladno"}
    assert scan_audit_secrets(db, apply=True).rows_with_secrets == 0            # idempotentní


# =============================================================================== 6. validace vstupů
@pytest.mark.parametrize("raw", ['{"name":"x","base_price":NaN}', '{"name":"x","base_price":Infinity}',
                                 '{"name":"x","base_price":-1}', '{"name":"x","base_price":1000001}',
                                 '{"name":"x","base_price":1,"currency":"czk"}',
                                 '{"name":"x","unit_price":-0.5}'])
def test_product_create_rejects_invalid_prices(admin, raw):
    r = client.post("/api/products", headers={**_auth(admin), "Content-Type": "application/json"}, content=raw)
    assert r.status_code == 422


def test_price_change_validation_and_source_forced_manual(db, admin):
    pid = client.post("/api/products", headers=_auth(admin), json={"name": "S4 cena", "base_price": 10}).json()["id"]
    url = f"/api/products/{pid}/price"
    for raw in ('{"new_price":NaN}', '{"new_price":-Infinity}', '{"new_price":-0.01}', '{"new_price":1000000.01}'):
        r = client.post(url, headers={**_auth(admin), "Content-Type": "application/json"}, content=raw)
        assert r.status_code == 422, raw
    r = client.post(url, headers=_auth(admin), json={"new_price": 12.5, "source": "ERP"})
    assert r.status_code in (200, 201) and r.json()["source"] == "MANUAL"
    audit = _audits(db, AuditAction.PRICE_CHANGED, pid)
    assert audit and all(a.source == "MANUAL" for a in audit)


def test_pagination_maxima(world):
    h = _auth(world["TENANT_ADMIN"])
    device = world["a1"]
    for url in ("/api/products?limit=201", "/api/products?offset=-1", "/api/products?limit=0", "/api/audit?limit=501",
                f"/api/esl/{device.id}/timeline?limit=201", f"/api/esl/{device.id}/timeline?offset=-1",
                "/api/promotions/campaigns?limit=201", "/api/dashboard/events?limit=201"):
        assert client.get(url, headers=h).status_code == 422, url
    for url in ("/api/products?limit=200", "/api/audit?limit=500", f"/api/esl/{device.id}/timeline?limit=200",
                "/api/promotions/campaigns?limit=200", "/api/dashboard/events?limit=200"):
        assert client.get(url, headers=h).status_code == 200, url


def _element(**kw):
    return {"type": "PRICE", "x": 0, "y": 0, "width": 100, "height": 20, "size": 12, **kw}


def test_template_limits(admin):
    h = _auth(admin)
    for body in ({"name": "t", "display_width": 5000}, {"name": "t", "display_height": 0}, {"name": ""}):
        assert client.post("/api/esl/templates", headers=h, json=body).status_code == 422
    tid = client.post("/api/esl/templates", headers=h, json={"name": "S4 šablona"}).json()["id"]
    url = f"/api/esl/templates/{tid}/versions"
    for elements in ([_element()] * 101, [_element(size=301)], [_element(x=-1)], [_element(width=3000)],
                     [_element(static_text="x" * 501)], [_element(type="X" * 33)]):
        assert client.post(url, headers=h, json={"elements": elements}).status_code == 422
    assert client.post(url, headers=h, json={"elements": [_element()] * 100}).status_code == 201


# =============================================================================== 8. audit mezery
def test_store_create_and_delete_are_audited(db, admin):
    h = _auth(admin)
    r = client.post("/api/stores", headers=h, json={"name": "S4 Audit", "city": "Praha"})
    assert r.status_code == 201
    sid = r.json()["id"]
    created = _audits(db, AuditAction.STORE_CREATED, sid)
    assert len(created) == 1 and created[0].new_value["name"] == "S4 Audit"
    assert _audits(db, AuditAction.STORE_UPDATED, sid) == []                  # create už není STORE_UPDATED
    assert client.delete(f"/api/stores/{sid}", headers=h).status_code == 204
    deleted = _audits(db, AuditAction.STORE_DELETED, sid)
    assert len(deleted) == 1 and deleted[0].old_value["name"] == "S4 Audit"
    assert _audits(db, AuditAction.STORE_CREATED, sid)[0].store_id is None   # FK SET NULL, historie zůstává


def test_location_crud_is_audited(db, admin, store):
    h = _auth(admin)
    dep = client.post(f"/api/locations/stores/{store.id}/departments", params={"name": "Mléčné"}, headers=h)
    assert dep.status_code == 201
    did = dep.json()["id"]
    assert client.patch(f"/api/locations/departments/{did}", headers=h, json={"name": "Mléko"}).status_code == 200
    assert client.delete(f"/api/locations/departments/{did}", headers=h).status_code == 204
    (c,) = _audits(db, AuditAction.LOCATION_CREATED, did)
    (u,) = _audits(db, AuditAction.LOCATION_UPDATED, did)
    (d,) = _audits(db, AuditAction.LOCATION_DELETED, did)
    assert c.new_value == {"name": "Mléčné"} and c.store_id == store.id
    assert u.old_value == {"name": "Mléčné"} and u.new_value == {"name": "Mléko"}
    assert d.old_value == {"name": "Mléko"} and d.entity_type == "Department"


def test_user_store_ids_change_is_audited(db, tenant, admin):
    a1 = Store(tenant_id=tenant.id, name="U1", city="X")
    a2 = Store(tenant_id=tenant.id, name="U2", city="Y")
    db.add_all([a1, a2])
    db.commit()
    target = _user(db, tenant, RoleName.STORE_MANAGER, [a1])
    r = client.patch(f"/api/users/{target.id}", headers=_auth(admin), json={"store_ids": [str(a2.id)]})
    assert r.status_code == 200, r.text
    rows = _audits(db, AuditAction.USER_UPDATED, target.id)
    assert rows and rows[-1].old_value["store_ids"] == [str(a1.id)] and rows[-1].new_value["store_ids"] == [str(a2.id)]


def test_notification_preferences_change_is_audited_once(db, admin):
    h = _auth(admin)
    body = [{"channel": "IN_APP", "category": "SYSTEM", "enabled": False, "min_severity": "CRITICAL"}]
    assert client.put("/api/notifications/preferences", headers=h, json=body).status_code == 200
    rows = _audits(db, AuditAction.NOTIFICATION_PREFERENCES_UPDATED, admin.id)
    assert len(rows) == 1
    change = rows[0].new_value["changes"][0]
    assert change["channel"] == "IN_APP" and change["new"] == {"enabled": False, "min_severity": "CRITICAL"}
    assert client.put("/api/notifications/preferences", headers=h, json=body).status_code == 200
    assert len(_audits(db, AuditAction.NOTIFICATION_PREFERENCES_UPDATED, admin.id)) == 1   # beze změny = bez auditu
    assert client.put("/api/notifications/preferences", headers=h, json=body * 51).status_code == 422


# =============================================================================== 10. ops status
def test_ops_status_api_is_tenant_neutral(db, admin):
    other = Tenant(name="S4 other", slug=f"s4-o-{uuid.uuid4().hex[:8]}")
    db.add(other)
    db.commit()
    r = client.get("/api/ops/status", headers=_auth(admin))
    assert r.status_code == 200
    data = r.json()
    assert set(data) == {"status", "checked_at", "problems", "components", "periodic_tasks"}
    assert set(data["components"]) == {"worker", "beat", "schedule_match", "schema_match"}
    assert all(set(t) == {"entry", "status", "stale"} for t in data["periodic_tasks"])
    assert "notifications" not in data and "notifications" not in data["components"] and str(other.id) not in r.text
    assert not any(p.startswith("notifications_") for p in data["problems"])


# =============================================================================== 11. session cleanup
def _session(db, user, *, revoked_days=None, expires_days=10):
    now = datetime.now(timezone.utc)
    s = RefreshSession(id=uuid.uuid4(), tenant_id=user.tenant_id, user_id=user.id, current_jti_hash=uuid.uuid4().hex,
                       rotation_count=0, created_at=now - timedelta(days=60), expires_at=now + timedelta(days=expires_days),
                       last_used_at=now, revoked_at=None if revoked_days is None else now - timedelta(days=revoked_days),
                       revocation_reason=None if revoked_days is None else "logout")
    db.add(s)
    db.commit()
    return s.id


def test_cleanup_sessions_retention_batches_and_idempotence(db, admin):
    # sessions jiných testů v této pytest session nesmí výsledek ovlivnit -> nejdřív vyčistit
    session_service.cleanup_sessions(db, retention_days=30)
    active = _session(db, admin)
    recent_revoked = _session(db, admin, revoked_days=1)
    old = {_session(db, admin, revoked_days=40), _session(db, admin, expires_days=-40), _session(db, admin, revoked_days=45)}

    partial = session_service.cleanup_sessions(db, retention_days=30, batch_size=1, max_batches=1)
    assert partial == {"deleted": 1, "batches": 1, "more_pending": True, "retention_days": 30}
    rest = session_service.cleanup_sessions(db, retention_days=30)
    assert rest["deleted"] == 2 and rest["more_pending"] is False
    db.expire_all()
    remaining = {s.id for s in db.query(RefreshSession).filter(RefreshSession.user_id == admin.id)}
    assert remaining == {active, recent_revoked} and not remaining & old
    assert session_service.cleanup_sessions(db, retention_days=30)["deleted"] == 0


def test_cleanup_task_is_scheduled_and_in_fingerprint():
    from app.services import ops_service
    from app.worker import build_beat_schedule

    sched = build_beat_schedule("production", False)
    assert sched["cleanup-refresh-sessions-hourly"]["task"] == "app.worker.cleanup_refresh_sessions"
    without = {k: v for k, v in sched.items() if k != "cleanup-refresh-sessions-hourly"}
    assert ops_service.schedule_fingerprint(ops_service.beat_schedule_entries(sched)) != \
        ops_service.schedule_fingerprint(ops_service.beat_schedule_entries(without))


# =============================================================================== 7/12. proxy
@needs_repo
def test_caddy_body_limit_and_headers():
    caddy = (REPO / "deploy" / "caddy" / "Caddyfile").read_text(encoding="utf-8")
    assert "max_size 1MB" in caddy
    for header in ("Cross-Origin-Opener-Policy", "X-Content-Type-Options", "frame-ancestors 'none'", "object-src 'none'"):
        assert header in caddy
    hsts_line = next(line for line in caddy.splitlines() if line.strip().startswith("Strict-Transport-Security"))
    assert "includeSubDomains" not in hsts_line and "preload" not in hsts_line
