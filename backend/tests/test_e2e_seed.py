"""
E2E-2: E2E seed — fail-closed guard (jen ENVIRONMENT=e2e + E2E DB/Redis + marker),
odmítnutí dev/test/production DB, idempotence a IN_SYNC zařízení přes skutečný update workflow.
"""
import pytest
from fastapi.testclient import TestClient

from app.core.config import Settings
from app.e2e import seed as e2e_seed
from app.main import app
from app.models.auth import User
from app.models.esl import ESLDevice, SyncStatus
from app.models.product import Product
from app.models.store import Store
from app.models.tenant import Tenant

GOOD_ENV = {"ESL_E2E_STACK": "esl-e2e", "E2E_USER_PASSWORD": "E2e-Only-Password-123"}
GOOD = dict(
    ENVIRONMENT="e2e",
    DATABASE_URL="postgresql+psycopg2://esl:x@db-e2e:5432/esl_e2e",
    REDIS_URL="redis://redis-e2e:6379/0",
    CELERY_BROKER_URL="redis://redis-e2e:6379/0",
    CELERY_RESULT_BACKEND="redis://redis-e2e:6379/1",
    NOTIFY_EMAIL_ENABLED=False,
)


def test_guard_accepts_e2e_config():
    assert e2e_seed.check_e2e_config(Settings(**GOOD), GOOD_ENV).ok


@pytest.mark.parametrize("override", [
    {"ENVIRONMENT": "development"},
    {"ENVIRONMENT": "production"},
    {"ENVIRONMENT": "test"},
    {"ENVIRONMENT": "E2E "},
    {"DATABASE_URL": "postgresql+psycopg2://esl:esl@db:5432/esl_management"},
    {"DATABASE_URL": "postgresql+psycopg2://esl:esl@db:5432/esl_management_test"},
    {"DATABASE_URL": "postgresql+psycopg2://esl:x@db-e2e:5432/esl_management"},
    {"DATABASE_URL": "postgresql+psycopg2://esl:x@db:5432/esl_e2e"},
    {"REDIS_URL": "redis://redis:6379/0"},
    {"CELERY_BROKER_URL": "redis://redis:6379/0"},
    {"CELERY_RESULT_BACKEND": "redis://localhost:6379/1"},
    {"NOTIFY_EMAIL_ENABLED": True},
])
def test_guard_rejects_non_e2e_config(override):
    result = e2e_seed.check_e2e_config(Settings(**{**GOOD, **override}), GOOD_ENV)
    assert not result.ok


@pytest.mark.parametrize("env", [
    {},
    {"ESL_E2E_STACK": "esl-e2e"},                                   # bez hesla
    {"ESL_E2E_STACK": "esl-e2e", "E2E_USER_PASSWORD": "short"},      # krátké heslo
    {"ESL_E2E_STACK": "esl-dev", "E2E_USER_PASSWORD": "E2e-Only-Password-123"},
    {"E2E_USER_PASSWORD": "E2e-Only-Password-123"},                  # bez markeru
])
def test_guard_rejects_missing_marker_or_password(env):
    assert not e2e_seed.check_e2e_config(Settings(**GOOD), env).ok


def test_guard_messages_do_not_leak_secrets():
    s = Settings(**{**GOOD, "DATABASE_URL": "postgresql+psycopg2://esl:TopSecretPw@db:5432/esl_management"})
    problems = e2e_seed.check_e2e_config(s, {"ESL_E2E_STACK": "x", "E2E_USER_PASSWORD": "leak-me"}).problems
    joined = "\n".join(problems)
    assert "TopSecretPw" not in joined and "leak-me" not in joined


def test_run_refuses_in_current_test_environment_without_touching_db(monkeypatch):
    import app.db.session as session_mod

    def _boom():
        raise AssertionError("seed nesmí otevřít DB session, když config guard selže")

    monkeypatch.setattr(session_mod, "SessionLocal", _boom)
    from app.core.config import settings
    with pytest.raises(e2e_seed.E2ESeedRefused):
        e2e_seed.run(settings, dict(GOOD_ENV))


def test_run_refuses_production_even_with_marker():
    with pytest.raises(e2e_seed.E2ESeedRefused):
        e2e_seed.run(Settings(**{**GOOD, "ENVIRONMENT": "production"}), dict(GOOD_ENV))


def test_database_guard_rejects_non_e2e_database(db):
    # Testovací DB (esl_management_test) není E2E DB -> odmítnuto dřív, než se cokoliv zapíše.
    result = e2e_seed.check_e2e_database(db)
    assert not result.ok
    assert "esl_e2e" in result.problems[0]


def test_seed_data_is_idempotent_and_devices_in_sync(db):
    first = e2e_seed._seed_data(db, GOOD_ENV["E2E_USER_PASSWORD"])
    second = e2e_seed._seed_data(db, GOOD_ENV["E2E_USER_PASSWORD"])
    assert first == second  # idempotentní včetně topologie (žádná další connection/gateway při druhém běhu)
    assert {k: first[k] for k in ("tenants", "stores", "users", "products", "devices_in_sync")} == {
        "tenants": 2, "stores": 3, "users": 14, "products": 9, "devices_in_sync": 7}
    # 8A-2B-3: každé seedované zařízení je navázané na simulátorovou connection svého tenantu a —
    # má-li prodejnu — na její výchozí gateway.
    assert first["devices_linked"] == 7
    assert first["simulator_connections"] == len({slug for slug, _hw, _store, _product in e2e_seed.DEVICES})
    assert first["simulator_gateways"] == len({(slug, store) for slug, _hw, store, _product in e2e_seed.DEVICES})
    assert first["devices_with_gateway"] == 7

    tenants = {t.slug: t for t in db.query(Tenant).filter(Tenant.slug.in_(["e2e-a", "e2e-b"]))}
    assert set(tenants) == {"e2e-a", "e2e-b"}
    assert db.query(Store).filter(Store.tenant_id == tenants["e2e-a"].id).count() == 2
    assert db.query(Store).filter(Store.tenant_id == tenants["e2e-b"].id).count() == 1

    users = {u.email: u for u in db.query(User).filter(User.tenant_id.in_([t.id for t in tenants.values()]))}
    assert len(users) == 14
    assert users["a1-manager@e2e.example.com"].role.name == "STORE_MANAGER"
    assert [s.external_id for s in users["a1-manager@e2e.example.com"].stores] == ["E2E-A1"]
    assert [s.external_id for s in users["a2-manager@e2e.example.com"].stores] == ["E2E-A2"]
    assert users["a1-readonly@e2e.example.com"].role.name == "READ_ONLY"
    assert users["b-admin@e2e.example.com"].tenant_id == tenants["e2e-b"].id

    devices = db.query(ESLDevice).filter(ESLDevice.hardware_id.like("E2E-%")).all()
    assert len(devices) == 7
    for d in devices:
        db.refresh(d)
        product = db.get(Product, d.assigned_product_id)
        assert d.sync_status == SyncStatus.IN_SYNC
        assert d.actual_price == pytest.approx(float(product.base_price))
        assert product.tenant_id == d.tenant_id


def test_seeded_users_can_log_in(db):
    e2e_seed._seed_data(db, GOOD_ENV["E2E_USER_PASSWORD"])
    client = TestClient(app)
    r = client.post("/api/auth/login", json={
        "tenant_slug": "e2e-a", "email": "a1-operator@e2e.example.com", "password": GOOD_ENV["E2E_USER_PASSWORD"],
    })
    assert r.status_code == 200
    me = client.get("/api/auth/me", headers={"Authorization": f"Bearer {r.json()['access_token']}"}).json()
    assert me["role"] == "STORE_OPERATOR"
    assert "price:write" not in me["permissions"]
    assert "esl:update" in me["permissions"]
    wrong = client.post("/api/auth/login", json={
        "tenant_slug": "e2e-b", "email": "a1-operator@e2e.example.com", "password": GOOD_ENV["E2E_USER_PASSWORD"],
    })
    assert wrong.status_code == 401


def _login(client, slug, email):
    r = client.post("/api/auth/login", json={"tenant_slug": slug, "email": email, "password": GOOD_ENV["E2E_USER_PASSWORD"]})
    assert r.status_code == 200
    return {"Authorization": f"Bearer {r.json()['access_token']}"}


def test_device_detail_assignment_summary_is_read_only_and_detail_only(db):
    from app.models.store import ShelfPosition

    e2e_seed._seed_data(db, GOOD_ENV["E2E_USER_PASSWORD"])
    client = TestClient(app)
    admin = _login(client, "e2e-a", "a-admin@e2e.example.com")
    device = db.query(ESLDevice).filter_by(hardware_id="E2E-A1-RBAC").one()
    position = db.query(ShelfPosition).filter_by(tenant_id=device.tenant_id, label="Pozice 06").one()

    r = client.post(f"/api/esl/{device.id}/assign", headers=admin,
                    json={"product_id": str(device.assigned_product_id), "shelf_position_id": str(position.id)})
    assert r.status_code == 200, r.text

    detail = client.get(f"/api/esl/{device.id}", headers=admin).json()
    assert detail["store_name"] == "E2E Prodejna A1"
    assert detail["product_name"] == "E2E Mléko 1 l"
    assert detail["shelf_position_id"] == str(position.id)
    assert detail["location_path"] == "Potraviny E2E / Ulička 1 / Regál A / Pozice 06"

    listed = [d for d in client.get("/api/esl", headers=admin).json()["items"] if d["id"] == str(device.id)][0]
    assert listed["store_name"] is None and listed["location_path"] is None

    # Cizí tenant: stále 404, žádná jména neuniknou.
    b_admin = _login(client, "e2e-b", "b-admin@e2e.example.com")
    assert client.get(f"/api/esl/{device.id}", headers=b_admin).status_code == 404


def test_device_detail_reports_render_template_auto_then_fixed(db):
    e2e_seed._seed_data(db, GOOD_ENV["E2E_USER_PASSWORD"])
    client = TestClient(app)
    admin = _login(client, "e2e-a", "a-admin@e2e.example.com")
    device = db.query(ESLDevice).filter_by(hardware_id="E2E-A1-TPL").one()

    before = client.get(f"/api/esl/{device.id}", headers=admin).json()
    assert before["template_mode"] == "AUTO"
    assert before["render_template_role"] == "BASIC"
    assert before["render_template_name"] == "Základní šablona"

    t = client.post("/api/esl/templates", headers=admin,
                    json={"name": "E2E pytest FIXED", "display_width": 296, "display_height": 128}).json()
    v = client.post(f"/api/esl/templates/{t['id']}/versions", headers=admin, json={"publish": True, "elements": [
        {"type": "TEXT", "x": 5, "y": 5, "width": 200, "height": 30, "font": "default", "size": 20,
         "alignment": "left", "data_binding": None, "visibility_condition": None, "static_text": "FIXED"},
        {"type": "PRICE", "x": 5, "y": 50, "width": 200, "height": 60, "font": "default", "size": 40,
         "alignment": "left", "data_binding": "PRICE", "visibility_condition": None, "static_text": None},
    ]})
    assert v.status_code == 201, v.text
    r = client.post(f"/api/esl/{device.id}/assign", headers=admin,
                    json={"product_id": str(device.assigned_product_id), "template_id": t["id"]})
    assert r.status_code == 200, r.text

    after = client.get(f"/api/esl/{device.id}", headers=admin).json()
    assert after["template_mode"] == "FIXED"
    assert after["render_template_name"] == "E2E pytest FIXED"
    assert after["render_template_role"] == "CUSTOM"
    assert after["sync_status"] == "IN_SYNC"
