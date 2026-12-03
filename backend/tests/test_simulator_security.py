"""
SEC-SIM-1 — zabezpečení ESL simulator controls.

Matice pro KAŽDÝ simulator endpoint (GET /{id}/simulator + 5× simulate-*):
invalid UUID 422, nonexistent 404, cross-tenant 404, cizí Store 403, READ_ONLY 403
(mutace), storeless jen tenant-wide, non-simulator 409, oprávněný uživatel 200,
production 404 (router neregistrován) — a po každém zakázaném requestu ověření, že se
Redis stav simulátoru NEZMĚNIL.

Spouštění: `docker compose exec backend python -m pytest tests/test_simulator_security.py -v`
"""
import json
import os
import subprocess
import sys
import uuid
from pathlib import Path

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

from app.adapters.esl.registry import get_adapter
from app.core.config import settings
from app.core.deps import CurrentUser
from app.main import app
from app.models.auth import RoleName
from app.models.esl import ESLDevice, ESLStatus
from app.models.store import Store
from app.models.tenant import Tenant
from app.services import simulator_access
from app.services.simulator_access import load_simulator_device, simulator_controls_enabled
from test_recovery_2 import _auth, _device, _user

client = TestClient(app)
BACKEND_DIR = Path(__file__).resolve().parents[1]

MUTATIONS = ["simulate-offline", "simulate-online", "simulate-low-battery", "simulate-update-failure", "simulate-update-recovery"]
ALL = [("GET", "simulator")] + [("POST", m) for m in MUTATIONS]


def _call(user, device_id, method, action):
    return client.request(method, f"/api/esl/{device_id}/{action}", headers=_auth(user))


def _state(device) -> dict:
    """Redis stav virtuálního zařízení (online, baterie, failure injection)."""
    dev = get_adapter("simulator")._load(device.hardware_id)
    return {"online": dev.online, "battery": dev.battery_percentage, "fail_next": dev.fail_next_n_updates,
            "always_fail": dev.always_fail, "force": dev.force_next_update_failure} if dev else {}


@pytest.fixture()
def world(db, tenant):
    a1 = Store(tenant_id=tenant.id, name="SIM A1", city="Kladno")
    a2 = Store(tenant_id=tenant.id, name="SIM A2", city="Brno")
    db.add_all([a1, a2])
    db.commit()
    _, sim_a1 = _device(db, tenant, store=a1)
    _, sim_a2 = _device(db, tenant, store=a2)
    _, storeless = _device(db, tenant, store=None)
    real = ESLDevice(tenant_id=tenant.id, hardware_id=f"MINEW-{uuid.uuid4().hex[:8]}", adapter_type="minew",
                     store_id=a1.id, status=ESLStatus.ONLINE)
    db.add(real)
    db.commit()
    other = Tenant(name="SIM B", slug=f"sim-b-{uuid.uuid4().hex[:8]}")
    db.add(other)
    db.commit()
    return {
        "a1": a1, "a2": a2, "sim_a1": sim_a1, "sim_a2": sim_a2, "storeless": storeless, "real": real,
        "admin": _user(db, tenant, RoleName.TENANT_ADMIN),
        "super": _user(db, tenant, RoleName.SUPER_ADMIN),
        "manager_a1": _user(db, tenant, RoleName.STORE_MANAGER, [a1]),
        "operator_a1": _user(db, tenant, RoleName.STORE_OPERATOR, [a1]),
        "readonly_a1": _user(db, tenant, RoleName.READ_ONLY, [a1]),
        "b_admin": _user(db, other, RoleName.TENANT_ADMIN),
    }


# =====================================================================================
# HTTP matice — každý endpoint
# =====================================================================================

@pytest.mark.parametrize("method, action", ALL)
def test_invalid_uuid_is_422(world, method, action):
    assert _call(world["admin"], "not-a-uuid", method, action).status_code == 422


@pytest.mark.parametrize("method, action", ALL)
def test_nonexistent_device_is_404(world, method, action):
    assert _call(world["admin"], uuid.uuid4(), method, action).status_code == 404


@pytest.mark.parametrize("method, action", ALL)
def test_cross_tenant_device_is_404_and_state_unchanged(world, method, action):
    before = _state(world["sim_a1"])
    assert _call(world["b_admin"], world["sim_a1"].id, method, action).status_code == 404
    assert _state(world["sim_a1"]) == before


@pytest.mark.parametrize("method, action", ALL)
@pytest.mark.parametrize("who", ["manager_a1", "operator_a1", "readonly_a1"])
def test_foreign_store_device_is_403_and_redis_state_unchanged(world, method, action, who):
    before = _state(world["sim_a2"])
    # 8A-2B-12A: zařízení cizí prodejny = jako neexistující (404, dřív 403). READ_ONLY na mutaci dostane 403 za chybějící
    # oprávnění — stejně jako u neexistujícího zařízení (oprávnění se kontroluje před hledáním objektu).
    expected = 403 if who == "readonly_a1" and method == "POST" else 404
    assert _call(world[who], world["sim_a2"].id, method, action).status_code == expected
    assert _call(world[who], uuid.uuid4(), method, action).status_code == expected
    assert _state(world["sim_a2"]) == before  # zakázaný request nesmí sáhnout do Redis


@pytest.mark.parametrize("action", MUTATIONS)
def test_read_only_cannot_control_own_store_simulator(world, action):
    before = _state(world["sim_a1"])
    assert _call(world["readonly_a1"], world["sim_a1"].id, "POST", action).status_code == 403
    assert _state(world["sim_a1"]) == before


def test_read_only_may_view_own_store_simulator_display(world):
    """Náhled displeje je čtení (bez ESL_UPDATE) — stejný read scope jako detail zařízení."""
    assert _call(world["readonly_a1"], world["sim_a1"].id, "GET", "simulator").status_code == 200


@pytest.mark.parametrize("method, action", ALL)
def test_non_simulator_device_is_409(world, method, action):
    assert _call(world["admin"], world["real"].id, method, action).status_code == 409


@pytest.mark.parametrize("method, action", ALL)
def test_storeless_device_only_for_tenant_wide_roles(world, method, action):
    before = _state(world["storeless"])
    assert _call(world["manager_a1"], world["storeless"].id, method, action).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
    assert _call(world["operator_a1"], world["storeless"].id, method, action).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
    assert _state(world["storeless"]) == before
    assert _call(world["admin"], world["storeless"].id, method, action).status_code == 200
    assert _call(world["super"], world["storeless"].id, method, action).status_code == 200


@pytest.mark.parametrize("who", ["manager_a1", "operator_a1", "admin"])
def test_authorized_user_controls_own_store_simulator(db, world, who):
    user, device = world[who], world["sim_a1"]
    assert _call(user, device.id, "GET", "simulator").status_code == 200

    assert _call(user, device.id, "POST", "simulate-offline").status_code == 200
    db.refresh(device)
    assert _state(device)["online"] is False and device.status == ESLStatus.OFFLINE
    assert _call(user, device.id, "POST", "simulate-online").status_code == 200
    db.refresh(device)
    assert _state(device)["online"] is True and device.status == ESLStatus.ONLINE

    assert client.post(f"/api/esl/{device.id}/simulate-low-battery?percentage=7", headers=_auth(user)).status_code == 200
    assert _state(device)["battery"] == 7
    assert client.post(f"/api/esl/{device.id}/simulate-update-failure?count=2", headers=_auth(user)).status_code == 200
    assert _state(device)["fail_next"] == 2
    assert client.post(f"/api/esl/{device.id}/simulate-update-failure?always=true", headers=_auth(user)).status_code == 200
    assert _state(device)["always_fail"] is True
    assert _call(user, device.id, "POST", "simulate-update-recovery").status_code == 200
    assert _state(device)["always_fail"] is False and _state(device)["fail_next"] == 0


# =====================================================================================
# can_simulate / simulator_available (frontend gating ze serveru)
# =====================================================================================

def _detail(user, device):
    resp = client.get(f"/api/esl/{device.id}", headers=_auth(user))
    assert resp.status_code == 200
    return resp.json()


def test_detail_exposes_server_side_simulator_flags(world):
    assert _detail(world["admin"], world["sim_a1"])["can_simulate"] is True
    assert _detail(world["manager_a1"], world["sim_a1"])["can_simulate"] is True
    ro = _detail(world["readonly_a1"], world["sim_a1"])
    assert ro["can_simulate"] is False and ro["simulator_available"] is True
    real = _detail(world["admin"], world["real"])
    assert real["can_simulate"] is False and real["simulator_available"] is False
    assert _detail(world["admin"], world["storeless"])["can_simulate"] is True
    listed = client.get("/api/esl", headers=_auth(world["admin"])).json()["items"]
    assert all(d["can_simulate"] is False for d in listed)  # seznam nikdy nic nepovoluje


# =====================================================================================
# Environment policy
# =====================================================================================

@pytest.mark.parametrize("env, enabled", [
    ("development", True), ("test", True), ("e2e", True), ("E2E", True),
    ("production", False), ("staging", False), ("prod", False), ("", False),
])
def test_environment_allowlist_fails_closed(env, enabled):
    assert simulator_controls_enabled(env) is enabled


@pytest.mark.parametrize("env", ["production", "staging"])
def test_policy_rejects_outside_allowlist_even_if_router_mounted(world, monkeypatch, env):
    """Defense in depth: i kdyby byl router omylem připojen, politika vrátí 404 před Redis."""
    monkeypatch.setattr(settings, "ENVIRONMENT", env)
    admin = world["admin"]
    ctx = CurrentUser(user=admin, tenant_id=admin.tenant_id, permission_codes={p.code for p in admin.role.permissions})
    from app.db.session import SessionLocal
    s = SessionLocal()
    try:
        with pytest.raises(HTTPException) as exc:
            load_simulator_device(s, ctx, world["sim_a1"].id, mutate=True)
        assert exc.value.status_code == 404
        assert simulator_access.can_simulate(ctx, world["sim_a1"]) is False
    finally:
        s.close()


_PROD_PROBE = """
import json, sys
import app.core.production_guard as g
g.enforce_production_guard = lambda **k: None   # jen routing; config guard testován jinde
from fastapi.testclient import TestClient
import app.main
c = TestClient(app.main.app)
h = {"Authorization": "Bearer " + sys.argv[1]}
dev = sys.argv[2]
out = {a: c.request(m, f"/api/esl/{dev}/{a}", headers=h).status_code for m, a in json.loads(sys.argv[3])}
d = c.get(f"/api/esl/{dev}", headers=h).json()
out["detail_can_simulate"] = d["can_simulate"]
out["detail_simulator_available"] = d["simulator_available"]
out["routes"] = sorted(r.path for r in app.main.app.routes if "simul" in getattr(r, "path", ""))
print(json.dumps(out))
"""


def test_production_has_no_simulator_routes_and_redis_state_unchanged(world):
    device, admin = world["sim_a1"], world["admin"]
    before = _state(device)
    token = _auth(admin)["Authorization"].split(" ", 1)[1]
    env = dict(os.environ, ENVIRONMENT="production", DEBUG="false")
    result = subprocess.run(
        [sys.executable, "-c", _PROD_PROBE, token, str(device.id), json.dumps(ALL)],
        cwd=BACKEND_DIR, env=env, capture_output=True, text=True, timeout=120,
    )
    assert result.returncode == 0, result.stderr[-2000:]
    out = json.loads(result.stdout.strip().splitlines()[-1])
    assert out["routes"] == []
    for _method, action in ALL:
        assert out[action] == 404, action
    assert out["detail_can_simulate"] is False and out["detail_simulator_available"] is False
    assert _state(device) == before
