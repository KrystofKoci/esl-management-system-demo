"""
8A-1B — tenant/store izolace při registraci ESL (POST /api/esl).

NF-1: TENANT_ADMIN tenantu A zaregistroval ESL do prodejny tenantu B (201, device.tenant_id=A,
      device.store_id=prodejna B) — FK kontroluje jen existenci store ID, ne tenant.
NF-2: neexistující store_id spadl na FK IntegrityError -> mylné 409 "duplicitní hardware_id".
NF-3: syntakticky neplatný store_id ("not-a-uuid") -> uuid.UUID() ValueError -> 500.

Kontrakt po opravě (stejný vzor jako locations.py::create_department):
- neplatný formát -> 422 (Pydantic, schema boundary),
- prodejna mimo current tenant (cizí i neexistující) -> stejné 404 "Prodejna nenalezena",
- prodejna v tenantu, ale mimo store scope uživatele -> 403 (beze změny),
- vše PŘED persistencí: žádné zařízení / audit / event / job / Redis stav.

Spouštění: `docker compose exec backend python -m pytest tests/test_8a1b_registration_tenant_isolation.py -v`
"""
import uuid

import pytest
from fastapi.testclient import TestClient

from app.main import app
from app.models.auth import RoleName
from app.models.esl import ESLDevice
from app.models.store import Store
from app.models.tenant import Tenant
from test_8a1_core_integrity import _created_audits, _redis_has, _snapshot
from test_recovery_2 import _auth, _user

client = TestClient(app, raise_server_exceptions=False)

NOT_FOUND = {"detail": "Prodejna nenalezena"}


def _hw() -> str:
    return f"8A1B-{uuid.uuid4().hex[:10]}"


@pytest.fixture()
def iso_world(db):
    tenant_a = Tenant(name=f"8A1B A {uuid.uuid4().hex[:6]}", slug=f"8a1b-a-{uuid.uuid4().hex[:8]}")
    tenant_b = Tenant(name=f"8A1B B {uuid.uuid4().hex[:6]}", slug=f"8a1b-b-{uuid.uuid4().hex[:8]}")
    db.add_all([tenant_a, tenant_b])
    db.commit()
    store_a1 = Store(tenant_id=tenant_a.id, name="8A1B A1", city="Kladno")
    store_a2 = Store(tenant_id=tenant_a.id, name="8A1B A2", city="Brno")
    store_b = Store(tenant_id=tenant_b.id, name="8A1B B", city="Praha")
    db.add_all([store_a1, store_a2, store_b])
    db.commit()
    return {
        "tenant_a": tenant_a, "tenant_b": tenant_b,
        "store_a1": store_a1, "store_a2": store_a2, "store_b": store_b,
        "admin": _user(db, tenant_a, RoleName.TENANT_ADMIN),
        "super": _user(db, tenant_a, RoleName.SUPER_ADMIN),
        "manager": _user(db, tenant_a, RoleName.STORE_MANAGER, [store_a1]),
    }


def _snapshots(db, w) -> tuple[dict, dict]:
    return _snapshot(db, w["tenant_a"].id), _snapshot(db, w["tenant_b"].id)


def _assert_rejected_without_side_effects(db, w, before, hw):
    assert _snapshots(db, w) == before  # žádné zařízení / audit / event / job / item v A ani B
    assert db.query(ESLDevice).filter(ESLDevice.hardware_id == hw).count() == 0
    assert not _redis_has(hw)


def _post(user, hw, **extra):
    return client.post("/api/esl", json={"hardware_id": hw, **extra}, headers=_auth(user))


# =====================================================================================
# Úspěšné registrace
# =====================================================================================

@pytest.mark.parametrize("role", ["admin", "super"])
def test_admin_registers_into_own_tenant_store(db, iso_world, role):
    w, hw = iso_world, _hw()
    resp = _post(w[role], hw, store_id=str(w["store_a1"].id))

    assert resp.status_code == 201, resp.text
    assert resp.json()["store_id"] == str(w["store_a1"].id)
    row = db.query(ESLDevice).filter(ESLDevice.hardware_id == hw).one()
    assert row.tenant_id == w["tenant_a"].id and row.store_id == w["store_a1"].id
    assert _created_audits(db, row.id) == 1
    assert _redis_has(hw)


def test_store_manager_registers_into_assigned_store(db, iso_world):
    w, hw = iso_world, _hw()
    resp = _post(w["manager"], hw, store_id=str(w["store_a1"].id))

    assert resp.status_code == 201, resp.text
    row = db.query(ESLDevice).filter(ESLDevice.hardware_id == hw).one()
    assert row.tenant_id == w["tenant_a"].id and row.store_id == w["store_a1"].id


# =====================================================================================
# NF-1 — cizí tenant
# =====================================================================================

@pytest.mark.parametrize("role", ["admin", "super", "manager"])
def test_cross_tenant_store_rejected_before_persistence(db, iso_world, role):
    w, hw = iso_world, _hw()
    before = _snapshots(db, w)

    resp = _post(w[role], hw, store_id=str(w["store_b"].id))

    assert resp.status_code == 404, resp.text
    assert resp.json() == NOT_FOUND
    _assert_rejected_without_side_effects(db, w, before, hw)


@pytest.mark.parametrize("role", ["admin", "super", "manager"])
def test_cross_tenant_store_indistinguishable_from_nonexistent(db, iso_world, role):
    """Žádný existence oracle: cizí-tenant prodejna vypadá přesně jako neexistující."""
    w = iso_world
    foreign = _post(w[role], _hw(), store_id=str(w["store_b"].id))
    missing = _post(w[role], _hw(), store_id=str(uuid.uuid4()))
    assert (foreign.status_code, foreign.json()) == (missing.status_code, missing.json())


# =====================================================================================
# NF-2 — neexistující prodejna
# =====================================================================================

def test_nonexistent_store_is_404_not_hardware_duplicate(db, iso_world):
    w, hw = iso_world, _hw()
    before = _snapshots(db, w)

    resp = _post(w["admin"], hw, store_id=str(uuid.uuid4()))

    assert resp.status_code == 404, resp.text
    assert resp.json() == NOT_FOUND
    _assert_rejected_without_side_effects(db, w, before, hw)
    # hardware_id zůstal volný — registrace do platné prodejny projde napoprvé.
    assert _post(w["admin"], hw, store_id=str(w["store_a1"].id)).status_code == 201


# =====================================================================================
# NF-3 — neplatný formát store_id
# =====================================================================================

@pytest.mark.parametrize("bad", ["not-a-uuid", "123", "00000000-0000-0000-0000-00000000000Z", 42])
def test_malformed_store_id_is_422_not_500(db, iso_world, bad):
    w, hw = iso_world, _hw()
    before = _snapshots(db, w)

    resp = _post(w["admin"], hw, store_id=bad)

    assert resp.status_code == 422, resp.text
    assert any(err["loc"][-1] == "store_id" for err in resp.json()["detail"])
    _assert_rejected_without_side_effects(db, w, before, hw)


# =====================================================================================
# Same-tenant store scope (beze změny: 403)
# =====================================================================================

def test_store_manager_same_tenant_unassigned_store_keeps_403(db, iso_world):
    w, hw = iso_world, _hw()
    before = _snapshots(db, w)

    resp = _post(w["manager"], hw, store_id=str(w["store_a2"].id))

    assert resp.status_code == 404, resp.text  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
    assert resp.json() == {"detail": "Prodejna nenalezena"}       # 8A-2B-12A: stejné tělo jako neexistující prodejna
    _assert_rejected_without_side_effects(db, w, before, hw)


# =====================================================================================
# Storeless registrace (současný kontrakt: admin smí, store-scoped role ne)
# =====================================================================================

@pytest.mark.parametrize("payload", [{}, {"store_id": None}, {"store_id": ""}, {"store_id": "  "}])
def test_admin_storeless_registration_preserved(db, iso_world, payload):
    w, hw = iso_world, _hw()
    resp = _post(w["admin"], hw, **payload)

    assert resp.status_code == 201, resp.text
    assert resp.json()["store_id"] is None
    row = db.query(ESLDevice).filter(ESLDevice.hardware_id == hw).one()
    assert row.tenant_id == w["tenant_a"].id and row.store_id is None


@pytest.mark.parametrize("payload", [{}, {"store_id": None}, {"store_id": ""}])
def test_store_manager_storeless_registration_still_403(db, iso_world, payload):
    w, hw = iso_world, _hw()
    before = _snapshots(db, w)
    resp = _post(w["manager"], hw, **payload)
    assert resp.status_code == 403, resp.text
    _assert_rejected_without_side_effects(db, w, before, hw)


# =====================================================================================
# Regrese 8A-1: duplicitní hardware_id / neznámý adapter
# =====================================================================================

def test_duplicate_hardware_with_valid_store_keeps_409(db, iso_world):
    w, hw = iso_world, _hw()
    first = _post(w["admin"], hw, store_id=str(w["store_a1"].id))
    assert first.status_code == 201
    before = _snapshots(db, w)

    dup = _post(w["admin"], hw, store_id=str(w["store_a1"].id))

    assert dup.status_code == 409
    assert dup.json() == {"detail": "Zařízení s tímto hardware_id už existuje"}
    assert _snapshots(db, w) == before
    assert db.query(ESLDevice).filter(ESLDevice.hardware_id == hw).count() == 1
    assert _created_audits(db, first.json()["id"]) == 1


def test_unknown_adapter_with_valid_store_keeps_422(db, iso_world):
    w, hw = iso_world, _hw()
    before = _snapshots(db, w)

    resp = _post(w["admin"], hw, store_id=str(w["store_a1"].id), adapter_type="no-such-adapter")

    assert resp.status_code == 422
    assert resp.json() == {"detail": "Nepodporovaný adapter_type"}
    _assert_rejected_without_side_effects(db, w, before, hw)


# =====================================================================================
# Invariant: ESLDevice.tenant_id == Store.tenant_id
# =====================================================================================

def test_no_cross_tenant_device_store_reference_after_attacks(db, iso_world):
    w = iso_world
    for role in ("admin", "super", "manager"):
        _post(w[role], _hw(), store_id=str(w["store_b"].id))
    db.expire_all()
    mismatched = (
        db.query(ESLDevice)
        .join(Store, Store.id == ESLDevice.store_id)
        .filter(ESLDevice.tenant_id != Store.tenant_id,
                ESLDevice.tenant_id.in_([w["tenant_a"].id, w["tenant_b"].id]))
        .count()
    )
    assert mismatched == 0
