"""
STORE-BE-1: Store & Location (Department/Aisle/Shelf/ShelfPosition) backend
hardening — HTTP-level testy přes FastAPI `TestClient` (stejný vzor jako
test_campaign_api.py / test_rbac_permissions.py).

Pokrývá: tenant/parent ownership na create (bod 1), blank-name validaci
(bod 2), GPS round-trip (bod 3), PATCH update (bod 4), konzervativní DELETE
s 409 při závislostech (bod 5), a RBAC/tenant-isolation regresi (bod 6) —
včetně scénáře "STORE_WRITE přidělená store-scoped roli" (endpoint musí zůstat
bezpečný i mimo dnešní admin-only realitu).

Spouštění: `docker compose exec backend python -m pytest tests/test_store_location_api.py -v`
"""
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from fastapi.testclient import TestClient

from app.main import app
from app.core.security import hash_password
from app.models.audit import AuditLog
from app.models.auth import Permission, Role, RoleName, User
from app.models.campaign import PromotionCampaign, PromotionCampaignStore
from app.models.esl import ESLDevice, ESLStatus
from app.models.store import Aisle, Department, Shelf, ShelfPosition, Store
from app.models.tenant import Tenant
from app.seed import ROLE_PERMISSION_MAP

client = TestClient(app)
PASSWORD = "TestPass123!"
NOW = datetime.now(timezone.utc)


# --- fixtures / helpers -------------------------------------------------------------------------

def _get_or_create_permission(db, code: str) -> Permission:
    perm = db.query(Permission).filter(Permission.code == code).first()
    if not perm:
        perm = Permission(code=code)
        db.add(perm)
        db.commit()
        db.refresh(perm)
    return perm


def _make_role(db, tenant_id, role_name: RoleName) -> Role:
    role = Role(tenant_id=tenant_id, name=role_name.value)
    role.permissions = [_get_or_create_permission(db, c) for c in ROLE_PERMISSION_MAP[role_name]]
    db.add(role)
    db.commit()
    db.refresh(role)
    return role


def _grant_permission(db, role: Role, code: str) -> None:
    """Simuluje budoucí přidělení permission store-scoped roli (bod 1/6:
    endpoint musí zůstat bezpečný, i kdyby STORE_WRITE přestala být jen
    admin-only) — beze změny globální ROLE_PERMISSION_MAP, jen tato role."""
    perm = _get_or_create_permission(db, code)
    role.permissions = list(role.permissions) + [perm]
    db.add(role)
    db.commit()


def _make_user(db, tenant_id, role: Role, email: str) -> User:
    u = User(tenant_id=tenant_id, email=email, hashed_password=hash_password(PASSWORD),
              full_name=email.split("@")[0], role_id=role.id, is_active=True)
    db.add(u)
    db.commit()
    db.refresh(u)
    return u


def _login(tenant_slug: str, email: str) -> str:
    resp = client.post("/api/auth/login", json={"tenant_slug": tenant_slug, "email": email, "password": PASSWORD})
    assert resp.status_code == 200, resp.text
    return resp.json()["access_token"]


def _token(world, role_name: RoleName) -> str:
    return _login(world["tenant"].slug, world["users"][role_name].email)


def _auth(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture()
def world(db):
    """Jeden tenant, 5 rolí, dvě prodejny — store_a přiřazená manager/operator/
    viewer (stejný vzor jako test_campaign_api.py Kladno/Brno), store_b cizí
    (mimo store-scope) pro isolation testy."""
    tenant = Tenant(name=f"Store API {uuid.uuid4().hex[:6]}", slug=f"store-api-{uuid.uuid4().hex[:8]}")
    db.add(tenant)
    db.commit()
    db.refresh(tenant)

    roles = {name: _make_role(db, tenant.id, name) for name in RoleName}
    users = {
        name: _make_user(db, tenant.id, role, f"{name.value.lower()}.{uuid.uuid4().hex[:6]}@store-api.local")
        for name, role in roles.items()
    }

    store_a = Store(tenant_id=tenant.id, name="Store A")
    store_b = Store(tenant_id=tenant.id, name="Store B")
    db.add_all([store_a, store_b])
    db.commit()
    db.refresh(store_a)
    db.refresh(store_b)

    manager, operator, viewer = users[RoleName.STORE_MANAGER], users[RoleName.STORE_OPERATOR], users[RoleName.READ_ONLY]
    manager.stores = [store_a]
    operator.stores = [store_a]
    viewer.stores = [store_a]
    db.add_all([manager, operator, viewer])
    db.commit()

    return {"tenant": tenant, "roles": roles, "users": users, "store_a": store_a, "store_b": store_b}


@pytest.fixture()
def other_tenant_world(db):
    tenant = Tenant(name=f"Other {uuid.uuid4().hex[:6]}", slug=f"store-api-other-{uuid.uuid4().hex[:8]}")
    db.add(tenant)
    db.commit()
    db.refresh(tenant)
    role = _make_role(db, tenant.id, RoleName.TENANT_ADMIN)
    admin = _make_user(db, tenant.id, role, f"admin.{uuid.uuid4().hex[:6]}@store-api-other.local")
    store = Store(tenant_id=tenant.id, name="Foreign Store")
    db.add(store)
    db.commit()
    db.refresh(store)
    return {"tenant": tenant, "admin": admin, "store": store}


def _hierarchy(db, tenant, store):
    """Department -> Aisle -> Shelf -> ShelfPosition, vše pod `store`."""
    dept = Department(tenant_id=tenant.id, store_id=store.id, name="Mléčné výrobky")
    db.add(dept)
    db.commit()
    db.refresh(dept)
    aisle = Aisle(tenant_id=tenant.id, department_id=dept.id, name="Ulička 1")
    db.add(aisle)
    db.commit()
    db.refresh(aisle)
    shelf = Shelf(tenant_id=tenant.id, aisle_id=aisle.id, name="Regál A")
    db.add(shelf)
    db.commit()
    db.refresh(shelf)
    position = ShelfPosition(tenant_id=tenant.id, shelf_id=shelf.id, label="Pozice 1")
    db.add(position)
    db.commit()
    db.refresh(position)
    return dept, aisle, shelf, position


def _device(db, tenant, *, store=None, shelf_position=None):
    d = ESLDevice(
        tenant_id=tenant.id, hardware_id=f"STORE-API-{uuid.uuid4().hex[:8]}", adapter_type="simulator",
        display_width=296, display_height=128, status=ESLStatus.UNKNOWN,
        store_id=store.id if store else None, shelf_position_id=shelf_position.id if shelf_position else None,
    )
    db.add(d)
    db.commit()
    db.refresh(d)
    return d


# === 1-6: Store full CRUD lifecycle (TENANT_ADMIN) ===============================================

def test_admin_create_store_minimal(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    resp = client.post("/api/stores", json={"name": "Nová prodejna"}, headers=h)
    assert resp.status_code == 201, resp.text
    body = resp.json()
    assert body["name"] == "Nová prodejna" and body["is_active"] is True
    assert body["gps_lat"] is None and body["gps_lng"] is None


def test_admin_create_store_full_then_get_round_trip(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    payload = {"external_id": "EXT-99", "name": "GPS prodejna", "address": "Ulice 1",
               "city": "Praha", "postal_code": "10000", "gps_lat": 50.087, "gps_lng": 14.421}
    created = client.post("/api/stores", json=payload, headers=h).json()

    fetched = client.get(f"/api/stores/{created['id']}", headers=h).json()
    assert fetched == created
    assert fetched["gps_lat"] == 50.087 and fetched["gps_lng"] == 14.421


def test_admin_update_store_partial_patch_leaves_other_fields(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    created = client.post("/api/stores", json={"name": "Prodejna", "city": "Brno"}, headers=h).json()

    patched = client.patch(f"/api/stores/{created['id']}", json={"name": "Přejmenováno"}, headers=h)
    assert patched.status_code == 200, patched.text
    body = patched.json()
    assert body["name"] == "Přejmenováno" and body["city"] == "Brno"


def test_admin_update_store_gps_round_trip(world):
    """Bod 3/10: create bez GPS -> GET -> PATCH doplní GPS -> GET je vidí."""
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    created = client.post("/api/stores", json={"name": "Prodejna"}, headers=h).json()
    assert created["gps_lat"] is None

    client.patch(f"/api/stores/{created['id']}", json={"gps_lat": 49.2, "gps_lng": 16.6}, headers=h)
    fetched = client.get(f"/api/stores/{created['id']}", headers=h).json()
    assert fetched["gps_lat"] == 49.2 and fetched["gps_lng"] == 16.6


def test_admin_delete_empty_store_succeeds(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    created = client.post("/api/stores", json={"name": "Ke smazání"}, headers=h).json()

    resp = client.delete(f"/api/stores/{created['id']}", headers=h)
    assert resp.status_code == 204

    assert client.get(f"/api/stores/{created['id']}", headers=h).status_code == 404


# === 7-11: blank/whitespace name validation =======================================================

@pytest.mark.parametrize("name", ["", "   ", "\t"])
def test_create_store_blank_name_rejected(world, name):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    resp = client.post("/api/stores", json={"name": name}, headers=h)
    assert resp.status_code == 422


def test_update_store_blank_name_rejected(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    created = client.post("/api/stores", json={"name": "Prodejna"}, headers=h).json()
    resp = client.patch(f"/api/stores/{created['id']}", json={"name": "   "}, headers=h)
    assert resp.status_code == 422


def test_create_department_blank_name_rejected(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    resp = client.post(f"/api/locations/stores/{world['store_a'].id}/departments", params={"name": "  "}, headers=h)
    assert resp.status_code == 422


def test_create_position_blank_label_rejected(db, world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    _, _, shelf, _ = _hierarchy(db, world["tenant"], world["store_a"])
    resp = client.post(f"/api/locations/shelves/{shelf.id}/positions", params={"label": ""}, headers=h)
    assert resp.status_code == 422


def test_update_department_blank_name_rejected(db, world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    dept, _, _, _ = _hierarchy(db, world["tenant"], world["store_a"])
    resp = client.patch(f"/api/locations/departments/{dept.id}", json={"name": " "}, headers=h)
    assert resp.status_code == 422


# === 12-15: nonexistent parent ====================================================================

def test_create_department_nonexistent_store_404(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    resp = client.post(f"/api/locations/stores/{uuid.uuid4()}/departments", params={"name": "X"}, headers=h)
    assert resp.status_code == 404


def test_create_aisle_nonexistent_department_404(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    resp = client.post(f"/api/locations/departments/{uuid.uuid4()}/aisles", params={"name": "X"}, headers=h)
    assert resp.status_code == 404


def test_create_shelf_nonexistent_aisle_404(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    resp = client.post(f"/api/locations/aisles/{uuid.uuid4()}/shelves", params={"name": "X"}, headers=h)
    assert resp.status_code == 404


def test_create_position_nonexistent_shelf_404(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    resp = client.post(f"/api/locations/shelves/{uuid.uuid4()}/positions", params={"label": "X"}, headers=h)
    assert resp.status_code == 404


# === 16-18: cross-tenant parent — must never create/update/delete ================================

def test_create_department_cross_tenant_store_404_and_nothing_created(db, world, other_tenant_world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    resp = client.post(
        f"/api/locations/stores/{other_tenant_world['store'].id}/departments", params={"name": "Leak?"}, headers=h,
    )
    assert resp.status_code == 404
    assert db.query(Department).filter(Department.store_id == other_tenant_world["store"].id).count() == 0


def test_update_store_cross_tenant_404_and_nothing_changed(world, other_tenant_world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    resp = client.patch(f"/api/stores/{other_tenant_world['store'].id}", json={"name": "Hijacked"}, headers=h)
    assert resp.status_code == 404

    other_h = _auth(_login(other_tenant_world["tenant"].slug, other_tenant_world["admin"].email))
    fetched = client.get(f"/api/stores/{other_tenant_world['store'].id}", headers=other_h).json()
    assert fetched["name"] == "Foreign Store"


def test_delete_store_cross_tenant_404_and_not_deleted(world, other_tenant_world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    resp = client.delete(f"/api/stores/{other_tenant_world['store'].id}", headers=h)
    assert resp.status_code == 404

    other_h = _auth(_login(other_tenant_world["tenant"].slug, other_tenant_world["admin"].email))
    assert client.get(f"/api/stores/{other_tenant_world['store'].id}", headers=other_h).status_code == 200


# === 19-21: store-scoped role granted STORE_WRITE — must stay store-scoped =======================

def test_store_scoped_writer_can_create_in_own_store_but_not_foreign(db, world):
    _grant_permission(db, world["roles"][RoleName.STORE_MANAGER], "store:write")
    h = _auth(_token(world, RoleName.STORE_MANAGER))

    own = client.post(f"/api/locations/stores/{world['store_a'].id}/departments", params={"name": "OK"}, headers=h)
    assert own.status_code == 201, own.text

    foreign = client.post(f"/api/locations/stores/{world['store_b'].id}/departments", params={"name": "Nope"}, headers=h)
    assert foreign.status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)


def test_store_scoped_writer_update_foreign_store_403(db, world):
    _grant_permission(db, world["roles"][RoleName.STORE_MANAGER], "store:write")
    h = _auth(_token(world, RoleName.STORE_MANAGER))

    resp = client.patch(f"/api/stores/{world['store_b'].id}", json={"name": "Nope"}, headers=h)
    assert resp.status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)


def test_store_scoped_writer_delete_foreign_store_403(db, world):
    _grant_permission(db, world["roles"][RoleName.STORE_MANAGER], "store:write")
    h = _auth(_token(world, RoleName.STORE_MANAGER))

    resp = client.delete(f"/api/stores/{world['store_b'].id}", headers=h)
    assert resp.status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)


# === 22-23: STORE_WRITE permission gate (today's default: admin-only) ============================

def test_store_manager_without_store_write_cannot_create_store_403(world):
    h = _auth(_token(world, RoleName.STORE_MANAGER))
    resp = client.post("/api/stores", json={"name": "Nope"}, headers=h)
    assert resp.status_code == 403


def test_read_only_cannot_create_department_403(world):
    h = _auth(_token(world, RoleName.READ_ONLY))
    resp = client.post(f"/api/locations/stores/{world['store_a'].id}/departments", params={"name": "Nope"}, headers=h)
    assert resp.status_code == 403


# === 24-27: delete empty object at each level =====================================================

def test_delete_empty_department_succeeds(db, world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    dept = Department(tenant_id=world["tenant"].id, store_id=world["store_a"].id, name="Prázdné")
    db.add(dept)
    db.commit()
    db.refresh(dept)

    assert client.delete(f"/api/locations/departments/{dept.id}", headers=h).status_code == 204


def test_delete_empty_aisle_succeeds(db, world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    dept, aisle, shelf, position = _hierarchy(db, world["tenant"], world["store_a"])
    db.delete(position)
    db.commit()
    db.delete(shelf)
    db.commit()

    assert client.delete(f"/api/locations/aisles/{aisle.id}", headers=h).status_code == 204


def test_delete_empty_shelf_succeeds(db, world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    _, _, shelf, position = _hierarchy(db, world["tenant"], world["store_a"])
    db.delete(position)
    db.commit()

    assert client.delete(f"/api/locations/shelves/{shelf.id}", headers=h).status_code == 204


def test_delete_empty_position_succeeds(db, world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    _, _, _, position = _hierarchy(db, world["tenant"], world["store_a"])

    assert client.delete(f"/api/locations/positions/{position.id}", headers=h).status_code == 204


# === 28-35: 409 on dependencies ===================================================================

def test_delete_store_with_esl_device_409(db, world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    _device(db, world["tenant"], store=world["store_a"])
    resp = client.delete(f"/api/stores/{world['store_a'].id}", headers=h)
    assert resp.status_code == 409
    assert "ESL" in resp.json()["detail"]


def test_delete_store_with_department_409(db, world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    _hierarchy(db, world["tenant"], world["store_a"])
    resp = client.delete(f"/api/stores/{world['store_a'].id}", headers=h)
    assert resp.status_code == 409
    assert "oddělení" in resp.json()["detail"]


def test_delete_store_with_campaign_409(db, world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    campaign = PromotionCampaign(
        tenant_id=world["tenant"].id, name="C", starts_at=NOW - timedelta(days=1), ends_at=NOW + timedelta(days=1),
    )
    db.add(campaign)
    db.commit()
    db.refresh(campaign)
    db.add(PromotionCampaignStore(tenant_id=world["tenant"].id, campaign_id=campaign.id, store_id=world["store_a"].id))
    db.commit()

    resp = client.delete(f"/api/stores/{world['store_a'].id}", headers=h)
    assert resp.status_code == 409
    assert "kampaně" in resp.json()["detail"]


def test_delete_store_with_assigned_user_409(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    # `world` fixture už přiřazuje manager/operator/viewer na store_a.
    resp = client.delete(f"/api/stores/{world['store_a'].id}", headers=h)
    assert resp.status_code == 409
    assert "uživatelé" in resp.json()["detail"]


def test_delete_department_with_aisle_409(db, world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    dept, _, _, _ = _hierarchy(db, world["tenant"], world["store_a"])
    resp = client.delete(f"/api/locations/departments/{dept.id}", headers=h)
    assert resp.status_code == 409


def test_delete_aisle_with_shelf_409(db, world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    _, aisle, _, _ = _hierarchy(db, world["tenant"], world["store_a"])
    resp = client.delete(f"/api/locations/aisles/{aisle.id}", headers=h)
    assert resp.status_code == 409


def test_delete_shelf_with_position_409(db, world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    _, _, shelf, _ = _hierarchy(db, world["tenant"], world["store_a"])
    resp = client.delete(f"/api/locations/shelves/{shelf.id}", headers=h)
    assert resp.status_code == 409


def test_delete_position_with_esl_device_409(db, world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    _, _, _, position = _hierarchy(db, world["tenant"], world["store_a"])
    _device(db, world["tenant"], store=world["store_a"], shelf_position=position)

    resp = client.delete(f"/api/locations/positions/{position.id}", headers=h)
    assert resp.status_code == 409


# === 36: audit history must NOT block store delete (migration b4c5d6e7f8a9) =======================

def test_delete_store_with_only_audit_history_succeeds_and_nulls_store_id(db, world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    created = client.post("/api/stores", json={"name": "S auditem"}, headers=h).json()
    store_id = created["id"]
    client.patch(f"/api/stores/{store_id}", json={"name": "Přejmenováno"}, headers=h)  # zapíše STORE_UPDATED audit
    assert db.query(AuditLog).filter(AuditLog.store_id == uuid.UUID(store_id)).count() >= 1

    resp = client.delete(f"/api/stores/{store_id}", headers=h)
    assert resp.status_code == 204

    db.expire_all()
    rows = db.query(AuditLog).filter(AuditLog.entity_id == store_id, AuditLog.entity_type == "Store").all()
    assert rows and all(r.store_id is None for r in rows)


# === full lifecycle sanity: create -> rename -> delete bottom-up =================================

def test_full_hierarchy_create_rename_delete_lifecycle(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    store_id = world["store_a"].id

    dept = client.post(f"/api/locations/stores/{store_id}/departments", params={"name": "Nápoje"}, headers=h).json()
    aisle = client.post(f"/api/locations/departments/{dept['id']}/aisles", params={"name": "A1"}, headers=h).json()
    shelf = client.post(f"/api/locations/aisles/{aisle['id']}/shelves", params={"name": "R1"}, headers=h).json()
    position = client.post(f"/api/locations/shelves/{shelf['id']}/positions", params={"label": "P1"}, headers=h).json()

    renamed = client.patch(f"/api/locations/positions/{position['id']}", json={"label": "P1-přejmenováno"}, headers=h)
    assert renamed.status_code == 200 and renamed.json()["label"] == "P1-přejmenováno"

    assert client.delete(f"/api/locations/positions/{position['id']}", headers=h).status_code == 204
    assert client.delete(f"/api/locations/shelves/{shelf['id']}", headers=h).status_code == 204
    assert client.delete(f"/api/locations/aisles/{aisle['id']}", headers=h).status_code == 204
    assert client.delete(f"/api/locations/departments/{dept['id']}", headers=h).status_code == 204


# === STORE-BE-1 doplnění po recovery: PATCH na každé úrovni hierarchie ===========================

def test_admin_update_each_location_level_and_read_back(db, world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    dept, aisle, shelf, position = _hierarchy(db, world["tenant"], world["store_a"])

    resp = client.patch(f"/api/locations/departments/{dept.id}", json={"name": "  Pečivo "}, headers=h)
    assert resp.json() == {"id": str(dept.id), "name": "Pečivo"}
    assert client.patch(f"/api/locations/aisles/{aisle.id}", json={"name": "U2"}, headers=h).status_code == 200
    assert client.patch(f"/api/locations/shelves/{shelf.id}", json={"name": "R2"}, headers=h).status_code == 200
    assert client.patch(f"/api/locations/positions/{position.id}", json={"label": "P2"}, headers=h).status_code == 200

    store_id = world["store_a"].id
    assert client.get(f"/api/locations/stores/{store_id}/departments", headers=h).json() == [{"id": str(dept.id), "name": "Pečivo"}]
    assert client.get(f"/api/locations/departments/{dept.id}/aisles", headers=h).json()[0]["name"] == "U2"
    assert client.get(f"/api/locations/aisles/{aisle.id}/shelves", headers=h).json()[0]["name"] == "R2"
    assert client.get(f"/api/locations/shelves/{shelf.id}/positions", headers=h).json()[0]["label"] == "P2"


# === validace: blank / příliš dlouhé / explicitní null / GPS rozsah ===============================

def test_create_aisle_and_shelf_blank_name_rejected(db, world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    dept, aisle, _, _ = _hierarchy(db, world["tenant"], world["store_a"])
    assert client.post(f"/api/locations/departments/{dept.id}/aisles", params={"name": " \t "}, headers=h).status_code == 422
    assert client.post(f"/api/locations/aisles/{aisle.id}/shelves", params={"name": "   "}, headers=h).status_code == 422


@pytest.mark.parametrize("level,body", [
    ("aisles", {"name": "   "}),
    ("shelves", {"name": ""}),
    ("positions", {"label": "  "}),
])
def test_update_location_blank_rejected(db, world, level, body):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    _, aisle, shelf, position = _hierarchy(db, world["tenant"], world["store_a"])
    obj_id = {"aisles": aisle.id, "shelves": shelf.id, "positions": position.id}[level]
    assert client.patch(f"/api/locations/{level}/{obj_id}", json=body, headers=h).status_code == 422


def test_overlong_position_label_and_shelf_name_rejected_not_500(db, world):
    """shelf_positions.label je String(50), shelves.name String(100) — dřív by
    delší hodnota spadla na raw DB DataError/500."""
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    _, aisle, shelf, position = _hierarchy(db, world["tenant"], world["store_a"])
    assert client.post(f"/api/locations/shelves/{shelf.id}/positions", params={"label": "x" * 51}, headers=h).status_code == 422
    assert client.patch(f"/api/locations/positions/{position.id}", json={"label": "x" * 51}, headers=h).status_code == 422
    assert client.post(f"/api/locations/aisles/{aisle.id}/shelves", params={"name": "x" * 101}, headers=h).status_code == 422
    assert client.patch(f"/api/locations/shelves/{shelf.id}", json={"name": "x" * 101}, headers=h).status_code == 422
    assert client.post("/api/stores", json={"name": "x" * 256}, headers=h).status_code == 422


@pytest.mark.parametrize("field", ["name", "address", "city", "postal_code", "is_active"])
def test_update_store_explicit_null_on_not_null_column_rejected(world, field):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    resp = client.patch(f"/api/stores/{world['store_a'].id}", json={field: None}, headers=h)
    assert resp.status_code == 422


def test_update_store_null_gps_clears_coordinates(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    created = client.post("/api/stores", json={"name": "GPS", "gps_lat": 50.0, "gps_lng": 14.0}, headers=h).json()
    patched = client.patch(f"/api/stores/{created['id']}", json={"gps_lat": None, "gps_lng": None}, headers=h)
    assert patched.status_code == 200
    fetched = client.get(f"/api/stores/{created['id']}", headers=h).json()
    assert fetched["gps_lat"] is None and fetched["gps_lng"] is None


@pytest.mark.parametrize("body", [{"gps_lat": 91}, {"gps_lat": -90.5}, {"gps_lng": 180.1}, {"gps_lng": -181}])
def test_store_gps_out_of_range_rejected(world, body):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    assert client.post("/api/stores", json={"name": "X", **body}, headers=h).status_code == 422
    assert client.patch(f"/api/stores/{world['store_a'].id}", json=body, headers=h).status_code == 422


def test_update_store_is_active_toggle(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    resp = client.patch(f"/api/stores/{world['store_a'].id}", json={"is_active": False}, headers=h)
    assert resp.status_code == 200 and resp.json()["is_active"] is False


# === nonexistent objekt na PATCH/DELETE -> 404 ====================================================

@pytest.mark.parametrize("level,body", [
    ("departments", {"name": "X"}), ("aisles", {"name": "X"}), ("shelves", {"name": "X"}), ("positions", {"label": "X"}),
])
def test_update_and_delete_nonexistent_location_404(world, level, body):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    missing = uuid.uuid4()
    assert client.patch(f"/api/locations/{level}/{missing}", json=body, headers=h).status_code == 404
    assert client.delete(f"/api/locations/{level}/{missing}", headers=h).status_code == 404


def test_update_and_delete_nonexistent_store_404(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    missing = uuid.uuid4()
    assert client.patch(f"/api/stores/{missing}", json={"name": "X"}, headers=h).status_code == 404
    assert client.delete(f"/api/stores/{missing}", headers=h).status_code == 404


# === cross-tenant: create pod cizím parentem na KAŽDÉ úrovni =======================================

def test_create_under_cross_tenant_parent_404_and_nothing_created(db, world, other_tenant_world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    dept, aisle, shelf, _ = _hierarchy(db, other_tenant_world["tenant"], other_tenant_world["store"])

    assert client.post(f"/api/locations/departments/{dept.id}/aisles", params={"name": "Leak"}, headers=h).status_code == 404
    assert client.post(f"/api/locations/aisles/{aisle.id}/shelves", params={"name": "Leak"}, headers=h).status_code == 404
    assert client.post(f"/api/locations/shelves/{shelf.id}/positions", params={"label": "Leak"}, headers=h).status_code == 404

    db.expire_all()
    assert db.query(Aisle).filter(Aisle.department_id == dept.id).count() == 1
    assert db.query(Shelf).filter(Shelf.aisle_id == aisle.id).count() == 1
    assert db.query(ShelfPosition).filter(ShelfPosition.shelf_id == shelf.id).count() == 1
    assert db.query(Aisle).filter(Aisle.tenant_id == world["tenant"].id).count() == 0


# === cross-tenant: update/delete cizího location objektu ===========================================

def test_update_cross_tenant_location_objects_404_and_unchanged(db, world, other_tenant_world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    dept, aisle, shelf, position = _hierarchy(db, other_tenant_world["tenant"], other_tenant_world["store"])

    assert client.patch(f"/api/locations/departments/{dept.id}", json={"name": "Hijack"}, headers=h).status_code == 404
    assert client.patch(f"/api/locations/aisles/{aisle.id}", json={"name": "Hijack"}, headers=h).status_code == 404
    assert client.patch(f"/api/locations/shelves/{shelf.id}", json={"name": "Hijack"}, headers=h).status_code == 404
    assert client.patch(f"/api/locations/positions/{position.id}", json={"label": "Hijack"}, headers=h).status_code == 404

    db.expire_all()
    assert db.get(Department, dept.id).name == "Mléčné výrobky"
    assert db.get(Aisle, aisle.id).name == "Ulička 1"
    assert db.get(Shelf, shelf.id).name == "Regál A"
    assert db.get(ShelfPosition, position.id).label == "Pozice 1"


def test_delete_cross_tenant_location_objects_404_and_not_deleted(db, world, other_tenant_world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    empty_dept = Department(tenant_id=other_tenant_world["tenant"].id, store_id=other_tenant_world["store"].id, name="Prázdné")
    db.add(empty_dept)
    db.commit()
    db.refresh(empty_dept)
    _, aisle, shelf, position = _hierarchy(db, other_tenant_world["tenant"], other_tenant_world["store"])

    # position je leaf bez ESL a empty_dept je prázdné — v domovském tenantu by delete
    # prošel (204); tady musí být 404, ne 204 ani 409 (409 by prozradil existenci).
    assert client.delete(f"/api/locations/positions/{position.id}", headers=h).status_code == 404
    assert client.delete(f"/api/locations/departments/{empty_dept.id}", headers=h).status_code == 404
    assert client.delete(f"/api/locations/shelves/{shelf.id}", headers=h).status_code == 404
    assert client.delete(f"/api/locations/aisles/{aisle.id}", headers=h).status_code == 404

    db.expire_all()
    assert db.get(ShelfPosition, position.id) is not None
    assert db.get(Department, empty_dept.id) is not None


def test_read_cross_tenant_store_and_locations_not_leaked(db, world, other_tenant_world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    dept, _, _, _ = _hierarchy(db, other_tenant_world["tenant"], other_tenant_world["store"])
    assert client.get(f"/api/stores/{other_tenant_world['store'].id}", headers=h).status_code == 404
    assert client.get(f"/api/locations/stores/{other_tenant_world['store'].id}/departments", headers=h).json() == []
    assert client.get(f"/api/locations/departments/{dept.id}/aisles", headers=h).json() == []
    assert all(s["id"] != str(other_tenant_world["store"].id) for s in client.get("/api/stores", headers=h).json())


# === store-scoped uživatel mimo scope ==============================================================

def test_store_scoped_reader_outside_scope_403(db, world):
    dept, aisle, shelf, _ = _hierarchy(db, world["tenant"], world["store_b"])
    for role in (RoleName.STORE_MANAGER, RoleName.STORE_OPERATOR, RoleName.READ_ONLY):
        h = _auth(_token(world, role))
        assert client.get(f"/api/stores/{world['store_b'].id}", headers=h).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
        assert client.get(f"/api/locations/stores/{world['store_b'].id}/departments", headers=h).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
        assert client.get(f"/api/locations/departments/{dept.id}/aisles", headers=h).json() == []  # 8A-2B-12A: rodič mimo rozsah = prázdný seznam jako u neexistujícího (dřív 403)
        assert client.get(f"/api/locations/aisles/{aisle.id}/shelves", headers=h).json() == []  # 8A-2B-12A: rodič mimo rozsah = prázdný seznam jako u neexistujícího (dřív 403)
        assert client.get(f"/api/locations/shelves/{shelf.id}/positions", headers=h).json() == []  # 8A-2B-12A: rodič mimo rozsah = prázdný seznam jako u neexistujícího (dřív 403)
        ids = {s["id"] for s in client.get("/api/stores", headers=h).json()}
        assert ids == {str(world["store_a"].id)}


def test_store_scoped_writer_cannot_create_update_delete_in_foreign_store(db, world):
    _grant_permission(db, world["roles"][RoleName.STORE_MANAGER], "store:write")
    h = _auth(_token(world, RoleName.STORE_MANAGER))
    dept, aisle, shelf, position = _hierarchy(db, world["tenant"], world["store_b"])

    assert client.post(f"/api/locations/departments/{dept.id}/aisles", params={"name": "N"}, headers=h).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
    assert client.post(f"/api/locations/aisles/{aisle.id}/shelves", params={"name": "N"}, headers=h).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
    assert client.post(f"/api/locations/shelves/{shelf.id}/positions", params={"label": "N"}, headers=h).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)

    assert client.patch(f"/api/locations/departments/{dept.id}", json={"name": "N"}, headers=h).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
    assert client.patch(f"/api/locations/aisles/{aisle.id}", json={"name": "N"}, headers=h).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
    assert client.patch(f"/api/locations/shelves/{shelf.id}", json={"name": "N"}, headers=h).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
    assert client.patch(f"/api/locations/positions/{position.id}", json={"label": "N"}, headers=h).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)

    assert client.delete(f"/api/locations/positions/{position.id}", headers=h).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)

    db.expire_all()
    assert db.get(ShelfPosition, position.id).label == "Pozice 1"
    assert db.get(Department, dept.id).name == "Mléčné výrobky"


def test_store_scoped_writer_can_update_and_delete_in_own_store(db, world):
    _grant_permission(db, world["roles"][RoleName.STORE_MANAGER], "store:write")
    h = _auth(_token(world, RoleName.STORE_MANAGER))
    dept, _, _, position = _hierarchy(db, world["tenant"], world["store_a"])

    assert client.patch(f"/api/locations/departments/{dept.id}", json={"name": "Nové"}, headers=h).status_code == 200
    assert client.patch(f"/api/stores/{world['store_a'].id}", json={"city": "Kladno"}, headers=h).status_code == 200
    assert client.delete(f"/api/locations/positions/{position.id}", headers=h).status_code == 204


# === STORE_WRITE enforcement na PATCH/DELETE (dnešní default role) =================================

@pytest.mark.parametrize("role", [RoleName.STORE_MANAGER, RoleName.STORE_OPERATOR, RoleName.READ_ONLY])
def test_roles_without_store_write_cannot_write_even_in_own_store(db, world, role):
    h = _auth(_token(world, role))
    dept, aisle, shelf, position = _hierarchy(db, world["tenant"], world["store_a"])
    sid = world["store_a"].id

    assert client.post("/api/stores", json={"name": "N"}, headers=h).status_code == 403
    assert client.patch(f"/api/stores/{sid}", json={"name": "N"}, headers=h).status_code == 403
    assert client.delete(f"/api/stores/{sid}", headers=h).status_code == 403
    assert client.post(f"/api/locations/stores/{sid}/departments", params={"name": "N"}, headers=h).status_code == 403
    assert client.post(f"/api/locations/departments/{dept.id}/aisles", params={"name": "N"}, headers=h).status_code == 403
    assert client.post(f"/api/locations/aisles/{aisle.id}/shelves", params={"name": "N"}, headers=h).status_code == 403
    assert client.post(f"/api/locations/shelves/{shelf.id}/positions", params={"label": "N"}, headers=h).status_code == 403
    assert client.patch(f"/api/locations/departments/{dept.id}", json={"name": "N"}, headers=h).status_code == 403
    assert client.patch(f"/api/locations/aisles/{aisle.id}", json={"name": "N"}, headers=h).status_code == 403
    assert client.patch(f"/api/locations/shelves/{shelf.id}", json={"name": "N"}, headers=h).status_code == 403
    assert client.patch(f"/api/locations/positions/{position.id}", json={"label": "N"}, headers=h).status_code == 403
    assert client.delete(f"/api/locations/positions/{position.id}", headers=h).status_code == 403

    db.expire_all()
    assert db.get(ShelfPosition, position.id) is not None


def test_unauthenticated_store_write_rejected(world):
    assert client.post("/api/stores", json={"name": "N"}).status_code in (401, 403)
    assert client.delete(f"/api/stores/{world['store_a'].id}").status_code in (401, 403)
