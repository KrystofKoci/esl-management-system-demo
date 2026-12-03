"""
TEST SUITE B — Správa uživatelů a rolí (Fáze B, viz claude/rbac-and-user-management-esl.md).

Stejný přístup jako `test_rbac_permissions.py`: FastAPI `TestClient` (in-process
ASGI) přes skutečné HTTP endpointy `/api/users`, `/api/roles`, `/api/auth/login`,
proti reálné Postgres DB.

Spouštění: `docker compose exec backend pytest tests/test_user_management.py -v`
"""
import uuid

import pytest
from fastapi.testclient import TestClient

from app.main import app
from app.core.security import hash_password
from app.models.tenant import Tenant
from app.models.auth import User, Role, Permission, RoleName
from app.models.audit import AuditLog, AuditAction
from app.models.store import Store
from app.seed import ROLE_PERMISSION_MAP

client = TestClient(app)
PASSWORD = "TestPass123!"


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


def _make_user(db, tenant_id, role: Role, email: str, is_active: bool = True) -> User:
    u = User(
        tenant_id=tenant_id, email=email, hashed_password=hash_password(PASSWORD),
        full_name=email.split("@")[0], role_id=role.id, is_active=is_active,
    )
    db.add(u)
    db.commit()
    db.refresh(u)
    return u


def _login(tenant_slug: str, email: str) -> str:
    resp = client.post("/api/auth/login", json={"tenant_slug": tenant_slug, "email": email, "password": PASSWORD})
    assert resp.status_code == 200, resp.text
    return resp.json()["access_token"]


def _auth(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture()
def um_world(db):
    """Tenant se 2 aktivními adminy (aby last-admin testy měly co odebrat/deaktivovat
    bez toho, aby ostatní testy v tomto souboru narazily na last-admin ochranu
    tam, kde ji netestují) + po jednom uživateli manager/operator/viewer."""
    tenant = Tenant(name=f"UM Test {uuid.uuid4().hex[:6]}", slug=f"um-test-{uuid.uuid4().hex[:8]}")
    db.add(tenant)
    db.commit()
    db.refresh(tenant)

    roles = {name: _make_role(db, tenant.id, name) for name in RoleName}
    admin1 = _make_user(db, tenant.id, roles[RoleName.TENANT_ADMIN], f"admin1.{uuid.uuid4().hex[:6]}@example.com")
    admin2 = _make_user(db, tenant.id, roles[RoleName.TENANT_ADMIN], f"admin2.{uuid.uuid4().hex[:6]}@example.com")
    manager = _make_user(db, tenant.id, roles[RoleName.STORE_MANAGER], f"manager.{uuid.uuid4().hex[:6]}@example.com")
    operator = _make_user(db, tenant.id, roles[RoleName.STORE_OPERATOR], f"operator.{uuid.uuid4().hex[:6]}@example.com")
    viewer = _make_user(db, tenant.id, roles[RoleName.READ_ONLY], f"viewer.{uuid.uuid4().hex[:6]}@example.com")

    return {
        "tenant": tenant, "roles": roles,
        "admin1": admin1, "admin2": admin2, "manager": manager, "operator": operator, "viewer": viewer,
    }


@pytest.fixture()
def other_tenant_admin(db):
    tenant = Tenant(name=f"UM Other {uuid.uuid4().hex[:6]}", slug=f"um-other-{uuid.uuid4().hex[:8]}")
    db.add(tenant)
    db.commit()
    db.refresh(tenant)
    role = _make_role(db, tenant.id, RoleName.TENANT_ADMIN)
    admin = _make_user(db, tenant.id, role, f"admin.{uuid.uuid4().hex[:6]}@example.com")
    return {"tenant": tenant, "admin": admin}


# ---------------------------------------------------------------------------
# B1 — Admin vidí jen uživatele svého tenantu.
# ---------------------------------------------------------------------------

def test_b1_admin_lists_only_own_tenant_users(um_world, other_tenant_admin):
    h = _auth(_login(um_world["tenant"].slug, um_world["admin1"].email))
    resp = client.get("/api/users", headers=h)
    assert resp.status_code == 200
    emails = {u["email"] for u in resp.json()}
    assert um_world["viewer"].email in emails
    assert other_tenant_admin["admin"].email not in emails


# ---------------------------------------------------------------------------
# B2 — Admin vytvoří uživatele ve svém tenantu; heslo je hashované (ne plaintext).
# ---------------------------------------------------------------------------

def test_b2_admin_creates_user_in_own_tenant(db, um_world):
    h = _auth(_login(um_world["tenant"].slug, um_world["admin1"].email))
    new_email = f"newuser.{uuid.uuid4().hex[:6]}@example.com"

    resp = client.post(
        "/api/users",
        json={"email": new_email, "password": "BrandNew123!", "full_name": "Nový Uživatel",
              "role_id": str(um_world["roles"][RoleName.STORE_OPERATOR].id)},
        headers=h,
    )
    assert resp.status_code == 201, resp.text
    body = resp.json()
    assert body["email"] == new_email
    assert body["role"]["name"] == "STORE_OPERATOR"

    db_user = db.query(User).filter(User.id == uuid.UUID(body["id"])).first()
    assert db_user is not None
    assert db_user.tenant_id == um_world["tenant"].id
    assert db_user.hashed_password != "BrandNew123!"
    assert db_user.hashed_password.startswith("$2b$") or db_user.hashed_password.startswith("$2a$")  # bcrypt


# ---------------------------------------------------------------------------
# B3 — Manager/Operator/Viewer nesmí spravovat uživatele.
# ---------------------------------------------------------------------------

def test_b3_non_admin_forbidden_from_user_management(um_world):
    for actor in ("manager", "operator", "viewer"):
        h = _auth(_login(um_world["tenant"].slug, um_world[actor].email))
        assert client.get("/api/users", headers=h).status_code == 403, actor
        assert client.post(
            "/api/users",
            json={"email": f"x.{uuid.uuid4().hex[:6]}@example.com", "password": "Whatever123!",
                  "role_id": str(um_world["roles"][RoleName.READ_ONLY].id)},
            headers=h,
        ).status_code == 403, actor


# ---------------------------------------------------------------------------
# B4 — Admin přiřadí validní roli.
# ---------------------------------------------------------------------------

def test_b4_admin_assigns_valid_role(db, um_world):
    h = _auth(_login(um_world["tenant"].slug, um_world["admin1"].email))
    target = um_world["operator"]

    resp = client.patch(
        f"/api/users/{target.id}",
        json={"role_id": str(um_world["roles"][RoleName.STORE_MANAGER].id)}, headers=h,
    )
    assert resp.status_code == 200, resp.text
    assert resp.json()["role"]["name"] == "STORE_MANAGER"

    db.expire_all()
    assert db.query(User).filter(User.id == target.id).first().role_id == um_world["roles"][RoleName.STORE_MANAGER].id


# ---------------------------------------------------------------------------
# B5 — Neplatná/neexistující role je odmítnuta (400), ne 500.
# ---------------------------------------------------------------------------

def test_b5_invalid_role_rejected(um_world):
    h = _auth(_login(um_world["tenant"].slug, um_world["admin1"].email))

    resp_create = client.post(
        "/api/users",
        json={"email": f"x.{uuid.uuid4().hex[:6]}@example.com", "password": "Whatever123!",
              "role_id": str(uuid.uuid4())},
        headers=h,
    )
    assert resp_create.status_code == 400

    resp_update = client.patch(
        f"/api/users/{um_world['viewer'].id}", json={"role_id": "not-a-uuid"}, headers=h,
    )
    assert resp_update.status_code == 400


# ---------------------------------------------------------------------------
# B6 — Admin tenantu A nesmí upravit uživatele tenantu B (ani ručně sestaveným UUID).
# ---------------------------------------------------------------------------

def test_b6_cross_tenant_user_update_rejected(um_world, other_tenant_admin):
    h = _auth(_login(um_world["tenant"].slug, um_world["admin1"].email))

    resp = client.patch(
        f"/api/users/{other_tenant_admin['admin'].id}", json={"full_name": "Hacked"}, headers=h,
    )
    assert resp.status_code == 404

    resp_get = client.get(f"/api/users/{other_tenant_admin['admin'].id}", headers=h)
    assert resp_get.status_code == 404


# ---------------------------------------------------------------------------
# B7 — Deaktivovaný uživatel ztrácí přístup.
# ---------------------------------------------------------------------------

def test_b7_deactivated_user_loses_access(um_world):
    h = _auth(_login(um_world["tenant"].slug, um_world["admin1"].email))
    target = um_world["viewer"]
    token = _login(um_world["tenant"].slug, target.email)

    assert client.get("/api/esl", headers=_auth(token)).status_code == 200

    resp = client.patch(f"/api/users/{target.id}", json={"is_active": False}, headers=h)
    assert resp.status_code == 200
    assert resp.json()["is_active"] is False

    assert client.get("/api/esl", headers=_auth(token)).status_code == 401
    # Ani nové přihlášení už nefunguje.
    login_resp = client.post(
        "/api/auth/login",
        json={"tenant_slug": um_world["tenant"].slug, "email": target.email, "password": PASSWORD},
    )
    assert login_resp.status_code == 401


# ---------------------------------------------------------------------------
# B8 — Nelze odstranit/deaktivovat posledního aktivního admina tenantu.
# ---------------------------------------------------------------------------

def test_b8_last_admin_protection(db, um_world):
    h = _auth(_login(um_world["tenant"].slug, um_world["admin1"].email))

    # V tenantu jsou 2 aktivní admini -> deaktivace admin2 je v pořádku.
    resp_ok = client.patch(f"/api/users/{um_world['admin2'].id}", json={"is_active": False}, headers=h)
    assert resp_ok.status_code == 200

    # Teď je admin1 JEDINÝ aktivní admin -> nesmí se deaktivovat sám sebe.
    resp_self_deactivate = client.patch(f"/api/users/{um_world['admin1'].id}", json={"is_active": False}, headers=h)
    assert resp_self_deactivate.status_code == 409

    # Ani mu nejde odebrat admin roli.
    resp_role_change = client.patch(
        f"/api/users/{um_world['admin1'].id}",
        json={"role_id": str(um_world["roles"][RoleName.READ_ONLY].id)}, headers=h,
    )
    assert resp_role_change.status_code == 409

    db.expire_all()
    admin1_fresh = db.query(User).filter(User.id == um_world["admin1"].id).first()
    assert admin1_fresh.is_active is True
    assert admin1_fresh.role_id == um_world["roles"][RoleName.TENANT_ADMIN].id


# ---------------------------------------------------------------------------
# B9 — Role change / deaktivace zapisuje AuditLog se správným USER actorem.
# ---------------------------------------------------------------------------

def test_b9_audit_records_actor_for_role_change_and_deactivation(db, um_world):
    h = _auth(_login(um_world["tenant"].slug, um_world["admin1"].email))
    target = um_world["operator"]

    client.patch(
        f"/api/users/{target.id}",
        json={"role_id": str(um_world["roles"][RoleName.STORE_MANAGER].id)}, headers=h,
    )
    db.expire_all()
    perm_row = (
        db.query(AuditLog)
        .filter(AuditLog.tenant_id == um_world["tenant"].id, AuditLog.action == AuditAction.PERMISSION_CHANGED,
                AuditLog.entity_id == str(target.id))
        .order_by(AuditLog.timestamp.desc()).first()
    )
    assert perm_row is not None
    assert perm_row.user_id == um_world["admin1"].id

    client.patch(f"/api/users/{target.id}", json={"is_active": False}, headers=h)
    db.expire_all()
    deact_row = (
        db.query(AuditLog)
        .filter(AuditLog.tenant_id == um_world["tenant"].id, AuditLog.action == AuditAction.USER_UPDATED,
                AuditLog.entity_id == str(target.id))
        .order_by(AuditLog.timestamp.desc()).first()
    )
    assert deact_row is not None
    assert deact_row.user_id == um_world["admin1"].id
    assert deact_row.new_value.get("is_active") is False


# ---------------------------------------------------------------------------
# B10 — Duplicitní e-mail v rámci tenantu vrátí kontrolovanou chybu (409), ne 500.
# ---------------------------------------------------------------------------

def test_b10_duplicate_email_returns_409_not_500(um_world):
    h = _auth(_login(um_world["tenant"].slug, um_world["admin1"].email))
    role_id = str(um_world["roles"][RoleName.READ_ONLY].id)

    resp = client.post(
        "/api/users",
        json={"email": um_world["viewer"].email, "password": "Whatever123!", "role_id": role_id},
        headers=h,
    )
    assert resp.status_code == 409
    assert resp.status_code != 500


# ---------------------------------------------------------------------------
# B11 — GET /api/users (list) obsahuje store_ids per uživatel, tenant-scoped
# (QA nález: filtr uživatelů podle prodejny na /admin/users, chybějící pole
# v UserListOut). store_ids musí odpovídat User.stores a nikdy neobsahovat
# prodejnu z jiného tenantu.
# ---------------------------------------------------------------------------

def test_b11_list_users_includes_store_ids_tenant_scoped(db, um_world, other_tenant_admin):
    store = Store(tenant_id=um_world["tenant"].id, name="Test Store Brno")
    db.add(store)
    db.commit()
    db.refresh(store)

    um_world["manager"].stores = [store]
    db.commit()

    other_store = Store(tenant_id=other_tenant_admin["tenant"].id, name="Other Tenant Store")
    db.add(other_store)
    db.commit()
    db.refresh(other_store)

    h = _auth(_login(um_world["tenant"].slug, um_world["admin1"].email))
    resp = client.get("/api/users", headers=h)
    assert resp.status_code == 200

    by_email = {u["email"]: u for u in resp.json()}
    manager_row = by_email[um_world["manager"].email]
    assert manager_row["store_ids"] == [str(store.id)]
    assert str(other_store.id) not in manager_row["store_ids"]

    # Uživatel bez přiřazené prodejny má prázdný, ne chybějící, seznam.
    viewer_row = by_email[um_world["viewer"].email]
    assert viewer_row["store_ids"] == []

    # Žádné store_id z jiného tenantu se neobjeví u NIKOHO v tomto seznamu.
    all_returned_store_ids = {sid for u in resp.json() for sid in u["store_ids"]}
    assert str(other_store.id) not in all_returned_store_ids
