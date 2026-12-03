"""
TEST SUITE A — RBAC / oprávnění (Fáze A, viz claude/rbac-and-user-management-esl.md).

Na rozdíl od ostatních souborů v `tests/` (které testují service/DB vrstvu
přímo, viz `test_products_and_pricing.py` apod.) tento soubor testuje SKUTEČNÉ
HTTP chování (401/403) přes FastAPI `TestClient` — in-process ASGI, žádný
běžící `uvicorn` navíc potřeba, ale STEJNÁ reálná Postgres DB (`DATABASE_URL`)
a Redis (simulator adapter) jako zbytek balíku, protože jinak nejde ověřit,
že RBAC je vynucené na backendu, ne jen v testu samotném (bod A4/A6 zadání).

`test_rbac_and_tenant_isolation.py` (existující soubor) zůstává beze změny —
testuje jiné věci (DB-only tenant isolation, permission-set kontrola,
store-scoping dat) a nekryje se s tímto souborem.

Spouštění: `docker compose exec backend pytest tests/test_rbac_permissions.py -v`
"""
import uuid

import pytest
from fastapi.testclient import TestClient

from app.main import app
from app.core.security import hash_password
from app.models.tenant import Tenant
from app.models.auth import User, Role, Permission, RoleName
from app.models.product import Product
from app.models.esl import ESLDevice
from app.models.store import Store
from app.models.audit import AuditLog, AuditAction
from app.seed import ROLE_PERMISSION_MAP
from app.adapters.esl.registry import get_adapter

client = TestClient(app)
PASSWORD = "TestPass123!"


# ---------------------------------------------------------------------------
# Fixtures — staví kompletní tenant s jedním uživatelem PRO KAŽDOU z 5 rolí,
# s PŘESNĚ stejným mapováním role -> permissions jako produkční `app/seed.py`
# (import ROLE_PERMISSION_MAP místo přepisování mapy nastojno — kdyby se
# seed zmapoval jinak, testy se rozejdou s realitou, ne s kopií).
# ---------------------------------------------------------------------------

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


@pytest.fixture()
def rbac_world(db):
    """Jeden tenant + jeden aktivní uživatel pro každou z 5 rolí."""
    tenant = Tenant(name=f"RBAC Test {uuid.uuid4().hex[:6]}", slug=f"rbac-test-{uuid.uuid4().hex[:8]}")
    db.add(tenant)
    db.commit()
    db.refresh(tenant)

    roles = {name: _make_role(db, tenant.id, name) for name in RoleName}
    users = {
        name: _make_user(db, tenant.id, role, f"{name.value.lower()}.{uuid.uuid4().hex[:6]}@rbac-test.local")
        for name, role in roles.items()
    }
    return {"tenant": tenant, "roles": roles, "users": users}


@pytest.fixture()
def other_tenant_world(db):
    """Druhý, zcela nezávislý tenant s vlastním adminem — pro cross-tenant testy (A7)."""
    tenant = Tenant(name=f"RBAC Other {uuid.uuid4().hex[:6]}", slug=f"rbac-other-{uuid.uuid4().hex[:8]}")
    db.add(tenant)
    db.commit()
    db.refresh(tenant)
    role = _make_role(db, tenant.id, RoleName.TENANT_ADMIN)
    admin = _make_user(db, tenant.id, role, f"admin.{uuid.uuid4().hex[:6]}@rbac-other.local")
    return {"tenant": tenant, "admin": admin}


@pytest.fixture()
def rbac_product(db, rbac_world):
    p = Product(tenant_id=rbac_world["tenant"].id, name="RBAC Test Product", base_price=100, currency="CZK")
    db.add(p)
    db.commit()
    db.refresh(p)
    return p


@pytest.fixture()
def rbac_device(db, rbac_world):
    d = ESLDevice(tenant_id=rbac_world["tenant"].id, hardware_id=f"RBAC-DEV-{uuid.uuid4().hex[:8]}", adapter_type="simulator")
    db.add(d)
    db.commit()
    db.refresh(d)
    return d


def _login(tenant_slug: str, email: str) -> str:
    resp = client.post("/api/auth/login", json={"tenant_slug": tenant_slug, "email": email, "password": PASSWORD})
    assert resp.status_code == 200, resp.text
    return resp.json()["access_token"]


def _token(world, role_name: RoleName) -> str:
    return _login(world["tenant"].slug, world["users"][role_name].email)


def _auth(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


# ---------------------------------------------------------------------------
# A1 — Viewer (READ_ONLY) čtení. Používá `rbac_store_devices["dev_a"]`
# (store-scoped zařízení VE VLASTNÍ prodejně viewera), ne obecný `rbac_device`
# (store_id=NULL) — ten by po opravě "READ_ONLY store scope" (viz A16/A36+)
# korektně dostal 403, protože store_id=NULL už není pro READ_ONLY přístupné
# bez ohledu na permission. Tento test ověřuje základní READ přístup, ne
# store-scope hranice — ty jsou pokryté samostatně v A16/A42-A47.
# ---------------------------------------------------------------------------

def test_a1_viewer_read_access(rbac_world, rbac_product, rbac_stores, rbac_store_devices):
    h = _auth(_token(rbac_world, RoleName.READ_ONLY))
    device_id = rbac_store_devices["dev_a"].id
    assert client.get("/api/esl", headers=h).status_code == 200
    assert client.get(f"/api/esl/{device_id}", headers=h).status_code == 200
    assert client.get(f"/api/esl/{device_id}/timeline", headers=h).status_code == 200
    assert client.get("/api/products", headers=h).status_code == 200
    assert client.get(f"/api/products/{rbac_product.id}", headers=h).status_code == 200


# ---------------------------------------------------------------------------
# A2 — Viewer zápis zakázán (403)
# ---------------------------------------------------------------------------

def test_a2_viewer_write_forbidden(rbac_world, rbac_product, rbac_device):
    h = _auth(_token(rbac_world, RoleName.READ_ONLY))
    assert client.post(
        f"/api/products/{rbac_product.id}/price",
        json={"new_price": 1, "currency": "CZK", "source": "MANUAL"}, headers=h,
    ).status_code == 403
    assert client.post(
        f"/api/esl/{rbac_device.id}/assign", json={"product_id": str(rbac_product.id)}, headers=h,
    ).status_code == 403
    assert client.post(f"/api/esl/{rbac_device.id}/unassign", headers=h).status_code == 403
    assert client.post(f"/api/esl/{rbac_device.id}/update", headers=h).status_code == 403
    assert client.post(f"/api/esl/{rbac_device.id}/identify", headers=h).status_code == 403
    assert client.post(f"/api/esl/{rbac_device.id}/refresh-status", headers=h).status_code == 403
    assert client.post(f"/api/esl/{rbac_device.id}/simulate-offline", headers=h).status_code == 403


# ---------------------------------------------------------------------------
# A3 — Operator (STORE_OPERATOR): ESL_ASSIGN + ESL_UPDATE + PRODUCT_READ,
# NIC víc (viz ROLE_PERMISSION_MAP v app/seed.py) — může přiřazovat/aktualizovat
# ESL, ale NESMÍ měnit cenu, spravovat uživatele ani číst audit log.
#
# Používá `rbac_store_devices["dev_a"]` (store-scoped zařízení VE VLASTNÍ
# prodejně operátora), ne obecný `rbac_device` (store_id=NULL) — ten by po
# opravě store-scope mezery na `assign_device` (viz A36/A37 níže) korektně
# dostal 403 i s validní ESL_ASSIGN permission, protože store_id=NULL už
# není bypass. Tento test ověřuje PERMISSION matrix (má/nemá ESL_ASSIGN),
# ne store-scope object-level přístup — ten je pokrytý samostatně v A36/A37.
# ---------------------------------------------------------------------------

def test_a3_operator_matches_matrix(rbac_world, rbac_product, rbac_stores, rbac_store_devices):
    h = _auth(_token(rbac_world, RoleName.STORE_OPERATOR))
    device_id = rbac_store_devices["dev_a"].id

    assign = client.post(f"/api/esl/{device_id}/assign", json={"product_id": str(rbac_product.id)}, headers=h)
    assert assign.status_code == 200, assign.text

    assert client.post(f"/api/esl/{device_id}/update", headers=h).status_code == 200

    assert client.post(
        f"/api/products/{rbac_product.id}/price",
        json={"new_price": 50, "currency": "CZK", "source": "MANUAL"}, headers=h,
    ).status_code == 403
    assert client.get("/api/users", headers=h).status_code == 403
    assert client.get("/api/audit", headers=h).status_code == 403


# ---------------------------------------------------------------------------
# A4 — Manager (STORE_MANAGER): PRODUCT_READ + PRICE_WRITE + ESL_ASSIGN +
# ESL_UPDATE + AUDIT_READ — smí měnit cenu a číst audit log, ale NESMÍ
# vytvářet/editovat produkty (PRODUCT_WRITE) ani spravovat uživatele.
# ---------------------------------------------------------------------------

def test_a4_manager_matches_matrix(rbac_world, rbac_product, rbac_device):
    h = _auth(_token(rbac_world, RoleName.STORE_MANAGER))

    price = client.post(
        f"/api/products/{rbac_product.id}/price",
        json={"new_price": 42, "currency": "CZK", "source": "MANUAL"}, headers=h,
    )
    assert price.status_code == 200, price.text

    assert client.get("/api/audit", headers=h).status_code == 200

    assert client.post("/api/products", json={"name": "Nový produkt"}, headers=h).status_code == 403
    assert client.get("/api/users", headers=h).status_code == 403


# ---------------------------------------------------------------------------
# A5 — Admin (TENANT_ADMIN): má povolené VŠECHNY provozní akce svého tenantu.
# ---------------------------------------------------------------------------

def test_a5_admin_full_operational_access(rbac_world, rbac_product, rbac_device):
    h = _auth(_token(rbac_world, RoleName.TENANT_ADMIN))

    assert client.post("/api/products", json={"name": "Admin produkt", "base_price": 10}, headers=h).status_code == 201
    assert client.post(
        f"/api/products/{rbac_product.id}/price",
        json={"new_price": 77, "currency": "CZK", "source": "MANUAL"}, headers=h,
    ).status_code == 200
    assert client.post(f"/api/esl/{rbac_device.id}/assign", json={"product_id": str(rbac_product.id)}, headers=h).status_code == 200
    assert client.get("/api/audit", headers=h).status_code == 200
    assert client.get("/api/users", headers=h).status_code == 200


# ---------------------------------------------------------------------------
# A6 — Backend bypass protection: přímý HTTP request na akci, kterou role
# NEMÁ povolenou, MUSÍ vrátit 403 a NESMÍ nic změnit — bez ohledu na to, že
# frontend by tlačítko nezobrazil (RBAC nesmí být jen frontendová kosmetika).
# ---------------------------------------------------------------------------

def test_a6_direct_http_bypass_is_rejected_and_noop(db, rbac_world, rbac_product):
    h = _auth(_token(rbac_world, RoleName.STORE_OPERATOR))
    price_before = float(rbac_product.base_price)

    resp = client.post(
        f"/api/products/{rbac_product.id}/price",
        json={"new_price": 999, "currency": "CZK", "source": "MANUAL"}, headers=h,
    )
    assert resp.status_code == 403

    db.expire_all()
    refreshed = db.query(Product).filter(Product.id == rbac_product.id).first()
    assert float(refreshed.base_price) == price_before, "Zakázaný request nesmí nic změnit"


# ---------------------------------------------------------------------------
# A7 — Cross-tenant: admin tenantu A nesmí vidět/upravit ESL ani produkt
# tenantu B, i kdyby si UUID sestavil ručně.
# ---------------------------------------------------------------------------

def test_a7_cross_tenant_isolation(rbac_world, other_tenant_world, rbac_product, rbac_device):
    admin_a = _auth(_token(rbac_world, RoleName.TENANT_ADMIN))
    token_b = _login(other_tenant_world["tenant"].slug, other_tenant_world["admin"].email)
    h_b = _auth(token_b)

    # Admin tenantu B nevidí ESL/produkt tenantu A.
    assert client.get(f"/api/esl/{rbac_device.id}", headers=h_b).status_code == 404
    assert client.get(f"/api/products/{rbac_product.id}", headers=h_b).status_code == 404
    assert client.post(
        f"/api/products/{rbac_product.id}/price",
        json={"new_price": 1, "currency": "CZK", "source": "MANUAL"}, headers=h_b,
    ).status_code == 404
    assert client.post(f"/api/esl/{rbac_device.id}/assign", json={"product_id": str(rbac_product.id)}, headers=h_b).status_code == 404

    # A naopak, admin tenantu A nevidí uživatele tenantu B.
    users_seen_by_a = client.get("/api/users", headers=admin_a).json()
    assert other_tenant_world["admin"].email not in {u["email"] for u in users_seen_by_a}


# ---------------------------------------------------------------------------
# A8 — Neaktivní (deaktivovaný) uživatel nemá přístup, i s dosud platným tokenem.
# ---------------------------------------------------------------------------

def test_a8_inactive_user_has_no_access(db, rbac_world):
    token = _token(rbac_world, RoleName.STORE_OPERATOR)
    assert client.get("/api/esl", headers=_auth(token)).status_code == 200

    user = rbac_world["users"][RoleName.STORE_OPERATOR]
    user.is_active = False
    db.add(user)
    db.commit()

    # `get_current_user` načítá User z DB při KAŽDÉM requestu (app/core/deps.py) —
    # existující access token proto přestává fungovat OKAMŽITĚ, bez token blacklistu.
    resp = client.get("/api/esl", headers=_auth(token))
    assert resp.status_code == 401


# ---------------------------------------------------------------------------
# A9 — Povolená manuální akce dál zapisuje SPRÁVNÉHO USER actora do AuditLog.
# ---------------------------------------------------------------------------

def test_a9_audit_log_records_correct_user_actor(db, rbac_world, rbac_product):
    admin = rbac_world["users"][RoleName.TENANT_ADMIN]
    h = _auth(_login(rbac_world["tenant"].slug, admin.email))

    resp = client.post(
        f"/api/products/{rbac_product.id}/price",
        json={"new_price": 123.45, "currency": "CZK", "source": "MANUAL"}, headers=h,
    )
    assert resp.status_code == 200

    db.expire_all()
    row = (
        db.query(AuditLog)
        .filter(
            AuditLog.tenant_id == rbac_world["tenant"].id,
            AuditLog.action == AuditAction.PRICE_CHANGED,
            AuditLog.entity_id == str(rbac_product.id),
        )
        .order_by(AuditLog.timestamp.desc())
        .first()
    )
    assert row is not None
    assert row.user_id == admin.id
    assert row.user_display_name == (admin.full_name or admin.email)


# ---------------------------------------------------------------------------
# A10 — Viewer (READ_ONLY) nesmí číst audit log. READ_ONLY dřív AUDIT_READ
# omylem mělo (viz `app/seed.py::ROLE_PERMISSION_MAP` — opraveno odebráním);
# ověřuje list i detail endpoint, aby oprava pokryla oba (`audit.py` používá
# `require_permission(AUDIT_READ)` na obou beze změny).
# ---------------------------------------------------------------------------

def test_a10_viewer_audit_forbidden(db, rbac_world, rbac_product):
    admin_h = _auth(_token(rbac_world, RoleName.TENANT_ADMIN))
    price = client.post(
        f"/api/products/{rbac_product.id}/price",
        json={"new_price": 55, "currency": "CZK", "source": "MANUAL"}, headers=admin_h,
    )
    assert price.status_code == 200, price.text

    db.expire_all()
    audit_row = (
        db.query(AuditLog)
        .filter(AuditLog.tenant_id == rbac_world["tenant"].id, AuditLog.action == AuditAction.PRICE_CHANGED)
        .order_by(AuditLog.timestamp.desc())
        .first()
    )
    assert audit_row is not None, "Předpoklad testu: admin akce musí vytvořit audit záznam k ověření detailu"

    h = _auth(_token(rbac_world, RoleName.READ_ONLY))
    assert client.get("/api/audit", headers=h).status_code == 403
    assert client.get(f"/api/audit/{audit_row.id}", headers=h).status_code == 403


# ---------------------------------------------------------------------------
# Fixture — dvě prodejny ve stejném tenantu jako `rbac_world`. STORE_MANAGER,
# STORE_OPERATOR i READ_ONLY dostanou explicitní přístup jen k `store_a`
# (`store_b` zůstává "cizí/nepovolená prodejna") — pro store-scope testy na
# create (A11/A12) i pro READ store-scope (A13+ a "READ_ONLY store scope"
# opravu, viz app/core/deps.py::get_store_scope_ids/require_store_access).
# READ_ONLY je zde zahrnutý STEJNĚ jako manager/operator, protože pod novým
# modelem má identickou store-scope politiku pro čtení — jen bez zápisu.
# ---------------------------------------------------------------------------

@pytest.fixture()
def rbac_stores(db, rbac_world):
    tenant = rbac_world["tenant"]
    store_a = Store(tenant_id=tenant.id, name=f"Store A {uuid.uuid4().hex[:6]}")
    store_b = Store(tenant_id=tenant.id, name=f"Store B {uuid.uuid4().hex[:6]}")
    db.add_all([store_a, store_b])
    db.commit()
    db.refresh(store_a)
    db.refresh(store_b)

    manager = rbac_world["users"][RoleName.STORE_MANAGER]
    operator = rbac_world["users"][RoleName.STORE_OPERATOR]
    viewer = rbac_world["users"][RoleName.READ_ONLY]
    manager.stores = [store_a]
    operator.stores = [store_a]
    viewer.stores = [store_a]
    db.add(manager)
    db.add(operator)
    db.add(viewer)
    db.commit()

    return {"store_a": store_a, "store_b": store_b}


# ---------------------------------------------------------------------------
# A11 — Manager (STORE_MANAGER): `POST /api/esl` je store-scoped stejně jako
# ostatní zápisové akce. Regrese na opravenou mezeru — vynechání `store_id`
# dřív obcházelo `require_store_access` úplně (viz
# `app/api/routes/esl.py::create_device`): zařízení šlo založit s
# `store_id=NULL` bez JAKÉHOKOLIV přiřazení k prodejně.
# ---------------------------------------------------------------------------

def test_a11_manager_create_device_store_scope(rbac_world, rbac_stores):
    h = _auth(_token(rbac_world, RoleName.STORE_MANAGER))

    own_store = client.post(
        "/api/esl",
        json={"hardware_id": f"RBAC-DEV-{uuid.uuid4().hex[:8]}", "store_id": str(rbac_stores["store_a"].id)},
        headers=h,
    )
    assert own_store.status_code == 201, own_store.text

    foreign_store = client.post(
        "/api/esl",
        json={"hardware_id": f"RBAC-DEV-{uuid.uuid4().hex[:8]}", "store_id": str(rbac_stores["store_b"].id)},
        headers=h,
    )
    assert foreign_store.status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)

    no_store = client.post("/api/esl", json={"hardware_id": f"RBAC-DEV-{uuid.uuid4().hex[:8]}"}, headers=h)
    assert no_store.status_code == 403


# ---------------------------------------------------------------------------
# A12 — Operator (STORE_OPERATOR): stejná store-scope kontrola na create jako
# u Manažera (A11) — STORE_OPERATOR má `ESL_UPDATE` stejně jako STORE_MANAGER,
# takže se na `create_device` dostane stejnou cestou.
# ---------------------------------------------------------------------------

def test_a12_operator_create_device_store_scope(rbac_world, rbac_stores):
    h = _auth(_token(rbac_world, RoleName.STORE_OPERATOR))

    own_store = client.post(
        "/api/esl",
        json={"hardware_id": f"RBAC-DEV-{uuid.uuid4().hex[:8]}", "store_id": str(rbac_stores["store_a"].id)},
        headers=h,
    )
    assert own_store.status_code == 201, own_store.text

    foreign_store = client.post(
        "/api/esl",
        json={"hardware_id": f"RBAC-DEV-{uuid.uuid4().hex[:8]}", "store_id": str(rbac_stores["store_b"].id)},
        headers=h,
    )
    assert foreign_store.status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)

    no_store = client.post("/api/esl", json={"hardware_id": f"RBAC-DEV-{uuid.uuid4().hex[:8]}"}, headers=h)
    assert no_store.status_code == 403


# ---------------------------------------------------------------------------
# Fixture — 3 zařízení nad `rbac_stores`: `dev_a` (store_a), `dev_b` (store_b),
# `dev_null` (store_id=NULL). `adapter.connect()` mirroruje to, co `create_device`
# dělá v produkci (viz esl.py) — bez toho by zařízení založené přímo v DB (mimo
# HTTP create endpoint, stejně jako `rbac_device` výše) nemělo v simulátoru
# inicializovaný virtuální displej pro `GET .../simulator`.
# ---------------------------------------------------------------------------

@pytest.fixture()
def rbac_store_devices(db, rbac_stores):
    tenant_id = rbac_stores["store_a"].tenant_id
    dev_a = ESLDevice(
        tenant_id=tenant_id, hardware_id=f"RBAC-DEV-{uuid.uuid4().hex[:8]}",
        adapter_type="simulator", store_id=rbac_stores["store_a"].id,
    )
    dev_b = ESLDevice(
        tenant_id=tenant_id, hardware_id=f"RBAC-DEV-{uuid.uuid4().hex[:8]}",
        adapter_type="simulator", store_id=rbac_stores["store_b"].id,
    )
    dev_null = ESLDevice(
        tenant_id=tenant_id, hardware_id=f"RBAC-DEV-{uuid.uuid4().hex[:8]}", adapter_type="simulator",
    )
    db.add_all([dev_a, dev_b, dev_null])
    db.commit()
    for d in (dev_a, dev_b, dev_null):
        db.refresh(d)

    adapter = get_adapter("simulator")
    for d in (dev_a, dev_b, dev_null):
        adapter.connect(d.hardware_id, {"tenant_id": str(tenant_id)})

    return {"dev_a": dev_a, "dev_b": dev_b, "dev_null": dev_null}


# ---------------------------------------------------------------------------
# A13 — Manager (STORE_MANAGER): `GET /api/esl` vrací jen zařízení z prodejen,
# ke kterým má přístup. Cizí store i store_id=NULL jsou vyloučené — regrese na
# read-side store-scope mezeru (manuální QA nález: manager viděl MANAGER-STOREB-001).
# ---------------------------------------------------------------------------

def test_a13_manager_list_only_sees_assigned_store(rbac_world, rbac_stores, rbac_store_devices):
    h = _auth(_token(rbac_world, RoleName.STORE_MANAGER))
    resp = client.get("/api/esl", headers=h)
    assert resp.status_code == 200
    ids = {d["id"] for d in resp.json()["items"]}
    assert str(rbac_store_devices["dev_a"].id) in ids
    assert str(rbac_store_devices["dev_b"].id) not in ids
    assert str(rbac_store_devices["dev_null"].id) not in ids


# ---------------------------------------------------------------------------
# A14 — Operator (STORE_OPERATOR): stejné chování jako Manager (A13).
# ---------------------------------------------------------------------------

def test_a14_operator_list_only_sees_assigned_store(rbac_world, rbac_stores, rbac_store_devices):
    h = _auth(_token(rbac_world, RoleName.STORE_OPERATOR))
    resp = client.get("/api/esl", headers=h)
    assert resp.status_code == 200
    ids = {d["id"] for d in resp.json()["items"]}
    assert str(rbac_store_devices["dev_a"].id) in ids
    assert str(rbac_store_devices["dev_b"].id) not in ids
    assert str(rbac_store_devices["dev_null"].id) not in ids


# ---------------------------------------------------------------------------
# A15 — Admin (TENANT_ADMIN): beze změny vidí celý tenant — own-store,
# foreign-store i NULL-store zařízení.
# ---------------------------------------------------------------------------

def test_a15_admin_list_sees_full_tenant(rbac_world, rbac_stores, rbac_store_devices):
    h = _auth(_token(rbac_world, RoleName.TENANT_ADMIN))
    resp = client.get("/api/esl", headers=h)
    assert resp.status_code == 200
    ids = {d["id"] for d in resp.json()["items"]}
    assert str(rbac_store_devices["dev_a"].id) in ids
    assert str(rbac_store_devices["dev_b"].id) in ids
    assert str(rbac_store_devices["dev_null"].id) in ids


# ---------------------------------------------------------------------------
# A16 — Viewer (READ_ONLY): OPRAVA "READ_ONLY store scope" (manuální
# acceptance test) — READ_ONLY dřív patřil do tenant-wide bypass trojice
# `get_store_scope_ids`/`require_store_access` spolu se SUPER_ADMIN/
# TENANT_ADMIN, takže viděl ESL VŠECH prodejen tenantu bez ohledu na svůj
# organizační store assignment. Nově má READ_ONLY STEJNÝ read scope jako
# STORE_MANAGER/STORE_OPERATOR (A13/A14) — jen bez zápisových oprávnění.
# ---------------------------------------------------------------------------

def test_a16_viewer_list_scoped_to_assigned_store(rbac_world, rbac_stores, rbac_store_devices):
    h = _auth(_token(rbac_world, RoleName.READ_ONLY))
    resp = client.get("/api/esl", headers=h)
    assert resp.status_code == 200
    ids = {d["id"] for d in resp.json()["items"]}
    assert str(rbac_store_devices["dev_a"].id) in ids
    assert str(rbac_store_devices["dev_b"].id) not in ids
    assert str(rbac_store_devices["dev_null"].id) not in ids


# ---------------------------------------------------------------------------
# A17 — Manager (STORE_MANAGER) detail (`GET /api/esl/{id}`): own store -> 200,
# foreign store (stejný tenant) -> 403, NULL store -> 403 (žádná asymetrie vůči
# listu z A13 — pokud zařízení není v seznamu, nejde ho načíst ani přímo přes UUID).
# ---------------------------------------------------------------------------

def test_a17_manager_detail_store_scope(rbac_world, rbac_stores, rbac_store_devices):
    h = _auth(_token(rbac_world, RoleName.STORE_MANAGER))
    assert client.get(f"/api/esl/{rbac_store_devices['dev_a'].id}", headers=h).status_code == 200
    assert client.get(f"/api/esl/{rbac_store_devices['dev_b'].id}", headers=h).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
    assert client.get(f"/api/esl/{rbac_store_devices['dev_null'].id}", headers=h).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)


# ---------------------------------------------------------------------------
# A18 — Manager (STORE_MANAGER) timeline (`GET /api/esl/{id}/timeline`): stejná
# store-scope kontrola jako detail (A17).
# ---------------------------------------------------------------------------

def test_a18_manager_timeline_store_scope(rbac_world, rbac_stores, rbac_store_devices):
    h = _auth(_token(rbac_world, RoleName.STORE_MANAGER))
    assert client.get(f"/api/esl/{rbac_store_devices['dev_a'].id}/timeline", headers=h).status_code == 200
    assert client.get(f"/api/esl/{rbac_store_devices['dev_b'].id}/timeline", headers=h).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
    assert client.get(f"/api/esl/{rbac_store_devices['dev_null'].id}/timeline", headers=h).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)


# ---------------------------------------------------------------------------
# A19 — Manager (STORE_MANAGER) simulator view (`GET /api/esl/{id}/simulator`):
# stejná store-scope kontrola — ověřuje, že stejná data (cena/baterie/sync na
# virtuálním displeji) nejdou obejít přes alternativní read endpoint.
# ---------------------------------------------------------------------------

def test_a19_manager_simulator_view_store_scope(rbac_world, rbac_stores, rbac_store_devices):
    h = _auth(_token(rbac_world, RoleName.STORE_MANAGER))
    assert client.get(f"/api/esl/{rbac_store_devices['dev_a'].id}/simulator", headers=h).status_code == 200
    assert client.get(f"/api/esl/{rbac_store_devices['dev_b'].id}/simulator", headers=h).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
    assert client.get(f"/api/esl/{rbac_store_devices['dev_null'].id}/simulator", headers=h).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)


# ---------------------------------------------------------------------------
# A20 — Manager (STORE_MANAGER) search/lookup (`GET /api/esl/search/lookup`):
# stejná store-scope politika jako list (A13) — další alternativní read cesta
# ke stejným datům, nesmí umožnit obejít store-scope.
# ---------------------------------------------------------------------------

def test_a20_manager_search_lookup_store_scope(rbac_world, rbac_stores, rbac_store_devices):
    h = _auth(_token(rbac_world, RoleName.STORE_MANAGER))
    resp = client.get("/api/esl/search/lookup", params={"q": "RBAC-DEV-"}, headers=h)
    assert resp.status_code == 200
    ids = {d["id"] for d in resp.json()}
    assert str(rbac_store_devices["dev_a"].id) in ids
    assert str(rbac_store_devices["dev_b"].id) not in ids
    assert str(rbac_store_devices["dev_null"].id) not in ids


# ---------------------------------------------------------------------------
# A21 — Manager (STORE_MANAGER) dashboard: `GET /api/dashboard/summary` musí
# používat STEJNÝ store-scope jako `GET /api/esl` (A13) — regrese na dashboard
# store-scope leak (manuální QA nález: manažer se ~3 zařízeními viděl na
# dashboardu "6 ONLINE", protože agregace filtrovala jen tenant_id, ne store).
# ---------------------------------------------------------------------------

def test_a21_manager_dashboard_summary_store_scope(rbac_world, rbac_stores, rbac_store_devices):
    h_manager = _auth(_token(rbac_world, RoleName.STORE_MANAGER))
    h_admin = _auth(_token(rbac_world, RoleName.TENANT_ADMIN))

    manager_summary = client.get("/api/dashboard/summary", headers=h_manager)
    assert manager_summary.status_code == 200
    assert manager_summary.json()["esl_total"] == 1

    admin_summary = client.get("/api/dashboard/summary", headers=h_admin)
    assert admin_summary.status_code == 200
    assert admin_summary.json()["esl_total"] == 3


# ---------------------------------------------------------------------------
# A22 — Manager (STORE_MANAGER) `GET /api/esl/jobs/{job_id}`: job vytvořený
# napříč VÍCE prodejnami (typicky hromadná admin akce) musí manažerovi vrátit
# jen položky vlastní prodejny — regrese na read-side leak (spec bod 10 zprávy,
# "Zvláštní pozornost: GET /api/esl/jobs/{job_id}").
# ---------------------------------------------------------------------------

def test_a22_manager_job_items_store_scope(db, rbac_world, rbac_stores, rbac_store_devices):
    from app.services.esl_update_service import create_update_job

    job = create_update_job(
        db, tenant_id=rbac_stores["store_a"].tenant_id,
        device_ids=[rbac_store_devices["dev_a"].id, rbac_store_devices["dev_b"].id],
        requested_by=None, reason="MANUAL",
    )

    h_manager = _auth(_token(rbac_world, RoleName.STORE_MANAGER))
    resp = client.get(f"/api/esl/jobs/{job.id}", headers=h_manager)
    assert resp.status_code == 200
    device_ids = {item["esl_device_id"] for item in resp.json()["items"]}
    assert str(rbac_store_devices["dev_a"].id) in device_ids
    assert str(rbac_store_devices["dev_b"].id) not in device_ids

    h_admin = _auth(_token(rbac_world, RoleName.TENANT_ADMIN))
    admin_resp = client.get(f"/api/esl/jobs/{job.id}", headers=h_admin)
    assert admin_resp.status_code == 200
    admin_device_ids = {item["esl_device_id"] for item in admin_resp.json()["items"]}
    assert str(rbac_store_devices["dev_a"].id) in admin_device_ids
    assert str(rbac_store_devices["dev_b"].id) in admin_device_ids


# ---------------------------------------------------------------------------
# A23 — Manager (STORE_MANAGER) `GET /api/audit`: STORE_MANAGER má AUDIT_READ
# (viz seed.py ROLE_PERMISSION_MAP), ale musí vidět jen záznamy vlastní
# prodejny — cizí store i store_id=NULL (akce bez vazby na konkrétní prodejnu,
# např. PRODUCT_CREATED) se vylučují, stejná politika jako u ESL čtení.
# Regrese na read-side leak (spec bod 13 zprávy — "Tenant/store data nesmí
# unikat přes audit").
# ---------------------------------------------------------------------------

def test_a23_manager_audit_store_scope(db, rbac_world, rbac_stores):
    from app.services.audit_service import write_audit_log

    tenant_id = rbac_stores["store_a"].tenant_id
    row_a = write_audit_log(
        db, tenant_id=tenant_id, action=AuditAction.ESL_UPDATE_REQUESTED,
        entity_type="ESLDevice", entity_id="dev-a", store_id=rbac_stores["store_a"].id, source="MANUAL",
    )
    row_b = write_audit_log(
        db, tenant_id=tenant_id, action=AuditAction.ESL_UPDATE_REQUESTED,
        entity_type="ESLDevice", entity_id="dev-b", store_id=rbac_stores["store_b"].id, source="MANUAL",
    )
    row_null = write_audit_log(
        db, tenant_id=tenant_id, action=AuditAction.PRODUCT_CREATED,
        entity_type="Product", entity_id="prod-x", source="MANUAL",
    )

    h = _auth(_token(rbac_world, RoleName.STORE_MANAGER))
    resp = client.get("/api/audit", headers=h)
    assert resp.status_code == 200
    ids = {row["id"] for row in resp.json()}
    assert str(row_a.id) in ids
    assert str(row_b.id) not in ids
    assert str(row_null.id) not in ids

    assert client.get(f"/api/audit/{row_a.id}", headers=h).status_code == 200
    assert client.get(f"/api/audit/{row_b.id}", headers=h).status_code == 404
    assert client.get(f"/api/audit/{row_null.id}", headers=h).status_code == 404


# ---------------------------------------------------------------------------
# A24 — Duplicitní `hardware_id`: `POST /api/esl` musí vrátit kontrolovaný
# `409 Conflict`, ne nekontrolovaný `500` ze SQLAlchemy `UniqueViolation`
# (spec bod 24 zprávy — manuální QA nález).
# ---------------------------------------------------------------------------

def test_a24_duplicate_hardware_id_returns_409(rbac_world, rbac_stores):
    h = _auth(_token(rbac_world, RoleName.TENANT_ADMIN))
    hw_id = f"RBAC-DEV-{uuid.uuid4().hex[:8]}"

    first = client.post("/api/esl", json={"hardware_id": hw_id, "store_id": str(rbac_stores["store_a"].id)}, headers=h)
    assert first.status_code == 201, first.text

    second = client.post("/api/esl", json={"hardware_id": hw_id, "store_id": str(rbac_stores["store_a"].id)}, headers=h)
    assert second.status_code == 409, second.text


# ---------------------------------------------------------------------------
# Fixture — Integration s REST config obsahujícím `api_key`, + jedna
# IntegrationSync, v tenantu `rbac_world`. Pro A25/A26 (integrations
# credential exposure fix).
# ---------------------------------------------------------------------------

@pytest.fixture()
def rbac_integration(db, rbac_world):
    from datetime import datetime, timezone
    from app.models.integration import Integration, IntegrationSync, IntegrationType, SyncStatusEnum

    integration = Integration(
        tenant_id=rbac_world["tenant"].id, name="Test REST ERP", type=IntegrationType.REST,
        config={"base_url": "https://erp.example/api", "api_key": "SECRET-KEY-12345"}, is_active=True,
    )
    db.add(integration)
    db.commit()
    db.refresh(integration)

    sync = IntegrationSync(
        tenant_id=rbac_world["tenant"].id, integration_id=integration.id,
        started_at=datetime.now(timezone.utc), status=SyncStatusEnum.SUCCESS,
    )
    db.add(sync)
    db.commit()
    db.refresh(sync)
    return {"integration": integration, "sync": sync}


# ---------------------------------------------------------------------------
# A25 — Integrations credential exposure (opravný balík bod 1): GET
# /api/integrations, .../syncs a .../syncs/{sync_id} musí vyžadovat
# INTEGRATION_MANAGE — dřív jen `get_current_user`, takže Integration.config
# (u REST providerů vč. api_key) mohla přečíst JAKÁKOLIV role tenantu.
# ---------------------------------------------------------------------------

def test_a25_integrations_require_integration_manage_permission(rbac_world, rbac_integration):
    integration_id = rbac_integration["integration"].id
    sync_id = rbac_integration["sync"].id

    h_admin = _auth(_token(rbac_world, RoleName.TENANT_ADMIN))
    list_resp = client.get("/api/integrations", headers=h_admin)
    assert list_resp.status_code == 200
    matching = next(i for i in list_resp.json() if i["id"] == str(integration_id))
    # SEC-PROD-2: ani role s INTEGRATION_MANAGE secret nevidí — jen masku.
    assert matching["config"]["api_key"] == "********"
    assert "SECRET-KEY-12345" not in list_resp.text

    assert client.get(f"/api/integrations/{integration_id}/syncs", headers=h_admin).status_code == 200
    assert client.get(f"/api/integrations/{integration_id}/syncs/{sync_id}", headers=h_admin).status_code == 200

    for role in (RoleName.READ_ONLY, RoleName.STORE_OPERATOR, RoleName.STORE_MANAGER):
        h = _auth(_token(rbac_world, role))
        assert client.get("/api/integrations", headers=h).status_code == 403, role
        assert client.get(f"/api/integrations/{integration_id}/syncs", headers=h).status_code == 403, role
        assert client.get(f"/api/integrations/{integration_id}/syncs/{sync_id}", headers=h).status_code == 403, role


# ---------------------------------------------------------------------------
# A26 — Integrations cross-tenant: role s INTEGRATION_MANAGE v tenantu B
# nesmí vidět ani přečíst integraci/sync tenantu A (beze změny stávajícího
# tenant_id filtru, jen ověření souběhu s novým permission gate).
# ---------------------------------------------------------------------------

def test_a26_integrations_cross_tenant_not_accessible(other_tenant_world, rbac_integration):
    h_other_admin = _auth(_login(other_tenant_world["tenant"].slug, other_tenant_world["admin"].email))

    list_resp = client.get("/api/integrations", headers=h_other_admin)
    assert list_resp.status_code == 200
    ids = {i["id"] for i in list_resp.json()}
    assert str(rbac_integration["integration"].id) not in ids

    sync_detail = client.get(
        f"/api/integrations/{rbac_integration['integration'].id}/syncs/{rbac_integration['sync'].id}",
        headers=h_other_admin,
    )
    assert sync_detail.status_code == 404


# ---------------------------------------------------------------------------
# Fixture — kompletní location hierarchie (department -> aisle -> shelf ->
# position) duplikovaná pro store_a i store_b (z `rbac_stores`), pro
# A27-A32 (locations store isolation fix).
# ---------------------------------------------------------------------------

@pytest.fixture()
def rbac_location_hierarchy(db, rbac_stores):
    from app.models.store import Department, Aisle, Shelf, ShelfPosition

    tenant_id = rbac_stores["store_a"].tenant_id

    dept_a = Department(tenant_id=tenant_id, store_id=rbac_stores["store_a"].id, name="Dept A")
    dept_b = Department(tenant_id=tenant_id, store_id=rbac_stores["store_b"].id, name="Dept B")
    db.add_all([dept_a, dept_b])
    db.commit()
    db.refresh(dept_a)
    db.refresh(dept_b)

    aisle_a = Aisle(tenant_id=tenant_id, department_id=dept_a.id, name="Aisle A")
    aisle_b = Aisle(tenant_id=tenant_id, department_id=dept_b.id, name="Aisle B")
    db.add_all([aisle_a, aisle_b])
    db.commit()
    db.refresh(aisle_a)
    db.refresh(aisle_b)

    shelf_a = Shelf(tenant_id=tenant_id, aisle_id=aisle_a.id, name="Shelf A")
    shelf_b = Shelf(tenant_id=tenant_id, aisle_id=aisle_b.id, name="Shelf B")
    db.add_all([shelf_a, shelf_b])
    db.commit()
    db.refresh(shelf_a)
    db.refresh(shelf_b)

    pos_a = ShelfPosition(tenant_id=tenant_id, shelf_id=shelf_a.id, label="Pos A")
    pos_b = ShelfPosition(tenant_id=tenant_id, shelf_id=shelf_b.id, label="Pos B")
    db.add_all([pos_a, pos_b])
    db.commit()
    db.refresh(pos_a)
    db.refresh(pos_b)

    return {
        "dept_a": dept_a, "dept_b": dept_b,
        "aisle_a": aisle_a, "aisle_b": aisle_b,
        "shelf_a": shelf_a, "shelf_b": shelf_b,
        "pos_a": pos_a, "pos_b": pos_b,
    }


# ---------------------------------------------------------------------------
# A27/A28 — Manager/Operator (opravný balík bod 2): vlastní store -> 200,
# foreign store (stejný tenant) -> 403.
# ---------------------------------------------------------------------------

def test_a27_manager_locations_departments_store_scope(rbac_world, rbac_stores, rbac_location_hierarchy):
    h = _auth(_token(rbac_world, RoleName.STORE_MANAGER))
    own = client.get(f"/api/locations/stores/{rbac_stores['store_a'].id}/departments", headers=h)
    assert own.status_code == 200
    assert str(rbac_location_hierarchy["dept_a"].id) in {d["id"] for d in own.json()}

    assert client.get(f"/api/locations/stores/{rbac_stores['store_b'].id}/departments", headers=h).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)


def test_a28_operator_locations_departments_store_scope(rbac_world, rbac_stores, rbac_location_hierarchy):
    h = _auth(_token(rbac_world, RoleName.STORE_OPERATOR))
    assert client.get(f"/api/locations/stores/{rbac_stores['store_a'].id}/departments", headers=h).status_code == 200
    assert client.get(f"/api/locations/stores/{rbac_stores['store_b'].id}/departments", headers=h).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)


# ---------------------------------------------------------------------------
# A29 — TENANT_ADMIN: tenant-wide, vidí i "foreign" store v rámci VLASTNÍHO
# tenantu (store_b patří stejnému tenantu, jen jinému uživateli/manažerovi).
# ---------------------------------------------------------------------------

def test_a29_tenant_admin_locations_departments_full_tenant(rbac_world, rbac_stores, rbac_location_hierarchy):
    h = _auth(_token(rbac_world, RoleName.TENANT_ADMIN))
    assert client.get(f"/api/locations/stores/{rbac_stores['store_a'].id}/departments", headers=h).status_code == 200
    assert client.get(f"/api/locations/stores/{rbac_stores['store_b'].id}/departments", headers=h).status_code == 200


# ---------------------------------------------------------------------------
# A30 — READ_ONLY: OPRAVA "READ_ONLY store scope" — stejný store scope jako
# STORE_MANAGER/STORE_OPERATOR (A27/A28), ne tenant-wide (`require_store_access`
# už READ_ONLY nebypassuje, viz app/core/deps.py).
# ---------------------------------------------------------------------------

def test_a30_read_only_locations_departments_store_scope(rbac_world, rbac_stores, rbac_location_hierarchy):
    h = _auth(_token(rbac_world, RoleName.READ_ONLY))
    assert client.get(f"/api/locations/stores/{rbac_stores['store_a'].id}/departments", headers=h).status_code == 200
    assert client.get(f"/api/locations/stores/{rbac_stores['store_b'].id}/departments", headers=h).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)


# ---------------------------------------------------------------------------
# A31 — Nested hierarchy nesmí store-scope obejít: manager scoped jen na
# store_a musí dostat 403 i na aisles/shelves/positions endpointech pod
# store_b, ne jen na nejvyšší departments úrovni.
# ---------------------------------------------------------------------------

def test_a31_locations_nested_hierarchy_cannot_bypass_store_scope(rbac_world, rbac_location_hierarchy):
    h = _auth(_token(rbac_world, RoleName.STORE_MANAGER))
    loc = rbac_location_hierarchy

    assert client.get(f"/api/locations/departments/{loc['dept_a'].id}/aisles", headers=h).status_code == 200
    assert client.get(f"/api/locations/departments/{loc['dept_b'].id}/aisles", headers=h).json() == []  # 8A-2B-12A: rodič mimo rozsah = prázdný seznam jako u neexistujícího (dřív 403)

    assert client.get(f"/api/locations/aisles/{loc['aisle_a'].id}/shelves", headers=h).status_code == 200
    assert client.get(f"/api/locations/aisles/{loc['aisle_b'].id}/shelves", headers=h).json() == []  # 8A-2B-12A: rodič mimo rozsah = prázdný seznam jako u neexistujícího (dřív 403)

    assert client.get(f"/api/locations/shelves/{loc['shelf_a'].id}/positions", headers=h).status_code == 200
    assert client.get(f"/api/locations/shelves/{loc['shelf_b'].id}/positions", headers=h).json() == []  # 8A-2B-12A: rodič mimo rozsah = prázdný seznam jako u neexistujícího (dřív 403)


# ---------------------------------------------------------------------------
# A32 — Cross-tenant: department_id z jiného tenantu nesmí nic vrátit ani
# leaknout existenci (prázdný seznam, beze změny dosavadního `tenant_id`
# filtru — žádný nový mechanismus jen pro tento test).
# ---------------------------------------------------------------------------

def test_a32_locations_cross_tenant_returns_empty(other_tenant_world, rbac_location_hierarchy):
    h_other_admin = _auth(_login(other_tenant_world["tenant"].slug, other_tenant_world["admin"].email))
    resp = client.get(f"/api/locations/departments/{rbac_location_hierarchy['dept_a'].id}/aisles", headers=h_other_admin)
    assert resp.status_code == 200
    assert resp.json() == []


# ---------------------------------------------------------------------------
# A33/A34 — GET /api/stores/{store_id} (opravný balík bod 3): direct-ID
# bypass regrese — list už byl store-scoped, detail dřív ne.
# ---------------------------------------------------------------------------

def test_a33_manager_store_detail_scope(rbac_world, rbac_stores):
    h = _auth(_token(rbac_world, RoleName.STORE_MANAGER))
    assert client.get(f"/api/stores/{rbac_stores['store_a'].id}", headers=h).status_code == 200
    assert client.get(f"/api/stores/{rbac_stores['store_b'].id}", headers=h).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)


def test_a34_operator_store_detail_scope(rbac_world, rbac_stores):
    h = _auth(_token(rbac_world, RoleName.STORE_OPERATOR))
    assert client.get(f"/api/stores/{rbac_stores['store_a'].id}", headers=h).status_code == 200
    assert client.get(f"/api/stores/{rbac_stores['store_b'].id}", headers=h).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)


def test_a35_tenant_admin_store_detail_full_tenant(rbac_world, rbac_stores):
    h = _auth(_token(rbac_world, RoleName.TENANT_ADMIN))
    assert client.get(f"/api/stores/{rbac_stores['store_a'].id}", headers=h).status_code == 200
    assert client.get(f"/api/stores/{rbac_stores['store_b'].id}", headers=h).status_code == 200


# ---------------------------------------------------------------------------
# A42 — READ_ONLY: OPRAVA "READ_ONLY store scope" — GET /api/stores/{id} je
# store-scoped stejně jako pro STORE_MANAGER/STORE_OPERATOR (A33/A34), ne
# tenant-wide jako dřív (viz require_store_access, app/core/deps.py).
# ---------------------------------------------------------------------------

def test_a42_read_only_store_detail_scope(rbac_world, rbac_stores):
    h = _auth(_token(rbac_world, RoleName.READ_ONLY))
    assert client.get(f"/api/stores/{rbac_stores['store_a'].id}", headers=h).status_code == 200
    assert client.get(f"/api/stores/{rbac_stores['store_b'].id}", headers=h).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)


# ---------------------------------------------------------------------------
# A36/A37 — Manager/Operator: POST /api/esl/{id}/assign store-scoped stejně
# jako ostatní zápisové akce (oprava mezery — /esl/assign device picker):
# NULL-store zařízení dřív šlo přiřadit BEZ jakékoliv store-scope kontroly,
# protože `if d.store_id is not None: require_store_access(...)` se pro
# store_id=NULL vůbec nespustilo (viz app/api/routes/esl.py::assign_device).
# ---------------------------------------------------------------------------

def test_a36_manager_assign_store_scope(rbac_world, rbac_stores, rbac_store_devices, rbac_product):
    h = _auth(_token(rbac_world, RoleName.STORE_MANAGER))
    product_id = str(rbac_product.id)

    own = client.post(f"/api/esl/{rbac_store_devices['dev_a'].id}/assign", json={"product_id": product_id}, headers=h)
    assert own.status_code == 200, own.text

    foreign = client.post(f"/api/esl/{rbac_store_devices['dev_b'].id}/assign", json={"product_id": product_id}, headers=h)
    assert foreign.status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)

    no_store = client.post(f"/api/esl/{rbac_store_devices['dev_null'].id}/assign", json={"product_id": product_id}, headers=h)
    assert no_store.status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)


def test_a37_operator_assign_store_scope(rbac_world, rbac_stores, rbac_store_devices, rbac_product):
    h = _auth(_token(rbac_world, RoleName.STORE_OPERATOR))
    product_id = str(rbac_product.id)

    own = client.post(f"/api/esl/{rbac_store_devices['dev_a'].id}/assign", json={"product_id": product_id}, headers=h)
    assert own.status_code == 200, own.text

    foreign = client.post(f"/api/esl/{rbac_store_devices['dev_b'].id}/assign", json={"product_id": product_id}, headers=h)
    assert foreign.status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)

    no_store = client.post(f"/api/esl/{rbac_store_devices['dev_null'].id}/assign", json={"product_id": product_id}, headers=h)
    assert no_store.status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)


# ---------------------------------------------------------------------------
# A38 — TENANT_ADMIN: beze změny tenant-wide (own-store, foreign-store i
# NULL-store zařízení stejného tenantu lze přiřadit).
# ---------------------------------------------------------------------------

def test_a38_tenant_admin_assign_full_tenant(rbac_world, rbac_stores, rbac_store_devices, rbac_product):
    h = _auth(_token(rbac_world, RoleName.TENANT_ADMIN))
    product_id = str(rbac_product.id)
    for key in ("dev_a", "dev_b", "dev_null"):
        resp = client.post(f"/api/esl/{rbac_store_devices[key].id}/assign", json={"product_id": product_id}, headers=h)
        assert resp.status_code == 200, (key, resp.text)


# ---------------------------------------------------------------------------
# A39 — READ_ONLY: nemá ESL_ASSIGN, zamítnuto beze změny.
# ---------------------------------------------------------------------------

def test_a39_read_only_assign_forbidden(rbac_world, rbac_stores, rbac_store_devices, rbac_product):
    h = _auth(_token(rbac_world, RoleName.READ_ONLY))
    resp = client.post(
        f"/api/esl/{rbac_store_devices['dev_a'].id}/assign", json={"product_id": str(rbac_product.id)}, headers=h,
    )
    assert resp.status_code == 403


# ---------------------------------------------------------------------------
# A40 — Cross-tenant: zařízení jiného tenantu nelze přiřadit vůbec (existující
# tenant_id filtr, ověření souběhu s opravenou store-scope kontrolou výše).
# ---------------------------------------------------------------------------

def test_a40_assign_cross_tenant_device_not_found(other_tenant_world, rbac_store_devices, rbac_product):
    h_other_admin = _auth(_login(other_tenant_world["tenant"].slug, other_tenant_world["admin"].email))
    resp = client.post(
        f"/api/esl/{rbac_store_devices['dev_a'].id}/assign",
        json={"product_id": str(rbac_product.id)}, headers=h_other_admin,
    )
    assert resp.status_code == 404


# ---------------------------------------------------------------------------
# A41 — shelf_position_id musí patřit do STEJNÉ prodejny jako zařízení —
# cizí-store pozice (i v rámci stejného tenantu) nesmí obejít store isolation
# skrz shelf_position_id (assign_device dřív shelf_position_id vůbec
# nevalidoval, jen naparsoval UUID a rovnou zapsal).
# ---------------------------------------------------------------------------

def test_a41_assign_rejects_shelf_position_from_foreign_store(
    rbac_world, rbac_stores, rbac_store_devices, rbac_product, rbac_location_hierarchy,
):
    h = _auth(_token(rbac_world, RoleName.STORE_MANAGER))
    product_id = str(rbac_product.id)

    ok = client.post(
        f"/api/esl/{rbac_store_devices['dev_a'].id}/assign",
        json={"product_id": product_id, "shelf_position_id": str(rbac_location_hierarchy["pos_a"].id)},
        headers=h,
    )
    assert ok.status_code == 200, ok.text

    mismatched = client.post(
        f"/api/esl/{rbac_store_devices['dev_a'].id}/assign",
        json={"product_id": product_id, "shelf_position_id": str(rbac_location_hierarchy["pos_b"].id)},
        headers=h,
    )
    assert mismatched.status_code == 400


# ---------------------------------------------------------------------------
# A43 — READ_ONLY se DVĚMA přiřazenými prodejnami vidí ESL obou, ne jen jedné
# ani ne celý tenant. `rbac_stores` fixture READ_ONLY defaultně přiřadí jen
# store_a — zde se explicitně rozšíří i o store_b.
# ---------------------------------------------------------------------------

def test_a43_read_only_two_stores_sees_both(db, rbac_world, rbac_stores, rbac_store_devices):
    viewer = rbac_world["users"][RoleName.READ_ONLY]
    viewer.stores = [rbac_stores["store_a"], rbac_stores["store_b"]]
    db.add(viewer)
    db.commit()

    h = _auth(_token(rbac_world, RoleName.READ_ONLY))
    resp = client.get("/api/esl", headers=h)
    assert resp.status_code == 200
    ids = {d["id"] for d in resp.json()["items"]}
    assert str(rbac_store_devices["dev_a"].id) in ids
    assert str(rbac_store_devices["dev_b"].id) in ids
    assert str(rbac_store_devices["dev_null"].id) not in ids


# ---------------------------------------------------------------------------
# A44 — READ_ONLY BEZ jakékoliv přiřazené prodejny nesmí získat tenant-wide
# store data — výsledkem je prázdný store scope (stejná politika jako
# STORE_MANAGER/STORE_OPERATOR bez store_ids), ne bypass. `rbac_stores`
# fixture READ_ONLY defaultně přiřadí store_a — zde se explicitně vyprázdní.
# ---------------------------------------------------------------------------

def test_a44_read_only_no_store_sees_nothing(db, rbac_world, rbac_stores, rbac_store_devices):
    viewer = rbac_world["users"][RoleName.READ_ONLY]
    viewer.stores = []
    db.add(viewer)
    db.commit()

    h = _auth(_token(rbac_world, RoleName.READ_ONLY))
    resp = client.get("/api/esl", headers=h)
    assert resp.status_code == 200
    assert resp.json()["items"] == [] and resp.json()["total"] == 0


# ---------------------------------------------------------------------------
# A45 — READ_ONLY nesmí přes /api/esl/search/lookup najít ESL cizí prodejny
# (stejná store-scope politika jako list, viz A20 pro manažera).
# ---------------------------------------------------------------------------

def test_a45_read_only_search_lookup_store_scope(rbac_world, rbac_stores, rbac_store_devices):
    h = _auth(_token(rbac_world, RoleName.READ_ONLY))
    resp = client.get(f"/api/esl/search/lookup?q={rbac_store_devices['dev_b'].hardware_id}", headers=h)
    assert resp.status_code == 200
    assert resp.json() == []


# ---------------------------------------------------------------------------
# A46 — READ_ONLY nesmí otevřít detail ani timeline ESL cizí prodejny (stejná
# store-scope politika jako A17/A18 pro manažera) — vlastní store funguje.
# ---------------------------------------------------------------------------

def test_a46_read_only_detail_and_timeline_store_scope(rbac_world, rbac_stores, rbac_store_devices):
    h = _auth(_token(rbac_world, RoleName.READ_ONLY))
    assert client.get(f"/api/esl/{rbac_store_devices['dev_a'].id}", headers=h).status_code == 200
    assert client.get(f"/api/esl/{rbac_store_devices['dev_b'].id}", headers=h).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
    assert client.get(f"/api/esl/{rbac_store_devices['dev_null'].id}", headers=h).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)

    assert client.get(f"/api/esl/{rbac_store_devices['dev_a'].id}/timeline", headers=h).status_code == 200
    assert client.get(f"/api/esl/{rbac_store_devices['dev_b'].id}/timeline", headers=h).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)


# ---------------------------------------------------------------------------
# A47 — Dashboard summary pro READ_ONLY agreguje jen jeho vlastní prodejnu, ne
# cizí stores (stejná politika jako A21 pro manažera).
# ---------------------------------------------------------------------------

def test_a47_read_only_dashboard_summary_store_scope(rbac_world, rbac_stores, rbac_store_devices):
    h_viewer = _auth(_token(rbac_world, RoleName.READ_ONLY))
    h_admin = _auth(_token(rbac_world, RoleName.TENANT_ADMIN))

    viewer_summary = client.get("/api/dashboard/summary", headers=h_viewer).json()
    admin_summary = client.get("/api/dashboard/summary", headers=h_admin).json()

    # store_a má právě dev_a (ONLINE), store_b má dev_b, dev_null je bez store —
    # READ_ONLY (jen store_a) proto musí vidět MÉNĚ zařízení než tenant-wide admin.
    assert viewer_summary["esl_total"] == 1
    assert admin_summary["esl_total"] == 3
