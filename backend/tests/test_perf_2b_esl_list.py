"""
PERF-2B: stránkovaný GET /api/esl — kontrakt, filtry před stránkováním, deterministické řazení,
souhrn produktu bez N+1, RBAC store-scope pro všech 5 rolí, tenant izolace, lookup.
Skutečné HTTP chování přes TestClient nad testovací Postgres DB (stejně jako test_rbac_permissions).
"""
import uuid

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import event

from app.core.security import hash_password
from app.db.session import engine
from app.main import app
from app.models.auth import Permission, Role, RoleName, User
from app.models.esl import ESLDevice, ESLStatus, SyncStatus
from app.models.product import Product
from app.models.store import Store
from app.models.tenant import Tenant
from app.seed import ROLE_PERMISSION_MAP

client = TestClient(app)
PASSWORD = "TestPass123!"


def _perm(db, code):
    perm = db.query(Permission).filter(Permission.code == code).first()
    if not perm:
        perm = Permission(code=code)
        db.add(perm)
        db.commit()
    return perm


def _tenant(db, prefix):
    t = Tenant(name=f"{prefix} {uuid.uuid4().hex[:6]}", slug=f"{prefix.lower()}-{uuid.uuid4().hex[:8]}")
    db.add(t)
    db.commit()
    return t


def _user(db, tenant, role_name: RoleName, stores=()):
    role = Role(tenant_id=tenant.id, name=role_name.value)
    role.permissions = [_perm(db, c) for c in ROLE_PERMISSION_MAP[role_name]]
    db.add(role)
    db.commit()
    user = User(tenant_id=tenant.id, email=f"{role_name.value.lower()}.{uuid.uuid4().hex[:6]}@perf2b.local",
                hashed_password=hash_password(PASSWORD), full_name=role_name.value, role_id=role.id, is_active=True)
    user.stores = list(stores)
    db.add(user)
    db.commit()
    return user


def _headers(tenant, user):
    r = client.post("/api/auth/login", json={"tenant_slug": tenant.slug, "email": user.email, "password": PASSWORD})
    assert r.status_code == 200, r.text
    return {"Authorization": f"Bearer {r.json()['access_token']}"}


def _device(db, tenant, hw, *, store=None, product=None, status=ESLStatus.ONLINE, sync=SyncStatus.IN_SYNC, battery=80):
    d = ESLDevice(tenant_id=tenant.id, hardware_id=hw, adapter_type="simulator", store_id=store.id if store else None,
                  assigned_product_id=product.id if product else None, status=status, sync_status=sync,
                  battery_percentage=battery)
    db.add(d)
    db.commit()
    return d


@pytest.fixture()
def world(db):
    """Tenant A: prodejny S1 (7 ESL) a S2 (3 ESL) + 1 ESL bez prodejny; tenant B se svým ESL."""
    tag = uuid.uuid4().hex[:6].upper()
    a = _tenant(db, "PERF2B-A")
    b = _tenant(db, "PERF2B-B")
    s1 = Store(tenant_id=a.id, name="S1")
    s2 = Store(tenant_id=a.id, name="S2")
    sb = Store(tenant_id=b.id, name="SB")
    db.add_all([s1, s2, sb])
    db.commit()
    pa = Product(tenant_id=a.id, name=f"Mléko {tag}", ean=f"859{uuid.uuid4().int % 10**10:010d}", base_price=20, currency="CZK")
    pb = Product(tenant_id=b.id, name=f"Cizí sýr {tag}", ean=f"858{uuid.uuid4().int % 10**10:010d}", base_price=50, currency="CZK")
    db.add_all([pa, pb])
    db.commit()
    s1_devices = [
        _device(db, a, f"P2B-{tag}-S1-{i:02d}", store=s1, product=pa if i % 2 == 0 else None,
                status=ESLStatus.OFFLINE if i == 3 else ESLStatus.ONLINE,
                sync=SyncStatus.OUT_OF_SYNC if i in (1, 5) else SyncStatus.IN_SYNC)
        for i in range(7)
    ]
    s2_devices = [_device(db, a, f"P2B-{tag}-S2-{i:02d}", store=s2, product=pa) for i in range(3)]
    storeless = _device(db, a, f"P2B-{tag}-NOSTORE", product=None)
    b_device = _device(db, b, f"P2B-{tag}-B-01", store=sb, product=pb)
    users = {name: _user(db, a, name, stores=[s1] if name not in (RoleName.SUPER_ADMIN, RoleName.TENANT_ADMIN) else [])
             for name in RoleName}
    b_admin = _user(db, b, RoleName.TENANT_ADMIN)
    return {"tag": tag, "a": a, "b": b, "s1": s1, "s2": s2, "pa": pa, "pb": pb, "s1_devices": s1_devices,
            "s2_devices": s2_devices, "storeless": storeless, "b_device": b_device, "users": users, "b_admin": b_admin}


def _get(headers, **params):
    r = client.get("/api/esl", params=params, headers=headers)
    assert r.status_code == 200, r.text
    return r.json()


def _ids(page) -> set[str]:
    return {d["id"] for d in page["items"]}


# ============================================================================ kontrakt + stránkování

def test_page_contract_metadata_and_deterministic_walk(world):
    h = _headers(world["a"], world["users"][RoleName.TENANT_ADMIN])
    tag = world["tag"]
    first = _get(h, q=tag, limit=3)
    assert set(first) == {"items", "total", "limit", "offset"}
    assert first["total"] == 11 and first["limit"] == 3 and first["offset"] == 0 and len(first["items"]) == 3
    seen, order = set(), []
    for offset in range(0, 11, 3):
        page = _get(h, q=tag, limit=3, offset=offset)
        assert page["total"] == 11
        for item in page["items"]:
            assert item["id"] not in seen  # žádné duplicity napříč stránkami
            seen.add(item["id"])
            order.append(item["hardware_id"])
    assert len(seen) == 11
    assert order == sorted(order)  # výchozí řazení hardware_id ASC
    beyond = _get(h, q=tag, limit=3, offset=50)
    assert beyond["items"] == [] and beyond["total"] == 11


def test_default_and_max_page_size_and_invalid_params(world):
    h = _headers(world["a"], world["users"][RoleName.TENANT_ADMIN])
    assert _get(h)["limit"] == 50
    assert _get(h, limit=200)["limit"] == 200
    for params in ({"limit": 0}, {"limit": 201}, {"offset": -1}, {"limit": "x"}, {"sort": "tenant_id"},
                   {"sort": "hardware_id;DROP TABLE esl_devices"}, {"status_filter": "BOGUS"},
                   {"sync_status": "NOPE"}, {"hardware_id": ""}):
        assert client.get("/api/esl", params=params, headers=h).status_code == 422, params


def test_duplicate_sort_values_are_stable_via_id_tiebreak(world):
    h = _headers(world["a"], world["users"][RoleName.TENANT_ADMIN])
    walk = []
    for offset in range(0, 11, 2):
        walk += [d["id"] for d in _get(h, q=world["tag"], sort="status", limit=2, offset=offset)["items"]]
    assert len(walk) == len(set(walk)) == 11
    desc = [d["id"] for d in _get(h, q=world["tag"], sort="-status", limit=50)["items"]]
    assert len(desc) == 11


def test_insert_between_requests_does_not_duplicate(world, db):
    h = _headers(world["a"], world["users"][RoleName.TENANT_ADMIN])
    page1 = _get(h, q=world["tag"], limit=5)
    _device(db, world["a"], f"P2B-{world['tag']}-S1-ZZ", store=world["s1"])  # na konec řazení
    page2 = _get(h, q=world["tag"], limit=5, offset=5)
    assert not (_ids(page1) & _ids(page2))
    assert page2["total"] == 12


# ============================================================================ filtry před stránkováním

def test_filters_apply_before_pagination_and_to_total(world):
    h = _headers(world["a"], world["users"][RoleName.TENANT_ADMIN])
    tag = world["tag"]
    assert _get(h, q=tag, store_id=str(world["s2"].id), limit=1)["total"] == 3
    assert _get(h, q=tag, status_filter="OFFLINE", limit=1)["total"] == 1
    assert _get(h, q=tag, sync_status="OUT_OF_SYNC", limit=1)["total"] == 2
    assert _get(h, q=tag, assigned="false", limit=1)["total"] == 4  # S1 liché (3) + bez prodejny
    assert _get(h, q=tag, assigned="true", limit=1)["total"] == 7
    assert _get(h, product_id=str(world["pa"].id), limit=1)["total"] == 7
    exact = _get(h, hardware_id=world["s2_devices"][1].hardware_id)
    assert exact["total"] == 1 and exact["items"][0]["id"] == str(world["s2_devices"][1].id)
    assert _get(h, hardware_id=world["s2_devices"][1].hardware_id.lower())["total"] == 0  # přesná shoda
    combo = _get(h, q=tag, store_id=str(world["s1"].id), assigned="true", sync_status="IN_SYNC", limit=2)
    assert combo["total"] == 4 and len(combo["items"]) == 2  # S1 sudé (0,2,4,6), žádné z nich OUT_OF_SYNC
    assert _get(h, q=world["pa"].name, limit=1)["total"] == 7  # hledání i podle názvu produktu
    # LIKE wildcard znaky se escapují — "%" nesmí najít všechno
    assert _get(h, q="%", limit=1)["total"] == 0
    assert client.get("/api/esl", params={"q": "100%_\\"}, headers=h).status_code == 200


# ============================================================================ souhrn produktu bez N+1

def test_product_summary_embedded_without_n_plus_one(world):
    h = _headers(world["a"], world["users"][RoleName.TENANT_ADMIN])
    counts = []

    def count(*_a):
        counts[-1] += 1

    event.listen(engine, "before_cursor_execute", count)
    try:
        for limit in (2, 11):
            counts.append(0)
            page = _get(h, q=world["tag"], limit=limit)
    finally:
        event.remove(engine, "before_cursor_execute", count)
    assert counts[0] == counts[1]  # počet SQL nezávisí na velikosti stránky
    by_hw = {d["hardware_id"]: d for d in page["items"]}
    assigned = by_hw[world["s2_devices"][0].hardware_id]
    assert assigned["product_name"] == world["pa"].name and assigned["product_ean"] == world["pa"].ean
    free = by_hw[world["storeless"].hardware_id]
    assert free["product_name"] is None and free["assigned_product_id"] is None


def test_product_join_never_crosses_tenant(world, db):
    """Nekonzistentní data (ESL tenantu A odkazuje na produkt tenantu B): název se NEPŘIPOJÍ."""
    bad = _device(db, world["a"], f"P2B-{world['tag']}-S1-XT", store=world["s1"], product=world["pb"])
    h = _headers(world["a"], world["users"][RoleName.TENANT_ADMIN])
    item = _get(h, hardware_id=bad.hardware_id)["items"][0]
    assert item["product_name"] is None and item["product_ean"] is None
    assert _get(h, q=world["pb"].name)["total"] == 0
    looked = client.get("/api/esl/search/lookup", params={"q": bad.hardware_id}, headers=h).json()
    assert looked[0]["product_name"] is None


def test_lookup_includes_product_summary(world):
    h = _headers(world["a"], world["users"][RoleName.TENANT_ADMIN])
    hw = world["s2_devices"][0].hardware_id
    found = client.get("/api/esl/search/lookup", params={"q": hw}, headers=h).json()
    assert found[0]["hardware_id"] == hw and found[0]["product_name"] == world["pa"].name


# ============================================================================ RBAC / store scope

@pytest.mark.parametrize("role", [RoleName.SUPER_ADMIN, RoleName.TENANT_ADMIN])
def test_tenant_wide_roles_see_all_tenant_devices(world, role):
    h = _headers(world["a"], world["users"][role])
    page = _get(h, q=world["tag"], limit=200)
    assert page["total"] == 11
    assert str(world["storeless"].id) in _ids(page)
    assert str(world["b_device"].id) not in _ids(page)


@pytest.mark.parametrize("role", [RoleName.STORE_MANAGER, RoleName.STORE_OPERATOR, RoleName.READ_ONLY])
def test_store_scoped_roles_page_count_filters_and_search(world, role):
    h = _headers(world["a"], world["users"][role])
    tag = world["tag"]
    page = _get(h, q=tag, limit=200)
    assert page["total"] == 7 and _ids(page) == {str(d.id) for d in world["s1_devices"]}
    assert _get(h, q=tag, limit=2)["total"] == 7  # total počítá jen viditelná zařízení
    assert _get(h, store_id=str(world["s2"].id))["total"] == 0  # cizí prodejna nic neodhalí
    assert _get(h, hardware_id=world["s2_devices"][0].hardware_id)["total"] == 0
    assert _get(h, hardware_id=world["storeless"].hardware_id)["total"] == 0
    assert _get(h, q=f"{tag}-S2", limit=200)["total"] == 0
    assert _get(h, product_id=str(world["pa"].id), limit=200)["total"] == 4  # jen S1 sudé
    lookup = client.get("/api/esl/search/lookup", params={"q": world["s2_devices"][0].hardware_id}, headers=h)
    assert lookup.status_code == 200 and lookup.json() == []


def test_existing_mutation_permissions_unchanged(world):
    readonly = _headers(world["a"], world["users"][RoleName.READ_ONLY])
    device = world["s1_devices"][0]
    assert client.post(f"/api/esl/{device.id}/update", headers=readonly).status_code == 403
    manager = _headers(world["a"], world["users"][RoleName.STORE_MANAGER])
    assert client.post(f"/api/esl/{world['s2_devices'][0].id}/identify", headers=manager).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)


# ============================================================================ tenant izolace

def test_tenant_isolation_pagination_search_and_count(world):
    h = _headers(world["a"], world["users"][RoleName.TENANT_ADMIN])
    b_hw = world["b_device"].hardware_id
    assert _get(h, hardware_id=b_hw)["total"] == 0
    assert _get(h, q=b_hw)["total"] == 0
    assert _get(h, product_id=str(world["pb"].id))["total"] == 0
    assert _get(h, store_id=str(world["b_device"].store_id))["total"] == 0
    assert client.get("/api/esl/search/lookup", params={"q": b_hw}, headers=h).json() == []
    hb = _headers(world["b"], world["b_admin"])
    b_page = _get(hb, q=world["tag"], limit=200)
    assert _ids(b_page) == {str(world["b_device"].id)} and b_page["total"] == 1
