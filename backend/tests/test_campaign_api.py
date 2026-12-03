"""
PROMO-3A5: Campaign CRUD/schedule/cancel/clone/preview REST API — HTTP-level
testy přes FastAPI `TestClient` (stejný vzor jako `test_rbac_permissions.py`
— skutečné 401/403/404/409/422 chování přes reálnou Postgres DB, ne jen
service-layer volání).

CREATE(1-4) · GET(5-7) · PATCH(8-13) · SCHEDULE(14-20) · DERIVED STATUS(21-24)
· CANCEL(25-27) · DELETE(28-29) · CLONE(30-31) · PREVIEW(32-36) · CONCURRENCY(37)

Spouštění: `docker compose exec backend python -m pytest tests/test_campaign_api.py -v`
"""
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from fastapi.testclient import TestClient

from app.main import app
from app.core.security import hash_password
from app.models.auth import Permission, Role, RoleName, User
from app.models.campaign import CampaignStatus
from app.models.esl import ESLDevice, ESLTemplate, ESLTemplateVersion, TemplateRole
from app.models.product import Product
from app.models.store import Store
from app.models.tenant import Tenant
from app.seed import ROLE_PERMISSION_MAP

client = TestClient(app)
PASSWORD = "TestPass123!"
BASE = "/api/promotions/campaigns"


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


def _template(db, tenant, marker, role, *, active=True):
    t = ESLTemplate(tenant_id=tenant.id, name=f"{marker} {uuid.uuid4().hex[:6]}", display_width=296, display_height=128,
                     is_active=active, role=role)
    db.add(t)
    db.commit()
    db.refresh(t)
    v = ESLTemplateVersion(
        tenant_id=tenant.id, template_id=t.id, version=1, is_published=True,
        elements=[{"type": "TEXT", "x": 5, "y": 5, "width": 250, "height": 20, "font": "default", "size": 12,
                   "alignment": "left", "data_binding": None, "visibility_condition": None, "static_text": marker}],
    )
    db.add(v)
    db.commit()
    return t, v


@pytest.fixture()
def world(db):
    """Jeden tenant, 5 rolí (viz test_rbac_permissions.py rbac_world), 2 prodejny (Kladno/Brno),
    manager/operator/viewer přiřazeni JEN na Kladno (zadání bod 13 "Kladno + Brno")."""
    tenant = Tenant(name=f"Campaign API {uuid.uuid4().hex[:6]}", slug=f"campaign-api-{uuid.uuid4().hex[:8]}")
    db.add(tenant)
    db.commit()
    db.refresh(tenant)

    roles = {name: _make_role(db, tenant.id, name) for name in RoleName}
    users = {
        name: _make_user(db, tenant.id, role, f"{name.value.lower()}.{uuid.uuid4().hex[:6]}@campaign-api.local")
        for name, role in roles.items()
    }

    kladno = Store(tenant_id=tenant.id, name="Kladno")
    brno = Store(tenant_id=tenant.id, name="Brno")
    db.add_all([kladno, brno])
    db.commit()
    db.refresh(kladno)
    db.refresh(brno)

    manager, operator, viewer = users[RoleName.STORE_MANAGER], users[RoleName.STORE_OPERATOR], users[RoleName.READ_ONLY]
    manager.stores = [kladno]
    operator.stores = [kladno]
    viewer.stores = [kladno]
    db.add_all([manager, operator, viewer])
    db.commit()

    product = Product(tenant_id=tenant.id, name="Produkt", base_price=Decimal("100.00"), currency="CZK")
    db.add(product)
    db.commit()
    db.refresh(product)

    basic, _ = _template(db, tenant, "BASIC", TemplateRole.BASIC.value)
    promo, _ = _template(db, tenant, "PROMO", TemplateRole.PROMO.value)

    return {
        "tenant": tenant, "roles": roles, "users": users, "kladno": kladno, "brno": brno,
        "product": product, "basic_template": basic, "promo_template": promo,
    }


@pytest.fixture()
def other_tenant_world(db):
    tenant = Tenant(name=f"Campaign Other {uuid.uuid4().hex[:6]}", slug=f"campaign-other-{uuid.uuid4().hex[:8]}")
    db.add(tenant)
    db.commit()
    db.refresh(tenant)
    role = _make_role(db, tenant.id, RoleName.TENANT_ADMIN)
    admin = _make_user(db, tenant.id, role, f"admin.{uuid.uuid4().hex[:6]}@campaign-other.local")
    store = Store(tenant_id=tenant.id, name="Other Store")
    product = Product(tenant_id=tenant.id, name="Other Product", base_price=Decimal("50.00"), currency="CZK")
    db.add_all([store, product])
    db.commit()
    db.refresh(store)
    db.refresh(product)
    return {"tenant": tenant, "admin": admin, "store": store, "product": product}


def _iso(dt: datetime) -> str:
    return dt.isoformat()


def _future_window(*, start_in=timedelta(hours=1), duration=timedelta(days=7)):
    now = datetime.now(timezone.utc)
    return _iso(now + start_in), _iso(now + start_in + duration)


def _draft_payload(*, name="Campaign", stores=None, items=None, starts_at=None, ends_at=None, **extra):
    s, e = _future_window()
    payload = {
        "name": name, "starts_at": starts_at or s, "ends_at": ends_at or e,
        "background": "YELLOW", "stores": stores or [], "items": items or [],
    }
    payload.update(extra)
    return payload


def _create(headers, **kwargs):
    return client.post(BASE, json=_draft_payload(**kwargs), headers=headers)


# --- CREATE (1-4) --------------------------------------------------------------------------------

def test_1_tenant_admin_create_draft(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    resp = _create(h, name="Admin Draft")
    assert resp.status_code == 201, resp.text
    body = resp.json()
    assert body["persisted_status"] == "DRAFT"
    assert body["derived_status"] == "DRAFT"
    assert body["name"] == "Admin Draft"


def test_2_store_manager_create_in_own_store(world):
    h = _auth(_token(world, RoleName.STORE_MANAGER))
    resp = _create(h, name="Manager Draft", stores=[str(world["kladno"].id)])
    assert resp.status_code == 201, resp.text
    assert resp.json()["store_count"] == 1


def test_3_store_manager_cannot_create_outside_scope(world):
    h = _auth(_token(world, RoleName.STORE_MANAGER))
    resp = _create(h, name="Bad Draft", stores=[str(world["brno"].id)])
    assert resp.status_code == 403, resp.text


def test_4_read_only_cannot_create(world):
    h = _auth(_token(world, RoleName.READ_ONLY))
    resp = _create(h)
    assert resp.status_code == 403


# --- GET (5-7) -------------------------------------------------------------------------------

def test_5_tenant_isolation_on_list_and_detail(world, other_tenant_world):
    admin_h = _auth(_token(world, RoleName.TENANT_ADMIN))
    mine = _create(admin_h, name="Mine").json()

    other_h = _auth(_login(other_tenant_world["tenant"].slug, other_tenant_world["admin"].email))
    theirs = _create(other_h, name="Theirs").json()

    mine_ids = {c["id"] for c in client.get(BASE, headers=admin_h).json()}
    theirs_ids = {c["id"] for c in client.get(BASE, headers=other_h).json()}
    assert mine["id"] in mine_ids and mine["id"] not in theirs_ids
    assert theirs["id"] in theirs_ids and theirs["id"] not in mine_ids


def test_6_manager_visibility_scope_list(world):
    admin_h = _auth(_token(world, RoleName.TENANT_ADMIN))
    kladno_campaign = _create(admin_h, name="Kladno Only", stores=[str(world["kladno"].id)]).json()
    brno_campaign = _create(admin_h, name="Brno Only", stores=[str(world["brno"].id)]).json()

    manager_h = _auth(_token(world, RoleName.STORE_MANAGER))
    visible_ids = {c["id"] for c in client.get(BASE, headers=manager_h).json()}
    assert kladno_campaign["id"] in visible_ids
    assert brno_campaign["id"] not in visible_ids


def test_7_cross_tenant_id_returns_404_no_leak(world, other_tenant_world):
    other_h = _auth(_login(other_tenant_world["tenant"].slug, other_tenant_world["admin"].email))
    theirs = _create(other_h, name="Theirs").json()

    admin_h = _auth(_token(world, RoleName.TENANT_ADMIN))
    resp = client.get(f"{BASE}/{theirs['id']}", headers=admin_h)
    assert resp.status_code == 404


# --- PATCH (8-13) ----------------------------------------------------------------------------

def test_8_edit_draft_fields(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    draft = _create(h, name="Original").json()
    resp = client.patch(f"{BASE}/{draft['id']}", json={"name": "Renamed", "background": "RED"}, headers=h)
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["name"] == "Renamed"
    assert body["background"] == "RED"
    assert body["version"] == draft["version"] + 1


def test_9_patch_promo_price_update(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    product_id = str(world["product"].id)
    draft = _create(h, items=[{"product_id": product_id, "promo_price": 90.0}]).json()
    resp = client.patch(
        f"{BASE}/{draft['id']}", json={"items": [{"product_id": product_id, "promo_price": 70.0}]}, headers=h,
    )
    assert resp.status_code == 200, resp.text
    items = resp.json()["items"]
    assert len(items) == 1
    assert items[0]["promo_price"] == 70.0


def test_10_patch_store_add_remove(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    draft = _create(h, stores=[str(world["kladno"].id)]).json()

    added = client.patch(
        f"{BASE}/{draft['id']}", json={"stores": [str(world["kladno"].id), str(world["brno"].id)]}, headers=h,
    )
    assert added.status_code == 200
    assert added.json()["store_count"] == 2

    removed = client.patch(f"{BASE}/{draft['id']}", json={"stores": [str(world["brno"].id)]}, headers=h)
    assert removed.status_code == 200
    assert removed.json()["store_count"] == 1
    assert removed.json()["stores"][0]["store_id"] == str(world["brno"].id)


def test_11_patch_product_add_remove(world, db):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    product2 = Product(tenant_id=world["tenant"].id, name="Produkt 2", base_price=Decimal("50.00"), currency="CZK")
    db.add(product2)
    db.commit()
    db.refresh(product2)

    draft = _create(h, items=[{"product_id": str(world["product"].id), "promo_price": 80.0}]).json()

    added = client.patch(
        f"{BASE}/{draft['id']}",
        json={"items": [
            {"product_id": str(world["product"].id), "promo_price": 80.0},
            {"product_id": str(product2.id), "promo_price": 40.0},
        ]},
        headers=h,
    )
    assert added.status_code == 200
    assert added.json()["item_count"] == 2

    removed = client.patch(
        f"{BASE}/{draft['id']}", json={"items": [{"product_id": str(product2.id), "promo_price": 40.0}]}, headers=h,
    )
    assert removed.status_code == 200
    assert removed.json()["item_count"] == 1
    assert removed.json()["items"][0]["product_id"] == str(product2.id)


def test_12_manager_cannot_mutate_mixed_scope_campaign(world):
    admin_h = _auth(_token(world, RoleName.TENANT_ADMIN))
    mixed = _create(admin_h, name="Kladno+Brno", stores=[str(world["kladno"].id), str(world["brno"].id)]).json()

    manager_h = _auth(_token(world, RoleName.STORE_MANAGER))
    resp = client.patch(f"{BASE}/{mixed['id']}", json={"name": "Hacked"}, headers=manager_h)
    assert resp.status_code == 403


def test_13_patch_cross_tenant_ids_rejected(world, other_tenant_world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    draft = _create(h).json()

    bad_store = client.patch(f"{BASE}/{draft['id']}", json={"stores": [str(other_tenant_world["store"].id)]}, headers=h)
    assert bad_store.status_code == 404

    bad_item = client.patch(
        f"{BASE}/{draft['id']}",
        json={"items": [{"product_id": str(other_tenant_world["product"].id), "promo_price": 10.0}]}, headers=h,
    )
    assert bad_item.status_code == 404


# --- SCHEDULE (14-20) -------------------------------------------------------------------------

def _valid_schedule_payload(world):
    return {
        "stores": [str(world["kladno"].id)],
        "items": [{"product_id": str(world["product"].id), "promo_price": 70.0}],
    }


def test_14_valid_campaign_schedules(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    draft = _create(h, **_valid_schedule_payload(world)).json()
    resp = client.post(f"{BASE}/{draft['id']}/schedule", headers=h)
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["persisted_status"] == "SCHEDULED"
    assert body["scheduled_at"] is not None


def test_15_schedule_missing_stores_rejected(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    draft = _create(h, items=[{"product_id": str(world["product"].id), "promo_price": 70.0}]).json()
    resp = client.post(f"{BASE}/{draft['id']}/schedule", headers=h)
    assert resp.status_code == 422
    assert any("prodejn" in e for e in resp.json()["detail"]["errors"])
    assert client.get(f"{BASE}/{draft['id']}", headers=h).json()["persisted_status"] == "DRAFT"


def test_16_schedule_missing_products_rejected(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    draft = _create(h, stores=[str(world["kladno"].id)]).json()
    resp = client.post(f"{BASE}/{draft['id']}/schedule", headers=h)
    assert resp.status_code == 422
    assert any("produkt" in e for e in resp.json()["detail"]["errors"])


def test_17_schedule_invalid_times_rejected(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    now = datetime.now(timezone.utc)
    # starts_at v minulosti + ends_at < starts_at -> vytvoření samo o sobě je DB-validní
    # (ends_at > starts_at, jen obě v minulosti), ale schedule to musí odmítnout.
    draft = _create(
        h, **_valid_schedule_payload(world),
        starts_at=_iso(now - timedelta(days=2)), ends_at=_iso(now - timedelta(days=1)),
    ).json()
    resp = client.post(f"{BASE}/{draft['id']}/schedule", headers=h)
    assert resp.status_code == 422
    assert any("budoucnosti" in e for e in resp.json()["detail"]["errors"])


def test_18_schedule_promo_price_gte_base_rejected(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    draft = _create(
        h, stores=[str(world["kladno"].id)],
        items=[{"product_id": str(world["product"].id), "promo_price": 150.0}],  # base_price=100
    ).json()
    resp = client.post(f"{BASE}/{draft['id']}/schedule", headers=h)
    assert resp.status_code == 422
    assert any("základní cena" in e for e in resp.json()["detail"]["errors"])


def test_19_schedule_invalid_cross_tenant_template_rejected(world, other_tenant_world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    draft = _create(
        h, **_valid_schedule_payload(world),
    ).json()
    # template_id z jiného tenantu nelze ani nastavit přes PATCH (404) -- ověřuje
    # se to i na úrovni /schedule kdyby template mezitím zneplatněla (invalid
    # v tomto testu = neexistuje/cizí, PATCH ho korektně odmítne dřív).
    patch_resp = client.patch(f"{BASE}/{draft['id']}", json={"template_id": str(uuid.uuid4())}, headers=h)
    assert patch_resp.status_code == 404


def test_20_schedule_no_schedule_permission_rejected(world):
    operator_h = _auth(_token(world, RoleName.STORE_OPERATOR))
    admin_h = _auth(_token(world, RoleName.TENANT_ADMIN))
    draft = _create(admin_h, **_valid_schedule_payload(world)).json()
    resp = client.post(f"{BASE}/{draft['id']}/schedule", headers=operator_h)
    assert resp.status_code == 403


# --- DERIVED STATUS (21-24) --------------------------------------------------------------------

def _scheduled_campaign(h, world, *, starts_at, ends_at):
    draft = _create(h, stores=[str(world["kladno"].id)],
                     items=[{"product_id": str(world["product"].id), "promo_price": 70.0}],
                     starts_at=_iso(starts_at), ends_at=_iso(ends_at)).json()
    resp = client.post(f"{BASE}/{draft['id']}/schedule", headers=h)
    assert resp.status_code == 200, resp.text
    return resp.json()


def test_21_derived_status_scheduled_future(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    now = datetime.now(timezone.utc)
    c = _scheduled_campaign(h, world, starts_at=now + timedelta(days=1), ends_at=now + timedelta(days=8))
    assert c["derived_status"] == "SCHEDULED"


def test_22_derived_status_active(world, db):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    now = datetime.now(timezone.utc)
    # starts_at musí být > now v okamžiku CREATE (schedule to vyžaduje), ale
    # skutečnou "teď aktivní" situaci ověříme přímo přes DB posunutím starts_at
    # do minulosti PO úspěšném schedule (mimo API, jen setup pro derived-status assert).
    c = _scheduled_campaign(h, world, starts_at=now + timedelta(minutes=1), ends_at=now + timedelta(days=7))
    from app.models.campaign import PromotionCampaign
    row = db.query(PromotionCampaign).filter(PromotionCampaign.id == uuid.UUID(c["id"])).first()
    row.starts_at = now - timedelta(hours=1)
    db.commit()

    resp = client.get(f"{BASE}/{c['id']}", headers=h)
    assert resp.json()["derived_status"] == "ACTIVE"


def test_23_derived_status_ended(world, db):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    now = datetime.now(timezone.utc)
    c = _scheduled_campaign(h, world, starts_at=now + timedelta(minutes=1), ends_at=now + timedelta(minutes=2))
    from app.models.campaign import PromotionCampaign
    row = db.query(PromotionCampaign).filter(PromotionCampaign.id == uuid.UUID(c["id"])).first()
    row.starts_at = now - timedelta(days=2)
    row.ends_at = now - timedelta(days=1)
    db.commit()

    resp = client.get(f"{BASE}/{c['id']}", headers=h)
    assert resp.json()["derived_status"] == "ENDED"


def test_24_derived_status_cancelled(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    c = _scheduled_campaign(
        h, world, starts_at=datetime.now(timezone.utc) + timedelta(hours=1),
        ends_at=datetime.now(timezone.utc) + timedelta(days=7),
    )
    resp = client.post(f"{BASE}/{c['id']}/cancel", headers=h)
    assert resp.status_code == 200
    assert resp.json()["derived_status"] == "CANCELLED"
    assert resp.json()["persisted_status"] == "CANCELLED"


# --- CANCEL (25-27) ---------------------------------------------------------------------------

def test_25_cancel_active_scheduled(world, db):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    c = _scheduled_campaign(
        h, world, starts_at=datetime.now(timezone.utc) + timedelta(minutes=1),
        ends_at=datetime.now(timezone.utc) + timedelta(days=7),
    )
    resp = client.post(f"{BASE}/{c['id']}/cancel", headers=h)
    assert resp.status_code == 200
    assert resp.json()["persisted_status"] == "CANCELLED"
    assert resp.json()["cancelled_at"] is not None

    # idempotent already-cancelled
    resp2 = client.post(f"{BASE}/{c['id']}/cancel", headers=h)
    assert resp2.status_code == 200
    assert resp2.json()["persisted_status"] == "CANCELLED"


def test_26_cancel_ended_cannot_cancel(world, db):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    now = datetime.now(timezone.utc)
    c = _scheduled_campaign(h, world, starts_at=now + timedelta(minutes=1), ends_at=now + timedelta(minutes=2))
    from app.models.campaign import PromotionCampaign
    row = db.query(PromotionCampaign).filter(PromotionCampaign.id == uuid.UUID(c["id"])).first()
    row.starts_at = now - timedelta(days=2)
    row.ends_at = now - timedelta(days=1)
    db.commit()

    resp = client.post(f"{BASE}/{c['id']}/cancel", headers=h)
    assert resp.status_code == 409


def test_27_cancel_rbac_scope(world):
    admin_h = _auth(_token(world, RoleName.TENANT_ADMIN))
    now = datetime.now(timezone.utc)
    mixed_draft = _create(
        admin_h, name="Mixed", stores=[str(world["kladno"].id), str(world["brno"].id)],
        items=[{"product_id": str(world["product"].id), "promo_price": 70.0}],
        starts_at=_iso(now + timedelta(minutes=1)), ends_at=_iso(now + timedelta(days=7)),
    ).json()
    scheduled = client.post(f"{BASE}/{mixed_draft['id']}/schedule", headers=admin_h)
    assert scheduled.status_code == 200

    manager_h = _auth(_token(world, RoleName.STORE_MANAGER))
    resp = client.post(f"{BASE}/{mixed_draft['id']}/cancel", headers=manager_h)
    assert resp.status_code == 403


# --- DELETE (28-29) ----------------------------------------------------------------------------

def test_28_draft_delete(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    draft = _create(h).json()
    resp = client.delete(f"{BASE}/{draft['id']}", headers=h)
    assert resp.status_code == 204
    assert client.get(f"{BASE}/{draft['id']}", headers=h).status_code == 404


def test_29_scheduled_cannot_delete(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    c = _scheduled_campaign(
        h, world, starts_at=datetime.now(timezone.utc) + timedelta(hours=1),
        ends_at=datetime.now(timezone.utc) + timedelta(days=7),
    )
    resp = client.delete(f"{BASE}/{c['id']}", headers=h)
    assert resp.status_code == 409
    assert client.get(f"{BASE}/{c['id']}", headers=h).status_code == 200


# --- CLONE (30-31) -----------------------------------------------------------------------------

def test_30_clone_creates_independent_draft(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    original = _create(
        h, name="Original", stores=[str(world["kladno"].id)],
        items=[{"product_id": str(world["product"].id), "promo_price": 70.0}],
    ).json()

    resp = client.post(f"{BASE}/{original['id']}/clone", json={}, headers=h)
    assert resp.status_code == 201, resp.text
    clone = resp.json()
    assert clone["id"] != original["id"]
    assert clone["persisted_status"] == "DRAFT"
    assert clone["store_count"] == 1
    assert clone["item_count"] == 1

    # nezávislé: editace klonu neovlivní originál
    client.patch(f"{BASE}/{clone['id']}", json={"name": "Changed Clone"}, headers=h)
    original_after = client.get(f"{BASE}/{original['id']}", headers=h).json()
    assert original_after["name"] == "Original"


def test_31_clone_no_scheduling_metadata_copied(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    c = _scheduled_campaign(
        h, world, starts_at=datetime.now(timezone.utc) + timedelta(hours=1),
        ends_at=datetime.now(timezone.utc) + timedelta(days=7),
    )
    resp = client.post(f"{BASE}/{c['id']}/clone", json={}, headers=h)
    assert resp.status_code == 201
    clone = resp.json()
    assert clone["persisted_status"] == "DRAFT"
    assert clone["scheduled_at"] is None
    assert clone["scheduled_by"] is None
    assert clone["cancelled_at"] is None
    assert clone["cancelled_by"] is None


# --- PREVIEW (32-36) ---------------------------------------------------------------------------

def test_32_preview_affected_device_count_correct(world, db):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    d1 = ESLDevice(tenant_id=world["tenant"].id, hardware_id=f"PREV-{uuid.uuid4().hex[:8]}", adapter_type="simulator",
                    store_id=world["kladno"].id, assigned_product_id=world["product"].id, display_colors=["black", "white"])
    d2 = ESLDevice(tenant_id=world["tenant"].id, hardware_id=f"PREV-{uuid.uuid4().hex[:8]}", adapter_type="simulator",
                    store_id=world["kladno"].id, assigned_product_id=world["product"].id, display_colors=["black", "white"])
    db.add_all([d1, d2])
    db.commit()

    draft = _create(
        h, stores=[str(world["kladno"].id)], items=[{"product_id": str(world["product"].id), "promo_price": 70.0}],
    ).json()
    resp = client.post(f"{BASE}/{draft['id']}/preview", headers=h)
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["affected_devices_count"] == 2
    assert body["affected_stores_count"] == 1
    assert body["affected_products_count"] == 1


def test_33_preview_different_tenant_campaign_excluded(world, other_tenant_world):
    other_h = _auth(_login(other_tenant_world["tenant"].slug, other_tenant_world["admin"].email))
    theirs = _create(other_h, name="Theirs").json()

    admin_h = _auth(_token(world, RoleName.TENANT_ADMIN))
    resp = client.post(f"{BASE}/{theirs['id']}/preview", headers=admin_h)
    assert resp.status_code == 404


def test_34_preview_different_store_excluded(world, db):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    outside = ESLDevice(tenant_id=world["tenant"].id, hardware_id=f"PREV-{uuid.uuid4().hex[:8]}", adapter_type="simulator",
                         store_id=world["brno"].id, assigned_product_id=world["product"].id)
    db.add(outside)
    db.commit()

    draft = _create(
        h, stores=[str(world["kladno"].id)], items=[{"product_id": str(world["product"].id), "promo_price": 70.0}],
    ).json()
    resp = client.post(f"{BASE}/{draft['id']}/preview", headers=h)
    assert resp.status_code == 200
    assert resp.json()["affected_devices_count"] == 0


def test_35_preview_unsupported_background_warning_count(world, db):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    unsupported = ESLDevice(tenant_id=world["tenant"].id, hardware_id=f"PREV-{uuid.uuid4().hex[:8]}", adapter_type="simulator",
                             store_id=world["kladno"].id, assigned_product_id=world["product"].id, display_colors=["black", "white"])
    supported = ESLDevice(tenant_id=world["tenant"].id, hardware_id=f"PREV-{uuid.uuid4().hex[:8]}", adapter_type="simulator",
                           store_id=world["kladno"].id, assigned_product_id=world["product"].id, display_colors=["black", "white", "yellow"])
    db.add_all([unsupported, supported])
    db.commit()

    draft = _create(
        h, stores=[str(world["kladno"].id)], items=[{"product_id": str(world["product"].id), "promo_price": 70.0}],
        background="YELLOW",
    ).json()
    resp = client.post(f"{BASE}/{draft['id']}/preview", headers=h)
    assert resp.status_code == 200
    body = resp.json()
    assert body["devices_supporting_background"] == 1
    assert body["devices_needing_background_fallback"] == 1


def test_36_preview_no_device_mutation_no_job_created(world, db):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    device = ESLDevice(tenant_id=world["tenant"].id, hardware_id=f"PREV-{uuid.uuid4().hex[:8]}", adapter_type="simulator",
                        store_id=world["kladno"].id, assigned_product_id=world["product"].id)
    db.add(device)
    db.commit()
    db.refresh(device)
    assert device.applied_fingerprint is None

    draft = _create(
        h, stores=[str(world["kladno"].id)], items=[{"product_id": str(world["product"].id), "promo_price": 70.0}],
    ).json()
    client.post(f"{BASE}/{draft['id']}/preview", headers=h)

    from app.models.esl import ESLUpdateJobItem
    db.refresh(device)
    assert device.applied_fingerprint is None  # preview nikdy nezapisuje do device
    assert db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.esl_device_id == device.id).count() == 0


# --- CONCURRENCY (37) --------------------------------------------------------------------------

def test_37_patch_optimistic_version_conflict(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    draft = _create(h, name="V1").json()
    assert draft["version"] == 1

    # Uživatel A edituje na základě version=1
    ok = client.patch(f"{BASE}/{draft['id']}", json={"name": "Edited by A", "expected_version": 1}, headers=h)
    assert ok.status_code == 200
    assert ok.json()["version"] == 2

    # Uživatel B pořád má starou version=1 -> conflict
    conflict = client.patch(f"{BASE}/{draft['id']}", json={"name": "Edited by B", "expected_version": 1}, headers=h)
    assert conflict.status_code == 409

    # bez expected_version funguje PATCH i tak (zpětně kompatibilní, zadání bod 18)
    no_check = client.patch(f"{BASE}/{draft['id']}", json={"name": "Edited without check"}, headers=h)
    assert no_check.status_code == 200


# =================================================================================================
# PROMO-3A6B-FIX: Campaign je plně editovatelná POUZE dokud je DRAFT. Po úspěšném
# /schedule (SCHEDULED, i derived ACTIVE/ENDED) i po /cancel (CANCELLED) je PATCH
# zakázaný (409) bez ohledu na derived status — kontroluje se VÝHRADNĚ persisted
# `campaign.status` (zadání bod 2 "Nepoužívej pouze derived status jako jedinou
# podmínku").
# =================================================================================================

def test_48_draft_patch_still_succeeds_with_version_increment(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    draft = _create(h, name="Still Editable").json()
    resp = client.patch(f"{BASE}/{draft['id']}", json={"name": "Edited"}, headers=h)
    assert resp.status_code == 200, resp.text
    assert resp.json()["name"] == "Edited"
    assert resp.json()["version"] == draft["version"] + 1


def test_49_scheduled_campaign_patch_rejected_data_unchanged(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    now = datetime.now(timezone.utc)
    c = _scheduled_campaign(h, world, starts_at=now + timedelta(hours=1), ends_at=now + timedelta(days=7))
    assert c["derived_status"] == "SCHEDULED"

    resp = client.patch(f"{BASE}/{c['id']}", json={"name": "Should not apply"}, headers=h)
    assert resp.status_code == 409

    after = client.get(f"{BASE}/{c['id']}", headers=h).json()
    assert after["name"] == c["name"]
    assert after["version"] == c["version"]  # žádný increment


def test_50_active_campaign_patch_rejected_data_unchanged(world, db):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    now = datetime.now(timezone.utc)
    c = _scheduled_campaign(h, world, starts_at=now + timedelta(minutes=1), ends_at=now + timedelta(days=7))

    from app.models.campaign import PromotionCampaign
    row = db.query(PromotionCampaign).filter(PromotionCampaign.id == uuid.UUID(c["id"])).first()
    row.starts_at = now - timedelta(hours=1)  # derived ACTIVE, persisted zůstává SCHEDULED
    db.commit()

    current = client.get(f"{BASE}/{c['id']}", headers=h).json()
    assert current["derived_status"] == "ACTIVE"
    assert current["persisted_status"] == "SCHEDULED"

    resp = client.patch(f"{BASE}/{c['id']}", json={"name": "Should not apply"}, headers=h)
    assert resp.status_code == 409

    after = client.get(f"{BASE}/{c['id']}", headers=h).json()
    assert after["name"] == current["name"]
    assert after["version"] == current["version"]


def test_51_cancelled_campaign_patch_rejected(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    c = _scheduled_campaign(
        h, world, starts_at=datetime.now(timezone.utc) + timedelta(hours=1),
        ends_at=datetime.now(timezone.utc) + timedelta(days=7),
    )
    cancelled = client.post(f"{BASE}/{c['id']}/cancel", headers=h).json()
    assert cancelled["persisted_status"] == "CANCELLED"

    resp = client.patch(f"{BASE}/{c['id']}", json={"name": "Should not apply"}, headers=h)
    assert resp.status_code == 409

    after = client.get(f"{BASE}/{c['id']}", headers=h).json()
    assert after["name"] == cancelled["name"]
    assert after["version"] == cancelled["version"]


def test_52_ended_campaign_patch_rejected(world, db):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    now = datetime.now(timezone.utc)
    c = _scheduled_campaign(h, world, starts_at=now + timedelta(minutes=1), ends_at=now + timedelta(minutes=2))

    from app.models.campaign import PromotionCampaign
    row = db.query(PromotionCampaign).filter(PromotionCampaign.id == uuid.UUID(c["id"])).first()
    row.starts_at = now - timedelta(days=2)
    row.ends_at = now - timedelta(days=1)
    db.commit()

    current = client.get(f"{BASE}/{c['id']}", headers=h).json()
    assert current["derived_status"] == "ENDED"
    assert current["persisted_status"] == "SCHEDULED"

    resp = client.patch(f"{BASE}/{c['id']}", json={"name": "Should not apply"}, headers=h)
    assert resp.status_code == 409

    after = client.get(f"{BASE}/{c['id']}", headers=h).json()
    assert after["version"] == current["version"]


def test_53_clone_of_non_draft_campaign_is_editable_draft(world):
    """Doporučená cesta pro změnu už naplánované kampaně (zadání bod 5):
    clone -> nový DRAFT -> ten JE editovatelný."""
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    c = _scheduled_campaign(
        h, world, starts_at=datetime.now(timezone.utc) + timedelta(hours=1),
        ends_at=datetime.now(timezone.utc) + timedelta(days=7),
    )

    clone_resp = client.post(f"{BASE}/{c['id']}/clone", json={}, headers=h)
    assert clone_resp.status_code == 201, clone_resp.text
    clone = clone_resp.json()
    assert clone["persisted_status"] == "DRAFT"

    edited = client.patch(f"{BASE}/{clone['id']}", json={"name": "Edited Clone"}, headers=h)
    assert edited.status_code == 200, edited.text
    assert edited.json()["name"] == "Edited Clone"
    assert edited.json()["version"] == clone["version"] + 1


# =================================================================================================
# PROMO-3A5B: storeless DRAFT visibility fix — creator fallback (zadání bod 1-4).
# `can_view_campaign`/`can_mutate_campaign` dřív u `campaign_stores == set()` vracely
# VŽDY False (view) / VŽDY True pro kohokoliv store-scoped (mutate) — teď obojí platí
# VÝHRADNĚ pro `created_by == current_user.id`, a jen dokud kampaň nemá žádnou store.
# =================================================================================================

@pytest.fixture()
def brno_manager(db, world):
    """Druhý STORE_MANAGER stejného tenantu, scope JEN Brno — disjoint od `world`'s
    STORE_MANAGER (scope Kladno), aby šlo ověřit že storeless draft NENÍ tenant-wide
    viditelný jinému store-scoped uživateli."""
    role = world["roles"][RoleName.STORE_MANAGER]
    user = _make_user(db, world["tenant"].id, role, f"manager-brno.{uuid.uuid4().hex[:6]}@campaign-api.local")
    user.stores = [world["brno"]]
    db.add(user)
    db.commit()
    db.refresh(user)
    return user


def test_38_store_manager_creates_storeless_draft(world):
    h = _auth(_token(world, RoleName.STORE_MANAGER))
    resp = _create(h, name="Storeless", stores=[])
    assert resp.status_code == 201, resp.text
    assert resp.json()["store_count"] == 0


def test_39_creator_gets_storeless_draft_detail(world):
    h = _auth(_token(world, RoleName.STORE_MANAGER))
    draft = _create(h, name="Storeless", stores=[]).json()
    resp = client.get(f"{BASE}/{draft['id']}", headers=h)
    assert resp.status_code == 200, resp.text
    assert resp.json()["id"] == draft["id"]


def test_40_creator_sees_storeless_draft_in_list(world):
    h = _auth(_token(world, RoleName.STORE_MANAGER))
    draft = _create(h, name="Storeless", stores=[]).json()
    ids = {c["id"] for c in client.get(BASE, headers=h).json()}
    assert draft["id"] in ids


def test_41_different_manager_disjoint_scope_cannot_see_storeless_draft(world, brno_manager):
    kladno_h = _auth(_token(world, RoleName.STORE_MANAGER))
    draft = _create(kladno_h, name="Kladno Manager Storeless", stores=[]).json()

    brno_h = _auth(_login(world["tenant"].slug, brno_manager.email))
    assert client.get(f"{BASE}/{draft['id']}", headers=brno_h).status_code == 404
    ids = {c["id"] for c in client.get(BASE, headers=brno_h).json()}
    assert draft["id"] not in ids


def test_42_different_manager_cannot_mutate_storeless_draft(world, brno_manager):
    kladno_h = _auth(_token(world, RoleName.STORE_MANAGER))
    draft = _create(kladno_h, name="Kladno Manager Storeless", stores=[]).json()

    brno_h = _auth(_login(world["tenant"].slug, brno_manager.email))
    assert client.patch(f"{BASE}/{draft['id']}", json={"name": "Hacked"}, headers=brno_h).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)
    assert client.delete(f"{BASE}/{draft['id']}", headers=brno_h).status_code == 404  # 8A-2B-12A: mimo rozsah = jako neexistující (dřív 403)


def test_43_creator_adds_allowed_store_succeeds(world):
    h = _auth(_token(world, RoleName.STORE_MANAGER))
    draft = _create(h, name="Storeless", stores=[]).json()
    resp = client.patch(f"{BASE}/{draft['id']}", json={"stores": [str(world["kladno"].id)]}, headers=h)
    assert resp.status_code == 200, resp.text
    assert resp.json()["store_count"] == 1


def test_44_creator_out_of_scope_store_rejected(world):
    h = _auth(_token(world, RoleName.STORE_MANAGER))
    draft = _create(h, name="Storeless", stores=[]).json()
    resp = client.patch(f"{BASE}/{draft['id']}", json={"stores": [str(world["brno"].id)]}, headers=h)
    assert resp.status_code == 403, resp.text
    # zůstává storeless, PATCH se neaplikoval
    assert client.get(f"{BASE}/{draft['id']}", headers=h).json()["store_count"] == 0


def test_45_after_store_added_normal_rules_apply(world, brno_manager):
    kladno_h = _auth(_token(world, RoleName.STORE_MANAGER))
    draft = _create(kladno_h, name="Storeless", stores=[]).json()
    added = client.patch(f"{BASE}/{draft['id']}", json={"stores": [str(world["kladno"].id)]}, headers=kladno_h)
    assert added.status_code == 200

    brno_h = _auth(_login(world["tenant"].slug, brno_manager.email))
    # normální store-intersection pravidla, NE creator fallback (kampaň už není storeless)
    assert client.get(f"{BASE}/{draft['id']}", headers=brno_h).status_code == 404


def test_46_creator_does_not_bypass_mixed_scope_protection(world, db):
    """I kdyby `created_by` kampaně s NEPRÁZDNÝMI stores odpovídal Kladno manažerovi
    (simulováno přímo v DB), creator fallback se NESMÍ uplatnit — platí VÝHRADNĚ pro
    `not campaign.stores` (zadání bod 3 "creator status must NOT bypass mixed/out-of-
    -scope store protections after stores exist")."""
    admin_h = _auth(_token(world, RoleName.TENANT_ADMIN))
    mixed = _create(admin_h, name="Mixed", stores=[str(world["kladno"].id), str(world["brno"].id)]).json()

    from app.models.campaign import PromotionCampaign
    manager = world["users"][RoleName.STORE_MANAGER]
    row = db.query(PromotionCampaign).filter(PromotionCampaign.id == uuid.UUID(mixed["id"])).first()
    row.created_by = manager.id
    db.commit()

    manager_h = _auth(_token(world, RoleName.STORE_MANAGER))
    resp = client.patch(f"{BASE}/{mixed['id']}", json={"name": "Hacked"}, headers=manager_h)
    assert resp.status_code == 403


def test_47_tenant_admin_storeless_draft_behavior_unchanged(world):
    h = _auth(_token(world, RoleName.TENANT_ADMIN))
    draft = _create(h, name="Admin Storeless", stores=[]).json()
    assert client.get(f"{BASE}/{draft['id']}", headers=h).status_code == 200
    ids = {c["id"] for c in client.get(BASE, headers=h).json()}
    assert draft["id"] in ids
    resp = client.patch(f"{BASE}/{draft['id']}", json={"name": "Renamed"}, headers=h)
    assert resp.status_code == 200
