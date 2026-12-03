"""
PERF-2D: audit keyset stránkování, vyhledávání produktů, dashboard agregace, seznam kampaní v SQL,
dávkový ERP import a retence obrazových dat renderů.

Spouštění: `docker compose exec backend python -m pytest tests/test_perf_2d.py -v`
"""
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import event

import app.worker as worker
from app.core.config import settings
from app.core.security import hash_password
from app.db.session import engine
from app.main import app
from app.models.audit import AuditAction, AuditLog, SystemEvent
from app.models.auth import Permission, Role, RoleName, User
from app.models.campaign import PromotionCampaign, PromotionCampaignItem, PromotionCampaignStore
from app.models.esl import (
    ESLDevice, ESLRender, ESLStatus, ESLTemplate, ESLTemplateVersion, ESLUpdateJob, ESLUpdateJobItem, JobStatus,
    SyncStatus,
)
from app.models.integration import Integration, IntegrationType
from app.models.product import Product, ProductPrice
from app.models.store import Store
from app.models.tenant import Tenant
from app.seed import ROLE_PERMISSION_MAP
from app.services import sync_service
from app.services.audit_service import decode_audit_cursor, encode_audit_cursor
from app.services.providers.base import ProviderProduct
from app.services.render_retention import prune_render_images

client = TestClient(app)
PASSWORD = "TestPass123!"


# ============================================================================ helpers

def _perm(db, code):
    p = db.query(Permission).filter(Permission.code == code).first()
    if not p:
        p = Permission(code=code)
        db.add(p)
        db.commit()
    return p


def _world(db, label="p2d"):
    """Tenant, dvě prodejny, uživatel pro každou roli; store-scoped role mají prodejnu A."""
    tenant = Tenant(name=f"P2D {uuid.uuid4().hex[:6]}", slug=f"{label}-{uuid.uuid4().hex[:8]}")
    db.add(tenant)
    db.commit()
    store_a = Store(tenant_id=tenant.id, name=f"A {uuid.uuid4().hex[:4]}")
    store_b = Store(tenant_id=tenant.id, name=f"B {uuid.uuid4().hex[:4]}")
    db.add_all([store_a, store_b])
    db.commit()
    users = {}
    for name in (RoleName.TENANT_ADMIN, RoleName.STORE_MANAGER, RoleName.READ_ONLY):
        role = Role(tenant_id=tenant.id, name=name.value)
        role.permissions = [_perm(db, c) for c in ROLE_PERMISSION_MAP[name]]
        db.add(role)
        db.commit()
        u = User(tenant_id=tenant.id, email=f"{name.value.lower()}.{uuid.uuid4().hex[:6]}@p2d.local",
                 hashed_password=hash_password(PASSWORD), full_name=name.value, role_id=role.id, is_active=True)
        db.add(u)
        db.commit()
        users[name] = u
    for name in (RoleName.STORE_MANAGER, RoleName.READ_ONLY):
        users[name].stores = [store_a]
    db.commit()
    return {"tenant": tenant, "a": store_a, "b": store_b, "users": users}


def _h(world, role=RoleName.TENANT_ADMIN):
    r = client.post("/api/auth/login", json={"tenant_slug": world["tenant"].slug,
                                             "email": world["users"][role].email, "password": PASSWORD})
    assert r.status_code == 200, r.text
    return {"Authorization": f"Bearer {r.json()['access_token']}"}


@contextmanager
def _count_sql():
    box = {"n": 0}

    def before(*_a, **_k):
        box["n"] += 1

    event.listen(engine, "before_cursor_execute", before)
    try:
        yield box
    finally:
        event.remove(engine, "before_cursor_execute", before)


# ============================================================================ A. audit history

def _audit_rows(db, tenant, n, *, base=None, store=None, action=AuditAction.ESL_UPDATE_SUCCEEDED, same_ts=0,
                entity_id=None):
    base = base or datetime(2026, 1, 1, tzinfo=timezone.utc)
    rows = []
    for i in range(n):
        ts = base if i < same_ts else base + timedelta(minutes=i)
        rows.append(AuditLog(tenant_id=tenant.id, timestamp=ts, action=action, entity_type="ESLDevice",
                             entity_id=entity_id or f"dev-{i % 3}", store_id=store.id if store else None,
                             source="MANUAL", success=True))
    db.add_all(rows)
    db.commit()
    return rows


def _walk(h, params="", limit=3):
    seen, cursor, pages = [], None, 0
    while True:
        url = f"/api/audit/page?limit={limit}{params}" + (f"&cursor={cursor}" if cursor else "")
        r = client.get(url, headers=h)
        assert r.status_code == 200, r.text
        body = r.json()
        assert len(body["items"]) <= limit
        seen.extend(body["items"])
        pages += 1
        cursor = body["next_cursor"]
        if cursor is None:
            return seen, pages
        assert pages < 500


def test_audit_cursor_walk_is_complete_stable_and_descending_with_timestamp_ties(db):
    w = _world(db)
    _audit_rows(db, w["tenant"], 17, store=w["a"], same_ts=7)  # 7 řádků se STEJNÝM timestampem
    seen, pages = _walk(_h(w), "&entity_type=ESLDevice", limit=3)  # bez LOGIN řádků z přihlášení
    assert len(seen) == 17 and len({r["id"] for r in seen}) == 17  # nic nechybí, nic dvakrát
    assert pages == 6
    keys = [(r["timestamp"], r["id"]) for r in seen]
    assert keys == sorted(keys, reverse=True)  # (timestamp DESC, id DESC) — deterministické i u shod
    # offset endpoint vrací stejné pořadí (tiebreak id)
    legacy = client.get("/api/audit?limit=500&entity_type=ESLDevice", headers=_h(w)).json()
    assert [r["id"] for r in legacy] == [r["id"] for r in seen]


def test_audit_cursor_with_filters_matches_filtered_offset_result(db):
    w = _world(db)
    t = w["tenant"]
    _audit_rows(db, t, 10, store=w["a"], action=AuditAction.PRICE_CHANGED)
    _audit_rows(db, t, 10, store=w["b"], action=AuditAction.LOGIN, base=datetime(2026, 2, 1, tzinfo=timezone.utc))
    _audit_rows(db, t, 5, store=w["a"], entity_id="dev-x", base=datetime(2026, 3, 1, tzinfo=timezone.utc))
    h = _h(w)
    for params in ("&action=PRICE_CHANGED", f"&store_id={w['b'].id}", "&entity_type=ESLDevice&entity_id=dev-x",
                   "&date_from=2026-01-01T00:05:00Z&date_to=2026-02-01T00:03:00Z", "&success=true&source=MANUAL"):
        seen, _pages = _walk(h, params, limit=4)
        expected = client.get(f"/api/audit?limit=500{params}", headers=h).json()
        assert [r["id"] for r in seen] == [r["id"] for r in expected], params
        assert seen, params


def test_audit_cursor_cannot_cross_tenant_or_store_scope(db):
    w1, w2 = _world(db), _world(db)
    rows1 = _audit_rows(db, w1["tenant"], 6, store=w1["a"])
    _audit_rows(db, w2["tenant"], 4, store=w2["a"], base=datetime(2025, 1, 1, tzinfo=timezone.utc))
    # cursor vyrobený z řádku tenantu 1 použitý tenantem 2 -> jen řádky tenantu 2
    cursor = encode_audit_cursor(rows1[-1].timestamp + timedelta(days=3650), rows1[-1].id)
    body = client.get(f"/api/audit/page?limit=50&entity_type=ESLDevice&cursor={cursor}", headers=_h(w2)).json()
    assert {r["id"] for r in body["items"]}.isdisjoint({str(r.id) for r in rows1})
    assert len(body["items"]) == 4
    # store manager tenantu 1: jen prodejna A, NULL-store i prodejna B vyloučené
    _audit_rows(db, w1["tenant"], 3, store=w1["b"])
    _audit_rows(db, w1["tenant"], 2, store=None)
    seen, _ = _walk(_h(w1, RoleName.STORE_MANAGER), limit=2)
    assert {r["store_id"] for r in seen} == {str(w1["a"].id)} and len(seen) == 6


def test_audit_page_validation_permissions_and_immutability(db):
    w = _world(db)
    row = _audit_rows(db, w["tenant"], 1)[0]
    h = _h(w)
    assert client.get("/api/audit/page?cursor=not-a-cursor", headers=h).status_code == 400
    assert client.get("/api/audit/page?limit=201", headers=h).status_code == 422
    assert client.get("/api/audit/page?limit=0", headers=h).status_code == 422
    assert client.get("/api/audit/page?action=DROP_TABLE", headers=h).status_code == 422
    assert client.get("/api/audit?action=NOPE", headers=h).status_code == 422  # dřív 500 (ENUM cast)
    assert client.get("/api/audit/page?sort=user", headers=h).status_code == 200  # žádné klientské řazení
    assert client.get("/api/audit/page", headers=_h(w, RoleName.READ_ONLY)).status_code == 403
    assert client.get("/api/audit/page").status_code in (401, 403)  # bez tokenu (HTTPBearer)
    for method in ("put", "patch", "delete"):
        assert getattr(client, method)(f"/api/audit/{row.id}", headers=h).status_code == 405
    ts, rid = decode_audit_cursor(encode_audit_cursor(row.timestamp, row.id))
    assert (ts, rid) == (row.timestamp, row.id)


def test_audit_page_sql_count_is_independent_of_depth(db):
    w = _world(db)
    _audit_rows(db, w["tenant"], 60)
    h = _h(w)
    first = client.get("/api/audit/page?limit=5", headers=h).json()
    deep_cursor = client.get("/api/audit/page?limit=50", headers=h).json()["next_cursor"]
    with _count_sql() as a:
        client.get(f"/api/audit/page?limit=5&cursor={first['next_cursor']}", headers=h)
    with _count_sql() as b:
        client.get(f"/api/audit/page?limit=5&cursor={deep_cursor}", headers=h)
    assert a["n"] == b["n"]


# ============================================================================ B. product search

@pytest.fixture()
def catalog(db):
    w = _world(db, "p2d-prod")
    names = [("Madeta mléko plnotučné 1l", "8590000000011", "SKU-MLK-001"),
             ("Madeta máslo 250g", "8590000000028", "SKU-MAS-002"),
             ("Kofola 2l", "8590000000035", "SKU-KOF-003"),
             ("Sleva 100% bonus", "8590000000042", "SKU_UNDER_004"),
             ("Mléko Z_ero", "8590000000059", "SKU-ZER-005")]
    for name, ean, sku in names:
        db.add(Product(tenant_id=w["tenant"].id, name=name, ean=ean, sku=sku, base_price=10, currency="CZK"))
    other = _world(db, "p2d-prod-o")
    db.add(Product(tenant_id=other["tenant"].id, name="Madeta mléko cizí", ean="8590000000011", sku="SKU-MLK-001",
                   base_price=10, currency="CZK"))
    db.commit()
    return w


def _names(h, query):
    r = client.get(f"/api/products?{query}", headers=h)
    assert r.status_code == 200, r.text
    return [p["name"] for p in r.json()]


def test_product_search_semantics_exact_prefix_partial_and_no_result(catalog):
    h = _h(catalog)
    assert _names(h, "ean=8590000000011") == ["Madeta mléko plnotučné 1l"]  # přesný EAN
    assert _names(h, "q=8590000000011") == ["Madeta mléko plnotučné 1l"]    # EAN přes q (skener)
    assert _names(h, "q=SKU-MAS-002") == ["Madeta máslo 250g"]              # přesné SKU přes q
    assert set(_names(h, "q=mad")) == {"Madeta máslo 250g", "Madeta mléko plnotučné 1l"}  # prefix, case-insens.
    assert set(_names(h, "q=MLÉKO")) == {"Madeta mléko plnotučné 1l", "Mléko Z_ero"}  # partial, diakritika
    assert _names(h, "q=00000003") == ["Kofola 2l"]                         # partial EAN
    assert _names(h, "q=zzqxw") == []
    assert _names(h, "q=%208590000000035%0D%0A") == ["Kofola 2l"]           # skener: mezery/CRLF ořezány
    assert len(_names(h, "q=")) == 5                                        # prázdné q = bez filtru


def test_product_search_like_metacharacters_are_literal(catalog):
    h = _h(catalog)
    assert _names(h, "q=%25") == ["Sleva 100% bonus"]    # "%" dřív = celý katalog
    assert set(_names(h, "q=_")) == {"Mléko Z_ero", "Sleva 100% bonus"}  # "_" literál (SKU_UNDER / Z_ero)
    assert _names(h, "q=Z_e") == ["Mléko Z_ero"]
    assert _names(h, "q=%5C") == []                       # "\" literál


def test_product_search_tenant_isolation_and_bounded_deterministic_pages(catalog):
    h = _h(catalog)
    assert "Madeta mléko cizí" not in _names(h, "q=Madeta")
    assert client.get("/api/products?limit=201", headers=h).status_code == 422
    pages = [_names(h, f"limit=2&offset={o}") for o in (0, 2, 4)]
    assert len({n for p in pages for n in p}) == 5


# ============================================================================ C. dashboard

def _devices(db, tenant, store, statuses):
    for st, sync in statuses:
        db.add(ESLDevice(tenant_id=tenant.id, hardware_id=f"P2D-{uuid.uuid4().hex[:10]}", adapter_type="simulator",
                         store_id=store.id if store else None, status=st, sync_status=sync))
    db.commit()


_KPI = ("esl_total", "esl_online", "esl_offline", "esl_low_battery", "esl_errors", "esl_out_of_sync")


def test_dashboard_summary_counts_store_scope_and_empty_tenant(db):
    w = _world(db)
    empty = client.get("/api/dashboard/summary", headers=_h(w)).json()
    assert all(empty[k] == 0 for k in _KPI + ("pending_updates", "unresolved_events"))
    _devices(db, w["tenant"], w["a"], [(ESLStatus.ONLINE, SyncStatus.IN_SYNC)] * 3 +
             [(ESLStatus.OFFLINE, SyncStatus.OUT_OF_SYNC), (ESLStatus.LOW_BATTERY, SyncStatus.IN_SYNC)])
    _devices(db, w["tenant"], w["b"], [(ESLStatus.ERROR, SyncStatus.OUT_OF_SYNC),
                                       (ESLStatus.ONLINE, SyncStatus.OUT_OF_SYNC)])
    _devices(db, w["tenant"], None, [(ESLStatus.OFFLINE, SyncStatus.IN_SYNC)])
    other = _world(db)
    _devices(db, other["tenant"], other["a"], [(ESLStatus.ONLINE, SyncStatus.OUT_OF_SYNC)] * 4)

    admin = client.get("/api/dashboard/summary", headers=_h(w)).json()
    assert tuple(admin[k] for k in _KPI) == (8, 4, 2, 1, 1, 3)
    manager = client.get("/api/dashboard/summary", headers=_h(w, RoleName.STORE_MANAGER)).json()
    assert tuple(manager[k] for k in _KPI) == (5, 3, 1, 1, 0, 1)
    # konzistence s nezávislými COUNT dotazy (dřívější implementace)
    q = db.query(ESLDevice).filter(ESLDevice.tenant_id == w["tenant"].id)
    assert admin["esl_offline"] == q.filter(ESLDevice.status == ESLStatus.OFFLINE).count()
    assert admin["esl_out_of_sync"] == q.filter(ESLDevice.sync_status == SyncStatus.OUT_OF_SYNC).count()


def test_dashboard_summary_pending_and_unresolved_scope(db):
    w = _world(db)
    _devices(db, w["tenant"], w["a"], [(ESLStatus.ONLINE, SyncStatus.IN_SYNC)])
    _devices(db, w["tenant"], w["b"], [(ESLStatus.ONLINE, SyncStatus.IN_SYNC)])
    dev_a, dev_b = (db.query(ESLDevice).filter(ESLDevice.store_id == s.id).one() for s in (w["a"], w["b"]))
    job = ESLUpdateJob(tenant_id=w["tenant"].id, status=JobStatus.QUEUED, requested_at=datetime.now(timezone.utc))
    db.add(job)
    db.flush()
    for d in (dev_a, dev_b):
        db.add(ESLUpdateJobItem(tenant_id=w["tenant"].id, job_id=job.id, esl_device_id=d.id, status=JobStatus.QUEUED))
    for d, store in ((dev_a, w["a"]), (dev_b, w["b"])):
        db.add(SystemEvent(tenant_id=w["tenant"].id, timestamp=datetime.now(timezone.utc), event_type="ESL_OFFLINE",
                           severity="WARNING", entity_type="ESLDevice", entity_id=str(d.id), store_id=store.id,
                           message="x", is_resolved=False))
    db.commit()
    admin = client.get("/api/dashboard/summary", headers=_h(w)).json()
    manager = client.get("/api/dashboard/summary", headers=_h(w, RoleName.STORE_MANAGER)).json()
    assert (admin["pending_updates"], admin["unresolved_events"]) == (2, 2)
    assert (manager["pending_updates"], manager["unresolved_events"]) == (1, 1)


# ============================================================================ D. campaigns

def _campaign(db, w, name, *, stores=(), status="SCHEDULED", starts=None, ends=None, creator=None, items=0,
              created=None):
    now = datetime.now(timezone.utc)
    c = PromotionCampaign(tenant_id=w["tenant"].id, name=name, status=status,
                          starts_at=starts or now - timedelta(hours=1), ends_at=ends or now + timedelta(days=1),
                          background="RED", display_options={}, source="MANUAL", version=1,
                          created_by=(creator or w["users"][RoleName.TENANT_ADMIN]).id)
    if created:
        c.created_at = created
    db.add(c)
    db.flush()
    for s in stores:
        db.add(PromotionCampaignStore(tenant_id=w["tenant"].id, campaign_id=c.id, store_id=s.id))
    for _ in range(items):
        p = Product(tenant_id=w["tenant"].id, name=f"CP {uuid.uuid4().hex[:6]}", base_price=50, currency="CZK")
        db.add(p)
        db.flush()
        db.add(PromotionCampaignItem(tenant_id=w["tenant"].id, campaign_id=c.id, product_id=p.id, promo_price=10))
    db.commit()
    return c


def _list(h, query=""):
    r = client.get(f"/api/promotions/campaigns?{query}", headers=h)
    assert r.status_code == 200, r.text
    return r.json()


def test_campaign_list_scope_storeless_drafts_and_statuses(db):
    w = _world(db)
    now = datetime.now(timezone.utc)
    mgr = w["users"][RoleName.STORE_MANAGER]
    c = {
        "a_active": _campaign(db, w, "a active", stores=[w["a"]]),
        "b_only": _campaign(db, w, "b only", stores=[w["b"]]),
        "ab_overlap": _campaign(db, w, "ab overlap", stores=[w["a"], w["b"]]),
        "own_storeless_draft": _campaign(db, w, "own draft", status="DRAFT", creator=mgr),
        "foreign_storeless_draft": _campaign(db, w, "foreign draft", status="DRAFT"),
        "own_storeless_cancelled": _campaign(db, w, "own cancelled", status="CANCELLED", creator=mgr),
        "a_ended": _campaign(db, w, "a ended", stores=[w["a"]], starts=now - timedelta(days=5),
                             ends=now - timedelta(days=1)),
        "a_future": _campaign(db, w, "a future", stores=[w["a"]], starts=now + timedelta(days=5),
                              ends=now + timedelta(days=6)),
        "a_cancelled": _campaign(db, w, "a cancelled", stores=[w["a"]], status="CANCELLED"),
    }
    ids = {k: str(v.id) for k, v in c.items()}
    assert {x["id"] for x in _list(_h(w))} == set(ids.values())
    mgr_ids = {x["id"] for x in _list(_h(w, RoleName.STORE_MANAGER))}
    assert mgr_ids == {ids[k] for k in ("a_active", "ab_overlap", "own_storeless_draft", "a_ended", "a_future",
                                        "a_cancelled")}
    ro_ids = {x["id"] for x in _list(_h(w, RoleName.READ_ONLY))}
    assert ids["own_storeless_draft"] not in ro_ids and ids["foreign_storeless_draft"] not in ro_ids
    h = _h(w)
    by_status = {s: {x["id"] for x in _list(h, f"status={s}")} for s in
                 ("DRAFT", "SCHEDULED", "ACTIVE", "ENDED", "CANCELLED", "active", "BOGUS")}
    assert by_status["ACTIVE"] == by_status["active"] == {ids["a_active"], ids["b_only"], ids["ab_overlap"]}
    assert by_status["ENDED"] == {ids["a_ended"]} and by_status["SCHEDULED"] == {ids["a_future"]}
    assert by_status["CANCELLED"] == {ids["own_storeless_cancelled"], ids["a_cancelled"]}
    assert by_status["DRAFT"] == {ids["own_storeless_draft"], ids["foreign_storeless_draft"]}
    assert by_status["BOGUS"] == set()
    assert {x["id"] for x in _list(h, "active_now=true")} == by_status["ACTIVE"]
    for x in _list(h):  # derived_status v odpovědi = stejné odvození jako filtr
        assert x["id"] in by_status[x["derived_status"]]
    mgr_active = {x["id"] for x in _list(_h(w, RoleName.STORE_MANAGER), "status=ACTIVE")}
    assert mgr_active == {ids["a_active"], ids["ab_overlap"]}
    assert {x["id"] for x in _list(h, f"store_id={w['b'].id}")} == {ids["b_only"], ids["ab_overlap"]}
    assert {x["id"] for x in _list(h, "q=OVERLAP")} == {ids["ab_overlap"]}
    assert _list(h, "q=%25") == []  # LIKE metaznak je literál


def test_campaign_list_pagination_counts_and_no_n_plus_one(db):
    w = _world(db)
    base = datetime(2026, 1, 1, tzinfo=timezone.utc)
    tpl = ESLTemplate(tenant_id=w["tenant"].id, name="Tpl P2D", role="PROMO", display_width=296, display_height=128,
                      is_active=True)
    db.add(tpl)
    db.commit()
    for i in range(12):
        c = _campaign(db, w, f"camp {i:02d}", stores=[w["a"], w["b"]][: i % 3], status="DRAFT", items=i % 4,
                      created=base + timedelta(minutes=i // 2))  # dvojice se shodným created_at
        if i == 5:
            c.template_id = tpl.id
            db.commit()
    h = _h(w)
    pages = [_list(h, f"limit=5&offset={o}") for o in (0, 5, 10)]
    flat = [x for p in pages for x in p]
    assert [len(p) for p in pages] == [5, 5, 2] and len({x["id"] for x in flat}) == 12
    assert flat == _list(h, "limit=200")  # stránky = souvislé okno deterministického pořadí
    keys = [(x["created_at"], x["id"]) for x in flat]
    assert keys == sorted(keys, reverse=True)
    by_name = {x["name"]: x for x in flat}
    assert by_name["camp 07"]["store_count"] == 1 and by_name["camp 07"]["item_count"] == 3
    assert by_name["camp 05"]["template_name"] == "Tpl P2D" and by_name["camp 04"]["template_name"] is None
    with _count_sql() as small:
        _list(h, "limit=2")
    with _count_sql() as large:
        _list(h, "limit=12")
    assert small["n"] == large["n"]  # počet SQL nezávisí na velikosti stránky
    mh = _h(w, RoleName.STORE_MANAGER)
    with _count_sql() as mgr_small:
        _list(mh, "limit=1")
    with _count_sql() as mgr_large:
        _list(mh, "limit=12")
    assert mgr_small["n"] == mgr_large["n"]


# ============================================================================ E. ERP bulk import

class _Feed:
    def __init__(self, rows):
        self.rows = rows

    def get_products(self):
        return [ProviderProduct(external_id=e, ean=None, sku=None, name=n, price=p) for e, n, p in self.rows]

    def get_promotions(self):
        return []


@pytest.fixture()
def erp_world(db, monkeypatch):
    sent: list = []
    monkeypatch.setattr(settings, "ESL_UPDATE_DISPATCH", "async")
    monkeypatch.setattr(worker, "enqueue_update_chunk", lambda refs, user_id: sent.append([list(r) for r in refs]))
    w = _world(db, "p2d-erp")
    products, devices = [], {}
    for i in range(7):
        p = Product(tenant_id=w["tenant"].id, name=f"ERP {i}", external_erp_id=f"E-{i}", base_price=100 + i,
                    currency="CZK")
        db.add(p)
        db.flush()
        products.append(p)
        devices[p.id] = []
        for _ in range(i % 3):  # 0, 1 nebo 2 zařízení na produkt
            d = ESLDevice(tenant_id=w["tenant"].id, hardware_id=f"ERP-{uuid.uuid4().hex[:10]}",
                          adapter_type="simulator", store_id=w["a"].id, assigned_product_id=p.id)
            db.add(d)
            db.flush()
            devices[p.id].append(d.id)
    integ = Integration(tenant_id=w["tenant"].id, name="p2d", type=IntegrationType.MOCK, config={}, is_active=True,
                        max_auto_price_change_percent=50.0)
    db.add(integ)
    db.commit()
    return {**w, "products": products, "devices": devices, "integ": integ, "sent": sent}


def _feed(world, changes: dict):
    return _Feed([(p.external_erp_id, p.name, changes.get(p.external_erp_id, float(p.base_price)))
                  for p in world["products"]])


def _erp_jobs(db, tenant_id):
    db.expire_all()
    out = {}
    for job in db.query(ESLUpdateJob).filter(ESLUpdateJob.tenant_id == tenant_id, ESLUpdateJob.reason == "ERP_SYNC"):
        items = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).all()
        out[job.id] = sorted(i.esl_device_id for i in items)
    return out


@pytest.mark.parametrize("batch_size", [2, 500])
def test_erp_import_batches_prices_history_audit_jobs_and_dispatch(db, erp_world, monkeypatch, batch_size):
    monkeypatch.setattr(sync_service, "IMPORT_BATCH_SIZE", batch_size)
    w, tid = erp_world, erp_world["tenant"].id
    base = {p.external_erp_id: float(p.base_price) for p in w["products"]}
    changes = {"E-1": 110.0, "E-2": 120.0, "E-3": 99.0, "E-5": 106.0, "E-6": 111.0}
    sync = sync_service.run_sync(db, w["integ"], _feed(w, changes))
    assert (sync.status.value, sync.price_changes, sync.updated_products, sync.errors) == ("SUCCESS", 5, 7, 0)
    db.expire_all()
    for p in w["products"]:
        expected = changes.get(p.external_erp_id)
        prices = db.query(ProductPrice).filter(ProductPrice.product_id == p.id).all()
        if expected is None:
            assert prices == []
            continue
        assert float(p.base_price) == expected
        assert [(float(x.old_price), float(x.new_price), x.source.value) for x in prices] == [
            (base[p.external_erp_id], expected, "ERP")]
        assert db.query(AuditLog).filter(AuditLog.entity_id == str(p.id),
                                         AuditLog.action == AuditAction.PRICE_CHANGED).count() == 1
    # job jen pro změněné produkty s přiřazenými zařízeními, právě jejich zařízení
    jobs = _erp_jobs(db, tid)
    expected_jobs = sorted(sorted(w["devices"][p.id]) for p in w["products"]
                           if p.external_erp_id in changes and w["devices"][p.id])
    assert sorted(jobs.values()) == expected_jobs
    dispatched = {item_id for chunk in w["sent"] for _job, item_id in chunk}
    assert len(dispatched) == sum(len(v) for v in jobs.values())  # dispatch po commitu, všechny položky


def test_erp_identical_import_is_noop_and_sql_is_batched(db, erp_world, monkeypatch):
    monkeypatch.setattr(sync_service, "IMPORT_BATCH_SIZE", 3)
    w, tid = erp_world, erp_world["tenant"].id
    sync_service.run_sync(db, w["integ"], _feed(w, {"E-1": 105.0}))
    w["sent"].clear()
    before = (db.query(ProductPrice).count(), len(_erp_jobs(db, tid)))
    with _count_sql() as sql:
        again = sync_service.run_sync(db, w["integ"], _feed(w, {"E-1": 105.0}))
    assert again.price_changes == 0 and again.status.value == "SUCCESS"
    assert (db.query(ProductPrice).count(), len(_erp_jobs(db, tid))) == before and w["sent"] == []
    # 7 řádků feedu / dávka 3 = 3 dávkové SELECTy produktů, žádný SELECT na produkt
    assert sql["n"] < 30


def test_erp_failure_mid_import_rolls_back_only_uncommitted_batch_and_retry_completes(db, erp_world, monkeypatch):
    monkeypatch.setattr(sync_service, "IMPORT_BATCH_SIZE", 2)
    w, tid = erp_world, erp_world["tenant"].id
    rows = [(p.external_erp_id, p.name, float(p.base_price)) for p in w["products"]]
    rows[1] = ("E-1", "ERP 1", 111.0)   # dávka 1 (E-0, E-1) — commitne se
    rows[2] = ("E-2", "ERP 2", 122.0)   # dávka 2 (E-2, E-3) — E-3 selže -> celá dávka rollback
    rows[3] = ("E-3", "ERP 3", None)    # neplatná cena -> TypeError při výpočtu změny
    failed = sync_service.run_sync(db, w["integ"], _Feed(rows))
    assert failed.status.value == "FAILED" and failed.errors >= 1
    db.expire_all()
    by_ext = {p.external_erp_id: p for p in db.query(Product).filter(Product.tenant_id == tid)}
    assert float(by_ext["E-1"].base_price) == 111.0            # commitnutá dávka platí
    assert float(by_ext["E-2"].base_price) == 102.0            # rozpracovaná dávka zahozena
    assert db.query(ProductPrice).filter(ProductPrice.product_id == by_ext["E-2"].id).count() == 0
    jobs = _erp_jobs(db, tid)
    assert sorted(jobs.values()) == [sorted(w["devices"][by_ext["E-1"].id])]  # změna E-1 má svůj job
    assert {i for c in w["sent"] for _j, i in c}  # a ten je dispatchnutý i po pozdější chybě
    # retry s opraveným feedem dokončí zbytek, E-1 je idempotentní (žádná druhá historie/job)
    rows[3] = ("E-3", "ERP 3", 103.0)
    ok = sync_service.run_sync(db, w["integ"], _Feed(rows))
    assert ok.status.value == "SUCCESS" and ok.price_changes == 1
    db.expire_all()
    assert float(db.get(Product, by_ext["E-2"].id).base_price) == 122.0
    assert db.query(ProductPrice).filter(ProductPrice.product_id == by_ext["E-1"].id).count() == 1
    assert len(_erp_jobs(db, tid)) == 2


# ============================================================================ F. render retention

def _render(db, tenant, device, tv, product, when):
    r = ESLRender(tenant_id=tenant.id, esl_device_id=device.id, template_version_id=tv.id, product_id=product.id,
                  image_format="PNG", image_base64="iVBORw0KGgo" + "A" * 200, rendered_data={"t": 1})
    r.created_at = when
    db.add(r)
    db.flush()
    return r


def _item(db, tenant, device, render, status, when):
    job = ESLUpdateJob(tenant_id=tenant.id, status=status, requested_at=when)
    db.add(job)
    db.flush()
    item = ESLUpdateJobItem(tenant_id=tenant.id, job_id=job.id, esl_device_id=device.id, render_id=render.id,
                            status=status)
    db.add(item)
    db.flush()
    item.updated_at = when
    return item


def test_render_retention_protects_current_confirmed_pending_and_recent_failures(db):
    w = _world(db, "p2d-rend")
    t = w["tenant"]
    now = datetime.now(timezone.utc)
    old = now - timedelta(days=200)
    tpl = ESLTemplate(tenant_id=t.id, name="R", role="BASIC", display_width=296, display_height=128, is_active=True)
    db.add(tpl)
    db.flush()
    tv = ESLTemplateVersion(tenant_id=t.id, template_id=tpl.id, version=1, is_published=True, elements=[])
    p = Product(tenant_id=t.id, name="R", base_price=1, currency="CZK")
    d = ESLDevice(tenant_id=t.id, hardware_id=f"R-{uuid.uuid4().hex[:8]}", adapter_type="simulator")
    db.add_all([tv, p, d])
    db.flush()
    r = {k: _render(db, t, d, tv, p, old + timedelta(days=i)) for i, k in enumerate(
        ("eligible_1", "eligible_2", "confirmed", "retrying", "failed_recent", "failed_old"))}
    r["newest"] = _render(db, t, d, tv, p, now - timedelta(days=1))
    r["recent"] = _render(db, t, d, tv, p, now - timedelta(days=2))
    _item(db, t, d, r["confirmed"], JobStatus.SUCCESS, old + timedelta(days=2))
    _item(db, t, d, r["eligible_2"], JobStatus.SUCCESS, old + timedelta(days=1))  # starší SUCCESS -> nechráněný
    _item(db, t, d, r["retrying"], JobStatus.RETRYING, old)
    _item(db, t, d, r["failed_recent"], JobStatus.FAILED, now - timedelta(days=3))
    _item(db, t, d, r["failed_old"], JobStatus.FAILED, old)
    db.commit()

    assert settings.RENDER_RETENTION_ENABLED is False  # vypnuto ve výchozím stavu
    dry = prune_render_images(db, retention_days=30, failed_keep_days=30, tenant_id=t.id)
    assert dry["mode"] == "dry-run" and dry["eligible_renders"] == 3  # eligible_1, eligible_2, failed_old
    with pytest.raises(PermissionError):
        prune_render_images(db, retention_days=30, failed_keep_days=30, tenant_id=t.id, dry_run=False)
    db.expire_all()
    assert db.query(ESLRender).filter(ESLRender.esl_device_id == d.id, ESLRender.image_base64.is_(None)).count() == 0

    done = prune_render_images(db, retention_days=30, failed_keep_days=30, tenant_id=t.id, dry_run=False,
                               force_enabled=True, batch_size=2)
    assert done["pruned_renders"] == 3 and done["batches"] == 2
    db.expire_all()
    cleared = {k for k, v in r.items() if db.get(ESLRender, v.id).image_base64 is None}
    assert cleared == {"eligible_1", "eligible_2", "failed_old"}
    assert db.query(ESLRender).filter(ESLRender.esl_device_id == d.id).count() == 8  # žádný řádek nesmazán
    assert db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.render_id == r["failed_old"].id).count() == 1
    again = prune_render_images(db, retention_days=30, failed_keep_days=30, tenant_id=t.id)
    assert again["eligible_renders"] == 0  # idempotentní


def test_render_retention_rejects_too_short_windows(db):
    for kwargs in ({"retention_days": 1}, {"failed_keep_days": 6}):
        with pytest.raises(ValueError):
            prune_render_images(db, **kwargs)
