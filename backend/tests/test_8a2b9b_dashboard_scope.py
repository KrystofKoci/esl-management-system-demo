"""
8A-2B-9B — dashboard podle rozsahu uživatele.
MÓD Z ROZSAHU · GROUP_BY BEZ ÚNIKU · SOUČTY (skupiny == celek, skupina == její prodejny, čítač == seznam) ·
„ZOBRAZIT JAKO“ · KONSTANTNÍ SQL · FILTR REGION / CITY · „CO ČEKÁ A PROČ“ · SELHÁNÍ RENDERU V SOUHRNU
Spouštění: `docker compose exec backend python -m pytest tests/test_8a2b9b_dashboard_scope.py -v`
"""
import dataclasses
import uuid
from decimal import Decimal
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text

from app.db.session import engine
from app.main import app
from app.models.auth import RoleName
from app.models.esl import TemplateRole
from app.models.store import Store
from app.models.store_summary import COUNTERS
from app.services import artifact_service, dashboard_scope
from app.services import store_summary_service as service
from perf.dispatcher import SqlCount
from test_8a2b5_display_state import _update
from test_8a2b9_store_summary import EXPECTED, scaled, world  # noqa: F401 — sdílené fixtury
from test_process_job_item_effective_pricing import _device as _business_device
from test_process_job_item_effective_pricing import _product, _template
from test_recovery_2 import _auth, _user

client = TestClient(app, raise_server_exceptions=False)
NONE = service.UNASSIGNED_KEY


def _get(path: str, headers: dict, **params):
    response = client.get(path, headers=headers, params=params)
    assert response.status_code == 200, (path, params, response.status_code, response.text)
    return response.json()


@pytest.fixture()
def site(db, world):  # noqa: F811
    """Svět z 8A-2B-9 (prodejny A, B, C + zařízení bez prodejny + cizí tenant) rozšířený o regiony, prodejnu D
    a uživatele všech rozsahů: admin (síť), oblastní vedoucí (A, B, C), obsluha (A), read-only (B), bez prodejny."""
    world.a.region, world.a.city = "Sever", "Liberec"
    world.b.region, world.b.city = "Jih", "Brno"
    world.c.region, world.c.city = "  ", ""                     # prázdné / mezery = Nezařazeno
    d = Store(tenant_id=world.tenant.id, name="S9 D", city="Liberec", region="Sever")
    db.add(d)
    db.commit()
    service.recompute(db)
    users = {
        "admin": _user(db, world.tenant, RoleName.TENANT_ADMIN),
        "area": _user(db, world.tenant, RoleName.STORE_MANAGER, [world.a, world.b, world.c]),
        "operator": _user(db, world.tenant, RoleName.STORE_OPERATOR, [world.a]),
        "readonly": _user(db, world.tenant, RoleName.READ_ONLY, [world.b]),
        "nobody": _user(db, world.tenant, RoleName.STORE_MANAGER),
    }
    return SimpleNamespace(world=world, a=world.a, b=world.b, c=world.c, d=d, other_store=world.other_store,
                           headers={name: _auth(user) for name, user in users.items()}, stranger=world.headers.other)


# ======================================================================================== MÓD Z ROZSAHU

@pytest.mark.parametrize("role,mode,count,listed", [
    ("admin", "NETWORK", None, None), ("area", "AREA", 3, ["S9 A", "S9 B", "S9 C"]),
    ("operator", "STORE", 1, ["S9 A"]), ("readonly", "STORE", 1, ["S9 B"]), ("nobody", "EMPTY", 0, None),
])
def test_mode_follows_the_existing_store_scope(site, role, mode, count, listed):
    headers = site.headers[role]
    me = _get("/api/auth/me", headers)
    assert (me["dashboard_mode"], me["store_count"]) == (mode, count)
    overview = _get("/api/dashboard/overview", headers)
    assert overview["mode"] == overview["scope"]["mode"] == mode and overview["scope"]["viewing_as"] is None
    assert overview["group_by"] == "none" and overview["groups"] == []
    names = [store["name"] for store in overview["scope"]["stores"]] if overview["scope"]["stores"] else None
    assert names == listed
    assert overview["scope"]["store_count"] == overview["stores"]["total"] == (4 if mode == "NETWORK" else count)
    if mode == "EMPTY":
        assert overview["esl_total"] == 0 and overview["unresolved_events"] == 0 and overview["counters"]["device_total"] == 0
    if role == "operator":
        assert {key: overview["counters"][key] for key in EXPECTED["a"]} == EXPECTED["a"]
        assert overview["links"]["open_incidents"]["params"]["store_id"] == str(site.a.id)   # odkazy míří na JEHO prodejnu


def test_mode_is_derived_from_scope_size_only():
    assert [dashboard_scope.mode_of(ids) for ids in (None, set(), {1}, {1, 2}, set(range(200)))] == [
        "NETWORK", "EMPTY", "STORE", "AREA", "AREA"]
    assert dashboard_scope.MODES == ("NETWORK", "AREA", "STORE", "EMPTY")


# ======================================================================================== GROUP_BY

def _groups(headers, by) -> dict:
    return {group["key"]: group for group in _get("/api/dashboard/overview", headers, group_by=by)["groups"]}


def test_group_by_shows_only_groups_and_numbers_inside_the_scope(site):
    """Žádný únik: skupina, ve které uživatel nemá prodejnu, neexistuje; čísla skupiny jsou jen z jeho prodejen."""
    admin = _groups(site.headers["admin"], "region")
    assert set(admin) == {"Sever", "Jih", NONE} and admin[NONE]["label"] == "Nezařazeno"
    assert (admin["Sever"]["stores"]["total"], admin["Jih"]["stores"]["total"], admin[NONE]["stores"]["total"]) == (2, 1, 1)
    assert admin["Sever"]["counters"]["device_total"] == EXPECTED["a"]["device_total"]       # D je prázdná

    readonly = _groups(site.headers["readonly"], "region")                                   # jen prodejna B
    assert set(readonly) == {"Jih"} and readonly["Jih"]["stores"]["total"] == 1
    assert {key: readonly["Jih"]["counters"][key] for key in EXPECTED["b"]} == EXPECTED["b"]
    operator = _groups(site.headers["operator"], "region")                                   # jen A: region Sever BEZ D
    assert set(operator) == {"Sever"} and operator["Sever"]["stores"]["total"] == 1
    assert operator["Sever"]["counters"] == admin["Sever"]["counters"]                       # D nic nepřidává, ale ani se nepočítá
    area = _groups(site.headers["area"], "region")
    assert (area["Sever"]["stores"]["total"], set(area)) == (1, {"Sever", "Jih", NONE})      # D do oblasti nepatří
    assert _groups(site.headers["nobody"], "region") == {}
    assert set(_groups(site.headers["operator"], "city")) == {"Liberec"}
    assert set(_groups(site.headers["admin"], "city")) == {"Liberec", "Brno", NONE}
    assert _groups(site.stranger, "region").keys() == {NONE}                                 # cizí tenant: jen své
    assert client.get("/api/dashboard/overview", headers=site.headers["admin"], params={"group_by": "tenant"}).status_code == 422
    # Seznam prodejen se stejným filtrem: region mimo rozsah je prostě prázdný (žádný 403 / 404 oracle).
    for role, region, total in (("operator", "Jih", 0), ("operator", "Sever", 1), ("readonly", "Sever", 0),
                                ("admin", "Sever", 2), ("admin", NONE, 1), ("area", NONE, 1), ("nobody", "Sever", 0)):
        page = _get("/api/stores/summary", site.headers[role], region=region)
        assert (page["total"], len(page["items"])) == (total, total), (role, region)
    assert _get("/api/stores/summary", site.headers["admin"], city="Liberec")["total"] == 2
    assert _get("/api/stores/summary", site.headers["admin"], city=NONE)["total"] == 1
    item = _get("/api/stores/summary", site.headers["admin"], region="Jih")["items"][0]
    assert (item["store_name"], item["region"], item["city"]) == ("S9 B", "Jih", "Brno")


@pytest.mark.parametrize("role", ["admin", "area", "operator", "readonly"])
@pytest.mark.parametrize("by", ["region", "city"])
def test_groups_add_up_to_the_whole_and_to_their_stores(site, role, by):
    headers = site.headers[role]
    overview = _get("/api/dashboard/overview", headers, group_by=by)
    groups = overview["groups"]
    # Součet skupin == celek (bloky prodejen); čítače zařízení se liší jen o zařízení BEZ prodejny (vidí je jen admin).
    for key in ("total", "healthy", "degraded", "offline", "unknown", "exceptions"):
        assert sum(group["stores"][key] for group in groups) == overview["stores"][key], key
    storeless = len(site.world.storeless) if role == "admin" else 0
    for name in COUNTERS:
        extra = storeless if name == "device_total" else None
        total = sum(group["counters"][name] for group in groups)
        if extra is None:
            assert total <= overview["counters"][name] and (role == "admin" or total == overview["counters"][name]), name
        else:
            assert total + extra == overview["counters"][name], name
    # Čítač skupiny == součet jejích prodejen (seznam se stejným filtrem) a blok skupiny == počet řádků seznamu.
    for group in groups:
        page = _get("/api/stores/summary", headers, **{by: group["key"]}, limit=200)
        assert page["total"] == group["stores"]["total"] == len(page["items"])
        for name in COUNTERS:
            assert sum(item[name] for item in page["items"]) == group["counters"][name], (group["key"], name)
        assert sum(1 for item in page["items"] if item["is_exception"]) == group["stores"]["exceptions"]
        assert _get("/api/stores/summary", headers, **{by: group["key"]}, exceptions_only=True)["total"] == group["stores"]["exceptions"]


@pytest.mark.parametrize("role,store", [("operator", "a"), ("readonly", "b")])
def test_store_view_counters_equal_the_lists_they_link_to(site, role, store):
    headers = site.headers[role]
    overview = _get("/api/dashboard/overview", headers)
    detail = _get(f"/api/stores/{getattr(site, store).id}/summary", headers)
    for name, link in overview["links"].items():
        total = _get(link["endpoint"], headers, **link["params"], limit=1)["total"]
        assert total == overview["counters"][name] == detail[name], (name, link)
    waiting = _get("/api/esl", headers, attention=True, with_waiting=True, limit=200)
    states = overview["counters"]
    assert waiting["total"] == (states["device_failed"] + states["device_drift"] + states["device_pending"]
                                + states["device_unconfirmed"])
    assert all(item["display_sync_state"] in ("FAILED", "DRIFT", "PENDING", "UNCONFIRMED") for item in waiting["items"])
    if store == "b":                                       # „Co čeká a proč“: čekající operace nesou důvod
        reasons = sorted(item["waiting_operation"]["normalized_failure"] for item in waiting["items"] if item["waiting_operation"])
        assert reasons == ["GATEWAY_UNREACHABLE", "GATEWAY_UNREACHABLE", "RATE_LIMITED"]


# ======================================================================================== „ZOBRAZIT JAKO“

def test_view_as_store_is_admin_only_read_only_and_tenant_scoped(db, site):
    admin = site.headers["admin"]
    as_a = _get("/api/dashboard/overview", admin, as_store=str(site.a.id), group_by="region")
    own = _get("/api/dashboard/overview", site.headers["operator"], group_by="region")       # obsluha prodejny A
    assert as_a["mode"] == "STORE" and as_a["scope"]["viewing_as"] == str(site.a.id)
    assert [store["name"] for store in as_a["scope"]["stores"]] == ["S9 A"]
    for key in ("stores", "esl", "gateways", "counters", "links", "groups", "open_incidents", "esl_total", "esl_online"):
        assert as_a[key] == own[key], key                  # admin vidí přesně to, co obsluha té prodejny
    assert as_a["unresolved_events"] == own["unresolved_events"] == EXPECTED["a"]["open_incidents"]
    # Bez parametru je admin zpět v pohledu sítě; /me se parametrem nemění.
    assert _get("/api/dashboard/overview", admin)["mode"] == "NETWORK"
    assert _get("/api/auth/me", admin)["dashboard_mode"] == "NETWORK"

    # Jiná role -> 403 (i na VLASTNÍ prodejnu: parametr je jen pro správce), bez ohledu na to, zda prodejna existuje.
    for role in ("area", "operator", "readonly", "nobody"):
        for store_id in (site.a.id, site.b.id, site.other_store.id, uuid.uuid4()):
            response = client.get("/api/dashboard/overview", headers=site.headers[role], params={"as_store": str(store_id)})
            assert response.status_code == 403, (role, response.text)
    # Cizí tenant a neexistující prodejna -> stejné 404.
    foreign = client.get("/api/dashboard/overview", headers=admin, params={"as_store": str(site.other_store.id)})
    missing = client.get("/api/dashboard/overview", headers=admin, params={"as_store": str(uuid.uuid4())})
    assert (foreign.status_code, missing.status_code) == (404, 404) and foreign.json() == missing.json()
    assert client.get("/api/dashboard/overview", headers=admin, params={"as_store": "x"}).status_code == 422
    assert client.get("/api/dashboard/overview", headers=site.stranger, params={"as_store": str(site.a.id)}).status_code == 404

    # Jen čtení: žádný zápis do DB, žádný auditní záznam.
    with SqlCount(engine) as sql:
        _get("/api/dashboard/overview", admin, as_store=str(site.a.id), group_by="city")
    writes = [s for s in sql.statements if s.lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE"))]
    assert writes == []


# ======================================================================================== POČET SQL

def test_overview_sql_count_does_not_depend_on_stores_or_devices(db, scaled):  # noqa: F811
    """3 vs 150 prodejen (4 zařízení na prodejnu), bez seskupení i s ním: stejný počet dotazů, nic nad zařízeními."""
    counts = {}
    for stores in (3, 150):
        site_ = scaled(stores)
        service.recompute(db)
        first = db.execute(text("SELECT id FROM stores WHERE tenant_id = :t ORDER BY name LIMIT 1"),
                           {"t": site_.topology.tenant_id}).scalar()
        db.rollback()
        for label, params in (("none", {}), ("region", {"group_by": "region"}), ("city", {"group_by": "city"}),
                              ("as_store", {"as_store": str(first), "group_by": "region"})):
            with SqlCount(engine) as sql:
                body = _get("/api/dashboard/overview", site_.headers, **params)
            counts[(label, stores)] = len(sql.statements)
            assert not [s for s in sql.statements if "esl_devices" in s or "hardware_operations" in s], label
            assert body["stores"]["total"] == (1 if label == "as_store" else stores)
            if label in ("region", "city"):
                assert sum(group["stores"]["total"] for group in body["groups"]) == stores
    for label in ("none", "region", "city", "as_store"):
        assert counts[(label, 3)] == counts[(label, 150)], counts
    assert counts[("region", 150)] == counts[("none", 150)] + 1           # seskupení = jeden dotaz navíc
    assert counts[("city", 150)] == counts[("region", 150)]


# ======================================================================================== SELHÁNÍ RENDERU V SOUHRNU

def test_render_failure_is_counted_in_the_store_summary_and_shows_its_reason(db, tenant, store, monkeypatch):
    """Příprava 6: obsah, který nejde vykreslit (zařízení FAILED bez operace), je v souhrnu prodejny jako
    device_failed, prodejna je výjimka a seznam ESL ukazuje důvod."""
    from app.services import esl_update_service as updates
    _template(db, tenant, "BASIC", TemplateRole.BASIC.value)
    product = _product(db, tenant, base_price=Decimal("20.00"), name="Mléko")
    device = _business_device(db, tenant, product=product, store=store)
    real = updates.resolve_render_decision

    def zero_price(*args, **kwargs):
        pricing, template_version, background, fingerprint = real(*args, **kwargs)
        return dataclasses.replace(pricing, effective_price=Decimal("0.00")), template_version, background, fingerprint

    monkeypatch.setattr(updates, "resolve_render_decision", zero_price)
    artifact_service.forget()
    item = _update(db, SimpleNamespace(tenant=tenant, device=device))
    assert item.hardware_operation_id is None and device.display_sync_state == "FAILED"
    service.recompute(db)
    headers = _auth(_user(db, tenant, RoleName.STORE_MANAGER, [store]))
    overview = _get("/api/dashboard/overview", headers)
    assert overview["mode"] == "STORE" and overview["counters"]["device_failed"] == 1 and overview["esl"]["failed"] == 1
    assert overview["stores"]["exceptions"] == 1
    summary = _get(f"/api/stores/{store.id}/summary", headers)
    assert summary["device_failed"] == 1 and summary["is_exception"] is True
    link = overview["links"]["device_failed"]
    failed = _get(link["endpoint"], headers, **link["params"])
    assert failed["total"] == 1 and failed["items"][0]["id"] == str(device.id)
    assert "PRICE_MISSING" in failed["items"][0]["last_error"] and "Cenovku nelze vykreslit" in failed["items"][0]["last_error"]
    waiting = _get("/api/esl", headers, attention=True, with_waiting=True)
    assert [row["id"] for row in waiting["items"]] == [str(device.id)] and waiting["items"][0]["waiting_operation"] is None
