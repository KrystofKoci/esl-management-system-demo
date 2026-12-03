"""
8A-2B-12A §2: ÚNIK EXISTENCE OBJEKTŮ (403/404 oracle) — jeden test přes tabulku VŠECH rout s ID objektu v cestě.

Pro každou routu se pošle stejný požadavek dvakrát: s ID, které neexistuje, a s ID skutečného objektu
  (a) CIZÍHO TENANTU (volá správce tenantu A — oprávnění má všechna, rozhoduje jen izolace tenantu),
  (b) CIZÍ PRODEJNY téhož tenantu (volají store manager, operátor a READ_ONLY prodejny A1; objekt patří prodejně A2).
Odpovědi musí být STEJNÉ: status, tělo i hlavičky (mimo ID požadavku, čas zpracování a datum). Rozdíl = klient by
z odpovědi poznal, že objekt existuje. Tabulka rout se čte z aplikace, takže nová routa je pokrytá automaticky;
druh ID bez připraveného objektu shodí test (`UNCOVERED`), aby pokrytí nemohlo potichu klesnout.
"""
import json
import re
import uuid

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text

from app.core.route_table import api_routes
from app.main import app
from app.models.auth import RoleName
from app.models.tenant import Tenant
from perf.dispatcher import seed_operations, seed_topology
from test_recovery_2 import _auth, _user

client = TestClient(app, raise_server_exceptions=False)
VOLATILE_HEADERS = {"x-request-id", "x-process-time", "date"}
# Druh ID -> tabulka. `source` (inbox) je ID provider connection.
TABLE_OF = {
    "store_id": "stores", "device_id": "esl_devices", "gateway_id": "gateways", "operation_id": "hardware_operations",
    "connection_id": "esl_provider_connections", "source": "esl_provider_connections", "product_id": "products",
    "campaign_id": "promotion_campaigns", "user_id": "users", "job_id": "esl_update_jobs", "item_id": "esl_update_job_items",
    "template_id": "esl_templates", "event_id": "system_events", "audit_id": "audit_logs", "integration_id": "integrations",
    "sync_id": "integration_syncs", "department_id": "departments", "aisle_id": "aisles", "shelf_id": "shelves",
    "position_id": "shelf_positions", "notification_id": "notification_deliveries",
}
# Druhy, jejichž objekt patří KONKRÉTNÍ prodejně (varianta b).
STORE_BOUND = ("store_id", "device_id", "gateway_id", "operation_id", "department_id", "aisle_id", "shelf_id", "position_id",
               "event_id", "campaign_id")


def _insert(db, table: str, **columns) -> uuid.UUID:
    columns.setdefault("id", uuid.uuid4())
    names = ", ".join(columns)
    values = ", ".join(f"CAST(:{name} AS jsonb)" if isinstance(value, (dict, list)) else f":{name}" for name, value in columns.items())
    params = {name: json.dumps(value) if isinstance(value, (dict, list)) else value for name, value in columns.items()}
    db.execute(text(f"INSERT INTO {table} ({names}) VALUES ({values})"), params)
    return columns["id"]


def _enum_label(db, enum: str) -> str:
    return db.execute(text("SELECT enumlabel FROM pg_enum e JOIN pg_type t ON t.oid = e.enumtypid WHERE t.typname = :n "
                           "ORDER BY enumsortorder LIMIT 1"), {"n": enum}).scalar()


def _populate(db, tenant_id: uuid.UUID, store_id: uuid.UUID, user_id: uuid.UUID) -> None:
    """Po jednom objektu každého druhu v tenantu, navázaném na prodejnu `store_id` (kde to model umožňuje)."""
    now = "2026-01-01T00:00:00+00:00"
    device = db.execute(text("SELECT id FROM esl_devices WHERE store_id = :s LIMIT 1"), {"s": store_id}).scalar()
    _insert(db, "products", tenant_id=tenant_id, name="Oracle", short_name="O", description="", unit="ks", base_price=10,
            currency="CZK", custom_fields={})
    campaign = _insert(db, "promotion_campaigns", tenant_id=tenant_id, name=f"Oracle {uuid.uuid4().hex[:6]}", status="DRAFT",
                       starts_at=now, ends_at="2027-01-01T00:00:00+00:00", background="YELLOW", display_options={},
                       source="MANUAL", version=1)
    db.execute(text("INSERT INTO promotion_campaign_stores (campaign_id, store_id, tenant_id) VALUES (:c, :s, :t)"),
               {"c": campaign, "s": store_id, "t": tenant_id})
    job = _insert(db, "esl_update_jobs", tenant_id=tenant_id, status="FAILED", requested_at=now, reason="ORACLE")
    _insert(db, "esl_update_job_items", tenant_id=tenant_id, job_id=job, esl_device_id=device, status="FAILED", attempts=1, max_attempts=3)
    _insert(db, "esl_templates", tenant_id=tenant_id, name=f"Oracle {uuid.uuid4().hex[:6]}", display_width=296, display_height=128,
            is_active=True, role="BASIC")
    _insert(db, "system_events", tenant_id=tenant_id, timestamp=now, event_type="ESL_OFFLINE", severity="WARNING",
            message="oracle", is_resolved=False, store_id=store_id)
    _insert(db, "audit_logs", tenant_id=tenant_id, timestamp=now, action="API_REQUEST", source="MANUAL", success=True, store_id=store_id)
    integration = _insert(db, "integrations", tenant_id=tenant_id, name=f"Oracle {uuid.uuid4().hex[:6]}", type=_enum_label(db, "integrationtype"),
                          config={}, is_active=True, max_auto_price_change_percent=50.0)
    _insert(db, "integration_syncs", tenant_id=tenant_id, integration_id=integration, started_at=now,
            status=_enum_label(db, "syncstatusenum"), imported_products=0, updated_products=0, created_products=0,
            deleted_products=0, price_changes=0, errors=0, error_details=[], flagged_price_changes=[])
    department = _insert(db, "departments", tenant_id=tenant_id, store_id=store_id, name="Oracle")
    aisle = _insert(db, "aisles", tenant_id=tenant_id, department_id=department, name="Oracle")
    shelf = _insert(db, "shelves", tenant_id=tenant_id, aisle_id=aisle, name="Oracle")
    _insert(db, "shelf_positions", tenant_id=tenant_id, shelf_id=shelf, label="Oracle")
    _insert(db, "notification_deliveries", tenant_id=tenant_id, user_id=user_id, channel="IN_APP", category="HARDWARE",
            severity="WARNING", kind="INCIDENT", title="Oracle", dedupe_key=uuid.uuid4().hex, status="SENT")


def _ids(db, tenant_id: uuid.UUID, store_id: uuid.UUID | None = None) -> dict:
    """ID jednoho objektu každého druhu v tenantu (u druhů vázaných na prodejnu v prodejně `store_id`)."""
    found = {}
    for kind, table in TABLE_OF.items():
        where, params = "tenant_id = :t", {"t": tenant_id}
        if store_id is not None and kind in STORE_BOUND:
            columns = {row[0] for row in db.execute(text(
                "SELECT column_name FROM information_schema.columns WHERE table_name = :n"), {"n": table})}
            if kind == "store_id":
                where, params = "id = :s", {"s": store_id}
            elif "store_id" in columns:
                where, params = "tenant_id = :t AND store_id = :s", {"t": tenant_id, "s": store_id}
            elif kind == "campaign_id":
                where = "tenant_id = :t AND id IN (SELECT campaign_id FROM promotion_campaign_stores WHERE store_id = :s)"
                params = {"t": tenant_id, "s": store_id}
            else:                                              # aisle / shelf / position: přes oddělení prodejny
                chain = {"aisle_id": "department_id IN (SELECT id FROM departments WHERE store_id = :s)",
                         "shelf_id": "aisle_id IN (SELECT a.id FROM aisles a JOIN departments d ON d.id = a.department_id WHERE d.store_id = :s)",
                         "position_id": "shelf_id IN (SELECT sh.id FROM shelves sh JOIN aisles a ON a.id = sh.aisle_id "
                                        "JOIN departments d ON d.id = a.department_id WHERE d.store_id = :s)"}[kind]
                where, params = f"tenant_id = :t AND {chain}", {"t": tenant_id, "s": store_id}
        value = db.execute(text(f"SELECT id FROM {table} WHERE {where} LIMIT 1"), params).scalar()
        if value is not None:
            found[kind] = value
    return found


@pytest.fixture()
def oracle_world(db):
    created = []

    def tenant():
        topology = seed_topology(db, stores=2, gateways_per_store=1, prefix="test-oracle-")
        seed_operations(db, topology, per_gateway=1)
        created.append(topology.tenant_id)
        return topology

    ours, theirs = tenant(), tenant()
    db.commit()
    our_tenant, their_tenant = db.get(Tenant, ours.tenant_id), db.get(Tenant, theirs.tenant_id)
    a1, a2 = ours.store_ids
    from app.models.store import Store
    admin = _user(db, our_tenant, RoleName.TENANT_ADMIN)
    manager = _user(db, our_tenant, RoleName.STORE_MANAGER, [db.get(Store, a1)])
    readonly = _user(db, our_tenant, RoleName.READ_ONLY, [db.get(Store, a1)])
    operator = _user(db, our_tenant, RoleName.STORE_OPERATOR, [db.get(Store, a1)])
    foreign_admin = _user(db, their_tenant, RoleName.TENANT_ADMIN)
    _populate(db, ours.tenant_id, a2, admin.id)
    _populate(db, theirs.tenant_id, theirs.store_ids[0], foreign_admin.id)
    db.commit()
    yield {"admin": _auth(admin), "manager": _auth(manager), "readonly": _auth(readonly), "operator": _auth(operator), "foreign": _ids(db, theirs.tenant_id),
           "other_store": _ids(db, ours.tenant_id, a2)}
    db.rollback()
    # Úklid (8A-SCALE-2F): oba tenanti mají splatné QUEUED operace a zařízení bez produktu — globální tick dispatcheru
    # i poll by je jinak viděly v každém dalším testu. Data zůstávají (audit je append-only, objekty sdílí mnoho tabulek);
    # operace se zruší, incidenty uzavřou a tenanti deaktivují (poll i plán pollu berou jen aktivní tenanty).
    for tenant_id in created:
        db.execute(text(
            "UPDATE hardware_operations SET status = 'CANCELLED', finished_at = now(), next_attempt_at = NULL, lease_token = NULL, "
            "lease_owner = NULL, lease_expires_at = NULL WHERE tenant_id = :t "
            "AND status NOT IN ('CONFIRMED', 'FAILED', 'CANCELLED', 'SUPERSEDED', 'EXPIRED')"), {"t": tenant_id})
        db.execute(text("UPDATE system_events SET is_resolved = true, resolved_at = now() WHERE tenant_id = :t AND NOT is_resolved"),
                   {"t": tenant_id})
        db.execute(text("UPDATE tenants SET is_active = false WHERE id = :t"), {"t": tenant_id})
    db.commit()


def _routes() -> list[tuple[str, str, list[str]]]:
    rows = []
    for route in api_routes(app):
        params = [p for p in re.findall(r"{([^}:]+)", route.path) if p in TABLE_OF]
        unknown = [p for p in re.findall(r"{([^}:]+)", route.path) if p not in TABLE_OF]
        assert not unknown, f"routa {route.path} má v cestě parametr {unknown} bez záznamu v TABLE_OF"
        if params:
            rows += [(method, route.path, params) for method in sorted(route.methods - {"HEAD", "OPTIONS"})]
    return sorted(rows, key=lambda row: (row[1], row[0]))


def _call(method: str, path: str, values: dict, headers: dict):
    url = path
    for name, value in values.items():
        url = re.sub(r"{" + name + r"(:[^}]*)?}", str(value), url)
    kwargs = {"json": {}} if method in ("POST", "PUT", "PATCH") else {}
    response = client.request(method, url, headers=headers, **kwargs)
    stable = {k.lower(): v for k, v in response.headers.items() if k.lower() not in VOLATILE_HEADERS}
    return response.status_code, response.content, stable


def test_object_ids_of_another_tenant_or_store_look_exactly_like_missing_ids(oracle_world):
    routes, leaks, compared = _routes(), [], {"foreign": 0, "other_store": 0}
    assert len(routes) >= 80, f"tabulka rout je podezřele malá ({len(routes)}) — rozbalení rout selhalo?"
    kinds = {param for _method, _path, params in routes for param in params}
    uncovered = sorted(kind for kind in kinds if kind not in oracle_world["foreign"])
    assert uncovered == [], f"UNCOVERED: pro tyto druhy ID test nemá objekt cizího tenantu: {uncovered}"
    for method, path, params in routes:
        missing = {name: uuid.uuid4() for name in params}
        for variant, role in (("foreign", "admin"), ("other_store", "manager"), ("other_store", "operator"), ("other_store", "readonly")):
            known, headers = oracle_world[variant], oracle_world[role]
            if variant == "other_store" and not any(name in STORE_BOUND and name in known for name in params):
                continue
            real = {name: known.get(name, missing[name]) for name in params}
            # Nejdřív neexistující ID: případný zápis do cizího objektu by jinak změnil výchozí stav srovnání.
            expected = _call(method, path, missing, headers)
            got = _call(method, path, real, headers)
            compared[variant] += 1
            if got != expected:
                differing = sorted(k for k in set(got[2]) | set(expected[2]) if got[2].get(k) != expected[2].get(k))
                leaks.append(f"{variant} ({role}): {method} {path} -> existující {got[0]} {got[1][:120]!r} vs neexistující "
                             f"{expected[0]} {expected[1][:120]!r}" + (f" (hlavičky: {differing})" if differing else ""))
    print(f"\n[8A-2B-12A oracle] rout s ID objektu: {len(routes)}, srovnání: cizí tenant {compared['foreign']}, "
          f"cizí prodejna {compared['other_store']}, nálezů: {len(leaks)}")
    assert not leaks, "\n" + "\n".join(leaks)
