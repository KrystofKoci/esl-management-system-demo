"""
INTEGRAČNÍ TEST B — SPRÁVA UŽIVATELŮ A ROLÍ přes REÁLNÉ HTTP API.

Stejný `call()` helper jako `test_rbac_integration.py` / `test_device_timeline_actor_integration.py`.

Předpoklad: `docker compose up` běží (minimálně `db`, `redis`, `backend`).

Spustit uvnitř backend kontejneru:
    docker compose exec backend python test_user_management_integration.py
"""
import json
import sys
import uuid
import urllib.request
import urllib.error

BASE = "http://localhost:8000"
TENANT_SLUG = "demo"
ADMIN_EMAIL = "admin@demo.example"
ADMIN_PASSWORD = "ChangeMe123!"


def call(method, path, body=None, token=None):
    url = f"{BASE}{path}"
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("Content-Type", "application/json")
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    try:
        with urllib.request.urlopen(req) as resp:
            raw = resp.read()
            return resp.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as e:
        raw = e.read()
        return e.code, (json.loads(raw) if raw else None)


def expect(condition, message):
    if not condition:
        print(f"[FAIL] {message}")
        sys.exit(1)
    print(f"[OK] {message}")


def main():
    # 1) Přihlásit ADMINa.
    status, body = call("POST", "/api/auth/login", {"tenant_slug": TENANT_SLUG, "email": ADMIN_EMAIL, "password": ADMIN_PASSWORD})
    expect(status == 200, "ADMIN login")
    admin_token = body["access_token"]

    status, roles = call("GET", "/api/roles", token=admin_token)
    expect(status == 200, "GET /api/roles")
    role_by_name = {r["name"]: r for r in roles}
    expect("READ_ONLY" in role_by_name and "STORE_OPERATOR" in role_by_name, "READ_ONLY i STORE_OPERATOR role existují")

    # 2) Vytvořit nového uživatele + 3) přiřadit mu VIEWER (READ_ONLY).
    new_email = f"um-integration-{uuid.uuid4().hex[:8]}@demo.example"
    new_password = "IntegrationPass123!"
    status, created = call(
        "POST", "/api/users",
        {"email": new_email, "password": new_password, "full_name": "UM Integration User", "role_id": role_by_name["READ_ONLY"]["id"]},
        token=admin_token,
    )
    expect(status == 201, "POST /api/users vytvoří uživatele s rolí READ_ONLY")
    user_id = created["id"]

    # 4) Přihlásit nového uživatele.
    status, body = call("POST", "/api/auth/login", {"tenant_slug": TENANT_SLUG, "email": new_email, "password": new_password})
    expect(status == 200, "Nový uživatel se přihlásí")
    user_token = body["access_token"]

    # 5) Ověřit read access.
    status, _ = call("GET", "/api/esl", token=user_token)
    expect(status == 200, "READ_ONLY: čtení ESL seznamu funguje")
    status, products = call("GET", "/api/products", token=admin_token)
    expect(status == 200 and len(products) > 0, "GET /api/products (jako admin, pro dohledání testovacího produktu)")
    product = products[0]

    # 6) Ověřit write -> 403.
    status, _ = call(
        "POST", f"/api/products/{product['id']}/price",
        {"new_price": 1, "currency": product["currency"], "source": "MANUAL"}, token=user_token,
    )
    expect(status == 403, "READ_ONLY: změna ceny zamítnuta (403)")

    # 7) ADMIN změní roli na STORE_OPERATOR.
    status, updated = call(
        "PATCH", f"/api/users/{user_id}", {"role_id": role_by_name["STORE_OPERATOR"]["id"]}, token=admin_token,
    )
    expect(status == 200 and updated["role"]["name"] == "STORE_OPERATOR", "ADMIN změní roli uživatele na STORE_OPERATOR")

    # 8) Ověřit nové permissions — starý token nese jen user_id/tenant_id (ne roli),
    # takže `get_current_user` na každý request dohledává AKTUÁLNÍ roli z DB —
    # nové oprávnění se tedy projeví okamžitě, bez nutnosti nového loginu.
    status, page = call("GET", "/api/esl", token=admin_token)
    devices = page["items"] if status == 200 else []
    expect(status == 200 and len(devices) > 0, "GET /api/esl (admin, pro dohledání testovacího zařízení)")
    device = devices[0]

    # 8a) Role a store access jsou nezávislá pole (viz app/models/auth.py::user_stores) —
    # změna role na STORE_OPERATOR sama o sobě NEPŘIDĚLUJE přístup k žádné prodejně
    # (require_store_access, app/core/deps.py, by jinak správně vrátil 403). Admin proto
    # musí přes existující `PATCH /api/users/{id}` (store_ids) explicitně přidělit přístup
    # ke stejné prodejně, ve které je testovací zařízení — stejný tenant, žádný nový
    # mechanismus, tenant isolation zachována (`_get_tenant_stores` filtruje na
    # current.tenant_id v users.py).
    expect(device["store_id"] is not None, "Testovací zařízení má nastavenou prodejnu (viz app/seed.py)")
    status, granted = call(
        "PATCH", f"/api/users/{user_id}", {"store_ids": [device["store_id"]]}, token=admin_token,
    )
    expect(status == 200, "ADMIN přidělí STORE_OPERATOR přístup k prodejně testovacího zařízení")

    status, _ = call("POST", f"/api/esl/{device['id']}/assign", {"product_id": product["id"]}, token=user_token)
    expect(status == 200, "STORE_OPERATOR (po změně role + store access): assign teď funguje")
    status, _ = call(
        "POST", f"/api/products/{product['id']}/price",
        {"new_price": 1, "currency": product["currency"], "source": "MANUAL"}, token=user_token,
    )
    expect(status == 403, "STORE_OPERATOR: změna ceny STÁLE zamítnuta (nemá PRICE_WRITE)")

    # 9) ADMIN deaktivuje usera.
    status, deactivated = call("PATCH", f"/api/users/{user_id}", {"is_active": False}, token=admin_token)
    expect(status == 200 and deactivated["is_active"] is False, "ADMIN deaktivuje uživatele")

    # 10) Ověřit, že user už nemá přístup (starý token okamžitě neplatný).
    status, _ = call("GET", "/api/esl", token=user_token)
    expect(status == 401, "Deaktivovaný uživatel: starý token už nefunguje (401)")
    status, _ = call("POST", "/api/auth/login", {"tenant_slug": TENANT_SLUG, "email": new_email, "password": new_password})
    expect(status == 401, "Deaktivovaný uživatel: nové přihlášení odmítnuto (401)")

    # 11) Ověřit AuditLog actor attribution (role change i deaktivace).
    status, audit_rows = call("GET", f"/api/audit?entity_type=User&entity_id={user_id}", token=admin_token)
    expect(status == 200 and len(audit_rows) >= 2, "AuditLog obsahuje záznamy o změně role i deaktivaci")
    actions = {row["action"] for row in audit_rows}
    expect("PERMISSION_CHANGED" in actions, "AuditLog obsahuje PERMISSION_CHANGED (role change)")
    expect("USER_UPDATED" in actions, "AuditLog obsahuje USER_UPDATED (deaktivace)")
    expect(all(row["user"] for row in audit_rows), "Všechny záznamy mají vyplněného USER actora (admin, ne SYSTEM)")

    # 12) Cleanup: tento projekt cíleně NEMAŽE testovací DB řádky mezi běhy
    # (viz backend/tests/conftest.py — `db.rollback()` vrací zpět jen necommitnuté
    # změny) a žádný z existujících integračních skriptů úklid nedělá — tento
    # skript se drží stejné konvence. Testovací uživatel zůstává v DB
    # (deaktivovaný, s unikátním e-mailem díky uuid4 suffixu), stejně jako
    # testovací zařízení/produkty v ostatních integračních testech projektu.

    print("\n=== USER MANAGEMENT INTEGRATION TEST: PASS ===")


if __name__ == "__main__":
    main()
