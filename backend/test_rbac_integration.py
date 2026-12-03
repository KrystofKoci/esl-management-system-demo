"""
INTEGRAČNÍ TEST A — RBAC / OPRÁVNĚNÍ přes REÁLNÉ HTTP API.

Stejný princip a stejný `call()` helper jako `test_device_timeline_actor_integration.py`
(urllib, žádné externí HTTP knihovny) — na rozdíl od něj ale NEPOTŘEBUJE čekat na
celery_beat/celery_worker (žádná automatická akce se netestuje), takže běží
v řádu sekund, ne minut.

Předpoklad: `docker compose up` běží (minimálně `db`, `redis`, `backend`).

Spustit uvnitř backend kontejneru:
    docker compose exec backend python test_rbac_integration.py
"""
import json
import sys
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
    # 1) ADMIN login (seedovaný účet, viz app/seed.py)
    status, body = call("POST", "/api/auth/login", {"tenant_slug": TENANT_SLUG, "email": ADMIN_EMAIL, "password": ADMIN_PASSWORD})
    expect(status == 200, "ADMIN login")
    admin_token = body["access_token"]

    # Najdi READ_ONLY roli tohoto tenantu (pro vytvoření VIEWERa).
    status, roles = call("GET", "/api/roles", token=admin_token)
    expect(status == 200, "GET /api/roles jako ADMIN")
    viewer_role = next((r for r in roles if r["name"] == "READ_ONLY"), None)
    expect(viewer_role is not None, "READ_ONLY role existuje v tenantu")

    # 2) Vytvoř VIEWERa
    viewer_email = "rbac-integration-viewer@demo.example"
    status, body = call(
        "POST", "/api/users",
        {"email": viewer_email, "password": "ViewerPass123!", "full_name": "RBAC Integration Viewer", "role_id": viewer_role["id"]},
        token=admin_token,
    )
    expect(status in (201, 409), "POST /api/users (VIEWER) — 201 nově, nebo 409 pokud test běžel dřív")
    if status == 409:
        # Test už dřív běžel — dohledej existující účet přes GET /api/users.
        status, users = call("GET", "/api/users", token=admin_token)
        expect(status == 200, "GET /api/users pro dohledání existujícího VIEWERa")
        existing = next(u for u in users if u["email"] == viewer_email)
        # Ujisti se, že je aktivní a má READ_ONLY (předchozí běh mohl testovat deaktivaci jinde).
        call("PATCH", f"/api/users/{existing['id']}", {"is_active": True, "role_id": viewer_role["id"]}, token=admin_token)

    status, body = call("POST", "/api/auth/login", {"tenant_slug": TENANT_SLUG, "email": viewer_email, "password": "ViewerPass123!"})
    expect(status == 200, "VIEWER login")
    viewer_token = body["access_token"]

    # Potřebujeme existující produkt a ESL zařízení ze seedu.
    status, products = call("GET", "/api/products", token=admin_token)
    expect(status == 200 and len(products) > 0, "GET /api/products vrací seedovaná data")
    product = products[0]

    status, page = call("GET", "/api/esl", token=admin_token)
    devices = page["items"] if status == 200 else []
    expect(status == 200 and len(devices) > 0, "GET /api/esl vrací seedovaná data")
    device = devices[0]

    # 3) ADMIN provede povolenou změnu ceny.
    price_before = product["base_price"]
    new_price = round(price_before + 1, 2)
    status, _ = call(
        "POST", f"/api/products/{product['id']}/price",
        {"new_price": new_price, "currency": product["currency"], "source": "MANUAL"}, token=admin_token,
    )
    expect(status == 200, "ADMIN: povolená změna ceny")

    # 4) VIEWER čte ESL/timeline -> OK
    status, _ = call("GET", f"/api/esl/{device['id']}", token=viewer_token)
    expect(status == 200, "VIEWER: čtení detailu ESL")
    status, _ = call("GET", f"/api/esl/{device['id']}/timeline", token=viewer_token)
    expect(status == 200, "VIEWER: čtení timeline")

    # 5) VIEWER zkusí změnit cenu -> 403
    status, _ = call(
        "POST", f"/api/products/{product['id']}/price",
        {"new_price": 999999, "currency": product["currency"], "source": "MANUAL"}, token=viewer_token,
    )
    expect(status == 403, "VIEWER: změna ceny zamítnuta (403)")

    # 6) VIEWER zkusí assign/retry -> 403
    status, _ = call("POST", f"/api/esl/{device['id']}/assign", {"product_id": product["id"]}, token=viewer_token)
    expect(status == 403, "VIEWER: assign zamítnut (403)")
    status, _ = call("POST", f"/api/esl/{device['id']}/update", token=viewer_token)
    expect(status == 403, "VIEWER: manual update zamítnut (403)")

    # 7) Ověř, že zakázaný request skutečně nic nezměnil.
    status, product_after = call("GET", f"/api/products/{product['id']}", token=admin_token)
    expect(status == 200, "GET produktu po zamítnutých requestech")
    expect(product_after["base_price"] == new_price, "Cena zůstala na hodnotě z povolené ADMIN změny, VIEWER pokus ji nezměnil")

    # 8) Ověř AuditLog USER actora u ADMIN akce.
    status, audit_rows = call("GET", f"/api/audit?entity_type=Product&entity_id={product['id']}&action=PRICE_CHANGED", token=admin_token)
    expect(status == 200 and len(audit_rows) > 0, "GET /api/audit — cenové změny produktu")
    last_change = audit_rows[0]
    expect(last_change["user"] is not None, "AuditLog PRICE_CHANGED má vyplněného USER actora (ne SYSTEM/None)")

    print("\n=== RBAC INTEGRATION TEST: PASS ===")


if __name__ == "__main__":
    main()
