"""8A-2B-12B: smoke IZOLOVANÉHO produkčního stacku — běží v jeho síti a mluví VÝHRADNĚ přes reverse proxy (Caddy, TLS
s lokální CA). Spouští ho scripts/prod_stack_smoke.sh; ručně:  python prod_stack_smoke.py   (proměnné SMOKE_* níže).

Ověřuje: přihlášení správce s MFA (první zápis + další přihlášení kódem), dashboard, změnu ceny doručenou na simulovanou
cenovku, hlavičky (HSTS, CSP aplikace beze změny, nosniff…), vypnutou dokumentaci API a odmítnutí těla nad limit
s hlavičkou Content-Length i bez ní (chunked). Výstup: JSON; návratový kód 0 = PASS.
"""
import json
import os
import sys
import time

import httpx
import pyotp

BASE = os.environ.get("SMOKE_BASE_URL", "https://proxy")
TENANT, EMAIL, PASSWORD = os.environ["SMOKE_TENANT"], os.environ["SMOKE_EMAIL"], os.environ["SMOKE_PASSWORD"]
client = httpx.Client(base_url=BASE, verify=os.environ.get("SMOKE_CA", "/smoke/root.crt"), timeout=30)
out, failures = {}, []


def check(name: str, condition: bool, detail=None) -> None:
    out[name] = {"ok": bool(condition), "detail": detail}
    if not condition:
        failures.append(name)


def wait(probe, seconds=120, step=2):
    deadline = time.time() + seconds
    while time.time() < deadline:
        value = probe()
        if value:
            return value
        time.sleep(step)
    return probe()


# ---- 1) přihlášení správce: heslo -> povinný zápis MFA -> tokeny; druhé přihlášení už kódem ----
first = client.post("/api/auth/login", json={"tenant_slug": TENANT, "email": EMAIL, "password": PASSWORD}).json()
check("login requires MFA enrollment for admin", first.get("mfa_enrollment_required") is True and "access_token" not in first, sorted(first))
enrollment = client.post("/api/auth/login/mfa/enroll/start", json={"mfa_token": first["mfa_token"]}).json()
totp = pyotp.TOTP(enrollment["secret"])
enrolled = client.post("/api/auth/login/mfa/enroll/confirm", json={"mfa_token": first["mfa_token"], "code": totp.now()})
check("MFA enrollment returns tokens and 10 backup codes", enrolled.status_code == 200 and len(enrolled.json().get("backup_codes", [])) == 10,
      enrolled.status_code)
second = client.post("/api/auth/login", json={"tenant_slug": TENANT, "email": EMAIL, "password": PASSWORD}).json()
wrong = client.post("/api/auth/login/mfa/verify", json={"mfa_token": second["mfa_token"], "code": "000000"}).status_code
verified = client.post("/api/auth/login/mfa/verify", json={"mfa_token": second["mfa_token"], "code": totp.at(time.time() + 30)})
check("login with TOTP (wrong code 401, right code 200)", (wrong, verified.status_code) == (401, 200), (wrong, verified.status_code))
auth = {"Authorization": f"Bearer {verified.json()['access_token']}"}

# ---- 2) dashboard ----
overview = client.get("/api/dashboard/overview", headers=auth)
check("dashboard overview", overview.status_code == 200 and "stores" in overview.json(), overview.status_code)
page = client.get("/dashboard")
check("frontend page through proxy", page.status_code == 200 and "<html" in page.text.lower(), page.status_code)

# ---- 3) změna ceny doručená na simulovanou cenovku ----
tag = str(int(time.time()))
store = client.post("/api/stores", headers=auth, json={"name": f"Smoke {tag}", "external_id": f"SMOKE-{tag}"})
product = client.post("/api/products", headers=auth, json={"name": f"Smoke produkt {tag}", "ean": f"85999{tag[-8:]}", "base_price": 19.9})
device = client.post("/api/esl", headers=auth, json={"hardware_id": f"SMOKE-{tag}", "store_id": store.json().get("id")})
check("store, product and simulated label created", (store.status_code, product.status_code, device.status_code) == (201, 201, 201),
      (store.status_code, product.status_code, device.status_code, device.text[:200]))
if not failures:
    device_id, product_id = device.json()["id"], product.json()["id"]
    assigned = client.post(f"/api/esl/{device_id}/assign", headers=auth, json={"product_id": product_id})

    def shown(price: float):
        row = client.get(f"/api/esl/{device_id}", headers=auth).json()
        return row if row.get("actual_price") == price and row.get("sync_status") == "IN_SYNC" else None

    initial = wait(lambda: shown(19.9))
    changed = client.post(f"/api/products/{product_id}/price", headers=auth, json={"new_price": 24.9, "currency": "CZK"})
    final = wait(lambda: shown(24.9))
    last = client.get(f"/api/esl/{device_id}", headers=auth).json()
    check("price change delivered to the label", assigned.status_code == 200 and bool(initial) and changed.status_code == 200 and bool(final),
          {"assign": assigned.status_code, "initial": bool(initial), "change": changed.status_code, "final": bool(final),
           "last": {k: last.get(k) for k in ("actual_price", "desired_price", "sync_status", "status")}})

# ---- 4) hlavičky ----
headers = {k.lower(): v for k, v in client.get("/login").headers.items()}
csp = headers.get("content-security-policy", "")
script_src = next((part.strip() for part in csp.split(";") if part.strip().startswith("script-src")), "")
hsts = headers.get("strict-transport-security", "")
check("HSTS on HTTPS responses", "max-age=" in hsts and "max-age=0" not in hsts, hsts)
check("frontend CSP from the application passes the proxy unchanged",
      "'nonce-" in script_src and "unsafe-inline" not in script_src and "unsafe-eval" not in script_src and "frame-ancestors 'none'" in csp, script_src)
check("frontend security headers", headers.get("x-content-type-options") == "nosniff" and headers.get("x-frame-options") == "DENY"
      and headers.get("referrer-policy") == "strict-origin-when-cross-origin" and "server" not in headers, None)
api = {k.lower(): v for k, v in client.get("/api/health").headers.items()}
check("API headers (CSP default-src none, no-store, HSTS)", "default-src 'none'" in api.get("content-security-policy", "")
      and api.get("cache-control") == "no-store" and "max-age=" in api.get("strict-transport-security", ""), api.get("content-security-policy"))
check("API documentation disabled", [client.get(path).status_code for path in ("/docs", "/redoc", "/openapi.json")] == [404, 404, 404], None)
plain = httpx.get(BASE.replace("https://", "http://") + "/login", follow_redirects=False)
check("HTTP redirects to HTTPS", plain.status_code in (301, 308) and plain.headers.get("location", "").startswith("https://"), plain.status_code)

# ---- 5) tělo nad limit: s Content-Length i bez (chunked) ----
declared = client.post("/api/auth/login", content=b"x" * (2 * 1024 * 1024), headers={"Content-Type": "application/json"})


def chunks():
    for _ in range(2048):
        yield b"x" * 1024


try:
    chunked = client.post("/api/auth/login", content=chunks(), headers={"Content-Type": "application/json"}).status_code
except httpx.HTTPError as error:                        # proxy smí spojení po překročení limitu i zavřít
    chunked = f"closed ({type(error).__name__})"
check("oversized body rejected with Content-Length", declared.status_code == 413, declared.status_code)
check("oversized body rejected without Content-Length (chunked)", chunked == 413 or str(chunked).startswith("closed"), chunked)
small = client.post("/api/auth/login", json={"tenant_slug": TENANT, "email": "nikdo@example.com", "password": "x" * 12})
check("normal request still works after rejections", small.status_code == 401, small.status_code)

print(json.dumps({"verdict": "FAIL" if failures else "PASS", "failed": failures, "checks": out}, ensure_ascii=False, indent=1))
sys.exit(1 if failures else 0)
