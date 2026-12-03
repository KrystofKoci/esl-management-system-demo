"""
Integracni test DEVICE HISTORY / EVENT TIMELINE pres realne HTTP API
(vcetne noveho GET /api/esl/{device_id}/timeline), se SKUTECNE bezicim
`celery_beat` kontejnerem pro cast scenare, kterou vola jen periodicky
poll_device_states (LOW_BATTERY, ESL_OFFLINE/DEVICE_ONLINE_RECOVERED) — viz
app/services/timeline_service.py pro plnou analyzu zdroju dat.

Scenar (viz zprava k timeline implementaci, bod 13):
  1) zarizeni ONLINE + IN_SYNC (baseline assign).
  2) zmena ceny, prvni pokus SELZE (deterministicka failure injection).
  3) manualni retry -> SUCCESS.
  4) LOW_BATTERY (simulate-low-battery).
  5) OFFLINE (simulate-offline).
  6) cekej na REALNY celery_beat poll -> ESL_OFFLINE event.
  7) ONLINE (simulate-online, baterie zustava nizka).
  8) cekej na REALNY celery_beat poll -> DEVICE_ONLINE_RECOVERED + LOW_BATTERY
     event (obe najednou, viz reconcile_offline_state/reconcile_battery_state
     v jednom pruchodu poll_device_states).
  9) zavolat GET /api/esl/{device_id}/timeline (bez filtru).
 10) overit, ze obsahuje polozky ze VSECH zdroju (SystemEvent i AuditLog) a
     vsechny relevantni typy ze zadani (bod 2): ESL_ASSIGNED/ESL_CREATED,
     ESL_UPDATE_FAILED, ESL_UPDATE_SUCCEEDED (2x - baseline + retry SUCCESS),
     ESL_OFFLINE, DEVICE_ONLINE_RECOVERED, LOW_BATTERY.
 11) overit razeni (nejnovejsi prvni).
 12) overit job_id/job_item_id/attempt navazani na konkretni pokus.

DULEZITE K CASOVANI: kroky 6 a 8 kazdy cekaji na REALNY celery_beat schedule
("poll-device-states-every-5-minutes" v app/worker.py) - beh tohoto skriptu
proto muze trvat AZ ~10-12 minut. Pro rychlou zpetnou vazbu pouzijte
tests/test_device_timeline.py (pytest, bez cekani na realny cas).

Predpoklad: `docker compose up` bezi VCETNE `celery_beat`.

TEST ISOLATION (oprava "TEST-TIMELINE-* v demo dashboardu"): skript drive
volal `/api/auth/login` proti sdilenemu demo tenantu (tenant_slug="demo",
admin@demo.example) — vytvorene testovaci zarizeni/produkt a SystemEvent tak
koncily primo ve sdilenem dev prostredi (viz diagnostika "Provozni stav —
otevrene udalosti"). Skript si ted MISTO TOHO vytvori vlastni, jednorazovy
tenant (test_integration_isolation.create_isolated_tenant, vcetne minimalni
publikovane sablony potrebne pro assign/cenovy update) a na jeho konci (v
`finally`, tedy i pri selhani assertion uprostred scenare) veskera vytvorena
data uklidi (test_integration_isolation.cleanup_tenant).

Spustit uvnitr backend kontejneru:
    docker compose exec backend python test_device_timeline_integration.py
"""
import json
import time
import uuid
import urllib.request
import urllib.error

from app.db.session import SessionLocal
from test_integration_isolation import create_isolated_tenant, cleanup_tenant

BASE = "http://localhost:8000"
POLL_INTERVAL_SECONDS = 2.0
RECONCILIATION_POLL_TIMEOUT_SECONDS = 360.0  # celery_beat "poll-device-states-every-5-minutes" + rezerva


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


def latest_job_item_for_device(device_id: str):
    """Read-only diagnostika (stejny princip jako v test_offline_recovery_automatic.py):
    timeline endpoint sam o sobe job_id/item_id po zmene ceny nevraci, API
    price-change response taky ne — dohledame posledni ESLUpdateJobItem primo."""
    from app.db.session import SessionLocal
    from app.models.esl import ESLUpdateJobItem
    db = SessionLocal()
    try:
        item = (
            db.query(ESLUpdateJobItem)
            .filter(ESLUpdateJobItem.esl_device_id == uuid.UUID(device_id))
            .order_by(ESLUpdateJobItem.created_at.desc())
            .first()
        )
        return (str(item.job_id), str(item.id)) if item else (None, None)
    finally:
        db.close()


def main():
    timeline_log = []
    t_start = time.monotonic()

    def record(label):
        elapsed = round(time.monotonic() - t_start, 2)
        timeline_log.append((elapsed, label))
        print(f"  t+{elapsed:>6.2f}s  {label}")

    print("== 0) Priprav izolovany tenant (misto sdileneho demo) ==")
    isolation_db = SessionLocal()
    tenant_id, tenant_slug, email, password = create_isolated_tenant(isolation_db, label="timeline")
    print(f"OK: tenant_slug={tenant_slug}")

    try:
        print("\n== 1) Login (izolovany tenant) ==")
        status, body = call("POST", "/api/auth/login", {
            "tenant_slug": tenant_slug, "email": email, "password": password,
        })
        assert status == 200, f"Login selhal: {status} {body}"
        token = body["access_token"]
        print("OK")

        print("\n== 2) Vytvor produkt + ESL zarizeni, priraď (baseline ONLINE + IN_SYNC) ==")
        status, body = call("POST", "/api/products", {"name": f"Timeline Test {uuid.uuid4().hex[:6]}", "base_price": 40.00}, token=token)
        assert status == 201, f"{status} {body}"
        product_id = body["id"]

        hw = f"TEST-TIMELINE-{uuid.uuid4().hex[:8]}"
        status, body = call("POST", "/api/esl", {"hardware_id": hw, "adapter_type": "simulator"}, token=token)
        assert status == 201, f"{status} {body}"
        device_id = body["id"]

        status, body = call("POST", f"/api/esl/{device_id}/assign", {"product_id": product_id}, token=token)
        assert status == 200 and body["sync_status"] == "IN_SYNC", f"Baseline assign neuspel: {body}"
        print(f"OK: device_id={device_id} hardware_id={hw} status={body['status']} sync_status={body['sync_status']}")
        record("baseline ONLINE + IN_SYNC (assign)")

        _run_scenario(device_id, product_id, hw, token, t_start, timeline_log, record)
    finally:
        print("\n== Cleanup izolovaneho tenantu ==")
        failures = cleanup_tenant(isolation_db, tenant_id)
        isolation_db.close()
        if failures:
            print(f"POZOR: cleanup NEBYL uplny, zbyly kroky: {failures}")
        else:
            print("OK: izolovany tenant a vsechna jeho data uklizena")


def _run_scenario(device_id, product_id, hw, token, t_start, timeline_log, record):
    print("\n== 3) Nastav deterministickou failure injection (1 pokus selze) ==")
    status, body = call("POST", f"/api/esl/{device_id}/simulate-update-failure?count=1", token=token)
    assert status == 200, f"{status} {body}"
    print(body["detail"])

    print("\n== 4) Zmen cenu -> prvni pokus SELZE (RETRYING) ==")
    new_price = 55.55
    status, body = call("POST", f"/api/products/{product_id}/price", {"new_price": new_price, "currency": "CZK"}, token=token)
    assert status == 200, f"{status} {body}"

    job_id, item_id = latest_job_item_for_device(device_id)
    assert job_id and item_id, "Nenalezen job/item po zmene ceny"
    status, body = call("GET", f"/api/esl/jobs/{job_id}", token=token)
    assert status == 200, f"{status} {body}"
    item = next(i for i in body["items"] if i["id"] == item_id)
    assert item["status"] == "RETRYING", f"Ocekavano RETRYING po prvnim selhani, skutecnost: {item}"
    assert item["attempts"] == 1
    print(f"OK: job_id={job_id} item_id={item_id} status=RETRYING attempts=1 last_error={item['last_error']}")
    record("1. pokus FAILED (RETRYING)")

    print("\n== 5) Manualni retry -> SUCCESS ==")
    status, body = call("POST", f"/api/esl/jobs/{job_id}/items/{item_id}/retry", token=token)
    assert status == 200, f"{status} {body}"
    assert body["status"] == "SUCCESS", f"Retry mel uspet: {body}"
    assert body["attempts"] == 2
    print(f"OK: item {item_id} SUCCESS po retry (attempts={body['attempts']})")
    record("retry SUCCESS (2. pokus)")

    status, body = call("GET", f"/api/esl/{device_id}", token=token)
    assert status == 200 and body["actual_price"] == new_price == body["desired_price"] and body["sync_status"] == "IN_SYNC", (
        f"Po retry SUCCESS musi byt device IN_SYNC na nove cene: {body}"
    )

    print("\n== 6) Nastav LOW_BATTERY (8 %) a hned OFFLINE ==")
    status, body = call("POST", f"/api/esl/{device_id}/simulate-low-battery?percentage=8", token=token)
    assert status == 200, f"{status} {body}"
    status, body = call("POST", f"/api/esl/{device_id}/simulate-offline", token=token)
    assert status == 200, f"{status} {body}"
    record("LOW_BATTERY nastaveno + device OFFLINE (status)")

    print(
        "\n== 7) Cekej na REALNY celery_beat poll -> ESL_OFFLINE event "
        f"(muze trvat az {int(RECONCILIATION_POLL_TIMEOUT_SECONDS)}s) =="
    )
    deadline = time.monotonic() + RECONCILIATION_POLL_TIMEOUT_SECONDS
    offline_event_found = False
    last_progress = 0.0
    while time.monotonic() < deadline:
        status, body = call("GET", f"/api/esl/{device_id}/timeline?source=SYSTEM_EVENT&type=ESL_OFFLINE", token=token)
        assert status == 200, f"{status} {body}"
        if body["items"]:
            offline_event_found = True
            break
        elapsed = time.monotonic() - t_start
        if elapsed - last_progress >= 15:
            last_progress = elapsed
            print(f"  t+{round(elapsed, 1)}s: ESL_OFFLINE zatim v timeline neni, cekam na celery_beat...")
        time.sleep(POLL_INTERVAL_SECONDS)
    assert offline_event_found, f"TIMEOUT ({RECONCILIATION_POLL_TIMEOUT_SECONDS}s) - ESL_OFFLINE se v timeline neobjevil. Bezi celery_beat?"
    record("ESL_OFFLINE v timeline")
    print("OK")

    print("\n== 8) Zarizeni zpet ONLINE (baterie stale nizka) ==")
    status, body = call("POST", f"/api/esl/{device_id}/simulate-online", token=token)
    assert status == 200, f"{status} {body}"
    record("device ONLINE (status), baterie stale 8%")

    print(
        "\n== 9) Cekej na REALNY celery_beat poll -> DEVICE_ONLINE_RECOVERED + LOW_BATTERY "
        f"(muze trvat az {int(RECONCILIATION_POLL_TIMEOUT_SECONDS)}s) =="
    )
    deadline = time.monotonic() + RECONCILIATION_POLL_TIMEOUT_SECONDS
    both_found = False
    last_progress = 0.0
    while time.monotonic() < deadline:
        status, body = call("GET", f"/api/esl/{device_id}/timeline", token=token)
        assert status == 200, f"{status} {body}"
        types_seen = {i["type"] for i in body["items"]}
        if "DEVICE_ONLINE_RECOVERED" in types_seen and "LOW_BATTERY" in types_seen:
            both_found = True
            break
        elapsed = time.monotonic() - t_start
        if elapsed - last_progress >= 15:
            last_progress = elapsed
            print(f"  t+{round(elapsed, 1)}s: jeste ne obe udalosti, cekam na celery_beat... (mam: {types_seen})")
        time.sleep(POLL_INTERVAL_SECONDS)
    assert both_found, f"TIMEOUT ({RECONCILIATION_POLL_TIMEOUT_SECONDS}s) - DEVICE_ONLINE_RECOVERED/LOW_BATTERY se neobjevily"
    record("DEVICE_ONLINE_RECOVERED + LOW_BATTERY v timeline")

    status, body = call("GET", f"/api/esl/{device_id}", token=token)
    assert status == 200, f"{status} {body}"
    assert body["status"] == "LOW_BATTERY", f"Zarizeni je zpet dosazitelne, ale porad LOW_BATTERY: {body}"
    print(f"OK: device.status={body['status']} (dosazitelne, ale baterie stale nizka — 2 nezavisle dimenze)")

    print("\n== 10) Nacti kompletni timeline a over obsah/razeni/navazani ==")
    status, body = call("GET", f"/api/esl/{device_id}/timeline?limit=200", token=token)
    assert status == 200, f"{status} {body}"
    items = body["items"]
    assert body["device_id"] == device_id

    sources = {i["source"] for i in items}
    assert sources == {"SYSTEM_EVENT", "AUDIT_LOG"}, f"Timeline musi kombinovat OBA zdroje: {sources}"

    types = [i["type"] for i in items]
    for required in ("ESL_ASSIGNED", "ESL_UPDATE_FAILED", "ESL_UPDATE_SUCCEEDED", "ESL_OFFLINE", "DEVICE_ONLINE_RECOVERED", "LOW_BATTERY"):
        assert required in types, f"Timeline musi obsahovat {required}, ma jen: {sorted(set(types))}"
    assert types.count("ESL_UPDATE_SUCCEEDED") >= 2, "Ocekavany aspon 2x SUCCESS (baseline assign + retry)"
    print(f"OK: timeline obsahuje {len(items)} polozek, vsechny pozadovane typy pritomny")

    timestamps = [i["timestamp"] for i in items]
    assert timestamps == sorted(timestamps, reverse=True), "Timeline MUSI byt serazena nejnovejsi prvni"
    print("OK: razeni nejnovejsi first potvrzeno")

    failed_attempt = next(i for i in items if i["type"] == "ESL_UPDATE_FAILED" and i["job_id"] == job_id)
    succeeded_attempt = next(i for i in items if i["type"] == "ESL_UPDATE_SUCCEEDED" and i["job_id"] == job_id)
    assert failed_attempt["job_item_id"] == item_id
    assert failed_attempt["attempt"] == 1
    assert succeeded_attempt["job_item_id"] == item_id
    assert succeeded_attempt["attempt"] == 2
    print(f"OK: job_id/job_item_id/attempt navazani spravne (job_id={job_id}, item_id={item_id}, pokusy 1->FAILED, 2->SUCCESS)")
    record("timeline obsah/razeni/navazani overeno")

    print("\n== Casova osa ==")
    for elapsed, label in timeline_log:
        print(f"  t+{elapsed:>6.2f}s  {label}")

    print("\n=== VYSLEDEK ===")
    print(f"device_id={device_id} hardware_id={hw}")
    print(f"timeline polozek: {len(items)}, zdroje: {sorted(sources)}")
    print(f"job_id={job_id} item_id={item_id}: pokus 1 FAILED, pokus 2 SUCCESS (manualni retry)")

    print("\n=== DEVICE TIMELINE TEST: PASS ===")


if __name__ == "__main__":
    main()
