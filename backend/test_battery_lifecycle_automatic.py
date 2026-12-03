"""
Integracni test BATTERY MONITORING + ALERT LIFECYCLE pres realne HTTP API,
skutecny Redis simulator state a skutecnou produkcni funkci
`app.worker.poll_device_states` (viz app/services/esl_update_service.py::
reconcile_battery_state).

Pro RYCHLOST tento skript volá `poll_device_states()` PRIMO jako Python
funkci (skript bezi UVNITR backend kontejneru, ma tedy primy import pristup) —
NENI to zkratka kolem battery logiky, je to STEJNA produkcni funkce, kterou
by jinak spustil `celery_beat` podle schedule "poll-device-states-every-5-minutes"
v app/worker.py. Skript NIKDY:
  - nenastavuje device.status/SystemEvent.is_resolved rucne v DB,
  - neobchazi battery logiku - kazda zmena stavu (LOW_BATTERY vznik, dedup,
    recovery/resolve) je VZDY dusledkem skutecneho volani poll_device_states().
Primy DB pristup se pouziva VYHRADNE jako read-only diagnostika (pocitani
LOW_BATTERY eventu pro dane zarizeni) - stejny princip jako v
test_offline_recovery_automatic.py.

Scenar (viz zprava k teto implementaci):
  1) zarizeni ONLINE, battery 80 % -> health check -> ONLINE.
  2) snizit battery pod warning threshold (15 %) -> health check -> LOW_BATTERY
     + prave 1 nevyreseny LOW_BATTERY event.
  3) health check znovu (battery porad nizka) -> stale jen 1 nevyreseny event
     (dedup).
  4) zmena ceny PRI LOW_BATTERY -> update SUCCESS + IN_SYNC, status ZUSTAVA
     LOW_BATTERY (battery health a cenova synchronizace jsou nezavisle
     rozmery stavu).
  5) zvysit battery nad recovery threshold (20 %) -> health check -> ONLINE,
     puvodni event resolved.
  6) znovu snizit battery -> health check -> vznikne NOVY LOW_BATTERY
     incident, stary resolved event zustava zachovany (nepouziva se znovu).

Predpoklad: `docker compose up` bezi VCETNE `celery_worker` (kvuli update
jobu v kroku 4 - synchronni cast bezi primo v API requestu, ale automaticky
retry by v pripade selhani potreboval bezici worker).

TEST ISOLATION (oprava "TEST-BATTERY-LIFECYCLE-* v demo dashboardu"):
skript drive volal `/api/auth/login` proti sdilenemu demo tenantu
(tenant_slug="demo", admin@demo.example) — vytvorene testovaci
zarizeni/produkt a SystemEvent tak koncily primo ve sdilenem dev prostredi
(viz diagnostika "Provozni stav — otevrene udalosti"). Skript si ted MISTO
TOHO vytvori vlastni, jednorazovy tenant
(test_integration_isolation.create_isolated_tenant, vcetne minimalni
publikovane sablony potrebne pro assign/cenovy update) a na jeho konci (v
`finally`, tedy i pri selhani assertion uprostred scenare) veskera vytvorena
data uklidi (test_integration_isolation.cleanup_tenant).

Spustit uvnitr backend kontejneru:
    docker compose exec backend python test_battery_lifecycle_automatic.py
"""
import json
import time
import uuid
import urllib.request
import urllib.error

from app.db.session import SessionLocal
from test_integration_isolation import create_isolated_tenant, cleanup_tenant

BASE = "http://localhost:8000"

WARNING_THRESHOLD = 15  # musi odpovidat settings.LOW_BATTERY_WARNING_THRESHOLD
RECOVERY_THRESHOLD = 20  # musi odpovidat settings.LOW_BATTERY_RECOVERY_THRESHOLD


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


def run_health_check():
    """Zavola PRIMO produkcni Celery task jako Python funkci — viz docstring
    modulu vyse pro zduvodneni, proc je tohle bezpecne (stejna funkce, jakou
    by spustil celery_beat, jen bez cekani na realny 5minutovy schedule)."""
    from app.worker import poll_device_states
    poll_device_states()


def low_battery_events(device_id: str):
    """Read-only diagnostika: vsechny LOW_BATTERY SystemEvent radky pro dane
    zarizeni, serazene podle casu vzniku."""
    from app.db.session import SessionLocal
    from app.models.audit import SystemEvent
    db = SessionLocal()
    try:
        rows = (
            db.query(SystemEvent)
            .filter(
                SystemEvent.entity_type == "ESLDevice",
                SystemEvent.entity_id == device_id,
                SystemEvent.event_type == "LOW_BATTERY",
            )
            .order_by(SystemEvent.timestamp.asc())
            .all()
        )
        return [{"id": str(r.id), "is_resolved": r.is_resolved, "payload": r.payload} for r in rows]
    finally:
        db.close()


def main():
    timeline = []
    t_start = time.monotonic()

    def record(label, snapshot=None):
        elapsed = round(time.monotonic() - t_start, 2)
        timeline.append((elapsed, label, snapshot))
        print(f"  t+{elapsed:>6.2f}s  {label}")

    print("== 0) Priprav izolovany tenant (misto sdileneho demo) ==")
    isolation_db = SessionLocal()
    tenant_id, tenant_slug, email, password = create_isolated_tenant(isolation_db, label="battery")
    print(f"OK: tenant_slug={tenant_slug}")

    try:
        print("\n== 1) Login (izolovany tenant) ==")
        status, body = call("POST", "/api/auth/login", {
            "tenant_slug": tenant_slug, "email": email, "password": password,
        })
        assert status == 200, f"Login selhal: {status} {body}"
        token = body["access_token"]
        print("OK")

        print("\n== 2) Vytvor testovaci produkt + ESL zarizeni, priraď (baseline update) ==")
        status, body = call("POST", "/api/products", {"name": f"Battery Lifecycle Test {uuid.uuid4().hex[:6]}", "base_price": 30.00}, token=token)
        assert status == 201, f"{status} {body}"
        product_id = body["id"]

        hw = f"TEST-BATTERY-LIFECYCLE-{uuid.uuid4().hex[:8]}"
        status, body = call("POST", "/api/esl", {"hardware_id": hw, "adapter_type": "simulator"}, token=token)
        assert status == 201, f"{status} {body}"
        device_id = body["id"]
        print(f"product_id={product_id} device_id={device_id} hardware_id={hw}")

        status, body = call("POST", f"/api/esl/{device_id}/assign", {"product_id": product_id}, token=token)
        assert status == 200 and body["sync_status"] == "IN_SYNC", f"Baseline update neuspelo: {body}"
        print(f"OK baseline: status={body['status']} sync_status={body['sync_status']}")

        _run_scenario(device_id, product_id, hw, token, t_start, timeline, record)
    finally:
        print("\n== Cleanup izolovaneho tenantu ==")
        failures = cleanup_tenant(isolation_db, tenant_id)
        isolation_db.close()
        if failures:
            print(f"POZOR: cleanup NEBYL uplny, zbyly kroky: {failures}")
        else:
            print("OK: izolovany tenant a vsechna jeho data uklizena")


def _run_scenario(device_id, product_id, hw, token, t_start, timeline, record):
    print("\n== 3) Nastav battery na 80 % (normal) a spust health check ==")
    status, body = call("POST", f"/api/esl/{device_id}/simulate-low-battery?percentage=80", token=token)
    assert status == 200, f"{status} {body}"
    run_health_check()
    status, body = call("GET", f"/api/esl/{device_id}", token=token)
    assert status == 200, f"{status} {body}"
    assert body["status"] == "ONLINE", f"Ocekavano ONLINE pri battery=80%: {body}"
    assert body["battery_percentage"] == 80
    record("battery=80% -> ONLINE", body)
    print(f"OK: status={body['status']} battery={body['battery_percentage']}%")

    print(f"\n== 4) Sniz battery pod warning threshold ({WARNING_THRESHOLD}%) na 9% a spust health check ==")
    status, body = call("POST", f"/api/esl/{device_id}/simulate-low-battery?percentage=9", token=token)
    assert status == 200, f"{status} {body}"
    run_health_check()
    status, body = call("GET", f"/api/esl/{device_id}", token=token)
    assert status == 200, f"{status} {body}"
    assert body["status"] == "LOW_BATTERY", f"Ocekavano LOW_BATTERY pri battery=9%: {body}"
    assert body["battery_percentage"] == 9
    events = low_battery_events(device_id)
    unresolved = [e for e in events if not e["is_resolved"]]
    assert len(events) == 1 and len(unresolved) == 1, f"Ocekavan prave 1 nevyreseny LOW_BATTERY event: {events}"
    first_event_id = events[0]["id"]
    record(f"battery=9% -> LOW_BATTERY, 1 unresolved event ({first_event_id})", body)
    print(f"OK: status={body['status']} battery={body['battery_percentage']}% unresolved_events=1 (id={first_event_id})")

    print("\n== 5) Spust health check ZNOVU (battery porad nizka) -> zadny duplicitni event (dedup) ==")
    run_health_check()
    events = low_battery_events(device_id)
    unresolved = [e for e in events if not e["is_resolved"]]
    assert len(events) == 1 and unresolved[0]["id"] == first_event_id, f"Ocekavan STALE stejny 1 event, skutecnost: {events}"
    record("opakovany health check -> stale 1 unresolved event (dedup OK)")
    print(f"OK: stale jen 1 unresolved event (id={first_event_id})")

    print("\n== 6) Zmen cenu PRI LOW_BATTERY -> update MUSI projit, status ZUSTAVA LOW_BATTERY ==")
    new_price = 42.00
    status, body = call("POST", f"/api/products/{product_id}/price", {"new_price": new_price, "currency": "CZK"}, token=token)
    assert status == 200, f"{status} {body}"
    status, body = call("GET", f"/api/esl/{device_id}", token=token)
    assert status == 200, f"{status} {body}"
    assert body["sync_status"] == "IN_SYNC", f"Update pri LOW_BATTERY selhal: {body}"
    assert body["actual_price"] == body["desired_price"] == new_price
    assert body["status"] == "LOW_BATTERY", f"status se NESMEL zmenit zmenou ceny: {body}"
    record("update pri LOW_BATTERY -> SUCCESS, status stale LOW_BATTERY", body)
    print(f"OK: sync_status={body['sync_status']} actual_price={body['actual_price']} status={body['status']}")

    print(f"\n== 7) Zvys battery nad recovery threshold ({RECOVERY_THRESHOLD}%) na 30% a spust health check ==")
    status, body = call("POST", f"/api/esl/{device_id}/simulate-low-battery?percentage=30", token=token)
    assert status == 200, f"{status} {body}"
    run_health_check()
    status, body = call("GET", f"/api/esl/{device_id}", token=token)
    assert status == 200, f"{status} {body}"
    assert body["status"] == "ONLINE", f"Ocekavano ONLINE po recovery: {body}"
    events = low_battery_events(device_id)
    assert len(events) == 1, f"Ocekavan porad jen 1 (puvodni) event: {events}"
    assert events[0]["id"] == first_event_id and events[0]["is_resolved"] is True, f"Puvodni event musel byt resolved: {events}"
    record(f"battery=30% -> ONLINE, puvodni event ({first_event_id}) resolved", body)
    print(f"OK: status={body['status']} event {first_event_id} is_resolved=True")

    print("\n== 8) Sniz battery ZNOVU pod warning threshold -> NOVY incident, stary zustava resolved ==")
    status, body = call("POST", f"/api/esl/{device_id}/simulate-low-battery?percentage=7", token=token)
    assert status == 200, f"{status} {body}"
    run_health_check()
    status, body = call("GET", f"/api/esl/{device_id}", token=token)
    assert status == 200, f"{status} {body}"
    assert body["status"] == "LOW_BATTERY", f"Ocekavano LOW_BATTERY: {body}"
    events = low_battery_events(device_id)
    assert len(events) == 2, f"Ocekavany PRESNE 2 eventy (stary resolved + novy unresolved): {events}"
    by_id = {e["id"]: e for e in events}
    assert by_id[first_event_id]["is_resolved"] is True, "Stary event se NESMEL zmenit"
    new_events = [e for e in events if e["id"] != first_event_id]
    assert len(new_events) == 1 and new_events[0]["is_resolved"] is False
    second_event_id = new_events[0]["id"]
    record(f"battery=7% -> LOW_BATTERY, NOVY event ({second_event_id}), stary ({first_event_id}) zustava resolved", body)
    print(f"OK: novy unresolved event={second_event_id}, stary resolved event={first_event_id} nezmenen")

    final_battery = body["battery_percentage"]
    final_status = body["status"]
    final_sync_status = body["sync_status"]

    print("\n== Casova osa ==")
    for elapsed, label, _ in timeline:
        print(f"  t+{elapsed:>6.2f}s  {label}")

    print("\n=== VYSLEDEK ===")
    print(f"battery_percentage = {final_battery}")
    print(f"device.status = {final_status}")
    print(f"sync_status = {final_sync_status}")
    print(f"pocet vsech LOW_BATTERY eventu = {len(events)}")
    print(f"pocet nevyresenych LOW_BATTERY eventu = {len(new_events)}")
    print(f"ID stareho resolved eventu = {first_event_id}")
    print(f"ID noveho active eventu = {second_event_id}")

    print("\n=== BATTERY LIFECYCLE TEST: PASS ===")
    print(f"product_id={product_id}")
    print(f"device_id={device_id} hardware_id={hw}")


if __name__ == "__main__":
    main()
