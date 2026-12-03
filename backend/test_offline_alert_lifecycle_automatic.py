"""
Integracni test OFFLINE ALERT LIFECYCLE pres realne HTTP API, se SKUTECNE
bezicim `celery_beat` kontejnerem (na rozdil od
tests/test_esl_offline_alert_lifecycle.py, ktery pro rychlost vola
`confirm_device_state`/`reconcile_offline_state` primo jako Python funkce).

Overuje STEJNY mechanismus jako test_offline_recovery_automatic.py (realny
"poll-device-states-every-5-minutes" beat schedule, viz app/worker.py), ale
tentokrat pro `SystemEvent(event_type="ESL_OFFLINE")` misto cenove
reconciliace (viz app/services/esl_update_service.py::reconcile_offline_state).

Scenar:
  1) vytvor ESL zarizeni, over baseline (/simulate-online -> status ONLINE,
     zadny ESL_OFFLINE event).
  2) prepni OFFLINE (/simulate-offline -> status se meni OKAMZITE, ESL_OFFLINE
     event VZNIKA az na dalsim REALNEM beh celery_beat -> poll_device_states).
  3) cekej na REALNY celery_beat poll a over: prave 1 nevyreseny ESL_OFFLINE
     event pro toto zarizeni.
  4) prepni ONLINE (/simulate-online -> status OKAMZITE ONLINE, ale event se
     resolvne az na dalsim pollu).
  5) cekej na REALNY celery_beat poll a over: puvodni event je resolved +
     vznikla prave 1 jednorazova DEVICE_ONLINE_RECOVERED notifikace.
  6) nova epizoda: prepni OFFLINE znovu, cekej na dalsi poll, over ze vznikl
     NOVY nevyreseny event a PUVODNI zustava resolved (nepreprsany/znovupouzity
     — presne bug popsany v reconcile_offline_state docstringu).

DULEZITE K CASOVANI: kroky 3, 5 a 6 kazdy cekaji na REALNY celery_beat
schedule ("poll-device-states-every-5-minutes" v app/worker.py) - beh tohoto
skriptu proto muze trvat AZ ~15-18 minut (3x cekani, kazde az ~5-6 min). To
je zamerne: cilem je overit produkcni mechanismus (skutecnou periodu, skutecny
beat kontejner), ne ji kvuli testu zkracovat. Pro rychlou zpetnou vazbu behem
vyvoje pouzijte tests/test_esl_offline_alert_lifecycle.py (pytest, bez cekani
na realny cas — vcetne dedup/multi-device/race testu, ktere tento skript
zamerne NEopakuje).

Skript nema API endpoint pro cteni SystemEvent (zadna routa ho nevystavuje) -
pouziva primy DB pristup VYHRADNE jako read-only diagnostiku (stejny princip
jako `latest_job_item_for_device` v test_offline_recovery_automatic.py).

TEST ISOLATION (oprava "TEST-OFFLINE-ALERT-* v demo dashboardu"): skript
drive volal `/api/auth/login` proti sdilenemu demo tenantu
(tenant_slug="demo", admin@demo.example) — vytvorene testovaci zarizeni a
SystemEvent tak koncily primo ve sdilenem dev prostredi, viditelne komukoliv
prihlasenemu do dema (viz diagnostika "Provozni stav — otevrene udalosti").
Skript si ted MISTO TOHO vytvori vlastni, jednorazovy tenant (viz
test_integration_isolation.create_isolated_tenant) a na jeho konci (v
`finally`, tedy i pri selhani assertion uprostred scenare) veskera vytvorena
data uklidi (test_integration_isolation.cleanup_tenant).

Predpoklad: `docker compose up` bezi VCETNE `celery_beat` (celery_worker neni
pro tento scenar potreba — reconcile_offline_state se vola primo z
poll_device_states, ne pres samostatny task).

Spustit uvnitr backend kontejneru:
    docker compose exec backend python test_offline_alert_lifecycle_automatic.py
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


def offline_events(device_id: str):
    """Read-only diagnostika: vsechny ESL_OFFLINE SystemEvent pro dane zarizeni,
    serazene podle vzniku. API samo o sobe SystemEvent nevystavuje."""
    from app.db.session import SessionLocal
    from app.models.audit import SystemEvent
    db = SessionLocal()
    try:
        return (
            db.query(SystemEvent)
            .filter(
                SystemEvent.entity_type == "ESLDevice",
                SystemEvent.entity_id == device_id,
                SystemEvent.event_type == "ESL_OFFLINE",
            )
            .order_by(SystemEvent.timestamp.asc())
            .all()
        )
    finally:
        db.close()


def recovered_events(device_id: str):
    from app.db.session import SessionLocal
    from app.models.audit import SystemEvent
    db = SessionLocal()
    try:
        return (
            db.query(SystemEvent)
            .filter(
                SystemEvent.entity_type == "ESLDevice",
                SystemEvent.entity_id == device_id,
                SystemEvent.event_type == "DEVICE_ONLINE_RECOVERED",
            )
            .order_by(SystemEvent.timestamp.asc())
            .all()
        )
    finally:
        db.close()


def main():
    timeline = []
    t_start = time.monotonic()

    def record(label):
        elapsed = round(time.monotonic() - t_start, 2)
        timeline.append((elapsed, label))
        print(f"  t+{elapsed:>6.2f}s  {label}")

    print("== 0) Priprav izolovany tenant (misto sdileneho demo) ==")
    isolation_db = SessionLocal()
    tenant_id, tenant_slug, email, password = create_isolated_tenant(isolation_db, label="offline-alert")
    print(f"OK: tenant_slug={tenant_slug}")

    try:
        print("\n== 1) Login (izolovany tenant) ==")
        status, body = call("POST", "/api/auth/login", {
            "tenant_slug": tenant_slug, "email": email, "password": password,
        })
        assert status == 200, f"Login selhal: {status} {body}"
        token = body["access_token"]
        print("OK")

        print("\n== 2) Vytvor testovaci ESL zarizeni ==")
        hw = f"TEST-OFFLINE-ALERT-{uuid.uuid4().hex[:8]}"
        status, body = call("POST", "/api/esl", {"hardware_id": hw, "adapter_type": "simulator"}, token=token)
        assert status == 201, f"{status} {body}"
        device_id = body["id"]
        print(f"device_id={device_id} hardware_id={hw}")

        _run_scenario(device_id, hw, token, t_start, timeline, record)
    finally:
        print("\n== Cleanup izolovaneho tenantu ==")
        failures = cleanup_tenant(isolation_db, tenant_id)
        isolation_db.close()
        if failures:
            print(f"POZOR: cleanup NEBYL uplny, zbyly kroky: {failures}")
        else:
            print("OK: izolovany tenant a vsechna jeho data uklizena")


def _run_scenario(device_id, hw, token, t_start, timeline, record):
    print("\n== 3) Baseline: /simulate-online -> status ONLINE, zadny ESL_OFFLINE event ==")
    status, body = call("POST", f"/api/esl/{device_id}/simulate-online", token=token)
    assert status == 200, f"{status} {body}"
    status, body = call("GET", f"/api/esl/{device_id}", token=token)
    assert status == 200 and body["status"] == "ONLINE", f"Baseline neni ONLINE: {body}"
    assert len(offline_events(device_id)) == 0
    print(f"OK: status={body['status']}, zadny ESL_OFFLINE event")
    record("baseline ONLINE")

    print("\n== 4) Prepni zarizeni OFFLINE (/simulate-offline) ==")
    status, body = call("POST", f"/api/esl/{device_id}/simulate-offline", token=token)
    assert status == 200, f"{status} {body}"
    status, body = call("GET", f"/api/esl/{device_id}", token=token)
    assert status == 200 and body["status"] == "OFFLINE", f"Status se nezmenil okamzite na OFFLINE: {body}"
    print(f"OK: status={body['status']} (ESL_OFFLINE event jeste NEVZNIKL — az na dalsim celery_beat pollu)")
    record("device OFFLINE (status), event zatim neexistuje")

    print(
        "\n== 5) Cekej na REALNY celery_beat poll -> ESL_OFFLINE event vznikne "
        f"(muze trvat az {int(RECONCILIATION_POLL_TIMEOUT_SECONDS)}s) =="
    )
    deadline = time.monotonic() + RECONCILIATION_POLL_TIMEOUT_SECONDS
    first_event_id = None
    last_progress_print = 0.0
    while time.monotonic() < deadline:
        events = offline_events(device_id)
        if events:
            first_event_id = events[0].id
            break
        elapsed = time.monotonic() - t_start
        if elapsed - last_progress_print >= 15:
            last_progress_print = elapsed
            print(f"  t+{round(elapsed, 1)}s: ESL_OFFLINE event zatim nenalezen, cekam na celery_beat...")
        time.sleep(POLL_INTERVAL_SECONDS)

    assert first_event_id is not None, (
        f"TIMEOUT ({RECONCILIATION_POLL_TIMEOUT_SECONDS}s) - ESL_OFFLINE event nevznikl. "
        "Bezi celery_beat kontejner? (docker compose ps) Je schedule 'poll-device-states-every-5-minutes' aktivni?"
    )
    events = offline_events(device_id)
    assert len(events) == 1, f"Ocekavan prave 1 ESL_OFFLINE event, skutecnost: {len(events)}"
    assert events[0].is_resolved is False
    record(f"ESL_OFFLINE event vznikl: id={first_event_id}")
    print(f"OK: 1 nevyreseny ESL_OFFLINE event (id={first_event_id})")

    print("\n== 6) Zarizeni se vraci ONLINE (/simulate-online) ==")
    status, body = call("POST", f"/api/esl/{device_id}/simulate-online", token=token)
    assert status == 200, f"{status} {body}"
    status, body = call("GET", f"/api/esl/{device_id}", token=token)
    assert status == 200 and body["status"] == "ONLINE", f"Status se nezmenil okamzite na ONLINE: {body}"
    print(f"OK: status={body['status']} (event jeste NENI resolved — az na dalsim celery_beat pollu)")
    record("device ONLINE (status), event zatim unresolved")

    print(
        "\n== 7) Cekej na REALNY celery_beat poll -> event resolved + DEVICE_ONLINE_RECOVERED "
        f"(muze trvat az {int(RECONCILIATION_POLL_TIMEOUT_SECONDS)}s) =="
    )
    deadline = time.monotonic() + RECONCILIATION_POLL_TIMEOUT_SECONDS
    resolved = False
    last_progress_print = 0.0
    while time.monotonic() < deadline:
        events = offline_events(device_id)
        matching = next((e for e in events if e.id == first_event_id), None)
        if matching is not None and matching.is_resolved:
            resolved = True
            break
        elapsed = time.monotonic() - t_start
        if elapsed - last_progress_print >= 15:
            last_progress_print = elapsed
            print(f"  t+{round(elapsed, 1)}s: event jeste unresolved, cekam na celery_beat...")
        time.sleep(POLL_INTERVAL_SECONDS)

    assert resolved, f"TIMEOUT ({RECONCILIATION_POLL_TIMEOUT_SECONDS}s) - puvodni ESL_OFFLINE event nebyl vyresen"
    events = offline_events(device_id)
    assert len(events) == 1, f"Zadny NOVY ESL_OFFLINE event nemel v tomto kroku vzniknout: {len(events)}"
    recovered = recovered_events(device_id)
    assert len(recovered) == 1, f"Ocekavana prave 1 DEVICE_ONLINE_RECOVERED notifikace, skutecnost: {len(recovered)}"
    record("event resolved + DEVICE_ONLINE_RECOVERED")
    print("OK: puvodni ESL_OFFLINE event je resolved, vznikla 1 DEVICE_ONLINE_RECOVERED notifikace")

    print("\n== 8) Nova epizoda: zarizeni znovu OFFLINE ==")
    status, body = call("POST", f"/api/esl/{device_id}/simulate-offline", token=token)
    assert status == 200, f"{status} {body}"
    record("device OFFLINE podruhe (status)")

    print(
        "\n== 9) Cekej na REALNY celery_beat poll -> NOVY nevyreseny event, PUVODNI zustava resolved "
        f"(muze trvat az {int(RECONCILIATION_POLL_TIMEOUT_SECONDS)}s) =="
    )
    deadline = time.monotonic() + RECONCILIATION_POLL_TIMEOUT_SECONDS
    second_event_id = None
    last_progress_print = 0.0
    while time.monotonic() < deadline:
        events = offline_events(device_id)
        new_unresolved = [e for e in events if e.id != first_event_id and not e.is_resolved]
        if new_unresolved:
            second_event_id = new_unresolved[0].id
            break
        elapsed = time.monotonic() - t_start
        if elapsed - last_progress_print >= 15:
            last_progress_print = elapsed
            print(f"  t+{round(elapsed, 1)}s: novy event zatim nenalezen, cekam na celery_beat...")
        time.sleep(POLL_INTERVAL_SECONDS)

    assert second_event_id is not None, (
        f"TIMEOUT ({RECONCILIATION_POLL_TIMEOUT_SECONDS}s) - novy ESL_OFFLINE event pro druhou epizodu nevznikl "
        "(POZOR: pokud dedup omylem vratil PUVODNI resolved event misto noveho, jde o regresi puvodniho bugu)."
    )
    events = offline_events(device_id)
    assert len(events) == 2, f"Ocekavany PRESNE 2 eventy (stary resolved + novy unresolved), skutecnost: {len(events)}"
    by_id = {e.id: e for e in events}
    assert by_id[first_event_id].is_resolved is True, "Puvodni event se NESMEL prepsat/znovupouzit"
    assert by_id[second_event_id].is_resolved is False
    record(f"nova epizoda: novy event id={second_event_id}, puvodni zustava resolved")
    print(f"OK: novy nevyreseny event (id={second_event_id}), puvodni (id={first_event_id}) zustava resolved")

    print("\n== Casova osa ==")
    for elapsed, label in timeline:
        print(f"  t+{elapsed:>6.2f}s  {label}")

    print("\n=== VYSLEDEK ===")
    print(f"device_id={device_id} hardware_id={hw}")
    print(f"prvni epizoda: event_id={first_event_id} -> resolved, DEVICE_ONLINE_RECOVERED odeslano")
    print(f"druha epizoda: event_id={second_event_id} -> unresolved (aktivni)")

    print("\n=== OFFLINE ALERT LIFECYCLE TEST: PASS ===")


if __name__ == "__main__":
    main()
