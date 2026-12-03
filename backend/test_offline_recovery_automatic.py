"""
Integracni test OFFLINE RECOVERY pres realne HTTP API, se SKUTECNE bezicimi
`celery_worker` A `celery_beat` kontejnery (na rozdil od tests/test_esl_offline_recovery.py,
ktery pro rychlost vola `poll_device_states()` primo jako Python funkci).

Scenar (viz zprava k teto implementaci):
  1) vytvor produkt + ESL zarizeni, priraď je k sobe (baseline update - MUSI
     uspet, zadna failure injection zatim neni nastavena) -> zarizeni ONLINE + IN_SYNC.
  2) prepni simulator OFFLINE (/simulate-offline).
  3) zmen cenu produktu -> vytvori NOVY ESLUpdateJob pro toto zarizeni.
     Prvni pokus selze (zarizeni offline) -> RETRYING. Dalsi 2 pokusy provede
     SKUTECNY celery_worker po realnem countdownu (5s, 10s - viz
     RETRY_BASE_COUNTDOWN_SECONDS v app/worker.py) -> po 3. pokusu FAILED.
  4) over: desired_price != actual_price, sync_status neni IN_SYNC.
  5) prepni simulator ONLINE (/simulate-online).
  6) NEVOLAME zadny update ani /retry. Jen cekame, az REALNY `celery_beat`
     sam spusti `poll_device_states` (schedule "poll-device-states-every-5-minutes"
     v app/worker.py) a `reconcile_device_after_recovery` (viz
     app/services/esl_update_service.py) sam zalozi a doresi NOVY resync job.
  7) over: novy job ma reason=AUTO_RECONCILIATION, skonci SUCCESS,
     actual_price == desired_price, sync_status == IN_SYNC, last_error is None.
  8) over: PUVODNI FAILED job/item zustava FAILED (auditovatelna historie
     incidentu se neprepisuje).

DULEZITE K CASOVANI: krok 6 ceka na REALNY celery_beat schedule
("poll-device-states-every-5-minutes" v app/worker.py) - beh tohoto skriptu
proto muze trvat AZ ~5-6 minut. To je zamerne: cilem je overit produkcni
mechanismus (perioda), ne ji kvuli testu zkracovat. Pokud chcete rychlejsi
zpetnou vazbu behem vyvoje, pouzijte radeji tests/test_esl_offline_recovery.py
(pytest, `poll_device_states()` se tam vola primo, bez cekani na realny cas).

Skript NIKDY:
  - nevola /retry ani retry_job_item,
  - nevola zadny update endpoint rucne po navratu online,
  - nemeni actual_price v DB rucne.
Primy DB pristup pouziva VYHRADNE jako read-only diagnostiku pro dohledani
job_id/item_id (stejny princip jako v test_retry_scenario_*_automatic.py).

Predpoklad: `docker compose up` bezi VCETNE `celery_worker` A `celery_beat`.

Spustit uvnitr backend kontejneru:
    docker compose exec backend python test_offline_recovery_automatic.py
"""
import json
import time
import uuid
import urllib.request
import urllib.error

BASE = "http://localhost:8000"
POLL_INTERVAL_SECONDS = 1.0
RETRY_EXHAUST_TIMEOUT_SECONDS = 45.0  # 3 pokusy s backoffem 5s/10s/15s (RETRY_BASE_COUNTDOWN_SECONDS=5) + rezerva
RECONCILIATION_POLL_TIMEOUT_SECONDS = 360.0  # celery_beat "poll-device-states-every-5-minutes" + rezerva
RECOVERY_JOB_TIMEOUT_SECONDS = 30.0  # po detekci recovery jobu: cekani na jeho dokonceni (mel by uspet na 1. pokus)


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
    """Read-only diagnostika: dohledani (job_id, item_id) POSLEDNI ESLUpdateJobItem
    pro dane zarizeni (podle created_at). API samo o sobe job_id/item_id po
    zmene ceny primo nevraci."""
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
    timeline = []
    t_start = time.monotonic()

    def record(label, snapshot=None):
        elapsed = round(time.monotonic() - t_start, 2)
        timeline.append((elapsed, label, snapshot))
        print(f"  t+{elapsed:>6.2f}s  {label}")

    print("== 1) Login ==")
    status, body = call("POST", "/api/auth/login", {
        "tenant_slug": "demo", "email": "admin@demo.example", "password": "ChangeMe123!",
    })
    assert status == 200, f"Login selhal: {status} {body}"
    token = body["access_token"]
    print("OK")

    print("\n== 2) Vytvor testovaci produkt (base_price=40.00) ==")
    status, body = call("POST", "/api/products", {"name": f"Offline Recovery Test {uuid.uuid4().hex[:6]}", "base_price": 40.00}, token=token)
    assert status == 201, f"{status} {body}"
    product_id = body["id"]
    print(f"product_id={product_id} base_price={body['base_price']}")

    print("\n== 3) Vytvor testovaci ESL zarizeni ==")
    hw = f"TEST-OFFLINE-RECOVERY-{uuid.uuid4().hex[:8]}"
    status, body = call("POST", "/api/esl", {"hardware_id": hw, "adapter_type": "simulator"}, token=token)
    assert status == 201, f"{status} {body}"
    device_id = body["id"]
    print(f"device_id={device_id} hardware_id={hw}")

    print("\n== 4) Prirad zarizeni k produktu (baseline update - MUSI uspet) ==")
    status, body = call("POST", f"/api/esl/{device_id}/assign", {"product_id": product_id}, token=token)
    assert status == 200 and body["sync_status"] == "IN_SYNC", f"Baseline update neuspelo: {body}"
    print(f"OK: status={body['status']} sync_status={body['sync_status']} actual_price={body['actual_price']}")
    record("t+0s device ONLINE + IN_SYNC", body)

    print("\n== 5) Prepni zarizeni OFFLINE ==")
    status, body = call("POST", f"/api/esl/{device_id}/simulate-offline", token=token)
    assert status == 200, f"{status} {body}"
    print(body["detail"])
    record("device OFFLINE")

    print("\n== 6) Zmen cenu produktu behem offline vypadku -> vytvori novy ESLUpdateJob ==")
    new_price = 88.80
    status, body = call("POST", f"/api/products/{product_id}/price", {"new_price": new_price, "currency": "CZK"}, token=token)
    assert status == 200, f"{status} {body}"
    print(f"Cena zmenena na {body['new_price']} (zarizeni je OFFLINE, update by mel selhat)")

    job_fail_id, item_fail_id = latest_job_item_for_device(device_id)
    assert job_fail_id and item_fail_id, "Nenalezen job/item po zmene ceny"
    print(f"job_fail_id={job_fail_id} item_fail_id={item_fail_id}")

    print("\n== 7) Cekej na presne 3 automaticke pokusy -> item/job FAILED (zadne /retry) ==")
    deadline = time.monotonic() + RETRY_EXHAUST_TIMEOUT_SECONDS
    last_attempts_seen = None
    final_job_fail_status = None
    final_item_fail = None
    while time.monotonic() < deadline:
        status, body = call("GET", f"/api/esl/jobs/{job_fail_id}", token=token)
        assert status == 200, f"{status} {body}"
        item = next(i for i in body["items"] if i["id"] == item_fail_id)
        if item["attempts"] != last_attempts_seen:
            last_attempts_seen = item["attempts"]
            record(f"attempt {item['attempts']} -> {item['status']}", item)
        if item["status"] in ("SUCCESS", "FAILED"):
            final_job_fail_status = body["status"]
            final_item_fail = item
            break
        time.sleep(POLL_INTERVAL_SECONDS)

    assert final_item_fail is not None, (
        f"TIMEOUT ({RETRY_EXHAUST_TIMEOUT_SECONDS}s) - polozka nedosahla terminalniho stavu. "
        "Bezi celery_worker kontejner? (docker compose ps)"
    )
    assert final_item_fail["status"] == "FAILED", f"Ocekavano FAILED (offline, zadny 4. pokus), skutecnost: {final_item_fail}"
    assert final_item_fail["attempts"] == 3, f"Ocekavany presne 3 pokusy, skutecnost: {final_item_fail['attempts']}"
    assert final_job_fail_status == "FAILED"
    print(f"OK: item FAILED po {final_item_fail['attempts']} pokusech, job FAILED")

    print("\n== 8) Over desired != actual (zarizeni je stale OUT_OF_SYNC / offline) ==")
    status, body = call("GET", f"/api/esl/{device_id}", token=token)
    assert status == 200, f"{status} {body}"
    assert body["desired_price"] == new_price, f"desired_price neodpovida: {body}"
    assert body["actual_price"] == 40.00, f"actual_price se NESMEL zmenit: {body}"
    assert body["desired_price"] != body["actual_price"]
    print(f"OK: desired_price={body['desired_price']} != actual_price={body['actual_price']}")
    record("desired != actual potvrzeno", body)

    print("\n== 9) Zarizeni se vraci ONLINE ==")
    status, body = call("POST", f"/api/esl/{device_id}/simulate-online", token=token)
    assert status == 200, f"{status} {body}"
    print(body["detail"])
    record("device ONLINE")

    print(
        "\n== 10) DULEZITE: ZADNY update/retry se NEVOLA. Jen cekame, az REALNY "
        "celery_beat sam spusti poll_device_states a system sam zalozi recovery job. "
        f"(muze trvat az {int(RECONCILIATION_POLL_TIMEOUT_SECONDS)}s - viz "
        "'poll-device-states-every-5-minutes' v app/worker.py) =="
    )
    deadline = time.monotonic() + RECONCILIATION_POLL_TIMEOUT_SECONDS
    recovery_job_id = None
    recovery_item_id = None
    last_progress_print = 0.0
    while time.monotonic() < deadline:
        job_id, item_id = latest_job_item_for_device(device_id)
        if item_id and item_id != item_fail_id:
            recovery_job_id, recovery_item_id = job_id, item_id
            break
        elapsed = time.monotonic() - t_start
        if elapsed - last_progress_print >= 15:
            last_progress_print = elapsed
            print(f"  t+{round(elapsed, 1)}s: recovery job zatim nenalezen, cekam na celery_beat...")
        time.sleep(POLL_INTERVAL_SECONDS)

    assert recovery_job_id is not None, (
        f"TIMEOUT ({RECONCILIATION_POLL_TIMEOUT_SECONDS}s) - system sam nezalozil recovery job. "
        "Bezi celery_beat kontejner? (docker compose ps) Je schedule 'poll-device-states-every-5-minutes' aktivni?"
    )
    record(f"recovery detected: new_job_id={recovery_job_id}")
    print(f"Novy job nalezen: job_id={recovery_job_id} item_id={recovery_item_id}")

    status, body = call("GET", f"/api/esl/jobs/{recovery_job_id}", token=token)
    assert status == 200, f"{status} {body}"
    assert body["reason"] == "AUTO_RECONCILIATION", f"Recovery job ma neocekavany reason: {body['reason']}"
    print(f"OK: job.reason == AUTO_RECONCILIATION (job.status={body['status']})")

    print("\n== 11) Cekej na dokonceni recovery jobu (SUCCESS) ==")
    deadline = time.monotonic() + RECOVERY_JOB_TIMEOUT_SECONDS
    final_recovery_item = None
    final_recovery_job_status = None
    while time.monotonic() < deadline:
        status, body = call("GET", f"/api/esl/jobs/{recovery_job_id}", token=token)
        assert status == 200, f"{status} {body}"
        item = next(i for i in body["items"] if i["id"] == recovery_item_id)
        if item["status"] in ("SUCCESS", "FAILED"):
            final_recovery_item = item
            final_recovery_job_status = body["status"]
            break
        time.sleep(POLL_INTERVAL_SECONDS)

    assert final_recovery_item is not None, f"TIMEOUT ({RECOVERY_JOB_TIMEOUT_SECONDS}s) - recovery job nedoresen"
    assert final_recovery_item["status"] == "SUCCESS", f"Recovery job MUSEL uspet: {final_recovery_item}"
    assert final_recovery_job_status == "SUCCESS"
    record("recovery SUCCESS", final_recovery_item)
    print(f"OK: recovery item SUCCESS (attempts={final_recovery_item['attempts']})")

    print("\n== 12) Over finalni stav zarizeni ==")
    status, body = call("GET", f"/api/esl/{device_id}", token=token)
    assert status == 200, f"{status} {body}"
    assert body["actual_price"] == body["desired_price"] == new_price, f"Ceny neodpovidaji: {body}"
    assert body["sync_status"] == "IN_SYNC", f"sync_status neni IN_SYNC: {body}"
    assert body["last_error"] is None, f"last_error mel byt vycisten: {body}"
    print(f"OK: actual_price=desired_price={body['actual_price']} sync_status=IN_SYNC last_error=None")
    record("finalni stav zarizeni", body)

    print("\n== 13) Over, ze PUVODNI FAILED job/item zustava FAILED (auditovatelna historie) ==")
    status, body = call("GET", f"/api/esl/jobs/{job_fail_id}", token=token)
    assert status == 200, f"{status} {body}"
    original_item = next(i for i in body["items"] if i["id"] == item_fail_id)
    assert body["status"] == "FAILED", f"Puvodni job se NESMEL zmenit ze stavu FAILED: {body}"
    assert original_item["status"] == "FAILED"
    assert original_item["attempts"] == 3
    print(f"OK: puvodni job {job_fail_id} zustava FAILED (item attempts={original_item['attempts']})")

    print("\n== Casova osa ==")
    for elapsed, label, _ in timeline:
        print(f"  t+{elapsed:>6.2f}s  {label}")

    print("\n=== VYSLEDEK ===")
    print(f"puvodni (offline) job: id={job_fail_id} status=FAILED attempts=3")
    print(f"recovery job:          id={recovery_job_id} status=SUCCESS reason=AUTO_RECONCILIATION")
    print(f"desired_price = actual_price = {new_price}")
    print("sync_status = IN_SYNC")

    print("\n=== OFFLINE RECOVERY TEST: PASS ===")
    print(f"product_id={product_id}")
    print(f"device_id={device_id} hardware_id={hw}")
    print(f"original_job_id={job_fail_id}")
    print(f"recovery_job_id={recovery_job_id}")


if __name__ == "__main__":
    main()
