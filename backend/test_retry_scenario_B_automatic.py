"""
Integracni test SCENARE B - AUTOMATICKY retry (trvale selhani -> Celery
worker sam vycerpa presne max_attempts pokusu -> FAILED -> zadny dalsi
pokus), pres realne HTTP API a se SKUTECNE bezicim `celery_worker`
kontejnerem.

Stejne jako u scenare A automaticky: /retry endpoint se NEVOLA. Skript jen
pollue stav jobu/itemu a overuje, ze:
  1) celery_worker sam provede presne tolik automatickych pokusu, kolik
     dovoluje max_attempts (vcetne prvniho synchronniho pokusu),
  2) item skonci FAILED a JIZ SE NEMENI ani po dalsim cekani (zadny 4. pokus).

Predpoklad: `docker compose up` bezi VCETNE celery_worker.

Spustit uvnitr backend kontejneru:
    docker compose exec backend python test_retry_scenario_B_automatic.py
"""
import json
import time
import uuid
import urllib.request
import urllib.error

BASE = "http://localhost:8000"
POLL_INTERVAL_SECONDS = 1.0
# max_attempts=3 => nejdelsi naplanovany backoff (viz worker.py:
# RETRY_BASE_COUNTDOWN_SECONDS * attempts) je 3. pokus po ~10s od 2. pokusu -
# 40s je bezpecna rezerva na vsechny 3 pokusy + zpracovani.
POLL_TIMEOUT_SECONDS = 40.0
EXTRA_WAIT_TO_PROVE_NO_4TH_ATTEMPT_SECONDS = 20.0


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
        return (str(item.job_id), str(item.id), item.max_attempts) if item else (None, None, None)
    finally:
        db.close()


def main():
    timeline = []
    t_start = time.monotonic()

    def record(label, snapshot):
        timeline.append((round(time.monotonic() - t_start, 2), label, snapshot))

    print("== 1) Login ==")
    status, body = call("POST", "/api/auth/login", {
        "tenant_slug": "demo", "email": "admin@demo.example", "password": "ChangeMe123!",
    })
    assert status == 200, f"Login selhal: {status} {body}"
    token = body["access_token"]
    print("OK")

    print("\n== 2) Vytvor testovaci produkt (base_price=30.00) ==")
    status, body = call("POST", "/api/products", {"name": f"Auto Retry Test B {uuid.uuid4().hex[:6]}", "base_price": 30.00}, token=token)
    assert status == 201, f"{status} {body}"
    product_id = body["id"]
    print(f"product_id={product_id} base_price={body['base_price']}")

    print("\n== 3) Vytvor testovaci ESL zarizeni ==")
    hw_id = f"TEST-AUTORETRY-B-{uuid.uuid4().hex[:8]}"
    status, body = call("POST", "/api/esl", {"hardware_id": hw_id, "adapter_type": "simulator"}, token=token)
    assert status == 201, f"{status} {body}"
    device_id = body["id"]
    print(f"device_id={device_id} hardware_id={hw_id}")

    print("\n== 4) Prirad zarizeni k produktu (baseline update, MUSI uspet) ==")
    status, body = call("POST", f"/api/esl/{device_id}/assign", {"product_id": product_id}, token=token)
    assert status == 200 and body["sync_status"] == "IN_SYNC", f"Baseline update neuspelo: {body}"
    baseline_price = body["actual_price"]
    print(f"OK baseline: actual_price={baseline_price}")

    print("\n== 5) Nastav TRVALY failure mode (always_fail) ==")
    status, body = call("POST", f"/api/esl/{device_id}/simulate-update-failure?always=true", token=token)
    assert status == 200, f"{status} {body}"
    print(body["detail"])

    print("\n== 6) Zmen cenu produktu (spusti automaticky propagaci na ESL) -> MUSI selhat (1. pokus) ==")
    new_price = 44.40
    status, body = call("POST", f"/api/products/{product_id}/price", {"new_price": new_price, "currency": "CZK"}, token=token)
    assert status == 200, f"{status} {body}"
    print(f"Cena zmenena na {body['new_price']}")

    status, body = call("GET", f"/api/esl/{device_id}", token=token)
    assert status == 200, f"{status} {body}"
    record("po 1. (synchronnim) pokusu", body)
    print(f"Po 1. pokusu: sync_status={body['sync_status']} desired={body['desired_price']} actual={body['actual_price']} last_error={body['last_error']}")
    assert body["sync_status"] == "OUT_OF_SYNC"
    assert body["actual_price"] == baseline_price, "actual_price se nesmi posunout pri selhani"

    job_id, item_id, max_attempts = latest_job_item_for_device(device_id)
    assert job_id and item_id, "Nenalezen job/item pro zarizeni"
    print(f"job_id={job_id} item_id={item_id} max_attempts={max_attempts}")

    print(
        "\n== 7) DULEZITE: NEVOLAME /retry. Jen cekame a pollujeme, dokud "
        "automaticky bezici celery_worker sam nevycerpa max_attempts pokusu. =="
    )
    deadline = time.monotonic() + POLL_TIMEOUT_SECONDS
    final_item = None
    final_job_status = None
    while time.monotonic() < deadline:
        status, body = call("GET", f"/api/esl/jobs/{job_id}", token=token)
        assert status == 200, f"{status} {body}"
        item_snapshot = next(i for i in body["items"] if i["id"] == item_id)
        record(f"poll (job.status={body['status']}, item.status={item_snapshot['status']}, attempts={item_snapshot['attempts']})", {
            "job_status": body["status"], **item_snapshot,
        })
        print(
            f"  t+{round(time.monotonic() - t_start, 1)}s: job.status={body['status']} "
            f"item.status={item_snapshot['status']} attempts={item_snapshot['attempts']} "
            f"last_error={item_snapshot['last_error']}"
        )
        if item_snapshot["status"] in ("SUCCESS", "FAILED"):
            final_item = item_snapshot
            final_job_status = body["status"]
            break
        time.sleep(POLL_INTERVAL_SECONDS)

    assert final_item is not None, (
        f"TIMEOUT ({POLL_TIMEOUT_SECONDS}s) - item nedosahl terminalniho stavu. "
        "Bezi celery_worker kontejner? (docker compose ps)"
    )
    assert final_item["status"] == "FAILED", f"Item musi skoncit jako FAILED, skutecnost: {final_item['status']}"
    assert final_item["attempts"] == max_attempts, (
        f"Musi se vycerpat presne max_attempts={max_attempts} pokusu, skutecnost: {final_item['attempts']}"
    )
    assert final_item["last_error"]
    assert final_job_status == "FAILED"

    print(
        f"\n== 8) Cekej jeste {EXTRA_WAIT_TO_PROVE_NO_4TH_ATTEMPT_SECONDS:.0f}s navic a over, "
        "ze NEVZNIKL zadny 4. pokus =="
    )
    time.sleep(EXTRA_WAIT_TO_PROVE_NO_4TH_ATTEMPT_SECONDS)
    status, body = call("GET", f"/api/esl/jobs/{job_id}", token=token)
    assert status == 200, f"{status} {body}"
    item_snapshot = next(i for i in body["items"] if i["id"] == item_id)
    record("po dodatecnem cekani (kontrola zadneho 4. pokusu)", {"job_status": body["status"], **item_snapshot})
    print(f"  attempts={item_snapshot['attempts']} status={item_snapshot['status']} job.status={body['status']}")
    assert item_snapshot["attempts"] == max_attempts, "Vznikl neocekavany dalsi pokus nad ramec max_attempts!"
    assert item_snapshot["status"] == "FAILED"
    assert body["status"] == "FAILED"

    print("\n== 9) Overeni finalniho stavu zarizeni (PO vycerpani retry) ==")
    status, body = call("GET", f"/api/esl/{device_id}", token=token)
    assert status == 200, f"{status} {body}"
    record("finalni stav zarizeni", body)
    print(json.dumps(body, indent=2, ensure_ascii=False))
    assert body["sync_status"] == "OUT_OF_SYNC"
    assert body["actual_price"] == baseline_price, "actual_price se NESMI falesne prepsat na desired_price"
    assert body["desired_price"] == new_price
    assert body["last_error"]

    print("\n== 10) Vrat zarizeni do normalniho rezimu (cleanup always_fail) ==")
    status, body = call("POST", f"/api/esl/{device_id}/simulate-update-recovery", token=token)
    assert status == 200, f"{status} {body}"
    print(body["detail"])

    print("\n== 11) Casova osa (timestamps jednotlivych kroku) ==")
    for elapsed, label, snapshot in timeline:
        print(f"  t+{elapsed:>5.2f}s  {label}")

    print("\n=== TEST B (AUTOMATICKY) : PASS ===")
    print(f"product_id={product_id}")
    print(f"device_id={device_id}")
    print(f"hardware_id={hw_id}")
    print(f"job_id={job_id}")
    print(f"item_id={item_id}")
    print(f"finalni attempts={final_item['attempts']} item.status={final_item['status']} job.status={final_job_status}")


if __name__ == "__main__":
    main()
