"""
Integracni test SCENARE A - AUTOMATICKY retry (docasne selhani -> Celery
worker sam provede dalsi pokus -> uspech), pres realne HTTP API a se
SKUTECNE bezicim `celery_worker` kontejnerem.

Na rozdil od test_retry_scenario_A.py (ktery retry provadi RUCNE pres
POST /api/esl/jobs/{job_id}/items/{item_id}/retry), tento skript
/retry endpoint VUBEC NEVOLA. Po prvnim selhani jen POLLUJE stav jobu/itemu
a ceka, az druhy pokus provede automaticky bezici `celery_worker` proces
(viz app/worker.py::process_esl_update_job_item_task,
naplanovano z app/services/esl_update_service.py).

Predpoklad: `docker compose up` bezi VCETNE celery_worker (ne jen backend) -
jinak se naplanovany task nikdy nezpracuje a test skonci timeoutem.

Spustit uvnitr backend kontejneru:
    docker compose exec backend python test_retry_scenario_A_automatic.py

Presne prikazy pro Windows (CMD), viz cast "Jak spustit integracni test"
ve zprave k teto implementaci.
"""
import json
import time
import uuid
import urllib.request
import urllib.error

BASE = "http://localhost:8000"
POLL_INTERVAL_SECONDS = 1.0
POLL_TIMEOUT_SECONDS = 30.0  # bezpecna rezerva nad RETRY_BASE_COUNTDOWN_SECONDS=5s z worker.py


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
        return (str(item.job_id), str(item.id)) if item else (None, None)
    finally:
        db.close()


def main():
    timeline = []  # (elapsed_seconds, popis, snapshot dict)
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

    print("\n== 2) Vytvor testovaci produkt (base_price=50.00) ==")
    status, body = call("POST", "/api/products", {"name": f"Auto Retry Test A {uuid.uuid4().hex[:6]}", "base_price": 50.00}, token=token)
    assert status == 201, f"{status} {body}"
    product_id = body["id"]
    print(f"product_id={product_id} base_price={body['base_price']}")

    print("\n== 3) Vytvor testovaci ESL zarizeni ==")
    hw_id = f"TEST-AUTORETRY-A-{uuid.uuid4().hex[:8]}"
    status, body = call("POST", "/api/esl", {"hardware_id": hw_id, "adapter_type": "simulator"}, token=token)
    assert status == 201, f"{status} {body}"
    device_id = body["id"]
    print(f"device_id={device_id} hardware_id={hw_id}")

    print("\n== 4) Prirad zarizeni k produktu (baseline update, MUSI uspet) ==")
    status, body = call("POST", f"/api/esl/{device_id}/assign", {"product_id": product_id}, token=token)
    assert status == 200 and body["sync_status"] == "IN_SYNC", f"Baseline update neuspelo: {body}"
    baseline_price = body["actual_price"]
    print(f"OK baseline: desired={body['desired_price']} actual={body['actual_price']} sync_status={body['sync_status']}")

    print("\n== 5) Nastav failure injection: pristi 1 update selze ==")
    status, body = call("POST", f"/api/esl/{device_id}/simulate-update-failure?count=1", token=token)
    assert status == 200, f"{status} {body}"
    print(body["detail"])

    print("\n== 6) Zmen cenu produktu (spusti automaticky propagaci na ESL) -> MUSI selhat (1. pokus) ==")
    new_price = 66.66
    status, body = call("POST", f"/api/products/{product_id}/price", {"new_price": new_price, "currency": "CZK"}, token=token)
    assert status == 200, f"{status} {body}"
    print(f"Cena zmenena na {body['new_price']}")

    status, body = call("GET", f"/api/esl/{device_id}", token=token)
    assert status == 200, f"{status} {body}"
    record("po 1. (synchronnim) pokusu", body)
    print(f"Po 1. pokusu: sync_status={body['sync_status']} desired={body['desired_price']} actual={body['actual_price']} last_error={body['last_error']}")
    assert body["sync_status"] == "OUT_OF_SYNC", "Po selhani MUSI byt OUT_OF_SYNC"
    assert body["desired_price"] == new_price, "desired_price MUSI odrazet zamer backendu i po selhani"
    assert body["actual_price"] == baseline_price, "actual_price se NESMI posunout, dokud neni potvrzeno"
    assert body["last_error"], "last_error MUSI obsahovat smysluplny duvod selhani"

    job_id, item_id = latest_job_item_for_device(device_id)
    assert job_id and item_id, "Nenalezen job/item pro zarizeni"
    print(f"job_id={job_id} item_id={item_id}")

    status, body = call("GET", f"/api/esl/jobs/{job_id}", token=token)
    assert status == 200, f"{status} {body}"
    item_snapshot = next(i for i in body["items"] if i["id"] == item_id)
    assert item_snapshot["attempts"] == 1
    assert item_snapshot["status"] == "RETRYING", (
        "Item musi byt po 1. pokusu RETRYING (attempts < max_attempts), "
        f"skutecnost: {item_snapshot['status']}"
    )
    print(f"job.status={body['status']} item.status={item_snapshot['status']} item.attempts={item_snapshot['attempts']}")

    print(
        "\n== 7) DULEZITE: NEVOLAME /retry. Jen cekame a pollujeme, "
        "dokud automaticky bezici celery_worker sam neprovede 2. pokus. =="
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
    assert final_item["status"] == "SUCCESS", (
        f"Automaticky retry musel skoncit jako SUCCESS, skutecnost: {final_item['status']} "
        f"(last_error={final_item['last_error']})"
    )
    assert final_item["attempts"] == 2, f"Ocekavany pocet pokusu: 2 (1 fail + 1 automaticky), skutecnost: {final_item['attempts']}"
    assert final_item["last_error"] is None, "last_error musi byt po uspechu vycisten"
    assert final_job_status == "SUCCESS"

    print("\n== 8) Overeni finalniho stavu zarizeni ==")
    status, body = call("GET", f"/api/esl/{device_id}", token=token)
    assert status == 200, f"{status} {body}"
    record("finalni stav zarizeni", body)
    print(json.dumps(body, indent=2, ensure_ascii=False))
    assert body["sync_status"] == "IN_SYNC"
    assert body["actual_price"] == body["desired_price"] == new_price
    assert body["last_error"] is None

    print("\n== 9) Casova osa (timestamps jednotlivych kroku) ==")
    for elapsed, label, snapshot in timeline:
        print(f"  t+{elapsed:>5.2f}s  {label}")

    print("\n=== TEST A (AUTOMATICKY) : PASS ===")
    print(f"product_id={product_id}")
    print(f"device_id={device_id}")
    print(f"hardware_id={hw_id}")
    print(f"job_id={job_id}")
    print(f"item_id={item_id}")
    print(f"finalni attempts={final_item['attempts']} item.status={final_item['status']} job.status={final_job_status}")
    print(f"desired_price={new_price} actual_price={new_price} sync_status=IN_SYNC")


if __name__ == "__main__":
    main()
