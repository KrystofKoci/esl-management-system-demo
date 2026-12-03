"""
Integracni test SCENARE B (trvale selhani -> vycerpani retry -> FAILED) pres realne HTTP API.

Spustit uvnitr backend kontejneru:
    docker compose exec backend python test_retry_scenario_B.py

Stejne pravidlo jako u scenare A: DB (SessionLocal) se cte JEN pro dohledani
job_id/item_id, samotny retry vzdy jde pres skutecny /retry endpoint.
"""
import json
import uuid
import urllib.request
import urllib.error

BASE = "http://localhost:8000"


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
    print("== 1) Login ==")
    status, body = call("POST", "/api/auth/login", {
        "tenant_slug": "demo", "email": "admin@demo.example", "password": "ChangeMe123!",
    })
    assert status == 200, f"Login selhal: {status} {body}"
    token = body["access_token"]
    print("OK")

    print("\n== 2) Vytvor testovaci produkt (base_price=30.00) ==")
    status, body = call("POST", "/api/products", {"name": f"Retry Test B {uuid.uuid4().hex[:6]}", "base_price": 30.00}, token=token)
    assert status == 201, f"{status} {body}"
    product_id = body["id"]
    print(f"product_id={product_id} base_price={body['base_price']}")

    print("\n== 3) Vytvor testovaci ESL zarizeni ==")
    hw_id = f"TEST-RETRY-B-{uuid.uuid4().hex[:8]}"
    status, body = call("POST", "/api/esl", {"hardware_id": hw_id, "adapter_type": "simulator"}, token=token)
    assert status == 201, f"{status} {body}"
    device_id = body["id"]
    print(f"device_id={device_id} hardware_id={hw_id}")

    print("\n== 4) Prirad zarizeni k produktu (baseline update, MUSI uspet) ==")
    status, body = call("POST", f"/api/esl/{device_id}/assign", {"product_id": product_id}, token=token)
    assert status == 200 and body["sync_status"] == "IN_SYNC", f"Baseline update neuspelo: {body}"
    baseline_price = body["actual_price"]
    print(f"OK baseline: actual_price={baseline_price} (tuto hodnotu NESMI zadny nasledujici pokus falesne prepsat)")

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
    print(f"Po 1. pokusu: sync_status={body['sync_status']} desired={body['desired_price']} actual={body['actual_price']} last_error={body['last_error']}")
    assert body["sync_status"] == "OUT_OF_SYNC"
    assert body["actual_price"] == baseline_price, "actual_price se nesmi posunout pri selhani"

    job_id, item_id, max_attempts = latest_job_item_for_device(device_id)
    assert job_id and item_id, "Nenalezen job/item pro zarizeni"
    print(f"job_id={job_id} item_id={item_id} max_attempts={max_attempts}")

    print("\n== 7) Opakuj retry pres skutecny /retry endpoint, dokud nedosahne terminalniho stavu ==")
    status_now = "RETRYING"
    attempts_used = 1
    safety_limit = max_attempts + 2  # jen pojistka, aby TEST sam neuvazl pri pripadnem infinite-loop bugu
    loops = 0
    while status_now == "RETRYING" and loops < safety_limit:
        status, body = call("POST", f"/api/esl/jobs/{job_id}/items/{item_id}/retry", token=token)
        assert status == 200, f"{status} {body}"
        status_now = body["status"]
        attempts_used = body["attempts"]
        loops += 1
        print(f"  retry #{loops}: status={status_now} attempts={attempts_used} last_error={body['last_error']}")

    assert loops < safety_limit, "PODEZRENI NA INFINITE RETRY LOOP - bezpecnostni limit vycerpan bez terminalniho stavu"
    assert status_now == "FAILED", f"Item musi skoncit jako FAILED, skutecnost: {status_now}"
    assert attempts_used == max_attempts, f"Musi se vycerpat presne max_attempts={max_attempts} pokusu, skutecnost: {attempts_used}"

    print("\n== 8) Overeni finalniho stavu zarizeni (PO vycerpani retry) ==")
    status, body = call("GET", f"/api/esl/{device_id}", token=token)
    assert status == 200, f"{status} {body}"
    print(json.dumps(body, indent=2, ensure_ascii=False))
    assert body["sync_status"] == "OUT_OF_SYNC"
    assert body["actual_price"] == baseline_price, "actual_price se NESMI falesne prepsat na desired_price"
    assert body["desired_price"] == new_price, "desired_price musi odrazet zamer backendu i po vycerpanem retry"
    assert body["last_error"], "last_error musi obsahovat smysluplny duvod selhani"

    print("\n== 9) Vrat zarizeni do normalniho rezimu (cleanup always_fail) ==")
    status, body = call("POST", f"/api/esl/{device_id}/simulate-update-recovery", token=token)
    assert status == 200, f"{status} {body}"
    print(body["detail"])

    print("\n== 10) Bonus: over, ze se simulator skutecne vratil do normalu (manualni update ted MUSI uspet) ==")
    status, body = call("POST", f"/api/esl/{device_id}/update", token=token)
    assert status == 200, f"{status} {body}"
    assert body["sync_status"] == "IN_SYNC", "Po /simulate-update-recovery musi dalsi update uspet"
    assert body["actual_price"] == new_price
    print(f"OK po recovery: sync_status={body['sync_status']} actual_price={body['actual_price']}")

    print("\n=== TEST B: PASS ===")
    print(f"product_id={product_id}")
    print(f"device_id={device_id}")
    print(f"hardware_id={hw_id}")
    print(f"job_id={job_id}")
    print(f"item_id={item_id}")


if __name__ == "__main__":
    main()
