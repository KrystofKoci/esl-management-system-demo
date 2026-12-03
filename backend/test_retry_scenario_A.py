"""
Integracni test SCENARE A (docasne selhani -> retry -> uspech) pres realne HTTP API.

Spustit uvnitr backend kontejneru:
    docker compose exec backend python test_retry_scenario_A.py

Skript pouziva realne HTTP endpointy pro VSECHNY akce (login, vytvoreni produktu
a zarizeni, assign, zmena ceny, failure injection, retry). Primy pristup k DB
(SessionLocal) se pouziva VYHRADNE pro dohledani job_id/item_id posledniho
update jobu (API tyto ID jinak nevraci) - samotny retry probehne pres skutecny
POST /api/esl/jobs/{job_id}/items/{item_id}/retry endpoint, nikdy manipulaci DB.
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
        return (str(item.job_id), str(item.id)) if item else (None, None)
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

    print("\n== 2) Vytvor testovaci produkt (base_price=50.00) ==")
    status, body = call("POST", "/api/products", {"name": f"Retry Test A {uuid.uuid4().hex[:6]}", "base_price": 50.00}, token=token)
    assert status == 201, f"{status} {body}"
    product_id = body["id"]
    print(f"product_id={product_id} base_price={body['base_price']}")

    print("\n== 3) Vytvor testovaci ESL zarizeni ==")
    hw_id = f"TEST-RETRY-A-{uuid.uuid4().hex[:8]}"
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
    print(f"Po 1. pokusu: sync_status={body['sync_status']} desired={body['desired_price']} actual={body['actual_price']} last_error={body['last_error']}")
    assert body["sync_status"] == "OUT_OF_SYNC", "Po selhani MUSI byt OUT_OF_SYNC"
    assert body["desired_price"] == new_price, "desired_price MUSI odrazet zamer backendu i po selhani"
    assert body["actual_price"] == baseline_price, "actual_price se NESMI posunout, dokud neni potvrzeno"
    assert body["last_error"], "last_error MUSI obsahovat smysluplny duvod selhani"

    job_id, item_id = latest_job_item_for_device(device_id)
    assert job_id and item_id, "Nenalezen job/item pro zarizeni"
    print(f"job_id={job_id} item_id={item_id}")

    print("\n== 7) Retry pres skutecny /retry endpoint -> MUSI uspet (2. pokus) ==")
    status, body = call("POST", f"/api/esl/jobs/{job_id}/items/{item_id}/retry", token=token)
    assert status == 200, f"{status} {body}"
    print(f"item status={body['status']} attempts={body['attempts']} last_error={body['last_error']}")
    assert body["status"] == "SUCCESS", "Retry musi skoncit jako SUCCESS"
    assert body["attempts"] == 2, f"Ocekavany pocet pokusu: 2 (1 fail + 1 success), skutecnost: {body['attempts']}"
    assert body["last_error"] is None, "last_error musi byt po uspechu vycisten"

    print("\n== 8) Overeni finalniho stavu zarizeni ==")
    status, body = call("GET", f"/api/esl/{device_id}", token=token)
    assert status == 200, f"{status} {body}"
    print(json.dumps(body, indent=2, ensure_ascii=False))
    assert body["sync_status"] == "IN_SYNC"
    assert body["actual_price"] == body["desired_price"] == new_price
    assert body["last_error"] is None

    print("\n=== TEST A: PASS ===")
    print(f"product_id={product_id}")
    print(f"device_id={device_id}")
    print(f"hardware_id={hw_id}")
    print(f"job_id={job_id}")
    print(f"item_id={item_id}")


if __name__ == "__main__":
    main()
