"""
Integracni test SCENARE C - jeden ESLUpdateJob, DVE zarizeni, AUTOMATICKY
Celery retry pro jen jedno z nich, pres realne HTTP API a se SKUTECNE bezicim
`celery_worker` kontejnerem.

Scenar:
  - zarizeni A i B jsou prirazena ke STEJNEMU produktu (baseline update, oboje
    MUSI uspet uz na 1. pokus - zadna failure injection zatim neni nastavena).
  - AZ PO baseline se nastavi fail_next_n_updates=1 VYHRADNE na zarizeni B.
  - zmena ceny produktu vytvori JEDEN ESLUpdateJob se dvema polozkami (A, B) -
    viz propagate_price_change_to_assigned_devices() v esl_update_service.py.
  - 1. (synchronni) pokus: A -> SUCCESS, B -> RETRYING.
  - /retry SE NEVOLA. Jen se polluje, dokud bezici celery_worker sam
    nezpracuje naplanovany automaticky retry pro B.
  - B -> SUCCESS, cely job -> SUCCESS.

KRITICKA KONTROLA (ne jen item.attempts):
  Overujeme pocet SKUTECNYCH update_display() prikazu pro kazde zarizeni
  pres tabulku `esl_renders` (ESLUpdateJobItem/ESLRender) - `process_job_item()`
  v esl_update_service.py vytvori presne jeden ESLRender radek TESNE PRED
  kazdym volanim adapter.update_display(), a to i kdyz adapter prikaz odmitne
  (viz vetev "not result.success" - render uz je v tu chvili flush-nuty a
  branch koncí db.commit(), takze radek zustane). Pocet radku v `esl_renders`
  pro dane esl_device_id je tedy spolehlivy, uz DNES existujici audit-trail
  poctu skutecne odeslanych prikazu - zadna nova instrumentace produkcniho
  kodu ani simulatoru nebyla potreba. Primy DB pristup pouzivame VYHRADNE
  jako read-only diagnostiku (stejny princip jako dohledani job_id/item_id v
  test_retry_scenario_A_automatic.py/B_automatic.py) - zadny zapis, zadne
  obchazeni /retry.

Predpoklad: `docker compose up` bezi VCETNE celery_worker.

Spustit uvnitr backend kontejneru:
    docker compose exec backend python test_retry_scenario_C_multi_device.py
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
    """Read-only diagnostika: dohledani job_id/item_id posledniho update jobu
    pro dane zarizeni (API tyto ID jinak nevraci primo po price change)."""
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


def count_update_commands(device_id: str) -> int:
    """Read-only diagnostika: pocet radku v esl_renders pro dane zarizeni =
    pocet SKUTECNYCH adapter.update_display() prikazu, ktere kdy pro toto
    zarizeni byly vytvoreny (viz docstring modulu vyse) - VCETNE baseline
    assign update i vsech pokusu (uspesnych i odmitnutych) v ramci testu."""
    from app.db.session import SessionLocal
    from app.models.esl import ESLRender
    db = SessionLocal()
    try:
        return db.query(ESLRender).filter(ESLRender.esl_device_id == uuid.UUID(device_id)).count()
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

    print("\n== 2) Vytvor SPOLECNY testovaci produkt (base_price=25.00) pro obe zarizeni ==")
    status, body = call("POST", "/api/products", {"name": f"Auto Retry Test C {uuid.uuid4().hex[:6]}", "base_price": 25.00}, token=token)
    assert status == 201, f"{status} {body}"
    product_id = body["id"]
    print(f"product_id={product_id} base_price={body['base_price']}")

    print("\n== 3) Vytvor dve testovaci ESL zarizeni (A, B) ==")
    hw_a = f"TEST-AUTORETRY-C-A-{uuid.uuid4().hex[:8]}"
    status, body = call("POST", "/api/esl", {"hardware_id": hw_a, "adapter_type": "simulator"}, token=token)
    assert status == 201, f"{status} {body}"
    device_a_id = body["id"]
    print(f"device_A_id={device_a_id} hardware_id={hw_a}")

    hw_b = f"TEST-AUTORETRY-C-B-{uuid.uuid4().hex[:8]}"
    status, body = call("POST", "/api/esl", {"hardware_id": hw_b, "adapter_type": "simulator"}, token=token)
    assert status == 201, f"{status} {body}"
    device_b_id = body["id"]
    print(f"device_B_id={device_b_id} hardware_id={hw_b}")

    print("\n== 4) Prirad OBE zarizeni ke spolecnemu produktu (baseline update, MUSI uspet - bez failure injection) ==")
    status, body = call("POST", f"/api/esl/{device_a_id}/assign", {"product_id": product_id}, token=token)
    assert status == 200 and body["sync_status"] == "IN_SYNC", f"Baseline update A neuspelo: {body}"
    print(f"OK baseline A: actual_price={body['actual_price']}")

    status, body = call("POST", f"/api/esl/{device_b_id}/assign", {"product_id": product_id}, token=token)
    assert status == 200 and body["sync_status"] == "IN_SYNC", f"Baseline update B neuspelo: {body}"
    print(f"OK baseline B: actual_price={body['actual_price']}")

    print("\n== 5) AZ TEĎ nastav failure injection VYHRADNE na zarizeni B (fail_next_n_updates=1) ==")
    status, body = call("POST", f"/api/esl/{device_b_id}/simulate-update-failure?count=1", token=token)
    assert status == 200, f"{status} {body}"
    print(body["detail"])
    print("(zarizeni A nema zadnou failure injection)")

    print("\n== 6) Zmen cenu SPOLECNEHO produktu -> vytvori JEDEN job pro A i B ==")
    new_price = 33.00
    status, body = call("POST", f"/api/products/{product_id}/price", {"new_price": new_price, "currency": "CZK"}, token=token)
    assert status == 200, f"{status} {body}"
    print(f"Cena zmenena na {body['new_price']}")

    job_id, item_b_id = latest_job_item_for_device(device_b_id)
    _, item_a_id = latest_job_item_for_device(device_a_id)
    assert job_id and item_a_id and item_b_id, "Nenalezen job/item pro zarizeni A nebo B"
    print(f"job_id={job_id} item_A_id={item_a_id} item_B_id={item_b_id}")

    status, body = call("GET", f"/api/esl/jobs/{job_id}", token=token)
    assert status == 200, f"{status} {body}"
    items_by_id = {i["id"]: i for i in body["items"]}
    assert set(items_by_id.keys()) == {item_a_id, item_b_id}, "Job neobsahuje presne polozky A a B"
    item_a = items_by_id[item_a_id]
    item_b = items_by_id[item_b_id]
    record("po 1. (synchronnim) pokusu", {"job_status": body["status"], "A": item_a, "B": item_b})
    print(f"Po 1. pokusu: job.status={body['status']}")
    print(f"  A: status={item_a['status']} attempts={item_a['attempts']} last_error={item_a['last_error']}")
    print(f"  B: status={item_b['status']} attempts={item_b['attempts']} last_error={item_b['last_error']}")

    assert item_a["status"] == "SUCCESS", f"Zarizeni A muselo uspet na 1. pokus, skutecnost: {item_a['status']}"
    assert item_a["attempts"] == 1
    assert item_b["status"] == "RETRYING", f"Zarizeni B melo po 1. pokusu byt RETRYING, skutecnost: {item_b['status']}"
    assert item_b["attempts"] == 1

    print(
        "\n== 7) DULEZITE: NEVOLAME /retry. Jen cekame a pollujeme, dokud "
        "automaticky bezici celery_worker sam nezpracuje POUZE zarizeni B. =="
    )
    deadline = time.monotonic() + POLL_TIMEOUT_SECONDS
    final_item_a = item_a
    final_item_b = None
    final_job_status = None
    while time.monotonic() < deadline:
        status, body = call("GET", f"/api/esl/jobs/{job_id}", token=token)
        assert status == 200, f"{status} {body}"
        items_by_id = {i["id"]: i for i in body["items"]}
        cur_a = items_by_id[item_a_id]
        cur_b = items_by_id[item_b_id]
        record(f"poll (job.status={body['status']}, B.status={cur_b['status']}, B.attempts={cur_b['attempts']})", {
            "job_status": body["status"], "A": cur_a, "B": cur_b,
        })
        print(
            f"  t+{round(time.monotonic() - t_start, 1)}s: job.status={body['status']}  "
            f"A(status={cur_a['status']}, attempts={cur_a['attempts']})  "
            f"B(status={cur_b['status']}, attempts={cur_b['attempts']}, last_error={cur_b['last_error']})"
        )
        # Zarizeni A se NESMI zmenit behem cekani na retry zarizeni B.
        assert cur_a["status"] == "SUCCESS" and cur_a["attempts"] == 1, (
            f"Zarizeni A se zmenilo behem automatickeho retry zarizeni B! {cur_a}"
        )
        if cur_b["status"] in ("SUCCESS", "FAILED"):
            final_item_a = cur_a
            final_item_b = cur_b
            final_job_status = body["status"]
            break
        time.sleep(POLL_INTERVAL_SECONDS)

    assert final_item_b is not None, (
        f"TIMEOUT ({POLL_TIMEOUT_SECONDS}s) - zarizeni B nedosahlo terminalniho stavu. "
        "Bezi celery_worker kontejner? (docker compose ps)"
    )
    assert final_item_b["status"] == "SUCCESS", (
        f"Automaticky retry zarizeni B musel skoncit jako SUCCESS, skutecnost: {final_item_b['status']} "
        f"(last_error={final_item_b['last_error']})"
    )
    assert final_item_b["attempts"] == 2, f"Ocekavany pocet pokusu B: 2 (1 fail + 1 automaticky), skutecnost: {final_item_b['attempts']}"
    assert final_item_a["status"] == "SUCCESS" and final_item_a["attempts"] == 1
    assert final_job_status == "SUCCESS"

    print("\n== 8) KRITICKA KONTROLA: skutecny pocet update_display() prikazu per zarizeni (tabulka esl_renders) ==")
    # Kazde zarizeni melo 1 baseline update (krok 4) + pokusy z testovaneho jobu:
    #   A: 1 (baseline) + 1 (1. pokus, uspech)                         = 2
    #   B: 1 (baseline) + 1 (1. pokus, odmitnuto) + 1 (automaticky retry, uspech) = 3
    renders_a = count_update_commands(device_a_id)
    renders_b = count_update_commands(device_b_id)
    baseline_commands = 1
    test_job_commands_a = final_item_a["attempts"]
    test_job_commands_b = final_item_b["attempts"]
    record("pocet update_display prikazu (esl_renders)", {"A": renders_a, "B": renders_b})
    print(f"  A: celkem update prikazu v esl_renders = {renders_a} (baseline={baseline_commands} + test_job={test_job_commands_a})")
    print(f"  B: celkem update prikazu v esl_renders = {renders_b} (baseline={baseline_commands} + test_job={test_job_commands_b})")

    assert renders_a == baseline_commands + test_job_commands_a == 2, (
        f"Zarizeni A dostalo neocekavany pocet update_display prikazu ({renders_a}) - "
        "automaticky retry zarizeni B ho nesmel zasahnout!"
    )
    assert renders_b == baseline_commands + test_job_commands_b == 3, (
        f"Zarizeni B dostalo neocekavany pocet update_display prikazu ({renders_b})"
    )

    print("\n== 9) Overeni finalniho stavu obou zarizeni ==")
    status, body_a = call("GET", f"/api/esl/{device_a_id}", token=token)
    assert status == 200
    status, body_b = call("GET", f"/api/esl/{device_b_id}", token=token)
    assert status == 200
    record("finalni stav zarizeni", {"A": body_a, "B": body_b})
    assert body_a["sync_status"] == "IN_SYNC" and body_a["actual_price"] == body_a["desired_price"] == new_price
    assert body_b["sync_status"] == "IN_SYNC" and body_b["actual_price"] == body_b["desired_price"] == new_price
    assert body_a["last_error"] is None and body_b["last_error"] is None

    print("\n== 10) Casova osa (timestamps jednotlivych kroku) ==")
    for elapsed, label, snapshot in timeline:
        print(f"  t+{elapsed:>5.2f}s  {label}")

    print("\n=== VYSLEDEK ===")
    print("A:")
    print(f"  attempts = {final_item_a['attempts']}")
    print(f"  update commands = {renders_a}")
    print(f"  status = {final_item_a['status']}")
    print("B:")
    print(f"  attempts = {final_item_b['attempts']}")
    print(f"  update commands = {renders_b}")
    print(f"  status = {final_item_b['status']}")
    print("JOB:")
    print(f"  status = {final_job_status}")

    print("\n=== TEST C: PASS ===")
    print(f"product_id={product_id}")
    print(f"device_A_id={device_a_id} hardware_id={hw_a}")
    print(f"device_B_id={device_b_id} hardware_id={hw_b}")
    print(f"job_id={job_id}")


if __name__ == "__main__":
    main()
