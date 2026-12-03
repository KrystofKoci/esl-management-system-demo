"""
Integracni test USER ATTRIBUTION / "KDO PROVEDL ZMENU" pres REALNE HTTP API,
vcetne SKUTECNE bezicich celery_worker (automaticky retry) a celery_beat
(offline/recovery reconciliace) kontejneru — viz claude/user-attribution-esl.md
pro plnou analyzu a test_device_timeline_integration.py pro puvodni timeline
integracni test, jehoz strukturu tento skript rozsiruje o overeni `actor` pole.

SCENAR (viz zadani, bod 13):
  1) Login jako uzivatel A (existujici demo admin ucet).
  2) Manualni zmena ceny (1. pokus deterministicky selze, manualni retry ->
     SUCCESS) -> vsechny vysledne AuditLog zaznamy MUSI mit actor = uzivatel A.
  3) Priradit produkt k novemu zarizeni -> ESL_ASSIGNED + navazujici
     ESL_UPDATE_SUCCEEDED taky actor = uzivatel A.
  4) Zarizeni OFFLINE + zmena ceny (selze, zustane OUT_OF_SYNC) -> pockat na
     REALNY celery_beat poll -> ESL_OFFLINE (SystemEvent) = SYSTEM.
  5) Zarizeni zpet ONLINE -> pockat na REALNY celery_beat poll ->
     DEVICE_ONLINE_RECOVERED (SystemEvent) = SYSTEM A automaticka
     AUTO_RECONCILIATION (AuditLog, bez zasahu uzivatele) = SYSTEM.
  6) Primy DB insert "starsiho" AuditLog zaznamu (user_id bez dohledatelneho
     jmena) -> timeline endpoint se NESMI zhroutit, actor = UNKNOWN/"Neznamy".
  7) GET /api/esl/{device_id}/timeline -> over VSECHNY actor hodnoty najednou.

DULEZITE K CASOVANI: kroky 4 a 5 kazdy cekaji na REALNY celery_beat schedule
("poll-device-states-every-5-minutes" v app/worker.py) — beh tohoto skriptu
proto muze trvat az ~10-12 minut.

Predpoklad: `docker compose up` bezi VCETNE `celery_worker` i `celery_beat`.

Spustit uvnitr backend kontejneru:
    docker compose exec backend python test_device_timeline_actor_integration.py
"""
import json
import time
import uuid
import urllib.request
import urllib.error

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
    """Read-only diagnostika (stejny princip jako test_device_timeline_integration.py):
    dohledame posledni ESLUpdateJobItem primo v DB, protoze API odpoved
    zmeny ceny/assign job_id/item_id sama nevraci."""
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


def insert_legacy_audit_row(tenant_id: str, device_id: str) -> str:
    """
    Simuluje AuditLog zaznam zapsany PRED zavedenim actor attribution vubec:
    `user_id = NULL`, `user_display_name = NULL`, `source="MANUAL"` (job.reason,
    ktery pouzivaji i LIDSKY iniciovane joby, tedy neni v timeline_service._SYSTEM_SOURCES
    a nemuze se bezpecne vydavat za SYSTEM) — presne pripad, ktery timeline
    musi vykreslit jako UNKNOWN/"Neznamy", ne spadnout.

    POZOR (oprava po nalezu z prvniho behu): `AuditLog.user_id` ma FK na
    `users.id` — nahodne/neexistujici UUID by FK porusilo (ForeignKeyViolation)
    a navic by netestovalo skutecny legacy stav. Skutecny legacy zaznam ma
    `user_id` legitimne NULL (sloupec je nullable), ne nahodne cizi UUID.
    Zapisuje se PRIMO pres AuditLog model (obchazi write_audit_log zamerne —
    write_audit_log by bez user_id a bez system_actor=True nic nedomyslel,
    ale zapis primo modelem je jednoznacnejsi demonstrace legacy radku).
    """
    from datetime import datetime, timezone
    from app.db.session import SessionLocal
    from app.models.audit import AuditLog, AuditAction

    db = SessionLocal()
    try:
        entry = AuditLog(
            tenant_id=uuid.UUID(tenant_id), timestamp=datetime.now(timezone.utc),
            user_id=None, user_display_name=None, action=AuditAction.ESL_UPDATE_REQUESTED,
            entity_type="ESLDevice", entity_id=device_id, source="MANUAL", success=True,
        )
        db.add(entry)
        db.commit()
        db.refresh(entry)
        return str(entry.id)
    finally:
        db.close()


def main():
    timeline_log = []
    t_start = time.monotonic()

    def record(label):
        elapsed = round(time.monotonic() - t_start, 2)
        timeline_log.append((elapsed, label))
        print(f"  t+{elapsed:>6.2f}s  {label}")

    print("== 1) Login jako uzivatel A ==")
    status, body = call("POST", "/api/auth/login", {
        "tenant_slug": "demo", "email": "admin@demo.example", "password": "ChangeMe123!",
    })
    assert status == 200, f"Login selhal: {status} {body}"
    token = body["access_token"]

    status, me_body = call("GET", "/api/auth/me", token=token)
    assert status == 200, f"{status} {me_body}"
    user_a_id = me_body["id"]
    user_a_expected_name = me_body["full_name"] or me_body["email"]
    print(f"OK: prihlasen jako user_id={user_a_id} display_name='{user_a_expected_name}'")

    print("\n== 2) Vytvor produkt + ESL zarizeni, priraď (ESL_ASSIGNED + baseline update) ==")
    status, body = call("POST", "/api/products", {"name": f"Actor Test {uuid.uuid4().hex[:6]}", "base_price": 40.00}, token=token)
    assert status == 201, f"{status} {body}"
    product_id = body["id"]

    hw = f"TEST-ACTOR-{uuid.uuid4().hex[:8]}"
    status, body = call("POST", "/api/esl", {"hardware_id": hw, "adapter_type": "simulator"}, token=token)
    assert status == 201, f"{status} {body}"
    device_id = body["id"]

    status, body = call("POST", f"/api/esl/{device_id}/assign", {"product_id": product_id}, token=token)
    assert status == 200 and body["sync_status"] == "IN_SYNC", f"Baseline assign neuspel: {body}"
    print(f"OK: device_id={device_id} hardware_id={hw} sync_status={body['sync_status']}")
    record("baseline ONLINE + IN_SYNC (assign uzivatelem A)")

    print("\n== 3) Manualni zmena ceny uzivatelem A (1. pokus selze, manualni retry -> SUCCESS) ==")
    status, body = call("POST", f"/api/esl/{device_id}/simulate-update-failure?count=1", token=token)
    assert status == 200, f"{status} {body}"

    new_price = 55.55
    status, body = call("POST", f"/api/products/{product_id}/price", {"new_price": new_price, "currency": "CZK"}, token=token)
    assert status == 200, f"{status} {body}"

    price_job_id, price_item_id = latest_job_item_for_device(device_id)
    assert price_job_id and price_item_id, "Nenalezen job/item po zmene ceny"
    status, body = call("GET", f"/api/esl/jobs/{price_job_id}", token=token)
    assert status == 200, f"{status} {body}"
    item = next(i for i in body["items"] if i["id"] == price_item_id)
    assert item["status"] == "RETRYING", f"Ocekavano RETRYING po prvnim selhani: {item}"

    status, body = call("POST", f"/api/esl/jobs/{price_job_id}/items/{price_item_id}/retry", token=token)
    assert status == 200 and body["status"] == "SUCCESS", f"Manualni retry mel uspet: {body}"
    print(f"OK: cenova zmena job_id={price_job_id} item_id={price_item_id} FAILED->SUCCESS (manualni retry uzivatelem A)")
    record("manualni zmena ceny: FAILED + SUCCESS (uzivatel A)")

    print("\n== 4) Zarizeni OFFLINE + zmena ceny za offline (zustane OUT_OF_SYNC) ==")
    status, body = call("POST", f"/api/esl/{device_id}/simulate-offline", token=token)
    assert status == 200, f"{status} {body}"
    status, body = call("POST", f"/api/products/{product_id}/price", {"new_price": 77.70, "currency": "CZK"}, token=token)
    assert status == 200, f"{status} {body}"
    record("device OFFLINE (status) + cena zmenena za offline (bude cekat na reconciliaci)")

    print(
        "\n== 5) Cekej na REALNY celery_beat poll -> ESL_OFFLINE event (SYSTEM) "
        f"(muze trvat az {int(RECONCILIATION_POLL_TIMEOUT_SECONDS)}s) =="
    )
    deadline = time.monotonic() + RECONCILIATION_POLL_TIMEOUT_SECONDS
    offline_found = False
    last_progress = 0.0
    while time.monotonic() < deadline:
        status, body = call("GET", f"/api/esl/{device_id}/timeline?source=SYSTEM_EVENT&type=ESL_OFFLINE", token=token)
        assert status == 200, f"{status} {body}"
        if body["items"]:
            offline_found = True
            break
        elapsed = time.monotonic() - t_start
        if elapsed - last_progress >= 15:
            last_progress = elapsed
            print(f"  t+{round(elapsed, 1)}s: ESL_OFFLINE zatim v timeline neni, cekam na celery_beat...")
        time.sleep(POLL_INTERVAL_SECONDS)
    assert offline_found, f"TIMEOUT ({RECONCILIATION_POLL_TIMEOUT_SECONDS}s) - ESL_OFFLINE se v timeline neobjevil. Bezi celery_beat?"
    record("ESL_OFFLINE v timeline")
    print("OK")

    print("\n== 6) Zarizeni zpet ONLINE -> cekej na REALNOU automatickou reconciliaci (SYSTEM) ==")
    status, body = call("POST", f"/api/esl/{device_id}/simulate-online", token=token)
    assert status == 200, f"{status} {body}"
    record("device ONLINE (status)")

    deadline = time.monotonic() + RECONCILIATION_POLL_TIMEOUT_SECONDS
    recovered_found = False
    last_progress = 0.0
    while time.monotonic() < deadline:
        status, body = call("GET", f"/api/esl/{device_id}", token=token)
        assert status == 200, f"{status} {body}"
        if body["sync_status"] == "IN_SYNC":
            recovered_found = True
            break
        elapsed = time.monotonic() - t_start
        if elapsed - last_progress >= 15:
            last_progress = elapsed
            print(f"  t+{round(elapsed, 1)}s: jeste ne IN_SYNC, cekam na automatickou reconciliaci...")
        time.sleep(POLL_INTERVAL_SECONDS)
    assert recovered_found, f"TIMEOUT ({RECONCILIATION_POLL_TIMEOUT_SECONDS}s) - zarizeni se automaticky nedosynchronizovalo"
    record("automaticka reconciliace dokoncena (device IN_SYNC)")
    print("OK")

    print("\n== 7) Primy insert 'starsiho' AuditLog zaznamu bez dohledatelneho jmena (legacy) ==")
    # /api/auth/me nevraci tenant_id primo — dohledame ho primo z jiz existujiciho zarizeni.
    from app.db.session import SessionLocal
    from app.models.esl import ESLDevice
    db = SessionLocal()
    try:
        device_row = db.get(ESLDevice, uuid.UUID(device_id))
        tenant_id = str(device_row.tenant_id)
    finally:
        db.close()
    legacy_id = insert_legacy_audit_row(tenant_id, device_id)
    print(f"OK: legacy AuditLog radek vlozen (id={legacy_id}, user_id=NULL, user_display_name=NULL, source=MANUAL)")
    record("legacy AuditLog radek vlozen primo do DB")

    print("\n== 8) Nacti kompletni timeline a over VSECHNY actor hodnoty ==")
    status, body = call("GET", f"/api/esl/{device_id}/timeline?limit=200", token=token)
    assert status == 200, f"{status} {body}"
    items = body["items"]
    assert body["device_id"] == device_id

    by_id = {i["id"]: i for i in items}

    # -- USER actor: ESL_ASSIGNED a vsechny ESL_UPDATE_* z manualnich akci uzivatele A --
    assigned = [i for i in items if i["type"] == "ESL_ASSIGNED"]
    assert len(assigned) == 1, f"Ocekavan 1x ESL_ASSIGNED: {assigned}"
    assert assigned[0]["actor"]["type"] == "USER"
    assert assigned[0]["actor"]["user_id"] == user_a_id
    assert assigned[0]["actor"]["display_name"] == user_a_expected_name

    manual_price_attempts = [i for i in items if i.get("job_id") == price_job_id]
    assert len(manual_price_attempts) == 2, f"Ocekavany 2 pokusy (FAILED+SUCCESS) pro manualni cenovou zmenu: {manual_price_attempts}"
    for a in manual_price_attempts:
        assert a["actor"]["type"] == "USER", f"Manualni cenova zmena MUSI mit actor=USER: {a}"
        assert a["actor"]["user_id"] == user_a_id
        assert a["actor"]["display_name"] == user_a_expected_name
    print(f"OK: USER actor spravne pro ESL_ASSIGNED a {len(manual_price_attempts)} pokus(y) manualni cenove zmeny (display_name='{user_a_expected_name}')")

    # -- SYSTEM actor: SystemEvent (ESL_OFFLINE/DEVICE_ONLINE_RECOVERED) a AUTO_RECONCILIATION --
    offline_events = [i for i in items if i["type"] == "ESL_OFFLINE"]
    recovered_events = [i for i in items if i["type"] == "DEVICE_ONLINE_RECOVERED"]
    assert len(offline_events) == 1 and len(recovered_events) == 1, f"{offline_events} / {recovered_events}"
    for e in offline_events + recovered_events:
        assert e["source"] == "SYSTEM_EVENT"
        assert e["actor"]["type"] == "SYSTEM", f"SystemEvent MUSI byt actor=SYSTEM: {e}"
        assert e["actor"]["display_name"] == "SYSTEM"
        assert e["actor"]["user_id"] is None

    recon_requested = [i for i in items if i["type"] == "ESL_UPDATE_REQUESTED" and "AUTO_RECONCILIATION" in i["message"]]
    assert len(recon_requested) >= 1, f"Automaticka reconciliace nenalezena v timeline: {[i['message'] for i in items if i['type']=='ESL_UPDATE_REQUESTED']}"
    recon_job_ids = {i["job_id"] for i in recon_requested}
    recon_succeeded = [i for i in items if i["type"] == "ESL_UPDATE_SUCCEEDED" and i["job_id"] in recon_job_ids]
    assert len(recon_succeeded) >= 1, "Automaticka reconciliace musi mit navazujici ESL_UPDATE_SUCCEEDED"
    for r in recon_requested + recon_succeeded:
        assert r["actor"]["type"] == "SYSTEM", f"AUTO_RECONCILIATION MUSI byt actor=SYSTEM, nikdy uzivatel: {r}"
        assert r["actor"]["display_name"] == "SYSTEM"
        assert r["actor"]["user_id"] is None
    print("OK: SYSTEM actor spravne pro ESL_OFFLINE, DEVICE_ONLINE_RECOVERED a AUTO_RECONCILIATION (nikdy chybne prirazeno uzivateli)")

    # -- UNKNOWN actor: legacy zaznam bez dohledatelneho jmena, timeline se NEZHROUTILA --
    assert legacy_id in by_id, "Timeline endpoint spadl nebo legacy zaznam vynechal, misto vykresleni jako UNKNOWN"
    legacy_actor = by_id[legacy_id]["actor"]
    assert legacy_actor["type"] == "UNKNOWN", f"Legacy zaznam bez jmena musi byt UNKNOWN: {legacy_actor}"
    assert legacy_actor["display_name"] == "Neznámý"
    print("OK: legacy AuditLog zaznam bez dohledatelneho jmena vykreslen jako UNKNOWN/'Neznámý', timeline nespadla")
    record("vsechny actor hodnoty (USER/SYSTEM/UNKNOWN) overeny")

    print("\n== Casova osa ==")
    for elapsed, label in timeline_log:
        print(f"  t+{elapsed:>6.2f}s  {label}")

    print("\n=== VYSLEDEK ===")
    print(f"device_id={device_id} hardware_id={hw}")
    print(f"user A: user_id={user_a_id} display_name='{user_a_expected_name}'")
    print(f"timeline polozek: {len(items)}")
    print("USER  -> ESL_ASSIGNED + manualni cenova zmena (FAILED, SUCCESS)")
    print("SYSTEM -> ESL_OFFLINE, DEVICE_ONLINE_RECOVERED, AUTO_RECONCILIATION")
    print("UNKNOWN -> 1x legacy AuditLog zaznam bez dohledatelneho jmena")

    print("\n=== DEVICE TIMELINE ACTOR TEST: PASS ===")


if __name__ == "__main__":
    main()
