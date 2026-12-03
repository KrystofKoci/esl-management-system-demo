"""8A-2B-7 §58/§59: DEV smoke dispatcheru a circuit breakeru nad simulátorem (běží v DEV backend kontejneru).
Fyzické kroky uvolněné dispatcherem provádí skutečný DEV celery_worker (zpráva s tokenem lease).

    docker compose exec -T backend python - < scripts/dev_smoke.py          # jen DEV; vyžaduje běžící worker a beat

Scénáře 1–9 jsou beze změny z 8A-2B-8 (původní skript: sha256 v backend/perf/results/8a-2b-9/
dev_smoke_2b8_original.sha256). 8A-2B-9 přidává:
  * výběr tenantu — proměnná SMOKE_TENANT (výchozí `demo`); bez ní by si skript po demo seedu vybral gateway
    demo tenantu a čísla by nešla srovnat s 8A-2B-8,
  * tři invarianty CELKOVÉHO stavu (otevřené circuity, otevřené hardware incidenty, nedorovnané gateway) se počítají
    jako to, co po smoke zůstalo NAVÍC proti stavu před ním — demo seed (scripts/seed_demo_topology.py) má
    záměrně OFFLINE gateway, takže absolutní nula už neplatí; smoke po sobě nesmí nechat nic,
  * scénář 10: výpadek gateway -> prodejna v seznamu výjimek do 2 intervalů přepočtu -> po obnově zmizí,
  * scénář 11: každý čítač dashboardu a souhrnu prodejny == `total` seznamu, na který vede (přes API),
  * 8A-2B-10, scénář 12: změna ceny produktu v demo tenantu (POST /api/products/{id}/price) -> 1 render na render
    profil -> zařízení potvrzená přes simulátor -> náhled z ArtifactStore ukazuje novou cenu (ETag, 304),
  * 8A-2B-9B, scénář 13: tři pohledy dashboardu přes API — síť (group_by region / město, součet skupin == celek),
    oblast (store manager s více prodejnami) a prodejna (admin „zobrazit jako“; čísla == souhrn prodejny),
  * měření: request path dashboardu nečte esl_devices / hardware_operations a má stejný počet SQL při 38 i
    9 000 ESL; přepočet souhrnů má pevný počet SQL a nikoho nenechá čekat na zámek.

8A-2B-11P — NEZÁVISLÝ SMOKE: výchozí tenant je `demo-retail-42` (demo data, se kterými se ručně nepracuje); na `demo`
se smoke nespoléhá a nemění ho. Scénáře 1–11 běží v prodejně vybrané tak, aby před smoke NEBYLA výjimkou. Každý scénář
se vyhodnocuje sám: PASS / PRECONDITION (nesplněný předpoklad — odlišně od FAIL) / FAIL, a smoke pokračuje dalším.
Gate: všech 21 scénářů PASS, žádný PRECONDITION. Scénáře 14–19 pokrývají 8A-2B-11 (režimy, porovnání s pokladnou,
cenová historie, inbox), scénář 20 náběh pod zátěží (>= 60 cenovek se změněnou cenou, SHADOW -> LIVE).
Scénář 21 (8A-2B-12A) je skutečné přihlášení správce přes API: heslo -> zápis MFA -> kód (testovací účet
`smoke-mfa@demo.example`, po běhu deaktivovaný). Scénář 22 (8A-2B-12B): retence osobních údajů je v DEV jen dry-run a nic
nezmění, export osobních údajů, limit těla i bez Content-Length. Smoke po sobě
uklízí: prodejny LIVE, kampaně zrušené, původní cena, zdroj pokladny vypnutý, tajemství connection vrácené.
8A-2B-11B, scénáře 23–27 (zákonné náležitosti cenovky; tenant je musí mít zapnuté a demo data ze
scripts/seed_price_compliance_demo.py): jednotková cena, sleva s referenční cenou (kontrolní příklad 1190 / −16 %,
postupné slevy, zboží kratší než 30 dní, rychle se kazící zboží), nedoložitelná sleva bez oznámení, chybějící údaje ->
výjimky (čítače = seznamy), datum konce akce v čase Europe/Prague. Jen čtou — nic nemění.
8A-2B-11BP, scénář 28: dvě dorovnání náležitostí po sobě — potvrzená cenovka s nezměněným obrazem nedostane žádnou
operaci, zařízení v delivery backoffu se nezkouší v každém průchodu.
8A-SCALE-1F, scénáře 29–30: zpětné čtení, které nesouhlasí (počkat a číst znovu, nejvýš jedno opakované odeslání,
potom FAILED / READBACK_MISMATCH se stopou v pokusu), a mrtvý executor (pokus se uzavře jako LOST_EXECUTOR, operace
se dokončí po vypršení převzetí). Gate: 29 scénářů.
"""
import os
import statistics
import threading
import time
from datetime import datetime, timezone

from fastapi.testclient import TestClient
from sqlalchemy import text

import app.worker as worker
from app.adapters.esl.registry import get_adapter
from app.core.config import settings
from app.core.security import create_access_token
from app.db.session import SessionLocal, engine
from app.main import app as fastapi_app
from app.services import store_summary_service
from perf.dispatcher import SqlCount
from app.hardware.operations import HardwareOperationKind, normalized_failure_of
from app.services.gateway_health_service import INCIDENT_TYPES
from app.models.esl import ESLDevice, ESLUpdateJobItem
from app.models.hardware_dispatch import HardwareCircuit
from app.models.hardware_operation import HardwareOperation, HardwareOperationAttempt
from app.services import hardware_operation_service as hw
from app.services.esl_update_service import create_update_job, process_update_job

REASON = "SMOKE_2B8"
OPEN_STATES = "('QUEUED','DISPATCHING','SUBMITTED','ACCEPTED','WAITING_CONNECTIVITY','RETRY_WAIT','VERIFY_REQUIRED')"
db = SessionLocal()
sim = get_adapter("simulator")
results, started = {}, datetime.now(timezone.utc)


def rows(sql, **params):
    out = db.execute(text(sql), params).all()
    db.rollback()
    return out


# Topologie: gateway G se >= 2 zařízeními (A, B) v prodejně S1; zařízení C v jiné prodejně S2 téhož tenantu a providera.
SMOKE_TENANT = os.environ.get("SMOKE_TENANT", "demo-retail-42")
smoke_tenant_id = rows("SELECT id FROM tenants WHERE slug = :s", s=SMOKE_TENANT)[0][0]
usable = ("lifecycle_status = 'ACTIVE' AND assigned_product_id IS NOT NULL AND provider_connection_id IS NOT NULL "
          f"AND gateway_id IS NOT NULL AND status = 'ONLINE' AND tenant_id = '{smoke_tenant_id}' "
          # 8A-2B-11P: scénáře běží jen v prodejně, která PŘED smoke není výjimkou (předpoklad si smoke zajišťuje výběrem).
          "AND store_id IN (SELECT store_id FROM store_operational_summary WHERE dispatch_mode = 'LIVE' AND store_health = 'ONLINE' "
          "AND open_incidents = 0 AND device_failed = 0 AND device_backoff = 0 AND device_unreachable = 0 AND waiting_connectivity_ops = 0 "
          # 8A-2B-11B: výjimkou je i cenovka s výjimkou zákonných náležitostí (demo data je záměrně mají).
          "AND device_reference_missing + device_unit_price_missing + device_produce_info_missing "
          "+ device_label_too_small_discount + device_label_too_small_required = 0)")


def lingering() -> dict:
    """Celkový stav, který smoke po sobě nesmí nechat (ID řádků) — porovnává se se stavem před smoke."""
    return {
        "open_circuits_left": {r[0] for r in rows("SELECT id FROM hardware_circuits WHERE state <> 'CLOSED'")},
        "open_hardware_incidents": {r[0] for r in rows(
            "SELECT id FROM system_events WHERE NOT is_resolved AND event_type = ANY(:t)", t=list(INCIDENT_TYPES))},
        "gateways_not_reconciled": {r[0] for r in rows(
            "SELECT id FROM gateways WHERE health_status = 'OFFLINE' OR health_reason IN ('STABILIZED', 'CATCHUP_PENDING')")},
    }


baseline = lingering()


def smoke_tenant_left() -> int:
    return rows(
        "SELECT (SELECT count(*) FROM hardware_circuits WHERE tenant_id = :t AND state <> 'CLOSED') + "
        "(SELECT count(*) FROM gateways WHERE tenant_id = :t AND (health_status = 'OFFLINE' OR health_reason IN ('STABILIZED', 'CATCHUP_PENDING'))) + "
        "(SELECT count(*) FROM system_events WHERE tenant_id = :t AND NOT is_resolved AND event_type = ANY(:types))",
        t=smoke_tenant_id, types=list(INCIDENT_TYPES))[0][0]


smoke_tenant_left_before = smoke_tenant_left()
print(f"[smoke] tenant {SMOKE_TENANT}; stav před smoke (mimo smoke, typicky demo seed): "
      + ", ".join(f"{name}={len(ids)}" for name, ids in baseline.items()))
gw = rows(f"SELECT tenant_id, provider_connection_id, store_id, gateway_id FROM esl_devices WHERE {usable} "
          "GROUP BY 1, 2, 3, 4 HAVING count(*) >= 2 ORDER BY count(*) DESC, gateway_id LIMIT 1")
if not gw:
    print(f"[smoke] PRECONDITION: v tenantu {SMOKE_TENANT} není zdravá prodejna LIVE s gateway a >= 2 zařízeními — žádný scénář neproběhl")
    raise SystemExit(3)
gw = gw[0]
tenant_id, cid, store_1, gateway = gw
a_id, b_id = [r[0] for r in rows(f"SELECT id FROM esl_devices WHERE {usable} AND gateway_id = :g ORDER BY id LIMIT 2", g=gateway)]
c_id, store_2, gateway_c = rows(f"SELECT id, store_id, gateway_id FROM esl_devices WHERE {usable} AND tenant_id = :t AND provider_connection_id = :c "
                     "AND store_id <> :s ORDER BY id LIMIT 1", t=tenant_id, c=cid, s=store_1)[0]
hw_of = {d: rows("SELECT hardware_id FROM esl_devices WHERE id = :d", d=d)[0][0] for d in (a_id, b_id, c_id)}
print(f"[smoke] tenant={tenant_id} provider={cid} S1={store_1} G={gateway} A={hw_of[a_id]} B={hw_of[b_id]} S2={store_2} C={hw_of[c_id]}")
print(f"[smoke] limits: global={settings.HW_DISPATCH_GLOBAL_LIMIT} provider={settings.HW_DISPATCH_PROVIDER_LIMIT} "
      f"store={settings.HW_DISPATCH_STORE_LIMIT} gateway={settings.HW_DISPATCH_GATEWAY_LIMIT} "
      f"circuit: threshold={settings.HW_CIRCUIT_FAILURE_THRESHOLD}/{settings.HW_CIRCUIT_WINDOW_SECONDS}s open={settings.HW_CIRCUIT_OPEN_SECONDS}s")

# Vzorkování skutečného využití rozpočtů po celou dobu smoke (nezávislá kontrola invariantu §59).
peak, stop = {"total": 0, "provider": 0, "store": 0, "gateway": 0, "device": 0}, threading.Event()


def sample():
    with SessionLocal() as s:
        while not stop.is_set():
            r = s.execute(text(
                "SELECT count(*), COALESCE(max(p), 0), COALESCE(max(st), 0), COALESCE(max(g), 0), COALESCE(max(d), 0) FROM ("
                "SELECT count(*) OVER (PARTITION BY provider_connection_id) p, count(*) OVER (PARTITION BY store_id) st, "
                "count(*) OVER (PARTITION BY gateway_id) g, count(*) OVER (PARTITION BY device_id) d "
                "FROM hardware_operations WHERE lease_expires_at > now()) x")).one()
            s.rollback()
            for key, value in zip(peak, r):
                peak[key] = max(peak[key], value)
            time.sleep(0.2)


sampler = threading.Thread(target=sample, daemon=True)
sampler.start()


def op_state(operation_id):
    db.rollback()
    op = db.query(HardwareOperation).filter(HardwareOperation.id == operation_id).populate_existing().one()
    attempts = (db.query(HardwareOperationAttempt).filter(HardwareOperationAttempt.operation_id == operation_id)
                .order_by(HardwareOperationAttempt.attempt_number).populate_existing().all())
    return op, attempts


def trail(attempts):
    return [(a.attempt_kind, a.outcome_class) for a in attempts]


def update(device_id):
    job = create_update_job(db, tenant_id=tenant_id, device_ids=[device_id], requested_by=None, reason=REASON)
    job_id = job.id
    process_update_job(db, job)
    db.rollback()
    item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job_id).populate_existing().one()
    op, attempts = op_state(item.hardware_operation_id)
    return item, op, attempts


def wait_for(operation_id, statuses=("CONFIRMED", "FAILED", "CANCELLED", "EXPIRED"), seconds=420):
    deadline = time.time() + seconds
    while time.time() < deadline:
        op, attempts = op_state(operation_id)
        if op.status in statuses:
            return op, attempts
        time.sleep(1)
    return op_state(operation_id)


def circuit(key):
    db.rollback()
    return db.query(HardwareCircuit).filter(HardwareCircuit.scope_key == key).populate_existing().one_or_none()


def submits(attempts):
    return [a for a in attempts if a.attempt_kind == "SUBMIT" and a.send_boundary_at is not None]


def outage(name, key, device_id, switch):
    """Výpadek rozsahu -> selhání do prahu -> OPEN -> parkování bez I/O -> obnova -> jedna zkouška -> CLOSED."""
    switch(False)
    statuses = []
    for _ in range(settings.HW_CIRCUIT_FAILURE_THRESHOLD + 3):
        item, op, attempts = update(device_id)
        statuses.append(op.status)
        c = circuit(key)
        if c is not None and c.state == "OPEN":
            break
    c = circuit(key)
    assert c is not None and c.state == "OPEN", (name, statuses, c and c.state)
    opened_at = c.opened_at
    sends_at_open = len(submits(op_state(op.id)[1]))
    # Další práce pro rozsah: zaparkována, žádný fyzický pokus.
    item, op, attempts = update(device_id)
    assert (op.status, op.next_attempt_at) == ("WAITING_CONNECTIVITY", None), (op.status, op.next_attempt_at)
    assert len(submits(attempts)) == sends_at_open
    other_item, other_op, _ = update(c_id if device_id != c_id else a_id)     # jiná prodejna jede dál
    assert other_op.status == "CONFIRMED", other_op.status
    time.sleep(2 * settings.HW_DISPATCH_TICK_SECONDS + 1)                      # ticky přes OPEN nic nepustí
    assert len(submits(op_state(op.id)[1])) == sends_at_open
    switch(True)                                                              # obnova konektivity
    op, attempts = wait_for(op.id)
    c = circuit(key)
    after_open = [a for a in submits(attempts) if a.send_boundary_at > opened_at]
    results[name] = {"statuses": statuses, "sends_before_open": sends_at_open, "sends_after_open": len(after_open),
                     "final": op.status, "circuit": c.state,
                     "open_to_confirm_s": round((op.confirmed_at - opened_at).total_seconds(), 1) if op.confirmed_at else None}
    assert op.status == "CONFIRMED" and c.state == "CLOSED" and len(after_open) == 1, results[name]   # právě jedna zkouška
    return op.id, opened_at


# ---- 8A-2B-11P: každý scénář se vyhodnocuje sám (PASS / PRECONDITION / FAIL) a smoke pokračuje dalším ----
import traceback
from contextlib import contextmanager
from datetime import timedelta


class Precondition(Exception):
    """Scénář nemohl proběhnout, protože neplatil jeho předpoklad (není to selhání produktu)."""


status, smoke_campaigns = {}, []


def require(condition, message):
    if not condition:
        raise Precondition(message)


def reset_faults():
    for device_id in (a_id, b_id, c_id):
        sim.clear_failure_injection(hw_of[device_id], connection_id=cid)
    sim.set_gateway_online(cid, gateway, True)
    sim.set_store_online(cid, store_2, True)
    sim.set_gateway_online(cid, gateway_c, True)


@contextmanager
def scenario(name):
    try:
        yield
        status[name] = "PASS"
    except Precondition as error:
        status[name] = f"PRECONDITION: {error}"
    except NameError as error:
        status[name] = f"PRECONDITION: závisí na scénáři, který neproběhl ({error})"
    except Exception as error:  # noqa: BLE001 — smoke má pokračovat dalším scénářem
        status[name] = f"FAIL: {type(error).__name__}: {str(error)[:300]}"
        traceback.print_exc()
        reset_faults()
    finally:
        db.rollback()
    print(f"[smoke] SCENARIO {name}: {status[name]}", flush=True)



try:
    for device_id in (a_id, b_id, c_id):
        sim.clear_failure_injection(hw_of[device_id], connection_id=cid)
    sim.set_gateway_online(cid, gateway, True)
    sim.set_store_online(cid, store_2, True)
    sim.set_gateway_online(cid, gateway_c, True)

    with scenario("1 SET_DISPLAY"):
        item, op, attempts = update(a_id)
        results["1 SET_DISPLAY"] = (item.status.value, op.status, op.priority, trail(attempts))
        assert (item.status.value, op.status, op.priority) == ("SUCCESS", "CONFIRMED", 20)

    with scenario("2 operator IDENTIFY"):
        device = db.get(ESLDevice, a_id)
        operation = hw.create_operation(db, device, HardwareOperationKind.IDENTIFY)
        db.commit()
        priority = operation.priority
        run = hw.execute_or_enqueue(db, operation, device)
        results["2 operator IDENTIFY"] = (run.status, run.submits, priority)
        assert run.status == "CONFIRMED" and run.submits == 1 and priority == 10

    with scenario("3 RATE_LIMITED"):
        retry_after = 8.0
        sim.set_rate_limit_next_n_updates(hw_of[a_id], 1, retry_after=retry_after, connection_id=cid)
        item, op, attempts = update(a_id)
        first = (item.status.value, op.status, op.failure_class)
        assert first == ("RETRYING", "RETRY_WAIT", "RATE_LIMITED"), first
        blocked_item, blocked_op, blocked_attempts = update(b_id)            # jiné zařízení téhož providera také čeká
        op, attempts = wait_for(op.id)
        blocked_op, blocked_attempts = wait_for(blocked_op.id)
        sends = submits(attempts)
        blocked_sends = submits(blocked_attempts)
        # 8A-SCALE-1G (souběh s periodickým pollem): `update()` posílá obsah, který displej už ukazuje. Přečte-li ho
        # poll dřív, než uplyne retry_after, operace se správně potvrdí BEZ druhého odeslání. Podstata scénáře platí
        # v obou případech: žádné odeslání téže operace ani jiného zařízení providera dřív než po retry_after.
        gap = (sends[1].send_boundary_at - sends[0].finished_at).total_seconds() if len(sends) > 1 else None
        other_gap = ((blocked_sends[0].send_boundary_at - sends[0].finished_at).total_seconds() if blocked_sends else None)
        results["3 RATE_LIMITED"] = {"first": first, "final": op.status, "submits": len(sends), "retry_after": retry_after,
                                     "seconds_until_retry": round(gap, 2) if gap is not None else None,
                                     "other_device_first_send_after_s": round(other_gap, 2) if other_gap is not None else None,
                                     "confirmed_by_observation": len(sends) == 1}
        assert op.status == "CONFIRMED" and len(sends) in (1, 2)
        assert gap is None or gap >= retry_after
        assert other_gap is None or other_gap >= retry_after

    with scenario("4+6 gateway offline -> reconnect"):
        outage("4+6 gateway offline -> reconnect", f"GATEWAY:{gateway}", a_id,
               lambda online: sim.set_gateway_online(cid, gateway, online))
    with scenario("5+6 store offline -> reconnect"):
        outage("5+6 store offline -> reconnect", f"GATEWAY:{gateway_c}", c_id,   # 2B-8: health otevře circuit gateway dřív než práh prodejny
               lambda online: sim.set_store_online(cid, store_2, online))

    with scenario("7 UNKNOWN_OUTCOME"):
        sim.set_timeout_next_n_updates(hw_of[b_id], 1, applies=True, connection_id=cid)
        item, op, attempts = update(b_id)
        op, attempts = wait_for(op.id)
        results["7 UNKNOWN_OUTCOME"] = (op.status, op.attempt_count, trail(attempts))
        assert op.status == "CONFIRMED" and len(submits(attempts)) == 1 and ("SUBMIT", "UNKNOWN_OUTCOME") in trail(attempts)

    with scenario("8 periodic poll"):
        db.rollback()
        poll_result = {}
        worker.poll_one_device(db, tenant_id, a_id, poll_result)
        db.rollback()
        device = db.query(ESLDevice).filter(ESLDevice.id == a_id).populate_existing().one()
        results["8 periodic poll"] = (poll_result, device.display_sync_state, device.sync_status.value)
        assert not poll_result.get("errors") and device.display_sync_state == "IN_SYNC"

    with scenario("9 gateway outage -> incident -> reconnect -> resolve"):
        # ---- 9: 8A-2B-8 — výpadek gateway -> incident -> reconnect -> resolve; vše provádí skutečný beat + worker ----
        def one(sql, **params):
            return rows(sql, **params)[0][0]

        def wait_until(check, seconds, label):
            deadline = time.time() + seconds
            while time.time() < deadline:
                value = check()
                if value:
                    return value
                time.sleep(2)
            raise AssertionError(f"timeout: {label}")

        t9 = datetime.now(timezone.utc)
        sim.set_gateway_online(cid, gateway, False)
        statuses = []
        for _ in range(settings.HW_HEALTH_OFFLINE_FAILURES + 2):
            item, op, attempts = update(b_id)
            statuses.append(op.status)
            if one("SELECT health_status FROM gateways WHERE id = :g", g=gateway) == "OFFLINE":
                break
        assert one("SELECT health_status FROM gateways WHERE id = :g", g=gateway) == "OFFLINE", statuses
        c = circuit(f"GATEWAY:{gateway}")
        assert c.state == "OPEN" and c.reason.startswith("GATEWAY_HEALTH"), (c.state, c.reason)
        sends_at_open = len(submits(op_state(op.id)[1]))
        incident_id = wait_until(lambda: rows(
            "SELECT id FROM system_events WHERE NOT is_resolved AND event_type IN ('GATEWAY_OFFLINE', 'STORE_OFFLINE') "
            "AND entity_id IN (:g, :s) AND tenant_id = :t", g=str(gateway), s=str(store_1), t=tenant_id), 90, "incident opened")[0][0]
        incident_type = one("SELECT event_type FROM system_events WHERE id = :i", i=incident_id)
        update(b_id)
        item, op, attempts = update(b_id)                                      # další změny během výpadku: jedna operace
        open_ops = one(f"SELECT count(*) FROM hardware_operations WHERE device_id = :d AND finished_at IS NULL", d=b_id)
        assert (op.status, op.next_attempt_at, open_ops) == ("WAITING_CONNECTIVITY", None, 1), (op.status, open_ops)
        assert item.status.value == "RETRYING" and "konektivit" in (item.last_error or ""), (item.status.value, item.last_error)
        time.sleep(35)                                                         # další vyhodnocení: žádná duplicita incidentu
        # 8A-2B-11P: jen incidenty TOHOTO výpadku (gateway / prodejna smoke) — demo tenant má i záměrné poruchy ze seedu.
        incidents_open = one("SELECT count(*) FROM system_events WHERE NOT is_resolved AND event_type = ANY(:t) AND tenant_id = :n "
                             "AND entity_id IN (:g, :s)", t=list(INCIDENT_TYPES), n=tenant_id, g=str(gateway), s=str(store_1))
        device_events = one(
            "SELECT count(*) FROM system_events WHERE tenant_id = :n AND entity_type = 'ESLDevice' AND timestamp >= :t "
            "AND entity_id IN (SELECT id::text FROM esl_devices WHERE gateway_id = :g)", n=tenant_id, t=t9, g=gateway)
        assert len(submits(op_state(op.id)[1])) == sends_at_open               # přes OPEN circuit nic neodešlo
        sim.set_gateway_online(cid, gateway, True)                             # obnova
        t_recover = time.time()
        op, attempts = wait_for(op.id)
        after_open = [a for a in submits(attempts) if a.send_boundary_at > c.opened_at]
        wait_until(lambda: one("SELECT is_resolved FROM system_events WHERE id = :i", i=incident_id), 120, "incident resolved")
        wait_until(lambda: one("SELECT health_reason FROM gateways WHERE id = :g", g=gateway) == "RECONCILED", 120, "reconciled")
        history = [tuple(r) for r in rows("SELECT from_status, to_status, reason FROM gateway_health_transitions WHERE gateway_id = :g "
                                          "AND observed_at >= :t ORDER BY observed_at, created_at", g=gateway, t=t9)]
        results["9 gateway outage -> incident -> reconnect -> resolve"] = {
            "statuses_until_offline": statuses, "incident": incident_type, "open_incidents_during_outage": incidents_open,
            "device_events_during_outage": device_events, "open_operations_for_device": open_ops, "item": item.status.value,
            "submits_after_open": len(after_open), "final": op.status, "circuit": circuit(f"GATEWAY:{gateway}").state,
            "recovery_s": round(time.time() - t_recover), "transitions": history,
        }
        assert op.status == "CONFIRMED" and len(after_open) == 1 and circuit(f"GATEWAY:{gateway}").state == "CLOSED"
        assert incidents_open == 1 and device_events == 0
        assert [h[1] for h in history][-1] == "ONLINE" and [h[1] for h in history].count("OFFLINE") == 1, history

    with scenario("10 gateway outage -> exception list -> recovery"):
        # ---- 10: 8A-2B-9 — výpadek gateway -> prodejna v seznamu výjimek (API nad souhrnem) -> po obnově zmizí ----
        # Souhrn přepočítává skutečný beat + worker; skript jen čte API. Mez: 2 intervaly přepočtu od chvíle, kdy je
        # stav v DB (gateway OFFLINE / vše dorovnáno).
        interval = float(settings.STORE_SUMMARY_INTERVAL_SECONDS)
        api = TestClient(fastapi_app)

        def admin_headers(tenant):
            user_id = one("SELECT u.id FROM users u JOIN roles r ON r.id = u.role_id WHERE u.tenant_id = :t AND u.is_active "
                          "AND r.name = 'TENANT_ADMIN' ORDER BY u.email LIMIT 1", t=tenant)
            return {"Authorization": f"Bearer {create_access_token(str(user_id), str(tenant))}"}

        def get(path, headers, **params):
            response = api.get(path, headers=headers, params=params)
            assert response.status_code == 200, (path, params, response.status_code, response.text[:200])
            return response.json()

        smoke_headers = admin_headers(tenant_id)

        def exception_row():
            listing = get("/api/stores/summary", smoke_headers, exceptions_only=True, limit=200)
            return next((item for item in listing["items"] if item["store_id"] == str(store_1)), None)

        def waiting_for_store():
            return one("SELECT count(*) FROM hardware_operations WHERE store_id = :s AND status IN ('RETRY_WAIT', 'WAITING_CONNECTIVITY')", s=store_1)

        try:
            wait_until(lambda: exception_row() is None, 2 * interval, "store not an exception before the outage")
        except AssertionError as error:
            raise Precondition(str(error)) from None
        sim.set_gateway_online(cid, gateway, False)
        statuses = []
        for _ in range(settings.HW_HEALTH_OFFLINE_FAILURES + 2):
            item, op, attempts = update(a_id)
            statuses.append(op.status)
            if one("SELECT health_status FROM gateways WHERE id = :g", g=gateway) == "OFFLINE":
                break
        assert one("SELECT health_status FROM gateways WHERE id = :g", g=gateway) == "OFFLINE", statuses
        t_offline = time.time()
        shown = wait_until(exception_row, 2 * interval, "store listed as an exception")
        appeared_s = round(time.time() - t_offline, 1)
        first_row = get("/api/stores/summary", smoke_headers, limit=1)["items"][0]      # nejhorší první
        sim.set_gateway_online(cid, gateway, True)
        op, attempts = wait_for(op.id)
        wait_until(lambda: one("SELECT health_reason FROM gateways WHERE id = :g", g=gateway) == "RECONCILED", 240, "reconciled (10)")
        wait_until(lambda: one("SELECT count(*) FROM system_events WHERE NOT is_resolved AND store_id = :s", s=store_1) == 0
                   and waiting_for_store() == 0, 240, "store incidents resolved (10)")
        t_clear = time.time()
        wait_until(lambda: exception_row() is None, 2 * interval, "store left the exception list")
        cleared_s = round(time.time() - t_clear, 1)
        results["10 gateway outage -> exception list -> recovery"] = {
            "store_health_in_list": shown["store_health"], "gateways_online": f"{shown['gateways_online']}/{shown['gateways_total']}",
            "open_incidents_in_list": shown["open_incidents"], "first_row_is_this_store": first_row["store_id"] == str(store_1),
            "appeared_after_s": appeared_s, "cleared_after_s": cleared_s, "limit_s": 2 * interval, "final": op.status,
        }
        assert shown["store_health"] in ("OFFLINE", "DEGRADED") and shown["is_exception"] and op.status == "CONFIRMED"
        assert appeared_s <= 2 * interval and cleared_s <= 2 * interval, results["10 gateway outage -> exception list -> recovery"]

    with scenario("11 every counter equals its list"):
        # ---- 11: 8A-2B-9 — každý čítač == `total` seznamu, na který vede (dashboard i každá prodejna, přes API) ----
        # Čísla jsou z přepočtu, seznamy živé: neshoda z prvního průchodu se proto ověří znovu těsně po čerstvém
        # přepočtu (souhrn a seznam hned po sobě). Počítá se jen neshoda, která trvá; první průchod se vypisuje také.
        def compare_tenant(tenant):
            headers = admin_headers(tenant)
            store_summary_service.recompute(db)
            overview = get("/api/dashboard/overview", headers)
            targets = [("overview", None, overview["counters"], overview["links"])]
            offset = 0
            while True:
                page = get("/api/stores/summary", headers, limit=200, offset=offset)
                for item in page["items"]:
                    detail = get(f"/api/stores/{item['store_id']}/summary", headers)
                    targets.append((item["store_name"], item["store_id"], detail, detail["links"]))
                offset += 200
                if offset >= page["total"]:
                    break
            comparisons, first_pass = 0, []
            for name, store_id, values, links in targets:
                for counter, link in links.items():
                    comparisons += 1
                    total = get(link["endpoint"], headers, limit=1, **link["params"])["total"]
                    if total != values[counter]:
                        first_pass.append((name, store_id, counter, link, values[counter], total))
            confirmed = []
            for name, store_id, counter, link, _summary, _total in first_pass:
                store_summary_service.recompute(db)
                fresh = (get(f"/api/stores/{store_id}/summary", headers) if store_id else get("/api/dashboard/overview", headers)["counters"])
                total = get(link["endpoint"], headers, limit=1, **link["params"])["total"]
                if total != fresh[counter]:
                    confirmed.append((name, counter, fresh[counter], total))
            # Blok prodejen na dashboardu -> seznam prodejen se stejným filtrem; KPI karty -> dosavadní živý přehled.
            store_summary_service.recompute(db)
            overview, live = get("/api/dashboard/overview", headers), get("/api/dashboard/summary", headers)
            block = {"healthy": "ONLINE", "degraded": "DEGRADED", "offline": "OFFLINE", "unknown": "UNKNOWN"}
            store_block = {key: (overview["stores"][key], get("/api/stores/summary", headers, health=health, limit=1)["total"])
                           for key, health in block.items()}
            store_block["total"] = (overview["stores"]["total"], get("/api/stores/summary", headers, limit=1)["total"])
            store_block["exceptions"] = (overview["stores"]["exceptions"], get("/api/stores/summary", headers, exceptions_only=True, limit=1)["total"])
            kpi_keys = ("esl_total", "esl_online", "esl_offline", "esl_low_battery", "esl_errors", "esl_out_of_sync", "pending_updates", "unresolved_events")
            kpi_diff = {key: (overview[key], live[key]) for key in kpi_keys if overview[key] != live[key]}
            return {"stores": len(targets) - 1, "esl": overview["esl_total"], "comparisons": comparisons,
                    "first_pass_mismatches": [(m[0], m[2], m[4], m[5]) for m in first_pass], "confirmed_mismatches": confirmed,
                    "store_block_mismatches": {key: pair for key, pair in store_block.items() if pair[0] != pair[1]},
                    "store_block": {key: pair[0] for key, pair in store_block.items()}, "kpi_vs_live_mismatches": kpi_diff}

        compared = {SMOKE_TENANT: compare_tenant(tenant_id)}
        for demo_id, demo_slug in rows("SELECT id, slug FROM tenants WHERE slug LIKE 'demo-retail-%' ORDER BY slug"):
            compared[demo_slug] = compare_tenant(demo_id)
        results["11 every counter equals its list"] = compared
        assert all(not c["confirmed_mismatches"] and not c["store_block_mismatches"] and not c["kpi_vs_live_mismatches"]
                   for c in compared.values()), compared
    with scenario("12 price change -> one render per profile -> confirmed -> preview"):
        # ---- 8A-2B-10, scénář 12: změna ceny produktu v demo tenantu -> 1 render na profil -> potvrzení -> náhled ----
        for demo_id, demo_slug in rows("SELECT id, slug FROM tenants WHERE slug LIKE 'demo-retail-%' ORDER BY slug LIMIT 1"):
            from app.hardware.content_fingerprint import content_fingerprint
            from app.services import artifact_service
            admin_id = rows("SELECT u.id FROM users u JOIN roles r ON r.id = u.role_id WHERE u.tenant_id = :t "
                            "AND r.name = 'TENANT_ADMIN' ORDER BY u.email LIMIT 1", t=demo_id)[0][0]
            demo_headers = {"Authorization": f"Bearer {create_access_token(str(admin_id), str(demo_id))}"}
            demo_api = TestClient(fastapi_app)
            # Produkt, jehož zařízení jsou všechna dosažitelná (ONLINE gateway, žádná otevřená operace).
            product_id, old_price = rows(
                "SELECT p.id, p.base_price FROM products p WHERE p.tenant_id = :t AND EXISTS (SELECT 1 FROM esl_devices d "
                "WHERE d.assigned_product_id = p.id) AND NOT EXISTS (SELECT 1 FROM esl_devices d LEFT JOIN gateways g ON g.id = d.gateway_id "
                "WHERE d.assigned_product_id = p.id AND (d.lifecycle_status <> 'ACTIVE' OR d.status <> 'ONLINE' "
                f"OR g.health_status IS DISTINCT FROM 'ONLINE' OR d.display_sync_state <> 'IN_SYNC' OR EXISTS (SELECT 1 FROM hardware_operations o "
                f"WHERE o.device_id = d.id AND o.status IN {OPEN_STATES}))) ORDER BY p.id DESC LIMIT 1", t=demo_id)[0]
            targets = rows("SELECT id, display_width, display_height, display_colors::text AS colors, device_model_id FROM esl_devices "
                           "WHERE assigned_product_id = :p", p=product_id)
            profile_count = len({(d.display_width, d.display_height, d.colors, d.device_model_id) for d in targets})
            new_price = round(float(old_price) + 0.10, 2)
            operations_before = rows("SELECT count(*) FROM hardware_operations WHERE tenant_id = :t", t=demo_id)[0][0]
            artifact_service.forget()
            artifact_service.STATS.reset()
            changed_at = datetime.now(timezone.utc)
            response = demo_api.post(f"/api/products/{product_id}/price", headers=demo_headers,
                                     json={"new_price": new_price, "currency": "CZK"})
            assert response.status_code == 200, response.text[:300]
            renders = artifact_service.STATS.renders
            deadline = time.time() + 120
            while time.time() < deadline:
                states = dict(rows("SELECT display_sync_state, count(*) FROM esl_devices WHERE assigned_product_id = :p GROUP BY 1", p=product_id))
                if states == {"IN_SYNC": len(targets)}:
                    break
                time.sleep(1)
            new_operations = rows("SELECT status, count(*) FROM hardware_operations WHERE tenant_id = :t AND created_at >= :s GROUP BY 1",
                                  t=demo_id, s=changed_at)
            device = rows("SELECT id, desired_fingerprint FROM esl_devices WHERE assigned_product_id = :p ORDER BY id LIMIT 1", p=product_id)[0]
            preview = demo_api.get(f"/api/esl/{device.id}/preview", headers=demo_headers)
            shown = rows("SELECT a.render_input, a.content_hash FROM hardware_operations o JOIN rendered_artifacts a ON a.id = o.canonical_artifact_id "
                         "WHERE o.device_id = :d ORDER BY o.created_at DESC LIMIT 1", d=device.id)[0]
            texts = [element.get("text", "") for element in shown.render_input["elements"]]
            cached = demo_api.get(f"/api/esl/{device.id}/preview", headers={**demo_headers, "If-None-Match": preview.headers.get("etag", "")})
            results["12 price change -> one render per profile -> confirmed -> preview"] = {
                "tenant": demo_slug, "product": str(product_id), "old_price": float(old_price), "new_price": new_price,
                "devices": len(targets), "profiles": profile_count, "renders": renders,
                "memory_hits": artifact_service.STATS.memory_hits, "sync": states, "new_operations": dict(new_operations),
                "operations_delta": rows("SELECT count(*) FROM hardware_operations WHERE tenant_id = :t", t=demo_id)[0][0] - operations_before,
                "preview_status": preview.status_code, "preview_etag_is_content_hash": preview.headers.get("etag") == f'"{shown.content_hash}"',
                "preview_fingerprint_matches_desired": content_fingerprint(preview.content) == device.desired_fingerprint,
                # 8A-2B-11B: šablona se zákonnými náležitostmi píše cenu česky ("12,30 Kč"), výchozí šablona "12.30 CZK".
                "render_input_price": shown.render_input["price"],
                "price_text_on_label": bool({f"{new_price:.2f} CZK", f"{new_price:.2f}".replace(".", ",") + chr(0xA0) + "Kč"} & set(texts)),
                "conditional_request": cached.status_code,
            }
            r12 = results["12 price change -> one render per profile -> confirmed -> preview"]
            assert r12["renders"] == r12["profiles"] and r12["sync"] == {"IN_SYNC": len(targets)}, r12
            assert r12["new_operations"] == {"CONFIRMED": len(targets)} and r12["operations_delta"] == len(targets), r12
            assert (r12["preview_status"], r12["conditional_request"]) == (200, 304), r12
            assert r12["preview_etag_is_content_hash"] and r12["preview_fingerprint_matches_desired"], r12
            assert r12["render_input_price"] == f"{new_price:.2f}" and r12["price_text_on_label"], r12
    with scenario("13 dashboard views: network / area / store"):
        # ---- 8A-2B-9B, scénář 13: tři pohledy dashboardu přes API (síť / oblast / prodejna) nad demo tenantem ----
        for demo_id, demo_slug in rows("SELECT id, slug FROM tenants WHERE slug LIKE 'demo-retail-%' ORDER BY slug LIMIT 1"):
            store_summary_service.recompute(db)
            views_api = TestClient(fastapi_app)

            def token(role):
                user_id = rows("SELECT u.id FROM users u JOIN roles r ON r.id = u.role_id WHERE u.tenant_id = :t AND r.name = :r "
                               "ORDER BY u.email LIMIT 1", t=demo_id, r=role)[0][0]
                return {"Authorization": f"Bearer {create_access_token(str(user_id), str(demo_id))}"}

            def view(headers, **params):
                response = views_api.get("/api/dashboard/overview", headers=headers, params=params)
                assert response.status_code == 200, (response.status_code, response.text[:200])
                return response.json()

            admin_h, manager_h = token("TENANT_ADMIN"), token("STORE_MANAGER")
            network = view(admin_h, group_by="region")
            by_city = view(admin_h, group_by="city")
            area = view(manager_h, group_by="region")
            own = [store["id"] for store in area["scope"]["stores"]]
            as_store = view(admin_h, as_store=own[0])
            store_row = views_api.get(f"/api/stores/{own[0]}/summary", headers=admin_h).json()
            area_rows = views_api.get("/api/stores/summary", headers=manager_h, params={"limit": 200}).json()
            counters = ("device_total", "device_in_sync", "device_pending", "device_failed", "device_backoff", "device_unreachable",
                        "gateways_total", "open_incidents")
            results["13 dashboard views: network / area / store"] = {
                "network": {"mode": network["mode"], "stores": network["stores"]["total"], "regions": len(network["groups"]),
                            "cities": len(by_city["groups"]),
                            "unassigned_stores": next((g["stores"]["total"] for g in network["groups"] if g["key"] == "__none__"), 0),
                            "group_stores_sum": sum(g["stores"]["total"] for g in network["groups"]),
                            "group_devices_sum": sum(g["counters"]["device_total"] for g in network["groups"]),
                            "devices": network["counters"]["device_total"]},
                "area": {"mode": area["mode"], "stores": area["stores"]["total"], "listed": area_rows["total"],
                         "groups": [(g["label"], g["stores"]["total"]) for g in area["groups"]],
                         "devices": area["counters"]["device_total"],
                         "devices_from_rows": sum(row["device_total"] for row in area_rows["items"])},
                "store": {"mode": as_store["mode"], "viewing_as": as_store["scope"]["viewing_as"] == own[0],
                          "counters_match_store_summary": all(as_store["counters"][name] == store_row[name] for name in counters),
                          "devices": as_store["counters"]["device_total"]},
                "manager_view_as": views_api.get("/api/dashboard/overview", headers=manager_h, params={"as_store": own[0]}).status_code,
            }
            r13 = results["13 dashboard views: network / area / store"]
            assert (r13["network"]["mode"], r13["area"]["mode"], r13["store"]["mode"]) == ("NETWORK", "AREA", "STORE"), r13
            assert r13["network"]["group_stores_sum"] == r13["network"]["stores"] and r13["network"]["regions"] >= 2, r13
            assert r13["network"]["group_devices_sum"] <= r13["network"]["devices"], r13
            assert r13["area"]["stores"] == r13["area"]["listed"] == len(own) >= 2, r13
            assert sum(count for _label, count in r13["area"]["groups"]) == len(own), r13
            assert r13["area"]["devices"] == r13["area"]["devices_from_rows"], r13
            assert r13["store"]["viewing_as"] and r13["store"]["counters_match_store_summary"] and r13["manager_view_as"] == 403, r13
    # ---- 8A-2B-11 / 11P: scénáře 14–20 (režimy, pokladna, cenová historie, inbox, náběh pod zátěží) ----
    with scenario("14 modes: 10 stores SHADOW, price change without operations"):
        from app.adapters.esl import simulator_callbacks
        from app.hardware.secrets import get_secret_resolver
        from app.services import inbox_service

        TENANT, SECRET_REF = SMOKE_TENANT, "dev:smoke-inbox"
        mode_api = TestClient(fastapi_app)

        def run(sql, **params):
            db.execute(text(sql), params)
            db.commit()


        def wait(check, seconds=300, step=2):
            deadline = time.time() + seconds
            while time.time() < deadline:
                value = check()
                if value:
                    return value
                time.sleep(step)
            return check()


        tenant = rows("SELECT id FROM tenants WHERE slug = :s", s=TENANT)[0][0]
        admin = rows("SELECT u.id FROM users u JOIN roles r ON r.id = u.role_id WHERE u.tenant_id = :t AND r.name = 'TENANT_ADMIN' "
                     "ORDER BY u.email LIMIT 1", t=tenant)[0][0]
        head = {"Authorization": f"Bearer {create_access_token(str(admin), str(tenant))}"}


        def call(method, path, expect=200, **kwargs):
            response = mode_api.request(method, path, headers=head, **kwargs)
            assert response.status_code == expect, (method, path, response.status_code, response.text[:300])
            return response.json()


        def ops(store_ids, since):
            return rows("SELECT count(*) FROM hardware_operations WHERE store_id = ANY(:s) AND created_at >= :t", s=store_ids, t=since)[0][0]


        def set_mode(store_id, mode):
            return call("PUT", f"/api/stores/{store_id}/dispatch-mode", json={"mode": mode, "reason": "8A-2B-11 DEV demo"})


        require(rows("SELECT count(*) FROM stores WHERE tenant_id = :t AND dispatch_mode <> 'LIVE'", t=tenant)[0][0] == 0, "v tenantu smoke jsou prodejny mimo LIVE")
        healthy = rows(
            "SELECT s.id, s.external_id, s.name FROM stores s WHERE s.tenant_id = :t AND EXISTS (SELECT 1 FROM gateways g "
            "WHERE g.store_id = s.id) AND NOT EXISTS (SELECT 1 FROM gateways g WHERE g.store_id = s.id AND g.health_status <> 'ONLINE') "
            "AND NOT EXISTS (SELECT 1 FROM esl_devices d WHERE d.store_id = s.id AND d.confirmed_fingerprint IS DISTINCT FROM "
            "d.desired_fingerprint) ORDER BY s.name LIMIT 11", t=tenant)
        require(len(healthy) == 11, f"jen {len(healthy)} zdravých prodejen (potřeba 11)")
        shadow, paused = healthy[:10], healthy[10]
        shadow_ids = [s.id for s in shadow]
        demo_started = datetime.now(timezone.utc)

        # ---- 1) 10 prodejen do SHADOW ----
        switched = [set_mode(s.id, "SHADOW") for s in shadow]
        results["1 shadow stores"] = {"stores": [s.name for s in shadow], "cancelled_operations": sum(r["operations_cancelled"] for r in switched)}

        # ---- 2) změna ceny dvakrát: ve stínu vznikne desired stav a render, ale ŽÁDNÁ operace ----
        product = rows("SELECT p.id, p.ean, p.base_price FROM products p JOIN esl_devices d ON d.assigned_product_id = p.id "
                       "WHERE d.store_id = :s AND d.lifecycle_status = 'ACTIVE' ORDER BY p.ean LIMIT 1", s=shadow[0].id)[0]
        original = float(product.base_price)
        before = dict(rows("SELECT id, desired_version FROM esl_devices WHERE store_id = ANY(:s) AND assigned_product_id = :p",
                           s=shadow_ids, p=product.id))
        for price in (round(original + 7, 2), round(original + 3, 2)):
            call("POST", f"/api/products/{product.id}/price", json={"new_price": price, "currency": "CZK"})
            final_price = price


        def shadow_prepared():
            now_rows = rows("SELECT id, desired_version, desired_price FROM esl_devices WHERE store_id = ANY(:s) AND assigned_product_id = :p",
                            s=shadow_ids, p=product.id)
            return all(float(r.desired_price) == final_price and r.desired_version > before[r.id] for r in now_rows) and len(now_rows)


        def live_settled():
            return rows("SELECT count(*) FROM hardware_operations WHERE tenant_id = :t AND created_at >= :s AND status IN "
                        "('QUEUED','DISPATCHING','SUBMITTED','ACCEPTED','RETRY_WAIT','VERIFY_REQUIRED')", t=tenant, s=demo_started)[0][0] == 0


        prepared = wait(shadow_prepared, 240)
        assert prepared, "desired stav ve stínu nevznikl"
        wait(live_settled, 420)
        results["2 price change in shadow"] = {
            "product_ean": product.ean, "prices": [original, round(original + 7, 2), final_price], "shadow_devices_prepared": prepared,
            "operations_in_shadow_stores": ops(shadow_ids, demo_started),
            "operations_in_live_stores": rows("SELECT count(*), count(*) FILTER (WHERE status = 'CONFIRMED') FROM hardware_operations "
                                              "WHERE tenant_id = :t AND created_at >= :s", t=tenant, s=demo_started)[0]._tuple(),
        }
        assert results["2 price change in shadow"]["operations_in_shadow_stores"] == 0


    with scenario("15 POS comparison: exactly the injected differences"):
        # ---- 3) simulovaná pokladna s 5 záměrnými rozdíly -> report ukáže přesně je ----
        picks = [rows("SELECT p.ean FROM products p JOIN esl_devices d ON d.assigned_product_id = p.id WHERE d.store_id = :s "
                      "AND p.id <> :x AND p.ean IS NOT NULL ORDER BY p.ean OFFSET :o LIMIT 1", s=shadow[i].id, x=product.id, o=i)[0][0]
                 for i in range(1, 5)]
        differences = [
            {"store": shadow[1].external_id, "ean": picks[0], "kind": "PRICE", "price": "999.90"},
            {"store": shadow[2].external_id, "ean": picks[1], "kind": "PRICE", "price": "1.00"},
            {"store": shadow[3].external_id, "ean": picks[2], "kind": "ROUNDING"},
            {"store": shadow[4].external_id, "ean": picks[3], "kind": "MISSING"},
            {"store": shadow[5].external_id, "ean": "8590000000017", "kind": "EXTRA", "price": "49.90"},
        ]
        call("PUT", "/api/pos/source", json={"kind": "SIMULATED", "config": {"differences": differences}})
        comparison = call("POST", "/api/pos/comparison/run")
        found = rows("SELECT s.external_id, f.category, f.product_code, f.our_price, f.pos_price FROM pos_price_differences f "
                     "JOIN stores s ON s.id = f.store_id WHERE f.tenant_id = :t AND f.kind = 'PRICE_PARITY' AND f.resolved_at IS NULL "
                     "ORDER BY s.external_id, f.product_code", t=tenant)
        expected = sorted((d["store"], {"PRICE": "DIFFERS", "ROUNDING": "ROUNDING", "MISSING": "ONLY_OURS", "EXTRA": "ONLY_POS"}[d["kind"]],
                           d["ean"]) for d in differences)
        results["3 simulated POS"] = {
            "injected": expected, "reported": [(r.external_id, r.category, r.product_code, str(r.our_price), str(r.pos_price)) for r in found],
            "statements": comparison.get("statements"), "stores_compared": comparison.get("stores_compared"), "pairs_compared": comparison.get("pairs_compared"),
            "shelf_pos_open_in_live_stores": rows("SELECT count(*) FROM pos_price_differences WHERE tenant_id = :t AND kind = 'SHELF_POS' "
                                                  "AND resolved_at IS NULL", t=tenant)[0][0],
            "store_page_total": call("GET", f"/api/stores/{shadow[1].id}/pos-comparison")["total"],
        }
        assert sorted((r.external_id, r.category, r.product_code) for r in found) == expected, results["3 simulated POS"]


    with scenario("16 PAUSED store: operator command 409"):
        # ---- 4) PAUSED: příkaz operátora končí 409 a nic nevznikne ----
        set_mode(paused.id, "PAUSED")
        device = rows("SELECT id FROM esl_devices WHERE store_id = :s AND lifecycle_status = 'ACTIVE' ORDER BY hardware_id LIMIT 1", s=paused.id)[0][0]
        mark = datetime.now(timezone.utc)
        refused = mode_api.post(f"/api/esl/{device}/update", headers=head)
        results["4 paused store"] = {"store": paused.name, "http": refused.status_code, "body": refused.json(),
                                 "operations_created": ops([paused.id], mark)}
        assert refused.status_code == 409 and refused.json().get("code") == "STORE_MODE_PAUSED" and results["4 paused store"]["operations_created"] == 0
        set_mode(paused.id, "LIVE")


    with scenario("17 SHADOW -> LIVE: only the last price"):
        # ---- 5) SHADOW -> LIVE: dorovná se jen rozdíl, jen POSLEDNÍ cenou, s náběhem ----
        target = shadow[0]
        delta = rows("SELECT count(*) FROM esl_devices WHERE store_id = :s AND desired_fingerprint IS DISTINCT FROM confirmed_fingerprint", s=target.id)[0][0]
        mark = datetime.now(timezone.utc)
        back = set_mode(target.id, "LIVE")
        ramp = rows("SELECT scope_type, state, closed_at, ramp_until FROM hardware_circuits WHERE store_id = :s AND ramp_until IS NOT NULL "
                    "ORDER BY closed_at DESC LIMIT 1", s=target.id)
        timeline = []


        def caught_up():
            counts = dict(rows("SELECT status, count(*) FROM hardware_operations WHERE store_id = :s AND created_at >= :t GROUP BY 1", s=target.id, t=mark))
            timeline.append((round((datetime.now(timezone.utc) - mark).total_seconds()), counts))
            left = rows("SELECT count(*) FROM esl_devices WHERE store_id = :s AND desired_fingerprint IS DISTINCT FROM confirmed_fingerprint", s=target.id)[0][0]
            return left == 0


        done = wait(caught_up, 420, 3)
        per_device = rows("SELECT max(n), count(*) FROM (SELECT count(*) AS n FROM hardware_operations WHERE store_id = :s AND created_at >= :t "
                          "GROUP BY device_id) x", s=target.id, t=mark)[0]
        shown = rows("SELECT DISTINCT actual_price FROM esl_devices WHERE store_id = :s AND assigned_product_id = :p", s=target.id, p=product.id)
        results["5 shadow to live"] = {
            "store": target.name, "devices_total": back["devices_total"], "delta_before": delta, "devices_to_update": back["devices_to_update"],
            "catchup_devices_first_step": back["catchup_devices"], "ramp": [tuple(str(v) for v in r) for r in ramp], "caught_up": bool(done),
            "max_operations_per_device": per_device[0], "devices_with_operation": per_device[1],
            "timeline_s_status": timeline[:3] + timeline[-2:], "price_on_labels": [float(r[0]) for r in shown if r[0] is not None],
            "expected_price": final_price,
        }
        assert done and per_device[0] == 1 and per_device[1] == delta, results["5 shadow to live"]


    with scenario("18 shelf price history + export"):
        evidence = rows(
            "SELECT h.displayed_price, h.confirmation_level, h.price_source, h.origin, h.content_hash FROM shelf_price_history h "
            "JOIN esl_devices d ON d.id = h.device_id WHERE d.store_id = :s AND d.assigned_product_id = :p "
            "ORDER BY h.confirmed_at DESC, h.recorded_at DESC LIMIT 1", s=target.id, p=product.id)
        exported = mode_api.get(f"/api/stores/{target.id}/price-evidence/export", headers=head, params={
            "from": (demo_started - timedelta(minutes=1)).isoformat(), "to": (datetime.now(timezone.utc) + timedelta(minutes=1)).isoformat()})
        results["18 shelf price history + export"] = {
            "latest_row": tuple(str(v) for v in evidence[0]) if evidence else None, "expected_price": final_price,
            "export_http": exported.status_code, "export_rows": max(0, len(exported.text.strip().splitlines()) - 1),
            "export_contains_price": f"{final_price:.2f}" in exported.text,
        }
        assert evidence and float(evidence[0][0]) == final_price and evidence[0][2] == "RENDER_INPUT" and evidence[0][3] == "CONFIRMATION"
        assert exported.status_code == 200 and f"{final_price:.2f}" in exported.text, exported.text[:200]

    with scenario("19 callback inbox drill"):
        # ---- 6) drill inboxu: duplicita, přeházené pořadí, špatný podpis, výpadek zveřejnění (sweep) ----
        waiting = rows("SELECT d.id, d.hardware_id, d.provider_connection_id, o.id AS operation_id FROM hardware_operations o "
                       "JOIN esl_devices d ON d.id = o.device_id WHERE o.tenant_id = :t AND o.status = 'ACCEPTED' AND o.kind = 'SET_DISPLAY' "
                       "ORDER BY o.created_at LIMIT 1", t=tenant)
        anyone = rows("SELECT id, hardware_id, provider_connection_id, NULL AS operation_id FROM esl_devices WHERE store_id = :s "
                      "ORDER BY hardware_id LIMIT 1", s=target.id)
        subject = (waiting or anyone)[0]
        connection = subject.provider_connection_id
        previous_ref = rows("SELECT credential_ref FROM esl_provider_connections WHERE id = :c", c=connection)[0][0]
        run("UPDATE esl_provider_connections SET credential_ref = :r WHERE id = :c", r=SECRET_REF, c=connection)
        drill = {"device": subject.hardware_id, "operation_awaiting_confirmation": bool(subject.operation_id)}
        try:
            def simulate(fault, count):
                body = call("POST", f"/api/esl/{subject.id}/simulate-callback", params={"fault": fault, "count": count})
                ids = [d["event_id"] for d in body["deliveries"]]

                def settled():
                    got = rows("SELECT event_id, status, result FROM callback_inbox WHERE source = :c AND event_id = ANY(:e)", c=str(connection), e=ids)
                    return got if got and all(r.status != "RECEIVED" for r in got) else None

                stored = wait(settled, 90, 1) or []
                return {"http": [(d["http_status"], d["status"]) for d in body["deliveries"]],
                        "stored": sorted({(r.status, r.result) for r in stored}), "rows": len(stored)}

            rejected_before = rows("SELECT coalesce(sum(count), 0) FROM callback_inbox_rejections WHERE source = :c", c=str(connection))[0][0]
            drill["duplicate"] = simulate("duplicate", 1)
            drill["reorder"] = simulate("reorder", 3)
            drill["bad_signature"] = simulate("bad_signature", 1)
            drill["bad_signature"]["rejections_counted"] = int(rows(
                "SELECT coalesce(sum(count), 0) FROM callback_inbox_rejections WHERE source = :c", c=str(connection))[0][0] - rejected_before)
            # Výpadek zveřejnění: událost se uloží, zpráva workeru se "ztratí" -> zpracuje ji periodický sweep (beat).
            secret = get_secret_resolver().resolve(SECRET_REF, tenant_id=tenant).reveal()
            event = simulator_callbacks.build_event(subject.hardware_id, sequence=int(time.time() * 1000))
            headers, body = simulator_callbacks.signed_request(secret, simulator_callbacks.Delivery(payload=event))
            received = inbox_service.receive(db, str(connection), headers, body)
            db.rollback()
            lost_at = time.time()
            swept = wait(lambda: [r for r in rows("SELECT status, result FROM callback_inbox WHERE source = :c AND event_id = :e",
                                                  c=str(connection), e=event["event_id"]) if r.status != "RECEIVED"], 180, 2)
            drill["broker_outage"] = {"http": received.status_code, "stored_before_processing": received.event_id is not None,
                                      "processed_by_sweep": [tuple(r) for r in swept or []], "seconds": round(time.time() - lost_at)}
            assert drill["duplicate"]["http"][0][0] in (200, 202) and drill["duplicate"]["http"][-1] == (200, "duplicate"), drill
            assert drill["duplicate"]["rows"] == 1 and drill["reorder"]["rows"] == 3, drill
            assert drill["bad_signature"]["http"] == [(401, None)] and drill["bad_signature"]["rows"] == 0, drill
            assert drill["bad_signature"]["rejections_counted"] == 1 and swept, drill
        finally:
            run("UPDATE esl_provider_connections SET credential_ref = :r WHERE id = :c", r=previous_ref, c=connection)
        results["6 inbox drill"] = drill


    with scenario("20 ramp under load: SHADOW (>= 60 changed prices) -> LIVE"):
        # Prodejna je stále v SHADOW (scénář 14). Cena se mění KAMPANÍ omezenou na tuto prodejnu — ostatní prodejny se nedotknou.
        ramp_store = shadow[9]
        fleet = rows("SELECT d.id, d.assigned_product_id, p.base_price FROM esl_devices d JOIN products p ON p.id = d.assigned_product_id "
                     "WHERE d.store_id = :s AND d.lifecycle_status = 'ACTIVE'", s=ramp_store.id)
        require(len(fleet) >= 60, f"prodejna má jen {len(fleet)} zařízení s produktem")
        require(rows("SELECT dispatch_mode FROM stores WHERE id = :s", s=ramp_store.id)[0][0] == "SHADOW", "prodejna není v SHADOW")
        base = {r.assigned_product_id: float(r.base_price) for r in fleet}
        ramp_started = datetime.now(timezone.utc)


        def promo(label, factor):
            starts = datetime.now(timezone.utc) + timedelta(seconds=5)
            created = mode_api.post("/api/promotions/campaigns", headers=head, json={
                "name": f"SMOKE 8A-2B-11P {label} {int(time.time())}", "starts_at": starts.isoformat(),
                "ends_at": (starts + timedelta(hours=2)).isoformat(), "stores": [str(ramp_store.id)],
                "items": [{"product_id": str(p), "promo_price": round(price * factor, 2)} for p, price in base.items()]})
            assert created.status_code == 201, created.text[:300]
            smoke_campaigns.append(created.json()["id"])
            scheduled = mode_api.post(f"/api/promotions/campaigns/{created.json()['id']}/schedule", headers=head)
            assert scheduled.status_code == 200, scheduled.text[:300]
            return created.json()["id"], {p: round(price * factor, 2) for p, price in base.items()}


        def desired_is(prices):
            now_rows = rows("SELECT assigned_product_id, desired_price FROM esl_devices WHERE id = ANY(:d)", d=[r.id for r in fleet])
            return all(r.desired_price is not None and float(r.desired_price) == prices[r.assigned_product_id] for r in now_rows)


        first_id, first_prices = promo("A", 0.9)
        assert wait(lambda: desired_is(first_prices), 300, 3), "první cena se ve stínu nepřipravila"
        cancelled = mode_api.post(f"/api/promotions/campaigns/{first_id}/cancel", headers=head)
        assert cancelled.status_code == 200, cancelled.text[:300]
        second_id, last_prices = promo("B", 0.8)
        assert wait(lambda: desired_is(last_prices), 360, 3), "poslední cena se ve stínu nepřipravila"
        in_shadow = ops([ramp_store.id], ramp_started)
        delta = rows("SELECT count(*) FROM esl_devices WHERE store_id = :s AND desired_fingerprint IS DISTINCT FROM confirmed_fingerprint", s=ramp_store.id)[0][0]
        mark = datetime.now(timezone.utc)
        back = set_mode(ramp_store.id, "LIVE")
        ramp_circuit = rows("SELECT closed_at, ramp_until FROM hardware_circuits WHERE store_id = :s AND scope_type = 'STORE' AND ramp_until IS NOT NULL "
                            "ORDER BY closed_at DESC LIMIT 1", s=ramp_store.id)
        timeline, peak_in_flight = [], 0


        def ramp_done():
            global peak_in_flight
            row = rows("SELECT count(*), count(*) FILTER (WHERE status <> 'QUEUED'), count(*) FILTER (WHERE lease_expires_at > now()), "
                       "count(*) FILTER (WHERE status = 'CONFIRMED') FROM hardware_operations WHERE store_id = :s AND created_at >= :t",
                       s=ramp_store.id, t=mark)[0]
            peak_in_flight = max(peak_in_flight, row[2])
            point = (row[0], row[1], row[2], row[3])
            if not timeline or timeline[-1][1:] != point:
                timeline.append((round((datetime.now(timezone.utc) - mark).total_seconds(), 1), *point))
            return rows("SELECT count(*) FROM esl_devices WHERE store_id = :s AND desired_fingerprint IS DISTINCT FROM confirmed_fingerprint",
                        s=ramp_store.id)[0][0] == 0


        done = wait(ramp_done, 600, 1)
        sends = rows("SELECT max(n), count(*), sum(n) FROM (SELECT o.device_id, count(*) AS n FROM hardware_operation_attempts a "
                     "JOIN hardware_operations o ON o.id = a.operation_id WHERE o.store_id = :s AND o.created_at >= :t AND a.attempt_kind = 'SUBMIT' "
                     "GROUP BY 1) x", s=ramp_store.id, t=mark)[0]
        shown = rows("SELECT assigned_product_id, actual_price FROM esl_devices WHERE id = ANY(:d)", d=[r.id for r in fleet])
        # Skutečný průběh odesílání z řádků pokusů (vzorkování po sekundě je na ~2 s běh příliš hrubé): rozpětí, nejvyšší
        # souběh a počet odeslání po půlsekundách. Dorovnání zpracovává worker jobu přímým přijetím (admission) v mezích
        # rozpočtu prodejny s náběhem — neuvolňuje ho tick dispatcheru.
        flow = rows(
            "WITH a AS (SELECT a.started_at, a.finished_at, a.send_boundary_at FROM hardware_operation_attempts a "
            "JOIN hardware_operations o ON o.id = a.operation_id WHERE o.store_id = :s AND o.created_at >= :t AND a.attempt_kind = 'SUBMIT'), "
            "m AS (SELECT min(started_at) AS t0 FROM a), "
            "b AS (SELECT floor(extract(epoch FROM a.send_boundary_at - m.t0) * 2)::int AS half, count(*) AS n FROM a, m GROUP BY 1) "
            "SELECT round(extract(epoch FROM max(finished_at) - min(started_at))::numeric, 2), "
            "(SELECT max(c) FROM (SELECT (SELECT count(*) FROM a y WHERE y.started_at <= x.started_at AND y.finished_at > x.started_at) AS c FROM a x) q), "
            "(SELECT string_agg(n::text, ' ' ORDER BY half) FROM b) FROM a", s=ramp_store.id, t=mark)[0]
        results["20 ramp under load: SHADOW (>= 60 changed prices) -> LIVE"] = {
            "store": ramp_store.name, "devices": len(fleet), "operations_while_shadow": in_shadow, "delta_before_live": delta,
            "devices_to_update": back["devices_to_update"], "ramp_circuit": [tuple(str(v) for v in r) for r in ramp_circuit],
            "store_limit": settings.HW_DISPATCH_STORE_LIMIT, "tick_s": settings.HW_DISPATCH_TICK_SECONDS, "peak_in_flight": peak_in_flight,
            "submit_span_s": float(flow[0]), "max_concurrent_submits": flow[1], "submits_per_half_second": flow[2],
            "timeline_s_created_released_inflight_confirmed": timeline[:4],
            "caught_up": bool(done), "seconds": timeline[-1][0] if timeline else None,
            "max_submits_per_device": sends[0], "devices_submitted": sends[1], "submits_total": int(sends[2] or 0),
            "labels_with_last_price": sum(1 for r in shown if r.actual_price is not None and float(r.actual_price) == last_prices[r.assigned_product_id]),
        }
        r20 = results["20 ramp under load: SHADOW (>= 60 changed prices) -> LIVE"]
        assert in_shadow == 0 and delta >= 60 and done, r20
        assert r20["max_submits_per_device"] == 1 and r20["devices_submitted"] == delta and r20["labels_with_last_price"] == len(fleet), r20
        assert peak_in_flight <= settings.HW_DISPATCH_STORE_LIMIT and flow[1] <= settings.HW_DISPATCH_STORE_LIMIT and ramp_circuit, r20

    with scenario("21 admin login with MFA: enrollment, TOTP, replay, backup code"):
        # ---- 8A-2B-12A: skutečné přihlášení správce přes API (heslo -> zápis MFA -> kód), ne podvržený token ----
        import secrets as secrets_lib

        import pyotp
        from app.core.security import hash_password
        from app.models.auth import Role, User
        from app.services import mfa_service, session_service

        require(settings.MFA_REQUIRED_FOR_ADMINS, "MFA_REQUIRED_FOR_ADMINS je vypnuté")
        mfa_api, smoke_email = TestClient(fastapi_app), "smoke-mfa@demo.example"
        smoke_password = "Smoke-" + secrets_lib.token_urlsafe(18)
        t21 = datetime.now(timezone.utc)
        admin_role = db.query(Role).filter(Role.tenant_id == smoke_tenant_id, Role.name == "TENANT_ADMIN").one()
        smoke_user = db.query(User).filter(User.tenant_id == smoke_tenant_id, User.email == smoke_email).first()
        if smoke_user is None:
            smoke_user = User(tenant_id=smoke_tenant_id, email=smoke_email, hashed_password=hash_password(smoke_password),
                              full_name="Smoke MFA (testovací účet)", role_id=admin_role.id, is_active=True)
            db.add(smoke_user)
        smoke_user.hashed_password, smoke_user.is_active, smoke_user.role_id = hash_password(smoke_password), True, admin_role.id
        db.commit()
        mfa_service.reset(db, smoke_user)                       # každý běh prochází zápisem od začátku
        smoke_user_id = smoke_user.id

        def sign_in():
            response = mfa_api.post("/api/auth/login", json={"tenant_slug": SMOKE_TENANT, "email": smoke_email, "password": smoke_password})
            assert response.status_code == 200, response.text[:200]
            return response.json()

        def second_factor(path, token, code):
            return mfa_api.post(f"/api/auth/login/mfa/{path}", json={"mfa_token": token, "code": code})

        try:
            first = sign_in()
            assert first.get("mfa_enrollment_required") and "access_token" not in first, sorted(first)
            # Pozor na jméno: `started` je čas začátku smoke (používají ho invarianty i úklid).
            enrollment = mfa_api.post("/api/auth/login/mfa/enroll/start", json={"mfa_token": first["mfa_token"]}).json()
            totp_now = pyotp.TOTP(enrollment["secret"])
            enrolled = second_factor("enroll/confirm", first["mfa_token"], totp_now.now())
            assert enrolled.status_code == 200, enrolled.text[:200]
            backup_codes = enrolled.json()["backup_codes"]
            me = mfa_api.get("/api/auth/me", headers={"Authorization": f"Bearer {enrolled.json()['access_token']}"})
            second = sign_in()
            assert second.get("mfa_required") and not second.get("mfa_enrollment_required") and "access_token" not in second
            wrong = second_factor("verify", second["mfa_token"], "000000").status_code
            fresh_code = totp_now.at(time.time() + 30)          # další krok (v toleranci); aktuální spotřeboval zápis
            good = second_factor("verify", second["mfa_token"], fresh_code).status_code
            replay = second_factor("verify", sign_in()["mfa_token"], fresh_code).status_code
            backup_first = second_factor("verify", sign_in()["mfa_token"], backup_codes[0]).status_code
            backup_again = second_factor("verify", sign_in()["mfa_token"], backup_codes[0]).status_code
            seen = dict(rows("SELECT event_code, count(*) FROM audit_logs WHERE tenant_id = :t AND category = 'SECURITY' AND timestamp >= :s "
                             "AND (user_id = :u OR entity_id = :e) GROUP BY 1", t=smoke_tenant_id, s=t21, u=smoke_user_id, e=str(smoke_user_id)))
            results["21 admin login with MFA: enrollment, TOTP, replay, backup code"] = {
                "enrollment_required_first": True, "backup_codes": len(backup_codes), "me": me.status_code, "wrong_code": wrong,
                "totp": good, "replayed_code": replay, "backup_code": backup_first, "backup_code_again": backup_again, "events": seen,
            }
            assert (len(backup_codes), me.status_code, wrong, good, replay, backup_first, backup_again) == (10, 200, 401, 200, 401, 200, 401)
            assert seen.get("MFA_ENROLLED") == 1 and seen.get("MFA_FAILED") == 3 and seen.get("MFA_BACKUP_CODE_USED") == 1 and seen.get("LOGIN") == 3, seen
        finally:
            # Testovací účet po sobě nenechává přihlášení ani platné heslo: deaktivace + zrušení relací a MFA.
            db.rollback()
            smoke_user = db.get(User, smoke_user_id)
            smoke_user.is_active = False
            session_service.revoke_all_for_user(db, smoke_user_id, "smoke_finished")
            db.commit()
            mfa_service.reset(db, smoke_user)

    with scenario("22 GDPR: retention dry-run changes nothing, personal data export, body limit"):
        # ---- 8A-2B-12B: v DEV je retence JEN dry-run (RETENTION_ENABLED=false) — nesmí změnit ani řádek ----
        from app.services import privacy_service

        require(not settings.RETENTION_ENABLED, "RETENTION_ENABLED je v DEV zapnuté — smoke retenci nepouští")
        privacy_api = TestClient(fastapi_app)

        def privacy_state():
            return rows("SELECT (SELECT count(*) FROM audit_logs), (SELECT count(*) FROM audit_logs WHERE ip_address IS NOT NULL), "
                        "(SELECT count(*) FROM notification_deliveries), (SELECT count(*) FROM users WHERE forgotten_at IS NOT NULL), "
                        "(SELECT count(*) FROM users WHERE mfa_pending_secret IS NOT NULL), (SELECT count(*) FROM shelf_price_history), "
                        "(SELECT count(*) FROM refresh_sessions)")[0]._tuple()

        state_before = privacy_state()
        retention = privacy_service.run_retention(db)
        db.rollback()
        state_after = privacy_state()
        admin_22 = admin_headers(smoke_tenant_id)
        export_user_id = one("SELECT id FROM users WHERE tenant_id = :t AND email = 'smoke-mfa@demo.example'", t=smoke_tenant_id)
        exported = privacy_api.get(f"/api/users/{export_user_id}/personal-data", headers=admin_22)
        exported_event = one("SELECT count(*) FROM audit_logs WHERE tenant_id = :t AND event_code = 'PERSONAL_DATA_EXPORTED' "
                             "AND entity_id = :u AND timestamp >= :s", t=smoke_tenant_id, u=str(export_user_id), s=started)

        def oversized():
            for _ in range(settings.MAX_REQUEST_BODY_BYTES // 65536 + 2):
                yield b"x" * 65536

        chunked = privacy_api.post("/api/auth/login", content=oversized(), headers={"Content-Type": "application/json"}).status_code
        results["22 GDPR: retention dry-run changes nothing, personal data export, body limit"] = {
            "retention_mode": retention["mode"],
            "would_process": {name: entry["eligible"] for name, entry in retention["categories"].items()},
            "processed": sum(entry["processed"] for entry in retention["categories"].values()),
            "state_unchanged": state_before == state_after, "export_http": exported.status_code,
            "export_sections": sorted(exported.json()) if exported.status_code == 200 else None,
            "export_event_written": exported_event, "chunked_oversized_body": chunked,
        }
        r22 = results["22 GDPR: retention dry-run changes nothing, personal data export, body limit"]
        assert r22["retention_mode"] == "dry-run" and r22["processed"] == 0 and r22["state_unchanged"], r22
        assert exported.status_code == 200 and exported.json()["profile"]["email"] == "smoke-mfa@demo.example" and exported_event == 1, r22
        assert "hashed_password" not in exported.text and chunked == 413, r22

    # ---- 8A-2B-11B: zákonné náležitosti cenovky (tenant se zapnutými náležitostmi; demo data: seed_price_compliance_demo.py)
    def compliance_on():
        row = rows("SELECT enabled FROM tenant_price_compliance WHERE tenant_id = :t", t=smoke_tenant_id)
        require(bool(row and row[0][0]), f"tenant {SMOKE_TENANT} nemá zapnuté zákonné náležitosti")

    def label_of(device_id):
        """RenderInput desired obsahu zařízení + jeho texty (z kanonického artefaktu)."""
        found = rows("SELECT a.render_input FROM esl_devices d JOIN rendered_artifacts a ON a.tenant_id = d.tenant_id "
                     "AND a.kind = 'CANONICAL' AND a.content_fingerprint = d.desired_fingerprint WHERE d.id = :d "
                     "ORDER BY a.created_at DESC LIMIT 1", d=device_id)
        require(bool(found), f"zařízení {device_id} nemá kanonický artefakt desired obsahu")
        return found[0][0], [element.get("text", "") for element in found[0][0]["elements"] if element.get("text")]

    def demo_devices(sku):
        found = rows("SELECT d.id, d.store_id, d.display_sync_state, d.price_compliance_issues FROM esl_devices d "
                     "JOIN products p ON p.id = d.assigned_product_id WHERE d.tenant_id = :t AND p.sku = :s ORDER BY d.id",
                     t=smoke_tenant_id, s=sku)
        require(bool(found), f"demo produkt {sku} není na žádné cenovce (spusť scripts/seed_price_compliance_demo.py)")
        return found

    NB, MINUS_SIGN = chr(0xA0), chr(0x2212)
    api_11b = TestClient(fastapi_app)
    admin_11b = rows("SELECT u.id FROM users u JOIN roles r ON r.id = u.role_id WHERE u.tenant_id = :t AND u.is_active "
                     "AND r.name = 'TENANT_ADMIN' ORDER BY u.email LIMIT 1", t=smoke_tenant_id)[0][0]
    head_11b = {"Authorization": f"Bearer {create_access_token(str(admin_11b), str(smoke_tenant_id))}"}

    with scenario("23 unit price next to the selling price"):
        compliance_on()
        picked = rows(
            "SELECT d.id, p.base_price, p.package_quantity FROM esl_devices d JOIN products p ON p.id = d.assigned_product_id "
            "WHERE d.tenant_id = :t AND d.display_sync_state = 'IN_SYNC' AND d.price_compliance_issues = 0 AND p.package_unit = 'g' "
            "AND p.package_quantity IS NOT NULL AND NOT p.price_per_unit AND p.category <> 'čaj a káva' AND NOT EXISTS ("
            "SELECT 1 FROM promotion_campaign_items i JOIN promotion_campaigns c ON c.id = i.campaign_id "
            "WHERE i.product_id = p.id AND c.status = 'SCHEDULED' AND c.ends_at > now()) "
            "AND NOT EXISTS (SELECT 1 FROM promotions x WHERE x.product_id = p.id AND x.is_active AND x.ends_at > now()) "
            "ORDER BY d.id LIMIT 1", t=smoke_tenant_id)
        require(bool(picked), "žádná potvrzená cenovka s produktem baleným v gramech")
        device_id, price, quantity = picked[0]
        shown, texts = label_of(device_id)
        from decimal import ROUND_HALF_UP, Decimal
        expected = (Decimal(str(price)) / (Decimal(str(quantity)) / 1000)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        per_100 = rows("SELECT d.id FROM esl_devices d JOIN products p ON p.id = d.assigned_product_id WHERE d.tenant_id = :t "
                       "AND d.display_sync_state = 'IN_SYNC' AND p.category = 'čaj a káva' AND p.package_unit = 'g' ORDER BY d.id LIMIT 1",
                       t=smoke_tenant_id)
        per_100_unit = label_of(per_100[0][0])[0].get("unit_price_unit") if per_100 else None
        results["23 unit price next to the selling price"] = {
            "device": str(device_id), "price": float(price), "package_g": float(quantity), "expected_per_kg": str(expected),
            "shown": [shown.get("unit_price"), shown.get("unit_price_unit")],
            "unit_price_text": [t for t in texts if "/kg" in t], "per_100_category_unit": per_100_unit,
        }
        r23 = results["23 unit price next to the selling price"]
        assert r23["shown"] == [str(expected), "kg"], r23
        from app.render.formatting import format_price_cs
        assert r23["unit_price_text"] == [format_price_cs(expected, "CZK") + "/kg"], r23
        assert per_100_unit in (None, "100 g"), r23

    with scenario("24 discount with the 30-day reference price"):
        compliance_on()
        expect = {"DEMO-11B-golden": ("990.00", "1190.00", 16), "DEMO-11B-progressive": ("29.90", "49.90", 40),
                  "DEMO-11B-new": ("24.90", "31.90", 21)}
        # 8A-2B-11BP: znění věty podle konfigurace tenantu (plné / kratší).
        wording = rows("SELECT config->>'reference_wording' FROM tenant_price_compliance WHERE tenant_id = :t", t=smoke_tenant_id)[0][0]
        sentence = "Nejnižší cena 30 dní: " if wording == "SHORT" else "Nejnižší cena za 30 dní před slevou: "
        seen = {}
        for sku, (price, reference, percent) in expect.items():
            for device in demo_devices(sku):
                shown, texts = label_of(device.id)
                seen.setdefault(sku, []).append((shown.get("price"), shown.get("reference_price_30d"), shown.get("discount_pct"),
                                                 device.display_sync_state, device.price_compliance_issues))
                assert (shown.get("price"), shown.get("reference_price_30d"), shown.get("discount_pct")) == (price, reference, percent), (sku, shown)
                assert any(t.startswith(sentence) for t in texts), (sku, texts)
                assert f"{MINUS_SIGN}{percent}{NB}%" in texts and device.price_compliance_issues == 0, (sku, texts)
        golden_texts = label_of(demo_devices("DEMO-11B-golden")[0].id)[1]
        results["24 discount with the 30-day reference price"] = {"labels": seen, "golden_texts": golden_texts}
        assert f"{sentence}1{NB}190,00{NB}Kč" in golden_texts, golden_texts
        perishable_texts = label_of(demo_devices("DEMO-11B-perishable")[0].id)[1]
        assert any(t.startswith("Původní cena: ") for t in perishable_texts) and not any("Nejnižší" in t for t in perishable_texts)

    with scenario("25 unprovable discount is not announced"):
        compliance_on()
        checked = []
        for device in demo_devices("DEMO-11B-unprovable"):
            shown, texts = label_of(device.id)
            listed = api_11b.get("/api/esl", headers=head_11b, params={
                "store_id": str(device.store_id), "compliance_issue": "REFERENCE_MISSING", "limit": 200}).json()
            checked.append({"price": shown.get("price"), "reference": shown.get("reference_price_30d"),
                            "discount_pct": shown.get("discount_pct"), "texts": texts, "issues": device.price_compliance_issues,
                            "in_exception_list": str(device.id) in {item["id"] for item in listed["items"]}})
        results["25 unprovable discount is not announced"] = checked
        for entry in checked:
            assert (entry["price"], entry["reference"], entry["discount_pct"]) == ("149.90", None, None), entry
            assert not [t for t in entry["texts"] if "%" in t or "Nejnižší" in t or "199,90" in t or "Původní" in t], entry
            assert f"149,90{NB}Kč" in entry["texts"] and entry["issues"] & 1 and entry["in_exception_list"], entry

    with scenario("26 missing product data -> exceptions, counters equal lists"):
        compliance_on()
        store_summary_service.recompute(db)
        overview_11b = api_11b.get("/api/dashboard/overview", headers=head_11b).json()
        codes = {"REFERENCE_MISSING": ("device_reference_missing", 1), "UNIT_PRICE_MISSING": ("device_unit_price_missing", 2),
                 "PRODUCE_INFO_MISSING": ("device_produce_info_missing", 4)}
        compared = {}
        for code, (counter, bit) in codes.items():
            in_db = rows("SELECT count(*) FROM esl_devices WHERE tenant_id = :t AND price_compliance_issues & :b <> 0",
                         t=smoke_tenant_id, b=bit)[0][0]
            listed = api_11b.get("/api/esl", headers=head_11b, params={"compliance_issue": code, "limit": 1}).json()["total"]
            compared[code] = (in_db, listed, overview_11b["counters"][counter])
        # Cenovka s chybějícím údajem se přesto vykreslila s cenou; její prodejna je výjimkou.
        sample_device = rows(
            "SELECT d.id, d.store_id, p.base_price, d.display_sync_state FROM esl_devices d JOIN products p ON p.id = d.assigned_product_id "
            "WHERE d.tenant_id = :t AND d.price_compliance_issues & 6 <> 0 AND d.display_sync_state = 'IN_SYNC' ORDER BY d.id LIMIT 1",
            t=smoke_tenant_id)
        require(bool(sample_device), "žádná potvrzená cenovka s chybějícím údajem o balení / původu")
        shown, _texts = label_of(sample_device[0].id)
        store_row = api_11b.get(f"/api/stores/{sample_device[0].store_id}/summary", headers=head_11b).json()
        results["26 missing product data -> exceptions, counters equal lists"] = {
            "db_vs_list_vs_counter": compared, "sample_price_on_label": shown.get("price"),
            "sample_store_is_exception": store_row["is_exception"],
            "stores_with_compliance_issue": api_11b.get("/api/stores/summary", headers=head_11b,
                                                        params={"has_compliance_issue": "true", "limit": 1}).json()["total"],
        }
        r26 = results["26 missing product data -> exceptions, counters equal lists"]
        assert all(a == b == c for a, b, c in compared.values()), r26
        assert compared["UNIT_PRICE_MISSING"][0] > 0 and compared["PRODUCE_INFO_MISSING"][0] > 0, r26
        assert r26["sample_price_on_label"] == f"{sample_device[0].base_price:.2f}" and r26["sample_store_is_exception"], r26
        assert r26["stores_with_compliance_issue"] > 0, r26

    with scenario("27 dates on the label are in Europe/Prague"):
        compliance_on()
        from zoneinfo import ZoneInfo
        campaign = rows("SELECT c.ends_at FROM promotion_campaigns c JOIN promotion_campaign_items i ON i.campaign_id = c.id "
                        "JOIN products p ON p.id = i.product_id WHERE c.tenant_id = :t AND c.status = 'SCHEDULED' "
                        "AND p.sku = 'DEMO-11B-golden' ORDER BY c.starts_at DESC LIMIT 1", t=smoke_tenant_id)
        require(bool(campaign), "demo akce kontrolního příkladu neexistuje")
        ends_at = campaign[0][0]
        local_day = (ends_at.astimezone(ZoneInfo("Europe/Prague"))).strftime("%d.%m.%Y")
        utc_day = ends_at.astimezone(timezone.utc).strftime("%d.%m.%Y")
        require(local_day != utc_day, "konec demo akce neleží v hodině, kdy se pražské a UTC datum liší")
        _shown, texts = label_of(demo_devices("DEMO-11B-golden")[0].id)
        results["27 dates on the label are in Europe/Prague"] = {
            "ends_at_utc": ends_at.isoformat(), "prague_date": local_day, "utc_date": utc_day,
            "dates_on_label": [t for t in texts if len(t) == 10 and t[2] == "." and t[5] == "."]}
        assert results["27 dates on the label are in Europe/Prague"]["dates_on_label"] == [local_day], results["27 dates on the label are in Europe/Prague"]

    with scenario("28 two refreshes in a row send nothing to confirmed labels"):
        # ---- 8A-2B-11BP §2.3: dorovnání dvakrát po sobě. Cenovka, jejíž POTVRZENÝ otisk se rovná novému požadovanému,
        # žádnou operaci nedostane; zařízení v delivery backoffu se zkusí až po něm, ne v každém průchodu. ----
        compliance_on()
        from app.services import price_compliance_service

        def settle(since):
            deadline = time.time() + 600
            while time.time() < deadline:
                left = rows("SELECT count(*) FROM esl_update_job_items i JOIN esl_update_jobs j ON j.id = i.job_id "
                            "WHERE j.tenant_id = :t AND j.reason = 'PRICE_COMPLIANCE' AND j.requested_at >= :s "
                            "AND i.status IN ('QUEUED', 'PROCESSING')", t=smoke_tenant_id, s=since)[0][0]
                if left == 0:
                    return
                time.sleep(3)
            raise AssertionError("dorovnání nedoběhlo do 10 minut")

        runs = []
        for _ in range(2):
            mark = datetime.now(timezone.utc)
            in_sync_before = {r[0] for r in rows("SELECT id FROM esl_devices WHERE tenant_id = :t AND display_sync_state = 'IN_SYNC'",
                                                 t=smoke_tenant_id)}
            db.rollback()
            refreshed = price_compliance_service.refresh_labels(db, smoke_tenant_id)
            db.rollback()
            settle(mark)
            time.sleep(3)
            touched = rows("SELECT o.device_id, o.status FROM hardware_operations o WHERE o.tenant_id = :t AND o.created_at >= :s",
                           t=smoke_tenant_id, s=mark)
            runs.append({
                "devices": refreshed["devices"], "skipped_backoff": refreshed["skipped_backoff"], "operations": len(touched),
                "operations_for_confirmed_labels": sum(1 for r in touched if r.device_id in in_sync_before),
                "operations_by_status": dict(rows("SELECT status, count(*) FROM hardware_operations WHERE tenant_id = :t "
                                                  "AND created_at >= :s GROUP BY 1", t=smoke_tenant_id, s=mark)),
            })
        results["28 two refreshes in a row send nothing to confirmed labels"] = runs
        assert all(run["operations_for_confirmed_labels"] == 0 for run in runs), runs
        # Druhé dorovnání: trvale selhávající zařízení jsou po prvním v backoffu -> žádná nová operace pro ně.
        assert runs[1]["operations"] <= runs[0]["operations"] and runs[1]["skipped_backoff"] >= runs[0]["skipped_backoff"], runs

    with scenario("29 readback mismatch: second read first, one resend at most, then FAILED"):
        # ---- 8A-SCALE-1F §6: po nesouhlasu zpětného čtení se nejdřív ČTE ZNOVU; znovu se odešle až po druhém nesouhlasu a
        # nejvýš jednou; trvalý nesouhlas končí FAILED / READBACK_MISMATCH. Druhé čtení a opakování provádí skutečný
        # dispatcher a odesílací worker DEV (fronty dispatch / hardware). ----
        def decisions(attempts):
            return [a.safe_message.rsplit(" ", 1)[1] for a in attempts if a.error_code == "READBACK_MISMATCH"]

        sim.clear_failure_injection(hw_of[b_id], connection_id=cid)
        sim.set_readback_mismatch(hw_of[b_id], True, connection_id=cid)
        item, op, attempts = update(b_id)
        first = (item.status.value, op.status, (op.parameters or {}).get("readback"), len(submits(attempts)), decisions(attempts))
        assert first == ("SUCCESS", "ACCEPTED", {"mismatches": 1, "resends": 0}, 1, ["RECHECK"]), first
        sim.set_readback_mismatch(hw_of[b_id], False, connection_id=cid)       # displej obsah dokreslil
        sim.force_apply_pending(hw_of[b_id], connection_id=cid)
        op, attempts = wait_for(op.id, seconds=90)
        reread = (op.status, len(submits(attempts)))
        assert reread == ("CONFIRMED", 1), reread                              # druhé čtení souhlasí: žádné druhé odeslání
        sim.set_readback_mismatch(hw_of[b_id], True, connection_id=cid)        # trvalý nesouhlas
        item, op, attempts = update(b_id)
        op, attempts = wait_for(op.id, seconds=240)
        limit = (op.status, op.failure_code, len(submits(attempts)), decisions(attempts))
        results["29 readback mismatch"] = {"first": first, "reread": reread, "persistent": limit}
        assert limit == ("FAILED", "READBACK_MISMATCH", 2, ["RECHECK", "RESEND", "RECHECK", "FAILED"]), limit
        sim.set_readback_mismatch(hw_of[b_id], False, connection_id=cid)       # úklid: zařízení zpět do IN_SYNC
        item, op, attempts = update(b_id)
        op, attempts = wait_for(op.id, seconds=90)
        assert op.status == "CONFIRMED", op.status

    with scenario("30 dead executor: orphan attempt closed as LOST_EXECUTOR, operation verified"):
        # ---- 8A-SCALE-1F §7: executor převezme krok, překročí hranici odeslání a "zemře" (lease vyprší bez výsledku).
        # Tick dispatcheru jeho otevřený pokus uzavře jako LOST_EXECUTOR a operaci pošle k OVĚŘENÍ (nikdy slepě znovu). ----
        from app.services.esl_update_service import prepare_display_update
        item, op, attempts = update(a_id)
        wait_for(op.id, seconds=90)
        job = create_update_job(db, tenant_id=tenant_id, device_ids=[a_id], requested_by=None, reason=REASON)
        job_item = db.query(ESLUpdateJobItem).filter(ESLUpdateJobItem.job_id == job.id).one()
        operation_id = prepare_display_update(db, job, job_item)
        claim = hw.claim_operation(db, operation_id, cross_boundary=True, owner="smoke-dead-executor")
        require(claim is not None and claim.request is not None, "krok se nepodařilo převzít přímo (rozpočet / circuit)")
        db.execute(text("UPDATE hardware_operations SET lease_expires_at = now() - interval '1 second' WHERE id = :id"),
                   {"id": operation_id})
        db.commit()
        op, attempts = wait_for(operation_id, seconds=180)
        lost = [a for a in attempts if a.error_code == "LOST_EXECUTOR"]
        results["30 dead executor"] = {"final": op.status, "trail": trail(attempts), "lost": len(lost),
                                       "open_attempts": sum(1 for a in attempts if a.finished_at is None)}
        assert op.status == "CONFIRMED" and len(lost) == 1 and lost[0].failure_class == "UNKNOWN_OUTCOME", results["30 dead executor"]
        assert lost[0].finished_at is not None and not [a for a in attempts if a.finished_at is None]
        assert ("QUERY", "CONFIRMED") in trail(attempts) and len(submits(attempts)) == 1     # jen původní hranice, žádné druhé odeslání

finally:
    # 8A-2B-11P: úklid scénářů 14–20 — kampaně smoke zrušené, všechny prodejny tenantu LIVE, původní cena, pokladna vypnutá.
    try:
        for campaign_id in smoke_campaigns:
            mode_api.post(f"/api/promotions/campaigns/{campaign_id}/cancel", headers=head)
        for (left_id,) in rows("SELECT id FROM stores WHERE tenant_id = :t AND dispatch_mode <> 'LIVE'", t=smoke_tenant_id):
            set_mode(left_id, "LIVE")
        if "original" in globals():
            call("POST", f"/api/products/{product.id}/price", json={"new_price": original, "currency": "CZK"})
        if "differences" in globals():
            call("PUT", "/api/pos/source", json={"kind": "SIMULATED", "config": {"differences": []}, "is_active": False})
        wait(lambda: rows("SELECT count(*) FROM stores WHERE tenant_id = :t AND dispatch_catchup_pending", t=smoke_tenant_id)[0][0] == 0, 600, 5)
        wait(lambda: rows(f"SELECT count(*) FROM hardware_operations WHERE tenant_id = :t AND created_at >= :s AND status IN {OPEN_STATES} "
                          "AND status <> 'WAITING_CONNECTIVITY'", t=smoke_tenant_id, s=started)[0][0] == 0, 900, 5)
    except NameError:
        pass                                             # scénáře 14–20 se vůbec nespustily
    except Exception as error:  # noqa: BLE001
        print(f"[smoke] ÚKLID 2B-11 SELHAL: {type(error).__name__}: {error}", flush=True)
        status["úklid 2B-11"] = f"FAIL: {error}"

    for device_id in (a_id, b_id, c_id):
        sim.clear_failure_injection(hw_of[device_id], connection_id=cid)
    sim.set_gateway_online(cid, gateway, True)
    sim.set_store_online(cid, store_2, True)
    sim.set_gateway_online(cid, gateway_c, True)
    time.sleep(2)
    stop.set()
    sampler.join(timeout=5)
    for name, value in results.items():
        print(f"[smoke] {name}: {value}")
    print("[smoke] faults cleared: gateway_online=%s store_online=%s" % (sim.is_gateway_online(cid, gateway), sim.is_store_online(cid, store_2)))

# ---- §59 invarianty (celá DEV databáze) ----
time.sleep(2 * settings.HW_DISPATCH_TICK_SECONDS + 2)
OPEN = "('QUEUED','DISPATCHING','SUBMITTED','ACCEPTED','WAITING_CONNECTIVITY','RETRY_WAIT','VERIFY_REQUIRED')"
inv = {
    "duplicate_open_set_display": rows(f"SELECT count(*) FROM (SELECT device_id FROM hardware_operations WHERE kind = 'SET_DISPLAY' "
                                       f"AND status IN {OPEN} GROUP BY device_id HAVING count(*) > 1) x")[0][0],
    "expired_unrecovered_leases": rows("SELECT count(*) FROM hardware_operations WHERE lease_expires_at < now() - make_interval(secs => :s)",
                                       s=3 * settings.HW_DISPATCH_TICK_SECONDS)[0][0],
    "cross_tenant_operations": rows(
        "SELECT count(*) FROM hardware_operations o JOIN esl_devices d ON d.id = o.device_id "
        "LEFT JOIN esl_provider_connections c ON c.id = o.provider_connection_id LEFT JOIN gateways g ON g.id = o.gateway_id "
        "WHERE o.tenant_id <> d.tenant_id OR o.tenant_id <> c.tenant_id OR o.tenant_id <> g.tenant_id")[0][0],
    "cross_tenant_attempts": rows("SELECT count(*) FROM hardware_operation_attempts a JOIN hardware_operations o ON o.id = a.operation_id "
                                  "WHERE a.tenant_id <> o.tenant_id")[0][0],
    # Fyzický pokus přes rozsah v době, kdy byl jeho circuit OPEN (mezi opened_at a termínem zkoušky).
    "sends_through_open_circuit": rows(
        "SELECT count(*) FROM hardware_operation_attempts a JOIN hardware_circuits c ON "
        "((c.scope_type = 'GATEWAY' AND a.gateway_id = c.gateway_id) OR (c.scope_type = 'STORE' AND a.store_id = c.store_id "
        "AND a.provider_connection_id = c.provider_connection_id) OR (c.scope_type = 'PROVIDER_CONNECTION' AND "
        "a.provider_connection_id = c.provider_connection_id)) "
        # 8A-SCALE-1F §8: tolerance 1 s (okno mezi ověřením circuitu a I/O nelze v distribuovaném systému odstranit).
        "WHERE a.send_boundary_at > c.opened_at + interval '1 second' "
        "AND a.send_boundary_at < c.opened_at + make_interval(secs => :open)",
        open=settings.HW_CIRCUIT_OPEN_SECONDS)[0][0],
    "parked_operations_with_active_lease": rows("SELECT count(*) FROM hardware_operations WHERE status = 'WAITING_CONNECTIVITY' "
                                                "AND next_attempt_at IS NULL AND lease_expires_at > now()")[0][0],
    "terminal_operations_with_lease": rows("SELECT count(*) FROM hardware_operations WHERE finished_at IS NOT NULL AND lease_token IS NOT NULL")[0][0],
    # Duplicitní fyzické odeslání: dvě přijatá odeslání téže generace téže operace. Opakované odeslání po nesouhlasu
    # zpětného čtení (scénář 29, nejvýš jedno — `parameters.readback.resends`) duplicitou není a uvádí se zvlášť
    # (stejná definice jako 8A-SCALE-1 / gate 1F, ADR 8A-SCALE-1/2).
    "duplicate_physical_submits": rows(
        "SELECT count(*) FROM (SELECT a.operation_id, a.generation, count(*) AS n FROM hardware_operation_attempts a "
        "WHERE a.attempt_kind = 'SUBMIT' AND a.outcome_class IN ('ACCEPTED', 'CONFIRMED') AND a.started_at > :t "
        "GROUP BY 1, 2 HAVING count(*) > 1) x JOIN hardware_operations o ON o.id = x.operation_id "
        "WHERE x.n > 1 + COALESCE((o.parameters -> 'readback' ->> 'resends')::int, 0)", t=started)[0][0],
    "unfinished_attempts_of_finished_operations": rows(
        "SELECT count(*) FROM hardware_operation_attempts a JOIN hardware_operations o ON o.id = a.operation_id "
        "WHERE a.finished_at IS NULL AND o.finished_at IS NOT NULL AND a.started_at > :t", t=started)[0][0],
    "stuck_smoke_operations": rows(
        f"SELECT count(*) FROM hardware_operations o JOIN esl_update_job_items i ON i.hardware_operation_id = o.id "
        f"JOIN esl_update_jobs j ON j.id = i.job_id WHERE j.reason = :r AND o.status IN {OPEN}", r=REASON)[0][0],
    "failed_or_expired_without_normalized_failure": sum(
        r.n for r in rows("SELECT failure_class, failure_code, status, count(*) AS n FROM hardware_operations "
                          "WHERE status IN ('FAILED', 'EXPIRED') GROUP BY 1, 2, 3")
        if normalized_failure_of(r.failure_class, r.failure_code, status=r.status) is None),
}
# 8A-2B-9: co po smoke zůstalo NAVÍC proti stavu před ním (viz `lingering`); v tenantu smoke nesmí zůstat nic.
after = lingering()
for name in baseline:
    inv[name] = len(after[name] - baseline[name])
# 8A-2B-11P: tenant smoke je demo tenant se ZÁMĚRNÝMI poruchami ze seedu — počítá se, co smoke nechal NAVÍC.
inv["smoke_tenant_open_circuits_or_offline_gateways"] = max(0, smoke_tenant_left() - smoke_tenant_left_before)
print("[smoke] stav po smoke (celkem, včetně demo seedu): " + ", ".join(f"{name}={len(ids)}" for name, ids in after.items()))

# ---- 8A-2B-9 měření: request path dashboardu a přepočet souhrnů (bez vzorkovacího vlákna — to už neběží) ----
FORBIDDEN = ("esl_devices", "hardware_operations")
measure_api = TestClient(fastapi_app)
request_path = {}
for slug, tid in rows("SELECT slug, id FROM tenants WHERE slug = :s OR slug LIKE 'demo-retail-%' ORDER BY slug", s=SMOKE_TENANT):
    admin_id = rows("SELECT u.id FROM users u JOIN roles r ON r.id = u.role_id WHERE u.tenant_id = :t AND u.is_active "
                    "AND r.name = 'TENANT_ADMIN' ORDER BY u.email LIMIT 1", t=tid)[0][0]
    headers = {"Authorization": f"Bearer {create_access_token(str(admin_id), str(tid))}"}
    devices = rows("SELECT count(*) FROM esl_devices WHERE tenant_id = :t", t=tid)[0][0]
    for path, params in (("/api/dashboard/overview", {}), ("/api/stores/summary", {}), ("/api/stores/summary", {"exceptions_only": True})):
        measure_api.get(path, headers=headers, params=params)                      # zahřátí spojení
        with SqlCount(engine) as sql:
            started_at = time.perf_counter()
            response = measure_api.get(path, headers=headers, params=params)
            elapsed_ms = round((time.perf_counter() - started_at) * 1000, 1)
        touched = sum(1 for statement in sql.statements if any(table in statement for table in FORBIDDEN))
        key = path + ("?exceptions_only" if params else "")
        request_path.setdefault(key, {})[slug] = {"esl": devices, "sql": sql.count, "sql_on_devices_or_operations": touched,
                                                  "ms": elapsed_ms, "status": response.status_code}
for key, per_tenant in request_path.items():
    print(f"[smoke] request path {key}: {per_tenant}")
request_path_ok = all(
    len({m["sql"] for m in per_tenant.values()}) == 1 and all(m["sql_on_devices_or_operations"] == 0 and m["status"] == 200 for m in per_tenant.values())
    for per_tenant in request_path.values())

lock_waits, any_lock_waits, stop_locks = [0], [0], threading.Event()
# Spojení, která čekají na zámek držený přepočtem, nebo přepočet čekající na cizí zámek (vzorek po 20 ms).
LOCK_PROBE = text("""
SELECT count(*) FILTER (WHERE w.query ILIKE '%INSERT INTO store_operational_summary%' OR EXISTS (
           SELECT 1 FROM pg_stat_activity b WHERE b.pid = ANY(pg_blocking_pids(w.pid))
             AND b.query ILIKE '%INSERT INTO store_operational_summary%')),
       count(*)
FROM pg_stat_activity w WHERE w.wait_event_type = 'Lock' AND w.pid <> pg_backend_pid()""")


def watch_locks():
    with SessionLocal() as s:
        while not stop_locks.is_set():
            involved, total = s.execute(LOCK_PROBE).one()
            s.rollback()
            lock_waits.append(involved)
            any_lock_waits.append(total)
            time.sleep(0.02)


watcher = threading.Thread(target=watch_locks, daemon=True)
watcher.start()
recompute_ms, recompute_sql = [], set()
for _ in range(10):
    with SqlCount(engine) as sql:
        started_at = time.perf_counter()
        outcome = store_summary_service.recompute(db)
        recompute_ms.append(round((time.perf_counter() - started_at) * 1000, 1))
    if "skipped" not in outcome:                                                   # souběh s beatem se nepočítá
        recompute_sql.add(sum(1 for statement in sql.statements if "pg_stat_activity" not in statement))
    time.sleep(1)
stop_locks.set()
watcher.join(timeout=5)
summary_rows, max_duration_ms = rows("SELECT count(*), max(compute_duration_ms) FROM store_operational_summary")[0]
print(f"[smoke] recompute: rows={summary_rows} stores={rows('SELECT count(*) FROM stores')[0][0]} "
      f"devices={rows('SELECT count(*) FROM esl_devices')[0][0]} sql_per_run={sorted(recompute_sql)} "
      f"ms median={statistics.median(recompute_ms)} max={max(recompute_ms)} (10 běhů při běžícím workeru a beatu) "
      f"aggregation_ms(max compute_duration_ms)={max_duration_ms} "
      f"max_lock_waits_involving_recompute={max(lock_waits)} max_lock_waits_any={max(any_lock_waits)} "
      f"(vzorků {len(lock_waits) - 1})")
recompute_ok = recompute_sql == {3} and max(lock_waits) == 0
limits = {"total": settings.HW_DISPATCH_GLOBAL_LIMIT, "provider": settings.HW_DISPATCH_PROVIDER_LIMIT,
          "store": settings.HW_DISPATCH_STORE_LIMIT, "gateway": settings.HW_DISPATCH_GATEWAY_LIMIT, "device": 1}
budget_ok = all(peak[key] <= limits[key] for key in peak)
print(f"[smoke] peak active (sampled): {peak}  limits: {limits}  within_budget={budget_ok}")
for name, value in inv.items():
    print(f"[smoke] invariant {name} = {value}")
readback_resends = rows("SELECT count(*) FROM hardware_operations o WHERE (o.parameters -> 'readback' ->> 'resends')::int > 0 "
                        "AND EXISTS (SELECT 1 FROM hardware_operation_attempts a WHERE a.operation_id = o.id AND a.started_at > :t)",
                        t=started)[0][0]
print(f"[smoke] readback_mismatch_resends (zvlášť, nejvýš 1 na operaci) = {readback_resends}")
EXPECTED_SCENARIOS = 29      # 8A-2B-11B: +5 (scénáře 23–27); 8A-2B-11BP: +1 (scénář 28); 8A-SCALE-1F: +2 (scénáře 29, 30)
for name, value in status.items():
    print(f"[smoke] RESULT {name}: {value}")
passed = sum(value == "PASS" for value in status.values())
preconditions = sum(value.startswith("PRECONDITION") for value in status.values())
failed = len(status) - passed - preconditions
ok = (passed == len(status) == EXPECTED_SCENARIOS and budget_ok and all(value == 0 for value in inv.values())
      and request_path_ok and recompute_ok)
print(f"[smoke] request_path_ok={request_path_ok} recompute_ok={recompute_ok}")
print(f"[smoke] scenarios PASS={passed} PRECONDITION={preconditions} FAIL={failed} z {EXPECTED_SCENARIOS} ALL_OK={ok}")
db.close()
raise SystemExit(0 if ok else 1)
