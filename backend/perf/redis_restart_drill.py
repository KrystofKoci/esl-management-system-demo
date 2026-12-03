"""
8A-2B-7P: DRILL "skutečný restart Redis" nad DEV stackem (NEPRODUKČNÍ nástroj).

Ověřuje, že pravdou dispatcheru je PostgreSQL: otevřený circuit, zaparkované operace (WAITING_CONNECTIVITY)
a rozpočty přežijí restart Redis kontejneru, dispatcher po něm pokračuje a po zavření circuitu proběhne
řízený náběh bez duplicitního odeslání. Fyzické kroky provádí SKUTEČNÝ celery_worker přes simulátor.

Spouští ho scripts/drills/redis_restart_drill.sh (ten jediný restartuje Redis — z hostu):

    prepare   syntetický tenant: 2 gateway (různé prodejny) za OPEN circuitem + zaparkované operace,
              zdravá fronta splatná až PO restartu; zapíše stav "před" (včetně run_id Redis)
    verify    po restartu: Redis je jiný proces, circuity dál OPEN, nic zaparkovaného se neuvolnilo ani
              neztratilo, zdravá fronta doběhla (dispatcher pokračuje), rozpočty a jedno odeslání na operaci
    recover   termín zkoušky nastal: HALF_OPEN -> jedna zkouška -> CLOSED -> řízený náběh; žádný nápor,
              rozpočty, férovost mezi oběma prodejnami, právě jedno fyzické odeslání na operaci
    cleanup   smaže syntetická data drillu (i po neúspěchu)

Fail-closed: běží jen při ENVIRONMENT=development. Dotýká se výhradně vlastního tenantu `drill-redis-*`
(neaktivní — poll ani reconciliace ho nevidí); existující DEV data nemění.
"""
from __future__ import annotations

import json
import sys
import threading
import time
import uuid
from collections import Counter
from datetime import timedelta

from sqlalchemy import bindparam, text
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.dialects.postgresql import UUID as PG_UUID

from perf.dispatcher import open_circuit, purge, seed_operations, seed_topology, utcnow

STATE_FILE = "/tmp/redis_restart_drill.json"
PREFIX = "drill-redis-"
PARKED_PER_GATEWAY = 30

HEALTHY_PER_GATEWAY = 12
INFLIGHT_LATENCY_MS = 6000       # v2: simulovaná odezva gateway — operace jsou "v letu" několik sekund
_UUIDS = ARRAY(PG_UUID(as_uuid=True))
_ID_LISTS = ("parked", "healthy", "blocked_gateways", "healthy_gateways")


class DrillFailed(SystemExit):
    pass


def _check(condition: bool, message: str, failures: list) -> None:
    print(f"[drill]   {'ok  ' if condition else 'FAIL'} {message}", flush=True)
    if not condition:
        failures.append(message)


def _open():
    from app.core.config import settings

    if settings.ENVIRONMENT.strip().lower() != "development":
        raise DrillFailed(f"[drill] odmítnuto: ENVIRONMENT={settings.ENVIRONMENT!r} (drill běží jen v development)")
    from app.db.session import SessionLocal

    return SessionLocal(), settings


def _redis(settings):
    import redis

    return redis.Redis.from_url(settings.REDIS_URL)


def _rows(db, sql: str, **params):
    statement = text(sql)
    if "ids" in params:
        statement = statement.bindparams(bindparam("ids", type_=_UUIDS))
    out = db.execute(statement, params).all()
    db.rollback()
    return out


def _load() -> dict:
    with open(STATE_FILE, encoding="utf-8") as handle:
        state = json.load(handle)
    for name in _ID_LISTS:
        state[name] = [uuid.UUID(value) for value in state[name]]
    return state


def _save(state: dict) -> None:
    with open(STATE_FILE, "w", encoding="utf-8") as handle:
        json.dump(state, handle, default=str)


def _limits(settings) -> dict:
    return {"total": settings.HW_DISPATCH_GLOBAL_LIMIT, "provider": settings.HW_DISPATCH_PROVIDER_LIMIT,
            "store": settings.HW_DISPATCH_STORE_LIMIT, "gateway": settings.HW_DISPATCH_GATEWAY_LIMIT, "device": 1}


class Sampler:
    """Nezávislé vzorkování skutečného využití rozpočtů (platné lease v PostgreSQL) po dobu čekání."""

    SQL = text(
        "SELECT count(*), COALESCE(max(p), 0), COALESCE(max(st), 0), COALESCE(max(g), 0), COALESCE(max(d), 0) FROM ("
        "SELECT count(*) OVER (PARTITION BY provider_connection_id) p, count(*) OVER (PARTITION BY store_id) st, "
        "count(*) OVER (PARTITION BY gateway_id) g, count(*) OVER (PARTITION BY device_id) d "
        "FROM hardware_operations WHERE lease_expires_at > now()) x")

    def __init__(self, session_factory):
        self.peak = {"total": 0, "provider": 0, "store": 0, "gateway": 0, "device": 0}
        self.samples = 0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, args=(session_factory,), daemon=True)

    def _run(self, session_factory):
        with session_factory() as session:
            while not self._stop.is_set():
                row = session.execute(self.SQL).one()
                session.rollback()
                for key, value in zip(self.peak, row):
                    self.peak[key] = max(self.peak[key], value)
                self.samples += 1
                time.sleep(0.1)

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, *_exc):
        self._stop.set()
        self._thread.join(timeout=5)


def _snapshot(db, state: dict) -> dict:
    """Stav drillu z PostgreSQL: circuity, operace podle stavu, fyzická odeslání."""
    circuits = {row.scope_key: {"state": row.state, "opened_at": row.opened_at.isoformat() if row.opened_at else None,
                                "open_until": row.open_until.isoformat() if row.open_until else None,
                                "open_count": row.open_count}
                for row in _rows(db, "SELECT scope_key, state, opened_at, open_until, open_count FROM hardware_circuits "
                                     "WHERE tenant_id = :t ORDER BY scope_key", t=state["tenant"])}
    statuses = {f"{row.status}{' (zaparkováno)' if row.parked else ''}": row.n for row in _rows(
        db, "SELECT status, (status = 'WAITING_CONNECTIVITY' AND next_attempt_at IS NULL) AS parked, count(*) n "
            "FROM hardware_operations WHERE tenant_id = :t GROUP BY 1, 2 ORDER BY 1", t=state["tenant"])}
    attempts = _rows(db, "SELECT count(*) FILTER (WHERE a.attempt_kind = 'SUBMIT' AND a.send_boundary_at IS NOT NULL), "
                         "count(DISTINCT a.operation_id) FROM hardware_operation_attempts a WHERE a.tenant_id = :t",
                     t=state["tenant"])[0]
    return {"circuits": circuits, "operations": statuses, "physical_submits": attempts[0], "released_operations": attempts[1]}


def _submit_counts(db, ids: list) -> Counter:
    return Counter({row.operation_id: row.n for row in _rows(
        db, "SELECT operation_id, count(*) n FROM hardware_operation_attempts WHERE operation_id = ANY(:ids) "
            "AND attempt_kind = 'SUBMIT' AND send_boundary_at IS NOT NULL GROUP BY 1", ids=ids)})


def _wait_confirmed(db, ids: list, seconds: float) -> int:
    deadline = time.monotonic() + seconds
    confirmed = 0
    while time.monotonic() < deadline:
        confirmed = _rows(db, "SELECT count(*) FROM hardware_operations WHERE id = ANY(:ids) AND status = 'CONFIRMED'", ids=ids)[0][0]
        if confirmed == len(ids):
            break
        time.sleep(1)
    return confirmed


def _purge_drill_tenants(db) -> int:
    tenants = [row[0] for row in _rows(db, "SELECT id FROM tenants WHERE slug LIKE :p", p=f"{PREFIX}%")]
    purge(db, tenants)
    return len(tenants)


# ------------------------------------------------------------------------------------------- fáze

def prepare() -> None:
    db, settings = _open()
    stale = _purge_drill_tenants(db)
    if stale:
        print(f"[drill] uklizeno {stale} zbylých drill tenantů z dřívějšího běhu", flush=True)
    topology = seed_topology(db, stores=4, gateways_per_store=2, prefix=PREFIX)
    db.execute(text("UPDATE tenants SET is_active = false WHERE id = :t"), {"t": topology.tenant_id})
    db.commit()
    blocked = [topology.gateways[topology.store_ids[0]][0], topology.gateways[topology.store_ids[1]][0]]
    healthy_gateways = [gateway for gateway in topology.gateway_ids if gateway not in blocked]
    now = utcnow()
    keys = [open_circuit(db, topology, gateway_id=gateway, open_for=3600.0, now=now) for gateway in blocked]
    parked = seed_operations(db, topology, per_gateway=PARKED_PER_GATEWAY, gateways=blocked, parked=True)
    healthy = seed_operations(db, topology, per_gateway=HEALTHY_PER_GATEWAY, gateways=healthy_gateways,
                              due=now + timedelta(seconds=8))   # splatné, až je simulátor připravený
    # Syntetická zařízení musí simulátor znát (jinak DEVICE_NOT_FOUND): veřejná řídicí metoda je založí.
    from app.adapters.esl.registry import get_adapter

    simulator = get_adapter("simulator")
    for (hardware_id,) in _rows(db, "SELECT hardware_id FROM esl_devices WHERE tenant_id = :t", t=str(topology.tenant_id)):
        simulator.set_online(hardware_id, True, connection_id=topology.provider_id)
    for gateway in healthy_gateways:   # v2: příkaz je zpracován hned, odpověď "letí" INFLIGHT_LATENCY_MS
        simulator.set_gateway_latency(topology.provider_id, gateway, INFLIGHT_LATENCY_MS)
    info = _redis(settings).info("server")
    state = {
        "tenant": str(topology.tenant_id), "provider": str(topology.provider_id), "blocked_gateways": blocked,
        "circuit_keys": keys, "parked": parked, "healthy": healthy, "healthy_gateways": healthy_gateways,
        "redis_run_id": info["run_id"], "redis_dbsize": _redis(settings).dbsize(), "prepared_at": now.isoformat(),
    }
    state["before"] = _snapshot(db, state)
    _save(state)
    print(f"[drill] PŘED restartem: redis run_id={info['run_id'][:12]} uptime={info['uptime_in_seconds']}s "
          f"klíčů={state['redis_dbsize']}", flush=True)
    print(f"[drill] PŘED restartem: {json.dumps(state['before'], ensure_ascii=False)}", flush=True)
    print(f"[drill] limity: {_limits(settings)}  tick={settings.HW_DISPATCH_TICK_SECONDS}s "
          f"náběh={settings.HW_DISPATCH_RAMP_SECONDS}s", flush=True)
    db.close()


def inflight() -> None:
    """v2: počká, až jsou operace V LETU (uvolněné dispatcherem i SUBMITTED u workeru), a vypíše stav — hned
    potom host Redis ZASTAVÍ. Bez operací v letu drill nepokračuje (jinak by výpadek nic neověřil)."""
    db, _settings = _open()
    state = _load()
    deadline, row = time.monotonic() + 60, None
    while time.monotonic() < deadline:
        row = _rows(db, "SELECT count(*) FILTER (WHERE status = 'SUBMITTED' AND lease_expires_at > now()) AS submitted, "
                        "count(*) FILTER (WHERE status <> 'SUBMITTED' AND lease_expires_at > now()) AS released, "
                        "count(*) FILTER (WHERE status = 'CONFIRMED') AS confirmed FROM hardware_operations WHERE id = ANY(:ids)",
                    ids=state["healthy"])[0]
        if row.submitted >= 2 and row.released >= 1:
            break
        time.sleep(0.05)
    print(f"[drill] V LETU těsně před stopem Redis: SUBMITTED (u workeru)={row.submitted}, uvolněné (lease dispatcheru)={row.released}, "
          f"už potvrzené={row.confirmed}, celkem zdravých={len(state['healthy'])}", flush=True)
    state["inflight"] = {"submitted": row.submitted, "released": row.released}
    _save(state)
    db.close()
    if not (row.submitted >= 2 and row.released >= 1):
        raise DrillFailed("[drill] inflight: FAIL — v okamžiku stopu nejsou operace v letu")
    print("[drill] inflight: PASS", flush=True)


def outage() -> None:
    """v2: Redis je DOLE. Ověří nedostupnost, provede tick dispatcheru se skutečným zveřejněním do Celery
    (publish během výpadku selže -> lease se vrátí, operace zůstávají v PostgreSQL) a vypíše stav."""
    db, settings = _open()
    from app.hardware.dispatch import DispatchLimits
    from app.services.hardware_dispatcher import dispatch_tick
    from app.services.hardware_operation_service import enqueue_dispatched_operation

    state, failures = _load(), []
    try:
        _redis(settings).ping()
        reachable = True
    except Exception:  # noqa: BLE001
        reachable = False
    _check(not reachable, "Redis je během výpadku skutečně nedostupný", failures)
    limits = DispatchLimits(global_limit=settings.HW_DISPATCH_GLOBAL_LIMIT, provider_limit=settings.HW_DISPATCH_PROVIDER_LIMIT,
                            store_limit=settings.HW_DISPATCH_STORE_LIMIT, gateway_limit=settings.HW_DISPATCH_GATEWAY_LIMIT)
    started = time.monotonic()
    result = dispatch_tick(db, enqueue_dispatched_operation, limits=limits)
    print(f"[drill] tick během výpadku: uvolněno {len(result.released)}, zveřejněno {result.published}, publish selhal "
          f"{result.publish_failed} ({time.monotonic() - started:.1f} s)", flush=True)
    _check(len(result.released) >= 1 and result.publish_failed == len(result.released) and result.published == 0,
           "publish během výpadku selhal pro všechny uvolněné operace (nic se neztratilo v brokeru)", failures)
    leased = _rows(db, "SELECT count(*) FROM hardware_operations WHERE id = ANY(:ids) AND lease_token IS NOT NULL",
                   ids=[operation_id for operation_id, _token in result.released])[0][0]
    _check(leased == 0, f"lease operací, jejichž zveřejnění selhalo, je vrácen ({leased} drží lease)", failures)
    after = _snapshot(db, state)
    print(f"[drill] BĚHEM výpadku: {json.dumps(after, ensure_ascii=False)}", flush=True)
    _check(after["circuits"] == state["before"]["circuits"], "OPEN circuity jsou během výpadku beze změny (PostgreSQL)", failures)
    db.close()
    _exit("outage", failures)

def verify() -> None:
    db, settings = _open()
    from app.db.session import SessionLocal

    state, failures = _load(), []
    info = _redis(settings).info("server")
    print(f"[drill] PO restartu: redis run_id={info['run_id'][:12]} uptime={info['uptime_in_seconds']}s "
          f"klíčů={_redis(settings).dbsize()}", flush=True)
    _check(info["run_id"] != state["redis_run_id"], "Redis je po restartu NOVÝ proces (jiné run_id)", failures)
    with Sampler(SessionLocal) as sampler:
        confirmed = _wait_confirmed(db, state["healthy"], 420)
        time.sleep(2 * settings.HW_DISPATCH_TICK_SECONDS + 1)      # ještě dva ticky nad otevřenými circuity
    after = _snapshot(db, state)
    print(f"[drill] PO restartu:  {json.dumps(after, ensure_ascii=False)}", flush=True)
    _check(confirmed == len(state["healthy"]),
           f"dispatcher po restartu pokračuje: zdravá fronta doručena {confirmed}/{len(state['healthy'])}", failures)
    _check(after["circuits"] == state["before"]["circuits"],
           "circuity jsou po restartu beze změny (OPEN, stejné opened_at / open_until) — stav je v PostgreSQL", failures)
    parked = _rows(db, "SELECT count(*) FILTER (WHERE status = 'WAITING_CONNECTIVITY' AND next_attempt_at IS NULL "
                       "AND lease_token IS NULL), count(*) FROM hardware_operations WHERE id = ANY(:ids)", ids=state["parked"])[0]
    _check(parked[0] == parked[1] == len(state["parked"]),
           f"WAITING_CONNECTIVITY operace zůstaly trvalé a zaparkované: {parked[0]}/{len(state['parked'])}", failures)
    through_open = sum(_submit_counts(db, state["parked"]).values())
    _check(through_open == 0, f"přes OPEN circuit se neodeslalo nic (fyzických odeslání zaparkovaných: {through_open})", failures)
    submits = _submit_counts(db, state["healthy"])
    accepted = dict(_rows(db, "SELECT operation_id, count(*) FROM hardware_operation_attempts WHERE operation_id = ANY(:ids) "
                              "AND attempt_kind = 'SUBMIT' AND outcome_class IN ('ACCEPTED', 'CONFIRMED') GROUP BY 1", ids=state["healthy"]))
    print(f"[drill] fyzicky přijatých odeslání na operaci: max {max(accepted.values(), default=0)}; pokusů přes hranici odeslání: "
          f"max {max(submits.values(), default=0)} (pokus během výpadku, který k simulátoru nedorazil, se opakuje až po obnově)", flush=True)
    _check(all(accepted.get(operation_id, 0) == 1 for operation_id in state["healthy"]),
           f"zdravé operace: právě JEDNO fyzicky přijaté odeslání na operaci (celkem {sum(accepted.values())})", failures)
    _finish_budget(sampler, settings, failures)
    state["after_restart"] = after
    _save(state)
    db.close()
    _exit("verify", failures)


def recover() -> None:
    db, settings = _open()
    from app.db.session import SessionLocal

    state, failures = _load(), []
    gateways = [str(gateway) for gateway in state["blocked_gateways"]]
    limit = settings.HW_DISPATCH_GATEWAY_LIMIT
    # "Uplynul čas": termín první zkoušky obou circuitů nastal. Nic jiného se nemění — HALF_OPEN, zkoušku,
    # zavření i náběh dělá běžící DEV dispatcher a worker.
    db.execute(text("UPDATE hardware_circuits SET open_until = now() WHERE tenant_id = :t AND state = 'OPEN'"), {"t": state["tenant"]})
    db.commit()
    started = time.monotonic()
    with Sampler(SessionLocal) as sampler:
        confirmed = _wait_confirmed(db, state["parked"], 300)
        time.sleep(2)
    elapsed = time.monotonic() - started
    after = _snapshot(db, state)
    print(f"[drill] PO zotavení: {json.dumps(after, ensure_ascii=False)}", flush=True)
    _check(confirmed == len(state["parked"]), f"všechna čekající práce doručena {confirmed}/{len(state['parked'])}", failures)
    circuits = _rows(db, "SELECT scope_key, state, closed_at, open_count, release_pending FROM hardware_circuits "
                         "WHERE tenant_id = :t ORDER BY scope_key", t=state["tenant"])
    closed = len(circuits) == 2 and all(c.state == "CLOSED" and c.open_count == 0 and not c.release_pending for c in circuits)
    _check(closed, "oba circuity jsou CLOSED (úspěšná zkouška), uvolňování dokončeno", failures)
    if not closed:
        db.close()
        _exit("recover", failures)

    sends = _rows(db, "SELECT o.gateway_id, a.send_boundary_at FROM hardware_operation_attempts a JOIN hardware_operations o "
                      "ON o.id = a.operation_id WHERE a.operation_id = ANY(:ids) AND a.attempt_kind = 'SUBMIT' "
                      "AND a.send_boundary_at IS NOT NULL ORDER BY a.send_boundary_at", ids=state["parked"])
    closed_at = {c.scope_key.split(":", 1)[1]: c.closed_at for c in circuits}
    probes = Counter(str(row.gateway_id) for row in sends if row.send_boundary_at <= closed_at[str(row.gateway_id)])
    _check(all(probes[g] == 1 for g in gateways), f"HALF_OPEN pustil právě JEDNU zkoušku na circuit: {dict(probes)}", failures)

    first_close = min(closed_at.values())
    step = settings.HW_DISPATCH_TICK_SECONDS
    buckets: dict = {}
    for row in sends:
        if row.send_boundary_at > closed_at[str(row.gateway_id)]:
            index = int((row.send_boundary_at - first_close).total_seconds() // step)
            buckets.setdefault(index, Counter())[str(row.gateway_id)] += 1
    timeline = [(index * step, [buckets[index][g] for g in gateways]) for index in sorted(buckets)]
    print(f"[drill] náběh po zavření (s od zavření -> odeslání přes gateway A, B v daném ticku): {timeline}", flush=True)
    per_tick_max = max((max(counts) for _t, counts in timeline), default=0)
    early = sum(sum(counts) for t, counts in timeline if t < 15)
    total_after = sum(sum(counts) for _t, counts in timeline)
    _check(per_tick_max <= limit, f"žádný tick neuvolnil přes gateway víc než její rozpočet ({per_tick_max} <= {limit})", failures)
    _check(early <= max(4, total_after // 4),
           f"žádný nápor: v prvních 15 s po zavření jen {early} z {total_after} odeslání (řízený náběh)", failures)
    duration = (max(row.send_boundary_at for row in sends) - first_close).total_seconds() if sends else 0
    _check(duration >= 3 * step, f"uvolnění je rozložené v čase ({duration:.0f} s, ne jeden tick)", failures)
    cumulative, worst = Counter(), 0
    for _t, counts in timeline:
        for gateway, count in zip(gateways, counts):
            cumulative[gateway] += count
        worst = max(worst, abs(cumulative[gateways[0]] - cumulative[gateways[1]]))
    _check(worst <= max(3, limit // 2), f"férovost: obě prodejny postupují souběžně (největší kumulativní rozdíl {worst})", failures)

    everything = state["parked"] + state["healthy"]
    submits = _submit_counts(db, everything)
    duplicates = [operation_id for operation_id, count in submits.items() if count != 1]
    _check(not duplicates and len(submits) == len(everything),
           f"právě jedno fyzické odeslání na každou operaci drillu: {sum(submits.values())} odeslání / {len(everything)} operací, "
           f"duplicit {len(duplicates)}", failures)
    accepted_twice = _rows(db, "SELECT count(*) FROM (SELECT operation_id, generation FROM hardware_operation_attempts "
                               "WHERE tenant_id = :t AND attempt_kind = 'SUBMIT' AND outcome_class IN ('ACCEPTED', 'CONFIRMED') "
                               "GROUP BY 1, 2 HAVING count(*) > 1) x", t=state["tenant"])[0][0]
    _check(accepted_twice == 0, f"žádná operace nebyla fyzicky přijata dvakrát ({accepted_twice})", failures)
    leftovers = _rows(db, "SELECT count(*) FROM hardware_operations WHERE tenant_id = :t AND (status <> 'CONFIRMED' "
                          "OR lease_token IS NOT NULL)", t=state["tenant"])[0][0]
    _check(leftovers == 0, f"nic nezůstalo rozpracované ani ztracené ({leftovers})", failures)
    _finish_budget(sampler, settings, failures)
    print(f"[drill] souhrn: WAITING_CONNECTIVITY před restartem={len(state['parked'])}, uvolněných operací={after['released_operations']}, "
          f"fyzických odeslání={after['physical_submits']}, duplicit={len(duplicates)}, zotavení trvalo {elapsed:.0f} s", flush=True)
    db.close()
    _exit("recover", failures)


def cleanup() -> None:
    db, settings = _open()
    try:
        state = _load()
        client, removed = _redis(settings), 0
        for key in client.scan_iter(match=f"esl:simulator:*{state['provider']}*", count=1000):
            removed += client.delete(key)
        print(f"[drill] simulátor: smazáno {removed} klíčů syntetických zařízení", flush=True)
    except FileNotFoundError:
        pass
    count = _purge_drill_tenants(db)
    left = _rows(db, "SELECT (SELECT count(*) FROM tenants WHERE slug LIKE :p), "
                     "(SELECT count(*) FROM hardware_circuits WHERE state <> 'CLOSED')", p=f"{PREFIX}%")[0]
    print(f"[drill] úklid: smazáno {count} drill tenantů; zbývá drill tenantů={left[0]}, ne-CLOSED circuitů v DEV={left[1]}", flush=True)
    db.close()


def _finish_budget(sampler: Sampler, settings, failures: list) -> None:
    limits = _limits(settings)
    _check(all(sampler.peak[key] <= limits[key] for key in limits) and sampler.samples > 0,
           f"rozpočty dodrženy — maxima aktivních {sampler.peak} (vzorků {sampler.samples}) vs. limity {limits}", failures)


def _exit(phase: str, failures: list) -> None:
    if failures:
        print(f"[drill] {phase}: FAIL ({len(failures)})", flush=True)
        raise DrillFailed(1)
    print(f"[drill] {phase}: PASS", flush=True)


if __name__ == "__main__":
    phases = {"prepare": prepare, "inflight": inflight, "outage": outage, "verify": verify, "recover": recover, "cleanup": cleanup}
    if len(sys.argv) != 2 or sys.argv[1] not in phases:
        raise SystemExit(f"použití: python -m perf.redis_restart_drill {{{'|'.join(phases)}}}")
    phases[sys.argv[1]]()
