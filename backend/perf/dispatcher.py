"""
8A-2B-7: benchmark VÝBĚRU dispatcheru (NEPRODUKČNÍ) + pomocníci pro založení syntetické fronty.

Měří se jen dispatcher — kandidátní dotaz, tick, počet SQL, férovost, rozpočty a počet zpráv, které by
odešly executoru. ŽÁDNÝ hardware se neosloví: uvolněné operace se místo provedení jen zaznamenají a
"dokončí" jedním UPDATE (jako by executor doběhl).

    docker compose -p esl-bench -f docker-compose.bench.yml run --rm bench-runner \
        python -m perf.dispatcher scale --operations 50000 --stores 150 --gateways 3
    ... python -m perf.dispatcher fairness --stores 150 --per-store 6 --global-limit 10
    ... python -m perf.dispatcher herd --operations 10000
    ... python -m perf.dispatcher explain

`seed_topology` / `seed_operations` / `complete` používají i testy (tests/test_8a2b7_dispatcher.py) —
samy o sobě žádnou pojistku nepotřebují (zapisují jen do DB, kterou jim volající předá); příkazová
řádka běží výhradně přes `perf.run.open_db()` (fail-closed mimo benchmark stack).
"""
from __future__ import annotations

import argparse
import json
import statistics
import time
import uuid
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

from sqlalchemy import bindparam, event, text
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.dialects.postgresql import UUID as PG_UUID

_UUIDS = ARRAY(PG_UUID(as_uuid=True))


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


@dataclass
class Topology:
    tenant_id: uuid.UUID
    provider_id: uuid.UUID
    store_ids: list = field(default_factory=list)
    gateways: dict = field(default_factory=dict)    # store_id -> [gateway_id, ...]

    @property
    def gateway_ids(self) -> list:
        return [gateway for gateways in self.gateways.values() for gateway in gateways]


def seed_topology(db, *, stores: int, gateways_per_store: int = 1, tenant_id=None, provider_id=None,
                  provider_limits: dict | None = None, prefix: str = "bench-") -> Topology:
    """Tenant (když není zadán), provider connection (když není zadána), prodejny a jejich gateway."""
    tag = uuid.uuid4().hex[:8]
    if tenant_id is None:
        tenant_id = uuid.uuid4()
        db.execute(text("INSERT INTO tenants (id, name, slug, is_active) VALUES (:id, :name, :slug, true)"),
                   {"id": tenant_id, "name": f"{prefix}dispatch {tag}", "slug": f"{prefix}dispatch-{tag}"})
    if provider_id is None:
        provider_id = uuid.uuid4()
        db.execute(text(
            "INSERT INTO esl_provider_connections (id, tenant_id, name, adapter_key, connection_mode, config, admin_state, "
            "limits, circuit_state) VALUES (:id, :tenant, :name, 'simulator', 'SIMULATED', '{}'::jsonb, 'ENABLED', "
            "CAST(:limits AS jsonb), 'CLOSED')"),
            {"id": provider_id, "tenant": tenant_id, "name": f"dispatch-{tag}", "limits": json.dumps(provider_limits or {})})
    topology = Topology(tenant_id, provider_id)
    store_rows, gateway_rows = [], []
    for index in range(stores):
        store_id = uuid.uuid4()
        topology.store_ids.append(store_id)
        store_rows.append({"id": store_id, "tenant": tenant_id, "name": f"S{index:03d}-{tag}"})
        topology.gateways[store_id] = []
        for number in range(gateways_per_store):
            gateway_id = uuid.uuid4()
            topology.gateways[store_id].append(gateway_id)
            gateway_rows.append({"id": gateway_id, "tenant": tenant_id, "store": store_id, "provider": provider_id,
                                 "name": f"G{number}-{tag}"})
    db.execute(text("INSERT INTO stores (id, tenant_id, name, address, city, postal_code, is_active) "
                    "VALUES (:id, :tenant, :name, '', '', '', true)"), store_rows)
    db.execute(text(
        "INSERT INTO gateways (id, tenant_id, store_id, provider_connection_id, name, kind, lifecycle_status, health_status, "
        "reported_capabilities, attributes, reported_metrics) VALUES (:id, :tenant, :store, :provider, :name, "
        "'DEDICATED_GATEWAY', 'ACTIVE', 'UNKNOWN', '{}'::jsonb, '{}'::jsonb, '{}'::jsonb)"), gateway_rows)
    db.commit()
    return topology


_SEED_OPERATIONS = text("""
WITH g AS (SELECT id, store_id FROM gateways WHERE id = ANY(:gateways)),
d AS (
    INSERT INTO esl_devices (id, tenant_id, hardware_id, manufacturer, model, adapter_type, display_colors, capabilities,
                             status, sync_status, applied_promo, store_id, provider_connection_id, gateway_id)
    SELECT gen_random_uuid(), :tenant, 'DSP-' || substr(md5(g.id::text || n::text || :tag), 1, 24), 'Bench', 'B',
           'simulator', '[]'::jsonb, '{}'::jsonb, 'UNKNOWN', 'UNKNOWN', false, g.store_id, :provider, g.id
    FROM g CROSS JOIN generate_series(1, :per_gateway) n
    RETURNING id, store_id, gateway_id
)
INSERT INTO hardware_operations (id, tenant_id, store_id, provider_connection_id, gateway_id, device_id, kind,
                                 semantics_class, status, priority, idempotency_key, next_attempt_at, failure_class, created_at)
SELECT gen_random_uuid(), :tenant, d.store_id, :provider, d.gateway_id, d.id, :kind, 'COMMAND', :status, :priority,
       md5(d.id::text), CAST(:due AS timestamptz), CAST(:failure_class AS varchar), CAST(:created AS timestamptz)
FROM d
RETURNING id
""").bindparams(bindparam("gateways", type_=_UUIDS))


def seed_operations(db, topology: Topology, *, per_gateway: int, gateways: list | None = None, status: str = "QUEUED",
                    priority: int = 20, due: datetime | None = None, parked: bool = False, kind: str = "IDENTIFY",
                    created: datetime | None = None) -> list:
    """Na každou gateway `per_gateway` zařízení a ke každému jednu čekající operaci. `parked` = WAITING_CONNECTIVITY
    bez termínu (za otevřeným circuitem). Vrací ID operací."""
    now = utcnow()
    if parked:
        status, due = "WAITING_CONNECTIVITY", None
    elif due is None:
        due = now - timedelta(seconds=1)
    rows = db.execute(_SEED_OPERATIONS, {
        "gateways": gateways if gateways is not None else topology.gateway_ids, "tenant": topology.tenant_id,
        "provider": topology.provider_id, "per_gateway": per_gateway, "kind": kind, "status": status, "priority": priority,
        "due": due, "tag": uuid.uuid4().hex, "created": created or now,
        "failure_class": "UNREACHABLE" if status == "WAITING_CONNECTIVITY" else None,
    }).all()
    db.commit()
    return [row.id for row in rows]


_COMPLETE = text(
    "UPDATE hardware_operations SET status = 'CONFIRMED', finished_at = now(), confirmed_at = now(), next_attempt_at = NULL, "
    "lease_token = NULL, lease_owner = NULL, lease_expires_at = NULL WHERE id = ANY(:ids)"
).bindparams(bindparam("ids", type_=_UUIDS))


def complete(db, operation_ids) -> None:
    """Jako by executor uvolněné operace úspěšně dokončil (uvolní jejich sloty)."""
    ids = list(operation_ids)
    if ids:
        db.execute(_COMPLETE, {"ids": ids})
        db.commit()


_PURGE_TABLES = ("gateway_health_transitions", "system_events", "hardware_circuits", "hardware_operation_attempts",
                 "hardware_operations", "esl_devices", "gateways",
                 "stores", "esl_provider_connections")


def purge(db, tenant_ids) -> None:
    """Smaže syntetická data tenantů založených `seed_topology` (zařízení bez produktu by jinak zatěžovala
    každý další běh, který prochází všechna zařízení — poll, reconciliace)."""
    ids = list(tenant_ids)
    if not ids:
        return
    for table in _PURGE_TABLES:
        db.execute(text(f"DELETE FROM {table} WHERE tenant_id = ANY(:ids)").bindparams(bindparam("ids", type_=_UUIDS)), {"ids": ids})
    db.execute(text("DELETE FROM tenants WHERE id = ANY(:ids)").bindparams(bindparam("ids", type_=_UUIDS)), {"ids": ids})
    db.commit()


def open_circuit(db, topology: Topology, *, gateway_id=None, store_id=None, state: str = "OPEN", open_for: float = 3600.0,
                 now: datetime | None = None) -> str:
    """Založí circuit rozsahu rovnou v daném stavu (bez simulace selhání). Vrací klíč rozsahu."""
    now = now or utcnow()
    if gateway_id is not None:
        store_id = next(store for store, gateways in topology.gateways.items() if gateway_id in gateways)
        scope, key = "GATEWAY", f"GATEWAY:{gateway_id}"
    elif store_id is not None:
        scope, key = "STORE", f"STORE:{topology.provider_id}:{store_id}"
    else:
        scope, key = "PROVIDER_CONNECTION", f"PROVIDER_CONNECTION:{topology.provider_id}"
    db.execute(text(
        "INSERT INTO hardware_circuits (id, tenant_id, scope_type, scope_key, provider_connection_id, store_id, gateway_id, "
        "state, reason, opened_at, open_until, open_count) VALUES (gen_random_uuid(), :tenant, :scope, :key, :provider, "
        ":store, :gateway, :state, 'BENCH', :now, :until, 1) "
        "ON CONFLICT (scope_key) DO UPDATE SET state = EXCLUDED.state, opened_at = EXCLUDED.opened_at, "
        "open_until = EXCLUDED.open_until, open_count = 1, probe_operation_id = NULL, probe_expires_at = NULL, "
        "release_pending = false, ramp_until = NULL"),
        {"tenant": topology.tenant_id, "scope": scope, "key": key, "provider": topology.provider_id, "store": store_id,
         "gateway": gateway_id, "state": state, "now": now, "until": now + timedelta(seconds=open_for)})
    db.commit()
    return key


class SqlCount:
    """Počet SQL příkazů a jejich text v bloku `with`."""

    def __init__(self, engine):
        self.engine, self.statements = engine, []

    def _before(self, _conn, _cursor, statement, _parameters, _context, _executemany):
        self.statements.append(statement)

    def __enter__(self):
        event.listen(self.engine, "before_cursor_execute", self._before)
        return self

    def __exit__(self, *_exc):
        event.remove(self.engine, "before_cursor_execute", self._before)

    @property
    def count(self) -> int:
        return len(self.statements)


def active_usage(db, now: datetime) -> dict:
    """Skutečné využití rozpočtů z PostgreSQL (platné lease) — nezávislá kontrola invariantů."""
    row = db.execute(text(
        "SELECT count(*) AS total, "
        "COALESCE((SELECT max(c) FROM (SELECT count(*) c FROM hardware_operations WHERE lease_expires_at > :now "
        "  GROUP BY provider_connection_id) p), 0) AS provider, "
        "COALESCE((SELECT max(c) FROM (SELECT count(*) c FROM hardware_operations WHERE lease_expires_at > :now "
        "  GROUP BY store_id) s), 0) AS store, "
        "COALESCE((SELECT max(c) FROM (SELECT count(*) c FROM hardware_operations WHERE lease_expires_at > :now "
        "  AND gateway_id IS NOT NULL GROUP BY gateway_id) g), 0) AS gateway, "
        "COALESCE((SELECT max(c) FROM (SELECT count(*) c FROM hardware_operations WHERE lease_expires_at > :now "
        "  GROUP BY device_id) d), 0) AS device "
        "FROM hardware_operations WHERE lease_expires_at > :now"), {"now": now}).one()
    db.rollback()
    return dict(row._mapping)


# ============================================================================ benchmark (jen bench stack)

def _limits(args):
    from app.hardware.dispatch import DispatchLimits
    return DispatchLimits(
        global_limit=args.global_limit, provider_limit=args.provider_limit, store_limit=args.store_limit,
        gateway_limit=args.gateway_limit, verify_limit=args.global_limit, maintenance_share=1.0, aging_seconds=0,
    )


def _percentile(values: list, fraction: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(len(ordered) * fraction))] if ordered else 0.0


def _run_ticks(db, engine, limits, *, ticks: int, hold: int = 1, start: datetime | None = None, step: float = 5.0,
               policy=None, config=None) -> dict:
    """`ticks` ticků; operace uvolněná v ticku T se "dokončí" před tickem T + `hold`. Zprávy executoru se
    jen počítají."""
    from app.services import hardware_dispatcher
    from app.services.hardware_dispatcher import dispatch_tick

    # 8A-SCALE-1F: "hlavy řad" nahradilo čtení řad prodejen za kurzorem (skip-scan ix_hardware_operations_fair);
    # klíč výsledku `candidate_heads_ms` zůstává kvůli srovnání s dřívějšími běhy. Harness běží i proti kódu PŘED
    # změnou (varianty P / B / H v perf gate) — ten má ještě `_HEADS`.
    old_heads = getattr(hardware_dispatcher, "_HEADS", None)
    lanes_params = {"skip_stores": [], "skip_lanes": [], "after": uuid.UUID(int=0), "low": uuid.UUID(int=0),
                    "high": uuid.UUID(int=2 ** 128 - 1), "limit": 3 * limits.global_limit // 2 + 8}
    now = start or utcnow()
    tasks, per_store, in_flight, per_tick, violations = [], Counter(), [], [], []
    tick_ms, heads_ms, sql = [], [], []
    stores_of = {}
    for tick in range(ticks):
        if len(in_flight) >= hold:
            complete(db, in_flight.pop(0))
        started = time.perf_counter()
        if old_heads is not None:
            db.execute(old_heads, {"now": now}).all()
        else:
            for group in [row[0] for row in db.execute(hardware_dispatcher._GROUPS)]:
                db.execute(hardware_dispatcher._LANES, {**lanes_params, "g": group}).all()
        heads_ms.append((time.perf_counter() - started) * 1000)
        db.rollback()
        with SqlCount(engine) as counter:
            started = time.perf_counter()
            result = dispatch_tick(db, lambda operation_id, token: tasks.append(operation_id), now=now, limits=limits,
                                   policy=policy, config=config)
            tick_ms.append((time.perf_counter() - started) * 1000)
        sql.append(counter.count)
        released = [operation_id for operation_id, _token in result.released]
        in_flight.append(released)
        per_tick.append(len(released))
        for decision in result.decisions:
            if decision.released:
                stores_of[decision.candidate.id] = decision.candidate.store_id
                per_store[decision.candidate.store_id] += 1
        usage = active_usage(db, now)
        if (usage["total"] > limits.global_limit or usage["provider"] > limits.provider_limit
                or usage["store"] > limits.store_limit or usage["gateway"] > limits.gateway_limit or usage["device"] > 1):
            violations.append({"tick": tick, **usage})
        now += timedelta(seconds=step)
    for released in in_flight:
        complete(db, released)
    return {
        "ticks": ticks, "celery_tasks": len(tasks), "released_per_tick": {"min": min(per_tick), "max": max(per_tick),
                                                                          "mean": round(statistics.mean(per_tick), 2)},
        "tick_ms": {"median": round(statistics.median(tick_ms), 2), "p95": round(_percentile(tick_ms, 0.95), 2),
                    "max": round(max(tick_ms), 2)},
        "candidate_heads_ms": {"median": round(statistics.median(heads_ms), 2), "p95": round(_percentile(heads_ms, 0.95), 2)},
        "sql_per_tick": {"min": min(sql), "max": max(sql), "median": statistics.median(sql)},
        "budget_violations": violations, "per_store": per_store,
    }


def _distribution(per_store: Counter, store_ids: list) -> dict:
    counts = [per_store.get(store_id, 0) for store_id in store_ids]
    return {"stores": len(counts), "min": min(counts), "max": max(counts), "median": statistics.median(counts),
            "starved": sum(1 for count in counts if count == 0)}


def _reset(db) -> None:
    """Čistý stůl mezi scénáři: nic otevřeného z předchozího běhu, žádné circuity, kurzor na začátku."""
    db.execute(text(
        "UPDATE hardware_operations SET status = 'CANCELLED', finished_at = now(), next_attempt_at = NULL, lease_token = NULL, "
        "lease_owner = NULL, lease_expires_at = NULL WHERE status NOT IN ('CONFIRMED', 'FAILED', 'CANCELLED', 'SUPERSEDED', 'EXPIRED')"))
    db.execute(text("DELETE FROM hardware_circuits"))
    db.execute(text("UPDATE hardware_dispatcher_state SET store_cursor = NULL"))
    if db.execute(text("SELECT to_regclass('hardware_dispatch_cursors')")).scalar() is not None:
        db.execute(text("DELETE FROM hardware_dispatch_cursors"))     # 8A-SCALE-1F: kurzor rotace je na skupinu rozpočtu
    db.commit()


def scenario_scale(db, engine, args) -> dict:
    _reset(db)
    topology = seed_topology(db, stores=args.stores, gateways_per_store=args.gateways)
    per_gateway = max(1, args.operations // (args.stores * args.gateways))
    started = time.perf_counter()
    operations = seed_operations(db, topology, per_gateway=per_gateway)
    seed_seconds = time.perf_counter() - started
    db.execute(text("ANALYZE hardware_operations"))
    db.commit()
    measured = _run_ticks(db, engine, _limits(args), ticks=args.ticks)
    per_store = measured.pop("per_store")
    return {"scenario": "scale", "operations": len(operations), "stores": args.stores, "gateways_per_store": args.gateways,
            "seed_seconds": round(seed_seconds, 2), **measured,
            "fairness": _distribution(per_store, topology.store_ids)}


def scenario_fairness(db, engine, args) -> dict:
    _reset(db)
    topology = seed_topology(db, stores=args.stores, gateways_per_store=1)
    seed_operations(db, topology, per_gateway=args.per_store)
    # Jedna prodejna s řádově větší frontou než všechny ostatní dohromady.
    seed_operations(db, topology, per_gateway=args.per_store * args.stores * 2, gateways=topology.gateways[topology.store_ids[0]])
    db.execute(text("ANALYZE hardware_operations"))
    db.commit()
    measured = _run_ticks(db, engine, _limits(args), ticks=args.ticks)
    per_store = measured.pop("per_store")
    return {"scenario": "fairness", "per_store_backlog": args.per_store, "hog_backlog": args.per_store * args.stores * 2,
            **measured, "fairness": _distribution(per_store, topology.store_ids),
            "hog_dispatched": per_store.get(topology.store_ids[0], 0)}


def scenario_herd(db, engine, args) -> dict:
    from app.hardware.dispatch import CircuitPolicy
    from app.services.hardware_dispatcher import TickConfig

    _reset(db)
    topology = seed_topology(db, stores=args.stores, gateways_per_store=args.gateways)
    per_gateway = max(1, args.operations // (args.stores * args.gateways))
    operations = seed_operations(db, topology, per_gateway=per_gateway, parked=True)
    start = utcnow()
    open_circuit(db, topology, state="OPEN", open_for=30.0, now=start)   # celá connection za otevřeným circuitem
    db.execute(text("ANALYZE hardware_operations"))
    db.commit()
    limits = _limits(args)
    policy = CircuitPolicy(ramp_seconds=args.ramp_seconds, jitter_seconds=args.jitter_seconds, open_seconds=30.0)
    # 8A-SCALE-1F: pevnou dávku uvolnění (--reconnect-batch) nahradil náběh (ramp_rate circuitu); argument zůstává
    # kvůli kompatibilitě příkazové řádky a nepoužívá se.
    try:
        config = TickConfig(reconnect_batch=args.reconnect_batch, jitter_seconds=args.jitter_seconds)   # kód před 1F
    except TypeError:
        config = TickConfig(jitter_seconds=args.jitter_seconds)
    while_open = _run_ticks(db, engine, limits, ticks=3, start=start, policy=policy, config=config)
    # Circuit dozrál: HALF_OPEN -> jedna zkouška -> "úspěch" -> CLOSED s náběhem.
    probe_time = start + timedelta(seconds=45)
    from app.services.hardware_dispatcher import dispatch_tick
    probe_tasks = []
    probe = dispatch_tick(db, lambda operation_id, token: probe_tasks.append(operation_id), now=probe_time, limits=limits,
                          policy=policy, config=config)
    closed_at = probe_time + timedelta(seconds=1)
    db.execute(text(
        "UPDATE hardware_circuits SET state = 'CLOSED', open_count = 0, open_until = NULL, probe_operation_id = NULL, "
        "probe_expires_at = NULL, closed_at = :now, ramp_until = :ramp, release_pending = true, last_success_at = :now"),
        {"now": closed_at, "ramp": closed_at + timedelta(seconds=args.ramp_seconds)})
    db.commit()
    complete(db, probe_tasks)
    ramp = []
    now, tasks, remaining, ticks = closed_at, 0, len(operations) - len(probe_tasks), 0
    in_flight = []
    while remaining > 0 and ticks < args.max_ticks:
        if in_flight:
            complete(db, in_flight.pop(0))
        result = dispatch_tick(db, lambda operation_id, token: None, now=now, limits=limits, policy=policy, config=config)
        released = [operation_id for operation_id, _token in result.released]
        in_flight.append(released)
        usage = active_usage(db, now)
        ramp.append({"t": round((now - closed_at).total_seconds(), 1), "unparked": result.reconnect_released,
                     "released": len(released), "active": usage["total"]})
        tasks += len(released)
        remaining -= len(released)
        ticks += 1
        now += timedelta(seconds=5)
    for released in in_flight:
        complete(db, released)
    return {
        "scenario": "herd", "waiting_operations": len(operations), "tasks_while_open": while_open["celery_tasks"],
        "probe_tasks": len(probe_tasks), "probes_chosen": probe.probes, "ticks_to_drain": ticks, "remaining": remaining,
        "max_released_in_one_tick": max(row["released"] for row in ramp), "max_active": max(row["active"] for row in ramp),
        "max_unparked_in_one_tick": max(row["unparked"] for row in ramp), "first_ticks": ramp[:16],
        "global_limit": limits.global_limit,
    }


_EXPLAIN = {
    "lease_recovery": ("SELECT id FROM hardware_operations WHERE lease_expires_at IS NOT NULL AND lease_expires_at <= :now "
                       "ORDER BY lease_expires_at LIMIT 200 FOR UPDATE SKIP LOCKED"),
    "budget_lookup_active": "SELECT id, store_id, gateway_id FROM hardware_operations WHERE lease_expires_at IS NOT NULL AND lease_expires_at > :now",
    "circuit_lookup": ("SELECT * FROM hardware_circuits WHERE state <> 'CLOSED' OR release_pending OR throttled_until IS NOT NULL "
                       "OR ramp_until IS NOT NULL"),
    "waiting_connectivity_release": (
        "SELECT o.id FROM hardware_operations o WHERE o.status = 'WAITING_CONNECTIVITY' AND o.next_attempt_at IS NULL "
        "AND o.provider_connection_id = :provider AND o.store_id = :store AND o.gateway_id = :gateway "
        "ORDER BY o.priority, o.created_at LIMIT 50 FOR UPDATE SKIP LOCKED"),
}


def scenario_explain(db, engine, args) -> dict:
    from app.services.hardware_dispatcher import _CANDIDATES, _LANES

    row = db.execute(text("SELECT provider_connection_id, store_id, gateway_id, priority FROM hardware_operations "
                          "WHERE gateway_id IS NOT NULL ORDER BY created_at DESC LIMIT 1")).first()
    now = utcnow()
    plans = {}

    def explain(name, statement, params):
        plans[name] = [line[0] for line in db.execute(text("EXPLAIN (ANALYZE, BUFFERS) " + statement), params)]
        db.rollback()

    explain("eligible_lanes_after_cursor",
            str(_LANES).replace(":skip_stores", "CAST('{}' AS uuid[])").replace(":skip_lanes", "CAST('{}' AS uuid[])"),
            {"g": row.provider_connection_id, "after": uuid.UUID(int=0), "low": uuid.UUID(int=0),
             "high": uuid.UUID(int=2 ** 128 - 1), "limit": 158})
    explain("eligible_candidates_priority_retry_due",
            str(_CANDIDATES).replace(":lanes", "CAST(:lanes AS uuid[])").replace(":priorities", "CAST(:priorities AS smallint[])")
            .replace(":busy_devices", "CAST('{}' AS uuid[])").replace(":verifies", "CAST(:verifies AS boolean[])"),
            {"lanes": "{" + str(row.gateway_id) + "}", "priorities": "{" + str(row.priority) + "}", "verifies": "{false}",
             "now": now, "k": 5, "g": row.provider_connection_id})
    for name, statement in _EXPLAIN.items():
        explain(name, statement, {"now": now, "provider": row.provider_connection_id, "store": row.store_id,
                                  "gateway": row.gateway_id})
    return {"scenario": "explain", "plans": plans}


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="scenario", required=True)

    def common(p):
        p.add_argument("--stores", type=int, default=150)
        p.add_argument("--gateways", type=int, default=3)
        p.add_argument("--ticks", type=int, default=40)
        p.add_argument("--global-limit", type=int, default=100)
        p.add_argument("--provider-limit", type=int, default=100)
        p.add_argument("--store-limit", type=int, default=4)
        p.add_argument("--gateway-limit", type=int, default=2)

    scale = sub.add_parser("scale")
    common(scale)
    scale.add_argument("--operations", type=int, default=10000)
    scale.set_defaults(func=scenario_scale)
    fairness = sub.add_parser("fairness")
    common(fairness)
    fairness.add_argument("--per-store", type=int, default=6)
    fairness.set_defaults(func=scenario_fairness, global_limit=10, store_limit=2)
    herd = sub.add_parser("herd")
    common(herd)
    herd.add_argument("--operations", type=int, default=10000)
    herd.add_argument("--reconnect-batch", type=int, default=50)
    herd.add_argument("--ramp-seconds", type=float, default=60.0)
    herd.add_argument("--jitter-seconds", type=float, default=5.0)
    herd.add_argument("--max-ticks", type=int, default=2000)
    herd.set_defaults(func=scenario_herd)
    explain = sub.add_parser("explain")
    explain.set_defaults(func=scenario_explain)
    args = parser.parse_args(argv)

    from perf.instrument import write_result
    from perf.run import open_db

    db, engine = open_db()  # guard.enforce() — fail closed mimo esl-bench
    try:
        func = args.func
        payload = func(db, engine, args)
        payload["limits"] = {key: value for key, value in vars(args).items() if key not in ("func",)}
        payload["measured_at"] = utcnow().isoformat()
        path = write_result(f"dispatcher-{args.scenario}", payload)
        print(json.dumps(payload, indent=2, default=str))
        if path:
            print(f"\nvýsledek: {path}")
    finally:
        db.close()


if __name__ == "__main__":
    main()
