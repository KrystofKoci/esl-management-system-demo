"""
8A-2B-6P / 8A-2B-8: A/B měření update cesty (create_update_job + process_update_job) nad izolovaným esl-bench stackem.

    python -m perf.hotpath_ab --devices 200 --mode time      # jen wall + počty (bez režie atribuce)
    python -m perf.hotpath_ab --devices 200 --mode profile   # každý SQL příkaz přiřazen volající funkci
    python -m perf.hotpath_ab --devices 1 --mode trace       # uspořádaný výpis příkazů a hranic transakcí

Kód aplikace = varianta připojená na /app (scripts/perf/ab.sh run <P|B|N> ...); harness se připojuje z aktuálního
stromu pro všechny varianty. Guard perf/guard.py platí beze změny. Stav simulátoru: BENCH_STATE_DIR (snímek Redis).
"""
import argparse
import json
import os
import random
import sys
import time
from collections import Counter
from datetime import datetime, timezone

from sqlalchemy import event, text

from perf.instrument import _shape
from perf.run import open_db, rows

PHASES = (
    "lock_item_for_processing", "prepare_display_update", "claim_operation", "_submit_step", "_finalize_submit",
    "_query_step", "_finalize_query", "_release", "_close_operation", "_project_idle_operation", "settle_job_statuses",
    "recompute_job_status", "confirm_device_state", "_schedule_automatic_retry_if_needed", "run_operation",
    "process_job_item", "create_update_job", "process_update_job",
)


def call_site() -> tuple[str, str]:
    """(fáze, nejvnitřnější aplikační funkce) pro právě prováděný SQL příkaz."""
    frame, inner, phase = sys._getframe(2), None, None
    while frame is not None:
        if frame.f_code.co_filename.startswith("/app/app/"):
            name = frame.f_code.co_name
            if inner is None:
                inner = name
            if phase is None and name in PHASES:
                phase = name
                break
        frame = frame.f_back
    return phase or "-", inner or "-"


class Recorder:
    def __init__(self, engine, mode: str):
        self.engine, self.mode = engine, mode
        self.sql = self.begins = self.commits = self.rollbacks = 0
        self.sites: Counter = Counter()
        self.trace: list = []
        self.sql_seconds = 0.0
        self._t = 0.0
        # 8A-2B-9B: délka transakcí a doba držení řádkového zámku zařízení (od SELECT ... esl_devices ... FOR UPDATE
        # do konce transakce). Měří se stejně pro všechny varianty kódu.
        self._tx_start = self._lock_start = None
        self.tx_ms: list = []
        self.lock_ms: list = []

    def _before(self, conn, cursor, statement, parameters, context, executemany):
        self._t = time.perf_counter()

    def _after(self, conn, cursor, statement, parameters, context, executemany):
        now = time.perf_counter()
        self.sql_seconds += now - self._t
        self.sql += 1
        if self._lock_start is None and "FOR UPDATE" in statement and "esl_devices" in statement:
            self._lock_start = now
        if self.mode == "time":
            return
        phase, inner = call_site()
        shape = _shape(statement)
        self.sites[(phase, inner, shape)] += 1
        if self.mode == "trace":
            self.trace.append(["SQL", phase, inner, shape])

    def _end_transaction(self):
        now = time.perf_counter()
        if self._tx_start is not None:
            self.tx_ms.append((now - self._tx_start) * 1000)
        if self._lock_start is not None:
            self.lock_ms.append((now - self._lock_start) * 1000)
        self._tx_start = self._lock_start = None

    def _begin(self, conn):
        self.begins += 1
        self._tx_start, self._lock_start = time.perf_counter(), None
        if self.mode == "trace":
            self.trace.append(["BEGIN"])

    def _commit(self, conn):
        self.commits += 1
        self._end_transaction()
        if self.mode == "trace":
            self.trace.append(["COMMIT"])

    def _rollback(self, conn):
        self.rollbacks += 1
        self._end_transaction()
        if self.mode == "trace":
            self.trace.append(["ROLLBACK"])

    def __enter__(self):
        for name, fn in (("before_cursor_execute", self._before), ("after_cursor_execute", self._after),
                         ("begin", self._begin), ("commit", self._commit), ("rollback", self._rollback)):
            event.listen(self.engine, name, fn)
        # čas samotného COMMITu v driveru (WAL flush) — mimo sql_driver_s
        self.commit_seconds = 0.0
        dialect, recorder = self.engine.dialect, self
        self._do_commit = dialect.do_commit

        def timed_commit(dbapi_connection):
            start = time.perf_counter()
            try:
                return recorder._do_commit(dbapi_connection)
            finally:
                recorder.commit_seconds += time.perf_counter() - start

        dialect.do_commit = timed_commit
        return self

    def __exit__(self, *exc):
        for name, fn in (("before_cursor_execute", self._before), ("after_cursor_execute", self._after),
                         ("begin", self._begin), ("commit", self._commit), ("rollback", self._rollback)):
            event.remove(self.engine, name, fn)
        self.engine.dialect.do_commit = self._do_commit

    @staticmethod
    def _spread(values: list) -> dict:
        if not values:
            return {"count": 0}
        ordered = sorted(values)
        pick = lambda q: round(ordered[min(len(ordered) - 1, int(len(ordered) * q))], 3)  # noqa: E731
        return {"count": len(ordered), "median_ms": pick(0.5), "p95_ms": pick(0.95), "max_ms": round(ordered[-1], 3),
                "total_ms": round(sum(ordered), 1)}

    def counts(self) -> dict:
        return {"sql": self.sql, "transactions": self.begins, "commits": self.commits, "rollbacks": self.rollbacks,
                "sql_driver_s": round(self.sql_seconds, 3), "commit_s": round(self.commit_seconds, 3),
                "transaction_ms": self._spread(self.tx_ms), "device_lock_ms": self._spread(self.lock_ms)}


def ordered_devices(db, *, healthy_only: bool) -> list:
    where = "assigned_product_id IS NOT NULL"
    if healthy_only:
        where += " AND status = 'ONLINE'"
    ids = [r[0] for r in rows(db, f"SELECT id FROM esl_devices WHERE {where} ORDER BY id")]
    random.Random(7).shuffle(ids)
    return ids


def run_jobs(db, device_ids, tenant_by_device, *, single_job: bool):
    from app.services.esl_update_service import create_update_job, process_update_job

    by_tenant: dict = {}
    for device_id in device_ids:
        by_tenant.setdefault(tenant_by_device[device_id], []).append(device_id)
    jobs = [create_update_job(db, tenant_id=tid, device_ids=ids, requested_by=None, reason="PERF_BENCH")
            for tid, ids in by_tenant.items()]
    start = time.perf_counter()
    for job in jobs:
        process_update_job(db, job)
    return len(jobs), time.perf_counter() - start


def redis_snapshot(action: str) -> None:
    """Stejný stav simulátoru pro každý běh: DUMP všech klíčů bench Redis do souboru / FLUSHALL + RESTORE."""
    import base64

    import redis

    from app.core.config import settings
    from perf import guard

    guard.enforce()
    path = os.path.join(os.environ.get("BENCH_STATE_DIR", "/state"), "redis_snapshot.json")
    for index in (0, 1):
        client = redis.Redis.from_url(settings.REDIS_URL, db=index)
        if action == "save":
            data = {key.decode(): base64.b64encode(client.dump(key)).decode() for key in client.scan_iter(count=5000)}
            with open(f"{path}.{index}", "w", encoding="utf-8") as handle:
                json.dump(data, handle)
            print(f"[abc] redis db{index}: saved {len(data)} keys", flush=True)
        else:
            with open(f"{path}.{index}", encoding="utf-8") as handle:
                data = json.load(handle)
            client.flushdb()
            pipe = client.pipeline(transaction=False)
            for key, value in data.items():
                pipe.restore(key, 0, base64.b64decode(value), replace=True)
            pipe.execute()
            print(f"[abc] redis db{index}: restored {len(data)} keys", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--devices", type=int, default=200)
    parser.add_argument("--mode", choices=("time", "profile", "trace"), default="time")
    parser.add_argument("--warmup", type=int, default=5)
    parser.add_argument("--healthy-only", action="store_true", help="jen ONLINE zařízení (čistá úspěšná cesta)")
    parser.add_argument("--one-tenant", action="store_true", help="všechna zařízení z jednoho tenantu (1 job)")
    parser.add_argument("--shared", action="store_true",
                        help="sdílený obsah: měřená zařízení každého tenantu dostanou STEJNÝ produkt (jako změna ceny "
                             "jednoho produktu ve více prodejnách); výchozí = nejhorší případ, každé zařízení jiný obsah")
    parser.add_argument("--compliance", action="store_true",
                        help="8A-2B-11B: zapne zákonné náležitosti cenovky tenantům měřených zařízení (scénář "
                             "'compliance'; jen varianta, která tabulku tenant_price_compliance má)")
    parser.add_argument("--tag", default="")
    parser.add_argument("--cprofile", action="store_true")
    parser.add_argument("--phases", action="store_true")
    parser.add_argument("--pgss", action="store_true", help="pg_stat_statements: čas na serveru podle příkazu")
    parser.add_argument("--redis", choices=("save", "restore"), help="snímek / obnova bench Redis (stav simulátoru)")
    args = parser.parse_args()
    variant = os.environ.get("BENCH_VARIANT", "?")
    if args.redis:
        redis_snapshot(args.redis)
        return

    db, engine = open_db()
    tenant_by_device = dict(rows(db, "SELECT id, tenant_id FROM esl_devices"))
    ids = ordered_devices(db, healthy_only=args.healthy_only)
    if args.one_tenant:
        biggest = Counter(tenant_by_device[i] for i in ids).most_common(1)[0][0]
        ids = [i for i in ids if tenant_by_device[i] == biggest]
    warm, measured = ids[-args.warmup:] if args.warmup else [], ids[:args.devices]
    db.commit()
    if args.shared:
        # Stejný produkt (první měřené zařízení tenantu) na všech měřených zařízeních téhož tenantu. Zahřívací
        # zařízení se nemění, takže obsah měřených zařízení před měřením nikdo nevyrenderoval.
        first: dict = {}
        for device_id in measured:
            first.setdefault(tenant_by_device[device_id], device_id)
        for tenant_id, device_id in first.items():
            db.execute(text(
                "UPDATE esl_devices SET assigned_product_id = (SELECT assigned_product_id FROM esl_devices WHERE id = :first) "
                "WHERE id = ANY(:ids)"),
                {"first": device_id, "ids": [d for d in measured if tenant_by_device[d] == tenant_id]})
        db.commit()

    if args.compliance:
        # 8A-2B-11B: náležitosti zapnuté PŘED zahříváním (nápověda procesu se načte při něm). Data se jinak nemění:
        # měří se cena výpočtu náležitostí nad stejným obsahem jako ve scénáři worst.
        db.execute(text(
            "INSERT INTO tenant_price_compliance (tenant_id, enabled) SELECT DISTINCT tenant_id, true FROM esl_devices "
            "WHERE id = ANY(:ids) ON CONFLICT (tenant_id) DO UPDATE SET enabled = true"), {"ids": list(measured) + list(warm)})
        db.commit()

    if warm:  # první render / importy / snímek topologie mimo měření (stejná zařízení pro A, B i C)
        run_jobs(db, warm, tenant_by_device, single_job=False)
    db.commit()

    if args.pgss:
        db.execute(text("CREATE EXTENSION IF NOT EXISTS pg_stat_statements"))
        db.execute(text("SELECT pg_stat_statements_reset()"))
        db.commit()
    phase_timer = None
    if args.phases:
        import sqlalchemy.orm

        import app.adapters.esl.simulator as sim
        import app.services.esl_update_service as svc
        from perf.instrument import PhaseTimer
        targets = [(sqlalchemy.orm.Session, "commit"), (sqlalchemy.orm.Session, "flush"), (sim.SimulatorAdapter, "submit"),
                   (sim.SimulatorAdapter, "query"), (svc, "render_template"), (svc, "resolve_render_decision"),
                   (svc, "process_job_item"), (svc, "recompute_job_status"), (svc, "write_audit_log"),
                   (svc, "apply_device_observation"), (svc, "find_active_events")]
        for name in ("lock_item_for_processing", "lock_item_and_device", "_prepare_display_update", "_waiting_items",
                     "settle_job_statuses", "content_fingerprint", "image_to_base64", "confirm_device_state"):
            if hasattr(svc, name):
                targets.append((svc, name))
        try:
            import app.services.hardware_operation_service as hw
            for name in ("run_operation", "claim_operation", "claim_in_transaction", "_submit_step", "_finalize_submit",
                         "_query_step", "_finalize_query", "_lock_device_then_operation", "_send_boundary",
                         "upsert_set_display", "_display_payload", "_complete_attempt", "prepare_device_io"):
                if hasattr(hw, name):
                    targets.append((hw, name))
        except ImportError:
            pass
        phase_timer = PhaseTimer(targets)
        phase_timer.__enter__()
    profiler = None
    if args.cprofile:
        import cProfile
        profiler = cProfile.Profile()
    history_reads = [0]

    def count_history(_conn, _cursor, statement, *_rest):
        if "selling_price_history" in statement:
            history_reads[0] += 1

    event.listen(engine, "before_cursor_execute", count_history)
    with Recorder(engine, args.mode) as rec:
        wall_start = time.perf_counter()
        if profiler:
            profiler.enable()
        jobs, process_s = run_jobs(db, measured, tenant_by_device, single_job=args.one_tenant)
        if profiler:
            profiler.disable()
        wall = time.perf_counter() - wall_start
    event.remove(engine, "before_cursor_execute", count_history)
    if args.pgss:
        top = rows(db, """SELECT calls, round(total_exec_time::numeric, 1), round(mean_exec_time::numeric, 3),
                round(total_plan_time::numeric, 1), left(regexp_replace(query, '\\s+', ' ', 'g'), 150)
            FROM pg_stat_statements WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
            ORDER BY total_exec_time DESC LIMIT 26""")
        db.rollback()
        total = rows(db, """SELECT sum(calls), round(sum(total_exec_time)::numeric, 1) FROM pg_stat_statements
            WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())""")[0]
        db.rollback()
        print(f"[pgss] total calls={total[0]} server_exec_ms={total[1]}", flush=True)
        for calls, total_ms, mean_ms, plan_ms, query in top:
            print(f"[pgss] calls={calls:5d} total={float(total_ms):8.1f}ms mean={float(mean_ms):7.3f}ms {query}", flush=True)
    if phase_timer:
        phase_timer.__exit__()
        for name, stat in phase_timer.summary().items():
            print(f"[phase] {name:32s} calls={stat['calls']:5d} total={stat['total_s']:7.3f}s avg={stat['avg_ms']:7.3f}ms", flush=True)
    if profiler:
        import io
        import pstats
        profiler.dump_stats(os.path.join(os.environ.get("BENCH_RESULTS_DIR", "/tmp"), f"prof-{variant}.pstats"))
        for order, count in (("cumulative", 70), ("tottime", 35)):
            buffer = io.StringIO()
            pstats.Stats(profiler, stream=buffer).sort_stats(order).print_stats(count)
            print(buffer.getvalue()[:14000], flush=True)
    db.rollback()

    n = len(measured)
    item_status = dict(rows(db, """SELECT i.status, count(*) FROM esl_update_job_items i
        JOIN esl_update_jobs j ON j.id = i.job_id WHERE j.reason = 'PERF_BENCH' AND i.esl_device_id = ANY(:ids) GROUP BY 1""",
        ids=measured))
    sync = dict(rows(db, "SELECT sync_status, count(*) FROM esl_devices WHERE id = ANY(:ids) GROUP BY 1", ids=measured))
    out = {
        "variant": variant, "tag": args.tag, "mode": args.mode, "devices": n, "jobs": jobs,
        "scenario": "compliance" if args.compliance else "shared" if args.shared else "worst",
        "price_history_statements": history_reads[0],
        "wall_s": round(wall, 3), "process_s": round(process_s, 3), **rec.counts(),
        "sql_per_device": round(rec.sql / n, 2), "tx_per_device": round(rec.begins / n, 2),
        "commits_per_device": round(rec.commits / n, 2), "item_status": {str(k): v for k, v in item_status.items()},
        "device_sync": {str(k): v for k, v in sync.items()},
        "recorded_at": datetime.now(timezone.utc).isoformat(),
    }
    try:
        ops = dict(rows(db, "SELECT status, count(*) FROM hardware_operations WHERE device_id = ANY(:ids) GROUP BY 1", ids=measured))
        attempts = rows(db, """SELECT attempt_kind, count(*) FROM hardware_operation_attempts a
            JOIN hardware_operations o ON o.id = a.operation_id WHERE o.device_id = ANY(:ids) GROUP BY 1""", ids=measured)
        out["operations"], out["attempts"] = {str(k): v for k, v in ops.items()}, {str(k): v for k, v in attempts}
    except Exception:  # noqa: BLE001 — varianta A tabulky operací nemá
        db.rollback()
    if args.mode != "time":
        out["by_site"] = [{"phase": p, "fn": f, "calls": c, "per_device": round(c / n, 3), "shape": s}
                          for (p, f, s), c in sorted(rec.sites.items(), key=lambda kv: (kv[0][0], -kv[1]))]
        by_phase: Counter = Counter()
        for (p, _f, _s), c in rec.sites.items():
            by_phase[p] += c
        out["by_phase"] = {p: {"calls": c, "per_device": round(c / n, 3)} for p, c in by_phase.most_common()}
    if args.mode == "trace":
        out["trace"] = rec.trace
    db.execute(text("UPDATE esl_update_jobs SET reason = 'PERF_BENCH_DONE' WHERE reason = 'PERF_BENCH'"))
    db.commit()
    db.close()

    directory = os.environ.get("BENCH_RESULTS_DIR", "/tmp")
    name = f"abc-{variant}-{args.mode}-{n}{('-' + args.tag) if args.tag else ''}-{datetime.now(timezone.utc).strftime('%H%M%S')}.json"
    with open(os.path.join(directory, name), "w", encoding="utf-8") as handle:
        json.dump(out, handle, indent=1, default=str, ensure_ascii=False)
    summary = {k: out[k] for k in ("variant", "mode", "devices", "jobs", "wall_s", "sql", "sql_per_device",
                                   "transactions", "tx_per_device", "commits", "rollbacks", "sql_driver_s", "commit_s",
                                   "item_status",
                                   "device_sync")}
    print("[abc] " + json.dumps(summary, default=str), flush=True)
    print(f"[abc] result file: {name}", flush=True)


if __name__ == "__main__":
    main()
