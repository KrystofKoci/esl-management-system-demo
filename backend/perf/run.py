"""
PERF-1: benchmark workloady (NEPRODUKČNÍ). Jen izolovaný stack `esl-bench` (perf/guard.py, fail closed).

    python -m perf.run poll [--runs 2] [--flap 0] [--profile]
    python -m perf.run campaign [--affect-share 0.2]
    python -m perf.run jobs --sizes 100,1000,5000 [--mode sync|celery|dispatch] [--split 0]
    python -m perf.run retry --history 10000,100000 [--stale 200]
    python -m perf.run events --history 1000,10000,50000
    python -m perf.run audit --history 10000,50000,100000
    python -m perf.run api [--requests 30] [--concurrency 8]
    python -m perf.run api-queries
    python -m perf.run search --products 10000,50000,100000
    python -m perf.run dbinfo

Workloady volají KANONICKÉ produkční funkce (poll_device_states, reconcile_campaign_render_state,
process_update_job/process_job_item, recover_stale_retrying_items, emit_event, HTTP API) beze změny —
instrumentace (perf/instrument.py) je jen v tomto procesu. Výsledky: JSON do $BENCH_RESULTS_DIR.
"""
from __future__ import annotations

import argparse
import cProfile
import io
import pstats
import random
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone

from perf import guard
from perf.instrument import PhaseTimer, RedisCounter, SqlCounter, reset_peak_rss, rss_mb, stopwatch, write_result


# ============================================================================ společné

def open_db():
    guard.enforce()
    import logging
    import os

    import app.models  # noqa: F401
    from app.core.logging_config import configure_logging
    from app.db.session import SessionLocal, engine

    # Produkční JSON logging (stejná cena formátování), ale do souboru, ne do výstupu výsledků.
    configure_logging()
    results = os.environ.get("BENCH_RESULTS_DIR", "/tmp")
    for handler in logging.getLogger().handlers:
        if hasattr(handler, "setStream"):
            handler.setStream(open(f"{results}/app-log-{int(time.time())}.jsonl", "a", encoding="utf-8"))  # noqa: SIM115
    db = SessionLocal()
    guard.enforce(db)
    return db, engine


def q1(db, sql: str, **params):
    from sqlalchemy import text
    return db.execute(text(sql), params).scalar()


def rows(db, sql: str, **params):
    from sqlalchemy import text
    return [tuple(r) for r in db.execute(text(sql), params).all()]


def pgss_reset(db) -> None:
    q1(db, "SELECT pg_stat_statements_reset()")
    q1(db, "SELECT pg_stat_reset()")
    db.commit()


def pgss_top(db, n: int = 15) -> list[dict]:
    out = rows(db, """
        SELECT calls, round(total_exec_time::numeric, 1), round(mean_exec_time::numeric, 3), rows,
               left(regexp_replace(query, '\\s+', ' ', 'g'), 260)
        FROM pg_stat_statements WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
        ORDER BY total_exec_time DESC LIMIT :n""", n=n)
    return [{"calls": c, "total_ms": float(t), "mean_ms": float(m), "rows": r, "query": q} for c, t, m, r, q in out]


def table_scans(db, n: int = 12) -> list[dict]:
    out = rows(db, """
        SELECT relname, seq_scan, seq_tup_read, coalesce(idx_scan, 0), n_live_tup
        FROM pg_stat_user_tables ORDER BY seq_tup_read DESC LIMIT :n""", n=n)
    return [{"table": t, "seq_scan": s, "seq_tup_read": r, "idx_scan": i, "rows": lt} for t, s, r, i, lt in out]


def db_counters(db) -> dict:
    r = rows(db, """SELECT xact_commit, xact_rollback, blks_read, blks_hit, tup_returned, tup_fetched,
                           tup_inserted, tup_updated FROM pg_stat_database WHERE datname = current_database()""")[0]
    keys = ["xact_commit", "xact_rollback", "blks_read", "blks_hit", "tup_returned", "tup_fetched", "tup_inserted", "tup_updated"]
    return dict(zip(keys, [int(v) for v in r]))


def delta(before: dict, after: dict) -> dict:
    return {k: after[k] - before.get(k, 0) for k in after}


def dataset(db) -> dict:
    return {
        "tenants": q1(db, "SELECT count(*) FROM tenants"),
        "active_tenants": q1(db, "SELECT count(*) FROM tenants WHERE is_active"),
        "stores": q1(db, "SELECT count(*) FROM stores"),
        "devices": q1(db, "SELECT count(*) FROM esl_devices"),
        "products": q1(db, "SELECT count(*) FROM products"),
        "job_items": q1(db, "SELECT count(*) FROM esl_update_job_items"),
        "system_events": q1(db, "SELECT count(*) FROM system_events"),
        "audit_logs": q1(db, "SELECT count(*) FROM audit_logs"),
        "notification_deliveries": q1(db, "SELECT count(*) FROM notification_deliveries"),
    }


def outcome_counts(db) -> dict:
    return {
        "events_by_type": {f"{t}:{'resolved' if r else 'open'}": c for t, r, c in rows(
            db, "SELECT event_type, is_resolved, count(*) FROM system_events GROUP BY 1, 2")},
        "jobs": q1(db, "SELECT count(*) FROM esl_update_jobs"),
        "job_items": q1(db, "SELECT count(*) FROM esl_update_job_items"),
        "audit": q1(db, "SELECT count(*) FROM audit_logs"),
        "notifications": q1(db, "SELECT count(*) FROM notification_deliveries"),
        "renders": q1(db, "SELECT count(*) FROM esl_renders"),
    }


def diff_outcomes(before: dict, after: dict) -> dict:
    ev = {k: after["events_by_type"].get(k, 0) - before["events_by_type"].get(k, 0)
          for k in set(before["events_by_type"]) | set(after["events_by_type"])}
    out = {k: after[k] - before[k] for k in after if k != "events_by_type"}
    out["events_delta"] = {k: v for k, v in sorted(ev.items()) if v}
    return out


def measure(db, engine, fn, *, phases=(), profile: bool = False, label: str = "") -> dict:
    """Spustí `fn` pod SQL/Redis/phase instrumentací; vrátí metriky + návratovou hodnotu."""
    before_db = db_counters(db)
    db.commit()
    reset_peak_rss()
    rss_before = rss_mb()
    profiler = cProfile.Profile() if profile else None
    with SqlCounter(engine) as sql, RedisCounter() as rc, PhaseTimer(list(phases)) as pt, stopwatch() as sw:
        if profiler:
            profiler.enable()
        value = fn()
        if profiler:
            profiler.disable()
    db.rollback()
    out = {"label": label, "wall_s": sw["s"], **sql.summary(), **rc.summary(), "phases": pt.summary(),
           "rss_before": rss_before, "rss_after": rss_mb(), "db_delta": delta(before_db, db_counters(db)),
           "top_sql_shapes": sql.top(10), "result": value}
    if profiler:
        buf = io.StringIO()
        pstats.Stats(profiler, stream=buf).sort_stats("cumulative").print_stats(35)
        out["cprofile_top"] = buf.getvalue()[-9000:]
    return out


def purge_celery_queue() -> int:
    from app.worker import celery_app
    try:
        return celery_app.control.purge() or 0
    except Exception:  # noqa: BLE001
        return -1


def explain(db, sql: str, **params) -> list[str]:
    return [r[0] for r in rows(db, "EXPLAIN (ANALYZE, BUFFERS) " + sql, **params)]


# ============================================================================ poll_device_states

def poll_phases():
    import sqlalchemy.orm

    import app.adapters.esl.simulator as sim
    import app.services.esl_update_service as svc
    import app.services.notification_service as ns
    import app.worker as worker
    return [
        (worker, "poll_one_device"),
        (worker, "confirm_device_state"), (worker, "reconcile_offline_state"),
        (worker, "reconcile_battery_state"), (worker, "reconcile_device_after_recovery"),
        (worker, "process_update_job"), (worker, "notify_device_recovered"),
        (sim.SimulatorAdapter, "query"), (sim.SimulatorAdapter, "submit"),
        (svc, "resolve_active_event"), (svc, "find_active_event"), (svc, "notify_price_mismatch"),
        (svc, "has_pending_update_job"), (svc, "resolve_render_decision"), (svc, "_is_repeated_config_error"),
        (svc, "create_update_job"), (svc, "render_template"), (svc, "notify_esl_offline"),
        (svc, "notify_low_battery"), (svc, "notify_offline_recovered"), (svc, "write_audit_log"),
        (ns, "emit_event"), (ns, "find_active_event"), (ns, "find_active_events"),
        (svc, "apply_offline_state"), (svc, "apply_battery_state"),
        (sqlalchemy.orm.Session, "commit"), (sqlalchemy.orm.Session, "rollback"),
    ]


def wl_poll(args) -> None:
    import app.worker as worker
    from app.adapters.esl import simulator as sim

    db, engine = open_db()
    info = {"dataset": dataset(db), "status_mix": {f"{s}/{y}": c for s, y, c in rows(
        db, "SELECT status, sync_status, count(*) FROM esl_devices GROUP BY 1, 2")}}
    runs = []
    for run_no in range(args.runs):
        if args.flap and run_no > 0:
            # Offline flap: N zařízení v simulátoru offline (sudé běhy), pak zpět online (liché).
            _flap_devices(db, sim, args.flap, online=(run_no % 2 == 0))
        pgss_reset(db)
        before = outcome_counts(db)
        m = measure(db, engine, lambda: worker.poll_device_states(), phases=poll_phases(),
                    profile=args.profile and run_no == args.runs - 1, label=f"poll run {run_no + 1}")
        m["outcomes"] = diff_outcomes(before, outcome_counts(db))
        devices = m["result"]["devices_checked"] or 1
        m["devices_per_s"] = round(devices / m["wall_s"], 1)
        m["sql_per_device"] = round(m["sql_statements"] / devices, 2)
        m["redis_per_device"] = round(m["redis_commands"] / devices, 2)
        m["commits_per_device"] = round(m["db_commits"] / devices, 2)
        m["checkouts_per_device"] = round(m.get("pool_checkouts", 0) / devices, 3)
        m["pg_stat_statements_top"] = pgss_top(db, 15)
        m["table_scans"] = table_scans(db)
        ph = m["phases"]
        per_device_total = ph.get("poll_one_device", {}).get("total_s", 0)
        m["breakdown_s"] = {
            "device_selection_and_loop_overhead": round(m["wall_s"] - per_device_total, 3),
            "confirm_device_state(total)": ph.get("confirm_device_state", {}).get("total_s"),
            "  simulator.query(Redis GET+SET)": ph.get("query", {}).get("total_s"),
            "  resolve_active_event(PRICE_MISMATCH/UPDATE_FAILED lookups)": ph.get("resolve_active_event", {}).get("total_s"),
            "reconcile_offline_state (PERF-1 path)": ph.get("reconcile_offline_state", {}).get("total_s"),
            "reconcile_battery_state (PERF-1 path)": ph.get("reconcile_battery_state", {}).get("total_s"),
            "apply_offline_state (PERF-2A path)": ph.get("apply_offline_state", {}).get("total_s"),
            "apply_battery_state (PERF-2A path)": ph.get("apply_battery_state", {}).get("total_s"),
            "find_active_events (PERF-2A, 1/device)": ph.get("find_active_events", {}).get("total_s"),
            "reconcile_device_after_recovery": ph.get("reconcile_device_after_recovery", {}).get("total_s"),
            "process_update_job(recovery)": ph.get("process_update_job", {}).get("total_s"),
            "Session.commit(all)": ph.get("commit", {}).get("total_s"),
            "sql_driver_time(all)": m["sql_driver_s"],
            "redis_time(all)": m["redis_s"],
        }
        runs.append(m)
        print(f"[bench] {m['label']}: {m['wall_s']} s, {m['devices_per_s']} dev/s, "
              f"{m['sql_statements']} SQL ({m['sql_per_device']}/dev), {m['redis_commands']} Redis", flush=True)
    info["purged_celery_messages"] = purge_celery_queue()
    write_result(f"poll-{info['dataset']['devices']}", {**info, "runs": runs})
    db.close()


def _flap_devices(db, sim, count: int, *, online: bool) -> None:
    ids = [r[0] for r in rows(db, "SELECT hardware_id FROM esl_devices ORDER BY hardware_id")]
    for hw in random.Random(7).sample(ids, min(count, len(ids))):
        sim.SimulatorAdapter().set_online(hw, online)


# ============================================================================ campaign reconciliation

def campaign_phases():
    import app.adapters.esl.simulator as sim
    import app.services.esl_update_service as svc
    return [
        (svc, "_campaign_reconciliation_candidate_device_ids"), (svc, "_reconcile_one_device_render_state"),
        (svc, "has_pending_update_job"), (svc, "resolve_render_decision"), (svc, "resolve_effective_pricing"),
        (svc, "select_template_version"), (svc, "build_render_fingerprint"), (svc, "create_update_job"),
        (svc, "process_update_job"), (svc, "process_job_item"), (svc, "render_template"),
        (svc, "confirm_device_state"), (svc, "write_audit_log"), (svc, "_is_repeated_campaign_config_error"),
        (sim.SimulatorAdapter, "submit"), (sim.SimulatorAdapter, "query"),
    ]


def wl_campaign(args) -> None:
    from sqlalchemy import text

    from app.models.campaign import PromotionCampaign, PromotionCampaignItem, PromotionCampaignStore
    from app.services.esl_update_service import reconcile_campaign_render_state

    db, engine = open_db()
    info = {"dataset": dataset(db)}
    tenant_id = q1(db, "SELECT tenant_id FROM esl_devices GROUP BY 1 ORDER BY count(*) DESC LIMIT 1")
    store_ids = [r[0] for r in rows(db, "SELECT id FROM stores WHERE tenant_id=:t ORDER BY id", t=tenant_id)]
    assigned = rows(db, """SELECT p.id, p.base_price FROM products p WHERE p.tenant_id=:t AND EXISTS
                           (SELECT 1 FROM esl_devices d WHERE d.assigned_product_id=p.id AND d.store_id IS NOT NULL)
                           ORDER BY p.id""", t=tenant_id)
    chosen = random.Random(11).sample(assigned, max(1, int(len(assigned) * args.affect_share)))
    scenarios = []

    def run(label):
        pgss_reset(db)
        before = outcome_counts(db)
        now = datetime.now(timezone.utc)
        m = measure(db, engine, lambda: reconcile_campaign_render_state(db, now=now), phases=campaign_phases(), label=label)
        m["outcomes"] = diff_outcomes(before, outcome_counts(db))
        if getattr(args, "wait", False):
            from perf.erp import wait_items_done
            m["processing"] = wait_items_done(db, now, ("CAMPAIGN_LIFECYCLE",), args.timeout)
        m["pg_stat_statements_top"] = pgss_top(db, 10)
        cand = m["result"]["candidates_checked"] or 1
        m["ms_per_candidate"] = round(m["wall_s"] * 1000 / cand, 2)
        scenarios.append(m)
        proc = m.get("processing", {})
        print(f"[bench] {label}: {m['wall_s']} s, sql={m['sql_statements']}, result={m['result']}, "
              f"processed={proc.get('time_to_processed_s', '-')} s confirmed={proc.get('devices_confirmed_in_sync', '-')}",
              flush=True)

    def new_campaign(name, starts, ends, price_factor, background, products):
        cid = uuid.uuid4()
        db.add(PromotionCampaign(id=cid, tenant_id=tenant_id, name=name, status="SCHEDULED", starts_at=starts,
                                 ends_at=ends, background=background, display_options={}, source="MANUAL", version=1))
        db.flush()
        for sid in store_ids:
            db.add(PromotionCampaignStore(tenant_id=tenant_id, campaign_id=cid, store_id=sid))
        for pid, price in products:
            db.add(PromotionCampaignItem(tenant_id=tenant_id, campaign_id=cid, product_id=pid,
                                         promo_price=round(float(price) * price_factor, 2)))
        db.commit()
        return cid

    run("A1 steady state (bez změny kampaní)")
    now = datetime.now(timezone.utc)
    cid_b = new_campaign("PERF B start", now - timedelta(minutes=1), now + timedelta(days=3), 0.8, "YELLOW", chosen)
    info["scenario_B_campaign_products"] = len(chosen)
    info["scenario_B_devices_covered"] = q1(db, """
        SELECT count(*) FROM esl_devices d JOIN promotion_campaign_items i ON i.product_id = d.assigned_product_id
        WHERE i.campaign_id = :c AND d.store_id IS NOT NULL""", c=cid_b)
    run("B campaign start")
    run("A2 steady state po startu (idempotence)")
    db.execute(text("UPDATE promotion_campaigns SET ends_at = now() - interval '1 second', "
                    "starts_at = now() - interval '2 minutes' WHERE id = :c"), {"c": cid_b})
    db.commit()
    run("C campaign end -> návrat na base/ERP")
    now = datetime.now(timezone.utc)
    overlap = chosen[: max(1, len(chosen) // 2)]
    new_campaign("PERF D older", now - timedelta(hours=2), now + timedelta(days=3), 0.85, "YELLOW", overlap)
    cid_d2 = new_campaign("PERF D newer", now - timedelta(minutes=1), now + timedelta(days=3), 0.75, "RED", overlap)
    run("D1 overlapping campaigns (novější vyhrává)")
    db.execute(text("UPDATE promotion_campaigns SET status='CANCELLED', cancelled_at=now() WHERE id=:c"), {"c": cid_d2})
    db.commit()
    run("D2 zrušení vítěze -> resolver vrací starší kampaň")
    run("A3 steady state (konec)")
    info["purged_celery_messages"] = purge_celery_queue()
    write_result(f"campaign-{info['dataset']['devices']}", {**info, "scenarios": scenarios})
    db.close()


# ============================================================================ job throughput

def _pick_devices(db, n: int, seed: int) -> list:
    ids = [r[0] for r in rows(db, "SELECT id FROM esl_devices WHERE assigned_product_id IS NOT NULL ORDER BY id")]
    return random.Random(seed).sample(ids, min(n, len(ids)))


def wl_jobs(args) -> None:
    from sqlalchemy import text

    from app.services.esl_update_service import create_update_job, process_update_job

    db, engine = open_db()
    info = {"dataset": dataset(db), "mode": args.mode, "split": args.split}
    tenant_by_device = dict(rows(db, "SELECT id, tenant_id FROM esl_devices"))
    results = []
    for size in [int(s) for s in args.sizes.split(",")]:
        device_ids = _pick_devices(db, size, seed=size)
        by_tenant: dict = {}
        for did in device_ids:
            by_tenant.setdefault(tenant_by_device[did], []).append(did)
        pgss_reset(db)
        before = outcome_counts(db)
        if args.mode == "sync":
            def work():
                with stopwatch() as enq:
                    jobs = []
                    for tid, ids in by_tenant.items():
                        chunk = args.split or len(ids)
                        for i in range(0, len(ids), chunk):
                            jobs.append(create_update_job(db, tenant_id=tid, device_ids=ids[i:i + chunk],
                                                          requested_by=None, reason="PERF_BENCH"))
                with stopwatch() as proc:
                    for job in jobs:
                        process_update_job(db, job)
                return {"jobs": len(jobs), "enqueue_s": enq["s"], "process_s": proc["s"]}
            m = measure(db, engine, work, phases=campaign_phases(), label=f"sync {size}")
        else:
            m = _jobs_celery(db, by_tenant, args, size)
            m["sql_statements"] = q1(db, """SELECT coalesce(sum(calls), 0) FROM pg_stat_statements
                WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())""")
            m["sql_per_item"] = round(m["sql_statements"] / size, 1)
            m["devices_confirmed_in_sync"] = q1(db, """SELECT count(*) FROM esl_devices
                WHERE id = ANY(CAST(:ids AS uuid[])) AND sync_status = 'IN_SYNC'""",
                ids="{" + ",".join(str(d) for d in device_ids) + "}")
            db.commit()
        m["outcomes"] = diff_outcomes(before, outcome_counts(db))
        m["item_status"] = {s: c for s, c in rows(db, """
            SELECT i.status, count(*) FROM esl_update_job_items i JOIN esl_update_jobs j ON j.id = i.job_id
            WHERE j.reason = 'PERF_BENCH' GROUP BY 1""")}
        proc_s = m["result"].get("process_s") or m["wall_s"]
        m["items_per_s"] = round(size / proc_s, 1) if proc_s else None
        m["pg_stat_statements_top"] = pgss_top(db, 10)
        results.append(m)
        print(f"[bench] jobs {args.mode} {size}: {m['result']} items/s={m['items_per_s']}", flush=True)
        db.execute(text("UPDATE esl_update_jobs SET reason = 'PERF_BENCH_DONE' WHERE reason = 'PERF_BENCH'"))
        db.commit()
    info["purged_celery_messages"] = purge_celery_queue()
    write_result(f"jobs-{args.mode}-{info['dataset']['devices']}", {**info, "results": results})
    db.close()


def _jobs_celery(db, by_tenant, args, size) -> dict:
    """Enqueue přes kanonický Celery task `process_esl_update_job` (mode celery) nebo PERF-2C hromadný
    `dispatch_update_jobs` (mode dispatch: chunky položek na frontě `updates`); čeká na terminální stav items."""
    import redis as redis_lib

    from app.core.config import settings
    from app.services.esl_update_service import create_update_job
    from app.worker import process_esl_update_job_task

    broker = redis_lib.Redis.from_url(settings.CELERY_BROKER_URL)
    samples = []
    with stopwatch() as enq:
        job_ids = []
        for tid, ids in by_tenant.items():
            chunk = args.split or len(ids)
            for i in range(0, len(ids), chunk):
                job = create_update_job(db, tenant_id=tid, device_ids=ids[i:i + chunk], requested_by=None, reason="PERF_BENCH")
                job_ids.append(str(job.id))
        if args.mode == "dispatch":
            from app.services.esl_update_service import dispatch_update_jobs

            dispatch_summary = dispatch_update_jobs(db, job_ids)
        else:
            dispatch_summary = None
            for jid in job_ids:
                process_esl_update_job_task.delay(jid)
    start = time.perf_counter()
    deadline = start + args.timeout
    max_conn = 0
    ids_literal = "{" + ",".join(job_ids) + "}"
    while time.perf_counter() < deadline:
        pending = q1(db, """SELECT count(*) FROM esl_update_job_items WHERE job_id = ANY(CAST(:ids AS uuid[]))
                            AND status IN ('QUEUED', 'PROCESSING')""", ids=ids_literal)
        conns = q1(db, "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()")
        max_conn = max(max_conn, conns)
        samples.append({"t": round(time.perf_counter() - start, 1), "pending_items": pending,
                        "celery_queue_len": broker.llen("celery"), "updates_queue_len": broker.llen("updates"),
                        "db_connections": conns})
        db.commit()
        if pending == 0:
            break
        time.sleep(1)
    elapsed = round(time.perf_counter() - start, 2)
    return {"label": f"{args.mode} {size}", "wall_s": elapsed, "dispatch": dispatch_summary,
            "result": {"jobs": len(job_ids), "enqueue_s": enq["s"], "process_s": elapsed,
                       "total_s": round(enq["s"] + elapsed, 2), "timed_out": elapsed >= args.timeout},
            "max_db_connections": max_conn, "samples": samples[:: max(1, len(samples) // 40)]}


# ============================================================================ retry / recovery

def wl_retry(args) -> None:
    import app.worker as worker
    from app.adapters.esl.simulator import SimulatorAdapter
    from app.models.esl import ESLUpdateJob, ESLUpdateJobItem, JobStatus
    from app.services.esl_update_service import (
        create_update_job, has_pending_update_job, process_update_job, recover_stale_retrying_items,
    )

    db, engine = open_db()
    info = {"dataset_start": dataset(db)}
    devices = rows(db, "SELECT id, tenant_id FROM esl_devices WHERE assigned_product_id IS NOT NULL ORDER BY id")
    rng = random.Random(5)
    levels = []
    for target in [int(x) for x in args.history.split(",")]:
        current = q1(db, "SELECT count(*) FROM esl_update_job_items")
        _add_job_history(db, devices, max(0, target - current), rng)
        stale_devices = rng.sample(devices, min(args.stale, len(devices)))
        old = datetime.now(timezone.utc) - timedelta(minutes=30)
        by_tenant: dict = {}
        for did, tid in stale_devices:
            by_tenant.setdefault(tid, []).append(did)
        for tid, ids in by_tenant.items():
            jid = uuid.uuid4()
            db.add(ESLUpdateJob(id=jid, tenant_id=tid, status=JobStatus.RETRYING, requested_at=old, reason="PERF_STALE"))
            db.flush()
            for did in ids:
                db.add(ESLUpdateJobItem(tenant_id=tid, job_id=jid, esl_device_id=did, status=JobStatus.RETRYING,
                                        attempts=1, max_attempts=3, next_retry_at=old))
        db.commit()
        db.connection().exec_driver_sql("ANALYZE esl_update_job_items")
        db.commit()
        level = {"job_items_total": q1(db, "SELECT count(*) FROM esl_update_job_items"), "stale_candidates": len(stale_devices)}
        pgss_reset(db)
        level["sweeper_with_candidates"] = measure(db, engine, lambda: recover_stale_retrying_items(db), label="sweeper")
        level["sweeper_no_candidates"] = measure(db, engine, lambda: recover_stale_retrying_items(db), label="sweeper idle")
        sample = rng.sample(devices, min(500, len(devices)))
        level["has_pending_update_job_x500"] = measure(
            db, engine, lambda: sum(has_pending_update_job(db, tenant_id=t, device_id=d) for d, t in sample),
            label="has_pending x500")
        level["explain_sweeper_candidates"] = explain(db, """
            SELECT id FROM esl_update_job_items WHERE status = 'RETRYING'
            AND coalesce(next_retry_at, updated_at) < now() - interval '5 minutes'""")
        d0, t0 = sample[0]
        level["explain_has_pending"] = explain(db, """
            SELECT id FROM esl_update_job_items WHERE tenant_id = :t AND esl_device_id = :d AND
            (status IN ('QUEUED','PROCESSING') OR (status = 'RETRYING' AND
             coalesce(next_retry_at, updated_at) >= now() - interval '5 minutes')) LIMIT 1""", t=t0, d=d0)
        level["explain_repeated_config_error"] = explain(db, """
            SELECT i.* FROM esl_update_job_items i JOIN esl_update_jobs j ON j.id = i.job_id
            WHERE i.esl_device_id = :d AND i.tenant_id = :t AND i.status IN ('SUCCESS','FAILED')
            ORDER BY i.updated_at DESC LIMIT 1""", t=t0, d=d0)
        level["pg_stat_statements_top"] = pgss_top(db, 8)
        levels.append(level)
        print(f"[bench] retry level {level['job_items_total']}: sweeper {level['sweeper_with_candidates']['wall_s']} s "
              f"(idle {level['sweeper_no_candidates']['wall_s']} s), has_pending x500 "
              f"{level['has_pending_update_job_x500']['wall_s']} s", flush=True)

    # Vyčerpání retry přes kanonickou cestu: always_fail zařízení, 3 pokusy (process_update_job + 2× item task).
    fail_devices = rows(db, """SELECT id, tenant_id, hardware_id FROM esl_devices
                               WHERE assigned_product_id IS NOT NULL ORDER BY id LIMIT :n""", n=args.exhaust)
    for _did, _tid, hw in fail_devices:
        SimulatorAdapter().set_always_fail(hw, True)
    groups: dict = {}
    for did, tid, _hw in fail_devices:
        groups.setdefault(tid, []).append(did)

    def exhaust():
        jobs = [create_update_job(db, tenant_id=tid, device_ids=ids, requested_by=None, reason="PERF_EXHAUST")
                for tid, ids in groups.items()]
        for job in jobs:
            process_update_job(db, job)
        for _attempt in range(2):
            for job in jobs:
                for (item_id,) in rows(db, "SELECT id FROM esl_update_job_items WHERE job_id=:j AND status='RETRYING'", j=job.id):
                    worker.process_esl_update_job_item_task(str(job.id), str(item_id))
        return {"jobs": len(jobs), "items": len(fail_devices)}

    before = outcome_counts(db)
    info["retry_exhaustion"] = measure(db, engine, exhaust, label=f"exhaust {len(fail_devices)} items x3 attempts")
    info["retry_exhaustion"]["outcomes"] = diff_outcomes(before, outcome_counts(db))
    info["retry_exhaustion"]["final_item_status"] = {s: c for s, c in rows(db, """
        SELECT i.status, count(*) FROM esl_update_job_items i JOIN esl_update_jobs j ON j.id=i.job_id
        WHERE j.reason='PERF_EXHAUST' GROUP BY 1""")}
    for _did, _tid, hw in fail_devices:
        SimulatorAdapter().set_always_fail(hw, False)
    info["purged_celery_messages"] = purge_celery_queue()
    write_result(f"retry-{info['dataset_start']['devices']}", {**info, "levels": levels})
    db.close()


def _add_job_history(db, devices, count: int, rng) -> None:
    from app.models.esl import ESLUpdateJob, ESLUpdateJobItem, JobStatus
    from perf.seed import _bulk

    now = datetime.now(timezone.utc)
    by_tenant: dict = {}
    for did, tid in devices:
        by_tenant.setdefault(tid, []).append(did)
    tenants = list(by_tenant)
    weights = [len(by_tenant[t]) for t in tenants]
    jobs, items = [], []
    while count > 0:
        tid = rng.choices(tenants, weights=weights)[0]
        group = rng.sample(by_tenant[tid], min(50, len(by_tenant[tid])))
        jid = uuid.uuid4()
        when = now - timedelta(days=rng.uniform(1, 180))
        jobs.append({"id": jid, "tenant_id": tid, "status": JobStatus.SUCCESS, "requested_at": when,
                     "completed_at": when, "reason": "HISTORY", "created_at": when, "updated_at": when})
        for did in group:
            items.append({"id": uuid.uuid4(), "tenant_id": tid, "job_id": jid, "esl_device_id": did,
                          "status": JobStatus.SUCCESS if rng.random() > 0.05 else JobStatus.FAILED,
                          "attempts": 1, "max_attempts": 3, "completed_at": when, "created_at": when, "updated_at": when})
        count -= len(group)
    _bulk(db, ESLUpdateJob, jobs)
    _bulk(db, ESLUpdateJobItem, items)
    db.commit()


# ============================================================================ overlap / starvation (PERF-2A)

CRITICAL_TASKS = (
    "app.worker.recover_stale_retrying_items", "app.worker.reconcile_campaign_render_state",
    "app.worker.reconcile_promotion_prices", "app.worker.dispatch_notifications",
    "app.worker.activate_scheduled_prices",
)


def _wait_run(db, name: str, task_id: str, deadline: float, *, poll_s: float = 0.1, on_wait=None) -> tuple[str, object]:
    """Polling hygiena po soaku A: periodické úlohy mají ignore_result — výsledek se do result backendu neukládá, konec
    běhu se pozná z periodic_task_runs (prerun zapíše last_task_id, postrun čas úspěchu / přeskočení / selhání)."""
    seen = False
    while time.perf_counter() < deadline:
        db.rollback()
        found = rows(db, """SELECT last_task_id, last_started_at, last_succeeded_at, last_skipped_at, last_failed_at,
                                   last_result, last_skip_reason FROM periodic_task_runs WHERE task_name = :n""", n=name)
        if found:
            current, started, succeeded, skipped, failed, result, reason = found[0]
            if current == task_id:
                seen = True
                for state, at, value in (("SUCCESS", succeeded, result), ("SKIPPED", skipped, {"skipped": reason}),
                                         ("FAILURE", failed, None)):
                    if at is not None and started is not None and at >= started:
                        return state, value
            elif seen:
                return "SUCCESS", None   # běh skončil a už začal další běh téže úlohy (přepsal řádek evidence)
        if on_wait is not None:
            on_wait()
        time.sleep(poll_s)
    return "TIMEOUT", None


def wl_overlap(args) -> None:
    """
    Beat-like scénář s workery (výchozí fronta + polling fronta musí běžet):
    1) poll A přes Celery (fronta `polling`), 2) krátce po startu poll B přes Celery a přímé volání
    poll_device_states() v runneru (musí vrátit skipped=overlap), 3) během běžícího pollu minutové
    kritické tasky přes Celery (výchozí fronta) — měří se latence send -> done, 4) kontrola duplicit.
    """
    import redis as redis_lib

    from app.core.config import settings
    from app.worker import celery_app, poll_device_states

    db, _engine = open_db()
    info = {"dataset": dataset(db)}
    broker = redis_lib.Redis.from_url(settings.CELERY_BROKER_URL)
    lock_key = "esl:lock:task:poll_device_states"
    t0 = time.perf_counter()
    poll_a = celery_app.send_task("app.worker.poll_device_states")
    while not broker.exists(lock_key) and time.perf_counter() - t0 < 60:
        time.sleep(0.2)
    lock_seen_after = round(time.perf_counter() - t0, 2)
    time.sleep(2)
    poll_b = celery_app.send_task("app.worker.poll_device_states")
    direct = poll_device_states()  # souběžný pokus z jiného procesu (runner)
    sent = []
    for name in CRITICAL_TASKS:
        sent.append((name, time.perf_counter(), celery_app.send_task(name)))
    critical = []
    for name, ts, res in sent:
        state, value = _wait_run(db, name, res.id, ts + args.timeout)
        critical.append({"task": name, "send_to_done_s": round(time.perf_counter() - ts, 2),
                         "state": state, "result": value if isinstance(value, dict) else str(value)})
    samples = []

    def sample() -> None:
        samples.append({"t": round(time.perf_counter() - t0, 1), "polling_q": broker.llen("polling"),
                        "celery_q": broker.llen("celery"), "lock": bool(broker.exists(lock_key))})

    _state, poll_a_result = _wait_run(db, "app.worker.poll_device_states", poll_a.id, t0 + args.timeout, poll_s=2.0,
                                      on_wait=sample)
    poll_a_done = round(time.perf_counter() - t0, 2)
    _state, poll_b_result = _wait_run(db, "app.worker.poll_device_states", poll_b.id, t0 + args.timeout)
    poll_b_done = round(time.perf_counter() - t0, 2)
    duplicates = q1(db, """SELECT count(*) FROM (SELECT tenant_id, entity_type, entity_id, event_type FROM system_events
                           WHERE NOT is_resolved GROUP BY 1, 2, 3, 4 HAVING count(*) > 1) x""")
    runs = rows(db, """SELECT task_name, last_succeeded_at, last_skipped_at, last_skip_reason, last_duration_ms
                       FROM periodic_task_runs ORDER BY task_name""")
    write_result(f"overlap-{info['dataset']['devices']}", {
        **info, "lock_seen_after_s": lock_seen_after, "direct_concurrent_call": direct,
        "poll_a": {"done_after_s": poll_a_done, "result": poll_a_result},
        "poll_b": {"done_after_s": poll_b_done, "result": poll_b_result},
        "critical_tasks_during_poll": critical, "samples": samples[:: max(1, len(samples) // 30)],
        "duplicate_open_incident_keys": duplicates,
        "periodic_task_runs": [{"task": t, "last_succeeded_at": s, "last_skipped_at": k, "skip_reason": r,
                                "duration_ms": d} for t, s, k, r, d in runs],
    })
    print(f"[bench] overlap: direct={direct.get('skipped')} pollA={poll_a_done}s pollB={poll_b_done}s "
          f"critical={[c['send_to_done_s'] for c in critical]} dups={duplicates}", flush=True)
    db.close()


# ============================================================================ dbinfo

def wl_dbinfo(args) -> None:
    db, _engine = open_db()
    out = {
        "dataset": dataset(db),
        "table_sizes": [{"table": t, "rows": r, "total": s} for t, r, s in rows(db, """
            SELECT relname, n_live_tup, pg_size_pretty(pg_total_relation_size(relid)) FROM pg_stat_user_tables
            ORDER BY pg_total_relation_size(relid) DESC LIMIT 25""")],
        "indexes": [{"table": t, "index": i, "def": d} for t, i, d in rows(db, """
            SELECT tablename, indexname, indexdef FROM pg_indexes WHERE schemaname='public' ORDER BY 1, 2""")],
        "table_scans_since_reset": table_scans(db, 25),
        "unindexed_fk_columns": [{"table": t, "column": c} for t, c in rows(db, """
            SELECT c.conrelid::regclass::text, a.attname FROM pg_constraint c
            JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = c.conkey[1]
            WHERE c.contype = 'f' AND NOT EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.conrelid
                  AND i.indkey[0] = c.conkey[1]) ORDER BY 1, 2""")],
    }
    write_result("dbinfo", out)
    db.close()


# ============================================================================ CLI

def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="PERF-1 benchmark workloady (jen izolovaný stack esl-bench)")
    sub = parser.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("poll")
    p.add_argument("--runs", type=int, default=2)
    p.add_argument("--flap", type=int, default=0)
    p.add_argument("--profile", action="store_true")
    p = sub.add_parser("campaign")
    p.add_argument("--affect-share", type=float, default=0.2)
    p.add_argument("--wait", action="store_true", help="čekat na zpracování + readback vzniklých položek")
    p.add_argument("--timeout", type=int, default=900)
    p = sub.add_parser("jobs")
    p.add_argument("--sizes", default="100,1000")
    p.add_argument("--mode", choices=["sync", "celery", "dispatch"], default="sync")
    p.add_argument("--split", type=int, default=0, help="velikost jednoho jobu (0 = jeden job na tenant)")
    p.add_argument("--timeout", type=int, default=1800)
    p = sub.add_parser("retry")
    p.add_argument("--history", default="10000,100000")
    p.add_argument("--stale", type=int, default=200)
    p.add_argument("--exhaust", type=int, default=50)
    p = sub.add_parser("events")
    p.add_argument("--history", default="1000,10000,50000")
    p = sub.add_parser("audit")
    p.add_argument("--history", default="10000,50000,100000")
    p = sub.add_parser("api")
    p.add_argument("--requests", type=int, default=30)
    p.add_argument("--concurrency", type=int, default=8)
    p.add_argument("--duration", type=int, default=30)
    sub.add_parser("api-queries")
    p = sub.add_parser("esl-api")
    p.add_argument("--requests", type=int, default=60)
    p = sub.add_parser("search")
    p.add_argument("--products", default="10000,50000,100000")
    p.add_argument("--requests", type=int, default=30)
    sub.add_parser("dbinfo")
    p = sub.add_parser("overlap")
    p.add_argument("--timeout", type=int, default=900)
    p = sub.add_parser("erp")
    p.add_argument("--wait", action="store_true", help="čekat na zpracování + readback vzniklých položek")
    p.add_argument("--timeout", type=int, default=900)
    # PERF-2D (perf/perf2d.py)
    p = sub.add_parser("audit2")
    p.add_argument("--history", default="200000")
    p.add_argument("--requests", type=int, default=40)
    p = sub.add_parser("search2")
    p.add_argument("--products", default="10000,50000,100000")
    p.add_argument("--requests", type=int, default=40)
    p = sub.add_parser("dashboard")
    p.add_argument("--requests", type=int, default=60)
    p.add_argument("--concurrency", type=int, default=8)
    p.add_argument("--duration", type=int, default=20)
    p = sub.add_parser("campaigns2")
    p.add_argument("--campaigns", type=int, default=3000)
    p.add_argument("--requests", type=int, default=60)
    p = sub.add_parser("renders")
    p.add_argument("--history-per-device", type=int, default=0)
    p.add_argument("--retention-days", type=int, default=30)
    p.add_argument("--apply", action="store_true", help="skutečný retention běh (JEN bench DB)")
    p = sub.add_parser("load2d")
    p.add_argument("--concurrency", type=int, default=8)
    p.add_argument("--duration", type=int, default=30)
    args = parser.parse_args(argv)
    if args.cmd == "erp":
        from perf import erp
        erp.wl_erp(args)
        return 0
    if args.cmd in ("audit2", "search2", "dashboard", "campaigns2", "renders", "load2d"):
        from perf import perf2d
        getattr(perf2d, f"wl_{args.cmd}")(args)
        return 0

    if args.cmd in ("events", "audit"):
        from perf import history
        getattr(history, f"wl_{args.cmd}")(args)
    elif args.cmd in ("api", "api-queries", "search", "esl-api"):
        from perf import api
        {"api": api.wl_api, "api-queries": api.wl_api_queries, "search": api.wl_search,
         "esl-api": api.wl_esl_api}[args.cmd](args)
    else:
        {"poll": wl_poll, "campaign": wl_campaign, "jobs": wl_jobs, "retry": wl_retry, "dbinfo": wl_dbinfo,
         "overlap": wl_overlap}[args.cmd](args)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except guard.BenchRefused as exc:
        print(str(exc), file=sys.stderr)
        sys.exit(3)
