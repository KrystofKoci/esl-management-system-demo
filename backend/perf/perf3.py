"""
PERF-3: integrovaný souběžný load & stability test (NEPRODUKČNÍ, jen izolovaný stack esl-bench).

    python -m perf.perf3 --duration 1200 --drain 900

Ve STEJNÉM časovém okně běží (vše přes KANONICKÉ produkční cesty, žádná vlastní logika):
  - Celery Beat (produkční schedule, spouští ho orchestrace hostu jako kontejner esl-bench-beat):
    poll_device_states */5 min (fronta polling, worker conc 1), reconcile kampaní/promocí každou minutu,
    redispatch/recovery sweepery, notifikace;
  - updates worker (conc 8) a default worker (conc 2) — fan-out aktualizací;
  - 8 HTTP API klientů (uzavřená smyčka) nad reálným backendem + sondy tenant/store izolace;
  - časová osa ERP importů (`sync_service.run_sync`, stejná cesta jako POST /api/integrations/{id}/sync)
    a životního cyklu kampaní (aktivace přes beat reconcile, ukončení, překryv, zrušení);
  - řízený 60s výpadek updates workeru (stop/start dělá orchestrace hostu podle `t0.txt`).
Sampler (2 s): délky Redis front, pending položky + stáří nejstarší QUEUED, DB spojení, poll lock,
periodic_task_runs pollu. Po okně: drain, pak kontroly korektnosti (izolace, priorita cen, AUTO/FIXED přes
kanonický render fingerprint, idempotence, rodičovské joby, duplicitní incidenty, dokončení obnovitelných).
PASS/FAIL kritéria: perf-results/perf3-criteria.md (stanovena před během). Výsledek: perf3-<ts>.json.
"""
from __future__ import annotations

import argparse
import json
import os
import random
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone

from perf.api import BASE_URL, login, pct
from perf.instrument import write_result
from perf.run import dataset, open_db, q1, rows

POLL_TASK = "app.worker.poll_device_states"


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _text(sql):
    from sqlalchemy import text
    return text(sql)


# ============================================================================ pre-checks

def precheck(db) -> dict:
    """Izolace (guard už prošel v open_db) + topologie workerů."""
    import redis
    from sqlalchemy.engine.url import make_url

    from app.core.config import settings
    from app.worker import celery_app

    url = make_url(settings.DATABASE_URL)
    out = {
        "db_host": url.host, "db_name": url.database,
        "current_database": q1(db, "SELECT current_database()"),
        "redis_hosts": sorted({make_url(u).host for u in (settings.REDIS_URL, settings.CELERY_BROKER_URL,
                                                             settings.CELERY_RESULT_BACKEND)}),
        "environment": settings.ENVIRONMENT, "bench_marker": os.environ.get("ESL_BENCH_STACK"),
        "tenants_non_bench": q1(db, "SELECT count(*) FROM tenants WHERE slug NOT LIKE 'bench-%'"),
        "redis_ping": redis.Redis.from_url(settings.REDIS_URL).ping(),
        "render_retention_enabled": settings.RENDER_RETENTION_ENABLED,
        "max_connections": int(q1(db, "SHOW max_connections")),
    }
    insp = celery_app.control.inspect(timeout=10)
    aq, stats = insp.active_queues() or {}, insp.stats() or {}
    out["workers"] = {h: {"queues": sorted(q["name"] for q in qs),
                          "concurrency": stats.get(h, {}).get("pool", {}).get("max-concurrency")}
                      for h, qs in aq.items()}
    conc = {q: w["concurrency"] for w in out["workers"].values() for q in w["queues"]}
    out["topology_ok"] = conc == {"polling": 1, "updates": 8, "celery": 2}
    out["isolation_ok"] = (out["db_host"] == "db-bench" and out["current_database"] == "esl_bench"
                           and out["redis_hosts"] == ["redis-bench"] and out["tenants_non_bench"] == 0
                           and out["environment"] == "benchmark" and not out["render_retention_enabled"])
    return out


# ============================================================================ API load + isolation probes

class ApiLoad:
    def __init__(self, fx: dict, stop: threading.Event):
        self.fx, self.stop = fx, stop
        self.records: list[tuple] = []          # (t_epoch, role, path, status, ms)
        self.errors: list[dict] = []
        self.probes: list[dict] = []
        self.lock = threading.Lock()

    def _mix(self):
        f = self.fx
        t0 = ["/api/dashboard/summary", "/api/dashboard/events?unresolved_only=true&limit=20",
              "/api/notifications/unread-count", "/api/esl?limit=50", "/api/products?q=mléko",
              "/api/promotions/campaigns?limit=51", "/api/audit/page?limit=100",
              f"/api/esl?limit=50&store_id={f['store_a']}"]
        search = ["/api/products?q=Mad", "/api/products?q=mléko", "/api/products?limit=50",
                  f"/api/products?q={f['search_ean']}", "/api/products?q=zzqxw"]
        return ([("t0_admin", p) for p in t0] + [("t0_manager", p) for p in t0]
                + [("search_admin", p) for p in search])

    def worker(self, idx: int, headers: dict) -> None:
        import httpx
        mix = self._mix()
        rng = random.Random(idx)
        with httpx.Client(base_url=BASE_URL, timeout=30) as c:
            while not self.stop.is_set():
                role, path = rng.choice(mix)
                t = time.time()
                s = time.perf_counter()
                try:
                    r = c.get(path, headers=headers[role])
                    ms = (time.perf_counter() - s) * 1000
                    with self.lock:
                        self.records.append((t, role, path.split("?")[0], r.status_code, ms))
                        if r.status_code >= 400:
                            self.errors.append({"t": t, "path": path, "status": r.status_code, "body": r.text[:200]})
                except Exception as e:  # noqa: BLE001
                    with self.lock:
                        self.records.append((t, role, path.split("?")[0], 0, (time.perf_counter() - s) * 1000))
                        self.errors.append({"t": t, "path": path, "status": "transport", "body": repr(e)[:200]})

    def prober(self, headers: dict) -> None:
        """Tenant/store izolace přes skutečné API (každých 15 s, mimo latenční statistiky)."""
        import httpx
        f = self.fx
        with httpx.Client(base_url=BASE_URL, timeout=30) as c:
            while not self.stop.is_set():
                res = {"t": time.time(), "violations": []}
                try:
                    r = c.get(f"/api/esl/{f['other_tenant_device']}", headers=headers["t0_admin"])
                    if r.status_code != 404:
                        res["violations"].append(f"cross-tenant device detail -> {r.status_code}")
                    r = c.get(f"/api/esl/{f['other_store_device']}", headers=headers["t0_manager"])
                    if r.status_code not in (403, 404):
                        res["violations"].append(f"manager foreign-store device detail -> {r.status_code}")
                    r = c.get("/api/esl?limit=200", headers=headers["t0_manager"])
                    body = r.json()
                    bad = [i for i in body.get("items", []) if i.get("store_id") not in f["manager_store_ids"]]
                    if r.status_code != 200 or bad or body.get("total") != f["manager_device_count"]:
                        res["violations"].append(f"manager esl list: status={r.status_code} foreign={len(bad)} "
                                                 f"total={body.get('total')} expected={f['manager_device_count']}")
                    r = c.get("/api/audit/page?limit=200", headers=headers["t0_manager"])
                    bad = [i for i in r.json().get("items", []) if i.get("store_id") not in f["manager_store_ids"]]
                    if r.status_code != 200 or bad:
                        res["violations"].append(f"manager audit: status={r.status_code} foreign={len(bad)}")
                    r = c.get(f"/api/products?q={f['t0_ean']}", headers=headers["search_admin"])
                    if r.status_code != 200 or r.json():
                        res["violations"].append(f"cross-tenant product search -> {r.status_code}")
                    r = c.get("/api/promotions/campaigns?limit=200", headers=headers["search_admin"])
                    if r.status_code != 200 or r.json():
                        res["violations"].append(f"cross-tenant campaigns -> {r.status_code}")
                except Exception as e:  # noqa: BLE001
                    res["violations"].append(f"probe error {e!r}"[:200])
                with self.lock:
                    self.probes.append(res)
                self.stop.wait(15)

    def summary(self, t0: float) -> dict:
        recs = list(self.records)
        lat = [r[4] for r in recs]
        dur = (max(r[0] for r in recs) - min(r[0] for r in recs)) if recs else 1
        per_min, per_path = {}, {}
        for r in recs:
            per_min.setdefault(int((r[0] - t0) // 60), []).append(r[4])
            per_path.setdefault(r[2], []).append(r[4])
        return {
            "requests": len(recs), "rps": round(len(recs) / dur, 1),
            "p50_ms": pct(lat, 50), "p95_ms": pct(lat, 95), "p99_ms": pct(lat, 99),
            "max_ms": round(max(lat), 1) if lat else None,
            "errors_5xx": sum(1 for r in recs if r[3] >= 500), "errors_4xx": sum(1 for r in recs if 400 <= r[3] < 500),
            "errors_transport": sum(1 for r in recs if r[3] == 0), "error_samples": self.errors[:20],
            "per_minute": [{"minute": m, "n": len(v), "rps": round(len(v) / 60, 1), "p50_ms": pct(v, 50),
                            "p95_ms": pct(v, 95), "p99_ms": pct(v, 99)} for m, v in sorted(per_min.items())],
            "per_path": {p: {"n": len(v), "p50_ms": pct(v, 50), "p95_ms": pct(v, 95), "p99_ms": pct(v, 99)}
                         for p, v in sorted(per_path.items())},
            "isolation_probes": len(self.probes),
            "isolation_violations": [v for p in self.probes for v in p["violations"]],
        }


# ============================================================================ sampler

def sampler(stop: threading.Event, t0: float, since: datetime, out: list) -> None:
    import redis

    from app.core.config import settings
    from app.db.session import SessionLocal
    from app.worker import POLL_LOCK_NAME

    broker = redis.Redis.from_url(settings.CELERY_BROKER_URL)
    db = SessionLocal()
    try:
        while not stop.is_set():
            try:
                s = {"t": round(time.time() - t0, 1),
                     "q_celery": broker.llen("celery"), "q_polling": broker.llen("polling"),
                     "q_updates": broker.llen("updates"),
                     "poll_lock": bool(broker.keys(f"*{POLL_LOCK_NAME}*"))}
                r = db.execute(_text("""
                    SELECT count(*) FILTER (WHERE status='QUEUED'), count(*) FILTER (WHERE status='PROCESSING'),
                           count(*) FILTER (WHERE status='RETRYING'),
                           extract(epoch from now() - min(created_at) FILTER (WHERE status='QUEUED'))
                    FROM esl_update_job_items WHERE created_at >= :s"""), {"s": since}).one()
                s.update(items_queued=r[0], items_processing=r[1], items_retrying=r[2],
                         oldest_queued_age_s=round(float(r[3]), 1) if r[3] is not None else None)
                c = db.execute(_text("""
                    SELECT count(*), count(*) FILTER (WHERE state='active'),
                           count(*) FILTER (WHERE state LIKE 'idle in transaction%'),
                           count(*) FILTER (WHERE wait_event_type='Lock')
                    FROM pg_stat_activity WHERE datname=current_database() AND pid<>pg_backend_pid()""")).one()
                s.update(db_conn_total=c[0], db_conn_active=c[1], db_idle_in_tx=c[2], db_lock_waits=c[3])
                p = db.execute(_text("""SELECT last_started_at, last_succeeded_at, last_failed_at, last_duration_ms,
                                               last_skipped_at, last_skip_reason, last_result
                                        FROM periodic_task_runs WHERE task_name=:n"""), {"n": POLL_TASK}).first()
                if p:
                    s["poll_run"] = {"started": p[0].isoformat() if p[0] else None,
                                     "succeeded": p[1].isoformat() if p[1] else None,
                                     "failed": p[2].isoformat() if p[2] else None, "duration_ms": p[3],
                                     "skipped": p[4].isoformat() if p[4] else None, "skip_reason": p[5],
                                     "result": p[6]}
                db.commit()
                out.append(s)
            except Exception as e:  # noqa: BLE001
                db.rollback()
                out.append({"t": round(time.time() - t0, 1), "sampler_error": repr(e)[:200]})
            stop.wait(2)
    finally:
        db.close()


# ============================================================================ scenario timeline

class Scenario:
    """ERP importy + životní cyklus kampaní v daných offsetech od t0 (vlastní DB session)."""

    def __init__(self, fx: dict, t0: float, stop: threading.Event):
        self.fx, self.t0, self.stop = fx, t0, stop
        self.timeline: list[dict] = []
        self.campaigns: dict[str, dict] = {}
        self.erp: list[dict] = []

    def log(self, event: str, **kw) -> dict:
        e = {"t": round(time.time() - self.t0, 1), "at": utcnow().isoformat(), "event": event, **kw}
        self.timeline.append(e)
        print(f"[perf3] t={e['t']:>7}s {event} {json.dumps(kw, default=str)[:300]}", flush=True)
        return e

    def erp_import(self, db, label: str, *, promos: list) -> None:
        from app.models.integration import Integration
        from app.services.providers.base import ProviderProduct, ProviderPromotion
        from app.services.sync_service import run_sync
        from perf.erp import BenchProvider

        f = self.fx
        feed = [ProviderProduct(external_id=e, ean=ean, sku=sku, name=n, price=f["prices"][e])
                for e, ean, sku, n in f["catalog"]]
        promo_feed = [ProviderPromotion(product_external_id=e, promo_price=round(f["prices"][e] * factor, 2),
                                        starts_at=f["promo_start"], ends_at=f["promo_end"]) for e, factor in promos]
        jobs_before = q1(db, "SELECT count(*) FROM esl_update_jobs WHERE reason IN ('ERP_SYNC','ERP_SYNC_PROMOTION')")
        db.commit()
        started = utcnow()
        s = time.perf_counter()
        sync = run_sync(db, db.get(Integration, f["integration_id"]), BenchProvider(feed, promo_feed))
        wall = round(time.perf_counter() - s, 3)
        jobs_after = q1(db, "SELECT count(*) FROM esl_update_jobs WHERE reason IN ('ERP_SYNC','ERP_SYNC_PROMOTION')")
        db.commit()
        rec = {"label": label, "started": started.isoformat(), "request_s": wall, "status": sync.status.value,
               "price_changes": sync.price_changes, "errors": sync.errors, "jobs_created": jobs_after - jobs_before,
               "promotions_in_feed": len(promo_feed)}
        self.erp.append(rec)
        self.log("erp_import", **rec)
        db.expunge_all()

    def new_campaign(self, db, key: str, products: list, factor: float, background: str, start_in_s: int) -> None:
        from app.models.campaign import PromotionCampaign, PromotionCampaignItem, PromotionCampaignStore
        f = self.fx
        starts = utcnow() + timedelta(seconds=start_in_s)
        cid = uuid.uuid4()
        db.add(PromotionCampaign(id=cid, tenant_id=f["tenant_id"], name=f"PERF-3 {key}", status="SCHEDULED",
                                 starts_at=starts, ends_at=starts + timedelta(days=5), background=background,
                                 display_options={}, source="MANUAL", version=1))
        db.flush()
        for sid in f["store_ids"]:
            db.add(PromotionCampaignStore(tenant_id=f["tenant_id"], campaign_id=cid, store_id=sid))
        for pid, price in products:
            db.add(PromotionCampaignItem(tenant_id=f["tenant_id"], campaign_id=cid, product_id=pid,
                                         promo_price=round(float(price) * factor, 2)))
        db.commit()
        self.campaigns[key] = {"id": str(cid), "starts_at": starts.isoformat(), "products": len(products)}
        self.log("campaign_created", key=key, starts_in_s=start_in_s, products=len(products), background=background)

    def end_campaign(self, db, key: str, in_s: int) -> None:
        ends = utcnow() + timedelta(seconds=in_s)
        db.execute(_text("UPDATE promotion_campaigns SET ends_at=:e WHERE id=:c"), {"e": ends, "c": self.campaigns[key]["id"]})
        db.commit()
        self.campaigns[key]["ends_at"] = ends.isoformat()
        self.log("campaign_end_scheduled", key=key, ends_in_s=in_s)

    def cancel_campaign(self, db, key: str) -> None:
        db.execute(_text("UPDATE promotion_campaigns SET status='CANCELLED', cancelled_at=now() WHERE id=:c"),
                   {"c": self.campaigns[key]["id"]})
        db.commit()
        self.campaigns[key]["cancelled_at"] = utcnow().isoformat()
        self.log("campaign_cancelled", key=key)

    def run(self, plan: list) -> None:
        from app.db.session import SessionLocal
        db = SessionLocal()
        self.planned, self.executed = len(plan), 0
        try:
            for offset, fn in plan:
                delay = self.t0 + offset - time.time()
                if delay > 0 and self.stop.wait(delay):
                    break
                try:
                    fn(db)
                    self.executed += 1
                except Exception as e:  # noqa: BLE001
                    db.rollback()
                    self.log("scenario_error", error=repr(e)[:300])
        finally:
            db.close()


# ============================================================================ fixtures

def fixtures(db) -> dict:
    from app.models.integration import Integration
    from app.models.product import Product

    t0 = q1(db, "SELECT tenant_id FROM esl_devices GROUP BY 1 ORDER BY count(*) DESC LIMIT 1")
    slug = q1(db, "SELECT slug FROM tenants WHERE id=:t", t=t0)
    idx = slug.replace("bench-t", "")
    store_ids = [r[0] for r in rows(db, "SELECT id FROM stores WHERE tenant_id=:t ORDER BY external_id", t=t0)]
    mgr_email = f"manager0@t{idx}.bench"
    mgr_stores = [str(r[0]) for r in rows(db, """SELECT us.store_id FROM user_stores us JOIN users u ON u.id=us.user_id
                                                  WHERE u.email=:e""", e=mgr_email)]
    products = db.query(Product).filter(Product.tenant_id == t0).order_by(Product.external_erp_id).all()
    catalog = [(p.external_erp_id, p.ean, p.sku, p.name) for p in products]
    prices = {p.external_erp_id: float(p.base_price) for p in products}
    assigned = rows(db, """SELECT p.id, p.base_price, p.external_erp_id FROM products p WHERE p.tenant_id=:t AND EXISTS
                           (SELECT 1 FROM esl_devices d WHERE d.assigned_product_id=p.id AND d.store_id IS NOT NULL)
                           ORDER BY p.id""", t=t0)
    integration_id = db.query(Integration).filter(Integration.tenant_id == t0).first().id
    db.expunge_all()
    now = utcnow()
    return {
        "tenant_id": t0, "slug": slug, "idx": idx, "store_ids": store_ids, "store_a": str(store_ids[0]),
        "manager_email": mgr_email, "manager_store_ids": mgr_stores,
        "manager_device_count": q1(db, "SELECT count(*) FROM esl_devices WHERE tenant_id=:t "
                                       "AND store_id = ANY(CAST(:s AS uuid[]))", t=t0, s=mgr_stores),
        "other_tenant_device": str(q1(db, "SELECT id FROM esl_devices WHERE tenant_id<>:t ORDER BY hardware_id LIMIT 1", t=t0)),
        "other_store_device": str(q1(db, "SELECT id FROM esl_devices WHERE tenant_id=:t AND store_id IS NOT NULL "
                                         "AND store_id <> ALL(CAST(:s AS uuid[])) ORDER BY hardware_id LIMIT 1",
                                     t=t0, s=mgr_stores)),
        "t0_ean": q1(db, "SELECT ean FROM products WHERE tenant_id=:t ORDER BY ean LIMIT 1", t=t0),
        "search_ean": q1(db, """SELECT p.ean FROM products p JOIN tenants t ON t.id=p.tenant_id
                                WHERE t.slug='bench-search' ORDER BY p.sku OFFSET 5000 LIMIT 1"""),
        "catalog": catalog, "prices": prices, "assigned": [(r[0], float(r[1]), r[2]) for r in assigned],
        "integration_id": integration_id,
        "promo_start": (now - timedelta(hours=1)).isoformat(), "promo_end": (now + timedelta(days=5)).isoformat(),
    }


# ============================================================================ post-run analysis

def drain(db, since: datetime, timeout: int) -> dict:
    import redis

    from app.core.config import settings
    broker = redis.Redis.from_url(settings.CELERY_BROKER_URL)
    s = time.perf_counter()
    while True:
        pending = q1(db, "SELECT count(*) FROM esl_update_job_items WHERE created_at >= :s AND status IN "
                         "('QUEUED','PROCESSING','RETRYING')", s=since)
        qlen = broker.llen("updates")
        db.commit()
        if (pending == 0 and qlen == 0) or time.perf_counter() - s > timeout:
            return {"drain_s": round(time.perf_counter() - s, 1), "pending_left": pending, "updates_queue_left": qlen}
        time.sleep(3)


def sim_state(hardware_ids: list[str]) -> dict:
    import redis

    from app.adapters.esl.simulator import device_state_key, hardware_index_key
    from app.core.config import settings
    r = redis.Redis.from_url(settings.REDIS_URL, decode_responses=True)
    out = {}
    for i in range(0, len(hardware_ids), 500):
        chunk = hardware_ids[i:i + 500]
        # 8A-2B-3: stav je pod klíčem connection — tu k hardware_id dohledá index simulátoru.
        connections = r.mget([hardware_index_key(h) for h in chunk])
        for hw, raw in zip(chunk, r.mget([device_state_key(c, h) for c, h in zip(connections, chunk)])):
            st = json.loads(raw) if raw else None
            out[hw] = None if st is None else {"online": st.get("online", False), "always_fail": st.get("always_fail", False),
                                               "apply_probability": st.get("apply_probability", 1.0)}
    return out


def designed_failure(st: dict | None) -> bool:
    return st is None or (not st["online"]) or st["always_fail"] or float(st["apply_probability"]) < 1.0


def update_stats(db, since: datetime, outage) -> dict:
    items = rows(db, """SELECT i.status, i.attempts, extract(epoch from i.completed_at - i.created_at), j.reason,
                               i.created_at, i.completed_at, d.hardware_id
                        FROM esl_update_job_items i JOIN esl_update_jobs j ON j.id=i.job_id
                        JOIN esl_devices d ON d.id=i.esl_device_id WHERE i.created_at >= :s""", s=since)
    sims = sim_state(sorted({r[6] for r in items}))
    by_status, by_reason = {}, {}
    lat_all, lat_out, lat_in = [], [], []
    failed_expected = failed_unexpected = 0
    unexpected_samples = []
    for st, _attempts, lat, reason, created, _completed, hw in items:
        by_status[st] = by_status.get(st, 0) + 1
        br = by_reason.setdefault(reason, {"items": 0, "lat": []})
        br["items"] += 1
        if st == "FAILED":
            if designed_failure(sims.get(hw)):
                failed_expected += 1
            else:
                failed_unexpected += 1
                unexpected_samples.append(hw)
        if lat is not None and st == "SUCCESS":
            lat_all.append(float(lat))
            br["lat"].append(float(lat))
            in_outage = outage is not None and outage[0] <= created <= outage[1]
            (lat_in if in_outage else lat_out).append(float(lat))
    per_min: dict = {}
    for r in items:
        if r[5] is not None:
            m = int((r[5] - since).total_seconds() // 60)
            per_min[m] = per_min.get(m, 0) + 1
    return {
        "items": len(items), "by_status": by_status,
        "failed_expected_designed": failed_expected, "failed_unexpected": failed_unexpected,
        "failed_unexpected_samples": unexpected_samples[:10],
        "retried_items": sum(1 for r in items if (r[1] or 0) > 1),
        "max_attempts_seen": max((r[1] or 0) for r in items) if items else 0,
        "latency_s": {"p50": pct(lat_all, 50), "p95": pct(lat_all, 95), "p99": pct(lat_all, 99),
                      "max": round(max(lat_all), 1) if lat_all else None},
        "latency_outside_outage_s": {"n": len(lat_out), "p50": pct(lat_out, 50), "p95": pct(lat_out, 95),
                                     "max": round(max(lat_out), 1) if lat_out else None},
        "latency_outage_items_s": {"n": len(lat_in), "p50": pct(lat_in, 50), "p95": pct(lat_in, 95),
                                   "max": round(max(lat_in), 1) if lat_in else None},
        "by_reason": {k: {"items": v["items"], "p50_s": pct(v["lat"], 50), "p95_s": pct(v["lat"], 95),
                          "max_s": round(max(v["lat"]), 1) if v["lat"] else None} for k, v in by_reason.items()},
        "completions_per_minute": {str(k): v for k, v in sorted(per_min.items())},
        "peak_items_per_s_1min": round(max(per_min.values()) / 60, 1) if per_min else 0,
    }


def outage_stats(db, outage) -> dict:
    start, end = outage
    r = rows(db, """SELECT count(*), count(*) FILTER (WHERE status='SUCCESS'),
                           count(*) FILTER (WHERE status='FAILED'),
                           count(*) FILTER (WHERE status IN ('QUEUED','PROCESSING','RETRYING')), max(completed_at)
                    FROM esl_update_job_items WHERE created_at BETWEEN :a AND :b""", a=start, b=end)[0]
    return {"items_created_during_outage": r[0], "success": r[1], "failed": r[2], "pending_left": r[3],
            "last_completed_after_restart_s": round((r[4] - end).total_seconds(), 1) if r[4] else None}


def campaign_activation(db, campaigns: dict) -> dict:
    out = {}
    for key, c in campaigns.items():
        starts = datetime.fromisoformat(c["starts_at"])
        r = rows(db, """SELECT count(*), min(j.created_at), max(i.completed_at),
                               count(*) FILTER (WHERE i.status='SUCCESS'), count(*) FILTER (WHERE i.status='FAILED'),
                               count(*) FILTER (WHERE i.status IN ('QUEUED','PROCESSING','RETRYING'))
                        FROM esl_update_job_items i JOIN esl_update_jobs j ON j.id=i.job_id
                        WHERE j.reason='CAMPAIGN_LIFECYCLE' AND j.created_at >= :a AND j.created_at < :b""",
                 a=starts, b=starts + timedelta(seconds=150))[0]
        out[key] = {"starts_at": c["starts_at"], "items": r[0], "success": r[3], "failed": r[4], "pending": r[5],
                    "first_job_after_start_s": round((r[1] - starts).total_seconds(), 1) if r[1] else None,
                    "all_done_after_start_s": round((r[2] - starts).total_seconds(), 1) if r[2] else None}
    return out


def correctness(db, fx: dict, since: datetime, scen: Scenario) -> dict:
    from app.services.esl_update_service import reconcile_campaign_render_state, reconcile_promotion_prices

    res: dict = {}
    # G1 SQL izolace
    res["isolation_sql"] = {
        "item_vs_device_tenant": q1(db, """SELECT count(*) FROM esl_update_job_items i JOIN esl_devices d ON d.id=i.esl_device_id
                                           WHERE i.created_at >= :s AND i.tenant_id <> d.tenant_id""", s=since),
        "item_vs_job_tenant": q1(db, """SELECT count(*) FROM esl_update_job_items i JOIN esl_update_jobs j ON j.id=i.job_id
                                        WHERE i.created_at >= :s AND i.tenant_id <> j.tenant_id""", s=since),
        "render_vs_device_tenant": q1(db, """SELECT count(*) FROM esl_renders r JOIN esl_devices d ON d.id=r.esl_device_id
                                             WHERE r.created_at >= :s AND r.tenant_id <> d.tenant_id""", s=since),
        "render_vs_product_tenant": q1(db, """SELECT count(*) FROM esl_renders r JOIN products p ON p.id=r.product_id
                                              WHERE r.created_at >= :s AND r.tenant_id <> p.tenant_id""", s=since),
        "device_product_tenant_mismatch": q1(db, """SELECT count(*) FROM esl_devices d JOIN products p ON p.id=d.assigned_product_id
                                                    WHERE d.tenant_id <> p.tenant_id"""),
        "campaign_or_erp_items_other_tenants": q1(db, """SELECT count(*) FROM esl_update_job_items i JOIN esl_update_jobs j ON j.id=i.job_id
            WHERE i.created_at >= :s AND j.reason IN ('CAMPAIGN_LIFECYCLE','ERP_SYNC','ERP_SYNC_PROMOTION') AND j.tenant_id <> :t""",
            s=since, t=fx["tenant_id"]),
    }
    db.commit()
    # PERF-3-FIX-01 pořadí: main už dokončil všechny události a drain -> G5 rodičovské joby, G6 incidenty,
    # G2 koncový stav/fingerprint, G3 priorita cen -> AŽ NAKONEC G4 idempotence (sama může zakládat joby)
    # -> druhý drain + kontrola jobů, které idempotence případně založila.
    # G5 rodičovské joby (stejné pravidlo jako recompute_job_status)
    res["parent_jobs"] = parent_jobs(db, since)
    # G6 duplicitní aktivní incidenty
    res["duplicate_active_incidents"] = q1(db, """SELECT count(*) FROM (SELECT tenant_id, entity_type, entity_id, event_type
        FROM system_events WHERE NOT is_resolved GROUP BY 1,2,3,4 HAVING count(*) > 1) x""")
    db.commit()
    res.update(_end_state_and_priority(db, fx, since))
    # G4 idempotence (po drainu a po vyhodnocení koncového stavu)
    jobs_before = q1(db, "SELECT count(*) FROM esl_update_jobs")
    db.commit()
    now = utcnow()
    rc = reconcile_campaign_render_state(db, now=now)
    rp = reconcile_promotion_prices(db, now=now)
    db.commit()
    jobs_mid = q1(db, "SELECT count(*) FROM esl_update_jobs")
    db.commit()
    scen.erp_import(db, "post-drain identical import (idempotence)", promos=fx["final_promos"])
    jobs_after = q1(db, "SELECT count(*) FROM esl_update_jobs")
    db.commit()
    res["idempotence"] = {"reconcile_campaign": {k: rc.get(k) for k in ("candidates_checked", "jobs_created", "errors")},
                          "reconcile_promotion": {k: rp.get(k) for k in ("devices_checked", "devices_drifted",
                                                                         "jobs_created", "errors")},
                          "jobs_from_reconcile": jobs_mid - jobs_before, "jobs_from_identical_erp": jobs_after - jobs_mid}
    if jobs_after > jobs_before:
        res["idempotence"]["drain_after"] = drain(db, since, 300)
        res["parent_jobs_after_idempotence"] = parent_jobs(db, since)
    return res


def parent_jobs(db, since: datetime) -> dict:
    matrix = rows(db, """
        WITH agg AS (SELECT j.id, j.status, bool_and(i.status='SUCCESS') all_ok,
                            bool_or(i.status IN ('QUEUED','PROCESSING')) any_run, bool_or(i.status='RETRYING') any_retry
                     FROM esl_update_jobs j JOIN esl_update_job_items i ON i.job_id=j.id
                     WHERE j.created_at >= :s GROUP BY j.id, j.status)
        SELECT status, CASE WHEN all_ok THEN 'SUCCESS' WHEN any_run THEN 'PROCESSING' WHEN any_retry THEN 'RETRYING'
                            ELSE 'FAILED' END expected, count(*) FROM agg GROUP BY 1, 2""", s=since)
    out = {"matrix": [{"status": a, "expected": b, "count": c} for a, b, c in matrix],
           "mismatches": sum(c for a, b, c in matrix if a != b),
           "non_terminal": sum(c for a, _b, c in matrix if a not in ("SUCCESS", "FAILED")),
           "jobs_without_items": q1(db, """SELECT count(*) FROM esl_update_jobs j WHERE j.created_at >= :s
                                     AND NOT EXISTS (SELECT 1 FROM esl_update_job_items i WHERE i.job_id=j.id)""", s=since)}
    db.commit()
    return out


def _end_state_and_priority(db, fx: dict, since: datetime) -> dict:
    """G2 koncový stav vs kanonické rozhodnutí (cena + šablona AUTO/FIXED + pozadí v fingerprintu) + G3 priorita."""
    from app.models.esl import ESLDevice
    from app.models.product import Product
    from app.services.esl_update_service import RenderDecisionFailed, resolve_render_decision
    from app.services.pricing_service import resolve_effective_pricing

    res: dict = {}
    devs = db.query(ESLDevice).filter(ESLDevice.assigned_product_id.isnot(None), ESLDevice.store_id.isnot(None)).all()
    last_item = {r[0]: r[1] for r in rows(db, """SELECT DISTINCT ON (esl_device_id) esl_device_id, status
                 FROM esl_update_job_items WHERE created_at >= :s ORDER BY esl_device_id, created_at DESC, id DESC""", s=since)}
    sims = sim_state([d.hardware_id for d in devs])
    products = {p.id: p for p in db.query(Product).filter(Product.id.in_({d.assigned_product_id for d in devs})).all()}
    roles = {r[0]: str(r[1]) for r in rows(db, "SELECT v.id, t.role FROM esl_template_versions v JOIN esl_templates t ON t.id=v.template_id")}
    tcache, pcache = {}, {}
    now = utcnow()
    g2 = {"checked_touched": 0, "match_touched": 0, "mismatch_touched": [], "checked_all_eligible": 0,
          "match_all_eligible": 0, "by_source": {}, "by_mode": {}, "by_source_mode": {}, "auto_role_violations": 0,
          "fixed_template_violations": 0, "decision_failed": 0, "skipped_designed_failure": 0}
    for d in devs:
        if designed_failure(sims.get(d.hardware_id)):
            g2["skipped_designed_failure"] += 1
            continue
        try:
            pricing, tv, _bg, fp = resolve_render_decision(db, d.tenant_id, d, products[d.assigned_product_id], now=now,
                                                          template_cache=tcache, pricing_cache=pcache)
        except RenderDecisionFailed:
            g2["decision_failed"] += 1
            continue
        g2["checked_all_eligible"] += 1
        g2["match_all_eligible"] += int(d.applied_fingerprint == fp)
        if last_item.get(d.id) != "SUCCESS":
            continue
        g2["checked_touched"] += 1
        ok = d.applied_fingerprint == fp
        g2["match_touched"] += int(ok)
        if not ok and len(g2["mismatch_touched"]) < 10:
            g2["mismatch_touched"].append(d.hardware_id)
        mode = "FIXED" if d.assigned_template_id else "AUTO"
        g2["by_source"][pricing.source] = g2["by_source"].get(pricing.source, 0) + 1
        g2["by_mode"][mode] = g2["by_mode"].get(mode, 0) + 1
        k = f"{pricing.source}/{mode}"
        g2["by_source_mode"][k] = g2["by_source_mode"].get(k, 0) + 1
        if mode == "AUTO":
            want = "BASIC" if pricing.source == "BASE" else "PROMO"
            if roles.get(tv.id, "").split(".")[-1] != want:
                g2["auto_role_violations"] += 1
        elif tv.template_id != d.assigned_template_id:
            g2["fixed_template_violations"] += 1
    res["end_state"] = g2
    db.rollback()
    # G3 explicitní priorita MANUAL(kampaň) > ERP > BASE na produktech tenantu (2 prodejny)
    final_campaign_pids = set(fx["final_campaign_pids"])
    final_promo_eids = {e for e, _f in fx["final_promos"]}
    pv = {"checked": 0, "violations": 0, "samples": [], "expected_counts": {}}
    by_eid = {p.external_erp_id: p for p in db.query(Product).filter(Product.tenant_id == fx["tenant_id"]).all()}
    for pid, _price, eid in fx["assigned"]:
        p = by_eid.get(eid)
        if p is None:
            continue
        expected = "CAMPAIGN" if pid in final_campaign_pids else ("ERP_PROMOTION" if eid in final_promo_eids else "BASE")
        for sid in fx["store_ids"][:2]:
            got = resolve_effective_pricing(db, fx["tenant_id"], sid, p, now=now).source
            pv["checked"] += 1
            pv["expected_counts"][expected] = pv["expected_counts"].get(expected, 0) + 1
            if got != expected:
                pv["violations"] += 1
                if len(pv["samples"]) < 10:
                    pv["samples"].append({"product": eid, "expected": expected, "got": got})
    res["price_priority"] = pv
    db.rollback()
    return res


def poll_cycles(samples: list) -> dict:
    cycles: dict = {}
    skips = set()
    for s in samples:
        p = s.get("poll_run")
        if not p or not p.get("started"):
            continue
        c = cycles.setdefault(p["started"], {"started": p["started"]})
        if p.get("succeeded") and p["succeeded"] >= p["started"]:
            c.update(succeeded=p["succeeded"], duration_s=round((p["duration_ms"] or 0) / 1000, 1), result=p.get("result"))
        if p.get("failed") and p["failed"] >= p["started"]:
            c["failed"] = p["failed"]
        if p.get("skipped"):
            skips.add((p["skipped"], p.get("skip_reason")))
    return {"cycles": sorted(cycles.values(), key=lambda c: c["started"]), "skips": sorted(skips)}


# ============================================================================ main

def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--duration", type=int, default=1200)
    ap.add_argument("--drain", type=int, default=900)
    ap.add_argument("--clients", type=int, default=8)
    args = ap.parse_args(argv)

    db, _engine = open_db()  # guard.enforce() — fail closed mimo esl-bench
    pre = precheck(db)
    print(f"[perf3] precheck isolation_ok={pre['isolation_ok']} topology_ok={pre['topology_ok']} "
          f"workers={pre['workers']}", flush=True)
    if not (pre["isolation_ok"] and pre["topology_ok"]):
        write_result("perf3-aborted", {"precheck": pre})
        return 2
    info = {"dataset": dataset(db), "precheck": pre, "args": vars(args)}
    fx = fixtures(db)
    rng = random.Random(3)
    assigned = fx["assigned"]
    c1 = rng.sample(assigned, max(1, len(assigned) // 5))                  # 20 % přiřazených produktů
    c2 = c1[: len(c1) // 2]                                                 # překryv s C1 (novější vyhrává)
    c1_eids = {a[2] for a in c1}
    others = [a for a in assigned if a[2] not in c1_eids]
    promo_set = [a[2] for a in c1[len(c1) // 2:][:60]] + [a[2] for a in rng.sample(others, 120)]
    promo_feed = [(e, 0.85) for e in promo_set]
    c3_eids = set(promo_set[: len(promo_set) // 2])
    c3_products = [a for a in assigned if a[2] in c3_eids]                  # kampaň + ERP promo -> CAMPAIGN
    removed = set(promo_set[len(promo_set) // 2:][: len(promo_set) // 6])   # promo odebrané -> BASE
    final_promos = [(e, 0.85) for e in promo_set if e not in removed]
    price_set_1 = rng.sample(sorted(fx["prices"]), len(fx["prices"]) // 10)
    price_set_2 = rng.sample(sorted(fx["prices"]), len(fx["prices"]) // 20)
    fx["final_campaign_pids"] = [a[0] for a in c3_products]
    fx["final_promos"] = final_promos
    info["design"] = {"tenant": fx["slug"], "catalog": len(fx["catalog"]), "assigned_products": len(assigned),
                      "c1_products": len(c1), "c2_products": len(c2), "promo_products": len(promo_set),
                      "c3_products": len(c3_products), "promo_removed": len(removed),
                      "erp_price_change_1": len(price_set_1), "erp_price_change_2": len(price_set_2)}
    print(f"[perf3] design {info['design']}", flush=True)

    import httpx
    with httpx.Client(base_url=BASE_URL, timeout=60) as c:
        headers = {"t0_admin": login(c, fx["slug"], f"admin@t{fx['idx']}.bench"),
                   "t0_manager": login(c, fx["slug"], fx["manager_email"]),
                   "search_admin": login(c, "bench-search", "admin@search.bench")}

    stop_load, stop_sampler = threading.Event(), threading.Event()
    results_dir = os.environ.get("BENCH_RESULTS_DIR", "/tmp")
    t0 = time.time()
    since = utcnow() - timedelta(seconds=1)
    with open(f"{results_dir}/t0.txt", "w") as fh:
        fh.write(f"{t0}\n")
    print(f"[perf3] t0={t0} ({since.isoformat()}) duration={args.duration}s clients={args.clients}", flush=True)

    samples: list = []
    api = ApiLoad(fx, stop_load)
    scen = Scenario(fx, t0, stop_load)

    def bump(eids, factor):
        for e in eids:
            fx["prices"][e] = round(fx["prices"][e] * factor, 2)

    plan = [
        (30, lambda db: (bump(price_set_1, 1.03), scen.erp_import(db, "ERP#1 price import 10% +3%", promos=[]))),
        (120, lambda db: scen.new_campaign(db, "C1", [(a[0], a[1]) for a in c1], 0.8, "YELLOW", 60)),
        (300, lambda db: scen.erp_import(db, "ERP#2 promotion activation", promos=promo_feed)),
        (420, lambda db: scen.new_campaign(db, "C2", [(a[0], a[1]) for a in c2], 0.75, "RED", 30)),
        (560, lambda db: scen.erp_import(db, "ERP#3 identical re-import (during outage)", promos=promo_feed)),
        (575, lambda db: (bump(price_set_2, 0.98),
                          scen.erp_import(db, "ERP#4 price import 5% -2% (during outage)", promos=promo_feed))),
        (720, lambda db: scen.end_campaign(db, "C1", 30)),
        (840, lambda db: scen.new_campaign(db, "C3", [(a[0], a[1]) for a in c3_products], 0.7, "RED", 30)),
        (960, lambda db: scen.cancel_campaign(db, "C2")),
        (1080, lambda db: scen.erp_import(db, "ERP#5 promotion removal (1/6 of promos)", promos=final_promos)),
    ]
    sampler_t = threading.Thread(target=sampler, args=(stop_sampler, t0, since, samples), daemon=True)
    others_t = [threading.Thread(target=api.prober, args=(headers,), daemon=True),
                threading.Thread(target=scen.run, args=(plan,), daemon=True)]
    others_t += [threading.Thread(target=api.worker, args=(i, headers), daemon=True) for i in range(args.clients)]
    sampler_t.start()
    for t in others_t:
        t.start()
    stop_load.wait(args.duration)
    stop_load.set()
    others_t[1].join()  # scénář: rozpracovaná událost se vždy dokončí PŘED drainem a vyhodnocením
    for t in others_t:
        t.join(timeout=180)
    t_load_end = time.time()
    timeline_complete = getattr(scen, "executed", 0) == len(plan)
    # Kontroly závislé na celé časové ose (G2 dotčená zařízení, G3, E2, F1) jsou rozhodující jen při úplném běhu.
    decisive = timeline_complete and args.duration >= 1200
    print(f"[perf3] load window done at t={round(t_load_end - t0, 1)}s; events {getattr(scen, 'executed', 0)}/{len(plan)} "
          f"timeline_complete={timeline_complete} decisive_timeline_checks={decisive}; draining", flush=True)

    outage = None
    try:
        with open(f"{results_dir}/outage.txt") as fh:
            a, b = fh.read().split()
            outage = (datetime.fromtimestamp(float(a), timezone.utc), datetime.fromtimestamp(float(b), timezone.utc))
    except (OSError, ValueError):
        pass

    dr = drain(db, since, args.drain)
    time.sleep(5)
    stop_sampler.set()
    sampler_t.join(timeout=30)
    api_summary = api.summary(t0)
    upd = update_stats(db, since, outage)
    out_stats = outage_stats(db, outage) if outage else None
    camp = campaign_activation(db, scen.campaigns)
    corr = correctness(db, fx, since, scen)
    polls = poll_cycles(samples)
    good = [s for s in samples if "sampler_error" not in s]
    peaks = {k: max((s.get(k) or 0) for s in good) if good else None
             for k in ("q_updates", "q_celery", "q_polling", "items_queued", "items_retrying", "oldest_queued_age_s",
                       "db_conn_total", "db_conn_active", "db_idle_in_tx", "db_lock_waits")}
    result = {**info, "t0": t0, "since": since.isoformat(), "load_window_s": round(t_load_end - t0, 1),
              "timeline_complete": timeline_complete, "decisive_timeline_checks": decisive,
              "events_executed": getattr(scen, "executed", 0), "events_planned": len(plan),
              "outage": [o.isoformat() for o in outage] if outage else None,
              "timeline": scen.timeline, "erp": scen.erp, "campaigns": scen.campaigns, "api": api_summary,
              "drain": dr, "updates": upd, "outage_recovery": out_stats, "campaign_activation": camp,
              "polling": polls, "peaks": peaks, "correctness": corr,
              "samples": samples, "sampler_errors": len(samples) - len(good)}
    path = write_result("perf3", result)
    a = api_summary
    print(f"[perf3] API: {a['requests']} req, {a['rps']} rps, p50={a['p50_ms']} p95={a['p95_ms']} p99={a['p99_ms']} "
          f"5xx={a['errors_5xx']} 4xx={a['errors_4xx']} transport={a['errors_transport']} "
          f"isolation_violations={len(a['isolation_violations'])}/{a['isolation_probes']} probes", flush=True)
    print(f"[perf3] polls: {[(c['started'][11:19], c.get('duration_s'), (c.get('result') or {}).get('devices_checked')) for c in polls['cycles']]} "
          f"skips={polls['skips']}", flush=True)
    print(f"[perf3] updates: {json.dumps({k: upd[k] for k in ('items', 'by_status', 'failed_unexpected', 'retried_items', 'latency_s', 'latency_outside_outage_s', 'latency_outage_items_s')})}", flush=True)
    print(f"[perf3] outage: {out_stats}  drain: {dr}", flush=True)
    print(f"[perf3] campaigns: {json.dumps(camp)}", flush=True)
    print(f"[perf3] erp: {[(e['label'], e['request_s'], e['jobs_created']) for e in scen.erp]}", flush=True)
    print(f"[perf3] peaks: {peaks}", flush=True)
    print(f"[perf3] correctness: {json.dumps(corr, default=str)[:4000]}", flush=True)
    print(f"[perf3] result file: {path}", flush=True)
    db.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
