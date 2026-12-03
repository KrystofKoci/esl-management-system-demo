"""
PERF-2D: databázové / search / history workloady (NEPRODUKČNÍ, jen izolovaný stack esl-bench).

    python -m perf.run audit2 --history 200000,500000 [--requests 40]
    python -m perf.run search2 --products 10000,50000,100000 [--requests 40]
    python -m perf.run dashboard [--requests 60]
    python -m perf.run campaigns2 --campaigns 3000 [--requests 60]
    python -m perf.run renders [--history-per-device 0] [--retention-days 30] [--apply]
    python -m perf.run load2d [--concurrency 8 --duration 30]

Každý scénář měří HTTP p50/p95/p99 + velikost odpovědi na production-like backendu (uvicorn, prod
image), počet SQL příkazů na request (in-process TestClient) a EXPLAIN (ANALYZE, BUFFERS) skutečně
provedených dotazů. Stejný skript běží BEFORE i AFTER — scénáře, které BEFORE neexistují
(např. /api/audit/page), se zapíšou jako `unavailable`.
Historie se jen DOPLŇUJE (append) do největšího tenantu — nic se nemaže (kromě `renders --apply`,
které v bench DB spustí retention nad syntetickou historií).
"""
from __future__ import annotations

import random
import uuid
from datetime import datetime, timedelta, timezone

from perf.api import BASE_URL, _load_test, bench_get, login
from perf.instrument import SqlCounter, write_result
from perf.run import dataset, open_db, q1, rows
from perf.seed import _bulk

PLAN_KEYS = ("Scan", "Sort", "Limit", "Aggregate", "Execution Time", "Rows Removed", "Join", "Heap Blocks",
             "Buffers", "Index Cond", "Recheck", "Filter")


def _tenant(db):
    t0 = q1(db, "SELECT tenant_id FROM esl_devices GROUP BY 1 ORDER BY count(*) DESC LIMIT 1")
    slug = q1(db, "SELECT slug FROM tenants WHERE id=:t", t=t0)
    return t0, slug, slug.replace("bench-t", "")


def _sql_and_plans(tc_client, engine, path: str, headers: dict, tables: tuple[str, ...]) -> dict:
    """SQL počet + EXPLAIN ANALYZE dotazů na `tables` (stejné parametry jako skutečný request)."""
    from sqlalchemy import event as sa_event

    tc_client.get(path, headers=headers)  # warmup
    with SqlCounter(engine) as sql:
        tc_client.get(path, headers=headers)
    captured: list = []

    def capture(conn, cursor, statement, parameters, context, executemany):
        if statement.lstrip().upper().startswith("SELECT") and any(t in statement for t in tables):
            captured.append((statement, parameters))

    sa_event.listen(engine, "before_cursor_execute", capture)
    try:
        tc_client.get(path, headers=headers)
    finally:
        sa_event.remove(engine, "before_cursor_execute", capture)
    plans = []
    raw = engine.raw_connection()
    try:
        cur = raw.cursor()
        for statement, params in captured[:6]:
            cur.execute("EXPLAIN (ANALYZE, BUFFERS) " + statement, params)
            lines = [r[0] for r in cur.fetchall()]
            plans.append([ln.rstrip() for ln in lines if any(k in ln for k in PLAN_KEYS)][:18])
        raw.rollback()
    finally:
        raw.close()
    return {"sql_statements": sql.count, "sql_driver_ms": round(sql.seconds * 1000, 1), "top_sql": sql.top(4),
            "plans": plans}


def _run_cases(db, engine, cases: list[tuple[str, str, str]], users: dict, slug: str, requests: int,
               tables: tuple[str, ...]) -> list[dict]:
    """cases = [(name, role, path)] — HTTP benchmark (prod backend) + SQL počet/plány (TestClient)."""
    import httpx
    from fastapi.testclient import TestClient

    from app.main import app

    out = []
    with httpx.Client(base_url=BASE_URL, timeout=120) as client:
        headers = {role: login(client, slug, email) for role, email in users.items()}
        for name, role, path in cases:
            probe = client.get(path, headers=headers[role])
            if probe.status_code != 200:
                out.append({"name": name, "role": role, "path": path, "unavailable": probe.status_code,
                            "detail": probe.text[:160]})
                print(f"[bench] {name:48s} UNAVAILABLE {probe.status_code}", flush=True)
                continue
            res = bench_get(client, path, headers[role], requests)
            body = probe.json()
            items = body.get("items") if isinstance(body, dict) else body
            res.update(name=name, role=role, rows=len(items) if isinstance(items, list) else None)
            out.append(res)
    with TestClient(app) as tc:
        tc_headers = {role: login(tc, slug, email) for role, email in users.items()}
        for res in out:
            if "unavailable" in res:
                continue
            res.update(_sql_and_plans(tc, engine, res["path"], tc_headers[res["role"]], tables))
            print(f"[bench] {res['name']:48s} p50={res['p50_ms']:>7} p95={res['p95_ms']:>7} p99={res['p99_ms']:>7} "
                  f"{res['bytes']:>8}B sql={res['sql_statements']} rows={res['rows']}", flush=True)
    return out


def _index_sizes(db, tables: tuple[str, ...]) -> list[dict]:
    return [{"table": t, "index": i, "size": s, "bytes": b, "scans": n} for t, i, s, b, n in rows(db, """
        SELECT s.relname, s.indexrelname, pg_size_pretty(pg_relation_size(s.indexrelid)),
               pg_relation_size(s.indexrelid), s.idx_scan
        FROM pg_stat_user_indexes s WHERE s.relname = ANY(:t) ORDER BY 1, 2""", t=list(tables))]


def _table_sizes(db, tables: tuple[str, ...]) -> list[dict]:
    return [{"table": t, "rows": r, "heap": h, "toast": to, "indexes": i, "total": tot, "total_bytes": tb}
            for t, r, h, to, i, tot, tb in rows(db, """
        SELECT c.relname, c.reltuples::bigint, pg_size_pretty(pg_relation_size(c.oid)),
               pg_size_pretty(coalesce(pg_total_relation_size(nullif(c.reltoastrelid, 0)), 0)),
               pg_size_pretty(pg_indexes_size(c.oid)), pg_size_pretty(pg_total_relation_size(c.oid)),
               pg_total_relation_size(c.oid)
        FROM pg_class c WHERE c.relname = ANY(:t) AND c.relkind = 'r' ORDER BY 1""", t=list(tables))]


# ============================================================================ A. audit history

def _audit_cursor(ts, row_id) -> str | None:
    try:
        from app.services.audit_service import encode_audit_cursor
    except ImportError:  # BEFORE: cursor API ještě neexistuje
        return None
    return encode_audit_cursor(ts, row_id)


def wl_audit2(args) -> None:
    from perf.history import _top_up_audit

    db, engine = open_db()
    tenant_id, slug, idx = _tenant(db)
    info = {"dataset_start": dataset(db), "tenant": slug}
    rng = random.Random(4)
    store = q1(db, "SELECT id FROM stores WHERE tenant_id=:t ORDER BY external_id LIMIT 1", t=tenant_id)
    device = q1(db, "SELECT id FROM esl_devices WHERE store_id=:s ORDER BY hardware_id LIMIT 1", s=store)
    users = {"tenant_admin": f"admin@t{idx}.bench", "store_manager": f"manager0@t{idx}.bench"}
    levels = []
    for target in [int(x) for x in args.history.split(",")]:
        total = _top_up_audit(db, tenant_id, target, rng)
        date_from = (datetime.now(timezone.utc) - timedelta(days=30)).strftime("%Y-%m-%dT%H:%M:%S")

        def at(offset: int, where: str = "", **params):
            r = rows(db, f"""SELECT timestamp, id FROM audit_logs WHERE tenant_id=:t {where}
                             ORDER BY timestamp DESC, id DESC OFFSET :o LIMIT 1""", t=tenant_id, o=offset, **params)
            return _audit_cursor(*r[0]) if r else None

        deep = max(0, total - 200)
        mgr_total = q1(db, "SELECT count(*) FROM audit_logs WHERE tenant_id=:t AND store_id=:s", t=tenant_id, s=store)
        act_total = q1(db, "SELECT count(*) FROM audit_logs WHERE tenant_id=:t AND action='PRICE_CHANGED'", t=tenant_id)
        cases = [
            ("offset first page (admin)", "tenant_admin", "/api/audit?limit=100"),
            ("offset 10k (admin)", "tenant_admin", "/api/audit?limit=100&offset=10000"),
            ("offset 100k (admin)", "tenant_admin", "/api/audit?limit=100&offset=100000"),
            ("offset deepest (admin)", "tenant_admin", f"/api/audit?limit=100&offset={deep}"),
            ("offset action filter (admin)", "tenant_admin", "/api/audit?limit=100&action=PRICE_CHANGED"),
            ("offset action deepest (admin)", "tenant_admin",
             f"/api/audit?limit=100&action=PRICE_CHANGED&offset={max(0, act_total - 200)}"),
            ("offset entity filter (device)", "tenant_admin",
             f"/api/audit?limit=100&entity_type=ESLDevice&entity_id={device}"),
            ("offset manager first page", "store_manager", "/api/audit?limit=100"),
            ("offset manager deepest", "store_manager", f"/api/audit?limit=100&offset={max(0, mgr_total - 200)}"),
            ("device timeline", "tenant_admin", f"/api/esl/{device}/timeline"),
        ]
        c10k = at(10000)
        if c10k is not None:
            c100k, cdeep = at(100000), at(deep)
            cmgr = at(max(0, mgr_total - 200), "AND store_id=:s", s=store)
            cact = at(max(0, act_total - 200), "AND action='PRICE_CHANGED'")
            cases += [
                ("cursor first page (admin)", "tenant_admin", "/api/audit/page?limit=100"),
                ("cursor @10k (admin)", "tenant_admin", f"/api/audit/page?limit=100&cursor={c10k}"),
                ("cursor @100k (admin)", "tenant_admin", f"/api/audit/page?limit=100&cursor={c100k}"),
                ("cursor deepest (admin)", "tenant_admin", f"/api/audit/page?limit=100&cursor={cdeep}"),
                ("cursor action filter first", "tenant_admin", "/api/audit/page?limit=100&action=PRICE_CHANGED"),
                ("cursor action filter deepest", "tenant_admin",
                 f"/api/audit/page?limit=100&action=PRICE_CHANGED&cursor={cact}"),
                ("cursor rare action (LOGIN_FAILED)", "tenant_admin", "/api/audit/page?limit=100&action=LOGIN_FAILED"),
                ("cursor entity filter (device)", "tenant_admin",
                 f"/api/audit/page?limit=100&entity_type=ESLDevice&entity_id={device}"),
                ("cursor date range 30d", "tenant_admin", f"/api/audit/page?limit=100&date_from={date_from}"),
                ("cursor store filter (admin)", "tenant_admin", f"/api/audit/page?limit=100&store_id={store}"),
                ("cursor manager first page", "store_manager", "/api/audit/page?limit=100"),
                ("cursor manager deepest", "store_manager", f"/api/audit/page?limit=100&cursor={cmgr}"),
            ]
        level = {"tenant_audit_rows": total, "manager_store_rows": mgr_total,
                 "cases": _run_cases(db, engine, cases, users, slug, args.requests, ("audit_logs",)),
                 "indexes": _index_sizes(db, ("audit_logs",)), "tables": _table_sizes(db, ("audit_logs",))}
        levels.append(level)
    write_result(f"audit2-{info['dataset_start']['devices']}", {**info, "levels": levels})
    db.close()


# ============================================================================ B. product search

def wl_search2(args) -> None:
    from perf.seed import seed_search_catalog

    db, engine = open_db()
    levels = []
    for target in [int(x) for x in args.products.split(",")]:
        seed_search_catalog(db, random.Random(target), target)
        tid = q1(db, "SELECT id FROM tenants WHERE slug='bench-search'")
        count = q1(db, "SELECT count(*) FROM products WHERE tenant_id=:t", t=tid)
        ean, sku = rows(db, "SELECT ean, sku FROM products WHERE tenant_id=:t ORDER BY sku OFFSET :o LIMIT 1",
                        t=tid, o=count // 2)[0]
        cases = [
            ("exact EAN (?ean=)", "admin", f"/api/products?ean={ean}"),
            ("EAN via q", "admin", f"/api/products?q={ean}"),
            ("SKU via q", "admin", f"/api/products?q={sku}"),
            ("prefix name (q=Mad)", "admin", "/api/products?q=Mad"),
            ("partial name (q=mléko)", "admin", "/api/products?q=mléko"),
            ("partial 2-char (q=ml)", "admin", "/api/products?q=ml"),
            ("partial deep page", "admin", "/api/products?q=mléko&offset=2000&limit=50"),
            ("no result (q=zzqxw)", "admin", "/api/products?q=zzqxw"),
            ("LIKE metachar (q=100%)", "admin", "/api/products?q=100%25"),
            ("list first page", "admin", "/api/products?limit=50"),
        ]
        level = {"products_in_tenant": count,
                 "cases": _run_cases(db, engine, cases, {"admin": "admin@search.bench"}, "bench-search",
                                     args.requests, ("products",)),
                 "indexes": _index_sizes(db, ("products",)), "tables": _table_sizes(db, ("products",))}
        levels.append(level)
    write_result("search2", {"levels": levels})
    db.close()


# ============================================================================ C. dashboard

def _concurrent(slug: str, users: dict, mixed: list, concurrency: int, duration: int) -> dict:
    import httpx

    with httpx.Client(base_url=BASE_URL, timeout=120) as client:
        headers = {role: login(client, slug, email) for role, email in users.items()}
    load = _load_test(headers, mixed, concurrency, duration)
    print(f"[bench] load c={concurrency}: {load['rps']} rps p50={load['p50_ms']} p95={load['p95_ms']} "
          f"p99={load['p99_ms']} errors={load['errors']}", flush=True)
    return load


def wl_dashboard(args) -> None:
    db, engine = open_db()
    tenant_id, slug, idx = _tenant(db)
    info = {"dataset": dataset(db), "tenant": slug,
            "tenant_devices": q1(db, "SELECT count(*) FROM esl_devices WHERE tenant_id=:t", t=tenant_id)}
    users = {"tenant_admin": f"admin@t{idx}.bench", "store_manager": f"manager0@t{idx}.bench"}
    cases = []
    for role in users:
        cases += [
            (f"summary ({role})", role, "/api/dashboard/summary"),
            (f"unresolved events x20 ({role})", role, "/api/dashboard/events?unresolved_only=true&limit=20"),
            (f"unread notifications ({role})", role, "/api/notifications/unread-count"),
            (f"events page open ({role})", role, "/api/dashboard/events/page?limit=25&status=open"),
        ]
    res = _run_cases(db, engine, cases, users, slug, args.requests,
                     ("esl_devices", "esl_update_job_items", "system_events", "integration_syncs",
                      "notification_deliveries"))
    load = _concurrent(slug, users, [(r, p) for _n, r, p in cases], args.concurrency, args.duration)
    write_result(f"dashboard-{info['dataset']['devices']}", {**info, "cases": res, "load": load})
    db.close()


# ============================================================================ D. campaigns

def _top_up_campaigns(db, tenant_id, target: int, rng) -> dict:
    """Doplní kampaně do `target` (append): mix stavů, 0/1/mnoho prodejen, překryvy, storeless drafty
    manažera i jiných uživatelů. Časová okna v minulosti / daleké budoucnosti / drafty — aktivní ceny
    zařízení se tím nemění."""
    from app.models.campaign import PromotionCampaign, PromotionCampaignItem, PromotionCampaignStore

    current = q1(db, "SELECT count(*) FROM promotion_campaigns WHERE tenant_id=:t", t=tenant_id)
    stores = [s for (s,) in rows(db, "SELECT id FROM stores WHERE tenant_id=:t ORDER BY external_id", t=tenant_id)]
    products = [p for (p,) in rows(db, "SELECT id FROM products WHERE tenant_id=:t ORDER BY id LIMIT 3000", t=tenant_id)]
    users = [u for (u,) in rows(db, "SELECT id FROM users WHERE tenant_id=:t ORDER BY email", t=tenant_id)]
    manager0 = q1(db, "SELECT id FROM users WHERE tenant_id=:t AND email LIKE 'manager0@%'", t=tenant_id)
    now = datetime.now(timezone.utc)
    camps, links, items = [], [], []
    for i in range(max(0, target - current)):
        kind = rng.random()
        if kind < 0.35:  # skončené
            status, starts = "SCHEDULED", now - timedelta(days=rng.uniform(30, 700))
            ends = starts + timedelta(days=rng.uniform(1, 20))
        elif kind < 0.55:  # zrušené
            status, starts = "CANCELLED", now - timedelta(days=rng.uniform(1, 400))
            ends = starts + timedelta(days=10)
        elif kind < 0.75:  # naplánované do daleké budoucnosti
            status, starts = "SCHEDULED", now + timedelta(days=rng.uniform(400, 900))
            ends = starts + timedelta(days=7)
        else:  # drafty
            status, starts = "DRAFT", now + timedelta(days=rng.uniform(1, 90))
            ends = starts + timedelta(days=7)
        cid = uuid.uuid4()
        n_stores = 0 if (status == "DRAFT" and rng.random() < 0.3) else rng.choice([1, 1, 1, 2, 3, len(stores)])
        creator = manager0 if (n_stores == 0 and rng.random() < 0.5) else rng.choice(users)
        created = min(now, starts) - timedelta(days=2)
        camps.append({"id": cid, "tenant_id": tenant_id, "name": f"PERF-2D kampaň {current + i:05d}",
                      "status": status, "starts_at": starts, "ends_at": ends,
                      "background": rng.choice(["RED", "YELLOW"]), "display_options": {}, "source": "MANUAL",
                      "version": 1, "created_by": creator, "created_at": created, "updated_at": created,
                      "cancelled_at": now if status == "CANCELLED" else None})
        for sid in rng.sample(stores, min(n_stores, len(stores))):
            links.append({"tenant_id": tenant_id, "campaign_id": cid, "store_id": sid})
        for pid in rng.sample(products, min(len(products), rng.choice([1, 5, 20, 80]))):
            items.append({"id": uuid.uuid4(), "tenant_id": tenant_id, "campaign_id": cid, "product_id": pid,
                          "promo_price": round(rng.uniform(5, 200), 2), "created_at": now, "updated_at": now})
    _bulk(db, PromotionCampaign, camps)
    _bulk(db, PromotionCampaignStore, links)
    _bulk(db, PromotionCampaignItem, items)
    db.commit()
    for table in ("promotion_campaigns", "promotion_campaign_stores", "promotion_campaign_items"):
        db.connection().exec_driver_sql(f"ANALYZE {table}")
    db.commit()
    return {"campaigns": q1(db, "SELECT count(*) FROM promotion_campaigns WHERE tenant_id=:t", t=tenant_id),
            "store_links": q1(db, "SELECT count(*) FROM promotion_campaign_stores WHERE tenant_id=:t", t=tenant_id),
            "items": q1(db, "SELECT count(*) FROM promotion_campaign_items WHERE tenant_id=:t", t=tenant_id)}


def wl_campaigns2(args) -> None:
    db, engine = open_db()
    tenant_id, slug, idx = _tenant(db)
    counts = _top_up_campaigns(db, tenant_id, args.campaigns, random.Random(9))
    info = {"dataset": dataset(db), "tenant": slug, "campaign_data": counts}
    store2 = q1(db, "SELECT id FROM stores WHERE tenant_id=:t ORDER BY external_id OFFSET 1 LIMIT 1", t=tenant_id)
    users = {"tenant_admin": f"admin@t{idx}.bench", "store_manager": f"manager0@t{idx}.bench"}
    base = "/api/promotions/campaigns"
    cases = [
        ("first page (admin)", "tenant_admin", f"{base}?limit=50"),
        ("page 10 (admin)", "tenant_admin", f"{base}?limit=50&offset=450"),
        ("page size 200 (admin)", "tenant_admin", f"{base}?limit=200"),
        ("status ACTIVE (admin)", "tenant_admin", f"{base}?status=ACTIVE"),
        ("status ENDED (admin)", "tenant_admin", f"{base}?status=ENDED"),
        ("status DRAFT (admin)", "tenant_admin", f"{base}?status=DRAFT"),
        ("store filter (admin)", "tenant_admin", f"{base}?store_id={store2}"),
        ("name search (admin)", "tenant_admin", f"{base}?q=00042"),
        ("first page (manager)", "store_manager", f"{base}?limit=50"),
        ("status DRAFT (manager)", "store_manager", f"{base}?status=DRAFT"),
        ("page size 200 (manager)", "store_manager", f"{base}?limit=200"),
    ]
    res = _run_cases(db, engine, cases, users, slug, args.requests,
                     ("promotion_campaigns", "promotion_campaign_stores", "promotion_campaign_items"))
    write_result(f"campaigns2-{info['dataset']['devices']}", {**info, "cases": res})
    db.close()


# ============================================================================ F. render storage

def _realistic_render_b64(db, tenant_id) -> tuple[str, int]:
    """Skutečný render kanonickou cestou (publikovaná šablona tenantu + produkt) — velikost reálného PNG."""
    from app.models.esl import ESLTemplateVersion
    from app.models.product import Product
    from app.services.render_service import image_to_base64, render_template

    tv = (db.query(ESLTemplateVersion).filter(ESLTemplateVersion.tenant_id == tenant_id,
                                              ESLTemplateVersion.is_published.is_(True))
          .order_by(ESLTemplateVersion.version.desc()).first())
    product = db.query(Product).filter(Product.tenant_id == tenant_id).order_by(Product.id).first()
    image_bytes, _snap = render_template(tv, product, None, width=296, height=128)
    return image_to_base64(image_bytes), len(image_bytes)


def render_stats(db) -> dict:
    stats = rows(db, """
        SELECT count(*), coalesce(sum(octet_length(image_base64)), 0), coalesce(avg(octet_length(image_base64)), 0),
               count(DISTINCT esl_device_id), count(DISTINCT md5(image_base64)), count(image_base64)
        FROM esl_renders""")[0]
    per_device = rows(db, """SELECT coalesce(max(c), 0), coalesce(avg(c), 0) FROM (
        SELECT count(*) c FROM esl_renders GROUP BY esl_device_id) x""")[0]
    return {"renders": stats[0], "renders_with_image": stats[5], "image_bytes_sum": int(stats[1]),
            "image_bytes_avg": round(float(stats[2]), 1), "devices_with_renders": stats[3],
            "distinct_images": stats[4], "max_renders_per_device": per_device[0],
            "avg_renders_per_device": round(float(per_device[1]), 2),
            "referenced_by_actionable_items": q1(db, """SELECT count(DISTINCT render_id) FROM esl_update_job_items
                WHERE render_id IS NOT NULL AND status IN ('QUEUED','PROCESSING','RETRYING')"""),
            "referenced_by_any_item": q1(db, "SELECT count(DISTINCT render_id) FROM esl_update_job_items "
                                             "WHERE render_id IS NOT NULL"),
            "table": _table_sizes(db, ("esl_renders",)), "indexes": _index_sizes(db, ("esl_renders",))}


def wl_renders(args) -> None:
    """Úložiště renderů; volitelně doplní syntetickou historii (N starších renderů na zařízení největšího
    tenantu s realistickým PNG), pak retention DRY-RUN (a s --apply i skutečný běh — JEN bench DB)."""
    from app.models.esl import ESLRender

    db, _engine = open_db()
    tenant_id, slug, _idx = _tenant(db)
    b64, png_bytes = _realistic_render_b64(db, tenant_id)
    info = {"dataset": dataset(db), "tenant": slug, "realistic_png_bytes": png_bytes,
            "realistic_base64_bytes": len(b64), "before": render_stats(db)}
    if args.history_per_device:
        rng = random.Random(11)
        devs = rows(db, """SELECT d.id, d.assigned_product_id, (SELECT r.template_version_id FROM esl_renders r
                           WHERE r.esl_device_id = d.id LIMIT 1) FROM esl_devices d
                           WHERE d.tenant_id=:t AND d.assigned_product_id IS NOT NULL""", t=tenant_id)
        now = datetime.now(timezone.utc)
        out = []
        for did, pid, tv in devs:
            if tv is None:
                continue
            for _k in range(args.history_per_device):
                when = now - timedelta(days=rng.uniform(1, 365))
                out.append({"id": uuid.uuid4(), "tenant_id": tenant_id, "esl_device_id": did,
                            "template_version_id": tv, "product_id": pid, "image_format": "PNG",
                            "image_base64": b64, "rendered_data": {"seed": "perf2d-history"},
                            "created_at": when, "updated_at": when})
        _bulk(db, ESLRender, out)
        db.commit()
        db.connection().exec_driver_sql("ANALYZE esl_renders")
        db.commit()
        info["history_added"] = len(out)
        info["after_history"] = render_stats(db)
    try:
        from app.services.render_retention import prune_render_images
    except ImportError:  # BEFORE: retention ještě neexistuje
        prune_render_images = None
    if prune_render_images is not None:
        info["retention_dry_run"] = prune_render_images(db, retention_days=args.retention_days, dry_run=True,
                                                        force_enabled=True)
        if args.apply:
            info["retention_apply"] = prune_render_images(db, retention_days=args.retention_days, dry_run=False,
                                                          force_enabled=True)
            db.commit()
            raw = db.connection().connection.driver_connection
            db.commit()
            old = raw.autocommit
            raw.autocommit = True
            try:
                raw.cursor().execute("VACUUM FULL esl_renders")
            finally:
                raw.autocommit = old
            info["after_retention_vacuum_full"] = render_stats(db)
    write_result(f"renders-{info['dataset']['devices']}", info)
    db.close()


# ============================================================================ concurrent read mix

def wl_load2d(args) -> None:
    import httpx

    db, _engine = open_db()
    tenant_id, slug, idx = _tenant(db)
    store = q1(db, "SELECT id FROM stores WHERE tenant_id=:t ORDER BY external_id LIMIT 1", t=tenant_id)
    info = {"dataset": dataset(db), "tenant": slug}
    db.close()
    users = {"tenant_admin": f"admin@t{idx}.bench", "store_manager": f"manager0@t{idx}.bench"}
    paths = ["/api/dashboard/summary", "/api/dashboard/events?unresolved_only=true&limit=20",
             "/api/notifications/unread-count", "/api/esl?limit=50", "/api/products?q=mléko",
             "/api/promotions/campaigns?limit=50", "/api/audit?limit=100", f"/api/esl?limit=50&store_id={store}"]
    with httpx.Client(base_url=BASE_URL, timeout=60) as c:
        h = login(c, slug, users["tenant_admin"])
        if c.get("/api/audit/page?limit=100", headers=h).status_code == 200:
            paths[paths.index("/api/audit?limit=100")] = "/api/audit/page?limit=100"
    mixed = [(role, p) for role in users for p in paths]
    load = _concurrent(slug, users, mixed, args.concurrency, args.duration)
    write_result(f"load2d-{info['dataset']['devices']}", {**info, "paths": paths, "load": load})
