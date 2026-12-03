"""
PERF-1: HTTP API benchmark (NEPRODUKČNÍ) — skutečné HTTP requesty na production-like backend
(`backend` služba benchmark stacku: prod image, uvicorn bez --reload, WEB_CONCURRENCY=2), NE TestClient.
`api-queries` navíc (in-process TestClient) počítá SQL dotazy na endpoint — jen počty, ne latence.
"""
from __future__ import annotations

import random
import statistics
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from perf.instrument import SqlCounter, write_result
from perf.run import dataset, explain, open_db, q1, rows
from perf.seed import BENCH_PASSWORD

BASE_URL = "http://backend:8000"


def pct(values: list[float], p: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    k = max(0, min(len(ordered) - 1, int(round(p / 100 * (len(ordered) - 1)))))
    return round(ordered[k], 1)


def login(client, tenant_slug: str, email: str) -> dict:
    r = client.post("/api/auth/login", json={"tenant_slug": tenant_slug, "email": email, "password": BENCH_PASSWORD})
    r.raise_for_status()
    return {"Authorization": f"Bearer {r.json()['access_token']}"}


def bench_get(client, path: str, headers: dict, n: int, *, method: str = "GET") -> dict:
    lat, sizes, server, codes = [], [], [], {}
    for i in range(n + 2):
        start = time.perf_counter()
        r = client.request(method, path, headers=headers)
        elapsed = (time.perf_counter() - start) * 1000
        if i < 2:  # warmup (connection, statement cache)
            continue
        lat.append(elapsed)
        sizes.append(len(r.content))
        codes[r.status_code] = codes.get(r.status_code, 0) + 1
        if "X-Process-Time" in r.headers:
            server.append(float(r.headers["X-Process-Time"]) * 1000)
    return {"path": path, "n": n, "p50_ms": pct(lat, 50), "p95_ms": pct(lat, 95), "p99_ms": pct(lat, 99),
            "max_ms": round(max(lat), 1) if lat else None, "server_p50_ms": pct(server, 50),
            "server_p95_ms": pct(server, 95), "bytes": int(statistics.mean(sizes)) if sizes else 0, "status": codes}


def _fixtures(db) -> dict:
    t0 = q1(db, "SELECT tenant_id FROM esl_devices GROUP BY 1 ORDER BY count(*) DESC LIMIT 1")
    slug = q1(db, "SELECT slug FROM tenants WHERE id=:t", t=t0)
    store = q1(db, "SELECT id FROM stores WHERE tenant_id=:t ORDER BY external_id LIMIT 1", t=t0)
    device = q1(db, "SELECT id FROM esl_devices WHERE store_id=:s AND assigned_product_id IS NOT NULL "
                    "ORDER BY hardware_id LIMIT 1", s=store)
    dept = q1(db, "SELECT id FROM departments WHERE store_id=:s ORDER BY name LIMIT 1", s=store)
    shelf = q1(db, """SELECT sh.id FROM shelves sh JOIN aisles a ON a.id=sh.aisle_id WHERE a.department_id=:d
                      ORDER BY a.name, sh.name LIMIT 1""", d=dept)
    campaign = q1(db, "SELECT id FROM promotion_campaigns WHERE tenant_id=:t ORDER BY created_at LIMIT 1", t=t0)
    ean = q1(db, "SELECT ean FROM products WHERE tenant_id=:t ORDER BY ean LIMIT 1 OFFSET 17", t=t0)
    return {"tenant_id": t0, "slug": slug, "idx": slug.replace("bench-t", ""), "store": store, "device": device,
            "dept": dept, "shelf": shelf, "campaign": campaign, "ean": ean,
            "store_devices": q1(db, "SELECT count(*) FROM esl_devices WHERE store_id=:s", s=store),
            "tenant_devices": q1(db, "SELECT count(*) FROM esl_devices WHERE tenant_id=:t", t=t0)}


def endpoint_set(f: dict) -> list[str]:
    return [
        "/api/auth/me",
        "/api/dashboard/summary",
        "/api/dashboard/events?limit=50",
        "/api/dashboard/events/page?limit=25&offset=0",
        "/api/stores",
        f"/api/stores/{f['store']}",
        f"/api/locations/stores/{f['store']}/departments",
        f"/api/locations/shelves/{f['shelf']}/positions",
        "/api/esl",
        f"/api/esl?store_id={f['store']}",
        f"/api/esl/{f['device']}",
        f"/api/esl/{f['device']}/timeline",
        "/api/esl/search/lookup?q=BENCH-0-000-0001",
        "/api/products?q=mléko&limit=50",
        f"/api/products?ean={f['ean']}",
        "/api/promotions/campaigns",
        f"/api/promotions/campaigns/{f['campaign']}",
        "/api/esl/templates/list",
        "/api/notifications?limit=20",
        "/api/notifications/unread-count",
        "/api/users",
        "/api/audit?limit=100",
    ]


def wl_api(args) -> None:
    import httpx

    db, _engine = open_db()
    f = _fixtures(db)
    info = {"dataset": dataset(db), "fixtures": {k: str(v) for k, v in f.items()}}
    db.close()
    users = {
        "tenant_admin": f"admin@t{f['idx']}.bench",
        "store_manager": f"manager0@t{f['idx']}.bench",
        "read_only": f"readonly0@t{f['idx']}.bench",
    }
    results = {}
    with httpx.Client(base_url=BASE_URL, timeout=120) as client:
        headers = {role: login(client, f["slug"], email) for role, email in users.items()}
        for role, h in headers.items():
            results[role] = []
            for path in endpoint_set(f):
                if role == "read_only" and path.startswith(("/api/audit", "/api/users")):
                    continue
                res = bench_get(client, path, h, args.requests)
                results[role].append(res)
                print(f"[bench] {role:14s} p50={res['p50_ms']:>8} p95={res['p95_ms']:>8} "
                      f"{res['bytes']:>9}B {res['status']} {path}", flush=True)
        # Souběžná zátěž: `concurrency` klientů náhodně střídá endpointy (tenant admin + store manager).
        mixed = [(role, p) for role in ("tenant_admin", "store_manager") for p in endpoint_set(f)]
        load = _load_test(headers, mixed, args.concurrency, args.duration)
        print(f"[bench] load c={args.concurrency}: {load['rps']} rps, p50={load['p50_ms']} p95={load['p95_ms']} "
              f"errors={load['errors']}", flush=True)
    write_result(f"api-{info['dataset']['devices']}", {**info, "sequential": results, "load": load})


def _load_test(headers: dict, mixed: list, concurrency: int, duration: int) -> dict:
    import httpx

    lat: list[float] = []
    per_path: dict[str, list[float]] = {}
    errors = 0
    lock = threading.Lock()
    stop = time.perf_counter() + duration

    def worker(seed: int):
        nonlocal errors
        rng = random.Random(seed)
        with httpx.Client(base_url=BASE_URL, timeout=120) as c:
            while time.perf_counter() < stop:
                role, path = mixed[rng.randrange(len(mixed))]
                start = time.perf_counter()
                try:
                    ok = c.get(path, headers=headers[role]).status_code < 500
                except httpx.HTTPError:
                    ok = False
                ms = (time.perf_counter() - start) * 1000
                with lock:
                    lat.append(ms)
                    per_path.setdefault(path.split("?")[0], []).append(ms)
                    errors += 0 if ok else 1

    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        list(pool.map(worker, range(concurrency)))
    worst = sorted(((pct(v, 95), k, len(v)) for k, v in per_path.items()), reverse=True)[:8]
    return {"concurrency": concurrency, "duration_s": duration, "requests": len(lat),
            "rps": round(len(lat) / duration, 1), "p50_ms": pct(lat, 50), "p95_ms": pct(lat, 95),
            "p99_ms": pct(lat, 99), "errors": errors,
            "worst_p95_paths": [{"path": k, "p95_ms": p, "n": n} for p, k, n in worst]}


def wl_api_queries(args) -> None:
    """SQL dotazy na request (in-process TestClient nad bench DB) — doplněk k HTTP latencím."""
    from fastapi.testclient import TestClient

    db, engine = open_db()
    f = _fixtures(db)
    info = {"dataset": dataset(db)}
    db.close()
    from app.main import app

    out = {}
    with TestClient(app) as client:
        for role, email in (("tenant_admin", f"admin@t{f['idx']}.bench"), ("store_manager", f"manager0@t{f['idx']}.bench")):
            h = login(client, f["slug"], email)
            out[role] = []
            for path in endpoint_set(f):
                client.get(path, headers=h)  # warmup
                with SqlCounter(engine) as sql:
                    r = client.get(path, headers=h)
                out[role].append({"path": path, "status": r.status_code, "sql_statements": sql.count,
                                  "sql_driver_ms": round(sql.seconds * 1000, 1), "top": sql.top(3)})
                print(f"[bench] {role:14s} {sql.count:>5} SQL  {path}", flush=True)
    write_result(f"api-queries-{info['dataset']['devices']}", {**info, "per_endpoint": out})


def _esl_scenarios(db, f: dict) -> list[tuple[str, str, str]]:
    """PERF-2B scénáře A–L: (název, role, path). Hodnoty z reálných dat největšího tenantu."""
    total = q1(db, "SELECT count(*) FROM esl_devices WHERE tenant_id=:t", t=f["tenant_id"])
    middle = (total // 2) // 50 * 50
    last = max(0, (total - 1) // 50 * 50)
    hw = q1(db, "SELECT hardware_id FROM esl_devices WHERE tenant_id=:t ORDER BY hardware_id OFFSET :o LIMIT 1",
            t=f["tenant_id"], o=total // 3)
    # druhá prodejna tenantu (u 1k datasetu má tenant jen jednu -> ta)
    other_store = q1(db, "SELECT id FROM stores WHERE tenant_id=:t ORDER BY external_id OFFSET 1 LIMIT 1",
                     t=f["tenant_id"]) or f["store"]
    product = q1(db, """SELECT assigned_product_id FROM esl_devices WHERE tenant_id=:t AND assigned_product_id IS NOT NULL
                        GROUP BY 1 ORDER BY count(*) DESC, 1 LIMIT 1""", t=f["tenant_id"])
    return [
        ("A tenant admin first page", "tenant_admin", "/api/esl?limit=50"),
        ("B tenant admin middle page", "tenant_admin", f"/api/esl?limit=50&offset={middle}"),
        ("C tenant admin last page", "tenant_admin", f"/api/esl?limit=50&offset={last}"),
        ("D store manager first page", "store_manager", "/api/esl?limit=50"),
        ("E exact hardware ID", "tenant_admin", f"/api/esl?hardware_id={hw}&limit=1"),
        ("F store filter", "tenant_admin", f"/api/esl?limit=50&store_id={other_store}"),
        ("G unassigned filter", "tenant_admin", "/api/esl?limit=50&assigned=false"),
        ("H sync-status filter", "tenant_admin", "/api/esl?limit=50&sync_status=OUT_OF_SYNC"),
        ("I product filter", "tenant_admin", f"/api/esl?limit=50&product_id={product}"),
        ("J combined (store+assigned+sync, sort -last_seen)", "tenant_admin",
         f"/api/esl?limit=50&store_id={other_store}&assigned=true&sync_status=IN_SYNC&sort=-last_seen"),
        ("K text search q (hardware/product/EAN)", "tenant_admin", "/api/esl?limit=50&q=mléko"),
        ("L lookup (assign fallback)", "tenant_admin", f"/api/esl/search/lookup?q={hw}"),
    ]


def wl_esl_api(args) -> None:
    """PERF-2B: GET /api/esl scénáře — HTTP p50/p95 (production-like backend) + SQL počty a EXPLAIN
    ANALYZE skutečně provedených dotazů (in-process TestClient, stejné parametry)."""
    import httpx
    from fastapi.testclient import TestClient
    from sqlalchemy import event as sa_event

    db, engine = open_db()
    f = _fixtures(db)
    scenarios = _esl_scenarios(db, f)
    info = {"dataset": dataset(db), "fixtures": {k: str(v) for k, v in f.items()}}
    users = {"tenant_admin": f"admin@t{f['idx']}.bench", "store_manager": f"manager0@t{f['idx']}.bench"}
    results = []
    with httpx.Client(base_url=BASE_URL, timeout=120) as client:
        headers = {role: login(client, f["slug"], email) for role, email in users.items()}
        for name, role, path in scenarios:
            res = bench_get(client, path, headers[role], args.requests)
            response = client.get(path, headers=headers[role])
            assert response.status_code == 200, f"{name}: {response.status_code} {response.text[:200]}"
            body = response.json()
            res.update(name=name, role=role,
                       rows=len(body["items"]) if isinstance(body, dict) else len(body),
                       total=body.get("total") if isinstance(body, dict) else None)
            results.append(res)
    from app.main import app
    captured: list[tuple[str, object]] = []

    def capture(conn, cursor, statement, parameters, context, executemany):
        if "esl_devices" in statement and statement.lstrip().upper().startswith("SELECT"):
            captured.append((statement, parameters))

    with TestClient(app) as tc:
        tc_headers = {role: login(tc, f["slug"], email) for role, email in users.items()}
        for res in results:
            tc.get(res["path"], headers=tc_headers[res["role"]])  # warmup
            with SqlCounter(engine) as sql:
                tc.get(res["path"], headers=tc_headers[res["role"]])
            res["sql_statements"] = sql.count
            captured.clear()
            sa_event.listen(engine, "before_cursor_execute", capture)
            try:
                tc.get(res["path"], headers=tc_headers[res["role"]])
            finally:
                sa_event.remove(engine, "before_cursor_execute", capture)
            plans = []
            raw = engine.raw_connection()
            try:
                cur = raw.cursor()
                for statement, params in captured:
                    cur.execute("EXPLAIN (ANALYZE, BUFFERS) " + statement, params)
                    lines = [r[0] for r in cur.fetchall()]
                    plans.append([ln for ln in lines if any(k in ln for k in (
                        "Scan", "Sort", "Limit", "Aggregate", "Execution Time", "Rows Removed", "Join"))][:14])
                raw.rollback()
            finally:
                raw.close()
            res["explain"] = plans
            print(f"[bench] {res['name']:52s} p50={res['p50_ms']:>7} p95={res['p95_ms']:>7} "
                  f"{res['bytes']:>8}B sql={res['sql_statements']} rows={res['rows']} total={res['total']}", flush=True)
    write_result(f"esl-api-{info['dataset']['devices']}", {**info, "scenarios": results})
    db.close()


def wl_search(args) -> None:
    import httpx

    from perf.seed import seed_search_catalog

    db, _engine = open_db()
    levels = []
    for target in [int(x) for x in args.products.split(",")]:
        seed_search_catalog(db, random.Random(target), target)
        tid = q1(db, "SELECT id FROM tenants WHERE slug='bench-search'")
        count = q1(db, "SELECT count(*) FROM products WHERE tenant_id=:t", t=tid)
        ean, sku = rows(db, "SELECT ean, sku FROM products WHERE tenant_id=:t ORDER BY sku OFFSET :o LIMIT 1",
                        t=tid, o=count // 2)[0]
        cases = {
            "exact_ean(?ean=)": f"/api/products?ean={ean}",
            "ean_via_q(ilike)": f"/api/products?q={ean}",
            "sku_via_q(ilike)": f"/api/products?q={sku}",
            "prefix_name(q=Mad)": "/api/products?q=Mad",
            "partial_name(q=mléko)": "/api/products?q=mléko",
            "partial_name_deep_page": "/api/products?q=mléko&offset=2000&limit=50",
            "no_result(q=zzqxw)": "/api/products?q=zzqxw",
            "list_first_page": "/api/products?limit=50",
        }
        level = {"products_in_tenant": count, "http": {}, "explain": {}}
        with httpx.Client(base_url=BASE_URL, timeout=120) as client:
            h = login(client, "bench-search", "admin@search.bench")
            for name, path in cases.items():
                level["http"][name] = bench_get(client, path, h, args.requests)
                print(f"[bench] search {count:>7} {name:28s} p50={level['http'][name]['p50_ms']} "
                      f"p95={level['http'][name]['p95_ms']}", flush=True)
        base = "SELECT * FROM products WHERE tenant_id = :t"
        order = " ORDER BY name LIMIT 50"
        level["explain"]["exact_ean"] = explain(db, base + " AND ean = :e" + order, t=tid, e=ean)
        level["explain"]["q_partial"] = explain(
            db, base + " AND (name ILIKE :q OR ean ILIKE :q OR sku ILIKE :q)" + order, t=tid, q="%mléko%")
        level["explain"]["q_no_result"] = explain(
            db, base + " AND (name ILIKE :q OR ean ILIKE :q OR sku ILIKE :q)" + order, t=tid, q="%zzqxw%")
        levels.append(level)
    write_result("search", {"levels": levels})
    db.close()
