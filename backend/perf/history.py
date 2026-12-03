"""
PERF-1: event-system a audit-log škálování (NEPRODUKČNÍ). Syntetická historie se DOPLŇUJE do
největšího tenantu izolované bench DB (append — nic se nemaže), pak se měří operační cesty:
find_active_event / emit_event+dedupe / auto-resolve / dashboard list / ruční resolve / audit list.
"""
from __future__ import annotations

import random
import uuid
from datetime import datetime, timedelta, timezone

from perf.api import BASE_URL, bench_get, login
from perf.instrument import write_result
from perf.run import dataset, explain, measure, open_db, pgss_reset, pgss_top, q1, rows
from perf.seed import _bulk


def _largest_tenant(db):
    t0 = q1(db, "SELECT tenant_id FROM esl_devices GROUP BY 1 ORDER BY count(*) DESC LIMIT 1")
    slug = q1(db, "SELECT slug FROM tenants WHERE id=:t", t=t0)
    return t0, slug, slug.replace("bench-t", "")


def _top_up_events(db, tenant_id, target: int, rng) -> int:
    from app.models.audit import SystemEvent

    current = q1(db, "SELECT count(*) FROM system_events WHERE tenant_id=:t", t=tenant_id)
    devices = rows(db, "SELECT id, store_id, hardware_id FROM esl_devices WHERE tenant_id=:t", t=tenant_id)
    now = datetime.now(timezone.utc)
    types = [("ESL_OFFLINE", "WARNING"), ("DEVICE_ONLINE_RECOVERED", "INFO"), ("LOW_BATTERY", "WARNING"),
             ("BATTERY_RECOVERED", "INFO"), ("UPDATE_FAILED", "CRITICAL"), ("PRICE_MISMATCH", "WARNING")]
    out = []
    for _ in range(max(0, target - current)):
        did, sid, hw = devices[rng.randrange(len(devices))]
        etype, sev = rng.choice(types)
        when = now - timedelta(days=rng.uniform(0.1, 180))
        out.append({"id": uuid.uuid4(), "tenant_id": tenant_id, "timestamp": when, "event_type": etype,
                    "severity": sev, "entity_type": "ESLDevice", "entity_id": str(did), "store_id": sid,
                    "message": f"ESL {hw}: {etype} (historie)", "is_resolved": True,
                    "resolved_at": when + timedelta(minutes=20), "payload": None})
    _bulk(db, SystemEvent, out)
    db.commit()
    db.connection().exec_driver_sql("ANALYZE system_events")
    db.commit()
    return q1(db, "SELECT count(*) FROM system_events WHERE tenant_id=:t", t=tenant_id)


def wl_events(args) -> None:
    import httpx

    from app.services.notification_service import find_active_event, notify_esl_offline, resolve_active_event

    db, engine = open_db()
    tenant_id, slug, idx = _largest_tenant(db)
    info = {"dataset_start": dataset(db), "tenant": slug}
    rng = random.Random(3)
    manager_store = q1(db, "SELECT id FROM stores WHERE tenant_id=:t ORDER BY external_id LIMIT 1", t=tenant_id)
    devices = rows(db, "SELECT id, hardware_id FROM esl_devices WHERE tenant_id=:t AND status <> 'OFFLINE' ORDER BY id",
                   t=tenant_id)
    store_devices = rows(db, "SELECT id, hardware_id FROM esl_devices WHERE store_id=:s AND status <> 'OFFLINE' "
                             "ORDER BY id", s=manager_store)
    levels = []
    for target in [int(x) for x in args.history.split(",")]:
        total = _top_up_events(db, tenant_id, target, rng)
        level = {"tenant_events": total}
        sample = rng.sample(devices, min(500, len(devices)))
        pgss_reset(db)

        def lookups():
            hits = 0
            for did, _hw in sample:
                for etype in ("ESL_OFFLINE", "LOW_BATTERY"):
                    hits += find_active_event(db, tenant_id=tenant_id, event_type=etype, entity_type="ESLDevice",
                                              entity_id=str(did)) is not None
            return {"lookups": len(sample) * 2, "hits": hits}
        level["find_active_event_x1000"] = measure(db, engine, lookups, label="find_active_event")
        create_set = sample[:200]

        def create():
            for did, hw in create_set:
                notify_esl_offline(db, tenant_id=tenant_id, device_id=str(did), hardware_id=hw)
            return {"created": len(create_set)}
        level["emit_event_new_x200"] = measure(db, engine, create, label="notify_esl_offline x200")

        def dedupe_again():
            for did, hw in create_set:
                notify_esl_offline(db, tenant_id=tenant_id, device_id=str(did), hardware_id=hw)
            return {"deduped": len(create_set)}
        level["emit_event_dedupe_hit_x200"] = measure(db, engine, dedupe_again, label="dedupe hit x200")

        def resolve():
            n = 0
            for did, _hw in create_set:
                n += resolve_active_event(db, tenant_id=tenant_id, event_type="ESL_OFFLINE",
                                          entity_type="ESLDevice", entity_id=str(did))
            db.commit()
            return {"resolved": n}
        level["auto_resolve_x200"] = measure(db, engine, resolve, label="resolve_active_event x200")
        did0 = sample[0][0]
        level["explain_find_active_event"] = explain(db, """
            SELECT * FROM system_events WHERE tenant_id=:t AND event_type='ESL_OFFLINE' AND entity_type='ESLDevice'
            AND entity_id=:e AND is_resolved = false LIMIT 1""", t=tenant_id, e=str(did0))
        level["explain_dashboard_page_offset0"] = explain(db, """
            SELECT * FROM system_events WHERE tenant_id=:t ORDER BY timestamp DESC LIMIT 25 OFFSET 0""", t=tenant_id)
        level["explain_dashboard_page_deep"] = explain(db, """
            SELECT * FROM system_events WHERE tenant_id=:t ORDER BY timestamp DESC LIMIT 25 OFFSET :o""",
                                                       t=tenant_id, o=max(0, total - 50))
        level["explain_dashboard_count_open"] = explain(db, """
            SELECT count(*) FROM system_events WHERE tenant_id=:t AND is_resolved = false""", t=tenant_id)
        level["explain_manager_scope_page"] = explain(db, """
            SELECT * FROM system_events WHERE tenant_id=:t AND entity_type IN ('ESLDevice','Store') AND store_id = :s
            ORDER BY timestamp DESC LIMIT 25""", t=tenant_id, s=manager_store)
        with httpx.Client(base_url=BASE_URL, timeout=120) as client:
            admin = login(client, slug, f"admin@t{idx}.bench")
            manager = login(client, slug, f"manager0@t{idx}.bench")
            http = {}
            for role, h in (("tenant_admin", admin), ("store_manager", manager)):
                for path in ("/api/dashboard/summary", "/api/dashboard/events?limit=50",
                             "/api/dashboard/events?limit=50&unresolved_only=true",
                             "/api/dashboard/events/page?limit=25&offset=0",
                             "/api/dashboard/events/page?limit=25&status=open",
                             f"/api/dashboard/events/page?limit=25&offset={max(0, total - 50)}"):
                    http[f"{role} {path}"] = bench_get(client, path, h, 20)
            # Ruční resolve (store manager, autorizace přes store scope): 20 nově otevřených incidentů.
            open_ids = [str(notify_esl_offline(db, tenant_id=tenant_id, device_id=str(did), hardware_id=hw).id)
                        for did, hw in store_devices[:20]]
            lat = [bench_get(client, f"/api/dashboard/events/{eid}/resolve", manager, 1, method="POST")
                   for eid in open_ids]
            http["store_manager POST /events/{id}/resolve"] = {
                "n": len(lat), "p50_ms": sorted(x["p50_ms"] for x in lat)[len(lat) // 2] if lat else None,
                "max_ms": max((x["p50_ms"] for x in lat), default=None),
                "status": sorted({str(x["status"]) for x in lat})}
            level["http"] = http
        level["pg_stat_statements_top"] = pgss_top(db, 10)
        levels.append(level)
        print(f"[bench] events {total}: find_active_event x1000 {level['find_active_event_x1000']['wall_s']} s, "
              f"emit x200 {level['emit_event_new_x200']['wall_s']} s, dashboard page p50 "
              f"{http['tenant_admin /api/dashboard/events/page?limit=25&offset=0']['p50_ms']} ms", flush=True)
    write_result(f"events-{info['dataset_start']['devices']}", {**info, "levels": levels})
    db.close()


def _top_up_audit(db, tenant_id, target: int, rng) -> int:
    from app.models.audit import AuditAction, AuditLog

    current = q1(db, "SELECT count(*) FROM audit_logs WHERE tenant_id=:t", t=tenant_id)
    devices = rows(db, "SELECT id, store_id FROM esl_devices WHERE tenant_id=:t", t=tenant_id)
    actions = [AuditAction.ESL_UPDATE_SUCCEEDED, AuditAction.ESL_UPDATE_REQUESTED, AuditAction.ESL_UPDATE_FAILED,
               AuditAction.PRICE_CHANGED, AuditAction.LOGIN, AuditAction.ESL_ASSIGNED]
    now = datetime.now(timezone.utc)
    out = []
    for _ in range(max(0, target - current)):
        did, sid = devices[rng.randrange(len(devices))]
        out.append({"id": uuid.uuid4(), "tenant_id": tenant_id, "timestamp": now - timedelta(days=rng.uniform(0, 365)),
                    "user_display_name": "SYSTEM", "action": rng.choice(actions), "entity_type": "ESLDevice",
                    "entity_id": str(did), "store_id": sid, "source": "AUTO_RECONCILIATION", "success": True,
                    "details": {"stage": "confirmed_by_readback", "attempt": 1}})
    _bulk(db, AuditLog, out)
    db.commit()
    db.connection().exec_driver_sql("ANALYZE audit_logs")
    db.commit()
    return q1(db, "SELECT count(*) FROM audit_logs WHERE tenant_id=:t", t=tenant_id)


def wl_audit(args) -> None:
    import httpx

    db, _engine = open_db()
    tenant_id, slug, idx = _largest_tenant(db)
    info = {"dataset_start": dataset(db), "tenant": slug}
    rng = random.Random(4)
    store = q1(db, "SELECT id FROM stores WHERE tenant_id=:t ORDER BY external_id LIMIT 1", t=tenant_id)
    device = q1(db, "SELECT id FROM esl_devices WHERE store_id=:s ORDER BY hardware_id LIMIT 1", s=store)
    levels = []
    for target in [int(x) for x in args.history.split(",")]:
        total = _top_up_audit(db, tenant_id, target, rng)
        level = {"tenant_audit_rows": total, "http": {}, "explain": {}}
        with httpx.Client(base_url=BASE_URL, timeout=120) as client:
            admin = login(client, slug, f"admin@t{idx}.bench")
            manager = login(client, slug, f"manager0@t{idx}.bench")
            cases = [
                ("tenant_admin", admin, "/api/audit?limit=100"),
                ("tenant_admin", admin, "/api/audit?limit=100&offset=1000"),
                ("tenant_admin", admin, "/api/audit?limit=100&offset=10000"),
                ("tenant_admin", admin, f"/api/audit?limit=100&offset={max(0, total - 200)}"),
                ("tenant_admin", admin, f"/api/audit?limit=100&entity_id={device}"),
                ("tenant_admin", admin, "/api/audit?limit=100&action=PRICE_CHANGED"),
                ("tenant_admin", admin, f"/api/audit?limit=100&store_id={store}"),
                ("store_manager", manager, "/api/audit?limit=100"),
                ("tenant_admin", admin, f"/api/esl/{device}/timeline"),
            ]
            for role, h, path in cases:
                r = bench_get(client, path, h, 15)
                level["http"][f"{role} {path}"] = r
                print(f"[bench] audit {total:>7} {role:13s} p50={r['p50_ms']:>8} p95={r['p95_ms']:>8} {path}", flush=True)
        level["explain"]["list_offset0"] = explain(db, """
            SELECT * FROM audit_logs WHERE tenant_id=:t ORDER BY timestamp DESC LIMIT 100""", t=tenant_id)
        level["explain"]["list_deep_offset"] = explain(db, """
            SELECT * FROM audit_logs WHERE tenant_id=:t ORDER BY timestamp DESC LIMIT 100 OFFSET :o""",
                                                        t=tenant_id, o=max(0, total - 200))
        level["explain"]["entity_filter"] = explain(db, """
            SELECT * FROM audit_logs WHERE tenant_id=:t AND entity_id=:e ORDER BY timestamp DESC LIMIT 100""",
                                                     t=tenant_id, e=str(device))
        level["explain"]["manager_scope"] = explain(db, """
            SELECT * FROM audit_logs WHERE tenant_id=:t AND store_id IN (:s) ORDER BY timestamp DESC LIMIT 100""",
                                                     t=tenant_id, s=store)
        levels.append(level)
    write_result(f"audit-{info['dataset_start']['devices']}", {**info, "levels": levels})
    db.close()
