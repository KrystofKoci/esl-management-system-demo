"""8A-SCALE-1G (sekce 2): EXPLAIN (ANALYZE, BUFFERS) příkazů periodických úloh nad daty stacku esl-scale.

    python -m perf.scale_periodic_explain <adresář>   # spouští scripts/perf/scale.sh po scénářích -> explain-periodic.*

Příkazy nejsou opsané: každá úloha beatu (a jedna gateway pollu) se jednou spustí v tomto procesu a zachytí se SQL, které
skutečně vykoná (s parametry). Nejdražší čtecí příkazy každé úlohy se pak spustí znovu jako EXPLAIN (ANALYZE, BUFFERS)
v transakci, která se vrátí (ROLLBACK). Výstup vyjmenuje sekvenční čtení tabulek nad SEQ_SCAN_MIN_ROWS řádků —
kritérium sekce 2 je „žádný průchod celou velkou tabulkou“.
"""
import json
import os
import re
import sys
import time

from sqlalchemy import event, text

from perf import scale_guard

TOP_PER_TASK = 4
SEQ_SCAN_MIN_ROWS = 10_000
TASKS = (
    "activate_scheduled_prices", "reconcile_promotion_prices_task", "reconcile_campaign_render_state_task",
    "recover_stale_retrying_items_task", "redispatch_stale_queued_items_task", "evaluate_gateway_health_task",
    "recompute_store_summaries_task", "observe_selling_prices_task", "compare_pos_prices_task",
    "sweep_callback_inbox_task", "dispatch_notifications_task", "gc_rendered_artifacts_task",
    "apply_operational_retention_task",
)
_SEQ = re.compile(r"Seq Scan on (\w+)")


class Capture:
    def __init__(self, engine):
        self.engine, self.items = engine, []

    def _before(self, conn, _cursor, _statement, _parameters, _context, _many):
        conn.info.setdefault("_pe_t", []).append(time.perf_counter())

    def _after(self, conn, _cursor, statement, parameters, _context, _many):
        started = conn.info["_pe_t"].pop()
        self.items.append((statement, parameters, (time.perf_counter() - started) * 1000))

    def __enter__(self):
        event.listen(self.engine, "before_cursor_execute", self._before)
        event.listen(self.engine, "after_cursor_execute", self._after)
        return self

    def __exit__(self, *_exc):
        event.remove(self.engine, "before_cursor_execute", self._before)
        event.remove(self.engine, "after_cursor_execute", self._after)


def _explainable(statement: str) -> bool:
    words = statement.split(None, 1)
    return bool(words) and words[0].upper() in ("SELECT", "WITH")


def _run_task(name: str, worker):
    """Spustí úlohu v tomto procesu; když ji právě drží beat (guard), zkusí to znovu (nejvýš ~90 s)."""
    task = getattr(worker, name)
    for _ in range(18):
        result = task()
        if not (isinstance(result, dict) and result.get("skipped") == "overlap"):
            return result
        time.sleep(5)
    return {"skipped": "overlap"}


def _poll_group(db):
    from app import worker
    from app.services import gateway_poll

    class _Lock:
        def extend(self):
            return True

    groups = sorted((g for g in gateway_poll.plan(db) if g.gateway_id is not None), key=lambda g: -g.devices)
    db.rollback()
    if not groups:
        return {}
    result = {k: 0 for k in ("devices_checked", "gateways", "bulk_calls", "bulk_quiet", "bulk_written", "per_device", "errors")}
    gateway_poll._poll_group(groups[0], result, {}, worker.poll_one_device, gateway_poll._LockKeeper(_Lock(), 10 ** 6))
    return result


def _explain(engine, statement, parameters) -> tuple[str, float]:
    with engine.connect() as conn:
        tx = conn.begin()
        try:
            conn.exec_driver_sql("SET LOCAL statement_timeout = '120s'")
            started = time.perf_counter()
            rows = conn.exec_driver_sql("EXPLAIN (ANALYZE, BUFFERS) " + statement, parameters).all()
            return "\n".join(r[0] for r in rows), (time.perf_counter() - started) * 1000
        finally:
            tx.rollback()


def main() -> int:
    scale_guard.enforce()
    from app import worker
    from app.db.session import SessionLocal, engine

    db = SessionLocal()
    scale_guard.enforce(db)
    big = {r[0]: int(r[1]) for r in db.execute(text(
        "SELECT relname, n_live_tup FROM pg_stat_user_tables WHERE n_live_tup >= :m"), {"m": SEQ_SCAN_MIN_ROWS})}
    db.rollback()
    out_dir = sys.argv[1] if len(sys.argv) > 1 else "."
    report, lines = {"seq_scan_min_rows": SEQ_SCAN_MIN_ROWS, "large_tables": big, "tasks": {}}, []
    jobs = [("poll_gateway", lambda: _poll_group(db))] + [(name, lambda n=name: _run_task(n, worker)) for name in TASKS]
    for name, call in jobs:
        with Capture(engine) as cap:
            started = time.perf_counter()
            try:
                result = call()
            except Exception as exc:  # noqa: BLE001 — sonda: chyba úlohy se zapíše, ostatní pokračují
                result = {"error": repr(exc)[:300]}
            wall = (time.perf_counter() - started) * 1000
        db.rollback()
        distinct: dict = {}
        for statement, parameters, ms in cap.items:
            if _explainable(statement):
                key = re.sub(r"\s+", " ", statement)[:400]
                if key not in distinct or distinct[key][2] < ms:
                    distinct[key] = (statement, parameters, ms)
        chosen = sorted(distinct.values(), key=lambda x: -x[2])[:TOP_PER_TASK]
        task = {"wall_ms": round(wall, 1), "statements": len(cap.items), "result": result, "explained": []}
        lines.append(f"\n{'=' * 100}\n{name}: {len(cap.items)} příkazů, {wall:.0f} ms, "
                     f"výsledek {json.dumps(result, default=str)[:300]}")
        for statement, parameters, ms in chosen:
            try:
                plan, explain_ms = _explain(engine, statement, parameters)
            except Exception as exc:  # noqa: BLE001
                plan, explain_ms = f"EXPLAIN selhal: {exc!r}"[:500], 0.0
            scans = sorted({t for t in _SEQ.findall(plan) if t in big})
            task["explained"].append({"sql": re.sub(r"\s+", " ", statement)[:240], "captured_ms": round(ms, 1),
                                      "explain_ms": round(explain_ms, 1), "seq_scans_large": scans})
            lines.append(f"\n--- {ms:.1f} ms (zachyceno), seq scan velkých tabulek: {scans or 'žádný'}\n"
                         f"{statement.strip()}\n\n{plan}")
        report["tasks"][name] = task
    report["seq_scans_large"] = {n: sorted({s for e in t["explained"] for s in e["seq_scans_large"]})
                                 for n, t in report["tasks"].items()
                                 if any(e["seq_scans_large"] for e in t["explained"])}
    with open(os.path.join(out_dir, "explain-periodic.json"), "w", encoding="utf-8") as handle:
        json.dump(report, handle, ensure_ascii=False, indent=1, default=str)
    print("\n".join(lines))
    print(json.dumps({"scenario": "periodic-explain", "seq_scans_large": report["seq_scans_large"],
                      "wall_ms": {n: t["wall_ms"] for n, t in report["tasks"].items()}}, ensure_ascii=False))
    db.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
