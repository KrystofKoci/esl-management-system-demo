"""
PERF-2C: cProfile jedné dávky kanonického `process_update_items` (stejná cesta jako worker fronty
`updates`) — JEN izolovaný stack esl-bench (guard fail closed přes open_db).

    python -m perf.profile_items --items 300
"""
import argparse
import cProfile
import io
import pstats
import time

from sqlalchemy import text

from perf.run import _pick_devices, open_db, rows, write_result


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--items", type=int, default=300)
    args = parser.parse_args()

    from app.services.esl_update_service import create_update_job, process_update_items

    db, _engine = open_db()
    tenant_by_device = dict(rows(db, "SELECT id, tenant_id FROM esl_devices"))
    by_tenant: dict = {}
    for did in _pick_devices(db, args.items, seed=7):
        by_tenant.setdefault(tenant_by_device[did], []).append(did)
    refs = []
    for tid, ids in by_tenant.items():
        job = create_update_job(db, tenant_id=tid, device_ids=ids, requested_by=None, reason="PERF_BENCH")
        refs += [[str(job.id), str(i)] for (i,) in db.execute(
            text("SELECT id FROM esl_update_job_items WHERE job_id = :j"), {"j": job.id})]
    db.commit()

    profiler = cProfile.Profile()
    start = time.perf_counter()
    profiler.enable()
    stats = process_update_items(db, refs)
    profiler.disable()
    elapsed = time.perf_counter() - start

    cumulative, tottime = io.StringIO(), io.StringIO()
    pstats.Stats(profiler, stream=cumulative).sort_stats("cumulative").print_stats(45)
    pstats.Stats(profiler, stream=tottime).sort_stats("tottime").print_stats(30)
    print(f"[bench] profile_items {len(refs)} items in {elapsed:.2f} s = {len(refs) / elapsed:.1f} items/s, {stats}",
          flush=True)
    write_result(f"profile-items-{len(refs)}", {"items": len(refs), "elapsed_s": round(elapsed, 2), "stats": stats,
                                                 "cumulative": cumulative.getvalue(), "tottime": tottime.getvalue()})
    db.close()


if __name__ == "__main__":
    main()
