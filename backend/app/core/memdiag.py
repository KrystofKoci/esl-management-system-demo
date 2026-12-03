"""
Diagnostika paměti workeru (paměťový soak polling workeru po ADR 8A-SCALE-2F/16). VÝCHOZÍ STAV: VYPNUTO.

Zapíná se jen proměnnou prostředí ESL_MEMDIAG=1 (jinak se modul nenačítá a nic se nemění). Pak při startu workeru
(signál Celery `worker_ready`) zapne `tracemalloc.start(ESL_MEMDIAG_FRAMES, výchozí 25)` a vlákno, které hned a pak
každých ESL_MEMDIAG_INTERVAL_S (výchozí 900 s) zapíše do ESL_MEMDIAG_DIR (výchozí /memdiag):
  * memdiag-<host>-<pid>.jsonl — řádek na vzorek: RSS (VmRSS), vlákna, gc počty objektů podle typu (top 40), poolu
    SQLAlchemy (status, checked out), velikosti interních cache, počty instancí Session a Result, top 25 alokací
    tracemalloc podle řádku a rozdíl proti prvnímu vzorku;
  * snapshot-<host>-<pid>-<NNN>.tracemalloc — `tracemalloc.Snapshot.dump` (offline analýza, `Snapshot.load`).
Chyba diagnostiky se zaloguje a vzorek přeskočí — worker ani úlohy neovlivní.
"""
from __future__ import annotations

import gc
import json
import logging
import os
import socket
import sys
import threading
import time
import tracemalloc
from collections import Counter

logger = logging.getLogger(__name__)
_started = threading.Event()


def enabled() -> bool:
    return os.environ.get("ESL_MEMDIAG") == "1"


def _proc_status() -> dict:
    out = {}
    try:
        with open("/proc/self/status", encoding="ascii") as handle:
            for line in handle:
                key, _, value = line.partition(":")
                if key in ("VmRSS", "VmHWM", "VmSize", "Threads"):
                    out[key] = int(value.split()[0])
    except OSError:
        pass
    return out


def _caches() -> dict:
    """Velikosti známých cache + největší kolekce v modulových proměnných app.* (obecné hledání rostoucí cache)."""
    known = {}
    try:
        from app.services import artifact_service
        known["artifact_service._cache"] = len(artifact_service._cache)
    except Exception:  # noqa: BLE001
        pass
    for module_name, attr in (("app.render.fonts", "load_font"), ("app.core.config", "get_settings")):
        module = sys.modules.get(module_name)
        function = getattr(module, attr, None) if module else None
        if function is not None and hasattr(function, "cache_info"):
            known[f"{module_name}.{attr}"] = function.cache_info().currsize
    largest = []
    for module_name, module in list(sys.modules.items()):
        if not module_name.startswith("app.") or module is None:
            continue
        for attr, value in list(vars(module).items()):
            if isinstance(value, (dict, list, set)) and not attr.startswith("__"):
                try:
                    size = len(value)
                except Exception:  # noqa: BLE001
                    continue
                if size >= 100:
                    largest.append((size, f"{module_name}.{attr}"))
    return {"known": known, "largest_module_collections": [{"name": n, "len": s} for s, n in sorted(largest, reverse=True)[:15]]}


def _objects() -> dict:
    counts: Counter = Counter()
    sessions = results = 0
    try:
        from sqlalchemy.engine import Result
        from sqlalchemy.orm import Session
    except Exception:  # noqa: BLE001
        Session = Result = ()  # type: ignore[assignment]
    for obj in gc.get_objects():
        cls = type(obj)
        counts[f"{cls.__module__}.{cls.__qualname__}"] += 1
        if Session and isinstance(obj, Session):
            sessions += 1
        elif Result and isinstance(obj, Result):
            results += 1
    return {"gc_objects_total": sum(counts.values()), "gc_top": counts.most_common(40), "sessions": sessions,
            "results": results, "gc_counts": gc.get_count(), "gc_garbage": len(gc.garbage)}


def _pool() -> dict:
    try:
        from app.db.session import engine
        pool = engine.pool
        return {"status": pool.status(), "checkedout": pool.checkedout(), "size": pool.size(), "overflow": pool.overflow()}
    except Exception as exc:  # noqa: BLE001
        return {"error": str(exc)[:200]}


def sample(directory: str, index: int, baseline) -> object:
    snapshot = tracemalloc.take_snapshot()
    host, pid = socket.gethostname(), os.getpid()
    snapshot.dump(os.path.join(directory, f"snapshot-{host}-{pid}-{index:03d}.tracemalloc"))
    current, peak = tracemalloc.get_traced_memory()
    record = {"utc": time.time(), "index": index, "host": host, "pid": pid, "proc": _proc_status(),
              "threads": threading.active_count(), "thread_names": sorted({t.name.rstrip("0123456789_-") for t in threading.enumerate()}),
              "tracemalloc_current": current, "tracemalloc_peak": peak, "pool": _pool(), "caches": _caches(), **_objects(),
              "top_lines": [{"where": str(stat.traceback[0]), "kib": round(stat.size / 1024, 1), "count": stat.count}
                            for stat in snapshot.statistics("lineno")[:25]]}
    if baseline is not None:
        record["growth_since_first"] = [{"where": str(stat.traceback[0]), "kib_diff": round(stat.size_diff / 1024, 1),
                                         "count_diff": stat.count_diff}
                                        for stat in snapshot.compare_to(baseline, "lineno")[:25]]
    with open(os.path.join(directory, f"memdiag-{host}-{pid}.jsonl"), "a", encoding="utf-8") as handle:
        handle.write(json.dumps(record, default=str) + "\n")
    return snapshot


def _loop(directory: str, interval: float) -> None:
    baseline, index = None, 0
    while True:
        try:
            snapshot = sample(directory, index, baseline)
            baseline = baseline or snapshot
        except Exception:  # noqa: BLE001 — diagnostika nesmí shodit worker
            logger.exception("memdiag_sample_failed")
        index += 1
        time.sleep(interval)


def start() -> bool:
    """Zapne diagnostiku jednou za proces (jen ESL_MEMDIAG=1). Vrací, zda běží."""
    if not enabled() or _started.is_set():
        return _started.is_set()
    directory = os.environ.get("ESL_MEMDIAG_DIR", "/memdiag")
    os.makedirs(directory, exist_ok=True)
    tracemalloc.start(int(os.environ.get("ESL_MEMDIAG_FRAMES", "25")))
    _started.set()
    threading.Thread(target=_loop, args=(directory, float(os.environ.get("ESL_MEMDIAG_INTERVAL_S", "900"))),
                     name="memdiag", daemon=True).start()
    logger.info("memdiag_started", extra={"directory": directory})
    return True
