"""
PERF-1: měřicí instrumentace benchmark runneru (NEPRODUKČNÍ). Vše se instaluje VÝHRADNĚ
v procesu bench-runneru (monkeypatch / SQLAlchemy event listenery) — aplikační kód se nemění.

- SqlCounter: počet SQL příkazů, čas v DB driveru, agregace podle "tvaru" dotazu.
- RedisCounter: počet Redis příkazů (redis-py `Redis.execute_command`) a jejich čas.
- PhaseTimer: obalí funkce v cílovém modulu (např. `app.worker.confirm_device_state`)
  a měří kumulativní čas/počet volání (včetně SQL/Redis uvnitř).
- rss_mb(): aktuální/špičkové RSS procesu z /proc (Linux kontejner).
"""
from __future__ import annotations

import json
import os
import re
import time
from collections import defaultdict
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from sqlalchemy import event

_WS = re.compile(r"\s+")
_PARAMS = re.compile(r"%\(([a-z_0-9]+)\)s")


def _shape(statement: str) -> str:
    s = _WS.sub(" ", statement).strip()
    s = _PARAMS.sub("?", s)
    s = re.sub(r"\?(, \?)+", "?..", s)
    return s[:220]


class SqlCounter:
    def __init__(self, engine):
        self.engine = engine
        self.count = 0
        self.seconds = 0.0
        self.by_shape: dict[str, list[float]] = defaultdict(lambda: [0, 0.0])
        self.commits = 0
        self.rollbacks = 0
        self.checkouts = 0
        self._starts: list[float] = []

    def _before(self, conn, cursor, statement, parameters, context, executemany):
        self._starts.append(time.perf_counter())

    def _after(self, conn, cursor, statement, parameters, context, executemany):
        elapsed = time.perf_counter() - self._starts.pop() if self._starts else 0.0
        self.count += 1
        self.seconds += elapsed
        slot = self.by_shape[_shape(statement)]
        slot[0] += 1
        slot[1] += elapsed

    def _checkout(self, dbapi_conn, record, proxy):
        self.checkouts += 1  # pool_pre_ping = 1 ping round-trip na checkout

    def _commit(self, conn):
        self.commits += 1

    def _rollback(self, conn):
        self.rollbacks += 1

    def __enter__(self):
        event.listen(self.engine, "before_cursor_execute", self._before)
        event.listen(self.engine, "after_cursor_execute", self._after)
        event.listen(self.engine, "commit", self._commit)
        event.listen(self.engine, "rollback", self._rollback)
        event.listen(self.engine.pool, "checkout", self._checkout)
        return self

    def __exit__(self, *exc):
        event.remove(self.engine, "before_cursor_execute", self._before)
        event.remove(self.engine, "after_cursor_execute", self._after)
        event.remove(self.engine, "commit", self._commit)
        event.remove(self.engine, "rollback", self._rollback)
        event.remove(self.engine.pool, "checkout", self._checkout)

    def top(self, n: int = 12) -> list[dict]:
        rows = sorted(self.by_shape.items(), key=lambda kv: kv[1][1], reverse=True)[:n]
        return [{"calls": int(c), "total_ms": round(t * 1000, 1), "avg_ms": round(t * 1000 / c, 3) if c else 0,
                 "shape": shape} for shape, (c, t) in rows]

    def summary(self) -> dict:
        return {"sql_statements": self.count, "sql_driver_s": round(self.seconds, 3),
                "db_commits": self.commits, "db_rollbacks": self.rollbacks, "pool_checkouts": self.checkouts}


class RedisCounter:
    """Počítá VŠECHNY Redis příkazy v procesu (simulator, rate limit, ops, Celery broker přes kombu ne)."""

    def __init__(self):
        self.count = 0
        self.seconds = 0.0
        self.by_command: dict[str, int] = defaultdict(int)
        self._orig = None

    def __enter__(self):
        import redis

        self._orig = redis.Redis.execute_command
        counter = self

        def wrapped(client, *args, **kwargs):
            start = time.perf_counter()
            try:
                return counter._orig(client, *args, **kwargs)
            finally:
                counter.count += 1
                counter.seconds += time.perf_counter() - start
                counter.by_command[str(args[0]).upper() if args else "?"] += 1

        redis.Redis.execute_command = wrapped
        return self

    def __exit__(self, *exc):
        import redis

        redis.Redis.execute_command = self._orig

    def summary(self) -> dict:
        return {"redis_commands": self.count, "redis_s": round(self.seconds, 3), "redis_by_command": dict(self.by_command)}


class PhaseTimer:
    """Obalí `module.name` funkce a měří kumulativní wall time + počet volání."""

    def __init__(self, targets: list[tuple[object, str]]):
        self.targets = targets
        self.stats: dict[str, list[float]] = defaultdict(lambda: [0, 0.0])
        self._saved: list[tuple[object, str, object]] = []

    def __enter__(self):
        for module, name in self.targets:
            # Harness běží nad VÍCE variantami kódu (P / B / H / N): funkci, kterou varianta nemá (8A-2B-10
            # přesunul render z esl_update_service do render pipeline), prostě neměří — nesmí kvůli ní spadnout.
            original = getattr(module, name, None)
            if original is None:
                continue
            self._saved.append((module, name, original))
            setattr(module, name, self._wrap(name, original))
        return self

    def _wrap(self, label, fn):
        stats = self.stats

        def wrapper(*args, **kwargs):
            start = time.perf_counter()
            try:
                return fn(*args, **kwargs)
            finally:
                slot = stats[label]
                slot[0] += 1
                slot[1] += time.perf_counter() - start

        wrapper.__wrapped__ = fn
        return wrapper

    def __exit__(self, *exc):
        for module, name, original in reversed(self._saved):
            setattr(module, name, original)

    def summary(self) -> dict:
        return {k: {"calls": int(c), "total_s": round(t, 3), "avg_ms": round(t * 1000 / c, 3) if c else 0}
                for k, (c, t) in sorted(self.stats.items(), key=lambda kv: -kv[1][1])}


def rss_mb() -> dict:
    out = {}
    try:
        for line in Path("/proc/self/status").read_text().splitlines():
            if line.startswith(("VmRSS:", "VmHWM:")):
                key, value = line.split(":", 1)
                out[key] = round(int(value.strip().split()[0]) / 1024, 1)
    except OSError:
        pass
    return {"rss_mb": out.get("VmRSS"), "peak_rss_mb": out.get("VmHWM")}


def reset_peak_rss() -> None:
    """Linux: zápis '5' do /proc/self/clear_refs resetuje VmHWM (pokud to kernel dovolí)."""
    try:
        Path("/proc/self/clear_refs").write_text("5")
    except OSError:
        pass


@contextmanager
def stopwatch():
    box = {}
    start = time.perf_counter()
    try:
        yield box
    finally:
        box["s"] = round(time.perf_counter() - start, 3)


def write_result(name: str, payload: dict) -> Path | None:
    directory = os.environ.get("BENCH_RESULTS_DIR")
    payload = {"workload": name, "recorded_at": datetime.now(timezone.utc).isoformat(), **payload}
    text = json.dumps(payload, indent=2, default=str, ensure_ascii=False)
    print(text, flush=True)
    if not directory:
        return None
    path = Path(directory) / f"{name}-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')}.json"
    try:
        path.write_text(text, encoding="utf-8")
    except OSError as exc:
        print(f"[bench] výsledek nešlo uložit ({exc})", flush=True)
        return None
    return path
