"""8A-SCALE-1G: vyhodnocení NOVÝCH tvrdých kritérií (gates/scale-1g.json, sekce 1–4). Kritéria 1F počítá beze změny
perf.scale_gate_1f; obojí volá perf.scale_report --gate scale-1g. Čte jen soubory adresáře výsledků."""
import json
import os
from datetime import datetime, timedelta

from perf import scale_gate_1f


def _load(directory: str, name: str):
    path = os.path.join(directory, f"{name}.json")
    if not os.path.exists(path):
        return None
    with open(path, encoding="utf-8") as handle:
        return json.load(handle)


def _records(directory: str, messages: tuple):
    logs = os.path.join(directory, "logs")
    for name in sorted(os.listdir(logs)) if os.path.isdir(logs) else []:
        if not name.endswith(".jsonl"):
            continue
        with open(os.path.join(logs, name), encoding="utf-8", errors="replace") as handle:
            for line in handle:
                if not any(f'"{m}"' in line for m in messages):
                    continue
                try:
                    record = json.loads(line)
                except ValueError:
                    continue
                if record.get("message") in messages:
                    yield name[:-6], record


def _p95(values):
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(len(ordered) * 0.95))] if ordered else None


def task_runs(directory: str) -> dict:
    """{úloha: [(začátek, konec, trvání ms)]} z periodic_task_finished (začátek = konec − trvání)."""
    runs: dict = {}
    for _service, record in _records(directory, ("periodic_task_finished",)):
        name = (record.get("task_name") or "?").rsplit(".", 1)[-1]
        try:
            end = datetime.fromisoformat(record["timestamp"])
            duration = float(record["duration_ms"])
        except (KeyError, TypeError, ValueError):
            continue
        runs.setdefault(name, []).append((end - timedelta(milliseconds=duration), end, duration))
    return runs


def overlaps(runs: list) -> int:
    count, latest_end = 0, None
    for start, end, _duration in sorted(runs):
        if latest_end is not None and start < latest_end:
            count += 1
        latest_end = end if latest_end is None or end > latest_end else latest_end
    return count


def wal_per_change(flows: dict) -> dict:
    def lsn(value):
        high, low = value.split("/")
        return (int(high, 16) << 32) + int(low, 16)
    order = [name for name in ("s1", "s2", "s4", "s5", "s3") if flows.get(name)]
    if len(order) < 2 or order[0] != "s1":
        return {"ok": False, "reason": "chybí scénáře"}
    changes = sum(sum((flows[name].get("operations_by_status") or {}).values()) for name in order[1:])
    wal = lsn(flows[order[-1]]["db"]["wal_lsn"]) - lsn(flows["s1"]["db"]["wal_lsn"])
    return {"wal_bytes": wal, "changes": changes, "kb_per_change": round(wal / max(1, changes) / 1000, 1),
            "scenarios": order[1:]}


def checks(directory: str, flows: dict, gates: dict, durations: dict) -> list[dict]:
    gate = {item["id"]: item for item in gates["hard"]}
    out = []

    def check(gate_id: str, ok: bool, value) -> None:
        out.append({"id": gate_id, "status": "PASS" if ok else "FAIL", "value": value})

    runs = task_runs(directory)
    # 1 POLL
    polls = [d for _s, _e, d in runs.get("poll_device_states", [])]
    p95 = _p95(polls)
    check("poll_pass_p95", p95 is not None and p95 < gate["poll_pass_p95"]["max_ms"],
          {"passes": len(polls), "p95_ms": p95, "max_ms": max(polls) if polls else None})
    probe = _load(directory, "pollprobe") or {}
    groups = probe.get("groups") or []
    check("poll_sql_per_gateway_constant", len(groups) >= 2 and len({g["statements"] for g in groups}) == 1
          and groups[0]["devices"] != groups[-1]["devices"], probe)
    held = sum(1 for service, _r in _records(directory, ("adapter_io_in_open_transaction",)) if "polling" in service)
    check("poll_no_tx_across_io", held == 0, {"adapter_io_in_open_transaction_polling": held})
    floors = gate["poll_throughput_vs_1f"]["min_per_s"]
    throughput = {name: (flows.get(name) or {}).get("throughput_confirmed_per_s") for name in floors}
    run2 = {name: (_load(os.path.join(directory, "run2"), name) or {}).get("throughput_confirmed_per_s") for name in floors}
    first_ok = all(throughput[n] is not None and throughput[n] >= floors[n] for n in floors)
    second_ok = all(run2[n] is not None and run2[n] >= floors[n] for n in floors)
    check("poll_throughput_vs_1f", first_ok or second_ok,
          {"rule": "pravidlo dvou běhů", "run1": throughput, "run2": run2, "min_per_s": floors})

    # 2 PERIODICKÉ ÚLOHY
    periods = gate["periodic_task_p95_half_period"]["periods_s"]
    over = {}
    for name, period in periods.items():
        values = [d for _s, _e, d in runs.get(name, [])]
        task_p95 = _p95(values)
        over[name] = {"runs": len(values), "p95_ms": task_p95, "limit_ms": period * 500,
                      "ok": task_p95 is None or task_p95 < period * 500}
    check("periodic_task_p95_half_period", all(v["ok"] for v in over.values()), over)
    overlap = {name: overlaps(value) for name, value in runs.items()}
    skipped: dict = {}
    for _service, record in _records(directory, ("periodic_task_skipped_overlap",)):
        skipped[record.get("task", "?")] = skipped.get(record.get("task", "?"), 0) + 1
    check("periodic_task_no_overlap", not any(overlap.values()),
          {"overlapping_runs": {k: v for k, v in overlap.items() if v}, "skipped_by_guard": skipped})
    beat = set(periods) | {"poll_device_states"}
    long_tx: dict = {}
    for _service, record in _records(directory, ("long_transaction",)):
        task = (record.get("task") or "").rsplit(".", 1)[-1]
        if task in beat:
            long_tx.setdefault(task, []).append(record.get("duration_ms") or 0)
    check("periodic_no_long_transaction", not long_tx,
          {"by_task": {k: {"count": len(v), "max_ms": max(v)} for k, v in long_tx.items()},
           "threshold_ms": gate["periodic_no_long_transaction"]["threshold_ms"]})
    idle = {}
    for name, flow in flows.items():
        by_origin = ((flow or {}).get("sampler") or {}).get("idle_in_tx_by_origin") or {}
        for origin in ("minute_tasks", "polling"):
            if origin in by_origin:
                idle[f"{name}:{origin}"] = by_origin[origin]
    longest = max((float(v[1]) for v in idle.values()), default=0.0)
    check("periodic_no_idle_in_tx_over_1s", longest <= gate["periodic_no_idle_in_tx_over_1s"]["max_idle_s"],
          {"longest_s": longest, "by_scenario_origin": idle})

    # 3 RETENCE A WAL
    retention = _load(directory, "retention") or {}
    check("retention_bench", bool(retention) and retention.get("protected_unchanged") is True
          and retention.get("young_kept") is True and (retention.get("processed") or {}).get("operations", 0) > 0, retention)
    wal = wal_per_change(flows)
    check("wal_per_change", wal.get("kb_per_change") is not None and wal["kb_per_change"] <= gate["wal_per_change"]["max_kb"],
          {**wal, "max_kb": gate["wal_per_change"]["max_kb"], "baseline_scale1_kb": 54.5, "scale1f_kb": 37.6})

    # 4 PAMĚŤ SIMULÁTORU
    memory = _load(directory, "redis-memory") or {}
    check("simulator_memory", bool(memory) and memory.get("bytes", 1e18) <= gate["simulator_memory"]["max_mb_100k"] * 1e6
          and memory.get("projection_250k_bytes", 1e18) <= gate["simulator_memory"]["max_gb_250k"] * 1e9, memory)
    return out


def all_checks(directory: str, flows: dict, gates: dict, durations: dict) -> list[dict]:
    return scale_gate_1f.checks(directory, flows, gates, durations) + checks(directory, flows, gates, durations)
