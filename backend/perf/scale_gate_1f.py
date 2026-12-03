"""8A-SCALE-1F: vyhodnocení NOVÝCH tvrdých kritérií (gates/scale-1f.json, sekce 1.5, 2.5, 3.4, 4.2, 5.3, 6.4, 7.3, 8).

Volá perf.scale_report; čte jen soubory z adresáře výsledků (JSON scénářů, vzorky CSV, výřezy logů). Definice
jednotlivých měření jsou v gate souboru (`definitions`) a v perf/scale_metrics.py.
"""
import csv
import json
import os
import re
from datetime import datetime, timedelta

from perf import scale_metrics

FLOWS = ("s1", "s2", "s4", "s5", "s3")


def _load(directory: str, name: str):
    path = os.path.join(directory, f"{name}.json")
    if not os.path.exists(path):
        return None
    with open(path, encoding="utf-8") as handle:
        return json.load(handle)


def _samples(directory: str, name: str) -> list[dict]:
    path = os.path.join(directory, f"{name}-samples.csv")
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as handle:
        return [{key: float(value) for key, value in row.items()} for row in csv.DictReader(handle)]


def _locking_statements(directory: str) -> int | None:
    path = os.path.join(directory, "pg_locking_statements.txt")
    try:
        with open(path, encoding="utf-8") as handle:
            return int(float(handle.read().strip() or 0)) or None
    except (OSError, ValueError):
        return None


def lock_run(directory: str) -> dict | None:
    """Zámky jednoho běhu nad S1 + S2: nejdelší čekání z logu PostgreSQL v oknech S1 a S2 a podíl čekání ≥ 200 ms."""
    flows = {name: _load(directory, name) for name in ("s1", "s2")}
    if not all(flows.values()):
        return None
    waits = scale_metrics.lock_waits(directory, flows, locking_statements=_locking_statements(directory))
    scoped = waits["by_scenario"]
    longest = max((scoped[name]["max_ms"] for name in scoped), default=0.0)
    ok = longest <= 1000 and waits["p99_under_200ms"] is True
    return {"ok": ok, "max_ms_s1_s2": longest, "over_1s_s1_s2": sum(scoped[name]["over_1s"] for name in scoped),
            "waits_over_100ms_s1_s2": sum(scoped[name]["waits"] for name in scoped), "over_200ms_run": waits["over_200ms"],
            "locking_statements_run": waits["locking_statements"], "share_over_200ms": waits["share_over_200ms"],
            "mean_of_logged_ms": waits["mean_of_logged_ms"], "longest": waits["longest"][:4]}


def ramp_utilization(directory: str, name: str, flow: dict, limit: int) -> dict:
    """Využití rozpočtu připojení PO NÁBĚHU (definitions.ramp_utilization)."""
    closed = [c for c in flow.get("circuits", []) if c.get("closed_at")]
    if not closed:
        return {"window": False, "reason": "žádný circuit se ve scénáři nezavřel", "ok": True}
    last = max(closed, key=lambda c: c["closed_at"])
    since = datetime.fromisoformat(flow["since"])
    release = 120.0 if last["scope"] == "PROVIDER_CONNECTION" else 0.0
    start = (datetime.fromisoformat(str(last["closed_at"])) - since).total_seconds() + max(release, 60.0)
    rows = [row for row in _samples(directory, name) if row["t"] >= start]
    window = []
    for row in rows:
        if row["open_ops"] + row["waiting_ops"] < limit:
            break
        window.append(row["active_provider"] / limit)
    if not window:
        return {"window": False, "reason": "zaparkovaná práce byla dorovnána dřív, než náběh skončil", "ok": True,
                "ramp_complete_at_s": round(start, 1)}
    mean = sum(window) / len(window)
    return {"window": True, "ramp_complete_at_s": round(start, 1), "samples": len(window), "utilization_mean": round(mean, 3),
            "ok": mean >= 0.8}


def lost_chunk(directory: str, flow: dict | None) -> dict:
    """S5: čekání položek ztracené části dávky na znovurozeslání (definitions.lost_chunk_recovery)."""
    claimed = None
    path = os.path.join(directory, "s5_kill.txt")
    if os.path.exists(path):
        with open(path, encoding="utf-8", errors="replace") as handle:
            for line in handle:
                if line.startswith("items_claimed_at_kill"):
                    claimed = int(line.split()[1])
    events, log = [], os.path.join(directory, "logs", "celery_worker_dispatch.jsonl")
    if flow and os.path.exists(log):
        with open(log, encoding="utf-8", errors="replace") as handle:
            for line in handle:
                if "stale_queued_items_redispatched" not in line:
                    continue
                try:
                    record = json.loads(line)
                except ValueError:
                    continue
                if flow["since"][:19] <= record.get("timestamp", "")[:19] <= flow["until"][:19] and record.get("claim_expired"):
                    events.append({"at": record["timestamp"], "items": record["claim_expired"], "waited_s": record.get("lost_waited_s")})
    waited = [event["waited_s"] for event in events if event["waited_s"] is not None]
    return {"items_claimed_at_kill": claimed, "redispatch_events": events, "max_waited_s": max(waited) if waited else None}


DELIVERY_LOGS = ("celery_worker_dispatch", "celery_worker_hardware", "celery_worker_updates")


def _log_records(directory: str, service: str):
    path = os.path.join(directory, "logs", f"{service}.jsonl")
    if not os.path.exists(path):
        return
    with open(path, encoding="utf-8", errors="replace") as handle:
        for line in handle:
            if '"sql_gap_in_transaction"' in line or '"adapter_io_in_open_transaction"' in line:
                try:
                    yield json.loads(line)
                except ValueError:
                    continue


def held_across_io(directory: str) -> dict:
    """ADR 8A-SCALE-1F/10: počet `adapter_io_in_open_transaction` (gap tracer) za celý běh podle služby."""
    by_service = {}
    logs = os.path.join(directory, "logs")
    services = sorted(name[:-6] for name in os.listdir(logs) if name.endswith(".jsonl")) if os.path.isdir(logs) else []
    for service in services:
        by_service[service] = sum(1 for record in _log_records(directory, service)
                                  if record.get("message") == "adapter_io_in_open_transaction")
    return {"delivery": sum(by_service.get(service, 0) for service in DELIVERY_LOGS), "by_service": by_service}


def delivery_gaps(directory: str, flow: dict | None) -> dict:
    """Informativně: mezery uvnitř transakcí doručovací cesty v okně S1 zalogované gap tracerem (>= jeho mez)."""
    if not flow:
        return {}
    values = sorted(float(record.get("gap_ms", 0)) for service in DELIVERY_LOGS for record in _log_records(directory, service)
                    if record.get("message") == "sql_gap_in_transaction"
                    and flow["since"][:19] <= record.get("timestamp", "")[:19] <= flow["until"][:19])
    if not values:
        return {"logged_gaps": 0}
    return {"logged_gaps": len(values), "max_ms": values[-1], "p99_ms": values[min(len(values) - 1, int(len(values) * 0.99))],
            "p50_ms": values[len(values) // 2]}


_LOG_LINE = re.compile(r"^(\S+ \S+) \S+ \[(\d+)\] (LOG|DETAIL):\s+(.*)$")
_LOG_WAIT = re.compile(r"process \d+ (still waiting for|acquired) (\S+) on (.*?) after ([0-9.]+) ms")
_LOG_HOLDER = re.compile(r"Process(?:es)? holding the lock: ([0-9, ]+)\.")


def _stamp(value: str) -> datetime:
    return datetime.fromisoformat(value.replace(" ", "T")[:23])


def lock_holder_coverage(directory: str, flows: dict) -> dict:
    """Běh 3 (decision_2026-10-15): u KAŽDÉHO čekání na zámek nad 500 ms v oknech scénářů musí být zachycen držitel.

    Čekání z logu PostgreSQL (deadlock_timeout 100 ms: „still waiting“ + DETAIL s PID držitele, „acquired after N ms“)
    se páruje s událostmi monitoru zámků (perf.scale_run.LockMonitor: PID čekajícího, čas) — monitor dává držitelovu
    transakci, dotaz a application_name. Když monitor čekání nezachytil, držitel se dohledá z DETAIL logu a registru
    PID -> application_name monitoru (bez dotazu); takové čekání se počítá do `without_monitor_holder`."""
    present = {name: flow for name, flow in flows.items() if flow}
    events, registry = [], {}
    for name, flow in present.items():
        monitor = (flow.get("sampler") or {}).get("lock_monitor") or {}
        events += [dict(event, scenario=name) for event in monitor.get("events", [])]
        for pid, names in (monitor.get("pid_registry") or {}).items():
            known = registry.setdefault(pid, [])
            known += [value for value in names if value not in known]
    waits, waiting, last_wait = [], {}, set()
    path = os.path.join(directory, "logs", "postgres-locks.log")
    if os.path.exists(path):
        with open(path, encoding="utf-8", errors="replace") as handle:
            for line in handle:
                match = _LOG_LINE.match(line)
                if not match:
                    continue
                stamp, pid, kind, body = match.groups()
                if kind == "DETAIL":
                    holder = _LOG_HOLDER.search(body)
                    if holder and pid in last_wait:
                        waiting[pid]["holder_pids"] = [p.strip() for p in holder.group(1).split(",") if p.strip()]
                    continue
                found = _LOG_WAIT.search(body)
                last_wait.discard(pid)
                if not found:
                    continue
                if found.group(1) == "still waiting for":
                    waiting.setdefault(pid, {"holder_pids": []})
                    last_wait.add(pid)
                    continue
                record = waiting.pop(pid, {"holder_pids": []})
                ms = float(found.group(4))
                if ms > 500:
                    waits.append({"at": stamp, "waiter_pid": pid, "ms": ms, "lock": f"{found.group(2)} on {found.group(3)[:60]}",
                                  "log_holder_pids": record["holder_pids"]})
    windows = {name: scale_metrics._window(flow) for name, flow in present.items()}
    scoped, outside = [], 0
    for wait in waits:
        name = next((n for n, window in windows.items() if scale_metrics._in(wait["at"].replace(" ", "T"), window)), None)
        if name is None:
            outside += 1
            continue
        end = _stamp(wait["at"])
        start = end - timedelta(milliseconds=wait["ms"])
        match = next((event for event in events if str(event["waiter_pid"]) == wait["waiter_pid"] and event["holders"]
                      and start - timedelta(seconds=1.5) <= datetime.fromisoformat(event["at"]).replace(tzinfo=None)
                      <= end + timedelta(seconds=1.5)), None)
        scoped.append({**wait, "scenario": name, "monitor_holders": match["holders"] if match else None,
                       "log_holder_apps": {pid: registry.get(pid) for pid in wait["log_holder_pids"]}})
    without = [wait for wait in scoped if not wait["monitor_holders"]]
    monitors = {name: (flow.get("sampler") or {}).get("lock_monitor") or {} for name, flow in present.items()}
    monitor_without = sum(monitor.get("waits_over_500ms_without_holder", 0) for monitor in monitors.values())
    return {"log_waits_over_500ms_in_scenarios": len(scoped), "log_waits_over_500ms_outside_scenarios": outside,
            "with_monitor_holder": len(scoped) - len(without), "without_monitor_holder": len(without),
            "monitor_waits_over_500ms_without_holder": monitor_without,
            "holder_always_captured": bool(monitors) and all(monitors.values()) and not without and not monitor_without,
            "monitor": {name: {key: monitor.get(key) for key in ("polls", "errors", "max_poll_gap_s", "waits_seen",
                                                               "waits_over_500ms", "waits_over_500ms_without_holder")}
                        for name, monitor in monitors.items()},
            "waits": scoped[:50], "without_holder": without[:20]}


def waits_over_1s(directory: str, flows: dict) -> dict:
    """decision_2026-10-15: „čekání nad 1 s“ v běhu 3 = vzorek sampleru (definice SCALE-1) NEBO událost monitoru zámků
    NEBO čekání v logu PostgreSQL > 1000 ms v oknech scénářů (přísnější než samotný vzorek po 1 s)."""
    present = {name: flow for name, flow in flows.items() if flow}
    sampler = {name: (flow.get("sampler") or {}).get("lock_wait_samples_over_1s", 0) for name, flow in present.items()}
    monitor = [dict(event, scenario=name) for name, flow in present.items()
               for event in ((flow.get("sampler") or {}).get("lock_monitor") or {}).get("events", []) if event["max_wait_s"] > 1.0]
    coverage = lock_holder_coverage(directory, flows)
    logged = [wait for wait in coverage["waits"] if wait["ms"] > 1000]
    return {"sampler_samples_over_1s": sampler, "monitor_events_over_1s": monitor, "log_waits_over_1s": logged,
            "any": bool(any(sampler.values()) or monitor or logged), "holder_coverage": coverage}


def apply_lock_pair(checks: list[dict], directory: str, flows: dict, gates: dict) -> None:
    """decision_2026-10-15: no_lock_wait_over_1s se po FAIL závazného běhu 2 (attempt2) rozhoduje během 3 jako druhým
    během páru. Žádné čekání nad 1 s v běhu 3 (waits_over_1s) -> PASS podle pravidla dvou běhů; výskyt -> FAIL."""
    pair = gates.get("lock_pair_run3")
    item = next((c for c in checks if c["id"] == "no_lock_wait_over_1s"), None)
    if not pair or item is None:
        return
    previous = None
    path = os.path.join(directory, pair["previous_run_dir"], "summary.json")
    if os.path.exists(path):
        with open(path, encoding="utf-8") as handle:
            previous = next((c for c in json.load(handle)["hard"] if c["id"] == "no_lock_wait_over_1s"), None)
    run3 = waits_over_1s(directory, flows)
    original = {"status": item["status"], "value": item["value"]}
    item["value"] = {"rule": pair["rule"], "run2": previous, "run3_original_definition": original, "run3": run3}
    item["status"] = "PASS" if original["status"] == "PASS" and not run3["any"] else "FAIL"


def checks(directory: str, flows: dict, gates: dict, durations: dict) -> list[dict]:
    gate = {item["id"]: item for item in gates["hard"]}
    present = {name: flow for name, flow in flows.items() if flow}
    out = []

    def check(gate_id: str, ok: bool, value) -> None:
        out.append({"id": gate_id, "status": "PASS" if ok else "FAIL", "value": value})

    def have(*names) -> bool:
        return all(flows.get(name) for name in names)

    queue = scale_metrics.dispatch_queue(directory, present)
    waits = {name: queue["queue_wait_ms"].get(name) for name in gate["dispatch_queue_wait_p95"]["scenarios"]}
    check("dispatch_queue_wait_p95", have("s1", "s2") and all(
        value and value["p95"] is not None and value["p95"] < gate["dispatch_queue_wait_p95"]["max_ms"] for value in waits.values()), waits)
    scoped = gate["no_lease_expiration_outside_s5"]["scenarios"]
    expired = {name: queue["lease_expirations"].get(name) for name in scoped}
    check("no_lease_expiration_outside_s5", have(*scoped) and not any(expired.values()),
          {"by_scenario": expired, "s5_for_reference": queue["lease_expirations"].get("s5")})

    use = (flows.get("s1") or {}).get("utilization") or {}
    check("budget_utilization_s1", bool(use.get("steady_state")) and use["budget_utilization_mean"] >= gate["budget_utilization_s1"]["min"],
          {key: use.get(key) for key in ("steady_state", "reason", "from_s", "to_s", "samples", "budget_utilization_mean",
                                         "budget_utilization_p10", "budget_utilization_min", "samples_below_80pct")})
    occupancy = use.get("executor_occupancy_mean")
    check("executor_occupancy_s1", occupancy is not None and occupancy < gate["executor_occupancy_s1"]["max"],
          {key: use.get(key) for key in ("executor_occupancy_mean", "executor_occupancy_max", "executor_capacity")})
    sampler = (flows.get("s1") or {}).get("sampler") or {}
    # Upřesnění zadavatele 2026-10-14 (decision_2026-10-14b, ADR 8A-SCALE-1F/10): obě části tvrdé —
    # (a) 0 transakcí doručovací cesty držených přes I/O adaptéru (gap tracer, celý běh),
    # (b) žádný vzorek idle-in-transaction doručovací cesty v S1 delší než 1 s.
    # Původní znění (0 vzorků > 150 ms) se vyhodnocuje a uvádí vedle (original_wording).
    io_held = held_across_io(directory)
    delivery = (sampler.get("idle_in_tx_by_origin") or {}).get("delivery") or [0, 0.0]
    gaps = delivery_gaps(directory, flows.get("s1"))
    part_a = io_held["delivery"] == 0
    part_b = have("s1") and float(delivery[1]) <= gate["no_idle_in_transaction_s1"].get("max_idle_s", 1.0)
    check("no_idle_in_transaction_s1", have("s1") and part_a and part_b,
          {"a_adapter_io_in_open_transaction_delivery": io_held["delivery"], "a_ok": part_a,
           "b_delivery_longest_idle_s": delivery[1], "b_ok": part_b,
           "adapter_io_in_open_transaction_by_service": io_held["by_service"],
           "original_wording": {"rule": "0 vzorku idle-in-transaction > 150 ms (doručovací cesta)",
                                "status": "PASS" if sampler.get("idle_in_tx_delivery_samples") == 0 else "FAIL",
                                "delivery_samples": sampler.get("idle_in_tx_delivery_samples")},
           "informative_delivery_gaps_s1": gaps,
           "delivery_path_samples": sampler.get("idle_in_tx_delivery_samples"), "delivery_path_max_sessions": sampler.get("idle_in_tx_delivery_max"),
           "all_sessions_samples_informative": sampler.get("idle_in_tx_samples"), "all_sessions_max": sampler.get("idle_in_tx_max"),
           "threshold_ms": sampler.get("idle_in_tx_threshold_ms"), "samples": sampler.get("samples"),
           "max_db_connections": sampler.get("max_db_connections"),
           # rozhodnutí 2026-10-14: [vzorků, nejdelší nečinnost s] podle původce; minute_tasks + polling = nález 1G
           "by_origin": sampler.get("idle_in_tx_by_origin"),
           "finding_8a_scale_1g": {origin: value for origin, value in (sampler.get("idle_in_tx_by_origin") or {}).items()
                                   if origin in ("minute_tasks", "polling")},
           "sessions": sampler.get("idle_in_tx_sessions")})
    ticks = sorted(durations.get("dispatch_hardware_operations", []))
    p95 = ticks[min(len(ticks) - 1, int(len(ticks) * 0.95))] if ticks else None
    check("dispatcher_tick_p95_1f", p95 is not None and p95 <= gate["dispatcher_tick_p95_1f"]["max_ms"],
          {"ticks": len(ticks), "p95_ms": p95, "max_ms": ticks[-1] if ticks else None})

    scoped = gate["no_starvation_1f"]["scenarios"]
    starved = {name: {key: (flows.get(name) or {}).get("starvation_1f", {}).get(key) for key in (
        "starvation_windows", "starved_stores", "longest_starvation_s", "stores_ever_eligible", "eligibility_samples")} for name in scoped}
    check("no_starvation_1f", have(*scoped) and all(value["starvation_windows"] == 0 for value in starved.values()), starved)
    first = {name: (flows.get(name) or {}).get("first_operations") for name in ("s1", "s2")}
    check("first_operation_per_store", have("s1", "s2") and all(
        value and value["last_store_s"] is not None and value["last_store_s"] <= gate["first_operation_per_store"]["max_s"][name]
        and value["stores_with_operation"] >= value["stores_with_work"] for name, value in first.items()), first)

    s3 = flows.get("s3")
    check("s3_completes_without_intervention", bool(s3 and s3["online_part"]["finished"] and s3["catchup"]["finished"]),
          {"online_part": (s3 or {}).get("online_part"), "catchup_seconds": ((s3 or {}).get("catchup") or {}).get("seconds")})
    limit = next(iter(present.values()))["budgets"]["limits"]["provider"] if present else 100
    ramps = {name: ramp_utilization(directory, name, flows[name], limit) for name in gate["ramp_utilization"]["scenarios"] if flows.get(name)}
    check("ramp_utilization", have(*gate["ramp_utilization"]["scenarios"]) and all(value["ok"] for value in ramps.values()), ramps)

    first_run, second_run = lock_run(directory), lock_run(os.path.join(directory, "run2"))
    passed = bool(first_run and first_run["ok"]) or bool(second_run and second_run["ok"])
    check("lock_waits_1f", bool(first_run) and passed, {"rule": "FAIL jen když neprojdou oba běhy", "run1": first_run, "run2": second_run})

    raw = {name: flow["invariants"]["duplicate_physical_submits"] for name, flow in present.items()}
    check("raw_duplicate_invariant", have(*FLOWS) and not any(raw.values()), raw)
    chunk = lost_chunk(directory, flows.get("s5"))
    recovered = chunk["max_waited_s"] is not None and chunk["max_waited_s"] <= gate["lost_chunk_recovered_in_2min"]["max_s"]
    nothing_lost = chunk["items_claimed_at_kill"] == 0 and not chunk["redispatch_events"]
    check("lost_chunk_recovered_in_2min", have("s5") and (recovered or nothing_lost),
          {**chunk, "note": "bez ztracené části" if nothing_lost else None})
    attempts = {name: flow.get("attempts") for name, flow in present.items()}
    last = flows.get("s3") or {}
    check("no_open_attempts_at_end", have(*FLOWS) and (last.get("attempts") or {}).get("open") == 0
          and all((value or {}).get("open_longer_than_lease_plus_grace") == 0 for value in attempts.values()),
          {name: {key: (value or {}).get(key) for key in ("open", "open_longer_than_lease_plus_grace", "closed_as_lost_executor")}
           for name, value in attempts.items()})
    sends = {name: {"later_than_1s": flow["invariants"].get("sends_through_open_circuit"),
                    "within_1s_informative": flow.get("sends_within_1s_after_circuit_open")} for name, flow in present.items()}
    check("no_send_after_circuit_open", have(*FLOWS) and not any(value["later_than_1s"] for value in sends.values()), sends)
    return out
