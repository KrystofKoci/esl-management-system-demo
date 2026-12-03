"""8A-SCALE-1: vyhodnocení jedné velikosti proti kritériím `perf/gates/scale-1.json`.

    python -m perf.scale_report --size 50000

Čte jen soubory z `/results/<velikost>/` (JSON scénářů, docker-stats.csv, výřezy logů) — na databázi nesahá.
Zapíše `summary.json` a `SUMMARY.md`; návratový kód 1, když neprojde kterékoli tvrdé kritérium.
"""
import argparse
import csv
import json
import os
import sys

FLOWS = ("s1", "s2", "s4", "s5", "s3")
# Kontejnery workerů, jejichž paměť se hlídá (8A-SCALE-1F: + dispatcher a odesílací workery — každá replika zvlášť).
WORKER_PREFIXES = ("celery_worker", "celery_worker_dispatch", "celery_worker_updates", "celery_worker_polling", "celery_worker_hardware")
# Horní mez t vzorku docker-stats (s od started_epoch). Nad ní jde o vzorek s prázdným started_epoch (t = epocha).
MAX_RUN_ELAPSED_S = 7 * 24 * 3600


def load(directory, name):
    path = os.path.join(directory, f"{name}.json")
    if not os.path.exists(path):
        return None
    with open(path, encoding="utf-8") as handle:
        return json.load(handle)


def percentile(values, share):
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(len(ordered) * share))] if ordered else None


def task_durations(directory):
    """Doby periodických úloh z logů workerů: {jméno úlohy: [ms, ...]} + počet chybových řádků."""
    durations, errors, too_many = {}, {}, 0
    logs = os.path.join(directory, "logs")
    for name in sorted(os.listdir(logs)) if os.path.isdir(logs) else []:
        if not os.path.isfile(os.path.join(logs, name)):       # 8A-SCALE-2F: logs/raw/ = úplné logy, ne výřezy
            continue
        with open(os.path.join(logs, name), encoding="utf-8", errors="replace") as handle:
            for line in handle:
                if "too many clients" in line:
                    too_many += 1
                try:
                    record = json.loads(line)
                except ValueError:
                    continue
                if record.get("message") == "periodic_task_finished" and record.get("duration_ms") is not None:
                    durations.setdefault(record.get("task_name", "?").rsplit(".", 1)[-1], []).append(float(record["duration_ms"]))
                elif record.get("level") in ("ERROR", "CRITICAL"):
                    key = f"{name.split('.')[0]}: {str(record.get('message'))[:90]}"
                    errors[key] = errors.get(key, 0) + 1
    return durations, errors, too_many


def memory(directory):
    """Paměť kontejnerů workerů: první vzorek od 10. minuty vs. poslední vzorek (podle t, ne podle pořadí v souboru).
    8A-SCALE-2F: t je čas od started_epoch. Vzorek, kdy sampler přečetl started_epoch.txt prázdný (fresh ho právě
    zapisoval), má t = epocha — v běhu 5 to byl první řádek souboru se startovní pamětí a reportér ho bral jako
    „10. minutu“. Takové vzorky se zahodí."""
    path, series = os.path.join(directory, "docker-stats.csv"), {}
    if not os.path.exists(path):
        return {}
    with open(path, encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            try:
                t = int(row["t"])
                if t >= MAX_RUN_ELAPSED_S:
                    continue
                series.setdefault(row["container"], []).append((t, float(row["cpu_pct"]), float(row["mem_mib"])))
            except (ValueError, KeyError, TypeError):
                continue
    out = {}
    for container, points in series.items():
        points.sort(key=lambda p: p[0])
        service = container.replace("esl-scale-", "")       # jméno i s číslem repliky (celery_worker_hardware-3)
        late = [p for p in points if p[0] >= 600]
        entry = {"samples": len(points), "mem_mib_max": max(p[2] for p in points), "cpu_pct_avg": round(sum(p[1] for p in points) / len(points), 1),
                 "cpu_pct_max": max(p[1] for p in points), "duration_s": points[-1][0]}
        if late:
            entry.update(mem_mib_at_10min=late[0][2], mem_mib_end=late[-1][2],
                         growth_pct=round((late[-1][2] - late[0][2]) / late[0][2] * 100, 1) if late[0][2] else None)
        out[service] = entry
    return out


def first_delivery(directory, s1, limits):
    """Propustnost prvního doručení (S1) po fázích a co ji omezuje — z vzorků fronty a z výsledků ticků dispatcheru.
    Fáze A: dávky položek ještě běží (přímé odeslání z dávky + dispatcher). Fáze B: všechny položky už mají operaci,
    doručuje jen dispatcher."""
    path = os.path.join(directory, "s1-samples.csv")
    if not s1 or not os.path.exists(path):
        return None
    with open(path, encoding="utf-8") as handle:
        rows = [(float(r["t"]), int(float(r["open_ops"])), int(float(r["queued_items"])), int(float(r["active_total"])))
                for r in csv.DictReader(handle)]
    total = s1["triggered"]["devices"]
    rows = [r for r in rows if r[2] > 0 or r[0] > 10]
    split = next((r for r in rows if r[0] > 10 and r[2] - r[1] <= 0.002 * total), rows[-1])
    end = next((r for r in rows if r[0] > split[0] and r[2] <= 0.006 * total), rows[-1])   # bez dobíhání trvale vadných
    done_a = total - split[2]
    out = {"labels": total, "seconds": s1["seconds"], "labels_per_s_overall": round(s1["confirmed"] / s1["seconds"], 2),
           "phase_a_batches": {"seconds": round(split[0], 1), "delivered": done_a, "labels_per_s": round(done_a / split[0], 2),
                               "left_queued_for_dispatcher": split[2]},
           "phase_b_dispatcher_only": {"seconds": round(end[0] - split[0], 1), "delivered": split[2] - end[2],
                                       "labels_per_s": round((split[2] - end[2]) / max(1.0, end[0] - split[0]), 2),
                                       "avg_active_leases": round(sum(r[3] for r in rows if split[0] < r[0] <= end[0])
                                                                  / max(1, sum(1 for r in rows if split[0] < r[0] <= end[0])), 1)}}
    ticks, log = [], os.path.join(directory, "logs", "celery_worker_dispatch.jsonl")
    if not os.path.exists(log):
        log = os.path.join(directory, "logs", "celery_worker.jsonl")      # výsledky SCALE-1 (tick ve frontě celery)
    if os.path.exists(log):
        with open(log, encoding="utf-8", errors="replace") as handle:
            for line in handle:
                if "dispatch_hardware_operations" not in line or "periodic_task_finished" not in line:
                    continue
                try:
                    record = json.loads(line)
                except ValueError:
                    continue
                result = record.get("result") if isinstance(record.get("result"), dict) else None
                if result and s1["since"][:19] <= record.get("timestamp", "")[:19] <= s1["until"][:19] and not result.get("skipped"):
                    ticks.append((record["timestamp"], result.get("dispatched", 0), result.get("blocked") or {}, result.get("active", 0)))
    if ticks:
        from datetime import datetime
        stamps = [datetime.fromisoformat(t[0]) for t in ticks]
        span = max(1.0, (stamps[-1] - stamps[0]).total_seconds())
        busy = [t for t in ticks if t[1] > 0]
        out["dispatcher_ticks_during_s1"] = {
            "ticks": len(ticks), "mean_interval_s": round(span / max(1, len(ticks) - 1), 2),
            "released_total": sum(t[1] for t in ticks), "released_per_tick_mean": round(sum(t[1] for t in busy) / max(1, len(busy)), 1),
            "released_per_tick_max": max(t[1] for t in ticks), "released_per_s": round(sum(t[1] for t in ticks) / span, 2),
            "ticks_blocked_by_provider_budget_pct": round(100 * sum(1 for t in busy if t[2].get("PROVIDER_BUDGET")) / max(1, len(busy)), 1),
            "ticks_blocked_by_store_or_gateway_budget_pct": round(
                100 * sum(1 for t in busy if t[2].get("STORE_BUDGET") or t[2].get("GATEWAY_BUDGET")) / max(1, len(busy)), 1),
            "mean_active_leases_at_tick_start": round(sum(t[3] for t in ticks) / len(ticks), 1),
        }
    provider, tick = s1["budgets"]["limits"]["provider"], 5.0
    out["ceiling"] = {"provider_limit": provider, "tick_seconds": tick, "labels_per_s": provider / tick,
                      "rule": "dispatcher uvolňuje jen při ticku a nejvýš do rozpočtu připojení: provider_limit / tick"}
    return out


def finished(flow):
    if not flow:
        return False
    if flow["scenario"] == "s3":
        return bool(flow["online_part"]["finished"] and flow["catchup"]["finished"])
    return bool(flow["completion"]["finished"])


EXTRA_INFORMATIVE: dict = {}


def evaluate(size, directory, gates, *, second_run: bool = False):
    limits = {gate["id"]: gate for gate in gates["hard"]}
    # 8A-SCALE-2: S9 (vlna změn souběžně s pollem) je tok jako ostatní — platí pro něj všechna obecná kritéria.
    names = FLOWS + (("s9",) if gates.get("ticket") in ("8A-SCALE-2", "8A-SCALE-2F") else ())
    flows = {name: load(directory, name) for name in names}
    s7, s8 = load(directory, "s7"), load(directory, "s8")
    durations, errors, too_many = task_durations(directory)
    mem = memory(directory)
    present = {name: flow for name, flow in flows.items() if flow}
    missing = [name for name in names + ("s7", "s8") if not load(directory, name)]
    checks = []

    def check(gate_id, ok, value):
        checks.append({"id": gate_id, "status": "PASS" if ok else "FAIL", "value": value})

    duplicates = {n: f["invariants"]["duplicate_physical_submits"] for n, f in present.items()}
    # Upřesnění zadavatele: opakování po nesouhlasu zpětného čtení (záměrné, viz perf/scale_readback.py) se vykazuje
    # ODDĚLENĚ od duplicitních odeslání. S readback.json se kritérium počítá z duplicit bez těchto opakování;
    # bez něj ze syrového invariantu (ten počítá obojí a zůstává vidět v kritériu smoke_invariants).
    readback = load(directory, "readback")
    if readback is not None:
        other = readback["duplicate_submits_other_than_readback_resend"]
        check("no_duplicate_physical_submits", not missing and other == 0,
              {"duplicate_submits": other, "readback_mismatch_resends_reported_separately": readback["readback_mismatch_resends"],
               "readback_by_class": readback["by_class"], "raw_invariant_by_scenario": duplicates})
    else:
        check("no_duplicate_physical_submits", not missing and not any(duplicates.values()), duplicates)
    broken = {n: {k: v for k, v in f["invariants"].items() if v} for n, f in present.items()}
    check("smoke_invariants", not missing and not any(broken.values()), {n: v for n, v in broken.items() if v} or "vše 0")
    budgets = {n: f["budgets"]["peak"] for n, f in present.items()}
    check("budgets_never_exceeded", not missing and all(f["budgets"]["within"] for f in present.values()),
          {"peak_max": {k: max(b[k] for b in budgets.values()) for k in ("total", "provider", "store", "gateway", "device")} if budgets else None,
           "limits": next(iter(present.values()))["budgets"]["limits"] if present else None})
    # ADR 8A-SCALE-2F/17: no_starved_store jen z uložených vzorků po prodejnách (<tag>-eligibility.csv) a pokusů
    # (<tag>-attempts.csv.gz); klouzavé okno, žádná výjimka podle jména scénáře — pauza je parametr scénáře
    # (starvation_params.pause_file, S4). Starší definice (2F/15, od startu scénáře) zůstávají informativně.
    # ADR 8A-SCALE-2F/18 (od běhu po 3. závazném): definici určuje kritérium v gates (`source`), krok vzorkování
    # (medián / p95 / max) se reportuje u obou definic.
    from perf import scale_metrics
    criterion = next((c for c in gates.get("hard", []) if c.get("id") == "no_starved_store"), {})
    definition = "2F/18" if "2F/18" in str(criterion.get("source", "")) else "2F/17"
    starved = {}
    for n, f in present.items():
        result = scale_metrics.starvation_from_files(directory, n, f["since"], f["until"],
                                                     (f.get("starvation_params") or {}).get("pause_file"), definition)
        old = f.get("starvation") or {}
        starved[n] = {**{k: v for k, v in result.items() if k not in ("examples", "pauses_utc", "definition")},
                      "informative_2f15": {"starved_store_windows": old.get("starved_store_windows"),
                                           "from_scenario_start": old.get("starved_store_windows_from_scenario_start",
                                                                         old.get("starved_store_windows"))}}
    no_samples = sorted(n for n, v in starved.items() if v.get("missing"))
    check("no_starved_store", not missing and not no_samples and not any(v.get("starved_windows") for v in starved.values()),
          {"definition": f"ADR 8A-SCALE-{definition}", "scenarios_without_samples": no_samples, **starved})
    for name, gate_id in (("s4", "s4_completes_without_intervention"), ("s5", "s5_completes_without_intervention")):
        flow = flows[name]
        check(gate_id, finished(flow), {"finished": finished(flow), "seconds": flow["completion"]["seconds"] if flow else None,
                                        "operations": flow.get("operations_by_status") if flow else None})
    ticks = durations.get("dispatch_hardware_operations", [])
    tick_p95 = percentile(ticks, 0.95)
    check("dispatcher_tick_p95", tick_p95 is not None and tick_p95 < limits["dispatcher_tick_p95"]["max_ms"],
          {"ticks": len(ticks), "p50_ms": percentile(ticks, 0.5), "p95_ms": tick_p95, "p99_ms": percentile(ticks, 0.99),
           "max_ms": max(ticks) if ticks else None})
    api = (flows["s2"] or {}).get("api") or {}
    overview = api.get("dashboard_overview")
    check("dashboard_overview_p95", bool(overview) and overview["requests"] > 0 and overview["errors"] == 0
          and overview["p95_ms"] < limits["dashboard_overview_p95"]["max_ms"], overview)
    recompute = (s8 or {}).get("recompute_ms")
    check("summary_recompute", bool(recompute) and recompute["max"] < limits["summary_recompute"]["max_ms"], recompute)
    locks = {n: {"samples_over_1s": f["sampler"]["lock_wait_samples_over_1s"], "longest_s": f["sampler"]["longest_lock_wait_s"]}
             for n, f in present.items()}
    check("no_lock_wait_over_1s", not missing and not any(v["samples_over_1s"] for v in locks.values()), locks)
    max_connections, path = None, os.path.join(directory, "pg_max_connections.txt")
    if os.path.exists(path):
        with open(path, encoding="utf-8") as handle:
            max_connections = int(handle.read().strip() or 0) or None
    peak_connections = max((f["sampler"]["max_db_connections"] for f in present.values()), default=None)
    check("db_connections_under_limit",
          bool(max_connections and peak_connections is not None and peak_connections < max_connections and not too_many),
          {"peak": peak_connections, "max_connections": max_connections, "too_many_clients_log_lines": too_many})
    workers = sorted(name for name in mem if name.rsplit("-", 1)[0] in WORKER_PREFIXES)
    known = [mem[w].get("growth_pct") for w in workers if mem[w].get("growth_pct") is not None]
    check("worker_memory_stable", bool(known) and len(known) == len(workers) and max(known) < limits["worker_memory_stable"]["max_growth_pct"],
          {w: {k: mem[w].get(k) for k in ("mem_mib_at_10min", "mem_mib_end", "growth_pct", "mem_mib_max")} for w in workers})
    if gates.get("ticket") == "8A-SCALE-1F":
        from perf import scale_gate_1f
        checks.extend(scale_gate_1f.checks(directory, flows, gates, durations))
        scale_gate_1f.apply_lock_pair(checks, directory, flows, gates)
    elif gates.get("ticket") == "8A-SCALE-1G":
        # 8A-SCALE-1G: všechna kritéria 1F beze změny + nová ze sekcí 1–4 (perf/scale_gate_1g.py).
        from perf import scale_gate_1g
        checks.extend(scale_gate_1g.all_checks(directory, flows, gates, durations))
    elif gates.get("ticket") == "8A-SCALE-2":
        # 8A-SCALE-2: kritéria 1G beze změny kromě úprav z ticketu (perf/scale_gate_2.py) + S9; informativní souhrny
        # S9, leasů a úložiště jdou do summary.json (EXTRA_INFORMATIVE).
        from perf import scale_gate_2
        extra, informative = scale_gate_2.all_checks(directory, flows, gates, durations)
        checks.extend(extra)
        EXTRA_INFORMATIVE.update(informative)
    elif gates.get("ticket") == "8A-SCALE-2F":
        # 8A-SCALE-2F: všechna kritéria SCALE-2 + nová ze sekcí 1–5 (perf/scale_gate_2f.py); časové metriky pravidlem
        # dvou běhů proti podadresáři run2 (čerstvá data, S1 + S2 + S9), invarianty jednoběhově.
        from perf import scale_gate_2, scale_gate_2f
        extra, informative = scale_gate_2.all_checks(directory, flows, gates, durations)
        checks.extend(extra)
        checks.extend(scale_gate_2f.new_checks(directory, flows, gates, durations))
        if not second_run:
            EXTRA_INFORMATIVE.update(informative)
            run2 = os.path.join(directory, scale_gate_2f.RUN2)
            second = evaluate(size, run2, gates, second_run=True)[0] if os.path.isdir(run2) else None
            scale_gate_2f.combine_runs(checks, second, gates)
    return checks, missing, flows, present, api, s7, s8, durations, errors, mem


def watched_points(checks, gates=None, run2_scenarios=None) -> list:
    """8A-SCALE-2F (pokyn vlastníka 2026-10-22): časová metrika, která celkově prošla jen pravidlem dvou běhů, protože
    v jednom běhu překročila mez = sledovaný bod reportu. Nepočítá se FAIL běhu 2 způsobený jen tím, že běh 2 daný
    scénář nemá (hodnota None nebo scénáře jen v běhu 1) — o tom rozhoduje běh 1.
    Harness po 3. závazném běhu: běh 2 se vynechává PO SCÉNÁŘÍCH, jen pro scénář, který v běhu 2 chybí, ne pro celé
    kritérium (2F/17 vynechávalo běh 2 u každého kritéria s `scenarios_only_in_run1`, a tím zamlčelo 3. běh S1 1,1 s
    v no_lock_wait_over_1s):
      * režim `scenarios`: sledovaný bod = scénář překročený v jednom běhu a v druhém v mezích (oba ho mají);
      * režim `whole`: běh 2 se vynechá jen u kritéria, které stojí na scénáři, jenž běh 2 nemá (WHOLE_SCENARIOS,
        `run2_scenarios` = scénáře běhu 2; neznámé -> výchozí sada běhu 2 S1, S2, S9)."""
    from perf.scale_gate_2f import TIME_METRICS, _scenario_failures
    limits = {item["id"]: item for item in (gates or {}).get("hard", [])}
    in_run2 = set(run2_scenarios) if run2_scenarios is not None else set(RUN2_DEFAULT_SCENARIOS)
    watched = []
    for check in checks:
        value = check.get("value")
        if check.get("status") != "PASS" or not isinstance(value, dict) or "run1_status" not in value:
            continue
        mode = TIME_METRICS.get(check["id"])
        if mode == "scenarios":
            gate = limits.get(check["id"], {})
            first = _scenario_failures(check["id"], value.get("run1"), gate)
            again = _scenario_failures(check["id"], value.get("run2"), gate)
            for run, failed in (("run1", [s for s, bad in first.items() if bad and s in again and not again[s]]),
                                ("run2", [s for s, bad in again.items() if bad and s in first and not first[s]])):
                if failed:
                    watched.append({"id": check["id"], "run1_status": value.get("run1_status"),
                                    "run2_status": value.get("run2_status"), "failed_run": run, "failed_scenarios": sorted(failed),
                                    "failed_value": {s: (value.get(run) or {}).get(s) for s in sorted(failed)}})
            continue
        for run in ("run1", "run2"):
            if value.get(f"{run}_status") != "FAIL" or value.get(run) is None:
                continue
            if run == "run2" and not set(WHOLE_SCENARIOS.get(check["id"], ())) <= in_run2:
                continue
            watched.append({"id": check["id"], "run1_status": value.get("run1_status"),
                            "run2_status": value.get("run2_status"), "failed_run": run, "failed_value": value.get(run)})
    return watched


# Scénáře, ze kterých kritérium v režimu `whole` měří (bez nich běh 2 hodnotu nemá); běh 2 = S1, S2, S9 (scale.sh run2).
WHOLE_SCENARIOS = {"lost_chunk_recovered_in_2min": ("s5",), "lease_recovery_bounded": ("s3", "s4", "s5"),
                   "summary_recompute": ("s8",)}
RUN2_DEFAULT_SCENARIOS = ("s1", "s2", "s9")


def run2_scenarios_of(directory: str) -> list | None:
    """Scénáře, které běh 2 skutečně má (soubory <tag>.json v run2/); None = běh 2 neexistuje."""
    run2 = os.path.join(directory, "run2")
    if not os.path.isdir(run2):
        return None
    return sorted(name[:-5] for name in os.listdir(run2) if len(name) == 7 and name.startswith("s") and name.endswith(".json"))


def main(argv=None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--size", type=int, required=True)
    parser.add_argument("--dir", default=os.environ.get("BENCH_RESULTS_DIR", "/results"))
    parser.add_argument("--gate", default="scale-1f", help="soubor kritérií v perf/gates (scale-1 | scale-1f | scale-1g | scale-2)")
    parser.add_argument("--output", default="SUMMARY",
                        help="jméno výstupu bez přípony (výchozí SUMMARY.md + summary.json); přepočet starého běhu jiným jménem")
    parser.add_argument("--note", default=None, help="poznámka pod nadpisem (např. přepočet, ne závazný výsledek)")
    args = parser.parse_args(argv)
    directory = os.path.join(args.dir, str(args.size), os.environ.get("SCALE_RUN_DIR", ""))
    with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "gates", f"{args.gate}.json"), encoding="utf-8") as handle:
        gates = json.load(handle)
    checks, missing, flows, present, api, s7, s8, durations, errors, mem = evaluate(args.size, directory, gates)
    summary = {
        "ticket": gates["ticket"], "size": args.size, "missing_scenarios": missing,
        "status": "PASS" if not missing and all(c["status"] == "PASS" for c in checks) else "FAIL",
        # 8A-SCALE-2: běh ukončený pojistkou paměti hostitele (scale.sh, INTERRUPTED.txt) se nevyhodnocuje jako PASS/FAIL.
        "interrupted": next((open(os.path.join(d, "INTERRUPTED.txt"), encoding="utf-8").read().strip()
                             for d in (directory, os.path.join(directory, "run2")) if os.path.exists(os.path.join(d, "INTERRUPTED.txt"))), None),
        "hard": checks,
        "informative": {
            "flows": {n: {"seconds": f.get("seconds"), "finished": finished(f), "operations_by_status": f.get("operations_by_status"),
                          "throughput_confirmed_per_s": f.get("throughput_confirmed_per_s"),
                          "change_to_confirmed_s": f.get("change_to_confirmed_s"), "operation_duration_s": f.get("operation_duration_s"),
                          "max_oldest_open_s": f["sampler"].get("max_oldest_open_s"), "max_open_ops": f["sampler"].get("max_open_ops"),
                          "max_db_connections": f["sampler"].get("max_db_connections"), "db_size_bytes": f["db"]["size_bytes"],
                          "wal_lsn": f["db"]["wal_lsn"], "rows": f["db"]["rows"]}
                      for n, f in present.items()},
            "s3": {k: flows["s3"].get(k) for k in ("offline_stores", "offline_stores_ops_during_outage", "offline_gateway_health",
                                                   "catchup", "left_after_return")} if flows["s3"] else None,
            "api_during_s2": api, "s7": s7, "s8": s8, "first_delivery": first_delivery(directory, flows["s1"], None),
            "readback": load(directory, "readback"),
            "periodic_tasks_ms": {name: {"runs": len(v), "p50": percentile(v, 0.5), "p95": percentile(v, 0.95), "max": max(v)}
                                  for name, v in sorted(durations.items())},
            "containers": mem,
            "error_log_lines": dict(sorted(errors.items(), key=lambda item: -item[1])[:25]),
            "largest_tables_bytes": (flows["s3"] or flows["s2"] or flows["s1"] or {}).get("db", {}).get("largest_tables_bytes"),
            **EXTRA_INFORMATIVE,
        },
    }
    if summary["interrupted"]:
        summary["status"] = "PŘERUŠENO"
    summary["watched"] = watched_points(checks, gates, run2_scenarios_of(directory))
    summary_name = "summary.json" if args.output == "SUMMARY" else f"{args.output}.json"
    with open(os.path.join(directory, summary_name), "w", encoding="utf-8") as handle:
        json.dump(summary, handle, indent=1, ensure_ascii=False, default=str)
    lines = [f"# {gates['ticket']} — {args.size} cenovek{' (' + os.environ['SCALE_RUN_DIR'] + ')' if os.environ.get('SCALE_RUN_DIR') else ''}: {summary['status']}", ""]
    if args.note:
        lines += [f"> {args.note}", ""]
    if missing:
        lines += [f"Chybí scénáře: {', '.join(missing)}", ""]
    lines += ["| tvrdé kritérium | stav | hodnota |", "|---|---|---|"]
    lines += [f"| {c['id']} | {c['status']} | `{json.dumps(c['value'], ensure_ascii=False, default=str)[:400]}` |" for c in checks]
    if summary["watched"]:
        lines += ["", "**Sledované body** (časová metrika prošla jen pravidlem dvou běhů — v jednom běhu překročena):", ""]
        lines += [f"- `{w['id']}`: běh 1 {w['run1_status']}, běh 2 {w['run2_status']}"
                  f"{' (překročeno v ' + w['failed_run'] + ': ' + ', '.join(w['failed_scenarios']) + ')' if w.get('failed_scenarios') else ''} — "
                  f"`{json.dumps(w['failed_value'], ensure_ascii=False, default=str)[:300]}`" for w in summary["watched"]]
    lines += ["", "| scénář | dokončen | s | potvrzeno/s | změna→potvrzení p50/p95/p99 s | stavy |", "|---|---|---|---|---|---|"]
    for name, flow in summary["informative"]["flows"].items():
        latency = flow["change_to_confirmed_s"] or {}
        lines.append(f"| {name} | {flow['finished']} | {flow['seconds']} | {flow['throughput_confirmed_per_s']} | "
                     f"{latency.get('p50')}/{latency.get('p95')}/{latency.get('p99')} | `{json.dumps(flow['operations_by_status'])}` |")
    with open(os.path.join(directory, f"{args.output}.md"), "w", encoding="utf-8") as handle:
        handle.write("\n".join(lines) + "\n")
    print("\n".join(lines))
    return 0 if summary["status"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
