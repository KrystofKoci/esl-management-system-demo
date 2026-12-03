"""8A-SCALE-2F: vyhodnocení závazného běhu 250 000 po opravách (gates/scale-2f.json).

Všechna kritéria SCALE-2 (perf.scale_gate_2 — a s ním 1F/1G) se počítají beze změny prahů. Jediná metodická změna
(ticket §6.1, ADR 8A-SCALE-2F/7): VŠECHNY časové metriky (tick, čekání ve frontě, zámky, idle-in-tx, trvání úloh)
podléhají pravidlu dvou běhů — FAIL jen při překročení v OBOU bězích. Běh 2 = čerstvá data stejného seedu, toky
S1, S2, S9 (podadresář run2). U kritérií rozepsaných po scénářích se pravidlo uplatní PO SCÉNÁŘÍCH: scénář, který
běh 2 nemá (S3, S4, S5), rozhoduje sám běh 1. Počty a invarianty (duplicity, ztracené operace, hladovění, rozpočty,
paměť, …) zůstávají jednoběhové. Nová kritéria ze sekcí 1–5 viz `new_checks`. Čte jen soubory adresáře výsledků."""
import csv
import os
from datetime import datetime, timezone

from perf import scale_gate_1f, scale_gate_1g, scale_metrics

RUN2 = "run2"
# Časové metriky: id -> "scenarios" (hodnota je {scénář: …}, pravidlo po scénářích) | "whole" (celé kritérium)
TIME_METRICS = {
    "dispatcher_tick_p95": "whole", "dispatcher_tick_p95_1f": "whole", "dashboard_overview_p95": "whole",
    "summary_recompute": "whole", "no_lock_wait_over_1s": "scenarios", "dispatch_queue_wait_p95": "scenarios",
    "no_idle_in_transaction_s1": "whole", "first_operation_per_store": "whole", "lost_chunk_recovered_in_2min": "whole",
    "poll_pass_p95": "whole", "periodic_task_p95_half_period": "whole", "periodic_no_long_transaction": "whole",
    "periodic_no_idle_in_tx_over_1s": "whole", "lease_recovery_bounded": "whole",
    # nová (sekce 1–3)
    "summary_transactions_under_1s": "whole", "recompute_p95_half_period": "whole", "lock_wait_p99_under_200ms": "whole",
}
# Kritéria, která už pravidlo dvou běhů mají v sobě (1F / 1G), zůstávají, jak jsou.
ALREADY_TWO_RUN = ("lock_waits_1f", "throughput_s1_s2")


def _percentile(values, share):
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(len(ordered) * share))] if ordered else None


def _iso(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def _scenario_failures(gate_id: str, value: dict, gate: dict) -> dict:
    """{scénář: překročeno?} pro kritéria rozepsaná po scénářích."""
    if gate_id == "no_lock_wait_over_1s":
        return {name: bool((v or {}).get("samples_over_1s")) for name, v in (value or {}).items()}
    if gate_id == "dispatch_queue_wait_p95":
        limit = gate.get("max_ms", 1000)
        return {name: (v or {}).get("p95") is None or v["p95"] >= limit for name, v in (value or {}).items()
                if name in gate.get("scenarios", ("s1", "s2"))}
    return {}


def apply_two_run_rule(checks: list[dict], second: dict[str, dict], gates: dict) -> None:
    """Přepíše stav časových kritérií podle pravidla dvou běhů; hodnota obou běhů zůstává vidět."""
    limits = {item["id"]: item for item in gates["hard"]}
    for item in checks:
        mode = TIME_METRICS.get(item["id"])
        if mode is None or item["id"] in ALREADY_TWO_RUN:
            continue
        other = second.get(item["id"])
        run1_value = item["value"]
        if mode == "scenarios":
            first = _scenario_failures(item["id"], run1_value, limits.get(item["id"], {}))
            again = _scenario_failures(item["id"], (other or {}).get("value"), limits.get(item["id"], {}))
            failed = sorted(name for name, bad in first.items() if bad and again.get(name, True))
            status = "FAIL" if failed else "PASS"
            detail = {"failed_in_both_or_only_run": failed,
                      "scenarios_only_in_run1": sorted(set(first) - set(again))}
        else:
            status = "FAIL" if item["status"] == "FAIL" and (other is None or other["status"] == "FAIL") else "PASS"
            detail = {}
        item["value"] = {"rule": "pravidlo dvou běhů (FAIL jen při překročení v obou)", "run1_status": item["status"],
                         "run2_status": other["status"] if other else None, **detail,
                         "run1": run1_value, "run2": other["value"] if other else None}
        item["status"] = status
# Invarianty, které musí platit v KAŽDÉM běhu, kde se měří (běh 2 má vlastní kontroly souhrnů po S1, S2, S9).
BOTH_RUNS_INVARIANTS = ("summaries_match_reality",)


def _backend_memory(directory: str, s7: dict | None, limit_mib: float) -> dict:
    """Paměť kontejneru backendu během nahrání souboru S7: nárůst = maximum v okně nahrání − poslední vzorek před ním."""
    path = os.path.join(directory, "s7-backend-mem.csv")
    if not s7 or not s7.get("upload_started") or not os.path.exists(path):
        return {"ok": False, "reason": "chybí s7.json okno nahrání nebo s7-backend-mem.csv"}
    start, end = _iso(s7["upload_started"]), _iso(s7["upload_finished"])
    before, during = None, []
    with open(path, encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            try:
                at, mem = _iso(row["utc"]), float(row["mem_mib"])
            except (KeyError, ValueError):
                continue
            if at < start:
                before = mem
            elif at <= end:
                during.append(mem)
    if before is None or not during:
        return {"ok": False, "reason": "žádný vzorek před nahráním nebo během něj", "samples_during": len(during)}
    growth = max(during) - before
    return {"ok": growth < limit_mib, "before_mib": before, "max_during_mib": max(during), "growth_mib": round(growth, 1),
            "samples_during": len(during), "upload_s": round((end - start).total_seconds(), 1), "limit_mib": limit_mib}


def new_checks(directory: str, flows: dict, gates: dict, durations: dict) -> list[dict]:
    gate = {item["id"]: item for item in gates["hard"]}
    checks: list[dict] = []

    def check(gate_id: str, ok: bool, value) -> None:
        checks.append({"id": gate_id, "status": "PASS" if ok else "FAIL", "value": value})

    # §1 souhrny prodejen
    long_tx = [record.get("duration_ms") or 0 for _s, record in scale_gate_1g._records(directory, ("long_transaction",))
               if (record.get("task") or "").endswith("recompute_store_summaries")]
    check("summary_transactions_under_1s", not long_tx,
          {"transactions_over_1s": len(long_tx), "max_ms": max(long_tx) if long_tx else None, "threshold_ms": 1000})
    runs = durations.get("recompute_store_summaries", [])
    p95 = _percentile(runs, 0.95)
    limit = gate["recompute_p95_half_period"]["max_ms"]
    check("recompute_p95_half_period", p95 is not None and p95 < limit,
          {"runs": len(runs), "p50_ms": _percentile(runs, 0.5), "p95_ms": p95,
           "max_ms": max(runs) if runs else None, "limit_ms": limit})
    expected = [name for name in ("s1", "s2", "s9") if flows.get(name)]
    sums = {name: scale_gate_1g._load(directory, f"sumcheck-{name}") for name in expected}
    check("summaries_match_reality", bool(expected) and all(s and s.get("matched") for s in sums.values()),
          {name: ({"matched": s.get("matched"), "attempts": s.get("attempts")} if s else "chybí") for name, s in sums.items()})
    # §3 zámky: p99 všech zamykacích volání běhu (včetně S9) < 200 ms; nejdelší čekání po scénářích je v no_lock_wait_over_1s
    waits = scale_metrics.lock_waits(directory, {n: f for n, f in flows.items() if f},
                                     locking_statements=scale_gate_1f._locking_statements(directory))
    check("lock_wait_p99_under_200ms", waits["p99_under_200ms"] is True,
          {key: waits[key] for key in ("over_200ms", "locking_statements", "share_over_200ms", "max_ms", "over_1s",
                                        "by_scenario", "longest")})
    # §5 POS
    s7 = scale_gate_1g._load(directory, "s7")
    if s7 is not None or "s7" not in gate.get("s7_single_file", {}).get("optional_in", []):
        one = bool(s7) and s7.get("via_api") and s7.get("whole_file_rejected") is None and s7.get("import_parts") == 1 \
            and (s7.get("import") or {}).get("rows_rejected") == 0 and (s7.get("import") or {}).get("rows_total") == s7.get("csv_rows")
        check("s7_single_file", bool(one), {k: (s7 or {}).get(k) for k in ("csv_rows", "csv_bytes", "import", "import_s",
                                                                             "import_parts", "whole_file_rejected", "via_api",
                                                                             "tenant_limit_bytes")})
        memory = _backend_memory(directory, s7, gate["backend_memory_stable_during_import"]["max_growth_mib"])
        check("backend_memory_stable_during_import", memory["ok"], memory)
    return checks


def combine_runs(checks: list[dict], second_checks: list[dict] | None, gates: dict) -> None:
    """Pravidlo dvou běhů pro časové metriky + invarianty, které musí platit v obou bězích."""
    second = {item["id"]: item for item in (second_checks or [])}
    apply_two_run_rule(checks, second, gates)
    for item in checks:
        if item["id"] in BOTH_RUNS_INVARIANTS and item["id"] in second:
            other = second[item["id"]]
            item["value"] = {"rule": "musí platit v obou bězích", "run1": item["value"], "run2": other["value"]}
            item["status"] = "PASS" if item["status"] == "PASS" and other["status"] == "PASS" else "FAIL"
