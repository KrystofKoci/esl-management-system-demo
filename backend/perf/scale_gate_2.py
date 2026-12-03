"""8A-SCALE-2: vyhodnocení kritérií závazného běhu 250 000 (gates/scale-2.json). Všechna kritéria 1G se počítají beze
změny (perf.scale_gate_1f + perf.scale_gate_1g, prahy z gates/scale-2.json); tento modul jen
  * vyřadí z tvrdých kritérií `no_lease_expiration_outside_s5` (ticket 8A-SCALE-2 §3: počet propadlých leasů je
    informativní) a nahradí ho `lease_recovery_bounded`,
  * přejmenuje `poll_throughput_vs_1f` na `throughput_s1_s2` (prahy 80 % hodnot z 1G, pravidlo dvou běhů beze změny),
  * nahradí `simulator_memory` měřením na velikosti běhu (≤ 2 GB naměřeno, ne projekce),
  * doplní `poll_no_cycle_overlap` a `s9_completes_with_invariants` a informativní souhrny (S9, leasy, úložiště).
Čte jen soubory adresáře výsledků."""
import os
from datetime import datetime, timezone

from perf import scale_gate_1g

DROPPED = ("no_lease_expiration_outside_s5", "simulator_memory")
RENAMED = {"poll_throughput_vs_1f": "throughput_s1_s2"}


def _iso(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def broker_outages(directory: str) -> list[tuple[datetime, datetime]]:
    """[(zastaven, znovu spuštěn)] z s4_redis.txt (řádky redis_stopped_at / redis_started_at, ISO UTC)."""
    path = os.path.join(directory, "s4_redis.txt")
    stopped, out = None, []
    if not os.path.exists(path):
        return out
    with open(path, encoding="utf-8") as handle:
        for line in handle:
            parts = line.split()
            if len(parts) >= 2 and parts[0] == "redis_stopped_at":
                stopped = _iso(parts[1])
            elif len(parts) >= 2 and parts[0] == "redis_started_at" and stopped is not None:
                out.append((stopped, _iso(parts[1])))
                stopped = None
    return out


def _finished(flow: dict | None) -> bool:
    """Totéž jako perf.scale_report.finished (S3 = online část i dorovnání)."""
    if not flow:
        return False
    if flow.get("scenario") == "s3":
        return bool(flow["online_part"]["finished"] and flow["catchup"]["finished"])
    return bool((flow.get("completion") or {}).get("finished"))


def _scenario_of(at: datetime, flows: dict) -> str:
    for name, flow in flows.items():
        if flow and flow.get("since") and flow.get("until") and _iso(flow["since"]) <= at <= _iso(flow["until"]):
            return name
    return "mimo scénář"


def lease_recovery(directory: str, flows: dict, grace_s: float) -> dict:
    """Každý propadlý lease (log `hardware_dispatch_leases_expired`, ADR 8A-SCALE-1G/15) musí dispatcher vrátit
    nejpozději grace_s po okamžiku, kdy to šlo: po propadnutí leasu, a spadlo-li propadnutí do výpadku brokeru, po
    návratu brokeru (beat ani tick bez brokeru neběží). Tick vypisuje nejvýš 20 operací seřazených od nejstaršího
    propadnutí, takže nejhorší zpoždění v ticku je mezi vypsanými."""
    outages = broker_outages(directory)
    delays, by_scenario, listed, total, worst = [], {}, 0, 0, None
    for _service, record in scale_gate_1g._records(directory, ("hardware_dispatch_leases_expired",)):
        try:
            recovered_at = _iso(record["timestamp"])
        except (KeyError, ValueError):
            continue
        count = int(record.get("count") or len(record.get("operations") or []))
        total += count
        scenario = _scenario_of(recovered_at, flows)
        by_scenario[scenario] = by_scenario.get(scenario, 0) + count
        for operation in record.get("operations") or []:
            if not operation.get("expired_at"):
                continue
            expired = _iso(operation["expired_at"])
            available = expired
            for down, up in outages:
                if down <= expired <= up:
                    available = max(available, up)
            delay = (recovered_at - available).total_seconds()
            delays.append(delay)
            listed += 1
            if worst is None or delay > worst["delay_s"]:
                worst = {"delay_s": round(delay, 1), "operation": operation, "recovered_at": record["timestamp"],
                         "scenario": scenario}
    return {"expired_total": total, "listed": listed, "by_scenario": by_scenario,
            "max_delay_after_recoverable_s": round(max(delays), 1) if delays else None, "grace_s": grace_s,
            "worst": worst, "broker_outages": [[d.isoformat(), u.isoformat()] for d, u in outages]}


def s9_interference(directory: str, flows: dict, s9: dict | None) -> dict:
    """S9 informativně: propustnost vlny při souběžném pollu vs. S2 a délka průchodů pollu v okně S9 vs. mimo vlny."""
    runs = scale_gate_1g.task_runs(directory).get("poll_device_states", [])
    windows = {name: (_iso(f["since"]), _iso(f["until"])) for name, f in {**flows, "s9": s9}.items()
               if f and f.get("since") and f.get("until")}

    def overlapping(start, end, window):
        return start <= window[1] and end >= window[0]
    in_s9 = [round(d) for s, e, d in runs if "s9" in windows and overlapping(s, e, windows["s9"])]
    quiet = [round(d) for s, e, d in runs if not any(overlapping(s, e, w) for w in windows.values())]
    in_waves = [round(d) for s, e, d in runs if any(overlapping(s, e, w) for n, w in windows.items() if n != "s9")]
    requested = None
    path = os.path.join(directory, "s9_poll.txt")
    if os.path.exists(path):
        with open(path, encoding="utf-8") as handle:
            requested = handle.read().strip()
    s2 = flows.get("s2") or {}
    return {"poll_requested": requested,
            "s9_throughput_per_s": (s9 or {}).get("throughput_confirmed_per_s"),
            "s2_throughput_per_s": s2.get("throughput_confirmed_per_s"),
            "s9_change_to_confirmed_s": (s9 or {}).get("change_to_confirmed_s"),
            "s2_change_to_confirmed_s": s2.get("change_to_confirmed_s"),
            "poll_pass_ms_overlapping_s9": in_s9, "poll_pass_ms_overlapping_other_waves": in_waves,
            "poll_pass_ms_quiet": quiet}


def storage(directory: str) -> dict:
    path, out = os.path.join(directory, "storage.txt"), {"tables": {}}
    if not os.path.exists(path):
        return {}
    with open(path, encoding="utf-8") as handle:
        for line in handle:
            parts = line.split()
            if len(parts) == 3 and parts[0] == "table" and parts[2].isdigit():
                out["tables"][parts[1]] = int(parts[2])
            elif len(parts) == 2 and parts[0] in ("db_size_bytes", "pg_wal_bytes"):
                out[parts[0]] = int(parts[1]) if parts[1].isdigit() else parts[1]
            elif len(parts) == 2 and parts[0] == "wal_lsn":
                out["wal_lsn"] = parts[1]
    return out


def all_checks(directory: str, flows: dict, gates: dict, durations: dict) -> tuple[list[dict], dict]:
    gate = {item["id"]: item for item in gates["hard"]}
    checks, informative = [], {}
    for item in scale_gate_1g.all_checks(directory, flows, gates, durations):
        if item["id"] in DROPPED:
            informative[f"{item['id']} (1G, v SCALE-2 informativně)"] = item
            continue
        checks.append({**item, "id": RENAMED.get(item["id"], item["id"])})

    def check(gate_id: str, ok: bool, value) -> None:
        checks.append({"id": gate_id, "status": "PASS" if ok else "FAIL", "value": value})

    s9 = scale_gate_1g._load(directory, "s9")
    finished = {name: _finished(flow) for name, flow in {**flows, "s9": s9}.items()}
    # Stejně jako no_duplicate_physical_submits v perf.scale_report: z readback.json (opakování po nesouhlasu zpětného
    # čtení se vykazuje zvlášť), bez něj ze syrového invariantu všech toků.
    readback = scale_gate_1g._load(directory, "readback")
    if readback is not None:
        duplicates_ok = readback["duplicate_submits_other_than_readback_resend"] == 0
    else:
        duplicates_ok = not any(((f or {}).get("invariants") or {}).get("duplicate_physical_submits") for f in {**flows, "s9": s9}.values())
    recovery = lease_recovery(directory, flows, gate["lease_recovery_bounded"]["grace_s"])
    bounded = recovery["max_delay_after_recoverable_s"] is None or recovery["max_delay_after_recoverable_s"] <= recovery["grace_s"]
    not_finished = sorted(name for name, ok in finished.items() if not ok)
    check("lease_recovery_bounded", duplicates_ok and not not_finished and bounded,
          {**recovery, "duplicate_physical_submits_ok": duplicates_ok, "scenarios_not_finished": not_finished,
           "lease_s": gate["lease_recovery_bounded"]["lease_s"]})

    polls = scale_gate_1g.task_runs(directory).get("poll_device_states", [])
    skipped = sum(1 for _s, _r in scale_gate_1g._records(directory, ("poll_device_states_skipped_overlap",)))
    check("poll_no_cycle_overlap", bool(polls) and scale_gate_1g.overlaps(polls) == 0,
          {"passes": len(polls), "overlapping": scale_gate_1g.overlaps(polls), "skipped_by_guard": skipped})

    s9_invariants = {k: v for k, v in ((s9 or {}).get("invariants") or {}).items() if v}
    check("s9_completes_with_invariants", finished["s9"] and not s9_invariants,
          {"completion": (s9 or {}).get("completion"), "nonzero_invariants": s9_invariants or "vše 0",
           "operations": (s9 or {}).get("operations_by_status")})

    memory = scale_gate_1g._load(directory, "redis-memory") or {}
    limit_gb = gate["simulator_memory_measured"]["max_gb"]
    check("simulator_memory_measured", bool(memory) and memory.get("bytes", 1e18) <= limit_gb * 1e9, {**memory, "max_gb": limit_gb})

    informative["s9_interference"] = s9_interference(directory, flows, s9)
    informative["storage_after_run"] = storage(directory)
    return checks, informative
