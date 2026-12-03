"""
8A-2B-9B: perf gate řízený souborem kritérií (backend/perf/gates/<ticket>.json) — tvrdé čítače + párová kola.

    python -m perf.gate_summary --gate /app/perf/gates/<ticket>.json [--results /results]

Zobecňuje perf.paired_summary (8A-2B-10): libovolné varianty kódu, dva scénáře hot path (worst = každé zařízení
jiný obsah, shared = sdílený obsah) a jednostranné meze. Pravidla zůstávají: kritéria se zapisují PŘED prvním
během a po něm se nemění; čítače přesně nebo vysvětleně (s mezí); časy = medián párových rozdílů z nejméně
`min_rounds` kol; sedí-li čítače a neprojdou jen časy, je povolené jedno opakování.
Návratový kód: 0 = PASS, 1 = čítače, 3 = jen časy.
"""
import argparse
import glob
import json
import os
import re
import statistics
import sys

# price_history_statements (8A-2B-11B): příkazy nad selling_price_history v hot path; starší výsledky ho nemají.
HOT_COUNTERS = ("sql", "transactions", "commits", "item_status", "device_sync", "price_history_statements")


def _load(directory: str, pattern: str) -> list[tuple[str, dict]]:
    out = []
    for path in sorted(glob.glob(os.path.join(directory, pattern))):
        with open(path, encoding="utf-8") as handle:
            out.append((os.path.basename(path), json.load(handle)))
    return out


def _round(name: str, row: dict) -> str | None:
    match = re.search(r"(\d+)", row.get("tag") or "") or re.search(r"-r(\d+)[-.]", name)
    return match.group(1) if match else None


def _same(values: list):
    unique = sorted({json.dumps(value, sort_keys=True) for value in values})
    return json.loads(unique[0]) if len(unique) == 1 else [json.loads(value) for value in unique]


def collect(directory: str, variant: str) -> tuple[dict, dict, dict]:
    """(čítače, časy po kolech {metrika: {kolo: hodnota}}, zámky a transakce) jedné varianty."""
    counters, times, locks = {}, {}, {}
    hot = _load(directory, f"abc-{variant}-time-*.json")
    for scenario in sorted({row.get("scenario", "worst") for _file, row in hot}):
        rows = [(file, row) for file, row in hot if row.get("scenario", "worst") == scenario]
        for name in HOT_COUNTERS:
            if all(name in row for _file, row in rows):
                counters[f"hot path {name} [{scenario}]"] = _same([row[name] for _file, row in rows])
        times[f"hot path wall [{scenario}]"] = {_round(file, row): row["wall_s"] for file, row in rows}
        for key in ("device_lock_ms", "transaction_ms"):
            measured = [row for _file, row in rows if row.get(key, {}).get("count")]
            if measured:
                locks[f"{key} [{scenario}]"] = {
                    "count_per_run": _same([row[key]["count"] for row in measured]),
                    "median_ms": round(statistics.median(row[key]["median_ms"] for row in measured), 3),
                    "p95_ms": round(statistics.median(row[key]["p95_ms"] for row in measured), 3),
                    "per_device_total_ms": round(statistics.median(row[key]["total_ms"] / row["devices"] for row in measured), 3),
                }
    poll = _load(directory, f"poll-{variant}-r*.json")
    for index in (0, 1) if poll else ():
        counters[f"poll run {index + 1} sql"] = _same([row["runs"][index]["sql_statements"] for _file, row in poll])
        times[f"poll run {index + 1} wall"] = {_round(file, {}): row["runs"][index]["wall_s"] for file, row in poll}
    scale = _load(directory, f"dispatcher-scale-{variant}*.json")
    if scale:
        counters["dispatcher sql/tick"] = _same([row["sql_per_tick"]["median"] for _file, row in scale])
        counters["dispatcher starved stores"] = _same([row["fairness"]["starved"] for _file, row in scale])
        counters["dispatcher budget violations"] = _same([len(row["budget_violations"]) for _file, row in scale])
        times["dispatcher tick median"] = {_round(file, {}) or "0": row["tick_ms"]["median"] for file, row in scale}
    return counters, times, locks


def paired(new: dict, old: dict) -> list[float]:
    return [(new[key] / old[key] - 1) * 100 for key in sorted(set(new) & set(old), key=int) if old[key]]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--results", default=os.environ.get("BENCH_RESULTS_DIR", "/results"))
    parser.add_argument("--gate", required=True)
    parser.add_argument("--results-root", default="/app/perf/results")
    args = parser.parse_args(argv)
    with open(args.gate, encoding="utf-8") as handle:
        gate = json.load(handle)
    min_rounds = int(gate.get("min_rounds", 8))
    variants = sorted({v for rule in gate["counters"] + gate["times"] for v in (rule["new"], rule["base"])}
                      | set(gate.get("reference", {}).get("map", {})))
    data = {variant: collect(args.results, variant) for variant in variants}
    lines = [f"# Perf gate {gate.get('ticket', '')} — čítače, párová kola, zámky", "", gate.get("note", ""), ""]
    counter_failures, time_failures = [], []

    reference = gate.get("reference")
    if reference:
        directory = os.path.join(args.results_root, reference["dir"])
        lines += [f"## Baseline proti referenci ({reference['dir']}) — musí se rovnat přesně", "",
                  "| varianta | čítač | tento běh | reference | shoda |", "|---|---|---|---|---|"]
        for variant, old_variant in reference["map"].items():
            old = collect(directory, old_variant)[0]
            for name, value in data[variant][0].items():
                expected = old.get(name)
                ok = expected is None or value == expected
                if not ok:
                    counter_failures.append(f"{variant} {name} proti referenci")
                lines.append(f"| {variant} | {name} | {json.dumps(value, ensure_ascii=False)} | "
                             f"{json.dumps(expected, ensure_ascii=False)} | {'ano' if ok else 'NE'} |")
        lines.append("")

    for rule in gate["counters"]:
        new, base, explained = rule["new"], rule["base"], rule.get("explained", {})
        lines += [f"## Čítače {new} proti {base} (tvrdý gate)", "", f"| čítač | {base} | {new} | rozdíl | výsledek |",
                  "|---|---|---|---|---|"]
        for name, value in data[new][0].items():
            old = data[base][0].get(name)
            if old is None:
                continue
            if value == old:
                verdict, delta = "shoda", "0"
            elif name in explained and isinstance(value, (int, float)) and isinstance(old, (int, float)):
                delta = f"{value - old:+g}"
                within = value - old <= explained[name]["max_increase"]
                verdict = f"vysvětleno (mez +{explained[name]['max_increase']:g})" if within else "NE: nad deklarovanou mez"
                if not within:
                    counter_failures.append(f"{new} vs {base}: {name}")
            else:
                verdict, delta = "NE", "—"
                counter_failures.append(f"{new} vs {base}: {name}")
            lines.append(f"| {name} | {json.dumps(old, ensure_ascii=False)} | {json.dumps(value, ensure_ascii=False)} | {delta} | {verdict} |")
        lines.append("")

    # 8A-2B-11B: čítač jednoho scénáře proti jinému scénáři TÉŽE varianty (např. hot path se zapnutými zákonnými
    # náležitostmi proti stejnému obsahu bez nich): rozdíl nejvýš max_increase_per_device na zařízení, nikdy záporný;
    # `equals_counter` navíc vyžaduje, aby rozdíl přesně odpovídal jinému čítači scénáře (nic jiného nepřibylo).
    for rule in gate.get("scenario_counters", []):
        values = data[rule["variant"]][0]
        new = values.get(f"hot path {rule['counter']} [{rule['scenario']}]")
        base = values.get(f"hot path {rule['counter']} [{rule['base_scenario']}]")
        limit = rule["max_increase_per_device"] * rule["devices"]
        lines += [f"## Čítač {rule['counter']}: scénář {rule['scenario']} proti {rule['base_scenario']} "
                  f"(varianta {rule['variant']}, tvrdý gate)", "", rule.get("why", ""), "",
                  "| základ | nový | rozdíl | na zařízení | mez | výsledek |", "|---|---|---|---|---|---|"]
        if not isinstance(new, int) or not isinstance(base, int):
            counter_failures.append(f"{rule['variant']} {rule['scenario']}: {rule['counter']} chybí nebo není stabilní")
            lines += [f"| {json.dumps(base)} | {json.dumps(new)} | — | — | +{limit} | NE: chybí / liší se mezi koly |", ""]
            continue
        delta = new - base
        ok = 0 <= delta <= limit
        note = ""
        if rule.get("equals_counter"):
            other = values.get(f"hot path {rule['equals_counter']} [{rule['scenario']}]")
            ok = ok and delta == other
            note = f"; {rule['equals_counter']} = {json.dumps(other)}"
        if not ok:
            counter_failures.append(f"{rule['variant']} {rule['scenario']} vs {rule['base_scenario']}: {rule['counter']}")
        lines += [f"| {base} | {new} | {delta:+d} | {delta / rule['devices']:+.3f} | +{limit} "
                  f"(+{rule['max_increase_per_device']:g} / zařízení){note} | {'ano' if ok else 'NE'} |", ""]

    lines += [f"## Časy — medián párových rozdílů (nejméně {min_rounds} kol)", "",
              "| metrika | srovnání | mez | kol | medián základ | medián nový | párové rozdíly [%] | medián | výsledek |",
              "|---|---|---|---|---|---|---|---|---|"]
    for rule in gate["times"]:
        new, old = data[rule["new"]][1].get(rule["metric"], {}), data[rule["base"]][1].get(rule["metric"], {})
        differences = paired(new, old)
        low, high = rule.get("min"), rule.get("max")
        bound = f"{low:+g} až {high:+g} %" if low is not None else f"≤ {high:+g} %"
        label = f"{rule['metric']} | {rule['new']} vs {rule['base']} | {bound}"
        if len(differences) < min_rounds:
            time_failures.append(f"{rule['metric']} {rule['new']} vs {rule['base']}")
            lines.append(f"| {label} | {len(differences)} | — | — | — | — | NE: málo kol |")
            continue
        median = statistics.median(differences)
        ok = median <= high and (low is None or median >= low)
        if not ok:
            time_failures.append(f"{rule['metric']} {rule['new']} vs {rule['base']}")
        shown = " ".join(f"{value:+.1f}" for value in differences)
        lines.append(f"| {label} | {len(differences)} | {statistics.median(old.values()):.3f} | "
                     f"{statistics.median(new.values()):.3f} | {shown} | {median:+.2f} % | {'ano' if ok else 'NE'} |")

    lines += ["", "## Zámek zařízení a transakce v hot path (medián přes kola; informativně)", "",
              "| varianta | metrika | počet na běh | medián [ms] | p95 [ms] | součet na zařízení [ms] |", "|---|---|---|---|---|---|"]
    for variant in variants:
        for name, value in data[variant][2].items():
            lines.append(f"| {variant} | {name} | {json.dumps(value['count_per_run'])} | {value['median_ms']} | "
                         f"{value['p95_ms']} | {value['per_device_total_ms']} |")

    if counter_failures:
        verdict, code = "FAIL (čítače)", 1
    elif time_failures:
        verdict, code = "FAIL (jen časy — povoleno jedno opakování: PERF_RERUN=1 bash scripts/perf.sh)", 3
    else:
        verdict, code = "PASS", 0
    failed = counter_failures + time_failures
    lines += ["", f"Výsledek: **{verdict}**" + (f" — {'; '.join(failed)}" if failed else "")]
    text = chr(10).join(lines) + chr(10)
    with open(os.path.join(args.results, "SUMMARY.md"), "w", encoding="utf-8") as handle:
        handle.write(text)
    print(text, flush=True)
    return code


if __name__ == "__main__":
    sys.exit(main())
