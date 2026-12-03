"""
8A-2B-10: perf gate — tvrdé čítače + párová střídavá kola (scripts/perf.sh).

    python -m perf.paired_summary [--reference /app/perf/results/<minulý ticket>] [--gate /app/perf/gates/<ticket>.json]

Varianty: H = kód PŘED změnou (předchozí HEAD), N = tento strom; P a B jsou historické baseline (jedno kolo, jen
čítače). Čte `abc-<V>-time-*.json`, `poll-<V>-r<kolo>.json`, `dispatcher-scale-<V>-r<kolo>.json` z BENCH_RESULTS_DIR.

Pravidla (kritéria se stanoví PŘED prvním výsledkem a po něm se nemění):
  1. ČÍTAČE jsou tvrdý gate. P, B a H se musí přesně rovnat referenci (minulý přijatý ticket: P->P, B->B, H->N).
     N se musí přesně rovnat H. Výjimku má jen čítač vyjmenovaný v souboru gate (`explained`), a to jen do
     deklarované meze `max_increase` a s důvodem, který patří do reportu.
  2. ČASY: nejméně `min_rounds` (8) párových kol; v každém kole běží H i N nad stejnými daty těsně po sobě a pořadí
     se střídá. Gate = |medián párových rozdílů (N/H - 1)| <= `tolerance` (5 %).
  3. Když čítače sedí a neprojdou jen časy, je povolené JEDNO opakování (`PERF_RERUN=1 bash scripts/perf.sh`);
     oba běhy patří do reportu. Návratový kód: 0 = PASS, 1 = čítače, 3 = jen časy (lze jednou opakovat).
"""
import argparse
import glob
import json
import os
import re
import statistics
import sys

TIME_METRICS = ("hot path wall [s]", "poll běh 1 wall [s]", "poll běh 2 wall [s]", "dispatcher tick medián [ms]")
HOT_COUNTERS = ("sql", "transactions", "commits", "item_status", "device_sync")


def _load(directory: str, pattern: str) -> list[tuple[str, dict]]:
    out = []
    for path in sorted(glob.glob(os.path.join(directory, pattern))):
        with open(path, encoding="utf-8") as handle:
            out.append((os.path.basename(path), json.load(handle)))
    return out


def _round_of(name: str, row: dict) -> str | None:
    match = re.search(r"-(r\d+)[-.]", name)
    return row.get("tag") or (match.group(1) if match else None)


def _same(values: list):
    unique = sorted({json.dumps(value, sort_keys=True) for value in values})
    return json.loads(unique[0]) if len(unique) == 1 else [json.loads(value) for value in unique]


def collect(directory: str, variant: str) -> tuple[dict, dict]:
    """(čítače, časy po kolech) jedné varianty. Časy: {metrika: {kolo: hodnota}}."""
    counters, times = {}, {metric: {} for metric in TIME_METRICS}
    hot = _load(directory, f"abc-{variant}-time-*.json")
    if hot:
        for name in HOT_COUNTERS:
            counters[f"hot path {name}"] = _same([row[name] for _file, row in hot])
        for file, row in hot:
            times["hot path wall [s]"][_round_of(file, row)] = row["wall_s"]
    poll = _load(directory, f"poll-{variant}-r*.json")
    for index in (0, 1) if poll else ():
        counters[f"poll běh {index + 1} sql"] = _same([row["runs"][index]["sql_statements"] for _file, row in poll])
        for file, row in poll:
            times[f"poll běh {index + 1} wall [s]"][_round_of(file, {})] = row["runs"][index]["wall_s"]
    scale = _load(directory, f"dispatcher-scale-{variant}*.json")
    if scale:
        counters["dispatcher sql/tick"] = _same([row["sql_per_tick"]["median"] for _file, row in scale])
        counters["dispatcher vyhladovělé prodejny"] = _same([row["fairness"]["starved"] for _file, row in scale])
        counters["dispatcher porušení rozpočtu"] = _same([len(row["budget_violations"]) for _file, row in scale])
        for file, row in scale:
            times["dispatcher tick medián [ms]"][_round_of(file, {}) or "r0"] = row["tick_ms"]["median"]
    return counters, times


def paired(new: dict, old: dict) -> list[float]:
    """Párové rozdíly N vs H v procentech, jen kola změřená pro obě varianty."""
    return [(new[key] / old[key] - 1) * 100 for key in sorted(set(new) & set(old)) if key and old[key]]


def load_gate(path: str) -> dict:
    gate = {"tolerance": 5.0, "min_rounds": 8, "explained": {}}
    if path:
        with open(path, encoding="utf-8") as handle:
            gate.update(json.load(handle))
    return gate


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--results", default=os.environ.get("BENCH_RESULTS_DIR", "/results"))
    parser.add_argument("--reference", default=os.environ.get("PERF_REFERENCE", ""))
    parser.add_argument("--gate", default=os.environ.get("PERF_GATE", ""))
    args = parser.parse_args(argv)
    gate = load_gate(args.gate)
    tolerance, min_rounds, explained = float(gate["tolerance"]), int(gate["min_rounds"]), gate["explained"]

    data = {variant: collect(args.results, variant) for variant in ("P", "B", "H", "N")}
    if not data["N"][0] or not data["H"][0]:
        print(f"[paired-summary] chybí výsledky variant H / N v {args.results}", file=sys.stderr)
        return 2
    lines = ["# Perf gate — čítače a párová střídavá kola", "",
             f"Kritéria (stanovená před měřením): čítače přesně; časy = medián párových rozdílů N vs H do ±{tolerance:g} %, "
             f"nejméně {min_rounds} kol. Vysvětlené změny čítačů: {json.dumps(explained, ensure_ascii=False)}", ""]
    counter_failures, time_failures = [], []

    if args.reference:
        lines += [f"## Baseline proti referenci ({os.path.basename(args.reference.rstrip('/'))}) — musí se rovnat přesně", "",
                  "| varianta | čítač | tento běh | reference | shoda |", "|---|---|---|---|---|"]
        for variant, reference_variant in (("P", "P"), ("B", "B"), ("H", "N")):
            reference = collect(args.reference, reference_variant)[0]
            for name, value in data[variant][0].items():
                expected = reference.get(name)
                ok = expected is None or value == expected
                if not ok:
                    counter_failures.append(f"{variant} {name} proti referenci")
                lines.append(f"| {variant} | {name} | {json.dumps(value, ensure_ascii=False)} | "
                             f"{json.dumps(expected, ensure_ascii=False)} | {'ano' if ok else 'NE'} |")
        lines.append("")

    lines += ["## N proti H — čítače (tvrdý gate)", "", "| čítač | H | N | rozdíl | výsledek |", "|---|---|---|---|---|"]
    for name, new in data["N"][0].items():
        old = data["H"][0].get(name)
        if new == old:
            verdict, delta = "shoda", "0"
        elif name in explained and isinstance(new, (int, float)) and isinstance(old, (int, float)):
            delta = f"{new - old:+g}"
            within = 0 <= new - old <= explained[name]["max_increase"]
            verdict = f"vysvětleno (mez +{explained[name]['max_increase']:g})" if within else "NE: nad deklarovanou mez"
            if not within:
                counter_failures.append(name)
        else:
            verdict, delta = "NE", "—"
            counter_failures.append(name)
        lines.append(f"| {name} | {json.dumps(old, ensure_ascii=False)} | {json.dumps(new, ensure_ascii=False)} | {delta} | {verdict} |")

    lines += ["", f"## N proti H — časy, párová kola (gate: |medián| ≤ {tolerance:g} %)", "",
              "| metrika | kol | medián H | medián N | párové rozdíly [%] | medián rozdílů | výsledek |", "|---|---|---|---|---|---|---|"]
    for metric in TIME_METRICS:
        new, old = data["N"][1][metric], data["H"][1][metric]
        differences = paired(new, old)
        if not differences:
            lines.append(f"| {metric} | 0 | — | — | — | — | NE: neměřeno |")
            time_failures.append(metric)
            continue
        median = statistics.median(differences)
        ok = len(differences) >= min_rounds and abs(median) <= tolerance
        if not ok:
            time_failures.append(metric)
        shown = " ".join(f"{value:+.1f}" for value in differences)
        reason = "ano" if ok else ("NE: málo kol" if len(differences) < min_rounds else "NE")
        lines.append(f"| {metric} | {len(differences)} | {statistics.median(old.values()):.3f} | "
                     f"{statistics.median(new.values()):.3f} | {shown} | {median:+.2f} % | {reason} |")

    if counter_failures:
        verdict, code = "FAIL (čítače)", 1
    elif time_failures:
        verdict, code = "FAIL (jen časy — povoleno jedno opakování: PERF_RERUN=1 bash scripts/perf.sh)", 3
    else:
        verdict, code = "PASS", 0
    failed = counter_failures + time_failures
    lines += ["", f"Výsledek: **{verdict}**" + (f" — {', '.join(failed)}" if failed else "")]
    text = chr(10).join(lines) + chr(10)
    with open(os.path.join(args.results, "SUMMARY.md"), "w", encoding="utf-8") as handle:
        handle.write(text)
    print(text, flush=True)
    return code


if __name__ == "__main__":
    sys.exit(main())
