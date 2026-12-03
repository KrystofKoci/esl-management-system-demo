"""
8A-2B-11P: vyhodnocení perf gate ze DVOU běhů (ADR 8A-2B-11P/1, backend/perf/README.md).

    python -m perf.two_run_verdict --gate /app/perf/gates/<ticket>.json --first <běh 1> --second <běh 2 (opakování)>

Pravidlo:
  * ČÍTAČE SQL jsou tvrdý gate v KAŽDÉM běhu (přesná shoda nebo předem deklarovaná mez) — vyhodnocuje perf.gate_summary.
  * ČASOVÁ metrika je REGRESE jen tehdy, když překročí limit V OBOU bězích (každý s nejméně `min_rounds` párovými koly).
    Nad limitem v jednom běhu a pod ním ve druhém = šum hostitele, ne regrese.
Zapíše VERDICT.md do adresáře druhého běhu (`--out`, výchozí BENCH_RESULTS_DIR). Návratový kód: 0 = PASS, 1 = FAIL.
"""
import argparse
import json
import os
import statistics

from perf.gate_summary import collect, paired


def _counters_failed(directory: str) -> bool:
    with open(os.path.join(directory, "SUMMARY.md"), encoding="utf-8") as handle:
        return "FAIL (čítače)" in handle.read()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--gate", required=True)
    parser.add_argument("--first", required=True)
    parser.add_argument("--second", required=True)
    # Adresář prvního běhu je v bench kontejneru jen pro čtení — verdikt se zapisuje k DRUHÉMU běhu (BENCH_RESULTS_DIR).
    parser.add_argument("--out", default=os.environ.get("BENCH_RESULTS_DIR") or None)
    args = parser.parse_args(argv)
    with open(args.gate, encoding="utf-8") as handle:
        gate = json.load(handle)
    min_rounds = int(gate.get("min_rounds", 8))
    runs = (args.first, args.second)
    lines = [f"# Perf gate {gate.get('ticket', '')} — verdikt ze dvou běhů", "",
             "Časová metrika je regrese jen při překročení limitu v OBOU bězích; čítače jsou tvrdý gate v každém běhu.", "",
             "| metrika | srovnání | limit | běh 1 (medián, kol) | běh 2 (medián, kol) | výsledek |", "|---|---|---|---|---|---|"]
    failures = [f"čítače v běhu {index}" for index, run in enumerate(runs, 1) if _counters_failed(run)]
    for rule in gate["times"]:
        medians, over = [], []
        for run in runs:
            differences = paired(collect(run, rule["new"])[1].get(rule["metric"], {}), collect(run, rule["base"])[1].get(rule["metric"], {}))
            if len(differences) < min_rounds:
                medians.append(f"málo kol ({len(differences)})")
                over.append(True)                       # neúplný běh se počítá jako překročení
                continue
            median = statistics.median(differences)
            medians.append(f"{median:+.2f} % ({len(differences)})")
            over.append(median > rule["max"] or (rule.get("min") is not None and median < rule["min"]))
        verdict = "REGRESE (oba běhy nad limitem)" if all(over) else "šum (jen jeden běh nad limitem)" if any(over) else "ano"
        if all(over):
            failures.append(f"{rule['metric']} {rule['new']} vs {rule['base']}")
        lines.append(f"| {rule['metric']} | {rule['new']} vs {rule['base']} | ≤ {rule['max']:+g} % | {medians[0]} | {medians[1]} | {verdict} |")
    lines += ["", "Výsledek: **" + ("FAIL — " + "; ".join(failures) if failures else "PASS") + "**"]
    text = chr(10).join(lines) + chr(10)
    with open(os.path.join(args.out or args.second, "VERDICT.md"), "w", encoding="utf-8") as handle:
        handle.write(text)
    print(text)
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
