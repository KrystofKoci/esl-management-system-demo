"""
8A-2B-8P: souhrn A/B měření (scripts/perf.sh) a srovnání s referenčním během 8A-2B-8.

    python -m perf.ab_summary [--reference /app/perf/results/8a-2b-8] [--tolerance 5]

Čte `abc-<V>-time-*.json`, `poll-<V>-r*.json` a `dispatcher-scale-<V>.json` z BENCH_RESULTS_DIR, vytiskne souhrn a
zapíše ho do `SUMMARY.md` tamtéž. Jen čte soubory — k databázi ani Redis se nepřipojuje.

Pravidlo shody (návratový kód 0 / 1):
  * čítače (počet SQL, transakcí, výsledky položek, žádná vyhladovělá prodejna) se musí rovnat referenci přesně,
  * rozdíly variant změřené střídavě v téže relaci (N vs B, N vs P) se smí od reference lišit nejvýš o
    `tolerance` procentních bodů.
Absolutní časy se vypisují s odchylkou od reference, ale o výsledku nerozhodují: mezi relacemi kolísají
s hostitelem (README), srovnatelné jsou jen střídavé běhy a mediány.
"""
import argparse
import glob
import json
import os
import statistics
import sys

VARIANTS = ("P", "B", "N")


def _load(directory: str, pattern: str) -> list:
    out = []
    for path in sorted(glob.glob(os.path.join(directory, pattern))):
        with open(path, encoding="utf-8") as handle:
            out.append(json.load(handle))
    return out


def _same(values: list):
    """Čítač, který má být ve všech kolech stejný: jedna hodnota, jinak seznam různých."""
    unique = sorted({json.dumps(value, sort_keys=True) for value in values})
    return json.loads(unique[0]) if len(unique) == 1 else [json.loads(value) for value in unique]


def collect(directory: str) -> tuple[dict, dict]:
    """(časy, čítače) — klíč = popis metriky."""
    times, counters = {}, {}
    for variant in VARIANTS:
        hot = _load(directory, f"abc-{variant}-time-*.json")
        if hot:
            times[f"hot path wall {variant} [s]"] = statistics.median(row["wall_s"] for row in hot)
            for name in ("sql", "transactions", "commits", "item_status", "device_sync"):
                counters[f"hot path {name} {variant}"] = _same([row[name] for row in hot])
            counters[f"hot path kol {variant}"] = len(hot)
        poll = _load(directory, f"poll-{variant}-r*.json")
        for index in (0, 1) if poll else ():
            times[f"poll běh {index + 1} wall {variant} [s]"] = statistics.median(row["runs"][index]["wall_s"] for row in poll)
            counters[f"poll běh {index + 1} sql {variant}"] = _same([row["runs"][index]["sql_statements"] for row in poll])
        scale = _load(directory, f"dispatcher-scale-{variant}.json")
        if scale:
            row = scale[-1]
            times[f"dispatcher tick medián {variant} [ms]"] = row["tick_ms"]["median"]
            times[f"dispatcher tick p95 {variant} [ms]"] = row["tick_ms"]["p95"]
            counters[f"dispatcher sql/tick {variant}"] = row["sql_per_tick"]["median"]
            # Rozdělení mezi prodejny závisí na náhodných UUID topologie — přesně se musí rovnat jen "nikdo nehladoví".
            counters[f"dispatcher vyhladovělé prodejny {variant}"] = row["fairness"]["starved"]
            for key in ("min", "max"):
                times[f"dispatcher uvolnění na prodejnu {key} {variant}"] = row["fairness"][key]
            counters[f"dispatcher porušení rozpočtu {variant}"] = len(row["budget_violations"])
    return times, counters


def relative(times: dict) -> dict:
    """Same-session rozdíly variant v procentech."""
    out = {}
    for metric in ("hot path wall {} [s]", "poll běh 1 wall {} [s]", "poll běh 2 wall {} [s]", "dispatcher tick medián {} [ms]"):
        for base in ("B", "P"):
            new, old = times.get(metric.format("N")), times.get(metric.format(base))
            if new is not None and old:
                out[f"{metric.format('N')} vs {base}"] = (new / old - 1) * 100
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--results", default=os.environ.get("BENCH_RESULTS_DIR", "/results"))
    parser.add_argument("--reference", default="/app/perf/results/8a-2b-8")
    parser.add_argument("--tolerance", type=float, default=5.0)
    args = parser.parse_args(argv)

    times, counters = collect(args.results)
    ref_times, ref_counters = collect(args.reference)
    if not times:
        print(f"[ab-summary] žádné výsledky v {args.results}", file=sys.stderr)
        return 2
    lines, failures = [f"# A/B měření — souhrn a srovnání s referencí ({os.path.basename(args.reference.rstrip('/'))})", ""], []

    lines += ["## Čítače (musí se rovnat přesně)", "", "| metrika | tento běh | reference | shoda |", "|---|---|---|---|"]
    for name, value in counters.items():
        expected = ref_counters.get(name)
        ok = name.startswith("hot path kol") or expected is None or value == expected
        if not ok:
            failures.append(name)
        lines.append(f"| {name} | {json.dumps(value, ensure_ascii=False)} | {json.dumps(expected, ensure_ascii=False)} | {'ano' if ok else 'NE'} |")

    lines += ["", f"## Rozdíly variant v téže relaci (tolerance ±{args.tolerance:g} p. b.)", "",
              "| srovnání | tento běh | reference | rozdíl [p. b.] | shoda |", "|---|---|---|---|---|"]
    ref_relative = relative(ref_times)
    for name, value in relative(times).items():
        expected = ref_relative.get(name)
        ok = expected is None or abs(value - expected) <= args.tolerance
        if not ok:
            failures.append(name)
        shown = "—" if expected is None else f"{expected:+.1f} %"
        gap = "—" if expected is None else f"{value - expected:+.1f}"
        lines.append(f"| {name} | {value:+.1f} % | {shown} | {gap} | {'ano' if ok else 'NE'} |")

    lines += ["", "## Absolutní mediány (informativně — závisí na hostiteli)", "",
              f"| metrika | tento běh | reference | odchylka | do ±{args.tolerance:g} % |", "|---|---|---|---|---|"]
    outside = 0
    for name, value in times.items():
        expected = ref_times.get(name)
        if expected:
            drift = (value / expected - 1) * 100
            outside += abs(drift) > args.tolerance
            lines.append(f"| {name} | {value:.3f} | {expected:.3f} | {drift:+.1f} % | {'ano' if abs(drift) <= args.tolerance else 'ne'} |")
        else:
            lines.append(f"| {name} | {value:.3f} | — | — | — |")

    verdict = "PASS" if not failures else "FAIL"
    lines += ["", f"Výsledek: **{verdict}**" + (f" — neshoda: {', '.join(failures)}" if failures else ""),
              f"Absolutní mediány mimo ±{args.tolerance:g} %: {outside} z {sum(1 for name in times if ref_times.get(name))}."]
    text = "\n".join(lines) + "\n"
    with open(os.path.join(args.results, "SUMMARY.md"), "w", encoding="utf-8") as handle:
        handle.write(text)
    print(text, flush=True)
    return 0 if not failures else 1


if __name__ == "__main__":
    sys.exit(main())
