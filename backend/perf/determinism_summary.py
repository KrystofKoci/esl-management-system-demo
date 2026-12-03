"""
8A-2B-11BP: vyhodnocení důkazu determinismu čítačů SQL (scripts/perf/determinism.sh).

    python -m perf.determinism_summary --dir /results --rounds 5

Čte poll-<V>-<normal|slow>-r<k>.json, hot-…, dispatcher-… a pro každou variantu ověří, že každý čítač má ve VŠECH
kolech (normální i zpomalená rychlost) jedinou hodnotu. Zapíše DETERMINISM.md; návratový kód 0 = deterministické.
Soubor repro-poll-* (provozní práh pozorování gateway + zpomalení) se jen vypíše — kolísat smí, to je příčina.
"""
import argparse
import glob
import json
import os
import re
import statistics
import sys


def _load(pattern: str) -> list[tuple[str, str, dict]]:
    out = []
    for path in sorted(glob.glob(pattern)):
        match = re.search(r"-([A-Z])-(normal|slow)-r(\d+)\.json$", path)
        if match:
            with open(path, encoding="utf-8") as handle:
                out.append((match.group(1), match.group(2), json.load(handle)))
    return out


def main(argv=None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dir", default=os.environ.get("BENCH_RESULTS_DIR", "/results"))
    parser.add_argument("--rounds", type=int, default=5)
    args = parser.parse_args(argv)
    series: dict = {}      # (varianta, čítač) -> {rychlost: [hodnoty]}
    walls: dict = {}       # (varianta, měření) -> {rychlost: [s]}

    def add(variant, speed, name, value, wall_name=None, wall=None):
        series.setdefault((variant, name), {}).setdefault(speed, []).append(value)
        if wall_name:
            walls.setdefault((variant, wall_name), {}).setdefault(speed, []).append(wall)

    for variant, speed, row in _load(os.path.join(args.dir, "poll-*.json")):
        for index, run in enumerate(row["runs"]):
            add(variant, speed, f"poll run {index + 1} sql", run["sql_statements"], f"poll run {index + 1}", run["wall_s"])
            add(variant, speed, f"poll run {index + 1} gateway observations", run["result"].get("gateway_observations"))
    for variant, speed, row in _load(os.path.join(args.dir, "hot-*.json")):
        add(variant, speed, "hot path sql [worst]", row["sql"], "hot path [worst]", row["wall_s"])
        add(variant, speed, "hot path transactions [worst]", row["transactions"])
        add(variant, speed, "hot path commits [worst]", row["commits"])
    for variant, speed, row in _load(os.path.join(args.dir, "dispatcher-*.json")):
        add(variant, speed, "dispatcher sql/tick", row["sql_per_tick"]["median"], "dispatcher tick [ms]", row["tick_ms"]["median"])

    lines = ["# Determinismus čítačů SQL (8A-2B-11BP)", "",
             f"Každá varianta: {args.rounds} kol při normální rychlosti a {args.rounds} kol se zpomalenou databází "
             "(limit CPU kontejneru db-bench). Čítač je deterministický, když má ve všech kolech jedinou hodnotu.", "",
             "| varianta | čítač | normální (kol) | zpomalené (kol) | hodnoty | deterministický |", "|---|---|---|---|---|---|"]
    failures = []
    for (variant, name), by_speed in sorted(series.items()):
        normal, slow = by_speed.get("normal", []), by_speed.get("slow", [])
        values = sorted({json.dumps(value) for value in normal + slow})
        ok = len(values) == 1 and len(normal) >= args.rounds and len(slow) >= args.rounds
        if not ok:
            failures.append(f"{variant} {name}")
        lines.append(f"| {variant} | {name} | {len(normal)} | {len(slow)} | {', '.join(values)} | {'ano' if ok else 'NE'} |")
    lines += ["", "## Zpomalení skutečně nastalo (medián času)", "", "| varianta | měření | normální | zpomalené | poměr |", "|---|---|---|---|---|"]
    for (variant, name), by_speed in sorted(walls.items()):
        normal, slow = statistics.median(by_speed.get("normal", [0])), statistics.median(by_speed.get("slow", [0]))
        lines.append(f"| {variant} | {name} | {normal:.2f} | {slow:.2f} | {slow / normal if normal else 0:.2f}× |")
    for path in sorted(glob.glob(os.path.join(args.dir, "repro-poll-*.json"))):
        with open(path, encoding="utf-8") as handle:
            runs = json.load(handle)["runs"]
        lines += ["", "## Reprodukce příčiny (krátký práh HW_HEALTH_HEARTBEAT_SECONDS=20, zpomaleno) — čítač závisí na čase", "",
                  "; ".join(f"běh {i + 1}: {run['sql_statements']} SQL, pozorování gateway {run['result'].get('gateway_observations')}, "
                            f"{run['wall_s']} s" for i, run in enumerate(runs))]
    lines += ["", "Výsledek: **" + ("FAIL — " + "; ".join(failures) if failures else "PASS") + "**"]
    text = chr(10).join(lines) + chr(10)
    with open(os.path.join(args.dir, "DETERMINISM.md"), "w", encoding="utf-8") as handle:
        handle.write(text)
    print(text, flush=True)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
