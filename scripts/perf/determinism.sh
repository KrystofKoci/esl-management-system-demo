#!/usr/bin/env bash
# 8A-2B-11BP: důkaz determinismu čítačů SQL — stejný počet příkazů při normální i uměle zpomalené rychlosti.
#   AB_CODE_P=... AB_CODE_B=... AB_CODE_H=... AB_STATE=... AB_RESULTS=... AB_RESULTS_REL=... bash scripts/perf/determinism.sh [kol=5]
# Předpoklad: šablony variant existují (scripts/perf.sh kroky 1–4; viz PERF_DETERMINISM=1 bash scripts/perf.sh).
# Pro každou variantu (H = kód před změnou, N = tento strom): `kol` kol při normální rychlosti a `kol` kol se
# ZPOMALENÝM měřicím procesem i databází (limit CPU: bench-runner PERF_SLOW_CPUS, výchozí 0.3 jádra; db-bench totéž)
# — poll (2 běhy), hot path worst a tick dispatcheru. Samotné omezení databáze nestačí: úzké hrdlo je Python.
# Nakonec reprodukce příčiny: poll s krátkým prahem pozorování gateway (BENCH_HEARTBEAT_SECONDS=20, tj. „čerstvá“ jen
# 10 s; v provozu 60 / 30 s) — druhý běh pak gateway zapisuje znovu podle toho, jak dlouho první běh trval, a čítač
# vyjde jinak než se zafixovaným prahem. Jen se vypíše (to je kolísání z 8A-2B-11B, ne chyba).
# Výstup: $AB_RESULTS_REL/DETERMINISM.md; návratový kód 0 = každý čítač má ve všech kolech jedinou hodnotu.
# Dotýká se VÝHRADNĚ stacku esl-bench; limit CPU kontejneru db-bench po sobě vždy vrací.
set -uo pipefail
cd "$(dirname "$0")/../.."
export MSYS_NO_PATHCONV=1
rounds="${1:-5}"
out="${AB_RESULTS_REL:?AB_RESULTS_REL}/determinism"
slow_cpus="${PERF_SLOW_CPUS:-0.3}"
all_cpus="$(docker info --format '{{.NCPU}}')"
db_container="$(docker compose -p esl-bench -f docker-compose.bench.yml ps -q db-bench)"
[ -n "$db_container" ] || { echo "[determinism] db-bench neběží" >&2; exit 2; }
mkdir -p "$out"
rm -f "$out"/*.json
export AB_RESULTS="${AB_RESULTS:?AB_RESULTS}/determinism"
speed() {  # normal | slow
  if [ "$1" = slow ]; then docker update --cpus "$slow_cpus" "$db_container" >/dev/null; export BENCH_RUNNER_CPUS="$slow_cpus"
  else docker update --cpus "$all_cpus" "$db_container" >/dev/null; export BENCH_RUNNER_CPUS=0; fi   # limit db nejde zrušit, jen nastavit na všechna jádra
}
trap 'speed normal' EXIT
keep() {  # vzor nejnovějšího souboru -> cílové jméno
  local newest; newest="$(ls -t $1 2>/dev/null | head -1)"
  [ -n "$newest" ] && mv "$newest" "$2"
}
one() {  # varianta rychlost kolo
  local variant="$1" speed_name="$2" round="$3" tag="$1-$2-r$3"
  bash scripts/perf/ab.sh restore "$variant" >/dev/null
  speed "$speed_name"
  bash scripts/perf/ab.sh run "$variant" python -m perf.run poll --runs 2 >/dev/null 2>&1
  keep "$out/poll-2000-*.json" "$out/poll-$tag.json"
  speed normal; bash scripts/perf/ab.sh restore "$variant" >/dev/null; speed "$speed_name"
  bash scripts/perf/ab.sh run "$variant" python -m perf.hotpath_ab --devices 200 --mode time --tag "$speed_name$round" >/dev/null 2>&1
  keep "$out/abc-$variant-time-200-*.json" "$out/hot-$tag.json"
  speed normal; bash scripts/perf/ab.sh restore "$variant" >/dev/null; speed "$speed_name"
  bash scripts/perf/ab.sh run "$variant" python -m perf.dispatcher scale >/dev/null 2>&1
  keep "$out/dispatcher-scale-2*.json" "$out/dispatcher-$tag.json"
  speed normal
  rm -f "$out"/app-log-*.jsonl
  echo "[determinism] $tag"
}
for round in $(seq 1 "$rounds"); do
  for variant in H N; do one "$variant" normal "$round"; one "$variant" slow "$round"; done
done
# Reprodukce příčiny: provozní práh + zpomalení (jen poll, varianta N).
bash scripts/perf/ab.sh restore N >/dev/null
speed slow
BENCH_HEARTBEAT_SECONDS=20 bash scripts/perf/ab.sh run N python -m perf.run poll --runs 2 >/dev/null 2>&1
speed normal
rm -f "$out"/repro-poll-*.json
keep "$out/poll-2000-*.json" "$out/repro-poll-N-slow-heartbeat20.json"
bash scripts/perf/ab.sh run N python -m perf.determinism_summary --dir /results --rounds "$rounds"
