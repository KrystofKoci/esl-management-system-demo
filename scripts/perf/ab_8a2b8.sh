#!/usr/bin/env bash
# 8A-2B-8 §6: same-session A/B/C — P (8A-2B-6P, e82445a), B (5376a64), N (tento strom) STŘÍDAVĚ nad stejnými daty.
#   AB_CODE_P=... AB_CODE_B=... AB_STATE=... bash scripts/perf/ab_8a2b8.sh [kol=6]
# Každé kolo a varianta: obnova DB + Redis ze šablony, hot path 200 zařízení (bez instrumentace), poll 2000 zařízení.
# Výsledky: backend/perf/results/$PERF_TICKET (výchozí 8a-2b-8). Od čistého checkoutu vše připraví scripts/perf.sh.
set -uo pipefail
cd "$(dirname "$0")/../.."
rounds="${1:-6}"
out="backend/perf/results/${PERF_TICKET:-8a-2b-8}"
export AB_RESULTS="${AB_RESULTS:-$(pwd -W 2>/dev/null || pwd)/$out}"
mkdir -p "$out"
for round in $(seq 1 "$rounds"); do
  for variant in P B N; do
    bash scripts/perf/ab.sh restore "$variant" >/dev/null
    bash scripts/perf/ab.sh run "$variant" python -m perf.hotpath_ab --devices 200 --mode time --tag "r$round" 2>&1 | grep '^\[abc\] {' | sed "s/^/round=$round /"
    bash scripts/perf/ab.sh restore "$variant" >/dev/null
    bash scripts/perf/ab.sh run "$variant" python -m perf.run poll --runs 2 >/dev/null 2>&1
    newest="$(ls -t "$out"/poll-2000-*.json 2>/dev/null | head -1)"
    [ -n "$newest" ] && mv "$newest" "$out/poll-$variant-r$round.json" && echo "round=$round [poll] $variant -> poll-$variant-r$round.json"
    rm -f "$out"/app-log-*.jsonl
  done
done
