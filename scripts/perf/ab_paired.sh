#!/usr/bin/env bash
# Párová střídavá kola variant kódu nad stejnými daty (8A-2B-10; scénáře a varianta O od 8A-2B-9B).
#   AB_CODE_P=... AB_CODE_B=... AB_CODE_H=... [AB_CODE_O=...] AB_STATE=... bash scripts/perf/ab_paired.sh [kol=8]
# Kolo 0: historické baseline P a B jednou (jen kvůli čítačům). Kola 1..N: varianty těsně po sobě, pořadí se
# rotuje, aby drift hostitele nedopadal vždy na stejnou variantu.
#   H, N: hot path worst + hot path shared + poll + dispatcher scale
#   O (jen když je AB_CODE_O): hot path worst + hot path shared   (reference „kód před 8A-2B-10“)
# Hot path: 200 zařízení; worst = každé zařízení jiný obsah, shared = měřená zařízení tenantu mají stejný produkt.
# Výsledky: $AB_RESULTS_REL (abc-<V>-time-200-<w|s><kolo>-*.json, poll-<V>-r<kolo>.json, dispatcher-scale-<V>-r<kolo>.json).
set -uo pipefail
cd "$(dirname "$0")/../.."
rounds="${1:-8}"
out="${AB_RESULTS_REL:?AB_RESULTS_REL}"
mkdir -p "$out"

hot() {  # varianta kolo scénář(w|s|c)
  local variant="$1" round="$2" scenario="$3" extra=()
  [ "$scenario" = s ] && extra=(--shared)
  [ "$scenario" = c ] && extra=(--compliance)       # 8A-2B-11B: zákonné náležitosti zapnuté (jen varianta N)
  bash scripts/perf/ab.sh restore "$variant" >/dev/null
  bash scripts/perf/ab.sh run "$variant" python -m perf.hotpath_ab --devices 200 --mode time --tag "$scenario$round" "${extra[@]}" 2>&1 \
    | grep '^\[abc\] {' | sed "s/^/round=$round scenario=$scenario /"
}

measure() {  # varianta kolo poll(0|1) dispatcher(0|1)
  local variant="$1" round="$2" poll="$3" dispatcher="$4" newest
  hot "$variant" "$round" w
  [ "$round" = 0 ] || hot "$variant" "$round" s
  # 8A-2B-11B: scénář se zapnutými náležitostmi — jen N (starší varianty tabulku nemají), jen když ho gate žádá.
  if [ "$variant" = N ] && [ "${PERF_COMPLIANCE:-0}" = 1 ] && [ "$round" != 0 ]; then hot N "$round" c; fi
  if [ "$poll" = 1 ]; then
    bash scripts/perf/ab.sh restore "$variant" >/dev/null
    bash scripts/perf/ab.sh run "$variant" python -m perf.run poll --runs 2 >/dev/null 2>&1
    newest="$(ls -t "$out"/poll-2000-*.json 2>/dev/null | head -1)"
    if [ -n "$newest" ]; then mv "$newest" "$out/poll-$variant-r$round.json"; echo "round=$round [poll] $variant"
    else echo "round=$round [poll] $variant SELHALO" >&2; fi
  fi
  if [ "$dispatcher" = 1 ]; then
    bash scripts/perf/ab.sh restore "$variant" >/dev/null
    bash scripts/perf/ab.sh run "$variant" python -m perf.dispatcher scale >/dev/null 2>&1
    newest="$(ls -t "$out"/dispatcher-scale-2*.json 2>/dev/null | head -1)"
    if [ -n "$newest" ]; then mv "$newest" "$out/dispatcher-scale-$variant-r$round.json"; echo "round=$round [dispatcher] $variant"
    else echo "round=$round [dispatcher] $variant SELHALO" >&2; fi
  fi
  rm -f "$out"/app-log-*.jsonl
}

measure P 0 1 0
measure B 0 1 1
variants=(H N)
[ -n "${AB_CODE_O:-}" ] && variants=(O H N)
count=${#variants[@]}
for round in $(seq 1 "$rounds"); do
  for offset in $(seq 0 $((count - 1))); do
    variant="${variants[$(((round + offset) % count))]}"
    if [ "$variant" = O ]; then measure O "$round" 0 0; else measure "$variant" "$round" 1 1; fi
  done
done
