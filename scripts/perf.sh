#!/usr/bin/env bash
# Reprodukovatelný perf gate od čistého checkoutu, bez ručních kroků (8A-2B-8P; metodika 8A-2B-10).
#   bash scripts/perf.sh [kol=8]
#   PERF_RERUN=1 bash scripts/perf.sh [kol=8]     # JEDNO povolené opakování, když čítače sedí a neprošly jen časy
#
# METODIKA (kritéria se stanoví před měřením a po prvním výsledku se nemění):
#   * ČÍTAČE SQL jsou tvrdý gate: přesná shoda. Očekávaná změna musí být PŘEDEM vyjmenovaná v backend/perf/gates/
#     <ticket>.json (čítač, horní mez, důvod) a vysvětlená v reportu; cokoliv jiného je FAIL.
#   * ČASY: nejméně 8 párových střídavých kol H (kód před změnou) vs N (tento strom); gate = medián párových
#     rozdílů do ±5 %. Absolutní časy ani srovnání mezi relacemi o výsledku nerozhodují (hostitel kolísá).
#   * Sedí-li čítače a neprojdou jen časy, je povolené jedno opakování; oba běhy patří do reportu.
#
# 1) izolovaný stack esl-bench (build image, db-bench, redis-bench)
# 2) varianty jako git worktree: P = 8A-2B-6P (e82445a), B = 5376a64, H = kód před změnou; N = tento strom
# 3) společná data od nuly: perf.make_ab_state (2000 zařízení, seed 42) -> datová šablona + snímek simulátoru
# 4) šablona každé varianty = společná data zmigrovaná jejím kódem
# 5) kolo 0 (P, B jen čítače) + párová kola O/H/N: hot path 200 zařízení ve DVOU scénářích (worst = každé zařízení
#    jiný obsah, 100 % miss cache; shared = stejný produkt na zařízeních více prodejen), poll (2000), dispatcher scale
# 6) souhrn a gate (perf.paired_summary; návratový kód 0 = PASS, 1 = čítače, 3 = jen časy)
#
# Dotýká se VÝHRADNĚ stacku esl-bench (dev / test / prod ne). Výsledky: backend/perf/results/$PERF_TICKET
# (opakování: .../rerun). Kritéria, reference i vysvětlené změny čítačů jsou v backend/perf/gates/$PERF_TICKET.json.
# Volitelně: AB_BASE_COMMIT (H; výchozí HEAD při neuložených změnách backendu, jinak HEAD~1), AB_OLD_COMMIT (O = starší
# reference, výchozí 8f95bbc = kód před 8A-2B-10; prázdné = bez ní), AB_CODE_P / AB_CODE_B / AB_CODE_H / AB_CODE_O,
# AB_STATE (výchozí perf-results/ab-state), AB_DATA_TEMPLATE (výchozí esl_bench_tpl_gen), AB_WORKTREES, AB_KEEP_WORKTREES=1.
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
REPO="$(pwd -W 2>/dev/null || pwd)"
rounds="${1:-8}"
export PERF_TICKET="${PERF_TICKET:-8a-2b-9b}"
out="backend/perf/results/$PERF_TICKET"
if [ "${PERF_RERUN:-0}" = 1 ]; then
  [ -f "$out/SUMMARY.md" ] || { echo "[perf] opakování bez prvního běhu ($out/SUMMARY.md chybí)" >&2; exit 2; }
  # 8A-2B-11P: gate s "time_rule": "both_runs" vyžaduje DRUHÝ běh vždy (časová metrika je regrese jen nad limitem v obou).
  grep -q '"time_rule": "both_runs"' "backend/perf/gates/$PERF_TICKET.json" 2>/dev/null || grep -q "FAIL (jen časy" "$out/SUMMARY.md" || { echo "[perf] opakování je povolené jen po 'FAIL (jen časy'" >&2; exit 2; }
  [ ! -e "$out/rerun" ] || { echo "[perf] opakování už proběhlo ($out/rerun) — druhé povolené není" >&2; exit 2; }
  out="$out/rerun"
fi
[ "$rounds" -ge 8 ] || { echo "[perf] gate vyžaduje nejméně 8 párových kol" >&2; exit 2; }
export AB_RESULTS="$REPO/$out"
export AB_RESULTS_REL="$out"
export AB_STATE="${AB_STATE:-$REPO/perf-results/ab-state}"
export AB_DATA_TEMPLATE="${AB_DATA_TEMPLATE:-esl_bench_tpl_gen}"
P_COMMIT=e82445a; P_ALEMBIC=d7e8f9a0b1c2
B_COMMIT=5376a64; B_ALEMBIC=e8f9a0b1c2d3
if git diff --quiet HEAD -- backend 2>/dev/null; then default_base="HEAD~1"; else default_base="HEAD"; fi
H_COMMIT="$(git rev-parse --short "${AB_BASE_COMMIT:-$default_base}")"
# 8A-2B-9B: O = starší reference „kód před 8A-2B-10“ (gate nejhoršího případu a sdíleného obsahu); prázdné = bez ní.
O_COMMIT="${AB_OLD_COMMIT-8f95bbc}"
DC="docker compose -p esl-bench -f docker-compose.bench.yml"
log() { echo "[perf] $*"; }
mkdir -p "$out" "$AB_STATE"

log "1/6 stack esl-bench"
$DC build -q backend >/dev/null
$DC up -d --wait db-bench redis-bench >/dev/null 2>&1

log "2/6 varianty (H = kód před změnou: $H_COMMIT)"
created=()
cleanup() {
  for dir in "${created[@]:-}"; do
    [ -z "$dir" ] || git worktree remove --force "$dir" >/dev/null 2>&1 || true
  done
}
trap cleanup EXIT
worktrees="${AB_WORKTREES:-$(dirname "$REPO")/.esl-perf-baselines}"
pairs=("P:$P_COMMIT" "B:$B_COMMIT" "H:$H_COMMIT")
[ -z "$O_COMMIT" ] || pairs+=("O:$(git rev-parse --short "$O_COMMIT")")
for pair in "${pairs[@]}"; do
  variant="${pair%%:*}"; commit="${pair##*:}"; name="AB_CODE_$variant"
  if [ -z "${!name:-}" ]; then
    dir="$worktrees/$variant-$commit"
    if [ ! -d "$dir/backend" ]; then
      git worktree add --detach "$dir" "$commit" >/dev/null 2>&1
      [ "${AB_KEEP_WORKTREES:-0}" = 1 ] || created+=("$dir")
    fi
    export "$name=$dir/backend"
  fi
  log "  $variant = ${!name}"
done
log "  N = $REPO/backend ($(git rev-parse --short HEAD)$(git diff --quiet HEAD -- backend 2>/dev/null || echo ' + neuložené změny'))"

log "3/6 společná data + snímek simulátoru (perf.make_ab_state)"
bash scripts/perf/ab.sh state P --devices 2000 --seed 42 --events 2000 --audit 5000 --job-history 3 > "$out/make_ab_state.log" 2>&1 \
  || { tail -n 20 "$out/make_ab_state.log" >&2; exit 1; }
grep -E '^\[ab(-state)?\]' "$out/make_ab_state.log"

log "4/6 šablony variant"
bash scripts/perf/ab.sh template P "$P_ALEMBIC"
bash scripts/perf/ab.sh template B "$B_ALEMBIC"
bash scripts/perf/ab.sh template H head
[ -z "$O_COMMIT" ] || bash scripts/perf/ab.sh template O head
bash scripts/perf/ab.sh template N head

if [ "${PERF_DETERMINISM:-0}" = 1 ]; then
  # 8A-2B-11BP: místo měření důkaz determinismu čítačů (normální × zpomalená rychlost) — scripts/perf/determinism.sh.
  log "5/5 determinismus čítačů (${PERF_DETERMINISM_ROUNDS:-5} kol normálně + ${PERF_DETERMINISM_ROUNDS:-5} zpomaleně na variantu)"
  bash scripts/perf/determinism.sh "${PERF_DETERMINISM_ROUNDS:-5}"
  exit $?
fi

log "5/6 kolo 0 (P, B) + $rounds párových kol (${O_COMMIT:+O, }H, N; hot path worst + shared), pořadí se střídá"
rm -f "$out"/abc-*.json "$out"/poll-*.json "$out"/dispatcher-scale-*.json
# 8A-2B-11B: gate se "scenario_counters" měří u varianty N navíc scénář hot path se zapnutými zákonnými náležitostmi.
if grep -q '"scenario_counters"' "backend/perf/gates/$PERF_TICKET.json" 2>/dev/null; then export PERF_COMPLIANCE=1; fi
bash scripts/perf/ab_paired.sh "$rounds" | tee "$out/ab_paired.log"

log "6/6 souhrn a gate (kritéria: backend/perf/gates/$PERF_TICKET.json — musí existovat PŘED měřením)"
[ -f "backend/perf/gates/$PERF_TICKET.json" ] || { echo "[perf] chybí backend/perf/gates/$PERF_TICKET.json" >&2; exit 2; }
set +e
bash scripts/perf/ab.sh run N python -m perf.gate_summary --gate "/app/perf/gates/$PERF_TICKET.json"; code=$?
set -e
if [ "${PERF_RERUN:-0}" = 1 ] && grep -q '"time_rule": "both_runs"' "backend/perf/gates/$PERF_TICKET.json"; then
  log "verdikt ze dvou běhů (perf.two_run_verdict)"
  set +e
  bash scripts/perf/ab.sh run N python -m perf.two_run_verdict --gate "/app/perf/gates/$PERF_TICKET.json" --first "/app/perf/results/$PERF_TICKET" --second "/app/perf/results/$PERF_TICKET/rerun"; code=$?
  set -e
fi
exit $code
