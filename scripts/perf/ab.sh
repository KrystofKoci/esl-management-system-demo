#!/usr/bin/env bash
# 8A-2B-8: A/B měření variant kódu nad STEJNÝMI daty v izolovaném stacku esl-bench (dev / test / prod se nedotýká).
#
#   ab.sh template <P|B|H|N> <alembic-revize> # šablona varianty = společná datová šablona + migrace kódem varianty
#   ab.sh restore  <P|B|H|N>                  # esl_bench <- šablona varianty + snímek Redis simulátoru
#   ab.sh run      <P|B|H|N> <příkaz...>      # příkaz v bench-runneru s kódem varianty
#   ab.sh state    P [parametry seedu]        # datová šablona + snímek Redis od nuly (perf.make_ab_state)
#
# Varianty (adresář backendu): P = AB_CODE_P, B = AB_CODE_B, H = AB_CODE_H (kód PŘED změnou = předchozí HEAD,
# 8A-2B-10: párová kola H vs N), O = AB_CODE_O (volitelná starší reference, 8A-2B-9B: kód před 8A-2B-10),
# N = tento strom. Harness (backend/perf) se připojuje
# z TOHOTO stromu pro všechny varianty; výsledky jdou do AB_RESULTS (výchozí backend/perf/results).
# AB_STATE = adresář se snímkem Redis simulátoru (redis_snapshot.json.*), AB_DATA_TEMPLATE = společná datová šablona.
set -euo pipefail
action="$1"; variant="$2"; shift 2
export MSYS_NO_PATHCONV=1
REPO="$(cd "$(dirname "$0")/../.." && { pwd -W 2>/dev/null || pwd; })"
case "$variant" in
  P) CODE="${AB_CODE_P:?AB_CODE_P}" ;; B) CODE="${AB_CODE_B:?AB_CODE_B}" ;; H) CODE="${AB_CODE_H:?AB_CODE_H}" ;;
  O) CODE="${AB_CODE_O:?AB_CODE_O}" ;;
  N) CODE="$REPO/backend" ;;
  *) echo "varianta P|B|O|H|N" >&2; exit 2 ;;
esac
RESULTS="${AB_RESULTS:-$REPO/backend/perf/results}"
STATE="${AB_STATE:?AB_STATE}"
TEMPLATE="esl_bench_ab_$(echo "$variant" | tr 'PBOHN' 'pbohn')"
cd "$REPO"
DC="docker compose -p esl-bench -f docker-compose.bench.yml"
runner() {
  $DC run --rm -T -e BENCH_RESULTS_DIR=/results -e BENCH_STATE_DIR=/state -e BENCH_VARIANT="$variant" "$@"
}
mounts=(-v "$CODE:/app" -v "$REPO/backend/perf:/app/perf:ro" -v "$RESULTS:/results" -v "$STATE:/state")
psqlc() { $DC exec -T db-bench psql -U esl_bench -d postgres -v ON_ERROR_STOP=1 -q "$@"; }
case "$action" in
  template)
    psqlc -c "DROP DATABASE IF EXISTS $TEMPLATE WITH (FORCE)" -c "CREATE DATABASE $TEMPLATE TEMPLATE ${AB_DATA_TEMPLATE:-esl_bench_tpl_bc}"
    runner -e DATABASE_URL="postgresql+psycopg2://esl_bench:bench-only-not-a-secret@db-bench:5432/$TEMPLATE" "${mounts[@]}" \
      bench-runner alembic upgrade "$1" 2>&1 | grep -E "Running upgrade|rror" || true
    psqlc -At -c "SELECT '$TEMPLATE @ ' || version_num FROM $TEMPLATE.public.alembic_version" 2>/dev/null || \
      $DC exec -T db-bench psql -U esl_bench -d "$TEMPLATE" -At -c "SELECT '$TEMPLATE @ ' || version_num FROM alembic_version"
    ;;
  restore)
    psqlc -c "DROP DATABASE IF EXISTS esl_bench WITH (FORCE)" -c "CREATE DATABASE esl_bench TEMPLATE $TEMPLATE"
    runner "${mounts[@]}" bench-runner python -m perf.hotpath_ab --redis restore >/dev/null 2>&1
    echo "[ab] esl_bench <- $TEMPLATE + snímek Redis"
    ;;
  run) runner "${mounts[@]}" bench-runner "$@" ;;
  state)
    # 8A-2B-8P: společná datová šablona + snímek Redis od nuly (deterministicky, perf.make_ab_state). Vzniká na
    # schématu varianty P, šablony ostatních variant z ní dělá `template` migrací.
    [ "$variant" = P ] || { echo "state jen pro variantu P" >&2; exit 2; }
    DATA="${AB_DATA_TEMPLATE:-esl_bench_tpl_bc}"
    mkdir -p "$STATE"
    psqlc -c "DROP DATABASE IF EXISTS esl_bench WITH (FORCE)" -c "CREATE DATABASE esl_bench"
    runner "${mounts[@]}" bench-runner alembic upgrade head >/dev/null 2>&1 || { echo "[ab] migrace esl_bench selhala" >&2; exit 1; }
    $DC exec -T db-bench psql -U esl_bench -d esl_bench -v ON_ERROR_STOP=1 -q -c "CREATE EXTENSION IF NOT EXISTS pg_stat_statements"
    runner "${mounts[@]}" bench-runner python -m perf.make_ab_state "$@"
    psqlc -c "DROP DATABASE IF EXISTS $DATA WITH (FORCE)" -c "CREATE DATABASE $DATA TEMPLATE esl_bench"
    echo "[ab] $DATA <- perf.make_ab_state + snímek Redis ($STATE)"
    ;;
  *) echo "akce template|restore|run|state" >&2; exit 2 ;;
esac
