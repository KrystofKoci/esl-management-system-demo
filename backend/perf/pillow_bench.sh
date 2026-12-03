#!/usr/bin/env bash
# Ticket Pillow 13: párový benchmark renderu golden sady, A = image s Pillow 10.4.0, B = image s Pillow 13.0.0.
#   bash backend/perf/pillow_bench.sh [rounds=10]
# Obě varianty spouštějí STEJNÝ kód (backend tohoto stromu připojený na /app), liší se jen image (venv s Pillow).
# Kola střídavě (sudé A->B, liché B->A), po jednom kontejneru, bez sítě, nic souběžně. Výsledky:
# backend/perf/results/pillow-upgrade/bench/round<NN>_<A|B>.json + SUMMARY.json (perf.pillow_bench summary).
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/../.."
REPO="$(pwd -W 2>/dev/null || pwd)"
ROUNDS="${1:-10}"
A_IMAGE="${PILLOW_BENCH_A:-esl-scale-backend:local}"
B_IMAGE="${PILLOW_BENCH_B:-esl-pillow13-bench:local}"
OUT=perf/results/pillow-upgrade/bench
mkdir -p "backend/$OUT"
run() {  # <variant> <image> <round>
  docker run --rm --network none -e PYTHONPATH=/app --env-file "${PILLOW_BENCH_ENV:?PILLOW_BENCH_ENV=cesta k backend/.env}" \
    -v "$REPO/backend:/app" -w /app "$2" python -m perf.pillow_bench round "$OUT/round$(printf %02d "$3")_$1.json" > /dev/null
}
for v in A B; do img=A_IMAGE; [ "$v" = B ] && img=B_IMAGE
  echo "[bench] $v = ${!img}: $(docker run --rm --network none --entrypoint python "${!img}" -c 'import PIL;print(PIL.__version__)')"
done
for ((i = 0; i < ROUNDS; i++)); do
  if ((i % 2 == 0)); then run A "$A_IMAGE" "$i"; run B "$B_IMAGE" "$i"; else run B "$B_IMAGE" "$i"; run A "$A_IMAGE" "$i"; fi
  echo "[bench] kolo $i hotovo $(date -u +%T)"
done
docker run --rm --network none -e PYTHONPATH=/app --env-file "$PILLOW_BENCH_ENV" -v "$REPO/backend:/app" -w /app "$B_IMAGE" \
  python -m perf.pillow_bench summary "$OUT" "${PILLOW_BENCH_MAX_PCT:-5}"
