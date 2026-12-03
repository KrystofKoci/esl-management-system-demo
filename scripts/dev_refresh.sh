#!/usr/bin/env bash
# 8A-2B-10: bezpečný refresh DEV služeb po změně kódu.
#   bash scripts/dev_refresh.sh [služby...]        # výchozí: backend celery_worker celery_beat
#
# Postup (pořadí je závazné):
#   1) IMPORT CHECK: `python -c "import app.main, app.worker"` v běžícím backend kontejneru (kód je bind-mount).
#      Selže-li import, NIC se nerestartuje — rozbitý kód by shodil API i worker najednou.
#   2) Alembic: DEV DB musí být na head kódu (jinak skript skončí; migraci spouští člověk / ticket vědomě).
#   3) restart JEN vyjmenovaných služeb (db, redis ani volumes se nedotýká) a čekání na /api/health.
# Dotýká se výhradně DEV stacku (docker-compose.yml v kořeni repa). Nikdy `down`, nikdy volumes.
set -euo pipefail
cd "$(dirname "$0")/.."
services=("$@")
[ "${#services[@]}" -gt 0 ] || services=(backend celery_worker celery_beat)
for service in "${services[@]}"; do
  case "$service" in backend|celery_worker|celery_beat) ;; *) echo "[refresh] nepovolená služba: $service" >&2; exit 2 ;; esac
done

echo "[refresh] 1/3 import check"
docker compose exec -T backend python -c "import app.main, app.worker; print('import ok')"

echo "[refresh] 2/3 alembic (DEV DB musí být na head)"
current="$(docker compose exec -T backend alembic current 2>/dev/null | tail -1 | tr -d '\r')"
case "$current" in *"(head)"*) echo "[refresh] $current" ;; *) echo "[refresh] DEV DB není na head: $current" >&2; exit 1 ;; esac

echo "[refresh] 3/3 restart: ${services[*]}"
docker compose restart "${services[@]}"
for attempt in $(seq 1 30); do
  if docker compose exec -T backend python -c "import urllib.request; urllib.request.urlopen('http://localhost:8000/api/health', timeout=3)" >/dev/null 2>&1; then
    echo "[refresh] backend /api/health OK"; docker compose ps --format '{{.Service}} {{.State}}'; exit 0
  fi
  sleep 2
done
echo "[refresh] backend /api/health neodpovídá" >&2; exit 1
