#!/usr/bin/env bash
# 8A-2B-12B: IZOLOVANÝ PRODUKČNÍ STACK lokálně — sestaví produkční image, spustí docker-compose.prod.yml jako vlastní
# projekt (vlastní síť a volumes, žádná veřejná doména, TLS jen z lokální CA Caddy), pustí smoke přes reverse proxy
# a stack i JEHO volumes zase smaže.
#   bash scripts/prod_stack_smoke.sh           # KEEP_STACK=1 nechá stack běžet pro ruční prohlídku
#
# Bezpečnost: projekt se jmenuje pevně `esl-prodtest`; `down -v` se pouští VÝHRADNĚ na něj (nikdy na DEV ani produkci).
# Tajemství jsou náhodná, jen pro tento běh, v souboru .env.prodtest (gitignore), který se po běhu smaže.
# Zálohovací služba se nespouští (potřebuje šifrovací klíče age; obnovu ověřuje scripts/restore_drill.sh).
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
PROJECT="esl-prodtest"
ENV_FILE=".env.prodtest"
OUT="security-artifacts/prodtest"; mkdir -p "$OUT"
DC="docker compose -p $PROJECT -f docker-compose.prod.yml --env-file $ENV_FILE"
SERVICES="proxy frontend backend celery_worker celery_worker_dispatch celery_worker_hardware celery_worker_hardware_serial celery_worker_polling celery_worker_updates celery_beat"
say() { echo "[prodtest] $*"; }
rand() { openssl rand -hex "${1:-32}"; }

teardown() {
  code=$?
  if [ "${KEEP_STACK:-0}" = 1 ]; then say "KEEP_STACK=1 — stack $PROJECT běží dál (smazání: $DC down -v)"; exit $code; fi
  say "úklid: zastavení stacku $PROJECT a smazání JEHO volumes"
  $DC down -v --remove-orphans >/dev/null 2>&1 || true
  rm -f "$ENV_FILE" "$OUT/root.crt"
  exit $code
}
trap teardown EXIT

ADMIN_PASSWORD="Smoke-$(rand 12)"
cat > "$ENV_FILE" <<ENV
ESL_IMAGE_TAG=prodtest-$(git rev-parse --short HEAD)
ESL_IMAGE_PREFIX=local/
ESL_SITE_ADDRESS=proxy
ESL_TLS=internal
ESL_HTTP_PORT=127.0.0.1:18080
ESL_HTTPS_PORT=127.0.0.1:18443
ESL_NETWORK_SUBNET=172.30.59.0/24
ESL_PROXY_IP=172.30.59.10
ESL_NETWORK_IP_RANGE=172.30.59.128/25
POSTGRES_USER=esl_owner
POSTGRES_PASSWORD=$(rand)
POSTGRES_DB=esl_management
ESL_DB_APP_USER=esl_runtime
ESL_DB_APP_PASSWORD=$(rand)
REDIS_PASSWORD=$(rand)
JWT_SECRET_KEY=$(rand)
INTEGRATION_ENCRYPTION_KEY=$(openssl rand -base64 32)
DEFAULT_TENANT_SLUG=prodtest
ENV

say "1/6 build produkčních image (backend, frontend)"
$DC build backend frontend > "$OUT/build.log" 2>&1 || { tail -n 20 "$OUT/build.log"; exit 1; }
say "2/6 databáze, Redis, migrace"
$DC up -d --wait db redis > "$OUT/up.log" 2>&1
$DC run --rm migrate >> "$OUT/up.log" 2>&1 || { tail -n 20 "$OUT/up.log"; exit 1; }
say "3/6 aplikace (start s produkční kontrolou konfigurace)"
$DC up -d --wait $SERVICES >> "$OUT/up.log" 2>&1 || { $DC ps; $DC logs --tail 30 backend; exit 1; }
say "4/6 bootstrap seed (tenant, role, správce)"
$DC exec -T -e ESL_SEED_ALLOW_PRODUCTION=true -e ESL_SEED_ADMIN_EMAIL=admin@prodtest.example -e "ESL_SEED_ADMIN_PASSWORD=$ADMIN_PASSWORD" \
  backend python -m app.seed > "$OUT/seed.log" 2>&1 || { tail -n 20 "$OUT/seed.log"; exit 1; }
say "5/6 kontroly kontejnerů (uživatel, vývojové závislosti, healthcheck, restart, logy)"
{
  for service in backend celery_worker celery_beat frontend; do
    echo "$service uid=$($DC exec -T "$service" id -u | tr -d '\r') user=$($DC exec -T "$service" id -un 2>/dev/null | tr -d '\r')"
  done
  echo "backend dev deps: $($DC exec -T backend python -c "import importlib.util as u; print([m for m in ('pytest','pip_audit','bandit') if u.find_spec(m)])" | tr -d '\r')"
  echo "backend removed deps: $($DC exec -T backend python -c "import importlib.util as u; print([m for m in ('jose','ecdsa') if u.find_spec(m)])" | tr -d '\r')"
  docker ps --filter "label=com.docker.compose.project=$PROJECT" --format '{{.Names}} {{.Status}}'
  for id in $(docker ps -q --filter "label=com.docker.compose.project=$PROJECT"); do
    docker inspect --format '{{.Name}} restart={{.HostConfig.RestartPolicy.Name}} log={{.HostConfig.LogConfig.Type}}/{{index .HostConfig.LogConfig.Config "max-size"}} no-new-privileges={{.HostConfig.SecurityOpt}} health={{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' "$id"
  done
} > "$OUT/containers.txt" 2>&1
cat "$OUT/containers.txt"
say "6/6 smoke přes Caddy (TLS z lokální CA)"
$DC exec -T proxy cat /data/caddy/pki/authorities/local/root.crt > "$OUT/root.crt"
set +e
$DC run --rm --no-deps -T -v "$(pwd -W 2>/dev/null || pwd)/scripts/prod_stack_smoke.py:/smoke/smoke.py:ro" \
  -v "$(pwd -W 2>/dev/null || pwd)/$OUT/root.crt:/smoke/root.crt:ro" \
  -e SMOKE_TENANT=prodtest -e SMOKE_EMAIL=admin@prodtest.example -e "SMOKE_PASSWORD=$ADMIN_PASSWORD" \
  backend python /smoke/smoke.py > "$OUT/smoke.json" 2> "$OUT/smoke.err"
code=$?
set -e
cat "$OUT/smoke.json"
[ $code = 0 ] && say "VÝSLEDEK: PASS" || { tail -n 15 "$OUT/smoke.err"; say "VÝSLEDEK: FAIL"; }
exit $code
