#!/usr/bin/env bash
# DEPLOY-2: PostgreSQL záloha (pg_dump custom formát -Fc) do ./backups/.
#
#   Production:  COMPOSE_ARGS="-f docker-compose.prod.yml --env-file .env.production" deploy/scripts/backup.sh
#   Dev:         deploy/scripts/backup.sh
#
# Přihlašovací údaje se čtou UVNITŘ db kontejneru ($POSTGRES_USER/$POSTGRES_DB) — skript
# žádné heslo nezná ani nevypisuje. Dump vzniká v kontejneru a kopíruje se přes `docker compose cp`
# (bez binárních dat přes stdout pipe). Výstup: cesta k souboru na posledním řádku.
set -euo pipefail
export MSYS_NO_PATHCONV=1

cd "$(dirname "$0")/../.."
# shellcheck disable=SC2086
COMPOSE="docker compose ${COMPOSE_ARGS:-}"
BACKUP_DIR="${BACKUP_DIR:-backups}"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
NAME="esl_${STAMP}.dump"
TMP="/tmp/${NAME}"

mkdir -p "$BACKUP_DIR"
$COMPOSE exec -T db sh -c "pg_dump -U \"\$POSTGRES_USER\" -d \"\$POSTGRES_DB\" -Fc -f '$TMP'"
$COMPOSE cp "db:$TMP" "$BACKUP_DIR/$NAME"
$COMPOSE exec -T db rm -f "$TMP"

SIZE=$(wc -c < "$BACKUP_DIR/$NAME")
echo "backup OK: ${SIZE} B"
echo "$BACKUP_DIR/$NAME"
