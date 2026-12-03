#!/usr/bin/env bash
# DEPLOY-2: obnova zálohy do NOVÉ dočasné DB + ověření. Původní DB se nikdy nepřepisuje.
#
#   deploy/scripts/restore-check.sh backups/esl_<stamp>.dump            # obnoví, ověří, dočasnou DB smaže
#   KEEP_DB=1 deploy/scripts/restore-check.sh backups/esl_<stamp>.dump  # dočasnou DB ponechá (např. pro ruční obnovu)
#   (production: COMPOSE_ARGS="-f docker-compose.prod.yml --env-file .env.production")
#
# Ověří: pg_restore bez chyby, alembic_version obnovené DB == alembic head v kódu
# (z image backendu) a vypíše kontrolní počty řádků obnovené DB vs. živé DB.
set -euo pipefail
export MSYS_NO_PATHCONV=1

DUMP="${1:?použití: restore-check.sh <soubor.dump>}"
cd "$(dirname "$0")/../.."
# shellcheck disable=SC2086
COMPOSE="docker compose ${COMPOSE_ARGS:-}"
STAMP="$(date -u +%Y%m%d%H%M%S)"
RESTORE_DB="esl_restore_check_${STAMP}"
TMP="/tmp/restore_${STAMP}.dump"
TABLES="tenants users stores products esl_devices esl_update_jobs esl_update_job_items audit_logs system_events promotion_campaigns"

psql_db() {  # $1 = databáze, $2 = SQL
  $COMPOSE exec -T db sh -c "psql -U \"\$POSTGRES_USER\" -d '$1' -v ON_ERROR_STOP=1 -At -c \"$2\""
}

cleanup() {
  $COMPOSE exec -T db rm -f "$TMP" >/dev/null 2>&1 || true
  if [ "${KEEP_DB:-0}" != "1" ]; then
    $COMPOSE exec -T db sh -c "dropdb -U \"\$POSTGRES_USER\" --if-exists '$RESTORE_DB'" || true
    echo "dočasná DB $RESTORE_DB odstraněna"
  else
    echo "dočasná DB $RESTORE_DB PONECHÁNA (KEEP_DB=1)"
  fi
}
trap cleanup EXIT

LIVE_DB=$($COMPOSE exec -T db sh -c 'printf %s "$POSTGRES_DB"')
[ "$RESTORE_DB" != "$LIVE_DB" ] || { echo "odmítnuto: cílová DB == živá DB"; exit 1; }

$COMPOSE cp "$DUMP" "db:$TMP"
$COMPOSE exec -T db sh -c "createdb -U \"\$POSTGRES_USER\" '$RESTORE_DB'"
$COMPOSE exec -T db sh -c "pg_restore -U \"\$POSTGRES_USER\" -d '$RESTORE_DB' --no-owner --no-privileges --exit-on-error '$TMP'"
echo "pg_restore OK -> $RESTORE_DB"

RESTORED_REV=$(psql_db "$RESTORE_DB" "SELECT string_agg(version_num, ',' ORDER BY version_num) FROM alembic_version")
CODE_HEAD=$($COMPOSE exec -T backend alembic heads 2>/dev/null | awk '{print $1}' | sort | paste -sd, -) \
  || CODE_HEAD=""
echo "alembic: obnovená DB=${RESTORED_REV}  kód head=${CODE_HEAD:-<nezjištěno>}"
if [ -n "$CODE_HEAD" ] && [ "$RESTORED_REV" != "$CODE_HEAD" ]; then
  echo "VAROVÁNÍ: revize obnovené DB neodpovídá head v kódu (starší záloha? před nasazením spusť migrate job)"
  STATUS=2
else
  STATUS=0
fi

printf "%-24s %12s %12s\n" "tabulka" "obnovená" "živá"
for t in $TABLES; do
  r=$(psql_db "$RESTORE_DB" "SELECT count(*) FROM $t" 2>/dev/null || echo "-")
  l=$(psql_db "$LIVE_DB" "SELECT count(*) FROM $t" 2>/dev/null || echo "-")
  printf "%-24s %12s %12s\n" "$t" "$r" "$l"
done
exit $STATUS
