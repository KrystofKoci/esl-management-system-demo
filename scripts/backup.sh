#!/usr/bin/env bash
# 8A-2B-12B: záloha PostgreSQL — pg_dump (custom formát -Fc) + SHA-256 + otisk obsahu, výstup do backups/.
#   bash scripts/backup.sh                                   # DEV (docker-compose.yml v kořeni repa)
#   COMPOSE_ARGS="-p <projekt> -f docker-compose.prod.yml --env-file .env.production" bash scripts/backup.sh
#
# Vzniknou tři soubory: <název>.dump, <název>.dump.sha256 a <název>.manifest.json. Manifest (scripts/backup_manifest.sql)
# se počítá ve STEJNÉM snapshotu, ze kterého vzniká dump — obnovená databáze mu proto musí odpovídat přesně
# (scripts/restore_drill.sh). Přihlašovací údaje se čtou uvnitř db kontejneru; skript žádné heslo nezná ani nevypisuje.
# Jen čte: v databázi nic nemění. Poslední řádek výstupu = cesta k dumpu.
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
# shellcheck disable=SC2086
COMPOSE="docker compose ${COMPOSE_ARGS:-}"
BACKUP_DIR="${BACKUP_DIR:-backups}"
NAME="${BACKUP_NAME:-esl_$(date -u +%Y%m%dT%H%M%SZ)}"
mkdir -p "$BACKUP_DIR"

$COMPOSE cp scripts/backup_manifest.sql "db:/tmp/backup_manifest.sql" >/dev/null
# Jedna psql relace drží transakci REPEATABLE READ: z jejího snapshotu čte manifest i pg_dump (--snapshot).
SESSION="$BACKUP_DIR/.$NAME.session.sql"
cat > "$SESSION" <<SQL
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT pg_export_snapshot() AS snap \\gset
\\setenv ESL_SNAPSHOT :snap
\\o /tmp/$NAME.manifest.json
\\i /tmp/backup_manifest.sql
\\o
\\! pg_dump -U "\$POSTGRES_USER" -d "\$POSTGRES_DB" -Fc --snapshot="\$ESL_SNAPSHOT" -f /tmp/$NAME.dump
COMMIT;
SQL
$COMPOSE cp "$SESSION" "db:/tmp/backup_session.sql" >/dev/null
rm -f "$SESSION"
$COMPOSE exec -T db sh -c 'psql -v ON_ERROR_STOP=1 -q -At -U "$POSTGRES_USER" -d "$POSTGRES_DB" -f /tmp/backup_session.sql'
$COMPOSE exec -T db sh -c "test -s /tmp/$NAME.dump && test -s /tmp/$NAME.manifest.json" || { echo "[backup] dump nebo manifest nevznikl" >&2; exit 1; }
REMOTE_SHA="$($COMPOSE exec -T db sh -c "sha256sum /tmp/$NAME.dump | cut -d' ' -f1" | tr -d '\r')"
$COMPOSE cp "db:/tmp/$NAME.dump" "$BACKUP_DIR/$NAME.dump" >/dev/null
$COMPOSE cp "db:/tmp/$NAME.manifest.json" "$BACKUP_DIR/$NAME.manifest.json" >/dev/null
$COMPOSE exec -T db rm -f "/tmp/$NAME.dump" "/tmp/$NAME.manifest.json" /tmp/backup_manifest.sql /tmp/backup_session.sql
LOCAL_SHA="$(sha256sum "$BACKUP_DIR/$NAME.dump" | cut -d' ' -f1)"
[ "$REMOTE_SHA" = "$LOCAL_SHA" ] || { echo "[backup] SHA-256 po zkopírování nesouhlasí" >&2; exit 1; }
echo "$LOCAL_SHA  $NAME.dump" > "$BACKUP_DIR/$NAME.dump.sha256"
echo "[backup] OK: $(wc -c < "$BACKUP_DIR/$NAME.dump") B, sha256 $LOCAL_SHA"
echo "$BACKUP_DIR/$NAME.dump"
