#!/usr/bin/env bash
# 8A-2B-12B: OVĚŘENÁ OBNOVA — obnoví zálohu do izolované scratch databáze a ověří ji (master §42: záloha bez testu
# obnovy není ověřená).
#   bash scripts/restore_drill.sh [backups/<název>.dump]        # bez argumentu = nejnovější záloha v backups/
#   COMPOSE_ARGS="-p <projekt> -f ..." bash scripts/restore_drill.sh
#
# Kroky: (1) SHA-256 souboru proti .sha256, (2) pg_restore do NOVÉ databáze esl_restore_drill_<čas> (měří se doba),
# (3) verze Alembic = hlava kódu, (4) otisk obsahu (scripts/backup_manifest.sql: počty řádků, otisky zařízení, cenové
# historie a účtů) = manifest pořízený při záloze, (5) invarianty = 0, (6) scratch databáze se smaže.
# Do provozní databáze NEZAPISUJE nic — čte z ní jen jméno a hlavu migrací z kontejneru backendu.
# Výstup: JSON s výsledky; návratový kód 0 = PASS, 1 = FAIL.
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
# shellcheck disable=SC2086
COMPOSE="docker compose ${COMPOSE_ARGS:-}"
BACKUP_DIR="${BACKUP_DIR:-backups}"
DUMP="${1:-$(ls -1t "$BACKUP_DIR"/*.dump 2>/dev/null | head -1)}"
[ -n "$DUMP" ] && [ -f "$DUMP" ] || { echo "[drill] záloha nenalezena (spusťte scripts/backup.sh)" >&2; exit 1; }
MANIFEST="${DUMP%.dump}.manifest.json"
[ -f "$MANIFEST" ] || { echo "[drill] k záloze chybí manifest $MANIFEST (záloha musí vzniknout přes scripts/backup.sh)" >&2; exit 1; }
SCRATCH="esl_restore_drill_$(date -u +%Y%m%d%H%M%S)"
BASE="$(basename "$DUMP")"
psqlc() { $COMPOSE exec -T db sh -c "psql -v ON_ERROR_STOP=1 -q -At -U \"\$POSTGRES_USER\" -d \"$1\" -c \"$2\""; }
cleanup() {
  $COMPOSE exec -T db sh -c "psql -q -U \"\$POSTGRES_USER\" -d postgres -c 'DROP DATABASE IF EXISTS $SCRATCH WITH (FORCE)'; rm -f /tmp/$BASE /tmp/backup_manifest.sql" >/dev/null 2>&1 || true
}
trap cleanup EXIT

sha_ok=true
if [ -f "$DUMP.sha256" ]; then
  [ "$(cut -d' ' -f1 "$DUMP.sha256")" = "$(sha256sum "$DUMP" | cut -d' ' -f1)" ] || sha_ok=false
fi
size=$(wc -c < "$DUMP")
$COMPOSE cp "$DUMP" "db:/tmp/$BASE" >/dev/null
$COMPOSE cp scripts/backup_manifest.sql "db:/tmp/backup_manifest.sql" >/dev/null
psqlc postgres "CREATE DATABASE $SCRATCH"
started=$(date +%s.%N)
$COMPOSE exec -T db sh -c "pg_restore -U \"\$POSTGRES_USER\" -d $SCRATCH --no-owner --exit-on-error /tmp/$BASE"
finished=$(date +%s.%N)
restored="$($COMPOSE exec -T db sh -c "psql -v ON_ERROR_STOP=1 -q -At -U \"\$POSTGRES_USER\" -d $SCRATCH -f /tmp/backup_manifest.sql" | tr -d '\r')"
head="$($COMPOSE exec -T backend alembic heads 2>/dev/null | tail -1 | tr -d '\r' | cut -d' ' -f1)"
db_size="$(psqlc postgres "SELECT pg_database_size('$SCRATCH')" | tr -d '\r')"

node -e '
const fs = require("fs");
const [manifestPath, restoredText, head, started, finished, size, dbSize, shaOk, dump] = process.argv.slice(1);
const expected = JSON.parse(fs.readFileSync(manifestPath, "utf8"));
const restored = JSON.parse(restoredText);
const differences = [];
for (const group of ["rows", "fingerprints"]) {
  for (const key of new Set([...Object.keys(expected[group] || {}), ...Object.keys(restored[group] || {})])) {
    if (String(expected[group][key]) !== String(restored[group][key])) {
      differences.push(`${group}.${key}: záloha ${expected[group][key]} != obnova ${restored[group][key]}`);
    }
  }
}
const invariants = Object.entries(restored.invariants || {}).filter(([, value]) => Number(value) !== 0).map(([key, value]) => `${key}=${value}`);
const checks = {
  sha256: shaOk === "true",
  alembic_matches_backup: expected.alembic === restored.alembic,
  alembic_is_code_head: restored.alembic === head,
  rows_and_fingerprints_match: differences.length === 0,
  invariants_zero: invariants.length === 0,
};
const result = {
  backup: dump, backup_bytes: Number(size), restored_database_bytes: Number(dbSize),
  restore_seconds: Math.round((Number(finished) - Number(started)) * 10) / 10,
  alembic: restored.alembic, code_head: head, rows: restored.rows, fingerprints: restored.fingerprints,
  checks, differences, invariant_violations: invariants,
  verdict: Object.values(checks).every(Boolean) ? "PASS" : "FAIL",
};
console.log(JSON.stringify(result, null, 2));
process.exit(result.verdict === "PASS" ? 0 : 1);
' "$MANIFEST" "$restored" "$head" "$started" "$finished" "$size" "$db_size" "$sha_ok" "$DUMP"
