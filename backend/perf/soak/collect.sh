#!/usr/bin/env bash
# Vnější sběr pro paměťový soak stacku esl-scale (soak A 2026-10-24, polling hygiena): jen čtení — docker stats,
# /proc + cgroup polling workeru (docker exec), pg_stat_* a Redis, jednou za SOAK_INTERVAL_S.
#   bash backend/perf/soak/collect.sh <výstup> <konec_soaku_epocha> <adresář_výsledků_harnessu>
# Sběr běží, dokud existuje <výstup>/.collect (spouštějící skript ho založí a po konci harnessu smaže), nebo do
# SOAK_MAX_SAMPLES vzorků. Každý soubor se PŘIPISUJE (>>): soak A přišel o minutové DB řady, protože awk `print > f`
# soubor při každém volání přepsal. Kontrola: po 3. úplném vzorku (polling worker, DB i Redis odpověděly) musí mít každý
# výstupní soubor >= 3 řádky (data, bez hlavičky); jinak sběr skončí kódem 3 a založí COLLECT_FAILED. Nepřijdou-li
# 3 úplné vzorky do SOAK_STARTUP_GRACE_S, také konec kódem 3. pg_stat_statements se vynuluje, jakmile harness zapíše
# started_epoch.txt (stack po fresh), pak snímek top 30 po 15 vzorcích a jeden konečný 45 s před koncem soaku.
set -u; export MSYS_NO_PATHCONV=1
EX="${1:?výstup}"; UNTIL="${2:?konec soaku (epocha)}"; HR="${3:?adresář výsledků harnessu}"; BIN="$(cd "$(dirname "$0")" && pwd)"
PREFIX="${SOAK_PREFIX:-esl-scale}"; INTERVAL="${SOAK_INTERVAL_S:-60}"; MAX="${SOAK_MAX_SAMPLES:-0}"; GRACE="${SOAK_STARTUP_GRACE_S:-900}"
PW="${SOAK_REDIS_PASSWORD:-bench-only-not-a-secret}"; DB="$PREFIX-db-bench-1"; RD="$PREFIX-redis-bench-1"; WK="$PREFIX-celery_worker_polling-1"
mkdir -p "$EX"
log() { echo "$(date -u +%FT%TZ) $*" >> "$EX/collector.log"; }
fail() { log "CHYBA: $*"; echo "$*" > "$EX/COLLECT_FAILED"; echo "[soak-collect] CHYBA: $*" >&2; exit 3; }
[ -f "$EX/worker-proc.csv" ] || echo "t,vmrss_kib,rssanon_kib,rssfile_kib,vmhwm_kib,threads,cg_anon_b,cg_file_b,cg_current_b,cg_cpu_usage_usec" > "$EX/worker-proc.csv"
[ -f "$EX/docker-stats.csv" ] || echo "t|name|cpu_pct|mem_usage|mem_pct|net_io|block_io|pids" > "$EX/docker-stats.csv"
[ -f "$EX/redis.csv" ] || echo "t,used_memory,used_memory_rss,db0_dbsize,$(grep -o '"[^"]*"' "$BIN/redis.cmd" | tr -d '"' | sed 's/\x06\x16/_p/' | sed 's/^/llen_/' | paste -sd,),unacked_hlen,unacked_index_zcard,db1_dbsize,celery_task_meta_keys,kombu_binding_keys" > "$EX/redis.csv"
psql_f() { docker exec -i "$DB" psql -At -F'|' -U esl_bench -d esl_bench < "$1" 2>>"$EX/collector.log"; }
# Řádky s tagem do souborů podle tagu — VŽDY připsat (>>), nikdy přepsat.
split_pg() { awk -F'|' -v d="$EX" '{ f = ($1=="A")?"pg-activity":($1=="K")?"pg-locks":($1=="T")?"pg-tables":($1=="W")?"pg-wal":($1=="B")?"pg-bgwriter":($1=="X")?"pg-xid":($1=="D")?"pg-dbsize":($1=="S")?"pgss":"pg-other"; print >> (d "/" f ".psv") }'; }
data_lines() { local n; n=$(wc -l < "$1" 2>/dev/null || echo 0); case "$1" in *.csv) echo $((n - 1)) ;; *) echo "$n" ;; esac; }
check_files() {
  local f n
  for f in worker-proc.csv docker-stats.csv redis.csv pg-activity.psv pg-locks.psv pg-tables.psv pg-wal.psv pg-bgwriter.psv pg-xid.psv \
           ${reset_done:+pg-dbsize.psv pgss.psv}; do
    n=$(data_lines "$EX/$f"); [ "$n" -ge 3 ] || fail "po 3. úplném vzorku má $f jen $n řádků (očekáváno >= 3)"
  done
  log "kontrola po 3. úplném vzorku: všechny výstupní soubory mají >= 3 řádky"
}
reset_done=""; final_done=0; n=0; full=0; checked=0; cmd_logged=0; started=$(date +%s); pgss_n=0
log "start; soak do $(date -u -d "@$UNTIL" +%FT%TZ); prefix $PREFIX, krok ${INTERVAL} s"
while [ -f "$EX/.collect" ]; do
  t=$(date -u +%FT%TZ); n=$((n + 1)); ok_w=0; ok_d=0; ok_r=0
  docker stats --no-stream --format '{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}|{{.MemPerc}}|{{.NetIO}}|{{.BlockIO}}|{{.PIDs}}' 2>>"$EX/collector.log" | grep "^$PREFIX-" | sed "s/^/$t|/" >> "$EX/docker-stats.csv"
  if [ "$cmd_logged" = 0 ] && docker exec "$WK" cat /proc/1/cmdline >/dev/null 2>&1; then
    log "pid 1 polling workeru: $(docker exec "$WK" cat /proc/1/cmdline | tr '\0' ' ')"; cmd_logged=1; fi
  line=$(docker exec "$WK" cat /proc/1/status /sys/fs/cgroup/memory.stat /sys/fs/cgroup/memory.current /sys/fs/cgroup/cpu.stat 2>/dev/null \
    | awk -v t="$t" '/^VmRSS:/{a=$2} /^RssAnon:/{b=$2} /^RssFile:/{c=$2} /^VmHWM:/{h=$2} /^Threads:/{th=$2} /^anon /{an=$2} /^file /{fi=$2}
        /^[0-9]+$/{cu=$1} /^usage_usec /{us=$2} END { if (a != "") print t","a","b","c","h","th","an","fi","cu","us }')
  [ -n "$line" ] && { echo "$line" >> "$EX/worker-proc.csv"; ok_w=1; }
  if docker exec "$DB" pg_isready -q -U esl_bench 2>/dev/null; then
    if [ -z "$reset_done" ] && [ -s "$HR/started_epoch.txt" ]; then
      echo "SELECT pg_stat_statements_reset();" > "$EX/.reset.sql"
      psql_f "$EX/.reset.sql" >/dev/null && { reset_done=1; pgss_n=$n; log "pg_stat_statements_reset"; psql_f "$BIN/dbsize.sql" | sed 's/^D|/D|start|/' | split_pg; }
    fi
    out=$(psql_f "$BIN/minute.sql"); [ -n "$out" ] && { printf '%s\n' "$out" | split_pg; ok_d=1; }
    if [ -n "$reset_done" ] && [ $(( (n - pgss_n) % 15 )) = 0 ]; then psql_f "$BIN/pgss.sql" | split_pg; fi
    if [ "$final_done" = 0 ] && [ "$(date +%s)" -ge $((UNTIL - 45)) ]; then
      psql_f "$BIN/pgss.sql" | sed 's/^S|/S|final|/' | split_pg; psql_f "$BIN/dbsize.sql" | sed 's/^D|/D|end|/' | split_pg; final_done=1; log "konečný snímek DB"; fi
  fi
  if docker exec "$RD" redis-cli --no-auth-warning -a "$PW" ping >/dev/null 2>&1; then
    mem=$(docker exec "$RD" redis-cli --no-auth-warning -a "$PW" INFO memory | tr -d '\r' | awk -F: '$1=="used_memory"{a=$2} $1=="used_memory_rss"{b=$2} END{print a","b}')
    nums=$(docker exec -i "$RD" redis-cli --no-auth-warning -a "$PW" < "$BIN/redis.cmd" | tr -d '\r' | grep -v '^OK$' | paste -sd,)
    meta=$(docker exec "$RD" redis-cli --no-auth-warning -a "$PW" -n 1 --scan --count 1000 --pattern 'celery-task-meta-*' | wc -l)
    bind=$(docker exec "$RD" redis-cli --no-auth-warning -a "$PW" -n 0 --scan --count 1000 --pattern '_kombu.binding.*' | wc -l)
    echo "$t,$mem,$nums,$meta,$bind" >> "$EX/redis.csv"; ok_r=1
  fi
  [ $((ok_w + ok_d + ok_r)) = 3 ] && full=$((full + 1))
  if [ "$checked" = 0 ]; then
    [ "$full" -ge 3 ] && { check_files; checked=1; }
    [ "$checked" = 0 ] && [ $(( $(date +%s) - started )) -ge "$GRACE" ] && fail "do ${GRACE} s od startu jen $full úplných vzorků (worker/DB/Redis)"
  fi
  [ "$MAX" -gt 0 ] && [ "$n" -ge "$MAX" ] && break
  [ "$INTERVAL" -gt 0 ] && sleep $(( INTERVAL - $(date +%s) % INTERVAL ))
done
log "konec ($n vzorků, úplných $full)"
