#!/usr/bin/env bash
# 8A-SCALE-1 / 8A-SCALE-1F: zátěžový test jedné velikosti v IZOLOVANÉM stacku esl-scale (docker-compose.scale.yml).
#   bash scripts/perf/scale.sh 100000         # čerstvý stack, data, scénáře S1–S8, souhrn; stack nechá běžet
#   SCALE_STEPS="s4 s5 report" bash scripts/perf/scale.sh 50000   # jen vybrané kroky nad běžícím stackem
#   SCALE_RUN_DIR=run2 SCALE_STEPS="fresh s1 s2 report" bash scripts/perf/scale.sh 100000   # druhý běh (pravidlo dvou běhů)
#   bash scripts/perf/scale.sh down           # zastaví stack a smaže JEN jeho volumes
# Kroky (výchozí pořadí): fresh s1 s2 s4 s5 s3 s7 s8 collect report. S6 (zátěž API) běží uvnitř s2.
#   collect = výřezy logů a statistiky z BĚŽÍCÍHO stacku do adresáře výsledků; report = vyhodnocení souborů proti kritériím
#   (na data stacku nesahá — po druhém běhu se spouští znovu samotný: SCALE_STEPS=report, čte i podadresář run2).
# Výsledky: backend/perf/results/scale-1f/<velikost>[/<SCALE_RUN_DIR>]/ (JSON scénářů, vzorky CSV po 1 s, docker-stats.csv,
# výřezy logů workerů, log čekání na zámky z PostgreSQL, pg_stat_statements.txt, readback-mismatch.jsonl + readback.json,
# SUMMARY.md). Kritéria: backend/perf/gates/scale-1f.json (SCALE_GATE). Výsledky SCALE-1: results/scale-1/.
# Nastavení: SCALE_UPDATES_CONCURRENCY (8), SCALE_HARDWARE_REPLICAS × SCALE_HARDWARE_THREADS (8 × 16), SCALE_CELERY_CONCURRENCY (4).
# 8A-SCALE-2: SCALE_FAULT_AFTER_S (60) = kdy po startu vlny S4/S5 přijde výpadek / kill, SCALE_REDIS_OUTAGE_S (60) = délka
# výpadku Redisu v S4 (od dokončeného stop po start). Krok s9 = vlna změn cen souběžně s plným cyklem pollu.
# 8A-SCALE-2: pojistka paměti HOSTITELE (Windows): jednou za minutu volná fyzická paměť do host-memory.csv; klesne-li pod
# SCALE_MIN_FREE_MB (1536), další krok se už nespustí — rozběhnutý scénář doběhne, zapíše se INTERRUPTED.txt a skript
# skončí kódem 5 (žádný tvrdý pád uprostřed scénáře). SCALE_HOST_MEMORY_GUARD=0 pojistku vypne.
# Nikdy se nedotýká DEV ani stacku esl-bench: všechny příkazy jdou přes `docker compose -f docker-compose.scale.yml`
# (projekt esl-scale) a harness má vlastní fail-closed pojistku (perf/scale_guard.py).
set -uo pipefail
cd "$(dirname "$0")/../.."
export MSYS_NO_PATHCONV=1
export SCALE_RESULTS="${SCALE_RESULTS:-scale-1g}" SCALE_RUN_DIR="${SCALE_RUN_DIR:-}" SCALE_GATE="${SCALE_GATE:-scale-1g}"
DC="docker compose -f docker-compose.scale.yml"
[ "$($DC config --format json 2>/dev/null | grep -o '"name": *"esl-scale"' | head -1)" ] || { echo "[scale] compose projekt není esl-scale" >&2; exit 3; }
log() { echo "[scale] $(date -u +%H:%M:%S) $*"; }
if [ "${1:-}" = down ]; then
  $DC --profile tools down -v --remove-orphans
  exit $?
fi
# 8A-SCALE-1G: nejvýš jedna instance harnessu. Osiřelý běh (rodič zabitý, skript žije dál) by pouštěl své kroky —
# výpadek Redisu, kill -9, další dávky — do stacku nového běhu a výsledky by tiše zkreslil.
lockdir="${TMPDIR:-/tmp}/esl-scale-harness.lock"
if ! mkdir "$lockdir" 2>/dev/null; then
  holder="$(cat "$lockdir/pid" 2>/dev/null)"
  if [ -n "$holder" ] && kill -0 "$holder" 2>/dev/null; then echo "[scale] běží jiná instance harnessu (pid $holder)" >&2; exit 4; fi
  rm -rf "$lockdir"; mkdir "$lockdir" || exit 4
fi
echo $$ > "$lockdir/pid"
trap 'rm -rf "$lockdir"' EXIT
size="${1:?velikost (počet cenovek)}"
# 8A-SCALE-1G: + redismem (paměť simulátoru po prvním doručení), waldump (vzorek WAL okna S2), pollprobe (SQL pollu na
# gateway), periodicexplain (EXPLAIN ANALYZE příkazů periodických úloh), retention (bench).
steps="${SCALE_STEPS:-fresh s1 redismem s2 waldump s4 s5 s3 s9 s7 s8 pollprobe periodicexplain retention collect report}"
fault_after="${SCALE_FAULT_AFTER_S:-60}" outage="${SCALE_REDIS_OUTAGE_S:-60}"
out="backend/perf/results/$SCALE_RESULTS/$size${SCALE_RUN_DIR:+/$SCALE_RUN_DIR}"
mkdir -p "$out/logs"
WORKERS="celery_worker celery_worker_dispatch celery_worker_updates celery_worker_hardware celery_worker_polling"
run() { $DC --profile tools run --rm -T -e SCALE_RUN_DIR="$SCALE_RUN_DIR" runner "$@"; }
scenario() { run python -m perf.scale_run "$@" 2>&1 | grep '^\[scale\]' | cut -c1-600; }
psql() { $DC exec -T db-bench psql -At -U esl_bench -d esl_bench "$@"; }
# 8A-SCALE-2F po běhu 8: úplné logy služeb se ukládají PRŮBĚŽNĚ od startu stacku do logs/raw/<služba>.<kontejner>.log,
# nezávisle na log driveru Dockeru (po aktualizaci Dockeru rotoval: log dispatch v běhu 8 začínal až v S4, S1/S2
# chyběly). Každý kontejner má hlídací smyčku: `docker logs -f` končí zastavením kontejneru (S4 Redis, S5 kill -9 +
# restart: always), smyčka pak naváže od časové značky posledního uloženého řádku (řádky se značkou ≤ ní vyřadí).
# Značka na začátku řádku má pevně 9 desetinných míst (řazení i porovnání jako řetězec). `collect` filtruje výřezy
# z těchto souborů; bez nich (stack spuštěný starším harnessem) z `docker compose logs`.
LOGGED="$WORKERS celery_beat backend db-bench"
raw="$out/logs/raw"
_STAMP='/^[0-9][0-9][0-9][0-9]-/ { sp = index($0, " "); ts = substr($0, 1, sp - 1); sub(/Z$/, "", ts)
  split(ts, part, "."); ts = part[1] "." substr(part[2] "000000000", 1, 9) "Z"
  if (ts <= after) next; print ts substr($0, sp); fflush(); next } { print; fflush() }'
follow_container() {   # $1 služba, $2 ID kontejneru, $3 začátek (prázdné = od startu kontejneru)
  local file="$raw/$1.${2:0:12}.log" since="$3" dpid
  while [ -f "$raw/.follow" ]; do
    docker logs -f --timestamps ${since:+--since "$since"} "$2" > >(awk -v after="$since" "$_STAMP" >> "$file") 2>&1 &
    dpid=$!
    echo "$dpid" > "$raw/.docker.${2:0:12}"
    wait "$dpid"
    [ -s "$file" ] && since="$(tail -1 "$file" | cut -d' ' -f1)"
    sleep 1
  done
}
follow_logs() {   # $1 = začátek (RFC 3339, prázdné = celý log kontejneru od jeho startu)
  mkdir -p "$raw"; touch "$raw/.follow"
  local service cid
  for service in $LOGGED; do
    for cid in $($DC ps -a -q "$service"); do
      echo "${cid:0:12}" >> "$raw/.cids"
      follow_container "$service" "$cid" "$1" &
      echo $! >> "$raw/.pids"
    done
  done
}
stop_follow() {   # $! u `docker logs` v MSYS nemusí být proces, který běží (spuštěný po restartu kontejneru osiřel)
  rm -f "$raw/.follow"
  [ -f "$raw/.pids" ] || return 0
  kill $(cat "$raw/.pids") $(cat "$raw"/.docker.* 2>/dev/null) 2>/dev/null
  local cid
  for cid in $(cat "$raw/.cids" 2>/dev/null); do
    ps -ef | awk -v c="$cid" 'index($0, "logs -f --timestamps") && index($0, c) { print $2 }' | xargs -r kill 2>/dev/null
  done
  rm -f "$raw/.pids" "$raw/.cids" "$raw"/.docker.*
}
service_log() {   # celý log služby bez časových značek; více kontejnerů (repliky) se seřadí podle času
  local files=("$raw/$1".*.log)
  if [ ! -s "${files[0]}" ]; then $DC logs --no-color --no-log-prefix "$1" 2>/dev/null; return; fi
  if [ "${#files[@]}" -gt 1 ]; then sort -s -k1,1 "${files[@]}"; else cat "${files[0]}"; fi | cut -d' ' -f2-
}
redis() { $DC exec -T redis-bench redis-cli --no-auth-warning -a bench-only-not-a-secret "$@"; }

step_fresh() {
  log "čerstvý stack esl-scale (vlastní volumes), data: $size cenovek"
  rm -f "$out/started_epoch.txt"          # sampler stats do nového started_epoch nevzorkuje (viz smyčka níže)
  stop_follow; rm -rf "$raw"
  $DC --profile tools down -v --remove-orphans >/dev/null 2>&1
  $DC build -q backend >/dev/null
  $DC up -d --wait db-bench redis-bench >/dev/null 2>&1 || exit 1
  $DC --profile tools run --rm -T migrate >/dev/null 2>&1 || { echo "[scale] migrace selhala" >&2; exit 1; }
  psql -c "CREATE EXTENSION IF NOT EXISTS pg_stat_statements" >/dev/null
  run python -m perf.scale_seed --devices "$size" 2>&1 | grep '^\[scale-seed\]' | cut -c1-400
  $DC up -d --wait backend $WORKERS celery_beat >/dev/null 2>&1 || exit 1
  follow_logs ""                          # od startu každého kontejneru (log db-bench od jeho startu výše)
  date +%s > "$out/started_epoch.txt"
  echo "t,container,cpu_pct,mem_mib" > "$out/docker-stats.csv"
}
# 8A-SCALE-2F §1: po S1 / S2 / S9 se souhrny prodejen porovnají se skutečností (perf.scale_run sumcheck).
sumcheck() { log "kontrola souhrnů prodejen po $1"; scenario sumcheck --size "$size" --flow "$1"; }
step_s1() { log "S1 první doručení"; scenario s1 --size "$size"; sumcheck s1; }
# Paměťový soak polling workeru (po ADR 8A-SCALE-2F/16): stack po S1 v ustáleném stavu (beat, průběžný polling, workery),
# žádné další scénáře, do SCALE_SOAK_UNTIL_EPOCH (UTC epocha). Paměť a CPU kontejnerů vzorkuje smyčka docker stats níže.
step_soak() {
  local until="${SCALE_SOAK_UNTIL_EPOCH:?SCALE_SOAK_UNTIL_EPOCH}"
  log "soak: ustálený stav po S1 do $(date -u -d "@$until" +%Y-%m-%dT%H:%M:%S) UTC (polling, beat, workery; žádné scénáře)"
  while [ "$(date +%s)" -lt "$until" ]; do
    [ -f "$out/MEMORY_ABORT" ] && { log "soak: pojistka paměti hostitele — konec soaku"; break; }
    sleep 60
  done
  log "soak: konec"
}
step_s2() { log "S2 změna ceny 20 % produktů + S6 zátěž API"; scenario s2 --size "$size" --salt 0 --api; sumcheck s2; }
step_s4() {
  log "S4 výpadek Redisu ${outage} s uprostřed změny cen (po ${fault_after} s)"
  # ADR 8A-SCALE-2F/17: parametr scénáře — okna hladovění protínající výpadek (s4_redis.txt) se nepočítají
  scenario s2 --size "$size" --salt 1 --tag s4 --starvation-pause-file s4_redis.txt &
  local runner=$!
  # Stav simulátoru (latence bran, vadné cenovky) žije v Redisu: `stop` = SIGTERM, data drží AOF na volume a po startu se načtou.
  # Výpadek Redisu je proto v tomto testu zároveň výpadkem všech (simulovaných) bran — tvrdší než v provozu.
  # 8A-SCALE-2: přesné časy zastavení a startu (ISO, UTC) pro kritérium obnovy leasů (perf/scale_gate_2.py).
  sleep "$fault_after"; echo "down $(date -u +%H:%M:%S) keys $(redis dbsize)" > "$out/s4_redis.txt"; $DC stop redis-bench >/dev/null 2>&1
  echo "redis_stopped_at $(date -u +%Y-%m-%dT%H:%M:%S)" >> "$out/s4_redis.txt"
  sleep "$outage"; $DC start redis-bench >/dev/null 2>&1; echo "redis_started_at $(date -u +%Y-%m-%dT%H:%M:%S)" >> "$out/s4_redis.txt"
  sleep 15; echo "up $(date -u +%H:%M:%S) keys $(redis dbsize)" >> "$out/s4_redis.txt"
  wait "$runner"
}
step_s1_explain() { sleep "${SCALE_EXPLAIN_AFTER:-150}"; run python -m perf.scale_explain > "$out/explain-s1.txt" 2>&1; }
step_s5() {
  log "S5 kill -9: proces části dávky (jakmile nějakou zpracovává) + kontejner odesílacího workeru (po ${fault_after} s)"
  scenario s2 --size "$size" --salt 2 --tag s5 &
  local runner=$! waited=0
  # 1) Proces workeru `updates`, který právě zpracovává část dávky (má převzaté položky). Vybere se ten, který právě pracuje.
  until [ "$(psql -c "SELECT count(*) FROM esl_update_job_items WHERE status = 'QUEUED' AND claimed_until > now()" 2>/dev/null || echo 0)" -gt 0 ] || [ "$waited" -ge 180 ]; do
    sleep 1; waited=$((waited + 1))
  done
  $DC exec -T celery_worker_updates python -c "
import os, signal, time
def cpu(p):
    try:
        f = open(f'/proc/{p}/stat').read().split(); return int(f[13]) + int(f[14])
    except Exception:
        return -1
pids = sorted(int(p) for p in os.listdir('/proc') if p.isdigit() and int(p) not in (1, os.getpid()) and b'celery' in open(f'/proc/{p}/cmdline', 'rb').read())
before = {p: cpu(p) for p in pids}; time.sleep(0.5)
busy = {p: cpu(p) - before[p] for p in pids}
victim = max(busy, key=busy.get); os.kill(victim, signal.SIGKILL)
print(f'chunk: killed busiest worker process pid {victim} of {len(pids)} pool processes (cpu ticks in 0.5 s: {busy[victim]})')" > "$out/s5_kill.txt" 2>&1
  echo "chunk_kill_at $(date -u +%Y-%m-%dT%H:%M:%S)" >> "$out/s5_kill.txt"
  psql -c "SELECT 'items_claimed_at_kill ' || count(*) FROM esl_update_job_items WHERE status = 'QUEUED' AND claimed_until IS NOT NULL" >> "$out/s5_kill.txt" 2>&1
  # 2) Odesílací worker (pool vláken = jeden proces = celý kontejner): kill -9 zvenku, `restart: always` ho vrátí.
  sleep "$fault_after"
  local victim; victim=$($DC ps -q celery_worker_hardware | head -1)
  docker kill -s KILL "$victim" >/dev/null 2>&1
  echo "hardware_kill_at $(date -u +%Y-%m-%dT%H:%M:%S) container ${victim:0:12}" >> "$out/s5_kill.txt"
  wait "$runner"
}
step_s3() { log "S3 10 prodejen offline, změna cen, návrat"; scenario s3 --size "$size" --salt 3; }
step_s9() {
  # 8A-SCALE-2: vlna změn cen (20 % produktů, jiná část než S2/S4/S5/S3) startuje SOUČASNĚ s plným cyklem pollu.
  # Počká, až neběží žádný poll (zámek pollu v Redisu), pak cyklus vyžádá (týž task jako beat; guard proti překryvu
  # platí) a hned spustí vlnu. Vzájemné ovlivnění vyhodnotí perf/scale_gate_2.py z logů pollu a z s9.json.
  log "S9 vlna změn cen souběžně s plným cyklem pollu"
  local waited=0
  until [ "$(redis exists esl:lock:task:poll_device_states 2>/dev/null | tr -dc 0-9)" = 0 ] || [ "$waited" -ge 600 ]; do sleep 1; waited=$((waited + 1)); done
  $DC exec -T celery_worker python -c "from app.worker import celery_app; celery_app.send_task('app.worker.poll_device_states')" >/dev/null 2>&1
  echo "poll_requested_at $(date -u +%Y-%m-%dT%H:%M:%S) waited_for_free_poll_s $waited" > "$out/s9_poll.txt"
  scenario s2 --size "$size" --salt 4 --tag s9
  sumcheck s9
}
step_s7() {
  # 8A-SCALE-2F §5: celý soubor sítě jedním nahráním přes API; paměť kontejneru backendu po 2 s (ISO UTC) pro kritérium
  # „paměť backendu při importu stabilní“ (okno nahrání je v s7.json).
  log "S7 porovnání s pokladnou (jeden soubor celé sítě přes API)"
  local backend; backend=$($DC ps -q backend | head -1)
  echo "utc,mem_mib" > "$out/s7-backend-mem.csv"
  touch "$out/.s7-sampling"
  ( while [ -f "$out/.s7-sampling" ]; do
      docker stats --no-stream --format '{{.MemUsage}}' "$backend" 2>/dev/null \
        | awk -v t="$(date -u +%Y-%m-%dT%H:%M:%S)" '{m=$1; if (m ~ /GiB/) {sub(/GiB/,"",m); m=m*1024} else {sub(/MiB/,"",m)}; printf "%s,%.1f\n", t, m}' \
        >> "$out/s7-backend-mem.csv"
      sleep 2
    done ) &
  scenario s7 --size "$size"
  rm -f "$out/.s7-sampling"
}
step_storage() {
  # 8A-SCALE-2: velikost DB a pg_wal po běhu (informativní; projekce roku provozu v SCALE-REPORT).
  { echo "db_size_bytes $(psql -c "SELECT pg_database_size('esl_bench')")"
    echo "pg_wal_bytes $($DC exec -T db-bench sh -c 'du -sb /var/lib/postgresql/data/pg_wal | cut -f1')"
    echo "wal_lsn $(psql -c "SELECT pg_current_wal_lsn()")"
    psql -F ' ' -c "SELECT relname, pg_total_relation_size(oid) FROM pg_class WHERE relkind = 'r' AND relnamespace = 'public'::regnamespace ORDER BY 2 DESC LIMIT 20" | sed 's/^/table /'
  } > "$out/storage.txt" 2>&1
}
step_s8() { log "S8 přepočet souhrnů prodejen"; scenario s8 --size "$size"; }
step_redismem() { log "paměť stavu simulátoru v Redis"; scenario redismem --size "$size"; }
step_pollprobe() { log "sonda pollu: SQL na gateway (malá a velká)"; scenario pollprobe --size "$size"; }
step_retention() { log "retence provozních dat v bench stacku (zestárnutý vzorek, apply)"; scenario retention --size "$size"; }
step_periodicexplain() {
  log "EXPLAIN ANALYZE příkazů periodických úloh (zachycené z jednoho běhu každé úlohy)"
  run python -m perf.scale_periodic_explain "/results/$size${SCALE_RUN_DIR:+/$SCALE_RUN_DIR}" > "$out/explain-periodic.txt" 2>&1
  tail -1 "$out/explain-periodic.txt" | cut -c1-600 | sed 's/^/[scale] /'
}
step_waldump() {
  # Vzorek WAL okna S2 (konec S1 -> konec S2): souhrn podle druhu záznamu (celé okno) a podle relace a operace
  # (prvních SCALE_WALDUMP_RECORDS záznamů). Relace se pojmenují přes pg_class.relfilenode.
  log "WAL vzorek pg_waldump (okno S2)"
  local start end
  start=$(grep -o '"wal_lsn": *"[^"]*"' "$out/s1.json" | head -1 | cut -d'"' -f4)
  end=$(grep -o '"wal_lsn": *"[^"]*"' "$out/s2.json" | head -1 | cut -d'"' -f4)
  echo "okno $start .. $end" > "$out/waldump-s2-stats.txt"
  $DC exec -T db-bench pg_waldump --stats=record -p /var/lib/postgresql/data/pg_wal -s "$start" -e "$end" >> "$out/waldump-s2-stats.txt" 2>&1
  psql -F ' ' -c "SELECT relfilenode, relname FROM pg_class WHERE relfilenode <> 0" > "$out/.relfilenodes"
  $DC exec -T db-bench pg_waldump -p /var/lib/postgresql/data/pg_wal -s "$start" -e "$end" -n "${SCALE_WALDUMP_RECORDS:-3000000}" 2>/dev/null \
    | awk -f scripts/perf/waldump_rel.awk "$out/.relfilenodes" - | sort -k1,1nr > "$out/waldump-s2-rel.txt"
  rm -f "$out/.relfilenodes"
  head -12 "$out/waldump-s2-rel.txt" | sed 's/^/[scale] wal /'
}
step_collect() {
  log "logy, statistiky dotazů a čekání na zámky z běžícího stacku"
  sleep 2; stop_follow                    # sledování končí sběrem (soubory v logs/raw/ zůstávají, gitignored)
  for service in $WORKERS celery_beat backend; do
    service_log "$service" \
      | grep -E 'periodic_task_finished|dispatch_task_finished|"level": "(ERROR|CRITICAL)"|too many clients|WorkerLostError|Traceback|hardware_readback_mismatch|sql_gap_in_transaction|stale_queued_items_redispatched|hardware_attempt_lost_executor|lease_expired|leases_expired|executor_thread_pool_ready|adapter_io_in_open_transaction|long_transaction|periodic_task_skipped' > "$out/logs/$service.jsonl"
  done
  service_log db-bench \
    | grep -E 'still waiting for|acquired .* after|deadlock detected|Process holding the lock|while (locking|updating|deleting|inserting|rechecking)|STATEMENT:' > "$out/logs/postgres-locks.log"
  # Celý záznam (hlavička s časem + pokračovací řádky s tabulátorem: text dotazu a plán auto_explain), ne pevný počet řádků.
  service_log db-bench \
    | awk '/^[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9] / { keep = ($0 ~ / duration: [0-9.]+ ms/) } keep' > "$out/logs/postgres-slow.log" || true
  docker network inspect esl-scale_scale --format '{{range .Containers}}{{.IPv4Address}} {{.Name}}{{"\n"}}{{end}}' > "$out/container-addresses.txt" 2>/dev/null
  psql -c "show max_connections" > "$out/pg_max_connections.txt"
  psql -c "SELECT COALESCE(sum(calls), 0) FROM pg_stat_statements WHERE query ~* 'FOR (NO KEY )?UPDATE|pg_advisory_xact_lock'" > "$out/pg_locking_statements.txt"
  psql -F ' | ' -c "SELECT calls, round(mean_exec_time::numeric, 2) AS mean_ms, round(max_exec_time::numeric, 1) AS max_ms, left(regexp_replace(query, '\s+', ' ', 'g'), 80)
    FROM pg_stat_statements WHERE query LIKE '%pg_advisory_xact_lock%' ORDER BY calls DESC" > "$out/pg_advisory_lock.txt" 2>&1
  psql -F ' | ' -c "SELECT round(total_exec_time::numeric / 1000, 1) AS total_s, calls, round(mean_exec_time::numeric, 1) AS mean_ms,
    round(max_exec_time::numeric) AS max_ms, rows, left(regexp_replace(query, '\s+', ' ', 'g'), 220)
    FROM pg_stat_statements WHERE query NOT LIKE '%pg_stat_%' ORDER BY total_exec_time DESC LIMIT 40" > "$out/pg_stat_statements.txt" 2>&1
  run python -m perf.scale_readback summary --size "$size" 2>&1 | grep '^\[scale\]' | cut -c1-900
  step_storage
  # 8A-SCALE-2F (pokyn vlastníka 2026-10-22): po sběru se aplikační služby zastaví (stop, volumes zůstávají) — beat
  # a workery by jinak dál měnily data měření (po závazném běhu 2 běžel stack ještě ~8 h). DB a Redis zastaví konec
  # skriptu (krok report po collect je ještě potřebuje; `run` si je spustí sám).
  log "zastavuji aplikační služby stacku (stop, volumes zůstávají)"
  $DC stop $WORKERS celery_beat backend >/dev/null 2>&1
  collected=1
}
step_report() {
  log "vyhodnocení proti kritériím ($SCALE_GATE)"
  run python -m perf.scale_report --size "$size" --gate "$SCALE_GATE" | tail -70
  collected=1      # report = konec měření: `run` výše spustil db/redis, konec skriptu je zastaví
}

# Paměť a CPU kontejnerů po 30 s po celou dobu běhu kroků (kritérium stability paměti workerů); čas od založení stacku.
touch "$out/.running"
# (dřív tento trap přepsal úklid zámku harnessu výše; zámek teď uklízí i on)
collected=0
# 8A-SCALE-2F: proběhl-li collect, konec skriptu (i chybou) zastaví celý stack včetně db-bench a redis-bench.
stop_stack() { [ "$collected" = 1 ] && { log "zastavuji stack esl-scale (stop, volumes zůstávají)"; $DC --profile tools stop >/dev/null 2>&1; }; return 0; }
trap 'rm -f "$out/.running"; stop_follow; stop_stack; rm -rf "$lockdir"' EXIT
# Kroky nad už běžícím stackem (bez fresh): logy se sledují od teď, připisují se k logs/raw/.
case " $steps " in
  *" fresh "*) ;;
  *" s"[0-9]*|*" redismem "*|*" retention "*) stop_follow; follow_logs "$(date -u +%Y-%m-%dT%H:%M:%S).000000000Z" ;;
esac
# 8A-SCALE-1G: bez started_epoch.txt (fresh ho na začátku smaže) se nevzorkuje — jinak vzorek s epochou PŘEDCHOZÍHO
# stacku mohl přistát za novou hlavičkou CSV (pokus 7: t=5447 s, čerstvě spuštěné workery jako „paměť po 10 min“).
# 8A-SCALE-2: samotný krok report (vyhodnocení po run2) nevzorkuje — jinak by se k started_epoch základního běhu
# zapsal vzorek kontejnerů jiného stacku (pokus 2: t=10276 s jako „paměť na konci“ běhu 1).
sample_stats=1
case " $steps " in " report "|" collect report "|" report collect ") sample_stats=0 ;; esac
[ "$sample_stats" = 1 ] && ( while [ -f "$out/.running" ]; do
    start=$(cat "$out/started_epoch.txt" 2>/dev/null) || { sleep 5; continue; }
    # 8A-SCALE-2F: soubor čtený v okamžiku zápisu (fresh) je prázdný → t by vyšlo jako epocha (běh 5).
    [ -n "$start" ] || { sleep 5; continue; }
    docker stats --no-stream --format '{{.Name}},{{.CPUPerc}},{{.MemUsage}}' 2>/dev/null | grep '^esl-scale-' | grep -v runner \
      | sed -E "s/^/$(( $(date +%s) - start )),/; s/%//; s/([0-9.]+)GiB .*/\1G/; s/([0-9.]+)MiB .*/\1M/" \
      | awk -F, '{m=$4; if (m ~ /G$/) {sub(/G/,"",m); m=m*1024} else {sub(/M/,"",m)}; printf "%s,%s,%s,%.1f\n",$1,$2,$3,m}' >> "$out/docker-stats.csv"
    sleep 30
  done ) &
# 8A-SCALE-2: pojistka paměti hostitele (viz hlavička). Jen měří a zapisuje příznak; o konci běhu rozhoduje smyčka kroků.
min_free_kb=$(( ${SCALE_MIN_FREE_MB:-1536} * 1024 ))
guard=0
[ "${SCALE_HOST_MEMORY_GUARD:-1}" = 1 ] && command -v powershell.exe >/dev/null 2>&1 && guard=1
host_memory_check() {   # změří volnou paměť Windows, zapíše vzorek; pod mezí založí příznak MEMORY_ABORT
  local free_kb
  free_kb=$(powershell.exe -NoProfile -NonInteractive -Command "(Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory" 2>/dev/null | tr -dc 0-9)
  [ -n "$free_kb" ] || return 0
  echo "$(date -u +%Y-%m-%dT%H:%M:%S),$free_kb" >> "$out/host-memory.csv"
  if [ "$free_kb" -lt "$min_free_kb" ] && [ ! -f "$out/MEMORY_ABORT" ]; then
    echo "$(date -u +%Y-%m-%dT%H:%M:%S) volná paměť Windows $((free_kb / 1024)) MB < ${SCALE_MIN_FREE_MB:-1536} MB" > "$out/MEMORY_ABORT"
  fi
}
if [ "$guard" = 1 ]; then
  rm -f "$out/MEMORY_ABORT" "$out/INTERRUPTED.txt"
  [ -f "$out/host-memory.csv" ] || echo "utc,free_kb" > "$out/host-memory.csv"
  ( while [ -f "$out/.running" ]; do host_memory_check; sleep 60; done ) &
fi
# Pozorovatel nesouhlasů zpětného čtení (jen čte DB a stav simulátoru); běží od založení stacku a končí s .running.
watch_readback() { run python -m perf.scale_readback watch --size "$size" >/dev/null 2>&1 & }
case " $steps " in *" fresh "*) ;; *) watch_readback ;; esac
done_steps=""
for step in $steps; do
  [ "$guard" = 1 ] && host_memory_check      # hranice scénáře: měří se vždy těsně před krokem
  if [ -f "$out/MEMORY_ABORT" ]; then
    { echo "PŘERUŠENO pojistkou paměti hostitele: $(cat "$out/MEMORY_ABORT")"
      echo "dokončené kroky:${done_steps:- žádný}"; echo "nespuštěný krok: $step"; } > "$out/INTERRUPTED.txt"
    log "PŘERUŠENO pojistkou paměti hostitele před krokem $step ($(cat "$out/MEMORY_ABORT"))"
    exit 5
  fi
  case "$step" in
    fresh) step_fresh; watch_readback ;;
    s1) step_s1_explain & step_s1 ;;
    s2|s3|s4|s5|s7|s8|s9|redismem|waldump|pollprobe|periodicexplain|retention|soak|collect|report) "step_$step" ;;
    *) echo "[scale] neznámý krok: $step" >&2; exit 2 ;;
  esac
  done_steps="$done_steps $step"
done
