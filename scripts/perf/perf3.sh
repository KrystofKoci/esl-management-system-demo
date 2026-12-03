#!/usr/bin/env bash
# PERF-3 host orchestration (isolated esl-bench only). Usage: perf3.sh <label> <duration> <drain> <outage:yes|no> [noseed]
set -u
cd "/path/to/esl-management-system"
SP="$(dirname "$0")"; L="$1"; DUR="$2"; DRAIN="$3"; OUTAGE="$4"
C="docker compose -p esl-bench -f docker-compose.bench.yml"
OUT="perf-results/$L"; mkdir -p "$OUT"; LOG="perf-results/$L.log"; : > "$LOG"
log() { echo "=== $(date +%H:%M:%S) $*" | tee -a "$LOG"; }
vmnow() { docker exec esl-bench-redis-bench-1 date +%s; }
log "build bench image"; $C build backend 2>&1 | tail -1 | tee -a "$LOG"
docker rm -f esl-bench-beat >/dev/null 2>&1
$C stop backend celery_worker celery_worker_updates celery_worker_polling 2>&1 | tail -1
if [ "${5:-}" != "noseed" ]; then
  log "seed --reset --devices 10000 --events 50000 --audit 200000 --search-products 100000"
  MSYS_NO_PATHCONV=1 $C run --rm bench-runner python -m perf.seed --reset --devices 10000 --events 50000 --audit 200000 --search-products 100000 2>&1 | grep "bench-seed" | tee -a "$LOG"
fi
log "start backend + workers (default conc 2, polling 1, updates 8) + beat (production schedule)"
$C up -d backend celery_worker celery_worker_dispatch celery_worker_hardware celery_worker_updates celery_worker_polling 2>&1 | tail -1
MSYS_NO_PATHCONV=1 $C run -d --name esl-bench-beat bench-runner celery -A app.worker.celery_app beat --loglevel=INFO --schedule=/tmp/celerybeat-schedule >/dev/null
sleep 20
docker ps --filter name=esl-bench- --format '{{.Names}} {{.Status}}' | tee -a "$LOG"
for c in $(docker ps --filter name=esl-bench- --format '{{.Names}}'); do docker inspect -f '{{.Name}} restarts={{.RestartCount}} oom={{.State.OOMKilled}}' $c; done > "$OUT/containers-before.txt"
rm -f "$OUT/t0.txt" "$OUT/outage.txt"
log "start resource sampler"
bash "$SP/sample.sh" "$OUT/res" $((DUR + DRAIN + 600)) &
SAMPLER=$!
log "start perf.perf3 --duration $DUR --drain $DRAIN"
MSYS_NO_PATHCONV=1 $C run --rm -e BENCH_RESULTS_DIR=/results/$L bench-runner python -m perf.perf3 --duration "$DUR" --drain "$DRAIN" > "$OUT/runner-stdout.txt" 2>&1 &
RUNNER=$!
until [ -f "$OUT/t0.txt" ]; do sleep 1; kill -0 $RUNNER 2>/dev/null || { log "runner exited before t0"; break; }; done
T0=$(cut -d. -f1 "$OUT/t0.txt" 2>/dev/null || echo 0); log "t0=$T0 (VM now $(vmnow))"
if [ "$OUTAGE" = "yes" ] && [ "$T0" != "0" ]; then
  while [ "$(vmnow)" -lt $((T0 + 540)) ]; do sleep 2; done
  A=$(vmnow); $C stop celery_worker_updates 2>&1 | tail -1; log "OUTAGE start: updates worker stopped (vm=$A, t=+$((A - T0))s)"
  while [ "$(vmnow)" -lt $((A + 60)) ]; do sleep 1; done
  $C start celery_worker_updates 2>&1 | tail -1; B=$(vmnow); log "OUTAGE end: updates worker started (vm=$B, t=+$((B - T0))s)"
  echo "$A $B" > "$OUT/outage.txt"
fi
wait $RUNNER; RC=$?; log "runner exit=$RC"
kill $SAMPLER 2>/dev/null; pkill -P $SAMPLER 2>/dev/null
for c in $(docker ps -a --filter name=esl-bench- --format '{{.Names}}'); do docker inspect -f '{{.Name}} restarts={{.RestartCount}} oom={{.State.OOMKilled}} status={{.State.Status}}' $c; done > "$OUT/containers-after.txt"
SINCE=$(date -u -d "@$T0" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || echo 30m)
for s in celery_worker celery_worker_updates celery_worker_polling backend; do $C logs --no-color --since "$SINCE" $s > "$OUT/log-$s.txt" 2>&1; done
docker logs --since "$SINCE" esl-bench-beat > "$OUT/log-beat.txt" 2>&1
docker rm -f esl-bench-beat >/dev/null 2>&1
grep "^\[perf3\]" "$OUT/runner-stdout.txt" | tee -a "$LOG"
log "done"
