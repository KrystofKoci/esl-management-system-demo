#!/usr/bin/env bash
# Resource sampler for esl-bench during a workload: docker stats (CPU %, RSS) + pg_stat_activity.
# Usage: sample.sh <out-prefix> <seconds>
OUT="$1"; DUR="$2"; END=$(( $(date +%s) + DUR ))
C="docker compose -p esl-bench -f docker-compose.bench.yml"
: > "$OUT-docker.csv"; : > "$OUT-pg.csv"
( while [ "$(date +%s)" -lt "$END" ]; do
    docker stats --no-stream --format '{{.Name}},{{.CPUPerc}},{{.MemUsage}}' $(docker ps --filter name=esl-bench- --format '{{.Names}}') \
      | sed "s/^/$(date +%s),/" >> "$OUT-docker.csv"
  done ) &
( while [ "$(date +%s)" -lt "$END" ]; do
    $C exec -T db-bench psql -U esl_bench -d esl_bench -At -F, -c \
      "select extract(epoch from now())::int, count(*) filter (where state='active' and pid<>pg_backend_pid()), count(*) filter (where backend_type='client backend'), count(*) from pg_stat_activity" >> "$OUT-pg.csv"
    sleep 1
  done ) &
wait
