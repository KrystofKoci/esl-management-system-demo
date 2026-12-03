#!/usr/bin/env bash
# Podvržený `docker` pro scripts/tests/soak_collect.test.mjs: STUB_EMPTY_PG=1 = psql nic nevypíše, STUB_NO_REDIS=1 = Redis neodpovídá.
args="$*"; input=""; [ "$2" = "-i" ] && input=$(cat)
case "$1" in
  stats) echo "esl-scale-celery_worker_polling-1|1.0%|100MiB / 1GiB|1%|1kB / 1kB|0B / 0B|7"; echo "esl-scale-db-bench-1|2.0%|200MiB / 1GiB|2%|1kB / 1kB|0B / 0B|9"; exit 0 ;;
esac
case "$args" in
  *"cat /proc/1/cmdline"*) printf 'celery\0worker\0'; exit 0 ;;
  *"cat /proc/1/status"*) printf 'VmHWM:\t 150000 kB\nVmRSS:\t 140000 kB\nRssAnon:\t 110000 kB\nRssFile:\t 30000 kB\nThreads:\t3\nanon 120000000\nfile 13000000\n141000000\nusage_usec 5000\n'; exit 0 ;;
  *pg_isready*) exit 0 ;;
  *psql*) [ -n "${STUB_EMPTY_PG:-}" ] && exit 0
    case "$input" in
      *pg_stat_statements_reset*) echo "" ;;
      *"'A'"*) echo "A|t|client backend|idle|3|0|0.0"; echo "K|t|0|4"; echo "T|t|esl_devices|1|2|1|0|5|0|0|0||8192|8192"; echo "W|t|0/1|1|1|16777216"; echo "B|t|1|0|1|1|1"; echo "X|t|esl_bench|100|50" ;;
      *"'S'"*) for q in 1 2 3; do echo "S|t|$q|1|1.0|1.000|1|SELECT $q"; done ;;
      *"'D'"*) for d in esl_bench postgres template0 template1; do echo "D|t|$d|1|100"; done ;;
    esac; exit 0 ;;
  *redis-cli*) [ -n "${STUB_NO_REDIS:-}" ] && exit 1
    case "$args" in
      *ping*) echo PONG ;;
      *"INFO memory"*) printf 'used_memory:1000\r\nused_memory_rss:2000\r\n' ;;
      *--scan*) echo k1; echo k2 ;;
      *) echo OK; for i in $(seq 1 23); do echo 0; done; echo OK; echo 0 ;;
    esac; exit 0 ;;
esac
exit 1
