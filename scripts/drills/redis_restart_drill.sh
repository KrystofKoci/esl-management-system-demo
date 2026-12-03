#!/usr/bin/env bash
# 8A-2B-7P / 8A-2B-8: automatizovany DRILL vypadku Redis kontejneru v DEV (v2: stop >= 60 s, operace v letu).
#
#   bash scripts/drills/redis_restart_drill.sh            # DRILL_OUTAGE_SECONDS=65 (vychozi)
#
# Faze (backend/perf/redis_restart_drill.py):
#   1) prepare  - synteticky tenant: OPEN circuity + zaparkovane operace + zdrava fronta s pomalou odezvou gateway
#   2) inflight - pocka, az jsou operace V LETU (uvolnene i SUBMITTED)
#   3) STOP     - `docker compose stop redis` (JEN sluzba redis; zadne down, zadne -v, DB se nedotkne)
#   4) outage   - Redis je dole >= 60 s: publish behem vypadku, stav z PostgreSQL
#   5) START    - `docker compose start redis`; backend / worker / beat se NERESTARTUJI (overuje se StartedAt)
#   6) verify   - nic se neztratilo, max 1 fyzicky prijate odeslani na operaci, circuity dal OPEN, rozpocty
#   7) recover  - zkouska -> CLOSED -> rizeny nabeh, ferovost
#   8) cleanup  - vzdy smaze synteticka data drillu
# Navratovy kod 0 = PASS. Bezi jen proti DEV (faze odmitnou ENVIRONMENT != development).
set -uo pipefail
cd "$(dirname "$0")/../.."
OUTAGE="${DRILL_OUTAGE_SECONDS:-65}"
phase() { docker compose exec -T backend python -m perf.redis_restart_drill "$1"; }
started() { for s in backend celery_worker celery_beat; do docker inspect -f '{{.State.StartedAt}}' "$(docker compose ps -q $s)"; done | tr '\n' ' '; }
result=0

echo "[drill] === 1/8 prepare ==="
phase prepare || { phase cleanup; echo "[drill] VYSLEDEK: FAIL (prepare)"; exit 1; }
echo "[drill] Redis persistence: save='$(docker compose exec -T redis redis-cli CONFIG GET save | tail -1)' appendonly=$(docker compose exec -T redis redis-cli CONFIG GET appendonly | tail -1) klicu=$(docker compose exec -T redis redis-cli DBSIZE)"
apps_before="$(started)"

echo "[drill] === 2/8 inflight ==="
phase inflight || result=1

echo "[drill] === 3/8 docker compose stop redis (vypadek ${OUTAGE} s) ==="
stop_at=$(date +%s)
docker compose stop redis || result=1
if [ "$result" -eq 0 ]; then
    echo "[drill] === 4/8 outage ==="
    phase outage || result=1
fi
while [ $(( $(date +%s) - stop_at )) -lt "$OUTAGE" ]; do sleep 1; done
echo "[drill] === 5/8 docker compose start redis (Redis byl dole $(( $(date +%s) - stop_at )) s) ==="
docker compose start redis || result=1
for _ in $(seq 1 60); do
    [ "$(docker inspect -f '{{.State.Health.Status}}' "$(docker compose ps -q redis)")" = "healthy" ] && break
    sleep 1
done
echo "[drill] Redis po startu: health=$(docker inspect -f '{{.State.Health.Status}}' "$(docker compose ps -q redis)") klicu=$(docker compose exec -T redis redis-cli DBSIZE)"

if [ "$result" -eq 0 ]; then
    echo "[drill] === 6/8 verify ==="
    phase verify || result=1
fi
if [ "$result" -eq 0 ]; then
    echo "[drill] === 7/8 recover ==="
    phase recover || result=1
fi
apps_after="$(started)"
if [ "$apps_before" = "$apps_after" ]; then echo "[drill]   ok   backend / worker / beat se nerestartovaly (StartedAt beze zmeny)"; else echo "[drill]   FAIL aplikacni kontejnery se restartovaly"; result=1; fi
echo "[drill] === 8/8 cleanup ==="
phase cleanup || result=1

if [ "$result" -eq 0 ]; then echo "[drill] VYSLEDEK: PASS"; else echo "[drill] VYSLEDEK: FAIL"; fi
exit "$result"
