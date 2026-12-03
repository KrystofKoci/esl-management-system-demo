#!/usr/bin/env bash
# PERF-2D-FIX: izolovaný production-compose smoke (projekt esl-prodsmoke: vlastní volumes/síť/porty).
# Dev stack (esl-management-system2) ani jeho DB se NEdotýká. Nevypisuje hodnoty secrets.
#
# Použití (Git Bash, z kořene repozitáře):
#   scripts/prod_smoke.sh <env-file> up        # build + migrate + celý stack; zapíše SINCE (začátek deploye)
#   scripts/prod_smoke.sh <env-file> check     # služby, schema, routing, beat, Redis auth, DB práva, PERF-2D
#   scripts/prod_smoke.sh <env-file> verify    # ops verify --require-task-runs (čeká na SKUTEČNÉ beat běhy,
#                                              #   vč. hodinového cleanup-refresh-sessions v HH:17) + důkaz z logů
#   scripts/prod_smoke.sh <env-file> manual    # ODDĚLENĚ: ruční spuštění hodinového tasku (routing + evidence)
#   scripts/prod_smoke.sh <env-file> recovery  # výpadek updates workeru + stale-QUEUED redispatch
#   scripts/prod_smoke.sh <env-file> down
# Každý krok vrací exit 0 jen pokud prošly VŠECHNY jeho kontroly (FAIL řádky + souhrn na konci).
#
# SQL kontroly jdou do psql přes stdin (heredoc) s ON_ERROR_STOP=1 — žádné vnořené uvozovky
# v `sh -c` (předchozí verze posílala \x27, což psql ohlásil jako syntax error).
set -uo pipefail
export MSYS_NO_PATHCONV=1
ENVF="${1:?env file}"; CMD="${2:?command}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
STATE_DIR="$(dirname "$ENVF")"
export ESL_IMAGE_TAG="${ESL_IMAGE_TAG:-smoke-perf2dfix}"
EXPECTED_HEAD="e2f3a4b5c6d7"
DC=(docker compose -p esl-prodsmoke -f docker-compose.prod.yml --env-file "$ENVF")
FAILS=0
step() { echo; echo "=== $(date +%H:%M:%S) $* ==="; }
pass() { echo "PASS  $*"; }
fail() { echo "FAIL  $*"; FAILS=$((FAILS + 1)); }
expect_rc() {  # expect_rc <expected> <actual> <popis>
  if [ "$2" -eq "$1" ]; then pass "$3 (exit $2)"; else fail "$3 (exit $2, očekáváno $1)"; fi
}
psql_owner() { "${DC[@]}" exec -T db sh -c 'psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At -f -'; }
py_backend() { "${DC[@]}" exec -T backend python -; }
finish() {
  echo; if [ "$FAILS" -eq 0 ]; then echo "SMOKE[$CMD] RESULT: PASS"; exit 0; else echo "SMOKE[$CMD] RESULT: FAIL ($FAILS)"; exit 1; fi
}

case "$CMD" in
up)
  step "build (backend, frontend, backup) tag=$ESL_IMAGE_TAG"; "${DC[@]}" build 2>&1 | tail -3
  step "db + redis"; "${DC[@]}" up -d db redis 2>&1 | tail -1
  step "migrate (alembic upgrade head + db-roles)"; "${DC[@]}" run --rm migrate 2>&1 | tail -3; expect_rc 0 "${PIPESTATUS[0]}" "migrate"
  SINCE="$(date -u +%Y-%m-%dT%H:%M:%S+00:00)"; echo "$SINCE" > "$STATE_DIR/since.txt"; echo "SINCE=$SINCE"
  step "celý stack"; "${DC[@]}" up -d 2>&1 | tail -3
  finish
  ;;

check)
  step "stav služeb (čekání na health až 180 s)"
  HEALTHY_EXPECTED="backend backup celery_beat celery_worker celery_worker_polling celery_worker_updates db frontend redis"
  for _ in $(seq 1 36); do
    PS="$("${DC[@]}" ps --format '{{.Service}} {{.State}} {{.Health}}')"
    ok=1; for s in $HEALTHY_EXPECTED; do echo "$PS" | grep -q "^$s running healthy$" || ok=0; done
    echo "$PS" | grep -q "^proxy running" || ok=0
    [ $ok -eq 1 ] && break; sleep 5
  done
  echo "$PS"
  for s in $HEALTHY_EXPECTED; do echo "$PS" | grep -q "^$s running healthy$" && pass "service $s healthy" || fail "service $s not healthy"; done
  echo "$PS" | grep -q "^proxy running" && pass "service proxy running (bez healthchecku)" || fail "proxy not running"

  step "schema: alembic heads / current"
  HEADS="$("${DC[@]}" run --rm migrate alembic heads 2>/dev/null | grep -E '^[0-9a-f]{12}')"; echo "heads: $HEADS"
  [ "$(echo "$HEADS" | wc -l)" -eq 1 ] && echo "$HEADS" | grep -q "^$EXPECTED_HEAD (head)" && pass "právě jeden head = $EXPECTED_HEAD" || fail "heads: $HEADS"
  CUR="$(psql_owner <<'SQL'
SELECT version_num FROM alembic_version;
SQL
)"; rc=$?; echo "current: $CUR"; expect_rc 0 $rc "psql alembic_version"
  [ "$CUR" = "$EXPECTED_HEAD" ] && pass "DB current = $EXPECTED_HEAD" || fail "DB current = $CUR"

  step "PERF-2D: pg_trgm + validní indexy (owner, psql stdin)"
  OUT="$(psql_owner <<'SQL'
SELECT 'ext:' || extname FROM pg_extension WHERE extname = 'pg_trgm';
SELECT c.relname || ' valid=' || i.indisvalid || ' ready=' || i.indisready || ' size=' || pg_size_pretty(pg_relation_size(c.oid))
FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
WHERE c.relname IN ('ix_audit_logs_tenant_timestamp_id', 'ix_audit_logs_tenant_action_timestamp',
                    'ix_audit_logs_tenant_entity_timestamp', 'ix_products_name_trgm', 'ix_products_ean_trgm',
                    'ix_products_sku_trgm', 'ix_products_tenant_name')
ORDER BY 1;
SELECT 'invalid_indexes=' || count(*) FROM pg_index WHERE NOT indisvalid;
SQL
)"; rc=$?; echo "$OUT"; expect_rc 0 $rc "psql PERF-2D index check"
  echo "$OUT" | grep -q "^ext:pg_trgm$" && pass "pg_trgm nainstalována" || fail "pg_trgm chybí"
  [ "$(echo "$OUT" | grep -c 'valid=true ready=true')" -eq 7 ] && pass "7/7 PERF-2D indexů valid+ready" || fail "PERF-2D indexy nejsou 7/7 valid"
  echo "$OUT" | grep -q "^invalid_indexes=0$" && pass "žádný nevalidní index" || fail "existuje nevalidní index"

  step "Celery: fronty konzumované workery, concurrency, routing (vč. hodinového tasku)"
  py_backend <<'PY'; expect_rc 0 $? "celery routing/queues"
import sys
from app.worker import celery_app
insp = celery_app.control.inspect(timeout=10)
aq = insp.active_queues() or {}
stats = insp.stats() or {}
by_queue = {}
for host, queues in aq.items():
    names = sorted(q["name"] for q in queues)
    conc = stats.get(host, {}).get("pool", {}).get("max-concurrency")
    print(f"worker {host}: queues={names} concurrency={conc}")
    for n in names:
        by_queue.setdefault(n, []).append((host, conc))
route = lambda t: celery_app.amqp.router.route({}, t)["queue"].name
routes = {t: route(t) for t in ("app.worker.poll_device_states", "app.worker.process_esl_update_items",
          "app.worker.process_esl_update_job", "app.worker.process_esl_update_job_item",
          "app.worker.cleanup_refresh_sessions", "app.worker.redispatch_stale_queued_items",
          "app.worker.activate_scheduled_prices")}
for t, q in routes.items():
    print(f"route {t} -> {q}")
ok = (len(aq) == 3 and set(by_queue) == {"celery", "polling", "updates"}
      and all(len(v) == 1 for v in by_queue.values())
      and by_queue["polling"][0][1] == 1 and by_queue["updates"][0][1] == 8
      and routes["app.worker.poll_device_states"] == "polling"
      and routes["app.worker.process_esl_update_items"] == "updates"
      and routes["app.worker.cleanup_refresh_sessions"] == "celery"
      and routes["app.worker.redispatch_stale_queued_items"] == "celery")
print("routing ok" if ok else "routing MISMATCH")
sys.exit(0 if ok else 1)
PY

  step "routing + dispatch přes skutečnou frontu updates (neexistující položka = no-op)"
  py_backend <<'PY'; expect_rc 0 $? "updates queue round-trip"
import sys, uuid
from app.worker import celery_app
r = celery_app.send_task("app.worker.process_esl_update_items", args=[[[str(uuid.uuid4()), str(uuid.uuid4())]], None])
res = r.get(timeout=60); print("chunk result:", res)
sys.exit(0 if res.get("errors") == 0 and res.get("skipped") == 1 else 1)
PY

  step "Beat: registrace + fingerprint (hodinový task v runtime schedule)"
  py_backend <<'PY'; expect_rc 0 $? "beat fingerprint/registration"
import sys
from app.db.session import SessionLocal
from app.services import ops_service
from app.worker import celery_app
db = SessionLocal()
try:
    st = ops_service.build_ops_status(db, celery_app)
finally:
    db.close()
b = st["beat"]
entry = next((e for e in b.get("runtime_entries") or [] if e.get("name") == "cleanup-refresh-sessions-hourly"), None)
print("beat status:", b["status"], "runtime_fp:", b.get("runtime_fingerprint"), "expected_fp:", b.get("expected_fingerprint"))
print("schedule_match:", b.get("schedule_match"), "missing_entries:", b.get("missing_entries"))
print("hourly entry (runtime):", entry)
ok = (b["status"] == "present" and b.get("schedule_match") is True and not b.get("missing_entries")
      and b.get("runtime_fingerprint") == b.get("expected_fingerprint")
      and entry is not None and entry.get("task") == "app.worker.cleanup_refresh_sessions"
      and entry.get("schedule", "").startswith("crontab(minute=17,"))
sys.exit(0 if ok else 1)
PY

  step "Redis autentizace"
  OUT="$("${DC[@]}" exec -T redis sh -c 'unset REDISCLI_AUTH; redis-cli -h 127.0.0.1 ping 2>&1')"; echo "bez hesla: $OUT"
  [ "$OUT" = "NOAUTH Authentication required." ] && pass "Redis odmítne klienta bez hesla" || fail "Redis bez hesla: $OUT"
  OUT="$("${DC[@]}" exec -T redis sh -c 'redis-cli -h 127.0.0.1 ping 2>&1')"; echo "s heslem: $OUT"
  [ "$OUT" = "PONG" ] && pass "Redis s heslem PONG" || fail "Redis s heslem: $OUT"
  py_backend <<'PY'; expect_rc 0 $? "backend -> Redis (REDIS_URL s heslem)"
import sys, redis
from app.core.config import settings
sys.exit(0 if redis.Redis.from_url(settings.REDIS_URL).ping() else 1)
PY

  step "DB práva aplikační role (least privilege)"
  py_backend <<'PY'; expect_rc 0 $? "DB permissions"
import sys
from sqlalchemy import create_engine, text
from app.core.config import settings
eng = create_engine(settings.DATABASE_URL)
ok = True
with eng.connect() as c:
    user, sup = c.execute(text("SELECT current_user, rolsuper FROM pg_roles WHERE rolname = current_user")).one()
    print("app role:", user, "superuser:", sup)
    ok &= (sup is False)
    for label, sql in [("SELECT products", "SELECT count(*) FROM products"),
                       ("SELECT audit_logs", "SELECT count(*) FROM audit_logs")]:
        c.execute(text(sql)); print("allowed  ", label)
must_fail = [
    ("CREATE TABLE", "CREATE TABLE smoke_forbidden (id int)"),
    ("CREATE INDEX", "CREATE INDEX smoke_forbidden_ix ON products (name)"),
    ("TRUNCATE esl_renders", "TRUNCATE esl_renders"),
    ("UPDATE audit_logs", "UPDATE audit_logs SET success = success WHERE false"),
    ("DELETE audit_logs", "DELETE FROM audit_logs WHERE false"),
    ("INSERT alembic_version", "INSERT INTO alembic_version VALUES ('x')"),
    ("DROP EXTENSION pg_trgm", "DROP EXTENSION pg_trgm"),
]
for label, sql in must_fail:
    with eng.connect() as c:
        try:
            c.execute(text(sql)); print("ALLOWED (chyba!)", label); ok = False
        except Exception as e:  # noqa: BLE001
            print("denied   ", label, "->", type(getattr(e, "orig", e)).__name__)
        finally:
            c.rollback()
sys.exit(0 if ok else 1)
PY

  step "PERF-2D dotazy pod aplikační rolí (trgm ILIKE, audit keyset)"
  py_backend <<'PY'; expect_rc 0 $? "PERF-2D queries as app role"
import app.models  # noqa: F401
from sqlalchemy import text
from app.db.session import SessionLocal
db = SessionLocal()
print("products ILIKE rows:", db.execute(text("SELECT count(*) FROM products WHERE name ILIKE '%abc%' OR ean ILIKE '%abc%' OR sku ILIKE '%abc%'")).scalar())
print("audit keyset rows:", db.execute(text("SELECT count(*) FROM (SELECT 1 FROM audit_logs WHERE (timestamp, id) < (now(), gen_random_uuid()) ORDER BY timestamp DESC, id DESC LIMIT 5) x")).scalar())
db.close()
PY

  step "Render retention: vypnuto, dry-run OK, --apply odmítnuto"
  OUT="$("${DC[@]}" exec -T backend python -m app.ops_cli render-retention)"; rc=$?; echo "$OUT"
  expect_rc 0 $rc "render-retention dry-run"
  echo "$OUT" | grep -q '"enabled": false' && pass "retention enabled=false" || fail "retention není vypnutá"
  echo "$OUT" | grep -q '"mode": "dry-run"' && pass "retention mode=dry-run" || fail "retention není dry-run"
  OUT="$("${DC[@]}" exec -T backend python -m app.ops_cli render-retention --apply)"; rc=$?; echo "$OUT"
  expect_rc 1 $rc "render-retention --apply odmítnuto"

  step "Migrace e2f3a4b5c6d7: downgrade -> indexy pryč -> upgrade -> indexy valid"
  "${DC[@]}" run --rm migrate alembic downgrade d1e2f3a4b5c6 2>&1 | grep -E "Running|ERROR"; expect_rc 0 "${PIPESTATUS[0]}" "alembic downgrade d1e2f3a4b5c6"
  N="$(psql_owner <<'SQL'
SELECT count(*) FROM pg_class WHERE relname IN ('ix_audit_logs_tenant_timestamp_id', 'ix_audit_logs_tenant_action_timestamp',
  'ix_audit_logs_tenant_entity_timestamp', 'ix_products_name_trgm', 'ix_products_ean_trgm', 'ix_products_sku_trgm', 'ix_products_tenant_name');
SQL
)"; echo "PERF-2D indexy po downgrade: $N"; [ "$N" = "0" ] && pass "downgrade odstranil 7 indexů" || fail "po downgrade zbylo $N indexů"
  "${DC[@]}" run --rm migrate 2>&1 | grep -E "Running|ERROR|db-roles:" ; expect_rc 0 "${PIPESTATUS[0]}" "alembic upgrade head + db-roles"
  N="$(psql_owner <<'SQL'
SELECT count(*) FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid WHERE i.indisvalid AND c.relname IN ('ix_audit_logs_tenant_timestamp_id', 'ix_audit_logs_tenant_action_timestamp',
  'ix_audit_logs_tenant_entity_timestamp', 'ix_products_name_trgm', 'ix_products_ean_trgm', 'ix_products_sku_trgm', 'ix_products_tenant_name');
SELECT version_num FROM alembic_version;
SQL
)"; echo "$N"; [ "$(echo "$N" | tr '\n' ' ')" = "7 $EXPECTED_HEAD " ] && pass "re-upgrade: 7 validních indexů, head $EXPECTED_HEAD" || fail "re-upgrade: $N"
  finish
  ;;

verify)
  SINCE="$(cat "$STATE_DIR/since.txt")"; WAIT="${3:-3900}"
  step "ops verify --since $SINCE --wait $WAIT --require-task-runs (automatické beat běhy)"
  "${DC[@]}" exec -T backend python -m app.ops_cli verify --since "$SINCE" --wait "$WAIT" --require-task-runs; rc=$?
  expect_rc 0 $rc "ops verify"
  step "periodic_task_runs (owner, psql stdin)"
  psql_owner <<'SQL'; expect_rc 0 $? "psql periodic_task_runs"
SELECT task_name, last_started_at, last_succeeded_at, last_failed_at, last_duration_ms, left(coalesce(last_result::text, ''), 100)
FROM periodic_task_runs ORDER BY task_name;
SQL
  step "důkaz automatického běhu hodinového tasku: beat log + worker log (fronta celery)"
  BEAT="$("${DC[@]}" logs --no-color celery_beat 2>&1 | grep -E 'cleanup-refresh-sessions-hourly|cleanup_refresh_sessions' | grep -iE 'Sending due task' | tail -3)"
  echo "$BEAT"; [ -n "$BEAT" ] && pass "beat odeslal cleanup-refresh-sessions-hourly" || fail "beat log neobsahuje odeslání hodinového tasku"
  WRK="$("${DC[@]}" logs --no-color celery_worker 2>&1 | grep 'cleanup_refresh_sessions' | grep -E 'received|succeeded' | tail -4)"
  echo "$WRK"; echo "$WRK" | grep -q "succeeded" && pass "celery_worker (fronta celery) task provedl úspěšně" || fail "worker log bez úspěšného běhu"
  finish
  ;;

manual)
  step "RUČNÍ spuštění cleanup_refresh_sessions (oddělené od ověření beat plánování)"
  py_backend <<'PY'; expect_rc 0 $? "manual trigger + evidence"
import sys, time
from datetime import datetime, timezone
from sqlalchemy import text
from app.db.session import SessionLocal
from app.worker import celery_app
t0 = datetime.now(timezone.utc)
r = celery_app.send_task("app.worker.cleanup_refresh_sessions")
print("manual result:", r.get(timeout=60), "task_id:", r.id)
time.sleep(2)
db = SessionLocal()
row = db.execute(text("SELECT task_name, last_started_at, last_succeeded_at, last_task_id FROM periodic_task_runs "
                      "WHERE last_task_id = :tid"), {"tid": r.id}).first()
db.close()
print("periodic_task_runs row for manual task_id:", row)
sys.exit(0 if row is not None and row.last_succeeded_at is not None and row.last_started_at >= t0 else 1)
PY
  finish
  ;;

recovery)
  step "worker recovery: stop updates worker -> zpráva čeká ve frontě -> start -> fronta vyprázdněna"
  "${DC[@]}" stop celery_worker_updates 2>&1 | tail -1
  py_backend <<'PY'; expect_rc 0 $? "zpráva zůstává ve frontě updates při výpadku workeru"
import sys, uuid, redis
from app.core.config import settings
from app.worker import celery_app
celery_app.send_task("app.worker.process_esl_update_items", args=[[[str(uuid.uuid4()), str(uuid.uuid4())]], None])
n = redis.Redis.from_url(settings.CELERY_BROKER_URL).llen("updates")
print("updates queue len while worker down:", n)
sys.exit(0 if n >= 1 else 1)
PY
  "${DC[@]}" start celery_worker_updates 2>&1 | tail -1
  py_backend <<'PY'; expect_rc 0 $? "po restartu workeru je fronta updates zpracována"
import sys, time, redis
from app.core.config import settings
r = redis.Redis.from_url(settings.CELERY_BROKER_URL)
for _ in range(60):
    n = r.llen("updates")
    if n == 0:
        break
    time.sleep(1)
print("updates queue len after restart:", n)
sys.exit(0 if n == 0 else 1)
PY
  step "stale-QUEUED redispatch přes skutečnou frontu celery"
  py_backend <<'PY'; expect_rc 0 $? "redispatch_stale_queued_items"
import sys
from app.worker import celery_app
res = celery_app.send_task("app.worker.redispatch_stale_queued_items").get(timeout=60)
print("redispatch result:", res)
sys.exit(0 if isinstance(res, dict) and res.get("errors") == 0 else 1)
PY
  finish
  ;;

down)
  "${DC[@]}" down -v --remove-orphans 2>&1 | tail -2
  ;;
*) echo "neznámý příkaz: $CMD"; exit 2 ;;
esac
