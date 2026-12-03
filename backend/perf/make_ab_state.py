"""
8A-2B-8P: deterministický generátor stavu pro A/B měření (data pro šablonu + snímek simulátoru v Redis).

    python -m perf.make_ab_state [--devices 2000] [--seed 42] [--events 2000] [--audit 5000] [--job-history 3]

Volá ho `scripts/perf/ab.sh state P` (kód varianty P na /app, prázdná `esl_bench` na jejím Alembic head). Udělá
`perf.seed --reset` se zadanými parametry, uloží stav simulátoru (`hotpath_ab --redis save` -> BENCH_STATE_DIR) a
zapíše `manifest.json`: parametry, počty řádků, topologii a otisk struktury. Otisk nezávisí na čase běhu — dva běhy
se stejnými parametry dávají stejný `structure_sha256`. Výchozí parametry = data, nad kterými se měřilo 8A-2B-8.
Guard perf/guard.py platí beze změny (jen izolovaný stack esl-bench).
"""
import argparse
import hashlib
import json
import os
import sys
from collections import Counter
from datetime import datetime, timezone

from sqlalchemy import text

from perf import guard, seed
from perf.hotpath_ab import redis_snapshot

COUNTED = ("tenants", "stores", "esl_provider_connections", "gateways", "esl_devices", "products", "system_events",
           "audit_logs", "esl_update_jobs", "esl_update_job_items")
_VOLATILE = ("last_seen", "confirmed_at")   # čas běhu seedu; do otisku struktury nepatří
_DEVICES = ("SELECT id, hardware_id, tenant_id, store_id, gateway_id, provider_connection_id, status, sync_status, "
            "desired_price, actual_price FROM esl_devices ORDER BY id")


def simulator_state() -> dict:
    """Stav simulátoru v bench Redis bez polí závislých na čase běhu."""
    import redis

    from app.core.config import settings

    client = redis.Redis.from_url(settings.REDIS_URL)
    state = {}
    for key in client.scan_iter(match="esl:simulator:*", count=5000):
        raw = client.get(key).decode()
        try:
            value = json.loads(raw)
        except ValueError:
            value = raw
        if isinstance(value, dict):
            value = {name: item for name, item in value.items() if name not in _VOLATILE}
        state[key.decode()] = value
    return state


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="8A-2B-8P: stav pro A/B měření (jen izolovaný stack esl-bench)")
    parser.add_argument("--devices", type=int, default=2000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--events", type=int, default=2000)
    parser.add_argument("--audit", type=int, default=5000)
    parser.add_argument("--job-history", type=int, default=3)
    args = parser.parse_args(argv)

    guard.enforce()
    code = seed.main(["--reset", "--devices", str(args.devices), "--seed", str(args.seed), "--events", str(args.events),
                      "--audit", str(args.audit), "--job-history", str(args.job_history)])
    if code:
        return code
    redis_snapshot("save")

    from app.db.session import SessionLocal

    db = SessionLocal()
    try:
        guard.enforce(db)
        counts = {table: db.execute(text(f"SELECT count(*) FROM {table}")).scalar() for table in COUNTED}
        devices = [[str(value) for value in row] for row in db.execute(text(_DEVICES))]
        revision = db.execute(text("SELECT version_num FROM alembic_version")).scalar()
    finally:
        db.close()
    simulator = simulator_state()
    structure = json.dumps({"devices": devices, "simulator": simulator}, sort_keys=True)
    manifest = {
        "params": vars(args), "alembic_revision": revision, "counts": counts,
        "devices_by_status": dict(sorted(Counter(f"{row[6]}/{row[7]}" for row in devices).items())),
        "simulator_keys": len(simulator), "structure_sha256": hashlib.sha256(structure.encode()).hexdigest(),
        "generated_at": datetime.now(timezone.utc).isoformat(),
    }
    path = os.path.join(os.environ.get("BENCH_STATE_DIR", "/state"), "manifest.json")
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(manifest, handle, indent=1)
    print("[ab-state] " + json.dumps(manifest), flush=True)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except guard.BenchRefused as exc:
        print(str(exc), file=sys.stderr)
        sys.exit(3)
