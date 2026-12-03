"""
8A-2B-9: úklid stavu simulátoru v DEV Redisu — smaže stav zařízení / prodejen / gateway, které v DB neexistují.
Jen DEV — nikdy produkce, nikdy bench / test / E2E.

    docker compose exec -T backend python - --dry-run < scripts/dev_simulator_gc.py
    docker compose exec -T backend python - --apply   < scripts/dev_simulator_gc.py

Simulátor drží stav virtuálních zařízení v Redis (app/adapters/esl/simulator.py). Smazáním zařízení z DB (úklid
testovacích tenantů v 8A-2B-8P) jeho klíče v Redis zůstaly. Skript projde VÝHRADNĚ jmenný prostor `esl:simulator:*`
a rozhodne podle DB:

    esl:simulator:conn:<connection>:device:<hardware_id>     zůstává, když zařízení (connection, hardware_id) existuje
    esl:simulator:conn:<connection>:store:<store>:offline    zůstává, když existuje prodejna i connection
    esl:simulator:conn:<connection>:gateway:<gateway>:...    zůstává, když existuje gateway
    esl:simulator:hw-index:<hardware_id>                     zůstává, když existuje zařízení s tímto hardware_id
    esl:simulator:device:<hardware_id>   (legacy)            zůstává, když existuje zařízení s tímto hardware_id
    cokoliv jiného pod esl:simulator:*                       zůstává (neznámý tvar se nemaže) a vypíše se

--dry-run   Jen čte: počty klíčů po třídách (zůstává / smazat) a kontrolu, že každé zařízení z DB svůj stav má.
--apply     Smaže přesně klíče určené stejným pravidlem. Před a po porovná otisk VŠECH ponechaných klíčů (klíč +
            hodnota) — stav živých zařízení se nesmí změnit; jinak končí chybou. Idempotentní: druhý běh nesmaže nic.

Při --apply mají být zastavené celery_worker a celery_beat (poll mění `last_seen` ponechaných zařízení a kontrola
otisku by to hlásila jako změnu).

Pojistky (fail closed): ENVIRONMENT=development, databáze `esl_management` na hostu `db`, Redis na hostu `redis`.
Klíče mimo `esl:simulator:*` (Celery, rate limit, zámky) se nečtou ani nemažou.
"""
import argparse
import hashlib
import re
import sys
from datetime import datetime, timezone
from urllib.parse import urlsplit

import redis
from sqlalchemy import text
from sqlalchemy.engine import make_url

from app.core.config import settings
from app.db.session import engine

NAMESPACE = "esl:simulator:"
UUID = r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
PATTERNS = (
    ("device", re.compile(rf"^esl:simulator:conn:({UUID}):device:(.+)$")),
    ("store-flag", re.compile(rf"^esl:simulator:conn:({UUID}):store:({UUID}):offline$")),
    ("gateway-flag", re.compile(rf"^esl:simulator:conn:({UUID}):gateway:({UUID}):(?:offline|latency_ms)$")),
    ("hw-index", re.compile(r"^esl:simulator:hw-index:(.+)$")),
    ("legacy-device", re.compile(r"^esl:simulator:device:(.+)$")),
)
BATCH = 1000


def say(message: str = "") -> None:
    print(f"[sim-gc] {message}" if message else "", flush=True)


def refuse(message: str) -> None:
    print(f"[sim-gc] ODMÍTNUTO: {message}", file=sys.stderr, flush=True)
    sys.exit(3)


def load_database() -> dict:
    with engine.connect() as conn:
        devices = conn.execute(text("SELECT provider_connection_id::text, hardware_id FROM esl_devices")).all()
        known = {
            "devices": {(connection, hardware_id) for connection, hardware_id in devices if connection is not None},
            "hardware_ids": {hardware_id for _connection, hardware_id in devices},
            "stores": {row[0] for row in conn.execute(text("SELECT id::text FROM stores"))},
            "gateways": {row[0] for row in conn.execute(text("SELECT id::text FROM gateways"))},
            "connections": {row[0] for row in conn.execute(text("SELECT id::text FROM esl_provider_connections"))},
            "device_rows": len(devices),
        }
        conn.rollback()
    return known


def classify(key: str, known: dict) -> tuple[str, bool]:
    """(třída klíče, zůstává?)"""
    for name, pattern in PATTERNS:
        match = pattern.match(key)
        if match is None:
            continue
        if name == "device":
            return name, (match.group(1), match.group(2)) in known["devices"]
        if name == "store-flag":
            return name, match.group(1) in known["connections"] and match.group(2) in known["stores"]
        if name == "gateway-flag":
            return name, match.group(2) in known["gateways"]
        return name, match.group(1) in known["hardware_ids"]
    return "unknown", True


def scan(client, known: dict) -> tuple[dict, list, list]:
    counts: dict = {}
    keep, drop = [], []
    for key in client.scan_iter(match=f"{NAMESPACE}*", count=BATCH):
        name, stays = classify(key, known)
        bucket = counts.setdefault(name, {"keep": 0, "delete": 0})
        bucket["keep" if stays else "delete"] += 1
        (keep if stays else drop).append(key)
    return counts, sorted(keep), sorted(drop)


def fingerprint(client, keys: list) -> str:
    """Otisk (klíč + hodnota) všech zadaných klíčů — pořadí je dané seřazením klíčů."""
    digest = hashlib.sha256()
    for start in range(0, len(keys), BATCH):
        chunk = keys[start:start + BATCH]
        for key, value in zip(chunk, client.mget(chunk)):
            digest.update(key.encode())
            digest.update(b"\0")
            digest.update((value if value is not None else "<missing>").encode())
            digest.update(b"\0")
    return digest.hexdigest()


def report(counts: dict, keep: list, drop: list) -> None:
    say(f"{'třída':16s} {'zůstává':>9s} {'smazat':>9s}")
    for name in sorted(counts):
        say(f"{name:16s} {counts[name]['keep']:9d} {counts[name]['delete']:9d}")
    say(f"{'CELKEM':16s} {len(keep):9d} {len(drop):9d}")


def main() -> int:
    parser = argparse.ArgumentParser(description="8A-2B-9: úklid stavu simulátoru v DEV Redisu")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--dry-run", action="store_true")
    mode.add_argument("--apply", action="store_true")
    args = parser.parse_args()

    url, redis_url = make_url(settings.DATABASE_URL), urlsplit(settings.REDIS_URL)
    if settings.ENVIRONMENT.strip().lower() != "development" or url.host != "db" or url.database != "esl_management":
        refuse(f"jen DEV (ENVIRONMENT=development, db/esl_management); je {settings.ENVIRONMENT}, {url.host}/{url.database}")
    if redis_url.hostname != "redis":
        refuse(f"jen DEV Redis (host redis); je {redis_url.hostname}")
    say(f"režim: {'APPLY' if args.apply else 'DRY-RUN (jen čtení)'}   databáze: {url.host}/{url.database}   "
        f"redis: {redis_url.hostname}{redis_url.path}   čas: {datetime.now(timezone.utc).isoformat(timespec='seconds')}")

    client = redis.Redis.from_url(settings.REDIS_URL, decode_responses=True)
    known = load_database()
    say(f"DB: zařízení {known['device_rows']} (s connection {len(known['devices'])}), prodejny {len(known['stores'])}, "
        f"gateway {len(known['gateways'])}, connection {len(known['connections'])}")
    say(f"Redis: klíčů celkem {client.dbsize()} (mimo {NAMESPACE}* se nic nečte ani nemaže)")

    counts, keep, drop = scan(client, known)
    report(counts, keep, drop)
    kept = set(keep)
    with_state = sum(1 for connection, hardware_id in known["devices"]
                     if f"{NAMESPACE}conn:{connection}:device:{hardware_id}" in kept)
    say(f"zařízení z DB se stavem v simulátoru: {with_state} z {len(known['devices'])} (zbylá stav ještě nemají — vznikne prvním příkazem)")
    kept_before = fingerprint(client, keep)
    say(f"otisk ponechaných klíčů (sha256 klíč+hodnota, {len(keep)} klíčů): {kept_before}")
    say(f"sha256 seznamu klíčů k smazání: {hashlib.sha256(chr(10).join(drop).encode()).hexdigest()}")

    if args.dry_run:
        say("DRY-RUN: nic se nezměnilo")
        return 0

    deleted = 0
    for start in range(0, len(drop), BATCH):
        deleted += client.delete(*drop[start:start + BATCH])
    say(f"DELETE: smazáno {deleted} klíčů (určeno ke smazání {len(drop)})")

    counts_after, keep_after, drop_after = scan(client, load_database())
    report(counts_after, keep_after, drop_after)
    kept_after = fingerprint(client, keep)
    say(f"Redis: klíčů celkem {client.dbsize()}")
    say(f"otisk ponechaných klíčů po úklidu: {kept_after}")
    if deleted != len(drop) or drop_after or keep_after != keep or kept_after != kept_before:
        refuse(f"kontrola po úklidu neprošla: smazáno {deleted}/{len(drop)}, zbývá ke smazání {len(drop_after)}, "
               f"ponechané klíče {'beze změny' if keep_after == keep else 'ZMĚNĚNY'}, "
               f"otisk {'shodný' if kept_after == kept_before else 'JINÝ'}")
    say(f"HOTOVO: smazáno {deleted} klíčů, ponecháno {len(keep)} beze změny (otisk shodný)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
