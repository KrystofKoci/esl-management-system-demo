"""
PERF-2A: distribuovaný singleton lock pro dlouhé periodické tasky (poll_device_states).

Redis ownership-token lock (ne PostgreSQL advisory lock):
- advisory lock je vázaný na DB session — držel by po celý poll jedno vyhrazené DB spojení
  navíc (connection budget) a u ZASEKNUTÉHO (ne spadlého) workeru by nikdy nevypršel;
- Redis je pro workery/beat už tvrdá závislost (broker, simulator, rate limit, beat heartbeat).

Bezpečnost:
- acquire = `SET key token NX PX ttl` — atomické, token = náhodný identifikátor TÉTO instance;
- extend / release = Lua compare-and-(pexpire|del): cizí (novější) vlastník se nikdy nesmaže
  ani neprodlouží, i když náš lock mezitím vypršel a převzal ho jiný worker;
- spadlý/zaseknutý vlastník přestane lock prodlužovat → po TTL vyprší (žádný trvalý lockout);
- držitel lock průběžně prodlužuje (`extend`) — pokud prodloužení selže (lock ztracen), MUSÍ
  práci ukončit, jinak by mohl běžet souběžně s novým vlastníkem.
"""
from __future__ import annotations

import functools
import logging
import secrets

logger = logging.getLogger(__name__)

_EXTEND = """
if redis.call('get', KEYS[1]) == ARGV[1] then
  return redis.call('pexpire', KEYS[1], ARGV[2])
end
return 0
"""

_RELEASE = """
if redis.call('get', KEYS[1]) == ARGV[1] then
  return redis.call('del', KEYS[1])
end
return 0
"""

KEY_PREFIX = "esl:lock:task:"


class TaskLock:
    def __init__(self, client, name: str, *, ttl_seconds: int):
        self.client = client
        self.name = name
        self.key = f"{KEY_PREFIX}{name}"
        self.ttl_ms = int(ttl_seconds * 1000)
        self.token = secrets.token_hex(16)
        self.acquired = False

    def acquire(self) -> bool:
        self.acquired = bool(self.client.set(self.key, self.token, nx=True, px=self.ttl_ms))
        return self.acquired

    def extend(self) -> bool:
        """Prodlouží TTL jen pokud lock stále patří této instanci. False = lock ztracen."""
        if not self.acquired:
            return False
        ok = bool(self.client.eval(_EXTEND, 1, self.key, self.token, self.ttl_ms))
        if not ok:
            self.acquired = False
        return ok

    def release(self) -> bool:
        """Smaže lock jen pokud patří této instanci (nikdy cizí/novější lock)."""
        if not self.acquired:
            return False
        self.acquired = False
        return bool(self.client.eval(_RELEASE, 1, self.key, self.token))

    def holder_ttl_ms(self) -> int:
        """Zbývající TTL aktuálního držitele (-2 = žádný lock) — jen pro log/diagnostiku."""
        return int(self.client.pttl(self.key))


def singleton(name: str, *, ttl_seconds: int):
    """
    8A-SCALE-1G (ADR 8A-SCALE-1G/3): nejvýš JEDEN běh periodické úlohy v celém nasazení. Běh, který najde lock
    předchozího (ještě neskončeného) běhu, nic nedělá, zaloguje `periodic_task_skipped_overlap` a vrátí
    `{"skipped": "overlap"}` (celery_observability ho zapíše jako přeskočený, ne úspěšný). Nedostupný Redis = běh se
    přeskočí (`lock_unavailable`) — bez ověřitelného zámku by mohl běžet souběžně. TTL je pojistka pro spadlý worker
    (lock nikdo neuvolní); musí být delší než nejdelší očekávaný běh.
    """
    def wrap(fn):
        @functools.wraps(fn)
        def run(*args, **kwargs):
            from app.services.ops_service import get_redis_client

            lock = TaskLock(get_redis_client(), name, ttl_seconds=ttl_seconds)
            try:
                acquired = lock.acquire()
            except Exception:  # noqa: BLE001
                logger.exception("periodic_task_lock_unavailable", extra={"task": name})
                return {"skipped": "lock_unavailable", "errors": 1}
            if not acquired:
                ttl = None
                try:
                    ttl = lock.holder_ttl_ms()
                except Exception:  # noqa: BLE001
                    pass
                logger.warning("periodic_task_skipped_overlap", extra={"task": name, "lock_ttl_ms": ttl})
                return {"skipped": "overlap"}
            try:
                return fn(*args, **kwargs)
            finally:
                try:
                    lock.release()
                except Exception:  # noqa: BLE001 — lock vyprší sám po TTL
                    logger.exception("periodic_task_lock_release_failed", extra={"task": name})
        return run
    return wrap
