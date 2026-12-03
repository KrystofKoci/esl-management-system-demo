"""
SEC-PROD-2: Redis rate limiter pro /api/auth/login a /api/auth/refresh.

Algoritmus: fixed-window čítač na klíč. Inkrement + nastavení TTL běží ATOMICKY
v jednom Lua skriptu (INCR, EXPIRE jen při prvním zásahu okna, oprava chybějícího
TTL), takže je správný i při souběhu více uvicorn workerů / backend instancí —
všechny sdílí stejný Redis (settings.REDIS_URL). Žádný process-local stav.

Klíče (nikdy neobsahují heslo, token ani e-mail v čitelné podobě):
    rl:login:ip:<ip>:all        všechny pokusy z IP              (CPU/bcrypt ochrana)
    rl:login:ip:<ip>:fail       neúspěšné pokusy z IP            (credential stuffing)
    rl:login:acct:<hmac>        neúspěšné pokusy na (tenant, e-mail) — HMAC-SHA256 se serverovým
                                klíčem, takže z Redis nejde zpětně odhadnout e-mail
    rl:refresh:ip:<ip>:all      všechny refresh pokusy z IP
    rl:refresh:ip:<ip>:fail     neplatné refresh tokeny z IP     (generování náhodných tokenů)
    rl:refresh:user:<user_id>   refresh s platným tokenem na uživatele (replay ukradeného tokenu)
TTL každého klíče = délka okna (nastaví se při prvním zásahu).

Client IP: výhradně `request.client.host`. X-Forwarded-For se v aplikaci NIKDY nečte —
přepis klientské adresy dělá jen uvicorn ProxyHeadersMiddleware (`--proxy-headers`) a jen
pro peer v FORWARDED_ALLOW_IPS (production: statická IP Caddy, DEPLOY-2). Caddy příchozí
X-Forwarded-For od klienta nepřebírá (nemá `trusted_proxies`), nastaví skutečnou adresu.
Přímý request na backend s podvrženým X-Forwarded-For tedy IP nezmění.

Výpadek Redis (rozhodnutí: FAIL OPEN, konfigurovatelné RATE_LIMIT_FAIL_OPEN):
Redis je v tomto systému i Celery broker — jeho výpadek už degraduje aplikaci; zablokovat
kvůli tomu navíc VŠECHNA přihlášení (fail closed) by z krátkého výpadku Redisu udělalo
úplný výpadek přihlašování pro všechny tenanty. Při fail open zůstává ochrana bcrypt
(~0.2 s/pokus/CPU) a každý takový request se loguje jako ERROR `rate_limiter_unavailable`
(alerting). Kdo preferuje ochranu před dostupností, nastaví RATE_LIMIT_FAIL_OPEN=false
-> 503 "Přihlášení je dočasně nedostupné".
"""
from __future__ import annotations

import hashlib
import hmac
import logging
from dataclasses import dataclass

from app.core.config import settings

logger = logging.getLogger("app.security")

_HIT_SCRIPT = """
local c = redis.call('INCR', KEYS[1])
if c == 1 then
  redis.call('EXPIRE', KEYS[1], ARGV[1])
end
local ttl = redis.call('TTL', KEYS[1])
if ttl < 0 then
  redis.call('EXPIRE', KEYS[1], ARGV[1])
  ttl = tonumber(ARGV[1])
end
return {c, ttl}
"""

_client = None
_hit = None


class RateLimiterUnavailable(RuntimeError):
    """Redis nedostupný a RATE_LIMIT_FAIL_OPEN=false."""


@dataclass(frozen=True)
class Decision:
    allowed: bool
    count: int = 0
    retry_after: int = 0


def _redis():
    global _client, _hit
    if _client is None:
        import redis as redis_lib

        # Krátké timeouty: výpadek Redis nesmí login zdržet o sekundy.
        _client = redis_lib.Redis.from_url(settings.REDIS_URL, socket_timeout=0.5, socket_connect_timeout=0.5)
        _hit = _client.register_script(_HIT_SCRIPT)
    return _client, _hit


def reset_client_for_tests() -> None:
    global _client, _hit
    _client = None
    _hit = None


def _unavailable(op: str, exc: Exception) -> Decision:
    logger.error("rate_limiter_unavailable", extra={"operation": op, "error": type(exc).__name__,
                                                    "fail_open": settings.RATE_LIMIT_FAIL_OPEN})
    if settings.RATE_LIMIT_FAIL_OPEN:
        return Decision(allowed=True)
    raise RateLimiterUnavailable(op)


def account_key(tenant_slug: str, email: str) -> str:
    """HMAC normalizovaného (tenant, e-mail) — stejný klíč pro existující i neexistující účet."""
    normalized = f"{tenant_slug.strip().lower()}|{email.strip().lower()}".encode("utf-8")
    digest = hmac.new(settings.JWT_SECRET_KEY.encode("utf-8"), normalized, hashlib.sha256).hexdigest()
    return f"rl:login:acct:{digest[:32]}"


def email_fingerprint(email: str) -> str:
    """Bezpečná reprezentace e-mailu pro log (nevratná, stabilní pro korelaci)."""
    return hmac.new(settings.JWT_SECRET_KEY.encode("utf-8"), email.strip().lower().encode("utf-8"),
                    hashlib.sha256).hexdigest()[:16]


def hit(key: str, limit: int, window: int) -> Decision:
    """Atomicky započítá pokus. allowed=False, pokud počet PŘEKROČIL limit."""
    if not settings.RATE_LIMIT_ENABLED:
        return Decision(allowed=True)
    try:
        _, script = _redis()
        count, ttl = script(keys=[key], args=[int(window)])
    except Exception as exc:  # noqa: BLE001 — redis/connection chyby
        return _unavailable("hit", exc)
    return Decision(allowed=int(count) <= limit, count=int(count), retry_after=max(int(ttl), 1))


def peek(key: str, limit: int) -> Decision:
    """Bez inkrementu: je klíč už na/nad limitem (blokováno)?"""
    if not settings.RATE_LIMIT_ENABLED:
        return Decision(allowed=True)
    try:
        client, _ = _redis()
        pipe = client.pipeline()
        pipe.get(key)
        pipe.ttl(key)
        raw, ttl = pipe.execute()
    except Exception as exc:  # noqa: BLE001
        return _unavailable("peek", exc)
    count = int(raw) if raw is not None else 0
    return Decision(allowed=count < limit, count=count, retry_after=max(int(ttl), 1) if count else 0)


def reset(key: str) -> None:
    if not settings.RATE_LIMIT_ENABLED:
        return
    try:
        client, _ = _redis()
        client.delete(key)
    except Exception as exc:  # noqa: BLE001 — reset je best-effort (klíč stejně vyprší)
        logger.warning("rate_limiter_reset_failed", extra={"error": type(exc).__name__})
