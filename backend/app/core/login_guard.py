"""
8A-2B-12A: ochrana proti hádání hesel nad rámec čítačů SEC-PROD-2 (app/core/rate_limit.py).

ROSTOUCÍ ZPOŽDĚNÍ — po `LOGIN_DELAY_AFTER_FAILURES` neúspěších v řadě musí další pokus počkat
`LOGIN_DELAY_BASE_SECONDS * 2^(n - práh)` sekund (nejvýš `LOGIN_DELAY_MAX_SECONDS`); pokus dřív = 429 s Retry-After
a heslo se VŮBEC neověřuje (útočník z rychlejšího zkoušení nic nezíská).
ESKALUJÍCÍ ZABLOKOVÁNÍ — když čítač účtu dosáhne `LOGIN_RATE_LIMIT_ACCOUNT_MAX`, účet je zablokovaný na okno účtu;
každé další zablokování během 24 h trvá dvakrát déle (nejvýš `LOGIN_LOCKOUT_MAX_SECONDS`).

Klíč je vždy (tenant, e-mail) z požadavku — stejné chování pro existující i neexistující účet, takže odpověď
neprozradí, zda účet existuje. Stav je v Redisu (sdílený mezi instancemi); při výpadku Redisu platí politika
RATE_LIMIT_FAIL_OPEN jako u ostatních limitů.
"""
from dataclasses import dataclass

from app.core import rate_limit as rl
from app.core.config import settings

STRIKE_WINDOW_SECONDS = 86_400


@dataclass
class Guard:
    allowed: bool
    retry_after: int = 0
    reason: str | None = None            # "delay" | "locked"


def _keys(account_key: str) -> tuple[str, str, str]:
    return f"{account_key}:delay", f"{account_key}:lock", f"{account_key}:strikes"


def check(account_key: str) -> Guard:
    """Smí se pokus o přihlášení vůbec vyhodnotit? (Volá se PŘED ověřením hesla.)"""
    if not settings.RATE_LIMIT_ENABLED:
        return Guard(True)
    delay_key, lock_key, _ = _keys(account_key)
    try:
        client, _ = rl._redis()
        pipe = client.pipeline()
        pipe.pttl(lock_key)
        pipe.pttl(delay_key)
        locked, delayed = pipe.execute()
    except Exception as exc:  # noqa: BLE001
        decision = rl._unavailable("login_guard_check", exc)
        return Guard(decision.allowed, decision.retry_after)
    if locked and locked > 0:
        return Guard(False, max(1, -(-locked // 1000)), "locked")
    if delayed and delayed > 0:
        return Guard(False, max(1, -(-delayed // 1000)), "delay")
    return Guard(True)


def failure(account_key: str, failures: int) -> Guard:
    """Zapíše důsledek neúspěchu č. `failures` (čítač účtu po započtení). Vrací zablokování, pokud právě nastalo."""
    if not settings.RATE_LIMIT_ENABLED:
        return Guard(True)
    delay_key, lock_key, strikes_key = _keys(account_key)
    try:
        client, _ = rl._redis()
        if failures >= settings.LOGIN_RATE_LIMIT_ACCOUNT_MAX:
            strikes = client.incr(strikes_key)
            client.expire(strikes_key, STRIKE_WINDOW_SECONDS)
            seconds = min(settings.LOGIN_RATE_LIMIT_ACCOUNT_WINDOW_SECONDS * 2 ** (int(strikes) - 1), settings.LOGIN_LOCKOUT_MAX_SECONDS)
            client.set(lock_key, "1", ex=int(seconds))
            return Guard(False, int(seconds), "locked")
        over = failures - settings.LOGIN_DELAY_AFTER_FAILURES
        if over >= 0 and settings.LOGIN_DELAY_BASE_SECONDS > 0:
            seconds = min(settings.LOGIN_DELAY_BASE_SECONDS * 2 ** over, settings.LOGIN_DELAY_MAX_SECONDS)
            client.set(delay_key, "1", px=max(1, int(seconds * 1000)))
            return Guard(True, int(-(-seconds // 1)), "delay")
    except Exception as exc:  # noqa: BLE001
        rl._unavailable("login_guard_failure", exc)
    return Guard(True)


def success(account_key: str) -> None:
    """Úspěšné přihlášení ruší zpoždění (zablokování ani počet zablokování za 24 h se nemaže — to řeší čas)."""
    if not settings.RATE_LIMIT_ENABLED:
        return
    try:
        client, _ = rl._redis()
        client.delete(_keys(account_key)[0])
    except Exception as exc:  # noqa: BLE001
        rl._unavailable("login_guard_success", exc)
