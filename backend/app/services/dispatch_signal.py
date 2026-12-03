"""
8A-SCALE-1F (ADR 8A-SCALE-1F/1): signál "DOPLŇ" — uvolněný slot rozpočtu se má obsadit hned, ne až dalším tickem.

    executor doběhl (jakýkoli výsledek)  ┐
    část dávky připravila operaci        ├─>  request_refill(skupina)  ─>  úloha refill_dispatch(skupina) ve frontě `dispatch`
    přímé provedení bylo odloženo        ┘

SLUČOVÁNÍ: signály jedné skupiny rozpočtu (provider connection) se slučují přes Redis `SET NX PX` — nejvýš jedno
doplnění za HW_DISPATCH_REFILL_INTERVAL_MS na skupinu, ať doběhne kolik chce operací. Doplnění samo obsadí VŠECHNY
volné sloty (běžný férový výběr), takže sloučený signál nic neztratí; slot uvolněný těsně po něm obsadí další signál.

NENÍ TO PRAVDA O STAVU. Redis tu nic nerozhoduje: ztracený signál, výpadek Redisu i vypnutí (HW_DISPATCH_REFILL_ENABLED)
znamenají jen to, že slot doplní až tick dispatcheru (pojistka, beze změny). Rozpočty hlídá PostgreSQL pod zámkem
rozpočtů. Signál se proto nikdy neopakuje, nečeká a jeho chyba nesmí zdržet executor: krátký timeout a po selhání
se na pár sekund vůbec nezkouší.
"""
import logging
import threading
import time
import uuid

import redis

from app.core.config import settings

logger = logging.getLogger(__name__)

_KEY = "esl:dispatch:refill:{group}"
_BACKOFF_SECONDS = 5.0           # po chybě Redisu / brokeru: jak dlouho se signál ani nezkouší (pojistkou je tick)
_lock = threading.Lock()
_client: "redis.Redis | None" = None
_muted_until = 0.0


def _redis() -> "redis.Redis":
    global _client
    if _client is None:
        with _lock:
            if _client is None:
                _client = redis.Redis.from_url(settings.REDIS_URL, socket_timeout=0.3, socket_connect_timeout=0.3)
    return _client


def enabled() -> bool:
    """Signál má smysl jen tam, kde fyzické kroky provádí worker (režim async) — v režimu inline (pytest) žádná
    fronta není a tick volá test sám."""
    return settings.HW_DISPATCH_REFILL_ENABLED and settings.ESL_UPDATE_DISPATCH == "async"


def request_refill(group_id: "uuid.UUID | str | None") -> bool:
    """Požádá o doplnění slotů skupiny. True = úloha doplnění byla zařazena; False = sloučeno s jiným signálem,
    vypnuto, nebo to právě nejde (pak slot doplní tick). Nikdy nevyhazuje výjimku a neblokuje déle než ~0,3 s."""
    global _muted_until
    if group_id is None or not enabled() or time.monotonic() < _muted_until:
        return False
    try:
        if not _redis().set(_KEY.format(group=group_id), "1", nx=True, px=int(settings.HW_DISPATCH_REFILL_INTERVAL_MS)):
            return False
        from app.worker import enqueue_refill
        enqueue_refill(str(group_id))
        return True
    except Exception:  # noqa: BLE001 — signál je jen urychlení; pravdou je PostgreSQL a pojistkou tick
        _muted_until = time.monotonic() + _BACKOFF_SECONDS
        logger.warning("hardware_dispatch_refill_signal_failed", extra={"group_id": str(group_id)}, exc_info=True)
        return False
