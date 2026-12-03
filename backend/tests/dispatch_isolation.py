"""
8A-SCALE-2F (dokončení oprav testů) — izolace testů od globálního světa dispatcheru.

Tick dispatcheru (`dispatch_hardware_operations`, `recover_hardware_operations`) i recovery sweep procházejí VŠECHNY
tenanty a sdílejí globální rozpočty; conftest vyprázdní DB jen na začátku session (`tests/conftest.py:_create_schema`).
Test, který tvrdí přesné počty z globálního ticku, proto musí začínat bez stavu jiných testů:

- žádné otevřené operace (cizí splatné operace berou rozpočet a sloty ticku),
- žádné circuity a kurzory rotace na začátku (circuit cizího providera s `throttled_until` do opravy
  CIRCUIT_ATTENTION blokoval i jiné skupiny; dnes to hlídá `test_circuit_attention_scope.py` BEZ tohoto úklidu),
- žádné OFFLINE / DEGRADED gateway (health se vrací do UNKNOWN jako v `test_8a2b8_gateway_health._isolate_health`),
- všechny prodejny LIVE a bez nápovědy režimů v paměti procesu.

Vzor: `perf/dispatcher.py:_reset` (používá `test_8a2b7_dispatcher._clean_dispatch_state`) + gateway a prodejny.
"""
from sqlalchemy import text

from app.db.session import SessionLocal
from app.services import store_mode_lookup
from perf.dispatcher import _reset


def clean_dispatch_world() -> None:
    """Čistý svět dispatcheru (viz modul). Mění jen stav, ne data: nic nemaže kromě circuitů a kurzorů."""
    with SessionLocal() as session:
        _reset(session)
        session.execute(text(
            "UPDATE gateways SET health_status = 'UNKNOWN', health_reason = NULL, health_fail_streak = 0, "
            "health_ok_streak = 0, health_ok_since = NULL WHERE health_status <> 'UNKNOWN'"))
        session.execute(text("UPDATE stores SET dispatch_mode = 'LIVE' WHERE dispatch_mode <> 'LIVE'"))
        session.commit()
    store_mode_lookup.invalidate()
