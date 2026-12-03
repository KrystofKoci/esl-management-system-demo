"""
8A-2B-11: čtení režimu prodejny pro místa, která rozhodují o hardware (politika: app/hardware/store_mode.py).

PRAVDA JE V POSTGRESQL (`stores.dispatch_mode`). Paměť procesu drží jen NÁPOVĚDU "které prodejny nejsou LIVE"
(obnovuje se nejvýš jednou za STORE_MODE_CACHE_SECONDS), aby běžná cesta — prodejna v LIVE — nestála žádný
dotaz na zařízení:

    nápověda říká LIVE      -> žádné SQL. Je-li zastaralá (prodejna byla právě přepnuta mimo LIVE), operace sice
                               vznikne, ale admission čte režim autoritativně a nic neodešle.
    nápověda říká mimo LIVE -> jeden autoritativní dotaz na prodejnu (jen v prodejnách mimo LIVE, kde se stejně
                               nic neodesílá); přepnutí zpět na LIVE tak platí hned ve všech procesech.

Nápověda nikdy nerozhoduje sama o tom, že se něco NEodešle ani že se něco odešle.

8A-2B-11B: TÝŽ dotaz nese i řádky `tenant_price_compliance` (zákonné náležitosti cenovky, zapínané na tenant) —
`tenant_compliance`. Příprava obsahu tak pro tenant s vypnutými náležitostmi nestojí žádný dotaz navíc a počet načtení
nápovědy se nemění (jeden příkaz za STORE_MODE_CACHE_SECONDS na proces). Zapnutí náležitostí se v ostatních procesech
projeví nejpozději po této době; řádky vykládá `pricing_service.compliance_rules`.
"""
import time
import uuid

from sqlalchemy import select, text
from sqlalchemy.orm import Session

from app.core.config import settings
from app.hardware.store_mode import LIVE, StoreModeBlocked
from app.models.store import Store

# Prodejny mimo LIVE (částečný index) + konfigurace náležitostí tenantů (nejvýš řádek na tenant) jedním příkazem.
_HINTS = text(
    "SELECT 'S' AS kind, id, dispatch_mode AS mode, CAST(NULL AS boolean) AS enabled, "
    "CAST(NULL AS varchar) AS reference_source, CAST(NULL AS varchar) AS timezone, CAST(NULL AS jsonb) AS config "
    "FROM stores WHERE dispatch_mode <> 'LIVE' "
    "UNION ALL "
    "SELECT 'C', tenant_id, NULL, enabled, reference_source, timezone, config FROM tenant_price_compliance"
)
_hint: dict = {"at": float("-inf"), "modes": {}, "compliance": {}}


def load_non_live(db: Session) -> dict[uuid.UUID, str]:
    """{store_id: režim} všech prodejen mimo LIVE — JEDEN dotaz; obnoví celou nápovědu procesu (režimy i náležitosti)."""
    modes, compliance = {}, {}
    for row in db.execute(_HINTS):
        if row.kind == "S":
            modes[row.id] = row.mode
        else:
            compliance[row.id] = (row.enabled, row.reference_source, row.timezone, row.config)
    _hint["modes"], _hint["compliance"], _hint["at"] = modes, compliance, time.monotonic()
    return modes


def tenant_compliance(db: Session, tenant_id: uuid.UUID) -> tuple | None:
    """8A-2B-11B: (enabled, reference_source, timezone, config) tenantu z nápovědy procesu; None = tenant bez řádku."""
    _hinted(db)
    return _hint["compliance"].get(tenant_id)


def invalidate() -> None:
    """Zahodí nápovědu tohoto procesu (po přepnutí režimu; testy po přímém zápisu do `stores`)."""
    _hint["at"] = float("-inf")


def _hinted(db: Session) -> dict:
    if time.monotonic() - _hint["at"] > settings.STORE_MODE_CACHE_SECONDS:
        return load_non_live(db)
    return _hint["modes"]


def mode_of(db: Session, store_id: uuid.UUID | None) -> str:
    """Režim prodejny pro rozhodnutí o vzniku operace. Zařízení bez prodejny = LIVE."""
    if store_id is None or store_id not in _hinted(db):
        return LIVE
    mode = db.execute(select(Store.dispatch_mode).where(Store.id == store_id)).scalar()
    return mode or LIVE


def ensure_live(db: Session, store_id: uuid.UUID | None) -> None:
    """Vyhodí `StoreModeBlocked` (API: 409 STORE_MODE_*), když prodejna není LIVE."""
    mode = mode_of(db, store_id)
    if mode != LIVE:
        raise StoreModeBlocked(mode)
