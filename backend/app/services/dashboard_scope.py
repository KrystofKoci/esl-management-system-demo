"""
8A-2B-9B: rozsah dashboardu podle uživatele — JEDNO místo, které z přihlášeného uživatele určí, které prodejny
smí vidět, a z toho mód dashboardu. Žádná nová role ani oprávnění: rozsah je existující store scope
(`get_store_scope_ids`, tedy `user_stores` — stejná logika jako /api/stores/summary z 8A-2B-9).

    NETWORK  uživatel vidí celý tenant (TENANT_ADMIN / SUPER_ADMIN; store scope None)
    AREA     2 a více přiřazených prodejen (oblastní vedoucí = STORE_MANAGER s více prodejnami)
    STORE    právě 1 prodejna
    EMPTY    žádná přiřazená prodejna

„Zobrazit jako prodejna X“ (`as_store`): jen pro tenant-wide role a jen pro ČTENÍ — rozsah se zúží na jednu
prodejnu téhož tenantu a mód je STORE. Jiná role dostane 403, prodejna cizího tenantu (nebo neexistující) 404.
Zúžení nikdy nic nepřidává: admin tu prodejnu vidí i bez něj.
"""
from __future__ import annotations

import uuid
from dataclasses import dataclass

from fastapi import HTTPException
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.core.deps import CurrentUser, get_store_scope_ids
from app.models.store import Store

MODE_NETWORK, MODE_AREA, MODE_STORE, MODE_EMPTY = "NETWORK", "AREA", "STORE", "EMPTY"
MODES = (MODE_NETWORK, MODE_AREA, MODE_STORE, MODE_EMPTY)


@dataclass(frozen=True)
class DashboardScope:
    mode: str
    store_ids: frozenset | None          # None = celý tenant
    viewing_as: uuid.UUID | None = None  # prodejna, na kterou si admin pohled zúžil

    @property
    def scope(self) -> set | None:
        """Tvar, který berou `store_summary_service.scoped` / `overview` (None = celý tenant)."""
        return None if self.store_ids is None else set(self.store_ids)


def mode_of(store_ids) -> str:
    """Mód z rozsahu: None -> NETWORK, 0 -> EMPTY, 1 -> STORE, 2+ -> AREA."""
    if store_ids is None:
        return MODE_NETWORK
    return MODE_EMPTY if not store_ids else (MODE_STORE if len(store_ids) == 1 else MODE_AREA)


def user_scope(current: CurrentUser) -> DashboardScope:
    """Rozsah a mód přihlášeného uživatele. Bez dotazu do DB (store scope je na uživateli)."""
    store_ids = get_store_scope_ids(current)
    return DashboardScope(mode_of(store_ids), None if store_ids is None else frozenset(store_ids))


def resolve(db: Session, current: CurrentUser, as_store: uuid.UUID | None = None) -> DashboardScope:
    """Rozsah pro request. `as_store` smí jen tenant-wide role; prodejna musí patřit tenantu uživatele."""
    own = user_scope(current)
    if as_store is None:
        return own
    if own.store_ids is not None:
        raise HTTPException(status_code=403, detail="Zobrazení jako prodejna je jen pro správce tenantu")
    exists = db.execute(select(Store.id).where(Store.tenant_id == current.tenant_id, Store.id == as_store)).scalar()
    if exists is None:
        raise HTTPException(status_code=404, detail="Prodejna nenalezena")   # cizí tenant = stejné 404
    return DashboardScope(MODE_STORE, frozenset({as_store}), viewing_as=as_store)
