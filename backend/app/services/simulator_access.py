"""
SEC-SIM-1: JEDINÁ politika pro řízení/čtení Redis ESL simulátoru.

Simulator control je vývojový/testovací nástroj, ne produkční feature. Povolen jen když
platí VŠE současně:

  1. prostředí je v ALLOWLISTU (development | test | e2e) — production i jakékoliv
     neznámé prostředí (staging, preprod, překlep) = fail closed. Žádný flag, který by
     simulator v production znovu zapnul, neexistuje (rozhoduje výhradně ENVIRONMENT,
     které production image/compose pevně nastavuje);
  2. zařízení patří do tenantu uživatele (jinak 404 — nevyzradit existenci);
  3. (jen mutace) uživatel má ESL_UPDATE — stejná sémantika jako `require_permission`
     (tenant-wide role procházejí);
  4. store scope podle ČTECÍ politiky ESL (stejná jako `esl._require_device_read_access`,
     postavená na `get_store_scope_ids`): store-scoped role smí jen zařízení svých
     prodejen; STORELESS zařízení (store_id NULL) jen tenant-wide role — store-scoped
     uživatel nesmí získat přístup k libovolnému storeless zařízení jen proto, že
     prodejna chybí;
  5. zařízení je skutečně simulované — rozhoduje PERZISTENTNÍ topologie: jeho
     `ESLProviderConnection.connection_mode == "SIMULATED"` (8A-2B-3). Jinak 409 (budoucí
     Minew/ZKONG/Pricer zařízení se simulací nikdy neovlivní). `adapter_type` se použije jen
     jako dočasný fallback u zařízení, které connection ještě nemá.

Poruchy na úrovni prodejny a gateway (8A-2B-3) mají stejná pravidla: prostředí -> tenant (404) ->
ESL_UPDATE (403) -> store scope (403; store-scoped role jen své prodejny) -> simulovaná
connection (409). Stav poruchy se v Redis ukládá pod connection tenantu, takže ani chybné ID
nemůže zasáhnout jiného tenanta.

V production se simulator router vůbec neregistruje (app/main.py) -> 404; tato
politika navíc env kontroluje znovu (defense in depth, kdyby byl router připojen).
"""
from __future__ import annotations

import uuid

from fastapi import HTTPException
from sqlalchemy.orm import Session

from app.core.config import settings
from app.core.deps import CurrentUser, get_store_scope_ids
from app.hardware.compat import provider_connection_of
from app.hardware.simulator_topology import SIMULATED_CONNECTION_MODE
from app.models.auth import PermissionCode
from app.models.esl import ESLDevice
from app.models.hardware import ESLProviderConnection, Gateway
from app.models.store import Store

SIMULATOR_ADAPTER_TYPE = "simulator"
SIMULATOR_ENVIRONMENTS = frozenset({"development", "test", "e2e"})
_TENANT_WIDE_ROLES = ("SUPER_ADMIN", "TENANT_ADMIN")


def simulator_controls_enabled(environment: str | None = None) -> bool:
    env = (environment if environment is not None else settings.ENVIRONMENT).strip().lower()
    return env in SIMULATOR_ENVIRONMENTS


def _store_in_scope(current: CurrentUser, store_id: uuid.UUID | None) -> bool:
    allowed = get_store_scope_ids(current)
    if allowed is None:
        return True
    return store_id is not None and store_id in allowed


def _in_store_scope(current: CurrentUser, device: ESLDevice) -> bool:
    return _store_in_scope(current, device.store_id)


def is_simulated_device(device: ESLDevice) -> bool:
    """Simulované je zařízení, jehož connection běží v režimu SIMULATED."""
    connection = provider_connection_of(device)
    # 8A-2B-4: žádný fallback na adapter_type — zařízení bez connection simulované není.
    return connection is not None and connection.connection_mode == SIMULATED_CONNECTION_MODE


def _has_esl_update(current: CurrentUser) -> bool:
    return current.role_name in _TENANT_WIDE_ROLES or PermissionCode.ESL_UPDATE.value in current.permission_codes


def can_simulate(current: CurrentUser, device: ESLDevice) -> bool:
    """Pro UI (`ESLDeviceOut.can_simulate`) — přesně stejná pravidla jako `load_simulator_device(mutate=True)`."""
    return (
        simulator_controls_enabled()
        and device.tenant_id == current.tenant_id
        and _has_esl_update(current)
        and _in_store_scope(current, device)
        and is_simulated_device(device)
    )


def simulator_view_available(current: CurrentUser, device: ESLDevice) -> bool:
    """Náhled virtuálního displeje (read-only) — bez ESL_UPDATE, ostatní pravidla stejná."""
    return (
        simulator_controls_enabled()
        and device.tenant_id == current.tenant_id
        and _in_store_scope(current, device)
        and is_simulated_device(device)
    )


def load_simulator_device(db: Session, current: CurrentUser, device_id: uuid.UUID, *, mutate: bool) -> ESLDevice:
    """
    Fail-closed pořadí: prostředí (404) -> tenant (404) -> permission (403) ->
    store scope (403) -> simulator adapter (409). Volat PŘED jakýmkoliv zásahem do Redis.
    """
    if not simulator_controls_enabled():
        raise HTTPException(status_code=404, detail="Not Found")
    # 8A-2B-12A: oprávnění role se kontroluje PŘED hledáním objektu — jinak by 403 (existuje) vs 404 (neexistuje)
    # prozradilo existenci zařízení i roli, která ho měnit nesmí.
    if mutate and not _has_esl_update(current):
        raise HTTPException(status_code=403, detail=f"Chybí oprávnění: {PermissionCode.ESL_UPDATE.value}")
    device = db.query(ESLDevice).filter(ESLDevice.tenant_id == current.tenant_id, ESLDevice.id == device_id).first()
    if device is None:
        raise HTTPException(status_code=404, detail="ESL zařízení nenalezeno")
    if not _in_store_scope(current, device):
        raise HTTPException(status_code=404, detail="ESL zařízení nenalezeno")     # 8A-2B-12A: mimo rozsah = jako neexistující
    if not is_simulated_device(device):
        raise HTTPException(status_code=409, detail="Operace je dostupná pouze pro simulované ESL zařízení")
    return device


def _require_fault_control(current: CurrentUser, store_id: uuid.UUID, not_found: str = "Prodejna nenalezena") -> None:
    if not _has_esl_update(current):
        raise HTTPException(status_code=403, detail=f"Chybí oprávnění: {PermissionCode.ESL_UPDATE.value}")
    if not _store_in_scope(current, store_id):
        raise HTTPException(status_code=404, detail=not_found)          # 8A-2B-12A: mimo rozsah = jako neexistující


def load_simulator_store(db: Session, current: CurrentUser, store_id: uuid.UUID) -> tuple[Store, ESLProviderConnection]:
    """Prodejna + simulovaná connection jejího tenantu pro řízení dosažitelnosti prodejny."""
    if not simulator_controls_enabled():
        raise HTTPException(status_code=404, detail="Not Found")
    if not _has_esl_update(current):                      # 8A-2B-12A: oprávnění role před hledáním objektu (bez úniku existence)
        raise HTTPException(status_code=403, detail=f"Chybí oprávnění: {PermissionCode.ESL_UPDATE.value}")
    store = db.query(Store).filter(Store.tenant_id == current.tenant_id, Store.id == store_id).first()
    if store is None:
        raise HTTPException(status_code=404, detail="Prodejna nenalezena")
    _require_fault_control(current, store.id)
    connection = (
        db.query(ESLProviderConnection)
        .filter(ESLProviderConnection.tenant_id == current.tenant_id,
                ESLProviderConnection.connection_mode == SIMULATED_CONNECTION_MODE)
        .order_by(ESLProviderConnection.created_at)
        .first()
    )
    if connection is None:
        raise HTTPException(status_code=409, detail="Prodejna nemá žádná simulovaná ESL zařízení")
    return store, connection


def load_simulator_gateway(db: Session, current: CurrentUser, gateway_id: uuid.UUID) -> tuple[Gateway, ESLProviderConnection]:
    """Gateway + její connection pro řízení dosažitelnosti gateway."""
    if not simulator_controls_enabled():
        raise HTTPException(status_code=404, detail="Not Found")
    if not _has_esl_update(current):                      # 8A-2B-12A: oprávnění role před hledáním objektu (bez úniku existence)
        raise HTTPException(status_code=403, detail=f"Chybí oprávnění: {PermissionCode.ESL_UPDATE.value}")
    row = (
        db.query(Gateway, ESLProviderConnection)
        .join(ESLProviderConnection, ESLProviderConnection.id == Gateway.provider_connection_id)
        .filter(Gateway.tenant_id == current.tenant_id, Gateway.id == gateway_id)
        .first()
    )
    if row is None:
        raise HTTPException(status_code=404, detail="Gateway nenalezena")
    gateway, connection = row
    _require_fault_control(current, gateway.store_id, "Gateway nenalezena")
    if connection.connection_mode != SIMULATED_CONNECTION_MODE:
        raise HTTPException(status_code=409, detail="Operace je dostupná pouze pro simulovanou gateway")
    return gateway, connection
