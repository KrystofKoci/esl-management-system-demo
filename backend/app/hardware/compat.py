"""
Vrstva mezi dnešním synchronním, na jedno zařízení orientovaným tokem a Adapter Contract v2.
Business kód volá jen tyto funkce — nikdy se neptá na typ adaptéru.

KONTEXT Z PERZISTENTNÍ TOPOLOGIE (8A-2B-3/4). `build_adapter_context` skládá kontext ze zařízení ->
jeho `ESLProviderConnection` (adapter_key, connection_mode, config, credentials). Prodejna a gateway
jdou z řádku zařízení na `DeviceTarget`.

FAIL CLOSED (8A-2B-4). Než dojde na jakékoliv I/O adaptéru, musí platit vše:
- zařízení má connection (žádný legacy kontext — nenavázané zařízení = DEVICE_NOT_LINKED),
- connection je administrativně ENABLED,
- má-li zařízení gateway, je ACTIVE (PENDING/ENROLLED/DISABLED/RETIRED neprojdou; `health_status`
  se NEvyhodnocuje — to přinese až 2B-8),
- credential reference (je-li nastavená) jde rozřešit přes `SecretResolver`.
Jinak vznikne `HardwareConfigurationError` a `submit_*` / `query_device` ji převedou na typovaný
výsledek REJECTED_PERMANENT s kódem z `CONFIGURATION_ERROR_CODES` — adaptér se vůbec nezavolá.
Není to výpadek sítě (žádné UNREACHABLE): je to rozhodnutí správy / chyba konfigurace.

SNÍMEK TOPOLOGIE. Connection a gateway se NEčtou na každé zařízení: netajná pole se drží jako
neměnné snímky v `Session.info`, tedy po dobu JEDNÉ session (request / job / dávka pollu), nikdy
globálně. První zařízení tenantu načte topologii tenantu dvěma dotazy; poll si ji načte pro celou
dávku předem (`prefetch_provider_connections`). Změna konfigurace přes správu snímek TÉŽE session
zahodí (`invalidate_topology_cache`); jiné, už běžící operace doběhnou se svým snímkem a každá nová
operace (nová session) čte z PostgreSQL. Rozřešená TAJEMSTVÍ se nekešují nikde — vznikají pro jeden
kontext a zanikají s ním. (JOIN do zamykacího dotazu na zařízení se neosvědčil: ~1 ms plánování.)

I/O MIMO TRANSAKCI (8A-2B-6). Aplikační kód volá adaptér jen přes `PreparedIO`:
    prepared = prepare_device_io(device)   # v session: topologie, fail-closed kontrola, tajemství
    db.commit()                            # konec transakce (žádný řádkový zámek)
    prepared.submit(request) / prepared.query()
`PreparedIO` nedrží žádný ORM objekt, jen neměnný kontext a target. Těsně před voláním adaptéru
ověří, že session, ze které vznikl, NEMÁ otevřenou transakci; porušení zaloguje
(`adapter_io_inside_transaction`) a mimo produkci vyhodí `AdapterIOInTransactionError`.

Přímé funkce `submit_display_update` / `run_device_command` / `query_device` zůstávají JEN pro
kontraktové testy adaptérů a diagnostiku — aplikační kód je nevolá (fyzická práce jde přes trvalé
HardwareOperation, viz app/services/hardware_operation_service.py). Každé jejich použití zaloguje
`legacy_direct_adapter_io`.

POTVRZENÍ OBSAHU (8A-2B-5) jde výhradně přes normalizovaný otisk: `submit_display_update` posílá
`content_fingerprint`, `query_device` vrací `ContentEvidence.content_fingerprint` a porovnání dělá
app/hardware/display_state.py. Cena adaptérem necestuje — žádný adaptér jí nemusí rozumět.
"""
import logging
import uuid
import weakref
from dataclasses import dataclass
from typing import Any, Callable, Iterable, Mapping

from sqlalchemy import select
from sqlalchemy.orm import Session, object_session

from app.core.config import settings

from app.hardware.contracts import (
    AdapterContext, CanonicalImage, ConfirmationLevel, DeviceModelInfo, DeviceTarget, ESLAdapterV2, OperationKind,
    OutcomeClass, QueryResult, SubmitOutcome, SubmitRequest,
)
from app.hardware.display_state import effective_required_level
from app.hardware.secrets import SecretResolutionError, get_secret_resolver
from app.models.esl import ESLDevice
from app.models.hardware import ESLProviderConnection, Gateway

DEVICE_NOT_LINKED = "DEVICE_NOT_LINKED"
PROVIDER_CONNECTION_MISSING = "PROVIDER_CONNECTION_MISSING"
PROVIDER_CONNECTION_DISABLED = "PROVIDER_CONNECTION_DISABLED"
GATEWAY_MISSING = "GATEWAY_MISSING"
GATEWAY_NOT_ACTIVE = "GATEWAY_NOT_ACTIVE"
GATEWAY_DISABLED = "GATEWAY_DISABLED"
GATEWAY_RETIRED = "GATEWAY_RETIRED"
ADAPTER_UNAVAILABLE = "ADAPTER_UNAVAILABLE"
CREDENTIALS_UNAVAILABLE = "CREDENTIALS_UNAVAILABLE"
CONFIGURATION_ERROR_CODES = frozenset({
    DEVICE_NOT_LINKED, PROVIDER_CONNECTION_MISSING, PROVIDER_CONNECTION_DISABLED, GATEWAY_MISSING,
    GATEWAY_NOT_ACTIVE, GATEWAY_DISABLED, GATEWAY_RETIRED, ADAPTER_UNAVAILABLE, CREDENTIALS_UNAVAILABLE,
})

_MESSAGES = {
    DEVICE_NOT_LINKED: "Zařízení není navázané na žádnou provider connection",
    PROVIDER_CONNECTION_MISSING: "Provider connection zařízení neexistuje",
    PROVIDER_CONNECTION_DISABLED: "Provider connection je administrativně vypnutá",
    GATEWAY_MISSING: "Gateway zařízení neexistuje",
    GATEWAY_NOT_ACTIVE: "Gateway zařízení ještě není aktivní",
    GATEWAY_DISABLED: "Gateway zařízení je administrativně vypnutá",
    GATEWAY_RETIRED: "Gateway zařízení je vyřazená",
    ADAPTER_UNAVAILABLE: "Adaptér provider connection není dostupný",
    CREDENTIALS_UNAVAILABLE: "Přihlašovací údaje provider connection nelze načíst",
}
_GATEWAY_BLOCK = {"DISABLED": GATEWAY_DISABLED, "RETIRED": GATEWAY_RETIRED}


class HardwareConfigurationError(Exception):
    """Topologie/konfigurace nedovoluje hardware I/O. `message` je bezpečný text bez tajemství."""

    def __init__(self, code: str):
        self.code, self.message = code, _MESSAGES[code]
        super().__init__(f"{code}: {self.message}")


# --- snímek topologie (jedna session) -------------------------------------------------------------

_CACHE_KEY = "esl_hardware_topology"


@dataclass(frozen=True, slots=True)
class ConnectionInfo:
    """Neměnný snímek NEtajných polí connection (credential_ref je jen odkaz, ne tajemství)."""
    id: uuid.UUID
    adapter_key: str
    connection_mode: str
    config: Mapping[str, Any]
    admin_state: str
    credential_ref: str | None
    required_confirmation_level: str | None = None
    # 8A-2B-7: netajné limity connection (např. max_concurrent_operations pro rozpočet dispatcheru).
    limits: Mapping[str, Any] | None = None


@dataclass(frozen=True, slots=True)
class GatewayInfo:
    """Neměnný snímek gateway: lifecycle pro fail-closed kontrolu + netajná fyzická identita, kterou
    si pokus hardware operace zapíše jako důkaz, který kus příkaz v tu chvíli obsloužil."""
    id: uuid.UUID
    lifecycle_status: str
    serial_number: str | None = None
    external_id: str | None = None
    firmware_version: str | None = None
    # 8A-2B-8: poslední známý health (snímek session) — finalizace operace podle něj pozná, že úspěch není co zapisovat.
    health_status: str | None = None
    last_seen_at: Any = None


class _TopologyCache:
    __slots__ = ("connections", "gateways", "tenants")

    def __init__(self):
        self.connections: dict[uuid.UUID, ConnectionInfo] = {}
        self.gateways: dict[uuid.UUID, GatewayInfo] = {}
        self.tenants: set[uuid.UUID] = set()


def _cache(db: Session) -> _TopologyCache:
    cache = db.info.get(_CACHE_KEY)
    if cache is None:
        cache = db.info[_CACHE_KEY] = _TopologyCache()
    return cache


def share_topology_cache(db: Session, cache: "_TopologyCache | None" = None) -> "_TopologyCache":
    """8A-SCALE-1G: session převezme sdílený snímek topologie (poll: jeden snímek na průchod pro všechny gateway
    místo dvou dotazů na každou). Bez `cache` vrátí snímek session, aby ho šlo předat dál."""
    if cache is None:
        return _cache(db)
    db.info[_CACHE_KEY] = cache
    return cache


def prefetch_provider_connections(db: Session, tenant_ids: Iterable[uuid.UUID]) -> None:
    """Načte snímek topologie (connection + gateway) daných tenantů DVĚMA dotazy pro celou dávku."""
    cache = _cache(db)
    missing = [tenant_id for tenant_id in set(tenant_ids) if tenant_id not in cache.tenants]
    if not missing:
        return
    connection = ESLProviderConnection
    for row in db.execute(select(connection.id, connection.adapter_key, connection.connection_mode, connection.config,
                                 connection.admin_state, connection.credential_ref,
                                 connection.required_confirmation_level, connection.limits)
                          .where(connection.tenant_id.in_(missing))):
        cache.connections[row.id] = ConnectionInfo(row.id, row.adapter_key, row.connection_mode, row.config or {},
                                                   row.admin_state, row.credential_ref, row.required_confirmation_level,
                                                   row.limits or {})
    for row in db.execute(select(Gateway.id, Gateway.lifecycle_status, Gateway.serial_number, Gateway.external_id,
                                 Gateway.firmware_version, Gateway.health_status, Gateway.last_seen_at)
                          .where(Gateway.tenant_id.in_(missing))):
        cache.gateways[row.id] = GatewayInfo(row.id, row.lifecycle_status, row.serial_number, row.external_id,
                                             row.firmware_version, row.health_status, row.last_seen_at)
    cache.tenants.update(missing)


def invalidate_topology_cache(db: Session) -> None:
    """Zahodí snímek této session — volá správa po každé změně connection/gateway."""
    db.info.pop(_CACHE_KEY, None)


_NARROW_KEY = "esl_hardware_topology_narrow"


def narrow_topology_to_device(db: Session) -> None:
    """
    8A-SCALE-1F: session, která obslouží JEDNU operaci (úloha executoru), nečte topologii celého tenantu — jen
    connection a gateway svého zařízení (stejné dva dotazy, ale dva řádky místo stovek). Snímek celého tenantu je
    úspora pro dávku v jedné session; u úlohy na jednu operaci se načítal znovu při každé z nich, uvnitř transakce
    převzetí (375 gateway na operaci v SCALE-1F: procesor executoru a transakce nečinná stovky ms).
    """
    db.info[_NARROW_KEY] = True


def _prefetch_device_route(db: Session, device: ESLDevice) -> None:
    cache = _cache(db)
    connection, connection_id, gateway_id = ESLProviderConnection, device.provider_connection_id, device.gateway_id
    if connection_id is not None and connection_id not in cache.connections:
        for row in db.execute(select(connection.id, connection.adapter_key, connection.connection_mode, connection.config,
                                     connection.admin_state, connection.credential_ref,
                                     connection.required_confirmation_level, connection.limits)
                              .where(connection.id == connection_id, connection.tenant_id == device.tenant_id)):
            cache.connections[row.id] = ConnectionInfo(row.id, row.adapter_key, row.connection_mode, row.config or {},
                                                       row.admin_state, row.credential_ref, row.required_confirmation_level,
                                                       row.limits or {})
    if gateway_id is not None and gateway_id not in cache.gateways:
        for row in db.execute(select(Gateway.id, Gateway.lifecycle_status, Gateway.serial_number, Gateway.external_id,
                                     Gateway.firmware_version, Gateway.health_status, Gateway.last_seen_at)
                              .where(Gateway.id == gateway_id, Gateway.tenant_id == device.tenant_id)):
            cache.gateways[row.id] = GatewayInfo(row.id, row.lifecycle_status, row.serial_number, row.external_id,
                                                 row.firmware_version, row.health_status, row.last_seen_at)


def _topology_for(device: ESLDevice) -> _TopologyCache:
    db = object_session(device)
    if db is None:
        raise RuntimeError("Zařízení není v žádné DB session — topologii nelze dohledat")
    if db.info.get(_NARROW_KEY):
        _prefetch_device_route(db, device)
        return _cache(db)
    prefetch_provider_connections(db, (device.tenant_id,))
    cache = _cache(db)
    # Zařízení odkazuje na connection/gateway, kterou snímek nezná — typicky vznikla až PO načtení
    # snímku ve stejné session (registrace/seed další prodejny). Než řekneme "neexistuje", načteme
    # topologii tenantu jednou znovu; stojí to dotaz jen při takovém minutí, ne na každé zařízení.
    if ((device.provider_connection_id is not None and device.provider_connection_id not in cache.connections)
            or (device.gateway_id is not None and device.gateway_id not in cache.gateways)):
        cache.tenants.discard(device.tenant_id)
        prefetch_provider_connections(db, (device.tenant_id,))
    return cache


def provider_connection_of(device: ESLDevice) -> ConnectionInfo | None:
    """Snímek connection zařízení; None u nenavázaného zařízení nebo neexistující connection."""
    if device.provider_connection_id is None:
        return None
    return _topology_for(device).connections.get(device.provider_connection_id)


def adapter_key_of(device: ESLDevice) -> str | None:
    """Klíč adaptéru určuje VÝHRADNĚ connection (`adapter_type` na zařízení se nepoužívá)."""
    connection = provider_connection_of(device)
    return connection.adapter_key if connection is not None else None


def required_confirmation_level_of(device: ESLDevice) -> ConfirmationLevel:
    """Úroveň potvrzení potřebná pro IN_SYNC — ze snímku connection (žádný dotaz na zařízení navíc).
    Nenavázané zařízení nebo nenastavená hodnota = DISPLAY_CONFIRMED."""
    connection = provider_connection_of(device)
    return effective_required_level(connection.required_confirmation_level if connection is not None else None)


# --- kontext --------------------------------------------------------------------------------------

def _usable_connection(device: ESLDevice) -> ConnectionInfo:
    if device.provider_connection_id is None:
        raise HardwareConfigurationError(DEVICE_NOT_LINKED)
    topology = _topology_for(device)
    connection = topology.connections.get(device.provider_connection_id)
    if connection is None:
        raise HardwareConfigurationError(PROVIDER_CONNECTION_MISSING)
    if connection.admin_state != "ENABLED":
        raise HardwareConfigurationError(PROVIDER_CONNECTION_DISABLED)
    if device.gateway_id is not None:
        gateway = topology.gateways.get(device.gateway_id)
        if gateway is None:
            raise HardwareConfigurationError(GATEWAY_MISSING)
        if gateway.lifecycle_status != "ACTIVE":
            raise HardwareConfigurationError(_GATEWAY_BLOCK.get(gateway.lifecycle_status, GATEWAY_NOT_ACTIVE))
    return connection


def _adapter_for(connection: ConnectionInfo) -> ESLAdapterV2:
    # Import až tady: registry importuje implementace adaptérů a ty smí importovat tento modul.
    from app.hardware.registry import UnknownAdapterError, get_adapter_v2

    try:
        return get_adapter_v2(connection.adapter_key)
    except UnknownAdapterError:
        raise HardwareConfigurationError(ADAPTER_UNAVAILABLE) from None


def _context(device: ESLDevice, connection: ConnectionInfo, correlation_id: str | None) -> AdapterContext:
    credentials = None
    if connection.credential_ref:
        try:
            # Rozřešené tajemství žije jen v tomto kontextu — nikdy ve snímku ani v Session.info.
            credentials = get_secret_resolver().resolve(connection.credential_ref, tenant_id=device.tenant_id)
        except SecretResolutionError:
            raise HardwareConfigurationError(CREDENTIALS_UNAVAILABLE) from None
    return AdapterContext(
        tenant_id=device.tenant_id, adapter_key=connection.adapter_key, provider_connection_id=connection.id,
        connection_mode=connection.connection_mode, connection_config=connection.config, credentials=credentials,
        correlation_id=correlation_id,
    )


def build_adapter_context(device: ESLDevice, *, correlation_id: str | None = None) -> AdapterContext:
    """Kontext pro I/O nad zařízením. Vyhodí `HardwareConfigurationError`, když topologie I/O nedovoluje."""
    return _context(device, _usable_connection(device), correlation_id)


def build_device_target(device: ESLDevice) -> DeviceTarget:
    model = None
    if device.display_width and device.display_height:
        model = DeviceModelInfo(
            display_width=device.display_width, display_height=device.display_height,
            color_palette=tuple(str(c) for c in (device.display_colors or ())),
        )
    return DeviceTarget(
        hardware_id=device.hardware_id, device_id=device.id, external_device_id=device.external_device_id,
        store_id=device.store_id, gateway_id=device.gateway_id, model=model,
    )


# --- I/O mimo transakci (8A-2B-6) -------------------------------------------------------------------

logger = logging.getLogger(__name__)


class AdapterIOInTransactionError(RuntimeError):
    """Adaptér by byl zavolán při otevřené SQL transakci (držela by řádkové zámky po dobu síťového I/O)."""


# Pozorovatelé I/O pro testy a instrumentaci: fn(operation, prepared_or_None). `operation` je
# "submit" / "query" (PreparedIO) nebo "direct_submit" / "direct_query" (přímé funkce níže).
io_observers: list[Callable[[str, Any], None]] = []


def _notify(operation: str, prepared) -> None:
    for observer in tuple(io_observers):
        observer(operation, prepared)


def notify_io(operation: str) -> None:
    """8A-SCALE-1F: ohlásí I/O adaptéru, které nejde přes PreparedIO ani přímé funkce níže (health probe gateway,
    read-only zkouška circuitu, ruční probe) — každé volání adaptéru je tak vidět pozorovatelům (gap tracer)."""
    _notify(operation, None)


def route_snapshot(device: ESLDevice) -> tuple[ConnectionInfo | None, GatewayInfo | None]:
    """Netajný snímek trasy zařízení (connection, gateway) BEZ kontroly použitelnosti — pro důkaz
    v pokusu operace i tehdy, když je trasa administrativně zablokovaná."""
    if device.provider_connection_id is None:
        return None, None
    topology = _topology_for(device)
    return (topology.connections.get(device.provider_connection_id),
            topology.gateways.get(device.gateway_id) if device.gateway_id is not None else None)


class PreparedIO:
    """
    Připravené I/O nad JEDNÍM zařízením: adaptér + neměnný kontext + target. Vzniká v session
    (`prepare_device_io`), volá se až po skončení její transakce. Nedrží ORM objekty; rozřešené
    tajemství žije jen v kontextu a zaniká s tímto objektem.
    """

    __slots__ = ("adapter", "context", "target", "connection", "gateway", "_session")

    def __init__(self, adapter: ESLAdapterV2, context: AdapterContext, target: DeviceTarget,
                 connection: ConnectionInfo, gateway: GatewayInfo | None, session: Session | None):
        self.adapter, self.context, self.target = adapter, context, target
        self.connection, self.gateway = connection, gateway
        self._session = weakref.ref(session) if session is not None else None

    def _assert_no_transaction(self, operation: str) -> None:
        session = self._session() if self._session is not None else None
        if session is None or not session.in_transaction():
            return
        logger.error("adapter_io_inside_transaction", extra={
            "operation": operation, "adapter_key": self.context.adapter_key,
            "tenant_id": str(self.context.tenant_id), "device_id": str(self.target.device_id),
        })
        if not settings.is_production:
            raise AdapterIOInTransactionError(
                f"Adaptér ({operation}) volán při otevřené SQL transakci — I/O musí běžet až po commitu/rollbacku")

    def submit(self, request: SubmitRequest) -> SubmitOutcome:
        self._assert_no_transaction("submit")
        _notify("submit", self)
        outcomes = self.adapter.submit(self.context, [request])
        if len(outcomes) != 1 or outcomes[0].request_id != request.request_id:
            raise RuntimeError("Adaptér porušil kontrakt v2: submit() musí vrátit právě jeden výsledek na požadavek")
        return outcomes[0]

    def query(self, *, fresh: bool = True) -> QueryResult:
        self._assert_no_transaction("query")
        _notify("query", self)
        results = self.adapter.query(self.context, [self.target], fresh=fresh)
        if len(results) != 1:
            raise RuntimeError("Adaptér porušil kontrakt v2: query() musí vrátit právě jeden výsledek na target")
        return results[0]


def prepare_device_io(device: ESLDevice, *, correlation_id: str | None = None) -> PreparedIO:
    """Fail-closed kontrola topologie + kontext + target pro pozdější I/O MIMO transakci. Vyhodí
    `HardwareConfigurationError`, když topologie I/O nedovoluje (adaptér se pak vůbec nevolá)."""
    connection = _usable_connection(device)
    adapter = _adapter_for(connection)
    context = _context(device, connection, correlation_id)
    gateway = _topology_for(device).gateways.get(device.gateway_id) if device.gateway_id is not None else None
    return PreparedIO(adapter, context, build_device_target(device), connection, gateway, object_session(device))


class GatewayIO:
    """
    8A-SCALE-1G: připravené HROMADNÉ čtení stavu zařízení jedné gateway (`ESLAdapterV2.query_gateway`) — adaptér,
    kontext (tajemství rozřešené JEDNOU na gateway, ne na zařízení) a targety. Vzniká v session
    (`prepare_gateway_io`), volá se až po skončení její transakce; každé volání providera se ohlásí pozorovatelům
    (`gateway_query`). Brána nad `max_gateway_query_size` se přečte víc voláními.
    """

    __slots__ = ("adapter", "context", "gateway_id", "targets", "connection", "max_size", "_session")

    def __init__(self, adapter: ESLAdapterV2, context: AdapterContext, gateway_id: uuid.UUID, targets: list[DeviceTarget],
                 connection: ConnectionInfo, max_size: int | None, session: Session | None):
        self.adapter, self.context, self.gateway_id, self.targets = adapter, context, gateway_id, targets
        self.connection, self.max_size = connection, max_size
        self._session = weakref.ref(session) if session is not None else None

    def query(self, *, fresh: bool = True) -> list[QueryResult]:
        session = self._session() if self._session is not None else None
        if session is not None and session.in_transaction():
            logger.error("adapter_io_inside_transaction", extra={
                "operation": "gateway_query", "adapter_key": self.context.adapter_key,
                "tenant_id": str(self.context.tenant_id), "gateway_id": str(self.gateway_id),
            })
            if not settings.is_production:
                raise AdapterIOInTransactionError("Adaptér (gateway_query) volán při otevřené SQL transakci")
        size = self.max_size or len(self.targets) or 1
        results: list[QueryResult] = []
        for start in range(0, len(self.targets), size):
            chunk = self.targets[start:start + size]
            _notify("gateway_query", self)
            part = self.adapter.query_gateway(self.context, self.gateway_id, chunk, fresh=fresh)
            if len(part) != len(chunk):
                raise RuntimeError("Adaptér porušil kontrakt v2: query_gateway() musí vrátit právě jeden výsledek na target")
            results.extend(part)
        return results


def prepare_gateway_io(devices: list[ESLDevice], *, correlation_id: str | None = None) -> "GatewayIO | None":
    """
    8A-SCALE-1G: hromadné čtení pro zařízení JEDNÉ gateway a JEDNÉ connection (volající je takto seskupí). None =
    adaptér hromadné čtení nedeklaruje (volající čte po zařízení). Fail-closed kontrola topologie jako u
    `prepare_device_io` — vyhodí `HardwareConfigurationError` pro celou skupinu (trasa je společná).
    """
    first = devices[0]
    connection = _usable_connection(first)
    adapter = _adapter_for(connection)
    capabilities = adapter.describe().capabilities
    if not capabilities.supports_gateway_query or first.gateway_id is None:
        return None
    if any(d.gateway_id != first.gateway_id or d.provider_connection_id != first.provider_connection_id
           or d.tenant_id != first.tenant_id for d in devices):
        raise ValueError("prepare_gateway_io: zařízení musí sdílet tenant, connection a gateway")
    return GatewayIO(adapter, _context(first, connection, correlation_id), first.gateway_id,
                     [build_device_target(d) for d in devices], connection, capabilities.max_gateway_query_size,
                     object_session(first))


def blocked_query_result(device: ESLDevice, error: HardwareConfigurationError) -> QueryResult:
    """Hardware se vůbec neoslovil: stav zařízení je NEZNÁMÝ (ne offline), obsah nepotvrzen."""
    return QueryResult(target=build_device_target(device), outcome_class=OutcomeClass.REJECTED_PERMANENT, known=True,
                       error_code=error.code, message=error.message)


def blocked_submit_outcome(request_id: str, error: HardwareConfigurationError) -> SubmitOutcome:
    return SubmitOutcome(request_id, OutcomeClass.REJECTED_PERMANENT, error_code=error.code, message=error.message)


# --- přímé I/O (jen kontraktové testy a diagnostika; aplikační kód nevolá) -------------------------

_blocked = blocked_submit_outcome


def _submit_one(device: ESLDevice, request_id: str, build_request) -> SubmitOutcome:
    logger.warning("legacy_direct_adapter_io", extra={"operation": "submit", "device_id": str(device.id)})
    _notify("direct_submit", None)
    try:
        connection = _usable_connection(device)
        adapter = _adapter_for(connection)
        context = _context(device, connection, request_id)
    except HardwareConfigurationError as error:
        return _blocked(request_id, error)
    request = build_request(adapter)
    outcomes = adapter.submit(context, [request])
    if len(outcomes) != 1 or outcomes[0].request_id != request.request_id:
        raise RuntimeError("Adaptér porušil kontrakt v2: submit() musí vrátit právě jeden výsledek na požadavek")
    return outcomes[0]


def submit_display_update(
    device: ESLDevice, image_bytes: bytes, *, image_format: str = "PNG", content_fingerprint: str | None = None,
    correlation_id: str | None = None,
) -> SubmitOutcome:
    """Kanonický render -> encode -> submit. `accepted` znamená PŘIJETÍ příkazu, ne zobrazení obsahu.
    `content_fingerprint` = normalizovaný otisk kanonického renderu (ne wire payloadu)."""
    request_id = correlation_id or uuid.uuid4().hex
    target = build_device_target(device)

    def build(adapter: ESLAdapterV2) -> SubmitRequest:
        payload = adapter.encode(
            CanonicalImage(data=image_bytes, format=image_format, width=device.display_width or 0, height=device.display_height or 0),
            target.model,
        )
        return SubmitRequest(
            request_id=request_id, kind=OperationKind.DISPLAY_UPDATE, target=target, payload=payload,
            content_fingerprint=content_fingerprint,
        )

    return _submit_one(device, request_id, build)


def run_device_command(device: ESLDevice, kind: OperationKind, *, correlation_id: str | None = None) -> SubmitOutcome:
    """Příkaz bez obsahu (PROVISION, IDENTIFY, ...)."""
    request_id = correlation_id or uuid.uuid4().hex
    return _submit_one(device, request_id, lambda _adapter: SubmitRequest(request_id=request_id, kind=kind, target=build_device_target(device)))


def query_device(device: ESLDevice, *, fresh: bool = True) -> QueryResult:
    logger.warning("legacy_direct_adapter_io", extra={"operation": "query", "device_id": str(device.id)})
    _notify("direct_query", None)
    target = build_device_target(device)
    try:
        connection = _usable_connection(device)
        adapter = _adapter_for(connection)
        context = _context(device, connection, None)
    except HardwareConfigurationError as error:
        return blocked_query_result(device, error)
    results = adapter.query(context, [target], fresh=fresh)
    if len(results) != 1:
        raise RuntimeError("Adaptér porušil kontrakt v2: query() musí vrátit právě jeden výsledek na target")
    return results[0]


def is_configuration_block(result: QueryResult | SubmitOutcome) -> bool:
    """Výsledek nevznikl z hardware, ale z fail-closed kontroly topologie/konfigurace."""
    return result.error_code in CONFIGURATION_ERROR_CODES
