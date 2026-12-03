"""
8A-2B-7: trvalý circuit breaker a VSTUPNÍ KONTROLA přímého provedení. Politika (čisté funkce) je
v app/hardware/dispatch.py, tabulka v app/models/hardware_dispatch.py, dispatcher v
app/services/hardware_dispatcher.py.

PRAVDA JE V POSTGRESQL. Stav circuitů (hardware_circuits) i počty aktivních operací (platné lease
v hardware_operations) se čtou z databáze; Redis v rozhodování nefiguruje, takže jeho výpadek ani
restart nic nezmění.

SERIALIZACE ROZPOČTŮ. "Spočítej aktivní -> převezmi" musí být atomické, jinak by dva souběžní
žadatelé oba viděli volný slot. Každý, kdo operaci uvolňuje k fyzickému provedení (tick dispatcheru
i přímé provedení), si proto na dobu své krátké transakce vezme JEDEN transakční advisory zámek
PostgreSQL (`lock_dispatch`). Zámek zaniká s transakcí (commit, rollback, pád spojení) — nemá TTL,
nejde "zapomenout" a neexistuje mimo databázi. Před duplicitním převzetím operace NEchrání on, ale
lease pod řádkovým zámkem operace (8A-2B-6); chrání jen součet.

POŘADÍ ZÁMKŮ: zařízení -> operace -> circuit -> provider connection. Dispatcher bere řádky operací jen
přes SKIP LOCKED (na řádek operace nikdy nečeká), executor zapisuje circuit až jako poslední.
"""
import logging
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Iterable, Mapping

from sqlalchemy import and_, bindparam, func, or_, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from app.core.config import settings
from app.hardware.dispatch import (
    Block, Candidate, CircuitPolicy, CircuitScope, CircuitState, CircuitView, DispatchLimits, Priority, RouteSignal,
    SignalKind, Usage, admit, force_open, provider_limit_of, record_failure, record_success, record_throttle,
    route_scope_keys,
)
from app.hardware.operations import MAX_RETRY_AFTER_SECONDS, HardwareOperationKind, OperationStatus
from app.models.hardware import ESLProviderConnection
from app.models.hardware_dispatch import CIRCUIT_ATTENTION, CIRCUIT_SUCCESS_WRITES, HardwareCircuit
from app.models.hardware_operation import HardwareOperation
from app.models.store import Store

logger = logging.getLogger(__name__)

# Klíč transakčního advisory zámku ROZPOČTŮ ("8A2B7" jako číslo): drží ho ten, kdo právě počítá aktivní operace a
# přebírá (tick, doplnění, přímé provedení) — jen přes samotné převzetí, nikdy přes výběr kandidátů.
DISPATCH_LOCK_KEY = 0x8A2B7
# 8A-SCALE-1F: druhý klíč — nejvýš jeden SWEEP dispatcheru najednou (propadlá převzetí, circuity, parkování). Sweep
# rozpočty nepočítá, takže zámek rozpočtů nedrží a přímé provedení ani doplnění na něj nečeká.
SWEEP_LOCK_KEY = 0x8A2B7F


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def circuit_policy() -> CircuitPolicy:
    return CircuitPolicy(
        failure_threshold=settings.HW_CIRCUIT_FAILURE_THRESHOLD, window_seconds=settings.HW_CIRCUIT_WINDOW_SECONDS,
        open_seconds=settings.HW_CIRCUIT_OPEN_SECONDS, open_max_seconds=settings.HW_CIRCUIT_OPEN_MAX_SECONDS,
        probe_count=settings.HW_CIRCUIT_PROBE_COUNT, probe_timeout_seconds=settings.HW_CIRCUIT_PROBE_TIMEOUT_SECONDS,
        ramp_seconds=settings.HW_DISPATCH_RAMP_SECONDS, jitter_seconds=settings.HW_DISPATCH_JITTER_SECONDS,
        ramp_start_per_second=settings.HW_DISPATCH_RAMP_START_PER_SECOND,
        ramp_step_seconds=settings.HW_DISPATCH_RAMP_STEP_SECONDS, ramp_error_ratio=settings.HW_DISPATCH_RAMP_ERROR_RATIO,
        throttle_max_level=settings.HW_THROTTLE_MAX_LEVEL, throttle_decay_seconds=settings.HW_THROTTLE_DECAY_SECONDS,
        max_retry_after_seconds=MAX_RETRY_AFTER_SECONDS,
    )


def dispatch_limits(provider_overrides: Mapping | None = None) -> DispatchLimits:
    return DispatchLimits(
        global_limit=settings.HW_DISPATCH_GLOBAL_LIMIT, provider_limit=settings.HW_DISPATCH_PROVIDER_LIMIT,
        store_limit=settings.HW_DISPATCH_STORE_LIMIT, gateway_limit=settings.HW_DISPATCH_GATEWAY_LIMIT,
        verify_limit=settings.HW_DISPATCH_VERIFY_LIMIT, maintenance_share=settings.HW_DISPATCH_MAINTENANCE_SHARE,
        aging_seconds=settings.HW_DISPATCH_AGING_SECONDS, provider_overrides=dict(provider_overrides or {}),
    )


def lock_dispatch(db: Session, *, wait: bool) -> bool:
    """Transakční advisory zámek rozpočtů. `wait=False` (tick dispatcheru): když ho drží jiný tick,
    vrací False a tick se přeskočí — nehromadí se. `wait=True` (přímé provedení): počká (zámek se drží
    jen přes pár příkazů do commitu)."""
    if wait:
        db.execute(_LOCK_WAIT, {"key": DISPATCH_LOCK_KEY})
        return True
    return bool(db.execute(_LOCK_TRY, {"key": DISPATCH_LOCK_KEY}).scalar())


_LOCK_WAIT = text("SELECT pg_advisory_xact_lock(:key)")
_LOCK_TRY = text("SELECT pg_try_advisory_xact_lock(:key)")
# Jeden příkaz: časový limit čekání (jen pro tuto transakci) a zámek. Seznam výrazů se vyhodnocuje zleva.
_LOCK_BOUNDED = text("SELECT set_config('lock_timeout', :timeout, true), pg_advisory_xact_lock(:key)")


def lock_sweep(db: Session) -> bool:
    """8A-SCALE-1F: zámek sweepu dispatcheru (try). False = sweep právě dělá jiný worker — tento se přeskočí."""
    return bool(db.execute(_LOCK_TRY, {"key": SWEEP_LOCK_KEY}).scalar())


def lock_budgets(db: Session, *, timeout_ms: int | None = None) -> bool:
    """
    8A-SCALE-1F: zámek rozpočtů pro PŘEVZETÍ v dispatcheru (tick i doplnění). Čeká nejvýš `timeout_ms` — držitelé
    ho drží jen přes "spočítej aktivní -> převezmi -> commit". Když se nedočká, vrací False a transakce volajícího je
    vrácená (kandidáti zůstávají ve frontě; další doplnění nebo tick to zkusí znovu). Nikdy nečeká neomezeně.
    """
    timeout = settings.HW_DISPATCH_LOCK_TIMEOUT_MS if timeout_ms is None else timeout_ms
    try:
        db.execute(_LOCK_BOUNDED, {"timeout": f"{int(timeout)}ms", "key": DISPATCH_LOCK_KEY})
        return True
    except OperationalError:
        db.rollback()
        return False


# --- zápis signálů trasy ------------------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class Route:
    """Trasa, kterou fyzický krok SKUTEČNĚ šel (z pokusu, ne z aktuálního řádku zařízení)."""
    tenant_id: uuid.UUID
    provider_connection_id: uuid.UUID | None
    store_id: uuid.UUID | None
    gateway_id: uuid.UUID | None

    def keys(self) -> dict[CircuitScope, str]:
        return route_scope_keys(self.provider_connection_id, self.store_id, self.gateway_id)


_NOT_CLEAN = or_(text(CIRCUIT_ATTENTION), HardwareCircuit.failure_count > 0)


def _locked(db: Session, keys: Iterable[str], *, only_not_clean: bool = False) -> list[HardwareCircuit]:
    query = db.query(HardwareCircuit).filter(HardwareCircuit.scope_key.in_(list(keys)))
    if only_not_clean:
        # 8A-SCALE-1F: jen circuity, které úspěch SKUTEČNĚ mění (zkouška v HALF_OPEN, okno selhání). CLOSED circuit,
        # který jen nabíhá / uvolňuje zaparkovanou práci, se nezamyká — při dohánění by se na jeho řádku
        # serializovaly všechny finalizace rozsahu (a každá přitom drží řádek zařízení).
        query = query.filter(text(CIRCUIT_SUCCESS_WRITES))
    # Stabilní pořadí zámků mezi souběžnými executory (gateway < provider < store podle klíče).
    return query.order_by(HardwareCircuit.scope_key).populate_existing().with_for_update().all()


def _ensure(db: Session, scope: CircuitScope, key: str, route: Route) -> HardwareCircuit:
    """Řádek rozsahu vzniká prvním selháním. Souběžný vznik řeší UNIQUE(scope_key) + ON CONFLICT."""
    db.execute(
        pg_insert(HardwareCircuit.__table__).values(
            id=uuid.uuid4(), tenant_id=route.tenant_id, scope_type=scope.value, scope_key=key,
            provider_connection_id=route.provider_connection_id,
            store_id=route.store_id if scope is not CircuitScope.PROVIDER_CONNECTION else None,
            gateway_id=route.gateway_id if scope is CircuitScope.GATEWAY else None,
        ).on_conflict_do_nothing(index_elements=["scope_key"])
    )
    return _locked(db, [key])[0]


def _log_transition(circuit: HardwareCircuit, previous: str, *, operation_id=None) -> None:
    logger.warning("hardware_circuit_transition", extra={
        "tenant_id": str(circuit.tenant_id), "scope_type": circuit.scope_type, "scope_key": circuit.scope_key,
        "provider_connection_id": str(circuit.provider_connection_id),
        "store_id": str(circuit.store_id) if circuit.store_id else None,
        "gateway_id": str(circuit.gateway_id) if circuit.gateway_id else None,
        "circuit_state_from": previous, "circuit_state": circuit.state, "reason": circuit.reason,
        "open_count": circuit.open_count, "retry_at": circuit.open_until.isoformat() if circuit.open_until else None,
        "operation_id": str(operation_id) if operation_id else None,
    })


def mirror_to_connection(db: Session, circuit: HardwareCircuit) -> None:
    """Přehled pro správu: stav circuitu CONNECTION se při změně propíše do esl_provider_connections
    (sloupce existují od 8A-2B-1). `updated_at` connection se nemění — nejde o změnu konfigurace."""
    if circuit.scope_type != CircuitScope.PROVIDER_CONNECTION.value:
        return
    connection = ESLProviderConnection
    db.execute(
        update(connection).where(connection.id == circuit.provider_connection_id).values(
            circuit_state=circuit.state, circuit_reason=circuit.reason, circuit_opened_at=circuit.opened_at,
            next_probe_at=circuit.open_until if circuit.state == CircuitState.OPEN.value else None,
            last_ok_at=func.coalesce(circuit.last_success_at, connection.last_ok_at),
            last_error_class=circuit.last_failure_code, updated_at=connection.updated_at,
        ).execution_options(synchronize_session=False)
    )


def record_route_signal(
    db: Session, route: Route, signal: RouteSignal, *, now: datetime, operation_id: uuid.UUID | None = None,
    known_clean: bool = False, policy: CircuitPolicy | None = None, commit_clock: bool = False,
) -> None:
    """
    Zapíše do circuitů, co výsledek fyzického kroku řekl o trase. Volá executor v transakci finalizace,
    AŽ po zámku zařízení a operace; necommituje.

    `known_clean` = vstupní kontrola téhož kroku viděla všechny rozsahy trasy bez selhání: úspěch pak
    nemá co nulovat a nestojí žádný dotaz (běžná cesta). Souběh s cizím selháním je bezpečný — čítač
    se jen nevynuluje a okno ho zahodí časem.

    `commit_clock` (8A-SCALE-1F, ADR 8A-SCALE-1F/7) = volá executor v reálném čase těsně před svým commitem: čas
    OTEVŘENÍ circuitu se pak bere z hodin až pod zámkem řádku circuitu (ne z `now` ze začátku finalizace, která mezitím
    mohla čekat na zámky). `opened_at` tak odpovídá okamžiku, od kterého otevření mohou vidět ostatní.
    """
    if route.provider_connection_id is None:
        return
    policy = policy or circuit_policy()
    keys = route.keys()
    if signal.kind is SignalKind.FAILURE:
        key = keys.get(signal.scope)
        if key is None:  # trasa takový rozsah nemá (zařízení bez gateway) — neotevírá se nic širšího
            return
        circuit = _ensure(db, signal.scope, key, route)
        previous = circuit.state
        if commit_clock:
            now = max(now, _utcnow())
        if record_failure(circuit, policy, now, reason=signal.reason, immediate=signal.immediate):
            _log_transition(circuit, previous, operation_id=operation_id)
            mirror_to_connection(db, circuit)
        return
    if signal.kind is SignalKind.THROTTLE:
        key = keys[CircuitScope.PROVIDER_CONNECTION]
        circuit = _ensure(db, CircuitScope.PROVIDER_CONNECTION, key, route)
        record_throttle(circuit, policy, now, signal.retry_after)
        logger.warning("hardware_provider_throttled", extra={
            "tenant_id": str(route.tenant_id), "provider_connection_id": str(route.provider_connection_id),
            "throttle_level": circuit.throttle_level, "retry_at": circuit.throttled_until.isoformat(),
            "operation_id": str(operation_id) if operation_id else None,
        })
        if not known_clean and operation_id is not None:
            _release_probe(db, operation_id)
        return
    if known_clean:
        return
    if signal.kind is SignalKind.NEUTRAL:
        if operation_id is not None:
            _release_probe(db, operation_id)  # zkouška nic neřekla: uvolnit slot pro další
        return
    for circuit in _locked(db, keys.values(), only_not_clean=True):
        previous = circuit.state
        if record_success(circuit, policy, now):
            _log_transition(circuit, previous, operation_id=operation_id)
            mirror_to_connection(db, circuit)


def _release_probe(db: Session, operation_id: uuid.UUID) -> None:
    db.execute(
        update(HardwareCircuit).where(HardwareCircuit.probe_operation_id == operation_id)
        .values(probe_operation_id=None, probe_expires_at=None).execution_options(synchronize_session=False)
    )


# --- vstupní kontrola přímého provedení ---------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class DirectAdmission:
    block: Block | None      # None = operaci lze teď fyzicky provést
    route_clean: bool        # žádný rozsah trasy nemá otevřené okno selhání ani jiný stav


_op = HardwareOperation.__table__.c
_circuit = HardwareCircuit.__table__.c


def _usage_statement():
    """Počty aktivních operací (platný lease) na všech úrovních JEDNÍM průchodem částečného indexu
    ix_hardware_operations_lease_expires_at + circuity trasy, které nejsou čisté. Jeden příkaz."""
    active = (
        select(
            func.count().label("total"),
            func.count().filter(_op.provider_connection_id == bindparam("provider")).label("provider"),
            func.count().filter(_op.store_id == bindparam("store")).label("store"),
            func.count().filter(_op.gateway_id == bindparam("gateway")).label("gateway"),
            func.count().filter(_op.device_id == bindparam("device")).label("device"),
            func.count().filter(or_(
                _op.status.in_((OperationStatus.VERIFY_REQUIRED.value, OperationStatus.ACCEPTED.value)),
                _op.kind == HardwareOperationKind.VERIFY.value,
            )).label("verify"),
            func.count().filter(_op.priority >= int(Priority.MAINTENANCE)).label("maintenance"),
            # 8A-2B-11: režim prodejny operace TÝMŽ příkazem (žádný dotaz navíc), čtený po získání advisory
            # zámku — přepnutí režimu bere stejný zámek, takže admission nikdy nerozhodne podle starého režimu.
            select(Store.dispatch_mode).where(Store.id == bindparam("store")).scalar_subquery().label("store_mode"),
        )
        .where(_op.lease_expires_at.isnot(None), _op.lease_expires_at > bindparam("now"), _op.id != bindparam("operation"))
        .cte("active")
    )
    return (
        select(
            active, _circuit.scope_key, _circuit.state, _circuit.probe_operation_id, _circuit.throttled_until,
            _circuit.throttle_level, _circuit.ramp_until, _circuit.closed_at,
        )
        .select_from(active.outerjoin(HardwareCircuit.__table__, and_(
            _circuit.scope_key.in_(bindparam("keys", expanding=True)), or_(text(CIRCUIT_ATTENTION), _circuit.failure_count > 0),
        )))
    )


_USAGE = _usage_statement()
_NO_KEYS = ["-"]


class _Counted(Usage):
    """`Usage` naplněné rovnou agregáty z databáze (jen úrovně, na kterých operace leží)."""

    def __init__(self, row, item: Candidate):
        super().__init__()
        self.total = row.total
        if item.provider_connection_id is not None:
            self.providers[item.provider_connection_id] = row.provider
        if item.store_id is not None:
            self.stores[item.store_id] = row.store
        if item.gateway_id is not None:
            self.gateways[item.gateway_id] = row.gateway
        self.devices[item.device_id] = row.device
        self.verify, self.maintenance = row.verify, row.maintenance


def admit_direct(
    db: Session, item: Candidate, *, now: datetime, provider_limit: int | None = None,
    limits: DispatchLimits | None = None, policy: CircuitPolicy | None = None,
) -> DirectAdmission:
    """
    Smí se operace provést PŘÍMO (mimo tick dispatcheru: request, položka update jobu, task s jejím ID)?
    Volá se pod řádkovým zámkem operace, těsně před převzetím lease, v transakci volajícího.

    Stejná pravidla jako dispatcher (režim prodejny, circuit, omezení providera, hierarchie rozpočtů, jedno
    zařízení), jen s rozpočty zmenšenými na `HW_DISPATCH_DIRECT_SHARE`: zbytek kapacity patří frontě, kterou férově
    uvolňuje dispatcher, takže přímý provoz frontu nevyhladoví. Zamítnutá operace zůstává trvalá
    v PostgreSQL a uvolní ji dispatcher. Dva příkazy: advisory zámek + jeden agregát.
    """
    lock_dispatch(db, wait=True)
    keys = list(route_scope_keys(item.provider_connection_id, item.store_id, item.gateway_id).values())
    rows = db.execute(_USAGE, {
        "provider": item.provider_connection_id, "store": item.store_id, "gateway": item.gateway_id,
        "device": item.device_id, "operation": item.id, "now": now, "keys": keys or _NO_KEYS,
    }).all()
    circuits = [row for row in rows if row.scope_key is not None]
    overrides = {item.provider_connection_id: provider_limit} if provider_limit else None
    limits = limits or dispatch_limits(overrides)
    view = CircuitView(circuits, policy or circuit_policy())
    block = admit(item, _Counted(rows[0], item), limits, view, now, share=settings.HW_DISPATCH_DIRECT_SHARE,
                  store_mode=rows[0].store_mode)
    return DirectAdmission(block, route_clean=not circuits)


_ROUTE_CIRCUITS = (
    select(_circuit.scope_key, _circuit.state, _circuit.probe_operation_id, _circuit.throttled_until, _circuit.throttle_level,
           _circuit.ramp_until, _circuit.closed_at)
    .where(_circuit.scope_key.in_(bindparam("keys", expanding=True)), or_(text(CIRCUIT_ATTENTION), _circuit.failure_count > 0))
)


@dataclass(frozen=True, slots=True)
class RouteCheck:
    block: Block | None      # circuit / omezení providera, které teď trasu zavírá (None = průchozí)
    route_clean: bool        # žádný rozsah trasy nemá otevřené okno selhání ani jiný stav


def recheck_route(db: Session, item: Candidate, *, now: datetime, policy: CircuitPolicy | None = None) -> RouteCheck:
    """
    8A-SCALE-1F (ADR 8A-SCALE-1F/7): stav circuitů trasy BEZPROSTŘEDNĚ před fyzickým krokem operace, kterou uvolnil
    dispatcher. Mezi uvolněním a převzetím executorem mohl circuit trasy otevřít jiný krok; zpráva ve frontě o tom
    neví. Jeden čtecí dotaz (jen circuity s nějakým stavem), žádný zámek; rozpočty se znovu nepočítají — ty drží
    lease, který operace od dispatcheru má.
    """
    keys = list(route_scope_keys(item.provider_connection_id, item.store_id, item.gateway_id).values())
    if not keys:
        return RouteCheck(None, True)
    rows = db.execute(_ROUTE_CIRCUITS, {"keys": keys}).all()
    if not rows:
        return RouteCheck(None, True)
    return RouteCheck(CircuitView(rows, policy or circuit_policy()).gate(item, now), False)


def provider_limit(db: Session, provider_connection_id) -> int | None:
    """Vlastní rozpočet connection (JSONB `limits`) — pro cesty, které nemají snímek topologie v ruce."""
    if provider_connection_id is None:
        return None
    limits = db.execute(
        select(ESLProviderConnection.limits).where(ESLProviderConnection.id == provider_connection_id)
    ).scalar()
    return provider_limit_of(limits)


def circuit_overview(db: Session, *, tenant_id: uuid.UUID | None = None) -> list[HardwareCircuit]:
    """Circuity, které právě něco omezují (diagnostika / testy). Jen čte."""
    query = db.query(HardwareCircuit).filter(text(CIRCUIT_ATTENTION))
    if tenant_id is not None:
        query = query.filter(HardwareCircuit.tenant_id == tenant_id)
    return query.order_by(HardwareCircuit.scope_key).all()


__all__ = [
    "DISPATCH_LOCK_KEY", "DirectAdmission", "Route", "admit_direct", "circuit_overview", "circuit_policy",
    "dispatch_limits", "lock_budgets", "lock_dispatch", "lock_sweep", "mirror_to_connection", "provider_limit",
    "recheck_route", "record_route_signal",
]


def open_gateway_circuit(db: Session, route: Route, *, reason: str, now: datetime, policy: CircuitPolicy | None = None,
                         commit_clock: bool = False) -> bool:
    """8A-2B-8: health označil gateway za OFFLINE -> circuit gateway se otevře hned (žádný druhý blokovací
    mechanismus: o odeslání dál rozhoduje jen hardware_circuits). Necommituje. True = právě otevřen.
    `commit_clock` = čas otevření z hodin pod zámkem řádku (viz record_route_signal)."""
    key = route.keys().get(CircuitScope.GATEWAY)
    if key is None:
        return False
    circuit = _ensure(db, CircuitScope.GATEWAY, key, route)
    previous = circuit.state
    if commit_clock:
        now = max(now, _utcnow())
    if not force_open(circuit, policy or circuit_policy(), now, reason=reason):
        return False
    db.flush()  # další zamykací čtení téhož circuitu (populate_existing) nesmí otevření zahodit
    _log_transition(circuit, previous)
    return True


_STORE_CONNECTIONS = text(
    "SELECT DISTINCT provider_connection_id FROM esl_devices WHERE store_id = :store AND provider_connection_id IS NOT NULL")


def start_store_ramp(db: Session, tenant_id: uuid.UUID, store_id: uuid.UUID, *, now: datetime,
                     policy: CircuitPolicy | None = None) -> int:
    """
    8A-2B-11: prodejna se vrací do LIVE. Rozpočet prodejny naběhne STEJNÝM mechanismem jako po zavření circuitu
    (`closed_at` + `ramp_until`: lineárně od 1 do limitu během HW_DISPATCH_RAMP_SECONDS) — žádný druhý náběh,
    žádný thundering herd. Dotýká se jen circuitu prodejny, který je CLOSED a náběh právě nemá; otevřený circuit
    si náběh spustí sám, až se zavře. Necommituje (pořadí zámků: circuit až po zařízení a operacích). Vrací počet
    rozsahů (prodejna za connection), kterým náběh začal.
    """
    policy = policy or circuit_policy()
    if policy.ramp_seconds <= 0:
        return 0
    started = 0
    for connection_id in sorted(db.execute(_STORE_CONNECTIONS, {"store": store_id}).scalars(), key=str):
        route = Route(tenant_id, connection_id, store_id, None)
        circuit = _ensure(db, CircuitScope.STORE, route.keys()[CircuitScope.STORE], route)
        if circuit.state != CircuitState.CLOSED.value or circuit.ramp_until is not None:
            continue
        circuit.closed_at, circuit.ramp_until = now, now + timedelta(seconds=policy.ramp_seconds)
        started += 1
    db.flush()
    return started
