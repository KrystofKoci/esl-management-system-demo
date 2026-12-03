"""
8A-2B-7: POLITIKA dispatcheru hardware operací. Čisté funkce — žádná DB, žádné I/O, žádný čas mimo
předaný `now`. DB část je v app/services/hardware_dispatcher.py a hardware_circuit_service.py.

    PostgreSQL (trvalé HardwareOperation)  ->  dispatcher  ->  ohraničená fronta executoru  ->  adaptér

Dispatcher rozhoduje jen o tom, KTERÉ způsobilé operace se smí právě teď fyzicky provést. Stavový
automat operace (lease, hranice odeslání, pokusy, ověření) zůstává v app/hardware/operations.py a
app/services/hardware_operation_service.py a dispatcher ho nenahrazuje.

PRIORITA (sloupec `hardware_operations.priority`, menší číslo = dřív)
    10 OPERATOR_COMMAND    příkaz člověka (IDENTIFY, ruční VERIFY, PROVISION, ...) a ruční aktualizace
    20 LIVE_PRICE_CHANGE   běžná změna obsahu (cena, ERP, promoce, kampaň, přiřazení)
    30 RECONNECT_CATCHUP   práce, která čekala na konektivitu (WAITING_CONNECTIVITY)
    40 MAINTENANCE         automatická reconciliace, firmware
Pořadí (8A-SCALE-1F, ADR 8A-SCALE-1F/3): příkazy člověka (třída 10 při vzniku) jdou první; vše ostatní se
střídá PO PRODEJNÁCH (round-robin s trvalým kurzorem, nejvýš `per_round` operací na prodejnu a kolo) a priorita
rozhoduje o pořadí UVNITŘ prodejny. Rozpočty platí vždy. Prodejna se způsobilou prací tak dostane slot v každém
oběhu kurzoru, ať je priorita její práce jakákoliv.
Stárnutí (ohraničené): operace způsobilá déle než `aging_seconds` postoupí o třídu za každý takový
interval, nejvýš na třídu 10 — uvnitř prodejny proto nízká priorita nikdy nečeká neomezeně. Stárnutí NEDÁVÁ
přednost před jinými prodejnami (při hromadném doručení by starší fronty vyhladověly ty mladší).

ROZPOČTY (hierarchie; operace se uvolní jen když mají kapacitu VŠECHNY úrovně)
    globální · provider connection · prodejna · gateway · zařízení (nejvýš 1) · ověřování · podíl údržby
"Aktivní" = operace s platným lease (`lease_expires_at > now`) — ať ho drží dispatcher (uvolněno,
čeká na executor) nebo executor (fyzický krok). Propadlý lease se nepočítá.

CIRCUIT BREAKER (tabulka hardware_circuits; rozsahy PROVIDER_CONNECTION, STORE, GATEWAY)
    CLOSED     selhání rozsahu se počítají v okně `window_seconds`; `failure_threshold` selhání -> OPEN;
               úspěch přes rozsah čítač nuluje
    OPEN       do `open_until` se přes rozsah nic fyzicky neodešle; délka = open_seconds * 2^(n-1),
               nejvýš open_max_seconds, plus ohraničený jitter (n = počet otevření v řadě)
    HALF_OPEN  nejvýš `probe_count` zkušebních operací; úspěch -> CLOSED (+ řízený náběh), selhání -> OPEN
               s delším intervalem; zkouška, která se neozve do `probe_timeout_seconds`, se uvolní
"""
import enum
import hashlib
import math
import uuid
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Iterable, Mapping

from app.hardware.contracts import SUCCESS_OUTCOMES, OutcomeClass
from app.hardware.operations import (
    ConnectivityScope, HardwareOperationKind, OperationStatus, connectivity_scope_of, is_configuration_code,
    is_permanent_code,
)
from app.hardware.store_mode import allows_step


# --- priorita ------------------------------------------------------------------------------------------

class Priority(enum.IntEnum):
    OPERATOR_COMMAND = 10
    LIVE_PRICE_CHANGE = 20
    RECONNECT_CATCHUP = 30
    MAINTENANCE = 40


PRIORITIES = tuple(int(item) for item in Priority)
DEFAULT_PRIORITY = int(Priority.LIVE_PRICE_CHANGE)
PRIORITY_STEP = 10

# Důvody update jobu (ESLUpdateJob.reason), které jsou vědomým zásahem člověka / automatickou údržbou.
_OPERATOR_SOURCES = frozenset({"MANUAL"})
_MAINTENANCE_KINDS = frozenset({HardwareOperationKind.FIRMWARE_UPDATE.value})


def priority_for(kind: HardwareOperationKind | str, *, source: str | None = None) -> int:
    """
    Priorita operace při vzniku (a při sloučení na nový cíl) — JEDINÉ místo, které ji určuje:
        příkaz (vše kromě SET_DISPLAY)        OPERATOR_COMMAND; FIRMWARE_UPDATE je MAINTENANCE
        SET_DISPLAY, zdroj MANUAL             OPERATOR_COMMAND
        SET_DISPLAY, zdroj *RECONCILIATION*   MAINTENANCE
        SET_DISPLAY, cokoliv jiného           LIVE_PRICE_CHANGE
    RECONNECT_CATCHUP se nepřiděluje při vzniku: dostane ho operace, která musela čekat na konektivitu
    (`priority_after_waiting`).
    """
    kind = HardwareOperationKind(kind).value
    if kind in _MAINTENANCE_KINDS:
        return int(Priority.MAINTENANCE)
    if kind != HardwareOperationKind.SET_DISPLAY.value:
        return int(Priority.OPERATOR_COMMAND)
    if source in _OPERATOR_SOURCES:
        return int(Priority.OPERATOR_COMMAND)
    if source == "RECONNECT_CATCHUP":  # 8A-2B-8: delta desired != confirmed po obnově konektivity
        return int(Priority.RECONNECT_CATCHUP)
    if source and "RECONCILIATION" in source:
        return int(Priority.MAINTENANCE)
    return int(Priority.LIVE_PRICE_CHANGE)


def priority_after_waiting(priority: int) -> int:
    """Živá změna, která čekala na konektivitu, se doručuje jako dohánění (nesmí předběhnout čerstvé
    změny). Příkazy operátora a údržba si třídu nechávají."""
    return int(Priority.RECONNECT_CATCHUP) if priority == Priority.LIVE_PRICE_CHANGE else int(priority)


def effective_priority(priority: int, waited_seconds: float, aging_seconds: float) -> int:
    """Ohraničené stárnutí: o třídu výš za každých `aging_seconds` čekání, nejvýš na OPERATOR_COMMAND."""
    if aging_seconds <= 0 or waited_seconds <= 0:
        return int(priority)
    steps = int(waited_seconds // aging_seconds)
    return max(int(Priority.OPERATOR_COMMAND), int(priority) - PRIORITY_STEP * steps)


# --- jitter --------------------------------------------------------------------------------------------

def jitter_fraction(key: uuid.UUID | str | bytes, salt: int | str = 0) -> float:
    """Deterministický zlomek v <0, 1) z identity (operace / rozsahu) a soli — stejný vstup dá vždy stejný
    výsledek, takže je jitter testovatelný a duplicitní výpočet se nerozejde."""
    if isinstance(key, uuid.UUID):
        raw = key.bytes
    elif isinstance(key, str):
        raw = key.encode()
    else:
        raw = bytes(key)
    digest = hashlib.sha256(raw + b":" + str(salt).encode()).digest()
    return int.from_bytes(digest[:8], "big") / 2 ** 64


def jittered(base_seconds: float, key, *, salt: int | str = 0, max_jitter_seconds: float, ratio: float = 0.2) -> float:
    """`base` + ohraničený kladný jitter: nejvýš `ratio` * base a nejvýš `max_jitter_seconds`. Nikdy kratší
    než `base` (termín od providera — retry_after — se tak nikdy nezkrátí)."""
    span = min(max(0.0, max_jitter_seconds), max(0.0, base_seconds) * ratio)
    return base_seconds + span * jitter_fraction(key, salt)


# --- circuit breaker -----------------------------------------------------------------------------------

class CircuitState(str, enum.Enum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


class CircuitScope(str, enum.Enum):
    PROVIDER_CONNECTION = "PROVIDER_CONNECTION"
    STORE = "STORE"        # dosažitelnost prodejny PŘES danou provider connection
    GATEWAY = "GATEWAY"


CIRCUIT_STATES = tuple(item.value for item in CircuitState)
CIRCUIT_SCOPES = tuple(item.value for item in CircuitScope)
# Od nejužšího: zkouška (probe) i důvod blokace se hledají nejdřív u gateway.
_SCOPE_ORDER = (CircuitScope.GATEWAY, CircuitScope.STORE, CircuitScope.PROVIDER_CONNECTION)

_CONNECTIVITY_TO_CIRCUIT = {
    ConnectivityScope.PROVIDER: CircuitScope.PROVIDER_CONNECTION,
    ConnectivityScope.STORE: CircuitScope.STORE,
    ConnectivityScope.GATEWAY: CircuitScope.GATEWAY,
}


def scope_key(scope: CircuitScope, provider_connection_id, store_id=None, gateway_id=None) -> str | None:
    """Stabilní klíč rozsahu (UNIQUE v hardware_circuits). None = trasa takový rozsah nemá."""
    if provider_connection_id is None:
        return None
    if scope is CircuitScope.PROVIDER_CONNECTION:
        return f"PROVIDER_CONNECTION:{provider_connection_id}"
    if scope is CircuitScope.STORE:
        return f"STORE:{provider_connection_id}:{store_id}" if store_id is not None else None
    return f"GATEWAY:{gateway_id}" if gateway_id is not None else None


def route_scope_keys(provider_connection_id, store_id, gateway_id) -> dict[CircuitScope, str]:
    """Všechny rozsahy, přes které operace fyzicky jde (od nejužšího)."""
    keys = {}
    for scope in _SCOPE_ORDER:
        key = scope_key(scope, provider_connection_id, store_id, gateway_id)
        if key is not None:
            keys[scope] = key
    return keys


class SignalKind(str, enum.Enum):
    SUCCESS = "SUCCESS"      # trasa prokazatelně funguje (odpověděl provider / gateway / zařízení)
    FAILURE = "FAILURE"      # selhání KONKRÉTNÍHO rozsahu trasy
    THROTTLE = "THROTTLE"    # provider omezuje požadavky (není to porucha)
    NEUTRAL = "NEUTRAL"      # o trase nic neříká


@dataclass(frozen=True, slots=True)
class RouteSignal:
    kind: SignalKind
    scope: CircuitScope | None = None
    immediate: bool = False          # rozsah je vadný jistě (odmítnuté přihlašovací údaje) -> OPEN hned
    reason: str | None = None
    retry_after: float | None = None


_NEUTRAL = RouteSignal(SignalKind.NEUTRAL)
_SUCCESS = RouteSignal(SignalKind.SUCCESS)


def classify_route_signal(outcome_class: OutcomeClass, error_code: str | None, retry_after: float | None = None) -> RouteSignal:
    """
    Co výsledek JEDNOHO fyzického kroku říká o trase (ne o operaci — to řeší `decide_after_submit`).

        zadání 8A-2B-7            normalizovaný výsledek                         signál
        ------------------------  ---------------------------------------------  -------------------------
        (úspěch)                  ACCEPTED / CONFIRMED                           SUCCESS
        DEVICE_REJECTED           REJECTED_PERMANENT (od hardware)               SUCCESS — trasa odpověděla
        DEVICE_UNRESPONSIVE       UNREACHABLE + DEVICE_OFFLINE                   SUCCESS — gateway odpověděla
        GATEWAY_UNREACHABLE       UNREACHABLE + GATEWAY_OFFLINE/_UNREACHABLE     FAILURE gateway
        (prodejna nedostupná)     UNREACHABLE + STORE_OFFLINE/_UNREACHABLE       FAILURE prodejna
        TRANSIENT_TRANSPORT       UNREACHABLE / REJECTED_TRANSIENT + PROVIDER_*  FAILURE provider
        CREDENTIAL_INVALID        AUTH_FAILED                                    FAILURE provider, hned OPEN
        RATE_LIMITED              RATE_LIMITED                                   THROTTLE provider
        UNKNOWN_OUTCOME           UNKNOWN_OUTCOME                                NEUTRAL
        PROVIDER_CONFIG_INVALID,  kódy fail-closed kontroly topologie            NEUTRAL — hardware nebyl
        CONFIG_ERROR, TENANT_...  (app/hardware/compat.py)                       osloven
        TENANT_MAPPING_CONFLICT,  kód TENANT_MAPPING_CONFLICT / UNSUPPORTED_FIRMWARE NEUTRAL při JAKÉKOLIV třídě
        UNSUPPORTED_FIRMWARE      (i kdyby ho adaptér zabalil do UNREACHABLE)      výsledku — nikdy neotevírá circuit
        (nepodporovaná operace),  REJECTED_PERMANENT + NOT_SUPPORTED,            NEUTRAL / SUCCESS — nikdy
        CAPABILITY_MISMATCH       CAPABILITY_MISMATCH                            neotevírá circuit

    Jedno zařízení, které odmítlo platný příkaz nebo neodpovídá, proto circuit providera ani gateway
    nikdy neotevře. Nedosažitelnost bez známého rozsahu (kód, který slovník nezná) je NEUTRAL.
    """
    if is_configuration_code(error_code) or is_permanent_code(error_code):
        return _NEUTRAL
    if outcome_class in SUCCESS_OUTCOMES:
        return _SUCCESS
    if outcome_class is OutcomeClass.RATE_LIMITED:
        return RouteSignal(SignalKind.THROTTLE, CircuitScope.PROVIDER_CONNECTION, reason="RATE_LIMITED", retry_after=retry_after)
    if outcome_class is OutcomeClass.AUTH_FAILED:
        return RouteSignal(SignalKind.FAILURE, CircuitScope.PROVIDER_CONNECTION, immediate=True, reason=error_code or "AUTH_FAILED")
    if outcome_class is OutcomeClass.UNKNOWN_OUTCOME:
        return _NEUTRAL
    scope = connectivity_scope_of(outcome_class, error_code)
    if scope is ConnectivityScope.DEVICE:
        return _SUCCESS
    if scope is not None:
        return RouteSignal(SignalKind.FAILURE, _CONNECTIVITY_TO_CIRCUIT[scope], reason=error_code)
    if outcome_class is OutcomeClass.REJECTED_PERMANENT:
        return _SUCCESS
    return _NEUTRAL


@dataclass(frozen=True, slots=True)
class CircuitPolicy:
    """Parametry circuit breakeru a náběhu — vše z konfigurace (app/core/config.py, HW_CIRCUIT_* / HW_DISPATCH_*)."""
    failure_threshold: int = 5
    window_seconds: float = 60.0
    open_seconds: float = 30.0
    open_max_seconds: float = 900.0
    probe_count: int = 1
    probe_timeout_seconds: float = 180.0
    ramp_seconds: float = 60.0
    # 8A-SCALE-1F: náběh UVOLŇOVÁNÍ zaparkovaných operací po zavření circuitu (ramp_rate circuitu).
    ramp_start_per_second: float = 10.0
    ramp_step_seconds: float = 30.0
    ramp_error_ratio: float = 0.2
    jitter_seconds: float = 5.0
    throttle_max_level: int = 4
    throttle_decay_seconds: float = 60.0
    max_retry_after_seconds: float = 3600.0


def open_duration_seconds(policy: CircuitPolicy, open_count: int, key: str) -> float:
    """Jak dlouho zůstane circuit OPEN při `open_count`-tém otevření v řadě: exponenciální backoff
    s horní mezí + ohraničený deterministický jitter (rozsahy se po společném výpadku nezkouší naráz)."""
    exponent = max(0, min(open_count, 32) - 1)
    base = min(policy.open_max_seconds, policy.open_seconds * (2 ** exponent))
    return jittered(base, key, salt=open_count, max_jitter_seconds=policy.jitter_seconds)


def _open(circuit, policy: CircuitPolicy, now: datetime, reason: str | None, *, readonly_probe: bool = False) -> None:
    # 8A-2B-8: circuit otevřený odmítnutím přihlašovacích údajů se zkouší read-only (nikdy reálnou operací).
    circuit.probe_readonly = readonly_probe
    circuit.state = CircuitState.OPEN.value
    circuit.open_count = (circuit.open_count or 0) + 1
    circuit.opened_at = now
    circuit.open_until = now + timedelta(seconds=open_duration_seconds(policy, circuit.open_count, circuit.scope_key))
    circuit.reason = (reason or "CONNECTIVITY_FAILURE")[:255]
    circuit.probe_operation_id = circuit.probe_expires_at = None
    circuit.failure_count = 0
    circuit.window_started_at = None
    circuit.ramp_until = None
    circuit.release_pending = False
    _ramp_clear(circuit)


def _ramp_clear(circuit) -> None:
    circuit.ramp_rate = circuit.ramp_step_at = circuit.ramp_released_at = None
    circuit.ramp_released = circuit.ramp_failures = 0


def ramp_step(circuit, policy: CircuitPolicy, now: datetime, *, ceiling: float) -> float | None:
    """
    8A-SCALE-1F: krok NÁBĚHU uvolňování po zavření circuitu. Vrací aktuální rychlost (operací / s), None = náběh
    neběží. Jednou za `ramp_step_seconds`: bez chyb -> dvojnásobek (strop `ceiling` = rozpočet rozsahu),
    chybovost od posledního kroku nad `ramp_error_ratio` -> polovina (nejméně 1 / s). Čítače se krokem nulují.
    """
    if circuit.ramp_rate is None:
        return None
    since = circuit.ramp_step_at or now
    if (now - since).total_seconds() >= policy.ramp_step_seconds:
        released, failures = circuit.ramp_released or 0, circuit.ramp_failures or 0
        if failures > 0 and failures / max(1, released) > policy.ramp_error_ratio:
            circuit.ramp_rate = max(1.0, circuit.ramp_rate / 2)
        else:
            circuit.ramp_rate = min(max(ceiling, policy.ramp_start_per_second), circuit.ramp_rate * 2)
        circuit.ramp_step_at, circuit.ramp_released, circuit.ramp_failures = now, 0, 0
    return circuit.ramp_rate


def ramp_allowance(circuit, now: datetime, *, max_window_seconds: float) -> int:
    """Kolik zaparkovaných operací smí rozsah uvolnit TEĎ: rychlost × čas od posledního uvolnění (nejvýš
    `max_window_seconds` — vynechaný tick se nedohání naráz). První uvolnění po zavření = jedna sekunda."""
    if circuit.ramp_rate is None:
        return 0
    last = circuit.ramp_released_at
    elapsed = 1.0 if last is None else max(0.0, min((now - last).total_seconds(), max_window_seconds))
    return int(math.floor(circuit.ramp_rate * elapsed))


def record_failure(circuit, policy: CircuitPolicy, now: datetime, *, reason: str | None, immediate: bool = False) -> bool:
    """
    Selhání rozsahu. Vrací True, když se circuit právě OTEVŘEL.
        CLOSED     +1 v okně (okno začíná prvním selháním a po `window_seconds` se zahazuje); práh nebo
                   `immediate` -> OPEN
        HALF_OPEN  zkouška selhala -> OPEN s delším intervalem
        OPEN       opožděný výsledek operace odeslané před otevřením: jen důkaz, stav se nemění
    """
    circuit.last_failure_at, circuit.last_failure_code = now, (reason or "")[:64] or None
    state = CircuitState(circuit.state)
    if state is CircuitState.OPEN:
        return False
    if state is CircuitState.HALF_OPEN:
        _open(circuit, policy, now, reason, readonly_probe=getattr(circuit, "probe_readonly", False))
        return True
    started = circuit.window_started_at
    if started is None or (now - started).total_seconds() > policy.window_seconds:
        circuit.window_started_at, circuit.failure_count = now, 0
    circuit.failure_count += 1
    if getattr(circuit, "ramp_rate", None) is not None:
        circuit.ramp_failures = (circuit.ramp_failures or 0) + 1   # 8A-SCALE-1F: chybovost náběhu
    if immediate or circuit.failure_count >= policy.failure_threshold:
        _open(circuit, policy, now, reason, readonly_probe=immediate)
        return True
    return False


def record_success(circuit, policy: CircuitPolicy, now: datetime) -> bool:
    """
    Trasa přes rozsah prokazatelně funguje. Vrací True, když se circuit právě ZAVŘEL.
        CLOSED     čítač selhání a okno se nulují
        HALF_OPEN  -> CLOSED; `open_count` se nuluje, začíná řízený náběh (`ramp_until`) a ohraničené
                   uvolňování čekajících operací (`release_pending`)
        OPEN       opožděný úspěch operace odeslané před otevřením: stav se nemění (rozhodne zkouška)
    """
    circuit.last_success_at = now
    state = CircuitState(circuit.state)
    if state is CircuitState.OPEN:
        return False
    circuit.failure_count, circuit.window_started_at = 0, None
    if state is CircuitState.CLOSED:
        return False
    circuit.state = CircuitState.CLOSED.value
    circuit.open_count = 0
    circuit.open_until = circuit.probe_operation_id = circuit.probe_expires_at = None
    circuit.closed_at = now
    circuit.ramp_until = now + timedelta(seconds=policy.ramp_seconds) if policy.ramp_seconds > 0 else None
    circuit.release_pending = True
    # 8A-SCALE-1F: uvolňování zaparkovaných operací začíná na startovní rychlosti a nabíhá (ramp_step).
    circuit.ramp_rate, circuit.ramp_step_at, circuit.ramp_released_at = policy.ramp_start_per_second, now, None
    circuit.ramp_released = circuit.ramp_failures = 0
    circuit.probe_readonly = False
    circuit.reason = None
    return True


def throttle_level_at(circuit, policy: CircuitPolicy, now: datetime) -> int:
    """Úroveň omezení v čase `now`: po `throttled_until` klesá o 1 za každých `throttle_decay_seconds`."""
    level, until = circuit.throttle_level or 0, circuit.throttled_until
    if level <= 0 or until is None:
        return 0
    if now < until or policy.throttle_decay_seconds <= 0:
        return level
    return max(0, level - int((now - until).total_seconds() // policy.throttle_decay_seconds))


def record_throttle(circuit, policy: CircuitPolicy, now: datetime, retry_after: float | None) -> None:
    """
    Provider omezuje požadavky (RATE_LIMITED). Do `throttled_until` se pro něj nic neuvolní; potom je jeho
    rozpočet dělený 2^úroveň a úroveň postupně klesá. Úroveň roste jen NOVOU epizodou (omezení, které
    přišlo až po uplynutí předchozího `throttled_until`) — sto souběžných odpovědí RATE_LIMITED je jedna
    epizoda, ne sto.
    """
    delay = policy.open_seconds if retry_after is None else float(retry_after)
    delay = max(0.0, min(delay, policy.max_retry_after_seconds))
    until = now + timedelta(seconds=delay)
    previous = circuit.throttled_until
    if previous is None or now >= previous:
        circuit.throttle_level = min(policy.throttle_max_level, throttle_level_at(circuit, policy, now) + 1)
    if previous is None or until > previous:
        circuit.throttled_until = until
    circuit.last_failure_at, circuit.last_failure_code = now, "RATE_LIMITED"


def advance(circuit, policy: CircuitPolicy, now: datetime) -> bool:
    """Časové přechody (volá dispatcher každý tick). Vrací True, když se řádek změnil.
        OPEN po `open_until` -> HALF_OPEN · zkouška bez výsledku po `probe_expires_at` se uvolní ·
        doběhlý náběh a zcela vyprchalé omezení se smažou."""
    changed = False
    state = CircuitState(circuit.state)
    if state is CircuitState.OPEN and circuit.open_until is not None and circuit.open_until <= now:
        circuit.state = CircuitState.HALF_OPEN.value
        circuit.probe_operation_id = circuit.probe_expires_at = None
        changed = True
    elif (state is CircuitState.HALF_OPEN and circuit.probe_operation_id is not None
          and circuit.probe_expires_at is not None and circuit.probe_expires_at <= now):
        circuit.probe_operation_id = circuit.probe_expires_at = None
        changed = True
    if circuit.ramp_until is not None and circuit.ramp_until <= now:
        circuit.ramp_until = None
        changed = True
    if circuit.throttled_until is not None and throttle_level_at(circuit, policy, now) == 0 and circuit.throttled_until <= now:
        circuit.throttled_until, circuit.throttle_level = None, 0
        changed = True
    return changed


def effective_limit(limit: int, circuit, policy: CircuitPolicy, now: datetime) -> int:
    """Rozpočet rozsahu po zohlednění náběhu (po zavření circuitu roste lineárně od 1 do `limit` během
    `ramp_seconds`) a omezení providera (`limit` / 2^úroveň). Nikdy méně než 1."""
    if circuit is None:
        return limit
    value = limit
    if circuit.ramp_until is not None and circuit.closed_at is not None and now < circuit.ramp_until:
        total = (circuit.ramp_until - circuit.closed_at).total_seconds()
        elapsed = max(0.0, (now - circuit.closed_at).total_seconds())
        if total > 0:
            value = min(value, int(math.floor(limit * elapsed / total)))
    level = throttle_level_at(circuit, policy, now)
    if level > 0:
        value = min(value, limit >> level)
    return max(1, value)


# --- rozpočty ------------------------------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class DispatchLimits:
    """Souběžnost fyzických operací — vše z konfigurace; provider smí mít vlastní hodnotu
    (`esl_provider_connections.limits["max_concurrent_operations"]`)."""
    global_limit: int = 200
    provider_limit: int = 100
    store_limit: int = 20
    gateway_limit: int = 10
    verify_limit: int = 40
    maintenance_share: float = 0.25
    aging_seconds: float = 300.0
    provider_overrides: Mapping = field(default_factory=dict)

    def provider(self, provider_connection_id) -> int:
        return int(self.provider_overrides.get(provider_connection_id, self.provider_limit))

    @property
    def maintenance_limit(self) -> int:
        return max(1, int(math.floor(self.global_limit * self.maintenance_share)))


def provider_limit_of(limits: Mapping | None) -> int | None:
    """Vlastní rozpočet provider connection z jejího JSONB `limits`; None = výchozí z konfigurace."""
    value = (limits or {}).get("max_concurrent_operations")
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        return None
    return value


_VERIFY_STATUSES = frozenset({OperationStatus.VERIFY_REQUIRED.value, OperationStatus.ACCEPTED.value})


def is_verification(status: str, kind: str) -> bool:
    """Dalším fyzickým krokem operace je DOTAZ (ověření) — čerpá i vlastní rozpočet ověřování."""
    return status in _VERIFY_STATUSES or kind == HardwareOperationKind.VERIFY.value


@dataclass(frozen=True, slots=True)
class Candidate:
    """Operace, o které dispatcher rozhoduje (řádek kandidátního dotazu) i aktivní operace v `Usage`."""
    id: uuid.UUID
    tenant_id: uuid.UUID
    store_id: uuid.UUID | None
    provider_connection_id: uuid.UUID | None
    gateway_id: uuid.UUID | None
    device_id: uuid.UUID
    priority: int
    status: str
    kind: str
    next_attempt_at: datetime | None = None
    created_at: datetime | None = None

    @property
    def verification(self) -> bool:
        return is_verification(self.status, self.kind)

    @property
    def fairness_key(self):
        """Prodejna; operace bez prodejny sdílí jednu řadu na tenant."""
        return self.store_id if self.store_id is not None else self.tenant_id


class Usage:
    """Kolik fyzických operací je právě aktivních na každé úrovni hierarchie."""

    def __init__(self, active: Iterable[Candidate] = ()):
        self.total = 0
        self.providers: Counter = Counter()
        self.stores: Counter = Counter()
        self.gateways: Counter = Counter()
        self.devices: Counter = Counter()
        self.verify = 0
        self.maintenance = 0
        for item in active:
            self.add(item)

    def add(self, item: Candidate) -> None:
        self.total += 1
        if item.provider_connection_id is not None:
            self.providers[item.provider_connection_id] += 1
        if item.store_id is not None:
            self.stores[item.store_id] += 1
        if item.gateway_id is not None:
            self.gateways[item.gateway_id] += 1
        self.devices[item.device_id] += 1
        if item.verification:
            self.verify += 1
        if item.priority >= Priority.MAINTENANCE:
            self.maintenance += 1


class BlockReason(str, enum.Enum):
    DEVICE_BUSY = "DEVICE_BUSY"
    GLOBAL_BUDGET = "GLOBAL_BUDGET"
    PROVIDER_BUDGET = "PROVIDER_BUDGET"
    STORE_BUDGET = "STORE_BUDGET"
    GATEWAY_BUDGET = "GATEWAY_BUDGET"
    VERIFY_BUDGET = "VERIFY_BUDGET"
    MAINTENANCE_SHARE = "MAINTENANCE_SHARE"
    CIRCUIT_OPEN = "CIRCUIT_OPEN"
    CIRCUIT_HALF_OPEN = "CIRCUIT_HALF_OPEN"
    PROVIDER_THROTTLED = "PROVIDER_THROTTLED"
    STORE_MODE = "STORE_MODE"           # 8A-2B-11: prodejna není LIVE — operace se neodloží, ale zruší


@dataclass(frozen=True, slots=True)
class Block:
    reason: BlockReason
    scope: str                          # GLOBAL / PROVIDER_CONNECTION / STORE / GATEWAY / DEVICE / VERIFY / MAINTENANCE
    circuit_state: str | None = None
    until: datetime | None = None       # kdy má smysl to zkusit znovu (omezení providera)
    detail: str | None = None           # STORE_MODE: režim prodejny (SHADOW / PAUSED)

    @property
    def connectivity(self) -> bool:
        return self.reason in (BlockReason.CIRCUIT_OPEN, BlockReason.CIRCUIT_HALF_OPEN)


class CircuitView:
    """Circuity, které právě něco omezují (klíč rozsahu -> řádek / objekt se stejnými atributy)."""

    def __init__(self, circuits: Iterable = (), policy: CircuitPolicy | None = None):
        self.policy = policy or CircuitPolicy()
        self.by_key = {circuit.scope_key: circuit for circuit in circuits}

    def of(self, scope: CircuitScope, item: Candidate):
        key = scope_key(scope, item.provider_connection_id, item.store_id, item.gateway_id)
        return self.by_key.get(key) if key is not None else None

    def gate(self, item: Candidate, now: datetime) -> Block | None:
        """Smí operace přes všechny rozsahy své trasy? OPEN blokuje vždy, HALF_OPEN pustí jen svou
        zkušební operaci, omezený provider nepustí nic do `throttled_until`."""
        for scope in _SCOPE_ORDER:
            circuit = self.of(scope, item)
            if circuit is None:
                continue
            if circuit.state == CircuitState.OPEN.value:
                return Block(BlockReason.CIRCUIT_OPEN, scope.value, circuit.state)
            if circuit.state == CircuitState.HALF_OPEN.value and circuit.probe_operation_id != item.id:
                return Block(BlockReason.CIRCUIT_HALF_OPEN, scope.value, circuit.state)
            if circuit.throttled_until is not None and now < circuit.throttled_until:
                return Block(BlockReason.PROVIDER_THROTTLED, scope.value, circuit.state, circuit.throttled_until)
        return None

    def limit(self, scope: CircuitScope, item: Candidate, limit: int, now: datetime) -> int:
        return effective_limit(limit, self.of(scope, item), self.policy, now)


def _share(limit: int, share: float) -> int:
    return limit if share >= 1.0 else max(1, int(math.floor(limit * share)))


def check_capacity(item: Candidate, usage: Usage, limits: DispatchLimits, circuits: CircuitView, now: datetime, *,
                   share: float = 1.0) -> Block | None:
    """
    HIERARCHICKÉ pravidlo: None = kapacitu mají všechny úrovně (zařízení, globální, provider, prodejna,
    gateway, ověřování, podíl údržby); jinak první vyčerpaná úroveň. `share` < 1 zmenší každý rozpočet
    (přímé provedení mimo dispatcher smí použít jen část, zbytek je vyhrazen frontě dispatcheru).
    """
    if usage.devices[item.device_id] > 0:
        return Block(BlockReason.DEVICE_BUSY, "DEVICE")
    if usage.total >= _share(limits.global_limit, share):
        return Block(BlockReason.GLOBAL_BUDGET, "GLOBAL")
    provider = item.provider_connection_id
    if provider is not None:
        allowed = circuits.limit(CircuitScope.PROVIDER_CONNECTION, item, limits.provider(provider), now)
        if usage.providers[provider] >= _share(allowed, share):
            return Block(BlockReason.PROVIDER_BUDGET, CircuitScope.PROVIDER_CONNECTION.value)
    if item.store_id is not None:
        allowed = circuits.limit(CircuitScope.STORE, item, limits.store_limit, now)
        if usage.stores[item.store_id] >= _share(allowed, share):
            return Block(BlockReason.STORE_BUDGET, CircuitScope.STORE.value)
    if item.gateway_id is not None:
        allowed = circuits.limit(CircuitScope.GATEWAY, item, limits.gateway_limit, now)
        if usage.gateways[item.gateway_id] >= _share(allowed, share):
            return Block(BlockReason.GATEWAY_BUDGET, CircuitScope.GATEWAY.value)
    if item.verification and usage.verify >= _share(limits.verify_limit, share):
        return Block(BlockReason.VERIFY_BUDGET, "VERIFY")
    if item.priority >= Priority.MAINTENANCE and usage.maintenance >= _share(limits.maintenance_limit, share):
        return Block(BlockReason.MAINTENANCE_SHARE, "MAINTENANCE")
    return None


def store_mode_block(item: Candidate, store_mode: str | None) -> Block | None:
    """8A-2B-11: režim prodejny. Mimo LIVE smí doběhnout jen ověření příkazu za hranicí odeslání
    (`store_mode.allows_step`); cokoliv jiného se nesmí provést a operace se ruší — nečeká."""
    if allows_step(store_mode, status=item.status, kind=item.kind):
        return None
    return Block(BlockReason.STORE_MODE, CircuitScope.STORE.value, detail=store_mode)


def admit(item: Candidate, usage: Usage, limits: DispatchLimits, circuits: CircuitView, now: datetime, *,
          share: float = 1.0, store_mode: str | None = None) -> Block | None:
    """JEDINÁ vstupní kontrola fyzického kroku (tick dispatcheru i přímé provedení): režim prodejny,
    konektivita (circuit / omezení providera) a pak rozpočty. None = operaci lze fyzicky provést.
    `store_mode` = režim prodejny operace přečtený volajícím v TÉŽE transakci (None = LIVE)."""
    return (store_mode_block(item, store_mode) or circuits.gate(item, now)
            or check_capacity(item, usage, limits, circuits, now, share=share))


# --- férový výběr --------------------------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class Decision:
    """Jedno rozhodnutí dispatcheru — strojově čitelný důkaz (log `hardware_dispatch_decision`)."""
    candidate: Candidate
    released: bool
    effective_priority: int
    block: Block | None = None


@dataclass(slots=True)
class Selection:
    released: list[Candidate] = field(default_factory=list)
    decisions: list[Decision] = field(default_factory=list)
    cursor: object | None = None        # prodejna, která dostala slot jako poslední (pro další tick)
    unevaluated: int = 0                # kandidáti, na které nedošlo (globální rozpočet se vyčerpal)


def rotate(keys: Iterable, cursor) -> list:
    """Deterministické pořadí prodejen pro round-robin: seřazené a pootočené ZA kurzor z minulého ticku."""
    ordered = sorted(keys, key=str)
    if cursor is None:
        return ordered
    marker = str(cursor)
    for index, key in enumerate(ordered):
        if str(key) > marker:
            return ordered[index:] + ordered[:index]
    return ordered


def select(candidates: Iterable[Candidate], usage: Usage, limits: DispatchLimits, circuits: CircuitView, now: datetime, *,
           cursor=None, max_release: int | None = None, store_modes: Mapping | None = None, per_round: int = 1) -> Selection:
    """
    FÉROVÝ výběr z ohraničené množiny kandidátů (8A-SCALE-1F, ADR 8A-SCALE-1F/3). `usage` se průběžně doplňuje
    o uvolněné operace.

        1) PŘÍKAZY ČLOVĚKA (třída OPERATOR_COMMAND přidělená při vzniku — ne získaná stárnutím) jdou první,
           round-robin přes své prodejny,
        2) vše ostatní: round-robin přes prodejny v pořadí pootočeném ZA `cursor`; v jednom kole dostane každá
           prodejna nejvýš `per_round` operací a kola se opakují, dokud nedojdou rozpočty nebo kandidáti,
        3) uvnitř prodejny rozhoduje efektivní priorita (po stárnutí) a pak doba čekání; kandidát, kterému brání
           rozpočet / circuit, se přeskočí a slot dostane další kandidát téže prodejny,
        4) konec, jakmile je vyčerpán globální rozpočet nebo `max_release`.

    Priorita tedy neurčuje, KTERÁ prodejna je na řadě — jen co z ní půjde první. Prodejna se způsobilou prací
    dostane slot v každém oběhu kurzoru; frontu s nižší prioritou nebo mladšími operacemi nelze vyhladovět.
    `Selection.cursor` = poslední prodejna obsloužená v PRVNÍM kole (další výběr pokračuje za ní; druhé a další
    kolo kurzor neposouvá — jinak by se vracel na začátek rotace a konec pořadí by čekal na každém ticku znovu).
    `store_modes` (8A-2B-11) = {store_id: režim} prodejen mimo LIVE; jejich operace projdou jen s ověřením.
    """
    store_modes = store_modes or {}
    selection = Selection(cursor=cursor)
    per_round = max(1, int(per_round))
    operator: dict = {}
    regular: dict = {}
    total = 0
    for item in candidates:
        waited = (now - item.next_attempt_at).total_seconds() if item.next_attempt_at is not None else 0.0
        effective = effective_priority(item.priority, waited, limits.aging_seconds)
        queues = operator if item.priority <= Priority.OPERATOR_COMMAND else regular
        queues.setdefault(item.fairness_key, []).append((effective, item))
        total += 1
    evaluated = 0
    budget = max_release if max_release is not None else limits.global_limit

    def exhausted() -> bool:
        return len(selection.released) >= budget or usage.total >= limits.global_limit

    def rounds(queues: dict) -> object | None:
        """Round-robin nad jednou třídou front. Vrací poslední prodejnu obslouženou v prvním kole."""
        nonlocal evaluated
        for queue in queues.values():
            # pop() bere z konce: nejvyšší efektivní priorita, pak nejdéle čekající.
            queue.sort(key=lambda pair: (pair[0], pair[1].next_attempt_at or now, pair[1].created_at or now, str(pair[1].id)),
                       reverse=True)
        order = rotate(queues, cursor)
        first_round, last_served = True, None
        while order and not exhausted():
            remaining = []
            for key in order:
                if exhausted():
                    break
                queue, taken = queues[key], 0
                while queue and taken < per_round and not exhausted():
                    effective, item = queue.pop()
                    evaluated += 1
                    block = admit(item, usage, limits, circuits, now, store_mode=store_modes.get(item.store_id))
                    if block is None:
                        usage.add(item)
                        selection.released.append(item)
                        selection.decisions.append(Decision(item, True, effective))
                        taken += 1
                        if first_round:
                            last_served = key
                        continue
                    selection.decisions.append(Decision(item, False, effective, block))
                    if block.reason is BlockReason.GLOBAL_BUDGET:
                        break
                if queue:
                    remaining.append(key)
            order, first_round = remaining, False
        return last_served

    served_operator = rounds(operator) if operator else None
    served_regular = rounds(regular) if regular and not exhausted() else None
    if served_regular is not None:
        selection.cursor = served_regular
    elif served_operator is not None and not regular:
        selection.cursor = served_operator
    selection.unevaluated = total - evaluated
    return selection


def force_open(circuit, policy: CircuitPolicy, now: datetime, *, reason: str) -> bool:
    """8A-2B-8: PROAKTIVNÍ otevření circuitu (gateway je podle health OFFLINE) — bez čekání na práh selhání.
    Jen z CLOSED; vrací True, když se circuit právě otevřel. Zavřít ho umí i nadále jen zkouška v HALF_OPEN."""
    if CircuitState(circuit.state) is not CircuitState.CLOSED:
        return False
    _open(circuit, policy, now, reason)
    return True
