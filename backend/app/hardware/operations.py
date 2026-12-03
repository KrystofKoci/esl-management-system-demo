"""
8A-2B-6: slovník a POLITIKA trvalých hardware operací. Čisté funkce — žádná DB, žádné I/O.

    ESLUpdateJob / ESLUpdateJobItem   obchodní záměr: PROČ se má něco změnit a kterých zařízení se to týká
    HardwareOperation                 fyzické provedení: CO se má stát proti hardware, co se stalo, kolikrát
    HardwareOperationAttempt          neměnný důkaz o jednom fyzickém kroku (odeslání / dotaz)

STATE vs. COMMAND
    STATE   ("hardware má skončit ve stavu X": SET_DISPLAY, CONFIGURE) — novější cíl nahradí starší,
            dokud operace není terminální. Na zařízení je nejvýš JEDNA otevřená SET_DISPLAY operace.
    COMMAND ("proveď akci": IDENTIFY, PROVISION, ...) — nikdy se neslučují; dva požadavky = dvě operace.

STAVY
    QUEUED                čeká na executor (PostgreSQL je pravda; Celery jen urychluje)
    DISPATCHING           executor drží lease, hranice odeslání NEBYLA překročena: převzetí bez okamžitého
                          odeslání, nebo krok, jehož hranici něco zablokovalo. Běžné synchronní provedení
                          jde z QUEUED rovnou do SUBMITTED jedním commitem (8A-2B-6P).
    SUBMITTED             zapsáno a COMMITNUTO před voláním adaptéru: příkaz od teď mohl dorazit k providerovi
                          (i kdyby proces spadl dřív, než adaptér zavolal — pak stojí jen zbytečné ověření)
    ACCEPTED              příkaz přijat, důkaz ale nestačí na požadovanou úroveň potvrzení
    VERIFY_REQUIRED       výsledek odeslání je nejistý — další fyzický krok smí být jen dotaz
    RETRY_WAIT            dočasné selhání, další odeslání nejdřív v `next_attempt_at`
    WAITING_CONNECTIVITY  trasa operace je nedostupná (8A-2B-7): circuit jejího rozsahu je otevřený, nebo
                          odeslání skončilo nedosažitelností providera / prodejny / gateway. S termínem
                          (`next_attempt_at`) ji dispatcher zkusí znovu; BEZ termínu je "zaparkovaná" za
                          otevřeným circuitem a uvolní ji až jeho zavření (ohraničeně, s jitterem)
    CONFIRMED / FAILED / CANCELLED / SUPERSEDED / EXPIRED   terminální

POČÍTÁNÍ POKUSŮ (na jednu cílovou generaci operace)
    attempt_count   fyzická ODESLÁNÍ, která překročila hranici odeslání — jen ta čerpají `max_attempts`
    verify_count    DOTAZY (readback); rozpočet odeslání nečerpají, mají vlastní mez MAX_VERIFY_ATTEMPTS
Sloučení na novější cíl (nová generace) oba čítače nuluje.

IDEMPOTENCE: `idempotency_key(operation_id, generation)`. Opakované odeslání téhož cíle má stejný klíč,
sloučení na nový desired obsah zvedne generaci a tím i klíč; příkaz má generaci 1 po celý život.

Rozpočty souběžnosti, férové plánování, priority a circuit breaker jsou v app/hardware/dispatch.py
(8A-2B-7). Co sem NEPATŘÍ (2B-8): vyhodnocování health, incidenty.
"""
import enum
import uuid
from dataclasses import dataclass

from app.hardware.contracts import ConfirmationLevel, OperationKind, OutcomeClass, SubmitOutcome
from app.hardware.display_state import level_satisfies


class HardwareOperationKind(str, enum.Enum):
    SET_DISPLAY = "SET_DISPLAY"
    PROVISION = "PROVISION"
    DEPROVISION = "DEPROVISION"
    IDENTIFY = "IDENTIFY"
    FLASH_LED = "FLASH_LED"
    FIRMWARE_UPDATE = "FIRMWARE_UPDATE"
    CONFIGURE = "CONFIGURE"
    RESET = "RESET"
    VERIFY = "VERIFY"


class SemanticsClass(str, enum.Enum):
    STATE = "STATE"
    COMMAND = "COMMAND"


class OperationStatus(str, enum.Enum):
    QUEUED = "QUEUED"
    DISPATCHING = "DISPATCHING"
    SUBMITTED = "SUBMITTED"
    ACCEPTED = "ACCEPTED"
    CONFIRMED = "CONFIRMED"
    WAITING_CONNECTIVITY = "WAITING_CONNECTIVITY"
    RETRY_WAIT = "RETRY_WAIT"
    VERIFY_REQUIRED = "VERIFY_REQUIRED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    SUPERSEDED = "SUPERSEDED"
    EXPIRED = "EXPIRED"


class AttemptKind(str, enum.Enum):
    SUBMIT = "SUBMIT"   # fyzické odeslání (čerpá attempt_count)
    QUERY = "QUERY"     # dotaz / readback (čerpá verify_count)


class FailureClass(str, enum.Enum):
    """Strojově čitelný DŮVOD selhání. Text pro člověka je zvlášť (failure_message)."""
    TRANSIENT_FAILURE = "TRANSIENT_FAILURE"            # REJECTED_TRANSIENT: dočasné odmítnutí / chyba transportu
    RATE_LIMITED = "RATE_LIMITED"
    UNREACHABLE = "UNREACHABLE"
    UNKNOWN_OUTCOME = "UNKNOWN_OUTCOME"
    DEVICE_REJECTED = "DEVICE_REJECTED"                # REJECTED_PERMANENT od hardware/providera
    AUTH_FAILED = "AUTH_FAILED"                        # i nerozřešitelné přihlašovací údaje
    PROVIDER_CONFIG_INVALID = "PROVIDER_CONFIG_INVALID"
    CAPABILITY_MISMATCH = "CAPABILITY_MISMATCH"
    NOT_SUPPORTED = "NOT_SUPPORTED"
    ADMIN_DISABLED = "ADMIN_DISABLED"                  # vypnutá connection, vypnutá/vyřazená/neaktivní gateway
    LIFECYCLE_BLOCKED = "LIFECYCLE_BLOCKED"            # lifecycle zařízení operaci nedovoluje
    CONTENT_MISMATCH = "CONTENT_MISMATCH"              # readback doložil jiný obsah, než byl odeslán
    PAYLOAD_UNAVAILABLE = "PAYLOAD_UNAVAILABLE"        # uložený render chybí nebo neodpovídá cíli
    DEADLINE_EXCEEDED = "DEADLINE_EXCEEDED"
    INTERNAL_ERROR = "INTERNAL_ERROR"


class UnknownOutcomePolicy(str, enum.Enum):
    VERIFY_FIRST = "VERIFY_FIRST"   # nejdřív dotaz; znovu odeslat smí až doložený nezdar
    SAFE_REPEAT = "SAFE_REPEAT"     # opakování je neškodné (bliknutí navíc)
    NO_REPEAT = "NO_REPEAT"         # nic se samo neopakuje ani neověřuje — rozhoduje člověk


HARDWARE_OPERATION_KINDS = tuple(kind.value for kind in HardwareOperationKind)
SEMANTICS_CLASSES = tuple(item.value for item in SemanticsClass)
OPERATION_STATUSES = tuple(status.value for status in OperationStatus)
ATTEMPT_KINDS = tuple(kind.value for kind in AttemptKind)
FAILURE_CLASSES = tuple(item.value for item in FailureClass)
OUTCOME_CLASSES = tuple(item.value for item in OutcomeClass)

TERMINAL_STATUSES = ("CONFIRMED", "FAILED", "CANCELLED", "SUPERSEDED", "EXPIRED")
# Vše netermální = operace je "otevřená" (viz částečný UNIQUE index pro SET_DISPLAY).
OPEN_STATUSES = tuple(status for status in OPERATION_STATUSES if status not in TERMINAL_STATUSES)
# Stavy čekající na `next_attempt_at` (recovery sweep je hledá přes částečný index).
WAITING_STATUSES = ("QUEUED", "RETRY_WAIT", "VERIFY_REQUIRED", "ACCEPTED", "WAITING_CONNECTIVITY")

DEFAULT_MAX_ATTEMPTS = 3
MAX_VERIFY_ATTEMPTS = 3
# Lease: jak dlouho smí executor držet operaci bez zápisu výsledku. Po uplynutí ji převezme recovery.
LEASE_SECONDS = 120
# QUEUED operaci normálně hned převezme executor; sweep ji bere až po této lhůtě (ztracený enqueue).
ENQUEUE_GRACE_SECONDS = 60
# Příkaz operátora, který čeká déle, se už neprovede (štítek nemá blikat hodiny po požadavku).
IDENTIFY_DEADLINE_SECONDS = 60
VERIFY_DEADLINE_SECONDS = 60
# retry_after od providera se respektuje, ale ne bez mezí (chybná hodnota nesmí operaci uspat na dny).
MAX_RETRY_AFTER_SECONDS = 3600.0
RETRY_BASE_SECONDS = 5


def retry_backoff_seconds(attempts: int) -> int:
    """Lineární backoff podle počtu už provedených pokusů (5 s, 10 s, 15 s, ...) — stejný vzorec,
    jakým se od PROMO-2.1 plánuje automatický retry položky update jobu."""
    return RETRY_BASE_SECONDS * max(1, attempts)


@dataclass(frozen=True, slots=True)
class KindPolicy:
    semantics: SemanticsClass
    # Jak se druh operace odešle přes Adapter Contract v2. None = submit neexistuje (VERIFY je dotaz;
    # FLASH_LED / CONFIGURE kontrakt zatím nemá -> NOT_SUPPORTED bez volání adaptéru).
    contract_kind: OperationKind | None
    unknown_outcome: UnknownOutcomePolicy
    # Úroveň důkazu, od které je operace CONFIRMED. None = požadavek connection na obsah displeje.
    completion_level: ConfirmationLevel | None
    # Lifecycle stavy zařízení, ve kterých se operace smí fyzicky provést.
    allowed_lifecycle: frozenset[str]
    deadline_seconds: int | None = None
    max_attempts: int = DEFAULT_MAX_ATTEMPTS


_ACTIVE = frozenset({"ACTIVE"})
_OPERATIONAL = frozenset({"ACTIVE", "SUSPENDED"})

# JEDINÉ místo, které říká, jak se který druh operace chová (včetně nejistého výsledku).
KIND_POLICIES: dict[HardwareOperationKind, KindPolicy] = {
    HardwareOperationKind.SET_DISPLAY: KindPolicy(
        SemanticsClass.STATE, OperationKind.DISPLAY_UPDATE, UnknownOutcomePolicy.VERIFY_FIRST, None, _ACTIVE),
    HardwareOperationKind.CONFIGURE: KindPolicy(
        SemanticsClass.STATE, None, UnknownOutcomePolicy.VERIFY_FIRST, ConfirmationLevel.DEVICE_ACKNOWLEDGED, _ACTIVE),
    HardwareOperationKind.PROVISION: KindPolicy(
        SemanticsClass.COMMAND, OperationKind.PROVISION, UnknownOutcomePolicy.VERIFY_FIRST,
        ConfirmationLevel.DEVICE_ACKNOWLEDGED, frozenset({"REGISTERED", "PROVISIONING"})),
    HardwareOperationKind.DEPROVISION: KindPolicy(
        SemanticsClass.COMMAND, OperationKind.DEPROVISION, UnknownOutcomePolicy.VERIFY_FIRST,
        ConfirmationLevel.DEVICE_ACKNOWLEDGED, frozenset({"DEPROVISIONING"})),
    HardwareOperationKind.IDENTIFY: KindPolicy(
        SemanticsClass.COMMAND, OperationKind.IDENTIFY, UnknownOutcomePolicy.SAFE_REPEAT,
        ConfirmationLevel.PROVIDER_ACCEPTED, _OPERATIONAL, deadline_seconds=IDENTIFY_DEADLINE_SECONDS),
    HardwareOperationKind.FLASH_LED: KindPolicy(
        SemanticsClass.COMMAND, None, UnknownOutcomePolicy.SAFE_REPEAT, ConfirmationLevel.PROVIDER_ACCEPTED,
        _OPERATIONAL, deadline_seconds=IDENTIFY_DEADLINE_SECONDS),
    HardwareOperationKind.FIRMWARE_UPDATE: KindPolicy(
        SemanticsClass.COMMAND, OperationKind.FIRMWARE_UPDATE, UnknownOutcomePolicy.NO_REPEAT,
        ConfirmationLevel.DEVICE_ACKNOWLEDGED, _ACTIVE, max_attempts=1),
    HardwareOperationKind.RESET: KindPolicy(
        SemanticsClass.COMMAND, OperationKind.REBOOT, UnknownOutcomePolicy.NO_REPEAT,
        ConfirmationLevel.DEVICE_ACKNOWLEDGED, _OPERATIONAL, max_attempts=1),
    HardwareOperationKind.VERIFY: KindPolicy(
        SemanticsClass.COMMAND, None, UnknownOutcomePolicy.SAFE_REPEAT, ConfirmationLevel.PROVIDER_ACCEPTED,
        frozenset({"REGISTERED", "PROVISIONING", "PROVISIONING_FAILED", "ACTIVE", "SUSPENDED"}),
        deadline_seconds=VERIFY_DEADLINE_SECONDS, max_attempts=1),
}

STATE_KINDS = tuple(kind.value for kind, policy in KIND_POLICIES.items() if policy.semantics is SemanticsClass.STATE)


def policy_for(kind: HardwareOperationKind | str) -> KindPolicy:
    return KIND_POLICIES[HardwareOperationKind(kind)]


def idempotency_key(operation_id: uuid.UUID, generation: int) -> str:
    """Stabilní identita JEDNOHO cíle operace: stejná pro každé opakované odeslání téže generace,
    jiná po sloučení na novější desired obsah. Neobsahuje nic tajného ani obchodního."""
    return f"{operation_id.hex}:{generation}"


# --- klasifikace selhání -----------------------------------------------------------------------------

# Kódy fail-closed kontroly topologie (app/hardware/compat.py) -> důvod. Hardware nebyl osloven.
_CONFIGURATION_FAILURES = {
    "DEVICE_NOT_LINKED": FailureClass.PROVIDER_CONFIG_INVALID,
    "PROVIDER_CONNECTION_MISSING": FailureClass.PROVIDER_CONFIG_INVALID,
    "GATEWAY_MISSING": FailureClass.PROVIDER_CONFIG_INVALID,
    "ADAPTER_UNAVAILABLE": FailureClass.PROVIDER_CONFIG_INVALID,
    "PROVIDER_CONNECTION_DISABLED": FailureClass.ADMIN_DISABLED,
    "GATEWAY_NOT_ACTIVE": FailureClass.ADMIN_DISABLED,
    "GATEWAY_DISABLED": FailureClass.ADMIN_DISABLED,
    "GATEWAY_RETIRED": FailureClass.ADMIN_DISABLED,
    "CREDENTIALS_UNAVAILABLE": FailureClass.AUTH_FAILED,
}

_OUTCOME_FAILURES = {
    OutcomeClass.REJECTED_PERMANENT: FailureClass.DEVICE_REJECTED,
    OutcomeClass.REJECTED_TRANSIENT: FailureClass.TRANSIENT_FAILURE,
    OutcomeClass.UNREACHABLE: FailureClass.UNREACHABLE,
    OutcomeClass.RATE_LIMITED: FailureClass.RATE_LIMITED,
    OutcomeClass.AUTH_FAILED: FailureClass.AUTH_FAILED,
    OutcomeClass.UNKNOWN_OUTCOME: FailureClass.UNKNOWN_OUTCOME,
}


# 8A-2B-7P — normalizované kódy TRVALÝCH konfiguračních / capability selhání, které hlásí ADAPTÉR
# (`error_code`), -> důvod. Platí bez ohledu na to, jakou třídu výsledku adaptér zvolil: nikdy se
# neopakují, nikdy nejsou "nedosažitelnost" a nikdy neotevírají circuit. Kód se ukládá do `failure_code`
# operace i pokusu, takže je v běžném provozu rozlišitelný (viz `normalized_failure_of`).
TENANT_MAPPING_CONFLICT = "TENANT_MAPPING_CONFLICT"   # zařízení / účet u providera patří jinému tenantu či prodejně
UNSUPPORTED_FIRMWARE = "UNSUPPORTED_FIRMWARE"         # firmware zařízení operaci neumí
_ADAPTER_PERMANENT_FAILURES = {
    TENANT_MAPPING_CONFLICT: FailureClass.PROVIDER_CONFIG_INVALID,
    UNSUPPORTED_FIRMWARE: FailureClass.NOT_SUPPORTED,
    "CAPABILITY_MISMATCH": FailureClass.CAPABILITY_MISMATCH,
}


def is_permanent_code(code: str | None) -> bool:
    """Adaptér nahlásil trvalý konfigurační / capability problém (viz `_ADAPTER_PERMANENT_FAILURES`)."""
    return code in _ADAPTER_PERMANENT_FAILURES


def configuration_failure_class(code: str) -> FailureClass:
    return _CONFIGURATION_FAILURES.get(code, FailureClass.PROVIDER_CONFIG_INVALID)


def is_configuration_code(code: str | None) -> bool:
    """Kód fail-closed kontroly topologie — hardware nebyl osloven, o konektivitě neříká nic."""
    return code in _CONFIGURATION_FAILURES


# --- rozsah nedosažitelnosti (8A-2B-7) -----------------------------------------------------------------

class ConnectivityScope(str, enum.Enum):
    """KDE na trase ke štítku selhání vzniklo. Jen PROVIDER / STORE / GATEWAY jsou "konektivita" (operace
    čeká ve WAITING_CONNECTIVITY a selhání se počítá circuit breakeru); DEVICE je vlastnost zařízení."""
    PROVIDER = "PROVIDER"
    STORE = "STORE"
    GATEWAY = "GATEWAY"
    DEVICE = "DEVICE"


# Normalizované kódy nedosažitelnosti, které adaptér vrací v `error_code` -> rozsah. Kód, který tu není,
# rozsah NEMÁ: operace se chová jako u nedosažitelného zařízení a žádný circuit se neotevírá.
CONNECTIVITY_ERROR_SCOPES = {
    "DEVICE_OFFLINE": ConnectivityScope.DEVICE,
    "DEVICE_UNRESPONSIVE": ConnectivityScope.DEVICE,
    "GATEWAY_OFFLINE": ConnectivityScope.GATEWAY,
    "GATEWAY_UNREACHABLE": ConnectivityScope.GATEWAY,
    "STORE_OFFLINE": ConnectivityScope.STORE,
    "STORE_UNREACHABLE": ConnectivityScope.STORE,
    "PROVIDER_UNAVAILABLE": ConnectivityScope.PROVIDER,
    "PROVIDER_UNREACHABLE": ConnectivityScope.PROVIDER,
    "TRANSPORT_ERROR": ConnectivityScope.PROVIDER,
}
ROUTE_SCOPES = frozenset({ConnectivityScope.PROVIDER, ConnectivityScope.STORE, ConnectivityScope.GATEWAY})
# Opakování operace, která čeká na konektivitu, zatímco je circuit jejího rozsahu ještě zavřený.
CONNECTIVITY_BACKOFF_MAX_SECONDS = 300


def connectivity_scope_of(outcome_class: OutcomeClass, error_code: str | None) -> ConnectivityScope | None:
    """Rozsah nedosažitelnosti z normalizovaného výsledku; None = výsledek rozsah neurčuje."""
    if outcome_class not in (OutcomeClass.UNREACHABLE, OutcomeClass.REJECTED_TRANSIENT) or is_permanent_code(error_code):
        return None
    return CONNECTIVITY_ERROR_SCOPES.get(error_code or "")


def connectivity_backoff_seconds(attempts: int) -> int:
    return min(CONNECTIVITY_BACKOFF_MAX_SECONDS, retry_backoff_seconds(attempts))


# --- normalizovaná taxonomie selhání (8A-2B-7P) ---------------------------------------------------------

class NormalizedFailure(str, enum.Enum):
    """
    Provozní taxonomie selhání — JEDNA odpověď na "co se pokazilo" pro diagnostiku, API i logy. Odvozuje se
    deterministicky z toho, co je uložené (`failure_class` + `failure_code` operace / pokusu), takže
    nepotřebuje vlastní sloupec a platí i pro historii.
    """
    TRANSIENT_TRANSPORT = "TRANSIENT_TRANSPORT"          # dočasná chyba přenosu / providera
    RATE_LIMITED = "RATE_LIMITED"
    GATEWAY_UNREACHABLE = "GATEWAY_UNREACHABLE"          # nedostupná gateway nebo celá prodejna
    UNKNOWN_OUTCOME = "UNKNOWN_OUTCOME"
    DEVICE_REJECTED = "DEVICE_REJECTED"
    DEVICE_UNRESPONSIVE = "DEVICE_UNRESPONSIVE"
    CREDENTIAL_INVALID = "CREDENTIAL_INVALID"
    PROVIDER_CONFIG_INVALID = "PROVIDER_CONFIG_INVALID"
    TENANT_MAPPING_CONFLICT = "TENANT_MAPPING_CONFLICT"
    UNSUPPORTED_FIRMWARE = "UNSUPPORTED_FIRMWARE"
    CAPABILITY_MISMATCH = "CAPABILITY_MISMATCH"
    CONFIG_ERROR = "CONFIG_ERROR"                        # rozhodnutí správy / stav, který I/O nedovoluje
    # 8A-2B-8: žádná neúspěšná operace nesmí zůstat bez třídy (null = nerozlišitelné od zdravé operace).
    VERIFICATION_MISMATCH = "VERIFICATION_MISMATCH"      # readback doložil jiný obsah, než byl odeslán
    DEADLINE_EXCEEDED = "DEADLINE_EXCEEDED"              # operace se nestihla provést do termínu
    INTERNAL_ERROR = "INTERNAL_ERROR"                    # chyba platformy (i neúspěch bez uloženého důvodu)


NORMALIZED_FAILURES = tuple(item.value for item in NormalizedFailure)

_NORMALIZED_BY_CLASS = {
    FailureClass.TRANSIENT_FAILURE: NormalizedFailure.TRANSIENT_TRANSPORT,
    FailureClass.RATE_LIMITED: NormalizedFailure.RATE_LIMITED,
    FailureClass.UNKNOWN_OUTCOME: NormalizedFailure.UNKNOWN_OUTCOME,
    FailureClass.DEVICE_REJECTED: NormalizedFailure.DEVICE_REJECTED,
    FailureClass.AUTH_FAILED: NormalizedFailure.CREDENTIAL_INVALID,
    FailureClass.PROVIDER_CONFIG_INVALID: NormalizedFailure.PROVIDER_CONFIG_INVALID,
    FailureClass.CAPABILITY_MISMATCH: NormalizedFailure.CAPABILITY_MISMATCH,
    FailureClass.NOT_SUPPORTED: NormalizedFailure.CAPABILITY_MISMATCH,
    FailureClass.ADMIN_DISABLED: NormalizedFailure.CONFIG_ERROR,
    FailureClass.LIFECYCLE_BLOCKED: NormalizedFailure.CONFIG_ERROR,
    FailureClass.PAYLOAD_UNAVAILABLE: NormalizedFailure.CONFIG_ERROR,
    FailureClass.CONTENT_MISMATCH: NormalizedFailure.VERIFICATION_MISMATCH,
    FailureClass.DEADLINE_EXCEEDED: NormalizedFailure.DEADLINE_EXCEEDED,
    FailureClass.INTERNAL_ERROR: NormalizedFailure.INTERNAL_ERROR,
}
_NORMALIZED_BY_SCOPE = {
    ConnectivityScope.DEVICE: NormalizedFailure.DEVICE_UNRESPONSIVE,
    ConnectivityScope.GATEWAY: NormalizedFailure.GATEWAY_UNREACHABLE,
    ConnectivityScope.STORE: NormalizedFailure.GATEWAY_UNREACHABLE,
    ConnectivityScope.PROVIDER: NormalizedFailure.TRANSIENT_TRANSPORT,
}


def normalized_failure_of(failure_class: FailureClass | str | None, failure_code: str | None, *,
                          status: OperationStatus | str | None = None) -> NormalizedFailure | None:
    """
    (`failure_class`, `failure_code`) -> třída provozní taxonomie; None JEN u operace, která neselhala.
    8A-2B-8: každá `FailureClass` má třídu (CONTENT_MISMATCH -> VERIFICATION_MISMATCH, DEADLINE_EXCEEDED,
    INTERNAL_ERROR) a FAILED / EXPIRED operace bez uloženého důvodu (`status`) je INTERNAL_ERROR — neúspěch
    tak nikdy není nerozlišitelný od zdravé operace. Žádná z těchto tří tříd se neopakuje a neotevírá circuit.

        failure_code TENANT_MAPPING_CONFLICT / UNSUPPORTED_FIRMWARE   -> stejnojmenná třída (vždy, přednostně)
        UNREACHABLE  + kód rozsahu zařízení / neznámý kód            -> DEVICE_UNRESPONSIVE
        UNREACHABLE  + kód gateway / prodejny, "*_CIRCUIT_*"         -> GATEWAY_UNREACHABLE
        UNREACHABLE  + kód providera, "PROVIDER_CONNECTION_CIRCUIT_*"-> TRANSIENT_TRANSPORT
        TRANSIENT_FAILURE -> TRANSIENT_TRANSPORT · RATE_LIMITED · UNKNOWN_OUTCOME · DEVICE_REJECTED
        AUTH_FAILED -> CREDENTIAL_INVALID · PROVIDER_CONFIG_INVALID
        CAPABILITY_MISMATCH, NOT_SUPPORTED -> CAPABILITY_MISMATCH
        ADMIN_DISABLED, LIFECYCLE_BLOCKED, PAYLOAD_UNAVAILABLE -> CONFIG_ERROR
    """
    if failure_code == TENANT_MAPPING_CONFLICT:
        return NormalizedFailure.TENANT_MAPPING_CONFLICT
    if failure_code == UNSUPPORTED_FIRMWARE:
        return NormalizedFailure.UNSUPPORTED_FIRMWARE
    if failure_class is None:
        if status is not None and OperationStatus(status) in (OperationStatus.FAILED, OperationStatus.EXPIRED):
            return NormalizedFailure.INTERNAL_ERROR
        return None
    failure = FailureClass(failure_class)
    if failure is FailureClass.UNREACHABLE:
        code = failure_code or ""
        if code in CONNECTIVITY_ERROR_SCOPES:
            return _NORMALIZED_BY_SCOPE[CONNECTIVITY_ERROR_SCOPES[code]]
        if "CIRCUIT" in code:  # operace zaparkovaná za otevřeným circuitem (kód nese rozsah, je-li znám)
            return (NormalizedFailure.TRANSIENT_TRANSPORT if code.startswith("PROVIDER_CONNECTION")
                    else NormalizedFailure.GATEWAY_UNREACHABLE)
        return NormalizedFailure.DEVICE_UNRESPONSIVE
    return _NORMALIZED_BY_CLASS.get(failure)


def failure_class_of(outcome_class: OutcomeClass, error_code: str | None) -> FailureClass | None:
    """Normalizovaný důvod pro výsledek volání adaptéru; None u úspěchu."""
    if outcome_class in (OutcomeClass.ACCEPTED, OutcomeClass.CONFIRMED):
        return None
    if error_code in _CONFIGURATION_FAILURES:
        return _CONFIGURATION_FAILURES[error_code]
    if error_code in _ADAPTER_PERMANENT_FAILURES:
        return _ADAPTER_PERMANENT_FAILURES[error_code]
    if outcome_class is OutcomeClass.REJECTED_PERMANENT and error_code == "NOT_SUPPORTED":
        return FailureClass.NOT_SUPPORTED
    return _OUTCOME_FAILURES[outcome_class]


# --- přechody ----------------------------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class Transition:
    """Rozhodnutí o dalším stavu operace. `delay_seconds` = za jak dlouho smí přijít další krok."""
    status: OperationStatus
    failure_class: FailureClass | None = None
    failure_code: str | None = None
    delay_seconds: float | None = None

    @property
    def terminal(self) -> bool:
        return self.status.value in TERMINAL_STATUSES


def retry_or_fail(
    failure: FailureClass, code: str | None, *, attempt_count: int, max_attempts: int, delay_seconds: float | None = None,
) -> Transition:
    """Další odeslání, dokud zbývá rozpočet; jinak FAILED se stejným důvodem."""
    if attempt_count >= max_attempts:
        return Transition(OperationStatus.FAILED, failure, code)
    delay = retry_backoff_seconds(attempt_count) if delay_seconds is None else delay_seconds
    return Transition(OperationStatus.RETRY_WAIT, failure, code, delay)


def decide_after_submit(
    policy: KindPolicy, outcome: SubmitOutcome, *, required: ConfirmationLevel, attempt_count: int, max_attempts: int,
) -> Transition:
    """
    Výsledek jednoho odeslání -> další stav. Tabulka (zadání 8A-2B-6):
        ACCEPTED / CONFIRMED   důkaz >= `required` -> CONFIRMED, jinak ACCEPTED (potvrzení přinese dotaz)
        UNKNOWN_OUTCOME        podle `policy.unknown_outcome`: VERIFY_REQUIRED / opakování / FAILED
        RATE_LIMITED           RETRY_WAIT; `retry_after` providera má přednost před vlastním backoffem
        REJECTED_TRANSIENT     RETRY_WAIT
        UNREACHABLE            nedostupné ZAŘÍZENÍ (nebo neznámý rozsah): RETRY_WAIT v mezích rozpočtu;
                               nedostupná TRASA (provider / prodejna / gateway — `connectivity_scope_of`):
                               WAITING_CONNECTIVITY bez ohledu na rozpočet odeslání (8A-2B-7)
        REJECTED_PERMANENT     FAILED, žádné automatické opakování
        AUTH_FAILED            FAILED, žádné automatické opakování
    Opakování se zastaví na `max_attempts` (FAILED se stejným důvodem).
    """
    outcome_class, code = outcome.outcome_class, outcome.error_code
    if outcome.accepted:
        if level_satisfies(outcome.confirmation_level, required):
            return Transition(OperationStatus.CONFIRMED)
        return Transition(OperationStatus.ACCEPTED, delay_seconds=retry_backoff_seconds(1))
    failure = failure_class_of(outcome_class, code)
    if is_permanent_code(code):
        # 8A-2B-7P: TENANT_MAPPING_CONFLICT / UNSUPPORTED_FIRMWARE / CAPABILITY_MISMATCH — trvalý problém
        # konfigurace nebo schopností. Nikdy se neopakuje ani neověřuje, i kdyby ho adaptér zabalil do
        # dočasné třídy výsledku (žádná retry bouře, žádná nekonečná smyčka).
        return Transition(OperationStatus.FAILED, failure, code)
    if outcome_class is OutcomeClass.UNKNOWN_OUTCOME:
        if policy.unknown_outcome is UnknownOutcomePolicy.VERIFY_FIRST:
            return Transition(OperationStatus.VERIFY_REQUIRED, failure, code, 0.0)
        if policy.unknown_outcome is UnknownOutcomePolicy.NO_REPEAT:
            return Transition(OperationStatus.FAILED, failure, code)
        return retry_or_fail(failure, code, attempt_count=attempt_count, max_attempts=max_attempts)
    if outcome_class is OutcomeClass.RATE_LIMITED:
        delay = None
        if outcome.retry_after is not None:
            delay = min(float(outcome.retry_after), MAX_RETRY_AFTER_SECONDS)
        return retry_or_fail(failure, code, attempt_count=attempt_count, max_attempts=max_attempts, delay_seconds=delay)
    if outcome_class is OutcomeClass.UNREACHABLE and connectivity_scope_of(outcome_class, code) in ROUTE_SCOPES:
        # 8A-2B-7: nedostupná je TRASA (provider / prodejna / gateway), ne zařízení. Operace neselhává a
        # rozpočet odeslání ji neukončí — čeká na konektivitu; o dalším pokusu rozhoduje dispatcher.
        return Transition(OperationStatus.WAITING_CONNECTIVITY, failure, code, connectivity_backoff_seconds(attempt_count))
    if outcome_class in (OutcomeClass.REJECTED_TRANSIENT, OutcomeClass.UNREACHABLE):
        return retry_or_fail(failure, code, attempt_count=attempt_count, max_attempts=max_attempts)
    return Transition(OperationStatus.FAILED, failure, code)


def verify_undetermined(status: OperationStatus, *, verify_count: int) -> Transition:
    """
    Dotaz výsledek nerozhodl (nedosažitelné zařízení, žádný srovnatelný důkaz). Ověřování je OMEZENÉ:
    - VERIFY_REQUIRED: po MAX_VERIFY_ATTEMPTS končí FAILED / UNKNOWN_OUTCOME (nikdy slepé odeslání),
    - ACCEPTED: po MAX_VERIFY_ATTEMPTS zůstává ACCEPTED bez dalšího plánu — potvrdí ji až pasivní
      pozorování (poll), nebo ji nahradí novější cíl.
    """
    if verify_count < MAX_VERIFY_ATTEMPTS:
        return Transition(status, delay_seconds=retry_backoff_seconds(verify_count) * 3)
    if status is OperationStatus.VERIFY_REQUIRED:
        return Transition(OperationStatus.FAILED, FailureClass.UNKNOWN_OUTCOME, "VERIFY_EXHAUSTED")
    return Transition(OperationStatus.ACCEPTED)
