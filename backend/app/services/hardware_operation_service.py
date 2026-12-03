"""
8A-2B-6: trvalá exekuce hardware operací — vznik, slučování, lease, hranice odeslání, finalizace a
recovery. Slovník a politika (čisté funkce) jsou v app/hardware/operations.py, tabulky v
app/models/hardware_operation.py.

PRŮBĚH JEDNOHO FYZICKÉHO KROKU (každý řádek = samostatná krátká transakce; I/O je vždy MIMO transakci):

    [vznik]      obchodní služba založí / sloučí operaci ve SVÉ transakci a commitne (QUEUED)
    claim +      zámek řádku operace -> lease (token, vlastník, expirace) + řádek pokusu, a hned v téže
    hranice      transakci hranice odeslání: cíl stále platí? payload odpovídá otisku? trasa není
                 zablokovaná? -> stav SUBMITTED + send_boundary_at -> COMMIT (8A-2B-6P: jeden commit
                 místo dvou). QUERY (ověření): stav se nemění, jen lease.
    I/O          adapter.submit() / adapter.query() bez otevřené transakce (PreparedIO to hlídá)
    finalizace   zámek ZAŘÍZENÍ, pak operace (pořadí zámků v celé aplikaci: zařízení první); výsledek
                 pokusu se zapíše vždy, stav operace jen když lease i generace cíle stále sedí -> COMMIT

Dvě zkratky téhož průběhu (8A-2B-6P) — počet commitů klesá, pořadí "trvalý stav -> I/O -> výsledek" ne:
    - `claim_in_transaction`: obchodní transakce, která operaci právě založila (drží zámek zařízení),
      v ní rovnou převezme lease a překročí hranici. Jeden commit tak nese desired stav, operaci,
      pokus i SUBMITTED; I/O následuje až po něm.
    - okamžité ověření synchronního providera: dotaz (čtení) proběhne hned po odeslání, ještě před
      transakcí finalizace, a výsledek odeslání i dotazu se zapíše JEDNÍM commitem. Mezi odesláním a
      tímto commitem je operace SUBMITTED s platným lease — pád kdekoliv v tom okně vede k ověření.

DISPATCHING zůstává stavem "lease převzat, hranice NEPŘEKROČENA": nastaví ho převzetí bez hranice
(`claim_operation` ve výchozím režimu — executor, který kroky jen přebírá a odesílá později) a krok,
jehož hranici něco zablokovalo (zapisuje se jen důvod, hardware se neosloví). Běžné synchronní
provedení jím neprochází samostatným commitem.

BEZPEČNOST PŘI PÁDU
    pád před commitem claimu        -> operace je dál QUEUED (bez lease); nic nebylo odesláno
    pád před hranicí (DISPATCHING)  -> po expiraci lease je operace znovu QUEUED; nic nebylo odesláno
    pád po hranici (SUBMITTED)      -> po expiraci lease VERIFY_REQUIRED: další krok je DOTAZ, nikdy slepé
                                       odeslání (zbytečné ověření je přijatelné, duplicitní příkaz ne).
                                       Platí i tehdy, když proces spadl dřív, než adaptér vůbec zavolal.
    duplicitní doručení tasku       -> druhý executor narazí na platný lease a skončí
    opožděný výsledek               -> executor bez platného lease zapíše jen důkaz do SVÉHO pokusu

SLUČOVÁNÍ (jen SET_DISPLAY): `upsert_set_display` drží na zařízení jednu otevřenou operaci a novější
desired obsah jí přepíše cíl (generace +1, čítače pokusů od nuly, nový idempotency klíč). Rozpracovaný
executor to pozná podle generace: před hranicí odešle už nový cíl, po hranici zapíše výsledek starému
pokusu a operaci vrátí do fronty pro nový cíl. Výsledek starší generace nikdy nepotvrdí novější.

Co specifického se má stát s výsledkem (stav displeje, lifecycle zařízení, položky jobů), říká
`OperationHandler` daného druhu operace — registrují je obchodní služby (esl_update_service,
device_lifecycle_service). Tento modul žádnou obchodní logiku nezná.
"""
import base64
import binascii
import logging
import os
import socket
import uuid
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from typing import Callable

from sqlalchemy import bindparam, case, insert, or_, select, update
from sqlalchemy import inspect as sa_inspect
from sqlalchemy.orm import Session

from app.hardware.compat import (
    AdapterIOInTransactionError, HardwareConfigurationError, PreparedIO, blocked_query_result, blocked_submit_outcome,
    prepare_device_io, required_confirmation_level_of, route_snapshot,
)
from app.hardware.content_fingerprint import content_fingerprint
from app.hardware.contracts import (
    CanonicalImage, ConfirmationLevel, OutcomeClass, QueryResult, SubmitOutcome, SubmitRequest,
)
from app.core.config import settings
from app.hardware.dispatch import (
    Block, BlockReason, Candidate, SignalKind, classify_route_signal, jittered, priority_after_waiting, priority_for,
    provider_limit_of,
)
from app.hardware.display_state import DEFAULT_REQUIRED_CONFIRMATION_LEVEL, effective_required_level, level_satisfies
from app.hardware.operations import (
    ENQUEUE_GRACE_SECONDS, LEASE_SECONDS, OPEN_STATUSES, TERMINAL_STATUSES, WAITING_STATUSES, AttemptKind, FailureClass,
    HardwareOperationKind, KindPolicy, OperationStatus, Transition, configuration_failure_class, decide_after_submit,
    failure_class_of, idempotency_key, normalized_failure_of, policy_for,
)
from app.hardware.contracts import EncodedPayload
from app.hardware.encoding import EncoderNotSupported
from app.models.esl import ESLDevice, ESLRender
from app.services import artifact_service
from app.models.hardware_operation import HardwareOperation, HardwareOperationAttempt
from app.services import gateway_health_service as gateway_health
from app.services import hardware_circuit_service as circuits
from app.hardware import store_mode
from app.services import store_mode_lookup

logger = logging.getLogger(__name__)

# Dávka `recover_operations` (ruční / diagnostická recovery). Periodickou recovery dělá od 8A-2B-7 tick
# dispatcheru (app/services/hardware_dispatcher.py) — v mezích rozpočtů.
RECOVERY_BATCH = 100
# Pojistka proti zacyklení jednoho běhu (odeslání -> ověření, případně návrat do fronty po sloučení).
MAX_STEPS_PER_RUN = 6

_OWNER = f"{socket.gethostname()}:{os.getpid()}"
_REQUEUED = object()
# 8A-2B-7: `claim_in_transaction` krok nepřevzal, protože ho nepustila vstupní kontrola dispatcheru.
DEFERRED = object()


@dataclass(frozen=True)
class Suppressed:
    """8A-2B-11: `claim_in_transaction` krok nepřevzal, protože prodejna není LIVE (`mode`)."""
    mode: str


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _safe(text: str | None) -> str | None:
    """Text pro člověka z kontraktu adaptéru (ten nesmí nést tajemství); jen oříznutí na délku sloupce."""
    return (text or "")[:500] or None


# --- zápis více řádků jedním příkazem (8A-2B-6P) ------------------------------------------------------
#
# Cena provedení jedné operace je hlavně POČET cest do databáze, ne objem dat. Řádky, které vznikají
# společně (render + operace + pokus; výsledek pokusu SUBMIT + nový pokus QUERY), se proto posílají
# jedním příkazem PostgreSQL: datově modifikující CTE (`WITH a AS (INSERT ...) INSERT ...`). Všechny
# části takového příkazu se provedou vždy a právě jednou, v jedné transakci; cizí klíče i unikátní
# indexy se kontrolují na konci příkazu, takže rodič a potomek smí vzniknout spolu.

def column_values(instance) -> dict:
    """Vyplněné sloupce ORM objektu, který NENÍ v session (jen sestavený řádek) — pro `insert_rows`.
    Nevyplněné sloupce doplní výchozí hodnoty tabulky stejně jako u běžného INSERTu."""
    values = {}
    for attribute in sa_inspect(type(instance)).mapper.column_attrs:
        value = getattr(instance, attribute.key)
        if value is not None:
            values[attribute.key] = value
    return values


# Příkazy se sestavují jednou na tvar (tabulky + vyplněné sloupce) a hodnoty jdou jako parametry —
# opakované sestavování výrazu s desítkami hodnot by stálo víc než cesta do databáze, kterou šetří.
_STATEMENTS: dict = {}


def insert_rows(db: Session, rows: list[tuple[type, dict]]) -> None:
    """Vloží řádky (model, hodnoty) JEDNÍM příkazem. Na pořadí nezáleží — vazby se ověřují až na konci."""
    if not rows:
        return
    shape = ("insert", *((model, tuple(sorted(values))) for model, values in rows))
    statement = _STATEMENTS.get(shape)
    if statement is None:
        inserts = [
            insert(model.__table__).values({name: bindparam(f"r{index}_{name}") for name in names})
            for index, (model, names) in enumerate(shape[1:])
        ]
        statement = inserts[-1]
        for index, leading in enumerate(inserts[:-1]):
            statement = statement.add_cte(leading.cte(f"row_{index}"))
        _STATEMENTS[shape] = statement
    db.execute(statement, {
        f"r{index}_{name}": value for index, (_model, values) in enumerate(rows) for name, value in values.items()
    })


def _finish_attempt_statement(query_attempt_columns: tuple[str, ...] | None):
    """UPDATE výsledku pokusu (právě jednou: `finished_at IS NULL`); s `query_attempt_columns` týmž
    příkazem vloží i další (už dokončený) pokus."""
    shape = ("finish_attempt", query_attempt_columns)
    statement = _STATEMENTS.get(shape)
    if statement is None:
        attempts = HardwareOperationAttempt.__table__
        statement = (
            update(attempts)
            .where(attempts.c.id == bindparam("f_attempt_id"), _RESULT_WRITABLE)
            .values({name: bindparam(f"f_{name}") for name in _ATTEMPT_RESULT_COLUMNS})
        )
        if query_attempt_columns is not None:
            statement = (
                insert(attempts).values({name: bindparam(f"q_{name}") for name in query_attempt_columns})
                .add_cte(statement.cte("finished_submit"))
            )
        _STATEMENTS[shape] = statement
    return statement


_ATTEMPT_RESULT_COLUMNS = (
    "finished_at", "outcome_class", "confirmation_level", "provider_operation_id", "failure_class", "error_code",
    "safe_message", "retry_after",
)
# Výsledek pokusu se zapisuje právě jednou. 8A-SCALE-1F: jedinou výjimkou je ZÁSTUPNÝ výsledek LOST_EXECUTOR, kterým
# sweep uzavřel pokus po vypršení převzetí — ozve-li se executor přece jen (nebyl mrtvý, jen pomalý), jeho skutečný
# výsledek zástupný záznam nahradí (důkaz o tom, co se fyzicky stalo, má přednost). Stav operace tím nemění.
_RESULT_WRITABLE = or_(HardwareOperationAttempt.__table__.c.finished_at.is_(None),
                       HardwareOperationAttempt.__table__.c.error_code == "LOST_EXECUTOR")


# --- výsledek běhu a kontext kroku ---------------------------------------------------------------------

@dataclass
class RunResult:
    """Co se během jednoho `run_operation` stalo."""
    operation_id: uuid.UUID
    status: str | None = None
    next_attempt_at: datetime | None = None
    steps: int = 0
    submits: int = 0
    queries: int = 0
    accepted: bool | None = None          # výsledek posledního odeslání v tomto běhu
    message: str = ""
    error_code: str | None = None
    failure_class: str | None = None
    stale: bool = False                    # executor přišel o lease dřív, než zapsal výsledek
    # 8A-SCALE-1F: skupina rozpočtu operace (provider connection, bez ní tenant) — komu po doběhnutí poslat
    # signál "doplň uvolněný slot". None = běh žádný krok nepřevzal.
    group_id: uuid.UUID | None = None
    notes: dict = field(default_factory=dict)  # pracovní prostor handlerů v rámci jednoho běhu


@dataclass
class StepContext:
    db: Session
    operation: HardwareOperation
    device: ESLDevice | None
    now: datetime
    run: RunResult
    actor_user_id: uuid.UUID | None = None
    sent: bool = False            # příkaz překročil hranici odeslání
    status_before: str = ""
    verify_follows: bool = False  # hned po tomto odeslání přijde v témže běhu dotaz


class OperationHandler:
    """
    Co výsledek znamená pro daný druh operace. Všechny metody běží v transakci finalizace pod zámkem
    zařízení a operace; necommitují a nevolají hardware.
    """

    def required_level(self, operation: HardwareOperation, device: ESLDevice | None) -> ConfirmationLevel:
        level = policy_for(operation.kind).completion_level
        if level is not None:
            return level
        return required_confirmation_level_of(device) if device is not None else DEFAULT_REQUIRED_CONFIRMATION_LEVEL

    def on_submit(self, ctx: StepContext, outcome: SubmitOutcome, transition: Transition) -> Transition:
        """Výsledek odeslání AKTUÁLNÍ generace (i zablokovaného před hranicí: `ctx.sent` False). Smí
        vrátit jiný přechod."""
        return transition

    def on_stale_submit(self, ctx: StepContext, outcome: SubmitOutcome) -> None:
        """Výsledek odeslání STARŠÍ generace — jen důkaz, operace se vrací do fronty pro novější cíl."""

    def on_query(self, ctx: StepContext, result: QueryResult) -> Transition:
        """Výsledek dotazu. Výchozí chování je konzervativní: druh operace ověření neumí."""
        return Transition(OperationStatus.FAILED, FailureClass.UNKNOWN_OUTCOME, "VERIFY_NOT_SUPPORTED")

    def on_closed(self, ctx: StepContext, transition: Transition) -> None:
        """Operace končí bez fyzického kroku (EXPIRED, CANCELLED)."""

    def on_callback(self, ctx: StepContext, outcome: SubmitOutcome, transition: Transition) -> Transition:
        """8A-2B-11: asynchronní výsledek odeslání doručený callbackem providera BEZ readbacku (úroveň důkazu už
        je oříznutá na úroveň, kterou adaptér deklaruje). Výchozí chování: stav zařízení se nemění."""
        return transition


_HANDLERS: dict[str, OperationHandler] = {}
_DEFAULT_HANDLER = OperationHandler()


def register_handler(kind: HardwareOperationKind, handler: OperationHandler) -> None:
    _HANDLERS[kind.value] = handler


def handler_for(kind: str) -> OperationHandler:
    return _HANDLERS.get(kind, _DEFAULT_HANDLER)


# --- vznik a slučování -----------------------------------------------------------------------------------

def create_operation(
    db: Session, device: ESLDevice, kind: HardwareOperationKind, *, created_by: uuid.UUID | None = None,
    now: datetime | None = None, desired_version: int | None = None, desired_fingerprint: str | None = None,
    render_id: uuid.UUID | None = None, parameters: dict | None = None, defer_insert: bool = False,
) -> HardwareOperation:
    """
    Založí operaci QUEUED nad zařízením v transakci VOLAJÍCÍHO (jen flush). Trasu (prodejna,
    connection, gateway) přebírá ze zařízení. Volající commitne a teprve POTOM smí operaci spustit —
    operace tak v PostgreSQL existuje dřív, než dojde na jakékoliv I/O, i kdyby enqueue selhal.

    `defer_insert=True`: operace se jen sestaví (není v session). Volající jí doplní zbytek (payload,
    parametry, případně lease) a vloží ji sám — jeden INSERT místo INSERT + UPDATE.

    8A-2B-11: tady je MÍSTO VZNIKU operace. V prodejně mimo LIVE žádná hardware operace nevznikne —
    `StoreModeBlocked` (API ho vrací jako 409 STORE_MODE_SHADOW / STORE_MODE_PAUSED). Prodejna v LIVE nestojí
    žádný dotaz (viz store_mode_lookup); závazně o odeslání rozhoduje ještě admission.
    """
    store_mode_lookup.ensure_live(db, device.store_id)
    now = now or _utcnow()
    policy = policy_for(kind)
    operation_id = uuid.uuid4()
    operation = HardwareOperation(
        id=operation_id, tenant_id=device.tenant_id, store_id=device.store_id,
        provider_connection_id=device.provider_connection_id, gateway_id=device.gateway_id, device_id=device.id,
        kind=kind.value, semantics_class=policy.semantics.value, status=OperationStatus.QUEUED.value, generation=1,
        # 8A-2B-7: třída priority pro dispatcher. U SET_DISPLAY ji volající upřesní podle zdroje záměru.
        priority=priority_for(kind),
        desired_version=desired_version, desired_fingerprint=desired_fingerprint, render_id=render_id,
        parameters=dict(parameters or {}), idempotency_key=idempotency_key(operation_id, 1),
        required_confirmation_level=_handler_required(kind.value, device).value, reached_confirmation_level="NONE",
        attempt_count=0, verify_count=0, attempt_seq=0, max_attempts=policy.max_attempts,
        next_attempt_at=now + timedelta(seconds=ENQUEUE_GRACE_SECONDS),
        deadline_at=now + timedelta(seconds=policy.deadline_seconds) if policy.deadline_seconds else None,
        created_by=created_by,
    )
    if not defer_insert:
        db.add(operation)
        db.flush()
    return operation


def _handler_required(kind: str, device: ESLDevice | None) -> ConfirmationLevel:
    level = policy_for(kind).completion_level
    if level is not None:
        return level
    return required_confirmation_level_of(device) if device is not None else DEFAULT_REQUIRED_CONFIRMATION_LEVEL


def open_set_display_operation(db: Session, device_id: uuid.UUID, *, lock: bool = True) -> HardwareOperation | None:
    """Jediná otevřená SET_DISPLAY operace zařízení (zaručuje částečný UNIQUE index), nebo None."""
    query = db.query(HardwareOperation).filter(
        HardwareOperation.device_id == device_id, HardwareOperation.kind == HardwareOperationKind.SET_DISPLAY.value,
        HardwareOperation.status.in_(OPEN_STATUSES),
    ).populate_existing()
    return (query.with_for_update() if lock else query).one_or_none()


def upsert_set_display(
    db: Session, device: ESLDevice, *, now: datetime, created_by: uuid.UUID | None = None, defer_insert: bool = False,
) -> tuple[HardwareOperation, bool]:
    """
    Operace, která má na zařízení doručit jeho AKTUÁLNÍ desired obsah (`device.desired_version` /
    `desired_fingerprint` — zapsané volajícím v téže transakci, pod zámkem zařízení).

    Vrací `(operace, nový_cíl)`. `nový_cíl` False = otevřená operace už přesně tento obsah doručuje:
    nic se nemění a volající NEzakládá nový render. `nový_cíl` True = operace vznikla, nebo byla
    sloučena na novější obsah — volající jí nastaví `render_id` uloženého renderu tohoto obsahu.

    Sloučení: generace +1, nový idempotency klíč, rozpočty pokusů od nuly, důvod selhání pryč. Čeká-li
    operace (QUEUED / RETRY_WAIT / VERIFY_REQUIRED / ACCEPTED), vrací se do QUEUED — starý cíl se už
    neodešle ani po uplynutí retry časovače. Drží-li ji právě executor (platný lease), stav ani lease
    se nemění: executor si změnu generace přečte sám (viz hlavička modulu).

    `defer_insert=True`: NOVOU operaci jen sestaví (viz `create_operation`) — volající ji vloží sám, až
    bude znát její payload. Jedinečnost otevřené operace dál drží zámek zařízení + částečný UNIQUE index.
    """
    version, fingerprint = device.desired_version, device.desired_fingerprint
    operation = open_set_display_operation(db, device.id)
    if operation is None:
        return create_operation(
            db, device, HardwareOperationKind.SET_DISPLAY, created_by=created_by, now=now,
            desired_version=version, desired_fingerprint=fingerprint, defer_insert=defer_insert,
        ), True
    if operation.desired_version == version and operation.desired_fingerprint == fingerprint:
        return operation, False
    operation.generation += 1
    operation.desired_version, operation.desired_fingerprint, operation.render_id = version, fingerprint, None
    operation.wire_artifact_id = operation.canonical_artifact_id = None
    operation.idempotency_key = idempotency_key(operation.id, operation.generation)
    operation.attempt_count = operation.verify_count = 0
    operation.failure_class = operation.failure_code = operation.failure_message = None
    operation.provider_operation_id = None
    operation.reached_confirmation_level = ConfirmationLevel.NONE.value
    operation.required_confirmation_level = _handler_required(operation.kind, device).value
    operation.submitted_at = operation.accepted_at = None
    operation.next_attempt_at = now + timedelta(seconds=ENQUEUE_GRACE_SECONDS)
    if not _lease_active(operation, now):
        operation.status = OperationStatus.QUEUED.value
        _clear_lease(operation)
    return operation, True


def cancel_open_set_display(db: Session, device: ESLDevice, *, code: str, message: str, now: datetime) -> HardwareOperation | None:
    """Zruší otevřenou SET_DISPLAY operaci, která ještě NEDRŽÍ lease (desired obsah přestal platit,
    zařízení se vyřazuje). Operaci v rukou executoru nechává být — ten ji uzavře sám na hranici
    odeslání; příkaz, který hranici už překročil, nejde pravdivě "zrušit". Volá se pod zámkem zařízení."""
    operation = open_set_display_operation(db, device.id)
    if operation is None or _lease_active(operation, now):
        return None
    _apply_transition(operation, Transition(OperationStatus.CANCELLED, None, code), now=now, message=message)
    _clear_lease(operation)
    return operation


def confirm_set_display_from_observation(db: Session, device: ESLDevice, *, now: datetime) -> HardwareOperation | None:
    """
    Opožděné potvrzení: pasivní pozorování doložilo, že displej zobrazuje desired obsah. Čeká-li na něj
    otevřená SET_DISPLAY operace TÉŽE desired verze (ACCEPTED / VERIFY_REQUIRED / RETRY_WAIT) a nedrží
    ji executor, uzavře se jako CONFIRMED. Důkaz pro jinou verzi nic nepotvrdí. Volá se pod zámkem
    zařízení, které už je IN_SYNC (rozhodlo app/hardware/display_state.py); necommituje.
    """
    operation = open_set_display_operation(db, device.id)
    if (operation is None or _lease_active(operation, now)
            or operation.desired_version != device.desired_version
            or operation.desired_fingerprint != device.desired_fingerprint
            or operation.status not in (OperationStatus.ACCEPTED.value, OperationStatus.VERIFY_REQUIRED.value,
                                        OperationStatus.RETRY_WAIT.value)):
        return None
    operation.reached_confirmation_level = device.confirmation_level
    _apply_transition(operation, Transition(OperationStatus.CONFIRMED), now=now)
    _clear_lease(operation)
    return operation


# --- pomocníci stavu ---------------------------------------------------------------------------------------

def _lease_active(operation: HardwareOperation, now: datetime) -> bool:
    return operation.lease_token is not None and operation.lease_expires_at is not None and operation.lease_expires_at > now


def _clear_lease(operation: HardwareOperation) -> None:
    operation.lease_token = operation.lease_owner = operation.lease_expires_at = None


def _apply_transition(operation: HardwareOperation, transition: Transition, *, now: datetime, message: str | None = None) -> None:
    status = transition.status
    operation.status = status.value
    if transition.failure_class is None and transition.failure_code is None:
        operation.failure_class = operation.failure_code = operation.failure_message = None
    else:
        operation.failure_class = transition.failure_class.value if transition.failure_class is not None else None
        operation.failure_code = transition.failure_code
        operation.failure_message = _safe(message)
    if transition.terminal:
        operation.next_attempt_at = None
        operation.finished_at = now
        if status is OperationStatus.CONFIRMED:
            operation.confirmed_at = now
    else:
        operation.next_attempt_at = (
            now + timedelta(seconds=transition.delay_seconds) if transition.delay_seconds is not None else None
        )


def _with_retry_jitter(operation: HardwareOperation, transition: Transition) -> Transition:
    """
    8A-2B-7: termín dalšího ODESLÁNÍ po neúspěšném odeslání (RETRY_WAIT, WAITING_CONNECTIVITY s termínem)
    dostane ohraničený kladný jitter — nejvýš 20 % základu a nejvýš HW_DISPATCH_JITTER_SECONDS,
    deterministický z ID operace a čísla pokusu. Operace, které selhaly společně (výpadek, rate limit), se
    tak nevrátí ve stejný okamžik. Termín se nikdy nezkrátí: retry_after providera platí vždy. Přechod se
    upraví DŘÍV, než ho uvidí handler, takže položky jobů i operace nesou stejný termín.
    """
    delay = transition.delay_seconds
    if not delay or transition.status not in (OperationStatus.RETRY_WAIT, OperationStatus.WAITING_CONNECTIVITY,
                                              OperationStatus.VERIFY_REQUIRED, OperationStatus.ACCEPTED):
        return transition
    return replace(transition, delay_seconds=jittered(
        delay, operation.id, salt=operation.attempt_seq, max_jitter_seconds=settings.HW_DISPATCH_JITTER_SECONDS))


def _record(run: RunResult | None, operation: HardwareOperation) -> None:
    if run is None:
        return
    run.status, run.next_attempt_at = operation.status, operation.next_attempt_at
    run.failure_class, run.error_code = operation.failure_class, operation.failure_code


def _locked_operation(db: Session, operation_id: uuid.UUID) -> HardwareOperation | None:
    return (db.query(HardwareOperation).filter(HardwareOperation.id == operation_id)
            .populate_existing().with_for_update().one_or_none())


def _lock_device_then_operation(db: Session, operation_id: uuid.UUID, device_id: uuid.UUID):
    """Pořadí zámků v celé aplikaci: zařízení první (stejně jako update job, poll a reconciliace)."""
    device = (db.query(ESLDevice).filter(ESLDevice.id == device_id)
              .populate_existing().with_for_update(key_share=True).one_or_none())
    return device, _locked_operation(db, operation_id)


def _end_transaction(db: Session) -> None:
    if db.in_transaction():
        db.commit()


@dataclass
class Claim:
    """Převzatý krok: jen tento token smí zapsat jeho výsledek do operace."""
    operation_id: uuid.UUID
    device_id: uuid.UUID
    attempt_id: uuid.UUID
    token: uuid.UUID
    action: AttemptKind
    generation: int
    # 8A-2B-7: vstupní kontrola viděla všechny circuity trasy čisté — úspěch pak nemá co nulovat (žádný dotaz).
    route_clean: bool = False
    prepared: PreparedIO | None = None  # trasa připravená na hranici odeslání / předchozím krokem téhož běhu
    # Hranice odeslání byla překročena UŽ S CLAIMEM (stav SUBMITTED je commitnutý): krok jde rovnou na I/O.
    request: SubmitRequest | None = None
    # Hranici s claimem překročit nešlo (stav DISPATCHING): krok jen zapíše důvod, hardware neosloví.
    blocked: "_Blocked | None" = None
    kind: str = ""


def _new_attempt(operation: HardwareOperation, action: AttemptKind, token: uuid.UUID, now: datetime, *,
                 attempt_id: uuid.UUID | None = None) -> HardwareOperationAttempt:
    operation.attempt_seq += 1
    return HardwareOperationAttempt(
        id=attempt_id or uuid.uuid4(), tenant_id=operation.tenant_id, operation_id=operation.id,
        attempt_number=operation.attempt_seq, attempt_kind=action.value, lease_token=token, started_at=now,
        generation=operation.generation, desired_version=operation.desired_version,
        desired_fingerprint=operation.desired_fingerprint, confirmation_level=ConfirmationLevel.NONE.value,
    )


def _route_values(device: ESLDevice | None, prepared: PreparedIO | None) -> dict:
    """Trasa, kterou pokus SKUTEČNĚ použije (connection, gateway) + netajná fyzická identita gateway."""
    if prepared is not None:
        connection, gateway = prepared.connection, prepared.gateway
    elif device is not None:
        connection, gateway = route_snapshot(device)
    else:
        return {}
    values: dict = {}
    if connection is not None:
        values.update(adapter_key=connection.adapter_key, provider_connection_id=connection.id)
    if gateway is not None and device is not None and device.store_id is not None:
        values.update(
            gateway_id=gateway.id, store_id=device.store_id, gateway_serial_number=gateway.serial_number,
            gateway_external_id=gateway.external_id, gateway_firmware_version=gateway.firmware_version,
        )
    return values


def _update_attempt(db: Session, attempt_id: uuid.UUID, values: dict, *, only_unfinished: bool = False) -> None:
    """Zápis do řádku pokusu JEDNÍM příkazem UPDATE (bez předchozího čtení)."""
    if not values:
        return
    statement = update(HardwareOperationAttempt).where(HardwareOperationAttempt.id == attempt_id)
    if only_unfinished:
        statement = statement.where(_RESULT_WRITABLE)
    db.execute(statement.values(**values).execution_options(synchronize_session=False))


def _complete_attempt(
    db: Session, attempt_id: uuid.UUID, *, now: datetime, outcome_class: OutcomeClass | None,
    confirmation_level: ConfirmationLevel = ConfirmationLevel.NONE, provider_operation_id: str | None = None,
    failure_class: FailureClass | None = None, error_code: str | None = None, message: str | None = None,
    retry_after: float | None = None,
) -> None:
    """Výsledek pokusu se zapíše PRÁVĚ JEDNOU: `WHERE finished_at IS NULL` — dokončený pokus už žádný
    (ani opožděný) výsledek nepřepíše. Atomické v DB, nezávislé na tom, kdo ho zapisuje."""
    _update_attempt(db, attempt_id, _attempt_result(
        now=now, outcome_class=outcome_class, confirmation_level=confirmation_level,
        provider_operation_id=provider_operation_id, failure_class=failure_class, error_code=error_code,
        message=message, retry_after=retry_after,
    ), only_unfinished=True)


def _attempt_result(
    *, now: datetime, outcome_class: OutcomeClass | None, confirmation_level: ConfirmationLevel = ConfirmationLevel.NONE,
    provider_operation_id: str | None = None, failure_class: FailureClass | None = None, error_code: str | None = None,
    message: str | None = None, retry_after: float | None = None,
) -> dict:
    """Sloupce výsledku pokusu — stejné pro UPDATE rozpracovaného řádku i pro pokus vložený už hotový."""
    return {
        "finished_at": now,
        "outcome_class": outcome_class.value if outcome_class is not None else None,
        "confirmation_level": confirmation_level.value,
        "provider_operation_id": provider_operation_id[:255] if provider_operation_id else None,
        "failure_class": failure_class.value if failure_class is not None else None,
        "error_code": error_code[:64] if error_code else None,
        "safe_message": _safe(message),
        "retry_after": retry_after,
    }


# --- claim ---------------------------------------------------------------------------------------------------

def _candidate(operation: HardwareOperation) -> Candidate:
    return Candidate(
        id=operation.id, tenant_id=operation.tenant_id, store_id=operation.store_id,
        provider_connection_id=operation.provider_connection_id, gateway_id=operation.gateway_id,
        device_id=operation.device_id, priority=operation.priority, status=operation.status, kind=operation.kind,
        next_attempt_at=operation.next_attempt_at, created_at=operation.created_at,
    )


def normalize_expired_lease(operation: HardwareOperation, now: datetime) -> Transition | None:
    """
    Propadlý lease (pád executoru, ztracená zpráva dispatcheru) -> stav, ze kterého lze pokračovat:
        DISPATCHING                 -> QUEUED (hranice nebyla překročena, nic nebylo odesláno)
        SUBMITTED po odeslání       -> podle politiky druhu operace pro nejistý výsledek (SET_DISPLAY /
                                       PROVISION: VERIFY_REQUIRED — další krok je dotaz, nikdy slepé odeslání)
        čekající stav               -> beze změny (propadl jen lease dispatcheru: operace nebyla převzata)
    Volá se pod řádkovým zámkem operace. Vrací terminální přechod, když se operace musí UZAVŘÍT (druh
    operace nejistý výsledek neověřuje ani neopakuje) — to dělá `_close_operation` pod zámkem zařízení;
    lease se v tom případě nemění.
    """
    status = OperationStatus(operation.status)
    if status is OperationStatus.SUBMITTED and operation.attempt_count > 0:
        transition = decide_after_submit(
            policy_for(operation.kind), _LEASE_EXPIRED_OUTCOME, required=DEFAULT_REQUIRED_CONFIRMATION_LEVEL,
            attempt_count=operation.attempt_count, max_attempts=operation.max_attempts,
        )
        if transition.terminal:
            return transition
        _apply_transition(operation, transition, now=now, message=_LEASE_EXPIRED_OUTCOME.message)
        logger.warning("hardware_operation_lease_expired_after_send", extra=_ids(operation))
    elif status in (OperationStatus.DISPATCHING, OperationStatus.SUBMITTED):
        operation.status = OperationStatus.QUEUED.value
        logger.warning("hardware_operation_lease_expired_before_send", extra=_ids(operation))
    _clear_lease(operation)
    return None


def defer_operation(operation: HardwareOperation, block: Block, action: AttemptKind, *, now: datetime) -> None:
    """
    Operaci teď nelze fyzicky provést (rozhodla vstupní kontrola nebo dispatcher). Zůstává trvalá:
        circuit OPEN / HALF_OPEN, odeslání  -> WAITING_CONNECTIVITY BEZ termínu ("zaparkovaná"); uvolní
                                               ji zavření circuitu. Živá změna se doručí jako dohánění.
        omezený provider (RATE_LIMITED)     -> termín nejdřív po `throttled_until` (+ jitter)
        rozpočet / obsazené zařízení        -> QUEUED je splatná hned (převezme ji nejbližší tick);
                                               jiné čekající stavy si nechávají svůj termín
    Ověření (dotaz) za otevřeným circuitem se neparkuje — zůstává VERIFY_REQUIRED / ACCEPTED a
    dispatcher ho pustí, až bude trasa volná. Volá se pod řádkovým zámkem operace; necommituje.
    """
    extra = {**_ids(operation), "priority": operation.priority, "decision": "DEFERRED",
             "blocked_reason": block.reason.value, "budget_scope": block.scope, "circuit_state": block.circuit_state}
    if block.connectivity:
        if action is AttemptKind.SUBMIT:
            operation.status = OperationStatus.WAITING_CONNECTIVITY.value
            operation.next_attempt_at = None
            operation.failure_class = FailureClass.UNREACHABLE.value
            operation.failure_code = f"{block.scope}_{block.reason.value}"[:64]
            operation.failure_message = "Trasa k zařízení je dočasně odstavená (circuit breaker) — operace čeká na konektivitu"
            operation.priority = priority_after_waiting(operation.priority)
            extra["decision"] = "PARKED"
    elif block.reason is BlockReason.PROVIDER_THROTTLED and block.until is not None:
        delay = jittered(
            max(0.0, (block.until - now).total_seconds()), operation.id, salt=operation.attempt_seq,
            max_jitter_seconds=settings.HW_DISPATCH_JITTER_SECONDS,
        )
        due = now + timedelta(seconds=delay)
        # QUEUED: lhůta na přímé provedení už neplatí (právě bylo zamítnuto) -> splatná hned po omezení.
        # Jiné čekající stavy si nechávají vlastní pozdější termín.
        if (operation.status == OperationStatus.QUEUED.value or operation.next_attempt_at is None
                or operation.next_attempt_at < due):
            operation.next_attempt_at = due
    elif operation.status == OperationStatus.QUEUED.value and (
            operation.next_attempt_at is None or operation.next_attempt_at > now):
        operation.next_attempt_at = now
    extra["retry_at"] = operation.next_attempt_at.isoformat() if operation.next_attempt_at else None
    logger.info("hardware_dispatch_decision", extra=extra)


def claim_operation(
    db: Session, operation_id: uuid.UUID, *, wake: bool = False, owner: str | None = None, now: datetime | None = None,
    run: RunResult | None = None, cross_boundary: bool = False, dispatch_token: uuid.UUID | None = None,
) -> Claim | None:
    """
    ATOMICKY převezme další krok operace: zámek řádku -> kontrola způsobilosti -> lease + řádek pokusu ->
    commit. Žádné I/O. Vrací None, když krok nikomu nepatří (terminální operace, platný cizí lease,
    termín dalšího pokusu ještě nenastal).

    `cross_boundary=True` (executor, který krok odešle HNED po tomto commitu — `run_operation`): u odeslání
    se v téže transakci překročí i hranice odeslání (SUBMITTED + send_boundary_at, `claim.request`), takže
    claim a hranice stojí jeden commit. Pád mezi tímto commitem a voláním adaptéru stojí jen zbytečné
    ověření. Když hranici něco blokuje, zůstane operace DISPATCHING a `claim.blocked` nese důvod.
    Výchozí False = jen převzetí (DISPATCHING); hranici pak ve vlastní transakci překročí `_submit_step`.

    Způsobilost:
        QUEUED                       vždy (odeslání; u VERIFY dotaz)
        RETRY_WAIT                   až od `next_attempt_at`; `wake` (nový obchodní požadavek / doručený
                                     naplánovaný retry položky) ho smí uspíšit, kromě RATE_LIMITED
        VERIFY_REQUIRED / ACCEPTED   dotaz — od `next_attempt_at`, nebo na `wake`
    Propadlý lease: DISPATCHING -> zpět QUEUED (nic nebylo odesláno); SUBMITTED -> podle politiky druhu
    operace pro nejistý výsledek (SET_DISPLAY / PROVISION: VERIFY_REQUIRED, nikdy slepé odeslání).
    """
    now = now or _utcnow()
    operation = _locked_operation(db, operation_id)
    if operation is None or operation.status in TERMINAL_STATUSES:
        db.rollback()
        return None
    changed = dispatched = False
    if _lease_active(operation, now):
        # 8A-2B-7: platný lease smí převzít JEN executor, kterému operaci uvolnil dispatcher (zpráva nese
        # token toho lease). Kdokoliv jiný — duplicitní doručení, starší token, cizí běh — končí.
        if dispatch_token is None or operation.lease_token != dispatch_token:
            db.rollback()
            return None
        dispatched = changed = True
        _clear_lease(operation)  # dál se pokračuje jako s volnou operací; nový lease (nový token) níže
    policy = policy_for(operation.kind)

    if operation.lease_token is not None:  # propadlý lease předchozího executoru / dispatcheru
        terminal = normalize_expired_lease(operation, now)
        if terminal is not None:
            db.rollback()
            _close_operation(db, operation_id, terminal, message=_LEASE_EXPIRED_OUTCOME.message, run=run)
            return None
        # 8A-SCALE-1F: pokus, který mrtvý executor nechal otevřený, se uzavře týmž krokem jako jeho lease.
        close_lost_attempts(db, [operation_id], now)
        changed = True
    status = OperationStatus(operation.status)

    # Z AKTUÁLNÍ generace nebylo nic odesláno (operace byla sloučena na novější cíl, zatímco ji držel
    # executor, který výsledek nezapsal) -> není co ověřovat ani na co čekat, jde rovnou do fronty.
    if (operation.attempt_count == 0 and policy.contract_kind is not None and status in (
            OperationStatus.VERIFY_REQUIRED, OperationStatus.ACCEPTED, OperationStatus.RETRY_WAIT,
            OperationStatus.WAITING_CONNECTIVITY)):
        status = OperationStatus.QUEUED
        operation.status = status.value
        changed = True

    waiting_to_send = status in (OperationStatus.QUEUED, OperationStatus.RETRY_WAIT, OperationStatus.WAITING_CONNECTIVITY)
    if operation.deadline_at is not None and now >= operation.deadline_at and waiting_to_send:
        db.rollback()
        _close_operation(
            db, operation_id, Transition(OperationStatus.EXPIRED, FailureClass.DEADLINE_EXCEEDED, "DEADLINE_EXCEEDED"),
            message="Příkaz nebyl proveden do termínu a už se neodešle", run=run,
        )
        return None

    # Operaci uvolněnou dispatcherem už dispatcher shledal splatnou (a v rozpočtu) — znovu se to neposuzuje.
    due = dispatched or (operation.next_attempt_at is not None and operation.next_attempt_at <= now)
    action: AttemptKind | None = None
    if status is OperationStatus.QUEUED:
        action = AttemptKind.QUERY if operation.kind == HardwareOperationKind.VERIFY.value else AttemptKind.SUBMIT
    elif status in (OperationStatus.RETRY_WAIT, OperationStatus.WAITING_CONNECTIVITY):
        # `wake` (nový obchodní požadavek) smí pokus uspíšit i u čekání na konektivitu — jestli je trasa
        # průchozí, rozhodne vstupní kontrola níže (otevřený circuit operaci znovu zaparkuje).
        if due or (wake and operation.failure_class != FailureClass.RATE_LIMITED.value):
            action = AttemptKind.SUBMIT
    elif status in (OperationStatus.VERIFY_REQUIRED, OperationStatus.ACCEPTED):
        if due or wake:
            action = AttemptKind.QUERY
    if action is None:
        if changed:
            _record(run, operation)
            db.commit()
        else:
            db.rollback()
        return None

    route_clean = False
    if dispatched:
        # 8A-SCALE-1F (ADR 8A-SCALE-1F/7): mezi uvolněním dispatcherem a tímto převzetím mohl circuit trasy otevřít
        # jiný krok — stav circuitů se proto ověří znovu, bezprostředně před fyzickým krokem. Rozpočty se znovu
        # nepočítají (drží je lease od dispatcheru). Zavřená trasa: operace se zaparkuje a nic se neodešle.
        check = circuits.recheck_route(db, _candidate(operation), now=now)
        if check.block is not None and check.block.connectivity:   # omezení providera načasoval dispatcher sám
            defer_operation(operation, check.block, action, now=now)
            _record(run, operation)
            db.commit()
            return None
        route_clean = check.route_clean
    else:
        # 8A-2B-7: přímé provedení (mimo tick dispatcheru) musí projít stejnou kontrolou konektivity a
        # rozpočtů. Zamítnutá operace zůstává trvalá a uvolní ji dispatcher.
        admission = circuits.admit_direct(
            db, _candidate(operation), now=now, provider_limit=circuits.provider_limit(db, operation.provider_connection_id),
        )
        if admission.block is not None and admission.block.reason is BlockReason.STORE_MODE:
            # 8A-2B-11: prodejna není LIVE a dalším krokem by bylo odeslání -> operace se nečeká, ZRUŠÍ se
            # (pod zámkem zařízení, s promítnutím do položek). Nic z rozpracovaného claimu neplatí.
            db.rollback()
            close_for_store_mode(db, operation_id, admission.block.detail, run=run)
            return None
        if admission.block is not None:
            defer_operation(operation, admission.block, action, now=now)
            _record(run, operation)
            if run is not None:  # volající (operátor) se dozví PROČ se teď nic neodeslalo
                run.message = (
                    operation.failure_message if admission.block.connectivity and operation.failure_message
                    else "Operace čeká ve frontě — provede ji dispatcher, jakmile to dovolí trasa a rozpočty"
                )
            db.commit()
            return None
        route_clean = admission.route_clean

    if run is not None:
        run.group_id = operation.provider_connection_id or operation.tenant_id
    token = uuid.uuid4()
    operation.lease_token, operation.lease_owner = token, (owner or _OWNER)[:128]
    operation.lease_expires_at = now + timedelta(seconds=LEASE_SECONDS)
    if action is AttemptKind.SUBMIT or status is OperationStatus.QUEUED:
        operation.status = OperationStatus.DISPATCHING.value
    attempt = _new_attempt(operation, action, token, now)
    claim = Claim(operation.id, operation.device_id, attempt.id, token, action, operation.generation, kind=operation.kind,
                  route_clean=route_clean)
    if action is AttemptKind.SUBMIT and cross_boundary:
        device = db.query(ESLDevice).filter(ESLDevice.id == operation.device_id).populate_existing().one_or_none()
        claim.prepared, claim.request, claim.blocked, evidence = _send_boundary(db, operation, device, attempt.id, now)
        for name, value in evidence.items():
            setattr(attempt, name, value)
        if claim.blocked is None:
            _mark_submitted(operation, now)
            attempt.send_boundary_at = now
    db.add(attempt)
    db.commit()
    return claim


def claim_in_transaction(
    db: Session, operation: HardwareOperation, device: ESLDevice, *, image: CanonicalImage | None = None,
    owner: str | None = None, now: datetime | None = None, payload: EncodedPayload | None = None,
) -> tuple[Claim, HardwareOperationAttempt] | None:
    """
    Převzetí + hranice odeslání v transakci VOLAJÍCÍHO — pro obchodní transakci, která operaci právě
    založila nebo sloučila a provede ji hned po svém commitu. Volající drží zámek zařízení a operace je
    buď nová (ještě nevložená), nebo jím zamčená (`upsert_set_display`); pořadí zámků zařízení -> operace
    tedy platí. Funkce NEcommituje a nevolá hardware.

    Vrací `(claim, pokus)`: operace má lease a stav SUBMITTED, `pokus` je sestavený řádek, který volající
    zapíše spolu s operací (`insert_rows`) a commitne. Claim platí teprve tím commitem — desired stav,
    operace, pokus i hranice odeslání jsou pak trvalé jedním zápisem a adaptér se volá až po něm
    (`run_operation(claim=...)`).

    Vrací None a NIC nemění, když krok nejde přímočaře odeslat (operace nečeká ve frontě, drží ji jiný
    lease, hranici něco blokuje, termín vypršel). Volající pak commitne operaci tak, jak je, a spustí
    běžný `run_operation` — ten všechny tyto případy řeší.

    Vrací `DEFERRED` (8A-2B-7), když krok nepustila vstupní kontrola (otevřený circuit, vyčerpaný
    rozpočet, obsazené zařízení): operace je odložená (`defer_operation`), volající ji commitne a
    NEspouští — uvolní ji dispatcher.

    Vrací `Suppressed(režim)` (8A-2B-11), když vstupní kontrola zjistila, že prodejna není LIVE: operace
    nesmí vzniknout — volající novou operaci nevloží (existující sloučenou zruší) a nic nespouští.

    `image` = kanonický obraz PŘESNĚ pro `operation.desired_fingerprint`, který má volající v ruce
    (právě ho vyrenderoval a ukládá jako render operace); uložený render se pak znovu nenačítá.
    `payload` (8A-2B-10) = wire artefakt téhož obsahu, který má volající v ruce: odešle se beze změny
    a nic se nekóduje ani nenačítá.
    """
    now = now or _utcnow()
    policy = policy_for(operation.kind)
    if (operation.status != OperationStatus.QUEUED.value or operation.lease_token is not None
            or policy.contract_kind is None or (operation.deadline_at is not None and now >= operation.deadline_at)):
        return None
    attempt_id = uuid.uuid4()
    prepared, request, blocked, evidence = _send_boundary(db, operation, device, attempt_id, now, image=image,
                                                          ready_payload=payload)
    if blocked is not None:
        return None
    # 8A-2B-7: vstupní kontrola (circuit, rozpočty, jedno zařízení) — až jako poslední, těsně před převzetím;
    # advisory zámek rozpočtů se tak drží jen přes zápis řádků a commit volajícího. Rozpočet connection je
    # ve snímku topologie (žádný dotaz navíc).
    admission = circuits.admit_direct(
        db, _candidate(operation), now=now, provider_limit=provider_limit_of(prepared.connection.limits),
    )
    if admission.block is not None and admission.block.reason is BlockReason.STORE_MODE:
        # 8A-2B-11: nápověda režimu byla zastaralá, admission (autoritativní) říká, že prodejna není LIVE.
        return Suppressed(admission.block.detail)
    if admission.block is not None:
        defer_operation(operation, admission.block, AttemptKind.SUBMIT, now=now)
        return DEFERRED
    token = uuid.uuid4()
    operation.lease_token, operation.lease_owner = token, (owner or _OWNER)[:128]
    attempt = _new_attempt(operation, AttemptKind.SUBMIT, token, now, attempt_id=attempt_id)
    for name, value in evidence.items():
        setattr(attempt, name, value)
    attempt.send_boundary_at = now
    _mark_submitted(operation, now)
    claim = Claim(operation.id, operation.device_id, attempt.id, token, AttemptKind.SUBMIT, operation.generation,
                  prepared=prepared, request=request, kind=operation.kind, route_clean=admission.route_clean)
    return claim, attempt


_LEASE_EXPIRED_OUTCOME = SubmitOutcome(
    "lease-expired", OutcomeClass.UNKNOWN_OUTCOME, error_code="LEASE_EXPIRED_AFTER_SEND",
    message="Executor po překročení hranice odeslání nezapsal výsledek — skutečný stav je třeba ověřit",
)


_LOST_EXECUTOR_MESSAGE = "Executor nezapsal výsledek kroku do vypršení převzetí (pád procesu / ztracené spojení)"


def close_lost_attempts(db: Session, operation_ids: list, now: datetime) -> int:
    """8A-SCALE-1F (ADR 8A-SCALE-1F/6): otevřené pokusy operací, kterým vypršelo převzetí, se uzavřou s výsledkem
    LOST_EXECUTOR a časem. Právě jednou (finished_at IS NULL) — opožděný výsledek téhož executoru pokus nepřepíše.
    Po hranici odeslání je výsledek NEZNÁMÝ (UNKNOWN_OUTCOME), před ní se nic neodeslalo. Necommituje."""
    if not operation_ids:
        return 0
    attempts = HardwareOperationAttempt.__table__
    closed = db.execute(
        update(attempts).where(attempts.c.operation_id.in_(operation_ids), attempts.c.finished_at.is_(None))
        .values(finished_at=now, error_code="LOST_EXECUTOR", safe_message=_LOST_EXECUTOR_MESSAGE,
                failure_class=case((attempts.c.send_boundary_at.isnot(None), FailureClass.UNKNOWN_OUTCOME.value), else_=None))
        .execution_options(synchronize_session=False)
    ).rowcount
    if closed:
        logger.warning("hardware_attempt_lost_executor", extra={"attempts": closed, "reason": "lease_expired"})
    return closed


def _ids(operation: HardwareOperation) -> dict:
    return {"operation_id": str(operation.id), "tenant_id": str(operation.tenant_id),
            "device_id": str(operation.device_id), "operation_kind": operation.kind,
            "operation_status": operation.status, "generation": operation.generation}


def _close_operation(db: Session, operation_id: uuid.UUID, transition: Transition, *, message: str, run: RunResult | None,
                     closed_reason: str | None = None) -> None:
    """Uzavře otevřenou operaci BEZ fyzického kroku (EXPIRED, FAILED po nejistém odeslání bez možnosti
    ověření). Zámky ve správném pořadí; operaci v rukou jiného executoru se nedotkne.
    `closed_reason` = text, který mají dostat čekající položky (handler ho čte z `run.notes`)."""
    now = _utcnow()
    device_id = db.execute(select(HardwareOperation.device_id).where(HardwareOperation.id == operation_id)).scalar()
    if device_id is None:
        db.rollback()
        return
    device, operation = _lock_device_then_operation(db, operation_id, device_id)
    if operation is None or operation.status in TERMINAL_STATUSES or _lease_active(operation, now):
        db.rollback()
        return
    ctx = StepContext(db, operation, device, now, run or RunResult(operation_id), status_before=operation.status)
    if closed_reason:
        ctx.run.notes[CLOSED_REASON] = closed_reason
    handler_for(operation.kind).on_closed(ctx, transition)
    _apply_transition(operation, transition, now=now, message=message)
    _clear_lease(operation)
    _record(run, operation)
    if run is not None and closed_reason:
        run.message = closed_reason
    db.commit()


# --- režim prodejny (8A-2B-11) -----------------------------------------------------------------------------------

# Klíč v `RunResult.notes`: proč byla operace uzavřena bez odeslání (text pro čekající položky jobů).
CLOSED_REASON = "closed_reason"
# 8A-SCALE-1F: klíč v `RunResult.notes` — co má handler dotazu zapsat do řádku pokusu QUERY navíc k výsledku
# adaptéru ({"error_code", "failure_class", "message"}). Tak se do pokusu dostane NESOUHLAS zpětného čtení: adaptér
# sám hlásí úspěšné čtení, že přečtený obsah není ten odeslaný, ví až handler.
QUERY_EVIDENCE = "query_evidence"


def _query_evidence(run: RunResult) -> dict:
    """Sloupce pokusu QUERY z poznámky handleru (prázdné, když handler nic nedoplnil)."""
    note = run.notes.pop(QUERY_EVIDENCE, None)
    if not note:
        return {}
    return {"error_code": (note.get("error_code") or "")[:64] or None, "failure_class": note.get("failure_class"),
            "safe_message": _safe(note.get("message"))}


def store_mode_transition(mode: str) -> Transition:
    """Zrušení operace režimem prodejny: CANCELLED s kódem STORE_MODE_SHADOW / STORE_MODE_PAUSED."""
    return Transition(OperationStatus.CANCELLED, None, store_mode.block_code(mode))


def close_for_store_mode(db: Session, operation_id: uuid.UUID, mode: str, *, run: RunResult | None = None) -> None:
    """Zruší JEDNU operaci, kterou admission nepustila kvůli režimu prodejny (zámky zařízení -> operace). Commituje."""
    text_ = store_mode.message(mode)
    _close_operation(db, operation_id, store_mode_transition(mode), message=text_, run=run,
                     closed_reason=store_mode.item_reason(mode))


def lock_devices_with_open_operations(db: Session, store_id: uuid.UUID) -> dict:
    """Zamkne (FOR UPDATE, podle ID) zařízení prodejny, která mají ne-terminální operaci. První krok přepnutí
    režimu: rozpracované přípravy těchto zařízení doběhnou, nové počkají na commit přepnutí. Vrací {id: zařízení}."""
    ids = sorted(set(db.execute(
        select(HardwareOperation.device_id)
        .where(HardwareOperation.store_id == store_id, HardwareOperation.status.in_(OPEN_STATUSES))).scalars()), key=str)
    if not ids:
        return {}
    rows = db.query(ESLDevice).filter(ESLDevice.id.in_(ids)).order_by(ESLDevice.id).populate_existing().with_for_update(key_share=True).all()
    return {device.id: device for device in rows}


def cancel_pre_boundary_operations(db: Session, store_id: uuid.UUID, mode: str, devices: dict, *, now: datetime) -> dict:
    """
    8A-2B-11: prodejna přešla mimo LIVE (režim už je v TÉTO transakci zapsaný a volající drží advisory zámek
    rozpočtů i zámky `devices` z `lock_devices_with_open_operations`). Každá ne-terminální operace těchto zařízení
    PŘED hranicí odeslání (QUEUED, DISPATCHING, RETRY_WAIT, WAITING_CONNECTIVITY) -> CANCELLED / STORE_MODE_*,
    i když ji drží lease dispatcheru nebo executoru: ten po commitu zjistí, že mu operace nepatří, a nic neodešle.
    Operace ZA hranicí (SUBMITTED, ACCEPTED, VERIFY_REQUIRED) zůstávají — dokončí jen ověření; nové odeslání jim
    admission nedovolí. Necommituje. Vrací {"cancelled": n, "verifying": m}.
    """
    if not devices:
        return {"cancelled": 0, "verifying": 0}
    operations = (
        db.query(HardwareOperation)
        .filter(HardwareOperation.device_id.in_(list(devices)), HardwareOperation.status.in_(OPEN_STATUSES))
        .order_by(HardwareOperation.device_id, HardwareOperation.id).populate_existing().with_for_update().all()
    )
    transition, text_ = store_mode_transition(mode), store_mode.message(mode)
    cancelled = verifying = 0
    for operation in operations:
        if operation.status not in store_mode.PRE_BOUNDARY_STATUSES:
            verifying += 1
            continue
        run = RunResult(operation.id)
        run.notes[CLOSED_REASON] = store_mode.item_reason(mode)
        ctx = StepContext(db, operation, devices.get(operation.device_id), now, run, status_before=operation.status)
        handler_for(operation.kind).on_closed(ctx, transition)
        _apply_transition(operation, transition, now=now, message=text_)
        _clear_lease(operation)
        cancelled += 1
        logger.info("hardware_operation_cancelled_store_mode", extra={**_ids(operation), "store_mode": mode})
    db.flush()
    return {"cancelled": cancelled, "verifying": verifying}


# --- callback providera (8A-2B-11) -----------------------------------------------------------------------------

def lease_active(operation: HardwareOperation, now: datetime) -> bool:
    """Drží operaci právě executor / dispatcher (platný lease)?"""
    return _lease_active(operation, now)


def apply_callback_outcome(db: Session, operation: HardwareOperation, device: ESLDevice, outcome: SubmitOutcome, *,
                           now: datetime) -> Transition:
    """
    Asynchronní VÝSLEDEK ODESLÁNÍ doručený callbackem providera, který readback neumí. Volající (inbox) drží zámek
    zařízení i operace, operace je ACCEPTED a nedrží ji executor; `outcome.confirmation_level` je už oříznutá na
    `max_confirmation_level` adaptéru. Callback nikdy nezapisuje potvrzený stav sám — jde STEJNOU cestou jako
    synchronní výsledek odeslání: úroveň důkazu proti požadavku connection (stačí -> CONFIRMED, nestačí -> dál
    ACCEPTED), odmítnutí podle `decide_after_submit`; stav displeje mění handler přes display_state. Necommituje.
    """
    handler = handler_for(operation.kind)
    required = handler.required_level(operation, device)
    operation.required_confirmation_level = required.value
    ctx = StepContext(db, operation, device, now, RunResult(operation.id), sent=True, status_before=operation.status)
    if outcome.accepted:
        if outcome.confirmation_level.rank > ConfirmationLevel(operation.reached_confirmation_level).rank:
            operation.reached_confirmation_level = outcome.confirmation_level.value
        transition = Transition(
            OperationStatus.CONFIRMED if level_satisfies(outcome.confirmation_level, required) else OperationStatus.ACCEPTED)
    else:
        transition = decide_after_submit(
            policy_for(operation.kind), outcome, required=required, attempt_count=operation.attempt_count,
            max_attempts=operation.max_attempts,
        )
    transition = handler.on_callback(ctx, outcome, transition) or transition
    _apply_transition(operation, transition, now=now, message=outcome.message)
    return transition


# --- krok: odeslání ----------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class _Blocked:
    """Krok skončil dřív, než došlo na adaptér."""
    transition: Transition
    message: str


def _block(failure: FailureClass, code: str, message: str) -> _Blocked:
    return _Blocked(Transition(OperationStatus.FAILED, failure, code), message)


def _preflight(operation: HardwareOperation, device: ESLDevice | None, policy: KindPolicy, now: datetime, *,
               sending: bool) -> _Blocked | None:
    if device is None:
        return _block(FailureClass.INTERNAL_ERROR, "DEVICE_MISSING", "Zařízení operace už neexistuje")
    if operation.deadline_at is not None and now >= operation.deadline_at:
        return _Blocked(Transition(OperationStatus.EXPIRED, FailureClass.DEADLINE_EXCEEDED, "DEADLINE_EXCEEDED"),
                        "Příkaz nebyl proveden do termínu a už se neodešle")
    if device.lifecycle_status not in policy.allowed_lifecycle:
        return _block(FailureClass.LIFECYCLE_BLOCKED, f"DEVICE_{device.lifecycle_status}",
                      f"Lifecycle zařízení ({device.lifecycle_status}) operaci {operation.kind} nedovoluje")
    if sending and policy.contract_kind is None:
        return _block(FailureClass.NOT_SUPPORTED, "OPERATION_NOT_SUPPORTED",
                      f"Operaci {operation.kind} zatím žádný adaptér neumí odeslat")
    return None


def _prepare_route(device: ESLDevice, attempt_id: uuid.UUID) -> tuple[PreparedIO | _Blocked, dict]:
    """Připravené I/O (nebo důvod, proč trasa I/O nedovoluje) + snímek trasy pro řádek pokusu."""
    try:
        prepared = prepare_device_io(device, correlation_id=attempt_id.hex)
    except HardwareConfigurationError as error:
        return _block(configuration_failure_class(error.code), error.code, error.message), _route_values(device, None)
    return prepared, _route_values(device, prepared)


def _display_payload(db: Session, operation: HardwareOperation, device: ESLDevice, prepared: PreparedIO,
                     image: CanonicalImage | None = None, payload: EncodedPayload | None = None):
    """Payload PŘESNĚ pro aktuální cíl operace. Nic se nerenderuje — opakované odeslání téhož cíle používá
    tentýž uložený obsah.

    8A-2B-10: operace odkazuje na artefakty (`wire_artifact_id` = přesně to, co se odešle,
    `canonical_artifact_id` = obsah, jehož otisk se znovu ověří proti `desired_fingerprint`); obojí se
    načte jedním dotazem. Operace založené před 2B-10 nesou jen `render_id` a odešlou se ze svého
    uloženého renderu (legacy větev). Chybějící nebo neodpovídající obsah = FAILED / PAYLOAD_UNAVAILABLE
    bez kontaktu hardware; nikdy se neposílá náhradní obraz.

    `image` / `payload` = obsah, který má volající v ruce (viz `claim_in_transaction`): nic se nenačítá."""
    if device.desired_version != operation.desired_version or device.desired_fingerprint != operation.desired_fingerprint:
        return _Blocked(Transition(OperationStatus.CANCELLED, None, "DESIRED_NO_LONGER_CURRENT"),
                        "Desired obsah zařízení se změnil bez této operace — nic se neodešle")
    if payload is not None:
        return payload
    if image is None and operation.canonical_artifact_id is not None:
        try:
            fingerprint, canonical_data, stored_payload = artifact_service.load_operation_payload(
                db, operation.tenant_id, operation.canonical_artifact_id, operation.wire_artifact_id,
            )
        except artifact_service.ArtifactUnavailable as error:
            return _block(FailureClass.PAYLOAD_UNAVAILABLE, "ARTIFACT_MISSING", str(error))
        if fingerprint != operation.desired_fingerprint:
            return _block(FailureClass.PAYLOAD_UNAVAILABLE, "ARTIFACT_FINGERPRINT_MISMATCH",
                          "Uložený artefakt neodpovídá desired otisku operace")
        if stored_payload is not None:
            return stored_payload
        # Zařízení nemělo při přípravě encoder (wire artefakt nevznikl): kóduje adaptér až teď.
        image = CanonicalImage(data=canonical_data, format="PNG", width=device.display_width or 0,
                               height=device.display_height or 0)
    if image is None:
        render = db.get(ESLRender, operation.render_id) if operation.render_id is not None else None
        if render is None or render.esl_device_id != device.id or not render.image_base64:
            return _block(FailureClass.PAYLOAD_UNAVAILABLE, "RENDER_IMAGE_MISSING", "Uložený render pro cíl operace není k dispozici")
        try:
            data = base64.b64decode(render.image_base64, validate=True)
            matches = content_fingerprint(data) == operation.desired_fingerprint
        except (binascii.Error, ValueError, OSError):
            matches = False
        if not matches:
            return _block(FailureClass.PAYLOAD_UNAVAILABLE, "RENDER_FINGERPRINT_MISMATCH",
                          "Uložený render neodpovídá desired otisku operace")
        image = CanonicalImage(data=data, format=render.image_format or "PNG", width=device.display_width or 0,
                               height=device.display_height or 0)
    try:
        return prepared.adapter.encode(image, prepared.target.model)
    except EncoderNotSupported as error:
        return _block(FailureClass.NOT_SUPPORTED, "ENCODER_NOT_SUPPORTED", error.message)
    except ValueError:
        return _block(FailureClass.CAPABILITY_MISMATCH, "PAYLOAD_FORMAT_UNSUPPORTED", "Adaptér formát obsahu nepřijímá")


def _send_boundary(db: Session, operation: HardwareOperation, device: ESLDevice | None, attempt_id: uuid.UUID,
                   now: datetime, *, image: CanonicalImage | None = None, ready_payload: EncodedPayload | None = None):
    """
    Vše, co musí platit TĚSNĚ před odesláním, nad operací, kterou volající drží (zámek řádku nebo
    vlastní nevložený objekt): lifecycle a termín, použitelná trasa, schopnost adaptéru, payload
    odpovídající cíli. Jen čte — nic nezapisuje a hardware nevolá.

    Vrací `(prepared, request, blocked, evidence)`: `blocked` None = lze odeslat `request` přes
    `prepared`; jinak důvod, proč hranici překročit nejde. `evidence` je snímek cíle a trasy pro řádek
    pokusu (vyplněný i u zablokované trasy).
    """
    policy = policy_for(operation.kind)
    evidence = {"generation": operation.generation, "desired_version": operation.desired_version,
                "desired_fingerprint": operation.desired_fingerprint}
    blocked = _preflight(operation, device, policy, now, sending=True)
    prepared = payload = None
    if blocked is None:
        route, route_values = _prepare_route(device, attempt_id)
        evidence.update(route_values)
        if isinstance(route, _Blocked):
            blocked = route
        else:
            prepared = route
            if not prepared.adapter.describe().capabilities.supports(policy.contract_kind):
                blocked = _block(FailureClass.NOT_SUPPORTED, "OPERATION_NOT_SUPPORTED",
                                 f"Adaptér operaci {operation.kind} nepodporuje")
            elif operation.kind == HardwareOperationKind.SET_DISPLAY.value:
                payload = _display_payload(db, operation, device, prepared, image, ready_payload)
                if isinstance(payload, _Blocked):
                    blocked, payload = payload, None
    if blocked is not None:
        return None, None, blocked, evidence
    request = SubmitRequest(
        request_id=attempt_id.hex, kind=policy.contract_kind, target=prepared.target, payload=payload,
        content_fingerprint=operation.desired_fingerprint, idempotency_key=operation.idempotency_key,
        deadline=operation.deadline_at,
    )
    return prepared, request, None, evidence


def _mark_submitted(operation: HardwareOperation, now: datetime) -> None:
    """Hranice odeslání. Od commitu této změny platí: příkaz MOHL dorazit k providerovi — pád kdykoliv
    potom (i před samotným voláním adaptéru) vede k ověření, nikdy ke slepému odeslání."""
    operation.status = OperationStatus.SUBMITTED.value
    operation.submitted_at = now
    operation.attempt_count += 1
    operation.lease_expires_at = now + timedelta(seconds=LEASE_SECONDS)


def _submit_step(db: Session, claim: Claim, run: RunResult, *, actor_user_id, inline_verify: bool):
    if claim.request is None and claim.blocked is None:
        # --- hranice odeslání ve vlastní transakci (claim převzal jen lease: stav DISPATCHING) ---
        now = _utcnow()
        operation = _locked_operation(db, claim.operation_id)
        if operation is None or operation.lease_token != claim.token or operation.status != OperationStatus.DISPATCHING.value:
            db.rollback()
            run.stale = True
            return None
        device = db.query(ESLDevice).filter(ESLDevice.id == operation.device_id).populate_existing().one_or_none()
        # Operace mohla být sloučena na novější cíl mezi claimem a hranicí: odešle se už AKTUÁLNÍ cíl a
        # pokus ponese to, co se SKUTEČNĚ odeslalo.
        claim.generation, claim.kind = operation.generation, operation.kind
        claim.prepared, claim.request, claim.blocked, evidence = _send_boundary(db, operation, device, claim.attempt_id, now)
        if claim.blocked is None:
            _mark_submitted(operation, now)
            evidence["send_boundary_at"] = now
        _update_attempt(db, claim.attempt_id, evidence)
        db.commit()  # zablokovaný krok: jen snímek trasy; stav operace zapíše finalizace pod zámkem zařízení
    else:
        _end_transaction(db)

    if claim.blocked is not None:
        outcome = blocked_submit_outcome(claim.attempt_id.hex, _BlockedError(claim.blocked))
        return _finalize_submit(db, claim, outcome, run, actor_user_id=actor_user_id, sent=False, blocked=claim.blocked)
    prepared, request = claim.prepared, claim.request

    # --- I/O mimo transakci ---
    run.submits += 1
    try:
        outcome = prepared.submit(request)
    except AdapterIOInTransactionError:
        raise
    except Exception:  # noqa: BLE001 — výjimka uprostřed volání = nevíme, zda příkaz dorazil
        logger.exception("hardware_operation_adapter_exception", extra={"operation_id": str(claim.operation_id), "step": "submit"})
        outcome = SubmitOutcome(request.request_id, OutcomeClass.UNKNOWN_OUTCOME, error_code="ADAPTER_EXCEPTION",
                                message="Adaptér skončil výjimkou — výsledek odeslání není znám")
    can_verify = inline_verify and prepared.adapter.describe().capabilities.supports_status_query
    return _finalize_submit(db, claim, outcome, run, actor_user_id=actor_user_id, sent=True,
                            prepared=prepared if can_verify else None)


class _BlockedError:
    """Tvar `HardwareConfigurationError` (code, message) pro `blocked_submit_outcome`."""

    def __init__(self, blocked: _Blocked):
        self.code = blocked.transition.failure_code or "BLOCKED"
        self.message = blocked.message


def _expects_verification(kind: str, outcome: SubmitOutcome, prepared: PreparedIO) -> bool:
    """ODHAD (bez DB), zda výsledek odeslání povede do stavu, který se hned ověřuje dotazem. Závazně
    rozhoduje až finalizace pod zámkem; rozejde-li se s odhadem, jen se dotaz zahodí nebo provede zvlášť."""
    policy = policy_for(kind)
    required = policy.completion_level or effective_required_level(prepared.connection.required_confirmation_level)
    predicted = decide_after_submit(policy, outcome, required=required, attempt_count=1, max_attempts=1)
    return predicted.status in (OperationStatus.ACCEPTED, OperationStatus.VERIFY_REQUIRED)


def _query_hardware(prepared: PreparedIO, run: RunResult, operation_id: uuid.UUID) -> QueryResult:
    """Dotaz adaptéru MIMO transakci. Výjimka uprostřed volání = stav se nepodařilo zjistit."""
    run.queries += 1
    try:
        return prepared.query(fresh=True)
    except AdapterIOInTransactionError:
        raise
    except Exception:  # noqa: BLE001
        logger.exception("hardware_operation_adapter_exception", extra={"operation_id": str(operation_id), "step": "query"})
        return QueryResult(target=prepared.target, outcome_class=OutcomeClass.UNKNOWN_OUTCOME, known=True,
                           error_code="ADAPTER_EXCEPTION", message="Adaptér skončil výjimkou — stav se nepodařilo zjistit")


def _record_route(db: Session, claim: Claim, outcome_class: OutcomeClass, error_code: str | None,
                  retry_after: float | None, now: datetime) -> None:
    """Signál pro circuit breaker z výsledku kroku, který SKUTEČNĚ oslovil hardware (trasa z přípravy
    kroku, ne z aktuálního řádku zařízení). Volá se v transakci finalizace po zámku zařízení a operace."""
    prepared = claim.prepared
    if prepared is None:
        return
    signal = classify_route_signal(outcome_class, error_code, retry_after)
    # 8A-2B-8: totéž jako pozorování health gateway (zdarma, bez I/O). Pořadí zámků: gateway PŘED circuitem.
    gateway_health.record_route_outcome(
        db, gateway_id=prepared.gateway.id if prepared.gateway is not None else None, snapshot=prepared.gateway,
        signal=signal, now=now,
    )
    circuits.record_route_signal(
        db,
        circuits.Route(prepared.context.tenant_id, prepared.connection.id, prepared.target.store_id,
                       prepared.gateway.id if prepared.gateway is not None else None),
        signal, now=now, operation_id=claim.operation_id, known_clean=claim.route_clean,
        commit_clock=True,   # 8A-SCALE-1F: čas otevření circuitu = okamžik zápisu pod zámkem, ne začátek finalizace
    )
    if signal.kind is not SignalKind.SUCCESS:
        claim.route_clean = False  # další úspěch téhož běhu už má co nulovat


def _apply_query_result(ctx: StepContext, handler: OperationHandler, result: QueryResult) -> None:
    """Výsledek dotazu AKTUÁLNÍ generace -> stav operace. Volá se pod zámkem zařízení a operace."""
    operation = ctx.operation
    operation.verify_count += 1
    # 8A-2B-8: i termín dalšího OVĚŘENÍ / opakování po ověření nese ohraničený jitter (bouře ověřování po obnově).
    _apply_transition(operation, _with_retry_jitter(operation, handler.on_query(ctx, result)), now=ctx.now, message=result.message)


def _finalize_submit(db: Session, claim: Claim, outcome: SubmitOutcome, run: RunResult, *, actor_user_id,
                     sent: bool, blocked: _Blocked | None = None, prepared: PreparedIO | None = None):
    """
    Zápis výsledku odeslání. `prepared` = běh smí výsledek hned ověřit dotazem.

    8A-2B-6P: u SYNCHRONNÍHO providera se ověřovací dotaz (čtení, žádný vedlejší účinek) provede ještě
    PŘED transakcí finalizace a výsledek odeslání i dotazu se zapíše jedním commitem. Po celou dobu je
    operace SUBMITTED s platným lease — pád kdekoliv mezi odesláním a tímto commitem řeší recovery
    ověřením, stejně jako pád těsně po odeslání. Asynchronní provider (výsledek odeslání nese
    provider_operation_id, na který se teprve čeká) si výsledek odeslání commitne zvlášť a dotaz je
    samostatný krok.
    """
    verification = None
    if (prepared is not None and blocked is None and sent and claim.kind
            and not prepared.adapter.describe().capabilities.supports_async_operations
            and _expects_verification(claim.kind, outcome, prepared)):
        _end_transaction(db)  # stejně jako před každým jiným I/O: dotaz nesmí běžet v otevřené transakci
        query_started = _utcnow()
        verification = (_query_hardware(prepared, run, claim.operation_id), query_started)

    now = _utcnow()
    device, operation = _lock_device_then_operation(db, claim.operation_id, claim.device_id)
    if blocked is not None:
        submit_result = _attempt_result(now=now, outcome_class=None, failure_class=blocked.transition.failure_class,
                                        error_code=blocked.transition.failure_code, message=blocked.message)
    else:
        submit_result = _attempt_result(
            now=now, outcome_class=outcome.outcome_class, confirmation_level=outcome.confirmation_level,
            provider_operation_id=outcome.provider_operation_id,
            failure_class=failure_class_of(outcome.outcome_class, outcome.error_code), error_code=outcome.error_code,
            message=outcome.message, retry_after=outcome.retry_after,
        )
    pending_result = [submit_result]
    if sent and blocked is None:
        # 8A-2B-7: co fyzický krok řekl o TRASE (circuit breaker) — platí i pro opožděný výsledek.
        _record_route(db, claim, outcome.outcome_class, outcome.error_code, outcome.retry_after, now)
        if verification is not None:
            result = verification[0]
            _record_route(db, claim, result.outcome_class, result.error_code, result.retry_after, now)

    def record_submit_result(query_attempt: dict | None = None) -> None:
        """Výsledek pokusu SUBMIT — zapíše se VŽDY a právě jednou (`WHERE finished_at IS NULL`), ať
        finalizace skončí jakkoliv. S `query_attempt` vznikne týmž příkazem i hotový pokus QUERY."""
        if not pending_result:
            return
        parameters = {"f_attempt_id": claim.attempt_id, **{f"f_{name}": value for name, value in pending_result.pop().items()}}
        if query_attempt is None:
            db.execute(_finish_attempt_statement(None), parameters)
        else:
            parameters.update({f"q_{name}": value for name, value in query_attempt.items()})
            db.execute(_finish_attempt_statement(tuple(sorted(query_attempt))), parameters)

    if verification is None:
        record_submit_result()  # s ověřením v ruce se zápis odloží, aby šel jedním příkazem s pokusem QUERY
    if operation is None or operation.lease_token != claim.token:
        # Opožděný výsledek: lease mezitím převzal někdo jiný. Zůstane jen důkaz v našem pokusu.
        record_submit_result()
        db.commit()
        run.stale = True
        logger.warning("hardware_operation_stale_result_ignored", extra={
            "operation_id": str(claim.operation_id), "step": "submit", "outcome_class": outcome.outcome_class.value,
            "error_code": outcome.error_code})
        return None

    handler = handler_for(operation.kind)
    ctx = StepContext(db, operation, device, now, run, actor_user_id=actor_user_id, sent=sent, status_before=operation.status)
    if operation.generation != claim.generation:
        # Výsledek patří STARŠÍMU cíli: zapsán do pokusu, novější cíl jde znovu do fronty.
        handler.on_stale_submit(ctx, outcome)
        operation.status = OperationStatus.QUEUED.value
        operation.next_attempt_at = now + timedelta(seconds=ENQUEUE_GRACE_SECONDS)
        _clear_lease(operation)
        _record(run, operation)
        record_submit_result()
        db.commit()
        return _REQUEUED

    run.accepted, run.message, run.error_code = outcome.accepted, outcome.message, outcome.error_code
    if blocked is not None and blocked.transition.status in (OperationStatus.CANCELLED, OperationStatus.EXPIRED):
        handler.on_closed(ctx, blocked.transition)
        _apply_transition(operation, blocked.transition, now=now, message=blocked.message)
        _clear_lease(operation)
        _record(run, operation)
        record_submit_result()
        db.commit()
        return None

    required = handler.required_level(operation, device)
    operation.required_confirmation_level = required.value
    if blocked is not None:
        transition = blocked.transition
    else:
        transition = _with_retry_jitter(operation, decide_after_submit(
            policy_for(operation.kind), outcome, required=required, attempt_count=operation.attempt_count,
            max_attempts=operation.max_attempts,
        ))
    if outcome.accepted:
        operation.accepted_at = now
        if outcome.confirmation_level.rank > ConfirmationLevel(operation.reached_confirmation_level).rank:
            operation.reached_confirmation_level = outcome.confirmation_level.value
    if outcome.provider_operation_id:
        operation.provider_operation_id = outcome.provider_operation_id[:255]
    ctx.verify_follows = (
        prepared is not None and transition.status in (OperationStatus.ACCEPTED, OperationStatus.VERIFY_REQUIRED)
    )
    transition = handler.on_submit(ctx, outcome, transition) or transition
    _apply_transition(operation, transition, now=now, message=outcome.message)
    if not outcome.accepted:
        # 8A-2B-7P: strojově čitelný důvod neúspěšného kroku v normalizované taxonomii (diagnostika, AI_FIRMA).
        normalized = normalized_failure_of(operation.failure_class, operation.failure_code, status=operation.status)
        logger.info("hardware_operation_step_failed", extra={
            **_ids(operation), "failure_class": operation.failure_class, "failure_code": operation.failure_code,
            "normalized_failure": normalized.value if normalized is not None else None,
        })

    next_claim = None
    if prepared is not None and transition.status in (OperationStatus.ACCEPTED, OperationStatus.VERIFY_REQUIRED):
        query_attempt = _new_attempt(operation, AttemptKind.QUERY, claim.token, verification[1] if verification else now)
        for name, value in _route_values(device, prepared).items():
            setattr(query_attempt, name, value)
        if verification is not None:
            # Dotaz už proběhl (viz výše): pokus QUERY vzniká rovnou dokončený a výsledek se použije v této
            # transakci — stejné kroky a stejné pořadí jako samostatná finalizace dotazu, jeden commit.
            result = verification[0]
            ctx.status_before = operation.status
            _apply_query_result(ctx, handler, result)
            _clear_lease(operation)
            record_submit_result({**column_values(query_attempt), **_attempt_result(
                now=now, outcome_class=result.outcome_class, confirmation_level=result.confirmation_level,
                failure_class=failure_class_of(result.outcome_class, result.error_code), error_code=result.error_code,
                message=result.message, retry_after=result.retry_after), **_query_evidence(run)})
        else:
            # Ověření jako další krok téhož běhu: lease zůstává, pokus QUERY čeká na výsledek.
            db.add(query_attempt)
            operation.lease_expires_at = now + timedelta(seconds=LEASE_SECONDS)
            next_claim = Claim(operation.id, operation.device_id, query_attempt.id, claim.token, AttemptKind.QUERY,
                               operation.generation, prepared=prepared, kind=operation.kind)
    else:
        # Dotaz provedený naslepo podle odhadu, který se nepotvrdil (jiná požadovaná úroveň pod zámkem),
        # se jen zahodí: byl to čtecí krok a o stavu operace nerozhoduje.
        _clear_lease(operation)
    record_submit_result()
    _record(run, operation)
    db.commit()
    return next_claim


# --- krok: dotaz -----------------------------------------------------------------------------------------------------

def _query_step(db: Session, claim: Claim, run: RunResult, *, actor_user_id):
    prepared, result, blocked = claim.prepared, None, None
    if prepared is None:
        now = _utcnow()
        operation = db.query(HardwareOperation).filter(HardwareOperation.id == claim.operation_id).populate_existing().one_or_none()
        if operation is None or operation.lease_token != claim.token:
            db.rollback()
            run.stale = True
            return None
        device = db.query(ESLDevice).filter(ESLDevice.id == operation.device_id).populate_existing().one_or_none()
        blocked = _preflight(operation, device, policy_for(operation.kind), now, sending=False)
        if blocked is None:
            route, route_values = _prepare_route(device, claim.attempt_id)
            _update_attempt(db, claim.attempt_id, route_values)
            if isinstance(route, _Blocked):
                # Zablokovaná trasa: hardware se neosloví, handler dostane typovaný výsledek "nelze zjistit".
                result = blocked_query_result(device, _BlockedError(route))
            else:
                prepared = claim.prepared = route
        db.commit()  # konec čtecí transakce + snímek trasy v pokusu
    else:
        _end_transaction(db)

    if prepared is not None:
        result = _query_hardware(prepared, run, claim.operation_id)
    return _finalize_query(db, claim, result, run, actor_user_id=actor_user_id, blocked=blocked,
                           hardware_asked=prepared is not None)


def _finalize_query(db: Session, claim: Claim, result: QueryResult | None, run: RunResult, *, actor_user_id,
                    blocked: _Blocked | None, hardware_asked: bool = False):
    now = _utcnow()
    device, operation = _lock_device_then_operation(db, claim.operation_id, claim.device_id)
    if result is not None:
        _complete_attempt(
            db, claim.attempt_id, now=now, outcome_class=result.outcome_class, confirmation_level=result.confirmation_level,
            failure_class=failure_class_of(result.outcome_class, result.error_code), error_code=result.error_code,
            message=result.message, retry_after=result.retry_after,
        )
        if hardware_asked:
            _record_route(db, claim, result.outcome_class, result.error_code, result.retry_after, now)
    else:
        _complete_attempt(db, claim.attempt_id, now=now, outcome_class=None, failure_class=blocked.transition.failure_class,
                          error_code=blocked.transition.failure_code, message=blocked.message)
    if operation is None or operation.lease_token != claim.token:
        db.commit()
        run.stale = True
        logger.warning("hardware_operation_stale_result_ignored", extra={"operation_id": str(claim.operation_id), "step": "query"})
        return None

    handler = handler_for(operation.kind)
    ctx = StepContext(db, operation, device, now, run, actor_user_id=actor_user_id, status_before=operation.status)
    if operation.generation != claim.generation:
        operation.status = OperationStatus.QUEUED.value
        operation.next_attempt_at = now + timedelta(seconds=ENQUEUE_GRACE_SECONDS)
        _clear_lease(operation)
        _record(run, operation)
        db.commit()
        return _REQUEUED

    if result is None:
        if blocked.transition.status in (OperationStatus.CANCELLED, OperationStatus.EXPIRED):
            handler.on_closed(ctx, blocked.transition)
        _apply_transition(operation, blocked.transition, now=now, message=blocked.message)
    else:
        _apply_query_result(ctx, handler, result)
        _update_attempt(db, claim.attempt_id, _query_evidence(run))   # jen když handler doložil nesouhlas čtení
    _clear_lease(operation)
    _record(run, operation)
    db.commit()
    return None


# --- běh -------------------------------------------------------------------------------------------------------------

def run_operation(
    db: Session, operation_id: uuid.UUID, *, wake: bool = False, actor_user_id: uuid.UUID | None = None,
    owner: str | None = None, inline_verify: bool = True, schedule_wakeup: bool = True,
    resend_if_unconfirmed: bool = False, claim: Claim | None = None, dispatch_token: uuid.UUID | None = None,
) -> RunResult:
    """
    JEDINÁ cesta, kterou se operace fyzicky provádí — volá ji Celery task, recovery sweep i request,
    který smí synchronního providera (simulátor) obsloužit hned po svém commitu. Volající předává
    session BEZ rozpracované práce (případná otevřená transakce se nejdřív commitne).

    Jeden běh udělá nejvýš odeslání a navazující ověření; další opakování patří až dalšímu běhu
    (termín je v `next_attempt_at`, o probuzení se stará plánovaný task a recovery sweep).
    `resend_if_unconfirmed` předává handleru informaci, že běh vyvolal NOVÝ obchodní požadavek
    (handler smí přijatý, ale stále nepotvrzený stav odeslat znovu — viz `notes["continue"]`).

    Executor krok odesílá hned po převzetí, takže claim rovnou překračuje hranici odeslání
    (`cross_boundary`). `claim` = krok, který volající převzal už ve své (commitnuté) transakci
    přes `claim_in_transaction`.

    8A-2B-7: `dispatch_token` = token lease, kterým operaci uvolnil dispatcher — jen s ním smí executor
    převzít operaci, kterou dispatcher drží. Bez něj je to PŘÍMÉ provedení a `claim_operation` ho pustí
    jen přes vstupní kontrolu (circuit, rozpočty). Další krok operace (retry, ověření) už neplánuje
    žádný task na operaci: termín je v `next_attempt_at` a uvolní ho nejbližší tick dispatcheru
    (`schedule_wakeup` zůstává jen kvůli kompatibilitě volajících).
    """
    _end_transaction(db)
    run = RunResult(operation_id)
    if resend_if_unconfirmed:
        run.notes["resend_if_unconfirmed"] = True
    if claim is None:
        claim = claim_operation(db, operation_id, wake=wake, owner=owner, run=run, cross_boundary=True,
                                dispatch_token=dispatch_token)
    while claim is not None and run.steps < MAX_STEPS_PER_RUN:
        run.steps += 1
        if claim.action is AttemptKind.SUBMIT:
            following = _submit_step(db, claim, run, actor_user_id=actor_user_id, inline_verify=inline_verify)
        else:
            following = _query_step(db, claim, run, actor_user_id=actor_user_id)
        if following is _REQUEUED or (following is None and run.notes.pop("continue", False)):
            # Na hranici počtu kroků se další krok už neodešle (`_release` ho vrátí do fronty), takže
            # hranici odeslání překročit nesmí.
            claim = claim_operation(db, operation_id, owner=owner, run=run, cross_boundary=run.steps < MAX_STEPS_PER_RUN)
        else:
            claim = following
    if claim is not None:
        _release(db, claim)
    if run.status is None:
        row = db.execute(select(HardwareOperation.status, HardwareOperation.next_attempt_at)
                         .where(HardwareOperation.id == operation_id)).first()
        db.rollback()
        if row is not None:
            run.status, run.next_attempt_at = row.status, row.next_attempt_at
    return run


def _release(db: Session, claim: Claim) -> None:
    """Vrátí lease, který běh už nevyužije (vyčerpaný počet kroků). Nezahájený pokus se uzavře."""
    now = _utcnow()
    operation = _locked_operation(db, claim.operation_id)
    if operation is not None and operation.lease_token == claim.token:
        if operation.status == OperationStatus.DISPATCHING.value:
            operation.status = OperationStatus.QUEUED.value
        operation.next_attempt_at = now
        _clear_lease(operation)
        _complete_attempt(db, claim.attempt_id, now=now, outcome_class=None,
                          error_code="RUN_STEP_LIMIT", message="Krok nebyl proveden: běh vyčerpal počet kroků")
    db.commit()


# --- probuzení a recovery ----------------------------------------------------------------------------------------------

def enqueue_operation(operation_id: uuid.UUID, adapter_key: str | None = None) -> bool:
    """Pošle do Celery JEN ID operace. Selhání (nedostupný broker) se zaloguje a nevadí: operace je
    v PostgreSQL a převezme ji recovery sweep."""
    try:
        from app.worker import enqueue_hardware_operation
        enqueue_hardware_operation(str(operation_id), adapter_key=adapter_key)
        return True
    except Exception:  # noqa: BLE001
        logger.exception("hardware_operation_enqueue_failed", extra={"operation_id": str(operation_id)})
        return False


def enqueue_dispatched_operation(operation_id: uuid.UUID, dispatch_token: uuid.UUID, adapter_key: str | None = None) -> None:
    """8A-2B-7: zpráva pro executor o operaci, kterou dispatcher právě uvolnil — nese jen ID a token
    lease. Výjimku (nedostupný broker) NEpolyká: dispatcher na ni lease hned vrátí.
    8A-SCALE-1F: `adapter_key` určuje frontu executoru (adaptér bez deklarované thread-safety má vlastní procesy)."""
    from app.worker import enqueue_hardware_operation
    enqueue_hardware_operation(str(operation_id), dispatch_token=str(dispatch_token), adapter_key=adapter_key)


enqueue_dispatched_operation.accepts_adapter = True   # dispatcher předá adaptér skupiny (hardware_dispatcher._publish)


def execute_or_enqueue(db: Session, operation: HardwareOperation, device: ESLDevice, *,
                       actor_user_id: uuid.UUID | None = None) -> RunResult | None:
    """
    Volá se AŽ PO commitu operace. Provider, který odpovídá synchronně (dnes simulátor), se obslouží
    hned v tomto procesu — stejným executorem jako z Celery, I/O mimo transakci. Asynchronního
    providera (nebo nezjistitelnou trasu) obslouží worker: vrací None a operace zůstává QUEUED.
    """
    operation_id = operation.id
    synchronous, adapter_key = True, None
    try:
        connection, _gateway = route_snapshot(device)
        if connection is not None:
            adapter_key = connection.adapter_key
            from app.hardware.registry import UnknownAdapterError, get_adapter_v2
            try:
                synchronous = not get_adapter_v2(connection.adapter_key).describe().capabilities.supports_async_operations
            except UnknownAdapterError:
                synchronous = True  # executor operaci hned uzavře jako PROVIDER_CONFIG_INVALID
    finally:
        _end_transaction(db)
    if not synchronous:
        enqueue_operation(operation_id, adapter_key)
        return None
    return run_operation(db, operation_id, actor_user_id=actor_user_id)


def find_recoverable_operation_ids(db: Session, *, now: datetime, limit: int = RECOVERY_BATCH) -> list[uuid.UUID]:
    """
    Operace, které potřebují executor a nikdo je právě nedrží — nejvýš `limit`, nejstarší první:
      1) propadlý lease v DISPATCHING / SUBMITTED (pád workeru),
      2) čekající stav s uplynulým `next_attempt_at` (ztracený enqueue, splatný retry / ověření).
    Oba dotazy jdou přes částečné indexy nad otevřenými operacemi.
    """
    op = HardwareOperation
    expired = db.execute(
        select(op.id).where(
            op.lease_expires_at.isnot(None), op.lease_expires_at <= now,
            op.status.in_((OperationStatus.DISPATCHING.value, OperationStatus.SUBMITTED.value)),
        ).order_by(op.lease_expires_at).limit(limit)
    ).scalars().all()
    remaining = limit - len(expired)
    due = []
    if remaining > 0:
        due = db.execute(
            select(op.id).where(
                op.next_attempt_at.isnot(None), op.next_attempt_at <= now, op.status.in_(WAITING_STATUSES),
                or_(op.lease_expires_at.is_(None), op.lease_expires_at <= now),
            ).order_by(op.next_attempt_at).limit(remaining)
        ).scalars().all()
    db.rollback()
    return list(dict.fromkeys([*expired, *due]))


def recover_operations(db: Session, dispatch: Callable[[uuid.UUID], None], *, now: datetime | None = None,
                       limit: int = RECOVERY_BATCH) -> dict:
    """
    Ohraničená recovery pro ruční / diagnostické použití (periodicky ji od 8A-2B-7 dělá tick dispatcheru —
    beat tuto funkci nevolá). `dispatch(operation_id)` operaci buď rovnou provede (přes vstupní kontrolu),
    nebo pošle task s jejím ID. Dvojí převzetí nehrozí: o kroku rozhoduje až `claim_operation` pod
    zámkem řádku. `truncated` = sweep narazil na limit dávky a zbytek počká na další iteraci.
    """
    now = now or _utcnow()
    operation_ids = find_recoverable_operation_ids(db, now=now, limit=limit)
    result = {"operations": len(operation_ids), "dispatched": 0, "errors": 0, "truncated": len(operation_ids) >= limit}
    for operation_id in operation_ids:
        try:
            dispatch(operation_id)
            result["dispatched"] += 1
        except Exception:  # noqa: BLE001 — jedna operace nesmí zastavit sweep
            db.rollback()
            result["errors"] += 1
            logger.exception("hardware_operation_recovery_failed", extra={"operation_id": str(operation_id)})
    if operation_ids:
        logger.info("hardware_operations_recovered", extra=result)
    return result
