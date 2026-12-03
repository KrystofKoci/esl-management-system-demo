"""
8A-2B-6: lifecycle ESL zařízení (app/hardware/device_lifecycle.py) řízený trvalými PROVISION /
DEPROVISION operacemi. Tady se lifecycle MĚNÍ; fyzickou práci dělá výhradně executor
(app/services/hardware_operation_service.py) — žádné volání adaptéru v transakci, která zařízení zakládá.

    registrace   zařízení + PROVISION operace v JEDNÉ transakci (lifecycle PROVISIONING) -> COMMIT ->
                 teprve potom provedení: synchronní provider (simulátor) hned v requestu stejným
                 executorem, asynchronní provider ve workeru — API se vrací s PROVISIONING a zařízení
                 přejde do ACTIVE, až provider práci dokončí.
    PROVISION    CONFIRMED -> ACTIVE
                 FAILED    -> PROVISIONING_FAILED (záznam, operace i pokusy zůstávají; lze zopakovat)
                 nejistý výsledek -> VERIFY_REQUIRED: dotaz, zda provider zařízení zná. Znovu se odešle
                 až po DOLOŽENÉM "nezná"; "zná" = provisioning proběhl.
    vyřazení     ACTIVE / SUSPENDED / PROVISIONING_FAILED -> DEPROVISIONING + DEPROVISION operace
                 CONFIRMED -> RETIRED (retired_at, konec přiřazení produktu; záznam a historie zůstávají)
                 FAILED    -> zůstává DEPROVISIONING, důvod je v operaci a jejích pokusech

Externí identitu, firmware ani model služba NEVYMÝŠLÍ: kontrakt adaptéru je při provisioningu nevrací.
Globální unikátnost `hardware_id` se nemění — vyřazené zařízení své ID dál drží.

Veřejný endpoint pro vyřazení zatím neexistuje (API ani frontend ho nemají a zařízení se dnes nedají
mazat vůbec); `request_deprovision` / `retry_provisioning` jsou doménové funkce pro budoucí endpoint.
"""
import uuid
from datetime import datetime, timezone

from sqlalchemy.orm import Session

from app.hardware.compat import is_configuration_block
from app.hardware.contracts import ConfirmationLevel, OutcomeClass, QueryResult, SubmitOutcome
from app.hardware.device_lifecycle import DeviceLifecycle
from app.hardware.operations import (
    FailureClass, HardwareOperationKind, OPEN_STATUSES, OperationStatus, Transition, retry_or_fail, verify_undetermined,
)
from app.models.audit import AuditAction
from app.models.esl import ESLAssignment, ESLDevice
from app.models.hardware_operation import HardwareOperation
from app.services import hardware_operation_service as hw_ops
from app.services.audit_service import write_audit_log
from app.services.hardware_operation_service import OperationHandler, RunResult, StepContext

_PROVISIONABLE = (DeviceLifecycle.REGISTERED.value, DeviceLifecycle.PROVISIONING_FAILED.value)
_DEPROVISIONABLE = (
    DeviceLifecycle.ACTIVE.value, DeviceLifecycle.SUSPENDED.value, DeviceLifecycle.PROVISIONING_FAILED.value,
    DeviceLifecycle.DEPROVISIONING.value,
)
# Dotaz, ze kterého nejde nic vyvodit (hardware neoslověn / nedosažitelný / chyba dotazu).
_INCONCLUSIVE = (
    OutcomeClass.UNREACHABLE, OutcomeClass.UNKNOWN_OUTCOME, OutcomeClass.RATE_LIMITED, OutcomeClass.AUTH_FAILED,
    OutcomeClass.REJECTED_TRANSIENT,
)


class DeviceLifecycleError(ValueError):
    """Požadovaný přechod lifecycle není ze současného stavu dovolen."""


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _bounded(ctx: StepContext) -> Transition:
    """Ověření nic nerozhodlo. Na rozdíl od SET_DISPLAY tu žádné pasivní potvrzení později nepřijde,
    takže po vyčerpání dotazů operace končí FAILED / UNKNOWN_OUTCOME — rozhodne člověk."""
    transition = verify_undetermined(OperationStatus(ctx.status_before), verify_count=ctx.operation.verify_count)
    if transition.status is OperationStatus.ACCEPTED and transition.delay_seconds is None:
        return Transition(OperationStatus.FAILED, FailureClass.UNKNOWN_OUTCOME, "VERIFY_EXHAUSTED")
    return transition


def _inconclusive(result: QueryResult) -> bool:
    return is_configuration_block(result) or result.outcome_class in _INCONCLUSIVE


# --- PROVISION ---------------------------------------------------------------------------------------------

class _ProvisionHandler(OperationHandler):

    @staticmethod
    def _settle(ctx: StepContext, transition: Transition) -> Transition:
        device = ctx.device
        if device is None or device.lifecycle_status != DeviceLifecycle.PROVISIONING.value:
            return transition
        if transition.status is OperationStatus.CONFIRMED:
            device.lifecycle_status = DeviceLifecycle.ACTIVE.value
        elif transition.terminal:
            device.lifecycle_status = DeviceLifecycle.PROVISIONING_FAILED.value
        return transition

    def on_submit(self, ctx: StepContext, outcome: SubmitOutcome, transition: Transition) -> Transition:
        return self._settle(ctx, transition)

    def on_query(self, ctx: StepContext, result: QueryResult) -> Transition:
        operation = ctx.operation
        if _inconclusive(result):
            return self._settle(ctx, _bounded(ctx))
        if result.known:
            # Provider zařízení zná -> nejistý (nebo jen přijatý) provisioning PROBĚHL.
            operation.reached_confirmation_level = ConfirmationLevel.DEVICE_ACKNOWLEDGED.value
            return self._settle(ctx, Transition(OperationStatus.CONFIRMED))
        if ctx.status_before == OperationStatus.ACCEPTED.value:
            # Provider příkaz PŘIJAL a ještě na něm pracuje (asynchronní provisioning): "zatím nezná"
            # není důkaz nezdaru — čeká se (omezeně), znovu se neodesílá.
            return self._settle(ctx, _bounded(ctx))
        # Po NEJISTÉM odeslání je doloženo, že provider zařízení nezná -> bezpečné opakování v rozpočtu.
        return self._settle(ctx, retry_or_fail(
            FailureClass.UNKNOWN_OUTCOME, "NOT_PROVISIONED", attempt_count=operation.attempt_count,
            max_attempts=operation.max_attempts,
        ))

    def on_closed(self, ctx: StepContext, transition: Transition) -> None:
        self._settle(ctx, transition)


def begin_provisioning(
    db: Session, device: ESLDevice, *, created_by: uuid.UUID | None = None, now: datetime | None = None,
) -> HardwareOperation:
    """
    Zařízení -> PROVISIONING + trvalá PROVISION operace, v transakci VOLAJÍCÍHO (jen flush). Volající
    commitne a teprve potom operaci spustí (`hw_ops.execute_or_enqueue`). Selže-li commit, nevznikne
    zařízení ani operace a žádné I/O nenastane.
    """
    if device.lifecycle_status == DeviceLifecycle.RETIRED.value:
        raise DeviceLifecycleError("Vyřazené zařízení nelze znovu provisionovat")
    device.lifecycle_status = DeviceLifecycle.PROVISIONING.value
    db.add(device)
    db.flush()
    return hw_ops.create_operation(db, device, HardwareOperationKind.PROVISION, created_by=created_by, now=now)


def retry_provisioning(db: Session, device: ESLDevice, *, created_by: uuid.UUID | None = None) -> HardwareOperation:
    """Řízené zopakování po PROVISIONING_FAILED — NOVÁ operace (příkazy se neslučují), stará zůstává
    v historii. Volající drží zámek zařízení a commituje."""
    if device.lifecycle_status not in _PROVISIONABLE:
        raise DeviceLifecycleError(f"Provisioning nelze zopakovat ze stavu {device.lifecycle_status}")
    return begin_provisioning(db, device, created_by=created_by)


def provision_now(db: Session, device: ESLDevice, *, created_by: uuid.UUID | None = None) -> RunResult | None:
    """Pro seedy a nástroje: `begin_provisioning` + commit + provedení. Stejná trvalá cesta jako
    registrace přes API — žádný zvláštní "rychlý" provisioning pro simulátor."""
    operation = begin_provisioning(db, device, created_by=created_by)
    db.commit()
    return hw_ops.execute_or_enqueue(db, operation, device, actor_user_id=created_by)


# --- DEPROVISION -------------------------------------------------------------------------------------------

def _retire(db: Session, device: ESLDevice, now: datetime) -> None:
    """RETIRED je konečný: žádná další hardware práce. Záznam, audit, operace, pokusy i historie
    přiřazení zůstávají; jen se uzavře otevřené přiřazení, aby reconciliace na zařízení přestaly cílit."""
    device.lifecycle_status = DeviceLifecycle.RETIRED.value
    device.retired_at = now
    for assignment in db.query(ESLAssignment).filter(
            ESLAssignment.esl_device_id == device.id, ESLAssignment.unassigned_at.is_(None)):
        assignment.unassigned_at = now
    device.assigned_product_id = None
    device.assigned_template_id = None
    device.desired_price = None


class _DeprovisionHandler(OperationHandler):

    @staticmethod
    def _settle(ctx: StepContext, transition: Transition) -> Transition:
        device = ctx.device
        if (device is not None and transition.status is OperationStatus.CONFIRMED
                and device.lifecycle_status == DeviceLifecycle.DEPROVISIONING.value):
            _retire(ctx.db, device, ctx.now)
        return transition

    def on_submit(self, ctx: StepContext, outcome: SubmitOutcome, transition: Transition) -> Transition:
        return self._settle(ctx, transition)

    def on_query(self, ctx: StepContext, result: QueryResult) -> Transition:
        operation = ctx.operation
        if _inconclusive(result):
            return _bounded(ctx)
        if not result.known:
            # Provider zařízení už nezná -> nejisté odhlášení PROBĚHLO.
            operation.reached_confirmation_level = ConfirmationLevel.DEVICE_ACKNOWLEDGED.value
            return self._settle(ctx, Transition(OperationStatus.CONFIRMED))
        if ctx.status_before == OperationStatus.ACCEPTED.value:
            return _bounded(ctx)  # provider odhlášení přijal a ještě ho neprovedl — čeká se, neopakuje
        return retry_or_fail(
            FailureClass.UNKNOWN_OUTCOME, "STILL_PROVISIONED", attempt_count=operation.attempt_count,
            max_attempts=operation.max_attempts,
        )


def request_deprovision(
    db: Session, device: ESLDevice, *, created_by: uuid.UUID | None = None, now: datetime | None = None,
) -> HardwareOperation:
    """
    Zařízení -> DEPROVISIONING + trvalá DEPROVISION operace, v transakci volajícího (drží zámek
    zařízení; commitne a potom operaci spustí). Od této chvíle zařízení nedostává běžný obsah:
    otevřená SET_DISPLAY operace, kterou ještě nedrží executor, se zruší a její čekající položky jobů
    skončí CANCELLED. Opakovaná žádost ze stavu DEPROVISIONING je dovolená jen bez otevřené
    DEPROVISION operace (zopakování po selhání).
    """
    from app.services.esl_update_service import cancel_display_update_for

    now = now or _utcnow()
    if device.lifecycle_status not in _DEPROVISIONABLE:
        raise DeviceLifecycleError(f"Zařízení nelze vyřadit ze stavu {device.lifecycle_status}")
    pending = db.query(HardwareOperation.id).filter(
        HardwareOperation.device_id == device.id, HardwareOperation.kind == HardwareOperationKind.DEPROVISION.value,
        HardwareOperation.status.in_(OPEN_STATUSES),
    ).first()
    if pending is not None:
        raise DeviceLifecycleError("Vyřazení zařízení už probíhá")
    device.lifecycle_status = DeviceLifecycle.DEPROVISIONING.value
    cancel_display_update_for(db, device, code="DEVICE_DEPROVISIONING", message="Zařízení se vyřazuje z provozu", now=now)
    operation = hw_ops.create_operation(db, device, HardwareOperationKind.DEPROVISION, created_by=created_by, now=now)
    if created_by is not None:
        write_audit_log(
            db, tenant_id=device.tenant_id, action=AuditAction.ESL_UPDATED, user_id=created_by,
            entity_type="ESLDevice", entity_id=str(device.id), store_id=device.store_id, source="MANUAL", commit=False,
            details={"operation": "DEPROVISION_REQUESTED", "hardware_operation_id": str(operation.id)},
        )
    return operation


hw_ops.register_handler(HardwareOperationKind.PROVISION, _ProvisionHandler())
hw_ops.register_handler(HardwareOperationKind.DEPROVISION, _DeprovisionHandler())
