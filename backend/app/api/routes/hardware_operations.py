"""
8A-2B-6: read-only přehled hardware operací a jejich pokusů (pro provoz a diagnostiku; UI přijde v 2B-9).

RBAC (existující model, stejná politika jako seznam ESL a gateway):
- čtení má každý přihlášený uživatel v rámci svého store scope (`get_store_scope_ids`); tenant-wide
  role vidí vše v tenantu. Operace zařízení bez prodejny vidí jen tenant-wide role.
- cizí tenant = 404, stejný tenant mimo store scope = 403.

Operace tu NEJDOU zakládat: vznikají výhradně z ověřených doménových akcí (aktualizace obsahu,
registrace, identify, refresh-status), které si autorizaci řeší samy. Obecné
`POST /hardware-operations` s libovolným druhem by tyto kontroly obcházelo — záměrně neexistuje.

Odpovědi nenesou přihlašovací údaje, odkazy na tajemství, obsah renderu ani lease token; zprávy
v pokusech jsou bezpečné texty z kontraktu adaptéru.
"""
import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import and_, false, or_
from sqlalchemy.orm import Session

from app.core.deps import CurrentUser, get_current_user, get_store_scope_ids
from app.db.session import get_db
from app.hardware.operations import (
    HARDWARE_OPERATION_KINDS, NORMALIZED_FAILURES, OPERATION_STATUSES, normalized_failure_of,
)
from app.models.hardware_operation import HardwareOperation, HardwareOperationAttempt
from app.services import artifact_service
from app.schemas.hardware import (
    HardwareOperationAttemptOut, HardwareOperationDetail, HardwareOperationOut, HardwareOperationPage,
)

router = APIRouter(prefix="/api/hardware-operations", tags=["hardware-operations"])
PAGE_DEFAULT, PAGE_MAX = 50, 200
_FORBIDDEN = "Nemáte přístup k této prodejně"
# 8A-2B-9: stavy, ve kterých operace čeká a operátor má vidět proč a do kdy.
BACKOFF_STATUSES = ("RETRY_WAIT", "WAITING_CONNECTIVITY")
_COMPUTED = ("leased", "normalized_failure")
_FIELDS = tuple(name for name in HardwareOperationOut.model_fields if name not in _COMPUTED)
_ATTEMPT_FIELDS = tuple(name for name in HardwareOperationAttemptOut.model_fields if name not in _COMPUTED)


def _normalized(failure_class: str | None, failure_code: str | None, status: str | None = None) -> str | None:
    """8A-2B-7P: třída provozní taxonomie odvozená z uložených polí (žádný sloupec navíc)."""
    normalized = normalized_failure_of(failure_class, failure_code, status=status)
    return normalized.value if normalized is not None else None


def _same(column, value):
    return column.is_(None) if value is None else column == value


def _attempt_out(attempt: HardwareOperationAttempt) -> dict:
    data = {name: getattr(attempt, name) for name in _ATTEMPT_FIELDS}
    data["normalized_failure"] = _normalized(attempt.failure_class, attempt.error_code)
    return data


def _out(operation: HardwareOperation) -> dict:
    now = datetime.now(timezone.utc)
    data = {name: getattr(operation, name) for name in _FIELDS}
    data["leased"] = operation.lease_expires_at is not None and operation.lease_expires_at > now
    data["normalized_failure"] = _normalized(operation.failure_class, operation.failure_code, operation.status)
    return data


@router.get("", response_model=HardwareOperationPage)
def list_operations(
    device_id: uuid.UUID | None = None, store_id: uuid.UUID | None = None,
    provider_connection_id: uuid.UUID | None = None,
    kind: str | None = Query(None, pattern=f"^({'|'.join(HARDWARE_OPERATION_KINDS)})$"),
    status: str | None = Query(None, pattern=f"^({'|'.join(OPERATION_STATUSES)})$"),
    in_backoff: bool | None = None,
    normalized_failure: str | None = Query(None, pattern=f"^({'|'.join(NORMALIZED_FAILURES)})$"),
    limit: int = Query(PAGE_DEFAULT, ge=1, le=PAGE_MAX), offset: int = Query(0, ge=0),
    db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user),
):
    """Stránkovaný seznam, nejnovější první (`{items, total, limit, offset}`). Filtry běží v SQL před
    stránkováním a stejný dotaz počítá `total`.

    8A-2B-9 (backoff visibility): `in_backoff=true` = operace, které čekají (RETRY_WAIT na další pokus,
    WAITING_CONNECTIVITY na obnovu konektivity) — `next_attempt_at` říká, kdy to systém zkusí znovu (null =
    zaparkováno za otevřeným circuitem). `normalized_failure` filtruje podle třídy provozní taxonomie; ta se
    odvozuje z uložených (`failure_class`, `failure_code`, `status`), proto se nejdřív jedním dotazem zjistí
    kombinace přítomné ve výběru a filtruje se podle těch, které do třídy patří."""
    query = db.query(HardwareOperation).filter(HardwareOperation.tenant_id == current.tenant_id)
    scope = get_store_scope_ids(current)
    if store_id is not None:
        if scope is not None and store_id not in scope:
            query = query.filter(false())            # 8A-2B-12A: prodejna mimo rozsah = prázdný výsledek, jako neexistující
        query = query.filter(HardwareOperation.store_id == store_id)
    elif scope is not None:
        query = query.filter(HardwareOperation.store_id.in_(scope))  # NULL prodejna se store-scoped roli nevrací
    if device_id is not None:
        query = query.filter(HardwareOperation.device_id == device_id)
    if provider_connection_id is not None:
        query = query.filter(HardwareOperation.provider_connection_id == provider_connection_id)
    if kind is not None:
        query = query.filter(HardwareOperation.kind == kind)
    if status is not None:
        query = query.filter(HardwareOperation.status == status)
    if in_backoff is not None:
        waiting = HardwareOperation.status.in_(BACKOFF_STATUSES)
        query = query.filter(waiting if in_backoff else ~waiting)
    if normalized_failure is not None:
        combos = query.with_entities(
            HardwareOperation.failure_class, HardwareOperation.failure_code, HardwareOperation.status).distinct().all()
        matching = [combo for combo in combos if _normalized(*combo) == normalized_failure]
        if not matching:
            return HardwareOperationPage(items=[], total=0, limit=limit, offset=offset)
        query = query.filter(or_(*[and_(
            _same(HardwareOperation.failure_class, failure_class), _same(HardwareOperation.failure_code, failure_code),
            HardwareOperation.status == op_status,
        ) for failure_class, failure_code, op_status in matching]))
    rows = (query.order_by(HardwareOperation.created_at.desc(), HardwareOperation.id.desc())
            .limit(limit).offset(offset).all())
    return HardwareOperationPage(items=[_out(row) for row in rows], total=query.count(), limit=limit, offset=offset)


@router.get("/{operation_id}", response_model=HardwareOperationDetail)
def get_operation(operation_id: uuid.UUID, db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    """Detail operace včetně historie pokusů (v pořadí, jak proběhly)."""
    operation = (db.query(HardwareOperation)
                 .filter(HardwareOperation.tenant_id == current.tenant_id, HardwareOperation.id == operation_id).first())
    if operation is None:
        raise HTTPException(status_code=404, detail="Hardware operace nenalezena")  # cizí tenant = stejné 404
    scope = get_store_scope_ids(current)
    if scope is not None and (operation.store_id is None or operation.store_id not in scope):
        raise HTTPException(status_code=404, detail="Hardware operace nenalezena")   # 8A-2B-12A: mimo rozsah = jako neexistující
    attempts = (db.query(HardwareOperationAttempt)
                .filter(HardwareOperationAttempt.operation_id == operation.id)
                .order_by(HardwareOperationAttempt.attempt_number).all())
    artifacts = artifact_service.describe(
        db, operation.tenant_id, (operation.wire_artifact_id, operation.canonical_artifact_id),
    )
    return {**_out(operation),
            "attempts": [_attempt_out(attempt) for attempt in attempts],
            "artifacts": {"wire": artifacts.get(operation.wire_artifact_id),
                          "canonical": artifacts.get(operation.canonical_artifact_id)}}
