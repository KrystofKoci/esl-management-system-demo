"""
8A-2B-12A: MFA v přihlášení a ve správě vlastního účtu (logika: app/services/mfa_service.py).

Přihlášení (bez access tokenu; identitu nese krátký `mfa_token` z kroku "heslo"):
    POST /api/auth/login/mfa/verify          kód z aplikace nebo záložní kód -> tokeny
    POST /api/auth/login/mfa/enroll/start    správce bez MFA: tajemství + QR pro aplikaci
    POST /api/auth/login/mfa/enroll/confirm  potvrzení kódem -> MFA zapnuté, záložní kódy (jednou), tokeny
Vlastní účet (přihlášený uživatel; volitelné MFA ostatních rolí):
    GET  /api/auth/mfa                 stav
    POST /api/auth/mfa/setup/start     tajemství + QR
    POST /api/auth/mfa/setup/confirm   potvrzení -> záložní kódy
    POST /api/auth/mfa/backup-codes    nové záložní kódy (vyžaduje platný kód; staré přestanou platit)
    POST /api/auth/mfa/disable         vypnutí (heslo + kód); u rolí s povinným MFA 403
Všechny neúspěchy mezikroku vrací stejné 401 — neplatný/expirovaný mezikrok i špatný kód.
"""
from fastapi import APIRouter, Depends, HTTPException, Request
from sqlalchemy.orm import Session

from app.api.routes.auth import _client_ip, _limiter_unavailable, _rate_limited, _request_id, complete_login
from app.core import rate_limit as rl
from app.core.config import settings
from app.core.deps import CurrentUser, get_current_user
from app.core.security import verify_password
from app.db.session import get_db
from app.models.auth import User
from app.schemas.auth import LoginResponse, MfaCode, MfaCodeRequest, MfaDisableRequest, MfaTokenRequest
from app.services import mfa_service, security_events

router = APIRouter(prefix="/api/auth", tags=["auth"])
_INVALID = "Neplatný nebo expirovaný ověřovací kód"
_TOO_MANY = "Příliš mnoho pokusů o ověření. Zkuste to prosím později."
_NO_STORE = {"Cache-Control": "no-store"}


def _ip_budget(request: Request) -> str:
    """Mezikroky přihlášení sdílí IP limit s /login (stejný útočník, stejná cena)."""
    ip = _client_ip(request)
    try:
        total = rl.hit(f"rl:login:ip:{ip}:all", settings.LOGIN_RATE_LIMIT_IP_TOTAL_MAX, settings.LOGIN_RATE_LIMIT_IP_WINDOW_SECONDS)
    except rl.RateLimiterUnavailable:
        raise _limiter_unavailable() from None
    if not total.allowed:
        raise _rate_limited(_TOO_MANY, total.retry_after)
    return ip


def _event(db: Session, code: str, user: User, request: Request, *, success: bool = True, details: dict | None = None,
           actor: User | None = None) -> None:
    actor = actor or user
    security_events.emit(
        db, code, tenant_id=user.tenant_id, user_id=actor.id, user_display_name=actor.full_name or actor.email,
        entity_type="User", entity_id=str(user.id), success=success, ip_address=_client_ip(request),
        request_id=_request_id(request), details=details,
    )


def _failed(db: Session, user: User, request: Request, error: mfa_service.MfaError, stage: str) -> HTTPException:
    """Zapíše selhání a vrátí odpověď: 429 při vyčerpání pokusů, jinak jednotné 401."""
    _event(db, security_events.MFA_FAILED, user, request, success=False, details={"reason": error.code, "stage": stage})
    if error.code == "rate_limited":
        return _rate_limited(_TOO_MANY, error.retry_after)
    return HTTPException(status_code=401, detail=_INVALID)


def _after_verify(db: Session, user: User, request: Request, method: str) -> None:
    if method == "backup":
        _event(db, security_events.MFA_BACKUP_CODE_USED, user, request,
               details={"backup_codes_left": mfa_service.backup_codes_left(db, user)})


# --- přihlášení ----------------------------------------------------------------------------------------------

@router.post("/login/mfa/verify", response_model=LoginResponse, response_model_exclude_none=True)
def login_mfa_verify(payload: MfaCodeRequest, request: Request, db: Session = Depends(get_db)):
    ip = _ip_budget(request)
    user = mfa_service.user_for_mfa_token(db, payload.mfa_token, "verify")
    if user is None:
        raise HTTPException(status_code=401, detail=_INVALID)
    try:
        method = mfa_service.verify(db, user, payload.code)
    except mfa_service.MfaError as error:
        raise _failed(db, user, request, error, "login") from None
    _after_verify(db, user, request, method)
    return complete_login(db, user, ip=ip, request=request, mfa=method)


@router.post("/login/mfa/enroll/start")
def login_mfa_enroll_start(payload: MfaTokenRequest, request: Request, db: Session = Depends(get_db)):
    _ip_budget(request)
    user = mfa_service.user_for_mfa_token(db, payload.mfa_token, "enroll")
    if user is None or user.mfa_enabled:
        raise HTTPException(status_code=401, detail=_INVALID)
    from fastapi.responses import JSONResponse
    return JSONResponse(mfa_service.start_enrollment(db, user), headers=_NO_STORE)


@router.post("/login/mfa/enroll/confirm", response_model=LoginResponse, response_model_exclude_none=True)
def login_mfa_enroll_confirm(payload: MfaCodeRequest, request: Request, db: Session = Depends(get_db)):
    ip = _ip_budget(request)
    user = mfa_service.user_for_mfa_token(db, payload.mfa_token, "enroll")
    if user is None or user.mfa_enabled:
        raise HTTPException(status_code=401, detail=_INVALID)
    try:
        codes = mfa_service.confirm_enrollment(db, user, payload.code)
    except mfa_service.MfaError as error:
        raise _failed(db, user, request, error, "enroll") from None
    _event(db, security_events.MFA_ENROLLED, user, request, details={"required": mfa_service.required_for(user), "at": "login"})
    return complete_login(db, user, ip=ip, request=request, mfa="enrolled", backup_codes=codes)


# --- vlastní účet --------------------------------------------------------------------------------------------

@router.get("/mfa")
def mfa_status(db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    user = current.user
    return {"enabled": bool(user.mfa_enabled), "required": mfa_service.required_for(user),
            "enrolled_at": user.mfa_enrolled_at.isoformat() if user.mfa_enrolled_at else None,
            "backup_codes_left": mfa_service.backup_codes_left(db, user) if user.mfa_enabled else 0}


@router.post("/mfa/setup/start")
def mfa_setup_start(db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    if current.user.mfa_enabled:
        raise HTTPException(status_code=409, detail="Dvoufázové ověření je už zapnuté.")
    from fastapi.responses import JSONResponse
    return JSONResponse(mfa_service.start_enrollment(db, current.user), headers=_NO_STORE)


@router.post("/mfa/setup/confirm")
def mfa_setup_confirm(payload: MfaCode, request: Request, db: Session = Depends(get_db),
                      current: CurrentUser = Depends(get_current_user)):
    user = current.user
    try:
        codes = mfa_service.confirm_enrollment(db, user, payload.code)
    except mfa_service.MfaError as error:
        if error.code in ("already_enabled", "no_pending"):
            raise HTTPException(status_code=409, detail="Zápis dvoufázového ověření není rozpracovaný.") from None
        failure = _failed(db, user, request, error, "setup")
        raise (failure if failure.status_code == 429 else HTTPException(status_code=400, detail=_INVALID)) from None
    _event(db, security_events.MFA_ENROLLED, user, request, details={"required": mfa_service.required_for(user), "at": "account"})
    return {"enabled": True, "backup_codes": codes}


def _require_code(db: Session, user: User, request: Request, code: str, stage: str) -> None:
    try:
        method = mfa_service.verify(db, user, code)
    except mfa_service.MfaError as error:
        if error.code == "not_enrolled":
            raise HTTPException(status_code=409, detail="Dvoufázové ověření není zapnuté.") from None
        failure = _failed(db, user, request, error, stage)
        raise (failure if failure.status_code == 429 else HTTPException(status_code=400, detail=_INVALID)) from None
    _after_verify(db, user, request, method)


@router.post("/mfa/backup-codes")
def mfa_regenerate_backup_codes(payload: MfaCode, request: Request, db: Session = Depends(get_db),
                                current: CurrentUser = Depends(get_current_user)):
    _require_code(db, current.user, request, payload.code, "backup_codes")
    codes = mfa_service.regenerate_backup_codes(db, current.user)
    _event(db, security_events.MFA_BACKUP_CODES_REGENERATED, current.user, request)
    return {"backup_codes": codes}


@router.post("/mfa/disable")
def mfa_disable(payload: MfaDisableRequest, request: Request, db: Session = Depends(get_db),
                current: CurrentUser = Depends(get_current_user)):
    user = current.user
    if mfa_service.required_for(user):
        raise HTTPException(status_code=403, detail="Pro tuto roli je dvoufázové ověření povinné a nelze ho vypnout.")
    if not verify_password(payload.current_password, user.hashed_password):
        _event(db, security_events.MFA_FAILED, user, request, success=False, details={"reason": "invalid_password", "stage": "disable"})
        raise HTTPException(status_code=400, detail="Vypnutí se nezdařilo. Zkontrolujte heslo a kód.")
    _require_code(db, user, request, payload.code, "disable")
    mfa_service.reset(db, user)
    _event(db, security_events.MFA_DISABLED, user, request)
    return {"enabled": False}
