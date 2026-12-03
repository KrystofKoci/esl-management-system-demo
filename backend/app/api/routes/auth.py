import logging
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, Request, status
from sqlalchemy.orm import Session

from app.core import login_guard
from app.core import rate_limit as rl
from app.core.config import settings
from app.core.deps import get_current_user, CurrentUser
from app.core.password_policy import PasswordPolicyError, validate_password
from app.core.security import decode_token, dummy_verify_password, hash_password, verify_password
from app.db.session import get_db
from app.models.audit import AuditAction
from app.models.auth import User
from app.models.tenant import Tenant
from app.schemas.auth import (
    ChangePasswordRequest, LoginRequest, LoginResponse, LogoutRequest, RefreshRequest, TokenResponse, UserOut,
)
from app.services import mfa_service, security_events, session_service
from app.services.audit_service import write_audit_log

router = APIRouter(prefix="/api/auth", tags=["auth"])


security_log = logging.getLogger("app.security")

_INVALID_LOGIN = "Neplatný tenant, e-mail nebo heslo"
_INVALID_REFRESH = "Neplatný nebo expirovaný refresh token"
# SEC-PROD-2: jedna generická 429 odpověď pro login — stejná pro existující i neexistující účet.
_TOO_MANY_LOGIN = "Příliš mnoho pokusů o přihlášení. Zkuste to prosím později."
_TOO_MANY_REFRESH = "Příliš mnoho požadavků. Zkuste to prosím později."
_PASSWORD_CHANGE_FAILED = "Změna hesla se nezdařila. Zkontrolujte aktuální heslo."
# SEC-PROD-3: pokusy o změnu hesla (ověření aktuálního hesla) na uživatele / okno.
PASSWORD_CHANGE_MAX_ATTEMPTS = 5
PASSWORD_CHANGE_WINDOW_SECONDS = 900


def _client_ip(request: Request) -> str:
    """Skutečná IP klienta — jen `request.client.host` (proxy trust řeší uvicorn, viz rate_limit.py)."""
    return request.client.host if request.client else "unknown"


def _request_id(request: Request) -> str | None:
    return getattr(request.state, "request_id", None)


def _rate_limited(detail: str, retry_after: int) -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_429_TOO_MANY_REQUESTS, detail=detail,
        headers={"Retry-After": str(max(int(retry_after), 1))},
    )


def _limiter_unavailable() -> HTTPException:
    return HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="Přihlášení je dočasně nedostupné")


def _log_login_failure(*, ip: str, tenant_slug: str, email: str, reason: str, scope: str | None = None) -> None:
    # Nikdy heslo ani token; e-mail jen jako nevratný fingerprint (request_id přidává logovací kontext).
    security_log.warning("auth_login_failed", extra={
        "reason": reason, "scope": scope, "client_ip": ip, "tenant_slug": tenant_slug[:100],
        "email_fingerprint": rl.email_fingerprint(email),
    })


@router.post("/login", response_model=LoginResponse, response_model_exclude_none=True)
def login(payload: LoginRequest, request: Request, db: Session = Depends(get_db)):
    ip = _client_ip(request)
    acct_key = rl.account_key(payload.tenant_slug, payload.email)
    window = settings.LOGIN_RATE_LIMIT_IP_WINDOW_SECONDS
    try:
        total = rl.hit(f"rl:login:ip:{ip}:all", settings.LOGIN_RATE_LIMIT_IP_TOTAL_MAX, window)
        ip_fail = rl.peek(f"rl:login:ip:{ip}:fail", settings.LOGIN_RATE_LIMIT_IP_FAILED_MAX)
        account = rl.peek(acct_key, settings.LOGIN_RATE_LIMIT_ACCOUNT_MAX)
    except rl.RateLimiterUnavailable:
        raise _limiter_unavailable()
    for scope, decision in (("ip_total", total), ("ip_failed", ip_fail), ("account", account)):
        if not decision.allowed:
            # Heslo se při blokaci vůbec neověřuje (ani správné heslo zablokovaný účet neodemkne).
            _log_login_failure(ip=ip, tenant_slug=payload.tenant_slug, email=payload.email,
                               reason="rate_limited", scope=scope)
            raise _rate_limited(_TOO_MANY_LOGIN, decision.retry_after)

    # 8A-2B-12A: rostoucí zpoždění / zablokování účtu — rozhoduje se PŘED ověřením hesla a stejně pro existující i
    # neexistující účet (klíč = tenant + e-mail z požadavku), takže odpověď neprozradí, zda účet existuje.
    guard = login_guard.check(acct_key)
    if not guard.allowed:
        _log_login_failure(ip=ip, tenant_slug=payload.tenant_slug, email=payload.email, reason="rate_limited",
                           scope=f"account_{guard.reason}")
        raise _rate_limited(_TOO_MANY_LOGIN, guard.retry_after)

    tenant = db.query(Tenant).filter(Tenant.slug == payload.tenant_slug, Tenant.is_active == True).first()  # noqa: E712
    user = (
        db.query(User).filter(User.tenant_id == tenant.id, User.email == payload.email).first() if tenant else None
    )
    if user is not None:
        password_ok = verify_password(payload.password, user.hashed_password)
    else:
        dummy_verify_password(payload.password)  # stejná bcrypt práce -> žádný timing oracle
        password_ok = False

    if not user or not user.is_active or not password_ok:
        try:
            rl.hit(f"rl:login:ip:{ip}:fail", settings.LOGIN_RATE_LIMIT_IP_FAILED_MAX, window)
            account_after = rl.hit(acct_key, settings.LOGIN_RATE_LIMIT_ACCOUNT_MAX,
                                   settings.LOGIN_RATE_LIMIT_ACCOUNT_WINDOW_SECONDS)
        except rl.RateLimiterUnavailable:
            account_after = rl.Decision(allowed=True)
        _log_login_failure(ip=ip, tenant_slug=payload.tenant_slug, email=payload.email,
                           reason="invalid_credentials")
        locked = login_guard.failure(acct_key, account_after.count)
        if tenant is not None:
            # AuditLog jen pro existující tenant (FK). Záměrně bez user_id a bez rozlišení
            # "účet neexistuje / neaktivní / špatné heslo" — žádný enumeration oracle ani pro auditory.
            write_audit_log(
                db, tenant_id=tenant.id, action=AuditAction.LOGIN_FAILED, source="MANUAL", success=False,
                ip_address=ip, request_id=_request_id(request),
                details={
                    "reason": "invalid_credentials",
                    "email": payload.email.strip().lower()[:254],
                    "account_rate_limit_triggered": account_after.count >= settings.LOGIN_RATE_LIMIT_ACCOUNT_MAX,
                },
            )
            if locked.reason == "locked":
                security_events.emit(
                    # Stejně jako LOGIN_FAILED bez user_id: ani auditor nepozná, zda účet existuje.
                    db, security_events.ACCOUNT_LOCKED, tenant_id=tenant.id, success=False,
                    ip_address=ip, request_id=_request_id(request),
                    details={"email": payload.email.strip().lower()[:254], "locked_seconds": locked.retry_after,
                             "failures": account_after.count},
                )
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail=_INVALID_LOGIN)

    login_guard.success(acct_key)
    rl.reset(acct_key)  # úspěch nuluje čítač účtu (IP čítače ne — sdílené NAT/prodejny)
    # 8A-2B-12A: heslo sedí. Účet s MFA dostane jen MEZIKROK (žádná session, žádné tokeny) a pokračuje kódem;
    # správce bez MFA musí nejdřív projít zápisem. Přihlášení (audit LOGIN) vzniká až po druhém faktoru.
    if user.mfa_enabled:
        return LoginResponse(mfa_required=True, mfa_token=mfa_service.create_mfa_token(user, "verify"))
    if mfa_service.required_for(user):
        return LoginResponse(mfa_required=True, mfa_enrollment_required=True,
                             mfa_token=mfa_service.create_mfa_token(user, "enroll"))
    return complete_login(db, user, ip=ip, request=request, mfa="none")


def complete_login(db: Session, user: User, *, ip: str, request: Request, mfa: str,
                   backup_codes: list[str] | None = None) -> LoginResponse:
    """Založí session a zapíše LOGIN — společné pro účet bez MFA i pro dokončení druhého faktoru (auth_mfa.py)."""
    # SEC-PROD-3: každý úspěšný login = nová refresh session (token family).
    access_token, refresh_token, _session = session_service.start_session(db, user, ip=ip)
    write_audit_log(
        db, tenant_id=user.tenant_id, action=AuditAction.LOGIN, user_id=user.id,
        user_display_name=user.full_name or user.email, source="MANUAL",
        ip_address=ip, request_id=_request_id(request), details={"mfa": mfa},
    )
    return LoginResponse(access_token=access_token, refresh_token=refresh_token,
                         must_change_password=bool(user.must_change_password), backup_codes=backup_codes)


@router.post("/refresh", response_model=TokenResponse)
def refresh(payload: RefreshRequest, request: Request, db: Session = Depends(get_db)):
    """
    SEC-PROD-3: rotace refresh tokenu v rámci server-side session (viz session_service):
    starý token po úspěchu okamžitě neplatí; opětovné použití už rotovaného tokenu revokuje
    celou family. SEC-PROD-2 limity: per IP (všechny pokusy, neplatné tokeny) a per uživatel.
    Klíče ani logy nikdy neobsahují token.
    """
    ip = _client_ip(request)
    window = settings.REFRESH_RATE_LIMIT_WINDOW_SECONDS
    try:
        total = rl.hit(f"rl:refresh:ip:{ip}:all", settings.REFRESH_RATE_LIMIT_IP_TOTAL_MAX, window)
        failed = rl.peek(f"rl:refresh:ip:{ip}:fail", settings.REFRESH_RATE_LIMIT_IP_FAILED_MAX)
    except rl.RateLimiterUnavailable:
        raise _limiter_unavailable()
    for scope, decision in (("ip_total", total), ("ip_failed", failed)):
        if not decision.allowed:
            security_log.warning("auth_refresh_rate_limited", extra={"scope": scope, "client_ip": ip})
            raise _rate_limited(_TOO_MANY_REFRESH, decision.retry_after)

    def _reject(reason: str) -> HTTPException:
        try:
            rl.hit(f"rl:refresh:ip:{ip}:fail", settings.REFRESH_RATE_LIMIT_IP_FAILED_MAX, window)
        except rl.RateLimiterUnavailable:
            pass
        security_log.warning("auth_refresh_failed", extra={"reason": reason, "client_ip": ip})
        return HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail=_INVALID_REFRESH)

    token_payload = decode_token(payload.refresh_token)
    # Odmítá i platně podepsaný ACCESS token — ten má type="access", ne "refresh".
    if not token_payload or token_payload.get("type") != "refresh" or not token_payload.get("sub"):
        raise _reject("invalid_token")

    try:
        per_user = rl.hit(f"rl:refresh:user:{token_payload['sub']}", settings.REFRESH_RATE_LIMIT_USER_MAX, window)
    except rl.RateLimiterUnavailable:
        raise _limiter_unavailable()
    if not per_user.allowed:
        security_log.warning("auth_refresh_rate_limited", extra={"scope": "user", "client_ip": ip})
        raise _rate_limited(_TOO_MANY_REFRESH, per_user.retry_after)

    try:
        user, access_token, refresh_token, _session = session_service.rotate(db, token_payload)
    except session_service.RefreshRejected as exc:
        if exc.reason == "reuse_detected" and exc.session is not None:
            # Možné odcizení tokenu: family je už revokovaná (session_service); audit bez tokenu/jti.
            write_audit_log(
                db, tenant_id=exc.session.tenant_id, action=AuditAction.REFRESH_TOKEN_REUSE_DETECTED,
                user_id=exc.session.user_id, entity_type="RefreshSession", entity_id=str(exc.session.id),
                source="SECURITY", success=False, ip_address=ip, request_id=_request_id(request),
                details={"rotation_count": exc.session.rotation_count, "family_revoked": True},
            )
        raise _reject(exc.reason)

    return TokenResponse(access_token=access_token, refresh_token=refresh_token,
                         must_change_password=bool(user.must_change_password))


@router.post("/logout")
def logout(request: Request, payload: LogoutRequest | None = None, db: Session = Depends(get_db)):
    """
    SEC-PROD-3: revokuje refresh session předaného refresh tokenu (a tím i access tokeny s jejím `sid`).
    Nevyžaduje platný access token (odhlášení musí fungovat i po jeho expiraci). Idempotentní:
    vždy 200 se stejnou odpovědí — neplatný/cizí/již revokovaný token nic neprozradí.
    """
    token_payload = decode_token(payload.refresh_token) if payload and payload.refresh_token else None
    if token_payload and token_payload.get("type") == "refresh":
        session = session_service.find_session_for_logout(db, token_payload)
        if session is not None and session_service.revoke_session(db, session, "logout"):
            db.commit()
            write_audit_log(
                db, tenant_id=session.tenant_id, action=AuditAction.LOGOUT, user_id=session.user_id,
                entity_type="RefreshSession", entity_id=str(session.id), source="MANUAL",
                ip_address=_client_ip(request), request_id=_request_id(request),
            )
        else:
            db.rollback()
    return {"detail": "Odhlášeno"}


@router.post("/logout-all")
def logout_all(request: Request, db: Session = Depends(get_db), current: CurrentUser = Depends(get_current_user)):
    """SEC-PROD-3: revokuje VŠECHNY refresh sessions přihlášeného uživatele (všechna zařízení)."""
    count = session_service.revoke_all_for_user(db, current.user.id, "logout_all")
    db.commit()
    write_audit_log(
        db, tenant_id=current.tenant_id, action=AuditAction.SESSIONS_REVOKED, user_id=current.user.id,
        user_display_name=current.user.full_name or current.user.email, entity_type="User",
        entity_id=str(current.user.id), source="MANUAL", ip_address=_client_ip(request),
        request_id=_request_id(request), details={"reason": "logout_all", "sessions_revoked": count},
    )
    return {"detail": "Odhlášeno ze všech zařízení", "sessions_revoked": count}


@router.post("/change-password")
def change_password(
    payload: ChangePasswordRequest, request: Request, db: Session = Depends(get_db),
    current: CurrentUser = Depends(get_current_user),
):
    """
    SEC-PROD-3: změna vlastního hesla. Ověří aktuální heslo (rate limit 5 / 15 min na uživatele),
    nové heslo podle password policy a jiné než současné. Po úspěchu revokuje VŠECHNY sessions
    (i tu aktuální) — klient se musí znovu přihlásit. Audit bez hesla/hashe.
    """
    user = current.user
    limit_key = f"rl:pwchange:user:{user.id}"
    try:
        attempt = rl.hit(limit_key, PASSWORD_CHANGE_MAX_ATTEMPTS, PASSWORD_CHANGE_WINDOW_SECONDS)
    except rl.RateLimiterUnavailable:
        raise _limiter_unavailable()
    if not attempt.allowed:
        raise _rate_limited("Příliš mnoho pokusů o změnu hesla. Zkuste to prosím později.", attempt.retry_after)

    if not verify_password(payload.current_password, user.hashed_password):
        security_log.warning("auth_password_change_failed", extra={"reason": "invalid_current_password",
                                                                   "user_id": str(user.id)})
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=_PASSWORD_CHANGE_FAILED)
    try:
        validate_password(payload.new_password)
    except PasswordPolicyError as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    if verify_password(payload.new_password, user.hashed_password):
        raise HTTPException(status_code=422, detail="Nové heslo musí být jiné než současné.")

    user.hashed_password = hash_password(payload.new_password)
    user.must_change_password = False
    user.password_changed_at = datetime.now(timezone.utc)
    revoked = session_service.revoke_all_for_user(db, user.id, "password_changed")
    db.commit()
    rl.reset(limit_key)
    write_audit_log(
        db, tenant_id=current.tenant_id, action=AuditAction.PASSWORD_CHANGED, user_id=user.id,
        user_display_name=user.full_name or user.email, entity_type="User", entity_id=str(user.id),
        source="MANUAL", ip_address=_client_ip(request), request_id=_request_id(request),
        details={"sessions_revoked": revoked},
    )
    return {"detail": "Heslo bylo změněno. Přihlaste se prosím znovu.", "sessions_revoked": revoked}


@router.get("/me", response_model=UserOut)
def me(current: CurrentUser = Depends(get_current_user)):
    u = current.user
    from app.models.auth import PermissionCode
    effective = (
        [p.value for p in PermissionCode] if current.role_name in ("SUPER_ADMIN", "TENANT_ADMIN")
        else sorted(current.permission_codes)
    )
    from app.services import dashboard_scope
    view = dashboard_scope.user_scope(current)
    return UserOut(id=str(u.id), email=u.email, full_name=u.full_name, role=current.role_name, permissions=effective,
                   must_change_password=bool(u.must_change_password), dashboard_mode=view.mode,
                   store_count=None if view.store_ids is None else len(view.store_ids))
