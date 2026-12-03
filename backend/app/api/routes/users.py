import secrets
import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, Request, Response, status
from pydantic import BaseModel, Field
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, selectinload

from app.db.session import get_db
from app.core.deps import require_permission, CurrentUser
from app.core.security import hash_password
from app.models.auth import User, Role, PermissionCode
from app.models.store import Store
from app.core.password_policy import validate_password
from app.schemas.users import UserListOut, UserCreate, UserUpdate, UserOut, RoleOut, PasswordResetOut
from app.services import mfa_service, privacy_service, security_events
from app.services import session_service
from app.services.audit_service import write_audit_log
from app.models.audit import AuditAction

router = APIRouter(prefix="/api/users", tags=["users"])

# Role, jejichž nositel je považován za "administrátora tenantu" pro účely
# last-admin ochrany (B4) — stejná definice jako implicitní bypass v
# `require_permission` (app/core/deps.py), aby obě místa vždy souhlasila
# na tom, kdo je "admin" tohoto tenantu. SUPER_ADMIN je v tomto projektu
# tenant-scoped role (Role má TenantScopedMixin) — NE globální superuser
# napříč tenanty (viz claude/rbac-and-user-management-esl.md).
ADMIN_ROLE_NAMES = {"SUPER_ADMIN", "TENANT_ADMIN"}


def _role_out(role: Role) -> RoleOut:
    return RoleOut(id=str(role.id), name=role.name)


def _user_out(user: User) -> UserOut:
    return UserOut(
        id=str(user.id), email=user.email, full_name=user.full_name, is_active=user.is_active,
        role=_role_out(user.role), store_ids=[str(s.id) for s in user.stores],
        created_at=user.created_at, mfa_enabled=bool(user.mfa_enabled), forgotten=user.forgotten_at is not None,
    )


def _get_tenant_role(db: Session, tenant_id: uuid.UUID, role_id: str) -> Role:
    try:
        role_uuid = uuid.UUID(role_id)
    except ValueError:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Neplatné ID role")
    role = db.query(Role).filter(Role.tenant_id == tenant_id, Role.id == role_uuid).first()
    if not role:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Role neexistuje v tomto tenantu")
    return role


def _get_tenant_stores(db: Session, tenant_id: uuid.UUID, store_ids: list[str]) -> list[Store]:
    if not store_ids:
        return []
    try:
        uuids = [uuid.UUID(s) for s in store_ids]
    except ValueError:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Neplatné ID prodejny")
    stores = db.query(Store).filter(Store.tenant_id == tenant_id, Store.id.in_(uuids)).all()
    if len(stores) != len(set(uuids)):
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Jedna nebo více prodejen neexistuje v tomto tenantu")
    return stores


def _is_last_active_admin(db: Session, tenant_id: uuid.UUID, user: User) -> bool:
    """
    B4 — bezpečnostní edge case "poslední admin": True, pokud `user` je PRÁVĚ TEĎ
    aktivní admin (SUPER_ADMIN/TENANT_ADMIN) a žádný JINÝ aktivní uživatel tenantu
    admin roli nemá. Použito PŘED aplikací změny (is_active=False nebo změna role
    pryč od admin role), aby tenant nemohl zůstat bez jediného administrátora.
    """
    if user.role.name not in ADMIN_ROLE_NAMES or not user.is_active:
        return False
    other_active_admins = (
        db.query(User)
        .join(Role, User.role_id == Role.id)
        .filter(
            User.tenant_id == tenant_id,
            User.id != user.id,
            User.is_active == True,  # noqa: E712
            Role.name.in_(ADMIN_ROLE_NAMES),
        )
        .count()
    )
    return other_active_admins == 0


@router.get("", response_model=list[UserListOut])
def list_users(
    db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.USER_MANAGE)),
):
    """
    B2 — seznam uživatelů TOHOTO tenantu (tenant isolation: nikdy napříč tenanty).

    `selectinload(User.stores)` (QA nález: filtr uživatelů podle prodejny na
    /admin/users) — bez něj by přístup na `u.stores` níže vyvolal jeden SQL
    dotaz PER uživatel (N+1 na úrovni DB v rámci tohoto jednoho requestu).
    `User.stores` může u konkrétního uživatele obsahovat jen `Store` řádky
    ze STEJNÉHO tenantu (zapisuje se výhradně přes `_get_tenant_stores`
    níže), takže vrácení `store_ids` v listu nemůže odhalit cizí-tenant
    prodejnu.
    """
    users = (
        db.query(User)
        .options(selectinload(User.stores))
        .filter(User.tenant_id == current.tenant_id)
        .order_by(User.created_at)
        .all()
    )
    return [
        UserListOut(
            id=str(u.id), email=u.email, full_name=u.full_name, is_active=u.is_active,
            role=_role_out(u.role), store_ids=[str(s.id) for s in u.stores], created_at=u.created_at,
            mfa_enabled=bool(u.mfa_enabled), forgotten=u.forgotten_at is not None,
        )
        for u in users
    ]


@router.get("/{user_id}", response_model=UserOut)
def get_user(
    user_id: uuid.UUID, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.USER_MANAGE)),
):
    user = db.query(User).filter(User.tenant_id == current.tenant_id, User.id == user_id).first()
    if not user:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Uživatel nenalezen")
    return _user_out(user)


@router.post("", response_model=UserOut, status_code=201)
def create_user(
    payload: UserCreate, request: Request, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.USER_MANAGE)),
):
    """
    B2 — Admin vytváří uživatele VÝHRADNĚ ve svém vlastním tenantu (current.tenant_id,
    nikdy z payloadu — cross-tenant B6 ochrana). Heslo se hashuje existujícím
    `hash_password` (bcrypt) — nikdy plaintext. Duplicitní e-mail v rámci tenantu
    -> 409 (DB unique constraint `uq_users_tenant_id_email`, viz migrace
    b7c1e2f3a4d5), ne 500 (B10).
    """
    role = _get_tenant_role(db, current.tenant_id, payload.role_id)
    stores = _get_tenant_stores(db, current.tenant_id, payload.store_ids)

    user = User(
        tenant_id=current.tenant_id, email=payload.email, hashed_password=hash_password(payload.password),
        full_name=payload.full_name, role_id=role.id, is_active=True,
    )
    user.stores = stores
    db.add(user)
    try:
        db.commit()
    except IntegrityError:
        db.rollback()
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Uživatel s tímto e-mailem už v tenantu existuje")
    db.refresh(user)

    write_audit_log(
        db, tenant_id=current.tenant_id, action=AuditAction.USER_CREATED, user_id=current.user.id,
        user_display_name=current.user.full_name or current.user.email,
        entity_type="User", entity_id=str(user.id), source="MANUAL",
        ip_address=request.client.host if request.client else None,
        new_value={"email": user.email, "role": role.name},
    )
    return _user_out(user)


@router.patch("/{user_id}", response_model=UserOut)
def update_user(
    user_id: uuid.UUID, payload: UserUpdate, request: Request, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.USER_MANAGE)),
):
    """
    B2/B3/B4 — úprava jména/role/aktivního stavu/prodejen. Tenant isolation (B6):
    uživatel se hledá VŽDY se scope na `current.tenant_id`, jinak 404 — admin
    tenantu A tak nemůže upravit ani ID uživatele, které si sám sestaví ručně.

    Last-admin ochrana (B4): pokud by tato změna deaktivovala NEBO odebrala admin
    roli poslednímu aktivnímu adminovi tenantu, request se odmítne (409) předtím,
    než se cokoliv zapíše.
    """
    user = db.query(User).filter(User.tenant_id == current.tenant_id, User.id == user_id).first()
    if not user:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Uživatel nenalezen")

    changes = payload.model_dump(exclude_unset=True)
    would_deactivate = changes.get("is_active") is False and user.is_active
    new_role = None
    would_change_role_away_from_admin = False
    if "role_id" in changes and changes["role_id"] is not None:
        new_role = _get_tenant_role(db, current.tenant_id, changes["role_id"])
        would_change_role_away_from_admin = new_role.id != user.role_id and new_role.name not in ADMIN_ROLE_NAMES

    if (would_deactivate or would_change_role_away_from_admin) and _is_last_active_admin(db, current.tenant_id, user):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Nelze odebrat roli ani deaktivovat posledního aktivního administrátora tenantu",
        )

    old_value: dict = {}
    new_value: dict = {}
    role_changed = False

    if "full_name" in changes and changes["full_name"] is not None:
        old_value["full_name"] = user.full_name
        user.full_name = changes["full_name"]
        new_value["full_name"] = user.full_name

    if new_role is not None:
        old_value["role"] = user.role.name
        user.role_id = new_role.id
        new_value["role"] = new_role.name
        role_changed = True

    if "is_active" in changes and changes["is_active"] is not None:
        old_value["is_active"] = user.is_active
        user.is_active = changes["is_active"]
        # 8A-2B-12B: od kdy je účet neaktivní (lhůta retence účtů); aktivace lhůtu ruší.
        user.deactivated_at = None if user.is_active else datetime.now(timezone.utc)
        new_value["is_active"] = user.is_active

    if "store_ids" in changes and changes["store_ids"] is not None:
        # SEC-PROD-4: změna store scope je security-relevantní -> do auditu (jen id prodejen).
        old_store_ids = sorted(str(st.id) for st in user.stores)
        user.stores = _get_tenant_stores(db, current.tenant_id, changes["store_ids"])
        new_store_ids = sorted(str(st.id) for st in user.stores)
        if old_store_ids != new_store_ids:
            old_value["store_ids"] = old_store_ids
            new_value["store_ids"] = new_store_ids

    # SEC-PROD-3: deaktivace revokuje všechny refresh sessions (a tím i access tokeny s jejich `sid`).
    # Změna role/prodejen sessions NErevokuje: permissions i store scope se čtou z DB při KAŽDÉM
    # requestu (app/core/deps.py), takže změna platí okamžitě i pro existující tokeny.
    if would_deactivate:
        new_value["sessions_revoked"] = session_service.revoke_all_for_user(db, user.id, "user_deactivated")

    db.commit()
    db.refresh(user)

    write_audit_log(
        db, tenant_id=current.tenant_id,
        action=AuditAction.PERMISSION_CHANGED if role_changed else AuditAction.USER_UPDATED,
        user_id=current.user.id, user_display_name=current.user.full_name or current.user.email,
        entity_type="User", entity_id=str(user.id), source="MANUAL",
        ip_address=request.client.host if request.client else None,
        old_value=old_value or None, new_value=new_value or None,
        event_code=security_events.ROLE_CHANGED if role_changed else None,
    )
    # 8A-2B-12A: aktivace / deaktivace účtu je samostatná bezpečnostní událost (změna role jde výše jako ROLE_CHANGED).
    if "is_active" in new_value and old_value.get("is_active") != new_value["is_active"]:
        security_events.emit(
            db, security_events.USER_ACTIVATED if user.is_active else security_events.USER_DEACTIVATED,
            tenant_id=current.tenant_id, user_id=current.user.id, user_display_name=current.user.full_name or current.user.email,
            entity_type="User", entity_id=str(user.id), ip_address=request.client.host if request.client else None,
            details={"sessions_revoked": new_value.get("sessions_revoked", 0)},
        )
    return _user_out(user)


_TEMP_PASSWORD_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz23456789"  # bez 0/O/1/l/I
_TEMP_PASSWORD_LENGTH = 16  # ~92 bitů entropie, 16 bajtů (hluboko pod limitem bcrypt)


def _temporary_password() -> str:
    return "".join(secrets.choice(_TEMP_PASSWORD_ALPHABET) for _ in range(_TEMP_PASSWORD_LENGTH))


@router.post("/{user_id}/reset-password", response_model=PasswordResetOut)
def reset_user_password(
    user_id: uuid.UUID, request: Request, response: Response, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.USER_MANAGE)),
):
    """
    SEC-PROD-3: administrativní reset hesla (bez e-mailové infrastruktury).
    - jen uživatel TOHOTO tenantu (jinak 404), vyžaduje USER_MANAGE,
    - vygeneruje silné dočasné heslo (vrácené jednou v odpovědi, nikde uložené/logované),
      nastaví must_change_password -> uživatel musí po přihlášení heslo změnit,
    - revokuje všechny refresh sessions cílového uživatele,
    - audit PASSWORD_RESET bez hesla/hashe.
    Vlastní heslo se tímto endpointem neresetuje (na to je /api/auth/change-password).
    """
    user = db.query(User).filter(User.tenant_id == current.tenant_id, User.id == user_id).first()
    if not user:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Uživatel nenalezen")
    if user.id == current.user.id:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST,
                            detail="Vlastní heslo změňte přes změnu hesla, ne resetem.")

    temporary = _temporary_password()
    validate_password(temporary)
    user.hashed_password = hash_password(temporary)
    user.must_change_password = True
    user.password_changed_at = datetime.now(timezone.utc)
    revoked = session_service.revoke_all_for_user(db, user.id, "admin_password_reset")
    db.commit()

    write_audit_log(
        db, tenant_id=current.tenant_id, action=AuditAction.PASSWORD_RESET, user_id=current.user.id,
        user_display_name=current.user.full_name or current.user.email,
        entity_type="User", entity_id=str(user.id), source="MANUAL",
        ip_address=request.client.host if request.client else None,
        details={"must_change_password": True, "sessions_revoked": revoked},
    )
    response.headers["Cache-Control"] = "no-store"
    return PasswordResetOut(temporary_password=temporary, must_change_password=True, sessions_revoked=revoked)


@router.post("/{user_id}/mfa/reset")
def reset_user_mfa(
    user_id: uuid.UUID, request: Request, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.USER_MANAGE)),
):
    """
    8A-2B-12A: správce zruší MFA uživatele svého tenantu (ztracený telefon). Zruší tajemství i záložní kódy a
    odhlásí uživatele ze všech zařízení; role s povinným MFA projde při dalším přihlášení zápisem znovu.
    Vlastní MFA takto zrušit nejde (správce by si jím obešel druhý faktor). Cizí tenant = 404.
    """
    user = db.query(User).filter(User.tenant_id == current.tenant_id, User.id == user_id).first()
    if not user:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Uživatel nenalezen")
    if user.id == current.user.id:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Vlastní dvoufázové ověření nelze zrušit resetem.")
    was_enabled = bool(user.mfa_enabled)
    mfa_service.reset(db, user)
    revoked = session_service.revoke_all_for_user(db, user.id, "mfa_reset")
    db.commit()
    security_events.emit(
        db, security_events.MFA_RESET, tenant_id=current.tenant_id, user_id=current.user.id,
        user_display_name=current.user.full_name or current.user.email, entity_type="User", entity_id=str(user.id),
        ip_address=request.client.host if request.client else None,
        details={"was_enabled": was_enabled, "sessions_revoked": revoked},
    )
    return {"detail": "Dvoufázové ověření uživatele bylo zrušeno.", "mfa_enabled": False, "sessions_revoked": revoked}


def _tenant_user_or_404(db: Session, current: CurrentUser, user_id: uuid.UUID) -> User:
    user = db.query(User).filter(User.tenant_id == current.tenant_id, User.id == user_id).first()
    if not user:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Uživatel nenalezen")
    return user


@router.get("/{user_id}/personal-data")
def export_personal_data(
    user_id: uuid.UUID, request: Request, response: Response, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.USER_MANAGE)),
):
    """
    8A-2B-12B (GDPR): export osobních údajů uživatele pro žádost subjektu údajů — profil, role, prodejny, relace,
    nastavení notifikací, souhrn jeho akcí v auditu a bezpečnostní události o něm. JSON, bez hesla, tajemství MFA
    a tokenů. Jen správce uživatelů téhož tenantu (cizí tenant 404); každý export je bezpečnostní událost.
    """
    user = _tenant_user_or_404(db, current, user_id)
    data = privacy_service.export_user(db, user)
    security_events.emit(
        db, security_events.PERSONAL_DATA_EXPORTED, tenant_id=current.tenant_id, user_id=current.user.id,
        user_display_name=current.user.full_name or current.user.email, entity_type="User", entity_id=str(user.id),
        ip_address=request.client.host if request.client else None,
        details={"security_events": len(data["security_events"]), "sessions": len(data["sessions"])},
    )
    response.headers["Cache-Control"] = "no-store"
    response.headers["Content-Disposition"] = f"attachment; filename=osobni-udaje-{user.id}.json"
    return data


class ForgetRequest(BaseModel):
    confirm_email: str = Field(max_length=255)


@router.post("/{user_id}/forget")
def forget_user(
    user_id: uuid.UUID, payload: ForgetRequest, request: Request, db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.USER_MANAGE)),
):
    """
    8A-2B-12B (GDPR): „zapomenout uživatele“ — NEVRATNÁ pseudonymizace (viz privacy_service.forget_user). Vyžaduje
    potvrzení přesným e-mailem účtu. Nejde sám na sebe ani na posledního aktivního správce tenantu; cizí tenant 404.
    Bezpečnostní událost USER_FORGOTTEN nenese původní jméno ani e-mail.
    """
    user = _tenant_user_or_404(db, current, user_id)
    if user.id == current.user.id:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Vlastní účet nelze zapomenout.")
    if payload.confirm_email.strip().lower() != (user.email or "").strip().lower():
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Potvrzovací e-mail nesouhlasí s účtem.")
    try:
        outcome = privacy_service.forget_user(db, user)
    except privacy_service.PrivacyError as error:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=error.message) from None
    security_events.emit(
        db, security_events.USER_FORGOTTEN, tenant_id=current.tenant_id, user_id=current.user.id,
        user_display_name=current.user.full_name or current.user.email, entity_type="User", entity_id=str(user.id),
        ip_address=request.client.host if request.client else None,
        details={"reason": "admin_request", **{key: value for key, value in outcome.items() if key != "pseudonym"}},
    )
    db.refresh(user)
    return {"detail": "Uživatel byl zapomenut.", "user": _user_out(user), **outcome}


roles_router = APIRouter(prefix="/api/roles", tags=["roles"])


@roles_router.get("", response_model=list[RoleOut])
def list_roles(
    db: Session = Depends(get_db),
    current: CurrentUser = Depends(require_permission(PermissionCode.USER_MANAGE)),
):
    """
    B3 — role jsou v tomto projektu FIXNÍ (seedované per tenant, viz app/seed.py),
    ne tenantem editovatelné custom role (rozhodnutí zdůvodněné v
    claude/rbac-and-user-management-esl.md) — tento endpoint je tedy jen READ
    seznam pro dropdown při přiřazování role uživateli, žádný POST/PATCH/DELETE
    nad rolemi neexistuje.
    """
    roles = db.query(Role).filter(Role.tenant_id == current.tenant_id).order_by(Role.name).all()
    return [_role_out(r) for r in roles]
