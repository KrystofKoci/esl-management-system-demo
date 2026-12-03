"""
8A-2B-12A: MFA — TOTP (RFC 6238, SHA-1, 30 s, 6 číslic; pyotp) a jednorázové záložní kódy.

* POVINNÉ pro TENANT_ADMIN a SUPER_ADMIN (`MFA_REQUIRED_FOR_ADMINS`, výchozí true), volitelné pro ostatní role.
  Správce bez MFA se nepřihlásí, dokud neprojde zápisem (první přihlášení po nasazení).
* Tajemství je uložené šifrovaně (secret_box, kontext `mfa:<user_id>`; bez šifrovacího klíče — jen vývoj — čitelně)
  a po dokončení zápisu ho API už nikdy nevrátí.
* Kód jednoho časového kroku jde použít JEN JEDNOU (`users.mfa_last_step`, atomický UPDATE) — odposlechnutý kód
  nejde přehrát. Tolerance hodin ±1 krok.
* Záložní kódy: `MFA_BACKUP_CODE_COUNT` kódů po 50 bitech, v DB jen SHA-256 hash; zobrazí se jednou, každý platí jednou.
* Špatné kódy: nejvýš `MFA_MAX_ATTEMPTS` na uživatele za okno (Redis), pak 429.
Bezpečnostní události (zápis, selhání, záložní kód, reset) zapisuje volající přes security_events.
"""
import base64
import hashlib
import hmac
import io
import secrets
import time
import uuid
from datetime import datetime, timedelta, timezone

import pyotp
import qrcode
import jwt
from sqlalchemy import delete, func, select, update
from sqlalchemy.orm import Session

from app.core import rate_limit as rl
from app.core import secret_box
from app.core.config import settings
from app.core.security import decode_token
from app.models.auth import MfaBackupCode, User

ADMIN_ROLES = frozenset({"TENANT_ADMIN", "SUPER_ADMIN"})
STEP_SECONDS = 30
_BACKUP_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"          # bez 0/O/1/I


class MfaError(Exception):
    """`code`: invalid | rate_limited | not_enrolled | no_pending | already_enabled. Zpráva nikdy nenese kód ani tajemství."""

    def __init__(self, code: str, retry_after: int = 0):
        super().__init__(code)
        self.code, self.retry_after = code, retry_after


def required_for(user: User) -> bool:
    return bool(settings.MFA_REQUIRED_FOR_ADMINS and user.role is not None and user.role.name in ADMIN_ROLES)


def _protect(secret: str, user: User) -> str:
    return secret_box.encrypt(secret, f"mfa:{user.id}") if secret_box.is_configured() else secret


def _reveal(value: str, user: User) -> str:
    return secret_box.reveal(value, f"mfa:{user.id}")


# --- mezikrok přihlášení: heslo je ověřené, čeká se na druhý faktor ------------------------------------------

def create_mfa_token(user: User, purpose: str) -> str:
    payload = {"sub": str(user.id), "tenant_id": str(user.tenant_id), "type": "mfa", "purpose": purpose,
               "exp": datetime.now(timezone.utc) + timedelta(minutes=settings.MFA_TOKEN_EXPIRE_MINUTES)}
    return jwt.encode(payload, settings.JWT_SECRET_KEY, algorithm=settings.JWT_ALGORITHM)


def user_for_mfa_token(db: Session, token: str, purpose: str) -> User | None:
    """Uživatel, pro kterého byl mezikrok vydán — jen platný token správného účelu a aktivní uživatel téhož tenantu."""
    payload = decode_token(token or "")
    if not payload or payload.get("type") != "mfa" or payload.get("purpose") != purpose:
        return None
    try:
        user = db.get(User, uuid.UUID(str(payload.get("sub"))))
    except ValueError:
        return None
    if user is None or not user.is_active or str(user.tenant_id) != payload.get("tenant_id"):
        return None
    return user


# --- zápis ---------------------------------------------------------------------------------------------------

def start_enrollment(db: Session, user: User) -> dict:
    """Vygeneruje NOVÉ tajemství (rozpracovaný zápis) a vrátí ho pro aplikaci v telefonu. Platí až po potvrzení kódem."""
    if user.mfa_enabled:
        raise MfaError("already_enabled")
    secret = pyotp.random_base32(32)
    user.mfa_pending_secret = _protect(secret, user)
    db.commit()
    uri = pyotp.TOTP(secret).provisioning_uri(name=user.email, issuer_name=settings.MFA_ISSUER)
    image = io.BytesIO()
    qrcode.make(uri, box_size=6, border=2).save(image, format="PNG")
    return {"secret": secret, "otpauth_uri": uri, "qr_png_base64": base64.b64encode(image.getvalue()).decode("ascii")}


def confirm_enrollment(db: Session, user: User, code: str) -> list[str]:
    """Potvrdí zápis kódem z aplikace, zapne MFA a vrátí záložní kódy (jediné místo, kde jsou čitelné)."""
    if user.mfa_enabled:
        raise MfaError("already_enabled")
    if not user.mfa_pending_secret:
        raise MfaError("no_pending")
    _guard_attempts(user)
    step = _matching_step(_reveal(user.mfa_pending_secret, user), code, after=None)
    if step is None:
        _count_failure(user)
        raise MfaError("invalid")
    user.mfa_secret, user.mfa_pending_secret = user.mfa_pending_secret, None
    user.mfa_enabled, user.mfa_enrolled_at, user.mfa_last_step = True, datetime.now(timezone.utc), step
    codes = _new_backup_codes(db, user)
    db.commit()
    rl.reset(_attempt_key(user))
    return codes


# --- ověření -------------------------------------------------------------------------------------------------

def verify(db: Session, user: User, code: str) -> str:
    """Ověří druhý faktor. Vrací "totp" nebo "backup"; jinak `MfaError`. Úspěšný kód už podruhé neprojde."""
    if not user.mfa_enabled or not user.mfa_secret:
        raise MfaError("not_enrolled")
    _guard_attempts(user)
    text = "".join(str(code or "").split())
    if text.isdigit() and len(text) == 6:
        step = _matching_step(_reveal(user.mfa_secret, user), text, after=user.mfa_last_step)
        if step is not None:
            claimed = db.execute(update(User).where(User.id == user.id, (User.mfa_last_step.is_(None)) | (User.mfa_last_step < step))
                                 .values(mfa_last_step=step)).rowcount
            db.commit()
            if claimed == 1:
                rl.reset(_attempt_key(user))
                return "totp"
    elif text:
        used = db.execute(update(MfaBackupCode).where(
            MfaBackupCode.user_id == user.id, MfaBackupCode.code_hash == _hash_backup(user, text), MfaBackupCode.used_at.is_(None),
        ).values(used_at=datetime.now(timezone.utc))).rowcount
        db.commit()
        if used == 1:
            rl.reset(_attempt_key(user))
            return "backup"
    _count_failure(user)
    raise MfaError("invalid")


def backup_codes_left(db: Session, user: User) -> int:
    return db.execute(select(func.count()).select_from(MfaBackupCode).where(
        MfaBackupCode.user_id == user.id, MfaBackupCode.used_at.is_(None))).scalar() or 0


def regenerate_backup_codes(db: Session, user: User) -> list[str]:
    codes = _new_backup_codes(db, user)
    db.commit()
    return codes


def reset(db: Session, user: User) -> None:
    """Zruší MFA uživatele (ztracený telefon; provádí správce). Povinný uživatel projde při dalším přihlášení zápisem znovu."""
    user.mfa_enabled, user.mfa_secret, user.mfa_pending_secret = False, None, None
    user.mfa_enrolled_at, user.mfa_last_step = None, None
    db.execute(delete(MfaBackupCode).where(MfaBackupCode.user_id == user.id))
    db.commit()
    rl.reset(_attempt_key(user))


def enable_with_secret(db: Session, user: User, secret: str) -> None:
    """Zapne MFA se ZNÁMÝM tajemstvím — jen seed testovacích uživatelů (E2E), nikdy z API."""
    user.mfa_secret, user.mfa_pending_secret = _protect(secret, user), None
    user.mfa_enabled, user.mfa_enrolled_at, user.mfa_last_step = True, datetime.now(timezone.utc), None


# --- vnitřní -------------------------------------------------------------------------------------------------

def _attempt_key(user: User) -> str:
    return f"rl:mfa:user:{user.id}"


def _guard_attempts(user: User) -> None:
    try:
        state = rl.peek(_attempt_key(user), settings.MFA_MAX_ATTEMPTS)
    except rl.RateLimiterUnavailable:
        raise MfaError("rate_limited", 60) from None
    if not state.allowed:
        raise MfaError("rate_limited", state.retry_after)


def _count_failure(user: User) -> None:
    try:
        rl.hit(_attempt_key(user), settings.MFA_MAX_ATTEMPTS, settings.MFA_ATTEMPT_WINDOW_SECONDS)
    except rl.RateLimiterUnavailable:
        pass


def _matching_step(secret: str, code: str, *, after: int | None) -> int | None:
    """Časový krok (±1), jehož kód souhlasí a je NOVĚJŠÍ než poslední přijatý. Porovnání v konstantním čase."""
    text = "".join(str(code or "").split())
    if not (text.isdigit() and len(text) == 6):
        return None
    totp, current = pyotp.TOTP(secret), int(time.time()) // STEP_SECONDS
    for step in (current - 1, current, current + 1):
        if (after is None or step > after) and hmac.compare_digest(totp.at(step * STEP_SECONDS), text):
            return step
    return None


def _hash_backup(user: User, code: str) -> str:
    normalized = code.replace("-", "").upper()
    return hashlib.sha256(f"{user.id}:{normalized}".encode("utf-8")).hexdigest()


def _new_backup_codes(db: Session, user: User) -> list[str]:
    db.execute(delete(MfaBackupCode).where(MfaBackupCode.user_id == user.id))
    codes = []
    for _ in range(settings.MFA_BACKUP_CODE_COUNT):
        raw = "".join(secrets.choice(_BACKUP_ALPHABET) for _ in range(10))
        codes.append(f"{raw[:5]}-{raw[5:]}")
        db.add(MfaBackupCode(id=uuid.uuid4(), tenant_id=user.tenant_id, user_id=user.id, code_hash=_hash_backup(user, raw)))
    return codes


def reencrypt_secrets(db: Session, *, apply: bool = False) -> dict:
    """
    8A-2B-12B (rotace šifrovacího klíče): tajemství MFA uložená čitelně (vzniklá bez klíče) nebo zašifrovaná STARÝM
    klíčem přešifruje aktivním klíčem. `apply=False` jen počítá. Tajemství se nikdy nevypisují; záložní kódy jsou hash
    a rotace se jich netýká. Postup rotace: DEVELOPMENT/RUNBOOK.md §4.2.
    """
    report = {"users_with_secret": 0, "plaintext": 0, "old_key": 0, "updated": 0, "failed": 0}
    if not secret_box.is_configured():
        raise secret_box.SecretBoxError("not_configured")
    users = db.execute(select(User).where((User.mfa_secret.is_not(None)) | (User.mfa_pending_secret.is_not(None)))).scalars().all()
    for user in users:
        report["users_with_secret"] += 1
        for column in ("mfa_secret", "mfa_pending_secret"):
            value = getattr(user, column)
            if not value:
                continue
            plaintext, old = not secret_box.is_encrypted(value), secret_box.needs_reencryption(value)
            report["plaintext"] += int(plaintext)
            report["old_key"] += int(old)
            if not (plaintext or old) or not apply:
                continue
            try:
                setattr(user, column, _protect(_reveal(value, user), user))
                report["updated"] += 1
            except secret_box.SecretBoxError:
                report["failed"] += 1
    if apply:
        db.commit()
    else:
        db.rollback()
    return report
