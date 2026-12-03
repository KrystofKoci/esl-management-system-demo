"""
SEC-PROD-3: server-side refresh sessions (token families).

- Login vytvoří novou session (family). Refresh JWT nese `sid` (id session) a náhodné `jti`;
  access JWT nese `sid`. V DB je jen SHA-256(jti) AKTUÁLNĚ platného refresh tokenu.
- Refresh = rotace: řádek session se zamkne (SELECT ... FOR UPDATE), ověří se hash jti,
  uloží se hash nového jti. Starý token tím okamžitě přestává platit.
- Reuse detection: platně podepsaný refresh token téže session, jehož jti už NENÍ aktuální
  (= byl rotován), znamená možné odcizení -> celá session (family) se revokuje; tím přestane
  platit i nejnovější refresh token a všechny access tokeny s tímto `sid`.
- Souběh: dva paralelní refreshe stejného tokenu serializuje řádkový zámek; druhý uvidí
  změněný hash -> reuse -> nikdy nevzniknou dvě platné větve. Frontend proto refreshuje
  přes jeden sdílený request (a cross-tab Web Lock), aby legitimní klient reuse nevyvolal.
- Expirace je klouzavá: každá rotace posune `expires_at` o REFRESH_TOKEN_EXPIRE_DAYS.
"""
from __future__ import annotations

import hashlib
import secrets
import uuid
from datetime import datetime, timedelta, timezone

from sqlalchemy import delete, or_, select, update
from sqlalchemy.orm import Session

from app.core.config import settings
from app.core.security import create_access_token, create_refresh_token
from app.models.auth import RefreshSession, User


class RefreshRejected(Exception):
    """Refresh odmítnut. `reason` je interní (log/audit), klient vždy dostane generickou 401."""

    def __init__(self, reason: str, session: RefreshSession | None = None):
        super().__init__(reason)
        self.reason = reason
        self.session = session


def jti_hash(jti: str) -> str:
    return hashlib.sha256(jti.encode("utf-8")).hexdigest()


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _expiry(now: datetime) -> datetime:
    return now + timedelta(days=settings.REFRESH_TOKEN_EXPIRE_DAYS)


def _tokens(user: User, session: RefreshSession, jti: str) -> tuple[str, str]:
    access = create_access_token(str(user.id), str(user.tenant_id), {"sid": str(session.id)})
    refresh = create_refresh_token(str(user.id), str(user.tenant_id), sid=str(session.id), jti=jti)
    return access, refresh


def start_session(db: Session, user: User, *, ip: str | None = None) -> tuple[str, str, RefreshSession]:
    """Nová family pro úspěšný login. Commituje. Vrací (access, refresh, session)."""
    now = _now()
    jti = secrets.token_urlsafe(32)
    session = RefreshSession(
        id=uuid.uuid4(), tenant_id=user.tenant_id, user_id=user.id, current_jti_hash=jti_hash(jti),
        rotation_count=0, created_at=now, expires_at=_expiry(now), last_used_at=now, created_ip=ip,
    )
    db.add(session)
    db.commit()
    access, refresh = _tokens(user, session, jti)
    return access, refresh, session


def _parse_uuid(value) -> uuid.UUID | None:
    try:
        return uuid.UUID(str(value)) if value else None
    except ValueError:
        return None


def revoke_session(db: Session, session: RefreshSession, reason: str, *, now: datetime | None = None) -> bool:
    """Revokuje jednu session (idempotentně). Necommituje. True = byla aktivní."""
    if session.revoked_at is not None:
        return False
    session.revoked_at = now or _now()
    session.revocation_reason = reason
    return True


def revoke_all_for_user(db: Session, user_id: uuid.UUID, reason: str) -> int:
    """Logout-all / bezpečnostní invalidace. Necommituje. Vrací počet revokovaných sessions."""
    result = db.execute(
        update(RefreshSession)
        .where(RefreshSession.user_id == user_id, RefreshSession.revoked_at.is_(None))
        .values(revoked_at=_now(), revocation_reason=reason)
    )
    return int(result.rowcount or 0)


def rotate(db: Session, payload: dict) -> tuple[User, str, str, RefreshSession]:
    """
    Ověří refresh token vůči session a rotuje ho. Při chybě RefreshRejected (reuse již
    revokoval a COMMITNUL family). Úspěch commituje nový hash.
    """
    sid = _parse_uuid(payload.get("sid"))
    jti = payload.get("jti")
    if sid is None or not isinstance(jti, str) or not jti:
        raise RefreshRejected("legacy_or_malformed_token")

    session = db.query(RefreshSession).filter(RefreshSession.id == sid).with_for_update().first()
    if session is None:
        db.rollback()
        raise RefreshRejected("unknown_session")
    if str(session.user_id) != str(payload.get("sub")) or str(session.tenant_id) != str(payload.get("tenant_id")):
        db.rollback()
        raise RefreshRejected("session_subject_mismatch")
    if session.revoked_at is not None:
        db.rollback()
        raise RefreshRejected("session_revoked", session)
    now = _now()
    if session.expires_at <= now:
        revoke_session(db, session, "expired", now=now)
        db.commit()
        raise RefreshRejected("session_expired", session)
    if not secrets.compare_digest(session.current_jti_hash, jti_hash(jti)):
        revoke_session(db, session, "reuse_detected", now=now)
        db.commit()
        raise RefreshRejected("reuse_detected", session)

    user = db.get(User, session.user_id)
    if user is None or not user.is_active or user.tenant_id != session.tenant_id:
        revoke_session(db, session, "user_inactive", now=now)
        db.commit()
        raise RefreshRejected("user_inactive", session)

    new_jti = secrets.token_urlsafe(32)
    session.current_jti_hash = jti_hash(new_jti)
    session.rotation_count += 1
    session.last_used_at = now
    session.expires_at = _expiry(now)
    db.commit()
    access, refresh = _tokens(user, session, new_jti)
    return user, access, refresh, session


def find_session_for_logout(db: Session, payload: dict) -> RefreshSession | None:
    """Session k odhlášení podle platně podepsaného refresh tokenu (sid + subjekt musí sedět)."""
    sid = _parse_uuid(payload.get("sid"))
    if sid is None:
        return None
    session = db.query(RefreshSession).filter(RefreshSession.id == sid).with_for_update().first()
    if session is None or str(session.user_id) != str(payload.get("sub")) \
            or str(session.tenant_id) != str(payload.get("tenant_id")):
        return None
    return session


def access_session_active(db: Session, sid, user: User) -> bool:
    """Access token s `sid` platí jen dokud jeho session není revokovaná (logout, reuse, reset...)."""
    parsed = _parse_uuid(sid)
    if parsed is None:
        return False
    session = db.get(RefreshSession, parsed)
    return (
        session is not None and session.revoked_at is None
        and session.user_id == user.id and session.tenant_id == user.tenant_id
    )


def cleanup_sessions(db: Session, *, retention_days: int | None = None, batch_size: int = 1000,
                     max_batches: int = 50, now: datetime | None = None) -> dict:
    """
    SEC-PROD-4: smaže sessions revokované NEBO expirované před více než `retention_days`
    (forenzní stopa po revokaci/expiraci zůstává po retenci). Aktivní platné sessions nikdy.
    Dávkově (batch_size x max_batches na běh) — idempotentní, bezpečné pro periodický Beat.
    """
    days = settings.REFRESH_SESSION_RETENTION_DAYS if retention_days is None else retention_days
    cutoff = (now or _now()) - timedelta(days=days)
    deleted = batches = 0
    while batches < max_batches:
        ids = [row[0] for row in db.execute(
            select(RefreshSession.id)
            .where(or_(RefreshSession.revoked_at < cutoff, RefreshSession.expires_at < cutoff))
            .limit(batch_size)
        )]
        if not ids:
            break
        result = db.execute(delete(RefreshSession).where(RefreshSession.id.in_(ids)))
        db.commit()
        deleted += int(result.rowcount or 0)
        batches += 1
    more = batches >= max_batches
    return {"deleted": deleted, "batches": batches, "more_pending": more, "retention_days": days}
