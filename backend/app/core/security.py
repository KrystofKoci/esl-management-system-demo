from datetime import datetime, timedelta, timezone

import jwt
from passlib.context import CryptContext

from app.core.config import settings

pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")


def hash_password(password: str) -> str:
    return pwd_context.hash(password)


def verify_password(plain: str, hashed: str) -> bool:
    return pwd_context.verify(plain, hashed)


_DUMMY_HASH: str | None = None


def dummy_verify_password(plain: str) -> None:
    """SEC-PROD-2: stejná bcrypt práce i pro neexistující tenant/uživatele (bez timing oracle)."""
    global _DUMMY_HASH
    if _DUMMY_HASH is None:
        _DUMMY_HASH = pwd_context.hash("timing-equalization-only")
    pwd_context.verify(plain, _DUMMY_HASH)


def create_access_token(subject: str, tenant_id: str, extra_claims: dict | None = None) -> str:
    expire = datetime.now(timezone.utc) + timedelta(minutes=settings.ACCESS_TOKEN_EXPIRE_MINUTES)
    payload = {"sub": subject, "tenant_id": tenant_id, "exp": expire, "type": "access"}
    if extra_claims:
        payload.update(extra_claims)
    return jwt.encode(payload, settings.JWT_SECRET_KEY, algorithm=settings.JWT_ALGORITHM)


def create_refresh_token(subject: str, tenant_id: str, *, sid: str | None = None, jti: str | None = None) -> str:
    """SEC-PROD-3: `sid` = RefreshSession (family), `jti` = jednorázový identifikátor tohoto tokenu.
    Token bez sid/jti (legacy, před SEC-PROD-3) refresh odmítne (app/services/session_service.py)."""
    expire = datetime.now(timezone.utc) + timedelta(days=settings.REFRESH_TOKEN_EXPIRE_DAYS)
    payload = {"sub": subject, "tenant_id": tenant_id, "exp": expire, "type": "refresh"}
    if sid is not None:
        payload["sid"] = sid
    if jti is not None:
        payload["jti"] = jti
    return jwt.encode(payload, settings.JWT_SECRET_KEY, algorithm=settings.JWT_ALGORITHM)


def decode_token(token: str) -> dict | None:
    # 8A-2B-12B (PyJWT): algoritmus je VŽDY výslovně omezený na nastavený (HS256) — token s jiným `alg` (včetně
    # `none`) neprojde. Jakákoli chyba ověření (podpis, expirace, tvar) = None, bez rozlišení navenek.
    try:
        return jwt.decode(token, settings.JWT_SECRET_KEY, algorithms=[settings.JWT_ALGORITHM])
    except jwt.PyJWTError:
        return None
