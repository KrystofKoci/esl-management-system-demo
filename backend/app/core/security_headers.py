"""
8A-2B-12A: bezpečnostní hlavičky odpovědí API a hlídání opakovaných 403 (volá middleware v app/main.py).

API vrací JSON (a pár binárních náhledů), nikdy HTML aplikace — proto nejpřísnější CSP `default-src 'none'`.
Frontend má vlastní CSP s nonce (frontend/src/middleware.ts). HSTS nastavuje jen produkční reverse proxy (Caddy):
v DEV se HTTPS nevynucuje.
* `Cache-Control: no-store` dostane každá odpověď /api/*, která si cache neřídí sama (náhledy cenovek s ETag ano).
* Dokumentace API (/docs, /redoc — jen mimo produkci) potřebuje skripty z CDN, takže CSP nedostává.
* Opakované 403 jednoho přihlášeného účtu (`FORBIDDEN_ALERT_THRESHOLD` za `FORBIDDEN_ALERT_WINDOW_SECONDS`) =
  bezpečnostní událost REPEATED_FORBIDDEN, jednou za okno. Počítadlo je v Redisu; jeho výpadek request neovlivní.
"""
import logging
import uuid

from app.core import rate_limit as rl
from app.core.config import settings

logger = logging.getLogger("app.security")
API_CSP = "default-src 'none'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'"
PERMISSIONS_POLICY = ("accelerometer=(), camera=(), geolocation=(), gyroscope=(), magnetometer=(), microphone=(), "
                      "payment=(), usb=(), browsing-topics=()")
_DOCS_PATHS = ("/docs", "/redoc", "/openapi.json")


def apply(request, response) -> None:
    headers, path = response.headers, request.url.path
    headers.setdefault("X-Content-Type-Options", "nosniff")
    headers.setdefault("Referrer-Policy", "strict-origin-when-cross-origin")
    headers.setdefault("Permissions-Policy", PERMISSIONS_POLICY)
    headers.setdefault("X-Frame-Options", "DENY")
    headers.setdefault("Cross-Origin-Resource-Policy", "same-site")
    if not path.startswith(_DOCS_PATHS):
        headers.setdefault("Content-Security-Policy", API_CSP)
    if path.startswith("/api/") and "cache-control" not in headers:
        headers["Cache-Control"] = "no-store"


def note_forbidden(request) -> None:
    """Započítá 403 přihlášeného uživatele; při dosažení prahu zapíše REPEATED_FORBIDDEN (jednou za okno)."""
    user_id, tenant_id = getattr(request.state, "user_id", None), getattr(request.state, "tenant_id", None)
    if not user_id or not tenant_id:
        return
    try:
        seen = rl.hit(f"rl:forbidden:user:{user_id}", settings.FORBIDDEN_ALERT_THRESHOLD, settings.FORBIDDEN_ALERT_WINDOW_SECONDS)
    except rl.RateLimiterUnavailable:
        return
    if seen.count != settings.FORBIDDEN_ALERT_THRESHOLD:
        return
    from app.db.session import SessionLocal
    from app.services import security_events

    db = SessionLocal()
    try:
        security_events.emit(
            db, security_events.REPEATED_FORBIDDEN, tenant_id=uuid.UUID(tenant_id), user_id=uuid.UUID(user_id), entity_type="User",
            entity_id=user_id, success=False, ip_address=request.client.host if request.client else None,
            request_id=getattr(request.state, "request_id", None),
            details={"count": seen.count, "window_seconds": settings.FORBIDDEN_ALERT_WINDOW_SECONDS, "last_path": request.url.path[:200],
                     "last_method": request.method},
        )
    except Exception:  # noqa: BLE001 — hlídání nesmí rozbít odpověď
        logger.exception("repeated_forbidden_event_failed")
    finally:
        db.close()
