"""
8A-2B-12A: BEZPEČNOSTNÍ UDÁLOSTI — jeden zápis, dva výstupy.

1. Řádek `audit_logs` s `category = 'SECURITY'` a `event_code` (UI: filtr kategorie v auditu; časová osa incidentu).
   Vlastní tabulka by znamenala druhý zdroj pravdy „kdo co kdy udělal“, druhé UI a druhou retenci; audit už má
   tenant izolaci, append-only ochranu, stránkování i oprávnění (ADR 8A-2B-12A/2).
2. Řádek strukturovaného logu (JSON lines, logger `security.event`) — předání do SIEM zákazníka. Formát je popsaný
   v DEVELOPMENT/SECURITY.md a je stabilní: pole se jen přidávají.

NIKDY se nezapisuje heslo, token, kód MFA, záložní kód ani tajemství: `details` projdou `sanitize` (klíče podle
jména) a logovací vrstva navíc redaguje hodnoty (app/core/logging_config.py). E-mail u neúspěšného přihlášení jde do
logu jen jako otisk.
"""
import logging
import re
import uuid

from sqlalchemy.orm import Session

from app.core.logging_config import redact
from app.models.audit import CATEGORY_SECURITY, SECURITY_ACTIONS, AuditAction, AuditLog

logger = logging.getLogger("security.event")
SCHEMA_VERSION = 1

# Kódy událostí (event_code). Starší akce auditu (LOGIN, LOGIN_FAILED, …) nesou jako kód jméno akce.
ACCOUNT_LOCKED = "ACCOUNT_LOCKED"
MFA_ENROLLED = "MFA_ENROLLED"
MFA_FAILED = "MFA_FAILED"
MFA_RESET = "MFA_RESET"
MFA_DISABLED = "MFA_DISABLED"
MFA_BACKUP_CODE_USED = "MFA_BACKUP_CODE_USED"
MFA_BACKUP_CODES_REGENERATED = "MFA_BACKUP_CODES_REGENERATED"
ROLE_CHANGED = "ROLE_CHANGED"
USER_ACTIVATED = "USER_ACTIVATED"
USER_DEACTIVATED = "USER_DEACTIVATED"
CREDENTIAL_REF_CHANGED = "CREDENTIAL_REF_CHANGED"
CREDENTIAL_ACCESSED = "CREDENTIAL_ACCESSED"
VIEW_AS = "VIEW_AS"
PRICE_EVIDENCE_EXPORTED = "PRICE_EVIDENCE_EXPORTED"
REPEATED_FORBIDDEN = "REPEATED_FORBIDDEN"
USER_FORGOTTEN = "USER_FORGOTTEN"                    # 8A-2B-12B: pseudonymizace účtu (GDPR)
PERSONAL_DATA_EXPORTED = "PERSONAL_DATA_EXPORTED"    # 8A-2B-12B: export osobních údajů uživatele

# Klíč, který NIKDY nesmí do události: cokoli se jménem tajemství kdekoli v názvu, nebo přesně `code` / `mfa_code` /
# `backup_code(s)` (počitadla typu `backup_codes_left` zůstávají).
_FORBIDDEN_KEY = re.compile(
    r"password|passwd|secret|token|totp|authorization|cookie|api[_-]?key|^(?:mfa[_-]?)?code$|^otp$|^backup[_-]?codes?$",
    re.IGNORECASE)


def sanitize(details: dict | None) -> dict | None:
    """Odstraní z `details` vše, co by mohlo nést tajemství (podle jména klíče, rekurzivně)."""
    if not details:
        return details
    clean = {}
    for key, value in details.items():
        if _FORBIDDEN_KEY.search(str(key)):
            continue
        clean[key] = sanitize(value) if isinstance(value, dict) else value
    return clean


def is_security(action: AuditAction, category: str | None) -> bool:
    return category == CATEGORY_SECURITY or (category is None and action.value in SECURITY_ACTIONS)


def log_entry(entry: AuditLog) -> None:
    """Řádek pro SIEM z uloženého záznamu auditu (volá jen audit_service.write_audit_log)."""
    logger.log(logging.INFO if entry.success else logging.WARNING, entry.event_code or entry.action.value, extra={
        "schema": SCHEMA_VERSION, "category": CATEGORY_SECURITY, "event": entry.event_code or entry.action.value,
        "outcome": "success" if entry.success else "failure", "event_id": str(entry.id), "occurred_at": entry.timestamp.isoformat(),
        "tenant_id": str(entry.tenant_id), "actor_user_id": str(entry.user_id) if entry.user_id else None,
        "target_type": entry.entity_type, "target_id": entry.entity_id, "source_ip": entry.ip_address,
        "event_request_id": entry.request_id, "origin": entry.source, "details": redact(sanitize(entry.details) or {}),
    })


def emit(
    db: Session, code: str, *, tenant_id: uuid.UUID, user_id: uuid.UUID | None = None, user_display_name: str | None = None,
    entity_type: str | None = None, entity_id: str | None = None, store_id: uuid.UUID | None = None, success: bool = True,
    ip_address: str | None = None, request_id: str | None = None, details: dict | None = None, commit: bool = True,
) -> AuditLog:
    """Zapíše bezpečnostní událost `code` (audit + log pro SIEM)."""
    from app.services.audit_service import write_audit_log

    return write_audit_log(
        db, tenant_id=tenant_id, action=AuditAction.SECURITY_EVENT, user_id=user_id, user_display_name=user_display_name,
        entity_type=entity_type, entity_id=entity_id, store_id=store_id, source="SECURITY", ip_address=ip_address,
        request_id=request_id, success=success, details=details, commit=commit, category=CATEGORY_SECURITY, event_code=code,
    )
