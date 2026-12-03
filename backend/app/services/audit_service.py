import base64
import binascii
import uuid
from datetime import datetime, timezone

from sqlalchemy.orm import Session

from app.models.audit import CATEGORY_AUDIT, CATEGORY_SECURITY, AuditLog, AuditAction
from app.services import security_events

# USER ATTRIBUTION (viz claude/user-attribution-esl.md) — explicitní marker
# pro AuditLog zápisy, o kterých volající SPOLEHLIVĚ ví, že je provedl SYSTEM
# (ne člověk), zapsaný do už existujícího JSONB sloupce `details` (ŽÁDNÁ nová
# DB kolona/migrace). Bez tohoto markeru by `user_id is None` muselo znamenat
# SYSTEM automaticky — což je špatně: `user_id is None` může stejně tak
# znamenat STARŠÍ AuditLog záznam, který actor attribution nikdy neukládal
# (žádný uživatel se nikdy nezaznamenal, ale akci přesto mohl provést
# člověk). Timeline (`timeline_service.py`) tyto dva případy MUSÍ rozlišit:
# s markerem -> SYSTEM, bez markeru a bez jinak jednoznačného `source` ->
# UNKNOWN, nikdy ne tiše "SYSTEM" jen proto, že user_id chybí.
SYSTEM_ACTOR_DETAILS_KEY = "actor_type"
SYSTEM_ACTOR_MARKER = "SYSTEM"


# PERF-2D: keyset (cursor) stránkování audit historie. Pořadí je VŽDY (timestamp DESC, id DESC) —
# id je unikátní tiebreak, takže pořadí je deterministické i při shodném timestampu. Cursor je jen
# neprůhledná POZICE (timestamp + id posledního vráceného řádku), ne oprávnění: tenant/store scope
# i všechny filtry se na serveru aplikují na každý request znovu, takže podvržený cursor nemůže
# vrátit řádek, který by uživatel bez cursoru neviděl.
class InvalidAuditCursor(ValueError):
    pass


def encode_audit_cursor(timestamp: datetime, row_id: uuid.UUID) -> str:
    raw = f"{timestamp.isoformat()}|{row_id}".encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def decode_audit_cursor(cursor: str) -> tuple[datetime, uuid.UUID]:
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        ts_text, id_text = base64.urlsafe_b64decode(padded.encode()).decode().split("|", 1)
        timestamp = datetime.fromisoformat(ts_text)
        row_id = uuid.UUID(id_text)
    except (ValueError, binascii.Error, UnicodeDecodeError) as exc:
        raise InvalidAuditCursor("Neplatný cursor") from exc
    if timestamp.tzinfo is None:
        raise InvalidAuditCursor("Neplatný cursor")
    return timestamp, row_id


# PERF-2D: keyset (cursor) stránkování audit historie. Pořadí je VŽDY (timestamp DESC, id DESC) —
# id je unikátní tiebreak, takže pořadí je deterministické i při shodném timestampu. Cursor je jen
# neprůhledná POZICE (timestamp + id posledního vráceného řádku), ne oprávnění: tenant/store scope
# i všechny filtry se na serveru aplikují na každý request znovu, takže podvržený cursor nemůže
# vrátit řádek, který by uživatel bez cursoru neviděl.
class InvalidAuditCursor(ValueError):
    pass


def encode_audit_cursor(timestamp: datetime, row_id: uuid.UUID) -> str:
    raw = f"{timestamp.isoformat()}|{row_id}".encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def decode_audit_cursor(cursor: str) -> tuple[datetime, uuid.UUID]:
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        ts_text, id_text = base64.urlsafe_b64decode(padded.encode()).decode().split("|", 1)
        timestamp = datetime.fromisoformat(ts_text)
        row_id = uuid.UUID(id_text)
    except (ValueError, binascii.Error, UnicodeDecodeError) as exc:
        raise InvalidAuditCursor("Neplatný cursor") from exc
    if timestamp.tzinfo is None:
        raise InvalidAuditCursor("Neplatný cursor")
    return timestamp, row_id


def _resolve_user_display_name(db: Session, user_id: uuid.UUID) -> str | None:
    """
    USER ATTRIBUTION (viz claude/user-attribution-esl.md): záchranná síť pro
    volající, které mají k dispozici jen `user_id` (typicky service vrstva —
    `esl_update_service.process_job_item`/`confirm_device_state`/retry —
    kam by protažení `user_display_name` přes celý řetězec volání
    `process_update_job` -> `process_job_item` znamenalo měnit signatury na
    čtyřech místech jen kvůli jednomu stringu, který si `write_audit_log`
    umí odvodit sám).

    Volá se VÝHRADNĚ tady, na jednom místě, a VÝHRADNĚ když volající
    `user_display_name` nedodal — routy, které `current_user` už mají po
    ruce (esl.py, products.py, auth.py), si i nadále posílají
    `user_display_name=current.user.full_name or current.user.email` přímo
    (o jeden DB dotaz navíc tam díky tomu nejde). Lazy import `User` modelu
    kvůli oddělení audit_service <-> auth modelů (žádná jiná funkce v tomto
    souboru User model dosud nepotřebovala).
    """
    from app.models.auth import User

    user = db.get(User, user_id)
    if not user:
        return None
    return user.full_name or user.email


def write_audit_log(
    db: Session,
    *,
    tenant_id: uuid.UUID,
    action: AuditAction,
    user_id: uuid.UUID | None = None,
    user_display_name: str | None = None,
    entity_type: str | None = None,
    entity_id: str | None = None,
    store_id: uuid.UUID | None = None,
    old_value: dict | None = None,
    new_value: dict | None = None,
    source: str = "MANUAL",
    ip_address: str | None = None,
    request_id: str | None = None,
    success: bool = True,
    details: dict | None = None,
    commit: bool = True,
    system_actor: bool = False,
    category: str | None = None,
    event_code: str | None = None,
) -> AuditLog:
    """
    JEDINÝ oficiální způsob zápisu do audit logu v celé aplikaci.
    Žádný router/service nesmí psát do AuditLog tabulky přímo — vždy přes tuto funkci,
    aby bylo garantováno, že se vždy zaznamená KDO/CO/KDY/KDE/ZDROJ/VÝSLEDEK (spec bod 49).

    USER ATTRIBUTION — kdo akci provedl (viz claude/user-attribution-esl.md):
    - `user_id` zadané -> akci provedl KONKRÉTNÍ uživatel (USER). Pokud volající
      nedodal i `user_display_name` (typicky service vrstva, ne API routa),
      tato funkce se ho pokusí dohledat sama — viz `_resolve_user_display_name`.
    - `user_id=None` SAMO O SOBĚ NEZNAMENÁ SYSTEM — může to být i starší
      záznam, který actor attribution nikdy neukládal. Volající, který
      SPOLEHLIVĚ ví, že akci provedl SYSTEM (automatický retry,
      AUTO_RECONCILIATION, naplánovaná cena, ERP sync, ...), to musí říct
      explicitně přes `system_actor=True` — zapíše se jako
      `details["actor_type"] = "SYSTEM"` (žádný fiktivní "SYSTEM" DB
      uživatel, žádná nová DB kolona). Bez tohoto markeru (a bez jinak
      jednoznačného `source`, viz `timeline_service._SYSTEM_SOURCES`)
      timeline takový záznam vykreslí jako UNKNOWN, ne jako SYSTEM.
    """
    if user_id is not None and not user_display_name:
        user_display_name = _resolve_user_display_name(db, user_id)

    if system_actor and user_id is None:
        details = dict(details) if details else {}
        details[SYSTEM_ACTOR_DETAILS_KEY] = SYSTEM_ACTOR_MARKER

    # 8A-2B-12A: bezpečnostní událost = kategorie SECURITY + kód události + řádek pro SIEM (security_events).
    security = security_events.is_security(action, category)
    entry = AuditLog(
        tenant_id=tenant_id,
        timestamp=datetime.now(timezone.utc),
        user_id=user_id,
        user_display_name=user_display_name,
        action=action,
        entity_type=entity_type,
        entity_id=entity_id,
        store_id=store_id,
        old_value=old_value,
        new_value=new_value,
        source=source,
        ip_address=ip_address,
        request_id=request_id,
        success=success,
        details=security_events.sanitize(details) if security else details,
        category=CATEGORY_SECURITY if security else CATEGORY_AUDIT,
        event_code=(event_code or action.value) if security else None,
    )
    db.add(entry)
    if commit:
        db.commit()
        db.refresh(entry)
    if security:
        if entry.id is None:
            db.flush()                                   # ID a čas pro řádek SIEM i bez commitu volajícího
        security_events.log_entry(entry)
    return entry
