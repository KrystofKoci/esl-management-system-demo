"""
8A-2B-11: DURABLE INBOX callbacků dodavatelů (a později událostí Demo Retail).

    POST /api/inbox/{source}  ->  ověření  ->  uložení (commit)  ->  200/202  ->  zpracování workerem / sweepem

PŘÍJEM (`receive`): `source` je ID provider connection. Požadavek musí nést
    X-Inbox-Timestamp   čas odeslání (unix sekundy)
    X-Inbox-Signature   "sha256=" + hex HMAC-SHA256(tajemství, "<timestamp>." + tělo)
Tajemství je za `credential_ref` connection (SecretResolver — nikdy v DB ani v logu). Neznámý zdroj, chybějící
tajemství, neplatný podpis i čas mimo okno ±INBOX_REPLAY_WINDOW_SECONDS dávají STEJNÉ 401; payload odmítnutého
požadavku se neukládá, jen se zvedne čítač (`callback_inbox_rejections`). Tělo má strop INBOX_MAX_BODY_BYTES (413).
Platná událost se uloží DŘÍV, než se zpracuje; unikátní (source, event_id) -> duplicita vrátí 200 a nic se
nezpracuje znovu. Zpráva workeru se zveřejňuje až PO commitu; selže-li zveřejnění (broker dole), nic se neztratí —
řádek zůstává RECEIVED a zpracuje ho periodický sweep.

OBÁLKA UDÁLOSTI (JSON objekt; adaptér výrobce do ní překládá vlastní formát):
    event_id (povinné, <= 128)   type   hardware_id   provider_operation_id   sequence (celé číslo, roste
    v rámci zařízení)   occurred_at (ISO 8601)   outcome (ACCEPTED | CONFIRMED | REJECTED)
    confirmation_level   content_fingerprint   message

POŘADÍ (`process_event`): událost se aplikuje jen když je NOVĚJŠÍ (sequence) než poslední aplikovaná událost téže
entity (zařízení, případně operace); starší se uloží jako STALE a neaplikuje. Rozhodnutí je pod advisory zámkem
entity, takže dva workery nemohou aplikovat dvě události téže entity v opačném pořadí.

CO CALLBACK SMÍ: NIKDY nenastaví potvrzený stav napřímo. Platí pravidlo „potvrzení jen ze zpětného čtení, nebo
z úrovně, kterou provider deklaruje“:
    provider s readbackem      callback je jen NÁPOVĚDA — uspíší ověření otevřené operace (dotaz). Pravdu řekne
                               readback stejnou cestou jako vždy.
    provider bez readbacku     callback je asynchronní výsledek odeslání: úroveň důkazu se OŘÍZNE na
                               `max_confirmation_level` z capabilities adaptéru a jde existující cestou potvrzení
                               (`hardware_operation_service.apply_callback_outcome` -> display_state).
"""
import hashlib
import hmac
import json
import logging
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from sqlalchemy import func, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from app.core.config import settings
from app.hardware.contracts import ConfirmationLevel, OutcomeClass, SubmitOutcome
from app.hardware.operations import OperationStatus
from app.hardware.registry import UnknownAdapterError, get_adapter_v2
from app.hardware.secrets import SecretResolutionError, get_secret_resolver
from app.models.esl import ESLDevice
from app.models.hardware import ESLProviderConnection
from app.models.inbox import CallbackInboxEvent, CallbackInboxRejection
from app.services import hardware_operation_service as hw_ops

logger = logging.getLogger(__name__)

HEADER_TIMESTAMP, HEADER_SIGNATURE = "x-inbox-timestamp", "x-inbox-signature"
SIGNATURE_PREFIX = "sha256="
UNKNOWN_SOURCE = "unknown"
_OUTCOMES = {"ACCEPTED": OutcomeClass.ACCEPTED, "CONFIRMED": OutcomeClass.CONFIRMED,
             "REJECTED": OutcomeClass.REJECTED_PERMANENT}
_RETRY_SECONDS = 30.0


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True)
class Received:
    """Výsledek příjmu: HTTP stav + tělo odpovědi; `event_id` = uložený řádek, který je potřeba zpracovat."""
    status_code: int
    body: dict
    event_id: uuid.UUID | None = None


def sign(secret: str, timestamp: int | str, body: bytes) -> str:
    """Podpis požadavku (hlavička X-Inbox-Signature). Jediné místo, kde vzniká — používá ho i simulátor."""
    digest = hmac.new(secret.encode("utf-8"), f"{timestamp}.".encode("ascii") + body, hashlib.sha256).hexdigest()
    return SIGNATURE_PREFIX + digest


def count_rejection(db: Session, source: str, reason: str, *, now: datetime | None = None) -> None:
    """Zvedne čítač odmítnutých požadavků (zdroj, důvod, den). Nic z požadavku se neukládá. Commituje."""
    now = now or _utcnow()
    statement = pg_insert(CallbackInboxRejection).values(source=source[:64], reason=reason[:32], day=now.date(), count=1, last_at=now)
    db.execute(statement.on_conflict_do_update(
        index_elements=["source", "reason", "day"],
        set_={"count": CallbackInboxRejection.count + 1, "last_at": statement.excluded.last_at}))
    db.commit()
    logger.warning("inbox_request_rejected", extra={"source": source[:64], "reason": reason})


def _reject(db: Session, source: str, reason: str, status_code: int = 401, detail: str = "Neplatný podpis") -> Received:
    db.rollback()
    count_rejection(db, source, reason)
    return Received(status_code, {"detail": detail})


def _connection(db: Session, source: str) -> ESLProviderConnection | None:
    try:
        connection_id = uuid.UUID(source)
    except (ValueError, AttributeError, TypeError):
        return None
    return db.execute(select(ESLProviderConnection).where(ESLProviderConnection.id == connection_id)).scalar_one_or_none()


def _envelope(payload: dict) -> dict:
    """Normalizované pole obálky pro sloupce inboxu (zbytek zůstává v `payload`)."""
    hardware_id = payload.get("hardware_id")
    operation_ref = payload.get("provider_operation_id")
    entity = None
    if isinstance(hardware_id, str) and hardware_id:
        entity = f"device:{hardware_id}"
    elif isinstance(operation_ref, str) and operation_ref:
        entity = f"operation:{operation_ref}"
    occurred = None
    if isinstance(payload.get("occurred_at"), str):
        try:
            occurred = datetime.fromisoformat(payload["occurred_at"].replace("Z", "+00:00"))
        except ValueError:
            occurred = None
        if occurred is not None and occurred.tzinfo is None:
            occurred = None
    sequence = payload.get("sequence")
    if isinstance(sequence, bool) or not isinstance(sequence, int) or not -2 ** 62 < sequence < 2 ** 62:
        # Bez pořadového čísla určuje pořadí čas události u zdroje (mikrosekundy); bez obojího se pořadí nehlídá.
        sequence = int(occurred.timestamp() * 1_000_000) if occurred is not None else None
    event_type = payload.get("type")
    return {"entity_key": entity[:160] if entity else None, "sequence": sequence, "occurred_at": occurred,
            "event_type": event_type[:64] if isinstance(event_type, str) else None}


def receive(db: Session, source: str, headers, body: bytes, *, now: datetime | None = None) -> Received:
    """
    Ověří a uloží JEDEN požadavek (viz hlavička modulu). Vrací `Received`; s `event_id` má volající po svém
    návratu zveřejnit zprávu workeru (`publish`). Commituje (uložení události / čítač odmítnutí).
    """
    now = now or _utcnow()
    if len(body) > settings.INBOX_MAX_BODY_BYTES:
        return _reject(db, UNKNOWN_SOURCE, "TOO_LARGE", 413, "Požadavek je příliš velký")
    connection = _connection(db, source)
    if connection is None or connection.admin_state != "ENABLED":
        return _reject(db, UNKNOWN_SOURCE, "UNKNOWN_SOURCE")
    key = str(connection.id)
    timestamp_raw = (headers.get(HEADER_TIMESTAMP) or "").strip()
    signature = (headers.get(HEADER_SIGNATURE) or "").strip()
    if not timestamp_raw.isdigit() or len(timestamp_raw) > 12 or not signature.startswith(SIGNATURE_PREFIX):
        return _reject(db, key, "MALFORMED_HEADERS")
    if not connection.credential_ref:
        return _reject(db, key, "NO_SECRET")
    try:
        secret = get_secret_resolver().resolve(connection.credential_ref, tenant_id=connection.tenant_id)
    except SecretResolutionError:
        return _reject(db, key, "NO_SECRET")
    if not hmac.compare_digest(sign(secret.reveal(), timestamp_raw, body), signature):
        return _reject(db, key, "BAD_SIGNATURE")
    # Okno proti přehrání: podpis kryje i čas, takže starý zachycený požadavek po okně neprojde.
    if abs(now.timestamp() - int(timestamp_raw)) > settings.INBOX_REPLAY_WINDOW_SECONDS:
        return _reject(db, key, "OUTSIDE_WINDOW")
    try:
        payload = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        payload = None
    event_id = payload.get("event_id") if isinstance(payload, dict) else None
    if not isinstance(event_id, str) or not 0 < len(event_id) <= 128:
        return _reject(db, key, "BAD_PAYLOAD", 400, "Neplatná událost (chybí event_id)")
    row_id = uuid.uuid4()
    inserted = db.execute(
        pg_insert(CallbackInboxEvent).values(
            id=row_id, tenant_id=connection.tenant_id, source=key, provider_connection_id=connection.id, event_id=event_id,
            received_at=now, status="RECEIVED", payload=payload, body_sha256=hashlib.sha256(body).hexdigest(),
            **_envelope(payload),
        ).on_conflict_do_nothing(index_elements=["source", "event_id"]).returning(CallbackInboxEvent.id)
    ).scalar()
    db.commit()
    if inserted is None:
        # Idempotence: tatáž událost už v inboxu je — nic se neukládá ani nezpracovává znovu.
        return Received(200, {"status": "duplicate", "event_id": event_id})
    return Received(202, {"status": "accepted", "event_id": event_id, "id": str(row_id)}, event_id=row_id)


def publish(event_id: uuid.UUID) -> bool:
    """Zpráva workeru AŽ PO commitu uložení. Selhání (broker dole) se zaloguje a nevadí: řádek vezme sweep."""
    try:
        from app.worker import enqueue_inbox_event
        enqueue_inbox_event(str(event_id))
        return True
    except Exception:  # noqa: BLE001
        logger.exception("inbox_publish_failed", extra={"inbox_event_id": str(event_id)})
        return False


# --- zpracování ----------------------------------------------------------------------------------------------

def _level(value, ceiling: ConfirmationLevel) -> ConfirmationLevel:
    """Úroveň důkazu z callbacku OŘÍZNUTÁ na úroveň, kterou provider deklaruje. Neznámá hodnota = nejslabší přijetí."""
    try:
        level = ConfirmationLevel(value)
    except ValueError:
        level = ConfirmationLevel.PROVIDER_ACCEPTED
    if level is ConfirmationLevel.NONE:
        level = ConfirmationLevel.PROVIDER_ACCEPTED
    return level if level.rank <= ceiling.rank else ceiling


def _apply(db: Session, row: CallbackInboxEvent, now: datetime) -> tuple[str, str]:
    """Aplikuje událost. Vrací (status, result). Volá se v transakci zpracování; necommituje."""
    payload = row.payload or {}
    hardware_id = payload.get("hardware_id")
    if not isinstance(hardware_id, str) or not hardware_id:
        return "IGNORED", "NO_DEVICE_REFERENCE"
    device = (db.query(ESLDevice).filter(
        ESLDevice.tenant_id == row.tenant_id, ESLDevice.provider_connection_id == row.provider_connection_id,
        ESLDevice.hardware_id == hardware_id).populate_existing().with_for_update(key_share=True).one_or_none())
    if device is None:
        return "IGNORED", "DEVICE_UNKNOWN"          # cizí connection / tenant se nikdy nedohledá
    operation = hw_ops.open_set_display_operation(db, device.id)
    if operation is None:
        return "IGNORED", "NO_OPEN_OPERATION"
    reference = payload.get("provider_operation_id")
    if isinstance(reference, str) and reference and operation.provider_operation_id and reference != operation.provider_operation_id:
        return "IGNORED", "OPERATION_MISMATCH"      # callback staršího příkazu
    fingerprint = payload.get("content_fingerprint")
    if isinstance(fingerprint, str) and fingerprint and fingerprint != operation.desired_fingerprint:
        return "IGNORED", "CONTENT_NOT_CURRENT"     # výsledek pro obsah, který už není cílem operace
    if hw_ops.lease_active(operation, now):
        return "IGNORED", "OPERATION_IN_PROGRESS"   # executor na operaci právě pracuje a výsledek ověří sám
    try:
        capabilities = get_adapter_v2(device_adapter_key(db, row)).describe().capabilities
    except UnknownAdapterError:
        return "IGNORED", "ADAPTER_UNAVAILABLE"
    if capabilities.supports_readback:
        # Callback je nápověda: potvrzení přinese až readback (dotaz) — jen se uspíší.
        if operation.status not in (OperationStatus.ACCEPTED.value, OperationStatus.VERIFY_REQUIRED.value):
            return "IGNORED", "NOT_AWAITING_CONFIRMATION"
        operation.next_attempt_at = now
        return "PROCESSED", "VERIFY_SCHEDULED"
    if operation.status != OperationStatus.ACCEPTED.value:
        return "IGNORED", "NOT_AWAITING_CONFIRMATION"
    outcome_class = _OUTCOMES.get(str(payload.get("outcome", "")).upper())
    if outcome_class is None:
        return "IGNORED", "UNKNOWN_OUTCOME"
    message = payload.get("message") if isinstance(payload.get("message"), str) else ""
    if outcome_class is OutcomeClass.REJECTED_PERMANENT:
        outcome = SubmitOutcome(row.event_id[:64], outcome_class, error_code="CALLBACK_REJECTED", message=message[:500])
    else:
        outcome = SubmitOutcome(row.event_id[:64], outcome_class, message=message[:500],
                                confirmation_level=_level(payload.get("confirmation_level"), capabilities.max_confirmation_level))
    hw_ops.apply_callback_outcome(db, operation, device, outcome, now=now)
    return "PROCESSED", f"OUTCOME_{outcome.outcome_class.value}"


def device_adapter_key(db: Session, row: CallbackInboxEvent) -> str:
    return db.execute(select(ESLProviderConnection.adapter_key).where(
        ESLProviderConnection.id == row.provider_connection_id)).scalar() or ""


def process_event(db: Session, event_id: uuid.UUID, *, now: datetime | None = None) -> str:
    """
    Zpracuje JEDNU uloženou událost (worker i sweep; duplicitní doručení zprávy je bezpečné — řádek, který už není
    RECEIVED nebo ho drží jiný worker, se přeskočí). Stav události a její účinek se zapisují JEDNÍM commitem.
    Vrací konečný stav řádku, "SKIPPED", nebo "RETRY" (zpracování selhalo a zkusí se znovu).
    """
    now = now or _utcnow()
    if db.in_transaction():
        db.commit()
    row = (db.query(CallbackInboxEvent).filter(CallbackInboxEvent.id == event_id, CallbackInboxEvent.status == "RECEIVED")
           .populate_existing().with_for_update(skip_locked=True).one_or_none())
    if row is None:
        db.rollback()
        return "SKIPPED"
    try:
        if row.entity_key is not None:
            # Pořadí v rámci entity: zámek + poslední APLIKOVANÉ pořadové číslo.
            db.execute(text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"), {"key": f"{row.source}|{row.entity_key}"})
            last = db.execute(select(func.max(CallbackInboxEvent.sequence)).where(
                CallbackInboxEvent.source == row.source, CallbackInboxEvent.entity_key == row.entity_key,
                CallbackInboxEvent.status == "PROCESSED")).scalar()
            if row.sequence is not None and last is not None and row.sequence <= last:
                row.status, row.result, row.processed_at = "STALE", "OLDER_THAN_APPLIED", now
                db.commit()
                return "STALE"
        status, result = _apply(db, row, now)
        row.status, row.result, row.processed_at, row.error = status, result, now, None
        row.attempts += 1
        db.commit()
    except Exception as error:  # noqa: BLE001 — událost zůstává v inboxu; zkusí ji znovu sweep
        db.rollback()
        logger.exception("inbox_event_failed", extra={"inbox_event_id": str(event_id)})
        return _record_failure(db, event_id, error, now)
    from app.services.esl_update_service import settle_job_statuses

    settle_job_statuses(db)
    logger.info("inbox_event_processed", extra={"inbox_event_id": str(event_id), "status": status, "result": result})
    return status


def _record_failure(db: Session, event_id: uuid.UUID, error: Exception, now: datetime) -> str:
    row = (db.query(CallbackInboxEvent).filter(CallbackInboxEvent.id == event_id, CallbackInboxEvent.status == "RECEIVED")
           .populate_existing().with_for_update(skip_locked=True).one_or_none())
    if row is None:
        db.rollback()
        return "SKIPPED"
    row.attempts += 1
    row.error = f"{type(error).__name__}: {error}"[:500]
    if row.attempts >= settings.INBOX_MAX_ATTEMPTS:
        row.status, row.processed_at, row.result = "FAILED", now, "MAX_ATTEMPTS"
    else:
        row.next_attempt_at = now + timedelta(seconds=_RETRY_SECONDS * row.attempts)
    final = row.status
    db.commit()
    return "FAILED" if final == "FAILED" else "RETRY"


def sweep(db: Session, *, now: datetime | None = None, grace_seconds: float | None = None) -> dict:
    """
    Periodický sweep: řádky RECEIVED starší než INBOX_SWEEP_GRACE_SECONDS (zpráva workeru se ztratila, broker byl
    dole, předchozí pokus selhal a nastal čas dalšího). Ohraničená dávka v pořadí přijetí; každá událost vlastní
    transakce. Při výpadku brokeru se tak nic neztratí.
    """
    now = now or _utcnow()
    grace = settings.INBOX_SWEEP_GRACE_SECONDS if grace_seconds is None else grace_seconds
    ids = db.execute(
        select(CallbackInboxEvent.id).where(
            CallbackInboxEvent.status == "RECEIVED", CallbackInboxEvent.received_at <= now - timedelta(seconds=grace),
            (CallbackInboxEvent.next_attempt_at.is_(None)) | (CallbackInboxEvent.next_attempt_at <= now),
        ).order_by(CallbackInboxEvent.received_at, CallbackInboxEvent.sequence.asc().nulls_last()).limit(settings.INBOX_SWEEP_BATCH)
    ).scalars().all()
    db.rollback()
    result: dict = {"candidates": len(ids), "errors": 0}
    for event_id in ids:
        outcome = process_event(db, event_id, now=now)
        result[outcome.lower()] = result.get(outcome.lower(), 0) + 1
        if outcome in ("RETRY", "FAILED"):
            result["errors"] += 1
    return result


def apply_retention(db: Session, *, now: datetime | None = None, batch: int = 5000, max_batches: int = 20) -> dict:
    """Smaže zpracované události a čítače odmítnutí starší než INBOX_RETENTION_DAYS. Nezpracovaná událost se nemaže."""
    now = now or _utcnow()
    cutoff = now - timedelta(days=settings.INBOX_RETENTION_DAYS)
    deleted = 0
    for _ in range(max_batches):
        count = db.execute(text(
            "DELETE FROM callback_inbox WHERE id IN (SELECT id FROM callback_inbox "
            "WHERE status <> 'RECEIVED' AND received_at < :cutoff LIMIT :batch)"), {"cutoff": cutoff, "batch": batch}).rowcount
        db.commit()
        deleted += count
        if count < batch:
            break
    rejections = db.execute(text("DELETE FROM callback_inbox_rejections WHERE day < :day"), {"day": cutoff.date()}).rowcount
    db.commit()
    return {"events": deleted, "rejections": rejections}
