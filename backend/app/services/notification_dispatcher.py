"""
NOTIFY-2: asynchronní dispatcher e-mailových notifikací (Celery beat, každých 30 s).

Zdroj pravdy = DB outbox `notification_deliveries` (ne Celery broker) — funguje i
při `task_acks_late=False` a po restartu workeru:
  1) SENDING starší než STUCK_SENDING_SECONDS -> zpět PENDING (worker spadl při odesílání;
     at-least-once, malé okno pro duplicitní e-mail je vědomý kompromis),
  2) claim dávky splatných PENDING přes `FOR UPDATE SKIP LOCKED` -> SENDING (+attempts),
     commit — dva dispatchery nikdy nevezmou stejný řádek,
  3) každý claimnutý řádek: re-check příjemce (scope/role/preference) -> SUPPRESSED,
     jinak SMTP (timeout) -> SENT | PENDING s backoff | FAILED.
SENT = SMTP relay zprávu PŘIJAL (ne garantované doručení do schránky).
Selhání SMTP nikdy nemění SystemEvent ani business operace (běží zcela mimo ně).
"""
from __future__ import annotations

import logging
import smtplib
import socket
import ssl
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage

from sqlalchemy import update
from sqlalchemy.orm import Session

from app.core.config import settings
from app.core.logging_config import redact_text
from app.models.auth import User
from app.models.notification import NotificationDelivery
from app.models.store import Store
from app.services.notifications import CATEGORY_LABELS, CHANNEL_EMAIL, recipient_still_allowed

logger = logging.getLogger(__name__)

STUCK_SENDING_SECONDS = 600
BATCH_SIZE = 50
# Backoff po N-tém neúspěšném pokusu (index = attempts-1): 1 min, 5 min, 15 min, 1 h.
RETRY_BACKOFF_SECONDS = (60, 300, 900, 3600)
LAST_ERROR_MAX_LEN = 500


class PermanentSendError(Exception):
    """Chyba, kterou opakování nevyřeší (5xx odpověď, odmítnutý příjemce/odesílatel, auth)."""


class SmtpSender:
    """Obecný SMTP kanál; konfigurace VÝHRADNĚ z env/settings."""

    def send(self, message: EmailMessage) -> None:
        security = settings.SMTP_SECURITY.strip().lower()
        timeout = settings.SMTP_TIMEOUT_SECONDS
        try:
            if security == "ssl":
                client = smtplib.SMTP_SSL(settings.SMTP_HOST, settings.SMTP_PORT, timeout=timeout,
                                          context=ssl.create_default_context())
            else:
                client = smtplib.SMTP(settings.SMTP_HOST, settings.SMTP_PORT, timeout=timeout)
            with client:
                if security == "starttls":
                    client.starttls(context=ssl.create_default_context())
                if settings.SMTP_USERNAME:
                    client.login(settings.SMTP_USERNAME, settings.SMTP_PASSWORD)
                client.send_message(message)
        except smtplib.SMTPAuthenticationError as exc:
            raise PermanentSendError(f"SMTP authentication failed ({exc.smtp_code})") from exc
        except smtplib.SMTPRecipientsRefused as exc:
            codes = [code for code, _msg in exc.recipients.values()]
            if codes and all(500 <= code < 600 for code in codes):
                raise PermanentSendError(f"SMTP recipient refused ({codes[0]})") from exc
            raise  # 4xx = dočasné odmítnutí -> retry s backoff
        except smtplib.SMTPResponseException as exc:
            if 500 <= exc.smtp_code < 600:
                raise PermanentSendError(f"SMTP permanent error {exc.smtp_code}") from exc
            raise


def build_digest_email(db: Session, delivery: NotificationDelivery, user: User) -> EmailMessage:
    """
    E-mail privacy: jeden příjemce, jen obecný typ problému, prodejna (příjemce k ní má
    přístup — ověřeno těsně předtím), počet a odkaz. Žádné ceny/EAN/produkty/raw payload.
    """
    label = CATEGORY_LABELS.get(delivery.category, delivery.category)
    store_name = None
    if delivery.store_id is not None:
        store = db.get(Store, delivery.store_id)
        store_name = store.name if store is not None and store.tenant_id == delivery.tenant_id else None
    where = f" — prodejna {store_name}" if store_name else ""
    count = delivery.event_count
    link = settings.PUBLIC_BASE_URL.rstrip("/") + "/notifications"

    msg = EmailMessage()
    msg["From"] = settings.SMTP_FROM
    msg["To"] = user.email
    msg["Subject"] = f"[ESL] {label}: {count} nových upozornění{where}"
    msg.set_content(
        "Dobrý den,\n\n"
        f"v systému ESL Management evidujeme {count} nových upozornění v kategorii „{label}“{where}.\n"
        f"Nejvyšší závažnost: {delivery.severity}.\n\n"
        f"Podrobnosti zobrazíte po přihlášení: {link}\n\n"
        "E-mail záměrně neobsahuje žádné detaily (ceny, produkty, chybové výpisy).\n"
        "Nastavení upozornění změníte v aplikaci (Notifikace → Nastavení).\n"
    )
    return msg


def _error_text(exc: BaseException) -> str:
    return redact_text(f"{type(exc).__name__}: {exc}")[:LAST_ERROR_MAX_LEN]


def recover_stuck(db: Session, now: datetime) -> int:
    result = db.execute(
        update(NotificationDelivery)
        .where(
            NotificationDelivery.channel == CHANNEL_EMAIL, NotificationDelivery.status == "SENDING",
            NotificationDelivery.updated_at < now - timedelta(seconds=STUCK_SENDING_SECONDS),
        )
        .values(status="PENDING", next_attempt_at=now, updated_at=now,
                last_error="recovered from stuck SENDING (worker restart?)")
    )
    db.commit()
    return result.rowcount or 0


def claim_batch(db: Session, now: datetime, limit: int = BATCH_SIZE) -> list:
    rows = (
        db.query(NotificationDelivery)
        .filter(
            NotificationDelivery.channel == CHANNEL_EMAIL, NotificationDelivery.status == "PENDING",
            NotificationDelivery.next_attempt_at <= now,
        )
        .order_by(NotificationDelivery.next_attempt_at)
        .limit(limit)
        .with_for_update(skip_locked=True)
        .all()
    )
    ids = []
    for row in rows:
        row.status = "SENDING"
        row.attempts += 1
        row.updated_at = now
        ids.append(row.id)
    db.commit()
    return ids


def _deliver_one(db: Session, delivery_id, sender, now: datetime, counters: dict) -> None:
    delivery = db.get(NotificationDelivery, delivery_id)
    if delivery is None or delivery.status != "SENDING":
        return
    allowed, reason = recipient_still_allowed(db, delivery)
    if not allowed:
        delivery.status, delivery.last_error, delivery.updated_at = "SUPPRESSED", reason, now
        db.commit()
        counters["suppressed"] += 1
        return
    user = db.get(User, delivery.user_id)
    try:
        sender.send(build_digest_email(db, delivery, user))
    except PermanentSendError as exc:
        delivery.status, delivery.last_error = "FAILED", _error_text(exc)
        counters["failed"] += 1
    except (smtplib.SMTPException, OSError, socket.timeout) as exc:
        delivery.last_error = _error_text(exc)
        if delivery.attempts >= delivery.max_attempts:
            delivery.status = "FAILED"
            counters["failed"] += 1
        else:
            delay = RETRY_BACKOFF_SECONDS[min(delivery.attempts - 1, len(RETRY_BACKOFF_SECONDS) - 1)]
            delivery.status, delivery.next_attempt_at = "PENDING", now + timedelta(seconds=delay)
            counters["retrying"] += 1
    else:
        delivery.status, delivery.sent_at, delivery.last_error = "SENT", now, None
        counters["sent"] += 1
    delivery.updated_at = now
    db.commit()
    if delivery.status == "FAILED":
        logger.error("notification_delivery_failed", extra={
            "delivery_id": str(delivery.id), "tenant_id": str(delivery.tenant_id), "user_id": str(delivery.user_id),
            "category": delivery.category, "attempts": delivery.attempts, "error": delivery.last_error,
        })


def dispatch_pending(db: Session, *, now: datetime | None = None, sender=None, limit: int = BATCH_SIZE) -> dict:
    now = now or datetime.now(timezone.utc)
    counters = {"recovered_stuck": 0, "claimed": 0, "sent": 0, "retrying": 0, "failed": 0,
                "suppressed": 0, "skipped": 0, "errors": 0}
    if not settings.NOTIFY_EMAIL_ENABLED:
        # Kanál vypnutý na serveru: žádné síťové spojení; případné staré PENDING -> SKIPPED.
        result = db.execute(
            update(NotificationDelivery)
            .where(NotificationDelivery.channel == CHANNEL_EMAIL, NotificationDelivery.status == "PENDING")
            .values(status="SKIPPED", last_error="e-mail channel disabled on server", updated_at=now)
        )
        db.commit()
        counters["skipped"] = result.rowcount or 0
        return counters

    sender = sender or SmtpSender()
    counters["recovered_stuck"] = recover_stuck(db, now)
    ids = claim_batch(db, now, limit)
    counters["claimed"] = len(ids)
    for delivery_id in ids:
        try:
            _deliver_one(db, delivery_id, sender, now, counters)
        except Exception:  # noqa: BLE001 — jeden řádek nesmí zastavit dávku
            db.rollback()
            counters["errors"] += 1
            logger.exception("notification_dispatch_item_failed", extra={"delivery_id": str(delivery_id)})
    return counters
