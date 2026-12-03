"""
8A-2B-12B: OCHRANA OSOBNÍCH ÚDAJŮ — retence, „zapomenout uživatele“, export pro žádost subjektu údajů.
Inventura údajů, účely a navržené lhůty: DEVELOPMENT/PRIVACY.md (konečné lhůty určí Demo Retail jako správce).

RETENCE (`run_retention`) — po kategoriích, v ohraničených dávkách, s počty v návratové hodnotě:
    audit_ip             IP adresa (a e-mail u neúspěšných přihlášení) v auditu a bezpečnostních událostech se po lhůtě
                         SMAŽE Z ŘÁDKU; řádek auditu zůstává (důkaz: kdo = ID, co, kdy, výsledek).
    notifications        doručené / uzavřené notifikace starší než lhůta se mažou.
    deactivated_users    účet neaktivní déle než lhůta se pseudonymizuje (viz `forget_user`).
    mfa_pending          nedokončený zápis MFA (tajemství čekající na potvrzení) se zahodí.
    refresh_sessions     jen POČET — maže je stávající úloha `cleanup_refresh_sessions` (SEC-PROD-4).
NIKDY se nemaže `shelf_price_history` (důkaz ceny na regálu; osobní údaje neobsahuje) ani řádky auditu.
`RETENTION_ENABLED=false` (výchozí, DEV) nebo `dry_run=True` = jen se spočítá, co BY se stalo; nic se nezmění.

Audit je append-only a aplikační DB role na něm v produkci nemá UPDATE: anonymizaci dělají výhradně funkce
`esl_audit_anonymize` a `esl_audit_pseudonymize_user` (SECURITY DEFINER, migrace f6a7b8c9d0e2).
"""
import logging
import secrets
import uuid
from datetime import datetime, timedelta, timezone

from sqlalchemy import func, select, text
from sqlalchemy.orm import Session

from app.core.config import settings
from app.core.security import hash_password
from app.models.audit import CATEGORY_SECURITY, SECURITY_ACTIONS, AuditLog
from app.models.auth import RefreshSession, Role, User
from app.models.notification import NotificationDelivery, NotificationPreference
from app.services import mfa_service, session_service

logger = logging.getLogger(__name__)
ADMIN_ROLE_NAMES = ("TENANT_ADMIN", "SUPER_ADMIN")
NOTIFICATION_FINAL_STATUSES = ("SENT", "FAILED", "SKIPPED", "SUPPRESSED")
EXPORT_EVENT_LIMIT = 1000


class PrivacyError(Exception):
    """`code`: last_admin | already_forgotten."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code, self.message = code, message


def _now() -> datetime:
    return datetime.now(timezone.utc)


def pseudonym_of(user_id: uuid.UUID) -> tuple[str, str]:
    """(jméno, e-mail) pseudonymu — odvozené jen z ID účtu, takže audit zůstává dohledatelný k témuž (už anonymnímu) účtu."""
    short = user_id.hex[:12]
    return f"Zapomenutý uživatel {short}", f"forgotten-{short}@invalid.example"


def is_last_active_admin(db: Session, user: User) -> bool:
    if user.role is None or user.role.name not in ADMIN_ROLE_NAMES or not user.is_active:
        return False
    others = db.execute(select(func.count()).select_from(User).join(Role, User.role_id == Role.id).where(
        User.tenant_id == user.tenant_id, User.id != user.id, User.is_active.is_(True), Role.name.in_(ADMIN_ROLE_NAMES))).scalar()
    return not others


# --- zapomenout uživatele ----------------------------------------------------------------------------------

def forget_user(db: Session, user: User, *, now: datetime | None = None) -> dict:
    """
    Pseudonymizuje účet: jméno a e-mail nahradí pseudonym, heslo náhodná hodnota, účet je neaktivní, relace zrušené
    a smazané (nesou IP), MFA tajemství a záložní kódy smazané, přiřazení prodejen, notifikace a jejich nastavení pryč.
    Řádek `users` ZŮSTÁVÁ — audit na něj dál odkazuje (actor id -> pseudonym), jen už nenese osobní údaj.
    Nejde u posledního aktivního správce tenantu. Bezpečnostní událost zapisuje volající.
    """
    if user.forgotten_at is not None:
        raise PrivacyError("already_forgotten", "Uživatel už byl zapomenut.")
    if is_last_active_admin(db, user):
        raise PrivacyError("last_admin", "Posledního aktivního správce tenantu nelze zapomenout.")
    now = now or _now()
    old_email, old_name = user.email, user.full_name
    name, email = pseudonym_of(user.id)
    revoked = session_service.revoke_all_for_user(db, user.id, "user_forgotten")
    user.email, user.full_name = email, name
    user.hashed_password = hash_password(secrets.token_urlsafe(32))        # nikdo se už nepřihlásí
    user.is_active, user.must_change_password = False, False
    user.deactivated_at = user.deactivated_at or now
    user.forgotten_at = now
    user.stores = []
    db.flush()
    sessions = db.query(RefreshSession).filter(RefreshSession.user_id == user.id).delete(synchronize_session=False)
    notifications = db.query(NotificationDelivery).filter(NotificationDelivery.user_id == user.id).delete(synchronize_session=False)
    db.query(NotificationPreference).filter(NotificationPreference.user_id == user.id).delete(synchronize_session=False)
    audit_rows = db.execute(text("SELECT esl_audit_pseudonymize_user(:t, :u, :p, :e, :n)"),
                            {"t": user.tenant_id, "u": user.id, "p": name, "e": old_email, "n": old_name}).scalar()
    db.commit()
    mfa_service.reset(db, user)                                             # tajemství, rozpracovaný zápis, záložní kódy
    return {"pseudonym": name, "sessions_revoked": revoked, "sessions_deleted": sessions,
            "notifications_deleted": notifications, "audit_rows_pseudonymized": int(audit_rows or 0)}


# --- export osobních údajů ---------------------------------------------------------------------------------

def export_user(db: Session, user: User) -> dict:
    """Vše, co platforma o uživateli vede — podklad pro žádost subjektu údajů. Bez hesla, tajemství MFA a tokenů."""
    stamp = lambda value: value.isoformat() if value else None  # noqa: E731
    acted = db.execute(select(AuditLog.action, func.count(), func.min(AuditLog.timestamp), func.max(AuditLog.timestamp))
                       .where(AuditLog.tenant_id == user.tenant_id, AuditLog.user_id == user.id).group_by(AuditLog.action)).all()
    security = (AuditLog.category == CATEGORY_SECURITY) | AuditLog.action.in_(sorted(SECURITY_ACTIONS))
    about = db.execute(select(AuditLog).where(
        AuditLog.tenant_id == user.tenant_id, security,
        (AuditLog.user_id == user.id) | ((AuditLog.entity_type == "User") & (AuditLog.entity_id == str(user.id))),
    ).order_by(AuditLog.timestamp.desc()).limit(EXPORT_EVENT_LIMIT + 1)).scalars().all()
    sessions = db.query(RefreshSession).filter(RefreshSession.user_id == user.id).order_by(RefreshSession.created_at.desc()).all()
    preferences = db.query(NotificationPreference).filter(NotificationPreference.user_id == user.id).all()
    notifications = db.execute(select(func.count()).select_from(NotificationDelivery).where(NotificationDelivery.user_id == user.id)).scalar()
    return {
        "generated_at": stamp(_now()), "schema": 1,
        "profile": {
            "id": str(user.id), "tenant_id": str(user.tenant_id), "email": user.email, "full_name": user.full_name,
            "is_active": bool(user.is_active), "created_at": stamp(getattr(user, "created_at", None)),
            "password_changed_at": stamp(user.password_changed_at), "must_change_password": bool(user.must_change_password),
            "deactivated_at": stamp(user.deactivated_at), "forgotten_at": stamp(user.forgotten_at),
        },
        "role": user.role.name if user.role is not None else None,
        "stores": [{"id": str(store.id), "name": store.name} for store in user.stores],
        "mfa": {"enabled": bool(user.mfa_enabled), "enrolled_at": stamp(user.mfa_enrolled_at),
                "backup_codes_left": mfa_service.backup_codes_left(db, user) if user.mfa_enabled else 0},
        "sessions": [{"created_at": stamp(s.created_at), "last_used_at": stamp(s.last_used_at), "expires_at": stamp(s.expires_at),
                      "revoked_at": stamp(s.revoked_at), "revocation_reason": s.revocation_reason, "created_ip": s.created_ip}
                     for s in sessions],
        "notification_preferences": [{"channel": p.channel, "category": p.category, "min_severity": p.min_severity,
                                      "enabled": bool(p.enabled)} for p in preferences],
        "notifications_stored": int(notifications or 0),
        "audit_summary": [{"action": row[0].value, "count": row[1], "first_at": stamp(row[2]), "last_at": stamp(row[3])}
                          for row in sorted(acted, key=lambda row: row[0].value)],
        "security_events": [{"occurred_at": stamp(e.timestamp), "event": e.event_code or e.action.value,
                             "outcome": "success" if e.success else "failure", "ip_address": e.ip_address,
                             "role": "actor" if e.user_id == user.id else "subject", "details": e.details}
                            for e in about[:EXPORT_EVENT_LIMIT]],
        "security_events_truncated": len(about) > EXPORT_EVENT_LIMIT,
    }


# --- retence -----------------------------------------------------------------------------------------------

def _batched(db: Session, statement, params: dict) -> int:
    """Opakuje dávkový příkaz (vrací počet zasažených řádků), commit po dávce; nejvýš RETENTION_MAX_BATCHES dávek."""
    done = 0
    for _ in range(settings.RETENTION_MAX_BATCHES):
        result = db.execute(statement, {**params, "batch": settings.RETENTION_BATCH_SIZE})
        count = result.scalar() if result.returns_rows else result.rowcount
        db.commit()
        done += int(count or 0)
        if int(count or 0) < settings.RETENTION_BATCH_SIZE:
            break
    return done


def run_retention(db: Session, *, dry_run: bool | None = None, now: datetime | None = None) -> dict:
    """
    Projde všechny kategorie. `dry_run=None` -> řídí se RETENTION_ENABLED (false = jen počty). Každá kategorie vrací
    `eligible` (kolik řádků je po lhůtě), `processed` (kolik se skutečně změnilo; při dry-run 0) a `days` (lhůta).
    Zbytek nad RETENTION_BATCH_SIZE × RETENTION_MAX_BATCHES vezme další běh — úloha nikdy nedrží dlouhou transakci.
    """
    now = now or _now()
    dry = (not settings.RETENTION_ENABLED) if dry_run is None else dry_run
    report: dict = {"mode": "dry-run" if dry else "apply", "enabled": bool(settings.RETENTION_ENABLED), "at": now.isoformat(),
                    "batch_size": settings.RETENTION_BATCH_SIZE, "max_batches": settings.RETENTION_MAX_BATCHES, "categories": {}}

    def category(name: str, days: int, count_sql: str, apply):
        entry = {"days": days, "eligible": 0, "processed": 0}
        if days > 0:
            cutoff = now - timedelta(days=days)
            entry["cutoff"] = cutoff.isoformat()
            entry["eligible"] = int(db.execute(text(count_sql), {"cutoff": cutoff}).scalar() or 0)
            db.rollback()
            if not dry and entry["eligible"]:
                entry["processed"] = apply(cutoff)
        report["categories"][name] = entry

    category("audit_ip", settings.RETENTION_AUDIT_IP_DAYS,
             "SELECT count(*) FROM audit_logs WHERE \"timestamp\" < :cutoff AND (ip_address IS NOT NULL OR (jsonb_typeof(details) = 'object' AND details ? 'email'))",
             lambda cutoff: _batched(db, text("SELECT esl_audit_anonymize(:cutoff, :batch)"), {"cutoff": cutoff}))
    category("notifications", settings.RETENTION_NOTIFICATIONS_DAYS,
             "SELECT count(*) FROM notification_deliveries WHERE created_at < :cutoff "
             "AND status IN ('SENT', 'FAILED', 'SKIPPED', 'SUPPRESSED')",
             lambda cutoff: _batched(db, text(
                 "DELETE FROM notification_deliveries WHERE id IN (SELECT id FROM notification_deliveries WHERE created_at < :cutoff "
                 "AND status IN ('SENT', 'FAILED', 'SKIPPED', 'SUPPRESSED') ORDER BY created_at LIMIT :batch)"), {"cutoff": cutoff}))
    category("mfa_pending", settings.RETENTION_MFA_PENDING_DAYS,
             "SELECT count(*) FROM users WHERE mfa_pending_secret IS NOT NULL AND updated_at < :cutoff",
             lambda cutoff: _batched(db, text(
                 "UPDATE users SET mfa_pending_secret = NULL WHERE id IN (SELECT id FROM users WHERE mfa_pending_secret IS NOT NULL "
                 "AND updated_at < :cutoff LIMIT :batch)"), {"cutoff": cutoff}))
    category("deactivated_users", settings.RETENTION_DEACTIVATED_USER_DAYS,
             "SELECT count(*) FROM users WHERE NOT is_active AND forgotten_at IS NULL AND deactivated_at < :cutoff",
             lambda cutoff: _forget_deactivated(db, cutoff, now))
    sessions_cutoff = now - timedelta(days=settings.REFRESH_SESSION_RETENTION_DAYS)
    report["categories"]["refresh_sessions"] = {
        "days": settings.REFRESH_SESSION_RETENTION_DAYS, "processed": 0, "handled_by": "cleanup_refresh_sessions",
        "eligible": int(db.execute(text("SELECT count(*) FROM refresh_sessions WHERE COALESCE(revoked_at, expires_at) < :cutoff"),
                                   {"cutoff": sessions_cutoff}).scalar() or 0)}
    db.rollback()
    report["never_deleted"] = ["audit_logs (řádky)", "shelf_price_history"]
    logger.info("privacy_retention", extra={"mode": report["mode"], **{
        f"{name}_{key}": value[key] for name, value in report["categories"].items() for key in ("eligible", "processed")}})
    return report


def _forget_deactivated(db: Session, cutoff: datetime, now: datetime) -> int:
    from app.services import security_events

    limit = settings.RETENTION_BATCH_SIZE * settings.RETENTION_MAX_BATCHES
    users = db.execute(select(User).where(User.is_active.is_(False), User.forgotten_at.is_(None), User.deactivated_at < cutoff)
                       .order_by(User.deactivated_at).limit(limit)).scalars().all()
    for user in users:
        outcome = forget_user(db, user, now=now)
        security_events.emit(db, security_events.USER_FORGOTTEN, tenant_id=user.tenant_id, entity_type="User", entity_id=str(user.id),
                             details={"reason": "retention", "sessions_deleted": outcome["sessions_deleted"],
                                      "audit_rows_pseudonymized": outcome["audit_rows_pseudonymized"]})
    return len(users)
