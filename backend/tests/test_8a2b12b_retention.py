"""
8A-2B-12B: retence osobních údajů (po kategoriích, po lhůtě, v dávkách, dry-run bez RETENTION_ENABLED) a kontrola
produkční konfigurace (všechny problémy najednou).
"""
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text

from app import ops_cli
from app.core.config import Settings, settings
from app.core.production_guard import validate_production_config
from app.main import app
from app.models.audit import AuditLog
from app.models.auth import User
from app.models.shelf_price import ShelfPriceHistory
from app.services import privacy_service
from test_sec_prod_3 import _login, _plain_user

client = TestClient(app, raise_server_exceptions=False)
NOW = datetime.now(timezone.utc)


def _security(db, tenant, code: str) -> list[AuditLog]:
    db.rollback()
    return (db.query(AuditLog).filter(AuditLog.tenant_id == tenant.id, AuditLog.event_code == code)
            .order_by(AuditLog.timestamp).populate_existing().all())


@pytest.fixture()
def aged(db, tenant, admin_user):
    """Data po lhůtě i před ní v každé kategorii. Lhůty: audit IP 180 d, notifikace 90 d, účty 365 d, MFA zápis 1 d."""
    assert _login(tenant, admin_user.email).status_code == 200                      # LOGIN s IP
    assert _login(tenant, "nekdo@test.local", "spatne-heslo-123").status_code == 401   # LOGIN_FAILED s e-mailem
    db.execute(text("UPDATE audit_logs SET \"timestamp\" = \"timestamp\" - interval '200 days' WHERE tenant_id = :t"), {"t": tenant.id})
    db.commit()
    assert _login(tenant, admin_user.email).status_code == 200                      # čerstvý řádek s IP
    old_user = _plain_user(db, tenant, email="stary@test.local")
    recent_user = _plain_user(db, tenant, email="nedavny@test.local")
    pending = _plain_user(db, tenant, email="rozpracovany@test.local")
    old_user.is_active, old_user.deactivated_at = False, NOW - timedelta(days=400)
    recent_user.is_active, recent_user.deactivated_at = False, NOW - timedelta(days=30)
    pending.mfa_pending_secret = "ROZPRACOVANE"
    db.commit()
    db.execute(text("UPDATE users SET updated_at = now() - interval '3 days' WHERE id = :u"), {"u": pending.id})
    for index, (age, status) in enumerate(((120, "SENT"), (120, "PENDING"), (10, "SENT"))):
        db.execute(text(
            "INSERT INTO notification_deliveries (id, tenant_id, user_id, channel, category, severity, kind, title, dedupe_key, "
            "status, created_at) VALUES (:id, :t, :u, 'IN_APP', 'DEVICE_HEALTH', 'WARNING', 'INCIDENT', 'N', :k, :s, "
            "now() - make_interval(days => :a))"),
            {"id": uuid.uuid4(), "t": tenant.id, "u": admin_user.id, "k": f"ret-{uuid.uuid4().hex}-{index}", "s": status, "a": age})
    db.commit()
    return type("Aged", (), {"old": old_user.id, "recent": recent_user.id, "pending": pending.id})


def _state(db, tenant) -> dict:
    db.rollback()

    def one(sql: str) -> int:
        return db.execute(text(sql), {"t": tenant.id}).scalar()

    return {
        "audit_rows": one("SELECT count(*) FROM audit_logs WHERE tenant_id = :t"),
        "audit_with_ip": one("SELECT count(*) FROM audit_logs WHERE tenant_id = :t AND ip_address IS NOT NULL"),
        "audit_with_email": one("SELECT count(*) FROM audit_logs WHERE tenant_id = :t AND details ? 'email'"),
        "notifications": one("SELECT count(*) FROM notification_deliveries WHERE tenant_id = :t"),
        "forgotten": one("SELECT count(*) FROM users WHERE tenant_id = :t AND forgotten_at IS NOT NULL"),
        "pending": one("SELECT count(*) FROM users WHERE tenant_id = :t AND mfa_pending_secret IS NOT NULL"),
    }


def test_retention_disabled_is_a_dry_run_that_changes_nothing(db, tenant, aged, monkeypatch):
    monkeypatch.setattr(settings, "RETENTION_ENABLED", False)
    before = _state(db, tenant)
    report = privacy_service.run_retention(db)
    assert report["mode"] == "dry-run" and report["enabled"] is False
    eligible = {name: entry["eligible"] for name, entry in report["categories"].items()}
    assert eligible["audit_ip"] >= 2 and eligible["notifications"] >= 1
    assert eligible["deactivated_users"] >= 1 and eligible["mfa_pending"] >= 1
    assert all(entry["processed"] == 0 for entry in report["categories"].values())
    assert _state(db, tenant) == before                                             # nic se nezměnilo
    assert ops_cli.main(["privacy-retention", "--apply"]) == 1                      # --apply bez RETENTION_ENABLED odmítnuto
    assert ops_cli.main(["privacy-retention"]) == 0                                 # výchozí režim CLI je dry-run
    assert _state(db, tenant) == before
    assert report["never_deleted"] == ["audit_logs (řádky)", "shelf_price_history"]


def test_retention_applies_each_category_only_after_its_period(db, tenant, aged, monkeypatch):
    monkeypatch.setattr(settings, "RETENTION_ENABLED", True)
    before = _state(db, tenant)
    history_before = db.query(ShelfPriceHistory).count()
    report = privacy_service.run_retention(db)
    assert report["mode"] == "apply"
    after = _state(db, tenant)
    # Audit: žádný řádek nezmizel (přibyla jen událost o zapomenutí); staré řádky přišly o IP a e-mail, čerstvé ne.
    assert after["audit_rows"] == before["audit_rows"] + 1
    stale = db.execute(text(
        "SELECT count(*) FROM audit_logs WHERE tenant_id = :t AND \"timestamp\" < now() - interval '180 days' "
        "AND (ip_address IS NOT NULL OR details ? 'email')"), {"t": tenant.id}).scalar()
    assert stale == 0 and after["audit_with_ip"] >= 1
    removed = db.execute(text(
        "SELECT count(*) FROM audit_logs WHERE tenant_id = :t AND details ->> 'email_removed' = 'true'"), {"t": tenant.id}).scalar()
    assert removed == 1
    # Notifikace: jen uzavřená a starší než 90 dní; čekající (PENDING) i čerstvá zůstávají.
    assert after["notifications"] == before["notifications"] - 1
    # Účty: jen neaktivní déle než 365 dní; nedávno deaktivovaný zůstává.
    db.expire_all()
    assert db.get(User, aged.old).forgotten_at is not None and db.get(User, aged.recent).forgotten_at is None
    assert db.get(User, aged.old).email == privacy_service.pseudonym_of(aged.old)[1]
    assert _security(db, tenant, "USER_FORGOTTEN")[0].details["reason"] == "retention"
    # Nedokončený zápis MFA starší než den je pryč.
    assert db.get(User, aged.pending).mfa_pending_secret is None
    assert db.query(ShelfPriceHistory).count() == history_before                    # důkazní data se nemažou
    processed = {name: entry["processed"] for name, entry in report["categories"].items()}
    # Úloha je globální (všechny tenanty) — počty proto ">="; přesný dopad na TENTO tenant hlídají kontroly výše.
    assert processed["audit_ip"] >= 2 and processed["notifications"] >= 1
    assert processed["deactivated_users"] >= 1 and processed["mfa_pending"] >= 1
    # Druhý běh už nemá co dělat.
    again = privacy_service.run_retention(db)
    assert all(entry["processed"] == 0 for entry in again["categories"].values())


def test_retention_works_in_bounded_batches_and_zero_days_disables_a_category(db, tenant, aged, monkeypatch):
    monkeypatch.setattr(settings, "RETENTION_ENABLED", True)
    monkeypatch.setattr(settings, "RETENTION_BATCH_SIZE", 1)
    monkeypatch.setattr(settings, "RETENTION_MAX_BATCHES", 1)
    monkeypatch.setattr(settings, "RETENTION_DEACTIVATED_USER_DAYS", 0)             # kategorie vypnutá lhůtou 0
    first = privacy_service.run_retention(db)
    assert first["categories"]["audit_ip"]["eligible"] >= 2 and first["categories"]["audit_ip"]["processed"] == 1   # jedna dávka
    assert first["categories"]["deactivated_users"] == {"days": 0, "eligible": 0, "processed": 0}
    second = privacy_service.run_retention(db)
    assert second["categories"]["audit_ip"]["processed"] == 1                       # zbytek vzal další běh
    db.expire_all()
    assert db.get(User, aged.old).forgotten_at is None


def test_audit_anonymization_keeps_the_substance_of_every_row(db, tenant, aged):
    """Anonymizační funkce mění jen IP a e-mail — kdo, co, kdy a výsledek zůstává a žádný řádek nezmizí."""
    def rows():
        return db.execute(text(
            "SELECT id, action::text, user_id, \"timestamp\", success, entity_type, entity_id, category, event_code "
            "FROM audit_logs WHERE tenant_id = :t ORDER BY id"), {"t": tenant.id}).all()

    before = rows()
    changed = db.execute(text("SELECT esl_audit_anonymize(now() - interval '180 days', 1000)")).scalar()
    db.commit()
    assert changed >= 2 and rows() == before


def test_retention_task_is_scheduled_daily_and_reports_counts(db, tenant, aged, monkeypatch):
    from app import worker

    monkeypatch.setattr(settings, "RETENTION_ENABLED", False)
    entry = worker.build_beat_schedule("production", False)["apply-privacy-retention-daily"]
    assert entry["task"] == "app.worker.apply_privacy_retention"
    result = worker.apply_privacy_retention_task()
    assert result["mode"] == "dry-run" and set(result["categories"]) == {
        "audit_ip", "notifications", "mfa_pending", "deactivated_users", "refresh_sessions"}


# ================================================================================================ produkční konfigurace

def _production(**overrides) -> list[str]:
    strong = dict(
        ENVIRONMENT="production", DEBUG=False, JWT_SECRET_KEY="k9Qz" * 16, CORS_ORIGINS=[], ENABLE_API_DOCS=None,
        DATABASE_URL="postgresql+psycopg2://esl_app:Tr0ub4dor-Xk29-Lm77-Qp41@db:5432/esl_management",
        REDIS_URL="redis://:Rd-9f2k-Lm31-Zq88-Vb07@redis:6379/0",
        CELERY_BROKER_URL="redis://:Rd-9f2k-Lm31-Zq88-Vb07@redis:6379/0",
        CELERY_RESULT_BACKEND="redis://:Rd-9f2k-Lm31-Zq88-Vb07@redis:6379/1",
        INTEGRATION_ENCRYPTION_KEY="AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8",
        MFA_REQUIRED_FOR_ADMINS=True, RETENTION_ENABLED=True,
    )
    return validate_production_config(Settings(_env_file=None, **{**strong, **overrides}))


def test_production_start_lists_every_problem_at_once():
    assert _production() == []
    problems = _production(
        JWT_SECRET_KEY="CHANGE_ME_IN_PRODUCTION", INTEGRATION_ENCRYPTION_KEY="", DEBUG=True, ENABLE_API_DOCS=True,
        CORS_ORIGINS=["*"], RETENTION_ENABLED=False, MFA_REQUIRED_FOR_ADMINS=False, ACCESS_TOKEN_EXPIRE_MINUTES=600,
        DATABASE_URL="postgresql+psycopg2://esl:esl@db:5432/esl_management")
    for expected in ("JWT_SECRET_KEY", "INTEGRATION_ENCRYPTION_KEY", "DEBUG", "ENABLE_API_DOCS", "CORS", "RETENTION_ENABLED",
                     "MFA_REQUIRED_FOR_ADMINS", "ACCESS_TOKEN_EXPIRE_MINUTES", "DATABASE_URL"):
        assert any(expected in problem for problem in problems), (expected, problems)
    assert len(problems) >= 9                                                       # všechny najednou, ne jen první


def test_each_new_production_requirement_is_checked_on_its_own():
    assert any("RETENTION_ENABLED" in p for p in _production(RETENTION_ENABLED=False))
    assert any("MFA_REQUIRED_FOR_ADMINS" in p for p in _production(MFA_REQUIRED_FOR_ADMINS=False))
    assert any("ACCESS_TOKEN_EXPIRE_MINUTES" in p for p in _production(ACCESS_TOKEN_EXPIRE_MINUTES=120))
    assert _production(ACCESS_TOKEN_EXPIRE_MINUTES=15) == []
