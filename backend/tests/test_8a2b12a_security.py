"""
8A-2B-12A: přihlášení (hádání hesel, MFA), bezpečnostní události, hlavičky a limity API.
Refresh rotaci, opakované použití refresh tokenu a odhlášení pokrývá tests/test_sec_prod_3.py (beze změny chování).
"""
import io
import json
import logging
import time

import pyotp
import pytest
from fastapi.testclient import TestClient

from app.core import login_guard
from app.core import rate_limit as rl
from app.core.config import settings
from app.core.logging_config import JsonFormatter
from app.main import app
from app.models.audit import AuditLog
from app.models.auth import MfaBackupCode, User
from app.services import mfa_service, security_events
from test_sec_prod_3 import NEW_PASSWORD, PASSWORD, _bearer, _login, _plain_user

client = TestClient(app, raise_server_exceptions=False)


@pytest.fixture()
def mfa_required(monkeypatch):
    monkeypatch.setattr(settings, "MFA_REQUIRED_FOR_ADMINS", True)


@pytest.fixture()
def siem():
    """Zachytí řádky proudu pro SIEM přesně tak, jak odcházejí (JSON lines)."""
    stream, logger = io.StringIO(), logging.getLogger("security.event")
    handler = logging.StreamHandler(stream)
    handler.setFormatter(JsonFormatter())
    previous = logger.level
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    yield lambda: [json.loads(line) for line in stream.getvalue().splitlines() if line.strip()]
    logger.removeHandler(handler)
    logger.setLevel(previous)


def _events(db, tenant, code: str | None = None) -> list[AuditLog]:
    db.rollback()
    query = db.query(AuditLog).filter(AuditLog.tenant_id == tenant.id, AuditLog.category == "SECURITY")
    if code:
        query = query.filter(AuditLog.event_code == code)
    return query.order_by(AuditLog.timestamp).populate_existing().all()


def _post(path: str, **body):
    return client.post(path, json=body)


def _enroll(tenant, user) -> tuple[str, list[str], dict]:
    """Projde povinný zápis MFA při přihlášení. Vrací (tajemství, záložní kódy, tokeny)."""
    step = _login(tenant, user.email).json()
    assert step["mfa_required"] and step["mfa_enrollment_required"] and "access_token" not in step
    started = _post("/api/auth/login/mfa/enroll/start", mfa_token=step["mfa_token"])
    assert started.status_code == 200 and started.headers["cache-control"] == "no-store"
    secret = started.json()["secret"]
    assert started.json()["otpauth_uri"].startswith("otpauth://totp/") and len(started.json()["qr_png_base64"]) > 200
    done = _post("/api/auth/login/mfa/enroll/confirm", mfa_token=step["mfa_token"], code=pyotp.TOTP(secret).now())
    assert done.status_code == 200, done.text
    return secret, done.json()["backup_codes"], done.json()


def _next_code(secret: str) -> str:
    """Kód DALŠÍHO časového kroku (v toleranci ±1) — kód aktuálního kroku už spotřeboval zápis / předchozí přihlášení."""
    return pyotp.TOTP(secret).at(time.time() + 30)


# ================================================================================================ MFA

def test_admin_without_mfa_gets_no_tokens_until_enrolled(db, tenant, admin_user, mfa_required, siem):
    step = _login(tenant, admin_user.email)
    assert step.status_code == 200 and set(step.json()) == {"must_change_password", "mfa_required", "mfa_enrollment_required", "mfa_token"}
    assert client.get("/api/auth/me", headers=_bearer(step.json()["mfa_token"])).status_code == 401      # mezikrok není access token
    assert _post("/api/auth/login/mfa/verify", mfa_token=step.json()["mfa_token"], code="123456").status_code == 401   # špatný účel
    secret, codes, tokens = _enroll(tenant, admin_user)
    assert len(codes) == 10 and len(set(codes)) == 10 and all(len(code) == 11 and code[5] == "-" for code in codes)
    assert client.get("/api/auth/me", headers=_bearer(tokens["access_token"])).status_code == 200
    db.refresh(admin_user)
    assert admin_user.mfa_enabled and admin_user.mfa_secret and admin_user.mfa_pending_secret is None
    stored = {row.code_hash for row in db.query(MfaBackupCode).filter(MfaBackupCode.user_id == admin_user.id)}
    assert len(stored) == 10 and not stored & set(codes) and all(len(value) == 64 for value in stored)    # jen hash
    assert [event.event_code for event in _events(db, tenant, "MFA_ENROLLED")] == ["MFA_ENROLLED"]
    # Tajemství ani záložní kódy nejsou v auditu ani v proudu pro SIEM.
    haystack = json.dumps(siem(), ensure_ascii=False) + json.dumps([e.details for e in _events(db, tenant)], ensure_ascii=False)
    assert secret not in haystack and not any(code in haystack for code in codes)
    assert _post("/api/auth/login/mfa/enroll/start", mfa_token=step.json()["mfa_token"]).status_code == 401   # zápis už proběhl


def test_login_with_totp_wrong_code_replay_and_backup_code_once(db, tenant, admin_user, mfa_required):
    secret, codes, _tokens = _enroll(tenant, admin_user)
    step = _login(tenant, admin_user.email).json()
    assert step["mfa_required"] and not step.get("mfa_enrollment_required") and "access_token" not in step
    wrong = _post("/api/auth/login/mfa/verify", mfa_token=step["mfa_token"], code="000000")
    assert wrong.status_code == 401 and "access_token" not in wrong.json()
    code = _next_code(secret)
    good = _post("/api/auth/login/mfa/verify", mfa_token=step["mfa_token"], code=code)
    assert good.status_code == 200 and good.json()["access_token"] and good.json()["refresh_token"]
    # Tentýž kód podruhé neprojde (přehrání odposlechnutého kódu).
    again = _login(tenant, admin_user.email).json()
    assert _post("/api/auth/login/mfa/verify", mfa_token=again["mfa_token"], code=code).status_code == 401
    # Záložní kód: jednou ano, podruhé ne.
    assert _post("/api/auth/login/mfa/verify", mfa_token=again["mfa_token"], code=codes[0]).status_code == 200
    third = _login(tenant, admin_user.email).json()
    assert _post("/api/auth/login/mfa/verify", mfa_token=third["mfa_token"], code=codes[0]).status_code == 401
    assert _post("/api/auth/login/mfa/verify", mfa_token=third["mfa_token"], code=codes[1].lower().replace("-", "")).status_code == 200
    kinds = [event.event_code for event in _events(db, tenant)]
    assert kinds.count("MFA_FAILED") == 3 and kinds.count("MFA_BACKUP_CODE_USED") == 2
    used = _events(db, tenant, "MFA_BACKUP_CODE_USED")
    assert [event.details["backup_codes_left"] for event in used] == [9, 8]
    logins = db.query(AuditLog).filter(AuditLog.tenant_id == tenant.id, AuditLog.event_code == "LOGIN").all()
    assert sorted(entry.details["mfa"] for entry in logins) == ["backup", "backup", "enrolled", "totp"]


def test_mfa_attempts_are_limited_and_failures_are_events(db, tenant, admin_user, mfa_required, monkeypatch):
    monkeypatch.setattr(settings, "MFA_MAX_ATTEMPTS", 3)
    secret, _codes, _tokens = _enroll(tenant, admin_user)
    step = _login(tenant, admin_user.email).json()
    statuses = [_post("/api/auth/login/mfa/verify", mfa_token=step["mfa_token"], code="111111").status_code for _ in range(4)]
    assert statuses == [401, 401, 401, 429]
    blocked = _post("/api/auth/login/mfa/verify", mfa_token=step["mfa_token"], code=_next_code(secret))    # i správný kód čeká
    assert blocked.status_code == 429 and int(blocked.headers["retry-after"]) >= 1
    reasons = [event.details["reason"] for event in _events(db, tenant, "MFA_FAILED")]
    assert reasons == ["invalid", "invalid", "invalid", "rate_limited", "rate_limited"]


def test_mfa_is_optional_for_other_roles_and_admin_cannot_disable_it(db, tenant, admin_user, mfa_required):
    viewer = _plain_user(db, tenant)
    tokens = _login(tenant, viewer.email, NEW_PASSWORD).json()
    assert tokens["access_token"] and not tokens.get("mfa_required")                 # bez MFA rovnou tokeny
    headers = _bearer(tokens["access_token"])
    assert client.get("/api/auth/mfa", headers=headers).json() == {"enabled": False, "required": False, "enrolled_at": None, "backup_codes_left": 0}
    secret = client.post("/api/auth/mfa/setup/start", headers=headers).json()["secret"]
    assert client.post("/api/auth/mfa/setup/confirm", headers=headers, json={"code": "000000"}).status_code == 400
    confirmed = client.post("/api/auth/mfa/setup/confirm", headers=headers, json={"code": pyotp.TOTP(secret).now()})
    assert confirmed.status_code == 200 and len(confirmed.json()["backup_codes"]) == 10
    step = _login(tenant, viewer.email, NEW_PASSWORD).json()
    assert step["mfa_required"] and "access_token" not in step                       # od teď je druhý faktor nutný
    fresh = _post("/api/auth/login/mfa/verify", mfa_token=step["mfa_token"], code=_next_code(secret)).json()
    headers = _bearer(fresh["access_token"])
    bad = client.post("/api/auth/mfa/disable", headers=headers, json={"current_password": "spatne-heslo-1", "code": confirmed.json()["backup_codes"][0]})
    assert bad.status_code == 400
    off = client.post("/api/auth/mfa/disable", headers=headers, json={"current_password": NEW_PASSWORD, "code": confirmed.json()["backup_codes"][0]})
    assert off.status_code == 200 and off.json() == {"enabled": False}
    assert _login(tenant, viewer.email, NEW_PASSWORD).json().get("access_token")
    # Správce (povinné MFA) vypnout nesmí.
    _secret, codes, admin_tokens = _enroll(tenant, admin_user)
    refused = client.post("/api/auth/mfa/disable", headers=_bearer(admin_tokens["access_token"]), json={"current_password": PASSWORD, "code": codes[0]})
    assert refused.status_code == 403
    assert [e.event_code for e in _events(db, tenant) if e.event_code.startswith("MFA_")].count("MFA_DISABLED") == 1


def test_admin_resets_mfa_of_a_user_and_enrollment_is_required_again(db, tenant, admin_user, tenant_admin_role, mfa_required):
    from app.core.security import hash_password
    second = User(tenant_id=tenant.id, email="second-admin@test.local", hashed_password=hash_password(PASSWORD),
                  full_name="Second", role_id=tenant_admin_role.id, is_active=True)
    db.add(second)
    db.commit()
    _secret, _codes, admin_tokens = _enroll(tenant, admin_user)
    _enroll(tenant, second)
    headers = _bearer(admin_tokens["access_token"])
    assert client.post(f"/api/users/{admin_user.id}/mfa/reset", headers=headers).status_code == 400      # vlastní ne
    done = client.post(f"/api/users/{second.id}/mfa/reset", headers=headers)
    assert done.status_code == 200 and done.json()["mfa_enabled"] is False and done.json()["sessions_revoked"] == 1
    db.refresh(second)
    assert not second.mfa_enabled and second.mfa_secret is None
    assert db.query(MfaBackupCode).filter(MfaBackupCode.user_id == second.id).count() == 0
    assert _login(tenant, second.email).json()["mfa_enrollment_required"] is True
    event = _events(db, tenant, "MFA_RESET")[0]
    assert (event.user_id, event.entity_id, event.details["was_enabled"]) == (admin_user.id, str(second.id), True)


# ================================================================================================ hádání hesel

def test_growing_delay_then_lockout_and_no_account_existence_leak(db, tenant, admin_user, monkeypatch):
    monkeypatch.setattr(settings, "LOGIN_DELAY_BASE_SECONDS", 2.0)

    def attempts(email: str) -> list[tuple[int, str]]:
        seen = []
        for _ in range(4):
            response = _login(tenant, email, "spatne-heslo-123")
            seen.append((response.status_code, response.json()["detail"]))
        return seen

    existing, missing = attempts(admin_user.email), attempts("nikdo@test.local")
    assert existing == missing                                    # stejné stavy i texty pro existující a neexistující účet
    assert [status for status, _ in existing] == [401, 401, 401, 429]          # po 3. neúspěchu se čeká
    waiting = _login(tenant, admin_user.email)                    # i SPRÁVNÉ heslo musí počkat (heslo se neověřuje)
    assert waiting.status_code == 429 and 1 <= int(waiting.headers["retry-after"]) <= 2
    key = rl.account_key(tenant.slug, admin_user.email)
    assert login_guard.check(key).reason == "delay"
    # Zablokování: 5. neúspěch zamkne účet na okno; každé další zablokování za 24 h trvá dvakrát déle.
    assert login_guard.failure(key, settings.LOGIN_RATE_LIMIT_ACCOUNT_MAX).retry_after == settings.LOGIN_RATE_LIMIT_ACCOUNT_WINDOW_SECONDS
    assert login_guard.check(key).reason == "locked"
    assert login_guard.failure(key, settings.LOGIN_RATE_LIMIT_ACCOUNT_MAX).retry_after == 2 * settings.LOGIN_RATE_LIMIT_ACCOUNT_WINDOW_SECONDS
    locked = _login(tenant, admin_user.email)
    assert locked.status_code == 429 and locked.json()["detail"] == waiting.json()["detail"]


def test_fifth_failure_locks_the_account_and_writes_a_security_event(db, tenant, admin_user, siem):
    for _ in range(settings.LOGIN_RATE_LIMIT_ACCOUNT_MAX):
        assert _login(tenant, admin_user.email, "spatne-heslo-123").status_code == 401
    assert _login(tenant, admin_user.email).status_code == 429
    locked = _events(db, tenant, "ACCOUNT_LOCKED")
    assert len(locked) == 1 and locked[0].user_id is None and locked[0].success is False        # bez vazby na účet
    assert locked[0].details["locked_seconds"] == settings.LOGIN_RATE_LIMIT_ACCOUNT_WINDOW_SECONDS
    lines = [line for line in siem() if line["event"] in ("ACCOUNT_LOCKED", "LOGIN_FAILED")]
    assert [line["event"] for line in lines].count("ACCOUNT_LOCKED") == 1 and len(lines) == 6
    assert all(line["category"] == "SECURITY" and line["schema"] == 1 and line["outcome"] == "failure" for line in lines)
    assert "spatne-heslo-123" not in json.dumps(siem())


# ================================================================================================ události

def test_security_events_cover_account_changes_and_never_contain_secrets(db, tenant, admin_user, tenant_admin_role, siem):
    tokens = _login(tenant, admin_user.email).json()
    headers = _bearer(tokens["access_token"])
    viewer = _plain_user(db, tenant)
    assert client.patch(f"/api/users/{viewer.id}", headers=headers, json={"is_active": False}).status_code == 200
    assert client.patch(f"/api/users/{viewer.id}", headers=headers, json={"is_active": True}).status_code == 200
    assert client.patch(f"/api/users/{viewer.id}", headers=headers, json={"role_id": str(tenant_admin_role.id)}).status_code == 200
    reset = client.post(f"/api/users/{viewer.id}/reset-password", headers=headers)
    temporary = reset.json()["temporary_password"]
    changed = client.post("/api/auth/change-password", headers=headers, json={"current_password": PASSWORD, "new_password": NEW_PASSWORD})
    assert changed.status_code == 200
    codes = [event.event_code for event in _events(db, tenant)]
    for expected in ("LOGIN", "USER_DEACTIVATED", "USER_ACTIVATED", "ROLE_CHANGED", "PASSWORD_RESET", "PASSWORD_CHANGED"):
        assert expected in codes, (expected, codes)
    # Filtr kategorie v auditu: bezpečnostní události zvlášť, běžný audit bez nich.
    fresh = _bearer(_login(tenant, admin_user.email, NEW_PASSWORD).json()["access_token"])
    security = client.get("/api/audit", headers=fresh, params={"category": "SECURITY", "limit": 200}).json()
    ordinary = client.get("/api/audit", headers=fresh, params={"category": "AUDIT", "limit": 200}).json()
    assert {row["category"] for row in security} == {"SECURITY"} and "ROLE_CHANGED" in {row["event_code"] for row in security}
    assert all(row["category"] == "AUDIT" and row["event_code"] is None for row in ordinary)
    assert not {row["id"] for row in security} & {row["id"] for row in ordinary}
    assert client.get("/api/audit", headers=fresh, params={"category": "X"}).status_code == 422
    # Žádné heslo, token ani dočasné heslo v auditu ani v proudu pro SIEM.
    haystack = json.dumps(siem(), ensure_ascii=False) + json.dumps(
        [[e.details, e.old_value, e.new_value] for e in db.query(AuditLog).filter(AuditLog.tenant_id == tenant.id)], ensure_ascii=False, default=str)
    for secret in (PASSWORD, NEW_PASSWORD, temporary, tokens["access_token"], tokens["refresh_token"]):
        assert secret not in haystack
    line = next(line for line in siem() if line["event"] == "ROLE_CHANGED")
    assert {"timestamp", "level", "logger", "schema", "category", "event", "outcome", "event_id", "occurred_at", "tenant_id",
            "actor_user_id", "target_type", "target_id", "source_ip", "origin", "details"} <= set(line)
    assert line["logger"] == "security.event" and line["target_id"] == str(viewer.id) and line["actor_user_id"] == str(admin_user.id)


def test_sanitize_drops_secret_looking_keys():
    cleaned = security_events.sanitize({"reason": "x", "password": "p", "mfa_code": "1", "code": "2", "nested": {"refresh_token": "t", "ok": 1},
                                        "backup_codes": ["a"], "backup_codes_left": 3, "credential_ref_secret": "s"})
    assert cleaned == {"reason": "x", "nested": {"ok": 1}, "backup_codes_left": 3}


def test_repeated_forbidden_from_one_account_is_a_security_event(db, tenant, admin_user, monkeypatch):
    monkeypatch.setattr(settings, "FORBIDDEN_ALERT_THRESHOLD", 3)
    viewer = _plain_user(db, tenant)
    headers = _bearer(_login(tenant, viewer.email, NEW_PASSWORD).json()["access_token"])
    for _ in range(5):
        assert client.post("/api/users", headers=headers, json={}).status_code == 403
    events = _events(db, tenant, "REPEATED_FORBIDDEN")
    assert len(events) == 1 and events[0].user_id == viewer.id and events[0].details["count"] == 3     # jednou za okno


# ================================================================================================ hlavičky a limity

def test_security_headers_on_api_responses(db, tenant, admin_user):
    health = client.get("/api/health")
    for response in (health, client.get("/api/auth/me"), _login(tenant, admin_user.email)):
        assert response.headers["x-content-type-options"] == "nosniff"
        assert response.headers["referrer-policy"] == "strict-origin-when-cross-origin"
        assert response.headers["x-frame-options"] == "DENY"
        assert "camera=()" in response.headers["permissions-policy"] and "geolocation=()" in response.headers["permissions-policy"]
        assert response.headers["content-security-policy"] == "default-src 'none'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'"
        assert response.headers["cache-control"] == "no-store"
        assert "strict-transport-security" not in response.headers          # HSTS jen produkční reverse proxy
    assert "content-security-policy" not in client.get("/docs").headers      # dokumentace (jen mimo produkci) potřebuje CDN


def test_request_body_limit_and_error_shape(db, tenant, admin_user, monkeypatch):
    monkeypatch.setattr(settings, "MAX_REQUEST_BODY_BYTES", 2048)
    big = client.post("/api/auth/login", content=b"x" * 4096, headers={"Content-Type": "application/json"})
    assert big.status_code == 413 and big.json() == {"detail": "Požadavek je příliš velký"}
    assert big.headers["x-content-type-options"] == "nosniff" and "x-request-id" in big.headers


def test_unhandled_error_has_no_stack_trace(db, tenant, admin_user, monkeypatch):
    from app.api.routes import auth as auth_routes

    def boom(*_args, **_kwargs):
        raise RuntimeError("interní detail /app/app/secret_path.py selhal")

    monkeypatch.setattr(auth_routes, "verify_password", boom)
    response = _login(tenant, admin_user.email)
    assert response.status_code == 500 and set(response.json()) == {"detail", "request_id"}
    assert response.json()["detail"] == "Internal Server Error" and "secret_path" not in response.text and "Traceback" not in response.text


def test_cors_allows_only_configured_origins():
    allowed = settings.CORS_ORIGINS[0]
    preflight = {"Access-Control-Request-Method": "POST", "Access-Control-Request-Headers": "authorization,content-type"}
    ok = client.options("/api/auth/login", headers={"Origin": allowed, **preflight})
    assert ok.status_code == 200 and ok.headers["access-control-allow-origin"] == allowed
    assert "access-control-allow-credentials" not in ok.headers
    assert "DELETE" in ok.headers["access-control-allow-methods"] and "TRACE" not in ok.headers["access-control-allow-methods"]
    evil = client.options("/api/auth/login", headers={"Origin": "https://evil.example", **preflight})
    assert evil.status_code == 400 and "access-control-allow-origin" not in evil.headers
    assert "access-control-allow-origin" not in client.get("/api/health", headers={"Origin": "https://evil.example"}).headers


def test_inbox_is_rate_limited_per_ip(monkeypatch):
    monkeypatch.setattr(settings, "INBOX_RATE_LIMIT_IP_MAX", 3)
    statuses = [client.post("/api/inbox/00000000-0000-0000-0000-000000000000", content=b"{}").status_code for _ in range(5)]
    assert statuses[:3] == [401, 401, 401] and statuses[3:] == [429, 429]


def test_new_passwords_must_not_be_common(db, tenant, admin_user):
    headers = _bearer(_login(tenant, admin_user.email).json()["access_token"])
    weak = client.post("/api/auth/change-password", headers=headers, json={"current_password": PASSWORD, "new_password": "Password123456"})
    assert weak.status_code == 422 and "běžné" in weak.json()["detail"]
    assert _login(tenant, admin_user.email).status_code == 200                  # stávající (krátké) heslo dál platí


def test_production_refuses_default_or_short_jwt_secret():
    from app.core.production_guard import validate_production_config

    def problems(secret: str) -> list[str]:
        candidate = settings.model_copy(update={"ENVIRONMENT": "production", "JWT_SECRET_KEY": secret})
        return [problem for problem in validate_production_config(candidate) if "JWT" in problem]

    assert problems("CHANGE_ME_IN_PRODUCTION") and problems("short") and not problems("k9" * 24)
    assert settings.model_copy(update={"ENVIRONMENT": "production", "ENABLE_API_DOCS": None}).api_docs_enabled is False
