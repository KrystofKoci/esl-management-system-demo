"""
SEC-PROD-3: server-side refresh sessions (rotace, reuse detection, logout, logout-all),
změna hesla, admin reset, password policy a invalidace sessions.
"""
import logging
import threading
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient
import jwt
from sqlalchemy import text

from app.core.config import settings
from app.core.password_policy import PasswordPolicyError, validate_password
from app.core.security import create_refresh_token, decode_token, hash_password
from app.main import app
from app.models.audit import AuditAction, AuditLog
from app.models.auth import RefreshSession, Role, User
from app.models.tenant import Tenant
from app.services.session_service import jti_hash

client = TestClient(app)
PASSWORD = "test1234"          # heslo admin_user fixture (conftest) — login neřeší policy
NEW_PASSWORD = "Nove-Heslo-2026-bezpecne"


def _login(tenant, email, password=PASSWORD):
    return client.post("/api/auth/login", json={"tenant_slug": tenant.slug, "email": email, "password": password})


def _tokens(tenant, user, password=PASSWORD) -> dict:
    r = _login(tenant, user.email, password)
    assert r.status_code == 200, r.text
    return r.json()


def _refresh(token):
    return client.post("/api/auth/refresh", json={"refresh_token": token})


def _bearer(access):
    return {"Authorization": f"Bearer {access}"}


def _plain_user(db, tenant, email="viewer@test.local", password=NEW_PASSWORD) -> User:
    role = db.query(Role).filter(Role.tenant_id == tenant.id, Role.name == "READ_ONLY").first()
    if role is None:
        role = Role(tenant_id=tenant.id, name="READ_ONLY")
        db.add(role)
        db.commit()
    user = User(tenant_id=tenant.id, email=email, hashed_password=hash_password(password),
                full_name="Viewer", role_id=role.id, is_active=True)
    db.add(user)
    db.commit()
    db.refresh(user)
    return user


def _sessions(db, user) -> list[RefreshSession]:
    db.expire_all()
    return db.query(RefreshSession).filter(RefreshSession.user_id == user.id).order_by(RefreshSession.created_at).all()


# =============================================================================== sessions
def test_login_creates_session_and_tokens_carry_sid_and_jti(db, tenant, admin_user):
    t = _tokens(tenant, admin_user)
    refresh_claims, access_claims = decode_token(t["refresh_token"]), decode_token(t["access_token"])
    (session,) = _sessions(db, admin_user)
    assert refresh_claims["sid"] == str(session.id) == access_claims["sid"]
    assert refresh_claims["jti"] and session.current_jti_hash == jti_hash(refresh_claims["jti"])
    assert session.revoked_at is None and session.tenant_id == tenant.id and session.expires_at > datetime.now(timezone.utc)
    assert t["must_change_password"] is False


def test_refresh_rotates_and_old_token_is_rejected(db, tenant, admin_user):
    first = _tokens(tenant, admin_user)["refresh_token"]
    r = _refresh(first)
    assert r.status_code == 200
    second = r.json()["refresh_token"]
    assert second != first and decode_token(second)["jti"] != decode_token(first)["jti"]
    assert decode_token(second)["sid"] == decode_token(first)["sid"]
    (session,) = _sessions(db, admin_user)
    assert session.rotation_count == 1
    # Starý token po rotaci neplatí.
    assert _refresh(first).status_code == 401


def test_reuse_of_rotated_token_revokes_whole_family(db, tenant, admin_user):
    first = _tokens(tenant, admin_user)["refresh_token"]
    rotated = _refresh(first).json()
    assert _refresh(first).status_code == 401                       # reuse
    assert _refresh(rotated["refresh_token"]).status_code == 401    # i aktuální token family je mrtvý
    assert client.get("/api/auth/me", headers=_bearer(rotated["access_token"])).status_code == 401
    (session,) = _sessions(db, admin_user)
    assert session.revoked_at is not None and session.revocation_reason == "reuse_detected"
    audit = db.query(AuditLog).filter(AuditLog.tenant_id == tenant.id,
                                      AuditLog.action == AuditAction.REFRESH_TOKEN_REUSE_DETECTED).all()
    assert len(audit) == 1 and audit[0].user_id == admin_user.id


def test_parallel_refresh_cannot_create_two_valid_branches(db, tenant, admin_user):
    token = _tokens(tenant, admin_user)["refresh_token"]
    barrier = threading.Barrier(2)
    results = []

    def worker():
        local = TestClient(app)
        barrier.wait()
        results.append(local.post("/api/auth/refresh", json={"refresh_token": token}))

    threads = [threading.Thread(target=worker) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    statuses = sorted(r.status_code for r in results)
    assert statuses == [200, 401]
    winner = next(r for r in results if r.status_code == 200).json()["refresh_token"]
    # Druhý request = reuse -> family revokovaná -> ani "vítězná" větev dál nepokračuje.
    assert _refresh(winner).status_code == 401
    valid = [s for s in _sessions(db, admin_user) if s.revoked_at is None]
    assert valid == []


def test_logout_revokes_session_and_is_idempotent(db, tenant, admin_user):
    t = _tokens(tenant, admin_user)
    r = client.post("/api/auth/logout", json={"refresh_token": t["refresh_token"]})
    assert r.status_code == 200 and r.json() == {"detail": "Odhlášeno"}
    assert _refresh(t["refresh_token"]).status_code == 401
    assert client.get("/api/auth/me", headers=_bearer(t["access_token"])).status_code == 401
    # Idempotentní a bez oracle: opakovaný, neplatný i chybějící token -> stejná odpověď.
    for body in ({"refresh_token": t["refresh_token"]}, {"refresh_token": "garbage"}, {}, None):
        rr = client.post("/api/auth/logout", json=body) if body is not None else client.post("/api/auth/logout")
        assert rr.status_code == 200 and rr.json() == {"detail": "Odhlášeno"}
    logouts = db.query(AuditLog).filter(AuditLog.tenant_id == tenant.id, AuditLog.action == AuditAction.LOGOUT).all()
    assert len(logouts) == 1
    (session,) = _sessions(db, admin_user)
    assert session.revocation_reason == "logout"


def test_logout_does_not_touch_other_sessions(db, tenant, admin_user):
    a, b = _tokens(tenant, admin_user), _tokens(tenant, admin_user)
    client.post("/api/auth/logout", json={"refresh_token": a["refresh_token"]})
    assert _refresh(b["refresh_token"]).status_code == 200


def test_logout_all_revokes_every_session(db, tenant, admin_user):
    a, b, c = (_tokens(tenant, admin_user) for _ in range(3))
    r = client.post("/api/auth/logout-all", headers=_bearer(a["access_token"]))
    assert r.status_code == 200 and r.json()["sessions_revoked"] == 3
    for t in (a, b, c):
        assert _refresh(t["refresh_token"]).status_code == 401
        assert client.get("/api/auth/me", headers=_bearer(t["access_token"])).status_code == 401


def test_inactive_user_cannot_refresh(db, tenant, admin_user):
    other = _plain_user(db, tenant)
    t = _tokens(tenant, other, NEW_PASSWORD)
    # Přímo v DB (bez revokace) — refresh stejně selže a session se revokuje.
    other.is_active = False
    db.commit()
    assert _refresh(t["refresh_token"]).status_code == 401
    assert _sessions(db, other)[0].revocation_reason == "user_inactive"


def test_deactivation_via_api_revokes_sessions(db, tenant, admin_user):
    other = _plain_user(db, tenant)
    t = _tokens(tenant, other, NEW_PASSWORD)
    admin = _tokens(tenant, admin_user)
    r = client.patch(f"/api/users/{other.id}", headers=_bearer(admin["access_token"]), json={"is_active": False})
    assert r.status_code == 200
    assert all(s.revocation_reason == "user_deactivated" for s in _sessions(db, other))
    # Reaktivace staré sessions neobnoví.
    client.patch(f"/api/users/{other.id}", headers=_bearer(admin["access_token"]), json={"is_active": True})
    assert _refresh(t["refresh_token"]).status_code == 401


def test_role_change_applies_immediately_without_logout(db, tenant, admin_user, tenant_admin_role):
    other = _plain_user(db, tenant)
    t = _tokens(tenant, other, NEW_PASSWORD)
    assert client.get("/api/users", headers=_bearer(t["access_token"])).status_code == 403
    other.role_id = tenant_admin_role.id
    db.commit()
    # Stejný access token, nová role z DB -> okamžitě povoleno; session dál platí.
    assert client.get("/api/users", headers=_bearer(t["access_token"])).status_code == 200
    assert _refresh(t["refresh_token"]).status_code == 200


def test_cross_tenant_session_misuse_fails(db, tenant, admin_user):
    t = _tokens(tenant, admin_user)
    claims = decode_token(t["refresh_token"])
    other_tenant = Tenant(name="Other", slug=f"other-{uuid.uuid4().hex[:8]}")
    db.add(other_tenant)
    db.commit()
    victim_role = Role(tenant_id=other_tenant.id, name="READ_ONLY")
    db.add(victim_role)
    db.commit()
    victim = User(tenant_id=other_tenant.id, email="victim@test.local", hashed_password=hash_password(NEW_PASSWORD),
                  role_id=victim_role.id, is_active=True)
    db.add(victim)
    db.commit()
    # Platně podepsaný token s cizím subjektem a sid session tenantu A.
    forged = create_refresh_token(str(victim.id), str(other_tenant.id), sid=claims["sid"], jti=claims["jti"])
    assert _refresh(forged).status_code == 401
    # Session tenantu A tím nebyla zneužita ani poškozena.
    assert _refresh(t["refresh_token"]).status_code == 200


def test_malformed_expired_and_legacy_tokens_fail(tenant, admin_user):
    t = _tokens(tenant, admin_user)
    claims = decode_token(t["refresh_token"])
    expired = jwt.encode({**claims, "exp": datetime.now(timezone.utc) - timedelta(seconds=5)},
                         settings.JWT_SECRET_KEY, algorithm=settings.JWT_ALGORITHM)
    legacy = create_refresh_token(str(admin_user.id), str(tenant.id))  # bez sid/jti (před SEC-PROD-3)
    for token in ("not-a-jwt", t["access_token"], expired, legacy, t["refresh_token"] + "x"):
        assert _refresh(token).status_code == 401, token[:20]


def test_no_raw_refresh_token_in_db_logs_or_audit(db, tenant, admin_user):
    handler_records = []

    class H(logging.Handler):
        def emit(self, record):
            handler_records.append(f"{record.getMessage()} {record.__dict__}")

    h = H()
    logging.getLogger("app.security").addHandler(h)
    try:
        t = _tokens(tenant, admin_user)
        rotated = _refresh(t["refresh_token"]).json()
        _refresh(t["refresh_token"])  # reuse -> audit + log
        client.post("/api/auth/logout", json={"refresh_token": rotated["refresh_token"]})
    finally:
        logging.getLogger("app.security").removeHandler(h)
    raw_values = [t["refresh_token"], rotated["refresh_token"], decode_token(t["refresh_token"])["jti"],
                  decode_token(rotated["refresh_token"])["jti"]]
    rows = db.execute(text("SELECT row_to_json(r)::text FROM refresh_sessions r WHERE user_id = :u"),
                      {"u": admin_user.id}).scalars().all()
    audit = [f"{a.details} {a.old_value} {a.new_value}" for a in db.query(AuditLog).filter(AuditLog.tenant_id == tenant.id)]
    haystack = "\n".join(list(rows) + audit + handler_records)
    for raw in raw_values:
        assert raw not in haystack


def test_refresh_rate_limit_still_applies(tenant, admin_user, monkeypatch):
    monkeypatch.setattr(settings, "REFRESH_RATE_LIMIT_IP_FAILED_MAX", 2)
    t = _tokens(tenant, admin_user)
    for _ in range(2):
        assert _refresh("garbage").status_code == 401
    assert _refresh(t["refresh_token"]).status_code == 429


# =============================================================================== password change
def test_change_password_success_revokes_all_sessions(db, tenant, admin_user):
    a, b = _tokens(tenant, admin_user), _tokens(tenant, admin_user)
    r = client.post("/api/auth/change-password", headers=_bearer(a["access_token"]),
                    json={"current_password": PASSWORD, "new_password": NEW_PASSWORD})
    assert r.status_code == 200 and r.json()["sessions_revoked"] == 2
    for t in (a, b):
        assert _refresh(t["refresh_token"]).status_code == 401
        assert client.get("/api/auth/me", headers=_bearer(t["access_token"])).status_code == 401
    assert _login(tenant, admin_user.email, PASSWORD).status_code == 401
    assert _login(tenant, admin_user.email, NEW_PASSWORD).status_code == 200
    audit = db.query(AuditLog).filter(AuditLog.tenant_id == tenant.id, AuditLog.action == AuditAction.PASSWORD_CHANGED).one()
    db.refresh(admin_user)
    dump = f"{audit.details} {audit.old_value} {audit.new_value}"
    assert PASSWORD not in dump and NEW_PASSWORD not in dump and admin_user.hashed_password not in dump


@pytest.mark.parametrize("new_password,status", [
    ("short-pw", 422),                    # < 12 znaků
    ("ž" * 37, 422),                      # 37 znaků, ale 74 bajtů UTF-8 > 72 (bcrypt)
    ("a" * 73, 422),                      # 73 bajtů
    (PASSWORD + "-and-more", 200),        # platné
])
def test_change_password_policy(tenant, admin_user, new_password, status):
    t = _tokens(tenant, admin_user)
    r = client.post("/api/auth/change-password", headers=_bearer(t["access_token"]),
                    json={"current_password": PASSWORD, "new_password": new_password})
    assert r.status_code == status, r.text


def test_change_password_wrong_current_and_same_password(db, tenant, admin_user):
    user = _plain_user(db, tenant)
    t = _tokens(tenant, user, NEW_PASSWORD)
    wrong = client.post("/api/auth/change-password", headers=_bearer(t["access_token"]),
                        json={"current_password": "totally-wrong-1", "new_password": "Another-Valid-Pass-1"})
    assert wrong.status_code == 400 and "heslo" in wrong.json()["detail"].lower()
    same = client.post("/api/auth/change-password", headers=_bearer(t["access_token"]),
                       json={"current_password": NEW_PASSWORD, "new_password": NEW_PASSWORD})
    assert same.status_code == 422
    assert _refresh(t["refresh_token"]).status_code == 200  # neúspěch sessions nerevokuje


def test_change_password_attempts_are_rate_limited(db, tenant, admin_user):
    t = _tokens(tenant, admin_user)
    codes = [client.post("/api/auth/change-password", headers=_bearer(t["access_token"]),
                         json={"current_password": f"wrong-{i}-xxxxxx", "new_password": NEW_PASSWORD}).status_code
             for i in range(6)]
    assert codes == [400] * 5 + [429]


# =============================================================================== admin reset
def test_admin_reset_forces_password_change_and_revokes_sessions(db, tenant, admin_user):
    user = _plain_user(db, tenant)
    victim_tokens = _tokens(tenant, user, NEW_PASSWORD)
    admin = _tokens(tenant, admin_user)
    r = client.post(f"/api/users/{user.id}/reset-password", headers=_bearer(admin["access_token"]))
    assert r.status_code == 200 and r.headers["cache-control"] == "no-store"
    temp = r.json()["temporary_password"]
    validate_password(temp)
    assert r.json()["sessions_revoked"] == 1
    assert _refresh(victim_tokens["refresh_token"]).status_code == 401
    assert _login(tenant, user.email, NEW_PASSWORD).status_code == 401

    forced = _tokens(tenant, user, temp)
    assert forced["must_change_password"] is True
    me = client.get("/api/auth/me", headers=_bearer(forced["access_token"]))
    assert me.status_code == 200 and me.json()["must_change_password"] is True
    assert client.get("/api/products", headers=_bearer(forced["access_token"])).status_code == 403
    done = client.post("/api/auth/change-password", headers=_bearer(forced["access_token"]),
                       json={"current_password": temp, "new_password": "Uplne-Nove-Heslo-77"})
    assert done.status_code == 200
    fresh = _tokens(tenant, user, "Uplne-Nove-Heslo-77")
    assert fresh["must_change_password"] is False
    assert client.get("/api/products", headers=_bearer(fresh["access_token"])).status_code == 200

    audit = db.query(AuditLog).filter(AuditLog.tenant_id == tenant.id, AuditLog.action == AuditAction.PASSWORD_RESET).one()
    db.refresh(user)
    dump = f"{audit.details} {audit.old_value} {audit.new_value}"
    assert temp not in dump and user.hashed_password not in dump and audit.entity_id == str(user.id)


def test_admin_reset_cross_tenant_404_and_permission_403(db, tenant, admin_user):
    user = _plain_user(db, tenant)
    viewer = _tokens(tenant, user, NEW_PASSWORD)
    assert client.post(f"/api/users/{admin_user.id}/reset-password",
                       headers=_bearer(viewer["access_token"])).status_code == 403

    other_tenant = Tenant(name="Other2", slug=f"other2-{uuid.uuid4().hex[:8]}")
    db.add(other_tenant)
    db.commit()
    role = Role(tenant_id=other_tenant.id, name="TENANT_ADMIN")
    db.add(role)
    db.commit()
    other_admin = User(tenant_id=other_tenant.id, email="admin2@test.local", hashed_password=hash_password(NEW_PASSWORD),
                       role_id=role.id, is_active=True)
    db.add(other_admin)
    db.commit()
    foreign = _tokens(other_tenant, other_admin, NEW_PASSWORD)
    r = client.post(f"/api/users/{user.id}/reset-password", headers=_bearer(foreign["access_token"]))
    assert r.status_code == 404
    assert _refresh(viewer["refresh_token"]).status_code == 200  # cizí tenant nic nerevokoval


def test_admin_cannot_reset_own_password(tenant, admin_user):
    admin = _tokens(tenant, admin_user)
    r = client.post(f"/api/users/{admin_user.id}/reset-password", headers=_bearer(admin["access_token"]))
    assert r.status_code == 400


# =============================================================================== password policy
@pytest.mark.parametrize("password,ok", [
    # 8A-2B-12A: hranice délky se zkouší na NEtriviálních heslech — jeden znak pořád dokola je nově běžné heslo.
    ("Kx7-pLm2-Qz", False), ("Kx7-pLm2-Qz9", True), ("Kx7-pLm2" * 9, True), ("Kx7-pLm2" * 9 + "x", False),
    ("éíáýžřčš" * 4 + "éíáý", True), ("éíáýžřčš" * 4 + "éíáýž", False), ("            ", False), ("abc\x00defghijkl", False),
    ("x" * 12, False), ("Password123456", False), ("heslo1234567", False), ("123456789012", False),
])
def test_password_policy_bytes_and_length(password, ok):
    if ok:
        assert validate_password(password) == password
    else:
        with pytest.raises(PasswordPolicyError):
            validate_password(password)


def test_user_create_uses_policy(db, tenant, admin_user):
    admin = _tokens(tenant, admin_user)
    roles = client.get("/api/roles", headers=_bearer(admin["access_token"])).json()
    body = {"email": f"n.{uuid.uuid4().hex[:6]}@example.com", "role_id": roles[0]["id"]}
    assert client.post("/api/users", headers=_bearer(admin["access_token"]), json={**body, "password": "Short-123"}).status_code == 422
    assert client.post("/api/users", headers=_bearer(admin["access_token"]), json={**body, "password": "a" * 73}).status_code == 422
    assert client.post("/api/users", headers=_bearer(admin["access_token"]), json={**body, "password": "Dlouhe-Heslo-1234"}).status_code == 201


def test_production_seed_uses_same_policy(monkeypatch):
    from app.seed import ProductionSeedRefused, _production_seed_admin_password
    monkeypatch.setenv("ESL_SEED_ALLOW_PRODUCTION", "true")
    for bad in ("short-pw", "a" * 73, "ž" * 40, "ChangeMe123!"):
        monkeypatch.setenv("ESL_SEED_ADMIN_PASSWORD", bad)
        with pytest.raises(ProductionSeedRefused):
            _production_seed_admin_password()
    monkeypatch.setenv("ESL_SEED_ADMIN_PASSWORD", "Silne-Produkcni-Heslo-2026")
    assert _production_seed_admin_password() == "Silne-Produkcni-Heslo-2026"
