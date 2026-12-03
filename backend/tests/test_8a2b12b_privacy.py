"""
8A-2B-12B: GDPR nástroje (retence, zapomenutí uživatele, export osobních údajů), nouzový reset MFA, PyJWT,
limit těla bez Content-Length, kontrola produkční konfigurace a ověření, že aplikace nedekóduje cizí obrázky.
"""
import base64
import json
import pathlib
import re
import uuid
from datetime import datetime, timedelta, timezone

import jwt
import pyotp
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text

from app import ops_cli
from app.core.config import Settings, settings
from app.core.production_guard import validate_production_config
from app.core.security import create_access_token, decode_token, hash_password
from app.main import app
from app.models.audit import AuditLog
from app.models.auth import MfaBackupCode, RefreshSession, User
from app.models.shelf_price import ShelfPriceHistory
from app.services import mfa_service, privacy_service
from test_sec_prod_3 import NEW_PASSWORD, PASSWORD, _bearer, _login, _plain_user

client = TestClient(app, raise_server_exceptions=False)
NOW = datetime.now(timezone.utc)


def _admin_headers(tenant, admin_user) -> dict:
    return _bearer(_login(tenant, admin_user.email).json()["access_token"])


def _security(db, tenant, code: str) -> list[AuditLog]:
    db.rollback()
    return (db.query(AuditLog).filter(AuditLog.tenant_id == tenant.id, AuditLog.event_code == code)
            .order_by(AuditLog.timestamp).populate_existing().all())


def _age_audit(db, tenant, days: int) -> None:
    db.execute(text("UPDATE audit_logs SET \"timestamp\" = \"timestamp\" - make_interval(days => :d) WHERE tenant_id = :t"),
               {"d": days, "t": tenant.id})
    db.commit()


# ================================================================================================ PyJWT

def test_tokens_are_hs256_only_and_reject_alg_none_and_foreign_keys():
    token = create_access_token(str(uuid.uuid4()), str(uuid.uuid4()))
    assert jwt.get_unverified_header(token) == {"alg": "HS256", "typ": "JWT"}
    assert decode_token(token)["type"] == "access"
    claims = {"sub": "x", "tenant_id": "y", "type": "access", "exp": NOW + timedelta(minutes=5)}
    unsigned = jwt.encode(claims, key="", algorithm="none")
    assert decode_token(unsigned) is None                                           # alg=none neprojde
    assert decode_token(jwt.encode(claims, "jiny-klic-" * 4, algorithm="HS256")) is None
    assert decode_token(jwt.encode(claims, settings.JWT_SECRET_KEY, algorithm="HS512")) is None   # jiný algoritmus
    assert decode_token(jwt.encode({**claims, "exp": NOW - timedelta(seconds=5)}, settings.JWT_SECRET_KEY, algorithm="HS256")) is None
    assert decode_token("neni.to.token") is None and decode_token("") is None


def test_python_jose_and_ecdsa_are_gone():
    lines = pathlib.Path(__file__).resolve().parents[1].joinpath("requirements.txt").read_text(encoding="utf-8").lower().splitlines()
    requirements = chr(10).join(line for line in lines if not line.lstrip().startswith("#"))
    assert "python-jose" not in requirements and "ecdsa" not in requirements and "pyjwt==" in requirements
    for module in ("jose", "ecdsa"):
        with pytest.raises(ImportError):
            __import__(module)


# ================================================================================================ limit těla

def test_body_limit_applies_without_content_length(db, tenant, admin_user, monkeypatch):
    monkeypatch.setattr(settings, "MAX_REQUEST_BODY_BYTES", 4096)

    def chunks(total: int):
        sent = 0
        while sent < total:
            yield b"x" * 1024
            sent += 1024

    big = client.post("/api/auth/login", content=chunks(64 * 1024), headers={"Content-Type": "application/json"})
    assert "content-length" not in {key.lower() for key in big.request.headers} and big.request.headers["transfer-encoding"] == "chunked"
    assert big.status_code == 413 and big.json() == {"detail": "Požadavek je příliš velký"}
    assert big.headers["x-content-type-options"] == "nosniff"
    body = json.dumps({"tenant_slug": tenant.slug, "email": admin_user.email, "password": PASSWORD}).encode()
    small = client.post("/api/auth/login", content=iter([body[:10], body[10:]]), headers={"Content-Type": "application/json"})
    assert small.status_code == 200 and small.json()["access_token"]                # malé chunked tělo projde
    declared = client.post("/api/auth/login", content=b"x" * 8192, headers={"Content-Type": "application/json"})
    assert declared.status_code == 413                                              # i s Content-Length


# ================================================================================================ Pillow

def test_application_never_decodes_user_supplied_images():
    """Pillow dekóduje jen PNG, které aplikace sama vyrobila. Nové místo dekódování nebo nahrávání souborů shodí test —
    musí se nejdřív posoudit (formát, velikost) a doplnit sem i do DEVELOPMENT/SECURITY.md."""
    root = pathlib.Path(__file__).resolve().parents[1] / "app"
    decoders, uploads = set(), set()
    for path in root.rglob("*.py"):
        source = path.read_text(encoding="utf-8")
        relative = path.relative_to(root).as_posix()
        if re.search(r"Image\.open\(|Image\.frombuffer\(|ImageFile\.", source):
            decoders.add(relative)
        if re.search(r"\bUploadFile\b|\bFile\(|\bForm\(|request\.form\(", source):
            uploads.add(relative)
    assert decoders == {"hardware/content_fingerprint.py", "render/panel.py"}
    assert uploads == set()


# ================================================================================================ nouzový reset MFA

def test_emergency_mfa_reset_needs_exact_confirmation_and_writes_event(db, tenant, admin_user, capsys):
    mfa_service.enable_with_secret(db, admin_user, pyotp.random_base32(32))
    db.commit()
    tokens = _login(tenant, admin_user.email).json()
    assert tokens["mfa_required"]
    args = ["mfa-reset", "--tenant", tenant.slug, "--email", admin_user.email]
    assert ops_cli.main(args) == 1                                                  # bez potvrzení nic
    assert ops_cli.main([*args, "--confirm", "RESET-MFA:nekdo@jinde.cz"]) == 1
    db.refresh(admin_user)
    assert admin_user.mfa_enabled and not _security(db, tenant, "MFA_RESET")
    assert ops_cli.main(["mfa-reset", "--tenant", tenant.slug, "--email", "nikdo@test.local", "--confirm", "RESET-MFA:nikdo@test.local"]) == 1
    assert ops_cli.main([*args, "--confirm", f"RESET-MFA:{admin_user.email}", "--reason", "ztracený telefon"]) == 0
    db.refresh(admin_user)
    assert not admin_user.mfa_enabled and admin_user.mfa_secret is None
    event = _security(db, tenant, "MFA_RESET")[0]
    assert event.user_id is None and event.entity_id == str(admin_user.id) and event.source == "SECURITY"
    assert (event.details["via"], event.details["emergency"], event.details["was_enabled"]) == ("ops_cli", True, True)
    assert json.loads(capsys.readouterr().out.strip().splitlines()[-1])["mfa_reset"] is True
    # Není to HTTP endpoint.
    assert client.post("/api/ops/mfa-reset", json={}).status_code in (404, 405)


# ================================================================================================ zapomenout uživatele

def test_forget_user_pseudonymizes_and_keeps_audit_consistent(db, tenant, admin_user):
    headers = _admin_headers(tenant, admin_user)
    viewer = _plain_user(db, tenant, email="jana.novakova@test.local")
    viewer.full_name = "Jana Nováková"
    db.commit()
    viewer_tokens = _login(tenant, viewer.email, NEW_PASSWORD).json()
    viewer_headers = _bearer(viewer_tokens["access_token"])
    secret = client.post("/api/auth/mfa/setup/start", headers=viewer_headers).json()["secret"]
    assert client.post("/api/auth/mfa/setup/confirm", headers=viewer_headers, json={"code": pyotp.TOTP(secret).now()}).status_code == 200
    assert _login(tenant, viewer.email, "spatne-heslo-123").status_code == 401       # LOGIN_FAILED s e-mailem v detailu
    assert client.patch(f"/api/users/{viewer.id}", headers=headers, json={"full_name": "Jana Nováková ml."}).status_code == 200
    viewer_id = viewer.id

    assert client.post(f"/api/users/{viewer_id}/forget", headers=headers, json={"confirm_email": "jiny@test.local"}).status_code == 400
    assert client.post(f"/api/users/{admin_user.id}/forget", headers=headers, json={"confirm_email": admin_user.email}).status_code == 400
    done = client.post(f"/api/users/{viewer_id}/forget", headers=headers, json={"confirm_email": "JANA.novakova@test.local"})
    assert done.status_code == 200, done.text
    db.expire_all()
    user = db.get(User, viewer_id)
    name, email = privacy_service.pseudonym_of(viewer_id)
    assert (user.full_name, user.email, user.is_active, user.mfa_enabled, user.mfa_secret) == (name, email, False, False, None)
    assert user.forgotten_at is not None and user.deactivated_at is not None and user.stores == []
    assert db.query(RefreshSession).filter(RefreshSession.user_id == viewer_id).count() == 0
    assert db.query(MfaBackupCode).filter(MfaBackupCode.user_id == viewer_id).count() == 0
    assert client.get("/api/auth/me", headers=viewer_headers).status_code == 401      # tokeny neplatí
    # Audit zůstal (žádný řádek nezmizel), aktér odkazuje na pseudonym a osobní údaje v něm nejsou.
    rows = db.query(AuditLog).filter(AuditLog.tenant_id == tenant.id).all()
    acted = [row for row in rows if row.user_id == viewer_id]
    assert acted and all(row.user_display_name == name for row in acted)
    dump = json.dumps([[row.user_display_name, row.old_value, row.new_value, row.details] for row in rows], ensure_ascii=False, default=str)
    assert "jana.novakova" not in dump.lower() and "Nováková" not in dump
    event = _security(db, tenant, "USER_FORGOTTEN")[0]
    assert event.user_id == admin_user.id and event.entity_id == str(viewer_id) and event.details["reason"] == "admin_request"
    assert event.details["sessions_deleted"] >= 1 and event.details["audit_rows_pseudonymized"] >= 2
    assert client.post(f"/api/users/{viewer_id}/forget", headers=headers, json={"confirm_email": email}).status_code == 409   # už zapomenut
    listed = {item["id"]: item for item in client.get("/api/users", headers=headers).json()}
    assert listed[str(viewer_id)]["forgotten"] is True and listed[str(viewer_id)]["email"] == email
    # Přihlášení původním e-mailem už nejde (a tento pokus se zapíše jako nový LOGIN_FAILED — proto až na konci).
    assert _login(tenant, "jana.novakova@test.local", NEW_PASSWORD).status_code == 401


def test_last_active_admin_cannot_be_forgotten(db, tenant, admin_user, tenant_admin_role):
    second = User(tenant_id=tenant.id, email="druhy@test.local", hashed_password=hash_password(PASSWORD), full_name="Druhý",
                  role_id=tenant_admin_role.id, is_active=True)
    db.add(second)
    db.commit()
    headers = _admin_headers(tenant, admin_user)
    admin_user_id = admin_user.id
    assert privacy_service.is_last_active_admin(db, admin_user) is False             # jsou dva
    second.is_active = False
    db.commit()
    with pytest.raises(privacy_service.PrivacyError) as refused:
        privacy_service.forget_user(db, db.get(User, admin_user_id))
    assert refused.value.code == "last_admin"
    db.rollback()
    assert db.get(User, admin_user_id).forgotten_at is None
    assert client.post(f"/api/users/{second.id}/forget", headers=headers, json={"confirm_email": second.email}).status_code == 200
    other = _plain_user(db, tenant)
    viewer_headers = _bearer(_login(tenant, other.email, NEW_PASSWORD).json()["access_token"])
    assert client.post(f"/api/users/{admin_user_id}/forget", headers=viewer_headers, json={"confirm_email": "x"}).status_code == 403
    assert client.post(f"/api/users/{uuid.uuid4()}/forget", headers=headers, json={"confirm_email": "x"}).status_code == 404


# ================================================================================================ export osobních údajů

def test_personal_data_export_content_permissions_and_audit(db, tenant, admin_user, store):
    headers = _admin_headers(tenant, admin_user)
    viewer = _plain_user(db, tenant, email="petr.svoboda@test.local")
    viewer.full_name, viewer.stores = "Petr Svoboda", [store]
    db.commit()
    viewer_headers = _bearer(_login(tenant, viewer.email, NEW_PASSWORD).json()["access_token"])
    assert client.get("/api/auth/me", headers=viewer_headers).status_code == 200
    exported = client.get(f"/api/users/{viewer.id}/personal-data", headers=headers)
    assert exported.status_code == 200 and exported.headers["cache-control"] == "no-store"
    assert "attachment" in exported.headers["content-disposition"]
    data = exported.json()
    assert data["profile"]["email"] == "petr.svoboda@test.local" and data["profile"]["full_name"] == "Petr Svoboda"
    assert data["role"] == "READ_ONLY" and data["stores"] == [{"id": str(store.id), "name": store.name}]
    assert data["mfa"] == {"enabled": False, "enrolled_at": None, "backup_codes_left": 0}
    assert len(data["sessions"]) == 1 and data["sessions"][0]["revoked_at"] is None
    assert {"action": "LOGIN", "count": 1} == {k: data["audit_summary"][0][k] for k in ("action", "count")}
    assert [event["event"] for event in data["security_events"]] == ["LOGIN"] and data["security_events"][0]["role"] == "actor"
    text_form = json.dumps(data)
    assert "hashed_password" not in text_form and "mfa_secret" not in text_form and viewer.hashed_password not in text_form
    event = _security(db, tenant, "PERSONAL_DATA_EXPORTED")[0]
    assert event.user_id == admin_user.id and event.entity_id == str(viewer.id)
    # Jen správce uživatelů; cizí / neexistující uživatel 404.
    assert client.get(f"/api/users/{viewer.id}/personal-data", headers=viewer_headers).status_code == 403
    assert client.get(f"/api/users/{uuid.uuid4()}/personal-data", headers=headers).status_code == 404


# ================================================================================================ rotace klíče MFA

def test_mfa_secrets_are_reencrypted_after_key_rotation(db, tenant, admin_user, monkeypatch):
    from app.core import secret_box

    key_one, key_two = base64.b64encode(bytes(range(32))).decode(), base64.b64encode(bytes(range(32, 64))).decode()
    monkeypatch.setattr(settings, "INTEGRATION_ENCRYPTION_KEY", "")
    secret = pyotp.random_base32(32)
    mfa_service.enable_with_secret(db, admin_user, secret)                       # bez klíče: uloženo čitelně
    db.commit()
    assert admin_user.mfa_secret == secret
    monkeypatch.setattr(settings, "INTEGRATION_ENCRYPTION_KEY", key_one)
    monkeypatch.setattr(settings, "INTEGRATION_ENCRYPTION_KEY_ID", "k1")
    # Počty jsou za celou databázi (i účty jiných testů), proto ">="; přesný výsledek se ověřuje na tomto účtu.
    assert mfa_service.reencrypt_secrets(db)["plaintext"] >= 1                   # dry-run jen počítá
    db.refresh(admin_user)
    assert admin_user.mfa_secret == secret
    assert mfa_service.reencrypt_secrets(db, apply=True)["updated"] >= 1
    db.refresh(admin_user)
    assert secret_box.is_encrypted(admin_user.mfa_secret) and secret not in admin_user.mfa_secret
    # Rotace: nový aktivní klíč, starý zůstává jen pro čtení -> přešifrovat -> starý lze odebrat.
    monkeypatch.setattr(settings, "INTEGRATION_ENCRYPTION_OLD_KEYS", f"k1:{key_one}")
    monkeypatch.setattr(settings, "INTEGRATION_ENCRYPTION_KEY", key_two)
    monkeypatch.setattr(settings, "INTEGRATION_ENCRYPTION_KEY_ID", "k2")
    assert mfa_service.reencrypt_secrets(db)["old_key"] >= 1
    assert ops_cli.main(["encrypt-mfa-secrets", "--apply"]) == 0
    assert mfa_service.reencrypt_secrets(db)["old_key"] == 0                    # nic už nezůstalo pod starým klíčem
    monkeypatch.setattr(settings, "INTEGRATION_ENCRYPTION_OLD_KEYS", "")
    db.refresh(admin_user)
    assert admin_user.mfa_secret.split(":")[2] == "k2"
    assert mfa_service.verify(db, admin_user, pyotp.TOTP(secret).now()) == "totp"   # tajemství je stále totéž
