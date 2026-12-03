"""
SEC-PROD-2: login/refresh rate limiting (Redis), failed-login audit, REST SSRF ochrana,
CSV sandbox, sanitizace chyb integrací a maskování secrets.

Žádný test nekontaktuje skutečnou síť: DNS je fake resolver, HTTP je httpx.MockTransport.
"""
import logging
import os
import threading
import uuid

import httpx
import pytest
from fastapi.testclient import TestClient

from app.core import rate_limit as rl
from app.core.config import settings
from app.main import app
from app.models.audit import AuditAction, AuditLog
from app.models.integration import Integration
from app.services import integration_security as sec
from app.services.integration_security import IntegrationError, SECRET_MASK
from app.services.providers.csv_provider import CSVProductProvider
from app.services.providers.rest_provider import RESTProductProvider

client = TestClient(app)
PASSWORD = "test1234"
PUBLIC_IP = "93.184.216.34"


class _Capture(logging.Handler):
    def __init__(self):
        super().__init__()
        self.records: list[logging.LogRecord] = []

    def emit(self, record):
        self.records.append(record)

    def text(self) -> str:
        return "\n".join(f"{r.getMessage()} {r.__dict__}" for r in self.records)


@pytest.fixture()
def captured_logs():
    handler = _Capture()
    loggers = [logging.getLogger(n) for n in ("app.security", "app.integrations")]
    for lg in loggers:
        lg.addHandler(handler)
    yield handler
    for lg in loggers:
        lg.removeHandler(handler)


def _login(tenant_slug, email, password=PASSWORD, headers=None):
    return client.post("/api/auth/login", json={"tenant_slug": tenant_slug, "email": email, "password": password},
                       headers=headers or {})


def _redis():
    import redis as redis_lib
    return redis_lib.Redis.from_url(settings.REDIS_URL)


def _real_refresh(tenant, admin_user) -> str:
    """SEC-PROD-3: platný refresh token = z loginu (session + jti); ručně mintnutý by byl legacy."""
    r = _login(tenant.slug, admin_user.email)
    assert r.status_code == 200, r.text
    return r.json()["refresh_token"]


def _auth(tenant, admin_user):
    r = _login(tenant.slug, admin_user.email)
    assert r.status_code == 200, r.text
    return {"Authorization": f"Bearer {r.json()['access_token']}"}


# =============================================================================== A: rate limiting
def test_login_ip_failed_limit_returns_generic_429(tenant, admin_user, monkeypatch):
    monkeypatch.setattr(settings, "LOGIN_RATE_LIMIT_IP_FAILED_MAX", 3)
    monkeypatch.setattr(settings, "LOGIN_RATE_LIMIT_ACCOUNT_MAX", 100)
    for i in range(3):
        assert _login(tenant.slug, f"nobody{i}@test.local", "wrong").status_code == 401
    r = _login(tenant.slug, admin_user.email)  # i správné heslo je z této IP blokované
    assert r.status_code == 429
    assert r.json()["detail"] == "Příliš mnoho pokusů o přihlášení. Zkuste to prosím později."
    assert int(r.headers["Retry-After"]) > 0


def test_login_account_limit_blocks_even_correct_password(tenant, admin_user, monkeypatch):
    monkeypatch.setattr(settings, "LOGIN_RATE_LIMIT_ACCOUNT_MAX", 3)
    for _ in range(3):
        assert _login(tenant.slug, admin_user.email, "wrong").status_code == 401
    assert _login(tenant.slug, admin_user.email).status_code == 429
    # Jiný účet ze stejné IP (pod IP limitem) funguje dál — účet a IP jsou oddělené limity.
    assert _login(tenant.slug, "other@test.local", "wrong").status_code == 401


def test_existing_and_nonexisting_accounts_behave_identically(tenant, admin_user, monkeypatch):
    monkeypatch.setattr(settings, "LOGIN_RATE_LIMIT_ACCOUNT_MAX", 2)
    existing = [_login(tenant.slug, admin_user.email, "wrong") for _ in range(3)]
    missing = [_login(tenant.slug, "ghost@test.local", "wrong") for _ in range(3)]
    unknown_tenant = [_login("no-such-tenant", "ghost@test.local", "wrong") for _ in range(3)]
    for a, b, c in zip(existing, missing, unknown_tenant):
        assert a.status_code == b.status_code == c.status_code
        assert a.json() == b.json() == c.json()
    assert [r.status_code for r in existing] == [401, 401, 429]


def test_success_resets_account_counter(tenant, admin_user, monkeypatch):
    monkeypatch.setattr(settings, "LOGIN_RATE_LIMIT_ACCOUNT_MAX", 3)
    assert _login(tenant.slug, admin_user.email, "wrong").status_code == 401
    assert _login(tenant.slug, admin_user.email, "wrong").status_code == 401
    key = rl.account_key(tenant.slug, admin_user.email)
    assert int(_redis().get(key)) == 2
    assert _login(tenant.slug, admin_user.email).status_code == 200
    assert _redis().get(key) is None
    # Po resetu jsou k dispozici opět plné 3 pokusy.
    for _ in range(3):
        assert _login(tenant.slug, admin_user.email, "wrong").status_code == 401
    assert _login(tenant.slug, admin_user.email).status_code == 429


def test_login_ip_total_limit(tenant, admin_user, monkeypatch):
    monkeypatch.setattr(settings, "LOGIN_RATE_LIMIT_IP_TOTAL_MAX", 2)
    assert _login(tenant.slug, admin_user.email).status_code == 200
    assert _login(tenant.slug, admin_user.email).status_code == 200
    assert _login(tenant.slug, admin_user.email).status_code == 429


def test_account_key_normalizes_case_and_whitespace(tenant, admin_user, monkeypatch):
    monkeypatch.setattr(settings, "LOGIN_RATE_LIMIT_ACCOUNT_MAX", 2)
    _login(tenant.slug, "ADMIN@test.local", "wrong")
    _login(tenant.slug, " admin@TEST.local ", "wrong")
    assert _login(tenant.slug, admin_user.email).status_code == 429


def test_refresh_random_invalid_tokens_limited_per_ip(tenant, admin_user, monkeypatch):
    monkeypatch.setattr(settings, "REFRESH_RATE_LIMIT_IP_FAILED_MAX", 3)
    valid = _real_refresh(tenant, admin_user)
    for i in range(3):
        r = client.post("/api/auth/refresh", json={"refresh_token": f"garbage-{uuid.uuid4().hex}-{i}"})
        assert r.status_code == 401
    r = client.post("/api/auth/refresh", json={"refresh_token": valid})
    assert r.status_code == 429 and int(r.headers["Retry-After"]) > 0


def test_refresh_per_user_limit(tenant, admin_user, monkeypatch):
    monkeypatch.setattr(settings, "REFRESH_RATE_LIMIT_USER_MAX", 2)
    token = _real_refresh(tenant, admin_user)
    for _ in range(2):
        r = client.post("/api/auth/refresh", json={"refresh_token": token})
        assert r.status_code == 200
        token = r.json()["refresh_token"]
    assert client.post("/api/auth/refresh", json={"refresh_token": token}).status_code == 429


def test_refresh_ip_total_limit(tenant, admin_user, monkeypatch):
    monkeypatch.setattr(settings, "REFRESH_RATE_LIMIT_IP_TOTAL_MAX", 1)
    token = _real_refresh(tenant, admin_user)
    assert client.post("/api/auth/refresh", json={"refresh_token": token}).status_code == 200
    assert client.post("/api/auth/refresh", json={"refresh_token": token}).status_code == 429


def test_redis_keys_contain_no_secrets_and_have_ttl(tenant, admin_user):
    password = "Very-Secret-Password-42"
    _login(tenant.slug, admin_user.email, password)
    token = _real_refresh(tenant, admin_user)
    client.post("/api/auth/refresh", json={"refresh_token": token})
    client.post("/api/auth/refresh", json={"refresh_token": "invalid.token.value"})
    r = _redis()
    keys = [k.decode() for k in r.scan_iter(match="rl:*")]
    assert keys, "limiter nic nezapsal"
    for key in keys:
        assert password not in key and token not in key and "invalid.token" not in key
        assert admin_user.email not in key and "admin" not in key.split(":")[-1]
        assert r.ttl(key) > 0


def test_forwarded_for_header_does_not_change_client_ip(tenant, admin_user, monkeypatch):
    monkeypatch.setattr(settings, "LOGIN_RATE_LIMIT_IP_FAILED_MAX", 2)
    # Každý pokus "z jiné IP" podle podvržené hlavičky — limiter přesto počítá skutečného peera.
    for i in range(2):
        _login(tenant.slug, "x@test.local", "wrong", headers={"X-Forwarded-For": f"203.0.113.{i}"})
    r = _login(tenant.slug, admin_user.email, headers={"X-Forwarded-For": "198.51.100.7"})
    assert r.status_code == 429
    keys = {k.decode() for k in _redis().scan_iter(match="rl:login:ip:*")}
    assert not any("203.0.113" in k or "198.51.100" in k for k in keys)


def test_limiter_is_shared_across_clients_and_atomic():
    key = f"rl:test:{uuid.uuid4().hex}"
    rl.reset_client_for_tests()
    first = rl.hit(key, 1000, 60)
    rl.reset_client_for_tests()  # "jiný worker" = nový Redis klient, stejný Redis
    second = rl.hit(key, 1000, 60)
    assert (first.count, second.count) == (1, 2)

    def worker():
        for _ in range(25):
            rl.hit(key, 1000, 60)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert int(_redis().get(key)) == 2 + 8 * 25
    rl.reset(key)


def test_redis_outage_fail_open_and_fail_closed(tenant, admin_user, monkeypatch, captured_logs):
    def broken():
        raise ConnectionError("redis down")

    monkeypatch.setattr(rl, "_redis", broken)
    monkeypatch.setattr(settings, "RATE_LIMIT_FAIL_OPEN", True)
    assert _login(tenant.slug, admin_user.email).status_code == 200
    assert "rate_limiter_unavailable" in captured_logs.text()

    monkeypatch.setattr(settings, "RATE_LIMIT_FAIL_OPEN", False)
    r = _login(tenant.slug, admin_user.email)
    assert r.status_code == 503 and r.json()["detail"] == "Přihlášení je dočasně nedostupné"


def test_production_guard_requires_rate_limiting():
    from app.core.config import Settings
    from app.core.production_guard import validate_production_config
    base = dict(
        ENVIRONMENT="production", DEBUG=False, JWT_SECRET_KEY="k" * 48, CORS_ORIGINS=[],
        MFA_REQUIRED_FOR_ADMINS=True, RETENTION_ENABLED=True,   # 8A-2B-12A / 12B: v production povinné
        INTEGRATION_ENCRYPTION_KEY="AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8",
        DATABASE_URL="postgresql+psycopg2://esl:Str0ngPassw0rdXyz123@db:5432/esl",
        REDIS_URL="redis://:Str0ngRedisPass123@redis:6379/0",
        CELERY_BROKER_URL="redis://:Str0ngRedisPass123@redis:6379/0",
        CELERY_RESULT_BACKEND="redis://:Str0ngRedisPass123@redis:6379/1",
    )
    assert validate_production_config(Settings(**base)) == []
    assert any("RATE_LIMIT_ENABLED" in p for p in validate_production_config(Settings(**base, RATE_LIMIT_ENABLED=False)))
    assert any("INTEGRATION_ALLOW_PRIVATE_NETWORK" in p
               for p in validate_production_config(Settings(**base, INTEGRATION_ALLOW_PRIVATE_NETWORK=True)))


# =============================================================================== B: failed-login audit
def test_failed_login_is_audited_without_secrets(db, tenant, admin_user, captured_logs):
    password = "Wrong-But-Secret-Password-99"
    r = _login(tenant.slug, "Admin@Test.local ", password)
    assert r.status_code == 401
    rows = db.query(AuditLog).filter(AuditLog.tenant_id == tenant.id, AuditLog.action == AuditAction.LOGIN_FAILED).all()
    assert len(rows) == 1
    row = rows[0]
    assert row.user_id is None and row.success is False
    assert row.ip_address == "testclient" and row.request_id
    assert row.details["reason"] == "invalid_credentials"
    assert row.details["email"] == "admin@test.local"
    serialized = f"{row.details} {row.old_value} {row.new_value}"
    assert password not in serialized
    log_text = captured_logs.text()
    assert "auth_login_failed" in log_text and password not in log_text
    assert "admin@test.local" not in log_text  # v logu jen fingerprint


def test_failed_login_audit_does_not_distinguish_existing_account(db, tenant, admin_user):
    _login(tenant.slug, admin_user.email, "wrong")
    _login(tenant.slug, "ghost@test.local", "wrong")
    rows = (db.query(AuditLog)
            .filter(AuditLog.tenant_id == tenant.id, AuditLog.action == AuditAction.LOGIN_FAILED)
            .order_by(AuditLog.timestamp).all())
    assert len(rows) == 2
    assert {tuple(sorted(r.details)) for r in rows} == {("account_rate_limit_triggered", "email", "reason")}
    assert all(r.user_id is None and r.details["reason"] == "invalid_credentials" for r in rows)


def test_unknown_tenant_failed_login_only_logged(db, captured_logs):
    before = db.query(AuditLog).filter(AuditLog.action == AuditAction.LOGIN_FAILED).count()
    assert _login("no-such-tenant-xyz", "a@b.cz", "secret-pw-123").status_code == 401
    assert db.query(AuditLog).filter(AuditLog.action == AuditAction.LOGIN_FAILED).count() == before
    assert "auth_login_failed" in captured_logs.text() and "secret-pw-123" not in captured_logs.text()


def test_refresh_failures_do_not_log_token(captured_logs):
    token = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ4In0.forged-signature"
    assert client.post("/api/auth/refresh", json={"refresh_token": token}).status_code == 401
    assert "auth_refresh_failed" in captured_logs.text() and token not in captured_logs.text()


# =============================================================================== C: REST SSRF
def _no_network_transport(calls: list):
    def handler(request):
        calls.append(request)
        return httpx.Response(200, json=[])
    return httpx.MockTransport(handler)


@pytest.mark.parametrize("url", [
    "http://erp.example.com/api",
    "ftp://erp.example.com",
    "https://127.0.0.1/api",
    "https://localhost/api",
    "https://api.localhost/x",
    "https://10.1.2.3/api",
    "https://172.16.0.1/api",
    "https://172.31.255.254/api",
    "https://192.168.1.10/api",
    "https://169.254.169.254/latest/meta-data",
    "https://100.64.0.1/api",
    "https://0.0.0.0/api",
    "https://224.0.0.1/api",
    "https://[::1]/api",
    "https://[fd00::1]/api",
    "https://[fe80::1]/api",
    "https://[::ffff:127.0.0.1]/api",
    "https://[::ffff:10.0.0.1]/api",
    "https://db/api",
    "https://redis.internal/api",
    "https://printer.local/api",
    "https://user:pass@erp.example.com/api",
])
def test_rest_url_rejected_before_any_network(url):
    calls: list = []

    with pytest.raises(IntegrationError) as exc:
        RESTProductProvider(url, resolver=lambda h, p: [PUBLIC_IP], transport=_no_network_transport(calls)).get_products()
    assert exc.value.code == "INTEGRATION_URL_REJECTED"
    assert calls == []


@pytest.mark.parametrize("resolved", [
    ["10.0.0.5"], ["127.0.0.1"], ["169.254.169.254"], ["172.20.0.3"], ["::1"], ["fd12:3456::1"],
    [PUBLIC_IP, "192.168.0.10"],  # mix veřejné + privátní = odmítnuto celé jméno
])
def test_hostname_resolving_to_private_address_rejected(resolved):
    calls: list = []
    with pytest.raises(IntegrationError) as exc:
        RESTProductProvider("https://erp.example.com/api", resolver=lambda h, p: resolved,
                            transport=_no_network_transport(calls)).get_products()
    assert exc.value.code == "INTEGRATION_URL_REJECTED"
    assert calls == []


def test_request_is_pinned_to_validated_ip_with_original_host_and_sni():
    seen = {}
    resolver_calls = []

    def resolver(host, port):
        resolver_calls.append((host, port))
        return [PUBLIC_IP]

    def handler(request):
        seen["host"] = request.url.host
        seen["host_header"] = request.headers["host"]
        seen["sni"] = request.extensions.get("sni_hostname")
        seen["path"] = request.url.path
        return httpx.Response(200, json=[])

    RESTProductProvider("https://erp.example.com/api/", api_key="k", resolver=resolver,
                        transport=httpx.MockTransport(handler)).get_products()
    assert resolver_calls == [("erp.example.com", 443)]  # jediné rozlišení DNS -> žádný rebinding
    assert seen == {"host": PUBLIC_IP, "host_header": "erp.example.com", "sni": "erp.example.com",
                    "path": "/api/products"}


def test_rebinding_second_answer_is_never_used():
    answers = iter([[PUBLIC_IP], ["127.0.0.1"]])
    hosts = []

    def handler(request):
        hosts.append(request.url.host)
        return httpx.Response(200, json=[])

    RESTProductProvider("https://erp.example.com", resolver=lambda h, p: next(answers),
                        transport=httpx.MockTransport(handler)).get_products()
    assert hosts == [PUBLIC_IP]


def test_redirect_is_rejected_and_not_followed():
    calls = []

    def handler(request):
        calls.append(str(request.url))
        return httpx.Response(302, headers={"Location": "https://169.254.169.254/latest/meta-data"})

    with pytest.raises(IntegrationError) as exc:
        RESTProductProvider("https://erp.example.com", resolver=lambda h, p: [PUBLIC_IP],
                            transport=httpx.MockTransport(handler)).get_products()
    assert exc.value.code == "INTEGRATION_REDIRECT_REJECTED"
    assert len(calls) == 1


@pytest.mark.parametrize("response,code", [
    (httpx.Response(200, content=b"<html>nope</html>", headers={"content-type": "text/html"}), "INTEGRATION_INVALID_RESPONSE"),
    (httpx.Response(200, content=b"x" * 2048, headers={"content-type": "application/json"}), "INTEGRATION_RESPONSE_TOO_LARGE"),
    (httpx.Response(500, json={"trace": "internal db-host 10.0.0.3"}), "INTEGRATION_HTTP_ERROR"),
    (httpx.Response(200, json={"not": "a list"}), "INTEGRATION_INVALID_RESPONSE"),
])
def test_response_handling_is_bounded_and_generic(monkeypatch, response, code):
    monkeypatch.setattr(settings, "INTEGRATION_MAX_RESPONSE_BYTES", 1024)
    with pytest.raises(IntegrationError) as exc:
        RESTProductProvider("https://erp.example.com", resolver=lambda h, p: [PUBLIC_IP],
                            transport=httpx.MockTransport(lambda r: response)).get_products()
    assert exc.value.code == code
    assert "10.0.0.3" not in exc.value.public_message and "db-host" not in str(exc.value)


def test_transport_errors_are_generic():
    def timeout(request):
        raise httpx.ConnectTimeout("timed out connecting to 93.184.216.34:443")

    def refused(request):
        raise httpx.ConnectError("[Errno 111] Connection refused 10.0.0.9")

    for handler, code in ((timeout, "INTEGRATION_TIMEOUT"), (refused, "INTEGRATION_CONNECTION_FAILED")):
        with pytest.raises(IntegrationError) as exc:
            RESTProductProvider("https://erp.example.com", resolver=lambda h, p: [PUBLIC_IP],
                                transport=httpx.MockTransport(handler)).get_products()
        assert exc.value.code == code and "10.0.0.9" not in str(exc.value)


def test_private_network_flag_only_outside_production(monkeypatch):
    monkeypatch.setattr(settings, "INTEGRATION_ALLOW_PRIVATE_NETWORK", True)
    calls: list = []
    RESTProductProvider("https://erp.dev/api", resolver=lambda h, p: ["10.0.0.5"],
                        transport=_no_network_transport(calls)).get_products()
    assert len(calls) == 1
    monkeypatch.setattr(settings, "ENVIRONMENT", "production")
    with pytest.raises(IntegrationError):
        RESTProductProvider("https://erp.dev/api", resolver=lambda h, p: ["10.0.0.5"],
                            transport=_no_network_transport([])).get_products()
    with pytest.raises(IntegrationError):  # http:// ani s flagem nikdy
        sec.validate_rest_url("http://erp.dev/api")


def test_external_id_cannot_escape_path():
    seen = []

    def handler(request):
        seen.append(request.url.raw_path)
        return httpx.Response(200, json={})

    RESTProductProvider("https://erp.example.com/api", resolver=lambda h, p: [PUBLIC_IP],
                        transport=httpx.MockTransport(handler)).get_product("../../admin?x=1")
    assert seen == [b"/api/products/..%2F..%2Fadmin%3Fx%3D1"]


# =============================================================================== D: CSV sandbox
CSV_OK = "external_id,ean,sku,name,price\nX-1,,,Rohlik,3.5\n"


@pytest.fixture()
def csv_base(tmp_path, monkeypatch):
    base = tmp_path / "imports"
    base.mkdir()
    monkeypatch.setattr(settings, "INTEGRATION_CSV_BASE_DIR", str(base))
    return base


def _tenant_dir(base, tenant_id):
    d = base / str(tenant_id)
    d.mkdir(parents=True, exist_ok=True)
    return d


def test_csv_valid_file_in_tenant_directory(csv_base):
    tid = uuid.uuid4()
    (_tenant_dir(csv_base, tid) / "products.csv").write_text(CSV_OK, encoding="utf-8")
    products = CSVProductProvider(tid, "products.csv").get_products()
    assert [(p.external_id, p.price) for p in products] == [("X-1", 3.5)]


@pytest.mark.parametrize("name", [
    "../../etc/passwd", "../other/products.csv", "/etc/passwd", "/proc/self/environ",
    "..\\..\\windows\\win.ini", "C:\\Windows\\win.ini", "~/products.csv", "sub/../../x.csv", "", "a\x00b.csv",
])
def test_csv_path_escape_rejected(csv_base, name):
    tid = uuid.uuid4()
    _tenant_dir(csv_base, tid)
    with pytest.raises(IntegrationError) as exc:
        CSVProductProvider(tid, name).get_products()
    assert exc.value.code == "CSV_PATH_REJECTED"


def test_csv_symlink_escape_rejected(csv_base, tmp_path):
    tid = uuid.uuid4()
    outside = tmp_path / "secret.csv"
    outside.write_text(CSV_OK, encoding="utf-8")
    link = _tenant_dir(csv_base, tid) / "products.csv"
    try:
        os.symlink(outside, link)
    except (OSError, NotImplementedError):
        pytest.skip("symlink není v tomto prostředí dostupný")
    with pytest.raises(IntegrationError) as exc:
        CSVProductProvider(tid, "products.csv").get_products()
    assert exc.value.code == "CSV_PATH_REJECTED"


def test_csv_other_tenant_directory_rejected(csv_base):
    tenant_a, tenant_b = uuid.uuid4(), uuid.uuid4()
    (_tenant_dir(csv_base, tenant_b) / "products.csv").write_text(CSV_OK, encoding="utf-8")
    _tenant_dir(csv_base, tenant_a)
    with pytest.raises(IntegrationError) as exc:
        CSVProductProvider(tenant_a, f"../{tenant_b}/products.csv").get_products()
    assert exc.value.code == "CSV_PATH_REJECTED"
    with pytest.raises(IntegrationError) as exc:  # stejný název v A neexistuje
        CSVProductProvider(tenant_a, "products.csv").get_products()
    assert exc.value.code == "CSV_FILE_NOT_FOUND"


def test_csv_without_base_dir_fails_closed(monkeypatch):
    monkeypatch.setattr(settings, "INTEGRATION_CSV_BASE_DIR", "")
    with pytest.raises(IntegrationError) as exc:
        CSVProductProvider(uuid.uuid4(), "products.csv").get_products()
    assert exc.value.code == "CSV_IMPORT_DIR_NOT_CONFIGURED"


def test_csv_invalid_content_does_not_echo_values(csv_base):
    tid = uuid.uuid4()
    (_tenant_dir(csv_base, tid) / "bad.csv").write_text("external_id,name,price\nX,Y,SECRET-VALUE\n", encoding="utf-8")
    with pytest.raises(IntegrationError) as exc:
        CSVProductProvider(tid, "bad.csv").get_products()
    assert exc.value.code == "CSV_INVALID_CONTENT"
    assert "SECRET-VALUE" not in exc.value.public_message and "SECRET-VALUE" not in str(exc.value)


# =============================================================================== E/F: API errors + secrets
def test_api_masks_api_key_and_validates_url(db, tenant, admin_user):
    h = _auth(tenant, admin_user)
    r = client.post("/api/integrations", headers=h, json={
        "name": "ERP", "type": "REST", "config": {"base_url": "https://erp.example.com/api", "api_key": "TOP-SECRET-1"},
    })
    assert r.status_code == 201, r.text
    assert r.json()["config"]["api_key"] == SECRET_MASK and "TOP-SECRET-1" not in r.text
    listed = client.get("/api/integrations", headers=h)
    assert "TOP-SECRET-1" not in listed.text

    for bad in ("http://erp.example.com", "https://10.0.0.1", "https://169.254.169.254", "https://localhost"):
        rr = client.post("/api/integrations", headers=h, json={"name": "x", "type": "REST", "config": {"base_url": bad}})
        assert rr.status_code == 422 and "10.0.0.1" not in rr.text
    rr = client.post("/api/integrations", headers=h, json={
        "name": "x", "type": "REST", "config": {"base_url": "https://erp.example.com", "api_key": SECRET_MASK},
    })
    assert rr.status_code == 422
    rr = client.post("/api/integrations", headers=h, json={
        "name": "x", "type": "CSV", "config": {"products_csv_path": "/etc/passwd"},
    })
    assert rr.status_code == 422


def test_secret_update_keep_replace_remove_and_audit_redaction(db, tenant, admin_user):
    h = _auth(tenant, admin_user)
    iid = client.post("/api/integrations", headers=h, json={
        "name": "ERP", "type": "REST", "config": {"base_url": "https://erp.example.com/api", "api_key": "KEY-ONE-111"},
    }).json()["id"]

    def stored():
        db.expire_all()
        return db.get(Integration, uuid.UUID(iid)).config

    # maska -> ponechat
    r = client.patch(f"/api/integrations/{iid}", headers=h, json={"config": {"base_url": "https://erp2.example.com/api", "api_key": SECRET_MASK}})
    assert r.status_code == 200 and stored() == {"base_url": "https://erp2.example.com/api", "api_key": "KEY-ONE-111"}
    # klíč chybí -> ponechat
    client.patch(f"/api/integrations/{iid}", headers=h, json={"config": {"base_url": "https://erp3.example.com/api"}})
    assert stored()["api_key"] == "KEY-ONE-111"
    # nová hodnota -> nahradit
    client.patch(f"/api/integrations/{iid}", headers=h, json={"config": {"base_url": "https://erp3.example.com/api", "api_key": "KEY-TWO-222"}})
    assert stored()["api_key"] == "KEY-TWO-222"
    # None -> odstranit
    client.patch(f"/api/integrations/{iid}", headers=h, json={"config": {"base_url": "https://erp3.example.com/api", "api_key": None}})
    assert "api_key" not in stored()

    rows = db.query(AuditLog).filter(AuditLog.tenant_id == tenant.id, AuditLog.entity_id == iid).all()
    dump = " ".join(f"{a.old_value} {a.new_value} {a.details}" for a in rows)
    assert "KEY-ONE-111" not in dump and "KEY-TWO-222" not in dump
    assert "[REDACTED]" in dump


def test_sync_failures_return_only_safe_codes(db, tenant, admin_user, csv_base, monkeypatch):
    h = _auth(tenant, admin_user)
    # CSV: soubor v sandboxu neexistuje -> kód, žádná serverová cesta
    iid = client.post("/api/integrations", headers=h, json={"name": "CSV", "type": "CSV", "config": {"products_csv_path": "missing.csv"}}).json()["id"]
    r = client.post(f"/api/integrations/{iid}/sync", headers=h)
    assert r.status_code == 200
    assert r.json()["error_details"] == [{"code": "CSV_FILE_NOT_FOUND", "error": sec.ERROR_MESSAGES["CSV_FILE_NOT_FOUND"]}]
    assert str(csv_base) not in r.text

    # REST: DNS vrátí privátní adresu -> odmítnuto před sítí, IP se neprozradí
    monkeypatch.setattr(sec, "default_resolver", lambda host, port: ["10.9.8.7"])
    iid = client.post("/api/integrations", headers=h, json={"name": "REST", "type": "REST", "config": {"base_url": "https://erp.example.com"}}).json()["id"]
    r = client.post(f"/api/integrations/{iid}/sync", headers=h)
    assert r.json()["error_details"][0]["code"] == "INTEGRATION_URL_REJECTED" and "10.9.8.7" not in r.text

    # Libovolná interní výjimka providera -> generický kód; text nikde (API, sync historie, audit)
    def boom(self):
        raise RuntimeError("connect to redis-internal:6379 failed, /etc/secrets/api.key")

    monkeypatch.setattr(RESTProductProvider, "get_products", boom)
    r = client.post(f"/api/integrations/{iid}/sync", headers=h)
    assert r.json()["error_details"] == [{"code": "INTEGRATION_SYNC_FAILED", "error": sec.ERROR_MESSAGES["INTEGRATION_SYNC_FAILED"]}]
    history = client.get(f"/api/integrations/{iid}/syncs", headers=h).text
    audit = " ".join(str(a.details) for a in db.query(AuditLog).filter(AuditLog.entity_id == iid).all())
    for text in (r.text, history, audit):
        assert "redis-internal" not in text and "/etc/secrets" not in text


def test_mock_integration_still_syncs(db, tenant, admin_user):
    h = _auth(tenant, admin_user)
    iid = client.post("/api/integrations", headers=h, json={"name": "Mock", "type": "MOCK", "config": {}}).json()["id"]
    r = client.post(f"/api/integrations/{iid}/sync", headers=h)
    assert r.status_code == 200 and r.json()["status"] == "SUCCESS" and r.json()["imported_products"] > 0
