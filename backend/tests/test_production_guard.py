"""
DEPLOY-2 — production startup guard, API docs, CORS, seed safety a Alembic advisory lock.

Guard je aktivní VÝHRADNĚ při ENVIRONMENT=production; dev/test se nesmí změnit.
Import-time chování (API/worker/alembic) se ověřuje v subprocesu, aby se
nezměnil stav tohoto pytest procesu.

Spouštění: `docker compose exec backend python -m pytest tests/test_production_guard.py -v`
"""
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text

from app.core import production_guard as guard
from app.core.config import Settings, settings
from app.core.production_guard import (
    ProductionConfigError, check_schema_at_head, enforce_production_guard, validate_production_config,
)

BACKEND_DIR = Path(__file__).resolve().parents[1]

STRONG_JWT = "k" * 20 + "9f3a1c7e5b2d4f6a8c0e"      # 40 znaků, bez placeholder markerů
STRONG_DB_PW = "Zq7xW2pL9vR4tY8u"                     # 16 znaků
STRONG_REDIS_PW = "Rd5pQ8wE2rT6yU1i"


def _prod(**overrides) -> Settings:
    values = dict(
        ENVIRONMENT="production",
        DEBUG=False,
        JWT_SECRET_KEY=STRONG_JWT,
        DATABASE_URL=f"postgresql+psycopg2://esl_app:{STRONG_DB_PW}@db:5432/esl_management",
        REDIS_URL=f"redis://:{STRONG_REDIS_PW}@redis:6379/0",
        CELERY_BROKER_URL=f"redis://:{STRONG_REDIS_PW}@redis:6379/0",
        CELERY_RESULT_BACKEND=f"redis://:{STRONG_REDIS_PW}@redis:6379/1",
        CORS_ORIGINS=[],
        INTEGRATION_ENCRYPTION_KEY="AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8",  # SEC-PROD-4: klíč je v production povinný
        MFA_REQUIRED_FOR_ADMINS=True, RETENTION_ENABLED=True,  # 8A-2B-12A / 12B: v production povinné
    )
    values.update(overrides)
    return Settings(_env_file=None, **values)


def _prod_env(**overrides) -> dict:
    env = dict(os.environ)
    env.update({
        "ENVIRONMENT": "production", "DEBUG": "false", "JWT_SECRET_KEY": STRONG_JWT,
        "DATABASE_URL": f"postgresql+psycopg2://esl_app:{STRONG_DB_PW}@db:5432/esl_management",
        "REDIS_URL": f"redis://:{STRONG_REDIS_PW}@redis:6379/0",
        "CELERY_BROKER_URL": f"redis://:{STRONG_REDIS_PW}@redis:6379/0",
        "CELERY_RESULT_BACKEND": f"redis://:{STRONG_REDIS_PW}@redis:6379/1",
        "CORS_ORIGINS": "[]", "INTEGRATION_ENCRYPTION_KEY": "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8",
        "MFA_REQUIRED_FOR_ADMINS": "true", "RETENTION_ENABLED": "true",
    })
    env.pop("ENABLE_API_DOCS", None)
    env.update(overrides)
    return env


def _run(code: str, env: dict) -> subprocess.CompletedProcess:
    return subprocess.run([sys.executable, "-c", code], cwd=BACKEND_DIR, env=env,
                          capture_output=True, text=True, timeout=120)


# =====================================================================================
# 1. Konfigurační kontroly
# =====================================================================================

def test_valid_production_config_passes():
    assert validate_production_config(_prod()) == []


@pytest.mark.parametrize("jwt, reason", [
    ("CHANGE_ME_IN_PRODUCTION", "výchozí"),
    ("change-me-to-a-long-random-string", "výchozí"),
    ("CHANGE_ME_openssl_rand_hex_32_padding_padding", "výchozí"),
    ("short-but-random-9f3a", "krátký"),
])
def test_bad_jwt_secret_rejected_without_leaking_value(jwt, reason):
    problems = validate_production_config(_prod(JWT_SECRET_KEY=jwt))
    assert any("JWT_SECRET_KEY" in p and reason in p for p in problems)
    assert all(jwt not in p for p in problems)


def test_debug_true_rejected():
    assert any("DEBUG" in p for p in validate_production_config(_prod(DEBUG=True)))


@pytest.mark.parametrize("url, secret", [
    ("postgresql+psycopg2://esl:esl@db:5432/esl_management", "esl@"),
    ("postgresql+psycopg2://esl_app@db:5432/esl_management", None),
    ("postgresql+psycopg2://esl_app:postgres@db:5432/x", "postgres@"),
    ("postgresql+psycopg2://esl_app:Short1pw@db:5432/x", "Short1pw"),
    ("postgresql+psycopg2://esl_app:CHANGE_ME_openssl_rand_hex_32@db:5432/x", "CHANGE_ME_openssl"),
])
def test_insecure_db_credentials_rejected(url, secret):
    problems = validate_production_config(_prod(DATABASE_URL=url))
    assert any("DATABASE_URL" in p for p in problems)
    if secret:
        assert all(secret not in p for p in problems)


@pytest.mark.parametrize("var", ["REDIS_URL", "CELERY_BROKER_URL", "CELERY_RESULT_BACKEND"])
def test_redis_without_auth_rejected(var):
    problems = validate_production_config(_prod(**{var: "redis://redis:6379/0"}))
    assert any(var in p and "autentizaci" in p for p in problems)


@pytest.mark.parametrize("origins, expected", [
    (["*"], "wildcard"),
    (["https://*.example.com"], "wildcard"),
    (["http://esl.example.com"], "ne-HTTPS"),
    (["https://localhost:3000"], "localhost"),
    (["http://127.0.0.1:3000"], "localhost"),
])
def test_bad_cors_rejected(origins, expected):
    problems = validate_production_config(_prod(CORS_ORIGINS=origins))
    assert any(expected in p for p in problems)


def test_https_cors_origin_and_empty_cors_allowed():
    assert validate_production_config(_prod(CORS_ORIGINS=["https://esl.example.com"])) == []
    assert validate_production_config(_prod(CORS_ORIGINS=[])) == []


# =====================================================================================
# 2. Dev/test guardem blokované NEJSOU
# =====================================================================================

def test_guard_is_noop_outside_production():
    dev = Settings(_env_file=None, ENVIRONMENT="development", DEBUG=True, JWT_SECRET_KEY="CHANGE_ME_IN_PRODUCTION",
                   DATABASE_URL="postgresql+psycopg2://esl:esl@db:5432/x", REDIS_URL="redis://redis:6379/0",
                   CORS_ORIGINS=["*"])
    enforce_production_guard(check_schema=True, s=dev)  # nesmí vyhodit
    assert settings.is_production is False  # aktuální test prostředí


def test_enforce_raises_with_all_problems_and_no_secret_values():
    bad = _prod(JWT_SECRET_KEY="CHANGE_ME_IN_PRODUCTION", DEBUG=True, REDIS_URL="redis://redis:6379/0")
    with pytest.raises(ProductionConfigError) as exc:
        enforce_production_guard(check_schema=False, s=bad)
    message = str(exc.value)
    assert "JWT_SECRET_KEY" in message and "DEBUG" in message and "REDIS_URL" in message
    assert "CHANGE_ME_IN_PRODUCTION" not in message
    assert STRONG_DB_PW not in message


# =====================================================================================
# 3. Schema mismatch
# =====================================================================================

def _sqlite_with_revision(revision: str | None):
    engine = create_engine("sqlite://")
    if revision is not None:
        with engine.begin() as conn:
            conn.execute(text("CREATE TABLE alembic_version (version_num VARCHAR(32))"))
            conn.execute(text("INSERT INTO alembic_version VALUES (:v)"), {"v": revision})
    return engine


def test_schema_at_head_passes_for_test_database():
    assert check_schema_at_head() == []  # test DB je po conftest `alembic upgrade head`


def test_schema_mismatch_is_rejected():
    problems = check_schema_at_head(_sqlite_with_revision("b4c5d6e7f8a9"))
    assert len(problems) == 1 and "neodpovídá" in problems[0] and "migrate" in problems[0]


def test_schema_unverifiable_fails_closed():
    problems = check_schema_at_head(_sqlite_with_revision(None))
    assert problems and "nelze ověřit" in problems[0]


def test_enforce_with_schema_mismatch_raises():
    guard._verified.clear()
    with pytest.raises(ProductionConfigError) as exc:
        enforce_production_guard(check_schema=True, s=_prod(), engine=_sqlite_with_revision("b4c5d6e7f8a9"))
    assert "DB schéma neodpovídá" in str(exc.value)
    guard._verified.clear()


# =====================================================================================
# 4. Import-time guard v API / workeru / alembic (subprocess)
# =====================================================================================

def test_api_import_refused_in_production_with_bad_config():
    result = _run("import app.main", _prod_env(JWT_SECRET_KEY="CHANGE_ME_IN_PRODUCTION"))
    assert result.returncode != 0
    assert "ProductionConfigError" in result.stderr and "JWT_SECRET_KEY" in result.stderr
    assert "CHANGE_ME_IN_PRODUCTION" not in result.stderr + result.stdout


def test_worker_and_beat_import_refused_in_production_with_bad_config():
    result = _run("import app.worker", _prod_env(REDIS_URL="redis://redis:6379/0", CELERY_BROKER_URL="redis://redis:6379/0"))
    assert result.returncode != 0
    assert "ProductionConfigError" in result.stderr and "CELERY_BROKER_URL" in result.stderr


def test_alembic_migrate_refused_in_production_with_bad_config():
    result = subprocess.run(["alembic", "current"], cwd=BACKEND_DIR, env=_prod_env(DEBUG="true"),
                            capture_output=True, text=True, timeout=120)
    assert result.returncode != 0
    assert "DEBUG" in result.stderr


def test_alembic_env_guard_does_not_check_schema():
    """migrate musí projít i když DB ještě není na head -> env.py volá check_schema=False."""
    source = (BACKEND_DIR / "alembic" / "env.py").read_text(encoding="utf-8")
    assert "enforce_production_guard(check_schema=False)" in source


# =====================================================================================
# 5. API docs + CORS (dev vs production)
# =====================================================================================

_INSPECT_APP = """
import json
import app.core.production_guard as g
g.enforce_production_guard = lambda **k: None   # jen docs/CORS, config guard testován výše
import app.main
from fastapi.testclient import TestClient
from starlette.middleware.cors import CORSMiddleware
c = TestClient(app.main.app)
print(json.dumps({
    "docs": c.get("/docs").status_code, "redoc": c.get("/redoc").status_code,
    "openapi": c.get("/openapi.json").status_code, "live": c.get("/api/health/live").status_code,
    "cors": any(m.cls is CORSMiddleware for m in app.main.app.user_middleware),
}))
"""


def _inspect(env):
    import json
    result = _run(_INSPECT_APP, env)
    assert result.returncode == 0, result.stderr[-2000:]
    return json.loads(result.stdout.strip().splitlines()[-1])


def test_dev_keeps_docs_and_cors():
    env = dict(os.environ)
    env.pop("ENABLE_API_DOCS", None)
    env.update({"ENVIRONMENT": "development", "CORS_ORIGINS": '["http://localhost:3000"]'})
    out = _inspect(env)
    assert out == {"docs": 200, "redoc": 200, "openapi": 200, "live": 200, "cors": True}


def test_production_disables_docs_and_cors_by_default():
    out = _inspect(_prod_env())
    assert out == {"docs": 404, "redoc": 404, "openapi": 404, "live": 200, "cors": False}


def test_production_docs_can_be_explicitly_enabled():
    out = _inspect(_prod_env(ENABLE_API_DOCS="true"))
    assert out["docs"] == 200 and out["openapi"] == 200


def test_api_docs_setting_defaults():
    assert Settings(_env_file=None, ENVIRONMENT="development").api_docs_enabled is True
    assert Settings(_env_file=None, ENVIRONMENT="production").api_docs_enabled is False
    assert Settings(_env_file=None, ENVIRONMENT="production", ENABLE_API_DOCS=True).api_docs_enabled is True


# =====================================================================================
# 6. Alembic advisory lock
# =====================================================================================

def test_concurrent_migration_waits_for_advisory_lock():
    """Držený advisory lock (= jiný běžící migrate) zablokuje `alembic upgrade head`, dokud se neuvolní."""
    from alembic import command
    from alembic.config import Config

    from app.db.session import engine

    key = 7_302_845_117_041_915
    cfg = Config(str(BACKEND_DIR / "alembic.ini"))
    done = threading.Event()
    errors: list[BaseException] = []

    def _migrate():
        try:
            command.upgrade(cfg, "head")
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)
        finally:
            done.set()

    holder = engine.connect()
    try:
        holder.execute(text("SELECT pg_advisory_lock(:k)"), {"k": key})
        holder.commit()
        thread = threading.Thread(target=_migrate, daemon=True)
        thread.start()
        time.sleep(2.0)
        assert not done.is_set(), "migrace neměla projít, dokud jiný proces drží advisory lock"
    finally:
        holder.execute(text("SELECT pg_advisory_unlock(:k)"), {"k": key})
        holder.commit()
        holder.close()
    assert done.wait(60), "migrace po uvolnění locku nedoběhla"
    assert errors == []
    with engine.connect() as conn:
        held = conn.execute(text("SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objid = :lo"),
                            {"lo": key & 0xFFFFFFFF}).scalar()
    assert held == 0  # migrace lock po sobě uvolnila


# =====================================================================================
# 7. Seed safety
# =====================================================================================

def test_production_seed_requires_opt_in(monkeypatch):
    from app import seed as seed_module

    monkeypatch.setattr(settings, "ENVIRONMENT", "production")
    monkeypatch.delenv("ESL_SEED_ALLOW_PRODUCTION", raising=False)
    monkeypatch.setattr(seed_module.Base.metadata, "create_all", lambda *a, **k: pytest.fail("create_all v production"))
    with pytest.raises(SystemExit) as exc:
        seed_module.seed()
    assert "ESL_SEED_ALLOW_PRODUCTION" in str(exc.value)


@pytest.mark.parametrize("password", ["", "short", "ChangeMe123!", "CHANGE_ME_min_12_chars"])
def test_production_seed_rejects_weak_admin_password_without_printing_it(monkeypatch, capsys, password):
    from app import seed as seed_module

    monkeypatch.setattr(settings, "ENVIRONMENT", "production")
    monkeypatch.setenv("ESL_SEED_ALLOW_PRODUCTION", "true")
    monkeypatch.setenv("ESL_SEED_ADMIN_PASSWORD", password)
    monkeypatch.setattr(seed_module.Base.metadata, "create_all", lambda *a, **k: pytest.fail("create_all v production"))
    with pytest.raises(SystemExit) as exc:
        seed_module.seed()
    out = capsys.readouterr()
    assert "ESL_SEED_ADMIN_PASSWORD" in str(exc.value)
    if password:
        assert password not in str(exc.value) + out.out + out.err


def test_production_seed_accepts_strong_password_from_env(monkeypatch):
    from app import seed as seed_module

    monkeypatch.setenv("ESL_SEED_ALLOW_PRODUCTION", "true")
    monkeypatch.setenv("ESL_SEED_ADMIN_PASSWORD", "Strong-Admin-Pw-2026")
    assert seed_module._production_seed_admin_password() == "Strong-Admin-Pw-2026"


def test_dev_seed_path_unchanged():
    from app import seed as seed_module

    assert settings.is_production is False
    assert seed_module.DEV_ADMIN_PASSWORD == "ChangeMe123!"
