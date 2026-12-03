"""
DEPLOY-2: production startup guard.

Aktivní VÝHRADNĚ při `ENVIRONMENT=production` — development/test chování se
nemění (funkce jsou no-op). Volá se:

- `app/main.py`      (API, každý uvicorn worker proces)   -> config + schema
- `app/worker.py`    (Celery worker, Celery beat, CLI)     -> config + schema
- `alembic/env.py`   (migrate job)                         -> JEN config

Rozdělení: migrate job musí běžet právě ve chvíli, kdy DB ještě NENÍ na head,
proto schema kontrolu nedělá; API/worker/beat naopak odmítnou start se
schématem, které neodpovídá kódu (nová verze aplikace před migrací, nebo stará
verze workeru/beatu proti novějšímu schématu).

Chybové zprávy NIKDY neobsahují hodnotu secretu/hesla/URL — jen jméno proměnné
a důvod.
"""
from __future__ import annotations

import logging
from urllib.parse import urlsplit

from app.core.config import Settings, settings as default_settings

logger = logging.getLogger(__name__)

JWT_MIN_LENGTH = 32

# Známé veřejné/výchozí hodnoty (config default, .env.example, .env.production.example).
KNOWN_DEFAULT_JWT_SECRETS = frozenset({
    "CHANGE_ME_IN_PRODUCTION",
    "change-me-to-a-long-random-string",
    "change-me",
    "changeme",
    "secret",
    "jwt-secret",
})
_PLACEHOLDER_MARKERS = ("change_me", "change-me", "changeme", "replace_me", "replace-me", "generate", "placeholder", "example")

WEAK_DB_PASSWORDS = frozenset({
    "esl", "postgres", "password", "admin", "root", "changeme", "change_me", "change-me", "secret", "test", "123456",
})
DB_PASSWORD_MIN_LENGTH = 16
_LOCAL_HOSTS = frozenset({"localhost", "127.0.0.1", "0.0.0.0", "::1", "[::1]"})


class ProductionConfigError(RuntimeError):
    """Production start odmítnut. `problems` = seznam důvodů bez citlivých hodnot."""

    def __init__(self, problems: list[str]):
        self.problems = problems
        super().__init__(
            "Production startup guard odmítl start (ENVIRONMENT=production):\n  - " + "\n  - ".join(problems)
        )


def _looks_like_placeholder(value: str) -> bool:
    lowered = value.lower()
    return any(marker in lowered for marker in _PLACEHOLDER_MARKERS)


def _check_jwt(s: Settings) -> list[str]:
    secret = s.JWT_SECRET_KEY or ""
    if secret in KNOWN_DEFAULT_JWT_SECRETS or _looks_like_placeholder(secret):
        return ["JWT_SECRET_KEY je známá výchozí/placeholder hodnota"]
    if len(secret) < JWT_MIN_LENGTH:
        return [f"JWT_SECRET_KEY je příliš krátký (minimum {JWT_MIN_LENGTH} znaků)"]
    return []


def _check_database(s: Settings) -> list[str]:
    from sqlalchemy.engine.url import make_url

    try:
        url = make_url(s.DATABASE_URL)
    except Exception:  # noqa: BLE001
        return ["DATABASE_URL nelze zparsovat"]
    password = url.password or ""
    if not password:
        return ["DATABASE_URL nemá heslo"]
    if (
        password.lower() in WEAK_DB_PASSWORDS
        or password == (url.username or "")
        or _looks_like_placeholder(password)
        or len(password) < DB_PASSWORD_MIN_LENGTH
    ):
        return [f"DATABASE_URL používá výchozí/slabé heslo (minimum {DB_PASSWORD_MIN_LENGTH} znaků, ne výchozí hodnoty)"]
    return []


def _check_redis_urls(s: Settings) -> list[str]:
    problems = []
    for name in ("REDIS_URL", "CELERY_BROKER_URL", "CELERY_RESULT_BACKEND"):
        value = getattr(s, name) or ""
        parts = urlsplit(value)
        if parts.scheme in ("redis", "rediss"):
            if not parts.password:
                problems.append(f"{name} nemá autentizaci (očekáváno redis://:<heslo>@host...)")
            elif _looks_like_placeholder(parts.password):
                problems.append(f"{name} používá placeholder heslo")
    return problems


def _check_cors(s: Settings) -> list[str]:
    problems = []
    for origin in s.CORS_ORIGINS or []:
        origin = origin.strip()
        if origin == "*" or "*" in origin:
            problems.append("CORS_ORIGINS obsahuje wildcard")
            continue
        parts = urlsplit(origin)
        host = (parts.hostname or "").lower()
        if parts.scheme != "https":
            problems.append("CORS_ORIGINS obsahuje ne-HTTPS origin")
        if host in _LOCAL_HOSTS or host.endswith(".localhost"):
            problems.append("CORS_ORIGINS obsahuje localhost origin")
    return sorted(set(problems))


def _check_smtp(s: Settings) -> list[str]:
    """NOTIFY-2: validace jen pokud je e-mailový kanál zapnutý (default vypnutý = OK)."""
    if not s.NOTIFY_EMAIL_ENABLED:
        return []
    problems = []
    if not s.SMTP_HOST.strip():
        problems.append("NOTIFY_EMAIL_ENABLED=true vyžaduje SMTP_HOST")
    if not s.SMTP_FROM.strip() or "@" not in s.SMTP_FROM:
        problems.append("NOTIFY_EMAIL_ENABLED=true vyžaduje platný SMTP_FROM")
    if not (0 < s.SMTP_PORT < 65536):
        problems.append("SMTP_PORT je mimo rozsah")
    security = s.SMTP_SECURITY.strip().lower()
    if security not in ("starttls", "ssl", "none"):
        problems.append("SMTP_SECURITY musí být starttls | ssl | none")
    elif security == "none" and not s.SMTP_ALLOW_INSECURE:
        problems.append("SMTP_SECURITY=none (nešifrované SMTP) vyžaduje explicitní SMTP_ALLOW_INSECURE=true")
    if s.SMTP_USERNAME and (not s.SMTP_PASSWORD or _looks_like_placeholder(s.SMTP_PASSWORD)):
        problems.append("SMTP_USERNAME je nastaven, ale SMTP_PASSWORD chybí nebo je placeholder")
    if not s.PUBLIC_BASE_URL.startswith("https://"):
        problems.append("PUBLIC_BASE_URL musí být https:// (odkazy v e-mailech)")
    if not (0 < s.SMTP_TIMEOUT_SECONDS <= 60):
        problems.append("SMTP_TIMEOUT_SECONDS musí být v rozsahu (0, 60]")
    return problems


def validate_production_config(s: Settings) -> list[str]:
    """Čistě konfigurační kontroly (bez DB). Vrací seznam problémů; prázdný = OK."""
    problems: list[str] = []
    problems += _check_jwt(s)
    if s.DEBUG:
        problems.append("DEBUG=true není v production povolené")
    problems += _check_database(s)
    problems += _check_redis_urls(s)
    problems += _check_cors(s)
    problems += _check_smtp(s)
    if s.INTEGRATION_ALLOW_PRIVATE_NETWORK:
        problems.append("INTEGRATION_ALLOW_PRIVATE_NETWORK je jen pro vývoj a v production není povolená (SSRF)")
    if not s.RATE_LIMIT_ENABLED:
        problems.append("RATE_LIMIT_ENABLED=false není v production povolené (login brute force)")
    if s.E2E_FAST_SCHEDULE:
        problems.append("E2E_FAST_SCHEDULE je testovací konfigurace a v production není povolená")
    # SEC-PROD-4
    if s.ENABLE_API_DOCS:
        problems.append("ENABLE_API_DOCS=true není v production povolené (/docs, /redoc, /openapi.json)")
    from app.core.secret_box import key_problems
    problems += key_problems(s)          # šifrovací klíč: integrace i tajemství MFA (app/services/mfa_service.py)
    # 8A-2B-12A / 12B
    if not s.MFA_REQUIRED_FOR_ADMINS:
        problems.append("MFA_REQUIRED_FOR_ADMINS=false není v production povolené (MFA správců je povinné)")
    if not s.RETENTION_ENABLED:
        problems.append("RETENTION_ENABLED=false není v production povolené (retence osobních údajů musí běžet)")
    if s.ACCESS_TOKEN_EXPIRE_MINUTES > 60:
        problems.append("ACCESS_TOKEN_EXPIRE_MINUTES je delší než 60 minut (access token má být krátký; výchozí 15)")
    return problems


def check_runtime_database(engine=None, s: Settings | None = None) -> list[str]:
    """
    SEC-PROD-4 (jen API/worker/beat, ne migrate job):
    - runtime DB účet nesmí být SUPERUSER / CREATEDB / CREATEROLE / BYPASSRLS / REPLICATION,
    - existují-li integration secrets (šifrované i legacy plaintext), musí být nastaven šifrovací klíč.
    """
    from sqlalchemy import text

    from app.core.logging_config import is_sensitive_key
    from app.db_roles import check_runtime_role

    s = s or default_settings
    if engine is None:
        from app.db.session import engine as default_engine
        engine = default_engine
    problems: list[str] = []
    try:
        with engine.connect() as conn:
            problems += check_runtime_role(conn).problems
            configs = [row[0] for row in conn.execute(text("SELECT config FROM integrations"))]
    except Exception as exc:  # noqa: BLE001 — fail closed
        return [f"nelze ověřit DB oprávnění ({type(exc).__name__})"]
    has_secrets = any(
        isinstance(cfg, dict) and any(is_sensitive_key(k) and v for k, v in cfg.items()) for cfg in configs
    )
    if has_secrets and not s.INTEGRATION_ENCRYPTION_KEY.strip():
        problems.append("v DB jsou integration secrets, ale INTEGRATION_ENCRYPTION_KEY není nastaven")
    return problems


def check_schema_at_head(engine=None) -> list[str]:
    """DB Alembic revize musí přesně odpovídat head(s) v kódu tohoto image."""
    from sqlalchemy import text

    from app.services.ops_service import expected_alembic_heads

    if engine is None:
        from app.db.session import engine as default_engine
        engine = default_engine
    try:
        with engine.connect() as conn:
            current = sorted(r[0] for r in conn.execute(text("SELECT version_num FROM alembic_version")))
    except Exception as exc:  # noqa: BLE001 — bez ověřeného schématu se nestartuje (fail closed)
        return [f"nelze ověřit DB schéma ({type(exc).__name__}) — běží DB a proběhl migrate job?"]
    heads = sorted(expected_alembic_heads())
    if current != heads:
        return [f"DB schéma neodpovídá kódu: DB revize {current or '[žádná]'}, kód očekává {heads} — spusť migrate job"]
    return []


_verified: set[str] = set()


def enforce_production_guard(*, check_schema: bool, s: Settings | None = None, engine=None) -> None:
    """
    No-op mimo production. V production vyhodí ProductionConfigError s důvody.
    Úspěšné ověření se v procesu cachuje (API i worker importují oba moduly).
    """
    s = s or default_settings
    if not s.is_production:
        return
    key = "config+schema" if check_schema else "config"
    if key in _verified:
        return
    problems = validate_production_config(s)
    if check_schema and not problems:
        problems += check_schema_at_head(engine)
        if not problems:
            problems += check_runtime_database(engine, s)
    if problems:
        logger.critical("production_startup_guard_failed", extra={"problems": problems})
        raise ProductionConfigError(problems)
    _verified.add(key)
    if check_schema:
        _verified.add("config")
    logger.info("production_startup_guard_passed", extra={"schema_checked": check_schema})
