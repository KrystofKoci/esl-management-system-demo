"""
PERF-1: FAIL-CLOSED pojistka benchmark nástrojů (NEPRODUKČNÍ kód, v prod image není — `perf/`
se do bench-runner kontejneru jen připojuje jako volume, viz docker-compose.bench.yml).

Seed / reset / workloady smí běžet VÝHRADNĚ, pokud platí VŠE:
- ENVIRONMENT=benchmark (nikdy development/test/e2e/production),
- ESL_BENCH_STACK=esl-bench (marker nastavený jen v benchmark compose),
- DATABASE_URL míří na host `db-bench` a databázi `esl_bench` (a nikdy na známé dev/test/e2e DB),
- REDIS_URL / CELERY_* míří na host `redis-bench`,
- připojená DB to skutečně potvrzuje (`current_database()`), je na Alembic head,
- v DB nejsou žádní tenanti mimo prefix `bench-` (ochrana proti záměně s dev/prod daty).
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from urllib.parse import urlsplit

from sqlalchemy.engine.url import make_url

BENCH_ENVIRONMENT = "benchmark"
BENCH_STACK_MARKER = "esl-bench"
BENCH_DB_NAME = "esl_bench"
BENCH_DB_HOST = "db-bench"
BENCH_REDIS_HOST = "redis-bench"
BENCH_TENANT_PREFIX = "bench-"
FORBIDDEN_DB_NAMES = frozenset({"esl_management", "esl_management_test", "esl_e2e", "postgres"})
FORBIDDEN_DB_HOSTS = frozenset({"db", "db-e2e", "localhost", "127.0.0.1"})


class BenchRefused(SystemExit):
    """Benchmark nástroj odmítnut. Zpráva nikdy neobsahuje hesla/URL."""


@dataclass(frozen=True)
class GuardResult:
    problems: list[str]

    @property
    def ok(self) -> bool:
        return not self.problems


def check_bench_config(settings, env: dict[str, str]) -> GuardResult:
    """Čistě konfigurační kontrola (bez DB). Prázdný seznam = OK."""
    problems: list[str] = []
    environment = (getattr(settings, "ENVIRONMENT", "") or "").strip().lower()
    if environment != BENCH_ENVIRONMENT:
        problems.append("ENVIRONMENT musí být přesně 'benchmark'")
    if env.get("ESL_BENCH_STACK", "") != BENCH_STACK_MARKER:
        problems.append("ESL_BENCH_STACK marker chybí nebo nesouhlasí (běží jen v benchmark compose)")
    try:
        url = make_url(settings.DATABASE_URL)
        if url.database in FORBIDDEN_DB_NAMES:
            problems.append("DATABASE_URL míří na zakázanou (dev/test/e2e) databázi")
        if url.database != BENCH_DB_NAME:
            problems.append(f"DATABASE_URL musí mířit na databázi '{BENCH_DB_NAME}'")
        if url.host in FORBIDDEN_DB_HOSTS or url.host != BENCH_DB_HOST:
            problems.append(f"DATABASE_URL musí mířit na host '{BENCH_DB_HOST}'")
    except Exception:  # noqa: BLE001
        problems.append("DATABASE_URL nelze zparsovat")
    for name in ("REDIS_URL", "CELERY_BROKER_URL", "CELERY_RESULT_BACKEND"):
        if urlsplit(getattr(settings, name, "") or "").hostname != BENCH_REDIS_HOST:
            problems.append(f"{name} musí mířit na host '{BENCH_REDIS_HOST}'")
    if getattr(settings, "NOTIFY_EMAIL_ENABLED", False):
        problems.append("NOTIFY_EMAIL_ENABLED musí být v benchmarku vypnuté")
    return GuardResult(problems)


def check_bench_tenants(slugs: set[str]) -> GuardResult:
    foreign = {s for s in slugs if not s.startswith(BENCH_TENANT_PREFIX)}
    if foreign:
        return GuardResult([f"DB obsahuje {len(foreign)} ne-benchmark tenant(y) — nejde o benchmark databázi"])
    return GuardResult([])


def check_bench_database(db) -> GuardResult:
    """Kontrola skutečně připojené DB: jméno, Alembic head, žádní cizí tenanti."""
    from sqlalchemy import text

    from app.core.production_guard import check_schema_at_head

    current_db = db.execute(text("SELECT current_database()")).scalar()
    if current_db != BENCH_DB_NAME:
        return GuardResult([f"připojená databáze není '{BENCH_DB_NAME}'"])
    problems = check_schema_at_head(db.get_bind())
    if problems:
        return GuardResult(problems)
    return check_bench_tenants({row[0] for row in db.execute(text("SELECT slug FROM tenants"))})


def refuse(problems: list[str]) -> None:
    raise BenchRefused("[bench] ODMÍTNUTO:\n  - " + "\n  - ".join(problems))


def enforce(db=None, *, settings=None, env: dict[str, str] | None = None) -> None:
    """Konfigurační guard vždy; DB guard, pokud je předaná session."""
    if settings is None:
        from app.core.config import settings as app_settings
        settings = app_settings
    result = check_bench_config(settings, dict(os.environ) if env is None else env)
    if not result.ok:
        refuse(result.problems)
    if db is not None:
        result = check_bench_database(db)
        if not result.ok:
            refuse(result.problems)
