"""
PERF-1: benchmark nástroje (backend/perf/) smí běžet VÝHRADNĚ proti izolovanému stacku esl-bench.
Čistě konfigurační testy guardu — žádná DB, žádný seed, žádný zápis.
"""
from types import SimpleNamespace

import pytest

from perf import guard

BENCH_ENV = {"ESL_BENCH_STACK": "esl-bench"}


def _settings(**overrides):
    base = dict(
        ENVIRONMENT="benchmark",
        DATABASE_URL="postgresql+psycopg2://esl_bench:x@db-bench:5432/esl_bench",
        REDIS_URL="redis://:x@redis-bench:6379/0",
        CELERY_BROKER_URL="redis://:x@redis-bench:6379/0",
        CELERY_RESULT_BACKEND="redis://:x@redis-bench:6379/1",
        NOTIFY_EMAIL_ENABLED=False,
    )
    base.update(overrides)
    return SimpleNamespace(**base)


def test_bench_config_accepted():
    assert guard.check_bench_config(_settings(), BENCH_ENV).ok


@pytest.mark.parametrize("url", [
    "postgresql+psycopg2://esl:esl@db:5432/esl_management",            # dev
    "postgresql+psycopg2://esl:esl@db:5432/esl_management_test",       # pytest
    "postgresql+psycopg2://esl_e2e:x@db-e2e:5432/esl_e2e",             # E2E
    "postgresql+psycopg2://esl_bench:x@db:5432/esl_bench",             # správné jméno, dev host
    "postgresql+psycopg2://esl_bench:x@localhost:5432/esl_bench",      # host port dev DB
    "postgresql+psycopg2://app:x@db:5432/esl_prod",                    # production-like
])
def test_non_bench_database_refused(url):
    result = guard.check_bench_config(_settings(DATABASE_URL=url), BENCH_ENV)
    assert not result.ok
    assert any("DATABASE_URL" in p for p in result.problems)


@pytest.mark.parametrize("environment", ["development", "test", "e2e", "production", ""])
def test_wrong_environment_refused(environment):
    assert not guard.check_bench_config(_settings(ENVIRONMENT=environment), BENCH_ENV).ok


def test_missing_stack_marker_refused():
    assert not guard.check_bench_config(_settings(), {}).ok
    assert not guard.check_bench_config(_settings(), {"ESL_BENCH_STACK": "esl-e2e"}).ok


@pytest.mark.parametrize("name", ["REDIS_URL", "CELERY_BROKER_URL", "CELERY_RESULT_BACKEND"])
def test_dev_redis_refused(name):
    assert not guard.check_bench_config(_settings(**{name: "redis://redis:6379/0"}), BENCH_ENV).ok


def test_email_enabled_refused():
    assert not guard.check_bench_config(_settings(NOTIFY_EMAIL_ENABLED=True), BENCH_ENV).ok


def test_foreign_tenants_refused():
    assert guard.check_bench_tenants(set()).ok
    assert guard.check_bench_tenants({"bench-t0", "bench-search"}).ok
    assert not guard.check_bench_tenants({"bench-t0", "demo"}).ok


def test_enforce_raises_in_pytest_environment():
    """Aktuální (pytest) prostředí míří na esl_management_test — guard musí odmítnout."""
    with pytest.raises(guard.BenchRefused):
        guard.enforce(env={})
