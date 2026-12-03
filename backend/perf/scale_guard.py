"""
8A-SCALE-1: fail-closed pojistka zátěžového testu. Stejná konfigurační kontrola jako perf/guard.py (ENVIRONMENT=benchmark,
marker stacku, databáze esl_bench na hostu db-bench, Redis redis-bench) + databáze smí obsahovat JEN tenanty `scale-*`
(nebo být prázdná před generátorem). DEV, test, E2E ani perf data esl-bench (tenanti bench-*) tak nejdou zaměnit.
"""
import os

from sqlalchemy import text

from perf import guard

TENANT_PREFIX = "scale-"


def enforce(db=None, *, allow_empty: bool = False) -> None:
    from app.core.config import settings

    result = guard.check_bench_config(settings, dict(os.environ))
    if not result.ok:
        guard.refuse(result.problems)
    if db is None:
        return
    name = db.execute(text("SELECT current_database()")).scalar()
    slugs = [row[0] for row in db.execute(text("SELECT slug FROM tenants"))]
    db.rollback()
    problems = []
    if name != guard.BENCH_DB_NAME:
        problems.append("připojená databáze není esl_bench")
    if any(not slug.startswith(TENANT_PREFIX) for slug in slugs):
        problems.append("databáze obsahuje tenanty mimo prefix scale- — nejde o stack esl-scale")
    if not slugs and not allow_empty:
        problems.append("databáze je prázdná — nejdřív perf.scale_seed")
    if problems:
        guard.refuse(problems)
