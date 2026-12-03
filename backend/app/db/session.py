import sys

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker, DeclarativeBase

from app.core.config import settings


def application_name(argv: list[str] | None = None) -> str:
    """8A-SCALE-1F: `application_name` spojení = původce transakce v pg_stat_activity (provoz, harness zátěže).
    Explicitní DB_APPLICATION_NAME má přednost; jinak z příkazu procesu: celery worker → `esl-worker:<fronty z -Q>`,
    beat → `esl-beat`, ostatní → `esl-<název programu>` (uvicorn = API). PostgreSQL bere nejvýš 63 znaků."""
    if settings.DB_APPLICATION_NAME:
        return settings.DB_APPLICATION_NAME[:63]
    args = list(sys.argv if argv is None else argv)
    program = (args[0].replace("\\", "/").rsplit("/", 1)[-1] if args else "") or "python"
    if args and "celery" in args[0].replace("\\", "/").rsplit("/", 2)[-2:]:  # celery i python -m celery
        if "beat" in args:
            return "esl-beat"
        queues = "celery"
        for index, arg in enumerate(args):
            if arg in ("-Q", "--queues") and index + 1 < len(args):
                queues = args[index + 1]
            elif arg.startswith("--queues="):
                queues = arg.split("=", 1)[1]
        return f"esl-worker:{queues}"[:63]
    return f"esl-{program.removesuffix('.py')}"[:63]


# PERF-2A: velikost poolu na PROCES je explicitní (výchozí = dosavadní SQLAlchemy defaulty 5 + 10).
# Celery workery/beat ji v produkci snižují (docker-compose.prod.yml) — hlídá DB connection budget.
engine = create_engine(
    settings.DATABASE_URL, pool_pre_ping=True, future=True,
    pool_size=settings.DB_POOL_SIZE, max_overflow=settings.DB_MAX_OVERFLOW,
    connect_args={"application_name": application_name()},
)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine, future=True)


class Base(DeclarativeBase):
    pass


def get_db():
    """FastAPI dependency — jedna DB session na request."""
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
