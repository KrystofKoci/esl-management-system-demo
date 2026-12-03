from logging.config import fileConfig

from sqlalchemy import engine_from_config, pool, text
from alembic import context

from app.core.config import settings
from app.core.production_guard import enforce_production_guard

# DEPLOY-2: migrate job v production — jen konfigurační kontroly (DB zde ještě
# legitimně NENÍ na head, schema kontrolu dělají až API/worker/beat).
enforce_production_guard(check_schema=False)
from app.db.session import Base
import app.models  # noqa: F401 -- registruje všechny modely do Base.metadata

config = context.config
config.set_main_option("sqlalchemy.url", settings.DATABASE_URL)

if config.config_file_name is not None:
    # OPS-2: disable_existing_loggers=False — default True by při in-process
    # migraci (tests/conftest.py) tiše vypnul všechny už vytvořené app loggery.
    fileConfig(config.config_file_name, disable_existing_loggers=False)

target_metadata = Base.metadata


def run_migrations_offline() -> None:
    url = config.get_main_option("sqlalchemy.url")
    context.configure(url=url, target_metadata=target_metadata, literal_binds=True, dialect_opts={"paramstyle": "named"})
    with context.begin_transaction():
        context.run_migrations()


# DEPLOY-2: session-level PostgreSQL advisory lock kolem celé migrace — dva
# souběžné `alembic upgrade head` (dva migrate joby, ruční běh během deploye)
# se seřadí: druhý počká, pak uvidí už migrovanou DB (alembic_version) a nic
# nezopakuje. Konstantní klíč = "esl_management alembic" (libovolné pevné int8).
MIGRATION_ADVISORY_LOCK_KEY = 7_302_845_117_041_915


def run_migrations_online() -> None:
    connectable = engine_from_config(config.get_section(config.config_ini_section, {}), prefix="sqlalchemy.", poolclass=pool.NullPool)
    with connectable.connect() as connection:
        use_lock = connection.dialect.name == "postgresql"
        if use_lock:
            connection.execute(text("SELECT pg_advisory_lock(:key)"), {"key": MIGRATION_ADVISORY_LOCK_KEY})
            # Ukončit autobegin transakci — session-level lock drží dál až do unlock/odpojení.
            connection.commit()
        try:
            context.configure(connection=connection, target_metadata=target_metadata)
            with context.begin_transaction():
                context.run_migrations()
        finally:
            if use_lock:
                connection.rollback()  # případná nedokončená transakce po chybě migrace
                connection.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": MIGRATION_ADVISORY_LOCK_KEY})
                connection.commit()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
