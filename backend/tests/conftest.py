"""
Testovací fixtures. Používá se skutečná Postgres databáze, ale NIKDY ta
vývojářská (`esl_management`) — viz TEST-DB-1 blok níže, který PŘED jakýmkoliv
`app.*` importem přesměruje `DATABASE_URL`/`REDIS_URL`/`CELERY_*` na izolovanou
`esl_management_test` databázi (+ vyhrazené Redis DB indexy). Modely využívají
JSONB a nativní Postgres UUID sloupce, které SQLite nepodporuje kompatibilně.

Spouštění: `docker compose exec backend python -m pytest` (viz README).
"""
import os
import uuid

import pytest
from sqlalchemy import event, text
from sqlalchemy.engine.url import make_url
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

# =====================================================================================
# TEST-DB-1: tvrdá izolace od vývojářské databáze.
#
# `app/db/session.py` vytváří `engine`/`SessionLocal` JEDNOU, při prvním importu
# modulu, navázané na `settings.DATABASE_URL` PŘESNĚ V TEN OKAMŽIK (viz `app/core/
# config.py::get_settings` — `@lru_cache`, čte `os.environ` jen při první instanciaci).
# `app/worker.py::celery_app` a `app/adapters/esl/simulator.py::_redis_client` mají
# STEJNÝ vzor — modulová proměnná vytvořená jednou při importu. Protože v CELÉ
# aplikaci existuje jen JEDNO místo, které volá `create_engine()` (`app/db/session.py`),
# a všechny ostatní moduly (`esl_update_service.py`, `worker.py`, `seed.py`, FastAPI
# `get_db` dependency, ...) jen importují tuto SDÍLENOU `SessionLocal`/`engine`, stačí
# přebít `os.environ` PŘED prvním importem `app.*` v tomto procesu — každý pozdější
# (i nepřímý/lazy, např. `from app.worker import ...` uvnitř těla testu) import pak
# automaticky dostane engine/Celery/Redis navázané na izolované testovací zdroje,
# beze změny jediného řádku produkčního kódu.
#
# `docker compose exec backend python -m pytest` dědí prostředí KONTEJNERU (tj.
# `DATABASE_URL=...esl_management` z docker-compose.yml/.env) — bez tohoto bloku by
# pytest ticho běžel proti stejné, nikdy nečištěné vývojářské DB (přesně bug, který
# TEST-DB-1 řeší). Již BĚŽÍCÍ procesy (uvicorn/celery_worker/celery_beat) mají svoje
# VLASTNÍ, dávno ustálené prostředí — tento blok běží jen uvnitř TOHOTO pytest
# procesu a nijak je neovlivní.
# =====================================================================================

_ORIGINAL_DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql+psycopg2://esl:esl@db:5432/esl_management")
_TEST_DB_NAME = "esl_management_test"
# POZOR: `str(URL)`/`repr(URL)` v SQLAlchemy 1.4+/2.x heslo VŽDY nahradí `***`
# (bezpečnostní default) — pro SKUTEČNĚ použitelný connection string je nutné
# `render_as_string(hide_password=False)`. Použití `str(...)` by způsobilo, že
# by se engine pokoušel přihlásit heslem "***" (viz "password authentication
# failed" i přes správné DATABASE_URL v prostředí).
_ADMIN_DB_URL = make_url(_ORIGINAL_DATABASE_URL).set(database="postgres").render_as_string(hide_password=False)
_TEST_DATABASE_URL = make_url(_ORIGINAL_DATABASE_URL).set(database=_TEST_DB_NAME).render_as_string(hide_password=False)


def _swap_redis_db_index(url: str, new_index: int) -> str:
    base = url.rsplit("/", 1)[0]
    return f"{base}/{new_index}"


os.environ["DATABASE_URL"] = _TEST_DATABASE_URL
# Vyhrazené Redis DB indexy (0/1 jsou produkční — viz docker-compose.yml/.env),
# aby simulator/Celery broker/backend testů nikdy nesdílely klíčový prostor se
# ŽIVÝM `celery_worker`/`celery_beat` (ty poslouchají na indexu 0, takže na test
# indexech 2/3/4 zařazenou úlohu nikdy nezpracují — bod 7 zadání).
os.environ["REDIS_URL"] = _swap_redis_db_index(os.environ.get("REDIS_URL", "redis://redis:6379/0"), 2)
os.environ["CELERY_BROKER_URL"] = _swap_redis_db_index(os.environ.get("CELERY_BROKER_URL", "redis://redis:6379/0"), 3)
os.environ["CELERY_RESULT_BACKEND"] = _swap_redis_db_index(os.environ.get("CELERY_RESULT_BACKEND", "redis://redis:6379/1"), 4)
# PERF-2C: hromadné fan-outy (campaign/promo reconciliace, ERP sync) zpracují joby hned stejným
# kanonickým process_update_job (v pytestu neběží worker fronty `updates`). Asynchronní cestu
# (chunky, redelivery, crash/resume) testuje explicitně tests/test_perf_2c_fanout.py.
os.environ["ESL_UPDATE_DISPATCH"] = "inline"
# 8A-2B-12A: stávající testy se přihlašují správcem bez MFA a hádají hesla bez čekání — obojí mají vlastní testy
# (tests/test_8a2b12a_*.py), které si nastavení zapnou samy. Výchozí hodnoty aplikace: MFA povinné, zpoždění 2 s.
os.environ.setdefault("MFA_REQUIRED_FOR_ADMINS", "false")
os.environ.setdefault("LOGIN_DELAY_BASE_SECONDS", "0")
# 8A-SCALE-1G: poll se v provozu rozkládá do vln během POLL_SPREAD_SECONDS; testy pollu běží bez čekání (rozložení
# testuje přímo tests/test_scale_1g.py s vlastními hodinami).
os.environ.setdefault("POLL_SPREAD_SECONDS", "0")

# Bezpečné až ODSUD — první import `app.*` v procesu už uvidí přebité `os.environ`.
from app.db.session import Base, engine, SessionLocal  # noqa: E402
import app.models  # noqa: F401,E402
from app.core.security import hash_password  # noqa: E402
from app.models.tenant import Tenant  # noqa: E402
from app.models.auth import User, Role, Permission, PermissionCode, RoleName  # noqa: E402
from app.models.store import Store  # noqa: E402
from app.models.esl import ESLDevice  # noqa: E402
from app.hardware.simulator_topology import attach_device  # noqa: E402


@event.listens_for(SessionLocal, "before_flush")
def _attach_simulator_topology(session, flush_context, instances):
    """
    8A-2B-3: testy zakládají ESLDevice přímo přes ORM (desítky helperů), mimo registraci. Aby celá
    sada běžela nad STEJNOU topologií jako produkční tok (connection + gateway, non-legacy kontext),
    naváže se každé nové simulované zařízení při flush stejným helperem jako registrace a seedy.
    Platí jen pro testovací procesy — aplikační kód žádné takové automatické navazování nemá.
    Zařízení jiného adaptéru a zařízení s ručně nastavenou connection se nemění.
    """
    for obj in list(session.new):
        if isinstance(obj, ESLDevice):
            attach_device(session, obj)


def _assert_running_against_test_database() -> None:
    """
    TVRDÁ pojistka (zadání bod 2, "Do not rely only on developer discipline"):
    NEZÁVISLE na tom, jestli výše uvedené přebití `os.environ` proběhlo správně,
    ověří se AKTUÁLNÍ efektivní jméno databáze na už vytvořeném `engine`. Pokud by
    se z JAKÉHOKOLIV důvodu (chybný import pořadí, budoucí refaktor, ruční override
    v prostředí) `engine` navázal na cokoliv jiného než `esl_management_test`, celý
    test run OKAMŽITĚ selže dřív, než jakýkoliv test stihne cokoliv zapsat.
    """
    db_name = engine.url.database
    if db_name != _TEST_DB_NAME:
        raise RuntimeError(
            f"REFUSING TO RUN TESTS: efektivní databáze je {db_name!r}, očekávána "
            f"{_TEST_DB_NAME!r}. pytest NESMÍ nikdy běžet proti vývojářské databázi. "
            "Zkontroluj pořadí importů v tests/conftest.py — `app.db.session` (a tedy "
            "vytvoření `engine`) se nesmí importovat dřív, než tento soubor přebije "
            "DATABASE_URL."
        )


_assert_running_against_test_database()


def _with_connection_retries(fn, *, attempts: int = 5, base_delay: float = 0.5):
    """
    Docker Desktop (Windows/WSL2) občas zahodí čerstvě otevřené TCP spojení
    k Postgres kontejneru hned v úvodní fázi handshake — `psycopg2` to hlásí
    jako generické "password authentication failed" BEZ jakéhokoliv `pgcode`/
    `diag` z Postgres (ověřeno: stejné volání se stejnými credentials mimo
    pytest a i uvnitř pytestu po pár desetinách sekundy spolehlivě uspěje),
    tedy jde o síťovou chybu na spojení, ne o skutečné odmítnutí hesla. Krátký
    exponenciální retry tohle přemostí, aniž by cokoliv maskoval — po vyčerpání
    pokusů se PŮVODNÍ výjimka propaguje beze změny.
    """
    import time

    last_exc = None
    for attempt in range(attempts):
        try:
            return fn()
        except OperationalError as exc:  # noqa: PERF203 — jen pár pokusů, ne horký loop
            last_exc = exc
            if attempt < attempts - 1:
                time.sleep(base_delay * (2 ** attempt))
    raise last_exc


def _create_test_database_if_missing() -> None:
    """
    `CREATE DATABASE` nejde spustit uvnitř transakce a Postgres vyžaduje připojení
    k NĚJAKÉ existující databázi — proto administrativní připojení k vestavěné
    `postgres` databázi (NIKDY k `esl_management`), jen pro tento jeden idempotentní
    dotaz. `esl_management`/její tabulky se tímto nikdy nečtou ani nezapisují.
    """
    from sqlalchemy import create_engine

    def _attempt():
        admin_engine = create_engine(_ADMIN_DB_URL, isolation_level="AUTOCOMMIT")
        try:
            with admin_engine.connect() as conn:
                exists = conn.execute(
                    text("SELECT 1 FROM pg_database WHERE datname = :name"), {"name": _TEST_DB_NAME}
                ).scalar()
                if not exists:
                    conn.execute(text(f'CREATE DATABASE "{_TEST_DB_NAME}"'))
        finally:
            admin_engine.dispose()

    _with_connection_retries(_attempt)


def _upgrade_test_database_to_head() -> None:
    """
    Schéma testovací DB se buduje VÝHRADNĚ přes Alembic migrace (zadání bod 4),
    ne přes `Base.metadata.create_all()` — stejná cesta, jakou by prošlo skutečné
    nasazení, takže test schéma nemůže tiše zaostat za migracemi. `alembic upgrade
    head` je idempotentní (alembic_version tabulka), takže opakované volání je no-op.
    `Config` cíleně NEnačítá `backend/alembic.ini`'s prázdné `sqlalchemy.url` —
    `alembic/env.py` si ho samo dotáhne z `app.core.config.settings.DATABASE_URL`,
    což je v TÉTO chvíli už přebitá testovací URL.
    """
    from alembic import command
    from alembic.config import Config

    ini_path = os.path.join(os.path.dirname(__file__), "..", "alembic.ini")
    cfg = Config(ini_path)
    _with_connection_retries(lambda: command.upgrade(cfg, "head"))


def _truncate_all_tables() -> None:
    """
    Zadání bod 5: "fresh pytest invocation must not inherit thousands of rows
    from previous runs" — na začátku KAŽDÉ pytest session se testovací DB vyprázdní
    (TRUNCATE, ne DROP — schéma/migrace zůstávají netknuté). `CASCADE` řeší pořadí
    cizích klíčů (i composite FK u campaign tabulek) bez nutnosti řadit tabulky
    ručně. `alembic_version` NENÍ součástí `Base.metadata`, takže se touto operací
    nikdy nesmaže — alembic dál ví, že DB je na `head`.

    Jen tabulky, které v DB skutečně existují: volá se i PŘED migrací (viz
    `_create_schema`), kdy tabulky z novějších revizí ještě nejsou vytvořené.
    """
    from sqlalchemy import inspect

    def _existing():
        with engine.connect() as conn:
            return set(inspect(conn).get_table_names())

    existing = _with_connection_retries(_existing)
    table_names = [t.name for t in Base.metadata.sorted_tables if t.name in existing]
    if not table_names:
        return
    quoted = ", ".join(f'"{name}"' for name in table_names)

    def _attempt():
        with engine.begin() as conn:
            conn.execute(text(f"TRUNCATE TABLE {quoted} RESTART IDENTITY CASCADE"))

    _with_connection_retries(_attempt)


def _flush_test_redis_namespace() -> None:
    """
    Zadání bod 8: vyprázdní JEN vyhrazený testovací Redis DB index (simulator
    adaptér), NIKDY `FLUSHALL` a NIKDY index 0/1 (produkční/dev). `FLUSHDB` na
    klientovi připojeném přes izolovanou `REDIS_URL` (index 2) je bezpečně
    ohraničený na tento jeden logický Redis "DB" prostor.
    """
    import redis as redis_lib
    from app.core.config import settings as _settings

    client = redis_lib.Redis.from_url(_settings.REDIS_URL)
    try:
        client.flushdb()
    except redis_lib.RedisError:
        pass  # Redis nedostupný v tomto běhu prostředí — testy, co ho potřebují, selžou samy zjevně.
    finally:
        client.close()


@pytest.fixture(scope="session", autouse=True)
def _create_schema():
    _assert_running_against_test_database()
    _create_test_database_if_missing()
    # 8A-2B-1: vyprázdnit i PŘED migrací — zbytky z dřívějších běhů (např. zařízení s prodejnou
    # jiného tenantu) nesmí zablokovat migraci, která existující data validuje a nemaže.
    _truncate_all_tables()
    _upgrade_test_database_to_head()
    _truncate_all_tables()
    _flush_test_redis_namespace()
    yield


@pytest.fixture(autouse=True)
def _reset_rate_limit_counters():
    """
    SEC-PROD-2: login/refresh rate limiter drží čítače v Redis (testovací index z REDIS_URL výše).
    Každý test začíná s čistými `rl:*` klíči — jinak by se loginy napříč testy sčítaly do
    IP limitu. Maže VÝHRADNĚ `rl:*` v testovacím Redis indexu.
    """
    import redis as redis_lib
    from app.core.config import settings as _settings

    client = redis_lib.Redis.from_url(_settings.REDIS_URL)
    try:
        keys = list(client.scan_iter(match="rl:*", count=500))
        if keys:
            client.delete(*keys)
    except redis_lib.RedisError:
        pass
    finally:
        client.close()
    yield


@pytest.fixture()
def db() -> Session:
    """
    POZOR na to, co `session.rollback()` níže NEdělá: vrací zpět jen
    NEcommitnuté změny. Prakticky všechny fixtury v tomto souboru i produkční
    service funkce volané z testů (create_update_job, process_update_job, ...)
    commitují průběžně samy — jakmile testovací řádek jednou projde
    `db.commit()`, zůstává v testovací DB po zbytek TÉTO pytest session (viz
    `_create_schema` výše — `esl_management_test` se TRUNCATE vyprázdní na
    ZAČÁTKU každého `pytest` běhu, ale uvnitř jedné session se řádky mezi testy
    stále hromadí beze změny oproti dřívějšímu chování).

    Důsledek pro autory testů: cokoliv, co zapisuje do sloupce s DB unique
    constraintem (např. `tenants.slug`, `permissions.code`), MUSÍ použít
    per-běh unikátní hodnotu (viz `uuid.uuid4().hex[:8]` ve fixtuře `tenant`
    níže) — pevná hodnota při druhém testu ve STEJNÉ session spadne na
    duplicate key. Sloupce bez unique constraintu (jméno role, e-mail
    uživatele, ...) pevnou hodnotu mít mohou, protože násobné řádky si tam
    nekolidují.
    """
    session = SessionLocal()
    try:
        yield session
    finally:
        session.rollback()
        session.close()


@pytest.fixture()
def tenant(db: Session) -> Tenant:
    t = Tenant(name=f"Test Tenant {uuid.uuid4().hex[:6]}", slug=f"test-{uuid.uuid4().hex[:8]}")
    db.add(t)
    db.commit()
    db.refresh(t)
    return t


@pytest.fixture()
def tenant_admin_role(db: Session, tenant: Tenant) -> Role:
    all_codes = [p.value for p in PermissionCode]
    perms = []
    for code in all_codes:
        perm = db.query(Permission).filter(Permission.code == code).first()
        if not perm:
            perm = Permission(code=code)
            db.add(perm)
            db.commit()
            db.refresh(perm)
        perms.append(perm)
    role = Role(tenant_id=tenant.id, name=RoleName.TENANT_ADMIN.value)
    role.permissions = perms
    db.add(role)
    db.commit()
    db.refresh(role)
    return role


@pytest.fixture()
def admin_user(db: Session, tenant: Tenant, tenant_admin_role: Role) -> User:
    u = User(
        tenant_id=tenant.id, email="admin@test.local", hashed_password=hash_password("test1234"),
        full_name="Test Admin", role_id=tenant_admin_role.id, is_active=True,
    )
    db.add(u)
    db.commit()
    db.refresh(u)
    return u


@pytest.fixture()
def store(db: Session, tenant: Tenant) -> Store:
    s = Store(tenant_id=tenant.id, name="Test Store", city="Kladno")
    db.add(s)
    db.commit()
    db.refresh(s)
    return s
