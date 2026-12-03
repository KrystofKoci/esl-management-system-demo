"""
8A-SCALE-1F: diagnostika "transakce nečinná mezi dvěma příkazy" (idle in transaction).

pg_stat_activity ukáže jen POSLEDNÍ příkaz nečinné transakce — ne kód, který mezi příkazy běžel. Tenhle modul to
doplní z druhé strany: když mezi koncem jednoho příkazu a začátkem dalšího (nebo COMMIT / ROLLBACK) v téže transakci
uplyne víc než ESL_SQL_GAP_TRACE_MS, zapíše strukturovaný log `sql_gap_in_transaction` s oběma příkazy a se
zásobníkem volání místa, kde transakce pokračovala.

Transakce držená přes I/O adaptéru (ADR 8A-SCALE-1F/10): každé volání adaptéru se ohlašuje pozorovatelům
(`app.hardware.compat.io_observers`, `notify_io`); tracer si u každého příkazu pamatuje pořadové číslo I/O na
svém vlákně. Pokračuje-li transakce (další příkaz, COMMIT, ROLLBACK) po I/O, které proběhlo od jejího posledního
příkazu, zapíše bez ohledu na délku mezery ERROR `adapter_io_in_open_transaction`. Spojení drží v transakci vždy
jedno vlákno, takže porovnání v rámci vlákna je přesné.

VYPNUTO, dokud není nastavená proměnná prostředí ESL_SQL_GAP_TRACE_MS (zátěžový stack ji nastavuje; produkční profil
ne). Zapnuté stojí dvě čtení hodin na příkaz; nic nemění na příkazech, transakcích ani čítačích SQL.
"""
from __future__ import annotations

import contextlib
import logging
import os
import threading
import time
import traceback

from sqlalchemy import event

logger = logging.getLogger("app.sql_gap_trace")
_KEY = "esl_sql_gap"
_io = threading.local()          # seq = počet volání adaptéru na tomto vlákně, last = poslední operace


def _observe_io(operation: str, _prepared) -> None:
    _io.seq = getattr(_io, "seq", 0) + 1
    _io.last = operation


def _frames() -> list[str]:
    return [f"{frame.filename.rsplit('/app/', 1)[-1]}:{frame.lineno} {frame.name}"
            for frame in traceback.extract_stack(limit=40)
            if "/app/" in frame.filename and "sql_gap_trace" not in frame.filename][-14:]


_thread_task = threading.local()


@contextlib.contextmanager
def task_context(name: str):
    """8A-SCALE-2F: vlákno, které pracuje pro úlohu Celery mimo její hlavní vlákno (gateway vlny pollu), se k ní přihlásí
    — dlouhé transakce vláken se tak přiřadí úloze (dřív `task: null` a kritérium je nepočítalo)."""
    previous = getattr(_thread_task, "name", None)
    _thread_task.name = name
    try:
        yield
    finally:
        _thread_task.name = previous


def _task_name() -> str | None:
    try:
        from celery import current_task
        if current_task and current_task.request.id:
            return current_task.name
    except Exception:  # noqa: BLE001
        pass
    return getattr(_thread_task, "name", None)


def install_transaction_trace(engine) -> bool:
    """
    8A-SCALE-1G: transakce delší než ESL_TX_TRACE_MS (od prvního příkazu po COMMIT / ROLLBACK) zapíše WARNING
    `long_transaction` s úlohou Celery, která ji vedla, a prvním příkazem — doklad kritéria „žádná transakce
    periodické úlohy > 1 s“. VYPNUTO bez proměnné prostředí (zapíná ji jen zátěžový stack).
    """
    raw = os.environ.get("ESL_TX_TRACE_MS", "").strip()
    try:
        threshold = float(raw) / 1000.0 if raw else None
    except ValueError:
        threshold = None
    if threshold is None:
        return False
    key = "esl_tx_start"

    @event.listens_for(engine, "before_cursor_execute")
    def _first(connection, cursor, statement, parameters, context, executemany):  # noqa: ANN001
        # Spojení v AUTOCOMMIT (např. zámek relace porovnání s pokladnou) v PostgreSQL žádnou transakci nedrží.
        if key not in connection.info and connection.in_transaction() and                 connection.get_execution_options().get("isolation_level") != "AUTOCOMMIT":
            connection.info[key] = (time.perf_counter(), " ".join(statement.split())[:160], _task_name())

    def _end(connection, outcome: str) -> None:
        started = connection.info.pop(key, None)
        if started is None:
            return
        elapsed = time.perf_counter() - started[0]
        if elapsed >= threshold:
            logger.warning("long_transaction", extra={"duration_ms": round(elapsed * 1000), "first_sql": started[1],
                                                      "task": started[2] or _task_name(), "outcome": outcome})

    @event.listens_for(engine, "commit")
    def _commit(connection):  # noqa: ANN001
        _end(connection, "COMMIT")

    @event.listens_for(engine, "rollback")
    def _rollback(connection):  # noqa: ANN001
        _end(connection, "ROLLBACK")

    @event.listens_for(engine, "checkin")
    def _checkin(_dbapi_connection, connection_record):  # noqa: ANN001
        connection_record.info.pop(key, None)

    return True


def install(engine) -> bool:
    install_transaction_trace(engine)
    raw = os.environ.get("ESL_SQL_GAP_TRACE_MS", "").strip()
    if not raw:
        return False
    try:
        threshold = float(raw) / 1000.0
    except ValueError:
        return False
    from app.hardware import compat
    if _observe_io not in compat.io_observers:
        compat.io_observers.append(_observe_io)

    def gap(connection, following: str) -> None:
        last = connection.info.get(_KEY)
        if last is None:
            return
        waited = time.perf_counter() - last[0]
        io_calls = getattr(_io, "seq", 0) - last[2]
        if io_calls:
            logger.error("adapter_io_in_open_transaction", extra={
                "gap_ms": round(waited * 1000), "previous_sql": last[1], "following_sql": following[:160],
                "io_operation": getattr(_io, "last", None), "io_calls": io_calls, "stack": _frames()})
        if waited >= threshold:
            logger.warning("sql_gap_in_transaction", extra={
                "gap_ms": round(waited * 1000), "previous_sql": last[1], "following_sql": following[:160],
                "stack": _frames()})

    @event.listens_for(engine, "before_cursor_execute")
    def _before(connection, cursor, statement, parameters, context, executemany):  # noqa: ANN001
        gap(connection, " ".join(statement.split()))

    @event.listens_for(engine, "after_cursor_execute")
    def _after(connection, cursor, statement, parameters, context, executemany):  # noqa: ANN001
        connection.info[_KEY] = (time.perf_counter(), " ".join(statement.split())[:160], getattr(_io, "seq", 0))

    @event.listens_for(engine, "commit")
    def _commit(connection):  # noqa: ANN001
        gap(connection, "COMMIT")
        connection.info.pop(_KEY, None)

    @event.listens_for(engine, "rollback")
    def _rollback(connection):  # noqa: ANN001
        gap(connection, "ROLLBACK")
        connection.info.pop(_KEY, None)

    @event.listens_for(engine, "checkin")
    def _checkin(_dbapi_connection, connection_record):  # noqa: ANN001
        connection_record.info.pop(_KEY, None)   # spojení vrácené do poolu nenese stopu do transakce jiného vlákna

    return True
