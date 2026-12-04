"""Every SQL statement sent for a tool call carries the call's remaining budget.

``run_with_deadline`` gives up on a tool call at its deadline, but the
statement it was waiting on kept running on the customer's server: PostgreSQL
reader sessions carry ``statement_timeout = 0``, pooled SQLAlchemy sessions
carry nothing, and the query route allowed 120s. The abandoned worker held its
connector slot until the server finished, which on a big table, a view over a
slow function or a lock queue is "never" (D181: abandoned calls never freed
their slots).

``install()`` adds one pool-level SQLAlchemy listener (all engines, including
pools created later): a connection checked out *inside a tool call* gets the
dialect's statement timeout set to the call's remaining budget, and gets it
reset when it is checked back in, so a pooled session used later by a
transfer job carries nothing of it. Raw driver connections are covered where
they are opened (``connectors.write_resilience.apply_postgres_session_guards``,
``connectors.postgresql_conn``).
"""

from __future__ import annotations

import logging
import re
import threading
from typing import Any

logger = logging.getLogger(__name__)

_installed = False
_lock = threading.Lock()
_FLAG = "df_statement_budget"


def _family(dbapi_connection: Any) -> str:
    module = type(dbapi_connection).__module__ or ""
    if module.startswith(("psycopg2", "psycopg")):
        return "postgresql"
    if module.startswith(("pymysql", "MySQLdb", "mysql")):
        return "mysql"
    if module.startswith("pyodbc"):
        return "pyodbc"
    return ""


def _is_mariadb(dbapi_connection: Any) -> bool:
    """From the handshake PyMySQL kept (``5.5.5-10.11.14-MariaDB-...``): no round trip.

    MariaDB behind a proxy that announces a MySQL version is taken for MySQL,
    as before this check: its ``MAX_EXECUTION_TIME`` fails and is logged.
    """
    version = getattr(dbapi_connection, "server_version", "") or ""
    if isinstance(version, (bytes, bytearray)):
        version = bytes(version).decode("utf-8", "replace")
    return "mariadb" in str(version).lower()


def _execute(dbapi_connection: Any, statement: str, *, outside_transaction: bool = False) -> None:
    """Run one session statement; PostgreSQL runs it outside any transaction so
    the consumer's first statement (``SET TRANSACTION READ ONLY``) still opens it."""
    toggled = False
    if outside_transaction:
        # A pre-ping (SELECT 1) may have opened a transaction; nothing of the
        # consumer's is in it yet at checkout/checkin.
        status = getattr(dbapi_connection, "get_transaction_status", None)
        if callable(status) and status() in (2, 3):  # INTRANS / INERROR
            dbapi_connection.rollback()
    if outside_transaction and not getattr(dbapi_connection, "autocommit", True):
        dbapi_connection.autocommit = True
        toggled = True
    try:
        cur = dbapi_connection.cursor()
        try:
            cur.execute(statement)
        finally:
            cur.close()
    finally:
        if toggled:
            dbapi_connection.autocommit = False


def _on_checkout(dbapi_connection: Any, record: Any, _proxy: Any) -> None:
    from src.ai.copilot.tool_deadline import (
        register_connection,
        statement_timeout_seconds,
    )

    seconds = statement_timeout_seconds()
    if seconds is None:
        return
    # The call's deadline can end this connection's blocked I/O if the call
    # is abandoned (D281); checkin takes it back out below.
    register_connection(dbapi_connection)
    family = _family(dbapi_connection)
    millis = int(seconds * 1000)
    try:
        if family == "postgresql":
            _execute(
                dbapi_connection,
                f"SET statement_timeout = {millis}",
                outside_transaction=True,
            )
        elif family == "mysql" and _is_mariadb(dbapi_connection):
            # MariaDB has no MAX_EXECUTION_TIME, and its max_statement_time
            # also cuts DML and DDL (half-applied on Aria/MyISAM). Nothing is
            # set on the session: each read carries the budget itself
            # (``_bound_mariadb_read``).
            return
        elif family == "mysql":
            _execute(dbapi_connection, f"SET SESSION MAX_EXECUTION_TIME = {millis}")
        elif family == "pyodbc":
            # pyodbc cancels the statement client-side after this many seconds.
            dbapi_connection.timeout = max(1, int(seconds))
        else:
            return
        record.info[_FLAG] = family
    except Exception as exc:  # noqa: BLE001 - a bound is best effort
        logger.debug("statement budget not applied (%s): %s", family, exc)


_READ = re.compile(r"^\s*(?:/\*.*?\*/\s*|--[^\n]*\n\s*)*(select|with)\b", re.I | re.S)
_NOT_A_PLAIN_READ = re.compile(r"\binto\b|\bfor\s+update\b|:=|/\*M?!", re.I)
_WITH_WRITE = re.compile(r"^\s*(?:/\*.*?\*/\s*|--[^\n]*\n\s*)*with\b.*\b(?:delete|update|insert|replace)\b",
                         re.I | re.S)
_SERVER_STATUS_IN_TRANS = 1
_WROTE = "_df_transaction_wrote"


def _read_only_variable(dbapi_connection: Any) -> str:
    """MariaDB 11.1 renamed ``tx_read_only`` to ``transaction_read_only``."""
    version = getattr(dbapi_connection, "server_version", "") or ""
    if isinstance(version, (bytes, bytearray)):
        version = bytes(version).decode("utf-8", "replace")
    found = re.search(r"(\d+)\.(\d+)\.\d+-MariaDB", str(version), re.I)
    major_minor = (int(found.group(1)), int(found.group(2))) if found else (0, 0)
    return "transaction_read_only" if major_minor >= (11, 1) else "tx_read_only"


def _transaction_wrote(dbapi_connection: Any) -> bool:
    """Whether the open transaction ran anything but plain reads (a new one has not)."""
    status = getattr(dbapi_connection, "server_status", None)
    if isinstance(status, int) and not status & _SERVER_STATUS_IN_TRANS:
        setattr(dbapi_connection, _WROTE, False)  # no transaction open
    return bool(getattr(dbapi_connection, _WROTE, False))


def _bound_mariadb_read(
    _conn: Any, cursor: Any, statement: str, parameters: Any, _context: Any, executemany: bool
) -> tuple[str, Any]:
    """A MariaDB read inside a tool call carries the call's budget, and only a read.

    ``SET STATEMENT max_statement_time=N FOR SELECT ...`` bounds that one
    statement on the server (D423: the NULL-cursor COUNT ran unbounded on
    MariaDB) without leaving anything on the session, so a write, DDL or bulk
    statement on the same or a later checkout never runs under a limit that
    would cut it part-way.

    A ``SELECT`` can still write: a stored function it calls, directly or
    through a view, or a write hidden in an executable ``/*! */`` comment. Cut
    by the bound, such a write on a non-transactional (MyISAM, Aria) table
    would stop part-way. So the bounded read also runs read-only
    (``tx_read_only=1`` for that statement): MariaDB refuses any write in it
    (ERROR 1792) before a row changes. That holds only while the transaction
    has not written yet; after a write MariaDB no longer refuses, so a read
    in a transaction that already ran anything but plain reads is not bounded.
    A statement with an executable comment, and a ``WITH ... DELETE/UPDATE``,
    is never bounded.
    """
    dbapi_connection = getattr(cursor, "connection", None)
    if _family(dbapi_connection) != "mysql" or not _is_mariadb(dbapi_connection):
        return statement, parameters
    from connectors.mysql_session_hygiene import is_plain_read

    wrote = _transaction_wrote(dbapi_connection)
    if executemany or not is_plain_read(statement):
        try:
            setattr(dbapi_connection, _WROTE, True)
        except (AttributeError, TypeError):
            pass
    if (
        wrote
        or executemany
        or not _READ.match(statement or "")
        or _NOT_A_PLAIN_READ.search(statement)
        or _WITH_WRITE.match(statement)
    ):
        return statement, parameters
    from src.ai.copilot.tool_deadline import statement_timeout_seconds

    seconds = statement_timeout_seconds()
    if seconds is None:
        return statement, parameters
    read_only = _read_only_variable(dbapi_connection)
    return f"SET STATEMENT {read_only}=1, max_statement_time={seconds:.3f} FOR {statement}", parameters


def _on_connect(dbapi_connection: Any, _record: Any) -> None:
    """A new pooled connection is interruptible before its first query.

    The engine's dialect initialize (server version, settings) runs from the
    pool's ``connect`` event, before ``checkout``: a source that went silent
    right after the handshake held that worker in ``recv`` with nothing able
    to end it (D281). Class-level pool listeners run before the engine's own,
    so registering here covers those queries. A no-op outside a tool call.
    """
    from src.ai.copilot.tool_deadline import register_connection

    register_connection(dbapi_connection)


def _on_checkin(dbapi_connection: Any, record: Any) -> None:
    # The connection stays registered to the call that used it last: SQLAlchemy
    # runs ``pool_pre_ping`` *before* the checkout event, so a ping on an idle
    # pooled socket whose tunnel went silent would otherwise block with
    # nothing registered (the original D281 shape). The next checkout moves
    # ownership to its call; close/invalidate unregister it.
    family = record.info.pop(_FLAG, None) if record is not None else None
    if not family or dbapi_connection is None:
        return
    try:
        if family == "postgresql":
            if getattr(dbapi_connection, "closed", 0):
                return
            _execute(dbapi_connection, "RESET statement_timeout", outside_transaction=True)
        elif family == "mysql":
            _execute(dbapi_connection, "SET SESSION MAX_EXECUTION_TIME = 0")
        elif family == "pyodbc":
            dbapi_connection.timeout = 0
    except Exception as exc:  # noqa: BLE001 - the pool invalidates a broken one
        logger.debug("statement budget not reset (%s): %s", family, exc)


def _on_gone(dbapi_connection: Any, *_args: Any) -> None:
    """A closed or invalidated connection leaves the interrupt registry."""
    from src.ai.copilot.tool_deadline import unregister_connection

    unregister_connection(dbapi_connection)


def _on_do_connect(dialect: Any, _record: Any, cargs: Any, cparams: Any) -> Any:
    """Open an Oracle connection whose handshake the call's deadline can end.

    python-oracledb bounds only the TCP connect: a host that accepted and went
    silent held the worker until the peer closed (D281). The handshake now
    ends at the connect timeout the other engines honour (D354: a Test gave up
    only at the 120 s tool deadline), and inside a tool call the connect also
    runs with its sockets registered for the deadline's interrupt. Every other
    dialect keeps SQLAlchemy's own path, including engine-level ``do_connect``
    hooks.
    """
    if getattr(dialect, "name", "") != "oracle":
        return None
    from connectors.tls_file_options import check_guarded_dial

    # Runs before the engine's own listeners: a connector's wallet / config
    # directory is checked here too (follow-up review 2, TLS files).
    check_guarded_dial(dialect, cargs, cparams)
    _pin_oracle_thin_mode(dialect)
    from services.oracle_handshake_bound import connect_within_timeout
    from src.ai.copilot.tool_deadline import _progress, interruptible_connect

    if _progress.get() is None:
        return connect_within_timeout(dialect, cargs, cparams)
    with interruptible_connect():
        return connect_within_timeout(dialect, cargs, cparams)


def _pin_oracle_thin_mode(dialect: Any) -> None:
    """Fix python-oracledb in thin mode before any connect.

    Until its first connection succeeds the driver serializes every connect
    in the process behind the one deciding thin or thick mode, on a lock no
    deadline can interrupt: one silent Oracle host parked every other Oracle
    connect without dialing (D281: zero inbound connections on their
    tunnels). The API only ever uses thin mode.
    """
    enable = getattr(getattr(dialect, "loaded_dbapi", None), "enable_thin_mode", None)
    if callable(enable):
        try:
            enable()
        except Exception as exc:  # noqa: BLE001 - thick mode chosen elsewhere
            logger.debug("oracledb thin mode not pinned: %s", exc)


def install() -> None:
    """Register the pool listeners once per process."""
    global _installed
    if _installed:
        return
    with _lock:
        if _installed:
            return
        try:
            from sqlalchemy import event
            from sqlalchemy.engine import Engine
            from sqlalchemy.engine.default import DefaultDialect
            from sqlalchemy.pool import Pool
        except ImportError:  # pragma: no cover - SQLAlchemy is a dependency
            return
        event.listen(Pool, "first_connect", _on_connect)
        event.listen(Pool, "connect", _on_connect)
        event.listen(Pool, "checkout", _on_checkout)
        event.listen(Pool, "checkin", _on_checkin)
        event.listen(Pool, "close", _on_gone)
        event.listen(Pool, "close_detached", _on_gone)
        event.listen(Pool, "invalidate", _on_gone)
        event.listen(DefaultDialect, "do_connect", _on_do_connect)
        event.listen(Engine, "before_cursor_execute", _bound_mariadb_read, retval=True)
        _installed = True
