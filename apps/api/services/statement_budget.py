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

A pooled connection belongs to the call that holds it, from checkout (or the
pre-ping just before it) to checkin, and to no call while it sits in the
pool: a call's deadline interrupts only the connections that call holds now
(D321 round 2).
"""

from __future__ import annotations

import logging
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
    from src.ai.copilot.tool_deadline import statement_timeout_seconds

    # Whoever checks a connection out holds it from now on: inside a tool
    # call the call's deadline can end its blocked I/O if the call is
    # abandoned (D281); outside one no call can. Checkin ends it (below).
    _claim(dbapi_connection)
    seconds = statement_timeout_seconds()
    if seconds is None:
        return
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


def _bound_mariadb_read(
    _conn: Any, cursor: Any, statement: str, parameters: Any, _context: Any, executemany: bool
) -> tuple[str, Any]:
    """A MariaDB read inside a tool call carries the call's budget, and only a read.

    ``SET STATEMENT max_statement_time=N FOR SELECT ...`` bounds that one
    statement on the server (D423: the NULL-cursor COUNT ran unbounded on
    MariaDB) without leaving anything on the session, so a write, DDL or bulk
    statement on the same or a later checkout never runs under a limit that
    would cut it part-way. Every ``SELECT`` / ``WITH`` read is bounded,
    whatever ran before it in its transaction; which statements count as
    reads is ``mysql_session_hygiene.is_boundable_read`` (comments and a
    leading ``(`` skipped; an executable ``/*! */`` comment, ``INTO``, ``:=``,
    ``FOR UPDATE`` and ``WITH ... DELETE/UPDATE`` never bounded).

    A read whose stored function writes (directly or through a view, an audit
    function on MyISAM say) is bounded like any read: cut short, it may leave
    some of those writes behind. It is not run read-only (review 4): MariaDB
    applies ``SET STATEMENT tx_read_only=1`` only when the read opens the
    transaction, and then the whole transaction stays read-only, so the
    caller's own write after that read was refused (ERROR 1792); after any
    earlier statement in the transaction the setting is ignored.
    """
    dbapi_connection = getattr(cursor, "connection", None)
    if executemany or _family(dbapi_connection) != "mysql" or not _is_mariadb(dbapi_connection):
        return statement, parameters
    from connectors.mysql_session_hygiene import is_boundable_read

    if not is_boundable_read(statement):
        return statement, parameters
    from src.ai.copilot.tool_deadline import statement_timeout_seconds

    seconds = statement_timeout_seconds()
    if seconds is None:
        return statement, parameters
    return f"SET STATEMENT max_statement_time={seconds:.3f} FOR {statement}", parameters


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
    # Back in the pool, the connection belongs to no call: a call's deadline
    # interrupts only what that call holds *now* (D321 round 2). It used to
    # stay registered to the call that used it last, and when that call hung
    # on its next step a transfer job that had checked the same pooled
    # connection out in between lost its socket at the call's deadline
    # ("SSL SYSCALL error: EOF detected"). The pre-ping SQLAlchemy runs
    # before the checkout event is claimed by the pinging thread instead
    # (_claim_pings), so a ping on a silent socket stays interruptible.
    #
    # The reset below still runs on the call's thread, on the call's socket:
    # the connection leaves the call only after it, so a reset that hangs on
    # a silent socket is still ended by the call's deadline (D321 round 3).
    from src.ai.copilot.tool_deadline import unregister_connection

    try:
        _reset_budget(dbapi_connection, record)
    finally:
        unregister_connection(dbapi_connection)


def _reset_budget(dbapi_connection: Any, record: Any) -> None:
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


def _claim(dbapi_connection: Any) -> None:
    """Give ``dbapi_connection`` to the thread about to use it.

    Inside a tool call it registers with that call (its deadline may end the
    connection's I/O); outside one (a transfer job, a scheduler) it leaves
    every call's registry, so no call's deadline can touch it.
    """
    from src.ai.copilot.tool_deadline import claim_connection

    if not claim_connection(dbapi_connection):
        # An abandoned call was interrupting it as it was drawn: its socket
        # may be shut. The pool invalidates it and draws another (D321 r4).
        from sqlalchemy.exc import DisconnectionError

        raise DisconnectionError("connection was interrupted by an abandoned call's deadline")


def _claim_pings(dialect: Any) -> None:
    """Make the dialect's pre-ping claim the connection it pings.

    ``pool_pre_ping`` runs before the pool's ``checkout`` event, on a
    connection that belongs to nobody since its checkin: a ping on a socket
    whose tunnel went silent must still be interruptible by the deadline of
    the call that is pinging (D281). ``do_ping`` is the dialect's public ping
    hook; the wrapper is set once per dialect instance.
    """
    if "do_ping" in vars(dialect):
        return
    with _lock:
        if "do_ping" in vars(dialect):
            return
        inner = dialect.do_ping

        def do_ping(dbapi_connection: Any) -> bool:
            _claim(dbapi_connection)
            return inner(dbapi_connection)

        dialect.do_ping = do_ping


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
    _claim_pings(dialect)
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
