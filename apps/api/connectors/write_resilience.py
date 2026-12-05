"""Shared helpers for durable bulk writes over flaky public proxies.

Managed Postgres/MySQL proxies (Railway, Neon, cloud SQL) often drop idle or
long-lived sockets mid-transfer. Writers must:
  1. Keep TCP/TLS alive while mapping or DDL runs
  2. Reconnect and retry the failed chunk (not the whole batch) after a drop
  3. Prefer smaller commit sizes on public proxy hosts
  4. Record committed chunks in a durable ledger so ambiguous commits are
     skipped on retry (no silent duplicates on insert-mode CSV loads)
"""

from __future__ import annotations

import logging
import threading
import time

from services.brand_env import getenv_brand
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from connectors.writer_common import CHUNK_SIZE

CONNECTION_LOST_SIGNALS: tuple[str, ...] = (
    "server closed the connection",
    "connection reset",
    "broken pipe",
    "ssl syscall error",
    "ssl connection has been closed",
    "eof detected",
    "connection already closed",
    "lost connection",
    "gone away",
    "can't connect",
    "cannot connect",
    "connection refused",
    "could not connect",
    "terminating connection",
    "connection timed out",
    "timed out",
    "read timeout",
    "write timeout",
    "server has gone away",
    "connection is closed",
    "connection not open",
    "server closed the connection unexpectedly",
    # SQLAlchemy refuses the next statement on a session whose transaction
    # died with the socket. That is the dropped connection, not a new error.
    "can't reconnect until invalid transaction is rolled back",
    "invalid transaction is rolled back",
)

logger = logging.getLogger(__name__)

PUBLIC_PROXY_HOST_MARKERS: tuple[str, ...] = (
    "proxy.rlwy.net",
    ".rlwy.net",
    "amazonaws.com",
    "azure.com",
    "neon.tech",
    "supabase.co",
    "aivencloud.com",
    "digitalocean.com",
    "c.db.ondigitalocean.com",
)

_CHUNK_RECONNECT_ATTEMPTS = int(getenv_brand("WRITE_RECONNECT_ATTEMPTS", "12"))
# Public TCP proxies (Railway etc.) still need smaller commits than LAN COPY of
# 20k+, but 1000-row INSERT made 1M-row loads look like multi-hour jobs.
# 5k chunked COPY + ledger reconnect is the competitive default; override via env.
_PROXY_CHUNK_SIZE = int(getenv_brand("PROXY_CHUNK_SIZE", "5000"))
_RECONNECT_MAX_SECONDS = float(getenv_brand("WRITE_RECONNECT_MAX_SECONDS", "600"))

LEDGER_TABLE = "_dataflow_write_ledger"


def is_public_proxy_host(host: str | None) -> bool:
    host_l = (host or "").lower()
    if not host_l:
        return False
    return any(marker in host_l for marker in PUBLIC_PROXY_HOST_MARKERS)


def write_chunk_size(
    host: str | None,
    default: int | None = None,
    connection_string: str | None = None,
) -> int:
    """Smaller commits on public proxies reduce time-to-fail and replay cost."""
    base = default if default is not None else CHUNK_SIZE
    if is_public_proxy_host(host) or is_public_proxy_host(connection_string):
        return max(1, min(base, _PROXY_CHUNK_SIZE))
    return max(1, base)


def proxy_stream_batch_size(
    host: str | None,
    connection_string: str | None = None,
    default: int | None = None,
) -> int:
    """Align file/stream batch size to the writer commit size on public proxies."""
    return write_chunk_size(host, default=default, connection_string=connection_string)


# MySQL/MariaDB codes that mean the session is gone, so a reconnect can help:
# client CR_CONNECTION_ERROR/CR_CONN_HOST_ERROR (2002/2003), CR_SERVER_GONE_ERROR
# (2006), CR_SERVER_LOST (2013), CR_SERVER_LOST_EXTENDED (2055); server
# ER_SERVER_SHUTDOWN (1053), ER_ABORTING_CONNECTION (1152), ER_NET_READ_ERROR /
# ER_NET_READ_INTERRUPTED / ER_NET_ERROR_ON_WRITE / ER_NET_WRITE_INTERRUPTED
# (1158-1161), ER_CONNECTION_KILLED (1927), ER_CLIENT_INTERACTION_TIMEOUT (4031).
# Every other server code (1064 syntax, 1071/1170 key DDL, 1146 missing table,
# 1205 lock wait, 1406 data too long…) repeats identically on a fresh session.
MYSQL_CONNECTION_LOST_CODES: frozenset[int] = frozenset(
    {2002, 2003, 2006, 2013, 2055, 1053, 1152, 1158, 1159, 1160, 1161, 1927, 4031}
)
_MYSQL_DRIVER_MODULES = ("pymysql", "MySQLdb", "mysql.connector", "mariadb")


_WRAPPED_ERROR_DEPTH = 5


def _mysql_driver_error(exc: BaseException) -> BaseException | None:
    """The MySQL-family driver exception inside ``exc``, if any.

    SQLAlchemy (generic_sql) wraps the driver error as ``DBAPIError.orig``;
    other layers chain it via ``raise … from`` / implicit context. Depth is
    bounded so a cyclic chain cannot spin.
    """
    seen: set[int] = set()
    frontier: list[BaseException] = [exc]
    for _ in range(_WRAPPED_ERROR_DEPTH):
        nxt: list[BaseException] = []
        for err in frontier:
            if id(err) in seen:
                continue
            seen.add(id(err))
            if type(err).__module__.startswith(_MYSQL_DRIVER_MODULES):
                return err
            context = None if err.__suppress_context__ else err.__context__
            for inner in (getattr(err, "orig", None), err.__cause__, context):
                if isinstance(inner, BaseException):
                    nxt.append(inner)
        if not nxt:
            break
        frontier = nxt
    return None


def _mysql_error_code(exc: BaseException | str) -> int | None:
    """Server/client error code of a (possibly wrapped) MySQL driver error, else None."""
    if not isinstance(exc, BaseException):
        return None
    err = _mysql_driver_error(exc)
    if err is None:
        return None
    code = getattr(err, "errno", None)
    if not isinstance(code, int) and err.args and isinstance(err.args[0], int):
        code = err.args[0]
    # pymysql raises InterfaceError(0, "") on a closed socket: no code to read.
    return code if isinstance(code, int) and code > 0 else None


def pending_rollback(exc: BaseException | str) -> bool:
    """True when the session cannot be reused until its transaction is rolled back.

    SQLAlchemy raises this after the socket drops. The words are the driver's,
    and they must not become the job's message.
    """
    return "invalid transaction is rolled back" in str(exc).lower()


def rollback_pending_transaction(resource: Any) -> bool:
    """Roll back a session a reconnect will not touch until it is rolled back.

    Returns True when ``rollback`` ran. A resource that has no rollback, or
    whose rollback itself fails, is left as it was and returns False.
    """
    if resource is None or pending_rollback(resource):
        return False
    rollback = getattr(resource, "rollback", None)
    if not callable(rollback):
        return False
    try:
        rollback()
    except Exception:
        logger.warning("pending-transaction rollback failed", exc_info=True)
        return False
    return True


def is_connection_lost(exc: BaseException | str) -> bool:
    mysql_code = _mysql_error_code(exc)
    if mysql_code is not None:
        # Classify by code, not message: an OperationalError wrapper around a
        # DDL refusal (1170 "BLOB/TEXT column used in key specification")
        # was retried as a dropped socket for the whole reconnect budget.
        return mysql_code in MYSQL_CONNECTION_LOST_CODES
    text = str(exc).lower()
    name = type(exc).__name__.lower() if isinstance(exc, BaseException) else ""
    try:
        from connectors.sql_temporal import is_sql_data_error
    except ImportError:
        is_sql_data_error = lambda _e: False
    # Never treat bad cell values as a dropped socket — that burns reconnect budget
    # and fails the whole job instead of quarantining the row.
    if is_sql_data_error(exc):
        return False
    if any(token in name for token in ("operational", "interface", "timeout", "connection")):
        # Exclude contract/data errors that happen to use OperationalError wrappers.
        if any(
            bad in text
            for bad in (
                "syntax error",
                "undefined column",
                "does not exist",
                "duplicate key",
                "incorrect datetime",
                "data truncation",
                "out of range",
                "lock wait",
                "lock timeout",
                "unknown collation",
            )
        ):
            return "server closed" in text or "connection reset" in text or "broken pipe" in text
        return True
    return any(sig in text for sig in CONNECTION_LOST_SIGNALS)


def chunk_reconnect_attempts(*, proxy: bool = False) -> int:
    base = max(1, _CHUNK_RECONNECT_ATTEMPTS)
    return max(base, 12) if proxy else base


def reconnect_backoff_seconds(attempt: int) -> float:
    """Exponential backoff with jitter between reconnect attempts."""
    import random

    base = min(15.0, 0.5 * (2 ** max(0, attempt - 1)))
    return base + random.uniform(0, 0.45)  # nosec B311


def should_retry_connection_lost(
    *,
    attempt: int,
    started_at: float,
    proxy: bool = False,
) -> bool:
    """Keep retrying proxy drops until attempt budget or wall-clock budget is hit."""
    if (time.monotonic() - started_at) >= _RECONNECT_MAX_SECONDS:
        return False
    return attempt < chunk_reconnect_attempts(proxy=proxy)


class PgOverwriteTransaction:
    """One PostgreSQL full-refresh overwrite, held until the load finishes.

    TRUNCATE and the inserts that follow it commit together. Readers stay on
    the previous table until :meth:`finish`. The state lives on this object,
    registered by connection, and is never written onto the driver connection.
    """

    def __init__(self) -> None:
        self.active = False
        self.truncated = False
        self.truncated_tables: set[str] = set()
        self.job_id = ""
        # Real xid of the committing transaction, captured inside finish()
        # just before commit — the value stamped on the rows' xmin, so a
        # failed run can undo exactly its own rows (P2 keyed undo).
        self.tx_id: int | None = None

    def begin(self, *, job_id: str = "") -> None:
        """Hold every commit until :meth:`finish`. Safe to call on each batch."""
        self.active = True
        self.tx_id = None
        if job_id and not self.job_id:
            self.job_id = str(job_id)

    def was_truncated(self, table_name: str = "") -> bool:
        """True once emptying is done for this table.

        A routed overwrite writes several destination tables on one held
        transaction — the flag must be per table or only the first route
        table gets truncated and the others append (RT-2).
        """
        if table_name:
            return table_name in self.truncated_tables
        return self.truncated

    def note_truncated(self, table_name: str = "") -> None:
        """Emptying is done for this load: an existing table was truncated, or
        this run is creating the table and must not truncate its own rows.
        """
        self.truncated = True
        if table_name:
            self.truncated_tables.add(table_name)
        self.active = True

    def finish(self, conn: Any, *, success: bool) -> None:
        if conn is None or not self.active:
            unbind_overwrite_transaction(conn)
            return
        try:
            if success and _precommit_refusal(self.job_id, conn):
                success = False  # a requested dedupe would publish duplicates: keep the prior table
            if success:
                try:
                    # Inside the write transaction: pg_current_xact_id() is
                    # the xid that stamps xmin on every row this txn wrote.
                    with conn.cursor() as _txc:
                        _txc.execute("SELECT pg_current_xact_id()")
                        self.tx_id = int(_txc.fetchone()[0])
                except Exception:
                    self.tx_id = None
                conn.commit()
                if self.job_id:
                    try:
                        from services.auto_create_lifecycle import (
                            mark_auto_create_committed,
                        )

                        mark_auto_create_committed(self.job_id)
                    except Exception:
                        logger.debug("auto_create commit mark skipped", exc_info=True)
            else:
                conn.rollback()
        except Exception as exc:
            logger.warning(
                "PostgreSQL overwrite transaction finish failed: %s", exc, exc_info=exc
            )
        finally:
            discard_precommit_checks(self.job_id)  # run or not, a finished load's checks leave
            self.active = False
            self.truncated = False
            self.truncated_tables.clear()
            self.job_id = ""
            unbind_overwrite_transaction(conn)


_OVERWRITE_TXNS: dict[int, PgOverwriteTransaction] = {}
_OVERWRITE_LOCK = threading.Lock()
#: job id -> {(database, schema, table): check} run inside the overwrite
#: transaction before COMMIT (D402 review, M4). Entries leave on finish and at job end.
_PRECOMMIT_CHECKS: dict[str, dict[tuple[str, str, str], Any]] = {}


def register_precommit_check(
    job_id: str, check: Any, *, table: str = "", schema: str = "", database: str = ""
) -> None:
    """``check(conn) -> reason``: a non-empty reason rolls the overwrite back.

    ``schema`` is the resolved schema (``public`` when none was named), so a
    check only ever matches the table it was made for.
    """
    if job_id:
        with _OVERWRITE_LOCK:
            key = _table_key(database, schema, table)
            _PRECOMMIT_CHECKS.setdefault(str(job_id), {})[key] = check


def _ident(name: Any) -> str:
    """One spelling for an identifier on both sides: quotes stripped, case folded."""
    return str(name or "").strip().strip('"').replace('""', '"').casefold()


def _table_key(database: Any, schema: Any, table: Any) -> tuple[str, str, str]:
    """``(database, schema, table)`` as registration and lookup key it (no schema: ``public``)."""
    return str(database or ""), _ident(schema) or "public", _ident(table)


#: job id -> the dedupe key its request declared (D402 round 5). A COPY swap
#: for such a job with no check registered for its table refuses, never commits unchecked.
_DECLARED_DEDUPE: dict[str, list[str]] = {}


def _is_internal_staging(table: str) -> bool:
    """A Datawrap staging table (``_df_stg_<dest>``), never the table a user overwrites.

    An incremental COPY loads into it with ``replace_destination``, so a table
    a crashed run left behind is swapped, not created. Its rows reach the
    destination only through the merge. Nothing reaps it, so refusing here
    would refuse every later run of that route.
    """
    from services.copy_upsert import STAGING_PREFIX

    return table.startswith(_ident(STAGING_PREFIX))


def declare_dedupe_key(job_id: str, keys: Any) -> None:
    """Record the dedupe key this job's request declared (set at job start)."""
    if job_id and keys:
        with _OVERWRITE_LOCK:
            _DECLARED_DEDUPE[str(job_id)] = [str(k) for k in keys]


def discard_precommit_checks(job_id: str, *, job_done: bool = False) -> None:
    """Forget a job's checks (its load finished); ``job_done`` also forgets its declared key."""
    with _OVERWRITE_LOCK:
        _PRECOMMIT_CHECKS.pop(str(job_id or ""), None)
        if job_done:
            _DECLARED_DEDUPE.pop(str(job_id or ""), None)


def _run_check(check: Any, conn: Any) -> str:
    try:
        reason = str(check(conn) or "")
    except Exception as exc:  # noqa: BLE001 - an unproven key must not commit over the prior table
        reason = (f"the pre-commit dedupe check could not run ({type(exc).__name__}); the overwrite "
                  "was rolled back before commit and the previous table was kept")
    if reason:
        logger.error("PostgreSQL overwrite rolled back before commit: %s", reason)
    return reason


def _precommit_refusal(job_id: str, conn: Any) -> str:
    """Run every check this job registered; the first refusal, or ""."""
    with _OVERWRITE_LOCK:
        checks = list(_PRECOMMIT_CHECKS.get(str(job_id or ""), {}).values())
    for check in checks:
        if reason := _run_check(check, conn):
            return reason
    return ""


class PrecommitDedupeRefused(ValueError):
    """A staged overwrite would publish a declared key more than once (never a fast-path fallback)."""


def refuse_staged_overwrite_duplicates(cur: Any, schema: str, table: str, *, job_id: str = "") -> None:
    """On a COPY overwrite's swap, before COMMIT: raise when this load's check refuses.

    ``cur`` is the swap's cursor (its connection runs the check). Only the
    swapping job's checks for exactly this database, schema and table run;
    the job is the one ``execute_tracked`` bound (``bound_job_id``) unless
    ``job_id`` names it. Another job's check never grades this load. A job
    that declared a dedupe key but registered no check for this table refuses.
    """
    from services.auto_create_lifecycle import bound_job_id

    job = str(job_id or bound_job_id() or "")
    if not job:
        return  # not a tracked run: nothing was registered for it
    conn = getattr(cur, "connection", cur)
    database, want_schema, want_table = _table_key(
        getattr(getattr(conn, "info", None), "dbname", ""), schema, table)
    with _OVERWRITE_LOCK:
        checks = [check for (db, sch, tbl), check in _PRECOMMIT_CHECKS.get(job, {}).items()
                  if (sch, tbl) == (want_schema, want_table)
                  and (not db or not database or db == database)]
        declared = list(_DECLARED_DEDUPE.get(job, []))
    if declared and not checks and not _is_internal_staging(want_table):
        # The check was skipped somewhere upstream: never publish an unchecked
        # declared key over the prior table (D402 round 5 backstop).
        reason = (f"dedupe_key ({', '.join(declared)}) is declared for this run, but no "
                  f"pre-commit dedupe check was registered for {schema or 'public'}.{table}; "
                  "the overwrite was refused before commit and the previous table was kept")
        logger.error("PostgreSQL overwrite rolled back before commit: %s", reason)
        raise PrecommitDedupeRefused(reason)
    for check in checks:
        if reason := _run_check(check, conn):
            raise PrecommitDedupeRefused(reason)


def bind_overwrite_transaction(conn: Any, txn: PgOverwriteTransaction) -> None:
    if conn is None:
        return
    with _OVERWRITE_LOCK:
        _OVERWRITE_TXNS[id(conn)] = txn


def overwrite_transaction_for(conn: Any) -> PgOverwriteTransaction | None:
    if conn is None:
        return None
    with _OVERWRITE_LOCK:
        return _OVERWRITE_TXNS.get(id(conn))


def unbind_overwrite_transaction(conn: Any) -> None:
    if conn is None:
        return
    with _OVERWRITE_LOCK:
        _OVERWRITE_TXNS.pop(id(conn), None)


def finish_held_overwrite(conn: Any, *, success: bool) -> None:
    """Commit or roll back a PostgreSQL overwrite that deferred its commits.

    TRUNCATE and the following inserts share one transaction so a reader sees
    the old table or the new table, not a prefix of the load (R4-D06). The
    stream holds the connection across batches and closes it at the end; a
    close without this commit would roll the whole overwrite back.
    """
    txn = overwrite_transaction_for(conn)
    if txn is None:
        return
    txn.finish(conn, success=success)


def close_quietly(conn: Any) -> None:
    if conn is None:
        return
    try:
        conn.close()
    except Exception as exc:
        logger.warning("Exception suppressed: %s", exc, exc_info=exc)


def apply_postgres_session_guards(conn: Any, *, reset_first: bool = False) -> bool:
    """Disable aggressive statement/idle kills that abort long Railway transfers.

    ``statement_timeout`` and ``idle_in_transaction_session_timeout`` stay at 0
    so multi-million-row COPY / reconcile operations are not killed.  A finite
    ``lock_timeout`` (2 minutes) prevents the connection from waiting forever on
    a contended table lock, e.g. a concurrent DDL or an open transaction held by
    the operator.  DDL paths that need a shorter fail-fast window can ``SET LOCAL``
    a lower value and ``RESET`` afterwards.

    The settings go in one round trip (a multi-statement simple query is one
    implicit transaction: all of them apply or none). Four round trips per
    login, and five per reuse with ``RESET ALL`` (``reset_first``), were most
    of what a tunnelled PostgreSQL source plan spent on setup (D423).
    """
    from src.ai.copilot.tool_deadline import (
        register_connection,
        statement_timeout_seconds,
    )

    # Inside a tool call (plan, rank, sample, query...) a statement may not
    # outlive the call: the server cancels it at the call's deadline instead of
    # scanning on for a caller that gave up (D181). Transfer jobs keep 0.
    budget = statement_timeout_seconds()
    statement_ms = int(budget * 1000) if budget is not None else 0
    if budget is not None:
        # A silent socket has no server to cancel on: the abandoned call shuts
        # it from the caller's side instead (D281).
        register_connection(conn)
    from services.brand import session_application_name

    statements = [
        *(["RESET ALL"] if reset_first else []),
        f"SET statement_timeout = {statement_ms}",
        # Likewise a transaction a tool left open (a scan it stopped at its
        # budget) is ended by the server at the call's deadline, so it cannot
        # hold locks on the customer's table afterwards.
        f"SET idle_in_transaction_session_timeout = {statement_ms}",
        f"SET lock_timeout = {destination_lock_wait_seconds() * 1000}",
        # A constant from services.brand ("dataflow" / "datawrap"), never input.
        f"SET application_name = '{session_application_name()}'",
    ]
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            # Integers and a brand constant only: no input reaches this text.
            cur.execute("; ".join(statements))
        conn.autocommit = False
        return True
    except Exception:
        try:
            conn.autocommit = False
        except Exception as exc:
            logger.warning("Exception suppressed: %s", exc, exc_info=exc)
        return False


def apply_mysql_session_guards(
    conn: Any,
    *,
    lock_wait_seconds: int = 0,
    require_strict_sql_mode: bool = True,
    io_timeout: int | None = None,
) -> None:
    """Raise MySQL session I/O / wait timeouts and enable fail-closed sql_mode.

    ``wait_timeout`` / ``interactive_timeout`` are raised so long-running transfers
    are not killed.  ``lock_wait_timeout`` / ``innodb_lock_wait_timeout`` default
    to 2 minutes so a contended metadata lock or row lock fails fast instead of
    hanging the transfer indefinitely. DDL/demo callers may pass a lower
    ``lock_wait_seconds`` (e.g. 30) so a 5-row overwrite cannot sit for minutes.

    STRICT_TRANS_TABLES (+ related modes) prevent silent truncation / invalid-date
    coercion that would otherwise look like a successful write with data loss.
    When ``require_strict_sql_mode`` is True (default), failure to enable STRICT
    modes raises — never continue a transfer that can silently truncate.
    """
    lock_s = max(5, min(int(lock_wait_seconds or destination_lock_wait_seconds()), 600))
    from src.ai.copilot.tool_deadline import register_connection

    # Inside a tool call the abandoned call can end this session's blocked
    # I/O (D281); outside one this is a no-op.
    register_connection(conn)
    net = max(600, int(io_timeout or 0))
    from connectors.mysql_session_batch import apply_session_guards_batched

    # Two round trips instead of fifteen (D308); any surprise falls through to
    # the statement-by-statement path below, which owns every error rule.
    if apply_session_guards_batched(conn, lock_s=lock_s, net=net):
        return
    try:
        with conn.cursor() as cur:
            cur.execute("SET SESSION wait_timeout = 28800")
            cur.execute("SET SESSION interactive_timeout = 28800")
            # Server-side waits on the client: never below the 600s bulk
            # floor, raised for a purpose whose client waits longer (reconcile).
            cur.execute("SET SESSION net_read_timeout = %s", (net,))
            cur.execute("SET SESSION net_write_timeout = %s", (net,))
            # TIMESTAMP conversion is session-relative. The same pin is used by
            # source readers, dest writers, and generic_sql pooled connections
            # (services.timezone_policy.pin_mysql_session_utc).
            from services.timezone_policy import MYSQL_UTC_PIN_SQL

            cur.execute(MYSQL_UTC_PIN_SQL)
            cur.execute(f"SET SESSION lock_wait_timeout = {lock_s}")
            cur.execute(f"SET SESSION innodb_lock_wait_timeout = {lock_s}")
            _ensure_mysql_strict_sql_mode(cur, require=require_strict_sql_mode)
            _guard_mariadb_bulk_insert_mode(cur, conn)
    except RuntimeError:
        raise
    except Exception as exc:
        if require_strict_sql_mode:
            raise RuntimeError(
                f"MySQL session guards failed — refuse write without STRICT sql_mode: {exc}"
            ) from exc
        logger.warning("Exception suppressed: %s", exc, exc_info=exc)


def _guard_mariadb_bulk_insert_mode(cur: Any, conn: Any) -> None:
    """A MariaDB 10.6+ session must not start with both unique/FK checks off.

    A server whose global defaults are both off would put every INSERT or
    LOAD DATA into an empty table in InnoDB's bulk insert mode, which hangs
    the server under a concurrent reader (see connectors.mysql_load_data).
    Best effort here; ``execute_load_data_local`` checks again per load.
    """
    from connectors.mysql_load_data import guard_mariadb_bulk_insert_session

    try:
        guard_mariadb_bulk_insert_session(cur, conn)
    except Exception as exc:  # noqa: BLE001 - the LOAD DATA guard still runs
        logger.debug("MariaDB bulk insert session guard not applied: %s", exc)


_MYSQL_STRICT_MODES = (
    "STRICT_TRANS_TABLES",
    "STRICT_ALL_TABLES",
    "ERROR_FOR_DIVISION_BY_ZERO",
    "NO_ZERO_DATE",
    "NO_ZERO_IN_DATE",
    "NO_ENGINE_SUBSTITUTION",
)


def _server_version_text(cur: Any) -> str:
    try:
        cur.execute("SELECT VERSION()")
        row = cur.fetchone()
    except Exception as exc:  # noqa: BLE001 — a version probe never blocks a write
        logger.info("Could not read the server version: %s", exc)
        return ""
    return str((row or [""])[0] or "")


def fractional_rounding_modes_for(version: str) -> tuple[str, ...]:
    """``TIME_ROUND_FRACTIONAL`` on MariaDB 10.4+ (``version`` is ``VERSION()``), else nothing.

    MariaDB truncates the fractional seconds a narrower ``DATETIME(n)`` /
    ``TIME(n)`` cannot hold; MySQL rounds them. Rounding on both makes what
    lands equal the instant Gate-8 models (``services.carrier_instant``), so a
    faithful narrowing is not reported as a difference and a real one is.
    """
    if "mariadb" not in version.lower():
        return ()
    try:
        major, minor = (int(x) for x in version.split("-", 1)[0].split(".")[:2])
    except ValueError:
        return ()
    return ("TIME_ROUND_FRACTIONAL",) if (major, minor) >= (10, 4) else ()


def strict_sql_mode_for(current: str, version: str) -> str | None:
    """The session ``sql_mode`` with the fail-closed flags added, or ``None`` if unchanged.

    Pure: ``current`` is ``@@SESSION.sql_mode`` and ``version`` is ``VERSION()``.
    """
    parts = [p.strip().upper() for p in str(current or "").split(",") if p.strip()]
    changed = False
    for mode in (*_MYSQL_STRICT_MODES, *fractional_rounding_modes_for(version)):
        if mode not in parts:
            parts.append(mode)
            changed = True
    if "TIME_TRUNCATE_FRACTIONAL" in parts:
        # MySQL's opt-in truncation: what lands must be the rounded instant
        # Gate-8 models (services.carrier_instant), never a silently cut one.
        parts.remove("TIME_TRUNCATE_FRACTIONAL")
        changed = True
    return ",".join(parts) if changed else None


def _ensure_mysql_strict_sql_mode(cur: Any, *, require: bool = True) -> None:
    """Append fail-closed sql_mode flags without wiping existing session modes."""
    try:
        cur.execute("SELECT @@SESSION.sql_mode")
        row = cur.fetchone()
        current = (row[0] if row else "") or ""
    except Exception as exc:
        if require:
            raise RuntimeError(
                f"Could not read MySQL sql_mode — refuse write without STRICT proof: {exc}"
            ) from exc
        logger.warning("Could not read MySQL sql_mode: %s", exc, exc_info=exc)
        return
    new_mode = strict_sql_mode_for(str(current), _server_version_text(cur))
    if new_mode is None:
        return
    # Modes are fixed constants / server-returned tokens — not user input.
    try:
        cur.execute("SET SESSION sql_mode = %s", (new_mode,))
    except Exception as exc:
        if require:
            raise RuntimeError(
                f"Could not enable MySQL STRICT sql_mode ({new_mode}) — "
                f"refuse silent truncation path: {exc}"
            ) from exc
        logger.warning(
            "Could not enable MySQL STRICT sql_mode (%s): %s",
            new_mode,
            exc,
            exc_info=exc,
        )


#: How long a session waits on another session's table/row lock (seconds).
DEFAULT_LOCK_WAIT_SECONDS = 120


def destination_lock_wait_seconds() -> int:
    """The lock-wait bound every write session uses (``*_LOCK_WAIT_SECONDS``).

    PostgreSQL and MySQL sessions already waited at most 120 s; SQL Server's
    pooled sessions waited forever (``LOCK_TIMEOUT -1``), so a retry whose
    DELETE/TRUNCATE queued behind a lock the failed attempt's session still
    held froze at "Connecting to destination and creating table..." (D19).
    """
    try:
        value = int(float(getenv_brand("DEST_LOCK_WAIT_SECONDS", str(DEFAULT_LOCK_WAIT_SECONDS))))
    except ValueError:
        value = DEFAULT_LOCK_WAIT_SECONDS
    return max(1, min(value, 600))


#: What a statement that waited out its session's lock bound raises: SQL Server
#: 1222, PostgreSQL 55P03 (``lock_timeout``), MySQL/MariaDB 1205.
LOCK_WAIT_TIMEOUT_SIGNALS: tuple[str, ...] = (
    "lock request time out period exceeded",
    "canceling statement due to lock timeout",
    "lock wait timeout exceeded",
)


def is_lock_wait_timeout(exc: BaseException) -> bool:
    """True when ``exc`` is another session's lock outlasting the bounded wait.

    The whole :func:`destination_lock_wait_seconds` budget is already spent;
    the next statement on the same table queues behind the same lock.
    """
    text = str(exc).lower()
    return any(signal in text for signal in LOCK_WAIT_TIMEOUT_SIGNALS)


def apply_mssql_session_guards(
    conn: Any,
    *,
    require_ansi_warnings: bool = False,
) -> None:
    """Fail-closed SQL Server session: reject silent string truncation.

    With ``ANSI_WARNINGS OFF`` (common default on some drivers), oversized
    VARCHAR/NVARCHAR inserts truncate quietly. Force warnings ON so the
    engine errors; write-path ``quarantine_unfit_strings`` is the primary
    hold-out, this is defense-in-depth.
    When ``require_ansi_warnings`` is True (default), failure raises.
    """
    try:
        cur = getattr(conn, "cursor", None)
        if callable(cur):
            # DATETIME2(7): read the seventh fractional digit pyodbc drops.
            from connectors.sqlserver_tick import install_tick_converter

            install_tick_converter(conn)
            with conn.cursor() as c:
                c.execute("SET ANSI_WARNINGS ON")
                c.execute("SET ANSI_PADDING ON")
                c.execute(f"SET LOCK_TIMEOUT {destination_lock_wait_seconds() * 1000}")
                try:
                    c.execute("SET CONCAT_NULL_YIELDS_NULL ON")
                except Exception:
                    pass
            return
        # SQLAlchemy Connection
        execute = getattr(conn, "execute", None)
        if callable(execute):
            import sqlalchemy as sa

            conn.execute(sa.text("SET ANSI_WARNINGS ON"))
            conn.execute(sa.text("SET ANSI_PADDING ON"))
            conn.execute(sa.text(f"SET LOCK_TIMEOUT {destination_lock_wait_seconds() * 1000}"))
            try:
                conn.execute(sa.text("SET CONCAT_NULL_YIELDS_NULL ON"))
            except Exception:
                pass
            return
        if require_ansi_warnings:
            raise RuntimeError(
                "SQL Server session guards could not obtain a cursor/execute handle"
            )
    except RuntimeError:
        raise
    except Exception as exc:
        if require_ansi_warnings:
            raise RuntimeError(
                f"SQL Server ANSI_WARNINGS guards failed — refuse silent truncate: {exc}"
            ) from exc
        logger.warning("Exception suppressed: %s", exc, exc_info=exc)


@dataclass(frozen=True)
class _RawLedgerSpec:
    """Per-dialect SQL for the chunk ledger on writers that use a raw cursor.

    Postgres, MySQL and SQLite each drive a DBAPI cursor directly rather than
    SQLAlchemy, so they cannot share ``sqlalchemy_ledger_table``. Describing the
    three differences that actually exist — column types, parameter marker, and
    the insert-ignore spelling — keeps one implementation instead of three
    copies that drift. The 'rows_written returns the recorded count' rule is the
    kind of correctness detail that only survives in a single implementation.
    """

    quote_char: str
    placeholder: str
    columns: str
    create_suffix: str
    insert_prefix: str
    insert_conflict: str


_RAW_LEDGER_SPECS: dict[str, _RawLedgerSpec] = {
    "postgresql": _RawLedgerSpec(
        quote_char='"',
        placeholder="%s",
        columns=(
            " job_id TEXT NOT NULL,"
            " batch_key TEXT NOT NULL,"
            " chunk_idx INTEGER NOT NULL,"
            " rows_written INTEGER NOT NULL DEFAULT 0,"
            " row_start INTEGER NOT NULL DEFAULT 0,"
            " row_end INTEGER NOT NULL DEFAULT 0,"
            " attempt INTEGER NOT NULL DEFAULT 1,"
            " written_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),"
        ),
        create_suffix="",
        insert_prefix="INSERT INTO",
        insert_conflict=" ON CONFLICT DO NOTHING",
    ),
    "mysql": _RawLedgerSpec(
        quote_char="`",
        placeholder="%s",
        columns=(
            " job_id VARCHAR(128) NOT NULL,"
            " batch_key VARCHAR(255) NOT NULL,"
            " chunk_idx INT NOT NULL,"
            " rows_written INT NOT NULL DEFAULT 0,"
            " row_start INT NOT NULL DEFAULT 0,"
            " row_end INT NOT NULL DEFAULT 0,"
            " attempt INT NOT NULL DEFAULT 1,"
            " written_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,"
        ),
        create_suffix=" ENGINE=InnoDB",
        insert_prefix="INSERT IGNORE INTO",
        insert_conflict="",
    ),
    "sqlite": _RawLedgerSpec(
        quote_char='"',
        placeholder="?",
        columns=(
            " job_id TEXT NOT NULL,"
            " batch_key TEXT NOT NULL,"
            " chunk_idx INTEGER NOT NULL,"
            " rows_written INTEGER NOT NULL DEFAULT 0,"
            " row_start INTEGER NOT NULL DEFAULT 0,"
            " row_end INTEGER NOT NULL DEFAULT 0,"
            " attempt INTEGER NOT NULL DEFAULT 1,"
            " written_at TEXT NOT NULL DEFAULT (datetime('now')),"
        ),
        create_suffix="",
        insert_prefix="INSERT OR IGNORE INTO",
        insert_conflict="",
    ),
}


def _raw_ledger_spec(dialect: str) -> _RawLedgerSpec:
    spec = _RAW_LEDGER_SPECS.get((dialect or "").strip().lower())
    if spec is None:
        raise ValueError(f"No raw chunk ledger defined for dialect '{dialect}'")
    return spec


def _raw_ledger_ref(spec: _RawLedgerSpec, schema: str | None) -> str:
    """Fully-qualified, quoted ledger table reference."""
    from connectors.sql_identifiers import quote_sql_identifier

    table = quote_sql_identifier(LEDGER_TABLE, spec.quote_char)
    if schema:
        return f"{quote_sql_identifier(schema, spec.quote_char)}.{table}"
    return table


def ensure_raw_write_ledger(
    cur: Any, *, dialect: str, schema: str | None = None
) -> None:
    """Create the durable chunk ledger used to skip already-committed inserts."""
    spec = _raw_ledger_spec(dialect)
    ref = _raw_ledger_ref(spec, schema)
    cur.execute(
        f"CREATE TABLE IF NOT EXISTS {ref} ("  # nosec: B608 — identifiers are quoted, dialect SQL is a constant
        f"{spec.columns}"
        " PRIMARY KEY (job_id, batch_key, chunk_idx)"
        f"){spec.create_suffix}"
    )
    # Property 4 — migrate pre-existing ledgers that lack row_range / attempt.
    _ensure_raw_ledger_p4_columns(cur, dialect=dialect, ref=ref)


def _ensure_raw_ledger_p4_columns(cur: Any, *, dialect: str, ref: str) -> None:
    """Add row_start/row_end/attempt when an older ledger table already exists."""
    dialect_n = (dialect or "").strip().lower()
    adds = (
        ("row_start", "INTEGER NOT NULL DEFAULT 0", "INT NOT NULL DEFAULT 0"),
        ("row_end", "INTEGER NOT NULL DEFAULT 0", "INT NOT NULL DEFAULT 0"),
        ("attempt", "INTEGER NOT NULL DEFAULT 1", "INT NOT NULL DEFAULT 1"),
    )
    for name, pg_sqlite_typ, mysql_typ in adds:
        typ = mysql_typ if dialect_n == "mysql" else pg_sqlite_typ
        try:
            if dialect_n == "postgresql":
                cur.execute(
                    f"ALTER TABLE {ref} ADD COLUMN IF NOT EXISTS {name} {typ}"  # nosec B608
                )
            elif dialect_n == "mysql":
                # MySQL lacks IF NOT EXISTS for ADD COLUMN on older versions.
                cur.execute(f"ALTER TABLE {ref} ADD COLUMN {name} {typ}")  # nosec B608
            else:
                cur.execute(f"ALTER TABLE {ref} ADD COLUMN {name} {typ}")  # nosec B608
        except Exception as exc:
            msg = str(exc).lower()
            if any(
                tok in msg
                for tok in (
                    "duplicate column",
                    "already exists",
                    "exist",
                )
            ):
                continue
            # Non-fatal — mark path can still degrade to legacy columns.
            logger.debug("ledger P4 column %s migrate skipped: %s", name, exc)


def raw_chunk_rows_written(
    cur: Any,
    *,
    dialect: str,
    job_id: str,
    batch_key: str,
    chunk_idx: int,
    schema: str | None = None,
) -> int | None:
    """Rows this chunk committed in an earlier attempt, or ``None`` if it never did.

    Returning the recorded count rather than a boolean is what keeps a skipping
    retry honest. A chunk that quarantined some of its rows committed fewer rows
    than it held, so crediting ``len(batch)`` on replay would over-report the
    transfer and make reconcile disagree with the destination. Replaying the
    stored count reproduces exactly what the first attempt achieved.
    """
    spec = _raw_ledger_spec(dialect)
    ref = _raw_ledger_ref(spec, schema)
    ph = spec.placeholder
    cur.execute(
        f"SELECT rows_written FROM {ref} "  # nosec: B608 — identifiers are quoted, dialect SQL is a constant
        f"WHERE job_id = {ph} AND batch_key = {ph} AND chunk_idx = {ph}",
        (job_id, batch_key, chunk_idx),
    )
    row = cur.fetchone()
    if row is None:
        return None
    try:
        return max(0, int(row[0] or 0))
    except (TypeError, ValueError):
        return 0


def mark_raw_chunk_committed(
    cur: Any,
    *,
    dialect: str,
    job_id: str,
    batch_key: str,
    chunk_idx: int,
    rows_written: int,
    schema: str | None = None,
    row_start: int | None = None,
    row_end: int | None = None,
    attempt: int = 1,
) -> None:
    """Record a committed chunk inside the same transaction as its data write.

    Property 4 — ``chunk_id`` is ``{batch_key}:{chunk_idx}``; ``row_start``/
    ``row_end`` bound the inclusive source-row range covered by this chunk;
    ``attempt`` records which try committed (resume skips already-committed).
    """
    spec = _raw_ledger_spec(dialect)
    ref = _raw_ledger_ref(spec, schema)
    ph = spec.placeholder
    n = int(rows_written)
    start = int(row_start) if row_start is not None else 0
    end = int(row_end) if row_end is not None else max(0, start + n - 1) if n else start
    # SAVEPOINT so a missing-column failure on PG does not abort the data txn.
    use_sp = (dialect or "").strip().lower() == "postgresql"
    if use_sp:
        cur.execute("SAVEPOINT df_ledger_mark")
    try:
        cur.execute(
            f"{spec.insert_prefix} {ref} "  # nosec: B608 — identifiers are quoted
            f"(job_id, batch_key, chunk_idx, rows_written, row_start, row_end, attempt) "
            f"VALUES ({ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}){spec.insert_conflict}",
            (job_id, batch_key, chunk_idx, n, start, end, int(attempt)),
        )
        if use_sp:
            cur.execute("RELEASE SAVEPOINT df_ledger_mark")
    except Exception as exc:
        # Pre-Property-4 ledgers lack row_start/row_end/attempt — degrade once.
        msg = str(exc).lower()
        if not any(
            tok in msg
            for tok in (
                "row_start",
                "row_end",
                "attempt",
                "no such column",
                "unknown column",
                "does not exist",
            )
        ):
            if use_sp:
                try:
                    cur.execute("ROLLBACK TO SAVEPOINT df_ledger_mark")
                except Exception:
                    pass
            raise
        if use_sp:
            cur.execute("ROLLBACK TO SAVEPOINT df_ledger_mark")
        cur.execute(
            f"{spec.insert_prefix} {ref} "  # nosec: B608
            f"(job_id, batch_key, chunk_idx, rows_written) "
            f"VALUES ({ph}, {ph}, {ph}, {ph}){spec.insert_conflict}",
            (job_id, batch_key, chunk_idx, n),
        )


def sqlalchemy_ledger_table(metadata: Any, schema: str | None = None) -> Any:
    """Build the dialect-portable ``Table`` object for the chunk ledger.

    The Postgres and MySQL ledgers are hand-written DDL because those writers use
    raw DBAPI cursors. Every other SQL destination goes through SQLAlchemy, so
    modelling the ledger as a Core ``Table`` gets correct DDL, quoting, and type
    mapping for Snowflake, BigQuery, SQL Server, Oracle, DuckDB, Databricks and
    Synapse from one definition instead of seven dialect branches.

    ``VARCHAR`` lengths are explicit because Oracle and SQL Server reject
    unbounded ``VARCHAR`` in a primary key, and the composite key is what makes
    the "was this chunk already committed?" lookup exact.
    """
    import sqlalchemy as sa

    return sa.Table(
        LEDGER_TABLE,
        metadata,
        sa.Column("job_id", sa.String(128), primary_key=True, nullable=False),
        sa.Column("batch_key", sa.String(255), primary_key=True, nullable=False),
        sa.Column("chunk_idx", sa.Integer, primary_key=True, nullable=False),
        sa.Column("rows_written", sa.Integer, nullable=False, default=0),
        sa.Column("row_start", sa.Integer, nullable=False, default=0),
        sa.Column("row_end", sa.Integer, nullable=False, default=0),
        sa.Column("attempt", sa.Integer, nullable=False, default=1),
        sa.Column(
            "written_at",
            sa.DateTime(timezone=True),
            nullable=False,
            default=lambda: datetime.now(timezone.utc),
        ),
        schema=schema or None,
        keep_existing=True,
    )


def ensure_sqlalchemy_write_ledger(
    conn: Any,
    *,
    schema: str | None = None,
) -> Any | None:
    """Create the chunk ledger for a SQLAlchemy destination if it is absent.

    Returns the ``Table`` object, or ``None`` when the ledger cannot be created.
    A ``None`` return is not fatal — the caller degrades to unguarded writes —
    but it *is* reported so the operator learns that retries on this destination
    may duplicate rows rather than discovering it from a row count later.
    """
    import sqlalchemy as sa

    try:
        metadata = sa.MetaData()
        table = sqlalchemy_ledger_table(metadata, schema)
        table.create(bind=conn, checkfirst=True)
        return table
    except Exception as exc:
        logger.warning(
            "Could not create write ledger%s: %s. Chunk retries on this "
            "destination cannot be de-duplicated.",
            f" in schema {schema}" if schema else "",
            exc,
        )
        return None


def sqlalchemy_chunk_rows_written(
    conn: Any,
    table: Any,
    *,
    job_id: str,
    batch_key: str,
    chunk_idx: int,
) -> int | None:
    """Rows this chunk committed in an earlier attempt, or ``None`` if it never did.

    Returning the recorded count rather than a boolean is what keeps the retry
    honest. A chunk that quarantined some rows committed fewer rows than it held,
    so a skipping retry that assumed "whole batch landed" would inflate the
    reported total and make reconcile disagree with the destination. Replaying
    the stored count reproduces exactly what the first attempt achieved.
    """
    import sqlalchemy as sa

    stmt = sa.select(table.c.rows_written).where(
        sa.and_(
            table.c.job_id == job_id,
            table.c.batch_key == batch_key,
            table.c.chunk_idx == chunk_idx,
        )
    )
    row = conn.execute(stmt).first()
    if row is None:
        return None
    try:
        return max(0, int(row[0] or 0))
    except (TypeError, ValueError):
        return 0


def mark_sqlalchemy_chunk_committed(
    conn: Any,
    table: Any,
    *,
    job_id: str,
    batch_key: str,
    chunk_idx: int,
    rows_written: int,
    row_start: int | None = None,
    row_end: int | None = None,
    attempt: int = 1,
) -> None:
    """Record a committed chunk.

    Must be executed inside the same transaction as the chunk's data write, so
    the ledger row and the rows it vouches for commit or roll back together. A
    ledger entry written in a separate transaction could survive a rolled-back
    data write and cause the retry to skip a chunk that never landed — losing
    rows, which is worse than duplicating them.

    An insert conflict means a concurrent attempt already claimed the chunk;
    that is the idempotent outcome we want, so it is swallowed deliberately.
    """
    from datetime import datetime as _dt
    from datetime import timezone as _tz

    n = int(rows_written)
    start = int(row_start) if row_start is not None else 0
    end = int(row_end) if row_end is not None else max(0, start + n - 1) if n else start
    values = {
        "job_id": job_id,
        "batch_key": batch_key,
        "chunk_idx": chunk_idx,
        "rows_written": n,
        "written_at": _dt.now(_tz.utc),
    }
    # Optional Property-4 columns — omit when the live table predates them.
    cols = getattr(table, "c", None)
    if cols is not None and hasattr(cols, "row_start"):
        values["row_start"] = start
        values["row_end"] = end
        values["attempt"] = int(attempt)
    try:
        conn.execute(table.insert().values(**values))
    except Exception as exc:
        if _is_duplicate_key_error(exc):
            return
        raise


def _is_duplicate_key_error(exc: BaseException) -> bool:
    """Whether an exception is a primary-key / unique violation.

    CHECK, FOREIGN KEY and NOT NULL violations also surface as IntegrityError
    (SQL Server error 547, 515, ...) — they must NOT be treated as duplicates:
    silently skipping them mislabels a contract violation as a repeat row.
    """
    text = str(exc).lower()
    non_duplicate_signals = (
        "check constraint",
        "conflicted with the check",
        "foreign key constraint",
        "conflicted with the foreign key",
        "cannot insert null",
        "cannot insert the value null",
        "not null constraint",
        "does not allow nulls",
        "violates not-null constraint",
        "violates check constraint",
    )
    if any(s in text for s in non_duplicate_signals):
        return False
    signals = (
        "duplicate key",
        "unique constraint",
        "uniqueness constraint",
        "already exists",
        "duplicate entry",
        "integrityerror",
        "unique index",
        "violation of primary key",
        "sqlstate[23",
    )
    return any(s in text for s in signals) or type(exc).__name__ == "IntegrityError"


def build_write_batch_key(
    *,
    table_name: str,
    file_batch_idx: int | None = None,
    extra: str | None = None,
) -> str:
    parts = [table_name or "table"]
    if file_batch_idx is not None:
        parts.append(str(file_batch_idx))
    if extra:
        parts.append(extra)
    return ":".join(parts)[:240]


def cleanup_write_ledger(
    *,
    dest_type: str,
    cfg: dict[str, Any],
    job_id: str | None,
) -> None:
    """Best-effort delete of per-job ledger rows after a successful transfer."""
    if not job_id:
        return
    dest = (dest_type or "").lower()
    try:
        if dest in {"postgresql", "redshift"}:
            from psycopg2 import sql

            from connectors.postgresql_conn import get_connection

            conn = get_connection(
                host=cfg.get("host", ""),
                port=int(cfg.get("port") or (5439 if dest == "redshift" else 5432)),
                database=cfg.get("database", ""),
                username=cfg.get("username", ""),
                password=cfg.get("password", ""),
                connection_string=cfg.get("connection_string", ""),
                ssl=bool(cfg.get("ssl", False)),
            )
            try:
                from services.dialect_profiles import default_schema_for

                schema = cfg.get("schema") or default_schema_for(dest) or "public"
                with conn.cursor() as cur:
                    cur.execute(
                        sql.SQL("DELETE FROM {}.{} WHERE job_id = %s").format(
                            sql.Identifier(schema),
                            sql.Identifier(LEDGER_TABLE),
                        ),
                        (job_id,),
                    )
                conn.commit()
            finally:
                close_quietly(conn)
        elif dest == "mysql":
            from connectors.mysql_conn import get_connection

            conn = get_connection(
                host=cfg.get("host", ""),
                port=int(cfg.get("port") or 3306),
                database=cfg.get("database", ""),
                username=cfg.get("username", ""),
                password=cfg.get("password", ""),
                connection_string=cfg.get("connection_string", ""),
                ssl=bool(cfg.get("ssl", False)),
            )
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        f"DELETE FROM `{LEDGER_TABLE}` WHERE job_id = %s",  # nosec: B608 — LEDGER_TABLE is a module constant
                        (job_id,),
                    )
                conn.commit()
            finally:
                close_quietly(conn)
        else:
            _cleanup_sqlalchemy_ledger(dest_type=dest, cfg=cfg, job_id=job_id)
    except Exception as exc:
        # Ledger cleanup must never fail a successful transfer.
        logger.warning("Exception suppressed: %s", exc, exc_info=exc)


def _cleanup_sqlalchemy_ledger(
    *,
    dest_type: str,
    cfg: dict[str, Any],
    job_id: str,
) -> None:
    """Drop this job's ledger rows on a SQLAlchemy destination.

    Skipped when the destination never had a ledger, so we do not open a
    connection just to look for a table that cannot exist.
    """
    from services.replay_safety import destination_has_chunk_ledger

    if not destination_has_chunk_ledger(dest_type):
        return

    import sqlalchemy as sa

    from connectors.generic_sql import _engine, _schema_name
    from services.engine_pool import release_engine

    engine = None
    try:
        engine = _engine({**cfg, "type": dest_type})
        schema = _schema_name({**cfg, "type": dest_type})
        table = sqlalchemy_ledger_table(sa.MetaData(), schema)
        with engine.connect() as conn:
            if not sa.inspect(conn).has_table(LEDGER_TABLE, schema=schema or None):
                return
            conn.execute(table.delete().where(table.c.job_id == job_id))
            conn.commit()
    finally:
        if engine is not None:
            release_engine(engine)
