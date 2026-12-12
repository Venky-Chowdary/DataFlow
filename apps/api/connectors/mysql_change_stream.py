"""MySQL binlog CDC reader using python-mysql-replication.

Requires ``binlog_format=ROW`` and a user with ``REPLICATION SLAVE`` and
``REPLICATION CLIENT`` privileges. Falls back to query-based CDC when the
deployment does not expose the binlog.

Schema history is persisted on DDL observation so decode schemas can be rebuilt
after restart. Lag is exposed via ``replication_lag_seconds()``.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Iterator
from datetime import datetime, timezone
from typing import Any

from services.brand_env import getenv_brand
from services.cdc_capability import LogCaptureRefusal, classify_log_capture_failure
from services.cdc_engine import ChangeBatch
from services.cdc_schema_history import (
    connection_fingerprint,
    last_ddl_at,
    rebuild_schema,
    record_ddl,
)

from connectors.mysql_conn import get_connection
from connectors.mysql_reader import (
    _instant_set_from_types,
    _mysql_column_types,
    read_table_batch,
    read_table_scan_batch,
)
from connectors.sql_identifiers import quote_table_ref
from services.cdc_cursor_gap import CdcBinlogGapError
from services.timezone_policy import mysql_timestamp_instant_wire
from services.value_serializer import WireCell, wire_cell

_DDL_RE = re.compile(
    r"\b(ALTER|CREATE|DROP|RENAME)\s+TABLE\b",
    re.IGNORECASE,
)

_logger = logging.getLogger(__name__)


def _binlog_file_index(name: str) -> tuple[str, int] | None:
    """``mysql-bin.000123`` → ``("mysql-bin", 123)``. None when unordered."""
    text = str(name or "")
    prefix, dot, suffix = text.rpartition(".")
    if not dot or not prefix or not suffix.isdigit():
        return None
    return prefix, int(suffix)


def resume_token_from_consumed(
    previous: dict[str, Any] | None,
    consumed: dict[str, Any] | None,
    *,
    tables: list[str] | None = None,
) -> dict[str, Any] | None:
    """Next resume position is a binlog point this poll actually read.

    ``SHOW MASTER STATUS`` and ``gtid_executed`` move when other sessions
    commit. Stamping that live head onto an empty poll made the next
    ``auto_position`` start past an update that was never applied
    (DEF-C-005: source id 7 is 7777, destination still 17, job completed
    with 0 records).
    """
    base = dict(previous) if isinstance(previous, dict) else {}
    if not consumed:
        return base or None
    token = dict(base)
    file_name = consumed.get("file")
    pos = consumed.get("pos")
    if file_name:
        token["file"] = file_name
    if pos is not None:
        token["pos"] = pos
    if consumed.get("tables"):
        token["tables"] = list(consumed["tables"])
    elif tables and "tables" not in token:
        token["tables"] = list(tables)
    # File and position are the resume. A GTID copied from the live master
    # includes transactions this poll did not apply, and the next reader
    # uses it whenever the file is missing.
    if file_name and pos is not None:
        token.pop("gtid", None)
        token.pop("gtid_set", None)
    return token or None


def published_resume_token(
    previous: dict[str, Any] | None,
    last_position: dict[str, Any] | None,
    *,
    emitted: bool,
    captured_row_dropped: bool,
) -> dict[str, Any] | None:
    """Watermark this poll may publish.

    An Xid moves the binlog even when this table emitted nothing. Publishing
    that head made the next read start past an insert, update, or delete
    that was never applied (DEF-B2-009). A captured-table row that could not
    be applied also refuses the advance. Returns None unless a captured-table
    batch was emitted and no captured row was dropped.
    """
    if not emitted or captured_row_dropped or not last_position:
        return None
    return resume_token_from_consumed(previous, last_position)


def binlog_schema_matches(event_schema: str, database: str) -> bool:
    """Row events for this database, case-insensitive.

    A case mismatch used to drop the row and still let the following Xid
    advance the resume position past it. An empty configured database does
    not filter (the reader was not told a schema).
    """
    wanted = str(database or "").casefold()
    if not wanted:
        return True
    return str(event_schema or "").casefold() == wanted


def consumed_reached_binlog_head(
    consumed_file: str,
    consumed_pos: int,
    head_file: str,
    head_pos: int,
) -> bool | None:
    """True when this poll read up to the head captured before the stream opened.

    A later file with the same prefix is past that head. Two names that cannot
    be ordered return None so a busy server is not failed on a guess.
    """
    try:
        consumed_at = int(consumed_pos)
        head_at = int(head_pos)
    except (TypeError, ValueError):
        return None
    if str(consumed_file) == str(head_file):
        return consumed_at >= head_at
    consumed_idx = _binlog_file_index(consumed_file)
    head_idx = _binlog_file_index(head_file)
    if (
        consumed_idx is None
        or head_idx is None
        or consumed_idx[0] != head_idx[0]
    ):
        return None
    if consumed_idx[1] != head_idx[1]:
        return consumed_idx[1] > head_idx[1]
    return consumed_at >= head_at


def _decode_binlog_json(value: Any) -> Any:
    """Turn the ``bytes`` keys and string leaves of a binlog JSON document into ``str``.

    python-mysql-replication decodes a MySQL binary JSON column into Python
    containers whose keys and string values are ``bytes``. Serialised as is,
    the keys read ``"b'k'"`` and the strings base64. A container can only come
    from a JSON column (a BLOB stays ``bytes``), so decoding inside containers
    never touches real binary data.
    """
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    if isinstance(value, dict):
        return {_decode_binlog_json(k): _decode_binlog_json(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_decode_binlog_json(v) for v in value]
    return value


_ROLE_GRANT = re.compile(r"^GRANT\s+(`[^`]+`(?:@`[^`]*`)?(?:\s*,\s*`[^`]+`(?:@`[^`]*`)?)*)\s+TO\s", re.I)
_GLOBAL_GRANT = re.compile(r"^GRANT\s+(.+?)\s+ON\s+\*\.\*\s+TO\s", re.I)
#: Global privileges that satisfy each binlog requirement (``ALL PRIVILEGES``
#: satisfies both). SUPER and MariaDB's BINLOG MONITOR also allow SHOW MASTER STATUS.
_BINLOG_PRIVILEGES = {
    "REPLICATION SLAVE": {"REPLICATION SLAVE"},
    "REPLICATION CLIENT": {"REPLICATION CLIENT", "SUPER", "BINLOG MONITOR"},
}


def _global_privileges(cur: Any, statement: str) -> tuple[set[str], list[str]]:
    """Global (``*.*``) privileges and role names listed by a SHOW GRANTS statement."""
    cur.execute(statement)
    privileges: set[str] = set()
    roles: list[str] = []
    for (line,) in cur.fetchall():
        text = str(line).strip()
        role_match = _ROLE_GRANT.match(text)
        if role_match:
            roles.extend(part.strip() for part in role_match.group(1).split(","))
            continue
        global_match = _GLOBAL_GRANT.match(text)
        if global_match:
            privileges.update(p.strip().upper() for p in global_match.group(1).split(","))
    return privileges, roles


def _missing_replication_privileges(cur: Any) -> list[str]:
    """Binlog privileges the current user lacks; empty when satisfied or unknowable."""
    try:
        privileges, roles = _global_privileges(cur, "SHOW GRANTS FOR CURRENT_USER()")
        if roles:
            privileges |= _global_privileges(
                cur, f"SHOW GRANTS FOR CURRENT_USER() USING {', '.join(roles)}"
            )[0]
    except Exception as exc:
        _logger.warning("MySQL CDC grant check inconclusive: %s", exc)
        return []
    if "ALL PRIVILEGES" in privileges or "ALL" in privileges:
        return []
    return [
        name for name, accepted in _BINLOG_PRIVILEGES.items() if not privileges & accepted
    ]


def _serialize(value: Any, *, instant: bool = False) -> str:
    """One binlog/keyset cell as a wire cell (marked, so apply encodes it once).

    ``instant`` is a MySQL ``TIMESTAMP`` column: its digits are the UTC instant
    (binlog and a UTC-pinned session both hand back naive UTC), so the wire
    carries the offset the way ``mysql_reader`` does. A ``DATETIME`` stays
    zoneless wall-clock.
    """
    if isinstance(value, (dict, list, tuple)):
        value = _decode_binlog_json(value)
    if instant:
        value = mysql_timestamp_instant_wire(value)
    if isinstance(value, datetime):
        return WireCell(value.isoformat())
    return wire_cell(value)


class MySqlChangeStreamCdc:
    """Log-based CDC for MySQL using the binlog stream."""

    #: Why :meth:`is_available` said no, classified for the caller.
    unavailable_reason: LogCaptureRefusal | None = None

    def __init__(
        self,
        cfg: dict[str, Any],
        table: str | list[str],
        primary_key: str,
        columns: list[str] | None = None,
        resume_token: dict[str, Any] | str | None = None,
        batch_size: int = 1000,
        max_wait_seconds: float = 30.0,
        cursor_key: str = "",
        primary_keys: dict[str, str] | None = None,
    ) -> None:
        from services.cdc_multi_table import normalize_table_list
        from services.cdc_table_name import bare_table_keys, split_cdc_tables

        self.cfg = cfg
        default_db = cfg.get("database") or cfg.get("schema") or ""
        # D223: 'shop.orders' is table orders in database shop, joined once.
        resolved_db, self.tables = split_cdc_tables(
            normalize_table_list(table), default_db, dialect="mysql"
        )
        self.database = resolved_db or default_db
        if not self.tables:
            raise ValueError("MySQL CDC requires at least one table")
        self.table = self.tables[0]
        from services.cdc_identity import require_cdc_primary_keys_map

        self.primary_keys = require_cdc_primary_keys_map(
            self.tables, primary_key=primary_key,
            primary_keys=bare_table_keys(primary_keys, self.database),
        )
        self.primary_key = self.primary_keys[self.table]
        self.columns = columns
        self.batch_size = batch_size
        self.max_wait_seconds = max_wait_seconds
        self.cursor_key = cursor_key or (
            f"mysql:{self.database}:{','.join(self.tables)}"
            if len(self.tables) > 1
            else f"mysql:{self.database}:{self.table}"
        )
        # Per-table ordinal → name map. A single shared list keyed on tables[0]
        # remapped every captured table's positional UNKNOWN_COLn keys into
        # the wrong columns, so deletes removed the wrong destination rows.
        self._column_names_cache: dict[str, list[str]] = {}
        #: Per-table ``TIMESTAMP`` columns (instants on the wire), same keying.
        self._instant_columns_cache: dict[str, frozenset[str]] = {}
        self.source_key = connection_fingerprint(
            {**cfg, "type": "mysql"},
            connector_id=str(cfg.get("connector_id") or ""),
        )
        self.decode_schema: dict[str, Any] = {}
        self.last_ddl_at: str | None = None
        self._last_event_at: datetime | None = None
        self._last_event_commit_at: datetime | None = None
        self._last_heartbeat_at: datetime | None = None
        self._lag_observation: dict | None = None
        self._schema_ready = False
        self._processed_signal_ids: set[str] = set()
        self.signal_table = str(cfg.get("signal_table") or "dataflow_signal")
        self._signal_table_ready = False
        self._last_signal_poll_at = 0.0
        try:

            self._signal_poll_interval_sec = float(
                getenv_brand(
                    "CDC_SIGNAL_POLL_SEC",
                    str(cfg.get("signal_poll_interval_sec") or 15),
                )
            )
        except Exception:
            self._signal_poll_interval_sec = 15.0
        from services.cdc_resume_tokens import unwrap_resume_token

        parsed = unwrap_resume_token(resume_token) if resume_token else None
        # A double-encoded watermark used to fail one json.loads and start
        # the reader at the current end of the binlog, skipping the gap.
        self.resume_token = parsed if isinstance(parsed, dict) else None
        from services.cdc_lease import CdcLeaseGuard

        self._lease = CdcLeaseGuard(
            cursor_key=self.cursor_key,
            resource=f"mysql_server_id:{self._mysql_server_id()}",
            holder_id=str(cfg.get("lease_holder_id") or ""),
            job_id=str(cfg.get("job_id") or ""),
            meta={
                "tables": list(self.tables),
                "database": self.database,
                "engine": "mysql",
                "shared_reader": len(self.tables) > 1,
            },
        )
        self._binlog_catalog_cache: dict[str, Any] | None = None
        self._binlog_catalog_cache_at: float = 0.0

    @property
    def lease_holder_id(self) -> str:
        return self._lease.holder_id

    @lease_holder_id.setter
    def lease_holder_id(self, value: str) -> None:
        self._lease.holder_id = value

    @property
    def _lease_acquired(self) -> bool:
        return self._lease.acquired

    def _conn(self):
        return get_connection(
            host=self.cfg.get("host") or "localhost",
            port=self.cfg.get("port") or 3306,
            database=self.database,
            username=self.cfg.get("username") or "",
            password=self.cfg.get("password") or "",
            connection_string=self.cfg.get("connection_string") or "",
            ssl=bool(self.cfg.get("ssl")),
        )

    def _mysql_server_id(self) -> int:
        configured = self.cfg.get("server_id") or self.cfg.get("binlog_server_id")
        if configured is not None:
            return int(configured)
        import hashlib

        # Shared multi-table readers must use one server_id for the whole set
        # (Debezium-class); per-table hashing would open N concurrent consumers.
        table_key = ",".join(sorted(t.lower() for t in self.tables))
        digest = hashlib.sha1(  # noqa: S324
            f"{self.cfg.get('host')}|{self.database}|{table_key}|{self.cursor_key}".encode(),
            usedforsecurity=False,
        ).hexdigest()
        return 10_000 + (int(digest[:6], 16) % 1_000_000)

    def _acquire_cdc_lease(self) -> None:
        self._lease.ensure()

    def close(self) -> None:
        self._lease.release()

    def capture_has_pending(self) -> bool | None:
        """True when this poll stopped before the head captured at poll start.

        The head is ``SHOW MASTER STATUS`` taken before the stream opens.
        Writes that land after that snapshot belong to the next poll. Comparing
        to the live master instead keeps a busy server pending until the round
        budget fails a catch-up that already read this table.
        ``None`` when this reader has not consumed a position, no head was
        captured, or the two binlog names cannot be ordered.
        """
        consumed_file = getattr(self, "_consumed_file", None)
        consumed_pos = getattr(self, "_consumed_pos", None)
        head_file = getattr(self, "_poll_head_file", None)
        head_pos = getattr(self, "_poll_head_pos", None)
        if (
            not consumed_file
            or consumed_pos is None
            or not head_file
            or head_pos is None
        ):
            return None
        reached = consumed_reached_binlog_head(
            str(consumed_file),
            int(consumed_pos),
            str(head_file),
            int(head_pos),
        )
        if reached is None:
            return None
        return not reached

    def is_available(self) -> bool:
        """True when binlog is ON + ROW format and pymysqlreplication is importable.

        Also False when the connecting user lacks ``REPLICATION SLAVE`` or
        ``REPLICATION CLIENT`` (D176): the snapshot would otherwise commit and
        the run die afterwards on error 1227. When the grants cannot be read
        the check is inconclusive and does not block; poll() still raises.

        A ``False`` answer records :attr:`unavailable_reason` so the caller can
        separate "this server does not write a ROW binlog" (degrade, declared)
        from an attach failure that would silently stop carrying DELETEs.
        """
        self.unavailable_reason = None
        try:
            import pymysqlreplication  # noqa: F401
        except ImportError as exc:
            self.unavailable_reason = classify_log_capture_failure("mysql", f"ImportError: {exc}")
            return False
        binlog_row_ready: bool | None = None
        try:
            conn = self._conn()
            with conn.cursor() as cur:
                cur.execute("SHOW VARIABLES LIKE 'log_bin'")
                row = cur.fetchone()
                if not row or str(row[1]).lower() not in {"on", "1", "true"}:
                    conn.close()
                    binlog_row_ready = False
                    raise RuntimeError(
                        f"log_bin={(row[1] if row else 'unknown')} — binary logging is off"
                    )
                cur.execute("SHOW VARIABLES LIKE 'binlog_format'")
                row = cur.fetchone()
                if not row or (row[1] or "").upper() != "ROW":
                    conn.close()
                    binlog_row_ready = False
                    raise RuntimeError(
                        f"binlog_format={(row[1] if row else 'unknown')} — ROW format required"
                    )
                # Debezium-class: MINIMAL/PARTIAL after-images omit unchanged cols
                # and would NULL-wipe on SQL upsert — refuse until FULL.
                cur.execute("SHOW VARIABLES LIKE 'binlog_row_image'")
                row = cur.fetchone()
                if row and (row[1] or "").upper() not in {"FULL", ""}:
                    conn.close()
                    binlog_row_ready = False
                    raise RuntimeError(
                        f"binlog_row_image={row[1]} — FULL required so upserts do not NULL-wipe"
                    )
                missing = _missing_replication_privileges(cur)
                if missing:
                    conn.close()
                    raise RuntimeError(
                        f"the MySQL user needs REPLICATION SLAVE and REPLICATION CLIENT "
                        f"on *.* to read the binlog; missing {' and '.join(missing)} "
                        "(access denied for binlog streaming, error 1227)"
                    )
            conn.close()

            try:
                kwargs = self._binlog_kwargs(blocking=False, only_events=[])
                from pymysqlreplication import BinLogStreamReader

                stream = BinLogStreamReader(**kwargs)
                stream.close()
            except Exception as exc:
                # Vars and grants OK — treat as available; poll will raise with detail.
                _logger.warning("Exception suppressed: %s", exc, exc_info=exc)
            return True
        except Exception as exc:
            self.unavailable_reason = classify_log_capture_failure(
                "mysql", str(exc), server_log_enabled=binlog_row_ready
            )
            _logger.warning(
                "MySQL binlog capture unavailable: %s (%s)",
                self.unavailable_reason.detail,
                self.unavailable_reason.cause,
            )
            return False

    def _binlog_connection_settings(self) -> dict[str, Any]:
        return self._binlog_dial()[0]

    def _binlog_dial(self) -> tuple[dict[str, Any], Any]:
        """Dial settings for the binlog reader, under the one MySQL TLS plan.

        The binlog carries row data, so it gets the same TLS contract as every
        other MySQL dial (QA MySQL D10): ssl=True and public proxies require
        TLS, VERIFY_* verifies, DISABLED is plaintext only where allowed. It
        used to set no TLS option at all, and to ignore a DSN's host.
        """
        from connectors.mysql_tls import mysql_tls_plan, resolved_kwargs_for_external_dial
        from connectors.sql_dsn import resolve_sql_endpoint

        dsn = str(self.cfg.get("connection_string") or "")
        ep = resolve_sql_endpoint(
            family="mysql", host=str(self.cfg.get("host") or ""),
            port=int(self.cfg.get("port") or 0), database=str(self.cfg.get("database") or ""),
            username=str(self.cfg.get("username") or ""),
            password=str(self.cfg.get("password") or ""), connection_string=dsn,
            default_port=3306,
        )
        base = {"host": ep["host"] or "localhost", "port": int(ep["port"] or 3306),
                "user": ep["username"] or "", "password": ep["password"] or ""}
        from connectors.generic_sql import connection_options

        plan = mysql_tls_plan(ssl=bool(self.cfg.get("ssl")), connection_string=dsn,
                              host=base["host"], options=connection_options(self.cfg))
        return resolved_kwargs_for_external_dial(base, plan, host=base["host"]), (plan, base["host"])

    def _binlog_kwargs(self, blocking: bool, only_events: list[type]) -> dict[str, Any]:
        # Unique server_id per connector/table so multi-stream CDC does not collide.
        server_id = self._mysql_server_id()
        from connectors.mysql_tls import checked_external_connect

        settings, (plan, host) = self._binlog_dial()
        kwargs: dict[str, Any] = {
            "connection_settings": settings,
            # The reader dials its control and stream connections itself; each
            # one is checked like dial_pymysql checks ours (REQUIRED / VERIFY_*
            # never streams row data in plaintext).
            "pymysql_wrapper": checked_external_connect(plan, host),
            "server_id": server_id,
            "resume_stream": True,
            "blocking": blocking,
            # Do not filter at the pymysqlreplication packet level. We filter
            # by schema/table below; packet-level filtering can drop TableMap
            # events needed to decode WriteRows events after a RotateEvent.
            "only_schemas": None,
            "only_tables": None,
        }
        # An empty ``only_events`` list is an allowlist matching NOTHING (the
        # reader would silently yield zero events). Only set it when non-empty;
        # otherwise leave it unset so BinLogStreamReader streams all events.
        if only_events:
            kwargs["only_events"] = only_events
        # Prefer file/pos resume when present; mixing GTID claims with file/pos
        # causes the next BinLogStreamReader to skip events that were committed
        # while the (non-blocking) window was open. GTID auto-position is used
        # only when the token is explicitly GTID-based with no file/pos.
        token = self.resume_token if isinstance(self.resume_token, dict) else {}
        has_file_pos = bool(token.get("file") and token.get("pos") is not None)
        if has_file_pos:
            kwargs["log_file"] = token["file"]
            kwargs["log_pos"] = token["pos"]
        elif token.get("gtid") or token.get("gtid_set"):
            kwargs["auto_position"] = token.get("gtid") or token.get("gtid_set")
        return kwargs

    def snapshot(self) -> Iterator[ChangeBatch]:
        # Debezium-class *minimal* locking: the global read lock is held only long
        # enough to open a REPEATABLE READ consistent-snapshot transaction and read
        # the binlog coordinates, then released. The dump itself runs inside that
        # transaction's read view, so it is still gap-free while the server keeps
        # accepting writes. Holding FLUSH TABLES WITH READ LOCK for the whole dump
        # instead freezes every write on the instance for the duration — including
        # this pipeline's own destination when it lives on the same server, which
        # self-deadlocks into 'Lock wait timeout exceeded'.
        # Poll() resumes after the captured position, so concurrent writes are
        # delivered at-least-once; duplicates are acceptable, gaps are not.
        self._acquire_cdc_lease()
        self._ensure_decode_schema(resume_offset=self.resume_token)
        self.heartbeat()

        lock_conn = None
        locked = False
        global_lock = False
        snapshot_txn = False
        start_pos: dict[str, Any] = {
            "table": self.table,
            "tables": list(self.tables),
        }
        try:
            lock_conn = get_connection(
                host=self.cfg.get("host") or "localhost",
                port=self.cfg.get("port") or 3306,
                database=self.database,
                username=self.cfg.get("username") or "",
                password=self.cfg.get("password") or "",
                connection_string=self.cfg.get("connection_string") or "",
                ssl=bool(self.cfg.get("ssl")),
            )
            # Use a global read lock when we can (Debezium-style snapshot); it
            # freezes the binlog so the read view has no backlog to catch up after
            # the lock is released.  Falls back to per-table READ locks.
            lock_conn.autocommit(True)

            try:
                try:
                    with lock_conn.cursor() as cur:
                        cur.execute("FLUSH TABLES WITH READ LOCK")
                    locked = True
                    global_lock = True
                except Exception as exc:
                    _logger.warning(
                        "FLUSH TABLES WITH READ LOCK unavailable (%s); falling back to per-table LOCK TABLES", exc
                    )
                if not locked:
                    table_refs = [
                        quote_table_ref(t, dialect="mysql") for t in self.tables
                    ]
                    lock_clause = ", ".join(f"{ref} READ" for ref in table_refs)
                    try:
                        with lock_conn.cursor() as cur:
                            cur.execute(f"LOCK TABLES {lock_clause}")
                        locked = True
                    except Exception as exc:
                        _logger.warning(
                            "Could not LOCK TABLES for consistent CDC snapshot: %s", exc
                        )

                if locked:
                    with lock_conn.cursor() as cur:
                        # Coordinates are read before the read view is pinned,
                        # while the lock still holds. `START TRANSACTION` itself
                        # releases per-table LOCK TABLES locks, so capturing the
                        # position after it leaves a window in which a commit is
                        # behind the replay position and ahead of the read view —
                        # neither dumped nor streamed. Read first and the same
                        # commit is replayed, and at worst dumped twice, which
                        # the at-least-once upsert absorbs.
                        # GTID travels with the position (Debezium-class handoff):
                        # file/pos alone is weaker when binlogs rotate or poll
                        # prefers auto_position.
                        gtid = self._current_gtid_executed(cur)
                        for sql in ("SHOW MASTER STATUS", "SHOW BINARY LOG STATUS"):
                            try:
                                cur.execute(sql)
                                row = cur.fetchone()
                                if row:
                                    start_pos = {
                                        "file": row[0],
                                        "pos": int(row[1]),
                                        "table": self.table,
                                        "tables": list(self.tables),
                                    }
                                    if gtid:
                                        start_pos["gtid"] = gtid
                                    break
                            except Exception as exc:
                                _logger.debug("CDC binlog status query failed: %s", exc)
                        if gtid and not start_pos.get("gtid"):
                            start_pos["gtid"] = gtid
                    with lock_conn.cursor() as cur:
                        # Freeze the read view while the lock still holds, so the
                        # dump is consistent with the coordinates captured above
                        # even after the lock is released.
                        cur.execute(
                            "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ"
                        )
                        cur.execute("START TRANSACTION WITH CONSISTENT SNAPSHOT")
                        snapshot_txn = True
                    if not global_lock:
                        # MySQL releases LOCK TABLES locks when a transaction
                        # begins, so the per-table fallback holds nothing from
                        # here on. Say so, or the release below issues an
                        # UNLOCK TABLES that would commit this read view away.
                        locked = False
            finally:
                # The lock exists only to make the coordinates agree with the read
                # view. Nothing after this point needs it, so it is released here on
                # every path — including the ones where pinning the read view or
                # reading the coordinates raised. A lock that outlives this block is
                # held for the whole dump, which freezes every write on the instance
                # and is exactly how a mysql -> mysql route whose destination shares
                # the server times out against itself (1205).
                if locked and lock_conn is not None:
                    try:
                        with lock_conn.cursor() as cur:
                            cur.execute("UNLOCK TABLES")
                    except Exception as exc:
                        _logger.warning("UNLOCK TABLES failed: %s", exc)
                    locked = False
                    global_lock = False
        except Exception as exc:
            _logger.warning(
                "Could not acquire MySQL lock connection for CDC snapshot: %s", exc
            )
            locked = False
            if lock_conn is not None:
                # Dropping the reference is not a release: the server holds a
                # session's locks until the socket closes, and whether that
                # happens now is a garbage-collection detail. Close it here.
                try:
                    lock_conn.close()
                except Exception as close_exc:
                    _logger.debug("Error closing MySQL lock connection: %s", close_exc)
            snapshot_txn = False
            lock_conn = None

        coords_from_lock = bool(start_pos.get("file"))

        from services.cdc_snapshot_resume import streaming_handoff_fields

        resume_handoff = {}
        if (
            isinstance(self.resume_token, dict)
            and self.resume_token.get("phase") == "snapshot"
        ):
            resume_handoff = streaming_handoff_fields(self.resume_token)
        if resume_handoff.get("file"):
            # Mid-dump resume must keep the original binlog tip. Recapturing
            # SHOW MASTER STATUS here would skip writes between the first lock
            # and this restart (silent CDC loss).
            start_pos = {
                **start_pos,
                **resume_handoff,
                "table": self.table,
                "tables": list(self.tables),
            }
        elif not start_pos.get("file"):
            # Fallback when binlog position cannot be captured while locked.
            start_pos = self._current_binlog_position() or start_pos

        if snapshot_txn and not coords_from_lock and not resume_handoff.get("file"):
            # A pinned read view whose coordinates had to be recaptured after the
            # fact cannot be dumped: that position is *later* than the read view,
            # so a change in between would be neither dumped nor replayed — a
            # silent CDC gap. Give the read view up and dump live rows instead,
            # which the replay from that later position does cover.
            _logger.warning(
                "MySQL CDC snapshot pinned a read view but captured no binlog "
                "coordinates with it; dumping unpinned so the replay position "
                "cannot sit ahead of the dump"
            )
            if lock_conn is not None:
                try:
                    lock_conn.rollback()
                except Exception as exc:
                    _logger.debug("snapshot transaction rollback failed: %s", exc)
                try:
                    lock_conn.close()
                except Exception as exc:
                    _logger.debug("Error closing MySQL lock connection: %s", exc)
            snapshot_txn = False
            lock_conn = None

        # Resume mid-snapshot from last_pk (Debezium-class) or legacy offset.
        offset = 0
        resume_table = self.table
        resume_last_pk = ""
        if (
            isinstance(self.resume_token, dict)
            and self.resume_token.get("phase") == "snapshot"
        ):
            offset = int(self.resume_token.get("offset") or 0)
            resume_table = self.resume_token.get("table") or self.table
            resume_last_pk = str(self.resume_token.get("last_pk") or "")

        if resume_table in self.tables:
            tables_to_snapshot = self.tables[self.tables.index(resume_table) :]
        else:
            tables_to_snapshot = list(self.tables)

        try:
            for table in tables_to_snapshot:
                table_offset = offset if table == resume_table else 0
                table_last_pk = resume_last_pk if table == resume_table else ""
                yield from self._snapshot_table_pages(
                    table,
                    start_pos=start_pos,
                    table_offset=table_offset,
                    table_last_pk=table_last_pk,
                    lock_conn=lock_conn if (locked or snapshot_txn) else None,
                )
            handoff = {
                **start_pos,
                "phase": "streaming",
                "offset": 0,
                "table": self.table,
            }
            handoff.pop("last_pk", None)
            yield ChangeBatch(resume_token=handoff)
            # Adopt the captured consistent point as the live resume. Poll after
            # a when_needed gap recovery must stream from this tip, not the
            # purged file:pos the adapter was constructed with.
            self.resume_token = dict(handoff)
        finally:
            if lock_conn:
                if locked:
                    try:
                        with lock_conn.cursor() as cur:
                            cur.execute("UNLOCK TABLES")
                    except Exception as exc:
                        _logger.warning("UNLOCK TABLES failed: %s", exc)
                if snapshot_txn:
                    try:
                        lock_conn.rollback()
                    except Exception as exc:
                        _logger.debug("snapshot transaction rollback failed: %s", exc)
                try:
                    lock_conn.close()
                except Exception as exc:
                    _logger.debug("Error closing MySQL lock connection: %s", exc)

    def _snapshot_table_pages(
        self,
        table: str,
        *,
        start_pos: dict[str, Any],
        table_offset: int,
        table_last_pk: str,
        lock_conn: Any | None,
    ) -> Iterator[ChangeBatch]:
        """Page one table: held scan, PK-seek resume, or legacy OFFSET."""
        from connectors.sql_snapshot_scan import close_table_scan
        from services.cdc_snapshot_resume import (
            classify_snapshot_resume,
            last_pk_from_ordered_records,
        )
        from services.cdc_snapshot_window import _pk_columns

        pk_cols = _pk_columns(self.primary_keys.get(table, self.primary_key))
        mode = classify_snapshot_resume(last_pk=table_last_pk, offset=table_offset)
        scan_state: dict = {}
        try:
            while True:
                if mode == "keyset":
                    records = self._mysql_keyset_page(
                        table, pk_cols, table_last_pk, lock_conn
                    )
                    if not records:
                        break
                else:
                    _read_kw = dict(
                        host=self.cfg.get("host") or "localhost",
                        port=self.cfg.get("port") or 3306,
                        database=self.database,
                        username=self.cfg.get("username") or "",
                        password=self.cfg.get("password") or "",
                        schema="",
                        connection_string=self.cfg.get("connection_string") or "",
                        ssl=bool(self.cfg.get("ssl")),
                        table=table,
                        columns=self.columns,
                        offset=table_offset,
                        limit=self.batch_size,
                        conn=lock_conn,
                    )
                    if mode == "scan":
                        batch = read_table_scan_batch(
                            **_read_kw, scan_state=scan_state, order_columns=pk_cols
                        )
                    else:
                        batch = read_table_batch(**_read_kw)
                    if not batch.rows:
                        break
                    # ``mysql_reader`` rows are wire strings (NULL already spelled
                    # as the sentinel); mark them so apply does not encode twice.
                    records = [
                        {h: WireCell(c) for h, c in zip(batch.headers, row)}
                        for row in batch.rows
                    ]
                table_offset += len(records)
                if mode != "offset":
                    table_last_pk = last_pk_from_ordered_records(records, pk_cols)
                token = {
                    **start_pos,
                    "phase": "snapshot",
                    "offset": table_offset,
                    "table": table,
                }
                if table_last_pk:
                    token["last_pk"] = table_last_pk
                yield ChangeBatch(inserts=records, resume_token=token)
                if len(records) < self.batch_size:
                    break
        finally:
            close_table_scan(scan_state)

    def _mysql_keyset_page(
        self,
        table: str,
        pk_cols: list[str],
        last_pk: str,
        conn: Any | None,
    ) -> list[dict[str, Any]]:
        """PK-seek one snapshot page on the locked session when we hold it."""
        from connectors.sql_identifiers import quote_column_list, quote_table_ref
        from services.cdc_snapshot_resume import quoted_pk_columns, snapshot_keyset_sql

        table_ref = quote_table_ref(table, dialect="mysql")
        quoted = quoted_pk_columns(pk_cols, "`")
        sql, params = snapshot_keyset_sql(
            table_ref=table_ref,
            quoted_pk_columns=quoted,
            last_pk=last_pk,
            limit=self.batch_size,
            dialect="mysql",
            select_list=quote_column_list(self.columns, quote_char="`"),
        )
        close = conn is None
        if conn is None:
            conn = get_connection(
                host=self.cfg.get("host") or "localhost",
                port=self.cfg.get("port") or 3306,
                database=self.database,
                username=self.cfg.get("username") or "",
                password=self.cfg.get("password") or "",
                connection_string=self.cfg.get("connection_string") or "",
                ssl=bool(self.cfg.get("ssl")),
            )
        try:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                rows = cur.fetchall() or []
                headers = [d[0] for d in (cur.description or [])]
            instants = self._instant_columns(table)
            return [
                {
                    h: mysql_timestamp_instant_wire(v) if h in instants else v
                    for h, v in zip(headers, row)
                }
                for row in rows
            ]
        finally:
            if close:
                try:
                    conn.close()
                except Exception as exc:
                    _logger.debug("Error closing MySQL keyset connection: %s", exc)

    def _binlog_file_pos_on(self, cur) -> str | None:
        """Return ``file:pos`` from the open cursor for snapshot row stamps.

        Must stay in the same LSN family as streaming events (which stamp from
        ``stream.log_file`` / ``stream.log_pos``). GTID is captured separately
        for the peek filter and must not become the row stamp.
        """
        from connectors.writer_common import _format_file_pos_lsn

        for sql in ("SHOW MASTER STATUS", "SHOW BINARY LOG STATUS"):
            try:
                cur.execute(sql)
                row = cur.fetchone()
                if row and row[0] is not None and row[1] is not None:
                    return _format_file_pos_lsn(str(row[0]), row[1])
            except Exception as exc:
                _logger.debug("CDC binlog status query failed: %s", exc)
        return None

    def _current_gtid_executed(self, cur) -> str | None:
        try:
            cur.execute("SELECT @@GLOBAL.gtid_executed")
            row = cur.fetchone()
            if row and row[0]:
                return str(row[0])
        except Exception as exc:
            _logger.warning("Exception suppressed: %s", exc, exc_info=exc)
        try:
            cur.execute("SHOW GLOBAL VARIABLES LIKE 'gtid_executed'")
            row = cur.fetchone()
            if row and len(row) > 1 and row[1]:
                return str(row[1])
        except Exception as exc:
            _logger.warning("Exception suppressed: %s", exc, exc_info=exc)
        return None

    def _current_binlog_position(self) -> dict[str, Any] | None:
        try:
            conn = self._conn()
            try:
                with conn.cursor() as cur:
                    gtid = self._current_gtid_executed(cur)
                    for sql in ("SHOW MASTER STATUS", "SHOW BINARY LOG STATUS"):
                        try:
                            cur.execute(sql)
                            row = cur.fetchone()
                            if row:
                                pos = {
                                    "file": row[0],
                                    "pos": int(row[1]),
                                    "table": self.table,
                                }
                                if gtid:
                                    pos["gtid"] = gtid
                                return pos
                        except (ValueError, IndexError) as exc:
                            _logger.warning("Could not parse MySQL binlog position row: %s", exc)
                            continue
                    if gtid:
                        return {"gtid": gtid, "file": None, "pos": None, "table": self.table}
            finally:
                conn.close()
        except Exception:
            return None
        return None

    def replication_lag_bytes(self) -> int | None:
        """Best-effort binlog byte lag vs current master position."""
        try:
            current = self._current_binlog_position()
            if not current or not self.resume_token:
                return None
            if current.get("file") != self.resume_token.get("file"):
                return None
            cur_pos = int(current.get("pos") or 0)
            resume_pos = int(self.resume_token.get("pos") or 0)
            return max(0, cur_pos - resume_pos)
        except Exception:
            return None

    def replication_lag_seconds(self) -> float | None:
        """Proven CDC lag seconds — never heartbeat age (Debezium-class honesty)."""
        from services.cdc_lag_honesty import observe_cdc_lag

        obs = observe_cdc_lag(
            last_event_commit_at=self._last_event_commit_at,
            last_heartbeat_at=self._last_heartbeat_at,
            replication_lag_bytes=self.replication_lag_bytes(),
        )
        self._lag_observation = obs
        return obs.get("cdc_lag_seconds")

    def heartbeat(self) -> None:
        self._last_heartbeat_at = datetime.now(timezone.utc)

    def _binlog_catalog_status(self, *, max_age_sec: float = 2.0) -> dict[str, Any]:
        """Live binlog catalog proof for Theater / Freshness (PG slot parity).

        Returns ``slot_exists`` (log_bin), ``active`` (lease), ``restart_lsn``
        (oldest retained file:pos), ``confirmed_flush_lsn`` (resume file:pos),
        ``wal_status`` ∈ {reserved, unreserved, lost}, expire vars, gtid_purged.
        """
        import time as _time

        now = _time.monotonic()
        if (
            self._binlog_catalog_cache is not None
            and (now - float(self._binlog_catalog_cache_at or 0.0)) < max(0.25, float(max_age_sec))
        ):
            return dict(self._binlog_catalog_cache)

        out: dict[str, Any] = {
            "plugin": "mysql-binlog",
            "slot_exists": False,
            "active": bool(getattr(self._lease, "acquired", False)),
            "restart_lsn": None,
            "confirmed_flush_lsn": None,
            "wal_status": None,
            "binary_logs": [],
            "oldest_file": None,
            "current_file": None,
            "current_pos": None,
            "gtid_purged": "",
            "gtid_executed": "",
            "binlog_expire_logs_seconds": None,
            "expire_logs_days": None,
            "server_id": self._mysql_server_id(),
            "log_bin": False,
            "binlog_format": None,
            "binlog_row_image": None,
        }
        token = self.resume_token if isinstance(self.resume_token, dict) else {}
        resume_file = str(token.get("file") or "").strip()
        resume_pos = token.get("pos")
        resume_gtid = str(token.get("gtid") or "").strip()
        if resume_file:
            out["confirmed_flush_lsn"] = (
                f"{resume_file}:{resume_pos}" if resume_pos is not None else resume_file
            )
        elif resume_gtid:
            out["confirmed_flush_lsn"] = resume_gtid[:120]

        try:
            conn = self._conn()
            try:
                with conn.cursor() as cur:
                    def _var(name: str) -> str | None:
                        try:
                            cur.execute(f"SHOW VARIABLES LIKE '{name}'")
                            row = cur.fetchone()
                            if row and len(row) > 1 and row[1] is not None:
                                return str(row[1])
                        except Exception:
                            return None
                        return None

                    log_bin = (_var("log_bin") or "").lower()
                    out["log_bin"] = log_bin in {"on", "1", "true"}
                    out["slot_exists"] = bool(out["log_bin"])
                    out["binlog_format"] = _var("binlog_format")
                    out["binlog_row_image"] = _var("binlog_row_image")
                    expire_sec = _var("binlog_expire_logs_seconds")
                    if expire_sec is not None:
                        try:
                            out["binlog_expire_logs_seconds"] = int(expire_sec)
                        except (TypeError, ValueError):
                            out["binlog_expire_logs_seconds"] = expire_sec
                    expire_days = _var("expire_logs_days")
                    if expire_days is not None:
                        try:
                            out["expire_logs_days"] = int(float(expire_days))
                        except (TypeError, ValueError):
                            out["expire_logs_days"] = expire_days

                    logs: list[str] = []
                    try:
                        cur.execute("SHOW BINARY LOGS")
                        for row in cur.fetchall() or []:
                            if row and row[0]:
                                logs.append(str(row[0]))
                    except Exception as exc:
                        out["probe_error"] = f"SHOW BINARY LOGS: {exc}"[:200]
                    out["binary_logs"] = logs
                    if logs:
                        out["oldest_file"] = logs[0]
                        out["restart_lsn"] = f"{logs[0]}:4"

                    for sql in ("SHOW MASTER STATUS", "SHOW BINARY LOG STATUS"):
                        try:
                            cur.execute(sql)
                            row = cur.fetchone()
                            if row:
                                out["current_file"] = str(row[0]) if row[0] else None
                                try:
                                    out["current_pos"] = int(row[1])
                                except (TypeError, ValueError, IndexError):
                                    out["current_pos"] = row[1] if len(row) > 1 else None
                                break
                        except Exception:
                            continue

                    try:
                        cur.execute("SELECT @@GLOBAL.gtid_purged")
                        row = cur.fetchone()
                        if row and row[0]:
                            out["gtid_purged"] = str(row[0])
                    except Exception:
                        pass
                    try:
                        cur.execute("SELECT @@GLOBAL.gtid_executed")
                        row = cur.fetchone()
                        if row and row[0]:
                            out["gtid_executed"] = str(row[0])
                    except Exception:
                        pass

                    gtid_in_purged: bool | None = None
                    if resume_gtid and out.get("gtid_purged"):
                        try:
                            cur.execute(
                                "SELECT GTID_SUBSET(%s, @@GLOBAL.gtid_purged)",
                                (resume_gtid,),
                            )
                            row = cur.fetchone()
                            if row is not None and row[0] is not None:
                                gtid_in_purged = bool(int(row[0]))
                        except Exception:
                            gtid_in_purged = None
                    out["gtid_in_purged"] = gtid_in_purged

                from services.cdc_retention_probe import classify_binlog_retention

                retention = classify_binlog_retention(
                    resume_file,
                    resume_pos,
                    logs,
                    resume_gtid=resume_gtid,
                    gtid_purged=str(out.get("gtid_purged") or ""),
                    gtid_in_purged=gtid_in_purged,
                    cursor_key=self.cursor_key,
                )
                out["retention_status"] = retention.status
                if retention.status == "gap":
                    out["wal_status"] = "lost"
                elif retention.status == "at_risk":
                    out["wal_status"] = "unreserved"
                elif retention.status == "ok":
                    out["wal_status"] = "reserved"
                elif out["slot_exists"]:
                    out["wal_status"] = "reserved"
            finally:
                try:
                    conn.close()
                except Exception:
                    pass
        except Exception as exc:
            _logger.debug("binlog catalog probe failed: %s", exc)
            out["probe_error"] = str(exc)[:200]

        out["active"] = bool(getattr(self._lease, "acquired", False))
        self._binlog_catalog_cache = dict(out)
        self._binlog_catalog_cache_at = now
        return out

    def cdc_metadata(self) -> dict[str, Any]:
        """Operator-visible MySQL CDC status for Job Theater / Validate."""
        lag_sec = self.replication_lag_seconds()
        obs = dict(self._lag_observation or {})
        catalog = self._binlog_catalog_status()
        lease_fields: dict[str, Any] = {}
        try:
            lease_fields = dict(self._lease.theater_fields() or {})
        except Exception:
            lease_fields = {}
        phase = "snapshot"
        if isinstance(self.resume_token, dict) and self.resume_token.get("phase") == "snapshot":
            phase = "snapshot"
        elif self.resume_token:
            phase = "streaming"
        return {
            "plugin": "mysql-binlog",
            "slot_name": f"server_id:{catalog.get('server_id') or self._mysql_server_id()}",
            "phase": phase,
            "replication_lag_bytes": obs.get(
                "replication_lag_bytes", self.replication_lag_bytes()
            ),
            "replication_lag_seconds": lag_sec,
            "cdc_lag_basis": obs.get("cdc_lag_basis"),
            "cdc_heartbeat_age_sec": obs.get("cdc_heartbeat_age_sec"),
            "freshness_severity": obs.get("freshness_severity"),
            "active": catalog.get("active"),
            "slot_exists": catalog.get("slot_exists"),
            "restart_lsn": catalog.get("restart_lsn"),
            "confirmed_flush_lsn": catalog.get("confirmed_flush_lsn"),
            "wal_status": catalog.get("wal_status"),
            "binlog_expire_logs_seconds": catalog.get("binlog_expire_logs_seconds"),
            "gtid_purged": catalog.get("gtid_purged"),
            "retention_status": catalog.get("retention_status"),
            "delivery": "at-least-once",
            **lease_fields,
        }

    def _assert_resume_within_retention(self) -> None:
        """Fail-closed when resume file/GTID is before retained binary logs."""
        if isinstance(self.resume_token, dict) and self.resume_token.get("phase") == "snapshot":
            return
        token = self.resume_token if isinstance(self.resume_token, dict) else {}
        resume_file = str(token.get("file") or "").strip()
        resume_gtid = str(token.get("gtid") or "").strip()
        if not resume_file and not resume_gtid:
            return
        catalog = self._binlog_catalog_status(max_age_sec=0)
        if catalog.get("retention_status") != "gap" and catalog.get("wal_status") != "lost":
            return
        raise CdcBinlogGapError(
            (
                f"MySQL CDC resume is before retained binary logs "
                f"(resume={catalog.get('confirmed_flush_lsn') or resume_file or resume_gtid}, "
                f"oldest={catalog.get('oldest_file') or catalog.get('gtid_purged') or '?'}). "
                "Reset watermark and re-snapshot — continuous CDC across the gap is not claimed."
            ),
            resume_file=resume_file,
            resume_pos=token.get("pos") if resume_file else "",
            oldest_file=str(catalog.get("oldest_file") or ""),
            resume_gtid=resume_gtid,
            gtid_purged=str(catalog.get("gtid_purged") or ""),
            cursor_key=self.cursor_key,
        )

    def _poll_signal_table(self) -> None:
        """Debezium-compatible signal table → incremental snapshot enqueue."""
        import time as _time

        now = _time.monotonic()
        if (
            self._signal_table_ready
            and (now - self._last_signal_poll_at) < max(1.0, self._signal_poll_interval_sec)
        ):
            return
        from services.cdc_signal_table import ensure_signal_table, poll_signal_table

        conn = None
        try:
            conn = self._conn()
            if not self._signal_table_ready:
                ensure_signal_table(conn, table=self.signal_table, dialect="mysql")
                self._signal_table_ready = True
            _, self._processed_signal_ids = poll_signal_table(
                conn,
                source_key=self.source_key,
                table=self.signal_table,
                default_table=self.table,
                primary_key=self.primary_key,
                processed_ids=self._processed_signal_ids,
                dialect="mysql",
            )
            self._last_signal_poll_at = now
        except Exception as exc:
            _logger.debug("MySQL CDC signal table poll skipped: %s", exc)
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception as exc:
                    _logger.warning("Exception suppressed: %s", exc, exc_info=exc)

    def _fetch_live_schema(self) -> dict[str, Any]:
        columns: dict[str, str] = {}
        nullable: dict[str, bool] = {}
        primary_key: list[str] = []
        try:
            conn = self._conn()
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, COLUMN_KEY "
                        "FROM information_schema.columns "
                        "WHERE table_schema = %s AND table_name = %s "
                        "ORDER BY ORDINAL_POSITION",
                        (self.database, self.table),
                    )
                    for name, col_type, is_nullable, column_key in cur.fetchall():
                        col = str(name)
                        columns[col] = str(col_type or "text")
                        nullable[col] = str(is_nullable or "").upper() == "YES"
                        if str(column_key or "").upper() == "PRI":
                            primary_key.append(col)
            finally:
                conn.close()
        except Exception:
            _logger.debug("MySQL live schema fetch failed", exc_info=True)
        return {"columns": columns, "nullable": nullable, "primary_key": primary_key}

    def _schema_fingerprint(self, snapshot: dict[str, Any]) -> str:
        cols = snapshot.get("columns") or {}
        nulls = snapshot.get("nullable") or {}
        pk = snapshot.get("primary_key") or []
        parts = [f"{k}:{cols[k]}:{int(bool(nulls.get(k, True)))}" for k in sorted(cols)]
        parts.append("pk=" + ",".join(pk))
        return "|".join(parts)

    def _ensure_decode_schema(self, *, resume_offset: Any = None) -> dict[str, Any]:
        if self._schema_ready and self.decode_schema:
            return self.decode_schema
        rebuilt = rebuild_schema(self.source_key, self.table, resume_offset)
        if rebuilt:
            self.decode_schema = rebuilt
            # Keep positional remap aligned with rebuilt history.
            cols = list((rebuilt.get("columns") or {}).keys())
            if cols:
                self._column_names_cache[self.table] = cols
        else:
            live = self._fetch_live_schema()
            if live.get("columns"):
                record_ddl(
                    self.source_key,
                    self.table,
                    ddl="SNAPSHOT",
                    offset=resume_offset or self.resume_token,
                    schema_snapshot=live,
                )
                self.decode_schema = live
                self._column_names_cache[self.table] = list(live["columns"].keys())
        self.last_ddl_at = last_ddl_at(self.source_key, self.table)
        self._schema_ready = True
        return self.decode_schema

    def _record_schema_change(self, *, ddl: str, offset: Any = None) -> None:
        live = self._fetch_live_schema()
        if not live.get("columns"):
            return
        if self.decode_schema and self._schema_fingerprint(live) == self._schema_fingerprint(self.decode_schema):
            return
        entry = record_ddl(
            self.source_key,
            self.table,
            ddl=ddl or "ALTER TABLE (detected)",
            offset=offset or self.resume_token,
            schema_snapshot=live,
        )
        self.decode_schema = live
        # Only invalidate the table whose schema we just refreshed. Wiping the
        # whole cache would force every sibling table back through an ordinal
        # lookup against tables[0]'s columns.
        self._column_names_cache[self.table] = list(live["columns"].keys())
        self._instant_columns_cache.pop(self.table, None)
        self.last_ddl_at = str(entry.get("recorded_at") or "") or self.last_ddl_at
        try:
            from services.cdc_mapping_review import flag_mapping_review

            flag_mapping_review(
                source_key=self.source_key,
                table=self.table,
                reason="cdc_schema_drift",
                schema_version=int(entry.get("version") or 0) or None,
                ddl=str(entry.get("ddl") or ""),
                column_names=list(live["columns"].keys()),
            )
        except Exception:
            _logger.exception("Failed to flag CDC mapping review after MySQL schema drift")
        _logger.info(
            "Recorded MySQL CDC schema change for %s.%s v%s",
            self.database,
            self.table,
            entry.get("version"),
        )

    def _ddl_targets_table(self, query: str) -> bool:
        if not query or not _DDL_RE.search(query):
            return False
        for table in self.tables:
            pattern = re.compile(
                rf"(?:`?{re.escape(self.database)}`?\.)?`?{re.escape(table)}`?\b",
                re.IGNORECASE,
            )
            if pattern.search(query):
                return True
        return False

    def _ordered_columns(self, table: str | None = None) -> list[str]:
        """Ordered column names from information_schema for one captured table.

        MySQL 8.0+/9.x only embed column names in the binlog when
        ``binlog_row_metadata=FULL``; with the default MINIMAL the reader yields
        positional ``UNKNOWN_COL0..N`` keys. Resolving names by ordinal here keeps
        CDC correct regardless of the server's metadata setting — but the lookup
        **must** be per-table. A shared cache keyed on ``tables[0]`` remapped
        every sibling table's positional keys into the wrong columns.
        """
        tbl = table or self.table
        cached = self._column_names_cache.get(tbl)
        if cached is not None:
            return cached
        cols: list[str] = []
        try:
            conn = self._conn()
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT COLUMN_NAME FROM information_schema.columns "
                        "WHERE table_schema = %s AND table_name = %s "
                        "ORDER BY ORDINAL_POSITION",
                        (self.database, tbl),
                    )
                    cols = [str(r[0]) for r in cur.fetchall()]
            finally:
                conn.close()
        except Exception:
            cols = []
        self._column_names_cache[tbl] = cols
        return cols

    def _instant_columns(self, table: str | None = None) -> frozenset[str]:
        """``TIMESTAMP`` columns of one captured table (UTC instants on the wire).

        A binlog row carries no column types, and a ``DATETIME`` and a
        ``TIMESTAMP`` both decode to a naive ``datetime``. Without the catalog
        type a ``TIMESTAMP`` reached the writer as zoneless wall-clock and a
        ``TIMESTAMPTZ`` destination refused it (D177).
        """
        tbl = table or self.table
        cached = self._instant_columns_cache.get(tbl)
        if cached is not None:
            return cached
        found: frozenset[str] = frozenset()
        try:
            conn = self._conn()
            try:
                with conn.cursor() as cur:
                    found = _instant_set_from_types(_mysql_column_types(cur, tbl))
            finally:
                conn.close()
        except Exception:
            _logger.debug("MySQL TIMESTAMP column lookup failed for %s", tbl, exc_info=True)
        self._instant_columns_cache[tbl] = found
        return found

    def _remap_positional(
        self, row: dict[str, Any], *, table: str | None = None
    ) -> dict[str, Any]:
        """Map positional ``UNKNOWN_COL{n}`` keys back to real column names."""
        if not any(isinstance(k, str) and k.startswith("UNKNOWN_COL") for k in row):
            return row
        names = self._ordered_columns(table)
        if not names:
            return row
        remapped: dict[str, Any] = {}
        for key, value in row.items():
            if isinstance(key, str) and key.startswith("UNKNOWN_COL"):
                try:
                    idx = int(key[len("UNKNOWN_COL"):])
                except ValueError:
                    remapped[key] = value
                    continue
                remapped[names[idx] if 0 <= idx < len(names) else key] = value
            else:
                remapped[key] = value
        return remapped

    def _row_to_record(
        self, row: dict[str, Any], *, table: str | None = None
    ) -> dict[str, str]:
        row = self._remap_positional(row, table=table)
        instants = self._instant_columns(table)
        return {k: _serialize(v, instant=k in instants) for k, v in row.items()}

    def _pk_columns_for(self, table: str | None = None) -> list[str]:
        from services.cdc_snapshot_window import _pk_columns

        pk = self.primary_keys.get(table or self.table, self.primary_key)
        return _pk_columns(pk)

    def _pk_value(self, row: dict[str, Any], *, table: str | None = None) -> str:
        from services.cdc_snapshot_window import _pk_value as composite_pk_value

        row = self._remap_positional(row, table=table)
        key = composite_pk_value(row, self._pk_columns_for(table))
        return "" if key is None else key

    def _table_allowed(self, table: str) -> bool:
        wanted = {t.lower() for t in self.tables}
        return (table or "").lower() in wanted

    def _canonical_table(self, table: str) -> str:
        by_lower = {t.lower(): t for t in self.tables}
        return by_lower.get((table or "").lower(), table or self.table)

    def _fetch_incremental_chunk(self, sig: Any) -> tuple[list[dict[str, Any]], str | None, bool]:
        """PK-ordered chunk reader for Debezium-style incremental snapshots.

        Stamps MySQL ``gtid_executed`` low/high watermarks on the signal
        (DBZ-3577 read-only window). Composite primary keys use lexicographic
        ``(c1, c2, …)`` ordering — never invent a single-column ORDER BY.
        """
        from services.cdc_snapshot_filter import signal_filter_sql
        from services.cdc_snapshot_resume import snapshot_keyset_sql
        from connectors.sql_identifiers import (
            quote_sql_identifier,
            require_safe_identifier,
        )
        from services.cdc_incremental_snapshot import (
            snapshot_records_from_rows,
            update_signal,
        )
        from services.cdc_snapshot_window import (
            _pk_columns,
            _pk_value,
        )

        pk_cols = _pk_columns(sig.primary_key or self.primary_key)
        pk_quoted = [
            quote_sql_identifier(require_safe_identifier(c, preserve_case=True))
            for c in pk_cols
        ]
        # Read the table the signal names. In shared multi-table mode `self.table`
        # is pinned to tables[0], so trusting it here backfilled the wrong table.
        sig_table = (getattr(sig, "table", "") or "").strip() or self.table
        table = quote_sql_identifier(require_safe_identifier(sig_table, preserve_case=True))
        db = quote_sql_identifier(require_safe_identifier(self.database, preserve_case=True)) if self.database else ""
        qualified = f"{db}.{table}" if db else table
        limit = int(sig.chunk_size or self.batch_size)
        last_pk = sig.last_pk or ""
        conn = self._conn()
        gtid_low = ""
        gtid_high = ""
        binlog_low = ""
        binlog_high = ""
        try:
            with conn.cursor() as cur:
                # Capture both watermarks. GTID brackets the peek filter
                # (DBZ-3577); binlog file:pos stamps `_df_lsn` so streaming
                # events stay in the same LSN family and can update the row.
                gtid_low = self._current_gtid_executed(cur) or ""
                binlog_low = self._binlog_file_pos_on(cur) or ""
                # Optional operator filter (Debezium additional-conditions);
                # binds only, compiled from the structured spec on the signal.
                filter_sql, filter_params = signal_filter_sql(sig, dialect="mysql")
                sql, params = snapshot_keyset_sql(
                    table_ref=qualified,
                    quoted_pk_columns=pk_quoted,
                    last_pk=last_pk,
                    limit=limit,
                    dialect="mysql",
                    filter_sql=filter_sql,
                    filter_params=filter_params,
                )
                cur.execute(sql, params)
                cols = [d[0] for d in (cur.description or [])]
                rows = cur.fetchall() or []
                gtid_high = self._current_gtid_executed(cur) or ""
                binlog_high = self._binlog_file_pos_on(cur) or ""
            conn.commit()
        finally:
            conn.close()
        records = snapshot_records_from_rows(cols, rows)
        if records:
            new_last = _pk_value(records[-1], pk_cols)
        else:
            new_last = last_pk
        done = len(records) < limit
        # Mutate claimed signal so runner resume_token can surface watermarks.
        # Only persist non-empty captures. update_signal writes every provided
        # field, so an empty string from a transient SHOW MASTER STATUS failure
        # would wipe a previously good binlog watermark and fall the row stamp
        # back to GTID — freezing every later streaming update to that PK.
        persist: dict[str, str] = {}
        try:
            if gtid_low:
                sig.gtid_low = gtid_low
                persist["gtid_low"] = gtid_low
            if gtid_high:
                sig.gtid_high = gtid_high
                persist["gtid_high"] = gtid_high
            if binlog_low:
                sig.lsn_low = binlog_low
                persist["lsn_low"] = binlog_low
            if binlog_high:
                sig.lsn_high = binlog_high
                persist["lsn_high"] = binlog_high
        except Exception:
            pass
        if persist:
            update_signal(sig.id, **persist)
        return records, str(new_last) if new_last is not None else last_pk, done

    def _peek_stream_events_during_chunk(self, sig: Any) -> list[dict[str, Any]]:
        """Non-acking binlog peek for DDD-3 stream-wins during incremental snapshot.

        When GTID low/high watermarks are present (DBZ-3577), drop row events
        whose GTID is still contained in the low watermark (older than chunk
        SELECT start) — never invent stream-wins from stale binlog.
        """
        events: list[dict[str, Any]] = []
        try:
            from pymysqlreplication import BinLogStreamReader
            from pymysqlreplication.event import GtidEvent, RotateEvent
            from pymysqlreplication.row_event import (
                DeleteRowsEvent,
                TableMapEvent,
                UpdateRowsEvent,
                WriteRowsEvent,
            )
        except ImportError:
            return []
        from connectors.writer_common import gtid_set_contains
        from services.cdc_snapshot_window import (
            CdcIdentityEncodingError,
            _pk_columns,
            _pk_row_dict,
            _retired_key_events,
            _pk_value,
        )

        # Same key the SnapshotWindow buffers under — composite aware.
        peek_pk_cols = _pk_columns(sig.primary_key or self.primary_key)
        # A peek during an incremental snapshot of table T must only decode T.
        # Remapping sibling tables through T's ordinals would invent collisions
        # against the wrong PKs and suppress legitimate snapshot rows.
        peek_table = self._canonical_table(str(getattr(sig, "table", "") or self.table))

        # TableMapEvent is mandatory: pymysqlreplication filters at the packet
        # level, so omitting it leaves table_map empty and every RowsEvent is
        # silently dropped (_processed=False). That made every peek return []
        # and let stale snapshot READs overwrite mid-window UPDATEs (DBZ-3577).
        # RotateEvent keeps the decoder alive across a binlog rotation mid-peek.
        kwargs = self._binlog_kwargs(
            blocking=False,
            only_events=[
                GtidEvent,
                RotateEvent,
                TableMapEvent,
                WriteRowsEvent,
                UpdateRowsEvent,
                DeleteRowsEvent,
            ],
        )
        # Distinct server_id so peek does not collide with the durable poll session.
        kwargs["server_id"] = int(kwargs.get("server_id") or 10_000) + 7
        # Bound peek — do not advance durable resume_token.
        peek_limit = min(int(sig.chunk_size or self.batch_size), 200)
        gtid_low = str(getattr(sig, "gtid_low", "") or "")
        current_gtid = ""
        stream = BinLogStreamReader(**kwargs)
        try:
            count = 0
            for binlog_event in stream:
                if isinstance(binlog_event, GtidEvent):
                    current_gtid = str(
                        getattr(binlog_event, "gtid", None)
                        or getattr(binlog_event, "gset", None)
                        or ""
                    )
                    continue
                if not binlog_schema_matches(
                    str(getattr(binlog_event, "schema", "") or ""),
                    str(self.database or ""),
                ):
                    continue
                event_table = getattr(binlog_event, "table", "") or ""
                if self._canonical_table(event_table) != peek_table:
                    continue
                # Stale vs chunk start: GTID already in low watermark.
                if (
                    gtid_low
                    and current_gtid
                    and gtid_set_contains(gtid_low, current_gtid)
                ):
                    continue
                if isinstance(binlog_event, WriteRowsEvent):
                    for row in getattr(binlog_event, "rows", []):
                        values = (
                            row.get("values")
                            if isinstance(row, dict) and "values" in row
                            else row
                        )
                        events.append(
                            {
                                "op": "c",
                                "row": self._row_to_record(values, table=peek_table),
                                "gtid": current_gtid,
                            }
                        )
                        count += 1
                elif isinstance(binlog_event, UpdateRowsEvent):
                    for row in getattr(binlog_event, "rows", []):
                        after = row.get("after_values") if isinstance(row, dict) else getattr(row, "after_values", {})
                        before = row.get("before_values") if isinstance(row, dict) else getattr(row, "before_values", {})
                        events.extend(_retired_key_events(
                            _pk_value(self._row_to_record(before or {}, table=peek_table), peek_pk_cols),
                            _pk_value(self._row_to_record(after, table=peek_table), peek_pk_cols),
                            peek_pk_cols,
                        ))
                        events.append(
                            {
                                "op": "u",
                                "row": self._row_to_record(after, table=peek_table),
                                "gtid": current_gtid,
                            }
                        )
                        count += 1
                elif isinstance(binlog_event, DeleteRowsEvent):
                    for row in getattr(binlog_event, "rows", []):
                        values = row.get("values") if isinstance(row, dict) else getattr(row, "values", {})
                        # The window buffers snapshot rows under the signal's
                        # composite key. A single-column pk here never collides,
                        # so a row deleted mid-chunk would still be emitted as a
                        # snapshot READ and land at the destination.
                        record = self._row_to_record(values, table=peek_table)
                        pk = _pk_value(record, peek_pk_cols)
                        if pk:
                            events.append(
                                {
                                    "op": "d",
                                    "pk": pk,
                                    "row": _pk_row_dict(peek_pk_cols, pk),
                                    "gtid": current_gtid,
                                }
                            )
                            count += 1
                if count >= peek_limit:
                    break
        except CdcIdentityEncodingError:
            raise
        except Exception:
            return events
        finally:
            try:
                stream.close()
            except Exception as exc:
                _logger.warning("Exception suppressed: %s", exc, exc_info=exc)
        return events

    def poll(self) -> Iterator[ChangeBatch]:
        # Incomplete initial sync must finish before binlog streaming.
        if isinstance(self.resume_token, dict) and self.resume_token.get("phase") == "snapshot":
            yield from self.snapshot()
            return

        self._acquire_cdc_lease()
        self._poll_signal_table()
        # Fail-closed before opening the stream — purged binlog/GTID is silent loss.
        self._assert_resume_within_retention()

        # Signal-driven incremental snapshot (DDD-3 window via shared runner).
        from services.cdc_incremental_runner import interleave_incremental_snapshot

        yield from interleave_incremental_snapshot(
            self.source_key,
            table=self.table,
            fetch_chunk=self._fetch_incremental_chunk,
            stream_events_during_chunk=self._peek_stream_events_during_chunk,
            max_chunks_per_poll=1,
            dest_resume=self.resume_token,
        )

        from pymysqlreplication import BinLogStreamReader
        from pymysqlreplication.event import QueryEvent, RotateEvent, XidEvent
        from pymysqlreplication.row_event import (
            DeleteRowsEvent,
            TableMapEvent,
            UpdateRowsEvent,
            WriteRowsEvent,
        )
        from services.cdc_multi_table import MultiTableTransactionBuffer

        self._ensure_decode_schema(resume_offset=self.resume_token)
        self.heartbeat()

        last_position: dict[str, Any] | None = None
        deadline = datetime.now(timezone.utc).timestamp() + self.max_wait_seconds
        buf = MultiTableTransactionBuffer()
        emitted = False
        captured_row_dropped = False
        event_count = 0

        def _pos_now() -> dict[str, Any]:
            pos = {
                "file": getattr(stream, "log_file", "") or (self.resume_token or {}).get("file"),
                "pos": getattr(stream, "log_pos", None),
                "tables": list(self.tables),
            }
            return {k: v for k, v in pos.items() if v is not None}

        def _token_at(pos: dict[str, Any] | None) -> dict[str, Any]:
            # Only a position this poll read. Live gtid_executed is not a cursor.
            token = resume_token_from_consumed(
                self.resume_token if isinstance(self.resume_token, dict) else None,
                pos,
                tables=list(self.tables),
            )
            return token or {"tables": list(self.tables)}

        def _emit_commit():
            nonlocal emitted
            if captured_row_dropped:
                return
            for batch in buf.commit(
                resume_token=_token_at(last_position),
                table_order=self.tables,
            ):
                # A commit that touched no captured table is not a cursor.
                # Publishing it moved the watermark past unread changes.
                if int(batch.total_changes or 0) <= 0:
                    continue
                token = published_resume_token(
                    self.resume_token if isinstance(self.resume_token, dict) else None,
                    last_position,
                    emitted=True,
                    captured_row_dropped=False,
                )
                if token is None:
                    continue
                batch.resume_token = token
                emitted = True
                self.resume_token = token
                yield batch

        # Seed the consumed point from the cursor we opened at. An empty
        # iterator must not look caught-up just because the library's
        # log_pos sits on the live head.
        prior = self.resume_token if isinstance(self.resume_token, dict) else {}
        if prior.get("file"):
            self._consumed_file = prior.get("file")
            self._consumed_pos = prior.get("pos")

        # Head first, then read. A commit after this snapshot is the next poll.
        # The live master moves under other sessions; it is not this poll's debt.
        self._poll_head_file = None
        self._poll_head_pos = None
        head = self._current_binlog_position()
        if head and head.get("file") and head.get("pos") is not None:
            try:
                self._poll_head_file = str(head["file"])
                self._poll_head_pos = int(head["pos"])
            except (TypeError, ValueError):
                self._poll_head_file = None
                self._poll_head_pos = None

        # Row changes + rotation + QueryEvent (DDL/BEGIN) + XidEvent (COMMIT).
        kwargs = self._binlog_kwargs(
            blocking=False,
            only_events=[
                RotateEvent,
                QueryEvent,
                TableMapEvent,
                XidEvent,
                WriteRowsEvent,
                UpdateRowsEvent,
                DeleteRowsEvent,
            ],
        )
        stream = BinLogStreamReader(**kwargs)
        try:
            for binlog_event in stream:
                if datetime.now(timezone.utc).timestamp() > deadline:
                    break
                if isinstance(binlog_event, RotateEvent):
                    # pymysqlreplication updates stream.log_file/log_pos internally.
                    # Do NOT use the RotateEvent payload (position is the *start*
                    # of the next file, often position 4 for the current file in
                    # heartbeat/artificial rotates) as a resume point; rely on
                    # the row/Xid events we actually consume to advance the token.
                    continue
                if isinstance(binlog_event, TableMapEvent):
                    # Table map is processed internally by pymysqlreplication; we
                    # only need it decoded so WriteRows events get schema/table info.
                    continue
                if isinstance(binlog_event, QueryEvent):
                    query = (getattr(binlog_event, "query", "") or "").strip()
                    upper = query.upper()
                    if upper.startswith("BEGIN") or upper == "BEGIN":
                        buf.begin(lsn=str(getattr(stream, "log_pos", "") or ""))
                        continue
                    if upper.startswith("ROLLBACK") or upper.startswith("ABORT"):
                        buf.rollback()
                        continue
                    if self._ddl_targets_table(query):
                        pos = _pos_now()
                        if stream.log_pos:
                            pos["pos"] = stream.log_pos
                        self._record_schema_change(ddl=query.strip()[:2000], offset=pos)
                        self._last_event_at = datetime.now(timezone.utc)
                    # DDL commits implicitly and logs no XID. Without this, a
                    # trailing DDL on any table (our own signal table) kept the
                    # poll "behind" its head forever (MX3-20).
                    if buf.open_xid is None and stream.log_pos:
                        last_position = {
                            "file": getattr(stream, "log_file", ""),
                            "pos": stream.log_pos,
                            "tables": list(self.tables),
                        }
                    continue
                if isinstance(binlog_event, XidEvent):
                    if stream.log_pos:
                        last_position = {
                            "file": getattr(stream, "log_file", ""),
                            "pos": stream.log_pos,
                            "tables": list(self.tables),
                        }
                    yield from _emit_commit()
                    continue
                if not binlog_schema_matches(
                    str(getattr(binlog_event, "schema", "") or ""),
                    str(self.database or ""),
                ):
                    continue
                event_table = getattr(binlog_event, "table", "") or ""
                if not self._table_allowed(event_table):
                    continue
                tbl = self._canonical_table(event_table)

                event_ts = getattr(binlog_event, "timestamp", None)
                if isinstance(event_ts, (int, float)) and event_ts > 0:
                    commit_at = datetime.fromtimestamp(event_ts, tz=timezone.utc)
                    self._last_event_commit_at = commit_at
                    self._last_event_at = commit_at
                else:
                    self._last_event_at = datetime.now(timezone.utc)

                if isinstance(binlog_event, WriteRowsEvent):
                    for row in getattr(binlog_event, "rows", []):
                        values = (
                            row.get("values")
                            if isinstance(row, dict) and "values" in row
                            else row
                        )
                        rec = self._row_to_record(values, table=tbl)
                        # Explicit PK is required so the net-effect coalescer
                        # cannot guess from the first non-empty column and
                        # collapse two distinct rows that share that value.
                        pk = self._pk_value(values, table=tbl)
                        buf.insert(tbl, rec, pk=pk or None, lsn=str(stream.log_pos or ""))
                        event_count += 1
                elif isinstance(binlog_event, UpdateRowsEvent):
                    for row in getattr(binlog_event, "rows", []):
                        after = (
                            row.get("after_values")
                            if isinstance(row, dict)
                            else getattr(row, "after_values", {})
                        )
                        before = (
                            row.get("before_values")
                            if isinstance(row, dict)
                            else getattr(row, "before_values", {})
                        )
                        rec = self._row_to_record(after, table=tbl)
                        pk = self._pk_value(after, table=tbl)
                        old = self._pk_value(before, table=tbl) if before else ""
                        buf.update(
                            tbl, rec, pk=pk or None, lsn=str(stream.log_pos or ""), old_pk=old or None
                        )
                        event_count += 1
                elif isinstance(binlog_event, DeleteRowsEvent):
                    for row in getattr(binlog_event, "rows", []):
                        values = (
                            row.get("values")
                            if isinstance(row, dict)
                            else getattr(row, "values", {})
                        )
                        pk = self._pk_value(values, table=tbl)
                        # A delete with no key cannot be applied by key. It is
                        # parked with its row image (C2): the apply records it
                        # in the DLQ and the audit log before the position
                        # moves, so the stream neither drops it nor stops.
                        buf.delete(
                            tbl,
                            pk,
                            lsn=str(stream.log_pos or ""),
                            row=None if pk else self._row_to_record(values, table=tbl),
                        )
                        event_count += 1

                if stream.log_pos:
                    last_position = {
                        "file": getattr(stream, "log_file", ""),
                        "pos": stream.log_pos,
                        "tables": list(self.tables),
                    }

                if event_count >= self.batch_size and buf.open_xid is None:
                    break
        finally:
            # The library's log_pos walks to the head even when this poll
            # applied nothing. A dropped captured row must stay unconsumed so
            # the drain does not report caught up. An other-table commit may
            # mark this poll's head consumed without publishing a watermark:
            # the next run re-reads from the last applied change.
            if last_position and not captured_row_dropped:
                if last_position.get("file"):
                    self._consumed_file = last_position.get("file")
                if last_position.get("pos") is not None:
                    self._consumed_pos = last_position.get("pos")
            stream.close()

        # Mid-window open txn: hold only when BEGIN was seen (explicit txn).
        # Implicit autocommit windows (row events without BEGIN) flush at end of poll.
        if buf.open_xid is not None:
            if not buf.explicit_txn:
                yield from _emit_commit()
                return
            if not emitted:
                yield ChangeBatch(
                    resume_token={
                        "txn_held": True,
                        "open_xid": buf.open_xid,
                        "token": _token_at(last_position or (self.resume_token if isinstance(self.resume_token, dict) else None)),
                    }
                )
            return

        # Nothing applied: do not publish a cursor. An Xid on another table,
        # or a live master read, used to become the next resume and the
        # following run started past a change it never applied.
        token = published_resume_token(
            self.resume_token if isinstance(self.resume_token, dict) else None,
            last_position,
            emitted=emitted,
            captured_row_dropped=captured_row_dropped,
        )
        if token is None:
            return
        self.resume_token = token
