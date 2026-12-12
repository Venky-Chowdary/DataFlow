"""SQL Server *native* CDC (cdc schema) — Debezium-class path.

Uses ``sys.sp_cdc_enable_table`` capture instances and
``cdc.fn_cdc_get_all_changes_<capture>`` with LSN watermarks. Change Tracking
(``sqlserver_change_stream.py``) remains the lighter fallback when native CDC
is not enabled on the database.

Robustness
----------
- Capture instance is **discovered** from ``cdc.change_tables`` (not assumed
  ``schema_table``).
- Poll batches paginate on ``(__$start_lsn, __$seqval)`` so a single LSN
  larger than ``batch_size`` cannot livelock the stream.
- Snapshot tokens carry resumable ``offset``.
- Without SQL Agent, callers may invoke ``force_cdc_scan()`` (tests/CI do).
- Delivery remains **at-least-once**; leases prevent concurrent consumers.
"""

from __future__ import annotations

import json
import logging
import time
from datetime import datetime, timezone
from itertools import groupby
from typing import Any, Callable, Iterator

from connectors.sql_identifiers import quote_table_ref
from connectors.write_resilience import (
    is_connection_lost,
    reconnect_backoff_seconds,
    should_retry_connection_lost,
)
from services.cdc_cursor_gap import CdcLsnGapError
from services.cdc_engine import ChangeBatch
from services.value_serializer import wire_cell

#: SQL Agent's capture job holds the log reader, so this reader's own
#: sp_cdc_scan is refused (error 22903) whatever the login's rights.
CAPTURE_AGENT_OWNS_LOG_READER = "capture_agent_owns_log_reader"
#: The capture job owns the log reader and finished no fresh scan in time.
CAPTURE_AGENT_LAGGING = "capture_agent_lagging"


def _capture_agent_owns_log_reader(exc: BaseException) -> bool:
    text = str(exc)
    return "22903" in text or "sp_replcmds" in text


def _capture_wait_budget_sec() -> float:
    from services.brand_env import getenv_brand

    try:
        return max(0.0, float(getenv_brand("MSSQL_CDC_CAPTURE_WAIT_SEC", "") or 60))
    except ValueError:
        return 60.0

# Re-export for existing ``from connectors.sqlserver_cdc_native import CdcLsnGapError``.
__all_gap__ = ("CdcLsnGapError",)

logger = logging.getLogger(__name__)


def _capture_instance_identity_ddl(ddl: str) -> bool:
    """True for no DDL or the capture's own name, not a switch or a command."""
    import re

    text = (ddl or "").strip()
    return not text or bool(re.fullmatch(r"cdc\.capture_instance=\S+", text))


def _snapshot_column_names(entry: dict | None) -> list[str]:
    snap = (entry or {}).get("schema_snapshot") or {}
    return [
        str(col.get("name") or "")
        for col in (snap.get("columns") or [])
        if isinstance(col, dict) and col.get("name")
    ]


def _sqlserver_error_number(exc: BaseException) -> int | None:
    pending = list(getattr(exc, "args", ()))
    while pending:
        value = pending.pop(0)
        if isinstance(value, int) and not isinstance(value, bool):
            return value
        if isinstance(value, (tuple, list)):
            pending[0:0] = list(value)
    return None


class SqlServerCdcReadError(RuntimeError):
    error_number: int | None
    capture_instance: str
    cursor_key: str
    transient: bool
    table: str

    def __init__(
        self,
        exc: BaseException,
        *,
        capture_instance: str = "",
        table: str = "",
        cursor_key: str = "",
    ) -> None:
        self.error_number = _sqlserver_error_number(exc)
        self.capture_instance = str(capture_instance or "")
        self.table = str(table or "")
        self.cursor_key = str(cursor_key or "")
        self.transient = is_connection_lost(exc)

        location = (
            f"capture instance {self.capture_instance!r} for table {self.table!r}"
            if self.capture_instance
            else f"table {self.table!r}"
        )
        error_number = (
            f"SQL Server error {self.error_number}"
            if self.error_number is not None
            else "SQL Server error number unavailable"
        )
        super().__init__(
            f"SQL Server CDC/Change Tracking read failed for {location} "
            f"({error_number}). Check the CDC capture job, "
            "sp_cdc_help_change_data_capture, and permissions."
        )


def _raise_if_connection_lost(exc: BaseException, *, table: str, cursor_key: str = "") -> None:
    """D427: a capture probe that lost its connection has not learned anything.

    Reporting it as "CDC is not enabled" sent a run down the "change log is
    off" refusal (or a cursor-poll downgrade) during a tunnel outage. Only a
    driver code that means the connection dropped raises; any other failure
    keeps the probe's "unavailable" answer.
    """
    from services.connection_lost_codes import connection_lost_code

    if connection_lost_code(exc):
        raise SqlServerCdcReadError(exc, table=table, cursor_key=cursor_key) from exc


def _sqlserver_connection_lost(exc: BaseException) -> bool:
    pending = [exc]
    seen: set[int] = set()
    while pending:
        current = pending.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        if getattr(current, "transient", False) or is_connection_lost(current):
            return True
        for inner in (
            current.__cause__,
            None if current.__suppress_context__ else current.__context__,
            getattr(current, "orig", None),
        ):
            if isinstance(inner, BaseException):
                pending.append(inner)
    return False


def _retry_sqlserver_poll(
    operation: Callable[[], Iterator[ChangeBatch]],
    *,
    component: str,
    cursor_key: str,
    table: str,
    capture_instance: str = "",
) -> Iterator[ChangeBatch]:
    started_at = time.monotonic()
    attempt = 0
    while True:
        yielded = False
        try:
            for batch in operation():
                yielded = True
                yield batch
            return
        except Exception as exc:
            if not _sqlserver_connection_lost(exc):
                raise
            read_error = (
                exc
                if isinstance(exc, SqlServerCdcReadError)
                else SqlServerCdcReadError(
                    exc,
                    capture_instance=capture_instance,
                    table=table,
                    cursor_key=cursor_key,
                )
            )
            if yielded:
                if read_error is exc:
                    raise
                raise read_error from exc
            attempt += 1
            if not should_retry_connection_lost(
                attempt=attempt,
                started_at=started_at,
            ):
                if read_error is exc:
                    raise
                raise read_error from exc
            logger.warning(
                "%s poll connection lost; reconnecting (attempt=%d)",
                component,
                attempt,
            )
            time.sleep(reconnect_backoff_seconds(attempt))


def _qualified_ref(schema: str, table: str) -> str:
    """``[schema].[table]`` with ``]`` escaped.

    ``sanitize=False`` keeps the operator's real object names verbatim — the
    bracket escaping, not rewriting, is what makes a hostile name safe.
    """
    return quote_table_ref(table, schema, dialect="sqlserver", sanitize=False)


def encode_mssql_cdc_token(
    lsn: bytes | str,
    *,
    table: str,
    phase: str = "streaming",
    offset: int = 0,
    seqval: bytes | str | None = None,
    capture_instance: str = "",
    capture_instances: dict[str, str] | None = None,
    last_pk: str = "",
) -> str:
    if isinstance(lsn, (bytes, bytearray)):
        lsn_hex = bytes(lsn).hex()
    else:
        lsn_hex = str(lsn or "")
    if isinstance(seqval, (bytes, bytearray)):
        seq_hex = bytes(seqval).hex()
    else:
        seq_hex = str(seqval or "")
    payload: dict[str, Any] = {
        "kind": "mssql-cdc",
        "table": table,
        "lsn": lsn_hex,
        "phase": phase,
    }
    if offset:
        payload["offset"] = int(offset)
    if seq_hex:
        payload["seqval"] = seq_hex
    if capture_instance:
        payload["capture_instance"] = capture_instance
    if capture_instances:
        payload["capture_instances"] = {
            str(table_name): str(instance)
            for table_name, instance in sorted(capture_instances.items())
            if table_name and instance
        }
    if last_pk:
        payload["last_pk"] = str(last_pk)
    return json.dumps(payload, separators=(",", ":"))


def decode_mssql_cdc_token(token: Any) -> dict[str, Any]:
    if not token:
        return {
            "lsn": "",
            "phase": "initial",
            "table": "",
            "offset": 0,
            "seqval": "",
            "capture_instance": "",
            "last_pk": "",
        }
    try:
        from services.cdc_resume_tokens import unwrap_resume_token

        data = unwrap_resume_token(token)
        if not isinstance(data, dict):
            data = unwrap_resume_token(json.loads(str(data)))
        if isinstance(data, dict) and data.get("kind") != "mssql-cdc":
            logger.warning(
                "Ignoring resume token with unexpected kind=%r",
                data.get("kind"),
            )
        if isinstance(data, dict) and data.get("kind") == "mssql-cdc":
            state = {
                "lsn": str(data.get("lsn") or ""),
                "phase": str(data.get("phase") or "streaming"),
                "table": str(data.get("table") or ""),
                "offset": int(data.get("offset") or 0),
                "seqval": str(data.get("seqval") or ""),
                "capture_instance": str(data.get("capture_instance") or ""),
                "last_pk": str(data.get("last_pk") or ""),
            }
            capture_instances = data.get("capture_instances")
            if isinstance(capture_instances, dict):
                state["capture_instances"] = {
                    str(table): str(instance)
                    for table, instance in capture_instances.items()
                    if table and instance
                }
            return state
    except Exception as exc:
        logger.warning("Exception suppressed: %s", exc, exc_info=exc)
    return {
        "lsn": "",
        "phase": "initial",
        "table": "",
        "offset": 0,
        "seqval": "",
        "capture_instance": "",
        "last_pk": "",
    }


def _hex_to_lsn(hex_str: str) -> bytes:
    h = (hex_str or "").strip()
    if h.startswith("0x") or h.startswith("0X"):
        h = h[2:]
    if not h:
        return b""
    if len(h) % 2:
        h = "0" + h
    return bytes.fromhex(h)


def _lsn_to_hex(val: Any) -> str:
    if val is None:
        return ""
    if isinstance(val, (bytes, bytearray)):
        return bytes(val).hex()
    text = str(val).strip()
    if text.startswith("0x") or text.startswith("0X"):
        text = text[2:]
    return text


def _log_stats_lsn_to_hex(text: Any) -> str:
    """``sys.dm_db_log_stats`` ``'00000041:00007ED0:0001'`` -> binary(10) hex."""
    parts = str(text or "").strip().split(":")
    if len(parts) != 3:
        return ""
    try:
        vlf, block, slot = (int(p, 16) for p in parts)
    except ValueError:
        return ""
    return f"{vlf:08x}{block:08x}{slot:04x}"


def compare_mssql_hex_lsn(left: str, right: str) -> int:
    """Compare SQL Server LSN hex strings as binary values (pad to equal length)."""
    a = _hex_to_lsn(left)
    b = _hex_to_lsn(right)
    n = max(len(a), len(b))
    a = a.rjust(n, b"\x00")
    b = b.rjust(n, b"\x00")
    if a < b:
        return -1
    if a > b:
        return 1
    return 0


def assert_resume_lsn_in_retention(
    resume_lsn: str,
    min_lsn: str,
    *,
    cursor_key: str = "",
) -> None:
    """Raise :class:`CdcLsnGapError` when resume is strictly before retention min.

    Models AG failover / cleanup where the secondary's CDC retention window no
    longer covers the consumer cursor (Debezium-class InvalidLSN posture).
    Equal min_lsn is allowed (exclusive-from semantics start at the retained edge).
    """
    resume = _lsn_to_hex(resume_lsn)
    retained = _lsn_to_hex(min_lsn)
    if not resume or not retained:
        return
    if compare_mssql_hex_lsn(resume, retained) < 0:
        raise CdcLsnGapError(
            "SQL Server CDC resume LSN is before capture retention min_lsn "
            f"(resume={resume}, min_lsn={retained}). Likely CDC cleanup or "
            "Availability Group failover gap — re-snapshot / reset watermark; "
            "do not claim continuous CDC across the gap.",
            resume_lsn=resume,
            min_lsn=retained,
            cursor_key=cursor_key,
        )


# Row-filter / change-mode for CDC TVFs (Microsoft docs).
ROW_FILTER_ALL = "all"
ROW_FILTER_ALL_UPDATE_OLD = "all update old"
ROW_FILTER_NET = "net"


def normalize_mssql_row_filter(value: str | None) -> str:
    """Map config aliases to a canonical CDC row_filter_option."""
    raw = (value or ROW_FILTER_ALL).strip().lower().replace("-", " ").replace("_", " ")
    raw = " ".join(raw.split())
    if raw in {"all", ""}:
        return ROW_FILTER_ALL
    if raw in {"all update old", "allupdateold", "update old", "before image", "before"}:
        return ROW_FILTER_ALL_UPDATE_OLD
    if raw in {"net", "net changes", "netchanges"}:
        return ROW_FILTER_NET
    return ROW_FILTER_ALL


def _sqlserver_native_wire_value(value: Any) -> str:
    """Encode one native-CDC cell for the shared CDC matrix.

    SQL NULL is the wire NULL sentinel, never ``""`` (D203: a NULL landed as
    an empty string, and failed every typed column). Text is wire-escaped, so
    a source string spelling the sentinel stays text; bytes are base64 wire.
    Typed scalars keep their established ``str()`` spelling, which committed
    exactly-once payloads were fingerprinted with.
    """
    if value is None or isinstance(value, (str, bytes, bytearray, memoryview)):
        return wire_cell(value)
    return str(value)


def classify_mssql_cdc_rows(
    rows: list[dict[str, Any]],
    *,
    primary_key: str | list[str],
    row_filter: str = ROW_FILTER_ALL,
    parked: list[dict[str, Any]] | None = None,
    table: str = "",
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[str]]:
    """Map ``__$operation`` rows into inserts / updates / deletes.

    ``parked``: where a delete with no key goes, with its row image (C2). Without
    it such a delete still raises :class:`CdcUnkeyedDelete`.

    - 1 delete, 2 insert, 3 update-before, 4 update-after
    Before images (op 3) pair with the next after image (op 4) for the same PK
    and attach as ``_df_before`` when ``row_filter`` is ``all update old``.

    ``primary_key`` may be a single column or a comma-joined / list composite.
    Composite keys are joined with the same unit separator the snapshot window
    uses, so a delete and a later upsert of the same logical row collide.
    """
    from services.cdc_snapshot_window import _pk_columns, _pk_value

    pk_cols = _pk_columns(primary_key)
    inserts: list[dict[str, Any]] = []
    updates: list[dict[str, Any]] = []
    deletes: list[str] = []
    pending_before: dict[str, dict[str, Any]] = {}
    use_before = row_filter == ROW_FILTER_ALL_UPDATE_OLD

    for rec in rows:
        op = rec.get("__$operation")
        try:
            op_i = int(op) if op is not None else -1
        except (TypeError, ValueError):
            op_i = -1
        clean = {
            k: _sqlserver_native_wire_value(v)
            for k, v in rec.items()
            if not str(k).startswith("__$")
        }
        key = _pk_value(clean, pk_cols) or ""
        if op_i == 1:
            if not key:
                # A delete with no key cannot be applied; skipping it leaves
                # the row at the destination while the LSN moves on. It is
                # parked with its image when the caller takes it (C2).
                lsn_text = _lsn_to_hex(rec.get("__$start_lsn")) if rec.get("__$start_lsn") else ""
                if parked is None:
                    from services.cdc_transaction_buffer import CdcUnkeyedDelete

                    raise CdcUnkeyedDelete(lsn=lsn_text or None)
                from services.cdc_unkeyed_delete import unkeyed_delete_record

                parked.append(unkeyed_delete_record(table, clean, lsn_text or None))
                continue
            deletes.append(key)
            pending_before.pop(key, None)
        elif op_i == 2:
            inserts.append(clean)
            pending_before.pop(key, None)
        elif op_i == 3 and use_before:
            if key:
                pending_before[key] = clean
        elif op_i == 4:
            if use_before and key and key in pending_before:
                clean = {**clean, "_df_before": dict(pending_before.pop(key))}
            updates.append(clean)
    return inserts, updates, deletes


class SqlServerNativeCdc:
    """Native SQL Server CDC via capture instance + LSN ranges.

    Pass ``table`` as a list (and optional ``primary_keys``) to share one
    connection / LSN cursor across capture instances — same Debezium-class
    demux pattern as Postgres multi-table logical decoding and MySQL binlog.
    Delivery remains **at-least-once**; ``ack_barrier`` gates shared progress.
    """

    def __init__(
        self,
        cfg: dict[str, Any],
        *,
        table: str | list[str],
        primary_key: str = "",
        primary_keys: dict[str, str] | None = None,
        schema: str = "dbo",
        batch_size: int = 500,
        resume_token: str | None = None,
        capture_instance: str = "",
        cursor_key: str = "",
        row_filter: str = "",
    ) -> None:
        from services.cdc_multi_table import normalize_table_list, tables_digest
        from services.cdc_table_name import bare_table_keys, split_cdc_tables

        self.cfg = cfg
        # D223: 'dbo.t' with schema 'dbo' is table 't', never 'dbo.dbo.t'.
        resolved_schema, self.tables = split_cdc_tables(
            normalize_table_list(table), schema or "dbo", dialect="sqlserver"
        )
        if not self.tables:
            raise ValueError("SQL Server CDC requires at least one table")
        self.table = self.tables[0]
        self.schema = resolved_schema or "dbo"
        from services.cdc_identity import require_cdc_primary_keys_map

        self.primary_keys = require_cdc_primary_keys_map(
            self.tables, primary_key=primary_key,
            primary_keys=bare_table_keys(primary_keys, self.schema),
        )
        self.primary_key = self.primary_keys[self.table]
        self.batch_size = max(1, int(batch_size or 500))
        self._shared = len(self.tables) > 1
        state = decode_mssql_cdc_token(resume_token)
        self._captures: dict[str, str] = dict(state.get("capture_instances") or {})
        self.capture_instance = (
            capture_instance
            or state.get("capture_instance")
            or f"{self.schema}_{self.table}"
        )
        self._capture_resolved = bool(capture_instance or state.get("capture_instance"))
        if self._shared and self.capture_instance:
            self._captures.setdefault(self.table, self.capture_instance)
        self.row_filter = normalize_mssql_row_filter(
            row_filter
            or cfg.get("cdc_row_filter")
            or cfg.get("row_filter")
            or ROW_FILTER_ALL
        )
        self.start_lsn = state.get("lsn") or ""
        self.start_seqval = state.get("seqval") or ""
        # Whether start_lsn itself is still unread. An empty seqval is
        # ambiguous on its own — it means both "nothing consumed at this LSN"
        # (snapshot handoff) and "this LSN is fully consumed" (clean poll
        # boundary). Treating the two the same silently dropped every change
        # committed at the handoff LSN, so the state is tracked explicitly and
        # legacy tokens without a seqval resolve to the at-least-once side.
        self._resume_inclusive = not (state.get("seqval") or "")
        self.phase = state.get("phase") or "initial"
        self.snapshot_offset = int(state.get("offset") or 0)
        self.snapshot_last_pk = str(state.get("last_pk") or "")
        self.snapshot_table = str(state.get("table") or "")
        self.resume_token = resume_token
        self._last_event_at: datetime | None = None
        self._last_completed_poll_to_lsn = ""
        self._last_schema_fingerprint: dict[str, str] = {}
        self._pending_capture_switches: dict[str, tuple[str, str]] = {}
        self._capture_start_waiting: set[str] = set()
        self._deferred_capture_switch_logs: set[tuple[str, str]] = set()
        from services.cdc_schema_history import connection_fingerprint

        self.source_key = connection_fingerprint(
            {**cfg, "type": "sqlserver"},
            connector_id=str(cfg.get("connector_id") or ""),
        )
        database = str(cfg.get("database") or "master")
        digest = tables_digest(self.tables)
        self.cursor_key = cursor_key or (
            f"mssql-cdc-shared:{database}:{self.schema}:{digest}"
            if self._shared
            else f"mssql-cdc:{database}:{self.schema}.{self.table}"
        )
        from services.cdc_lease import (
            CdcLeaseGuard,
            mssql_cdc_resource,
            mssql_cdc_shared_resource,
        )

        resource = (
            mssql_cdc_shared_resource(database, self.schema, self.tables, mode="cdc")
            if self._shared
            else mssql_cdc_resource(database, self.schema, self.table, mode="cdc")
        )
        self._lease = CdcLeaseGuard(
            cursor_key=self.cursor_key,
            resource=resource,
            holder_id=str(cfg.get("lease_holder_id") or ""),
            job_id=str(cfg.get("job_id") or ""),
            meta={
                "engine": "sqlserver_native",
                "capture_instance": self.capture_instance,
                "captures": dict(self._captures),
                "table": self.table,
                "tables": list(self.tables),
                "row_filter": self.row_filter,
                "shared_reader": self._shared,
            },
        )
        self._capture_catalog_cache: dict[str, Any] | None = None
        self._capture_catalog_cache_at: float = 0.0
        self._stall_max_lsn: str | None = None
        self._stall_max_lsn_at: float = 0.0

    def _acquire_cdc_lease(self) -> None:
        self._lease.ensure()

    def close(self) -> None:
        self._lease.release()

    def _probe_log_scan_session(self, cur) -> dict[str, Any]:
        """Read current CDC log scan session (session_id=0). Fail-open on privilege."""
        out: dict[str, Any] = {
            "dmv_available": False,
            "latency": None,
            "error_count": None,
            "failed_sessions_count": None,
            "empty_scan_count": None,
            "last_commit_lsn": None,
        }
        try:
            cur.execute(
                """
                SELECT latency, empty_scan_count, error_count,
                       failed_sessions_count, last_commit_lsn
                FROM sys.dm_cdc_log_scan_sessions
                WHERE session_id = 0
                """
            )
            row = cur.fetchone()
            if not row:
                out["dmv_available"] = True  # DMV readable, no current session row
                return out
            out["dmv_available"] = True
            try:
                out["latency"] = float(row[0]) if row[0] is not None else None
            except (TypeError, ValueError):
                out["latency"] = None
            try:
                out["empty_scan_count"] = int(row[1]) if row[1] is not None else None
            except (TypeError, ValueError):
                out["empty_scan_count"] = None
            try:
                out["error_count"] = int(row[2]) if row[2] is not None else None
            except (TypeError, ValueError):
                out["error_count"] = None
            try:
                out["failed_sessions_count"] = int(row[3]) if row[3] is not None else None
            except (TypeError, ValueError):
                out["failed_sessions_count"] = None
            if len(row) > 4 and row[4] is not None:
                out["last_commit_lsn"] = _lsn_to_hex(row[4])
        except Exception as exc:
            logger.debug("dm_cdc_log_scan_sessions probe failed: %s", exc)
            out["probe_error"] = str(exc)[:200]
        return out

    def _map_lsn_to_time(self, cur, lsn_hex: str) -> str | None:
        if not lsn_hex:
            return None
        try:
            cur.execute(
                "SELECT sys.fn_cdc_map_lsn_to_time(%s)",
                (_hex_to_lsn(lsn_hex),),
            )
            row = cur.fetchone()
            if not row or row[0] is None:
                return None
            val = row[0]
            if isinstance(val, datetime):
                if val.tzinfo is None:
                    val = val.replace(tzinfo=timezone.utc)
                return val.astimezone(timezone.utc).isoformat()
            return str(val)
        except Exception as exc:
            logger.debug("fn_cdc_map_lsn_to_time failed: %s", exc)
            return None

    def _capture_catalog_status(self, *, max_age_sec: float = 2.0) -> dict[str, Any]:
        """Live capture min_lsn / max_lsn / scan-stall proof for Theater.

        Returns ``min_lsn``, ``max_lsn``, ``capture_instance``, ``capture_exists``,
        ``restart_lsn`` (=min), ``confirmed_flush_lsn`` (=resume), ``wal_status``
        ∈ {reserved, unreserved, lost}, plus capture-stall fields from
        ``dm_cdc_log_scan_sessions`` (reader-at-tip ≠ capture healthy).
        """
        import time as _time

        now = _time.monotonic()
        if (
            self._capture_catalog_cache is not None
            and (now - float(self._capture_catalog_cache_at or 0.0))
            < max(0.25, float(max_age_sec))
        ):
            return dict(self._capture_catalog_cache)

        out: dict[str, Any] = {
            "plugin": "sqlserver_native_cdc",
            "slot_exists": False,
            "capture_exists": False,
            "active": bool(getattr(self._lease, "acquired", False)),
            "capture_instance": self.capture_instance,
            "min_lsn": None,
            "max_lsn": None,
            "max_lsn_time": None,
            "restart_lsn": None,
            "confirmed_flush_lsn": None,
            "wal_status": None,
            "retention_status": None,
            "capture_stall": False,
            "capture_stall_severity": None,
            "capture_stall_reason": None,
            "capture_latency_seconds": None,
            "captures": dict(self._captures),
        }
        resume = _lsn_to_hex(self.start_lsn) if self.start_lsn else ""
        if resume:
            out["confirmed_flush_lsn"] = resume

        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    try:
                        self._resolve_all_captures(cur)
                    except Exception as exc:
                        logger.debug("capture resolve during catalog probe: %s", exc)
                    capture = self.capture_instance or self._captures.get(self.table) or ""
                    out["capture_instance"] = capture
                    out["captures"] = dict(self._captures)
                    min_lsn = self._min_lsn_for(cur, capture) if capture else ""
                    max_lsn = self._max_lsn(cur)
                    out["min_lsn"] = min_lsn or None
                    out["max_lsn"] = max_lsn or None
                    out["restart_lsn"] = min_lsn or None
                    out["capture_exists"] = bool(min_lsn)
                    out["slot_exists"] = bool(min_lsn)
                    if self._shared and self._captures:
                        per: dict[str, str] = {}
                        for tbl, cap in self._captures.items():
                            try:
                                per[tbl] = self._min_lsn_for(cur, cap) or ""
                            except Exception:
                                per[tbl] = ""
                        out["min_lsn_by_table"] = per

                    from services.cdc_retention_probe import classify_lsn_retention

                    retention = classify_lsn_retention(
                        resume, min_lsn, cursor_key=self.cursor_key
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
                    try:
                        self._cdc_retention = retention
                    except Exception:
                        pass

                    # Capture-stall: max_lsn tip can freeze while source still commits.
                    scan = self._probe_log_scan_session(cur)
                    out["max_lsn_time"] = self._map_lsn_to_time(cur, max_lsn) if max_lsn else None
                    prev_max = getattr(self, "_stall_max_lsn", None)
                    if max_lsn and max_lsn == (prev_max or ""):
                        frozen_for = now - float(getattr(self, "_stall_max_lsn_at", None) or now)
                    else:
                        self._stall_max_lsn = max_lsn or None
                        self._stall_max_lsn_at = now
                        frozen_for = 0.0
                    from services.cdc_capture_stall import classify_mssql_capture_stall

                    stall = classify_mssql_capture_stall(
                        max_lsn=max_lsn or "",
                        frozen_for_sec=frozen_for,
                        scan_latency_sec=scan.get("latency"),
                        error_count=scan.get("error_count"),
                        failed_sessions_count=scan.get("failed_sessions_count"),
                        dmv_available=bool(scan.get("dmv_available")),
                    )
                    out["capture_stall"] = bool(stall.get("capture_stall"))
                    out["capture_stall_severity"] = stall.get("capture_stall_severity")
                    out["capture_stall_reason"] = stall.get("capture_stall_reason")
                    out["capture_latency_seconds"] = stall.get("capture_latency_seconds")
                    out["scan_empty_count"] = scan.get("empty_scan_count")
                    out["frozen_for_sec"] = frozen_for
                    if stall.get("capture_stall_severity") == "unknown":
                        out["capture_stall_unknown"] = True
        except Exception as exc:
            logger.debug("SQL Server capture catalog probe failed: %s", exc)
            out["probe_error"] = str(exc)[:200]

        out["active"] = bool(getattr(self._lease, "acquired", False))
        self._capture_catalog_cache = dict(out)
        self._capture_catalog_cache_at = now
        return out

    def cdc_metadata(self) -> dict[str, Any]:
        catalog = self._capture_catalog_status()
        freshness = None
        if catalog.get("capture_stall"):
            freshness = catalog.get("capture_stall_severity") or "warn"
        elif catalog.get("wal_status") == "lost":
            freshness = "critical"
        return {
            "plugin": "sqlserver_native_cdc",
            "phase": self.phase,
            "delivery": "at-least-once",
            "capture_instance": catalog.get("capture_instance") or self.capture_instance,
            "captures": dict(catalog.get("captures") or self._captures),
            "tables": list(self.tables),
            "cdc_row_filter": self.row_filter,
            "shared_reader": self._shared,
            "slot_name": catalog.get("capture_instance") or self.capture_instance,
            "active": catalog.get("active"),
            "slot_exists": catalog.get("slot_exists"),
            "capture_exists": catalog.get("capture_exists"),
            "min_lsn": catalog.get("min_lsn"),
            "max_lsn": catalog.get("max_lsn"),
            "max_lsn_time": catalog.get("max_lsn_time"),
            "restart_lsn": catalog.get("restart_lsn"),
            "confirmed_flush_lsn": catalog.get("confirmed_flush_lsn"),
            "wal_status": catalog.get("wal_status"),
            "retention_status": catalog.get("retention_status"),
            "capture_stall": catalog.get("capture_stall"),
            "capture_stall_severity": catalog.get("capture_stall_severity"),
            "capture_stall_reason": catalog.get("capture_stall_reason"),
            "capture_latency_seconds": catalog.get("capture_latency_seconds"),
            "capture_stall_unknown": catalog.get("capture_stall_unknown"),
            "freshness_severity": freshness,
            **self._lease.theater_fields(),
        }

    def _changes_tvf_for(self, capture_instance: str) -> str:
        """Return the CDC TVF for a capture instance + row filter."""
        from connectors.sql_identifiers import require_safe_identifier

        cap = require_safe_identifier(
            (capture_instance or self.capture_instance or "").strip(),
            preserve_case=True,
            max_len=128,
        )
        if self.row_filter == ROW_FILTER_NET:
            return f"cdc.fn_cdc_get_net_changes_{cap}"
        return f"cdc.fn_cdc_get_all_changes_{cap}"

    def _changes_tvf(self) -> str:
        """Return the CDC table-valued function for the configured row filter."""
        return self._changes_tvf_for(self.capture_instance)

    def _row_filter_sql_arg(self) -> str:
        if self.row_filter == ROW_FILTER_ALL_UPDATE_OLD:
            return "all update old"
        # Net TVF ignores filter text but still requires an option; 'all' is valid.
        return "all"

    def _maybe_record_capture_schema(
        self,
        cur,
        *,
        offset: str = "",
        table: str | None = None,
        ddl: str = "",
        force: bool = False,
    ) -> None:
        """Persist captured column list when it changes (schema history)."""
        table_name = table or self.table
        try:
            cur.execute(
                """
                SELECT cc.column_name, cc.column_type, cc.column_ordinal
                FROM cdc.captured_columns cc
                JOIN cdc.change_tables ct ON ct.object_id = cc.object_id
                WHERE ct.capture_instance = %s
                ORDER BY cc.column_ordinal
                """,
                (self.capture_instance,),
            )
            cols = [
                {
                    "name": str(r[0]),
                    "type": str(r[1]) if r[1] is not None else "",
                    "ordinal": int(r[2] or 0),
                }
                for r in (cur.fetchall() or [])
            ]
            if not cols:
                return
            fingerprint = json.dumps(cols, separators=(",", ":"), sort_keys=True)
            if (
                fingerprint == self._last_schema_fingerprint.get(table_name)
                and not force
            ):
                return
            from connectors.sqlserver_ddl_history import (
                DdlHistory,
                columns_in_ddl,
                read_ddl_history,
            )
            from services.cdc_schema_history import list_history, record_ddl

            table_key = f"{self.schema}.{table_name}"
            current_names = [str(c.get("name") or "") for c in cols if c.get("name")]
            prior = list_history(self.source_key, table_key)
            prior_snapshot = dict((prior[-1] if prior else {}).get("schema_snapshot") or {})
            prior_names = _snapshot_column_names(prior[-1] if prior else None)
            # ``cdc.capture_instance=<name>`` is the capture's identity, not DDL.
            # DML does not change it, and a new process must not open a review
            # for the column list it already stored (D392). A capture-instance
            # switch (``old->new``) and a new row in cdc.ddl_history are DDL.
            identity_only = _capture_instance_identity_ddl(ddl)
            history = read_ddl_history(cur, self.capture_instance) if identity_only else DdlHistory()
            # cdc.ddl_history keeps every DDL row while the capture instance
            # lives. Only rows past the ddl_lsn stored with the last snapshot
            # are new; on first sight the history is the baseline. So is it for
            # a snapshot stored before the watermark existed: that history was
            # reviewed under the old build, and a column change since then shows
            # in the captured columns, which are still compared below (D392).
            watermark = str(prior_snapshot.get("ddl_lsn") or "")
            pre_watermark = bool(prior_names) and "ddl_lsn" not in prior_snapshot
            new_commands = history.commands_after(watermark) if "ddl_lsn" in prior_snapshot else []
            # An unreadable history keeps the old watermark: what it missed is
            # read, and reviewed, on the next run.
            ddl_lsn = (history.latest_lsn or watermark) if history.readable else watermark
            added = [name for name in current_names if name not in prior_names]
            removed = [name for name in prior_names if name not in current_names]
            unchanged = bool(prior_names) and prior_names == current_names
            snapshot = {
                "capture_instance": self.capture_instance,
                "row_filter": self.row_filter,
                "columns": cols,
            }
            if history.readable or "ddl_lsn" in prior_snapshot:
                snapshot["ddl_lsn"] = ddl_lsn
            if identity_only and not new_commands and (unchanged or not prior_names):
                # Store the baseline once it is known; an empty one stored for
                # an unreadable history would later read it all as new.
                if not prior_names or (pre_watermark and history.readable):
                    record_ddl(
                        self.source_key,
                        table_key,
                        ddl=ddl or f"cdc.capture_instance={self.capture_instance}",
                        offset=offset or self.start_lsn or self.capture_instance,
                        schema_snapshot=snapshot,
                    )
                self._last_schema_fingerprint[table_name] = fingerprint
                return
            named = columns_in_ddl(new_commands if identity_only else [ddl])
            if identity_only:
                change_ddl = "; ".join(
                    new_commands
                    or [
                        *(["ADD COLUMN " + ", ".join(added)] if added else []),
                        *(["DROP COLUMN " + ", ".join(removed)] if removed else []),
                    ]
                )
            else:
                change_ddl = ddl
            entry = record_ddl(
                self.source_key,
                table_key,
                ddl=change_ddl or f"cdc.capture_instance={self.capture_instance}",
                offset=offset or self.start_lsn or self.capture_instance,
                schema_snapshot=snapshot,
            )
            self._last_schema_fingerprint[table_name] = fingerprint
            try:
                from services.cdc_mapping_review import flag_mapping_review

                flag_mapping_review(
                    source_key=self.source_key,
                    table=table_key,
                    reason="cdc_schema_drift",
                    schema_version=int(entry.get("version") or 0) or None,
                    ddl=str(entry.get("ddl") or ""),
                    column_names=named or (added + removed) or current_names,
                    workspace_id=str(self.cfg.get("workspace_id") or ""),
                )
            except Exception as exc:
                logger.warning(
                    "SQL Server CDC mapping review could not be recorded for "
                    "%s.%s; operator review is required: %s",
                    self.schema,
                    table_name,
                    exc,
                    exc_info=True,
                )
        except Exception as exc:
            logger.warning(
                "SQL Server CDC schema history could not be recorded for %s.%s "
                "at offset %s; operator review is required: %s",
                self.schema,
                table_name,
                offset or self.start_lsn,
                exc,
                exc_info=True,
            )

    def _conn(self):
        from connectors.generic_sql import connection_options, get_connection, with_connection_options

        return get_connection(
            host=self.cfg.get("host") or "localhost",
            port=self.cfg.get("port") or 1433,
            database=self.cfg.get("database") or "master",
            username=self.cfg.get("username") or "",
            password=self.cfg.get("password") or "",
            connection_string=self.cfg.get("connection_string") or "",
            ssl=bool(self.cfg.get("ssl")),
            db_type="sqlserver",
            # TLS options may sit under ``extra`` (the resolved source config);
            # a refused handshake read as "CDC not enabled" otherwise.
            **connection_options(with_connection_options(self.cfg)),
        )

    def _capture_instances_for_table(
        self, cur, table: str
    ) -> list[tuple[str, str]]:
        cur.execute(
            """
            SELECT TOP (2) ct.capture_instance, ct.start_lsn
            FROM cdc.change_tables ct
            JOIN sys.tables t ON t.object_id = ct.source_object_id
            JOIN sys.schemas s ON s.schema_id = t.schema_id
            WHERE t.name = %s AND s.name = %s
            ORDER BY ct.create_date DESC, ct.capture_instance DESC
            """,
            (table, self.schema),
        )
        return [
            (str(row[0]), _lsn_to_hex(row[1]))
            for row in (cur.fetchall() or [])
            if row and row[0]
        ]

    def _store_capture_for_table(self, table: str, capture: str) -> None:
        self._captures[table] = capture
        if table == self.table:
            self.capture_instance = capture
            self._capture_resolved = True
            self._lease.meta["capture_instance"] = self.capture_instance
        self._lease.meta["captures"] = dict(self._captures)

    def _log_capture_switch_deferred(
        self, table: str, old_capture: str, new_capture: str
    ) -> None:
        key = (table, new_capture)
        if key in self._deferred_capture_switch_logs:
            return
        self._deferred_capture_switch_logs.add(key)
        logger.info(
            "SQL Server CDC capture-instance switch deferred until start_lsn is "
            "populated table=%s.%s old=%s new=%s",
            self.schema,
            table,
            old_capture,
            new_capture,
        )

    def _switch_capture_instance(
        self,
        cur,
        *,
        table: str,
        old_capture: str,
        new_capture: str,
        switch_lsn: str,
    ) -> None:
        self._pending_capture_switches.pop(table, None)
        self._capture_start_waiting.discard(table)
        previous_capture = self.capture_instance
        self._store_capture_for_table(table, new_capture)
        if self._shared:
            self.capture_instance = new_capture
        try:
            self._maybe_record_capture_schema(
                cur,
                offset=switch_lsn,
                table=table,
                ddl=f"cdc.capture_instance switch {old_capture}->{new_capture}",
                force=True,
            )
        finally:
            if self._shared and table != self.table:
                self.capture_instance = previous_capture
        self.resume_token = self._token(
            lsn=self.start_lsn,
            phase="streaming",
            seqval=self.start_seqval,
        )
        logger.info(
            "SQL Server CDC capture instance switched table=%s.%s old=%s "
            "new=%s switch_lsn=%s",
            self.schema,
            table,
            old_capture,
            new_capture,
            switch_lsn,
        )

    def _resolve_capture_for_table(self, cur, table: str) -> str:
        """Drain an older instance before selecting the newest capture."""
        instances = self._capture_instances_for_table(cur, table)
        previous = self._captures.get(table) or (
            self.capture_instance if table == self.table else ""
        )
        fallback = previous or f"{self.schema}_{table}"
        self._pending_capture_switches.pop(table, None)
        self._capture_start_waiting.discard(table)
        if not instances:
            self._store_capture_for_table(table, fallback)
            return fallback

        newest, newest_start = instances[0]
        resume_lsn = _lsn_to_hex(self.start_lsn)
        if not resume_lsn:
            self._store_capture_for_table(table, newest)
            return newest

        if not newest_start and previous != newest:
            older = next(
                (
                    (capture, start_lsn)
                    for capture, start_lsn in instances[1:]
                    if capture == previous
                ),
                None,
            )
            if older is None and len(instances) > 1:
                older = instances[1]
            self._log_capture_switch_deferred(
                table,
                older[0] if older else previous or fallback,
                newest,
            )
            if older:
                self._store_capture_for_table(table, older[0])
                return older[0]
            self._capture_start_waiting.add(table)
            self._store_capture_for_table(table, previous or fallback)
            return previous or fallback

        if not newest_start:
            self._store_capture_for_table(table, newest)
            return newest

        if compare_mssql_hex_lsn(resume_lsn, newest_start) < 0:
            older = next(
                (
                    (capture, start_lsn)
                    for capture, start_lsn in instances[1:]
                    if capture == previous
                ),
                None,
            )
            if older is None and len(instances) > 1:
                older = instances[1]
            if older is None:
                raise self._missing_capture_error(
                    table,
                    previous or fallback,
                    next_capture_instance=newest,
                    next_start_lsn=newest_start,
                )
            old_capture, old_start = older
            if old_start and compare_mssql_hex_lsn(resume_lsn, old_start) < 0:
                raise self._missing_capture_error(
                    table,
                    old_capture,
                    next_capture_instance=newest,
                    next_start_lsn=newest_start,
                )
            self._store_capture_for_table(table, old_capture)
            self._pending_capture_switches[table] = (newest, newest_start)
            return old_capture

        old_capture = previous if previous != newest else ""
        if not old_capture and not previous:
            old_capture = instances[1][0] if len(instances) > 1 else ""
        self._store_capture_for_table(table, newest)
        if old_capture and old_capture != newest:
            self._switch_capture_instance(
                cur,
                table=table,
                old_capture=old_capture,
                new_capture=newest,
                switch_lsn=newest_start,
            )
        return newest

    def _resolve_capture_instance(self, cur) -> str:
        return self._resolve_capture_for_table(cur, self.table)

    def _capture_instance_exists(self, cur, capture_instance: str) -> bool:
        if not capture_instance:
            return False
        cur.execute(
            "SELECT 1 FROM cdc.change_tables WHERE capture_instance = %s",
            (capture_instance,),
        )
        return cur.fetchone() is not None

    def _missing_capture_error(
        self,
        table: str,
        capture_instance: str,
        *,
        next_capture_instance: str = "",
        next_start_lsn: str = "",
    ) -> CdcLsnGapError:
        if next_capture_instance:
            return CdcLsnGapError(
                f"SQL Server CDC cannot safely drain capture instance "
                f"{capture_instance!r} for table {self.schema}.{table} before "
                f"switching to {next_capture_instance!r}: the cursor "
                f"{self.start_lsn!r} is before its start_lsn {next_start_lsn!r}, "
                "but the older capture instance is missing or cannot cover that "
                "position. Re-snapshot the table before resuming.",
                resume_lsn=self.start_lsn,
                min_lsn=next_start_lsn,
                cursor_key=self.cursor_key,
            )
        return CdcLsnGapError(
            f"SQL Server CDC capture instance {capture_instance!r} for table "
            f"{self.schema}.{table} is no longer available. Re-enable CDC on the "
            "table with sys.sp_cdc_enable_table, then re-snapshot before resuming.",
            resume_lsn=self.start_lsn,
            cursor_key=self.cursor_key,
        )

    def _resolve_all_captures(self, cur) -> dict[str, str]:
        for t in self.tables:
            self._resolve_capture_for_table(cur, t)
        self._lease.meta["captures"] = dict(self._captures)
        return self._captures

    def force_cdc_scan(self) -> None:
        """Scan and release log-reader ownership so SQL Agent capture isn't locked out."""
        try:
            with self._conn() as conn:
                try:
                    with conn.cursor() as cur:
                        cur.execute("EXEC sys.sp_cdc_scan")
                    conn.commit()
                    self._harvest_refused = None
                except Exception as exc:
                    logger.debug("sp_cdc_scan skipped: %s", exc)
                    self._harvest_refused = (
                        CAPTURE_AGENT_OWNS_LOG_READER
                        if _capture_agent_owns_log_reader(exc)
                        else type(exc).__name__
                    )
                    return
                try:
                    with conn.cursor() as cur:
                        cur.execute("EXEC sys.sp_replflush")
                    conn.commit()
                except Exception as exc:
                    captures = sorted(
                        {
                            capture
                            for capture in (
                                self.capture_instance,
                                *self._captures.values(),
                            )
                            if capture
                        }
                    )
                    capture_instance = ",".join(captures) or "<unresolved>"
                    logger.warning(
                        "sp_replflush failed; invalidating SQL Server CDC connection "
                        "cursor_key=%s capture_instance=%s exception=%s: %s",
                        self.cursor_key,
                        capture_instance,
                        type(exc).__name__,
                        exc,
                    )
                    try:
                        conn.invalidate()
                    except Exception as invalidate_exc:
                        logger.warning(
                            "SQL Server CDC connection invalidation failed "
                            "cursor_key=%s capture_instance=%s exception=%s: %s",
                            self.cursor_key,
                            capture_instance,
                            type(invalidate_exc).__name__,
                            invalidate_exc,
                        )
        except Exception as exc:
            logger.debug("sp_cdc_scan skipped: %s", exc)

    def _await_capture_agent_scan(self, budget_sec: float) -> bool:
        """True once the Agent capture job has run a scan that began after now.

        A scan started before a commit can miss it, so one scan ending after
        ``t0`` is not proof. Scans of a database run one after another: a
        second scan end after the first one past ``t0`` began after ``t0`` and
        read every transaction committed before it.
        """
        deadline = time.monotonic() + budget_sec
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT GETDATE()")
                    t0 = cur.fetchone()[0]
                    first_end = None
                    while True:
                        cur.execute(
                            "SELECT MAX(end_time) FROM sys.dm_cdc_log_scan_sessions "
                            "WHERE session_id > 0"
                        )
                        row = cur.fetchone()
                        last_end = row[0] if row else None
                        if last_end is not None and last_end > t0:
                            if first_end is None:
                                first_end = last_end
                            elif last_end > first_end:
                                return True
                        if time.monotonic() >= deadline:
                            return False
                        time.sleep(1.0)
        except Exception as exc:  # noqa: BLE001 - unknown scan state is not caught up
            logger.debug("capture-agent scan wait failed: %s", exc)
            return False

    def capture_head_position(self) -> str | None:
        self.force_cdc_scan()
        if self.capture_harvest_refused() == CAPTURE_AGENT_OWNS_LOG_READER:
            caught_up = self._await_capture_agent_scan(_capture_wait_budget_sec())
            self._harvest_refused = None if caught_up else CAPTURE_AGENT_LAGGING
        with self._conn() as conn:
            with conn.cursor() as cur:
                max_lsn = self._max_lsn(cur)
        if not max_lsn:
            return None
        return f"{str(max_lsn).lower().removeprefix('0x').zfill(20)}.c"

    def capture_harvest_refused(self) -> str | None:
        """Why this reader could not harvest the log itself, else None.

        Without sp_cdc_scan the capture head is only what the SQL Server Agent
        capture job has harvested, so a committed change it has not harvested
        yet is invisible to CDC (D252: a read-only login, or a privileged one
        while the capture job owns the log reader and lags).
        """
        return getattr(self, "_harvest_refused", None)

    def capture_reader_position(self) -> str | None:
        poll_to_lsn = str(getattr(self, "_last_completed_poll_to_lsn", "") or "")
        if not poll_to_lsn:
            return None
        return f"{poll_to_lsn.lower().removeprefix('0x').zfill(20)}.c"

    def is_available(self) -> bool:
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT is_cdc_enabled FROM sys.databases WHERE database_id = DB_ID()"
                    )
                    row = cur.fetchone()
                    if not row or not row[0]:
                        return False
                    self._resolve_all_captures(cur)
                    for t in self.tables:
                        cur.execute(
                            """
                            SELECT 1 FROM cdc.change_tables ct
                            JOIN sys.tables t ON t.object_id = ct.source_object_id
                            JOIN sys.schemas s ON s.schema_id = t.schema_id
                            WHERE t.name = %s AND s.name = %s
                            """,
                            (t, self.schema),
                        )
                        if cur.fetchone() is None:
                            return False
                    return True
        except CdcLsnGapError:
            raise
        except Exception as exc:
            _raise_if_connection_lost(
                exc, table=f"{self.schema}.{self.table}", cursor_key=self.cursor_key
            )
            logger.debug("SQL Server native CDC unavailable: %s", exc)
            return False

    def _max_lsn(self, cur) -> str:
        cur.execute("SELECT sys.fn_cdc_get_max_lsn()")
        row = cur.fetchone()
        if not row or row[0] is None:
            return ""
        return _lsn_to_hex(row[0])

    def _min_lsn(self, cur) -> str:
        return self._min_lsn_for(cur, self.capture_instance)

    def _capture_start_lsn_for(self, cur, capture_instance: str) -> str:
        cur.execute(
            "SELECT ct.start_lsn FROM cdc.change_tables ct "
            "WHERE ct.capture_instance = %s",
            (capture_instance,),
        )
        row = cur.fetchone()
        if not row or row[0] is None:
            return ""
        return _lsn_to_hex(row[0])

    def _decrement_lsn_for(self, cur, lsn: str) -> str:
        cur.execute("SELECT sys.fn_cdc_decrement_lsn(%s)", (_hex_to_lsn(lsn),))
        row = cur.fetchone()
        if not row or row[0] is None:
            raise CdcLsnGapError(
                f"SQL Server CDC could not calculate the LSN before {lsn!r} "
                "while draining a capture-instance switch; re-snapshot before "
                "resuming.",
                resume_lsn=self.start_lsn,
                min_lsn=lsn,
                cursor_key=self.cursor_key,
            )
        return _lsn_to_hex(row[0])

    def _snapshot_handoff_lsn(
        self,
        cur,
        capture: str = "",
        *,
        database_max_lsn: str | None = None,
    ) -> str:
        """Return a handoff at or beyond the database and capture floors.

        Taken before the dump reads a row: every commit at or below it is in the
        snapshot, so streaming starts there and never replays older images.
        """
        cap = capture or self.capture_instance
        max_lsn = (
            self._max_lsn(cur)
            if database_max_lsn is None
            else database_max_lsn
        )
        log_end_lsn = self._database_log_end_lsn(cur)
        if log_end_lsn and (
            not max_lsn or compare_mssql_hex_lsn(log_end_lsn, max_lsn) > 0
        ):
            max_lsn = log_end_lsn
        start_lsn = self._capture_start_lsn_for(cur, cap) if cap else ""
        min_lsn = self._min_lsn_for(cur, cap) if cap else ""
        handoff_lsn = start_lsn
        if min_lsn and (
            not handoff_lsn
            or compare_mssql_hex_lsn(min_lsn, handoff_lsn) > 0
        ):
            handoff_lsn = min_lsn
        if max_lsn and (
            not handoff_lsn
            or compare_mssql_hex_lsn(max_lsn, handoff_lsn) > 0
        ):
            handoff_lsn = max_lsn
        logger.debug(
            "SQL Server CDC snapshot handoff capture_instance=%s db_max_lsn=%s "
            "start_lsn=%s min_lsn=%s handoff_lsn=%s",
            cap,
            max_lsn,
            start_lsn,
            min_lsn,
            handoff_lsn,
        )
        return handoff_lsn

    def _database_log_end_lsn(self, cur) -> str:
        """Last LSN the database log has written, harvested by capture or not.

        ``fn_cdc_get_max_lsn`` only reaches what the capture agent has scanned,
        so with a lagging agent it sits below commits a snapshot already reads
        and those replay over newer snapshot rows (D254). Empty when the server
        refuses ``sys.dm_db_log_stats`` (pre-2016 SP2 or no VIEW DATABASE STATE).
        """
        try:
            cur.execute("SELECT log_end_lsn FROM sys.dm_db_log_stats(DB_ID())")
            row = cur.fetchone()
        except Exception as exc:  # noqa: BLE001 - optional DMV, caller falls back
            logger.warning(
                "SQL Server CDC snapshot handoff cannot read the database log end "
                "LSN (%s); using the capture agent's max LSN, so changes the agent "
                "has not harvested yet may replay over the snapshot",
                type(exc).__name__,
            )
            return ""
        return _log_stats_lsn_to_hex(row[0]) if row and row[0] else ""

    def _min_lsn_for(self, cur, capture_instance: str) -> str:
        cur.execute("SELECT sys.fn_cdc_get_min_lsn(%s)", (capture_instance,))
        row = cur.fetchone()
        if not row or row[0] is None:
            return ""
        return _lsn_to_hex(row[0])

    def _token_table_label(self) -> str:
        if self._shared:
            return ",".join(self.tables)
        return self.table

    def _token(
        self,
        *,
        lsn: str,
        phase: str,
        offset: int = 0,
        seqval: str = "",
        table: str | None = None,
        capture_instance: str | None = None,
        last_pk: str = "",
    ) -> str:
        token_lsn = str(lsn or "").strip()
        if token_lsn.isdigit():
            token_lsn = f"0x{token_lsn}"
        return encode_mssql_cdc_token(
            token_lsn,
            table=table or self._token_table_label(),
            phase=phase,
            offset=offset,
            seqval=seqval or None,
            capture_instance=capture_instance
            if capture_instance is not None
            else ("" if self._shared else self.capture_instance),
            capture_instances=self._captures if self._shared else None,
            last_pk=last_pk if phase == "snapshot" else "",
        )

    def snapshot(self) -> Iterator[ChangeBatch]:
        """Initial dump + LSN handoff (Debezium initial snapshot)."""
        self._acquire_cdc_lease()
        if self._shared:
            yield from self._snapshot_shared()
            return
        offset = int(self.snapshot_offset or 0)
        last_pk = self.snapshot_last_pk if self.phase == "snapshot" else ""
        # Keep the original consistent-point LSN on mid-dump resume.
        handoff = self.start_lsn if (self.phase == "snapshot" and self.start_lsn) else ""
        with self._conn() as conn:
            with conn.cursor() as cur:
                self._resolve_capture_instance(cur)
                if not handoff:
                    handoff = self._snapshot_handoff_lsn(cur)
                self._maybe_record_capture_schema(cur, offset=handoff)
                yield from self._iter_snapshot_table(
                    cur,
                    self.table,
                    handoff=handoff,
                    offset=offset,
                    last_pk=last_pk,
                    ack_barrier=False,
                )
        self.start_lsn = handoff
        self.start_seqval = ""
        # Nothing at the handoff LSN has been streamed yet.
        self._resume_inclusive = True
        self.phase = "streaming"
        self.snapshot_offset = 0
        self.snapshot_last_pk = ""
        self.resume_token = self._token(lsn=self.start_lsn, phase="streaming")
        yield ChangeBatch(
            resume_token=self.resume_token,
            table=self.table,
        )

    def _snapshot_shared(self) -> Iterator[ChangeBatch]:
        """Multi-table initial dump under one LSN handoff (at-least-once)."""
        resume_table = self.snapshot_table if self.phase == "snapshot" else ""
        resume_last_pk = self.snapshot_last_pk if self.phase == "snapshot" else ""
        resume_offset = self.snapshot_offset if self.phase == "snapshot" else 0
        # Shared streaming tokens label table as a comma list — not a resume key.
        if resume_table and "," in resume_table:
            resume_table = ""
            resume_last_pk = ""
            resume_offset = 0
        tables = list(self.tables)
        if resume_table in tables:
            tables = tables[tables.index(resume_table) :]
        handoff = self.start_lsn if (self.phase == "snapshot" and self.start_lsn) else ""
        with self._conn() as conn:
            with conn.cursor() as cur:
                self._resolve_all_captures(cur)
                if not handoff:
                    database_max_lsn = self._max_lsn(cur)
                    handoff = database_max_lsn
                    for t in self.tables:
                        cap = self._captures.get(t, "")
                        if cap:
                            candidate = self._snapshot_handoff_lsn(
                                cur,
                                cap,
                                database_max_lsn=database_max_lsn,
                            )
                            if candidate and (
                                not handoff
                                or compare_mssql_hex_lsn(handoff, candidate) < 0
                            ):
                                handoff = candidate
                for table_name in tables:
                    cap = self._captures.get(table_name, "")
                    if cap:
                        prev_cap = self.capture_instance
                        self.capture_instance = cap
                        try:
                            self._maybe_record_capture_schema(cur, offset=handoff)
                        finally:
                            self.capture_instance = prev_cap
                    table_last_pk = resume_last_pk if table_name == resume_table else ""
                    table_offset = resume_offset if table_name == resume_table else 0
                    yield from self._iter_snapshot_table(
                        cur,
                        table_name,
                        handoff=handoff,
                        offset=table_offset,
                        last_pk=table_last_pk,
                        ack_barrier=False,
                    )
        self.start_lsn = handoff
        self.start_seqval = ""
        # Nothing at the handoff LSN has been streamed yet.
        self._resume_inclusive = True
        self.phase = "streaming"
        self.snapshot_offset = 0
        self.snapshot_last_pk = ""
        self.resume_token = self._token(lsn=self.start_lsn, phase="streaming")
        yield ChangeBatch(
            resume_token=self.resume_token,
            ack_barrier=True,
        )

    def _iter_snapshot_table(
        self,
        cur: Any,
        table_name: str,
        *,
        handoff: str,
        offset: int,
        last_pk: str,
        ack_barrier: bool,
    ) -> Iterator[ChangeBatch]:
        """Page one capture table: held scan, PK-seek, or legacy OFFSET."""
        from connectors.sql_snapshot_scan import fetch_scan_page
        from services.cdc_snapshot_resume import (
            classify_snapshot_resume,
            last_pk_from_ordered_records,
            quoted_pk_columns,
            snapshot_keyset_sql,
        )
        from services.cdc_snapshot_window import _pk_columns

        pk_cols = _pk_columns(self.primary_keys.get(table_name, self.primary_key))
        quoted = quoted_pk_columns(pk_cols, "[")
        qualified = _qualified_ref(self.schema, table_name)
        mode = classify_snapshot_resume(last_pk=last_pk, offset=offset)
        order_sql = ", ".join(quoted)
        from connectors.sqlserver_tick import driver_select_list

        select_list = driver_select_list(cur, qualified)  # pymssql: keep DATETIME2(7)
        if mode == "scan":
            cur.execute(
                f"SELECT {select_list} FROM {qualified} ORDER BY {order_sql}"  # nosec B608
            )
        while True:
            if mode == "scan":
                rows = fetch_scan_page(cur, self.batch_size)
            elif mode == "keyset":
                sql, params = snapshot_keyset_sql(
                    table_ref=qualified,
                    quoted_pk_columns=quoted,
                    last_pk=last_pk,
                    limit=self.batch_size,
                    dialect="sqlserver",
                    select_list=select_list,
                )
                cur.execute(sql, params)
                rows = cur.fetchall() or []
            else:
                cur.execute(
                    f"""
                    SELECT {select_list}
                    FROM {qualified}
                    ORDER BY {order_sql}
                    OFFSET %s ROWS FETCH NEXT %s ROWS ONLY
                    """,  # nosec B608
                    (offset, self.batch_size),
                )
                rows = cur.fetchall() or []
            cols = [d[0] for d in (cur.description or [])]
            if not rows:
                break
            records = [
                {
                    cols[i]: _sqlserver_native_wire_value(row[i])
                    for i in range(len(cols))
                }
                for row in rows
            ]
            offset += len(rows)
            last_pk = last_pk_from_ordered_records(records, pk_cols)
            self.snapshot_offset = offset
            self.snapshot_last_pk = last_pk
            self._last_event_at = datetime.now(timezone.utc)
            yield ChangeBatch(
                inserts=records,
                resume_token=self._token(
                    lsn=handoff,
                    phase="snapshot",
                    offset=offset,
                    table=table_name,
                    last_pk=last_pk,
                ),
                table=table_name,
                ack_barrier=ack_barrier,
            )
            if len(rows) < self.batch_size:
                break

    def _fetch_incremental_chunk(self, sig: Any) -> tuple[list[dict[str, Any]], str | None, bool]:
        """PK-ordered chunk for signal-driven incremental snapshots."""
        from services.cdc_snapshot_filter import signal_filter_sql
        from connectors.sql_identifiers import require_safe_identifier

        from services.cdc_snapshot_resume import (
            last_pk_from_ordered_records,
            quoted_pk_columns,
            snapshot_keyset_sql,
        )
        from services.cdc_snapshot_window import _pk_columns

        pk_name = require_safe_identifier(sig.primary_key or self.primary_key, preserve_case=True)
        pk_cols = _pk_columns(sig.primary_key or self.primary_key or pk_name)
        quoted = quoted_pk_columns(pk_cols, "[")
        # Shared readers bind self.table to tables[0]; read the signal's table.
        sig_table = (getattr(sig, "table", "") or "").strip() or self.table
        qualified = _qualified_ref(self.schema, sig_table)
        limit = int(sig.chunk_size or self.batch_size)
        last_pk = sig.last_pk or ""
        with self._conn() as conn:
            with conn.cursor() as cur:
                # Optional operator filter (Debezium additional-conditions);
                # binds only, compiled from the structured spec on the signal.
                filter_sql, filter_params = signal_filter_sql(sig, dialect="sqlserver", quote_char="[")
                sql, params = snapshot_keyset_sql(
                    table_ref=qualified,
                    quoted_pk_columns=quoted,
                    last_pk=last_pk,
                    limit=limit,
                    dialect="sqlserver",
                    filter_sql=filter_sql,
                    filter_params=filter_params,
                )
                if params:
                    cur.execute(sql, params)
                else:
                    cur.execute(sql)
                cols = [d[0] for d in (cur.description or [])]
                rows = cur.fetchall() or []
        records = [
            {
                cols[i]: _sqlserver_native_wire_value(row[i])
                for i in range(len(cols))
            }
            for row in rows
        ]
        new_last = last_pk_from_ordered_records(records, pk_cols) or last_pk
        done = len(records) < limit
        return records, str(new_last) if new_last is not None else last_pk, done

    def _peek_stream_events_during_chunk(self, sig: Any) -> list[dict[str, Any]]:
        """Non-acking CDC LSN peek for DDD-3 stream-wins during incremental snapshot."""
        events: list[dict[str, Any]] = []
        if not self.start_lsn:
            return events
        fn = self._changes_tvf()
        peek_limit = min(int(sig.chunk_size or self.batch_size), 200)
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    max_lsn = self._max_lsn(cur)
                    if not max_lsn or max_lsn == self.start_lsn:
                        return events
                    sql = (
                        f"""
                        SELECT TOP ({peek_limit}) *
                        FROM {fn}(%s, %s, %s)
                        ORDER BY __$start_lsn, __$seqval
                        """  # nosec: B608 — fn validated by _changes_tvf_for and peek_limit is an int
                    )
                    cur.execute(
                        sql,
                        (
                            _hex_to_lsn(self.start_lsn),
                            _hex_to_lsn(max_lsn),
                            self._row_filter_sql_arg(),
                        ),
                    )
                    cols = [d[0] for d in (cur.description or [])]
                    raw = [
                        {cols[i]: row[i] for i in range(len(cols))}
                        for row in (cur.fetchall() or [])
                    ]
                    inserts, updates, deletes = classify_mssql_cdc_rows(
                        raw, primary_key=self.primary_key, row_filter=self.row_filter
                    )
                    for row in inserts:
                        events.append({"op": "c", "row": row})
                    for row in updates:
                        events.append({"op": "u", "row": row})
                    for pk in deletes:
                        events.append(
                            {"op": "d", "pk": pk, "row": {self.primary_key: pk}}
                        )
        except Exception:
            return events
        return events

    @staticmethod
    def _after_cursor(
        rows: list[tuple],
        cols: list[str],
        *,
        from_lsn_hex: str,
        from_seqval_hex: str,
        inclusive: bool = False,
    ) -> list[tuple]:
        """Drop rows at or before the inclusive ``(lsn, seqval)`` cursor.

        ``fn_cdc_get_all_changes`` takes an **inclusive** ``@from_lsn``. Without
        this filter a resume that stopped mid-LSN re-fetches the same prefix
        forever — the exact livelock a bulk UPDATE larger than ``batch_size``
        used to trigger. Seqval is the capture instance's intra-LSN total order.

        ``inclusive`` keeps rows at ``from_lsn`` when that LSN has not been read
        yet (snapshot handoff). Without it the handoff LSN looks fully consumed
        and every change committed during the snapshot is dropped.
        """
        if not rows or not from_lsn_hex:
            return rows
        try:
            lsn_idx = cols.index("__$start_lsn")
        except ValueError:
            return rows
        try:
            seq_idx = cols.index("__$seqval")
        except ValueError:
            seq_idx = -1
        from_lsn = _hex_to_lsn(from_lsn_hex)
        from_seq = _hex_to_lsn(from_seqval_hex) if from_seqval_hex else b""
        out: list[tuple] = []
        for row in rows:
            row_lsn = row[lsn_idx]
            if isinstance(row_lsn, (bytes, bytearray)):
                row_lsn_b = bytes(row_lsn)
            else:
                row_lsn_b = _hex_to_lsn(_lsn_to_hex(row_lsn))
            if row_lsn_b < from_lsn:
                continue
            if row_lsn_b > from_lsn:
                out.append(row)
                continue
            # Same LSN — require seqval strictly greater than the cursor.
            if seq_idx < 0 or not from_seq:
                if inclusive:
                    # start_lsn is unread (snapshot handoff): keep its rows.
                    out.append(row)
                continue
            row_seq = row[seq_idx]
            if isinstance(row_seq, (bytes, bytearray)):
                row_seq_b = bytes(row_seq)
            else:
                row_seq_b = _hex_to_lsn(_lsn_to_hex(row_seq))
            if row_seq_b > from_seq:
                out.append(row)
        return out

    @staticmethod
    def _truncate_at_lsn_boundary(
        rows: list[tuple],
        cols: list[str],
        batch_size: int,
    ) -> tuple[list[tuple], str, str]:
        """Take up to ``batch_size`` rows; resume via ``(lsn, seqval)``.

        Returns (rows_to_apply, next_lsn_hex, next_seqval_hex).

        Transactions stay atomic by default: when the batch boundary lands
        inside an LSN group, the partial group is dropped and re-read whole on
        the next poll. The one exception is a transaction larger than
        ``batch_size`` — dropping that group would leave nothing to apply and
        livelock the stream, so it is split on ``(lsn, seqval)``. The split is
        safe because the next poll filters with ``_after_cursor`` and writers
        guard redelivery via ``_df_lsn`` in ``cdc_effectively_once``.
        """
        if not rows:
            return [], "", ""
        try:
            lsn_idx = cols.index("__$start_lsn")
        except ValueError:
            last = rows[-1]
            return rows, _lsn_to_hex(last[0] if last else ""), ""
        try:
            seq_idx = cols.index("__$seqval")
        except ValueError:
            seq_idx = -1

        keep = list(rows[:batch_size])
        if len(rows) > batch_size:
            boundary = _lsn_to_hex(keep[-1][lsn_idx])
            if _lsn_to_hex(rows[batch_size][lsn_idx]) == boundary:
                # Boundary LSN group is incomplete — prefer re-reading it whole.
                trimmed = [r for r in keep if _lsn_to_hex(r[lsn_idx]) != boundary]
                if trimmed:
                    keep = trimmed
                # Empty trim means this single transaction exceeds batch_size;
                # keep the partial group rather than stalling forever.
        last = keep[-1]
        return (
            keep,
            _lsn_to_hex(last[lsn_idx]),
            _lsn_to_hex(last[seq_idx]) if seq_idx >= 0 else "",
        )

    def poll(self) -> Iterator[ChangeBatch]:
        if self.phase != "streaming" or not self.start_lsn:
            yield from self._poll_once()
            return
        try:
            yield from _retry_sqlserver_poll(
                lambda: self._poll_once(),
                component="SQL Server CDC",
                cursor_key=self.cursor_key,
                table=f"{self.schema}.{self.table}",
                capture_instance=self.capture_instance,
            )
        except SqlServerCdcReadError:
            raise
        except Exception as exc:
            if is_connection_lost(exc):
                read_error = SqlServerCdcReadError(
                    exc,
                    capture_instance=self.capture_instance,
                    table=f"{self.schema}.{self.table}",
                    cursor_key=self.cursor_key,
                )
                raise read_error from exc
            raise

    def _poll_once(self) -> Iterator[ChangeBatch]:
        self._acquire_cdc_lease()
        if self.phase != "streaming" or not self.start_lsn:
            yield from self.snapshot()
            return

        if self._shared:
            yield from self._poll_shared_multi()
            return

        inserts: list[dict[str, Any]] = []
        updates: list[dict[str, Any]] = []
        deletes: list[str] = []
        lsn_groups: list[
            tuple[str, str, list[dict[str, Any]], list[dict[str, Any]], list[str]]
        ] = []
        #: Deletes with no key per LSN group, parked with their image (C2).
        unkeyed_by_lsn: dict[str, list[dict[str, Any]]] = {}
        max_lsn = ""
        poll_to_lsn = ""
        window_complete = False
        switch_boundary: tuple[str, str, str] | None = None
        capture_switched = False
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    capture = self._resolve_capture_instance(cur)
                    if self.table in self._capture_start_waiting:
                        yield ChangeBatch(
                            resume_token=self._token(
                                lsn=self.start_lsn,
                                phase="streaming",
                                seqval=self.start_seqval,
                            ),
                            table=self.table,
                        )
                        return
                    if not self._capture_instance_exists(cur, capture):
                        pending = self._pending_capture_switches.get(self.table)
                        raise self._missing_capture_error(
                            self.table,
                            capture,
                            next_capture_instance=pending[0] if pending else "",
                            next_start_lsn=pending[1] if pending else "",
                        )
                    self._maybe_record_capture_schema(cur, offset=self.start_lsn)
                    min_lsn = self._min_lsn(cur)
                    if min_lsn:
                        assert_resume_lsn_in_retention(
                            self.start_lsn,
                            min_lsn,
                            cursor_key=self.cursor_key,
                        )
                    max_lsn = self._max_lsn(cur)
                    poll_to_lsn = max_lsn
                    pending_switch = self._pending_capture_switches.get(self.table)
                    if pending_switch and max_lsn:
                        new_capture, new_start_lsn = pending_switch
                        switch_ceiling = self._decrement_lsn_for(cur, new_start_lsn)
                        switch_boundary = (
                            new_capture,
                            new_start_lsn,
                            switch_ceiling,
                        )
                        if compare_mssql_hex_lsn(max_lsn, switch_ceiling) > 0:
                            poll_to_lsn = switch_ceiling
                    if not min_lsn:
                        logger.debug(
                            "SQL Server CDC capture min_lsn unavailable; emitting "
                            "heartbeat without advancing (capture_instance=%s "
                            "resume_lsn=%s db_max_lsn=%s min_lsn=%s)",
                            self.capture_instance,
                            self.start_lsn,
                            max_lsn,
                            min_lsn,
                        )
                        yield ChangeBatch(
                            resume_token=self._token(
                                lsn=self.start_lsn,
                                phase="streaming",
                                seqval=self.start_seqval,
                            ),
                            table=self.table,
                        )
                        return
                    if not max_lsn or compare_mssql_hex_lsn(
                        max_lsn, self.start_lsn
                    ) < 0:
                        logger.debug(
                            "SQL Server CDC database max_lsn is behind resume; "
                            "emitting heartbeat without advancing "
                            "(capture_instance=%s resume_lsn=%s db_max_lsn=%s "
                            "min_lsn=%s)",
                            self.capture_instance,
                            self.start_lsn,
                            max_lsn,
                            min_lsn,
                        )
                        yield ChangeBatch(
                            resume_token=self._token(
                                lsn=self.start_lsn,
                                phase="streaming",
                                seqval=self.start_seqval,
                            ),
                            table=self.table,
                        )
                        return
                    # A mid-LSN seqval cursor — or an unread handoff LSN — still
                    # has rows at start_lsn even when max_lsn has not advanced.
                    if (
                        compare_mssql_hex_lsn(max_lsn, self.start_lsn) == 0
                        and not self.start_seqval
                        and not self._resume_inclusive
                        and not switch_boundary
                    ):
                        yield ChangeBatch(
                            resume_token=self._token(
                                lsn=self.start_lsn,
                                phase="streaming",
                                seqval=self.start_seqval,
                            ),
                            table=self.table,
                        )
                        return
                    from services.cdc_incremental_runner import (
                        interleave_incremental_snapshot,
                    )

                    yield from interleave_incremental_snapshot(
                        self.source_key,
                        table=self.table,
                        fetch_chunk=self._fetch_incremental_chunk,
                        stream_events_during_chunk=self._peek_stream_events_during_chunk,
                        max_chunks_per_poll=1,
                        dest_resume=self.resume_token,
                    )
                    fn = self._changes_tvf()
                    # from_lsn is INCLUSIVE per Microsoft docs. We over-fetch
                    # and drop rows at/before (start_lsn, start_seqval) so a
                    # mid-LSN resume does not re-emit the already-acked prefix.
                    sql = (
                        f"""
                        SELECT TOP ({self.batch_size + 1}) *
                        FROM {fn}(%s, %s, %s)
                        ORDER BY __$start_lsn, __$seqval
                        """  # nosec: B608 — fn validated by _changes_tvf_for and batch_size is an int
                    )
                    cur.execute(
                        sql,
                        (
                            _hex_to_lsn(self.start_lsn),
                            _hex_to_lsn(poll_to_lsn),
                            self._row_filter_sql_arg(),
                        ),
                    )
                    cols = [d[0] for d in (cur.description or [])]
                    fetched_rows = list(cur.fetchall() or [])
                    window_complete = len(fetched_rows) < self.batch_size + 1
                    raw_rows = self._after_cursor(
                        fetched_rows,
                        cols,
                        from_lsn_hex=self.start_lsn,
                        from_seqval_hex=self.start_seqval,
                        inclusive=self._resume_inclusive,
                    )
                    rows, _, _ = self._truncate_at_lsn_boundary(
                        raw_rows, cols, self.batch_size
                    )
                    if rows:
                        lsn_idx = cols.index("__$start_lsn")
                        seq_idx = (
                            cols.index("__$seqval") if "__$seqval" in cols else -1
                        )
                        for group_lsn, grouped_rows in groupby(
                            rows,
                            key=lambda row: _lsn_to_hex(row[lsn_idx]),
                        ):
                            row_group = list(grouped_rows)
                            group_seq = (
                                _lsn_to_hex(row_group[-1][seq_idx])
                                if seq_idx >= 0
                                else ""
                            )
                            records = [
                                {cols[i]: row[i] for i in range(len(cols))}
                                for row in row_group
                            ]
                            group_unkeyed: list[dict[str, Any]] = []
                            group_inserts, group_updates, group_deletes = (
                                classify_mssql_cdc_rows(
                                    records,
                                    primary_key=self.primary_key,
                                    row_filter=self.row_filter,
                                    parked=group_unkeyed,
                                    table=self.table,
                                )
                            )
                            if group_unkeyed:
                                unkeyed_by_lsn.setdefault(group_lsn, []).extend(group_unkeyed)
                            if group_inserts or group_updates or group_deletes or group_unkeyed:
                                self._last_event_at = datetime.now(timezone.utc)
                            lsn_groups.append(
                                (
                                    group_lsn,
                                    group_seq,
                                    group_inserts,
                                    group_updates,
                                    group_deletes,
                                )
                            )
                    if (
                        not raw_rows
                        and switch_boundary
                        and compare_mssql_hex_lsn(poll_to_lsn, switch_boundary[2]) == 0
                        and compare_mssql_hex_lsn(max_lsn, switch_boundary[2]) >= 0
                    ):
                        old_capture = self.capture_instance
                        self.start_lsn = switch_boundary[1]
                        self.start_seqval = ""
                        self._resume_inclusive = True
                        self._switch_capture_instance(
                            cur,
                            table=self.table,
                            old_capture=old_capture,
                            new_capture=switch_boundary[0],
                            switch_lsn=switch_boundary[1],
                        )
                        capture_switched = True
        except CdcLsnGapError:
            raise
        except Exception as exc:
            read_error = SqlServerCdcReadError(
                exc,
                capture_instance=self.capture_instance,
                table=f"{self.schema}.{self.table}",
                cursor_key=self.cursor_key,
            )
            logger.error("%s", read_error)
            raise read_error from exc

        if poll_to_lsn and window_complete and not capture_switched:
            self._last_completed_poll_to_lsn = poll_to_lsn

        if lsn_groups:
            for group_lsn, group_seq, inserts, updates, deletes in lsn_groups:
                self.start_lsn = group_lsn
                self.start_seqval = group_seq
                self._resume_inclusive = False
                yield ChangeBatch(
                    inserts=inserts,
                    updates=updates,
                    deletes=deletes,
                    resume_token=self._token(
                        lsn=group_lsn, phase="streaming", seqval=group_seq
                    ),
                    table=self.table,
                    unkeyed_deletes=unkeyed_by_lsn.pop(group_lsn, []),
                )
            return

        if capture_switched:
            yield ChangeBatch(
                resume_token=self._token(
                    lsn=self.start_lsn, phase="streaming", seqval=self.start_seqval
                ),
                table=self.table,
            )
            return

        if poll_to_lsn:
            self.start_lsn = poll_to_lsn
            self._resume_inclusive = False
        token = self._token(
            lsn=self.start_lsn, phase="streaming", seqval=self.start_seqval
        )
        yield ChangeBatch(resume_token=token, table=self.table)

    def _poll_shared_multi(self) -> Iterator[ChangeBatch]:
        """Merge LSN-ordered changes across capture instances; demux by table.

        Same commit LSN can touch multiple tables — group by ``__$start_lsn``,
        then emit one :class:`ChangeBatch` per touched table with shared
        ``ack_barrier`` on the last (at-least-once upsert).
        """
        from itertools import groupby

        from services.cdc_multi_table import MultiTableTransactionBuffer

        tagged: list[tuple[str, str, str, dict[str, Any]]] = []
        max_lsn = ""
        failed_table = self.table
        failed_capture_instance = ""
        missing_min_captures: list[str] = []
        poll_to_lsn = ""
        window_complete = False
        switch_boundary: tuple[str, str, str, str] | None = None
        capture_switched = False
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    self._resolve_all_captures(cur)
                    if self._capture_start_waiting:
                        yield ChangeBatch(
                            resume_token=self._token(
                                lsn=self.start_lsn,
                                phase="streaming",
                                seqval=self.start_seqval,
                            ),
                            ack_barrier=True,
                        )
                        return
                    for table_name in self.tables:
                        capture = self._captures.get(table_name) or ""
                        failed_table = table_name
                        failed_capture_instance = capture
                        if not self._capture_instance_exists(cur, capture):
                            pending = self._pending_capture_switches.get(table_name)
                            raise self._missing_capture_error(
                                table_name,
                                capture,
                                next_capture_instance=pending[0] if pending else "",
                                next_start_lsn=pending[1] if pending else "",
                            )
                    # Shared reader: any capture's min_lsn past resume is a gap.
                    for cap in (self._captures or {}).values():
                        if cap:
                            min_lsn = self._min_lsn_for(cur, cap)
                            if not min_lsn:
                                missing_min_captures.append(cap)
                                continue
                            assert_resume_lsn_in_retention(
                                self.start_lsn,
                                min_lsn,
                                cursor_key=self.cursor_key,
                            )
                    max_lsn = self._max_lsn(cur)
                    poll_to_lsn = max_lsn
                    for table_name in self.tables:
                        pending = self._pending_capture_switches.get(table_name)
                        if not pending:
                            continue
                        new_capture, new_start_lsn = pending
                        if (
                            switch_boundary is None
                            or compare_mssql_hex_lsn(
                                new_start_lsn, switch_boundary[2]
                            )
                            < 0
                        ):
                            switch_boundary = (
                                table_name,
                                new_capture,
                                new_start_lsn,
                                "",
                            )
                    if switch_boundary and max_lsn:
                        switch_ceiling = self._decrement_lsn_for(
                            cur, switch_boundary[2]
                        )
                        switch_boundary = (
                            switch_boundary[0],
                            switch_boundary[1],
                            switch_boundary[2],
                            switch_ceiling,
                        )
                        if compare_mssql_hex_lsn(max_lsn, switch_ceiling) > 0:
                            poll_to_lsn = switch_ceiling
                    if missing_min_captures:
                        logger.debug(
                            "SQL Server shared CDC capture min_lsn unavailable; "
                            "emitting heartbeat without advancing "
                            "(captures=%s resume_lsn=%s db_max_lsn=%s)",
                            missing_min_captures,
                            self.start_lsn,
                            max_lsn,
                        )
                        yield ChangeBatch(
                            resume_token=self._token(
                                lsn=self.start_lsn,
                                phase="streaming",
                                seqval=self.start_seqval,
                            ),
                            ack_barrier=True,
                        )
                        return
                    if not max_lsn or compare_mssql_hex_lsn(
                        max_lsn, self.start_lsn
                    ) < 0:
                        logger.debug(
                            "SQL Server shared CDC database max_lsn is behind "
                            "resume; emitting heartbeat without advancing "
                            "(resume_lsn=%s db_max_lsn=%s)",
                            self.start_lsn,
                            max_lsn,
                        )
                        yield ChangeBatch(
                            resume_token=self._token(
                                lsn=self.start_lsn,
                                phase="streaming",
                                seqval=self.start_seqval,
                            ),
                            ack_barrier=True,
                        )
                        return
                    if (
                        compare_mssql_hex_lsn(max_lsn, self.start_lsn) == 0
                        and not self.start_seqval
                        and not self._resume_inclusive
                        and not switch_boundary
                    ):
                        yield ChangeBatch(
                            resume_token=self._token(
                                lsn=self.start_lsn,
                                phase="streaming",
                                seqval=self.start_seqval,
                            ),
                            ack_barrier=True,
                        )
                        return
                    # Per-table look-ahead so merge can form complete LSN groups.
                    per_limit = max(self.batch_size + 1, 64)
                    from_lsn = _hex_to_lsn(self.start_lsn)
                    to_lsn = _hex_to_lsn(poll_to_lsn)
                    filter_arg = self._row_filter_sql_arg()
                    window_complete = True
                    for table_name in self.tables:
                        failed_table = table_name
                        cap = self._captures.get(table_name) or ""
                        if not cap:
                            window_complete = False
                            continue
                        failed_capture_instance = cap
                        fn = self._changes_tvf_for(cap)
                        sql = (
                            f"""
                            SELECT TOP ({per_limit}) *
                            FROM {fn}(%s, %s, %s)
                            ORDER BY __$start_lsn, __$seqval
                            """  # nosec: B608 — fn validated by _changes_tvf_for and per_limit is an int
                        )
                        cur.execute(sql, (from_lsn, to_lsn, filter_arg))
                        cols = [d[0] for d in (cur.description or [])]
                        fetched_rows = cur.fetchall() or []
                        if len(fetched_rows) >= per_limit:
                            window_complete = False
                        for row in fetched_rows:
                            rec = {cols[i]: row[i] for i in range(len(cols))}
                            lsn_h = _lsn_to_hex(rec.get("__$start_lsn"))
                            seq_h = _lsn_to_hex(rec.get("__$seqval"))
                            if not lsn_h:
                                continue
                            # Inclusive from_lsn: skip already-acked (lsn, seqval).
                            if lsn_h < self.start_lsn:
                                continue
                            if lsn_h == self.start_lsn:
                                if self.start_seqval and seq_h <= self.start_seqval:
                                    continue
                                if not self.start_seqval and not self._resume_inclusive:
                                    # LSN already fully consumed by a prior poll.
                                    continue
                            tagged.append((lsn_h, seq_h, table_name, rec))
                    if (
                        not tagged
                        and switch_boundary
                        and compare_mssql_hex_lsn(poll_to_lsn, switch_boundary[3]) == 0
                        and compare_mssql_hex_lsn(max_lsn, switch_boundary[3]) >= 0
                    ):
                        self.start_lsn = switch_boundary[2]
                        self.start_seqval = ""
                        self._resume_inclusive = True
                        for table_name in self.tables:
                            pending = self._pending_capture_switches.get(table_name)
                            if pending and pending[1] == switch_boundary[2]:
                                old_capture = self._captures.get(table_name) or ""
                                self._switch_capture_instance(
                                    cur,
                                    table=table_name,
                                    old_capture=old_capture,
                                    new_capture=pending[0],
                                    switch_lsn=pending[1],
                                )
                        capture_switched = True
        except CdcLsnGapError:
            raise
        except Exception as exc:
            read_error = SqlServerCdcReadError(
                exc,
                capture_instance=failed_capture_instance,
                table=f"{self.schema}.{failed_table}",
                cursor_key=self.cursor_key,
            )
            logger.error("%s", read_error)
            raise read_error from exc

        if poll_to_lsn and window_complete and not capture_switched:
            self._last_completed_poll_to_lsn = poll_to_lsn

        if not tagged:
            if not capture_switched:
                self.start_lsn = poll_to_lsn or self.start_lsn
            yield ChangeBatch(
                resume_token=self._token(
                    lsn=self.start_lsn, phase="streaming", seqval=self.start_seqval
                ),
                ack_barrier=True,
            )
            return

        tagged.sort(key=lambda x: (x[0], x[1], x[2]))
        tagged = self._truncate_tagged_at_lsn_boundary(tagged, self.batch_size)

        buf = MultiTableTransactionBuffer()
        last_lsn = self.start_lsn
        last_seq = self.start_seqval
        emitted = False

        for lsn_h, group_iter in groupby(tagged, key=lambda x: x[0]):
            group = list(group_iter)
            buf.begin(lsn_h, lsn=lsn_h)
            # Classify per table so update before/after pairs stay together.
            by_table: dict[str, list[dict[str, Any]]] = {}
            for _, seq_h, table_name, rec in group:
                by_table.setdefault(table_name, []).append(rec)
                last_seq = seq_h or last_seq
            for table_name, records in by_table.items():
                from services.cdc_snapshot_window import _pk_columns, _pk_value

                pk = self.primary_keys.get(table_name, self.primary_key)
                pk_cols = _pk_columns(pk)
                unkeyed: list[dict[str, Any]] = []
                inserts, updates, deletes = classify_mssql_cdc_rows(
                    records, primary_key=pk, row_filter=self.row_filter,
                    parked=unkeyed, table=table_name,
                )
                # Explicit PK stops the net-effect coalescer guessing from the
                # first non-empty column — that collapse silently drops rows
                # and makes DELETE+INSERT of the same key apply out of order.
                for row in inserts:
                    buf.insert(
                        table_name,
                        row,
                        pk=_pk_value(row, pk_cols) or None,
                        lsn=lsn_h,
                    )
                for row in updates:
                    buf.update(
                        table_name,
                        row,
                        pk=_pk_value(row, pk_cols) or None,
                        lsn=lsn_h,
                    )
                for pk_val in deletes:
                    buf.delete(table_name, pk_val, lsn=lsn_h)
                for parked_rec in unkeyed:
                    buf.delete(table_name, "", lsn=lsn_h, row=parked_rec.get("row"))
            last_lsn = lsn_h
            token = self._token(lsn=last_lsn, phase="streaming", seqval=last_seq)
            for batch in buf.commit(
                lsn=lsn_h, resume_token=token, table_order=self.tables
            ):
                emitted = True
                self._last_event_at = datetime.now(timezone.utc)
                yield batch

        self.start_lsn = last_lsn
        self.start_seqval = last_seq
        if emitted:
            self._resume_inclusive = False
        if not emitted:
            yield ChangeBatch(
                resume_token=self._token(
                    lsn=self.start_lsn, phase="streaming", seqval=self.start_seqval
                ),
                ack_barrier=True,
            )

    @staticmethod
    def _truncate_tagged_at_lsn_boundary(
        tagged: list[tuple[str, str, str, dict[str, Any]]],
        batch_size: int,
    ) -> list[tuple[str, str, str, dict[str, Any]]]:
        """Take up to ``batch_size`` events; resume via ``(lsn, seqval)``.

        Mirrors :meth:`_truncate_at_lsn_boundary`: transactions stay atomic
        unless a single LSN group is larger than ``batch_size``, in which case
        it is split on ``(lsn, seqval)`` so the stream cannot livelock.
        """
        if not tagged or len(tagged) <= batch_size:
            return tagged
        keep = list(tagged[:batch_size])
        boundary = keep[-1][0]
        if tagged[batch_size][0] == boundary:
            trimmed = [t for t in keep if t[0] != boundary]
            if trimmed:
                return trimmed
        return keep

    def ack(self, resume_token: Any = None) -> None:
        if resume_token:
            state = decode_mssql_cdc_token(str(resume_token))
            if state.get("lsn"):
                self.start_lsn = state["lsn"]
            if state.get("seqval") is not None:
                self.start_seqval = str(state.get("seqval") or "")
                if self.start_seqval:
                    self._resume_inclusive = False
            if state.get("capture_instance"):
                self.capture_instance = str(state["capture_instance"])
                self._capture_resolved = True
                if self.table:
                    self._captures[self.table] = self.capture_instance
            for table, capture in (state.get("capture_instances") or {}).items():
                self._captures[str(table)] = str(capture)
            if self._shared:
                self._lease.meta["captures"] = dict(self._captures)

    def lag_seconds(self) -> float | None:
        if self._last_event_at is None:
            return None
        return max(0.0, (datetime.now(timezone.utc) - self._last_event_at).total_seconds())

    def replication_lag_seconds(self) -> float | None:
        return self.lag_seconds()
