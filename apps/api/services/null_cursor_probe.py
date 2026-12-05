"""Probe how many source rows carry a NULL incremental cursor value.

An incremental read bounds the delta with ``WHERE cursor > :watermark`` — and
``NULL > x`` is never true, so every NULL-cursor row is silently absent from
the delta forever (D99). Validate measures the count up front so the gate can
warn (or block under strict validation) and state exactly which rows only ever
arrive through a full refresh.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any

from services.source_duplicate_probe import is_sqlish_source

logger = logging.getLogger(__name__)


#: Longest a plan (any tool call) spends proving the NULL-cursor count, both
#: statements together (D423): the uniqueness scan's step budget
#: (``source_duplicate_probe.DUPLICATE_SCAN_STEP_SECONDS``). Outside a tool
#: call or Validate deadline the probe runs unbounded, as before.
NULL_CURSOR_STEP_SECONDS = 10.0

#: Execute's preflight and REST Validate run under ``deadline_scope`` (120 s
#: by default, ``DATAFLOW_PREFLIGHT_DEADLINE_SECONDS``), not a 45 s tool call.
#: There the probe gets half of what is left, at most 60 s: six times the plan's
#: step, so a large table the plan could not measure is measured before the
#: run, and the other half stays for the remaining gates and the answer. Base
#: let one COUNT use the whole statement budget, so a strict run that would
#: otherwise be refused for want of time keeps most of that room.
NULL_CURSOR_PREFLIGHT_SHARE = 0.5
NULL_CURSOR_PREFLIGHT_CAP_SECONDS = 60.0

#: Status of a probe that did not finish within its step budget: unmeasured.
TIMED_OUT = "timed_out"


@dataclass
class NullCursorProbeResult:
    status: str = "skipped_no_source"
    ran: bool = False
    null_count: int | None = None
    message: str = ""
    cursor_column: str = ""
    db_type: str = ""
    #: False when ``null_count`` is a lower bound: a NULL row was found and the
    #: exact count did not finish within the step budget.
    exact: bool = True


class _NullProbeUnmeasured(RuntimeError):
    """The existence probe did not finish within its step budget."""

    def __init__(self, message: str, *, step: str = "", seconds: float = 0.0) -> None:
        super().__init__(message)
        self.step = step
        self.seconds = seconds


def _probe_budget_seconds() -> float:
    """The probe's step budget here: the plan's 10 s in a tool call, more at Execute."""
    from src.ai.copilot.tool_deadline import current_tool, remaining_seconds

    left = remaining_seconds()
    if left is None or current_tool():
        return NULL_CURSOR_STEP_SECONDS
    share = min(NULL_CURSOR_PREFLIGHT_CAP_SECONDS, NULL_CURSOR_PREFLIGHT_SHARE * left)
    return max(NULL_CURSOR_STEP_SECONDS, share)


def _unmeasured_advice(engine: Any, schema: str | None, table: str, column: str) -> str:
    """What makes the probe answer in time, for this kind of source object."""
    from src.ai.copilot.tool_deadline import bounded_step

    def views() -> set[str]:
        import sqlalchemy as sa

        return {str(v) for v in sa.inspect(engine).get_view_names(schema=schema)}

    seen = bounded_step(f"checking whether source object {table} is a view", views, seconds=3.0)
    lenient = "or validate in lenient mode to start the run with this warning"
    if seen.timed_out or seen.error is not None:
        return (f"An index on the cursor column of a base table answers it at once (a view "
                f"cannot be indexed: read its indexed base table), {lenient}")
    if table in (seen.value or set()):
        return (f"{table} is a view, which cannot be indexed: read from an indexed base table "
                f"instead, {lenient}")
    return f"An index on {table}({column}) answers it at once, {lenient}"


@dataclass
class _NullCount:
    count: int
    exact: bool = True
    how: str = ""


def _resolve_source_cfg(
    source_connector_id: str,
    source_config: dict[str, Any] | None,
    workspace_id: str | None,
) -> tuple[dict[str, Any] | None, str]:
    cfg: dict[str, Any] | None = None
    db_type = ""
    if source_connector_id:
        from services.connector_store import get_connector

        conn = get_connector(source_connector_id, workspace_id=workspace_id)
        if conn:
            from services.connector_probe import probe_cfg_from_saved

            cfg = probe_cfg_from_saved(conn)
            db_type = (conn.type or "").lower()
    if cfg is None and source_config:
        cfg = dict(source_config)
        db_type = (
            cfg.get("type") or cfg.get("db_type") or cfg.get("format") or ""
        ).lower()
    if cfg and db_type:
        cfg = dict(cfg)
        cfg.setdefault("type", db_type)
        nested_extra = cfg.get("extra")
        if isinstance(nested_extra, dict) and nested_extra:
            for extra_key, extra_value in nested_extra.items():
                cfg.setdefault(extra_key, extra_value)
    return cfg, db_type


def _sql_null_count(
    cfg: dict[str, Any], table: str, cursor_column: str
) -> _NullCount:
    """NULL-cursor rows of ``table``: bounded and index-friendly (D423).

    The probe was one ``COUNT(*) ... WHERE cursor IS NULL``: a full scan of a
    big table without an index on the cursor, with no budget of its own, so it
    spent what was left of the plan's 45 s and the plan died naming it. Now:

    * ``SELECT 1 ... WHERE cursor IS NULL LIMIT 1`` answers "none" from the
      cursor's index (B-tree indexes hold NULLs) or stops at the first NULL;
    * only when a NULL exists is it counted, and a count that does not finish
      in the step budget reports "at least one" (``exact=False``), still a
      true refusal; an existence probe that does not finish is unmeasured.
    """
    import time

    import sqlalchemy as sa

    from connectors.generic_sql import _engine
    from connectors.sql_identifiers import split_qualified_table
    from services.sql_object_identity import resolve_object_identity

    engine = _engine(cfg)
    schema, table = split_qualified_table(
        table, (cfg.get("schema") or "").strip() or None
    )
    ident = resolve_object_identity(
        engine, table, schema, columns=[cursor_column]
    )
    if not ident.resolved:
        raise ValueError(
            f"source catalog could not be read for '{table}' — NULL-cursor "
            "count is unmeasured, not zero"
        )
    if not ident.exists:
        raise ValueError(
            f"source object '{table}' not found in catalog — NULL-cursor "
            "count is unmeasured, not zero"
        )
    if cursor_column not in ident.columns:
        raise ValueError(
            f"cursor column '{cursor_column}' not found on '{table}' — "
            "NULL-cursor count is unmeasured, not zero (SQLite-family engines "
            "treat an unknown quoted identifier as a string literal and would "
            "report a false-clean 0)"
        )
    # No catalog shortcut: a column declared NOT NULL can still answer
    # IS NULL (MariaDB/MySQL zero dates, PostgreSQL inheritance children that
    # dropped the constraint), and those rows are absent from every delta.
    stored = ident.columns[cursor_column]
    table = sa.sql.quoted_name(ident.table, True)
    schema = sa.sql.quoted_name(ident.schema, True) if ident.schema else None

    tbl = sa.table(table, schema=schema)
    col = sa.column(sa.sql.quoted_name(str(stored), True))
    first = sa.select(sa.literal(1)).select_from(tbl).where(col.is_(None)).limit(1)
    counted = sa.select(sa.func.count()).select_from(tbl).where(col.is_(None))

    def scalar(stmt: Any) -> Any:
        with engine.connect() as conn:
            return conn.execute(stmt).scalar()

    budget = _probe_budget_seconds()
    ends = time.monotonic() + budget
    step = f"looking for a NULL in cursor column {cursor_column} on source table {table}"
    found = _bounded(step, lambda: scalar(first), ends, cfg)
    if found is None:
        advice = _unmeasured_advice(engine, ident.schema, str(ident.table), str(stored))
        raise _NullProbeUnmeasured(
            f"the step \u201c{step}\u201d did not finish within its step budget "
            f"({budget:g}s), so NULL-cursor rows are unmeasured, not zero. {advice}",
            step=step, seconds=budget,
        )
    if found.error is not None:
        raise found.error
    if found.value is None:
        return _NullCount(0, how="no row has a NULL cursor value")
    total = _bounded(f"counting NULL values in cursor column {cursor_column} on source table {table}",
                     lambda: scalar(counted), ends, cfg)
    # A NULL row exists: refusing is true even though the count is open.
    if total is None:
        return _NullCount(1, exact=False,
                          how=f"the exact count did not finish within its step budget ({budget:g}s)")
    if total.error is not None:
        from services.error_taxonomy import driver_sentence

        return _NullCount(1, exact=False, how=f"the exact count failed ({driver_sentence(total.error, limit=160)})")
    return _NullCount(int(total.value or 0))


def _bounded(label: str, fn: Any, ends: float, cfg: dict[str, Any]) -> Any:
    """``fn`` under what is left of the probe's budget; ``None`` = it ran out.

    A statement the server cancelled at that budget is the budget running out.
    """
    import time

    from services.catalog_statement_cap import budget_exceeded
    from src.ai.copilot.tool_deadline import bounded_step

    run = bounded_step(label, fn, seconds=max(0.0, ends - time.monotonic()), conn=cfg, role="source")
    if run.timed_out or (run.error is not None and budget_exceeded(run.error)):
        return None
    return run


def _mongo_null_count(
    cfg: dict[str, Any], collection: str, cursor_column: str
) -> int:
    from connectors.mongodb_common import _mongo_client
    from src.transfer.adapters import mongodb_connection_string

    client = _mongo_client(mongodb_connection_string(cfg))
    db_name = str(cfg.get("database") or "")
    coll = client[db_name][collection]
    # Mongo "null" matches both missing and explicit-null fields — the same
    # set an incremental bound over this field can never see.
    return int(coll.count_documents({cursor_column: None}))


def stamp_skipped_null_cursor_rows(
    dest_summary: dict[str, Any],
    null_count: Any,
    cursor_column: str,
) -> None:
    """Report NULL-cursor rows the incremental delta skipped on the job.

    ``dest_summary`` is the record the job result, REST, and MCP surfaces read
    — a run that skipped rows must say so instead of reporting verified (D99).
    ``null_count`` is a count, ``None`` (not measured: nothing to say), or the
    probe itself: a probe that ran out of time, failed, or found NULL rows it
    could not count is stamped ``null_cursor_unmeasured`` and the job does not
    finish green (D423).
    """
    if isinstance(null_count, NullCursorProbeResult):
        probe = null_count
        if probe.ran and probe.exact:
            null_count = probe.null_count
        elif probe.status == TIMED_OUT or probe.status == "error" or probe.ran:
            dest_summary["null_cursor_unmeasured"] = (
                f"NULL values in the incremental cursor column '{cursor_column}' were not "
                f"measured exactly ({probe.message}); rows with a NULL cursor are absent from "
                "every incremental delta."
            )
            return
        else:
            return
    if null_count is None:
        return
    dest_summary["skipped_null_cursor_rows"] = int(null_count)
    if null_count:
        dest_summary["null_cursor_note"] = (
            f"{int(null_count)} source row(s) carry a NULL value in the "
            f"incremental cursor column '{cursor_column}' — they are absent "
            "from every incremental delta and only arrive via a full refresh."
        )


def probe_null_cursor_count(
    *,
    source_connector_id: str = "",
    source_config: dict[str, Any] | None = None,
    source_table: str = "",
    source_collection: str = "",
    cursor_column: str = "",
    workspace_id: str | None = None,
) -> NullCursorProbeResult:
    """Count source rows whose incremental cursor column is NULL."""
    col = (cursor_column or "").strip()
    if not col:
        return NullCursorProbeResult(
            status="skipped_no_cursor",
            message="No incremental cursor column resolved",
        )
    if not source_table and not source_collection:
        return NullCursorProbeResult(
            status="skipped_no_source",
            message="No source table/collection for the NULL-cursor probe",
            cursor_column=col,
        )
    if not source_connector_id and not source_config:
        return NullCursorProbeResult(
            status="skipped_no_source",
            message="No source connector id or inline config for the NULL-cursor probe",
            cursor_column=col,
        )
    try:
        cfg, db_type = _resolve_source_cfg(
            source_connector_id, source_config, workspace_id
        )
        if not cfg:
            return NullCursorProbeResult(
                status="skipped_no_source",
                message="Source connector could not be loaded for the NULL-cursor probe",
                cursor_column=col,
                db_type=db_type,
            )
        if is_sqlish_source(db_type):
            try:
                measured = _sql_null_count(cfg, source_table, col)
            except _NullProbeUnmeasured as exc:
                return NullCursorProbeResult(
                    status=TIMED_OUT, message=str(exc), cursor_column=col, db_type=db_type,
                )
            amount = f"{measured.count}" if measured.exact else f"at least {measured.count}"
            return NullCursorProbeResult(
                status="ran",
                ran=True,
                null_count=measured.count,
                exact=measured.exact,
                message=(
                    f"NULL-cursor probe on {source_table}.({col}): {amount} row(s)"
                    + (f" ({measured.how})" if measured.how else "")
                ),
                cursor_column=col,
                db_type=db_type,
            )
        if db_type in ("mongodb", "mongodb_atlas"):
            coll = source_collection or source_table
            n = _mongo_null_count(cfg, coll, col)
            return NullCursorProbeResult(
                status="ran",
                ran=True,
                null_count=n,
                message=f"NULL-cursor probe on {coll}.({col}): {n} document(s)",
                cursor_column=col,
                db_type=db_type,
            )
        return NullCursorProbeResult(
            status="skipped_unsupported",
            message=(
                f"NULL-cursor probe not supported for source type '{db_type}' — "
                "NULL-cursor rows cannot be counted"
            ),
            cursor_column=col,
            db_type=db_type,
        )
    except Exception as exc:  # noqa: BLE001 — a failed probe is unmeasured
        return failed_probe(exc, cursor_column=col)


def failed_probe(exc: BaseException, *, cursor_column: str = "") -> NullCursorProbeResult:
    """An unmeasured probe whose message is the driver's sentence: never the
    SQL sent (``[SQL: ...]``), its parameters or a host."""
    from services.error_taxonomy import driver_sentence

    return NullCursorProbeResult(
        status="error",
        message=f"NULL-cursor probe failed: {driver_sentence(exc)}"[:400],
        cursor_column=cursor_column,
    )


def null_cursor_gate_unmeasured(result: Any) -> bool:
    """A preflight result whose NULL-cursor gate ran out of its step budget.

    That gate was judged on a plan's short budget (timed out, or a NULL found
    whose count did not finish); Execute gives the probe more (D423), so a
    staged result carrying it must not stand in for Execute's own check.
    """
    gates = result.get("gates") if isinstance(result, dict) else None
    for gate in gates or []:
        if not isinstance(gate, dict) or gate.get("id") != "g_nullable_cursor":
            continue
        details = gate.get("details") if isinstance(gate.get("details"), dict) else {}
        if details.get("probe_status") == TIMED_OUT or details.get("null_count_exact") is False:
            return True
    return False


def build_cursor_value_gates(
    *,
    read_scope: Any,
    sync_mode: str,
    validation_mode: str,
    column_nullability: dict[str, bool] | None,
    column_types: dict[str, str] | None,
    source_connector_id: str,
    source_config: dict[str, Any] | None,
    source_table: str,
) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    """Preflight gates on the cursor column's *values*: ``(gate, blockers)``.

    D99: an incremental run bounds the delta with ``cursor > watermark`` — and
    ``NULL > x`` is never true, so NULL-cursor rows are absent from every delta
    forever while the job reports verified. Warn (block under strict) with the
    live count; a probe that cannot measure skips honestly rather than
    fail-closing on unmeasured state.

    Audit C3/H4b: a text cursor is ordered by the source as text. Numbers of
    more than one width, or timestamps in more than one offset, sort
    differently as text, so rows land behind the watermark and are skipped
    while every run reports success — refused here with the reason.
    """
    gate: dict[str, Any] | None = None
    blockers: list[dict[str, Any]] = []
    try:
        from services.sync_cursor import incremental_read_narrows

        cursor = str(getattr(read_scope, "cursor_column", "") or "").strip()
        if not cursor or not incremental_read_narrows(sync_mode):
            return None, []
        from src.ai.copilot.tool_deadline import scan_step

        strict = (validation_mode or "strict").lower() == "strict"
        # Each check names itself and its table if it holds a tool deadline (D423).
        with scan_step(f"checking the order of cursor column {cursor} on source table "
                       f"{source_table}", source_config):
            ordering = _text_cursor_blockers(
                cursor, column_types, source_connector_id, source_config, source_table
            )
        if ordering:
            # Not a matter of validation strictness: on two orderings the read
            # skips rows however the run is graded.
            return (
                {
                    "id": "g_cursor_order",
                    "status": "block",
                    "message": ordering[0]["message"],
                    "duration_ms": 0,
                    "details": ordering[0]["details"],
                },
                ordering,
            )
        nullable = (column_nullability or {}).get(cursor)
        with scan_step(f"counting NULL values in cursor column {cursor} on source table "
                       f"{source_table}", source_config):
            probe = probe_null_cursor_count(
                source_connector_id=source_connector_id,
                source_config=source_config,
                source_table=source_table,
                source_collection=str((source_config or {}).get("collection") or ""),
                cursor_column=cursor,
            )
        details: dict[str, Any] = {
            "cursor_column": cursor,
            "probe_status": probe.status,
            "null_count": probe.null_count,
            "column_nullable": nullable,
            "null_count_exact": probe.exact,
        }
        amount = str(probe.null_count) if probe.exact else f"At least {probe.null_count}"
        skipped = (
            f"{amount} source row(s) carry a NULL value in the incremental "
            f"cursor column '{cursor}' — an incremental read can never see them: they "
            "are absent from every delta and only arrive via a full refresh."
            + ("" if probe.exact else f" ({probe.message})")
        )
        if probe.ran and probe.null_count:
            if strict:
                blockers.append(
                    {
                        "id": "g_nullable_cursor",
                        "message": skipped,
                        "details": details,
                        "suggested_actions": [
                            "Fill the cursor column on the NULL rows and re-validate",
                            "Add a COALESCE fallback cursor (e.g. created_at)",
                            "Run as full refresh so every row is read",
                        ],
                    }
                )
            gate = {
                "id": "g_nullable_cursor",
                "status": "block" if strict else "warn",
                "message": (
                    f"{skipped} Fill the cursor column, add a COALESCE fallback "
                    "cursor, or acknowledge the gap."
                ),
                "duration_ms": 0,
                "details": details,
            }
        elif probe.ran:
            gate = {
                "id": "g_nullable_cursor",
                "status": "warn" if nullable else "pass",
                "message": (
                    f"Cursor column '{cursor}' holds no NULL values"
                    + (
                        " (the column is nullable — a future NULL row "
                        "would be skipped by every incremental delta)"
                        if nullable
                        else ""
                    )
                ),
                "duration_ms": 0,
                "details": details,
            }
        elif probe.status == TIMED_OUT:
            # Unmeasured within the step budget, never a silent pass (D423).
            # Strict refuses and names the step; lenient starts with a warning.
            message = (
                f"NULL values in cursor column '{cursor}' are unmeasured: {probe.message}. "
                "Rows with a NULL cursor would be absent from every incremental delta."
            )
            if strict:
                blockers.append({
                    "id": "g_nullable_cursor", "message": message, "details": details,
                    "suggested_actions": [
                        "Index the cursor column of the base table, then re-validate",
                        "Validate in lenient mode to start with this warning",
                        "Run as full refresh so every row is read",
                    ],
                })
            gate = {
                "id": "g_nullable_cursor",
                "status": "block" if strict else "warn",
                "message": message,
                "duration_ms": 0,
                "details": details,
            }
        elif nullable:
            gate = {
                "id": "g_nullable_cursor",
                "status": "warn",
                "message": (
                    f"Cursor column '{cursor}' is nullable — NULL "
                    "rows would be skipped by every incremental delta "
                    f"({probe.message})"
                ),
                "duration_ms": 0,
                "details": details,
            }
    except Exception as exc:  # noqa: BLE001 — unmeasured, never a false pass
        logger.warning("NULL-cursor gate probe skipped: %s", exc, exc_info=exc)
    return gate, blockers


def _text_cursor_blockers(
    cursor: str,
    column_types: dict[str, str] | None,
    source_connector_id: str,
    source_config: dict[str, Any] | None,
    source_table: str,
) -> list[dict[str, Any]]:
    """Refuse a text cursor whose text order is not the sync's order (C3/H4b)."""
    try:
        from connectors.cursor_bind import declared_type_is_zone_bearing
        from services.cursor_order import probe_text_cursor

        cfg, db_type = _resolve_source_cfg(source_connector_id, source_config, None)
        if not cfg or not source_table or not is_sqlish_source(db_type):
            return []
        typed = str((column_types or {}).get(cursor) or "")
        # The probe reads the source's own declared type: an inferred type
        # here can call ISO-looking text a timestamp (review M2).
        reason = probe_text_cursor(
            cfg, source_table, cursor, utc_watermark=declared_type_is_zone_bearing(typed)
        )
    except Exception as exc:  # noqa: BLE001 — unmeasured, not refused
        logger.warning("text cursor ordering probe skipped: %s", exc)
        return []
    if not reason:
        return []
    return [
        {
            "id": "g_cursor_order",
            "message": reason,
            "details": {"cursor_column": cursor},
            "suggested_actions": [
                "Use a cursor column the source types as a number or a timestamp",
                "Store the values in one sortable form (zero-padded, one UTC offset)",
                "Run as full refresh so every row is read",
            ],
        }
    ]
