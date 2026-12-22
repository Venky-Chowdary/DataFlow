"""D438: an added source column that already holds values on rows copied before.

``ALTER TABLE … ADD COLUMN tier INT DEFAULT 1`` back-fills every existing
source row without moving its cursor. Under ``propagate_columns`` an
incremental run adds the column to the destination and writes only its cursor
window, so every row an earlier run copied keeps NULL in the new column while
the source holds a value. QA r75 (MySQL -> PG incremental_upsert): 27 keys
differed on ``tier`` and the run's verdict never named it; on PG -> PG the run
was even green.

Before the run writes anything, the source rows outside this run's window
(already delivered by earlier runs) that hold a non-NULL value in a column this
run would add are counted in the source engine:
``COUNT(*) … WHERE cursor < seed AND (col IS NOT NULL …)`` (``<=`` for an
append, which drops the watermark's tie group as already delivered). The count
has no cap, so a large table is never passed for want of reading far enough.
It compares the cursor with the run's own typed bind, so it agrees with the
read's ordering, and runs under a statement timeout (and, inside a plan tool
call, the plan probes' step budget). A count that fails or times out is not a
count: it is reported unmeasured.

* Stale rows found: a keyed incremental upsert is refused before any write,
  naming the column(s) and the count, with the back-fill action (one full
  pass). A schedule's next run after a failed run is that full pass (D210).
  An incremental append keeps every version as written (R6): it is not
  refused, and the job records the column and the count.
* Not measured (the count failed or timed out, the column is derived or
  renamed in the map, the source is not SQL): a keyed incremental upsert is refused, because
  an added column with values on copied rows is certain to leave them wrong
  and nothing proved it has none; an append records ``measured: false`` on the
  job and ends ``completed_with_warnings`` with that sentence. Never a silent
  green.

A nullable ADD COLUMN with no default holds NULL on every old row: nothing is
stale and the run behaves as before (AC-4).

Validate runs the same assessment (:func:`preflight_gate`, R8), so the plan
names the column and the back-fill before Execute refuses.
"""

from __future__ import annotations

import logging
from typing import Any

from src.transfer.engine_schema_propagation import SchemaPropagationRefused

logger = logging.getLogger(__name__)


BACKFILL_REMEDY = (
    "Back-fill them with one full pass: retry or re-run this job (retry_job / "
    "rerun_job), or run it once with sync_mode upsert. A full pass re-reads every "
    "source row and upserts it on the key, the new column included; the "
    "incremental runs then continue from the saved watermark. A schedule makes "
    "that full pass itself on its next run."
)


class AddedColumnStaleRows(SchemaPropagationRefused):
    """An added column holds values on rows earlier runs copied; refused before writing."""

    def __init__(self, message: str, *, columns: list[str], stale_rows: int) -> None:
        super().__init__(message)
        self.columns = list(columns)
        self.stale_rows = int(stale_rows)
        self.failure_details = {
            "retriable": False,
            "rule_id": "schema_evolution.added_column_stale_rows",
            "added_columns_with_values": list(columns),
            "stale_rows": int(stale_rows),
            "guidance": [{"gate": "g_schema_evolution", "message": message, "fix": BACKFILL_REMEDY}],
        }


UNMEASURED_RULE = "schema_evolution.added_column_stale_rows_unmeasured"
#: job_id -> {table: sentence} an unmeasured append's success must carry (popped at success).
_PENDING_NOTES: dict[str, dict[str, str]] = {}


class Unmeasured(Exception):
    """The stale-row count could not be taken; ``str(exc)`` says why, plainly.

    ``refuse`` is False only for a source that is not a SQL table (documents,
    files, APIs): no count exists there to fail, so the run is told, not refused.
    """

    def __init__(self, why: str, *, refuse: bool = True, unread: bool = False) -> None:
        super().__init__(why)
        self.refuse = refuse
        #: The source could not be read at all (Validate may lack what Execute has).
        self.unread = unread


#: Source drivers whose tables this module counts in SQL.
SQL_SOURCES = frozenset({"postgresql", "mysql", "mariadb", "sqlserver", "mssql", "oracle", "sqlite"})


def sql_source_cfg(cfg: Any, source_format: str = "") -> dict[str, Any] | None:
    """``cfg`` when it addresses a SQL table this module can count, else ``None``."""
    from src.transfer.connector_capabilities import resolve_driver_type

    if not isinstance(cfg, dict) or not cfg:
        return None
    kind = resolve_driver_type(str(cfg.get("type") or source_format or "")).lower()
    return dict(cfg) if kind in SQL_SOURCES else None


def _seed(watermark: Any) -> str:
    from services.keyset_pagination import split_cursor_bookmark
    from services.sync_cursor import _is_composite

    seed, _ = split_cursor_bookmark(str(watermark), has_tiebreak=_is_composite(str(watermark)))
    return seed


def _filter_columns(spec: dict[str, Any] | None) -> list[str]:
    from services.row_filter import filter_columns

    if not spec:
        return []
    return [str(c) for c in filter_columns(spec) if str(c).strip()]


def _target_sql(
    cfg: dict[str, Any], source_table: str, cursor: str, added: list[str],
    extra: list[str] | None = None,
):
    import sqlalchemy as sa

    from connectors.generic_sql import _engine
    from connectors.sql_identifiers import split_qualified_table
    from services.sql_object_identity import resolve_object_identity

    engine = _engine(cfg)
    schema, table = split_qualified_table(source_table, (cfg.get("schema") or "").strip() or None)
    wanted = [cursor, *added, *(extra or [])]
    ident = resolve_object_identity(engine, table, schema, columns=wanted)
    if not ident.exists:
        return None
    missing = [c for c in wanted if ident.columns and c not in ident.columns]
    if missing:
        raise Unmeasured(
            f"column(s) {', '.join(missing)} are not columns of the source table "
            "(derived or renamed in the map), so their values on copied rows cannot be counted"
        )
    stored = [ident.columns.get(c, c) for c in [cursor, *added]]
    types = dict(getattr(ident, "column_types", None) or {})
    cols = [sa.column(sa.sql.quoted_name(str(c), True), types.get(c)) for c in stored]
    filter_cols = {
        name: sa.column(
            sa.sql.quoted_name(str(ident.columns.get(name, name)), True),
            types.get(ident.columns.get(name, name)),
        )
        for name in (extra or [])
    }
    tbl = sa.table(
        sa.sql.quoted_name(ident.table, True),
        schema=sa.sql.quoted_name(ident.schema, True) if ident.schema else None,
    )
    return engine, tbl, cols, filter_cols


def _sql_filter(spec: dict[str, Any] | None, columns: dict[str, Any]) -> Any:
    """The schedule filter as a SQL predicate on the same quoted columns.

    Rows the filter drops were never copied, so they are not stale. An operator
    this count cannot express in SQL is unmeasured, not ignored.
    """
    import sqlalchemy as sa

    from services.row_filter import canonical_filter_spec

    if not spec:
        return None
    try:
        node = canonical_filter_spec(spec)
    except ValueError as exc:
        raise Unmeasured("the source filter could not be applied to the count") from exc
    if not node:
        return None

    def walk(item: dict[str, Any]) -> Any:
        if "and" in item:
            return sa.and_(*[walk(child) for child in item["and"]])
        if "or" in item:
            return sa.or_(*[walk(child) for child in item["or"]])
        name = str(item.get("column") or item.get("field") or "")
        col = columns.get(name)
        if col is None:
            folded = {k.lower(): v for k, v in columns.items()}
            col = folded.get(name.lower())
        if col is None:
            raise Unmeasured(
                f"filter column {name} is not a column of the source table, "
                "so copied rows cannot be counted"
            )
        op = str(item.get("op") or item.get("operator") or "eq")
        if op == "is_null":
            return col.is_(None)
        if op == "is_not_null":
            return col.isnot(None)
        value = item.get("value")
        if op in {"eq", "ne", "gt", "gte", "lt", "lte"}:
            bound = sa.bindparam(None, value, unique=True)
            return {
                "eq": col == bound,
                "ne": col != bound,
                "gt": col > bound,
                "gte": col >= bound,
                "lt": col < bound,
                "lte": col <= bound,
            }[op]
        if op in {"in", "not_in"}:
            values = list(value) if isinstance(value, (list, tuple)) else [value]
            clause = col.in_(values)
            return ~clause if op == "not_in" else clause
        raise Unmeasured(
            "the source filter uses an operator the stale-row count cannot apply in SQL"
        )

    return walk(node)


def count_statement(
    engine: Any, tbl: Any, cols: list[Any], seed: str, keyed: bool,
    source_filter: dict[str, Any] | None = None,
    filter_cols: dict[str, Any] | None = None,
):
    """The stale-row count SELECT, compiled by the caller's dialect."""
    import sqlalchemy as sa

    cursor = cols[0]
    dialect = engine.dialect.name
    bound: Any
    if dialect == "sqlite":
        from services.copy_incremental import (
            sqlite_cursor_operand,
            sqlite_normalize_cursor_watermark,
        )

        quoted = engine.dialect.identifier_preparer.quote(cursor.name)
        operand = sqlite_cursor_operand(quoted, seed)
        value: Any = seed
        if operand != quoted:
            cursor = sa.literal_column(operand)
            value = sqlite_normalize_cursor_watermark(seed)
        bound = sa.bindparam("seed", value)
    else:
        from connectors.cursor_bind import sa_cursor_bind

        bound = sa_cursor_bind(cursor, seed, dialect=dialect)
    copied = cursor < bound if keyed else cursor <= bound
    clauses = [copied, sa.or_(*[c.isnot(None) for c in cols[1:]])]
    predicate = _sql_filter(source_filter, filter_cols or {})
    if predicate is not None:
        clauses.append(predicate)
    return (
        sa.select(sa.func.count(), *[sa.func.count(c) for c in cols[1:]])
        .select_from(tbl)
        .where(*clauses)
    )


def _sql_count(
    engine: Any, tbl: Any, cols: list[Any], seed: str, keyed: bool,
    source_filter: dict[str, Any] | None = None,
    filter_cols: dict[str, Any] | None = None,
):
    """Exact counts in the source engine, no cap, under a statement timeout.

    The cursor is compared exactly as the run's own read compares it: the
    reader's typed bind (``connectors.cursor_bind.sa_cursor_bind``), so a TEXT
    cursor holding numbers orders as text in both, and SQLite's mixed ISO
    spellings through the reader's operand.
    """
    from services.null_marker_probe import statement_timeout, timed_out

    dialect = engine.dialect.name
    stmt = count_statement(
        engine, tbl, cols, seed, keyed,
        source_filter=source_filter, filter_cols=filter_cols,
    )
    seconds = _count_seconds()
    with engine.connect() as conn:
        with statement_timeout(conn, dialect, seconds):
            try:
                row = conn.execute(stmt).one()
            except Exception as exc:
                if timed_out(exc):
                    raise Unmeasured(f"the count did not finish within {seconds:g}s") from exc
                raise
    return int(row[0] or 0), [int(n or 0) for n in row[1:]]


#: Server-side limit on the count at Execute. Inside a plan tool call the step
#: budget (``tool_deadline``) is shorter and wins.
EXECUTE_COUNT_SECONDS = 120.0
#: The plan probes' step budget (the append key-collision probe's).
PLAN_COUNT_SECONDS = 8.0


def _count_seconds() -> float:
    from src.ai.copilot.tool_deadline import statement_timeout_seconds

    left = statement_timeout_seconds()
    return min(EXECUTE_COUNT_SECONDS, left) if left is not None else EXECUTE_COUNT_SECONDS


def measure(
    *, source_cfg: dict[str, Any] | None, source_table: str, cursor: str, watermark: Any,
    added_sources: list[str], keyed: bool, source_filter: dict[str, Any] | None = None,
) -> tuple[dict[str, int], int] | None:
    """``(per_column, rows)`` for rows earlier runs copied that hold a value.

    ``None``: nothing to judge (no stored watermark, no cursor, no added
    column, or the source table is gone — the read refuses that itself).
    Raises :class:`Unmeasured` when the count could not be taken.
    """
    if not cursor or watermark in (None, "") or not added_sources:
        return None
    if not source_cfg:
        raise Unmeasured("the source is not a SQL table, so copied rows cannot be counted there",
                         refuse=False)
    seed = _seed(watermark)
    try:
        target = _target_sql(
            source_cfg, source_table, cursor, added_sources, _filter_columns(source_filter)
        )
    except Unmeasured:
        raise
    except Exception as exc:  # noqa: BLE001 - reported as unmeasured, never green
        logger.warning("added-column stale-row count: source unread", exc_info=True)
        raise Unmeasured("the source could not be read", unread=True) from exc
    if target is None:
        return None
    engine, tbl, cols, filter_cols = target
    from src.ai.copilot.tool_deadline import bounded_step

    step = bounded_step(
        "counting copied rows that hold values in the added column(s)",
        lambda: _sql_count(
            engine, tbl, cols, seed, keyed,
            source_filter=source_filter, filter_cols=filter_cols,
        ),
        seconds=PLAN_COUNT_SECONDS, conn=dict(source_cfg), role="source",
    )
    if step.timed_out:
        raise Unmeasured(f"the count did not finish within {PLAN_COUNT_SECONDS:g}s")
    if step.error is not None:
        if isinstance(step.error, Unmeasured):
            raise step.error
        logger.warning("added-column stale-row count failed", exc_info=step.error)
        raise Unmeasured("the count failed in the source") from step.error
    rows, per = step.value
    return {c: n for c, n in zip(added_sources, per) if n}, rows


def _mode(sync_mode: str, contracts: list[dict[str, Any]]) -> str:
    from services.sync_cursor import normalize_sync_mode, resolve_effective_sync_mode, resolve_sync_contract

    contract = resolve_sync_contract(list(contracts or []))
    return normalize_sync_mode(
        resolve_effective_sync_mode(sync_mode or "", contract.sync_mode if contract else None),
        default="",
    )


def assess(
    mode: str, added_sources: list[str], table: str, measured: Any
) -> tuple[str, str, dict[str, Any]] | None:
    """``(action, sentence, record)`` for one measurement — the rule Plan and Execute share.

    ``action`` is ``"refuse"`` (keyed incremental upsert) or ``"record"``
    (incremental append). ``measured`` is :func:`measure`'s result or the
    :class:`Unmeasured` it raised. ``None``: nothing stale.
    """
    if mode not in {"incremental_deduped", "incremental_append"} or not added_sources:
        return None
    if isinstance(measured, Unmeasured):
        cols = ", ".join(added_sources)
        why = str(measured)
        if mode == "incremental_append" or not measured.refuse:
            note = (
                f"Source column(s) {cols} were added to '{table}', and whether rows earlier "
                f"runs copied hold values there was not measured: {why}. Those older rows "
                "hold NULL in the new column(s) on the destination."
            )
            return "record", note, {"measured": False, "columns": list(added_sources),
                                    "reason": why, "note": note, "rule_id": UNMEASURED_RULE}
        return "refuse", (
            f"Source column(s) {cols} would be added to '{table}', but whether rows earlier "
            f"runs already copied hold values there could not be measured: {why}. An "
            "incremental run writes only its cursor window, so any such rows would keep "
            f"NULL while the source holds a value. Nothing was written. {BACKFILL_REMEDY}"
        ), {"measured": False, "columns": list(added_sources), "reason": why,
            "rule_id": UNMEASURED_RULE}
    if not measured or not measured[1]:
        return None
    per_column, rows = measured
    named = (
        ", ".join(f"{c} ({n:,} row(s))" for c, n in per_column.items())
        if len(per_column) > 1 else ", ".join(per_column)
    )
    if mode == "incremental_append":
        note = (
            f"Source column(s) {named} were added holding values on {rows:,} row(s) "
            f"earlier runs copied. An append keeps each copied version as it was "
            f"written, so those older rows hold NULL there in '{table}'."
        )
        return "record", note, {"measured": True, "columns": per_column, "rows": rows,
                                "capped": False, "note": note}
    return "refuse", (
        f"Source column(s) {named} were added to the source holding values on {rows:,} "
        f"row(s) earlier runs already copied to '{table}', and their cursor did not move, "
        "so this incremental run would leave the new column NULL on those rows while the "
        f"source holds a value. Nothing was written. {BACKFILL_REMEDY}"
    ), {"measured": True, "columns": per_column, "rows": rows}


def _request_source_cfg(request: Any) -> dict[str, Any] | None:
    from src.transfer.adapters import resolve_connector_config

    source = getattr(request, "source", None)
    if source is None or getattr(source, "kind", "") != "database":
        return None
    return sql_source_cfg(dict(resolve_connector_config(source) or {}),
                          str(getattr(source, "format", "") or ""))


def judge_added_columns(request: Any, added_sources: list[str], record: Any = None,
                        *, job_id: str = "") -> None:
    """Execute: refuse (keyed incremental upsert) or record (incremental append)."""
    from services.preflight_cursor_gate import read_scope_for_transfer_request

    mode = _mode(getattr(request, "sync_mode", "") or "",
                 list(getattr(request, "stream_contracts", None) or []))
    if mode not in {"incremental_deduped", "incremental_append"} or not added_sources:
        return
    scope = read_scope_for_transfer_request(request)
    try:
        measured: Any = measure(
            source_cfg=_request_source_cfg(request),
            source_table=str(getattr(request.source, "table", "") or ""),
            cursor=str(getattr(scope, "cursor_column", "") or ""),
            watermark=getattr(scope, "watermark", None),
            added_sources=added_sources, keyed=mode != "incremental_append",
            source_filter=dict(getattr(request, "source_filter", None) or {}) or None,
        )
    except Unmeasured as exc:
        measured = exc
    table = str(getattr(request.destination, "table", "") or "the destination")
    verdict = assess(mode, added_sources, table, measured)
    if verdict is None:
        return
    action, sentence, found = verdict
    if action == "record":
        if callable(record):
            record(found)
        if found.get("measured") is False and job_id:
            if len(_PENDING_NOTES) > 512:
                _PENDING_NOTES.pop(next(iter(_PENDING_NOTES)))
            # One sentence per table: a multi-table job keeps every table's note.
            _PENDING_NOTES.setdefault(job_id, {})[table] = sentence
        return
    if callable(record):
        record(found)
    raise AddedColumnStaleRows(
        sentence, columns=list(found.get("columns") or added_sources),
        stale_rows=int(found.get("rows") or 0),
    )


def pop_unmeasured_note(job_id: str) -> str:
    """The unmeasured sentence a successful append must carry, or ``""``."""
    return " ".join(_PENDING_NOTES.pop(str(job_id or ""), {}).values())


def preflight_gate(
    *, sync: str, contracts: list[dict[str, Any]] | None, mappings: list[dict[str, Any]] | None,
    destination_columns: Any, destination_table: str, source_config: dict[str, Any] | None,
    source_kind: str, source_table: str, read_scope: Any, pass_status: str,
    block_status: str, warn_status: str,
) -> dict[str, Any] | None:
    """Validate's view of :func:`judge_added_columns` (R8: the plan predicts Execute)."""
    from services.mapping_constraints import write_mappings

    mode = _mode(sync, list(contracts or []))
    live = {str(c).lower() for c in destination_columns or []}
    if mode not in {"incremental_deduped", "incremental_append"} or not live:
        return None
    added = [str(m.get("source") or "") for m in write_mappings(mappings)
             if str(m.get("target") or "").lower() not in live and str(m.get("source") or "")]
    if not added:
        return None
    cfg = sql_source_cfg(source_config) if (source_kind or "database") == "database" else None
    try:
        measured: Any = measure(
            source_cfg=cfg, source_table=source_table,
            cursor=str(getattr(read_scope, "cursor_column", "") or ""),
            watermark=getattr(read_scope, "watermark", None),
            added_sources=added, keyed=mode != "incremental_append",
            source_filter=(
                dict(source_config.get("source_filter") or {})
                if isinstance(source_config, dict) else None
            ) or None,
        )
    except Unmeasured as exc:
        measured = exc
    verdict = assess(mode, added, destination_table or "the destination", measured)
    if verdict is None:
        return None
    action, sentence, found = verdict
    if isinstance(measured, Unmeasured) and measured.unread:
        # Validate's connection is not always Execute's: say so, Execute decides.
        action = "record"
        sentence = (
            f"Whether rows earlier runs copied hold values in the added source column(s) "
            f"{', '.join(added)} could not be checked at Validate: {measured}. Execute counts "
            "them before it writes and refuses a keyed incremental upsert it cannot measure."
        )
    return {
        "id": GATE_ID,
        "status": block_status if action == "refuse" else warn_status,
        "severity": "block" if action == "refuse" else "warn",
        "message": sentence,
        "duration_ms": 0,
        "details": {**found, "fix": BACKFILL_REMEDY if action == "refuse" else "",
                    "rule_id": found.get("rule_id") or "schema_evolution.added_column_stale_rows"},
    }


GATE_ID = "g_added_column_stale_rows"
