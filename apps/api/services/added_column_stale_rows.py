"""D438: an added source column that already holds values on rows copied before.

``ALTER TABLE … ADD COLUMN tier INT DEFAULT 1`` back-fills every existing
source row without moving its cursor. Under ``propagate_columns`` an
incremental run adds the column to the destination and writes only its cursor
window, so every row an earlier run copied keeps NULL in the new column while
the source holds a value. QA r75 (MySQL -> PG incremental_upsert): 27 keys
differed on ``tier`` and the run's verdict never named it; on PG -> PG the run
was even green.

Before the run writes anything, the source rows outside this run's window
(already delivered by earlier runs: ``sync_cursor.row_in_run_window`` is False)
that hold a non-NULL value in a column this run would add are counted. When
there are any:

* a keyed incremental upsert is refused before any write, naming the column(s)
  and the stale row count, with the back-fill action: one full pass (retry or
  re-run the job, or run it with sync_mode upsert) re-reads every row and
  upserts it on the key, new column included. A schedule's next run after a
  failed run is that full pass itself (D210), so the schedule back-fills on
  its own and then verifies by key;
* an incremental append keeps every version as it was written (R6): its older
  versions are history, never rewritten, so the run is not refused; the job
  records the column and the count of rows that differ (never silent).

A nullable ADD COLUMN with no default holds NULL on every old row: nothing is
stale and the run behaves as before (AC-4). Only SQL sources are measured;
another source kind is not judged here.
"""

from __future__ import annotations

import logging
from typing import Any

from src.transfer.engine_schema_propagation import SchemaPropagationRefused

logger = logging.getLogger(__name__)

#: Rows read for the count before it is reported as a lower bound.
COUNT_CAP = 1_000_000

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


def _sql_source_cfg(request: Any) -> dict[str, Any] | None:
    from src.transfer.adapters import resolve_connector_config
    from src.transfer.connector_capabilities import resolve_driver_type

    source = getattr(request, "source", None)
    if source is None or getattr(source, "kind", "") != "database":
        return None
    cfg = dict(resolve_connector_config(source) or {})
    kind = resolve_driver_type(str(cfg.get("type") or getattr(source, "format", "") or "")).lower()
    if kind not in {"postgresql", "mysql", "mariadb", "sqlserver", "mssql", "oracle", "sqlite"}:
        return None
    return cfg


def count_stale_rows(
    request: Any, added_sources: list[str], *, keyed: bool = True
) -> tuple[dict[str, int], int, bool] | None:
    """``(per_column, rows, capped)`` for rows earlier runs copied, or ``None``.

    A keyed run re-reads the watermark's tie group and re-upserts it, so a row
    at the watermark lands with its value; an append drops those peers as
    already delivered (``keyed=False``), so they stay as copied. ``None``
    means not measured here: not an incremental run with a stored watermark,
    or not a SQL source.
    """
    from services.preflight_cursor_gate import read_scope_for_transfer_request

    scope = read_scope_for_transfer_request(request)
    cursor = str(getattr(scope, "cursor_column", "") or "")
    watermark = getattr(scope, "watermark", None)
    if not cursor or watermark in (None, "") or not added_sources:
        return None
    cfg = _sql_source_cfg(request)
    if cfg is None:
        return None
    import sqlalchemy as sa

    from connectors.generic_sql import _engine
    from connectors.sql_identifiers import split_qualified_table
    from services.sql_object_identity import resolve_object_identity
    from services.keyset_pagination import split_cursor_bookmark
    from services.sync_cursor import _is_composite, compare_cursor_values
    from services.value_serializer import driver_cell_to_string, present_cell_text

    seed, _ = split_cursor_bookmark(str(watermark), has_tiebreak=_is_composite(str(watermark)))

    source = request.source
    table = str(getattr(source, "table", "") or "")
    engine = _engine(cfg)
    schema, table = split_qualified_table(table, (cfg.get("schema") or "").strip() or None)
    ident = resolve_object_identity(engine, table, schema, columns=[cursor, *added_sources])
    if not ident.exists:
        return None
    stored = [ident.columns.get(c, c) for c in [cursor, *added_sources]]
    cols = [sa.column(sa.sql.quoted_name(str(c), True)) for c in stored]
    tbl = sa.table(
        sa.sql.quoted_name(ident.table, True),
        schema=sa.sql.quoted_name(ident.schema, True) if ident.schema else None,
    )
    stmt = sa.select(*cols).select_from(tbl).where(sa.or_(*[c.isnot(None) for c in cols[1:]]))
    per_column = {c: 0 for c in added_sources}
    rows = read = 0
    with engine.connect() as conn:
        result = conn.execute(stmt)
        while read < COUNT_CAP:
            chunk = result.fetchmany(5000)
            if not chunk:
                break
            read += len(chunk)
            for row in chunk:
                text = present_cell_text(driver_cell_to_string(row[0]))
                if text is None:
                    continue  # no cursor: not judged as copied
                order = compare_cursor_values(text, seed)
                if order > 0 or (keyed and order == 0):
                    continue  # this run reads and writes it, with its value
                rows += 1
                for i, name in enumerate(added_sources, start=1):
                    if row[i] is not None:
                        per_column[name] += 1
        result.close()
    return {c: n for c, n in per_column.items() if n}, rows, read >= COUNT_CAP


def judge_added_columns(request: Any, added_sources: list[str], record: Any = None) -> None:
    """Refuse (keyed incremental upsert) or record (incremental append) stale old rows."""
    from services.sync_cursor import normalize_sync_mode, resolve_effective_sync_mode, resolve_sync_contract

    contract = resolve_sync_contract(list(getattr(request, "stream_contracts", None) or []))
    mode = normalize_sync_mode(
        resolve_effective_sync_mode(
            getattr(request, "sync_mode", "") or "", contract.sync_mode if contract else None
        ),
        default="",
    )
    if mode not in {"incremental_deduped", "incremental_append"} or not added_sources:
        return
    try:
        measured = count_stale_rows(request, added_sources, keyed=mode != "incremental_append")
    except Exception:  # noqa: BLE001 - an unmeasured count is not a refusal
        logger.warning("added-column stale-row count failed", exc_info=True)
        return
    if not measured or not measured[1]:
        return
    per_column, rows, capped = measured
    named = (
        ", ".join(f"{c} ({n:,} row(s))" for c, n in per_column.items())
        if len(per_column) > 1 else ", ".join(per_column)
    )
    count = f"{'at least ' if capped else ''}{rows:,}"
    table = str(getattr(request.destination, "table", "") or "the destination")
    if mode == "incremental_append":
        if callable(record):
            record({
                "columns": per_column, "rows": rows, "capped": capped,
                "note": (
                    f"Source column(s) {named} were added holding values on {count} row(s) "
                    f"earlier runs copied. An append keeps each copied version as it was "
                    f"written, so those older rows hold NULL there in '{table}'."
                ),
            })
        return
    raise AddedColumnStaleRows(
        f"Source column(s) {named} were added to the source holding values on {count} "
        f"row(s) earlier runs already copied to '{table}', and their cursor did not move, "
        "so this incremental run would leave the new column NULL on those rows while the "
        f"source holds a value. Nothing was written. {BACKFILL_REMEDY}",
        columns=list(per_column),
        stale_rows=rows,
    )
