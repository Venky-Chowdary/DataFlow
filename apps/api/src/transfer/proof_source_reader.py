"""The transform proof's source re-read, through the write's own reader (D331).

The proof pins each key to the hash of the raw row the write consumed, then
re-reads the source, re-applies the recipe and compares with the destination.
Both sides only agree when the re-read renders every cell the way the write's
reader did.

On Oracle the proof used a hand-built ``SELECT "COL" ...`` through the raw
driver. python-oracledb returns TIMESTAMP WITH [LOCAL] TIME ZONE as a *naive*
``datetime`` (the offset is dropped, the wall clock kept), while the write's
reader renders those columns server side with ``TO_CHAR`` and keeps the instant
(``generic_sql._tz_safe_projection``); Oracle JSON came back as a ``dict`` the
reader writes as canonical JSON text. Every row holding such a value lost its
pin ("no longer read back as this run read them") and, re-shaped from the
wrong instant, no longer equalled the destination: "N of N keys do not hold
the recipe output" over exact data, on every Oracle source (QA r61-r75).

The re-read now goes through the same reader function the stream used
(``batch_readers._read_batch_impl``): same reflection, same catalog spelling of
upper-case identifiers, same projection, same wire text. Cells the reader
renders as numbers or zoneless timestamps are turned back into the driver's
value (the wire's inverse is exact), so keys and numeric/temporal values
compare in the same typed domain the proof always used; every other cell keeps
the reader's text, which is what the write's recipe consumed.
"""

from __future__ import annotations

import re
from datetime import datetime
from typing import Any, Callable, Iterator

_PAGE_ROWS = 5_000

_NUMERIC_DDL = re.compile(
    r"^\s*(?:DECIMAL|NUMERIC|NUMBER|DEC|INT|INTEGER|BIGINT|SMALLINT|TINYINT|"
    r"INT[248]|FLOAT|DOUBLE|REAL|BINARY_FLOAT|BINARY_DOUBLE)\b",
    re.I,
)
_IEEE_DDL = re.compile(r"^\s*(?:BINARY_FLOAT|BINARY_DOUBLE|DOUBLE|REAL)\b", re.I)
_NAIVE_TEMPORAL_DDL = re.compile(
    r"^\s*(?:DATE|DATETIME|TIMESTAMP_NTZ|TIMESTAMP(?!_TZ|_LTZ|\s*\(\d+\)\s*WITH|\s+WITH))\b",
    re.I,
)


class WireRows(list):
    """A page of row dicts whose cells are the write reader's wire text."""


def rereads_through_writer(src_type: str) -> bool:
    """True when the proof must re-read this source through the write's reader."""
    from .engine_family import is_oracle_family

    return is_oracle_family(src_type)


def is_wire_page(batch: Any) -> bool:
    return isinstance(batch, WireRows)


def iter_writer_wire_batches(
    *,
    source_endpoint: Any,
    src_type: str,
    src_cfg: dict[str, Any],
    read_cols: list[str],
) -> Iterator[WireRows]:
    """Pages of ``{read_col: wire text}`` read by the stream's own reader."""
    from connectors.sql_snapshot_scan import close_table_scan
    from services.keyset_pagination import header_column_index

    from .batch_readers import _read_batch_impl

    table = str(getattr(source_endpoint, "table", "") or src_cfg.get("table") or "")
    state: dict[str, Any] = {}
    offset = 0
    try:
        while True:
            page = _read_batch_impl(
                src_type, src_cfg, table, list(read_cols), offset, _PAGE_ROWS,
                scan_state=state,
            )
            rows = list(getattr(page, "rows", None) or [])
            if not rows:
                return
            headers = list(getattr(page, "headers", None) or [])
            index = {c: header_column_index(headers, c) for c in read_cols}
            missing = [c for c, i in index.items() if i is None]
            if missing:
                # Never a silent NULL column: that is exactly the false
                # "changed in source" this module exists to prevent.
                raise ValueError(
                    "the source reader did not return column(s) "
                    + ", ".join(missing)
                )
            yield WireRows(
                {c: (row[i] if i < len(row) else None) for c, i in index.items()}
                for row in rows
            )
            offset += len(rows)
    finally:
        close_table_scan(state)


def decode_wire_rows(
    rows: list[dict[str, Any]], ddl_of: Callable[[str], str]
) -> list[dict[str, Any]]:
    """Wire text back to the value the reader serialized, where that is exact."""
    from services.value_serializer import SQL_NULL_SENTINEL, unescape_wire_text

    def _cell(value: Any, ddl: str) -> Any:
        if value is None or value == SQL_NULL_SENTINEL:
            return None
        text = unescape_wire_text(value)
        if not isinstance(text, str) or not ddl:
            return text
        if _NUMERIC_DDL.match(ddl):
            if _IEEE_DDL.match(ddl):
                try:
                    return float(text)
                except ValueError:
                    return text
            from connectors.oracle_numbers import oracle_number_from_driver

            return oracle_number_from_driver(text)
        if _NAIVE_TEMPORAL_DDL.match(ddl):
            try:
                parsed = datetime.fromisoformat(text)
            except ValueError:
                return text
            return parsed if parsed.tzinfo is None else text
        return text

    types = {}
    out: list[dict[str, Any]] = []
    for row in rows:
        decoded = {}
        for col, value in row.items():
            if col not in types:
                types[col] = str(ddl_of(col) or "")
            decoded[col] = _cell(value, types[col])
        out.append(decoded)
    return out


def oracle_zone_safe_rows(conn: Any, query: str, columns: list[str]) -> tuple[str, Callable]:
    """``(query, row_fixer)`` reading zone-bearing Oracle columns as instants.

    The proof's destination read-back on Oracle selected TIMESTAMP WITH [LOCAL]
    TIME ZONE raw, so it compared a naive wall clock with the recipe's instant.
    ``tz_projected_query`` renders those columns with ``TO_CHAR`` (the Gate-8
    read-back rule, D155) and the fixer parses them back to aware instants.
    """
    import sqlalchemy as sa

    from connectors.oracle_tstz import parse_oracle_tstz_text, tz_projected_query

    def _probe(sql: str) -> Any:
        result = conn.execute(sa.text(sql))
        return getattr(getattr(result, "cursor", None), "description", None)

    wrapped, positions = tz_projected_query(_probe, query)
    names = {columns[i] for i in positions if i < len(columns)}

    def _fix(row: dict[str, Any]) -> dict[str, Any]:
        if not names:
            return row
        return {
            k: (parse_oracle_tstz_text(v) if k in names else v) for k, v in row.items()
        }

    return wrapped, _fix


def _declared_filter(dest_summary: Any) -> dict[str, Any] | None:
    """The run's declared ``source_filter`` when it is a filter object, else None.

    The writer refuses any other shape before a row is read (``canonical_filter_spec``),
    so a non-dict value was never applied and is never applied here either.
    """
    spec = dest_summary.get("source_filter") if isinstance(dest_summary, dict) else None
    return spec if isinstance(spec, dict) and spec else None


def declared_filter_types(dest_summary: Any, fallback: dict[str, str] | None = None) -> dict[str, str] | None:
    """The declared source types the writer compared the filter by (F1)."""
    types = dest_summary.get("source_filter_types") if isinstance(dest_summary, dict) else None
    if isinstance(types, dict) and types:
        return {str(k): str(v) for k, v in types.items()}
    return dict(fallback) if isinstance(fallback, dict) and fallback else None


def filter_columns_to_read(columns: list[str] | None, dest_summary: Any) -> tuple[list[str] | None, list[str]]:
    """``columns`` plus the declared source filter's columns, and which were added.

    A verification re-read of the source has to judge the rows the write
    judged (D331 / D439 / D442): the filter's columns are read even when the
    mapping does not carry them, then dropped again by
    :func:`apply_declared_source_filter`. Names are matched exactly: a source
    can hold ``code`` and ``CODE`` as two columns, and a filter on ``CODE``
    judged by ``code`` kept the wrong rows. Where the source folds names
    (``QTY`` is ``qty``), :func:`filtered_source_reread` falls back to the
    projected spelling and the evaluator's exact-else-unique-fold lookup.
    """
    from services.row_filter import filter_columns

    spec = _declared_filter(dest_summary)
    if not spec or not columns:
        return columns, []
    # DW-D442 r8: the source column the write read for each filter column
    # (``source_filter_columns``: exact, else the unique case fold). ``REGION``
    # on a table that has ``region`` is read as ``region``; a SQLite read of a
    # name that is not the column's own spelling came back NULL and kept every row.
    read_as = dest_summary.get("source_filter_columns") if isinstance(dest_summary, dict) else None
    read_as = read_as if isinstance(read_as, dict) else {}
    have = {str(c) for c in columns}
    extra: list[str] = []
    for c in filter_columns(spec):
        name = str(read_as.get(c) or c) if c else ""
        if name and name not in have:
            have.add(name)
            extra.append(name)
    return [*columns, *extra], extra


def _case_twins(columns: list[str] | None, extra: list[str]) -> list[str]:
    """The added filter columns that differ from a projected one only in letter case."""
    low = {str(c).lower() for c in columns or []}
    return [c for c in extra if c.lower() in low]


def apply_declared_source_filter(
    rows: list[dict[str, Any]],
    dest_summary: Any,
    extra: list[str] | None = None,
    *,
    engine: str | None = None,
    column_types: dict[str, str] | None = None,
) -> list[dict[str, Any]]:
    """The re-read rows the run's declared ``source_filter`` keeps (D439 / D442).

    The write filtered its pages with ``apply_row_filter``; a re-read compared
    unfiltered reported every row the filter removed by design as "among the
    source rows this run compared but not on the destination". The same typed
    evaluator runs here, with the declared types the writer recorded (F1),
    so the NULL semantics match the writer's (D364). ``engine`` is the source
    engine (Oracle reads ``''`` as NULL).
    """
    spec = _declared_filter(dest_summary)
    if not spec or not rows:
        return rows
    from services.row_filter import apply_row_filter

    kept = apply_row_filter(
        [r for r in rows if isinstance(r, dict)], spec, engine=engine,
        column_types=declared_filter_types(dest_summary, column_types),
    )
    return _project_away(kept, extra)


def _project_away(rows: list[dict[str, Any]], extra: list[str] | None) -> list[dict[str, Any]]:
    if not extra:
        return rows
    drop = set(extra)
    return [{k: v for k, v in r.items() if k not in drop} for r in rows]


#: Engines whose ladder reader takes a parameterised WHERE, and how they quote.
_PUSHDOWN = {
    "postgresql": ("postgresql", '"'),
    "redshift": ("postgresql", '"'),
    "mysql": ("mysql", "`"),
    "mariadb": ("mysql", "`"),
    "sqlserver": ("sqlserver", "["),
    "mssql": ("sqlserver", "["),
    "azure_sql": ("sqlserver", "["),
}


def source_where(
    dest_summary: Any, src_type: str, *, column_types: dict[str, str] | None = None
) -> tuple[str, list[Any]] | None:
    """The declared filter as the source's own parameterised WHERE, or None.

    Compiled by the CDC snapshot filter compiler (validated identifiers,
    every value a bind). The source database then decides which rows the
    filter keeps, so the verification no longer shares the writer's Python
    evaluator: a row the writer kept that SQL does not keep is a row on the
    destination the source does not have, and the ladder fails on it.
    None when there is no filter, the engine's reader takes no WHERE, or the
    filter has no SQL form (``regex``). Each literal binds as its column's
    declared type (:func:`declared_filter_types`, else ``column_types``): an
    untyped string made MariaDB read ``b = 'true'`` as ``b = 0`` (MED-1).
    """
    spec = _declared_filter(dest_summary)
    target = _PUSHDOWN.get(str(src_type or "").strip().lower())
    if not spec or target is None:
        return None
    from services.cdc_snapshot_filter import (
        SnapshotFilterError,
        compile_snapshot_filter_sql,
        normalize_snapshot_filter,
    )

    dialect, quote = target
    try:
        normalized = normalize_snapshot_filter(dict(spec))
        sql, params = compile_snapshot_filter_sql(
            _typed_binds(normalized, declared_filter_types(dest_summary, column_types), src_type),
            dialect=dialect, quote_char=quote,
        )
    except SnapshotFilterError:
        return None
    return (sql, list(params)) if sql else None


def _typed_binds(node: Any, types: dict[str, str] | None, engine: str) -> Any:
    """The normalized filter with each comparison literal bound as its column's type."""
    if not types or not isinstance(node, dict):
        return node
    for key in ("and", "or"):
        if key in node:
            return {key: [_typed_binds(c, types, engine) for c in node[key]]}
    if "value" not in node or node.get("op") in {"contains", "startswith", "endswith"}:
        return node
    from services.row_filter_typed import lookup_type, typed_bind_value

    ddl = lookup_type(types, str(node.get("column") or ""))
    value = node["value"]
    if isinstance(value, list):
        value = [typed_bind_value(v, ddl, engine=engine) for v in value]
    else:
        value = typed_bind_value(value, ddl, engine=engine)
    return {**node, "value": value}


def filtered_source_reread(
    dest_summary: Any,
    src_type: str,
    columns: list[str] | None,
    read: Any,
    *,
    read_where: Any = None,
    column_types: dict[str, str] | None = None,
    report: dict[str, Any] | None = None,
    catalog: Callable[[], list[str] | None] | None = None,
) -> list[dict[str, Any]]:
    """The verification ladder's source re-read, narrowed to the rows the filter kept.

    ``read(columns)`` reads the source population. With ``read_where(columns,
    (sql, params))`` and a SQL source, the filter runs in the source's WHERE
    (:func:`source_where`); otherwise the re-read reads the filter's columns
    too, keeps the rows the typed evaluator keeps and projects the extra
    columns away (D439 / D442). ``report["source_filter_reread"]`` says which
    ran: ``"source_where"`` or ``"evaluator"``. No filter: a plain read.
    ``catalog()`` names the source's columns when the run recorded no
    ``source_filter_columns`` (:func:`_with_read_columns`).
    """
    if not _declared_filter(dest_summary):
        return read(columns)
    where = source_where(dest_summary, src_type, column_types=column_types) if read_where is not None else None
    if where is not None:
        try:
            rows = read_where(columns, where)
        except Exception as exc:  # the evaluator below is the declared fallback
            import logging

            logging.getLogger(__name__).info(
                "source filter pushdown declined (%s); re-applying it in the verifier", type(exc).__name__
            )
        else:
            if report is not None:
                report["source_filter_reread"] = "source_where"
            return rows
    cols, extra = filter_columns_to_read(columns, _with_read_columns(dest_summary, catalog))
    try:
        rows = read(cols)
    except Exception:
        twins = _case_twins(columns, extra)
        if not twins:
            raise
        # The source folds names: ``QTY`` is the projected ``qty``. The
        # evaluator reads it there (exact, else the one case-insensitive match).
        extra = [c for c in extra if c not in twins]
        cols = [c for c in cols if c not in twins]
        rows = read(cols)
    kept = apply_declared_source_filter(
        rows, dest_summary, extra, engine=src_type, column_types=column_types
    )
    if report is not None:
        report["source_filter_reread"] = "evaluator"
    return kept


def _with_read_columns(dest_summary: dict[str, Any], catalog: Any) -> dict[str, Any]:
    """``dest_summary`` with ``source_filter_columns`` resolved from ``catalog()``
    when the run recorded none: each filter column read as the catalog's exact
    name, else its one case-insensitive match; never an ambiguous twin.

    A SQLite re-read of ``REGION`` over a column ``region`` came back NULL on
    every row: ``REGION is_null`` kept rows the write had dropped and a
    re-run upsert failed "row id='1' is among the source rows this run
    compared but not on the destination" (INTEG-1).
    """
    if catalog is None or "source_filter_columns" in dest_summary:
        return dest_summary
    try:
        names = [str(n) for n in catalog() or []]
    except Exception as exc:  # exact names, then the reader-error fallback
        import logging

        logging.getLogger(__name__).info("source catalog unavailable (%s)", type(exc).__name__)
        return dest_summary
    from services.row_filter import filter_columns

    read_as = {}
    for c in filter_columns(_declared_filter(dest_summary) or {}):
        hits = [c] if c in names else [n for n in names if n.lower() == str(c).lower()]
        if c and len(hits) == 1:
            read_as[c] = hits[0]
    return {**dest_summary, "source_filter_columns": read_as}


def filtered_reread_disagreement(
    kept_rows: list[dict[str, Any]],
    target_rows: list[dict[str, Any]],
    *,
    overwrite: bool,
    key_cols: list[str],
    key_of: Callable[[dict[str, Any], list[str]], Any],
    held_out: set[Any],
    landed: int,
    expected_of: Callable[[int], int],
) -> str:
    """Why the filtered proof re-read cannot be the rows the run landed ("" when it can).

    The ladder grades the destination against the rows this re-read keeps
    (MED-2). A re-read that applied the filter to the wrong cells kept 0 or 6
    rows against a destination of 2 or 3, the layers compared nothing and
    the run was green. ``kept_rows`` / ``target_rows`` are the populations the
    ladder compares (cursor window applied); ``held_out`` the keys the writer
    quarantined; ``landed`` the rows the run reports writing;
    ``expected_of(n)`` what ``n`` kept rows leave at the destination.
    Overwrite: the destination is exactly the kept rows. Otherwise every kept
    key is at the destination (keyless: no more kept rows than it holds), and
    the re-read keeps at least the rows the run landed.
    """
    if key_cols:
        kept = {key_of(r, key_cols) for r in kept_rows} - set(held_out) - {None}
        have = {key_of(r, key_cols) for r in target_rows} - {None}
        if overwrite and kept != have:
            return f"keeps {len(kept)} key(s) where the overwritten destination holds {len(have)}"
        missing = sorted(kept - have, key=str)
        if missing:
            named = ", ".join("/".join(map(str, k)) for k in missing[:5])
            return f"keeps {len(missing)} key(s) the destination does not hold ({', '.join(key_cols)} = {named})"
    else:
        expected = expected_of(len(kept_rows))
        if expected > len(target_rows) or (overwrite and expected != len(target_rows)):
            return f"keeps {len(kept_rows)} row(s) where the destination holds {len(target_rows)}"
    if len(kept_rows) < landed:
        return f"keeps {len(kept_rows)} row(s) where this run landed {landed}"
    return ""


def filter_leak_keys(
    target_rows: list[dict[str, Any]],
    kept_rows: list[dict[str, Any]],
    all_rows: list[dict[str, Any]],
    key_pairs: list[tuple[str, str]],
    key_of: Any,
) -> list[tuple[str, ...]]:
    """Destination keys the source holds but its own WHERE does not keep (F1).

    ``kept_rows`` came back from the source with the declared filter pushed
    down; ``all_rows`` is the same table's keys unfiltered. A destination row
    whose key is in the table but not in what the filter keeps is a row the
    writer kept and SQL does not: the writer's evaluator diverged, and the
    proof says so instead of grading the leaked row against itself.
    ``key_of(row, cols)`` spells a key the way the ladder matches rows.
    Only meaningful when every destination row is this run's write.
    """
    src_cols = [s for s, _ in key_pairs]
    tgt_cols = [t for _, t in key_pairs]
    kept = {key_of(r, src_cols) for r in kept_rows}
    rejected = {key_of(r, src_cols) for r in all_rows} - kept
    rejected.discard(None)
    if not rejected:
        return []
    return sorted({k for k in (key_of(r, tgt_cols) for r in target_rows) if k in rejected})
