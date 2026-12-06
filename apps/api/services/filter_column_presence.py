"""A row filter on a column the source does not have (DW-D442, review round 6).

A filter column is saved as sent when the catalog was unreachable, when a
stale recorded schema or mapping still names it, or when the source's catalog
is a sample of documents. At run time the read row has no such key, so the
predicate compares NULL: ``regoin is_null`` kept every row and the run
reported "Row fidelity verified" while the filter the operator declared did
nothing.

Where the read's column list is complete — a SQL catalog, or a file whose
header names every column (CSV, Parquet, Avro, Excel …) — a filter column
that resolves to no column (:func:`services.row_filter.filter_read_column`)
is refused by name before anything is written. A document source (MongoDB,
DynamoDB …) legitimately omits fields, and a missing field reads as NULL:
there the filter keeps running and the destination audit names the field
(:func:`absent_field_warning`).
"""

from __future__ import annotations

from typing import Any, Iterable

#: Suffixes / declared formats whose header row lists every column.
_HEADER_SUFFIXES = (".csv", ".tsv", ".psv", ".xlsx", ".xls", ".parquet", ".avro", ".orc", ".fwf")
_HEADER_FORMATS = frozenset({"csv", "tsv", "psv", "excel", "xlsx", "xls", "parquet", "avro", "orc",
                             "fixed_width"})


def source_engine(fmt: str | None) -> str:
    """``fmt`` as the driver type the engine resolves it to (``oracledb`` -> ``oracle``)."""
    raw = str(fmt or "").strip().lower()
    if not raw:
        return ""
    try:
        from src.transfer.connector_capabilities import resolve_driver_type
    except ImportError:  # pragma: no cover - api root on PYTHONPATH
        from transfer.connector_capabilities import resolve_driver_type
    return str(resolve_driver_type(raw) or raw).strip().lower()


def is_document_engine(fmt: str | None) -> bool:
    """A source whose fields are a sample of its documents (MongoDB, DynamoDB …)."""
    from connectors.header_union import SCHEMALESS_SOURCE_TYPES

    raw = str(fmt or "").strip().lower()
    return bool(raw) and (raw in SCHEMALESS_SOURCE_TYPES or source_engine(raw) in SCHEMALESS_SOURCE_TYPES)


def _is_header_file(names: Iterable[Any]) -> bool:
    for name in names:
        text = str(name or "").strip().lower()
        if not text:
            continue
        if text in _HEADER_FORMATS or text.endswith(_HEADER_SUFFIXES):
            return True
    return False


def columns_are_complete(request: Any, fmt: str | None) -> bool:
    """True when the read's columns are every column the source has."""
    if is_document_engine(fmt):
        return False
    engine = source_engine(fmt)
    from src.transfer.adapters_introspect import _CATALOG_SOURCE_TYPES
    from services.type_system import destination_is_file_export

    if engine in _CATALOG_SOURCE_TYPES or str(fmt or "").strip().lower() in _CATALOG_SOURCE_TYPES:
        return True
    source = getattr(request, "source", None)
    kind = str(getattr(source, "kind", "") or "").strip().lower()
    if kind != "file" and not destination_is_file_export(fmt) and not destination_is_file_export(engine):
        return False
    extra = dict(getattr(source, "extra", None) or {})
    return _is_header_file([
        extra.get("file_format"), getattr(request, "source_filename", ""), getattr(request, "source_path", ""),
        getattr(source, "table", ""), getattr(source, "collection", ""), extra.get("path"), extra.get("key"),
    ])


def missing_filter_columns(source_filter: Any, columns: Iterable[Any]) -> list[str]:
    """The filter's columns that resolve to no column of ``columns``."""
    from services.row_filter import filter_columns, filter_read_column

    names = [str(c) for c in columns or [] if str(c or "").strip()]
    if not source_filter or not names:
        return []
    return [c for c in dict.fromkeys(filter_columns(dict(source_filter))) if c
            and not filter_read_column(names, c)]


def case_twin_columns(column: str, columns: Iterable[Any]) -> list[str]:
    """The columns ``column`` folds onto when two or more differ only in case (``code``, ``CODE``)."""
    names = [str(c) for c in columns or [] if str(c or "").strip()]
    if column in names:
        return []
    twins = [n for n in dict.fromkeys(names) if n.lower() == str(column).lower()]
    return twins if len(twins) > 1 else []


def _filter_column_problem(spec: Any, columns: list[Any], where: str) -> str:
    """The first sentence(s) of a refusal for ``spec`` against ``columns``, or ``""``.

    A name that folds onto two columns (PostgreSQL ``code`` and ``"CODE"``) is
    named as ambiguous with both candidates; a name that matches nothing is
    named as missing.
    """
    missing = missing_filter_columns(spec, columns)
    if not missing:
        return ""
    twins = {c: case_twin_columns(c, columns) for c in missing}
    parts: list[str] = []
    for name, found in twins.items():
        if found:
            parts.append(
                f"Filter column {name!r} matches {len(found)} columns of {where} that differ only in "
                f"letter case ({', '.join(found)}), so the row filter cannot tell which one to apply."
            )
    absent = [c for c in missing if not twins[c]]
    if absent:
        listed = ", ".join(str(c) for c in columns[:20]) + (" …" if len(columns) > 20 else "")
        parts.append(
            f"Filter column {', '.join(repr(c) for c in absent)} does not exist in {where}, so the "
            f"row filter cannot be applied (it would compare every row against NULL). Columns "
            f"{where} has: {listed}."
        )
    return " ".join(parts)


def missing_filter_column_refusal(request: Any, columns: Iterable[Any], fmt: str | None) -> str:
    """Why this run must not start, or ``""``."""
    spec = getattr(request, "source_filter", None)
    if not spec or not columns_are_complete(request, fmt):
        return ""
    problem = _filter_column_problem(spec, list(columns or []), "the source")
    if not problem:
        return ""
    return f"{problem} Nothing was written. Fix the filter's column name and run again."


def catalog_is_complete(engine: str | None, table: str = "") -> bool:
    """:func:`columns_are_complete` for a saved source's catalog of ``table`` (the save-time rule).

    The schedule binder has no request yet: the engine and the object name are
    what decide, as they decide for the run (a JSON / JSONL / XML object lists
    the keys of its first records only; a CSV header lists every column).
    """
    from types import SimpleNamespace

    source = SimpleNamespace(kind="", format=engine, table=table, collection="", extra={})
    request = SimpleNamespace(source=source, source_filename="", source_path="")
    return columns_are_complete(request, engine)


class StreamHeaderUnknown(Exception):
    """A stream whose columns cannot be learnt without running it (an undeclared procedure)."""


def _stream_header(source: Any, table: str) -> list[str] | None:
    """The column names one read of stream ``table`` returns (one row, no count).

    ``source`` is the endpoint bound to the stream, its CALL / SELECT patch
    applied. A CALL / SELECT stream is not executed here
    (:func:`services.callable_stream_columns.callable_columns_without_executing`):
    a procedure's columns come from its declared result schema or the
    PostgreSQL catalog — when neither can tell :class:`StreamHeaderUnknown` is
    raised — and a SELECT on PostgreSQL is described with ``LIMIT 0``. A SELECT
    on another engine is peeked (at most one row, nothing spooled).
    A table is read with the stream reader's own retry policy. Any other
    failure propagates: the caller refuses the stream by name.
    """
    from services.procedure_source import (
        ProcedureSourceError,
        is_callable_source,
        read_callable_batch,
        source_read_mode_of,
    )
    from src.transfer.adapters import resolve_connector_config
    from src.transfer.connector_capabilities import resolve_driver_type
    from src.transfer.stream import _read_batch, _unwrap_read

    cfg = resolve_connector_config(source)
    if is_callable_source(cfg):
        from services.callable_stream_columns import callable_columns_without_executing

        try:  # round 9: not executed, not even under a rollback (nextval persists)
            columns = callable_columns_without_executing(cfg)
        except ProcedureSourceError as exc:
            if source_read_mode_of(cfg) == "procedure":
                raise StreamHeaderUnknown(str(exc)) from exc
            raise
        if columns is not None:
            return columns
        batch = read_callable_batch(cfg, peek=True, limit=1)
    else:
        database = getattr(source, "database", None) or cfg.get("database") or ""
        batch, _ = _unwrap_read(_read_batch(resolve_driver_type(source.format or ""), cfg, table, None, 0, 1,
                                            database=database, known_total_rows=0))
    return [str(h) for h in (getattr(batch, "headers", None) or []) if str(h or "").strip()]


def multi_stream_filter_refusal(source: Any, source_filter: Any, streams: Iterable[tuple[str, Any]]) -> str:
    """Why a multi-stream run must not start, or ``""`` (DW-D442 rounds 7-8).

    A run's one ``source_filter`` applies to every selected stream, so every
    selected stream must have its column(s). Before any stream writes, each
    stream whose column list is complete (a SQL table, a SELECT / CALL result,
    a header file) is read for its header — a CALL / SELECT stream through its
    own statement (``source_patch``). A stream that lacks a filter column, or
    holds two columns that differ only in case, is named; so is a stream whose
    header could not be read (fail closed, round 8: a skipped stream copied
    every row). Nothing is written.

    This is the fail-fast check. The backstop is
    :func:`refuse_stream_filter_columns` at each stream's own first read,
    which judges the columns that read returned and skips nothing; only a
    procedure whose columns cannot be learnt without a second CALL, or an
    empty header, is left to it here. A document source (MongoDB …) is not
    judged: a missing field is a NULL there.

    ``streams`` is ``(name, source_patch)`` per selected stream.
    """
    if not source_filter:
        return ""
    fmt = getattr(source, "format", None)
    if is_document_engine(fmt):
        return ""
    problems: list[str] = []
    for name, patch in streams:
        endpoint = _stream_endpoint(source, name, patch)
        problem = _stream_filter_problem(source_filter, endpoint, name) if _complete_for(endpoint, name) else ""
        if problem:
            problems.append(problem)
    if not problems:
        return ""
    return (
        " ".join(problems)
        + " A row filter on a multi-stream run applies to every selected stream, so every selected "
        "stream must have the filter's column. Nothing was written to any stream. Fix the filter's "
        "column name, or deselect the stream that lacks it, and run again."
    )


def _stream_filter_problem(source_filter: Any, endpoint: Any, name: str) -> str:
    """Why stream ``name`` cannot take the filter, or ``""`` (round 8: fail closed).

    A header that could not be read is a refusal by name, never a skip. Only a
    procedure whose columns cannot be learnt without a second CALL, or an
    empty header, is left to the stream's own read (the backstop).
    """
    try:
        header = _stream_header(endpoint, name)
    except StreamHeaderUnknown:
        return ""  # judged at its own read, before it writes
    except Exception as exc:  # noqa: BLE001 - fail closed: the refusal names it
        detail = " ".join(str(exc).split())[:200] or type(exc).__name__
        return (f"The columns of stream {name!r} could not be read ({detail}), so the row filter "
                "cannot be confirmed to apply to it.")
    if header is None:
        return (f"The columns of stream {name!r} could not be read, so the row filter "
                "cannot be confirmed to apply to it.")
    return _filter_column_problem(source_filter, header, f"stream {name!r}") if header else ""


def _complete_for(endpoint: Any, name: str) -> bool:
    """:func:`columns_are_complete` for ``endpoint`` read as stream ``name``."""
    from types import SimpleNamespace

    request = SimpleNamespace(
        source=SimpleNamespace(kind=getattr(endpoint, "kind", ""), format=getattr(endpoint, "format", None),
                               table=name, collection="", extra=dict(getattr(endpoint, "extra", None) or {})),
        source_filename="", source_path="",
    )
    return columns_are_complete(request, getattr(endpoint, "format", None))


def _stream_endpoint(source: Any, name: str, patch: Any = None) -> Any:
    """A copy of ``source`` bound to stream ``name`` (its CALL / SELECT ``patch`` applied) as the run binds it."""
    import copy

    from services.multi_stream_targets import bind_endpoint_to_stream

    bound = copy.copy(source)
    bound.extra = {**dict(getattr(source, "extra", None) or {}), **dict(patch or {})}
    bind_endpoint_to_stream(bound, name)
    return bound


def refuse_stream_filter_columns(source: Any, source_filter: Any, columns: Iterable[Any], table: str = "") -> None:
    """Raise when this stream's own read lacks a filter column (the round-8 backstop).

    Runs on the columns a stream's first read actually returned, before that
    stream writes a row, for every stream of every run (a multi-stream stream
    and a single table alike). Nothing is skipped where the column list is
    complete: a stream the up-front check could not read, a CALL / SELECT
    stream, a header read that failed once and then worked — each is judged
    here. A document source is not (a missing field is a NULL there).
    """
    if not source_filter:
        return
    fmt = getattr(source, "format", None)
    name = str(table or getattr(source, "table", "") or getattr(source, "collection", "") or "")
    if is_document_engine(fmt) or not _complete_for(source, name):
        return
    problem = _filter_column_problem(source_filter, list(columns or []), f"stream {name!r}")
    if problem:
        raise ValueError(
            f"{problem} Nothing was written to stream {name!r}; a table an earlier stream of this run "
            "wrote is undone with it. Fix the filter's column name and run again."
        )


def filter_matched_no_rows(run: Any, filtered: int) -> bool:
    """True when this stream read rows and its row filter kept none (round 8).

    That is not an empty source ("Source table is empty" failed a nightly
    filtered multi-stream run whenever one table had no matching rows that
    day, and rolled every other table back). In an append, upsert or
    incremental run the stream lands 0 rows and says why
    (``source_filter_matched_no_rows``); the caller writes the table's DDL as
    for a 0-row source. In an overwrite the protection against emptying the
    destination stays, with the filter's own reason: the run is refused and,
    by the multi-stream rule (a failed stream undoes every table the run
    reached), nothing it wrote is kept. A single-table run never gets here
    with an overwrite: its Validate sample already refuses a filter that keeps
    none of the rows it read. An incremental stream keeps its watermark (see
    below).
    """
    cfg = getattr(run, "cfg", None)
    spec = getattr(cfg, "source_filter", None)
    if not spec or int(filtered or 0) <= 0:
        return False
    from services.filter_destination_audit import filter_text
    from services.sync_cursor import is_overwrite_sync

    text = filter_text(spec)
    table = str(getattr(cfg, "table", "") or "")
    if is_overwrite_sync(str(getattr(cfg, "effective_sync", "") or "")):
        raise ValueError(
            f"The row filter ({text}) matched none of the {int(filtered)} row(s) read from stream "
            f"{table!r}, and an overwrite would leave its destination empty. Nothing was written; "
            "a table an earlier stream of this run wrote is undone with it. Check the filter, or run "
            "this stream with an append or upsert sync mode."
        )
    summary = getattr(getattr(run, "tally", None), "dest_summary", None)
    if isinstance(summary, dict):
        summary["source_filter_matched_no_rows"] = (
            f"The row filter ({text}) matched none of the {int(filtered)} row(s) read from {table!r}: "
            "0 rows written to it this run."
        )
        summary["rows_source_filtered"] = int(filtered)
    if getattr(cfg, "incremental", False):
        # Round 9: the watermark the pages advanced over the rows the filter
        # judged stays (putting it back re-read the whole table on every run);
        # the route records that it has delivered nothing up to it.
        from services.filtered_empty_mark import record_filtered_empty

        record_filtered_empty(run, str(getattr(cfg, "boundary_route_key", "") or ""), first_pass=True)
    return True


def incremental_pass_kept_none(run: Any, filtered: int, start_watermark: Any) -> bool:
    """True for an incremental first pass whose filter kept none of the rows it read.

    That pass is written as a 0-row stream (:func:`filter_matched_no_rows`,
    the table is created). A later pass that read rows and kept none is a
    quiet poll, and says so in the filter's words (round 9: it said "No new
    source rows" while the filter had rejected the new ones).
    """
    if int(filtered or 0) <= 0 or not getattr(getattr(run, "cfg", None), "source_filter", None):
        return False
    if start_watermark in (None, ""):
        return True
    summary = getattr(getattr(run, "tally", None), "dest_summary", None)
    if isinstance(summary, dict):
        from services.filter_destination_audit import filter_text

        cfg = run.cfg
        summary["source_filter_matched_no_rows"] = (
            f"The row filter ({filter_text(cfg.source_filter)}) matched none of the {int(filtered)} row(s) "
            f"this run read from {str(getattr(cfg, 'table', '') or '')!r} (its window starts at the "
            "watermark): 0 rows written to it this run."
        )
    return False


_NOOP_HEADLINE = "No new source rows since the last watermark"


def name_filter_matched_none(report: dict[str, Any], dest_summary: Any) -> dict[str, Any]:
    """The job's message when a row filter kept none of the rows a stream read.

    A pass whose filter rejected every row it read is not a quiet poll: the
    no-op headline ("No new source rows since the last watermark") is replaced
    by the stream's own note (rounds 8-9). A multi-stream job's message was
    the last stream's alone ("Destination unchanged at 0 row(s)" while another
    stream wrote 3), so when any stream kept no row it opens with every
    stream's outcome (round 9).
    """
    if not isinstance(report, dict) or not isinstance(dest_summary, dict):
        return report
    msg = str(report.get("message") or "")
    note = dest_summary.get("source_filter_matched_no_rows")
    if note and msg.startswith(_NOOP_HEADLINE):
        _head, sep, rest = msg.partition("destination unchanged")
        msg = f"{note} Destination unchanged{rest}" if sep else str(note)
    streams = [s for s in (dest_summary.get("streams") or []) if isinstance(s, dict)]
    if dest_summary.get("multi_stream") and len(streams) > 1 and any(
        s.get("source_filter_matched_no_rows") for s in streams
    ):
        outcomes = "; ".join(
            f"{s.get('name')!r} 0 rows (the row filter kept none of the rows it read)"
            if s.get("source_filter_matched_no_rows")
            else f"{s.get('name')!r} {int(s.get('records_processed') or 0):,} row(s) written"
            for s in streams
        )
        msg = f"{len(streams)} streams: {outcomes}. Last stream: {msg}"
    return report if msg == str(report.get("message") or "") else {**report, "message": msg}


def refuse_missing_filter_columns(request: Any, job_id: str, mongo: Any, columns: Iterable[Any], fmt: str | None):
    """A failed ``TransferResult`` (job marked failed) when the filter names a missing column, else None."""
    reason = missing_filter_column_refusal(request, list(columns or []), fmt)
    if not reason:
        return None
    from src.transfer.models import TransferResult

    mongo.update_job_status(job_id, "failed", error=reason, phase="failed")
    return TransferResult(success=False, error=reason, operation=request.operation, job_id=job_id)


def absent_field_warning(read_as: Any, source_engine_name: str, filter_text: str) -> str:
    """The run warning for document fields the read never held, or ``""``."""
    if not isinstance(read_as, dict) or not is_document_engine(source_engine_name):
        return ""
    absent = [str(k) for k, v in read_as.items() if not v]
    if not absent:
        return ""
    return (
        f"Filter field(s) {', '.join(repr(a) for a in absent)} were not among the source fields this "
        f"run listed, so documents without them were judged as missing (NULL) by the row filter "
        f"({filter_text}). Check the field name if that is not what you meant."
    )


__all__ = [
    "absent_field_warning",
    "case_twin_columns",
    "filter_matched_no_rows",
    "incremental_pass_kept_none",
    "name_filter_matched_none",
    "catalog_is_complete",
    "columns_are_complete",
    "is_document_engine",
    "missing_filter_column_refusal",
    "missing_filter_columns",
    "multi_stream_filter_refusal",
    "refuse_stream_filter_columns",
    "refuse_missing_filter_columns",
    "source_engine",
]
