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


def missing_filter_column_refusal(request: Any, columns: Iterable[Any], fmt: str | None) -> str:
    """Why this run must not start, or ``""``."""
    spec = getattr(request, "source_filter", None)
    if not spec or not columns_are_complete(request, fmt):
        return ""
    missing = missing_filter_columns(spec, columns)
    if not missing:
        return ""
    listed = ", ".join(str(c) for c in list(columns)[:20]) + (" …" if len(list(columns)) > 20 else "")
    names = ", ".join(repr(c) for c in missing)
    return (
        f"Filter column {names} does not exist in the source, so the row filter cannot be "
        f"applied (it would compare every row against NULL). Nothing was written. Columns the "
        f"source has: {listed}. Fix the filter's column name and run again."
    )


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
    "columns_are_complete",
    "is_document_engine",
    "missing_filter_column_refusal",
    "missing_filter_columns",
    "refuse_missing_filter_columns",
    "source_engine",
]
