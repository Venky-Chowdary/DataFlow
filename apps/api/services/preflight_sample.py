"""Validate sample rows read by the engine's own source reader.

Gate-5/8/9, the locale and profile passes, and the destination collision probe
all judge "the rows about to be written". When a caller posts no sample — the
copilot's sampler failed, or a client never fetched one — every one of them was
judging nothing, and Gate-8 blocked with "load a source sample" on a table
holding rows, without saying why the sample was missing (DEF-B-004 on MySQL).

The reader here is the one Execute uses (``read_source_database``), so Validate
judges what Execute reads rather than a second query planner's idea of it. A
read that fails returns its reason; the caller surfaces it, never a silent
empty list.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Sized
from dataclasses import dataclass, field
from itertools import chain
from typing import Any, Mapping

logger = logging.getLogger(__name__)

_SAMPLED_KINDS = frozenset({"database", "cloud"})

#: Relational sources whose raw preview query cannot carry what the Execute
#: reader carries. MySQL ``TIMESTAMP`` digits are a stored UTC instant: the
#: reader attaches UTC, the preview returns them as a naive wall clock, and
#: ``TIMESTAMPTZ`` refuses a naive value (D171). SQL Server stays on its
#: bounded ``TOP n`` preview: the reader sorts a heap and counts the table. The
#: preview carries DATETIME2(7)'s seventh digit itself
#: (``connectors.sqlserver_tick.seven_digit_sample_sql``, D372).
PREVIEW_UNFAITHFUL_SOURCE_TYPES = frozenset({"mysql"})


@dataclass(frozen=True)
class EngineSample:
    rows: list[dict[str, Any]] = field(default_factory=list)
    #: Why no rows were read; empty when the read ran (an empty table is rows=[]).
    unavailable_reason: str = ""
    attempted: bool = False
    #: The read succeeded and the source returned no row at all (before any
    #: row filter) — a measured empty population, not a missing sample.
    measured_empty: bool = False
    #: Execute's own reader raised. The source is not readable — distinct from
    #: a row filter that matched nothing, which is a data fact, not a failure.
    read_failed: bool = False
    #: The taxonomy code of a failed read (``services.error_taxonomy``).
    error_code: str = ""


def peek_population_empty(population: Any) -> tuple[Any, bool]:
    """``(population, is_empty)`` without consuming a lazy population.

    A stored upload or Execute's in-memory batch is the whole population, so
    an empty one is a measured empty source — a header-only file — rather than
    a sample nobody fetched.
    """
    if population is None:
        return None, False
    if isinstance(population, Sized):
        return population, len(population) == 0
    it = iter(population)
    first = next(it, _END)
    if first is _END:
        return [], True
    return chain((first,), it), False


_END = object()


_PRIVILEGE_READ_RE = re.compile(
    r"permission denied|insufficient privilege|\b42501\b|lacks select|must be owner",
    re.IGNORECASE,
)


def source_read_is_privilege_denial(reason: str) -> bool:
    """True when a failed read is a grant problem, not an empty table.

    A catalog can list columns the role cannot SELECT. Treating that as
    "source readable" let Validate offer a cast contract for a table the
    login will never be allowed to read.
    """
    return bool(_PRIVILEGE_READ_RE.search(reason or "")) or "doesn't have SELECT" in (reason or "")


def _pattern_sample(endpoint: Any, limit: int) -> list[dict] | None:
    """Rows from each file of a prefix/glob source, as Execute peeks them.

    One GET on ``sales/2026-10/`` is "matches 2 objects", so Studio Validate
    held every prefix source on G1 (QA demo 1030). The engine's own peek
    reads the set file by file; Validate reads the same. None = not a pattern.
    """
    fmt = str(getattr(endpoint, "format", "") or "").lower()
    table = str(getattr(endpoint, "table", "") or "")
    if not table:
        return None
    from services.file_pickup import is_file_pattern

    if not is_file_pattern(table):
        return None
    try:
        from src.transfer.connector_capabilities import resolve_driver_type
        from src.transfer.source_peek import peek_stream_source
    except ImportError:  # pragma: no cover - api root on PYTHONPATH
        from transfer.connector_capabilities import resolve_driver_type
        from transfer.source_peek import peek_stream_source

    if resolve_driver_type(fmt) not in {"s3", "gcs", "adls", "sftp"}:
        return None
    _cols, _schema, _total, rows = peek_stream_source(endpoint)
    return [
        {k: v for k, v in dict(r).items() if k != "_df_file"} for r in rows[:limit]
    ]


def engine_sample_rows(
    *,
    source_kind: str,
    source_format: str = "",
    source_connector_id: str = "",
    source_config: Mapping[str, Any] | None = None,
    source_table: str = "",
    limit: int,
    source_filter: Mapping[str, Any] | None = None,
) -> EngineSample:
    """Up to ``limit`` source rows through the Execute reader, or the reason not.

    Callable extracts are peeked by their own planner and file sources carry
    their stored rows, so neither is read here.
    """
    kind = (source_kind or "").strip().lower()
    table = str(source_table or "").strip()
    if kind not in _SAMPLED_KINDS or not table or limit <= 0:
        return EngineSample()
    if not (source_connector_id or source_config):
        return EngineSample()
    from services.procedure_source import is_callable_source

    if is_callable_source(source_config):
        return EngineSample()
    try:
        from src.transfer.adapters import read_source_database
        from src.transfer.models import EndpointConfig
    except ImportError:  # pragma: no cover - api root on PYTHONPATH
        from transfer.adapters import read_source_database
        from transfer.models import EndpointConfig

    data = dict(source_config or {})
    if source_connector_id:
        data["connector_id"] = source_connector_id
    data.setdefault("table", table)
    data.setdefault("collection", table)
    if source_format:
        data.setdefault("format", source_format)
        data.setdefault("type", source_format)
    try:
        endpoint = EndpointConfig.from_dict(kind, data)
        records = _pattern_sample(endpoint, limit)
        if records is None:
            records, _headers, _schema = read_source_database(
                endpoint, limit=limit, raise_on_truncate=False
            )
    except Exception as exc:  # noqa: BLE001 — the reason is the product output
        logger.warning("Validate source sample read failed for %s: %s", table, exc)
        from services.error_taxonomy import classify

        # ERR-9: the reason is the taxonomy's copy, never the probe SQL.
        named = classify(exc, side="source", phase="read", engine=source_format, object={"table": table})
        return EngineSample(
            unavailable_reason=named.text if named is not None else "the source read failed",
            attempted=True,
            read_failed=True,
            error_code=named.code if named is not None else "",
        )
    rows = [dict(r) for r in (records or [])[:limit] if isinstance(r, Mapping)]
    if not rows:
        return EngineSample(attempted=True, measured_empty=True)
    if source_filter:
        from services.row_filter import apply_row_filter

        read = len(rows)
        from services.filter_column_presence import source_engine

        rows = apply_row_filter(rows, dict(source_filter), engine=source_engine(source_format) or None)
        if not rows:
            return EngineSample(
                unavailable_reason=(
                    f"none of the first {read} source row(s) match the row filter, "
                    "so there is no sample to validate"
                ),
                attempted=True,
            )
    return EngineSample(rows=rows, attempted=True)


#: Documents Validate reads for the drop lineage of a document source (D443).
FLATTEN_RECORD_SAMPLE = 1000


def _recipe_drops_a_column(recipe: Any) -> bool:
    steps = recipe.get("steps") if isinstance(recipe, Mapping) else recipe
    return any(
        isinstance(s, Mapping)
        and str(s.get("op") or s.get("type") or "").strip().casefold() == "drop_column"
        and s.get("enabled", True)
        for s in (steps if isinstance(steps, (list, tuple)) else ())
    )


def source_flatten_record(
    recipe: Any,
    *,
    source_format: str = "",
    source_connector_id: str = "",
    source_config: Mapping[str, Any] | None = None,
    source_table: str = "",
) -> dict[str, Any] | None:
    """The document reader's own flatten record, for Validate's recipe image.

    Execute drops what a real sub-document was flattened into (D443). Validate
    shows the same columns by reading through the same reader — with the
    connector's own config, so ``flatten_nested=false`` records nothing — never
    by re-parsing JSON-looking sample strings. ``None`` when the recipe drops
    no column, the source does not flatten, or the read failed (the image then
    keeps every column; Execute's own record decides at run time).
    """
    from services.flatten_protection import FLATTENING_SOURCES

    try:
        from src.transfer.connector_capabilities import resolve_driver_type
    except ImportError:  # pragma: no cover - api root on PYTHONPATH
        from transfer.connector_capabilities import resolve_driver_type

    table = str(source_table or "").strip()
    if not table or not _recipe_drops_a_column(recipe):
        return None
    if resolve_driver_type(str(source_format or "")) not in FLATTENING_SOURCES:
        return None
    if not (source_connector_id or source_config):
        return None
    try:
        from src.transfer.adapters import read_source_database
        from src.transfer.models import EndpointConfig
    except ImportError:  # pragma: no cover - api root on PYTHONPATH
        from transfer.adapters import read_source_database
        from transfer.models import EndpointConfig

    data = dict(source_config or {})
    if source_connector_id:
        data["connector_id"] = source_connector_id
    data.setdefault("table", table)
    data.setdefault("collection", table)
    data.setdefault("format", source_format)
    data.setdefault("type", source_format)
    stamp: dict[str, Any] = {}
    try:
        read_source_database(
            EndpointConfig.from_dict("database", data),
            limit=FLATTEN_RECORD_SAMPLE,
            raise_on_truncate=False,
            stamp_total=stamp,
        )
    except Exception as exc:  # noqa: BLE001 — Execute's reader decides at run time
        logger.info("Validate flatten-record read failed for %s: %s", table, exc)
        return None
    record = stamp.get("flatten_record")
    return dict(record) if isinstance(record, dict) else None
