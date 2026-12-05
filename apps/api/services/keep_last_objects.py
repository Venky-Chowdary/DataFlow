"""keep_last over a glob or prefix that matches several objects (D402 review, M1).

keep_last reads a record-batch source whole on the buffered route and keeps
the last row of each key. An object-store source naming a glob or prefix
(``in/*.csv``) that matched two objects failed there ("matches 2 objects; a
single-object read cannot stand for the set") although the plan and the
execute response had promised "last is the file with the greatest modified
time, then the file name".

This reads every matched object in that documented order
(:func:`services.file_pickup.ordered_files` with ``keep_last=True``: modified
time, then name, then checksum) and concatenates the rows, so the collapse
that follows keeps the copy from the latest object. A re-run over the same
objects keeps the same copy.

The objects are listed again after the read. An object written, replaced or
added meanwhile (size, ETag or modified time changed) means the order read is
not the order that holds now, so the read starts over, at most
``_ATTEMPTS`` times, and then refuses. The non-streaming row limit applies to
the rows of all objects together.
"""

from __future__ import annotations

from dataclasses import replace
from typing import Any

_STORES = frozenset({"s3", "gcs", "adls"})
_ATTEMPTS = 3


def _store_and_cfg(endpoint: Any) -> tuple[str, dict[str, Any]]:
    from src.transfer.adapters import resolve_connector_config
    from src.transfer.connector_capabilities import resolve_driver_type, source_read_driver

    cfg = resolve_connector_config(endpoint)
    store = source_read_driver(resolve_driver_type(cfg.get("type") or endpoint.format or ""))
    return str(store or "").lower(), cfg


def read_keep_last_objects(request: Any, stamp_total: dict[str, Any] | None = None) -> Any:
    """``(records, columns, schema)`` of every matched object in keep_last order, or ``None``.

    ``None`` leaves the read to the single-object path: no keep_last, not an
    object store, not a pattern, or fewer than two matches.
    """
    from services.duplicate_policy import keep_last_reads_whole

    source = getattr(request, "source", None)
    if source is None or str(getattr(source, "kind", "") or "") != "database":
        return None
    if not keep_last_reads_whole(request):
        return None
    from services.file_pickup import is_file_pattern, list_remote_files, ordered_files

    key = str(source.table or source.collection or "")
    if not key or not is_file_pattern(key):
        return None
    store, cfg = _store_and_cfg(source)
    if store not in _STORES:
        return None
    bucket = str(cfg.get("database") or source.database or "")
    listed = list_remote_files(store, cfg, bucket, key)
    if len(listed) < 2:
        return None
    for _attempt in range(_ATTEMPTS):
        order = ordered_files(listed, keep_last=True)
        whole = _read_in_order(source, order)
        again = list_remote_files(store, cfg, bucket, key)
        if _identities(again) == _identities(listed):
            break
        listed = again  # changed while read: read the set that holds now
    else:
        raise ValueError(
            f"The objects matching {key!r} kept changing while they were read for keep_last "
            f"({_ATTEMPTS} attempts), so which copy of a key is last could not be fixed. "
            "Run again once the writer has finished."
        )
    if stamp_total is not None:
        stamp_total["total_rows"] = len(whole[0])
        stamp_total["sample_rows"] = len(whole[0])
        stamp_total["keep_last_objects"] = [item.name for item in order]
    return whole


def _identities(files: list[Any]) -> set[tuple]:
    return {item.identity() for item in files}


def _read_in_order(source: Any, order: list[Any]) -> tuple[list[dict], list[str], dict[str, str]]:
    from src.transfer.adapters import _NON_STREAMING_ROW_LIMIT, read_source_database

    records: list[dict] = []
    columns: list[str] = []
    schema: dict[str, str] = {}
    for item in order:
        room = _NON_STREAMING_ROW_LIMIT - len(records)
        if room <= 0:
            raise ValueError(
                f"The objects matching {source.table or source.collection!r} hold more than "
                f"{_NON_STREAMING_ROW_LIMIT:,} rows together; keep_last reads them whole and is capped "
                "there. Narrow the pattern, or load without keep_last."
            )
        rows, cols, types = read_source_database(replace(source, table=item.name, collection=""), limit=room)
        records.extend(rows)
        for col in cols:
            if col not in columns:
                columns.append(col)
        for col, typ in (types or {}).items():
            # Objects that disagree on a column's type are read as text.
            schema[col] = typ if schema.get(col, typ) == typ else "string"
    return records, columns, schema
