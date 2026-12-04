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
"""

from __future__ import annotations

from dataclasses import replace
from typing import Any

_STORES = frozenset({"s3", "gcs", "adls"})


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
    from src.transfer.adapters import read_source_database

    records: list[dict] = []
    columns: list[str] = []
    schema: dict[str, str] = {}
    for item in ordered_files(listed, keep_last=True):
        rows, cols, types = read_source_database(replace(source, table=item.name, collection=""))
        records.extend(rows)
        for col in cols:
            if col not in columns:
                columns.append(col)
        for col, typ in (types or {}).items():
            # Objects that disagree on a column's type are read as text.
            schema[col] = typ if schema.get(col, typ) == typ else "string"
    if stamp_total is not None:
        stamp_total["total_rows"] = len(records)
        stamp_total["sample_rows"] = len(records)
        stamp_total["keep_last_objects"] = [item.name for item in ordered_files(listed, keep_last=True)]
    return records, columns, schema
