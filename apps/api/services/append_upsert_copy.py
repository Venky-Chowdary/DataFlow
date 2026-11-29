"""COPY for an append whose duplicate_policy is upsert (re-review of 5da8ac46b).

An append with ``duplicate_policy = upsert`` keeps one row per key: the R6
refusal names it as the remedy, and grandfathered keyed incremental_append
schedules carry it. A plain insert COPY collides on a changed key, so those
runs went row by row. An incremental one is exactly the staged MERGE of
``incremental_deduped`` (binary COPY into staging, then ON CONFLICT on the key)
when the destination enforces that key, or does not exist yet and is created
with it by that route. PostgreSQL -> PostgreSQL today (its summary carries the
policy, so Gate-8 judges the MERGE by key); any other route or shape keeps the
row path.
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)


def append_upsert_merge_mode(
    *, src_type: str, mode: str, incremental_copy: bool, incremental_key: str, mappings: Any,
    dest_type: str, dest_cfg: Any, destination: Any, source: Any,
) -> str:
    """The COPY mode that merges this append on its key, or ``""`` for the row path.

    PostgreSQL -> PostgreSQL only: that route stamps the policy on its summary,
    so Gate-8 judges the MERGE by key exactly as it judges the row path's upsert.
    """
    pg = {"postgresql", "postgres"}
    if str(src_type or "").lower() not in pg or str(dest_type or "").lower() not in pg:
        return ""
    if not incremental_copy or mode != "incremental_append" or not str(incremental_key or ""):
        return ""
    from services.sync_cursor import map_source_to_target

    target = str(map_source_to_target(incremental_key, list(mappings or [])) or "")
    if not target:
        return ""
    try:
        from services.dest_precount import destination_table_exists
        from services.dialect_profiles import schema_from_cfg
        from src.transfer.stream import _source_name, resolve_dest_table
        from src.transfer.stream_resume_append import destination_enforces_key

        table = resolve_dest_table(dest_type, destination, _source_name(source))
        exists = destination_table_exists(
            dest_type, dict(dest_cfg or {}), schema=schema_from_cfg(dest_type, dict(dest_cfg or {})),
            table_name=str(table),
        )
        if exists is False:
            return "incremental_deduped"
        if exists and destination_enforces_key(dest_type, dest_cfg, str(table), [target]):
            return "incremental_deduped"
    except Exception:  # noqa: BLE001 - unknown keeps the row path
        logger.debug("append-upsert COPY probe failed", exc_info=True)
    return ""
