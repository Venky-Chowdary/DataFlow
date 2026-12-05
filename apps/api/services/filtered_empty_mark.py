"""An incremental stream whose row filter has kept no row yet (DW-D442 round 9).

A watermark asserts "every source row at or below this value is at rest in the
destination". A stream whose filter matched none of the rows it read has
nothing at rest, so its destination is legitimately empty — and the reset
guard (:func:`services.preflight_cursor_gate.cursor_destination_reset_issue`)
reads "watermark set + empty destination" as a destination that was wiped.

Round 8 answered that by putting the watermark back to unset, so every run was
a new first pass: a tenant filter on a large table with no row for that tenant
re-read the whole table on every run, without bound. Instead the watermark
advances over the rows the filter judged, and the cursor record carries a
marker::

    metadata["filtered_empty"] = {"filter": <filter digest>, "watermark": <mark>}

It is written only while nothing has ever been delivered on the route: by a
first pass that kept no row, and re-stamped by each later pass that wrote
nothing under a live marker. It holds only while the stored watermark is the
one it was written with and the run's filter has its digest; the reset guard
then accepts an existing table with 0 rows (a missing table is still refused).
Any watermark write that does not carry the marker voids it, in both stores
(:func:`services.sync_cursor.set_watermark`, round 10: the file store merged
metadata and kept a stale marker through a COPY write, so a later truncate
went unseen). Every writer that persists a watermark after delivering rows —
the batch / final / COPY marks, file sinks, CDC, the batch loader — therefore
voids it without knowing it exists; the pass end also clears it explicitly
(:func:`record_filtered_empty` with ``wrote``). A destination that held rows
and was truncated is still refused as a reset, under the old filter or a new one.

A changed filter: when the marker's filter is not the run's and the
destination is still empty, nothing was ever delivered under the old filter,
so the run reads from the start (no row can be appended twice into an empty
table). That is the safe reading of the existing D442 rule for a changed
filter (an upsert schedule's next run is a full pass; an append does not
back-fill rows already past a watermark that guarded delivered rows) for the
one case where no row was delivered. A destination with rows is unaffected.
"""

from __future__ import annotations

import dataclasses
import logging
from typing import Any

logger = logging.getLogger(__name__)

MARK_KEY = "filtered_empty"


def _digest(spec: Any) -> str:
    from services.schedule_request_fields import source_filter_digest

    return source_filter_digest(spec or {})


def _dest_rows(cfg: Any) -> int | None:
    """Rows in this stream's destination table; ``None`` when missing or uncountable."""
    from services.preflight_cursor_gate import countable_dest_rows, dest_object_missing
    from src.transfer.adapters import resolve_dest_table

    try:
        table = resolve_dest_table(cfg.dest_type, cfg.destination, cfg.table)
        if dest_object_missing(cfg.dest_type, cfg.dest_cfg, table) is True:
            return None
        return countable_dest_rows(cfg.dest_type, cfg.dest_cfg, table)
    except Exception:  # noqa: BLE001 - unknown is not empty: the marker then holds for nothing
        logger.debug("filtered-empty destination count unavailable", exc_info=True)
        return None


def honour_filtered_empty(run: Any, scope: Any) -> Any:
    """``scope`` as this run may read it, given the stream's filtered-empty marker.

    Marker live and the same filter: ``filtered_empty_ok`` (the reset guard
    accepts the empty destination). Marker live, another filter, destination
    still empty: an unbounded scope (read from the start). Otherwise unchanged.
    """
    cfg = run.cfg
    watermark = getattr(scope, "watermark", None)
    cursor_key = str(getattr(scope, "cursor_key", "") or "")
    if not cursor_key or watermark in (None, "") or not getattr(cfg, "incremental", False):
        return scope
    try:
        from services.sync_cursor import get_watermark_record

        stored, meta = get_watermark_record(cursor_key)
    except Exception:  # noqa: BLE001 - an unread record vouches for nothing
        return scope
    mark = meta.get(MARK_KEY) if isinstance(meta, dict) else None
    if not isinstance(mark, dict) or str(mark.get("watermark")) != str(stored) or str(stored) != str(watermark):
        return scope
    if str(mark.get("filter") or "") == _digest(getattr(cfg, "source_filter", None)):
        cfg.filtered_empty_ok = True
        return dataclasses.replace(scope, filtered_empty_ok=True)
    if _dest_rows(cfg) != 0:
        return scope
    # Stamped on the stream's summary when the pass ends (record_filtered_empty).
    cfg.filter_changed_reread = (
        "The row filter changed while this stream's destination was still empty under the old "
        f"filter (it had matched no row up to watermark {stored!r}), so this run read the stream "
        "from the start."
    )
    logger.info("row filter changed over an empty filtered destination: reading %s from the start", cursor_key)
    return dataclasses.replace(scope, watermark=None)


def record_filtered_empty(run: Any, cursor_key: str, *, first_pass: bool = False, wrote: bool | None = None) -> None:
    """After a pass that wrote nothing: this route has delivered no row up to its mark.

    Written for a first pass whose filter kept none of the rows it read
    (``first_pass``, from :func:`services.filter_column_presence.filter_matched_no_rows`)
    and re-stamped by a later pass that wrote nothing and started under a live
    marker (its watermark may have advanced over more rows the filter judged).
    A pass that wrote a row clears it: the marker stands only for "nothing was
    ever delivered on this route". The stored watermark is not moved. Every
    pass end also copies the filter-change note :func:`honour_filtered_empty`
    left on ``cfg`` onto the stream's summary.
    """
    cfg = getattr(run, "cfg", None)
    summary = getattr(getattr(run, "tally", None), "dest_summary", None)
    if getattr(cfg, "filter_changed_reread", None) and isinstance(summary, dict):
        summary["filter_changed_reread"] = cfg.filter_changed_reread
    spec = getattr(cfg, "source_filter", None)
    if not (cursor_key and getattr(cfg, "incremental", False)):
        return
    from src.transfer.stream_row_accounting import incremental_pass_empty

    # A pass that wrote clears the marker with or without a filter (one may be dropped later).
    if wrote is None:  # the COPY fast path counts its rows elsewhere and says so (wrote=True)
        wrote = not incremental_pass_empty(run.tally)
    if not (wrote or (spec and (first_pass or getattr(cfg, "filtered_empty_ok", False)))):
        return
    try:
        from services.sync_cursor import get_watermark_record, set_watermark

        stored, meta = get_watermark_record(cursor_key)
        if stored in (None, ""):
            return
        if wrote:  # rows delivered: the marker is void (a merged / kept metadata must not carry it)
            if isinstance((meta or {}).get(MARK_KEY), dict):
                set_watermark(cursor_key, str(stored), metadata={**dict(meta), MARK_KEY: None})
            return
        mark = {"filter": _digest(spec), "watermark": str(stored)}
        if (meta or {}).get(MARK_KEY) == mark:
            return
        set_watermark(cursor_key, str(stored), metadata={**dict(meta or {}), MARK_KEY: mark})
    except Exception:  # noqa: BLE001 - no marker: the next run refuses as a reset, never reads past rows
        logger.warning("filtered-empty marker not recorded for %s", cursor_key, exc_info=True)


__all__ = ["MARK_KEY", "honour_filtered_empty", "record_filtered_empty"]
