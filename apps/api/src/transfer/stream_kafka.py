"""Kafka consumer-offset ledger for a streamed run (re-exported by src.transfer.stream)."""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger("src.transfer.stream")


def _kafka_accumulate_offsets(
    dest_summary: dict[str, Any], kafka_cursor: dict[str, Any]
) -> dict[str, Any]:
    """Accumulate a run's uncommitted Kafka offsets (D85).

    Merges the chunk's ``pending_offsets`` with everything already accumulated
    in ``dest_summary['kafka_offsets']`` (max offset wins per partition), stamps
    the cumulative range back on the cursor and on the job record, and returns
    the updated cursor. Nothing here commits to the broker — the engine commits
    the group offsets exactly once after the job is accepted.
    """
    merged: dict[tuple[str, int], int] = {}

    def _add(items: Any) -> None:
        for item in items or []:
            try:
                key = (str(item["topic"]), int(item["partition"]))
                merged[key] = max(merged.get(key, -1), int(item["offset"]))
            except (KeyError, TypeError, ValueError):
                continue

    prev = dest_summary.get("kafka_offsets") or {}
    _add(prev.get("pending_offsets"))
    _add(kafka_cursor.get("pending_offsets"))
    cumulative = [
        {"topic": t, "partition": p, "offset": o}
        for (t, p), o in sorted(merged.items())
    ]
    kafka_cursor = {**kafka_cursor, "pending_offsets": cumulative}
    dest_summary["kafka_offsets"] = {
        "group_id": kafka_cursor.get("group_id"),
        "topic": kafka_cursor.get("topic"),
        # Job audit: the broker position the run started from (the uncommitted
        # range carried in by a resumed run) and the end offsets committed on
        # acceptance.
        "start_offsets": prev.get("start_offsets") or prev.get("pending_offsets") or [],
        # Where this run began reading: "earliest" (a full refresh, or no
        # committed position) or "committed" (an incremental continuation).
        "start_position": prev.get("start_position") or kafka_cursor.get("start_position"),
        "pending_offsets": cumulative,
    }
    return kafka_cursor


#: Sync modes whose earlier pages stay in the destination when a later page
#: fails (no overwrite, no history rewrite): their offsets may be committed.
_KEEPS_LANDED_PAGES = frozenset({"full_refresh_append", "incremental_append", "upsert", "incremental_deduped"})


def _kafka_read_position(prev: Any, new: Any) -> Any:
    """The cumulative read position after a page (max offset per partition).

    A page's cursor names only the partitions that page read, so the next
    read (and the page's own landed position) carries every partition read
    so far. A read that consumed nothing ends the read as before, but keeps
    the position (marked exhausted) for the pages still to be applied.
    """
    if not prev:
        return new
    if not new:
        return {**prev, "exhausted": True}
    merged: dict[tuple[str, int], int] = {}
    for item in [*(prev.get("pending_offsets") or []), *(new.get("pending_offsets") or [])]:
        try:
            key = (str(item["topic"]), int(item["partition"]))
            merged[key] = max(merged.get(key, -1), int(item["offset"]))
        except (KeyError, TypeError, ValueError):
            continue
    return {**new, "pending_offsets": [
        {"topic": t, "partition": p, "offset": o} for (t, p), o in sorted(merged.items())]}


def _kafka_note_page_cursor(run: Any, idx: int) -> None:
    """Remember the read position after page ``idx`` (called as it is prepared).

    On a parallel destination page N+1 is read before page N is applied, so
    the run's read cursor is ahead of what landed; each page keeps its own.
    """
    if getattr(run.cur, "kafka_cursor", None):
        run.cur.kafka_page_cursors[idx] = run.cur.kafka_cursor


def _kafka_landed_page(run: Any, idx: int, checkpoint: Any, result: dict[str, Any]) -> None:
    """D85/D286 review — count the offsets of a page that was applied, never more.

    Consumer offsets are never committed inside a run. Each applied page moves
    the job's ``pending_offsets`` and the checkpoint's ``kafka_cursor`` to the
    read position *after that page* — not the run's read cursor, which on a
    parallel destination is already pages ahead (a failed run then committed
    offsets past rows that never landed: lost for good). Pages apply in order
    and a failure applies only the contiguous written prefix, so the position
    never passes a gap. A page after which a buffering recipe step still holds
    rows does not move it: those rows are not written yet. The engine commits
    ``pending_offsets`` on acceptance, or up to the kept pages on failure.
    """
    page = run.cur.kafka_page_cursors.pop(idx, None) or run.cur.kafka_cursor
    if run.cfg.src_type != "kafka" or not page or int(result.get("shape_page_held") or 0):
        return
    checkpoint.kafka_cursor = _kafka_accumulate_offsets(run.tally.dest_summary, page)


def _kafka_failure_offset_note(
    src_type: str, dest_summary: dict[str, Any], exc: BaseException, *, sync_mode: str = "",
    rows_written: int = 0,
) -> None:
    """D85 — a failed Kafka run's message must state the offset position.

    Group offsets are never committed inside a run, so on failure the broker
    position is untouched; the exception carries the pending range so the
    operator sees exactly where consumption will resume.

    ``pending_offsets`` only ever holds the end offsets of pages whose write
    was applied (accumulated after the page's checkpoint). When the failed run
    keeps those pages (an append or incremental mode whose undo removed
    nothing), the range is stamped on ``exc.kafka_landed_offsets`` so the
    engine can commit it once every rollback has run: offsets up to what landed,
    never past it, as a SQL source's per-batch watermark does (D286 review).
    """
    if src_type != "kafka":
        return
    offsets = dest_summary.get("kafka_offsets") or {}
    pending = offsets.get("pending_offsets") or []
    if not pending:
        return
    exc.args = (
        *exc.args,
        f"Kafka consumer offsets NOT committed (pending: {pending}); "
        "the next run re-reads from the last committed position.",
    )
    from services.error_handling import TransferCancelled
    from services.sync_cursor import normalize_sync_mode

    if (
        isinstance(exc, TransferCancelled)
        or normalize_sync_mode(sync_mode, default="") not in _KEEPS_LANDED_PAGES
        or dest_summary.get("partial_batch_removed")
        or dest_summary.get("partial_batch_undo") in ("cleared", "restored", "multi_stream")
        or getattr(exc, "destination_restored", False)
    ):
        return
    measured = getattr(exc, "rows_committed_measured", None)
    kept = measured if isinstance(measured, int) else int(rows_written or 0)
    if kept <= 0:
        return  # counted or tallied, nothing of this run is in the destination
    setattr(exc, "kafka_landed_offsets", {
        "group_id": offsets.get("group_id"), "topic": offsets.get("topic"),
        "pending_offsets": [dict(item) for item in pending], "rows_kept": kept,
    })
