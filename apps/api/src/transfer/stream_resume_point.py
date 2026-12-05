"""Where a streamed run may resume from (re-exported by src.transfer.stream).

F1 (D286 review r4): a buffering recipe step (dedupe keep-last, sort,
aggregate, rank) holds rows until the read ends. The stream saved its
checkpoint (source offset / keyset bookmark / cursor) and advanced the route
watermark after every page it read, held rows included. A crash then lost
them for good: the resume started past them with an empty buffer (SQLite and
MariaDB sources lost pages 1-2, Kafka the probe page). The resume point now
moves only with pages after which nothing is held, the same rule as the Kafka
offsets: everything before it was written (or quarantined, or removed by the
recipe), everything after it is read again.
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger("src.transfer.stream")

#: The job note a held page leaves: why a resume re-reads from an earlier page.
HELD_RESUME_NOTE = (
    "A buffering recipe step held {held:,} row(s) that are written only when the "
    "read ends; the resume point stays at the last page after which no row was "
    "held{where}, so a resume or retry reads those rows again instead of skipping them."
)


def _hold_resume_point(run: Any, idx: int, held: int, on_checkpoint: Any) -> bool:
    """True when page ``idx`` was applied while a buffering step still holds rows.

    Then the saved checkpoint, the route watermark and the Kafka position stay
    where the last page with an empty buffer left them (none: the resume starts
    from the first row, which the resume contract allows for a convergent
    upsert or a run that wrote nothing), and the caller saves nothing. The
    run's progress is still reported, without a checkpoint, so the job does not
    look stalled and a cancel still arrives. False (nothing held): the caller
    saves the checkpoint through this page, the new resume point.
    """
    summary = run.tally.dest_summary
    if not held:
        run.cur.resume_point_page = idx
        summary.pop("resume_point_note", None)
        return False
    run.cur.kafka_page_cursors.pop(idx, None)
    last = run.cur.resume_point_page
    summary["resume_point_note"] = HELD_RESUME_NOTE.format(
        held=int(held), where=f" (page {last})" if last is not None else " (none yet: the first row)"
    )
    if on_checkpoint:
        on_checkpoint(idx, run.cfg.chunks, run.tally.written)
    return True


#: Checkpoint counters that account for a row read before the saved position.
_ACCOUNTED = ("rows_processed", "rejected_rows", "rows_removed_on_read", "rows_source_filtered",
              "rows_cursor_bounded")


def _unsafe_resume_point(run: Any, checkpoint: Any) -> str:
    """Why ``checkpoint`` cannot be resumed from, or ``""`` when it can.

    Kafka: its read position is ``kafka_cursor``; ``offset`` and ``chunk_index``
    only count rows, so a checkpoint that counted rows but holds no position
    made the resume continue from the probe page's cursor (the probe page was
    never read again). Every other source: a run with a recipe whose checkpoint
    is past rows it accounts for none of (nothing written, rejected, removed,
    filtered or bounded) was saved while a buffering step held them, by a
    build before F1; resuming from it skips them for good.
    """
    offset = int(checkpoint.offset or 0)
    if run.cfg.src_type == "kafka":
        if not checkpoint.kafka_cursor and (offset or int(checkpoint.chunk_index or 0)):
            return (f"the saved checkpoint counted {offset:,} row(s) but holds no Kafka consumer "
                    "position; the run re-reads from the consumer group's committed offsets")
        return ""
    if run.cfg.shape_runner is None or offset <= 0:
        return ""
    if any(int(getattr(checkpoint, name, 0) or 0) for name in _ACCOUNTED):
        return ""
    return (f"the saved checkpoint is past {offset:,} source row(s) of which it wrote, rejected or "
            "removed none (a recipe step held them when an earlier build saved it); the run "
            "restarts from the first row")


def _checkpoint_resume_point(run: Any, checkpoint: Any, checkpoint_service: Any = None) -> Any:
    """The checkpoint a resume may start from (F1), for every source.

    A checkpoint that would skip rows never written (``_unsafe_resume_point``)
    is replaced by a fresh one — the run starts from the first row (Kafka: the
    group's committed offsets) — when the resume contract allows a restart from
    zero: a convergent write (upsert, overwrite, an insert resumed by its key)
    or a job that committed no rows. Otherwise the resume is refused with the
    contract's reason, never resumed past those rows. Either way it is logged.
    """
    why = _unsafe_resume_point(run, checkpoint) if checkpoint is not None else ""
    if not why:
        return checkpoint
    from services.execution_engine_contract import committed_rows_of, decide_resume
    from src.transfer.resume_state import RESUMED_PASS_ATTR

    from .stream import Checkpoint

    try:
        job = checkpoint_service._mongo().get_job(checkpoint.job_id) if checkpoint_service else None
    except Exception:  # noqa: BLE001 - unknown is not zero: the contract fails closed
        job = None
    rows, known = committed_rows_of(job)
    decision = decide_resume(
        resume_requested=True, checkpoint_has_progress=False, rows_committed=rows,
        rows_committed_known=known,
        sync_mode="upsert" if run.cfg.write_mode == "upsert" else run.cfg.effective_sync,
    )
    note = f"Resume: {why} instead of skipping rows that were never written."
    if not decision["allowed"]:
        logger.warning("Resume refused (job=%s): %s", checkpoint.job_id, why)
        raise ValueError(f"Resume refused: {why.split(';')[0]}, so resuming from it would skip "
                         f"rows that were never written. {decision['reason']}")
    logger.warning("%s (job=%s)", note, checkpoint.job_id)
    run.cfg.resume_note = note
    fresh = Checkpoint(job_id=checkpoint.job_id)
    setattr(fresh, RESUMED_PASS_ATTR, getattr(checkpoint, RESUMED_PASS_ATTR, False))
    return fresh
