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


def _kafka_resume_point(run: Any, checkpoint: Any) -> Any:
    """A Kafka checkpoint with progress but no consumer position starts over.

    The read position of a Kafka run is ``kafka_cursor``; ``offset`` and
    ``chunk_index`` only count rows. A checkpoint that counted pages but holds
    no position (saved while a buffering step held every row, by a build
    before F1) made the resume continue from the probe page's cursor: the
    probe page itself was never read again, and its rows were lost. The resume
    re-reads from the consumer group's committed offsets instead (nothing is
    committed past an unwritten row), with fresh counters, and says so.
    """
    if checkpoint is None or run.cfg.src_type != "kafka" or checkpoint.kafka_cursor:
        return checkpoint
    if not (int(checkpoint.offset or 0) or int(checkpoint.chunk_index or 0)):
        return checkpoint
    from src.transfer.resume_state import RESUMED_PASS_ATTR

    from .stream import Checkpoint

    note = (
        f"Resume: the saved checkpoint counted {int(checkpoint.offset or 0):,} row(s) "
        "but holds no Kafka consumer position; the run re-reads from the consumer "
        "group's committed offsets instead of skipping rows that were never written."
    )
    logger.warning("%s (job=%s)", note, checkpoint.job_id)
    run.cfg.resume_note = note
    fresh = Checkpoint(job_id=checkpoint.job_id)
    setattr(fresh, RESUMED_PASS_ATTR, getattr(checkpoint, RESUMED_PASS_ATTR, False))
    return fresh
