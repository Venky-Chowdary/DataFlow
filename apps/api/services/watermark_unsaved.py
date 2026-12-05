"""A route watermark MongoDB refused after the rows landed (round 14, items 2 and 3).

Round 13 made a refused watermark write raise :class:`WatermarkNotSaved`
instead of falling back to the file store. Where the route saves its mark
after the rows are written, that left two dishonest outcomes:

* the buffered path (file export) saves the mark after Gate-8 passed; the
  refusal was filed as a post-commit warning, the run read plain green with
  "the run stops here", and the next run exported the rows again, green too;
* the streaming database and file routes save it as the read ends; the run
  failed with "the run stops here" although the rows had landed, and every
  later append was refused as "the destination changed since the last
  verified run ... modified outside this pipeline" — our own rows, blamed on
  someone else.

The route's own saves now go through :func:`save_after_rows`: a refusal is
recorded on the run's summary and the run goes on to verify what it wrote.
A verified run then reads ``completed_with_warnings`` and says so:
"N row(s) were delivered but the watermark was not saved". What the next
run does is said too:

* an incremental append into a database table keeps the destination's
  continuity baseline (the rows are this pipeline's own, verified). The
  next run first saves the watermark this run reached, and only when the
  destination is still exactly what this run left (the continuity check
  proved it) and the stored mark is still the one this run started from.
  It then goes on from there and does not load these rows again;
* any other route (a file export, an upsert) delivers them again: at least
  once, never lost.
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)

#: On a run's destination summary: the mark this run reached and could not save.
KEY = "watermark_not_saved"
#: On a run's destination summary: the last mark this run did save (stored form).
_SAVED = "watermark_saved_by_run"
#: The continuity store record the next append completes the mark from.
PENDING_PREFIX = "unsaved_watermark:"


def _as_stored(value: Any, metadata: dict[str, Any] | None) -> str:
    """``value`` as :func:`set_watermark` stores it (a zoned cursor in UTC)."""
    from connectors.cursor_bind import declared_type_is_zone_bearing
    from services.sync_cursor import canonical_cursor_bookmark

    text = str(value)
    return canonical_cursor_bookmark(text) if declared_type_is_zone_bearing((metadata or {}).get("cursor_type")) else text


def save_after_rows(
    summary: Any, cursor_key: str, watermark: Any, *, metadata: dict[str, Any] | None = None, before: Any = None,
) -> bool:
    """Save the route's mark; a refusal is recorded on ``summary``, never raised.

    ``before`` is the mark the run started from, as it was read from the store.
    Returns whether the mark was saved.
    """
    from services.sync_cursor import WatermarkNotSaved, set_watermark

    try:
        set_watermark(cursor_key, str(watermark), metadata=metadata)
    except WatermarkNotSaved as exc:
        if not isinstance(summary, dict):
            raise
        cause = exc.__cause__
        summary[KEY] = {
            "cursor_key": cursor_key,
            "watermark": str(watermark),
            "metadata": dict(metadata or {}),
            "stored": summary.get(_SAVED, None if before in (None, "") else str(before)),
            "error": type(cause).__name__ if cause is not None else type(exc).__name__,
        }
        logger.error("watermark %s not saved after the rows landed: %s", cursor_key, summary[KEY]["error"])
        return False
    if isinstance(summary, dict):
        summary[_SAVED] = _as_stored(watermark, metadata)
        summary.pop(KEY, None)  # a later save of this run went through
    return True


def record_refusal(summary: Any, exc: BaseException, *, cursor_key: str = "") -> None:
    """A refusal raised past :func:`save_after_rows` (a post-commit step): record it."""
    if isinstance(summary, dict) and KEY not in summary:
        cause = exc.__cause__
        summary[KEY] = {
            "cursor_key": cursor_key or str(getattr(exc, "cursor_key", "") or ""),
            "watermark": "",
            "metadata": {},
            "stored": None,
            "error": type(cause).__name__ if cause is not None else type(exc).__name__,
        }


def unsaved(summary: Any) -> dict[str, Any] | None:
    entry = summary.get(KEY) if isinstance(summary, dict) else None
    return entry if isinstance(entry, dict) else None


def note(summary: Any, rows: Any) -> str:
    """The sentence a verified run whose mark was refused carries (``""``: saved)."""
    entry = unsaved(summary)
    if entry is None:
        return ""
    try:
        count = f"{int(rows):,}"
    except (TypeError, ValueError):
        count = "This run's"
    head = (
        f"{count} row(s) were delivered but the watermark was not saved "
        f"(MongoDB refused it: {entry.get('error') or 'error'}); "
    )
    if entry.get("next_run") == "completes":
        return head + (
            "the next run saves it first, as long as the destination still holds exactly what this "
            "run left and the stored mark has not moved, and does not deliver these rows again."
        )
    return head + "the next run will deliver them again."


def apply_to_success(fields: dict[str, Any], status: str) -> str:
    """Stamp the refusal on a verified run's terminal fields; returns the status to write."""
    summary = fields.get("destination_summary")
    sentence = note(summary, fields.get("records_processed"))
    if not sentence:
        return status
    fields["post_commit_warnings"] = [*(fields.get("post_commit_warnings") or []), sentence]
    fields["message"] = f"{fields.get('message') or ''} {sentence}".strip()
    recon = fields.get("reconciliation")
    if isinstance(recon, dict):
        recon["message"] = f"{recon.get('message') or ''} {sentence}".strip()
        recon[KEY] = True
    entry = unsaved(summary) or {}
    # The job names the mark the route still stands at, never the refused one.
    fields["cursor_value"] = entry.get("stored")
    return "completed_with_warnings" if status == "completed" else status


def pending_from(summary: Any) -> dict[str, Any] | None:
    """What the next append completes, when this run's mark was refused after a full save attempt."""
    entry = unsaved(summary)
    if entry is None or not entry.get("cursor_key") or not entry.get("watermark"):
        return None
    return entry


def complete_pending(target: Any, baseline: dict[str, Any] | None) -> Any:
    """Before an append writes: save the mark a verified earlier run could not.

    Returns a :class:`ContinuityViolation` when the mark still cannot be saved
    (nothing is written), else ``None``. The destination already matched its
    baseline (the caller's continuity check), so it holds exactly the rows the
    run that recorded the baseline left.
    """
    from services.append_continuity import clear_baseline, load_baseline

    key = PENDING_PREFIX + target.key
    entry = load_baseline(key)
    if not entry:
        return None
    job = str(entry.get("job_id") or "")
    if not baseline or str(baseline.get("job_id") or "") != job:
        # A later verified run re-baselined the table: its own mark stands.
        clear_baseline(key)
        return None
    from services.sync_cursor import WatermarkNotRead, WatermarkNotSaved, get_watermark, set_watermark

    cursor_key = str(entry.get("cursor_key") or "")
    try:
        stored = get_watermark(cursor_key)
        if (stored or None) != (entry.get("stored") or None):
            logger.warning(
                "unsaved watermark of job %s not completed: the stored mark moved since (%s)", job, cursor_key,
            )
            clear_baseline(key)
            return None
        set_watermark(cursor_key, str(entry.get("watermark")), metadata=dict(entry.get("metadata") or {}))
    except (WatermarkNotRead, WatermarkNotSaved) as exc:
        return _still_unsaved(target, job, exc)
    from services.audit_log import append_audit_event

    append_audit_event(
        action="append_continuity.unsaved_watermark_completed",
        resource=f"table:{target.table}",
        actor="system",
        level="info",
        outcome="success",
        details={"table": target.table, "job_id": job, "cursor_key": cursor_key},
    )
    clear_baseline(key)
    return None


def _still_unsaved(target: Any, job: str, exc: BaseException) -> Any:
    from services.append_continuity import CONTINUITY_ERROR_CODE, ContinuityViolation
    from services.sync_cursor import WatermarkNotRead

    cause = exc.__cause__ or exc
    verb = "read" if isinstance(exc, WatermarkNotRead) else "saved"
    message = (
        f"The rows job {job or 'unknown'} delivered to '{target.table}' are in place and verified, but the "
        f"watermark it reached is not saved yet, and MongoDB could not be {'read' if verb == 'read' else 'written'} "
        f"now ({type(cause).__name__}). Nothing was written; the destination is unchanged. Run again once "
        "MongoDB answers: that run saves the watermark first and goes on from there."
    )
    return ContinuityViolation(
        message,
        {
            "reason": "unsaved_watermark",
            "error_code": CONTINUITY_ERROR_CODE,
            "verification_status": "failed",
            "table": target.table,
            "mismatch": "unsaved_watermark",
            "unsaved_job_id": job,
        },
    )
