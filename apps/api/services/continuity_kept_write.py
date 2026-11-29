"""The continuity baseline advances on the pipeline's own kept writes (D370).

An incremental append that fails verification after committing into an
occupied table keeps its rows (``services.batch_undo``: deleting by a partial
key list is not a rollback) and its watermark stays with them, so the next
run does not send them again. The continuity baseline, though, still named
the state before that run, so every later append was refused as "the
destination changed since the last verified run ... added outside this
pipeline" — one false failure wedged the schedule until an operator
re-baselined (QA D123 run 3, D395 run 3).

The failed run now records what it kept: the destination's fingerprint right
after it, and whether its own verification proved those rows wrong. The next
append adopts that fingerprint as its baseline only when all of these hold:

* the destination is exactly what the failed run left (same rows, same value
  digest, same columns) — any later change is still an external change and is
  refused (D370 AC-3);
* the failed run's verification did not prove its rows wrong (no row inside
  its cursor window delivered twice, no boundary duplicate, no value
  mismatch), and the table holds exactly the last verified rows plus the rows
  that run wrote;
* the run adopting it is a NEW job. A same-job automatic retry never adopts
  the rows its own failed attempt kept, and never builds on a baseline adopted
  from them: otherwise the retry turns a genuinely failed job green.

Adoption is audited (``append_continuity.kept_write_adopted``). Rows proven
wrong are refused with that reason; the operator removes them and accepts the
destination (``rebaseline_transfer``), or rebuilds with an overwrite. A run
whose batch was removed leaves the baseline as it was (AC-2): nothing is
recorded.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any

logger = logging.getLogger(__name__)

KEPT_WRITE_PREFIX = "kept_write:"
#: The failed job whose kept rows a baseline was adopted from.
ADOPTED_FROM_KEY = "adopted_from_job"


@dataclass(frozen=True)
class KeptWrite:
    job_id: str
    rows: int
    checksum: str
    algo: str
    columns: Any
    defect: str
    rows_written: int


def _defect(recon: dict[str, Any] | None) -> str:
    """Why the failed run's own verification proved its rows wrong, or ``""``."""
    recon = recon if isinstance(recon, dict) else {}
    if recon.get("window_duplicates"):
        return "rows inside its cursor window are at the destination more than once"
    if recon.get("boundary_duplicates"):
        return "the watermark boundary row was appended twice"
    if recon.get("mismatches"):
        return "its rows differ from the source"
    return ""


def record_kept_write(request: Any, *, dest_summary: Any, recon: Any) -> bool:
    """After a failed incremental append kept its rows: remember the state it left.

    Never raises. Returns whether a kept write was recorded.
    """
    try:
        return _record(request, dest_summary if isinstance(dest_summary, dict) else {}, recon)
    except Exception:  # noqa: BLE001 - recording must never hide the run's failure
        logger.warning("kept-write continuity record skipped", exc_info=True)
        return False


def _record(request: Any, summary: dict[str, Any], recon: Any) -> bool:
    from services.append_continuity import (
        LEGACY_ALGO,
        effective_sync_mode,
        fingerprint,
        load_baseline,
        resolve_targets,
        save_baseline,
        unfinished_append,
    )
    from services.sync_cursor import normalize_sync_mode

    if str(summary.get("partial_batch_undo") or "") != "retained":
        return False
    if normalize_sync_mode(effective_sync_mode(request) or "", default="") != "incremental_append":
        return False
    targets = resolve_targets(request)
    job_id = str(summary.get("job_id") or "")
    if len(targets) != 1 or not job_id:
        return False
    target = targets[0]
    baseline = load_baseline(target.key)
    if not baseline or baseline.get("unreadable") or unfinished_append(target):
        return False
    fp = fingerprint(target, str(baseline.get("algo") or LEGACY_ALGO))
    if fp is None:
        return False
    recon_d = recon if isinstance(recon, dict) else {}
    written = int(recon_d.get("rows_written") or summary.get("rows_written") or 0)
    defect = _defect(recon_d)
    expected = int(baseline.get("rows") or 0) + written
    if not defect and (written <= 0 or int(fp["rows"]) != expected):
        defect = (
            f"the table holds {int(fp['rows']):,} row(s), not the "
            f"{int(baseline.get('rows') or 0):,} the last verified run left plus the "
            f"{written:,} it wrote"
        )
    save_baseline(
        KEPT_WRITE_PREFIX + target.key,
        {**fp, "algo": fp.get("algo") or baseline.get("algo") or LEGACY_ALGO},
        job_id,
        extra={"defect": defect, "rows_written": written},
    )
    return True


def kept_write(target: Any) -> KeptWrite | None:
    from services.append_continuity import LEGACY_ALGO, load_baseline

    entry = load_baseline(KEPT_WRITE_PREFIX + target.key)
    if not entry or not entry.get("checksum"):
        return None
    return KeptWrite(
        job_id=str(entry.get("job_id") or ""),
        rows=int(entry.get("rows") or 0),
        checksum=str(entry.get("checksum") or ""),
        algo=str(entry.get("algo") or LEGACY_ALGO),
        columns=entry.get("columns"),
        defect=str(entry.get("defect") or ""),
        rows_written=int(entry.get("rows_written") or 0),
    )


def clear_kept_write(target: Any) -> None:
    from services.append_continuity import clear_baseline

    try:
        clear_baseline(KEPT_WRITE_PREFIX + target.key)
    except Exception:  # noqa: BLE001 - a stale marker is re-judged on the digest
        logger.warning("kept-write marker not cleared for %s", target.table, exc_info=True)


def _violation(target: Any, baseline: dict[str, Any], kept: KeptWrite, why: str, found: int):
    from services.append_continuity import (
        CONTINUITY_ERROR_CODE,
        REBASELINE_REMEDY,
        ContinuityViolation,
    )

    expected = int(baseline.get("rows") or 0)
    recovery = (
        f"To recover: remove those rows and accept the destination ({REBASELINE_REMEDY}; "
        "audited, a reason is required), accept it as it is the same way if the rows "
        "are correct, or re-run with full_refresh_overwrite to rebuild it from the source."
    )
    return ContinuityViolation(
        f"Verification failed for table '{target.table}': the destination changed "
        f"since the last verified run ({baseline.get('job_id')}): row count "
        f"{expected:,} → {found:,}. Job {kept.job_id} failed verification and kept the "
        f"rows it wrote; {why}. Nothing was written; the destination is unchanged. "
        f"{recovery}",
        {
            "reason": "destination_continuity_mismatch",
            "error_code": CONTINUITY_ERROR_CODE,
            "verification_status": "failed",
            "table": target.table,
            "mismatch": "kept_write_not_adoptable",
            "kept_write_job_id": kept.job_id,
            "kept_write_defect": kept.defect,
            "expected_rows": expected,
            "found_rows": found,
            "baseline_job_id": baseline.get("job_id"),
            "recovery": recovery,
        },
    )


def matches(kept: KeptWrite, current: dict[str, Any] | None) -> bool:
    """Whether ``current`` is exactly the state the failed run left."""
    if not current:
        return False
    if str(current.get("algo") or "") != kept.algo:
        return False
    if int(current.get("rows") or -1) != kept.rows or str(current.get("checksum") or "") != kept.checksum:
        return False
    return kept.columns is None or current.get("columns") is None or (
        [list(c) for c in kept.columns] == [list(c) for c in current.get("columns") or []]
    )


def judge(target: Any, baseline: dict[str, Any], current: dict[str, Any] | None, *, job_id: str):
    """``(adopt, violation)`` for a destination that differs from its baseline.

    ``(False, None)`` means no kept write explains the difference: the caller's
    own "changed outside this pipeline" verdict stands.
    """
    kept = kept_write(target)
    if kept is None or not matches(kept, current):
        return False, None
    found = int((current or {}).get("rows") or 0)
    if kept.defect:
        why = f"its own verification proved them wrong ({kept.defect}), so they are not adopted as the baseline"
        return False, _violation(target, baseline, kept, why, found)
    if not job_id or job_id == kept.job_id:
        why = (
            "a retry of that same job never adopts the rows its own failed attempt kept; "
            "the next new run adopts them"
        )
        return False, _violation(target, baseline, kept, why, found)
    return True, None


def adopt(target: Any, baseline: dict[str, Any], current: dict[str, Any], *, job_id: str) -> None:
    """Make the kept state the verified baseline — audited first, then moved."""
    from services.append_continuity import save_baseline
    from services.audit_log import append_audit_event

    kept = kept_write(target)
    if kept is None:
        return
    append_audit_event(
        action="append_continuity.kept_write_adopted",
        resource=f"table:{target.table}",
        actor="system",
        level="info",
        outcome="success",
        details={
            "db_type": target.db_type,
            "table": target.table,
            "kept_write_job_id": kept.job_id,
            "rows_written": kept.rows_written,
            "previous": {"rows": baseline.get("rows"), "job_id": baseline.get("job_id")},
            "current_rows": int(current.get("rows") or 0),
            "adopted_by_job_id": job_id,
        },
    )
    for key in target.all_keys:
        save_baseline(key, current, kept.job_id, extra={ADOPTED_FROM_KEY: kept.job_id})
    clear_kept_write(target)


def own_adopted_baseline(target: Any, baseline: dict[str, Any], *, job_id: str):
    """A retry of the job whose kept rows the baseline was adopted from is refused."""
    from services.append_continuity import CONTINUITY_ERROR_CODE, ContinuityViolation

    origin = str(baseline.get(ADOPTED_FROM_KEY) or "")
    if not origin or not job_id or origin != job_id:
        return None
    return ContinuityViolation(
        f"Verification failed for table '{target.table}': its baseline was adopted from "
        f"the rows job {origin} kept when it failed verification. This is a retry of that "
        "same job, and a retry never builds on its own failed attempt's rows. Nothing was "
        "written; the destination is unchanged. Start a new run instead.",
        {
            "reason": "destination_continuity_mismatch",
            "error_code": CONTINUITY_ERROR_CODE,
            "verification_status": "failed",
            "table": target.table,
            "mismatch": "retry_on_own_kept_write",
            "kept_write_job_id": origin,
        },
    )


def preflight_view(target: Any, baseline: dict[str, Any], found: int | None) -> tuple[str, str] | None:
    """Validate's count-only view: ``("pass"|"block", message)`` when a kept write explains ``found``."""
    kept = kept_write(target)
    if kept is None or found is None or found != kept.rows:
        return None
    if kept.defect:
        why = f"its own verification proved them wrong ({kept.defect}), so they are not adopted as the baseline"
        return "block", _violation(target, baseline, kept, why, found).message
    return "pass", (
        f"'{target.table}' holds the {found:,} row(s) job {kept.job_id} kept when it failed "
        "verification. A new run adopts them as the baseline once Execute re-verifies "
        "their full value digest."
    )
