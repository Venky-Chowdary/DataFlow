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
* the failed run's own verification proved its rows right on every check
  that can prove an append's rows. This is an allow-list, never a deny-list:
  the sample compare ran and passed with no value mismatch, the row-count
  identity was measured and held (the destination grew by exactly the rows
  the source sent, less declared hold-outs), the destination could be read
  back, and no row inside the cursor window or at the boundary landed twice.
  A check that is missing, unknown or failed refuses adoption; and the table
  holds exactly the last verified rows plus the rows that run wrote. The cell
  ladder declines a shaped run (its source no longer holds what the recipe
  wrote), so there the transform proof stands in for L1: it must have verified
  exactly the rows Gate-8's append delta says landed. A failed transform proof
  always proves the rows wrong;
* the run adopting it is a NEW job. A same-job automatic retry never adopts
  the rows its own failed attempt kept, and never builds on a baseline adopted
  from them: otherwise the retry turns a genuinely failed job green.

Fingerprint window: the writer commits on its own connection and the
fingerprint is an engine digest taken afterwards, so they cannot share one
transaction or snapshot. A write from outside the pipeline in that window is
caught when it changes the row count: the fingerprint's count must equal both
the count Gate-8 read right after the commit and the last verified rows plus
the rows the run wrote, or adoption is refused. An outside in-place UPDATE in
that window that leaves the count unchanged is not detectable here.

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
    #: ``"wrong"`` when a check proved the rows wrong, ``"unproven"`` when no check proved them right.
    defect_kind: str = "wrong"


#: Records written before the allow-list carry no verdict and are never adopted.
VERDICT_VERSION = 2
#: Marks a reason that is a missing proof rather than a failed check.
_UNPROVEN = "unproven:"


def _int(value: Any) -> int | None:
    try:
        return None if value is None or isinstance(value, bool) else int(value)
    except (TypeError, ValueError):
        return None


def _defect(recon: dict[str, Any] | None, summary: dict[str, Any] | None = None) -> str:
    """Why the failed run's verification does not prove its rows right, or ``""``.

    An allow-list: adoption needs positive proof from every check, so a check
    that is missing, unknown or failed is a reason to refuse.
    """
    if isinstance(summary, dict) and summary.get("watermark_not_saved"):
        # Adoption assumes the run's watermark stayed with its rows (round 14).
        return "its watermark was not saved, so the next run would read its rows again"
    if not isinstance(recon, dict) or not recon:
        return _UNPROVEN + "its verification left no record"
    if recon.get("verification_unavailable") or recon.get("unproven"):
        return _UNPROVEN + "its verification could not read the destination back"
    proof = recon.get("transform_applied")
    if isinstance(proof, dict) and str(proof.get("status") or "").lower() == "failed":
        return "its transform proof found rows that do not hold the approved recipe's output"
    if recon.get("window_duplicates"):
        return "rows inside its cursor window are at the destination more than once"
    if recon.get("boundary_duplicates"):
        return "the watermark boundary row was appended twice"
    sample = recon.get("sample_compare")
    sample = sample if isinstance(sample, dict) else {}
    if recon.get("mismatches") or sample.get("mismatches"):
        return "its rows differ from the source (Gate-8 value mismatch)"
    if sample.get("passed") is not True or not _int(sample.get("rows_compared") or sample.get("compared")):
        return _UNPROVEN + "its Gate-8 sample compare did not pass, so its values were not compared"
    layers = (recon.get("verification_ladder") or {}).get("layers") if isinstance(
        recon.get("verification_ladder"), dict) else None
    if not layers and recon.get("ladder_declined_reason") == SHAPED_LADDER_DECLINED:
        return _shaped_defect(recon, summary if isinstance(summary, dict) else {})
    l1 = (layers or {}).get("L1") if isinstance(layers, dict) else None
    l1 = l1 if isinstance(l1, dict) else {}
    details = l1.get("details") if isinstance(l1.get("details"), dict) else {}
    delta, expected = _int(details.get("dest_delta")), _int(details.get("expected_rows"))
    if l1.get("passed") is False or recon.get("row_count_match") is False:
        return (
            "its row count did not match: the destination grew by "
            f"{delta if delta is not None else 'an unmeasured number of'} row(s), "
            f"not the {expected if expected is not None else 'expected'} the source sent"
        )
    if delta is None or expected is None or delta != expected or details.get("skipped"):
        return _UNPROVEN + "its row-count identity was not measured, so no row is proven not lost"
    return _ladder_defect(layers) or _check_defect(recon)


#: The cell ladder declines a shaped run (``reconcile_step``): the source no
#: longer holds what the recipe wrote. Its proof is the transform proof.
SHAPED_LADDER_DECLINED = "shaped_run_pinned_recipe"


def _shaped_defect(recon: dict[str, Any], summary: dict[str, Any]) -> str:
    """A shaped run's positive proof (D370): the exact transform proof and the delta.

    The ladder declines a shaped run, so its L1 never measures the delta and
    no shaped append could ever be adopted. What proves such a run's rows is
    the transform proof (every row this run appended, re-derived from the
    source through the approved recipe and compared exactly) together with
    Gate-8's append identity: the destination grew by exactly the rows the
    source sent, less declared hold-outs, and the proof graded that many rows.
    """
    from services.expected_rows import expected_destination_rows
    from src.transfer.reconcile_step import _read_side_row_terms

    proof = recon.get("transform_applied")
    proof = proof if isinstance(proof, dict) else {}
    if str(proof.get("status") or "").lower() != "verified":
        why = str(proof.get("reason") or proof.get("status") or "it did not run")
        return _UNPROVEN + f"its transform proof did not verify its rows ({why})"
    before, after = _int(recon.get("target_rows_before")), _int(recon.get("target_rows"))
    source = _int(recon.get("source_rows"))
    if before is None or after is None or source is None:
        return _UNPROVEN + "its row-count identity was not measured, so no row is proven not lost"
    expected = expected_destination_rows(
        source,
        rejected_rows=int(summary.get("rejected_rows") or 0),
        coerced_null_rows=int(summary.get("coerced_null_rows") or 0),
        rows_skipped=int(summary.get("rows_skipped") or 0),
        **_read_side_row_terms(summary),
    )
    if after - before != expected:
        return (
            f"its row count did not match: the destination grew by {after - before} row(s), "
            f"not the {expected} the source sent"
        )
    if _int(proof.get("rows")) != expected:
        return _UNPROVEN + (
            f"its transform proof graded {proof.get('rows')} row(s), not the {expected} it appended"
        )
    return _check_defect(recon)


#: Ladder layers skipped for a documented reason that is not a missing proof:
#: the population the layer would compare is not this append's batch, or the
#: route has nothing for it to compare (services.verification_ladder,
#: src.transfer.reconcile_step). Any other skip is unknown, so it refuses.
BENIGN_LAYER_SKIPS = frozenset({
    "whole_table_not_comparable", "empty_population", "source_reread_is_pre_transform",
    "dest_population_is_not_this_batch", "source_includes_rows_that_did_not_land",
    "coerced_nulls_follow_the_checksum_not_the_raw_source", "file_destination",
    "file_source", "callable_source", "pk_column_required",
})


def _ladder_defect(layers: Any) -> str:
    """Every ladder layer passed, or was skipped for a benign documented reason."""
    for name, layer in sorted((layers or {}).items()):
        if not isinstance(layer, dict):
            return _UNPROVEN + f"its verification layer {name} left no verdict"
        if layer.get("passed") is False:
            return f"its verification layer {name} failed"
        if layer.get("passed") is not True:
            return _UNPROVEN + f"its verification layer {name} left no verdict"
        details = layer.get("details") if isinstance(layer.get("details"), dict) else {}
        reason = str(details.get("reason") or "")
        if details.get("skipped") and reason not in BENIGN_LAYER_SKIPS:
            return _UNPROVEN + (
                f"its verification layer {name} was skipped ({reason or 'no reason given'})"
            )
    return ""


def _failed(check: Any) -> bool:
    return isinstance(check, dict) and (
        check.get("passed") is False
        or str(check.get("status") or "").strip().lower() in {"fail", "failed", "block", "blocked"}
    )


def _check_defect(recon: dict[str, Any]) -> str:
    """G21 control totals, the null-marker probe and the value compare."""
    if _failed(recon.get("g21_control_totals")) or _failed(recon.get("control_totals")):
        return "its control totals (G21) did not match the source"
    marker = recon.get("null_marker_check")
    if not isinstance(marker, dict):
        return _UNPROVEN + "its null-marker check did not run"
    if marker.get("leaked") is not False or _failed(marker):
        return (
            "its null-marker check found the marker text in the destination"
            if marker.get("leaked") else _UNPROVEN + "its null-marker check did not finish"
        )
    if _failed(recon.get("value_compare")):
        return "its value compare found rows that differ from the source"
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
    defect = _defect(recon_d, summary)
    expected = int(baseline.get("rows") or 0) + written
    if not defect and (written <= 0 or int(fp["rows"]) != expected):
        defect = (
            f"the table holds {int(fp['rows']):,} row(s), not the "
            f"{int(baseline.get('rows') or 0):,} the last verified run left plus the "
            f"{written:,} it wrote"
        )
    committed = _int(recon_d.get("target_rows"))
    if not defect and committed != int(fp["rows"]):
        # The fingerprint is taken after the commit, outside its transaction
        # (module docstring): a count that moved in between is an outside write.
        defect = (
            f"the table held {committed if committed is not None else 'an unmeasured number of'} "
            f"row(s) right after its commit but {int(fp['rows']):,} when its state was "
            "recorded, so something else wrote in between"
        )
    save_baseline(
        KEPT_WRITE_PREFIX + target.key,
        {**fp, "algo": fp.get("algo") or baseline.get("algo") or LEGACY_ALGO},
        job_id,
        extra={
            "defect": defect.removeprefix(_UNPROVEN),
            "defect_kind": "unproven" if defect.startswith(_UNPROVEN) else "wrong",
            "rows_written": written,
            "verdict": VERDICT_VERSION,
        },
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
        defect=str(entry.get("defect") or "") or (
            "" if _int(entry.get("verdict")) == VERDICT_VERSION
            else "it was recorded before every verification check was required"
        ),
        rows_written=int(entry.get("rows_written") or 0),
        defect_kind=(
            str(entry.get("defect_kind") or "wrong")
            if _int(entry.get("verdict")) == VERDICT_VERSION else "unproven"
        ),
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


def verdict(target: Any, baseline: dict[str, Any], current: dict[str, Any] | None,
            *, job_id: str | None):
    """``(adopt, violation)`` — the one rule Execute and Validate share (R8).

    ``job_id=None`` is Validate asking for the next new run. ``(False, None)``
    means no kept write explains the difference: the caller's own "changed
    outside this pipeline" verdict stands.
    """
    kept = kept_write(target)
    if kept is None or not matches(kept, current):
        return False, None
    found = int((current or {}).get("rows") or 0)
    if kept.defect:
        how = "did not prove them right" if kept.defect_kind == "unproven" else "proved them wrong"
        why = f"its own verification {how} ({kept.defect}), so they are not adopted as the baseline"
        return False, _violation(target, baseline, kept, why, found)
    if job_id is not None and (not job_id or job_id == kept.job_id):
        why = (
            "a retry of that same job never adopts the rows its own failed attempt kept; "
            "the next new run adopts them"
        )
        return False, _violation(target, baseline, kept, why, found)
    return True, None


def judge(target: Any, baseline: dict[str, Any], current: dict[str, Any] | None, *, job_id: str):
    """Execute's verdict for the run ``job_id`` (see :func:`verdict`)."""
    return verdict(target, baseline, current, job_id=str(job_id or ""))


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
    """Validate's verdict when a kept write may explain ``found``: ``("pass"|"block", message)``.

    The same :func:`verdict` Execute applies, on the same full value digest, so
    Validate never reports ready for a run Execute refuses (R8). The digest is
    only read when the count already matches the kept write.
    """
    from services.append_continuity import REBASELINE_REMEDY, fingerprint

    kept = kept_write(target)
    if kept is None or found is None or found != kept.rows:
        return None
    try:
        current = fingerprint(target, kept.algo)
    except Exception:  # noqa: BLE001 - an unread digest proves nothing
        logger.warning("kept-write digest unread for %s", target.table, exc_info=True)
        current = None
    adopt, refusal = verdict(target, baseline, current, job_id=None)
    if refusal is not None:
        return "block", refusal.message
    if not adopt:
        return "block", (
            f"Verification failed for table '{target.table}': it holds {found:,} row(s), as "
            f"many as job {kept.job_id} kept when it failed verification, but their values "
            "are not the rows that job left, so they changed outside this pipeline. Nothing "
            f"will be written. To recover: accept the destination as it is ({REBASELINE_REMEDY}; "
            "audited, a reason is required), or re-run with full_refresh_overwrite to "
            "rebuild it from the source."
        )
    return "pass", (
        f"'{target.table}' holds exactly the {found:,} row(s) job {kept.job_id} kept when it "
        "failed verification, and that run's own checks proved them right. The next new "
        "run adopts them as the baseline (audited)."
    )
