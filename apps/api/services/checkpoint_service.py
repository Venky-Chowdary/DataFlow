"""Durable checkpoint persistence for resumable transfer jobs.

Checkpoints live inside the `transfer_jobs` MongoDB document so the live job
stream and the resume/retry flow can read them from the same record.  A
checkpoint captures the last successfully committed chunk and the cursor that
must be used to read the *next* chunk.  This makes resume deterministic:
re-read from `cursor_after` (or `offset`) instead of starting over.

Fail-closed
-----------
A rejected checkpoint write means the job has no durable resume point. Callers
must **hard-fail** the transfer (via ``require_save`` or by raising
``CheckpointPersistenceError``) - never continue writing while reporting healthy
progress. Continuing without a checkpoint creates silent resume risk: a crash
would re-read from an older cursor and risk duplicate or skipped work under
at-least-once delivery.
"""

from __future__ import annotations

import logging
from services.brand_env import getenv_brand
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

logger = logging.getLogger(__name__)

#: Hard cap on quarantine evidence carried inside a checkpoint document.
#: The checkpoint is rewritten on every chunk and lives inside the job record,
#: so this list is the one field that can push the document past MongoDB's
#: 16 MB limit and break resume entirely. Preview rows are slimmed; the exact
#: count still lives in ``rejected_rows`` and the DLQ ledger.
MAX_REJECTED_DETAILS = int(getenv_brand("MAX_REJECTED_DETAILS", "80") or 80)

#: Operator-facing message when checkpoint persistence fails (fail-closed).
CHECKPOINT_PERSISTENCE_FAILED = (
    "Checkpoint persistence failed - refusing to continue without durable resume point."
)


class CheckpointPersistenceError(RuntimeError):
    """Raised when a checkpoint cannot be durably persisted - job must abort."""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


@dataclass
class Checkpoint:
    """Resume token for a transfer job."""

    job_id: str = ""
    phase: str = "writing"  # reading, writing, reconcile, completed
    source_type: str = ""
    dest_type: str = ""
    chunk_index: int = 0
    chunk_total: int = 0
    rows_processed: int = 0
    # For cursor-based / keyset sources (DB -> DB)
    cursor_column: str = ""
    cursor_value: Any = None
    # For offset-based sources (some DBs, file streaming)
    offset: int = 0
    # For file streaming
    file_offset: int = 0
    # Source-specific continuation tokens
    dynamodb_cursor: dict | None = None
    es_search_after: list | None = None
    redis_scan_state: Any = None
    kafka_cursor: dict | None = None
    qdrant_offset: Any = None
    # Last destination checksum for cross-check on resume
    checksum: str = ""
    # Write mode and conflict columns used for idempotent writes
    write_mode: str = "insert"
    conflict_columns: list[str] = field(default_factory=list)
    # Retry / error state
    attempt: int = 0
    max_attempts: int = 3
    last_error: str = ""
    status: str = "running"  # running, retrying, paused, failed
    # Metadata
    updated_at: str = field(default_factory=_now)
    rejected_rows: int = 0
    #: Cumulative count of rows whose cell(s) were coerced to NULL and KEPT. Gate-8
    #: conservation is ``source - (rejected - coerced_null) - skipped``; on resume
    #: both counters must be restored or first-pass quarantine is lost and a
    #: correct resumed load falsely fails conservation.
    coerced_null_rows: int = 0
    #: A chunk this job wrote had no write ledger (the destination refused to
    #: create it): a resume cannot prove which chunks committed, so it refuses.
    write_ledger_unavailable: bool = False
    #: Bounded sample of quarantined rows. ``rejected_rows`` remains the exact
    #: count; this list is evidence for the operator, not the ledger.
    rejected_details: list[dict[str, Any]] = field(default_factory=list)
    #: How many rejection details were dropped once the sample cap was reached,
    #: so the UI can say "showing N of M" instead of implying the list is whole.
    rejected_details_truncated: int = 0
    #: Pre-write destination COUNT from the first batch. Resume must restore
    #: this — a mid-run COUNT is not a "before" and would invent a false delta.
    target_rows_before: int | None = None
    #: Cumulative count of rows removed on the read by a declared source filter
    #: or an approved shaping recipe. They belong to the source population the
    #: run counted and are deliberately absent from the destination, so resume
    #: must restore them or a correct filtered/shaped load fails conservation.
    rows_removed_on_read: int = 0
    #: The declared source filter's share of ``rows_removed_on_read``. Proof
    #: names the two removals apart, so resume has to restore the split too.
    rows_source_filtered: int = 0
    #: Rows the incremental cursor bound excluded after the read, for a source
    #: that cannot push the bound down. They are outside this run's read scope,
    #: so resume must restore them or the population double-counts the pages a
    #: previous pass already bounded.
    rows_cursor_bounded: int = 0
    #: Route watermark the job's first pass started from ("" = none, None =
    #: not recorded). A resume digests the job's window from it and a failed
    #: resume rolls the route watermark back to it (D134).
    incremental_seed: str | None = None
    #: CDC stream this cursor belongs to. Empty on a legacy single-stream
    #: checkpoint. A sequential multi-table resume must not apply the cursor
    #: to every selected table.
    cdc_stream: str = ""
    #: True when ``cursor_value`` is the shared log position for the route,
    #: not one table's query cursor.
    cdc_shared_reader: bool = False
    #: Bounded key-aligned sample of written rows, kept once the write pass is
    #: complete so a run resumed at reconcile can still prove its write (D263).
    reconcile_sample: list[dict[str, Any]] = field(default_factory=list)
    #: The Gate-8 uniform draw so far (seed, population, the <= k rows drawn),
    #: so a resumed run keeps drawing over the whole population (T3).
    reconcile_sample_draw_state: dict[str, Any] | None = None

    def add_rejected_details(self, details: list[dict[str, Any]] | None) -> None:
        """Append rejection evidence, keeping the checkpoint document bounded.

        The checkpoint is persisted in full on *every* chunk. An uncapped list
        grew with the number of quarantined rows until the document crossed
        MongoDB's 16 MB limit, at which point every subsequent checkpoint save
        failed and the job silently lost its ability to resume - the failure
        mode was worst exactly when the operator most needed the evidence.
        """
        if not details:
            return
        try:
            from services.job_document_budget import slim_rejected_detail

            slimmed = [slim_rejected_detail(d) for d in details]
        except Exception:
            slimmed = list(details)
        room = MAX_REJECTED_DETAILS - len(self.rejected_details)
        if room > 0:
            self.rejected_details.extend(slimmed[:room])
            overflow = len(slimmed) - room
        else:
            overflow = len(slimmed)
        if overflow > 0:
            self.rejected_details_truncated += overflow

    def to_dict(self) -> dict[str, Any]:
        return {
            "job_id": self.job_id,
            "phase": self.phase,
            "source_type": self.source_type,
            "dest_type": self.dest_type,
            "chunk_index": self.chunk_index,
            "chunk_total": self.chunk_total,
            "rows_processed": self.rows_processed,
            "cursor_column": self.cursor_column,
            "cursor_value": self.cursor_value,
            "offset": self.offset,
            "file_offset": self.file_offset,
            "dynamodb_cursor": self.dynamodb_cursor,
            "es_search_after": self.es_search_after,
            "redis_scan_state": (
                self.redis_scan_state.to_dict()
                if hasattr(self.redis_scan_state, "to_dict")
                else self.redis_scan_state
            ),
            "kafka_cursor": self.kafka_cursor,
            "qdrant_offset": self.qdrant_offset,
            "checksum": self.checksum,
            "write_mode": self.write_mode,
            "conflict_columns": self.conflict_columns,
            "attempt": self.attempt,
            "max_attempts": self.max_attempts,
            "last_error": self.last_error,
            "status": self.status,
            "updated_at": self.updated_at,
            "rejected_rows": self.rejected_rows,
            "coerced_null_rows": self.coerced_null_rows,
            "write_ledger_unavailable": self.write_ledger_unavailable,
            "rows_removed_on_read": self.rows_removed_on_read,
            "rows_source_filtered": self.rows_source_filtered,
            "rows_cursor_bounded": self.rows_cursor_bounded,
            "incremental_seed": self.incremental_seed,
            "rejected_details": self.rejected_details,
            "rejected_details_truncated": self.rejected_details_truncated,
            "target_rows_before": self.target_rows_before,
            "cdc_stream": self.cdc_stream,
            "cdc_shared_reader": self.cdc_shared_reader,
            "reconcile_sample": self.reconcile_sample,
            "reconcile_sample_draw_state": self.reconcile_sample_draw_state,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "Checkpoint":
        if not data:
            return cls()
        fields = {k: v for k, v in data.items() if k in cls.__dataclass_fields__}
        # CDC writes ``watermark``. That key is not a column on this record,
        # so a resume used to drop the log position and snapshot again.
        if fields.get("cursor_value") is None and data.get("watermark") is not None:
            fields["cursor_value"] = data.get("watermark")
        # The job blob names the stream as ``stream``. This record keeps it
        # so a later table does not seek with another table's cursor.
        if not fields.get("cdc_stream"):
            named = data.get("cdc_stream") or data.get("stream") or data.get("stream_name")
            if isinstance(named, str) and named.strip():
                fields["cdc_stream"] = named.strip()
        if data.get("cdc_shared_reader") and not fields.get("cdc_shared_reader"):
            fields["cdc_shared_reader"] = True
        return cls(**fields)


class _MappingSidecar:
    """Dict-backed ``job_checkpoints`` for tests and the in-memory store."""

    def __init__(self, store: dict[str, Any]) -> None:
        self.store = store

    def replace_one(self, filt: dict[str, Any], doc: dict[str, Any], upsert: bool = False) -> Any:
        key = str(filt.get("job_id") or "")
        if not key:
            return None
        if key not in self.store and not upsert:
            return None
        self.store[key] = dict(doc)
        return doc

    def find_one(self, filt: dict[str, Any]) -> dict[str, Any] | None:
        found = self.store.get(str(filt.get("job_id") or ""))
        return dict(found) if isinstance(found, dict) else None


def _checkpoint_collection(mongo: Any) -> Any | None:
    """Sidecar collection, or None when this store cannot hold one.

    The in-memory job service returns a plain dict from ``get_database``.
    That is not a collection. A rejecting test double with no ``checkpoints``
    dict also returns None, so a failed job update still fail-closes.
    """
    custom = getattr(mongo, "checkpoints", None)
    if isinstance(custom, dict):
        return _MappingSidecar(custom)
    getter = getattr(mongo, "get_database", None)
    if not callable(getter):
        return None
    try:
        db = getter()
    except Exception:  # noqa: BLE001 — sidecar is optional; job update remains
        logger.debug("checkpoint sidecar database unavailable", exc_info=True)
        return None
    if db is None or isinstance(db, dict):
        return None
    try:
        coll = db["job_checkpoints"]
    except Exception:  # noqa: BLE001 — sidecar is optional; job update remains
        logger.debug("checkpoint sidecar collection unavailable", exc_info=True)
        return None
    if not hasattr(coll, "find_one"):
        return None
    return coll


def _persist_resume_token(mongo: Any, job_id: str, token: dict[str, Any]) -> bool:
    """Write the small resume document. False when no sidecar can accept it."""
    job_id = str(job_id or "").strip()
    if not job_id:
        return False
    coll = _checkpoint_collection(mongo)
    if coll is None:
        return False
    doc = {
        "job_id": job_id,
        "checkpoint": token,
        "updated_at": _now(),
    }
    try:
        if hasattr(coll, "replace_one"):
            coll.replace_one({"job_id": job_id}, doc, upsert=True)
        else:
            coll.update_one({"job_id": job_id}, {"$set": doc}, upsert=True)
        return True
    except Exception:  # noqa: BLE001 — a failed sidecar must not abort the job update
        logger.exception("Resume token write failed for job %s", job_id)
        return False


def _read_resume_token(mongo: Any, job_id: str) -> dict[str, Any] | None:
    coll = _checkpoint_collection(mongo)
    if coll is None:
        return None
    try:
        doc = coll.find_one({"job_id": str(job_id or "")})
    except Exception:  # noqa: BLE001 — fall back to the job document copy
        logger.exception("Resume token read failed for job %s", job_id)
        return None
    if not isinstance(doc, dict):
        return None
    token = doc.get("checkpoint")
    return dict(token) if isinstance(token, dict) else None


def durable_resume_token(checkpoint: Checkpoint | dict[str, Any]) -> dict[str, Any]:
    """Resume slice safe to store beside the job document."""
    data = checkpoint.to_dict() if isinstance(checkpoint, Checkpoint) else dict(checkpoint or {})
    from services.job_document_budget import _resume_tokens_only

    return _resume_tokens_only(data)


class CheckpointService:
    """Store and retrieve checkpoints.

    The resume token is written to ``job_checkpoints`` first. The job document
    still receives the checkpoint for the live theater, but a rejected job
    update no longer erases the only resume point. Fail closed only when both
    writes fail.
    """

    def __init__(self, mongo=None) -> None:
        self.mongo = mongo
        #: Number of checkpoint writes the store rejected or could not reach.
        self.failed_saves = 0

    @property
    def has_failed_saves(self) -> bool:
        """True once any checkpoint write has failed (fail-closed signal)."""
        return self.failed_saves > 0

    @property
    def degraded(self) -> bool:
        """Alias for ``has_failed_saves`` - checkpoint durability is broken.

        Callers must abort the job when this is True; continuing without a
        durable resume point is forbidden.
        """
        return self.has_failed_saves

    def _mongo(self):
        if self.mongo is None:
            try:
                from services.mongodb_service import get_mongodb_service
            except ImportError:  # pragma: no cover - tests with api root on path
                from src.services.mongodb_service import get_mongodb_service
            self.mongo = get_mongodb_service()
        return self.mongo

    def save(self, checkpoint: Checkpoint) -> bool:
        """Persist the checkpoint without overwriting the job status.

        The sidecar resume token is the durable point. ``update_job_status``
        returns ``False`` rather than raising when the job document is
        unreachable or over MongoDB's size limit. That rejection used to abort
        a 120k-row load and keep rewriting the same oversized document on every
        heartbeat. Callers **must** treat ``False`` / ``has_failed_saves`` as a
        hard failure (prefer ``require_save``) only when the sidecar also failed.
        """
        mongo = self._mongo()
        from services.cancel_check import attempt_superseded
        from services.error_handling import TransferCancelled

        if attempt_superseded(mongo, checkpoint.job_id):
            # A newer attempt owns this job: never overwrite its checkpoint.
            raise TransferCancelled(
                "Transfer superseded by a newer attempt of this job",
                rows_written=int(getattr(checkpoint, "rows_processed", 0) or 0),
                superseded=True,
            )
        token = durable_resume_token(checkpoint)
        sidecar_ok = _persist_resume_token(mongo, checkpoint.job_id, token)
        job_ok = False
        try:
            job_ok = bool(
                mongo.update_job_status(
                    checkpoint.job_id,
                    checkpoint.status,
                    checkpoint=checkpoint.to_dict(),
                    updated_at=datetime.now(timezone.utc),
                )
            )
        except Exception:  # noqa: BLE001 — sidecar may already hold the resume token
            logger.exception(
                "Job document checkpoint update raised for %s", checkpoint.job_id
            )
            job_ok = False
        if sidecar_ok or job_ok:
            if sidecar_ok and not job_ok:
                logger.warning(
                    "Job document rejected the checkpoint for job %s (chunk %s, %s rows). "
                    "Resume token is durable in job_checkpoints.",
                    checkpoint.job_id,
                    getattr(checkpoint, "chunk_index", "?"),
                    getattr(checkpoint, "rows_processed", "?"),
                )
            return True
        self.failed_saves += 1
        if self.failed_saves == 1:
            logger.error(
                "Checkpoint write failed for job %s (chunk %s, %s rows). "
                "%s The job store rejected or could not accept the checkpoint.",
                checkpoint.job_id,
                getattr(checkpoint, "chunk_index", "?"),
                getattr(checkpoint, "rows_processed", "?"),
                CHECKPOINT_PERSISTENCE_FAILED,
            )
        return False

    def record_cancelled_progress(self, checkpoint: Checkpoint) -> bool:
        """Persist a cancelled run's committed prefix without a status write.

        By the time a cancel reaches the writer the job document is already
        terminal (``cancelled``), so ``save`` — which writes the running status
        beside the checkpoint — is refused by the sticky-terminal rule. The
        resume token still goes to the sidecar, and the job document takes the
        checkpoint field alone (``update_job_fields``). A refusal here is the
        store's answer about a finished job, not a persistence fault, so it is
        not counted as a failed save (QA r12 Mongo D5).
        """
        mongo = self._mongo()
        token = durable_resume_token(checkpoint)
        sidecar_ok = _persist_resume_token(mongo, checkpoint.job_id, token)
        job_ok = False
        patch = getattr(mongo, "update_job_fields", None)
        if callable(patch):
            try:
                job_ok = bool(patch(checkpoint.job_id, {"checkpoint": checkpoint.to_dict()}))
            except Exception:  # noqa: BLE001 — the sidecar may hold the token
                logger.exception(
                    "Job document checkpoint patch raised for %s", checkpoint.job_id
                )
        return sidecar_ok or job_ok

    def require_save(self, checkpoint: Checkpoint) -> None:
        """Persist the checkpoint or raise ``CheckpointPersistenceError``.

        Transfer / stream / resilience paths use this so a failed write aborts
        the job instead of continuing with resume risk.
        """
        if not self.save(checkpoint):
            # D168: a cancelled job's document is terminal and refuses the
            # write. That refusal is the cancel arriving, not a store fault -
            # report it as the cancel it is (the committed prefix stays).
            from services.cancel_check import job_cancel_requested
            from services.error_handling import TransferCancelled

            if job_cancel_requested(self._mongo(), checkpoint.job_id):
                raise TransferCancelled(
                    "Transfer cancelled by user",
                    rows_written=int(getattr(checkpoint, "rows_processed", 0) or 0),
                )
            raise CheckpointPersistenceError(CHECKPOINT_PERSISTENCE_FAILED)

    def load(self, job_id: str) -> Checkpoint | None:
        """Load the most recent checkpoint for a job.

        The sidecar wins over the copy embedded in the job document. A resume
        after a rejected job update still sees the token that was accepted.
        """
        mongo = self._mongo()
        sidecar = _read_resume_token(mongo, job_id)
        embedded: dict[str, Any] | None = None
        try:
            job = mongo.get_job(job_id) or {}
            raw = job.get("checkpoint") if isinstance(job, dict) else None
            if isinstance(raw, dict):
                embedded = raw
        except Exception:  # noqa: BLE001 — sidecar still answers resume
            logger.debug("embedded checkpoint unreadable for %s", job_id, exc_info=True)
        if not sidecar and not embedded:
            return None
        merged = dict(embedded or {})
        if sidecar:
            merged.update(sidecar)
        return Checkpoint.from_dict(merged)

    def mark_failed(self, job_id: str, error: str, checkpoint: Checkpoint | None = None) -> bool:
        """Mark a job failed with a final checkpoint so retry can resume."""
        mongo = self._mongo()
        updates = {"phase": "failed", "error": error, "checkpoint_status": "failed"}
        if checkpoint:
            updates["checkpoint"] = checkpoint.to_dict()
        return mongo.update_job_status(job_id, "failed", **updates)

    def mark_paused(self, job_id: str, checkpoint: Checkpoint) -> bool:
        """Pause a job (retriable) and persist the checkpoint for resume."""
        return self.save(checkpoint)




def _overwrite_must_restart(job: dict) -> str:
    """An overwrite that already committed rows cannot resume from an empty checkpoint.

    The job recorded the committed count (or its cancel message did) while the
    checkpoint fields Resume reads are empty. Saying the checkpoint has no
    progress hides the rows already in the destination. An overwrite restarts.
    """
    from services.sync_cursor import is_overwrite_sync

    request = job.get("transfer_request") if isinstance(job.get("transfer_request"), dict) else {}
    sync_mode = str(request.get("sync_mode") or job.get("sync_mode") or "")
    if not is_overwrite_sync(sync_mode):
        return ""
    from services.execution_engine_contract import committed_rows_of

    rows, known = committed_rows_of(job)
    if not known or rows <= 0:
        import re

        text = str(job.get("message") or job.get("error") or "")
        found = re.search(r"after ([\d,]+) row", text, re.I)
        if found:
            rows = int(found.group(1).replace(",", ""))
            known = rows > 0
    if not known or rows <= 0:
        return ""
    return (
        f"This overwrite already committed {rows:,} row(s). An overwrite must restart "
        "from the beginning; Resume cannot continue a partial overwrite."
    )


def _cancelled_before_any_commit(job: dict, checkpoint: Any) -> bool:
    """A cancelled incremental run that provably committed nothing (QA ACC-05).

    The persisted sync cursor only advances on a committed run, so restarting
    from it re-reads exactly the cancelled delta. Unknown committed counts,
    non-incremental modes, and any recorded checkpoint progress do not qualify.
    """
    if str(job.get("status") or "").strip().lower() != "cancelled":
        return False
    request = job.get("transfer_request") or {}
    sync_mode = (request.get("sync_mode") if isinstance(request, dict) else "") or job.get(
        "sync_mode"
    )
    from services.execution_engine_contract import committed_rows_of
    from services.sync_cursor import requires_incremental

    if not requires_incremental(str(sync_mode or "")):
        return False
    rows, known = committed_rows_of(job)
    if not known or rows:
        return False
    if checkpoint is None:
        return True
    cp = checkpoint if isinstance(checkpoint, Checkpoint) else Checkpoint.from_dict(checkpoint)
    return not (
        int(cp.chunk_index or 0)
        or int(cp.rows_processed or 0)
        or cp.cursor_value is not None
        or int(cp.offset or 0)
    )


def evaluate_resume_safety(
    checkpoint: "Checkpoint | dict | None",
    *,
    job: dict | None = None,
    max_age_hours: float | None = None,
) -> dict[str, Any]:
    """Decide whether Resume is safe for operators.

    Returns ok / age_hours / reasons / warnings. Refuses when there is no
    durable progress token, the checkpoint is older than
    DATAFLOW_RESUME_MAX_AGE_HOURS (when set >0), or write_mode drifted vs
    the saved transfer request. A CDC cursor-gap job is a sanctioned restart
    (``gap_restart``) even without a checkpoint — the durable cursor is the
    problem. Delivery remains at-least-once.
    """

    out: dict[str, Any] = {
        "ok": False,
        "age_hours": None,
        "reasons": [],
        "warnings": [],
        "checkpoint": None,
        "honesty": (
            "Resume continues from last committed chunk - "
            "at-least-once upsert, not exactly-once."
        ),
    }
    job = job or {}
    from services.cdc_cursor_gap import job_has_cursor_gap

    if job_has_cursor_gap(job):
        out["ok"] = True
        out["gap_restart"] = True
        out["warnings"].append(
            "CDC cursor-gap recovery restarts the run — not a checkpoint continuation. "
            "when_needed snapshots current source keys then streams from the new tip. "
            "Purged-window events are gone. Not migration_proven."
        )
        out["honesty"] = (
            "Gap recovery is at-least-once upsert of the current source population, "
            "not continuous CDC across the lost window."
        )
        return out
    if _cancelled_before_any_commit(job, checkpoint):
        out["ok"] = True
        out["restart_from_watermark"] = True
        out["warnings"].append(
            "This incremental run was cancelled before any row committed. Resume "
            "restarts it from the last committed watermark and re-reads that delta."
        )
        logger.info(
            "Resume allowed for cancelled zero-row incremental job %s — restart "
            "from the last committed watermark",
            job.get("job_id") or job.get("_id") or "",
        )
        return out
    if checkpoint is None:
        out["reasons"].append(
            "No durable checkpoint - use Retry from start or re-run from Transfer Studio."
        )
        return out
    cp = checkpoint if isinstance(checkpoint, Checkpoint) else Checkpoint.from_dict(checkpoint)
    out["checkpoint"] = {
        "chunk_index": cp.chunk_index,
        "rows_processed": cp.rows_processed,
        "write_mode": cp.write_mode,
        "conflict_columns": list(cp.conflict_columns or []),
        "updated_at": cp.updated_at,
        "phase": cp.phase,
        "status": cp.status,
    }
    has_progress = (
        int(cp.chunk_index or 0) > 0
        or int(cp.rows_processed or 0) > 0
        or cp.cursor_value is not None
        or int(cp.offset or 0) > 0
        or int(cp.file_offset or 0) > 0
        or bool(cp.dynamodb_cursor)
        or bool(cp.kafka_cursor)
        or cp.qdrant_offset is not None
        or cp.es_search_after is not None
    )
    if not has_progress:
        overwrite_reason = _overwrite_must_restart(job)
        out["reasons"].append(
            overwrite_reason
            or "Checkpoint has no committed progress - refuse Resume to avoid a false restart."
        )
        return out

    age_hours = None
    if cp.updated_at:
        try:
            raw = str(cp.updated_at).replace("Z", "+00:00")
            ts = datetime.fromisoformat(raw)
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            age_hours = max(
                0.0,
                (datetime.now(timezone.utc) - ts.astimezone(timezone.utc)).total_seconds() / 3600.0,
            )
            out["age_hours"] = round(age_hours, 3)
        except Exception:
            out["warnings"].append("Checkpoint updated_at could not be parsed - age unknown.")

    if max_age_hours is None:
        try:
            max_age_hours = float(getenv_brand("DATAFLOW_RESUME_MAX_AGE_HOURS", "168") or "168")
        except ValueError:
            max_age_hours = 168.0
    if max_age_hours and age_hours is not None and age_hours > float(max_age_hours):
        out["reasons"].append(
            f"Checkpoint is {age_hours:.1f}h old (max {max_age_hours:g}h) - "
            "refuse stale Resume; Retry from start or re-Validate."
        )
        return out

    job = job or {}
    payload = job.get("transfer_request") if isinstance(job.get("transfer_request"), dict) else {}
    req_mode = str(payload.get("write_mode") or payload.get("load_mode") or "").strip().lower()
    cp_mode = str(cp.write_mode or "").strip().lower()
    if req_mode and cp_mode and req_mode != cp_mode and req_mode not in {"", "auto"}:
        out["reasons"].append(
            f"Write mode drifted (checkpoint={cp_mode}, request={req_mode}) - refuse unsafe Resume."
        )
        return out

    if str(job.get("status") or "").lower() in {"running", "pending"}:
        out["warnings"].append("Job already running/pending - Resume may be a no-op or race.")

    out["ok"] = True
    if age_hours is not None and age_hours > 24:
        out["warnings"].append(
            f"Checkpoint is {age_hours:.1f}h old - confirm destination still matches before Resume."
        )
    return out


def get_checkpoint_service(mongo=None) -> CheckpointService:
    return CheckpointService(mongo)


def resume_or_create_checkpoint(
    job_id: str,
    checkpoint_service: CheckpointService | None = None,
    defaults: dict[str, Any] | None = None,
) -> Checkpoint:
    """Load existing checkpoint or initialize a new one."""
    cp = checkpoint_service or CheckpointService()
    existing = cp.load(job_id)
    if existing:
        return existing
    merged = {"job_id": job_id}
    if defaults:
        merged.update(defaults)
    return Checkpoint.from_dict(merged)
