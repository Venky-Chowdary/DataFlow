"""Durable transfer job queue — Mongo claim + worker leases (Phase F5).

When claim mode is on (``SCHEDULER_MODE=claim`` / ``auto`` on multi-replica, or
``WORKER_FLEET=1``), API replicas enqueue job ids into ``transfer_job_queue``.
Workers (dedicated ``src.worker_main`` and/or the API claim loop) pull under
``worker_leases`` fencing so two replicas cannot execute the same job.
"""

from __future__ import annotations

import logging
import threading
import time
import uuid
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Any, Callable

from services.brand_env import getenv_brand
from services.ops_events import emit_event
from services.scheduler_mode import api_claim_loop_enabled, claim_queue_enabled
from services.tracing import submit_in_context
from services.worker_leases import WorkerLeaseStore, requires_distributed_backend, worker_id

_logger = logging.getLogger(__name__)

_api_claim_stop: threading.Event | None = None
_api_claim_thread: threading.Thread | None = None
#: Jobs a fleet loop in this process is running, for drain and for operators.
_fleet_running: set[str] = set()
_fleet_running_lock = threading.Lock()
# One pool for the process. Created at the claim cap before the loop so a
# later larger TRANSFER_WORKERS is not stuck on the first cap that ran.
_fleet_pool: ThreadPoolExecutor | None = None
_fleet_pool_cap: int = 0
#: The API claim loop's last turn (monotonic), whether it is running a job on
#: its own thread, and its last error: ``/health`` reports a loop that died
#: or stopped polling (D447: a thread that could not start ended it silently).
_claim_loop_state: dict[str, Any] = {"beat": 0.0, "busy": False, "error": "", "errors": 0}


class _NotStarted(RuntimeError):
    """A claimed job whose run could not start (no thread): it goes back on the queue."""


def fleet_executor(inflight_cap: int) -> ThreadPoolExecutor:
    """Thread pool sized to the claim cap.

    The pool used to be created on the first concurrent job and then reused
    forever, so a loop that started at 1 worker never grew when
    ``TRANSFER_WORKERS`` was 8. A larger cap replaces the smaller pool. A
    smaller later cap keeps the larger pool. ``inflight_cap == 1`` does not
    call this — that path stays serial.
    """
    global _fleet_pool, _fleet_pool_cap
    cap = max(1, int(inflight_cap))
    if _fleet_pool is not None and _fleet_pool_cap >= cap:
        return _fleet_pool
    previous = _fleet_pool
    pool = ThreadPoolExecutor(max_workers=cap, thread_name_prefix="df-fleet")
    _fleet_pool = pool
    _fleet_pool_cap = cap
    if previous is not None:
        previous.shutdown(wait=False, cancel_futures=False)
    return pool


def _queue_coll():  # type: ignore[no-untyped-def]
    try:
        from services.control_plane_store import mongo_collection

        return mongo_collection("transfer_job_queue")
    except Exception:
        return None


def fleet_enabled() -> bool:
    """True when transfers should enqueue to the Mongo worker queue (Phase F5).

    Resolved via :func:`services.scheduler_mode.claim_queue_enabled`.
    """
    return claim_queue_enabled()


def _workload_of(payload: dict[str, Any] | None) -> str:
    raw = str((payload or {}).get("workload") or "batch").strip().lower()
    if raw not in ("cdc", "batch"):
        return "batch"
    return raw


def enqueue_job(job_id: str, *, payload: dict[str, Any] | None = None) -> bool:
    """Enqueue a job for a fleet worker. Returns False if queue unavailable.

    ``workload`` is stamped on the queue document so a batch worker can skip
    CDC rows without reading the transfer payload.
    """
    coll = _queue_coll()
    if coll is None:
        if requires_distributed_backend() and fleet_enabled():
            _logger.error("Fleet enabled but Mongo queue unavailable; refuse enqueue for %s", job_id)
            emit_event(
                _logger, "job.queue.enqueue", outcome="failed",
                job_id=job_id, reason_code="queue_unavailable",
            )
            return False
        emit_event(
            _logger, "job.queue.enqueue", outcome="failed",
            job_id=job_id, reason_code="queue_unavailable",
        )
        return False
    body = dict(payload or {})
    workload = _workload_of(body)
    body["workload"] = workload
    try:
        coll.update_one(
            {"_id": job_id},
            {
                "$set": {
                    "job_id": job_id,
                    "status": "queued",
                    "payload": body,
                    "workload": workload,
                    "updated_at": datetime.now(timezone.utc),
                },
                "$setOnInsert": {"created_at": datetime.now(timezone.utc)},
            },
            upsert=True,
        )
        emit_event(
            _logger, "job.queue.enqueue", outcome="succeeded",
            job_id=job_id, reason_code="queued",
        )
        return True
    except Exception as exc:
        emit_event(
            _logger, "job.queue.enqueue", outcome="errored", job_id=job_id,
            reason_code="enqueue_error", error=exc,
        )
        return False


def cancel_queued_job(job_id: str) -> dict[str, Any]:
    """Stop the queue from starting or restarting this job.

    Cancel on the transfer document alone left the queue row ``queued``,
    so the worker claimed it and started the write. A ``claimed`` row has
    to leave the queue too: once its lease expires, reclaim would start a
    second writer while the first is still inside the write. The writer
    that already holds the row observes ``cancel_requested`` and stops.
    """
    coll = _queue_coll()
    if coll is None or not job_id:
        return {"queue": "unavailable"}
    try:
        result = coll.update_one(
            {"_id": job_id, "status": {"$in": ["queued", "claimed"]}},
            {
                "$set": {
                    "status": "cancelled",
                    "worker": "",
                    "finished_at": datetime.now(timezone.utc),
                    "updated_at": datetime.now(timezone.utc),
                }
            },
        )
    except Exception:
        _logger.exception("Failed to cancel queued job %s", job_id)
        return {"queue": "unavailable"}
    if getattr(result, "modified_count", 0):
        return {"queue": "cancelled"}
    return {"queue": "not_waiting"}


def queue_row_status(job_id: str) -> str | None:
    """Status of the job's queue row, or None when there is no row or queue."""
    coll = _queue_coll()
    if coll is None or not job_id:
        return None
    try:
        doc = coll.find_one({"_id": job_id}, {"status": 1})
    except Exception:
        _logger.debug("queue row lookup failed for %s", job_id, exc_info=True)
        return None
    if not doc:
        return None
    return str(doc.get("status") or "") or None


def _transfer_job_cancelled(job_id: str) -> bool:
    """True when the operator already cancelled this transfer."""
    if not job_id:
        return False
    try:
        from services.mongodb_service import get_mongodb_service

        mongo = get_mongodb_service()
        if mongo.is_cancel_requested(job_id):
            return True
        job = mongo.get_job(job_id) or {}
        return str(job.get("status") or "") == "cancelled"
    except Exception:
        _logger.debug("cancel check failed for %s", job_id, exc_info=True)
        return False


def _queued_claim_filter() -> dict[str, Any]:
    """Oldest-queued filter limited to this process's workloads.

    Unset ``WORKER_MODE`` (or both tokens) keeps ``{status: queued}`` so a
    single worker still drains the whole queue. Batch-only uses ``$ne: cdc``
    so a row written before workloads existed is still batch work.
    """
    from services.process_role import worker_workloads

    loads = worker_workloads()
    filt: dict[str, Any] = {"status": "queued"}
    if loads == frozenset({"batch"}):
        filt["workload"] = {"$ne": "cdc"}
    elif loads == frozenset({"cdc"}):
        filt["workload"] = "cdc"
    return filt


def _can_reclaim_workload(doc: dict[str, Any]) -> bool:
    from services.process_role import worker_workloads

    loads = worker_workloads()
    workload = str(doc.get("workload") or "batch")
    if workload == "cdc":
        return "cdc" in loads
    return "batch" in loads


def claim_next_job(lease_store: WorkerLeaseStore | None = None, ttl_seconds: int = 60) -> str | None:
    """Claim the oldest queued job this worker is allowed to run."""
    coll = _queue_coll()
    if coll is None:
        emit_event(
            _logger, "job.claim.acquire", outcome="skipped",
            job_id="", worker_id=worker_id(), reason_code="queue_unavailable",
        )
        return None
    store = lease_store or WorkerLeaseStore(worker_id())
    try:
        try:
            from pymongo import ReturnDocument

            return_doc = ReturnDocument.AFTER
        except Exception:
            return_doc = True  # type: ignore[assignment]
        skipped = 0
        while skipped < 20:
            doc = coll.find_one_and_update(
                _queued_claim_filter(),
                {
                    "$set": {
                        "status": "claimed",
                        "claimed_at": datetime.now(timezone.utc),
                        "worker": store.worker_id,
                        "updated_at": datetime.now(timezone.utc),
                    }
                },
                sort=[("created_at", 1)],
                return_document=return_doc,
            )
            if not doc:
                emit_event(
                    _logger, "job.claim.acquire", outcome="skipped",
                    job_id="", worker_id=store.worker_id, reason_code="queue_empty",
                )
                return None
            job_id = str(doc.get("job_id") or doc.get("_id"))
            if _transfer_job_cancelled(job_id):
                coll.update_one(
                    {"_id": doc["_id"], "status": "claimed", "worker": store.worker_id},
                    {
                        "$set": {
                            "status": "cancelled",
                            "worker": "",
                            "finished_at": datetime.now(timezone.utc),
                            "updated_at": datetime.now(timezone.utc),
                        }
                    },
                )
                skipped += 1
                continue
            break
        else:
            return None
        if not store.acquire(job_id, ttl_seconds=ttl_seconds):
            coll.update_one(
                {"_id": doc["_id"], "status": "claimed", "worker": store.worker_id},
                {"$set": {"status": "queued", "worker": "", "updated_at": datetime.now(timezone.utc)}},
            )
            emit_event(
                _logger, "job.claim.acquire", outcome="skipped",
                job_id=job_id, worker_id=store.worker_id,
                reason_code="held_by_other",
            )
            return None
        _mark_transfer_job_claimed(job_id, store)
        emit_event(
            _logger, "job.claim.acquire", outcome="succeeded",
            job_id=job_id, worker_id=store.worker_id,
        )
        return job_id
    except Exception as exc:
        emit_event(
            _logger, "job.claim.acquire", outcome="errored",
            job_id="", worker_id=store.worker_id, reason_code="claim_error",
            error=exc,
        )
        return None


def _mark_transfer_job_claimed(job_id: str, store: WorkerLeaseStore) -> None:
    """Best-effort CAS on transfer_jobs for operator-visible ownership."""
    try:
        from services.mongodb_service import get_mongodb_service

        mongo = get_mongodb_service()
        fence = store.get_fence(job_id)
        # Prefer atomic pending/queued → running when the helper exists.
        updater = getattr(mongo, "claim_job_for_execution", None)
        if callable(updater):
            updater(job_id, worker_id=store.worker_id, lease_fence=fence)
            return
        mongo.update_job_status(
            job_id,
            "running",
            phase="claimed",
            message=f"Claimed by worker {store.worker_id}",
            lease_fence=fence,
        )
    except Exception as exc:
        _logger.debug("transfer_jobs claim stamp skipped for %s: %s", job_id, exc)


def reclaim_stale_claims(
    *,
    older_than_seconds: int = 120,
    lease_store: WorkerLeaseStore | None = None,
) -> int:
    """Re-queue claimed jobs whose worker died before finishing.

    A live lease is not stale, even when ``claimed_at`` is old — CDC holds
    that lease for the life of the slot. A batch worker also leaves CDC rows
    alone so a batch scale-down cannot requeue a capture it does not own.
    """
    coll = _queue_coll()
    if coll is None:
        emit_event(
            _logger, "job.claim.reclaim", outcome="succeeded", reclaimed_count=0,
        )
        return 0
    store = lease_store or WorkerLeaseStore(worker_id())
    cutoff = datetime.now(timezone.utc).timestamp() - max(30, int(older_than_seconds))
    try:
        # claimed_at may be datetime; compare loosely via updated_at when present.
        stale = list(coll.find({"status": "claimed"}).limit(200))
        n = 0
        for doc in stale:
            if not _can_reclaim_workload(doc):
                continue
            job_id = str(doc.get("job_id") or doc.get("_id") or "")
            if job_id and _transfer_job_cancelled(job_id):
                coll.update_one(
                    {"_id": doc["_id"], "status": "claimed"},
                    {
                        "$set": {
                            "status": "cancelled",
                            "worker": "",
                            "finished_at": datetime.now(timezone.utc),
                            "updated_at": datetime.now(timezone.utc),
                        }
                    },
                )
                continue
            if job_id and store.is_held(job_id):
                continue
            claimed = doc.get("claimed_at") or doc.get("updated_at")
            ts = None
            if isinstance(claimed, datetime):
                ts = claimed.replace(tzinfo=timezone.utc).timestamp() if claimed.tzinfo is None else claimed.timestamp()
            elif isinstance(claimed, (int, float)):
                ts = float(claimed)
            if ts is None or ts > cutoff:
                continue
            coll.update_one(
                {"_id": doc["_id"], "status": "claimed"},
                {"$set": {"status": "queued", "worker": "", "updated_at": datetime.now(timezone.utc)}},
            )
            n += 1
        emit_event(
            _logger, "job.claim.reclaim", outcome="succeeded",
            reclaimed_count=n,
        )
        return n
    except Exception as exc:
        emit_event(
            _logger, "job.claim.reclaim", outcome="errored",
            reclaimed_count=0, error=exc,
        )
        return 0


def _mark_fleet_lease_lost(job_id: str) -> None:
    """Stop the writer when its lease heartbeat is refused.

    The flag is what the write loop reads. A status write can lose the
    fence to the worker that took the lease; the flag does not.
    """
    try:
        from services.mongodb_service import get_mongodb_service

        mongo = get_mongodb_service()
        mongo.request_job_cancel(job_id)
        mongo.update_job_status(
            job_id,
            "cancelled",
            phase="cancelled",
            error="Lease lost to another worker; aborting to prevent dual writes",
            message="Lease lost — cooperative cancel",
        )
    except Exception as exc:  # noqa: BLE001 - lease loss must still stop the writer
        emit_event(
            _logger, "job.lease.lost", outcome="failed",
            job_id=job_id, error=exc,
        )


def _run_with_lease_heartbeat(
    store: WorkerLeaseStore,
    job_id: str,
    handler: Callable[[str], None],
    ttl_seconds: int | None = None,
) -> None:
    """Run ``handler`` while this process still owns the lease."""
    from services.lease_heartbeat import start_lease_heartbeat
    from services.platform_capacity import note_spawn_failure

    try:
        stop = start_lease_heartbeat(
            store,
            job_id,
            ttl_seconds=ttl_seconds,
            on_lost=lambda: _mark_fleet_lease_lost(job_id),
        )
    except RuntimeError as exc:
        if not note_spawn_failure(exc):
            raise
        raise _NotStarted(str(exc)) from exc  # the handler never ran
    try:
        handler(job_id)
    finally:
        stop()


def _unless_refused(
    refused: threading.Event,
    store: WorkerLeaseStore,
    job_id: str,
    handler: Callable[[str], None],
    ttl_seconds: int | None = None,
) -> None:
    """Run the claimed job unless its submit was refused (it was requeued then)."""
    if refused.is_set():
        return
    _run_with_lease_heartbeat(store, job_id, handler, ttl_seconds)


def _finish_queue_row(job_id: str, *, status: str) -> None:
    coll = _queue_coll()
    if coll is None:
        return
    coll.update_one(
        {"_id": job_id},
        {
            "$set": {
                "status": status,
                "finished_at": datetime.now(timezone.utc),
                "updated_at": datetime.now(timezone.utc),
            }
        },
    )


def worker_drain_seconds() -> float:
    """How long a stopping worker lets in-flight transfers reach a safe point.

    ``WORKER_DRAIN_SECONDS`` (default 25). Kubernetes must allow more than
    this before SIGKILL: the chart sets ``terminationGracePeriodSeconds`` from
    the same value plus a margin.
    """
    try:
        return max(0.0, float(getenv_brand("WORKER_DRAIN_SECONDS", "25") or "25"))
    except ValueError:
        return 25.0


def fleet_inflight_job_ids() -> frozenset[str]:
    """Jobs a fleet loop in this process is running right now."""
    with _fleet_running_lock:
        return frozenset(_fleet_running)


def _supersede_local_run(job_id: str) -> bool:
    """Tell this process's writer for ``job_id`` to stop at its next batch boundary.

    Uses the run-attempt fence (``services.cancel_check``): the job gets a new
    attempt id, so the running attempt finds itself superseded between
    batches and stops quietly, exactly as it does when a resume takes over.
    The cancel flag is not touched: a drain is not an operator cancel, and the
    next worker must be able to claim the job.
    """
    try:
        from services.mongodb_service import get_mongodb_service

        return bool(
            get_mongodb_service().update_job_fields(
                job_id, {"run_attempt": f"handover-{uuid.uuid4().hex}"}, touch_updated_at=False
            )
        )
    except Exception as exc:  # noqa: BLE001 - the job then waits for lease expiry, as before
        emit_event(_logger, "job.drain.handover", outcome="errored", job_id=job_id, error=exc)
        return False


def _transfer_job_finished(job_id: str) -> bool:
    """True when the transfer reached a terminal state (it must not run again)."""
    try:
        from services.job_status import TERMINAL_STATUSES
        from services.mongodb_service import get_mongodb_service

        job = get_mongodb_service().get_job(job_id) or {}
        return str(job.get("status") or "").lower() in TERMINAL_STATUSES
    except Exception:  # noqa: BLE001 - unknown is treated as "not finished": lease expiry decides
        _logger.debug("terminal check failed for %s", job_id, exc_info=True)
        return False


def _requeue_claimed_row(job_id: str, worker: str) -> None:
    """Put this worker's claimed queue row back so another worker claims it now."""
    coll = _queue_coll()
    if coll is None:
        return
    coll.update_one(
        {"_id": job_id, "status": "claimed", "worker": worker},
        {"$set": {"status": "queued", "worker": "", "updated_at": datetime.now(timezone.utc)}},
    )


def run_fleet_loop(
    handler: Callable[[str], None],
    *,
    poll_seconds: float = 2.0,
    stop_event: threading.Event | None = None,
    max_inflight: int | None = None,
    drain_seconds: float | None = None,
) -> None:
    """Blocking loop for a worker process: reclaim → claim → handle → release.

    When ``max_inflight`` > 1, claims feed a local thread pool so one worker
    process can run several transfers concurrently (bounded by TRANSFER_WORKERS).

    Once ``stop_event`` is set (SIGTERM, API shutdown) the loop claims nothing
    more and drains for at most ``drain_seconds``: transfers that finish in
    that time end normally. Before the time is up, the ones still running are
    superseded through the run-attempt fence so their writers stop at the
    next batch boundary; each one that stops has its queue row put back and
    its lease released, so another worker resumes it at once. A writer that
    does not stop in time keeps its lease: it is never handed to a second
    writer while the first may still be writing.
    """
    stop = stop_event or threading.Event()
    store = WorkerLeaseStore(worker_id())
    grace = float(drain_seconds if drain_seconds is not None else worker_drain_seconds())
    handed_over: set[str] = set()
    owned: set[str] = set()
    drained = threading.Event()

    def _begin(jid: str) -> None:
        with _fleet_running_lock:
            _fleet_running.add(jid)

    def _settle(jid: str, *, failed: BaseException | None = None) -> None:
        """Queue row and lease for a job whose handler has returned."""
        try:
            # A job superseded for the drain goes back on the queue — unless it
            # finished in the same instant: a completed append must not run twice.
            if jid in handed_over and not _transfer_job_finished(jid):
                _requeue_claimed_row(jid, store.worker_id)
                emit_event(_logger, "job.drain.handover", outcome="succeeded", job_id=jid)
            elif isinstance(failed, _NotStarted):
                # Never ran: back on the queue for this or another worker (D447).
                _requeue_claimed_row(jid, store.worker_id)
                emit_event(
                    _logger, "job.claim.deferred", outcome="failed", job_id=jid,
                    reason_code="platform_capacity",
                )
            elif failed is not None:
                emit_event(
                    _logger, "job.handler.run", outcome="errored",
                    job_id=jid, error=failed,
                )
                _finish_queue_row(jid, status="failed")
            else:
                _finish_queue_row(
                    jid,
                    status="cancelled" if _transfer_job_cancelled(jid) else "done",
                )
        finally:
            store.release(jid)
            with _fleet_running_lock:
                _fleet_running.discard(jid)

    def _hand_over_running() -> None:
        for jid in sorted(fleet_inflight_job_ids() & owned):
            if jid not in handed_over and _supersede_local_run(jid):
                handed_over.add(jid)

    # The serial path runs the handler on this thread, so the hand-over near
    # the end of the grace period has to come from another one. The last third
    # of the period (at most 10s) is what a superseded writer gets to stop in.
    margin = min(10.0, grace / 3.0)

    def _drain_watch() -> None:
        stop.wait()
        if drained.wait(max(0.0, grace - margin)):
            return
        _hand_over_running()

    try:
        threading.Thread(target=_drain_watch, name="df-fleet-drain", daemon=True).start()
    except RuntimeError:
        # No thread for the drain watch (D447): claiming goes on; a drain then
        # waits out its grace period without the early hand-over.
        _logger.warning("fleet drain watch could not start", exc_info=True)
    try:
        inflight_cap = int(
            max_inflight
            if max_inflight is not None
            else (getenv_brand("TRANSFER_WORKERS", "8") or "8")
        )
    except ValueError:
        inflight_cap = 8
    inflight_cap = max(1, inflight_cap)
    from services.lease_heartbeat import lease_ttl_seconds

    # Claim and heartbeat must share one TTL. A 60s claim with a longer
    # heartbeat interval expires before the first extension, and reclaim
    # starts a second overwrite.
    lease_ttl = lease_ttl_seconds()
    inflight: dict[str, Future[Any]] = {}
    # Size the pool before the first claim. Creating it inside the loop left
    # every later call on the first cap that happened to run.
    pool = fleet_executor(inflight_cap) if inflight_cap > 1 else None

    def _reap() -> None:
        done = [jid for jid, fut in list(inflight.items()) if fut.done()]
        for jid in done:
            fut = inflight.pop(jid)
            try:
                fut.result()
            except Exception as exc:
                _settle(jid, failed=exc)
            else:
                _settle(jid)

    def _claim_once() -> bool:
        """One turn: reclaim, reap, claim one job and start it. ``True``: one started."""
        reclaim_stale_claims()
        _reap()
        if len(inflight) >= inflight_cap:
            stop.wait(min(poll_seconds, 0.5))
            return False
        job_id = claim_next_job(store, ttl_seconds=lease_ttl)
        if not job_id:
            stop.wait(poll_seconds)
            return False
        owned.add(job_id)
        _begin(job_id)
        if inflight_cap == 1:
            _claim_loop_state["busy"] = True
            try:
                _run_with_lease_heartbeat(store, job_id, handler, lease_ttl)
            except Exception as exc:
                _settle(job_id, failed=exc)
            else:
                _settle(job_id)
            finally:
                _claim_loop_state["busy"] = False
            time.sleep(0.05)
            return True
        # Concurrent path. The lease was already acquired in claim_next_job;
        # transfer_scheduler.submit would try to acquire again and skip.
        # Heartbeat here — submit's heartbeat does not run on this path.
        if pool is None:
            raise RuntimeError("Fleet pool was not opened for a concurrent claim loop")
        refused = threading.Event()
        try:
            inflight[job_id] = submit_in_context(
                pool, _unless_refused, refused, store, job_id, handler, lease_ttl
            )
        except RuntimeError as exc:
            # No worker thread could start (D447). The pool may still have
            # queued the work item: ``refused`` keeps it from running later,
            # behind a requeued row another worker may already have claimed.
            refused.set()
            _give_back(job_id, exc)
            raise
        time.sleep(0.05)
        return True

    backoff = 0.0

    def _give_back(jid: str, exc: BaseException) -> None:
        """A claimed job the pool could not take: requeue it, free its lease."""
        try:
            _requeue_claimed_row(jid, store.worker_id)
        except Exception:  # noqa: BLE001 - the lease expiry hands it on anyway
            _logger.warning("could not requeue %s after a refused start", jid, exc_info=True)
        finally:
            store.release(jid)
            owned.discard(jid)
            with _fleet_running_lock:
                _fleet_running.discard(jid)
        emit_event(
            _logger, "job.claim.deferred", outcome="failed", job_id=jid,
            reason_code="platform_capacity", error=exc,
        )

    while not stop.is_set():
        _claim_loop_state["beat"] = time.monotonic()
        if backoff:
            stop.wait(backoff)
            if stop.is_set():
                break
        try:
            _claim_once()
        except Exception as exc:  # noqa: BLE001 - the loop outlives one bad turn
            # D447: a thread that could not start (or a store that failed) used
            # to end this thread for good, silently: no job was claimed again.
            from services.platform_capacity import note_spawn_failure

            note_spawn_failure(exc)
            _claim_loop_state["errors"] = int(_claim_loop_state["errors"]) + 1
            _claim_loop_state["error"] = type(exc).__name__
            _logger.warning("claim loop turn failed; backing off", exc_info=True)
            backoff = min(30.0, max(1.0, backoff * 2 or poll_seconds))
        else:
            backoff = 0.0
            _claim_loop_state["error"] = ""

    # Draining: nothing new is claimed. Wait for what is running, bounded.
    deadline = time.monotonic() + grace
    _reap()
    while inflight and time.monotonic() < deadline:
        time.sleep(min(0.05, max(0.0, deadline - time.monotonic())))
        _reap()
    drained.set()
    if inflight:
        # Still writing after the grace period. Their leases stay held (the
        # heartbeat runs until the process exits) and expire afterwards, so
        # reclaim hands them on only once this writer is really gone.
        emit_event(
            _logger, "job.drain.timeout", outcome="failed",
            reason_code="grace_period_elapsed", job_count=len(inflight),
        )


def api_claim_inflight() -> int:
    """How many transfers one API process may run at once.

    The claim loop used to pin this at 1, so every job waited behind the
    previous one and a schedule fire stuck in that queue was cancelled when
    the next slot arrived. ``TRANSFER_WORKERS`` is the same cap the local
    scheduler already uses.
    """
    try:
        return max(1, int(getenv_brand("TRANSFER_WORKERS", "8") or "8"))
    except ValueError:
        return 8


def start_api_claim_loop(*, poll_seconds: float | None = None) -> bool:
    """Start a daemon claim loop inside the API process (Phase F5).

    Returns True when the loop was started (or already running).
    """
    global _api_claim_stop, _api_claim_thread
    if not api_claim_loop_enabled():
        return False
    if _api_claim_thread is not None and _api_claim_thread.is_alive():
        return True
    from src.transfer.background import run_fleet_job

    stop = threading.Event()
    _api_claim_stop = stop

    def _run() -> None:
        try:
            secs = float(
                poll_seconds
                if poll_seconds is not None
                else (getenv_brand("WORKER_POLL", "2") or "2")
            )
        except ValueError:
            secs = 2.0
        _logger.info(
            "API claim loop starting (worker_id=%s, mode=claim)",
            worker_id(),
        )
        run_fleet_loop(
            run_fleet_job,
            poll_seconds=secs,
            stop_event=stop,
            max_inflight=api_claim_inflight(),
        )

    _api_claim_thread = threading.Thread(
        target=_run, name="df-api-claim", daemon=True
    )
    _api_claim_thread.start()
    return True


def claim_loop_health(*, stall_seconds: float = 120.0) -> dict[str, Any]:
    """Whether this API process's claim loop is alive and polling (D447).

    ``ok`` is True when no claim loop was started here. A loop thread that
    died, or that has not turned for ``stall_seconds`` while not running a job
    on its own thread, is reported by name.
    """
    thread = _api_claim_thread
    if thread is None:
        return {"ok": True, "running": False, "reason": ""}
    age = time.monotonic() - float(_claim_loop_state.get("beat") or 0.0)
    if not thread.is_alive():
        reason = "Datawrap's job claim loop has stopped; queued jobs are not being started"
    elif _claim_loop_state.get("beat") and not _claim_loop_state.get("busy") and age > stall_seconds:
        reason = f"Datawrap's job claim loop has not polled for {age:.0f}s"
    else:
        reason = ""
    return {
        "ok": not reason,
        "running": thread.is_alive(),
        "reason": reason,
        "last_turn_seconds_ago": round(age, 1) if _claim_loop_state.get("beat") else None,
        "turn_errors": int(_claim_loop_state.get("errors") or 0),
    }


def stop_api_claim_loop(timeout: float | None = None) -> None:
    """Stop claiming, drain in-flight transfers, and wait for the loop to return.

    ``timeout`` bounds the wait (default: the drain period plus a margin).
    """
    global _api_claim_stop, _api_claim_thread
    thread = _api_claim_thread
    if _api_claim_stop is not None:
        _api_claim_stop.set()
    if thread is not None and thread is not threading.current_thread():
        thread.join(timeout if timeout is not None else worker_drain_seconds() + 5.0)
    _api_claim_thread = None
    _api_claim_stop = None
