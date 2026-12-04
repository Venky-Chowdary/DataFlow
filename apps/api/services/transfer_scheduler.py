"""Durable, process-level transfer scheduler.

Replaces ad-hoc daemon threads with a bounded `ThreadPoolExecutor`. Jobs submitted
through the scheduler survive the originating request/response cycle and are
tracked through `job_store` / MongoDB. ``services.orphan_jobs`` finds a job
whose worker died and resumes it from its checkpoint or fails it.
"""

from __future__ import annotations

import atexit
import concurrent.futures
import logging
from services.brand_env import getenv_brand
from services.ops_events import emit_event
import threading
from typing import Any, Callable

from services.worker_leases import WorkerLeaseStore, worker_id

_logger = logging.getLogger(__name__)

_executor: concurrent.futures.ThreadPoolExecutor | None = None
_started = threading.Event()
_shutdown = False
#: Set while :func:`drain` runs: no new transfer is accepted.
_draining = False
#: Set by a drain that ran after SIGTERM: the process is exiting, and a request
#: that finishes after the drain must not start a transfer (ops review round 2,
#: Low). Only :func:`start` (a new lifespan) opens the pool again.
_closed_for_exit = False
#: Futures of transfers submitted and not finished, by job id.
_futures: dict[concurrent.futures.Future, str] = {}
_futures_lock = threading.Lock()
_worker_id = worker_id()
_lease_store = WorkerLeaseStore(_worker_id)
#: job id -> runs of it this process has submitted and not finished. A count,
#: not a set: a resume can start while the cancelled run is still stopping,
#: and the old run's exit must not make the new one look ownerless (D213).
_inflight: dict[str, int] = {}
_inflight_lock = threading.Lock()


def _ensure_executor() -> concurrent.futures.ThreadPoolExecutor:
    """Lazily create the shared thread pool."""
    global _executor, _shutdown
    if _shutdown:
        raise RuntimeError("Transfer scheduler has been shut down")
    if _draining or _closed_for_exit:
        raise RuntimeError("Transfer scheduler is draining for shutdown")
    if _executor is None or _executor._shutdown:
        # Phase F6 — default concurrent jobs raised 4 → 8 (still process-local pool).
        max_workers = max(1, int(getenv_brand("TRANSFER_WORKERS", "8")))
        _executor = concurrent.futures.ThreadPoolExecutor(
            max_workers=max_workers,
            thread_name_prefix="df-transfer-",
        )
        atexit.register(shutdown, wait=False, log=False)
    return _executor


def start() -> None:
    """Start the scheduler and make it ready to accept jobs."""
    global _closed_for_exit
    _closed_for_exit = False
    _ensure_executor()
    _started.set()
    _logger.info("Transfer scheduler started")
    emit_event(_logger, "scheduler.service.start", outcome="succeeded")


def shutdown(wait: bool = True, log: bool = True) -> None:
    """Gracefully stop accepting new work and optionally wait for in-flight jobs.

    ``log`` is off for the interpreter-exit path: the logging handlers' streams
    are already closed by then, so the shutdown line was emitted as a
    ``--- Logging error --- ValueError: I/O operation on closed file`` traceback
    on every process exit rather than as a message anyone could read.
    """
    global _executor, _shutdown
    _shutdown = True
    _started.clear()
    if _executor:
        _executor.shutdown(wait=wait, cancel_futures=False)
        _executor = None
    if log:
        _logger.info("Transfer scheduler shut down")
        emit_event(_logger, "scheduler.service.stop", outcome="succeeded")


def running() -> bool:
    return _started.is_set()


def submit(job_id: str, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> concurrent.futures.Future:
    """Schedule a transfer job on the durable thread pool.

    A short-lived worker lease is acquired for ``job_id`` so multiple Railway
    replicas do not run the same transfer concurrently.  If another replica
    already holds the lease, the duplicate submission is ignored.

    While the job runs, a background thread heartbeats the lease every half TTL
    so long-running transfers are not stolen by another replica.
    """
    executor = _ensure_executor()
    if not _started.is_set():
        _started.set()

    ttl_seconds = int(getenv_brand("WORKER_LEASE_TTL", "60"))
    if not _lease_store.acquire(job_id, ttl_seconds=ttl_seconds):
        _logger.warning("Transfer job %s is already leased by another worker; skipping", job_id)
        emit_event(
            _logger, "schedule.run.skip", outcome="skipped",
            reason_code="already_leased", job_id=job_id,
        )
        future: concurrent.futures.Future[Any] = concurrent.futures.Future()
        future.set_result(None)
        return future

    _logger.info("Scheduling transfer job %s", job_id)

    # Capture the inbound request's OTel context so the transfer root span
    # nests under the HTTP span that scheduled it. ThreadPoolExecutor does
    # not propagate contextvars / OTel context on its own.
    try:
        from services.tracing import capture_context

        parent_ctx = capture_context()
    except Exception:
        parent_ctx = None

    fence = _lease_store.get_fence(job_id)

    def _mark_lease_lost() -> None:
        """Cooperative cancel so the transfer aborts on next checkpoint poll."""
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
                lease_fence=fence,
            )
        except Exception as exc:
            emit_event(
                _logger, "job.lease.lost", outcome="failed",
                job_id=job_id, error=exc,
            )

    from services.lease_heartbeat import start_lease_heartbeat

    # The heartbeat starts at submit, not when a pool thread is free. A job
    # queued behind TRANSFER_WORKERS running transfers otherwise loses its
    # lease while it waits and looks ownerless to another replica. It beats on
    # the one shared heartbeat thread: a thread per queued job grew without
    # bound while the queue did (D447 review).
    try:
        stop_heartbeat = start_lease_heartbeat(
            _lease_store,
            job_id,
            ttl_seconds=ttl_seconds,
            on_lost=_mark_lease_lost,
            fence=fence,
            shared=True,
        )
    except RuntimeError as exc:
        _lease_store.release(job_id, fence=fence)
        _raise_no_thread(exc, job_id)
        raise
    mark_local_run(job_id)
    from services.platform_capacity import StartGate, note_spawn_failure

    #: Started or refused, never both: when no worker thread could take the
    #: job, its item may still be queued in the pool, and a worker that frees
    #: up must not run it after its lease was released (D447).
    gate = StartGate()

    def _done() -> None:
        # Release only the lease THIS run took. After a same-process takeover
        # the process's current fence is the newer run's (QA D213).
        stop_heartbeat()
        _lease_store.release(job_id, fence=fence)
        unmark_local_run(job_id)

    def _leased_fn(*a: Any, **kw: Any) -> Any:
        detach_token = None
        try:
            from services.tracing import attach_context, detach_context

            detach_token = attach_context(parent_ctx)
        except Exception:
            detach_token = None

        # Bind the job id on the worker thread. Contextvars do not cross a
        # ThreadPoolExecutor boundary, so without this the lease/heartbeat logs
        # for this job would be anonymous even though the engine's are not.
        log_token = None
        try:
            from services.logging_config import reset_job_id, set_job_id

            log_token = set_job_id(job_id)
        except Exception:
            log_token = None

        try:
            return fn(*a, **kw)
        finally:
            _done()
            if detach_token is not None:
                try:
                    from services.tracing import detach_context

                    detach_context(detach_token)
                except Exception:
                    pass
            if log_token is not None:
                try:
                    from services.logging_config import reset_job_id

                    reset_job_id(log_token)
                except Exception:
                    pass

    try:
        future = executor.submit(gate.wrap(_leased_fn), *args, **kwargs)
    except RuntimeError as exc:
        if gate.refuse():
            _done()
            _raise_no_thread(exc, job_id)
            raise
        # A worker that freed up already took it: it runs (and releases) as usual.
        note_spawn_failure(exc)
        future = gate.mirror
    except Exception:
        if gate.refuse():
            _done()
            raise
        future = gate.mirror
    with _futures_lock:
        _futures[future] = job_id

    def _forget(fut: concurrent.futures.Future) -> None:
        with _futures_lock:
            _futures.pop(fut, None)
        if fut.cancelled():
            _done()  # never started: its lease and heartbeat end here

    future.add_done_callback(_forget)
    return future


def _raise_no_thread(exc: RuntimeError, job_id: str) -> None:
    """A job that could not get a worker thread: Datawrap's capacity, by name."""
    from services.platform_capacity import (
        PlatformCapacityExhausted,
        capacity_message,
        note_spawn_failure,
    )

    resource = note_spawn_failure(exc)
    if resource:
        raise PlatformCapacityExhausted(
            capacity_message(f"transfer job {job_id}", resource, str(exc)), resource=resource
        ) from exc


def drain(grace_seconds: float | None = None) -> list[str]:
    """Stop taking transfers and drain the pool for shutdown (ops review M12).

    Running transfers get ``grace_seconds`` (default ``WORKER_DRAIN_SECONDS``)
    to finish. Before the time is up, the ones still running are superseded
    through the run-attempt fence, so their writers stop at the next batch
    boundary and release their leases; the orphan sweep resumes them from
    their checkpoint. A transfer that never started is cancelled and its
    lease released. A writer that does not stop in time keeps its lease, so
    nothing else writes while it may still be writing. Returns the job ids
    still running when the drain gave up. The pool takes work again after,
    unless the process received SIGTERM: then it stays closed until it exits.
    """
    global _executor, _draining, _closed_for_exit
    from services import shutdown_signal

    from services.worker_fleet import _supersede_local_run, worker_drain_seconds

    grace = worker_drain_seconds() if grace_seconds is None else max(0.0, float(grace_seconds))
    _draining = True
    _started.clear()
    executor = _executor
    try:
        if executor is None:
            return []
        with _futures_lock:
            tracked = dict(_futures)
        for future in tracked:
            future.cancel()  # only succeeds for a transfer that has not started
        running = {f: jid for f, jid in tracked.items() if not f.cancelled()}
        # The last third of the period (at most 10 s) is what a superseded
        # writer gets to reach a batch boundary, as in the worker drain.
        margin = min(10.0, grace / 3.0)
        _finished, pending = concurrent.futures.wait(running, timeout=max(0.0, grace - margin))
        if pending:
            for jid in sorted({running[f] for f in pending}):
                if _supersede_local_run(jid):
                    emit_event(_logger, "job.drain.handover", outcome="succeeded", job_id=jid)
            _finished, pending = concurrent.futures.wait(pending, timeout=margin)
        executor.shutdown(wait=False, cancel_futures=True)
        left = sorted({running[f] for f in pending})
        if left:
            emit_event(
                _logger, "job.drain.timeout", outcome="failed",
                reason_code="grace_period_elapsed", job_count=len(left),
            )
        return left
    finally:
        if _executor is executor:
            _executor = None
        _closed_for_exit = _closed_for_exit or shutdown_signal.signalled()
        _draining = False


def mark_local_run(job_id: str) -> None:
    """Count one more run of ``job_id`` in this process (nesting allowed)."""
    with _inflight_lock:
        _inflight[job_id] = _inflight.get(job_id, 0) + 1


def unmark_local_run(job_id: str) -> None:
    with _inflight_lock:
        left = _inflight.get(job_id, 0) - 1
        if left > 0:
            _inflight[job_id] = left
        else:
            _inflight.pop(job_id, None)


def local_job_ids() -> frozenset[str]:
    """Jobs this process has submitted and not yet finished."""
    with _inflight_lock:
        return frozenset(_inflight)
