"""Keep a worker lease alive for the life of the transfer that holds it.

The fleet claim loop used to acquire a 60s lease and never extend it. After
two minutes ``reclaim_stale_claims`` requeued the same job, and the second
start overwrite-dropped the table the first writer was still filling. The
scheduler path already heartbeats. This is that same algorithm, so a batch
that runs longer than the lease TTL stays one writer.
"""

from __future__ import annotations

import logging
import threading
from typing import Callable

from services.brand_env import getenv_brand
from services.ops_events import emit_event
from services.worker_leases import WorkerLeaseStore

_logger = logging.getLogger(__name__)


def lease_ttl_seconds() -> int:
    try:
        return max(15, int(getenv_brand("WORKER_LEASE_TTL", "60") or "60"))
    except ValueError:
        return 60


def start_lease_heartbeat(
    store: WorkerLeaseStore,
    job_id: str,
    *,
    ttl_seconds: int | None = None,
    interval_seconds: float | None = None,
    on_lost: Callable[[], None] | None = None,
    fence: int | None = None,
    shared: bool = False,
) -> Callable[[], None]:
    """Extend ``job_id``'s lease until the returned stop function runs.

    ``shared=True`` beats it on the process's one shared heartbeat thread
    instead of a thread of its own: the scheduler leases a job at submit, and
    a thread per *queued* job grew without bound behind busy workers (D447).

    ``on_lost`` runs once when a heartbeat is refused (the lease expired or
    another worker took the fence). The writer must treat that as cancel.

    ``fence`` is the fence this run acquired (default: the process's current
    one at start). The beat extends that fence only. When a newer run of the
    same job in this process has taken a newer fence (a resume while the
    cancelled run was still stopping), this run was superseded, not robbed:
    ``on_lost`` would cancel the newer run, so the beat just stops. The old
    run stops on the run-attempt fence (D168). QA D213.
    """
    from services.worker_leases import active_fence

    own_fence = fence if fence is not None else active_fence(job_id)
    ttl = int(ttl_seconds if ttl_seconds is not None else lease_ttl_seconds())
    interval = float(interval_seconds if interval_seconds is not None else max(5, ttl // 2))
    if shared:
        return _SHARED.register(_Lease(store, job_id, ttl, interval, own_fence, on_lost))
    stop_event = threading.Event()
    #: ``stop_event`` is set under it, and ``on_lost`` starts only after a
    #: check under it: never once ``_stop`` has run (D447 round 4: a beat still
    #: in the store when the job finished cancel-requested the finished job).
    stop_lock = threading.Lock()

    def _beat() -> None:
        import time

        last_ok = time.monotonic()
        # Extend once before sleeping. The claim TTL is the same length as
        # this interval when the interval is half the TTL, so waiting first
        # lets reclaim start a second writer before the first beat lands.
        while not stop_event.is_set():
            began = time.monotonic()
            try:
                ok = store.heartbeat(job_id, ttl_seconds=ttl, fence=own_fence)
            except Exception:  # noqa: BLE001 - retried until the lease could have expired
                _logger.warning("Lease heartbeat errored for job %s", job_id, exc_info=True)
                if time.monotonic() - last_ok < ttl:
                    if stop_event.wait(_retry_seconds(interval)):
                        break
                    continue
                ok = False  # no beat landed for a whole TTL: the lease may be gone
            if ok:
                last_ok = began
                if stop_event.wait(interval):
                    break
                continue
            with stop_lock:
                if stop_event.is_set():
                    break  # the job ended and released its lease: a refusal now is expected
            current = active_fence(job_id)
            if own_fence is not None and current is not None and current > own_fence:
                emit_event(
                    _logger, "job.lease.heartbeat", outcome="skipped",
                    job_id=job_id, reason_code="superseded_in_process",
                )
                break
            _logger.warning("Lease heartbeat failed for job %s", job_id)
            emit_event(
                _logger, "job.lease.heartbeat", outcome="failed",
                job_id=job_id,
            )
            emit_event(
                _logger, "job.lease.lost", outcome="failed",
                job_id=job_id,
            )
            if on_lost is not None:
                try:
                    on_lost()
                except Exception as exc:  # noqa: BLE001 - lease loss must still stop the beater
                    emit_event(
                        _logger, "job.lease.lost", outcome="failed",
                        job_id=job_id, error=exc,
                    )
            break

    thread = threading.Thread(target=_beat, name=f"df-lease-{job_id}", daemon=True)
    thread.start()

    def _stop() -> None:
        with stop_lock:
            stop_event.set()
        thread.join(timeout=max(1.0, interval))

    return _stop


def _retry_seconds(interval: float) -> float:
    """How soon a beat the store errored on is tried again (well inside the TTL)."""
    return max(0.2, min(interval, interval / 4))


#: Store calls the shared beater runs at once. Beats of different leases run
#: side by side, so one slow store answer delays no other lease (D447 re-review:
#: serial beats made the last of N leases N store-latencies late).
BEAT_WORKERS = 8


class _Lease:
    """One lease on the shared beater; ``lock`` is held while it is beaten."""

    def __init__(self, store, job_id, ttl, interval, fence, on_lost) -> None:  # type: ignore[no-untyped-def]
        import time

        self.store = store
        self.job_id = job_id
        self.ttl = ttl
        self.interval = interval
        self.fence = fence
        self.on_lost = on_lost
        self.due = 0.0  # beat at once (see _beat: never wait first)
        #: When the last beat that landed was sent (the lease was taken just
        #: before it was registered): past ``ttl`` from here it may be gone.
        self.last_ok = time.monotonic()
        self.in_flight = False
        self.ended = False  # lost or superseded: never beaten again
        #: ``stopped`` (the caller's stop ran) and ``reported`` (its loss was
        #: reported) change only under ``state_lock``: never ``lock``, which a
        #: hung store call can hold for as long as the call hangs.
        self.stopped = False
        self.reported = False
        self.state_lock = threading.Lock()
        self.lock = threading.Lock()


#: How long a stop waits for a beat in progress (a hung store call must not
#: hold the job's completion hostage).
STOP_WAIT_SECONDS = 2.0


class _SharedBeater:
    """Extends every registered lease when it falls due, on a small pool.

    Same algorithm as the per-lease thread: extend at once, then every
    ``interval``; a refused beat is either a newer fence of this process
    (stop quietly) or a lost lease (``on_lost``). A store error is not a beat:
    it is retried soon, and a lease with no beat landed for its whole TTL
    (store errors, or a store call that hangs) is treated as lost, since
    another worker may already have reclaimed it. ``stop`` waits (at most
    ``STOP_WAIT_SECONDS``) for a beat in progress, so normally no beat lands
    after the caller released the lease, and ``on_lost`` never starts once
    ``stop`` has returned.

    ``on_lost`` (a store write or two, possibly slow) runs on its own small
    pool, never on the beater thread: one slow ``on_lost`` used to hold every
    other lease's beat until they all expired (D447 round 3).
    """

    def __init__(self) -> None:
        self._leases: dict[int, _Lease] = {}
        self._cond = threading.Condition()
        self._thread: threading.Thread | None = None
        self._pool = None
        self._lost_pool = None

    def register(self, lease: _Lease) -> Callable[[], None]:
        import time
        from concurrent.futures import ThreadPoolExecutor

        with self._cond:
            if self._pool is None:
                self._pool = ThreadPoolExecutor(max_workers=BEAT_WORKERS, thread_name_prefix="df-lease-beat")
                self._lost_pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix="df-lease-lost")
            if self._thread is None or not self._thread.is_alive():
                thread = threading.Thread(target=self._run, name="df-lease-beater", daemon=True)
                thread.start()  # RuntimeError: no thread; the caller refuses the job
                self._thread = thread
            lease.due = time.monotonic()
            self._leases[id(lease)] = lease
            self._cond.notify_all()

        def _stop() -> None:
            with lease.state_lock:
                lease.stopped = True  # from here on_lost never starts
            with self._cond:
                self._leases.pop(id(lease), None)
            # Wait for a beat in progress, but not for a store call that hangs.
            if lease.lock.acquire(timeout=STOP_WAIT_SECONDS):
                lease.lock.release()

        return _stop

    def _run(self) -> None:
        import time

        while True:
            with self._cond:
                now = time.monotonic()
                due, expired = [], []
                for lease in list(self._leases.values()):
                    if now - lease.last_ok >= lease.ttl:
                        lease.ended = True
                        self._leases.pop(id(lease), None)
                        expired.append(lease)
                    elif not lease.in_flight and lease.due <= now:
                        lease.in_flight = True
                        due.append(lease)
                if not due and not expired:
                    nxt = min(
                        (min(lease.last_ok + lease.ttl, lease.due if not lease.in_flight else now + 30.0)
                         for lease in self._leases.values()),
                        default=now + 30.0,
                    )
                    self._cond.wait(max(0.05, nxt - now))
                    continue
            for lease in expired:
                _logger.warning("No lease heartbeat landed for job %s within its TTL", lease.job_id)
                self._report_lost(lease)
            for lease in due:
                try:
                    self._pool.submit(self._beat, lease)  # type: ignore[union-attr]
                except RuntimeError:  # no pool thread: try again soon, expiry still applies
                    with self._cond:
                        lease.in_flight = False
                        lease.due = time.monotonic() + _retry_seconds(lease.interval)

    def _beat(self, lease: _Lease) -> None:
        import time

        refused = False
        try:
            with lease.lock:
                if lease.stopped or lease.ended:
                    return
                began = time.monotonic()
                try:
                    ok = lease.store.heartbeat(lease.job_id, ttl_seconds=lease.ttl, fence=lease.fence)
                except Exception:  # noqa: BLE001 - not a beat: retried soon, expiry applies
                    _logger.warning("Lease heartbeat errored for job %s", lease.job_id, exc_info=True)
                    with self._cond:
                        lease.due = time.monotonic() + _retry_seconds(lease.interval)
                    return
                with self._cond:
                    if ok:
                        lease.last_ok = max(lease.last_ok, began)
                        lease.due = began + lease.interval
                        return
                    if lease.ended:
                        return  # already reported lost at its expiry
                    lease.ended = refused = True
                    self._leases.pop(id(lease), None)
        finally:
            with self._cond:
                lease.in_flight = False
                self._cond.notify_all()
        if refused:
            self._report_lost(lease)

    def _report_lost(self, lease: _Lease) -> None:
        """Run :meth:`_lost` off the beater thread (inline only with no thread at all)."""
        try:
            self._lost_pool.submit(self._lost, lease)  # type: ignore[union-attr]
        except RuntimeError:
            self._lost(lease)

    def _lost(self, lease: _Lease) -> None:
        from services.worker_leases import active_fence

        with lease.state_lock:
            if lease.stopped or lease.reported:
                return  # the caller already stopped (released) it, or it was reported
            lease.reported = True

        current = active_fence(lease.job_id)
        if lease.fence is not None and current is not None and current > lease.fence:
            emit_event(
                _logger, "job.lease.heartbeat", outcome="skipped",
                job_id=lease.job_id, reason_code="superseded_in_process",
            )
            return
        _logger.warning("Lease heartbeat failed for job %s", lease.job_id)
        emit_event(_logger, "job.lease.heartbeat", outcome="failed", job_id=lease.job_id)
        emit_event(_logger, "job.lease.lost", outcome="failed", job_id=lease.job_id)
        if lease.on_lost is not None:
            try:
                lease.on_lost()
            except Exception as exc:  # noqa: BLE001 - lease loss must still stop the beat
                emit_event(
                    _logger, "job.lease.lost", outcome="failed", job_id=lease.job_id, error=exc,
                )


_SHARED = _SharedBeater()
