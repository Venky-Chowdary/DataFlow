"""Distributed worker lease store for transfer jobs.

Prevents multiple API replicas from running the same job simultaneously.
Uses MongoDB when a shared backend is required; in-memory only for explicit
single-instance / test mode (DATAFLOW_JOB_STORE=memory).

Leases carry a monotonic fencing token. Stale owners that lose the lease must
not continue writing job progress.
"""

from __future__ import annotations

import logging
import os
from services.brand_env import getenv_brand
from services.ops_events import emit_event
import socket
import threading
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

_logger = logging.getLogger(__name__)

# job_id -> fence held by THIS process after a successful acquire
_active_fences: dict[str, int] = {}
_active_lock = threading.Lock()


def worker_id() -> str:
    host = os.environ.get("HOSTNAME") or socket.gethostname() or "local"
    pid = os.getpid()
    token = uuid.uuid4().hex[:8]
    return f"{host}:{pid}:{token}"


class LeaseStoreUnavailable(RuntimeError):
    """The lease store could not answer a heartbeat: not a refusal, retry soon."""


def requires_distributed_backend() -> bool:
    """True when memory lease fallback is forbidden (multi-replica / shared Mongo)."""
    store = getenv_brand("JOB_STORE", "").lower().strip()
    if store == "memory":
        return False
    if getenv_brand("MULTI_REPLICA", "").lower() in ("1", "true", "yes"):
        return True
    if store in ("mongodb", "mongo"):
        return True
    try:
        from services.platform_config import is_production, is_railway

        if is_railway() and is_production():
            return True
    except Exception as exc:
        logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)
    return False


def active_fence(job_id: str) -> int | None:
    with _active_lock:
        return _active_fences.get(job_id)


def clear_active_fence(job_id: str, fence: int | None = None) -> None:
    """Forget this process's fence for ``job_id``.

    With ``fence``, only when it is still the current one: a run that has
    been superseded by a newer run of the same job in this process must not
    wipe the newer run's fence on its way out (QA D213).
    """
    with _active_lock:
        if fence is None or _active_fences.get(job_id) == fence:
            _active_fences.pop(job_id, None)


class WorkerLeaseStore:
    """Acquire, extend, and release short-lived leases for job execution."""

    _memory: dict[str, dict[str, Any]] = {}
    _lock = threading.Lock()

    def __init__(self, worker_id_str: str = "") -> None:
        self.worker_id = worker_id_str or worker_id()

    @staticmethod
    def _now() -> datetime:
        return datetime.now(timezone.utc)

    def _mongo_collection(self):  # type: ignore[no-untyped-def]
        try:
            from services.mongodb_service import get_mongodb_service

            mongo = get_mongodb_service()
            if not mongo or type(mongo).__name__ == "MemoryMongoDBService":
                return None
            if getattr(mongo, "client", None):
                db = mongo.get_database()
                if db is not None:
                    return db["worker_leases"]
        except Exception as exc:
            logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)
        return None

    def _remember_fence(self, job_id: str, fence: int) -> None:
        with _active_lock:
            _active_fences[job_id] = fence

    @staticmethod
    def _job_fence_floor(job_id: str) -> int:
        """Highest fence the job document has accepted.

        ``release`` deletes the lease and a restart empties the memory store,
        so the lease alone would hand the next run fence 1 while the job
        still holds the dead run's fence. Every status write of the new run
        would then be refused and the job would freeze at the old progress.
        """
        try:
            from services.mongodb_service import get_mongodb_service

            job = get_mongodb_service().get_job(job_id) or {}
            return max(0, int(job.get("lease_fence") or 0))
        except Exception as exc:  # noqa: BLE001
            logging.getLogger(__name__).debug(
                "job fence floor unread for %s: %s", job_id, exc
            )
            return 0

    def acquire(self, job_id: str, ttl_seconds: int = 60) -> bool:
        """Try to acquire a lease for ``job_id`` for this worker.

        Returns True on success and records a fencing token for this process.
        When a distributed backend is required and Mongo is unavailable, returns
        False (fail closed) instead of falling back to process-local memory.
        """
        now = self._now()
        expires = now + timedelta(seconds=ttl_seconds)
        coll = self._mongo_collection()
        if coll is not None:
            try:
                existing = coll.find_one({"_id": job_id})
                next_fence = (
                    max(
                        int((existing or {}).get("fence") or 0),
                        self._job_fence_floor(job_id),
                    )
                    + 1
                )
                # CAS: only steal when expired / unowned / already ours. No upsert
                # against a live foreign lease (avoids DuplicateKey → false own).
                result = coll.find_one_and_update(
                    {
                        "_id": job_id,
                        "$or": [
                            {"worker_id": self.worker_id},
                            {"expires_at": {"$lt": now}},
                            {"worker_id": {"$exists": False}},
                            {"worker_id": None},
                        ],
                    },
                    {
                        "$set": {
                            "worker_id": self.worker_id,
                            "expires_at": expires,
                            "updated_at": now,
                            "fence": next_fence,
                        },
                        "$setOnInsert": {"_id": job_id},
                    },
                    upsert=True,
                    return_document=True,
                )
                if result is not None and result.get("worker_id") == self.worker_id:
                    fence = int(result.get("fence") or next_fence)
                    self._remember_fence(job_id, fence)
                    emit_event(
                        _logger, "job.lease.acquire", outcome="succeeded",
                        job_id=job_id, worker_id=self.worker_id,
                    )
                    return True
                emit_event(
                    _logger, "job.lease.acquire", outcome="skipped",
                    job_id=job_id, worker_id=self.worker_id,
                    reason_code="held_by_other",
                )
                return False
            except Exception as exc:
                # DuplicateKey on concurrent upsert = lost race, not ownership.
                name = type(exc).__name__
                if "DuplicateKey" in name or "duplicate key" in str(exc).lower():
                    _logger.info("Lease race for job %s (DuplicateKey); not acquired", job_id)
                    emit_event(
                        _logger, "job.lease.acquire", outcome="skipped",
                        job_id=job_id, worker_id=self.worker_id,
                        reason_code="race",
                    )
                    return False
                if requires_distributed_backend():
                    emit_event(
                        _logger, "job.lease.acquire", outcome="errored",
                        job_id=job_id, worker_id=self.worker_id,
                        reason_code="backend_error", error=exc,
                    )
                    return False
                _logger.warning("Mongo lease acquire failed; using single-instance memory fallback")

        if requires_distributed_backend():
            _logger.error(
                "Distributed coordination required but Mongo lease store unavailable; refuse job %s",
                job_id,
            )
            emit_event(
                _logger, "job.lease.acquire", outcome="errored",
                job_id=job_id, worker_id=self.worker_id,
                reason_code="backend_unavailable",
            )
            return False

        floor = self._job_fence_floor(job_id)
        with self._lock:
            existing = self._memory.get(job_id)
            if existing is None or existing.get("expires_at", now) < now:
                fence = max(int((existing or {}).get("fence") or 0), floor) + 1
                self._memory[job_id] = {
                    "worker_id": self.worker_id,
                    "expires_at": expires,
                    "fence": fence,
                }
                self._remember_fence(job_id, fence)
                emit_event(
                    _logger, "job.lease.acquire", outcome="succeeded",
                    job_id=job_id, worker_id=self.worker_id,
                )
                return True
            if existing.get("worker_id") == self.worker_id:
                # Same process, new run (a resume while the cancelled run is
                # still stopping): a fresh fence, as the Mongo path issues, so
                # the old run's release and heartbeat cannot act on this one.
                fence = max(int(existing.get("fence") or 0), floor) + 1
                existing["fence"] = fence
                existing["expires_at"] = expires
                self._remember_fence(job_id, fence)
                emit_event(
                    _logger, "job.lease.acquire", outcome="succeeded",
                    job_id=job_id, worker_id=self.worker_id,
                )
                return True
            emit_event(
                _logger, "job.lease.acquire", outcome="skipped",
                job_id=job_id, worker_id=self.worker_id,
                reason_code="held_by_other",
            )
            return False

    def release(self, job_id: str, fence: int | None = None) -> None:
        """Release the lease if this worker owns it.

        ``fence`` is the fence the releasing run acquired. Without it the
        process's current fence is used, which after a same-process takeover
        is the newer run's, and the old run would delete the lease the newer
        run holds (QA D213).
        """
        fence = fence if fence is not None else active_fence(job_id)
        coll = self._mongo_collection()
        if coll is not None:
            try:
                filt: dict[str, Any] = {"_id": job_id, "worker_id": self.worker_id}
                if fence is not None:
                    filt["fence"] = fence
                coll.delete_one(filt)
                clear_active_fence(job_id, fence)
                return
            except Exception:
                if requires_distributed_backend():
                    clear_active_fence(job_id, fence)
                    return

        with self._lock:
            existing = self._memory.get(job_id)
            if (
                existing
                and existing.get("worker_id") == self.worker_id
                and (fence is None or int(existing.get("fence") or 0) == fence)
            ):
                del self._memory[job_id]
        clear_active_fence(job_id, fence)

    def is_held(self, job_id: str) -> bool:
        """Return True if ``job_id`` is currently leased by any active worker."""
        now = self._now()
        coll = self._mongo_collection()
        if coll is not None:
            try:
                return coll.find_one({"_id": job_id, "expires_at": {"$gte": now}}) is not None
            except Exception:
                if requires_distributed_backend():
                    # Fail closed: assume held so we do not start a duplicate.
                    return True

        with self._lock:
            existing = self._memory.get(job_id)
            return existing is not None and existing.get("expires_at", now) >= now

    def heartbeat(
        self, job_id: str, ttl_seconds: int = 60, fence: int | None = None
    ) -> bool:
        """Extend the lease if this worker still owns it (same fence).

        ``False`` means only "refused": no lease of this worker and fence
        matched. A store that could not answer (AutoReconnect, a step-down, a
        socket timeout) raises :class:`LeaseStoreUnavailable` instead: that is
        not a lost lease, and the heartbeat retries it until the TTL has passed
        without a beat (D447 round 4: one transient error used to read as
        "lease taken" and cancel the job).
        """
        now = self._now()
        expires = now + timedelta(seconds=ttl_seconds)
        fence = fence if fence is not None else active_fence(job_id)
        coll = self._mongo_collection()
        if coll is not None:
            filt: dict[str, Any] = {"_id": job_id, "worker_id": self.worker_id}
            if fence is not None:
                filt["fence"] = fence
            try:
                result = coll.find_one_and_update(
                    filt,
                    {"$set": {"expires_at": expires, "updated_at": now}},
                    return_document=True,
                )
            except Exception as exc:  # noqa: BLE001 - re-raised below unless the lease is local
                if requires_distributed_backend() or not self._extend_memory(job_id, fence, now, expires):
                    raise LeaseStoreUnavailable(
                        f"lease store did not answer ({type(exc).__name__})"
                    ) from exc
                return True  # a lease this process took in memory while the store was down
            return result is not None

        return self._extend_memory(job_id, fence, now, expires)

    def _extend_memory(self, job_id: str, fence: int | None, now: Any, expires: Any) -> bool:
        with self._lock:
            existing = self._memory.get(job_id)
            if (
                existing
                and existing.get("worker_id") == self.worker_id
                and existing.get("expires_at", now) >= now
                and (fence is None or int(existing.get("fence") or 0) == fence)
            ):
                existing["expires_at"] = expires
                return True
            return False

    def get_fence(self, job_id: str) -> int | None:
        """Return the fence for a held lease (Mongo or memory), if any."""
        local = active_fence(job_id)
        if local is not None:
            return local
        coll = self._mongo_collection()
        if coll is not None:
            try:
                doc = coll.find_one({"_id": job_id, "worker_id": self.worker_id})
                if doc:
                    return int(doc.get("fence") or 0) or None
            except Exception as exc:
                logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)
        with self._lock:
            existing = self._memory.get(job_id)
            if existing and existing.get("worker_id") == self.worker_id:
                return int(existing.get("fence") or 0) or None
        return None


def get_worker_lease_store(worker_id: str = "") -> WorkerLeaseStore:
    return WorkerLeaseStore(worker_id)
