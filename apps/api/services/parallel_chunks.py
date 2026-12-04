"""Bounded, ordered parallel chunk processing for streaming transfers.

The ``ChunkDispatcher`` lets the caller feed chunks from the main thread and
receive results in ascending index order. This keeps per-chunk state (offsets,
cursors, keyset bookmarks) under the caller's control while reads, writes,
and CPU work overlap.

``OrderedChunkRunner`` is a convenience subclass that consumes a complete
``(idx, item)`` iterable on a background reader thread. Use it when the source
iterator is stateless and cheap; for stateful streams, use ``ChunkDispatcher``
directly and drive the input from the main thread.

This is intentionally generic: it does not know about transfer semantics; the
caller supplies a ``process(idx, item)`` function.
"""

from __future__ import annotations

import concurrent.futures
import contextvars
import queue
import threading
from collections.abc import Callable, Iterable, Iterator
from typing import TypeVar

from services.brand_env import getenv_brand

T = TypeVar("T")
R = TypeVar("R")

# Phase F6 — library default follows stream (env unset → 4, not 1).
DEFAULT_WORKERS = int(getenv_brand("PARALLEL_WORKERS", "4") or "4")
DEFAULT_PREFETCH = int(getenv_brand("PARALLEL_QUEUE", str(max(DEFAULT_WORKERS * 2, 4))))


# Marker for a chunk that did not write. Not an exception instance so a
# successful result that happens to be an exception object cannot be confused
# with it — process() returns the caller's value, which is not this sentinel.
_CHUNK_GAP = object()


class ChunkAborted(Exception):
    """A queued chunk was dropped before it began because the run was aborted.

    Distinct from a chunk *failure*: nothing was written, so the caller can stop
    cleanly at the last committed offset rather than treating it as an error to
    retry.
    """


class ChunkDispatcher:
    """Dispatch chunks to a thread pool and receive results in index order.

    The caller feeds chunks via :meth:`submit` and drives the source iterator
    itself, which keeps any per-chunk mutable state (offsets, cursors, keyset
    bookmarks) under the caller's control. Completed chunks are buffered and
    returned in ascending index order so checkpoints and accumulators can be
    updated sequentially while reads/writes overlap.

    A bounded ``max_inflight`` cap is enforced in :meth:`submit` so a fast source
    reader cannot outrun slow destination writers and exhaust memory.
    """

    def __init__(
        self,
        max_workers: int | None = None,
        max_inflight: int | None = None,
    ) -> None:
        self.max_workers = max_workers if max_workers is not None else DEFAULT_WORKERS
        self.max_inflight = max_inflight if max_inflight is not None else max(self.max_workers * 2, 4)
        self._executor: concurrent.futures.ThreadPoolExecutor | None = None
        self._pending: dict[concurrent.futures.Future, int] = {}
        self._buffer: dict[int, R] = {}
        self._next_yield: int | None = None
        self._closed = False
        self._aborted = threading.Event()

    def __enter__(self) -> "ChunkDispatcher":
        self._executor = concurrent.futures.ThreadPoolExecutor(max_workers=self.max_workers)
        self._closed = False
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def abort(self) -> None:
        """Stop queued chunks from being written.

        ``Future.cancel()`` alone is not enough: it is a no-op once a future has
        started, and ``shutdown(wait=True)`` then blocks until every started
        chunk finishes. With up to ``max_inflight`` chunks in flight, a
        cancellation therefore still committed a batch of chunks *past* the
        persisted checkpoint, and a later resume rewrote that region — duplicate
        rows in insert mode.

        Setting this flag makes every not-yet-started chunk raise
        :class:`ChunkAborted` instead of writing. A chunk already mid-write
        cannot be stopped from here and is allowed to finish so it commits
        atomically rather than half-applied.
        """
        self._aborted.set()

    @property
    def aborted(self) -> bool:
        return self._aborted.is_set()

    def _guarded(self, process: Callable[[int, T], R]) -> Callable[[int, T], R]:
        """Wrap ``process`` so an aborted run refuses to write queued chunks."""

        def _run(idx: int, item: T) -> R:
            if self._aborted.is_set():
                raise ChunkAborted(f"chunk {idx} dropped before write (run aborted)")
            return process(idx, item)

        return _run

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._executor:
            for future in self._pending:
                future.cancel()
            self._executor.shutdown(wait=True, cancel_futures=True)
            self._executor = None

    def _wait_for_room(self) -> None:
        """Block until at least one in-flight chunk has completed."""
        if self._executor is None:
            raise RuntimeError("Use ChunkDispatcher as a context manager (with ...)")
        while len(self._pending) >= self.max_inflight:
            done, _ = concurrent.futures.wait(
                self._pending.keys(),
                return_when=concurrent.futures.FIRST_COMPLETED,
            )
            for future in done:
                idx = self._pending.pop(future)
                self._buffer[idx] = future.result()

    def submit(self, idx: int, item: T, process: Callable[[int, T], R]) -> None:
        """Submit a chunk to the worker pool, blocking if the in-flight cap is reached."""
        if self._executor is None:
            raise RuntimeError("Use ChunkDispatcher as a context manager (with ...)")
        self._wait_for_room()
        # A worker starts with none of the caller's contextvars, and the run's
        # locale contracts live there: without this copy a chunk reads 10.129
        # under Auto and refuses a row the first chunk wrote.
        ctx = contextvars.copy_context()
        future = self._executor.submit(
            lambda i, it: ctx.run(self._guarded(process), i, it), idx, item
        )
        self._pending[future] = idx
        if self._next_yield is None:
            self._next_yield = idx

    def _drain_completed(self) -> None:
        if not self._pending:
            return
        done, _ = concurrent.futures.wait(
            self._pending.keys(),
            timeout=0.05,
            return_when=concurrent.futures.FIRST_COMPLETED,
        )
        for future in done:
            idx = self._pending.pop(future)
            self._buffer[idx] = future.result()

    def ready(self) -> Iterator[tuple[int, R]]:
        """Yield all consecutive, in-order results that are ready right now."""
        self._drain_completed()
        while self._next_yield is not None and self._next_yield in self._buffer:
            yield self._next_yield, self._buffer.pop(self._next_yield)
            self._next_yield += 1

    def results(self) -> Iterator[tuple[int, R]]:
        """Yield the remaining results in order, blocking until all are done."""
        if self._executor is None:
            raise RuntimeError("Use ChunkDispatcher as a context manager (with ...)")
        while self._pending or self._buffer:
            done, _ = concurrent.futures.wait(
                self._pending.keys(),
                timeout=0.1,
                return_when=concurrent.futures.FIRST_COMPLETED,
            )
            for future in done:
                idx = self._pending.pop(future)
                self._buffer[idx] = future.result()
            while self._next_yield is not None and self._next_yield in self._buffer:
                yield self._next_yield, self._buffer.pop(self._next_yield)
                self._next_yield += 1
            # Safety: if there is no more work in flight and the next expected
            # index is not present, the stream has become inconsistent; stop
            # rather than spinning forever.
            if not self._pending and self._buffer:
                if self._next_yield is None or min(self._buffer.keys()) != self._next_yield:
                    raise RuntimeError(
                        f"Parallel chunk ordering broken: expecting {self._next_yield}, "
                        f"buffer has {sorted(self._buffer.keys())[:5]}"
                    )

    def drain_committed_prefix(self) -> list[tuple[int, R]]:
        """In-order results that already wrote, stopping at the first gap.

        A source outage aborts chunks that have not started. Chunks that
        already committed stay ahead of the checkpoint unless the caller
        applies this prefix before giving up (DEF-C-017: the job showed
        40,000 rows while the destination held 160,000). A later success
        is not returned across a missing index — applying it would skip
        the hole. :meth:`results` still raises :class:`ChunkAborted`.
        """
        while self._pending:
            done, _ = concurrent.futures.wait(
                set(self._pending),
                timeout=30,
                return_when=concurrent.futures.FIRST_COMPLETED,
            )
            if not done:
                break
            for future in done:
                idx = self._pending.pop(future)
                try:
                    self._buffer[idx] = future.result()
                except ChunkAborted:
                    self._buffer[idx] = _CHUNK_GAP
                except BaseException as exc:  # noqa: BLE001 - gap marker, caller re-raises
                    self._buffer[idx] = exc
        committed: list[tuple[int, R]] = []
        while self._next_yield is not None and self._next_yield in self._buffer:
            item = self._buffer.pop(self._next_yield)
            if item is _CHUNK_GAP or isinstance(item, BaseException):
                break
            committed.append((self._next_yield, item))
            self._next_yield += 1
        return committed


class OrderedChunkRunner(ChunkDispatcher):
    """Run a per-chunk function in parallel while returning results in order.

    This subclass consumes a complete ``(idx, item)`` iterable on a background
    reader thread. Use it when the source iterator is stateless and cheap; for
    stateful streams, use :class:`ChunkDispatcher` directly and drive the input
    from the main thread.

    - ``max_workers`` controls how many chunks are processed concurrently.
    - ``max_prefetch`` controls how many input items the reader thread buffers
      ahead of the workers, bounding memory usage.
    - If ``process`` raises, iteration stops and the exception is re-raised from
      the consumer thread. Queued chunks are aborted, chunks already writing
      finish, and the in-order prefix that committed before the first gap is
      yielded first. The reader thread is stopped and joined (it used to stay
      parked on the full prefetch queue, holding its source open, while the
      consumer spun forever on the gap the failed chunk left; D447 review).
    """

    def __init__(
        self,
        max_workers: int | None = None,
        max_prefetch: int | None = None,
    ) -> None:
        super().__init__(max_workers=max_workers)
        self.max_prefetch = max_prefetch if max_prefetch is not None else DEFAULT_PREFETCH
        self._prefetch: queue.Queue[tuple[int, T] | None] = queue.Queue(maxsize=self.max_prefetch)

    def run(
        self,
        iterable: Iterable[tuple[int, T]],
        process: Callable[[int, T], R],
    ) -> Iterator[tuple[int, R]]:
        """Yield ``(idx, result)`` in index order while processing chunks in parallel.

        Keeps up to ``max_workers`` chunks in flight. After the pool is full we
        block on the next completed chunk, yield consecutive results, and then
        refill. This avoids per-submission polling delays that would otherwise
        dominate small, fast batches.
        """
        if self._executor is None:
            raise RuntimeError("Use OrderedChunkRunner as a context manager (with ...)")

        # A reader that dies mid-stream must not look like a stream that ended.
        # Without this the exception stays on the reader thread, the sentinel is
        # posted, and the caller sees a short but *successful* run — a corrupt row
        # halfway through a file, or a shaping recipe refusing one, would silently
        # truncate the load and still report the rows it managed to write.
        reader_error: list[BaseException] = []
        stop_reader = threading.Event()

        def _offer(msg: tuple[int, T] | None) -> bool:
            """Put ``msg`` unless the run stopped first (never parks forever)."""
            while not stop_reader.is_set():
                try:
                    self._prefetch.put(msg, timeout=0.1)
                    return True
                except queue.Full:
                    continue
            return False

        def _reader() -> None:
            iterator = iter(iterable)
            try:
                for idx, item in iterator:
                    if not _offer((idx, item)):
                        break
            except BaseException as exc:  # noqa: BLE001 - re-raised on the consumer
                reader_error.append(exc)
            finally:
                if stop_reader.is_set():
                    # The run ended early: release the source (file, cursor) now.
                    close = getattr(iterator, "close", None)
                    if callable(close):
                        try:
                            close()
                        except Exception:  # noqa: BLE001 - the run's own error wins
                            pass
                # Sentinel tells the dispatcher the input stream is done.
                _offer(None)

        # The iterable itself does work (shaping, parsing) that reads the same
        # per-run contracts, so the reader inherits the caller's context too.
        reader_ctx = contextvars.copy_context()
        reader_thread = threading.Thread(
            target=lambda: reader_ctx.run(_reader), daemon=True
        )
        reader_thread.start()

        try:
            input_exhausted = False
            while True:
                # Refill the worker pool from the bounded prefetch queue.
                while len(self._pending) < self.max_workers and not input_exhausted:
                    try:
                        msg = self._prefetch.get(timeout=0.05)
                    except queue.Empty:
                        break
                    if msg is None:
                        input_exhausted = True
                        break
                    idx, item = msg
                    self.submit(idx, item, process)

                if not self._pending:
                    if input_exhausted:
                        # No work in flight and the reader has sent the sentinel.
                        break
                    # The reader is still producing items but none are buffered.
                    # Block on the prefetch queue instead of spinning with a short
                    # timeout; this prevents dropping remaining batches on slow CI.
                    msg = self._prefetch.get()
                    if msg is None:
                        input_exhausted = True
                        break
                    idx, item = msg
                    self.submit(idx, item, process)
                    continue

                # Block until at least one worker finishes, then yield all
                # consecutive in-order results that are ready.
                done, _ = concurrent.futures.wait(
                    self._pending.keys(),
                    timeout=0.2,
                    return_when=concurrent.futures.FIRST_COMPLETED,
                )
                for future in done:
                    idx = self._pending.pop(future)
                    self._buffer[idx] = future.result()
                while self._next_yield is not None and self._next_yield in self._buffer:
                    yield self._next_yield, self._buffer.pop(self._next_yield)
                    self._next_yield += 1

                # Safety: if the input is exhausted and no work is in flight,
                # but we are still missing the next index, something is wrong.
                if input_exhausted and not self._pending and self._buffer:
                    raise RuntimeError(
                        f"Parallel chunk ordering broken: expecting {self._next_yield}, "
                        f"buffer has {sorted(self._buffer.keys())[:5]}"
                    )
            # Every chunk the reader managed to hand over has now been yielded, so
            # the caller's accounting is intact; the read itself still failed, and
            # it is raised here rather than reported as a completed stream.
            if reader_error:
                raise reader_error[0]
        except GeneratorExit:
            # The consumer stopped iterating: nothing more is written or yielded.
            self.abort()
            raise
        except BaseException:
            # Queued chunks do not write; chunks already writing finish, and the
            # in-order prefix they committed (up to the first gap) is yielded so
            # the caller's accounting matches the destination. Then re-raise.
            self.abort()
            for ready_idx, result in self.drain_committed_prefix():
                yield ready_idx, result
            raise
        finally:
            stop_reader.set()
            if self._executor:
                for future in self._pending:
                    future.cancel()
                self._executor.shutdown(wait=True, cancel_futures=True)
                self._executor = None
            # Unpark a reader blocked on the full queue, then wait for it.
            while True:
                try:
                    self._prefetch.get_nowait()
                except queue.Empty:
                    break
            reader_thread.join(timeout=5)


def shares_one_destination_connection(max_workers: int) -> bool:
    """True when later batches must stay on the thread that opened the connection.

    SQLite, Snowflake, Iceberg, and a public TCP proxy each force one writer.
    ``ChunkDispatcher`` still runs that writer on a pool thread. psycopg2 is
    not safe there: the next COPY waits forever, and the destination stops
    growing after the pages that already committed.
    """
    try:
        workers = int(max_workers)
    except (TypeError, ValueError):
        return True
    return workers <= 1


def drive_ordered_batches(
    *,
    max_workers: int,
    initial: T,
    fetch_next: Callable[[T], T | None],
    prepare: Callable[[int, T], T],
    process: Callable[[int, T], R],
    apply_result: Callable[[int, R], None],
    start_idx: int,
) -> None:
    """Write the pages after the synchronous DDL page.

    ``max_workers <= 1`` runs ``process`` on the caller. A shared psycopg2 or
    Snowflake connection created on that thread must not be handed to the pool.
    More than one worker keeps the overlapping read/write path.
    """
    if shares_one_destination_connection(max_workers):
        idx = start_idx
        batch = fetch_next(initial)
        while batch:
            prepared = prepare(idx, batch)
            apply_result(idx, process(idx, prepared))
            batch = fetch_next(batch)
            idx += 1
        return

    idx = start_idx
    with ChunkDispatcher(max_workers=max_workers) as dispatcher:
        try:
            batch = fetch_next(initial)
            while batch:
                prepared = prepare(idx, batch)
                dispatcher.submit(idx, prepared, process)
                for ready_idx, result in dispatcher.ready():
                    apply_result(ready_idx, result)
                batch = fetch_next(batch)
                idx += 1
            for ready_idx, result in dispatcher.results():
                apply_result(ready_idx, result)
        except BaseException:
            # A chunk already writing is allowed to finish. Apply that prefix
            # before the error propagates so the checkpoint matches rows the
            # destination already holds. Queued chunks still do not write.
            dispatcher.abort()
            for ready_idx, result in dispatcher.drain_committed_prefix():
                apply_result(ready_idx, result)
            raise
