"""A bounded executor of its own for calls that reach a customer's system (D181).

Connector actions used to run on whatever thread asked: ``asyncio.to_thread`` on
the default pool shared with every other route. A source that accepted the
connection and never answered held its worker for good, and enough of them
queued every later connector call behind them while ``/health`` (which never
touches that pool) kept answering.

Every pilot/MCP tool that dials out now runs here instead:

* a fixed number of workers, so connector I/O cannot take threads from anything
  else;
* a per-workspace cap on calls in flight, so one tenant cannot take them all;
* a deadline per call: the caller gets a typed error at the deadline and the
  worker that is still stuck is *counted* (``abandoned``) until it really ends;
* counters that ``/health`` and ``/health/ready`` publish.

An abandoned call gives its workspace slot back at the deadline, and the pool
gets a replacement worker for it (up to ``max_workers`` extra), so a stuck
source cannot lock its workspace, or everyone, out of connector calls (QA
D181: "limit 6 in flight" refused every call while abandoned calls sat in the
slots). Abandoned workers themselves end on their own: every statement sent
during a tool call carries the call's remaining budget as its server-side
timeout (``tool_deadline.statement_timeout_seconds``). The exception (D321
r4): once abandoned calls hold half the replacement workers, the stuck
calls of an organization (else the account, else the workspace: the MCP
tools pass the same key as the lane, r5) count against a share that
shrinks to half of what other calls leave free (never below a floor), so
one organization retrying a dead host from any number of workspaces can no
longer fill the pool and lock every other one out.

``abandoned`` / ``abandoned_total`` are the abandoned *calls* (a tool call
that answered at its deadline) whose worker is still running (they return to 0
when those workers end); ``abandoned_lifetime`` counts every abandoned call
since start. An optional probe that outlived its own step budget is not a
failed call (the tool answered with a labelled partial result): it is counted
apart, as ``abandoned_probes`` (still running) and
``abandoned_probes_lifetime``. Both kinds hold a worker while they run, so
both count toward replacement workers, saturation and readiness
(``stuck_workers``).

A server-side statement timeout cannot end a worker that is blocked on a
connected socket that never answers (a tunnel that accepts and goes silent,
a half-open TCP session): those workers lived for hours, the replacement cap
filled up, and from then on every call queued forever and reported "did not
answer within 45s" against a healthy source (QA D281: ``in_flight`` 24 over
``max_workers`` 16, ``abandoned`` 21, every row read hung, ``/health`` fine).
Three things changed:

* an abandoned call is *interrupted*: the caller passes ``interrupt`` (the
  tool deadline shuts the sockets the worker opened for this call), so the
  blocked driver raises and the worker ends within seconds;
* a parallel probe (``spawn``) that outlives its budget is abandoned the same
  way (``abandon``) instead of silently holding a worker with no replacement;
* a call that cannot start because stuck workers fill the pool fails at once,
  and one that queued without a worker until its deadline says so, naming the
  stuck calls, instead of blaming the source it never reached.

An ``async`` route awaits a call with :meth:`ConnectorExecutor.run_async`:
no thread waits for the worker, and a call that finds no free worker is
refused at once instead of queuing (D321). ``services.connector_lane`` runs a
second instance of this class for whole route bodies (Validate, introspect,
saved-connector tests), so a route body never waits on a worker of its own
pool.

Settings (``DATAWRAP_*`` is read before ``DATAFLOW_*``):

``DATAFLOW_CONNECTOR_POOL_WORKERS``          workers (default 16)
``DATAFLOW_CONNECTOR_WORKSPACE_MAX``         calls in flight per workspace (default 6)
``DATAFLOW_CONNECTOR_READY_MAX_AGE_SECONDS`` ``/health`` says "degraded" when the
                                             oldest call has run longer than this
                                             (default 300); informational only
                                             (D321 round 2), never a readiness 503
"""

from __future__ import annotations

import concurrent.futures
import contextvars
import logging
import threading
import time
from collections.abc import Callable
from typing import Any

from services.brand_env import getenv_brand

logger = logging.getLogger(__name__)

DEFAULT_WORKERS = 16
DEFAULT_WORKSPACE_MAX = 6
DEFAULT_READY_MAX_AGE_SECONDS = 300.0
#: How long an answer at the deadline waits for its call's interrupt to run.
INTERRUPT_ANSWER_SECONDS = 1.0
#: Threads that interrupt abandoned calls' connections, for every pool
#: together, and how many interrupts may wait for one (D321 r5).
INTERRUPT_WORKERS = 4
INTERRUPT_QUEUE_MAX = 64
_interrupt_lock = threading.Lock()
_interrupt_executor: concurrent.futures.ThreadPoolExecutor | None = None
_interrupts_pending = 0
_interrupts_skipped = 0


def _interrupt_pool() -> concurrent.futures.ThreadPoolExecutor:
    global _interrupt_executor
    with _interrupt_lock:
        if _interrupt_executor is None:
            _interrupt_executor = concurrent.futures.ThreadPoolExecutor(
                max_workers=INTERRUPT_WORKERS, thread_name_prefix="connector-interrupt"
            )
        return _interrupt_executor


def interrupt_numbers() -> dict[str, int]:
    """Interrupts waiting for (or running on) the interrupt pool, and skipped ones."""
    with _interrupt_lock:
        return {"pending": _interrupts_pending, "skipped": _interrupts_skipped}
_NO_WORKSPACE = "(none)"


def _calls(n: int, noun: str = "connector call") -> str:
    """``1 connector call``, ``2 connector calls``."""
    return f"{n} {noun}{'' if n == 1 else 's'}"


def _past_deadline(n: int) -> str:
    if n == 1:
        return "1 connector call past its deadline that is still waiting on its system"
    return f"{n} connector calls past their deadline that are still waiting on their systems"


class ConnectorCallTimeout(TimeoutError):
    """A connector call did not finish inside its deadline.

    Its text is Datawrap's own (``describe_timeout``: the target and the
    deadline), so the error taxonomy keeps it whole instead of the generic
    "Connection timed out".
    """

    error_code = "timeout.connect_deadline"


class ConnectorCapacityExceeded(RuntimeError):
    """A workspace already has its share of connector calls in flight."""


class ConnectorShareExceeded(ConnectorCapacityExceeded):
    """A workspace or tenant already has its share of the pool (D321 round 2).

    ``scope`` is ``"workspace"`` or ``"tenant"``; ``held`` is how many lane
    calls the workspace or tenant holds, ``past_deadline`` how many of them
    are past their deadline and still running; ``stuck`` is True when those
    are why the call was refused.
    """

    def __init__(
        self,
        message: str,
        *,
        scope: str,
        stuck: bool = False,
        held: int = 0,
        past_deadline: int = 0,
    ) -> None:
        super().__init__(message)
        self.scope = scope
        self.stuck = stuck
        self.held = held
        self.past_deadline = past_deadline


class ConnectorPoolSaturated(ConnectorCapacityExceeded):
    """Every worker the pool may run is held by a call that is still stuck.

    The call that raised it never reached a customer system, so the message
    names the pool and the stuck calls, not a source.
    """


def _int_setting(name: str, default: int) -> int:
    try:
        value = int(float(str(getenv_brand(name, "") or "").strip() or default))
    except ValueError:
        return default
    return value if value > 0 else default


def _float_setting(name: str, default: float) -> float:
    try:
        value = float(str(getenv_brand(name, "") or "").strip() or default)
    except ValueError:
        return default
    return value if value > 0 else default


class _Call:
    __slots__ = (
        "workspace",
        "tenant",
        "tool",
        "submitted",
        "started",
        "abandoned",
        "child",
        "label",
        "interrupt",
    )

    def __init__(
        self,
        workspace: str,
        tool: str,
        *,
        child: bool = False,
        label: Callable[[], str] | None = None,
        interrupt: Callable[[], None] | None = None,
        tenant: str = "",
    ) -> None:
        self.workspace = workspace
        #: The organization (or account) the workspace belongs to: a second
        #: share key, so one tenant across many workspaces cannot take the
        #: whole pool (D321 round 2). "" = not tracked.
        self.tenant = tenant
        self.tool = tool
        self.submitted = time.monotonic()
        self.started: float | None = None
        self.abandoned = False
        #: A probe run in parallel for an admitted call: not charged to the
        #: workspace cap a second time.
        self.child = child
        #: Short operator-facing text for what the call is waiting on
        #: ("sample_connector_object: reading rows (source 10.0.0.5:3306)").
        self.label = label
        #: Ends the worker's blocking I/O once the call is abandoned.
        self.interrupt = interrupt

    def describe(self, now: float) -> str:
        text = ""
        if self.label is not None:
            try:
                text = str(self.label() or "")
            except Exception:  # noqa: BLE001 - a label must never fail the pool
                text = ""
        text = text or self.tool
        age = now - (self.started if self.started is not None else self.submitted)
        return f"{text} ({age:.0f}s)"


class ConnectorExecutor:
    def __init__(
        self,
        *,
        name: str = "connector-io",
        label: str = "connector pool",
        max_workers: int | None = None,
        workspace_max: int | None = None,
        tenant_max: int = 0,
        workspace_stuck_max: int = 0,
        tenant_stuck_max: int = 0,
    ) -> None:
        #: Thread name prefix and the pool's name in its own messages.
        self.name = name
        #: How messages and readiness name this pool.
        self.label = label
        # Each caller reads its own settings by name (the configuration
        # reference lists them); the MCP pool's are the defaults here.
        self.max_workers = max_workers or _int_setting("DATAFLOW_CONNECTOR_POOL_WORKERS", DEFAULT_WORKERS)
        self.workspace_max = workspace_max or _int_setting(
            "DATAFLOW_CONNECTOR_WORKSPACE_MAX", DEFAULT_WORKSPACE_MAX
        )
        # Shares beyond the live per-workspace one (D321 rounds 2 and 3); 0 =
        # no such share. With stuck shares configured (the connector lane) a
        # call past its deadline that still runs keeps counting against its
        # workspace's and tenant's share until it ends, so a tenant holds at
        # most ``tenant_max`` threads, live or stuck. ``tenant_max`` stays
        # below ``max_workers``: the pool adds one replacement worker per
        # stuck call, up to ``max_workers``, so one tenant can never use up
        # the replacements. The stuck shares are admission thresholds within
        # those: a workspace or tenant holding that many calls past their
        # deadline starts no new call until they end.
        self.tenant_max = max(0, int(tenant_max))
        if self.tenant_max:
            self.tenant_max = min(self.tenant_max, max(1, self.max_workers - 1))
        self.workspace_stuck_max = max(0, int(workspace_stuck_max))
        if self.workspace_stuck_max:
            self.workspace_stuck_max = min(self.workspace_stuck_max, self.workspace_max)
        tenant_stuck = max(0, int(tenant_stuck_max))
        if tenant_stuck and self.tenant_max:
            tenant_stuck = min(tenant_stuck, self.tenant_max)
        self.tenant_stuck_max = tenant_stuck
        #: What a tenant (or a workspace without one) may always hold while
        #: calls past their deadline hold at least half the replacement
        #: workers, when every share shrinks to half of what the other calls
        #: leave free (r4).
        self.pressure_floor = max(2, self.max_workers // 5)
        self._was_ok = True
        self._pool = concurrent.futures.ThreadPoolExecutor(
            max_workers=self.max_workers, thread_name_prefix=name
        )
        self._lock = threading.Lock()
        self._calls: set[_Call] = set()
        #: Parallel probes by their future, so the caller can abandon one.
        self._spawned: dict[concurrent.futures.Future, _Call] = {}
        self._rejected_total = 0
        self._abandoned_total = 0
        self._abandoned_probes_total = 0

    def run(
        self,
        tool: str,
        fn: Callable[[], Any],
        *,
        workspace: str,
        seconds: float,
        describe_timeout: Callable[[], str],
        label: Callable[[], str] | None = None,
        interrupt: Callable[[], None] | None = None,
        tenant: str = "",
    ) -> Any:
        """Run ``fn`` on the pool; return its value or raise at the deadline.

        ``label`` names what the call waits on (for the pool's own messages);
        ``interrupt`` is called once if the call is abandoned, to end the
        worker's blocking I/O.
        """
        call = self._admit(tool, workspace, label, interrupt, need_free_worker=False, tenant=tenant)
        future = self._submit(call, tool, self._work(call, contextvars.copy_context(), fn))
        try:
            return future.result(timeout=seconds)
        except concurrent.futures.TimeoutError:
            self._give_up(call, future, tool, seconds)
            raise self._timed_out(call, tool, seconds, describe_timeout) from None

    async def run_async(
        self,
        tool: str,
        fn: Callable[[], Any],
        *,
        workspace: str,
        seconds: float,
        describe_timeout: Callable[[], str],
        label: Callable[[], str] | None = None,
        interrupt: Callable[[], None] | None = None,
        tenant: str = "",
        settle: Callable[[bool], float] | None = None,
    ) -> Any:
        """:meth:`run` for a coroutine: no thread waits for the worker (D321).

        ``settle(final)`` is asked at the deadline (``final`` False): a
        positive answer is how much longer to wait for a worker that is
        writing its outcome (the caller's answer and the stored state must
        agree, D321 round 3); 0 abandons the call now. When that grace runs
        out it is asked again with ``final`` True, and decides atomically
        with the worker: a write still running is abandoned (the worker
        withdraws it), one that just ended gets a moment for its result.

        A call that finds no free worker is refused at once
        (:class:`ConnectorPoolSaturated`) instead of queuing behind calls that
        wait on customer systems. At the deadline, or when the awaiting
        request is cancelled, the call is abandoned exactly as in :meth:`run`:
        its workspace share comes back, its connections are interrupted, and
        its worker is counted (with a replacement) until it really ends.
        """
        import asyncio

        call = self._admit(tool, workspace, label, interrupt, need_free_worker=True, tenant=tenant)
        future = self._submit(call, tool, self._work(call, contextvars.copy_context(), fn))
        waiter = asyncio.wrap_future(future)
        # An abandoned call's late outcome is nobody's: never "never retrieved".
        waiter.add_done_callback(lambda f: f.cancelled() or f.exception())
        try:
            try:
                return await asyncio.wait_for(asyncio.shield(waiter), timeout=seconds)
            except asyncio.TimeoutError:
                pass
            grace = settle(False) if settle is not None else 0.0
            if grace > 0:
                try:
                    return await asyncio.wait_for(asyncio.shield(waiter), timeout=grace)
                except asyncio.TimeoutError:
                    pass
                # Atomic with the worker's end of commit: either the write
                # ended first (its result is on the way) or it is abandoned.
                grace = settle(True)
                if grace > 0:
                    try:
                        return await asyncio.wait_for(asyncio.shield(waiter), timeout=grace)
                    except asyncio.TimeoutError:
                        pass
                logger.warning(
                    "connector call %s was still writing its outcome past its deadline and grace",
                    tool,
                )
        except asyncio.CancelledError:
            # The caller went away (client disconnect), also during the
            # commit grace: nobody waits for it.
            if self._give_up(call, future, tool, seconds, quiet=True, interrupt=False):
                self._interrupt_soon(call)
            raise
        if self._give_up(call, future, tool, seconds, interrupt=False):
            # A driver's cancel() can block for seconds: never on the loop.
            done = asyncio.wrap_future(self._interrupt_soon(call))
            try:
                await asyncio.wait_for(asyncio.shield(done), timeout=INTERRUPT_ANSWER_SECONDS)
            except asyncio.TimeoutError:
                logger.warning(
                    "connector call %s: interrupting its connections took over %.0fs",
                    tool, INTERRUPT_ANSWER_SECONDS,
                )
        raise self._timed_out(call, tool, seconds, describe_timeout) from None

    def _admit(
        self,
        tool: str,
        workspace: str,
        label: Callable[[], str] | None,
        interrupt: Callable[[], None] | None,
        *,
        need_free_worker: bool,
        tenant: str = "",
    ) -> _Call:
        key = workspace or _NO_WORKSPACE
        call = _Call(key, tool, label=label, interrupt=interrupt, tenant=tenant)
        from services.platform_capacity import ensure_thread_capacity

        ensure_thread_capacity(tool)
        with self._lock:
            stuck = self._stuck_message_locked(tool)
            if stuck:
                self._rejected_total += 1
                raise ConnectorPoolSaturated(stuck)
            refusal = self._share_refusal_locked(tool, key, tenant)
            if refusal is not None:
                self._rejected_total += 1
                raise refusal
            cap = self._pool._max_workers
            if need_free_worker and len(self._calls) >= cap:
                self._rejected_total += 1
                raise ConnectorPoolSaturated(
                    f"{tool} was not started: all {cap} {self.label} workers are busy "
                    f"with calls that wait on their systems. Nothing reached the source. "
                    "Try again in a few seconds."
                )
            self._calls.add(call)
        return call

    def _share_refusal_locked(
        self, tool: str, key: str, tenant: str
    ) -> ConnectorShareExceeded | None:
        """The share this call would exceed, or None.

        Without stuck shares (the MCP connector pool, D181) an abandoned call
        gives its workspace slot back at the deadline; its worker is still
        counted by the pool. With stuck shares (the connector lane, D321
        rounds 2 and 3) a call past its deadline keeps counting against its
        workspace's and tenant's share until it ends, so:

        * a workspace holds at most ``workspace_max`` threads and a tenant at
          most ``tenant_max`` (< ``max_workers``), live or stuck;
        * a workspace or tenant holding its stuck share starts nothing new;
        * when the stuck calls plus the live calls of tenants that hold stuck
          calls reach ``max_workers`` (every replacement worker is spoken
          for), those tenants are refused first, except below the floor.

        Both pools (D321 r4): once calls past their deadline hold half the
        replacement workers (``max_workers / 2`` stuck), every tenant, or the
        workspace when the call has no tenant, clean ones included, may hold
        at most half the workers the other calls leave free (``2 x
        max_workers`` minus everyone else's calls), stuck calls included, and
        never less than ``pressure_floor``.
        Each new burst so takes at most half of what is left, a healthy
        tenant keeps a share, and a tenant with a stuck call or two is never
        refused for the stuck calls of others. The floor holds while free
        workers remain: enough tenants with dead systems, each holding its
        floor, still fill the pool, and then every call is refused.
        """
        own = [c for c in self._calls if not c.child]
        counts_stuck = bool(self.workspace_stuck_max or self.tenant_stuck_max)

        def is_stuck(c: _Call) -> bool:
            return c.abandoned and c.started is not None

        live_ws = sum(1 for c in own if c.workspace == key and not c.abandoned)
        stuck_ws = sum(1 for c in own if c.workspace == key and is_stuck(c))
        live_t = sum(1 for c in own if tenant and c.tenant == tenant and not c.abandoned)
        stuck_t = sum(1 for c in own if tenant and c.tenant == tenant and is_stuck(c))
        held_ws = live_ws + (stuck_ws if counts_stuck else 0)
        held_t = live_t + (stuck_t if counts_stuck else 0)
        # The share that shrinks under pressure is the tenant's, else the
        # workspace's; it counts stuck calls in both pools.
        scope_p = "tenant" if tenant else "workspace"
        stuck_p = stuck_t if tenant else stuck_ws
        held_p = (live_t if tenant else live_ws) + stuck_p
        stuck_all = len(self._stuck_locked())

        def refuse(
            scope: str, held: int, past: int, stuck: bool, why: str, after: str = ""
        ) -> ConnectorShareExceeded:
            who = f"Workspace {key}" if scope == "workspace" else f"Tenant {tenant}"
            return ConnectorShareExceeded(
                f"{who} {why}; {tool} was not started.{after}",
                scope=scope, stuck=stuck, held=held, past_deadline=past,
            )

        if self.workspace_stuck_max and stuck_ws >= self.workspace_stuck_max:
            return refuse("workspace", held_ws, stuck_ws, True,
                          f"has {_past_deadline(stuck_ws)} (limit {self.workspace_stuck_max})")
        if tenant and self.tenant_stuck_max and stuck_t >= self.tenant_stuck_max:
            return refuse("tenant", held_t, stuck_t, True,
                          f"has {_past_deadline(stuck_t)} (limit {self.tenant_stuck_max})")
        if counts_stuck and (stuck_ws or stuck_t) and held_p >= self.pressure_floor:
            def owner(c: _Call) -> str:
                return f"t:{c.tenant}" if c.tenant else f"w:{c.workspace}"

            stuck_owners = {owner(c) for c in own if is_stuck(c)}
            at_risk = stuck_all + sum(
                1 for c in own if not c.abandoned and owner(c) in stuck_owners
            )
            if at_risk >= self.max_workers:
                scope = "tenant" if tenant and stuck_t else "workspace"
                return refuse(scope, held_t if scope == "tenant" else held_ws,
                              stuck_t if scope == "tenant" else stuck_ws, True,
                              f"holds connector calls past their deadline and the pool's "
                              f"{self.max_workers} replacement workers are spoken for")
        if stuck_all * 2 >= self.max_workers:
            # Half of what every other call leaves free: each burst takes at
            # most half, so the next tenant still finds the other half.
            free = 2 * self.max_workers - (len(self._calls) - held_p)
            share = max(self.pressure_floor, free // 2)
            if held_p >= share:
                return refuse(scope_p, held_p, stuck_p, stuck_p > 0,
                              f"already has {_calls(held_p)} in flight (limit {share} while "
                              f"{stuck_all} calls past their deadline hold {self.label} workers)")
        if held_ws >= self.workspace_max:
            return refuse("workspace", held_ws, stuck_ws if counts_stuck else 0,
                          counts_stuck and stuck_ws > 0,
                          f"already has {_calls(held_ws)} in flight (limit "
                          f"{self.workspace_max})",
                          " Wait for them to finish or check the sources they are waiting on.")
        if tenant and self.tenant_max and held_t >= self.tenant_max:
            return refuse("tenant", held_t, stuck_t if counts_stuck else 0,
                          counts_stuck and stuck_t > 0,
                          f"already has {_calls(held_t)} in flight (limit {self.tenant_max})")
        return None

    def _give_up(
        self,
        call: _Call,
        future: concurrent.futures.Future,
        tool: str,
        seconds: float,
        *,
        quiet: bool = False,
        interrupt: bool = True,
    ) -> bool:
        """Stop waiting for ``call``: cancel it if it never started, else abandon it.

        Raises :class:`ConnectorPoolSaturated` for a call that never started
        (unless ``quiet``, then returns False); otherwise interrupts the
        call's I/O (when ``interrupt``; the caller does it otherwise) and
        returns True.
        """
        key = call.workspace
        never_started = False
        with self._lock:
            if future.cancel():
                # Never started: nothing is stuck, give the slot back. The
                # pool, not the source, held this call (D281).
                self._calls.discard(call)
                never_started = True
                message = self._never_started_message_locked(tool, seconds)
            elif call in self._calls:
                self._abandon_locked(call)
        if never_started:
            if quiet:
                return False
            logger.warning(
                "connector call %s never started in %.0fs (workspace %s): %s",
                tool,
                seconds,
                key,
                message,
            )
            raise ConnectorPoolSaturated(message) from None
        if interrupt:
            self._interrupt(call)
        return True

    def _interrupt_soon(self, call: _Call) -> concurrent.futures.Future:
        """Interrupt ``call`` on the interrupt pool; the future ends with it.

        Not a pool worker (every one may be stuck) and not the event loop: a
        driver's ``cancel()`` that blocks must stall neither (D321 r4). The
        interrupt pool is small and fixed (D321 r5: one thread per missed
        deadline peaked at 31): :data:`INTERRUPT_WORKERS` threads and at most
        :data:`INTERRUPT_QUEUE_MAX` interrupts waiting. When it is full, or no
        thread can start, the interrupt is skipped and recorded (D447): the
        caller still answers at its deadline, and the connection ends with its
        worker, whose pool invalidates it if it broke.
        """
        global _interrupts_pending, _interrupts_skipped
        from services.platform_capacity import THREADS, StartGate, note_failure, note_spawn_failure

        skipped: concurrent.futures.Future = concurrent.futures.Future()
        skipped.set_result(False)
        with _interrupt_lock:
            full = _interrupts_pending >= INTERRUPT_QUEUE_MAX
            if full:
                _interrupts_skipped += 1
            else:
                _interrupts_pending += 1
        if full:
            note_failure(THREADS, f"{INTERRUPT_QUEUE_MAX} connection interrupts already waiting")
            return skipped

        def run() -> bool:
            global _interrupts_pending
            try:
                self._interrupt(call)
            finally:
                with _interrupt_lock:
                    _interrupts_pending = max(0, _interrupts_pending - 1)
            return True

        gate = StartGate()
        try:
            return _interrupt_pool().submit(gate.wrap(run))
        except RuntimeError as exc:
            note_spawn_failure(exc)
            if not gate.refuse():
                return gate.mirror  # a worker that was free took it after all
            with _interrupt_lock:
                _interrupts_pending = max(0, _interrupts_pending - 1)
                _interrupts_skipped += 1
            logger.warning("connector call %s: its connections were not interrupted: %s", call.tool, exc)
            return skipped

    @staticmethod
    def _timed_out(
        call: _Call, tool: str, seconds: float, describe_timeout: Callable[[], str]
    ) -> ConnectorCallTimeout:
        message = describe_timeout()
        logger.warning(
            "connector call %s abandoned after %.0fs (workspace %s): %s",
            tool,
            seconds,
            call.workspace,
            message,
        )
        return ConnectorCallTimeout(message)

    def abandon(
        self,
        future: concurrent.futures.Future,
        *,
        interrupt: Callable[[], None] | None = None,
    ) -> bool:
        """Give up on a probe started with :meth:`spawn` that is still running.

        A probe that outlived its step budget used to keep its worker without
        being counted as abandoned, so the pool had no replacement for it and
        nothing ever ended it. Returns True when the probe was running and is
        now abandoned (and interrupted when ``interrupt`` or the probe's own
        interrupt is set); False when it had already finished or never started
        (a never-started probe is cancelled and leaves the pool).
        """
        with self._lock:
            call = self._spawned.get(future)
            if call is None or future.done():
                return False
            if future.cancel():
                self._calls.discard(call)
                self._spawned.pop(future, None)
                return False
            if interrupt is not None:
                call.interrupt = interrupt
            self._abandon_locked(call)
        self._interrupt(call)
        return True

    def _abandon_locked(self, call: _Call) -> None:
        if call.abandoned:
            return
        call.abandoned = True
        if call.child:
            self._abandoned_probes_total += 1
        else:
            self._abandoned_total += 1
        self._resize_locked()

    @staticmethod
    def _interrupt(call: _Call) -> None:
        fn = call.interrupt
        if fn is None:
            return
        try:
            fn()
        except Exception as exc:  # noqa: BLE001 - best effort, the pool stays up
            logger.debug("connector call %s interrupt failed: %s", call.tool, exc)

    def _stuck_locked(self) -> list[_Call]:
        return [c for c in self._calls if c.started is not None and c.abandoned]

    def _stuck_message_locked(self, tool: str) -> str:
        """Why ``tool`` cannot start now: every worker is held by a stuck call."""
        stuck = self._stuck_locked()
        cap = self._pool._max_workers
        if len(stuck) < cap:
            return ""
        return (
            f"{tool} was not started: all {cap} {self.label} workers are held by "
            f"{len(stuck)} abandoned calls or probes that are still waiting on their systems "
            f"({self._stuck_summary(stuck)}). Nothing reached the source. The pool "
            "frees them as they end; check those hosts, then try again."
        )

    def _never_started_message_locked(self, tool: str, seconds: float) -> str:
        running = [c for c in self._calls if c.started is not None]
        stuck = self._stuck_locked()
        cap = self._pool._max_workers
        detail = (
            f", {len(stuck)} of them abandoned calls or probes still waiting on their systems "
            f"({self._stuck_summary(stuck)})"
            if stuck
            else ""
        )
        return (
            f"{tool} was never started: the {self.label}'s {cap} workers were all "
            f"busy for {seconds:g}s ({len(running)} calls running{detail}). Nothing "
            "reached the source. Try again once they end."
        )

    @staticmethod
    def _stuck_summary(stuck: list[_Call], limit: int = 6) -> str:
        now = time.monotonic()
        ordered = sorted(stuck, key=lambda c: c.started or c.submitted)
        shown = "; ".join(c.describe(now) for c in ordered[:limit])
        more = len(ordered) - limit
        return shown + (f"; +{more} more" if more > 0 else "")

    def _submit(self, call: _Call, tool: str, work: Callable[[], Any]) -> concurrent.futures.Future:
        """Queue ``work``; a worker thread that cannot start gives the slot back.

        The call used to stay counted as in flight for its workspace, so six
        of them refused every later call of that workspace until a restart
        (D447). The error names Datawrap's capacity, not the source.

        The pool queues the item before it tries to start a thread, so a
        worker that frees up may take it anyway: the call is refused only when
        it never started (it then never will); otherwise it runs, and the
        caller waits on it as usual.
        """
        from services.platform_capacity import (
            PlatformCapacityExhausted,
            StartGate,
            capacity_message,
            note_spawn_failure,
        )

        gate = StartGate()
        try:
            return self._pool.submit(gate.wrap(work))
        except RuntimeError as exc:
            resource = note_spawn_failure(exc)
            if not gate.refuse():
                return gate.mirror
            with self._lock:
                self._calls.discard(call)
            if not resource:
                raise
            raise PlatformCapacityExhausted(
                capacity_message(tool, resource, str(exc)), resource=resource
            ) from exc

    def _work(self, call: _Call, ctx: contextvars.Context, fn: Callable[[], Any]):
        def work() -> Any:
            with self._lock:
                call.started = time.monotonic()
            try:
                return ctx.run(fn)
            finally:
                with self._lock:
                    self._calls.discard(call)
                    if call.abandoned:
                        self._resize_locked()

        return work

    def _resize_locked(self) -> None:
        """One replacement worker per abandoned call still running (capped)."""
        stuck = sum(1 for c in self._calls if c.abandoned)
        # ThreadPoolExecutor reads ``_max_workers`` when it decides whether to
        # start a thread; idle extra threads are harmless once the stuck ones end.
        self._pool._max_workers = self.max_workers + min(stuck, self.max_workers)

    def spawn(
        self,
        tool: str,
        fn: Callable[[], Any],
        *,
        label: Callable[[], str] | None = None,
        interrupt: Callable[[], None] | None = None,
    ) -> concurrent.futures.Future:
        """Start ``fn`` for an already admitted call (a parallel probe).

        It runs in a copy of the caller's context, is counted in the pool
        numbers, and is not charged to the workspace cap again. The caller
        bounds the wait and may ``cancel()`` it to run it inline instead, or
        :meth:`abandon` it when it outlives its budget.
        """
        call = _Call(_NO_WORKSPACE, tool, child=True, label=label, interrupt=interrupt)
        with self._lock:
            self._calls.add(call)
        future = self._submit(call, tool, self._work(call, contextvars.copy_context(), fn))
        with self._lock:
            self._spawned[future] = call

        def _done(f: concurrent.futures.Future) -> None:
            with self._lock:
                self._spawned.pop(f, None)
                if f.cancelled():
                    self._calls.discard(call)

        future.add_done_callback(_done)
        return future

    def snapshot(self) -> dict[str, Any]:
        now = time.monotonic()
        with self._lock:
            running = [c for c in self._calls if c.started is not None]
            queued = len(self._calls) - len(running)
            oldest = max((now - c.started for c in running), default=0.0)  # type: ignore[operator]
            per_workspace: dict[str, int] = {}
            per_tenant: dict[str, int] = {}
            for c in self._calls:
                if c.child or c.abandoned:
                    continue
                per_workspace[c.workspace] = per_workspace.get(c.workspace, 0) + 1
                if c.tenant:
                    per_tenant[c.tenant] = per_tenant.get(c.tenant, 0) + 1
            stuck_workers = [c for c in running if c.abandoned]
            stuck = sum(1 for c in stuck_workers if not c.child)
            stuck_probes = len(stuck_workers) - stuck
            cap = self._pool._max_workers
            return {
                "max_workers": self.max_workers,
                "workspace_max": self.workspace_max,
                "in_flight": len(running),
                "queued": queued,
                "abandoned": stuck,
                # Every worker the pool may run is held: no new call can start
                # (QA D281 read this as "every row read hangs").
                "saturated": len(running) >= cap,
                # Workers held by an abandoned call or probe, oldest first.
                "stuck_workers": len(stuck_workers),
                "stuck_calls": [c.describe(now) for c in stuck_workers[:8]],
                # Abandoned calls whose worker still runs: back to 0 once they
                # end. The lifetime count is ``abandoned_lifetime``.
                "abandoned_total": stuck,
                "abandoned_lifetime": self._abandoned_total,
                # Optional probes that outlived their step budget (the call
                # itself answered): counted apart from failed calls.
                "abandoned_probes": stuck_probes,
                "abandoned_probes_lifetime": self._abandoned_probes_total,
                "rejected_total": self._rejected_total,
                "oldest_in_flight_seconds": round(oldest, 1),
                "per_workspace": per_workspace,
                "per_tenant": per_tenant,
                "tenant_max": self.tenant_max,
                "workspace_stuck_max": self.workspace_stuck_max,
                "tenant_stuck_max": self.tenant_stuck_max,
            }

    def readiness(self) -> dict[str, Any]:
        snap = self.snapshot()
        max_age = _float_setting(
            "DATAFLOW_CONNECTOR_READY_MAX_AGE_SECONDS", DEFAULT_READY_MAX_AGE_SECONDS
        )
        reason = ""
        live = snap["in_flight"] - snap["stuck_workers"]
        if (
            snap["saturated"]
            or live >= snap["max_workers"]
            or snap["stuck_workers"] >= snap["max_workers"]
        ):
            reason = (
                f"{self.label} saturated: {snap['in_flight']} of "
                f"{snap['max_workers']} workers busy ({snap['stuck_workers']} abandoned "
                f"and still running), {snap['queued']} queued"
            )
            if snap["stuck_calls"]:
                # Name what holds the workers, so the operator checks those hosts.
                reason += "; stuck: " + "; ".join(snap["stuck_calls"][:3])
        elif snap["oldest_in_flight_seconds"] > max_age:
            reason = (
                f"oldest in-flight connector call has run "
                f"{snap['oldest_in_flight_seconds']:.0f}s (limit {max_age:g}s)"
            )
        return {"ok": not reason, "reason": reason, **snap}

    def public_health(self) -> dict[str, Any]:
        """Counts and booleans for the unauthenticated health bodies (D321 round 2).

        :meth:`readiness` names workspaces, the stuck calls and the hosts
        they wait on: that detail goes to the server log when the pool turns
        unhealthy, never into a public body. Saturation here is informational:
        it marks ``/health`` degraded but never takes the pod out of rotation
        (D281 AC-3); the per-workspace and per-tenant shares refuse the calls.
        """
        state = self.readiness()
        public = {key: state[key] for key in _PUBLIC_FIELDS}
        public["workspaces_in_flight"] = len(state["per_workspace"])
        public["ok"] = state["ok"]
        public["reason"] = "" if state["ok"] else f"{self.label} saturated or holding an over-age call"
        with self._lock:
            changed = self._was_ok != state["ok"]
            self._was_ok = state["ok"]
        if changed and not state["ok"]:
            logger.warning("%s unhealthy: %s", self.label, state["reason"])
        elif changed:
            logger.info("%s healthy again", self.label)
        return public

    def prometheus_lines(self, metric: str) -> list[str]:
        """Gauges and counters for ``/metrics`` (platform administrators)."""
        snap = self.snapshot()
        prefix = f"dataflow_{metric}"
        rows = (
            ("in_flight", "gauge", snap["in_flight"], "calls running on a worker"),
            ("stuck_workers", "gauge", snap["stuck_workers"], "workers held by calls past their deadline"),
            ("max_workers", "gauge", snap["max_workers"], "configured workers"),
            ("saturated", "gauge", int(snap["saturated"]), "1 when no new call can start"),
            ("rejected_total", "counter", snap["rejected_total"], "calls refused at admission"),
            ("abandoned_lifetime", "counter", snap["abandoned_lifetime"], "calls abandoned at their deadline"),
        )
        lines: list[str] = []
        for name, kind, value, text in rows:
            lines += [f"# HELP {prefix}_{name} {self.label}: {text}", f"# TYPE {prefix}_{name} {kind}"]
            lines.append(f"{prefix}_{name} {value}")
        return lines


#: What the public health bodies may carry: counts and booleans only.
_PUBLIC_FIELDS = (
    "max_workers",
    "workspace_max",
    "in_flight",
    "queued",
    "abandoned",
    "saturated",
    "stuck_workers",
    "abandoned_total",
    "abandoned_lifetime",
    "abandoned_probes",
    "abandoned_probes_lifetime",
    "rejected_total",
    "oldest_in_flight_seconds",
)

_executor: ConnectorExecutor | None = None
_executor_lock = threading.Lock()


def get_executor() -> ConnectorExecutor:
    global _executor
    with _executor_lock:
        if _executor is None:
            _executor = ConnectorExecutor()
        return _executor


def snapshot() -> dict[str, Any]:
    from services.call_lanes import snapshot as lane_snapshot

    # The threads async routes wait on (D321), next to the workers they wait for.
    return {**get_executor().snapshot(), "lanes": lane_snapshot()}


def readiness() -> dict[str, Any]:
    from services.call_lanes import snapshot as lane_snapshot

    return {**get_executor().readiness(), "lanes": lane_snapshot()}


def public_health() -> dict[str, Any]:
    """:func:`readiness` without workspace ids, stuck calls or hosts (D321 round 2)."""
    from services.call_lanes import snapshot as lane_snapshot

    return {**get_executor().public_health(), "lanes": lane_snapshot()}


def reset_for_tests() -> None:
    """Drop the executor so the next call re-reads the environment."""
    global _executor, _interrupt_executor, _interrupts_pending, _interrupts_skipped
    with _executor_lock:
        _executor = None
    with _interrupt_lock:
        old, _interrupt_executor = _interrupt_executor, None
        _interrupts_pending = _interrupts_skipped = 0
    if old is not None:
        old.shutdown(wait=False)
