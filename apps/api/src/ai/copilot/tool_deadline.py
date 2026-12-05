"""A deadline for pilot/MCP tools that reach out to a customer's database (D169, D181).

``start_transfer`` / ``plan_transfer`` introspect the source and destination and
run a preflight on the request path. Against a source that accepts the TCP
connection and never answers, each driver step waits out its own socket timeout
and the steps stack, so the MCP client gave up first with a bare
``-32001 Request timed out`` that names nothing and staged nothing.

``run_with_deadline`` bounds the whole call. When the deadline passes it returns
a failure that names the host:port and the step that was waiting. The abandoned
worker keeps running only until its driver's own (bounded) timeout fires; it
cannot hold a request or the event loop. It runs on the connector executor
(``services.connector_executor``): a pool of its own with a per-workspace cap,
where a worker that outlives the deadline is counted until it really ends.
"""

from __future__ import annotations

import concurrent.futures
import contextlib
import contextvars
import logging
import os
import socket
import threading
import time
import weakref
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlparse

from services.brand_env import getenv_brand

logger = logging.getLogger(__name__)

#: Under the MCP client's own request timeout, so the caller gets our answer.
DEFAULT_DEADLINE_SECONDS = 45.0

#: Interactive reads/probes the operator waits on. A legitimate query can run
#: longer than a plan/preflight, so these get a more generous default (D181).
DEFAULT_QUERY_DEADLINE_SECONDS = 120.0

#: Tools that open connections to a customer system on the request path.
DEADLINE_TOOLS = frozenset(
    {
        "plan_transfer",
        "start_transfer",
        "plan_transfer_route",
        "start_dataset_transfer",
        "sample_connector_object",
        "list_connector_objects",
        "introspect_connector_schema",
        "rank_connector_tables",
        "map_connector_schemas",
        "diff_schemas",
        "compare_connectors",
    }
)

#: Interactive tools that also dial out but had no deadline at all (D181).
#: ``create_connector`` probes and introspects the new host (``test_first``
#: is the default): unbounded, a silent host held the MCP request thread for
#: good and enough of them starved every MCP call, list_jobs included (D321).
QUERY_DEADLINE_TOOLS = frozenset(
    {"run_query", "test_connector", "aggregate_data", "create_connector"}
)


#: Reads of Datawrap's own job ledger. They dial no customer system, so they
#: do not take a connector-executor slot; they get a short deadline of their
#: own: a 6 s count made a 13.7 s turn (review M6).
LEDGER_DEADLINE_TOOLS = frozenset({"list_jobs", "brief_workspace"})
DEFAULT_LEDGER_DEADLINE_SECONDS = 8.0
_ledger_pool: Any = None


def run_ledger_read(tool: str, fn: Callable[[], Any], on_timeout: Callable[[str], Any]) -> Any:
    """``fn()`` under the ledger deadline, or ``on_timeout(message)``.

    The read that outlives the deadline is abandoned, not cancelled: it ends
    into nothing on its worker thread.
    """
    import concurrent.futures

    from services.tracing import submit_in_context

    global _ledger_pool
    if _ledger_pool is None:
        _ledger_pool = concurrent.futures.ThreadPoolExecutor(max_workers=4, thread_name_prefix="pilot-ledger")
    limit = _seconds_from_env("LEDGER_TOOL_DEADLINE_SECONDS", DEFAULT_LEDGER_DEADLINE_SECONDS)
    future = submit_in_context(_ledger_pool, fn)
    try:
        return future.result(timeout=limit)
    except concurrent.futures.TimeoutError:
        return on_timeout(
            f"I could not read the job ledger within {limit:g}s — the job store is slow to answer, "
            "so I have no count to give. Try again shortly; **Jobs** reads the same store."
        )


def _seconds_from_env(name: str, default: float) -> float:
    """A positive number of seconds from ``DATAWRAP_<name>``, else ``DATAFLOW_<name>``."""
    raw = getenv_brand(name, "") or ""
    try:
        value = float(raw) if raw.strip() else default
    except ValueError:
        value = default
    return value if value > 0 else default


def deadline_seconds(tool: str = "") -> float:
    if tool in QUERY_DEADLINE_TOOLS:
        return _seconds_from_env("QUERY_TOOL_DEADLINE_SECONDS", DEFAULT_QUERY_DEADLINE_SECONDS)
    return _seconds_from_env("TOOL_DEADLINE_SECONDS", DEFAULT_DEADLINE_SECONDS)


@dataclass
class _Slot:
    """One step in flight on one thread."""

    step: str = ""
    role: str = ""
    target: str = ""
    #: ``(role, host:port)`` of every other system the same step also reaches.
    also: tuple[tuple[str, str], ...] = ()
    #: The endpoint this thread is talking to right now (:func:`waiting_on`).
    waiting: str = ""
    #: True for a slot :func:`waiting_on` opened on a thread that had none.
    opened_by_wait: bool = False
    #: A query on a system this call already read (:func:`scan_step`): when it
    #: holds the deadline, the step and its table are slow, not the host (D423).
    scan: bool = False


@dataclass
class _Progress:
    """What the running tool is waiting on; read by the deadline watcher.

    ``slots`` holds one entry per thread working for the call: the call's own
    worker and any probe it runs in parallel (:func:`parallel_steps`). A probe
    that finished takes its entry away, so a timeout names only what was still
    running when the deadline passed.
    """

    started: float = field(default_factory=time.monotonic)
    limit: float = 0.0
    #: The tool call this budget belongs to; ``""`` for a ``deadline_scope``
    #: (Execute preflight, REST Validate).
    tool: str = ""
    slots: dict[int, _Slot] = field(default_factory=dict)
    lock: threading.Lock = field(default_factory=threading.Lock)
    #: Driver connections opened for this call, per worker thread, so an
    #: abandoned worker can be interrupted (D281). Never stores a socket or
    #: file descriptor: those are read from the live connection at interrupt
    #: time, so a closed connection whose descriptor was reused is left alone.
    connections: dict[int, dict[int, Any]] = field(default_factory=dict)
    #: The call was abandoned (``True``) or these worker threads were: a
    #: connection they open afterwards is interrupted as soon as it registers,
    #: so a worker that carries on (a retry, the next step) cannot start new
    #: blocking I/O nobody will end.
    interrupted: bool = False
    interrupted_threads: set[int] = field(default_factory=set)
    #: The caller stopped waiting (deadline or disconnect): the route has
    #: answered without this call's result, so the call must not persist a
    #: result of its own afterwards (:func:`call_abandoned`, D321 round 2).
    abandoned: bool = False
    #: The worker is persisting its outcome now (:func:`committing`): the
    #: route waits for it at the deadline instead of answering without it, so
    #: the answer and the stored state never disagree (D321 round 3).
    committing: bool = False
    commit_done: threading.Event = field(default_factory=threading.Event)

    # Read-only views of the call's own (first) step, kept for callers that
    # inspect a single step.
    def _main(self) -> _Slot:
        return next(iter(self.slots.values()), _Slot())

    @property
    def step(self) -> str:
        return self._main().step

    @property
    def role(self) -> str:
        return self._main().role

    @property
    def target(self) -> str:
        return self._main().target

    @property
    def also(self) -> tuple[tuple[str, str], ...]:
        return self._main().also


_progress: contextvars.ContextVar[_Progress | None] = contextvars.ContextVar(
    "df_tool_progress", default=None
)

#: A tighter deadline (monotonic) for one optional step: see :func:`bounded_step`.
_step_deadline: contextvars.ContextVar[float | None] = contextvars.ContextVar(
    "df_tool_step_deadline", default=None
)

#: Seconds a tool keeps back, after its optional steps, to finish its answer.
ANSWER_RESERVE_SECONDS = 4.0


def remaining_seconds() -> float | None:
    """Seconds left before this tool call's deadline; ``None`` outside a tool.

    Inside :func:`bounded_step` it is the step's own remaining budget.
    """
    progress = _progress.get()
    if progress is None or progress.limit <= 0:
        return None
    left = progress.limit - (time.monotonic() - progress.started)
    step_end = _step_deadline.get()
    if step_end is not None:
        left = min(left, step_end - time.monotonic())
    return max(0.0, left)


def current_tool() -> str:
    """The tool call this thread works for; ``""`` outside one (or under ``deadline_scope``)."""
    progress = _progress.get()
    return progress.tool if progress is not None else ""


def step_seconds(cap: float, *, reserve: float = ANSWER_RESERVE_SECONDS) -> float:
    """Budget for an optional step: ``cap``, never past the deadline less ``reserve``.

    Outside a tool call there is no deadline, so the step keeps ``cap``.
    """
    left = remaining_seconds()
    if left is None:
        return cap
    return max(0.0, min(cap, left - reserve))


def statement_timeout_seconds() -> float | None:
    """How long one statement sent for this tool call may run on the server.

    A tool that gave up at its deadline left the statement running for nobody:
    PostgreSQL reader sessions carry ``statement_timeout = 0`` and the query
    route allowed 120s, so the abandoned worker stayed busy for as long as the
    server kept scanning (D181). Bounding every statement by the call's own
    remaining budget lets the server cancel it and the worker return by itself.
    ``None`` outside a tool call (transfer jobs keep their own settings).
    """
    left = remaining_seconds()
    if left is None:
        return None
    # A statement is never given less than a second: a zero timeout means
    # "no limit" to most servers.
    return max(1.0, left)


def mongo_dial_label(uri: str) -> str:
    """Hosts a MongoDB URI actually dials, via pymongo's parser (D309).

    ``urlparse().port`` raises ValueError on ``h1:p,h2:p``. An SRV URI names
    the cluster even when the DNS lookup has no answer yet.
    """
    from pymongo.errors import ConfigurationError
    from pymongo.uri_parser import parse_uri

    raw = str(uri or "").strip()
    if not raw.lower().startswith("mongodb"):
        return ""
    try:
        parsed = parse_uri(raw)
    except ConfigurationError:
        if raw.lower().startswith("mongodb+srv://"):
            host = urlparse(raw).hostname or ""
            return f"{host} (SRV)" if host else ""
        return ""
    except Exception:
        return ""
    fqdn = str(parsed.get("fqdn") or "").strip()
    if fqdn:
        return fqdn
    labels = [
        # An IPv6 literal is bracketed, or "2001:db8::1:38403" names another address.
        (f"[{host}]" if ":" in str(host) else str(host)) + (f":{port}" if port else "")
        for host, port in (parsed.get("nodelist") or [])
        if host
    ]
    return ",".join(labels)


def describe_target(conn: Any) -> str:
    """``host:port`` of a connector dict, without any credential."""
    if not isinstance(conn, dict):
        return ""
    cfg = conn.get("config") if isinstance(conn.get("config"), dict) else {}
    host = str(conn.get("host") or cfg.get("host") or "").strip()
    port = conn.get("port") or cfg.get("port") or ""
    raw = str(
        conn.get("connection_string") or cfg.get("connection_string") or ""
    ).strip()
    if raw.lower().startswith("mongodb"):
        label = mongo_dial_label(raw)
        if label:
            return label
    if raw:
        parsed = urlparse(raw)
        # A connection string names the endpoint that is dialled. The form
        # port is often the driver default (MongoDB 27017) while the URI
        # uses the tunnel port (D309).
        try:
            parsed_port = parsed.port
        except ValueError:
            parsed_port = None
        if parsed.hostname and (not host or host == parsed.hostname):
            host = parsed.hostname
            if parsed_port:
                port = parsed_port
    if not host and raw:
        parsed = urlparse(raw)
        host = parsed.hostname or ""
        try:
            port = port or parsed.port or ""
        except ValueError:
            port = port or ""
    if not host:
        # D187: a Snowflake connector may carry only its account (top level or
        # under ``extra``). Without it the destination dropped out of a
        # timeout message and the source was blamed alone.
        extra = conn.get("extra") if isinstance(conn.get("extra"), dict) else {}
        account = str(
            conn.get("account") or cfg.get("account") or extra.get("account") or ""
        ).strip()
        if account:
            return account
        return ""
    return f"{host}:{port}" if port else host


def _system_label(conn: Any) -> str:
    """``host:port`` or, for a system without one, its connector name / type."""
    target = describe_target(conn)
    if target or not isinstance(conn, dict):
        return target
    name = str(conn.get("name") or "").strip()
    kind = str(conn.get("type") or conn.get("format") or "").strip()
    if name and kind:
        return f"{kind} connector '{name}'"
    return name or kind


def note_step(
    step: str,
    conn: Any = None,
    *,
    role: str = "",
    also: Sequence[tuple[str, Any]] = (),
    if_unset: bool = False,
) -> None:
    """Record the step about to block on a customer system (cheap, thread-safe).

    A step that reaches several systems (the preflight reads the source and the
    destination) passes the others as ``also=((role, conn), ...)`` so a timeout
    names every system it may have been waiting on, not just the first.
    """
    progress = _progress.get()
    if progress is None:
        return
    slot = _Slot(
        step=step,
        role=role,
        target=describe_target(conn) if conn is not None else "",
        also=tuple(
            (other_role, target)
            for other_role, other in also
            # A system with no host still has a name: never drop it (D187).
            if (target := _system_label(other))
        ),
    )
    with progress.lock:
        if if_unset and progress.slots.get(threading.get_ident()) is not None:
            # A more precise step is already recorded on this thread.
            return
        progress.slots[threading.get_ident()] = slot


@contextlib.contextmanager
def scan_step(step: str, conn: Any = None, *, role: str = "source"):
    """Record a query step on a system this call has already read, then restore.

    A preflight check that scans a table (cursor order, NULL cursor values) runs
    inside the broader "running the preflight checks" step. When the deadline
    passes there, the timeout names this step and its table and says the host
    answered, instead of calling a reachable host unreachable (D423).
    """
    progress = _progress.get()
    if progress is None:
        yield
        return
    ident = threading.get_ident()
    slot = _Slot(step=step, role=role, target=describe_target(conn) if conn is not None else "",
                 scan=True)
    with progress.lock:
        previous = progress.slots.get(ident)
        progress.slots[ident] = slot
    try:
        yield
    finally:
        with progress.lock:
            if progress.slots.get(ident) is slot:
                if previous is None:
                    progress.slots.pop(ident, None)
                else:
                    progress.slots[ident] = previous


def _host_of(target: str) -> str:
    text = (target or "").strip().lower()
    if "://" in text:
        text = urlparse(text).hostname or text
    if text.count(":") == 1:
        text = text.split(":", 1)[0]
    return text


def _same_system(a: str, b: str) -> bool:
    """``acme-xy123`` (a Snowflake account) is ``acme-xy123.snowflakecomputing.com:443``."""
    ha, hb = _host_of(a), _host_of(b)
    if not ha or not hb:
        return False
    return ha == hb or ha.startswith(hb + ".") or hb.startswith(ha + ".")


@contextlib.contextmanager
def waiting_on(conn: Any):
    """Mark the system this thread is talking to for the duration of the block.

    A step such as the preflight reaches the source *and* the destination; a
    timeout used to say only "one of them is slow" or blame the source while a
    Snowflake destination login held the call (D187). The connection layers
    (the connector dial scope and the Snowflake login) wrap their work in this,
    so a timeout names the endpoint that was actually waited on.
    """
    progress = _progress.get()
    target = _system_label(conn) if conn is not None and not isinstance(conn, str) else str(conn or "")
    if progress is None or not target:
        yield
        return
    ident = threading.get_ident()
    with progress.lock:
        slot = progress.slots.get(ident)
        opened = slot is None
        if opened:
            slot = _Slot(step=f"talking to {target}", opened_by_wait=True)
            progress.slots[ident] = slot
        previous = slot.waiting
        slot.waiting = target
    try:
        yield
    finally:
        with progress.lock:
            if opened and progress.slots.get(ident) is slot:
                progress.slots.pop(ident, None)
            else:
                slot.waiting = previous


def _waited(slot: _Slot) -> tuple[str, str]:
    """``(role, host:port)`` of the step's system the slot is talking to.

    A dial scope may know only the host; the step's own record of that system
    carries its port, so the message names the full endpoint.
    """
    for role, target in ((slot.role, slot.target), *slot.also):
        if target and _same_system(slot.waiting, target):
            return role or "source", target
    return (slot.role if not slot.also else ""), slot.waiting


def _clear_step() -> None:
    progress = _progress.get()
    if progress is None:
        return
    with progress.lock:
        progress.slots.pop(threading.get_ident(), None)


#: Which call currently owns a registered connection, by ``id(conn)``. A
#: connection has one owner: registering it for a new call (a pooled session
#: checked out again) takes it away from the previous one, so an abandoned
#: call can never shut a session another call is using.
_owners: "weakref.WeakValueDictionary[int, _Progress]" = weakref.WeakValueDictionary()
_owners_lock = threading.Lock()
#: Signalled when an interrupt in progress ends (shares ``_owners_lock``).
_owners_changed = threading.Condition(_owners_lock)
#: Connections an abandoned call is interrupting right now, by ``id(conn)``.
#: The driver call (a socket shutdown, or python-oracledb's ``cancel()``,
#: which can block for seconds) runs outside the lock so other checkouts
#: never wait on it (D321 r4); a checkout of one of these waits for that
#: interrupt alone, and its pool then discards the connection.
_interrupting: set[int] = set()
#: Longest a checkout waits for an interrupt of the connection it drew;
#: inside a tool call, never past the call's own deadline.
INTERRUPT_WAIT_SECONDS = 30.0


def _socket_identity(conn: Any) -> tuple[int, int] | None:
    """``(st_dev, st_ino)`` of the connection's socket, or ``None``."""
    fileno = getattr(conn, "fileno", None)
    if not callable(fileno) or getattr(conn, "closed", False):
        return None
    try:
        st = os.fstat(int(fileno()))
    except (OSError, ValueError, TypeError):
        return None
    return (st.st_dev, st.st_ino)


class _Registered:
    """A registered connection and the identity of its socket at that time."""

    __slots__ = ("conn", "identity")

    def __init__(self, conn: Any) -> None:
        self.conn = conn
        # psycopg2 exposes only a descriptor number; the kernel identity of
        # the socket behind it is what proves, at interrupt time, that the
        # number was not reused by another socket in between.
        self.identity = _socket_identity(conn)


def _drop_from(progress: _Progress, key: int) -> None:
    with progress.lock:
        for thread_conns in progress.connections.values():
            thread_conns.pop(key, None)


def _take_ownership(key: int, progress: _Progress | None) -> tuple[bool, _Progress | None]:
    """Give connection ``key`` to ``progress`` (``None``: to no call).

    Waits while an abandoned call is interrupting that connection; the
    ownership check of :func:`interrupt_connections` and this hand-over are
    serialised by ``_owners_lock``, so the connection is either still the old
    call's when its interrupt starts or already the new owner's (and then
    never interrupted). Returns whether an interrupt was waited for (the
    connection's socket may be shut) and the previous owner.
    """
    with _owners_changed:
        was_interrupted = key in _interrupting
        if was_interrupted:
            # The caller's own deadline bounds the wait (D321 r5): a lane call
            # never waits past it for another call's interrupt. Either way
            # the checkout then fails and its pool draws another connection.
            left = remaining_seconds()
            wait = INTERRUPT_WAIT_SECONDS if left is None else min(INTERRUPT_WAIT_SECONDS, left)
            if not _owners_changed.wait_for(lambda: key not in _interrupting, timeout=wait):
                logger.warning("checkout stopped waiting %.1fs for a connection interrupt", wait)
        previous = _owners.pop(key, None)
        if progress is not None:
            _owners[key] = progress
    return was_interrupted, previous


def claim_connection(conn: Any) -> bool:
    """A pool hands ``conn`` to the current thread: register it with the running call.

    Outside a tool call it leaves every call's registry instead, so no call's
    deadline can touch a transfer job's session. Returns False when an
    abandoned call was interrupting the connection as it was drawn: its
    socket may be shut, and the pool must discard it rather than hand it out.
    """
    if conn is None:
        return True
    if _progress.get() is not None:
        return not register_connection(conn)
    was_interrupted, owner = _take_ownership(id(conn), None)
    if owner is not None:
        _drop_from(owner, id(conn))
    return not was_interrupted


def register_connection(conn: Any) -> bool:
    """Remember a driver connection this thread uses for the current tool call.

    A call abandoned at its deadline is interrupted through these: a worker
    blocked on a connected socket that never answers (a tunnel that accepted
    and went silent) has no server-side timeout that can reach it, and such
    workers filled the connector pool for hours (D281). A no-op outside a tool
    call, so transfer jobs' sessions are never touched.

    Registration moves ownership: the connection leaves every other thread's
    and every other call's bucket, so a probe that borrowed a session and
    handed it back cannot shut it under the thread now using it. Returns
    whether an interrupt of the connection was waited for first.
    """
    progress = _progress.get()
    if progress is None or conn is None:
        return False
    key = id(conn)
    thread = threading.get_ident()
    was_interrupted, previous = _take_ownership(key, progress)
    if previous is not None and previous is not progress:
        _drop_from(previous, key)
    with progress.lock:
        late = progress.interrupted or thread in progress.interrupted_threads
        if not late:
            for other, thread_conns in progress.connections.items():
                if other != thread:
                    thread_conns.pop(key, None)
            progress.connections.setdefault(thread, {})[key] = _Registered(conn)
    if late:
        try:
            _interrupt_connection(_Registered(conn))
        except Exception as exc:  # noqa: BLE001 - best effort
            logger.debug("late connection interrupt skipped: %s", exc)
    return was_interrupted


def unregister_connection(conn: Any) -> None:
    """Forget a connection that is closed, invalidated or handed to another consumer.

    Works from any thread and outside a tool call: the owner is looked up, not
    the caller's context, so a session released back to an endpoint scope by
    a probe thread leaves the probe's bucket at once.
    """
    if conn is None:
        return
    key = id(conn)
    with _owners_lock:
        owner = _owners.pop(key, None)
    if owner is not None:
        _drop_from(owner, key)


@contextlib.contextmanager
def interruptible_connect():
    """Make a driver's connect handshake interruptible by the call's deadline.

    A handshake has no connection object yet: python-oracledb bounds only the
    TCP connect, and a peer that accepted and went silent held the worker in
    ``recv`` until the tunnel closed, long after the call was abandoned
    (D281). Every Python socket the handshake connects is registered with the
    call while it runs; the driver connection that owns it afterwards is
    registered by the pool events instead. A no-op outside a tool call.
    """
    if _progress.get() is None:
        yield
        return
    from services.egress_guard import observe_dials

    sockets: list[Any] = []

    def _track(sock: Any) -> None:
        progress = _progress.get()
        if progress is not None:
            with progress.lock:
                late = progress.interrupted or threading.get_ident() in progress.interrupted_threads
            if late:
                # A retry after the deadline must not start I/O nobody will end.
                raise ConnectionAbortedError(
                    "the call passed its deadline; the connection was not opened"
                )
        sockets.append(sock)
        register_connection(sock)

    try:
        with observe_dials(_track):
            yield
    finally:
        for sock in sockets:
            unregister_connection(sock)


def _shutdown_descriptor(fd: int, identity: tuple[int, int] | None) -> bool:
    """Shut the socket behind ``fd`` if it is still the registered one.

    ``shutdown`` acts on the kernel socket, so a duplicate descriptor ends the
    recv the worker thread is blocked in without owning its object. The worker
    may close the connection between our ``fileno()`` and the ``dup``, and the
    number can then belong to a new socket: the duplicate is checked against
    the identity recorded at registration before anything is shut.
    """
    try:
        dup = socket.socket(fileno=os.dup(fd))
    except OSError:
        return False
    try:
        st = os.fstat(dup.fileno())
        if identity is not None and (st.st_dev, st.st_ino) != identity:
            return False
        dup.shutdown(socket.SHUT_RDWR)
        return True
    finally:
        dup.close()


def _interrupt_connection(entry: Any) -> bool:
    """End the blocking I/O of one registered driver connection from another thread."""
    conn = entry.conn if isinstance(entry, _Registered) else entry
    identity = entry.identity if isinstance(entry, _Registered) else None
    # pymysql keeps the socket object; a closed connection has none.
    sock = getattr(conn, "_sock", None)
    if sock is not None and hasattr(sock, "shutdown"):
        sock.shutdown(socket.SHUT_RDWR)
        return True
    # psycopg2 (and anything else with a live descriptor): closed ones raise.
    fileno = getattr(conn, "fileno", None)
    if callable(fileno) and not getattr(conn, "closed", False):
        return _shutdown_descriptor(int(fileno()), identity)
    # python-oracledb: break the call in flight on the connection.
    cancel = getattr(conn, "cancel", None)
    if callable(cancel):
        cancel()
        return True
    return False


def call_abandoned() -> bool:
    """Whether the caller of the running call already answered without it.

    A route body checks it right before it persists an outcome (a connector's
    ``last_test_ok``, a Validate approval): past the deadline the route has
    answered "failed" or "timed out", and a late write would contradict that
    answer. A write that started before the deadline completes; one that
    would start after it never does.
    """
    progress = _progress.get()
    return progress is not None and progress.abandoned


#: How long a route waits, past its deadline, for a worker that is writing
#: its outcome (a store write, never a customer system).
COMMIT_GRACE_SECONDS = 5.0


def begin_commit() -> bool:
    """Start persisting the running call's outcome; False when the caller already answered.

    Atomic with :func:`settle_or_abandon`: either the call is abandoned first
    (the route answered without it, nothing may be stored that says
    otherwise) or the commit started first (the route waits for it).
    Outside a tool call it always succeeds.
    """
    progress = _progress.get()
    if progress is None:
        return True
    with progress.lock:
        if progress.abandoned:
            return False
        progress.committing = True
        progress.commit_done.clear()
    return True


def end_commit() -> bool:
    """The outcome is stored (or the write failed): the route may answer now.

    Returns False when the route stopped waiting while the write ran (its
    grace ran out, :func:`settle_or_abandon` with ``final``): the route
    answered without this outcome, and the caller withdraws what it stored
    (D321 r4). Outside a tool call it returns True.
    """
    progress = _progress.get()
    if progress is None:
        return True
    with progress.lock:
        if not progress.committing:
            return not progress.abandoned
        progress.committing = False
        waited = not progress.abandoned
    progress.commit_done.set()
    return waited


@contextlib.contextmanager
def committing():
    """``with committing() as allowed:`` persist an outcome only while the caller waits."""
    allowed = begin_commit()
    try:
        yield allowed
    finally:
        if allowed:
            end_commit()


#: How long the route waits for the result of a commit that ended just as
#: its grace ran out (the worker only returns after it).
COMMIT_RESULT_SECONDS = 2.0


def settle_or_abandon(progress: _Progress, final: bool = False) -> float:
    """At the deadline: seconds to wait for a worker writing its outcome, else abandon.

    Returns :data:`COMMIT_GRACE_SECONDS` when the worker is inside
    :func:`committing` (the route then waits for its result); otherwise marks
    the call abandoned, so no commit can start afterwards, and returns 0.

    ``final`` (the grace ran out): a commit still running is abandoned under
    the same lock :func:`end_commit` takes, so exactly one side decides. The
    worker's ``end_commit`` then says the route answered without it, and the
    worker withdraws what it wrote; a commit that ended first gets
    :data:`COMMIT_RESULT_SECONDS` for its result to arrive.
    """
    with progress.lock:
        if progress.committing:
            if not final:
                return COMMIT_GRACE_SECONDS
        elif final and not progress.abandoned:
            return COMMIT_RESULT_SECONDS
        progress.abandoned = True
    return 0.0


def interrupt_connections(progress: _Progress, thread: int | None = None) -> int:
    """Interrupt the connections a call (or one of its threads) still holds.

    Returns how many were interrupted. Best effort: a connection that is
    already closed, or a driver with no reachable socket (pyodbc carries the
    call's budget as its own ``timeout`` instead), is skipped.
    """
    with progress.lock:
        if thread is None:
            progress.interrupted = True
            entries = [e for bucket in progress.connections.values() for e in bucket.values()]
            progress.connections.clear()
        else:
            progress.interrupted_threads.add(thread)
            entries = list(progress.connections.pop(thread, {}).values())
    done = 0
    for entry in entries:
        key = id(entry.conn)
        with _owners_lock:
            # Only the current owner may shut it: a pooled session checked out
            # again by another call since then belongs to that call (D321 r3).
            # Ownership ends and the "interrupting" mark is set under one
            # lock; a checkout of this connection then waits for the mark to
            # clear (and its pool discards it), while the driver call below
            # runs without the lock, so no other checkout waits on it (r4).
            if _owners.get(key) is not progress:
                continue
            _owners.pop(key, None)
            _interrupting.add(key)
        try:
            if _interrupt_connection(entry):
                done += 1
        except Exception as exc:  # noqa: BLE001 - best effort, per connection
            logger.debug("connection interrupt skipped: %s", exc)
        finally:
            with _owners_changed:
                _interrupting.discard(key)
                _owners_changed.notify_all()
    return done


def stuck_label(tool: str, progress: _Progress) -> str:
    """``tool: step (role host:port)`` for the pool's own messages."""
    with progress.lock:
        slots = [s for s in progress.slots.values() if s.step]
    if not slots:
        return tool
    slot = slots[0]
    where = f" ({slot.role or 'source'} {slot.target})" if slot.target else ""
    return f"{tool}: {slot.step}{where}"


def _timeout_message(tool: str, seconds: float, progress: _Progress) -> str:
    with progress.lock:
        slots = [s for s in progress.slots.values() if s.step]
    waited = f"{seconds:g}s"
    if len(slots) > 1:
        return _parallel_timeout_message(tool, waited, slots)
    slot = slots[0] if slots else _Slot()
    step, role, target, also = slot.step, slot.role, slot.target, slot.also
    if slot.scan:
        where = f" ({target})" if target else ""
        return (
            f"{tool} did not finish within {waited}: the step '{step}' was still "
            f"running. The {role or 'source'}{where} answered the earlier reads of this "
            "call, so the host is reachable; that step is slow on this table (for "
            "example a cursor column without an index). Nothing was staged. Try "
            "again, index the cursor column, or run the sync as a full refresh."
        )
    if slot.waiting:
        # The connection layer said which endpoint it was talking to (D187).
        waited_role, endpoint = _waited(slot)
        subject = (
            f"{waited_role} unreachable/slow: {endpoint}"
            if waited_role
            else f"unreachable/slow: {endpoint}"
        )
        where = f" (step: {step})" if step and not slot.opened_by_wait else ""
        return (
            f"{subject} did not answer within {waited}{where}. Check the host and "
            "port, the firewall or VPN, and that the system is healthy (and its "
            "warehouse or server is running), then try again."
        )
    if target and also:
        # The step reads more than one system and cannot tell which one held it:
        # blaming the first would send the operator to a healthy database.
        named = ", ".join(f"the {r} ({t})" for r, t in ((role or "source", target), *also))
        where = f" (step: {step})" if step else ""
        return (
            f"{tool} did not finish within {waited}{where}. It reads {named}, and "
            "one of them is slow or unreachable. Check the hosts and ports, the "
            "firewall or VPN, and that each system is healthy and its warehouse or "
            "server is running, then try again."
        )
    if target:
        subject = f"{role} unreachable/slow: {target}" if role else f"unreachable/slow: {target}"
        where = f" (step: {step})" if step else ""
        return (
            f"{subject} did not answer within {waited}{where}. "
            "Check the host and port, the firewall or VPN, and that the database "
            "is healthy, then try again."
        )
    if step and role and not target:
        return (
            f"{role} unreachable/slow: it did not answer within {waited} "
            f"(step: {step}). Check that the {role} is reachable and healthy "
            "(and its warehouse or server is running), then try again."
        )
    if step and not role:
        # ``note_step(step)`` with no system: Datawrap's own work (Map). Naming a
        # database here would send the operator to a healthy host (D189).
        return (
            f"{tool} did not finish within {waited} (step: {step}). That step is "
            "Datawrap's own work and waits on neither the source nor the "
            "destination, so neither system is the cause; nothing was staged. "
            "Try again, and report it if it repeats."
        )
    where = f" at step: {step}" if step else ""
    return (
        f"{tool} did not finish within {waited}{where}. A system it reads from "
        "is unreachable or slow; nothing was staged."
    )


def _parallel_timeout_message(tool: str, waited: str, slots: list[_Slot]) -> str:
    """Several probes were still running: name each one and the system it reads."""
    running = []
    systems: dict[str, set[str]] = {}
    for slot in slots:
        reads = [(slot.role, slot.target), *slot.also] if slot.target else []
        if slot.waiting:
            # Narrowed by the connection layer to the endpoint it was on (D187).
            reads = [_waited(slot)]
        for r, t in reads:
            systems.setdefault(r or "source", set()).add(t)
        where = ", ".join(f"the {r or 'source'} ({t})" for r, t in reads)
        running.append(f"{slot.step} ({where})" if where else f"{slot.step} (Datawrap's own work)")
    if len(systems) == 1:
        role, targets = next(iter(systems.items()))
        subject = f"{role} unreachable/slow: {', '.join(sorted(targets))}"
        return (
            f"{subject} did not answer within {waited}. Still running: "
            + "; ".join(running)
            + ". Check the host and port, the firewall or VPN, and that the "
            "database is healthy, then try again."
        )
    return (
        f"{tool} did not finish within {waited}. Still running: "
        + "; ".join(running)
        + ". One of these systems is slow or unreachable. Check the hosts and "
        "ports, the firewall or VPN, and that each system is healthy and its "
        "warehouse or server is running, then try again."
    )


def run_with_deadline(
    tool: str,
    fn: Callable[[], Any],
    on_timeout: Callable[[str], Any],
    *,
    seconds: float | None = None,
) -> Any:
    """Run ``fn`` on the connector executor; return its value or ``on_timeout(message)``.

    The deadline, a workspace already at its share of calls, and a stuck worker
    that is still being counted all answer through ``on_timeout`` with a message
    that names what was waiting.
    """
    from services.connector_executor import (
        ConnectorCallTimeout,
        ConnectorCapacityExceeded,
        get_executor,
    )
    from services.workspace_filter import current_workspace_stamp

    from services import statement_budget
    from services.endpoint_session import endpoint_session_scope

    statement_budget.install()
    limit = deadline_seconds(tool) if seconds is None else seconds
    progress = _Progress(limit=limit, tool=tool)

    def work() -> Any:
        # ``_progress`` is set on the worker's copy of the caller's context, so
        # only this call sees it. Its clock started at submit, like the
        # executor's own deadline.
        _progress.set(progress)
        # One session per endpoint for the whole call, whatever the engine.
        with endpoint_session_scope():
            return fn()

    from services.connector_lane import tenant_key_now

    workspace = current_workspace_stamp(for_write=False)
    try:
        return get_executor().run(
            tool,
            work,
            workspace=workspace,
            # Its pressure share is the organization's, as on the lane (D321 r5).
            tenant=tenant_key_now(workspace),
            seconds=limit,
            describe_timeout=lambda: _timeout_message(tool, limit, progress),
            label=lambda: stuck_label(tool, progress),
            # The worker that outlives the deadline is blocked in a driver:
            # end its I/O so it returns and frees its pool worker (D281).
            interrupt=lambda: interrupt_connections(progress),
        )
    except (ConnectorCallTimeout, ConnectorCapacityExceeded) as exc:
        return on_timeout(str(exc))


async def run_off_event_loop(
    tool: str,
    fn: Callable[[], Any],
    on_timeout: Callable[[str], Any],
    *,
    seconds: float | None = None,
) -> Any:
    """:func:`run_with_deadline` for an ``async`` route.

    A connector call made straight from an ``async def`` route runs on the
    event loop: against a host that accepts the connection and never answers
    (python-oracledb has no handshake timeout) the loop stopped, and with it
    every ``/api/v1`` route, ``/api/v1/health`` and MCP included, until the far
    end closed (D321). The call runs on the connector executor under its
    deadline; the loop only awaits a thread that the deadline bounds. That
    waiting thread comes from the connector lane, not the default executor
    every other route offloads to: waits on dead hosts used to take those
    threads and stall ``/api/v1/jobs`` for the length of the deadline. A full
    lane is answered at once: ``503`` ``CONNECTOR_LANE_BUSY`` with
    ``Retry-After``, nothing started (D321).
    """
    from services.call_lanes import LaneFull, run_in_lane_or_refuse
    from services.connector_lane import RETRY_AFTER_SECONDS, ConnectorLaneBusy

    try:
        return await run_in_lane_or_refuse(
            "connector", run_with_deadline, tool, fn, on_timeout, seconds=seconds
        )
    except LaneFull:
        raise ConnectorLaneBusy(
            f"{tool} was not started: every thread that waits on connected systems "
            "is taken on this server. Nothing reached your system. Try again shortly.",
            scope="server",
            retry_after=RETRY_AFTER_SECONDS,
        ) from None


@dataclass
class Step:
    """One independent probe for :func:`parallel_steps`."""

    label: str
    fn: Callable[[], Any]
    conn: Any = None
    role: str = ""


@dataclass
class StepResult:
    value: Any = None
    error: BaseException | None = None
    #: The step had not finished when its budget ran out.
    timed_out: bool = False
    seconds: float = 0.0


def _run_step(step: Step) -> StepResult:
    started = time.monotonic()
    note_step(step.label, step.conn, role=step.role)
    try:
        return StepResult(value=step.fn(), seconds=time.monotonic() - started)
    except BaseException as exc:  # noqa: BLE001 - handed back to the caller
        return StepResult(error=exc, seconds=time.monotonic() - started)
    finally:
        _clear_step()


def parallel_steps(
    steps: Sequence[Step],
    *,
    seconds: float | None = None,
    bound_each: bool = False,
) -> list[StepResult]:
    """Run independent probes at once on the connector executor.

    A plan read the destination, then the source, then sampled, then probed the
    destination again and counted the source: every wait stacked, so a slow
    Snowflake login plus a big PostgreSQL table outlasted the deadline even
    though no single read did (D187). Steps that do not depend on each other
    now overlap; the call costs its slowest probe, not their sum.

    The calling thread runs steps itself and takes back any step no worker has
    started yet, so a saturated pool degrades to the old serial order instead
    of deadlocking. ``seconds`` bounds the whole group (default: the tool's
    remaining budget); a step still running then is ``timed_out`` and its
    statements are cancelled by their own server-side timeout. Outside a tool
    call the steps simply run in order.

    ``bound_each=True`` runs every step under ``seconds`` as its own step
    budget too (its statements carry it), for optional probes.
    """
    if not steps:
        return []
    progress = _progress.get()
    if progress is None:
        return [_run_step(step) for step in steps]
    from services.connector_executor import get_executor

    left = remaining_seconds()
    budget = left if seconds is None else (seconds if left is None else min(seconds, left))
    deadline = time.monotonic() + max(0.0, budget or 0.0)
    if bound_each:
        steps = [
            Step(st.label, _under_step_deadline(st.fn, deadline), st.conn, st.role)
            for st in steps
        ]
    if len(steps) == 1:
        return [_run_step(steps[0])]
    pool = get_executor()
    # The caller's own step is put back once the group is done.
    with progress.lock:
        own = progress.slots.get(threading.get_ident())
    futures: list[concurrent.futures.Future | None] = [None] * len(steps)
    results: list[StepResult | None] = [None] * len(steps)
    threads: list[dict[str, int]] = [{} for _ in steps]
    for index, step in enumerate(steps[1:], start=1):
        futures[index] = pool.spawn(
            f"step:{step.label}",
            _on_recorded_thread(lambda s=step: _run_step(s), threads[index]),
            label=lambda s=step: _step_label(s),
        )
    try:
        results[0] = _run_step(steps[0])
        for index in range(1, len(steps)):
            future = futures[index]
            assert future is not None
            if future.cancel():
                # Nobody picked it up: run it here rather than wait for a worker.
                results[index] = _run_step(steps[index])
                continue
            try:
                results[index] = future.result(timeout=max(0.0, deadline - time.monotonic()))
            except concurrent.futures.TimeoutError:
                results[index] = StepResult(timed_out=True, seconds=budget or 0.0)
                _abandon_step(pool, future, progress, threads[index])
    finally:
        with progress.lock:
            if own is not None:
                progress.slots[threading.get_ident()] = own
            else:
                progress.slots.pop(threading.get_ident(), None)
    return [r if r is not None else StepResult(timed_out=True) for r in results]


def _on_recorded_thread(fn: Callable[[], Any], cell: dict[str, int]) -> Callable[[], Any]:
    """Run ``fn`` and record the worker thread it ran on in ``cell``."""

    def run() -> Any:
        thread = threading.get_ident()
        cell["thread"] = thread
        try:
            return fn()
        finally:
            # This pool thread may serve another probe of the same call next:
            # an interrupt meant for this probe must not follow it there.
            progress = _progress.get()
            if progress is not None:
                with progress.lock:
                    progress.interrupted_threads.discard(thread)
                    progress.connections.pop(thread, None)

    return run


def _step_label(step: Step) -> str:
    target = describe_target(step.conn) if step.conn is not None else ""
    where = f" ({step.role or 'source'} {target})" if target else ""
    return f"{step.label}{where}"


def _abandon_step(
    pool: Any,
    future: concurrent.futures.Future,
    progress: _Progress,
    cell: dict[str, int],
) -> None:
    """A probe that outlived its budget: count it stuck and end its I/O.

    Only that probe's own connections are interrupted; the call that started
    it goes on with a partial answer on its other connections.
    """
    thread = cell.get("thread")
    pool.abandon(
        future,
        interrupt=(
            (lambda: interrupt_connections(progress, thread)) if thread is not None else None
        ),
    )


def _under_step_deadline(fn: Callable[[], Any], deadline: float) -> Callable[[], Any]:
    def run() -> Any:
        token = _step_deadline.set(deadline)
        try:
            return fn()
        finally:
            _step_deadline.reset(token)

    return run


def bounded_step(
    label: str,
    fn: Callable[[], Any],
    *,
    seconds: float,
    conn: Any = None,
    role: str = "",
) -> StepResult:
    """Run one optional step under its own budget, inside the tool's.

    A slow optional step (an exact COUNT(*) on a big table, a uniqueness scan)
    used to spend the whole tool deadline and kill the call. Here it gets
    ``seconds`` at most (never past the tool's deadline less the answer
    reserve); its statements carry that budget as their server-side timeout,
    and the caller gets ``timed_out=True`` to answer with a labelled partial
    result instead of failing. Outside a tool call it runs unbounded, as before.
    """
    if _progress.get() is None:
        return _run_step(Step(label, fn, conn, role))
    budget = step_seconds(seconds)
    if budget <= 0:
        return StepResult(timed_out=True)
    from services.connector_executor import get_executor

    def inner() -> StepResult:
        token = _step_deadline.set(time.monotonic() + budget)
        try:
            return _run_step(Step(label, fn, conn, role))
        finally:
            _step_deadline.reset(token)

    cell: dict[str, int] = {}
    pool = get_executor()
    future = pool.spawn(
        f"step:{label}",
        _on_recorded_thread(inner, cell),
        label=lambda: _step_label(Step(label, fn, conn, role)),
    )
    started_by = time.monotonic() + 0.25
    while not (future.running() or future.done()) and time.monotonic() < started_by:
        time.sleep(0.005)
    if future.cancel():
        # No worker picked it up: run it here, still under the step budget
        # (its statements carry it).
        return inner()
    try:
        return future.result(timeout=budget)
    except concurrent.futures.TimeoutError:
        progress = _progress.get()
        if progress is not None:
            _abandon_step(pool, future, progress, cell)
        return StepResult(timed_out=True, seconds=budget)


#: Validate outside a tool call (Studio REST, engine Execute preflight). Same
#: default as the interactive reads/probes an operator waits on (D181); it is
#: that existing budget, not a new or larger one.
PREFLIGHT_DEADLINE_ENV = "DATAFLOW_PREFLIGHT_DEADLINE_SECONDS"


def preflight_deadline_seconds() -> float:
    return _seconds_from_env(PREFLIGHT_DEADLINE_ENV, DEFAULT_QUERY_DEADLINE_SECONDS)


#: ``POST /transfer/introspect``: a Snowflake warehouse's cold start takes one
#: to two minutes, and the web waits 180 s; the server answers first (D321 r2).
DEFAULT_INTROSPECT_DEADLINE_SECONDS = 150.0
#: ``POST /connectors/saved/{id}/test``: the web gives up at 60 s, so the
#: server's "did not answer" (naming the host) arrives before that (D321 r2).
DEFAULT_SAVED_TEST_DEADLINE_SECONDS = 50.0


def introspect_deadline_seconds() -> float:
    """``DATAFLOW_INTROSPECT_DEADLINE_SECONDS`` (default 150)."""
    return _seconds_from_env("INTROSPECT_DEADLINE_SECONDS", DEFAULT_INTROSPECT_DEADLINE_SECONDS)


def saved_test_deadline_seconds() -> float:
    """``DATAFLOW_SAVED_TEST_DEADLINE_SECONDS`` (default 50)."""
    return _seconds_from_env("SAVED_TEST_DEADLINE_SECONDS", DEFAULT_SAVED_TEST_DEADLINE_SECONDS)


@contextlib.contextmanager
def deadline_scope(seconds: float, progress: _Progress | None = None):
    """Bind a wall-clock budget to blocking work on this thread.

    Outside a tool call ``remaining_seconds`` was ``None``, so neither
    :func:`bounded_step` nor the statement budget applied: a REST or engine
    preflight ran every catalog statement unbounded and hung on a server with
    thousands of schemas (QA round 11, Ensembl). Inside the scope both apply,
    and pooled sessions carry ``statement_timeout`` / ``MAX_EXECUTION_TIME``.
    An enclosing tool deadline is tighter and is kept.
    """
    from services import statement_budget

    statement_budget.install()
    if _progress.get() is not None:
        yield _progress.get()
        return
    bound = progress or _Progress(limit=seconds)
    token = _progress.set(bound)
    try:
        yield bound
    finally:
        _progress.reset(token)


def without_deadline(rows: Any) -> Any:
    """Iterate ``rows`` with the deadline lifted for each fetch.

    The pre-write population walk is not a catalog probe: a transfer job keeps
    its long socket timeouts for it, as before the preflight deadline existed.
    Set and reset inside one resume, so nothing leaks into the caller.
    """
    if rows is None:
        return None
    iterator = iter(rows)

    def _gen() -> Any:
        while True:
            token = _progress.set(None)
            try:
                item = next(iterator)
            except StopIteration:
                return
            finally:
                _progress.reset(token)
            yield item

    return _gen()


def deadline_timeout_message(tool: str, seconds: float, progress: _Progress) -> str:
    """The operator-facing message naming what was still waiting at the deadline."""
    return _timeout_message(tool, seconds, progress)


@contextlib.contextmanager
def deadline_context_for_tests(seconds: float):
    """Bind a tool budget to the current thread (tests and scripts only)."""
    token = _progress.set(_Progress(limit=seconds))
    try:
        yield
    finally:
        _progress.reset(token)
