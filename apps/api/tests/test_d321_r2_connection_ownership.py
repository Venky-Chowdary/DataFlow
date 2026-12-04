"""D321 round 2 (HIGH): a call's deadline must never shut a connection another consumer holds.

``statement_budget._on_checkin`` left a pooled connection registered to the
tool call that used it last, and ``_on_checkout`` returned early outside a
tool call. A transfer job that checked the same pooled connection out ran on
a socket still registered to a Validate that had moved on to a step that hung;
at the Validate's deadline the lane interrupted it and the job failed with
"SSL SYSCALL error: EOF detected" (review, live PG :5432 through
``generic_sql._engine``). The MCP ``run_with_deadline`` path had the same
hazard. Ownership now ends at checkin: a call interrupts only what it holds.

The live tests share one engine between a lane call and a "job" thread (no
tool call, no deadline scope), exactly as the product's engine cache does.
They read ``pg_backend_pid()`` and sleep; they touch no table.
"""

from __future__ import annotations

import asyncio
import os
import threading
import time

import pytest

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")

sa = pytest.importorskip("sqlalchemy")


def _pg_cfg() -> dict:
    from conftest import pg_test_cfg

    return {"type": "postgresql", **pg_test_cfg(), "ssl": False}


@pytest.fixture
def live_pg():
    psycopg2 = pytest.importorskip("psycopg2")
    cfg = _pg_cfg()
    try:
        psycopg2.connect(
            host=cfg["host"], port=cfg["port"], dbname=cfg["database"],
            user=cfg["username"], password=cfg["password"], connect_timeout=3,
        ).close()
    except Exception as exc:  # noqa: BLE001
        pytest.skip(f"live PostgreSQL not available: {type(exc).__name__}")
    from services import statement_budget

    statement_budget.install()
    return cfg


def _job(engine, handed: threading.Event, out: dict) -> None:
    """A transfer job: no tool call; checks out the pooled connection, runs 3 s."""
    handed.wait(10)
    started = time.monotonic()
    try:
        with engine.connect() as conn:
            out["pid"] = conn.execute(sa.text("select pg_backend_pid()")).scalar()
            conn.execute(sa.text("select pg_sleep(3)"))
        out["ok"] = True
    except Exception as exc:  # noqa: BLE001
        out["err"] = f"{type(exc).__name__}: {str(exc).splitlines()[0]}"
    out["seconds"] = round(time.monotonic() - started, 2)


def _call_body(engine, handed: threading.Event, gate: threading.Event, out: dict):
    """Step 1 reads on the shared engine and checks in; step 2 hangs past the deadline."""

    def body():
        with engine.connect() as conn:
            out["pid"] = conn.execute(sa.text("select pg_backend_pid()")).scalar()
        handed.set()
        gate.wait(8)
        return "late"

    return body


def _run_pair(engine, run_call) -> tuple[dict, dict, object]:
    handed, gate = threading.Event(), threading.Event()
    call_out: dict = {}
    job_out: dict = {}
    job = threading.Thread(target=_job, args=(engine, handed, job_out))
    job.start()
    try:
        answer = run_call(_call_body(engine, handed, gate, call_out))
        job.join(15)
    finally:
        gate.set()
    return call_out, job_out, answer


def test_a_lane_deadline_never_shuts_the_connection_a_job_checked_out(live_pg):
    from connectors.generic_sql import _engine
    from services import connector_lane

    connector_lane.reset_for_tests()
    engine = _engine(live_pg)  # the product's cached engine, shared by job and call
    engine.dispose()  # one fresh pooled connection: the job gets the call's
    try:
        call_out, job_out, answer = _run_pair(
            engine,
            lambda body: asyncio.run(
                connector_lane.run_connector_route(
                    "preflight", body, seconds=1.0, on_timeout=lambda _m: "deadline",
                    what="Validate",
                )
            ),
        )
    finally:
        connector_lane.reset_for_tests()
    print(f"\nD321r2[lane] answer={answer} call={call_out} job={job_out}")
    assert answer == "deadline"
    assert job_out.get("pid") == call_out.get("pid"), (call_out, job_out)  # same pooled session
    assert job_out.get("ok") is True, ("the call's deadline shut the job's connection", job_out)


def test_an_mcp_tool_deadline_never_shuts_the_connection_a_job_checked_out(live_pg):
    from services import connector_executor
    from src.ai.copilot.tool_deadline import run_with_deadline

    connector_executor.reset_for_tests()
    engine = sa.create_engine(
        sa.URL.create(
            "postgresql+psycopg2", username=live_pg["username"], password=live_pg["password"],
            host=live_pg["host"], port=live_pg["port"], database=live_pg["database"],
        ),
        pool_size=1, max_overflow=0, pool_pre_ping=True,
    )
    try:
        call_out, job_out, answer = _run_pair(
            engine,
            lambda body: run_with_deadline(
                "sample_connector_object", body, lambda _m: "deadline", seconds=1.0
            ),
        )
    finally:
        engine.dispose()
        connector_executor.reset_for_tests()
    print(f"\nD321r2[mcp] answer={answer} call={call_out} job={job_out}")
    assert answer == "deadline"
    assert job_out.get("pid") == call_out.get("pid"), (call_out, job_out)
    assert job_out.get("ok") is True, ("the tool's deadline shut the job's connection", job_out)


# -- ownership, unit level (SQLite: no server needed) -------------------------


def test_ownership_ends_at_checkin_and_follows_the_thread_that_pings(tmp_path):
    from services import statement_budget
    from src.ai.copilot import tool_deadline as td

    statement_budget.install()
    engine = sa.create_engine(f"sqlite:///{tmp_path / 'p.db'}", pool_pre_ping=True, pool_size=1)
    owners = td._owners
    call = td._Progress(limit=30)
    other = td._Progress(limit=30)
    try:
        token = td._progress.set(call)
        try:
            with engine.connect() as conn:
                conn.execute(sa.text("SELECT 1"))
                raw = conn.connection.dbapi_connection
                assert owners.get(id(raw)) is call, "held inside the call: interruptible"
        finally:
            td._progress.reset(token)
        # Back in the pool: nobody's. The call's deadline cannot reach it.
        assert owners.get(id(raw)) is None, "a checked-in connection stayed registered"
        td.interrupt_connections(call)
        # Another call's pre-ping (before the checkout event) claims it.
        token = td._progress.set(other)
        try:
            with engine.connect() as conn:
                assert conn.connection.dbapi_connection is raw
                assert owners.get(id(raw)) is other
        finally:
            td._progress.reset(token)
        # A job (no tool call) holds it: no call owns it while it runs.
        with engine.connect() as conn:
            conn.execute(sa.text("SELECT 1"))
            assert owners.get(id(raw)) is None
        td.interrupt_connections(other)
        with engine.connect() as conn:
            assert conn.execute(sa.text("SELECT 1")).scalar() == 1
    finally:
        engine.dispose()


def test_a_pre_ping_inside_a_call_is_interruptible_by_that_call(tmp_path, monkeypatch):
    """D281 kept: the ping on a pooled socket is registered to the pinging call."""
    from services import statement_budget
    from src.ai.copilot import tool_deadline as td

    statement_budget.install()
    engine = sa.create_engine(f"sqlite:///{tmp_path / 'q.db'}", pool_pre_ping=True, pool_size=1)
    seen: list = []
    real_ping = type(engine.dialect).do_ping

    def spy(self, dbapi_connection):
        seen.append(td._owners.get(id(dbapi_connection)))
        return real_ping(self, dbapi_connection)

    # Patched before the first connect: the claim wrapper wraps the spy.
    monkeypatch.setattr(type(engine.dialect), "do_ping", spy)
    call = td._Progress(limit=30)
    try:
        with engine.connect() as conn:  # fresh connection: no ping
            conn.execute(sa.text("SELECT 1"))
        token = td._progress.set(call)
        try:
            with engine.connect() as conn:  # pooled: pinged inside the call
                conn.execute(sa.text("SELECT 1"))
        finally:
            td._progress.reset(token)
    finally:
        engine.dispose()
    assert seen and seen[-1] is call, ("the pre-ping ran on a connection no call holds", seen)
