"""D422 follow-up review: the CDC save guard is bounded, off the lock and the loop, and
refuses only what the source server itself reports.

The first guard (500e790a5) asked the plan's g9c gate inside the schedule
store's process-wide lock, on the event loop of the async handlers, read a
refused login or an unreachable host as "change log is off", skipped the
probe when no key was declared, turned a failed thread start into a 500,
probed twice on a Studio replay, and left probe threads behind after a
timeout. Each test below is one of those findings.
"""

from __future__ import annotations

import asyncio
import socket
import threading
import time

import pytest

from tests.test_d422_schedule_save_enforces_plan_blockers import _blocked, _client, _world
from tests.test_d422c_schedule_save_enforces_cdc_log_capture import (
    MY,
    SignedIn,
    _cdc_body,
    _connector,
    _mysql_log_bin,
    _sqlserver,
)

SECRET = "Rev-Sux-S3cret-Pw-9917"


def _ms(name: str):
    return _connector(name, "sqlserver", {"host": "127.0.0.1", "port": 1433, "database": "qa",
                                          "username": "sa", "password": SECRET})


def _slow_sqlserver(monkeypatch, *, native, seconds):
    """A healthy SQL Server that takes ``seconds`` to answer the capture probe."""
    from connectors import sqlserver_cdc_native

    _sqlserver(monkeypatch, native=native)

    def _is_available(self):
        time.sleep(seconds)
        return native

    monkeypatch.setattr(sqlserver_cdc_native.SqlServerNativeCdc, "is_available", _is_available)


def test_patch_route_edit_does_not_hold_the_store_lock_during_the_probe(tmp_path, monkeypatch):
    _, dst, _ = _world(tmp_path, monkeypatch)
    ms = _ms("REV MS LOCK")
    client = _client()
    _sqlserver(monkeypatch, native=True)
    created = client.post("/schedules/", json=_cdc_body(ms, dst, "lock_cdc"))
    assert created.status_code == 201, created.text
    sid = created.json()["id"]
    _slow_sqlserver(monkeypatch, native=True, seconds=3.0)
    from services import schedule_store

    waited: list[float] = []

    def _other_writer():
        time.sleep(0.5)
        t0 = time.monotonic()
        with schedule_store._CLAIM_LOCK:  # what the beat's claim and a run's finish take
            waited.append(time.monotonic() - t0)

    other = threading.Thread(target=_other_writer)
    other.start()
    resp = client.patch(f"/schedules/{sid}", json={"source_table": "d422c_src2"})
    other.join()
    assert resp.status_code == 200, resp.text
    assert waited and waited[0] < 1.0, f"the store lock blocked other writers for {waited[0]:.1f}s"


def test_cdc_save_probe_does_not_block_the_event_loop(tmp_path, monkeypatch):
    import httpx
    from fastapi import FastAPI

    from services.api_errors import ApiError, api_error_handler
    from src.routers.schedules_router import router

    _, dst, _ = _world(tmp_path, monkeypatch)
    ms = _ms("REV MS LOOP")
    _slow_sqlserver(monkeypatch, native=True, seconds=3.0)
    app = FastAPI()
    app.add_exception_handler(ApiError, api_error_handler)
    app.include_router(router)

    @app.get("/ping")
    async def ping():
        return {"ok": True}

    async def main():
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as ac:
            async def save():
                return await ac.post("/schedules/", json=_cdc_body(ms, dst, "loop_cdc"))

            async def probe():
                worst = 0.0
                for _ in range(20):
                    t0 = time.monotonic()
                    await asyncio.sleep(0.2)
                    await ac.get("/ping")
                    worst = max(worst, time.monotonic() - t0 - 0.2)
                return worst

            return await asyncio.gather(save(), probe())

    saved, worst = asyncio.run(main())
    assert saved.status_code == 201, saved.text
    assert worst < 1.0, f"an unrelated request waited {worst:.1f}s behind the CDC probe"


def test_pool_that_cannot_start_the_probe_is_undecided_not_a_crash(tmp_path, monkeypatch):
    from services.connector_executor import ConnectorExecutor

    _, dst, _ = _world(tmp_path, monkeypatch)
    ms = _ms("REV MS THREADS")
    _sqlserver(monkeypatch, native=False)
    real_run = ConnectorExecutor.run

    def _run(self, tool, fn, **kwargs):
        if tool == "schedule_cdc_log_probe":
            raise RuntimeError("can't start new thread")
        return real_run(self, tool, fn, **kwargs)

    monkeypatch.setattr(ConnectorExecutor, "run", _run)
    client = _client()
    client.raise_server_exceptions = False
    resp = client.post("/schedules/", json=_cdc_body(ms, dst, "thr_cdc"))
    assert resp.status_code == 201, resp.text


def test_sqlserver_login_failure_is_not_refused_as_change_log_off(tmp_path, monkeypatch):
    import pymssql

    from connectors import sqlserver_cdc_native, sqlserver_change_stream
    from services import schedule_source_probe

    _, dst, _ = _world(tmp_path, monkeypatch)
    ms = _ms("REV MS LOGIN")
    refused = pymssql.OperationalError(
        18456, b"Login failed for user 'sa'.DB-Lib error message 20018, severity 14:\n"
        b"General SQL Server error: Check messages from the SQL Server\n")

    # The run's own readers, unstubbed: each meets the refused login.
    def _login_fails(self):
        raise refused

    monkeypatch.setattr(sqlserver_cdc_native.SqlServerNativeCdc, "_conn", _login_fails)
    monkeypatch.setattr(sqlserver_change_stream.SqlServerChangeTrackingCdc, "_conn", _login_fails)
    monkeypatch.setattr(schedule_source_probe, "_bounded_exists", lambda *a, **k: None)
    resp = _client().post("/schedules/", json=_cdc_body(ms, dst, "login_cdc"))
    assert resp.status_code == 201, resp.text
    assert SECRET not in resp.text


def test_unreachable_mariadb_source_is_a_condition_of_the_moment(tmp_path, monkeypatch):
    _, dst, _ = _world(tmp_path, monkeypatch)
    down = _connector("REV MY DOWN", "mariadb", {**MY, "port": 1, "ssl": False})
    resp = _client().post("/schedules/", json=_cdc_body(down, dst, "mydown_cdc"))
    assert resp.status_code == 201, resp.text


def test_wrong_password_mariadb_source_never_echoes_the_secret(tmp_path, monkeypatch):
    if _mysql_log_bin() == "":
        pytest.skip("needs a local MariaDB/MySQL")
    _, dst, _ = _world(tmp_path, monkeypatch)
    bad = _connector("REV MY BADPW", "mariadb", {**MY, "password": SECRET, "ssl": False})
    resp = _client().post("/schedules/", json=_cdc_body(bad, dst, "mybad_cdc"))
    assert SECRET not in resp.text
    assert resp.status_code == 201, resp.text


def test_probe_past_the_bound_saves_within_the_bound(tmp_path, monkeypatch):
    from services import schedule_cdc_log_guard

    _, dst, _ = _world(tmp_path, monkeypatch)
    monkeypatch.setattr(schedule_cdc_log_guard, "PROBE_SECONDS", 2.0)
    ms = _ms("REV MS SLOW")
    _slow_sqlserver(monkeypatch, native=False, seconds=4.0)
    t0 = time.monotonic()
    resp = _client().post("/schedules/", json=_cdc_body(ms, dst, "slow_cdc"))
    assert resp.status_code == 201, resp.text
    assert time.monotonic() - t0 < 3.5


def _silent_listener():
    """A host that accepts the connection and never says a word."""
    server = socket.socket()
    server.bind(("127.0.0.1", 0))
    server.listen(16)
    held: list[socket.socket] = []
    stop = threading.Event()

    def _accept():
        server.settimeout(0.2)
        while not stop.is_set():
            try:
                held.append(server.accept()[0])
            except OSError:
                continue

    threading.Thread(target=_accept, daemon=True).start()

    def _still_open() -> int:
        """Connections a client still holds (one that hung up reads EOF)."""
        count = 0
        for conn in held:
            conn.setblocking(False)
            try:
                if conn.recv(1):
                    count += 1
            except BlockingIOError:
                count += 1
            except OSError:
                continue
        return count

    def _close():
        stop.set()
        for conn in held:
            conn.close()
        server.close()

    return server.getsockname()[1], _still_open, _close


def test_repeated_timeouts_on_a_silent_source_leave_no_probe_running(tmp_path, monkeypatch):
    """The driver dials under the probe's deadline: a silent host ends each probe by itself.

    The first guard joined its thread for the budget and walked away; the
    reader kept dialling for its own 10-15s connect wait, so every timed-out
    save left a thread and a socket behind.
    """
    from services import schedule_cdc_log_guard, schedule_source_probe

    _, dst, _ = _world(tmp_path, monkeypatch)
    monkeypatch.setattr(schedule_cdc_log_guard, "PROBE_SECONDS", 2.0)
    monkeypatch.setattr(schedule_source_probe, "_bounded_exists", lambda *a, **k: True)
    port, still_open, close = _silent_listener()
    try:
        silent = _connector("REV MY SILENT", "mariadb", {**MY, "port": port, "ssl": False})
        client = _client()
        for i in range(3):
            t0 = time.monotonic()
            resp = client.post("/schedules/", json=_cdc_body(silent, dst, f"silent_{i}"))
            assert resp.status_code == 201, resp.text
            assert time.monotonic() - t0 < 4.0
        deadline = time.monotonic() + 4.0
        while still_open() and time.monotonic() < deadline:
            time.sleep(0.2)
        assert still_open() == 0, "probes still hold connections to the silent source"
        alive = [t for t in threading.enumerate() if t.name == "schedule-cdc-log-probe"]
        assert not alive
    finally:
        close()


def test_replay_create_probes_the_source_once(tmp_path, monkeypatch):
    from services import schedule_cdc_log_guard as guard

    _, dst, _ = _world(tmp_path, monkeypatch)
    ms = _ms("REV MS REPLAY")
    _sqlserver(monkeypatch, native=True)
    client = _client()
    first = client.post("/schedules/", json=_cdc_body(ms, dst, "rep_cdc", enabled=False))
    assert first.status_code == 201, first.text
    calls = []
    real = guard._blocking_gate
    monkeypatch.setattr(guard, "_blocking_gate", lambda *a, **k: calls.append(1) or real(*a, **k))
    body = _cdc_body(ms, dst, "rep_cdc", replay_schedule_id=first.json()["id"])
    resp = client.post("/schedules/", json=body)
    assert resp.status_code == 201, resp.text
    assert resp.json()["id"] == first.json()["id"]
    assert len(calls) == 1, f"{len(calls)} source probes for one save"


def test_sqlserver_cdc_off_without_declared_key(tmp_path, monkeypatch):
    """No declared key: the plan's catalog key is read and the gate still refuses (M3)."""
    from src.transfer import endpoint_intelligence

    _, dst, _ = _world(tmp_path, monkeypatch)
    ms = _connector("REV MS NOKEY", "sqlserver", {"host": "127.0.0.1", "port": 1433,
                                                 "database": "qa", "username": "sa",
                                                 "password": "x"})
    _sqlserver(monkeypatch, native=False)
    monkeypatch.setattr(endpoint_intelligence, "introspect_endpoint",
                        lambda endpoint, *a, **k: {"columns": [{"name": "id"}, {"name": "name"}],
                                                   "primary_key_columns": ["id"]})
    body = _cdc_body(ms, dst, "nokey_cdc")
    body.pop("primary_key")
    err = _blocked(_client().post("/schedules/", json=body), "g9c_cdc_log_capture")
    assert "change log is off" in err["message"], err["message"]


def test_sqlserver_refusal_needs_the_server_to_answer_signed_in(tmp_path, monkeypatch):
    """The same "off" answer with no signed-in session is undecided, and saves."""
    _, dst, _ = _world(tmp_path, monkeypatch)
    ms = _ms("REV MS NOSESSION")
    _sqlserver(monkeypatch, native=False, session=ConnectionRefusedError(111, "refused"))
    resp = _client().post("/schedules/", json=_cdc_body(ms, dst, "nosession_cdc"))
    assert resp.status_code == 201, resp.text
    _sqlserver(monkeypatch, native=False, session=SignedIn)
    _blocked(_client().post("/schedules/", json=_cdc_body(ms, dst, "session_cdc")),
             "g9c_cdc_log_capture")


def test_refusal_text_carries_no_client_host_or_driver_dump(tmp_path, monkeypatch):
    from services import schedule_cdc_log_guard as guard

    _, dst, _ = _world(tmp_path, monkeypatch)
    ms = _ms("REV MS TEXT")
    raw = ("mysql change log is off: Access denied for user 'dataflow'@'172.17.0.1' "
           "(using password: YES) on mysql://dataflow:pw@db.internal.example:3306/qa "
           "[SQL: SHOW VARIABLES] (Background on this error at: https://sqlalche.me/e/20/e3q8)")
    monkeypatch.setattr(guard, "_bounded_gate", lambda *a, **k: {"message": raw})
    message, gate_id = guard.schedule_cdc_log_capture_refusal(_cdc_body(ms, dst, "text_cdc"))
    assert gate_id == "g9c_cdc_log_capture"
    assert message.startswith("mysql change log is off")
    for leaked in ("172.17.0.1", "db.internal.example", "pw@", "[SQL:", "sqlalche.me"):
        assert leaked not in message, message
