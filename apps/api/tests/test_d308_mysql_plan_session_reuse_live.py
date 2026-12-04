"""D308 — a MySQL-source plan reuses its sessions and logs in cheaply (live MariaDB).

QA: a MySQL-source plan opened 23-27 fresh MySQL connections in 45 s, and
``test_connector`` took 23 s for MySQL against 3-5 s for PostgreSQL and SQL
Server.

Measured on 194281a86 (local MariaDB 10.11 -> PostgreSQL, 30-row table, and
the same plans through a proxy adding 100 ms each way):

* one plan: 4 MySQL logins and 162 MySQL commands, 86 of them session setup
  (``apply_mysql_session_guards`` sent 15 statements per login); the source
  table was introspected 3 times because the introspection memo keyed on
  ``introspect_purpose`` / ``reader_cfg`` that no SQL catalog reads; the
  sample and population-fit reads (purpose ``read``) opened fresh logins
  outside the plan's shared endpoint session.
  Through the tunnel: 39.7 s, 6 logins, 184 requests (incremental_append
  41.3 s); ``test_connector`` 20 requests, 3.9 s (PostgreSQL 16, 2.9 s).
* MariaDB has no ``MAX_EXECUTION_TIME``: the statement budget a tool call puts
  on pooled sessions failed there, so MariaDB statements ran unbounded.

After: one plan 2 logins and 67 commands (the second login is the
process-wide SQLAlchemy pool, reused by the next plan); through the tunnel
15.9 s, 2 logins, 66 requests (incremental_append 17.6 s); ``test_connector``
10 requests, 1.9 s. The login sets every guard with one state read and one
``SET``; ``read`` borrows the plan's endpoint session; the memo keys on what
can change the answer; MariaDB sessions get ``max_statement_time``.
"""

from __future__ import annotations

import collections
import time
import uuid
from typing import Any

import pytest


def _maria() -> dict[str, Any]:
    from tests.helpers.live_env import mysql_creds, mysql_up

    if not mysql_up():
        pytest.skip("MariaDB/MySQL is not reachable")
    c = mysql_creds()
    import pymysql

    conn = pymysql.connect(host=c["host"], port=int(c["port"]), user=c["username"],
                           password=c["password"], database=c["database"])
    try:
        if "mariadb" not in str(conn.get_server_info()).lower():
            pytest.skip("not MariaDB")
    finally:
        conn.close()
    return c


def _raw(c: dict[str, Any]):
    import pymysql

    return pymysql.connect(host=c["host"], port=int(c["port"]), user=c["username"],
                           password=c["password"], database=c["database"], autocommit=True)


class _Wire:
    """MySQL logins and commands, counted at the driver."""

    def __init__(self, monkeypatch) -> None:
        import pymysql

        self.logins = 0
        self.commands: list[tuple[int, str]] = []
        real_connect = pymysql.connections.Connection.connect
        real_execute = pymysql.connections.Connection._execute_command
        wire = self

        def connect(self, *a: Any, **k: Any) -> Any:
            wire.logins += 1
            return real_connect(self, *a, **k)

        def execute(self, command: int, sql: Any) -> Any:
            text = sql if isinstance(sql, str) else bytes(sql).decode("utf-8", "replace")
            wire.commands.append((id(self), " ".join(text.split())))
            return real_execute(self, command, sql)

        monkeypatch.setattr(pymysql.connections.Connection, "connect", connect)
        monkeypatch.setattr(pymysql.connections.Connection, "_execute_command", execute)

    def reset(self) -> None:
        self.logins = 0
        self.commands.clear()


# --------------------------------------------------------------------------- #
# The login: every guard in two round trips
# --------------------------------------------------------------------------- #


def test_login_guards_cost_two_round_trips_and_guard_the_session(monkeypatch):
    from connectors.write_resilience import apply_mysql_session_guards

    c = _maria()
    conn = _raw(c)
    try:
        wire = _Wire(monkeypatch)
        apply_mysql_session_guards(conn, lock_wait_seconds=37)
        sent = [s for _c, s in wire.commands]
        # Before: 15 statements (7 SETs, sql_mode read+write, 2 version reads,
        # the bulk-insert check read and its write).
        assert len(sent) <= 2, sent
        with conn.cursor() as cur:
            cur.execute(
                "SELECT @@SESSION.time_zone, @@SESSION.wait_timeout, @@SESSION.net_read_timeout, "
                "@@SESSION.lock_wait_timeout, @@SESSION.innodb_lock_wait_timeout, @@SESSION.sql_mode"
            )
            tz, wait, net, lock, innodb_lock, mode = cur.fetchone()
        assert tz in ("+00:00", "UTC"), tz
        assert int(wait) == 28800 and int(net) >= 600
        assert int(lock) == 37 and int(innodb_lock) == 37
        assert "STRICT_TRANS_TABLES" in mode or "STRICT_ALL_TABLES" in mode, mode
    finally:
        conn.close()


def test_one_set_changes_all_or_nothing_on_mariadb():
    """The fallback's premise: a refused multi-assignment SET leaves the session as it was."""
    c = _maria()
    conn = _raw(c)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT @@SESSION.wait_timeout")
            before = cur.fetchone()[0]
            with pytest.raises(Exception):
                cur.execute("SET @@SESSION.wait_timeout = %s, @@SESSION.df_no_such_variable = %s", (1234, 1))
            cur.execute("SELECT @@SESSION.wait_timeout")
            assert cur.fetchone()[0] == before
    finally:
        conn.close()


class _RefusingConn:
    """A server that refuses the batched SET: the per-statement path still guards."""

    def __init__(self) -> None:
        self.sql: list[str] = []
        self.server_version = "5.5.5-10.11.14-MariaDB"
        outer = self

        class _Cur:
            _row: Any = None

            def execute(self, sql: str, *_a: Any) -> None:
                outer.sql.append(sql)
                if sql.startswith("SET @@SESSION."):
                    raise RuntimeError("refused")
                if "@@SESSION.sql_mode, @@version" in sql:
                    self._row = ("STRICT_TRANS_TABLES", "10.11.14-MariaDB", "", 1, 1)
                elif "sql_mode" in sql:
                    self._row = ("STRICT_TRANS_TABLES",)
                elif "@@version" in sql:
                    self._row = ("10.11.14-MariaDB", "")
                elif "unique_checks" in sql:
                    self._row = (1, 1)
                else:
                    self._row = None

            def fetchone(self) -> Any:
                return self._row

            def close(self) -> None:
                pass

            def __enter__(self) -> "_Cur":
                return self

            def __exit__(self, *_a: Any) -> bool:
                return False

        self._cur = _Cur()

    def cursor(self) -> Any:
        return self._cur


def test_a_refused_batch_falls_back_to_one_statement_per_guard():
    from connectors.write_resilience import apply_mysql_session_guards

    conn = _RefusingConn()
    apply_mysql_session_guards(conn)
    singles = [s for s in conn.sql if s.startswith("SET SESSION")]
    assert any("wait_timeout" in s for s in singles), conn.sql
    assert any("time_zone" in s for s in singles), conn.sql
    assert any("lock_wait_timeout" in s for s in singles), conn.sql


# --------------------------------------------------------------------------- #
# The plan: one introspection, few logins
# --------------------------------------------------------------------------- #


def test_one_plan_asks_one_introspection_question_per_table():
    from services.introspect_memo import introspection_request_key

    plan = {"table": "t", "schema": "s", "introspect_purpose": "source", "reader_cfg": {"x": 1}}
    sample = {"table": "t", "schema": "s"}
    count = {"table": "t", "schema": "s", "introspect_purpose": "source"}
    keys = {introspection_request_key("mysql", k) for k in (plan, sample, count)}
    assert len(keys) == 1, keys
    # What can change an answer still splits the key.
    assert introspection_request_key("mysql", {**sample, "introspect_purpose": "destination"}) not in keys
    assert introspection_request_key("mongodb", plan) != introspection_request_key("mongodb", sample)


def _store(monkeypatch, tmp_path) -> None:
    from services import connector_store
    from src.ai.copilot import tools as tools_mod

    monkeypatch.setenv("DATAFLOW_CONNECTOR_STORE", str(tmp_path / "connectors.json"))
    monkeypatch.setenv("DATAFLOW_CONNECTOR_STORE_BACKEND", "file")
    monkeypatch.setenv("DATAFLOW_PILOT_ENGINE", "local")
    monkeypatch.setenv("DATAFLOW_EGRESS_ALLOWLIST", "127.0.0.0/8,::1/128,10.0.0.0/8,172.16.0.0/12,192.168.0.0/16")
    connector_store._backend_choice = None
    tools_mod._tools = None


def _pg():
    from tests.helpers.live_env import pg_creds, pg_up

    if not pg_up():
        pytest.skip("PostgreSQL is not reachable")
    return pg_creds()


@pytest.mark.parametrize("mode", ["full_refresh_overwrite", "incremental_append"])
def test_a_mysql_source_plan_logs_in_at_most_twice(monkeypatch, tmp_path, mode):
    c = _maria()
    p = _pg()
    from services import connector_executor, connector_store, engine_pool
    from src.ai.copilot.transfer_tools import plan_transfer

    table = f"d308m_{uuid.uuid4().hex[:8]}"
    conn = _raw(c)
    try:
        with conn.cursor() as cur:
            cur.execute(f"CREATE TABLE {table} (id INT PRIMARY KEY, name VARCHAR(40), amount INT, "
                        "updated_at DATETIME NOT NULL)")
            cur.executemany(f"INSERT INTO {table} VALUES (%s, %s, %s, %s)",
                            [(i, f"n{i}", i, "2026-01-01 00:00:00") for i in range(1, 31)])
        _store(monkeypatch, tmp_path)
        connector_store.create_connector({
            "name": "D308SRC", "type": "mysql", "role": "source", "host": c["host"],
            "port": int(c["port"]), "database": c["database"], "username": c["username"],
            "password": c["password"], "ssl": False, "workspace_id": "",
        })
        connector_store.create_connector({
            "name": "D308DST", "type": "postgresql", "role": "destination", "host": p["host"],
            "port": int(p["port"]), "database": p["database"], "username": p["username"],
            "password": p["password"], "schema": "public", "workspace_id": "",
        })
        connector_executor.reset_for_tests()
        engine_pool.reset_for_tests()
        wire = _Wire(monkeypatch)
        kw = {"cursor_column": "updated_at"} if mode == "incremental_append" else {}
        res = plan_transfer(source_connector_name="D308SRC", source_table=table,
                            dest_connector_name="D308DST", dest_table=f"{table}_dst",
                            sync_mode=mode, primary_key="id", **kw)
        assert res.success, res.error
        sessions = collections.Counter(cid for cid, _s in wire.commands)
        setup = [s for _c, s in wire.commands if s.startswith("SET ") or "@@" in s or "VERSION()" in s]
        detail = (wire.logins, len(sessions), len(wire.commands), len(setup))
        print(f"\n{mode}: logins={detail[0]} sessions={detail[1]} commands={detail[2]} setup={detail[3]}")
        # Before: 4 logins, 162 commands (86 of them session setup).
        assert wire.logins <= 2, detail
        assert len(sessions) <= 2, detail
        assert len(wire.commands) <= 100, detail
        assert len(setup) <= 30, (detail, setup)
    finally:
        with conn.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS {table}")
        conn.close()
        import psycopg2

        pc = psycopg2.connect(host=p["host"], port=int(p["port"]), dbname=p["database"],
                              user=p["username"], password=p["password"])
        pc.autocommit = True
        with pc.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS public."{table}_dst"')
        pc.close()


def test_mysql_test_connector_costs_what_postgresql_does(monkeypatch, tmp_path):
    c = _maria()
    from services import connector_store, engine_pool
    from src.ai.copilot.tools import get_pilot_tools

    _store(monkeypatch, tmp_path)
    saved = connector_store.create_connector({
        "name": "D308TC", "type": "mysql", "role": "source", "host": c["host"],
        "port": int(c["port"]), "database": c["database"], "username": c["username"],
        "password": c["password"], "ssl": False, "workspace_id": "",
    })
    engine_pool.reset_for_tests()
    wire = _Wire(monkeypatch)
    res = get_pilot_tools().execute("test_connector", {"connector_id": saved.id})
    assert res.success and res.output.get("ok"), (res.error, res.output)
    sent = [s for _c, s in wire.commands]
    print(f"\ntest_connector: logins={wire.logins} commands={len(sent)}")
    # Before: 18 commands (15 of them session setup) after one login; a
    # PostgreSQL test_connector is 16 requests including its login.
    assert wire.logins == 1, wire.logins
    assert len(sent) <= 10, sent


# --------------------------------------------------------------------------- #
# MariaDB statements carry the tool call's budget
# --------------------------------------------------------------------------- #


def test_a_mariadb_statement_is_stopped_at_the_tool_budget():
    c = _maria()
    import sqlalchemy as sa

    from connectors.generic_sql import _engine
    from src.ai.copilot.tool_deadline import deadline_scope

    cfg = {"type": "mysql", "host": c["host"], "port": int(c["port"]), "database": c["database"],
           "username": c["username"], "password": c["password"], "ssl": False}
    engine = _engine(cfg)
    started = time.monotonic()
    outcome: Any = None
    with deadline_scope(2.0):
        with engine.connect() as conn:
            budget = conn.execute(sa.text("SELECT @@SESSION.max_statement_time")).scalar()
            try:
                outcome = conn.execute(sa.text("SELECT SLEEP(6)")).scalar()
            except Exception as exc:  # noqa: BLE001 - the server's interruption is the point
                outcome = exc
    took = time.monotonic() - started
    assert 0 < float(budget) <= 2.0, budget
    # SLEEP answers 1 when interrupted, or the statement fails with
    # "max_statement_time exceeded"; either way it ended near the budget.
    assert took < 4.5, (took, outcome)
    with engine.connect() as conn:
        assert float(conn.execute(sa.text("SELECT @@SESSION.max_statement_time")).scalar()) == 0.0
