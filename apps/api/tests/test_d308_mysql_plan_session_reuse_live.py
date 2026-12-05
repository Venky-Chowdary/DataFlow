"""D308 — a MySQL-source plan reuses its sessions and logs in cheaply (live MySQL family).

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


def _server() -> tuple[dict[str, Any], bool]:
    """The live MySQL-family server's credentials, and whether it is MariaDB."""
    from tests.helpers.live_env import mysql_creds, mysql_up

    if not mysql_up():
        pytest.skip("MariaDB/MySQL is not reachable")
    c = mysql_creds()
    import pymysql

    conn = pymysql.connect(host=c["host"], port=int(c["port"]), user=c["username"],
                           password=c["password"], database=c["database"])
    try:
        return c, "mariadb" in str(conn.get_server_info()).lower()
    finally:
        conn.close()


def _maria() -> dict[str, Any]:
    """MariaDB-only legs: SET STATEMENT max_statement_time, the SEQUENCE engine,
    Aria, BEGIN NOT ATOMIC, ``tx_isolation`` and ``/*M! */`` comments."""
    c, is_maria = _server()
    if not is_maria:
        pytest.skip("not MariaDB")
    return c


def _mysql_family() -> dict[str, Any]:
    """Legs every MySQL-family server must pass (MySQL 8 in CI, MariaDB locally):
    session reuse, login cost, the session guards and their values."""
    return _server()[0]


#: The tool call's statement budget on MySQL 8 (``services.statement_budget``):
#: ``SET SESSION MAX_EXECUTION_TIME`` on checkout and its reset on checkin.
#: MariaDB bounds each read in-statement instead, so it sends none. The login
#: cost D308 measured is the rest.
def _login_cost(commands: list[str]) -> list[str]:
    return [s for s in commands if not s.upper().startswith("SET SESSION MAX_EXECUTION_TIME")]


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

    c = _mysql_family()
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
    c = _mysql_family()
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
        cost = _login_cost([s for _c, s in wire.commands])
        setup = [s for s in cost if s.startswith("SET ") or "@@" in s or "VERSION()" in s]
        detail = (wire.logins, len(sessions), len(cost), len(setup))
        print(f"\n{mode}: logins={detail[0]} sessions={detail[1]} commands={detail[2]} setup={detail[3]}")
        # Before: 4 logins, 162 commands (86 of them session setup).
        assert wire.logins <= 2, detail
        assert len(sessions) <= 2, detail
        assert len(cost) <= 100, detail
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
    c = _mysql_family()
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
    sent = _login_cost([s for _c, s in wire.commands])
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


# --------------------------------------------------------------------------- #
# A shared session carries nothing from one borrower to the next (review 2)
# --------------------------------------------------------------------------- #

_STATE = (
    "SELECT @@SESSION.max_statement_time, @@SESSION.sql_mode, @@SESSION.foreign_key_checks, "
    "@@SESSION.unique_checks, @@SESSION.tx_isolation, @@SESSION.autocommit, DATABASE(), "
    "@@SESSION.character_set_client, @d308_uservar, @@SESSION.time_zone"
)


def _kw(c: dict[str, Any], **over: Any) -> dict[str, Any]:
    kw = dict(host=c["host"], port=int(c["port"]), database=c["database"], username=c["username"],
              password=c["password"], connection_string="", ssl=False)
    kw.update(over)
    return kw


@pytest.mark.parametrize(
    "first,second",
    [("read", "read"), ("introspect", "read"), ("read", "introspect"), ("probe", "read"), ("ddl", "read")],
)
def test_state_left_by_one_borrower_never_reaches_the_next(monkeypatch, first, second):
    from connectors.mysql_conn import get_connection
    from services.endpoint_session import endpoint_session_scope

    c, is_maria = _server()
    # The same leaks on either server, spelled in its own variables: MariaDB's
    # max_statement_time (s) / tx_isolation, MySQL 8's max_execution_time (ms) /
    # transaction_isolation.
    budget, iso = (("max_statement_time", "0.5"), "tx_isolation") if is_maria else (
        ("max_execution_time", "500"), "transaction_isolation")
    state_sql = _STATE.replace("max_statement_time", budget[0]).replace("tx_isolation", iso)
    wire = _Wire(monkeypatch)
    with endpoint_session_scope():  # a tool call's scope: these purposes share one login
        a = get_connection(purpose=first, **_kw(c))
        with a.cursor() as cur:
            cur.execute(f"SET SESSION {budget[0]} = {budget[1]}, sql_mode = 'ANSI_QUOTES', "
                        "foreign_key_checks = 0, unique_checks = 0, "
                        f"{iso} = 'READ-UNCOMMITTED', character_set_client = 'latin1'")
            cur.execute("SET @d308_uservar = 'tenantA-secret'")
            cur.execute("CREATE TEMPORARY TABLE IF NOT EXISTS d308_tmp (x int)")
        a.close()
        b = get_connection(purpose=second, **_kw(c))
        with b.cursor() as cur:
            cur.execute(state_sql)
            state = cur.fetchone()
            try:
                cur.execute("SELECT COUNT(*) FROM d308_tmp")
                tmp = "temp table visible"
            except Exception:  # noqa: BLE001 - the expected outcome
                tmp = "temp table gone"
        b.close()
    assert wire.logins == 1, wire.logins  # still one login: the session was reset, not replaced
    assert float(state[0]) == 0.0, state
    assert "ANSI_QUOTES" not in str(state[1]) and "STRICT" in str(state[1]), state
    assert int(state[2]) == 1 and int(state[3]) == 1, state
    assert str(state[4]) != "READ-UNCOMMITTED", state
    assert str(state[7]).startswith("utf8mb4"), state
    assert state[8] is None, state
    assert str(state[9]) in ("+00:00", "UTC"), state
    assert tmp == "temp table gone"


_BYPASSES = {
    # A compound statement, not a transaction verb: it can set anything.
    "begin_not_atomic": ["BEGIN NOT ATOMIC SET @@SESSION.sql_mode = 'ANSI_QUOTES'; "
                         "SET @d308_uservar = 'bna'; END"],
    # Executable comments run on the server; they are not comments.
    "executable_comment_ctas": ["/*! CREATE TEMPORARY TABLE d308_tmp AS */ SELECT 1 AS x"],
    "executable_comment_set": ["/*M!100000 SET @d308_uservar = 'ec' */"],
    # A stored function may set user variables; LAST_INSERT_ID(n) sets the insert id.
    "stored_function": ["SELECT {fn}()"],
    "last_insert_id": ["SELECT LAST_INSERT_ID(4242)"],
    # COM_INIT_DB: PyMySQL leaves conn.db as it was.
    "select_db": "select_db",
}


@pytest.mark.parametrize("name", list(_BYPASSES))
def test_a_read_that_is_not_plain_never_hands_its_state_on(monkeypatch, name):
    """Review 3: five ways a "read" left state on the shared session."""
    from connectors.mysql_conn import get_connection
    from services.endpoint_session import endpoint_session_scope

    c = _maria()
    fn = f"d308fn_{uuid.uuid4().hex[:8]}"
    raw = _raw(c)
    try:
        with raw.cursor() as cur:
            cur.execute(f"CREATE FUNCTION {fn}() RETURNS INT NOT DETERMINISTIC NO SQL "
                        "BEGIN SET @d308_uservar = 'from-fn'; RETURN 1; END")
        wire = _Wire(monkeypatch)
        with endpoint_session_scope():
            a = get_connection(purpose="introspect", **_kw(c))
            if _BYPASSES[name] == "select_db":
                a.select_db("information_schema")
            else:
                with a.cursor() as cur:
                    for stmt in _BYPASSES[name]:
                        cur.execute(stmt.format(fn=fn))
                        cur.fetchall()
            a.close()
            b = get_connection(purpose="probe", **_kw(c))
            with b.cursor() as cur:
                cur.execute(_STATE)
                state = cur.fetchone()
                cur.execute("SELECT LAST_INSERT_ID()")
                last_insert_id = cur.fetchone()[0]
                try:
                    cur.execute("SELECT COUNT(*) FROM d308_tmp")
                    tmp = "temp table visible"
                except Exception:  # noqa: BLE001 - the expected outcome
                    tmp = "temp table gone"
            b.close()
    finally:
        with raw.cursor() as cur:
            cur.execute(f"DROP FUNCTION IF EXISTS {fn}")
        raw.close()
    assert wire.logins == 1, wire.logins
    assert state[8] is None, state  # no user variable
    assert "ANSI_QUOTES" not in str(state[1]), state
    assert state[6] == c["database"], state  # the database the session was opened on
    assert int(last_insert_id) == 0, last_insert_id
    assert tmp == "temp table gone"


def test_an_untouched_read_session_is_handed_on_without_setup(monkeypatch):
    """The D308 saving stays: plain reads leave nothing, so nothing is redone."""
    from connectors.mysql_conn import get_connection
    from services.endpoint_session import endpoint_session_scope

    c = _mysql_family()
    wire = _Wire(monkeypatch)
    with endpoint_session_scope():
        a = get_connection(purpose="read", **_kw(c))
        with a.cursor() as cur:
            cur.execute("SELECT 1")
        a.close()
        wire.commands.clear()
        b = get_connection(purpose="read", **_kw(c))
        b.close()
    sent = [s for _c, s in wire.commands]
    assert wire.logins == 1
    assert not any(s.startswith("SET") or "@@" in s for s in sent), sent


def test_a_wrong_password_is_never_served_a_session_opened_with_the_right_one():
    import pymysql

    from connectors.mysql_conn import get_connection
    from services.endpoint_session import endpoint_session_scope

    c = _mysql_family()
    with endpoint_session_scope():
        a = get_connection(purpose="introspect", **_kw(c))
        a.close()
        wrong = _kw(c, password=c["password"] + "-WRONG")
        with pytest.raises(pymysql.err.OperationalError) as refused:
            b = get_connection(purpose="read", **wrong)
            with b.cursor() as cur:
                cur.execute("SELECT CURRENT_USER()")
                served = cur.fetchone()
            b.close()
            pytest.fail(f"a wrong password was served the open session: {served}")
    assert refused.value.args[0] == 1045, refused.value  # Access denied: the server checked it


def test_a_transfer_jobs_row_reads_keep_their_own_sessions(monkeypatch):
    from connectors.mysql_conn import get_connection
    from services.endpoint_session import endpoint_session_scope

    c = _mysql_family()
    wire = _Wire(monkeypatch)
    # src.transfer.job_scope: a job shares its SFTP/MySQL catalog logins, not its reads.
    with endpoint_session_scope(engines=("sftp", "mysql", "mariadb"), share_reads=False):
        for _ in range(2):
            conn = get_connection(purpose="read", **_kw(c))
            conn.close()
    assert wire.logins == 2, wire.logins


def test_borrow_keys_hold_no_secret():
    from services import endpoint_session

    secret = "s3cr3t-password-value"
    with endpoint_session.endpoint_session_scope():
        conn, release = endpoint_session.borrow("x", ("h", 1, "u", secret), lambda: object(),
                                                close=lambda _c: None)
        release()
        scope = endpoint_session._scope.get()
        assert secret not in repr(list(scope.pools))


def test_write_ddl_and_bulk_statements_never_run_under_the_mariadb_read_budget():
    """MariaDB's max_statement_time cuts DML/DDL part-way (Aria/MyISAM keep the
    half): only reads carry the tool call's budget."""
    c = _maria()
    import sqlalchemy as sa

    from connectors.generic_sql import _engine
    from connectors.mysql_conn import get_connection
    from src.ai.copilot.tool_deadline import deadline_scope

    cfg = {"type": "mysql", "host": c["host"], "port": int(c["port"]), "database": c["database"],
           "username": c["username"], "password": c["password"], "ssl": False}
    engine = _engine(cfg)
    table = f"d308w_{uuid.uuid4().hex[:8]}"
    try:
        with deadline_scope(1.5):
            with engine.begin() as conn:
                conn.execute(sa.text(f"CREATE TABLE {table} ENGINE=Aria AS SELECT SLEEP(2.2) AS s"))
                conn.execute(sa.text(f"INSERT INTO {table} SELECT SLEEP(2.2)"))
                # A read after those writes, in the same transaction, is bounded
                # all the same (review 4: every plain read is time-bounded).
                assert float(conn.execute(sa.text("SELECT @@SESSION.max_statement_time")).scalar()) > 0
            for purpose in ("write", "bulk", "ddl"):
                raw = get_connection(purpose=purpose, **_kw(c))
                try:
                    with raw.cursor() as cur:
                        cur.execute("SELECT @@SESSION.max_statement_time")
                        assert float(cur.fetchone()[0]) == 0.0, purpose
                finally:
                    raw.close()
        with engine.connect() as conn:
            assert conn.execute(sa.text(f"SELECT COUNT(*) FROM {table}")).scalar() == 2
    finally:
        with engine.begin() as conn:
            conn.execute(sa.text(f"DROP TABLE IF EXISTS {table}"))


def _maria_engine(c: dict[str, Any]):
    from connectors.generic_sql import _engine

    return _engine({"type": "mysql", "host": c["host"], "port": int(c["port"]), "database": c["database"],
                    "username": c["username"], "password": c["password"], "ssl": False})


def _audited(c: dict[str, Any], raw: Any, tag: str) -> tuple[str, str, str]:
    """A MyISAM audit table, a stored function that writes a row of it per call
    (50 ms each), and a view over that function: reading 200 rows writes 200."""
    audit, fn, view = f"d308a_{tag}", f"d308wfn_{tag}", f"d308v_{tag}"
    with raw.cursor() as cur:
        cur.execute(f"CREATE TABLE {audit} (id INT AUTO_INCREMENT PRIMARY KEY, v INT) ENGINE=MyISAM")
        cur.execute(f"CREATE FUNCTION {fn}(x INT) RETURNS INT NOT DETERMINISTIC MODIFIES SQL DATA "
                    f"BEGIN INSERT INTO {audit} (v) VALUES (x); DO SLEEP(0.05); RETURN x; END")
        cur.execute(f"CREATE VIEW {view} AS SELECT {fn}(seq) AS x FROM seq_1_to_200")
    return audit, fn, view


def _drop_audited(raw: Any, audit: str, fn: str, view: str) -> None:
    with raw.cursor() as cur:
        cur.execute(f"DROP VIEW IF EXISTS {view}")
        cur.execute(f"DROP FUNCTION IF EXISTS {fn}")
        cur.execute(f"DROP TABLE IF EXISTS {audit}")


@pytest.mark.parametrize("through", ["direct", "view"])
def test_a_read_whose_function_writes_is_time_bounded_and_never_refused(through):
    """Review 4: the read-only bound refused such a read (ERROR 1792), and a plan
    over the view blocked on it. A read is time-bounded, never refused: cut at
    the budget, it may leave some of the function's MyISAM writes behind."""
    c = _maria()
    import sqlalchemy as sa

    from services.error_taxonomy import classify
    from src.ai.copilot.tool_deadline import deadline_scope

    raw = _raw(c)
    audit, fn, view = _audited(c, raw, uuid.uuid4().hex[:8])
    try:
        read = (f"SELECT SUM({fn}(seq)) FROM seq_1_to_200" if through == "direct"
                else f"SELECT SUM(x) FROM {view}")
        engine = _maria_engine(c)
        outcome: Any = None
        started = time.monotonic()
        with deadline_scope(1.5):
            with engine.connect() as conn:
                try:
                    outcome = conn.execute(sa.text(read)).scalar()
                except Exception as exc:  # noqa: BLE001 - the server's cut is the point
                    outcome = exc
        took = time.monotonic() - started
        with raw.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM {audit}")
            written = int(cur.fetchone()[0])
    finally:
        _drop_audited(raw, audit, fn, view)
        raw.close()
    assert "1792" not in str(outcome) and "READ ONLY" not in str(outcome), outcome
    assert isinstance(outcome, Exception) and classify(outcome).code == "timeout.statement", outcome
    assert took < 4.0 and written < 200, (took, written)


def test_a_bounded_read_leaves_its_transaction_writable():
    """Review 4 (E1): ``SET STATEMENT tx_read_only=1`` on the read that opened an
    InnoDB transaction made the whole transaction read-only, so the caller's
    own write after it was refused (ERROR 1792)."""
    c = _mysql_family()
    import sqlalchemy as sa

    from src.ai.copilot.tool_deadline import deadline_scope

    table = f"d308t_{uuid.uuid4().hex[:8]}"
    raw = _raw(c)
    try:
        with raw.cursor() as cur:
            cur.execute(f"CREATE TABLE {table} (id INT PRIMARY KEY) ENGINE=InnoDB")
            cur.execute(f"INSERT INTO {table} VALUES (1)")
        with deadline_scope(5.0):
            with _maria_engine(c).begin() as conn:
                assert conn.execute(sa.text(f"SELECT COUNT(*) FROM {table}")).scalar() == 1
                conn.execute(sa.text(f"INSERT INTO {table} VALUES (2)"))
        with raw.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM {table}")
            assert int(cur.fetchone()[0]) == 2
    finally:
        with raw.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS {table}")
        raw.close()


#: Review 4 (R3-2): what ran first in the transaction, and whether it is a read.
_FIRST = {
    "nothing": None,
    "paren_read": "(SELECT COUNT(*) FROM {t})",
    "hash_comment_read": "# c\nSELECT COUNT(*) FROM {t}",
    "dash_comment_read": "-- c\nSELECT COUNT(*) FROM {t}",
    "block_comment_paren_read": "/* c */ (SELECT COUNT(*) FROM {t})",
    "show": "SHOW TABLES",
    "write": "UPDATE {t} SET v = v WHERE id = 1",
    "read_before_the_scope": "SELECT COUNT(*) FROM {t}",
}


@pytest.mark.parametrize("first", list(_FIRST))
def test_every_plain_read_is_bounded_whatever_ran_before_it(first):
    """Review 4: reads after a ``(SELECT``, a ``#`` comment, a read sent before the
    tool's deadline began, or a write in the same transaction all carry the
    budget; the bound is per statement and leaves nothing on the session."""
    c = _maria()
    import sqlalchemy as sa

    from src.ai.copilot.tool_deadline import deadline_scope

    table = f"d308f_{uuid.uuid4().hex[:8]}"
    raw = _raw(c)
    engine = _maria_engine(c)
    sent: list[str] = []

    def _seen(_conn, _cursor, statement, *_a) -> None:
        sent.append(str(statement))

    sql = (_FIRST[first] or "").format(t=table)
    try:
        with raw.cursor() as cur:
            cur.execute(f"CREATE TABLE {table} (id INT PRIMARY KEY, v INT) ENGINE=InnoDB")
            cur.execute(f"INSERT INTO {table} VALUES (1, 1)")
        sa.event.listen(engine, "after_cursor_execute", _seen)
        with engine.connect() as conn:
            if first == "read_before_the_scope":
                conn.execute(sa.text(sql))
            with deadline_scope(1.5):
                if sql and first != "read_before_the_scope":
                    conn.execute(sa.text(sql))
                    if first.endswith("_read"):
                        assert sent[-1].startswith("SET STATEMENT max_statement_time="), sent[-1]
                started = time.monotonic()
                try:
                    slept: Any = conn.execute(sa.text("SELECT SLEEP(4)")).scalar()
                except Exception as exc:  # noqa: BLE001 - "max_statement_time exceeded"
                    slept = exc
                took = time.monotonic() - started
                # The statement as sent (a failed one has no after_cursor_execute).
                bounded = str(getattr(slept, "statement", "") or sent[-1])
            # Nothing of the bound stays on the session or its transaction.
            state = conn.execute(sa.text("SELECT @@SESSION.max_statement_time, @@tx_read_only")).one()
            conn.execute(sa.text(f"INSERT INTO {table} VALUES (2, 2)"))
            conn.commit()
    finally:
        sa.event.remove(engine, "after_cursor_execute", _seen)
        with raw.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS {table}")
        raw.close()
    assert bounded.startswith("SET STATEMENT max_statement_time=") and "read_only" not in bounded, bounded
    # SLEEP answers 1 when interrupted, or the statement fails at the limit.
    assert took < 3.0 and (slept == 1 or isinstance(slept, Exception)), (took, slept)
    assert float(state[0]) == 0.0 and int(state[1]) == 0, state


@pytest.mark.parametrize(
    "sql,boundable",
    [
        ("SELECT 1", True), ("(SELECT 1)", True), ("# c\nSELECT 1", True), ("-- c\nSELECT 1", True),
        ("/* c */ ( (SELECT 1))", True), ("WITH a AS (SELECT 1) SELECT * FROM a", True),
        (b"SELECT 1", True), ("SELECT * FROM t LOCK IN SHARE MODE", True),
        ("--c\nSELECT 1", False),  # not a comment to the server: "--" needs a space
        ("/*!UPDATE t SET a = 1*/ SELECT 1", False), ("/*M!100000 SELECT 1*/", False),
        ("SELECT 1 INTO @a", False), ("SELECT @a := 1", False), ("SELECT * FROM t FOR UPDATE", False),
        ("WITH a AS (SELECT 1) DELETE FROM t", False), ("SHOW TABLES", False), ("UPDATE t SET a = 1", False),
        ("selectx", False),
        # Review 5: the main statement after the CTE list decides, not a word inside a CTE.
        ("WITH t AS (SELECT REPLACE(a, 'x', 'y') r FROM s) SELECT r FROM t", True),
        ("WITH t AS (SELECT * FROM `insert`) SELECT * FROM t", True),
        ("WITH a AS (SELECT ')' x), b AS (SELECT 2) SELECT * FROM a, b", True),
        ("WITH a AS (SELECT 1 /* ) */) (SELECT * FROM a)", True),
        ("WITH a AS (SELECT 1 -- )\n) DELETE FROM t", False),
        ("WITH a AS (SELECT 1) UPDATE t SET x = 1", False),
        ("WITH a AS (SELECT 1) INSERT INTO t SELECT * FROM a", False),
        ("WITH a AS (SELECT 1) REPLACE INTO t SELECT * FROM a", False),
        ("WITH a AS (SELECT 1", False), ("WITH a AS SELECT 1", False),  # unparsed: the safe side
    ],
)
def test_one_reading_of_a_statement_for_the_budget_and_the_session_hygiene(sql, boundable):
    from connectors.mysql_session_hygiene import is_boundable_read, is_plain_read

    assert is_boundable_read(sql) is boundable
    if boundable:  # every boundable read is a read to the session hygiene too
        assert is_plain_read(sql) is True
    elif str(sql).upper().startswith("WITH"):  # a CTE leading into a write is no read
        assert is_plain_read(sql) is False


def test_a_mariadb_statement_time_limit_is_a_statement_timeout():
    import pymysql

    from services.error_taxonomy import classify

    exc = pymysql.err.OperationalError(1969, "Query execution was interrupted (max_statement_time exceeded)")
    assert classify(exc, side="source", phase="probe").code == "timeout.statement"


_RAW_DRIVER_TEXT = ("1792", "READ ONLY", "SET STATEMENT", "read_only", "[SQL")


@pytest.mark.parametrize("mode", ["full_refresh_overwrite", "incremental_append"])
def test_a_plan_over_a_view_that_writes_when_read_is_safe_to_start(monkeypatch, tmp_path, mode):
    """Review 4 (R3-1): a balanced MariaDB -> PostgreSQL plan over a view whose
    stored function writes an audit row per row read was blocked (overwrite:
    "source uniqueness probe unavailable (1792 ... [SQL: SET STATEMENT
    tx_read_only=1 ...") or warned with the same text (incremental). It is
    safe to start, and no driver text or rewritten SQL reaches the plan."""
    c = _maria()
    p = _pg()
    from services import connector_executor, connector_store, engine_pool
    from src.ai.copilot.tools import get_pilot_tools

    tag = uuid.uuid4().hex[:8]
    base, audit, fn, view = f"d308pb_{tag}", f"d308pa_{tag}", f"d308pf_{tag}", f"d308pv_{tag}"
    dest = f"{view}_dst"
    raw = _raw(c)
    try:
        with raw.cursor() as cur:
            # A nullable cursor: the plan probes it for NULLs (g_nullable_cursor).
            cur.execute(f"CREATE TABLE {base} (id INT PRIMARY KEY, name VARCHAR(40), amount INT, "
                        "updated_at DATETIME NULL)")
            cur.executemany(f"INSERT INTO {base} VALUES (%s, %s, %s, %s)",
                            [(i, f"n{i}", i, "2026-01-01 00:00:00") for i in range(1, 31)])
            cur.execute(f"CREATE TABLE {audit} (id INT AUTO_INCREMENT PRIMARY KEY, v INT) ENGINE=MyISAM")
            cur.execute(f"CREATE FUNCTION {fn}(x INT) RETURNS INT NOT DETERMINISTIC MODIFIES SQL DATA "
                        f"BEGIN INSERT INTO {audit} (v) VALUES (x); RETURN x; END")
            # TEMPTABLE: every read of the view, whatever columns it asks for,
            # runs the function on every row (an audit view).
            cur.execute(f"CREATE ALGORITHM=TEMPTABLE VIEW {view} AS "
                        f"SELECT id, name, {fn}(amount) AS amount, updated_at FROM {base}")
        _store(monkeypatch, tmp_path)
        connector_store.create_connector({
            "name": "D308VSRC", "type": "mysql", "role": "source", "host": c["host"],
            "port": int(c["port"]), "database": c["database"], "username": c["username"],
            "password": c["password"], "ssl": False, "workspace_id": "",
        })
        connector_store.create_connector({
            "name": "D308VDST", "type": "postgresql", "role": "destination", "host": p["host"],
            "port": int(p["port"]), "database": p["database"], "username": p["username"],
            "password": p["password"], "schema": "public", "workspace_id": "",
        })
        connector_executor.reset_for_tests()
        engine_pool.reset_for_tests()
        kw = {"cursor_column": "updated_at"} if mode == "incremental_append" else {}
        # Through the tool, as Pilot calls it: its reads carry the call's budget.
        res = get_pilot_tools().execute("plan_transfer", dict(
            source_connector_name="D308VSRC", source_table=view, dest_connector_name="D308VDST",
            dest_table=dest, sync_mode=mode, primary_key="id", validation_mode="balanced", **kw))
        assert res.success, res.error
        text = repr(res.output)
        blocks = [(g.get("id"), g.get("message")) for g in (res.output["preflight"].get("gates") or [])
                  if g.get("status") == "block"]
        assert res.output["safe_to_start"] is True, blocks
        leaked = [t for t in _RAW_DRIVER_TEXT if t in text]
        assert not leaked, (leaked, text[max(0, text.find(leaked[0]) - 300):text.find(leaked[0]) + 120])
    finally:
        _drop_audited(raw, audit, fn, view)
        with raw.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS {base}")
        raw.close()
        import psycopg2

        pc = psycopg2.connect(host=p["host"], port=int(p["port"]), dbname=p["database"],
                              user=p["username"], password=p["password"])
        pc.autocommit = True
        with pc.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS public."{dest}"')
        pc.close()


def test_a_failed_plan_probe_shows_the_drivers_sentence_not_the_sql():
    """A probe's failure is shown in the plan: the driver's sentence only, never
    the statement as sent (a bounded MariaDB read is ``SET STATEMENT ... FOR``)."""
    c = _maria()
    from services.null_cursor_probe import probe_null_cursor_count
    from services.source_duplicate_probe import probe_source_duplicate_keys_result
    from src.ai.copilot.tool_deadline import deadline_scope

    tag = uuid.uuid4().hex[:8]
    fn, view = f"d308sf_{tag}", f"d308sv_{tag}"
    raw = _raw(c)
    cfg = {"type": "mysql", "host": c["host"], "port": int(c["port"]), "database": c["database"],
           "username": c["username"], "password": c["password"], "ssl": False}
    try:
        with raw.cursor() as cur:
            cur.execute(f"CREATE FUNCTION {fn}(x INT) RETURNS INT NOT DETERMINISTIC "
                        "BEGIN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'audit refused'; RETURN x; END")
            cur.execute(f"CREATE ALGORITHM=TEMPTABLE VIEW {view} AS SELECT seq AS id, {fn}(seq) AS updated_at "
                        "FROM seq_1_to_10")
        with deadline_scope(20.0):
            unique = probe_source_duplicate_keys_result(
                source_config=cfg, source_table=view, primary_key="id", primary_key_columns=["id"],
            )
            nulls = probe_null_cursor_count(source_config=cfg, source_table=view, cursor_column="updated_at")
    finally:
        with raw.cursor() as cur:
            cur.execute(f"DROP VIEW IF EXISTS {view}")
            cur.execute(f"DROP FUNCTION IF EXISTS {fn}")
        raw.close()
    for result in (unique, nulls):
        assert result.status == "error" and "audit refused" in result.message, result
        assert not [t for t in _RAW_DRIVER_TEXT if t in result.message], result.message


def test_an_executable_comment_is_never_bounded():
    """Review 3: ``/*! ... */`` is executed; a write hidden in it is not a read."""
    c = _maria()
    import sqlalchemy as sa

    from src.ai.copilot.tool_deadline import deadline_scope

    table = f"d308e_{uuid.uuid4().hex[:8]}"
    raw = _raw(c)
    engine = _maria_engine(c)
    sent: list[str] = []

    def _seen(_conn, _cursor, statement, *_a) -> None:
        sent.append(str(statement))

    try:
        with raw.cursor() as cur:
            cur.execute(f"CREATE TABLE {table} (id INT PRIMARY KEY, note VARCHAR(10)) ENGINE=Aria")
            cur.execute(f"INSERT INTO {table} VALUES (99, 'a')")
        sa.event.listen(engine, "after_cursor_execute", _seen)
        with deadline_scope(5.0):
            with engine.begin() as conn:
                conn.execute(sa.text(f"/*!UPDATE {table} SET note='x' WHERE id = (*/ SELECT 99 /*!)*/"))
        with raw.cursor() as cur:
            cur.execute(f"SELECT note FROM {table} WHERE id = 99")
            note = cur.fetchone()[0]
    finally:
        sa.event.remove(engine, "after_cursor_execute", _seen)
        with raw.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS {table}")
        raw.close()
    hidden = [s for s in sent if "UPDATE" in s]
    assert hidden and not any(s.lstrip().upper().startswith("SET STATEMENT") for s in hidden), hidden
    assert note == "x"
