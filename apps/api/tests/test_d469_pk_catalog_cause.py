"""DW-D469: a primary-key catalog miss names its cause, and a timeout is retried.

A timeout or a permission error used to come back as primary_key_observed False
with no words, and the schedule then said only that metadata was unavailable.
The key is still not invented. A timeout is asked once more. A permission
error is not retried, and the schedule sentence includes the catalog's words.
"""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from services.unique_key_introspect import (
    _mysql_fetch_unique_keys,
    _sqlserver_fetch_unique_keys,
)


class _Flaky:
    def __init__(self, failures: list[BaseException], then):
        self.failures = list(failures)
        self.then = then
        self.calls = 0

    def execute(self, sql, params=()):
        self.calls += 1
        if self.failures:
            raise self.failures.pop(0)
        return self.then


def _ok_row():
    result = MagicMock()
    result.fetchall.return_value = [("PK_users", True, "id", 1, None, None)]
    return result


def test_sqlserver_timeout_is_retried_once_then_the_key_is_read():
    dead = _Flaky([TimeoutError("query timed out")], _ok_row())
    fresh = _Flaky([], _ok_row())
    meta = _sqlserver_fetch_unique_keys(dead, "dbo", "users", reconnect=lambda: fresh)
    assert dead.calls == 1
    assert fresh.calls == 1
    assert meta["primary_key_observed"] is True
    assert meta["primary_key_columns"] == ["id"]


def test_sqlserver_deadlock_and_reset_retry_on_a_fresh_connection():
    for message in (
        "Transaction was deadlocked (1205) and chosen as the victim",
        "ConnectionResetError: connection reset by peer",
    ):
        dead = _Flaky([RuntimeError(message)], _ok_row())
        fresh = _Flaky([], _ok_row())
        meta = _sqlserver_fetch_unique_keys(dead, "dbo", "users", reconnect=lambda f=fresh: f)
        assert dead.calls == 1
        assert fresh.calls == 1
        assert meta["primary_key_columns"] == ["id"]


def test_a_bare_denied_is_not_a_permission_error():
    conn = _Flaky([RuntimeError("connection was denied by the peer")], _ok_row())
    meta = _sqlserver_fetch_unique_keys(conn, "dbo", "users", reconnect=lambda: _ok_row())
    assert conn.calls == 1
    assert meta["primary_key_error_kind"] == "catalog"
    assert meta["primary_key_observed"] is False


def test_sqlserver_permission_is_not_retried_and_names_the_cause():
    conn = _Flaky([RuntimeError("permission denied for sys.indexes")], _ok_row())
    meta = _sqlserver_fetch_unique_keys(conn, "dbo", "users")
    assert conn.calls == 1
    assert meta["primary_key_observed"] is False
    assert meta["primary_key_columns"] == []
    assert meta["primary_key_error_kind"] == "permission"
    assert "permission denied" in meta["primary_key_error"]


class _Cur:
    def __init__(self, fail_with: BaseException | None = None):
        self.fail_with = fail_with
        self.calls = 0

    def execute(self, sql, params=()):
        self.calls += 1
        if self.fail_with is not None:
            raise self.fail_with
        return None

    def fetchall(self):
        return [("PRIMARY", "id", 1, 0, None)]


def test_mysql_timeout_is_retried_once_on_a_fresh_cursor():
    # The EXPRESSION probe times out, the plain query on that same cursor times
    # out too, and only then does a fresh cursor answer.
    dead = _Cur(TimeoutError("query timed out"))
    fresh = _Cur()
    meta = _mysql_fetch_unique_keys(dead, "app", "users", reconnect=lambda: fresh)
    assert dead.calls == 2
    assert fresh.calls == 1
    assert meta["primary_key_columns"] == ["id"]
    assert meta["primary_key_observed"] is True


def test_expression_timeout_falls_back_to_the_plain_query():
    """A statement timeout is not a dead cursor. The plain STATISTICS query still runs."""

    class _ExprTimesOut:
        def __init__(self):
            self.sqls: list[str] = []

        def execute(self, sql, params=()):
            self.sqls.append(sql)
            if "EXPRESSION" in sql:
                raise TimeoutError("query timed out")
            return None

        def fetchall(self):
            return [("PRIMARY", "id", 1, 0, None)]

    used = {"n": 0}

    def reconnect():
        used["n"] += 1
        raise AssertionError("the plain query runs on the same cursor")

    cur = _ExprTimesOut()
    meta = _mysql_fetch_unique_keys(cur, "app", "users", reconnect=reconnect)
    assert meta["primary_key_observed"] is True
    assert meta["primary_key_columns"] == ["id"]
    assert used["n"] == 0
    assert any("EXPRESSION" in sql for sql in cur.sqls)
    assert any("EXPRESSION" not in sql for sql in cur.sqls)


def test_mysql_lost_connection_retries_on_a_fresh_cursor():
    for message in (
        "(2006, 'MySQL server has gone away')",
        "(2013, 'Lost connection to MySQL server during query')",
    ):
        dead = _Cur(RuntimeError(message))
        fresh = _Cur()
        meta = _mysql_fetch_unique_keys(dead, "app", "users", reconnect=lambda f=fresh: f)
        assert dead.calls == 1
        assert fresh.calls == 1
        assert meta["primary_key_columns"] == ["id"]


@pytest.mark.parametrize("message,kind", [
    ("(8180, 'packet sequence 12050')", "catalog"),
    ("(1205, 'Transaction was deadlocked and chosen as the victim')", "timeout"),
    ("('08S01', 'Communication link failure')", "timeout"),
    ("(10054, 'An existing connection was forcibly closed by the remote host')", "timeout"),
    ("(3960, 'Snapshot isolation transaction aborted due to update conflict')", "timeout"),
    ("SerializationFailure: could not serialize access (40001)", "timeout"),
    ("(2003, \"Can't connect to MySQL server on 'db.internal' (timed out)\")", "timeout"),
    ("(2006, 'MySQL server has gone away')", "timeout"),
    ("(2013, 'Lost connection to MySQL server during query')", "timeout"),
    ("(1142, 'SELECT command denied to user')", "permission"),
    ("(1044, 'Access denied for user to database')", "permission"),
    ("(1045, \"Access denied for user 'u'@'h'\")", "permission"),
    ("(229, 'The SELECT permission was denied on the object')", "permission"),
    ("(1146, \"Table 'app.users' doesn't exist\")", "catalog"),
    ("(208, 'Invalid object name dbo.users')", "catalog"),
    ("(4060, 'Cannot open database requested by the login')", "catalog"),
    ("(207, 'Invalid column name id')", "catalog"),
    ("(1049, \"Unknown database 'app'\")", "catalog"),
])
def test_catalog_error_codes_are_bounded(message, kind):
    from services.unique_key_introspect import catalog_failure_kind

    assert catalog_failure_kind(RuntimeError(message)) == kind


def test_broken_pipe_is_retried_on_a_fresh_connection():
    dead = _Flaky([BrokenPipeError("Broken pipe")], _ok_row())
    fresh = _Flaky([], _ok_row())
    meta = _sqlserver_fetch_unique_keys(dead, "dbo", "users", reconnect=lambda: fresh)
    assert dead.calls == 1
    assert fresh.calls == 1
    assert meta["primary_key_columns"] == ["id"]


@pytest.mark.parametrize("message", [
    "(1142, 'SELECT command denied to user')",
    "(1044, 'Access denied for user to database')",
    "(1045, \"Access denied for user 'u'@'h'\")",
    "(1146, \"Table 'app.users' doesn't exist\")",
    "(1049, \"Unknown database 'app'\")",
])
def test_mysql_permission_and_missing_object_are_not_retried(message):
    dead = _Cur(RuntimeError(message))
    fresh = _Cur()
    meta = _mysql_fetch_unique_keys(dead, "app", "users", reconnect=lambda: fresh)
    assert dead.calls >= 1
    assert fresh.calls == 0
    assert meta["primary_key_observed"] is False


@pytest.mark.parametrize("message", [
    "(229, 'The SELECT permission was denied on the object')",
    "(208, 'Invalid object name dbo.users')",
    "(4060, 'Cannot open database requested by the login')",
    "(207, 'Invalid column name id')",
    "(8180, 'packet sequence 12050')",
])
def test_sqlserver_permission_and_missing_object_are_not_retried(message):
    dead = _Flaky([RuntimeError(message)], _ok_row())
    fresh = _Flaky([], _ok_row())
    meta = _sqlserver_fetch_unique_keys(dead, "dbo", "users", reconnect=lambda: fresh)
    assert dead.calls == 1
    assert fresh.calls == 0
    assert meta["primary_key_observed"] is False
    if message.startswith("(229"):
        assert meta["primary_key_error_kind"] == "permission"


def test_new_transient_failures_retry_on_a_fresh_connection():
    for message in (
        "('08S01', 'Communication link failure')",
        "(10054, 'An existing connection was forcibly closed by the remote host')",
        "(3960, 'Snapshot isolation transaction aborted due to update conflict')",
        "SerializationFailure: could not serialize access (40001)",
    ):
        dead = _Flaky([RuntimeError(message)], _ok_row())
        fresh = _Flaky([], _ok_row())
        meta = _sqlserver_fetch_unique_keys(dead, "dbo", "users", reconnect=lambda f=fresh: f)
        assert fresh.calls == 1, message
        assert meta["primary_key_columns"] == ["id"]
    dead = _Cur(RuntimeError("(2003, \"Can't connect to MySQL server\")"))
    fresh = _Cur()
    meta = _mysql_fetch_unique_keys(dead, "app", "users", reconnect=lambda: fresh)
    assert fresh.calls == 1
    assert meta["primary_key_columns"] == ["id"]


_LEAK = (
    "OperationalError: (2013, 'Lost connection') user 'svc_df' user \"svc_df\" "
    "login=bob ACME\\jsmith SQLPROD01\\INST1 Server 'corp-sql-01' "
    "host=corp-sql-01 Server=corp-sql-01,1433 server corp-sql-01 refused "
    "on host dbhost connecting to dbhost01:3306 getaddrinfo failed for dbhost01 "
    "tcp:SQLPROD01,1433 (SQLPROD01) "
    "ORA-12541 (HOST=corp-sql-01)(PORT=1521)(SERVICE_NAME=svc1)(SID=ORCL) "
    "UID=bob;PWD=s3cret "
    "fe80::1 [2001:db8::1] [08001]"
)
_LEAK_ABSENT = (
    "svc_df", "bob", "jsmith", "ACME", "SQLPROD01", "INST1", "corp-sql-01",
    "dbhost", "dbhost01", "svc1", "ORCL", "s3cret", "fe80", "2001:db8",
)


def _assert_cause_is_scrubbed(text: str) -> None:
    folded = text.lower()
    for secret in _LEAK_ABSENT:
        assert secret.lower() not in folded, (secret, text)
    assert "2013" in text
    assert "[08001]" in text or "08001" in text
    assert "OperationalError" in text


@pytest.mark.parametrize("message,kind", [
    ('(1205, "Transaction (Process ID 229) was deadlocked")', "timeout"),
    ('(40001, "could not serialize access Process ID 1044")', "timeout"),
    ("(1205, 'The SELECT permission was denied')", "timeout"),
    ("Invalid object name 'sales 40001'", "catalog"),
    ("Invalid object name 'dbo.timeout_settings'", "catalog"),
    ("Incorrect syntax near 2003", "catalog"),
])
def test_driver_code_position_not_every_number(message, kind):
    from services.unique_key_introspect import catalog_failure_kind

    exc = RuntimeError(message)
    assert catalog_failure_kind(exc) == kind
    fresh = _Flaky([], _ok_row())
    dead = _Flaky([exc], _ok_row())
    meta = _sqlserver_fetch_unique_keys(dead, "dbo", "users", reconnect=lambda: fresh)
    if kind == "timeout":
        assert fresh.calls == 1
        assert meta["primary_key_columns"] == ["id"]
    else:
        assert fresh.calls == 0
        assert meta["primary_key_observed"] is False


def _cause_on_path(path: str, monkeypatch, caplog) -> str:
    """One string from each place a catalog cause is stored, shown, or logged."""
    import logging

    from services.unique_key_introspect import catalog_key_failure

    caplog.set_level(logging.DEBUG)
    if path == "catalog_key_failure":
        return catalog_key_failure(
            RuntimeError(_LEAK),
            host="SQLPROD01", user="svc_df", database="salesdb", instance="INST1", port=1433,
        )["primary_key_error"]
    if path == "sqlserver_fallback":
        import connectors.generic_sql as generic_sql
        from services.schema_introspect_enterprise import _introspect_sqlserver

        class _Engine:
            def connect(self):
                raise RuntimeError(_LEAK)

            def dispose(self):
                return None

        monkeypatch.setattr(generic_sql, "_engine", lambda _cfg: _Engine())
        monkeypatch.setattr(
            generic_sql, "introspect_table_schema", lambda *_a, **_k: {"ok": False, "columns": []},
        )
        out = _introspect_sqlserver(
            host="127.0.0.1", username="svc_df", database="salesdb",
            table="orders", port=1433,
        )
        return str(out.get("primary_key_error") or out.get("error") or "")
    if path == "unique_key_log":
        dead = _Flaky([RuntimeError(_LEAK)], _ok_row())
        _sqlserver_fetch_unique_keys(dead, "dbo", "users")
        return caplog.text
    if path in {"schedule_log", "probe_exception"}:
        import traceback

        import services.schedule_runner as runner
        from src.transfer.models import EndpointConfig
        from tests.test_schedule_schema_baseline import BASE, _Request, _Sched

        sched = _Sched(BASE)
        sched.source_primary_key = ["id"]
        request = _Request()
        request.source = EndpointConfig(
            kind="database", format="mysql", host="corp-sql-01", port=1433,
            database="salesdb", table="orders", username="svc_df",
        )
        monkeypatch.setattr(
            runner, "probe_schedule_source_schema",
            lambda _source: (_ for _ in ()).throw(RuntimeError(_LEAK)),
        )
        with pytest.raises(ValueError) as excinfo:
            runner._guard_source_schema_drift(sched, request, observed={})
        if path == "probe_exception":
            assert excinfo.value.__cause__ is None
            trace = "".join(traceback.format_exception(excinfo.value))
            for secret in _LEAK_ABSENT:
                assert secret.lower() not in trace.lower(), (secret, trace)
            return str(excinfo.value)
        return caplog.text
    from tests.test_schedule_schema_baseline import BASE, _Sched

    sched = _Sched(BASE)
    sched.source_primary_key = ["id"]
    payload = (
        _catalog_payload(primary_key_columns=[], primary_key_observed=False, primary_key_error=_LEAK)
        if path == "endpoint_primary_key"
        else {"ok": False, "error": _LEAK, "columns": [], "primary_key_error": _LEAK}
    )
    with pytest.raises(ValueError) as excinfo:
        _guard_through_introspect_schema(monkeypatch, sched, payload)
    if path == "schedule_refusal":
        return str(excinfo.value)
    from src.transfer.endpoint_intelligence import introspect_endpoint
    from src.transfer.models import EndpointConfig

    shown = introspect_endpoint(EndpointConfig(
        kind="database", format="mysql", host="127.0.0.1", port=3306,
        database="salesdb", table="orders", username="svc_df",
    ))
    if path == "endpoint_probe_error":
        return str(shown.get("probe_error") or shown.get("message") or shown.get("error") or "")
    return str(shown.get("primary_key_error") or "")


@pytest.mark.parametrize("path", [
    "catalog_key_failure",
    "sqlserver_fallback",
    "endpoint_primary_key",
    "endpoint_probe_error",
    "schedule_refusal",
    "unique_key_log",
    "schedule_log",
    "probe_exception",
])
def test_every_cause_path_drops_login_host_and_ipv6(path, monkeypatch, caplog):
    _assert_cause_is_scrubbed(_cause_on_path(path, monkeypatch, caplog))


@pytest.mark.parametrize("message", [
    "lost connection to server",
    "permission denied for relation",
    "no route to host",
    "failed to connect",
    "timeout expired waiting for connection",
    "DPY-4027: ... to search for tnsnames.ora",
])
def test_ordinary_words_are_not_scrubbed_as_hosts(message):
    from services.error_taxonomy import scrub_catalog_cause

    assert scrub_catalog_cause(message) == message


def test_schedule_probe_keeps_lost_connection_to_server(monkeypatch):
    import services.schedule_runner as runner
    from src.transfer.models import EndpointConfig
    from tests.test_schedule_schema_baseline import BASE, _Request, _Sched

    sched = _Sched(BASE)
    sched.source_primary_key = ["id"]
    request = _Request()
    request.source = EndpointConfig(
        kind="database", format="mysql", host="127.0.0.1", port=3306,
        database="dataflow", table="orders", username="dataflow",
    )
    monkeypatch.setattr(
        runner, "probe_schedule_source_schema",
        lambda _source: (_ for _ in ()).throw(RuntimeError("lost connection to server")),
    )
    with pytest.raises(ValueError) as excinfo:
        runner._guard_source_schema_drift(sched, request, observed={})
    assert "lost connection to server" in str(excinfo.value)
    assert "the host" not in str(excinfo.value)


def test_host_before_port_and_unknown_name_are_scrubbed():
    from services.error_taxonomy import scrub_catalog_cause

    ported = scrub_catalog_cause("connection to server at corp-sql-01 port 5432 failed")
    assert "corp-sql-01" not in ported
    assert "port 5432" in ported
    unknown = scrub_catalog_cause("Name or service not known: dbhost01")
    assert "dbhost01" not in unknown
    assert "Name or service not known:" in unknown


def test_database_name_is_not_stripped_from_object_names():
    from services.error_taxonomy import scrub_catalog_cause

    text = scrub_catalog_cause(
        "Table 'sales.sales' doesn't exist. Unknown column 'sales'",
        database="sales", user="sales",
    )
    assert "Table 'sales.sales' doesn't exist" in text
    assert "Unknown column 'sales'" in text


def test_catalog_cause_keeps_the_class_and_code_and_drops_the_host(monkeypatch):
    from tests.test_schedule_schema_baseline import BASE, _Sched

    leak = (
        "OperationalError: (2013, \"Lost connection to MySQL server at "
        "'db-prod.internal.example.com' (115)\") "
        "for user 'migrate'@'10.1.2.3' "
        "mysql://migrate:s3cret@db-prod.internal.example.com:3306/app"
    )
    sched = _Sched(BASE)
    sched.source_primary_key = ["id"]
    with pytest.raises(ValueError) as excinfo:
        _guard_through_introspect_schema(
            monkeypatch,
            sched,
            _catalog_payload(
                primary_key_columns=[],
                primary_key_observed=False,
                primary_key_error=leak,
            ),
        )
    text = str(excinfo.value)
    assert "OperationalError" in text
    assert "2013" in text
    assert "db-prod" not in text
    assert "10.1.2.3" not in text
    assert "migrate" not in text
    assert "s3cret" not in text
    assert "mysql://" not in text
    # The endpoint the schedule read is the same object Studio shows.
    from src.transfer.endpoint_intelligence import introspect_endpoint
    from src.transfer.models import EndpointConfig

    shown = introspect_endpoint(EndpointConfig(
        kind="database", format="mysql", host="127.0.0.1", port=3306,
        database="dataflow", table="orders", username="dataflow", password="x",
    ))
    shown_error = str(shown.get("primary_key_error") or "")
    assert "OperationalError" in shown_error and "2013" in shown_error
    assert "db-prod" not in shown_error and "migrate" not in shown_error
    assert "db-prod" not in str(shown) and "s3cret" not in str(shown)


def test_probe_error_is_scrubbed_before_the_refusal(monkeypatch):
    from tests.test_schedule_schema_baseline import BASE, _Sched

    leak = (
        "OperationalError: (2003, \"Can't connect to MySQL server on "
        "'db-prod.internal.example.com'\") for user 'migrate'@'10.0.0.8'"
    )
    sched = _Sched(BASE)
    sched.source_primary_key = ["id"]
    with pytest.raises(ValueError) as excinfo:
        _guard_through_introspect_schema(
            monkeypatch, sched, {"ok": False, "error": leak, "columns": []},
        )
    text = str(excinfo.value)
    assert "OperationalError" in text and "2003" in text
    assert "db-prod" not in text and "migrate" not in text and "10.0.0.8" not in text


def test_schedule_names_the_catalog_cause_and_does_not_invent_a_removal(monkeypatch):
    import services.schedule_runner as runner
    from tests.test_schedule_schema_baseline import BASE, _Request, _Sched

    sched = _Sched(BASE)
    sched.source_primary_key = ["id"]
    monkeypatch.setattr(
        runner, "probe_schedule_source_schema",
        lambda _: {
            "schema": dict(BASE),
            "columns": list(BASE),
            "primary_key_columns": [],
            "primary_key_observed": False,
            "primary_key_error": "OperationalError: (1142, 'SELECT command denied')",
        },
    )
    with pytest.raises(ValueError) as excinfo:
        runner._guard_source_schema_drift(sched, _Request(), observed={})
    assert excinfo.value.code == "SOURCE_PRIMARY_KEY_UNAVAILABLE"
    assert "SELECT command denied" in str(excinfo.value)
    assert "current_primary_key" not in getattr(excinfo.value, "evidence", {})


def _catalog_payload(**overrides):
    payload = {
        "ok": True,
        "columns": [
            {"name": "id", "inferred_type": "BIGINT", "nullable": False},
            {"name": "currency", "inferred_type": "VARCHAR(3)", "nullable": True},
            {"name": "amount", "inferred_type": "DECIMAL(12,2)", "nullable": True},
        ],
        "primary_key_columns": ["id"],
        "primary_key_observed": True,
        "primary_key_error": "",
        "unique_keys": [],
    }
    payload.update(overrides)
    return payload


def _guard_through_introspect_schema(monkeypatch, sched, payload):
    """The schedule probe stays real. Only the catalog read is mocked."""
    import services.schedule_runner as runner
    from connectors.base import ConnectResult
    from src.transfer.models import EndpointConfig
    from tests.test_schedule_schema_baseline import _Request

    calls = {"n": 0}

    def fake_schema(*_args, **_kwargs):
        calls["n"] += 1
        return payload

    monkeypatch.setattr("connectors.mysql.test_mysql", lambda **_kwargs: ConnectResult(
        ok=True, tables=["orders"], message="connected",
    ))
    monkeypatch.setattr("services.schema_introspect.introspect_schema", fake_schema)
    monkeypatch.setattr(
        "src.transfer.endpoint_intelligence._attach_sql_sample_rows",
        lambda *_args, **_kwargs: None,
    )
    request = _Request()
    request.source = EndpointConfig(
        kind="database", format="mysql", host="127.0.0.1", port=3306,
        database="dataflow", table="orders", username="dataflow", password="x",
    )
    try:
        runner._guard_source_schema_drift(sched, request, observed={})
    finally:
        assert calls["n"] >= 1, "the schedule must reach introspect_schema"
        assert runner.probe_schedule_source_schema.__module__ == "services.schedule_runner"


def test_introspect_schema_error_reaches_the_scheduled_refusal(monkeypatch):
    """The cause is dropped if adapters or the endpoint omit primary_key_error."""
    from tests.test_schedule_schema_baseline import BASE, _Sched

    sched = _Sched(BASE)
    sched.source_primary_key = ["id"]
    cause = "OperationalError: (2013, 'Lost connection to MySQL server during query')"
    with pytest.raises(ValueError) as excinfo:
        _guard_through_introspect_schema(
            monkeypatch,
            sched,
            _catalog_payload(
                primary_key_columns=[],
                primary_key_observed=False,
                primary_key_error=cause,
            ),
        )
    assert excinfo.value.code == "SOURCE_PRIMARY_KEY_UNAVAILABLE"
    assert "OperationalError" in str(excinfo.value)
    assert "Lost connection" in str(excinfo.value)
    assert "current_primary_key" not in getattr(excinfo.value, "evidence", {})


def test_a_failed_catalog_probe_names_the_error_class(monkeypatch):
    """A probe that never returns columns still puts the driver error in the refusal."""
    from tests.test_schedule_schema_baseline import BASE, _Sched

    sched = _Sched(BASE)
    sched.source_primary_key = ["id"]
    with pytest.raises(ValueError) as excinfo:
        _guard_through_introspect_schema(
            monkeypatch,
            sched,
            {
                "ok": False,
                "error": "OperationalError: (2006, 'MySQL server has gone away')",
                "columns": [],
            },
        )
    assert excinfo.value.code == "SOURCE_PRIMARY_KEY_UNAVAILABLE"
    assert "OperationalError" in str(excinfo.value)
    assert "gone away" in str(excinfo.value)


def test_schedule_still_refuses_an_unreadable_key_and_a_changed_key(monkeypatch):
    from tests.test_schedule_schema_baseline import BASE, _Sched

    unread = _Sched(BASE)
    unread.source_primary_key = ["id"]
    with pytest.raises(ValueError) as unreadable:
        _guard_through_introspect_schema(
            monkeypatch,
            unread,
            _catalog_payload(primary_key_columns=[], primary_key_observed=False),
        )
    assert unreadable.value.code == "SOURCE_PRIMARY_KEY_UNAVAILABLE"
    assert "current_primary_key" not in getattr(unreadable.value, "evidence", {})

    changed = _Sched(BASE)
    changed.source_primary_key = ["id"]
    with pytest.raises(ValueError) as drifted:
        _guard_through_introspect_schema(
            monkeypatch,
            changed,
            _catalog_payload(primary_key_columns=["currency"], primary_key_observed=True),
        )
    assert "primary key" in str(drifted.value).lower()
    assert drifted.value.code != "SOURCE_PRIMARY_KEY_UNAVAILABLE"


def test_a_probe_exception_is_the_cause(monkeypatch):
    import services.schedule_runner as runner
    from tests.test_schedule_schema_baseline import BASE, _Request, _Sched

    sched = _Sched(BASE)
    sched.source_primary_key = ["id"]
    monkeypatch.setattr(
        runner, "probe_schedule_source_schema",
        lambda _: (_ for _ in ()).throw(TimeoutError("connect timed out")),
    )
    with pytest.raises(ValueError) as excinfo:
        runner._guard_source_schema_drift(sched, _Request(), observed={})
    assert "timed out" in str(excinfo.value)
    assert excinfo.value.code == "SOURCE_PRIMARY_KEY_UNAVAILABLE"
