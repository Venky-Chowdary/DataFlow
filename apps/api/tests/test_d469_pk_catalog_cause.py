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
    dead = _Cur(TimeoutError("query timed out"))
    fresh = _Cur()
    meta = _mysql_fetch_unique_keys(dead, "app", "users", reconnect=lambda: fresh)
    assert dead.calls == 1
    assert fresh.calls == 1
    assert meta["primary_key_columns"] == ["id"]
    assert meta["primary_key_observed"] is True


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
