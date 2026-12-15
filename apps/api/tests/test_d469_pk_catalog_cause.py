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
    conn = _Flaky([TimeoutError("query timed out")], _ok_row())
    meta = _sqlserver_fetch_unique_keys(conn, "dbo", "users")
    assert conn.calls == 2
    assert meta["primary_key_observed"] is True
    assert meta["primary_key_columns"] == ["id"]


def test_sqlserver_permission_is_not_retried_and_names_the_cause():
    conn = _Flaky([RuntimeError("permission denied for sys.indexes")], _ok_row())
    meta = _sqlserver_fetch_unique_keys(conn, "dbo", "users")
    assert conn.calls == 1
    assert meta["primary_key_observed"] is False
    assert meta["primary_key_columns"] == []
    assert meta["primary_key_error_kind"] == "permission"
    assert "permission denied" in meta["primary_key_error"]


def test_mysql_timeout_is_retried_once():
    class _Cur:
        def __init__(self):
            self.calls = 0

        def execute(self, sql, params=()):
            self.calls += 1
            # The expression query and its fallback both time out, then the retry.
            if self.calls <= 2:
                raise TimeoutError("query timed out")
            return None

        def fetchall(self):
            return [("PRIMARY", "id", 1, 0, None)]

    cur = _Cur()
    meta = _mysql_fetch_unique_keys(cur, "app", "users")
    assert cur.calls == 3
    assert meta["primary_key_columns"] == ["id"]
    assert meta["primary_key_observed"] is True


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
