"""Delta-review probes for the D372 / D418 / D440 fix round (11e3f25d0)."""

from __future__ import annotations

from types import SimpleNamespace

import pytest


class _Cur:
    def __init__(self, catalog):
        self.catalog = catalog
        self.sql: list[str] = []

    def execute(self, sql, *a):
        self.sql.append(sql)

    def fetchall(self):
        return self.catalog

    def close(self):
        pass


def _conn(catalog, driver="pymssql"):
    cur = _Cur(catalog)
    conn = SimpleNamespace(
        dialect=SimpleNamespace(name="mssql", driver=driver),
        connection=SimpleNamespace(cursor=lambda: cur),
    )
    return conn, cur


_CAT = [("id", "int", 0), ("dt", "datetime2", 7)]


@pytest.mark.parametrize(
    "user_sql",
    [
        "select top 100 * from dbo.orders",            # a user's own export query
        "SELECT TOP 5000000 * FROM [Sales].[Orders]",  # full-population export
        "SELECT TOP 10 * FROM orders;",
    ],
)
def test_user_export_query_is_not_rewritten(user_sql) -> None:
    """A user's own TOP-n export query must return the columns it asked for."""
    from connectors.sqlserver_tick import seven_digit_sample_sql

    conn, _cur = _conn(_CAT)
    assert seven_digit_sample_sql(conn, user_sql) == user_sql


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT TOP 5 * FROM t -- note",
        "SELECT TOP 5 * FROM t WITH (NOLOCK)",
        'SELECT TOP 5 * FROM "dbo"."t"',
        "/* c */ SELECT TOP 5 * FROM t",
        "SELECT TOP 5 * FROM t WHERE 1=1",
        "SELECT TOP (5) * FROM t",
    ],
)
def test_other_forms_untouched(sql) -> None:
    from connectors.sqlserver_tick import seven_digit_sample_sql

    conn, cur = _conn(_CAT)
    assert seven_digit_sample_sql(conn, sql, plan_sample=True) == sql
    assert cur.sql == []


def test_catalog_lookup_escapes_quote_in_bracketed_name() -> None:
    from connectors.sqlserver_tick import seven_digit_sample_sql

    conn, cur = _conn(_CAT)
    out = seven_digit_sample_sql(conn, "SELECT TOP 5 * FROM [a'b]", plan_sample=True)
    assert "OBJECT_ID(N'[a''b]')" in cur.sql[0]
    assert out.startswith("SELECT TOP 5 [id], CONVERT(varchar(27), [dt], 121) AS [dt] FROM [a'b]")


def test_no_datetime2_7_keeps_star_and_pyodbc_untouched() -> None:
    from connectors.sqlserver_tick import seven_digit_sample_sql

    conn, _ = _conn([("id", "int", 0), ("d", "datetime2", 6)])
    assert seven_digit_sample_sql(conn, "SELECT TOP 5 * FROM t", plan_sample=True) == "SELECT TOP 5 * FROM t"
    conn, cur = _conn(_CAT, driver="pyodbc")
    assert seven_digit_sample_sql(conn, "SELECT TOP 5 * FROM t", plan_sample=True) == "SELECT TOP 5 * FROM t"
    assert cur.sql == []


class _FakeOraEngine:
    def __init__(self, message: str):
        self.message = message
        self.connects = 0

    def connect(self):
        self.connects += 1
        return self

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, stmt, params=None):
        raise RuntimeError(self.message)

    def dispose(self):
        pass


@pytest.mark.parametrize(
    "message",
    [
        "DatabaseError: DPY-4011: the database or network closed the connection",
        "DatabaseError: ORA-03113: end-of-file on communication channel",
    ],
)
def test_execute_without_a_deadline_re_reads_a_transient_catalog_drop(monkeypatch, message) -> None:
    """A scheduled run has no plan budget: one transient drop must not refuse the run unread-twice."""
    import connectors.generic_sql as gs
    import services.schema_introspect_enterprise as ent

    fake = _FakeOraEngine(message)
    monkeypatch.setattr(gs, "_engine", lambda cfg: fake)
    monkeypatch.setattr(ent, "release_engine", lambda e: None, raising=False)
    import services.sql_object_identity as soi

    monkeypatch.setattr(soi, "resolve_object_identity",
                        lambda conn, t, o: SimpleNamespace(exists=True, table="T", schema="SCOTT"))
    info = ent._introspect_oracle(host="db.example.com", port=1521, database="ORCLPDB1",
                                  username="scott", password="x", table="T")
    assert info.get("native_types_unavailable"), info
    print("connects:", fake.connects)
    assert fake.connects >= 2, f"no re-read outside a tool call for {message!r}"
