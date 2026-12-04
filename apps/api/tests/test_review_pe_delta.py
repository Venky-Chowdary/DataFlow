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


# --- delta-2 probes (1cd3b5373): azure_sql spelling, cancel, refusals, Kafka set ---


@pytest.mark.parametrize("ctype", ["sqlserver", "mssql", "azure_sql"])
def test_every_sql_server_spelling_plan_sample_is_rewritten_under_pymssql(ctype) -> None:
    """The flag reaches the router; the generated statement must match the rewrite."""
    from connectors.sqlserver_tick import seven_digit_sample_sql
    from services.dialect_profiles import append_result_limit
    from src.ai.copilot.query_tools import _sample_sql

    sql = append_result_limit(ctype, _sample_sql("dbo.q3_tiny", ctype, 50), 51)
    conn, _cur = _conn(_CAT)
    out = seven_digit_sample_sql(conn, sql, plan_sample=True)
    assert "CONVERT(varchar(27)" in out, (ctype, sql)


def _patch_ora(monkeypatch, message):
    import connectors.generic_sql as gs
    import services.schema_introspect_enterprise as ent
    import services.sql_object_identity as soi

    fake = _FakeOraEngine(message)
    monkeypatch.setattr(gs, "_engine", lambda cfg: fake)
    monkeypatch.setattr(ent, "_ORACLE_REREAD_BACKOFF_SECONDS", 0.0)
    monkeypatch.setattr(soi, "resolve_object_identity",
                        lambda conn, t, o: SimpleNamespace(exists=True, table="T", schema="SCOTT"))
    return ent, fake


def test_a_cancelled_run_is_not_re_read(monkeypatch) -> None:
    from services.cancel_check import set_cancel_probe
    from services.error_handling import TransferCancelled

    ent, fake = _patch_ora(monkeypatch, "DatabaseError: DPY-4011: the database or network closed the connection")

    def probe(_rows=None):
        raise TransferCancelled("cancelled by user")

    set_cancel_probe(probe)
    try:
        try:
            ent._introspect_oracle(host="db.example.com", port=1521, database="X",
                                   username="scott", password="x", table="T")
        except TransferCancelled:
            pass
    finally:
        set_cancel_probe(None)
    assert fake.connects == 1, f"re-read after the user's cancel: {fake.connects} reads"


class _RefusingEngine:
    def __init__(self, message):
        self.message = message
        self.connects = 0

    def connect(self):
        self.connects += 1
        raise RuntimeError(self.message)

    def dispose(self):
        pass


@pytest.mark.parametrize("message", [
    "DatabaseError: ORA-01017: invalid username/password; logon denied",
    "DatabaseError: ORA-28000: The account is locked.",
    "DatabaseError: DPY-6005: cannot connect to database",
    "DatabaseError: ORA-12541: TNS:no listener",
])
def test_refusals_are_never_re_read_without_a_deadline(monkeypatch, message) -> None:
    import connectors.generic_sql as gs
    import services.schema_introspect_enterprise as ent

    fake = _RefusingEngine(message)
    monkeypatch.setattr(gs, "_engine", lambda cfg: fake)
    monkeypatch.setattr(ent, "_ORACLE_REREAD_BACKOFF_SECONDS", 0.0)
    info = ent._introspect_oracle(host="db.example.com", port=1521, database="X",
                                  username="scott", password="x", table="T")
    assert not info.get("native_types_unavailable")
    assert fake.connects == 1


def test_re_read_is_exactly_once_without_a_deadline(monkeypatch) -> None:
    ent, fake = _patch_ora(monkeypatch, "DatabaseError: ORA-03113: end-of-file on communication channel")
    info = ent._introspect_oracle(host="db.example.com", port=1521, database="X",
                                  username="scott", password="x", table="T")
    assert info.get("native_types_unavailable") and fake.connects == 2


def test_kafka_family_set_is_kafka_only_and_in_sync() -> None:
    from services.copy_kafka_common import _KAFKA_FAMILY
    from services.numeric_fit import _EXACT_TEXT_DECIMAL_WIRES

    assert set(_EXACT_TEXT_DECIMAL_WIRES) == set(_KAFKA_FAMILY)
