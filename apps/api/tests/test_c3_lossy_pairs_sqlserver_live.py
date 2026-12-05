"""C3 live proof on SQL Server (CI ``cdc-sqlserver`` job: SQL Server, MySQL, PostgreSQL).

Real engine path, Validate on, from a live SQL Server source:

* ``tinyint`` holding 255 into an existing MySQL signed ``TINYINT`` is refused
  at Validate; create-new lands ``tinyint unsigned`` and keeps 255.
* ``datetime2(7)`` values that use the 7th digit into an existing PostgreSQL
  ``TIMESTAMP(6)`` are refused at Validate (PostgreSQL keeps microseconds).
* ``datetimeoffset`` lands in a created PostgreSQL ``timestamptz`` as the same
  instant, and an existing wall-clock ``TIMESTAMP(6)`` refuses it (finding 8).

Skips without a reachable SQL Server (``DATAFLOW_SQLSERVER_*`` /
``DATAFLOW_TEST_MSSQL_PASSWORD``, as the other SQL Server live modules).
"""

from __future__ import annotations

import ipaddress
import os
import socket

import pytest

from services.brand_env import getenv_brand
from tests.c3_live_helpers import (
    mysql_endpoint,
    mysql_sql,
    pg_endpoint,
    pg_sql,
    refused_at_validate,
    run_transfer,
    sqlalchemy_sql,
    token,
)
from tests.test_commit_safe_review_round2 import isolated  # noqa: F401 — fixture


def _loopback(host: str) -> bool:
    name = str(host or "").strip().strip("[]").lower()
    if name in {"localhost", "localhost."}:
        return True
    try:
        return ipaddress.ip_address(name).is_loopback
    except ValueError:
        return False


def _cfg() -> dict:
    host = getenv_brand("SQLSERVER_HOST", "localhost")
    cfg = {
        "type": "sqlserver",
        "host": host,
        "port": int(getenv_brand("SQLSERVER_PORT", "1433") or 1433),
        "database": getenv_brand("SQLSERVER_DATABASE", "dataflow"),
        "username": getenv_brand("SQLSERVER_USER", "sa"),
        "password": getenv_brand(
            "SQLSERVER_PASSWORD", os.environ.get("DATAFLOW_TEST_MSSQL_PASSWORD", "")
        ),
    }
    if _loopback(host):
        # The lab container's certificate is self-signed (loopback only).
        cfg["trust_server_certificate"] = True
    return cfg


def _ready() -> bool:
    cfg = _cfg()
    if not cfg["password"]:
        return False
    try:
        with socket.create_connection((cfg["host"], cfg["port"]), timeout=2):
            pass
        return sqlalchemy_sql(cfg, "SELECT 1", fetch=True) == [(1,)]
    except Exception:  # noqa: BLE001 — not reachable: the module skips
        return False


pytestmark = pytest.mark.skipif(
    not _ready(), reason="SQL Server not reachable (set DATAFLOW_SQLSERVER_* / DATAFLOW_TEST_MSSQL_PASSWORD)"
)


def _endpoint(table: str):
    from src.transfer.models import EndpointConfig

    cfg = _cfg()
    extra = {"trust_server_certificate": True} if cfg.get("trust_server_certificate") else {}
    return EndpointConfig(
        kind="database", format="sqlserver", host=cfg["host"], port=cfg["port"],
        database=cfg["database"], username=cfg["username"], password=cfg["password"],
        schema="dbo", table=table, extra=extra,
    )


@pytest.fixture()
def mssql_table():
    created: list[str] = []

    def make(ddl_cols: str, rows: str) -> str:
        table = f"c3ms_{token()}"
        sqlalchemy_sql(_cfg(), f"CREATE TABLE dbo.{table} ({ddl_cols})")
        sqlalchemy_sql(_cfg(), f"INSERT INTO dbo.{table} VALUES {rows}")
        created.append(table)
        return table

    try:
        yield make
    finally:
        for table in created:
            sqlalchemy_sql(_cfg(), f"IF OBJECT_ID('dbo.{table}') IS NOT NULL DROP TABLE dbo.{table}")
            mysql_sql(f"DROP TABLE IF EXISTS {table}")
            pg_sql(f'DROP TABLE IF EXISTS public."{table}"')


def test_live_sqlserver_tinyint_into_signed_mysql_tinyint_is_refused(isolated, mssql_table):  # noqa: F811
    table = mssql_table("id INT PRIMARY KEY, small TINYINT", "(1, 255), (2, 7)")
    mysql_sql(f"CREATE TABLE {table} (id INT PRIMARY KEY, small TINYINT)")
    result = run_transfer(isolated, _endpoint(table), mysql_endpoint(table))
    assert refused_at_validate(result, "small"), result.error
    assert mysql_sql(f"SELECT count(*) FROM {table}", fetch=True)[0][0] == 0


def test_live_sqlserver_tinyint_create_new_keeps_255(isolated, mssql_table):  # noqa: F811
    table = mssql_table("id INT PRIMARY KEY, small TINYINT", "(1, 255), (2, 7)")
    result = run_transfer(isolated, _endpoint(table), mysql_endpoint(table))
    assert result.success, result.error
    column = mysql_sql(
        "SELECT column_type FROM information_schema.columns "
        "WHERE table_schema = DATABASE() AND table_name = %s AND column_name = 'small'",
        (table,), fetch=True,
    )
    assert "unsigned" in str(column).lower(), column
    assert mysql_sql(f"SELECT id, small FROM {table} ORDER BY id", fetch=True) == ((1, 255), (2, 7))


def test_live_sqlserver_datetime2_seventh_digit_into_pg_micros_is_refused(isolated, mssql_table):  # noqa: F811
    table = mssql_table(
        "id INT PRIMARY KEY, at DATETIME2(7)",
        "(1, '2024-01-01 10:00:00.1234567'), (2, '2024-01-01 10:00:01.0000001')",
    )
    pg_sql(f'CREATE TABLE public."{table}" (id INT PRIMARY KEY, at TIMESTAMP(6))')
    result = run_transfer(isolated, _endpoint(table), pg_endpoint(table))
    assert refused_at_validate(result, "at"), result.error
    assert pg_sql(f'SELECT count(*) FROM public."{table}"', fetch=True)[0][0] == 0


# Accuracy review finding 8: a datetimeoffset instant keeps its instant where it
# lands (the offset label is disclosed, D136) and is refused by a wall clock.
_DTO_ROWS = "(1, '2024-01-02 03:04:05.123 +05:30'), (2, '2024-07-01 23:30:00.000 -04:00')"
_DTO_EPOCHS = [1704144845.123, 1719891000.0]


def test_live_sqlserver_datetimeoffset_create_new_in_pg_keeps_the_instant(isolated, mssql_table):  # noqa: F811
    table = mssql_table("id INT PRIMARY KEY, at DATETIMEOFFSET(3)", _DTO_ROWS)
    result = run_transfer(isolated, _endpoint(table), pg_endpoint(table))
    assert result.success, result.error
    got = pg_sql(f'SELECT extract(epoch FROM at), pg_typeof(at)::text FROM public."{table}" ORDER BY id', fetch=True)
    assert [round(float(e), 3) for e, _ in got] == _DTO_EPOCHS
    assert {t for _, t in got} == {"timestamp with time zone"}


def test_live_sqlserver_datetimeoffset_into_pg_wall_clock_is_refused(isolated, mssql_table):  # noqa: F811
    table = mssql_table("id INT PRIMARY KEY, at DATETIMEOFFSET(3)", _DTO_ROWS)
    pg_sql(f'CREATE TABLE public."{table}" (id INT PRIMARY KEY, at TIMESTAMP(6))')
    result = run_transfer(isolated, _endpoint(table), pg_endpoint(table))
    assert refused_at_validate(result, "at"), result.error
    assert pg_sql(f'SELECT count(*) FROM public."{table}"', fetch=True)[0][0] == 0


# D372 (QA R78-R81): the MCP plan said safe_to_start for datetime2(7) holding
# .1234567 / .0000001 into MySQL DATETIME(6) / PostgreSQL TIMESTAMP(6), and
# Execute blocked "Lossy / fidelity collapse". The plan sampled SQL Server
# through the query preview, which read six digits; Execute's reader reads
# seven. The plan keeps the bounded TOP-n preview, which now reads the cells
# Execute reads. One route, one verdict: the plan flags what Execute flags
# (AC-1), and a 7th digit of zero plans safe and lands exact (AC-2). Both
# drivers run.


@pytest.fixture
def mcp_client(tmp_path, monkeypatch):
    from tests import r4_route_harness as h

    h.isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("DATAFLOW_TRAINING", "off")
    from fastapi.testclient import TestClient
    from src.main import app

    with TestClient(app) as c:
        yield c


def _d372_connectors(dest: str) -> tuple[str, str]:
    from services.connector_store import create_connector
    from tests.helpers.live_env import mysql_creds, pg_creds

    cfg = _cfg()
    src = {k: cfg[k] for k in ("host", "port", "database", "username", "password")}
    if cfg.get("trust_server_certificate"):
        src["extra"] = {"trust_server_certificate": True}
    creds = pg_creds() if dest == "postgresql" else mysql_creds()
    dst = {k: creds[k] for k in ("host", "port", "database", "username", "password")}
    if dest == "postgresql":
        dst["schema"] = "public"
    tag = token()
    source_id = create_connector(
        {"name": f"d372-ms-{tag}", "type": "sqlserver", "role": "source", "schema": "dbo",
         "workspace_id": "", "ssl": False, **src}
    ).id
    dest_id = create_connector(
        {"name": f"d372-{dest}-{tag}", "type": dest, "role": "destination",
         "workspace_id": "", "ssl": False, **dst}
    ).id
    return source_id, dest_id


def _d372_plan(client, table: str, dest: str) -> dict:
    from tests import r4_route_harness as h

    source_id, dest_id = _d372_connectors(dest)
    ok, plan = h.mcp_call(client, "plan_transfer", {
        "source_connector_id": source_id, "source_table": table,
        "dest_connector_id": dest_id, "dest_table": table,
        "sync_mode": "full_refresh_overwrite",
    })
    assert ok, plan
    return plan


@pytest.mark.parametrize("dest", ["postgresql", "mysql"])
@pytest.mark.parametrize("existing", [False, True], ids=["new", "existing"])
def test_live_d372_plan_flags_the_seventh_digit_execute_refuses(mcp_client, mssql_table, dest, existing):
    table = mssql_table(
        "id INT PRIMARY KEY, at DATETIME2(7)",
        "(1, '2024-01-01 10:00:00.1234567'), (2, '2024-01-01 10:00:01.0000001')",
    )
    if existing and dest == "postgresql":
        pg_sql(f'CREATE TABLE public."{table}" (id INT PRIMARY KEY, at TIMESTAMP(6))')
    elif existing:
        mysql_sql(f"CREATE TABLE {table} (id INT PRIMARY KEY, at DATETIME(6))")
    plan = _d372_plan(mcp_client, table, dest)
    assert plan.get("safe_to_start") is False, plan
    blockers = (plan.get("preflight") or {}).get("blockers") or []
    assert any("at" in str(b) for b in blockers), blockers


@pytest.mark.parametrize("dest", ["postgresql", "mysql"])
def test_live_d372_unused_seventh_digit_plans_safe_and_lands(mcp_client, mssql_table, dest):
    from tests import r4_route_harness as h

    table = mssql_table(
        "id INT PRIMARY KEY, at DATETIME2(7)",
        "(1, '2024-01-01 10:00:00.1234560'), (2, '2024-01-01 10:00:01.0000000')",
    )
    plan = _d372_plan(mcp_client, table, dest)
    assert plan.get("safe_to_start") is True, (plan.get("preflight") or {}).get("blockers")
    source_id, dest_id = _d372_connectors(dest)
    h.stage_and_run(mcp_client, "start_transfer", {
        "source_connector_id": source_id, "source_table": table,
        "dest_connector_id": dest_id, "dest_table": table,
        "sync_mode": "full_refresh_overwrite",
    })
    if dest == "postgresql":
        got = pg_sql(f'SELECT id, to_char(at, \'HH24:MI:SS.US\') FROM public."{table}" ORDER BY id', fetch=True)
    else:
        got = mysql_sql(f"SELECT id, DATE_FORMAT(at, '%%H:%%i:%%s.%%f') FROM {table} ORDER BY id", fetch=True)
    assert [tuple(r) for r in got] == [(1, "10:00:00.123456"), (2, "10:00:01.000000")]


def test_live_d372_plan_preview_reads_the_cells_execute_reads(mcp_client, mssql_table):
    """The plan's TOP-n sample and Execute's reader see the same datetime2(7) cells."""
    from services.value_serializer import sanitize_json_value
    from src.ai.copilot.transfer_tools import _sample_rows
    from src.transfer.adapters import read_source_database

    table = mssql_table(
        "id INT, at DATETIME2(7)",  # a heap: the preview must not sort it
        "(1, '2024-01-01 10:00:00.1234567'), (2, '2024-01-01 10:00:01.0000001')",
    )
    source_id, _dest_id = _d372_connectors("postgresql")
    plan_rows = _sample_rows({"id": source_id, "type": "sqlserver"}, table)
    records, _headers, _schema = read_source_database(_endpoint(table))
    plan_cells = sorted((int(r["id"]), r["at"]) for r in plan_rows)
    execute_cells = sorted((int(r["id"]), sanitize_json_value(r["at"])) for r in records)
    assert plan_cells == execute_cells
    assert [c[1][-7:] for c in plan_cells] == ["1234567", "0000001"]
