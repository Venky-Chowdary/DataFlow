"""D416 live on SQL Server (CI cdc-sqlserver, pyodbc and pymssql legs).

QA r56-r75: SQL Server → SQL Server ``incremental_upsert`` (and overwrite)
with ``name`` [strip_controls, trim, lower] and ``note`` [trim, default:NA]
failed at 0 rows "2 mapping(s) require review before Execute: name → name;
note → note": the plan re-typed both NVARCHAR columns as a code-page
``VARCHAR`` and graded the column's own NVARCHAR as a lossy national invent.

The QA route (MCP ``start_transfer`` → Confirm → job) into a NEW SQL Server
table: the plan raises no review, the created columns are NVARCHAR, and every
row reads back equal to the transformed source value, code point for code
point (accents, CJK, a surrogate pair, controls removed, NULL / '' / blanks
defaulted). The source column uses the case-insensitive
``SQL_Latin1_General_CP1_CI_AS`` collation. The plan-level proof that runs
without SQL Server: ``test_d416_sqlserver_string_transform_keeps_nvarchar.py``.
"""

from __future__ import annotations

import os
import uuid
from typing import Any

import pytest

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")

from tests import r4_route_harness as h  # noqa: E402
from tests.test_d335_boundary_sqlserver_live import _cfg, _drop, _ready  # noqa: E402

pytestmark = [
    pytest.mark.timeout(900),
    pytest.mark.skipif(
        not _ready(),
        reason="SQL Server not reachable (set DATAFLOW_SQLSERVER_* / DATAFLOW_TEST_MSSQL_PASSWORD)",
    ),
]

_TRANSFORMS = {"name": ["strip_controls", "trim", "lower"], "note": ["trim", "default:NA"]}

# (id, name as T-SQL N-literal expression, note expression, expected name, expected note)
_ROWS: list[tuple[int, str, str, str, str]] = [
    (1, "N'  Zoë' + NCHAR(7) + N' ÅSA '", "NULL", "zoë åsa", "NA"),
    (2, "N'東京 😀' + NCHAR(9)", "N'  keep  '", "東京 😀", "keep"),
    (3, "N'  MiXeD  '", "N''", "mixed", "NA"),
    (4, "N'Ǆungla'", "N'   '", "ǆungla", "NA"),
    (5, "N'O''Brien'", "N'note with ''quote'''", "o'brien", "note with 'quote'"),
]


def _sql(statement: str, fetch: bool = False) -> Any:
    from tests.c3_live_helpers import sqlalchemy_sql

    return sqlalchemy_sql(_cfg(), statement, fetch=fetch)


def _connector_cfg() -> dict[str, Any]:
    cfg = _cfg()
    out = {
        "type": "sqlserver",
        "host": cfg["host"],
        "port": cfg["port"],
        "database": cfg["database"],
        "username": cfg["username"],
        "password": cfg["password"],
        "schema": "dbo",
    }
    if cfg.get("trust_server_certificate"):
        out["extra"] = {"trust_server_certificate": True}
    return out


def _connector(role: str, token: str) -> str:
    from services.connector_store import create_connector

    return create_connector(
        {"name": f"d416-{role[0]}-{token}", "role": role, "workspace_id": "", "ssl": False,
         **_connector_cfg()}
    ).id


def _seed(table: str) -> None:
    _drop(table)
    _sql(
        f"CREATE TABLE dbo.{table} ("  # nosec B608 - test-owned name
        "id INT NOT NULL PRIMARY KEY, "
        "name NVARCHAR(100) COLLATE SQL_Latin1_General_CP1_CI_AS NOT NULL, "
        "note NVARCHAR(200) COLLATE SQL_Latin1_General_CP1_CI_AS NULL, "
        "updated_at DATETIME2(3) NOT NULL DEFAULT '2026-11-01T00:00:00')"
    )
    for rid, name, note, _en, _eo in _ROWS:
        _sql(f"INSERT INTO dbo.{table} (id, name, note) VALUES ({rid}, {name}, {note})")  # nosec B608


def _landed(table: str) -> dict[int, tuple[str, str]]:
    rows = _sql(f"SELECT id, name, note FROM dbo.{table} ORDER BY id", fetch=True) or []  # nosec B608
    return {int(r[0]): (str(r[1]), str(r[2])) for r in rows}


def _column_types(table: str) -> dict[str, str]:
    rows = _sql(
        "SELECT COLUMN_NAME, DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS "
        f"WHERE TABLE_SCHEMA = 'dbo' AND TABLE_NAME = '{table}'",  # nosec B608
        fetch=True,
    ) or []
    return {str(r[0]).lower(): str(r[1]).lower() for r in rows}


@pytest.fixture
def client(tmp_path, monkeypatch):
    h.isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("DATAFLOW_SEED_DEMO", "false")
    monkeypatch.setenv("DATAFLOW_TRAINING", "off")
    from fastapi.testclient import TestClient
    from src.main import app

    with TestClient(app) as c:
        yield c


def _stage(client, args: dict) -> dict:
    ok, staged = h.mcp_call(client, "start_transfer", args)
    assert ok, {"error": staged}
    assert not h.blockers_of(staged), h.blockers_of(staged)
    plan = staged.get("plan") or staged
    reviews = [
        m for m in (plan.get("mappings") or [])
        if isinstance(m, dict) and m.get("requires_review") and m.get("source") in {"name", "note"}
    ]
    assert not reviews, reviews
    return staged


def _expected() -> dict[int, tuple[str, str]]:
    return {rid: (en, eo) for rid, _n, _o, en, eo in _ROWS}


@pytest.mark.parametrize("sync_mode", ["incremental_upsert", "full_refresh_overwrite"])
def test_live_sqlserver_to_sqlserver_string_transforms_land_as_nvarchar(client, sync_mode):
    token = uuid.uuid4().hex[:8]
    src_t, dst_t = f"d416_s_{token}", f"d416_d_{token}"
    _seed(src_t)
    _drop(dst_t)
    try:
        args: dict[str, Any] = {
            "source_connector_id": _connector("source", token),
            "source_table": src_t,
            "dest_connector_id": _connector("destination", token),
            "dest_table": dst_t,
            "sync_mode": sync_mode,
            "column_transforms": dict(_TRANSFORMS),
            "validation_mode": "strict",
        }
        if sync_mode == "incremental_upsert":
            args.update(
                primary_key="id",
                cursor_column="updated_at",
                cursor_semantics="modification_timestamp",
            )
        staged = _stage(client, args)
        h.confirm(client, staged["ack_id"], reason="d416")
        assert _landed(dst_t) == _expected()
        types = _column_types(dst_t)
        assert types.get("name") == "nvarchar" and types.get("note") == "nvarchar", types

        # Run 2 into the table run 1 created: a changed row and a new one.
        _sql(
            f"UPDATE dbo.{src_t} SET name = N'  ÉCOLE ', updated_at = '2026-11-02T00:00:00' "  # nosec B608
            "WHERE id = 3"
        )
        _sql(
            f"INSERT INTO dbo.{src_t} (id, name, note, updated_at) VALUES "  # nosec B608
            "(6, N'ΣΊΣΥΦΟΣ', NULL, '2026-11-02T00:00:00')"
        )
        expected = _expected()
        expected[3] = ("école", "NA")
        expected[6] = ("ΣΊΣΥΦΟΣ".lower(), "NA")
        staged = _stage(client, args)
        h.confirm(client, staged["ack_id"], reason="d416-2")
        assert _landed(dst_t) == expected
    finally:
        _drop(src_t)
        _drop(dst_t)
