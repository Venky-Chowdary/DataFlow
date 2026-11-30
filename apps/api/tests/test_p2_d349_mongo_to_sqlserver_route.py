"""D349 (non-PG) on the QA route into SQL Server: every flattened child stays protected.

``column_transforms {payload: <tf>}`` on a MongoDB field the reader flattens
into ``payload_k`` / ``payload_nested`` / ``payload_nested_a`` / ``payload_s``.
PostgreSQL, MySQL and Oracle each have this route
(tests/test_d349_flatten_children_inherit_protection.py,
tests/test_p2_d349_d147_mongo_to_mysql_route.py,
tests/test_p2_d349_mongo_to_oracle_route.py). SQL Server, where the DDL
(NVARCHAR carriers for the redaction token) and the writer differ, had none.

Live MongoDB + SQL Server through the strict plan -> confirm route (CI
cdc-sqlserver starts both); each fixture skips naming only the engine that is
absent.
"""

from __future__ import annotations

import json
import uuid
from typing import Any

import pytest

# Build Settings before ``transfer_client`` blanks DATAFLOW_SEED_DEMO.
import services.config  # noqa: F401,E402
from tests.test_d190_d194_d197_declared_string_types_e2e import (
    _mongo_source,
    _run,
    transfer_client,  # noqa: F401 - fixture
)
from tests.test_d349_flatten_children_inherit_protection import (
    _CHILDREN,
    _assert_no_clear_payload,
    _docs,
    mongo_coll,  # noqa: F401 - fixture
)

pytestmark = pytest.mark.timeout(300)


def _mssql() -> dict[str, Any]:
    from tests.test_d335_boundary_sqlserver_live import _cfg, _ready

    if not _ready():
        pytest.skip("SQL Server not reachable (set DATAFLOW_SQLSERVER_* / DATAFLOW_TEST_MSSQL_PASSWORD)")
    return _cfg()


def _sql(statement: str, fetch: bool = False) -> Any:
    from tests.c3_live_helpers import sqlalchemy_sql

    return sqlalchemy_sql(_mssql(), statement, fetch=fetch)


def _mssql_connector(tag: str) -> str:
    from services.connector_store import create_connector

    cfg = _mssql()
    body: dict[str, Any] = {
        "name": f"{tag}-mssql-{uuid.uuid4().hex[:6]}", "type": "sqlserver",
        "role": "destination", "host": cfg["host"], "port": cfg["port"],
        "database": cfg["database"], "username": cfg["username"],
        "password": cfg["password"], "schema": "dbo", "ssl": False, "workspace_id": "",
    }
    if cfg.get("trust_server_certificate"):
        body["extra"] = {"trust_server_certificate": True}
    return str(create_connector(body).id)


def _columns(table: str) -> dict[str, tuple[str, str]]:
    """lower(column) -> (stored column name, data_type)."""
    rows = _sql(
        "SELECT COLUMN_NAME, DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS "
        f"WHERE TABLE_SCHEMA = 'dbo' AND TABLE_NAME = '{table}'",  # nosec B608 - test-owned
        fetch=True,
    ) or []
    return {str(r[0]).lower(): (str(r[0]), str(r[1]).lower()) for r in rows}


def _rows(table: str, cols: dict[str, tuple[str, str]], names: list[str]) -> list[dict]:
    quoted = ", ".join("[" + cols[n][0].replace("]", "]]") + "]" for n in names)
    id_col = "[" + cols["_id"][0] + "]"
    out = []
    for r in _sql(f"SELECT {quoted} FROM dbo.[{table}] ORDER BY {id_col}", fetch=True) or []:  # nosec B608
        row = dict(zip(names, r))
        row["_id"] = int(row["_id"])
        out.append(row)
    return out


def _drop(table: str) -> None:
    for name in (table, f"{table}_df_quarantine"):
        _sql(f"IF OBJECT_ID('dbo.[{name}]') IS NOT NULL DROP TABLE dbo.[{name}]")  # nosec B608


def _text(value: Any) -> Any:
    """A JSON carrier may hold the redaction token as a JSON string."""
    if isinstance(value, str) and value.startswith('"') and value.endswith('"'):
        return json.loads(value)
    return value


@pytest.mark.parametrize("parent_tf", ["redact", "hash_pii", "mask_pii", "omit"])
def test_mongo_to_sqlserver_protects_every_flattened_child(
    transfer_client, mongo_coll, parent_tf  # noqa: F811
):
    _mssql()
    docs = _docs()
    mongo_coll.insert_many([dict(d) for d in docs])
    table = mongo_coll.name + "_ms"
    _drop(table)
    try:
        plan, _job = _run(
            transfer_client,
            source_connector_id=_mongo_source(mongo_coll),
            source_table=mongo_coll.name,
            dest_connector_id=_mssql_connector("d349"),
            dest_table=table,
            sync_mode="full_refresh_overwrite",
            column_transforms={"payload": parent_tf},
            pii_acknowledgement={"approved_by": "qa@example.com", "reason": "d349"},
        )
        cols = _columns(table)
        assert cols, f"{table} was not created"
        if parent_tf == "omit":
            assert not any(c.startswith("payload") and c != "payload_id" for c in cols), cols
            return
        assert set(cols) >= _CHILDREN | {"payload"}, cols
        names = ["_id"] + sorted(c for c in cols if c.startswith("payload"))
        rows = _rows(table, cols, names)
        assert len(rows) == len(docs)
        _assert_no_clear_payload(rows, docs, parent_tf)
        if parent_tf == "redact":
            for row in rows:
                for col in _CHILDREN | {"payload"}:
                    assert _text(row[col]) == "<redacted>", (col, row[col])
        inherited = {i["column"] for i in plan.get("inherited_protection") or []}
        assert inherited == _CHILDREN
    finally:
        _drop(table)
