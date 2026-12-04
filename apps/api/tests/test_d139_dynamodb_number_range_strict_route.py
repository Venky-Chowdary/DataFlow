"""D139 (side issue) — a DOUBLE outside DynamoDB's Number range is refused, never stored as S.

Verify sweep (4871b9699): strict PG -> DynamoDB stored DOUBLE ``1e300`` as
``{'S': '1e+300'}`` while ``0.1`` in the same column landed as ``N``, and the
strict run plus Gate-8 went green. The value reached ``_to_attr`` as the text
``'1e+300'`` with the live wire type ``N`` (Map stamps DynamoDB's own
carriers), and ``_to_dynamo_value``'s numeric set lacked ``N``, so the text
fell through to ``return value`` and serialized as S.

DynamoDB Number: up to 38 significant digits, positive magnitude 1E-130 ..
9.9999999999999999999999999999999999999E+125 (same for negative), or zero
(https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/HowItWorks.NamingRulesDataTypes.html#HowItWorks.DataTypes.Number).
A value outside it cannot be held as N; strict refuses the run, lenient
quarantines the row. Nothing is stored as S under an N column.

moto's DynamoDB HTTP server; QA's MCP route (start_transfer -> confirm); a
SQLite source, since the workstation's shared PostgreSQL database is off-limits.
"""

from __future__ import annotations

import sqlite3
import uuid
from decimal import Decimal

import pytest

import services.config  # noqa: F401 - built before the harness blanks DATAFLOW_SEED_DEMO
from tests import r4_route_harness as h
from tests.test_d139_dynamodb_neo4j_destination_mcp_route_e2e import moto_endpoint  # noqa: F401

pytestmark = pytest.mark.timeout(300)


@pytest.fixture
def client(tmp_path, monkeypatch):
    h.isolate(tmp_path, monkeypatch)
    root = tmp_path / "sqlite"
    root.mkdir()
    monkeypatch.setenv("DATAFLOW_SQLITE_ROOT", str(root))
    from fastapi.testclient import TestClient
    from src.main import app

    with TestClient(app) as c:
        c.sqlite_db = str(root / "d139.db")  # type: ignore[attr-defined]
        yield c


def _scan(endpoint: str, table: str) -> dict[int, dict]:
    import boto3

    ddb = boto3.client("dynamodb", endpoint_url=endpoint, region_name="us-east-1",
                       aws_access_key_id="test", aws_secret_access_key="test")
    try:
        items = ddb.scan(TableName=table)["Items"]
    except ddb.exceptions.ResourceNotFoundException:
        return {}
    return {int(i["id"]["N"]): i for i in items}


def _run(client, endpoint, port, rows, mode):
    from services.connector_store import create_connector

    token = uuid.uuid4().hex[:8]
    src_table, dest_table = f"d139n_{token}", f"d139n_out_{token}"
    with sqlite3.connect(client.sqlite_db) as conn:
        conn.execute(f"CREATE TABLE {src_table} (id INTEGER PRIMARY KEY, dbl DOUBLE, amt NUMERIC(12,6))")  # nosec B608
        conn.executemany(f"INSERT INTO {src_table} VALUES (?, ?, ?)", rows)  # nosec B608
    src = create_connector({"name": f"d139n-s-{token}", "type": "sqlite", "role": "source",
                            "workspace_id": "", "ssl": False, "database": client.sqlite_db})
    dst = create_connector({"name": f"d139n-ddb-{token}", "type": "dynamodb", "role": "destination",
                            "workspace_id": "", "ssl": False, "host": endpoint, "port": port,
                            "database": "us-east-1", "username": "test", "password": "test"})
    ok, staged = h.mcp_call(client, "start_transfer", {
        "source_connector_id": src.id, "source_table": src_table,
        "dest_connector_id": dst.id, "dest_table": dest_table,
        "sync_mode": "full_refresh_overwrite", "validation_mode": mode})
    assert ok, staged
    if h.blockers_of(staged):
        # Refused before execute is an honest outcome; nothing may have landed.
        return {"status": "blocked", "blockers": h.blockers_of(staged)}, _scan(endpoint, dest_table)
    resp = client.post("/api/v1/copilot/confirm", json={"ack_id": staged["ack_id"], "reason": "d139"})
    assert resp.status_code == 200 and resp.json().get("ok") is True, resp.text
    job = h.wait_job(str(resp.json().get("job_id") or ""))
    return job, _scan(endpoint, dest_table)


def test_in_range_doubles_land_as_n(client, moto_endpoint):  # noqa: F811
    endpoint, port = moto_endpoint
    job, items = _run(client, endpoint, port,
                      [(1, 0.1, "1.5"), (2, -2.5e100, "0"), (3, 1.0e-120, "-3.25")], "strict")
    assert str(job.get("status")) == "completed", job.get("error")
    assert items[1]["dbl"] == {"N": "0.1"}
    assert Decimal(items[2]["dbl"]["N"]) == Decimal("-2.5E+100")
    assert Decimal(items[3]["dbl"]["N"]) == Decimal("1E-120")
    assert all(set(i["dbl"]) == {"N"} and set(i["amt"]) == {"N"} for i in items.values()), items


def test_out_of_range_double_is_refused_in_strict_never_stored_as_s(client, moto_endpoint):  # noqa: F811
    endpoint, port = moto_endpoint
    job, items = _run(client, endpoint, port, [(1, 0.1, "1.5"), (2, 1e300, "2.5")], "strict")
    print("D139 strict:", job.get("status"), str(job.get("error") or job.get("blockers"))[:300], items)
    assert not [i for i in items.values() if "S" in i.get("dbl", {})], items
    assert str(job.get("status")) == "failed", "strict run went green with a value DynamoDB cannot hold"
    assert "outside the Number range" in str(job.get("error")), job.get("error")
    assert items == {}, "strict must refuse before any item is written"


def test_out_of_range_double_is_quarantined_in_lenient(client, moto_endpoint):  # noqa: F811
    endpoint, port = moto_endpoint
    job, items = _run(client, endpoint, port, [(1, 0.1, "1.5"), (2, 1e300, "2.5"), (3, -1e-200, "0")], "lenient")
    print("D139 lenient:", job.get("status"), str(job.get("error"))[:300], items)
    assert not [i for i in items.values() if "S" in i.get("dbl", {})], items
    assert set(items) == {1}, items
    assert items[1]["dbl"] == {"N": "0.1"}
    assert str(job.get("status")) == "completed_with_quarantine", job.get("error")
    assert int(job.get("rejected_rows") or 0) == 2, job.get("rejected_rows")


def test_gate8_readback_does_not_verify_an_s_attribute_under_a_numeric_column(moto_endpoint):  # noqa: F811
    """Gate-8 compared deserialized values: ``{'S': '1e+300'}`` read back equal
    to the N the column holds, so a type-changed store verified green."""
    import boto3

    from connectors.dynamodb_writer import dynamodb_client_cfg
    from services.reconciliation_readback import verify_dynamodb_table

    endpoint, port = moto_endpoint
    ddb = boto3.client("dynamodb", endpoint_url=endpoint, region_name="us-east-1",
                       aws_access_key_id="test", aws_secret_access_key="test")
    sums = {}
    for name, dbl in (("as_n", {"N": "1E+125"}), ("as_s", {"S": "1E+125"})):
        table = f"d139g_{name}_{uuid.uuid4().hex[:6]}"
        ddb.create_table(TableName=table, BillingMode="PAY_PER_REQUEST",
                         AttributeDefinitions=[{"AttributeName": "id", "AttributeType": "N"}],
                         KeySchema=[{"AttributeName": "id", "KeyType": "HASH"}])
        ddb.put_item(TableName=table, Item={"id": {"N": "1"}, "dbl": dbl, "note": {"NULL": True}})
        cfg = dynamodb_client_cfg({"host": "127.0.0.1", "port": port, "username": "test", "password": "test"})
        count, chk = verify_dynamodb_table(cfg=cfg, table_name=table, target_columns=["id", "dbl", "note"],
                                           dest_types={"id": "N", "dbl": "N", "note": "N"})
        assert count == 1 and chk, (count, chk)
        sums[name] = chk
    # A numeric column: the S-stored item never fingerprints like the N one
    # (a NULL under a numeric column is not a type change).
    assert sums["as_s"] != sums["as_n"]


@pytest.mark.parametrize("text, wire", [
    ("1E-130", {"N": "1E-130"}),
    ("-1E-130", {"N": "-1E-130"}),
    ("9.9999999999999999999999999999999999999E+125", {"N": "9.9999999999999999999999999999999999999E+125"}),
    ("9" * 38, {"N": "9" * 38}),
    ("-2.5" + "0" * 60, {"N": "-2.5" + "0" * 60}),  # scale-only zeros fit 38 digits after normalize
    ("0E+300", {"N": "0"}),
])
def test_number_range_edges_serialize_as_n(text, wire):
    from connectors.dynamodb_writer import _to_attr

    attr = _to_attr(text, "N")
    assert set(attr) == {"N"} and Decimal(attr["N"]) == Decimal(wire["N"]), attr


@pytest.mark.parametrize("text", ["1E-131", "1E+126", "-1e+300", "1" * 39, "1.00000000000000000000000000000000000001"])
@pytest.mark.parametrize("wire", ["N", "DOUBLE", "NUMERIC(12,6)"])
def test_values_outside_the_number_range_are_refused_never_text(text, wire):
    from connectors.dynamodb_writer import DynamoNumberRangeError, _to_attr

    if wire == "NUMERIC(12,6)":
        # A parameterized numeric spelling still never stores the number as S.
        with pytest.raises(ValueError):
            _to_attr(text, wire)
        return
    with pytest.raises(DynamoNumberRangeError):
        _to_attr(text, wire)
