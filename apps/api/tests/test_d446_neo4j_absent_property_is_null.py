"""DW-D446: a Neo4j node that lacks a property loads that column as NULL.

Round 82: a Neo4j label built from the 30-row seed (NULL properties omitted,
as Neo4j stores them) failed into PostgreSQL, SQL Server and Qdrant with
"EMPTY_VALUE_NOT_NULLABLE ... row 23 payload→payload: Empty value cannot
coerce to json". The reader spelled an absent property as ``""`` — the
spelling of a real empty string — so Validate and the writer saw an empty
value where the node simply had no property. It is now SQL NULL — Neo4j's
own NULL, since the reader returns whole nodes — so an upsert also clears a
property removed since the last run (review H1); a real ``""`` stays ``""``.

The graph is served by a fake HTTP Cypher endpoint (no Neo4j in CI); the
destination is a live PostgreSQL (skipped when PG* is not configured).
"""

from __future__ import annotations

import json
import os
import re
from decimal import Decimal
from unittest.mock import patch

import pytest

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")

from connectors import neo4j  # noqa: E402
from services.value_serializer import DF_MISSING_SENTINEL, SQL_NULL_SENTINEL  # noqa: E402
from tests.r13_mapping_harness import (  # noqa: E402
    drop,
    endpoint,
    execute,
    isolated,  # noqa: F401 - fixture
    run_sql,
    token,
)

LABEL = "D446Item"
NO_PAYLOAD = {4, 11, 17, 23, 29}
NO_AMOUNT = {6, 17, 25}


def _node(i: int, *, empty_payload: bool = False) -> dict:
    props: dict = {"id": i, "name": f"item {i}"}
    if i not in NO_AMOUNT:
        props["amount"] = f"{i}.25"
    if empty_payload and i == 8:
        props["payload"] = ""
    elif i not in NO_PAYLOAD:
        props["payload"] = json.dumps({"k": i, "tags": ["a", "b"]})
    return props


def _graph(nodes: list[dict]):
    """A stand-in for the HTTP Cypher API, answering the reader's statements."""

    def run(_url, _user, _password, statement, timeout=30.0):  # noqa: ARG001
        if "db.labels()" in statement:
            return {"results": [{"columns": ["label"], "data": [{"row": [LABEL]}]}]}
        if "count(" in statement.lower():
            return {"results": [{"columns": ["c"], "data": [{"row": [len(nodes)]}]}]}
        if "MATCH (n" in statement and "props" in statement:
            skip = int(re.search(r"SKIP (\d+)", statement).group(1))
            limit = int(re.search(r"LIMIT (\d+)", statement).group(1))
            page = nodes[skip : skip + limit]
            return {
                "results": [
                    {
                        "columns": ["_neo4j_element_id", "_neo4j_labels", "props"],
                        "data": [
                            {"row": [f"4:d446:{p['id']}", [LABEL], p]} for p in page
                        ],
                    }
                ]
            }
        return {"results": [{"columns": ["ok"], "data": [{"row": [1]}]}]}

    return run


def test_absent_property_is_sql_null_and_empty_string_stays_empty():
    nodes = [_node(i, empty_payload=True) for i in range(1, 31)]
    with patch.object(neo4j, "_run_cypher", _graph(nodes)):
        batch = neo4j.read_object(cfg={"host": "graph.example.test"}, object=LABEL, limit=50)
    col = batch.headers.index("payload")
    amt = batch.headers.index("amount")
    by_id = {int(r[batch.headers.index("id")]): r for r in batch.rows}
    # The reader returns whole nodes: an absent property is Neo4j's NULL (a
    # known value), not a "not read" pad an upsert would skip.
    for i in NO_PAYLOAD:
        assert by_id[i][col] == SQL_NULL_SENTINEL, i
    for i in NO_AMOUNT:
        assert by_id[i][amt] == SQL_NULL_SENTINEL, i
    assert by_id[8][col] == ""  # a real empty string is not absence
    assert by_id[1][col].startswith("{")


def test_cypher_null_in_a_custom_projection_is_sql_null():
    body = {"results": [{"columns": ["n.payload"], "data": [{"row": [None]}, {"row": ["x"]}]}]}
    _headers, rows = neo4j._extract_rows(body)
    assert rows == [[SQL_NULL_SENTINEL], ["x"]]


def _landed(table: str) -> dict[int, tuple]:
    rows = run_sql(
        "postgresql",
        f'SELECT "id", "amount", "payload" FROM "{table}"',  # nosec B608
    )
    return {int(r[0]): (r[1], r[2]) for r in rows}


def test_sparse_label_loads_every_node_with_null_where_absent_pg(isolated):
    """AC-1 / test notes: 30 nodes, 5 lack payload, 3 lack amount → 30 rows."""
    table = f"d446_{token()}"
    nodes = [_node(i) for i in range(1, 31)]
    dest = endpoint("postgresql", table)
    try:
        with patch.object(neo4j, "_run_cypher", _graph(nodes)):
            result = execute(
                isolated,
                endpoint_for_graph(),
                dest,
                sync_mode="full_refresh_overwrite",
                validation_mode="balanced",
            )
        assert result.success, result.error
        landed = _landed(table)
        assert len(landed) == 30
        for i in range(1, 31):
            amount, payload = landed[i]
            if i in NO_PAYLOAD:
                assert payload is None, (i, payload)
            else:
                value = payload if isinstance(payload, (dict, list)) else json.loads(payload)
                assert value == {"k": i, "tags": ["a", "b"]}, (i, payload)
            if i in NO_AMOUNT:
                assert amount is None, (i, amount)
            else:
                assert Decimal(str(amount)) == Decimal(f"{i}.25"), (i, amount)
    finally:
        drop("postgresql", table)


def _validate(nodes: list[dict]) -> str:
    """Validate's sample cast of the label, payload mapped to a nullable json column."""
    from services.preflight_service import run_file_preflight

    with patch.object(neo4j, "_run_cypher", _graph(nodes)):
        batch = neo4j.read_object(cfg={"host": "graph.example.test"}, object=LABEL, limit=50)
    rows = [dict(zip(batch.headers, r)) for r in batch.rows]
    result = run_file_preflight(
        columns=["id", "payload"],
        column_types={"id": "INTEGER", "payload": "JSON"},
        row_count=len(rows),
        mappings=[
            {"source": "id", "target": "id", "confidence": 0.95,
             "target_type": "BIGINT", "transform": "integer", "create_new": True},
            {"source": "payload", "target": "payload", "confidence": 0.95,
             "target_type": "JSONB", "transform": "json", "create_new": True},
        ],
        destination_connected=True,
        source_connected=True,
        source_kind="database",
        source_format="neo4j",
        sync_mode="full_refresh_overwrite",
        sample_rows=[{"id": r["id"], "payload": r["payload"]} for r in rows],
        confidence_threshold=0.85,
        validation_mode="balanced",
        destination_column_types={},
        destination_table_exists=False,
        destination_can_create=True,
        destination_can_write=True,
        destination_db_type="postgresql",
        schema_policy="manual_review",
    )
    return json.dumps(result.get("gates") or [], default=str)


def test_validate_reports_absent_properties_as_nulls_not_cast_failures():
    """AC-3: the sparse label samples clean — no EMPTY_VALUE_NOT_NULLABLE."""
    gates = _validate([_node(i) for i in range(1, 31)])
    assert "EMPTY_VALUE_NOT_NULLABLE" not in gates
    assert "Empty value cannot coerce" not in gates


def test_an_empty_string_payload_is_still_refused_as_an_empty_value():
    """AC-2: a real "" into a json column is still a cast failure, named empty."""
    gates = _validate([_node(i, empty_payload=True) for i in range(1, 31)])
    assert "Empty value cannot coerce to json" in gates
    assert "row 8" in gates or "payload" in gates


def _note_rows(table: str) -> dict[str, object]:
    return {
        str(code): note
        for code, note in run_sql(
            "postgresql", f'SELECT "code", "note" FROM "{table}"'  # nosec B608
        )
    }


@pytest.mark.parametrize(
    "skip_preflight",
    [pytest.param(True, id="no-preflight"), pytest.param(False, id="lenient-preflight")],
)
def test_upsert_rerun_clears_a_property_removed_from_the_node_pg(isolated, skip_preflight):
    """Review H1: run 1 upserts code=A note='hello'; the property is then
    removed from the node (Neo4j's NULL). Run 2, keyed on code, must land
    note=NULL — not keep 'hello' and report green."""
    table = f"d446u_{token()}"
    dest = endpoint("postgresql", table)
    contract = [{"name": LABEL, "primary_key": ["code"], "sync_mode": "upsert", "selected": True}]
    runs = (
        [{"id": 1, "code": "A", "note": "hello"}, {"id": 2, "code": "B", "note": "kept"}],
        [{"id": 1, "code": "A"}, {"id": 2, "code": "B", "note": "kept"}],
    )
    try:
        for run, nodes in enumerate(runs, start=1):
            with patch.object(neo4j, "_run_cypher", _graph(nodes)):
                result = execute(
                    isolated,
                    endpoint_for_graph(),
                    dest,
                    sync_mode="upsert",
                    stream_contracts=contract,
                    skip_preflight=skip_preflight,
                    validation_mode="lenient",
                )
            assert result.success, f"run {run}: {result.error}"
            if run == 1:
                assert _note_rows(table) == {"A": "hello", "B": "kept"}
        assert _note_rows(table) == {"A": None, "B": "kept"}
    finally:
        drop("postgresql", table)


def endpoint_for_graph():
    from src.transfer.models import EndpointConfig

    return EndpointConfig(
        kind="database",
        format="neo4j",
        host="graph.example.test",
        port=7474,
        database="neo4j",
        table=LABEL,
    )


def test_other_schemaless_sources_already_keep_absent_distinct_from_empty():
    """Audit: Mongo documents and JSON/NDJSON records follow the same rule."""
    from connectors.mongodb_reader import _project_doc_row
    from services.value_serializer import project_row_cells

    assert _project_doc_row({"id": 1, "note": ""}, ["id", "note", "payload"]) == [
        "1", "", DF_MISSING_SENTINEL,
    ]
    assert project_row_cells({"id": 1, "note": "", "x": None}, ["id", "note", "payload", "x"]) == [
        "1", "", DF_MISSING_SENTINEL, SQL_NULL_SENTINEL,
    ]
