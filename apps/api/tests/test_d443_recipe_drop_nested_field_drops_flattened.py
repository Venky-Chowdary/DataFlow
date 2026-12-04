"""DW-D443: a recipe that drops a MongoDB document field drops every column flattened from it.

Round 80/81: the saved recipe (trim name, rename note → memo, derive qty_x2,
filter qty ≥ 50, drop_column long_txt, drop_column payload) was exact on
PostgreSQL sources, but on a MongoDB collection whose ``payload`` is a
sub-document the reader had flattened it into ``payload_k``,
``payload_nested``, ``payload_nested_a`` and ``payload_s``: ``drop_column``
removed ``payload`` alone, the four children were created and written, and
the proof (which compares the recipe's output columns) failed.

A dropped field is now dropped at every depth, using the flattener's own
lineage (never a name prefix: a real ``payload_id`` field stays), at Execute,
in the Validate image, and in the proof's re-parse.

The unit legs use the MongoDB reader's real page projection; the live leg
(MongoDB → PostgreSQL through the engine) runs where CI starts MongoDB.
"""

from __future__ import annotations

import socket
import uuid

import pytest

from src.transfer.engine_shape import _open_shape_runner
from src.transfer.models import EndpointConfig, TransferRequest

RECIPE = {
    "steps": [
        {"op": "trim", "column": "name"},
        {"op": "rename_column", "column": "note", "options": {"to": "memo"}},
        {"op": "derive_column", "options": {"to": "qty_x2", "expression": "[qty] * 2"}},
        {"op": "filter_rows", "options": {"condition": "[qty] >= 50", "keep": True}},
        {"op": "drop_column", "column": "long_txt"},
        {"op": "drop_column", "column": "payload"},
    ]
}
CHILDREN = {"payload_k", "payload_nested", "payload_nested_a", "payload_s"}


def _docs(n: int = 30) -> list[dict]:
    docs = []
    for i in range(1, n + 1):
        doc = {
            "_id": i,
            "id": i,
            "name": f"  item {i} ",
            "qty": i * 5,
            "note": f"note {i}",
            "long_txt": "x" * 40,
            "payload_id": f"real{i}",  # a real field that only shares the prefix
        }
        if i % 7 != 0:  # sparse: some documents carry no payload at all
            doc["payload"] = {"k": i, "nested": {"a": [1, 2, i]}, "s": f"s{i}"}
        docs.append(doc)
    return docs


def _reader_rows(docs: list[dict]) -> tuple[list[str], list[dict]]:
    """The MongoDB reader's own page projection (flattening on, as by default)."""
    from connectors.mongodb_reader import _page_docs_to_batch

    batch = _page_docs_to_batch(
        [dict(d) for d in docs], cfg={}, columns=None, offset=0, total=len(docs)
    )
    return list(batch.headers), [dict(zip(batch.headers, r)) for r in batch.rows]


def _request(fmt: str = "mongodb") -> TransferRequest:
    return TransferRequest(
        source=EndpointConfig(kind="database", format=fmt, database="db", collection="r80_mg"),
        destination=EndpointConfig(kind="database", format="postgresql", table="t"),
        shape_recipe=RECIPE,
    )


def test_reader_flattens_payload_into_the_columns_qa_saw():
    headers, _rows = _reader_rows(_docs())
    assert CHILDREN <= set(headers)
    assert {"payload", "payload_id", "_id"} <= set(headers)


def test_drop_column_on_a_document_field_drops_every_flattened_child():
    headers, rows = _reader_rows(_docs())
    runner = _open_shape_runner(_request(), headers, None, rows)
    out = runner.records(rows)
    expected = {"_id", "id", "name", "qty", "memo", "qty_x2", "payload_id"}
    assert set(runner.output_columns) == expected
    assert len(out) == 21  # qty >= 50 keeps ids 10..30
    for row in out:
        assert set(row) == expected, sorted(row)
    # The proof re-parses the recipe with the lineage the run used.
    report = runner.report()
    assert set(report["column_lineage"]) == CHILDREN
    from services.shape_models import ShapeRecipe

    again = ShapeRecipe.parse(
        RECIPE, source_columns=report["input_columns"], column_lineage=report["column_lineage"]
    )
    assert set(again.output_columns) == expected


def test_recipe_hash_is_unchanged_by_the_lineage():
    from services.shape_models import ShapeRecipe

    headers, rows = _reader_rows(_docs())
    runner = _open_shape_runner(_request(), headers, None, rows)
    assert runner.recipe_hash == ShapeRecipe.parse(RECIPE).recipe_hash


def test_a_relational_source_keeps_its_own_prefixed_columns():
    """A PostgreSQL json column ``payload`` and a real ``payload_k`` are unrelated."""
    headers, rows = _reader_rows(_docs())
    runner = _open_shape_runner(_request("postgresql"), headers, None, rows)
    assert CHILDREN <= set(runner.output_columns)


def test_validate_image_shows_the_columns_execute_writes():
    from services.shape_preflight import shaped_preflight_image

    headers, rows = _reader_rows(_docs())
    image = shaped_preflight_image(
        RECIPE,
        columns=headers,
        column_types={h: "TEXT" for h in headers},
        sample_rows=rows,
        typed_values=True,
        source_format="mongodb",
    )
    assert not (CHILDREN | {"payload", "long_txt"}) & set(image.columns), image.columns
    assert "payload_id" in image.columns


def test_dropping_a_nested_object_child_drops_its_own_children_only():
    from services.shape_models import ShapeRecipe

    headers, rows = _reader_rows(_docs())
    from services.flatten_protection import flatten_lineage

    recipe = ShapeRecipe.parse(
        {"steps": [{"op": "drop_column", "column": "payload_nested"}]},
        source_columns=headers,
        column_lineage=flatten_lineage(rows),
    )
    out = set(recipe.output_columns)
    assert not {"payload_nested", "payload_nested_a"} & out
    assert {"payload", "payload_k", "payload_s"} <= out


def test_rename_wins_over_an_absent_pad_of_its_target_on_the_proof_reread():
    """The checksum mismatch QA saw: the re-read page carried ``memo`` as an
    absent pad (the reader unions the run's known columns onto every page), and
    the rename ``note → memo`` was overwritten by it — every memo digested as
    missing while the destination held the notes."""
    from services.value_serializer import DF_MISSING_SENTINEL

    headers, rows = _reader_rows(_docs())
    runner = _open_shape_runner(_request(), headers, None, rows)
    padded = headers + ["memo", "qty_x2"]
    page = [[r.get(h, DF_MISSING_SENTINEL) for h in padded] for r in rows]
    out_headers, out_rows = runner.fork().matrix(padded, page)
    memo = out_headers.index("memo")
    assert [r[memo] for r in out_rows] == [f"note {i}" for i in range(10, 31)]


# ── live: MongoDB → PostgreSQL through the engine (CI starts MongoDB) ────────


def _up(port: int) -> bool:
    try:
        socket.create_connection(("127.0.0.1", port), timeout=1).close()
        return True
    except OSError:
        return False


@pytest.fixture
def mongo_coll():
    pymongo = pytest.importorskip("pymongo")
    if not _up(27017):
        pytest.skip("MongoDB not reachable on :27017")
    client = pymongo.MongoClient("mongodb://127.0.0.1:27017", serverSelectionTimeoutMS=3000)
    coll = client["dataflow_test"]["d443_" + uuid.uuid4().hex[:8]]
    try:
        yield coll
    finally:
        coll.drop()
        client.close()


@pytest.fixture
def engine_jobs(monkeypatch):
    import src.transfer.engine as engine_mod
    from tests.test_property2_golden_path_never_blocked import _FakeMongo

    class _Jobs(_FakeMongo):
        def update_job_fields(self, job_id, fields):
            status = (self.get_job(job_id) or {}).get("status", "running")
            return self.update_job_status(job_id, status, **fields)

    monkeypatch.setenv("DATAFLOW_JOB_STORE", "memory")
    monkeypatch.setenv("DATAFLOW_DISABLE_OBJECT_STORE", "1")
    monkeypatch.setenv("DATAFLOW_EGRESS_ALLOWLIST", "127.0.0.0/8,::1/128")
    fake = _Jobs()
    monkeypatch.setattr(engine_mod, "get_mongodb_service", lambda: fake)
    return fake


def test_live_mongodb_recipe_drops_payload_children_and_the_proof_passes(mongo_coll, engine_jobs):
    from src.transfer.engine import UniversalTransferEngine
    from tests.test_d190_d194_d197_declared_string_types_e2e import (
        PG,
        _drop,
        _pg,
        _pg_column_types,
        _pg_rows,
    )

    _pg().close()
    mongo_coll.insert_many(_docs())
    table = mongo_coll.name + "_pg"
    _drop(table)
    try:
        request = TransferRequest(
            source=EndpointConfig(
                kind="database", format="mongodb", connection_string="mongodb://127.0.0.1:27017",
                database="dataflow_test", collection=mongo_coll.name,
            ),
            destination=EndpointConfig(
                kind="database", format="postgresql", host=PG["host"], port=PG["port"],
                database=PG["dbname"], username=PG["user"], password=PG["password"],
                schema="public", table=table,
            ),
            sync_mode="full_refresh_overwrite",
            skip_preflight=True,
            validation_mode="balanced",
            shape_recipe=RECIPE,
        )
        job_id = "d443" + uuid.uuid4().hex[:12]
        engine_jobs.update_job_status(job_id, "pending", transfer_request={})
        result = UniversalTransferEngine().execute_tracked(request, job_id)
        assert result.success, result.error
        columns = set(_pg_column_types(table))
        assert not (CHILDREN | {"payload", "long_txt"}) & columns, sorted(columns)
        assert {"id", "name", "qty", "memo", "qty_x2"} <= columns
        assert len(_pg_rows(table, ["id"], "id")) == 21
    finally:
        _drop(table)
