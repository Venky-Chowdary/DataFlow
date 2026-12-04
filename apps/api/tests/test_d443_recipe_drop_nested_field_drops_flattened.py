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


def _read(docs: list[dict], cfg: dict | None = None):
    """The MongoDB reader's own page projection (flattening on, as by default)."""
    from connectors.mongodb_reader import _page_docs_to_batch

    return _page_docs_to_batch(
        [dict(d) for d in docs], cfg=dict(cfg or {}), columns=None, offset=0, total=len(docs)
    )


def _reader_rows(docs: list[dict]) -> tuple[list[str], list[dict]]:
    batch = _read(docs)
    return list(batch.headers), [dict(zip(batch.headers, r)) for r in batch.rows]


def _record(docs: list[dict]) -> dict:
    """The reader's own flatten record for the page (real sub-documents only)."""
    return (_read(docs).meta or {})["flatten_record"]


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
    runner = _open_shape_runner(_request(), headers, None, _record(_docs()))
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

    headers, _rows = _reader_rows(_docs())
    runner = _open_shape_runner(_request(), headers, None, _record(_docs()))
    assert runner.recipe_hash == ShapeRecipe.parse(RECIPE).recipe_hash


def test_a_relational_source_keeps_its_own_prefixed_columns():
    """A PostgreSQL json column ``payload`` and a real ``payload_k`` are unrelated:
    a relational reader keeps no flatten record, so nothing is dropped with it."""
    headers, rows = _reader_rows(_docs())
    runner = _open_shape_runner(_request("postgresql"), headers, None, None)
    assert CHILDREN <= set(runner.output_columns)
    assert CHILDREN <= set(runner.records(rows)[0])


def test_flatten_nested_off_records_nothing_to_drop():
    """M3: the connector's own config — flatten_nested=false — is honoured."""
    assert _read(_docs(), {"flatten_nested": False}).meta is None


def test_validate_image_shows_the_columns_execute_writes():
    from services.shape_preflight import shaped_preflight_image

    headers, rows = _reader_rows(_docs())
    image = shaped_preflight_image(
        RECIPE,
        columns=headers,
        column_types={h: "TEXT" for h in headers},
        sample_rows=rows,
        typed_values=True,
        flatten_record=_record(_docs()),
    )
    assert not (CHILDREN | {"payload", "long_txt"}) & set(image.columns), image.columns
    assert "payload_id" in image.columns


def test_dropping_a_nested_object_child_drops_its_own_children_only():
    from services.shape_models import ShapeRecipe

    headers, _rows = _reader_rows(_docs())
    recipe = ShapeRecipe.parse(
        {"steps": [{"op": "drop_column", "column": "payload_nested"}]},
        source_columns=headers,
        column_lineage=_record(_docs())["lineage"],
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
    runner = _open_shape_runner(_request(), headers, None, _record(_docs()))
    padded = headers + ["memo", "qty_x2"]
    page = [[r.get(h, DF_MISSING_SENTINEL) for h in padded] for r in rows]
    out_headers, out_rows = runner.fork().matrix(padded, page)
    memo = out_headers.index("memo")
    assert [r[memo] for r in out_rows] == [f"note {i}" for i in range(10, 31)]


def test_the_reader_record_never_walks_a_json_looking_string():
    """Review M1: only a real sub-document has children; a string is a string."""
    record = _record([{"_id": 1, "note": '{"x": 5}', "note_x": "real"}])
    assert record["lineage"] == {}
    assert {"note", "note_x"} <= set(record["fields"])


def test_each_page_folds_its_own_record_into_the_drops():
    """Review L1: the first page (the sample) has no payload sub-document; a
    later page's own record drops the children it flattened."""
    first = [d for d in _docs() if "payload" not in d]
    later = [d for d in _docs() if "payload" in d]
    headers, _ = _reader_rows(_docs())
    runner = _open_shape_runner(_request(), headers, None, _record(first))
    assert CHILDREN <= set(runner.output_columns)
    page = _read(later)
    runner.observe_flatten_record(page.meta["flatten_record"])
    out_headers, _rows = runner.matrix(page.headers, page.rows)
    assert not CHILDREN & set(out_headers)
    assert set(runner.implicit_drops()) == CHILDREN
    # The proof's re-read runner starts from what the write pass observed.
    assert not CHILDREN & set(runner.fork().output_columns)


def test_a_child_that_is_also_a_literal_field_is_refused_not_dropped():
    from services.shape_models import ShapeError

    docs = [{"_id": 1, "payload": {"k": 1}}, {"_id": 2, "payload_k": "real"}]
    headers, _ = _reader_rows(docs)
    with pytest.raises(ShapeError, match="payload_k is also a field of its own"):
        _open_shape_runner(
            TransferRequest(
                source=EndpointConfig(kind="database", format="mongodb", collection="c"),
                destination=EndpointConfig(kind="database", format="postgresql", table="t"),
                shape_recipe={"steps": [{"op": "drop_column", "column": "payload"}]},
            ),
            headers,
            None,
            _record(docs),
        )


@pytest.mark.parametrize(
    "later",
    [
        {"op": "keep_columns", "options": {"columns": ["_id", "payload_k"]}},
        {"op": "concat_columns", "options": {"columns": ["_id", "payload_k"], "to": "both"}},
        {"op": "rename_column", "column": "payload_k", "options": {"to": "k"}},
    ],
    ids=["keep_columns", "concat_columns", "rename_column"],
)
def test_a_step_naming_a_dropped_child_is_refused_at_execute_as_at_validate(later):
    """Review round 3 LOW: Validate refuses ``keep_columns [payload_k]`` after
    ``drop_column payload`` (the column is gone at that point). At Execute the
    sub-document can first appear on a later page — the step was then silently
    emptied instead of refused."""
    from services.shape_models import ShapeError, ShapeRecipe

    recipe = {"steps": [{"op": "drop_column", "column": "payload"}, later]}
    headers, _ = _reader_rows(_docs())
    with pytest.raises(ShapeError, match="'payload_k' is not available at this point"):
        ShapeRecipe.parse(recipe, source_columns=headers, column_lineage=_record(_docs())["lineage"])
    first = [d for d in _docs() if "payload" not in d]
    request = _request()
    request.shape_recipe = recipe
    runner = _open_shape_runner(request, headers, None, _record(first))
    page = _read([d for d in _docs() if "payload" in d])
    with pytest.raises(ShapeError, match="'payload_k' is not available at this point"):
        runner.observe_flatten_record(page.meta["flatten_record"])


def test_a_dropped_child_remade_by_a_later_step_may_be_kept():
    from services.shape_models import ShapeRecipe

    recipe = ShapeRecipe.parse(
        {
            "steps": [
                {"op": "drop_column", "column": "payload"},
                {"op": "constant_column", "options": {"to": "payload_k", "value": "x"}},
                {"op": "keep_columns", "options": {"columns": ["_id", "payload_k"]}},
            ]
        }
    )
    from services.shape_engine import ShapeEngine

    engine = ShapeEngine(recipe)
    engine.observe_flatten_record(_record(_docs()))  # no refusal: step 2 made it again


_RENAME = {"steps": [{"op": "rename_column", "column": "note", "options": {"to": "memo"}}]}


@pytest.mark.parametrize("columns", [["id", "note", "memo"], ["id", "memo", "note"]])
def test_a_rename_onto_an_existing_source_column_is_refused_at_parse(columns):
    """Review M4: a source with both ``note`` and ``memo`` — renaming note → memo
    would lose one of the two real values, in either column order."""
    from services.shape_models import ShapeError, ShapeRecipe

    with pytest.raises(ShapeError, match="'memo' already exists"):
        ShapeRecipe.parse(_RENAME, source_columns=columns)
    # Dropping (or renaming away) the existing column first is the explicit way.
    ShapeRecipe.parse(
        {"steps": [{"op": "drop_column", "column": "memo"}, *_RENAME["steps"]]},
        source_columns=columns,
    )


@pytest.mark.parametrize(
    "row",
    [
        {"id": "1", "note": "n1", "memo": "real memo"},
        {"id": "1", "memo": "real memo", "note": "n1"},
    ],
    ids=["note-first", "memo-first"],
)
def test_a_rename_never_overwrites_a_real_value_in_a_schemaless_row(row):
    """Columns the parse did not know (a schemaless page) still never lose a value."""
    from services.shape_engine import ShapeEngine, ShapeRowError
    from services.shape_models import ShapeRecipe

    engine = ShapeEngine(ShapeRecipe.parse(_RENAME))
    with pytest.raises(ShapeRowError, match="already has a 'memo' value"):
        engine.apply_batch([dict(row)])


@pytest.mark.parametrize(
    "row",
    [
        {"id": "1", "note": "n1", "memo": "__DF_MISSING__"},
        {"id": "1", "memo": "__DF_MISSING__", "note": "n1"},
    ],
    ids=["note-first", "memo-first"],
)
def test_a_rename_wins_over_an_absent_pad_in_either_order(row):
    from services.shape_engine import ShapeEngine
    from services.shape_models import ShapeRecipe

    out = ShapeEngine(ShapeRecipe.parse(_RENAME)).apply_batch([dict(row)])
    assert [dict(r) for r in out] == [{"id": "1", "memo": "n1"}]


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


def _live(mongo_coll, engine_jobs, docs, recipe=RECIPE, *, tamper=None, **request):
    """Run docs → a fresh PostgreSQL table through the engine; (result, table)."""
    import src.transfer.engine as engine_mod
    from src.transfer.engine import UniversalTransferEngine
    from tests.test_d190_d194_d197_declared_string_types_e2e import PG, _drop, _pg

    _pg().close()
    mongo_coll.insert_many([dict(d) for d in docs])
    table = mongo_coll.name + "_pg"
    _drop(table)
    if tamper is not None:
        original = engine_mod.run_reconciliation

        def _tampered(*args, **kwargs):
            tamper(table)
            return original(*args, **kwargs)

        engine_mod.run_reconciliation = _tampered
    request.setdefault("skip_preflight", True)
    try:
        req = TransferRequest(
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
            validation_mode="balanced",
            shape_recipe=recipe,
            **request,
        )
        job_id = "d443" + uuid.uuid4().hex[:12]
        engine_jobs.update_job_status(job_id, "pending", transfer_request={})
        return UniversalTransferEngine().execute_tracked(req, job_id), table
    finally:
        if tamper is not None:
            engine_mod.run_reconciliation = original


def _columns(table: str) -> set[str]:
    from tests.test_d190_d194_d197_declared_string_types_e2e import _pg_column_types

    return set(_pg_column_types(table))


def _drop_pg(table: str) -> None:
    from tests.test_d190_d194_d197_declared_string_types_e2e import _drop

    _drop(table)


def test_live_mongodb_recipe_drops_payload_children_and_the_proof_passes(mongo_coll, engine_jobs):
    from tests.test_d190_d194_d197_declared_string_types_e2e import _pg_rows

    result, table = _live(mongo_coll, engine_jobs, _docs())
    try:
        assert result.success, result.error
        columns = _columns(table)
        assert not (CHILDREN | {"payload", "long_txt"}) & columns, sorted(columns)
        assert {"id", "name", "qty", "memo", "qty_x2"} <= columns
        assert len(_pg_rows(table, ["id"], "id")) == 21
    finally:
        _drop_pg(table)


def test_live_mongodb_a_json_looking_string_is_not_a_sub_document(mongo_coll, engine_jobs):
    """Review M1 case 1: ``note`` is the *string* '{"x": 5}' and ``note_x`` a real
    field. Dropping ``note`` must keep ``note_x`` — no string is ever re-parsed."""
    from tests.test_d190_d194_d197_declared_string_types_e2e import _pg_rows

    docs = [{"_id": i, "id": i, "note": '{"x": 5}', "note_x": f"real {i}"} for i in range(1, 11)]
    recipe = {"steps": [{"op": "drop_column", "column": "note"}]}
    result, table = _live(mongo_coll, engine_jobs, docs, recipe)
    try:
        assert result.success, result.error
        assert "note" not in _columns(table)
        assert _pg_rows(table, ["id", "note_x"], "id") == [(i, f"real {i}") for i in range(1, 11)]
    finally:
        _drop_pg(table)


def test_live_mongodb_a_literal_field_colliding_with_a_flattened_child_is_refused(
    mongo_coll, engine_jobs
):
    """Review M1 case 2: one document has ``payload: {k}``, another a literal
    ``payload_k``. Dropping ``payload`` cannot tell them apart: refused by
    name before anything is written, never a silent delete of the real field."""
    docs = [
        {"_id": i, "id": i, **({"payload": {"k": i}} if i % 2 else {"payload_k": f"lit{i}"})}
        for i in range(1, 11)
    ]
    recipe = {"steps": [{"op": "drop_column", "column": "payload"}]}
    result, table = _live(mongo_coll, engine_jobs, docs, recipe)
    try:
        assert not result.success
        assert "payload_k" in str(result.error) and "field of its own" in str(result.error)
        assert not _columns(table)  # nothing was created or written
    finally:
        _drop_pg(table)


def test_live_mongodb_rename_then_drop_drops_the_original_fields_children(mongo_coll, engine_jobs):
    """Review L1: ``rename payload → p`` then ``drop p`` drops payload_* too."""
    recipe = {
        "steps": [
            {"op": "rename_column", "column": "payload", "options": {"to": "p"}},
            {"op": "drop_column", "column": "p"},
        ]
    }
    result, table = _live(mongo_coll, engine_jobs, _docs(), recipe)
    try:
        assert result.success, result.error
        columns = _columns(table)
        assert not (CHILDREN | {"payload", "p"}) & columns, sorted(columns)
        assert {"payload_id", "note", "long_txt"} <= columns
    finally:
        _drop_pg(table)


def test_live_mongodb_children_the_sample_never_saw_are_still_dropped(mongo_coll, engine_jobs):
    """Review L1: the first 120 documents (Execute's whole sample) carry no
    payload sub-document; the last 30 do. The reader's record over the read —
    not the sample — decides, so no payload_* column is written."""
    docs = []
    for i in range(1, 151):
        doc = {"_id": i, "id": i, "name": f"n{i}", "payload_id": f"real{i}"}
        if i > 120:
            doc["payload"] = {"k": i, "nested": {"a": [i]}, "s": f"s{i}"}
        docs.append(doc)
    recipe = {"steps": [{"op": "drop_column", "column": "payload"}]}
    result, table = _live(mongo_coll, engine_jobs, docs, recipe)
    try:
        assert result.success, result.error
        columns = _columns(table)
        assert not (CHILDREN | {"payload"}) & columns, sorted(columns)
        assert "payload_id" in columns
    finally:
        _drop_pg(table)


_MAPPED = ["id", "name", "qty", "memo", "qty_x2", "payload_id"]


def test_live_mongodb_unmapped_id_is_never_written(mongo_coll, engine_jobs):
    """AC-2: a plan that does not map ``_id`` either declares it omitted (and
    it is not written) or the run refuses before writing, naming ``_id``."""
    mappings = [{"source": c, "target": c, "confidence": 1.0} for c in _MAPPED]
    refused, table = _live(mongo_coll, engine_jobs, _docs(), mappings=mappings)
    try:
        assert not refused.success
        assert "_id" in str(refused.error) and "Nothing was written" in str(refused.error)
        assert not _columns(table)
    finally:
        _drop_pg(table)
    mongo_coll.delete_many({})
    omitted = mappings + [{"source": "_id", "target": "", "intentional_omit": True}]
    result, table = _live(mongo_coll, engine_jobs, _docs(), mappings=omitted)
    try:
        assert result.success, result.error
        assert _columns(table) == set(_MAPPED)
    finally:
        _drop_pg(table)


def test_live_mongodb_a_failed_proof_names_what_was_left_and_how_to_remove_it(
    mongo_coll, engine_jobs
):
    """AC-4: a run that fails its proof after writing says what it left on the
    destination (table, rows) and how to remove it."""
    from tests.test_d190_d194_d197_declared_string_types_e2e import _pg

    def tamper(table: str) -> None:
        conn = _pg()
        try:
            with conn.cursor() as cur:
                cur.execute(f'UPDATE public."{table}" SET "memo" = %s WHERE "id" = 20', ("x",))  # nosec B608
            conn.commit()
        finally:
            conn.close()

    result, table = _live(mongo_coll, engine_jobs, _docs(), tamper=tamper)
    try:
        assert not result.success
        text = f"{getattr(result, 'message', '')} {result.error}"
        assert f"Data kept at public.{table} (21 row(s))" in text, text
        assert "drop the table if it is not wanted" in text, text
        assert _columns(table)  # the rows stayed for inspection
    finally:
        _drop_pg(table)


# ── M3: /preflight/run reads the drop lineage from the source's own reader ──


@pytest.fixture
def api_client(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient

    from src.main import app
    from tests import r4_route_harness as h

    h.isolate(tmp_path, monkeypatch)
    with TestClient(app) as c:
        yield c


def _validate_image(client, coll, docs, recipe=RECIPE, **source_config) -> dict:
    """POST /preflight/run as the web does: the Map columns and sample are the
    reader's projection; the recipe image comes back as ``transform_image``."""
    from tests.test_d190_d194_d197_declared_string_types_e2e import PG

    batch = _read(docs, source_config)
    rows = [dict(zip(batch.headers, r)) for r in batch.rows]
    body = {
        "dataset_name": coll.name,
        "columns": list(batch.headers),
        "column_types": {h: "TEXT" for h in batch.headers},
        "mappings": [{"source": h, "target": h} for h in batch.headers],
        "sample_rows": rows,
        "source_kind": "database",
        "source_type": "mongodb",
        "source_table": coll.name,
        "source_config": {
            "connection_string": "mongodb://127.0.0.1:27017",
            "database": "dataflow_test",
            "collection": coll.name,
            **source_config,
        },
        "dest_kind": "database",
        "dest_type": "postgresql",
        "dest_host": PG["host"],
        "dest_port": PG["port"],
        "dest_database": PG["dbname"],
        "dest_username": PG["user"],
        "dest_password": PG["password"],
        "dest_table": coll.name + "_pg",
        "sync_mode": "full_refresh_overwrite",
        "validation_mode": "balanced",
        "shape_recipe": recipe,
    }
    resp = client.post("/api/v1/preflight/run", json=body)
    assert resp.status_code == 200, resp.text[:2000]
    return resp.json()["transform_image"]


def test_live_mongodb_validate_run_drops_the_same_children_execute_drops(mongo_coll, api_client):
    """Review M3: the web's /preflight/run passed no source to the image, so
    Validate showed payload_* columns that Execute drops."""
    mongo_coll.insert_many(_docs())
    image = _validate_image(api_client, mongo_coll, _docs())
    assert not (CHILDREN | {"payload", "long_txt"}) & set(image["columns"]), image["columns"]
    assert {"payload_id", "memo", "qty_x2"} <= set(image["columns"])


def test_live_mongodb_validate_honours_flatten_nested_off(mongo_coll, api_client):
    """With the connector's flatten_nested=false the reader flattens nothing:
    a literal ``payload_k`` field is a column of its own and stays."""
    docs = [{"_id": i, "id": i, "payload": {"k": i}, "payload_k": f"lit{i}"} for i in range(1, 6)]
    mongo_coll.insert_many(docs)
    recipe = {"steps": [{"op": "drop_column", "column": "payload"}]}
    image = _validate_image(api_client, mongo_coll, docs, recipe, flatten_nested=False)
    assert "payload_k" in image["columns"] and "payload" not in image["columns"]


def test_live_mongodb_multi_collection_recipe_drops_each_streams_children(mongo_coll, engine_jobs):
    """Delta review gap (b): with two collections selected, each stream's own
    runner (and the design runner) folds the reader's flatten record — before,
    every row failed on "mapped source column 'payload_k' not found"."""
    from src.transfer.engine import UniversalTransferEngine
    from tests.test_d190_d194_d197_declared_string_types_e2e import PG, _pg

    other = mongo_coll.database[mongo_coll.name + "_b"]
    names = [mongo_coll.name, other.name]
    mongo_coll.insert_many(_docs())
    other.insert_many(_docs())
    _pg().close()
    recipe = {
        "steps": [{"op": "drop_column", "column": "payload", "source_table": n} for n in names]
    }
    request = TransferRequest(
        source=EndpointConfig(
            kind="database", format="mongodb", connection_string="mongodb://127.0.0.1:27017",
            database="dataflow_test", collection=names[0],
        ),
        destination=EndpointConfig(
            kind="database", format="postgresql", host=PG["host"], port=PG["port"],
            database=PG["dbname"], username=PG["user"], password=PG["password"],
            schema="public", table=names[0] + "_pg",
        ),
        sync_mode="full_refresh_overwrite",
        skip_preflight=True,
        validation_mode="balanced",
        shape_recipe=recipe,
        stream_contracts=[
            {"name": n, "selected": True, "sync_mode": "full_refresh_overwrite"} for n in names
        ],
    )
    job_id = "d443" + uuid.uuid4().hex[:12]
    engine_jobs.update_job_status(job_id, "pending", transfer_request={})
    try:
        result = UniversalTransferEngine().execute_tracked(request, job_id)
        assert result.success, result.error
        for name in names:
            columns = _columns(name)
            assert columns, f"{name} was not written"
            assert not (CHILDREN | {"payload"}) & columns, (name, sorted(columns))
            assert {"id", "payload_id", "note"} <= columns
    finally:
        other.drop()
        for name in names:
            _drop_pg(name)
            _drop_pg(name + "_pg")
