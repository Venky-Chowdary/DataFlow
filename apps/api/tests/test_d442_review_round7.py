"""DW-D442 review round 7 (of 8aac64226): a multi-stream filter, sampled object keys, twins.

* BLOCKER — a schedule's one ``source_filter`` with two ``stream_contracts``
  was checked only against ``source_table``. On the stream without the column
  the predicate compared NULL: ``city is_null`` copied that stream whole and
  the run was green; ``eq`` / ``is_not_null`` failed "Source table is empty".
  Decision: a row filter on a multi-stream run applies to every selected
  stream, so every selected stream must have its column. The save binds each
  selected stream's catalog and answers 422 naming the stream; the run reads
  every selected stream's header before any stream writes and refuses naming
  the stream (``stream_multi`` -> ``multi_stream_filter_refusal``).
* MED — round 6 counted JSON / JSONL / XML objects as a complete column list
  at save (only document engines were "sampled"), but their catalog is the
  keys of the first records and the run (``columns_are_complete``) keeps a
  sparse field. The save now uses the run's rule.
* LOW — a filter name that folds onto two columns (PostgreSQL ``code`` and
  ``"CODE"``) saved while the catalog was unreachable was refused at run time
  as "does not exist"; the refusal now names both columns.

Live PostgreSQL legs are in ``test_d442_schedule_source_filter_live.py``.
"""

from __future__ import annotations

import sqlite3
import uuid
from types import SimpleNamespace

import pytest

from src.transfer.models import EndpointConfig, TransferRequest
from tests.test_d442_review_round2 import _body, _client, _run_doc, _world
from tests.test_multi_stream_append_reconcile import job_store  # noqa: F401


def _exec(path, sql, rows=None) -> None:
    conn = sqlite3.connect(str(path))
    with conn:
        if rows is not None:
            conn.executemany(sql, rows)
        else:
            conn.execute(sql)
    conn.close()


def _count(db, table: str) -> int | None:
    conn = sqlite3.connect(str(db))
    try:
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE name = ?", (table,)).fetchall():
            return None
        return conn.execute(f'SELECT count(*) FROM "{table}"').fetchone()[0]
    finally:
        conn.close()


def _maps(cols):
    return [{"source": c, "target": c, "source_type": "INTEGER" if c == "id" else "TEXT",
             "target_type": "INTEGER" if c == "id" else "TEXT", "confidence": 1.0,
             "assignment_strategy": "identity_passthrough"} for c in cols]


def _spec(op: str, column: str) -> dict:
    return {"column": column, "op": op, **({"value": "eu"} if op == "eq" else {})}


def _engine_run(store, request):
    from src.transfer.engine import UniversalTransferEngine

    job_id = "r7" + uuid.uuid4().hex[:12]
    store.update_job_status(job_id, "pending", transfer_request={})
    return UniversalTransferEngine().execute_tracked(request, job_id)


def _two_tables(tmp_path, *, orders_has_region: bool):
    src, dst = tmp_path / "s.sqlite", tmp_path / "d.sqlite"
    _exec(src, "CREATE TABLE people (id INTEGER PRIMARY KEY, label TEXT, region TEXT)")
    _exec(src, "INSERT INTO people VALUES (?,?,?)", [(i, f"l{i}", "eu" if i % 2 else None) for i in range(1, 7)])
    if orders_has_region:
        _exec(src, "CREATE TABLE orders (id INTEGER PRIMARY KEY, label TEXT, region TEXT)")
        _exec(src, "INSERT INTO orders VALUES (?,?,?)", [(i, f"o{i}", "eu" if i <= 2 else None) for i in range(1, 6)])
    else:
        _exec(src, "CREATE TABLE orders (id INTEGER PRIMARY KEY, label TEXT)")
        _exec(src, "INSERT INTO orders VALUES (?,?)", [(i, f"o{i}") for i in range(1, 6)])
    return src, dst


def _multi_request(src, dst, spec, *, orders_cols, orders_selected=True) -> TransferRequest:
    return TransferRequest(
        source=EndpointConfig(kind="database", format="sqlite", database=str(src), table="people"),
        destination=EndpointConfig(kind="database", format="sqlite", database=str(dst), table="people"),
        sync_mode="full_refresh_overwrite",
        stream_contracts=[
            {"name": "people", "primary_key": ["id"], "selected": True, "mappings": _maps(["id", "label", "region"])},
            {"name": "orders", "primary_key": ["id"], "selected": orders_selected, "mappings": _maps(orders_cols)},
        ],
        source_filter=spec, validation_mode="strict",
    )


def _assert_refused_naming_orders(error: str, column: str) -> None:
    assert f"Filter column '{column}' does not exist in stream 'orders'" in error, error
    assert "every selected stream must have the filter's column" in error, error
    assert "Nothing was written to any stream" in error, error


# ------------------------------------------------- BLOCKER: the run (SQLite engine e2e)


@pytest.mark.parametrize("op", ["is_null", "eq", "is_not_null"])
def test_a_multi_stream_run_whose_second_stream_lacks_the_filter_column_is_refused_before_any_write(
    tmp_path, job_store, op,  # noqa: F811
):
    """``region is_null`` with ``orders`` lacking ``region`` copied all 5 orders rows
    and the run succeeded; ``eq`` failed "Source table is empty"."""
    src, dst = _two_tables(tmp_path, orders_has_region=False)
    res = _engine_run(job_store, _multi_request(src, dst, _spec(op, "region"), orders_cols=["id", "label"]))
    assert res.success is False
    _assert_refused_naming_orders(str(res.error), "region")
    assert "Columns stream 'orders' has: id, label" in str(res.error)
    # Checked up front: the first stream (which has the column) wrote nothing either.
    assert _count(dst, "people") is None and _count(dst, "orders") is None


def test_a_multi_stream_filter_name_folding_onto_two_columns_names_both(tmp_path, job_store):  # noqa: F811
    from services.filter_column_presence import multi_stream_filter_refusal

    src, _dst = _two_tables(tmp_path, orders_has_region=False)
    source = EndpointConfig(kind="database", format="sqlite", database=str(src), table="people")
    # SQLite has no case twins; the header reader is the seam the run uses.
    import services.filter_column_presence as presence

    headers = {"people": ["id", "region"], "orders": ["id", "region", "REGION"]}
    original = presence._stream_header
    presence._stream_header = lambda endpoint, table: headers[table]
    try:
        reason = multi_stream_filter_refusal(source, {"column": "Region", "op": "is_null"},
                                             [("people", None), ("orders", None)])
    finally:
        presence._stream_header = original
    assert "Filter column 'Region' matches 2 columns of stream 'orders'" in reason, reason
    assert "(region, REGION)" in reason and "people" not in reason.split("A row filter")[0]


@pytest.mark.parametrize("op", ["is_null", "eq"])
def test_a_multi_stream_run_where_every_stream_has_the_column_filters_each_stream(tmp_path, job_store, op):  # noqa: F811
    src, dst = _two_tables(tmp_path, orders_has_region=True)
    res = _engine_run(job_store, _multi_request(src, dst, _spec(op, "REGION"),
                                                orders_cols=["id", "label", "region"]))
    assert res.success is True, res.error
    # people: region eu on odd ids (3 rows), NULL on even (3); orders: eu on 1-2, NULL on 3-5.
    assert (_count(dst, "people"), _count(dst, "orders")) == ((3, 3) if op == "is_null" else (3, 2))


def test_a_deselected_stream_without_the_column_does_not_block_the_run(tmp_path, job_store):  # noqa: F811
    """Only selected streams are read, so only they must have the column."""
    src, dst = _two_tables(tmp_path, orders_has_region=False)
    tables = tmp_path / "s.sqlite"
    _exec(tables, "CREATE TABLE extra (id INTEGER PRIMARY KEY, label TEXT, region TEXT)")
    _exec(tables, "INSERT INTO extra VALUES (?,?,?)", [(1, "x", None), (2, "y", "eu")])
    req = _multi_request(src, dst, _spec("is_null", "region"), orders_cols=["id", "label"], orders_selected=False)
    req.stream_contracts.append({"name": "extra", "primary_key": ["id"], "selected": True,
                                 "mappings": _maps(["id", "label", "region"])})
    res = _engine_run(job_store, req)
    assert res.success is True, res.error
    assert (_count(dst, "people"), _count(dst, "extra"), _count(dst, "orders")) == (3, 1, None)


# ------------------------------------------------- BLOCKER: REST multi-stream e2e


def _rest_world(tmp_path, monkeypatch):
    src, dst, dst_db = _world(tmp_path, monkeypatch)
    _exec(tmp_path / "src.sqlite", 'CREATE TABLE "orders" (id INTEGER PRIMARY KEY, name TEXT)')
    _exec(tmp_path / "src.sqlite", 'INSERT INTO "orders" VALUES (?,?)', [(i, f"o{i}") for i in range(1, 6)])
    _exec(tmp_path / "src.sqlite", 'UPDATE "d442_src" SET city = NULL WHERE id % 2 = 0')
    return src, dst, dst_db


def _amap(cols):
    return [{"source": c, "target": c, "confidence": 1.0, "target_type": "TEXT",
             "assignment_strategy": "identity_passthrough"} for c in cols]


def _contracts(orders_selected: bool = True) -> list[dict]:
    return [
        {"name": "d442_src", "primary_key": ["id"], "selected": True, "mappings": _amap(["id", "name", "city"])},
        {"name": "orders", "primary_key": ["id"], "selected": orders_selected, "mappings": _amap(["id", "name"])},
    ]


@pytest.mark.parametrize("op", ["is_null", "is_not_null", "eq"])
def test_rest_multi_stream_schedule_whose_second_stream_lacks_the_filter_column_is_refused_at_save(
    tmp_path, monkeypatch, op,
):
    src, dst, _dst_db = _rest_world(tmp_path, monkeypatch)
    spec = {"column": "city", "op": op, **({"value": "c1"} if op == "eq" else {})}
    resp = _client().post("/schedules/", json=_body(src, dst, "d442_src", source_filter=spec,
                                                    stream_contracts=_contracts()))
    assert resp.status_code == 422, resp.text
    message = resp.json()["error"]["message"]
    assert "stream 'orders' has no column 'city' (columns it has: id, name)" in message, message
    assert "applies to every selected stream" in message and "Nothing was saved" in message


@pytest.mark.parametrize("op", ["is_null", "is_not_null"])
def test_rest_multi_stream_schedule_saved_without_a_catalog_is_refused_at_run_naming_the_stream(
    tmp_path, monkeypatch, op,
):
    """The reviewer's repro: saved (here: catalog unreachable) and run, ``orders``
    copied all 5 rows under ``city is_null`` with a green run."""
    import services.upsert_key_door as door

    src, dst, dst_db = _rest_world(tmp_path, monkeypatch)
    monkeypatch.setattr(door, "read_source_catalog", lambda *a, **k: None)
    resp = _client().post("/schedules/", json=_body(src, dst, "d442_src", source_filter={"column": "city", "op": op},
                                                    stream_contracts=_contracts()))
    assert resp.status_code == 201, resp.text
    doc = _run_doc(resp.json()["id"])
    assert doc.get("status") == "failed", doc.get("status")
    _assert_refused_naming_orders(str(doc.get("error") or ""), "city")
    assert _count(dst_db, "d442_src") is None and _count(dst_db, "orders") is None


def test_rest_multi_stream_schedule_with_the_stream_deselected_saves_and_runs(tmp_path, monkeypatch):
    src, dst, dst_db = _rest_world(tmp_path, monkeypatch)
    resp = _client().post("/schedules/", json=_body(src, dst, "d442_src", source_filter={"column": "city", "op": "is_null"},
                                                    stream_contracts=_contracts(orders_selected=False)))
    assert resp.status_code == 201, resp.text
    doc = _run_doc(resp.json()["id"])
    assert doc.get("status") == "completed", doc.get("error")
    assert _count(dst_db, "d442_src") == 15 and _count(dst_db, "orders") is None


def test_rest_patch_selecting_a_stream_without_the_filter_column_is_refused(tmp_path, monkeypatch):
    src, dst, _dst_db = _rest_world(tmp_path, monkeypatch)
    client = _client()
    resp = client.post("/schedules/", json=_body(src, dst, "d442_src", source_filter={"column": "city", "op": "is_null"},
                                                 stream_contracts=_contracts(orders_selected=False)))
    assert resp.status_code == 201, resp.text
    patched = client.patch(f"/schedules/{resp.json()['id']}", json={"stream_contracts": _contracts()})
    assert patched.status_code == 422, patched.text
    assert "stream 'orders' has no column 'city'" in patched.text


# ------------------------------------------------- BLOCKER: the save, per stream catalog


def _stream_catalogs(monkeypatch, catalogs: dict[str, dict]):
    import services.upsert_key_door as door

    monkeypatch.setattr(door, "read_source_catalog", lambda cid, table, *a, **k: catalogs.get(table))


def _cat(engine: str, *cols: str) -> dict:
    return {"columns": [{"name": c} for c in cols], "db_type": engine}


def _payload(streams: list[tuple[str, bool]], column: str = "city") -> dict:
    return {"source_connector_id": "c", "source_table": "a",
            "mappings": [{"source": "id", "target": "id"}],
            "source_filter": {"column": column, "op": "is_null"},
            "stream_contracts": [{"name": n, "selected": sel} for n, sel in streams]}


def test_save_binds_each_selected_stream_and_names_the_one_without_the_column(monkeypatch):
    from services.schedule_filter_binding import bind_schedule_filter
    from services.schedule_mapping_contract import SchedulePlanBlocked

    _stream_catalogs(monkeypatch, {"a": _cat("postgresql", "id", "city"), "b": _cat("postgresql", "id", "City"),
                                   "c": _cat("postgresql", "id"), "d": _cat("postgresql", "id")})
    with pytest.raises(SchedulePlanBlocked) as caught:
        bind_schedule_filter(_payload([("a", True), ("b", True), ("c", True), ("d", False)]))
    message = str(caught.value.message)
    assert "stream 'c' has no column 'city' (columns it has: id)" in message, message
    assert "'b'" not in message and "'d'" not in message  # a unique fold binds; deselected is not read
    assert bind_schedule_filter(_payload([("a", True), ("b", True), ("d", False)])) == {
        "column": "city", "op": "is_null"}


def test_save_refuses_a_stream_whose_catalog_holds_two_case_twins(monkeypatch):
    from services.schedule_filter_binding import bind_schedule_filter
    from services.schedule_mapping_contract import SchedulePlanBlocked

    # ``city`` binds to the source table's ``City``; on ``b`` that name folds onto two columns.
    _stream_catalogs(monkeypatch, {"a": _cat("postgresql", "id", "City"),
                                   "b": _cat("postgresql", "id", "city", "CITY")})
    with pytest.raises(SchedulePlanBlocked) as caught:
        bind_schedule_filter(_payload([("a", True), ("b", True)]))
    assert "'City' matches CITY, city in stream 'b'" in str(caught.value.message), caught.value.message
    # An exact name on the stream is that column, twins or not.
    _stream_catalogs(monkeypatch, {"a": _cat("postgresql", "id", "city"),
                                   "b": _cat("postgresql", "id", "city", "CITY")})
    assert bind_schedule_filter(_payload([("a", True), ("b", True)], column="City"))["column"] == "city"


def test_save_keeps_a_sparse_field_of_a_sampled_stream_and_leaves_an_unread_stream_to_the_run(monkeypatch):
    from services.schedule_filter_binding import bind_schedule_filter

    _stream_catalogs(monkeypatch, {"a": _cat("mongodb", "_id", "city"), "b": _cat("mongodb", "_id")})
    assert bind_schedule_filter(_payload([("a", True), ("b", True)]))["column"] == "city"
    _stream_catalogs(monkeypatch, {"a": _cat("postgresql", "id", "city")})  # "b" does not answer
    assert bind_schedule_filter(_payload([("a", True), ("b", True)]))["column"] == "city"


# ------------------------------------------------- MED: save and run share one completeness rule


@pytest.mark.parametrize("table,engine", [("k/x.jsonl", "s3"), ("k/x.json", "s3"), ("events.jsonl", "sftp"),
                                          ("k/x.xml", "gcs"), ("k/x.csv", "s3"), ("k/x.parquet", "adls"),
                                          ("orders", "postgresql"),
                                          pytest.param("orders", "mongodb", id="orders-mongo_db")])
def test_a_semistructured_object_keeps_a_sparse_field_at_save_as_the_run_does(monkeypatch, table, engine):
    """A JSON / JSONL / XML object's catalog is the keys of its first records: a
    field they lack is kept as sent (round 6 refused it at save, while the run
    accepts it). A header file and a SQL catalog still refuse it."""
    import services.upsert_key_door as door
    from services.filter_column_presence import columns_are_complete
    from services.schedule_filter_binding import bind_schedule_filter
    from services.schedule_mapping_contract import SchedulePlanBlocked

    monkeypatch.setattr(door, "read_source_catalog",
                        lambda *a, **k: {"columns": [{"name": "id"}, {"name": "name"}], "db_type": engine,
                                         "schema_authority": {"id": "sampled", "name": "sampled"}})
    payload = {"source_connector_id": "c", "source_table": table, "mappings": [{"source": "id", "target": "id"}],
               "source_filter": {"column": "tier", "op": "eq", "value": "gold"}}
    run_request = SimpleNamespace(
        source=SimpleNamespace(kind="database", format=engine, table=table, collection="", extra={}),
        source_filter=payload["source_filter"], source_filename="", source_path="")
    run_refuses = columns_are_complete(run_request, engine)
    try:
        saved = bind_schedule_filter(payload)
    except SchedulePlanBlocked as exc:
        assert run_refuses, f"refused at save, accepted at run: {exc.message}"
        assert "does not have" in str(exc.message)
    else:
        assert not run_refuses, f"saved {saved}, refused at run"
        assert saved == {"column": "tier", "op": "eq", "value": "gold"}
    assert run_refuses is (table.endswith((".csv", ".parquet")) or engine == "postgresql")


# ------------------------------------------------- LOW: twins named at run time


def test_a_run_refusal_for_a_name_that_folds_onto_two_columns_names_both():
    from services.filter_column_presence import missing_filter_column_refusal

    request = SimpleNamespace(source=SimpleNamespace(kind="database", format="postgresql", table="t",
                                                     collection="", extra={}),
                              source_filter={"column": "Code", "op": "eq", "value": "x"},
                              source_filename="", source_path="")
    reason = missing_filter_column_refusal(request, ["id", "code", "CODE"], "postgresql")
    assert "Filter column 'Code' matches 2 columns of the source that differ only in letter case (code, CODE)" in reason
    assert "does not exist" not in reason and "Nothing was written" in reason
    # A name that matches nothing still says so, beside a twin.
    request.source_filter = {"and": [{"column": "Code", "op": "is_null"}, {"column": "regoin", "op": "is_null"}]}
    both = missing_filter_column_refusal(request, ["id", "code", "CODE"], "postgresql")
    assert "(code, CODE)" in both and "Filter column 'regoin' does not exist in the source" in both
