"""DW-D442 review round 8 (of 9a70b70f9): the run-time check never skips a stream.

* BLOCKER — a CALL / SELECT stream was skipped by the up-front check
  (``if patch: continue``): ``{"source_read_mode": "query", "source_query":
  "SELECT id, name FROM orders"}`` without the filter's column copied 5/5 with
  a warning. Its own SELECT (patch applied) is now read for one row and judged
  by name; a header that cannot be read refuses the stream.
* HIGH — ``_stream_header`` swallowed every exception and the stream was
  skipped: one transient ConnectionError copied ``orders`` whole, green. Now
  an unreadable header refuses the stream by name (fail closed), and the
  backstop (``refuse_stream_filter_columns``) judges the columns each stream's
  own read returned, before that stream writes, for every stream — the
  up-front check only fails fast.
* MED — save latency: every stream was probed in turn for up to
  ``PROBE_SECONDS`` (6 streams, 48 s). One deadline (one ``PROBE_SECONDS``)
  now covers every probe of a save; probing stops when the source table did
  not answer or the budget is spent; query / procedure streams are not probed.
* MED — case fold x the incremental branch's proof re-read: ``REGION`` read
  as a second, NULL column and the ladder failed. The re-read now reads each
  filter column under the name the stream resolved (``source_filter_columns``).
* MED (pre-existing) — a stream whose valid filter matched none of its rows
  failed the multi-stream run "Source table is empty". Append / upsert /
  incremental now land 0 rows with a note; an overwrite is refused with the
  filter's reason and, by the multi-stream rule, every table is undone. A
  quiet multi-stream incremental poll's stream ledger counted the whole
  table's COUNT(*) as read (a filter turns COPY off and exposed it); it now
  counts the window its reader read.
* LOW — a PATCH of only ``source_table`` / ``source_connector_id`` on a
  filtered schedule re-binds and re-checks the kept filter.
"""

from __future__ import annotations

import sqlite3
import threading
import time
import uuid
from types import SimpleNamespace

import pytest

from src.transfer.models import EndpointConfig, TransferRequest
from tests.test_d442_review_round2 import _body, _client, _run_doc, _world as _rest_world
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


def _engine_run(store, request):
    from src.transfer.engine import UniversalTransferEngine

    job_id = "r8" + uuid.uuid4().hex[:12]
    store.update_job_status(job_id, "pending", transfer_request={})
    return UniversalTransferEngine().execute_tracked(request, job_id)


def _world(tmp_path):
    """people (region on odd ids), orders (no region), items (region all NULL)."""
    src, dst = tmp_path / "s.sqlite", tmp_path / "d.sqlite"
    _exec(src, "CREATE TABLE people (id INTEGER PRIMARY KEY, label TEXT, region TEXT)")
    _exec(src, "INSERT INTO people VALUES (?,?,?)", [(i, f"l{i}", "eu" if i % 2 else None) for i in range(1, 7)])
    _exec(src, "CREATE TABLE orders (id INTEGER PRIMARY KEY, label TEXT)")
    _exec(src, "INSERT INTO orders VALUES (?,?)", [(i, f"o{i}") for i in range(1, 6)])
    _exec(src, "CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT, region TEXT)")
    _exec(src, "INSERT INTO items VALUES (?,?,?)", [(i, f"i{i}", None) for i in range(1, 4)])
    return src, dst


def _c(name, cols, **kw):
    return {"name": name, "primary_key": ["id"], "selected": True, "mappings": _maps(cols), **kw}


def _req(src, dst, contracts, spec, sync_mode="full_refresh_overwrite"):
    return TransferRequest(
        source=EndpointConfig(kind="database", format="sqlite", database=str(src), table="people"),
        destination=EndpointConfig(kind="database", format="sqlite", database=str(dst), table="people"),
        sync_mode=sync_mode, stream_contracts=contracts, source_filter=spec, validation_mode="strict",
    )


_IS_NULL = {"column": "region", "op": "is_null"}
_PEOPLE = ["id", "label", "region"]


# ------------------------------------------------- BLOCKER: a CALL / SELECT stream


@pytest.mark.parametrize("stream", ["orders", "recent_orders"])
def test_a_select_stream_without_the_filter_column_is_refused_by_name_before_any_write(
    tmp_path, job_store, stream,  # noqa: F811
):
    """Its own SELECT (patch applied) is read for one row; the table its name
    matches (or none: ``recent_orders``) is not what is judged."""
    src, dst = _world(tmp_path)
    contracts = [_c("people", _PEOPLE),
                 _c(stream, ["id", "label"], source_read_mode="query",
                    source_query="SELECT id, label FROM orders WHERE id > 0")]
    res = _engine_run(job_store, _req(src, dst, contracts, _IS_NULL))
    assert res.success is False
    assert f"Filter column 'region' does not exist in stream '{stream}'" in str(res.error), res.error
    assert "Nothing was written to any stream" in str(res.error)
    assert _count(dst, stream) is None and _count(dst, "people") is None


def test_a_select_stream_that_has_the_filter_column_is_filtered(tmp_path, job_store):  # noqa: F811
    src, dst = _world(tmp_path)
    contracts = [_c("people", _PEOPLE),
                 _c("eu_people", _PEOPLE, source_read_mode="query",
                    source_query="SELECT id, label, region FROM people WHERE id > 2")]
    res = _engine_run(job_store, _req(src, dst, contracts, _IS_NULL))
    assert res.success is True, res.error
    assert _count(dst, "people") == 3 and _count(dst, "eu_people") == 2  # ids 4, 6


def test_rest_a_query_stream_without_the_column_saves_and_its_run_is_refused_by_name(tmp_path, monkeypatch):
    """The reviewer's REST repro: the save leaves the SELECT stream to the run
    (it has no catalog), and the run refuses it by name — nothing copied."""
    src, dst, dst_db = _rest_world(tmp_path, monkeypatch)
    _exec(tmp_path / "src.sqlite", 'CREATE TABLE "orders" (id INTEGER PRIMARY KEY, name TEXT)')
    _exec(tmp_path / "src.sqlite", 'INSERT INTO "orders" VALUES (?,?)', [(i, f"o{i}") for i in range(1, 6)])
    _exec(tmp_path / "src.sqlite", 'UPDATE "d442_src" SET city = NULL WHERE id % 2 = 0')
    amap = [{"source": c, "target": c, "confidence": 1.0, "target_type": "TEXT",
             "assignment_strategy": "identity_passthrough"} for c in ("id", "name")]
    body = _body(src, dst, "d442_src", source_filter={"column": "city", "op": "is_null"}, stream_contracts=[
        {"name": "d442_src", "primary_key": ["id"], "selected": True,
         "mappings": [*amap, {**amap[0], "source": "city", "target": "city"}]},
        {"name": "recent_orders", "primary_key": ["id"], "selected": True, "mappings": amap,
         "source_read_mode": "query", "source_query": "SELECT id, name FROM orders"},
    ])
    resp = _client().post("/schedules/", json=body)
    assert resp.status_code == 201, resp.text
    doc = _run_doc(resp.json()["id"])
    assert doc.get("status") == "failed", doc.get("status")
    assert "Filter column 'city' does not exist in stream 'recent_orders'" in str(doc.get("error"))
    assert _count(dst_db, "recent_orders") is None and _count(dst_db, "d442_src") is None


# ------------------------------------------------- HIGH: an unreadable header


@pytest.mark.parametrize("failure", ["raises", "none"])
def test_a_stream_whose_header_cannot_be_read_is_refused_by_name(
    tmp_path, job_store, monkeypatch, failure,  # noqa: F811
):
    import services.filter_column_presence as fcp

    real = fcp._stream_header

    def flaky(source, table):
        if table == "orders":
            if failure == "raises":
                raise ConnectionError("header read hiccup")
            return None
        return real(source, table)

    monkeypatch.setattr(fcp, "_stream_header", flaky)
    src, dst = _world(tmp_path)
    res = _engine_run(job_store, _req(src, dst, [_c("people", _PEOPLE), _c("orders", ["id", "label"])], _IS_NULL))
    assert res.success is False
    assert "The columns of stream 'orders' could not be read" in str(res.error), res.error
    if failure == "raises":
        assert "header read hiccup" in str(res.error)
    assert _count(dst, "orders") is None and _count(dst, "people") is None


def test_one_transient_read_error_on_the_header_does_not_copy_the_stream_whole(
    tmp_path, job_store, monkeypatch,  # noqa: F811
):
    """The reviewer's HIGH repro: the first raw read of ``orders`` raises once.
    9a70b70f9 swallowed it, skipped the stream, and its own read copied 5/5 green."""
    import src.transfer.batch_readers as br

    real = br._read_batch_impl
    seen = {"orders": 0}

    def flaky(src_type, cfg, table, *a, **k):
        if table == "orders":
            seen["orders"] += 1
            if seen["orders"] == 1:
                raise ConnectionError("transient")
        return real(src_type, cfg, table, *a, **k)

    monkeypatch.setattr(br, "_read_batch_impl", flaky)
    src, dst = _world(tmp_path)
    res = _engine_run(job_store, _req(src, dst, [_c("people", _PEOPLE), _c("orders", ["id", "label"])], _IS_NULL))
    assert res.success is False
    assert "stream 'orders'" in str(res.error), res.error
    assert not _count(dst, "orders")


# ------------------------------------------------- HIGH: the backstop at each stream's own read


def _no_up_front_check(monkeypatch):
    import services.filter_column_presence as fcp

    monkeypatch.setattr(fcp, "multi_stream_filter_refusal", lambda *a, **k: "")


@pytest.mark.parametrize("shape", ["table", "select"])
def test_the_backstop_refuses_a_stream_at_its_own_read_and_undoes_the_run(
    tmp_path, job_store, monkeypatch, shape,  # noqa: F811
):
    """With the up-front check out of the way, the stream's own first read is
    judged before it writes; the table the first stream wrote is undone."""
    _no_up_front_check(monkeypatch)
    src, dst = _world(tmp_path)
    extra = {"source_read_mode": "query", "source_query": "SELECT id, label FROM orders"} if shape == "select" else {}
    res = _engine_run(job_store, _req(src, dst, [_c("people", _PEOPLE), _c("orders", ["id", "label"], **extra)],
                                      _IS_NULL))
    assert res.success is False
    assert "Filter column 'region' does not exist in stream 'orders'" in str(res.error), res.error
    assert "Nothing was written to stream 'orders'" in str(res.error)
    assert not _count(dst, "orders")
    assert not _count(dst, "people")  # written first, undone with the run


def test_a_stream_the_up_front_check_cannot_learn_is_judged_by_the_backstop(
    tmp_path, job_store, monkeypatch,  # noqa: F811
):
    """A procedure whose columns cannot be learnt without a second CALL is left
    to its own read, never skipped (simulated on a SELECT stream)."""
    import services.filter_column_presence as fcp

    real = fcp._stream_header

    def unknown(source, table):
        if table == "orders":
            raise fcp.StreamHeaderUnknown("an undeclared procedure")
        return real(source, table)

    monkeypatch.setattr(fcp, "_stream_header", unknown)
    src, dst = _world(tmp_path)
    contracts = [_c("people", _PEOPLE), _c("orders", ["id", "label"], source_read_mode="query",
                                          source_query="SELECT id, label FROM orders")]
    res = _engine_run(job_store, _req(src, dst, contracts, _IS_NULL))
    assert res.success is False
    assert "Nothing was written to stream 'orders'" in str(res.error), res.error
    assert not _count(dst, "orders") and not _count(dst, "people")


def test_the_backstop_keeps_a_stream_that_has_the_column(tmp_path, job_store, monkeypatch):  # noqa: F811
    _no_up_front_check(monkeypatch)
    src, dst = _world(tmp_path)
    _exec(src, "UPDATE items SET region = 'eu' WHERE id = 1")
    res = _engine_run(job_store, _req(src, dst, [_c("people", _PEOPLE), _c("items", _PEOPLE)], _IS_NULL))
    assert res.success is True, res.error
    assert _count(dst, "people") == 3 and _count(dst, "items") == 2


# ------------------------------------------------- MED: case fold x the proof re-read


def _fold_world(tmp_path):
    src, dst = tmp_path / "s.sqlite", tmp_path / "d.sqlite"
    _exec(src, "CREATE TABLE people (id INTEGER PRIMARY KEY, label TEXT, region TEXT)")
    _exec(src, "INSERT INTO people VALUES (?,?,?)", [(i, f"l{i}", "eu" if i % 2 else None) for i in range(1, 7)])
    _exec(src, "CREATE TABLE orders (id INTEGER PRIMARY KEY, label TEXT, region TEXT)")
    _exec(src, "INSERT INTO orders VALUES (?,?,?)", [(i, f"o{i}", "eu" if i <= 2 else None) for i in range(1, 6)])
    return src, dst


_FOLD_EXPECT = {"is_null": (3, 3), "eq": (3, 2), "is_not_null": (3, 2)}


@pytest.mark.parametrize("column", ["region", "REGION"])
@pytest.mark.parametrize("op", ["is_null", "eq", "is_not_null"])
@pytest.mark.parametrize("multi", [True, False])
def test_a_folded_or_exact_filter_column_verifies_green(tmp_path, job_store, multi, op, column):  # noqa: F811
    """``REGION is_null`` over two streams wrote 3 + 3 rows and then failed
    "verification ladder failed": the proof re-read read ``REGION`` as a second,
    NULL column next to ``region`` and kept every row."""
    src, dst = _fold_world(tmp_path)
    spec = {"column": column, "op": op, **({"value": "eu"} if op == "eq" else {})}
    request = TransferRequest(
        source=EndpointConfig(kind="database", format="sqlite", database=str(src), table="people"),
        destination=EndpointConfig(kind="database", format="sqlite", database=str(dst), table="people"),
        sync_mode="full_refresh_overwrite", source_filter=spec, validation_mode="strict",
        mappings=None if multi else _maps(_PEOPLE),
        stream_contracts=[_c("people", _PEOPLE), _c("orders", _PEOPLE)] if multi else None,
    )
    res = _engine_run(job_store, request)
    assert res.success is True, res.error
    assert (res.reconciliation or {}).get("passed") is True, (res.reconciliation or {}).get("message")
    people, orders = _FOLD_EXPECT[op]
    assert _count(dst, "people") == people
    if multi:
        assert _count(dst, "orders") == orders


def test_the_proof_re_read_reads_a_filter_column_under_the_stream_s_resolved_name():
    from src.transfer.proof_source_reader import filter_columns_to_read

    summary = {"source_filter": {"column": "REGION", "op": "is_null"}, "source_filter_columns": {"REGION": "region"}}
    cols, extra = filter_columns_to_read(["id", "label"], summary)
    assert cols == ["id", "label", "region"] and extra == ["region"]
    cols, extra = filter_columns_to_read(["id", "region"], summary)
    assert cols == ["id", "region"] and extra == []


# ------------------------------------------------- MED: a filter that matches none of a stream's rows


_NOT_NULL = {"column": "region", "op": "is_not_null"}


def _inc(name):
    return _c(name, _PEOPLE, cursor_field="id", cursor_semantics="monotonic_sequence")


def _stream_entry(res, name):
    streams = (res.destination_summary or {}).get("streams") or []
    return next((s for s in streams if isinstance(s, dict) and s.get("name") == name), {})


@pytest.mark.parametrize("mode", ["full_refresh_append", "upsert", "incremental_append", "incremental_upsert"])
def test_a_stream_whose_filter_matches_no_row_lands_zero_rows_with_a_note(tmp_path, job_store, mode):  # noqa: F811
    """``items`` has ``region`` but every value is NULL: it was "Source table
    is empty" and the whole run, ``people`` included, was rolled back."""
    src, dst = _world(tmp_path)
    contracts = [_inc("people"), _inc("items")] if mode.startswith("incremental") else [
        _c("people", _PEOPLE), _c("items", _PEOPLE)]
    request = _req(src, dst, contracts, _NOT_NULL, sync_mode=mode)
    res = _engine_run(job_store, request)
    assert res.success is True, res.error
    assert _count(dst, "people") == 3 and _count(dst, "items") == 0
    note = str(_stream_entry(res, "items").get("source_filter_matched_no_rows") or "")
    assert "matched none of the 3 row(s) read from 'items'" in note, _stream_entry(res, "items")
    assert "Source table" not in str((res.reconciliation or {}).get("message"))
    # The next run (nothing new; an incremental poll re-reads the filtered rows) is green too.
    again = _engine_run(job_store, request)
    assert again.success is True, again.error
    assert _count(dst, "items") == 0
    # And a row that matches later lands.
    _exec(src, "INSERT INTO items VALUES (9, 'i9', 'eu')")
    third = _engine_run(job_store, request)
    assert third.success is True, third.error
    assert _count(dst, "items") == 1


def test_an_overwrite_whose_filter_matches_no_row_of_a_stream_is_refused_and_undone(tmp_path, job_store):  # noqa: F811
    src, dst = _world(tmp_path)
    res = _engine_run(job_store, _req(src, dst, [_c("people", _PEOPLE), _c("items", _PEOPLE)], _NOT_NULL))
    assert res.success is False
    err = str(res.error)
    assert "The row filter (region is_not_null) matched none of the 3 row(s) read from stream 'items'" in err, err
    assert "an overwrite would leave its destination empty" in err
    assert "Source table" not in err
    assert not _count(dst, "people") and not _count(dst, "items")


@pytest.mark.parametrize("mode", ["incremental_append", "incremental_upsert"])
def test_a_quiet_filtered_multi_stream_incremental_poll_is_green(tmp_path, job_store, mode):  # noqa: F811
    """Run 2 found nothing new: each stream ledger set the table's COUNT(*)
    against 0 rows written and failed "Stream ledger unbalanced"."""
    src, dst = _world(tmp_path)
    _exec(src, "UPDATE items SET region = 'eu' WHERE id = 2")
    request = _req(src, dst, [_inc("people"), _inc("items")], _NOT_NULL, sync_mode=mode)
    first = _engine_run(job_store, request)
    assert first.success is True, first.error
    second = _engine_run(job_store, request)
    assert second.success is True, second.error
    assert _count(dst, "people") == 3 and _count(dst, "items") == 1


def test_a_quiet_multi_stream_incremental_poll_off_the_copy_route_is_green(tmp_path, job_store, monkeypatch):  # noqa: F811
    """The root cause without a filter: any route that is not engine COPY."""
    import src.transfer.stream as stream_mod

    monkeypatch.setattr(stream_mod, "_try_copy_fast_path", lambda **_k: None)
    src, dst = _world(tmp_path)
    request = _req(src, dst, [_inc("people"), _inc("items")], None, sync_mode="incremental_append")
    assert _engine_run(job_store, request).success is True
    second = _engine_run(job_store, request)
    assert second.success is True, second.error
    ledger = _stream_entry(second, "people").get("row_accounting") or {}
    assert ledger.get("balanced") is True and ledger.get("rows_read") == 0, ledger
    assert "incremental window" in str(ledger.get("note")), ledger


# ------------------------------------------------- MED: save latency


def _slow_catalog(monkeypatch, *, delay: float, release: threading.Event, calls: list):
    import services.procedure_source as ps
    import services.source_schema_authority as ssa
    import services.upsert_key_door as door
    import src.transfer.endpoint_intelligence as ei

    monkeypatch.setattr(door, "PROBE_SECONDS", 8.0)
    monkeypatch.setattr(ssa, "_saved_source_endpoint",
                        lambda *a, **k: SimpleNamespace(extra={}, format="postgresql", kind="database",
                                                        table=k.get("source_table"), source_read_mode=""))
    monkeypatch.setattr(ps, "is_callable_source", lambda *a, **k: False)

    def slow(endpoint):
        calls.append(endpoint.table)
        release.wait(delay)
        return {"columns": [{"name": "id"}, {"name": "region"}], "db_type": "postgresql"}

    monkeypatch.setattr(ei, "introspect_endpoint", slow)


def _door_threads() -> int:
    return sum(1 for t in threading.enumerate() if t.name == "upsert-key-door" and t.is_alive())


def _latency_payload(n: int, *, primary_known: bool = False, query_stream: str = "") -> dict:
    contracts = [{"name": f"t{i}", "selected": True} for i in range(n)]
    for c in contracts:
        if c["name"] == query_stream:
            c.update(source_read_mode="query", source_query="SELECT id FROM x")
    mapped = ["id", "region"] if primary_known else ["id"]
    return {"source_connector_id": "c", "source_table": "t0",
            "mappings": [{"source": c, "target": c} for c in mapped],
            "source_filter": {"column": "region", "op": "is_null"}, "stream_contracts": contracts}


def _timed_bind(payload):
    from services.schedule_filter_binding import bind_schedule_filter

    t0 = time.monotonic()
    out = bind_schedule_filter(payload)
    return out, time.monotonic() - t0


def test_six_answering_streams_are_all_checked_within_one_deadline(monkeypatch):
    release, calls = threading.Event(), []
    _slow_catalog(monkeypatch, delay=1.0, release=release, calls=calls)
    before = _door_threads()
    out, elapsed = _timed_bind(_latency_payload(6))
    assert out == {"column": "region", "op": "is_null"}
    assert calls == [f"t{i}" for i in range(6)]
    assert elapsed < 8.0 + 1.0, elapsed
    assert _door_threads() == before  # every probe finished inside the save


@pytest.mark.parametrize("n", [4, 6])
def test_a_hung_source_costs_one_deadline_and_at_most_one_probe_thread(monkeypatch, n):
    """6 streams against a catalog that never answers took 6 x 8 s = 48 s and
    left six probe threads running; now one deadline, one abandoned probe."""
    release, calls = threading.Event(), []
    _slow_catalog(monkeypatch, delay=60.0, release=release, calls=calls)
    before = _door_threads()
    try:
        out, elapsed = _timed_bind(_latency_payload(n))
        assert out == {"column": "region", "op": "is_null"}  # left to the run, which checks fail-closed
        assert elapsed < 8.0 + 1.5, elapsed
        assert calls == ["t0"]  # the source table did not answer: no stream is probed
        assert _door_threads() - before <= 1
    finally:
        release.set()


def test_stream_probes_stop_when_the_save_s_deadline_is_spent(monkeypatch):
    release, calls = threading.Event(), []
    _slow_catalog(monkeypatch, delay=60.0, release=release, calls=calls)
    before = _door_threads()
    try:
        out, elapsed = _timed_bind(_latency_payload(6, primary_known=True))
        assert out == {"column": "region", "op": "is_null"}
        assert elapsed < 8.0 + 1.5, elapsed
        assert calls == ["t1"]
        assert _door_threads() - before <= 1
    finally:
        release.set()


def test_a_query_stream_is_not_probed_at_save(monkeypatch):
    release, calls = threading.Event(), []
    _slow_catalog(monkeypatch, delay=0.0, release=release, calls=calls)
    out, _elapsed = _timed_bind(_latency_payload(3, query_stream="t1"))
    assert out == {"column": "region", "op": "is_null"}
    assert "t1" not in calls and "t2" in calls


# ------------------------------------------------- LOW: PATCH of only the source


def _rest_streams(tmp_path, monkeypatch):
    src, dst, dst_db = _rest_world(tmp_path, monkeypatch)
    _exec(tmp_path / "src.sqlite", 'CREATE TABLE "orders" (id INTEGER PRIMARY KEY, name TEXT)')
    _exec(tmp_path / "src.sqlite", 'CREATE TABLE "towns" (id INTEGER PRIMARY KEY, name TEXT, city TEXT)')
    _exec(tmp_path / "src.sqlite", 'CREATE TABLE "towns_upper" (id INTEGER PRIMARY KEY, name TEXT, "CITY" TEXT)')
    amap = [{"source": c, "target": c, "confidence": 1.0, "target_type": "TEXT",
             "assignment_strategy": "identity_passthrough"} for c in ("id", "name", "city")]
    body = _body(src, dst, "d442_src", source_filter={"column": "city", "op": "is_null"}, stream_contracts=[
        {"name": "d442_src", "primary_key": ["id"], "selected": True, "mappings": amap},
        {"name": "towns", "primary_key": ["id"], "selected": True, "mappings": amap},
    ])
    client = _client()
    created = client.post("/schedules/", json=body)
    assert created.status_code == 201, created.text
    return client, created.json()["id"]


def test_a_patch_moving_a_filtered_schedule_to_a_table_without_the_column_is_refused(tmp_path, monkeypatch):
    client, sid = _rest_streams(tmp_path, monkeypatch)
    resp = client.patch(f"/schedules/{sid}", json={"source_table": "orders"})
    assert resp.status_code == 422, resp.text
    assert "SCHEDULE_SOURCE_FILTER_REFUSED" in resp.text and "'orders'" in resp.text
    assert client.get(f"/schedules/{sid}").json()["source_table"] == "d442_src"


def test_a_patch_moving_a_filtered_schedule_re_binds_the_filter_to_the_new_table(tmp_path, monkeypatch):
    client, sid = _rest_streams(tmp_path, monkeypatch)
    resp = client.patch(f"/schedules/{sid}", json={"source_table": "towns_upper"})
    assert resp.status_code == 200, resp.text
    assert resp.json()["source_filter"]["column"] == "CITY"
    assert client.patch(f"/schedules/{sid}", json={"source_table": "towns"}).status_code == 200
