"""DW-D442 review round 9 (of 1300454f1).

* MED — an incremental stream whose first pass kept no row (its filter matched
  none) re-read its whole table on every run: round 8 put the watermark back
  to unset so the reset guard would not read "watermark + empty destination"
  as a wipe. The watermark now advances, and the cursor record carries a
  ``filtered_empty`` marker tied to the filter's digest; the guard accepts the
  empty destination only under a live marker. A destination that held rows
  and was truncated, and a missing destination, are still refused. A changed
  filter over a destination still empty reads from the start (the marker
  does not carry over).
* MED/LOW — a later pass that read rows and kept none says so (not only a
  first pass); the upsert no-op out-of-window drift check reads the source
  through the stream's row filter (excluded rows are not "missing"), and
  still reports real drift; a multi-stream headline names every stream.
* LOW — the up-front multi-stream check learnt a PostgreSQL function
  stream's columns by executing it under a rollback (``nextval`` persists):
  a filtered run executed it twice and a refused run once. Its columns now
  come from the declared schema or the PostgreSQL catalog (``LIMIT 0`` for a
  SELECT stream); the catalog that cannot tell (``SETOF record``) leaves the
  stream to the backstop at its own read.
"""

from __future__ import annotations

import sqlite3
import uuid

import pytest

from src.transfer.models import EndpointConfig, TransferRequest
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

    job_id = "r9" + uuid.uuid4().hex[:12]
    store.update_job_status(job_id, "pending", transfer_request={})
    return UniversalTransferEngine().execute_tracked(request, job_id)


_COLS = ["id", "label", "region"]
_IS_NULL = {"column": "region", "op": "is_null"}
_NOT_NULL = {"column": "region", "op": "is_not_null"}


def _world(tmp_path):
    """people: region on odd ids; items: region 'eu' on every row (an is_null filter keeps none)."""
    src, dst = tmp_path / "s.sqlite", tmp_path / "d.sqlite"
    _exec(src, "CREATE TABLE people (id INTEGER PRIMARY KEY, label TEXT, region TEXT)")
    _exec(src, "INSERT INTO people VALUES (?,?,?)", [(i, f"l{i}", "eu" if i % 2 else None) for i in range(1, 7)])
    _exec(src, "CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT, region TEXT)")
    _exec(src, "INSERT INTO items VALUES (?,?,?)", [(i, f"i{i}", "eu") for i in range(1, 7)])
    return src, dst


def _inc(name):
    return {"name": name, "primary_key": ["id"], "selected": True, "mappings": _maps(_COLS),
            "cursor_field": "id", "cursor_semantics": "monotonic_sequence"}


def _req(src, dst, spec, sync_mode="incremental_append"):
    return TransferRequest(
        source=EndpointConfig(kind="database", format="sqlite", database=str(src), table="people"),
        destination=EndpointConfig(kind="database", format="sqlite", database=str(dst), table="people"),
        sync_mode=sync_mode, stream_contracts=[_inc("people"), _inc("items")], source_filter=spec,
        validation_mode="strict",
    )


def _single(src, dst, spec, sync_mode="incremental_append"):
    return TransferRequest(
        source=EndpointConfig(kind="database", format="sqlite", database=str(src), table="items"),
        destination=EndpointConfig(kind="database", format="sqlite", database=str(dst), table="items"),
        sync_mode=sync_mode, mappings=_maps(_COLS), stream_contracts=[_inc("items")], source_filter=spec,
        validation_mode="strict",
    )


def _entry(res, name):
    streams = (res.destination_summary or {}).get("streams") or []
    return next((s for s in streams if isinstance(s, dict) and s.get("name") == name), {})


def _items_read_rows(monkeypatch):
    """Rows each run's own reads of source table ``items`` returned (header peeks excluded)."""
    import src.transfer.stream as st

    seen: list[int] = []
    real = st._read_batch_impl

    def spy(src_type, cfg, *a, **k):
        out = real(src_type, cfg, *a, **k)
        batch = out[0] if isinstance(out, tuple) else out
        table = a[0] if a else k.get("table")
        limit = a[3] if len(a) > 3 else k.get("limit")
        if str(table) == "items" and limit != 1:
            seen.append(len(getattr(batch, "rows", None) or []))
        return out

    monkeypatch.setattr(st, "_read_batch_impl", spy)
    return seen


# ------------------------------------------------------- MED: no unbounded re-read


@pytest.mark.parametrize("mode", ["incremental_append", "incremental_upsert"])
def test_a_first_pass_that_kept_no_row_does_not_re_read_the_whole_table_every_run(
    tmp_path, job_store, monkeypatch, mode,  # noqa: F811
):
    src, dst = _world(tmp_path)
    reads = _items_read_rows(monkeypatch)
    request = _req(src, dst, _IS_NULL, sync_mode=mode)
    first = _engine_run(job_store, request)
    assert first.success is True, first.error
    assert _count(dst, "items") == 0 and _count(dst, "people") == 3
    assert "matched none of the 6 row(s) read from 'items'" in str(_entry(first, "items").get(
        "source_filter_matched_no_rows")), _entry(first, "items")
    assert reads and max(reads) == 6, reads
    reads.clear()

    second = _engine_run(job_store, request)
    assert second.success is True, second.error
    note = str(_entry(second, "items").get("source_filter_matched_no_rows") or "")
    # Each read returns only the watermark's boundary row, not the 6-row table.
    assert reads and max(reads) <= 1, reads
    assert "this run read from 'items' (its window starts at the watermark)" in note, note
    reads.clear()

    _exec(src, "INSERT INTO items VALUES (?,?,?)", [(7, "i7", "eu"), (8, "i8", "eu")])
    third = _engine_run(job_store, request)
    assert third.success is True, third.error
    assert reads and max(reads) <= 3, reads  # the boundary row and the two new ones
    assert _count(dst, "items") == 0

    _exec(src, "INSERT INTO items VALUES (9, 'i9', NULL)")
    fourth = _engine_run(job_store, request)
    assert fourth.success is True, fourth.error
    assert _count(dst, "items") == 1


def test_a_single_stream_later_pass_that_kept_none_of_its_rows_says_so(tmp_path, job_store):  # noqa: F811
    """(A single-stream first pass whose filter matches no row is refused by the
    Validate sample before it reads — that is unchanged.)"""
    src, dst = _world(tmp_path)
    _exec(src, "UPDATE items SET region = NULL WHERE id <= 3")
    request = _single(src, dst, _IS_NULL)
    assert _engine_run(job_store, request).success is True
    assert _count(dst, "items") == 3
    _exec(src, "INSERT INTO items VALUES (?,?,?)", [(i, f"i{i}", "eu") for i in range(7, 11)])
    res = _engine_run(job_store, request)
    assert res.success is True, res.error
    note = str((res.destination_summary or {}).get("source_filter_matched_no_rows") or "")
    assert "this run read from 'items'" in note and "0 rows written to it this run" in note, res.destination_summary
    assert str((res.reconciliation or {}).get("message") or "").startswith("The row filter (region is_null)")
    assert _count(dst, "items") == 3


def test_a_destination_truncated_after_it_held_rows_is_still_refused_as_a_reset(tmp_path, job_store):  # noqa: F811
    src, dst = _world(tmp_path)
    request = _req(src, dst, _IS_NULL)
    assert _engine_run(job_store, request).success is True  # items: marker, 0 rows
    _exec(src, "INSERT INTO items VALUES (7, 'i7', NULL)")
    delivered = _engine_run(job_store, request)
    assert delivered.success is True, delivered.error
    assert _count(dst, "items") == 1
    _exec(dst, "DELETE FROM items")
    _exec(src, "INSERT INTO items VALUES (8, 'i8', NULL)")
    res = _engine_run(job_store, request)
    assert res.success is False
    assert "Destination reset since the last incremental run" in str(res.error), res.error
    assert _count(dst, "items") == 0


def test_a_missing_destination_is_refused_even_under_the_marker(tmp_path, job_store):  # noqa: F811
    src, dst = _world(tmp_path)
    request = _req(src, dst, _IS_NULL)
    assert _engine_run(job_store, request).success is True
    assert _count(dst, "items") == 0
    _exec(dst, "DROP TABLE items")
    res = _engine_run(job_store, request)
    assert res.success is False
    assert "Destination reset since the last incremental run" in str(res.error), res.error


def test_a_changed_filter_over_a_still_empty_destination_reads_from_the_start(tmp_path, job_store):  # noqa: F811
    """The marker does not carry over to another filter: under ``is_null`` no
    item row was ever delivered, so ``is_not_null`` reads every item; the
    stream that delivered rows (people) keeps its watermark (no back-fill)."""
    src, dst = _world(tmp_path)
    assert _engine_run(job_store, _req(src, dst, _IS_NULL)).success is True
    assert (_count(dst, "people"), _count(dst, "items")) == (3, 0)
    changed = _engine_run(job_store, _req(src, dst, _NOT_NULL))
    assert changed.success is True, changed.error
    assert _count(dst, "items") == 6
    assert "read the stream from the start" in str(_entry(changed, "items").get("filter_changed_reread"))
    assert not _entry(changed, "people").get("filter_changed_reread")
    # Rows were delivered under the new filter: a later truncate is a reset again.
    _exec(dst, "DELETE FROM items")
    again = _engine_run(job_store, _req(src, dst, _NOT_NULL))
    assert again.success is False
    assert "Destination reset since the last incremental run" in str(again.error), again.error


def test_the_marker_is_bound_to_the_watermark_it_was_written_with():
    from types import SimpleNamespace

    from services import filtered_empty_mark as fem
    from services.sync_cursor import IncrementalReadScope

    store = {"k": ("6", {fem.MARK_KEY: {"filter": fem._digest(_IS_NULL), "watermark": "5"}})}
    import services.sync_cursor as sc

    real = sc.get_watermark_record
    sc.get_watermark_record = lambda key: store[key]
    try:
        cfg = SimpleNamespace(incremental=True, source_filter=_IS_NULL)
        scope = IncrementalReadScope(cursor_key="k", cursor_column="id", watermark="6")
        out = fem.honour_filtered_empty(SimpleNamespace(cfg=cfg, tally=None), scope)
        assert out.filtered_empty_ok is False and out.watermark == "6"
        store["k"] = ("6", {fem.MARK_KEY: {"filter": fem._digest(_IS_NULL), "watermark": "6"}})
        out = fem.honour_filtered_empty(SimpleNamespace(cfg=cfg, tally=None), scope)
        assert out.filtered_empty_ok is True and out.watermark == "6"
    finally:
        sc.get_watermark_record = real


# ------------------------------------------------------- MED/LOW: zero-match messages


@pytest.mark.parametrize("mode", ["incremental_append", "incremental_upsert"])
def test_a_later_pass_that_kept_none_of_its_rows_says_so_for_every_stream(tmp_path, job_store, mode):  # noqa: F811
    src, dst = _world(tmp_path)
    _exec(src, "UPDATE items SET region = NULL WHERE id <= 3")
    request = _req(src, dst, _IS_NULL, sync_mode=mode)
    assert _engine_run(job_store, request).success is True
    assert (_count(dst, "people"), _count(dst, "items")) == (3, 3)
    _exec(src, "INSERT INTO people VALUES (?,?,?)", [(7, "l7", None), (8, "l8", None)])
    _exec(src, "INSERT INTO items VALUES (?,?,?)", [(i, f"i{i}", "eu") for i in range(7, 11)])
    res = _engine_run(job_store, request)
    assert res.success is True, res.error
    assert (_count(dst, "people"), _count(dst, "items")) == (5, 3)
    note = str(_entry(res, "items").get("source_filter_matched_no_rows") or "")
    assert "The row filter (region is_null) matched none of the" in note, _entry(res, "items")
    assert "this run read from 'items'" in note and "0 rows written to it this run" in note, note
    msg = str((res.reconciliation or {}).get("message") or "")
    assert msg.startswith("2 streams: 'people' 2 row(s) written; 'items' 0 rows (the row filter kept none"), msg
    rec = res.reconciliation or {}
    assert "Out-of-window drift" not in msg and not any(
        "Out-of-window drift" in str(w) for w in rec.get("warnings") or []), rec


def test_the_upsert_no_op_drift_check_reads_through_the_filter_and_still_reports_real_drift(
    tmp_path, job_store,  # noqa: F811
):
    src, dst = _world(tmp_path)
    _exec(src, "UPDATE items SET region = NULL WHERE id <= 3")
    request = _req(src, dst, _IS_NULL, sync_mode="incremental_upsert")
    assert _engine_run(job_store, request).success is True
    # Kept row 2 changes without moving the cursor; new rows all fail the filter.
    _exec(src, "UPDATE items SET label = 'changed' WHERE id = 2")
    _exec(src, "INSERT INTO items VALUES (?,?,?)", [(i, f"i{i}", "eu") for i in range(7, 11)])
    res = _engine_run(job_store, request)
    assert res.success is True, res.error
    rec = res.reconciliation or {}
    drift = [str(w) for w in rec.get("warnings") or [] if "Out-of-window drift" in str(w)]
    assert drift, rec
    assert "1 row(s) outside this run's cursor window" in drift[0] and "key 2" in drift[0], drift
    assert "missing from the destination" not in drift[0], drift


# ------------------------------------------------------- LOW: a PostgreSQL function runs once


def _pg_live():
    from tests.test_d442_schedule_source_filter_live import _pg, _pg_ready

    return _pg, _pg_ready()


def _pg_endpoint(cfg, table, **extra):
    from tests.conftest import pg_test_cfg

    pgc = pg_test_cfg()
    return EndpointConfig(kind="database", format="postgresql", host=pgc["host"], port=pgc["port"],
                          database=pgc["database"], username=pgc["username"], password=pgc["password"],
                          schema="public", table=table, extra=extra or None)


def _executions(_pg, cfg, seq) -> int:
    last, called = _pg(cfg, f'SELECT last_value, is_called FROM "{seq}"')[0]
    return int(last) if called else 0


@pytest.mark.parametrize("statement", ["quoted_select", "procedure"])
@pytest.mark.parametrize("case", ["filtered", "fn_lacks_column", "table_lacks_column", "unfiltered"])
def test_a_function_stream_executes_once_per_run_and_never_for_a_refused_run(
    tmp_path, job_store, case, statement,  # noqa: F811
):
    _pg, cfg = _pg_live()
    tag = uuid.uuid4().hex[:6]
    t, other, seq, fn = f"r9_t_{tag}", f"r9_o_{tag}", f"r9_seq_{tag}", f"r9_fn_{tag}"
    try:
        _pg(cfg, f'CREATE TABLE "{t}" (id int primary key, label text, region text)')
        _pg(cfg, f"INSERT INTO \"{t}\" VALUES (1,'a',NULL),(2,'b','eu'),(3,'c',NULL)")
        other_cols = "id int primary key, label text" + ("" if case == "table_lacks_column" else ", region text")
        _pg(cfg, f'CREATE TABLE "{other}" ({other_cols})')
        _pg(cfg, f"INSERT INTO \"{other}\" (id, label) VALUES (1,'x')")
        _pg(cfg, f'CREATE SEQUENCE "{seq}"')
        fn_cols = "id int, label text" + ("" if case == "fn_lacks_column" else ", region text")
        sel = "x.id, x.label" + ("" if case == "fn_lacks_column" else ", x.region")
        _pg(cfg, f'CREATE FUNCTION "{fn}"() RETURNS TABLE({fn_cols}) LANGUAGE plpgsql AS $$ BEGIN '
                 f'PERFORM nextval(\'"{seq}"\'); RETURN QUERY SELECT {sel} FROM "{t}" x ORDER BY x.id; END $$')
        call = f'SELECT * FROM "{fn}"()' if statement == "quoted_select" else f"SELECT * FROM public.{fn}()"
        fn_maps = _maps(["id", "label"] if case == "fn_lacks_column" else _COLS)
        other_maps = _maps(["id", "label"] if case == "table_lacks_column" else _COLS)
        contracts = [
            {"name": other, "primary_key": ["id"], "selected": True, "mappings": other_maps},
            {"name": "fnstream", "primary_key": ["id"], "selected": True, "mappings": fn_maps,
             "source_read_mode": "procedure", "procedure_call": call},
        ]
        dst = tmp_path / "d.sqlite"
        req = TransferRequest(
            source=_pg_endpoint(cfg, other),
            destination=EndpointConfig(kind="database", format="sqlite", database=str(dst), table=other),
            sync_mode="append", stream_contracts=contracts, validation_mode="strict",
            source_filter=None if case == "unfiltered" else _IS_NULL,
        )
        res = _engine_run(job_store, req)
        if case in ("filtered", "unfiltered"):
            assert res.success is True, res.error
            assert _count(dst, "fnstream") == (2 if case == "filtered" else 3)
            assert _executions(_pg, cfg, seq) == 1
        else:
            assert res.success is False
            assert "Nothing was written" in str(res.error), res.error
            assert _executions(_pg, cfg, seq) == 0
    finally:
        for sql in (f'DROP FUNCTION IF EXISTS "{fn}"()', f'DROP SEQUENCE IF EXISTS "{seq}"',
                    f'DROP TABLE IF EXISTS "{t}"', f'DROP TABLE IF EXISTS "{other}"'):
            _pg(cfg, sql)


def test_catalog_columns_by_shape_and_unknown_shapes_left_to_the_backstop():
    from services.callable_stream_columns import callable_columns_without_executing
    from services.procedure_source import ProcedureSourceError
    from tests.conftest import pg_test_cfg

    _pg, cfg = _pg_live()
    pgc = pg_test_cfg()
    base = {"type": "postgresql", "host": pgc["host"], "port": pgc["port"], "database": pgc["database"],
            "username": pgc["username"], "password": pgc["password"]}
    tag = uuid.uuid4().hex[:6]
    names = {k: f"r9c_{k}_{tag}" for k in ("seq", "tab", "out", "comp", "scal", "rec", "proc", "noout", "ovl", "row")}
    n = names
    ddl = [
        f"CREATE SEQUENCE {n['seq']}",
        f"CREATE TABLE {n['row']} (id int, label text, region text)",
        f"INSERT INTO {n['row']} VALUES (1, 'a', NULL)",
        f"CREATE FUNCTION {n['tab']}() RETURNS TABLE(id int, region text) LANGUAGE plpgsql AS $$ BEGIN "
        f"PERFORM nextval('{n['seq']}'); RETURN QUERY SELECT 1, 'x'::text; END $$",
        f"CREATE FUNCTION {n['out']}(OUT a int, OUT b text) LANGUAGE sql AS $$ SELECT 1, 'x' $$",
        f"CREATE FUNCTION {n['comp']}() RETURNS SETOF {n['row']} LANGUAGE sql AS $$ SELECT * FROM {n['row']} $$",
        f"CREATE FUNCTION {n['scal']}() RETURNS SETOF int LANGUAGE sql AS $$ SELECT 1 $$",
        f"CREATE FUNCTION {n['rec']}() RETURNS SETOF record LANGUAGE sql AS $$ SELECT 1, 2 $$",
        f"CREATE PROCEDURE {n['proc']}(INOUT n int, OUT label text) LANGUAGE plpgsql AS $$ BEGIN n := 1; label := 'x'; END $$",
        f"CREATE PROCEDURE {n['noout']}(n int) LANGUAGE plpgsql AS $$ BEGIN END $$",
        f"CREATE FUNCTION {n['ovl']}(a int) RETURNS TABLE(x int) LANGUAGE sql AS $$ SELECT 1 $$",
        f"CREATE FUNCTION {n['ovl']}(a text) RETURNS TABLE(y int) LANGUAGE sql AS $$ SELECT 1 $$",
    ]
    drops = [
        f"DROP FUNCTION IF EXISTS {n['tab']}()", f"DROP FUNCTION IF EXISTS {n['out']}()",
        f"DROP FUNCTION IF EXISTS {n['comp']}()", f"DROP FUNCTION IF EXISTS {n['scal']}()",
        f"DROP FUNCTION IF EXISTS {n['rec']}()", f"DROP PROCEDURE IF EXISTS {n['proc']}(int)",
        f"DROP PROCEDURE IF EXISTS {n['noout']}(int)", f"DROP FUNCTION IF EXISTS {n['ovl']}(int)",
        f"DROP FUNCTION IF EXISTS {n['ovl']}(text)", f"DROP TABLE IF EXISTS {n['row']}",
        f"DROP SEQUENCE IF EXISTS {n['seq']}",
    ]

    def cols(mode, text):
        key = "source_query" if mode == "query" else "procedure_call"
        return callable_columns_without_executing({**base, "source_read_mode": mode, key: text})

    try:
        for sql in ddl:
            _pg(cfg, sql)
        assert cols("procedure", f"SELECT * FROM {n['tab']}()") == ["id", "region"]
        assert cols("procedure", f"SELECT * FROM public.{n['out']}()") == ["a", "b"]
        assert cols("procedure", f"SELECT * FROM {n['comp']}()") == ["id", "label", "region"]
        assert cols("procedure", f"SELECT * FROM {n['scal']}()") == [n["scal"]]
        assert cols("procedure", f"CALL {n['proc']}(5)") == ["n", "label"]
        for unknown in (f"SELECT * FROM {n['rec']}()", f"CALL {n['noout']}(1)", f"SELECT * FROM {n['ovl']}(1)",
                        f"SELECT * FROM r9c_no_such_fn_{tag}()"):
            with pytest.raises(ProcedureSourceError, match="judged at the stream's own read"):
                cols("procedure", unknown)
        declared = {**base, "source_read_mode": "procedure", "procedure_call": f"SELECT * FROM {n['rec']}()",
                    "procedure_result_schema": {"p": "INTEGER", "q": "INTEGER"}}
        assert callable_columns_without_executing(declared) == ["p", "q"]
        # A SELECT stream is described with LIMIT 0: its volatile function is not called.
        assert cols("query", f"SELECT * FROM \"{n['tab']}\"()") == ["id", "region"]
        assert cols("query", f"SELECT id AS k, nextval('{n['seq']}') AS v FROM {n['row']} -- tail") == ["k", "v"]
        assert _executions(_pg, cfg, n["seq"]) == 0
        # Not PostgreSQL: a SELECT stream keeps its one-row peek (None = not described here).
        assert callable_columns_without_executing({"type": "mysql", "source_read_mode": "query",
                                                   "source_query": "SELECT 1 AS a"}) is None
    finally:
        for sql in drops:
            _pg(cfg, sql)


def test_a_function_the_catalog_cannot_describe_is_judged_by_the_backstop_at_its_one_read(
    tmp_path, job_store,  # noqa: F811
):
    """Overloads whose results differ: the catalog cannot say which one the
    call resolves to, so the up-front check leaves the stream; its own (only)
    read returns ``id, label`` and the backstop refuses it before it writes."""
    _pg, cfg = _pg_live()
    tag = uuid.uuid4().hex[:6]
    other, fn, seq = f"r9_o_{tag}", f"r9_ovl_{tag}", f"r9_oseq_{tag}"
    call = f"SELECT * FROM public.{fn}(1)"
    try:
        _pg(cfg, f'CREATE TABLE "{other}" (id int primary key, label text, region text)')
        _pg(cfg, f"INSERT INTO \"{other}\" VALUES (1,'x',NULL)")
        _pg(cfg, f'CREATE SEQUENCE "{seq}"')
        _pg(cfg, f"CREATE FUNCTION {fn}(a int) RETURNS TABLE(id int, label text) LANGUAGE plpgsql AS $$ BEGIN "
                 f"PERFORM nextval('\"{seq}\"'); RETURN QUERY SELECT 1, 'a'::text; END $$")
        _pg(cfg, f"CREATE FUNCTION {fn}(a text) RETURNS TABLE(y int) LANGUAGE sql AS $$ SELECT 1 $$")
        from services.filter_column_presence import StreamHeaderUnknown, _stream_endpoint, _stream_header

        patch = {"source_read_mode": "procedure", "procedure_call": call}
        with pytest.raises(StreamHeaderUnknown):
            _stream_header(_stream_endpoint(_pg_endpoint(cfg, other), "ovlstream", patch), "ovlstream")
        assert _executions(_pg, cfg, seq) == 0
        contracts = [
            {"name": other, "primary_key": ["id"], "selected": True, "mappings": _maps(_COLS)},
            {"name": "ovlstream", "primary_key": ["id"], "selected": True, "mappings": _maps(["id", "label"]),
             **patch},
        ]
        dst = tmp_path / "d.sqlite"
        res = _engine_run(job_store, TransferRequest(
            source=_pg_endpoint(cfg, other),
            destination=EndpointConfig(kind="database", format="sqlite", database=str(dst), table=other),
            sync_mode="append", stream_contracts=contracts, validation_mode="strict", source_filter=_IS_NULL))
        assert res.success is False
        assert "ovlstream" in str(res.error), res.error
        assert not _count(dst, "ovlstream") and not _count(dst, other)
        assert _executions(_pg, cfg, seq) == 1
    finally:
        for sql in (f"DROP FUNCTION IF EXISTS {fn}(int)", f"DROP FUNCTION IF EXISTS {fn}(text)",
                    f'DROP SEQUENCE IF EXISTS "{seq}"', f'DROP TABLE IF EXISTS "{other}"'):
            _pg(cfg, sql)
