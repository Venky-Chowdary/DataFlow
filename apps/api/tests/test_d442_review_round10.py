"""DW-D442 review round 10 (of 36130b675).

* MED (silent loss) — the COPY fast path never cleared the ``filtered_empty``
  marker (``tally.written`` stays 0 there), and the file cursor store merges
  metadata: filter-empty run -> unfiltered COPY run delivering 6 -> filter
  re-added -> destination emptied + one matching row -> green with 1 row, the
  6 gone unseen. Any watermark write that does not carry the marker now voids
  it in both stores (``set_watermark``), and the COPY mark clears it and
  carries the filter-change note.
* LOW — a function returning a domain over a composite was described as one
  column named after the function and a valid filtered run was refused. A
  domain is resolved to the type it is over (through nested domains); a
  composite gives its attributes, anything not described exactly gives
  ``None`` (the stream's own read judges it).
* LOW (wording) — a missing table under a live marker said the watermark
  "claims those rows are already at rest"; no row was delivered.
* LOW (merge) — a ladder exit taken after it read the destination said "the
  verification ladder did not read the destination"; an exit that fails on
  the filtered rows itself carries its own verdict.
"""

from __future__ import annotations

import copy
import uuid

import pytest

from tests.test_d442_review_round9 import (
    _COLS,
    _IS_NULL,
    _count,
    _engine_run,
    _entry,
    _exec,
    _maps,
    _pg_endpoint,
    _pg_live,
    _req,
    _world,
)
from tests.test_multi_stream_append_reconcile import job_store  # noqa: F401


class _MongoCursors:
    """``sync_cursors`` with Mongo's update semantics: ``$set`` of ``metadata``
    replaces the field; ``$unset`` of a dotted path removes it."""

    def __init__(self):
        self.docs: dict[str, dict] = {}

    def find_one(self, flt, *a, **k):
        doc = self.docs.get(flt.get("key"))
        return copy.deepcopy(doc) if doc else None

    def find_one_and_update(self, flt, update, upsert=False, **k):
        doc = self.docs.get(flt["key"])
        if doc is None:
            if not upsert:
                return None
            doc = self.docs[flt["key"]] = dict(update.get("$setOnInsert") or {})
        for field, value in (update.get("$set") or {}).items():
            doc[field] = copy.deepcopy(value)
        for path in update.get("$unset") or {}:
            head, _, tail = path.partition(".")
            if tail and isinstance(doc.get(head), dict):
                doc[head].pop(tail, None)
            elif not tail:
                doc.pop(head, None)
        return copy.deepcopy(doc)

    def update_one(self, flt, update, upsert=False, **k):
        return self.find_one_and_update(flt, update, upsert=upsert)

    def find(self, flt=None, *a, **k):
        return [copy.deepcopy(d) for d in self.docs.values()]

    def delete_one(self, flt, **k):
        self.docs.pop(flt.get("key"), None)

    def delete_many(self, flt, **k):
        self.docs.clear()


def _store(monkeypatch, which):
    if which == "mongo":
        from services import sync_cursor as sc

        fake = _MongoCursors()
        monkeypatch.setattr(sc, "_mongo_cursors", lambda: fake)
        return fake
    return None


# ------------------------------------------------------- MED: no stale marker


@pytest.mark.parametrize("store", ["file", "mongo"])
def test_a_filter_dropped_then_re_added_then_emptied_destination_is_refused(
    tmp_path, job_store, monkeypatch, store,  # noqa: F811
):
    """The reviewer's repro: the unfiltered run delivers 6 item rows on the
    COPY route; after the filter is re-added an emptied destination is a reset."""
    _store(monkeypatch, store)
    src, dst = _world(tmp_path)
    assert _engine_run(job_store, _req(src, dst, _IS_NULL)).success is True
    assert _count(dst, "items") == 0
    unfiltered = _engine_run(job_store, _req(src, dst, None))
    assert unfiltered.success is True, unfiltered.error
    assert _count(dst, "items") == 6
    assert "read the stream from the start" in str(_entry(unfiltered, "items").get("filter_changed_reread"))
    assert _engine_run(job_store, _req(src, dst, _IS_NULL)).success is True
    _exec(dst, "DELETE FROM items")
    _exec(src, "INSERT INTO items VALUES (7, 'i7', NULL)")
    res = _engine_run(job_store, _req(src, dst, _IS_NULL))
    assert res.success is False, f"an emptied destination was accepted: items={_count(dst, 'items')}"
    assert "Destination reset since the last incremental run" in str(res.error), res.error
    assert "claims those rows are already at rest" in str(res.error), res.error


def test_the_copy_mark_clears_the_marker_itself(tmp_path, job_store, monkeypatch):  # noqa: F811
    """Even when the COPY mark's metadata carried a marker along (as a merged
    file record did), the COPY path itself clears it and stamps the note."""
    from types import SimpleNamespace

    from services import filtered_empty_mark as fem
    from services import sync_cursor as sc
    from src.transfer import stream_commit_window as scw

    sc.set_watermark("k-copy", "6", metadata={fem.MARK_KEY: {"filter": "d", "watermark": "6"}})
    assert isinstance(sc.get_watermark_record("k-copy")[1].get(fem.MARK_KEY), dict)
    cfg = SimpleNamespace(incremental=True, source_filter=None, route_watermark="6", commit_window=None,
                          text_shape_check_changed=False, filter_changed_reread="changed: read from the start",
                          job_id="j", effective_sync="incremental_append", cursor_source_col="id",
                          cursor_pk_source="", schema={}, census_plan=None, route_quarantine=None,
                          text_shape_check=None)
    tally = SimpleNamespace(dest_summary={}, written=0)
    run = SimpleNamespace(cfg=cfg, tally=tally)
    monkeypatch.setattr(scw, "_never_behind", lambda cfg, v: v)
    monkeypatch.setattr(scw, "_note_route_quarantine", lambda run: None)
    monkeypatch.setattr(scw, "stamp_window_evidence", lambda run: None)
    monkeypatch.setattr(scw, "_census_due", lambda run: False)
    monkeypatch.setattr(scw, "_restore_point", lambda *a: {})
    monkeypatch.setattr(scw, "_metadata", lambda cfg, horizon, final: {fem.MARK_KEY: {"filter": "d", "watermark": "9"}})
    assert scw.persist_copy_watermark(run, "k-copy", "9", "6") == "9"
    assert not isinstance(sc.get_watermark_record("k-copy")[1].get(fem.MARK_KEY), dict)
    assert tally.dest_summary.get("filter_changed_reread") == "changed: read from the start"


@pytest.mark.parametrize("store", ["file", "mongo"])
def test_a_watermark_write_without_the_marker_voids_it_and_one_that_carries_it_keeps_it(
    tmp_path, job_store, monkeypatch, store,  # noqa: F811
):
    from services import sync_cursor as sc
    from services.filtered_empty_mark import MARK_KEY

    _store(monkeypatch, store)
    mark = {"filter": "digest", "watermark": "6"}
    sc.set_watermark("k1", "6", metadata={"cursor_column": "id", MARK_KEY: mark})
    assert sc.get_watermark_record("k1")[1].get(MARK_KEY) == mark
    # Carried along (the boundary hold-back count, a batch undo, a key adoption).
    _wm, meta = sc.get_watermark_record("k1")
    sc.set_watermark("k1", "6", metadata={**meta, "boundary_holdbacks": 1})
    assert sc.get_watermark_record("k1")[1].get(MARK_KEY) == mark
    # A writer that does not know the marker (COPY, file sink, CDC, batch loader).
    sc.set_watermark("k1", "9", metadata={"job_id": "j2", "cursor_column": "id"})
    wm, meta = sc.get_watermark_record("k1")
    assert wm == "9" and MARK_KEY not in meta and meta.get("cursor_column") == "id"
    sc.set_watermark("k2", "6", metadata={MARK_KEY: mark})
    sc.set_watermark("k2", "7")
    assert MARK_KEY not in sc.get_watermark_record("k2")[1]


def test_a_pass_that_wrote_then_crashed_before_its_final_mark_loses_no_row(
    tmp_path, job_store, monkeypatch,  # noqa: F811
):
    import src.transfer.stream_commit_window as scw

    src, dst = _world(tmp_path)
    request = _req(src, dst, _IS_NULL)
    assert _engine_run(job_store, request).success is True
    _exec(src, "INSERT INTO items VALUES (7, 'i7', NULL)")
    real = scw._persist_final_watermark

    def crash(run, cursor_key, *a, **k):
        if "items" in str(cursor_key):
            raise RuntimeError("crash before the final watermark")
        return real(run, cursor_key, *a, **k)

    monkeypatch.setattr(scw, "_persist_final_watermark", crash)
    assert _engine_run(job_store, request).success is False
    monkeypatch.setattr(scw, "_persist_final_watermark", real)
    if _count(dst, "items"):
        _exec(dst, "DELETE FROM items")
    res = _engine_run(job_store, request)
    assert res.success is False or _count(dst, "items") >= 1, res.error


# ------------------------------------------------------- LOW: wording


def test_a_missing_table_under_a_live_marker_says_no_row_was_delivered(tmp_path, job_store):  # noqa: F811
    src, dst = _world(tmp_path)
    request = _req(src, dst, _IS_NULL)
    assert _engine_run(job_store, request).success is True
    _exec(dst, "DROP TABLE items")
    res = _engine_run(job_store, request)
    assert res.success is False
    err = str(res.error)
    assert "no row of this stream has been delivered yet (the row filter kept none" in err, err
    assert "the table is still required because" in err, err
    assert "claims those rows are already at rest" not in err, err
    assert "Clear the cursor" in err and "rebaseline the route" in err, err


def test_the_reset_wording_without_a_marker_is_unchanged():
    from services.preflight_cursor_gate import cursor_destination_reset_issue
    from services.sync_cursor import IncrementalReadScope

    scope = IncrementalReadScope(cursor_key="k", cursor_column="id", watermark="6")
    text = cursor_destination_reset_issue(scope, 0, dest_missing=True)
    assert "claims those rows are already at rest, but the destination table is missing" in text
    marked = IncrementalReadScope(cursor_key="k", cursor_column="id", watermark="6", filtered_empty_ok=True)
    assert cursor_destination_reset_issue(marked, 0, dest_missing=False) == ""
    assert "no row of this stream has been delivered yet" in cursor_destination_reset_issue(
        marked, 0, dest_missing=True)


# ------------------------------------------------------- LOW: ladder exits say what they read


@pytest.mark.parametrize("exit_reason,expected", [
    ("only_rows_recovered_behind_the_watermark", "did not read the destination"),
    ("population_exceeds_ladder_budget", "did not read the destination"),
    ("destination_engine_not_in_ladder", "did not read the destination"),
    ("no_mapped_target_columns", "did not read the destination"),
    ("dest_population_exceeds_budget", "did not read the destination"),
    ("dest_population_read_failed", "did not read the destination"),
    ("shaped_run_pinned_recipe", "read the destination but stopped before the row-filter check"),
    ("source_population_exceeds_budget", "read the destination but stopped before the row-filter check"),
    ("source_or_dest_population_empty", "read the destination but stopped before the row-filter check"),
    ("source_filter_kept_rows_sql_does_not", None),
    ("filtered_reread_disagrees_with_destination", None),
])
def test_every_ladder_exit_says_truthfully_whether_it_read_the_destination(exit_reason, expected):
    from services.filter_destination_audit import note_not_run

    report = {"passed": False, "message": "m", "warnings": []}
    out = note_not_run(dict(report), {"source_filter": _IS_NULL}, exit_reason)
    if expected is None:
        assert "source_filter_audit" not in out and out["warnings"] == [], out
        return
    audit = out["source_filter_audit"]
    assert audit["measured"] is False and audit["ladder_exit"] == exit_reason
    warning = " ".join(out["warnings"])
    assert expected in warning, warning
    if "stopped" in expected:
        assert "did not read the destination" not in warning


def test_every_ladder_exit_in_reconcile_step_is_classified():
    """A new early exit must be placed: read the destination or not."""
    import inspect
    import re

    from services import filter_destination_audit as fda
    from src.transfer import reconcile_step

    exits = set(re.findall(r'_return\(\s*[^()]*?(?:\([^()]*\)[^()]*?)*,?\s*"([a-z_]+)"\s*,?\s*\)',
                           inspect.getsource(reconcile_step)))
    not_read = {"only_rows_recovered_behind_the_watermark", "population_exceeds_ladder_budget",
                "destination_engine_not_in_ladder", "no_mapped_target_columns",
                "dest_population_exceeds_budget", "dest_population_read_failed"}
    known = not_read | fda._EXITS_AFTER_DEST_READ | fda._EXITS_WITH_OWN_VERDICT
    assert exits and exits <= known, sorted(exits - known)


# ------------------------------------------------------- LOW: domains and every type kind


def test_catalog_columns_resolve_domains_and_describe_only_known_kinds():
    from services.callable_stream_columns import callable_columns_without_executing
    from services.procedure_source import ProcedureSourceError
    from tests.conftest import pg_test_cfg

    _pg, cfg = _pg_live()
    pgc = pg_test_cfg()
    base = {"type": "postgresql", "host": pgc["host"], "port": pgc["port"], "database": pgc["database"],
            "username": pgc["username"], "password": pgc["password"]}
    t = uuid.uuid4().hex[:6]
    n = {k: f"r10_{k}_{t}" for k in ("comp", "enum", "dint", "dcomp", "ddcomp", "darr", "seq")}
    fns = {
        "f_dcomp": (f"SETOF {n['dcomp']}", f"SELECT ROW(1, NULL)::{n['comp']}::{n['dcomp']}", None),
        "f_ddcomp": (f"SETOF {n['ddcomp']}", f"SELECT ROW(1, NULL)::{n['comp']}::{n['dcomp']}::{n['ddcomp']}", None),
        "f_dint": (f"SETOF {n['dint']}", f"SELECT 1::{n['dint']}", None),
        "f_darr": (f"SETOF {n['darr']}", f"SELECT ARRAY[1]::{n['darr']}", None),
        "f_int": ("SETOF int", "SELECT 1", "self"),
        "f_enum": (f"SETOF {n['enum']}", f"SELECT 'a'::{n['enum']}", "self"),
        "f_range": ("SETOF int4range", "SELECT int4range(1, 2)", "self"),
        "f_mrange": ("SETOF int4multirange", "SELECT int4multirange(int4range(1, 2))", "self"),
        "f_arr": ("SETOF int[]", "SELECT ARRAY[1]", "self"),
        "f_carr": (f"SETOF {n['comp']}[]", f"SELECT ARRAY[ROW(1, NULL)::{n['comp']}]", "self"),
        "f_void": ("void", "SELECT", None),
    }
    names = {k: f"r10_{k}_{t}" for k in fns}
    try:
        _pg(cfg, f"CREATE TYPE {n['comp']} AS (id int, region text)")
        _pg(cfg, f"CREATE TYPE {n['enum']} AS ENUM ('a', 'b')")
        _pg(cfg, f"CREATE DOMAIN {n['dint']} AS int")
        _pg(cfg, f"CREATE DOMAIN {n['dcomp']} AS {n['comp']}")
        _pg(cfg, f"CREATE DOMAIN {n['ddcomp']} AS {n['dcomp']}")
        _pg(cfg, f"CREATE DOMAIN {n['darr']} AS int[]")
        _pg(cfg, f"CREATE SEQUENCE {n['seq']}")
        for key, (returns, body, _exp) in fns.items():
            _pg(cfg, f"CREATE FUNCTION {names[key]}() RETURNS {returns} LANGUAGE sql AS $$ {body} $$")

        def cols(key):
            return callable_columns_without_executing(
                {**base, "source_read_mode": "procedure", "procedure_call": f"SELECT * FROM {names[key]}()"})

        def actual(key):
            import psycopg2

            conn = psycopg2.connect(host=pgc["host"], port=pgc["port"], dbname=pgc["database"],
                                    user=pgc["username"], password=pgc["password"])
            try:
                with conn.cursor() as cur:
                    cur.execute(f"SELECT * FROM {names[key]}()")
                    return [d.name for d in cur.description]
            finally:
                conn.rollback()
                conn.close()

        assert cols("f_dcomp") == ["id", "region"] == actual("f_dcomp")
        assert cols("f_ddcomp") == ["id", "region"] == actual("f_ddcomp")
        for key, (_r, _b, expected) in fns.items():
            if key in ("f_dcomp", "f_ddcomp"):
                continue
            if expected == "self":
                assert cols(key) == [names[key]] == actual(key), key
            else:
                with pytest.raises(ProcedureSourceError, match="judged at the stream's own read"):
                    cols(key)
    finally:
        for key in fns:
            _pg(cfg, f"DROP FUNCTION IF EXISTS {names[key]}()")
        for sql in (f"DROP SEQUENCE IF EXISTS {n['seq']}", f"DROP DOMAIN IF EXISTS {n['darr']}",
                    f"DROP DOMAIN IF EXISTS {n['ddcomp']}", f"DROP DOMAIN IF EXISTS {n['dcomp']}",
                    f"DROP DOMAIN IF EXISTS {n['dint']}", f"DROP TYPE IF EXISTS {n['enum']}",
                    f"DROP TYPE IF EXISTS {n['comp']}"):
            _pg(cfg, sql)


def test_a_filtered_run_over_a_domain_over_composite_function_stream_is_not_refused(tmp_path, job_store):  # noqa: F811
    from src.transfer.models import EndpointConfig, TransferRequest

    _pg, cfg = _pg_live()
    tag = uuid.uuid4().hex[:6]
    other, typ, dom, fn = f"r10e_o_{tag}", f"r10e_typ_{tag}", f"r10e_dom_{tag}", f"r10e_fn_{tag}"
    try:
        _pg(cfg, f"CREATE TABLE {other} (id int primary key, label text, region text)")
        _pg(cfg, f"INSERT INTO {other} VALUES (1, 'x', NULL)")
        _pg(cfg, f"CREATE TYPE {typ} AS (id int, label text, region text)")
        _pg(cfg, f"CREATE DOMAIN {dom} AS {typ}")
        _pg(cfg, f"CREATE FUNCTION {fn}() RETURNS SETOF {dom} LANGUAGE sql AS "
                 f"$$ SELECT ROW(1, 'a', NULL)::{typ}::{dom} UNION ALL SELECT ROW(2, 'b', 'eu')::{typ}::{dom} $$")
        contracts = [
            {"name": other, "primary_key": ["id"], "selected": True, "mappings": _maps(_COLS)},
            {"name": "domstream", "primary_key": ["id"], "selected": True, "mappings": _maps(_COLS),
             "source_read_mode": "procedure", "procedure_call": f"SELECT * FROM public.{fn}()"},
        ]
        dst = tmp_path / "d.sqlite"
        res = _engine_run(job_store, TransferRequest(
            source=_pg_endpoint(cfg, other),
            destination=EndpointConfig(kind="database", format="sqlite", database=str(dst), table=other),
            sync_mode="append", stream_contracts=contracts, validation_mode="strict", source_filter=_IS_NULL))
        assert res.success is True, res.error
        assert _count(dst, "domstream") == 1 and _count(dst, other) == 1
    finally:
        for sql in (f"DROP FUNCTION IF EXISTS {fn}()", f"DROP DOMAIN IF EXISTS {dom}", f"DROP TYPE IF EXISTS {typ}",
                    f"DROP TABLE IF EXISTS {other}"):
            _pg(cfg, sql)


@pytest.mark.parametrize("mode", ["upsert", "full_refresh_append"])
def test_an_exit_taken_with_the_destination_read_measures_it(tmp_path, monkeypatch, mode):
    """The source re-read stops at its budget after the destination was read:
    the run used to say "the ladder did not read the destination" and stay
    green with a row (id 7) its filter excludes. It is measured there now."""
    import src.transfer.proof_source_reader as psr
    from services.verification_ladder import PopulationTooLarge
    from tests.test_d442_review_round3 import _body, _client, _declare_not_apply, _run_doc
    from tests.test_d442_review_round3 import _world as _r3_world

    def over_budget(*_a, **_k):
        raise PopulationTooLarge(50, 10)

    monkeypatch.setattr(psr, "filtered_source_reread", over_budget)
    src, dst, _dst_db = _r3_world(tmp_path, monkeypatch)
    _declare_not_apply(monkeypatch)
    sid = _client().post("/schedules/", json=_body(src, dst, "kv", sync_mode=mode)).json()["id"]
    doc = _run_doc(sid)
    rec = doc.get("reconciliation") or {}
    assert rec.get("ladder_declined_reason") == "source_population_exceeds_budget", rec.get("ladder_declined_reason")
    audit = rec.get("source_filter_audit") or {}
    assert audit.get("measured") is True and audit.get("written_by_this_run") == 1, audit
    assert doc.get("status") != "completed", "this run wrote id 7 outside its filter and is green"
    assert not any("did not read the destination" in str(w) for w in rec.get("warnings") or [])
