"""The one filtered source re-read helper the D439 and D442 proofs share.

``src.transfer.proof_source_reader.filtered_source_reread(dest_summary,
src_type, columns, read)`` is the call D442's ``_filtered_source_reread`` made
(same positional signature), so D442's AC-4 test runs against it unchanged;
``filter_columns_to_read`` / ``apply_declared_source_filter`` stay its parts.
It adds: the source engine (Oracle's ``''`` is NULL), D442's dict-only guard,
a filter column read by its exact name (a case twin is another column; a
source that folds names falls back to the projected spelling), the declared types
the writer recorded (F1), and a SQL source's own WHERE when a ``read_where``
is given (verification independent of the writer's evaluator).
"""

from __future__ import annotations

from typing import Any

TABLE = [{"id": i, "name": f"n{i}"} for i in range(1, 11)]


def _reader(table: list[dict[str, Any]], seen: list[list[str]]):
    def read(cols):
        seen.append(list(cols))
        return [{c: r.get(c) for c in cols} for r in table]

    return read


def test_d442_ac4_contract_reads_the_filter_column_then_projects_it_away():
    from src.transfer.proof_source_reader import filtered_source_reread

    seen: list[list[str]] = []
    kept = filtered_source_reread({"source_filter": {"column": "id", "op": "ne", "value": 7}},
                                  "sqlite", ["name"], _reader(TABLE, seen))
    assert seen == [["name", "id"]], "the filter column is read, then projected away"
    assert len(kept) == 9 and all(set(r) == {"name"} for r in kept)


def test_no_filter_or_a_non_dict_filter_is_a_plain_read():
    from src.transfer.proof_source_reader import filtered_source_reread

    for summary in ({}, {"source_filter": None}, {"source_filter": "id > 3"}, {"source_filter": ["x"]}):
        seen: list[list[str]] = []
        assert len(filtered_source_reread(summary, "postgresql", ["id"], _reader(TABLE, seen))) == 10
        assert seen == [["id"]]


def test_the_source_engine_decides_whether_empty_text_is_null():
    from src.transfer.proof_source_reader import filtered_source_reread

    table = [{"id": 1, "name": ""}, {"id": 2, "name": "x"}]
    spec = {"source_filter": {"column": "name", "op": "is_not_null"}}
    assert [r["id"] for r in filtered_source_reread(spec, "postgresql", ["id", "name"], _reader(table, []))] == [1, 2]
    assert [r["id"] for r in filtered_source_reread(spec, "oracle", ["id", "name"], _reader(table, []))] == [2]


def test_a_filter_column_is_read_by_its_exact_name_beside_a_case_twin():
    """D442 review: ``code`` and ``CODE`` are two columns (Oracle, Snowflake, Mongo, files).

    A filter on ``CODE`` with ``code`` projected reads ``CODE`` too and judges
    by it; folding it onto ``code`` kept ids 1-5 where the run kept 6-10.
    """
    from src.transfer.proof_source_reader import filter_columns_to_read, filtered_source_reread

    summary = {"source_filter": {"column": "CODE", "op": "eq", "value": "x"}}
    assert filter_columns_to_read(["id", "code"], summary) == (["id", "code", "CODE"], ["CODE"])
    table = [{"id": i, "code": "x" if i <= 5 else "y", "CODE": "x" if 6 <= i <= 10 else "y"} for i in range(1, 21)]
    seen: list[list[str]] = []

    def read(cols):
        seen.append(list(cols))
        return [{c: r[c] for c in cols if c in r} for r in table]

    kept = filtered_source_reread(summary, "oracle", ["id", "code"], read)
    assert sorted(r["id"] for r in kept) == [6, 7, 8, 9, 10]
    assert seen == [["id", "code", "CODE"]] and all(set(r) == {"id", "code"} for r in kept)


def test_a_source_that_folds_names_reads_the_filter_column_under_the_projected_spelling():
    """``QTY`` on a source whose column is ``qty``: the exact read is refused, the fold is used."""
    from src.transfer.proof_source_reader import filtered_source_reread

    table = [{"id": 1, "qty": None}, {"id": 2, "qty": 5}]
    summary = {"source_filter": {"and": [{"column": "QTY", "op": "is_not_null"},
                                         {"column": "Qty", "op": "gt", "value": 1}]}}
    seen: list[list[str]] = []

    def read(cols):
        seen.append(list(cols))
        missing = [c for c in cols if c not in table[0]]
        if missing:
            raise KeyError(f"no such column {missing}")
        return [{c: r[c] for c in cols} for r in table]

    kept = filtered_source_reread(summary, "oracle", ["id", "qty"], read)
    assert seen == [["id", "qty", "QTY", "Qty"], ["id", "qty"]]
    assert [r["id"] for r in kept] == [2]


def test_declared_types_the_writer_recorded_are_used():
    from src.transfer.proof_source_reader import filtered_source_reread

    table = [{"id": 1, "ts": "2026-01-02T00:00:00"}, {"id": 2, "ts": "2026-01-02T00:00:01"}]
    summary = {"source_filter": {"column": "ts", "op": "gt", "value": "2026-01-02 00:00:00"},
               "source_filter_types": {"ts": "TIMESTAMP_NTZ"}}
    kept = filtered_source_reread(summary, "postgresql", ["id", "ts"], _reader(table, []))
    assert [r["id"] for r in kept] == [2]


def test_a_sql_source_filters_in_its_own_where_and_falls_back_when_it_cannot():
    from src.transfer.proof_source_reader import filtered_source_reread

    summary = {"source_filter": {"column": "id", "op": "gt", "value": 7}}
    calls: list[Any] = []

    def read_where(cols, where):
        calls.append((list(cols), where))
        return [{"name": "from-sql"}]

    report: dict[str, Any] = {}
    out = filtered_source_reread(summary, "postgresql", ["name"], _reader(TABLE, []),
                                 read_where=read_where, report=report)
    assert out == [{"name": "from-sql"}]
    assert calls == [(["name"], ('"id" > %s', [7]))]
    assert report["source_filter_reread"] == "source_where"

    def broken(cols, where):
        raise RuntimeError("no such column")

    report = {}
    out = filtered_source_reread(summary, "mysql", ["name"], _reader(TABLE, []), read_where=broken, report=report)
    assert len(out) == 3 and report["source_filter_reread"] == "evaluator"
    # regex has no SQL form: the evaluator runs.
    report = {}
    filtered_source_reread({"source_filter": {"column": "name", "op": "regex", "value": "^n1"}}, "postgresql",
                           ["name"], _reader(TABLE, []), read_where=read_where, report=report)
    assert report["source_filter_reread"] == "evaluator"
