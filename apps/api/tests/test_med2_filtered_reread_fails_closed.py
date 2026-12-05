"""Round 9 MED-2 — a filtered proof re-read that is not the landed rows fails closed.

The verification ladder grades the destination against the source re-read
narrowed by the declared filter. When that re-read applied the filter to the
wrong cells (a filter on ``REGION`` over ``region`` read with no catalog:
every cell NULL), it kept 0 or 6 rows against a destination of 2 or 3, no
layer compared it, and the run was green with nothing proven. The ladder now
checks the re-read against what it already holds: an overwrite's destination
is exactly the kept rows; otherwise every kept key is at the destination
(keyless: no more rows than it holds) and the re-read keeps at least the rows
the run landed.

The reviewer's shapes (SQLite, ``REGION`` over ``region``) with the catalog
lookup forced to fail, so the re-read reads the filter column by its declared
spelling; and the same runs with the catalog answering stay green. Where the
run also records the column it read (``source_filter_columns``, D442), that
record is withheld from the re-read too, so it is wrong on either tree.
"""

from __future__ import annotations

import pytest

from tests.test_integ1_filter_column_catalog_case import (  # noqa: F401
    KEEP, _ids, _request, _run, _sqlite_source, _sqlite_table, job_store, rereads,
)

pytestmark = pytest.mark.timeout(900)

MODES = ["full_refresh_overwrite", "upsert", "full_refresh_append"]
NOT_PROVEN = "the source re-read under the declared source filter"


@pytest.fixture()
def catalog_down(monkeypatch):
    import src.transfer.proof_source_reader as psr
    import src.transfer.stream_boundary_read as sbr

    def boom(**_kw):
        raise RuntimeError("catalog down")

    monkeypatch.setattr(sbr, "catalog_column_names", boom)
    resolve = psr._with_read_columns

    def unresolved(dest_summary, catalog):
        out = resolve(dest_summary, catalog)
        return {k: v for k, v in out.items() if k != "source_filter_columns"} if isinstance(out, dict) else out

    monkeypatch.setattr(psr, "_with_read_columns", unresolved)


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("op", sorted(KEEP))
def test_a_wrong_filtered_reread_is_never_green(tmp_path, job_store, rereads, catalog_down, op, mode):  # noqa: F811
    src, dst = tmp_path / "s.sqlite", tmp_path / "d.sqlite"
    _sqlite_table(src, "people")
    res = _run(job_store, _request(_sqlite_source(src), dst, "people", op, mode=mode))
    # The re-read read REGION as NULL on every row: it kept 6 (is_null) or 0 rows.
    assert rereads and all(n != len(KEEP[op]) for _, n in rereads), rereads
    assert res.success is False, (op, mode, rereads)
    assert NOT_PROVEN in str(res.error), res.error
    # Round 10: failed, never merely unproven — a fresh look at the source's
    # own filter positively shows the re-read applied it to the wrong cells.
    rec = res.reconciliation or {}
    assert "did not apply the filter as declared" in str(res.error), res.error
    assert not rec.get("unproven") and rec.get("verification_verdict") == "failed", rec.get("verification_verdict")


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("op", sorted(KEEP))
def test_a_right_filtered_reread_stays_green(tmp_path, job_store, rereads, op, mode):  # noqa: F811
    src, dst = tmp_path / "s.sqlite", tmp_path / "d.sqlite"
    _sqlite_table(src, "people")
    for _ in range(1 if mode == "full_refresh_overwrite" else 2):
        res = _run(job_store, _request(_sqlite_source(src), dst, "people", op, mode=mode))
        assert res.success is True, res.error
    want = KEEP[op] * 2 if mode == "full_refresh_append" else KEEP[op]
    assert sorted(_ids(dst, "people")) == sorted(want)
