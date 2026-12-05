"""Round 14 items 2 and 3 — a watermark MongoDB refuses after the rows landed.

An in-process stand-in for the ``sync_cursors`` collection raises
``DocumentTooLarge`` on run 2's watermark write.

* file export (item 2): the mark was saved after Gate-8 passed and the
  refusal became a post-commit warning: plain green, "the run stops here",
  and run 3 exported the rows again, green too. Now run 2 reads
  ``completed_with_warnings`` and says "N row(s) were delivered but the
  watermark was not saved ... the next run will deliver them again";
* database and CSV appends (item 3): run 2 failed with "the run stops here"
  although its rows had landed, and every later run was refused as "the
  destination changed since the last verified run ... modified outside this
  pipeline". Now run 2 verifies its rows and says the watermark was not
  saved; run 3 saves the mark run 2 reached (the destination is exactly what
  run 2 left) and delivers nothing again; run 4 is a quiet run.
"""

from __future__ import annotations

import uuid

import pytest

from tests import w2dat_live as live

pytestmark = pytest.mark.timeout(900)

H = "k,ts,x"
L = [H, "a,2026-11-01 10:01:00,1", "c,2026-11-01 10:02:00,2"]
L2 = L + ["n,2026-11-01 10:03:00,4"]
OUTSIDE = ("outside this pipeline", "changed since the last verified run")


class _Cursors:
    """The ``sync_cursors`` collection; ``refuse`` makes every write too large."""

    def __init__(self):
        self.docs: dict[str, dict] = {}
        self.refuse = False

    def find_one(self, q, projection=None):
        d = self.docs.get(q.get("key"))
        return dict(d) if d else None

    def find(self, q=None, projection=None, **k):
        return [dict(d) for d in self.docs.values()]

    def find_one_and_update(self, q, ops, upsert=False, **k):
        if self.refuse:
            from pymongo.errors import DocumentTooLarge

            raise DocumentTooLarge("BSON document too large (16793600 bytes)")
        d = self.docs.get(q["key"])
        if d is None:
            if not upsert:
                return None
            d = dict(ops.get("$setOnInsert") or {})
        d.update(ops.get("$set") or {})
        self.docs[q["key"]] = d
        return d

    def delete_one(self, q):
        self.docs.pop(q.get("key"), None)

    def marks(self):
        return {k: d.get("watermark") for k, d in self.docs.items() if d.get("watermark")}


@pytest.fixture()
def cursors(tmp_path, monkeypatch):
    import services.sync_cursor as sc
    from tests.r4_route_harness import isolate

    live.need_pg()
    isolate(tmp_path, monkeypatch)
    coll = _Cursors()
    monkeypatch.setattr(sc, "_mongo_cursors", lambda: coll)
    monkeypatch.setattr(sc, "_stamp_job_watermark", lambda *a, **k: None)
    return coll


def _request(kind, src, dst, lines):
    from src.transfer.models import EndpointConfig, TransferRequest

    maps = [{"source": c, "target": c, "approved": True, "confidence": 0.99} for c in ("k", "ts", "x")]
    sc = {"name": src, "primary_key": ["k"], "cursor_field": "ts", "cursor_semantics": "modification_timestamp",
          "sync_mode": "incremental_append", "selected": True}
    common = dict(sync_mode="incremental_append", validation_mode="strict", skip_preflight=True, mappings=maps)
    if kind == "file":
        return TransferRequest(source=EndpointConfig(kind="file", format="csv"), source_content="\n".join(lines).encode(),
                               source_filename=f"{src}.csv", destination=live.ep_pg(dst),
                               stream_contracts=[sc], **common)
    if kind == "export":
        return TransferRequest(source=live.ep_pg(src),
                               destination=EndpointConfig(kind="file_export", format="csv", output_path=dst),
                               stream_contracts=[sc], **common)
    return TransferRequest(source=live.ep_pg(src), destination=live.ep_pg(dst), stream_contracts=[sc], **common)


def _run(req):
    from src.transfer.engine import UniversalTransferEngine

    return UniversalTransferEngine().execute_tracked(req, "r14u" + uuid.uuid4().hex[:12])


def _job(result):
    from services.mongodb_service import get_mongodb_service

    return get_mongodb_service().get_job(result.job_id) or {}


def _said(result):
    return f"{result.error or ''} {(result.reconciliation or {}).get('message') or ''}"


@pytest.fixture()
def route(cursors, monkeypatch):
    import services.batch_incremental as bi

    made: list[tuple[str, str]] = []
    delivered: list[list[str]] = []
    real_bound = bi.BatchIncrementalBound.bound

    def spy(self, records, *a, **k):
        out = real_bound(self, records, *a, **k)
        delivered.append(sorted(str(r.get("k")) for r in out))
        return out

    monkeypatch.setattr(bi.BatchIncrementalBound, "bound", spy)

    def make(kind):
        u = live.uid()
        src, dst = f"r14us_{u}", (f"r14ud_{u}.csv" if kind == "export" else f"r14ud_{u}")
        made.append((kind, src))
        made.append((kind, dst))
        if kind != "file":
            live.pg(f'CREATE TABLE public."{src}" (k varchar(10) PRIMARY KEY, ts timestamp NOT NULL, x int)')
            for line in L[1:]:
                live.pg(f'INSERT INTO public."{src}" VALUES (%s,%s,%s)', tuple(line.split(",")))
        return src, dst

    yield make, delivered
    for kind, name in made:
        if not name.endswith(".csv"):
            live.drop_pg(name)


def _rows(dst):
    return sorted((str(k), int(x)) for k, x in live.pg(f'SELECT k, x FROM public."{dst}"'))


@pytest.mark.parametrize("kind,fast", [("db", "0"), ("file", "0"), ("file", "1")])
def test_an_append_whose_mark_was_refused_goes_on_from_it(cursors, route, monkeypatch, kind, fast):
    monkeypatch.setenv("DATAFLOW_CSV_LOCAL_COPY", fast)
    make, _ = route
    src, dst = make(kind)
    assert _run(_request(kind, src, dst, L)).success
    stored = cursors.marks()
    if kind != "file":
        live.pg(f'INSERT INTO public."{src}" VALUES (%s,%s,%s)', ("n", "2026-11-01 10:03:00", 4))

    cursors.refuse = True
    r2 = _run(_request(kind, src, dst, L2))
    cursors.refuse = False
    said = _said(r2)
    assert r2.success, said
    assert _job(r2).get("status") == "completed_with_warnings", _job(r2).get("status")
    assert "1 row(s) were delivered but the watermark was not saved (MongoDB refused it: DocumentTooLarge)" in said, said
    assert "the next run saves it first" in said and "does not deliver these rows again" in said, said
    assert "The run stops here" not in said, said
    assert _rows(dst) == [("a", 1), ("c", 2), ("n", 4)]  # the rows landed
    assert cursors.marks() == stored  # and the mark did not move
    assert str(_job(r2).get("cursor_value")) in "".join(stored.values())  # the job names the mark that stands

    r3 = _run(_request(kind, src, dst, L2))
    assert r3.success, _said(r3)
    assert not any(w in _said(r3) for w in OUTSIDE), _said(r3)  # our own rows, never "someone else"
    assert _rows(dst) == [("a", 1), ("c", 2), ("n", 4)]  # n was not loaded a second time
    assert any(v.startswith("2026-11-01T10:03:00") for v in cursors.marks().values()), cursors.marks()

    r4 = _run(_request(kind, src, dst, L2))
    assert r4.success and _rows(dst) == [("a", 1), ("c", 2), ("n", 4)], _said(r4)
    assert _job(r4).get("status") == "completed"


def test_an_append_whose_mark_is_still_refused_writes_nothing(cursors, route):
    make, _ = route
    src, dst = make("db")
    assert _run(_request("db", src, dst, L)).success
    live.pg(f'INSERT INTO public."{src}" VALUES (%s,%s,%s)', ("n", "2026-11-01 10:03:00", 4))
    cursors.refuse = True
    assert _run(_request("db", src, dst, L2)).success
    r3 = _run(_request("db", src, dst, L2))  # MongoDB still refuses
    said = _said(r3)
    assert r3.success is False, said
    assert "are in place and verified, but the watermark it reached is not saved yet" in said, said
    assert "DocumentTooLarge" in said and "Nothing was written" in said, said
    assert not any(w in said for w in OUTSIDE), said
    assert _rows(dst) == [("a", 1), ("c", 2), ("n", 4)]
    cursors.refuse = False
    r4 = _run(_request("db", src, dst, L2))  # MongoDB answers: the mark is saved first, nothing again
    assert r4.success and _rows(dst) == [("a", 1), ("c", 2), ("n", 4)], _said(r4)


def test_a_file_export_whose_mark_was_refused_says_it_delivers_again(cursors, route):
    make, delivered = route
    src, dst = make("export")
    assert _run(_request("export", src, dst, L)).success
    live.pg(f'INSERT INTO public."{src}" VALUES (%s,%s,%s)', ("n", "2026-11-01 10:03:00", 4))

    cursors.refuse = True
    r2 = _run(_request("export", src, dst, L2))
    cursors.refuse = False
    said = _said(r2)
    assert r2.success and delivered[-1] == ["n"], said
    assert _job(r2).get("status") == "completed_with_warnings", _job(r2).get("status")
    assert "1 row(s) were delivered but the watermark was not saved (MongoDB refused it: DocumentTooLarge)" in said
    assert "the next run will deliver them again" in said, said
    assert (r2.destination_summary or {}).get("watermark_not_saved"), r2.destination_summary

    r3 = _run(_request("export", src, dst, L2))  # at least once: n again, and the mark moves on
    assert r3.success and delivered[-1] == ["n"], _said(r3)
    assert _job(r3).get("status") == "completed"
    r4 = _run(_request("export", src, dst, L2))
    assert r4.success and delivered[-1] == [], _said(r4)
