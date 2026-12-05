"""Round 14 item 6 — a watermark MongoDB cannot read stops the run; a file-store mark is never used.

MongoDB holds the route's watermarks (an in-process stand-in collection). A
read that raised used to fall back to the local file store, which holds no
mark or an older one wherever MongoDB is configured: the run read from that
lagging mark and delivered rows a second time. The read now raises
``WatermarkNotRead`` naming the error; the run stops before reading the
source, and the next run (MongoDB answering again) goes on from the real mark.
"""

from __future__ import annotations

import uuid

import pytest

from tests import w2dat_live as live

pytestmark = pytest.mark.timeout(900)

H = "k,ts,x"
L = [H, "a,2026-11-01 10:01:00,1", "c,2026-11-01 10:02:00,2"]
L2 = L + ["n,2026-11-01 10:03:00,4"]


class _Cursors:
    """The ``sync_cursors`` collection, refusing reads on demand."""

    def __init__(self):
        self.docs: dict[str, dict] = {}
        self.refuse_reads = False

    def _refuse(self):
        if self.refuse_reads:
            from pymongo.errors import ServerSelectionTimeoutError

            raise ServerSelectionTimeoutError("No servers available within 5000 ms")

    def find_one(self, q, projection=None):
        self._refuse()
        d = self.docs.get(q.get("key"))
        return dict(d) if d else None

    def find(self, q=None, projection=None, **k):
        self._refuse()
        return [dict(d) for d in self.docs.values()]

    def find_one_and_update(self, q, ops, upsert=False, **k):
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

    return UniversalTransferEngine().execute_tracked(req, "r14r" + uuid.uuid4().hex[:12])


def _plant_a_lagging_file_mark(monkeypatch, coll):
    """The file store holds an older mark for each key, as one left from before MongoDB was used."""
    import services.sync_cursor as sc

    with monkeypatch.context() as m:
        m.setattr(sc, "_mongo_cursors", lambda: None)
        for key, doc in list(coll.docs.items()):
            if doc.get("watermark"):
                sc.set_watermark(key, "2026-11-01T10:01:00", metadata=dict(doc.get("metadata") or {}))


def _landed(kind, dst, delivered):
    if kind == "export":  # every row the export delivered, across runs
        return sorted(k for run in delivered for k in run)
    return sorted(str(r[0]) for r in live.pg(f'SELECT k FROM public."{dst}"'))


@pytest.mark.parametrize("kind", ["db", "file", "export"])
def test_a_watermark_the_cursor_store_cannot_read_stops_the_run(cursors, monkeypatch, kind):
    import services.batch_incremental as bi

    u = live.uid()
    src, dst = f"r14rs_{u}", (f"r14rd_{u}.csv" if kind == "export" else f"r14rd_{u}")
    delivered: list[list[str]] = []
    real_bound = bi.BatchIncrementalBound.bound

    def spy(self, records, *a, **k):
        out = real_bound(self, records, *a, **k)
        delivered.append([str(r.get("k")) for r in out])
        return out

    monkeypatch.setattr(bi.BatchIncrementalBound, "bound", spy)
    try:
        if kind != "file":
            live.pg(f'CREATE TABLE public."{src}" (k varchar(10) PRIMARY KEY, ts timestamp NOT NULL, x int)')
            for line in L[1:]:
                live.pg(f'INSERT INTO public."{src}" VALUES (%s,%s,%s)', tuple(line.split(",")))
        r1 = _run(_request(kind, src, dst, L))
        assert r1.success, r1.error
        stored = {k: d.get("watermark") for k, d in cursors.docs.items() if d.get("watermark")}
        assert stored, cursors.docs
        _plant_a_lagging_file_mark(monkeypatch, cursors)
        if kind != "file":
            live.pg(f'INSERT INTO public."{src}" VALUES (%s,%s,%s)', ("n", "2026-11-01 10:03:00", 4))
        before = _landed(kind, dst, delivered)

        cursors.refuse_reads = True
        r2 = _run(_request(kind, src, dst, L2))
        cursors.refuse_reads = False
        err = str(r2.error or "")
        assert r2.success is False, (r2.reconciliation or {}).get("message")
        assert "could not be read from MongoDB (ServerSelectionTimeoutError: No servers available" in err, err
        assert "nothing was read or written" in err, err
        assert _landed(kind, dst, delivered) == before == ["a", "c"]  # the lagging file mark was never read
        assert {k: d.get("watermark") for k, d in cursors.docs.items() if d.get("watermark")} == stored

        r3 = _run(_request(kind, src, dst, L2))  # MongoDB answers again: on from the real mark
        assert r3.success, r3.error
        assert _landed(kind, dst, delivered) == ["a", "c", "n"]
    finally:
        if kind != "file":
            live.drop_pg(src)
        if kind != "export":
            live.drop_pg(dst)
