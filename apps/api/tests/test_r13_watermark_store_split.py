"""Round 13 item 4 — a watermark never splits across stores; wide tie keys stay small.

``set_watermark`` wrote MongoDB and, on any error, fell back to the local
file store while every read kept asking MongoDB: a watermark document over
MongoDB's 16 MB limit (``DocumentTooLarge``) was "saved" to a file no read
looks at, and the next run read the older mark. A refused MongoDB write now
stops the run (``WatermarkNotSaved``). The tie-key record switches to its
digest form above a byte budget as well as above the key count, so wide
composite keys cannot grow a watermark document toward that limit.

No MongoDB runs on this machine: the collection is an in-process stand-in
that refuses a command over 16 MB with the driver's own ``DocumentTooLarge``.
"""

from __future__ import annotations

import json
import pytest

pytestmark = pytest.mark.timeout(300)

MARK = "2026-11-01T10:02:00\x1fc"


class _Collection:
    """A MongoDB collection as ``set_watermark`` uses it, with the server's 16 MB document limit.

    No MongoDB runs on this machine; the limit is enforced the way the driver
    reports it (``pymongo.errors.DocumentTooLarge`` on the BSON-encoded command).
    """

    LIMIT = 16 * 1024 * 1024

    def __init__(self):
        self.docs: dict[str, dict] = {}

    def find_one(self, query, projection=None):
        doc = self.docs.get(query.get("key"))
        return dict(doc) if doc is not None else None

    def find_one_and_update(self, query, ops, upsert=False):
        import bson
        from pymongo.errors import DocumentTooLarge

        if len(bson.encode({"q": query, "u": ops})) > self.LIMIT:
            raise DocumentTooLarge("BSON document too large")
        doc = self.docs.get(query["key"])
        if doc is None:
            if not upsert:
                return None
            doc = dict(ops.get("$setOnInsert") or {})
        doc.update(ops.get("$set") or {})
        for path in ops.get("$unset") or {}:
            head, _, tail = path.partition(".")
            if tail and isinstance(doc.get(head), dict):
                doc[head].pop(tail, None)
        self.docs[query["key"]] = doc
        return doc


@pytest.fixture()
def mongo_store(tmp_path, monkeypatch):
    pytest.importorskip("pymongo")
    import services.sync_cursor as sc

    coll = _Collection()
    monkeypatch.setattr(sc, "STORE_PATH", tmp_path / "sync_cursors.json")
    monkeypatch.setattr(sc, "_mongo_cursors", lambda: coll)
    monkeypatch.setattr(sc, "_stamp_job_watermark", lambda *a, **k: None)
    yield sc, coll


def test_a_watermark_the_cursor_store_refuses_is_not_saved_elsewhere(mongo_store):
    sc, coll = mongo_store
    key = "r13:src:dst"
    sc.set_watermark(key, MARK, metadata={"cursor_column": "ts"})
    huge = {"cursor_column": "ts", "blob": "x" * (17 * 1024 * 1024)}  # over MongoDB's 16 MB document limit
    with pytest.raises(sc.WatermarkNotSaved) as err:
        sc.set_watermark(key, "2026-11-01T10:03:00\x1fd", metadata=huge)
    assert "could not be saved to MongoDB" in str(err.value)
    # No second copy anywhere: the store every read asks still holds the one mark, and nothing else does.
    assert sc.get_watermark_record(key)[0] == MARK
    assert not sc.STORE_PATH.exists() or key not in sc.STORE_PATH.read_text()


def test_wide_composite_tie_keys_are_stored_as_a_digest(mongo_store):
    from services.sync_cursor import records_after_watermark, watermark_tie_rescue
    from services.watermark_tie_keys import BYTE_BUDGET, FIELD, TieJudge, mark_to_store

    sc, coll = mongo_store
    key = "r13:wide:dst"
    wide = "w" * 2000
    rows = [{"ts": "2026-11-01 10:02:00", "a": f"{wide}{i:05d}", "b": f"{wide}{i:05d}", "c": i} for i in range(1200)]
    judge = TieJudge(columns=["a", "b", "c"], cursor_key=key)
    with watermark_tie_rescue(judge):
        out, high = records_after_watermark(rows, "ts", None, primary_key="a")[:2]
    assert len(out) == 1200
    mark, meta = mark_to_store(judge, None, f"2026-11-01T10:02:00\x1f{rows[-1]['a']}")
    sc.set_watermark(key, mark, metadata={"cursor_column": "ts", **meta})
    stored, got = sc.get_watermark_record(key)
    rec = got[FIELD]
    assert stored == mark and "keys" not in rec and rec["count"] == 1200 and rec["digest"]
    assert len(json.dumps(got)) < BYTE_BUDGET // 100  # the whole document stays small
