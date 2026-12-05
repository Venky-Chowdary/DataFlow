"""D285 round-3 review of 55a08c381: each finding as a regression test.

* F1  a writer call whose journal capture failed wrote nothing and must undo
      nothing: the rollback deleted every id the call would write, and those
      ids are deterministic, so they named objects the class already held.
* F2  a clean incremental run after failed ones reported "potential silent
      loss": the vectorizer collapsed every unchanged-skip marker but the last
      (they have no id), so a document the class held was neither written nor
      unchanged. The census now covers every row read; a real loss is still one.
* F4  a complete backup whose live class is gone is never restored over what
      may have been a deliberate drop: refused with what to run.
* F5  an unreadable job store is reported as such, not as a running owner.

pgvector F3 (trigger firing modes) and its recovery text are in
``test_d285_pgvector_overwrite_all_or_nothing``.
"""

from __future__ import annotations

import copy
import inspect
import re
import sqlite3
import uuid

import pytest

from tests.test_d285_round2_review import (
    BAK,
    CLS,
    QD,
    VecQdrant,
    VecWeaviate,
    _cancel_when_sent,
    _cfg,
    _engine,
    _execute,
    _fail_next_overwrite,
    _handler,
    _qcfg,
    _req,
    _seed_qdrant,
    _seed_weaviate,
    _sid_set,
    _sqlite_source,
    _wv_state,
)
from tests.test_r13_precision_vector_decimal_exact_text import _Resp


def _in(fn):
    return any(f.function == fn for f in inspect.stack())


class FlakyWV(VecWeaviate):
    """Fails the journal's capture reads or its rollback deletes on demand."""

    fail_capture_graphql = 0
    fail_capture_get = 0
    fail_rollback_delete = 0

    def post(self, url, data=None, headers=None, timeout=None, json=None):
        if url.endswith("/v1/graphql") and self.fail_capture_graphql and _in("capture"):
            self.fail_capture_graphql -= 1
            return _Resp(500, {"error": "transient"})
        return super().post(url, data=data, headers=headers, timeout=timeout, json=json)

    def get(self, url, headers=None, timeout=None, params=None):
        if re.search(rf"/v1/objects/{CLS}/[^/?]+$", url) and self.fail_capture_get and _in("capture"):
            self.fail_capture_get -= 1
            return _Resp(500, {"error": "transient"})
        return super().get(url, headers=headers, timeout=timeout, params=params)

    def delete(self, url, headers=None, timeout=None, data=None, json=None):
        if re.search(rf"/v1/objects/{CLS}/[^/?]+$", url) and self.fail_rollback_delete and _in("rollback"):
            self.fail_rollback_delete -= 1
            return _Resp(500, {"error": "transient"})
        return super().delete(url, headers=headers, timeout=timeout, data=data, json=json)


def _relabel(src, extra=()):
    conn = sqlite3.connect(str(src))
    with conn:
        conn.execute("UPDATE items SET label = label || ' v2'")
        conn.executemany("INSERT INTO items VALUES (?, ?, ?)", [(i, f"label {i}", i) for i in extra])
    conn.close()


# ------------------------------------------------------------------ F1


@pytest.mark.parametrize("where", ["graphql", "pre_image_get"])
@pytest.mark.parametrize("mode,pk", [("full_refresh_append", False), ("upsert", True)])
def test_f1_failed_capture_writes_nothing_and_deletes_nothing(monkeypatch, tmp_path, where, mode, pk):
    wv = FlakyWV()
    _engine(monkeypatch, wv)
    src = tmp_path / "s.db"
    _sqlite_source(src, range(1, 6))
    assert _execute(_req(src, "full_refresh_overwrite"), "jseed").success
    before = copy.deepcopy(wv.objects[CLS])
    _relabel(src)
    setattr(wv, f"fail_capture_{'graphql' if where == 'graphql' else 'get'}", 10 ** 6)
    res = _execute(_req(src, mode, pk=pk), "j" + uuid.uuid4().hex[:6])
    assert not res.success
    assert wv.objects[CLS] == before, "a failed capture changed or deleted existing objects"
    assert "This batch was not written" in str(res.error)
    assert "rolled back" not in str(res.error)
    # The failed-batch undo agrees: nothing of the batch remains to leave in place.
    assert "nothing of it to undo" in str(res.error)
    assert "partial key list" not in str(res.error) and "left in place" not in str(res.error)


@pytest.mark.parametrize("flag", ["failed_batch_rolled_back", "failed_batch_not_written"])
def test_f1_earlier_batches_are_not_described_as_a_failed_batch_left_in_place(monkeypatch, flag):
    """Rows committed by the batches before an undone (or never written) call stay,
    and the note says they are the earlier batches', not the failing one's."""
    import services.append_continuity as append_continuity
    import services.batch_undo as batch_undo
    import src.transfer.adapters as adapters
    from types import SimpleNamespace

    monkeypatch.setattr(adapters, "resolve_connector_config", lambda d: {"type": "postgresql"})
    monkeypatch.setattr(adapters, "resolve_dest_table", lambda *a, **k: "t")
    monkeypatch.setattr(batch_undo, "precount_table", lambda *a, **k: 8)
    monkeypatch.setattr(append_continuity, "record_unfinished_append", lambda *a, **k: False)
    dest = SimpleNamespace(kind="database", extra={})
    summary = {batch_undo.PRECOUNT_KEY: 5, flag: True}
    note = batch_undo.undo_failed_batch_if_dest_was_empty(
        destination=dest, dest_summary=summary, sync_mode="full_refresh_append")
    assert "committed 3 row(s)" in note and "batches before the failing one" in note
    assert "partial key list" not in note
    # Without either flag the failing batch itself may be among them: the old wording stays.
    summary = {batch_undo.PRECOUNT_KEY: 5}
    note = batch_undo.undo_failed_batch_if_dest_was_empty(
        destination=dest, dest_summary=summary, sync_mode="full_refresh_append")
    assert "partial key list would not be a rollback" in note


def test_f1_transient_capture_failure_leaves_no_reader_visible_gap(monkeypatch, tmp_path):
    wv = FlakyWV()
    _engine(monkeypatch, wv)
    src = tmp_path / "s.db"
    _sqlite_source(src, range(1, 6))
    assert _execute(_req(src, "incremental_append", incremental=True), "jseed").success
    before = copy.deepcopy(wv.objects[CLS])
    _relabel(src, extra=range(6, 9))
    wv.fail_capture_graphql = 1
    gaps = []
    real_delete = wv.delete

    def delete(url, headers=None, timeout=None, data=None, json=None):
        if url.split("/")[-1] in before:
            gaps.append(url)
        return real_delete(url, headers=headers, timeout=timeout, data=data, json=json)

    wv.delete = delete
    _execute(_req(src, "incremental_append", incremental=True), "j" + uuid.uuid4().hex[:6])
    assert not gaps, f"existing objects were deleted (then rewritten by the retry): {gaps}"
    assert set(before) <= set(wv.objects[CLS])


def test_f1_rollback_of_an_unarmed_journal_deletes_nothing(monkeypatch):
    from connectors.weaviate_write_journal import JournalRollbackError, WeaviateWriteJournal

    wv = VecWeaviate()
    before = _seed_weaviate(monkeypatch, wv)
    rest = _handler(monkeypatch, wv)._rest(_cfg())
    journal = WeaviateWriteJournal(*rest, CLS, _cfg())
    journal.write_ids = set(before["objects"])  # what the base code set before reading
    with pytest.raises(JournalRollbackError, match="never read"):
        journal.rollback()
    assert _wv_state(wv) == before


def test_f1_capture_refuses_a_class_it_cannot_read(monkeypatch):
    """A 404 on the class would read every document as absent: never armed on it."""
    from connectors.weaviate_write_journal import WeaviateWriteJournal

    wv = VecWeaviate()
    _seed_weaviate(monkeypatch, wv)
    rest = _handler(monkeypatch, wv)._rest(_cfg())
    journal = WeaviateWriteJournal(*rest, "NoSuchClass", _cfg())
    with pytest.raises(RuntimeError, match="could not be read"):
        journal.capture([{"id": str(uuid.uuid4()), "properties": {"source_id": "1"}}], "")
    assert not journal.captured


# ------------------------------------------------------------------ F2


def _pattern_run(monkeypatch, tmp_path, pattern, wv=None):
    wv = wv or FlakyWV()
    mongo = _engine(monkeypatch, wv, chunk=20)
    src = tmp_path / "s.db"
    _sqlite_source(src, range(1, 6))
    assert _execute(_req(src, "incremental_append", incremental=True), "j0" + uuid.uuid4().hex[:6]).success
    upto, out = 5, []
    for n, how in enumerate(pattern):
        upto += 50
        _sqlite_source(src, range(1, upto + 1))
        jid = f"jc{n}" + uuid.uuid4().hex[:6]
        target = str(upto - 10)
        if how == "fail":
            wv.refuse = frozenset({target})
        elif how == "undo_fail":
            wv.refuse, wv.fail_rollback_delete = frozenset({target}), 1
        elif how == "cancel":
            _cancel_when_sent(wv, mongo, jid, source_id=target)
        landed = _sid_set(wv)
        res = _execute(_req(src, "incremental_append", incremental=True), jid)
        wv.__dict__.pop("post", None)
        wv.refuse, wv.fail_rollback_delete = frozenset(), 0
        mongo.jobs.get(jid, {}).pop("cancel_requested", None)
        assert landed <= _sid_set(wv), (n, how, "committed rows were removed")
        out.append((how, res.success, str(res.error)[:300]))
    return wv, upto, out


@pytest.mark.parametrize("pattern", [
    ("fail", "ok"), ("fail", "fail", "ok", "ok"), ("cancel", "ok"), ("cancel", "cancel", "ok", "ok"),
    ("fail", "cancel", "ok", "ok"), ("undo_fail", "ok"),
    ("fail", "cancel", "ok", "fail", "fail", "ok", "cancel", "ok"),
])
def test_f2_every_clean_run_after_failures_closes_the_census(monkeypatch, tmp_path, pattern):
    wv, upto, out = _pattern_run(monkeypatch, tmp_path, pattern)
    for how, ok, err in out:
        if how == "ok":
            assert ok, err
            assert "silent loss" not in err
        else:
            assert not ok
    assert _sid_set(wv) == set(range(1, upto + 1))


def test_f2_a_real_loss_is_still_reported(monkeypatch, tmp_path):
    """Negative: a row the writer silently drops (never written, not in the class) is loss."""
    import services.vectorization as vectorization

    wv = FlakyWV()
    _engine(monkeypatch, wv, chunk=20)
    src = tmp_path / "s.db"
    _sqlite_source(src, range(1, 6))
    assert _execute(_req(src, "incremental_append", incremental=True), "j0" + uuid.uuid4().hex[:6]).success
    real = vectorization.vectorize_records

    def lossy(records, **kw):
        return [r for r in real(records, **kw) if str(r.get("source_id")) != "30"]

    monkeypatch.setattr(vectorization, "vectorize_records", lossy)
    _sqlite_source(src, range(1, 56))
    res = _execute(_req(src, "incremental_append", incremental=True), "j1" + uuid.uuid4().hex[:6])
    assert 30 not in _sid_set(wv)
    assert not res.success and "silent loss" in str(res.error), res.error


def test_f2_vectorizer_keeps_every_unchanged_marker(monkeypatch, tmp_path):
    """Re-sending four unchanged documents reports all four unchanged, not the last one."""
    import services.vector_sync as vector_sync

    wv = VecWeaviate()
    _engine(monkeypatch, wv)
    src = tmp_path / "s.db"
    _sqlite_source(src, range(1, 6))
    assert _execute(_req(src, "full_refresh_overwrite"), "jseed").success
    seen = []
    real = vector_sync.prepare_vector_sync_write

    def spy(*a, **k):
        out = real(*a, **k)
        seen.append(sorted(out["unchanged_source_ids"]))
        return out

    monkeypatch.setattr(vector_sync, "prepare_vector_sync_write", spy)
    conn = sqlite3.connect(str(src))
    with conn:
        conn.execute("UPDATE items SET label = 'changed' WHERE id = 5")
    conn.close()
    again = _execute(_req(src, "full_refresh_append"), "jagain")
    assert again.success, again.error
    assert seen == [["1", "2", "3", "4"]]


# ------------------------------------------------------------------ F4


def test_f4_weaviate_backup_without_its_live_class_is_never_restored(monkeypatch):
    wv = VecWeaviate()
    _seed_weaviate(monkeypatch, wv, n=7)
    h = _handler(monkeypatch, wv)
    h.retire(_cfg(), CLS, None)  # the run then dies without settling
    wv.classes.pop(CLS)  # the user deletes the live class on purpose
    wv.objects.pop(CLS)
    kept = copy.deepcopy((wv.classes[BAK], wv.objects[BAK]))
    res = _fail_next_overwrite(monkeypatch, wv)
    assert not res.success
    err = str(res.error)
    assert "is gone" in err and "not put back automatically" in err
    assert "died after dropping it" not in err  # a Weaviate overwrite never drops the live class
    assert f"delete the class {BAK}" in err and "restored" not in err
    assert CLS not in wv.classes or not wv.objects.get(CLS)  # nothing resurrected
    assert (wv.classes[BAK], wv.objects[BAK]) == kept


def test_f4_qdrant_backup_without_its_live_collection_is_never_restored(monkeypatch, tmp_path):
    qd = VecQdrant()
    _seed_qdrant(monkeypatch, tmp_path, qd)
    h = _handler(monkeypatch, qd, "qdrant")
    backup = h.retire(_qcfg(), QD, None)  # the retire drops the live collection
    held = qd.state(backup)
    from connectors.table_manager import OverwriteRefused

    with pytest.raises(OverwriteRefused, match="is gone") as refused:
        h.retire(_qcfg(), QD, None)
    assert "or an earlier overwrite died after dropping it" in str(refused.value)
    assert QD not in qd.collections and qd.state(backup) == held


# ------------------------------------------------------------------ F5


def test_f5_unreadable_job_store_is_reported_as_unconfirmed_not_running(monkeypatch):
    import services.cancel_check as cancel_check
    from connectors.table_manager import OverwriteRefused

    class Down:
        def get_job(self, job_id):
            raise RuntimeError("job store down")

    class Purged:
        def get_job(self, job_id):
            return None

    wv = VecWeaviate()
    _seed_weaviate(monkeypatch, wv)
    h = _handler(monkeypatch, wv)
    monkeypatch.setattr(cancel_check, "active_job_store", lambda: (Purged(), "job_a"))
    h.retire(_cfg(), CLS, None)
    monkeypatch.setattr(cancel_check, "active_job_store", lambda: (Down(), "job_b"))
    with pytest.raises(OverwriteRefused) as down:
        h.retire(_cfg(), CLS, None)
    assert "could not be read to confirm whether job job_a is still running" in str(down.value)
    assert "Retry when the job store is reachable" in str(down.value)
    assert "right now" not in str(down.value)
    monkeypatch.setattr(cancel_check, "active_job_store", lambda: (Purged(), "job_b"))
    with pytest.raises(OverwriteRefused, match="still present next to"):  # purged owner: no lease
        h.retire(_cfg(), CLS, None)
