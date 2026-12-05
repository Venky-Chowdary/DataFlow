"""D285 round-2 review: each reviewer probe of dceff3e43 as a regression test.

Weaviate / Qdrant through the REST fakes of
``test_d285_vector_overwrite_all_or_nothing``; the engine runs in process
with the memory job store. pgvector probes live in
``test_d285_pgvector_overwrite_all_or_nothing`` (they need a server).

* C1  append / upsert / incremental into an occupied Weaviate class: no copy
      of the class; the failing writer call is undone from its pre-image
      journal, the committed calls stay and the watermark covers only them;
      the row ledger closes with the identity census.
* H1  a class / collection under the backup name that Datawrap did not make
      is refused and kept.
* H2  the copy limit is reported at Validate and before anything changes,
      in plain words (the setting stays in docs and logs); the per-object
      empty streams.
* H3  the backup names its owning job; a second overwrite refuses while that
      job runs; D36 claims one Weaviate class under both spellings.
* M1  a restore voids the run's checkpoint.
* M2  a complete backup next to the live object is refused (as SQL); a
      backup that no longer matches its digest is never restored.
* M4  Validate and the sync-modes doc disclose what a vector overwrite does.
* M5  a successful Qdrant overwrite keeps the operator's settings.
* M6  a cancelled append keeps its prefix; a cancelled overwrite restores.
* every failure exit settles the backup, the silent-loss exit included.
"""

from __future__ import annotations

import copy
import json
import os
import uuid
from pathlib import Path

import pytest

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")
os.environ.setdefault("DATAFLOW_EMBEDDING_MODEL", "hash/32")

import connectors.qdrant_writer as qdrant_writer  # noqa: E402
import connectors.weaviate_writer as weaviate_writer  # noqa: E402
from tests.test_d285_qdrant_to_weaviate_decimal_and_failed_run_residue import (  # noqa: E402
    CLS,
    QdrantSource,
    TypedWeaviate,
    _run,
)
from tests.test_d285_vector_overwrite_all_or_nothing import (  # noqa: E402
    BAK,
    QD,
    VecQdrant,
    VecWeaviate,
    _run_qdrant,
    _seed_qdrant,
    _seed_weaviate,
    _sqlite_source,
    _wv_state,
)

NOT_OURS = "was not made by Datawrap"
AMBIGUOUS = "from an earlier overwrite is still present next to"
LEASED = "is overwriting it right now"


class Crash(BaseException):
    """A process death: no ``except Exception`` cleanup runs."""


def _cfg():
    return {"type": "weaviate", "host": "127.0.0.1", "port": 8080}


def _qcfg():
    return {"type": "qdrant", "host": "127.0.0.1", "port": 6333}


def _handler(monkeypatch, wv, engine="weaviate"):
    from connectors.vector_overwrite_set_aside import VECTOR_HANDLERS

    module = weaviate_writer if engine == "weaviate" else qdrant_writer
    monkeypatch.setattr(module, "_requests_session", lambda: wv)
    monkeypatch.setenv("DATAFLOW_EGRESS_ALLOWLIST", "127.0.0.0/8,::1/128")
    return VECTOR_HANDLERS[engine]


def _fail_next_overwrite(monkeypatch, wv):
    wv.refuse_amount_suffix = ".9"
    res = _run(monkeypatch, QdrantSource({i: f"{i}.9" for i in range(1, 4)}), wv)
    wv.refuse_amount_suffix = ""
    return res


def _sid_set(wv):
    return {int(o["properties"]["source_id"]) for o in (wv.objects.get(CLS) or {}).values()}


class _Jobs:
    def __init__(self, **status):
        self.jobs = {k: {"status": v} for k, v in status.items()}

    def get_job(self, job_id):
        return self.jobs.get(job_id)


def _as_job(monkeypatch, store, job_id):
    import services.cancel_check as cancel_check

    monkeypatch.setattr(cancel_check, "active_job_store", lambda: (store, job_id))


# ------------------------------------------------------------- H1 not ours


def test_h1_weaviate_class_under_the_backup_name_without_our_marker_is_refused_and_kept(monkeypatch):
    wv = VecWeaviate()
    before = _seed_weaviate(monkeypatch, wv)
    wv.classes[BAK] = {"class": BAK, "properties": [{"name": "note", "dataType": ["text"]}]}
    wv.objects[BAK] = {"u1": {"class": BAK, "id": "u1", "properties": {"note": "user data"}}}
    mine = copy.deepcopy((wv.classes[BAK], wv.objects[BAK]))
    res = _run(monkeypatch, QdrantSource({i: f"{i}.5" for i in range(1, 4)}), wv)
    assert not res.success
    assert NOT_OURS in str(res.error) and BAK in str(res.error)
    assert (wv.classes.get(BAK), wv.objects.get(BAK)) == mine
    assert _wv_state(wv) == before


def test_h1_qdrant_collection_under_the_backup_name_without_our_marker_is_refused_and_kept(monkeypatch, tmp_path):
    qd = VecQdrant()
    src = _seed_qdrant(monkeypatch, tmp_path, qd)
    user = f"{QD}__df_bak"
    qd.put(f"http://127.0.0.1:6333/collections/{user}",
           data=json.dumps({"vectors": {"size": 4, "distance": "Cosine"}}))
    qd.put(f"http://127.0.0.1:6333/collections/{user}/points?wait=true", data=json.dumps(
        {"points": [{"id": 1, "vector": [0.1, 0.2, 0.3, 0.4], "payload": {"mine": True}}]}))
    before = qd.state(QD, user)
    res = _run_qdrant(monkeypatch, src, qd)
    assert not res.success
    assert NOT_OURS in str(res.error)
    assert qd.state(QD, user) == before


# ------------------------------------------------------ M2 crash leftovers


@pytest.mark.parametrize("point", ["copy_partial", "before_record"])
def test_m2_weaviate_crash_while_copying_leaves_an_incomplete_backup_of_ours_that_is_dropped(monkeypatch, point):
    from connectors import vector_overwrite_set_aside as vsa

    wv = VecWeaviate()
    before = _seed_weaviate(monkeypatch, wv, n=7)
    h = _handler(monkeypatch, wv)
    real_post = wv.post

    def post(url, data=None, headers=None, timeout=None, json=None):
        if point == "copy_partial" and url.endswith("/v1/batch/objects") and BAK in str(data):
            real_post(url, data=data, headers=headers, timeout=timeout, json=json)
            raise Crash("died after the first backup batch")
        if point == "before_record" and url.endswith("/v1/objects") and vsa._MARKER_PROPERTY in str(data):
            raise Crash("died before the record")
        return real_post(url, data=data, headers=headers, timeout=timeout, json=json)

    wv.post = post
    with pytest.raises(Crash):
        h.retire(_cfg(), CLS, None)
    del wv.post
    assert BAK in wv.classes and _wv_state(wv) == before  # the live class was not touched
    res = _fail_next_overwrite(monkeypatch, wv)
    assert not res.success
    assert _wv_state(wv) == before and BAK not in wv.classes


@pytest.mark.parametrize("point", ["after_record_before_empty", "mid_empty", "mid_restore_copy",
                                   "after_restore_before_drop"])
def test_m2_weaviate_complete_backup_next_to_the_live_class_is_refused_then_put_back(monkeypatch, point):
    wv = VecWeaviate()
    before = _seed_weaviate(monkeypatch, wv, n=7)
    h = _handler(monkeypatch, wv)
    real_post, real_delete = wv.post, wv.delete

    def delete(url, headers=None, timeout=None, data=None, json=None):
        if point == "after_record_before_empty" and url.endswith("/v1/batch/objects"):
            raise Crash("died before the empty")
        if point == "mid_empty" and url.endswith("/v1/batch/objects"):
            for k in list(wv.objects[CLS])[:3]:
                wv.objects[CLS].pop(k)
            raise Crash("died mid empty")
        if point == "after_restore_before_drop" and url.endswith(f"/v1/schema/{BAK}"):
            raise Crash("died before dropping the backup")
        return real_delete(url, headers=headers, timeout=timeout, data=data, json=json)

    def post(url, data=None, headers=None, timeout=None, json=None):
        out = real_post(url, data=data, headers=headers, timeout=timeout, json=json)
        if (point == "mid_restore_copy" and url.endswith("/v1/batch/objects")
                and f'"class":"{CLS}"' in str(data).replace(" ", "")):
            raise Crash("died mid restore")
        return out

    if point.startswith(("after_record", "mid_empty")):
        wv.delete = delete
        with pytest.raises(Crash):
            h.retire(_cfg(), CLS, None)
    else:
        h.retire(_cfg(), CLS, None)
        wv.post(f"http://x/v1/batch/objects", data=json.dumps({"objects": [  # the failed run's load
            {"class": CLS, "id": str(uuid.uuid4()), "properties": {"source_id": "99", "amount": "x"}}]}))
        wv.post, wv.delete = post, delete
        with pytest.raises(Crash):
            h.restore(_cfg(), CLS, BAK, None)
    wv.__dict__.pop("post", None)
    wv.__dict__.pop("delete", None)
    torn = copy.deepcopy((wv.classes, wv.objects))
    res = _fail_next_overwrite(monkeypatch, wv)
    assert not res.success
    assert AMBIGUOUS in str(res.error)
    assert (wv.classes, wv.objects) == torn  # neither side settled automatically
    h.restore(_cfg(), CLS, BAK, None)  # the message's "go back" path
    assert _wv_state(wv) == before and BAK not in wv.classes


def test_m2_weaviate_backup_changed_after_it_was_taken_is_never_restored(monkeypatch):
    wv = VecWeaviate()
    _seed_weaviate(monkeypatch, wv, n=7)
    h = _handler(monkeypatch, wv)
    h.retire(_cfg(), CLS, None)
    victim = next(k for k, o in wv.objects[BAK].items() if o["properties"].get("source_id"))
    wv.objects[BAK][victim]["properties"]["amount"] = "TAMPERED"
    held = copy.deepcopy(wv.objects[BAK])
    from connectors.table_manager import TableDropError

    with pytest.raises(TableDropError, match="no longer matches the content recorded"):
        h.restore(_cfg(), CLS, BAK, None)
    assert wv.objects[BAK] == held and not wv.objects.get(CLS)  # nothing copied back


def test_m2_qdrant_backup_changed_after_it_was_taken_is_never_restored(monkeypatch, tmp_path):
    qd = VecQdrant()
    _seed_qdrant(monkeypatch, tmp_path, qd)
    h = _handler(monkeypatch, qd, "qdrant")
    backup = h.retire(_qcfg(), QD, None)
    pid = next(iter(qd.points[backup]))
    qd.points[backup][pid]["payload"]["label"] = "TAMPERED"
    from connectors.table_manager import TableDropError

    with pytest.raises(TableDropError, match="no longer matches the content recorded"):
        h.restore(_qcfg(), QD, backup, None)
    assert backup in qd.collections and QD not in qd.collections


# --------------------------------------------------------------- H3 lease


def test_h3_second_overwrite_refuses_while_the_backup_owner_runs_then_the_owner_restores(monkeypatch):
    wv = VecWeaviate()
    before = _seed_weaviate(monkeypatch, wv, n=7)
    h = _handler(monkeypatch, wv)
    store = _Jobs(job_a="running", job_b="running")
    _as_job(monkeypatch, store, "job_a")
    assert h.retire(_cfg(), CLS, None) == BAK
    props = {p["name"]: p for p in wv.classes[BAK]["properties"]}
    assert props["_df_overwrite_record"]["description"].endswith("owner=job_a")  # the lease
    wv.post("http://x/v1/batch/objects", data=json.dumps({"objects": [
        {"class": CLS, "id": str(uuid.uuid4()), "properties": {"source_id": "A1", "amount": "a"}}]}))
    _as_job(monkeypatch, store, "job_b")
    from connectors.table_manager import OverwriteRefused

    with pytest.raises(OverwriteRefused, match=f"job job_a {LEASED}"):
        h.retire(_cfg(), CLS, None)
    assert BAK in wv.classes  # B changed nothing: A's load and A's backup are as A left them
    assert [o["properties"]["source_id"] for o in wv.objects[CLS].values()] == ["A1"]
    _as_job(monkeypatch, store, "job_a")
    h.restore(_cfg(), CLS, BAK, None)  # A fails: its own backup comes back intact
    assert _wv_state(wv) == before and BAK not in wv.classes


def test_h3_finished_owner_is_no_lease_and_the_leftover_is_refused_as_ambiguous(monkeypatch):
    wv = VecWeaviate()
    _seed_weaviate(monkeypatch, wv)
    h = _handler(monkeypatch, wv)
    store = _Jobs(job_a="failed")
    _as_job(monkeypatch, store, "job_a")
    h.retire(_cfg(), CLS, None)
    _as_job(monkeypatch, store, "job_b")
    from connectors.table_manager import OverwriteRefused

    with pytest.raises(OverwriteRefused, match=AMBIGUOUS):
        h.retire(_cfg(), CLS, None)
    assert BAK in wv.classes


def test_h3_qdrant_second_overwrite_refuses_while_the_backup_owner_runs(monkeypatch, tmp_path):
    qd = VecQdrant()
    _seed_qdrant(monkeypatch, tmp_path, qd)
    before = qd.state(QD)
    h = _handler(monkeypatch, qd, "qdrant")
    store = _Jobs(job_a="running")
    _as_job(monkeypatch, store, "job_a")
    backup = h.retire(_qcfg(), QD, None)
    assert any(a.endswith("_df_job_job_a") and c == backup for a, c in qd.aliases.items())
    _as_job(monkeypatch, store, "job_b")
    from connectors.table_manager import OverwriteRefused

    with pytest.raises(OverwriteRefused, match=f"job job_a {LEASED}"):
        h.retire(_qcfg(), QD, None)
    _as_job(monkeypatch, store, "job_a")
    h.restore(_qcfg(), QD, backup, None)
    assert qd.state(QD) == before and backup not in qd.collections


def test_h3_d36_claims_one_weaviate_class_under_both_spellings():
    from types import SimpleNamespace

    from connectors.weaviate_writer import _class_name
    from services.job_idempotency import destination_fingerprint
    from src.transfer.models import EndpointConfig

    def req(table):
        return SimpleNamespace(destination=EndpointConfig(
            kind="database", format="weaviate", host="h", port=8080, table=table))

    assert _class_name("my-docs") == _class_name("my_docs")
    assert destination_fingerprint(req("my-docs")) == destination_fingerprint(req("my_docs"))


# -------------------------------------------------------- C1 append journal


def _engine(monkeypatch, wv, chunk=None):
    from tests.test_property2_golden_path_never_blocked import _FakeMongo
    import src.transfer.engine as engine_mod
    import src.transfer.stream as stream_mod

    mongo = _FakeMongo()
    monkeypatch.setenv("DATAFLOW_EGRESS_ALLOWLIST", "127.0.0.0/8,::1/128")
    monkeypatch.setattr(engine_mod, "get_mongodb_service", lambda: mongo)
    monkeypatch.setattr(weaviate_writer, "_requests_session", lambda: wv)
    if chunk:
        monkeypatch.setattr(stream_mod, "CHUNK_SIZE", chunk)
    return mongo


def _req(src: Path, mode: str, *, pk=False, incremental=False, skip_preflight=False):
    from src.transfer.models import EndpointConfig, TransferRequest

    contracts = []
    if incremental:
        contracts = [{"name": "items", "cursor_field": "id", "sync_mode": mode, "selected": True}]
    elif pk:
        contracts = [{"stream": "items", "name": "items", "sync_mode": mode, "primary_key": "id"}]
    return TransferRequest(
        source=EndpointConfig(kind="database", format="sqlite", database=str(src), table="items"),
        destination=EndpointConfig(kind="database", format="weaviate", host="127.0.0.1", port=8080,
                                   table=CLS, extra={"embedding_model": "hash/32"}),
        sync_mode=mode, validation_mode="strict", stream_contracts=contracts,
        skip_preflight=skip_preflight or incremental,
    )


def _execute(req, job_id, **kw):
    from src.transfer.engine import UniversalTransferEngine

    return UniversalTransferEngine().execute_tracked(req, job_id, **kw)


def _cancel_when_sent(wv, mongo, job_id, source_id="41"):
    real = wv.post

    def post(url, data=None, headers=None, timeout=None, json=None):
        if url.endswith("/v1/batch/objects") and f'"source_id":"{source_id}"' in str(data).replace(" ", ""):
            mongo.jobs.setdefault(job_id, {})["cancel_requested"] = True
        return real(url, data=data, headers=headers, timeout=timeout, json=json)

    wv.post = post


@pytest.mark.parametrize("how", ["fail", "cancel"])
@pytest.mark.parametrize("mode,pk", [("full_refresh_append", False), ("upsert", True)])
def test_c1_failed_or_cancelled_append_keeps_committed_batches_and_resume_completes(
        monkeypatch, tmp_path, mode, pk, how):
    wv = VecWeaviate()
    mongo = _engine(monkeypatch, wv, chunk=20)
    src = tmp_path / "s.db"
    _sqlite_source(src, range(1, 6))
    assert _execute(_req(src, "full_refresh_overwrite"), "jseed").success
    _sqlite_source(src, range(1, 66))
    jid = "japp" + uuid.uuid4().hex[:6]
    if how == "fail":
        wv.refuse = frozenset({"55"})  # the third call of 20
    else:
        _cancel_when_sent(wv, mongo, jid)
    req = _req(src, mode, pk=pk)
    failed = _execute(req, jid)
    wv.__dict__.pop("post", None)
    wv.refuse = frozenset()
    mongo.jobs.get(jid, {}).pop("cancel_requested", None)
    assert not failed.success
    have = _sid_set(wv)
    assert set(range(1, 41)) <= have, "the committed calls (D134) were removed"
    from src.transfer.cancel_restore import restorable_on_cancel

    assert BAK not in wv.classes and not restorable_on_cancel(req.destination, req)  # no copy
    if how == "fail":
        assert not (set(range(41, 61)) & have), "the failing call was not undone"
    resumed = _execute(_req(src, mode, pk=pk), jid, resume=True)
    if not pk:  # a keyless append is not replayed; nothing the run committed is lost
        assert not resumed.success and "Cannot resume" in str(resumed.error)
        assert set(range(1, 41)) <= _sid_set(wv)
        return
    assert resumed.success, resumed.error
    assert _sid_set(wv) == set(range(1, 66))


@pytest.mark.parametrize("how", ["fail", "cancel"])
def test_c1_incremental_append_watermark_covers_only_committed_calls(monkeypatch, tmp_path, how):
    wv = VecWeaviate()
    mongo = _engine(monkeypatch, wv, chunk=20)
    src = tmp_path / "s.db"
    _sqlite_source(src, range(1, 6))
    assert _execute(_req(src, "incremental_append", incremental=True), "j1" + uuid.uuid4().hex[:6]).success
    _sqlite_source(src, range(1, 66))
    jid = "j2" + uuid.uuid4().hex[:6]
    if how == "fail":
        wv.refuse = frozenset({"55"})
    else:
        _cancel_when_sent(wv, mongo, jid)
    second = _execute(_req(src, "incremental_append", incremental=True), jid)
    wv.__dict__.pop("post", None)
    wv.refuse = frozenset()
    mongo.jobs.get(jid, {}).pop("cancel_requested", None)
    assert not second.success
    assert set(range(1, 41)) <= _sid_set(wv)
    third = _execute(_req(src, "incremental_append", incremental=True), "j3" + uuid.uuid4().hex[:6])
    assert third.success, third.error
    assert _sid_set(wv) == set(range(1, 66)), "rows behind the watermark never reach the class"


def test_c1_second_incremental_append_into_an_occupied_class_closes_the_ledger(monkeypatch, tmp_path):
    wv = VecWeaviate()
    _engine(monkeypatch, wv)
    src = tmp_path / "s.db"
    _sqlite_source(src, range(1, 6))
    assert _execute(_req(src, "incremental_append", incremental=True), "j1" + uuid.uuid4().hex[:6]).success
    _sqlite_source(src, range(1, 11))
    second = _execute(_req(src, "incremental_append", incremental=True), "j2" + uuid.uuid4().hex[:6])
    assert second.success, second.error
    assert "unproven" not in str(second.error or "")
    assert _sid_set(wv) == set(range(1, 11)) and BAK not in wv.classes


def test_c1_repeated_incremental_appends_never_lose_rows(monkeypatch, tmp_path):
    wv = VecWeaviate()
    _engine(monkeypatch, wv)
    src = tmp_path / "s.db"
    for upto in (5, 10, 15, 20):
        _sqlite_source(src, range(1, upto + 1))
        res = _execute(_req(src, "incremental_append", incremental=True), "j" + uuid.uuid4().hex[:6])
        assert res.success, (upto, res.error)
        assert _sid_set(wv) == set(range(1, upto + 1)) and BAK not in wv.classes


def test_c1_append_writer_call_rollback_restores_replaced_chunks_and_removes_added_ones(monkeypatch):
    """Unit: the journal puts back what one call replaced and deletes what it added."""
    wv = VecWeaviate()
    before = _seed_weaviate(monkeypatch, wv)
    wv.refuse_amount_suffix = ".99"  # this run's object for document 4 only, not its pre-image
    res = _run(monkeypatch, QdrantSource({i: f"{i}.{99 if i == 4 else 25}" for i in range(1, 9)}), wv,
               sync_mode="full_refresh_append")
    wv.refuse_amount_suffix = ""
    assert not res.success and "failing batch was rolled back" in str(res.error)
    assert _wv_state(wv) == before


# --------------------------------------------------------------- M6 cancel


def test_m6_cancelled_overwrite_puts_the_previous_class_back(monkeypatch, tmp_path):
    wv = VecWeaviate()
    mongo = _engine(monkeypatch, wv, chunk=20)
    src = tmp_path / "s.db"
    _sqlite_source(src, range(1, 6))
    assert _execute(_req(src, "full_refresh_overwrite"), "jseed").success
    before = _wv_state(wv)
    _sqlite_source(src, range(1, 66))
    jid = "jow" + uuid.uuid4().hex[:6]
    _cancel_when_sent(wv, mongo, jid)
    res = _execute(_req(src, "full_refresh_overwrite"), jid)
    wv.__dict__.pop("post", None)
    assert not res.success
    assert _wv_state(wv) == before and BAK not in wv.classes


def test_m6_the_append_snapshot_api_is_gone():
    import connectors.vector_overwrite_set_aside as vsa

    assert not hasattr(vsa, "keep_append_snapshot") and not hasattr(vsa, "APPEND_SNAPSHOT_KEY")


# ------------------------------------------------------------ M1 checkpoint


def test_m1_restored_overwrite_voids_its_checkpoint(monkeypatch, tmp_path):
    wv = VecWeaviate()
    mongo = _engine(monkeypatch, wv, chunk=20)
    src = tmp_path / "s.db"
    _sqlite_source(src, range(1, 6))
    assert _execute(_req(src, "full_refresh_overwrite"), "jseed").success
    before = _wv_state(wv)
    _sqlite_source(src, range(1, 66))
    wv.refuse = frozenset({"55"})
    jid = "jm1" + uuid.uuid4().hex[:6]
    res = _execute(_req(src, "full_refresh_overwrite"), jid)
    assert not res.success and _wv_state(wv) == before
    checkpoint = (mongo.jobs.get(jid) or {}).get("checkpoint") or {}
    assert int(checkpoint.get("rows_processed") or 0) == 0, checkpoint


# --------------------------------------------- every failure exit settles


def test_silent_loss_exit_restores_the_overwrite_backup(monkeypatch):
    import services.row_conservation as rc

    wv = VecWeaviate()
    before = _seed_weaviate(monkeypatch, wv)

    def refuse(*_a, **_k):
        raise rc.PopulationConservationError("injected: destination population does not close")

    monkeypatch.setattr(rc, "assert_population_conservation_closed", refuse)
    res = _run(monkeypatch, QdrantSource({i: f"{i}.75" for i in range(10, 20)}), wv)
    assert not res.success and "injected" in str(res.error)
    assert _wv_state(wv) == before and BAK not in wv.classes


# ----------------------------------------------------- H2 cap / streaming


def test_h2_validate_gate_blocks_an_overwrite_above_the_copy_limit_in_plain_words(monkeypatch):
    from services.overwrite_governance_gate import build_overwrite_governance_gate

    wv = VecWeaviate()
    _seed_weaviate(monkeypatch, wv)
    _handler(monkeypatch, wv)
    monkeypatch.setenv("DATAFLOW_VECTOR_OVERWRITE_BACKUP_MAX_OBJECTS", "4")

    def gate(limit_env):
        monkeypatch.setenv("DATAFLOW_VECTOR_OVERWRITE_BACKUP_MAX_OBJECTS", limit_env)
        return build_overwrite_governance_gate(
            sync_mode="full_refresh_overwrite", db_type="weaviate", table_exists=True,
            destination_config=_cfg(), destination_table=CLS, acknowledged=False)

    blocked = gate("4")
    assert blocked["status"] == "block"
    assert "holds 5 object(s), and an overwrite keeps a copy of at most 4" in blocked["message"]
    assert "DATAFLOW_" not in json.dumps(blocked)
    passed = gate("100")
    assert passed["status"] == "pass" and "empty, then partly loaded" in passed["message"]
    assert build_overwrite_governance_gate(
        sync_mode="full_refresh_append", db_type="weaviate", table_exists=True,
        destination_config=_cfg(), destination_table=CLS, acknowledged=False) is None


def test_h2_validate_gate_warns_when_the_index_cannot_be_counted():
    from services.overwrite_governance_gate import build_overwrite_governance_gate

    gate = build_overwrite_governance_gate(
        sync_mode="full_refresh_overwrite", db_type="qdrant", table_exists=True,
        destination_config=_qcfg(), destination_table=QD, acknowledged=False,
        probe=lambda cfg, table: {"ran": False, "count": None, "message": "timed out"})
    assert gate["status"] == "warn" and "refuses before anything changes" in gate["message"]
    assert "real name" in gate["message"]  # Qdrant: alias readers vs real-name readers


def test_h2_per_object_empty_streams_ids_without_vectors(monkeypatch):
    wv = TypedWeaviate()  # no batch delete: the per-object path
    _seed_weaviate(monkeypatch, wv)
    h = _handler(monkeypatch, wv)
    template = next(iter(wv.objects[CLS].values()))
    for _ in range(445):
        oid = str(uuid.uuid4())
        wv.objects[CLS][oid] = {**copy.deepcopy(template), "id": oid, "vector": [0.5] * 32}
    events = []
    real_get, real_delete = wv.get, wv.delete

    def get(url, headers=None, timeout=None, params=None):
        if url.endswith("/v1/objects") and (params or {}).get("class") == CLS:
            events.append(("list", str((params or {}).get("include") or "")))
        return real_get(url, headers=headers, timeout=timeout, params=params)

    def delete(url, headers=None, timeout=None, data=None, json=None):
        if f"/v1/objects/{CLS}/" in url:
            events.append(("delete", ""))
        return real_delete(url, headers=headers, timeout=timeout, data=data, json=json)

    wv.get, wv.delete = get, delete
    h._empty(h._rest(_cfg()), CLS)
    assert not wv.objects[CLS]
    lists = [i for i, e in enumerate(events) if e[0] == "list"]
    first_delete = next(i for i, e in enumerate(events) if e[0] == "delete")
    assert len(lists) > 2 and first_delete < lists[-1], "every page was read before the first delete"
    assert not any("vector" in e[1] for e in events if e[0] == "list")


def test_h2_backup_class_keeps_the_vector_index_settings(monkeypatch):
    wv = VecWeaviate()
    _seed_weaviate(monkeypatch, wv)
    wv.classes[CLS]["vectorIndexType"] = "hnsw"
    wv.classes[CLS]["vectorIndexConfig"] = {"distance": "dot", "ef": 64}
    h = _handler(monkeypatch, wv)
    created, real = [], wv.post

    def post(url, data=None, headers=None, timeout=None, json=None):
        if url.endswith("/v1/schema"):
            created.append(__import__("json").loads(data))
        return real(url, data=data, headers=headers, timeout=timeout, json=json)

    wv.post = post
    h.retire(_cfg(), CLS, None)
    (backup,) = [c for c in created if c["class"] == BAK]
    assert backup.get("vectorIndexConfig") == {"distance": "dot", "ef": 64}
    assert backup.get("vectorIndexType") == "hnsw"


# ------------------------------------------------------------------ M4 docs


def test_m4_validate_and_docs_disclose_vector_overwrites():
    from connectors.overwrite_governance import describe_overwrite_governance

    for engine in ("weaviate", "qdrant", "pgvector"):
        disclosure = describe_overwrite_governance(engine)
        assert disclosure and disclosure["engine"] == engine
        assert any("copy limit" in n for n in disclosure["notes"])
    assert any("empty, then partly loaded" in n for n in describe_overwrite_governance("weaviate")["notes"])
    assert any("real name" in n for n in describe_overwrite_governance("qdrant")["notes"])
    doc = (Path(__file__).resolve().parents[3] / "docs/use/sync-modes.md").read_text()
    for needle in ("Weaviate", "Qdrant", "pgvector", "copy limit", "alias"):
        assert needle in doc, needle


# ---------------------------------------------------------- M5 Qdrant config


def test_m5_qdrant_successful_overwrite_keeps_the_operator_settings(monkeypatch, tmp_path):
    qd = VecQdrant()
    src = _seed_qdrant(monkeypatch, tmp_path, qd)
    _sqlite_source(src, [10, 11, 12])
    res = _run_qdrant(monkeypatch, src, qd)
    assert res.success, res.error
    assert (qd.configs[QD].get("hnsw_config") or {}).get("m") == 32
    assert "label" in (qd.indexes.get(QD) or {})
    assert qd.aliases.get("d285_reader") == QD


# -------------------------------------------------------- probes that held


def test_p6_destination_schema_hides_reserved_properties(monkeypatch):
    from connectors.weaviate_writer import weaviate_destination_schema

    wv = VecWeaviate()
    wv.classes[CLS] = {"class": CLS, "properties": [
        {"name": "source_id", "dataType": ["int"]},
        {"name": "_df_doc_hash", "dataType": ["text"]},
        {"name": "price", "dataType": ["number"]}]}
    _handler(monkeypatch, wv)
    out = weaviate_destination_schema(_cfg(), CLS)
    assert "_df_doc_hash" not in out and out["price"] == "FLOAT"


def test_p2b_qdrant_round_trip_keeps_named_sparse_vectors_and_big_payloads(monkeypatch):
    qd = VecQdrant()
    h = _handler(monkeypatch, qd, "qdrant")
    name = "adv_rich"
    qd.put(f"http://127.0.0.1:6333/collections/{name}", data=json.dumps({
        "vectors": {"dense": {"size": 3, "distance": "Dot"}},
        "sparse_vectors": {"text": {}},
        "quantization_config": {"scalar": {"type": "int8"}},
    }))
    qd.indexes[name]["tags"] = {"data_type": "keyword"}
    qd.aliases["reader"] = name
    pts = [{"id": i, "vector": {"dense": [0.1 * i, 1e-38, 3.4028234663852886e38],
                                "text": {"indices": [1, 7], "values": [0.5, 0.25]}},
            "payload": {"n": 2 ** 63 - 1, "nested": {"a": [1, {"b": 12345678901234567890}]}, "f": 0.1}}
           for i in range(1, 6)]
    qd.put(f"http://127.0.0.1:6333/collections/{name}/points?wait=true", data=json.dumps({"points": pts}))
    before = qd.state(name)
    backup = h.retire(_qcfg(), name, None)
    assert qd.aliases.get("reader") == backup  # alias readers keep the old points during the run
    h.restore(_qcfg(), name, backup, None)
    assert qd.state(name) == before
