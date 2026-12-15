"""D285 AC-2 - a failed overwrite into an existing vector destination changes nothing.

QA sweep (Cleanup 4871b9699): a full_refresh_overwrite into an EXISTING
Weaviate class that failed mid-run reported "partial write (27 committed)" and
left "objects before=5 after=29": Weaviate wrote in place, and the undo only
acted when the run had created the class or found it empty. A Qdrant
overwrite dropped the live collection before the first point was judged, so a
failed run lost the previous collection outright.

Fix (connectors/vector_overwrite_set_aside.py): the overwrite clear keeps the
previous generation aside in ``<live>__df_bak`` (objects / points with their
vectors, the class schema or the collection config and payload indexes, the
embedding fingerprint, Qdrant aliases) and the engine's existing settle hook
restores it on any failure or drops it on success.

Side note fixed here too: an append into an existing class was refused at
plan as "Lossy / fidelity collapse (id, amount, code)" because the Weaviate
destination probe returned the class without its property types.

No Weaviate / Qdrant server here: REST fakes that parse bodies the way the
servers do (they keep vectors, honour filters, aliases and payload indexes);
the engine runs in process with the memory job store.
"""

from __future__ import annotations

import copy
import json
import os
import re
import sqlite3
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
    FP_CLASS,
    QdrantSource,
    TypedWeaviate,
    _run,
)
from tests.test_r13_precision_vector_decimal_exact_text import QdrantFake, _body, _Resp  # noqa: E402

BAK = f"{CLS}__df_bak"


@pytest.fixture(autouse=True)
def isolate_quality_history(monkeypatch, tmp_path):
    monkeypatch.delenv("DATAWRAP_QUALITY_PROFILES_DIR", raising=False)
    monkeypatch.setenv("DATAFLOW_QUALITY_PROFILES_DIR", str(tmp_path / "quality"))


# ------------------------------------------------------------------ fakes


class VecWeaviate(TypedWeaviate):
    """Keeps vectors, filters GraphQL Get by source_id, serves batch delete.

    ``refuse_amount_suffix`` refuses this run's objects only (by their amount),
    never the restore's copies of earlier objects that share a source_id.
    """

    refuse_amount_suffix = ""

    def _store(self, cls, obj):
        super()._store(cls, obj)
        if obj.get("vector") is not None:
            self.objects[cls][obj["id"]]["vector"] = list(obj["vector"])

    def post(self, url, data=None, headers=None, timeout=None, json=None):
        body = _body(data, json)
        if url.endswith("/v1/batch/objects") and self.refuse_amount_suffix:
            self.refuse = frozenset(
                str(o["properties"].get("source_id")) for o in body.get("objects", [])
                if str(o["properties"].get("amount", "")).endswith(self.refuse_amount_suffix))
        if url.endswith("/v1/graphql") and re.search(r"Get\s*\{\s*(\w+)", body.get("query", "")):
            q = body["query"]
            cls = re.search(r"Get\s*\{\s*(\w+)", q).group(1)
            want = set(re.findall(r'valueText:\s*"([^"]*)"', q))
            objs = [o for o in self.objects.get(cls, {}).values()
                    if not want or str(o["properties"].get("source_id")) in want]
            return _Resp(200, {"data": {"Get": {cls: [
                {**o["properties"], "_additional": {"id": o["id"]}} for o in objs]}}})
        return super().post(url, data=data, headers=headers, timeout=timeout, json=json)

    def delete(self, url, headers=None, timeout=None, data=None, json=None):
        if url.endswith("/v1/batch/objects"):
            match = _body(data, json).get("match") or {}
            gone = self.objects.get(match.get("class"), {})
            n = len(gone)
            gone.clear()
            return _Resp(200, {"results": {"matches": n, "successful": n, "failed": 0}})
        return super().delete(url, headers=headers, timeout=timeout, data=data, json=json)


def _match(point, filt):
    if not filt:
        return True
    payload = point.get("payload") or {}
    for cond in filt.get("must") or []:
        if "key" in cond:
            m = cond.get("match") or {}
            allowed = m.get("any") if "any" in m else [m.get("value")]
            if payload.get(cond["key"]) not in allowed:
                return False
        if "has_id" in cond and str(point["id"]) not in {str(i) for i in cond["has_id"]}:
            return False
    for cond in filt.get("must_not") or []:
        if "has_id" in cond and str(point["id"]) in {str(i) for i in cond["has_id"]}:
            return False
    return True


class VecQdrant(QdrantFake):
    """Qdrant REST with config, payload indexes, aliases, filters and vectors."""

    _PARAMS = ("vectors", "sparse_vectors", "shard_number", "replication_factor",
               "write_consistency_factor", "on_disk_payload")

    def __init__(self):
        super().__init__()
        self.configs: dict[str, dict] = {}
        self.indexes: dict[str, dict] = {}
        self.aliases: dict[str, str] = {}
        self.fail_upsert: tuple[str, int] | None = None  # (collection, after N ok upserts)
        self._upserts: dict[str, int] = {}

    def state(self, *names):
        return copy.deepcopy({
            n: {"config": self.configs.get(n), "indexes": self.indexes.get(n),
                "points": self.points.get(n)} for n in names
        }) | {"aliases": dict(self.aliases)}

    def get(self, url, headers=None, timeout=None, params=None):
        m = re.search(r"/collections/([^/?]+)/aliases$", url)
        if m:
            return _Resp(200, {"result": {"aliases": [
                {"alias_name": a, "collection_name": c} for a, c in self.aliases.items()
                if c == m.group(1)]}})
        c = self._coll(url)
        if c in self.collections and url.rstrip("/").endswith(f"/collections/{c}"):
            return _Resp(200, {"result": {
                "status": "green", "points_count": len(self.points.get(c, {})),
                "config": self.configs[c],
                "payload_schema": {f: dict(s, points=len(self.points.get(c, {})))
                                   for f, s in self.indexes.get(c, {}).items()},
            }})
        return super().get(url, headers=headers, timeout=timeout, params=params)

    def put(self, url, data=None, headers=None, timeout=None, json=None):
        body = _body(data, json)
        c = self._coll(url)
        if re.search(r"/collections/[^/?]+$", url.split("?")[0]):
            cfg = {"params": {k: body[k] for k in self._PARAMS if k in body}}
            for src, dst in (("hnsw_config", "hnsw_config"), ("optimizers_config", "optimizer_config"),
                             ("wal_config", "wal_config"), ("quantization_config", "quantization_config")):
                if src in body:
                    cfg[dst] = body[src]
            self.configs[c] = cfg
            self.indexes.setdefault(c, {})
        if "/index" in url:
            schema = body["field_schema"]
            self.indexes.setdefault(c, {})[body["field_name"]] = (
                {"data_type": schema} if isinstance(schema, str)
                else {"data_type": schema.get("type"), "params": schema})
            return _Resp(200, {"result": {"status": "completed"}, "status": "ok"})
        if "/points" in url and self.fail_upsert and c == self.fail_upsert[0]:
            done = self._upserts.get(c, 0)
            if done >= self.fail_upsert[1]:
                self.fail_upsert = None  # one failure: the restore's own upserts land
                return _Resp(500, {"status": {"error": "injected upsert failure"}})
            self._upserts[c] = done + 1
        return super().put(url, data=data, headers=headers, timeout=timeout, json=json)

    def patch(self, url, data=None, headers=None, timeout=None, json=None):
        """``PATCH /collections/{name}``: update settings of an existing collection."""
        body, c = _body(data, json), self._coll(url)
        if c not in self.configs:
            return _Resp(404, {"status": {"error": "not found"}})
        for src, dst in (("hnsw_config", "hnsw_config"), ("optimizers_config", "optimizer_config"),
                         ("quantization_config", "quantization_config")):
            if src in body:
                self.configs[c][dst] = {**(self.configs[c].get(dst) or {}), **body[src]}
        return _Resp(200, {"result": True, "status": "ok"})

    def post(self, url, data=None, headers=None, timeout=None, json=None):
        body = _body(data, json)
        c = self._coll(url)
        if url.endswith("/collections/aliases"):
            for action in body.get("actions") or []:
                if "delete_alias" in action:
                    self.aliases.pop(action["delete_alias"]["alias_name"], None)
                if "create_alias" in action:
                    a = action["create_alias"]
                    self.aliases[a["alias_name"]] = a["collection_name"]
            return _Resp(200, {"result": True, "status": "ok"})
        pts = [p for p in self.points.get(c, {}).values() if _match(p, body.get("filter"))]
        if url.endswith("/points/scroll"):
            limit = int(body.get("limit") or 10)
            ids = [str(p["id"]) for p in pts]
            off = body.get("offset")
            start = ids.index(str(off)) if off is not None and str(off) in ids else 0
            page = pts[start:start + limit]
            vec = body.get("with_vector", body.get("with_vectors"))
            out = [{"id": p["id"], "payload": p.get("payload", {}),
                    **({"vector": p.get("vector")} if vec else {})} for p in page]
            nxt = pts[start + limit]["id"] if start + limit < len(pts) else None
            return _Resp(200, {"result": {"points": out, "next_page_offset": nxt}, "status": "ok"})
        if url.endswith("/points/count"):
            return _Resp(200, {"result": {"count": len(pts)}, "status": "ok"})
        if "/points/delete" in url and "filter" in body:
            for p in pts:
                self.points[c].pop(str(p["id"]), None)
            return _Resp(200, {"result": {"status": "completed"}, "status": "ok"})
        if "/points/delete" in url:  # by id, with or without ?wait=true
            for i in body.get("points") or []:
                self.points.get(c, {}).pop(str(i), None)
            return _Resp(200, {"result": {"status": "completed"}, "status": "ok"})
        return super().post(url, data=data, headers=headers, timeout=timeout, json=json)

    def delete(self, url, headers=None, timeout=None, data=None, json=None):
        c = self._coll(url)
        for a in [a for a, t in self.aliases.items() if t == c]:
            del self.aliases[a]  # Qdrant drops a collection's aliases with it
        self.configs.pop(c, None)
        self.indexes.pop(c, None)
        return super().delete(url, headers=headers, timeout=timeout, data=data, json=json)


# --------------------------------------------------------------- helpers


def _wv_state(wv):
    return copy.deepcopy({
        "schema": wv.classes.get(CLS), "objects": wv.objects.get(CLS),
        "fingerprint": wv.objects.get(FP_CLASS),
    })


def _seed_weaviate(monkeypatch, wv, n=5):
    first = _run(monkeypatch, QdrantSource({i: f"{i}.5" for i in range(1, n + 1)}), wv)
    assert first.success, first.error
    assert len(wv.objects[CLS]) == n
    return _wv_state(wv)


def _sids(objs):
    return sorted(int(o["properties"]["source_id"]) for o in (objs or {}).values())


def _sqlite_source(path: Path, ids) -> None:
    conn = sqlite3.connect(str(path))
    with conn:
        conn.execute("DROP TABLE IF EXISTS items")
        conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT, qty INTEGER)")
        conn.executemany("INSERT INTO items VALUES (?, ?, ?)",
                         [(i, f"label {i}", i * 10) for i in ids])
    conn.close()


QD = "d285_qd_live"


def _run_qdrant(monkeypatch, src: Path, qd, *, sync_mode="full_refresh_overwrite"):
    from tests.test_property2_golden_path_never_blocked import _FakeMongo
    import src.transfer.engine as engine_mod
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import EndpointConfig, TransferRequest

    class _Mongo(_FakeMongo):
        def update_job_fields(self, *a, **k):
            return None

    monkeypatch.setenv("DATAFLOW_EGRESS_ALLOWLIST", "127.0.0.0/8,::1/128")
    monkeypatch.setattr(engine_mod, "get_mongodb_service", lambda: _Mongo())
    monkeypatch.setattr(qdrant_writer, "_requests_session", lambda: qd)
    req = TransferRequest(
        source=EndpointConfig(kind="database", format="sqlite", database=str(src), table="items"),
        destination=EndpointConfig(kind="database", format="qdrant", host="127.0.0.1", port=6333,
                                   table=QD, extra={"embedding_model": "hash/32"}),
        sync_mode=sync_mode, validation_mode="strict",
        # Qdrant's g2 refusal is D445 (separate story): this file proves the write path.
        skip_preflight=True,
    )
    return UniversalTransferEngine().execute_tracked(req, "job" + uuid.uuid4().hex[:8])


def _seed_qdrant(monkeypatch, tmp_path, qd, n=5):
    src = tmp_path / "src.db"
    _sqlite_source(src, range(1, n + 1))
    first = _run_qdrant(monkeypatch, src, qd)
    assert first.success, first.error
    assert len(qd.points[QD]) == n
    # Things an operator adds to a collection; a restore must give them back.
    qd.configs[QD]["hnsw_config"] = {"m": 32, "ef_construct": 200}
    qd.indexes[QD]["label"] = {"data_type": "text"}
    qd.aliases["d285_reader"] = QD
    return src


# ---------------------------------------------------------------- Weaviate


@pytest.mark.parametrize("bad_id", ["", "west\x1feu"])
def test_weaviate_invalid_identity_does_not_change_existing_class(monkeypatch, bad_id):
    wv = VecWeaviate()
    before = _seed_weaviate(monkeypatch, wv)
    result = weaviate_writer.write_mapped_rows(
        host="127.0.0.1",
        port=8080,
        database="",
        username="",
        password="",
        schema="",
        connection_string="",
        ssl=False,
        table_name=CLS,
        headers=["tenant", "id", "content"],
        data_rows=[["west", "1", "valid"], [bad_id, "2", "invalid"]],
        mappings=[{"source": k, "target": k} for k in ("tenant", "id", "content")],
        column_types={},
        destination_column_types={"tenant": "TEXT", "id": "TEXT", "content": "TEXT"},
        destination_pk_columns=["tenant", "id"],
        content_column="content",
        embedding_model="hash/32",
        create_table=False,
    )
    assert not result.ok
    assert result.rows_written == 0
    assert "identity" in (result.error or "").lower()
    assert _wv_state(wv) == before


@pytest.mark.parametrize("fake", [VecWeaviate, TypedWeaviate], ids=["batch-delete", "per-object-delete"])
def test_weaviate_overwrite_failing_mid_run_leaves_the_existing_class_byte_identical(monkeypatch, fake):
    wv = fake()
    before = _seed_weaviate(monkeypatch, wv)
    wv.refuse = frozenset({"120"})  # batch 2 of 150: batch 1 (100 objects) was accepted
    res = _run(monkeypatch, QdrantSource({i: f"{i}.25" for i in range(1, 151)}), wv)
    assert not res.success
    assert "rejected 1 batch object" in str(res.error)
    assert "restored" in str(res.error).lower()
    assert _wv_state(wv) == before
    assert BAK not in wv.classes


def test_weaviate_overwrite_success_is_exactly_the_new_data(monkeypatch):
    wv = VecWeaviate()
    _seed_weaviate(monkeypatch, wv)
    res = _run(monkeypatch, QdrantSource({i: f"{i}.75" for i in range(10, 13)}), wv)
    assert res.success, res.error
    assert _sids(wv.objects[CLS]) == [10, 11, 12]
    assert {o["properties"]["amount"] for o in wv.objects[CLS].values()} == {"10.75", "11.75", "12.75"}
    assert all(o.get("vector") for o in wv.objects[CLS].values())
    assert BAK not in wv.classes


def _crash_before_settle(monkeypatch):
    """The process dies after the writer failed, before the backup is settled."""
    import src.transfer.engine as engine_mod

    monkeypatch.setattr(engine_mod, "_settle_overwrite_backup", lambda *a, **k: True)


def _wv_cfg():
    return {"type": "weaviate", "host": "127.0.0.1", "port": 8080}


def test_weaviate_crash_leftover_is_refused_with_both_kept_then_put_back_by_the_operator(monkeypatch):
    """M2: a complete backup next to the live class is never settled automatically (as SQL)."""
    from connectors.vector_overwrite_set_aside import VECTOR_HANDLERS

    wv = VecWeaviate()
    before = _seed_weaviate(monkeypatch, wv)
    with monkeypatch.context() as m:
        _crash_before_settle(m)
        wv.refuse = frozenset({"120"})
        crashed = _run(monkeypatch, QdrantSource({i: f"{i}.25" for i in range(1, 151)}), wv)
    assert not crashed.success
    assert BAK in wv.classes and _wv_state(wv) != before  # emptied, backup left behind
    torn = copy.deepcopy((wv.classes, wv.objects))
    wv.refuse = frozenset()
    again = _run(monkeypatch, QdrantSource({i: f"{i}.9" for i in range(1, 4)}), wv)
    assert not again.success
    err = str(again.error)
    assert f"backup {BAK} from an earlier overwrite is still present next to {CLS}" in err
    assert "delete the class" in err and "Grant DROP" not in err
    assert (wv.classes, wv.objects) == torn  # refused before anything was changed
    # The operator takes the message's "go back" path (the handler's own restore).
    VECTOR_HANDLERS["weaviate"].restore(_wv_cfg(), CLS, BAK, None)
    assert _wv_state(wv) == before and BAK not in wv.classes
    ok = _run(monkeypatch, QdrantSource({i: f"{i}.9" for i in range(20, 23)}), wv)
    assert ok.success, ok.error
    assert _sids(wv.objects[CLS]) == [20, 21, 22] and BAK not in wv.classes


def _own_backup_class(owner=""):
    from connectors.vector_overwrite_set_aside import _MARKER_PROPERTY, _OWNER_PREFIX

    return {"class": BAK, "properties": [
        {"name": "source_id", "dataType": ["text"]},
        {"name": _MARKER_PROPERTY, "dataType": ["text"], "description": f"{_OWNER_PREFIX}{owner}"}]}


def test_weaviate_incomplete_leftover_backup_of_ours_is_dropped_and_ignored(monkeypatch):
    wv = VecWeaviate()
    before = _seed_weaviate(monkeypatch, wv)
    # A run died while copying: the backup class (ours: it declares the
    # reserved property) exists without its record; the live class was untouched.
    wv.classes[BAK] = _own_backup_class("a-dead-job")
    wv.objects[BAK] = {k: copy.deepcopy(v) for k, v in list(before["objects"].items())[:2]}
    wv.refuse_amount_suffix = ".9"
    res = _run(monkeypatch, QdrantSource({i: f"{i}.9" for i in range(1, 4)}), wv)
    assert not res.success
    assert _wv_state(wv) == before and BAK not in wv.classes
    wv.refuse_amount_suffix, wv.refuse = "", frozenset()
    ok = _run(monkeypatch, QdrantSource({i: f"{i}.9" for i in range(7, 9)}), wv)
    assert ok.success, ok.error
    assert _sids(wv.objects[CLS]) == [7, 8] and BAK not in wv.classes


def test_weaviate_class_above_the_backup_limit_is_refused_before_anything_changes(monkeypatch):
    wv = VecWeaviate()
    before = _seed_weaviate(monkeypatch, wv)
    monkeypatch.setenv("DATAFLOW_VECTOR_OVERWRITE_BACKUP_MAX_OBJECTS", "4")
    wv.batch_bodies.clear()
    res = _run(monkeypatch, QdrantSource({i: f"{i}.9" for i in range(1, 4)}), wv)
    assert not res.success
    err = str(res.error)
    assert "holds 5 object(s), and an overwrite keeps a copy of at most 4" in err
    # H2: plain words; the setting is for operators (docs and logs), never the job message.
    assert "DATAFLOW_" not in err and "Could not drop" not in err and "Grant DROP" not in err
    assert wv.batch_bodies == [] and _wv_state(wv) == before and BAK not in wv.classes


def test_weaviate_append_into_an_existing_class_is_planned_and_keeps_prior_objects(monkeypatch):
    """Side note: the class's own text carriers round-trip, so append is not a collapse."""
    wv = VecWeaviate()
    before = _seed_weaviate(monkeypatch, wv)
    res = _run(monkeypatch, QdrantSource({i: f"{i}.5" for i in range(6, 9)}), wv,
               sync_mode="full_refresh_append")
    assert res.success, res.error
    assert _sids(wv.objects[CLS]) == [1, 2, 3, 4, 5, 6, 7, 8]
    for oid, obj in before["objects"].items():
        assert wv.objects[CLS][oid] == obj  # untouched
    assert BAK not in wv.classes  # an append takes no copy


@pytest.mark.parametrize("fake", [VecWeaviate, TypedWeaviate], ids=["batch-delete", "per-object-delete"])
def test_weaviate_append_failing_mid_run_leaves_the_existing_class_byte_identical(monkeypatch, fake):
    """Ids 1-5 are re-sent with new amounts (an upsert changes them) and 6-10 are new.

    Weaviate stores the rest of a batch it partly refuses, so 9 objects land.
    """
    wv = fake()
    before = _seed_weaviate(monkeypatch, wv)
    wv.refuse = frozenset({"8"})
    res = _run(monkeypatch, QdrantSource({i: f"{i}.25" for i in range(1, 11)}), wv,
               sync_mode="full_refresh_append")
    assert not res.success
    assert "rejected 1 batch object" in str(res.error)
    assert "failing batch was rolled back" in str(res.error)
    assert _wv_state(wv) == before
    assert BAK not in wv.classes  # no copy: the writer's journal undid the failing batch


def test_weaviate_append_from_a_file_failing_mid_run_leaves_the_existing_class_byte_identical(monkeypatch):
    """A file source writes through the file stream; the same writer journal undoes the batch."""
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import EndpointConfig, TransferRequest

    wv = VecWeaviate()
    before = _seed_weaviate(monkeypatch, wv)
    wv.refuse = frozenset({"8"})
    body = "id,amount\n" + "".join(f"{i},{i}.25\n" for i in range(1, 11))
    req = TransferRequest(
        source=EndpointConfig(kind="file", format="csv"),
        destination=EndpointConfig(kind="database", format="weaviate", host="127.0.0.1", port=8080,
                                   table=CLS, extra={"embedding_model": "hash/32"}),
        source_filename="d285.csv", source_content=body.encode(),
        sync_mode="full_refresh_append", validation_mode="strict",
    )
    res = UniversalTransferEngine().execute_tracked(req, "job" + uuid.uuid4().hex[:8])
    assert not res.success
    assert "rejected 1 batch object" in str(res.error)
    assert (res.destination_summary or {}).get("failed_batch_rolled_back") is True
    assert res.records_transferred == 0  # nothing of the failing batch remains
    assert _wv_state(wv) == before and BAK not in wv.classes


def test_weaviate_append_takes_no_copy_so_the_copy_limit_does_not_apply(monkeypatch):
    """C1: the journal's cost is the batch's delta; an append is never capped or copied."""
    wv = VecWeaviate()
    _seed_weaviate(monkeypatch, wv)
    monkeypatch.setenv("DATAFLOW_VECTOR_OVERWRITE_BACKUP_MAX_OBJECTS", "1")
    res = _run(monkeypatch, QdrantSource({i: f"{i}.9" for i in range(6, 9)}), wv,
               sync_mode="full_refresh_append")
    assert res.success, res.error
    assert _sids(wv.objects[CLS]) == [1, 2, 3, 4, 5, 6, 7, 8] and BAK not in wv.classes


def test_identity_ledger_counts_from_zero_only_after_an_overwrite_emptied_this_table():
    from types import SimpleNamespace

    from connectors.vector_overwrite_set_aside import overwrite_emptied
    from services.row_conservation import (
        DEST_IDENTITY_READBACK, VECTOR_EMPTIED_KEY, account_population,
    )

    def ledger(vector):
        return account_population(
            rows_read=3, dest_count=3, dest_count_source=DEST_IDENTITY_READBACK,
            dest_count_before=5, rejected_rows=0, coerced_null_rows=0, rows_skipped=0,
            writer_ack=3, sync_mode="full_refresh_overwrite", vector=vector)

    assert not ledger({"identity_rows": 3}).balanced  # 5 identities may still be there
    closed = ledger({"identity_rows": 3, VECTOR_EMPTIED_KEY: True})
    assert closed.balanced and closed.unaccounted == 0
    over = SimpleNamespace(extra={"overwrite_backup": f"{CLS}__df_bak", "overwrite_backup_engine": "weaviate"})
    assert overwrite_emptied(over, "weaviate") and not overwrite_emptied(over, "qdrant")
    # LOW: the flag belongs to the table whose backup it is, not to every table of the run.
    assert overwrite_emptied(over, "weaviate", CLS)
    assert not overwrite_emptied(over, "weaviate", "SomeOtherClass")


def test_identity_ledger_closes_an_append_into_an_occupied_index_with_the_census():
    """C1: the false "Vector identity keyed conservation is unproven" on every append."""
    from services.row_conservation import DEST_IDENTITY_READBACK, account_population

    def ledger(identity, added, present, read=4):
        return account_population(
            rows_read=read, dest_count=identity, dest_count_source=DEST_IDENTITY_READBACK,
            dest_count_before=5, rejected_rows=0, coerced_null_rows=0, rows_skipped=0,
            writer_ack=read, sync_mode="incremental_append",
            vector={"identity_rows": identity, "vector_identities_added": added,
                    "vector_identities_present": present})

    assert ledger(8, 3, 1).balanced  # 3 new documents, 1 re-sent: 5 + 3 = 8
    assert not ledger(7, 3, 1).balanced  # one added document is not in the index
    assert ledger(7, 3, 1).unaccounted == 1
    assert not ledger(8, 3, 0).balanced  # a row read is neither added nor held


def test_weaviate_decimal_into_an_existing_number_property_is_still_a_collapse(monkeypatch):
    wv = VecWeaviate()
    wv.classes[CLS] = {"class": CLS, "properties": [
        {"name": n, "dataType": [d]} for n, d in (
            ("content", "text"), ("source_id", "text"), ("chunk_index", "int"),
            ("amount", "number"), ("code", "text"))]}
    wv.objects[CLS] = {}
    res = _run(monkeypatch, QdrantSource({1: "99999999999.999999", 2: "1.5"}), wv,
               sync_mode="full_refresh_append")
    assert not res.success
    assert "amount DECIMAL(17,6) → FLOAT" in str(res.error)
    assert wv.batch_bodies == [] and wv.objects[CLS] == {}


def test_weaviate_destination_probe_reads_the_class_property_types(monkeypatch):
    from src.transfer.endpoint_intelligence import introspect_endpoint
    from src.transfer.models import EndpointConfig

    wv = VecWeaviate()
    wv.classes[CLS] = {"class": CLS, "properties": [
        {"name": "source_id", "dataType": ["text"]}, {"name": "amount", "dataType": ["text"]},
        {"name": "qty", "dataType": ["int"]}, {"name": "_df_doc_hash", "dataType": ["text"]}]}
    monkeypatch.setattr(weaviate_writer, "_requests_session", lambda: wv)
    monkeypatch.setenv("DATAFLOW_EGRESS_ALLOWLIST", "127.0.0.0/8,::1/128")
    info = introspect_endpoint(EndpointConfig(
        kind="database", format="weaviate", host="127.0.0.1", port=8080, table=CLS,
        extra={"introspect_purpose": "destination"}))
    assert info["table_exists"] is True
    # ``id`` is the object identity, carried by source_id; _df_* is bookkeeping.
    assert info["schema"] == {"source_id": "TEXT", "amount": "TEXT", "qty": "INTEGER", "id": "TEXT"}


# ------------------------------------------------------------------ Qdrant


@pytest.mark.parametrize("bad_id", ["", "west\x1feu"])
@pytest.mark.parametrize("with_mappings", [True, False])
def test_qdrant_invalid_identity_does_not_change_existing_collection(
    monkeypatch, tmp_path, bad_id, with_mappings
):
    qd = VecQdrant()
    _seed_qdrant(monkeypatch, tmp_path, qd)
    before = qd.state(QD, "_df_vector_collections")
    result = qdrant_writer.write_mapped_rows(
        host="127.0.0.1",
        port=6333,
        database="",
        username="",
        password="",
        schema="",
        connection_string="",
        ssl=False,
        table_name=QD,
        headers=["tenant", "id", "content"],
        data_rows=[["west", "1", "valid"], [bad_id, "2", "invalid"]],
        mappings=(
            [{"source": k, "target": k} for k in ("tenant", "id", "content")]
            if with_mappings else []
        ),
        column_types={},
        destination_pk_columns=["tenant", "id"],
        content_column="content",
        embedding_model="hash/32",
        create_table=False,
    )
    assert not result.ok
    assert result.rows_written == 0
    assert "identity" in (result.error or "").lower()
    assert qd.state(QD, "_df_vector_collections") == before


def test_qdrant_invalid_later_batch_preserves_prior_committed_batch(monkeypatch, tmp_path):
    qd = VecQdrant()
    _seed_qdrant(monkeypatch, tmp_path, qd)
    options = dict(
        host="127.0.0.1",
        port=6333,
        database="",
        username="",
        password="",
        schema="",
        connection_string="",
        ssl=False,
        table_name=QD,
        headers=["tenant", "id", "content"],
        mappings=[{"source": k, "target": k} for k in ("tenant", "id", "content")],
        column_types={},
        destination_pk_columns=["tenant", "id"],
        content_column="content",
        embedding_model="hash/32",
        create_table=False,
        skip_chunking=True,
    )
    first = qdrant_writer.write_mapped_rows(
        data_rows=[["west", "1", "valid"]], **options
    )
    assert first.ok, first.error
    assert first.rows_written == 1
    before_invalid = qd.state(QD, "_df_vector_collections")
    second = qdrant_writer.write_mapped_rows(
        data_rows=[["west", "", "invalid"]], **options
    )
    assert not second.ok
    assert second.rows_written == 0
    assert "identity" in (second.error or "").lower()
    assert qd.state(QD, "_df_vector_collections") == before_invalid


def test_qdrant_quarantined_transformed_identity_keeps_old_chunks(monkeypatch, tmp_path):
    qd = VecQdrant()
    _seed_qdrant(monkeypatch, tmp_path, qd)
    options = dict(
        host="127.0.0.1", port=6333, database="", username="", password="",
        schema="", connection_string="", ssl=False, table_name=QD,
        headers=["id", "content", "qty"],
        mappings=[
            {"source": "id", "target": "id", "transform": "uppercase", "transform_override": True},
            {"source": "content", "target": "content"},
            {"source": "qty", "target": "qty", "target_type": "INTEGER"},
        ],
        column_types={}, destination_pk_columns=["id"], content_column="content",
        embedding_model="hash/32", create_table=False, skip_chunking=True,
        error_policy="quarantine", vector_skip_unchanged=False,
    )
    initial = qdrant_writer.write_mapped_rows(
        data_rows=[["abc", "original", "1"]], **options
    )
    assert initial.ok, initial.error
    existing = next(p for p in qd.points[QD].values() if p["payload"]["source_id"] == "ABC")
    old_chunk = copy.deepcopy(existing)
    old_chunk["id"] = str(uuid.uuid4())
    old_chunk["payload"]["chunk_index"] = 1
    qd.points[QD][old_chunk["id"]] = old_chunk

    result = qdrant_writer.write_mapped_rows(
        data_rows=[["abc", "updated", "1"], ["abc", "rejected", "broken"]],
        **options,
    )
    assert result.ok, result.error
    assert result.rejected_rows == 1
    assert result.meta["vector_stale_cleanup_skipped_docs"] >= 1
    assert result.meta["stale_chunks_deleted"] == 0
    assert any("cleanup was deferred" in warning for warning in result.warnings)
    assert old_chunk["id"] in qd.points[QD]
    corrected = qdrant_writer.write_mapped_rows(
        data_rows=[["abc", "updated", "1"]],
        **options,
    )
    assert corrected.ok, corrected.error
    assert corrected.meta["stale_chunks_deleted"] == 1
    assert old_chunk["id"] not in qd.points[QD]


def test_qdrant_overwrite_failing_mid_run_leaves_the_collection_byte_identical(monkeypatch, tmp_path):
    qd = VecQdrant()
    src = _seed_qdrant(monkeypatch, tmp_path, qd)
    fp = "_df_vector_collections"
    before = qd.state(QD, fp)
    _sqlite_source(src, range(1, 151))
    qd.fail_upsert = (QD, 1)  # the second upsert batch of 100 fails; the first landed
    res = _run_qdrant(monkeypatch, src, qd)
    assert not res.success
    assert "injected upsert failure" in str(res.error)
    assert "restored" in str(res.error).lower()
    assert qd.state(QD, fp) == before
    assert f"{QD}__df_bak" not in qd.collections


def test_qdrant_overwrite_success_is_exactly_the_new_data(monkeypatch, tmp_path):
    qd = VecQdrant()
    src = _seed_qdrant(monkeypatch, tmp_path, qd)
    _sqlite_source(src, [10, 11, 12])
    res = _run_qdrant(monkeypatch, src, qd)
    assert res.success, res.error
    assert sorted(p["payload"]["source_id"] for p in qd.points[QD].values()) == ["10", "11", "12"]
    assert all(p.get("vector") for p in qd.points[QD].values())
    assert f"{QD}__df_bak" not in qd.collections
    assert qd.aliases == {"d285_reader": QD}  # the operator's alias follows the new collection


def test_qdrant_crash_leftover_is_refused_with_both_kept_then_put_back_by_the_operator(monkeypatch, tmp_path):
    from connectors.vector_overwrite_set_aside import VECTOR_HANDLERS

    qd = VecQdrant()
    src = _seed_qdrant(monkeypatch, tmp_path, qd)
    fp = "_df_vector_collections"
    before = qd.state(QD, fp)
    _sqlite_source(src, range(1, 151))
    with monkeypatch.context() as m:
        _crash_before_settle(m)
        qd.fail_upsert = (QD, 1)
        crashed = _run_qdrant(monkeypatch, src, qd)
    assert not crashed.success
    assert f"{QD}__df_bak" in qd.collections and qd.state(QD, fp) != before
    qd.fail_upsert = None
    torn = qd.state(QD, f"{QD}__df_bak", fp)
    _sqlite_source(src, [30, 31])
    again = _run_qdrant(monkeypatch, src, qd)
    assert not again.success
    assert f"backup {QD}__df_bak from an earlier overwrite is still present next to {QD}" in str(again.error)
    assert qd.state(QD, f"{QD}__df_bak", fp) == torn  # refused before anything was changed
    VECTOR_HANDLERS["qdrant"].restore({"type": "qdrant", "host": "127.0.0.1", "port": 6333},
                                      QD, f"{QD}__df_bak", None)
    assert qd.state(QD, fp) == before and f"{QD}__df_bak" not in qd.collections
    ok = _run_qdrant(monkeypatch, src, qd)
    assert ok.success, ok.error
    assert sorted(p["payload"]["source_id"] for p in qd.points[QD].values()) == ["30", "31"]
    assert f"{QD}__df_bak" not in qd.collections
    assert not [a for a in qd.aliases if "_df_" in a]


def test_qdrant_collection_above_the_backup_limit_is_refused_before_anything_changes(monkeypatch, tmp_path):
    qd = VecQdrant()
    src = _seed_qdrant(monkeypatch, tmp_path, qd)
    before = qd.state(QD, "_df_vector_collections")
    monkeypatch.setenv("DATAFLOW_VECTOR_OVERWRITE_BACKUP_MAX_OBJECTS", "4")
    res = _run_qdrant(monkeypatch, src, qd)
    assert not res.success
    assert "holds 5 object(s), and an overwrite keeps a copy of at most 4" in str(res.error)
    assert "DATAFLOW_" not in str(res.error)
    assert qd.state(QD, "_df_vector_collections") == before
    assert f"{QD}__df_bak" not in qd.collections


def test_set_aside_registry_names_the_vector_engines():
    from connectors.overwrite_set_aside import SET_ASIDE_ENGINES, set_aside_engine

    assert {"weaviate", "qdrant"} <= SET_ASIDE_ENGINES
    assert set_aside_engine("weaviate") == "weaviate" and set_aside_engine("qdrant") == "qdrant"
    assert json.dumps(sorted(SET_ASIDE_ENGINES))  # stays a plain set of names
