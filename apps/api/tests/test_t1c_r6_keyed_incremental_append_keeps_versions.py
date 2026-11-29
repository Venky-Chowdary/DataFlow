"""R6 (from D396): a keyed incremental_append schedule never silently merges.

What was wrong: a keyed schedule defaulted ``duplicate_policy`` to upsert
whatever its sync mode (``schedule_runner.build_schedule_request``), so a keyed
incremental_append schedule ran as a merge — a silent append -> merge mode
change (R6) — and the same route behaved differently run once and scheduled:
run once, a changed key is refused before any write ("Destination already
stores these keys", because an incremental_append CREATE keeps the declared
key: d334 / MYSQL-DEF-1, D395); scheduled, it ran as an upsert (on SQLite it
failed mid-write with "A row repeats a key value").

Fix: the schedule default follows the mode
(``duplicate_policy.schedule_default_duplicate_policy``): incremental_append
gets no upsert default, so a schedule behaves exactly as the same run once. An
operator who wants one row per key says so (incremental_upsert, or
``duplicate_policy`` upsert). test_d334's scheduled incremental_append still
lands its new key on run 2.

Review of ed8af78ed (lead decision for the owner): no silent mode change for
NEW schedules, and EXISTING keyed incremental_append schedules that relied on
the implicit upsert must not break. They are stamped once, when the store first
reads them, with an explicit ``duplicate_policy = "upsert"``, recorded in the
schedule's ``policy_history`` and the audit log
(``services.schedule_policy_upgrade``). Only a schedule created after the change
(``duplicate_policy_origin = "mode_default"``) gets the R6 default, and its
refusal names the key and the remedy (incremental_upsert, or duplicate_policy
upsert).
"""

from __future__ import annotations

import os
import sqlite3
import uuid
from pathlib import Path

import pytest

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")

import services.schedule_runner as runner  # noqa: E402
import services.schedule_store as store  # noqa: E402
import src.transfer.engine as engine_mod  # noqa: E402
from src.transfer.engine import UniversalTransferEngine  # noqa: E402


def test_schedule_default_policy_follows_the_mode():
    from services.duplicate_policy import schedule_default_duplicate_policy as default

    assert default("incremental_append", "id") == ""
    assert default("incremental_deduped", "id") == "upsert"
    assert default("incremental_upsert", "id") == "upsert"
    assert default("full_refresh_overwrite", "id") == "upsert"
    assert default("full_refresh_append", "id") == "upsert"  # unchanged
    assert default("incremental_deduped", "") == ""
    # An existing (pre-R6) keyed incremental_append schedule keeps its upsert.
    assert default("incremental_append", "id", created_before_r6=True) == "upsert"


def _sched_dict(mode: str, policy: str = "", origin: str = "mode_default") -> dict:
    return {
        "id": "r6-" + mode, "name": "r6 " + mode, "source_connector_id": "s",
        "source_table": "t", "dest_connector_id": "d", "dest_table": "t",
        "interval": "hourly", "sync_mode": mode, "primary_key": "id",
        "duplicate_policy": policy, "duplicate_policy_origin": origin,
        "stream_contracts": [{"name": "t", "selected": True, "primary_key": ["id"],
                              "sync_mode": mode, "cursor_field": "u",
                              "cursor_semantics": "modification_timestamp"}],
        "mappings": [
            {"source": c, "target": c, "confidence": 0.95, "create_new": True,
             "source_type": t, "target_type": t, "transform": "none"}
            for c, t in (("id", "INTEGER"), ("v", "TEXT"), ("u", "INTEGER"))
        ],
    }


def _sched(mode: str, policy: str = "", origin: str = "mode_default") -> store.PipelineSchedule:
    """A schedule created after R6 unless ``origin`` is "" (created before it)."""
    return store.PipelineSchedule.from_dict(_sched_dict(mode, policy, origin))


def test_keyed_incremental_append_schedule_request_carries_no_merge(tmp_path):
    db = {"type": "sqlite", "database": str(tmp_path / "x.sqlite")}

    def policy(mode: str, explicit: str = "") -> str:
        req = runner.build_schedule_request(_sched(mode, explicit), db, db)
        return str((req.destination.extra or {}).get("duplicate_policy") or "")

    assert policy("incremental_append") == ""
    assert policy("incremental_deduped") == "upsert"
    assert policy("incremental_append", "upsert") == "upsert"  # asked for, and visible

    # A pre-R6 copy read before its stamp was saved still runs as it always did.
    legacy = runner.build_schedule_request(_sched("incremental_append", origin=""), db, db)
    assert (legacy.destination.extra or {}).get("duplicate_policy") == "upsert"


@pytest.fixture()
def isolated(tmp_path: Path, monkeypatch):
    from tests.test_property2_golden_path_never_blocked import _FakeMongo

    import services.sync_cursor as sc

    fake = _FakeMongo()
    monkeypatch.setattr(engine_mod, "get_mongodb_service", lambda: fake)
    monkeypatch.setattr(sc, "STORE_PATH", tmp_path / "sync_cursors.json")
    monkeypatch.setattr(sc, "_mongo_cursors", lambda: None)
    monkeypatch.setattr(store, "STORE_PATH", tmp_path / "schedules.json")
    monkeypatch.setattr(store, "_mongo_backend", lambda: None)
    return fake


def _exec(path: Path, sql: str, rows=None) -> None:
    conn = sqlite3.connect(str(path))
    try:
        with conn:
            conn.executemany(sql, rows) if rows is not None else conn.execute(sql)
    finally:
        conn.close()


def _rows(path: Path) -> list[tuple]:
    conn = sqlite3.connect(str(path))
    try:
        return list(conn.execute("SELECT id, v FROM t ORDER BY id, v").fetchall())
    finally:
        conn.close()


def _scheduled_route(tmp_path, isolated, *, precreate_pk: bool):
    src, dst = tmp_path / "src.sqlite", tmp_path / "dst.sqlite"
    _exec(src, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT, u INTEGER NOT NULL)")
    _exec(src, "INSERT INTO t VALUES (?, ?, ?)", [(i, f"v{i}", i) for i in range(1, 6)])
    if precreate_pk:
        _exec(dst, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT, u INTEGER NOT NULL)")
    sched = _sched("incremental_append")
    src_conn, dst_conn = {"type": "sqlite", "database": str(src)}, {"type": "sqlite", "database": str(dst)}

    def beat():
        request = runner.build_schedule_request(sched, src_conn, dst_conn)
        job_id = "r6" + uuid.uuid4().hex[:16]
        isolated.update_job_status(job_id, "pending", transfer_request={})
        return UniversalTransferEngine().execute_tracked(request, job_id)

    return src, dst, beat


def test_scheduled_keyed_incremental_append_keeps_every_version_and_never_merges(
    tmp_path, isolated
):
    """Owner decision R6: the schedule's own CREATE indexes id without enforcing it,
    so a changed key lands as its second version; nothing is merged in place."""
    from tests.helpers.append_key_state import assert_key_indexed_not_enforced
    from src.transfer.models import EndpointConfig

    src, dst, beat = _scheduled_route(tmp_path, isolated, precreate_pk=False)
    first = beat()
    assert first.success, first.error
    assert_key_indexed_not_enforced(
        EndpointConfig(kind="database", format="sqlite", database=str(dst), table="t"), ["id"])
    _exec(src, "UPDATE t SET v = 'changed', u = 10 WHERE id = 2")
    second = beat()
    assert second.success, second.error
    assert _rows(dst) == [(1, "v1"), (2, "changed"), (2, "v2"), (3, "v3"), (4, "v4"), (5, "v5")]


def test_scheduled_keyed_incremental_append_into_a_keyed_table_is_refused_with_the_remedy(
    tmp_path, isolated
):
    """A destination created earlier with a PRIMARY KEY keeps it: the changed key is
    refused by the pre-write collision gate, naming the key and the remedy."""
    src, dst, beat = _scheduled_route(tmp_path, isolated, precreate_pk=True)
    first = beat()
    assert first.success, first.error
    landed = _rows(dst)
    _exec(src, "UPDATE t SET v = 'changed', u = 10 WHERE id = 2")
    second = beat()
    # Was: run as an upsert, failing mid-write with "A row repeats a key value"
    # instead of the plan's refusal. Now the same pre-write collision gate a
    # one-off run gets names the stored key, and nothing is written.
    assert not second.success
    text = str(second.error)
    assert "Destination already stores these keys" in text and " on id" in text, text
    # Review: the refusal gives the remedy, not only the cause.
    assert "keeps every version and refuses a repeated key on id" in text, text
    assert "incremental_upsert" in text and "duplicate_policy to upsert" in text, text
    assert _rows(dst) == landed


# --- Existing schedules are grandfathered with an explicit upsert ------------------


def _write_store(path: Path, *docs: dict) -> None:
    import json

    path.write_text(json.dumps({"schedules": list(docs)}), encoding="utf-8")


def test_an_existing_keyed_incremental_append_schedule_is_stamped_upsert_once(
    tmp_path, isolated, monkeypatch
):
    import json

    import services.audit_log as audit_log

    events: list[dict] = []
    monkeypatch.setattr(audit_log, "append_audit_event", lambda **kw: events.append(kw))
    legacy = _sched_dict("incremental_append", origin="")
    legacy.pop("duplicate_policy_origin")  # stored by a release before R6
    other = {**_sched_dict("incremental_deduped", origin=""), "id": "r6-other", "name": "o"}
    other.pop("duplicate_policy_origin")
    _write_store(store.STORE_PATH, legacy, other)

    sched = store.get_schedule(legacy["id"])
    assert sched.duplicate_policy == "upsert"  # explicit, not an implicit default
    assert sched.duplicate_policy_origin == "grandfathered_upsert"
    assert [h["to"] for h in sched.policy_history] == ["upsert"]
    assert "behaviour is unchanged" in sched.policy_history[0]["reason"]
    stored = json.loads(store.STORE_PATH.read_text())["schedules"]
    assert {d["id"]: d["duplicate_policy"] for d in stored} == {legacy["id"]: "upsert", "r6-other": ""}
    assert [e["action"] for e in events] == ["schedule.duplicate_policy.grandfathered"]

    store.list_schedules()  # once: no second stamp, no second audit event
    assert len(store.get_schedule(legacy["id"]).policy_history) == 1
    assert len(events) == 1
    db = {"type": "sqlite", "database": str(tmp_path / "x.sqlite")}
    req = runner.build_schedule_request(store.get_schedule(legacy["id"]), db, db)
    assert (req.destination.extra or {}).get("duplicate_policy") == "upsert"


def test_a_new_keyed_incremental_append_schedule_gets_the_r6_default(tmp_path, isolated):
    created = store.create_schedule({
        k: v for k, v in _sched_dict("incremental_append").items()
        if k not in ("id", "duplicate_policy_origin")
    })
    assert created.duplicate_policy == "" and created.duplicate_policy_origin == "mode_default"
    again = store.get_schedule(created.id)  # never stamped
    assert again.duplicate_policy == "" and not again.policy_history
    db = {"type": "sqlite", "database": str(tmp_path / "x.sqlite")}
    req = runner.build_schedule_request(again, db, db)
    assert not (req.destination.extra or {}).get("duplicate_policy")


def test_a_grandfathered_schedule_keeps_merging_on_postgres(tmp_path, isolated):
    """Behaviour unchanged: the stamped schedule still runs as an upsert (PG -> PG)."""
    from tests import r11_pg_writer_route as r
    from tests import w2dat_live as live

    live.need_pg()
    u = live.uid()
    src, dst = f"r6gs_{u}", f"r6gd_{u}"
    legacy = {**_sched_dict("incremental_append", origin=""), "source_table": src,
              "dest_table": dst}
    legacy.pop("duplicate_policy_origin")
    legacy["stream_contracts"] = [{**legacy["stream_contracts"][0], "name": src}]
    _write_store(store.STORE_PATH, legacy)
    live.pg(f'CREATE TABLE public."{src}" (id int PRIMARY KEY, v text, u int NOT NULL)')
    live.pg(f"INSERT INTO public.\"{src}\" SELECT g, 'v' || g, g FROM generate_series(1, 5) g")
    cfg = {**r.pg_cfg(), "schema": "public"}

    def beat():
        request = runner.build_schedule_request(store.get_schedule(legacy["id"]), cfg, cfg)
        job_id = "r6g" + uuid.uuid4().hex[:16]
        isolated.update_job_status(job_id, "pending", transfer_request={})
        return UniversalTransferEngine().execute_tracked(request, job_id)

    try:
        assert beat().success
        live.pg(f"UPDATE public.\"{src}\" SET v = 'changed', u = 10 WHERE id = 2")
        second = beat()
        assert second.success, second.error
        assert store.get_schedule(legacy["id"]).duplicate_policy == "upsert"
        rows = live.pg(f'SELECT id, v FROM public."{dst}" ORDER BY id')
        assert rows == [(1, "v1"), (2, "changed"), (3, "v3"), (4, "v4"), (5, "v5")], rows
        # Re-review: no performance cliff — the merge runs as COPY's staged MERGE.
        summary = second.destination_summary or {}
        assert summary.get("copy_fast_path") == "used", summary.get("copy_fast_path_decline")
        assert "incremental_deduped" in str(summary.get("load_method")), summary.get("load_method")
    finally:
        live.drop_pg(src, dst)


# --- Re-review: grandfathering reaches only what ran as an upsert at first read ----


def test_a_legacy_schedule_edited_to_keyed_incremental_append_is_not_grandfathered(
    tmp_path, isolated, monkeypatch
):
    import services.audit_log as audit_log

    events: list[dict] = []
    monkeypatch.setattr(audit_log, "append_audit_event", lambda **kw: events.append(kw))
    legacy = {**_sched_dict("full_refresh_overwrite", origin=""), "id": "r6-ow", "name": "ow"}
    legacy.pop("duplicate_policy_origin")
    _write_store(store.STORE_PATH, legacy)
    first = store.get_schedule("r6-ow")  # first read: an origin, but no upsert stamp
    assert first.duplicate_policy_origin == "mode_default" and first.duplicate_policy == ""
    assert not first.policy_history and not events
    store.update_schedule("r6-ow", {"sync_mode": "incremental_append"})
    edited = store.get_schedule("r6-ow")
    # Was: an empty origin stayed "pre-R6" forever, so this edit was stamped upsert
    # with a false "behaviour unchanged" reason.
    assert edited.duplicate_policy == "" and edited.duplicate_policy_origin == "mode_default"
    assert not events
    db = {"type": "sqlite", "database": str(tmp_path / "x.sqlite")}
    req = runner.build_schedule_request(edited, db, db)
    assert not (req.destination.extra or {}).get("duplicate_policy")


def test_an_edit_of_mode_or_key_ends_a_grandfathered_upsert(tmp_path, isolated, monkeypatch):
    import services.audit_log as audit_log

    monkeypatch.setattr(audit_log, "append_audit_event", lambda **kw: None)
    legacy = _sched_dict("incremental_append", origin="")
    legacy.pop("duplicate_policy_origin")
    other = {**legacy, "id": "r6-explicit", "name": "explicit"}
    _write_store(store.STORE_PATH, legacy, other)
    assert store.get_schedule(legacy["id"]).duplicate_policy == "upsert"  # grandfathered

    store.update_schedule(legacy["id"], {"primary_key": "id,v"})
    reset = store.get_schedule(legacy["id"])
    assert reset.duplicate_policy == "" and reset.duplicate_policy_origin == "mode_default"
    assert reset.policy_history[-1]["to"] == "" and "key changed" in reset.policy_history[-1]["reason"]

    store.update_schedule("r6-explicit", {"sync_mode": "incremental_append",
                                          "duplicate_policy": "upsert", "primary_key": "id,v"})
    kept = store.get_schedule("r6-explicit")  # the user's own policy is never reset
    assert kept.duplicate_policy == "upsert" and kept.duplicate_policy_origin == "explicit"


class _Coll:
    def __init__(self, docs, landed: bool):
        self.docs, self.landed, self.queries = docs, landed, []

    def find(self, _q):
        return [dict(d) for d in self.docs]

    def find_one(self, q):
        return next((dict(d) for d in self.docs if d["_id"] == q.get("_id")), None)

    def update_one(self, query, update):
        from types import SimpleNamespace

        self.queries.append(query)
        if self.landed:
            for d in self.docs:
                if d["_id"] == query["_id"]:
                    d.update(update["$set"])
        return SimpleNamespace(modified_count=1 if self.landed else 0)


@pytest.mark.parametrize("landed", [True, False], ids=["written", "concurrent_edit_won"])
def test_the_mongo_stamp_is_conditional_and_audited_only_when_written(monkeypatch, landed):
    import services.audit_log as audit_log

    events: list[dict] = []
    monkeypatch.setattr(audit_log, "append_audit_event", lambda **kw: events.append(kw))
    doc = _sched_dict("incremental_append", origin="")
    doc.pop("duplicate_policy_origin")
    coll = _Coll([{**doc, "_id": doc["id"], "version": 1}], landed)

    class _Svc:
        def get_database(self):
            return {"pipeline_schedules": coll, "schedule_store": coll}

    monkeypatch.setattr(store, "_mongo_backend", lambda: _Svc())
    store.list_schedules()
    query = coll.queries[0]
    unset = {"$in": ["", None]}
    assert query["duplicate_policy_origin"] == unset and query["duplicate_policy"] == unset
    assert query["sync_mode"] == "incremental_append" and query["primary_key"] == "id"
    assert len(events) == (1 if landed else 0)


def test_the_copy_merge_needs_the_source_key_to_be_the_declared_key(tmp_path, monkeypatch):
    """Re-review of 8881e09c9: the COPY MERGE keys on the source table's own PK.
    A source keyed on row_id with declared key id must take the row path, which
    merges on id: one row per id (was: the first COPY run landed two rows for id 2)."""
    from tests import w2dat_live as live
    from tests.r4_route_harness import isolate

    isolate(tmp_path, monkeypatch)
    live.need_pg()
    u = live.uid()
    src, dst = f"r6mg_s_{u}", f"r6mg_d_{u}"
    contract = {"cursor_field": "updated_at", "cursor_semantics": "modification_timestamp"}

    def dest():
        ep = live.ep_pg(dst)
        ep.extra = {**(ep.extra or {}), "duplicate_policy": "upsert"}
        return ep

    try:
        live.pg(f'CREATE TABLE public."{src}" (row_id int PRIMARY KEY, id int, v text, '
                "updated_at timestamp NOT NULL)")
        live.pg(f"INSERT INTO public.\"{src}\" SELECT g, g, 'v' || g, "
                "timestamp '2026-01-01' + g * interval '1 minute' FROM generate_series(1, 5) g")
        first = live.run(live.ep_pg(src), dest(), "incremental_append", key="id",
                         contract_extra=contract)
        assert first.success, first.error
        summary = first.destination_summary or {}
        assert summary.get("copy_fast_path") != "used", summary.get("load_method")
        # id 2 gets a new surrogate row: a MERGE on row_id would keep both rows.
        live.pg(f'DELETE FROM public."{src}" WHERE row_id = 2')
        live.pg(f"INSERT INTO public.\"{src}\" VALUES (6, 2, 'second-row-for-id2', "
                "timestamp '2026-03-01')")
        second = live.run(live.ep_pg(src), dest(), "incremental_append", key="id",
                          contract_extra=contract)
        assert second.success, second.error
        rows = live.pg(f'SELECT id, v FROM public."{dst}" ORDER BY id')
        assert [r[0] for r in rows] == [1, 2, 3, 4, 5], rows
        assert dict(rows)[2] == "second-row-for-id2", rows
    finally:
        live.drop_pg(src, dst)
