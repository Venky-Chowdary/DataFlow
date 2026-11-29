"""R6 (from D396): a keyed incremental_append keeps every version of a key.

What was wrong:

* A keyed schedule defaulted ``duplicate_policy`` to upsert whatever its sync
  mode (``schedule_runner.build_schedule_request``), so a keyed
  incremental_append schedule merged changed keys in place instead of
  appending a new version: a silent append -> merge mode change (R6).
* To let that upsert find a unique key, MYSQL-DEF-1 (87c5ea7a0, for test_d334's
  scheduled incremental_append run 2) made an incremental_append CREATE
  enforce the declared key, and the PG -> PG COPY create carried the source
  key on incremental_append. So the same route run once (no policy) refused
  run 2: "Destination already stores these keys ... enforces uniqueness".

Fix: the schedule default follows the mode (an append gets no upsert default,
``duplicate_policy.schedule_default_duplicate_policy``), and every append's
create-new leaves the key unenforced (the row path's
``create_allows_repeated_keys`` and the fast path's ``create_withholds_keys``
share one rule). The watermark overlap is dropped against the destination by
the boundary-peer drop, not merged on a key. An explicit upsert policy still
creates and uses the key; a MySQL server that requires a PRIMARY KEY still
gets one. test_d334's scheduled incremental_append (PG -> MySQL) still lands
run 2.
"""

from __future__ import annotations

import pytest

from tests import w2dat_live as live

pytestmark = pytest.mark.timeout(600)


def test_schedule_default_policy_follows_the_mode():
    from services.duplicate_policy import schedule_default_duplicate_policy as default

    assert default("incremental_append", "id") == ""
    assert default("full_refresh_append", "id") == ""
    assert default("incremental_deduped", "id") == "upsert"
    assert default("incremental_upsert", "id") == "upsert"
    assert default("full_refresh_overwrite", "id") == "upsert"
    assert default("incremental_deduped", "") == ""


def test_keyed_incremental_append_schedule_request_appends(tmp_path):
    import services.schedule_runner as runner
    import services.schedule_store as store

    def request(mode: str, policy: str = ""):
        sched = store.PipelineSchedule.from_dict({
            "id": "r6-" + mode, "name": "r6 " + mode, "source_connector_id": "s",
            "source_table": "t", "dest_connector_id": "d", "dest_table": "t",
            "interval": "hourly", "sync_mode": mode, "primary_key": "id",
            "duplicate_policy": policy,
            "stream_contracts": [{"name": "t", "selected": True, "primary_key": ["id"],
                                  "sync_mode": mode, "cursor_field": "u"}],
            "mappings": [
                {"source": c, "target": c, "confidence": 0.95, "create_new": True,
                 "source_type": "INTEGER", "target_type": "INTEGER", "transform": "none"}
                for c in ("id", "u")
            ],
        })
        db = {"type": "sqlite", "database": str(tmp_path / "x.sqlite")}
        return runner.build_schedule_request(sched, db, db)

    assert not (request("incremental_append").destination.extra or {}).get("duplicate_policy")
    assert (request("incremental_deduped").destination.extra or {}).get("duplicate_policy") == "upsert"
    # An operator who asks for a merge still gets one, and says so.
    explicit = request("incremental_append", "upsert")
    assert (explicit.destination.extra or {}).get("duplicate_policy") == "upsert"


def test_every_append_create_leaves_the_key_unenforced(monkeypatch):
    from types import SimpleNamespace

    from services import duplicate_policy as dp
    from services.copy_fast_path import create_withholds_keys

    for mode in ("incremental_append", "full_refresh_append"):
        decided = dp.resolve_duplicate_policy(sync_mode=mode, business_key=True, write_mode="insert")
        assert dp.create_allows_repeated_keys(decided, "postgresql", {}), mode
        assert create_withholds_keys(mode), mode
    upsert = SimpleNamespace(format="postgresql", extra={"duplicate_policy": "upsert"})
    monkeypatch.setattr(
        "src.transfer.adapters.resolve_connector_config", lambda ep: {"type": "postgresql"}
    )
    assert not create_withholds_keys("incremental_append", upsert)
    assert not create_withholds_keys("incremental_deduped")
    assert not create_withholds_keys("full_refresh_overwrite")


def _pk(table: str) -> list[tuple]:
    return live.pg(
        "SELECT a.attname FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid "
        "AND a.attnum = ANY(i.indkey) WHERE i.indrelid = %s::regclass AND i.indisunique",
        (f'public."{table}"',),
    )


@pytest.mark.parametrize("dest", ["postgresql", "mysql"])
def test_keyed_incremental_append_appends_a_version_per_changed_key(dest):
    live.need_pg()
    if dest == "mysql":
        live.need_mysql()
    u = live.uid()
    src, dst = f"t1c_r6s_{u}", f"t1c_r6d_{u}"
    ep = live.ep_pg(dst) if dest == "postgresql" else live.ep_my(dst)
    contract = {"cursor_field": "updated_at", "cursor_semantics": "modification_timestamp"}

    def run() -> None:
        res = live.run(live.ep_pg(src), ep, "incremental_append", key="id",
                       contract_extra=contract)
        assert res.success, res.error

    def landed() -> list[tuple]:
        sql = f'SELECT id, v FROM public."{dst}"' if dest == "postgresql" else (
            f"SELECT id, v FROM `{dst}`")
        reader = live.pg if dest == "postgresql" else live.my
        return sorted((int(i), str(v)) for i, v in reader(sql))

    try:
        live.pg(
            f'CREATE TABLE public."{src}" (id int PRIMARY KEY, v text, '
            "updated_at timestamp NOT NULL)"
        )
        live.pg(
            f"INSERT INTO public.\"{src}\" SELECT g, 'v1-' || g, "
            "timestamp '2026-01-01' + g * interval '1 minute' FROM generate_series(1, 5) g"
        )
        run()
        if dest == "postgresql":
            assert _pk(dst) == [], "an append CREATE must not enforce the key"
        live.pg(f"UPDATE public.\"{src}\" SET v = 'v2-' || id, "
                "updated_at = timestamp '2026-02-01' + id * interval '1 minute' WHERE id IN (3, 5)")
        live.pg(f"INSERT INTO public.\"{src}\" VALUES (6, 'v1-6', timestamp '2026-02-02')")
        run()  # QA: "Destination already stores these keys" here
        live.pg(f"UPDATE public.\"{src}\" SET v = 'v3-3', updated_at = timestamp '2026-03-01' "
                "WHERE id = 3")
        run()
        run()  # quiet: the boundary row is not appended twice
        expected = sorted(
            [(i, f"v1-{i}") for i in range(1, 7)]
            + [(3, "v2-3"), (5, "v2-5"), (3, "v3-3")]
        )
        assert landed() == expected
    finally:
        live.drop_pg(src)
        if dest == "postgresql":
            live.drop_pg(dst)
        else:
            live.drop_my(dst)
