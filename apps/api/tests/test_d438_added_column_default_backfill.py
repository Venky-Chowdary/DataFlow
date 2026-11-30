"""D438: an added source column that already holds values is back-filled or named.

QA r75 (MySQL -> PostgreSQL scheduled incremental_upsert, propagate_columns):
before run 3 the source ran ``ALTER TABLE … ADD COLUMN tier INT DEFAULT 1``,
which fills ``tier = 1`` on every existing row without moving ``updated_at``.
Run 3 added the column and wrote its 3-row cursor window, then failed with
"Checksum mismatch … Destination has 29 extra row(s) … not proof". 27 keys
differed on ``tier`` (source 1, destination NULL) and nothing said so. On
PG -> PG the same run was green: the destination was silently stale.

Root cause: an incremental run only reads its cursor window, so rows earlier
runs copied never carry the values an ADD COLUMN … DEFAULT gave them, and no
check compared the new column outside the window.

Fix (``services.added_column_stale_rows``): before any write, the source rows
outside the run's window that hold a value in a column the run would add are
counted. A keyed incremental upsert is refused before writing, naming the
column and the stale row count, with the back-fill action: one full pass. A
schedule's next run after a failed run is that full pass (D210), so the
schedule back-fills on its own and then keeps verifying by key (AC-1, AC-3).
A nullable ADD COLUMN with no default behaves as before (AC-4). An
incremental append is not refused (it keeps versions as written, R6) but the
job records the column and the count.
"""

from __future__ import annotations

import uuid

import pytest

from tests import r4_route_harness as h
from tests import r11_pg_writer_route as r
from tests import w2dat_live as live
from tests.test_d347_propagate_columns_mirror_scd2 import client  # noqa: F401 - fixture
from tests.test_r10_fidelity_run2_e2e import _schedule
from tests.test_r6_d207_oracle_watermark_typed_bind_e2e import _beat

pytestmark = pytest.mark.timeout(900)

_PROPAGATE = {"schema_policy": "propagate_columns", "schema_policy_declared": True}


def _pg_tiers(dst: str) -> list[tuple]:
    return [(int(i), t) for i, t in live.pg(f'SELECT id, tier FROM public."{dst}" ORDER BY id')]


def _pg_has(dst: str, col: str) -> bool:
    return bool(live.pg(
        "SELECT 1 FROM information_schema.columns WHERE table_schema = 'public' "
        "AND table_name = %s AND column_name = %s", (dst, col),
    ))


@pytest.fixture()
def isolated(tmp_path, monkeypatch):
    live.need_pg()
    h.isolate(tmp_path, monkeypatch)


def _seed_pg(src: str) -> None:
    live.pg(f'CREATE TABLE public."{src}" (id int PRIMARY KEY, v text, updated_at timestamp NOT NULL)')
    live.pg(
        f"INSERT INTO public.\"{src}\" SELECT g, 'v' || g, "
        "timestamp '2026-01-01' + g * interval '1 minute' FROM generate_series(1, 10) g"
    )


def test_keyed_incremental_upsert_is_refused_then_back_filled_by_a_full_pass(isolated):
    u = live.uid()
    src, dst = f"d438s_{u}", f"d438d_{u}"
    contract = {"cursor_field": "updated_at", "cursor_semantics": "modification_timestamp"}

    def run(mode: str = "incremental_upsert"):
        extra = contract if mode == "incremental_upsert" else {}
        return live.run(live.ep_pg(src), live.ep_pg(dst), mode, key="id",
                        contract_extra=extra, extra_req=_PROPAGATE)

    try:
        _seed_pg(src)
        assert run().success
        # AC-4: a nullable ADD COLUMN with no default: added, NULL on both sides, green.
        live.pg(f'ALTER TABLE public."{src}" ADD COLUMN note text')
        live.pg(f"UPDATE public.\"{src}\" SET note = 'n', updated_at = timestamp '2026-02-01' "
                "WHERE id = 2")
        second = run()
        assert second.success, second.error
        assert live.pg(f'SELECT count(*) FROM public."{dst}" WHERE note IS NOT NULL')[0][0] == 1

        live.pg(f'ALTER TABLE public."{src}" ADD COLUMN tier int DEFAULT 1')
        live.pg(f"UPDATE public.\"{src}\" SET v = 'y', updated_at = timestamp '2026-03-01' "
                "WHERE id = 3")
        live.pg(f"INSERT INTO public.\"{src}\" (id, v, updated_at) VALUES "
                "(11, 'v11', timestamp '2026-03-02')")
        third = run()
        # Was: green, with tier NULL on 8 copied rows. Now refused before any write,
        # naming the column, the stale rows and the back-fill.
        assert not third.success
        text = str(third.error)
        assert "tier" in text and "8 row(s)" in text, text
        assert "full pass" in text and "retry_job" in text, text
        assert not _pg_has(dst, "tier")

        backfill = run("upsert")  # the back-fill action: one full pass
        assert backfill.success, backfill.error
        assert _pg_tiers(dst) == [(i, 1) for i in range(1, 12)]
        # AC-3: the incremental schedule runs on and verifies.
        live.pg(f"UPDATE public.\"{src}\" SET tier = 2, updated_at = timestamp '2026-04-01' "
                "WHERE id = 4")
        after = run()
        assert after.success, after.error
        assert _pg_tiers(dst) == [(i, 2 if i == 4 else 1) for i in range(1, 12)]
    finally:
        live.drop_pg(src, dst)


def test_incremental_append_is_not_refused_and_the_job_names_the_column(isolated):
    from services.mongodb_service import get_mongodb_service

    u = live.uid()
    src, dst = f"d438as_{u}", f"d438ad_{u}"
    contract = {"cursor_field": "updated_at", "cursor_semantics": "insert_only"}

    def run():
        return live.run(live.ep_pg(src), live.ep_pg(dst), "incremental_append",
                        contract_extra=contract, extra_req=_PROPAGATE)

    try:
        _seed_pg(src)
        assert run().success
        live.pg(f'ALTER TABLE public."{src}" ADD COLUMN tier int DEFAULT 1')
        live.pg(f"INSERT INTO public.\"{src}\" (id, v, updated_at) VALUES "
                "(11, 'v11', timestamp '2026-03-02')")
        res = run()
        assert res.success, res.error
        job = get_mongodb_service().get_job(res.job_id) or {}
        found = job.get("added_column_stale_rows") or {}
        assert found.get("columns") == {"tier": 10} and found.get("rows") == 10, found
        assert _pg_tiers(dst) == [(i, None) for i in range(1, 11)] + [(11, 1)]
    finally:
        live.drop_pg(src, dst)


def test_mysql_to_pg_schedule_back_fills_on_its_next_run(client):  # noqa: F811
    """QA's pair and route: MCP create_schedule -> confirm -> scheduler beats."""
    live.need_mysql()
    token = uuid.uuid4().hex[:8]
    src, dst = f"d438ms_{token}", f"d438md_{token}"
    r.mysql_execute(
        "mysql",
        f"CREATE TABLE `{src}` (id INT PRIMARY KEY, v VARCHAR(20), updated_at DATETIME NOT NULL)",
        *[f"INSERT INTO `{src}` VALUES ({i}, 'v{i}', '2026-01-01 00:{i:02d}:00')"
          for i in range(1, 31)],
    )
    src_id = r.connector("source", r.mysql_family("mysql"))
    dst_id = r.connector("destination", r.pg_cfg())
    try:
        sched = _schedule(
            client, name=f"d438-{token}", source_connector_id=src_id, source_table=src,
            dest_connector_id=dst_id, dest_table=dst, sync_mode="incremental_upsert",
            primary_key="id", cursor_column="updated_at",
            cursor_semantics="modification_timestamp", schema_policy="propagate_columns",
        )
        first = _beat(sched)
        assert first.get("status") == "completed", first.get("error")
        r.mysql_execute(
            "mysql",
            f"ALTER TABLE `{src}` ADD COLUMN tier INT DEFAULT 1",
            f"UPDATE `{src}` SET v = 'x', updated_at = '2026-02-01 00:00:00' WHERE id = 3",
            f"INSERT INTO `{src}` (id, v, updated_at) VALUES (31, 'v31', '2026-02-02 00:00:00')",
            f"DELETE FROM `{src}` WHERE id = 30",
        )
        refused = _beat(sched)
        assert refused.get("status") == "failed", refused.get("status")
        assert "tier" in str(refused.get("error")), refused.get("error")
        repaired = _beat(sched)  # the run after a failed run is a full pass (D210)
        assert repaired.get("status") == "completed", repaired.get("error")
        tiers = dict(_pg_tiers(dst))
        assert all(tiers[i] == 1 for i in range(1, 30)) and tiers[31] == 1, tiers
        quiet = _beat(sched)
        assert quiet.get("status") == "completed", quiet.get("error")
    finally:
        r.mysql_execute("mysql", f"DROP TABLE IF EXISTS `{src}`")
        live.drop_pg(dst)


# --- Review of ed8af78ed: never a silent green, and the plan predicts Execute ----


def _keyed(src: str, dst: str):
    contract = {"cursor_field": "updated_at", "cursor_semantics": "modification_timestamp"}
    return live.run(live.ep_pg(src), live.ep_pg(dst), "incremental_upsert", key="id",
                    contract_extra=contract, extra_req=_PROPAGATE)


def test_stale_rows_beyond_the_scan_cap_are_still_counted(isolated, monkeypatch):
    """The copied rows sit behind more in-window rows than the old scan read
    (cap hit with 0 stale rows counted: the run went green with tier NULL)."""
    import services.added_column_stale_rows as mod

    monkeypatch.setattr(mod, "COUNT_CAP", 5000, raising=False)  # the old scan cap (now none)
    u = live.uid()
    src, dst = f"d438cs_{u}", f"d438cd_{u}"
    try:
        _seed_pg(src)
        assert _keyed(src, dst).success
        live.pg(f"INSERT INTO public.\"{src}\" SELECT g, 'n' || g, "
                "timestamp '2026-03-01' + g * interval '1 second' FROM generate_series(100, 6099) g")
        live.pg(f'UPDATE public."{src}" SET v = v WHERE id <= 10')  # copied rows move behind
        live.pg(f'ALTER TABLE public."{src}" ADD COLUMN tier int DEFAULT 1')
        run = _keyed(src, dst)
        assert not run.success
        assert "tier" in str(run.error) and "9 row(s)" in str(run.error), run.error
        assert not _pg_has(dst, "tier")
    finally:
        live.drop_pg(src, dst)


def _break_the_count(monkeypatch):
    """A driver error on the stale-row count only (the run's own reads still work)."""
    import sys

    import connectors.generic_sql as gsql

    real = gsql._engine

    def engine(cfg, *a, **k):
        if sys._getframe(1).f_globals.get("__name__") == "services.added_column_stale_rows":
            raise RuntimeError("driver error while counting")
        return real(cfg, *a, **k)

    monkeypatch.setattr(gsql, "_engine", engine)


def test_a_failed_count_refuses_a_keyed_incremental_upsert(isolated, monkeypatch):
    u = live.uid()
    src, dst = f"d438fs_{u}", f"d438fd_{u}"
    try:
        _seed_pg(src)
        assert _keyed(src, dst).success
        live.pg(f'ALTER TABLE public."{src}" ADD COLUMN tier int DEFAULT 1')
        live.pg(f"INSERT INTO public.\"{src}\" (id, v, updated_at) VALUES "
                "(11, 'v11', timestamp '2026-03-02')")
        _break_the_count(monkeypatch)
        run = _keyed(src, dst)  # was: green, a log line, tier NULL on 10 copied rows
        assert not run.success
        text = str(run.error)
        assert "tier" in text and "could not be measured" in text, text
        assert "full pass" in text, text
        assert not _pg_has(dst, "tier")
    finally:
        live.drop_pg(src, dst)


def test_a_failed_count_on_an_append_is_recorded_unmeasured(isolated, monkeypatch):
    from services.mongodb_service import get_mongodb_service

    u = live.uid()
    src, dst = f"d438us_{u}", f"d438ud_{u}"
    contract = {"cursor_field": "updated_at", "cursor_semantics": "insert_only"}

    def run():
        return live.run(live.ep_pg(src), live.ep_pg(dst), "incremental_append",
                        contract_extra=contract, extra_req=_PROPAGATE)

    try:
        _seed_pg(src)
        assert run().success
        live.pg(f'ALTER TABLE public."{src}" ADD COLUMN tier int DEFAULT 1')
        live.pg(f"INSERT INTO public.\"{src}\" (id, v, updated_at) VALUES "
                "(11, 'v11', timestamp '2026-03-02')")
        _break_the_count(monkeypatch)
        res = run()
        assert res.success, res.error
        job = get_mongodb_service().get_job(res.job_id) or {}
        found = job.get("added_column_stale_rows") or {}
        assert found.get("measured") is False and found.get("columns") == ["tier"], found
        assert job.get("status") == "completed_with_warnings", job.get("status")
        assert "not measured" in str(job.get("message")), job.get("message")
        assert any("tier" in w for w in job.get("post_commit_warnings") or []), job
    finally:
        live.drop_pg(src, dst)


def test_validate_names_the_column_and_the_back_fill_before_execute(isolated):
    """R8: the plan's policy gates run the same assessment Execute refuses on."""
    from services.preflight_transfer_policy import run_transfer_policy_gates
    from src.transfer.adapters import resolve_connector_config

    u = live.uid()
    src, dst = f"d438vs_{u}", f"d438vd_{u}"
    contracts = [{"name": src, "selected": True, "sync_mode": "incremental_upsert",
                  "primary_key": "id", "cursor_field": "updated_at",
                  "cursor_semantics": "modification_timestamp"}]
    try:
        _seed_pg(src)
        assert _keyed(src, dst).success
        live.pg(f'ALTER TABLE public."{src}" ADD COLUMN tier int DEFAULT 1')
        dest_cfg = dict(resolve_connector_config(live.ep_pg(dst)))
        src_cfg = dict(resolve_connector_config(live.ep_pg(src)))
        maps = [{"source": c, "target": c} for c in ("id", "v", "updated_at", "tier")]
        gates = run_transfer_policy_gates(
            sync_mode="incremental_upsert", schema_policy="propagate_columns",
            stream_contracts=contracts, source_columns=["id", "v", "updated_at", "tier"],
            dest_type="postgresql", source_type="postgresql", source_kind="database",
            source_endpoint=src_cfg, source_config=src_cfg, source_table=src,
            mappings=maps, destination_endpoint={"format": "postgresql", "table": dst},
            destination_table=dst, destination_columns=["id", "v", "updated_at"],
            destination_config=dest_cfg,
        )
        gate = next((g for g in gates if g.get("id") == "g_added_column_stale_rows"), None)
        assert gate is not None, [g.get("id") for g in gates]
        assert gate["status"] == "block", gate
        assert "tier" in gate["message"] and "9 row(s)" in gate["message"], gate["message"]
        assert "full pass" in gate["message"], gate["message"]
        refused = _keyed(src, dst)  # Execute refuses with the same words
        assert not refused.success and gate["message"] in str(refused.error), refused.error
    finally:
        live.drop_pg(src, dst)


# --- Re-review of 5da8ac46b: a bounded count, and the run's own cursor ordering ----


def test_a_count_that_does_not_finish_in_its_budget_is_unmeasured(isolated, monkeypatch):
    """Inside a plan step the count gets the plan probes' budget; a timeout is
    unmeasured (a keyed incremental upsert is refused), never green."""
    import src.ai.copilot.tool_deadline as deadline
    from src.ai.copilot.tool_deadline import StepResult

    u = live.uid()
    src, dst = f"d438ts_{u}", f"d438td_{u}"
    try:
        _seed_pg(src)
        assert _keyed(src, dst).success
        live.pg(f'ALTER TABLE public."{src}" ADD COLUMN tier int DEFAULT 1')
        real = deadline.bounded_step
        monkeypatch.setattr(deadline, "bounded_step", lambda label, fn, **kw: (
            StepResult(timed_out=True) if label.startswith("counting copied rows")
            else real(label, fn, **kw)))
        run = _keyed(src, dst)
        assert not run.success
        assert "did not finish within 8s" in str(run.error) and "tier" in str(run.error), run.error
        assert not _pg_has(dst, "tier")
    finally:
        live.drop_pg(src, dst)


def test_a_timed_out_statement_is_unmeasured(monkeypatch):
    import services.added_column_stale_rows as mod
    import services.null_marker_probe as nmp

    class _Conn:
        dialect = type("D", (), {"name": "postgresql"})()

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def execute(self, *a, **k):
            raise RuntimeError("canceling statement due to statement timeout")

    class _Engine:
        dialect = type("D", (), {"name": "postgresql",
                                 "identifier_preparer": None})()

        def connect(self):
            return _Conn()

    import sqlalchemy as sa

    monkeypatch.setattr(nmp, "statement_timeout",
                        lambda *a, **k: __import__("contextlib").nullcontext(True))
    cols = [sa.column("u", sa.Integer()), sa.column("tier", sa.Integer())]
    with pytest.raises(mod.Unmeasured, match="did not finish within"):
        mod._sql_count(_Engine(), sa.table("t"), cols, "5", True)


def test_a_text_cursor_holding_numbers_is_counted_in_the_reads_order(isolated, monkeypatch):
    """PG compares a TEXT cursor as text, the same as the run's read: '15' < '5'.
    A numeric comparison would count rows the read itself treats as new."""
    import services.added_column_stale_rows as mod
    from src.transfer.adapters import resolve_connector_config

    u = live.uid()
    src = f"d438tx_{u}"
    try:
        live.pg(f'CREATE TABLE public."{src}" (id int PRIMARY KEY, cur text, tier int)')
        live.pg(f"INSERT INTO public.\"{src}\" VALUES (1, '15', 1), (2, '4', 1), (3, '6', 1), "
                "(4, '50', 1)")
        cfg = dict(resolve_connector_config(live.ep_pg(src)))
        got = mod.measure(source_cfg=cfg, source_table=src, cursor="cur", watermark="5",
                          added_sources=["tier"], keyed=True)
        # As text: '15' < '5' and '4' < '5' are copied; '6' and '50' sort after '5'.
        assert got == ({"tier": 2}, 2), got
        # When the engine cannot count, no other ordering stands in for it. Was:
        # a client-side scan compared the cursor as numbers and counted 1 row.
        monkeypatch.setattr(mod, "_sql_count", lambda *a, **k: (_ for _ in ()).throw(
            RuntimeError("cannot compare")))
        with pytest.raises(mod.Unmeasured, match="the count failed in the source"):
            mod.measure(source_cfg=cfg, source_table=src, cursor="cur", watermark="5",
                        added_sources=["tier"], keyed=True)
    finally:
        live.drop_pg(src)


def test_a_multi_table_job_keeps_every_tables_unmeasured_note(monkeypatch):
    """Was one note per job: the second table's sentence replaced the first's."""
    from types import SimpleNamespace

    import services.added_column_stale_rows as mod

    monkeypatch.setattr(mod, "measure", lambda **k: (_ for _ in ()).throw(
        mod.Unmeasured("driver error")))
    monkeypatch.setattr("services.preflight_cursor_gate.read_scope_for_transfer_request",
                        lambda r: SimpleNamespace(cursor_column="u", watermark="5"))
    for table in ("orders", "items"):
        request = SimpleNamespace(
            sync_mode="incremental_append", stream_contracts=[],
            source=SimpleNamespace(kind="database", table=table, format="postgresql", extra={}),
            destination=SimpleNamespace(table=table))
        monkeypatch.setattr(mod, "_request_source_cfg", lambda r: {"type": "postgresql"})
        mod.judge_added_columns(request, ["tier"], job_id="multi-job")
    note = mod.pop_unmeasured_note("multi-job")
    assert "'orders'" in note and "'items'" in note, note
    assert mod.pop_unmeasured_note("multi-job") == ""
