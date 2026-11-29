"""D370: the continuity baseline advances on the pipeline's own kept writes.

QA (continuing D123, PG -> PG incremental_append): run 2 appended exactly the
new rows but failed a (false) checksum verdict; its rows were kept and its
watermark stayed with them. Run 3, with no new source rows, was refused:
"the destination changed since the last verified run: row count 10 -> 12
(2 rows added) ... Rows were modified, deleted or added outside this
pipeline". The schedule stayed wedged until an operator re-baselined.

Root cause: the continuity baseline (``services.append_continuity``) was only
recorded after a successful run, so the rows a failed run kept looked like an
external change forever.

Fix (``services.continuity_kept_write``): the failed run records the state it
left and whether its own verification proved its rows wrong. A NEW job adopts
that state as its baseline (audited) when the destination is exactly that
state and nothing proved the rows wrong. Refused, as before:

* a change after the failed run (AC-3: a real external change);
* rows the failed run's own verification proved wrong (a cursor window
  appended twice: test_r5's Gate-8 case keeps failing);
* a same-job automatic retry: it never adopts the rows its own failed attempt
  kept, so a genuinely failed job is never turned green by its retry.

Real PostgreSQL through ``execute_tracked``.
"""

from __future__ import annotations

import uuid

import pytest

import src.transfer.engine as engine_mod
from tests import w2dat_live as live

pytestmark = pytest.mark.timeout(600)

_CONTRACT = {"cursor_field": "updated_at", "cursor_semantics": "monotonic_sequence"}
_FALSE = "Checksum mismatch (balanced): Destination has 5 extra row(s) (injected false verdict)"


@pytest.fixture()
def route(tmp_path, monkeypatch):
    from tests.r4_route_harness import isolate

    live.need_pg()
    isolate(tmp_path, monkeypatch)
    u = live.uid()
    src, dst = f"d370s_{u}", f"d370d_{u}"
    real = engine_mod.run_reconciliation
    fault = {"false_verdict": False}

    def reconcile(*args, **kwargs):
        out = real(*args, **kwargs)
        if fault["false_verdict"] and isinstance(out, dict):
            out = {**out, "passed": False, "checksum_match": False, "error": _FALSE}
        return out

    monkeypatch.setattr(engine_mod, "run_reconciliation", reconcile)
    live.pg(f'CREATE TABLE public."{src}" (id int, v text, updated_at timestamp NOT NULL)')
    live.pg(
        f"INSERT INTO public.\"{src}\" SELECT g, 'v' || g, "
        "timestamp '2026-01-01' + g * interval '1 minute' FROM generate_series(1, 5) g"
    )

    def run(job_id: str | None = None):
        return live.run(live.ep_pg(src), live.ep_pg(dst), "incremental_append",
                        contract_extra=_CONTRACT, job_id=job_id)

    def add(*ids: int) -> None:
        for i in ids:
            live.pg(f"INSERT INTO public.\"{src}\" VALUES (%s, %s, "
                    "timestamp '2026-02-01' + %s * interval '1 minute')", (i, f"v{i}", i))

    def landed() -> list[int]:
        return [r[0] for r in live.pg(f'SELECT id FROM public."{dst}" ORDER BY id, v')]

    try:
        yield {"run": run, "add": add, "landed": landed, "fault": fault, "src": src, "dst": dst}
    finally:
        live.drop_pg(src, dst)


def _job() -> str:
    return "d370" + uuid.uuid4().hex[:16]


def _fail_and_keep(route) -> str:
    """Run 2: the right rows land, a false verdict fails the job, the rows stay."""
    route["add"](6, 7)
    route["fault"]["false_verdict"] = True
    job = _job()
    failed = route["run"](job)
    route["fault"]["false_verdict"] = False
    assert not failed.success
    assert (failed.destination_summary or {}).get("partial_batch_undo") == "retained"
    assert route["landed"]() == [1, 2, 3, 4, 5, 6, 7]
    return job


def test_next_run_adopts_the_rows_a_failed_run_kept(route, monkeypatch):
    import services.audit_log as audit_log

    events: list[dict] = []
    real = audit_log.append_audit_event
    monkeypatch.setattr(audit_log, "append_audit_event",
                        lambda **kw: events.append(kw) or real(**kw))
    assert route["run"]().success
    failed_job = _fail_and_keep(route)

    third = route["run"]()  # QA run 3: refused "changed since the last verified run"
    assert third.success, third.error
    assert route["landed"]() == [1, 2, 3, 4, 5, 6, 7]
    adopted = [e for e in events if e.get("action") == "append_continuity.kept_write_adopted"]
    assert adopted and adopted[-1]["details"]["kept_write_job_id"] == failed_job

    route["add"](8)
    fourth = route["run"]()  # the schedule keeps running on the advanced baseline
    assert fourth.success, fourth.error
    assert route["landed"]() == [1, 2, 3, 4, 5, 6, 7, 8]


def test_a_retry_of_the_same_job_never_adopts_its_own_kept_rows(route):
    assert route["run"]().success
    failed_job = _fail_and_keep(route)

    retry = route["run"](failed_job)  # same job id: an automatic retry
    assert not retry.success
    assert "retry of that same job" in str(retry.error), retry.error
    assert route["landed"]() == [1, 2, 3, 4, 5, 6, 7]

    fresh = route["run"]()  # a new job adopts them
    assert fresh.success, fresh.error
    again = route["run"](failed_job)  # and the old job still cannot build on them
    assert not again.success
    assert route["landed"]() == [1, 2, 3, 4, 5, 6, 7]


def test_a_change_after_the_kept_write_is_still_refused(route):
    assert route["run"]().success
    _fail_and_keep(route)
    live.pg(f"INSERT INTO public.\"{route['dst']}\" (id, v, updated_at) "
            "VALUES (99, 'outside', timestamp '2026-01-01')")

    nxt = route["run"]()
    assert not nxt.success
    assert "changed since the last verified run" in str(nxt.error), nxt.error
    assert route["landed"]() == [1, 2, 3, 4, 5, 6, 7, 99]


def test_rows_proven_wrong_by_their_own_run_are_not_adopted(route, monkeypatch):
    import src.transfer.stream  # noqa: F401  (stream_db_page imports it)
    import src.transfer.stream_db_page as page

    assert route["run"]().success
    # Ties at the stored watermark: with the delivered-peer drop disabled the
    # whole tie group is appended again — a genuinely failed window.
    live.pg(f"INSERT INTO public.\"{route['src']}\" VALUES (50, 'tie', "
            "timestamp '2026-01-01' + 5 * interval '1 minute')")
    with monkeypatch.context() as fault:
        fault.setattr(page, "_boundary_rows_already_landed", lambda *a, **k: set())
        bad = route["run"]()
    assert not bad.success
    assert "twice" in str(bad.error), bad.error
    kept = route["landed"]()
    assert kept.count(5) == 2, kept

    nxt = route["run"]()
    assert not nxt.success
    assert "changed since the last verified run" in str(nxt.error), nxt.error
    assert "proved them wrong" in str(nxt.error), nxt.error
    assert route["landed"]() == kept


def test_a_failed_first_run_whose_rows_were_removed_starts_clean(route):
    """AC-2: removed rows leave the baseline (here: none) as it was."""
    route["fault"]["false_verdict"] = True
    first = route["run"]()
    route["fault"]["false_verdict"] = False
    assert not first.success
    assert (first.destination_summary or {}).get("partial_batch_undo") != "retained"
    second = route["run"]()
    assert second.success, second.error
    assert route["landed"]() == [1, 2, 3, 4, 5]
