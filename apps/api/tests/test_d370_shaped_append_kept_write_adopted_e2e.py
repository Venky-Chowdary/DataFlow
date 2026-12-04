"""D370 — a shaped incremental_append's own kept rows are adopted by the next run.

QA S3z / S3zc (R77-R80, build 4871b969941b): after a failed incremental_append
run that kept its rows, every later run was refused "the destination changed
since the last verified run ... Job X failed verification and kept the rows it
wrote; its own verification did not prove them right (its row-count identity
was not measured, so no row is proven not lost)".

Root cause: the kept-write allow-list (``services.continuity_kept_write``)
took the row-count identity only from ladder L1. The ladder always declines a
shaped run (``shaped_run_pinned_recipe``: the source no longer holds what the
recipe wrote), so on a route with a recipe no kept write could ever be adopted,
whatever the run had proven. A shaped run's proof is the transform proof (every
appended row re-derived from the source and compared exactly) plus Gate-8's
append delta; adoption now accepts exactly that, and nothing less.

Never a false success: a run whose transform proof failed is refused as having
proven its rows wrong, and one whose transform proof did not verify is refused
as unproven, as before (D370 AC-3 / R9).

Real PostgreSQL through ``execute_tracked``, the QA recipe (trim + lower on
``name``, upper on ``note``) and ``propagate_columns``.
"""

from __future__ import annotations

import uuid

import pytest

import src.transfer.engine as engine_mod
from tests import w2dat_live as live
from tests.helpers.d359_ia_chain_scenario import request, ts

pytestmark = pytest.mark.timeout(600)

_FALSE = "Injected false verdict after a correct write (D370)"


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
            out = {**out, "passed": False, "error": _FALSE, "message": _FALSE}
        return out

    monkeypatch.setattr(engine_mod, "run_reconciliation", reconcile)
    live.pg(f'CREATE TABLE public."{src}" (id int PRIMARY KEY, name varchar(40), note varchar(40), '
            "updated_at timestamp NOT NULL)")
    for i in range(1, 6):
        live.pg(f'INSERT INTO public."{src}" VALUES (%s, %s, %s, %s)', (i, f"  Name{i} ", f"note {i}", ts(i)))

    def run(job_id: str | None = None):
        from src.transfer.engine import UniversalTransferEngine

        return UniversalTransferEngine().execute_tracked(
            request(live.ep_pg(src), live.ep_pg(dst), src), job_id or "d370" + uuid.uuid4().hex[:16]
        )

    def add(i: int) -> None:
        live.pg(f'INSERT INTO public."{src}" VALUES (%s, %s, %s, %s)', (i, f"  Name{i} ", f"n{i}", ts(i, 11)))

    def landed() -> list[tuple]:
        return [tuple(r) for r in live.pg(f'SELECT id, name, note FROM public."{dst}" ORDER BY id, note')]

    try:
        yield {"run": run, "add": add, "landed": landed, "fault": fault, "dst": dst}
    finally:
        live.drop_pg(src, dst)


def _audit(monkeypatch) -> list[dict]:
    import services.audit_log as audit_log

    events: list[dict] = []
    real = audit_log.append_audit_event
    monkeypatch.setattr(audit_log, "append_audit_event", lambda **kw: events.append(kw) or real(**kw))
    return events


def test_next_run_adopts_the_rows_a_failed_shaped_append_kept(route, monkeypatch):
    events = _audit(monkeypatch)
    assert route["run"]().success
    route["add"](6)
    route["add"](7)
    route["fault"]["false_verdict"] = True
    failed = route["run"]()
    route["fault"]["false_verdict"] = False
    assert not failed.success
    assert (failed.destination_summary or {}).get("partial_batch_undo") == "retained"
    proof = (failed.reconciliation or {}).get("transform_applied") or {}
    assert proof.get("status") == "verified", proof

    third = route["run"]()  # QA runs 4-5: refused for the pipeline's own rows
    assert third.success, third.error
    adopted = [e for e in events if e.get("action") == "append_continuity.kept_write_adopted"]
    assert adopted, "the next run did not adopt the kept rows"

    route["add"](8)
    fourth = route["run"]()
    assert fourth.success, fourth.error
    assert [r[0] for r in route["landed"]()] == [1, 2, 3, 4, 5, 6, 7, 8]


def test_rows_a_failed_transform_proof_kept_are_never_adopted(route):
    """The rows really do not hold the recipe output: the schedule stays stopped."""
    assert route["run"]().success
    live.pg(
        f'CREATE OR REPLACE FUNCTION public."{route["dst"]}_wrong"() RETURNS trigger AS $$ '
        "BEGIN NEW.name := 'WRONG'; RETURN NEW; END $$ LANGUAGE plpgsql"
    )
    live.pg(
        f'CREATE TRIGGER wrong BEFORE INSERT ON public."{route["dst"]}" FOR EACH ROW '
        f'EXECUTE FUNCTION public."{route["dst"]}_wrong"()'
    )
    try:
        route["add"](6)
        failed = route["run"]()
        assert not failed.success
        assert ((failed.reconciliation or {}).get("transform_applied") or {}).get("status") == "failed"
        live.pg(f'DROP TRIGGER wrong ON public."{route["dst"]}"')

        refused = route["run"]()
        assert not refused.success
        assert "proved them wrong" in str(refused.error), refused.error
        assert "transform proof" in str(refused.error), refused.error
    finally:
        live.pg(f'DROP FUNCTION IF EXISTS public."{route["dst"]}_wrong"() CASCADE')


def test_unit_shaped_allow_list():
    """The allow-list itself: verified proof + exact delta adopts; anything less refuses."""
    from services.continuity_kept_write import _defect

    base = {
        "passed": False,
        "sample_compare": {"passed": True, "rows_compared": 2},
        "verification_ladder": {"layers": {}, "skipped": True},
        "ladder_declined_reason": "shaped_run_pinned_recipe",
        "transform_applied": {"status": "verified", "rows": 2},
        "target_rows_before": 32, "target_rows": 34, "source_rows": 2,
        "null_marker_check": {"leaked": False, "status": "passed"},
    }
    assert _defect(base, {}) == ""
    assert _defect({**base, "target_rows": 35}, {}).startswith("its row count did not match")
    assert _defect({**base, "transform_applied": {"status": "failed"}}, {}).startswith(
        "its transform proof found rows"
    )
    assert _defect({**base, "transform_applied": {"status": "unverifiable", "reason": "x"}}, {}).startswith(
        "unproven:"
    )
    assert _defect({**base, "transform_applied": {"status": "verified", "rows": 1}}, {}).startswith("unproven:")
    assert _defect({k: v for k, v in base.items() if k != "target_rows_before"}, {}).startswith("unproven:")
    assert _defect({**base, "null_marker_check": None}, {}).startswith("unproven:")
    # Declared hold-outs are part of the identity, as Gate-8 counts them.
    assert _defect({**base, "source_rows": 3}, {"rejected_rows": 1}) == ""
