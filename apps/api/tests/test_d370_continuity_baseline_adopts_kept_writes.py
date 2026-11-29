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
    fault = {"false_verdict": False, "mutate": None}

    def reconcile(*args, **kwargs):
        out = real(*args, **kwargs)
        if fault["false_verdict"] and isinstance(out, dict):
            out = {**out, "passed": False, "checksum_match": False, "error": _FALSE}
            if fault["mutate"] is not None:
                out = fault["mutate"](out)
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


def _fail_and_keep(route, mutate=None) -> str:
    """Run 2: the right rows land, a false verdict fails the job, the rows stay."""
    route["add"](6, 7)
    route["fault"]["false_verdict"] = True
    route["fault"]["mutate"] = mutate
    job = _job()
    failed = route["run"](job)
    route["fault"]["false_verdict"] = False
    route["fault"]["mutate"] = None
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


# --- Review of ed8af78ed: adoption needs positive proof (allow-list) -------------


def _value_mismatch(out: dict) -> dict:
    sample = dict(out.get("sample_compare") or {})
    sample.update(passed=False, mismatches=[
        {"column": "v", "key": "6", "source_value": "v6", "target_value": "corrupt"}])
    return {**out, "sample_compare": sample}


def _count_mismatch(out: dict) -> dict:
    """The source sent 3 rows, 2 landed: one row silently lost past the watermark."""
    ladder = dict(out.get("verification_ladder") or {})
    layers = dict(ladder.get("layers") or {})
    l1 = dict(layers.get("L1") or {})
    l1.update(passed=False, details={**(l1.get("details") or {}), "source_rows": 3,
                                     "expected_rows": 3, "dest_delta": 2})
    layers["L1"] = l1
    return {**out, "source_rows": 3, "verification_ladder": {**ladder, "layers": layers}}


def _unavailable(out: dict) -> dict:
    return {**out, "verification_unavailable": True,
            "sample_compare": {"passed": False, "error": "connection lost"}}


def _no_sample(out: dict) -> dict:
    return {k: v for k, v in out.items() if k != "sample_compare"}


def _layer(out: dict, name: str, layer: dict) -> dict:
    ladder = dict(out.get("verification_ladder") or {})
    layers = {**dict(ladder.get("layers") or {}), name: {"layer": name, **layer}}
    return {**out, "verification_ladder": {**ladder, "layers": layers}}


def _l3_digest_fail(out: dict) -> dict:
    return _layer(out, "L3", {"passed": False, "population_proof": True,
                              "details": {"source_checksum": "aa", "target_checksum": "bb"}})


def _l2_aggregate_fail(out: dict) -> dict:
    return _layer(out, "L2", {"passed": False, "details": {"mismatched_columns": ["v"]}})


def _layer_skipped_unknown(out: dict) -> dict:
    return _layer(out, "L2", {"passed": True, "details": {"skipped": True, "reason": "budget"}})


def _g21_fail(out: dict) -> dict:
    return {**out, "g21_control_totals": {"id": "g21_control_totals", "status": "fail",
                                          "passed": False}}


def _null_marker_leak(out: dict) -> dict:
    return {**out, "null_marker_check": {**dict(out.get("null_marker_check") or {}),
                                         "status": "failed", "leaked": True}}


def _value_compare_fail(out: dict) -> dict:
    return {**out, "value_compare": {"ran": True, "method": "key_census", "passed": False}}


@pytest.mark.parametrize(
    ("mutate", "why"),
    [
        (_value_mismatch, "Gate-8 value mismatch"),
        (_count_mismatch, "row count did not match"),
        (_unavailable, "could not read the destination back"),
        (_no_sample, "sample compare did not pass"),
        # Re-review: every ladder layer, G21, the null-marker probe, the value compare.
        (_l3_digest_fail, "verification layer L3 failed"),
        (_l2_aggregate_fail, "verification layer L2 failed"),
        (_layer_skipped_unknown, "layer L2 was skipped (budget)"),
        (_g21_fail, "control totals (G21)"),
        (_null_marker_leak, "null-marker check found the marker"),
        (_value_compare_fail, "value compare found rows"),
    ],
    ids=["gate8_value_mismatch", "row_count_mismatch", "verification_unavailable",
         "sample_missing", "l3_digest", "l2_aggregate", "layer_skip_unknown", "g21",
         "null_marker_leak", "value_compare"],
)
def test_rows_not_proven_right_are_not_adopted_by_a_new_job(route, mutate, why):
    """Only positive proof on every check adopts; Validate and Execute agree."""
    from services.append_continuity import continuity_preflight_gate

    assert route["run"]().success
    _fail_and_keep(route, mutate)

    gate = continuity_preflight_gate(
        live.ep_pg(route["dst"]), sync="incremental_append",
        contracts=[{"name": route["src"], "selected": True}],
        pass_status="pass", block_status="block")
    assert gate is not None and gate["status"] == "block", gate
    assert why in gate["message"], gate["message"]

    nxt = route["run"]()  # a NEW job: before the fix it adopted the rows and went green
    assert not nxt.success
    assert "not adopted as the baseline" in str(nxt.error), nxt.error
    assert why in str(nxt.error), nxt.error
    assert route["landed"]() == [1, 2, 3, 4, 5, 6, 7]


def test_an_outside_write_before_the_state_is_recorded_is_not_adopted(route, monkeypatch):
    """Guard, not a fail-first test: it passes on ed8af78ed too, where the
    "last verified rows plus rows written" count check already refused it.

    The fingerprint follows the commit outside its transaction; a count that
    moved in between is an outside write, never adopted. It pins that both the
    old count check and the commit-count check keep refusing it."""
    import services.continuity_kept_write as kept_mod

    real = kept_mod._record

    def racing(request, summary, recon):
        live.pg(f"INSERT INTO public.\"{route['dst']}\" (id, v, updated_at) "
                "VALUES (98, 'race', timestamp '2026-01-01')")
        return real(request, summary, recon)

    assert route["run"]().success
    monkeypatch.setattr(kept_mod, "_record", racing)
    _fail_and_keep_racing(route)
    monkeypatch.setattr(kept_mod, "_record", real)
    nxt = route["run"]()
    assert not nxt.success
    assert route["landed"]() == [1, 2, 3, 4, 5, 6, 7, 98]


def _fail_and_keep_racing(route) -> None:
    route["add"](6, 7)
    route["fault"]["false_verdict"] = True
    failed = route["run"](_job())
    route["fault"]["false_verdict"] = False
    assert not failed.success


def test_validate_refuses_a_kept_write_whose_values_changed(route):
    """Same row count as the kept write, different values: Execute refuses on
    the digest, so Validate must not report ready on the count alone (R8)."""
    from services.append_continuity import continuity_preflight_gate

    assert route["run"]().success
    _fail_and_keep(route)
    live.pg(f"UPDATE public.\"{route['dst']}\" SET v = 'edited' WHERE id = 6")
    gate = continuity_preflight_gate(
        live.ep_pg(route["dst"]), sync="incremental_append",
        contracts=[{"name": route["src"], "selected": True}],
        pass_status="pass", block_status="block")
    assert gate is not None and gate["status"] == "block", gate
    nxt = route["run"]()
    assert not nxt.success


def test_validate_passes_the_kept_write_execute_adopts(route):
    from services.append_continuity import continuity_preflight_gate

    assert route["run"]().success
    _fail_and_keep(route)
    gate = continuity_preflight_gate(
        live.ep_pg(route["dst"]), sync="incremental_append",
        contracts=[{"name": route["src"], "selected": True}],
        pass_status="pass", block_status="block")
    assert gate is not None and gate["status"] == "pass", gate
    assert route["run"]().success
