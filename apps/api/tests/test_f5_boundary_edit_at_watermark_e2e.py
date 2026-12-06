"""5c — a row edited at the watermark instant, without moving its cursor, is never lost green.

Live PostgreSQL -> PostgreSQL ``incremental_append`` keyed on ``k`` (cursor
``updated_at``), with and without the QA recipe (trim + lower on ``name``,
upper on ``note``). Run 1 loads k = 1..3; k = 3 holds the watermark. Before
run 2, k = 3 changes ``name`` at the SAME ``updated_at`` and k = 5 arrives.

Before: the keyed boundary dedupe landed a re-read peer on key + instant
alone, so the edit was dropped as "already there"; the transform proof then
left k = 3 out on both sides ("earlier_boundary_keys_not_graded") and the job
said verified while the destination kept the old name.

Now the dedupe lands a peer only when a stored copy also holds its values
(the columns the table holds, so a column added since is not an edit). An
append cannot hold two versions of one key at one cursor value, so the run
fails naming the row; an upsert writes the edit. The transform proof checks
each left-out peer against the stored copy itself, so a dedupe that drops an
edit still fails the proof.
"""

from __future__ import annotations

import uuid
from typing import Any

import pytest

from tests import w2dat_live as live
from tests.helpers.d359_ia_chain_scenario import request, ts

pytestmark = pytest.mark.timeout(600)

COLS = ["k", "name", "note", "updated_at"]


@pytest.fixture()
def route(tmp_path, monkeypatch):
    from tests.r4_route_harness import isolate

    live.need_pg()
    isolate(tmp_path, monkeypatch)
    u = live.uid()
    src, dst = f"f5s_{u}", f"f5d_{u}"
    live.pg(f'CREATE TABLE public."{src}" (k int PRIMARY KEY, name varchar(40), note varchar(40), '
            "updated_at timestamp NOT NULL)")
    for i in (1, 2, 3):
        live.pg(f'INSERT INTO public."{src}" VALUES (%s,%s,%s,%s)', (i, f" N{i} ", f"n{i}", ts(i)))
    yield src, dst
    live.drop_pg(src, dst)


def _req(src: str, dst: str, *, recipe: bool, mode: str = "incremental_append") -> Any:
    r = request(live.ep_pg(src), live.ep_pg(dst), src, mappings_cols=COLS)
    r.stream_contracts[0]["primary_key"] = ["k"]
    if mode != "incremental_append":
        r.sync_mode = mode
        r.stream_contracts[0]["sync_mode"] = mode
    if not recipe:
        r.shape_recipe = None
        r.approved_shape_recipe_hash = None
        for m in r.mappings:
            m.pop("transform", None)
            m.pop("transform_override", None)
    return r


def _run(req: Any) -> Any:
    from src.transfer.engine import UniversalTransferEngine

    return UniversalTransferEngine().execute_tracked(req, "f5" + uuid.uuid4().hex[:16])


def _edit_and_arrive(src: str) -> None:
    live.pg(f'UPDATE public."{src}" SET name = %s WHERE k = 3', (" CHANGED ",))
    live.pg(f'INSERT INTO public."{src}" VALUES (%s,%s,%s,%s)', (5, " N5 ", "n5", ts(5)))


def _names(dst: str) -> list[tuple]:
    return [tuple(r) for r in live.pg(f'SELECT k, name FROM public."{dst}" ORDER BY k, name')]


@pytest.mark.parametrize("recipe", [True, False], ids=["recipe", "plain"])
def test_an_append_edit_at_the_watermark_instant_fails_naming_the_row(route, recipe):
    src, dst = route
    assert _run(_req(src, dst, recipe=recipe)).success
    _edit_and_arrive(src)
    second = _run(_req(src, dst, recipe=recipe))
    proof = (second.reconciliation or {}).get("transform_applied") or {}
    assert not second.success, f"the edit to k=3 was dropped green: {proof} {_names(dst)}"
    assert "Boundary row k=3 changed at the watermark instant" in str(second.error), second.error


def test_an_unchanged_watermark_row_stays_green_and_is_not_appended_again(route):
    src, dst = route
    assert _run(_req(src, dst, recipe=True)).success
    live.pg(f'INSERT INTO public."{src}" VALUES (%s,%s,%s,%s)', (5, " N5 ", "n5", ts(5)))
    second = _run(_req(src, dst, recipe=True))
    assert second.success, second.error
    proof = (second.reconciliation or {}).get("transform_applied") or {}
    assert proof.get("status") == "verified", proof
    assert _names(dst) == [(1, "n1"), (2, "n2"), (3, "n3"), (5, "n5")]


def test_the_proof_checks_a_left_out_peer_against_the_stored_copy_itself(route, monkeypatch):
    """A dedupe that lands the edited peer on its key alone no longer passes the proof.

    The recipe's per-row image is withheld from the dedupe (the key-only
    match a recipe without one falls back to), so the edit is dropped as
    "already there"; the transform proof shapes the peer itself, finds the
    stored copy differs, and fails naming k = 3.
    """
    import src.transfer.stream_boundary_keyed as keyed_mod

    src, dst = route
    assert _run(_req(src, dst, recipe=True)).success
    _edit_and_arrive(src)
    monkeypatch.setattr(keyed_mod, "_keyed_shaped", lambda *a, **k: None, raising=False)
    second = _run(_req(src, dst, recipe=True))
    proof = (second.reconciliation or {}).get("transform_applied") or {}
    assert (3, "n3") in _names(dst) and (3, "changed") not in _names(dst)  # the dedupe dropped it
    assert not second.success, f"a dropped edit passed the proof: {proof}"
    assert proof.get("status") == "failed", proof
    assert "changed without advancing the cursor" in str(proof.get("reason")), proof
    assert "key 3" in str(proof.get("reason")), proof
