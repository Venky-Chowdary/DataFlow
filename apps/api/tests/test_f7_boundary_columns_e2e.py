"""5c round 3 — which columns a watermark peer is compared on.

Live PostgreSQL -> PostgreSQL ``incremental_append`` keyed on ``k`` (cursor
``updated_at``), with and without the QA recipe (trim + lower on ``name``,
upper on ``note``).

HIGH-A: a destination with no column list (Snowflake, BigQuery, a document
store, a file: ``live_columns`` is None there) matched a re-read peer on its
key alone, so an edit at the watermark instant was dropped, and the transform
proof, with no columns to compare, left the peer out silently: green
"verified" with the old value on the destination. The peer is now compared on
the mapped targets, and a left-out peer the proof cannot compare is named
"unverifiable", never left out silently.

MED-B: after ``ADD COLUMN ... DEFAULT`` while the watermark stayed put, the
stored seed copy holds NULL in the column the destination gained after it
was written. Comparing it failed every later run with a false "changed at the
watermark instant". The watermark record now carries the columns its rows
were written with; a NULL in a column gained since is not an edit. An edit to
a column the copy did hold is still caught.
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
    src, dst = f"f7s_{u}", f"f7d_{u}"
    live.pg(f'CREATE TABLE public."{src}" (k int PRIMARY KEY, name varchar(40), note varchar(40), '
            "updated_at timestamp NOT NULL)")
    for i in (1, 2, 3):
        live.pg(f'INSERT INTO public."{src}" VALUES (%s,%s,%s,%s)', (i, f" N{i} ", f"n{i}", ts(i)))
    yield src, dst
    live.drop_pg(src, dst)


def _req(src: str, dst: str, *, recipe: bool, cols: list[str] = COLS) -> Any:
    r = request(live.ep_pg(src), live.ep_pg(dst), src, mappings_cols=cols)
    r.stream_contracts[0]["primary_key"] = ["k"]
    if not recipe:
        r.shape_recipe = None
        r.approved_shape_recipe_hash = None
        for m in r.mappings:
            m.pop("transform", None)
            m.pop("transform_override", None)
    return r


def _run(req: Any) -> Any:
    from src.transfer.engine import UniversalTransferEngine

    return UniversalTransferEngine().execute_tracked(req, "f7" + uuid.uuid4().hex[:16])


def _names(dst: str) -> list[tuple]:
    return [tuple(r) for r in live.pg(f'SELECT k, lower(trim(name)) FROM public."{dst}" ORDER BY k, 2')]


def _edit_k3_and_arrive(src: str) -> None:
    live.pg(f'UPDATE public."{src}" SET name = %s WHERE k = 3', (" CHANGED ",))
    live.pg(f'INSERT INTO public."{src}" (k, name, note, updated_at) VALUES (%s,%s,%s,%s)', (5, " N5 ", "n5", ts(5)))


# --- HIGH-A ----------------------------------------------------------------------------


@pytest.mark.parametrize("recipe", [True, False], ids=["recipe", "plain"])
def test_a_destination_with_no_column_list_still_catches_an_edit_at_the_watermark(route, monkeypatch, recipe):
    import src.transfer.stream_boundary_keyed as keyed_mod

    src, dst = route
    assert _run(_req(src, dst, recipe=recipe)).success
    _edit_k3_and_arrive(src)
    monkeypatch.setattr(keyed_mod, "live_columns", lambda **kw: None)  # Snowflake, BigQuery, Mongo, files
    second = _run(_req(src, dst, recipe=recipe))
    proof = (second.reconciliation or {}).get("transform_applied") or {}
    assert not second.success, f"the edit to k=3 was dropped green: {proof} {_names(dst)}"
    assert "Boundary row k=3 changed at the watermark instant" in str(second.error), second.error


def test_a_left_out_peer_the_proof_cannot_compare_is_named_never_left_out_silently(route, monkeypatch):
    """The write's record names no columns to compare (a writer that could not
    list them) and its dedupe lands the edited k=3 on the key alone: the proof
    must not say "verified"."""
    import src.transfer.stream_boundary_keyed as keyed_mod

    src, dst = route
    assert _run(_req(src, dst, recipe=True)).success
    _edit_k3_and_arrive(src)
    real = keyed_mod._landed

    def no_columns(run, *a, **kw):
        out = real(run, *a, **kw)
        tie = ((getattr(run.tally, "dest_summary", None) or {}).get(keyed_mod.BOUNDARY_TIE_KEY)) or {}
        tie.pop("match_columns", None)
        tie.pop("gained_columns", None)
        return out

    monkeypatch.setattr(keyed_mod, "_keyed_shaped", lambda *a, **k: None, raising=False)
    monkeypatch.setattr(keyed_mod, "_landed", no_columns)
    second = _run(_req(src, dst, recipe=True))
    rec = second.reconciliation or {}
    proof = rec.get("transform_applied") or {}
    assert (3, "n3") in _names(dst)  # the key-only dedupe dropped the edit
    assert proof.get("status") != "verified", proof
    assert rec.get("verification_verdict") != "verified", rec.get("verification_verdict")
    assert proof.get("status") == "unverifiable", proof
    assert proof.get("earlier_boundary_keys_unverified") == ["3"], proof


# --- MED-B -----------------------------------------------------------------------------


def _add_tier_and_a_peer_at_the_watermark(src: str) -> None:
    live.pg(f'ALTER TABLE public."{src}" ADD COLUMN tier int DEFAULT 1')
    live.pg(f'INSERT INTO public."{src}" (k, name, note, updated_at, tier) VALUES (%s,%s,%s,%s,%s)',
            (4, " N4 ", "n4", ts(3), 4))


@pytest.mark.parametrize("recipe", [True, False], ids=["recipe", "plain"])
def test_add_column_default_while_the_watermark_stays_keeps_every_run_green(route, recipe):
    src, dst = route
    cols = [*COLS, "tier"]
    assert _run(_req(src, dst, recipe=recipe)).success
    _add_tier_and_a_peer_at_the_watermark(src)
    second = _run(_req(src, dst, recipe=recipe, cols=cols))
    assert second.success, second.error
    live.pg(f'INSERT INTO public."{src}" (k, name, note, updated_at, tier) VALUES (%s,%s,%s,%s,%s)',
            (5, " N5 ", "n5", ts(5), 5))
    third = _run(_req(src, dst, recipe=recipe, cols=cols))
    assert third.success, f"a column gained after the seed read as an edit: {third.error}"
    fourth = _run(_req(src, dst, recipe=recipe, cols=cols))  # idle: the route is not stuck
    assert fourth.success, fourth.error
    assert live.pg(f'SELECT k, tier FROM public."{dst}" ORDER BY k') == [
        (1, None), (2, None), (3, None), (4, 4), (5, 5)
    ]


def test_an_edit_to_a_column_the_seed_copy_held_is_still_caught_after_add_column(route):
    src, dst = route
    cols = [*COLS, "tier"]
    assert _run(_req(src, dst, recipe=True)).success
    _add_tier_and_a_peer_at_the_watermark(src)
    assert _run(_req(src, dst, recipe=True, cols=cols)).success
    live.pg(f'UPDATE public."{src}" SET name = %s WHERE k = 3', (" CHANGED ",))
    third = _run(_req(src, dst, recipe=True, cols=cols))
    assert not third.success, f"the edit to k=3 was dropped: {_names(dst)}"
    assert "Boundary row k=3 changed at the watermark instant" in str(third.error), third.error
