"""F2 / F3 / review item 5 — the tie peers a run leaves ungraded are exactly the ones the dedupe named.

Live PostgreSQL -> PostgreSQL ``incremental_append`` with the QA recipe (trim +
lower on ``name``, upper on ``note``) and ``propagate_columns``.

F2: the transform proof left out a re-read tie peer whenever its key was not
in the write's raw-pin ledger. A ledger that missed a key (any spelling miss:
the inet ledger held ``10.0.0.4/32`` while the re-read and the destination
read ``10.0.0.4``) turned this run's OWN tie row into "an earlier run's copy"
on both sides, and a wrong value on it went ungraded. A peer is now left out
only when the boundary dedupe named its key as the earlier copy it dropped
(``incremental_window_landed_keys``) AND the ledger does not hold it. Keys are
spelled one canonical way on every side (inet without a host mask; an
interval's text and its ``timedelta`` agree).

F3: the left-out keys live in the proof's on-disk store, and the result
reports their count with a bounded sample. The key's type is read from the
source column that maps to it, so a swap rename (``k -> d``, ``d -> k``) no
longer reads a DATE key as text.

Item 5: an inet or interval primary key no longer fails the first load with
"step 1 (trim on 'name') did not apply" (the keys did not match, and the
destination read put the interval watermark row "after" the window), and the
watermark row is not appended twice.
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
    src, dst = f"f2s_{u}", f"f2d_{u}"
    yield src, dst
    live.pg(f'DROP FUNCTION IF EXISTS public."{dst}_wrong"() CASCADE')
    live.drop_pg(src, dst)


def _run(src: str, dst: str, cols: list[str] = COLS, req: Any = None) -> Any:
    from src.transfer.engine import UniversalTransferEngine

    return UniversalTransferEngine().execute_tracked(
        req or request(live.ep_pg(src), live.ep_pg(dst), src, mappings_cols=cols),
        "f2" + uuid.uuid4().hex[:16],
    )


def _table(src: str, key_ddl: str) -> None:
    live.pg(f'CREATE TABLE public."{src}" (k {key_ddl} PRIMARY KEY, name varchar(40), note varchar(40), '
            "updated_at timestamp NOT NULL)")


def _add(src: str, k: Any, i: int, cursor: str) -> None:
    live.pg(f'INSERT INTO public."{src}" VALUES (%s, %s, %s, %s)', (k, f" N{i} ", f"n{i}", cursor))


def _corrupt(dst: str, note: str) -> None:
    live.pg(
        f'CREATE OR REPLACE FUNCTION public."{dst}_wrong"() RETURNS trigger AS $$ '
        f"BEGIN IF NEW.note = '{note}' THEN NEW.name := 'WRONG'; END IF; RETURN NEW; END $$ LANGUAGE plpgsql"
    )
    live.pg(f'CREATE TRIGGER wrong BEFORE INSERT ON public."{dst}" FOR EACH ROW '
            f'EXECUTE FUNCTION public."{dst}_wrong"()')


# --- item 5: inet / interval keys --------------------------------------------------


@pytest.mark.parametrize("ddl, vals", [
    ("inet", ["10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4", "10.0.0.5"]),
    ("interval", ["1 day", "2 days", "3 days", "4 days", "5 days"]),
    ("cidr", ["10.0.1.0/24", "10.0.2.0/24", "10.0.3.0/24", "10.0.4.0/24", "10.0.5.0/24"]),
], ids=["inet", "interval", "cidr"])
def test_typed_keys_load_and_append_a_tie_arrival_green_and_exact(route, ddl, vals):
    src, dst = route
    _table(src, ddl)
    for i in (1, 2, 3):
        _add(src, vals[i - 1], i, ts(i))
    first = _run(src, dst)
    assert first.success, first.error
    _add(src, vals[3], 4, ts(3))  # a late arrival at the watermark's cursor value
    _add(src, vals[4], 5, ts(5))
    second = _run(src, dst)
    assert second.success, second.error
    proof = (second.reconciliation or {}).get("transform_applied") or {}
    assert proof.get("status") == "verified", proof
    landed = live.pg(f'SELECT k::text, name, note FROM public."{dst}" ORDER BY updated_at, note')
    assert [r[1:] for r in landed] == [("n1", "N1"), ("n2", "N2"), ("n3", "N3"), ("n4", "N4"), ("n5", "N5")], landed
    third = _run(src, dst)  # idle: the watermark row is re-read, never appended again
    assert third.success, third.error
    assert live.pg(f'SELECT count(*) FROM public."{dst}"')[0][0] == 5


# --- F2: only keys the dedupe named ---------------------------------------------------


def test_a_tie_row_this_run_wrote_is_graded_even_when_the_ledger_misses_its_key(route, monkeypatch):
    """The ledger loses key 4 (any spelling miss). Key 4 is this run's write: graded, not green."""
    import src.transfer.stream_pin_ledger as ledger_mod

    src, dst = route
    _table(src, "int")
    for i in (1, 2, 3):
        _add(src, i, i, ts(i))
    assert _run(src, dst).success
    _add(src, 4, 4, ts(3))  # this run's own tie row, written WRONG below
    _corrupt(dst, "N4")

    real = ledger_mod._StepRawLedger.summary

    def lose_key_4(self, *a, **kw):
        out = real(self, *a, **kw)
        if isinstance(out, dict) and isinstance(out.get("entries"), dict):
            out["entries"] = {k: h for k, h in out["entries"].items() if k != "4"}
        elif isinstance(out, dict) and out.get("file"):
            with open(out["file"]) as fh:
                lines = [ln for ln in fh if ln.partition("\x00")[0] != "4"]
            with open(out["file"], "w") as fh:
                fh.writelines(lines)
        return out

    monkeypatch.setattr(ledger_mod._StepRawLedger, "summary", lose_key_4)
    second = _run(src, dst)
    proof = (second.reconciliation or {}).get("transform_applied") or {}
    assert live.pg(f"SELECT name FROM public.\"{dst}\" WHERE k = 4")[0][0] == "WRONG"
    assert not second.success, f"this run's wrong tie row passed: {proof}"
    assert proof.get("status") != "verified", proof
    assert "4" not in [str(k) for k in proof.get("earlier_boundary_keys_not_graded") or []], proof


# --- F3: bounded, typed by the source column ----------------------------------------


def test_many_earlier_tie_peers_are_counted_with_a_bounded_sample(route):
    """40 tie peers an earlier run wrote, re-read after ADD COLUMN DEFAULT: green, counted, 32 named."""
    src, dst = route
    _table(src, "int")
    for i in range(1, 41):
        _add(src, i, i, ts(1))  # one cursor value: the whole first load is the tie group
    assert _run(src, dst).success
    live.pg(f'ALTER TABLE public."{src}" ADD tier int DEFAULT 1')
    live.pg(f'INSERT INTO public."{src}" VALUES (41, %s, %s, %s, 7)', (" N41 ", "n41", ts(2)))
    second = _run(src, dst)
    assert second.success, second.error
    proof = (second.reconciliation or {}).get("transform_applied") or {}
    assert proof.get("status") == "verified", proof
    assert proof.get("earlier_boundary_keys_not_graded_count") == 40, proof
    assert len(proof.get("earlier_boundary_keys_not_graded") or []) == 32, proof
    assert live.pg(f'SELECT count(*) FROM public."{dst}"')[0][0] == 41


def test_a_swap_renamed_key_is_read_by_its_own_source_type(route):
    """Source ``k INTERVAL`` lands in target ``d`` and text ``d`` in target ``k``.

    After ADD COLUMN DEFAULT the re-read tie peer (an earlier run's copy) is
    left out on both sides only when both sides spell its key alike: as an
    interval, the source column's type, not as the text column whose name it
    has on the destination (the re-read hands an interval over as text).
    """
    from services.column_transform_chain import compile_column_chains, split_column_transforms
    from services.shape_models import ShapeRecipe
    from src.transfer.models import TransferRequest

    src, dst = route
    live.pg(f'CREATE TABLE public."{src}" (k interval PRIMARY KEY, d varchar(20), name varchar(40), '
            "note varchar(40), updated_at timestamp NOT NULL)")
    for i in (1, 2, 3):
        live.pg(f'INSERT INTO public."{src}" VALUES (%s, %s, %s, %s, %s)',
                (f"{i} days", f"t{i}", f" N{i} ", f"n{i}", ts(i)))

    def req() -> Any:
        singles, chains = split_column_transforms({"name": ["trim", "lower"], "note": "upper"})
        cols = ["k", "d", "name", "note", "updated_at"]
        recipe, refusal = compile_column_chains(chains, cols)
        assert not refusal, refusal
        target = {"k": "d", "d": "k"}
        mappings = []
        for c in cols:
            m = {"source": c, "target": target.get(c, c), "approved": True, "confidence": 0.99}
            if c in singles:
                m.update(transform=singles[c], transform_override=True)
            mappings.append(m)
        return TransferRequest(
            source=live.ep_pg(src), destination=live.ep_pg(dst), mappings=mappings,
            sync_mode="incremental_append", validation_mode="strict", schema_policy="propagate_columns",
            shape_recipe=recipe, approved_shape_recipe_hash=ShapeRecipe.parse(recipe).recipe_hash,
            stream_contracts=[{"name": src, "cursor_field": "updated_at",
                               "cursor_semantics": "modification_timestamp",
                               "sync_mode": "incremental_append", "selected": True}],
        )

    first = _run(src, dst, req=req())
    assert first.success, first.error
    live.pg(f'ALTER TABLE public."{src}" ADD tier int DEFAULT 1')
    live.pg(f'INSERT INTO public."{src}" VALUES (%s, %s, %s, %s, %s, 7)', ("4 days", "t4", " N4 ", "n4", ts(4)))
    second = _run(src, dst, req=req())
    assert second.success, second.error
    proof = (second.reconciliation or {}).get("transform_applied") or {}
    assert proof.get("status") == "verified", proof
    assert proof.get("earlier_boundary_keys_not_graded_count") == 1, proof
    assert live.pg(f'SELECT count(*) FROM public."{dst}"')[0][0] == 4
