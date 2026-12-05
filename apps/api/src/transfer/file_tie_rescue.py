"""A file route's rows at its stored watermark's own cursor value (rounds 11, 12).

The file route bounds an incremental read by ``(cursor, key)`` after the
parse; the rows *at* the stored mark's cursor value are judged by
:class:`services.watermark_tie_keys.TieJudge` — by the exact key tuples the
watermark record keeps. Where it keeps none (a bookmark written before them,
or more rows there than it keeps by key) the destination is asked, as the
database route's append boundary asks it (``stream_boundary_read``): every
stored row at the mark's cursor instant, at the destination's own precision,
matched on the whole key — a NULL part included — so a composite peer, an
edit moved onto that instant and a NULL key are each found or not found,
never guessed. Round 11 asked by the first key column alone, so ``(c, 2)``
next to a landed ``(c, 1)`` was held, an edit moved onto the instant was held
as the old version, and a NULL key stopped every later run.

A destination read that fails stops the run (nothing skipped, nothing
duplicated on a guess); so does a destination that cannot be asked at all
(the cursor or a key column is not written to it).
"""

from __future__ import annotations

from typing import Any

from services.watermark_tie_keys import TieJudge, cursor_part


def destination_tie_judge(
    *,
    dest_type: str,
    dest_cfg: dict[str, Any],
    dest_table: str,
    mappings: list[dict[str, Any]] | None,
    dest_types: dict[str, str] | None,
    seen: dict[str, Any],
    cursor_key: str,
    key_columns: list[str],
    cursor_column: str,
) -> TieJudge | None:
    """The file route's :class:`TieJudge`; None when the route declares no key."""
    keys = [c for c in key_columns if c]
    if not keys or not cursor_column:
        return None
    types = dict(dest_types or {})

    def target_of(col: str) -> str:
        if not mappings:
            return col
        hits = [m for m in mappings if isinstance(m, dict) and str(m.get("source") or "") == col]
        hits = hits or [m for m in mappings if isinstance(m, dict) and str(m.get("source") or "").lower() == col.lower()]
        return str(hits[0].get("target") or "") if len(hits) == 1 else ""

    at_instant: dict[str, set[str]] = {}

    def ask(rows: list[dict[str, Any]], watermark: Any) -> list[int]:
        from services.value_serializer import key_identity_text

        from .stream_boundary_keyed import _fp

        targets = [target_of(c) for c in keys]
        cursor_target = target_of(cursor_column)
        if not cursor_target or not all(targets):
            raise ValueError(_cannot_ask(len(rows), "the cursor or a key column is not written to the destination"))
        seed = cursor_part(watermark)
        if seed not in at_instant:
            at_instant[seed] = _stored_keys(dest_type, dest_cfg, dest_table, cursor_target, targets, seed, types, len(rows))
        have = at_instant[seed]
        return [
            i for i, r in enumerate(rows)
            if _fp(tuple(key_identity_text(r.get(c)) for c in keys), targets, dest_type, types) not in have
        ]

    return TieJudge(columns=keys, cursor_key=cursor_key, ask=ask, seen=seen)


def _stored_keys(
    dest_type: str, dest_cfg: dict[str, Any], table: str, cursor_target: str, targets: list[str],
    seed: str, types: dict[str, str], n: int,
) -> set[str]:
    """Key fingerprints of every destination row stored at the cursor instant ``seed``."""
    from .stream_boundary_keyed import _fp
    from .stream_boundary_read import BoundaryStructural, live_columns, read_candidates

    try:
        live = live_columns(dialect=dest_type, dest_cfg=dest_cfg, table=table)
        missing = [c for c in targets if live is not None and c.lower() not in live]
        if missing:
            raise BoundaryStructural("the destination table has no column " + ", ".join(missing))
        return {
            _fp(tuple(r.get(c.lower()) for c in targets), targets, dest_type, types)
            for r in read_candidates(
                dialect=dest_type, dest_cfg=dest_cfg, table=table, cursor_col=cursor_target, watermark=seed,
                key_cols=targets, keys=None, columns=[cursor_target, *targets],
                ddl=str(types.get(cursor_target) or ""),
            )
        }
    except BoundaryStructural as exc:
        raise ValueError(_cannot_ask(n, str(exc))) from exc
    except Exception as exc:  # noqa: BLE001 - cannot tell: stop, never guess
        raise ValueError(_cannot_ask(n, f"the destination read failed: {type(exc).__name__}")) from exc


def replay_tie_rescue(judge: Any) -> Any:
    """The same answer again, without asking: a second parse of the file (its
    digest, its reconcile sample) keeps exactly the rows this run wrote —
    asking the destination after the write would find them landed."""
    return None if judge is None else judge.replay()


def _cannot_ask(n: int, why: str) -> str:
    return (
        f"{n} row(s) sit at the stored watermark's own cursor value, and whether they already landed "
        f"could not be asked of the destination ({why}). The run stops rather than skip or duplicate them."
    )
