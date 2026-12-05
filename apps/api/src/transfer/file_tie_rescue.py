"""Round 11 item 2 — the rows a file's composite watermark holds at its own cursor value.

A file route bounds an incremental read by ``(cursor, key)``: a row past the
stored mark is new, a row before it landed on an earlier run. A row *at* the
mark's cursor value was judged by its key alone, and that judgement could not
be trusted:

* the stored tie part is spelled with its padding stripped (every mark the
  route ever wrote, and the format it keeps), so ``'c '`` against a stored
  ``'c'`` — or a new ``'c'`` against a landed ``' c'`` — compared equal and
  was held as landed;
* a row the file adds later at the same cursor value sorts by key, not by
  arrival: a new ``'b'`` below a stored ``'c'`` was held as landed too.

Each was never written and the run ended green ("partial" on a count that
never saw the row). The held rows — the peers at the mark's cursor value
only, a handful — are now looked up at the destination by their exact key:
the ones it holds stay held, the others are written. A destination that
cannot be asked stops the run (nothing is skipped and nothing duplicated on
a guess).
"""

from __future__ import annotations

from typing import Any, Callable

#: The most held keys one run names in its summary.
_NAMED = 20


def destination_tie_rescue(
    *,
    dest_type: str,
    dest_cfg: dict[str, Any],
    dest_table: str,
    dest_schema: str,
    mappings: list[dict[str, Any]] | None,
    dest_types: dict[str, str] | None,
    seen: dict[str, Any],
) -> Callable[[list[dict[str, Any]], str], list[dict[str, Any]]]:
    """``rescue(held, key_column)`` for :func:`services.sync_cursor.watermark_tie_rescue`.

    ``seen["watermark_tie"]`` counts what it found: held, landed, written.
    """
    from services.value_serializer import key_identity_text

    types = dict(dest_types or {})

    def target_of(col: str) -> str:
        hits = [m for m in mappings or [] if isinstance(m, dict) and str(m.get("source") or "") == col]
        hits = hits or [m for m in mappings or [] if isinstance(m, dict) and str(m.get("source") or "").lower() == col.lower()]
        return str(hits[0].get("target") or "") if len(hits) == 1 else ""

    def rescue(held: list[dict[str, Any]], key_column: str) -> list[dict[str, Any]]:
        tgt = target_of(key_column) or (key_column if not mappings else "")
        keys = [key_identity_text(r.get(key_column)) for r in held]
        if not tgt or any(k is None for k in keys):
            raise ValueError(_cannot_ask(len(held), "their key is not on the destination by name"))

        def cell(value: Any) -> str | None:
            if types.get(tgt):
                from .stream_boundary_keyed import boundary_cell

                return boundary_cell(value, tgt, dest_type, types)
            return key_identity_text(value)

        from services.target_sample import read_target_sample

        wanted = list(dict.fromkeys(keys))
        try:
            rows = read_target_sample(
                dest_type, dest_cfg, schema=dest_schema, table_name=dest_table, columns=[tgt],
                limit=max(10_000, 20 * len(wanted)), sort_key=tgt, key_values=wanted,
            )
        except Exception as exc:  # noqa: BLE001 - cannot tell: stop, never guess
            raise ValueError(_cannot_ask(len(held), type(exc).__name__)) from exc
        have = {cell(r.get(tgt)) for r in rows if isinstance(r, dict)}
        out = [r for r, k in zip(held, keys) if cell(k) not in have]
        tie = seen.setdefault("watermark_tie", {"held": 0, "landed": 0, "written": 0, "written_keys": []})
        tie["held"] += len(held)
        tie["landed"] += len(held) - len(out)
        tie["written"] += len(out)
        tie["written_keys"] = (tie["written_keys"] + [key_identity_text(r.get(key_column)) for r in out])[:_NAMED]
        written.update(key_identity_text(r.get(key_column)) for r in out)
        return out

    written: set[str | None] = set()
    rescue.written = written  # type: ignore[attr-defined]
    return rescue


def replay_tie_rescue(rescue: Any) -> Any:
    """The same answer again, without asking: a second parse of the file (its
    digest, its reconcile sample) keeps exactly the held rows this run wrote —
    asking the destination after the write would find them landed."""
    if rescue is None:
        return None
    from services.value_serializer import key_identity_text

    written = getattr(rescue, "written", set())
    return lambda held, key: [r for r in held if key_identity_text(r.get(key)) in written]


def _cannot_ask(n: int, why: str) -> str:
    return (
        f"{n} row(s) sit at the stored watermark's own cursor value, and whether they already landed "
        f"could not be asked of the destination ({why}). The run stops rather than skip or duplicate them."
    )
