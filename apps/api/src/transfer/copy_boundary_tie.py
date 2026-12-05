"""The row path's tie-group rule (5c) on the incremental COPY route.

``services.copy_tie_check`` hands the staged tie group at the stored mark to
the check bound here for the run. A staged row whose key the destination
already holds at the mark lands only when a stored copy also holds its
values — the same value columns, gained-NULL rule and fingerprints as
``stream_boundary_keyed._keyed_landed``:

* a row no copy holds raises :class:`BoundaryRowChanged` before anything is
  committed (the apply's transaction rolls back);
* on a mark written before the ``boundary_columns`` record, a row equal to its
  copy only where that copy holds NULL is named ``unverified`` (MED-D);
* a check that cannot run declines COPY for this run, so the row path
  compares the tie group instead — never a silent pass.

The tie record goes on the run summary once the COPY returns, so Gate-8 and
the proof see the same record as on the row path.
"""

from __future__ import annotations

from typing import Any


class CopyTieCheck:
    """The check bound for one streaming run's COPY attempt."""

    def __init__(self, run: Any) -> None:
        from services.copy_tie_check import bind_tie_check

        self.run = run
        self.record: dict[str, Any] | None = None
        self._token = bind_tie_check(self.check)

    def reset(self) -> None:
        from services.copy_tie_check import reset_tie_check

        reset_tie_check(self._token)

    def note(self) -> None:
        """Put the tie record of a COPY that returned on the run summary."""
        from .stream_boundary_keyed import BOUNDARY_TIE_KEY

        summary = getattr(self.run.tally, "dest_summary", None)
        if self.record and isinstance(summary, dict):
            summary[BOUNDARY_TIE_KEY] = dict(self.record)

    def check(self, sql: Any) -> None:
        from services.copy_fast_path import FastPathUnavailable

        from .stream_boundary_keyed import BoundaryRowChanged

        try:
            self.record = _compare(self.run.cfg, sql)
        except BoundaryRowChanged:
            raise
        except Exception as exc:  # noqa: BLE001 - not measured here: the row path measures it
            raise FastPathUnavailable(
                "the tie group at the stored watermark could not be compared on the COPY route "
                f"({type(exc).__name__}); the row path compares it"
            ) from exc


def _compare(cfg: Any, sql: Any) -> dict[str, Any] | None:
    from services.value_serializer import key_identity_text

    from .stream import _source_name, resolve_dest_table

    from .stream_boundary_keyed import (
        BoundaryRowChanged,
        _changed_message,
        _key_token,
        boundary_cell,
        _same_copy,
        keyed_value_columns,
        seed_columns,
    )

    dialect = cfg.dest_bind_dialect or cfg.dest_type
    table = str(cfg.dest_table or resolve_dest_table(cfg.dest_type, cfg.destination, _source_name(cfg.source)))
    vcols, gained_cols = keyed_value_columns(
        cfg, list(sql.columns), [sql.key_col], sql.cursor_col, dialect, table=table
    )
    group = sql.group(vcols)
    if not group:
        return None
    # The key is typed too: Gate-8 re-reads these keys, and an untyped text
    # fingerprint folds 'c', 'c ' and ' c' into one key (round 9 MED-1).
    types = _carrier_types(cfg, table, list(dict.fromkeys([sql.cursor_col, sql.key_col, *vcols])))
    recorded = seed_columns(cfg) is not None
    gained = [c in gained_cols for c in vcols]
    exact = [False] * len(vcols)

    def cell(v: Any, c: str) -> str:
        return boundary_cell(v, c, dialect, types)

    def key_of(k: Any) -> dict[str, Any]:
        return {sql.key_col: key_identity_text(k)}  # exact: Gate-8 re-reads 'c ' by it

    unverified: list[dict[str, Any]] = []
    flagged = [k for k, copies, differs in group if copies and differs]
    if vcols and flagged:
        for staged, copies in sql.rows(flagged, vcols):
            stored: dict[Any, list[tuple]] = {}
            for r in copies:
                stored.setdefault(r[0], []).append(tuple((cell(v, c), v is None) for v, c in zip(r[1:], vcols)))
            for r in staged:
                peer = tuple(cell(v, c) for v, c in zip(r[1:], vcols))
                held = stored.get(r[0], [])
                if not any(_same_copy(st, peer, gained) for st in held):
                    raise BoundaryRowChanged(_changed_message(key_of(r[0]), sql.mark, sql.cursor_col))
                if not recorded and not any(_same_copy(st, peer, exact) for st in held):
                    unverified.append(key_of(r[0]))
    keys = [key_of(k) for k, _copies, _differs in group]
    record: dict[str, Any] = {
        "cursor_column": sql.cursor_col, "watermark": sql.mark, "types": types, "dialect": dialect, "mode": "keyed",
        "table": table, "key_columns": [sql.key_col], "match_columns": vcols,
        "gained_columns": gained_cols, "boundary_columns_recorded": recorded, "keys": keys,
        "pre_copies": {_key_token(key): copies for key, (_k, copies, _d) in zip(keys, group)},
        "write_path": "copy",
    }
    if unverified:
        record["unverified"] = {"count": len(unverified), "keys": unverified[:32]}
    return record


def _carrier_types(cfg: Any, table: str, columns: list[str]) -> dict[str, str]:
    """The destination's own column types: both sides of the compare live in them.

    Without a type a text cell is folded (trailing spaces dropped) and an edit
    there would pass; a column the catalog cannot type is not compared here.
    """
    from services.dest_physical_types import apply_physical_temporal_precision, physical_column_types

    physical = physical_column_types(cfg.dest_type, cfg.dest_cfg, table=table, columns=list(columns))
    types = apply_physical_temporal_precision(dict(physical or {}), cfg.dest_type, cfg.dest_cfg, table=table)
    by_lower = {str(k).lower(): v for k, v in types.items()}
    out = {c: by_lower.get(c.lower()) for c in columns}
    missing = [c for c, t in out.items() if not t]
    if missing:
        raise LookupError("no catalog type for " + ", ".join(missing))
    return {c: str(t) for c, t in out.items()}
