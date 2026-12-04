"""Destination rows outside a filtered run's row filter (DW-D442 review, MED 3).

A filtered run is proven on the rows it read: the ladder re-reads the source
through the same filter (``proof_source_reader.filtered_source_reread``). That says
nothing about rows already at the destination. On upsert, append and
incremental modes an earlier run may have written rows the filter now keeps
out — a pipeline saved before filters were kept, or a filter narrowed since —
and on those modes the column-aggregate layer is skipped
(``dest_population_is_not_this_batch``), so the run read "Row fidelity
verified" over a destination still holding them.

After the ladder has read the destination population (inside its own row
budget, no extra read) this module applies the run's filter to it with
:func:`services.row_filter.apply_row_filter` — the predicate the read applied —
renamed through the mappings to destination column names:

* a violating row this run wrote (every row of an overwrite; a written key on a
  keyed write) fails the run: the filter was not applied;
* any other violating row was there before this run: the run stays green and
  carries a finding with the count, sample keys and the remedy, ahead of the
  fidelity sentence, so it is never a plain "Row fidelity verified";
* a filter column the mappings do not copy cannot be measured, and the report
  says so.
"""

from __future__ import annotations

from typing import Any, Iterable, Mapping

#: Report key carrying the measurement.
AUDIT_KEY = "source_filter_audit"
_SAMPLE = 5


def rename_filter_columns(spec: Any, to_target: Mapping[str, str]) -> tuple[dict[str, Any] | None, list[str]]:
    """``spec`` with source column names replaced by destination names.

    Returns ``(None, unmapped)`` when a filter column is not copied to the
    destination.
    """
    unmapped: list[str] = []

    def _node(node: Any) -> Any:
        if not isinstance(node, Mapping):
            return node
        for joiner in ("and", "or"):
            if isinstance(node.get(joiner), list):
                return {**node, joiner: [_node(child) for child in node[joiner]]}
        out = dict(node)
        for key in ("column", "field"):
            if key in out:
                name = str(out[key])
                target = to_target.get(name) or to_target.get(name.lower())
                if not target:
                    unmapped.append(name)
                else:
                    out[key] = target
        return out

    renamed = _node(dict(spec or {}))
    return (None, sorted(set(unmapped))) if unmapped else (renamed, [])


def _target_names(mappings: Iterable[Any], target_cols: Iterable[str]) -> dict[str, str]:
    present = {str(c) for c in target_cols}
    out: dict[str, str] = {}
    for m in mappings or []:
        if not isinstance(m, Mapping):
            continue
        source, target = str(m.get("source") or ""), str(m.get("target") or "")
        if source and target and target in present:
            out.setdefault(source, target)
            out.setdefault(source.lower(), target)
    if not out:
        # Identity copy with no mapping rows: the destination names are the source's.
        out = {c: c for c in present} | {c.lower(): c for c in present}
    return out


def _key_of(row: Mapping[str, Any], key_cols: list[str]) -> dict[str, Any]:
    return {k: row.get(k) for k in key_cols}


def measure(
    target_rows: list[dict[str, Any]],
    *,
    source_filter: Any,
    mappings: Iterable[Any],
    target_cols: Iterable[str],
    key_cols: list[str],
    overwrite: bool,
    written: Any = None,
    dest_engine: str = "",
) -> dict[str, Any]:
    """Count destination rows outside ``source_filter`` and who wrote them.

    ``written(row) -> bool | None`` says whether this run wrote that row (None:
    unknown); with ``overwrite`` every row is this run's.
    """
    from services.row_filter import apply_row_filter

    target_cols = list(target_cols)
    spec, unmapped = rename_filter_columns(source_filter, _target_names(mappings, target_cols))
    if spec is None:
        return {
            "measured": False,
            "reason": "filter_column_not_copied",
            "unmapped_columns": unmapped,
        }
    rows = [r for r in target_rows or [] if isinstance(r, dict)]
    kept = {id(r) for r in apply_row_filter(rows, spec, engine=dest_engine or None)}
    outside = [r for r in rows if id(r) not in kept]
    by_run: list[dict] = []
    before: list[dict] = []
    unknown: list[dict] = []
    for row in outside:
        verdict = True if overwrite else (written(row) if written is not None else None)
        (by_run if verdict is True else before if verdict is False else unknown).append(row)
    return {
        "measured": True,
        "rows_checked": len(rows),
        "rows_outside_filter": len(outside),
        "written_by_this_run": len(by_run),
        "already_at_destination": len(before),
        "not_attributed": len(unknown),
        "sample_keys_written_by_this_run": [_key_of(r, key_cols) for r in by_run[:_SAMPLE]],
        "sample_keys_already_at_destination": [_key_of(r, key_cols) for r in (before + unknown)[:_SAMPLE]],
    }


def _keys_text(keys: list[dict], total: int) -> str:
    shown = ", ".join("(" + ", ".join(f"{k}={v!r}" for k, v in key.items()) + ")" for key in keys)
    more = total - len(keys)
    return (shown + (f" and {more} more" if more > 0 else "")) if shown else ""


def _lead(out: dict[str, Any], sentence: str) -> dict[str, Any]:
    out["warnings"] = [*list(out.get("warnings") or []), sentence]
    base = str(out.get("message") or "").strip()
    if sentence not in base:
        out["message"] = f"{sentence} — {base}" if base else sentence
    return out


def attach(report: dict[str, Any], audit: dict[str, Any], *, filter_text: str) -> dict[str, Any]:
    """Put the measurement on the reconciliation report: fail, finding, or note."""
    out = dict(report or {})
    out[AUDIT_KEY] = audit
    if not audit.get("measured"):
        cols = ", ".join(audit.get("unmapped_columns") or [])
        out["warnings"] = [*list(out.get("warnings") or []), (
            f"Destination rows were not checked against the row filter ({filter_text}): "
            f"filter column(s) {cols} are not copied to the destination."
        )]
        return out
    leaked = int(audit.get("written_by_this_run") or 0)
    stale = int(audit.get("already_at_destination") or 0) + int(audit.get("not_attributed") or 0)
    if leaked:
        out["passed"] = False
        out = _lead(out, (
            f"This run wrote {leaked} row(s) its row filter ({filter_text}) excludes: "
            f"{_keys_text(audit['sample_keys_written_by_this_run'], leaked)}. The filter was not "
            "applied to them, so this run is not verified."
        ))
    if stale:
        out = _lead(out, (
            f"Finding: the destination holds {stale} row(s) outside this pipeline's row filter "
            f"({filter_text}), which this run's filtered read did not select: "
            f"{_keys_text(audit['sample_keys_already_at_destination'], stale)}. An earlier run "
            "copied them (before the filter was set or narrowed); this mode never deletes. "
            "Remove them with one full_refresh_overwrite run, or delete them by hand."
        ))
    return out


def audit_filtered_destination(
    report: dict[str, Any],
    *,
    dest_summary: Mapping[str, Any] | None,
    target_rows: list[dict[str, Any]],
    mappings: list[dict],
    target_cols: list[str],
    key_cols: list[str],
    sync_mode: str,
    dest_engine: str,
    witness: Any = None,
    records: list[dict] | None = None,
) -> dict[str, Any]:
    """The reconciliation report with this filtered run's destination audit attached."""
    spec = (dest_summary or {}).get("source_filter")
    if not isinstance(spec, Mapping) or not spec:
        return report
    from services.sync_cursor import is_overwrite_sync

    overwrite = is_overwrite_sync(sync_mode)
    written = _written_by_run(witness, records, key_cols)
    audit = measure(
        target_rows, source_filter=spec, mappings=mappings, target_cols=target_cols,
        key_cols=key_cols, overwrite=overwrite, written=written, dest_engine=dest_engine,
    )
    try:
        from services.schedule_request_fields import source_filter_digest

        audit["filter_digest"] = source_filter_digest(spec)
    except Exception:  # noqa: BLE001 - the digest is informational
        pass
    return attach(report, audit, filter_text=filter_text(spec))


def _written_by_run(witness: Any, records: list[dict] | None, key_cols: list[str]):
    """``row -> True/False`` from what this run wrote, or None when unknown."""
    if witness is not None and getattr(witness, "complete", False) and getattr(witness, "rows", None):
        encoder, cols = witness.encoder, list(witness.key_columns)

        def _by_witness(row: Mapping[str, Any]) -> bool | None:
            key = encoder.key_cells(row, cols)
            return None if key is None else key in witness.rows

        return _by_witness
    buffered = [r for r in records or [] if isinstance(r, Mapping)]
    if buffered and key_cols:
        keys = {tuple(str(r.get(k)) for k in key_cols) for r in buffered}
        return lambda row: tuple(str(row.get(k)) for k in key_cols) in keys
    return None


def filter_text(spec: Mapping[str, Any]) -> str:
    def _node(node: Any) -> str:
        if not isinstance(node, Mapping):
            return "?"
        for joiner in ("and", "or"):
            if isinstance(node.get(joiner), list):
                return "(" + f" {joiner} ".join(_node(c) for c in node[joiner]) + ")"
        col = node.get("column", node.get("field", "?"))
        op = node.get("op", node.get("operator", "eq"))
        return f"{col} {op} {node.get('value')!r}" if "value" in node else f"{col} {op}"

    return _node(spec)


__all__ = ["AUDIT_KEY", "attach", "audit_filtered_destination", "filter_text", "measure", "rename_filter_columns"]
