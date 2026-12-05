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
  says so;
* neither can a filter column the mapping rewrites — a transform, a code
  crosswalk, a type coercion or a locale parse (round 3: ``upper(city)`` with
  ``city in ('c1', ...)`` failed a correct overwrite). The filter is a source
  predicate; judging the rewritten destination cell with it is not a proof;
* each literal is compared as the source column's declared type the writer
  recorded (``dest_summary["source_filter_types"]``, F1), under the source
  engine's rules, so a timestamp carried as text is not compared as text;
* a violating row this run's evidence places — its keyed write witness, an
  empty destination before the run, the writer's ``written_ids`` or its
  buffered rows — is this run's and fails it; one nothing can place is said to
  be unattributed, never blamed on an earlier run.
"""

from __future__ import annotations

import re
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
                target = to_target.get(name)
                if not target:
                    unmapped.append(name)
                else:
                    out[key] = target
        return out

    renamed = _node(dict(spec or {}))
    return (None, sorted(set(unmapped))) if unmapped else (renamed, [])


def _copies(mappings: Iterable[Any], target_cols: Iterable[str]) -> list[tuple[str, str, Mapping[str, Any]]]:
    """``(source, target, mapping)`` for every mapping that lands in a destination column."""
    present = [str(c) for c in target_cols]
    out = []
    for m in mappings or []:
        if not isinstance(m, Mapping):
            continue
        source, target = str(m.get("source") or ""), str(m.get("target") or "")
        if source and target and target in present:
            out.append((source, target, m))
    if not out:
        # Identity copy with no mapping rows: the destination names are the source's.
        out = [(c, c, {}) for c in present]
    return out


def _source_column(name: str, sources: list[str], read_as: Mapping[str, str] | None) -> str:
    """The source column a filter on ``name`` judged, or "" when it cannot be named.

    ``read_as`` is what the run read (its ``source_filter_columns`` record, or
    the filter's rule over the columns of the rows it buffered). Without it
    only a copied source column of exactly that name is the one (round 6): a
    fold onto the copied ``code`` would judge a filter that read an uncopied
    ``"CODE"`` against the wrong column and fail a correct run.
    """
    if read_as and name in read_as:
        return str(read_as.get(name) or "")
    return name if name in sources else ""


def _resolve_filter_columns(
    spec: Any,
    mappings: Iterable[Any],
    target_cols: Iterable[str],
    column_types: Mapping[str, str] | None,
    *,
    read_as: Mapping[str, str] | None = None,
    run_locale: bool = False,
    source_columns: Iterable[str] | None = None,
) -> tuple[dict[str, str], list[str], list[str]]:
    """``(filter column -> destination column, not copied, every copy rewritten, unidentified)``.

    ``unidentified``: no read record names the column the filter read, and
    only a case-fold would match a copied source column.

    A filter column copied verbatim to some destination column is measured
    there, even when another mapping also writes a rewritten copy of it
    (``city -> city`` beside ``upper(city) -> city_up``). A mapping copies the
    source column its ``source`` reads by the filter's own rule over
    ``source_columns`` when the run named them (a MySQL mapping saved as
    ``CODE`` copies the DDL's ``code``; PostgreSQL's ``code`` never copies a
    twin ``"CODE"``), else the column it names exactly.
    """
    from services.row_filter import filter_columns, filter_read_column
    from services.row_filter_typed import lookup_type

    copies = _copies(mappings, target_cols)
    sources = sorted({src for src, _, _ in copies})
    names = [str(c) for c in source_columns or []]

    def _reads(src: str) -> str:
        return (filter_read_column(names, src) or src) if names else src

    to_target: dict[str, str] = {}
    not_copied: list[str] = []
    rewritten: list[str] = []
    unidentified: list[str] = []
    for name in dict.fromkeys(c for c in filter_columns(dict(spec or {})) if c):
        actual = _source_column(name, sources, read_as)
        mine = [(tgt, m) for src, tgt, m in copies if actual and _reads(src) == actual]
        if not mine:
            if not (read_as and name in read_as) and any(s.lower() == name.lower() for s in sources):
                unidentified.append(name)  # no read record, and only a case-fold would place it
            else:
                not_copied.append(name)
            continue
        declared = lookup_type(dict(column_types or {}), name)
        verbatim = [tgt for tgt, m in mine if not _rewrite_of(m, declared, run_locale)]
        if verbatim:
            to_target[name] = verbatim[0]
        else:
            rewritten.append(name)
    return to_target, sorted(not_copied), sorted(rewritten), sorted(unidentified)


_LOCALE_KEYS = ("locale", "date_locale", "number_locale", "date_format", "number_format")
_RECIPE_KEYS = ("transform_recipe", "recipe", "expression", "formula", "code_crosswalk", "crosswalk")
_LOCALE_PARSED = frozenset({"date", "timestamp", "timestamptz", "time", "numeric"})


def _family(ddl: Any) -> str | None:
    from services.row_filter_typed import column_family

    return column_family(str(ddl or "")) if ddl else None


#: Transforms that carry the value verbatim (``TRANSFORM_SEMANTICS``).
_VERBATIM = frozenset({"string", "varchar", "text"})
#: Type casts that keep the value when the source column already holds that
#: type: the plan puts ``datetime`` on a TIMESTAMP column, ``decimal`` on a
#: NUMERIC one. On any other source they parse, and may change, the value.
_CASTS = {
    "datetime": frozenset({"timestamp", "timestamptz"}),
    "date": frozenset({"date"}),
    "time": frozenset({"time"}),
    "decimal": frozenset({"numeric"}),
    "boolean": frozenset({"bool"}),
    "uuid": frozenset({"uuid"}),
}
_INTEGER_DDL = re.compile(r"^\s*(?:U?INT\d*|INTEGER|TINYINT|SMALLINT|MEDIUMINT|BIGINT|SMALLSERIAL|SERIAL\d*|BIGSERIAL)\b", re.I)


def _cast_keeps_value(transform: str, declared: str | None) -> bool:
    if transform in _VERBATIM:
        return True
    if transform == "integer":
        return bool(declared) and bool(_INTEGER_DDL.match(str(declared)))
    families = _CASTS.get(transform)
    return bool(families) and _family(declared) in families


def _rewrite_of(mapping: Mapping[str, Any], declared: str | None, run_locale: bool) -> str:
    """Why the destination cell of this mapping is not the source cell, or ``""``."""
    from services.verification_ladder import _IDENTITY_TRANSFORMS

    transform = str(mapping.get("transform") or "none").strip().lower()
    if transform not in _IDENTITY_TRANSFORMS and not _cast_keeps_value(transform, declared):
        return "transform"
    if any(mapping.get(k) for k in _RECIPE_KEYS):
        return "transform"
    if any(str(mapping.get(k) or "").strip() for k in _LOCALE_KEYS):
        return "locale"
    source = _family(mapping.get("source_type") or mapping.get("sourceType") or declared)
    target = _family(mapping.get("target_type") or mapping.get("inferredType"))
    if source and target and source != target and target != "text":
        # A text carrier keeps the value's spelling, and the typed comparison
        # parses it back; any other change of type rewrote the value.
        return "type_coercion"
    if run_locale and target in _LOCALE_PARSED and source in (None, "text"):
        return "locale"
    return ""


def rewritten_filter_columns(
    spec: Any,
    mappings: Iterable[Any],
    column_types: Mapping[str, str] | None = None,
    *,
    run_locale: bool = False,
) -> list[str]:
    """The filter's columns whose every copy the mapping rewrites."""
    targets = [str(m.get("target")) for m in mappings or [] if isinstance(m, Mapping) and m.get("target")]
    return _resolve_filter_columns(spec, mappings, targets, column_types, run_locale=run_locale)[2]


def _target_types(column_types: Mapping[str, str] | None, to_target: Mapping[str, str]) -> dict[str, str]:
    """The declared source types, keyed by the destination column each filter column is judged in."""
    from services.row_filter_typed import lookup_type

    out: dict[str, str] = {}
    for name, target in to_target.items():
        ddl = lookup_type(dict(column_types or {}), name)
        if ddl:
            out.setdefault(target, str(ddl))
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
    column_types: Mapping[str, str] | None = None,
    source_engine: str = "",
    run_locale: bool = False,
    read_as: Mapping[str, str] | None = None,
    source_columns: Iterable[str] | None = None,
) -> dict[str, Any]:
    """Count destination rows outside ``source_filter`` and who wrote them.

    ``written(row) -> bool | None`` says whether this run wrote that row (None:
    unknown); with ``overwrite`` every row is this run's. ``column_types`` are
    the source column types the writer compared the filter by; the filter is
    evaluated as the source evaluates it (``source_engine``).
    """
    from services.row_filter import apply_row_filter
    from services.row_filter_typed import FilterLiteralError

    target_cols = list(target_cols)
    mappings = list(mappings or [])
    to_target, unmapped, rewritten, unidentified = _resolve_filter_columns(
        source_filter, mappings, target_cols, column_types, read_as=read_as, run_locale=run_locale,
        source_columns=source_columns,
    )
    if unmapped:
        return {
            "measured": False,
            "reason": "filter_column_not_copied",
            "unmapped_columns": unmapped,
        }
    if unidentified:
        return {
            "measured": False,
            "reason": "filter_column_read_unknown",
            "unidentified_columns": unidentified,
        }
    if rewritten:
        return {
            "measured": False,
            "reason": "filter_column_rewritten",
            "rewritten_columns": rewritten,
        }
    spec, _ = rename_filter_columns(source_filter, to_target)
    rows = [r for r in target_rows or [] if isinstance(r, dict)]
    from services.filter_column_presence import source_engine as _driver

    try:
        kept = {id(r) for r in apply_row_filter(
            rows, spec, engine=_driver(source_engine or dest_engine) or None,
            column_types=_target_types(column_types, to_target) or None,
        )}
    except FilterLiteralError as exc:
        return {"measured": False, "reason": "filter_literal_not_comparable", "detail": str(exc)}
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
        "sample_keys_already_at_destination": [_key_of(r, key_cols) for r in before[:_SAMPLE]],
        "sample_keys_not_attributed": [_key_of(r, key_cols) for r in unknown[:_SAMPLE]],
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
        out["warnings"] = [*list(out.get("warnings") or []), (
            f"Destination rows were not checked against the row filter ({filter_text}): "
            f"{_not_measured_why(audit)}."
        )]
        return out
    leaked = int(audit.get("written_by_this_run") or 0)
    stale = int(audit.get("already_at_destination") or 0)
    unplaced = int(audit.get("not_attributed") or 0)
    if leaked:
        out["passed"] = False
        out = _lead(out, (
            f"This run wrote {leaked} row(s) its row filter ({filter_text}) excludes: "
            f"{_keys_text(audit['sample_keys_written_by_this_run'], leaked)}. The filter was not "
            "applied to them, so this run is not verified."
        ))
    if unplaced:
        out = _lead(out, (
            f"Finding: the destination holds {unplaced} row(s) outside this pipeline's row filter "
            f"({filter_text}) that could not be attributed to this run or an earlier run: "
            f"{_keys_text(audit.get('sample_keys_not_attributed') or [], unplaced)}. This run kept no "
            "record of the keys it wrote, so it cannot say whether it copied them. Remove them with "
            "one full_refresh_overwrite run, or delete them by hand, and watch the next run."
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


def _not_measured_why(audit: Mapping[str, Any]) -> str:
    reason = str(audit.get("reason") or "")
    if reason == "filter_column_not_copied":
        return f"filter column(s) {', '.join(audit.get('unmapped_columns') or [])} are not copied to the destination"
    if reason == "filter_column_read_unknown":
        return (
            f"this run did not record which source column filter column(s) "
            f"{', '.join(audit.get('unidentified_columns') or [])} read, and no copied column has "
            "exactly that name"
        )
    if reason == "filter_column_rewritten":
        return (
            f"the mapping rewrites filter column(s) {', '.join(audit.get('rewritten_columns') or [])} "
            "(a transform, type coercion or locale parse), so the destination value is not the "
            "value the filter judged"
        )
    if reason == "ladder_did_not_read_the_destination":
        return f"the verification ladder did not read the destination ({audit.get('ladder_exit') or 'declined'})"
    if reason == "ladder_stopped_after_reading_the_destination":
        return (
            "the verification ladder read the destination but stopped before the row-filter check "
            f"({audit.get('ladder_exit') or 'declined'})"
        )
    if reason == "filter_literal_not_comparable":
        return str(audit.get("detail") or "a literal is not a value of its column's type")
    return reason or "not measured"


#: Ladder exits that carry a failure of their own about the filtered rows: the
#: report already says what is wrong, and the ladder did read the destination.
_EXITS_WITH_OWN_VERDICT = frozenset({
    "source_filter_kept_rows_sql_does_not",
    "filtered_reread_disagrees_with_destination",
})
#: Ladder exits taken with the destination population in hand: the audit
#: measures it there (round 10: they said "did not read the destination").
#: ``filtered_reread_disagrees_with_destination`` is the incremental branch's
#: MED-2 exit: its failure then also names a row this run wrote outside the filter.
EXITS_MEASURED_AT_RETURN = frozenset({
    "source_population_exceeds_budget",
    "source_or_dest_population_empty",
    "filtered_reread_disagrees_with_destination",
})
#: Ladder exits taken after the destination was read but not measured there: a
#: shaped run's rows are not the values the filter judged.
_EXITS_AFTER_DEST_READ = frozenset({"shaped_run_pinned_recipe", *EXITS_MEASURED_AT_RETURN})


def note_not_run(report: dict[str, Any], dest_summary: Mapping[str, Any] | None, exit_reason: str) -> dict[str, Any]:
    """The report of a filtered run whose ladder returned before its row-filter check.

    The audit reads the ladder's destination population; without it nothing
    was checked, and the report says so instead of saying nothing — and says
    whether the ladder had read the destination (round 10). An exit that
    fails on the filtered rows itself is left as it is.
    """
    spec = (dest_summary or {}).get("source_filter")
    if not isinstance(spec, Mapping) or not spec or AUDIT_KEY in (report or {}):
        return report
    if exit_reason in _EXITS_WITH_OWN_VERDICT:
        return report
    reason = ("ladder_stopped_after_reading_the_destination" if exit_reason in _EXITS_AFTER_DEST_READ
              else "ladder_did_not_read_the_destination")
    audit = {"measured": False, "reason": reason, "ladder_exit": exit_reason}
    return attach(report, audit, filter_text=filter_text(spec))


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
    source_engine: str = "",
) -> dict[str, Any]:
    """The reconciliation report with this filtered run's destination audit attached."""
    summary = dest_summary or {}
    spec = summary.get("source_filter")
    if not isinstance(spec, Mapping) or not spec:
        return report
    from services.sync_cursor import is_overwrite_sync

    types = summary.get("source_filter_types")
    overwrite = is_overwrite_sync(sync_mode)
    written = _written_by_run(witness, records, key_cols, mappings, summary, target_rows)
    audit = measure(
        target_rows, source_filter=spec, mappings=mappings, target_cols=target_cols,
        key_cols=key_cols, overwrite=overwrite, written=written, dest_engine=dest_engine,
        column_types=types if isinstance(types, Mapping) else None, source_engine=source_engine,
        run_locale=bool(summary.get("source_filter_run_locale")),
        read_as=(read_as := _read_as(summary, spec, records)), source_columns=_source_names(summary, records),
    )
    try:
        from services.schedule_request_fields import source_filter_digest

        audit["filter_digest"] = source_filter_digest(spec)
    except Exception:  # noqa: BLE001 - the digest is informational
        pass
    out = attach(report, audit, filter_text=filter_text(spec))
    # A document source may lack a field everywhere (missing reads as NULL):
    # the filter ran, and the run says which field it never saw (round 6).
    from services.filter_column_presence import absent_field_warning

    absent = absent_field_warning(read_as, source_engine, filter_text(spec))
    if absent:
        out["warnings"] = [*list(out.get("warnings") or []), absent]
    return out


def _source_names(summary: Mapping[str, Any], records: list[dict] | None) -> list[str] | None:
    """The source's column names as this run read them: recorded by the page
    reader, else the keys of the source rows it buffered; None when unknown."""
    recorded = summary.get("source_filter_source_columns")
    if isinstance(recorded, (list, tuple)) and recorded:
        return [str(c) for c in recorded]
    names: dict[str, None] = {}
    for row in records or []:
        if isinstance(row, Mapping):
            names.update(dict.fromkeys(str(k) for k in row))
    return list(names) or None


def _read_as(summary: Mapping[str, Any], spec: Any, records: list[dict] | None) -> dict[str, str] | None:
    """``{filter column: the source column it read}``: as the run recorded it, else
    by the filter's own rule over the source columns of the rows this run buffered."""
    recorded = summary.get("source_filter_columns")
    if isinstance(recorded, Mapping):
        return {str(k): str(v or "") for k, v in recorded.items()}
    names = _source_names({}, records)
    if not names:
        return None
    from services.row_filter import filter_columns, filter_read_column

    return {c: filter_read_column(names, c) for c in filter_columns(dict(spec)) if c}


def _key_text(value: Any) -> str:
    """One spelling of a key cell for set membership (``7``, ``7.0`` and ``'7'`` agree)."""
    from decimal import Decimal, InvalidOperation

    text = str(value).strip()
    try:
        number = Decimal(text)
    except (InvalidOperation, ValueError):
        return text
    if not number.is_finite():
        return text
    return format(number.normalize(), "f") if number == number.to_integral_value() else str(number.normalize())


def _written_by_run(
    witness: Any,
    records: list[dict] | None,
    key_cols: list[str],
    mappings: Any = None,
    summary: Mapping[str, Any] | None = None,
    target_rows: list[dict] | None = None,
):
    """``row -> True/False/None`` from what this run wrote, or None when unknown.

    In order: the keyed write witness; an empty destination before the run
    (every row is this run's); the writer's ``written_ids`` (a key in it is
    this run's; a key outside it is an earlier run's only when the list
    covers every row written and every listed key is on the destination); the
    rows this run buffered.
    """
    from services.dest_precount import PRECOUNT_KEY

    summary = summary or {}
    if witness is not None and getattr(witness, "complete", False) and getattr(witness, "rows", None):
        encoder, cols = witness.encoder, list(witness.key_columns)

        def _by_witness(row: Mapping[str, Any]) -> bool | None:
            key = encoder.key_cells(row, cols)
            return None if key is None else key in witness.rows

        return _by_witness
    if summary.get(PRECOUNT_KEY) == 0:
        return lambda row: True
    ids = summary.get("written_ids")
    if len(key_cols) == 1 and isinstance(ids, list) and ids:
        col = key_cols[0]
        listed = {_key_text(x) for x in ids if x is not None}
        on_dest = {_key_text(r.get(col)) for r in target_rows or [] if isinstance(r, Mapping)}
        written = int(summary.get("rows_written") or 0)
        complete = written > 0 and len(listed) >= written and listed <= on_dest

        def _by_ids(row: Mapping[str, Any]) -> bool | None:
            if _key_text(row.get(col)) in listed:
                return True
            return False if complete else None

        return _by_ids
    buffered = [r for r in records or [] if isinstance(r, Mapping)]
    if buffered and key_cols:
        # Buffered rows are source rows: their keys carry the source names.
        to_source = {
            str(m.get("target")): str(m.get("source"))
            for m in mappings or []
            if isinstance(m, Mapping) and m.get("source") and m.get("target")
        }
        src_cols = [to_source.get(k, k) for k in key_cols]
        keys = {tuple(_key_text(r.get(k)) for k in src_cols) for r in buffered}
        return lambda row: tuple(_key_text(row.get(k)) for k in key_cols) in keys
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


__all__ = [
    "AUDIT_KEY", "EXITS_MEASURED_AT_RETURN", "attach", "audit_filtered_destination", "filter_text", "measure", "note_not_run",
    "rename_filter_columns", "rewritten_filter_columns",
]
