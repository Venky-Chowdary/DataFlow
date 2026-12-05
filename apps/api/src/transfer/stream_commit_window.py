"""Commit-safe window of a streaming incremental run (audit C1).

The decision lives in :mod:`services.commit_safe_window`. This module binds it
to one run: it plans the window once (before anything is read), attaches it to
the read scope, de-duplicates the rows the window re-reads against the
destination's pre-run state, and persists the watermark so that it never moves
backwards and carries the commit-order bound only once the rows are at rest.
"""

from __future__ import annotations

from collections import Counter

import dataclasses
import logging
from typing import Any

from services.commit_safe_window import (
    EVIDENCE_KEY,
    HORIZON_KEY,
    STRATEGY_PG,
    STRATEGY_SERIAL,
    CommitSafeWindow,
    capture_pg_bound,
    commit_safety_strategy,
    pg_relation_kind,
    plan_commit_safe_window,
    probe_pg_late_rows,
    sqlite_cursor_database_assigned,
    unplanned_window,
)
from services.keyset_pagination import header_column_index

logger = logging.getLogger(__name__)

DISABLE_ENV = "DATAFLOW_COMMIT_SAFE_WINDOW"
_LOOKUP_CHUNK = 500


def _enabled() -> bool:
    from services.brand_env import getenv_brand_bool

    return getenv_brand_bool(DISABLE_ENV, True)


def _cursor_type(cfg: Any, scope: Any, catalog_types: dict[str, Any] | None) -> str:
    col = cfg.cursor_source_col
    return str(
        (cfg.schema or {}).get(col)
        or (catalog_types or {}).get(col)
        or getattr(scope, "watermark_cursor_type", "")
        or ""
    )


def route_replay_key(cfg: Any, catalog: tuple | None) -> tuple[tuple[str, ...], bool]:
    """Source columns a re-read row is recognised by, and whether they are a whole key.

    An upsert collapses on its key. An append needs the row's own identity:
    the declared key, the catalog primary key or non-null unique key the
    cursor's tie-break comes from, the engine's intrinsic row id, or the cursor
    itself when the catalog proves it unique. Always the *whole* key: two rows
    of a composite key can share the cursor value and the first key column
    (audit review C1), and only the full tuple tells them apart.

    ``complete`` is False when the columns are not proven to be a unique key
    (a tie-break with no key evidence). Such a key may still look rows up, but
    it cannot prove a row delivered: every row the source reports behind the
    watermark then counts as undelivered, so the route re-reads, never skips.
    """
    from services.keyset_pagination import (
        cursor_unique_evidence,
        intrinsic_tiebreak_column,
        safe_keyset_unique_columns,
    )
    from services.sync_cursor import requires_upsert

    cursor = str(cfg.cursor_source_col or "")
    declared = tuple(str(c) for c in (cfg.pk_source_cols or []) if c)
    if requires_upsert(cfg.effective_sync):
        return (declared, True) if declared and cfg.pk_target_cols else ((), False)
    if declared:
        return declared, True
    _types, nullable, keys = catalog or ({}, {}, {})
    keys = keys or {}
    catalog_pk = tuple(str(c) for c in (keys.get("primary_key_columns") or []) if c)
    tie = str(getattr(cfg, "cursor_pk_source", "") or "")
    if tie:
        if tie in catalog_pk:
            return catalog_pk, True
        for uk in keys.get("unique_keys") or []:
            cols = list((uk.get("columns") if isinstance(uk, dict) else uk) or [])
            if tie in cols and safe_keyset_unique_columns([uk], cols, nullable or {}) == cols:
                return tuple(str(c) for c in cols), True
        if intrinsic_tiebreak_column(str(getattr(cfg, "src_read_type", "") or ""), cursor) == tie:
            return (tie,), True
        return (tie,), False
    if cursor_unique_evidence(
        cursor,
        primary_key_columns=list(catalog_pk),
        unique_keys=list(keys.get("unique_keys") or []),
        nullable=nullable or {},
    ):
        return (cursor,), True
    return (), False


def route_replay_identity(cfg: Any, catalog: tuple | None) -> str:
    """The key column re-read rows are looked up by at the destination, or ``""``.

    One column of :func:`route_replay_key` — the cursor's tie-break when it is
    part of the key, else the first key column that is not the cursor, so a
    coarse cursor does not fetch every row of its value. Matching always uses
    the whole key.
    """
    key, _complete = route_replay_key(cfg, catalog)
    if not key:
        return ""
    tie = str(getattr(cfg, "cursor_pk_source", "") or "")
    if tie in key:
        return tie
    return next((c for c in key if c != cfg.cursor_source_col), key[0])


def bind_commit_window(run: Any, scope: Any, catalog: tuple | None, contract: Any, table: str) -> Any:
    """Plan this run's window once and return the scope that reads through it."""
    cfg = run.cfg
    cfg.route_watermark = scope.watermark
    cfg.route_boundary_columns = dict(getattr(scope, "boundary_columns", None) or {})
    cfg.route_watermark_metadata = _stored_metadata(str(getattr(scope, "cursor_key", "") or ""))
    cfg.route_quarantine_previous = (
        list(getattr(scope, "quarantined_keys", None) or []),
        bool(getattr(scope, "quarantined_keys_complete", True)),
    )
    if table and not getattr(cfg, "text_cursor_judged", False):
        cfg.text_cursor_judged = True
        refuse_unorderable_text_cursor(cfg, scope, catalog, table)
    if getattr(cfg, "census_plan", None) is None:
        from services.incremental_census import census_schedule

        every = int(getattr(contract, "key_census_every", 0) or 0)
        cfg.census_plan = (every, *census_schedule(every, scope.runs_since_key_census))
    window = getattr(cfg, "commit_window", None)
    if window is None and _enabled() and table and scope.cursor_key:
        try:
            window = _plan(cfg, scope, catalog, contract, table)
        except Exception as exc:  # noqa: BLE001 — never weaker than the read it replaces
            logger.warning("commit-safe window unavailable (%s): reading from the watermark", exc)
            # Read from the watermark as before, and say so on the report.
            window = unplanned_window(scope.watermark, scope.commit_horizon, exc)
        cfg.commit_window = window
    cfg.replay_through = window.replay_through if window is not None else ""
    if window is None:
        return scope
    return dataclasses.replace(scope, commit_safe=window)


def refuse_unorderable_text_cursor(cfg: Any, scope: Any, catalog: tuple | None, table: str) -> None:
    """Refuse a text cursor the source orders differently from the sync (audit C3/H4b).

    The source orders a text column as text. Numbers of more than one width and
    timestamps in more than one offset sort differently as text, so rows land
    on the wrong side of the watermark and are skipped while the run reports
    success. Judged on the live source before anything is read or written; a
    source that cannot be probed is read as before.
    """
    from connectors.cursor_bind import declared_type_is_zone_bearing
    from services.cursor_order import probe_text_cursor

    # The sync's type for the column is inferred (ISO-looking text infers as a
    # timestamp, here and in the canonical catalog types); the source's
    # ordering is not. So every SQL source is asked: the probe reads the
    # column's own declared type and judges only a text column (SQLite: every
    # column, since it compares stored text as text whatever it is declared).
    typed = _cursor_type(cfg, scope, (catalog or ({},))[0])
    try:
        from services.null_cursor_probe import _resolve_source_cfg
        from services.source_duplicate_probe import is_sqlish_source

        src_cfg, db_type = _resolve_source_cfg("", dict(cfg.src_cfg or {}), None)
        mongo_reason = ""
        if src_cfg and str(db_type or "").lower() in {"mongodb", "mongo"}:
            # C6: a MongoDB string field is ordered as text too.
            from services.mongo_cursor_order import probe_mongo_text_cursor

            mongo_reason = probe_mongo_text_cursor(src_cfg, table, cfg.cursor_source_col)
    except Exception as exc:  # noqa: BLE001 — unmeasured, not refused
        logger.warning("text cursor ordering probe skipped: %s", exc)
        return
    if mongo_reason:
        raise ValueError(mongo_reason)
    if str(db_type or "").lower() in {"mongodb", "mongo"}:
        return
    try:
        if not src_cfg or not is_sqlish_source(db_type):
            return
        # The every-row scan runs on the route's first run, then only when
        # the table's size moves materially or on the interval (review M5).
        check = dict(getattr(scope, "text_shape_check", None) or {})
        reason = probe_text_cursor(
            src_cfg, table, cfg.cursor_source_col,
            utc_watermark=declared_type_is_zone_bearing(typed),
            shape_check=check,
        )
        cfg.text_shape_check_changed = check != dict(getattr(scope, "text_shape_check", None) or {})
        cfg.text_shape_check = check
    except Exception as exc:  # noqa: BLE001 — unmeasured, not refused
        logger.warning("text cursor ordering probe skipped: %s", exc)
        return
    if reason:
        raise ValueError(reason)


def route_commit_safety_source(cfg: Any) -> str:
    """The source id this run's window is judged by: the product, where it is
    judged as the driver the run reads with, else that driver (review Low).

    A PostgreSQL-compatible product whose ``xmin`` is not PostgreSQL's
    (CockroachDB, YugabyteDB) keeps its id, so it takes the re-read window as
    preflight said, though the PostgreSQL driver reads it.
    """
    from services.commit_safe_window import XMIN_UNPROVEN_PRODUCTS

    driver = str(getattr(cfg, "src_read_type", "") or "")
    product = str(getattr(getattr(cfg, "source", None), "format", "") or "").strip().lower()
    if product and (
        product in XMIN_UNPROVEN_PRODUCTS
        or commit_safety_strategy(product) == commit_safety_strategy(driver)
    ):
        return product
    return driver


def _plan(cfg: Any, scope: Any, catalog: tuple | None, contract: Any, table: str) -> CommitSafeWindow | None:
    cursor_type = _cursor_type(cfg, scope, (catalog or ({},))[0])
    identity = route_replay_identity(cfg, catalog)
    cfg.replay_identity = identity
    cfg.replay_key, cfg.replay_key_complete = route_replay_key(cfg, catalog)
    src_cfg = cfg.src_cfg
    schema = str(src_cfg.get("schema") or "public")
    source = route_commit_safety_source(cfg)
    strategy = commit_safety_strategy(source)
    is_pg = strategy == STRATEGY_PG
    from services.type_system import destination_is_file_export

    if destination_is_file_export(cfg.dest_type) or str(
        getattr(cfg.destination, "kind", "") or ""
    ).lower() == "file_export":
        # An exported file cannot be looked up for a re-read row, whatever key
        # the stream declares: no window, and the run says so (review M4).
        from services.commit_safe_routes import unwindowed_evidence

        return _unguarded_window(scope, unwindowed_evidence("file-export destination")["reason"])
    return plan_commit_safe_window(
        relation_kind=pg_relation_kind(src_cfg, schema, table) if is_pg else None,
        cursor_database_assigned=(
            sqlite_cursor_database_assigned(src_cfg, table, cfg.cursor_source_col)
            if strategy == STRATEGY_SERIAL
            else None
        ),
        source_type=source,
        sync_mode=cfg.effective_sync,
        cursor_column=cfg.cursor_source_col,
        cursor_type=cursor_type,
        stored_watermark=scope.watermark,
        metadata={HORIZON_KEY: dict(scope.commit_horizon or {})},
        can_replay=bool(identity),
        contract=contract.overlap_declaration() if contract is not None else {},
        capture_bound=(lambda: capture_pg_bound(src_cfg)) if is_pg else None,
        probe_late=(lambda **kw: _probe_undelivered(cfg, schema, table, **kw))
        if is_pg
        else None,
    )


def _unguarded_window(scope: Any, reason: str) -> CommitSafeWindow:
    from services.commit_safe_window import GUARANTEE_NONE, STRATEGY_NONE

    return CommitSafeWindow(
        strategy=STRATEGY_NONE,
        stored_watermark=scope.watermark,
        seed=scope.watermark,
        guarantee=GUARANTEE_NONE,
        reason=reason,
        census_recommended=True,
    )


def _probe_undelivered(cfg: Any, schema: str, table: str, **kw: Any) -> Any:
    """Rows changed or committed behind the watermark that the destination lacks.

    The source reports every row behind the watermark written since the stored
    bound — late commits, and rows merely edited in place. The second kind is
    already at the destination under the same cursor value and the same whole
    key, and re-reading from it would re-read everything after it. So the
    reported rows are checked at the destination page by page, in cursor
    order, and the first one it lacks seeds the re-read. Unchecked (the
    destination unreadable, or no whole unique key to prove a row delivered)
    they all count, which is the safe side.
    """
    key = tuple(getattr(cfg, "replay_key", ()) or ())
    complete = bool(getattr(cfg, "replay_key_complete", False))
    return probe_pg_late_rows(
        cfg.src_cfg, schema=schema, table=table, cursor_column=cfg.cursor_source_col,
        identity_columns=key if complete else (),
        undelivered=(lambda page: _not_at_destination(cfg, table, key, page)) if complete else None,
        **kw,
    )


def _not_at_destination(
    cfg: Any, table: str, key: tuple[str, ...], candidates: list[tuple[str, tuple[str, ...]]]
) -> list[tuple[str, tuple[str, ...]]]:
    """``candidates`` (cursor, whole key) with no such row version at the destination."""
    from services.sync_cursor import compare_cursor_values
    from services.target_sample import read_target_sample
    from services.value_serializer import present_cell_text

    from .adapters import resolve_dest_table

    dest_key = _key_text_for(getattr(cfg, "dest_bind_dialect", None) or cfg.dest_type)
    candidates = [(c, tuple(dest_key(p) for p in k)) for c, k in candidates]
    cursor_dest = _map_target(cfg.cursor_source_col, cfg.mappings)
    key_dest = [_map_target(k, cfg.mappings) for k in key]
    lookup = str(getattr(cfg, "replay_identity", "") or "") or key[0]
    at = key.index(lookup) if lookup in key else 0
    dest_table = resolve_dest_table(cfg.dest_type, cfg.destination, table)
    held: dict[tuple[str, ...], list[str]] = {}
    lookups = list(dict.fromkeys(k[at] for _c, k in candidates))
    for start in range(0, len(lookups), _LOOKUP_CHUNK):
        chunk = lookups[start : start + _LOOKUP_CHUNK]
        for row in read_target_sample(
            getattr(cfg, "dest_bind_dialect", None) or cfg.dest_type,
            cfg.dest_cfg,
            schema=str(cfg.dest_cfg.get("schema") or "public"),
            table_name=dest_table,
            columns=list(dict.fromkeys([*key_dest, cursor_dest])),
            limit=max(10_000, 20 * len(chunk)),
            sort_key=key_dest[at],
            key_values=chunk,
        ) or []:
            low = {str(k).lower(): v for k, v in row.items()}
            ident = tuple(dest_key(low.get(c.lower())) for c in key_dest)
            mark = present_cell_text(low.get(cursor_dest.lower()))
            if mark is not None and all(p is not None for p in ident):
                held.setdefault(ident, []).append(mark)
    return [
        (cursor, ident)
        for cursor, ident in candidates
        if not any(compare_cursor_values(cursor, mark) == 0 for mark in held.get(tuple(ident), []))
    ]


def _key_text_for(dialect: Any) -> Any:
    """A key cell's exact text for a destination lookup (only NULL is no key).

    Oracle stores ``''`` as NULL, so there a blank key is no key, as for the
    tie-group lookup (``stream_boundary_keyed.source_key_texts``).
    """
    from services.value_serializer import SQL_NULL_SENTINEL, key_identity_text

    from .engine_family import is_oracle_family

    nulls = (None, SQL_NULL_SENTINEL, "") if is_oracle_family(dialect) else (None, SQL_NULL_SENTINEL)

    def text(value: Any) -> str | None:
        out = key_identity_text(value)
        return None if out in nulls else out

    return text


def copy_declined_for_replay(cfg: Any) -> bool:
    """A run that re-reads behind the watermark needs a path that recognises re-reads.

    The row path does (:func:`replay_rows_already_landed`), and so does the
    identity incremental COPY of the SQL core, which prunes its staging table
    (``copy_incremental.prune_replayed_staging``). Any other engine-side copy
    is declined for such a run: it would deliver the re-read rows again.
    """
    from services.copy_incremental import identity_incremental_route

    return bool(getattr(cfg, "replay_through", "")) and not identity_incremental_route(
        cfg.src_read_type, cfg.dest_type
    )


# --------------------------------------------------------------------------
# Watermark persistence
# --------------------------------------------------------------------------


def _note_route_quarantine(run: Any) -> None:
    """Carry the route's quarantined keys, with this run's, into its metadata."""
    from services.incremental_census import route_quarantined_keys

    cfg = run.cfg
    previous, was_complete = getattr(cfg, "route_quarantine_previous", None) or ([], True)
    summary = getattr(run.tally, "dest_summary", None)
    if not previous and not (isinstance(summary, dict) and summary.get("rejected_details")):
        cfg.route_quarantine = None
        return
    keys, complete = route_quarantined_keys(
        previous, summary, list(cfg.pk_target_cols or cfg.pk_source_cols or [])
    )
    cfg.route_quarantine = (keys, complete and was_complete)


def _metadata(cfg: Any, horizon: dict[str, Any] | None, final: Any = None) -> dict[str, Any]:
    meta: dict[str, Any] = {
        "job_id": cfg.job_id,
        "sync_mode": cfg.effective_sync,
        # A watermark is a value of one column; record which one so a later
        # run on a different cursor cannot inherit it.
        "cursor_column": cfg.cursor_source_col,
        # The column a composite watermark is decodable on (QA ACC-02).
        "tiebreak_column": cfg.cursor_pk_source,
        "cursor_type": str((cfg.schema or {}).get(cfg.cursor_source_col) or ""),
    }
    if horizon:
        meta[HORIZON_KEY] = dict(horizon)
    if getattr(cfg, "text_shape_check", None):
        meta["text_shape_check"] = dict(cfg.text_shape_check)
    quarantine = getattr(cfg, "route_quarantine", None)
    if quarantine:
        from services.incremental_census import (
            ROUTE_QUARANTINE_COMPLETE_KEY,
            ROUTE_QUARANTINE_KEY,
        )

        meta[ROUTE_QUARANTINE_KEY], meta[ROUTE_QUARANTINE_COMPLETE_KEY] = quarantine
    every, _due, counter = getattr(cfg, "census_plan", None) or (0, False, 0)
    if every:
        meta["runs_since_key_census"] = counter
    from .stream_boundary_keyed import boundary_columns_record

    seeded = boundary_columns_record(cfg, final)
    if seeded:
        meta["boundary_columns"] = seeded
    return meta


def _census_due(run: Any) -> bool:
    """Ask Gate-8 for the key census when this run of the route is due one."""
    every, due, _counter = getattr(run.cfg, "census_plan", None) or (0, False, 0)
    if due:
        from services.incremental_census import request_census

        request_census(run.tally.dest_summary, cursor_column=run.cfg.cursor_source_col, every=every)
    return bool(every)


def _never_behind(cfg: Any, candidate: str | None) -> str | None:
    """``candidate``, or the route's stored watermark when that is further on.

    A run that re-reads behind the watermark pages through values below it; the
    stored mark must not follow them down, or a crash mid-run would make the
    next run treat rows already delivered as new.
    """
    from services.sync_cursor import advance_stored_cursor

    stored = getattr(cfg, "route_watermark", None)
    # Only a run that re-reads pages below its stored mark. Every other run
    # stores what it reached, as before — a connector's opaque state is not a
    # value this comparator may rank.
    if stored in (None, "") or not getattr(cfg, "replay_through", ""):
        return candidate
    moved, advanced = advance_stored_cursor(str(stored), candidate)
    return moved if advanced else str(stored)


def _stored_metadata(cursor_key: str) -> dict[str, Any]:
    """The stored mark's metadata as this run found it (batch undo puts it back whole)."""
    if not cursor_key:
        return {}
    try:
        from services.sync_cursor import get_watermark_record

        return dict(get_watermark_record(cursor_key)[1] or {})
    except Exception:  # noqa: BLE001 - the undo then restores what the point itself carries
        logger.debug("pre-run watermark metadata unread for %s", cursor_key, exc_info=True)
        return {}


def _restore_point(cfg: Any, cursor_key: str, before: Any) -> dict[str, Any]:
    point: dict[str, Any] = {"cursor_key": cursor_key, "watermark": before}
    meta = getattr(cfg, "route_watermark_metadata", None)
    if isinstance(meta, dict) and meta:
        point["metadata"] = dict(meta)
    window = getattr(cfg, "commit_window", None)
    if window is not None and window.bound:
        # Batch undo removes this run's rows: the bound they were read under
        # goes with them, or the next run would not look for them again.
        point[HORIZON_KEY] = dict(window.previous_bound or {})
    record = getattr(cfg, "route_boundary_columns", None)
    if isinstance(record, dict) and record:
        # The pre-run mark's column record goes back with it (MED-B).
        point["boundary_columns"] = dict(record)
    return point


def persist_batch_watermark(run: Any, cursor_key: str, running_cursor: Any, before: Any) -> None:
    """ACC-05 — advance the route watermark with a committed batch.

    The bound stays the previous run's until the whole read is at rest: a run
    that dies half-way must be asked again from where the last complete read
    stood.
    """
    from services.watermark_unsaved import save_after_rows

    _note_route_quarantine(run)
    cfg = run.cfg
    window = getattr(cfg, "commit_window", None)
    # A first read has no earlier bound: its own (captured before it read
    # anything) already holds for every row at or below a committed batch.
    horizon = (window.previous_bound or window.bound) if window is not None else None
    # Round 14: a refused save is recorded and the run verifies what it wrote.
    if save_after_rows(
        run.tally.dest_summary, cursor_key, _never_behind(cfg, running_cursor),
        metadata=_metadata(cfg, horizon, _never_behind(cfg, running_cursor)), before=before,
    ):
        # D110 — batch undo restores the watermark to this pre-run value when it
        # removes the rows this advance stood for.
        run.tally.dest_summary.setdefault("watermark_restore_point", _restore_point(cfg, cursor_key, before))


def persist_final_watermark(run: Any, cursor_key: str, running_cursor: Any, before: Any) -> None:
    """Store the run's high mark and, with it, the bound the run read under."""
    from services.watermark_unsaved import save_after_rows

    _note_route_quarantine(run)
    cfg = run.cfg
    window = getattr(cfg, "commit_window", None)
    stamp_window_evidence(run)
    if not (cfg.incremental and cursor_key):
        return
    stored = getattr(cfg, "route_watermark", None)
    final = _never_behind(cfg, running_cursor) if running_cursor else stored
    if final in (None, ""):
        return
    horizon = window.metadata().get(HORIZON_KEY) if window is not None else None
    advanced = bool(running_cursor) and running_cursor != cfg.watermark and final != stored
    counted = _census_due(run)
    if not advanced and not counted and not getattr(cfg, "text_shape_check_changed", False) and not (
        horizon and horizon != dict(window.previous_bound or {})
    ):
        return
    if save_after_rows(
        run.tally.dest_summary, cursor_key, str(final), metadata=_metadata(cfg, horizon, final), before=before,
    ):
        run.tally.dest_summary.setdefault("watermark_restore_point", _restore_point(cfg, cursor_key, before))


def persist_copy_watermark(run: Any, cursor_key: str, high: str | None, before: Any) -> str | None:
    """The COPY fast path's watermark write; returns the value now stored (None: refused)."""
    from services.watermark_unsaved import save_after_rows

    _note_route_quarantine(run)
    cfg = run.cfg
    window = getattr(cfg, "commit_window", None)
    stamp_window_evidence(run)
    stored = getattr(cfg, "route_watermark", None)
    final = _never_behind(cfg, high) if high else stored
    if final in (None, "") or not cursor_key:
        return None
    horizon = window.metadata().get(HORIZON_KEY) if window is not None else None
    counted = _census_due(run)
    if not high and not counted and not getattr(cfg, "text_shape_check_changed", False) and not (
        horizon and horizon != dict(window.previous_bound or {})
    ):
        return str(final)
    if not save_after_rows(
        run.tally.dest_summary, cursor_key, str(final), metadata=_metadata(cfg, horizon, final), before=before,
    ):
        return None
    if high:
        run.tally.dest_summary.setdefault(
            "watermark_restore_point", _restore_point(cfg, cursor_key, before)
        )
    return str(final)


def stamp_window_evidence(run: Any) -> None:
    """Publish the window on the run summary — the job's cursor evidence."""
    window = getattr(run.cfg, "commit_window", None)
    summary = getattr(run.tally, "dest_summary", None)
    if window is None or not isinstance(summary, dict):
        return
    state = getattr(run.cur, "_boundary_fps_state", None) or {}
    copied = summary.get("source_snapshot") if isinstance(summary.get("source_snapshot"), dict) else {}
    replayed = landed = None
    if window.replays:
        # Row path: counted by the page filter. COPY: counted on staging.
        replayed = state.get("replayed", copied.get("replay_rows_read", 0))
        landed = state.get("replay_landed", copied.get("replay_rows_already_landed", 0))
    summary[EVIDENCE_KEY] = window.evidence(rows_replayed=replayed, rows_already_landed=landed)


# --------------------------------------------------------------------------
# Re-read de-duplication
# --------------------------------------------------------------------------


def _map_target(source_col: str, mappings: list[dict[str, Any]] | None) -> str:
    for m in mappings or []:
        if isinstance(m, dict) and m.get("source") == source_col:
            return str(m.get("target") or source_col)
    return source_col


def _content_match_columns(cfg: Any, read_cols: list[str]) -> tuple[list[str], Exception | None]:
    """``(columns, structural finding)`` for a whole-content match of re-read rows."""
    from .stream_boundary_recipe import RecipeBoundaryStructural, run_stamped_targets

    try:
        stamped = {c.lower() for c in run_stamped_targets(cfg.shape_runner, cfg.mappings)}
    except RecipeBoundaryStructural as exc:
        return list(read_cols), exc
    content = [c for c in read_cols if c.lower() not in stamped]
    if not content:
        return list(read_cols), RecipeBoundaryStructural(
            "Every column this route writes holds a value its recipe stamps on every run "
            "(run_timestamp, surrogate_key), so a re-read row cannot be told apart from "
            "its stored copy. Add a source column to the route, run it as upsert on a key "
            "or as full_refresh_overwrite, or record the route's acknowledgement 'accept "
            "possible boundary duplicates'."
        )
    return content, None


def _structural_group_drop(
    run: Any, exc: Exception, *, at_mark: bool, headers: list[str], peers: list, dedupe_kw: dict
) -> set[int]:
    """A re-read group the recipe gives no comparable image of (D359 review).

    Without the route's audited acknowledgement: refused with its remedy. With
    it, only the tie group *at* the stored watermark is appended unchecked (and
    the acceptance recorded, as the tie-group dedupe records it).

    Rows below the mark are never appended unchecked: the acknowledgement does
    not cover them. They reach here only when their match needed the recipe's
    image - no complete key, or a key the recipe rewrites - and matching them on
    part of a key could drop a late row as another row's copy. Refused by name.
    """
    del headers, peers, dedupe_kw
    from services.sync_cursor import requires_upsert

    from .stream_boundary_keyed import (
        BOUNDARY_TIE_KEY,
        BoundaryRefused,
        _accepted,
        _summary,
    )
    from .stream_boundary_recipe import refusal_text

    cfg = run.cfg
    if requires_upsert(cfg.effective_sync):
        return set()  # an upsert rewrites a re-read row by key: fail open, as always
    ack = _accepted(getattr(cfg, "destination", None), cfg.dest_table,
                    str(cfg.dest_cfg.get("schema") or ""))
    if ack is None:
        raise BoundaryRefused(refusal_text(exc)) from exc
    if at_mark:
        summary = _summary(run)
        if summary is not None:
            tie = summary.setdefault(BOUNDARY_TIE_KEY, {})
            tie["accepted"] = {**ack, "why": str(exc)}
            tie["unmeasured"] = "the recipe gives the re-read rows at the watermark no single image to count"
        logger.warning("Re-read tie group not checked (%s); duplicates accepted by %s", exc, ack["actor"])
        return set()
    raise BoundaryRefused(
        "The rows this run re-reads below the stored watermark have no complete key, or a "
        "key this route's recipe rewrites, and the recipe gives them no single image, so a "
        "row already delivered cannot be told apart from a late one. Declare a primary key "
        "the recipe does not rewrite, or run this route as full_refresh_overwrite (the "
        "route's acknowledgement 'accept possible boundary duplicates' covers only the rows "
        "at the watermark)."
    ) from exc


def replay_rows_already_landed(
    run: Any, headers: list[str], rows: list[list[str]], *, verify: bool = False
) -> set[int]:
    """Indices of re-read rows the destination held before this run.

    Rows at or below the stored watermark are re-reads. Each is looked up at
    the destination by its identity column — once, before this run writes it,
    so the verify pass judges against the same pre-run state — and dropped when
    the destination already holds it.
    A destination that does not answer fails open on an upsert (it rewrites by
    key) and closed on an append: the run stops before writing the re-read rows
    and keeps its cursor (D335, ``stream_boundary_keyed.BoundaryHeldBack``).
    """
    from connectors.writer_common import row_fingerprints
    from services.sync_cursor import compare_cursor_values, requires_upsert
    from services.target_sample import read_target_sample
    from services.value_serializer import present_cell_text

    from .stream_boundary import _boundary_append_dedupe
    from .stream_boundary_read import BoundaryStructural

    cfg, cur = run.cfg, run.cur
    from .resume_state import resumed_replay_through  # a resume's own rows are re-applied

    through = resumed_replay_through(cfg, str(getattr(cfg, "replay_through", "") or ""))
    identity = str(getattr(cfg, "replay_identity", "") or "")
    state = cur._boundary_fps_state
    cidx = header_column_index(headers or [], cfg.cursor_source_col)
    kidx = header_column_index(headers or [], identity) if identity else None
    if not (through and rows) or cidx is None or kidx is None:
        return set()
    try:
        replay_idx = []
        for i, row in enumerate(rows):
            text = present_cell_text(row[cidx]) if cidx < len(row) else None
            if text is not None and compare_cursor_values(text, through) <= 0:
                replay_idx.append(i)
        if not replay_idx:
            return set()
        all_cols = list(cfg.target_cols or [])
        cursor_dest = _map_target(cfg.cursor_source_col, cfg.mappings)
        key_dest = _map_target(identity, cfg.mappings)
        dialect = cfg.dest_bind_dialect or cfg.dest_type
        schema = str(cfg.dest_cfg.get("schema") or "public")
        if state.get("replay_cols") is None:
            probe = read_target_sample(
                dialect, cfg.dest_cfg, schema=schema, table_name=cfg.dest_table,
                columns=None, limit=1,
            )
            live = {str(k).lower() for k in (probe[0] if probe else {})}
            read_cols = [c for c in all_cols if c.lower() in live] or all_cols
            # Below the stored mark a re-read row is recognised as a row
            # *version*: its cursor value and its identity. Content is not part
            # of it — a row edited in place without moving its cursor is
            # out-of-window drift (D188), exactly as before the window re-read
            # it. The tie group *at* the mark is the boundary tie: a keyed
            # append asks stream_boundary_keyed (key and values, 5c), anything
            # else matches every column, so an upsert still rewrites a peer
            # whose content changed.
            whole_key = [_map_target(k, cfg.mappings) for k in getattr(cfg, "replay_key", ()) or ()]
            version = (
                list(
                    dict.fromkeys(
                        c
                        for c in [cursor_dest, key_dest, *whole_key, *(cfg.pk_target_cols or [])]
                        if c in read_cols
                    )
                )
                # Without a proven unique key a row is its whole content: two
                # rows that share (cursor, part of a key) are never one row.
                if getattr(cfg, "replay_key_complete", True)
                else None
            )
            keyed_append = bool(
                not requires_upsert(cfg.effective_sync)
                and cfg.pk_target_cols
                and all(c in read_cols for c in cfg.pk_target_cols)
            )
            # A content match leaves out the columns the recipe stamps per run
            # (D359); a recipe whose stamp cannot be left out is a structural
            # finding of the group that needs the content match, decided there.
            content_cols, content_error = read_cols, None
            if version is None or not keyed_append:
                content_cols, content_error = _content_match_columns(cfg, read_cols)
            state.update(
                # HIGH-C: a keyed append's tie group at the mark is the
                # boundary tie of every other engine — the key lands it only
                # when a stored copy also holds its values (5c).
                replay_keyed_tie=keyed_append,
                replay_cols=read_cols,
                replay_match=version if version is not None else content_cols,
                replay_match_error=content_error if version is None else None,
                replay_tie_match=version if keyed_append else content_cols,
                replay_tie_error=None if keyed_append else content_error,
                replay_seen=set(),
                # Stored copies are counted: one copy absorbs one re-read row.
                replay_tie_fps=Counter(),
                # Columns this run adds: an upsert keeps a tie peer that carries
                # a value there (it rewrites the key in place) — D335.
                new_cols=[c for c in all_cols if c.lower() not in live]
                if probe and requires_upsert(cfg.effective_sync)
                else [],
            )
            state["fps"] = state.get("fps") or Counter()
        read_cols, match_cols = state["replay_cols"], state["replay_match"]
        tie_cols = state["replay_tie_match"]
        seen: set = state["replay_seen"]
        wanted = []
        dest_key = _key_text_for(dialect)
        for i in replay_idx:
            # Exact key text (round 10): ``present_cell_text`` stripped ``'c '``
            # to ``'c'``, the lookup missed the stored copy and it was appended again.
            key = dest_key(rows[i][kidx]) if kidx < len(rows[i]) else None
            if key is not None and key not in seen:
                seen.add(key)
                wanted.append(key)
        for start in range(0, len(wanted), _LOOKUP_CHUNK):
            chunk = wanted[start : start + _LOOKUP_CHUNK]
            dest_rows = read_target_sample(
                dialect, cfg.dest_cfg, schema=schema, table_name=cfg.dest_table,
                columns=read_cols, limit=max(10_000, 20 * len(chunk)),
                sort_key=key_dest, key_values=chunk,
            )
            lowered = [{str(k).lower(): v for k, v in dr.items()} for dr in dest_rows or []]
            buckets = [(match_cols, state["fps"])]
            if not state.get("replay_keyed_tie"):  # a keyed tie group reads its own copies
                buckets.append((tie_cols, state["replay_tie_fps"]))
            for cols, bucket in buckets:
                tups = [tuple(low.get(str(c).lower()) for c in cols) for low in lowered]
                bucket.update(
                    fp
                    for _k, fp in row_fingerprints(
                        tups, cols,
                        dest_db_type=cfg.dest_bind_dialect, dest_types=cfg.digest_dest_types,
                    )
                )
        tie_idx = [
            i for i in replay_idx
            if compare_cursor_values(present_cell_text(rows[i][cidx]), through) == 0
        ]
        tie_set = set(tie_idx)
        below_idx = [i for i in replay_idx if i not in tie_set]
        landed: set[int] = set()
        dedupe_kw = dict(
            mappings=cfg.mappings, target_cols=all_cols, column_types=cfg.column_types,
            stream_error_policy=cfg.stream_error_policy, digest_dest_types=cfg.digest_dest_types,
            dest_bind_dialect=cfg.dest_bind_dialect, remap_dest_types=cfg.fingerprint_dest_types,
            destination_pk_columns=list(cfg.pk_target_cols or []),
        )
        for group, cols, fps, added, error, at_mark in (
            (below_idx, match_cols, state["fps"], [], state.get("replay_match_error"), False),
            (tie_idx, tie_cols, state["replay_tie_fps"], state.get("new_cols") or [],
             state.get("replay_tie_error"), True),
        ):
            peers_in = [rows[i] for i in group]
            if at_mark and group and state.get("replay_keyed_tie"):
                from .stream_boundary_keyed import append_boundary_rows_landed

                drop = append_boundary_rows_landed(
                    run, list(headers or []), peers_in, cursor_dest_col=cursor_dest,
                    watermark=through, keyed=True, verify=verify,
                )
                landed.update(group[i] for i in drop)
                continue
            if not (group and fps):
                continue
            try:
                if error is not None:
                    raise error
                # Compared as the recipe wrote them (D359).
                drop = _boundary_append_dedupe(
                    list(headers or []), peers_in, fps, match_cols=cols, new_cols=added,
                    shape_runner=cfg.shape_runner, **dedupe_kw,
                )
            except BoundaryStructural as exc:
                drop = _structural_group_drop(
                    run, exc, at_mark=at_mark, headers=headers, peers=peers_in, dedupe_kw=dedupe_kw,
                )
            landed.update(group[i] for i in drop)
        if not verify:
            # The window's own re-read: rows below the mark (the tie group at
            # it was always re-read).
            state["replayed"] = int(state.get("replayed") or 0) + len(below_idx)
            state["replay_landed"] = int(state.get("replay_landed") or 0) + sum(
                1 for i in below_idx if i in landed
            )
        peers = [rows[i] for i in tie_idx if i in landed]
        if peers and cfg.pk_target_cols and not requires_upsert(cfg.effective_sync):
            # Tie peers at the watermark an earlier run delivered: inside this
            # run's inclusive window but not its write (D335) — named so the
            # ladder grades neither side of them.
            from .stream_db_page import _record_landed_boundary_keys

            _record_landed_boundary_keys(run, headers, peers)
        return landed
    except Exception as exc:  # noqa: BLE001 — see below: an upsert fails open, an append closed
        if requires_upsert(cfg.effective_sync):
            # An upsert rewrites a re-read row by key: writing it again is harmless.
            logger.warning("Re-read window dedupe skipped (upsert, fail-open): %s", exc)
            return set()
        from .stream_boundary_keyed import BoundaryHeldBack as _Held, BoundaryRefused as _Refused

        if isinstance(exc, (_Held, _Refused)):
            raise
        if isinstance(exc, BoundaryStructural):
            # Every run would fail the same way: name the remedy instead of
            # retrying forever. (The audited acknowledgement is decided per
            # group above; it never lets the whole window through.)
            from .stream_boundary_recipe import refusal_text

            raise _Refused(refusal_text(exc)) from exc
        # D335: an append that cannot tell which re-read rows are already at the
        # destination stops before writing them and keeps its cursor.
        from .stream_boundary_keyed import BoundaryHeldBack, held_back_message

        logger.warning("Re-read window dedupe unmeasured (append, held back): %s", exc)
        raise BoundaryHeldBack(
            held_back_message(len(rows), through, f"the destination read failed ({type(exc).__name__})")
        ) from exc
