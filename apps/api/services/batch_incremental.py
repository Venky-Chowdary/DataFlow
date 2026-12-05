"""Bound a whole-read batch transfer to its incremental delta.

The streaming paths bound their reads by the route's watermark; the batch path
(used whenever the destination is a file export, and for any small read the
engine materialises) did not. An ``incremental_append`` there re-read the whole
source every run and appended it again — the second run of a 200-row export left
450 rows, a duplication the run reported as success.

Same resolver, same cursor key, same refusals as every other path — a second
implementation of cursor arithmetic would be a second, divergent truth.
"""

from __future__ import annotations

import logging
import os
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any

from services.sync_cursor import (
    IncrementalReadScope,
    compare_cursor_values,
    cursor_value_coercer,
    max_cursor_value,
    records_after_watermark,
    resolve_incremental_read_scope,
    set_watermark,
    watermark_tie_rescue,
)

logger = logging.getLogger(__name__)


@dataclass
class BatchIncrementalBound:
    """The delta bound of one batch run, and the mark to persist on success."""

    scope: IncrementalReadScope
    high_mark: str | None = field(default=None)
    #: ``False`` for a snapshot-comparing mode (SCD2): the cursor still moves,
    #: but the read is not narrowed. See :func:`bind_batch_incremental`.
    narrows_read: bool = True
    #: A file or document source: its cells are text the write path parses by
    #: column type, so the bound reads them the same way (review H-1). A
    #: database's values compare as they are.
    reads_cells_by_type: bool = False
    #: The request's date order ("" = settled from the read, as the write does).
    date_locale: str = ""
    #: Round 12: judges the rows at the stored mark's own cursor value by the
    #: exact keys the watermark record keeps (services.watermark_tie_keys).
    #: None when the route declares no key to break a tie with.
    tie_judge: Any = None

    @property
    def active(self) -> bool:
        return bool(self.scope.cursor_column and self.scope.cursor_key)

    def bound(
        self, records: list[dict[str, Any]], column_types: dict[str, Any] | None = None
    ) -> list[dict[str, Any]]:
        """The rows past the watermark; raises when a row cannot be judged.

        ``column_types``: the source's declared or inferred column types.
        """
        if not self.active:
            return records
        cursor = self.scope.cursor_column
        coerce = None
        if self.reads_cells_by_type:
            # The write path settles the date order on this same read later, so
            # the bound settles it the same way first (review 3, Medium).
            from services.transform_engine import (
                _active_date_locale,
                canonical_date_locale,
                infer_date_locale,
            )

            columns = list(records[0].keys()) if records and isinstance(records[0], dict) else []
            order = _active_date_locale(self.date_locale) or canonical_date_locale(
                infer_date_locale(records, columns)
            )
            coerce = cursor_value_coercer((column_types or {}).get(cursor), date_locale=order)
        with watermark_tie_rescue(self.tie_judge):
            delta, unbounded = records_after_watermark(
                records,
                cursor,
                self.scope.read_watermark,
                primary_key=self.scope.primary_key,
                coerce=coerce,
                text_calendar_refusal=self.reads_cells_by_type,
            )
        if unbounded:
            # A row with no cursor value can be proven neither new nor already
            # landed. Skipping loses data, sending duplicates it — refuse.
            raise ValueError(
                f"{unbounded} row(s) carry no value for cursor "
                f"'{self.scope.cursor_column}' — an incremental read cannot "
                "prove whether they already landed. Fill the cursor column at "
                "the source, or run this sync as full refresh."
            )
        headers = [c for c in (self.scope.cursor_column, self.scope.primary_key) if c]
        mark = max_cursor_value(
            [
                [
                    _mark_text(r.get(c, ""), coerce if c == cursor else None)
                    for c in headers
                ]
                for r in delta
            ],
            headers,
            self.scope.cursor_column,
            self.scope.primary_key or None,
        )
        if mark and (
            self.high_mark is None or compare_cursor_values(mark, self.high_mark) > 0
        ):
            self.high_mark = mark
        return list(delta) if self.narrows_read else list(records)

    def commit(self, *, job_id: str = "", summary: dict[str, Any] | None = None) -> None:
        """Persist the watermark — only after the rows are proven at rest.

        The mark never moves below the stored one; a run that delivered new
        keys at the stored mark's own cursor value rewrites it with them. With
        ``summary`` a refused save is recorded there (round 14): the delivered
        rows stand, and the run says the mark was not saved.
        """
        if not self.active:
            return
        from services.watermark_tie_keys import mark_to_store

        mark, tie_meta = mark_to_store(self.tie_judge, self.scope.watermark, self.high_mark)
        if not mark:
            return
        metadata: dict[str, Any] = {"cursor_column": self.scope.cursor_column, **tie_meta}
        if job_id:
            metadata["job_id"] = job_id
        if summary is None:
            set_watermark(self.scope.cursor_key, mark, metadata=metadata)
            return
        from services.watermark_unsaved import save_after_rows

        save_after_rows(summary, self.scope.cursor_key, mark, metadata=metadata, before=self.scope.watermark)

    @property
    def tie_seen(self) -> dict[str, Any]:
        """What the judge found at the stored mark's cursor value (``{}``: nothing)."""
        return dict(getattr(self.tie_judge, "seen", None) or {})


def _mark_text(value: Any, coerce: Any) -> str:
    from services.value_serializer import present_cell_text

    text = present_cell_text(value)
    if coerce is not None and text is not None:
        return coerce(text)
    return str(value)


def _dest_identity(destination: Any) -> tuple[str, str, str]:
    """(type, database, object) naming a destination for the cursor key."""
    if getattr(destination, "kind", "") == "file_export":
        path = str(getattr(destination, "output_path", "") or "")
        return (
            "file_export",
            "",
            os.path.basename(path)
            or getattr(destination, "table", "")
            or getattr(destination, "collection", "")
            or "export",
        )
    return (
        str(getattr(destination, "format", "") or "").lower(),
        str(getattr(destination, "database", "") or ""),
        str(getattr(destination, "table", "") or "")
        or str(getattr(destination, "collection", "") or ""),
    )


def bind_transfer_request(request: Any, source_format: str) -> BatchIncrementalBound:
    """Cursor bound for the buffered path, resolved exactly as streaming does."""
    dest_type, dest_database, dest_object = _dest_identity(request.destination)
    bound = bind_batch_incremental(
        sync_mode=str(getattr(request, "sync_mode", "") or ""),
        stream_contracts=list(getattr(request, "stream_contracts", None) or []),
        source_type=(source_format or "").lower(),
        source_database=str(getattr(request.source, "database", "") or ""),
        source_object=(
            str(getattr(request.source, "table", "") or "")
            or str(getattr(request.source, "collection", "") or "")
            or str(getattr(request, "source_filename", "") or "")
        ),
        dest_type=dest_type,
        dest_database=dest_database,
        dest_object=dest_object,
        source=request.source,
        destination=request.destination,
    )
    bound.reads_cells_by_type = str(getattr(request.source, "kind", "") or "").lower() != "database"
    bound.date_locale = str(getattr(request, "date_locale", "") or "")
    _BOUND_OF.set((request, bound))
    return bound


#: The last bound resolved for a request in this context, so the proof can say
#: what was found at the mark's cursor value (:func:`stamp_batch_tie`).
_BOUND_OF: ContextVar[tuple[Any, Any] | None] = ContextVar("batch_incremental_bound", default=None)


def stamp_batch_tie(dest_summary: dict[str, Any] | None, request: Any) -> None:
    """Put the batch bound's ``watermark_tie`` record on the run's summary."""
    held = _BOUND_OF.get()
    if not isinstance(dest_summary, dict) or held is None or held[0] is not request:
        return
    seen = held[1].tie_seen
    if seen.get("watermark_tie"):
        dest_summary["watermark_tie"] = dict(seen["watermark_tie"])


def bind_batch_incremental(
    *,
    sync_mode: str,
    stream_contracts: list[dict[str, Any]] | None,
    source_type: str,
    source_database: str,
    source_object: str,
    dest_type: str,
    dest_database: str,
    dest_object: str,
    dest_rows: int | None = None,
    source: Any = None,
    destination: Any = None,
) -> BatchIncrementalBound:
    """Resolve this route's cursor state, refusing states it cannot honour."""
    scope = resolve_incremental_read_scope(
        sync_mode=sync_mode,
        stream_contracts=stream_contracts,
        source_type=source_type,
        source_database=source_database,
        source_object=source_object,
        dest_type=dest_type,
        dest_database=dest_database,
        dest_object=dest_object,
        source=source,
        destination=destination,
    )
    if scope.cursor_column_changed:
        from services.preflight_cursor_gate import cursor_identity_issue

        raise ValueError(cursor_identity_issue(scope))
    if scope.bounded and dest_rows is not None:
        from services.preflight_cursor_gate import cursor_destination_reset_issue

        reset_issue = cursor_destination_reset_issue(scope, dest_rows, destination=destination)
        if reset_issue:
            raise ValueError(reset_issue)
    # SCD2 compares a whole source snapshot against the destination's current
    # versions: unchanged rows produce no new version, so a full read is
    # idempotent, and the current census is what Gate-8 can prove. Narrowing the
    # read to the cursor delta left the buffered path measuring one changed row
    # against a 200-row current population — Validate cleared and Run failed its
    # own row-count proof, while the streaming SQL path (which snapshots the
    # whole source into staging) passed the same case. One read scope per mode.
    from services.sync_cursor import normalize_sync_mode

    narrows = normalize_sync_mode(sync_mode, default="") != "scd2"
    judge = None
    if scope.cursor_key and scope.cursor_column and scope.primary_key:
        from services.sync_cursor import resolve_sync_contract
        from services.watermark_tie_keys import TieJudge

        contract = resolve_sync_contract(stream_contracts)
        keys = [c for c in (contract.primary_key_columns() if contract else []) if c] or [scope.primary_key]
        judge = TieJudge(columns=keys, cursor_key=scope.cursor_key)
    return BatchIncrementalBound(scope=scope, narrows_read=narrows, tie_judge=judge)
