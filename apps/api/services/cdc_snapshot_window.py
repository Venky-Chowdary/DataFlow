"""Debezium DDD-3 snapshot window buffer (stream-wins PK collision).

Algorithm (incremental snapshot chunk while WAL streams):

1. ``open_window(window_id)`` — begin buffering snapshot READ rows by PK.
2. Snapshot chunk rows enter the buffer as op=``r`` (read).
3. Live stream events for the same PK during the open window **replace** the
   buffered snapshot row (stream wins — newer than the SELECT).
4. ``close_window(window_id)`` — emit remaining buffered rows, then clear.

Composite primary keys are supported (``primary_key=["a","b"]``) — Debezium
chunk SELECT uses multi-column order; the window key is a stable join of
column values so stream collisions still win per logical row.

Delivery remains at-least-once; destinations must upsert with LSN/PK guards.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Iterable, Sequence

from services.keyset_pagination import KEYSET_SEP as _PK_SEP
from services.keyset_pagination import keyset_successor_predicate  # noqa: F401 — re-export SSOT


class CdcIdentityEncodingError(ValueError):
    """A CDC key cannot be encoded or decoded without ambiguity."""


def _pk_columns(primary_key: str | Sequence[str]) -> list[str]:
    """Normalize a primary key declaration into an ordered column list.

    Accepts a list/tuple of columns, or a single string that is either one
    column or a comma-/semicolon-joined composite (``order_id,line_id``). The
    streaming CDC path and the incremental-snapshot path share this helper so
    a composite key cannot be treated as one literal column name in one place
    and as a list in another — that mismatch is what made CDC silently fall
    through to append-only writes with zero deletes.
    """
    if isinstance(primary_key, (list, tuple)):
        cols = [str(c).strip() for c in primary_key if str(c).strip()]
        if not cols:
            raise ValueError("primary_key list must contain at least one column")
        return cols
    raw = str(primary_key or "").strip()
    if not raw:
        raise ValueError("primary_key is required")
    if "," in raw or ";" in raw:
        cols = [p.strip() for p in raw.replace(";", ",").split(",") if p.strip()]
        if not cols:
            raise ValueError("primary_key is required")
        return cols
    return [raw]


def _row_get(row: dict[str, Any], col: str) -> Any:
    if col in row and row[col] is not None:
        return row[col]
    lower = {str(k).lower(): v for k, v in row.items()}
    return lower.get(col.lower())


def _join_pk_parts(parts: Sequence[str]) -> str:
    if len(parts) > 1 and any(_PK_SEP in part for part in parts):
        raise CdcIdentityEncodingError(
            "Cannot encode composite CDC key: a component contains the key separator"
        )
    return _PK_SEP.join(parts)


def _pk_value(row: dict[str, Any], primary_key: str | Sequence[str]) -> str | None:
    """The row's key, or ``None`` when any key column is NULL.

    NULL is what the reader encoded as NULL (``None``, ``Missing``, a marked wire
    cell holding the marker), never a string's spelling: a plain ``str`` key
    that reads ``__DF_SQL_NULL__`` is that key and its delete is applied
    (review F1). A wire NULL from a reader is marked, so a NULL-key delete is
    still unkeyed (parked, C2) rather than ``DELETE ... WHERE sku = marker``.
    """
    from services.value_serializer import is_encoded_null

    cols = _pk_columns(primary_key)
    parts: list[str] = []
    for col in cols:
        val = _row_get(row, col)
        if is_encoded_null(val):
            return None
        parts.append(str(val))
    return _join_pk_parts(parts)


def _pk_row_dict(primary_key: str | Sequence[str], key: str) -> dict[str, Any]:
    cols = _pk_columns(primary_key)
    if len(cols) == 1:
        return {cols[0]: key}
    parts = key.split(_PK_SEP)
    if len(parts) != len(cols):
        raise CdcIdentityEncodingError("Malformed or ambiguous composite CDC key")
    return dict(zip(cols, parts))


def _retired_key_events(
    old_key: str, new_key: str, primary_key: str | Sequence[str]
) -> list[dict[str, Any]]:
    """A key-changing UPDATE retires its old key (Debezium emits delete + create).

    Applying only the after-image left the old key's row in the destination.
    """
    if not old_key or not new_key or old_key == new_key:
        return []
    return [{"op": "d", "pk": old_key, "row": _pk_row_dict(primary_key, old_key)}]


@dataclass
class WindowRow:
    pk: str
    row: dict[str, Any]
    op: str = "r"  # r = snapshot read, c/u/d = stream
    source: str = "snapshot"  # snapshot | stream


@dataclass
class SnapshotWindow:
    window_id: str
    primary_key: str | list[str] = ""  # required — refuse inventing default "id"
    open: bool = False
    buffer: dict[str, WindowRow] = field(default_factory=dict)
    #: Rows with a NULL key: no key to merge on, emitted for the writer to hold out.
    null_key_rows: list[dict[str, Any]] = field(default_factory=list)
    stream_overrides: int = 0
    snapshot_rows: int = 0

    def __post_init__(self) -> None:
        # Validate immediately so empty/default never invents wrong-row identity.
        _pk_columns(self.primary_key)

    def open_window(self) -> None:
        self.open = True
        self.buffer.clear()
        self.null_key_rows = []
        self.stream_overrides = 0
        self.snapshot_rows = 0

    def close_window(self) -> list[dict[str, Any]]:
        """Return buffered rows (stream-wins applied) and close the window."""
        rows = [wr.row for wr in self.buffer.values() if wr.op != "d"]
        deletes = [wr.pk for wr in self.buffer.values() if wr.op == "d"]
        # A row with a NULL key has no key to merge on: it goes to the writer as
        # read, whose key check holds it out with a finding (review F6), so the
        # rejected count matches what did not land — never a silent skip.
        null_key_rows = list(self.null_key_rows)
        self.open = False
        self.buffer.clear()
        self.null_key_rows = []
        # Encode deletes as tombstone rows with __deleted for callers that need them
        out = list(rows) + null_key_rows
        for pk in deletes:
            tomb = _pk_row_dict(self.primary_key, pk)
            tomb["__deleted"] = True
            tomb["__op"] = "d"
            out.append(tomb)
        return out

    def add_snapshot_rows(self, rows: Iterable[dict[str, Any]]) -> None:
        if not self.open:
            raise RuntimeError("snapshot window is not open")
        for row in rows:
            pk = _pk_value(row, self.primary_key)
            if pk is None:
                self.null_key_rows.append(dict(row))
                self.snapshot_rows += 1
                continue
            # Do not overwrite a stream event already seen in this window.
            existing = self.buffer.get(pk)
            if existing and existing.source == "stream":
                continue
            self.buffer[pk] = WindowRow(pk=pk, row=dict(row), op="r", source="snapshot")
            self.snapshot_rows += 1

    def apply_stream_event(
        self,
        *,
        op: str,
        row: dict[str, Any] | None = None,
        pk: str | None = None,
    ) -> None:
        """Apply a live CDC event inside an open window (stream wins)."""
        if not self.open:
            return
        key = pk if pk is not None else _pk_value(row or {}, self.primary_key)
        if key is None:
            if (op or "u").lower() not in {"d", "delete"} and row:
                # Same as a NULL-key snapshot row: to the writer, never dropped.
                self.null_key_rows.append(dict(row))
            return
        key_row = _pk_row_dict(self.primary_key, key)
        existing = self.buffer.get(key)
        if existing and existing.source == "snapshot":
            self.stream_overrides += 1
        op_l = (op or "u").lower()
        if op_l in {"d", "delete"}:
            tomb = key_row
            tomb["__deleted"] = True
            tomb["__op"] = "d"
            self.buffer[key] = WindowRow(
                pk=key,
                row=tomb,
                op="d",
                source="stream",
            )
            return
        payload = dict(row or {})
        # Ensure all PK columns are present for composite keys.
        for col, val in key_row.items():
            if col not in payload:
                payload[col] = val
        payload["__op"] = "u" if op_l in {"u", "update"} else "c"
        self.buffer[key] = WindowRow(
            pk=key, row=payload, op=op_l[0] if op_l else "u", source="stream"
        )

    def stats(self) -> dict[str, Any]:
        return {
            "window_id": self.window_id,
            "open": self.open,
            "buffered": len(self.buffer),
            "snapshot_rows": self.snapshot_rows,
            "stream_overrides": self.stream_overrides,
            "primary_key": self.primary_key,
        }


def merge_snapshot_chunk_with_stream(
    *,
    window_id: str,
    primary_key: str | list[str],
    snapshot_rows: list[dict[str, Any]],
    stream_events: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Convenience: open → buffer snapshot → apply stream events → close.

    Each stream event dict needs ``op`` (c/u/d) and ``row`` or top-level fields
    including the primary key.
    """
    win = SnapshotWindow(window_id=window_id, primary_key=primary_key)
    win.open_window()
    win.add_snapshot_rows(snapshot_rows)
    for ev in stream_events:
        op = str(ev.get("op") or ev.get("__op") or "u")
        row = ev.get("row") if isinstance(ev.get("row"), dict) else {
            k: v for k, v in ev.items() if k not in {"op", "__op", "row"}
        }
        win.apply_stream_event(op=op, row=row, pk=ev.get("pk"))
    emitted = win.close_window()
    return emitted, win.stats()
