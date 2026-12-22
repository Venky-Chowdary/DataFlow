"""Follow-up for a cleanup that could not be confirmed (DW-D463).

The route cursor keeps the position the failed run advanced and stores a
marker: the pre-run restore point, how many rows may remain, and the table.
The next incremental read settles that marker against the live destination
before it reads the source.

* The table is absent or holds 0 rows: rewind to the restore point. The
  rows are gone, so keeping the position would skip them for good.
* The live count equals the rows that may remain: drop the marker and keep
  the position. The partial batch is still there.
* Any other count, or a destination that still cannot be read: refuse and
  name the cause. Do not guess.
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)


class CleanupReconciliationNeeded(ValueError):
    """The next incremental run cannot tell whether the partial batch remains."""


def remember_unconfirmed_cleanup(dest_summary: dict[str, Any]) -> None:
    """Hang the reconciliation marker on the cursor this run already advanced."""
    restore = dest_summary.get("watermark_restore_point")
    if not isinstance(restore, dict):
        return
    cursor_key = str(restore.get("cursor_key") or "").strip()
    if not cursor_key:
        return
    from services.sync_cursor import get_watermark_record, set_watermark

    current, meta = get_watermark_record(cursor_key)
    meta = dict(meta or {})
    count = dest_summary.get("rows_may_remain")
    meta["cleanup_reconciliation"] = {
        "restore_point": restore.get("watermark"),
        "rows_may_remain": count if isinstance(count, int) else None,
        "table": str(
            dest_summary.get("table") or dest_summary.get("collection") or ""
        ),
        "cause": str(
            dest_summary.get("cleanup_unconfirmed_cause")
            or "cleanup could not be confirmed"
        ),
    }
    # An unset cursor still has to carry the marker. Otherwise the next
    # incremental_append treats the route as a first run and appends again.
    set_watermark(cursor_key, "" if current in (None, "") else str(current), metadata=meta)


def _live_count(
    destination: Any, dest_type: str, table: str
) -> tuple[int | None, bool, str]:
    """``(count, missing, error)``. ``count is None`` means it could not be counted.

    Validate passes a plain connector dict. Execute passes an endpoint.
    The error text is the driver message, kept for the refusal.
    """
    if destination is None or not table:
        return None, False, "no destination was supplied to count"
    from services.batch_undo import _missing_object_error
    from services.dest_precount import count_dialect, precount_table

    if isinstance(destination, dict):
        cfg = destination
    else:
        from src.transfer.adapters import resolve_connector_config

        try:
            cfg = resolve_connector_config(destination)
        except Exception as exc:  # noqa: BLE001 - config resolution has no shared error type
            logger.warning(
                "cleanup reconciliation could not read %s config: %s", table, exc
            )
            return None, False, str(exc)
    dialect = count_dialect(
        dest_type or str(cfg.get("type") or cfg.get("format") or "")
    )
    try:
        count = precount_table(dialect, cfg, table)
    except Exception as exc:  # noqa: BLE001 - drivers raise their own error types
        if _missing_object_error(exc):
            return 0, True, ""
        logger.warning(
            "cleanup reconciliation count failed for %s: %s", table, exc, exc_info=exc
        )
        return None, False, str(exc)
    if count is None:
        return None, False, "this engine does not report a row count"
    return int(count), False, ""


def settle_cleanup_marker(
    cursor_key: str,
    watermark: str | None,
    metadata: dict[str, Any],
    *,
    destination: Any = None,
    dest_type: str = "",
    table: str = "",
    apply_cleanup: bool = True,
) -> tuple[str | None, dict[str, Any]]:
    """Apply a stored cleanup marker. Returns the watermark this read should use.

    ``apply_cleanup=False`` is the Validate path: it reports the same decision
    and does not rewind or clear the stored cursor.
    """
    marker = metadata.get("cleanup_reconciliation")
    if not isinstance(marker, dict):
        return watermark, metadata
    table_name = str(marker.get("table") or table or "the destination")
    cause = str(marker.get("cause") or "cleanup could not be confirmed")
    expected = marker.get("rows_may_remain")
    count, missing, count_error = _live_count(destination, dest_type, table_name)
    from services.sync_cursor import clear_watermark, set_watermark

    # File-backed cursors merge metadata, so omitting the key would leave it.
    kept = {key: value for key, value in metadata.items() if key != "cleanup_reconciliation"}
    kept["cleanup_reconciliation"] = None
    if missing or count == 0:
        if not apply_cleanup:
            return watermark, metadata
        restore = marker.get("restore_point")
        if restore in (None, ""):
            clear_watermark(cursor_key)
            return None, {}
        set_watermark(cursor_key, str(restore), metadata=kept)
        return str(restore), kept
    if isinstance(expected, int) and count == expected and watermark not in (None, ""):
        if not apply_cleanup:
            return watermark, metadata
        set_watermark(cursor_key, str(watermark), metadata=kept)
        return watermark, kept
    if count is None:
        detail = count_error or "this engine does not report a row count"
        raise CleanupReconciliationNeeded(
            f"The previous run could not confirm cleanup of {table_name}: {cause}. "
            f"This run could not count the destination ({detail}). "
            "Truncate the table, run a full refresh, or reset the cursor "
            f"({cursor_key}) before the next incremental run."
        )
    if not isinstance(expected, int):
        raise CleanupReconciliationNeeded(
            f"The previous run could not confirm cleanup of {table_name}: {cause}. "
            f"The destination now has {count} row(s). This run does not know how many "
            "rows the failed run left, so it cannot tell whether that count is the "
            f"partial batch. Reconcile {table_name} before the next incremental run."
        )
    raise CleanupReconciliationNeeded(
        f"The previous run could not confirm cleanup of {table_name}: {cause}. "
        f"The destination now has {count} row(s); {expected} would mean the partial "
        "batch remained, and 0 would mean it was removed. Reconcile "
        f"{table_name} before the next incremental run."
    )
