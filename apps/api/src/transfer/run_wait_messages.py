"""What a run says while it waits on one system: the source or the destination.

Split out of ``src.transfer.stream`` (a module at its size budget).

UX-34: the lines land in the event log users read and share, so they name the
engine and database, never the host and port.
"""

from __future__ import annotations

from typing import Any


def _label(fmt: Any, cfg: Any) -> str:
    from services.engine_names import engine_display_name

    where = str((cfg if isinstance(cfg, dict) else {}).get("database") or "")
    return " · ".join(p for p in (engine_display_name(str(fmt or "")), where) if p)


def first_page_message(run: Any) -> str:
    """``Reading from the source (MySQL · sales) ...``."""
    label = _label(run.cfg.src_type, run.cfg.src_cfg)
    return (
        f"Reading from the source ({label or 'source'}) - waiting for it to "
        "answer; rows are counted as they arrive…"
    )


def first_write_message(run: Any) -> str:
    """What the job says once the source answered and the first rows are being written.

    The first-page message stayed on the job until the first batch committed,
    so a destination that was slow to take that batch read as a source that
    had not answered, while the source session sat idle in transaction (D407:
    "waiting for the source" for minutes on a SQL Server upsert).
    """
    label = _label(run.cfg.dest_type, run.cfg.dest_cfg)
    return (
        "The source answered; writing the first rows to the destination "
        f"({label or 'destination'}) - waiting for it to commit them…"
    )
