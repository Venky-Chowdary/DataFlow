"""The dedupe decision the last plan for a route disclosed (DW-D402).

``plan_transfer`` says "Overwrite keeps the last row of each id" when the
plan has a ``dedupe_key``. ``start_transfer`` re-plans from its own arguments.
A start that does not repeat the key used to write every copy. The start
applies the plan's key when the caller leaves it out and the mode is the
plan's mode.
"""

from __future__ import annotations

import fcntl
import json
import logging
from typing import Any

logger = logging.getLogger(__name__)

from services.atomic_file import locked_update, write_json_atomic
from services.platform_config import data_dir

STORE_PATH = data_dir() / "planned_dedupe.json"


def _workspace() -> str:
    from services.workspace_filter import current_actor, current_workspace_stamp

    return f"{current_workspace_stamp(for_write=False)}|{current_actor()}"


def _token(
    *,
    source_connector_id: str,
    source_connector_name: str,
    source_table: str,
    dest_connector_id: str,
    dest_connector_name: str,
    dest_table: str,
) -> str:
    source = str(source_connector_id or source_connector_name or "").strip().lower()
    dest = str(dest_connector_id or dest_connector_name or "").strip().lower()
    return "|".join([
        _workspace(),
        source,
        str(source_table or "").strip(),
        dest,
        str(dest_table or "").strip(),
    ])


def _load() -> dict[str, Any]:
    path = STORE_PATH
    if not path.exists():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        logger.warning("planned dedupe store was not read: %s", exc)
        return {}
    return data if isinstance(data, dict) else {}


def _norm_mode(mode: str) -> str:
    from services.sync_cursor import normalize_sync_mode

    return normalize_sync_mode(mode or "")


def remember_planned_dedupe(
    *,
    source_connector_id: str = "",
    source_connector_name: str = "",
    source_table: str = "",
    dest_connector_id: str = "",
    dest_connector_name: str = "",
    dest_table: str = "",
    sync_mode: str = "",
    dedupe_key: str = "",
    dedupe_key_equality: str = "",
) -> None:
    """Record a plan that keeps the last row of a key, or clear that route."""
    # The plan may have been asked for by connector id or by name. A later
    # start uses whichever spelling the caller repeats, so both are stored.
    # A spelling with no connector on either side is not a route.
    tokens: set[str] = set()
    if str(source_connector_id or "").strip() and str(dest_connector_id or "").strip():
        tokens.add(_token(
            source_connector_id=source_connector_id,
            source_connector_name="",
            source_table=source_table,
            dest_connector_id=dest_connector_id,
            dest_connector_name="",
            dest_table=dest_table,
        ))
    if str(source_connector_name or "").strip() and str(dest_connector_name or "").strip():
        tokens.add(_token(
            source_connector_id="",
            source_connector_name=source_connector_name,
            source_table=source_table,
            dest_connector_id="",
            dest_connector_name=dest_connector_name,
            dest_table=dest_table,
        ))
    key = str(dedupe_key or "").strip()
    record = {
        "dedupe_key": key,
        "dedupe_key_equality": str(dedupe_key_equality or "").strip().lower(),
        "sync_mode": str(sync_mode or "").strip(),
    }
    STORE_PATH.parent.mkdir(parents=True, exist_ok=True)
    lock_path = STORE_PATH.with_name(STORE_PATH.name + ".lock")
    with locked_update(STORE_PATH), open(lock_path, "a+", encoding="utf-8") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        try:
            data = _load()
            for token in tokens:
                if key:
                    data[token] = record
                else:
                    data.pop(token, None)
            write_json_atomic(STORE_PATH, data)
        finally:
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)


def dedupe_for_start(
    *,
    source_connector_id: str = "",
    source_connector_name: str = "",
    source_table: str = "",
    dest_connector_id: str = "",
    dest_connector_name: str = "",
    dest_table: str = "",
    sync_mode: str = "",
    dedupe_key: str = "",
    dedupe_key_equality: str = "",
) -> tuple[str, str, str]:
    """``(dedupe_key, equality, sync_mode to fill)`` for a start that omitted the key.

    The third value is the plan's mode only when the caller left the mode
    blank. A caller who named a different mode does not inherit the key.
    An explicit key is returned unchanged.
    """
    asked = str(dedupe_key or "").strip()
    equality = str(dedupe_key_equality or "").strip()
    if asked:
        return asked, equality, ""
    token = _token(
        source_connector_id=source_connector_id,
        source_connector_name=source_connector_name,
        source_table=source_table,
        dest_connector_id=dest_connector_id,
        dest_connector_name=dest_connector_name,
        dest_table=dest_table,
    )
    held = _load().get(token)
    if not isinstance(held, dict):
        return "", equality, ""
    held_key = str(held.get("dedupe_key") or "").strip()
    held_mode = str(held.get("sync_mode") or "").strip()
    asked_mode = str(sync_mode or "").strip()
    if not held_key:
        return "", equality, ""
    if asked_mode and _norm_mode(asked_mode) != _norm_mode(held_mode):
        return "", equality, ""
    held_eq = str(held.get("dedupe_key_equality") or "").strip()
    return held_key, equality or held_eq, "" if asked_mode else held_mode
