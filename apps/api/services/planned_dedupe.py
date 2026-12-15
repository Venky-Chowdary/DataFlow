"""The dedupe decision the last plan for a route disclosed (DW-D402).

``plan_transfer`` says it keeps the last row of a key. A later run, start, or
schedule that does not repeat the key and does not send ``plan_id`` still has
to collapse on that key (BR-18). MCP and REST both read the workspace and
actor bound by ``TenantScopeMiddleware``, so the same caller matches.

The record is a file on this volume, with a one-day expiry. It is not shared
across replicas. A plan is never failed because the file cannot be written.
"""

from __future__ import annotations

import fcntl
import json
import logging
import time
from typing import Any

from services.atomic_file import locked_update, write_json_atomic
from services.platform_config import data_dir

logger = logging.getLogger(__name__)

STORE_PATH = data_dir() / "planned_dedupe.json"
#: A plan that is not run the same day is not still "the" plan.
TTL_SECONDS = 24 * 60 * 60


class PlannedDedupeStoreError(OSError):
    """The store file is present but not a readable object. It is not replaced."""


class PlannedDedupeUnresolved(ValueError):
    """A file overwrite's planned key could not be lined up with this run."""


def _workspace() -> str:
    """The same stamp REST and MCP see: both run inside ``TenantScopeMiddleware``."""
    from services.workspace_filter import current_actor, current_workspace_stamp

    return f"{current_workspace_stamp(for_write=False)}|{current_actor()}"


def _resolve_connector(ref: str) -> str:
    """The saved connector id for an id or a unique name, else ``""``."""
    text = str(ref or "").strip()
    if not text:
        return ""
    try:
        from services.connector_store import get_connector, list_connectors

        found = get_connector(text)
        if found is not None and str(getattr(found, "id", "") or "").strip():
            return str(found.id).strip()
        matches = [
            conn
            for conn in (list_connectors() or [])
            if str(getattr(conn, "name", "") or "").strip().casefold() == text.casefold()
        ]
        if len(matches) == 1 and str(getattr(matches[0], "id", "") or "").strip():
            return str(matches[0].id).strip()
    except Exception as exc:  # noqa: BLE001 - a catalog miss is an unresolved ref
        logger.warning("planned dedupe could not resolve connector %r: %s", text, exc)
    return ""


def _connector_slot(connector_id: str, connector_name: str) -> tuple[str, bool]:
    """``(identity, resolved)``. An id and that connector's name share the id."""
    for ref in (connector_id, connector_name):
        resolved = _resolve_connector(ref)
        if resolved:
            return resolved, True
    raw = str(connector_id or connector_name or "").strip().casefold()
    return raw, False


def _table(name: str) -> str:
    return str(name or "").strip().casefold()


def _norm_mode(mode: str) -> str:
    from services.sync_cursor import normalize_sync_mode

    return normalize_sync_mode(mode or "")


def _norm_key(raw: str) -> str:
    from services.dedupe_key_columns import normalize_key

    return normalize_key(raw)


def _route(
    *,
    source_connector_id: str,
    source_connector_name: str,
    source_table: str,
    dest_connector_id: str,
    dest_connector_name: str,
    dest_table: str,
) -> tuple[str, str, bool, str, bool]:
    """``(token, workspace, source_resolved, dest_id, dest_resolved)``."""
    workspace = _workspace()
    source, source_ok = _connector_slot(source_connector_id, source_connector_name)
    dest, dest_ok = _connector_slot(dest_connector_id, dest_connector_name)
    token = "|".join([workspace, source, _table(source_table), dest, _table(dest_table)])
    return token, workspace, source_ok and dest_ok, dest, dest_ok and source_ok


def _load() -> dict[str, Any]:
    path = STORE_PATH
    if not path.exists():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise PlannedDedupeStoreError(f"planned dedupe store is not valid JSON: {exc}") from exc
    if not isinstance(data, dict):
        raise PlannedDedupeStoreError("planned dedupe store is not an object")
    return data


def _live(record: Any, now: float) -> dict[str, Any] | None:
    if not isinstance(record, dict):
        return None
    try:
        expires = float(record.get("expires_at") or 0)
    except (TypeError, ValueError):
        return None
    if expires and expires <= now:
        return None
    if not str(record.get("dedupe_key") or "").strip():
        return None
    return record


def _file_overwrite(sync_mode: str, source_kind: str, source_format: str) -> bool:
    from services.preflight_source_kind import source_is_record_batch

    mode = _norm_mode(sync_mode)
    if mode not in {"", "full_refresh_overwrite", "overwrite"}:
        return False
    if source_is_record_batch(source_kind or "database", source_format):
        return True
    # Overwrite whose source type we could not read: do not guess it is a table.
    return mode in {"full_refresh_overwrite", "overwrite"} and not str(source_format or "").strip()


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
    """Record a keep-last key, or clear that route. Never raises ``OSError``."""
    token, _workspace, _both, _dest, _ok = _route(
        source_connector_id=source_connector_id,
        source_connector_name=source_connector_name,
        source_table=source_table,
        dest_connector_id=dest_connector_id,
        dest_connector_name=dest_connector_name,
        dest_table=dest_table,
    )
    key = _norm_key(dedupe_key)
    has_route = bool(
        str(source_connector_id or source_connector_name or "").strip()
        and str(dest_connector_id or dest_connector_name or "").strip()
        and _table(source_table)
        and _table(dest_table)
    )
    # No key and no route: do not create or rewrite the file.
    if not key and not has_route:
        return
    if key and not has_route:
        logger.warning("planned dedupe key %r has no route, so it was not saved", key)
        return
    record = {
        "dedupe_key": key,
        "dedupe_key_equality": str(dedupe_key_equality or "").strip().lower(),
        "sync_mode": str(sync_mode or "").strip(),
        "expires_at": time.time() + TTL_SECONDS,
        "workspace": _workspace,
        "source_table": _table(source_table),
        "dest_table": _table(dest_table),
    }
    try:
        STORE_PATH.parent.mkdir(parents=True, exist_ok=True)
        lock_path = STORE_PATH.with_name(STORE_PATH.name + ".lock")
        with locked_update(STORE_PATH), open(lock_path, "a+", encoding="utf-8") as lock:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
            try:
                data = _load()
                if key:
                    data[token] = record
                else:
                    data.pop(token, None)
                write_json_atomic(STORE_PATH, data)
            finally:
                fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
    except OSError as exc:
        logger.warning("planned dedupe was not saved: %s", exc)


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
    source_kind: str = "",
    source_format: str = "",
) -> tuple[str, str, str]:
    """``(dedupe_key, equality, sync_mode to fill)`` when the caller omitted the key.

    An explicit key is returned unchanged. A different sync mode does not
    inherit the plan. A file overwrite whose planned key cannot be read or
    lined up with these connectors raises :class:`PlannedDedupeUnresolved`.
    """
    asked = str(dedupe_key or "").strip()
    equality = str(dedupe_key_equality or "").strip()
    if asked:
        return asked, equality, ""
    refuse = _file_overwrite(sync_mode, source_kind, source_format)
    try:
        data = _load()
    except OSError as exc:
        logger.warning("planned dedupe was not read: %s", exc)
        if refuse:
            raise PlannedDedupeUnresolved(
                "The plan's dedupe key could not be read, so this file overwrite "
                "will not write both copies of a key. Repeat dedupe_key, or "
                "restore the planned-dedupe store."
            ) from exc
        return "", equality, ""
    now = time.time()
    token, workspace, both_resolved, _dest, _ok = _route(
        source_connector_id=source_connector_id,
        source_connector_name=source_connector_name,
        source_table=source_table,
        dest_connector_id=dest_connector_id,
        dest_connector_name=dest_connector_name,
        dest_table=dest_table,
    )
    held = _live(data.get(token), now)
    if held is None and _table(source_table) and _table(dest_table):
        same_tables = [
            record
            for record in data.values()
            if _live(record, now)
            and str(record.get("workspace") or "") == workspace
            and str(record.get("source_table") or "") == _table(source_table)
            and str(record.get("dest_table") or "") == _table(dest_table)
        ]
        if same_tables and not both_resolved and refuse:
            key_name = str(same_tables[0].get("dedupe_key") or "the planned key")
            raise PlannedDedupeUnresolved(
                f"A plan keeps the last row of each {key_name} for these tables, "
                "but this run did not resolve to the same connectors. Repeat "
                f"dedupe_key={key_name!r}, or name the connectors the plan used."
            )
        if len(same_tables) == 1 and both_resolved:
            held = same_tables[0]
    if held is None:
        return "", equality, ""
    held_key = _norm_key(str(held.get("dedupe_key") or ""))
    held_mode = str(held.get("sync_mode") or "").strip()
    asked_mode = str(sync_mode or "").strip()
    if not held_key:
        return "", equality, ""
    if asked_mode and _norm_mode(asked_mode) != _norm_mode(held_mode):
        return "", equality, ""
    held_eq = str(held.get("dedupe_key_equality") or "").strip()
    return held_key, equality or held_eq, "" if asked_mode else held_mode


def inherit_omitted_dedupe(
    *,
    plan_policies: dict[str, Any] | None = None,
    **kwargs: Any,
) -> tuple[str, str, str]:
    """The run's key, or the remembered plan key when neither the body nor a plan_id policy has one.

    A saved plan policy is applied only when ``plan_id`` loaded that policy.
    ``plan_transfer`` does not return a plan id, so a REST run with no
    ``plan_id`` uses the remembered key instead.
    """
    policies = plan_policies if isinstance(plan_policies, dict) else {}
    if str(kwargs.get("dedupe_key") or "").strip() or str(policies.get("dedupe_key") or "").strip():
        return (
            str(kwargs.get("dedupe_key") or "").strip(),
            str(kwargs.get("dedupe_key_equality") or "").strip(),
            "",
        )
    return dedupe_for_start(**kwargs)
