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


def _known_file_source(source_kind: str, source_format: str) -> bool:
    """True only when the caller named a file or object source.

    An omitted kind and format is not a file. Schedule create and a database
    overwrite pass neither, and a missing store must not refuse those.
    """
    if not str(source_kind or "").strip() and not str(source_format or "").strip():
        return False
    from services.preflight_source_kind import source_is_record_batch

    return source_is_record_batch(source_kind, source_format)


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
    source_id, source_resolved = _connector_slot(source_connector_id, source_connector_name)
    dest_id, dest_resolved = _connector_slot(dest_connector_id, dest_connector_name)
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
        "source_id": source_id if source_resolved else "",
        "dest_id": dest_id if dest_resolved else "",
        "source_ref": str(source_connector_id or source_connector_name or "").strip().casefold(),
        "dest_ref": str(dest_connector_id or dest_connector_name or "").strip().casefold(),
    }
    try:
        STORE_PATH.parent.mkdir(parents=True, exist_ok=True)
        lock_path = STORE_PATH.with_name(STORE_PATH.name + ".lock")
        with locked_update(STORE_PATH), open(lock_path, "a+", encoding="utf-8") as lock:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
            try:
                now = time.time()
                data = {
                    item_key: item
                    for item_key, item in _load().items()
                    if _live(item, now)
                }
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
    inherit the plan. Inheritance is the exact route, or the same resolved
    source and destination connector ids, or the same unresolved raw refs.
    Shared table names are not a route. A known file source whose store
    cannot be read raises :class:`PlannedDedupeUnresolved`; anything else
    proceeds with no inherited key.
    """
    asked = str(dedupe_key or "").strip()
    equality = str(dedupe_key_equality or "").strip()
    if asked:
        return asked, equality, ""
    known_file = _known_file_source(source_kind, source_format)
    try:
        data = _load()
    except OSError as exc:
        logger.warning("planned dedupe was not read: %s", exc)
        if known_file:
            raise PlannedDedupeUnresolved(
                "The plan's dedupe key could not be read, so this file overwrite "
                "will not write both copies of a key. Repeat dedupe_key, or "
                "restore the planned-dedupe store."
            ) from exc
        return "", equality, ""
    now = time.time()
    token, workspace, _both, _dest, _ok = _route(
        source_connector_id=source_connector_id,
        source_connector_name=source_connector_name,
        source_table=source_table,
        dest_connector_id=dest_connector_id,
        dest_connector_name=dest_connector_name,
        dest_table=dest_table,
    )
    held = _live(data.get(token), now)
    if held is None:
        held = _same_connectors(
            data,
            now,
            workspace=workspace,
            source_connector_id=source_connector_id,
            source_connector_name=source_connector_name,
            source_table=source_table,
            dest_connector_id=dest_connector_id,
            dest_connector_name=dest_connector_name,
            dest_table=dest_table,
        )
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


def _same_connectors(
    data: dict[str, Any],
    now: float,
    *,
    workspace: str,
    source_connector_id: str,
    source_connector_name: str,
    source_table: str,
    dest_connector_id: str,
    dest_connector_name: str,
    dest_table: str,
) -> dict[str, Any] | None:
    """A plan for these connectors, never one that only shares table names.

    An exact token is checked by the caller. This accepts a record whose
    resolved source and destination ids equal the current ones, or a record
    stored under an unresolved spelling when this call uses that same raw ref.
    """
    source_id, source_resolved = _connector_slot(source_connector_id, source_connector_name)
    dest_id, dest_resolved = _connector_slot(dest_connector_id, dest_connector_name)
    raw_source = str(source_connector_id or source_connector_name or "").strip().casefold()
    raw_dest = str(dest_connector_id or dest_connector_name or "").strip().casefold()
    source_table_key = _table(source_table)
    dest_table_key = _table(dest_table)
    for record in data.values():
        live = _live(record, now)
        if live is None or str(live.get("workspace") or "") != workspace:
            continue
        if str(live.get("source_table") or "") != source_table_key:
            continue
        if str(live.get("dest_table") or "") != dest_table_key:
            continue
        stored_source = str(live.get("source_id") or "")
        stored_dest = str(live.get("dest_id") or "")
        if stored_source and stored_dest and source_resolved and dest_resolved:
            if stored_source == source_id and stored_dest == dest_id:
                return live
            continue
        if not stored_source and not stored_dest:
            if str(live.get("source_ref") or "") == raw_source and str(live.get("dest_ref") or "") == raw_dest:
                return live
    return None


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
