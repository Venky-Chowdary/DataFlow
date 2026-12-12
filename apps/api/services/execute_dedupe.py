"""The SDK execute's ``dedupe_key``: honoured like ``start_transfer``'s, never dropped (D402).

``POST /transfer/execute`` had no ``dedupe_key`` field, and its body model
ignores unknown keys. An S3 CSV overwrite sent with ``"dedupe_key": "id"``
ran as a plain overwrite: 31 rows with id 3 twice under "Row fidelity
verified (31 rows)", because nothing on the job said a key was asked for.

The body's ask is stamped on both endpoints, the way ``start_transfer``
stages it, and judged by the plan's own rule before a job exists: a file
overwrite keeps the last row of each key and says so in the response; a key
the route cannot honour is a 422 with the plan's reason. The route's mode is
the effective one (a stream contract's mode wins over the request's), and a
key the source has no column for is a 422 too, when the source's columns can
be read here; the engine refuses it again before any write.
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)

_EQUALITIES = frozenset({"", "exact", "destination"})
_IN_FILE = frozenset({"", "block", "keep_last"})


def keep_last_note(key: str) -> str:
    """The disclosure a keep_last collapse carries (plan, execute response)."""
    return (
        f"Overwrite keeps the last row of each {key}. Inside one file, last is the "
        "last row. Across a folder, last is the file with the greatest modified "
        "time, then the file name. Earlier copies of that key are not written."
    )


def _source_format(request: Any, workspace_id: str) -> str:
    source = request.source
    fmt = str(getattr(source, "format", "") or "").strip()
    if fmt or not getattr(source, "connector_id", None):
        return fmt
    from services.connector_store import get_connector

    saved = get_connector(str(source.connector_id), workspace_id=workspace_id or None)
    return str(getattr(saved, "type", "") or "") if saved is not None else ""


def _source_columns(request: Any, kind: str, fmt: str) -> list[str] | None:
    """The record-batch source's column names, or ``None`` when they cannot be read here.

    An upload is parsed from the bytes in hand; an object is read one row
    (the download is cached for the run). A glob over several objects, a
    table, or a read that fails is left to the engine, which refuses a
    missing key before any write.
    """
    from services.preflight_source_kind import source_is_record_batch

    if not source_is_record_batch(kind, fmt):
        return None
    try:
        content = getattr(request, "source_content", None)
        if content:
            from src.transfer.adapters import parse_file_content
            from src.transfer.engine import resolve_read_options

            _, columns, _ = parse_file_content(
                content, request.source_filename or "upload.csv",
                read_options=resolve_read_options(request))
            return [str(c) for c in columns]
        if kind == "database":
            from src.transfer.adapters import read_source_database

            _, columns, _ = read_source_database(request.source, limit=1, raise_on_truncate=False)
            return [str(c) for c in columns]
    except Exception as exc:  # noqa: BLE001 - unreadable here: the engine checks before writing
        logger.info("dedupe_key column probe skipped: %s", type(exc).__name__)
    return None


def _same_ask(name: str, held: str, value: str) -> bool:
    from services.dedupe_key_columns import normalize_key

    if name == "dedupe_key":
        return normalize_key(held) == normalize_key(value)  # "id, name" is "id,name"
    return held.lower().replace("-", "_") == value.lower()


def resolve_plan_dedupe(
    policies: dict[str, Any],
    *,
    dedupe_key: str = "",
    dedupe_key_equality: str = "",
    in_file_dedupe: str = "",
) -> dict[str, str]:
    """Keep a saved plan's dedupe decision or refuse a contradictory run."""
    supplied = {
        "dedupe_key": dedupe_key,
        "dedupe_key_equality": dedupe_key_equality,
        "in_file_dedupe": in_file_dedupe,
    }
    resolved: dict[str, str] = {}
    for name, value in supplied.items():
        saved = policies.get(name)
        if saved is not None and not isinstance(saved, str):
            raise ValueError(f"Saved plan {name} must be a string; correct the plan before running.")
        held = str(saved or "").strip()
        requested = str(value or "").strip()
        if held and requested and not _same_ask(name, held, requested):
            raise ValueError(
                f"{name} {requested!r} contradicts the saved plan's {name} {held!r}. "
                "Update and revalidate the plan before changing it."
            )
        resolved[name] = requested or held
    return resolved


def apply_execute_dedupe(
    request: Any,
    *,
    dedupe_key: str = "",
    dedupe_key_equality: str = "",
    in_file_dedupe: str = "",
    workspace_id: str = "",
) -> dict[str, Any]:
    """Stamp the body's dedupe ask on both endpoints; the disclosure, or ``{}``.

    Raises ``ValueError`` (a 422) for an unknown value, a key that contradicts
    one already on an endpoint, a key the source has no column for, or a key
    the route cannot honour.
    """
    from services.dedupe_key_columns import normalize_key, parse_key, resolve_key_columns

    key = normalize_key(dedupe_key)
    if str(dedupe_key or "").strip() and not key:
        raise ValueError(f"dedupe_key {dedupe_key!r} names no column. Name the key column(s), or leave it out.")
    equality = str(dedupe_key_equality or "").strip().lower()
    in_file = str(in_file_dedupe or "").strip().lower().replace("-", "_")
    if equality not in _EQUALITIES:
        raise ValueError(f"Unknown dedupe_key_equality {dedupe_key_equality!r}. Use exact or destination.")
    if in_file not in _IN_FILE:
        raise ValueError(f"Unknown in_file_dedupe {in_file_dedupe!r}. Use block or keep_last.")
    if not (key or in_file or equality):
        return {}
    asked = {
        **({"dedupe_key": key} if key else {}),
        **({"dedupe_key_equality": equality} if equality else {}),
        **({"in_file_dedupe": in_file} if in_file else {}),
    }
    for side in (request.source, request.destination):
        extra = dict(getattr(side, "extra", None) or {})
        for name, value in asked.items():
            held = str(extra.get(name) or "").strip()
            if held and not _same_ask(name, held, value):
                raise ValueError(
                    f"{name} {value!r} contradicts {name} {held!r} on the "
                    f"{getattr(side, 'kind', '') or 'endpoint'} endpoint. Name it once."
                )
        side.extra = {**extra, **asked}
    from services.duplicate_policy import _route_sync_mode, declared_dedupe_columns
    from services.preflight_source_kind import dedupe_key_unhonoured_reason, file_overwrite_keep_last

    key = key or ",".join(declared_dedupe_columns(
        dict(request.destination.extra or {}), dict(request.source.extra or {})))
    if not key:
        if in_file == "keep_last":
            from services.duplicate_policy import keep_last_key_columns
            from services.sync_cursor import resolve_sync_contract

            contract = resolve_sync_contract(getattr(request, "stream_contracts", None))
            if not keep_last_key_columns(request, contract):
                raise ValueError(
                    "in_file_dedupe=keep_last was set but no dedupe key is declared. "
                    "Name dedupe_key or a stream contract primary key, or remove keep_last."
                )
        return {}
    kind, fmt = str(request.source.kind or ""), _source_format(request, workspace_id)
    columns = _source_columns(request, kind, fmt)
    note = resolve_key_columns(parse_key(key), columns)[1] if columns else ""
    found = {"dedupe_key": key, **({"dedupe_key_note": note} if note else {})}
    mode = _route_sync_mode(request)  # the effective mode: a stream contract's wins
    reason = dedupe_key_unhonoured_reason(
        source_kind=kind, source_format=fmt, sync_mode=mode, dedupe_key=key, mode_was_explicit=True,
    )
    if reason:
        raise ValueError(reason)
    if in_file:
        from services.duplicate_policy import schedule_dedupe_key_refusal

        # A schedule refuses this pairing at save; /execute refuses it the same way.
        if refusal := schedule_dedupe_key_refusal({"in_file_dedupe": in_file, "dedupe_key": key, "sync_mode": mode}):
            raise ValueError(refusal)
        return {
            **found, **asked,
            **(
                {"in_file_dedupe_note": keep_last_note(key)}
                if in_file == "keep_last" and file_overwrite_keep_last(
                    source_kind=kind, source_format=fmt, sync_mode=mode, dedupe_key=key
                )
                else {}
            ),
        }
    if not file_overwrite_keep_last(source_kind=kind, source_format=fmt, sync_mode=mode, dedupe_key=key):
        return found
    for side in (request.source, request.destination):
        side.extra = {**dict(side.extra or {}), "in_file_dedupe": "keep_last"}
    return {**found, "in_file_dedupe": "keep_last", "in_file_dedupe_note": keep_last_note(key)}
