"""The SDK execute's ``dedupe_key``: honoured like ``start_transfer``'s, never dropped (D402).

``POST /transfer/execute`` had no ``dedupe_key`` field, and its body model
ignores unknown keys. An S3 CSV overwrite sent with ``"dedupe_key": "id"``
ran as a plain overwrite: 31 rows with id 3 twice under "Row fidelity
verified (31 rows)", because nothing on the job said a key was asked for.

The body's ask is stamped on both endpoints, the way ``start_transfer``
stages it, and judged by the plan's own rule before a job exists: a file
overwrite keeps the last row of each key and says so in the response; a key
the route cannot honour is a 422 with the plan's reason.
"""

from __future__ import annotations

from typing import Any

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
    one already on an endpoint, or a key the route cannot honour.
    """
    key = ",".join(p.strip() for p in str(dedupe_key or "").replace(";", ",").split(",") if p.strip())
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
            if held and held.lower().replace("-", "_") != value.lower():
                raise ValueError(
                    f"{name} {value!r} contradicts {name} {held!r} on the "
                    f"{getattr(side, 'kind', '') or 'endpoint'} endpoint. Name it once."
                )
        side.extra = {**extra, **asked}
    from services.duplicate_policy import declared_dedupe_columns
    from services.preflight_source_kind import dedupe_key_unhonoured_reason, file_overwrite_keep_last

    key = key or ",".join(declared_dedupe_columns(
        dict(request.destination.extra or {}), dict(request.source.extra or {})))
    if not key or in_file:
        return {"dedupe_key": key, **asked} if key else {}
    kind, fmt = str(request.source.kind or ""), _source_format(request, workspace_id)
    mode = str(request.sync_mode or "")
    reason = dedupe_key_unhonoured_reason(
        source_kind=kind, source_format=fmt, sync_mode=mode, dedupe_key=key, mode_was_explicit=True,
    )
    if reason:
        raise ValueError(reason)
    if not file_overwrite_keep_last(source_kind=kind, source_format=fmt, sync_mode=mode, dedupe_key=key):
        return {"dedupe_key": key}
    for side in (request.source, request.destination):
        side.extra = {**dict(side.extra or {}), "in_file_dedupe": "keep_last"}
    return {"dedupe_key": key, "in_file_dedupe": "keep_last", "in_file_dedupe_note": keep_last_note(key)}
