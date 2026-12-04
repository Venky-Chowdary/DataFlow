"""Per-transfer duplicate policy.

Three outcomes, one owner:

* ``upsert`` — MERGE / ON CONFLICT DO UPDATE. Default when a business key
  exists and the operator did not ask for duplicates.
* ``dedupe_skip`` — insert-if-not-exists (ON CONFLICT DO NOTHING /
  WHEN NOT MATCHED THEN INSERT). Existing rows stay.
* ``append`` — plain INSERT, duplicates allowed. Only when the operator
  sets ``duplicate_policy=append`` or ``allow_duplicates``.

``full_refresh_append`` stays an insert: two runs land 2N. A schedule that
sets ``duplicate_policy=upsert`` (the schedule default when a key exists)
MERGEs instead. ``skip_duplicates`` inserts only new keys.
"""

from __future__ import annotations

import contextvars
from dataclasses import dataclass
from typing import Any

_MATCH = contextvars.ContextVar("df_duplicate_match_action", default="update")
_ORDER = contextvars.ContextVar("df_duplicate_order_column", default="")
# True while a write runs under an explicit append policy (duplicate_policy=append
# or allow_duplicates): repeated keys are the operator's choice, so the writer's
# CREATE must not turn the declared key into a unique constraint.
_ROWS_ALLOWED = contextvars.ContextVar("df_duplicate_rows_allowed", default=False)

# incremental_append is cursor-bounded: only rows after the watermark are
# written. Rewriting it to a full-file upsert reloaded the history (the
# file incremental tests). full_refresh_append / append with a key is the
# path that turned 25 rows into 50.
_APPEND_SYNC = frozenset(
    {
        "full_refresh_append",
        "append",
    }
)


class DuplicatePolicyError(ValueError):
    """The requested policy cannot be applied on this route."""


@dataclass(frozen=True)
class DuplicateDecision:
    policy: str
    write_mode: str
    match_action: str
    explicit: bool
    reason: str


def validate_schedule_file_policy(
    duplicate_policy: str | None,
    in_file_dedupe: str | None = "block",
    *,
    primary_key: str = "",
) -> tuple[str, str]:
    """Reject an unknown schedule policy. Empty policy stays empty.

    Upsert and skip-duplicates need a key. Append is the explicit opt-in
    that keeps duplicate rows. In-file dedupe is ``block`` or ``keep_last``.
    """
    policy = normalize_duplicate_policy(duplicate_policy)
    if policy and policy not in {"upsert", "dedupe_skip", "append"}:
        raise DuplicatePolicyError(
            f"Unknown duplicate_policy {duplicate_policy!r}. "
            "Use upsert, skip_duplicates, or append."
        )
    dedupe = (in_file_dedupe or "block").strip().lower().replace("-", "_")
    if dedupe in {"last", "last_wins"}:
        dedupe = "keep_last"
    if dedupe not in {"block", "keep_last"}:
        raise DuplicatePolicyError(
            f"Unknown in_file_dedupe {in_file_dedupe!r}. Use block or keep_last."
        )
    if policy in {"upsert", "dedupe_skip"} and not str(primary_key or "").strip():
        raise DuplicatePolicyError(
            "Upsert and skip_duplicates need a primary key. "
            "Declare one, or choose append to allow duplicate rows."
        )
    return policy, dedupe


def route_duplicate_options(*extras: Any) -> dict[str, str]:
    """``in_file_dedupe`` / ``duplicate_policy`` the route chose, from the first
    extra (source, then destination) that names each.

    Validate reads them through ``preflight_file_plan`` and the file writer
    reads ``destination.extra``; the engine stamps this answer on the
    destination so both see one choice. A ``keep_last`` set on the source alone
    used to clear Validate while the writer loaded every copy.
    """
    from services.preflight_file_plan import _plan_duplicate_policy, _plan_in_file_dedupe

    configs = [e for e in extras if isinstance(e, dict)]
    out: dict[str, str] = {}
    dedupe = _plan_in_file_dedupe(*configs)
    if dedupe:
        out["in_file_dedupe"] = dedupe
    policy = _plan_duplicate_policy(*configs)
    if policy:
        out["duplicate_policy"] = policy
    return out


def request_duplicate_option(request: Any) -> dict[str, str]:
    """The request-level ``duplicate_policy`` / ``allow_duplicates`` as a route extra."""
    policy = normalize_duplicate_policy(str(getattr(request, "duplicate_policy", "") or ""))
    if not policy and bool(getattr(request, "allow_duplicates", False)):
        policy = "append"
    return {"duplicate_policy": policy} if policy else {}


def stamp_route_duplicate_options(request: Any) -> None:
    """Put the route's one duplicate choice on the destination before any write.

    Validate stamped it there too (``engine_preflight``), but only when it ran:
    ``skip_preflight=True`` with ``duplicate_policy='skip_duplicates'`` on the
    request or the source left the writers (COPY and row path) without it, so
    the stored rows were merged over under a green Gate-8.
    """
    dest = getattr(request, "destination", None)
    if dest is None:
        return
    extra = dict(getattr(dest, "extra", None) or {})
    options = route_duplicate_options(
        dict(getattr(getattr(request, "source", None), "extra", None) or {}),
        extra,
        request_duplicate_option(request),
    )
    # An alias the destination already carries (``skip_duplicates`` for
    # ``dedupe_skip``) is the same choice: keep the operator's own spelling,
    # which the run summary and the parity evidence repeat back to them.
    changed = {k: v for k, v in options.items() if not _same_route_option(extra, k, v)}
    if changed:
        extra.update(changed)
        dest.extra = extra
    _stamp_declared_dedupe_key(request)


def _route_sync_mode(request: Any) -> str:
    from services.sync_cursor import resolve_effective_sync_mode, resolve_sync_contract

    contract = resolve_sync_contract(getattr(request, "stream_contracts", None))
    return resolve_effective_sync_mode(
        str(getattr(request, "sync_mode", "") or ""),
        getattr(contract, "sync_mode", None) if contract else None,
    )


def _stamp_declared_dedupe_key(request: Any) -> None:
    """A declared ``dedupe_key`` is honoured on the write, not only proven after it (D402).

    The file writer reads the key from ``destination.extra``; a key declared on
    the source alone refused a stamped keep_last ("no dedupe key is declared").
    A record-batch overwrite with the key and no in-file choice keeps the last
    row of each key, the collapse ``start_transfer`` stamps: a run that named
    only ``dedupe_key`` wrote every copy and kept them on the destination.
    """
    source = getattr(request, "source", None)
    dest = getattr(request, "destination", None)
    if source is None or dest is None:
        return
    src_extra = dict(getattr(source, "extra", None) or {})
    dst_extra = dict(getattr(dest, "extra", None) or {})
    keys = declared_dedupe_columns(dst_extra, src_extra)
    if not keys:
        return
    stamped = {} if str(dst_extra.get("dedupe_key") or "").strip() else {"dedupe_key": ",".join(keys)}
    equality = str(src_extra.get("dedupe_key_equality") or "").strip()
    if equality and not str(dst_extra.get("dedupe_key_equality") or "").strip():
        stamped["dedupe_key_equality"] = equality
    from services.preflight_source_kind import file_overwrite_keep_last

    if not route_duplicate_options(src_extra, dst_extra).get("in_file_dedupe") and file_overwrite_keep_last(
        source_kind=str(getattr(source, "kind", "") or ""),
        source_format=str(getattr(source, "format", "") or ""),
        sync_mode=_route_sync_mode(request),
        dedupe_key=",".join(keys),
    ):
        stamped["in_file_dedupe"] = "keep_last"
        source.extra = {**src_extra, "in_file_dedupe": "keep_last"}
    if stamped:
        dest.extra = {**dst_extra, **stamped}


def declared_dedupe_refusal(request: Any) -> str:
    """Why a declared ``dedupe_key`` would be written unhonoured, or "" (D402).

    Run after :func:`stamp_route_duplicate_options`. A record-batch source on
    an insert mode (append) with no in-file choice and no keyed duplicate
    policy keeps every copy of the key: the run refuses before any write, with
    the plan's own reason, instead of landing both copies.
    """
    source = getattr(request, "source", None)
    extras = (
        dict(getattr(source, "extra", None) or {}),
        dict(getattr(getattr(request, "destination", None), "extra", None) or {}),
    )
    keys = declared_dedupe_columns(*extras)
    if not keys:
        return ""
    options = route_duplicate_options(*extras, request_duplicate_option(request))
    if options.get("in_file_dedupe") or options.get("duplicate_policy") in {"upsert", "dedupe_skip"}:
        return ""
    from services.preflight_source_kind import dedupe_key_unhonoured_reason, source_is_record_batch

    kind, fmt = str(getattr(source, "kind", "") or ""), str(getattr(source, "format", "") or "")
    if not source_is_record_batch(kind, fmt):
        return ""  # a table: Validate owns that refusal and Gate-8 proves the key
    return dedupe_key_unhonoured_reason(
        source_kind=kind, source_format=fmt, sync_mode=_route_sync_mode(request),
        dedupe_key=",".join(keys), mode_was_explicit=True,
    )


def _same_route_option(extra: dict[str, Any], key: str, value: Any) -> bool:
    current = extra.get(key)
    if key == "duplicate_policy":
        return normalize_duplicate_policy(str(current or "")) == value
    return current == value


def route_keyed_duplicate_policy(request: Any) -> bool:
    """The route chose ``dedupe_skip`` / ``upsert``: a stored key resolves on the key."""
    extra = getattr(getattr(request, "destination", None), "extra", None) or {}
    policy = normalize_duplicate_policy(
        str(extra.get("duplicate_policy") or getattr(request, "duplicate_policy", "") or "")
    )
    return policy in {"dedupe_skip", "upsert"}


def copy_cannot_keep_stored_rows(destination: Any) -> bool:
    """``dedupe_skip`` keeps a stored key's row; the engine COPY merge updates it.

    The staged COPY upsert (``services.copy_upsert``) has one merge statement,
    ``ON CONFLICT … DO UPDATE``: a same-server skip_duplicates run overwrote
    the very rows it was told to keep, under a green Gate-8. Such a run takes
    the row path, which skips stored keys and verifies around them.
    """
    extra = getattr(destination, "extra", None) or {}
    return normalize_duplicate_policy(str(extra.get("duplicate_policy") or "")) == "dedupe_skip"


def summary_keyed_duplicate_policy(summary: Any) -> bool:
    """The write resolved stored keys by the route's dedupe_skip / upsert choice."""
    raw = (summary or {}).get("duplicate_policy") if isinstance(summary, dict) else ""
    return normalize_duplicate_policy(str(raw or "")) in {"dedupe_skip", "upsert"}


def keyed_policy_key_columns(
    *,
    contract_primary_key: str | None,
    destination_pk_columns: list[str] | None,
    mappings: list[dict] | None,
) -> list[str]:
    """Destination columns a dedupe_skip / upsert append matches stored rows on.

    The engine's order: the stream contract's declared key (source names, mapped
    to their targets), else the key the destination table itself declares. A
    name-inferred or whole-row identity is not a key the writer can match on.
    """
    targets = {
        str(m.get("source") or "").strip().casefold(): str(m.get("target") or "").strip()
        for m in (mappings or [])
        if isinstance(m, dict) and m.get("source") and m.get("target")
    }
    declared = [
        part.strip()
        for part in str(contract_primary_key or "").replace(";", ",").split(",")
        if part.strip()
    ]
    if declared:
        mapped = [targets.get(col.casefold(), "") for col in declared]
        return mapped if all(mapped) else []
    mapped_targets = set(targets.values())
    dest_keys = [str(c).strip() for c in (destination_pk_columns or []) if str(c).strip()]
    return dest_keys if dest_keys and all(c in mapped_targets for c in dest_keys) else []


SKIPPED_IDENTITY_KEYS_CAP = 100_000


def merge_skipped_identity_keys(prev: Any, incoming: Any) -> dict[str, Any]:
    """Every batch's kept keys (dedupe_skip), not only the last batch's.

    Past the cap the list is marked truncated: reconcile then cannot exclude
    every kept key and grades the run on what it has (fails closed).
    """
    prev = prev if isinstance(prev, dict) else {}
    incoming = incoming if isinstance(incoming, dict) else {}
    keys = [*(prev.get("skipped_identity_keys") or []), *(incoming.get("skipped_identity_keys") or [])]
    if not keys:
        return {}
    out: dict[str, Any] = {"skipped_identity_keys": [str(k) for k in keys[:SKIPPED_IDENTITY_KEYS_CAP]]}
    if len(keys) > SKIPPED_IDENTITY_KEYS_CAP or prev.get("skipped_identity_keys_truncated"):
        out["skipped_identity_keys_truncated"] = True
    return out


def rows_without_kept_keys(
    rows: list, target_cols: list[str], key_cols: list[str] | None, kept: Any
) -> list:
    """Drop rows whose key a dedupe_skip write left stored (writer key markers)."""
    kept_set = kept if isinstance(kept, (set, frozenset)) else {str(k) for k in (kept or [])}
    keys = list(key_cols or [])
    if not kept_set or not keys or any(c not in target_cols for c in keys):
        return rows
    indexes = [target_cols.index(c) for c in keys]
    out = []
    for row in rows:
        if isinstance(row, dict):
            values = [row.get(c) for c in keys]
        else:
            values = [row[i] if i < len(row) else None for i in indexes]
        parts = ["" if v is None else str(v).strip() for v in values]
        marker = parts[0] if len(parts) == 1 else "\x1f".join(parts)
        if marker not in kept_set:
            out.append(row)
    return out


def with_duplicate_route_option(probe_cfg: Any, *extras: Any) -> Any:
    """Destination probe config carrying the route's duplicate choice.

    Validate reads the plan's duplicate policy from this config, so the choice
    Studio/MCP sent in the destination options must ride on it, exactly as the
    engine stamps it before Execute's own preflight.
    """
    if not probe_cfg:
        return probe_cfg or None
    options = route_duplicate_options(*[dict(e) for e in extras if isinstance(e, dict)])
    if not options:
        return probe_cfg
    from services.secret_config import RedactedConfig

    merged = {**dict(probe_cfg), **options}
    return RedactedConfig(merged) if isinstance(probe_cfg, RedactedConfig) else merged


def keep_last_reads_whole(request: Any) -> bool:
    """A record-batch source (file, S3/GCS/ADLS/SFTP object) asked for keep_last.

    Object-store sources are ``kind=database`` and record-batch
    (``preflight_source_kind.source_is_record_batch``), so Validate accepts
    keep_last for them; the table stream does not collapse, so such a run
    reads the batch whole on the buffered route, where
    :func:`keep_last_records` collapses it (QA C2 review 3).
    """
    from services.preflight_source_kind import source_is_record_batch

    source = getattr(request, "source", None)
    if not source_is_record_batch(
        str(getattr(source, "kind", "") or ""), str(getattr(source, "format", "") or "")
    ):
        return False
    if multi_stream_keep_last_refusal(
        str(getattr(source, "format", "") or ""), getattr(request, "stream_contracts", None)
    ):
        return False  # the multi-stream runner refuses it (fail closed)
    options = route_duplicate_options(
        dict(getattr(source, "extra", None) or {}),
        dict(getattr(getattr(request, "destination", None), "extra", None) or {}),
    )
    return options.get("in_file_dedupe") == "keep_last"


def multi_stream_keep_last_refusal(source_format: str, stream_contracts: Any) -> str:
    """Why keep_last cannot run on a multi-object record-batch read, or "".

    keep_last on an object store collapses one object read whole (the
    buffered route, :func:`keep_last_reads_whole`). A run that selects two or
    more objects is streamed object by object without that collapse, and the
    buffered route reads only one — so it is refused at Validate and at
    schedule save, and the runner fails closed (QA C2 review 3, A2).
    """
    from services.preflight_source_kind import source_is_record_batch
    from services.sync_cursor import resolve_selected_sync_contracts

    if not source_is_record_batch("database", source_format):
        return ""
    contracts = [c for c in stream_contracts or [] if isinstance(c, dict)]
    selected = resolve_selected_sync_contracts(contracts)
    if len(selected) < 2:
        return ""
    return (
        f"in_file_dedupe=keep_last collapses one object read whole; this run "
        f"selects {len(selected)} objects, which are streamed one by one without "
        "that collapse, so it is not applied. Run each object as its own transfer "
        "(one selected stream) with keep_last, or remove the duplicate keys at the "
        "source."
    )


def keep_last_records(request: Any, records: list[dict], schema: Any = None) -> list[dict]:
    """The buffered route's keep_last: the same collapse the file stream runs.

    ``file_stream`` collapses through :func:`iter_keep_last`; a file the engine
    reads whole (priority/limit, staging, mirror) is collapsed here, before
    the write and before Gate-8 hashes ``records``. A table is never collapsed
    here — Validate refuses keep_last on one (``KEEP_LAST_TABLE_REFUSAL``).
    """
    if not records or not keep_last_reads_whole(request):
        return records
    from services.sync_cursor import resolve_sync_contract

    contract = resolve_sync_contract(getattr(request, "stream_contracts", None))
    keys = keep_last_key_columns(request, contract)
    if not keys:
        raise ValueError(
            "in_file_dedupe=keep_last was set but no dedupe key is declared, "
            "so both copies of a repeated key would be written. Name dedupe_key, "
            "or remove keep_last."
        )
    from services.dedupe_equality import collapse_for_destination

    source = getattr(request, "source", None)
    dest = getattr(request, "destination", None)
    created_key = _keys_are_contract_key(keys, contract)
    keys, numeric = resolve_collapse_keys(
        keys, records, destination=dest, column_types=schema, mappings=getattr(request, "mappings", None))
    # D402: collapse under the key equality the destination will hold.
    collapsed = collapse_for_destination(
        list(records), keys, destination=dest, mappings=getattr(request, "mappings", None),
        extras=(dict(getattr(source, "extra", None) or {}), dict(getattr(dest, "extra", None) or {})),
        created_key=created_key, canon_cols=numeric,
    )
    repeated = duplicate_keys_remaining(collapsed, keys, canon_cols=numeric)
    if repeated:
        shown = ", ".join(str(item) for item in repeated[:3])
        raise ValueError(
            "keep_last did not collapse the declared key "
            f"({shown}). Duplicate keys were not written."
        )
    return collapsed


def declared_dedupe_columns(*extras: Any) -> list[str]:
    """The operator's dedupe key, from route extras, when the contract has none."""
    for extra in extras:
        if not isinstance(extra, dict):
            continue
        raw = str(extra.get("dedupe_key") or extra.get("in_file_dedupe_key") or "")
        parts = [part.strip() for part in raw.replace(";", ",").split(",") if part.strip()]
        if parts:
            return parts
    return []


def keep_last_key_columns(request: Any, contract: Any = None) -> list[str]:
    """Columns keep_last collapses on: the declared dedupe key, else the contract key.

    The operator's dedupe_key is the explicit ask. A stored contract key can be
    older (a schedule whose dedupe_key was edited after it was planned, D402).
    """
    source = getattr(request, "source", None)
    dest = getattr(request, "destination", None)
    from services.dedupe_key_columns import RESOLVED_KEY, parse_key

    resolved = parse_key(dict(getattr(dest, "extra", None) or {}).get(RESOLVED_KEY))
    if resolved:
        return resolved  # the declared key as the source spells it (resolve_collapse_keys)
    declared = declared_dedupe_columns(
        dict(getattr(source, "extra", None) or {}),
        dict(getattr(dest, "extra", None) or {}),
    )
    if declared:
        return declared
    has_key = contract is not None and hasattr(contract, "primary_key_columns")
    return list(contract.primary_key_columns()) if has_key else []


def duplicate_keys_remaining(rows: list[dict], key_columns: list[str], canon_cols: Any = None) -> list[tuple]:
    """Key identities that still occur twice after a collapse. NULL keys are kept."""
    from services.dedupe_key_columns import canonical_key_value
    from services.value_serializer import is_reader_null_cell

    numeric = set(canon_cols or ())
    keys = [str(col) for col in key_columns if str(col).strip()]
    seen: set[tuple] = set()
    repeated: list[tuple] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        raw = tuple(row.get(col) for col in keys)
        if any(value is None or is_reader_null_cell(value) for value in raw):
            continue
        identity = tuple(canonical_key_value(v) if c in numeric else v for c, v in zip(keys, raw))
        if identity in seen and identity not in repeated:
            repeated.append(identity)
        seen.add(identity)
    return repeated


def schedule_keep_last_refusal(payload: Any) -> str:
    """Why a schedule's keep_last can never run, or "" — the same rule as Validate.

    A schedule always stamps ``in_file_dedupe`` (``block`` / ``keep_last``) on
    every run. keep_last on a table read that does not define a last copy
    (``data_integrity.keep_last_table_refusal``) failed every beat; it is
    refused at save instead (REST, MCP create_schedule and GitOps all save
    through ``schedule_store``). A record-batch source, or one whose connector
    cannot be resolved here, is left to Validate.
    """
    data = dict(payload or {})
    dedupe = str(data.get("in_file_dedupe") or "").strip().lower().replace("-", "_")
    if dedupe not in {"keep_last", "last", "last_wins"}:
        return ""
    from services.preflight_source_kind import source_is_record_batch

    src_type = str(data.get("source_type") or "")
    if not src_type and data.get("source_connector_id"):
        try:
            from services.connector_store import get_connector

            found = get_connector(str(data["source_connector_id"]))
            src_type = str(getattr(found, "type", "") or (found or {}).get("type", "") if found else "")
        except Exception:  # noqa: BLE001 — unresolved: Validate decides
            return ""
    if not src_type:
        return ""
    if source_is_record_batch("database", src_type):
        return multi_stream_keep_last_refusal(src_type, data.get("stream_contracts"))
    table = str(data.get("source_table") or "")
    contracts = [c for c in data.get("stream_contracts") or [] if isinstance(c, dict)] or [{
        "name": table, "selected": True, "cursor_field": str(data.get("cursor_column") or ""),
    }]
    from services.data_integrity import keep_last_table_refusal

    return keep_last_table_refusal(
        str(data.get("sync_mode") or "full_refresh_overwrite"),
        stream_contracts=contracts, source_type=src_type, stream_name=table,
    )


def _dedupe_key_text(raw: Any) -> str:
    if isinstance(raw, (list, tuple)):
        raw = ",".join(str(part) for part in raw)
    parts = [p.strip() for p in str(raw or "").replace(";", ",").split(",") if p.strip()]
    return ",".join(parts)


def schedule_dedupe_key_refusal(payload: Any) -> str:
    """Why a schedule's stored dedupe options disagree with its run, or "" (D402).

    keep_last needs a key to collapse on (the dedupe key, the schedule key or
    a stream contract key): without one every beat failed "no dedupe key
    declared". A dedupe key on an overwrite or append with ``block`` is the
    D402 false pass: the key was accepted and both copies were written.
    """
    data = dict(payload or {})
    dedupe = str(data.get("in_file_dedupe") or "block").strip().lower().replace("-", "_")
    key = _dedupe_key_text(data.get("dedupe_key"))
    contract_key = any(
        isinstance(c, dict) and str(c.get("primary_key") or "").strip()
        for c in data.get("stream_contracts") or []
    )
    if dedupe == "keep_last" and not (key or str(data.get("primary_key") or "").strip() or contract_key):
        return (
            "in_file_dedupe=keep_last needs the key it keeps the last row of. "
            "Set dedupe_key (or a primary key), or use in_file_dedupe=block."
        )
    from services.sync_cursor import normalize_sync_mode

    mode = normalize_sync_mode(str(data.get("sync_mode") or ""), default="")
    if key and dedupe != "keep_last" and mode in {
        "full_refresh_overwrite", "overwrite", "full_refresh_append", "append",
    }:
        return (
            f"dedupe_key {key!r} with in_file_dedupe=block would write both copies of a "
            f"repeated key on {mode}. Set in_file_dedupe=keep_last (the last row of each "
            "key is written, and the plan says so), or clear dedupe_key."
        )
    return ""


def follow_dedupe_key_edit(
    contracts: Any, old_key: Any, new_key: Any, *, primary_key: Any = ""
) -> tuple[list[dict], str]:
    """Stream contracts (and a schedule key) that were the dedupe key follow its edit.

    The plan binds ``dedupe_key`` as the stream's key too, and an upsert
    schedule's key is that same dedupe key. Editing the dedupe key alone left
    the stale contract key deciding the collapse and the identity gate, or
    moved the contract key while the upsert key stayed (D402). Both move
    together; a key that was not the dedupe key stays. Returns the contracts
    and the schedule's primary key.
    """
    old, new = _dedupe_key_text(old_key), _dedupe_key_text(new_key)
    pk = str(primary_key or "")
    if old and _dedupe_key_text(pk) == old:
        pk = new
    out: list[dict] = []
    for raw in contracts or []:
        row = dict(raw) if isinstance(raw, dict) else raw
        if old and isinstance(row, dict) and _dedupe_key_text(row.get("primary_key")) == old:
            listed = isinstance(row.get("primary_key"), (list, tuple))
            row["primary_key"] = new.split(",") if listed and new else new
        out.append(row)
    return out, pk


def schedule_dedupe_from_plan(
    plan: dict[str, Any], *, in_file_dedupe: str, dedupe_key: str, primary_key: str
) -> dict[str, str]:
    """The dedupe fields a schedule stores so each run does what its plan said (D402).

    The one-off plan turns ``dedupe_key`` on a file overwrite into keep_last on
    that key. A schedule saved ``block`` and the key as its upsert identity, so
    every run refused the file the plan had accepted. ``in_file_dedupe`` empty
    follows the plan; an explicit ``block`` against a keep_last plan is refused.
    """
    asked = str(in_file_dedupe or "").strip().lower().replace("-", "_")
    key = _dedupe_key_text(plan.get("dedupe_key") or dedupe_key)
    if plan.get("in_file_dedupe") == "keep_last":
        if asked == "block":
            raise DuplicatePolicyError(
                f"dedupe_key {key!r} asks for the last row of each key "
                "(in_file_dedupe=keep_last); in_file_dedupe=block refuses that file. "
                "Remove one of the two."
            )
        # The key names copies to drop, not an identity to upsert on: an
        # explicit primary key stays, a key the plan took from dedupe_key does not.
        return {"in_file_dedupe": "keep_last", "dedupe_key": key, "primary_key": str(primary_key or "")}
    identity = str((plan.get("data_rules") or {}).get("upsert_key") or primary_key or "")
    key = _dedupe_key_text(dedupe_key)
    if key and not asked and _keyed_file_plan(plan):
        # A one-off upsert collapses a file's repeated keys on that key, last row
        # wins. A schedule stamps block or keep_last on every beat, so it stores
        # keep_last on the same key: the beat does what the one-off did.
        return {"in_file_dedupe": "keep_last", "dedupe_key": key, "primary_key": identity or key}
    return {"in_file_dedupe": asked or "block", "dedupe_key": key, "primary_key": identity}


def _keyed_file_plan(plan: dict[str, Any]) -> bool:
    from services.preflight_source_kind import source_is_record_batch
    from services.sync_cursor import normalize_sync_mode

    source = plan.get("source") or {}
    mode = normalize_sync_mode(str(plan.get("sync_mode") or ""), default="")
    return mode in {"upsert", "incremental_deduped"} and source_is_record_batch(
        str(source.get("kind") or "database"), str(source.get("type") or source.get("format") or "")
    )


def normalize_duplicate_policy(raw: str | None) -> str:
    text = (raw or "").strip().lower().replace("-", "_").replace(" ", "_")
    aliases = {
        "merge": "upsert",
        "update": "upsert",
        "on_conflict_update": "upsert",
        "skip": "dedupe_skip",
        "skip_duplicates": "dedupe_skip",
        "insert_if_not_exists": "dedupe_skip",
        "do_nothing": "dedupe_skip",
        "ignore": "dedupe_skip",
        "allow_duplicates": "append",
        "insert": "append",
    }
    return aliases.get(text, text)


def resolve_duplicate_policy(
    *,
    duplicate_policy: str = "",
    allow_duplicates: bool = False,
    sync_mode: str = "",
    business_key: bool = False,
    write_mode: str = "",
) -> DuplicateDecision:
    """Choose write mode and match action for this transfer."""
    explicit = normalize_duplicate_policy(duplicate_policy)
    if allow_duplicates and not explicit:
        explicit = "append"
    caller = (write_mode or "").strip().lower()

    if explicit == "append":
        return DuplicateDecision(
            "append",
            "insert",
            "update",
            True,
            "Append was chosen explicitly — duplicate rows are allowed.",
        )
    if explicit == "dedupe_skip":
        if not business_key:
            raise DuplicatePolicyError(
                "Skip duplicates needs a business key. Declare a primary key, "
                "or choose append to allow duplicate rows."
            )
        return DuplicateDecision(
            "dedupe_skip",
            "upsert",
            "skip",
            True,
            "Skip duplicates — existing keys stay, new keys insert.",
        )
    if explicit == "upsert":
        if not business_key:
            raise DuplicatePolicyError(
                "Upsert needs a business key. Declare a primary key, "
                "or choose append to allow duplicate rows."
            )
        return DuplicateDecision(
            "upsert",
            "upsert",
            "update",
            True,
            "Upsert on the business key — existing rows update, new rows insert.",
        )
    if explicit and explicit not in {"upsert", "dedupe_skip", "append"}:
        raise DuplicatePolicyError(
            f"Unknown duplicate_policy {duplicate_policy!r}. "
            "Use upsert, dedupe_skip, or append."
        )

    # full_refresh_append is already an explicit sync mode: two runs land 2N.
    # Rewriting it to upsert failed Gate-8 (dest Δ 0) and the sync-mode matrix.
    # Upsert and skip-duplicates apply when duplicate_policy names them.
    if caller == "upsert" and business_key:
        return DuplicateDecision(
            "upsert",
            "upsert",
            "update",
            False,
            "Upsert on the business key.",
        )
    from services.sync_cursor import is_append_sync

    # Owner decision R6: every append keeps every version of a key, the
    # incremental one included (Airbyte incremental append, Fivetran history
    # loads). Its watermark overlap is dropped against the destination before
    # the write (the boundary-peer drop), never merged on the key, so its
    # CREATE leaves the key unenforced like full_refresh_append's and puts a
    # plain non-unique index on it instead (schema_fidelity). A table created
    # earlier with a key keeps it; a repeated key there is still refused before
    # any write, naming the remedy (incremental_upsert, duplicate_policy upsert).
    append_sync = caller != "upsert" and is_append_sync(sync_mode or "")
    return DuplicateDecision(
        "append" if caller != "upsert" else "upsert",
        caller or "insert",
        "update",
        False,
        APPEND_SYNC_REASON if append_sync else "",
    )


def schedule_default_duplicate_policy(
    sync_mode: str, primary_key: str, *, created_before_r6: bool = False
) -> str:
    """The duplicate policy a schedule runs with when it names none.

    A keyed schedule merges on its key (upsert) — but not an incremental_append
    created from R6 on: an append never merges. Defaulting it to upsert silently
    turned a keyed incremental_append schedule into a merge, while the same
    route run once refuses a changed key loudly ("Destination already stores
    these keys", D395). A schedule that wants one row per key says so: an
    upsert / incremental_deduped mode, or ``duplicate_policy`` upsert.

    ``created_before_r6``: a keyed incremental_append schedule that existed
    before R6 ran as upsert and keeps doing so (owner decision: existing
    schedules must not break). The store stamps it with an explicit upsert on
    first read (``services.schedule_policy_upgrade``); this default covers a copy
    read before that stamp was saved. (A keyed full_refresh_append schedule
    keeps its upsert default; changing it would land a full copy per beat.)
    """
    if not str(primary_key or "").strip():
        return ""
    from services.sync_cursor import normalize_sync_mode

    if normalize_sync_mode(sync_mode or "", default="") == "incremental_append" and not created_before_r6:
        return ""
    return "upsert"


#: The implicit decision of an append sync mode: each run inserts its rows
#: again (two runs land 2N; an incremental append lands each new version), so a
#: declared key is not enforced on the CREATE — the same table the fast path
#: creates (MYSQL-DEF-1, owner decision R6) — and gets a non-unique index.
APPEND_SYNC_REASON = "Append sync mode: every run inserts its rows again."


def set_match_action(action: str, *, duplicates_allowed: bool = False):
    return (
        _MATCH.set("skip" if (action or "").strip().lower() == "skip" else "update"),
        _ROWS_ALLOWED.set(bool(duplicates_allowed)),
    )


def reset_match_action(token) -> None:
    match_token, rows_token = token
    _ROWS_ALLOWED.reset(rows_token)
    _MATCH.reset(match_token)


def restores_match_action(fn):
    """Decorator: the match action and duplicates-allowed flag never outlive ``fn``.

    ``stream_write._write_batch`` resets them only on its normal return paths;
    a writer that raised (or a destination branch with no reset) left the flag
    set for the next write in the same thread, so a later create-new append
    silently withheld its declared key (QA1 x MYSQL-DEF-1 in CI shard 5).
    """
    import functools

    @functools.wraps(fn)
    def _wrapped(*args, **kwargs):
        match, rows = _MATCH.get(), _ROWS_ALLOWED.get()
        try:
            return fn(*args, **kwargs)
        finally:
            if _MATCH.get() != match:
                _MATCH.set(match)
            if _ROWS_ALLOWED.get() != rows:
                _ROWS_ALLOWED.set(rows)

    return _wrapped


def duplicates_allowed(decision: "DuplicateDecision | None") -> bool:
    """The operator explicitly allowed repeated keys (append / allow_duplicates)."""
    return bool(decision is not None and decision.explicit and decision.policy == "append")


_PK_REQUIRED_CACHE: dict[tuple, tuple[float, bool]] = {}


def _mysql_requires_primary_key(cfg: Any) -> bool:
    """``sql_require_primary_key`` (or an unreadable answer) on this MySQL; cached 60 s."""
    import time

    cfg = dict(cfg or {})
    key = tuple(str(cfg.get(k) or "") for k in ("host", "port", "database", "username", "connection_string"))
    hit = _PK_REQUIRED_CACHE.get(key)
    if hit and time.monotonic() - hit[0] < 60:
        return hit[1]
    from services.dest_require_primary_key import server_requires_primary_key

    answer = server_requires_primary_key(cfg)
    required = bool(getattr(answer, "variable", "") or getattr(answer, "unreadable", ""))
    _PK_REQUIRED_CACHE[key] = (time.monotonic(), required)
    return required


def create_allows_repeated_keys(decision: "DuplicateDecision | None", dest_type: str, cfg: Any) -> bool:
    """Whether a create-new for this write leaves the declared key unenforced.

    An explicit append policy always does. A plain append sync mode does too
    (two runs land 2N rows): the fast path's CREATE never carried the key, so
    the row path withholding it is the same table on every route (MYSQL-DEF-1:
    with local_infile=OFF the row path enforced it and the second append was
    refused). The one exception is a MySQL server that requires a PRIMARY KEY
    (``sql_require_primary_key``): there the declared key is the only key a
    CREATE can have.
    """
    if duplicates_allowed(decision):
        return True
    if decision is None or decision.explicit or decision.reason != APPEND_SYNC_REASON:
        return False
    from services.dialect_profiles import normalize_driver

    if (normalize_driver(str(dest_type or "")) or str(dest_type or "")).lower() == "mysql":
        return not _mysql_requires_primary_key(cfg)
    return True


def current_duplicates_allowed() -> bool:
    return _ROWS_ALLOWED.get()


def current_match_action() -> str:
    return _MATCH.get()


def set_order_column(name: str):
    return _ORDER.set((name or "").strip())


def reset_order_column(token) -> None:
    _ORDER.reset(token)


def current_order_column() -> str:
    return _ORDER.get()


def latest_version_per_key(
    rows: list[dict],
    *,
    cursor_column: str,
    key_columns: list[str],
) -> list[dict]:
    """One row per key — the one an ordered upsert keeps.

    The writer reads ``ORDER BY cursor, key`` and keeps the last copy of a key
    it sees. Ranking a population the same way needs the watermark's typed
    comparison (``services.sync_cursor.compare_cursor_values``: ``999`` before
    ``1000``, instants by value, NULL lowest) with the key as the tie-break;
    sorting the wire text ranked ``"999"`` above ``"1000"`` and let a NULL
    cursor win. Equal ``(cursor, key)`` keep arrival order (stable sort): two
    versions with the same cursor and key are not provably ordered on either
    side, so the survivor here is the last one *this* read saw, which matches
    the writer only when both reads returned them in the same order. Then
    :func:`collapse_keep_last`.
    """
    from functools import cmp_to_key

    from services.sync_cursor import compare_cursor_values
    from services.value_serializer import is_reader_null_cell

    keys = [str(c) for c in key_columns if str(c or "").strip()]
    if not rows or not keys:
        return list(rows)

    def _typed(value: Any) -> str | None:
        return None if value is None or is_reader_null_cell(value) else str(value)

    ordered = list(rows)
    if cursor_column:
        def _writer_order(a: dict, b: dict) -> int:
            by_cursor = compare_cursor_values(_typed(a.get(cursor_column)), _typed(b.get(cursor_column)))
            if by_cursor:
                return by_cursor
            for col in keys:
                by_key = compare_cursor_values(_typed(a.get(col)), _typed(b.get(col)))
                if by_key:
                    return by_key
            return 0

        ordered = sorted(ordered, key=cmp_to_key(_writer_order))
    kept, _dropped = collapse_keep_last(ordered, keys)
    return kept


def duplicate_key_token(value: Any, dest_db: str = "") -> str:
    """Literal key text. NULL is a sentinel that does not collapse.

    Equality is not guessed from the engine name. MySQL 8's default
    ``utf8mb4_0900_ai_ci`` is accent-insensitive and ``NO PAD`` (``'a'`` and
    ``'a '`` are different keys). SQL Server pads trailing spaces and not
    tabs. :func:`services.collation_equality.collapse_destination_equal_keys`
    asks the destination, using the column's collation, which pairs are the
    same key (D391). ``dest_db`` is accepted so existing callers keep working.
    """
    del dest_db
    if value is None:
        return "\x00NULL\x00"
    return value if isinstance(value, str) else str(value)


def collapse_keep_last(
    rows: list[dict],
    key_columns: list[str],
    key_fn: Any = None,
    canon_cols: Any = None,
) -> tuple[list[dict], int]:
    """Keep the last row for each key. Earlier copies are not a second insert.

    ``block`` is the other in-file choice: the caller refuses the file instead
    of calling this. Rows with a NULL / missing key are kept in order: ``''`` is
    a key like any other, so two ``''`` rows collapse (D53).
    """
    from services.dedupe_key_columns import canonical_key_value
    from services.value_serializer import is_reader_null_cell

    keys = [str(col) for col in key_columns if str(col).strip()]
    if not keys:
        return list(rows), 0
    numeric = set(canon_cols or ())  # compared as numbers: ' 3' and '3' are one key (D402)
    index: dict[tuple, int] = {}
    kept: list[dict] = []
    dropped = 0
    for row in rows:
        if not isinstance(row, dict):
            kept.append(row)
            continue
        # A key_fn reads the key its own way (another case, a destination equality).
        identity = key_fn(row) if key_fn is not None else tuple(
            canonical_key_value(row.get(col)) if col in numeric else row.get(col) for col in keys)
        if not isinstance(identity, tuple):
            identity = (identity,)
        if any(value is None or is_reader_null_cell(value) for value in identity):
            kept.append(row)
            continue
        previous = index.get(identity)
        if previous is None:
            index[identity] = len(kept)
            kept.append(row)
            continue
        kept[previous] = row
        dropped += 1
    return kept, dropped


def _keys_are_contract_key(keys: list[str], contract: Any) -> bool:
    has_key = contract is not None and hasattr(contract, "primary_key_columns")
    declared = [str(c).lower() for c in (contract.primary_key_columns() if has_key else [])]
    return bool(declared) and declared == [str(k).lower() for k in keys]


def resolve_collapse_keys(key_columns: list[str], rows: list[dict], *, destination: Any = None,
                          column_types: Any = None, mappings: Any = None) -> tuple[list[str], set[str]]:
    """The declared key as the rows spell it, and its numeric columns (D402 review).

    Refuses a key naming no column (or several by case) before anything is
    written; a case-only match is used and recorded on ``destination.extra``
    so the post-write check groups the column that landed.
    """
    from services.dedupe_key_columns import (
        NOTE_KEY,
        RESOLVED_KEY,
        numeric_key_columns,
        resolve_key_columns,
        row_columns,
    )

    keys, note = resolve_key_columns(list(key_columns), row_columns(rows))
    if destination is not None and keys != list(key_columns):
        destination.extra = {**dict(getattr(destination, "extra", None) or {}),
                             RESOLVED_KEY: ",".join(keys), NOTE_KEY: note}
    return keys, numeric_key_columns(keys, column_types, mappings)


def iter_keep_last(batches, key_columns: list[str], *, destination: Any = None,
                   mappings: Any = None, extras: tuple = (), created_key: bool = False,
                   column_types: Any = None):
    """Collapse one file to last-wins, then yield it in the original chunk sizes.

    With ``destination`` the collapse follows the destination's key equality
    (``services.dedupe_equality``); an ambiguous file is refused before any write.
    """
    rows: list[dict] = []
    width = 0
    for batch in batches:
        chunk = list(batch or [])
        if chunk and width == 0:
            width = len(chunk)
        rows.extend(chunk)
    keys, numeric = resolve_collapse_keys(
        key_columns, rows, destination=destination, column_types=column_types, mappings=mappings)
    if destination is not None:
        from services.dedupe_equality import collapse_for_destination

        collapsed = collapse_for_destination(
            rows, keys, destination=destination, mappings=mappings,
            extras=extras, created_key=created_key, canon_cols=numeric,
        )
    else:
        collapsed, _dropped = collapse_keep_last(rows, keys, canon_cols=numeric)
    step = width or 1000
    for start in range(0, len(collapsed), step):
        yield collapsed[start : start + step]


def order_wins(incoming: object, kept: object) -> bool:
    """True when ``incoming`` should replace ``kept`` (last-wins on ties)."""
    if incoming is None and kept is None:
        return True
    if incoming is None:
        return False
    if kept is None:
        return True
    try:
        return float(incoming) >= float(kept)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return str(incoming) >= str(kept)


def keyed_policy_no_key_gate(policy: str) -> dict[str, Any]:
    """Validate blocker: a skip/update append that has no key to match on."""
    label = "Skip keys already stored" if policy == "dedupe_skip" else "Update keys already stored"
    return {
        "id": "g_upsert_dest_key",
        "status": "block",
        "message": (
            f"Duplicate rows is set to '{label}', but no key is declared "
            "to match stored rows on. Declare a primary key for this "
            "stream, or set Duplicate rows to 'Insert every row'."
        ),
        "duration_ms": 0,
        "details": {
            "rule_id": "g_upsert_dest_key.keyed_policy_no_key",
            "remediation_kind": "declare_key",
            "duplicate_policy": policy,
        },
        "suggested_actions": [
            "Declare a primary key for this stream",
            "Set Duplicate rows to Insert every row",
        ],
    }


#: Destinations whose writer keeps a stored key under ``dedupe_skip``
#: (``current_match_action() == "skip"``): the SQL writers (ON CONFLICT DO
#: NOTHING / MERGE insert-only / stored-key hold-back), the keyed object-store
#: merge, and the non-SQL writers that insert only absent keys (MongoDB
#: ``$setOnInsert``, Redis ``SET NX``, DynamoDB conditional PutItem,
#: Elasticsearch bulk ``create``, BigQuery MERGE without WHEN MATCHED, Iceberg
#: ``upsert(when_matched_update_all=False)``). Keys are resolved driver ids.
DEDUPE_SKIP_DRIVERS = frozenset({
    "postgresql", "redshift", "mysql", "sqlite", "snowflake", "bigquery",
    "generic_sql", "sqlserver", "oracle",
    "s3", "gcs", "adls", "azure", "sftp",
    "mongodb", "redis", "dynamodb", "elasticsearch", "iceberg",
})

#: Destinations that hold no stored key a run could overwrite: a file export
#: and an email deliver a fresh artifact per run. ``skip_duplicates`` cannot
#: dedupe against them, but it cannot break its promise either, and these
#: runs went through before the refusal existed, so they are not refused.
NO_STORED_KEY_DRIVERS = frozenset({"file", "file_export", "email"})


def _holds_no_stored_keys(raw: str, driver: str) -> bool:
    if raw in NO_STORED_KEY_DRIVERS or driver in NO_STORED_KEY_DRIVERS:
        return True
    from src.transfer.connector_capabilities import _FILE_CAPS

    return bool(_FILE_CAPS.get(driver, {}).get("file_export"))


def _is_clickhouse(raw: str, connection_string: str) -> bool:
    scheme = str(connection_string or "").strip().lower().split("://", 1)[0]
    return "clickhouse" in raw or ("://" in str(connection_string or "") and "clickhouse" in scheme)


def dedupe_skip_refusal(dest_type: str, *, connection_string: str = "") -> str:
    """Why ``skip_duplicates`` cannot run into this destination, or "".

    Every other writer upserts — it would overwrite the stored row the policy
    promises to leave alone, so the option is refused rather than ignored.
    ClickHouse is decided by dialect (type or URL scheme): it resolves to the
    generic SQL driver, but its upsert inserts into a ReplacingMergeTree.
    """
    raw = str(dest_type or "").strip().lower()
    if _is_clickhouse(raw, connection_string):
        return (
            "Duplicate rows 'Skip keys already stored' (skip_duplicates) is not "
            "available for a ClickHouse destination: its upsert inserts into a "
            "ReplacingMergeTree, whose merge replaces the stored row with the new "
            "one. Choose 'Update keys already stored' (upsert) or 'Insert every "
            "row' (append)."
        )
    if not raw:
        return ""
    from src.transfer.connector_capabilities import resolve_driver_type

    driver = resolve_driver_type(raw)
    if raw in DEDUPE_SKIP_DRIVERS or driver in DEDUPE_SKIP_DRIVERS:
        return ""
    if _holds_no_stored_keys(raw, driver):
        return ""
    return (
        f"Duplicate rows 'Skip keys already stored' (skip_duplicates) is not "
        f"available for a {raw} destination: its writer cannot leave a stored key "
        "unchanged and would overwrite it. Choose 'Update keys already stored' "
        "(upsert) or 'Insert every row' (append)."
    )


def dedupe_skip_validate_gate(
    dest_type: str, *, connection_string: str = ""
) -> dict[str, Any] | None:
    """Validate blocker for ``skip_duplicates`` into an unsupported destination."""
    message = dedupe_skip_refusal(dest_type, connection_string=connection_string)
    if not message:
        return None
    return {
        "id": "g_duplicate_policy_destination",
        "status": "block",
        "message": message,
        "duration_ms": 0,
        "details": {
            "rule_id": "g_duplicate_policy_destination.dedupe_skip_unsupported",
            "remediation_kind": "change_duplicate_policy",
            "duplicate_policy": "dedupe_skip",
            "destination_type": str(dest_type or ""),
        },
        "suggested_actions": [
            "Set Duplicate rows to Update keys already stored",
            "Set Duplicate rows to Insert every row",
        ],
    }


def schedule_dedupe_skip_refusal(payload: Any) -> str:
    """Save-time twin of :func:`dedupe_skip_validate_gate` for a schedule."""
    data = dict(payload or {})
    if normalize_duplicate_policy(str(data.get("duplicate_policy") or "")) != "dedupe_skip":
        return ""
    dest_type = str(data.get("dest_type") or "")
    connection_string = str(data.get("dest_connection_string") or "")
    if not dest_type and data.get("dest_connector_id"):
        try:
            from services.connector_store import get_connector

            found = get_connector(str(data["dest_connector_id"]))
        except Exception:  # noqa: BLE001 — unresolved here: Validate decides
            return ""
        dest_type = str(getattr(found, "type", "") or "") if found else ""
        connection_string = str(getattr(found, "connection_string", "") or "") if found else ""
    return dedupe_skip_refusal(dest_type, connection_string=connection_string)


def enforce_dedupe_skip_destination(
    duplicate_policy: str, dest_type: str, *, connection_string: str = ""
) -> None:
    """Execute-time twin of the Validate gate (a run, or a schedule run, that
    skipped Validate): never run skip_duplicates into a refused destination."""
    if normalize_duplicate_policy(str(duplicate_policy or "")) != "dedupe_skip":
        return
    message = dedupe_skip_refusal(dest_type, connection_string=connection_string)
    if message:
        raise DuplicatePolicyError(message)


#: Destinations whose append now refuses a stored key (``SET NX`` /
#: conditional ``PutItem``) instead of overwriting it.
_KEYED_APPEND_REFUSES = frozenset({"redis", "dynamodb"})


def keyed_append_cursor_gate(
    dest_type: str, *, sync_mode: str, duplicate_policy: str, cursor_column: str
) -> dict[str, Any] | None:
    """Validate warning: an append with an incremental cursor into Redis / DynamoDB.

    The cursor re-reads changed rows; their keys are already stored, and append
    there now rejects a stored key rather than overwriting it.
    """
    if not str(cursor_column or "").strip():
        return None
    from services.sync_cursor import is_overwrite_sync, requires_upsert
    from src.transfer.connector_capabilities import resolve_driver_type

    raw = str(dest_type or "").strip().lower()
    if raw not in _KEYED_APPEND_REFUSES and resolve_driver_type(raw) not in _KEYED_APPEND_REFUSES:
        return None
    if normalize_duplicate_policy(duplicate_policy) in {"upsert", "dedupe_skip"}:
        return None
    if requires_upsert(sync_mode) or is_overwrite_sync(sync_mode):
        return None
    return {
        "id": "g_keyed_append_changed_rows",
        "status": "warn",
        "message": (
            f"Append into {raw} with the incremental cursor '{cursor_column}': a changed "
            "row the cursor re-reads has a key that is already stored, and append never "
            "overwrites a stored key, so it is rejected. Choose upsert to update changed rows."
        ),
        "duration_ms": 0,
        "details": {
            "rule_id": "g_keyed_append_changed_rows.append_rejects_stored_key",
            "destination_type": raw,
            "cursor_column": str(cursor_column),
            "sync_mode": str(sync_mode or ""),
        },
        "suggested_actions": ["Set Duplicate rows to Update keys already stored (upsert)"],
    }


def enforce_dedupe_skip_endpoint(endpoint: Any, duplicate_policy: str = "") -> None:
    """:func:`enforce_dedupe_skip_destination` for an engine write's endpoint.

    Runs before the write's precount dials the destination.
    """
    extra = getattr(endpoint, "extra", None) or {}
    policy = duplicate_policy or str(extra.get("duplicate_policy") or "")
    if normalize_duplicate_policy(policy) != "dedupe_skip":
        return
    dest_type = str(getattr(endpoint, "format", "") or "")
    connection_string = str(getattr(endpoint, "connection_string", "") or "")
    if (not dest_type or not connection_string) and getattr(endpoint, "connector_id", None):
        from src.transfer.adapters import resolve_connector_config

        cfg = resolve_connector_config(endpoint)
        dest_type = dest_type or str(cfg.get("type") or "")  # the saved connector's type
        connection_string = connection_string or str(cfg.get("connection_string") or "")
    if not dest_type and "://" in connection_string:
        # No format and no saved connector: the URL scheme names the dialect.
        dest_type = connection_string.split("://", 1)[0].split("+", 1)[0].lower()
    enforce_dedupe_skip_destination(policy, dest_type, connection_string=connection_string)
