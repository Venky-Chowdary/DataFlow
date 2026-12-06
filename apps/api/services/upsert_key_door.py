"""An upsert needs a key — refused at the door when none can be resolved (MySQL D13 review).

``sync_mode=upsert`` is a key-idempotent write. With no declared key and a
source table whose catalog has no primary key, every run is refused by the
sync-contract gate ("Missing primary key"), on a schedule's first beat or a
one-off job alike. The door now says so before anything is stored or queued,
the same way for ``POST /schedules`` (and PATCH) and ``/transfer/execute``.

A key resolves from, in order: the declared ``primary_key``, a stream
contract's ``primary_key`` / ``primary_keys``, the destination's declared
``primary_key`` / ``upsert_key``, an SDK connector manifest's stream identity
(what the runner seeds through ``seed_sdk_contract_defaults``), then the live
source catalog. Only a catalog that was read and has no key refuses; a source
that does not answer in ``PROBE_SECONDS`` is left to the run, and a query /
procedure extract (no catalog key to read) is never judged here.

A signed data contract (``contract_id``) does not carry the run's key: the
contract engine checks columns and types, and the run resolves its key only
from the places above (``tests/test_r14_d13_upsert_door_false_refusals.py``
trips if that changes, so this door is updated with it).
"""

from __future__ import annotations

import contextvars
from typing import Any, Iterable, Mapping

from services.api_errors import ApiError

UPSERT_KEY_CODE = "UPSERT_KEY_REQUIRED"
PROBE_SECONDS = 8.0
#: Catalog probes of one workspace still running after their caller gave up
#: (D447). A probe its caller still waits on is not counted.
PROBE_THREADS = 4


class UpsertKeyRequired(ApiError, ValueError):
    """``sync_mode=upsert`` with no key anywhere (HTTP 422)."""


def _keys(raw: Any) -> list[str]:
    if isinstance(raw, (list, tuple)):
        return [str(k).strip() for k in raw if str(k).strip()]
    return [p.strip() for p in str(raw or "").replace(";", ",").split(",") if p.strip()]


def declared_upsert_keys(
    primary_key: Any = "",
    stream_contracts: Iterable[Mapping[str, Any]] | None = None,
    destination_extra: Mapping[str, Any] | None = None,
) -> list[str]:
    keys = _keys(primary_key)
    for contract in stream_contracts or ():
        if isinstance(contract, Mapping) and contract.get("selected", True):
            keys += _keys(contract.get("primary_key")) or _keys(contract.get("primary_keys"))
    extra = destination_extra or {}
    keys += _keys(extra.get("primary_key")) or _keys(extra.get("upsert_key"))
    return keys


def read_source_catalog(connector_id: str, table: str, schema: str = "", database: str = "", *,
                        seconds: float | None = None) -> dict | None:
    """The saved source's catalog of ``table`` (``columns``, ``primary_key_columns``).

    ``None`` when it was not read within ``seconds`` (default ``PROBE_SECONDS``;
    a caller sharing one deadline across probes passes what is left), the
    connector is unknown, or the source is a query / procedure extract (no catalog).
    """
    from services.source_schema_authority import _saved_source_endpoint

    box: dict[str, Any] = {}

    def _run() -> None:
        try:
            endpoint = _saved_source_endpoint(
                connector_id, source_table=table, source_collection="", stream=table,
                source_schema=schema, source_database=database, source_config=None,
            )
            if endpoint is None:
                return
            from services.procedure_source import is_callable_source
            from src.transfer.endpoint_intelligence import introspect_endpoint

            if is_callable_source(endpoint):
                return
            extra = dict(getattr(endpoint, "extra", None) or {})
            extra.update(introspect_purpose="source", introspect_strict=True)
            endpoint.extra = extra
            info = introspect_endpoint(endpoint)
            if isinstance(info, dict) and info.get("columns"):
                box["info"] = info
        except Exception:  # noqa: BLE001 - unread is unknown, never "no key"
            return

    # The caller's workspace binding goes with the probe (follow-up review 5, H1).
    # A probe abandoned at its deadline is bounded, never one more thread per
    # call (D447: they piled up until no thread could start).
    import logging

    from services.platform_capacity import bounded_scope, run_bounded

    ctx = contextvars.copy_context()
    wait = PROBE_SECONDS if seconds is None else max(0.0, float(seconds))
    result = run_bounded("upsert-key-door", lambda: ctx.run(_run), seconds=wait,
                         limit=PROBE_THREADS, scope=bounded_scope())
    if not result[0]:
        logging.getLogger(__name__).info(
            "upsert key door: source catalog not read (%s); the run decides", result.why
        )
    return box.get("info") if result[0] else None


def _catalog_key(connector_id: str, table: str, schema: str, database: str) -> list[str] | None:
    """The source table's catalog key; ``None`` when the catalog was not read."""
    info = read_source_catalog(connector_id, table, schema, database)
    if info is None:
        return None
    return [str(c).strip() for c in info.get("primary_key_columns") or [] if str(c or "").strip()]


def assert_upsert_key_resolvable(
    *,
    sync_mode: Any,
    primary_key: Any = "",
    stream_contracts: Iterable[Mapping[str, Any]] | None = None,
    destination_extra: Mapping[str, Any] | None = None,
    source_connector_id: str = "",
    source_table: str = "",
    source_schema: str = "",
    source_database: str = "",
    source_type: str = "",
    callable_source: bool = False,
) -> None:
    from services.transfer_policy_values import canonical_sync_mode

    try:
        if canonical_sync_mode(sync_mode) != "upsert":
            return
    except ValueError:
        return  # the vocabulary check answers an unknown mode
    if declared_upsert_keys(primary_key, stream_contracts, destination_extra):
        return
    if callable_source:
        return  # a query / CALL result has no catalog key; the run decides
    if not (source_connector_id or "").strip() or not (source_table or "").strip():
        return
    if (source_type or "").strip():
        from connectors.sdk.transfer_bridge import sdk_manifest_stream_identity

        if (sdk_manifest_stream_identity(source_type, source_table.strip()) or {}).get("primary_key"):
            return  # the vendor manifest declares the stream key (as the run seeds it)
    catalog = _catalog_key(source_connector_id.strip(), source_table.strip(),
                           source_schema or "", source_database or "")
    if catalog is None or catalog:
        return
    raise UpsertKeyRequired(
        422,
        UPSERT_KEY_CODE,
        f"sync_mode upsert needs a key, and none resolves: no primary_key is declared "
        f"and source table '{source_table}' has no primary key in its catalog. Declare "
        "primary_key (or stream_contracts[].primary_key) naming the column(s) that "
        "identify a row, or choose full_refresh_append to allow duplicate rows.",
        extra={"source_table": source_table},
    )
