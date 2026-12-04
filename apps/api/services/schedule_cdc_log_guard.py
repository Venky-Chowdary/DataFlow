"""A CDC schedule whose source emits no change log is not saved (D422, g9c).

QA rounds 79-80: a SQL Server table with CDC off, planned as
``cdc_incremental`` into PostgreSQL. ``plan_transfer`` said
``safe_to_start=false`` with the single blocker ``g9c_cdc_log_capture``, yet
``POST /schedules`` saved the route and its first run failed on that same
blocker. Whether the source emits a change log is a fact about the server,
so the stored-definition guard never asked it.

The save now asks the plan's own question with the plan's own function
(``services.preflight_population._cdc_log_capture_gates``: the run's CDC
reader asked whether it attaches), on the request the schedule replays, with
the declared or catalog key the plan would use:

* the server was reached, signed in, and itself reports that its change log
  is not configured (``wal_level``, ``log_bin``, CDC / Change Tracking off,
  no replica set): the save is refused with the plan's blocker and text;
* anything else is undecided and the save goes ahead; the run asks again
  (AC-2: a condition of the moment never refuses a save). That covers a host
  that is down, a wrong password or a refused login, a missing grant or
  driver, a probe past :data:`PROBE_SECONDS`, and a full connector pool;
* a declared poll cursor the run can page on: the gate passes with its
  warning, as on the plan, and the save goes ahead.

The probe runs once per save, outside the schedule store's lock (the store
calls :func:`assert_schedule_cdc_log_capture` beside the source-table probe),
on the connector pool under a deadline: driver connects and statements are
bounded by it, and its connections are interrupted when the save stops
waiting, so a silent source does not leave probe workers behind.
"""

from __future__ import annotations

import logging
from typing import Any, Mapping

logger = logging.getLogger(__name__)

LOG_CAPTURE_GATE_ID = "g9c_cdc_log_capture"

#: Wall-clock bound on the save-time probe (the source-table probe's bound).
#: Past it the answer is "undecided" and the save is not refused.
PROBE_SECONDS = 8.0

#: Driver connect / login wait for a reader that dials through ``generic_sql``
#: (SQL Server, Oracle): below the probe budget, so a dead host answers first.
CONNECT_SECONDS = 5

#: Probe causes that are the server's own report about its change log. Every
#: other cause (unreachable, sign-in or grant refused, driver missing, busy,
#: unknown) is a condition of the moment, not a finding about the route.
_SERVER_REPORTED = frozenset({"server_not_configured", "mongo_pre_images_disabled"})

#: Readers whose "not available" also covers "could not sign in": their "off"
#: is kept only once the server is seen answering about its own log.
_SIGN_IN_CHECKED = frozenset({"sqlserver", "oracle", "mongodb"})


def _schedule_contracts(payload: Mapping[str, Any]) -> list[dict[str, Any]]:
    """The stream contracts the run replays, stamped as the runner stamps them."""
    pk = str(payload.get("primary_key") or "").strip()
    semantics = str(payload.get("cursor_semantics") or "").strip().lower()
    out: list[dict[str, Any]] = []
    for raw in payload.get("stream_contracts") or []:
        if not isinstance(raw, Mapping) or not raw.get("selected", True):
            continue
        row = dict(raw)
        if semantics and not str(row.get("cursor_semantics") or "").strip():
            row["cursor_semantics"] = semantics
        if pk and not (row.get("primary_key") or row.get("primary_keys")):
            row["primary_key"] = pk
        out.append(row)
    if out:
        return out
    table = str(payload.get("source_table") or "")
    return [{
        "selected": True, "name": table, "stream": table, "sync_mode": "cdc",
        "cursor_field": str(payload.get("cursor_column") or ""),
        "cursor_semantics": semantics, "primary_key": pk,
    }]


def is_cdc_schedule(payload: Mapping[str, Any]) -> bool:
    from services.sync_cursor import resolve_effective_sync_mode

    mode = str(payload.get("sync_mode") or "")
    contracts = [c for c in payload.get("stream_contracts") or [] if isinstance(c, Mapping)]
    modes = [resolve_effective_sync_mode(mode, str(c.get("sync_mode") or "")) for c in contracts
             if c.get("selected", True)]
    return "cdc" in (modes or [resolve_effective_sync_mode(mode)])


def _log_dialect(source_type: str) -> str:
    """The change-log dialect the probe reads ("" for a kind it never refuses)."""
    from services.cdc_log_capture_probe import _MONGO, _dialect, is_postgres_log_source

    kind = str(source_type or "").strip().lower().replace("-", "_")
    if is_postgres_log_source(kind):
        return "postgresql"
    if kind in _MONGO:
        return "mongodb"
    return _dialect(kind)


def _source_config(connector_id: str, payload: Mapping[str, Any]) -> dict[str, Any] | None:
    """The saved connector resolved as the plan resolves its source endpoint."""
    from services.connector_store import get_connector
    from src.transfer.adapters import resolve_connector_config
    from src.transfer.models import EndpointConfig

    workspace = str(payload.get("workspace_id") or "") or None
    try:
        conn = get_connector(connector_id, workspace_id=workspace)
        if conn is None:
            return None
        table = str(payload.get("source_table") or "")
        cfg = resolve_connector_config(
            EndpointConfig(kind="database", format=conn.type, connector_id=connector_id,
                           table=table),
            workspace_id=workspace,
        )
    except Exception:  # noqa: BLE001 - an unread connector is the connector check's finding
        logger.debug("schedule CDC log-capture probe: connector unresolved", exc_info=True)
        return None
    try:
        saved = int(cfg.get("connect_timeout") or 0)
    except (TypeError, ValueError):
        saved = 0
    # The product the operator saved names the log dialect (a driver alias must not).
    return {**cfg, "type": conn.type,
            "connect_timeout": min(saved, CONNECT_SECONDS) if saved > 0 else CONNECT_SECONDS}


def _declared_key(contracts: list[dict[str, Any]]) -> str:
    for contract in contracts:
        key = contract.get("primary_key") or contract.get("primary_keys")
        if isinstance(key, (list, tuple)):
            key = ",".join(str(k) for k in key if str(k or "").strip())
        if str(key or "").strip():
            return str(key).strip()
    return ""


def _catalog_primary_key(connector_id: str, payload: Mapping[str, Any]) -> list[str] | None:
    """The source table's catalog key, read as the plan reads it (``None`` when unread).

    Without it a route with no declared key skipped the probe that the plan
    runs with the catalog key, and was saved (review M3).
    """
    from services.procedure_source import is_callable_source
    from services.source_schema_authority import _saved_source_endpoint
    from src.transfer.endpoint_intelligence import introspect_endpoint

    table = str(payload.get("source_table") or "")
    try:
        endpoint = _saved_source_endpoint(
            connector_id, source_table=table, source_collection="", stream=table,
            source_schema="", source_database="", source_config=None,
        )
        if endpoint is None or is_callable_source(endpoint):
            return None
        endpoint.extra = {**dict(getattr(endpoint, "extra", None) or {}),
                          "introspect_purpose": "source", "introspect_strict": True}
        info = introspect_endpoint(endpoint)
    except Exception:  # noqa: BLE001 - an unread catalog is unknown, never "no key"
        logger.debug("schedule CDC log-capture probe: catalog key unread", exc_info=True)
        return None
    if not isinstance(info, dict) or not info.get("columns"):
        return None
    return [str(c).strip() for c in info.get("primary_key_columns") or [] if str(c or "").strip()]


def _blocking_gate(payload: Mapping[str, Any], cfg: dict[str, Any],
                   catalog_key: list[str] | None) -> dict[str, Any] | None:
    from preflight.models import GateStatus

    from services.preflight_population import _cdc_log_capture_gates

    gates = _cdc_log_capture_gates(
        _schedule_contracts(payload),
        source_type=str(cfg.get("type") or ""),
        source_config=cfg,
        source_table=str(payload.get("source_table") or ""),
        catalog_primary_key_columns=catalog_key,
        mappings=list(payload.get("mappings") or []),
    )
    return next((g for g in gates if g.get("status") == GateStatus.BLOCK.value), None)


def _server_reported(gate: Mapping[str, Any]) -> bool:
    """Every stream the gate refuses was refused on the server's own report."""
    details = gate.get("details") if isinstance(gate.get("details"), Mapping) else {}
    streams = details.get("streams") if isinstance(details.get("streams"), list) else [details]
    refused = [s for s in streams if isinstance(s, Mapping) and s.get("available") is False]
    return bool(refused) and all(str(s.get("cause") or "") in _SERVER_REPORTED for s in refused)


def _log_off_answer(gate: Mapping[str, Any]) -> bool:
    """A stream was refused as "log off", the answer a refused login also gives.

    Mongo pre-images off is reported only by a reader that attached (signed
    in, on a replica set), so it needs no second look (delta review MED-2).
    """
    details = gate.get("details") if isinstance(gate.get("details"), Mapping) else {}
    streams = details.get("streams") if isinstance(details.get("streams"), list) else [details]
    return any(isinstance(s, Mapping) and s.get("available") is False
               and s.get("cause") == "server_not_configured" for s in streams)


def _server_answers_about_its_log(dialect: str, cfg: dict[str, Any], table: str, key: str) -> bool:
    """Signed in, the server answers its own change-log question (else undecided).

    The SQL Server, Oracle and MongoDB readers answer "not available" for a
    login the server refused too (18456, ORA-01017, an auth failure), so
    their "off" is kept only when this read, on the reader's own connection,
    succeeds.
    """
    reader_cfg = {**cfg, "job_id": "", "lease_holder_id": ""}
    try:
        if dialect == "sqlserver":
            from connectors.sqlserver_cdc_native import SqlServerNativeCdc

            reader = SqlServerNativeCdc(reader_cfg, table=table, primary_key=key,
                                        schema=str(cfg.get("schema") or "dbo"), batch_size=1)
            with reader._conn() as conn, conn.cursor() as cur:
                cur.execute("SELECT is_cdc_enabled FROM sys.databases WHERE database_id = DB_ID()")
                return cur.fetchone() is not None
        if dialect == "oracle":
            from connectors.oracle_logminer import OracleLogMinerCdc

            reader = OracleLogMinerCdc(reader_cfg, table=table, primary_key=key,
                                       schema=str(cfg.get("schema") or ""), batch_size=1)
            with reader._conn() as conn, conn.cursor() as cur:
                cur.execute("SELECT supplemental_log_data_min FROM v$database")
                return cur.fetchone() is not None
        if dialect == "mongodb":
            from connectors.mongodb_change_stream import MongodbChangeStreamCdc

            reader = MongodbChangeStreamCdc(reader_cfg, collection=table,
                                            primary_key=key or "_id", batch_size=1)
            try:
                hello = reader.client.admin.command("hello")
            finally:
                reader.client.close()
            if hello.get("setName") or hello.get("msg") == "isdbgrid":
                return False  # it streams changes: the "off" was not the server's
            return True
    except Exception:  # noqa: BLE001 - not signed in: the probe's "off" is undecided
        logger.info("schedule CDC log-capture probe: the source did not answer signed in",
                    exc_info=True)
        return False
    return True


def _decided_block(payload: Mapping[str, Any], cfg: dict[str, Any],
                   connector_id: str) -> dict[str, Any] | None:
    """The plan's g9c block, kept only when the server itself reported it."""
    dialect = _log_dialect(str(cfg.get("type") or ""))
    key = _declared_key(_schedule_contracts(payload))
    catalog_key = None
    if dialect != "postgresql" and not key:
        catalog_key = _catalog_primary_key(connector_id, payload)
        key = ",".join(catalog_key or [])
    gate = _blocking_gate(payload, cfg, catalog_key)
    if not gate or not _server_reported(gate):
        return None
    if not key:
        from services.preflight_cursor_gate import resolved_stream_identity_columns

        # The key the gate resolved (from Map rows) opens the reader as it did.
        key = ",".join(resolved_stream_identity_columns(
            _schedule_contracts(payload)[0], catalog_primary_key_columns=catalog_key,
            mappings=list(payload.get("mappings") or []),
        ))
    if dialect in _SIGN_IN_CHECKED and _log_off_answer(gate) and not _server_answers_about_its_log(
            dialect, cfg, str(payload.get("source_table") or ""), key):
        return None
    return gate


def _bounded_gate(payload: Mapping[str, Any], cfg: dict[str, Any],
                  connector_id: str) -> dict[str, Any] | None:
    """:func:`_decided_block` on the connector pool, under :data:`PROBE_SECONDS`."""
    from services.connector_executor import get_executor
    from services.workspace_filter import current_workspace_stamp
    from src.ai.copilot.tool_deadline import _Progress, deadline_scope, interrupt_connections

    seconds = float(PROBE_SECONDS)
    progress = _Progress(limit=seconds)

    def _run() -> dict[str, Any] | None:
        # Connects and statements inside carry the deadline; the pool
        # interrupts this call's connections once the save stops waiting.
        with deadline_scope(seconds, progress):
            return _decided_block(payload, cfg, connector_id)

    try:
        return get_executor().run(
            "schedule_cdc_log_probe",
            _run,
            workspace=current_workspace_stamp(for_write=False),
            seconds=seconds,
            describe_timeout=lambda: "the source's change-log check did not answer in time",
            label=lambda: "schedule_cdc_log_probe: source change log",
            interrupt=lambda: interrupt_connections(progress),
        )
    except Exception:  # noqa: BLE001 - timed out, pool full, no thread: undecided, never a refusal
        logger.info("schedule CDC log-capture probe could not decide", exc_info=True)
        return None


def schedule_cdc_log_capture_refusal(payload: Mapping[str, Any]) -> tuple[str, str]:
    """``(message, gate_id)`` when the source reports no change log for this CDC route."""
    if not is_cdc_schedule(payload):
        return "", ""
    from services.schedule_source_probe import _callable_source

    connector_id = str(payload.get("source_connector_id") or "").strip()
    if not connector_id or _callable_source(payload):
        return "", ""
    cfg = _source_config(connector_id, payload)
    if not cfg or not _log_dialect(str(cfg.get("type") or "")):
        return "", ""
    gate = _bounded_gate(payload, cfg, connector_id)
    if not gate:
        return "", ""
    from services.error_taxonomy import driver_sentence

    # The plan's cleaner: no client host, DSN or driver dump in the 422.
    return driver_sentence(str(gate.get("message") or ""), limit=2000), LOG_CAPTURE_GATE_ID


def assert_schedule_cdc_log_capture(payload: Mapping[str, Any]) -> None:
    """Refuse the save (422 ``SCHEDULE_PLAN_BLOCKED``) when every run would meet g9c.

    Called outside the schedule store's lock, once per save.
    """
    message, gate_id = schedule_cdc_log_capture_refusal(payload)
    if not message:
        return
    from services.schedule_mapping_contract import PLAN_BLOCKED_CODE, SchedulePlanBlocked

    raise SchedulePlanBlocked(
        422, PLAN_BLOCKED_CODE,
        f"This schedule was not saved, because every run would be refused for this "
        f"reason. {message}",
        extra={"blocker_id": gate_id, "blocker_message": message},
    )
