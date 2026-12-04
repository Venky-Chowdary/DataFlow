"""A CDC schedule whose source emits no change log is not saved (D422, g9c).

QA rounds 79-80: a SQL Server table with CDC off, planned as
``cdc_incremental`` into PostgreSQL. ``plan_transfer`` said
``safe_to_start=false`` with the single blocker ``g9c_cdc_log_capture``, yet
``POST /schedules`` saved the route and its first run failed on that same
blocker. The save guard (:func:`services.plan_execute_blockers.schedule_plan_refusal`)
asked only the blockers it can judge from the stored definition; whether the
source emits a change log is a fact about the server, so it was never asked.

The save now asks the plan's own question with the plan's own function
(``services.preflight_population._cdc_log_capture_gates``: the run's CDC
reader asked whether it attaches), on the request the schedule replays:

* the gate blocks: the save is refused with that blocker and the plan's text;
* the probe could not decide (host unreachable, connection lost mid-probe,
  no driver, past :data:`PROBE_SECONDS`): the save goes ahead, and the run
  asks again (AC-2: a condition of the moment never refuses a save);
* a declared poll cursor the run can page on: the gate passes with its
  warning, as on the plan, and the save goes ahead.
"""

from __future__ import annotations

import contextvars
import logging
import threading
from typing import Any, Mapping

logger = logging.getLogger(__name__)

LOG_CAPTURE_GATE_ID = "g9c_cdc_log_capture"

#: Wall-clock bound on the save-time probe (the source-table probe's bound).
#: Past it the answer is "undecided" and the save is not refused.
PROBE_SECONDS = 8.0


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


def _is_cdc(payload: Mapping[str, Any]) -> bool:
    from services.sync_cursor import resolve_effective_sync_mode

    mode = str(payload.get("sync_mode") or "")
    contracts = [c for c in payload.get("stream_contracts") or [] if isinstance(c, Mapping)]
    modes = [resolve_effective_sync_mode(mode, str(c.get("sync_mode") or "")) for c in contracts
             if c.get("selected", True)]
    return "cdc" in (modes or [resolve_effective_sync_mode(mode)])


def _logs_known(source_type: str) -> bool:
    """Sources whose change log the probe can read (never refuse an unknown kind)."""
    from services.cdc_log_capture_probe import _MONGO, _dialect, is_postgres_log_source

    kind = str(source_type or "").strip().lower().replace("-", "_")
    return bool(_dialect(kind)) or is_postgres_log_source(kind) or kind in _MONGO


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
    # The product the operator saved names the log dialect (a driver alias must not).
    return {**cfg, "type": conn.type}


def _blocking_gate(payload: Mapping[str, Any], cfg: dict[str, Any]) -> dict[str, Any] | None:
    from preflight.models import GateStatus

    from services.preflight_population import _cdc_log_capture_gates

    gates = _cdc_log_capture_gates(
        _schedule_contracts(payload),
        source_type=str(cfg.get("type") or ""),
        source_config=cfg,
        source_table=str(payload.get("source_table") or ""),
        catalog_primary_key_columns=None,
        mappings=list(payload.get("mappings") or []),
    )
    return next((g for g in gates if g.get("status") == GateStatus.BLOCK.value), None)


def _bounded_gate(payload: Mapping[str, Any], cfg: dict[str, Any]) -> dict[str, Any] | None:
    box: dict[str, Any] = {}

    def _run() -> None:
        try:
            box["gate"] = _blocking_gate(payload, cfg)
        except Exception:  # noqa: BLE001 - an undecided probe never refuses a save
            logger.info("schedule CDC log-capture probe could not decide", exc_info=True)

    # The caller's workspace binding goes with the probe, as for the source probe.
    worker = threading.Thread(target=contextvars.copy_context().run, args=(_run,),
                              name="schedule-cdc-log-probe", daemon=True)
    worker.start()
    worker.join(PROBE_SECONDS)
    return None if worker.is_alive() else box.get("gate")


def schedule_cdc_log_capture_refusal(payload: Mapping[str, Any]) -> tuple[str, str]:
    """``(message, gate_id)`` when the plan's g9c gate blocks this CDC schedule, else ``("", "")``."""
    if not _is_cdc(payload):
        return "", ""
    from services.schedule_source_probe import _callable_source

    connector_id = str(payload.get("source_connector_id") or "").strip()
    if not connector_id or _callable_source(payload):
        return "", ""
    cfg = _source_config(connector_id, payload)
    if not cfg or not _logs_known(str(cfg.get("type") or "")):
        return "", ""
    gate = _bounded_gate(payload, cfg)
    if not gate:
        return "", ""
    return str(gate.get("message") or "").strip(), LOG_CAPTURE_GATE_ID
