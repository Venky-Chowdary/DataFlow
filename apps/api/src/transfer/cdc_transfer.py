"""Change-data-capture transfer runner for database sources.

Debezium-class capabilities:
  - MongoDB change streams, MySQL binlog (ROW + GTID), PostgreSQL logical
    decoding (txn-buffered peek/ack, ``test_decoding`` / ``pgoutput``)
  - SQL Server native CDC (``cdc.*``) with Change Tracking fallback
  - Oracle LogMiner with flashback versions fallback
  - Snapshot modes: ``initial|always|never|initial_only|when_needed``
  - Incremental snapshot signals interleaved with stream poll
  - Transaction buffering (BEGIN/COMMIT atomic apply batches)

Apply semantics default to **at-least-once upsert**. Opt-in
``delivery_guarantee=exactly_once`` uses a dest-owned watermark in the same
dest transaction as apply. Shared-log multi-stream applies N tables in one
dest transaction (Estuary multi-binding), then acks the source LSN once.
Job checkpoints persist after dest commit. Platform-wide exactly-once is
not claimed.
"""
from __future__ import annotations

import json
import logging
import sys
from services.brand_env import getenv_brand
import time
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from bson import json_util
from connectors.mongodb_change_stream import MongodbChangeStreamCdc
from connectors.mysql_change_stream import MySqlChangeStreamCdc
from connectors.oracle_change_stream import (
    OracleFlashbackCdc,
    OracleFlashbackCompositeKeyUnsupported,
    OracleFlashbackResumeTokenInvalid,
    decode_oracle_resume_token,
)
from connectors.oracle_logminer import (
    OracleLogMinerCdc,
    OracleLogMinerResumeTokenInvalid,
    is_unparsed_sql_redo,
    sql_redo_reject_detail,
)
from connectors.postgresql_change_stream import PostgreSqlChangeStreamCdc
from connectors.sqlserver_cdc_native import SqlServerNativeCdc
from connectors.sqlserver_change_stream import SqlServerChangeTrackingCdc
from connectors.table_manager import delete_by_primary_keys
from connectors.writer_common import DF_LSN_COL, extract_cdc_lsn
from connectors.lsn_guards import compare_lsn, lsn_family
from services.cdc_capability import (
    LogCaptureRefusal,
    LogCaptureUnavailable,
    classify_log_capture_failure,
)
from services.cdc_catchup import stamp_capture_identity
from services.ops_events import emit_event
from services.cdc_effectively_once import gate_cdc_destination
from services.dest_precount import DestBeforeCensus
from services.multi_stream_targets import bind_endpoint_to_stream
from services.tombstone import (
    detect_tombstone_column as _detect_tombstone_column,
    is_tombstone_set as _is_tombstone_set,
)
from services.cdc_engine import (
    ChangeBatch,
    WatermarkType,
    infer_watermark_type,
    max_watermark,
)
from services.cdc_snapshot_mode import (
    KIND_INCREMENTAL,
    adapter_supports_incremental_interleave,
    measure_dest_already_keyed,
    resolve_cdc_snapshot_plan,
    resolve_snapshot_mode,
    snapshot_plan_stamp,
)
from services.error_handling import RetryBudget, with_retry
from services.keyset_pagination import compare_keyset_bookmark, max_keyset_bookmark
from services.replay_safety import classify_replay_safety
from services.sync_cursor import (
    build_cursor_key,
    get_watermark,
    map_source_to_target,
    resolve_selected_sync_contracts,
    resolve_sync_contract,
    resume_watermark,
    set_watermark,
)
from services.value_serializer import cell_to_string
from .stream_row_accounting import stamp_source_row_count

try:
    from .adapters import resolve_connector_config, resolve_dest_table
    from .connector_capabilities import resolve_driver_type
    from .stream import _read_batch, _unwrap_read, _write_batch
except ImportError:  # pragma: no cover - tests with api root on PYTHONPATH
    from src.transfer.adapters import resolve_connector_config, resolve_dest_table
    from src.transfer.connector_capabilities import resolve_driver_type
    from src.transfer.stream import _read_batch, _unwrap_read, _write_batch


CHUNK_SIZE = 1000

logger = logging.getLogger(__name__)


def _cdc_span(name: str, **attrs: Any):
    """OTEL span for CDC phases. Fail-open — tracing must never block apply."""
    from contextlib import contextmanager, nullcontext

    @contextmanager
    def _inner():
        try:
            from services.tracing import start_span
        except ImportError:  # pragma: no cover
            yield None
            return
        cleaned = {
            "dataflow.cdc.delivery": "at-least-once",
            **{
                (f"dataflow.{k}" if not str(k).startswith("dataflow.") else str(k)): v
                for k, v in attrs.items()
                if isinstance(v, (str, int, float, bool)) or v is None
            },
        }
        with start_span(name, attributes=cleaned, kind="internal") as span:
            yield span

    try:
        return _inner()
    except Exception:
        return nullcontext()


def _stamp_cdc_source_image(
    summary: dict[str, Any],
    *,
    src_type: str,
    src_cfg: dict[str, Any],
    schema: str,
    table_name: str,
    events: int,
) -> dict[str, Any]:
    """Independent COUNT(*) of the live source table after catch-up.

    Changelog ``inserts+updates+deletes`` is not dest population. Gate-8 must
    not invent source_rows from writer ack (that fails closed today). This
    stamp is the source image dest COUNT is compared against.
    """
    from services.dest_precount import destination_row_count

    summary["cdc_events_applied"] = max(int(events or 0), 0)
    summary["checksum_mode"] = "cdc_source_image"
    try:
        counted = destination_row_count(
            src_type,
            dict(src_cfg or {}),
            schema=str(schema or ""),
            table_name=str(table_name or ""),
        )
    except Exception as exc:
        logger.warning(
            "CDC source image COUNT failed: %s", exc, extra={"table": table_name}
        )
        counted = None
    if counted is None:
        return summary
    summary["source_row_count"] = int(counted)
    summary["source_row_count_source"] = "cdc_source_image_count"
    return summary


def _log_capture_pending(cdc: Any) -> bool | None:
    """Reader proof that the slot or binlog still has an unread change.

    ``None`` when this reader cannot prove it (query CDC, or the head could
    not be read). Callers must not treat ``None`` as caught up or as behind.
    """
    fn = getattr(cdc, "capture_has_pending", None)
    if not callable(fn):
        return None
    try:
        value = fn()
    except Exception as exc:
        logging.getLogger(__name__).debug("CDC pending check failed: %s", exc)
        return None
    if value is None:
        return None
    return bool(value)


def _drain_log_reader(
    cdc: Any,
    apply_one: Any,
    *,
    max_idle: int,
    max_rounds: int,
    sleep_sec: float,
    stop_early: Any = None,
) -> str:
    """Poll until the log is quiet, the row limit hits, or the round budget ends.

    Returns ``caught_up`` when an empty poll was proven to have nothing
    waiting, ``unknown`` when the reader cannot prove that, ``stopped`` when
    ``stop_early`` fired, and ``behind`` when the budget ended while a change
    was still unread. An empty poll alone is not caught up.
    """
    idle = 0
    last_had = False
    for _ in range(max(1, max_rounds)):
        if stop_early is not None and stop_early():
            return "stopped"
        had = False
        for change in cdc.poll():
            if apply_one(change):
                had = True
            if stop_early is not None and stop_early():
                return "stopped"
        if stop_early is not None and stop_early():
            return "stopped"
        last_had = had
        pending = _log_capture_pending(cdc)
        if had or pending is True:
            idle = 0
            if pending is True and not had and sleep_sec > 0:
                time.sleep(min(float(sleep_sec), 2.0))
            continue
        idle += 1
        if idle >= max(1, max_idle):
            return "unknown" if pending is None else "caught_up"
    # Round budget ended. A reader that cannot prove the log head keeps the
    # previous "stop after N polls" behaviour. A proven unread change does not.
    pending = _log_capture_pending(cdc)
    if pending is True:
        return "behind"
    if pending is False and not last_had:
        return "caught_up"
    return "unknown"


def _seed_cdc_lease_from_dest_fence(cdc: Any, fence_epoch: Any) -> None:
    lease = getattr(cdc, "_lease", None)
    if lease is not None and hasattr(lease, "min_generation"):
        lease.min_generation = max(
            int(getattr(lease, "min_generation", 0) or 0),
            int(fence_epoch or 0),
        )


def _raise_if_stream_behind(cdc: Any, outcome: str) -> None:
    if outcome != "behind":
        return
    from services.cdc_catchup import CdcStreamBehind, behind_message

    raise CdcStreamBehind(
        behind_message(cdc),
        slot_name=str(getattr(cdc, "slot_name", "") or ""),
    )


_CDC_POSITION_KIND = {
    "postgresql": "lsn",
    "mysql": "binlog",
    "mariadb": "binlog",
    "sqlserver": "lsn",
    "oracle": "scn",
    "mongodb": "resume_token",
}


def _emit_cdc_cycle(
    *,
    job_id: str,
    workspace_id: str,
    src_type: str,
    dest_type: str,
    inserts: int | None,
    updates: int | None,
    deletes: int,
    lag_fields: dict[str, Any],
    delivery: str,
    has_position: bool,
    upserts: int | None = None,
    table_count: int | None = None,
    error: BaseException | None = None,
) -> None:
    """One ``cdc.cycle.completed`` per reader run: counts, lag and the *kind*
    of position — never the LSN/binlog/token value or any slot/table name.

    The shared multi-table reader has one log position and one lag for all
    its tables, so it emits once with ``table_count`` and combined
    ``upserts`` (its apply step does not split inserts from updates).

    A run that raises still emits, with the counts applied so far:
    ``cancelled`` for a job cancel or interruption, ``errored`` otherwise."""
    from services.error_handling import TransferCancelled
    from services.ops_events import CANCELLATION_ERRORS

    if error is None:
        outcome = "succeeded"
    elif isinstance(error, (*CANCELLATION_ERRORS, TransferCancelled)):
        outcome = "cancelled"
    else:
        outcome = "errored"
    emit_event(
        logger, "cdc.cycle.completed", outcome=outcome, error=error,
        job_id=job_id or None, workspace_id=workspace_id or None,
        source_type=src_type or None, destination_type=dest_type or None,
        inserts=None if inserts is None else int(inserts),
        updates=None if updates is None else int(updates),
        upserts=None if upserts is None else int(upserts),
        deletes=int(deletes or 0), table_count=table_count,
        lag_seconds=lag_fields.get("cdc_lag_seconds"),
        lag_bytes=lag_fields.get("replication_lag_bytes"),
        lag_basis=lag_fields.get("cdc_lag_basis"),
        position_kind=(_CDC_POSITION_KIND.get(str(src_type or "").lower(), "cursor")
                       if has_position else "none"),
        delivery=delivery,
    )


def _cdc_lag_fields_or_empty(cdc: Any) -> dict[str, Any]:
    """Lag fields for an event on a failure path, where the reader may be broken."""
    try:
        return _cdc_lag_fields(cdc)
    except Exception as exc:
        logger.debug("cdc lag fields unavailable: %s", type(exc).__name__)
        return {}


def _cdc_lag_fields(cdc: Any) -> dict[str, Any]:
    """Collect lag / heartbeat / last-DDL / plugin fields from a CDC reader.

    Lag seconds never invent catch-up from heartbeat age — see
    ``services.cdc_lag_honesty.observe_cdc_lag``.
    """
    from services.cdc_lag_honesty import observe_cdc_lag

    lag_bytes = None
    lag_seconds = None
    lag_basis = None
    heartbeat_age = None
    last_ddl = None
    heartbeat_at = None
    plugin = None
    slot_name = None
    meta: dict[str, Any] = {}
    if hasattr(cdc, "cdc_metadata"):
        try:
            meta = cdc.cdc_metadata() or {}
            plugin = meta.get("plugin")
            slot_name = meta.get("slot_name")
            if meta.get("replication_lag_bytes") is not None:
                lag_bytes = meta.get("replication_lag_bytes")
            if meta.get("replication_lag_seconds") is not None:
                lag_seconds = meta.get("replication_lag_seconds")
            lag_basis = meta.get("cdc_lag_basis")
            heartbeat_age = meta.get("cdc_heartbeat_age_sec")
        except Exception as exc:
            logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)
    if hasattr(cdc, "replication_lag_bytes") and lag_bytes is None:
        try:
            lag_bytes = cdc.replication_lag_bytes()
        except Exception:
            lag_bytes = None
    if hasattr(cdc, "replication_lag_seconds") and lag_seconds is None:
        try:
            lag_seconds = cdc.replication_lag_seconds()
        except Exception:
            lag_seconds = None
    # Recompute via SSOT when commit clock or byte lag is available.
    # Heartbeat-only readers must not keep inventing catch-up seconds.
    commit_at = getattr(cdc, "_last_event_commit_at", None)
    hb_raw = getattr(cdc, "_last_heartbeat_at", None)
    reader_seconds = lag_seconds
    try:
        if isinstance(commit_at, datetime) or lag_bytes is not None:
            obs = observe_cdc_lag(
                last_event_commit_at=commit_at if isinstance(commit_at, datetime) else None,
                last_heartbeat_at=hb_raw if isinstance(hb_raw, datetime) else None,
                replication_lag_bytes=lag_bytes,
            )
            lag_seconds = obs.get("cdc_lag_seconds")
            lag_basis = obs.get("cdc_lag_basis") or lag_basis
            heartbeat_age = obs.get("cdc_heartbeat_age_sec")
            if obs.get("replication_lag_bytes") is not None:
                lag_bytes = obs.get("replication_lag_bytes")
            if obs.get("freshness_severity"):
                meta = {**meta, "freshness_severity": obs.get("freshness_severity")}
            if obs.get("cdc_lag_unknown_reason"):
                meta = {
                    **meta,
                    "cdc_lag_unknown_reason": obs.get("cdc_lag_unknown_reason"),
                }
        else:
            # Legacy dialect lag_seconds only — keep value, never call it catch-up.
            if reader_seconds is not None and not lag_basis:
                lag_basis = "legacy_seconds"
            if isinstance(hb_raw, datetime):
                from services.cdc_lag_honesty import age_seconds

                heartbeat_age = age_seconds(hb_raw)
    except Exception as exc:
        logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)
    last_ddl = getattr(cdc, "last_ddl_at", None)
    # Heartbeat clock only — never fall back to last event (that greenwashed lag).
    hb = getattr(cdc, "_last_heartbeat_at", None)
    if isinstance(hb, datetime):
        heartbeat_at = hb.astimezone(timezone.utc).isoformat()
    if plugin is None:
        plugin = getattr(cdc, "output_plugin", None)
    if slot_name is None:
        slot_name = getattr(cdc, "slot_name", None)
    lease_fields: dict[str, Any] = {}
    row_filter = None
    lease = getattr(cdc, "_lease", None)
    if lease is not None and hasattr(lease, "theater_fields"):
        try:
            lease_fields = dict(lease.theater_fields() or {})
        except Exception:
            lease_fields = {}
    elif hasattr(cdc, "cdc_metadata"):
        try:
            meta = cdc.cdc_metadata() or {}
            for key in (
                "cdc_lease_holder",
                "cdc_lease_resource",
                "cdc_lease_stale",
                "cdc_lease_heartbeat_age_sec",
                "cdc_lease_backend",
                "cdc_lease_generation",
            ):
                if key in meta:
                    lease_fields[key] = meta[key]
        except Exception as exc:
            logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)
    if hasattr(cdc, "cdc_metadata"):
        try:
            meta = cdc.cdc_metadata() or {}
            if meta.get("cdc_row_filter"):
                row_filter = meta.get("cdc_row_filter")
            elif meta.get("row_filter"):
                row_filter = meta.get("row_filter")
        except Exception as exc:
            logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)
    if row_filter is None:
        row_filter = getattr(cdc, "row_filter", None)
    out: dict[str, Any] = {
        "replication_lag_bytes": lag_bytes,
        "cdc_lag_seconds": lag_seconds,
        "cdc_lag_basis": lag_basis,
        "cdc_heartbeat_age_sec": heartbeat_age,
        "cdc_last_ddl_at": last_ddl,
        "cdc_heartbeat_at": heartbeat_at,
        "cdc_plugin": plugin,
        "cdc_slot_name": slot_name,
        "cdc_publication_name": (
            str(getattr(cdc, "publication_name", "") or "")
            or (str(meta.get("publication_name")) if meta.get("publication_name") else None)
        ),
        "cdc_delivery": "at-least-once",
        **lease_fields,
        **_source_ha_lag_fields(cdc),
        **_cdc_retention_lag_fields(cdc),
    }
    if meta.get("freshness_severity"):
        out["cdc_freshness_severity"] = meta.get("freshness_severity")
    if meta.get("cdc_lag_unknown_reason"):
        out["cdc_lag_unknown_reason"] = meta.get("cdc_lag_unknown_reason")
    # Live pg_replication_slots catalog (PG) beats in-memory consistent_point.
    if meta.get("active") is not None:
        out["cdc_slot_active"] = bool(meta.get("active"))
    if meta.get("slot_exists") is not None:
        out["cdc_slot_exists"] = bool(meta.get("slot_exists"))
    if meta.get("restart_lsn"):
        out["cdc_restart_lsn"] = str(meta.get("restart_lsn"))
    if meta.get("wal_status"):
        out["cdc_wal_status"] = str(meta.get("wal_status"))
        # lost / unreserved is operator-critical — never look "healthy" on lag alone.
        wal = str(meta.get("wal_status") or "").strip().lower()
        if wal in {"lost", "unreserved"}:
            out["cdc_freshness_severity"] = "critical"
            plugin_label = str(plugin or meta.get("plugin") or "cdc").strip().lower()
            if "mysql" in plugin_label or "mariadb" in plugin_label or "binlog" in plugin_label:
                reason_prefix = "mysql_binlog"
            elif "sqlserver" in plugin_label or "mssql" in plugin_label:
                reason_prefix = "sqlserver_cdc"
            else:
                reason_prefix = "pg_replication_slots"
            out["cdc_lag_unknown_reason"] = (
                out.get("cdc_lag_unknown_reason")
                or f"{reason_prefix}.wal_status={wal}"
            )
    if meta.get("active") is False and out.get("cdc_freshness_severity") not in {
        "critical",
        "warn",
    }:
        # Inactive slot while job claims streaming — surface warn (lease/other consumer).
        out["cdc_freshness_severity"] = "warn"
    # Retained WAL is the number an on-call engineer needs first: an idle slot
    # that stops advancing fills the primary's disk, and the job looks healthy
    # right up until the database stops accepting writes.
    confirmed = (
        meta.get("confirmed_flush_lsn")
        or getattr(cdc, "consistent_point_lsn", None)
    )
    if confirmed:
        out["cdc_confirmed_flush_lsn"] = str(confirmed)
    # SQL Server native CDC capture window (parity with PG restart / MySQL oldest).
    if meta.get("min_lsn"):
        out["cdc_min_lsn"] = str(meta.get("min_lsn"))
        if not out.get("cdc_restart_lsn"):
            out["cdc_restart_lsn"] = str(meta.get("min_lsn"))
    if meta.get("max_lsn"):
        out["cdc_max_lsn"] = str(meta.get("max_lsn"))
    if meta.get("max_lsn_time"):
        out["cdc_max_lsn_time"] = str(meta.get("max_lsn_time"))
    capture_inst = meta.get("capture_instance") or meta.get("slot_name")
    if capture_inst:
        out["cdc_capture_instance"] = str(capture_inst)
        if not out.get("cdc_slot_name"):
            out["cdc_slot_name"] = str(capture_inst)
    # Capture-stall: reader at frozen max_lsn is not catch-up.
    if meta.get("capture_stall"):
        out["cdc_capture_stall"] = True
        if meta.get("capture_stall_reason"):
            out["cdc_capture_stall_reason"] = str(meta.get("capture_stall_reason"))
        if meta.get("capture_latency_seconds") is not None:
            out["cdc_capture_latency_seconds"] = meta.get("capture_latency_seconds")
        stall_sev = str(meta.get("capture_stall_severity") or "warn").lower()
        if stall_sev == "critical" or out.get("cdc_freshness_severity") not in {
            "critical",
            "warn",
        }:
            out["cdc_freshness_severity"] = (
                "critical" if stall_sev == "critical" else "warn"
            )
        elif stall_sev == "warn" and out.get("cdc_freshness_severity") != "critical":
            out["cdc_freshness_severity"] = "warn"
        # Clear invented 0s catch-up — tip equality under stall is false green.
        if out.get("cdc_lag_seconds") == 0.0:
            out["cdc_lag_seconds"] = None
            out["cdc_lag_basis"] = "capture_scan"
            out["cdc_lag_unknown_reason"] = (
                out.get("cdc_lag_unknown_reason")
                or out.get("cdc_capture_stall_reason")
                or "capture stalled; reader at frozen max_lsn is not catch-up"
            )
        elif not out.get("cdc_lag_basis") or out.get("cdc_lag_basis") == "wal_bytes":
            out["cdc_lag_basis"] = "capture_scan"
            if not out.get("cdc_lag_unknown_reason") and out.get("cdc_capture_stall_reason"):
                out["cdc_lag_unknown_reason"] = out["cdc_capture_stall_reason"]
    elif meta.get("capture_stall_unknown"):
        out["cdc_capture_stall_unknown"] = True
        if meta.get("capture_stall_reason"):
            out["cdc_capture_stall_reason"] = str(meta.get("capture_stall_reason"))
    if meta.get("capture_latency_seconds") is not None and "cdc_capture_latency_seconds" not in out:
        out["cdc_capture_latency_seconds"] = meta.get("capture_latency_seconds")
    if row_filter:
        out["cdc_row_filter"] = str(row_filter)
    try:
        from services.cdc_mapping_review import open_review_for_source

        source_key = getattr(cdc, "source_key", None) or ""
        table = ""
        if hasattr(cdc, "_qualified_table"):
            try:
                table = str(cdc._qualified_table() or "")
            except Exception:
                table = str(getattr(cdc, "table", "") or "")
        else:
            table = str(getattr(cdc, "table", "") or "")
        review = open_review_for_source(str(source_key), table) if source_key else None
        if review:
            out["mapping_review_required"] = True
            out["mapping_review_id"] = review.get("id")
            out["mapping_review_reason"] = review.get("reason")
            out["mapping_review_honesty"] = review.get("honesty")
    except Exception as exc:
        logging.getLogger(__name__).debug("CDC mapping review lookup skipped: %s", exc)
    return out


def _assert_cdc_lease_before_apply(cdc: Any) -> None:
    """Refuse sink apply when the CDC resource lease was stolen (zombie fence).

    No-op when the connector has no lease guard (unit mocks / non-leased paths).
    Still at-least-once — does not claim platform exactly-once.
    """
    lease = getattr(cdc, "_lease", None)
    if lease is None:
        return
    assert_holder = getattr(lease, "assert_holder", None)
    if callable(assert_holder):
        assert_holder()
        return
    # Older guard shape — renew and raise on fence loss.
    renew = getattr(lease, "renew", None)
    if not callable(renew):
        return
    if renew() is None and getattr(lease, "acquired", True) is False:
        from services.cdc_lease import CdcLeaseConflict

        raise CdcLeaseConflict(
            "CDC lease fenced — refuse zombie apply under at-least-once delivery.",
            holder_id=str(getattr(lease, "holder_id", "") or ""),
            resource=str(getattr(lease, "resource", "") or ""),
            cursor_key=str(getattr(lease, "cursor_key", "") or ""),
        )


def _refuse_log_capture(cdc: Any, dialect: str) -> LogCaptureUnavailable:
    """Turn ``is_available() is False`` into a classified refusal."""
    reason = getattr(cdc, "unavailable_reason", None)
    if not isinstance(reason, LogCaptureRefusal):
        reason = classify_log_capture_failure(
            dialect, f"{dialect} log-based CDC reader reported unavailable"
        )
    return LogCaptureUnavailable(reason, dialect)


def _query_cdc_downgrade(exc: BaseException, dialect: str) -> dict[str, str | bool]:
    """Fields for a run that must read by cursor instead of the change log.

    Fails closed unless the source server itself does not emit a change log: a
    cursor poll cannot observe a DELETE, so substituting it for log capture on a
    repairable attach failure (slot quota, missing grant) silently diverges the
    destination.
    """
    refusal = (
        exc.refusal
        if isinstance(exc, LogCaptureUnavailable)
        else classify_log_capture_failure(dialect, str(exc))
    )
    # PostgreSQL with wal_level below logical is a server that emits no change
    # log, the same as a MySQL install with the binlog off: the run may poll a
    # column the operator declared (D28). It used to be refused here outright,
    # before the poll cursor was even read, so a declared ``updated_at`` with
    # modification_timestamp semantics never ran. A poll on the primary key or
    # an undeclared column is still refused by ``query_cdc_change_refusal``
    # once the cursor is resolved, and that refusal names wal_level (R3-H1).
    if refusal.fail_closed:
        raise RuntimeError(refusal.message(dialect)) from exc
    logging.getLogger(__name__).warning(
        "CDC capture downgraded to cursor polling for %s (%s): %s",
        dialect,
        refusal.cause,
        refusal.detail,
    )
    return refusal.as_fields(dialect)


def _source_ha_lag_fields(cdc: Any) -> dict[str, Any]:
    probe = getattr(cdc, "_source_ha", None)
    if probe is None:
        return {}
    try:
        return dict(probe.job_fields())
    except Exception:
        return {}


def _cdc_retention_lag_fields(cdc: Any) -> dict[str, Any]:
    try:
        from services.cdc_retention_probe import retention_lag_fields

        return retention_lag_fields(cdc)
    except Exception:
        return {}


@dataclass
class CdcState:
    cursor_key: str = ""
    watermark: str | None = None
    running_cursor: str | None = None
    rows_written: int = 0
    rows_skipped: int = 0
    #: Rows the reader handed to the writer (inserts + updates) across every
    #: batch — the run's source population when no source image COUNT exists.
    source_changes_read: int = 0
    inserts: int = 0
    updates: int = 0
    deletes: int = 0
    #: Delete events applied, including keys the destination never held.
    delete_events: int = 0
    ddl_log: list[str] = field(default_factory=list)
    last_dest_summary: dict[str, Any] = field(default_factory=dict)
    last_checksum: str = ""
    # Accumulate quarantine across CDC batches — never keep only the last batch.
    accumulated_rejected_details: list[dict[str, Any]] = field(default_factory=list)
    accumulated_rejected_rows: int = 0
    accumulated_coerced_null_rows: int = 0
    superseded_rejected_details: list[dict[str, Any]] = field(default_factory=list)
    #: Change rows merged so far: a writer numbers findings within its batch,
    #: so two refused rows of two batches both said ``row`` 1 and counted as one.
    rejected_row_base: int = 0
    #: Per destination table: earlier runs' open quarantine identities by key,
    #: loaded on the first delete window (``_record_quarantined_key_deletes``).
    quarantine_index: dict[str, dict[tuple[str, ...], set[str]]] = field(default_factory=dict)
    #: Per destination table — keys from orders and users must not mix.
    census_accs: dict[str, Any] = field(default_factory=dict)
    #: C2 — every batch's parked (unkeyed) deletes, folded for the run.
    parked_deletes: Any = None
    #: Dest COUNT(*) before the first write to each table this run.
    dest_before: DestBeforeCensus = field(default_factory=DestBeforeCensus)

    def acc_for(self, table: str) -> Any:
        from services.row_conservation import KeyCensusAccumulator

        key = str(table or "")
        acc = self.census_accs.get(key)
        if acc is None:
            acc = KeyCensusAccumulator()
            self.census_accs[key] = acc
        return acc


def _parked_tally(state: CdcState) -> Any:
    """The run's fold of parked (unkeyed) deletes, created on first use (C2)."""
    if state.parked_deletes is None:
        from services.cdc_unkeyed_delete import ParkedDeleteTally

        state.parked_deletes = ParkedDeleteTally()
    return state.parked_deletes


def _applied_change_keys(change: ChangeBatch, key_cols: list[str]) -> set[tuple[str, ...]]:
    """Whole keys this window upserted or deleted, spelled as the ladder spells them."""
    from services.verification_ladder import _pk_key

    from .reconcile_step import _ladder_key

    keys: set[tuple[str, ...]] = set()
    for record in [*(change.inserts or []), *(change.updates or [])]:
        key = _ladder_key(record, key_cols)
        if key is not None:
            keys.add(key)
    return keys | _deleted_change_keys(change, key_cols)


def _deleted_change_keys(change: ChangeBatch, key_cols: list[str]) -> set[tuple[str, ...]]:
    """Whole keys this window deleted, spelled as the ladder spells them."""
    from services.verification_ladder import _pk_key

    from .reconcile_step import _ladder_key

    keys: set[tuple[str, ...]] = set()
    for raw in change.deletes or []:
        if isinstance(raw, dict):
            key = _ladder_key(raw, key_cols)
        elif isinstance(raw, (list, tuple)) and len(raw) == len(key_cols):
            parts = tuple(_pk_key(v) for v in raw)
            key = None if any(p is None for p in parts) else parts  # type: ignore[assignment]
        elif len(key_cols) == 1 and not isinstance(raw, (list, tuple)):
            part = _pk_key(raw)
            key = (part,) if part is not None else None
        else:
            key = None
        if key is not None:
            keys.add(key)
    return keys


def _record_quarantined_key_deletes(
    state: CdcState,
    change: ChangeBatch | None,
    key_cols: list[str],
    job_id: str,
    destination: Any,
) -> None:
    """Tombstone deleted keys that an earlier run of this pipeline left quarantined.

    The destination keeps no row for a deleted key, so a replay could not tell
    "deleted after the image" from "never landed" and would resurrect it. Only
    keys with a persisted quarantine finding are recorded, so ordinary deletes
    cost one lookup per run. Called before the watermark advances: if the
    tombstone cannot be persisted, the window must not advance.
    """
    if change is None or not change.deletes or not key_cols or not state.cursor_key or not job_id:
        return
    from services.quarantine_dlq import (
        open_pipeline_quarantine_findings,
        record_cdc_key_deletes,
        replay_row_identity,
    )

    from .reconcile_step import _rejected_key

    table = str(getattr(destination, "table", None) or "")
    try:
        index = state.quarantine_index.get(table)
        if index is None:
            index = {}
            for d in open_pipeline_quarantine_findings(state.cursor_key, table):
                key = _rejected_key(d, key_cols)
                if key is not None:
                    index.setdefault(key, set()).add(replay_row_identity(d))
            state.quarantine_index[table] = index
        identities = sorted(
            {i for k in _deleted_change_keys(change, key_cols) for i in index.get(k, ())}
        )
        if identities:
            record_cdc_key_deletes(
                job_id=str(job_id),
                pipeline_key=state.cursor_key,
                dest_table=table,
                identities=identities,
                lsn=str(extract_cdc_lsn(change.resume_token) or ""),
            )
    except Exception as exc:
        raise RuntimeError(
            "CDC delete of a quarantined key could not be recorded — refuse watermark "
            f"advance (a replay would resurrect the deleted key): {exc}"
        ) from exc


def _supersede_rejected_images(
    state: CdcState,
    change: ChangeBatch | None,
    key_cols: list[str],
    new_details: list[dict[str, Any]],
    job_id: str,
) -> None:
    """Close earlier quarantined images of keys a later window applied.

    A rejected CDC image whose key a later change then wrote (or deleted) is
    history, not pending work: left open, Gate-8 excluded the key from the
    source side while the destination held its newer row (false failure), and
    a replay would regress the key to the stale image. The DLQ records the
    supersession so Inspect and replay drop those findings too.
    """
    if change is None or not key_cols or not job_id or not state.accumulated_rejected_details:
        return
    from .reconcile_step import _rejected_key

    applied = _applied_change_keys(change, key_cols)
    applied -= {k for k in (_rejected_key(d, key_cols) for d in new_details) if k is not None}
    if not applied:
        return
    superseded = [
        d for d in state.accumulated_rejected_details if _rejected_key(d, key_cols) in applied
    ]
    if not superseded:
        return
    from services.quarantine_dlq import append_dlq_event, count_finding_rows, replay_row_identity

    identities = sorted({replay_row_identity(d) for d in superseded})
    try:
        append_dlq_event(
            job_id=str(job_id),
            action="quarantine_superseded",
            rows=len(identities),
            details={
                "identities": identities,
                "reason": "a later change to the same key was applied in this run",
            },
        )
    except Exception as exc:
        raise RuntimeError(
            "CDC quarantine supersession could not be recorded — refuse watermark "
            f"advance (a stale image would stay replayable): {exc}"
        ) from exc
    gone = {id(d) for d in superseded}
    state.accumulated_rejected_details = [
        d for d in state.accumulated_rejected_details if id(d) not in gone
    ]
    state.accumulated_rejected_rows = max(
        0, int(state.accumulated_rejected_rows) - count_finding_rows(superseded)
    )
    state.superseded_rejected_details.extend(
        {**d, "superseded": True} for d in superseded
    )


def _merge_cdc_dest_summary(
    state: CdcState,
    dest_summary: dict[str, Any] | None,
    *,
    job_id: str = "",
    destination: Any = None,
    change: ChangeBatch | None = None,
    key_cols: list[str] | None = None,
) -> dict[str, Any]:
    """Merge batch quarantine into CDC state and persist DLQ before watermark.

    Soft-quarantine CDC must still advance (at-least-once + DLQ), but earlier
    batches' rejected_details must not disappear when ``last_dest_summary`` is
    overwritten.
    """
    incoming = dict(dest_summary or {})
    # A writer stamps the batch it just wrote as ``source_row_count``; that is
    # one page, not the run's population. The run stamps its own count once.
    incoming.pop("source_row_count", None)
    incoming.pop("source_row_count_source", None)
    new_details = [
        dict(d) for d in (incoming.get("rejected_details") or []) if isinstance(d, dict)
    ]
    if change is not None:
        from .job_quarantine import rebase_batch_rejects

        new_details = rebase_batch_rejects(
            new_details, batch_start=state.rejected_row_base, row_basis="cdc_change"
        )
        state.rejected_row_base += len(change.inserts or []) + len(change.updates or [])
    if new_details:
        if not str(job_id or "").strip():
            raise RuntimeError(
                "CDC quarantine rows present but job_id is missing — refuse "
                "watermark advance (cannot durable DLQ; rows cannot disappear)"
            )
        try:
            from services.quarantine_dlq import persist_rejected_rows

            persist_rejected_rows(
                job_id=str(job_id),
                rejected_details=new_details,
                source="cdc_batch",
                connector=str(
                    getattr(destination, "format", None)
                    or getattr(destination, "kind", None)
                    or ""
                ),
                pipeline_key=state.cursor_key,
                dest_table=str(getattr(destination, "table", None) or ""),
            )
            incoming["quarantine_cdc_durable"] = True
            incoming["quarantine_durable"] = True
        except Exception as qexc:
            incoming["quarantine_durable"] = False
            incoming["quarantine_dlq_error"] = str(qexc)[:300]
            raise RuntimeError(
                "CDC quarantine DLQ persist failed — refuse watermark advance "
                f"(rows cannot disappear): {qexc}"
            ) from qexc

    _supersede_rejected_images(state, change, list(key_cols or []), new_details, str(job_id or ""))
    state.accumulated_rejected_details.extend(new_details)
    state.accumulated_rejected_rows += int(incoming.get("rejected_rows") or 0) or len(
        new_details
    )
    state.accumulated_coerced_null_rows += int(incoming.get("coerced_null_rows") or 0)

    merged = {**(state.last_dest_summary or {}), **incoming}
    merged["rejected_details"] = list(state.accumulated_rejected_details)
    merged["rejected_rows"] = int(state.accumulated_rejected_rows)
    merged["coerced_null_rows"] = int(state.accumulated_coerced_null_rows)
    merged["rejected_details_total"] = len(state.accumulated_rejected_details)
    if state.superseded_rejected_details:
        merged["superseded_rejected_details"] = list(state.superseded_rejected_details)
        merged["superseded_rejected_rows"] = len(state.superseded_rejected_details)
    if incoming.get("quarantine_durable"):
        merged["quarantine_dlq_persisted_count"] = len(state.accumulated_rejected_details)
    state.last_dest_summary = merged
    return merged


def _records_to_matrix(records: list[dict[str, Any]], headers: list[str]) -> list[list[str]]:
    """CDC matrix with SQL NULL ≠ empty string; absent keys stay missing sentinels."""
    from services.value_serializer import DF_MISSING_SENTINEL, is_missing_sentinel

    rows: list[list[str]] = []
    for r in records:
        row: list[str] = []
        for h in headers:
            if h not in r:
                row.append(DF_MISSING_SENTINEL)
            else:
                val = r.get(h)
                # Present DF_MISSING must stay omit-from-SET (never cell_to_string → "").
                if is_missing_sentinel(val):
                    row.append(DF_MISSING_SENTINEL)
                else:
                    row.append(cell_to_string(val, preserve_sql_null=True))
        rows.append(row)
    return rows


def _source_headers(headers: list[str], mappings: list[dict[str, Any]]) -> tuple[list[str], list[str]]:
    """Return source headers as expected by _write_batch and the target column list."""
    from services.mapping_constraints import is_intentional_omit

    return headers, [
        str(m.get("target") or m["source"]).strip()
        for m in mappings if m.get("source") and not is_intentional_omit(m)
    ]


def _reader_wire_cell(value: Any) -> Any:
    """Mark a batch-reader cell as already encoded for the wire.

    The batch readers this engine polls hand back wire text: SQL NULL is the
    ``__DF_SQL_NULL__`` sentinel and a source string that spells a sentinel is
    already escaped. Left as a bare ``str``, the apply path encoded it a second
    time, so every NULL a query-CDC poll read landed in the destination as the
    literal text ``__DF_SQL_NULL__`` — and Gate-8, which reads that sentinel as
    NULL on both sides, could not see it. A typed value a reader returns as is
    (``None``, ``Decimal``) stays raw and is encoded once.
    """
    from services.value_serializer import WireCell

    if isinstance(value, str) and not isinstance(value, WireCell):
        return WireCell(value)
    return value


class CdcEngine:
    """Query-based CDC engine."""

    def __init__(
        self,
        src_cfg: dict[str, Any],
        src_type: str,
        table_name: str,
        cursor_field: str,
        primary_key: str,
        watermark: str | None,
        columns: list[str] | None = None,
        schema: dict[str, str] | None = None,
        batch_size: int = CHUNK_SIZE,
        tombstone_column: str | None = None,
    ) -> None:
        self.src_cfg = src_cfg
        self.src_type = src_type
        self.table_name = table_name
        self.cursor_field = cursor_field
        self.primary_key = primary_key
        self.watermark = watermark
        self.batch_size = batch_size
        self.columns = columns or []
        self.schema = schema or {}
        self.tombstone_column = tombstone_column or _detect_tombstone_column(self.schema, self.columns)

    def _read(self, cursor_after: str | None = None) -> Iterator[tuple[list[str], list[list[str]]]]:
        """Yield (headers, rows) batches from the source table."""
        # Empty-string watermarks are valid (e.g. '' cursor after coalesce) —
        # truthiness checks would re-snapshot forever.
        if cursor_after is None:
            yield from self._read_snapshot_pages()
            return
        yield from self._read_keyset_pages(cursor_after)

    def _read_snapshot_pages(self) -> Iterator[tuple[list[str], list[list[str]]]]:
        """Offset-paged full read (no cursor)."""
        offset = 0
        while True:
            result, _ = _unwrap_read(
                _read_batch(
                    self.src_type,
                    self.src_cfg,
                    self.table_name,
                    self.columns or None,
                    offset,
                    self.batch_size,
                    cursor_column="",
                    cursor_after=None,
                    cursor_type=None,
                    database=self.src_cfg.get("database", ""),
                )
            )
            rows = list(getattr(result, "rows", None) or []) if result else []
            if not rows:
                break
            yield result.headers, rows
            offset += len(rows)

    def _keyset_tiebreak(self) -> str:
        pk = (self.primary_key or "").strip()
        return pk if pk and pk != self.cursor_field else ""

    def _read_keyset_pages(
        self, cursor_after: str
    ) -> Iterator[tuple[list[str], list[list[str]]]]:
        """Keyset-paged read of every row past ``cursor_after``.

        Source readers ignore ``offset`` once a cursor is supplied, so each
        page must seek from the previous page's maximum ``(cursor, pk)``
        bookmark. The first seek is cursor-only (the persisted watermark);
        every later seek is composite when a tie-break primary key exists, so
        a page of rows sharing one cursor value still advances. A page whose
        bookmark does not advance is a spin and fails closed instead of
        re-reading the same rows forever.
        """
        cursor_type = infer_watermark_type([cursor_after]).value
        tiebreak = self._keyset_tiebreak()
        key_columns = [self.cursor_field] + ([tiebreak] if tiebreak else [])
        bookmark = cursor_after
        while True:
            result, _ = _unwrap_read(
                _read_batch(
                    self.src_type,
                    self.src_cfg,
                    self.table_name,
                    self.columns or None,
                    0,
                    self.batch_size,
                    cursor_column=self.cursor_field,
                    cursor_after=bookmark,
                    cursor_type=cursor_type,
                    cursor_primary_key=tiebreak or None,
                    database=self.src_cfg.get("database", ""),
                )
            )
            rows = list(getattr(result, "rows", None) or []) if result else []
            if not rows:
                break
            headers = result.headers
            next_bookmark = max_keyset_bookmark(rows, headers, key_columns)
            if next_bookmark is None:
                raise RuntimeError(
                    f"CDC cursor page for {self.table_name!r} carries no "
                    f"{key_columns!r} value to advance from; refusing to re-read"
                )
            order = compare_keyset_bookmark(next_bookmark, bookmark)
            if order is not None and order <= 0:
                raise RuntimeError(
                    f"CDC cursor for {self.table_name!r} did not advance past "
                    f"{bookmark!r} (page max {next_bookmark!r}); every row on the "
                    "page shares the cursor value and no tie-break key can order "
                    "them — declare a primary key or a unique cursor"
                )
            yield headers, rows
            if len(rows) < self.batch_size:
                break
            bookmark = next_bookmark

    def _yield_batches(self, reader: Iterator[tuple[list[str], list[list[str]]]]) -> Iterator[ChangeBatch]:
        """Stream batches from a (headers, rows) reader without materializing all rows."""
        buffer: list[dict[str, Any]] = []
        headers: list[str] = []
        emitted = False
        for h, rows in reader:
            if not headers:
                headers = h
                # An inherited multi-table stream reads the table (no column
                # list). Soft-delete detection needs those real names; the
                # primary table's schema must not decide them.
                if not self.tombstone_column and not self.columns:
                    self.tombstone_column = _detect_tombstone_column(
                        self.schema, headers
                    )
            for row in rows:
                buffer.append(
                    {
                        h: _reader_wire_cell(row[i]) if i < len(row) else ""
                        for i, h in enumerate(headers)
                    }
                )
                if len(buffer) >= self.batch_size:
                    yield self._split_batch(buffer)
                    emitted = True
                    buffer = []
        if buffer:
            yield self._split_batch(buffer)
        elif not emitted:
            yield ChangeBatch()

    def _split_batch(self, records: list[dict[str, Any]]) -> ChangeBatch:
        if not self.tombstone_column:
            return ChangeBatch(inserts=records)
        inserts = [r for r in records if not _is_tombstone_set(r, self.tombstone_column)]
        deletes = [
            str(r.get(self.primary_key, "")) for r in records
            if _is_tombstone_set(r, self.tombstone_column) and r.get(self.primary_key)
        ]
        return ChangeBatch(inserts=inserts, deletes=deletes)

    def snapshot(self) -> Iterator[ChangeBatch]:
        """Yield the full source table as a single INSERT-only change batch."""
        yield from self._yield_batches(self._read())

    def poll(self) -> Iterator[ChangeBatch]:
        """Yield changes since the last watermark."""
        if self.watermark is None:
            yield from self.snapshot()
            return
        yield from self._yield_batches(self._read(cursor_after=self.watermark))


def _max_cursor_value(records: list[dict[str, Any]], cursor_field: str, wm_type: WatermarkType) -> str | None:
    values = [str(r.get(cursor_field, "")) for r in records if r.get(cursor_field) is not None]
    return max_watermark(values, wm_type)


def _shared_snapshot_censuses(
    plan: dict[str, Any], dest_type: str, dest_cfg: dict[str, Any], src_cfg: dict[str, Any],
    stream_cfg: dict[str, dict[str, Any]], selected: list[Any],
) -> dict[str, Any]:
    """One snapshot key census per stream whose destination table already existed (E3-006)."""
    from services.cdc_snapshot_sweep import SnapshotKeyCensus, plan_snapshot_sweep
    from services.cdc_snapshot_window import _pk_columns

    delete_modes = {
        str(getattr(c, "name", "") or ""): str(getattr(c, "delete_mode", "") or "")
        for c in (selected or [])
    }
    out: dict[str, Any] = {}
    for name, cfg in stream_cfg.items():
        absent = _dest_table_absent(dest_type, dest_cfg, str(name))
        pk_source = _pk_columns(cfg["primary_key"])
        sweep = plan_snapshot_sweep(
            plan, dest_type=dest_type, dest_absent_before=absent, source_cfg=src_cfg,
            mappings=list(cfg.get("mappings") or []), pk_sources=pk_source,
            delete_mode=delete_modes.get(name, ""),
        )
        if sweep is not None:
            out[name] = SnapshotKeyCensus(pk_source, sweep)
    return out


def _sweep_shared_snapshot(
    censuses: dict[str, Any], destination: Any, stream_cfg: dict[str, dict[str, Any]],
    ddl_log: list[str],
) -> dict[str, dict[str, Any]]:
    """Settle each stream's destination keys its complete snapshot did not present.

    Returns the per-stream findings; the caller stamps them on the summary it
    returns (the stream phase rebinds its running summary per batch).
    """
    if not censuses:
        return {}
    from services.cdc_snapshot_window import _pk_columns

    saved = getattr(destination, "table", None)
    findings: dict[str, dict[str, Any]] = {}
    try:
        for name, census in censuses.items():
            cfg = stream_cfg[name]
            maps = list(cfg.get("mappings") or [])
            pk_source = _pk_columns(cfg["primary_key"])
            # Inherited mappings are identity; the stream's own key columns only
            # (never another stream's headers) reach the kernel.
            pk_target = (
                list(pk_source)
                if cfg.get("mappings_inherited")
                else [map_source_to_target(c, maps) or c for c in pk_source]
            )
            destination.table = name
            result = census.settle(destination, mappings=maps, pk_target_cols=pk_target)
            findings[name] = result
            ddl_log.append(f"{name}: {result['finding']}")
    finally:
        destination.table = saved
    return findings


def _stamp_snapshot_leftover(summary: dict[str, Any], findings: dict[str, dict[str, Any]]) -> None:
    if not findings:
        return
    summary["snapshot_leftover"] = findings
    removed = {n: r["removed"] for n, r in findings.items() if r.get("removed")}
    if removed:
        summary["snapshot_leftover_deleted"] = removed


def _dest_table_absent(dest_type: str, dest_cfg: dict[str, Any], table: str) -> bool | None:
    """True only when the destination table is provably absent before this run.

    ``None`` when the probe could not answer (a driver without a metadata
    probe, a probe that errored): unknown is neither "absent" (a missed probe
    must never turn a failed run into a drop) nor "populated" (the snapshot
    sweep must not take an unanswerable probe for an existing table).
    """
    from services.dest_precount import destination_table_exists
    from services.dialect_profiles import schema_from_cfg

    try:
        exists = destination_table_exists(
            dest_type,
            dest_cfg,
            schema=schema_from_cfg(dest_type, dest_cfg),
            table_name=str(table or ""),
        )
    except Exception:  # noqa: BLE001 - an unanswerable probe is unknown
        return None
    if exists is None:
        return None
    return exists is False


def _drop_created_table_left_empty(
    dest_type: str,
    dest_cfg: dict[str, Any],
    table: str,
    ddl_log: list[str],
) -> bool:
    """Drop the table a failed first run created when it landed no row.

    Overwrite and upsert already return a failed run's destination to the
    state it was found in (``batch_undo``). A CDC run that failed on its first
    batch kept an empty table whose columns, typed from the failed mapping, the
    next run then reused (D177). A table that holds any row is kept: the
    snapshot checkpoint and the upserts are resumable, and deleting landed rows
    is not a rollback. Never raises: the failure that got here stays the error.
    """
    from connectors.table_manager import drop_table
    from services.dest_precount import precount_table
    from services.dest_quarantine import dlq_table_name
    from services.dialect_profiles import schema_from_cfg

    try:
        if precount_table(dest_type, dest_cfg, table) != 0:
            return False
        schema = schema_from_cfg(dest_type, dest_cfg)
        dropped = bool(drop_table(dest_type, dest_cfg, table, schema=schema))
        if dropped:
            ddl_log.append(
                f"CDC first run failed before landing a row; dropped the table it "
                f"created ({table})."
            )
            try:
                # FAIL_JOB litters ``{table}_df_quarantine`` beside the table.
                drop_table(dest_type, dest_cfg, dlq_table_name(table), schema=schema)
            except Exception:  # noqa: BLE001 - the DLQ may never have been created
                logging.getLogger(__name__).debug("no CDC quarantine table to drop")
        return dropped
    except Exception as exc:  # noqa: BLE001
        logging.getLogger(__name__).warning(
            "Dropping the empty CDC destination table %s failed: %s", table, exc
        )
        return False


def _stamp_cdc_lsn(
    change: ChangeBatch,
    headers: list[str],
    mappings: list[dict[str, Any]],
    column_types: dict[str, str],
) -> tuple[list[str], list[dict[str, Any]], dict[str, str]]:
    """Attach ``_df_lsn`` from the batch resume token for monotonic MERGE at the dest."""
    lsn = extract_cdc_lsn(change.resume_token)
    if not lsn:
        return headers, mappings, column_types
    for record in change.inserts:
        record[DF_LSN_COL] = lsn
    for record in change.updates:
        record[DF_LSN_COL] = lsn
    out_headers = list(headers)
    out_mappings = list(mappings)
    out_types = dict(column_types)
    if DF_LSN_COL not in out_headers:
        out_headers.append(DF_LSN_COL)
    if not any(m.get("source") == DF_LSN_COL for m in out_mappings):
        out_mappings.append(
            {"source": DF_LSN_COL, "target": DF_LSN_COL, "confidence": 1.0}
        )
    out_types.setdefault(DF_LSN_COL, "string")
    return out_headers, out_mappings, out_types


def _truthy_cfg(cfg: dict[str, Any] | None, *keys: str) -> bool:
    from services.cdc_exactly_once import cfg_truthy

    return cfg_truthy(cfg, *keys)


def _gate_cdc_sink(
    *,
    dest_type: str,
    dest_cfg: dict[str, Any] | None,
    has_primary_key: bool,
) -> dict[str, Any]:
    """Fail-fast append-only CDC sinks unless operator opts in.

    ``require_exactly_once`` on the destination config fails closed unless the
    sink can commit apply + dest offset in one transaction.
    """
    return gate_cdc_destination(
        dest_type=dest_type,
        has_primary_key=has_primary_key,
        write_mode="upsert",
        # CDC transfer always stamps DF_LSN_COL on upsert routes.
        has_lsn_column=True,
        allow_append_only=_truthy_cfg(
            dest_cfg, "allow_append_only", "cdc_allow_append_only"
        ),
        require_exactly_once=_truthy_cfg(
            dest_cfg, "require_exactly_once", "cdc_require_exactly_once"
        ),
        require_effectively_once=_truthy_cfg(
            dest_cfg, "require_effectively_once", "cdc_require_effectively_once"
        ),
        dest_cfg=dest_cfg,
    )


def _refuse_cdc_advance_on_abort(
    dest_summary: dict[str, Any] | None,
    validation_mode: str,
    rows_committed: int = 0,
) -> None:
    """Raise when CDC must not advance watermark/ack after abort-class rejects.

    At-least-once CDC must redeliver FAIL_JOB / strict-blocked rows. Advancing
    the cursor after quarantine would permanently skip them.
    """
    from connectors.writer_common import (
        reject_on_strict_policy,
        transform_error_policy_for_validation_mode,
    )

    if not isinstance(dest_summary, dict):
        return
    if dest_summary.get("ok") is False:
        abort = str(
            dest_summary.get("error")
            or "CDC destination write blocked — refuse watermark advance"
        )
    else:
        abort = reject_on_strict_policy(
            transform_error_policy_for_validation_mode(validation_mode),
            dest_summary.get("rejected_details") or [],
            "CDC",
        )
    if abort and rows_committed > 0:
        # DATA-4: the batch was applied before this verdict, so "blocks partial
        # write" with records=0 hid the rows the destination now holds.
        from .adapters import WriteBatchBlocked

        raise WriteBatchBlocked(
            abort.replace("strict error policy blocks partial write", "strict error policy stopped the run")
            + f" This CDC run had already written {int(rows_committed):,} row(s); they stay on "
            "the destination. The CDC position did not move, so the next run applies these "
            "changes again once the refused value is fixed.",
            rejected_details=list(dest_summary.get("rejected_details") or []),
            rows_written=int(rows_committed),
            dest_summary=dest_summary,
        )
    if abort:
        raise ValueError(abort)


def _split_unparsed_sql_redo(
    records: list[dict[str, Any]] | None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Hold unparsed LogMiner SQL_REDO out of dest upsert — quarantine only."""
    keep: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []
    for rec in records or []:
        if is_unparsed_sql_redo(rec):
            rejected.append(sql_redo_reject_detail(rec))
        else:
            keep.append(rec)
    return keep, rejected


def _stamp_unparsed_sql_redo_summary(
    dest_summary: dict[str, Any] | None,
    rejected_details: list[dict[str, Any]],
) -> dict[str, Any]:
    out = dict(dest_summary or {})
    if not rejected_details:
        return out
    out.setdefault("rejected_details", [])
    out["rejected_details"] = list(out["rejected_details"]) + list(rejected_details)
    out["rejected_rows"] = int(out.get("rejected_rows") or 0) + len(rejected_details)
    out["error_policy"] = "quarantine"
    out["cdc_unparsed_sql_redo"] = len(rejected_details)
    return out


def _change_column_names(change: ChangeBatch) -> list[str]:
    """Column names present on this batch's inserts and updates, in first-seen order.

    ``_df_lsn`` is stamped later and is not part of the table's own set.
    """
    ordered: list[str] = []
    seen: set[str] = set()
    for record in list(change.inserts or []) + list(change.updates or []):
        if not isinstance(record, dict):
            continue
        for key in record:
            name = str(key).strip()
            folded = name.casefold()
            if not name or folded in seen or folded == "_df_lsn":
                continue
            seen.add(folded)
            ordered.append(name)
    return ordered


def _note_inherited_map(summary: dict[str, Any] | None, note: str) -> dict[str, Any]:
    """Surface why another table's column map was not applied. Once per note."""
    out = dict(summary or {})
    text = (note or "").strip()
    if not text:
        return out
    warnings = [str(item) for item in (out.get("warnings") or [])]
    if text not in warnings:
        warnings.append(text)
    out["warnings"] = warnings
    return out


def _align_inherited_batch(
    mappings: list[dict[str, Any]],
    headers: list[str],
    change: ChangeBatch,
    pk_target_col: str | list[str],
    pk_source_cols: list[str],
    lock: dict[str, Any] | None,
) -> tuple[list[dict[str, Any]], list[str], str | list[str], str]:
    """Keep this batch's columns when the map was borrowed from another table.

    A later delete-only batch has no row image. ``lock`` remembers the first
    image so that batch does not fall back to the primary table's schema and
    rename the delete key.
    """
    from services.multi_stream_plan import adopt_inherited_mappings
    from services.sync_cursor import map_source_to_target

    imaged = _change_column_names(change)
    note = ""
    if imaged:
        mappings, note = adopt_inherited_mappings(mappings, imaged)
        headers = imaged
        if lock is not None:
            if lock.get("noted"):
                note = ""
            elif note:
                lock["noted"] = True
            lock["mappings"] = list(mappings)
            lock["headers"] = list(headers)
    elif lock and lock.get("mappings"):
        mappings = list(lock["mappings"])
        headers = list(lock.get("headers") or headers)
    elif pk_source_cols:
        # No row image yet, and none remembered. Another table's schema must
        # not become this batch's column list or its delete key.
        mappings = [
            {"source": col, "target": col, "confidence": 0.95}
            for col in pk_source_cols
        ]
        headers = list(pk_source_cols)
    if pk_source_cols:
        resolved = [map_source_to_target(col, mappings) or col for col in pk_source_cols]
        pk_target_col = resolved[0] if len(resolved) == 1 else ",".join(resolved)
    return list(mappings), list(headers), pk_target_col, note


def _stash_reconcile_evidence(
    dest_summary: dict[str, Any], change: Any, pk_target_col: str = ""
) -> None:
    """Stash the bounded source sample / delete keys Gate-8 reads back.

    Every delivery branch must leave this evidence, or the streaming write has
    nothing to prove against and is refused.
    """
    sample_rows = list(change.inserts or []) + list(change.updates or [])
    if sample_rows:
        dest_summary["reconcile_sample"] = sample_rows[:50]
    if change.deletes:
        # PK tombstones for post-write absence proof (not full after-images).
        dest_summary["reconcile_deletes"] = [str(k) for k in change.deletes[:50]]
        dest_summary["reconcile_delete_count"] = len(change.deletes)
        if pk_target_col:
            from services.cdc_snapshot_window import _pk_columns

            # Composite tombstones are unit-separator joins; the proof needs every column.
            dest_summary["reconcile_delete_key_columns"] = _pk_columns(pk_target_col)


def _census_without_rejected_keys(
    census_acc: Any,
    dest_summary: dict[str, Any],
    *,
    key_cols: list[str],
    dest_type: str,
    dest_cfg: dict[str, Any],
    dest_table: str,
    change: ChangeBatch | None = None,
) -> dict[str, Any] | None:
    """Withdraw the keys this batch's writer quarantined from the run census.

    A key held out for its own values (width, type, CHECK) did not land; a
    UNIQUE / FK refusal may concern one copy of a key that did, so it stays
    counted and the ledger stays unproven. A key whose post-write probe fails
    stays counted too. So does a key the batch also wrote another image of:
    that image landed, so the key is an insert or update, not a hold-out.
    """
    from collections import Counter

    from services.dest_precount import destination_key_hits
    from services.row_conservation import coerce_pk_part

    from .reconcile_step import _ROW_DECIDED_MARKERS, _ladder_key, _rejected_key

    def _bind(part: str) -> Any:
        value = coerce_pk_part(part)
        return value if str(value) == part else part

    keys: list[tuple[str, ...]] = []
    refused: Counter[tuple[str, ...]] = Counter()
    for detail in dest_summary.get("rejected_details") or []:
        if not isinstance(detail, dict) or detail.get("disposition") == "coerced_null":
            continue
        rejected = _rejected_key(detail, key_cols)
        if rejected is not None:
            refused[rejected] += 1
        reason = str(detail.get("reason") or detail.get("failure_reason") or "").lower()
        if any(marker in reason for marker in _ROW_DECIDED_MARKERS):
            continue
        key = _rejected_key(detail, key_cols)
        if key is not None and key not in keys:
            keys.append(key)
    if change is not None:
        images = Counter(
            k for k in (_ladder_key(r, key_cols)
                        for r in [*(change.inserts or []), *(change.updates or [])])
            if k is not None
        )
        keys = [k for k in keys if images[k] <= refused[k]]
    if not keys:
        return None
    stored: set[tuple[str, ...]] = set()
    probed: list[tuple[str, ...]] = []
    try:
        for key in keys:
            hits = destination_key_hits(
                dest_type,
                dict(dest_cfg),
                schema=str(dest_cfg.get("schema") or ""),
                table_name=dest_table,
                key_columns=list(key_cols),
                keys=[tuple(_bind(p) for p in key)],
            )
            if hits is None:
                continue
            probed.append(key)
            if int(hits):
                stored.add(key)
    except Exception as exc:
        logger.warning("CDC census kept quarantined keys: %s", exc, exc_info=exc)
        return None
    if not census_acc.withdraw_rejected(probed, stored):
        return None
    census = census_acc.to_census()
    return census.to_dict() if census is not None else None


def _without_open_quarantine(
    state: CdcState, rows: list[dict[str, Any]], key_cols: list[str]
) -> list[dict[str, Any]]:
    """Source rows the destination lacks because this run quarantined them.

    Their absence is the open DLQ finding. Image repair re-applied the same
    refused image, which was refused again and persisted as a second finding
    for one row (QA4: 4 DLQ rows for 2 rejected keys).
    """
    if not rows or not key_cols or not state.accumulated_rejected_details:
        return rows
    from .reconcile_step import _ladder_key, _rejected_key

    open_keys = {
        k
        for k in (_rejected_key(d, key_cols) for d in state.accumulated_rejected_details)
        if k is not None
    }
    return [r for r in rows if _ladder_key(r, key_cols) not in open_keys]


def _repairable_image(
    rows: list[dict[str, Any]], key_cols: list[str]
) -> tuple[list[dict[str, Any]], int]:
    """Source rows the image repair may upsert; and how many it may not.

    The repair re-reads the source to find rows the destination lacks. A row
    whose declared key is NULL is always "missing": the writer held it out
    (and the run counted it rejected), since no key can address it, so it is
    left out here (its rejection already stands). The scan's cells arrive
    marked as reader wire (``cdc_value_digest._as_dicts``), so a NULL in another
    column stays NULL; marking again is a no-op kept for callers that pass
    their own rows.
    """
    from services.cdc_snapshot_window import _pk_value

    kept: list[dict[str, Any]] = []
    held = 0
    for row in rows or []:
        if not isinstance(row, dict):
            continue
        # Reader rows by contract: mark first, so a NULL is the reader's NULL
        # and a literal key (escaped on the wire) stays a key (review F1).
        marked = {k: _reader_wire_cell(v) for k, v in row.items()}
        if key_cols and _pk_value(marked, key_cols) is None:
            held += 1
            continue
        kept.append(marked)
    return kept, held


def _apply_source_truncate(
    dest_type: str, dest_cfg: dict[str, Any], dest_table: str, change: ChangeBatch
) -> int:
    """Empty the destination for a source TRUNCATE before the batch's changes (DATA-1)."""
    if not getattr(change, "truncated", False):
        return 0
    from connectors.table_manager import _missing_table_error
    from services.cdc_truncate_apply import empty_destination_for_source_truncate

    try:
        return empty_destination_for_source_truncate(
            dest_type, dest_cfg, dest_table, dest_cfg.get("schema")
        )
    except Exception as exc:
        if _missing_table_error(exc):
            return 0
        raise


def _stamp_truncate(summary: Any, change: ChangeBatch, rows: int) -> None:
    if isinstance(summary, dict) and getattr(change, "truncated", False):
        summary["source_truncated"] = True
        summary["source_truncate_deleted_rows"] = int(rows)


def _refuse_cdc_without_deletes(dest_type: str, destination: Any, dest_cfg: dict[str, Any], table: str) -> None:
    """Refuse CDC before the snapshot when the destination can't apply deletes (CLM-2)."""
    from services.cdc_destination_support import (
        cdc_deletes_supported,
        unsupported_cdc_deletes_message,
    )
    from services.cdc_exactly_once import dest_allow_append_only

    if cdc_deletes_supported(dest_type):
        return
    if dest_allow_append_only(destination) or _truthy_cfg(
        dest_cfg, "allow_append_only", "cdc_allow_append_only"
    ):
        return
    from services.data_errors import CdcDeletesUnsupported

    raise CdcDeletesUnsupported(unsupported_cdc_deletes_message(dest_type, table))


class CdcKeyTransformUnsupported(ValueError):
    """CDC cannot safely apply a key mapping to delete identities."""


# Operator spellings that do not change a delete identity. A write-path
# cast (``integer``, ``decimal``) is not in this set: it is a configured
# transform when the operator stored it, and it is not one when
# ``declared_transform`` says they stored none (DW-D464).
_CDC_IDENTITY_KEY_TRANSFORMS = frozenset(
    {"", "none", "null", "direct", "identity", "passthrough"}
)


def _configured_key_transform(mapping: dict[str, Any]) -> str:
    """The transform the operator configured for this column.

    A column profile, a suggested carrier and the write-path wire cast are
    not operator transforms. ``attach_transforms_to_mappings`` records the
    stored value on ``declared_transform`` before it rewrites ``transform``
    to ``integer`` / ``decimal`` so a bad cell quarantines. When that field
    is absent, ``transform`` is the declaration (an explicit ``integer``
    still refuses).
    """
    if "declared_transform" in mapping:
        raw = mapping.get("declared_transform")
    else:
        raw = mapping.get("transform")
    return str(raw or "").strip().lower()


def _refuse_cdc_key_transforms(
    mappings: list[dict[str, Any]],
    source_keys: list[str],
    target_keys: list[str],
) -> None:
    """Refuse key rules that delete identities cannot currently follow."""
    from services.mapping_constraints import is_intentional_omit

    source_names = {str(key).strip().lower() for key in source_keys}
    target_names = {str(key).strip().lower() for key in target_keys}
    if len(target_names) != len(target_keys):
        raise CdcKeyTransformUnsupported(
            "CDC primary-key parts must map to distinct destination columns. "
            "Correct the mapping before running CDC."
        )
    target_sources: dict[str, set[str]] = {}
    for mapping in mappings:
        if is_intentional_omit(mapping):
            continue
        source = str(mapping.get("source") or "").strip().lower()
        target = str(mapping.get("target") or mapping.get("source") or "").strip().lower()
        if target in target_names:
            target_sources.setdefault(target, set()).add(source)
    if any(len(sources) > 1 for sources in target_sources.values()):
        raise CdcKeyTransformUnsupported(
            "CDC primary-key target cannot map from multiple source columns. "
            "Correct the mapping before running CDC."
        )
    for mapping in mappings:
        source = str(mapping.get("source") or "").strip().lower()
        target = str(mapping.get("target") or mapping.get("source") or "").strip().lower()
        if source not in source_names and target not in target_names:
            continue
        if source not in source_names and is_intentional_omit(mapping):
            continue
        if source_names and target in target_names and source not in source_names:
            raise CdcKeyTransformUnsupported(
                f"CDC primary-key target {target!r} cannot also map from "
                f"non-key source {source!r}. Correct the mapping before running CDC."
            )
        if is_intentional_omit(mapping):
            raise CdcKeyTransformUnsupported(
                f"CDC primary-key mapping for {source!r} cannot be omitted. "
                "The run was refused before applying this batch."
            )
        if mapping.get("code_crosswalk") is not None:
            raise CdcKeyTransformUnsupported(
                f"CDC primary-key code crosswalk on {source!r} cannot be safely "
                "applied to delete identities. Use an untransformed key; "
                "the run was refused before applying this batch."
            )
        transform = _configured_key_transform(mapping)
        if transform not in _CDC_IDENTITY_KEY_TRANSFORMS:
            raise CdcKeyTransformUnsupported(
                f"CDC primary-key transform {transform!r} on {source!r} cannot "
                "be safely applied to delete identities. Use an untransformed key; "
                "the run was refused before applying this batch."
            )


def cdc_key_transform_refusal(
    mappings: list[dict[str, Any]] | None,
    source_keys: list[str],
) -> str:
    """The CDC key-transform refusal for these rows, or ``""``.

    The same function the run asks, so a schedule save (R8) refuses a
    configured value-changing key transform and allows a key whose stored
    transform is none. An inferred cast is not a configured transform.
    """
    keys = [str(key).strip() for key in source_keys if str(key).strip()]
    if not keys:
        return ""
    rows = [dict(m) for m in (mappings or []) if isinstance(m, dict)]
    from services.primary_key import mapped_catalog_upsert_key

    _sources, targets = mapped_catalog_upsert_key(keys, rows)
    if not targets:
        targets = list(keys)
    try:
        _refuse_cdc_key_transforms(rows, keys, list(targets))
    except CdcKeyTransformUnsupported as exc:
        return str(exc)
    return ""


def _apply_cdc_deletes(
    dest_type: str,
    dest_cfg: dict[str, Any],
    dest_table: str,
    change: ChangeBatch,
    pk_target_cols: list[str],
) -> int:
    """LSN-guarded deletes; a failure names the keys this batch already applied (CLM-2)."""
    from services.cdc_destination_support import (
        cdc_deletes_supported,
        unsupported_cdc_deletes_message,
    )
    from services.data_errors import (
        CdcBatchPartiallyApplied,
        CdcDeletesUnsupported,
        key_list_text,
    )

    applied = sorted(
        "|".join(k) for k in _applied_change_keys(
            ChangeBatch(inserts=change.inserts, updates=change.updates), pk_target_cols
        )
    )
    if not cdc_deletes_supported(dest_type):
        raise CdcDeletesUnsupported(
            unsupported_cdc_deletes_message(dest_type, dest_table),
            details={"applied_keys": applied[:50], "applied_key_count": len(applied)},
        )
    try:
        return delete_by_primary_keys(
            db_type=dest_type,
            cfg=dest_cfg,
            table_name=dest_table,
            primary_key_column=pk_target_cols,
            keys=change.deletes,
            schema=dest_cfg.get("schema"),
            incoming_lsn=extract_cdc_lsn(change.resume_token),
            lsn_column=DF_LSN_COL,
        )
    except Exception as exc:
        if not applied:
            raise
        raise CdcBatchPartiallyApplied(
            f"CDC couldn't apply {len(change.deletes)} source delete(s) to {dest_table}: "
            f"{exc}. This change batch had already written key(s) {key_list_text(applied)}; "
            "those rows are on the destination at their new values, and the deleted "
            "rows are still there. The stream position did not move, so the next run "
            "replays this batch. Fix the cause, then run again.",
            details={
                "applied_keys": applied[:50],
                "applied_key_count": len(applied),
                "pending_delete_keys": [str(k) for k in change.deletes[:50]],
                "pending_delete_count": len(change.deletes),
            },
        ) from exc


def _apply_change_batch(
    dest_type: str,
    destination: Any,
    dest_cfg: dict[str, Any],
    dest_table: str,
    change: ChangeBatch,
    mappings: list[dict[str, Any]],
    column_types: dict[str, str],
    headers: list[str],
    pk_target_col: str | list[str],
    chunk_idx: int,
    total_chunks: int,
    *,
    backfill_new_fields: bool = False,
    job_id: str = "",
    census_acc: Any | None = None,
    delivery_guarantee: str = "at_least_once",
    delivery_pinned: bool = False,
    cursor_key: str = "",
    stream_name: str = "",
    writer_fence: int = 0,
    mappings_inherited: bool = False,
    pk_source_cols: list[str] | None = None,
    align_lock: dict[str, Any] | None = None,
    allow_equal_lsn: bool = False,
    source_schema_catalog: dict[str, Any] | None = None,
) -> tuple[int, str, dict[str, Any], int]:
    """Apply a single ChangeBatch to the destination. Returns rows_written, checksum, summary, deleted_count."""
    from services.cdc_exactly_once import (
        DELIVERY_SEMANTICS_ALO,
        REASON_NO_LSN,
        delivery_for_batch,
        normalize_delivery_guarantee,
    )
    from services.cdc_snapshot_window import _pk_columns

    if not mappings_inherited:
        _refuse_cdc_key_transforms(
            mappings, list(pk_source_cols or []),
            _pk_columns(pk_target_col) if pk_target_col else [],
        )
    clean_inserts, rej_inserts = _split_unparsed_sql_redo(change.inserts)
    clean_updates, rej_updates = _split_unparsed_sql_redo(change.updates)
    rejected_details = [
        dict(d)
        for d in (getattr(change, "rejected", None) or [])
        if isinstance(d, dict)
    ] + rej_inserts + rej_updates
    if rej_inserts or rej_updates or rejected_details:
        change = ChangeBatch(
            inserts=clean_inserts,
            updates=clean_updates,
            deletes=list(change.deletes or []),
            unchanged=change.unchanged,
            resume_token=change.resume_token,
            table=change.table,
            ack_barrier=change.ack_barrier,
            rejected=rejected_details,
            lookup_columns=change.lookup_columns,
            unkeyed_deletes=list(change.unkeyed_deletes or []),
            truncated=bool(getattr(change, "truncated", False)),
        )
    inherit_note = ""
    if mappings_inherited:
        mappings, headers, pk_target_col, inherit_note = _align_inherited_batch(
            mappings,
            headers,
            change,
            pk_target_col,
            list(pk_source_cols or []),
            align_lock,
        )
        column_types = dict(column_types or {})
        for name in headers:
            column_types.setdefault(name, "string")
        _refuse_cdc_key_transforms(
            mappings, list(pk_source_cols or []),
            _pk_columns(pk_target_col) if pk_target_col else [],
        )

    # C2: deletes with no key are recorded (DLQ + audit) before anything moves;
    # a failed record raises, so the position never passes them. A delete whose
    # key is NULL joins them (callers that count deletes park it first).
    from services.cdc_unkeyed_delete import (
        park_null_key_deletes,
        park_unkeyed_deletes,
        stamp_parked,
    )

    delete_key_cols = list(pk_source_cols or [])
    if not delete_key_cols and pk_target_col:
        delete_key_cols = _pk_columns(pk_target_col)
    park_null_key_deletes(
        change, delete_key_cols, table=str(stream_name or change.table or "")
    )

    parked_evidence = park_unkeyed_deletes(
        change.unkeyed_deletes,
        job_id=job_id,
        pipeline_key=cursor_key,
        dest_table=str(dest_table or ""),
        connector=str(dest_type or ""),
    )

    truncated_rows = _apply_source_truncate(dest_type, dest_cfg, dest_table, change)
    effective_delivery = delivery_for_batch(
        delivery_guarantee,
        change.resume_token,
        pinned=delivery_pinned,
    )
    eos_downgraded = (
        normalize_delivery_guarantee(delivery_guarantee) == "exactly_once"
        and effective_delivery != "exactly_once"
    )
    if effective_delivery == "exactly_once":
        from connectors.cdc_eos_sql import apply_change_batch_exactly_once

        rows, checksum, dest_summary, deleted = apply_change_batch_exactly_once(
            dest_type=dest_type,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            change=change,
            mappings=mappings,
            column_types=column_types,
            headers=headers,
            pk_target_cols=_pk_columns(pk_target_col) if pk_target_col else [],
            cursor_key=cursor_key,
            stream_name=stream_name,
            writer_fence=writer_fence,
            source_schema_catalog=source_schema_catalog,
        )
        if dest_summary is None:
            dest_summary = {}
        # The exactly-once branch used to return before the stash below, so
        # Gate-8 refused every SQL Server change-tracking run as "no
        # reconcile_sample" although the destination equalled the source (D173).
        _stash_reconcile_evidence(dest_summary, change, pk_target_col or "")
        _stamp_truncate(dest_summary, change, truncated_rows)
        return rows, checksum, stamp_parked(_note_inherited_map(
            _stamp_unparsed_sql_redo_summary(dest_summary, rejected_details),
            inherit_note,
        ), parked_evidence), deleted + truncated_rows

    # Normalize once so every writer and the delete path see a real column list.
    # A comma-joined string here used to survive into conflict_columns, where
    # every writer then filtered it out as "column not in target".
    pk_target_cols = _pk_columns(pk_target_col) if pk_target_col else []
    headers, mappings, column_types = _stamp_cdc_lsn(
        change, headers, mappings, column_types
    )
    source_headers, target_cols = _source_headers(headers, mappings)
    rows_written = 0
    rows_skipped = 0
    deleted = 0
    last_checksum = ""
    dest_summary: dict[str, Any] = {}
    census_payload: dict[str, Any] | None = None
    if pk_target_cols:
        from services.row_conservation import census_change_batch, observe_change_batch

        if census_acc is not None:
            if truncated_rows:
                census_acc.add_source_truncate(truncated_rows)
            observe_change_batch(
                census_acc,
                inserts=change.inserts,
                updates=change.updates,
                deletes=change.deletes,
                key_columns=pk_target_cols,
                db_type=dest_type,
                cfg=dest_cfg,
                schema=str(dest_cfg.get("schema") or ""),
                table_name=dest_table,
                mappings=mappings,
            )
            census = census_acc.to_census()
        else:
            census = census_change_batch(
                inserts=change.inserts,
                updates=change.updates,
                deletes=change.deletes,
                key_columns=pk_target_cols,
                db_type=dest_type,
                cfg=dest_cfg,
                schema=str(dest_cfg.get("schema") or ""),
                table_name=dest_table,
                mappings=mappings,
            )
        if census is not None and truncated_rows and census_acc is None:
            import dataclasses

            census = dataclasses.replace(census, tombstones=census.tombstones + truncated_rows)
        if census is not None:
            census_payload = census.to_dict()

    # CDC asks for upsert, but without a destination primary key most writers
    # degrade to plain inserts. Replaying such a batch after an ambiguous
    # failure would duplicate change events, so classify before retrying.
    cdc_replay_safety = classify_replay_safety(
        dest_type=dest_type,
        write_mode="upsert",
        conflict_columns=pk_target_cols or None,
        job_id=job_id,
        has_primary_key=bool(pk_target_cols),
    )

    if change.inserts:
        data_rows = _records_to_matrix(change.inserts, headers)
        write_op = lambda: _write_batch(
            dest_type,
            destination,
            dest_cfg,
            dest_table,
            source_headers,
            data_rows,
            mappings,
            column_types,
            create_table=True,
            on_checkpoint=None,
            chunk_idx=chunk_idx,
            total_chunks=total_chunks,
            rows_so_far=0,
            write_mode="upsert",
            conflict_columns=pk_target_cols or None,
            backfill_new_fields=backfill_new_fields,
            job_id=job_id,
            sync_mode="cdc",
            allow_equal_lsn=allow_equal_lsn,
            source_schema_catalog=source_schema_catalog,
        )
        rows, last_checksum, dest_summary = with_retry(
            write_op,
            budget=RetryBudget(max_attempts=3, base_delay_seconds=0.5, max_delay_seconds=5.0),
            replay_safety=cdc_replay_safety,
        )
        rows_written += rows
        rows_skipped += int(dest_summary.get("rows_skipped") or 0)

    if change.updates:
        data_rows = _records_to_matrix(change.updates, headers)
        write_op = lambda: _write_batch(
            dest_type,
            destination,
            dest_cfg,
            dest_table,
            source_headers,
            data_rows,
            mappings,
            column_types,
            create_table=True,
            on_checkpoint=None,
            chunk_idx=chunk_idx,
            total_chunks=total_chunks,
            rows_so_far=0,
            write_mode="upsert",
            conflict_columns=pk_target_cols or None,
            backfill_new_fields=backfill_new_fields,
            job_id=job_id,
            sync_mode="cdc",
            allow_equal_lsn=allow_equal_lsn,
            source_schema_catalog=source_schema_catalog,
        )
        rows, last_checksum, dest_summary = with_retry(
            write_op,
            budget=RetryBudget(max_attempts=3, base_delay_seconds=0.5, max_delay_seconds=5.0),
            replay_safety=cdc_replay_safety,
        )
        rows_written += rows
        rows_skipped += int(dest_summary.get("rows_skipped") or 0)

    if change.deletes:
        if not pk_target_cols:
            raise ValueError("CDC deletes require a primary key on the destination")
        deleted = _apply_cdc_deletes(dest_type, dest_cfg, dest_table, change, pk_target_cols)

    # Stash a bounded source sample so Gate-8 reconciliation can compare the
    # rows we just wrote against a read-back of the destination.
    if dest_summary is None:
        dest_summary = {}
    _stash_reconcile_evidence(dest_summary, change, pk_target_col or "")
    if pk_target_cols:
        # Gate-8 addresses rows by the whole key the writer upserted on; without
        # it the ladder and value proof fell back to ``id`` and a held-out
        # (eu, 3) also hid the valid (us, 3) from the proof.
        dest_summary.setdefault("primary_key_columns", list(pk_target_cols))
        dest_summary.setdefault("conflict_columns", list(pk_target_cols))
    if census_acc is not None and census_payload and pk_target_cols:
        census_payload = _census_without_rejected_keys(
            census_acc,
            dest_summary,
            key_cols=pk_target_cols,
            dest_type=dest_type,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            change=change,
        ) or census_payload
    if census_payload:
        from services.row_conservation import CENSUS_KEY

        dest_summary[CENSUS_KEY] = census_payload
    dest_summary = _note_inherited_map(
        _stamp_unparsed_sql_redo_summary(dest_summary, rejected_details),
        inherit_note,
    )

    if eos_downgraded and isinstance(dest_summary, dict):
        # The contract said cdc_position, but this batch has no captured
        # LSN/GTID/SCN/resume token. Stay at-least-once. Do not invent one.
        dest_summary["cdc_delivery"] = "at-least-once"
        dest_summary["exactly_once_active"] = False
        dest_summary["exactly_once_downgrade"] = REASON_NO_LSN
        dest_summary["delivery_semantics"] = DELIVERY_SEMANTICS_ALO
    dest_summary["rows_skipped"] = rows_skipped
    _stamp_truncate(dest_summary, change, truncated_rows)
    return rows_written, last_checksum, stamp_parked(dest_summary, parked_evidence), deleted + truncated_rows


def _stamp_cdc_poll(
    *,
    job_id: str = "",
    stream: str = "",
    workspace_id: str = "",
    schedule_id: str = "",
    **kwargs: Any,
) -> None:
    from services.ops_metrics import record_cdc_poll

    record_cdc_poll(
        job_id=str(job_id or ""),
        stream=str(stream or ""),
        workspace_id=str(workspace_id or ""),
        schedule_id=str(schedule_id or ""),
        **kwargs,
    )


def schedule_id_of_endpoints(*endpoints: Any) -> str:
    """The schedule a run belongs to, from its endpoints' ``extra`` (or ``""``)."""
    for endpoint in endpoints:
        extra = getattr(endpoint, "extra", None)
        sid = str((extra or {}).get("schedule_id") or "").strip() if isinstance(extra, dict) else ""
        if sid:
            return sid
    return ""


def cdc_source_type(source: Any) -> str:
    """CDC source kind — the catalog format, so sqlserver/oracle are not
    collapsed to generic_sql by driver resolution."""
    src_driver = resolve_driver_type(getattr(source, "format", "") or "")
    src_format = (
        (getattr(source, "format", "") or src_driver or "")
        .strip()
        .lower()
        .replace("-", "_")
    )
    if src_format in {"mssql", "sql_server"}:
        src_format = "sqlserver"
    src_type = src_format if src_format in {
        "mongodb",
        "mysql",
        "postgresql",
        "postgres",
        "sqlserver",
        "oracle",
    } else src_driver
    return "postgresql" if src_type == "postgres" else src_type


def _single_stream_cursor_key(
    *,
    src_type: str,
    src_cfg: dict[str, Any],
    table_name: str,
    dest_type: str,
    dest_cfg: dict[str, Any],
    dest_table: str,
    stream_name: str,
) -> str:
    return build_cursor_key(
        source_type=src_type,
        source_database=src_cfg.get("database", ""),
        source_object=table_name,
        dest_type=dest_type,
        dest_database=dest_cfg.get("database", ""),
        dest_object=dest_table,
        stream_name=stream_name or "stream",
    )


def cdc_route_cursor_keys(
    source: Any,
    destination: Any,
    stream_contracts: list[dict] | None,
) -> list[dict[str, Any]]:
    """Every cursor key a CDC run of this route can have opened capture under.

    Owner of route → slot identity for anything that must *find* the capture
    later (schedule delete releasing a PostgreSQL slot, QA S14). It derives the
    keys exactly as the run paths do, so release never depends on the last
    job document carrying ``cursor_key`` — a failed last attempt does not.

    Multi-table routes return the shared-reader key *and* each per-table key:
    the shared reader falls back to N sequential readers, each with its own
    slot. Each entry is ``{"cursor_key", "tables"}`` (tables = the slot's
    table scope, a string or list, as the reader names it).
    """
    import copy

    selected = resolve_selected_sync_contracts(stream_contracts)
    dest_type = resolve_driver_type(getattr(destination, "format", "") or "")
    src_cfg = resolve_connector_config(source)
    dest_cfg = resolve_connector_config(destination)
    out: list[dict[str, Any]] = []

    def _single(src: Any, dst: Any, contract: Any) -> None:
        table_name = getattr(src, "table", None) or getattr(src, "collection", None) or ""
        out.append({
            "cursor_key": _single_stream_cursor_key(
                src_type=cdc_source_type(src),
                src_cfg=src_cfg,
                table_name=table_name,
                dest_type=dest_type,
                dest_cfg=dest_cfg,
                dest_table=resolve_dest_table(dest_type, dst, table_name),
                stream_name=(contract.name if contract else "") or "stream",
            ),
            "tables": table_name,
        })

    if len(selected) <= 1:
        _single(source, destination, selected[0] if selected else None)
        return out
    from services.cdc_multi_table import shared_route_cursor_key

    tables = [(c.name or "").strip() for c in selected if (c.name or "").strip()]
    out.append({
        "cursor_key": shared_route_cursor_key(
            engine=resolve_driver_type(getattr(source, "format", "") or ""),
            database=str(src_cfg.get("database") or ""),
            tables=tables,
            dest_type=dest_type,
            dest_database=str(dest_cfg.get("database") or ""),
        ),
        "tables": tables,
    })
    for contract in selected:
        name = (contract.name or "").strip()
        if not name:
            continue
        src = copy.copy(source)
        dst = copy.copy(destination)
        if getattr(src, "format", "") == "mongodb" or getattr(source, "collection", None):
            src.collection = name
        else:
            src.table = name
        if getattr(destination, "table", None) is not None or getattr(destination, "collection", None) is not None:
            if getattr(dst, "format", "") == "mongodb" or getattr(destination, "collection", None):
                dst.collection = name
            else:
                dst.table = name
        _single(src, dst, contract)
    return out


def run_cdc_database_transfer(
    source: Any,
    destination: Any,
    mappings: list[dict],
    schema: dict[str, str],
    on_checkpoint: Any | None = None,
    *,
    sync_mode: str = "cdc",
    stream_contracts: list[dict] | None = None,
    job_id: str = "",
    checkpoint: Any | None = None,
    checkpoint_service: Any | None = None,
    backfill_new_fields: bool = False,
    validation_mode: str = "strict",
    limit: int = 0,
    delivery_guarantee: str = "at_least_once",
    delivery_pinned: bool = False,
    workspace_id: str = "",
    schedule_id: str = "",
) -> tuple[int, list[str], dict[str, Any], list[str]]:
    """Run a CDC transfer from a database source to a database destination.

    When multiple stream contracts are selected, each stream runs with its own
    cursor key and destination object; job summary includes ``streams[]`` health.
    """
    # A schedule run carries its schedule on the endpoints (build_schedule_request):
    # every CDC poll names its pipeline, so freshness can link and judge it (D411).
    schedule_id = schedule_id or schedule_id_of_endpoints(source, destination)
    selected = resolve_selected_sync_contracts(stream_contracts)
    if len(selected) > 1:
        return _run_cdc_multi_stream(
            source,
            destination,
            mappings,
            schema,
            on_checkpoint,
            sync_mode=sync_mode,
            stream_contracts=stream_contracts or [],
            selected=selected,
            job_id=job_id,
            checkpoint=checkpoint,
            checkpoint_service=checkpoint_service,
            backfill_new_fields=backfill_new_fields,
            validation_mode=validation_mode,
            limit=limit,
            delivery_guarantee=delivery_guarantee,
            delivery_pinned=delivery_pinned,
            workspace_id=workspace_id,
            schedule_id=schedule_id,
        )
    return _run_cdc_single_stream(
        source,
        destination,
        mappings,
        schema,
        on_checkpoint,
        sync_mode=sync_mode,
        stream_contracts=stream_contracts,
        job_id=job_id,
        checkpoint=checkpoint,
        checkpoint_service=checkpoint_service,
        backfill_new_fields=backfill_new_fields,
        validation_mode=validation_mode,
        limit=limit,
        delivery_guarantee=delivery_guarantee,
        delivery_pinned=delivery_pinned,
        workspace_id=workspace_id,
        schedule_id=schedule_id,
    )


def _judge_cdc_tables(
    source: Any, destination: Any, mappings: list[dict], stream_contracts: list[dict], selected: list[Any]
) -> dict[str, dict[str, Any]]:
    """Each table's coverage verdict, with the map it applies (its own, else its columns)."""
    from .source_column_coverage import judge_tables_before_any_write

    def _own(name: str) -> list[dict] | None:
        for c in stream_contracts or []:
            maps = c.get("mappings") if isinstance(c, dict) and c.get("name") == name else None
            if isinstance(maps, list) and maps:
                return maps
        return None

    names = [(c.name or "").strip() or "stream" for c in selected]
    return judge_tables_before_any_write(
        source=source, destination=destination, streams=[(n, _own(n)) for n in names],
        request_mappings=mappings,
        original=(
            getattr(source, "table", None), getattr(source, "collection", None),
            getattr(destination, "table", None), getattr(destination, "collection", None),
        ),
    )


def _with_table_records(judged: dict[str, dict[str, Any]], result: tuple) -> tuple:
    """Each table's health entry carries its coverage record (Trust Report / job_trust)."""
    for entry in (result[2] or {}).get("streams") or []:
        if isinstance(entry, dict) and str(entry.get("name") or "") in judged:
            entry.setdefault("schema_propagation", judged[str(entry["name"])]["record"])
    return result


def _run_cdc_multi_stream(
    source: Any,
    destination: Any,
    mappings: list[dict],
    schema: dict[str, str],
    on_checkpoint: Any | None,
    *,
    sync_mode: str,
    stream_contracts: list[dict],
    selected: list[Any],
    job_id: str,
    checkpoint: Any | None,
    checkpoint_service: Any | None,
    backfill_new_fields: bool,
    validation_mode: str,
    limit: int,
    delivery_guarantee: str = "at_least_once",
    delivery_pinned: bool = False,
    workspace_id: str = "",
    schedule_id: str = "",
) -> tuple[int, list[str], dict[str, Any], list[str]]:
    """Run CDC for each selected stream.

    Prefer Debezium-class shared log reader (one PG slot / one MySQL server_id)
    when all streams share a postgresql or mysql source. Fall back to sequential
    N independent readers otherwise.

    Exactly-once on a wired SQL dest uses the shared log reader *and* one
    dest transaction for the demuxed barrier (N tables + one LSN). Unwired
    dests stay sequential and fail-closed at apply.
    """
    from .stream_dest_procedure import (
        CdcDestinationSessionError,
        refuse_cdc_destination_row_apply,
    )

    # Before either reader. A CALL must not fall through to sequential upsert.
    refuse_cdc_destination_row_apply(destination, sync_mode, stream_contracts)
    # Each table is judged with the map it applies before the first reader opens.
    judged = _judge_cdc_tables(source, destination, mappings, stream_contracts, selected)
    from services.cdc_exactly_once import EOS_TXN_WIRED_DESTS, normalize_delivery_guarantee
    from services.cdc_multi_table import can_share_log_reader

    src_fmt = str(getattr(source, "format", "") or "").lower()
    dest_fmt = str(getattr(destination, "format", "") or "").lower().replace("-", "_")
    eos = normalize_delivery_guarantee(delivery_guarantee) == "exactly_once"
    dest_wired = dest_fmt in EOS_TXN_WIRED_DESTS
    if (not eos or dest_wired) and can_share_log_reader(src_fmt, len(selected)):
        shared_progress: dict[str, Any] = {}
        try:
            return _with_table_records(judged, _run_cdc_shared_multi_table(
                source,
                destination,
                mappings,
                schema,
                on_checkpoint,
                sync_mode=sync_mode,
                stream_contracts=stream_contracts,
                selected=selected,
                job_id=job_id,
                checkpoint=checkpoint,
                checkpoint_service=checkpoint_service,
                backfill_new_fields=backfill_new_fields,
                validation_mode=validation_mode,
                limit=limit,
                delivery_guarantee=delivery_guarantee,
                delivery_pinned=delivery_pinned,
                workspace_id=workspace_id,
                progress=shared_progress,
            ))
        except Exception as exc:
            from services.cdc_lease import CdcLeaseConflict
            from services.error_handling import TransferCancelled

            from .cdc_added_columns import CdcAddedColumnRefused
            from services.cdc_exactly_once import CdcSnapshotBookmarkOrderAmbiguous

            # A refused added column (D344) is the answer, not a reader fault:
            # the sequential fallback would read the same held changes.
            if isinstance(
                exc,
                (
                    CdcLeaseConflict, CdcDestinationSessionError, TransferCancelled,
                    CdcAddedColumnRefused, CdcKeyTransformUnsupported,
                    CdcSnapshotBookmarkOrderAmbiguous,
                    OracleLogMinerResumeTokenInvalid,
                ),
            ):
                raise
            if not _shared_reader_left_no_trace(shared_progress):
                raise
            emit_event(
                logger, "cdc.reader.fallback", outcome="retrying", error=exc,
                job_id=job_id or None, workspace_id=workspace_id or None,
                source_type=src_fmt or None, destination_type=dest_fmt or None,
                table_count=len(selected),
                reason_code="shared_reader_failed_before_write",
            )

    return _with_table_records(judged, _run_cdc_multi_stream_sequential(
        source,
        destination,
        mappings,
        schema,
        on_checkpoint,
        sync_mode=sync_mode,
        stream_contracts=stream_contracts,
        selected=selected,
        job_id=job_id,
        checkpoint=checkpoint,
        checkpoint_service=checkpoint_service,
        backfill_new_fields=backfill_new_fields,
        validation_mode=validation_mode,
        limit=limit,
        delivery_guarantee=delivery_guarantee,
        delivery_pinned=delivery_pinned,
        workspace_id=workspace_id,
        schedule_id=schedule_id,
    ))


def _shared_reader_left_no_trace(progress: dict[str, Any]) -> bool:
    """True only for a fresh, checked shared route with no applied progress."""
    if not progress.get("fallback_checkpoint_checked") or progress.get("resume_at_entry"):
        return False
    if progress.get("watermark_at_entry") is not None:
        return False
    if progress.get("destination_owned_checkpoint"):
        return False
    if any(int(v or 0) for v in (progress.get("counts") or {}).values()):
        return False
    if "cursor_key" not in progress:
        return False
    try:
        return get_watermark(progress["cursor_key"]) == progress.get("watermark_at_entry")
    except Exception as exc:
        logger.debug("shared watermark re-read failed: %s", type(exc).__name__)
        return False


def _run_cdc_shared_multi_table(
    source: Any,
    destination: Any,
    mappings: list[dict],
    schema: dict[str, str],
    on_checkpoint: Any | None,
    *,
    sync_mode: str,
    stream_contracts: list[dict],
    selected: list[Any],
    job_id: str,
    checkpoint: Any | None,
    checkpoint_service: Any | None,
    backfill_new_fields: bool,
    validation_mode: str,
    limit: int,
    delivery_guarantee: str = "at_least_once",
    delivery_pinned: bool = False,
    workspace_id: str = "",
    progress: dict[str, Any] | None = None,
) -> tuple[int, list[str], dict[str, Any], list[str]]:
    """One log consumer for N tables (Debezium-class); demux apply per stream.

    ``progress`` (optional) is filled with the shared cursor key, its watermark
    at entry and the live applied counts, so a caller can tell whether a failed
    run left a trace before retrying the work elsewhere.

    Default semantics are **at-least-once upsert**. Opt-in exactly-once buffers
    demuxed table batches until ``ack_barrier``, then applies them in one dest
    transaction and acks the source LSN once.
    """
    from .stream_dest_procedure import (
        cdc_destination_hooks,
        refuse_cdc_destination_row_apply,
    )

    refuse_cdc_destination_row_apply(destination, sync_mode, stream_contracts)
    from services.cdc_multi_table import (
        shared_route_cursor_key,
        should_ack_shared_batch,
    )
    from services.cdc_resume_tokens import (
        is_durable_log_resume_token,
        is_side_channel_resume_token,
    )
    from services.cdc_snapshot_mode import snapshot_dump_open

    from services.cdc_exactly_once import (
        PROTOCOL,
        apply_require_exactly_once,
        dest_require_exactly_once,
        normalize_delivery_guarantee,
    )

    src_type = resolve_driver_type(getattr(source, "format", "") or "")
    dest_type = resolve_driver_type(getattr(destination, "format", "") or "")
    src_cfg = resolve_connector_config(source)
    dest_cfg = resolve_connector_config(destination)
    _refuse_cdc_without_deletes(dest_type, destination, dest_cfg, "")
    delivery_guarantee = apply_require_exactly_once(
        delivery_guarantee,
        required=dest_require_exactly_once(destination, dest_cfg),
        pinned=delivery_pinned,
    )
    eos_active = normalize_delivery_guarantee(delivery_guarantee) == "exactly_once"

    tables = [(c.name or "").strip() for c in selected if (c.name or "").strip()]
    if len(tables) < 2:
        raise RuntimeError("shared multi-table CDC requires ≥2 tables")

    from services.cdc_identity import require_cdc_primary_key

    def _cdc_pk_str(raw: Any, table: str) -> str:
        resolved = require_cdc_primary_key(raw, table=table)
        return ",".join(resolved) if isinstance(resolved, list) else resolved

    primary_keys = {
        (c.name or "").strip(): _cdc_pk_str(c.primary_key, (c.name or "").strip())
        for c in selected
        if (c.name or "").strip()
    }
    _gate_cdc_sink(
        dest_type=dest_type,
        dest_cfg=dest_cfg,
        has_primary_key=all(bool(pk) for pk in primary_keys.values()),
    )
    stream_cfg: dict[str, dict[str, Any]] = {}
    for contract in selected:
        name = (contract.name or "").strip()
        if not name:
            continue
        from services.multi_stream_plan import selected_stream_contract

        # The selected contract only: the one the approval bound (security B1).
        raw = selected_stream_contract(stream_contracts, name)
        stream_maps = raw.get("mappings")
        declared = isinstance(stream_maps, list) and bool(stream_maps)
        use_maps = stream_maps if declared else mappings
        # G11: this stream's targets against its own destination object.
        from services.target_name_legacy import prepare_stream_targets

        use_maps, stream_ack = prepare_stream_targets(
            destination, use_maps, "cdc", stream_name=name
        )
        if declared:
            from services.cdc_snapshot_window import _pk_columns
            from services.primary_key import mapped_catalog_upsert_key

            source_keys = _pk_columns(primary_keys[name])
            _mapped_sources, target_keys = mapped_catalog_upsert_key(source_keys, use_maps)
            if not target_keys:
                raise CdcKeyTransformUnsupported(
                    f"CDC primary-key columns for {name!r} must all map to destination columns."
                )
            _refuse_cdc_key_transforms(use_maps, source_keys, target_keys)
        stream_cfg[name] = {
            "legacy_field_ack": stream_ack,
            "primary_key": _cdc_pk_str(
                contract.primary_key or primary_keys.get(name), name
            ),
            "cursor_field": str(contract.cursor_field or ""),
            "mappings": use_maps,
            "mappings_inherited": not declared,
            "source_schema_catalog": _cdc_source_schema_catalog(
                src_type,
                src_cfg,
                name,
                [str(m.get("source") or "") for m in use_maps if m.get("source")],
                dict(schema or {}),
            ),
            "cursor_key": build_cursor_key(
                source_type=src_type,
                source_database=str(src_cfg.get("database") or ""),
                source_object=name,
                dest_type=dest_type,
                dest_database=str(dest_cfg.get("database") or ""),
                dest_object=name,
                stream_name=name,
            ),
        }

    # D344 — each table's column set when the shared capture opened. A row
    # image carrying another column is propagated or refused before it is
    # applied. A table whose catalog cannot be read keeps the old behaviour
    # rather than refuse its own columns.
    from services.reflection_cache import invalidate_named_tables

    from .adapters_introspect import _introspect_table_schema_rich

    def _shared_source_types(table: str) -> dict[str, str]:
        invalidate_named_tables(table)
        live, _nulls, _keys = _introspect_table_schema_rich(src_type, src_cfg, table, [])
        return dict(live or {})

    for name, cfg_s in stream_cfg.items():
        try:
            live_cols = list(_shared_source_types(name))
        except Exception as exc:  # noqa: BLE001 - see above
            logger.warning("CDC start columns unreadable for %s: %s", name, exc)
            live_cols = []
        cfg_s["started_columns"] = (
            [*live_cols, *(str(m.get("source") or "") for m in cfg_s["mappings"] or [])]
            if live_cols
            else None
        )

    shared_key = shared_route_cursor_key(
        engine=src_type,
        database=str(src_cfg.get("database") or ""),
        tables=tables,
        dest_type=dest_type,
        dest_database=str(dest_cfg.get("database") or ""),
    )
    shared_wm = get_watermark(shared_key)
    if progress is not None:
        progress.update(cursor_key=shared_key, watermark_at_entry=shared_wm)
    if eos_active:
        from connectors.cdc_eos_sql import open_eos_session

        opened = open_eos_session(
            dest_type=dest_type,
            dest_cfg=dest_cfg,
            stream_key=shared_key,
            incoming_fence=0,
            job_resume=shared_wm,
        )
        shared_wm = opened.resume
        from services.cdc_exactly_once import persist_dest_keyset_on_signal

        persist_dest_keyset_on_signal(opened.resume)

    # One route cursor. The shared store wins. An empty store may resume
    # from the job checkpoint when that record is the shared log position.
    # A token that names one table is that table's keyset, not this route.
    shared_wm = resume_watermark(shared_wm, checkpoint, shared=True)
    if progress is not None:
        progress.update(
            fallback_checkpoint_checked=True,
            resume_at_entry=shared_wm,
            destination_owned_checkpoint=eos_active,
        )

    cdc: Any
    ddl_log: list[str] = [
        f"CDC(shared_reader) {src_type} tables={tables} → {dest_type} "
        + (
            f"(one slot/server_id; exactly_once dest-owned bundle {PROTOCOL})"
            if eos_active
            else "(one slot/server_id; at-least-once upsert)"
        )
    ]
    if eos_active:
        ddl_log.append(
            f"CDC EOS Open fence={opened.fence_epoch} dest_lsn={opened.dest_lsn} "
            f"raised={opened.fence_raised}"
        )
    if src_type in {"postgresql", "postgres"}:
        from services.dialect_profiles import default_schema_for

        cdc = PostgreSqlChangeStreamCdc(
            {**src_cfg, "job_id": job_id},
            table=tables,
            primary_key=primary_keys[tables[0]],
            primary_keys=primary_keys,
            cursor_key=shared_key,
            schema=src_cfg.get("schema") or default_schema_for("postgresql") or "public",
            columns=list(schema.keys()) or None,
            resume_token=shared_wm,
            batch_size=CHUNK_SIZE,
        )
        if not cdc.is_available():
            raise _refuse_log_capture(cdc, "postgresql")
    elif src_type == "mysql":
        cdc = MySqlChangeStreamCdc(
            {**src_cfg, "job_id": job_id},
            table=tables,
            primary_key=primary_keys[tables[0]],
            primary_keys=primary_keys,
            columns=list(schema.keys()) or None,
            resume_token=shared_wm,
            batch_size=CHUNK_SIZE,
            cursor_key=shared_key,
        )
        if not cdc.is_available():
            raise _refuse_log_capture(cdc, "mysql")
    elif src_type in {"sqlserver", "mssql"}:
        from services.dialect_profiles import default_schema_for

        cdc = SqlServerNativeCdc(
            {**src_cfg, "job_id": job_id},
            table=tables,
            primary_key=primary_keys[tables[0]],
            primary_keys=primary_keys,
            schema=str(src_cfg.get("schema") or default_schema_for("sqlserver") or "dbo"),
            resume_token=shared_wm if isinstance(shared_wm, str) else (
                json.dumps(shared_wm) if shared_wm else None
            ),
            batch_size=CHUNK_SIZE,
            cursor_key=shared_key,
            row_filter=str(src_cfg.get("cdc_row_filter") or src_cfg.get("row_filter") or ""),
        )
        if not cdc.is_available():
            raise RuntimeError(
                "SQL Server shared native CDC not available "
                "(enable CDC on the database and each selected table)"
            )
    elif src_type == "oracle":
        from services.dialect_profiles import default_schema_for

        cdc = OracleLogMinerCdc(
            {**src_cfg, "job_id": job_id},
            table=tables,
            primary_key=primary_keys[tables[0]],
            primary_keys=primary_keys,
            schema=str(
                src_cfg.get("schema")
                or src_cfg.get("username")
                or default_schema_for("oracle")
                or ""
            ),
            resume_token=shared_wm if isinstance(shared_wm, str) else (
                json.dumps(shared_wm) if shared_wm else None
            ),
            batch_size=CHUNK_SIZE,
            cursor_key=shared_key,
        )
        if not cdc.is_available():
            raise RuntimeError(
                "Oracle shared LogMiner CDC not available "
                "(need LogMiner privileges + supplemental logging)"
            )
    else:
        raise RuntimeError(f"shared multi-table CDC unsupported for {src_type}")

    if eos_active:
        _seed_cdc_lease_from_dest_fence(cdc, opened.fence_epoch)

    try:
        from services.source_ha_probe import attach_source_ha

        ha = attach_source_ha(cdc, src_cfg)
        if ha is not None:
            ddl_log.append(f"source_ha role={ha.role} topology={ha.topology}")
    except Exception as exc:
        logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)
    ret = None
    try:
        from services.cdc_retention_probe import attach_cdc_retention

        ret = attach_cdc_retention(cdc, src_cfg, table=tables[0] if tables else "")
        if ret is not None:
            ddl_log.append(f"cdc_retention status={ret.status}")
    except Exception as exc:
        logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)

    snapshot_mode = resolve_snapshot_mode(
        stream_contracts,
        cfg_snapshot_mode=str(src_cfg.get("snapshot_mode") or ""),
    )
    from services.cdc_slot_resume import prepare_resume_for_missing_slot

    shared_wm, slot_note = prepare_resume_for_missing_slot(
        shared_wm, ret, cdc, mode=snapshot_mode
    )
    if slot_note:
        ddl_log.append(slot_note)
    from services.cdc_snapshot_window import _pk_columns

    snapshot_plan = resolve_cdc_snapshot_plan(
        snapshot_mode,
        watermark=shared_wm,
        retention=ret,
        dest_already_keyed=measure_dest_already_keyed(
            dest_type,
            dest_cfg,
            [
                (name, _pk_columns(cfg["primary_key"]))
                for name, cfg in stream_cfg.items()
            ],
            schema=str(dest_cfg.get("schema") or ""),
        ),
        incremental_capable=adapter_supports_incremental_interleave(cdc),
    )
    run_snapshot = bool(snapshot_plan["run_snapshot"])
    run_stream = bool(snapshot_plan["run_stream"])
    ddl_log.append(
        f"CDC snapshot_mode={snapshot_mode.value} snapshot_plan={snapshot_plan['kind']}"
        f"{' lost_window=1' if snapshot_plan.get('lost_window') else ''} shared_reader=1"
    )
    if snapshot_plan.get("kind") == KIND_INCREMENTAL:
        from services.cdc_incremental_snapshot import enqueue_gap_recovery_snapshots

        signals = enqueue_gap_recovery_snapshots(
            str(getattr(cdc, "source_key", "") or ""),
            [
                (name, cfg["primary_key"])
                for name, cfg in stream_cfg.items()
            ],
        )
        ddl_log.append(
            f"CDC incremental gap recovery signals={len(signals)} "
            f"(DDD-3 stream-wins; not blocking dump)"
        )

    total_rows = 0
    cycle_counts = {"upserts": 0, "deletes": 0, "delete_events": 0}
    from services.cdc_unkeyed_delete import ParkedDeleteTally

    parked_tally = ParkedDeleteTally()
    if progress is not None:
        progress["counts"] = cycle_counts
    stream_health: dict[str, dict[str, Any]] = {
        t: {"name": t, "status": "running", "records_processed": 0} for t in tables
    }
    chunk_idx = 0
    headers = list(schema.keys())
    last_summary: dict[str, Any] = {}
    shared_accum = CdcState(cursor_key=shared_key)  # quarantine accumulate across shared-reader batches
    original_dest_table = getattr(destination, "table", None)
    original_dest_collection = getattr(destination, "collection", None)

    def _resolve_stream(change: ChangeBatch) -> str:
        """Map a demuxed batch back to the stream that produced it.

        Raises rather than guessing. The previous ``return tables[0]`` fallback
        meant any batch whose ``table`` tag was missing or unrecognised was
        written into the *first* configured table's destination — rows silently
        landing in the wrong table, with no error and nothing quarantined.
        A shared reader that cannot attribute a batch is a bug in the reader,
        and failing the job is the only safe response.
        """
        name = (change.table or "").strip()
        if name and name in stream_cfg:
            return name
        # Case-insensitive match for MySQL/PG identifier quirks.
        lower = name.lower()
        for t in tables:
            if t.lower() == lower:
                return t
        # Bare table name against a schema-qualified config (or vice versa).
        if lower:
            bare = lower.rsplit(".", 1)[-1]
            for t in tables:
                if t.lower().rsplit(".", 1)[-1] == bare:
                    return t
        if len(tables) == 1:
            # Single-table run: attribution is unambiguous regardless of tagging.
            return tables[0]
        if change.total_changes == 0:
            # Position-only batch (phase transition / ack barrier). It carries no
            # rows, so there is nothing to attribute and nothing to mis-route.
            return tables[0]
        raise ValueError(
            f"Shared CDC reader produced a batch of {change.total_changes} change(s) "
            f"for table {name!r}, which is not one of the captured tables "
            f"{sorted(tables)}. Refusing to write it to an arbitrary destination — "
            "rows would land in the wrong table."
        )

    # Per-table cursors staged for the transaction currently being applied. One
    # source transaction is demuxed into one batch per touched table, and only
    # the last carries ``ack_barrier``. Publishing a table's cursor as soon as
    # its own batch lands would mark that table caught up to the commit while
    # sibling tables from the same transaction are still unapplied — and if the
    # run then dies, resuming those tables individually starts *after* changes
    # that never landed, so the tables diverge permanently with nothing
    # recording that anything is missing. Staging here and flushing on the
    # barrier makes the whole transaction advance together or not at all.
    pending_table_watermarks: dict[str, str] = {}
    pending_eos_bundle: list[Any] = []
    # Tables whose latest stored token is still an open dump. The streaming
    # handoff moves them to that log position. Leaving phase=snapshot would
    # make a later per-table run reopen the dump.
    open_snapshot_tables: set[str] = set()
    # Cursor this run has made durable. A phase=snapshot token is an open
    # dump (table + last primary key), not "snapshot finished".
    published_shared = shared_wm

    def _flush_table_watermarks() -> None:
        """Publish staged per-table cursors now that the transaction is fully applied."""
        if not pending_table_watermarks:
            return
        for name, token in pending_table_watermarks.items():
            set_watermark(
                stream_cfg[name]["cursor_key"],
                token,
                metadata={
                    "job_id": job_id,
                    "sync_mode": sync_mode,
                    "shared_reader": True,
                    "txn_consistent": True,
                },
            )
        pending_table_watermarks.clear()

    def _apply_tagged(change: ChangeBatch) -> bool:
        nonlocal total_rows, chunk_idx, headers, last_summary, published_shared
        stream = _resolve_stream(change)
        cfg = stream_cfg[stream]
        use_maps = cfg["mappings"]
        inherit_note = ""
        from services.cdc_snapshot_window import _pk_columns

        pk_source = _pk_columns(cfg["primary_key"])
        if cfg.get("mappings_inherited"):
            use_maps, headers, pk_joined, inherit_note = _align_inherited_batch(
                use_maps,
                headers,
                change,
                cfg["primary_key"],
                pk_source,
                cfg.setdefault("align_lock", {}),
            )
            pk_target = _pk_columns(pk_joined)
        else:
            pk_target = [map_source_to_target(c, use_maps) or c for c in pk_source]
        _refuse_cdc_key_transforms(use_maps, pk_source, pk_target)
        if cfg.get("started_columns") is not None and (change.inserts or change.updates):
            from .cdc_added_columns import propagation_note, shared_stream_mappings

            use_maps, new_here = shared_stream_mappings(
                cfg,
                change,
                use_maps,
                stream=stream,
                propagate=bool(backfill_new_fields),
                exactly_once=bool(eos_active),
                dest_db=dest_type,
                source_types=lambda _cols, _t=stream: _shared_source_types(_t),
                imaged=_change_column_names(change),
            )
            if new_here:
                ddl_log.append(propagation_note(new_here, table=stream, dest_table=stream))
        _refuse_cdc_key_transforms(use_maps, pk_source, pk_target)
        # A NULL-key delete is parked before the EOS bundle or the counters see it.
        from services.cdc_unkeyed_delete import park_null_key_deletes

        park_null_key_deletes(change, list(pk_source), table=stream)
        if original_dest_table is not None or original_dest_collection is not None:
            bind_endpoint_to_stream(
                destination,
                stream,
                table=original_dest_table,
                collection=original_dest_collection,
            )
        dest_table = resolve_dest_table(dest_type, destination)
        from services.target_name_legacy import set_run_ack

        set_run_ack(destination, cfg.get("legacy_field_ack") or [])  # this stream's only
        shared_accum.dest_before.capture(
            destination,
            table_name=str(dest_table or stream or ""),
            aliases=(stream,),
        )
        col_types = dict(schema)
        col_types.update(cfg.get("added_types") or {})
        if change.inserts or change.updates and not cfg.get("mappings_inherited"):
            sample = (change.inserts or change.updates)[0]
            headers = list(sample.keys())
        for name in headers:
            col_types.setdefault(name, "string")
        _assert_cdc_lease_before_apply(cdc)
        rows_written = 0
        deleted = 0
        dest_summary: dict[str, Any] = {}
        if eos_active:
            from services.cdc_exactly_once import EosBundleStream, batch_lsn
            from services.cdc_unkeyed_delete import park_unkeyed_deletes, stamp_parked

            # C2: the bundle never sees deletes without a key; record them first.
            parked_tally.add(stamp_parked({}, park_unkeyed_deletes(
                change.unkeyed_deletes, job_id=str(job_id or ""), pipeline_key=shared_key,
                dest_table=str(dest_table or stream), connector=str(dest_type or ""),
            )))
            if change.total_changes:
                pending_eos_bundle.append(
                    EosBundleStream(
                        dest_table=str(dest_table or stream),
                        change=change,
                        mappings=use_maps,
                        column_types=col_types,
                        pk_target_cols=pk_target,
                        stream_key=str(cfg["cursor_key"]),
                        headers=list(headers),
                        source_schema_catalog=cfg.get("source_schema_catalog"),
                    )
                )
            if should_ack_shared_batch(change):
                from connectors.cdc_eos_sql import apply_eos_bundle

                incoming = batch_lsn(change.resume_token) or ""
                if pending_eos_bundle or incoming:
                    with _cdc_span(
                        "cdc.apply_bundle",
                        job_id=str(job_id or ""),
                        dest_table=str(dest_table or ""),
                        stream=str(stream or ""),
                        chunk_idx=int(chunk_idx),
                    ):
                        bundle = apply_eos_bundle(
                            dest_type=dest_type,
                            dest_cfg=dest_cfg,
                            streams=list(pending_eos_bundle),
                            incoming_lsn=incoming,
                            bundle_key=shared_key,
                            writer_fence=int(
                                getattr(
                                    getattr(cdc, "_lease", None), "generation", 0
                                )
                                or 0
                            ),
                        )
                    pending_eos_bundle.clear()
                    rows_written = bundle.rows_written
                    deleted = bundle.deleted
                    dest_summary = bundle.to_dest_summary()
                chunk_idx += 1
        else:
            with _cdc_span(
                "cdc.apply_batch",
                job_id=str(job_id or ""),
                dest_table=str(dest_table or ""),
                stream=str(stream or ""),
                chunk_idx=int(chunk_idx),
            ):
                rows_written, _checksum, dest_summary, deleted = _apply_change_batch(
                    dest_type,
                    destination,
                    dest_cfg,
                    dest_table,
                    change,
                    use_maps,
                    col_types,
                    headers,
                    pk_target,
                    chunk_idx,
                    max(1, chunk_idx + 1),
                    backfill_new_fields=backfill_new_fields,
                    job_id=str(job_id or ""),
                    census_acc=shared_accum.acc_for(str(dest_table or stream or "")),
                    source_schema_catalog=cfg.get("source_schema_catalog"),
                )
            chunk_idx += 1
        total_rows += rows_written + deleted
        cycle_counts["upserts"] += int(rows_written or 0)
        cycle_counts["deletes"] += int(deleted or 0)
        cycle_counts["delete_events"] += len(change.deletes or [])
        parked_tally.add(dest_summary)
        stream_health[stream]["records_processed"] = (
            int(stream_health[stream].get("records_processed") or 0) + rows_written + deleted
        )
        dest_summary = _note_inherited_map(dest_summary, inherit_note)
        if cfg.get("added_maps"):
            from .cdc_added_columns import propagation_note

            _added = [str(m.get("source") or "") for m in cfg["added_maps"]]
            dest_summary = _note_inherited_map(
                dest_summary, propagation_note(_added, table=stream, dest_table=stream)
            )
            dest_summary["schema_propagation"] = {"added_columns": _added}
        _record_quarantined_key_deletes(
            shared_accum, change, list(pk_source or []), str(job_id or ""), destination
        )
        if dest_summary:
            last_summary = _merge_cdc_dest_summary(
                shared_accum,
                dest_summary,
                job_id=str(job_id or ""),
                destination=destination,
                change=change,
                key_cols=list(pk_source or []),
            )
        _refuse_cdc_advance_on_abort(dest_summary, validation_mode, int(total_rows or 0))

        skip_ack = False
        if change.resume_token is not None:
            if is_side_channel_resume_token(change.resume_token):
                skip_ack = True
            else:
                from services.cdc_resume_tokens import serialize_resume_token

                try:
                    token_s = serialize_resume_token(
                        change.resume_token, default=json_util.default
                    )
                except TypeError:
                    token_s = str(change.resume_token)
                # Stage, do not publish. Only a table that actually received a
                # batch in this transaction advances, so a table untouched by the
                # commit keeps its previous position.
                if change.total_changes:
                    pending_table_watermarks[stream] = token_s
                    if snapshot_dump_open(token_s):
                        open_snapshot_tables.add(stream)
                if should_ack_shared_batch(change) and not skip_ack:
                    # Barrier reached: the whole transaction is applied, so the
                    # per-table cursors and the shared log position may both move.
                    # A position-only barrier (heartbeat, or a commit that touched
                    # no captured table) advances the log but no table cursor.
                    # A streaming handoff closes every table still marked as an
                    # open dump. Their snapshot token is not a finished cursor.
                    if not snapshot_dump_open(token_s):
                        for name in open_snapshot_tables:
                            if name in stream_cfg:
                                pending_table_watermarks[name] = token_s
                        open_snapshot_tables.clear()
                    _flush_table_watermarks()
                    set_watermark(
                        shared_key,
                        token_s,
                        metadata={
                            "job_id": job_id,
                            "sync_mode": sync_mode,
                            "tables": tables,
                            "shared_reader": True,
                            "snapshot_dump_open": snapshot_dump_open(token_s),
                        },
                    )
                    published_shared = token_s
                    if hasattr(cdc, "ack") and (
                        is_durable_log_resume_token(change.resume_token)
                        or isinstance(change.resume_token, str)
                    ):
                        try:
                            cdc.ack(change.resume_token)
                        except Exception as ack_exc:
                            logger.warning(
                                "Shared CDC ack failed (at-least-once redelivery): %s",
                                ack_exc,
                            )
                elif (
                    snapshot_dump_open(token_s)
                    and not skip_ack
                    and not eos_active
                ):
                    # SQL Server and Oracle snapshot pages are not a log
                    # barrier. The page is still the keyset resume (table +
                    # last primary key). Store it without acking: a crash
                    # continues the dump, and the streaming handoff remains
                    # the only ack. Exactly-once waits for that barrier so
                    # the cursor cannot move before the destination commit.
                    if change.total_changes and stream in stream_cfg:
                        set_watermark(
                            stream_cfg[stream]["cursor_key"],
                            token_s,
                            metadata={
                                "job_id": job_id,
                                "sync_mode": sync_mode,
                                "shared_reader": True,
                                "snapshot_dump_open": True,
                            },
                        )
                    set_watermark(
                        shared_key,
                        token_s,
                        metadata={
                            "job_id": job_id,
                            "sync_mode": sync_mode,
                            "tables": tables,
                            "shared_reader": True,
                            "snapshot_dump_open": True,
                        },
                    )
                    published_shared = token_s
        if on_checkpoint:
            on_checkpoint(
                chunk_idx,
                max(1, chunk_idx),
                total_rows,
                {
                    "chunk_index": chunk_idx,
                    # Tagged and persisted before the watermark moved.
                    "quarantine_cdc_owned": True,
                    "watermark": published_shared,
                    "rows_written": total_rows,
                    "streams": list(stream_health.values()),
                    "cdc_delivery": "exactly_once" if eos_active else "at-least-once",
                    "cdc_shared_reader": True,
                    "rejected_details": list(
                        (last_summary or {}).get("rejected_details") or []
                    ),
                    "rejected_rows": int((last_summary or {}).get("rejected_rows") or 0),
                    **_cdc_lag_fields(cdc),
                },
            )
        return bool(change.total_changes)

    snapshot_censuses = _shared_snapshot_censuses(
        snapshot_plan, dest_type, dest_cfg, src_cfg, stream_cfg, selected
    )
    snapshot_cut_short = False
    sweep_findings: dict[str, dict[str, Any]] = {}
    try:
        with cdc_destination_hooks(destination, ddl_log):
            if run_snapshot:
                with _cdc_span("cdc.snapshot", job_id=str(job_id or ""), shared_reader=True):
                    for change in cdc.snapshot():
                        _apply_tagged(change)
                        census = snapshot_censuses.get(_resolve_stream(change))
                        if census is not None:
                            census.add(change)
                        if limit and total_rows >= limit:
                            snapshot_cut_short = True
                            break
                if not snapshot_cut_short:
                    sweep_findings = _sweep_shared_snapshot(
                        snapshot_censuses, destination, stream_cfg, ddl_log
                    )
            if run_stream and not (limit and total_rows >= limit):
                max_idle = max(1, int(getenv_brand("CDC_MAX_IDLE_POLLS", "3")))
                max_rounds = max(1, int(getenv_brand("CDC_MAX_POLL_ROUNDS", "50")))
                sleep_sec = float(getenv_brand("CDC_TXN_HOLD_SLEEP_SEC", "0.25"))
                with _cdc_span("cdc.poll", job_id=str(job_id or ""), shared_reader=True):
                    outcome = _drain_log_reader(
                        cdc,
                        _apply_tagged,
                        max_idle=max_idle,
                        max_rounds=max_rounds,
                        sleep_sec=sleep_sec,
                        stop_early=lambda: bool(limit and total_rows >= limit),
                    )
                    _raise_if_stream_behind(cdc, outcome)
    except BaseException as exc:
        _emit_cdc_cycle(
            job_id=job_id, workspace_id=workspace_id, src_type=src_type,
            dest_type=dest_type, inserts=None, updates=None,
            upserts=cycle_counts["upserts"], deletes=cycle_counts["deletes"],
            lag_fields=_cdc_lag_fields_or_empty(cdc),
            delivery="exactly_once" if eos_active else "at-least-once",
            has_position=get_watermark(shared_key) is not None, table_count=len(tables),
            error=exc,
        )
        raise
    finally:
        stamp_capture_identity(sys.exc_info()[1], cdc)
        for census in snapshot_censuses.values():
            census.close()
        if original_dest_table is not None:
            destination.table = original_dest_table
        if original_dest_collection is not None:
            destination.collection = original_dest_collection
        if hasattr(cdc, "close"):
            try:
                cdc.close()
            except Exception as exc:
                logging.getLogger(__name__).debug("Exception suppressed: %s", exc, exc_info=exc)

    from services.row_conservation import record_stream_health

    for name, h in stream_health.items():
        acc = shared_accum.census_accs.get(name)
        census = acc.to_census() if acc is not None else None
        payload: dict[str, Any] = {}
        shared_accum.dest_before.stamp(payload, name)
        record_stream_health(
            stream_health,
            name=name,
            status="completed",
            records_processed=int(h.get("records_processed") or 0),
            summary=payload,
            extra={
                "cdc_lag_seconds": h.get("cdc_lag_seconds"),
                "watermark": h.get("watermark"),
            },
            sync_mode=sync_mode,
            census=census,
            destination=destination,
            dest_table=name,
            count_source=False,
        )
    lag_fields = _cdc_lag_fields(cdc)
    shared_watermark = get_watermark(shared_key)
    _emit_cdc_cycle(
        job_id=job_id, workspace_id=workspace_id, src_type=src_type,
        dest_type=dest_type, inserts=None, updates=None,
        upserts=cycle_counts["upserts"], deletes=cycle_counts["deletes"],
        lag_fields=lag_fields,
        delivery="exactly_once" if eos_active else "at-least-once",
        has_position=shared_watermark is not None, table_count=len(tables),
    )
    last_summary = dict(last_summary or {})
    last_summary["streams"] = list(stream_health.values())
    last_summary["cursor_key"] = shared_key
    last_summary["cdc"] = {
        "shared_reader": True,
        "tables": tables,
        "watermark": shared_watermark,
        "cursor_key": shared_key,
        "deletes": cycle_counts["deletes"],
        "delete_events": cycle_counts["delete_events"],
        "quarantine_tombstones": True,
        **lag_fields,
    }
    parked_tally.stamp(last_summary, cdc_meta=last_summary["cdc"])
    if eos_active:
        last_summary["cdc_delivery"] = "exactly_once"
        last_summary["delivery_semantics"] = "exactly_once_dest_owned_watermark_txn"
        last_summary["exactly_once_algorithm"] = "dest_owned_watermark_txn"
        last_summary["exactly_once_protocol"] = PROTOCOL
        last_summary["exactly_once_active"] = True
        last_summary["exactly_once_claimed_platform"] = False
        last_summary["eos_dest_authoritative"] = True
        last_summary["eos_bundle"] = True
    else:
        last_summary["cdc_delivery"] = "at-least-once"
    from services.cdc_named_eos import stamp_named_eos_on_summary

    last_summary = stamp_named_eos_on_summary(
        last_summary,
        source_type=src_type,
        dest_type=dest_type,
        sync_mode=sync_mode or "cdc",
        eos_operator_requested=eos_active,
    )
    last_summary["cdc_shared_reader"] = True
    last_summary["snapshot_mode"] = snapshot_mode.value
    _stamp_snapshot_leftover(last_summary, sweep_findings)
    stamp = snapshot_plan_stamp(snapshot_plan)
    if stamp:
        last_summary["snapshot_plan"] = stamp
    for k, v in lag_fields.items():
        last_summary[k] = v
    return total_rows, ddl_log, last_summary, headers


def _run_cdc_multi_stream_sequential(
    source: Any,
    destination: Any,
    mappings: list[dict],
    schema: dict[str, str],
    on_checkpoint: Any | None,
    *,
    sync_mode: str,
    stream_contracts: list[dict],
    selected: list[Any],
    job_id: str,
    checkpoint: Any | None,
    checkpoint_service: Any | None,
    backfill_new_fields: bool,
    validation_mode: str,
    limit: int,
    delivery_guarantee: str = "at_least_once",
    delivery_pinned: bool = False,
    workspace_id: str = "",
    schedule_id: str = "",
) -> tuple[int, list[str], dict[str, Any], list[str]]:
    """Legacy path: N independent CDC readers (N slots / N server_ids)."""
    from .stream_dest_procedure import (
        cdc_destination_hooks,
        hide_session_hooks,
        refuse_cdc_destination_row_apply,
    )

    # Direct callers fail here, before any per-table reader opens.
    refuse_cdc_destination_row_apply(destination, sync_mode, stream_contracts)
    total_rows = 0
    ddl_log: list[str] = []
    headers: list[str] = list(schema.keys())
    stream_health: list[dict[str, Any]] = []
    worst_lag: float | None = None
    last_summary: dict[str, Any] = {}
    leftover_by_stream: dict[str, dict[str, Any]] = {}

    original_table = getattr(source, "table", None)
    original_collection = getattr(source, "collection", None)
    original_dest_table = getattr(destination, "table", None)
    original_dest_collection = getattr(destination, "collection", None)

    try:
        # One Advanced before/after pair is one session. Clearing the live
        # extra stops each table from replaying a shared TRUNCATE.
        with cdc_destination_hooks(destination, ddl_log), hide_session_hooks(destination):
            for contract in selected:
                stream_name = (contract.name or "").strip() or "stream"
                # Bind source/dest object to this stream (table/collection name).
                bind_endpoint_to_stream(
                    source, stream_name, table=original_table, collection=original_collection
                )
                if original_dest_table is not None or original_dest_collection is not None:
                    bind_endpoint_to_stream(
                        destination,
                        stream_name,
                        table=original_dest_table,
                        collection=original_dest_collection,
                    )

                single_contracts = [
                    {
                        **(
                            next(
                                (c for c in stream_contracts if c.get("name") == stream_name),
                                {},
                            )
                        ),
                        "name": stream_name,
                        "selected": True,
                        "sync_mode": contract.sync_mode or sync_mode,
                        "cursor_field": contract.cursor_field,
                        "primary_key": contract.primary_key,
                        "schema_policy": contract.schema_policy,
                        "validation_mode": contract.validation_mode or validation_mode,
                    }
                ]
                # Prefer per-stream mappings when the operator mapped each stream on Map.
                stream_maps = single_contracts[0].get("mappings")
                declared_maps = isinstance(stream_maps, list) and bool(stream_maps)
                use_mappings = stream_maps if declared_maps else mappings
                status = "completed"
                error: str | None = None
                rows = 0
                summary: dict[str, Any] = {}
                try:
                    rows, stream_ddl, summary, headers = _run_cdc_single_stream(
                        source,
                        destination,
                        use_mappings,
                        schema,
                        on_checkpoint,
                        sync_mode=sync_mode,
                        stream_contracts=single_contracts,
                        job_id=job_id,
                        checkpoint=checkpoint,
                        checkpoint_service=checkpoint_service,
                        backfill_new_fields=backfill_new_fields,
                        validation_mode=validation_mode,
                        limit=limit,
                        delivery_guarantee=delivery_guarantee,
                        delivery_pinned=delivery_pinned,
                        workspace_id=workspace_id,
                        schedule_id=schedule_id,
                        mappings_inherited=not declared_maps,
                        checkpoint_bound_to_stream=True,
                    )
                    ddl_log.extend(stream_ddl)
                    total_rows += rows
                    last_summary = summary
                    # Each stream's leftover finding stays visible by name (the
                    # last stream's summary becomes the run's summary below).
                    if isinstance(summary.get("snapshot_leftover"), dict) and "finding" in summary["snapshot_leftover"]:
                        leftover_by_stream[str(stream_name)] = summary["snapshot_leftover"]
                    lag = summary.get("cdc_lag_seconds")
                    if isinstance(lag, (int, float)):
                        worst_lag = lag if worst_lag is None else max(worst_lag, float(lag))
                except Exception as exc:
                    status = "failed"
                    error = str(exc)
                    from services.row_conservation import record_stream_health

                    record_stream_health(
                        stream_health,
                        name=stream_name,
                        status=status,
                        records_processed=rows,
                        summary=summary,
                        extra={"error": error},
                        sync_mode=sync_mode,
                        destination=destination,
                        count_source=False,
                    )
                    raise
                cdc_meta = summary.get("cdc") if isinstance(summary.get("cdc"), dict) else {}
                from services.row_conservation import record_stream_health

                record_stream_health(
                    stream_health,
                    name=stream_name,
                    status=status,
                    records_processed=rows,
                    summary=summary,
                    extra={
                        "cdc_lag_seconds": summary.get("cdc_lag_seconds"),
                        "replication_lag_bytes": cdc_meta.get("replication_lag_bytes"),
                        "watermark": cdc_meta.get("watermark"),
                        "error": error,
                    },
                    sync_mode=sync_mode,
                    destination=destination,
                    dest_table=stream_name,
                    count_source=False,
                )
    finally:
        if original_table is not None:
            source.table = original_table
        if original_collection is not None:
            source.collection = original_collection
        if original_dest_table is not None:
            destination.table = original_dest_table
        if original_dest_collection is not None:
            destination.collection = original_dest_collection

    last_summary = dict(last_summary or {})
    last_summary["streams"] = stream_health
    if leftover_by_stream:
        last_summary.pop("snapshot_leftover_deleted", None)
        _stamp_snapshot_leftover(last_summary, leftover_by_stream)
    if worst_lag is not None:
        last_summary["cdc_lag_seconds"] = worst_lag
    return total_rows, ddl_log, last_summary, headers


def _capture_harvest_pending_reason(cdc: Any) -> str | None:
    """Why the capture head may sit behind committed source changes, else None."""
    reader = getattr(cdc, "capture_harvest_refused", None)
    if not callable(reader):
        return None
    try:
        refused = reader()
    except Exception:  # noqa: BLE001 - unknown harvest state is not a refusal
        return None
    if not refused:
        return None
    if str(refused) == "capture_agent_lagging":
        return "capture_agent_lagging"
    return "harvest_unverified"


def _cdc_source_schema_catalog(
    src_type: str,
    src_cfg: dict[str, Any],
    table_name: str,
    columns: list[str],
    fallback_types: dict[str, str] | None = None,
) -> dict[str, Any] | None:
    """Source catalog for the CDC create-new path (same owner as the row path).

    None when the source is not a SQL catalog or cannot be introspected; the
    writer then reports a types-only CREATE rather than claiming a carry.
    """
    from .adapters_introspect import source_schema_catalog_for_table

    return source_schema_catalog_for_table(
        src_type, src_cfg, table_name, list(columns or []), fallback_types=fallback_types
    )


def _catalog_cdc_primary_key(
    src_type: str,
    src_cfg: dict[str, Any],
    table_name: str,
    mappings: list[dict],
) -> str:
    """Source-catalog primary key, mapped through the write mapping.

    Empty when the catalog has no key or any key column is unmapped. Does not
    invent ``id``. Introspect failure is empty too — the caller still refuses
    rather than upserting on a guessed column.
    """
    if not (table_name or "").strip():
        return ""
    try:
        from .adapters import _introspect_table_schema_rich

        _schema, _nulls, keys = _introspect_table_schema_rich(
            src_type, src_cfg, table_name, []
        )
    except (OSError, RuntimeError, ValueError, TypeError):
        return ""
    cols = list((keys or {}).get("primary_key_columns") or [])
    if mappings:
        from services.primary_key import mapped_catalog_upsert_key

        sources, _targets = mapped_catalog_upsert_key(cols, mappings)
        return ",".join(sources)
    return ",".join(str(col).strip() for col in cols if str(col or "").strip())


def _run_cdc_single_stream(
    source: Any,
    destination: Any,
    mappings: list[dict],
    schema: dict[str, str],
    on_checkpoint: Any | None = None,
    *,
    sync_mode: str = "cdc",
    stream_contracts: list[dict] | None = None,
    job_id: str = "",
    checkpoint: Any | None = None,
    checkpoint_service: Any | None = None,
    backfill_new_fields: bool = False,
    validation_mode: str = "strict",
    limit: int = 0,
    delivery_guarantee: str = "at_least_once",
    delivery_pinned: bool = False,
    workspace_id: str = "",
    schedule_id: str = "",
    mappings_inherited: bool = False,
    checkpoint_bound_to_stream: bool = False,
) -> tuple[int, list[str], dict[str, Any], list[str]]:
    """Run a CDC transfer for a single stream contract."""
    from .stream_dest_procedure import (
        cdc_destination_hooks,
        refuse_cdc_destination_row_apply,
    )

    # A destination CALL must not become a table upsert, and must not open a slot.
    refuse_cdc_destination_row_apply(destination, sync_mode, stream_contracts)
    # Driver type is used for generic read/write; CDC source kind uses the
    # catalog format so sqlserver/oracle are not collapsed to generic_sql.
    src_driver = resolve_driver_type(source.format)
    src_format = (source.format or src_driver or "").strip().lower().replace("-", "_")
    if src_format in {"mssql", "sql_server"}:
        src_format = "sqlserver"
    src_type = cdc_source_type(source)
    dest_type = resolve_driver_type(destination.format)
    src_cfg = resolve_connector_config(source)
    dest_cfg = resolve_connector_config(destination)
    table_name = source.table or source.collection or ""
    dest_table = resolve_dest_table(dest_type, destination, table_name)
    _refuse_cdc_without_deletes(dest_type, destination, dest_cfg, dest_table)

    contract = resolve_sync_contract(stream_contracts)
    primary_key = contract.primary_key if contract else ""
    cursor_field = contract.cursor_field if contract else ""
    if not primary_key:
        # The catalog key is the same identity upsert uses. A table that has
        # a primary key must not fail only because the stream contract left
        # the field blank. A table with no key still refuses below.
        primary_key = _catalog_cdc_primary_key(
            src_type, src_cfg, table_name, mappings
        )
        if contract is not None and primary_key:
            contract.primary_key = primary_key
    if not primary_key:
        raise ValueError("CDC sync requires primary_key in the stream contract")
    # Always expand to a column list. A comma-joined composite left as one
    # string made every writer filter the conflict list to empty (no column
    # named "order_id,line_id"), so CDC silently degraded to append-only
    # inserts and every delete vanished.
    pk_source_cols = (
        list(contract.primary_key_columns())
        if contract is not None
        else [c.strip() for c in primary_key.replace(";", ",").split(",") if c.strip()]
    )
    if not pk_source_cols:
        raise ValueError("CDC sync requires primary_key in the stream contract")
    _gate_cdc_sink(
        dest_type=dest_type,
        dest_cfg=dest_cfg,
        has_primary_key=True,
    )
    from services.cdc_exactly_once import (
        DELIVERY_SEMANTICS_ALO,
        DELIVERY_SEMANTICS_EOS,
        PROTOCOL,
        apply_require_exactly_once,
        assert_requested_cdc_delivery,
        dest_allow_append_only,
        dest_require_exactly_once,
        select_route_delivery,
    )
    from services.procedure_source import is_callable_source

    delivery_guarantee = apply_require_exactly_once(
        delivery_guarantee,
        required=dest_require_exactly_once(destination, dest_cfg),
        pinned=delivery_pinned,
    )
    if str(delivery_guarantee or "").strip().lower() in {"", "auto", "default"}:
        delivery_guarantee = select_route_delivery(
            delivery_guarantee,
            sync_mode=sync_mode or "cdc",
            dest_type=dest_type,
            source_type=src_type,
            has_primary_key=True,
            write_mode="upsert",
            allow_append_only=dest_allow_append_only(destination)
            or _truthy_cfg(dest_cfg, "allow_append_only", "cdc_allow_append_only"),
            callable_source=is_callable_source(source),
            has_lsn_column=True,
            dest_cfg=dest_cfg,
        )
    eos_guarantee = assert_requested_cdc_delivery(
        delivery_guarantee,
        sync_mode=sync_mode or "cdc",
        dest_type=dest_type,
        source_type=src_type,
        has_primary_key=True,
        write_mode="upsert",
        allow_append_only=dest_allow_append_only(destination)
        or _truthy_cfg(dest_cfg, "allow_append_only", "cdc_allow_append_only"),
        callable_source=is_callable_source(source),
        dest_cfg=dest_cfg,
    )
    eos_active = eos_guarantee == "exactly_once"
    if src_type in {"mongodb", "mysql", "postgresql", "sqlserver", "oracle"}:
        # Query-CDC fallback polls a column. The log position stays the cursor
        # when the contract says cdc_position. The primary key is the only
        # column that may stand in for that poll. A column named id is not
        # invented when the key is something else.
        if not cursor_field:
            # The operator's poll column wins over the key (D28): an UPDATE
            # never moves the primary key, so polling it loses every change.
            cursor_field = (
                (contract.poll_cursor_field if contract else "") or pk_source_cols[0]
            )
    elif not cursor_field:
        raise ValueError("CDC sync requires cursor_field in the stream contract")

    pk_target_cols = [map_source_to_target(c, mappings) for c in pk_source_cols]
    if mappings and not mappings_inherited:
        from services.primary_key import mapped_catalog_upsert_key

        _mapped_sources, pk_target_cols = mapped_catalog_upsert_key(pk_source_cols, mappings)
    if not pk_target_cols or any(not c for c in pk_target_cols):
        raise ValueError(
            "CDC sync requires every primary-key column to map to a destination "
            f"column; unmapped sources={pk_source_cols!r}"
        )
    _refuse_cdc_key_transforms(mappings, pk_source_cols, pk_target_cols)
    # Single-column shorthand kept for call sites that still take a string
    # (readers, cursor defaults). Composite deletes/upserts use the list.
    pk_target_col = pk_target_cols[0] if len(pk_target_cols) == 1 else ",".join(pk_target_cols)
    cursor_key = _single_stream_cursor_key(
        src_type=src_type,
        src_cfg=src_cfg,
        table_name=table_name,
        dest_type=dest_type,
        dest_cfg=dest_cfg,
        dest_table=dest_table,
        stream_name=contract.name if contract else "stream",
    )
    watermark = get_watermark(cursor_key)
    if eos_active:
        from connectors.cdc_eos_sql import open_eos_session

        opened = open_eos_session(
            dest_type=dest_type,
            dest_cfg=dest_cfg,
            stream_key=cursor_key,
            incoming_fence=0,
            job_resume=watermark,
        )
        watermark = opened.resume
        from services.cdc_exactly_once import persist_dest_keyset_on_signal

        persist_dest_keyset_on_signal(opened.resume)

    # The reader and the snapshot plan must share this cursor. A checkpoint
    # fills a missing store only. It must not rewind a cursor the store
    # already advanced. A multi-table run adopts that checkpoint only when
    # it names this stream. An unnamed job cursor is one table's position
    # and must not seek the others.
    watermark = resume_watermark(
        watermark,
        checkpoint,
        stream=table_name,
        allow_unnamed=not checkpoint_bound_to_stream,
    )
    if (
        eos_active
        and isinstance(opened.resume, dict)
        and watermark == str(opened.resume)
    ):
        watermark = opened.resume

    from services.multi_stream_plan import reader_columns_for_stream

    headers = reader_columns_for_stream(
        list(schema.keys()), inherited=mappings_inherited
    )
    column_types = {c: schema.get(c, "string") for c in headers}
    # D344 — the columns this capture started with. A row image carrying any
    # other column (a source ADD COLUMN mid-capture) is propagated or refused
    # before it is applied, never written without it.
    started_columns = [*headers, *(str(m.get("source") or "") for m in mappings or [])]
    # A column the source table already had when this capture opened is a
    # deliberate omission from the mapping, not a source ADD COLUMN: only a
    # column the live catalog did not list then counts as added (as the shared
    # consumer does). An unreadable catalog keeps the mapped set.
    try:
        from services.reflection_cache import invalidate_named_tables

        from .adapters_introspect import _introspect_table_schema_rich

        invalidate_named_tables(table_name)
        _live_at_start, _nulls, _keys = _introspect_table_schema_rich(
            src_type, src_cfg, table_name, []
        )
        started_columns.extend(str(c) for c in (_live_at_start or {}))
    except Exception:  # noqa: BLE001 - fall back to the mapped column set
        logger.debug("CDC start catalog unreadable for %s", table_name, exc_info=True)
    added_columns: list[str] = []
    source_schema_catalog = _cdc_source_schema_catalog(
        src_type, src_cfg, table_name, headers, column_types
    )
    align_lock: dict[str, Any] = {}
    # Non-empty only when log capture was refused and cursor polling took over.
    capture_downgrade: dict[str, str | bool] = {}

    if src_type == "mongodb":
        try:
            cdc: CdcEngine | MongodbChangeStreamCdc | MySqlChangeStreamCdc | PostgreSqlChangeStreamCdc = MongodbChangeStreamCdc(
                {
                    **src_cfg,
                    "job_id": job_id,
                    "cursor_key": cursor_key,
                    "lease_holder_id": "",
                },
                collection=table_name,
                primary_key=primary_key,
                columns=headers,
                resume_token=watermark,
                batch_size=CHUNK_SIZE,
            )
            if not cdc.is_available():
                raise RuntimeError("MongoDB change streams not available; falling back to query CDC")
            ddl_log = [
                f"CDC(change_stream) {src_type}.{table_name} → {dest_type}.{dest_table} "
                f"(pk={primary_key}, resume_token={'set' if watermark else 'initial'})"
            ]
        except Exception as exc:
            # No oplog to tail (standalone deployment or change streams denied):
            # a server-side condition DataFlow cannot repair mid-run. Declare the
            # capture actually used instead of implying change-stream fidelity.
            capture_downgrade = classify_log_capture_failure(
                "mongodb", str(exc), server_log_enabled=False
            ).as_fields("mongodb")
            cdc = CdcEngine(
                src_cfg,
                src_driver,
                table_name,
                cursor_field,
                primary_key,
                watermark,
                columns=headers,
                schema=schema,
            )
            ddl_log = [
                f"CDC(query) {src_type}.{table_name} → {dest_type}.{dest_table} "
                f"(cursor={cursor_field}, pk={primary_key}, watermark={watermark or 'initial'})",
                "CDC capture downgraded: change stream → cursor poll — deletes are not "
                "captured. Run MongoDB as a replica set to capture deletes.",
            ]
    elif src_type == "mysql":
        try:
            cdc = MySqlChangeStreamCdc(
                {**src_cfg, "job_id": job_id, "lease_holder_id": ""},
                table=table_name,
                primary_key=primary_key,
                columns=headers,
                resume_token=watermark,
                batch_size=CHUNK_SIZE,
                cursor_key=cursor_key,
            )
            if not cdc.is_available():
                raise _refuse_log_capture(cdc, "mysql")
            ddl_log = [
                f"CDC(binlog) {src_type}.{table_name} → {dest_type}.{dest_table} "
                f"(pk={primary_key}, resume={'set' if watermark else 'initial'})"
            ]
        except Exception as exc:
            from services.cdc_lease import CdcLeaseConflict

            if isinstance(exc, CdcLeaseConflict):
                raise
            capture_downgrade = _query_cdc_downgrade(exc, "mysql")
            cdc = CdcEngine(
                src_cfg,
                src_driver,
                table_name,
                cursor_field,
                primary_key,
                watermark,
                columns=headers,
                schema=schema,
            )
            ddl_log = [
                f"CDC(query) {src_type}.{table_name} → {dest_type}.{dest_table} "
                f"(cursor={cursor_field}, pk={primary_key}, watermark={watermark or 'initial'})",
                f"CDC capture downgraded: binlog → cursor poll "
                f"({capture_downgrade['cdc_capture_downgrade_cause']}) — DELETEs are not "
                f"captured. {capture_downgrade['cdc_capture_downgrade_remedy']}",
            ]
    elif src_type == "postgresql":
        try:
            from services.dialect_profiles import default_schema_for

            cdc = PostgreSqlChangeStreamCdc(
                {**src_cfg, "job_id": job_id},
                table=table_name,
                primary_key=primary_key,
                cursor_key=cursor_key,
                schema=src_cfg.get("schema") or default_schema_for("postgresql") or "public",
                columns=headers,
                resume_token=watermark,
                batch_size=CHUNK_SIZE,
            )
            if not cdc.is_available():
                raise _refuse_log_capture(cdc, "postgresql")
            ddl_log = [
                f"CDC(logical_decoding) {src_type}.{table_name} → {dest_type}.{dest_table} "
                f"(pk={primary_key}, resume={'set' if watermark else 'initial+slot+lsn'})"
            ]
        except Exception as exc:
            from services.cdc_lease import CdcLeaseConflict

            if isinstance(exc, CdcLeaseConflict):
                raise
            capture_downgrade = _query_cdc_downgrade(exc, "postgresql")
            cdc = CdcEngine(
                src_cfg,
                src_driver,
                table_name,
                cursor_field,
                primary_key,
                watermark,
                columns=headers,
                schema=schema,
            )
            ddl_log = [
                f"CDC(query) {src_type}.{table_name} → {dest_type}.{dest_table} "
                f"(cursor={cursor_field}, pk={primary_key}, watermark={watermark or 'initial'})",
                f"CDC capture downgraded: logical decoding → cursor poll "
                f"({capture_downgrade['cdc_capture_downgrade_cause']}) — DELETEs are not "
                f"captured. {capture_downgrade['cdc_capture_downgrade_remedy']}",
            ]
            try:
                _stamp_cdc_poll(
                    used_query_fallback=True,
                    job_id=job_id,
                    stream=table_name,
                    workspace_id=workspace_id,
                    schedule_id=schedule_id,
                )
            except Exception as exc:
                logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)
    elif src_type in {"sqlserver", "mssql"}:
        from services.dialect_profiles import default_schema_for

        ss_schema = src_cfg.get("schema") or default_schema_for("sqlserver") or "dbo"
        cdc = None
        try:
            native = SqlServerNativeCdc(
                {**src_cfg, "job_id": job_id},
                table=table_name,
                primary_key=primary_key,
                schema=ss_schema,
                resume_token=watermark,
                batch_size=CHUNK_SIZE,
                cursor_key=cursor_key,
            )
            if native.is_available():
                cdc = native
                ddl_log = [
                    f"CDC(sqlserver_native) {src_type}.{table_name} → {dest_type}.{dest_table} "
                    f"(pk={primary_key}, resume={'set' if watermark else 'initial'})"
                ]
        except Exception as exc:
            from services.cdc_lease import CdcLeaseConflict
            from services.connection_lost_codes import connection_lost_code

            # D427: a dropped connection is retried by the next run, never
            # taken for "CDC is off" (refusal) or a cursor-poll downgrade.
            if isinstance(exc, CdcLeaseConflict) or connection_lost_code(exc):
                raise
            cdc = None
        if cdc is None:
            try:
                cdc = SqlServerChangeTrackingCdc(
                    {**src_cfg, "job_id": job_id},
                    table=table_name,
                    primary_key=primary_key,
                    schema=ss_schema,
                    resume_token=watermark,
                    batch_size=CHUNK_SIZE,
                    cursor_key=cursor_key,
                )
                if not cdc.is_available():
                    raise RuntimeError(
                        f"SQL Server change data capture is not enabled for "
                        f"{cdc.schema}.{cdc.table} and Change Tracking is off"
                    )
                ddl_log = [
                    f"CDC(change_tracking) {src_type}.{table_name} → {dest_type}.{dest_table} "
                    f"(pk={primary_key}, resume={'set' if watermark else 'initial'})"
                ]
            except Exception as exc:
                from services.cdc_lease import CdcLeaseConflict
                from services.connection_lost_codes import connection_lost_code

                if isinstance(exc, CdcLeaseConflict) or connection_lost_code(exc):
                    raise
                capture_downgrade = _query_cdc_downgrade(exc, "sqlserver")
                cdc = CdcEngine(
                    src_cfg,
                    src_driver,
                    table_name,
                    cursor_field,
                    primary_key,
                    watermark,
                    columns=headers,
                    schema=schema,
                )
                ddl_log = [
                    f"CDC(query) {src_type}.{table_name} → {dest_type}.{dest_table} "
                    f"(cursor={cursor_field}, pk={primary_key}, watermark={watermark or 'initial'})"
                ]
                try:
                    _stamp_cdc_poll(
                    used_query_fallback=True,
                    job_id=job_id,
                    stream=table_name,
                    workspace_id=workspace_id,
                    schedule_id=schedule_id,
                )
                except Exception as exc:
                    logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)
    elif src_type == "oracle":
        from services.cdc_resume_tokens import unwrap_resume_token
        from services.dialect_profiles import normalize_schema as _norm_schema

        ora_schema = _norm_schema(
            "oracle", src_cfg.get("schema"), username=src_cfg.get("username")
        ) or ""
        token_data = unwrap_resume_token(watermark)
        logminer_resume = bool(watermark) and (
            isinstance(token_data, dict) and token_data.get("kind") == "oracle-logminer"
        )
        flashback_resume = bool(watermark) and not logminer_resume
        if flashback_resume:
            decode_oracle_resume_token(watermark)
        cdc = None
        try:
            if not flashback_resume:
                logminer = OracleLogMinerCdc(
                    {**src_cfg, "job_id": job_id},
                    table=table_name,
                    primary_key=primary_key,
                    schema=ora_schema,
                    resume_token=watermark,
                    batch_size=CHUNK_SIZE,
                    cursor_key=cursor_key,
                )
                if logminer.is_available():
                    cdc = logminer
                    ddl_log = [
                        f"CDC(logminer) {src_type}.{table_name} → {dest_type}.{dest_table} "
                        f"(pk={primary_key}, resume={'set' if watermark else 'initial'})"
                    ]
        except Exception as exc:
            from services.cdc_lease import CdcLeaseConflict

            if logminer_resume or isinstance(exc, (CdcLeaseConflict, OracleLogMinerResumeTokenInvalid)):
                raise
            cdc = None
        if cdc is None:
            if logminer_resume:
                raise RuntimeError(
                    "Oracle LogMiner is unavailable; the existing LogMiner checkpoint "
                    "cannot be switched to another capture mode automatically."
                )
            try:
                cdc = OracleFlashbackCdc(
                    {**src_cfg, "job_id": job_id},
                    table=table_name,
                    primary_key=primary_key,
                    schema=ora_schema,
                    resume_token=watermark,
                    batch_size=CHUNK_SIZE,
                    cursor_key=cursor_key,
                )
                if not cdc.is_available():
                    if flashback_resume:
                        raise RuntimeError(
                            f"Oracle Flashback is unavailable for {cdc.schema}.{cdc.table}; "
                            "the existing Flashback checkpoint cannot be switched to another "
                            "capture mode automatically."
                        )
                    raise RuntimeError(
                        "Oracle LogMiner and flashback are not available: supplemental "
                        f"logging is not enabled for {cdc.schema}.{cdc.table}"
                    )
                ddl_log = [
                    f"CDC(flashback) {src_type}.{table_name} → {dest_type}.{dest_table} "
                    f"(pk={primary_key}, resume={'set' if watermark else 'initial'})"
                ]
            except Exception as exc:
                from services.cdc_lease import CdcLeaseConflict

                if flashback_resume or isinstance(exc, (
                    CdcLeaseConflict,
                    OracleFlashbackCompositeKeyUnsupported,
                    OracleFlashbackResumeTokenInvalid,
                )):
                    raise
                capture_downgrade = _query_cdc_downgrade(exc, "oracle")
                cdc = CdcEngine(
                    src_cfg,
                    src_driver,
                    table_name,
                    cursor_field,
                    primary_key,
                    watermark,
                    columns=headers,
                    schema=schema,
                )
                ddl_log = [
                    f"CDC(query) {src_type}.{table_name} → {dest_type}.{dest_table} "
                    f"(cursor={cursor_field}, pk={primary_key}, watermark={watermark or 'initial'})"
                ]
                try:
                    _stamp_cdc_poll(
                    used_query_fallback=True,
                    job_id=job_id,
                    stream=table_name,
                    workspace_id=workspace_id,
                    schedule_id=schedule_id,
                )
                except Exception as exc:
                    logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)
    else:
        cdc = CdcEngine(
            src_cfg,
            src_driver,
            table_name,
            cursor_field,
            primary_key,
            watermark,
            columns=headers,
            schema=schema,
        )
        ddl_log = [
            f"CDC {src_type}.{table_name} → {dest_type}.{dest_table} "
            f"(cursor={cursor_field}, pk={primary_key}, watermark={watermark or 'initial'})"
        ]

    if eos_active:
        _seed_cdc_lease_from_dest_fence(cdc, opened.fence_epoch)

    try:
        from services.source_ha_probe import attach_source_ha

        ha = attach_source_ha(cdc, src_cfg)
        if ha is not None:
            ddl_log.append(f"source_ha role={ha.role} topology={ha.topology}")
    except Exception as exc:
        logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)
    ret = None
    try:
        from services.cdc_retention_probe import attach_cdc_retention

        ret = attach_cdc_retention(cdc, src_cfg, table=table_name)
        if ret is not None:
            ddl_log.append(f"cdc_retention status={ret.status}")
    except Exception as exc:
        logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)

    if src_type in {"mongodb", "mysql", "postgresql", "sqlserver", "oracle"} and isinstance(
        cdc, CdcEngine
    ):
        from services.cdc_capability import query_cdc_change_refusal

        refusal_text = query_cdc_change_refusal(
            dialect=src_format or src_type,
            cursor_field=cursor_field,
            cursor_semantics=str(
                getattr(contract, "poll_cursor_semantics", "")
                or getattr(contract, "cursor_semantics", "")
                or ""
            ),
            primary_key_columns=pk_source_cols,
            downgrade_cause=str(capture_downgrade.get("cdc_capture_downgrade_cause") or ""),
        )
        if refusal_text:
            detail = str(capture_downgrade.get("cdc_capture_downgrade_detail") or "").strip()
            if detail and detail not in refusal_text:
                refusal_text = f"{refusal_text} Source reported: {detail}."
            raise RuntimeError(refusal_text)
        if not capture_downgrade:
            capture_downgrade = {
                "cdc_capture_requested": "log_based",
                "cdc_capture_used": "query_cursor",
                "cdc_capture_downgraded": True,
                "cdc_capture_dialect": src_format or src_type,
                "cdc_delete_capture": False,
            }
    if capture_downgrade:
        # Query CDC has no slot LSN, binlog GTID, or change-stream resume token.
        # Auto had already selected exactly-once from the contract's cdc_position.
        # That declaration is not a captured position. Stay at-least-once.
        eos_guarantee = "at_least_once"
        eos_active = False
        ddl_log.append(
            "CDC delivery stays at-least-once upsert — no durable "
            "LSN/GTID/resume token was captured "
            "(exactly_once_requires_durable_lsn). None was invented."
        )
    state = CdcState(cursor_key=cursor_key, watermark=watermark)
    # Chunk progress only. The cursor itself was resolved before the reader
    # was opened, and a checkpoint must not replace it here.
    cp_dict: dict[str, Any] = {}
    if checkpoint is not None:
        if isinstance(checkpoint, dict):
            cp_dict = checkpoint
        elif hasattr(checkpoint, "to_dict"):
            cp_dict = checkpoint.to_dict()  # type: ignore[assignment]
    total_chunks = max(1, int(cp_dict.get("chunk_index") or 0) + 1) if cp_dict else 1
    chunk_idx = int(cp_dict.get("chunk_index") or 0) if cp_dict else 0

    # Continuous CDC: drain snapshot, then poll until idle or budget exhausted.
    max_idle_polls = max(1, int(getenv_brand("CDC_MAX_IDLE_POLLS", "3")))
    max_poll_rounds = max(1, int(getenv_brand("CDC_MAX_POLL_ROUNDS", "50")))
    txn_hold_sleep = float(getenv_brand("CDC_TXN_HOLD_SLEEP_SEC", "0.25"))

    def _source_types(cols: list[str]) -> dict[str, str]:
        from services.reflection_cache import invalidate_named_tables

        from .adapters_introspect import _introspect_table_schema_rich

        invalidate_named_tables(table_name)
        live, _nulls, _keys = _introspect_table_schema_rich(src_type, src_cfg, table_name, [])
        return dict(live or {})

    def _adopt_added_columns(change: ChangeBatch) -> None:
        """Propagate (or refuse) source columns added since the capture began."""
        nonlocal mappings, headers, column_types
        from .cdc_added_columns import (
            added_source_columns,
            adopt_added_columns,
            propagation_note,
        )

        new_cols = added_source_columns(
            _change_column_names(change), [*started_columns, *added_columns]
        )
        if not new_cols:
            return
        mappings, headers, column_types = adopt_added_columns(
            new_cols,
            mappings=list(mappings or []),
            headers=headers,
            column_types=column_types,
            propagate=bool(backfill_new_fields),
            table=str(table_name),
            dest_table=str(dest_table or ""),
            dest_db=dest_type,
            source_types=_source_types,
            records=[*change.inserts, *change.updates],
        )
        added_columns.extend(new_cols)
        ddl_log.append(
            propagation_note(new_cols, table=str(table_name), dest_table=str(dest_table or ""))
        )

    def _apply_and_checkpoint(
        change: ChangeBatch,
        *,
        publish_resume: bool = True,
        allow_equal_lsn: bool = False,
        result_out: dict[str, int] | None = None,
    ) -> bool:
        """Apply one batch. A finished page may become the resume cursor.

        An offset snapshot page is not a resume position: rows still unread
        can sort before the page's cursor. ``publish_resume`` stays false
        until that dump has read the table. A crash then runs the snapshot
        again and upserts what already landed.

        A log snapshot token (``phase=snapshot``, table + last primary key)
        is a resume position. It is stored immediately and not acked. The
        next run continues ``snapshot()`` from that key. The slot or LSN is
        acked when the dump finishes.
        """
        nonlocal chunk_idx, total_chunks, eos_active
        # A long CDC drain adopts a rotated hash_pii key between batches and
        # records each version it used (review S6); a batch never mixes keys.
        from services.pii_hash_keys import renew_job_key_at_boundary

        renew_job_key_at_boundary()
        from services.cdc_resume_tokens import (
            is_durable_log_resume_token,
            is_side_channel_resume_token,
            is_txn_held_token,
            serialize_resume_token,
        )

        if (
            not change.total_changes
            and not getattr(change, "rejected", None)
            and change.resume_token is None
        ):
            return False

        # Mid-txn hold: no watermark/ack. Treat as non-progress so one open txn
        # cannot busy-spin and starve sibling streams under load.
        if is_txn_held_token(change.resume_token):
            if txn_hold_sleep > 0:
                time.sleep(min(txn_hold_sleep, 2.0))
            return False

        # Dual-writer fence: renew lease before sink apply. Zombie after steal
        # must not upsert. Still at-least-once — new holder may redeliver.
        _assert_cdc_lease_before_apply(cdc)
        # A delete whose key is NULL is parked, never a delete by the sentinel
        # text, and never counted as an applied delete.
        from services.cdc_unkeyed_delete import park_null_key_deletes

        park_null_key_deletes(change, list(pk_source_cols or []), table=str(table_name or ""))
        if not mappings_inherited and (change.inserts or change.updates):
            _adopt_added_columns(change)

        with _cdc_span(
            "cdc.apply_batch",
            job_id=str(job_id or ""),
            dest_table=str(dest_table or ""),
            chunk_idx=int(chunk_idx),
        ):
            state.dest_before.capture(destination, table_name=str(dest_table or ""))
            rows_written, last_checksum, dest_summary, deleted = _apply_change_batch(
                dest_type,
                destination,
                dest_cfg,
                dest_table,
                change,
                mappings,
                column_types,
                headers,
                pk_target_col,
                chunk_idx,
                total_chunks,
                backfill_new_fields=backfill_new_fields,
                job_id=str(job_id or ""),
                census_acc=state.acc_for(str(dest_table or "")),
                delivery_guarantee=eos_guarantee,
                delivery_pinned=delivery_pinned,
                cursor_key=cursor_key,
                stream_name=str(table_name or dest_table or ""),
                mappings_inherited=mappings_inherited,
                pk_source_cols=pk_source_cols,
                align_lock=align_lock,
                allow_equal_lsn=allow_equal_lsn,
                source_schema_catalog=source_schema_catalog,
                writer_fence=int(
                    getattr(getattr(cdc, "_lease", None), "generation", 0) or 0
                ),
            )
        if added_columns:
            from .cdc_added_columns import propagation_note

            dest_summary = _note_inherited_map(
                dest_summary,
                propagation_note(
                    added_columns, table=str(table_name), dest_table=str(dest_table or "")
                ),
            )
            dest_summary["schema_propagation"] = {"added_columns": list(added_columns)}
        state.rows_written += rows_written
        state.rows_skipped += int((dest_summary or {}).get("rows_skipped") or 0)
        state.source_changes_read += len(change.inserts) + len(change.updates)
        state.inserts += len(change.inserts)
        state.updates += len(change.updates)
        state.deletes += deleted
        state.delete_events += len(change.deletes or [])
        _parked_tally(state).add(dest_summary)
        state.last_checksum = last_checksum or state.last_checksum
        _record_quarantined_key_deletes(
            state, change, list(pk_source_cols or []), str(job_id or ""), destination
        )
        if dest_summary:
            dest_summary = _merge_cdc_dest_summary(
                state,
                dest_summary,
                job_id=str(job_id or ""),
                destination=destination,
                change=change,
                key_cols=list(pk_source_cols or []),
            )
        if result_out is not None:
            result_out.update(
                {
                    "written": max(0, int(rows_written or 0)),
                    "skipped": max(
                        0, int((dest_summary or {}).get("rows_skipped") or 0)
                    ),
                }
            )
        if isinstance(dest_summary, dict) and dest_summary.get("exactly_once_downgrade"):
            eos_active = False

        _refuse_cdc_advance_on_abort(dest_summary, validation_mode, int(state.rows_written or 0))

        # Never overwrite a durable log resume with incremental/side-channel tokens
        # (binlog gaps / wrong PG slots under load). Never ack those tokens either.
        skip_ack = False
        if change.resume_token is not None:
            if is_side_channel_resume_token(change.resume_token):
                skip_ack = True
            elif is_durable_log_resume_token(change.resume_token):
                try:
                    state.running_cursor = serialize_resume_token(
                        change.resume_token, default=json_util.default
                    )
                except TypeError:
                    state.running_cursor = str(change.resume_token)
            else:
                try:
                    state.running_cursor = serialize_resume_token(
                        change.resume_token, default=json_util.default
                    )
                except TypeError:
                    state.running_cursor = str(change.resume_token)
        elif change.inserts or change.updates:
            # Query CDC has no log token. Store (cursor, pk) when the cursor
            # is not unique so a restart seeks past the last applied peer
            # instead of dropping every row that shares that cursor value.
            from services.sync_cursor import query_cdc_resume_watermark

            tiebreak = cdc._keyset_tiebreak() if isinstance(cdc, CdcEngine) else ""
            resumed = query_cdc_resume_watermark(
                [r for r in (change.inserts + change.updates) if isinstance(r, dict)],
                cursor_field,
                tiebreak,
                state.running_cursor,
            )
            if resumed and resumed != state.running_cursor:
                state.running_cursor = resumed

        chunk_idx += 1
        total_chunks = max(total_chunks, chunk_idx)
        lag_fields = _cdc_lag_fields(cdc)
        try:
            _stamp_cdc_poll(
                lag_seconds=lag_fields.get("cdc_lag_seconds"),
                lag_bytes=lag_fields.get("replication_lag_bytes"),
                lag_basis=lag_fields.get("cdc_lag_basis"),
                job_id=job_id,
                stream=table_name,
                workspace_id=workspace_id,
                schedule_id=schedule_id,
            )
        except Exception as exc:
            logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)
        from services.cdc_snapshot_mode import snapshot_dump_open

        open_dump = bool(
            state.running_cursor and snapshot_dump_open(state.running_cursor)
        )
        if state.running_cursor and (publish_resume or open_dump):
            set_watermark(
                cursor_key,
                state.running_cursor,
                metadata={
                    "job_id": job_id,
                    "sync_mode": sync_mode,
                    "chunk": chunk_idx,
                    "snapshot_dump_open": bool(open_dump and not publish_resume),
                    **lag_fields,
                },
            )
        # Ack source only AFTER a durable resume cursor (peek→apply→ack).
        # An open snapshot token is stored above so the next run can continue
        # the dump. The slot stays until that dump finishes.
        if publish_resume and hasattr(cdc, "ack") and not skip_ack:
            try:
                cdc.ack(change.resume_token)
            except Exception as ack_exc:
                logger.warning(
                    "CDC ack failed after watermark persist (at-least-once redelivery): %s",
                    ack_exc,
                )
        if on_checkpoint:
            # An offset page max is not a resume token, so the checkpoint keeps
            # the cursor this run started with. A phase=snapshot log token is
            # the resume position and is recorded with the cursor store.
            if publish_resume or open_dump:
                checkpoint_watermark = state.running_cursor
            else:
                checkpoint_watermark = watermark
            on_checkpoint(
                chunk_idx,
                total_chunks,
                state.rows_written,
                {
                    "chunk_index": chunk_idx,
                    # Tagged and persisted before the watermark moved.
                    "quarantine_cdc_owned": True,
                    "watermark": checkpoint_watermark,
                    "stream": table_name,
                    "rows_written": state.rows_written,
                    "cdc_lag_seconds": lag_fields.get("cdc_lag_seconds"),
                    "replication_lag_bytes": lag_fields.get("replication_lag_bytes"),
                    "cdc_heartbeat_at": lag_fields.get("cdc_heartbeat_at"),
                    "cdc_last_ddl_at": lag_fields.get("cdc_last_ddl_at"),
                    "cdc_added_columns": list(added_columns),
                    "cdc_plugin": lag_fields.get("cdc_plugin"),
                    "cdc_slot_name": lag_fields.get("cdc_slot_name"),
                    "cdc_delivery": lag_fields.get("cdc_delivery"),
                    "cdc_row_filter": lag_fields.get("cdc_row_filter"),
                    "cdc_lease_holder": lag_fields.get("cdc_lease_holder"),
                    "cdc_lease_resource": lag_fields.get("cdc_lease_resource"),
                    "cdc_lease_stale": lag_fields.get("cdc_lease_stale"),
                    "cdc_lease_backend": lag_fields.get("cdc_lease_backend"),
                    "cdc_lease_generation": lag_fields.get("cdc_lease_generation"),
                    "source_ha_role": lag_fields.get("source_ha_role"),
                    "source_ha_topology": lag_fields.get("source_ha_topology"),
                    "source_ha_enabled": lag_fields.get("source_ha_enabled"),
                    "source_ha_group": lag_fields.get("source_ha_group"),
                    "source_ha_replica": lag_fields.get("source_ha_replica"),
                    "source_ha_message": lag_fields.get("source_ha_message"),
                    "cdc_retention_status": lag_fields.get("cdc_retention_status"),
                    "cdc_retention_resume": lag_fields.get("cdc_retention_resume"),
                    "cdc_retention_retained": lag_fields.get("cdc_retention_retained"),
                    "cdc_retention_message": lag_fields.get("cdc_retention_message"),
                    "cdc": {
                        "inserts": state.inserts,
                        "updates": state.updates,
                        "deletes": state.deletes,
                        **lag_fields,
                    },
                    "rejected_details": list(
                        (state.last_dest_summary or {}).get("rejected_details") or []
                    ),
                    "rejected_rows": int(
                        (state.last_dest_summary or {}).get("rejected_rows") or 0
                    ),
                    "coerced_null_rows": int(
                        (state.last_dest_summary or {}).get("coerced_null_rows") or 0
                    ),
                },
            )
        return bool(change.total_changes)

    snapshot_mode = resolve_snapshot_mode(
        stream_contracts,
        cfg_snapshot_mode=str(src_cfg.get("snapshot_mode") or ""),
    )
    from services.cdc_slot_resume import prepare_resume_for_missing_slot

    watermark, slot_note = prepare_resume_for_missing_slot(
        watermark, ret, cdc, mode=snapshot_mode
    )
    if slot_note:
        ddl_log.append(slot_note)
    snapshot_plan = resolve_cdc_snapshot_plan(
        snapshot_mode,
        watermark=watermark,
        retention=ret,
        dest_already_keyed=measure_dest_already_keyed(
            dest_type,
            dest_cfg,
            [(dest_table, pk_target_cols)],
            schema=str(dest_cfg.get("schema") or ""),
        ),
        incremental_capable=adapter_supports_incremental_interleave(cdc),
    )
    run_snapshot = bool(snapshot_plan["run_snapshot"])
    run_stream = bool(snapshot_plan["run_stream"])
    ddl_log.append(
        f"CDC snapshot_mode={snapshot_mode.value} snapshot_plan={snapshot_plan['kind']}"
        f"{' lost_window=1' if snapshot_plan.get('lost_window') else ''}"
    )
    if snapshot_plan.get("kind") == KIND_INCREMENTAL:
        from services.cdc_incremental_snapshot import enqueue_gap_recovery_snapshots

        signals = enqueue_gap_recovery_snapshots(
            str(getattr(cdc, "source_key", "") or ""),
            [(table_name, pk_source_cols)],
        )
        ddl_log.append(
            f"CDC incremental gap recovery signals={len(signals)} "
            f"(DDD-3 stream-wins; not blocking dump)"
        )

    dest_absent_before = _dest_table_absent(dest_type, dest_cfg, str(dest_table or ""))
    from services.cdc_snapshot_sweep import SnapshotKeyCensus, plan_snapshot_sweep

    sweep_plan = plan_snapshot_sweep(
        snapshot_plan,
        dest_type=dest_type,
        dest_absent_before=dest_absent_before,
        source_cfg=src_cfg,
        mappings=list(mappings or []),
        pk_sources=list(pk_source_cols),
        delete_mode=str(getattr(contract, "delete_mode", "") or "") if contract else "",
    )
    snapshot_census = SnapshotKeyCensus(pk_source_cols, sweep_plan) if sweep_plan else None
    snapshot_sweep: dict[str, Any] | None = None
    try:
        with cdc_destination_hooks(destination, ddl_log):
            snapshot_resume = None
            if run_snapshot:
                with _cdc_span("cdc.snapshot", job_id=str(job_id or "")):
                    for change in cdc.snapshot():
                        if change.resume_token is not None:
                            snapshot_resume = change.resume_token
                        _apply_and_checkpoint(change, publish_resume=False)
                        if snapshot_census is not None:
                            snapshot_census.add(change)
                # The dump finished. This cursor is the handoff: every snapshot
                # row was applied, so a later poll may seek past it.
                if state.running_cursor:
                    from services.cdc_snapshot_mode import snapshot_dump_open

                    still_open = snapshot_dump_open(state.running_cursor)
                    set_watermark(
                        cursor_key,
                        state.running_cursor,
                        metadata={
                            "job_id": job_id,
                            "sync_mode": sync_mode,
                            "snapshot_complete": not still_open,
                            "snapshot_dump_open": still_open,
                        },
                    )
                if snapshot_resume is not None and hasattr(cdc, "ack"):
                    try:
                        cdc.ack(snapshot_resume)
                    except Exception as ack_exc:
                        logger.warning(
                            "CDC snapshot ack failed (at-least-once redelivery): %s",
                            ack_exc,
                        )
                # E3-006: the snapshot is the source image at the handoff; a key
                # the destination holds that it did not present was deleted
                # while no stream ran. Remove it before streaming resumes.
                from services.cdc_snapshot_mode import (
                    snapshot_dump_open as _dump_still_open,
                )

                if snapshot_census is not None and not _dump_still_open(
                    state.running_cursor
                ):
                    snapshot_sweep = snapshot_census.settle(
                        destination, mappings=mappings, pk_target_cols=pk_target_cols
                    )
                if snapshot_census is not None:
                    snapshot_census.close()
                    snapshot_census = None
                if snapshot_sweep is not None:
                    ddl_log.append(snapshot_sweep["finding"])

            # Query CDC (CdcEngine): one incremental pass when resuming. Log CDC adapters
            # continuously poll until idle so a single job drains the slot/binlog/CT stream.
            if run_stream:
                with _cdc_span("cdc.poll", job_id=str(job_id or "")):
                    if isinstance(cdc, CdcEngine):
                        if watermark is not None or not run_snapshot:
                            for change in cdc.poll():
                                _apply_and_checkpoint(change)
                    else:
                        outcome = _drain_log_reader(
                            cdc,
                            lambda change: _apply_and_checkpoint(change),
                            max_idle=max_idle_polls,
                            max_rounds=max_poll_rounds,
                            sleep_sec=txn_hold_sleep,
                        )
                        _raise_if_stream_behind(cdc, outcome)
                        # The source COUNT below can take long enough for another
                        # commit to land in the slot. Drain that change before the
                        # count is treated as the catch-up image.
                        if _log_capture_pending(cdc) is True:
                            outcome = _drain_log_reader(
                                cdc,
                                lambda change: _apply_and_checkpoint(change),
                                max_idle=max_idle_polls,
                                max_rounds=max_poll_rounds,
                                sleep_sec=txn_hold_sleep,
                            )
                            _raise_if_stream_behind(cdc, outcome)

        # A resume that already stepped past a row update completes with 0
        # events while the source cell differs. Upsert the current source
        # image for those keys. The binlog cursor is not moved.
        from services.cdc_resume_tokens import (
            is_durable_log_resume_token,
            unwrap_resume_token,
        )
        from services.cdc_value_digest import (
            CdcValueScanIncomplete,
            identity_rows_missing_on_dest,
            rows_absent_by_primary_key,
        )

        cursor_now = (
            state.running_cursor if state.running_cursor is not None else watermark
        )
        # Query CDC is not a log resume. Its watermark is a cursor value, which
        # ``is_durable_log_resume_token`` accepts as an opaque string, and the
        # repair below then upserted every row edited *outside* the poll window
        # with that cursor text stamped as ``_df_lsn``. Run 1 created the
        # destination without a bookkeeping column (a poll has no LSN), so run 2
        # failed "missing column _df_lsn" on MySQL and PostgreSQL. A row the
        # poll did not select is out-of-window drift (D188), reported by Gate-8,
        # not written by this run.
        if (
            not isinstance(cdc, CdcEngine)
            and is_durable_log_resume_token(cursor_now)
            and getattr(source, "kind", "") == "database"
        ):
            try:
                missing_image = identity_rows_missing_on_dest(
                    source_type=src_type,
                    source_cfg=src_cfg,
                    source_table=str(table_name or ""),
                    dest_type=dest_type,
                    dest_cfg=dest_cfg,
                    dest_table=str(dest_table or ""),
                    mappings=list(mappings or []),
                    dest_types=column_types if isinstance(column_types, dict) else None,
                )
            except CdcValueScanIncomplete as exc:
                logger.warning("CDC image repair skipped: %s", exc)
                missing_image = None
            if not missing_image:
                # A transformed column (timestamptz → datetime) is not an
                # identity fingerprint, so the scan above declines. Keys the
                # destination does not have are still unapplied inserts. The
                # slot may already sit past them; this upsert does not move it.
                pk = str(primary_key or "")
                if pk:
                    try:
                        missing_image = rows_absent_by_primary_key(
                            source_type=src_type,
                            source_cfg=src_cfg,
                            source_table=str(table_name or ""),
                            dest_type=dest_type,
                            dest_cfg=dest_cfg,
                            dest_table=str(dest_table or ""),
                            mappings=list(mappings or []),
                            primary_key=pk,
                        )
                    except CdcValueScanIncomplete as exc:
                        logger.warning("CDC key image repair skipped: %s", exc)
                        missing_image = None
            missing_image, null_key_held = _repairable_image(
                _without_open_quarantine(
                    state, list(missing_image or []), list(pk_source_cols or [])
                ),
                list(pk_source_cols or []),
            )
            if null_key_held:
                # Held out by the writer (no key addresses them), not drift.
                ddl_log.append(
                    f"CDC image repair left {null_key_held} source row(s) with a NULL "
                    "key alone: they cannot be written by key and stay held out"
                )
            if missing_image:
                token = unwrap_resume_token(cursor_now)
                if eos_active:
                    from services.cdc_drift_repair import (
                        CdcDriftRequiresFencedRepair,
                        _build_drift_evidence,
                    )

                    initially_flagged = list(missing_image)
                    pk_fields = [
                        field.strip()
                        for field in str(primary_key or "").split(",")
                        if field.strip()
                    ]
                    evidence = _build_drift_evidence(
                        cursor_key=cursor_key,
                        source_table=str(table_name or ""),
                        dest_table=str(dest_table or ""),
                        pk_fields=pk_fields,
                        committed_position=token,
                        rows=missing_image,
                        dest_type=str(dest_type or ""),
                    )
                    head_position = None
                    head_reader = getattr(cdc, "capture_head_position", None)
                    if callable(head_reader):
                        try:
                            head_position = head_reader()
                        except Exception:
                            head_position = None
                    head_position = str(head_position).strip() if head_position else None
                    reader_position_reader = getattr(
                        cdc, "capture_reader_position", None
                    )
                    try:
                        reader_position_before = (
                            reader_position_reader()
                            if callable(reader_position_reader)
                            else None
                        )
                    except Exception:
                        reader_position_before = None
                    reader_position_before = (
                        str(reader_position_before).strip()
                        if reader_position_before
                        else None
                    )
                    if head_position:
                        drain_outcome = _drain_log_reader(
                            cdc,
                            _apply_and_checkpoint,
                            max_idle=max_idle_polls,
                            max_rounds=max_poll_rounds,
                            sleep_sec=txn_hold_sleep,
                            stop_early=lambda: (
                                callable(reader_position_reader)
                                and (
                                    reader_position := reader_position_reader()
                                )
                                is not None
                                and (
                                    reader_position := str(reader_position).strip()
                                )
                                and lsn_family(reader_position)
                                == lsn_family(head_position)
                                and compare_lsn(reader_position, head_position) >= 0
                            ),
                        )
                    else:
                        drain_outcome = _drain_log_reader(
                            cdc,
                            _apply_and_checkpoint,
                            max_idle=max_idle_polls,
                            max_rounds=max_poll_rounds,
                            sleep_sec=txn_hold_sleep,
                        )
                    from services.cdc_catchup import CdcStreamBehind

                    stream_behind = False
                    try:
                        _raise_if_stream_behind(cdc, drain_outcome)
                    except CdcStreamBehind:
                        stream_behind = True
                    try:
                        reader_position = (
                            reader_position_reader()
                            if callable(reader_position_reader)
                            else None
                        )
                    except Exception:
                        reader_position = None
                    reader_position = (
                        str(reader_position).strip() if reader_position else None
                    )
                    if stream_behind:
                        logger.warning(
                            "CDC drift re-drain ended behind the capture head "
                            "cursor_key=%s head=%s reader=%s",
                            cursor_key,
                            head_position,
                            reader_position,
                        )
                    head_reached = bool(
                        head_position
                        and reader_position
                        and lsn_family(reader_position) == lsn_family(head_position)
                        and compare_lsn(reader_position, head_position) >= 0
                    )
                    post_drain_cursor = (
                        state.running_cursor
                        if state.running_cursor is not None
                        else cursor_now
                    )
                    post_drain_token = unwrap_resume_token(post_drain_cursor)

                    identity_rescan_complete = False
                    try:
                        rescanned_image = identity_rows_missing_on_dest(
                            source_type=src_type,
                            source_cfg=src_cfg,
                            source_table=str(table_name or ""),
                            dest_type=dest_type,
                            dest_cfg=dest_cfg,
                            dest_table=str(dest_table or ""),
                            mappings=list(mappings or []),
                            dest_types=column_types if isinstance(column_types, dict) else None,
                        )
                        identity_rescan_complete = rescanned_image is not None
                    except CdcValueScanIncomplete as exc:
                        logger.warning("CDC image repair skipped: %s", exc)
                        rescanned_image = None
                    rescan_complete = identity_rescan_complete
                    if not rescanned_image:
                        pk = str(primary_key or "")
                        if pk:
                            try:
                                rescanned_image = rows_absent_by_primary_key(
                                    source_type=src_type,
                                    source_cfg=src_cfg,
                                    source_table=str(table_name or ""),
                                    dest_type=dest_type,
                                    dest_cfg=dest_cfg,
                                    dest_table=str(dest_table or ""),
                                    mappings=list(mappings or []),
                                    primary_key=pk,
                                )
                                rescan_complete = rescanned_image is not None
                            except CdcValueScanIncomplete as exc:
                                logger.warning("CDC key image repair skipped: %s", exc)
                                rescanned_image = None
                                rescan_complete = False
                    flagged_ids = {
                        item["key_id"] for item in evidence.get("keys", [])
                    }
                    still_drifting = []
                    if rescan_complete:
                        for row in _repairable_image(
                            _without_open_quarantine(
                                state, list(rescanned_image or []), list(pk_source_cols or [])
                            ),
                            list(pk_source_cols or []),
                        )[0]:
                            row_evidence = _build_drift_evidence(
                                cursor_key=cursor_key,
                                source_table=str(table_name or ""),
                                dest_table=str(dest_table or ""),
                                pk_fields=pk_fields,
                                committed_position=post_drain_token,
                                rows=[row],
                            )
                            if any(
                                item["key_id"] in flagged_ids
                                for item in row_evidence.get("keys", [])
                            ):
                                still_drifting.append(row)
                        missing_image = still_drifting
                    else:
                        missing_image = initially_flagged
                    if missing_image:
                        evidence = _build_drift_evidence(
                            cursor_key=cursor_key,
                            source_table=str(table_name or ""),
                            dest_table=str(dest_table or ""),
                            pk_fields=pk_fields,
                            committed_position=post_drain_token,
                            rows=missing_image,
                            dest_type=str(dest_type or ""),
                        )
                        # A capture job behind the source log hides the change
                        # from both the reader and the head it is checked
                        # against, so it outranks the head comparisons below.
                        harvest_pending = _capture_harvest_pending_reason(cdc)
                        if not rescan_complete:
                            capture_pending_reason = "rescan_incomplete"
                        elif harvest_pending:
                            capture_pending_reason = harvest_pending
                        elif stream_behind:
                            capture_pending_reason = "stream_behind"
                        elif not head_position:
                            capture_pending_reason = "head_unavailable"
                        elif not head_reached:
                            capture_pending_reason = "head_not_reached"
                        else:
                            capture_pending_reason = None
                        evidence["capture_pending"] = bool(
                            stream_behind
                            or not head_reached
                            or capture_pending_reason
                            in ("harvest_unverified", "capture_agent_lagging")
                        )
                        evidence["capture_pending_reason"] = capture_pending_reason
                        evidence["capture_head_position"] = head_position
                        evidence["reader_position_before"] = reader_position_before
                        evidence["reader_position"] = reader_position
                    lease_resource = getattr(getattr(cdc, "_lease", None), "resource", "")
                    if lease_resource:
                        evidence["cdc_lease_resource"] = str(lease_resource)
                    if missing_image:
                        logger.warning(
                            "CDC image drift requires fenced repair table=%s count=%s key_ids=%s",
                            str(dest_table or ""),
                            len(missing_image),
                            [item["key_id"] for item in evidence["keys"]],
                        )
                        if added_columns:
                            # D344: say why — a source ADD COLUMN ... DEFAULT
                            # fills rows no change event will ever carry.
                            evidence["added_columns"] = list(added_columns)
                        raise CdcDriftRequiresFencedRepair(evidence)
                else:
                    attempted = len(missing_image)
                    written = 0
                    skipped = 0
                    for start in range(0, len(missing_image), 500):
                        apply_result: dict[str, int] = {}
                        _apply_and_checkpoint(
                            ChangeBatch(
                                updates=missing_image[start : start + 500],
                                resume_token=token,
                            ),
                            result_out=apply_result,
                        )
                        written += apply_result.get("written", 0)
                        skipped += apply_result.get("skipped", 0)
                    repair_status = "applied" if skipped == 0 else (
                        "partial" if written else "repair_not_applied"
                    )
                    state.image_repair = {
                        "attempted": attempted,
                        "written": written,
                        "skipped": skipped,
                        "status": repair_status,
                    }
                    if repair_status == "repair_not_applied":
                        ddl_log.append(
                            f"CDC image repair not applied for {attempted} row(s): "
                            "destination _df_lsn guard (repair_not_applied). "
                            "state convergence / reconciliation, not log replay"
                        )
                    else:
                        ddl_log.append(
                            f"CDC image repair {repair_status} for {written} of {attempted} row(s); "
                            f"{skipped} skipped. state convergence / reconciliation, not log replay"
                        )

        final_watermark = state.running_cursor if state.running_cursor is not None else watermark
        lag_fields = _cdc_lag_fields(cdc)
        if final_watermark is not None:
            set_watermark(
                cursor_key,
                final_watermark,
                metadata={"job_id": job_id, "sync_mode": sync_mode, **lag_fields},
            )

        summary = state.last_dest_summary or {}
        state.dest_before.stamp(summary, str(dest_table or table_name or ""))
        summary["cursor_key"] = cursor_key
        summary["cdc"] = {
            "inserts": state.inserts,
            "updates": state.updates,
            "deletes": state.deletes,
            "delete_events": state.delete_events,
            "watermark": final_watermark,
            "cursor_key": cursor_key,
            "quarantine_tombstones": True,
            "poll_rounds": max_poll_rounds,
            **lag_fields,
        }
        if getattr(state, "image_repair", None):
            summary["cdc"]["image_repair"] = state.image_repair
        _parked_tally(state).stamp(summary, cdc_meta=summary["cdc"])
        summary["cdc_lag_seconds"] = lag_fields.get("cdc_lag_seconds")
        summary["replication_lag_bytes"] = lag_fields.get("replication_lag_bytes")
        summary["cdc_heartbeat_at"] = lag_fields.get("cdc_heartbeat_at")
        summary["cdc_last_ddl_at"] = lag_fields.get("cdc_last_ddl_at")
        summary["cdc_plugin"] = lag_fields.get("cdc_plugin")
        summary["cdc_slot_name"] = lag_fields.get("cdc_slot_name")
        summary["cdc_publication_name"] = lag_fields.get("cdc_publication_name")
        if eos_active:
            summary["cdc_delivery"] = "exactly_once"
            summary["delivery_semantics"] = DELIVERY_SEMANTICS_EOS
            summary["exactly_once_algorithm"] = "dest_owned_watermark_txn"
            summary["exactly_once_protocol"] = PROTOCOL
            summary["exactly_once_active"] = True
            summary["exactly_once_claimed_platform"] = False
            summary["eos_dest_authoritative"] = True
        else:
            summary["cdc_delivery"] = lag_fields.get("cdc_delivery") or "at-least-once"
            summary.setdefault("delivery_semantics", DELIVERY_SEMANTICS_ALO)
        from services.cdc_named_eos import stamp_named_eos_on_summary

        summary = stamp_named_eos_on_summary(
            summary,
            source_type=src_type,
            dest_type=dest_type,
            sync_mode=sync_mode or "cdc",
            eos_operator_requested=eos_active,
        )
        summary["cdc_row_filter"] = lag_fields.get("cdc_row_filter")
        summary["cdc_lease_holder"] = lag_fields.get("cdc_lease_holder")
        summary["cdc_lease_resource"] = lag_fields.get("cdc_lease_resource")
        summary["cdc_lease_stale"] = lag_fields.get("cdc_lease_stale")
        summary["cdc_lease_backend"] = lag_fields.get("cdc_lease_backend")
        summary["cdc_lease_generation"] = lag_fields.get("cdc_lease_generation")
        for ha_key in (
            "source_ha_role",
            "source_ha_topology",
            "source_ha_enabled",
            "source_ha_group",
            "source_ha_replica",
            "source_ha_open_mode",
            "source_ha_message",
            "cdc_row_filter",
            "cdc_retention_status",
            "cdc_retention_resume",
            "cdc_retention_retained",
            "cdc_retention_message",
            "cdc_retention_dialect",
        ):
            if lag_fields.get(ha_key) is not None:
                summary[ha_key] = lag_fields.get(ha_key)
        summary["snapshot_mode"] = snapshot_mode.value
        if snapshot_sweep is not None:
            summary["snapshot_leftover"] = snapshot_sweep
            if snapshot_sweep.get("removed"):
                summary["snapshot_leftover_deleted"] = snapshot_sweep["removed"]
        stamp = snapshot_plan_stamp(snapshot_plan)
        if stamp:
            summary["snapshot_plan"] = stamp
        summary["watermark"] = final_watermark
        summary["checksum"] = state.last_checksum
        if isinstance(cdc, CdcEngine) and cursor_field:
            # A query-CDC poll selected ``cursor > watermark`` up to the
            # watermark it ends on. Gate-8 proves that window and reports a row
            # edited outside it as drift, as every incremental run does (D188).
            from services.incremental_drift import stamp_run_window

            stamp_run_window(
                summary,
                cursor=cursor_field,
                pk=cdc._keyset_tiebreak(),
                seed=watermark,
                seed_inclusive=False,
                high=final_watermark,
            )
            summary["cdc_poll_key_columns"] = list(pk_source_cols)
            # Review M4: a query poll reads ``cursor > watermark`` with no
            # commit-order bound, so a late commit can stay behind it.
            from services.commit_safe_routes import stamp_unwindowed_route

            stamp_unwindowed_route(summary, route="CDC poll (query-based capture)", incremental=True)
        _stamp_cdc_source_image(
            summary,
            src_type=src_type,
            src_cfg=src_cfg,
            schema=str(src_cfg.get("schema") or getattr(source, "schema", "") or ""),
            table_name=table_name,
            events=int(state.inserts or 0) + int(state.updates or 0) + int(state.deletes or 0),
        )
        if summary.get("source_row_count_source") != "cdc_source_image_count":
            # No live source-table image to count (log/stream source or COUNT
            # failed): the reader's own change population is the measured count.
            stamp_source_row_count(
                summary,
                reader_count=int(state.source_changes_read or 0),
                rows_written=int(state.rows_written or 0),
                source="cdc_reader_changes",
            )
        # COUNT(*) is slow enough for a commit to land after the drain proved
        # the slot was empty. Read that change before this job may complete.
        if run_stream and not isinstance(cdc, CdcEngine) and _log_capture_pending(cdc) is True:
            outcome = _drain_log_reader(
                cdc,
                lambda change: _apply_and_checkpoint(change),
                max_idle=max_idle_polls,
                max_rounds=max_poll_rounds,
                sleep_sec=txn_hold_sleep,
            )
            _raise_if_stream_behind(cdc, outcome)
            _stamp_cdc_source_image(
                summary,
                src_type=src_type,
                src_cfg=src_cfg,
                schema=str(src_cfg.get("schema") or getattr(source, "schema", "") or ""),
                table_name=table_name,
                events=int(state.inserts or 0) + int(state.updates or 0) + int(state.deletes or 0),
            )
            if _log_capture_pending(cdc) is True:
                _raise_if_stream_behind(cdc, "behind")
        if capture_downgrade:
            summary.update(capture_downgrade)
        _emit_cdc_cycle(
            job_id=job_id, workspace_id=workspace_id, src_type=src_type,
            dest_type=dest_type, inserts=state.inserts, updates=state.updates,
            deletes=state.deletes, lag_fields=lag_fields,
            delivery="exactly_once" if eos_active else (
                lag_fields.get("cdc_delivery") or "at-least-once"
            ),
            has_position=final_watermark is not None,
        )
        return state.rows_written, ddl_log, summary, headers
    except BaseException as exc:
        _emit_cdc_cycle(
            job_id=job_id, workspace_id=workspace_id, src_type=src_type,
            dest_type=dest_type, inserts=state.inserts, updates=state.updates,
            deletes=state.deletes, lag_fields=_cdc_lag_fields_or_empty(cdc),
            delivery="exactly_once" if eos_active else "at-least-once",
            has_position=state.running_cursor is not None, error=exc,
        )
        if dest_absent_before and _drop_created_table_left_empty(
            dest_type, dest_cfg, str(dest_table or ""), ddl_log
        ):
            # The job record must not claim rows stay on a table that is gone.
            try:
                exc.destination_table_dropped = str(dest_table or "")  # type: ignore[attr-defined]
            except Exception as stamp_exc:  # noqa: BLE001 - an immutable exception keeps its text
                logging.getLogger(__name__).debug("drop not stamped: %s", stamp_exc)
        raise
    finally:
        stamp_capture_identity(sys.exc_info()[1], cdc)
        if snapshot_census is not None:
            snapshot_census.close()
        if hasattr(cdc, "close"):
            try:
                cdc.close()
            except Exception as exc:
                logging.getLogger(__name__).debug(
                    "Exception suppressed: %s", exc, exc_info=exc
                )
