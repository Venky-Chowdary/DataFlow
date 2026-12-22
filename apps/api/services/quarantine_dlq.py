"""Durable quarantine dead-letter queue — Mongo primary, JSONL fallback.

Jobs already persist ``rejected_details`` on the job document. This module
adds a workspace-scoped, replay-auditable DLQ so remediations survive job GC
and multi-instance deploys share the same remediation trail.

Replay closure (Dual Run's sibling)
-----------------------------------
Airbyte/Fivetran land a DLQ stream and leave the original sync's metrics
open forever. Kafka/Uber DLQ practice is: stable event identity, idempotent
upsert, mark merged only after side effects commit, never bulk-drain poison
pills. Module 9 already named ``retry_status``; this module is the kernel
that *uses* it.

    open_quarantine = durable_rejects − Gate-8-promoted remediations

``evaluate_replay_closure`` is Dual Run's ``evaluate_campaign`` for hold-outs:
cutover analogue is ``closed`` (open_count == 0), never ``migration_proven``.
The parent Gate-8 report is historical — remediations get their own child
keyed-upsert proof. Replay stays at-least-once upsert.
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from services.platform_config import data_dir
from services.value_serializer import json_default, json_loads_exact
from services.workspace_filter import WorkspaceFilter

logger = logging.getLogger(__name__)


# Every ``persist_rejected_rows(source=...)`` caller passes one of these code
# literals. Anything else (a future caller passing a table/file/object name)
# is logged as ``other`` so the event can never carry a customer identifier.
_QUARANTINE_SOURCES = frozenset(
    {
        "transfer",
        "transform",
        "cdc_batch",
        "file_stream_batch",
        "file_stream_batch_abort",
        "stream_batch",
        "stream_batch_abort",
        "buffered_checkpoint",
        "universal_engine",
    }
)


def _quarantine_source_kind(source: Any) -> str:
    value = str(source or "").strip().lower()
    return value if value in _QUARANTINE_SOURCES else "other"


def _quarantine_event(event: str, **fields: Any) -> None:
    from services.ops_events import emit_event

    emit_event(logger, event, outcome="succeeded", level=logging.INFO, **fields)

DLQ_PATH = data_dir() / "quarantine_dlq.jsonl"
_MONGO_COLL = "quarantine_dlq"
# Rotate JSONL before unbounded growth fills the disk (and then silently fails).
_DLQ_MAX_BYTES = 100 * 1024 * 1024  # 100 MiB


def load_dlq_event(line: str) -> dict[str, Any] | None:
    """One JSONL DLQ event. Numbers match ``json_loads_exact``.

    Invalid JSON or a non-object line is skipped — never invent an event.
    """
    try:
        ev = json_loads_exact(line)
    except (json.JSONDecodeError, ValueError, TypeError):
        return None
    return ev if isinstance(ev, dict) else None


class QuarantineDlqLostError(RuntimeError):
    """Rejected rows exist but durable DLQ persist failed — fail closed.

    Migration Assurance forbids completing a transfer as success/quarantine-ok
    when rejected rows cannot be recovered from the control-plane DLQ.
    """


def is_contract_skip_detail(detail: Any) -> bool:
    """True for SKIP_ROW / audit-skip rows — not replay-DLQ quarantine.

    Intentional contract skips must not enter ``{table}_df_quarantine`` or the
    control-plane replay queue. They remain in ``rejected_details`` for audit.
    """
    if not isinstance(detail, dict):
        return False
    if detail.get("quarantine_required") is False:
        return True
    if str(detail.get("disposition") or "").strip().lower() == "skipped":
        return True
    if str(detail.get("execution_policy") or "").strip().upper() == "SKIP_ROW":
        return True
    return False


def replay_quarantine_details(
    rejected_details: list[dict[str, Any]] | None,
) -> list[dict[str, Any]]:
    """Filter to rows that must be durable in the replay DLQ."""
    return [
        d
        for d in (rejected_details or [])
        if isinstance(d, dict) and not is_contract_skip_detail(d)
    ]


def persist_job_quarantine_outcome(dest_summary: dict[str, Any] | None) -> dict[str, Any]:
    """Evaluate whether quarantine durability is acceptable for terminal status."""
    summary = dest_summary or {}
    details = list(summary.get("rejected_details") or [])
    replay = replay_quarantine_details(details)
    skip_count = max(0, len(details) - len(replay))
    if not replay:
        return {
            "ok": True,
            "fail_closed": False,
            "rejected_count": 0,
            "skipped_contract_count": skip_count,
            "quarantine_durable": True,
            "note": (
                "No replay-quarantine rows — DLQ durability not required."
                if not details
                else (
                    f"{skip_count} SKIP_ROW/audit-skip row(s) only — "
                    "not DLQ replay; durability not required."
                )
            ),
        }
    durable = summary.get("quarantine_durable")
    ok = durable is True
    return {
        "ok": ok,
        "fail_closed": not ok,
        "rejected_count": len(replay),
        "skipped_contract_count": skip_count,
        "quarantine_durable": durable,
        "error": summary.get("quarantine_dlq_error"),
        "note": (
            "Control-plane DLQ durable."
            if ok
            else (
                "Rejected rows exist but control-plane DLQ is not durable — "
                "fail closed (Module 5). Replay would find nothing."
            )
        ),
    }


def assert_quarantine_durable_or_raise(dest_summary: dict[str, Any] | None) -> None:
    """Raise when rejected rows would be lost from the durable DLQ."""
    outcome = persist_job_quarantine_outcome(dest_summary)
    if outcome["ok"]:
        return
    err = (dest_summary or {}).get("quarantine_dlq_error") or outcome["note"]
    raise QuarantineDlqLostError(
        f"Quarantine DLQ not durable for {outcome['rejected_count']} rejected row(s): {err}"
    )


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _dlq_coll():
    from services.control_plane_store import mongo_collection

    return mongo_collection(_MONGO_COLL)


_JSONL_THREAD_LOCK = threading.Lock()


@contextmanager
def _jsonl_lock(target: Path):
    """One writer at a time on a DLQ JSONL file: appends, rotation and rewrites.

    A teardown rewriting the file while another tenant's event was appended
    lost that event (review 4 M2). ``flock`` on a sibling lock file covers the
    API, worker and scheduler processes on POSIX. Windows uses a one-byte
    ``msvcrt`` lock; the thread lock covers this process on every platform.
    """
    try:
        import fcntl
    except ImportError:  # Windows
        fcntl = None
    try:
        import msvcrt
    except ImportError:  # POSIX
        msvcrt = None

    target.parent.mkdir(parents=True, exist_ok=True)
    with _JSONL_THREAD_LOCK:
        with open(f"{target}.lock", "a+b") as lock:
            if fcntl is not None:
                fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
                unlock = lambda: fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
            elif msvcrt is not None:
                lock.seek(0, 2)
                if lock.tell() == 0:
                    lock.write(b"\0")
                    lock.flush()
                lock.seek(0)
                msvcrt.locking(lock.fileno(), msvcrt.LK_LOCK, 1)
                unlock = lambda: (lock.seek(0), msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1))
            else:
                raise RuntimeError("No cross-process file lock implementation is available")
            try:
                yield
            finally:
                unlock()


def append_dlq_event(
    *,
    job_id: str,
    action: str,
    rows: int = 0,
    child_job_id: str = "",
    workspace_id: str = "",
    details: dict[str, Any] | None = None,
    path: Path | None = None,
) -> dict[str, Any]:
    """Append a DLQ event. Prefer Mongo; fall back to JSONL. Never silently drops."""
    event = {
        "id": str(uuid.uuid4()),
        "ts": _now(),
        "job_id": job_id,
        "child_job_id": child_job_id or None,
        "action": action,
        "rows": int(rows or 0),
        "workspace_id": workspace_id or "",
        "details": details or {},
    }
    coll = _dlq_coll()
    if coll is not None and path is None:
        try:
            doc = dict(event)
            doc["_id"] = event["id"]
            coll.insert_one(doc)
            return event
        except Exception as exc:
            logger.warning("DLQ Mongo append failed, falling back to JSONL: %s", exc)

    target: Path = path or DLQ_PATH
    target.parent.mkdir(parents=True, exist_ok=True)
    with _jsonl_lock(target):
        return _append_jsonl_locked(target, event)


def _append_jsonl_locked(target: Path, event: dict[str, Any]) -> dict[str, Any]:
    try:
        if target.exists() and target.stat().st_size >= _DLQ_MAX_BYTES:
            stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            rotated = target.with_name(f"{target.stem}.{stamp}{target.suffix}")
            target.rename(rotated)
            logger.warning("DLQ JSONL rotated to %s (size cap %s bytes)", rotated, _DLQ_MAX_BYTES)
    except OSError as exc:
        logger.warning("DLQ rotation check failed: %s", exc)
    line = (json.dumps(event, default=json_default) + "\n").encode("utf-8")
    sync_parent = not target.exists()
    last_exc: Exception | None = None
    for attempt in range(2):
        try:
            with target.open("a+b") as fh:
                original_size = fh.seek(0, os.SEEK_END)
                try:
                    fh.write(line)
                    fh.flush()
                    os.fsync(fh.fileno())
                    if sync_parent and os.name == "posix":
                        directory = os.open(target.parent, os.O_RDONLY | os.O_DIRECTORY)
                        try:
                            os.fsync(directory)
                        finally:
                            os.close(directory)
                except OSError:
                    try:
                        fh.seek(original_size)
                        fh.truncate()
                        fh.flush()
                        os.fsync(fh.fileno())
                    except OSError as recovery_error:
                        raise RuntimeError("DLQ append recovery failed") from recovery_error
                    raise
            return event
        except OSError as exc:
            last_exc = exc
            logger.warning("DLQ append failed (attempt %s): %s", attempt + 1, exc)
            time.sleep(0.05 * (attempt + 1))
    if last_exc is None:
        raise RuntimeError("DLQ append failed but no exception was captured")
    raise last_exc


_DLQ_CHUNK_SIZE = 200


def persist_rejected_rows(
    *,
    job_id: str,
    rejected_details: list[dict[str, Any]] | None,
    workspace_id: str = "",
    source: str = "transfer",
    connector: str = "",
    pipeline_key: str = "",
    dest_table: str = "",
) -> dict[str, Any] | None:
    """Persist rejected/quarantined rows to the DLQ. Returns summary event or None.

    CDC passes its ``pipeline_key`` (cursor key) and ``dest_table`` so a later
    run's deletes can find these findings (`open_pipeline_quarantine_findings`).

    Module 9 / GA: normalize to quarantine row contract and fail closed without
    job_id. Chunk appends so row bodies are never silently truncated to 500.
    """
    from services.quarantine_row_contract import (
        QuarantineRowContractError,
        assert_quarantine_rows_contract,
        normalize_quarantine_rows,
    )

    raw = list(rejected_details or [])
    if not raw:
        return None
    skip_n = sum(1 for d in raw if is_contract_skip_detail(d))
    replay = replay_quarantine_details(raw)
    skips = [d for d in raw if isinstance(d, dict) and is_contract_skip_detail(d)]
    jid = str(job_id or "").strip()
    if not jid:
        raise QuarantineRowContractError(
            "persist_rejected_rows requires job_id — refuse undurable quarantine"
        )

    # SKIP_ROW audit is durable but never enters replay (action=skip_audit).
    skip_chunks_written = 0
    if skips:
        skip_chunks = [
            skips[i : i + _DLQ_CHUNK_SIZE]
            for i in range(0, len(skips), _DLQ_CHUNK_SIZE)
        ]
        for idx, chunk in enumerate(skip_chunks):
            append_dlq_event(
                job_id=jid,
                action="skip_audit",
                rows=len(chunk),
                workspace_id=workspace_id,
                details={
                    "source": source,
                    "rejected_details": chunk,
                    "chunk_index": idx,
                    "chunk_count": len(skip_chunks),
                    "total_skipped": len(skips),
                    "audit_only": True,
                },
            )
            skip_chunks_written += 1

    if not replay:
        _quarantine_event(
            "quarantine.rows.persisted", job_id=jid, workspace_id=workspace_id or None,
            source=_quarantine_source_kind(source), rows=0, chunks=0, skipped_contract=skip_n,
            skip_audit_chunks=skip_chunks_written,
        )
        return {
            "rows": 0,
            "chunks": 0,
            "skip_audit_chunks": skip_chunks_written,
            "quarantine_durable": True,
            "total_rejected": 0,
            "skipped_contract": skip_n,
            "note": (
                "Contract skip rows excluded from replay DLQ"
                + (f"; {skip_n} skip_audit event(s) durable" if skip_n else "")
            ),
        }
    rows = normalize_quarantine_rows(replay, job_id=jid, connector=connector)
    assert_quarantine_rows_contract(rows, require_job_id=True)
    chunk_size = _DLQ_CHUNK_SIZE
    chunks = [rows[i : i + chunk_size] for i in range(0, len(rows), chunk_size)]
    last_event: dict[str, Any] | None = None
    for idx, chunk in enumerate(chunks):
        last_event = append_dlq_event(
            job_id=jid,
            action="quarantine" if idx == 0 else "quarantine_chunk",
            rows=len(chunk),
            workspace_id=workspace_id,
            details={
                "source": source,
                "rejected_details": chunk,
                "chunk_index": idx,
                "chunk_count": len(chunks),
                "total_rejected": len(rows),
                "skipped_contract": skip_n,
                **({"pipeline_key": pipeline_key, "dest_table": dest_table} if pipeline_key else {}),
            },
        )
    out = {
        **(last_event or {}),
        "rows": len(rows),
        "chunks": len(chunks),
        "skip_audit_chunks": skip_chunks_written,
        "quarantine_durable": True,
        "total_rejected": len(rows),
        "skipped_contract": skip_n,
    }
    try:
        from services.lineage_telemetry import emit_quarantine, persist_event_on_job

        reasons: dict[str, int] = {}
        for row in rows:
            key = str(row.get("failure_reason") or row.get("reason") or "quarantine")[:80]
            reasons[key] = reasons.get(key, 0) + 1
        event = emit_quarantine(
            run_id=jid,
            job_id=jid,
            quarantine_count=len(rows),
            reasons=reasons,
        )
        persist_event_on_job(jid, event)
    except Exception:
        logger.debug("quarantine lineage emit skipped", exc_info=True)
    _quarantine_event(
        "quarantine.rows.persisted", job_id=jid, workspace_id=workspace_id or None,
        source=_quarantine_source_kind(source), rows=len(rows), chunks=len(chunks), skipped_contract=skip_n,
        skip_audit_chunks=skip_chunks_written,
    )
    return out


def _hashable_row_key(row: Any) -> Any:
    """A hashable dedupe key member for a rejected row of any shape.

    Scalars keep their value; records/lists serialize canonically (key order
    stable, exotic values through json_default) so the same row dedupes to the
    same key and an unhashable record can never crash a quarantine read.
    """
    if isinstance(row, (str, int, float, bool, type(None))):
        return row
    try:
        return json.dumps(row, sort_keys=True, default=json_default)
    except (TypeError, ValueError):
        return repr(row)


def finding_row_key(detail: Any) -> Any:
    """Which source row a finding belongs to — hashable, or None when unnamed.

    A transform divert carries its record in ``row`` (a dict) and its position
    in ``source_row_index``; a write reject carries the row number in ``row``.
    The position wins, so two diverted rows with identical records are two
    rows, and a record image is never hashed as a dict (QA MySQL-D4 500).
    """
    if not isinstance(detail, dict):
        return None
    index = detail.get("source_row_index")
    if index is not None and not isinstance(index, (dict, list)):
        return ("source_row", index)
    row = detail.get("row")
    if row is None:
        return None
    return ("row", _hashable_row_key(row))


def count_finding_rows(details: Any) -> int:
    """Distinct source rows the findings name (0 when none names a row)."""
    keys = {finding_row_key(d) for d in details or []}
    keys.discard(None)
    return len(keys)


def quarantine_row_ledger(
    details: Any,
    *,
    job_rejected_rows: Any = 0,
    details_total: Any = 0,
    rows_rolled_back: Any = 0,
) -> dict[str, int]:
    """Row ledger for GET /quarantine (D390).

    ``issue_count`` is cell findings. ``rejected_rows`` is distinct source
    rows. Writers store ``rejected_details_total`` as ``len(details)``, so two
    findings on one row used to read as two rejected rows and one
    unaccounted row. A job row count that is larger than the page, and is not
    that finding count, is a truncated sample and is kept.
    """
    page = list(details or [])
    issue_count = len(page)
    finding_rows = count_finding_rows(page)

    def _n(value: Any) -> int:
        try:
            return max(0, int(value or 0))
        except (TypeError, ValueError):
            return 0

    job_rows = _n(job_rejected_rows)
    total = _n(details_total)
    rolled = _n(rows_rolled_back)
    finding_count = {total, issue_count}
    if finding_rows:
        rejected_rows = finding_rows
        if job_rows > finding_rows and job_rows not in finding_count:
            rejected_rows = job_rows
    elif job_rows and job_rows not in finding_count:
        rejected_rows = job_rows
    else:
        rejected_rows = job_rows or total
    return {
        "rejected_rows": rejected_rows,
        "issue_count": issue_count,
        "finding_rows": finding_rows,
        "rows_unaccounted": max(0, rejected_rows - finding_rows - rolled),
    }


def quarantine_details_from_dlq(
    job_id: str,
    *,
    max_rows: int = 10000,
    include_skip_audit: bool = True,
) -> list[dict[str, Any]]:
    """Flatten durable DLQ quarantine (+ optional skip_audit) into Inspect rows.

    Job documents truncate ``rejected_details`` (~2000). Stream/engine persist
    full bodies here — Inspect must hydrate from DLQ when the job sample is
    incomplete, or quarantine overflow is invisible to operators.
    """
    jid = str(job_id or "").strip()
    if not jid:
        return []
    # Enough events for large chunked jobs (200 rows/chunk → 50 events = 10k).
    events = list_dlq_events(job_id=jid, limit=500)
    events.sort(
        key=lambda e: (
            str(e.get("ts") or ""),
            int((e.get("details") or {}).get("chunk_index") or 0),
        )
    )
    allowed = {"quarantine", "quarantine_chunk"}
    if include_skip_audit:
        allowed.add("skip_audit")
    # A CDC image a later change to the same key replaced (in this run) closes;
    # a finding persisted after that supersession is a new image and stays.
    superseded_at: dict[str, str] = {}
    for ev in events:
        if str(ev.get("action") or "") == "quarantine_superseded":
            for ident in (ev.get("details") or {}).get("identities") or []:
                superseded_at[str(ident)] = str(ev.get("ts") or "")
    out: list[dict[str, Any]] = []
    seen: set[tuple[Any, ...]] = set()
    for ev in events:
        if str(ev.get("action") or "") not in allowed:
            continue
        ev_ts = str(ev.get("ts") or "")
        chunk = (ev.get("details") or {}).get("rejected_details") or []
        for d in chunk:
            if not isinstance(d, dict):
                continue
            d = _unwire_quarantine_detail(d)
            closed_at = superseded_at.get(replay_row_identity(d)) if superseded_at else None
            if closed_at is not None and ev_ts <= closed_at:
                continue
            row = d.get("row")
            # The row is a record (dict/list), not a scalar — dedupe on its
            # canonical serialization; an unhashable member made every read
            # of a shape-divert quarantine crash with TypeError.
            # The record image is part of the identity: two distinct records
            # refused for the same reason in the same column (row numbers can
            # repeat across write units) are two findings, never one (E1-018).
            # A finding persisted twice carries the same image and still dedupes.
            image = d.get("source_values") or d.get("values")
            key = (
                _hashable_row_key(row),
                str(d.get("column") or ""),
                str(d.get("reason") or "")[:160],
                _hashable_row_key(image) if isinstance(image, dict) else "",
                _hashable_row_key(d.get("value")),
            )
            if key in seen:
                continue
            seen.add(key)
            out.append(d)
            if len(out) >= max_rows:
                return out
    return out


def _unwire_quarantine_detail(detail: dict[str, Any]) -> dict[str, Any]:
    """Restore real NULLs in a DLQ detail.

    The write path stores cells with ``quarantine_cell_wire``, which encodes
    SQL NULL as the ``__DF_SQL_NULL__`` sentinel string. Read-back must not
    hand that text to operators or replay — replaying it verbatim wrote the
    literal sentinel into destinations (QA live job row ``{cc: \"__DF_SQL_NULL__\"}``).
    Re-encoding a real None reproduces the sentinel downstream, so writers
    still land NULL.
    """
    from services.value_serializer import SQL_NULL_SENTINEL, unescape_wire_text

    def _u(value: Any) -> Any:
        if isinstance(value, str) and value.strip() == SQL_NULL_SENTINEL:
            return None
        return unescape_wire_text(value)

    changed = dict(detail)
    row = changed.get("row")
    if isinstance(row, dict):
        changed["row"] = {k: _u(v) for k, v in row.items()}
    elif isinstance(row, list):
        changed["row"] = [_u(v) for v in row]
    for field in ("values", "source_values"):
        cells = changed.get(field)
        if isinstance(cells, dict):
            changed[field] = {k: _u(v) for k, v in cells.items()}
    if "value" in changed:
        changed["value"] = _u(changed["value"])
    return changed


def _dlq_workspace_filter(
    workspace_id: str | None, workspace_filter: WorkspaceFilter | None
) -> WorkspaceFilter:
    """The caller's tenant scope, else an exact workspace ("" / None = all)."""
    if workspace_filter is not None:
        return workspace_filter
    ws = (workspace_id or "").strip()
    return WorkspaceFilter.only(ws) if ws else WorkspaceFilter.everything()


def _dlq_query(
    *,
    job_id: str | None = None,
    workspace_id: str | None = None,
    workspace_filter: WorkspaceFilter | None = None,
) -> dict[str, Any]:
    """Mongo filter for DLQ reads. Workspace is exact — unscoped rows stay out."""
    query: dict[str, Any] = dict(
        _dlq_workspace_filter(workspace_id, workspace_filter).mongo_query()
    )
    if job_id:
        query["job_id"] = job_id
    return query


def _event_in_dlq_scope(
    ev: dict[str, Any],
    *,
    job_id: str | None = None,
    workspace_id: str | None = None,
    workspace_filter: WorkspaceFilter | None = None,
) -> bool:
    if job_id and ev.get("job_id") != job_id:
        return False
    return _dlq_workspace_filter(workspace_id, workspace_filter).matches(ev.get("workspace_id"))


def count_dlq_events(
    *,
    job_id: str | None = None,
    workspace_id: str | None = None,
    workspace_filter: WorkspaceFilter | None = None,
) -> int:
    """DLQ count — never the length of a paged ``list_dlq_events`` window.

    Overview used ``len(events)`` with ``limit=50``, so a 200-event queue read as
    "50 DLQ events". Count the store; the page remains a preview. When
    ``workspace_id`` is set this is that workspace's queue, not the platform.
    """
    coll = _dlq_coll()
    query = _dlq_query(job_id=job_id, workspace_id=workspace_id, workspace_filter=workspace_filter)
    if coll is not None:
        try:
            return int(coll.count_documents(query))
        except Exception:
            logger.debug("DLQ Mongo count failed", exc_info=True)

    path: Path = DLQ_PATH
    if not path.exists():
        return 0
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except Exception:
        return 0
    n = 0
    for line in lines:
        line = line.strip()
        if not line:
            continue
        ev = load_dlq_event(line)
        if ev is None:
            continue
        if not _event_in_dlq_scope(
            ev, job_id=job_id, workspace_id=workspace_id, workspace_filter=workspace_filter
        ):
            continue
        n += 1
    return n


def list_dlq_events(
    *,
    job_id: str | None = None,
    workspace_id: str | None = None,
    limit: int = 100,
    workspace_filter: WorkspaceFilter | None = None,
) -> list[dict[str, Any]]:
    coll = _dlq_coll()
    if coll is not None:
        try:
            query = _dlq_query(job_id=job_id, workspace_id=workspace_id, workspace_filter=workspace_filter)
            docs = list(coll.find(query).sort("ts", -1).limit(max(1, int(limit))))
            out: list[dict[str, Any]] = []
            for d in docs:
                row = dict(d)
                row.pop("_id", None)
                out.append(row)
            return out
        except Exception:
            logger.debug("DLQ Mongo list failed", exc_info=True)

    path: Path = DLQ_PATH
    if not path.exists():
        return []
    events: list[dict[str, Any]] = []
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except Exception:
        return []
    for line in reversed(lines):
        line = line.strip()
        if not line:
            continue
        ev = load_dlq_event(line)
        if ev is None:
            continue
        if not _event_in_dlq_scope(
            ev, job_id=job_id, workspace_id=workspace_id, workspace_filter=workspace_filter
        ):
            continue
        events.append(ev)
        if len(events) >= limit:
            break
    return events


def assign_unscoped_workspaces(
    workspace_for: Callable[[dict[str, Any]], str], *, apply: bool
) -> dict[str, int]:
    """Stamp legacy unscoped DLQ events with ``workspace_for(event)`` (D154 backfill).

    Scoped events are never touched; an event ``workspace_for`` cannot place
    ("") is skipped. The JSONL fallback is rewritten atomically, so run it in a
    maintenance window (appends are not locked against a rewrite).
    """
    unscoped = WorkspaceFilter.only("")
    counts = {"assigned": 0, "skipped": 0}

    def _place(ev: dict[str, Any]) -> str:
        ws = (workspace_for(ev) or "").strip()
        counts["assigned" if ws else "skipped"] += 1
        return ws

    coll = _dlq_coll()
    if coll is not None:
        for doc in list(coll.find(unscoped.mongo_query())):
            ws = _place(doc)
            if ws and apply:
                coll.update_one({"_id": doc["_id"]}, {"$set": {"workspace_id": ws}})
        return counts
    if not DLQ_PATH.exists():
        return counts
    # Under the append lock, with its own temp name (review 6): a backfill
    # rewrite must not drop an event appended meanwhile, nor share a temp file
    # with a teardown scrub.
    with _jsonl_lock(DLQ_PATH):
        out: list[str] = []
        changed = False
        for line in DLQ_PATH.read_text(encoding="utf-8").splitlines():
            ev = load_dlq_event(line) if line.strip() else None
            if ev is not None and unscoped.matches(ev.get("workspace_id")):
                ws = _place(ev)
                if ws:
                    ev["workspace_id"] = ws
                    line = json.dumps(ev, default=json_default)
                    changed = True
            out.append(line)
        if apply and changed:
            _atomic_rewrite(DLQ_PATH, out)
    return counts


def _atomic_rewrite(path: Path, lines: list[str]) -> None:
    """Replace ``path`` with ``lines`` through a temp file no other writer shares."""
    tmp = path.with_name(f"{path.name}.{uuid.uuid4().hex}.tmp")
    tmp.write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")
    tmp.replace(path)


# ---------------------------------------------------------------------------
# Replay closure — Module 9 retry_status as a Dual Run sibling.
# Honesty: closed ≠ parent Gate-8 rewrite, ≠ migration_proven.
# ---------------------------------------------------------------------------

VERDICT_VACUOUS = "vacuous"
VERDICT_OPEN = "open"
VERDICT_IN_PROGRESS = "in_progress"
VERDICT_DIVERGING = "diverging"
VERDICT_CLOSED = "closed"

_CLOSURE_NOTE = (
    "Quarantine remediations close hold-outs via keyed upsert + child Gate-8. "
    "closed is not migration_proven and does not rewrite the parent transfer's "
    "Gate-8 report. Delivery remains at-least-once upsert."
)
_REPLAY_HISTORY_KEEP = 10


def replay_row_identity(detail: dict[str, Any] | None) -> str:
    """Stable row identity for retry_status — never a broker offset.

    Replay upserts a *row*, so every cell finding that shares this identity
    closes together. Prefer a proven source PK (Uber/Kafka DLQ: event id).
    Fall back to the 1-based source row, then a compact values digest.
    """
    from services.quarantine_row_contract import normalize_quarantine_row

    row = normalize_quarantine_row(detail if isinstance(detail, dict) else {})
    pk = row.get("source_pk")
    # Column-name lists are not an event id — two ages would share pk:['id'].
    from services.quarantine_row_contract import _column_name_list

    if (
        row.get("source_pk_proven")
        and pk is not None
        and str(pk) != ""
        and _column_name_list(pk) is None
    ):
        return f"pk:{pk}"
    src_row = row.get("row")
    try:
        n = int(src_row)
    except (TypeError, ValueError):
        n = 0
    if n:
        return f"row:{n}"
    bag = row.get("source_values") if isinstance(row.get("source_values"), dict) else None
    if not bag:
        bag = row.get("values") if isinstance(row.get("values"), dict) else {}
    if isinstance(bag, dict) and bag:
        keys = ",".join(f"{k}={bag[k]!s}" for k in sorted(bag)[:8])
        return f"values:{keys[:160]}"
    col = str(row.get("column") or row.get("target") or "")
    reason = str(row.get("failure_reason") or row.get("reason") or "")[:80]
    return f"cell:{col}|{reason}"


def replay_finding_identity(detail: dict[str, Any] | None) -> str:
    """Identity of one column finding. Row identity stays shared for closure.

    Two findings on the same source row share ``replay_row_identity`` so a
    landed row promotes both. Snapshot, restore, and edit binding must not:
    keying those by the row alone copied the later column's rejected value
    onto the earlier column's ledger entry (DW-D490).
    """
    row = detail if isinstance(detail, dict) else {}
    col = str(row.get("column") or row.get("target") or "").strip()
    base = replay_row_identity(row)
    return f"{base}|{col}" if col else base


def is_open_retry_status(status: str | None) -> bool:
    from services.quarantine_row_contract import RETRY_OPEN_STATUSES

    return str(status or "open").strip().lower() in RETRY_OPEN_STATUSES


def _refuse_mask_without_raw(value: Any, *, column: str, stored: Any) -> None:
    """A mask with no stored raw cell cannot be written (D401).

    A mask posted over a real stored cell is an echo of the preview. The
    caller keeps the raw cell. A mask with nothing raw behind it is data
    the operator never typed, so the replay stops and the ledger stays open.
    """
    if not looks_like_stored_mask(value):
        return
    if stored is not None and not looks_like_stored_mask(stored):
        return
    raise MaskedQuarantineReplayError(
        "Quarantine replay refused: "
        f"{value!r} is a masked preview, not a value for {column}. "
        "The placeholder is not written. The ledger stays open."
    )


def _merge_unmasked_cells(current: dict[str, Any], edit_bag: dict[str, Any]) -> None:
    """Copy posted cells onto ``current``, dropping preview masks."""
    for key, value in edit_bag.items():
        if looks_like_stored_mask(value):
            _refuse_mask_without_raw(
                value,
                column=str(key),
                stored=current.get(key) if key in current else None,
            )
            continue
        current[key] = value


def merge_replay_record(base: dict[str, Any], edit: dict[str, Any]) -> dict[str, Any]:
    """The row a record-shaped replay would write.

    Real edits replace stored cells. A display mask does not. If the row
    that would be written still contains a mask, replay is refused.
    """
    merged = {str(k): v for k, v in (base or {}).items()}
    for key, value in (edit or {}).items():
        name = str(key)
        if name == "row":
            continue
        if looks_like_stored_mask(value):
            _refuse_mask_without_raw(
                value,
                column=name,
                stored=merged.get(name) if name in merged else None,
            )
            continue
        merged[name] = value
    if any(looks_like_stored_mask(cell) for cell in merged.values()):
        raise MaskedQuarantineReplayError(
            "Quarantine replay refused: the row that would be written still "
            "contains a masked preview. The ledger stays open."
        )
    return merged


def overlay_cell_edit(posted: dict[str, Any], durable: list[dict[str, Any]]) -> dict[str, Any]:
    """Apply a one-cell edit onto the stored full source row.

    The drawer posts ``{row, column, value}``. Replaying that scrap alone
    is 1 of N mapped columns and used to be refused. The ledger already
    holds ``source_values`` / ``values`` for the original record.
    """
    import copy

    if not isinstance(posted, dict):
        return posted
    base = None
    posted_col = str(posted.get("column") or posted.get("target") or "").strip()
    if posted_col:
        want = replay_finding_identity(posted)
        for row in durable or []:
            if isinstance(row, dict) and replay_finding_identity(row) == want:
                base = row
                break
    if base is None and not posted_col:
        ident = replay_row_identity(posted)
        for row in durable or []:
            if isinstance(row, dict) and replay_row_identity(row) == ident:
                base = row
                break
    if base is None and not posted_col:
        try:
            want_row = int(posted.get("row") or 0)
        except (TypeError, ValueError):
            want_row = 0
        if want_row:
            for row in durable or []:
                if isinstance(row, dict) and int(row.get("row") or 0) == want_row:
                    base = row
                    break
    if base is None:
        base = _finding_for_posted_pk(posted, durable)
        if (
            base is not None
            and posted_col
            and str(base.get("column") or base.get("target") or "").strip() not in {"", posted_col}
        ):
            base = _finding_for_posted_pk_and_column(posted, durable, posted_col)
    if base is None:
        return posted
    _refuse_conflicting_cell_edit(posted, base)
    merged = copy.deepcopy(base)
    for bag_name in ("values", "source_values"):
        edit_bag = posted.get(bag_name)
        if isinstance(edit_bag, dict):
            current = merged.get(bag_name)
            if not isinstance(current, dict):
                current = {}
                merged[bag_name] = current
            # A display mask echoed from the preview is not an edit. Writing
            # it replaced BAD_QTY with BA***TY and then closed the ledger (D401).
            _merge_unmasked_cells(current, edit_bag)
    # D294: the replay builds the row from ``source_values`` (else ``values``)
    # and puts the finding's ``value`` on top, so an edited cell must reach all
    # of them. A flat edit ``{row: 3, id: 3, qty: '30'}`` carries its cells at
    # the top level; only names that are columns of the stored row, and not
    # fields of the finding itself, are cells. A bag the client echoed back
    # unchanged edits nothing.
    _apply_cell_edits(merged, _edited_cells(posted, base))
    col = str(posted.get("column") or posted.get("target") or "").strip()
    if col and "value" in posted and (
        col != str(base.get("column") or "") or posted["value"] != base.get("value")
    ):
        if looks_like_stored_mask(posted.get("value")):
            raise MaskedQuarantineReplayError(
                "Quarantine replay refused: "
                f"{posted.get('value')!r} is a masked preview, not a value for {col}. "
                "The placeholder is not written. The ledger stays open."
            )
        merged["column"] = col
        merged["value"] = posted["value"]
        for bag_name in ("values", "source_values", "target_values"):
            bag = merged.get(bag_name)
            if isinstance(bag, dict):
                bag[col] = posted["value"]
    if detail_has_masked_cell(merged):
        raise MaskedQuarantineReplayError(
            "Quarantine replay refused: the row that would be written still "
            "contains a masked preview. The ledger stays open."
        )
    return merged


def _edited_cells(posted: dict[str, Any], base: dict[str, Any]) -> dict[str, Any]:
    """Cells the edit changes relative to the stored finding ``base``."""
    edits: dict[str, Any] = {}
    columns: set[str] = set()
    for bag_name in ("values", "source_values", "target_values"):
        stored = base.get(bag_name)
        if isinstance(stored, dict):
            columns.update(str(k) for k in stored)
        edit_bag = posted.get(bag_name)
        if bag_name == "target_values" or not isinstance(edit_bag, dict):
            continue
        stored = stored if isinstance(stored, dict) else {}
        for key, value in edit_bag.items():
            if looks_like_stored_mask(value):
                # Echo of the preview mask. The stored raw cell stays.
                _refuse_mask_without_raw(value, column=str(key), stored=stored.get(key))
                continue
            if key not in stored or stored[key] != value:
                edits[key] = value
    for key, value in posted.items():
        if key in columns and key not in base:
            if looks_like_stored_mask(value):
                # A flat row copied from the masked preview (D294 AC-1 shape)
                # echoes 'BA***TY'. Like a bag echo, the stored raw cell stays.
                raw = next(
                    (b[key] for b in (base.get("source_values"), base.get("values"))
                     if isinstance(b, dict) and key in b),
                    None,
                )
                _refuse_mask_without_raw(value, column=str(key), stored=raw)
                continue
            edits[key] = value
    return edits


def _apply_cell_edits(merged: dict[str, Any], edits: dict[str, Any]) -> None:
    """Write each edited cell into every bag of the finding and its ``value``.

    An edit that reached only one bag, or left ``value`` holding the original
    cell, was replayed with the original bad value and quarantined again.
    """
    for bag_name in ("values", "source_values", "target_values"):
        bag = merged.get(bag_name)
        if isinstance(bag, dict):
            for key, value in edits.items():
                if key in bag:
                    bag[key] = value
    col = str(merged.get("column") or "")
    if col in edits and "value" in merged:
        merged["value"] = edits[col]


def _finding_for_posted_pk_and_column(
    posted: dict[str, Any], durable: list[dict[str, Any]], column: str
) -> dict[str, Any] | None:
    """PK match restricted to the posted finding's own column."""
    matched = _finding_for_posted_pk(posted, durable)
    if matched is None:
        return None
    pk_ident = replay_row_identity(matched)
    for row in durable or []:
        if not isinstance(row, dict):
            continue
        if replay_row_identity(row) != pk_ident:
            continue
        if str(row.get("column") or row.get("target") or "").strip() == column:
            return row
    return None


def _refuse_conflicting_cell_edit(posted: dict[str, Any], base: dict[str, Any]) -> None:
    """Refuse a payload that edits ``value`` and ``values[column]`` apart.

    An echoed finding often leaves the original ``value`` in place and edits
    only ``values[column]`` (D294). That stale echo is not a conflict. A
    conflict is both fields changed from the stored finding and disagreeing
    with each other — writing either one would guess.
    """
    col = str(posted.get("column") or base.get("column") or "").strip()
    if not col or "value" not in posted:
        return
    bag = posted.get("values") if isinstance(posted.get("values"), dict) else None
    if bag is None and isinstance(posted.get("source_values"), dict):
        bag = posted.get("source_values")
    if not isinstance(bag, dict) or col not in bag:
        return
    posted_value = posted.get("value")
    bag_value = bag.get(col)
    if str(posted_value) == str(bag_value):
        return
    stored_bag = base.get("source_values") if isinstance(base.get("source_values"), dict) else None
    if stored_bag is None and isinstance(base.get("values"), dict):
        stored_bag = base.get("values")
    stored_cell = (stored_bag or {}).get(col, base.get("value"))
    value_changed = str(posted_value) != str(base.get("value"))
    bag_changed = str(bag_value) != str(stored_cell)
    if value_changed and bag_changed:
        raise ConflictingQuarantineReplayError(
            "Quarantine replay refused: "
            f"column {col!r} has value {posted_value!r} but values[{col!r}] is {bag_value!r}. "
            "Edit one of them, or set both to the same cell. The ledger stays open."
        )


def _finding_for_posted_pk(
    posted: dict[str, Any], durable: list[dict[str, Any]]
) -> dict[str, Any] | None:
    """The stored finding whose key equals the edit's ``pk_value`` (D294).

    A quarantine-record edit ``{source_pk, pk_value, values}`` carries no row
    number, and its ``source_pk`` may name the key column instead of holding
    its value, so it matched no finding and was replayed as a bare scrap
    (several such edits then collapsed into one row).
    """
    pk = posted.get("pk_value")
    if isinstance(pk, dict):
        want = {str(k): str(v) for k, v in pk.items()}
        scalar = next(iter(want.values())) if len(want) == 1 else None
    elif pk is not None and str(pk) != "":
        want, scalar = None, str(pk)
    else:
        return None
    if not want and scalar is None:
        return None
    for row in durable or []:
        if not isinstance(row, dict):
            continue
        stored = row.get("pk_value")
        if want and isinstance(stored, dict):
            if {str(k): str(v) for k, v in stored.items()} == want:
                return row
        elif scalar is not None and replay_row_identity(row) == f"pk:{scalar}":
            return row
    return None


def open_quarantine_details(
    details: list[dict[str, Any]] | None,
) -> list[dict[str, Any]]:
    """Findings still in the replay set. SKIP_ROW never enters this list."""
    replay = replay_quarantine_details(details)
    return [d for d in replay if is_open_retry_status(d.get("retry_status"))]


def snapshot_quarantine_cells(
    details: list[dict[str, Any]] | None,
) -> dict[str, dict[str, Any]]:
    """Deep copy of the source cells a replay is about to transform.

    A failed replay used to write the transformed image back over the ledger,
    so the next attempt saw ``1234.50`` instead of ``$1,234.50`` (R4-D04).
    """
    import copy

    snaps: dict[str, dict[str, Any]] = {}
    for detail in details or []:
        if not isinstance(detail, dict):
            continue
        ident = replay_finding_identity(detail)
        snaps[ident] = {
            "value": copy.deepcopy(detail.get("value")),
            "values": copy.deepcopy(detail.get("values"))
            if isinstance(detail.get("values"), dict)
            else None,
            "source_values": copy.deepcopy(detail.get("source_values"))
            if isinstance(detail.get("source_values"), dict)
            else None,
        }
    return snaps


def restore_replay_source_cells(
    findings: list[dict[str, Any]] | None,
    snaps: dict[str, dict[str, Any]] | None,
    attempt_rows: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Put the original cells back. The transformed try is ``replay_attempt``."""
    import copy

    attempts: dict[str, dict[str, Any]] = {}
    for row in attempt_rows or []:
        if not isinstance(row, dict):
            continue
        attempts[replay_finding_identity(row)] = {
            "value": copy.deepcopy(row.get("value")),
            "values": copy.deepcopy(row.get("values"))
            if isinstance(row.get("values"), dict)
            else None,
            "reason": row.get("reason") or row.get("failure_reason"),
        }
    out: list[dict[str, Any]] = []
    for row in findings or []:
        if not isinstance(row, dict):
            continue
        stamped = copy.deepcopy(row)
        snap = (snaps or {}).get(replay_finding_identity(stamped))
        if snap:
            stamped["value"] = snap.get("value")
            if snap.get("values") is not None:
                stamped["values"] = snap["values"]
            if snap.get("source_values") is not None:
                stamped["source_values"] = snap["source_values"]
        attempt = attempts.get(replay_finding_identity(stamped))
        if attempt is None:
            # A child reject that names no column belongs to the row.
            attempt = attempts.get(replay_row_identity(stamped))
        if attempt:
            stamped["replay_attempt"] = attempt
        out.append(stamped)
    return out


def stamp_replay_attempt(
    findings: list[dict[str, Any]] | None,
    *,
    child_rejected: list[dict[str, Any]] | None,
    gate8_passed: bool,
    child_job_id: str = "",
    attempted: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Apply Module 9 retry_status after one replay child.

    Merges onto the *full* durable set so a partial promote cannot claim
    ``closed`` while earlier findings are still open. Gate-8 failure promotes
    nothing — dest may have upserted (at-least-once) but the ledger stays open
    so the operator can replay idempotently. When Gate-8 passed, identities
    still in the child's rejected_details stay ``replay_failed``; the rest of
    the attempt set become ``promoted``. Rows not in this attempt are unchanged.
    """
    from services.quarantine_row_contract import normalize_quarantine_row

    full = [
        normalize_quarantine_row(d)
        for d in replay_quarantine_details(findings)
    ]
    attempt_rows = replay_quarantine_details(
        attempted if attempted is not None else open_quarantine_details(full)
    )
    attempt_ids = {replay_row_identity(d) for d in attempt_rows}
    if not gate8_passed:
        failed_ids = set(attempt_ids)
    else:
        failed_ids = {
            replay_row_identity(d)
            for d in replay_quarantine_details(child_rejected)
        }
    now = _now()
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for row in full:
        ident = replay_row_identity(row)
        seen.add(ident)
        if ident not in attempt_ids:
            out.append(row)
            continue
        stamped = dict(row)
        if ident in failed_ids:
            stamped["retry_status"] = "replay_failed"
        else:
            stamped["retry_status"] = "promoted"
            stamped["promoted_at"] = now
        if child_job_id:
            stamped["replay_child_job_id"] = child_job_id
        out.append(stamped)
    for row in attempt_rows:
        ident = replay_row_identity(row)
        if ident in seen:
            continue
        stamped = normalize_quarantine_row(row)
        stamped["retry_status"] = "replay_failed" if ident in failed_ids else "promoted"
        if stamped["retry_status"] == "promoted":
            stamped["promoted_at"] = now
        if child_job_id:
            stamped["replay_child_job_id"] = child_job_id
        out.append(stamped)
    return out


def evaluate_replay_closure(
    findings: list[dict[str, Any]] | None,
    *,
    last_replay: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Dual Run sibling: consecutive remediations until hold-outs hit zero.

    Verdicts
    --------
    vacuous     — no replay-quarantine rows (SKIP_ROW only / empty)
    open        — durable rejects, none promoted
    in_progress — some promoted, some still open
    diverging   — last replay Gate-8 failed or still rejected
    closed      — every durable reject is promoted (not migration_proven)
    """
    replay = replay_quarantine_details(findings)
    durable = len(replay)
    open_n = sum(1 for d in replay if is_open_retry_status(d.get("retry_status")))
    promoted_n = sum(
        1 for d in replay if str(d.get("retry_status") or "").lower() == "promoted"
    )
    failed_n = sum(
        1 for d in replay if str(d.get("retry_status") or "").lower() == "replay_failed"
    )
    last = last_replay if isinstance(last_replay, dict) else {}
    last_gate8 = last.get("gate8_passed")
    last_rejected = int(last.get("rejected") or 0) if last else 0

    if durable == 0:
        verdict = VERDICT_VACUOUS
        next_action = "No replay-quarantine rows — DLQ closure is not required."
    elif last and last_gate8 is False:
        verdict = VERDICT_DIVERGING
        next_action = (
            "Last Promote/Replay failed Gate-8 — fix the child proof, then "
            "replay remaining open rows (upsert is idempotent)."
        )
    elif last and last_rejected > 0 and open_n > 0:
        verdict = VERDICT_DIVERGING if promoted_n == 0 else VERDICT_IN_PROGRESS
        next_action = (
            f"{open_n} open finding(s) still rejected after replay — edit the "
            "bad cells, then Promote remaining (not a bulk drain)."
        )
    elif open_n == 0:
        verdict = VERDICT_CLOSED
        next_action = (
            "Quarantine ledger closed — remediations landed with child Gate-8. "
            "This is not a rewrite of the parent transfer's checksum."
        )
    elif promoted_n > 0:
        verdict = VERDICT_IN_PROGRESS
        next_action = (
            f"{promoted_n} promoted, {open_n} still open — Promote remaining "
            "open rows only."
        )
    else:
        verdict = VERDICT_OPEN
        next_action = (
            "Edit bad cells if needed, then Promote / Replay the stored "
            "quarantine payload (not a fresh source extract)."
        )

    return {
        "verdict": verdict,
        "open_count": open_n,
        "promoted_count": promoted_n,
        "failed_count": failed_n,
        "durable_count": durable,
        "next_action": next_action,
        "note": _CLOSURE_NOTE,
        "last_replay": last or None,
        "migration_proven": False,
    }


def record_replay(
    findings: list[dict[str, Any]] | None,
    *,
    child_rejected: list[dict[str, Any]] | None,
    gate8_passed: bool,
    child_job_id: str = "",
    rows_written: int = 0,
    rejected: int = 0,
    prior: dict[str, Any] | None = None,
    attempted: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Stamp retry_status, append one Dual-Run-style cycle, return compact closure."""
    stamped = stamp_replay_attempt(
        findings,
        child_rejected=child_rejected,
        gate8_passed=bool(gate8_passed),
        child_job_id=child_job_id,
        attempted=attempted,
    )
    compact = {
        "child_job_id": child_job_id,
        "checked_at": _now(),
        "gate8_passed": bool(gate8_passed),
        "rows_written": int(rows_written or 0),
        "rejected": int(rejected or 0),
        "promoted_identities": [
            replay_row_identity(d)
            for d in stamped
            if str(d.get("retry_status") or "") == "promoted"
        ],
        "failed_identities": [
            replay_row_identity(d)
            for d in stamped
            if str(d.get("retry_status") or "") == "replay_failed"
        ],
    }
    current = dict(prior or {})
    history = [e for e in list(current.get("history") or []) if isinstance(e, dict)]
    history.append({
        "child_job_id": compact["child_job_id"],
        "checked_at": compact["checked_at"],
        "gate8_passed": compact["gate8_passed"],
        "rows_written": compact["rows_written"],
        "rejected": compact["rejected"],
        "promoted_count": len(compact["promoted_identities"]),
        "failed_count": len(compact["failed_identities"]),
    })
    history = history[-_REPLAY_HISTORY_KEEP:]
    state = evaluate_replay_closure(stamped, last_replay=compact)
    _quarantine_event(
        "quarantine.replay.recorded",
        child_job_id=child_job_id or None,
        gate8_passed=bool(gate8_passed),
        rows_written=compact["rows_written"],
        rejected=compact["rejected"],
        promoted_count=len(compact["promoted_identities"]),
        failed_count=len(compact["failed_identities"]),
        closure_verdict=str(state.get("verdict") or "") or None,
        open_count=state.get("open_count"),
    )
    return {
        **state,
        "history": history,
        "updated_at": compact["checked_at"],
        "findings": stamped,
        "promoted_identities": compact["promoted_identities"],
        "failed_identities": compact["failed_identities"],
    }


def apply_replay_overlay(
    details: list[dict[str, Any]] | None,
    *,
    job_id: str = "",
    closure: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Re-apply durable replay_closure events onto findings (append-only DLQ).

    JSONL/Mongo events are the log; job-document ``retry_status`` is a cache.
    Overlay is last-write-wins per identity.
    """
    from services.quarantine_row_contract import normalize_quarantine_row

    rows = [
        normalize_quarantine_row(d)
        for d in (details or [])
        if isinstance(d, dict)
    ]
    status_by_id: dict[str, str] = {}
    if job_id:
        events = list_dlq_events(job_id=job_id, limit=500)
        overlays = [
            e for e in events
            if str(e.get("action") or "") == "replay_closure"
        ]
        overlays.sort(key=lambda e: str(e.get("ts") or ""))
        for ev in overlays:
            payload = ev.get("details") if isinstance(ev.get("details"), dict) else {}
            for ident in payload.get("promoted_identities") or []:
                status_by_id[str(ident)] = "promoted"
            for ident in payload.get("failed_identities") or []:
                status_by_id[str(ident)] = "replay_failed"
    stored = closure if isinstance(closure, dict) else {}
    for ident in stored.get("promoted_identities") or []:
        status_by_id[str(ident)] = "promoted"
    for ident in stored.get("failed_identities") or []:
        status_by_id[str(ident)] = "replay_failed"
    if not status_by_id:
        return rows
    out: list[dict[str, Any]] = []
    for row in rows:
        ident = replay_row_identity(row)
        if ident in status_by_id:
            stamped = dict(row)
            stamped["retry_status"] = status_by_id[ident]
            out.append(stamped)
        else:
            out.append(row)
    return out


def closure_with_promotion_outcome(
    compact: dict[str, Any],
    promote_meta: dict[str, Any] | None,
    *,
    job_id: str = "",
) -> dict[str, Any]:
    """A destination DLQ stamp that errored cannot leave the ledger ``closed``.

    Gate-8 proves the rows landed; ``_df_promoted_at`` on the destination
    quarantine table is the other half of the ledger. When that UPDATE failed
    (missing table, permissions) the two ledgers disagree, so the verdict is
    ``diverging`` with the error carried for the operator.
    """
    meta = promote_meta if isinstance(promote_meta, dict) else {}
    error = str(meta.get("error") or "").strip()
    if not error:
        return compact
    out = dict(compact)
    table = str(meta.get("table") or "the destination quarantine table")
    logger.warning(
        "Quarantine closure for job %s held at diverging: DLQ promote stamp on %s failed: %s",
        job_id or "?",
        table,
        error,
    )
    out["verdict"] = VERDICT_DIVERGING
    out["promotion_error"] = error[:300]
    out["next_action"] = (
        f"Replayed rows landed (child Gate-8 passed) but stamping them promoted in "
        f"{table} failed: {error[:200]}. The quarantine ledger is not closed — fix "
        "the destination quarantine table, then re-run Promote."
    )
    return out


def compact_replay_closure(closure: dict[str, Any] | None) -> dict[str, Any]:
    """Job-document payload — identities stay in the DLQ event, not Mongo bloat."""
    c = dict(closure or {})
    c.pop("findings", None)
    # Keep identities so GET can overlay when DLQ rotation dropped events.
    return {
        "verdict": c.get("verdict") or VERDICT_OPEN,
        "open_count": int(c.get("open_count") or 0),
        "promoted_count": int(c.get("promoted_count") or 0),
        "failed_count": int(c.get("failed_count") or 0),
        "durable_count": int(c.get("durable_count") or 0),
        "next_action": c.get("next_action") or "",
        "note": c.get("note") or _CLOSURE_NOTE,
        "last_replay": c.get("last_replay"),
        "history": list(c.get("history") or [])[-_REPLAY_HISTORY_KEEP:],
        "updated_at": c.get("updated_at") or _now(),
        "migration_proven": False,
        "promoted_identities": list(c.get("promoted_identities") or [])[:500],
        "failed_identities": list(c.get("failed_identities") or [])[:500],
    }


class MaskedQuarantineReplayError(ValueError):
    """Replay refused because the only stored cells are operator masks."""


class ConflictingQuarantineReplayError(ValueError):
    """Replay refused because ``value`` and ``values[column]`` disagree."""


def looks_like_stored_mask(value: Any) -> bool:
    """True for ``mask()`` output, which must never be written as a cell.

    Long tokens become ``head…tail`` (U+2026). Emails and short tokens gain a
    run of ``*``. A real source value is not rewritten into either shape.
    """
    if not isinstance(value, str) or not value:
        return False
    if "\u2026" in value:
        return True
    return "***" in value


def _detail_cells(detail: dict[str, Any]) -> list[Any]:
    cells: list[Any] = [detail.get("value")]
    for key in ("values", "source_values", "target_values"):
        blob = detail.get(key)
        if isinstance(blob, dict):
            cells.extend(blob.values())
    return cells


def detail_has_masked_cell(detail: dict[str, Any]) -> bool:
    return any(looks_like_stored_mask(cell) for cell in _detail_cells(detail))


def canonical_replay_details(job: dict[str, Any] | None) -> list[dict[str, Any]]:
    """Cells replay may write. The DLQ is canonical; the job document is masked.

    ``redact_destination_summary`` runs before the job is saved, so
    ``rejected_details`` on the job holds ``j***@***.com`` and ``__DF_S…LL__``.
    Writing those is silent corruption. The control-plane DLQ is persisted
    from the writer payload. When that copy is also masked, replay stops.
    """
    if not isinstance(job, dict):
        return []
    job_id = str(job.get("id") or job.get("job_id") or job.get("_id") or "").strip()
    dlq_rows = quarantine_details_from_dlq(job_id, include_skip_audit=False) if job_id else []
    closure = job_quarantine_closure(job)
    if dlq_rows and not any(detail_has_masked_cell(d) for d in dlq_rows):
        return apply_replay_overlay(dlq_rows, job_id=job_id, closure=closure)

    from services.quarantine_from_preflight import merge_job_quarantine

    job_rows = [
        d
        for d in merge_job_quarantine(job, hydrate_dlq=False)
        if isinstance(d, dict)
    ]
    if job_rows and not any(detail_has_masked_cell(d) for d in job_rows):
        return apply_replay_overlay(job_rows, job_id=job_id, closure=closure)
    if dlq_rows or job_rows:
        raise MaskedQuarantineReplayError(
            "Quarantine replay refused: the stored cells are masked previews "
            "(for example j***@***.com or __DF_S…LL__), not source values. "
            "Writing them would corrupt the destination. Re-run the transfer "
            "so the ledger keeps the original cells, then replay."
        )
    return []


def job_quarantine_closure(job: dict[str, Any] | None) -> dict[str, Any] | None:
    """Read the compact closure from the job document."""
    if not isinstance(job, dict):
        return None
    raw = job.get("quarantine_closure")
    if isinstance(raw, dict) and raw:
        return raw
    dest = job.get("destination_summary")
    if isinstance(dest, dict):
        stored = dest.get("quarantine_closure")
        if isinstance(stored, dict) and stored:
            return stored
    return None


def replay_parent_not_committed(job: dict[str, Any] | None) -> str | None:
    """Refuse replay unless the parent job committed its good rows (D133).

    Replay re-sends only the quarantined rows. A failed parent was rolled back
    (or left unproven), so replaying onto it built a table holding just the
    quarantined rows, reported "verified", and closed the ledger.
    """
    from services.job_status import is_completed

    j = job if isinstance(job, dict) else {}
    status = str(j.get("status") or "").strip().lower()
    if is_completed(status):
        return None
    jid = str(j.get("job_id") or j.get("_id") or "").strip()
    return (
        f"Job {jid or 'this job'} is {status or 'unknown'}: its good rows were not "
        "committed (a failed run is rolled back or left unproven), so replaying "
        "only its quarantined rows would build a partial table. Re-run the "
        "parent job first, then replay the quarantine of the run that completed."
    )


def quarantine_sample_incomplete(job: dict[str, Any] | None, details: list[dict[str, Any]]) -> str | None:
    """Refuse replay when the hydrated sample cannot reconstruct every open row.

    After remediations, compare to *open* count — never to the historical
    ``rejected_rows`` (that is the Full Append dest-Δ class of bug).
    """
    j = job if isinstance(job, dict) else {}
    dest = j.get("destination_summary") if isinstance(j.get("destination_summary"), dict) else {}
    truncated = bool(
        j.get("rejected_details_truncated")
        or (dest or {}).get("rejected_details_truncated")
    )
    try:
        total = int(
            j.get("rejected_details_total")
            or (dest or {}).get("rejected_details_total")
            or 0
        )
    except (TypeError, ValueError):
        total = 0
    if truncated and total > len(details):
        return (
            f"Quarantine sample is incomplete ({len(details)} of {total} rejects). "
            "Export the destination DLQ / full findings, or re-run so all rejects "
            "are persisted — partial replay would leave remaining rejects behind."
        )
    return None


REPLAY_DUPLICATE_KEYS_CODE = "REPLAY_DESTINATION_DUPLICATE_KEYS"


def replay_duplicate_keys_refusal(
    *,
    table: str,
    key_columns: list[str],
    samples: list[dict[str, Any]] | None = None,
    duplicate_keys: int = 0,
    engine_error: str = "",
) -> dict[str, Any]:
    """The typed 409 a keyed replay returns over a table that repeats its key (QA C2).

    A keyed replay merges on ``key_columns``; the merge needs a UNIQUE index the
    engine cannot build while the table already holds two rows for one key.
    The answer names those keys and the dedupe route instead of a raw 500.
    """
    keys = [str(c) for c in key_columns if c]
    shown = []
    for sample in samples or []:
        values = sample.get("values") if isinstance(sample, dict) else None
        if not isinstance(values, dict):
            continue
        label = ", ".join(str(values.get(k)) for k in keys) if keys else str(values)
        shown.append(f"{label}×{int(sample.get('count') or 2)}")
    key_label = " + ".join(keys) or "the replay key"
    found = f" ({', '.join(shown)})" if shown else ""
    count = int(duplicate_keys or len(shown) or 0)
    return {
        "code": REPLAY_DUPLICATE_KEYS_CODE,
        "message": (
            f"Replay merges on {key_label}, but destination table '{table}' already "
            f"holds {count or 'some'} key value(s) more than once{found}. "
            "A keyed replay cannot add the unique index it merges on over those rows."
        ),
        "table": table,
        "key_columns": keys,
        "duplicate_keys": shown,
        "duplicate_key_count": count,
        "next_action": (
            # Each route is followed in
            # tests/test_r14_c2_review2_keep_last_db_and_replay_bounds_e2e.py.
            "Dedupe the destination first: delete the extra copies of those "
            "keys (keep one row per key), or re-run the parent as "
            "full_refresh_overwrite from a source without the repeats (a file "
            "source can set in_file_dedupe=keep_last). Then replay the "
            "quarantine of the run that holds the row."
        ),
        "engine_error": engine_error[:300],
    }


def replay_destination_duplicate_keys(
    dest_cfg: dict[str, Any],
    *,
    dest_kind: str,
    table: str,
    key_columns: list[str],
) -> dict[str, Any] | None:
    """The 409 a keyed replay returns when its merge index cannot be built.

    Only an engine whose upsert fires on a UNIQUE index (PostgreSQL ON
    CONFLICT, MySQL/MariaDB ON DUPLICATE KEY — ``dest_upsert_needs_unique_index``)
    builds one; MERGE engines (Snowflake, SQL Server, Oracle, BigQuery,
    Databricks) key the write themselves and replay over repeated keys there.
    A key an existing unique constraint already covers cannot repeat. The
    count is the plan's own bounded probe (``probe_dest_duplicate_keys``); one
    that does not finish returns None and the writer's own failure is mapped
    by :func:`replay_unique_index_failure`.
    """
    from services.dest_dialect_facts import dest_upsert_needs_unique_index

    if not key_columns or not dest_upsert_needs_unique_index(dest_kind):
        return None
    from src.ai.copilot.tool_deadline import (
        bounded_step,
        deadline_scope,
        preflight_deadline_seconds,
    )
    import services.upsert_ddl_gate as gate

    # A REST replay opens no tool deadline, and bounded_step runs unbounded
    # outside one: the catalog read and the GROUP BY get the preflight budget.
    with deadline_scope(preflight_deadline_seconds()):
        covering = bounded_step(
            f"reading unique keys on destination {table}",
            lambda: gate.destination_unique_covering(dest_cfg, table, list(key_columns), dest_kind),
            seconds=gate.DEST_DUPLICATE_KEY_STEP_SECONDS,
            conn=dest_cfg,
            role="destination",
        )
        if not covering.timed_out and covering.error is None and covering.value is True:
            return None
        probe = gate.probe_dest_duplicate_keys(
            dest_cfg, table, list(key_columns), seconds=gate.DEST_DUPLICATE_KEY_STEP_SECONDS
        )
    if not probe.get("ran") or not int(probe.get("duplicate_keys") or 0):
        if not probe.get("ran"):
            logger.info("replay duplicate-key probe for %s: %s", table, probe.get("message"))
        return None
    return replay_duplicate_keys_refusal(
        table=table,
        key_columns=key_columns,
        samples=list(probe.get("samples") or []),
        duplicate_keys=int(probe.get("duplicate_keys") or 0),
    )


# The engine refusing to BUILD the merge index, not a row colliding on insert.
# Only the index engines build one (``dest_upsert_needs_unique_index``).
_UNIQUE_BUILD_FAILURE = ("could not create unique index",)  # PostgreSQL


def _unique_build_failed(text: str) -> bool:
    low = text.lower()
    if any(marker in low for marker in _UNIQUE_BUILD_FAILURE):
        return True
    # MySQL/MariaDB 1062 while adding the writer's own uidx_ index.
    return "duplicate entry" in low and "uidx_" in low


def replay_unique_index_failure(
    exc: BaseException,
    *,
    table: str,
    key_columns: list[str],
) -> dict[str, Any] | None:
    """Map an engine's unique-index / duplicate-key failure to the typed refusal."""
    text = str(exc or "")
    if not _unique_build_failed(text):
        return None
    import re

    # A value may itself hold ", " — only a one-column key names its value;
    # a composite key is named by its columns.
    samples: list[dict[str, Any]] = []
    if len(key_columns) == 1:
        match = re.search(r"Key \(([^)]*)\)=\((.*)\) is duplicated", text, re.S)
        entry = re.search(r"Duplicate entry '(.*)' for key", text, re.S)
        value = match.group(2) if match else (entry.group(1) if entry else None)
        if value is not None:
            samples.append({"values": {key_columns[0]: value}, "count": 2})
    return replay_duplicate_keys_refusal(
        table=table,
        key_columns=key_columns,
        samples=samples,
        engine_error=text.strip().splitlines()[0] if text.strip() else "",
    )


def delete_workspace_events(workspace_id: str, *, dry_run: bool = False) -> int:
    """Remove every DLQ / quarantine event of ``workspace_id`` (workspace teardown).

    Both stores: the Mongo collection and the JSONL fallback, which holds full
    row bodies. Matching is exact on the event's workspace — unscoped legacy
    rows and other workspaces' rows are never touched. Returns the count.
    """
    ws = (workspace_id or "").strip()
    if not ws:
        raise ValueError("a workspace is required")
    removed = 0
    coll = _dlq_coll()
    if coll is not None:
        query = {"workspace_id": ws}
        removed += int(coll.count_documents(query) if dry_run else coll.delete_many(query).deleted_count)
    # The live file and every rotated one (quarantine_dlq.<stamp>.jsonl) hold
    # full row bodies. The live file's lock is taken FIRST and held for the
    # whole scrub: rotation happens under it, so the glob cannot race a
    # rotation (review 6).
    with _jsonl_lock(DLQ_PATH):
        paths = [DLQ_PATH] + sorted(DLQ_PATH.parent.glob(f"{DLQ_PATH.stem}.*{DLQ_PATH.suffix}"))
        for path in paths:
            if not path.exists() or path.name.endswith((".tmp", ".lock")):
                continue
            kept: list[str] = []
            hit = 0
            for line in path.read_text(encoding="utf-8").splitlines():
                ev = load_dlq_event(line) if line.strip() else None
                if ev is not None and str(ev.get("workspace_id") or "") == ws:
                    hit += 1
                    continue
                kept.append(line)
            removed += hit
            if hit and not dry_run:
                _atomic_rewrite(path, kept)
    return removed


REPLAY_STALE_CDC_CODE = "REPLAY_STALE_CDC_IMAGE"
#: The destination already holds this key at the quarantined LSN or a newer one.
REASON_STALE_DEST_NEWER = "cdc_replay_stale_destination_newer"
#: A newer quarantined image of the same key is in this replay set.
REASON_SUPERSEDED_IN_LEDGER = "cdc_replay_superseded_in_ledger"
#: A later run deleted this key at or after the quarantined LSN (DLQ tombstone).
REASON_DELETED_AFTER = "deleted_after"
#: No tombstone covers this key, the destination has no row, and a later run of
#: the same pipeline applied deletes: it may have been deleted. Held open, not closed.
REASON_POSSIBLY_DELETED_AFTER = "possibly_deleted_after"
#: Reasons that close the finding; ``possibly_deleted_after`` stays open for the operator.
CLOSING_STALE_REASONS = frozenset(
    {REASON_STALE_DEST_NEWER, REASON_SUPERSEDED_IN_LEDGER, REASON_DELETED_AFTER}
)
CDC_KEY_DELETED_ACTION = "cdc_key_deleted"


def _detail_cdc_lsn(detail: dict[str, Any]) -> str:
    """The ``_df_lsn`` the CDC writer stamped on this quarantined image, or ''."""
    from connectors.lsn_guards import DF_LSN_COL

    for bag_name in ("values", "source_values"):
        bag = detail.get(bag_name)
        if isinstance(bag, dict):
            raw = bag.get(DF_LSN_COL)
            if raw is not None and str(raw).strip():
                return str(raw).strip()
    return ""


def _detail_key(detail: dict[str, Any], key_columns: list[str]) -> tuple[str, ...] | None:
    for bag_name in ("values", "source_values"):
        bag = detail.get(bag_name)
        if isinstance(bag, dict) and all(c in bag for c in key_columns):
            return tuple(str(bag[c]) for c in key_columns)
    return None


def partition_stale_cdc_replay(
    details: list[dict[str, Any]],
    *,
    key_columns: list[str],
    destination_lsns: Callable[[list[tuple[str, ...]]], dict[tuple[str, ...], Any]],
    tombstones: dict[str, str] | None = None,
    deleted_after_unproven: Callable[[str], bool] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Split replay findings into (replayable, stale) for CDC images.

    A quarantined CDC image carries the ``_df_lsn`` it was read at. Replay is a
    keyed upsert, so landing it over a destination row a later run already
    wrote at a newer position regresses that key (cross-run; same-run images
    are closed by ``cdc_transfer._supersede_rejected_images``). The test is
    the writer's own monotonic guard, ``lsn_is_newer``: equal or incomparable
    positions are refused, never invented newer. Findings without a stamped
    LSN (non-CDC routes) are untouched. ``destination_lsns`` maps key tuples
    to the destination ``_df_lsn``; a key it omits holds no row and replays.

    Deletes leave no destination row, so they are judged from history:
    ``tombstones`` maps replay identity to the newest ``cdc_key_deleted`` LSN
    (refused when it is at or past the image), and ``deleted_after_unproven``
    answers, for an absent key no tombstone covers, whether a later run of the
    pipeline applied deletes it did not record per key (refused, held open).
    """
    from connectors.lsn_guards import lsn_is_newer

    if not key_columns:
        return list(details), []
    cdc: list[tuple[dict[str, Any], tuple[str, ...], str]] = []
    keep: list[dict[str, Any]] = []
    for d in details:
        lsn = _detail_cdc_lsn(d) if isinstance(d, dict) else ""
        key = _detail_key(d, key_columns) if lsn else None
        if lsn and key is not None:
            cdc.append((d, key, lsn))
        else:
            keep.append(d)
    if not cdc:
        return keep, []
    newest: dict[tuple[str, ...], str] = {}
    for _d, key, lsn in cdc:
        if key not in newest or lsn_is_newer(lsn, newest[key]):
            newest[key] = lsn
    found = destination_lsns(sorted(newest))
    stale: list[dict[str, Any]] = []
    for d, key, lsn in cdc:
        dest_lsn = found.get(key)
        named = dict(zip(key_columns, key))
        present = dest_lsn is not None and str(dest_lsn).strip() != ""
        ident = replay_row_identity(d)
        tomb = (tombstones or {}).get(ident)
        if present and not lsn_is_newer(lsn, dest_lsn):
            reason = REASON_STALE_DEST_NEWER
        elif tomb and not lsn_is_newer(lsn, tomb):
            reason = REASON_DELETED_AFTER
        elif key not in found and not tomb and deleted_after_unproven and deleted_after_unproven(lsn):
            reason = REASON_POSSIBLY_DELETED_AFTER
        elif lsn != newest[key]:
            reason = REASON_SUPERSEDED_IN_LEDGER
        else:
            keep.append(d)
            continue
        stale.append({
            "identity": ident,
            "key": named,
            "reason": reason,
            "quarantined_lsn": lsn,
            "destination_lsn": "" if dest_lsn is None else str(dest_lsn),
            "newest_quarantined_lsn": newest[key],
            **({"deleted_lsn": tomb} if reason == REASON_DELETED_AFTER else {}),
        })
    return keep, stale


def read_destination_cdc_lsns(
    dest_cfg: dict[str, Any],
    *,
    dest_kind: str,
    schema: str,
    table: str,
    key_columns: list[str],
    keys: list[tuple[str, ...]],
) -> dict[tuple[str, ...], Any]:
    """``{key: _df_lsn}`` the destination holds for ``keys`` (absent = no row).

    Raises when the read cannot run: replay must not guess that a key is not
    newer on the destination.
    """
    import sqlalchemy as sa

    from connectors.lsn_guards import DF_LSN_COL
    from services.dest_precount import warehouse_sql_engine, warehouse_sql_table_ref

    out: dict[tuple[str, ...], Any] = {}
    if not keys or not key_columns:
        return out
    ref = warehouse_sql_table_ref(dest_kind, dest_cfg, schema, table)
    with warehouse_sql_engine(dest_kind, dest_cfg) as engine:
        quote = engine.dialect.identifier_preparer.quote
        cols = ", ".join(quote(c) for c in key_columns)
        with engine.connect() as conn:
            for start in range(0, len(keys), 200):
                chunk = keys[start : start + 200]
                params: dict[str, Any] = {}
                clauses = []
                for i, key in enumerate(chunk):
                    parts = []
                    for j, col in enumerate(key_columns):
                        params[f"k{i}_{j}"] = key[j]
                        parts.append(f"{quote(col)} = :k{i}_{j}")
                    clauses.append("(" + " AND ".join(parts) + ")")
                stmt = (
                    f"SELECT {cols}, {quote(DF_LSN_COL)} FROM {ref} "  # nosec B608 — quoted identifiers, bound values
                    f"WHERE {' OR '.join(clauses)}"
                )
                for row in conn.execute(sa.text(stmt), params):
                    out[tuple(str(v) for v in row[: len(key_columns)])] = row[len(key_columns)]
    return out


def replay_stale_cdc_refusal(table: str, stale: list[dict[str, Any]]) -> dict[str, Any]:
    """The typed 409 when every replayable finding is a stale CDC image."""
    return {
        "code": REPLAY_STALE_CDC_CODE,
        "message": (
            f"Replay refused: all {len(stale)} quarantined CDC image(s) are older than "
            f"what destination table '{table}' already holds for the same key. "
            "Upserting them would regress those keys to stale values."
        ),
        "table": table,
        "stale_refused": stale,
        "next_action": (
            "No replay is needed for these keys: a later CDC change already landed. "
            "Inspect the destination row; if it is wrong, fix the source and let CDC deliver it."
        ),
    }


def _pipeline_dlq_events(pipeline_key: str, dest_table: str, actions: set[str]) -> list[dict[str, Any]]:
    """Every DLQ event of ``actions`` tagged with this CDC pipeline and table.

    Raises when the store cannot be read: callers judge deletes from this
    history and must not read an outage as "no history".
    """
    out: list[dict[str, Any]] = []
    coll = _dlq_coll()
    if coll is not None:
        try:
            docs = coll.find({
                "action": {"$in": sorted(actions)},
                "details.pipeline_key": pipeline_key,
                "details.dest_table": dest_table,
            })
            out = [{k: v for k, v in dict(d).items() if k != "_id"} for d in docs]
        except Exception as exc:  # noqa: BLE001 — any Mongo failure falls back to JSONL
            logger.warning("DLQ Mongo pipeline scan failed, falling back to JSONL: %s", exc)
    if not DLQ_PATH.exists():
        return out
    # Events appended during a Mongo outage live only in JSONL; a recovered
    # Mongo must not hide them (a lost tombstone resurrects a deleted key).
    seen = {str(e.get("id") or "") for e in out} - {""}
    for line in DLQ_PATH.read_text(encoding="utf-8").splitlines():
        ev = load_dlq_event(line.strip()) if line.strip() else None
        if not ev or str(ev.get("action") or "") not in actions or str(ev.get("id") or "") in seen:
            continue
        det = ev.get("details") or {}
        if det.get("pipeline_key") == pipeline_key and det.get("dest_table") == dest_table:
            out.append(ev)
    return out


def open_pipeline_quarantine_findings(pipeline_key: str, dest_table: str) -> list[dict[str, Any]]:
    """Non-superseded quarantine findings any run of this pipeline persisted for ``dest_table``."""
    if not pipeline_key:
        return []
    events = _pipeline_dlq_events(pipeline_key, dest_table, {"quarantine", "quarantine_chunk"})
    out: list[dict[str, Any]] = []
    for jid in sorted({str(e.get("job_id") or "") for e in events} - {""}):
        out.extend(quarantine_details_from_dlq(jid, include_skip_audit=False))
    return out


def record_cdc_key_deletes(
    *, job_id: str, pipeline_key: str, dest_table: str, identities: list[str], lsn: str
) -> dict[str, Any]:
    """Durable tombstone for quarantined keys a CDC window deleted at ``lsn``."""
    return append_dlq_event(
        job_id=job_id,
        action=CDC_KEY_DELETED_ACTION,
        rows=len(identities),
        details={
            "pipeline_key": pipeline_key,
            "dest_table": dest_table,
            "identities": sorted(identities),
            "lsn": lsn,
        },
    )


def cdc_key_tombstones(pipeline_key: str, dest_table: str) -> dict[str, str]:
    """``{replay identity: newest delete LSN}`` recorded for this pipeline and table."""
    from connectors.lsn_guards import lsn_is_newer

    out: dict[str, str] = {}
    if not pipeline_key:
        return out
    for ev in _pipeline_dlq_events(pipeline_key, dest_table, {CDC_KEY_DELETED_ACTION}):
        det = ev.get("details") or {}
        lsn = str(det.get("lsn") or "").strip()
        for ident in det.get("identities") or []:
            prev = out.get(str(ident))
            if prev is None or lsn_is_newer(lsn, prev):
                out[str(ident)] = lsn
    return out


def job_quarantine_pipeline_tagged(job_id: str) -> bool:
    """Whether this job's quarantine was persisted with its pipeline tag."""
    # A CDC run also persists untagged copies through the generic path; one
    # tagged chunk proves the run recorded tombstones for its pipeline.
    return any(
        str(ev.get("action") or "") in {"quarantine", "quarantine_chunk"}
        and bool((ev.get("details") or {}).get("pipeline_key"))
        for ev in list_dlq_events(job_id=job_id, limit=500)
    )


def later_untracked_deletes(
    jobs: list[dict[str, Any]], *, parent_job_id: str, pipeline_key: str, parent_tagged: bool
) -> Callable[[str], bool]:
    """``f(lsn)``: did a later run of the pipeline apply deletes no tombstone covers?

    A run counts when it shares ``pipeline_key``, applied deletes, and its
    watermark is past ``lsn`` (or not comparable — never assume earlier). A run
    that tracked tombstones (``cdc.quarantine_tombstones``) covers the parent's
    findings only when the parent's quarantine carries the pipeline tag.
    """
    from connectors.lsn_guards import extract_cdc_lsn, lsn_is_newer

    marks: list[str] = []
    for job in jobs:
        jid = str(job.get("id") or job.get("_id") or job.get("job_id") or "")
        ds = job.get("destination_summary") or {}
        cdc = ds.get("cdc") or {}
        if jid == parent_job_id or str(ds.get("cursor_key") or cdc.get("cursor_key") or "") != pipeline_key:
            continue
        # ``deletes`` is rows affected: a delete of a quarantined key the
        # destination never held affects none, yet the source deleted it.
        if max(int(cdc.get("deletes") or 0), int(cdc.get("delete_events") or 0)) <= 0:
            continue
        if parent_tagged and cdc.get("quarantine_tombstones"):
            continue
        marks.append(str(extract_cdc_lsn(cdc.get("watermark")) or ""))

    def _check(lsn: str) -> bool:
        return any(not mark or not lsn_is_newer(lsn, mark) for mark in marks)

    return _check
