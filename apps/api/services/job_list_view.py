"""Slim job documents for list endpoints — full detail stays on GET /jobs/{id}.

List payloads that include rejected_details / logs / mapping bodies / preflight
routinely exceed ~100KB on Railway and trip browser timeouts + false offline banners.
``mapping_proof.mapping_hash`` stays: the trust certificate reads it.
"""

from __future__ import annotations

from typing import Any

# Whitelist: only fields the Jobs list / Overview cards need.
_LIST_KEEP_KEYS = frozenset({
    "_id",
    "id",
    "job_id",
    "name",
    "status",
    "source_type",
    "source_name",
    "destination_type",
    "destination_database",
    "destination_collection",
    "records_processed",
    "total_rows",
    "rejected_rows",
    "coerced_null_rows",
    "progress_pct",
    "reconcile_pct",
    "progress_indeterminate",
    "phase",
    "message",
    "error",
    "error_code",
    "error_title",
    "failed_at_phase",
    "created_at",
    "updated_at",
    "started_at",
    "completed_at",
    "workspace_id",
    "sync_mode",
    "source_read_mode",
    "records_per_second",
    "chunk_current",
    "chunk_total",
    "chunk_size",
    "operation",
    "triggered_by",
    "created_by",
    "retry_of",
    "rerun_of",
    "parent_job_id",
    "last_sync_job_id",
    "cdc_lag_seconds",
    # Independent dest COUNT(*) ledger — small dict, required so Overview /
    # Jobs list never fall dest population back to records_processed.
    "row_accounting",
    "trust_score",
    # Join keys for Connectors "last used" — never the full transfer_request.
    "source_connector_id",
    "dest_connector_id",
    # A late "completed" write must not paint a canceled run green. The list
    # badge reads this flag when status and the operator's cancel disagree.
    "cancel_requested",
})


# Scalars the Jobs grid needs to classify a run's Gate-8 verdict with the same
# rules as the detail card (``classifyGate8Status``). Never the mismatch rows,
# sample rows or per-stream ledgers — those stay on GET /jobs/{id}.
_VERIFICATION_KEYS = frozenset({
    "passed",
    "message",
    "phase",
    "coverage",
    "checksum_scope",
    "assurance_level",
    "checksum_match",
    "preview",
    "post_write_pending",
    "unproven",
    "skipped_readback",
    "migration_proven",
    "verification_mode",
    "source_rows",
    "target_rows",
    "job_dest_count",
    "source_checksum",
    "source_checksum_provenance",
    "target_checksum",
})
_VERIFICATION_SAMPLE_KEYS = ("passed", "compared", "alignment", "identity_warning")


def verification_summary_for_list(job: dict[str, Any] | None) -> dict[str, Any] | None:
    """A bounded copy of the stored Gate-8 report, for the Jobs grid's Verification column.

    Read from the document the list query already returned: no extra lookup.
    ``None`` when the run recorded no verdict, so the grid can say so instead
    of guessing one.
    """
    recon = job.get("reconciliation") if job else None
    if not isinstance(recon, dict) or not recon:
        return None
    out: dict[str, Any] = {
        key: value
        for key, value in recon.items()
        if key in _VERIFICATION_KEYS and (value is None or isinstance(value, (bool, int, float, str)))
    }
    # The message is shipped whole: the classifier reads phrases anywhere in
    # it, so a cut message could classify differently from the detail card.
    identity = recon.get("identity")
    if isinstance(identity, dict) and isinstance(identity.get("proven"), bool):
        out["identity"] = {"proven": identity["proven"]}
    sample = recon.get("sample_compare")
    if isinstance(sample, dict):
        kept = {
            key: sample[key]
            for key in _VERIFICATION_SAMPLE_KEYS
            if isinstance(sample.get(key), (bool, int, float, str))
        }
        if kept:
            out["sample_compare"] = kept
    return out or None


def schedule_id_from_job(job: dict[str, Any] | None) -> str:
    """Schedule id for list rows. The list drops ``transfer_request``.

    Without this, Open Validate on a schedule-fired job that is still the
    list snapshot cannot name the schedule, and Studio keeps the route it
    already had.
    """
    if not job:
        return ""
    direct = str(job.get("schedule_id") or "").strip()
    if direct:
        return direct
    req = job.get("transfer_request")
    if not isinstance(req, dict):
        return ""
    top = str(req.get("schedule_id") or "").strip()
    if top:
        return top
    for key in ("source", "destination"):
        ep = req.get(key)
        if not isinstance(ep, dict):
            continue
        extra = ep.get("extra") if isinstance(ep.get("extra"), dict) else {}
        sid = str(extra.get("schedule_id") or ep.get("schedule_id") or "").strip()
        if sid:
            return sid
    return ""


def connector_ids_from_job(job: dict[str, Any] | None) -> tuple[str | None, str | None]:
    """Return source/dest saved-connector ids, recovering them from old job docs.

    Historic jobs stored the table name in ``source_name`` and stripped
    ``transfer_request`` from list payloads, so the Connectors page could not
    join 50 jobs to 11 profiles and showed every tile as Not used.
    """
    if not job:
        return None, None
    src = str(job.get("source_connector_id") or "").strip() or None
    dst = str(job.get("dest_connector_id") or "").strip() or None
    if src and dst:
        return src, dst
    req = job.get("transfer_request")
    if isinstance(req, dict):
        src_ep = req.get("source") if isinstance(req.get("source"), dict) else {}
        dst_ep = req.get("destination") if isinstance(req.get("destination"), dict) else {}
        src = src or str(src_ep.get("connector_id") or "").strip() or None
        dst = dst or str(dst_ep.get("connector_id") or "").strip() or None
    return src, dst


def _names_from_stream_rows(raw: list[Any] | None) -> list[str]:
    names: list[str] = []
    seen: set[str] = set()
    for item in raw or []:
        if not isinstance(item, dict):
            continue
        name = str(item.get("name") or item.get("stream") or "").strip()
        if not name or name in seen:
            continue
        seen.add(name)
        names.append(name)
    return names


def _stream_names_for_list(job: dict[str, Any]) -> list[str]:
    """Named streams, same precedence as the detail reader.

    Two measured health rows win. Until that list exists, the selected
    contracts on the request name the job. One stamped table must not hide
    the rest of the selection. The list still ships names only.
    """
    from services.batch_progress import selected_contract_names
    from src.transfer.job_failure import summary_streams

    summary = job.get("destination_summary")
    raw = summary_streams(summary) if isinstance(summary, dict) else None
    if raw is None:
        raw = summary_streams(job)
    names = _names_from_stream_rows(raw)
    if len(names) >= 2:
        return names
    request = job.get("transfer_request")
    contracts = request.get("stream_contracts") if isinstance(request, dict) else None
    selected = selected_contract_names(contracts if isinstance(contracts, list) else None)
    if len(selected) >= 2:
        return selected
    return names


def parity_stamp(job: dict[str, Any] | None) -> str:
    """The parity state's version and stored-summary time: changes whenever the verdict can.

    Verification after the write (Parity at Scale) ends without touching
    ``updated_at`` or the parity state, so its effective state and finish time
    are part of the stamp, as in ``parity_report.summary_stamp``: an open Jobs
    grid re-reads the verdict instead of keeping "Verification running".
    A job never verified after the write keeps exactly the stamp it had.
    """
    from services.parity_scale.verification import effective_block

    state = (job or {}).get("parity")
    stamp = ""
    if isinstance(state, dict) and state:
        summary = state.get("summary") if isinstance(state.get("summary"), dict) else {}
        stamp = f"{int(state.get('version') or 0)}:{summary.get('at') or ''}"
    block = effective_block(job)
    if block:
        stamp = f"{stamp}|{block.get('state') or ''}:{block.get('finished_at') or ''}"
    return stamp


# The list query drops heavy arrays. ``mapping_proof`` is not dropped whole:
# ``mapping_hash`` is what the trust certificate reads, and the pairs/mappings
# bodies are the heavy part.
JOB_LIST_EXCLUSIONS: tuple[str, ...] = (
    "rejected_details",
    "logs",
    "log_lines",
    "events",
    "chunks",
    "sample_rows",
    "preview_rows",
    "quarantine_rows",
    "quarantine_samples",
    "destination_summary.rejected_details",
    "destination_summary.sample_rows",
    "destination_summary.preview_rows",
    "source_summary.sample_rows",
    "reconciliation.mismatches",
    "reconciliation.sample_mismatches",
    "mapping_proof.pairs",
    "mapping_proof.mappings",
    "mapping_proof.columns",
    "mapping_proof.rows",
)


def job_list_mongo_projection() -> dict[str, int]:
    """The exclusion projection ``list_jobs`` sends to Mongo."""
    return {path: 0 for path in JOB_LIST_EXCLUSIONS}


def _delete_path(doc: dict[str, Any], path: str) -> None:
    parts = path.split(".")
    cursor: Any = doc
    for part in parts[:-1]:
        if not isinstance(cursor, dict):
            return
        cursor = cursor.get(part)
    if isinstance(cursor, dict):
        cursor.pop(parts[-1], None)


def apply_job_list_projection(doc: dict[str, Any] | None) -> dict[str, Any]:
    """The list document, matching the Mongo projection, with only ``mapping_hash`` kept."""
    import copy

    out = copy.deepcopy(doc or {})
    for path in JOB_LIST_EXCLUSIONS:
        _delete_path(out, path)
    proof = out.get("mapping_proof")
    if isinstance(proof, dict):
        mapping_hash = str(proof.get("mapping_hash") or "").strip()
        if mapping_hash:
            out["mapping_proof"] = {"mapping_hash": mapping_hash}
        else:
            out.pop("mapping_proof", None)
    return out


def slim_job_for_list(job: dict[str, Any] | None) -> dict[str, Any]:
    """Return a compact copy for list views — never ship quarantine samples here."""
    if not job:
        return {}
    out: dict[str, Any] = {}
    for key, value in job.items():
        if key in _LIST_KEEP_KEYS:
            out[key] = value
    src_id, dst_id = connector_ids_from_job(job)
    if src_id:
        out["source_connector_id"] = src_id
    if dst_id:
        out["dest_connector_id"] = dst_id
    schedule_id = schedule_id_from_job(job)
    if schedule_id:
        out["schedule_id"] = schedule_id
    # Names only. The list must not ship per-stream ledgers, and a job whose
    # stored source_name is the last table must still show the other tables.
    stream_names = _stream_names_for_list(job)
    if len(stream_names) >= 2:
        out["stream_names"] = stream_names
    verification = verification_summary_for_list(job)
    if verification:
        out["verification_summary"] = verification
    stamp = parity_stamp(job)
    if stamp:
        # Parity Studio decisions and re-reads do not touch updated_at: the
        # grid re-reads a row's verdict when this changes (review UI2 #2).
        out["parity_stamp"] = stamp
    # The detail card relabels a last-table digest on a multi-table run; the
    # grid needs the same flag to apply the same rule.
    summary = job.get("destination_summary")
    if isinstance(summary, dict) and summary.get("multi_stream") is True:
        out["multi_stream"] = True
        streams = summary.get("streams")
        if isinstance(streams, list):
            # The detail card relabels on destination_summary.streams; the grid
            # gets the same count, not the (differently sourced) stream names.
            out["stream_count"] = len(streams)
    # Preserve reject count if only nested under destination_summary.
    if "rejected_rows" not in out and isinstance(job.get("destination_summary"), dict):
        ds = job["destination_summary"]
        if "rejected_rows" in ds:
            out["rejected_rows"] = ds.get("rejected_rows")
        if "coerced_null_rows" in ds and "coerced_null_rows" not in out:
            out["coerced_null_rows"] = ds.get("coerced_null_rows")
    # A live job that has not written a progress update past the stall window
    # is surfaced as stalled — the pg→Mongo run that sat at 0 records for
    # ~49 minutes had no signal at all (QA hang report). The per-step watchdog
    # stamps stalled/stall_seconds/stall_step on the document itself (D10);
    # prefer those over the whole-job estimate when present.
    from services.job_status import job_stall_seconds

    stall = job_stall_seconds(job)
    persisted = int(job.get("stall_seconds") or 0)
    if job.get("stalled") or stall or persisted:
        out["stalled"] = True
        out["stall_seconds"] = max(int(stall), persisted)
        if job.get("stall_step"):
            out["stall_step"] = str(job.get("stall_step"))
    # Tiny checkpoint summary for Resume affordance (no row samples).
    cp = job.get("checkpoint")
    if isinstance(cp, dict):
        out["checkpoint"] = {
            k: cp.get(k)
            for k in ("chunk_index", "offset", "rows_processed", "phase", "status", "cursor_column")
            if k in cp
        }
    from services.job_trust import present_job_trust

    present_job_trust(out, job)
    return out
