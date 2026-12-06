"""Shared state of one ``_stream_database_transfer_impl`` run.

The streaming loop is split into phase functions (``stream_db_*``) that used to
be closures over the streaming function's locals. The locals they shared now live
on these dataclasses, grouped by lifetime, so each phase takes ``run`` explicitly
instead of capturing it. A field holds ``None`` until the streaming function
binds it as the run progresses.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass
class RunConfig:
    """Resolved plan of one database->database run: endpoints, mapping, schema, cursor plan."""

    source: Any = None
    destination: Any = None
    job_id: Any = None
    limit: Any = None
    chunk_size: Any = None
    phase_profile: Any = None
    src_type: Any = None
    src_read_type: Any = None
    src_cfg: Any = None
    src_db: Any = None
    src_scan: Any = None
    sdk_source: Any = None
    initial_sdk_state: Any = None
    table: Any = None
    incremental: Any = None
    schema: Any = None
    columns: Any = None
    column_types: Any = None
    cursor_source_col: Any = None
    cursor_pk_source: Any = None
    watermark: Any = None
    keyset_col: Any = None
    keyset_order_cols: Any = None
    keyset_tiebreak: Any = None
    use_keyset: Any = None
    total_rows: Any = None
    bulk_export_iter: Any = None
    _scan_kw: Any = None
    _filtered_scan_reason: Any = None
    dest_cfg: Any = None
    dest_type: Any = None
    dest_table: Any = None
    dest_bind_dialect: Any = None
    effective_sync: Any = None
    mappings: Any = None
    target_cols: Any = None
    pk_target_cols: Any = None
    pk_source_cols: Any = None
    pk_audit_cols: Any = None
    digest_dest_types: Any = None
    stream_error_policy: Any = None
    client_cursor_bound: Any = None
    fk_orphan_guard: Any = None
    pin_ledger: Any = None
    shape_inputs: Any = None
    shape_runner: Any = None
    source_filter: Any = None
    validation_mode: Any = None
    _tie_dedupe: Any = None
    #: Commit-safe window of this run (services.commit_safe_window) and what
    #: it implies: the stored route watermark, the cursor value up to which
    #: rows are re-reads, and the source column a re-read row is recognised by.
    commit_window: Any = None
    route_watermark: Any = None
    replay_through: Any = ""
    replay_identity: Any = ""
    #: The whole key a re-read row is matched on, and whether it is proven unique.
    replay_key: Any = ()
    replay_key_complete: bool = False
    #: The route's watermark record key: consecutive boundary hold-backs are counted there (D335).
    boundary_route_key: Any = ""
    #: ``(every, due this run, counter to store)`` of the periodic key census.
    census_plan: Any = None
    text_cursor_judged: bool = False
    #: Record of the text cursor's last every-row shape confirmation.
    text_shape_check: Any = None
    text_shape_check_changed: bool = False
    #: The route's quarantined keys: as stored, and with this run's added.
    route_quarantine_previous: Any = None
    #: ``boundary_columns`` of the stored watermark record (MED-B).
    route_boundary_columns: Any = None
    route_watermark_metadata: Any = None  # the stored mark's whole metadata, before this run
    route_quarantine: Any = None
    backfill_new_fields: Any = None
    batch_quality_enabled: Any = None
    drift_detector: Any = None
    fingerprint_dest_types: Any = None
    max_workers: Any = None
    pk_source_col: Any = None
    replay_safety: Any = None
    retry: Any = None
    route_drift_detectors: Any = None
    row_apply_plan: Any = None
    skip_preflight: Any = None
    source_schema_catalog: Any = None
    workspace_id: Any = None
    write_mode: Any = None
    chunks: Any = None
    _schema_absorb_lock: Any = None
    #: Source fields declared omitted; omits leave ``mappings`` before the read.
    omitted_sources: Any = frozenset()
    #: This table's own destination columns and whether it existed before the
    #: run (multi-table runs read each); ``None`` defers to the run's stamp.
    dest_live_columns: Any = None
    dest_existed: Any = None
    #: A multi-table run's per-table verdict when the table took a server copy.
    coverage_record: Any = None
    ddl_log: Any = None
    #: Why a resume starts over instead of at its checkpoint (F1), for the log.
    resume_note: str = ""
    _RECONCILE_SAMPLE_CAP: Any = None
    # The run's uniform random Gate-8 draw (services.gate8_uniform_sample.new_draw).
    _RECONCILE_SAMPLE_DRAW: Any = None
    resume_write_complete: bool = False


@dataclass
class ReadCursors:
    """Paging position: where the next source page starts and what the committed prefix is."""

    fetch_cursor: Any = None
    fetch_from_seed: Any = None
    fetch_offset: Any = None
    keyset_after: Any = None
    keyset_run_seed: Any = None
    kafka_cursor: Any = None
    #: Read position after each prepared, not yet applied page (D286 review).
    kafka_page_cursors: dict = field(default_factory=dict)
    # The last applied page after which no recipe step held a row (F1).
    resume_point_page: int | None = None
    ddb_cursor: Any = None
    ddb_total: Any = None
    es_search_after: Any = None
    qdrant_offset: Any = None
    redis_scan_state: Any = None
    _boundary_fps_state: Any = None


@dataclass
class RunTally:
    """Running totals, accumulators and held connections of the write side."""

    shape_divert_key_tuples: Any = None
    shape_diverted_total: Any = None
    dest_summary: Any = None
    ddl_state: Any = None
    inline_fingerprints_used: Any = None
    keyed_census_acc: Any = None
    keyed_write_witness: Any = None
    overwrite_keys_acc: Any = None
    pg_conn_state: Any = None
    sf_conn_state: Any = None
    rejected_total: Any = None
    route_backup_state: Any = None
    route_fp_acc: Any = None
    route_fp_cols: Any = None
    written: Any = None


@dataclass
class DbRunContext:
    """Everything the phases of one run share."""

    cfg: RunConfig = field(default_factory=RunConfig)
    cur: ReadCursors = field(default_factory=ReadCursors)
    tally: RunTally = field(default_factory=RunTally)
