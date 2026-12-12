"""CDC exactly-once — dest-owned watermark transaction (Flink / Estuary).

Honesty
-------
Platform-wide CDC is not exactly-once. ``EXACTLY_ONCE_CLAIMED`` stays False.

When the operator leaves delivery on ``auto`` (the product default), an
eligible CDC route — primary key, durable LSN, transactional dest that
can commit apply and the watermark together — selects dest-owned
exactly-once. An ineligible route stays at-least-once and records why.
An explicit ``at_least_once`` pin is never upgraded. An explicit
``exactly_once`` on an ineligible route fails closed.

This is not Kafka transactional-id EOS and not XA across heterogeneous
sinks. It is dest-authoritative fenced materialization — Estuary Open
fence + remote-store-authoritative checkpoint, plus Flink idempotent
commit-on-restore, plus Debezium-class snapshot/stream LSN compare:

1. Open: dest watermark is SSOT. Job cursor ahead of dest is rewound
   (honoring job would skip uncommitted LSNs — silent loss). Job behind
   dest fast-forwards (redelivery is already_committed).
2. BEGIN dest transaction (SELECT … FOR UPDATE on the watermark row).
3. Fence: incoming lease generation must be ``>=`` dest ``fence_epoch``.
   A stolen-lease zombie cannot commit (Estuary Open fence, persisted
   in the apply transaction so the lease check cannot race).
4. Reduce: last op per PK in the batch wins (Estuary load-reduce-store).
5. Drop events with LSN ``<=`` dest-committed watermark.
6. Apply upserts/deletes with ``_df_lsn`` guards on the same connection.
7. UPSERT ``_df_cdc_eos_watermarks`` (LSN + fence + epoch + phase +
   apply checksum) in the same txn.
8. Shared-log multi-stream: N tables + one LSN in **one** dest BEGIN/COMMIT
   (Estuary multi-binding). Crash before COMMIT rolls back every stream;
   source is acked once after dest commit.
9. Snapshot→stream handoff is dest-owned: same LSN, dest phase=snapshot,
   incoming=streaming → phase-only update, no double-write.
10. Redelivery checksum: same LSN + different payload is refused
    (not a silent overwrite). Handoff skips this check. Conflict rows
    are quarantined — never dropped, never overwritten.
11. Open (Estuary): raise dest fence in a dest txn with **no data apply**,
    and return the dest-stored resume blob. Job store wipe cannot invent
    a cursor ahead of dest.
12. Dest-owned DDD-3 stream-wins: incremental snapshot READ cannot
    overwrite a dest row whose ``_df_lsn`` / watermark is already
    streaming at the same or newer LSN. Debezium does this in an
    in-memory Kafka buffer (lost on crash).
13. Bundle coordinator LSN cannot advance past a member that did not
    reach it (Estuary multi-binding checkpoint is all-or-nothing).
14. Dest load-reduce-store: SELECT dest rows for batch PKs **in the apply
    txn** (Estuary Load), merge incoming into dest documents (partial CDC
    updates keep dest columns), then Store. Estuary Load can be a separate
    pipelined phase; ours cannot race dest between Load and Store.
15. apply_seq is dest-monotonic (Iceberg-style sequence). Never write a
    lower seq than dest already committed.
16. Post-commit dest verify: re-read dest watermark after COMMIT. If dest
    does not show the LSN/seq/fence, refuse success so the source is not
    acked (stronger than Flink heuristic recoverAndCommit).
17. Dest-owned incremental-snapshot ``window_id``: a closed window is
    persisted on dest. Crash re-emit of the same Debezium DDD-3 window
    is ``window_closed_skip`` — Debezium's buffer is in-memory and lost.
18. Quarantine replay is dest-LSN gated. Dest already at or past the
    quarantined LSN refuses overwrite (checksum conflict is inspect-only).
19. Dest-owned snapshot ``signal_id`` + keyset ``last_pk``: a closed PK
    range is dest SSOT. Crash re-SELECT of the same signal with a **new**
    window_id cannot re-apply dest-closed keys. Debezium stores last_pk
    in connector offsets (job wipe re-snapshots). We never regress dest hi.
20. Dest Open injects dest ``signal_id`` + ``last_pk`` into the job resume
    and fast-forwards the incremental-snapshot signal store so the next
    chunk SELECT seeks past dest hi (Debezium last_pk is offset-only).
21. COMMIT dest. Persist job watermark and ack the source **after** verify.

Crash before dest COMMIT → dest rolls back; source not acked; retry.
Crash after dest COMMIT → dest watermark wins; redelivery is a no-op.

``EXACTLY_ONCE_CLAIMED`` (platform) stays False. Route-scoped
``exactly_once_active`` is the only honest green.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable

from connectors.lsn_guards import (
    DF_LSN_COL,
    compare_lsn,
    extract_cdc_commit_position,
    extract_cdc_lsn,
    lsn_family,
    lsn_sort_key,
)
from services.cdc_effectively_once import (
    DELIVERY_CLASS_AT_LEAST_ONCE,
    DELIVERY_CLASS_AT_MOST_ONCE,
    DELIVERY_CLASS_EXACTLY_ONCE,
    classify_sink_delivery,
)

# Platform-wide claim — never flip. Route opt-in is separate.
_logger = logging.getLogger(__name__)

PLATFORM_EXACTLY_ONCE_CLAIMED = False
ALGORITHM = "dest_owned_watermark_txn"
WATERMARK_TABLE = "_df_cdc_eos_watermarks"
# Oracle rejects an unquoted identifier that starts with "_" (ORA-00911), and
# quoting it would pin a lower-case name that the catalog inspector then has to
# be told about at every call site. Oracle destinations therefore host the same
# table under an Oracle-legal name.
WATERMARK_TABLE_ORACLE = "df_cdc_eos_watermarks"
DELIVERY_SEMANTICS_EOS = "exactly_once_dest_owned_watermark_txn"
DELIVERY_SEMANTICS_ALO = "at_least_once_idempotent_apply"
# Operator did not pin a guarantee. Eligible CDC resolves to dest-owned EOS.
DELIVERY_AUTO = "auto"
_AUTO_TOKENS = frozenset({"", "auto", "default"})
_ICEBERG_EOS_SINKS = frozenset(
    {"iceberg", "apache_iceberg", "iceberg_rest", "nessie"}
)
_ICEBERG_CATALOG_REQUIRED_NOTE = (
    "Iceberg exactly-once requires a catalog-backed destination "
    "(REST/Glue/SQL/Hive/Nessie); filesystem/warehouse-path Iceberg remains "
    "at-least-once."
)

# Destinations that can host a transactional watermark table in principle.
# Aliases stay listed so classify never invents a miss on catalog ids.
EOS_TRANSACTIONAL_DESTS = frozenset({
    "sqlite",
    "postgresql",
    "postgres",
    "mysql",
    "mariadb",
    "sqlserver",
    "mssql",
    "azure_sql",
    "azure_sql_database",
    "amazon_rds_sql_server",
    "oracle",
    "oracle_db",
    "oracle_autonomous_warehouse",
    "duckdb",
    "generic_sql",
    "snowflake",
})

# Destinations whose writer shares one dest transaction (native sqlite or SQLAlchemy).
EOS_TXN_WIRED_DESTS = frozenset({
    "sqlite",
    "postgresql",
    "postgres",
    "mysql",
    "mariadb",
    "sqlserver",
    "mssql",
    "azure_sql",
    "azure_sql_database",
    "amazon_rds_sql_server",
    "duckdb",
    "generic_sql",
    "oracle",
    "oracle_db",
    "oracle_autonomous_warehouse",
    "snowflake",
})

REASON_NOT_CDC = "exactly_once_requires_cdc_sync"
REASON_APPEND = "exactly_once_refuses_append_only"
REASON_NO_PK = "exactly_once_requires_primary_key"
REASON_DEST_NOT_TXN = "exactly_once_dest_not_transactional"
REASON_DEST_NOT_WIRED = "exactly_once_dest_txn_not_wired"
REASON_NO_LSN = "exactly_once_requires_durable_lsn"
REASON_CALLABLE = "exactly_once_refuses_callable_source"
REASON_AT_MOST = "at_most_once_not_offered"
REASON_STALE_FENCE = "exactly_once_stale_writer_fence"
REASON_CHECKSUM = "exactly_once_checksum_mismatch"
REASON_BUNDLE_LSN = "exactly_once_bundle_lsn_divergence"
REASON_UNVERIFIED = "exactly_once_dest_commit_unverified"
REASON_STALE_SEQ = "exactly_once_stale_apply_seq"
REASON_STALE_REPLAY = "exactly_once_quarantine_replay_stale_dest"
REASON_LSN_FAMILY = "exactly_once_ambiguous_lsn_family"
REASON_CONCURRENT_COMMIT = "exactly_once_concurrent_watermark_commit"
REASON_OK = "dest_owned_watermark_txn"
PROTOCOL = "dest_authoritative_keyset_bundle"


class ExactlyOnceRouteError(ValueError):
    """Fail-closed: operator asked for exactly-once on an ineligible route."""

    def __init__(
        self,
        message: str,
        *,
        reason: str = "",
        quarantine: list[dict[str, Any]] | None = None,
    ) -> None:
        super().__init__(message)
        self.reason = reason or "exactly_once_ineligible"
        self.quarantine = list(quarantine or [])


class EosCrash(RuntimeError):
    """Injected crash for chaos proofs — never used in production paths."""

    def __init__(self, phase: str) -> None:
        super().__init__(f"injected EOS crash at {phase}")
        self.phase = phase


@dataclass(frozen=True)
class EosEligibility:
    eligible: bool
    reason: str
    dest_type: str
    algorithm: str | None
    wired: bool
    notes: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "eligible": self.eligible,
            "reason": self.reason,
            "dest_type": self.dest_type,
            "algorithm": self.algorithm,
            "protocol": PROTOCOL,
            "wired": self.wired,
            "notes": list(self.notes),
            "platform_claimed": PLATFORM_EXACTLY_ONCE_CLAIMED,
        }


@dataclass
class EosWatermark:
    stream_key: str
    committed_lsn: str
    batch_id: str
    committed_at: str
    epoch: int = 1
    fence_epoch: int = 0
    prev_lsn: str | None = None
    phase: str = "streaming"


@dataclass
class EosApplyResult:
    status: str  # applied | already_committed | empty | handoff_phase
    rows_written: int = 0
    deleted: int = 0
    committed_lsn: str | None = None
    batch_id: str = ""
    epoch: int = 0
    delivery_semantics: str = DELIVERY_SEMANTICS_EOS
    already_committed: bool = False
    fence_epoch: int = 0
    dest_authoritative: bool = True
    protocol: str = PROTOCOL
    phase: str = "streaming"
    apply_checksum: str = ""
    apply_seq: int = 0
    window_id: str = ""
    snapshot_signal_id: str = ""
    window_hi_pk: str = ""

    def to_dest_summary(self) -> dict[str, Any]:
        return {
            "ok": True,
            "delivery_semantics": self.delivery_semantics,
            "cdc_delivery": "exactly_once",
            "exactly_once_algorithm": ALGORITHM,
            "exactly_once_protocol": self.protocol,
            "exactly_once_active": True,
            "exactly_once_claimed_platform": PLATFORM_EXACTLY_ONCE_CLAIMED,
            "eos_status": self.status,
            "eos_already_committed": self.already_committed,
            "eos_committed_lsn": self.committed_lsn,
            "eos_batch_id": self.batch_id,
            "eos_epoch": self.epoch,
            "eos_fence_epoch": self.fence_epoch,
            "eos_dest_authoritative": self.dest_authoritative,
            "eos_phase": self.phase,
            "eos_apply_checksum": self.apply_checksum,
            "eos_apply_seq": self.apply_seq,
            "eos_window_id": self.window_id,
            "eos_snapshot_signal_id": self.snapshot_signal_id,
            "eos_window_hi_pk": self.window_hi_pk,
            "rows_written": self.rows_written,
        }


@dataclass
class EosBundleResult:
    """N streams committed in one dest transaction (shared-log bundle)."""

    members: list[EosApplyResult] = field(default_factory=list)
    committed_lsn: str | None = None
    already_committed: bool = False
    rows_written: int = 0
    deleted: int = 0
    fence_epoch: int = 0
    protocol: str = PROTOCOL
    dest_authoritative: bool = True
    bundle_key: str = ""

    def to_dest_summary(self) -> dict[str, Any]:
        first = self.members[0] if self.members else None
        blob = (first.to_dest_summary() if first else EosApplyResult(status="empty").to_dest_summary())
        blob.update(
            {
                "eos_bundle": True,
                "eos_bundle_streams": len(self.members),
                "eos_committed_lsn": self.committed_lsn,
                "eos_already_committed": self.already_committed,
                "eos_fence_epoch": self.fence_epoch,
                "eos_dest_authoritative": self.dest_authoritative,
                "exactly_once_protocol": self.protocol,
                "rows_written": self.rows_written,
                "eos_bundle_key": self.bundle_key,
            }
        )
        return blob


def normalize_delivery_guarantee(requested: str | None) -> str:
    raw = (requested or "at_least_once").strip().lower().replace("-", "_")
    if raw in {"eos", "exactlyonce"}:
        return DELIVERY_CLASS_EXACTLY_ONCE
    return raw or "at_least_once"


def eos_stream_key(
    *,
    dest_type: str,
    dest_database: str,
    dest_object: str,
    cursor_key: str = "",
    stream_name: str = "",
) -> str:
    """Stable dest-owned watermark identity. Prefer the job cursor key."""
    if (cursor_key or "").strip():
        return cursor_key.strip()
    parts = [
        (dest_type or "").strip().lower() or "dest",
        (dest_database or "").strip() or "_",
        (dest_object or stream_name or "").strip() or "stream",
    ]
    return "|".join(parts)


def batch_lsn(resume_token: Any) -> str | None:
    """Durable LSN for EOS coordination — fail-closed when missing."""
    return extract_cdc_commit_position(resume_token) or extract_cdc_lsn(resume_token)


def already_committed(incoming_lsn: str | None, dest_lsn: str | None) -> bool:
    """True when dest already committed this LSN or a newer one."""
    if not incoming_lsn or not str(incoming_lsn).strip():
        return False
    if not dest_lsn or not str(dest_lsn).strip():
        return False
    return compare_lsn(incoming_lsn, dest_lsn) <= 0


def assert_writer_fence(incoming_fence: int, dest_fence: int) -> None:
    """Refuse a stolen-lease zombie that presents a lower generation.

    Apply always calls this with the real lease generation. A positive dest
    fence refuses a lower positive generation, and also refuses 0 — an apply
    that has not acquired the lease must not commit over a fenced dest.

    Open is different: CDC Open runs before the lease exists and passes 0.
    ``plan_open_session`` keeps the stored dest fence in that case instead
    of calling this check. Do not weaken this function for that opener.
    """
    incoming = int(incoming_fence or 0)
    dest = int(dest_fence or 0)
    if dest > 0 and incoming < dest:
        raise ExactlyOnceRouteError(
            "exactly_once dest fence refused a stale writer "
            f"(incoming={incoming} dest={dest}). "
            "Zombie after lease steal cannot commit.",
            reason=REASON_STALE_FENCE,
        )


def next_dest_fence(incoming_fence: int, dest_fence: int) -> int:
    return max(int(incoming_fence or 0), int(dest_fence or 0))


def encode_resume_blob(resume_token: Any) -> str:
    import json

    if resume_token is None:
        return ""
    if isinstance(resume_token, (dict, list)):
        return json.dumps(resume_token, sort_keys=True, default=str)
    return str(resume_token)


def decode_resume_blob(blob: str | None) -> Any:
    import json

    raw = (blob or "").strip()
    if not raw:
        return None
    if raw.startswith("{") or raw.startswith("["):
        try:
            return json.loads(raw)
        except Exception:
            return raw
    return raw


def clamp_job_resume_to_dest(
    job_resume: Any,
    dest_lsn: str | None,
    dest_resume: Any = None,
) -> tuple[Any, dict[str, Any]]:
    """Dest watermark is SSOT (Estuary remote-store-authoritative).

    Job cursor ahead of dest would skip uncommitted LSNs — rewind.
    Job cursor behind dest is already committed — fast-forward.
    When dest stored a resume blob (Estuary Opened checkpoint), that blob
    wins over a job-only LSN rewrite so slot/GTID/file:pos is not invented.
    """
    dest_blob = decode_resume_blob(dest_resume) if isinstance(dest_resume, str) else dest_resume
    proof: dict[str, Any] = {
        "dest_authoritative": True,
        "protocol": PROTOCOL,
        "clamped": False,
        "reason": "no_dest_watermark",
        "dest_lsn": dest_lsn,
        "job_lsn": batch_lsn(job_resume),
        "dest_resume_blob": bool(dest_blob),
    }
    if not dest_lsn or not str(dest_lsn).strip():
        return job_resume, proof
    job_lsn = proof["job_lsn"]
    if dest_blob is not None:
        blob_lsn = batch_lsn(dest_blob)
        if blob_lsn and compare_lsn(blob_lsn, dest_lsn) == 0:
            if not job_lsn or compare_lsn(job_lsn, dest_lsn) != 0:
                proof["clamped"] = True
                proof["reason"] = (
                    "job_resume_missing_dest_blob"
                    if not job_lsn
                    else (
                        "job_ahead_rewound_to_dest_blob"
                        if compare_lsn(job_lsn, dest_lsn) > 0
                        else "job_behind_fast_forward_to_dest_blob"
                    )
                )
                return dest_blob, proof
            proof["reason"] = "dest_resume_blob_authoritative"
            return dest_blob, proof
    if not job_lsn:
        proof["clamped"] = True
        proof["reason"] = "job_resume_missing"
        return _resume_with_lsn(job_resume, dest_lsn), proof
    cmp = compare_lsn(job_lsn, dest_lsn)
    if cmp == 0:
        proof["reason"] = "aligned"
        return job_resume, proof
    if cmp > 0:
        proof["clamped"] = True
        proof["reason"] = "job_ahead_rewound_to_dest"
        return _resume_with_lsn(job_resume, dest_lsn), proof
    proof["clamped"] = True
    proof["reason"] = "job_behind_fast_forward_to_dest"
    return _resume_with_lsn(job_resume, dest_lsn), proof


def _resume_with_lsn(job_resume: Any, dest_lsn: str) -> Any:
    if isinstance(job_resume, dict):
        out = dict(job_resume)
        out["lsn"] = dest_lsn
        return out
    return dest_lsn


@dataclass
class EosOpenResult:
    """Estuary Open: dest fence raised, dest resume returned, no data apply."""

    resume: Any
    dest_lsn: str | None
    fence_epoch: int
    apply_seq: int = 0
    opened: bool = True
    dest_authoritative: bool = True
    protocol: str = PROTOCOL
    fence_raised: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "opened": self.opened,
            "dest_lsn": self.dest_lsn,
            "fence_epoch": self.fence_epoch,
            "apply_seq": self.apply_seq,
            "fence_raised": self.fence_raised,
            "dest_authoritative": self.dest_authoritative,
            "exactly_once_protocol": self.protocol,
        }


def plan_open_session(
    *,
    dest: DestWmView,
    incoming_fence: int,
    job_resume: Any,
) -> EosOpenResult:
    """Decide Open fence + dest-authoritative resume (no data).

    Incoming fence 0 is the unleased opener. The lease is acquired after
    Open, and a finished run deletes it, so the next run also opens at 0.
    The dest fence from the previous apply (lease generation, at least 1)
    must be kept. Treating 0 as a stale writer refused every second CDC
    run on a route that had already committed.

    A positive generation lower than the dest fence is still a zombie and
    is refused here. Apply (``decide_eos_apply``) always presents the real
    lease generation and still calls ``assert_writer_fence``.
    """
    dest_fence = int(dest.fence_epoch or 0)
    incoming = int(incoming_fence or 0)
    if incoming == 0:
        fence = dest_fence
    else:
        assert_writer_fence(incoming, dest_fence)
        fence = next_dest_fence(incoming, dest_fence)
    resume, _proof = clamp_job_resume_to_dest(
        job_resume, dest.committed_lsn, dest.resume_blob or None
    )
    resume = merge_dest_snapshot_progress(resume, dest)
    return EosOpenResult(
        resume=resume,
        dest_lsn=dest.committed_lsn,
        fence_epoch=fence,
        apply_seq=dest.apply_seq,
        fence_raised=fence > int(dest.fence_epoch or 0),
    )


def combine_change_batch(change: Any, *, pk_cols: list[str]) -> Any:
    """Estuary load-reduce-store: last op per PK in this batch wins.

    Unkeyed rows are kept (never silently dropped). Deletes after upserts
    on the same PK tombstone the row for this LSN.
    """
    from services.cdc_engine import ChangeBatch
    from services.cdc_snapshot_window import _pk_value

    if not pk_cols:
        return change
    last: dict[str, tuple[str, dict[str, Any] | None]] = {}
    orphans: list[dict[str, Any]] = []
    for rec in list(getattr(change, "inserts", None) or []) + list(
        getattr(change, "updates", None) or []
    ):
        if not isinstance(rec, dict):
            continue
        key = _pk_value(rec, pk_cols)
        if not key:
            orphans.append(rec)
            continue
        last[str(key)] = ("u", rec)
    for raw_key in list(getattr(change, "deletes", None) or []):
        last[str(raw_key)] = ("d", None)
    updates: list[dict[str, Any]] = []
    deletes: list[str] = []
    for key, (op, rec) in last.items():
        if op == "d":
            deletes.append(key)
        elif rec is not None:
            updates.append(rec)
    return ChangeBatch(
        inserts=orphans,
        updates=updates,
        deletes=deletes,
        unchanged=int(getattr(change, "unchanged", 0) or 0),
        resume_token=getattr(change, "resume_token", None),
        table=getattr(change, "table", None),
        ack_barrier=bool(getattr(change, "ack_barrier", True)),
        lookup_columns=getattr(change, "lookup_columns", None) or {},
        unkeyed_deletes=list(getattr(change, "unkeyed_deletes", None) or []),
        truncated=bool(getattr(change, "truncated", False)),
    )


def next_apply_seq(dest_seq: int) -> int:
    return int(dest_seq or 0) + 1


def assert_apply_seq_monotonic(incoming_seq: int, dest_seq: int) -> None:
    """Iceberg-style dest sequence — never commit a lower apply_seq."""
    incoming = int(incoming_seq or 0)
    dest = int(dest_seq or 0)
    if dest > 0 and incoming <= dest:
        raise ExactlyOnceRouteError(
            "exactly_once dest apply_seq refused a stale writer "
            f"(incoming={incoming} dest={dest}).",
            reason=REASON_STALE_SEQ,
        )


def planned_apply_seq(dest_seq: int) -> int:
    """Next dest apply_seq, fail-closed if it would regress."""
    seq = next_apply_seq(dest_seq)
    assert_apply_seq_monotonic(seq, dest_seq)
    return seq


def incoming_pk_keys(rows: list[dict[str, Any]], pk_cols: list[str]) -> list[str]:
    """PK identities for Estuary Load — unkeyed rows are omitted here, kept in reduce."""
    from services.cdc_snapshot_window import _pk_value

    keys: list[str] = []
    for rec in rows:
        if not isinstance(rec, dict):
            continue
        key = _pk_value(rec, pk_cols) if pk_cols else None
        if key:
            keys.append(str(key))
    return keys


def assert_unambiguous_eos_row_columns(
    *,
    incoming_rows: list[dict[str, Any]],
    mappings: list[dict[str, Any]],
    target_cols: list[str],
) -> None:
    from services.column_case import header_index

    source_to_target = {
        str(mapping.get("source") or ""): str(
            mapping.get("target") or mapping.get("source") or ""
        )
        for mapping in mappings
        if mapping.get("source")
    }
    for row in incoming_rows:
        by_target: dict[str, str] = {}
        for raw_key in row:
            key = str(raw_key)
            target = source_to_target.get(key)
            if target is None:
                target_index = header_index(target_cols, key)
                if target_index is None:
                    continue
                target = target_cols[target_index]
            prior = by_target.get(target)
            if (
                prior is not None
                and prior != key
                and header_index([prior], key) is not None
            ):
                raise ExactlyOnceRouteError(
                    "exactly_once ambiguous source columns "
                    f"{prior!r} and {key!r} both resolve to destination "
                    f"column {target!r}.",
                    reason="exactly_once_ambiguous_column_mapping",
                )
            by_target[target] = key


def load_reduce_into_dest(
    *,
    incoming_rows: list[dict[str, Any]],
    dest_rows: dict[str, dict[str, Any]],
    pk_cols: list[str],
    incoming_lsn: str,
) -> list[dict[str, Any]]:
    """Estuary Load + Reduce, in the dest apply transaction.

    Incoming keys overwrite dest columns. Dest columns absent from the CDC
    event are kept (partial update). A dest row whose LSN is already
    ``>=`` incoming is omitted — never regress dest.
    Unkeyed rows are kept (never silently dropped).
    """
    from services.cdc_effectively_once import should_apply_pk_row
    from services.cdc_snapshot_window import _pk_value
    from services.value_serializer import is_missing_sentinel

    out: list[dict[str, Any]] = []
    for rec in incoming_rows:
        if not isinstance(rec, dict):
            continue
        key = _pk_value(rec, pk_cols) if pk_cols else None
        if not key:
            stamped = dict(rec)
            stamped[DF_LSN_COL] = incoming_lsn
            out.append(stamped)
            continue
        dest = dest_rows.get(str(key))
        if dest:
            if not should_apply_pk_row(
                existing_lsn=dest.get(DF_LSN_COL), incoming_lsn=incoming_lsn
            ).applied:
                continue
            merged = dict(dest)
            # An absent document field keeps the dest column (D315), the
            # same as a column the event does not carry at all.
            merged.update(
                (k, v) for k, v in rec.items() if not is_missing_sentinel(v)
            )
            merged[DF_LSN_COL] = incoming_lsn
            out.append(merged)
        else:
            stamped = dict(rec)
            stamped[DF_LSN_COL] = incoming_lsn
            out.append(stamped)
    return out


def verify_dest_commit(
    *,
    dest: DestWmView,
    expected_lsn: str,
    expected_fence: int = 0,
    expected_seq: int = 0,
    dest_object: str = "",
) -> None:
    """Re-read dest after COMMIT. Refuse success if dest did not persist.

    Flink recoverAndCommit is heuristic — if it never succeeds, that is
    data loss. We do not ack the source unless dest shows the LSN.
    """
    if not expected_lsn:
        return
    if not dest.committed_lsn:
        # D426: never surface an internal "LSN None". Name what is missing,
        # that the source was not acknowledged, and what the next run does.
        from services.brand import PRODUCT_NAME

        where = f" for {dest_object}" if dest_object else ""
        raise ExactlyOnceRouteError(
            f"{PRODUCT_NAME} could not confirm the destination commit{where}: the "
            "exactly-once watermark row was not readable after the commit "
            f"(expected position {expected_lsn}). The source position was not "
            "acknowledged, so no change is lost: the next run reads these changes "
            "again and applies each one once. Run the job again; if this repeats, "
            "check that the destination login can read the watermark table.",
            reason=REASON_UNVERIFIED,
        )
    if compare_lsn(dest.committed_lsn, expected_lsn) < 0:
        raise ExactlyOnceRouteError(
            "exactly_once dest commit unverified — watermark LSN "
            f"{dest.committed_lsn!r} is behind expected {expected_lsn!r}. "
            "Refuse source ack.",
            reason=REASON_UNVERIFIED,
        )
    if expected_fence and int(dest.fence_epoch or 0) < int(expected_fence):
        raise ExactlyOnceRouteError(
            "exactly_once dest commit unverified — fence "
            f"{dest.fence_epoch} is behind expected {expected_fence}. "
            "Refuse source ack.",
            reason=REASON_UNVERIFIED,
        )
    if expected_seq and int(dest.apply_seq or 0) < int(expected_seq):
        raise ExactlyOnceRouteError(
            "exactly_once dest commit unverified — apply_seq "
            f"{dest.apply_seq} is behind expected {expected_seq}. "
            "Refuse source ack.",
            reason=REASON_UNVERIFIED,
        )


def dest_view_from_job_summary(job: dict[str, Any] | None) -> DestWmView:
    """Dest watermark fields from a job summary — never invent a dest LSN."""
    summary = job.get("destination_summary") if isinstance(job, dict) else {}
    if not isinstance(summary, dict):
        summary = {}
    lsn = str(summary.get("eos_committed_lsn") or "").strip()
    return DestWmView(
        committed_lsn=lsn or None,
        apply_checksum=str(summary.get("eos_apply_checksum") or ""),
        apply_seq=int(summary.get("eos_apply_seq") or 0),
        window_id=str(summary.get("eos_window_id") or ""),
        snapshot_signal_id=str(summary.get("eos_snapshot_signal_id") or ""),
        window_hi_pk=str(summary.get("eos_window_hi_pk") or ""),
        fence_epoch=int(summary.get("eos_fence_epoch") or 0),
        phase=str(summary.get("eos_phase") or ""),
    )


def quarantined_lsn_from_row(row: dict[str, Any]) -> str:
    if not isinstance(row, dict):
        return ""
    raw = str(row.get("lsn") or "").strip()
    if raw:
        return raw
    rec = row.get("source_record") or row.get("original_value") or {}
    if isinstance(rec, dict):
        rec_lsn = extract_cdc_lsn(rec) or str(rec.get("lsn") or "").strip()
        if rec_lsn:
            return rec_lsn
    err = str(row.get("error") or "")
    if err.startswith("LSN "):
        parts = err.split()
        if len(parts) >= 2:
            return parts[1]
    return ""


def is_cdc_eos_checksum_row(row: dict[str, Any]) -> bool:
    if not isinstance(row, dict):
        return False
    reason = str(row.get("failure_reason") or row.get("reason") or "")
    stage = str(row.get("stage") or "")
    return reason == REASON_CHECKSUM or stage == "cdc_exactly_once"


def assert_quarantine_replay_allowed(
    *,
    dest: DestWmView,
    quarantined_lsn: str,
) -> None:
    """Replay only when dest has not committed this LSN or a newer one.

    Dest equal or ahead → refuse overwrite (checksum conflict is inspect-only).
    Dest behind or empty → dest never committed; replay may land.
    """
    if not quarantined_lsn:
        raise ExactlyOnceRouteError(
            "exactly_once quarantine replay refused — row has no LSN. "
            "Refuse inventing dest overwrite.",
            reason=REASON_STALE_REPLAY,
        )
    dest_lsn = dest.committed_lsn
    if not dest_lsn:
        return
    if compare_lsn(dest_lsn, quarantined_lsn) >= 0:
        raise ExactlyOnceRouteError(
            "exactly_once quarantine replay refused — dest LSN "
            f"{dest_lsn} is at or past quarantined {quarantined_lsn}. "
            "Inspect dest; do not overwrite.",
            reason=REASON_STALE_REPLAY,
        )


def assert_cdc_eos_quarantine_replay(
    *,
    details: list[dict[str, Any]],
    dest: DestWmView,
) -> None:
    """Fail-closed gate for CDC EOS checksum quarantine replay."""
    rows = [d for d in details if is_cdc_eos_checksum_row(d)]
    if not rows:
        return
    if not dest.committed_lsn:
        raise ExactlyOnceRouteError(
            "exactly_once quarantine replay refused — dest LSN is unknown. "
            "Refuse inventing overwrite of a dest-owned watermark.",
            reason=REASON_STALE_REPLAY,
        )
    for row in rows:
        assert_quarantine_replay_allowed(
            dest=dest,
            quarantined_lsn=quarantined_lsn_from_row(row),
        )


def _decoded_token(resume_token: Any) -> Any:
    """A JSON-object token as the dict it encodes.

    SQL Server change tracking, SQL Server native CDC and Oracle LogMiner hand
    their resume token over as a JSON **string**. Read as text, its
    ``"phase":"snapshot"`` matched none of the ``phase=`` spellings below, so
    every snapshot chunk was taken for streaming: the snapshot -> stream handoff
    at the same position then never advanced the dest resume blob, and the next
    run re-read the snapshot tail under the committed position and failed on a
    "redelivery checksum mismatch" without applying its changes (D196).
    """
    if isinstance(resume_token, (str, bytes, bytearray)):
        from services.cdc_resume_tokens import unwrap_resume_token

        decoded = unwrap_resume_token(resume_token)
        if isinstance(decoded, dict):
            return decoded
    return resume_token


def extract_cdc_phase(resume_token: Any) -> str:
    """Snapshot vs streaming phase — Debezium handoff token, dest-owned."""
    resume_token = _decoded_token(resume_token)
    if isinstance(resume_token, dict):
        if resume_token.get("incremental_snapshot") or resume_token.get("snapshot_window"):
            return "snapshot"
        # The wrapper's own phase wins. A nested stream position (a Mongo
        # ``{"_data": ...}`` handoff token) has no phase and reads as the
        # "streaming" default, which turned every Mongo snapshot chunk into a
        # streaming commit: chunk 2 then failed as a redelivery of chunk 1 and
        # the handoff never left the snapshot (D315 follow-up).
        raw = str(resume_token.get("phase") or "").strip().lower()
        if raw in {"snapshot", "streaming"}:
            return raw
        nested = resume_token.get("token")
        if isinstance(nested, (dict, str)) and nested:
            return extract_cdc_phase(nested)
        return "streaming"
    text = str(resume_token or "").lower()
    if "incremental_snapshot" in text or "phase=snapshot" in text:
        return "snapshot"
    if "phase=streaming" in text:
        return "streaming"
    return "streaming"


def is_incremental_snapshot_token(resume_token: Any) -> bool:
    resume_token = _decoded_token(resume_token)
    if isinstance(resume_token, dict):
        if resume_token.get("incremental_snapshot") or resume_token.get("snapshot_window"):
            return True
        nested = resume_token.get("token")
        if isinstance(nested, (dict, str)) and nested:
            return is_incremental_snapshot_token(nested)
        return False
    return "incremental_snapshot" in str(resume_token or "").lower()


def extract_snapshot_window_id(resume_token: Any) -> str:
    """Debezium DDD-3 window id from the incremental-snapshot resume token."""
    resume_token = _decoded_token(resume_token)
    if isinstance(resume_token, dict):
        nested = resume_token.get("snapshot_window")
        if isinstance(nested, dict) and nested.get("window_id"):
            return str(nested.get("window_id") or "").strip()
        if resume_token.get("window_id"):
            return str(resume_token.get("window_id") or "").strip()
        token = resume_token.get("token")
        if isinstance(token, (dict, str)) and token:
            return extract_snapshot_window_id(token)
        return ""
    text = str(resume_token or "")
    if "window_id=" in text.lower():
        for part in text.replace("|", " ").split():
            if part.lower().startswith("window_id="):
                return part.split("=", 1)[-1].strip()
    return ""


def dest_owned_window_closed(
    *,
    incoming_window_id: str,
    dest_window_id: str,
) -> bool:
    """True when dest already closed this incremental-snapshot window.

    Debezium stream-wins lives in an in-memory buffer (lost on crash;
    the same window_id is re-emitted). Dest-owned window_id makes
    redelivery a no-op after dest COMMIT.
    """
    incoming = (incoming_window_id or "").strip()
    dest = (dest_window_id or "").strip()
    return bool(incoming and dest and incoming == dest)


def next_dest_window_id(incoming_window_id: str, dest_window_id: str) -> str:
    return (incoming_window_id or "").strip() or (dest_window_id or "").strip()


def extract_snapshot_signal_id(resume_token: Any) -> str:
    resume_token = _decoded_token(resume_token)
    if isinstance(resume_token, dict):
        if resume_token.get("signal_id"):
            return str(resume_token.get("signal_id") or "").strip()
        nested = resume_token.get("snapshot_window")
        if isinstance(nested, dict) and nested.get("signal_id"):
            return str(nested.get("signal_id") or "").strip()
        token = resume_token.get("token")
        if isinstance(token, (dict, str)) and token:
            return extract_snapshot_signal_id(token)
        return ""
    text = str(resume_token or "")
    if "signal_id=" in text.lower():
        for part in text.replace("|", " ").split():
            if part.lower().startswith("signal_id="):
                return part.split("=", 1)[-1].strip()
    return ""


def extract_snapshot_last_pk(resume_token: Any) -> str:
    resume_token = _decoded_token(resume_token)
    if isinstance(resume_token, dict):
        if resume_token.get("last_pk") not in (None, ""):
            return str(resume_token["last_pk"])
        # The Mongo snapshot keyset bookmark is ``last_id`` (the ``_id``).
        if resume_token.get("phase") == "snapshot" and resume_token.get("last_id") not in (None, ""):
            return str(resume_token["last_id"])
        nested = resume_token.get("snapshot_window")
        if isinstance(nested, dict) and nested.get("last_pk") not in (None, ""):
            return str(nested["last_pk"])
        token = resume_token.get("token")
        if isinstance(token, (dict, str)) and token:
            return extract_snapshot_last_pk(token)
        return ""
    text = str(resume_token or "")
    if text.lower().startswith("slot="):
        from connectors.postgresql_change_stream import decode_pg_snapshot_progress

        return decode_pg_snapshot_progress(text)[1]
    if "last_pk=" in text.lower():
        for part in text.replace("|", " ").split():
            if part.lower().startswith("last_pk="):
                return part.split("=", 1)[-1].strip()
    return ""


class CdcSnapshotBookmarkOrderAmbiguous(ValueError):
    """The available bookmark values do not prove a safe ordering."""


def _compare_snapshot_bookmarks(left: str, right: str) -> int | None:
    """Refuse a boundary when inferred and text order give different answers."""
    from services.keyset_pagination import KEYSET_SEP, compare_keyset_bookmark

    comparison = compare_keyset_bookmark(left, right)
    if comparison is None:
        return None
    left_parts = left.split(KEYSET_SEP)
    right_parts = right.split(KEYSET_SEP)
    text_comparison = (left_parts > right_parts) - (left_parts < right_parts)
    if comparison != text_comparison:
        raise CdcSnapshotBookmarkOrderAmbiguous(
            "CDC exactly-once snapshot bookmark ordering is ambiguous between "
            "text and inferred types; refusing to advance or skip this batch. "
            "Review the source key and snapshot configuration before resuming."
        )
    return comparison


def dest_owned_chunk_closed(
    *,
    incoming_signal_id: str,
    dest_signal_id: str,
    incoming_last_pk: str,
    dest_last_pk: str,
) -> bool:
    """True when dest already closed this signal through incoming last_pk.

    ``window_id`` is unique per chunk attempt. A crash re-SELECTs the same
    PK range with a new window_id. Dest ``signal_id`` + keyset hi is SSOT
    (Debezium last_pk lives in connector offsets — job wipe re-snapshots).
    Incomparable bookmarks do not invent skip.
    """
    inc_s = (incoming_signal_id or "").strip()
    dest_s = (dest_signal_id or "").strip()
    if not inc_s or not dest_s or inc_s != dest_s:
        return False
    cmp = _compare_snapshot_bookmarks(incoming_last_pk, dest_last_pk)
    return cmp is not None and cmp <= 0


def next_dest_snapshot_progress(
    *,
    incoming_signal_id: str,
    dest_signal_id: str,
    incoming_last_pk: str,
    dest_last_pk: str,
) -> tuple[str, str]:
    """Advance dest keyset hi. Never regress. New signal replaces dest progress."""
    inc_s = (incoming_signal_id or "").strip()
    dest_s = (dest_signal_id or "").strip()
    inc_pk = incoming_last_pk or ""
    dest_pk = dest_last_pk or ""
    if inc_s and dest_s and inc_s != dest_s:
        return inc_s, inc_pk
    sig = inc_s or dest_s
    if inc_pk and dest_pk:
        cmp = _compare_snapshot_bookmarks(inc_pk, dest_pk)
        if cmp is None:
            return sig, dest_pk
        return sig, inc_pk if cmp >= 0 else dest_pk
    return sig, inc_pk or dest_pk


def filter_snapshot_rows_after_dest_hi(
    rows: list[dict[str, Any]],
    *,
    pk_cols: list[str],
    dest_last_pk: str,
) -> list[dict[str, Any]]:
    """Keep rows with PK ``>`` dest hi. Unkeyed and incomparable rows are kept."""
    from services.cdc_snapshot_window import _pk_value
    hi = dest_last_pk or ""
    if not hi or not pk_cols:
        return list(rows)
    out: list[dict[str, Any]] = []
    for rec in rows:
        if not isinstance(rec, dict):
            continue
        key = _pk_value(rec, pk_cols)
        if not key:
            out.append(rec)
            continue
        cmp = _compare_snapshot_bookmarks(str(key), hi)
        if cmp is None or cmp > 0:
            out.append(rec)
    return out


def merge_dest_snapshot_progress(job_resume: Any, dest: DestWmView) -> Any:
    """Open: dest keyset hi wins over a job signal that is behind dest."""
    if not dest.snapshot_signal_id or not dest.window_hi_pk:
        return job_resume
    if not isinstance(job_resume, dict):
        return {
            "signal_id": dest.snapshot_signal_id,
            "last_pk": dest.window_hi_pk,
            "lsn": dest.committed_lsn,
        }
    job_sig = extract_snapshot_signal_id(job_resume)
    if job_sig and job_sig != dest.snapshot_signal_id:
        return job_resume
    out = dict(job_resume)
    out["signal_id"] = dest.snapshot_signal_id
    out["last_pk"] = dest.window_hi_pk
    return out


def apply_dest_keyset_to_signal(sig: Any, dest_resume: Any) -> Any:
    """Fast-forward signal ``last_pk`` from dest Open. Never regress or invent.

    Same signal only. Incomparable bookmarks leave the signal unchanged
    so a composite/text mismatch cannot skip unread keys.
    """
    dest_sig = extract_snapshot_signal_id(dest_resume)
    dest_pk = extract_snapshot_last_pk(dest_resume)
    if not dest_sig or not dest_pk:
        return sig
    sig_id = str(getattr(sig, "id", "") or "")
    if dest_sig != sig_id:
        return sig
    job_pk = str(getattr(sig, "last_pk", "") or "")
    if job_pk:
        cmp = _compare_snapshot_bookmarks(job_pk, dest_pk)
        if cmp is None or cmp >= 0:
            return sig
    from dataclasses import replace

    try:
        return replace(sig, last_pk=dest_pk)
    except TypeError:
        try:
            setattr(sig, "last_pk", dest_pk)
        except Exception:
            return sig
        return sig


def persist_dest_keyset_on_signal(dest_resume: Any) -> Any:
    """Write dest Open keyset onto the matching snapshot signal (reader SSOT)."""
    sig_id = extract_snapshot_signal_id(dest_resume)
    dest_pk = extract_snapshot_last_pk(dest_resume)
    if not sig_id or not dest_pk:
        return None
    from services.cdc_incremental_snapshot import get_signal, update_signal

    sig = get_signal(sig_id)
    if sig is None:
        return None
    advanced = apply_dest_keyset_to_signal(sig, dest_resume)
    if (advanced.last_pk or "") != (sig.last_pk or ""):
        return update_signal(sig.id, last_pk=advanced.last_pk)
    return sig


def dest_owned_stream_wins(
    *,
    incoming_phase: str,
    dest_phase: str,
    incoming_lsn: str,
    dest_lsn: str | None,
    incremental_snapshot: bool = False,
) -> bool:
    """Dest-owned DDD-3: snapshot READ cannot overwrite streaming dest.

    Debezium stream-wins lives in an in-memory window before Kafka
    (at-least-once; crash re-emits the READ). We decide on the dest
    watermark so a committed stream row cannot be clobbered.
    """
    incoming_snap = (incoming_phase or "") == "snapshot" or incremental_snapshot
    if not incoming_snap:
        return False
    if (dest_phase or "").strip().lower() != "streaming":
        return False
    return already_committed(incoming_lsn, dest_lsn)


def assert_bundle_members_reached(
    member_lsns: list[str | None],
    coordinator_lsn: str,
) -> None:
    """Coordinator cannot ack a shared LSN a member did not commit.

    Estuary multi-binding writes one checkpoint for every binding. A
    member behind that LSN would be silently skipped on dest-authoritative
    resume.
    """
    if not coordinator_lsn or not member_lsns:
        return
    for lsn in member_lsns:
        if not lsn or compare_lsn(lsn, coordinator_lsn) < 0:
            raise ExactlyOnceRouteError(
                "exactly_once bundle coordinator LSN "
                f"{coordinator_lsn} is ahead of a member ({lsn!r}). "
                "Refuse dest-authoritative skip.",
                reason=REASON_BUNDLE_LSN,
            )


def checksum_conflict_quarantine(
    *,
    incoming_lsn: str,
    incoming_checksum: str,
    dest_checksum: str,
    change: Any = None,
) -> list[dict[str, Any]]:
    """Surface conflicting redelivery — never drop, never overwrite dest."""
    from services.quarantine_row_contract import normalize_quarantine_row

    records = list(getattr(change, "inserts", None) or []) + list(
        getattr(change, "updates", None) or []
    )
    if not records:
        records = [
            {
                "lsn": incoming_lsn,
                "incoming_checksum": incoming_checksum,
                "dest_checksum": dest_checksum,
            }
        ]
    rows: list[dict[str, Any]] = []
    for rec in records:
        if not isinstance(rec, dict):
            continue
        rows.append(
            normalize_quarantine_row(
                {
                    "reason": REASON_CHECKSUM,
                    "failure_reason": REASON_CHECKSUM,
                    "stage": "cdc_exactly_once",
                    "source_record": rec,
                    "original_value": rec,
                    "error": (
                        f"LSN {incoming_lsn} dest_checksum={dest_checksum[:16]} "
                        f"incoming_checksum={incoming_checksum[:16]}"
                    ),
                    "recovery_suggestion": (
                        "Dest already committed this LSN. Inspect quarantine, "
                        "do not overwrite dest; fix the producer or replay a "
                        "matching payload."
                    ),
                    "retry_status": "open",
                    "connector": "cdc_exactly_once",
                    "lsn": incoming_lsn,
                }
            )
        )
    return rows


def next_handoff_phase(incoming_phase: str, dest_phase: str | None) -> str:
    incoming = (incoming_phase or "streaming").strip().lower()
    dest = (dest_phase or "").strip().lower()
    if incoming == "streaming" or dest == "streaming":
        return "streaming"
    return "snapshot"


def is_position_heartbeat(change: Any) -> bool:
    """True when a batch was supplied and it has no data or rejected rows.

    Log readers re-yield the committed file:pos / LSN when the log is idle.
    ``None`` is not a heartbeat: a caller that passed only checksums still
    compares them.
    """
    if change is None:
        return False
    for attr in ("inserts", "updates", "deletes", "rejected"):
        if list(getattr(change, attr, None) or []):
            return False
    return True


def committed_apply_checksum(incoming: str, dest: str | None, change: Any) -> str:
    """Checksum to store with the watermark.

    A position heartbeat has a digest of the empty payload. Writing that
    digest over the committed batch makes a later redelivery of the real
    rows look like a conflict. The committed payload identity stays.
    """
    kept = dest or ""
    if is_position_heartbeat(change) and kept:
        return kept
    return incoming or kept


def _checksum_cell(value: Any) -> Any:
    """One canonical JSON value so a restart hashes the same row twice.

    A snapshot SELECT and a binlog redelivery of the same LSN do not share
    a Python type: ``datetime`` versus its ISO text, ``Decimal`` versus
    digits, SQL NULL versus the extract sentinel. Hashing those spellings
    separately made MySQL CDC refuse to restart (E3-008) on a row the
    destination had already committed.
    """
    from datetime import date, datetime
    from decimal import Decimal

    from services.value_serializer import SQL_NULL_SENTINEL

    if value is None or value == SQL_NULL_SENTINEL:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        text = format(value, "f")
        if "." in text:
            text = text.rstrip("0").rstrip(".")
        return text or "0"
    if isinstance(value, (bytes, bytearray, memoryview)):
        import base64

        return base64.b64encode(bytes(value)).decode("ascii")
    if isinstance(value, str):
        text = value.strip()
        if text == SQL_NULL_SENTINEL:
            return None
        # Binlog isoformat and a snapshot ``YYYY-MM-DD HH:MM:SS`` are one instant.
        if len(text) >= 19 and text[4] == "-" and text[7] == "-" and text[10] in {" ", "T"}:
            return text.replace(" ", "T", 1)
        return value
    return value


def batch_apply_checksum(
    change: Any,
    *,
    incoming_lsn: str,
    pk_cols: list[str],
) -> str:
    """Dest-owned payload identity for this LSN — redelivery must match."""
    import hashlib
    import json

    from services.cdc_snapshot_window import _pk_value

    combined = combine_change_batch(change, pk_cols=pk_cols)
    batch_table = str(getattr(change, "table", "") or "").upper()
    skipped_columns: set[str] = set()
    for table, columns in (getattr(change, "lookup_columns", None) or {}).items():
        table_name = str(table or "").upper()
        if table_name == batch_table or table_name.rsplit(".", 1)[-1] == batch_table:
            skipped_columns.update(str(column).upper() for column in columns or [])
    updates = []
    for rec in list(combined.inserts or []) + list(combined.updates or []):
        if not isinstance(rec, dict):
            continue
        cols = {
            str(k): _checksum_cell(rec.get(k))
            for k in sorted(rec)
            if not str(k).startswith("_df_")
            and str(k).upper() not in skipped_columns
        }
        updates.append(
            {
                "pk": _pk_value(rec, pk_cols) or "",
                "cols": cols,
            }
        )
    updates.sort(key=lambda row: str(row.get("pk") or ""))
    payload = {
        "lsn": incoming_lsn,
        "updates": updates,
        "deletes": sorted(str(k) for k in list(combined.deletes or [])),
    }
    raw = json.dumps(payload, sort_keys=True, default=str)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def assert_redelivery_checksum(
    incoming: str,
    dest: str | None,
    *,
    incoming_lsn: str = "",
    change: Any = None,
) -> None:
    if not dest or not incoming:
        return
    if dest != incoming:
        held = checksum_conflict_quarantine(
            incoming_lsn=incoming_lsn or "",
            incoming_checksum=incoming,
            dest_checksum=dest,
            change=change,
        )
        n_rows = len(
            list(getattr(change, "inserts", None) or [])
            + list(getattr(change, "updates", None) or [])
        ) + len(list(getattr(change, "deletes", None) or []))
        # The conflicting rows ride on this error for inspection; nothing writes
        # them to the quarantine store. Saying "quarantined" sent operators to an
        # empty quarantine (quarantine_row_count 0) for rows that were held back.
        raise ExactlyOnceRouteError(
            "exactly_once redelivery checksum mismatch — dest already committed "
            f"position {incoming_lsn or '?'} with a different payload. Refused a "
            f"silent overwrite: {n_rows} change(s) in this batch were not applied "
            "and were not written to quarantine. The destination is unchanged.",
            reason=REASON_CHECKSUM,
            quarantine=held,
        )


@dataclass
class EosBundleStream:
    """One stream inside a shared-log dest transaction (Estuary multi-binding)."""

    dest_table: str
    change: Any
    mappings: list[dict[str, Any]]
    column_types: dict[str, str]
    pk_target_cols: list[str]
    stream_key: str
    headers: list[str] = field(default_factory=list)
    source_schema_catalog: dict[str, Any] | None = None


@dataclass
class DestWmView:
    committed_lsn: str | None = None
    epoch: int = 0
    fence_epoch: int = 0
    phase: str = ""
    apply_checksum: str = ""
    resume_blob: str = ""
    apply_seq: int = 0
    window_id: str = ""
    snapshot_signal_id: str = ""
    window_hi_pk: str = ""
    # True only when the row was read from the dest watermark table. The
    # writer uses it to pick INSERT (first commit) vs compare-and-set UPDATE.
    exists: bool = False


_legacy_composite_warnings: set[tuple[str, str]] = set()


def assert_comparable_lsn(incoming_lsn: str | None, dest_lsn: str | None) -> None:
    """Refuse a skip/apply decision across LSN families.

    ``compare_lsn`` returns 0 for cross-family values (a WAL LSN against a
    GTID, an SCN against a binlog offset). Read as "equal", that silently
    skips the batch as already committed — data loss. Fail closed instead.
    """
    inc = str(incoming_lsn or "").strip()
    cur = str(dest_lsn or "").strip()
    inc_family = lsn_family(inc) if inc else "empty"
    cur_family = lsn_family(cur) if cur else "empty"
    if inc_family == "opaque" or cur_family == "opaque":
        _logger.error(
            "cdc_eos: refusing unparseable LSN compare incoming=%r (%s) dest=%r (%s)",
            inc,
            inc_family,
            cur,
            cur_family,
        )
        raise ExactlyOnceRouteError(
            f"exactly_once cannot compare an unparseable position "
            f"(incoming={inc!r}, dest={cur!r}). Refusing to skip or apply; "
            "repair the resume position or re-snapshot.",
            reason=REASON_LSN_FAMILY,
        )
    if not inc or not cur:
        return
    if inc_family == cur_family:
        return
    _logger.error(
        "cdc_eos: refusing cross-family LSN compare incoming=%r (%s) dest=%r (%s)",
        inc,
        inc_family,
        cur,
        cur_family,
    )
    raise ExactlyOnceRouteError(
        f"exactly_once cannot order incoming LSN {inc!r} ({inc_family}) against "
        f"the dest-committed watermark {cur!r} ({cur_family}). Cross-family "
        "positions are incomparable; refusing to skip or apply. Reset the "
        "destination watermark for this stream or re-snapshot.",
        reason=REASON_LSN_FAMILY,
    )


def concurrent_commit_error(
    stream_key: str, *, expected_epoch: int, expected_fence: int
) -> ExactlyOnceRouteError:
    """Another writer moved the dest watermark between lock-read and write."""
    _logger.error(
        "cdc_eos: watermark compare-and-set lost stream_key=%s expected_epoch=%s "
        "expected_fence=%s — another writer committed; rolling back",
        stream_key,
        expected_epoch,
        expected_fence,
    )
    return ExactlyOnceRouteError(
        f"exactly_once watermark for stream {stream_key!r} changed under this "
        f"writer (expected epoch={expected_epoch}, fence={expected_fence}). A "
        "concurrent worker committed first; this transaction is rolled back and "
        "the batch will be re-decided against the new dest watermark.",
        reason=REASON_CONCURRENT_COMMIT,
    )


def log_apply_outcome(
    *, dest_type: str, stream_key: str, result: Any
) -> None:
    """Commit at info, redelivery skip at debug (single or bundle result)."""
    lsn = getattr(result, "committed_lsn", None)
    if getattr(result, "already_committed", False):
        _logger.debug(
            "cdc_eos: skip dest=%s stream_key=%s status=%s dest_lsn=%s "
            "(already committed at destination)",
            dest_type,
            stream_key,
            getattr(result, "status", "bundle"),
            lsn,
        )
        return
    _logger.info(
        "cdc_eos: committed dest=%s stream_key=%s lsn=%s rows=%s deleted=%s fence=%s",
        dest_type,
        stream_key,
        lsn,
        getattr(result, "rows_written", 0),
        getattr(result, "deleted", 0),
        getattr(result, "fence_epoch", 0),
    )


def snapshot_chunk_past_dest_hi(
    *,
    incoming_phase: str,
    dest_phase: str,
    incoming_lsn: str,
    dest_lsn: str | None,
    incoming_last_pk: str,
    dest_last_pk: str,
    incremental_snapshot: bool = False,
) -> bool:
    """True when an initial-snapshot chunk carries keys the dest has not closed.

    Every chunk of an initial snapshot is stamped with the one handoff position
    the reader took before the dump (the CT version, the CDC max LSN, the
    binlog file:pos), so chunk 2 arrives at the LSN chunk 1 committed. It is not
    a redelivery: its keyset bookmark lies past the dest-owned hi. Treating it
    as one compared its payload with chunk 1's and refused the second chunk of
    every table larger than one batch (D196). A chunk at or below the dest hi
    is still a redelivery and still has to match the committed checksum, and an
    incomparable bookmark never invents an apply.
    """
    if incremental_snapshot:
        return False
    if (incoming_phase or "").strip().lower() != "snapshot":
        return False
    if (dest_phase or "").strip().lower() != "snapshot":
        return False
    if not dest_lsn or compare_lsn(incoming_lsn, dest_lsn) != 0:
        return False
    cmp = _compare_snapshot_bookmarks(incoming_last_pk, dest_last_pk)
    return cmp is not None and cmp > 0


def decide_eos_apply(
    *,
    incoming_lsn: str,
    dest_lsn: str | None,
    incoming_fence: int = 0,
    dest_fence: int = 0,
    dest_epoch: int = 0,
    incoming_phase: str = "",
    dest_phase: str = "",
    incoming_checksum: str = "",
    dest_checksum: str = "",
    incremental_snapshot: bool = False,
    incoming_window_id: str = "",
    dest_window_id: str = "",
    incoming_signal_id: str = "",
    dest_signal_id: str = "",
    incoming_last_pk: str = "",
    dest_last_pk: str = "",
    change: Any = None,
) -> tuple[str, int]:
    """Return ``(action, next_fence)``.

    Actions: apply | already_committed | handoff_phase | stream_wins_skip
    | window_closed_skip | chunk_closed_skip
    """
    assert_writer_fence(incoming_fence, dest_fence)
    assert_comparable_lsn(incoming_lsn, dest_lsn)
    fence = next_dest_fence(incoming_fence, dest_fence)
    if dest_owned_window_closed(
        incoming_window_id=incoming_window_id,
        dest_window_id=dest_window_id,
    ):
        return "window_closed_skip", fence
    if dest_owned_chunk_closed(
        incoming_signal_id=incoming_signal_id,
        dest_signal_id=dest_signal_id,
        incoming_last_pk=incoming_last_pk,
        dest_last_pk=dest_last_pk,
    ):
        return "chunk_closed_skip", fence
    if dest_owned_stream_wins(
        incoming_phase=incoming_phase,
        dest_phase=dest_phase,
        incoming_lsn=incoming_lsn,
        dest_lsn=dest_lsn,
        incremental_snapshot=incremental_snapshot,
    ):
        return "stream_wins_skip", fence
    if already_committed(incoming_lsn, dest_lsn):
        if (
            (incoming_phase or "streaming") == "streaming"
            and (dest_phase or "") == "snapshot"
        ):
            return "handoff_phase", fence
        if snapshot_chunk_past_dest_hi(
            incoming_phase=incoming_phase,
            dest_phase=dest_phase,
            incoming_lsn=incoming_lsn,
            dest_lsn=dest_lsn,
            incoming_last_pk=incoming_last_pk,
            dest_last_pk=dest_last_pk,
            incremental_snapshot=incremental_snapshot,
        ):
            return "apply", fence
        # The dest checksum describes the batch dest committed *at* its
        # watermark, so it is only comparable to a redelivery of that same LSN
        # that still carries rows. A strictly older LSN is an at-least-once
        # replay of an earlier batch. An idle poll repeats this LSN with no
        # rows; its empty digest is not a second version of the event.
        if compare_lsn(incoming_lsn, dest_lsn or "") == 0 and not is_position_heartbeat(
            change
        ):
            assert_redelivery_checksum(
                incoming_checksum,
                dest_checksum or None,
                incoming_lsn=incoming_lsn,
                change=change,
            )
        elif compare_lsn(incoming_lsn, dest_lsn or "") == 0:
            _logger.debug(
                "cdc_eos: empty heartbeat already committed at position lsn=%s",
                incoming_lsn,
            )
        return "already_committed", fence
    _ = dest_epoch
    return "apply", fence


def decide_from_view(
    *,
    incoming_lsn: str,
    dest: DestWmView,
    incoming_fence: int = 0,
    incoming_phase: str = "",
    incoming_checksum: str = "",
    incremental_snapshot: bool = False,
    change: Any = None,
) -> tuple[str, int]:
    dest_lsn = dest.committed_lsn
    if dest_lsn and dest.resume_blob:
        dest_resume = decode_resume_blob(dest.resume_blob)
        if extract_cdc_lsn(dest_resume) == dest_lsn:
            dest_lsn = batch_lsn(dest_resume) or dest_lsn
    incoming_family = lsn_family(incoming_lsn)
    dest_family = lsn_family(dest_lsn) if dest_lsn else "empty"
    incoming_key = lsn_sort_key(incoming_lsn)
    dest_key = lsn_sort_key(dest_lsn) if dest_lsn else ()
    if (
        incoming_family in {"oracle_scn", "mssql_lsn"}
        and dest_family == incoming_family
        and incoming_key[1] == dest_key[1]
        and incoming_key[2] > 0
        and dest_key
        and dest_key[2] == 0
    ):
        warning_key = (str(dest_lsn), str(incoming_lsn))
        if warning_key not in _legacy_composite_warnings:
            _legacy_composite_warnings.add(warning_key)
            _logger.warning(
                "cdc_eos: legacy dest watermark compared with composite incoming "
                "position; stream_key unavailable, warning deduplicated by dest "
                "LSN pair dest=%s incoming=%s",
                dest_lsn,
                incoming_lsn,
            )
    return decide_eos_apply(
        incoming_lsn=incoming_lsn,
        dest_lsn=dest_lsn,
        incoming_fence=incoming_fence,
        dest_fence=dest.fence_epoch,
        dest_epoch=dest.epoch,
        incoming_phase=incoming_phase,
        dest_phase=dest.phase,
        incoming_checksum=incoming_checksum,
        dest_checksum=dest.apply_checksum,
        incremental_snapshot=incremental_snapshot,
        incoming_window_id=extract_snapshot_window_id(
            getattr(change, "resume_token", None)
        ),
        dest_window_id=dest.window_id,
        incoming_signal_id=extract_snapshot_signal_id(
            getattr(change, "resume_token", None)
        ),
        dest_signal_id=dest.snapshot_signal_id,
        incoming_last_pk=extract_snapshot_last_pk(
            getattr(change, "resume_token", None)
        ),
        dest_last_pk=dest.window_hi_pk,
        change=change,
    )


def classify_exactly_once_route(
    *,
    dest_type: str,
    sync_mode: str = "cdc",
    has_primary_key: bool = False,
    write_mode: str = "upsert",
    allow_append_only: bool = False,
    has_lsn_column: bool | None = True,
    callable_source: bool = False,
    source_type: str = "",
    dest_cfg: dict[str, Any] | None = None,
) -> EosEligibility:
    """Fail-closed eligibility. ``auto`` calls this; an explicit at-least-once pin does not."""
    dest = (dest_type or "").strip().lower().replace("-", "_")
    if dest == "postgres":
        dest = "postgresql"
    _SINK_ALIASES = {
        "mariadb": "mysql",
        "mssql": "sqlserver",
        "azure_sql": "sqlserver",
        "azure_sql_database": "sqlserver",
        "amazon_rds_sql_server": "sqlserver",
        "oracle_db": "oracle",
        "oracle_autonomous_warehouse": "oracle",
    }
    sink_dest = _SINK_ALIASES.get(dest, dest)
    if dest in _ICEBERG_EOS_SINKS:
        sink_dest = "iceberg"
    mode = (sync_mode or "").strip().lower().replace("-", "_")
    notes: list[str] = [
        "Algorithm: dest-owned watermark in the same dest transaction as apply.",
        "Dest watermark is SSOT on resume (job cursor cannot invent ahead).",
        "Writer fence (lease generation) is persisted in the dest txn.",
        "Batch is reduced last-op-per-PK before apply.",
        "Shared-log multi-stream applies N tables in one dest transaction.",
        "Snapshot→stream handoff is dest-owned (same LSN does not double-write).",
        "Redelivery checksum must match the dest-committed payload; mismatch quarantines.",
        "Open raises dest fence with no data and returns the dest resume blob.",
        "Dest-owned DDD-3 stream-wins: snapshot READ cannot overwrite streaming dest.",
        "Bundle coordinator LSN cannot pass a member that did not reach it.",
        "Dest load-reduce-store merges incoming into dest rows in the apply txn.",
        "Post-commit dest verify before source ack — dest must show the LSN.",
        "apply_seq is dest-monotonic.",
        "Dest-owned incremental-snapshot window_id: closed windows are not re-applied.",
        "Dest-owned snapshot signal_id + keyset last_pk: dest-closed PK ranges are not re-applied.",
        "Dest Open fast-forwards the incremental-snapshot signal last_pk so the reader does not re-SELECT dest-closed keys.",
        "Quarantine replay is dest-LSN gated — dest at or past that LSN refuses overwrite.",
        "Platform never claims all CDC is exactly-once.",
        "At-most-once is not offered (silent loss).",
    ]
    if callable_source:
        return EosEligibility(
            False, REASON_CALLABLE, dest, None, False, tuple(notes)
        )
    if mode not in {"cdc", "cdc_incremental"}:
        return EosEligibility(
            False, REASON_NOT_CDC, dest, None, False, tuple(notes)
        )
    if allow_append_only:
        return EosEligibility(
            False, REASON_APPEND, dest, None, False, tuple(notes)
        )
    if not has_primary_key:
        return EosEligibility(
            False, REASON_NO_PK, dest, None, False, tuple(notes)
        )
    iceberg_ready = False
    if dest in _ICEBERG_EOS_SINKS:
        from connectors.iceberg_eos import iceberg_eos_catalog_ready

        iceberg_ready = iceberg_eos_catalog_ready(dest_cfg)
        if not iceberg_ready:
            return EosEligibility(
                False,
                REASON_DEST_NOT_WIRED,
                dest,
                ALGORITHM,
                False,
                (_ICEBERG_CATALOG_REQUIRED_NOTE, *notes),
            )

    if dest not in EOS_TRANSACTIONAL_DESTS and not iceberg_ready:
        return EosEligibility(
            False, REASON_DEST_NOT_TXN, dest, None, False, tuple(notes)
        )
    # False is a measured absence. None/True means the caller already
    # established a log position (or is proving the algorithm with one).
    if has_lsn_column is False:
        return EosEligibility(
            False, REASON_NO_LSN, dest, None, False, tuple(notes)
        )
    sink = classify_sink_delivery(
        dest_type=sink_dest,
        has_primary_key=has_primary_key,
        write_mode=write_mode or "upsert",
        has_lsn_column=has_lsn_column,
    )
    if sink.get("class") != "effectively_once_eligible":
        return EosEligibility(
            False, REASON_APPEND, dest, None, False, tuple(notes)
        )
    wired = dest in EOS_TXN_WIRED_DESTS or iceberg_ready
    if not wired:
        return EosEligibility(
            False,
            REASON_DEST_NOT_WIRED,
            dest,
            ALGORITHM,
            False,
            tuple(
                notes
                + [
                    f"Destination '{dest}' can host a transactional watermark "
                    "but the shared-connection apply path is not wired — refuse.",
                ]
            ),
        )
    _ = source_type  # reserved for log-plugin gates; LSN is checked per batch
    return EosEligibility(
        True,
        REASON_OK,
        dest,
        ALGORITHM,
        True,
        tuple(notes),
    )


# Sinks that must never be classified exactly-once, with the honest reason.
# They lack multi-statement transactions over target + offset table, or a
# transactional MERGE, so apply and offset cannot commit atomically.
EOS_NON_TRANSACTIONAL_DESTS: dict[str, str] = {
    "clickhouse": "no multi-statement transactions; ReplacingMergeTree dedup is eventual",
    "athena": "no transactional MERGE across target and offset table",
    "hive": "no transactional MERGE across target and offset table",
    "impala": "no transactional MERGE across target and offset table",
    "bigquery": "offset table and target cannot share one commit on this writer",
    "redshift": "delete+insert path is not wired to a shared offset transaction",
    "databricks": "Delta commits are per table; no cross-table atomic offset",
    "s3": "object store: no transactions",
    "gcs": "object store: no transactions",
    "azure_blob": "object store: no transactions",
    "adls": "object store: no transactions",
    "csv": "file sink: append-only",
    "parquet": "file sink: append-only",
    "json": "file sink: append-only",
    "kafka": "log sink: producer offsets are not tied to a dest transaction here",
    "elasticsearch": "no multi-document transactions",
    "opensearch": "no multi-document transactions",
    "mongodb": "dest transactions not wired for the offset collection",
    "dynamodb": "no transactional offset commit wired",
    "cassandra": "no multi-partition transactions",
}

# Derived from the existing sets so the honesty list cannot drift from the gate.
_EOS_CANONICAL_SINKS = tuple(sorted(EOS_TRANSACTIONAL_DESTS & EOS_TXN_WIRED_DESTS))


def _canonical_sink(dest_type: str) -> str:
    return (dest_type or "").strip().lower().replace("-", "_")


def classify_sink_exactly_once(
    *,
    dest_type: str,
    has_primary_key: bool,
    write_mode: str = "upsert",
    allow_append_only: bool = False,
    has_lsn_column: bool | None = True,
    sync_mode: str = "cdc",
    dest_cfg: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Per-sink delivery class. ``exactly_once`` only for transactional offset sinks.

    Everything else falls back to ``classify_sink_delivery`` (effectively-once
    PK+_df_lsn or at-least-once) with the reason exactly-once was refused.
    """
    eligibility = classify_exactly_once_route(
        dest_type=dest_type,
        sync_mode=sync_mode,
        has_primary_key=has_primary_key,
        write_mode=write_mode,
        allow_append_only=allow_append_only,
        has_lsn_column=has_lsn_column,
        dest_cfg=dest_cfg,
    )
    dest = _canonical_sink(dest_type)
    if eligibility.eligible:
        return {
            "class": "exactly_once_transactional_offset",
            "delivery_class": DELIVERY_CLASS_EXACTLY_ONCE,
            "exactly_once": True,
            "exactly_once_scope": "destination",
            "at_least_once": False,
            "at_most_once": False,
            "effectively_once_pk_sink": True,
            "duplicates_on_redelivery": False,
            "duplicate_scenario": None,
            "dest_type": dest,
            "algorithm": ALGORITHM,
            "offset_table": WATERMARK_TABLE,
            "reason": eligibility.reason,
            "platform_exactly_once_claimed": PLATFORM_EXACTLY_ONCE_CLAIMED,
            "notes": [
                "Apply and dest-owned offset commit in one destination transaction.",
                "Dest offset is the resume source of truth; control-plane cursor is a cache.",
                "Redelivery at or below the dest offset is a no-op.",
                "Scope: this destination only. Log capture upstream is still at-least-once.",
            ],
        }
    fallback = dict(
        classify_sink_delivery(
            dest_type=dest,
            has_primary_key=has_primary_key,
            write_mode=write_mode,
            has_lsn_column=has_lsn_column,
        )
    )
    fallback["exactly_once"] = False
    fallback["exactly_once_reason"] = eligibility.reason
    why = EOS_NON_TRANSACTIONAL_DESTS.get(dest)
    if why:
        fallback["exactly_once_refusal"] = why
    return fallback


def _refusal_detail(dest: str, reason: str) -> str:
    if dest in _ICEBERG_EOS_SINKS and reason == REASON_DEST_NOT_WIRED:
        return _ICEBERG_CATALOG_REQUIRED_NOTE
    if dest in EOS_NON_TRANSACTIONAL_DESTS:
        return EOS_NON_TRANSACTIONAL_DESTS[dest]
    return {
        REASON_NOT_CDC: "exactly-once applies to CDC sync only",
        REASON_APPEND: "append-only writes duplicate on redelivery",
        REASON_NO_PK: "a primary key is required to make redelivery idempotent",
        REASON_DEST_NOT_TXN: "destination cannot commit target rows and offset in one transaction",
        REASON_DEST_NOT_WIRED: "transactional offset commit is not wired for this writer",
        REASON_NO_LSN: "route has no durable log position to commit as the offset",
        REASON_CALLABLE: "callable sources have no durable log position",
    }.get(reason, "route is not eligible")


def require_exactly_once_sink(
    *,
    dest_type: str,
    has_primary_key: bool,
    write_mode: str = "upsert",
    allow_append_only: bool = False,
    has_lsn_column: bool | None = True,
    sync_mode: str = "cdc",
    dest_cfg: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """``require_exactly_once=true`` gate: return the EO posture or fail closed."""
    posture = classify_sink_exactly_once(
        dest_type=dest_type,
        has_primary_key=has_primary_key,
        write_mode=write_mode,
        allow_append_only=allow_append_only,
        has_lsn_column=True if has_lsn_column is None else has_lsn_column,
        sync_mode=sync_mode,
        dest_cfg=dest_cfg,
    )
    if posture.get("delivery_class") == DELIVERY_CLASS_EXACTLY_ONCE:
        return posture
    dest = _canonical_sink(dest_type) or "unknown"
    reason = str(posture.get("exactly_once_reason") or REASON_DEST_NOT_TXN)
    _logger.warning(
        "cdc_eos: require_exactly_once refused dest=%s reason=%s", dest, reason
    )
    raise ExactlyOnceRouteError(
        f"require_exactly_once=true but CDC destination '{dest}' cannot provide "
        f"exactly-once delivery ({reason}: {_refusal_detail(dest, reason)}). "
        "This route stays at-least-once. Use a transactional SQL sink "
        f"({', '.join(_EOS_CANONICAL_SINKS)}) with a primary key, or remove "
        "require_exactly_once.",
        reason=reason,
    )


def exactly_once_sink_scope() -> dict[str, Any]:
    """Honesty block: which sinks are exactly-once, and that it is not platform-wide."""
    return {
        "exactly_once_scope": "per_destination_transactional_sinks_only",
        "exactly_once_transactional_sinks": list(_EOS_CANONICAL_SINKS),
        "exactly_once_never_for": sorted(EOS_NON_TRANSACTIONAL_DESTS),
        "exactly_once_offset_table": WATERMARK_TABLE,
        "platform_exactly_once_claimed": PLATFORM_EXACTLY_ONCE_CLAIMED,
    }


def assert_requested_cdc_delivery(
    requested: str | None,
    *,
    sync_mode: str = "",
    dest_type: str = "",
    source_type: str = "",
    has_primary_key: bool = False,
    write_mode: str = "upsert",
    allow_append_only: bool = False,
    callable_source: bool = False,
    has_lsn_column: bool | None = True,
    dest_cfg: dict[str, Any] | None = None,
) -> str:
    """Normalize delivery. Exactly-once is opt-in and fail-closed on the route."""
    from services.execution_engine_contract import DeliveryGuaranteeError

    raw = normalize_delivery_guarantee(requested)
    if raw == DELIVERY_CLASS_AT_MOST_ONCE:
        raise DeliveryGuaranteeError(
            "at_most_once is not a selectable product guarantee — "
            "silent loss is incompatible with migration assurance."
        )
    if raw not in {DELIVERY_CLASS_AT_LEAST_ONCE, DELIVERY_CLASS_EXACTLY_ONCE}:
        raise DeliveryGuaranteeError(
            f"Unknown delivery guarantee {requested!r} — allowed: "
            f"at_least_once, exactly_once"
        )
    if raw == DELIVERY_CLASS_AT_LEAST_ONCE:
        return raw
    eligibility = classify_exactly_once_route(
        dest_type=dest_type,
        sync_mode=sync_mode,
        has_primary_key=has_primary_key,
        write_mode=write_mode,
        allow_append_only=allow_append_only,
        has_lsn_column=has_lsn_column,
        callable_source=callable_source,
        source_type=source_type,
        dest_cfg=dest_cfg,
    )
    if not eligibility.eligible:
        raise ExactlyOnceRouteError(
            "exactly_once is opt-in dest-owned watermark delivery and this "
            f"route is ineligible ({eligibility.reason}). "
            "Default remains at_least_once upsert. "
            + " ".join(eligibility.notes[:2]),
            reason=eligibility.reason,
        )
    return raw


def select_route_delivery(
    requested: str | None,
    *,
    sync_mode: str = "",
    dest_type: str = "",
    source_type: str = "",
    has_primary_key: bool = False,
    write_mode: str = "upsert",
    allow_append_only: bool = False,
    callable_source: bool = False,
    has_lsn_column: bool | None = True,
    dest_cfg: dict[str, Any] | None = None,
) -> str:
    """Resolve delivery for one route.

    ``auto`` (and an empty token) selects dest-owned exactly-once when the
    route can commit apply and the watermark in one transaction. Otherwise
    it stays at-least-once. An explicit pin is not rewritten. Exactly-once
    on an ineligible route still fails closed.
    """
    raw = (requested or "").strip().lower().replace("-", "_")
    if raw in {"eos", "exactlyonce"}:
        raw = DELIVERY_CLASS_EXACTLY_ONCE
    if raw in _AUTO_TOKENS:
        eligibility = classify_exactly_once_route(
            dest_type=dest_type,
            sync_mode=sync_mode,
            has_primary_key=has_primary_key,
            write_mode=write_mode,
            allow_append_only=allow_append_only,
            has_lsn_column=has_lsn_column,
            callable_source=callable_source,
            source_type=source_type,
            dest_cfg=dest_cfg,
        )
        if eligibility.eligible:
            return DELIVERY_CLASS_EXACTLY_ONCE
        return DELIVERY_CLASS_AT_LEAST_ONCE
    return assert_requested_cdc_delivery(
        raw,
        sync_mode=sync_mode,
        dest_type=dest_type,
        source_type=source_type,
        has_primary_key=has_primary_key,
        write_mode=write_mode,
        allow_append_only=allow_append_only,
        callable_source=callable_source,
        has_lsn_column=has_lsn_column,
        dest_cfg=dest_cfg,
    )


def operator_pinned_delivery(requested: str | None) -> bool:
    """True when the operator named a guarantee. ``auto`` / empty is not a pin."""
    raw = (requested or "").strip().lower().replace("-", "_")
    if raw in {"eos", "exactlyonce"}:
        raw = DELIVERY_CLASS_EXACTLY_ONCE
    return raw not in _AUTO_TOKENS


def delivery_for_batch(
    guarantee: str | None,
    resume_token: Any,
    *,
    pinned: bool,
) -> str:
    """One batch's delivery. Unpinned EOS without a log position stays at-least-once.

    ``auto`` may already have been rewritten to ``exactly_once`` because the
    contract declared ``cdc_position``. That declaration is not a captured
    LSN, GTID, SCN, or change-stream resume token. Query CDC and a snapshot
    page that has not captured a log position must not fail the job, and
    must not invent a position. An operator pin of ``exactly_once`` still
    fails closed.
    """
    raw = normalize_delivery_guarantee(guarantee)
    if raw != DELIVERY_CLASS_EXACTLY_ONCE:
        return DELIVERY_CLASS_AT_LEAST_ONCE
    if batch_lsn(resume_token):
        return DELIVERY_CLASS_EXACTLY_ONCE
    if pinned:
        require_batch_lsn(resume_token)
    return DELIVERY_CLASS_AT_LEAST_ONCE


def require_batch_lsn(resume_token: Any) -> str:
    lsn = batch_lsn(resume_token)
    if not lsn:
        raise ExactlyOnceRouteError(
            "exactly_once requires a durable LSN/GTID/SCN/resume token on "
            "every batch — refuse to commit a watermark without a position.",
            reason=REASON_NO_LSN,
        )
    return lsn


@dataclass
class InMemoryEosStore:
    """Crash-injectable dest watermark + PK sink for algorithm proofs."""

    rows: dict[str, dict[str, Any]] = field(default_factory=dict)
    watermarks: dict[str, EosWatermark] = field(default_factory=dict)
    apply_calls: int = 0
    commit_calls: int = 0
    rollback_calls: int = 0

    def read(self, stream_key: str) -> EosWatermark | None:
        return self.watermarks.get(stream_key)

    def commit_atomic(
        self,
        *,
        stream_key: str,
        incoming_lsn: str,
        batch_id: str,
        apply_fn: Callable[[], None],
        crash_after: str | None = None,
        writer_fence: int = 0,
    ) -> EosApplyResult:
        """BEGIN → fence → filter → apply → watermark → COMMIT, with optional crash."""
        current = self.watermarks.get(stream_key)
        dest_lsn = current.committed_lsn if current else None
        dest_fence = current.fence_epoch if current else 0
        dest_epoch = current.epoch if current else 0
        action, fence = decide_eos_apply(
            incoming_lsn=incoming_lsn,
            dest_lsn=dest_lsn,
            incoming_fence=writer_fence,
            dest_fence=dest_fence,
            dest_epoch=dest_epoch,
        )
        if action == "already_committed":
            return EosApplyResult(
                status="already_committed",
                committed_lsn=dest_lsn,
                batch_id=current.batch_id if current else batch_id,
                epoch=dest_epoch,
                already_committed=True,
                fence_epoch=fence,
            )
        staged_rows: dict[str, dict[str, Any]] | None = None
        try:
            staged_rows = {k: dict(v) for k, v in self.rows.items()}
            apply_fn()
            self.apply_calls += 1
            if crash_after == "after_apply_before_watermark":
                raise EosCrash(crash_after)
            prior_epoch = current.epoch if current else 0
            watermark = EosWatermark(
                stream_key=stream_key,
                committed_lsn=incoming_lsn,
                batch_id=batch_id,
                committed_at=datetime.now(timezone.utc).isoformat(),
                epoch=prior_epoch + 1,
                fence_epoch=fence,
                prev_lsn=dest_lsn,
            )
            if crash_after == "after_watermark_before_commit":
                raise EosCrash(crash_after)
            self.watermarks[stream_key] = watermark
            self.commit_calls += 1
            if crash_after == "after_commit_before_ack":
                raise EosCrash(crash_after)
            return EosApplyResult(
                status="applied",
                committed_lsn=incoming_lsn,
                batch_id=batch_id,
                epoch=watermark.epoch,
                fence_epoch=fence,
            )
        except EosCrash:
            if crash_after in {
                "after_apply_before_watermark",
                "after_watermark_before_commit",
            }:
                if staged_rows is not None:
                    self.rows = staged_rows
                self.rollback_calls += 1
            raise

    def upsert_row(self, pk: str, row: dict[str, Any]) -> None:
        from services.cdc_effectively_once import should_apply_pk_row

        existing = self.rows.get(pk)
        prior = existing.get(DF_LSN_COL) if existing else None
        decision = should_apply_pk_row(
            existing_lsn=prior, incoming_lsn=row.get(DF_LSN_COL)
        )
        if decision.applied:
            self.rows[pk] = dict(row)


def chaos_crash_before_commit_then_retry(
    *,
    pk: str = "1",
    stream_key: str = "s|db|t",
) -> InMemoryEosStore:
    """Apply once, crash before dest commit, retry — row and watermark land once."""
    store = InMemoryEosStore()

    def apply_v(value: str, lsn: str) -> Callable[[], None]:
        def _fn() -> None:
            store.upsert_row(pk, {"id": pk, "v": value, DF_LSN_COL: lsn})

        return _fn

    try:
        store.commit_atomic(
            stream_key=stream_key,
            incoming_lsn="0/100",
            batch_id="b1",
            apply_fn=apply_v("first", "0/100"),
            crash_after="after_apply_before_watermark",
        )
    except EosCrash:
        pass
    store.commit_atomic(
        stream_key=stream_key,
        incoming_lsn="0/100",
        batch_id="b1-retry",
        apply_fn=apply_v("first", "0/100"),
    )
    return store


def chaos_crash_after_commit_redelivery(
    *,
    pk: str = "1",
    stream_key: str = "s|db|t",
) -> InMemoryEosStore:
    """Dest commit succeeds, source ack fails, redelivery is already_committed."""
    store = InMemoryEosStore()

    def apply_v(value: str, lsn: str) -> Callable[[], None]:
        def _fn() -> None:
            store.upsert_row(pk, {"id": pk, "v": value, DF_LSN_COL: lsn})

        return _fn

    try:
        store.commit_atomic(
            stream_key=stream_key,
            incoming_lsn="0/200",
            batch_id="b2",
            apply_fn=apply_v("new", "0/200"),
            crash_after="after_commit_before_ack",
        )
    except EosCrash:
        pass
    store.commit_atomic(
        stream_key=stream_key,
        incoming_lsn="0/200",
        batch_id="b2-redeliver",
        apply_fn=apply_v("dup", "0/200"),
    )
    return store


def route_declares_log_position(stream_contracts: list[Any] | None) -> bool:
    """True only when every selected contract declares a change-stream position.

    ``modification_timestamp``, ``monotonic_sequence``, ``insert_only``, and a
    blank declaration are not an LSN/GTID/SCN. Exactly-once compares those
    positions. A route that has not declared ``cdc_position`` stays
    at-least-once. One non-log stream keeps the whole route there: the
    request carries one delivery guarantee.
    """
    saw = False
    for raw in stream_contracts or []:
        if isinstance(raw, dict):
            if raw.get("selected", True) is False:
                continue
            semantics = raw.get("cursor_semantics") or ""
        else:
            if getattr(raw, "selected", True) is False:
                continue
            semantics = getattr(raw, "cursor_semantics", "") or ""
        saw = True
        token = str(semantics).strip().lower().replace("-", "_").replace(" ", "_")
        if token != "cdc_position":
            return False
    return saw


def route_has_cdc_pk(stream_contracts: list[Any] | None, primary_key: str = "") -> bool:
    if (primary_key or "").strip():
        return True
    for raw in stream_contracts or []:
        if not isinstance(raw, dict):
            pk = getattr(raw, "primary_key", "") or ""
            selected = getattr(raw, "selected", True)
        else:
            pk = raw.get("primary_key") or ""
            selected = raw.get("selected", True)
        if selected is False:
            continue
        if str(pk).strip():
            return True
    return False


def dest_allow_append_only(destination: Any) -> bool:
    extra = getattr(destination, "extra", None)
    if isinstance(extra, dict) and extra.get("allow_append_only"):
        return True
    cfg = getattr(destination, "config", None)
    if isinstance(cfg, dict) and cfg.get("allow_append_only"):
        return True
    return False


def dest_require_exactly_once(destination: Any, dest_cfg: dict[str, Any] | None = None) -> bool:
    """``require_exactly_once=true`` on the destination (extra, config, or cfg)."""
    sources = (getattr(destination, "extra", None), getattr(destination, "config", None), dest_cfg)
    return any(
        cfg_truthy(src, "require_exactly_once", "cdc_require_exactly_once")
        for src in sources
        if isinstance(src, dict)
    )


def cfg_truthy(cfg: dict[str, Any] | None, *keys: str) -> bool:
    """True when any key is ``True`` or a truthy string ("1", "true", "yes", "on")."""
    raw = cfg or {}
    for key in keys:
        val = raw.get(key)
        if val is True:
            return True
        if isinstance(val, str) and val.strip().lower() in {"1", "true", "yes", "on"}:
            return True
    return False


def apply_require_exactly_once(
    delivery_guarantee: str | None, *, required: bool, pinned: bool = False
) -> str | None:
    """Promote delivery to exactly_once when the pipeline requires it.

    An explicit at_least_once pin contradicts ``require_exactly_once`` and
    fails closed instead of silently downgrading.
    """
    if not required:
        return delivery_guarantee
    raw = normalize_delivery_guarantee(delivery_guarantee)
    if pinned and raw == DELIVERY_CLASS_AT_LEAST_ONCE:
        raise ExactlyOnceRouteError(
            "require_exactly_once=true conflicts with an explicit "
            "delivery_guarantee=at_least_once pin. Remove one of them.",
            reason="exactly_once_conflicting_pin",
        )
    return DELIVERY_CLASS_EXACTLY_ONCE


def preflight_delivery_gate(
    *,
    sync_mode: str,
    dest_type: str,
    delivery_guarantee: str | None = None,
    has_primary_key: bool = False,
    allow_append_only: bool = False,
    callable_source: bool = False,
    source_type: str = "",
    has_lsn_column: bool | None = True,
    dest_cfg: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    """Validate-time EOS gate. Absent when the route is not CDC and did not opt in."""
    raw = (delivery_guarantee or "").strip().lower().replace("-", "_")
    if raw in {"eos", "exactlyonce"}:
        raw = DELIVERY_CLASS_EXACTLY_ONCE
    mode = (sync_mode or "").strip().lower().replace("-", "_")
    is_cdc = mode in {"cdc", "cdc_incremental"}
    if raw in _AUTO_TOKENS:
        eligibility = classify_exactly_once_route(
            dest_type=dest_type,
            sync_mode=sync_mode,
            has_primary_key=has_primary_key,
            allow_append_only=allow_append_only,
            callable_source=callable_source,
            source_type=source_type,
            has_lsn_column=has_lsn_column,
            dest_cfg=dest_cfg,
        )
        if eligibility.eligible:
            details = eligibility.to_dict()
            details["delivery_guarantee"] = DELIVERY_CLASS_EXACTLY_ONCE
            details["selected_by"] = "route_default"
            return {
                "id": "g16_cdc_delivery",
                "status": "pass",
                "message": (
                    "This route can commit apply and the watermark together "
                    "(dest-owned exactly-once) once the source change log is "
                    "readable. Until that log is readable, delivery stays "
                    "at-least-once upsert."
                ),
                "duration_ms": 0,
                "details": details,
            }
        if not is_cdc:
            return None
        details = eligibility.to_dict()
        details["delivery_guarantee"] = DELIVERY_CLASS_AT_LEAST_ONCE
        details["selected_by"] = "route_default"
        return {
            "id": "g16_cdc_delivery",
            "status": "pass",
            "message": (
                "CDC stays at-least-once upsert "
                f"({eligibility.reason}). Dest-owned exactly-once is the "
                "default only when this route can commit apply and the "
                "watermark together."
            ),
            "duration_ms": 0,
            "details": details,
        }
    requested = raw or DELIVERY_CLASS_AT_LEAST_ONCE
    if requested != DELIVERY_CLASS_EXACTLY_ONCE and not is_cdc:
        return None
    if requested != DELIVERY_CLASS_EXACTLY_ONCE:
        return {
            "id": "g16_cdc_delivery",
            "status": "pass",
            "message": (
                "Operator pinned at-least-once upsert. Dest-owned exactly-once "
                "stays available when this route can commit apply and the "
                "watermark together. The platform does not claim it for every route."
            ),
            "duration_ms": 0,
            "details": {
                "delivery_guarantee": DELIVERY_CLASS_AT_LEAST_ONCE,
                "platform_claimed": PLATFORM_EXACTLY_ONCE_CLAIMED,
                "algorithm": ALGORITHM,
                "selected_by": "operator_pin",
            },
        }
    eligibility = classify_exactly_once_route(
        dest_type=dest_type,
        sync_mode=sync_mode,
        has_primary_key=has_primary_key,
        allow_append_only=allow_append_only,
        callable_source=callable_source,
        source_type=source_type,
        has_lsn_column=has_lsn_column,
        dest_cfg=dest_cfg,
    )
    details = eligibility.to_dict()
    details["delivery_guarantee"] = DELIVERY_CLASS_EXACTLY_ONCE
    if eligibility.eligible:
        return {
            "id": "g16_cdc_delivery",
            "status": "pass",
            "message": (
                "exactly_once dest-owned watermark is eligible on this route "
                "(not platform-wide)"
            ),
            "duration_ms": 0,
            "details": details,
        }
    return {
        "id": "g16_cdc_delivery",
        "status": "block",
        "message": (
            f"exactly_once refused ({eligibility.reason}) — "
            "default remains at-least-once upsert"
        ),
        "duration_ms": 0,
        "details": details,
    }
