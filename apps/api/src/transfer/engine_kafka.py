"""Kafka-source run policy for the transfer engine.

Where a Kafka source reads from and when its consumer-group offsets move:
the engine stamps the route's group and start position on the source endpoint
before anything reads, and commits the group once the job is accepted.
"""

from __future__ import annotations

from typing import Any

from .adapters import resolve_connector_config


def stamp_kafka_source(request: Any) -> None:
    """Stamp a Kafka source with its consumer group and start position.

    D84 — a source without a configured group reads under its route's, so the
    peek, the stream and the accept-time commit all name the same group and two
    pipelines on one connector never share (and rebalance) one group (D87).

    D151 — only an incremental run continues from the group's committed
    offsets. A full refresh re-reads the topic from the start: resuming at the
    position an earlier run committed loaded 0 rows on every run after the
    first.
    """
    from connectors.kafka_reader import (
        KAFKA_ROUTE_GROUP_KEY,
        KAFKA_START_KEY,
        configured_kafka_group_id,
        kafka_route_group_id,
    )
    from services.copy_kafka_common import kafka_family_name
    from services.sync_cursor import (
        requires_incremental,
        resolve_effective_sync_mode,
        resolve_sync_contract,
    )

    source = request.source
    if kafka_family_name(str(source.format or "")) != "kafka":
        return
    extra = dict(source.extra or {})
    contract = resolve_sync_contract(getattr(request, "stream_contracts", None))
    effective = resolve_effective_sync_mode(
        request.sync_mode, contract.sync_mode if contract else None
    )
    extra[KAFKA_START_KEY] = "committed" if requires_incremental(effective) else "earliest"
    if not configured_kafka_group_id(extra):
        extra[KAFKA_ROUTE_GROUP_KEY] = kafka_route_group_id(source, request.destination)
    source.extra = extra


def kafka_nothing_past_committed(request: Any, total_rows: Any) -> bool:
    """D151 — an incremental Kafka run with no message past the group's offset.

    The peek reads from the committed position to the run's frozen log end.
    Reaching that end with nothing read is a correct no-op run, as the batch
    path's cursor bound already treats it. Handing the gates a run with no
    columns failed it as a "fidelity collapse" on every incremental tick in
    which the topic had not changed.
    """
    from connectors.kafka_reader import configured_kafka_start
    from services.copy_kafka_common import kafka_family_name

    source = request.source
    if total_rows != 0 or kafka_family_name(str(source.format or "")) != "kafka":
        return False
    # stamp_kafka_source wrote where this run starts; only an incremental run
    # starts at the committed position.
    return configured_kafka_start({"extra": dict(source.extra or {})}) == "committed"


#: The broker envelope column that carries a message's partition offset.
KAFKA_OFFSET_CURSOR = "_kafka_offset"


def kafka_unpageable_cursor(source_type: Any, cursor_field: str) -> str:
    """Refusal when a Kafka incremental plan pages on a payload column (D404).

    The consumer-group offset is the cursor. A topic has no SQL seek, so a
    column such as ``updated_at`` cannot be paged and must be refused while
    the plan is built, not after the first run has started. ``_kafka_offset``
    is the broker position the reader already understands. No column cursor
    is not a refusal: each run appends the messages past the committed offset.
    """
    from services.copy_kafka_common import kafka_family_name

    if kafka_family_name(str(source_type or "")) != "kafka":
        return ""
    field = (cursor_field or "").strip()
    # Only the broker envelope column is the offset. A payload field that
    # happens to be called ``offset`` is message data like any other.
    if not field or field.lower() == KAFKA_OFFSET_CURSOR:
        return ""
    return (
        f"Kafka cannot page an incremental read on cursor {field!r}. "
        "With no column cursor, the consumer-group offset is the cursor and "
        "each run appends the new messages. Remove this column cursor, or "
        "run the sync as full refresh."
    )


def kafka_run_cursor(source_type: Any, incremental: bool, cursor_field: str) -> str:
    """The column cursor an Execute pages on, for the same rule the plan used (D404).

    Kafka: a payload column is refused before anything is read (the plan's
    sync-contract gate refuses it with the same text), and a declared
    ``_kafka_offset`` is the consumer-group offset itself, so the run reads
    from the committed position with no column watermark. Paging the envelope
    column as a SQL cursor refused at Execute what the plan had passed ("cannot
    page ... without a unique tie-break"), and its per-partition values cannot
    bound a multi-partition read anyway. Any other source keeps its cursor.
    """
    field = (cursor_field or "").strip()
    refusal = kafka_unpageable_cursor(source_type, field) if incremental else ""
    if refusal:
        raise ValueError(refusal)
    from services.copy_kafka_common import kafka_family_name

    if kafka_family_name(str(source_type or "")) == "kafka" and field.lower() == KAFKA_OFFSET_CURSOR:
        return ""
    return field


def kafka_offsets_bound_the_read(source_type: Any, source_cfg: Any) -> bool:
    """True when a Kafka source's consumer-group offsets already bound this read.

    An incremental Kafka run starts at the group's committed offset on every
    partition, so the delta is exactly the messages past those offsets. A
    row-level cursor watermark on top of that is wrong: ``_kafka_offset`` is
    per partition, so on a multi-partition topic the max offset one partition
    reached is past another partition's new messages, and the client-side bound
    dropped them while the run still committed past them (lost for good).
    """
    from connectors.kafka_reader import configured_kafka_start
    from services.copy_kafka_common import kafka_family_name

    if kafka_family_name(str(source_type or "")) != "kafka":
        return False
    cfg = source_cfg if isinstance(source_cfg, dict) else {}
    return configured_kafka_start(cfg) == "committed"


def commit_kafka_offsets_on_accept(request: Any, dest_summary: dict) -> None:
    """D85 — commit Kafka consumer-group offsets once, only on acceptance.

    Called on the success path after reconcile passed and the destination
    committed. During the run, ``stream`` accumulates the per-partition end
    offsets in ``dest_summary['kafka_offsets']`` and never commits; a failed or
    cancelled run leaves the broker position untouched so the next run
    re-reads every uncommitted message (at-least-once).
    """
    kafka_commit = dest_summary.get("kafka_offsets") or {}
    pending = kafka_commit.get("pending_offsets") or []
    if (request.source.format or "") != "kafka" or not pending:
        return
    try:
        from connectors.kafka_reader import commit_kafka_offsets

        commit_kafka_offsets(
            resolve_connector_config(request.source),
            {
                "group_id": kafka_commit.get("group_id"),
                "topic": kafka_commit.get("topic"),
                "pending_offsets": pending,
            },
        )
    except Exception as exc:
        from services.execution_engine_contract import (
            kafka_offset_commit_must_fail_closed,
        )

        raise kafka_offset_commit_must_fail_closed(exc) from exc
    kafka_commit["committed"] = True
    kafka_commit["committed_offsets"] = [dict(item) for item in pending]
    dest_summary["kafka_offsets"] = kafka_commit


def commit_kafka_offsets_landed_on_failure(request: Any, exc: BaseException, *, restored: Any = False) -> None:
    """Commit a failed Kafka run's offsets up to the last page it kept (D286 review).

    A strict reject on page 3 of an incremental append left pages 1-2 in the
    destination but the group offsets at the start, so the next run re-read and
    re-appended them (every row twice). D85 stays: nothing past what landed is
    committed. The stream stamps ``exc.kafka_landed_offsets`` only for a mode
    that keeps earlier pages and an undo that removed nothing; its offsets are
    those of the contiguous prefix of applied pages (a parallel destination may
    also have written pages past the failed one: those are re-read, never
    skipped). This runs after the engine's own rollback
    (:func:`engine_finish._settle_backup_after_error`, ``_settle_blocked_write``),
    so a restored backup or a multi-table undo commits nothing. A commit error
    keeps the failure (and the at-least-once re-read) and is named on it.
    Never raises.
    """
    landed = getattr(exc, "kafka_landed_offsets", None)
    if (
        not isinstance(landed, dict)
        or (request.source.format or "") != "kafka"
        or restored
        or getattr(exc, "multi_stream_undo", None)
        or getattr(exc, "overwrite_restore", None)
    ):
        return
    pending = landed.get("pending_offsets") or []
    exc.args = tuple(_landed_wording(arg, None, landed.get("rows_kept")) for arg in exc.args)
    try:
        from connectors.kafka_reader import commit_kafka_offsets

        commit_kafka_offsets(
            resolve_connector_config(request.source),
            {k: landed.get(k) for k in ("group_id", "topic", "pending_offsets")},
        )
    except Exception as commit_exc:  # noqa: BLE001 - the run's own failure must surface
        exc.args = (*exc.args, f"Committing the offsets of the pages written failed ({type(commit_exc).__name__}).")
        return
    exc.args = tuple(_landed_wording(arg, pending, None) for arg in exc.args)
    setattr(exc, "kafka_committed_offsets", [dict(item) for item in pending])


def _landed_wording(arg: Any, pending: list | None, kept: Any) -> Any:
    """Restate a failed run's message for the pages it kept (D286 review).

    "strict error policy blocks partial write" read as "nothing landed" while
    an append run kept its earlier pages; and the offset note said nothing was
    committed. Overwrite and undone runs never reach here and keep the wording.
    """
    if not isinstance(arg, str):
        return arg
    if pending is not None and arg.startswith("Kafka consumer offsets NOT committed"):
        return (f"Kafka consumer offsets committed through the last page written in order (committed: "
                f"{pending}); the next run re-reads from there.")
    if isinstance(kept, int) and "strict error policy blocks partial write" in arg:
        return arg.replace(
            "strict error policy blocks partial write",
            f"strict error policy stopped the run at this page ({kept:,} row(s) this run wrote were kept)",
            1,
        )
    return arg
