"""CDC dest-owned watermark exactly-once — algorithm + sqlite proofs.

Named fixture: tests/fixtures/cdc_exactly_once_matrix.json
"""

from __future__ import annotations

import json
import sqlite3
import sys
import tempfile
import uuid
from pathlib import Path

import pytest

_API_ROOT = Path(__file__).resolve().parents[1]
if str(_API_ROOT) not in sys.path:
    sys.path.insert(0, str(_API_ROOT))

from connectors.cdc_eos_sql import (  # noqa: E402
    apply_change_batch_exactly_once,
    apply_eos_bundle,
    dest_engine_count,
    dest_watermark_lsn,
    dest_watermark_view,
    open_eos_session,
)
from connectors.lsn_guards import DF_LSN_COL  # noqa: E402
from services.cdc_engine import ChangeBatch  # noqa: E402
from services.cdc_exactly_once import (  # noqa: E402
    ALGORITHM,
    PLATFORM_EXACTLY_ONCE_CLAIMED,
    PROTOCOL,
    WATERMARK_TABLE,
    REASON_APPEND,
    REASON_BUNDLE_LSN,
    REASON_CHECKSUM,
    REASON_DEST_NOT_TXN,
    REASON_DEST_NOT_WIRED,
    REASON_NO_LSN,
    REASON_NOT_CDC,
    REASON_OK,
    REASON_STALE_REPLAY,
    REASON_STALE_SEQ,
    REASON_UNVERIFIED,
    EosBundleStream,
    EosCrash,
    ExactlyOnceRouteError,
    REASON_STALE_FENCE,
    already_committed,
    assert_requested_cdc_delivery,
    assert_writer_fence,
    clamp_job_resume_to_dest,
    combine_change_batch,
    chaos_crash_after_commit_redelivery,
    chaos_crash_before_commit_then_retry,
    classify_exactly_once_route,
    assert_bundle_members_reached,
    dest_owned_stream_wins,
    dest_owned_chunk_closed,
    dest_owned_window_closed,
    decide_eos_apply,
    extract_snapshot_window_id,
    filter_snapshot_rows_after_dest_hi,
    apply_dest_keyset_to_signal,
    merge_dest_snapshot_progress,
    persist_dest_keyset_on_signal,
    plan_open_session,
    assert_cdc_eos_quarantine_replay,
    assert_quarantine_replay_allowed,
    DestWmView,
    eos_stream_key,
    assert_apply_seq_monotonic,
    load_reduce_into_dest,
    next_apply_seq,
    verify_dest_commit,
)
from services.execution_engine_contract import (  # noqa: E402
    DeliveryGuaranteeError,
    assert_delivery_guarantee_allowed,
    execution_contract_dict,
)

MATRIX_PATH = _API_ROOT / "tests" / "fixtures" / "cdc_exactly_once_matrix.json"


def _batch(lsn: str, *, inserts=None, updates=None, deletes=None) -> ChangeBatch:
    return ChangeBatch(
        inserts=list(inserts or []),
        updates=list(updates or []),
        deletes=list(deletes or []),
        resume_token={"lsn": lsn},
    )


def test_platform_never_claims_all_cdc_is_exactly_once() -> None:
    assert PLATFORM_EXACTLY_ONCE_CLAIMED is False
    blob = execution_contract_dict()
    assert blob["delivery_default"] == "at_least_once"
    assert blob["never_claim_exactly_once"] is True
    assert blob["capabilities"]["exactly_once"]["available"] is True
    assert blob["capabilities"]["exactly_once"]["platform_claimed"] is False
    assert "exactly_once" in blob["selectable_delivery"]
    assert assert_delivery_guarantee_allowed("exactly_once") == "exactly_once"
    with pytest.raises(DeliveryGuaranteeError):
        assert_delivery_guarantee_allowed("at_most_once")


def test_unpinned_batch_without_a_log_position_stays_at_least_once() -> None:
    from services.cdc_exactly_once import (
        ExactlyOnceRouteError,
        delivery_for_batch,
        operator_pinned_delivery,
    )

    snapshot = {"phase": "snapshot", "table": "orders", "offset": 1}
    assert operator_pinned_delivery("auto") is False
    assert operator_pinned_delivery("") is False
    assert operator_pinned_delivery("exactly_once") is True
    assert delivery_for_batch("exactly_once", snapshot, pinned=False) == "at_least_once"
    assert delivery_for_batch("exactly_once", None, pinned=False) == "at_least_once"
    assert (
        delivery_for_batch(
            "exactly_once",
            {"file": "mysql-bin.000001", "pos": 4, "gtid": "uuid:1-9"},
            pinned=False,
        )
        == "exactly_once"
    )
    with pytest.raises(ExactlyOnceRouteError, match="durable LSN"):
        delivery_for_batch("exactly_once", snapshot, pinned=True)


def test_classify_fail_closed_ineligible_routes() -> None:
    csv = classify_exactly_once_route(
        dest_type="csv", sync_mode="cdc", has_primary_key=True
    )
    assert csv.eligible is False
    assert csv.reason == REASON_DEST_NOT_TXN

    pg = classify_exactly_once_route(
        dest_type="postgresql", sync_mode="cdc", has_primary_key=True
    )
    assert pg.eligible is True
    assert pg.reason == REASON_OK
    assert pg.wired is True
    assert pg.algorithm == ALGORITHM

    append = classify_exactly_once_route(
        dest_type="sqlite",
        sync_mode="cdc",
        has_primary_key=True,
        allow_append_only=True,
    )
    assert append.reason == REASON_APPEND

    refresh = classify_exactly_once_route(
        dest_type="sqlite", sync_mode="full_refresh_overwrite", has_primary_key=True
    )
    assert refresh.reason == REASON_NOT_CDC

    ok = classify_exactly_once_route(
        dest_type="sqlite", sync_mode="cdc", has_primary_key=True
    )
    assert ok.eligible is True
    assert ok.reason == REASON_OK
    assert ok.wired is True

    azure = classify_exactly_once_route(
        dest_type="azure_sql_database", sync_mode="cdc", has_primary_key=True
    )
    assert azure.eligible is True
    assert azure.wired is True

    duck = classify_exactly_once_route(
        dest_type="duckdb", sync_mode="cdc", has_primary_key=True
    )
    assert duck.eligible is True
    assert duck.wired is True


def test_auto_selects_exactly_once_only_when_the_route_can_commit() -> None:
    from services.cdc_exactly_once import select_route_delivery

    assert (
        select_route_delivery(
            "auto",
            sync_mode="cdc",
            dest_type="postgresql",
            has_primary_key=True,
        )
        == "exactly_once"
    )
    assert (
        select_route_delivery(
            None,
            sync_mode="cdc",
            dest_type="csv",
            has_primary_key=True,
        )
        == "at_least_once"
    )
    assert (
        select_route_delivery(
            "at_least_once",
            sync_mode="cdc",
            dest_type="postgresql",
            has_primary_key=True,
        )
        == "at_least_once"
    )
    assert (
        select_route_delivery(
            "auto",
            sync_mode="full_refresh_overwrite",
            dest_type="postgresql",
            has_primary_key=True,
        )
        == "at_least_once"
    )
    with pytest.raises(ExactlyOnceRouteError) as exc:
        select_route_delivery(
            "exactly_once",
            sync_mode="cdc",
            dest_type="csv",
            has_primary_key=True,
        )
    assert exc.value.reason == REASON_DEST_NOT_TXN


def test_auto_refuses_exactly_once_without_a_log_position() -> None:
    from services.cdc_exactly_once import route_declares_log_position, select_route_delivery

    timestamp = [{
        "name": "orders",
        "selected": True,
        "primary_key": "id",
        "cursor_semantics": "modification_timestamp",
    }]
    log = [{
        "name": "orders",
        "selected": True,
        "primary_key": "id",
        "cursor_semantics": "cdc_position",
    }]
    assert route_declares_log_position(timestamp) is False
    assert route_declares_log_position(log) is True
    assert route_declares_log_position([]) is False
    assert (
        select_route_delivery(
            "auto",
            sync_mode="cdc",
            dest_type="postgresql",
            has_primary_key=True,
            has_lsn_column=False,
        )
        == "at_least_once"
    )
    with pytest.raises(ExactlyOnceRouteError) as exc:
        select_route_delivery(
            "exactly_once",
            sync_mode="cdc",
            dest_type="postgresql",
            has_primary_key=True,
            has_lsn_column=False,
        )
    assert exc.value.reason == REASON_NO_LSN


def test_assert_requested_refuses_ineligible_exactly_once() -> None:
    assert (
        assert_requested_cdc_delivery("at_least_once", sync_mode="cdc", dest_type="csv")
        == "at_least_once"
    )
    with pytest.raises(ExactlyOnceRouteError) as exc:
        assert_requested_cdc_delivery(
            "exactly_once",
            sync_mode="cdc",
            dest_type="csv",
            has_primary_key=True,
        )
    assert exc.value.reason == REASON_DEST_NOT_TXN
    assert (
        assert_requested_cdc_delivery(
            "exactly_once",
            sync_mode="cdc",
            dest_type="sqlite",
            has_primary_key=True,
        )
        == "exactly_once"
    )


def test_already_committed_compare() -> None:
    assert already_committed("0/100", "0/200") is True
    assert already_committed("0/200", "0/200") is True
    assert already_committed("0/300", "0/200") is False
    assert already_committed("0/100", None) is False


def test_dest_authoritative_resume_rewinds_job_ahead() -> None:
    """Honoring a job cursor ahead of dest would skip uncommitted LSNs."""
    resume, proof = clamp_job_resume_to_dest({"lsn": "0/500"}, "0/200")
    assert proof["clamped"] is True
    assert proof["reason"] == "job_ahead_rewound_to_dest"
    assert resume["lsn"] == "0/200"


def test_dest_authoritative_resume_fast_forwards_job_behind() -> None:
    resume, proof = clamp_job_resume_to_dest("0/100", "0/300")
    assert proof["clamped"] is True
    assert proof["reason"] == "job_behind_fast_forward_to_dest"
    assert resume == "0/300"


def test_open_keeps_dest_fence_when_incoming_is_unleased() -> None:
    """A second CDC run opens before the lease exists (incoming fence 0).

    The dest already stored the previous lease generation. Open must keep
    that fence. Apply still refuses a positive generation below it.
    """
    dest = DestWmView(committed_lsn="0/20", fence_epoch=4, apply_seq=2)
    opened = plan_open_session(dest=dest, incoming_fence=0, job_resume={"lsn": "0/20"})
    assert opened.fence_epoch == 4
    assert opened.fence_raised is False
    with pytest.raises(ExactlyOnceRouteError):
        plan_open_session(dest=dest, incoming_fence=3, job_resume={"lsn": "0/20"})


def test_stale_writer_fence_refuses_zombie() -> None:
    assert_writer_fence(5, 5)
    assert_writer_fence(6, 5)
    assert_writer_fence(0, 0)
    with pytest.raises(ExactlyOnceRouteError) as exc:
        assert_writer_fence(3, 5)
    assert exc.value.reason == REASON_STALE_FENCE


def test_decide_handoff_skips_checksum() -> None:
    action, fence = decide_eos_apply(
        incoming_lsn="0/10",
        dest_lsn="0/10",
        incoming_phase="streaming",
        dest_phase="snapshot",
        incoming_checksum="aaa",
        dest_checksum="bbb",
        incoming_fence=1,
        dest_fence=1,
    )
    assert action == "handoff_phase"
    assert fence == 1


def test_dest_owned_stream_wins_skips_incremental_after_stream() -> None:
    assert dest_owned_stream_wins(
        incoming_phase="snapshot",
        dest_phase="streaming",
        incoming_lsn="0/10",
        dest_lsn="0/10",
        incremental_snapshot=True,
    )
    action, _fence = decide_eos_apply(
        incoming_lsn="0/10",
        dest_lsn="0/10",
        incoming_phase="snapshot",
        dest_phase="streaming",
        incremental_snapshot=True,
        incoming_checksum="snap",
        dest_checksum="stream",
    )
    assert action == "stream_wins_skip"


def test_dest_owned_window_closed_skips_same_window_id() -> None:
    assert dest_owned_window_closed(
        incoming_window_id="sig:aaaa", dest_window_id="sig:aaaa"
    )
    assert not dest_owned_window_closed(
        incoming_window_id="sig:bbbb", dest_window_id="sig:aaaa"
    )
    token = {
        "lsn": "0/50",
        "incremental_snapshot": True,
        "snapshot_window": {"window_id": "sig:aaaa"},
    }
    assert extract_snapshot_window_id(token) == "sig:aaaa"
    action, _fence = decide_eos_apply(
        incoming_lsn="0/50",
        dest_lsn="0/40",
        incoming_phase="snapshot",
        dest_phase="snapshot",
        incremental_snapshot=True,
        incoming_window_id="sig:aaaa",
        dest_window_id="sig:aaaa",
    )
    assert action == "window_closed_skip"


def test_dest_owned_chunk_closed_same_signal_new_window_id() -> None:
    from services.keyset_pagination import compare_keyset_bookmark

    assert compare_keyset_bookmark("99", "200") == -1
    assert dest_owned_chunk_closed(
        incoming_signal_id="sig-1",
        dest_signal_id="sig-1",
        incoming_last_pk="m",
        dest_last_pk="m",
    )
    with pytest.raises(ValueError, match="snapshot.*bookmark.*ordering"):
        dest_owned_chunk_closed(
            incoming_signal_id="sig-1",
            dest_signal_id="sig-1",
            incoming_last_pk="99",
            dest_last_pk="200",
        )
    assert not dest_owned_chunk_closed(
        incoming_signal_id="sig-1",
        dest_signal_id="sig-1",
        incoming_last_pk="z",
        dest_last_pk="m",
    )
    assert not dest_owned_chunk_closed(
        incoming_signal_id="sig-2",
        dest_signal_id="sig-1",
        incoming_last_pk="m",
        dest_last_pk="m",
    )
    action, _fence = decide_eos_apply(
        incoming_lsn="0/60",
        dest_lsn="0/50",
        incoming_phase="snapshot",
        dest_phase="snapshot",
        incremental_snapshot=True,
        incoming_window_id="sig-1:bbbb",
        dest_window_id="sig-1:aaaa",
        incoming_signal_id="sig-1",
        dest_signal_id="sig-1",
        incoming_last_pk="m",
        dest_last_pk="m",
    )
    assert action == "chunk_closed_skip"
    kept = filter_snapshot_rows_after_dest_hi(
        [{"id": "a"}, {"id": "m"}, {"id": "z"}],
        pk_cols=["id"],
        dest_last_pk="m",
    )
    assert [r["id"] for r in kept] == ["z"]
    kept_incomparable = filter_snapshot_rows_after_dest_hi(
        [{"id": "a"}],
        pk_cols=["id"],
        dest_last_pk="a\x1fz",
    )
    assert [r["id"] for r in kept_incomparable] == ["a"]
    assert not dest_owned_chunk_closed(
        incoming_signal_id="sig-1",
        dest_signal_id="sig-1",
        incoming_last_pk="a\x1fb",
        dest_last_pk="m",
    )


def test_snapshot_progress_preserves_exact_bookmark() -> None:
    from connectors.postgresql_change_stream import encode_pg_resume_token
    from services.cdc_exactly_once import (
        extract_snapshot_last_pk,
        next_dest_snapshot_progress,
    )

    token = encode_pg_resume_token("s", phase="snapshot", last_pk=" x | y ", table="t")
    assert extract_snapshot_last_pk(token) == " x | y "
    assert extract_snapshot_last_pk(
        encode_pg_resume_token("s", phase="snapshot", last_pk="a\x1fb%", table="t")
    ) == "a\x1fb%"
    assert extract_snapshot_last_pk({"last_pk": " x "}) == " x "
    assert extract_snapshot_last_pk({"last_pk": 0}) == "0"
    assert extract_snapshot_last_pk({"phase": "snapshot", "last_id": " x "}) == " x "
    assert extract_snapshot_last_pk({"snapshot_window": {"last_pk": " "}}) == " "
    assert next_dest_snapshot_progress(
        incoming_signal_id="sig",
        dest_signal_id="",
        incoming_last_pk=" x ",
        dest_last_pk="",
    ) == ("sig", " x ")
    assert filter_snapshot_rows_after_dest_hi(
        [{"id": " x "}, {"id": " x  "}, {"id": "x"}],
        pk_cols=["id"],
        dest_last_pk=" x ",
    ) == [{"id": " x  "}, {"id": "x"}]


def test_snapshot_progress_refuses_numeric_and_text_order_disagreement() -> None:
    import sqlite3
    from contextlib import closing

    from services.cdc_exactly_once import next_dest_snapshot_progress

    with closing(sqlite3.connect(":memory:")) as conn:
        assert conn.execute("SELECT ? > ? COLLATE BINARY", ("2", "10")).fetchone()[0] == 1
    with pytest.raises(ValueError, match="snapshot.*bookmark.*ordering"):
        dest_owned_chunk_closed(
            incoming_signal_id="sig", dest_signal_id="sig",
            incoming_last_pk="2", dest_last_pk="10",
        )
    with pytest.raises(ValueError, match="snapshot.*bookmark.*ordering"):
        filter_snapshot_rows_after_dest_hi(
            [{"id": "2"}], pk_cols=["id"], dest_last_pk="10",
        )
    with pytest.raises(ValueError, match="snapshot.*bookmark.*ordering"):
        next_dest_snapshot_progress(
            incoming_signal_id="sig", dest_signal_id="sig",
            incoming_last_pk="2", dest_last_pk="10",
        )
    with pytest.raises(ValueError, match="snapshot.*bookmark.*ordering"):
        dest_owned_chunk_closed(
            incoming_signal_id="sig", dest_signal_id="sig",
            incoming_last_pk="west\x1f2", dest_last_pk="west\x1f10",
        )
    with pytest.raises(ValueError, match="snapshot.*bookmark.*ordering"):
        dest_owned_chunk_closed(
            incoming_signal_id="sig", dest_signal_id="sig",
            incoming_last_pk="01", dest_last_pk="1",
        )
    assert not dest_owned_chunk_closed(
        incoming_signal_id="new", dest_signal_id="old",
        incoming_last_pk="2", dest_last_pk="10",
    )
    assert dest_owned_chunk_closed(
        incoming_signal_id="sig", dest_signal_id="sig",
        incoming_last_pk="10", dest_last_pk="20",
    )


def test_sqlite_eos_ambiguous_snapshot_does_not_advance(tmp_path) -> None:
    cfg = {"database": str(tmp_path / "ambiguous.db")}
    mappings = [{"source": "id", "target": "id"}]

    def apply(key: str, window: str, lsn: str):
        return apply_change_batch_exactly_once(
            dest_type="sqlite", dest_cfg=cfg, dest_table="orders",
            change=ChangeBatch(
                inserts=[{"id": key}],
                resume_token={
                    "lsn": lsn, "phase": "snapshot", "incremental_snapshot": True,
                    "signal_id": "sig", "last_pk": key,
                    "snapshot_window": {"window_id": window, "signal_id": "sig"},
                },
            ),
            mappings=mappings, column_types={"id": "string"}, headers=["id"],
            pk_target_cols=["id"], cursor_key="ambiguous-orders",
        )

    apply("10", "sig:first", "0/50")
    before = dest_watermark_view(cfg, "ambiguous-orders")
    with pytest.raises(ValueError, match="snapshot.*bookmark.*ordering"):
        apply("2", "sig:second", "0/60")
    after = dest_watermark_view(cfg, "ambiguous-orders")
    assert (after.window_hi_pk, after.committed_lsn) == (before.window_hi_pk, before.committed_lsn)
    assert dest_engine_count(cfg, "orders") == 1


def test_open_merges_dest_keyset_hi_into_resume() -> None:
    dest = DestWmView(
        committed_lsn="0/50",
        snapshot_signal_id="sig-1",
        window_hi_pk="m",
        resume_blob='{"lsn":"0/50","signal_id":"sig-1","last_pk":"m"}',
    )
    opened = plan_open_session(dest=dest, incoming_fence=1, job_resume={"lsn": "0/40"})
    merged = merge_dest_snapshot_progress({"lsn": "0/50", "signal_id": "sig-1"}, dest)
    assert merged["last_pk"] == "m"
    assert opened.resume["last_pk"] == "m" or (
        isinstance(opened.resume, dict) and opened.resume.get("last_pk") == "m"
    )


def test_quarantine_replay_refuses_dest_at_or_past_lsn() -> None:
    dest = DestWmView(committed_lsn="0/20")
    with pytest.raises(ExactlyOnceRouteError) as exc:
        assert_quarantine_replay_allowed(dest=dest, quarantined_lsn="0/20")
    assert exc.value.reason == REASON_STALE_REPLAY
    with pytest.raises(ExactlyOnceRouteError) as exc2:
        assert_quarantine_replay_allowed(dest=dest, quarantined_lsn="0/10")
    assert exc2.value.reason == REASON_STALE_REPLAY
    assert_quarantine_replay_allowed(
        dest=DestWmView(committed_lsn="0/10"), quarantined_lsn="0/20"
    )
    with pytest.raises(ExactlyOnceRouteError) as exc3:
        assert_cdc_eos_quarantine_replay(
            details=[{"stage": "cdc_exactly_once", "lsn": "0/20"}],
            dest=DestWmView(),
        )
    assert exc3.value.reason == REASON_STALE_REPLAY


def test_bundle_coordinator_refuses_member_behind() -> None:
    with pytest.raises(ExactlyOnceRouteError) as exc:
        assert_bundle_members_reached(["0/10", "0/05"], "0/10")
    assert exc.value.reason == REASON_BUNDLE_LSN
    assert_bundle_members_reached(["0/10", "0/20"], "0/10")


def test_heartbeat_keeps_the_committed_payload_checksum() -> None:
    from services.cdc_exactly_once import committed_apply_checksum, is_position_heartbeat

    heartbeat = ChangeBatch(resume_token={"file": "mysql-bin.000003", "pos": 4})
    rows = ChangeBatch(updates=[{"id": "1", "qty": "3"}])
    assert is_position_heartbeat(heartbeat) is True
    assert is_position_heartbeat(rows) is False
    assert is_position_heartbeat(None) is False
    assert committed_apply_checksum("empty", "payload", heartbeat) == "payload"
    assert committed_apply_checksum("next", "payload", rows) == "next"
    assert committed_apply_checksum("alone", "", None) == "alone"


def test_decide_idle_heartbeat_at_committed_lsn_is_not_a_conflict() -> None:
    """MySQL end-of-poll yields the committed file:pos again with no rows."""
    action, _fence = decide_eos_apply(
        incoming_lsn="mysql-bin.000003:000000000000001234",
        dest_lsn="mysql-bin.000003:000000000000001234",
        incoming_phase="streaming",
        dest_phase="streaming",
        incoming_checksum="empty-poll",
        dest_checksum="committed-update",
        change=ChangeBatch(
            resume_token={
                "file": "mysql-bin.000003",
                "pos": 1234,
                "phase": "streaming",
            }
        ),
    )
    assert action == "already_committed"


def test_equal_position_empty_batch_is_already_committed_and_logs_debug(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level("DEBUG", logger="services.cdc_exactly_once"):
        action, _fence = decide_eos_apply(
            incoming_lsn="0/10",
            dest_lsn="0/10",
            incoming_checksum="empty-poll",
            dest_checksum="committed-update",
            change=ChangeBatch(),
        )

    assert action == "already_committed"
    assert any("empty heartbeat" in record.message for record in caplog.records)


def test_equal_position_nonempty_rejected_batch_still_checks_checksum() -> None:
    with pytest.raises(ExactlyOnceRouteError) as exc:
        decide_eos_apply(
            incoming_lsn="0/10",
            dest_lsn="0/10",
            incoming_checksum="rejected-payload",
            dest_checksum="committed-payload",
            change=ChangeBatch(rejected=[{"id": "1", "reason": "invalid"}]),
        )

    assert exc.value.reason == REASON_CHECKSUM


def test_equal_position_nonempty_batch_still_checks_checksum() -> None:
    with pytest.raises(ExactlyOnceRouteError) as exc:
        decide_eos_apply(
            incoming_lsn="0/10",
            dest_lsn="0/10",
            incoming_checksum="updated-payload",
            dest_checksum="committed-payload",
            change=ChangeBatch(updates=[{"id": "1", "value": "changed"}]),
        )

    assert exc.value.reason == REASON_CHECKSUM


def test_newer_position_empty_batch_still_applies() -> None:
    action, _fence = decide_eos_apply(
        incoming_lsn="0/20",
        dest_lsn="0/10",
        change=ChangeBatch(),
    )

    assert action == "apply"


def test_decide_same_lsn_payload_mismatch_refuses() -> None:
    with pytest.raises(ExactlyOnceRouteError) as exc:
        decide_eos_apply(
            incoming_lsn="0/10",
            dest_lsn="0/10",
            incoming_phase="streaming",
            dest_phase="streaming",
            incoming_checksum="aaa",
            dest_checksum="bbb",
        )
    assert exc.value.reason == REASON_CHECKSUM


def test_snapshot_and_binlog_spellings_of_one_row_share_a_checksum() -> None:
    """E3-008: a restart re-read the same LSN as text and refused the snapshot image.

    Hashes stored by build 6a2bae9aaa00 were computed before this canonical
    form. A retest on the new build starts from a fresh watermark.
    """
    from datetime import datetime
    from decimal import Decimal

    from services.cdc_exactly_once import batch_apply_checksum
    from services.value_serializer import SQL_NULL_SENTINEL

    def _sum(row: dict) -> str:
        return batch_apply_checksum(
            ChangeBatch(inserts=[row]),
            incoming_lsn="mysql-bin.000001:100",
            pk_cols=["id"],
        )

    snapshot = _sum(
        {
            "id": "1",
            "updated_at": datetime(2024, 1, 1),
            "note": SQL_NULL_SENTINEL,
            "qty": Decimal("1.50"),
        }
    )
    binlog = _sum(
        {
            "id": "1",
            "updated_at": "2024-01-01 00:00:00",
            "note": None,
            "qty": "1.5",
        }
    )
    assert snapshot == binlog
    assert _sum({"id": "1", "qty": "9"}) != snapshot
    assert _sum({"id": "1", "flag": True}) != _sum({"id": "1", "flag": 1})
    assert _sum({"id": "1", "qty": 3, "_df_lsn": "a"}) == _sum(
        {"id": "1", "qty": 3, "_df_lsn": "b"}
    )


def test_load_reduce_keeps_dest_columns_absent_from_cdc() -> None:
    dest_rows = {
        "1": {"id": "1", "v": "first", "extra": "keep", DF_LSN_COL: "0/10"},
    }
    reduced = load_reduce_into_dest(
        incoming_rows=[{"id": "1", "v": "second"}],
        dest_rows=dest_rows,
        pk_cols=["id"],
        incoming_lsn="0/20",
    )
    assert len(reduced) == 1
    assert reduced[0]["v"] == "second"
    assert reduced[0]["extra"] == "keep"
    assert reduced[0][DF_LSN_COL] == "0/20"


def test_load_reduce_omits_when_dest_lsn_newer() -> None:
    dest_rows = {
        "1": {"id": "1", "v": "stream", "extra": "keep", DF_LSN_COL: "0/30"},
    }
    reduced = load_reduce_into_dest(
        incoming_rows=[{"id": "1", "v": "snapshot"}],
        dest_rows=dest_rows,
        pk_cols=["id"],
        incoming_lsn="0/20",
    )
    assert reduced == []


def test_load_reduce_keeps_unkeyed_rows() -> None:
    reduced = load_reduce_into_dest(
        incoming_rows=[{"v": "orphan"}],
        dest_rows={},
        pk_cols=["id"],
        incoming_lsn="0/1",
    )
    assert len(reduced) == 1
    assert reduced[0]["v"] == "orphan"


def test_verify_dest_commit_refuses_behind() -> None:
    with pytest.raises(ExactlyOnceRouteError) as exc:
        verify_dest_commit(
            dest=DestWmView(committed_lsn="0/10", fence_epoch=1, apply_seq=1),
            expected_lsn="0/20",
            expected_fence=1,
            expected_seq=2,
        )
    assert exc.value.reason == REASON_UNVERIFIED


def test_verify_dest_commit_accepts_equal_or_ahead() -> None:
    verify_dest_commit(
        dest=DestWmView(committed_lsn="0/20", fence_epoch=2, apply_seq=2),
        expected_lsn="0/20",
        expected_fence=2,
        expected_seq=2,
    )
    verify_dest_commit(
        dest=DestWmView(committed_lsn="0/30", fence_epoch=3, apply_seq=4),
        expected_lsn="0/20",
        expected_fence=2,
        expected_seq=2,
    )


def test_apply_seq_is_dest_monotonic() -> None:
    assert next_apply_seq(0) == 1
    assert next_apply_seq(3) == 4
    assert_apply_seq_monotonic(4, 3)
    with pytest.raises(ExactlyOnceRouteError) as exc:
        assert_apply_seq_monotonic(3, 3)
    assert exc.value.reason == REASON_STALE_SEQ


def test_combine_batch_last_op_per_pk_wins() -> None:
    combined = combine_change_batch(
        _batch(
            "0/9",
            inserts=[{"id": "1", "v": "a"}, {"id": "2", "v": "keep"}],
            updates=[{"id": "1", "v": "b"}],
            deletes=["1"],
        ),
        pk_cols=["id"],
    )
    assert combined.deletes == ["1"]
    assert [r["id"] for r in combined.updates] == ["2"]
    assert combined.inserts == []


def test_sqlite_eos_stale_fence_does_not_commit() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        path = str(Path(tmp) / "eos_fence.db")
        dest_cfg = {"database": path}
        mappings = [
            {"source": "id", "target": "id", "confidence": 1.0},
            {"source": "v", "target": "v", "confidence": 1.0},
        ]
        types = {"id": "string", "v": "string"}
        apply_change_batch_exactly_once(
            dest_type="sqlite",
            dest_cfg=dest_cfg,
            dest_table="orders",
            change=_batch("0/10", inserts=[{"id": "1", "v": "first"}]),
            mappings=mappings,
            column_types=types,
            headers=["id", "v"],
            pk_target_cols=["id"],
            cursor_key="fence|orders",
            writer_fence=4,
        )
        with pytest.raises(ExactlyOnceRouteError) as exc:
            apply_change_batch_exactly_once(
                dest_type="sqlite",
                dest_cfg=dest_cfg,
                dest_table="orders",
                change=_batch("0/20", inserts=[{"id": "1", "v": "zombie"}]),
                mappings=mappings,
                column_types=types,
                headers=["id", "v"],
                pk_target_cols=["id"],
                cursor_key="fence|orders",
                writer_fence=2,
            )
        assert exc.value.reason == REASON_STALE_FENCE
        assert dest_engine_count(dest_cfg, "orders") == 1
        assert dest_watermark_lsn(dest_cfg, "fence|orders") == "0/10"


def test_chaos_crash_before_commit_retries_once() -> None:
    store = chaos_crash_before_commit_then_retry()
    assert store.rollback_calls == 1
    assert store.commit_calls == 1
    assert store.rows["1"]["v"] == "first"
    assert store.watermarks["s|db|t"].committed_lsn == "0/100"
    assert store.watermarks["s|db|t"].epoch == 1


def test_chaos_crash_after_commit_redelivery_is_noop() -> None:
    store = chaos_crash_after_commit_redelivery()
    assert store.commit_calls == 1
    assert store.rows["1"]["v"] == "new"
    assert store.rows["1"][DF_LSN_COL] == "0/200"
    wm = store.watermarks["s|db|t"]
    assert wm.committed_lsn == "0/200"
    assert wm.epoch == 1


def test_sqlite_eos_apply_and_redelivery_count_once() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        path = str(Path(tmp) / "eos.db")
        dest_cfg = {"database": path}
        mappings = [
            {"source": "id", "target": "id", "confidence": 1.0},
            {"source": "v", "target": "v", "confidence": 1.0},
        ]
        types = {"id": "string", "v": "string"}
        first = _batch(
            "0/100",
            inserts=[{"id": "1", "v": "first"}],
        )
        rows, _ck, summary, deleted = apply_change_batch_exactly_once(
            dest_type="sqlite",
            dest_cfg=dest_cfg,
            dest_table="orders",
            change=first,
            mappings=mappings,
            column_types=types,
            headers=["id", "v"],
            pk_target_cols=["id"],
            cursor_key="sqlite|eos|orders",
        )
        assert summary["exactly_once_active"] is True
        assert summary["exactly_once_claimed_platform"] is False
        assert summary["delivery_semantics"] == "exactly_once_dest_owned_watermark_txn"
        assert rows == 1
        assert deleted == 0
        assert dest_engine_count(dest_cfg, "orders") == 1
        assert dest_watermark_lsn(dest_cfg, "sqlite|eos|orders") == "0/100"

        redelivery = _batch(
            "0/100",
            inserts=[{"id": "1", "v": "first"}],
        )
        rows2, _ck2, summary2, _del2 = apply_change_batch_exactly_once(
            dest_type="sqlite",
            dest_cfg=dest_cfg,
            dest_table="orders",
            change=redelivery,
            mappings=mappings,
            column_types=types,
            headers=["id", "v"],
            pk_target_cols=["id"],
            cursor_key="sqlite|eos|orders",
        )
        assert summary2["eos_already_committed"] is True
        assert rows2 == 0
        assert dest_engine_count(dest_cfg, "orders") == 1
        conn = sqlite3.connect(path)
        try:
            v, lsn = conn.execute(
                f'SELECT v, "{DF_LSN_COL}" FROM orders WHERE id = ?', ("1",)
            ).fetchone()
        finally:
            conn.close()
        assert v == "first"
        assert str(lsn) == "0/100"
        assert int(summary.get("eos_apply_seq") or 0) == 1
        assert dest_watermark_view(dest_cfg, "sqlite|eos|orders").apply_seq == 1


def test_sqlite_eos_partial_update_keeps_dest_column() -> None:
    """Estuary Load proof: omitted CDC columns must not NULL-wipe dest."""
    with tempfile.TemporaryDirectory() as tmp:
        path = str(Path(tmp) / "eos_partial.db")
        dest_cfg = {"database": path}
        mappings = [
            {"source": "id", "target": "id", "confidence": 1.0},
            {"source": "v", "target": "v", "confidence": 1.0},
            {"source": "extra", "target": "extra", "confidence": 1.0},
        ]
        types = {"id": "string", "v": "string", "extra": "string"}
        first = _batch(
            "0/10",
            inserts=[{"id": "1", "v": "first", "extra": "keep"}],
        )
        apply_change_batch_exactly_once(
            dest_type="sqlite",
            dest_cfg=dest_cfg,
            dest_table="orders",
            change=first,
            mappings=mappings,
            column_types=types,
            headers=["id", "v", "extra"],
            pk_target_cols=["id"],
            cursor_key="sqlite|eos|partial",
        )
        second = _batch("0/20", updates=[{"id": "1", "v": "second"}])
        rows, _ck, summary, _deleted = apply_change_batch_exactly_once(
            dest_type="sqlite",
            dest_cfg=dest_cfg,
            dest_table="orders",
            change=second,
            mappings=mappings,
            column_types=types,
            headers=["id", "v", "extra"],
            pk_target_cols=["id"],
            cursor_key="sqlite|eos|partial",
        )
        assert rows == 1
        assert dest_engine_count(dest_cfg, "orders") == 1
        assert dest_watermark_lsn(dest_cfg, "sqlite|eos|partial") == "0/20"
        assert int(summary.get("eos_apply_seq") or 0) == 2
        conn = sqlite3.connect(path)
        try:
            v, extra, lsn = conn.execute(
                f'SELECT v, extra, "{DF_LSN_COL}" FROM orders WHERE id = ?',
                ("1",),
            ).fetchone()
        finally:
            conn.close()
        assert v == "second"
        assert extra == "keep"
        assert str(lsn) == "0/20"


def test_sqlalchemy_eos_partial_update_keeps_dest_column() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        path = str(Path(tmp) / "eos_sa_partial.db")
        dest_cfg = {"type": "sqlite", "database": path}
        mappings = [
            {"source": "id", "target": "id", "confidence": 1.0},
            {"source": "v", "target": "v", "confidence": 1.0},
            {"source": "extra", "target": "extra", "confidence": 1.0},
        ]
        types = {"id": "string", "v": "string", "extra": "string"}
        first = _batch(
            "0/10",
            inserts=[{"id": "1", "v": "first", "extra": "keep"}],
        )
        apply_change_batch_exactly_once(
            dest_type="generic_sql",
            dest_cfg=dest_cfg,
            dest_table="orders",
            change=first,
            mappings=mappings,
            column_types=types,
            headers=["id", "v", "extra"],
            pk_target_cols=["id"],
            cursor_key="sa|eos|partial",
        )
        second = _batch("0/20", updates=[{"id": "1", "v": "second"}])
        rows, _ck, summary, _deleted = apply_change_batch_exactly_once(
            dest_type="generic_sql",
            dest_cfg=dest_cfg,
            dest_table="orders",
            change=second,
            mappings=mappings,
            column_types=types,
            headers=["id", "v", "extra"],
            pk_target_cols=["id"],
            cursor_key="sa|eos|partial",
        )
        assert rows == 1
        assert dest_engine_count(dest_cfg, "orders") == 1
        assert int(summary.get("eos_apply_seq") or 0) == 2
        conn = sqlite3.connect(path)
        try:
            v, extra = conn.execute(
                "SELECT v, extra FROM orders WHERE id = ?", ("1",)
            ).fetchone()
        finally:
            conn.close()
        assert v == "second"
        assert extra == "keep"


@pytest.mark.parametrize("dest_type", ["sqlite", "generic_sql"])
def test_eos_mixed_case_partial_update_keeps_unmentioned_target(
    dest_type: str,
) -> None:
    with tempfile.TemporaryDirectory() as tmp:
        path = str(Path(tmp) / "eos_mixed_partial.db")
        dest_cfg = (
            {"database": path}
            if dest_type == "sqlite"
            else {"type": "sqlite", "database": path}
        )
        mappings = [
            {"source": "ID", "target": "id", "confidence": 1.0},
            {"source": "AMOUNT", "target": "amount", "confidence": 1.0},
            {"source": "note", "target": "note", "confidence": 1.0},
        ]
        types = {"ID": "string", "AMOUNT": "string", "note": "string"}
        stream_key = f"{dest_type}|eos|mixed-partial"
        apply_change_batch_exactly_once(
            dest_type=dest_type,
            dest_cfg=dest_cfg,
            dest_table="orders",
            change=_batch(
                "0/10",
                inserts=[{"ID": "1", "AMOUNT": "10.00", "note": "first"}],
            ),
            mappings=mappings,
            column_types=types,
            headers=["ID", "AMOUNT", "note"],
            pk_target_cols=["id"],
            cursor_key=stream_key,
        )
        rows, _ck, _summary, _deleted = apply_change_batch_exactly_once(
            dest_type=dest_type,
            dest_cfg=dest_cfg,
            dest_table="orders",
            change=_batch("0/20", updates=[{"ID": "1", "note": "second"}]),
            mappings=mappings,
            column_types=types,
            headers=["ID", "AMOUNT", "note"],
            pk_target_cols=["id"],
            cursor_key=stream_key,
        )

        with sqlite3.connect(path) as conn:
            amount, note = conn.execute(
                "SELECT amount, note FROM orders WHERE id = ?", ("1",)
            ).fetchone()

        assert rows == 1
        assert amount == "10.00"
        assert note == "second"


@pytest.mark.parametrize("dest_type", ["sqlite", "generic_sql"])
def test_eos_same_source_and_target_column_still_updates(dest_type: str) -> None:
    with tempfile.TemporaryDirectory() as tmp:
        path = str(Path(tmp) / "eos_same_case.db")
        dest_cfg = (
            {"database": path}
            if dest_type == "sqlite"
            else {"type": "sqlite", "database": path}
        )
        mappings = [
            {"source": "id", "target": "id", "confidence": 1.0},
            {"source": "amount", "target": "amount", "confidence": 1.0},
        ]
        types = {"id": "string", "amount": "string"}
        stream_key = f"{dest_type}|eos|same-case"
        for lsn, amount, operation in (
            ("0/10", "10.00", "inserts"),
            ("0/20", "99.00", "updates"),
        ):
            apply_change_batch_exactly_once(
                dest_type=dest_type,
                dest_cfg=dest_cfg,
                dest_table="orders",
                change=_batch(
                    lsn,
                    **{operation: [{"id": "1", "amount": amount}]},
                ),
                mappings=mappings,
                column_types=types,
                headers=["id", "amount"],
                pk_target_cols=["id"],
                cursor_key=stream_key,
            )

        with sqlite3.connect(path) as conn:
            amount = conn.execute(
                "SELECT amount FROM orders WHERE id = ?", ("1",)
            ).fetchone()[0]

        assert amount == "99.00"


@pytest.mark.parametrize("dest_type", ["sqlite", "generic_sql"])
def test_eos_case_variant_keys_for_one_target_fail_closed(
    dest_type: str,
) -> None:
    with tempfile.TemporaryDirectory() as tmp:
        path = str(Path(tmp) / "eos_ambiguous_case.db")
        dest_cfg = (
            {"database": path}
            if dest_type == "sqlite"
            else {"type": "sqlite", "database": path}
        )
        mappings = [
            {"source": "id", "target": "id", "confidence": 1.0},
            {"source": "AMOUNT", "target": "amount", "confidence": 1.0},
        ]
        with pytest.raises(ExactlyOnceRouteError) as exc_info:
            apply_change_batch_exactly_once(
                dest_type=dest_type,
                dest_cfg=dest_cfg,
                dest_table="orders",
                change=_batch(
                    "0/10",
                    inserts=[{"id": "1", "AMOUNT": "99.00", "amount": "10.00"}],
                ),
                mappings=mappings,
                column_types={"id": "string", "AMOUNT": "string"},
                headers=["id", "AMOUNT"],
                pk_target_cols=["id"],
                cursor_key=f"{dest_type}|eos|ambiguous-case",
            )

        assert "AMOUNT" in str(exc_info.value)
        assert "amount" in str(exc_info.value)
        assert exc_info.value.reason == "exactly_once_ambiguous_column_mapping"


def test_sqlite_eos_crash_before_watermark_then_retry() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        path = str(Path(tmp) / "eos.db")
        dest_cfg = {"database": path}
        mappings = [
            {"source": "id", "target": "id", "confidence": 1.0},
            {"source": "v", "target": "v", "confidence": 1.0},
        ]
        types = {"id": "string", "v": "string"}
        change = _batch("0/150", inserts=[{"id": "9", "v": "x"}])
        with pytest.raises(EosCrash):
            apply_change_batch_exactly_once(
                dest_type="sqlite",
                dest_cfg=dest_cfg,
                dest_table="t",
                change=change,
                mappings=mappings,
                column_types=types,
                headers=["id", "v"],
                pk_target_cols=["id"],
                cursor_key="k",
                crash_after="after_apply_before_watermark",
            )
        assert dest_engine_count(dest_cfg, "t") == 0
        assert dest_watermark_lsn(dest_cfg, "k") is None
        apply_change_batch_exactly_once(
            dest_type="sqlite",
            dest_cfg=dest_cfg,
            dest_table="t",
            change=change,
            mappings=mappings,
            column_types=types,
            headers=["id", "v"],
            pk_target_cols=["id"],
            cursor_key="k",
        )
        assert dest_engine_count(dest_cfg, "t") == 1
        assert dest_watermark_lsn(dest_cfg, "k") == "0/150"


def test_eos_refuses_unwired_file_dest() -> None:
    with pytest.raises(ExactlyOnceRouteError) as exc:
        apply_change_batch_exactly_once(
            dest_type="csv",
            dest_cfg={},
            dest_table="t",
            change=_batch("0/1", inserts=[{"id": "1"}]),
            mappings=[{"source": "id", "target": "id"}],
            column_types={"id": "string"},
            headers=["id"],
            pk_target_cols=["id"],
        )
    assert exc.value.reason == REASON_DEST_NOT_TXN


def test_sqlalchemy_sqlite_eos_apply_and_redelivery() -> None:
    """Prove the portable SQLAlchemy coordinator on a sqlite file (no network)."""
    from connectors.cdc_eos_sa import sa_dest_engine_count, sa_dest_watermark_lsn

    with tempfile.TemporaryDirectory() as tmp:
        path = str(Path(tmp) / "eos_sa.db")
        dest_cfg = {"type": "sqlite", "database": path}
        mappings = [
            {"source": "id", "target": "id", "confidence": 1.0},
            {"source": "v", "target": "v", "confidence": 1.0},
        ]
        types = {"id": "string", "v": "string"}
        first = _batch("0/300", inserts=[{"id": "2", "v": "sa"}])
        rows, _ck, summary, _del = apply_change_batch_exactly_once(
            dest_type="generic_sql",
            dest_cfg=dest_cfg,
            dest_table="lines",
            change=first,
            mappings=mappings,
            column_types=types,
            headers=["id", "v"],
            pk_target_cols=["id"],
            cursor_key="sa|eos|lines",
        )
        assert summary["exactly_once_active"] is True
        assert rows == 1
        assert sa_dest_engine_count(dest_cfg, "lines", "generic_sql") == 1
        assert sa_dest_watermark_lsn(dest_cfg, "sa|eos|lines", "generic_sql") == "0/300"
        rows2, _ck2, summary2, _del2 = apply_change_batch_exactly_once(
            dest_type="generic_sql",
            dest_cfg=dest_cfg,
            dest_table="lines",
            change=_batch("0/300", inserts=[{"id": "2", "v": "sa"}]),
            mappings=mappings,
            column_types=types,
            headers=["id", "v"],
            pk_target_cols=["id"],
            cursor_key="sa|eos|lines",
        )
        assert summary2["eos_already_committed"] is True
        assert rows2 == 0
        assert sa_dest_engine_count(dest_cfg, "lines", "generic_sql") == 1


def test_sa_blank_resume_blob_failure_rolls_back_committed_lsn(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from sqlalchemy import event
    from sqlalchemy.exc import SQLAlchemyError

    from connectors.cdc_eos_sa import sa_blank_eos_resume, sa_dest_watermark_lsn
    from connectors.generic_sql import _engine

    dest_cfg = {"type": "sqlite", "database": str(tmp_path / "blank_failure.db")}
    cursor_key = "sa|eos|blank-failure"
    apply_change_batch_exactly_once(
        dest_type="generic_sql",
        dest_cfg=dest_cfg,
        dest_table="lines",
        change=_batch("0/360", inserts=[{"id": "1", "v": "before"}]),
        mappings=[
            {"source": "id", "target": "id"},
            {"source": "v", "target": "v"},
        ],
        column_types={"id": "string", "v": "string"},
        headers=["id", "v"],
        pk_target_cols=["id"],
        cursor_key=cursor_key,
    )
    engine = _engine(dest_cfg)

    def fail_blob_update(_conn, _cursor, statement, _parameters, _context, _many):
        if "SET resume_blob = ''" in statement:
            raise SQLAlchemyError("forced resume_blob update failure")

    event.listen(engine, "before_cursor_execute", fail_blob_update)
    try:
        with pytest.raises(SQLAlchemyError, match="resume_blob"):
            sa_blank_eos_resume(
                dest_cfg, cursor_key, "generic_sql", lsn="0/360"
            )
    finally:
        event.remove(engine, "before_cursor_execute", fail_blob_update)

    assert sa_dest_watermark_lsn(dest_cfg, cursor_key, "generic_sql") == "0/360"


def test_retired_sa_lsn_stays_unresumable_when_post_drop_blank_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from connectors.cdc_eos_sa import sa_dest_watermark_lsn
    from connectors.cdc_eos_sql import open_eos_session
    from services import cdc_slot_resume
    from services.cdc_catchup import release_finished_cdc_slot

    dest_cfg = {"type": "sqlite", "database": str(tmp_path / "retired_sa.db")}
    cursor_key = "sa|eos|retired"
    slot = "df_sa_retired"
    apply_change_batch_exactly_once(
        dest_type="generic_sql",
        dest_cfg=dest_cfg,
        dest_table="lines",
        change=_batch("0/370", inserts=[{"id": "1", "v": "before"}]),
        mappings=[
            {"source": "id", "target": "id"},
            {"source": "v", "target": "v"},
        ],
        column_types={"id": "string", "v": "string"},
        headers=["id", "v"],
        pk_target_cols=["id"],
        cursor_key=cursor_key,
    )
    monkeypatch.setattr(cdc_slot_resume, "STORE_PATH", tmp_path / "retired.json")
    monkeypatch.setattr(cdc_slot_resume, "_mongo_retired", lambda: None)
    monkeypatch.setattr(
        "services.cdc_catchup._schedule_owns_slot", lambda *_a, **_k: False
    )
    monkeypatch.setattr(
        "connectors.postgresql_change_stream.release_pg_capture",
        lambda *_a, **_k: {"slot": "dropped", "slot_name": slot},
    )
    monkeypatch.setattr(
        "connectors.cdc_eos_sa.sa_blank_eos_resume",
        lambda *_a, **_k: (_ for _ in ()).throw(OSError("blank failed")),
    )

    result = release_finished_cdc_slot(
        {
            "cdc_slot_name": slot,
            "cursor_key": cursor_key,
            "cursor_value": f"lsn=0/370|slot={slot}",
        },
        reason="failed",
        source_cfg={"type": "postgresql"},
        job_id="job-retired-sa",
        worker_closed=True,
        dest_type="generic_sql",
        dest_cfg=dest_cfg,
    )

    assert result["released"] is True
    assert sa_dest_watermark_lsn(dest_cfg, cursor_key, "generic_sql") == "0/370"
    opened = open_eos_session(
        dest_type="generic_sql",
        dest_cfg=dest_cfg,
        stream_key=cursor_key,
        incoming_fence=0,
        job_resume=f"lsn=0/370|slot={slot}",
    )
    assert opened.dest_lsn is None
    assert opened.resume in {None, ""}


def test_sqlalchemy_eos_crash_before_watermark_then_retry() -> None:
    """SA dest txn must roll back apply when watermark is not committed."""
    from connectors.cdc_eos_sa import sa_dest_engine_count, sa_dest_watermark_lsn

    with tempfile.TemporaryDirectory() as tmp:
        path = str(Path(tmp) / "eos_sa_crash.db")
        dest_cfg = {"type": "sqlite", "database": path}
        mappings = [
            {"source": "id", "target": "id", "confidence": 1.0},
            {"source": "v", "target": "v", "confidence": 1.0},
        ]
        types = {"id": "string", "v": "string"}
        change = _batch("0/350", inserts=[{"id": "3", "v": "x"}])
        with pytest.raises(EosCrash):
            apply_change_batch_exactly_once(
                dest_type="generic_sql",
                dest_cfg=dest_cfg,
                dest_table="crash",
                change=change,
                mappings=mappings,
                column_types=types,
                headers=["id", "v"],
                pk_target_cols=["id"],
                cursor_key="sa|eos|crash",
                crash_after="after_apply_before_watermark",
            )
        assert sa_dest_engine_count(dest_cfg, "crash", "generic_sql") == 0
        assert sa_dest_watermark_lsn(dest_cfg, "sa|eos|crash", "generic_sql") is None
        apply_change_batch_exactly_once(
            dest_type="generic_sql",
            dest_cfg=dest_cfg,
            dest_table="crash",
            change=change,
            mappings=mappings,
            column_types=types,
            headers=["id", "v"],
            pk_target_cols=["id"],
            cursor_key="sa|eos|crash",
        )
        assert sa_dest_engine_count(dest_cfg, "crash", "generic_sql") == 1
        assert sa_dest_watermark_lsn(dest_cfg, "sa|eos|crash", "generic_sql") == "0/350"


def test_sqlite_eos_checksum_mismatch_refuses_overwrite() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        path = str(Path(tmp) / "eos_ck.db")
        dest_cfg = {"database": path}
        mappings = [
            {"source": "id", "target": "id", "confidence": 1.0},
            {"source": "v", "target": "v", "confidence": 1.0},
        ]
        types = {"id": "string", "v": "string"}
        apply_change_batch_exactly_once(
            dest_type="sqlite",
            dest_cfg=dest_cfg,
            dest_table="orders",
            change=_batch("0/80", inserts=[{"id": "1", "v": "first"}]),
            mappings=mappings,
            column_types=types,
            headers=["id", "v"],
            pk_target_cols=["id"],
            cursor_key="ck|orders",
        )
        with pytest.raises(ExactlyOnceRouteError) as exc:
            apply_change_batch_exactly_once(
                dest_type="sqlite",
                dest_cfg=dest_cfg,
                dest_table="orders",
                change=_batch("0/80", inserts=[{"id": "1", "v": "other"}]),
                mappings=mappings,
                column_types=types,
                headers=["id", "v"],
                pk_target_cols=["id"],
                cursor_key="ck|orders",
            )
        assert exc.value.reason == REASON_CHECKSUM
        assert dest_engine_count(dest_cfg, "orders") == 1
        assert exc.value.quarantine
        assert exc.value.quarantine[0]["failure_reason"] == REASON_CHECKSUM
        conn = sqlite3.connect(path)
        try:
            v = conn.execute("SELECT v FROM orders WHERE id = ?", ("1",)).fetchone()[0]
        finally:
            conn.close()
        assert v == "first"


def test_sqlite_eos_idle_position_after_commit_keeps_the_row() -> None:
    """The poll after a committed update carries the same LSN and no rows."""
    with tempfile.TemporaryDirectory() as tmp:
        path = str(Path(tmp) / "eos_idle.db")
        dest_cfg = {"database": path}
        mappings = [
            {"source": "id", "target": "id", "confidence": 1.0},
            {"source": "qty", "target": "qty", "confidence": 1.0},
        ]
        types = {"id": "string", "qty": "string"}
        token = {"file": "mysql-bin.000003", "pos": 1234, "phase": "streaming"}
        _rows, _ck, landed, _deleted = apply_change_batch_exactly_once(
            dest_type="sqlite",
            dest_cfg=dest_cfg,
            dest_table="orders",
            change=ChangeBatch(updates=[{"id": "1", "qty": "3"}], resume_token=token),
            mappings=mappings,
            column_types=types,
            headers=["id", "qty"],
            pk_target_cols=["id"],
            cursor_key="idle|orders",
        )
        committed = landed["eos_apply_checksum"]
        assert committed
        rows, _ck, summary, _deleted = apply_change_batch_exactly_once(
            dest_type="sqlite",
            dest_cfg=dest_cfg,
            dest_table="orders",
            change=ChangeBatch(resume_token=token),
            mappings=mappings,
            column_types=types,
            headers=["id", "qty"],
            pk_target_cols=["id"],
            cursor_key="idle|orders",
        )
        assert summary["eos_already_committed"] is True
        assert rows == 0
        assert dest_watermark_view(dest_cfg, "idle|orders").apply_checksum == committed
        conn = sqlite3.connect(path)
        try:
            qty = conn.execute("SELECT qty FROM orders WHERE id = ?", ("1",)).fetchone()[0]
        finally:
            conn.close()
        assert qty == "3"


def test_sqlite_eos_snapshot_stream_handoff_no_double_write() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        path = str(Path(tmp) / "eos_ho.db")
        dest_cfg = {"database": path}
        mappings = [
            {"source": "id", "target": "id", "confidence": 1.0},
            {"source": "v", "target": "v", "confidence": 1.0},
        ]
        types = {"id": "string", "v": "string"}
        snap = ChangeBatch(
            inserts=[{"id": "1", "v": "snap"}],
            resume_token={"lsn": "0/90", "phase": "snapshot"},
        )
        apply_change_batch_exactly_once(
            dest_type="sqlite",
            dest_cfg=dest_cfg,
            dest_table="orders",
            change=snap,
            mappings=mappings,
            column_types=types,
            headers=["id", "v"],
            pk_target_cols=["id"],
            cursor_key="ho|orders",
        )
        before = dest_watermark_view(dest_cfg, "ho|orders")
        assert before.phase == "snapshot"
        assert before.apply_checksum
        stream = ChangeBatch(
            resume_token={"lsn": "0/90", "phase": "streaming"},
        )
        rows, _ck, summary, _del = apply_change_batch_exactly_once(
            dest_type="sqlite",
            dest_cfg=dest_cfg,
            dest_table="orders",
            change=stream,
            mappings=mappings,
            column_types=types,
            headers=["id", "v"],
            pk_target_cols=["id"],
            cursor_key="ho|orders",
        )
        assert summary["eos_status"] == "handoff_phase"
        assert rows == 0
        assert dest_engine_count(dest_cfg, "orders") == 1
        view = dest_watermark_view(dest_cfg, "ho|orders")
        assert view.phase == "streaming"
        assert view.committed_lsn == "0/90"
        assert view.apply_checksum == before.apply_checksum


def _bundle_stream(table: str, key: str, change: ChangeBatch) -> EosBundleStream:
    return EosBundleStream(
        dest_table=table,
        change=change,
        mappings=[
            {"source": "id", "target": "id", "confidence": 1.0},
            {"source": "v", "target": "v", "confidence": 1.0},
        ],
        column_types={"id": "string", "v": "string"},
        pk_target_cols=["id"],
        stream_key=key,
        headers=["id", "v"],
    )


def test_sqlite_eos_bundle_crash_rolls_back_both_then_retry() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        path = str(Path(tmp) / "eos_bundle.db")
        dest_cfg = {"database": path}
        streams = [
            _bundle_stream(
                "orders",
                "b|orders",
                _batch("0/500", inserts=[{"id": "1", "v": "o"}]),
            ),
            _bundle_stream(
                "users",
                "b|users",
                _batch("0/500", inserts=[{"id": "u1", "v": "u"}]),
            ),
        ]
        with pytest.raises(EosCrash):
            apply_eos_bundle(
                dest_type="sqlite",
                dest_cfg=dest_cfg,
                streams=streams,
                incoming_lsn="0/500",
                bundle_key="b|shared",
                crash_after="after_watermark_before_commit",
            )
        assert dest_engine_count(dest_cfg, "orders") == 0
        assert dest_engine_count(dest_cfg, "users") == 0
        assert dest_watermark_lsn(dest_cfg, "b|orders") is None
        assert dest_watermark_lsn(dest_cfg, "b|shared") is None
        result = apply_eos_bundle(
            dest_type="sqlite",
            dest_cfg=dest_cfg,
            streams=streams,
            incoming_lsn="0/500",
            bundle_key="b|shared",
        )
        assert result.rows_written == 2
        assert dest_engine_count(dest_cfg, "orders") == 1
        assert dest_engine_count(dest_cfg, "users") == 1
        assert dest_watermark_lsn(dest_cfg, "b|orders") == "0/500"
        assert dest_watermark_lsn(dest_cfg, "b|users") == "0/500"
        assert dest_watermark_lsn(dest_cfg, "b|shared") == "0/500"
        again = apply_eos_bundle(
            dest_type="sqlite",
            dest_cfg=dest_cfg,
            streams=streams,
            incoming_lsn="0/500",
            bundle_key="b|shared",
        )
        assert again.already_committed is True
        assert again.rows_written == 0
        assert dest_engine_count(dest_cfg, "orders") == 1
        assert dest_engine_count(dest_cfg, "users") == 1


def test_sqlalchemy_eos_bundle_crash_then_retry() -> None:
    from connectors.cdc_eos_sa import sa_dest_engine_count, sa_dest_watermark_lsn

    with tempfile.TemporaryDirectory() as tmp:
        path = str(Path(tmp) / "eos_sa_bundle.db")
        dest_cfg = {"type": "sqlite", "database": path}
        streams = [
            _bundle_stream(
                "orders",
                "sa|b|orders",
                _batch("0/600", inserts=[{"id": "1", "v": "o"}]),
            ),
            _bundle_stream(
                "users",
                "sa|b|users",
                _batch("0/600", inserts=[{"id": "u1", "v": "u"}]),
            ),
        ]
        with pytest.raises(EosCrash):
            apply_eos_bundle(
                dest_type="generic_sql",
                dest_cfg=dest_cfg,
                streams=streams,
                incoming_lsn="0/600",
                bundle_key="sa|b|shared",
                crash_after="after_watermark_before_commit",
            )
        assert sa_dest_engine_count(dest_cfg, "orders", "generic_sql") == 0
        assert sa_dest_watermark_lsn(dest_cfg, "sa|b|orders", "generic_sql") is None
        result = apply_eos_bundle(
            dest_type="generic_sql",
            dest_cfg=dest_cfg,
            streams=streams,
            incoming_lsn="0/600",
            bundle_key="sa|b|shared",
        )
        assert result.rows_written == 2
        assert sa_dest_engine_count(dest_cfg, "orders", "generic_sql") == 1
        assert sa_dest_engine_count(dest_cfg, "users", "generic_sql") == 1
        assert sa_dest_watermark_lsn(dest_cfg, "sa|b|shared", "generic_sql") == "0/600"


def test_shared_transfer_eos_bundle_two_tables_one_dest_txn(tmp_path, monkeypatch) -> None:
    """Shared-log EOS: N tables land in one dest txn; redelivery does not double-write."""
    from unittest.mock import patch

    from services.sync_cursor import SyncContract
    from src.transfer.cdc_transfer import _run_cdc_shared_multi_table
    from src.transfer.models import EndpointConfig

    class FakeCdc:
        def __init__(self, *a, **k):
            self._polled = False

        def is_available(self):
            return True

        def snapshot(self):
            yield ChangeBatch(
                inserts=[{"id": "1", "v": "o"}],
                resume_token="slot=s|phase=snapshot|lsn=0/1",
                table="orders",
                ack_barrier=False,
            )
            yield ChangeBatch(
                inserts=[{"id": "u1", "v": "u"}],
                resume_token="slot=s|phase=snapshot|lsn=0/1",
                table="users",
                ack_barrier=False,
            )
            yield ChangeBatch(
                resume_token="slot=s|phase=streaming|lsn=0/1",
                ack_barrier=True,
            )

        def poll(self):
            if self._polled:
                return
                yield  # pragma: no cover
            self._polled = True
            yield ChangeBatch(
                updates=[{"id": "1", "v": "o2"}],
                resume_token="slot=s|phase=streaming|lsn=0/2",
                table="orders",
                ack_barrier=False,
            )
            yield ChangeBatch(
                inserts=[{"id": "u2", "v": "u2"}],
                resume_token="slot=s|phase=streaming|lsn=0/2",
                table="users",
                ack_barrier=True,
            )

        def ack(self, token=None):
            self.acked = token

        def close(self):
            pass

    dest_path = str(tmp_path / "eos_shared.db")
    dest_cfg = {"database": dest_path}
    job_id = f"job-eos-bundle-{uuid.uuid4().hex[:10]}"
    source = EndpointConfig(
        kind="database",
        format="postgresql",
        database=f"app_{job_id}",
        table="orders",
        schema="public",
    )
    destination = EndpointConfig(
        kind="database", format="sqlite", database=dest_path, table="orders"
    )
    selected = [
        SyncContract(name="orders", primary_key="id", sync_mode="cdc"),
        SyncContract(name="users", primary_key="id", sync_mode="cdc"),
    ]
    mappings = [
        {"source": "id", "target": "id", "confidence": 1.0},
        {"source": "v", "target": "v", "confidence": 1.0},
    ]
    kwargs = dict(
        sync_mode="cdc",
        stream_contracts=[
            {"name": "orders", "selected": True, "primary_key": "id", "mappings": mappings},
            {"name": "users", "selected": True, "primary_key": "id", "mappings": mappings},
        ],
        selected=selected,
        job_id=job_id,
        checkpoint=None,
        checkpoint_service=None,
        backfill_new_fields=False,
        validation_mode="strict",
        limit=0,
        delivery_guarantee="exactly_once",
    )
    monkeypatch.setenv("DATAFLOW_CDC_MAX_IDLE_POLLS", "1")
    monkeypatch.setenv("DATAFLOW_CDC_MAX_POLL_ROUNDS", "2")
    with patch("src.transfer.cdc_transfer.PostgreSqlChangeStreamCdc", FakeCdc):
        rows, ddl, summary, _ = _run_cdc_shared_multi_table(
            source, destination, mappings, {"id": "string", "v": "string"}, None, **kwargs
        )
    assert any("exactly_once" in line for line in ddl)
    assert summary.get("exactly_once_active") is True
    assert summary.get("exactly_once_claimed_platform") is False
    assert summary.get("exactly_once_protocol") == PROTOCOL
    assert summary.get("eos_bundle") is True
    assert dest_engine_count(dest_cfg, "orders") == 1
    assert dest_engine_count(dest_cfg, "users") == 2
    from services.cdc_multi_table import shared_route_cursor_key

    shared_key = shared_route_cursor_key(
        engine="postgresql",
        database=f"app_{job_id}",
        tables=["orders", "users"],
        dest_type="sqlite",
        dest_database=dest_path,
    )
    assert dest_watermark_lsn(dest_cfg, shared_key) == "0/2"
    first_orders = dest_engine_count(dest_cfg, "orders")
    first_users = dest_engine_count(dest_cfg, "users")
    with patch("src.transfer.cdc_transfer.PostgreSqlChangeStreamCdc", FakeCdc):
        _run_cdc_shared_multi_table(
            source, destination, mappings, {"id": "string", "v": "string"}, None, **kwargs
        )
    assert dest_engine_count(dest_cfg, "orders") == first_orders
    assert dest_engine_count(dest_cfg, "users") == first_users
    assert rows >= 3


def test_sqlite_eos_open_raises_fence_without_data() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        path = str(Path(tmp) / "eos_open.db")
        dest_cfg = {"database": path}
        mappings = [
            {"source": "id", "target": "id", "confidence": 1.0},
            {"source": "v", "target": "v", "confidence": 1.0},
        ]
        types = {"id": "string", "v": "string"}
        token = {"lsn": "0/70", "slot": "df_open", "phase": "streaming"}
        apply_change_batch_exactly_once(
            dest_type="sqlite",
            dest_cfg=dest_cfg,
            dest_table="orders",
            change=ChangeBatch(inserts=[{"id": "1", "v": "keep"}], resume_token=token),
            mappings=mappings,
            column_types=types,
            headers=["id", "v"],
            pk_target_cols=["id"],
            cursor_key="open|orders",
            writer_fence=2,
        )
        opened = open_eos_session(
            dest_type="sqlite",
            dest_cfg=dest_cfg,
            stream_key="open|orders",
            incoming_fence=5,
            job_resume=None,
        )
        assert opened.fence_raised is True
        assert opened.fence_epoch == 5
        assert dest_engine_count(dest_cfg, "orders") == 1
        assert dest_watermark_view(dest_cfg, "open|orders").fence_epoch == 5
        assert opened.resume["lsn"] == "0/70"
        assert opened.resume.get("slot") == "df_open"
        with pytest.raises(ExactlyOnceRouteError) as exc:
            apply_change_batch_exactly_once(
                dest_type="sqlite",
                dest_cfg=dest_cfg,
                dest_table="orders",
                change=_batch("0/80", inserts=[{"id": "1", "v": "zombie"}]),
                mappings=mappings,
                column_types=types,
                headers=["id", "v"],
                pk_target_cols=["id"],
                cursor_key="open|orders",
                writer_fence=3,
            )
        assert exc.value.reason == REASON_STALE_FENCE
        assert dest_engine_count(dest_cfg, "orders") == 1


def test_sqlite_eos_incremental_snapshot_stream_wins() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        path = str(Path(tmp) / "eos_ddd3.db")
        dest_cfg = {"database": path}
        mappings = [
            {"source": "id", "target": "id", "confidence": 1.0},
            {"source": "v", "target": "v", "confidence": 1.0},
        ]
        types = {"id": "string", "v": "string"}
        apply_change_batch_exactly_once(
            dest_type="sqlite",
            dest_cfg=dest_cfg,
            dest_table="orders",
            change=_batch("0/40", inserts=[{"id": "1", "v": "stream"}]),
            mappings=mappings,
            column_types=types,
            headers=["id", "v"],
            pk_target_cols=["id"],
            cursor_key="ddd3|orders",
        )
        snap = ChangeBatch(
            inserts=[{"id": "1", "v": "stale-read"}],
            resume_token={
                "lsn": "0/40",
                "phase": "snapshot",
                "incremental_snapshot": True,
            },
        )
        rows, _ck, summary, _del = apply_change_batch_exactly_once(
            dest_type="sqlite",
            dest_cfg=dest_cfg,
            dest_table="orders",
            change=snap,
            mappings=mappings,
            column_types=types,
            headers=["id", "v"],
            pk_target_cols=["id"],
            cursor_key="ddd3|orders",
        )
        assert summary["eos_status"] == "stream_wins_skip"
        assert rows == 0
        assert dest_engine_count(dest_cfg, "orders") == 1
        conn = sqlite3.connect(path)
        try:
            v = conn.execute("SELECT v FROM orders WHERE id = ?", ("1",)).fetchone()[0]
        finally:
            conn.close()
        assert v == "stream"


def test_sqlite_eos_closed_window_redelivery_is_noop() -> None:
    """Dest-owned window_id: crash re-emit of the same DDD-3 window does not apply."""
    with tempfile.TemporaryDirectory() as tmp:
        path = str(Path(tmp) / "eos_window.db")
        dest_cfg = {"database": path}
        mappings = [
            {"source": "id", "target": "id", "confidence": 1.0},
            {"source": "v", "target": "v", "confidence": 1.0},
        ]
        types = {"id": "string", "v": "string"}
        token = {
            "lsn": "0/50",
            "phase": "snapshot",
            "incremental_snapshot": True,
            "snapshot_window": {"window_id": "sig:w1"},
        }
        first = ChangeBatch(
            inserts=[{"id": "1", "v": "snap"}],
            resume_token=token,
        )
        rows, _ck, summary, _del = apply_change_batch_exactly_once(
            dest_type="sqlite",
            dest_cfg=dest_cfg,
            dest_table="orders",
            change=first,
            mappings=mappings,
            column_types=types,
            headers=["id", "v"],
            pk_target_cols=["id"],
            cursor_key="win|orders",
        )
        assert rows == 1
        assert summary.get("eos_window_id") == "sig:w1"
        assert dest_watermark_view(dest_cfg, "win|orders").window_id == "sig:w1"
        replay = ChangeBatch(
            inserts=[{"id": "1", "v": "snap-again"}],
            resume_token=token,
        )
        rows2, _ck2, summary2, _del2 = apply_change_batch_exactly_once(
            dest_type="sqlite",
            dest_cfg=dest_cfg,
            dest_table="orders",
            change=replay,
            mappings=mappings,
            column_types=types,
            headers=["id", "v"],
            pk_target_cols=["id"],
            cursor_key="win|orders",
        )
        assert summary2["eos_status"] == "window_closed_skip"
        assert rows2 == 0
        assert dest_engine_count(dest_cfg, "orders") == 1
        conn = sqlite3.connect(path)
        try:
            v = conn.execute("SELECT v FROM orders WHERE id = ?", ("1",)).fetchone()[0]
        finally:
            conn.close()
        assert v == "snap"


def test_sqlite_eos_keyset_closed_new_window_id_does_not_overwrite() -> None:
    """Dest-owned signal_id + last_pk: new window_id cannot re-apply closed keys."""
    with tempfile.TemporaryDirectory() as tmp:
        path = str(Path(tmp) / "eos_keyset.db")
        dest_cfg = {"database": path}
        mappings = [
            {"source": "id", "target": "id", "confidence": 1.0},
            {"source": "v", "target": "v", "confidence": 1.0},
        ]
        types = {"id": "string", "v": "string"}

        def _token(window_id: str, last_pk: str, lsn: str) -> dict:
            return {
                "lsn": lsn,
                "phase": "snapshot",
                "incremental_snapshot": True,
                "signal_id": "sig-1",
                "last_pk": last_pk,
                "snapshot_window": {"window_id": window_id, "signal_id": "sig-1"},
            }

        first = ChangeBatch(
            inserts=[{"id": "a", "v": "keep"}, {"id": "m", "v": "keep"}],
            resume_token=_token("sig-1:aaaa", "m", "0/50"),
        )
        rows, _ck, summary, _del = apply_change_batch_exactly_once(
            dest_type="sqlite",
            dest_cfg=dest_cfg,
            dest_table="orders",
            change=first,
            mappings=mappings,
            column_types=types,
            headers=["id", "v"],
            pk_target_cols=["id"],
            cursor_key="keyset|orders",
        )
        assert rows == 2
        assert summary.get("eos_snapshot_signal_id") == "sig-1"
        assert summary.get("eos_window_hi_pk") == "m"
        view = dest_watermark_view(dest_cfg, "keyset|orders")
        assert view.snapshot_signal_id == "sig-1"
        assert view.window_hi_pk == "m"

        replay = ChangeBatch(
            inserts=[{"id": "a", "v": "overwrite"}, {"id": "m", "v": "overwrite"}],
            resume_token=_token("sig-1:bbbb", "m", "0/60"),
        )
        rows2, _ck2, summary2, _del2 = apply_change_batch_exactly_once(
            dest_type="sqlite",
            dest_cfg=dest_cfg,
            dest_table="orders",
            change=replay,
            mappings=mappings,
            column_types=types,
            headers=["id", "v"],
            pk_target_cols=["id"],
            cursor_key="keyset|orders",
        )
        assert summary2["eos_status"] == "chunk_closed_skip"
        assert rows2 == 0
        assert dest_engine_count(dest_cfg, "orders") == 2

        advance = ChangeBatch(
            inserts=[
                {"id": "a", "v": "overwrite"},
                {"id": "m", "v": "overwrite"},
                {"id": "z", "v": "new"},
            ],
            resume_token=_token("sig-1:cccc", "z", "0/70"),
        )
        rows3, _ck3, summary3, _del3 = apply_change_batch_exactly_once(
            dest_type="sqlite",
            dest_cfg=dest_cfg,
            dest_table="orders",
            change=advance,
            mappings=mappings,
            column_types=types,
            headers=["id", "v"],
            pk_target_cols=["id"],
            cursor_key="keyset|orders",
        )
        assert summary3["eos_status"] == "applied"
        assert rows3 == 1
        assert dest_engine_count(dest_cfg, "orders") == 3
        conn = sqlite3.connect(path)
        try:
            rows_out = {
                r[0]: r[1]
                for r in conn.execute("SELECT id, v FROM orders ORDER BY id").fetchall()
            }
        finally:
            conn.close()
        assert rows_out == {"a": "keep", "m": "keep", "z": "new"}
        assert dest_watermark_view(dest_cfg, "keyset|orders").window_hi_pk == "z"

        opened = open_eos_session(
            dest_type="sqlite",
            dest_cfg=dest_cfg,
            stream_key="keyset|orders",
            incoming_fence=1,
            job_resume={"lsn": "0/40", "signal_id": "sig-1"},
        )
        assert isinstance(opened.resume, dict)
        assert opened.resume.get("last_pk") == "z"
        assert opened.resume.get("signal_id") == "sig-1"


def test_apply_dest_keyset_to_signal_never_regresses() -> None:
    from dataclasses import dataclass

    @dataclass
    class _Sig:
        id: str
        last_pk: str = ""

    dest = {"signal_id": "sig-1", "last_pk": "200"}
    with pytest.raises(ValueError, match="snapshot.*bookmark.*ordering"):
        apply_dest_keyset_to_signal(_Sig("sig-1", last_pk="99"), dest)
    assert apply_dest_keyset_to_signal(_Sig("sig-1", last_pk="300"), dest).last_pk == "300"
    assert apply_dest_keyset_to_signal(_Sig("sig-2", last_pk=""), dest).last_pk == ""
    assert apply_dest_keyset_to_signal(
        _Sig("sig-1", last_pk="a\x1fb"), dest
    ).last_pk == "a\x1fb"
    assert persist_dest_keyset_on_signal({"signal_id": "missing", "last_pk": "m"}) is None


def test_named_matrix_artifact_matches_measured() -> None:
    """Write / verify the named fixture. Floor is 1.0 on this matrix only."""
    cases = [
        {
            "id": "sqlite_cdc_pk_upsert",
            "dest": "sqlite",
            "sync_mode": "cdc",
            "has_pk": True,
            "expect_eligible": True,
        },
        {
            "id": "postgres_cdc_wired",
            "dest": "postgresql",
            "sync_mode": "cdc",
            "has_pk": True,
            "expect_eligible": True,
        },
        {
            "id": "mysql_cdc_wired",
            "dest": "mysql",
            "sync_mode": "cdc",
            "has_pk": True,
            "expect_eligible": True,
        },
        {
            "id": "sqlserver_cdc_wired",
            "dest": "sqlserver",
            "sync_mode": "cdc",
            "has_pk": True,
            "expect_eligible": True,
        },
        {
            "id": "generic_sql_cdc_wired",
            "dest": "generic_sql",
            "sync_mode": "cdc",
            "has_pk": True,
            "expect_eligible": True,
        },
        {
            "id": "duckdb_cdc_wired",
            "dest": "duckdb",
            "sync_mode": "cdc",
            "has_pk": True,
            "expect_eligible": True,
        },
        {
            "id": "oracle_cdc_wired",
            "dest": "oracle",
            "sync_mode": "cdc",
            "has_pk": True,
            "expect_eligible": True,
        },
        {
            "id": "snowflake_cdc_wired",
            "dest": "snowflake",
            "sync_mode": "cdc",
            "has_pk": True,
            "expect_eligible": True,
        },
        {
            "id": "azure_sql_alias_wired",
            "dest": "azure_sql_database",
            "sync_mode": "cdc",
            "has_pk": True,
            "expect_eligible": True,
        },
        {
            "id": "sqlite_callable_refused",
            "dest": "sqlite",
            "sync_mode": "cdc",
            "has_pk": True,
            "callable_source": True,
            "expect_eligible": False,
            "expect_reason": "exactly_once_refuses_callable_source",
        },
        {
            "id": "csv_append_not_txn",
            "dest": "csv",
            "sync_mode": "cdc",
            "has_pk": True,
            "expect_eligible": False,
            "expect_reason": REASON_DEST_NOT_TXN,
        },
        {
            "id": "sqlite_full_refresh_refused",
            "dest": "sqlite",
            "sync_mode": "full_refresh_overwrite",
            "has_pk": True,
            "expect_eligible": False,
            "expect_reason": REASON_NOT_CDC,
        },
        {
            "id": "sqlite_append_only_refused",
            "dest": "sqlite",
            "sync_mode": "cdc",
            "has_pk": True,
            "allow_append_only": True,
            "expect_eligible": False,
            "expect_reason": REASON_APPEND,
        },
        {
            "id": "iceberg_not_txn",
            "dest": "iceberg",
            "sync_mode": "cdc",
            "has_pk": True,
            "expect_eligible": False,
            "expect_reason": REASON_DEST_NOT_WIRED,
        },
        {
            "id": "kafka_not_txn",
            "dest": "kafka",
            "sync_mode": "cdc",
            "has_pk": True,
            "expect_eligible": False,
            "expect_reason": REASON_DEST_NOT_TXN,
        },
    ]
    results = []
    for case in cases:
        elig = classify_exactly_once_route(
            dest_type=case["dest"],
            sync_mode=case["sync_mode"],
            has_primary_key=case["has_pk"],
            allow_append_only=bool(case.get("allow_append_only")),
            callable_source=bool(case.get("callable_source")),
        )
        assert elig.eligible is case["expect_eligible"], case["id"]
        if "expect_reason" in case:
            assert elig.reason == case["expect_reason"], case["id"]
        results.append(
            {
                "id": case["id"],
                "dest": case["dest"],
                "sync_mode": case["sync_mode"],
                "eligible": elig.eligible,
                "reason": elig.reason,
                "wired": elig.wired,
                "pass": True,
            }
        )
    payload = {
        "name": "cdc_exactly_once_matrix",
        "algorithm": ALGORITHM,
        "protocol": PROTOCOL,
        "platform_exactly_once_claimed": PLATFORM_EXACTLY_ONCE_CLAIMED,
        "delivery_default": "at_least_once",
        "measured_floor": 1.0,
        "pass": len(results),
        "fail": 0,
        "skip": 0,
        "cases": results,
        "notes": [
            "100% means this named fixture only — not live warehouse CDC.",
            "Protocol dest_authoritative_keyset_bundle: dest SSOT + Open fence "
            "(no data) + dest resume blob + last-op-per-PK + dest load-reduce-store "
            "+ shared-log N-table dest txn + dest-owned DDD-3 stream-wins + "
            "dest-owned snapshot window_id + dest-owned signal_id/keyset last_pk + "
            "Open fast-forward of snapshot signal last_pk + "
            "checksum quarantine + dest-LSN-gated quarantine replay + bundle "
            "min-LSN + dest-monotonic apply_seq + post-commit dest verify "
            "before source ack.",
            "Wired dests: sqlite (native) plus SQLAlchemy dest-txn for "
            "postgresql/mysql/sqlserver/duckdb/generic_sql/oracle/snowflake.",
            "File/Iceberg/Kafka dests stay fail-closed.",
        ],
    }
    MATRIX_PATH.parent.mkdir(parents=True, exist_ok=True)
    MATRIX_PATH.write_text(json.dumps(payload, indent=2) + "\n")
    loaded = json.loads(MATRIX_PATH.read_text())
    assert loaded["pass"] == 15
    assert loaded["fail"] == 0
    assert loaded["measured_floor"] == 1.0
    assert loaded["platform_exactly_once_claimed"] is False


def test_eos_stream_key_prefers_cursor() -> None:
    assert (
        eos_stream_key(
            dest_type="sqlite",
            dest_database="db",
            dest_object="t",
            cursor_key="job-cursor",
        )
        == "job-cursor"
    )


def _pg_ready() -> bool:
    import socket

    try:
        with socket.create_connection(("localhost", 5432), timeout=1):
            pass
    except OSError:
        return False
    try:
        from connectors.postgresql_conn import get_connection

        with get_connection(
            host="localhost",
            port=5432,
            database="dataflow",
            username="dataflow",
            password="dataflow",
            connection_string="",
            ssl=False,
        ) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                return bool(cur.fetchone())
    except Exception:
        return False


@pytest.mark.skipif(not _pg_ready(), reason="PostgreSQL not reachable on localhost:5432")
def test_postgres_eos_apply_and_redelivery_live() -> None:
    import uuid as _uuid

    from connectors.cdc_eos_sa import sa_dest_engine_count, sa_dest_watermark_lsn

    table = f"eos_pg_{_uuid.uuid4().hex[:8]}"
    dest_cfg = {
        "type": "postgresql",
        "host": "localhost",
        "port": 5432,
        "database": "dataflow",
        "username": "dataflow",
        "password": "dataflow",
    }
    mappings = [
        {"source": "id", "target": "id", "confidence": 1.0},
        {"source": "v", "target": "v", "confidence": 1.0},
    ]
    types = {"id": "string", "v": "string"}
    key = f"pg|{table}"
    try:
        rows, _ck, summary, _del = apply_change_batch_exactly_once(
            dest_type="postgresql",
            dest_cfg=dest_cfg,
            dest_table=table,
            change=_batch("0/400", inserts=[{"id": "1", "v": "pg"}]),
            mappings=mappings,
            column_types=types,
            headers=["id", "v"],
            pk_target_cols=["id"],
            cursor_key=key,
        )
        assert summary["exactly_once_active"] is True
        assert rows == 1
        assert sa_dest_engine_count(dest_cfg, table, "postgresql") == 1
        rows2, _ck2, summary2, _del2 = apply_change_batch_exactly_once(
            dest_type="postgresql",
            dest_cfg=dest_cfg,
            dest_table=table,
            change=_batch("0/400", inserts=[{"id": "1", "v": "pg"}]),
            mappings=mappings,
            column_types=types,
            headers=["id", "v"],
            pk_target_cols=["id"],
            cursor_key=key,
        )
        assert summary2["eos_already_committed"] is True
        assert rows2 == 0
        assert sa_dest_watermark_lsn(dest_cfg, key, "postgresql") == "0/400"
    finally:
        try:
            from connectors.postgresql_conn import get_connection
            from psycopg2 import sql

            with get_connection(
                host="localhost",
                port=5432,
                database="dataflow",
                username="dataflow",
                password="dataflow",
                connection_string="",
                ssl=False,
            ) as conn:
                with conn.cursor() as cur:
                    cur.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(sql.Identifier(table)))
                    cur.execute(f"DELETE FROM {WATERMARK_TABLE} WHERE stream_key = %s", (key,))
                conn.commit()
        except Exception:
            pass
