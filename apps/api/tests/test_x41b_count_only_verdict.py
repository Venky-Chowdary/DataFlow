"""X-41b: count-only engine copies must report verification_verdict 'partial'.

A count-only engine copy carries a one-sided read-back digest on
``target_checksum`` with no source digest and ``checksum_match`` unset —
the old "has a digest" test stamped ``verified`` over a run that never
compared values. Verified is earned only by a measured two-sided digest
match (the DATAFLOW_ENGINE_DIGEST ladder promotion).
"""

import sqlite3
import uuid
from pathlib import Path

import pytest

from src.transfer.engine import UniversalTransferEngine
from src.transfer.models import EndpointConfig, TransferRequest


def _run(sqlite_src: Path, sqlite_dst: Path, *, digest: bool, monkeypatch, validation_mode: str = "strict"):
    if digest:
        monkeypatch.setenv("DATAFLOW_ENGINE_DIGEST", "1")
    else:
        monkeypatch.delenv("DATAFLOW_ENGINE_DIGEST", raising=False)
    conn = sqlite3.connect(str(sqlite_src))
    try:
        conn.execute(
            "CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT NOT NULL)"
        )
        conn.executemany(
            "INSERT INTO items (id, label) VALUES (?, ?)",
            [(1, "a"), (2, "b"), (3, "c")],
        )
        conn.commit()
    finally:
        conn.close()
    request = TransferRequest(
        source=EndpointConfig(
            kind="database",
            format="sqlite",
            database=str(sqlite_src),
            table="items",
        ),
        destination=EndpointConfig(
            kind="database",
            format="sqlite",
            database=str(sqlite_dst),
            table="items_out",
        ),
        mappings=[
            {"source": "id", "target": "id", "transform": "none"},
            {"source": "label", "target": "label", "transform": "none"},
        ],
        sync_mode="full_refresh_overwrite",
        validation_mode=validation_mode,
        skip_preflight=True,
    )
    return UniversalTransferEngine().execute_tracked(request, uuid.uuid4().hex[:24])


@pytest.mark.parametrize("digest", [False, True])
def test_count_only_partial_digest_verified(tmp_path: Path, monkeypatch, digest):
    # Strict never settles for the count (algorithm audit H8): without the
    # flag the count-only "partial" verdict is a balanced-mode outcome.
    result = _run(
        tmp_path / "s.db", tmp_path / "d.db", digest=digest, monkeypatch=monkeypatch,
        validation_mode="strict" if digest else "balanced",
    )
    assert result.success, result.error
    report = result.reconciliation or {}
    if digest:
        assert report.get("checksum_match") is True
        assert report.get("assurance_level") == "full_checksum"
        assert report.get("verification_verdict") == "verified"
    else:
        assert report.get("checksum_scope") == "dest_count_equals_source_snapshot_count"
        assert report.get("verification_verdict") == "partial"


def test_strict_takes_the_reread_digest_without_the_flag(tmp_path: Path, monkeypatch):
    result = _run(tmp_path / "s.db", tmp_path / "d.db", digest=False, monkeypatch=monkeypatch)
    assert result.success, result.error
    report = result.reconciliation or {}
    assert report.get("checksum_match") is True
    assert report.get("assurance_level") == "full_checksum"
    assert report.get("verification_verdict") == "verified"


def test_count_proof_is_unproven_if_ladder_crashes(tmp_path: Path, monkeypatch):
    def fail_ladder(*args, **kwargs):
        raise RuntimeError("simulated ladder failure")

    monkeypatch.setattr("src.transfer.reconcile_step._maybe_attach_verification_ladder", fail_ladder)
    result = _run(
        tmp_path / "s.db", tmp_path / "d.db", digest=False, monkeypatch=monkeypatch,
        validation_mode="balanced",
    )
    report = result.reconciliation or {}
    assert report.get("ladder_declined_reason") == "verification_ladder_error"
    assert report.get("unproven") is True
    assert report.get("verification_verdict") != "verified"


@pytest.mark.parametrize("digest", [False, True])
def test_strict_count_proof_fails_closed_if_ladder_crashes(tmp_path: Path, monkeypatch, digest):
    def fail_ladder(*args, **kwargs):
        raise RuntimeError("simulated ladder failure")

    monkeypatch.setattr("src.transfer.reconcile_step._maybe_attach_verification_ladder", fail_ladder)
    result = _run(tmp_path / "s.db", tmp_path / "d.db", digest=digest, monkeypatch=monkeypatch)
    report = result.reconciliation or {}
    assert report.get("ladder_declined_reason") == "verification_ladder_error"
    assert report.get("unproven") is True
    assert result.success is False
    assert report.get("passed") is False
    assert "verification" in str(result.error).lower()
    assert report.get("verification_verdict") != "verified"


@pytest.mark.parametrize("validation_mode", ["strict", "maximum", "balanced"])
def test_source_reread_error_respects_validation_mode(tmp_path: Path, monkeypatch, validation_mode):
    import src.transfer.reconcile_step as reconcile_step

    read_verify_rows = reconcile_step._read_verify_rows

    def fail_source_read(db_type, cfg, *, table, **kwargs):
        if table == "items":
            raise RuntimeError("simulated source read failure")
        return read_verify_rows(db_type, cfg, table=table, **kwargs)

    monkeypatch.setattr(reconcile_step, "_read_verify_rows", fail_source_read)
    result = _run(
        tmp_path / "s.db", tmp_path / "d.db", digest=False, monkeypatch=monkeypatch,
        validation_mode=validation_mode,
    )
    report = result.reconciliation or {}
    assert report.get("ladder_declined_reason") == "source_population_read_failed"
    assert report.get("unproven") is True
    assert result.success is (validation_mode == "balanced")
    assert report.get("passed") is (validation_mode == "balanced")


@pytest.mark.parametrize("validation_mode", ["strict", "maximum", "balanced"])
def test_exceeding_ladder_budget_respects_validation_mode(tmp_path: Path, monkeypatch, validation_mode):
    import services.verification_ladder as ladder

    monkeypatch.setattr(ladder, "MAX_LADDER_ROWS", 2)
    result = _run(
        tmp_path / "s.db", tmp_path / "d.db", digest=False, monkeypatch=monkeypatch,
        validation_mode=validation_mode,
    )
    report = result.reconciliation or {}
    assert report.get("ladder_declined_reason") == "population_exceeds_ladder_budget"
    assert report.get("unproven") is True
    assert result.success is (validation_mode == "balanced")
    assert report.get("passed") is (validation_mode == "balanced")


@pytest.mark.parametrize(("table", "reason"), [
    ("items", "source_population_exceeds_budget"),
    ("items_out", "dest_population_exceeds_budget"),
])
@pytest.mark.parametrize("validation_mode", ["strict", "balanced"])
def test_reader_budget_overflow_respects_validation_mode(
    tmp_path: Path, monkeypatch, table, reason, validation_mode
):
    from services.verification_ladder import PopulationTooLarge
    import src.transfer.reconcile_step as reconcile_step

    read_verify_rows = reconcile_step._read_verify_rows

    def bounded_read(db_type, cfg, *, table, **kwargs):
        if table == target_table:
            raise PopulationTooLarge(3, 2)
        return read_verify_rows(db_type, cfg, table=table, **kwargs)

    target_table = table
    monkeypatch.setattr(reconcile_step, "_read_verify_rows", bounded_read)
    result = _run(
        tmp_path / "s.db", tmp_path / "d.db", digest=False, monkeypatch=monkeypatch,
        validation_mode=validation_mode,
    )
    report = result.reconciliation or {}
    assert report.get("ladder_declined_reason") == reason
    assert report.get("unproven") is True
    assert result.success is (validation_mode == "balanced")


@pytest.mark.parametrize(("table", "empty", "reason"), [
    ("items_out", False, "dest_population_read_failed"),
    ("items", True, "source_or_dest_population_empty"),
])
@pytest.mark.parametrize("validation_mode", ["strict", "balanced"])
def test_unreadable_or_empty_population_respects_validation_mode(
    tmp_path: Path, monkeypatch, table, empty, reason, validation_mode
):
    import src.transfer.reconcile_step as reconcile_step

    read_verify_rows = reconcile_step._read_verify_rows

    def failed_read(db_type, cfg, *, table, **kwargs):
        if table == target_table:
            if empty:
                return []
            raise RuntimeError("simulated destination read failure")
        return read_verify_rows(db_type, cfg, table=table, **kwargs)

    target_table = table
    monkeypatch.setattr(reconcile_step, "_read_verify_rows", failed_read)
    result = _run(
        tmp_path / "s.db", tmp_path / "d.db", digest=False, monkeypatch=monkeypatch,
        validation_mode=validation_mode,
    )
    report = result.reconciliation or {}
    assert report.get("ladder_declined_reason") == reason
    assert report.get("unproven") is True
    assert result.success is (validation_mode == "balanced")


def test_count_token_match_is_not_independent_value_proof(tmp_path: Path, monkeypatch):
    import src.transfer.reconcile_step as reconcile_step

    def decline_with_count_match(report, **kwargs):
        report.update({
            "source_checksum": "dest_count:3",
            "target_checksum": "dest_count:3",
            "checksum_match": True,
            "unproven": True,
            "ladder_declined_reason": "population_exceeds_ladder_budget",
        })
        return report

    monkeypatch.setattr(reconcile_step, "_maybe_attach_verification_ladder", decline_with_count_match)
    result = _run(tmp_path / "s.db", tmp_path / "d.db", digest=False, monkeypatch=monkeypatch)
    assert result.success is False
    assert (result.reconciliation or {}).get("unproven") is True
