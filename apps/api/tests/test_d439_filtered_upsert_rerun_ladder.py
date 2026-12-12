"""D439 — a filtered keyed upsert re-run over an exact destination stays green.

QA round 76-78 (SQL Server → SQL Server upsert, key id, source_filter
``qty is_not_null`` removing only id 30): the first run wrote 29 rows green;
the identical re-run into the existing 29-row table FAILED with "L4/L5
localized: row id='30' is among the source rows this run compared but not on
the destination", while a box check showed 29/29 exact.

Root cause: on a re-run the engine hands the ladder no buffered records, so
``_maybe_attach_verification_ladder`` re-reads the source table — and read the
raw table, never applying the filter the write applied (the proof oracle got
this in D331; the ladder re-read did not).

Real SQLite on both sides, the real L1–L5 ladder, no mocks.
"""

from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

import pytest

_API_ROOT = Path(__file__).resolve().parents[1]
if str(_API_ROOT) not in sys.path:
    sys.path.insert(0, str(_API_ROOT))

from src.transfer.models import EndpointConfig  # noqa: E402
from src.transfer.reconcile_step import _maybe_attach_verification_ladder  # noqa: E402

_FILTER = {"column": "qty", "op": "is_not_null"}
_COLS = ("id", "name", "qty")


def _seed() -> list[tuple]:
    # The canonical seed's shape: id 2 is '' (not NULL), id 30 is all NULL
    # except the key — the one row the filter removes.
    rows = [(i, f"n{i}", i * 10) for i in range(1, 30)]
    rows[1] = (2, "", 20)
    rows.append((30, None, None))
    return rows


def _db(path: Path, table: str, rows: list[tuple]) -> None:
    with sqlite3.connect(path) as c:
        c.execute(f'CREATE TABLE "{table}" (id INTEGER PRIMARY KEY, name TEXT, qty INTEGER)')
        c.executemany(f'INSERT INTO "{table}" VALUES (?,?,?)', rows)


def _ep(path: Path, table: str) -> EndpointConfig:
    return EndpointConfig(kind="database", format="sqlite", database=str(path), table=table)


def _ladder(tmp_path: Path, dest_rows: list[tuple], *, source_filter: dict | None, report_fields: dict | None = None):
    src, dst = tmp_path / "src.db", tmp_path / "dst.db"
    _db(src, "src_t", _seed())
    _db(dst, "dst_t", dest_rows)
    summary: dict = {"sync_mode": "upsert", "primary_key_columns": ["id"]}
    if source_filter:
        summary["source_filter"] = source_filter
    report = {
        "source_rows": len(dest_rows),
        "target_rows": len(dest_rows),
        "records_transferred": len(dest_rows),
        "passed": True,
    }
    report.update(report_fields or {})
    out = _maybe_attach_verification_ladder(
        report,
        endpoint=_ep(dst, "dst_t"),
        source_endpoint=_ep(src, "src_t"),
        records=[],  # a re-run: no buffered batch, the ladder re-reads the source
        columns=list(_COLS),
        dest_summary=summary,
        mappings=[
            {"source": "id", "target": "id", "target_type": "INTEGER"},
            {"source": "name", "target": "name", "target_type": "TEXT"},
            {"source": "qty", "target": "qty", "target_type": "INTEGER"},
        ],
        validation_mode="strict",
    )
    return out


def _ladder_passed(report: dict) -> bool:
    ladder = report.get("verification_ladder") or report.get("ladder") or {}
    return bool(ladder.get("passed"))


def _ladder_text(report: dict) -> str:
    ladder = report.get("verification_ladder") or report.get("ladder") or {}
    return f"{ladder.get('localization_summary', '')} {ladder.get('localization', '')}"


def test_filtered_rerun_over_exact_destination_is_green(tmp_path):
    exact = [r for r in _seed() if r[2] is not None]  # what the write kept: 29 rows
    out = _ladder(tmp_path, exact, source_filter=_FILTER)
    assert _ladder_passed(out), out.get("verification_ladder") or out
    assert "'30'" not in _ladder_text(out)


def test_a_real_divergence_on_a_kept_key_still_fails(tmp_path):
    """AC-3: the filter scopes the comparison; it never hides a real loss."""
    damaged = [r for r in _seed() if r[2] is not None]
    damaged[4] = (5, "WRONG", 50)
    out = _ladder(tmp_path, damaged, source_filter=_FILTER)
    assert not _ladder_passed(out), out.get("verification_ladder") or out


def test_a_missing_kept_row_still_fails(tmp_path):
    kept = [r for r in _seed() if r[2] is not None and r[0] != 7]
    out = _ladder(tmp_path, kept, source_filter=_FILTER)
    assert not _ladder_passed(out), out.get("verification_ladder") or out


def test_the_same_request_twice_gives_the_same_verdict(tmp_path):
    """AC-4: unchanged data, identical verdicts."""
    exact = [r for r in _seed() if r[2] is not None]
    verdicts = []
    for run in ("first", "second"):
        (tmp_path / run).mkdir()
        verdicts.append(_ladder_passed(_ladder(tmp_path / run, exact, source_filter=_FILTER)))
    assert verdicts == [True, True]


@pytest.mark.parametrize("failure_point", ["filter_columns", "apply_row_filter", "source_read"])
def test_failed_source_reread_never_compares_unfiltered_rows(tmp_path, monkeypatch, failure_point):
    import services.row_filter as row_filter
    import src.transfer.reconcile_step as reconcile_step

    def fail(*args, **kwargs):
        raise ValueError("simulated source verification error")

    if failure_point == "source_read":
        original_read = reconcile_step._read_verify_rows

        def read(db_type, cfg, *, table, **kwargs):
            if table == "src_t":
                fail()
            return original_read(db_type, cfg, table=table, **kwargs)

        monkeypatch.setattr(reconcile_step, "_read_verify_rows", read)
    else:
        monkeypatch.setattr(row_filter, failure_point, fail)

    # The unfiltered source equals this destination. Comparing it after a filter
    # failure would incorrectly certify rows outside the requested population.
    out = _ladder(
        tmp_path, _seed(), source_filter=_FILTER,
        report_fields={"checksum": "dest_count:30", "target_checksum": "dest_count:30"},
    )
    assert not _ladder_passed(out)
    assert out["unproven"] is True
    assert out["ladder_declined_reason"] == "source_population_read_failed"


@pytest.mark.parametrize("passed", [True, False])
def test_source_filter_failure_preserves_independent_digest_result(tmp_path, monkeypatch, passed):
    import services.row_filter as row_filter

    def fail(*args, **kwargs):
        raise ValueError("simulated source verification error")

    monkeypatch.setattr(row_filter, "apply_row_filter", fail)
    out = _ladder(
        tmp_path, _seed(), source_filter=_FILTER,
        report_fields={
            "passed": passed,
            "checksum": "source-digest",
            "target_checksum": "source-digest" if passed else "different-digest",
        },
    )
    assert out["passed"] is passed
    assert not out.get("unproven")
    assert out["ladder_declined_reason"] == "source_population_read_failed"
    assert not _ladder_passed(out)


def test_source_filter_failure_preserves_measured_count_mismatch(tmp_path, monkeypatch):
    import services.row_filter as row_filter

    def fail(*args, **kwargs):
        raise ValueError("simulated source verification error")

    monkeypatch.setattr(row_filter, "apply_row_filter", fail)
    out = _ladder(
        tmp_path, _seed(), source_filter=_FILTER,
        report_fields={
            "passed": False,
            "checksum": "dest_count:29",
            "target_checksum": "dest_count:30",
        },
    )
    assert out["passed"] is False
    assert not out.get("unproven")
    assert out["ladder_declined_reason"] == "source_population_read_failed"
