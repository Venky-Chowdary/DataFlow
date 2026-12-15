"""Reproduction probes for P0 stories DW-D319 and DW-D402 (CSV -> SQLite, real engine).

Each test asserts the story's acceptance criterion; a failure is the defect.
"""

from __future__ import annotations

import sqlite3
import uuid

import pytest

from src.transfer.engine import UniversalTransferEngine
from src.transfer.models import EndpointConfig, TransferRequest
from tests.test_d420_null_key_check_honours_source_filter import store  # noqa: F401


# ---------------------------------------------------------------------------
# DW-D319
# ---------------------------------------------------------------------------

def _d319_csv() -> bytes:
    lines = ["id,qty,d,name"]
    for i in range(1, 31):
        if i == 15:
            lines.append(f"{i},NOTANUMBER,2024-13-45,n{i}")
        else:
            lines.append(f"{i},{i * 10},2024-01-{(i % 28) + 1:02d},n{i}")
    return ("\n".join(lines) + "\n").encode()


def _qty_values() -> list[str]:
    return [str(i * 10) for i in range(1, 30)] + ["NOTANUMBER"]


def test_d319_infer_column_keeps_dominant_integer():
    """AC-1 at inference: 29 ints + 1 stray -> INTEGER (dominant type), for a file's rows."""
    from services.schema_inference import infer_column

    intel = infer_column(_qty_values(), field_name="qty", invalid_calendar_votes=True)
    assert intel["logical_type"] == "INTEGER", intel
    # A database's sampled text stays text: the vote is a file-only rule.
    assert infer_column(_qty_values(), field_name="qty")["logical_type"] == "VARCHAR"
    # Too many strays: the column really is text.
    mixed = [str(i) for i in range(8)] + ["a", "b"]
    assert infer_column(mixed, field_name="qty", invalid_calendar_votes=True)["logical_type"] == "VARCHAR"


def test_d319_file_parser_infer_schema_keeps_dominant_integer():
    """Same rule through the file read path (FileParser.infer_schema)."""
    from services.file_parser import FileParser

    rows = [{"qty": v} for v in _qty_values()]
    schema = FileParser.infer_schema(rows, invalid_calendar_votes=True)
    assert schema["qty"] in {"INTEGER", "BIGINT"}, schema


def test_d319_plan_warns_when_qty_becomes_text():
    """AC-2: an operator who keeps TEXT is told qty becomes TEXT (plan path)."""
    from services.preflight_service import run_file_preflight

    sample = [{"qty": v} for v in _qty_values()]
    preflight = run_file_preflight(
        columns=["qty"], column_types={"qty": "VARCHAR"}, row_count=len(sample),
        mappings=[{"source": "qty", "target": "qty", "source_type": "VARCHAR",
                   "target_type": "TEXT", "confidence": 1.0, "user_override": True}],
        destination_connected=True, sample_rows=sample, source_kind="file",
        source_format="csv", destination_db_type="sqlite", destination_table_exists=False,
        destination_can_create=True, destination_can_write=True,
        sync_mode="full_refresh_overwrite",
    )
    mixed = [w for w in preflight.get("warnings", []) if w.get("id") == "mixed_type_text"]
    assert len(mixed) == 1 and mixed[0]["details"]["dominant_type"] == "INTEGER", preflight.get("warnings")


def _d319_run(store, tmp_path, column_types=None):
    dest = tmp_path / "d319.db"
    request = TransferRequest(
        source=EndpointConfig(kind="file", format="csv"),
        source_content=_d319_csv(), source_filename="bad.csv",
        destination=EndpointConfig(kind="database", format="sqlite", database=str(dest), table="t"),
        **({"column_types": column_types} if column_types else {}),
        sync_mode="full_refresh_overwrite", validation_mode="balanced",
    )
    job_id = "d319" + uuid.uuid4().hex[:12]
    store.update_job_status(job_id, "pending", transfer_request={})
    result = UniversalTransferEngine().execute_tracked(request, job_id)
    types, ids = {}, []
    if dest.exists():
        with sqlite3.connect(dest) as db:
            types = {r[1]: str(r[2]).upper() for r in db.execute("PRAGMA table_info(t)")}
            ids = [int(r[0]) for r in db.execute("SELECT id FROM t ORDER BY id")] if types else []
    return result, store.get_job(job_id) or {}, types, ids


def test_d319_leading_zero_identifier_is_written_unchanged(store, tmp_path):
    """Plain integers plus 007 stay text. The run writes 007, not 7."""
    lines = ["id,qty"]
    for i in range(1, 30):
        lines.append(f"{i},{i}")
    lines.append("30,007")
    lines.append("31,+007")
    dest = tmp_path / "d319z.db"
    request = TransferRequest(
        source=EndpointConfig(kind="file", format="csv"),
        source_content=("\n".join(lines) + "\n").encode(),
        source_filename="codes.csv",
        destination=EndpointConfig(kind="database", format="sqlite", database=str(dest), table="t"),
        sync_mode="full_refresh_overwrite", validation_mode="balanced",
    )
    job_id = "d319z" + uuid.uuid4().hex[:12]
    store.update_job_status(job_id, "pending", transfer_request={})
    result = UniversalTransferEngine().execute_tracked(request, job_id)
    assert result.success, result.error
    with sqlite3.connect(dest) as db:
        types = {r[1]: str(r[2]).upper() for r in db.execute("PRAGMA table_info(t)")}
        stored = {str(i): str(v) for i, v in db.execute("SELECT id, qty FROM t")}
    assert "INT" not in types.get("qty", ""), types
    assert stored["30"] == "007", stored
    assert stored["31"] == "+007", stored
    assert stored["7"] == "7"


def test_d319_dash_is_quarantined_and_nan_is_written_as_nan(store, tmp_path):
    """A decimal column quarantines '-' and writes 'nan' as NaN (DATA-8)."""
    lines = ["id,amount"]
    for i in range(1, 21):
        lines.append(f"{i},{i}.25")
    lines.append("21,-")
    lines.append("22,nan")
    dest = tmp_path / "d319n.db"
    request = TransferRequest(
        source=EndpointConfig(kind="file", format="csv"),
        source_content=("\n".join(lines) + "\n").encode(),
        source_filename="amounts.csv",
        destination=EndpointConfig(kind="database", format="sqlite", database=str(dest), table="t"),
        mappings=[{"source": c, "target": c} for c in ("id", "amount")],
        column_types={"id": "BIGINT", "amount": "DECIMAL"},
        sync_mode="full_refresh_overwrite", validation_mode="balanced",
        skip_preflight=True,
    )
    job_id = "d319n" + uuid.uuid4().hex[:12]
    store.update_job_status(job_id, "pending", transfer_request={})
    result = UniversalTransferEngine().execute_tracked(request, job_id)
    assert result.success, result.error
    job = store.get_job(job_id) or {}
    with sqlite3.connect(dest) as db:
        stored = {int(i): v for i, v in db.execute("SELECT id, amount FROM t")}
    assert 21 not in stored, stored
    assert str(stored[22]).lower() == "nan", stored
    rejected = (job.get("destination_summary") or {}).get("rejected_details") or []
    held = {int(r.get("row") or 0) for r in rejected}
    assert held == {21}, rejected


def test_d319_execute_default_keeps_qty_integer_and_quarantines_row_15(store, tmp_path):
    """AC-1 end to end with no operator remap: qty INTEGER, row 15 held out."""
    result, job, types, ids = _d319_run(store, tmp_path)
    assert "INT" in types.get("qty", ""), (types, result.success, result.error)
    assert 15 not in ids and len(ids) == 29, ids


def test_d319_execute_automap_and_source_schema_agree_on_qty(store, tmp_path):
    """R8 inside one run: the auto-mapped target type equals the inferred source type."""
    result, job, _types, _ids = _d319_run(store, tmp_path)
    blob = repr(job)
    assert "qty VARCHAR \\u2192 INTEGER" not in blob and "qty VARCHAR → INTEGER" not in blob, result.error


def test_d319_execute_operator_remap_quarantines_row_15_with_both_issues(store, tmp_path):
    """The remedy the plan names: remap qty INTEGER (+ d DATE) -> 29 rows, row 15 lists 2 issues."""
    dest = tmp_path / "d319r.db"
    request = TransferRequest(
        source=EndpointConfig(kind="file", format="csv"),
        source_content=_d319_csv(), source_filename="bad.csv",
        destination=EndpointConfig(kind="database", format="sqlite", database=str(dest), table="t"),
        mappings=[{"source": c, "target": c} for c in ("id", "qty", "d", "name")],
        column_types={"id": "BIGINT", "qty": "BIGINT", "d": "DATE", "name": "TEXT"},
        sync_mode="full_refresh_overwrite", validation_mode="balanced", skip_preflight=True,
    )
    job_id = "d319" + uuid.uuid4().hex[:12]
    store.update_job_status(job_id, "pending", transfer_request={})
    result = UniversalTransferEngine().execute_tracked(request, job_id)
    job = store.get_job(job_id) or {}
    with sqlite3.connect(dest) as db:
        types = {r[1]: str(r[2]).upper() for r in db.execute("PRAGMA table_info(t)")}
        ids = [int(r[0]) for r in db.execute("SELECT id FROM t ORDER BY id")]
    assert result.success, result.error
    assert "INT" in types.get("qty", ""), types
    assert 15 not in ids and len(ids) == 29, ids
    rejected = (job.get("destination_summary") or {}).get("rejected_details") or []
    issues = sorted({(int(r.get("row") or 0), str(r.get("column"))) for r in rejected})
    assert issues == [(15, "d"), (15, "qty")], rejected


# ---------------------------------------------------------------------------
# DW-D402
# ---------------------------------------------------------------------------

_D402_CSV = b"id,name\n1,name_1\n2,name_2\n3,name_3\n4,name_4\n3,name_3 latest\n5,name_5\n"


@pytest.mark.parametrize("stream", [False, True], ids=["buffered", "streaming"])
@pytest.mark.parametrize("where", ["source", "destination"])
def test_d402_overwrite_dedupe_key_keeps_last_copy(tmp_path, store, monkeypatch, stream, where):
    """AC-1 execute: one row for id 3 = 'NAME_3 LATEST' after the upper transform."""
    import src.transfer.file_stream as file_stream

    monkeypatch.setattr(file_stream, "STREAM_THRESHOLD", 1 if stream else 1000)
    dest_path = tmp_path / "dest.db"
    extra = {"dedupe_key": "id"}
    request = TransferRequest(
        source=EndpointConfig(kind="file", format="csv", extra=extra if where == "source" else {}),
        source_filename="dups.csv", source_content=_D402_CSV,
        destination=EndpointConfig(kind="database", format="sqlite", database=str(dest_path),
                                   table="items", extra=extra if where == "destination" else {}),
        sync_mode="full_refresh_overwrite", validation_mode="strict",
        mappings=[
            {"source": "id", "target": "id", "target_type": "INTEGER", "confidence": 0.99},
            {"source": "name", "target": "name", "target_type": "TEXT", "confidence": 0.99,
             "transform": "upper"},
        ],
    )
    job_id = "d402" + uuid.uuid4().hex[:12]
    store.update_job_status(job_id, "pending", transfer_request={})
    result = UniversalTransferEngine().execute_tracked(request, job_id)
    assert result.success, result.error
    with sqlite3.connect(dest_path) as db:
        rows = [(int(k), v) for k, v in db.execute("SELECT id, name FROM items ORDER BY id")]
    assert rows == [(1, "NAME_1"), (2, "NAME_2"), (3, "NAME_3 LATEST"), (4, "NAME_4"), (5, "NAME_5")]
    job = store.get_job(job_id) or {}
    assert job["route"] == ("file_streaming" if stream else "buffered")


def test_d402_plan_discloses_last_occurrence_wins():
    """AC-1 plan: the execute disclosure names keep_last and 'last row'."""
    from services.execute_dedupe import apply_execute_dedupe

    request = TransferRequest(
        source=EndpointConfig(kind="file", format="csv"), source_filename="dups.csv",
        source_content=_D402_CSV,
        destination=EndpointConfig(kind="database", format="sqlite", database=":memory:", table="t"),
        sync_mode="full_refresh_overwrite",
    )
    disclosed = apply_execute_dedupe(request, dedupe_key="id")
    assert disclosed.get("in_file_dedupe") == "keep_last", disclosed
    assert "last row" in disclosed.get("in_file_dedupe_note", ""), disclosed


def test_d402_append_with_dedupe_key_refuses_at_plan_and_execute(tmp_path, store):
    """AC-2: a key the route cannot honour is refused (plan rule == execute rule), nothing written."""
    from services.preflight_source_kind import dedupe_key_unhonoured_reason

    reason = dedupe_key_unhonoured_reason(source_kind="file", source_format="csv",
                                          sync_mode="full_refresh_append", dedupe_key="id",
                                          mode_was_explicit=True)
    assert reason
    dest_path = tmp_path / "dest.db"
    request = TransferRequest(
        source=EndpointConfig(kind="file", format="csv", extra={"dedupe_key": "id"}),
        source_filename="dups.csv", source_content=_D402_CSV,
        destination=EndpointConfig(kind="database", format="sqlite", database=str(dest_path), table="items"),
        sync_mode="full_refresh_append", validation_mode="strict",
    )
    job_id = "d402" + uuid.uuid4().hex[:12]
    store.update_job_status(job_id, "pending", transfer_request={})
    result = UniversalTransferEngine().execute_tracked(request, job_id)
    assert result.success is False and "dedupe" in str(result.error).lower()
    if dest_path.exists():
        with sqlite3.connect(dest_path) as db:
            names = [r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")]
            assert "items" not in names or not db.execute("SELECT COUNT(*) FROM items").fetchone()[0]


@pytest.mark.parametrize("mode", ["balanced", "strict"])
def test_d402_proof_fails_when_duplicates_were_written(tmp_path, mode):
    """AC-3: duplicates on the destination under a dedupe ask -> proof fails in every mode."""
    from services.dedupe_postwrite import apply_infile_dedupe_check, infile_dedupe_check

    dest = tmp_path / "dup.db"
    with sqlite3.connect(dest) as db:
        db.execute("CREATE TABLE items (id INTEGER, name TEXT)")
        db.executemany("INSERT INTO items VALUES (?, ?)",
                       [(1, "a"), (3, "NAME_3"), (3, "NAME_3 LATEST"), (5, "e")])
    check = infile_dedupe_check(
        {"dedupe_key_targets": ["id"], "dedupe_key_equality": "exact"},
        db_type="sqlite", cfg={"database": str(dest)}, schema="", table_name="items",
        whole_table=True, sql_dialect="sqlite",
    )
    assert check is not None and check["status"] == "failed", check
    report = {"passed": True, "message": "Row fidelity verified (6 rows)"}
    apply_infile_dedupe_check(report, check, validation_mode=mode)
    assert report["passed"] is False and report["verification_verdict"] == "failed", report


@pytest.mark.parametrize("stream", [False, True], ids=["buffered", "streaming"])
def test_d402_engine_proof_fails_when_collapse_is_skipped(tmp_path, store, monkeypatch, stream):
    """AC-3 end to end: sabotage the collapse; the run must not be green with id 3 twice."""
    import services.duplicate_policy as dp
    import src.transfer.file_stream as file_stream

    monkeypatch.setattr(file_stream, "STREAM_THRESHOLD", 1 if stream else 1000)
    monkeypatch.setattr(dp, "keep_last_records", lambda request, records, schema=None: records)

    def _passthrough(batches, key_columns, **_kw):
        yield from batches

    monkeypatch.setattr(dp, "iter_keep_last", _passthrough)
    dest_path = tmp_path / "dest.db"
    request = TransferRequest(
        source=EndpointConfig(kind="file", format="csv", extra={"dedupe_key": "id"}),
        source_filename="dups.csv", source_content=_D402_CSV,
        destination=EndpointConfig(kind="database", format="sqlite", database=str(dest_path), table="items"),
        sync_mode="full_refresh_overwrite", validation_mode="balanced",
    )
    job_id = "d402" + uuid.uuid4().hex[:12]
    store.update_job_status(job_id, "pending", transfer_request={})
    result = UniversalTransferEngine().execute_tracked(request, job_id)
    landed = []
    if dest_path.exists():
        with sqlite3.connect(dest_path) as db:
            if db.execute("SELECT name FROM sqlite_master WHERE name='items'").fetchone():
                landed = [int(r[0]) for r in db.execute("SELECT id FROM items")]
    job = store.get_job(job_id) or {}
    assert result.success is False, ("duplicates written under a green run", landed, job.get("message"))
    assert "dedupe" in (str(result.error) + repr(job)).lower(), result.error
    print("D402-SABOTAGE", stream, "landed_ids=", sorted(landed), "error=", result.error)


def test_d402_proof_engine_stamps_dedupe_ask_on_overwrite(tmp_path, store):
    """R9: the engine's own Gate-8 report carries the dedupe_key_unique check."""
    dest_path = tmp_path / "dest.db"
    request = TransferRequest(
        source=EndpointConfig(kind="file", format="csv", extra={"dedupe_key": "id"}),
        source_filename="dups.csv", source_content=_D402_CSV,
        destination=EndpointConfig(kind="database", format="sqlite", database=str(dest_path), table="items"),
        sync_mode="full_refresh_overwrite", validation_mode="strict",
    )
    job_id = "d402" + uuid.uuid4().hex[:12]
    store.update_job_status(job_id, "pending", transfer_request={})
    result = UniversalTransferEngine().execute_tracked(request, job_id)
    assert result.success, result.error
    job = store.get_job(job_id) or {}
    blob = repr(job)
    assert "dedupe_key_unique" in blob, sorted(job.keys())


def test_d467_leading_zero_past_the_infer_window_is_quarantined(store, tmp_path):
    """007 on row 200 is not in the 100-row type sample. The numeric column must not store 7."""
    lines = ["id,qty"]
    for i in range(1, 200):
        lines.append(f"{i},{i}")
    lines.append("200,007")
    lines.append("201,+007")
    lines.append("202,-007")
    dest = tmp_path / "d467.db"
    request = TransferRequest(
        source=EndpointConfig(kind="file", format="csv"),
        source_content=("\n".join(lines) + "\n").encode(),
        source_filename="late.csv",
        destination=EndpointConfig(kind="database", format="sqlite", database=str(dest), table="t"),
        sync_mode="full_refresh_overwrite", validation_mode="balanced",
    )
    job_id = "d467" + uuid.uuid4().hex[:12]
    store.update_job_status(job_id, "pending", transfer_request={})
    result = UniversalTransferEngine().execute_tracked(request, job_id)
    assert result.success, result.error
    job = store.get_job(job_id) or {}
    with sqlite3.connect(dest) as db:
        types = {r[1]: str(r[2]).upper() for r in db.execute("PRAGMA table_info(t)")}
        stored = {int(i): v for i, v in db.execute("SELECT id, qty FROM t")}
    assert "INT" in types.get("qty", ""), types
    rejected_now = (job.get("destination_summary") or {}).get("rejected_details") or []
    assert stored.get(200) != 7 and stored.get(200) != "7", (stored.get(200), rejected_now[:2], types)
    assert stored.get(201) not in {7, "7", 7.0}, stored.get(201)
    assert 200 not in stored and 201 not in stored and 202 not in stored, {
        k: stored[k] for k in (200, 201, 202) if k in stored
    }
    assert stored[1] == 1 or str(stored[1]) == "1"
    rejected = (job.get("destination_summary") or {}).get("rejected_details") or []
    reasons = " ".join(str(r.get("reason") or "") for r in rejected)
    assert "leading zero" in reasons.lower(), rejected
    held = {int(r.get("row") or 0) for r in rejected}
    assert {200, 201, 202} <= held, rejected


def test_d467_decimal_comma_prices_load(store, tmp_path):
    """A European price column below 1 is not a leading-zero identifier."""
    prices = ["12,50", "0,5", "0,07", "3,25", "0,50"]
    lines = ["id,price"]
    for i in range(1, 65):
        lines.append(f'{i},"{prices[(i - 1) % len(prices)]}"')
    dest = tmp_path / "eu.db"
    request = TransferRequest(
        source=EndpointConfig(kind="file", format="csv"),
        source_content=("\n".join(lines) + "\n").encode(),
        source_filename="prices.csv",
        destination=EndpointConfig(kind="database", format="sqlite", database=str(dest), table="t"),
        sync_mode="full_refresh_overwrite",
        validation_mode="balanced",
        number_locale="EU",
    )
    job_id = "d467eu" + uuid.uuid4().hex[:10]
    store.update_job_status(job_id, "pending", transfer_request={})
    result = UniversalTransferEngine().execute_tracked(request, job_id)
    assert result.success, result.error
    with sqlite3.connect(dest) as db:
        rows = list(db.execute("SELECT id, price FROM t ORDER BY id"))
    assert len(rows) == 64, (len(rows), result.error)
    by_id = {int(i): v for i, v in rows}
    # Row 3 is 0,07: seven hundredths, written, not dropped and not stored as 7.
    assert float(str(by_id[3]).replace(",", ".")) == pytest.approx(0.07)
    assert float(str(by_id[2]).replace(",", ".")) == pytest.approx(0.5)


def test_d467_file_with_007_in_the_sample_quarantines_the_row(store, tmp_path):
    """A local file that shows 007 must quarantine that row, not fail the job."""
    lines = ["id,qty"]
    for i in range(1, 30):
        lines.append(f"{i},{i}")
    lines.append("30,007")
    lines.append("31,0042")
    dest = tmp_path / "early.db"
    with sqlite3.connect(dest) as db:
        db.execute("CREATE TABLE t (id INTEGER, qty BIGINT)")
    request = TransferRequest(
        source=EndpointConfig(kind="file", format="csv"),
        source_content=("\n".join(lines) + "\n").encode(),
        source_filename="early.csv",
        destination=EndpointConfig(
            kind="database", format="sqlite", database=str(dest), table="t",
        ),
        sync_mode="full_refresh_append",
        validation_mode="balanced",
    )
    job_id = "d467early" + uuid.uuid4().hex[:8]
    store.update_job_status(job_id, "pending", transfer_request={})
    result = UniversalTransferEngine().execute_tracked(request, job_id)
    assert result.success, result.error
    with sqlite3.connect(dest) as db:
        stored = {int(i): v for i, v in db.execute("SELECT id, qty FROM t")}
    assert 1 in stored and 30 not in stored and 31 not in stored, {
        k: stored.get(k) for k in (1, 30, 31)
    }
    job = store.get_job(job_id) or {}
    reasons = " ".join(
        str(r.get("reason") or "")
        for r in ((job.get("destination_summary") or {}).get("rejected_details") or [])
    )
    assert "leading zero" in reasons.lower(), reasons


def test_d467_postgres_numeric_keeps_decimal_commas_and_quarantines_007(store):
    """postgres numeric(12,2) loads 0,07; a BIGINT column quarantines 007."""
    import psycopg2

    from tests.helpers.live_env import pg_creds, pg_up

    if not pg_up():
        pytest.skip("live PostgreSQL not configured")
    p = pg_creds()
    token = uuid.uuid4().hex[:8]
    price = f"d467p_{token}"
    qty = f"d467q_{token}"
    pg = psycopg2.connect(
        host=p["host"], port=int(p["port"]), user=p["username"],
        password=p["password"], dbname=p["database"],
    )
    pg.autocommit = True
    with pg.cursor() as cur:
        cur.execute(f"CREATE TABLE {price} (id int, price numeric(12,2))")
        cur.execute(f"CREATE TABLE {qty} (id int, qty bigint)")
    try:
        prices = ["12,50", "0,5", "0,07", "3,25", "0,50"]
        lines = ["id,price"]
        for i in range(1, 65):
            lines.append(f'{i},"{prices[(i - 1) % len(prices)]}"')
        def _pg_dest(table: str) -> EndpointConfig:
            return EndpointConfig(
                kind="database", format="postgresql", host=str(p["host"]),
                port=int(p["port"]), database=str(p["database"]),
                username=str(p["username"]), password=str(p["password"]),
                table=table,
            )

        request = TransferRequest(
            source=EndpointConfig(kind="file", format="csv"),
            source_content=("\n".join(lines) + "\n").encode(),
            source_filename="prices.csv",
            destination=_pg_dest(price),
            sync_mode="full_refresh_append", validation_mode="balanced",
            number_locale="EU",
        )
        job_id = "d467pg" + uuid.uuid4().hex[:8]
        store.update_job_status(job_id, "pending", transfer_request={})
        result = UniversalTransferEngine().execute_tracked(request, job_id)
        assert result.success, result.error
        with pg.cursor() as cur:
            cur.execute(f"SELECT count(*), min(price), max(price) FROM {price}")
            count, lo, hi = cur.fetchone()
        assert count == 64, count
        assert float(lo) == pytest.approx(0.07)
        assert float(hi) == pytest.approx(12.50)

        qlines = ["id,qty"]
        for i in range(1, 30):
            qlines.append(f"{i},{i}")
        qlines.append("30,007")
        qreq = TransferRequest(
            source=EndpointConfig(kind="file", format="csv"),
            source_content=("\n".join(qlines) + "\n").encode(),
            source_filename="codes.csv",
            destination=_pg_dest(qty),
            sync_mode="full_refresh_append", validation_mode="balanced",
        )
        qjob = "d467pgq" + uuid.uuid4().hex[:8]
        store.update_job_status(qjob, "pending", transfer_request={})
        qresult = UniversalTransferEngine().execute_tracked(qreq, qjob)
        assert qresult.success, qresult.error
        with pg.cursor() as cur:
            cur.execute(f"SELECT qty FROM {qty} WHERE id = 30")
            assert cur.fetchone() is None
            cur.execute(f"SELECT qty FROM {qty} WHERE id = 1")
            assert cur.fetchone()[0] == 1
    finally:
        with pg.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS {price}")
            cur.execute(f"DROP TABLE IF EXISTS {qty}")
        pg.close()


def test_d467_parquet_007_is_quarantined_not_a_blocked_job(store, tmp_path):
    """Parquet uses the same file Map and write as a CSV upload."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    import io

    ids = list(range(1, 32))
    qtys = [str(i) for i in range(1, 30)] + ["007", "0042"]
    buf = io.BytesIO()
    pq.write_table(pa.table({"id": ids, "qty": qtys}), buf)
    dest = tmp_path / "pq.db"
    with sqlite3.connect(dest) as db:
        db.execute("CREATE TABLE t (id INTEGER, qty BIGINT)")
    request = TransferRequest(
        source=EndpointConfig(kind="file", format="parquet"),
        source_content=buf.getvalue(),
        source_filename="codes.parquet",
        destination=EndpointConfig(
            kind="database", format="sqlite", database=str(dest), table="t",
        ),
        sync_mode="full_refresh_append", validation_mode="balanced",
    )
    job_id = "d467pq" + uuid.uuid4().hex[:8]
    store.update_job_status(job_id, "pending", transfer_request={})
    result = UniversalTransferEngine().execute_tracked(request, job_id)
    assert result.success, result.error
    with sqlite3.connect(dest) as db:
        stored = {int(i): v for i, v in db.execute("SELECT id, qty FROM t")}
    assert 1 in stored and 30 not in stored, stored.get(30)


def test_d467_object_stores_share_the_file_quarantine_path():
    """SFTP, GCS and Azure are record batches, so a bad numeric cell is a row holdout."""
    from services.preflight_source_kind import source_is_record_batch
    from services.validation_mode_contract import mode_holds_out_refusal

    reason = "Invalid integer: '007' keeps a leading zero; an integer column would drop it"
    for fmt in ("sftp", "gcs", "adls", "s3", "azure_blob_storage", "azure_data_lake"):
        assert source_is_record_batch("database", fmt), fmt
        assert mode_holds_out_refusal("balanced", reason, record_batch=True)
