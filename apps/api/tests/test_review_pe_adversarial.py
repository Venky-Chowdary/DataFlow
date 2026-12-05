"""Independent-review probes for the D372 / D418 / D440 plan-Execute fixes.

Each test asserts the behaviour the product should keep; run on base and branch.
"""

from __future__ import annotations

import sqlite3
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest


# --------------------------------------------------------------------------- D372
@pytest.mark.parametrize(
    "value",
    [
        datetime(2026, 1, 1, 0, 0, 0, 123456),
        datetime(2026, 1, 1, 0, 0, 0),
        datetime(2026, 7, 1, 10, 0, 0, 5, tzinfo=timezone(timedelta(hours=-4))),
        datetime(2026, 7, 1, 10, 0, 0, 5, tzinfo=timezone.utc),
        datetime(2026, 11, 1, 1, 30, fold=1),
    ],
)
def test_six_digit_datetime_serialises_byte_identical(value) -> None:
    from services.value_serializer import evidence_text, sanitize_json_value

    assert sanitize_json_value(value) == value.isoformat()
    assert evidence_text(value) == str(value).strip()
    assert sanitize_json_value({"a": [value]}) == {"a": [value.isoformat()]}


def test_pandas_timestamp_and_nat_unchanged() -> None:
    pd = pytest.importorskip("pandas")
    from services.value_serializer import evidence_text, sanitize_json_value

    ts = pd.Timestamp("2026-01-01 00:00:00.123456789")
    assert evidence_text(ts) == str(ts)
    assert sanitize_json_value(ts) in (ts.isoformat(), None, str(ts))
    assert evidence_text(pd.Timestamp("2026-01-01 00:00:00", tz="UTC")) == "2026-01-01 00:00:00+00:00"


def _sqlite_heap(path: str) -> None:
    con = sqlite3.connect(path)
    con.execute("CREATE TABLE q3_tiny (dt TEXT, id INTEGER)")  # heap: no PK
    con.executemany("INSERT INTO q3_tiny VALUES (?, ?)", [(f"2026-01-01 00:00:{i:02d}", i) for i in range(60)])
    con.commit()
    con.close()


def test_sql_server_plan_sample_does_not_scan_the_whole_table(tmp_path, monkeypatch) -> None:
    """A plan's 50-row SQL Server sample must not COUNT(*) or sort the table.

    The preview is ``SELECT TOP n``. The Execute reader (generic_sql) reflects,
    orders a heap by its first column (a full sort) and runs an unbudgeted
    ``COUNT(*)``: no LOCK_TIMEOUT, no tool-deadline tie-in (MySQL's reader has
    MAX_EXECUTION_TIME from remaining_seconds; generic_sql has none).
    """
    import sqlalchemy as sa

    import connectors.generic_sql as gs
    import src.ai.copilot.query_tools as query_tools
    import src.transfer.adapters as adapters
    from src.ai.copilot.transfer_tools import _sample_rows

    db = str(tmp_path / "heap.db")
    _sqlite_heap(db)
    engine = sa.create_engine(f"sqlite:///{db}")
    seen: list[str] = []

    @sa.event.listens_for(engine, "before_cursor_execute")
    def _capture(conn, cursor, statement, params, context, executemany):  # noqa: ANN001
        seen.append(" ".join(statement.split()).upper())

    monkeypatch.setattr(gs, "_engine", lambda cfg: engine)
    monkeypatch.setattr(gs, "release_engine", lambda e: None)
    monkeypatch.setattr(gs, "_schema_name", lambda cfg: None)
    monkeypatch.setattr(
        adapters,
        "resolve_connector_config",
        lambda ep: {"type": "sqlserver", "host": "8.8.8.8", "port": 1433, "database": "d",
                    "username": "u", "password": "p", "schema": "", "connection_string": ""},
    )
    introspects: list[str] = []
    monkeypatch.setattr(
        adapters, "_introspect_table_schema",
        lambda *a, **k: introspects.append("introspect") or {},
    )
    import services.egress_guard as eg
    from contextlib import nullcontext

    monkeypatch.setattr(eg, "connector_dial_scope", lambda *a, **k: nullcontext())

    class _Res:
        success = True
        error = ""
        output = {"rows": [{"dt": "2026-01-01T00:00:00", "id": 0}]}

    preview_calls: list[int] = []

    def _preview(**kw):
        preview_calls.append(kw.get("limit"))
        return _Res()

    monkeypatch.setattr(query_tools, "sample_connector_object", _preview)
    rows = _sample_rows({"id": "c1", "type": "sqlserver"}, "q3_tiny", limit=50)
    assert rows
    full_scans = [s for s in seen if "COUNT(" in s or ("ORDER BY" in s and "Q3_TINY" in s)]
    assert not full_scans, {"statements": full_scans, "extra_introspects": introspects}


# --------------------------------------------------------------------------- D440
class _FakeOraEngine:
    def __init__(self, message: str):
        self.message = message
        self.connects = 0

    def connect(self):
        self.connects += 1
        raise RuntimeError(self.message)

    def dispose(self):
        pass


@pytest.mark.parametrize(
    "message",
    [
        "DatabaseError: ORA-01017: invalid username/password; logon denied",
        "DatabaseError: ORA-28000: The account is locked.",
    ],
)
def test_oracle_bad_login_names_the_credential_not_retry(monkeypatch, message) -> None:
    """A refused Oracle sign-in is a credential finding, not 'retry the plan'."""
    import connectors.generic_sql as gs
    import services.schema_introspect_enterprise as ent
    from src.ai.copilot.transfer_tools import _source_read_error

    fake = _FakeOraEngine(message)
    monkeypatch.setattr(gs, "_engine", lambda cfg: fake)
    monkeypatch.setattr(gs, "introspect_table_schema", lambda cfg, table: {"ok": False, "error": message, "columns": []}, raising=False)
    info = ent._introspect_oracle(host="db.example.com", port=1521, database="ORCLPDB1",
                                  username="scott", password="x", table="T")
    assert info["ok"] is False
    src_conn = {"id": "c1", "type": "oracle", "name": "ora-src", "host": "db.example.com"}
    msg = _source_read_error(src_conn, "T", str(info.get("error") or ""),
                             types_unread=bool(info.get("native_types_unavailable"))) \
        if "types_unread" in _source_read_error.__code__.co_varnames else \
        _source_read_error(src_conn, "T", str(info.get("error") or ""))
    print("connects:", fake.connects, "| msg:", msg)
    assert "retry the plan" not in msg.lower(), msg


# --------------------------------------------------------------------------- D418
@pytest.mark.parametrize("db", ["salesforce", "hubspot", "s3", "couchbase", "neo4j", "influxdb"])
@pytest.mark.parametrize("tgt", ["VARCHAR", "STRING"])
def test_decimal_into_existing_text_field_on_non_kafka_keeps_its_review(db, tgt) -> None:
    """The D418 carrier rule is Kafka's; other engines' review is unchanged."""
    from services.mapping_pipeline import run_mapping_pipeline

    out = run_mapping_pipeline(
        ["amount"], ["amount"],
        source_schemas=[{"name": "amount", "inferred_type": "DECIMAL(12,2)"}],
        target_schemas=[{"name": "amount", "inferred_type": tgt}],
        use_llm=False, source_samples={"amount": ["1.10", "22.05", "333.00", "4.40"]},
        destination_db_type=db, sync_mode="full_refresh_append", destination_table_exists=True,
    )
    assert out["mappings"][0].get("requires_review") is True, out["mappings"][0].get("confidence")


def test_kafka_sized_decimal_target_still_bounded_in_residue_verdict() -> None:
    """A declared DECIMAL(5,2) Kafka field is not judged 'holds every digit'."""
    from services.decimal_observe import _exact_decimal_holds

    assert not _exact_decimal_holds({"exact_scale": 17, "exact_int_digits": 9}, "DECIMAL(5,2)", "kafka")


def test_kafka_writer_never_emits_decimal_as_json_number() -> None:
    """The exact-text premise: every DECIMAL spelling lands as the cell's text."""
    from connectors.writer_common import build_mapped_rows_with_details, mapped_row_to_json_record

    cells = ["0.14285714285714285", "123456789012345678901234567890.123456789", "-0.0", "1E+3"]
    for dt in ("decimal", "DECIMAL(38,10)", "DECIMAL(5,2)", "VARCHAR"):
        rows, errs, _rej = build_mapped_rows_with_details(
            headers=["r"], data_rows=[(c,) for c in cells],
            mappings=[{"source": "r", "target": "r", "target_type": dt}], target_cols=["r"],
            column_types={"r": dt}, error_policy="skip_row", dest_types={"r": dt},
            preserve_case=True, dest_kind="kafka",
        )
        out = [mapped_row_to_json_record(r, ["r"], {"r": dt})["r"] for r in rows]
        assert all(isinstance(v, str) for v in out), (dt, out)
        assert [Decimal(v) for v in out] == [Decimal(c) for c in cells], (dt, out)


def test_execute_oracle_schema_after_failed_native_read_is_not_value_inferred(monkeypatch) -> None:
    """Execute's source schema (adapters_introspect) when the native read fails.

    Base: reflection (BINARY_DOUBLE -> FLOAT, a double). Branch: the shared
    introspect refuses, and adapters_introspect then infers types from the
    sample rows: a double column typed DECIMAL(17,17) from two values.
    """
    from decimal import Decimal as D

    import connectors.generic_sql as gs
    from src.transfer.adapters_introspect import _introspect_table_schema_rich

    fake = _FakeOraEngine("DatabaseError: ORA-00604: error occurred at recursive SQL level 1")
    monkeypatch.setattr(gs, "_engine", lambda cfg: fake)
    monkeypatch.setattr(
        gs, "introspect_table_schema",
        lambda cfg, table: {"ok": True, "tables": [table], "columns": [
            {"name": "ID", "inferred_type": "DECIMAL(10,0)", "nullable": False},
            {"name": "RATIO", "inferred_type": "float", "nullable": True},
        ]},
        raising=False,
    )
    records = [{"ID": D("1"), "RATIO": 0.14285714285714285}, {"ID": D("2"), "RATIO": 0.5}]
    cfg = {"type": "oracle", "host": "db.example.com", "port": 1521, "database": "ORCLPDB1",
           "username": "scott", "password": "x", "schema": "SCOTT"}
    types, _n, keys = _introspect_table_schema_rich("oracle", cfg, "T", ["ID", "RATIO"], records=records)
    print("connects:", fake.connects, "types:", types, "probe_error:", keys.get("probe_error"))
    assert not str(types.get("RATIO", "")).upper().startswith("DECIMAL"), types
