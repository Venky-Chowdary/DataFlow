"""DW-D468: a later run truncates a 7th digit instead of blocking.

The destination column is already at the engine maximum (MySQL DATETIME(6),
PostgreSQL TIMESTAMP(6)). A datetime2(7) value such as .9999999 loses at most
100 ns. Run 2 must proceed, store the truncated value, and warn. It must not
ALTER the column to DATETIME(7).

A coarser column the destination could still widen, a date, a timezone loss,
and a decimal scale stay blocking.
"""

from __future__ import annotations

import os
import sqlite3
import uuid
from pathlib import Path

import pytest

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")

from connectors.generic_sql import _logical_type_from_sa  # noqa: E402
from connectors.sql_temporal import coerce_sql_temporal  # noqa: E402
from services.decision_kernel.type_invent import (  # noqa: E402
    temporal_precision_would_narrow,
    temporal_tick_disclosure,
)
from services.schema_drift import (  # noqa: E402
    _is_type_narrow,
    _is_type_widen,
    detect_schema_drift,
    family_widen,
)
from services.type_coercion_validator import validate_mapping_coercions  # noqa: E402
from sqlalchemy.dialects import postgresql  # noqa: E402

_NINE = "1999-12-31 23:59:59.9999999"
_SEVEN = "2024-01-02 03:04:05.1234567"


def _issues(src: str, tgt: str, dest: str, value: str, *, column: str = "ts"):
    return validate_mapping_coercions(
        [{"source": column, "target": column, "confidence": 0.99}],
        source_types={column: src},
        target_types={column: tgt},
        dest_db_type=dest,
        dest_table_exists=True,
        validation_mode="strict",
        schema_policy="propagate_columns",
        sample_rows=[{column: value}],
    )


def _blocks(src: str, tgt: str, dest: str, value: str, *, column: str = "ts") -> bool:
    return any(i.get("severity") == "block" for i in _issues(src, tgt, dest, value, column=column))


@pytest.mark.parametrize("dest,target", [
    ("mysql", "DATETIME(6)"),
    ("postgresql", "TIMESTAMP(6)"),
])
def test_a_seventh_digit_into_a_max_column_warns_and_does_not_block(dest, target):
    assert _blocks("TIMESTAMP_NTZ(7)", target, dest, _NINE) is False
    note = temporal_tick_disclosure(
        "TIMESTAMP_NTZ(7)", target, dest_db=dest, column="ts",
        population=[_NINE, _SEVEN, "2024-01-02 03:04:05"],
    )
    assert "2 value(s)" in note and "truncat" in note and "ts:" in note, note
    drift = detect_schema_drift(
        source_columns=["ts"],
        source_schema={"ts": "TIMESTAMP_NTZ(7)"},
        target_columns=["ts"],
        target_schema={"ts": target},
        mappings=[{
            "source": "ts", "target": "ts",
            "source_type": "TIMESTAMP_NTZ(7)", "target_type": target,
        }],
        destination_db_type=dest,
        sample_rows=[{"ts": _NINE}, {"ts": _SEVEN}],
        schema_policy="propagate_columns",
        table_exists=True,
    )
    breaking = (drift.get("schema_evolution") or {}).get("hard_breaking") or []
    assert not any(
        b.get("kind") == "narrow_type" and b.get("column") == "ts" for b in breaking
    ), drift
    assert family_widen(target, "TIMESTAMP_NTZ(7)", dest_db=dest) == ""
    bound = coerce_sql_temporal(_NINE, target, engine=dest)
    assert str(bound).endswith("23:59:59.999999"), bound
    assert "00:00:00" not in str(bound)


def test_guards_below_the_ceiling_still_block():
    assert temporal_precision_would_narrow(
        "DATETIME(6)", "DATETIME(0)", dest_db="mysql"
    ) is True
    assert temporal_precision_would_narrow(
        "TIMESTAMP_NTZ(7)", "TIMESTAMP(3)", dest_db="postgresql"
    ) is True
    assert _blocks("DECIMAL(10,4)", "DECIMAL(10,2)", "postgresql", "1.2345", column="amt")
    assert _blocks("TIMESTAMP", "DATE", "postgresql", "2024-01-02 03:04:05")
    assert _blocks("TIMESTAMPTZ", "TIMESTAMP", "postgresql", "2024-01-02 03:04:05+00:00")


def test_postgres_timestamp_precision_still_widens_and_narrows():
    assert _logical_type_from_sa(postgresql.TIMESTAMP(precision=3)) == "timestamp_ntz(3)"
    aware = postgresql.TIMESTAMP(timezone=True, precision=6)
    assert _logical_type_from_sa(aware) == "timestamptz(6)"
    assert _is_type_widen("timestamp_ntz(3)", "timestamp_ntz(6)", dest_db="postgresql")
    assert _is_type_narrow("timestamp_ntz(6)", "timestamp_ntz(3)", dest_db="postgresql")
    assert not _is_type_narrow("TIMESTAMP_NTZ(7)", "TIMESTAMP(6)", dest_db="postgresql")
    assert _is_type_narrow("TIMESTAMP_NTZ(7)", "TIMESTAMP(3)", dest_db="postgresql")


def test_mysql_datetime3_widens_only_to_the_engine_maximum():
    widened = family_widen("DATETIME(3)", "TIMESTAMP_NTZ(7)", dest_db="mysql")
    assert widened.upper() == "DATETIME(6)", widened


@pytest.fixture()
def isolated(tmp_path: Path, monkeypatch):
    import src.transfer.engine as engine_mod
    from tests.test_property2_golden_path_never_blocked import _FakeMongo

    fake = _FakeMongo()
    monkeypatch.setattr(engine_mod, "get_mongodb_service", lambda: fake)
    return fake


def _sqlite_source(path: Path, rows: list[tuple]) -> None:
    with sqlite3.connect(path) as conn:
        conn.execute(
            "CREATE TABLE IF NOT EXISTS t (id INTEGER PRIMARY KEY, ts TEXT, updated_at INTEGER)"
        )
        conn.executemany("INSERT OR REPLACE INTO t VALUES (?, ?, ?)", rows)


def _open_dest(engine: str, table: str):
    if engine == "postgresql":
        import psycopg2

        from tests.helpers.live_env import pg_creds

        creds = pg_creds()
        conn = psycopg2.connect(
            host=creds["host"], port=creds["port"], user=creds["username"],
            password=creds["password"], dbname=creds["database"],
        )
        conn.autocommit = True
        ddl = f'CREATE TABLE "{table}" (id bigint PRIMARY KEY, ts timestamp(6), updated_at bigint)'
        drop = f'DROP TABLE IF EXISTS "{table}"'
        read = f'SELECT id, ts::text FROM "{table}" ORDER BY id'
    else:
        import pymysql

        from tests.helpers.live_env import mysql_creds

        creds = mysql_creds()
        conn = pymysql.connect(
            host=creds["host"], port=int(creds["port"]), user=creds["username"],
            password=creds["password"], database=creds["database"], autocommit=True,
        )
        ddl = f"CREATE TABLE `{table}` (id bigint PRIMARY KEY, ts datetime(6), updated_at bigint)"
        drop = f"DROP TABLE IF EXISTS `{table}`"
        read = f"SELECT id, CAST(ts AS CHAR) FROM `{table}` ORDER BY id"
    with conn.cursor() as cur:
        cur.execute(drop)
        cur.execute(ddl)
    return creds, conn, drop, read


def _run(fake, src: Path, creds: dict, table: str, engine: str):
    import src.transfer.engine as engine_mod
    from src.transfer.models import EndpointConfig, TransferRequest

    request = TransferRequest(
        source=EndpointConfig(kind="database", format="sqlite", database=str(src), table="t"),
        destination=EndpointConfig(
            kind="database", format=engine, host=creds["host"], port=int(creds["port"]),
            username=creds["username"], password=creds["password"],
            database=creds["database"], table=table,
        ),
        mappings=[
            {
                "source": "id", "target": "id", "source_type": "BIGINT",
                "target_type": "BIGINT", "confidence": 1.0,
            },
            {
                "source": "ts", "target": "ts", "source_type": "TIMESTAMP_NTZ(7)",
                "target_type": "TIMESTAMP(6)" if engine == "postgresql" else "DATETIME(6)",
                "confidence": 0.99,
            },
            {
                "source": "updated_at", "target": "updated_at", "source_type": "BIGINT",
                "target_type": "BIGINT", "confidence": 1.0,
            },
        ],
        sync_mode="incremental_upsert",
        schema_policy="propagate_columns",
        validation_mode="strict",
        stream_contracts=[{
            "name": "t", "cursor_field": "updated_at", "cursor_semantics": "monotonic_sequence",
            "primary_key": ["id"], "sync_mode": "incremental_upsert", "selected": True,
        }],
    )
    job_id = "d468" + uuid.uuid4().hex[:12]
    fake.update_job_status(job_id, "pending")
    result = engine_mod.UniversalTransferEngine().execute_tracked(request, job_id)
    return result, fake.jobs.get(job_id) or {}


@pytest.mark.parametrize("engine", ["postgresql", "mysql"])
def test_run2_truncates_the_seventh_digit_and_warns(tmp_path, isolated, engine):
    from tests.helpers.live_env import mysql_up, pg_up

    if engine == "postgresql" and not pg_up():
        pytest.skip("PostgreSQL not reachable")
    if engine == "mysql" and not mysql_up():
        pytest.skip("MySQL not reachable")
    src = tmp_path / "src.db"
    _sqlite_source(src, [(1, _SEVEN, 1), (2, "2024-06-01 00:00:00", 2)])
    table = "d468_" + uuid.uuid4().hex[:8]
    creds, conn, drop, read = _open_dest(engine, table)
    try:
        first, _job1 = _run(isolated, src, creds, table, engine)
        assert first.success, first.error
        _sqlite_source(src, [(3, _NINE, 3), (1, _SEVEN, 4)])
        second, job2 = _run(isolated, src, creds, table, engine)
        assert second.success, second.error
        with conn.cursor() as cur:
            cur.execute(read)
            rows = {row[0]: row[1] for row in cur.fetchall()}
        assert str(rows[1]).endswith("03:04:05.123456"), rows
        assert str(rows[3]).endswith("23:59:59.999999"), rows
        warnings = (job2.get("preflight") or {}).get("warnings") or []
        text = " ".join(str(w.get("message") if isinstance(w, dict) else w) for w in warnings)
        assert "truncat" in text and "sampled source rows" in text and "ts" in text, warnings
    finally:
        with conn.cursor() as cur:
            cur.execute(drop)
        conn.close()


def _open_typed(engine: str, table: str, ts_ddl: str):
    creds, conn, drop, _read = _open_dest(engine, table)
    with conn.cursor() as cur:
        cur.execute(drop)
        if engine == "postgresql":
            cur.execute(
                f'CREATE TABLE "{table}" (id bigint PRIMARY KEY, ts {ts_ddl})'
            )
            read = f'SELECT id, ts::text FROM "{table}" ORDER BY id'
            show = (
                "SELECT format_type(a.atttypid, a.atttypmod) FROM pg_attribute a "
                f"JOIN pg_class c ON c.oid=a.attrelid WHERE c.relname='{table}' AND a.attname='ts'"
            )
        else:
            cur.execute(f"CREATE TABLE `{table}` (id bigint PRIMARY KEY, ts {ts_ddl})")
            read = f"SELECT id, CAST(ts AS CHAR) FROM `{table}` ORDER BY id"
            show = f"SHOW COLUMNS FROM `{table}` LIKE 'ts'"
    return creds, conn, drop, read, show


def _append(fake, src: Path, creds: dict, table: str, engine: str, source_type: str):
    import src.transfer.engine as engine_mod
    from src.transfer.models import EndpointConfig, TransferRequest

    request = TransferRequest(
        source=EndpointConfig(kind="database", format="sqlite", database=str(src), table="t"),
        destination=EndpointConfig(
            kind="database", format=engine, host=creds["host"], port=int(creds["port"]),
            username=creds["username"], password=creds["password"],
            database=creds["database"], table=table,
        ),
        mappings=[
            {
                "source": "id", "target": "id", "source_type": "BIGINT",
                "target_type": "BIGINT", "confidence": 1.0,
            },
            {
                "source": "ts", "target": "ts", "source_type": source_type,
                "target_type": "DATETIME" if engine == "mysql" else "TIMESTAMP",
                "confidence": 0.99,
            },
        ],
        sync_mode="full_refresh_append",
        schema_policy="manual_review",
        validation_mode="strict",
    )
    job_id = "d468" + uuid.uuid4().hex[:12]
    fake.update_job_status(job_id, "pending")
    result = engine_mod.UniversalTransferEngine().execute_tracked(request, job_id)
    return result, fake.jobs.get(job_id) or {}


@pytest.mark.parametrize(
    "engine,ddl,source_type,proceeds",
    [
        ("mysql", "datetime", "TIMESTAMP_NTZ(7)", False),
        ("mysql", "datetime(0)", "TIMESTAMP_NTZ(7)", False),
        ("mysql", "datetime(3)", "TIMESTAMP_NTZ(7)", False),
        ("mysql", "datetime(5)", "TIMESTAMP_NTZ(7)", False),
        ("mysql", "datetime(6)", "TIMESTAMP_NTZ(7)", True),
        ("mysql", "datetime", "DATETIME(6)", False),
        ("postgresql", "timestamp", "TIMESTAMP_NTZ(7)", True),
        ("postgresql", "timestamp(3)", "TIMESTAMP_NTZ(7)", False),
        ("postgresql", "timestamp(6)", "TIMESTAMP_NTZ(7)", True),
    ],
)
def test_existing_column_fsp_decides_block_or_truncate(
    tmp_path, isolated, engine, ddl, source_type, proceeds
):
    from tests.helpers.live_env import mysql_up, pg_up

    if engine == "postgresql" and not pg_up():
        pytest.skip("PostgreSQL not reachable")
    if engine == "mysql" and not mysql_up():
        pytest.skip("MySQL not reachable")
    src = tmp_path / "src.db"
    table = "d468f_" + uuid.uuid4().hex[:8]
    creds, conn, drop, read, show = _open_typed(engine, table, ddl)
    try:
        if proceeds:
            _sqlite_source(src, [
                (1, "2024-01-02 03:04:05.1234567", 1),
                (2, "1999-12-31 23:59:59.9999999", 2),
            ])
            result, job = _run(isolated, src, creds, table, engine)
        else:
            with sqlite3.connect(src) as db:
                db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, ts TEXT)")
                db.executemany(
                    "INSERT INTO t VALUES (?, ?)",
                    [
                        (1, "2024-01-02 03:04:05.1234567"),
                        (2, "2024-01-02 10:00:00.5"),
                    ],
                )
            result, job = _append(
                fake=isolated, src=src, creds=creds, table=table,
                engine=engine, source_type=source_type,
            )
        with conn.cursor() as cur:
            cur.execute(show)
            column = cur.fetchall()
            cur.execute(read)
            rows = cur.fetchall()
        warnings = (job.get("preflight") or {}).get("warnings") or []
        text = " ".join(str(w.get("message") if isinstance(w, dict) else w) for w in warnings)
        if not proceeds:
            assert not result.success, result.error
            assert list(rows) == [], rows
            cause = (result.error or "").lower()
            assert any(word in cause for word in ("widen", "fidelity", "narrow", "precision")), result.error
            assert "truncates it" not in text, text
            return
        assert result.success, result.error
        stored = {row[0]: str(row[1]) for row in rows}
        assert stored[1].endswith("03:04:05.123456"), stored
        assert stored[2].endswith("23:59:59.999999"), stored
        assert "00:00:00" not in stored[2]
        assert "sampled source rows" in text and "truncat" in text, text
        assert "DATETIME(6)" not in text or engine == "mysql"
    finally:
        with conn.cursor() as cur:
            cur.execute(drop)
        conn.close()
