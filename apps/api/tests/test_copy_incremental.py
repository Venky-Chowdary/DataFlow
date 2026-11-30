"""Identity incremental COPY: cursor predicate, fail-closed append, live PG/MySQL/SQLite."""

from __future__ import annotations

import sqlite3
import socket
import uuid
from datetime import date, datetime
from pathlib import Path

import pytest

from services.copy_fast_path import (
    begin_copy_decline_capture,
    reset_copy_decline_capture,
)
from services.copy_incremental import (
    COPY_INCREMENTAL_MODES,
    identity_incremental_cursor_reason,
    identity_incremental_route,
    incremental_cursor_type_base,
    mapped_cursor_declared_type,
    mysql_cursor_predicate_sql,
    mysql_insert_from_staging_sql,
    pg_cursor_predicate_sql,
    pg_insert_from_staging_sql,
    sqlite_cursor_predicate_sql,
    sqlite_normalize_cursor_watermark,
)
from services.sync_cursor import get_watermark


def test_incremental_insert_sql_fails_closed_not_ignore():
    mysql = mysql_insert_from_staging_sql(
        "`dest`", "`_df_stg_dest`", ["id", "name"], lambda c: f"`{c}`"
    )
    assert "INSERT INTO `dest`" in mysql
    assert "IGNORE" not in mysql
    pg = pg_insert_from_staging_sql(
        "public.dest", "public._df_stg_dest", ["id", "name"], lambda c: f'"{c}"'
    )
    assert "INSERT INTO public.dest" in pg
    assert "ON CONFLICT" not in pg
    assert "DO NOTHING" not in pg


def test_pg_cursor_predicate_matches_reader_lexicographic():
    class _Cur:
        def mogrify(self, _fmt, args):
            value = args[0]
            if isinstance(value, str):
                return "'" + value.replace("'", "''") + "'"
            return str(value)

    sql = pg_cursor_predicate_sql(
        _Cur(),
        cursor_column="updated_at",
        watermark="2024-06-01 00:00:00\x1f42",
        pk_column="id",
    )
    # D60/D98: the run seed re-reads the whole tie group (>=) instead of
    # resuming by key order inside the tie; the pk position is dropped.
    assert sql == '"updated_at" >= \'2024-06-01 00:00:00\''
    assert "'42'" not in sql
    empty = pg_cursor_predicate_sql(
        _Cur(), cursor_column="updated_at", watermark=None, pk_column="id"
    )
    assert empty == ""
    single = pg_cursor_predicate_sql(
        _Cur(), cursor_column="id", watermark="100", pk_column="id"
    )
    assert single.startswith('"id" >=')
    assert "," not in single.split(">")[0]


def test_mysql_cursor_predicate_matches_reader_lexicographic():
    class _Cur:
        def mogrify(self, fmt, args):
            out = fmt
            for value in args:
                if isinstance(value, str):
                    lit = "'" + value.replace("'", "''") + "'"
                else:
                    lit = str(value)
                out = out.replace("%s", lit, 1)
            return out

    sql = mysql_cursor_predicate_sql(
        _Cur(),
        cursor_column="updated_at",
        watermark="2024-06-01 00:00:00\x1f42",
        pk_column="id",
    )
    # D60/D98: run-seed >= re-read of the tie group; pk position dropped.
    assert sql == "`updated_at` >= '2024-06-01 00:00:00'"
    assert "'42'" not in sql
    empty = mysql_cursor_predicate_sql(
        _Cur(), cursor_column="updated_at", watermark=None, pk_column="id"
    )
    assert empty == ""
    single = mysql_cursor_predicate_sql(
        _Cur(), cursor_column="id", watermark="100", pk_column="id"
    )
    assert single.startswith("`id` >=")
    assert "," not in single.split(">")[0]


def test_sqlite_cursor_predicate_matches_lexicographic():
    sql = sqlite_cursor_predicate_sql(
        cursor_column="updated_at",
        watermark="2024-06-01 00:00:00\x1f42",
        pk_column="id",
    )
    # A date-time watermark compares on the separator-normalized cell (MX3-04);
    # D60/D98: run-seed >= re-read of the tie group; pk position dropped.
    assert sql.startswith('(CASE WHEN "updated_at" GLOB')
    assert ") >= '2024-06-01 00:00:00'" in sql
    assert "'42'" not in sql
    empty = sqlite_cursor_predicate_sql(
        cursor_column="updated_at", watermark=None, pk_column="id"
    )
    assert empty == ""
    single = sqlite_cursor_predicate_sql(
        cursor_column="id", watermark="100", pk_column="id"
    )
    assert single.startswith('"id" >=')
    assert "," not in single.split(">")[0]


def test_sqlite_cursor_predicate_normalizes_iso_t_watermark():
    """PG TIMESTAMP high-water is isoformat T; SQLite TEXT DATETIME uses space."""
    sql = sqlite_cursor_predicate_sql(
        cursor_column="updated_at",
        watermark="2024-10-02T12:00:00\x1f1",
        pk_column="id",
    )
    assert "'2024-10-02 12:00:00'" in sql
    assert "T12:00:00" not in sql
    space = sqlite_cursor_predicate_sql(
        cursor_column="updated_at",
        watermark="2024-10-02 12:00:00\x1f1",
        pk_column="id",
    )
    assert "'2024-10-02 12:00:00'" in space


def test_identity_incremental_route_sql_core_only():
    assert identity_incremental_route("mysql", "postgresql")
    assert identity_incremental_route("mariadb", "postgres")
    assert identity_incremental_route("mysql", "mysql")
    assert identity_incremental_route("postgresql", "mysql")
    assert identity_incremental_route("sqlite", "sqlite")
    assert identity_incremental_route("mysql", "sqlite")
    assert identity_incremental_route("postgresql", "sqlite")
    assert identity_incremental_route("sqlite", "postgresql")
    assert identity_incremental_route("sqlite", "mysql")
    assert not identity_incremental_route("mysql", "snowflake")
    assert not identity_incremental_route("csv", "sqlite")


def test_identity_incremental_cursor_type_gate():
    """BOOLEAN payload COPY is proven; BOOLEAN as a cursor skips after watermark 1."""
    assert identity_incremental_cursor_reason("INTEGER") == ""
    assert identity_incremental_cursor_reason("BIGINT") == ""
    assert identity_incremental_cursor_reason("DATE") == ""
    assert identity_incremental_cursor_reason("DATETIME") == ""
    assert identity_incremental_cursor_reason("TIMESTAMP") == ""
    assert identity_incremental_cursor_reason("TEXT") == ""
    assert identity_incremental_cursor_reason("VARCHAR(64)") == ""
    assert identity_incremental_cursor_reason("") == ""
    assert "BOOLEAN" in identity_incremental_cursor_reason("BOOLEAN")
    assert identity_incremental_cursor_reason("BOOL")
    assert identity_incremental_cursor_reason("FLOAT")
    assert identity_incremental_cursor_reason("DOUBLE PRECISION")
    assert identity_incremental_cursor_reason("DECIMAL(10,2)")
    assert identity_incremental_cursor_reason("JSON")
    assert identity_incremental_cursor_reason("TIMESTAMPTZ")
    assert identity_incremental_cursor_reason("TIMESTAMP WITH TIME ZONE")
    assert identity_incremental_cursor_reason("TIME")
    assert incremental_cursor_type_base("TIMESTAMP WITHOUT TIME ZONE") == "TIMESTAMP"
    assert incremental_cursor_type_base("TIMESTAMP WITH TIME ZONE") == "TIMESTAMPTZ"
    assert mapped_cursor_declared_type(
        [{"source": "version", "target": "version", "type": "INTEGER"}],
        {"version": "INTEGER"},
        "version",
    ) == "INTEGER"


def test_copy_route_declines_boolean_incremental_cursor() -> None:
    """BOOLEAN 0/1 COPY is payload-safe; as a cursor it is not monotonic."""
    from src.transfer.copy_route import _try_copy_fast_path
    from src.transfer.models import EndpointConfig

    source = EndpointConfig.from_dict(
        "database",
        {"format": "sqlite", "table": "flags", "database": "/tmp/x.db"},
    )
    dest = EndpointConfig.from_dict(
        "database",
        {"format": "postgresql", "table": "flags", "schema": "public"},
    )
    sink: list[str] = []
    token, _ = begin_copy_decline_capture(sink)
    try:
        result = _try_copy_fast_path(
            source=source,
            destination=dest,
            mappings=[
                {"source": "id", "target": "id", "type": "INTEGER"},
                {"source": "flag", "target": "flag", "type": "BOOLEAN"},
            ],
            schema={"id": "INTEGER", "flag": "BOOLEAN"},
            src_type="sqlite",
            dest_type="postgresql",
            src_cfg={"type": "sqlite", "table": "flags", "database": "/tmp/x.db"},
            dest_cfg={"type": "postgresql", "table": "flags"},
            effective_sync="incremental_deduped",
            incremental=True,
            source_filter=None,
            limit=0,
            checkpoint=None,
            incremental_cursor="flag",
            incremental_watermark="1\x1f1",
            incremental_pk="id",
        )
    finally:
        reset_copy_decline_capture(token)
    assert result is None
    assert any("BOOLEAN" in r or "monotonic" in r for r in sink)


def test_copy_route_declines_cdc_incremental():
    from src.transfer.copy_route import _try_copy_fast_path
    from src.transfer.models import EndpointConfig

    source = EndpointConfig.from_dict(
        "database",
        {"format": "postgresql", "table": "orders", "schema": "public"},
    )
    dest = EndpointConfig.from_dict(
        "database",
        {"format": "mysql", "table": "orders", "schema": ""},
    )
    sink: list[str] = []
    token, _ = begin_copy_decline_capture(sink)
    try:
        result = _try_copy_fast_path(
            source=source,
            destination=dest,
            mappings=[{"source": "id", "target": "id"}],
            schema={"id": "INTEGER"},
            src_type="postgresql",
            dest_type="mysql",
            src_cfg={"type": "postgresql", "table": "orders"},
            dest_cfg={"type": "mysql", "table": "orders"},
            effective_sync="cdc",
            incremental=True,
            source_filter=None,
            limit=0,
            checkpoint=None,
            incremental_cursor="updated_at",
        )
    finally:
        reset_copy_decline_capture(token)
    assert result is None
    assert any("CDC" in r or "cdc" in r for r in sink)
    assert "incremental_deduped" in COPY_INCREMENTAL_MODES


def test_copy_route_declines_sqlite_timestamptz_to_pg_incremental() -> None:
    """SQLite TIMESTAMPTZ dest invents a clock; naive DATETIME is the proven cursor."""
    from src.transfer.copy_route import _try_copy_fast_path
    from src.transfer.models import EndpointConfig

    source = EndpointConfig.from_dict(
        "database",
        {"format": "sqlite", "table": "orders", "database": "/tmp/x.db"},
    )
    dest = EndpointConfig.from_dict(
        "database",
        {"format": "postgresql", "table": "orders", "schema": "public"},
    )
    sink: list[str] = []
    token, _ = begin_copy_decline_capture(sink)
    try:
        result = _try_copy_fast_path(
            source=source,
            destination=dest,
            mappings=[
                {"source": "id", "target": "id", "type": "INTEGER"},
                {"source": "updated_at", "target": "updated_at", "type": "TIMESTAMPTZ"},
            ],
            schema={"id": "INTEGER", "updated_at": "TIMESTAMPTZ"},
            src_type="sqlite",
            dest_type="postgresql",
            src_cfg={"type": "sqlite", "table": "orders", "database": "/tmp/x.db"},
            dest_cfg={"type": "postgresql", "table": "orders"},
            effective_sync="incremental_deduped",
            incremental=True,
            source_filter=None,
            limit=0,
            checkpoint=None,
            incremental_cursor="updated_at",
            incremental_watermark="2024-01-01 00:00:00\x1f1",
            incremental_pk="id",
        )
    finally:
        reset_copy_decline_capture(token)
    assert result is None
    assert any("TIMESTAMPTZ" in r or "COPY-safe" in r for r in sink)


def test_copy_route_declines_sqlite_timestamp_to_mysql_incremental() -> None:
    """MySQL TIMESTAMP is session-TZ; naive DATETIME is the proven cursor."""
    from src.transfer.copy_route import _try_copy_fast_path
    from src.transfer.models import EndpointConfig

    source = EndpointConfig.from_dict(
        "database",
        {"format": "sqlite", "table": "orders", "database": "/tmp/x.db"},
    )
    dest = EndpointConfig.from_dict(
        "database",
        {"format": "mysql", "table": "orders", "schema": ""},
    )
    sink: list[str] = []
    token, _ = begin_copy_decline_capture(sink)
    try:
        result = _try_copy_fast_path(
            source=source,
            destination=dest,
            mappings=[
                {"source": "id", "target": "id", "type": "INTEGER"},
                {"source": "updated_at", "target": "updated_at", "type": "TIMESTAMP"},
            ],
            schema={"id": "INTEGER", "updated_at": "TIMESTAMP"},
            src_type="sqlite",
            dest_type="mysql",
            src_cfg={"type": "sqlite", "table": "orders", "database": "/tmp/x.db"},
            dest_cfg={"type": "mysql", "table": "orders"},
            effective_sync="incremental_append",
            incremental=True,
            source_filter=None,
            limit=0,
            checkpoint=None,
            incremental_cursor="updated_at",
            incremental_watermark="2024-01-01 00:00:00\x1f1",
            incremental_pk="id",
        )
    finally:
        reset_copy_decline_capture(token)
    assert result is None
    assert any("TIMESTAMP" in r or "COPY-safe" in r or "MySQL COPY-safe" in r for r in sink)


def test_copy_route_declines_pg_timestamp_sqlite_incremental() -> None:
    """PG TIMESTAMP is COPY-unsafe into SQLite; DATE is the proven identity cursor."""
    from src.transfer.copy_route import _try_copy_fast_path
    from src.transfer.models import EndpointConfig

    source = EndpointConfig.from_dict(
        "database",
        {"format": "postgresql", "table": "orders", "schema": "public"},
    )
    dest = EndpointConfig.from_dict(
        "database",
        {"format": "sqlite", "table": "orders", "database": "/tmp/x.db"},
    )
    sink: list[str] = []
    token, _ = begin_copy_decline_capture(sink)
    try:
        result = _try_copy_fast_path(
            source=source,
            destination=dest,
            mappings=[
                {"source": "id", "target": "id", "type": "INTEGER"},
                {"source": "updated_at", "target": "updated_at", "type": "TIMESTAMP"},
            ],
            schema={"id": "INTEGER", "updated_at": "TIMESTAMP"},
            src_type="postgresql",
            dest_type="sqlite",
            src_cfg={"type": "postgresql", "table": "orders"},
            dest_cfg={"type": "sqlite", "table": "orders", "database": "/tmp/x.db"},
            effective_sync="incremental_append",
            incremental=True,
            source_filter=None,
            limit=0,
            checkpoint=None,
            incremental_cursor="updated_at",
            incremental_watermark="2024-01-01\x1f1",
            incremental_pk="id",
        )
    finally:
        reset_copy_decline_capture(token)
    assert result is None
    assert any("TIMESTAMP" in r or "COPY-safe" in r for r in sink)


def test_copy_route_declines_mysql_timestamp_sqlite_incremental() -> None:
    """MySQL TIMESTAMP is COPY-unsafe into SQLite; DATETIME is the proven cursor."""
    from src.transfer.copy_route import _try_copy_fast_path
    from src.transfer.models import EndpointConfig

    source = EndpointConfig.from_dict(
        "database",
        {"format": "mysql", "table": "orders", "schema": ""},
    )
    dest = EndpointConfig.from_dict(
        "database",
        {"format": "sqlite", "table": "orders", "database": "/tmp/x.db"},
    )
    sink: list[str] = []
    token, _ = begin_copy_decline_capture(sink)
    try:
        result = _try_copy_fast_path(
            source=source,
            destination=dest,
            mappings=[
                {"source": "id", "target": "id", "type": "INTEGER"},
                {"source": "updated_at", "target": "updated_at", "type": "TIMESTAMP"},
            ],
            schema={"id": "INTEGER", "updated_at": "TIMESTAMP"},
            src_type="mysql",
            dest_type="sqlite",
            src_cfg={"type": "mysql", "table": "orders"},
            dest_cfg={"type": "sqlite", "table": "orders", "database": "/tmp/x.db"},
            effective_sync="incremental_deduped",
            incremental=True,
            source_filter=None,
            limit=0,
            checkpoint=None,
            incremental_cursor="updated_at",
            incremental_watermark="2024-01-01 00:00:00\x1f1",
            incremental_pk="id",
        )
    finally:
        reset_copy_decline_capture(token)
    assert result is None
    assert any("TIMESTAMP" in r or "COPY-safe" in r for r in sink)


def test_copy_route_declines_mysql_timestamp_incremental():
    from src.transfer.copy_route import _try_copy_fast_path
    from src.transfer.models import EndpointConfig

    source = EndpointConfig.from_dict(
        "database",
        {"format": "mysql", "table": "orders", "schema": ""},
    )
    dest = EndpointConfig.from_dict(
        "database",
        {"format": "postgresql", "table": "orders", "schema": "public"},
    )
    sink: list[str] = []
    token, _ = begin_copy_decline_capture(sink)
    try:
        result = _try_copy_fast_path(
            source=source,
            destination=dest,
            mappings=[
                {"source": "id", "target": "id", "type": "INTEGER"},
                {"source": "updated_at", "target": "updated_at", "type": "TIMESTAMP"},
            ],
            schema={"id": "INTEGER", "updated_at": "TIMESTAMP"},
            src_type="mysql",
            dest_type="postgresql",
            src_cfg={"type": "mysql", "table": "orders"},
            dest_cfg={"type": "postgresql", "table": "orders"},
            effective_sync="incremental_deduped",
            incremental=True,
            source_filter=None,
            limit=0,
            checkpoint=None,
            incremental_cursor="updated_at",
            incremental_watermark="2024-01-01 00:00:00\x1f1",
            incremental_pk="id",
        )
    finally:
        reset_copy_decline_capture(token)
    assert result is None
    assert any("TIMESTAMP" in r or "COPY-safe" in r for r in sink)


def _pg_mysql_up() -> bool:
    try:
        socket.create_connection(("127.0.0.1", 5432), timeout=1).close()
        socket.create_connection(("127.0.0.1", 3306), timeout=1).close()
        return True
    except OSError:
        return False


def _pg_up() -> bool:
    try:
        socket.create_connection(("127.0.0.1", 5432), timeout=1).close()
        return True
    except OSError:
        return False


def _mysql_up() -> bool:
    try:
        socket.create_connection(("127.0.0.1", 3306), timeout=1).close()
        return True
    except OSError:
        return False


def _cfg(table: str, *, mysql: bool = False) -> dict:
    if mysql:
        return {
            "format": "mysql",
            "host": "127.0.0.1",
            "port": 3306,
            "database": "dataflow",
            "username": "dataflow",
            "password": "dataflow",
            "table": table,
        }
    return {
        "format": "postgresql",
        "host": "127.0.0.1",
        "port": 5432,
        "database": "dataflow",
        "schema": "public",
        "username": "dataflow",
        "password": "dataflow",
        "table": table,
    }


def _run_inc(
    *,
    src: str,
    dst: str,
    dest_mysql: bool,
    sync_mode: str,
    job_id: str,
    src_mysql: bool = False,
    cursor_type: str = "TIMESTAMP",
    cursor_field: str = "updated_at",
):
    from services.million_row_proof import ensure_memory_job_store_if_mongo_down
    from src.transfer.models import EndpointConfig
    from src.transfer.stream import stream_database_transfer

    ensure_memory_job_store_if_mongo_down()
    source = EndpointConfig.from_dict("database", _cfg(src, mysql=src_mysql))
    destination = EndpointConfig.from_dict("database", _cfg(dst, mysql=dest_mysql))
    name_type = "VARCHAR"
    mappings = [
        {"source": "id", "target": "id", "type": "INTEGER", "transform": "none"},
        {"source": "name", "target": "name", "type": name_type, "transform": "none"},
        {
            "source": cursor_field,
            "target": cursor_field,
            "type": cursor_type,
            "transform": "none",
        },
    ]
    schema = {"id": "INTEGER", "name": name_type, cursor_field: cursor_type}
    contracts = [
        {
            "name": "stream",
            "selected": True,
            "sync_mode": sync_mode,
            "cursor_field": cursor_field,
            "primary_key": "id",
        }
    ]
    return stream_database_transfer(
        source,
        destination,
        mappings,
        schema,
        sync_mode=sync_mode,
        stream_contracts=contracts,
        job_id=job_id,
    )


def _run_inc_into_sqlite(
    *,
    src: str,
    dst_path: Path,
    dst: str,
    sync_mode: str,
    job_id: str,
    src_mysql: bool = False,
    cursor_type: str,
    cursor_field: str = "updated_at",
):
    from services.million_row_proof import ensure_memory_job_store_if_mongo_down
    from src.transfer.models import EndpointConfig
    from src.transfer.stream import stream_database_transfer

    ensure_memory_job_store_if_mongo_down()
    source = EndpointConfig.from_dict("database", _cfg(src, mysql=src_mysql))
    destination = EndpointConfig.from_dict(
        "database",
        {"format": "sqlite", "database": str(dst_path), "table": dst},
    )
    name_type = "VARCHAR"
    mappings = [
        {"source": "id", "target": "id", "type": "INTEGER", "transform": "none"},
        {"source": "name", "target": "name", "type": name_type, "transform": "none"},
        {
            "source": cursor_field,
            "target": cursor_field,
            "type": cursor_type,
            "transform": "none",
        },
    ]
    schema = {"id": "INTEGER", "name": name_type, cursor_field: cursor_type}
    contracts = [
        {
            "name": "stream",
            "selected": True,
            "sync_mode": sync_mode,
            "cursor_field": cursor_field,
            "primary_key": "id",
        }
    ]
    return stream_database_transfer(
        source,
        destination,
        mappings,
        schema,
        sync_mode=sync_mode,
        stream_contracts=contracts,
        job_id=job_id,
    )


@pytest.mark.skipif(not _pg_mysql_up(), reason="PostgreSQL/MySQL not on 5432/3306")
def test_pg_mysql_incremental_deduped_copy_delta_and_watermark():
    psycopg2 = pytest.importorskip("psycopg2")
    pymysql = pytest.importorskip("pymysql")
    suffix = uuid.uuid4().hex[:8]
    src = f"inc_src_{suffix}"
    dst = f"inc_dst_{suffix}"
    pg = psycopg2.connect(
        host="127.0.0.1", port=5432, dbname="dataflow", user="dataflow", password="dataflow"
    )
    pg.autocommit = True
    my = pymysql.connect(
        host="127.0.0.1",
        port=3306,
        user="dataflow",
        password="dataflow",
        database="dataflow",
        autocommit=True,
    )
    t1 = datetime(2024, 1, 1, 12, 0, 0)
    t2 = datetime(2024, 1, 2, 12, 0, 0)
    t3 = datetime(2024, 1, 3, 12, 0, 0)
    try:
        with pg.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{src}"')
            cur.execute(
                f'CREATE TABLE "{src}" ('
                "id integer PRIMARY KEY, "
                "name varchar(64) NOT NULL, "
                "updated_at timestamp NOT NULL)"
            )
            cur.execute(
                f'INSERT INTO "{src}" (id, name, updated_at) VALUES '
                f"(1, 'one', %s), (2, 'two', %s), (3, 'three', %s)",
                (t1, t1, t2),
            )
        first, ddl1, summary1, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_deduped",
            job_id=f"inc-mysql-a-{suffix}",
        )
        assert first == 3
        assert summary1.get("copy_fast_path") == "used"
        assert "incremental_deduped" in str(summary1.get("load_method") or "")
        assert summary1.get("sync_mode") == "incremental_deduped"
        wm1 = str(summary1.get("watermark") or summary1.get("incremental_watermark") or "")
        assert wm1
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            assert int(cur.fetchone()[0]) == 3
            cur.execute(f"SELECT name FROM `{dst}` WHERE id = 1")
            assert cur.fetchone()[0] == "one"
        with pg.cursor() as cur:
            cur.execute(
                f"UPDATE \"{src}\" SET name = 'ONE', updated_at = %s WHERE id = 1",
                (t3,),
            )
            cur.execute(
                f'INSERT INTO "{src}" (id, name, updated_at) VALUES (4, %s, %s)',
                ("four", t3),
            )
        second, ddl2, summary2, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_deduped",
            job_id=f"inc-mysql-b-{suffix}",
        )
        assert second == 3, (second, ddl2, summary2)
        assert summary2.get("copy_fast_path") == "used"
        assert int((summary2.get("source_snapshot") or {}).get("staging_count") or 0) == 3
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            dest_count = int(cur.fetchone()[0])
            cur.execute(f"SELECT name FROM `{dst}` WHERE id = 1")
            name = cur.fetchone()[0]
            cur.execute(
                "SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = DATABASE() AND table_name = %s",
                (f"_df_stg_{dst}",),
            )
            staging_left = cur.fetchone()
        assert dest_count == 4
        assert name == "ONE"
        assert staging_left is None
        cursor_key = str(summary2.get("cursor_key") or "")
        assert cursor_key
        stored = get_watermark(cursor_key)
        assert stored
        assert stored != wm1
        third, _ddl3, summary3, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_deduped",
            job_id=f"inc-mysql-c-{suffix}",
        )
        assert third == 2
        assert summary3.get("source_row_count") == 2
        assert get_watermark(str(summary2.get("cursor_key") or "")) == stored
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            assert int(cur.fetchone()[0]) == 4
    finally:
        with pg.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{src}"')
        with my.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{dst}`")
        pg.close()
        my.close()


@pytest.mark.skipif(not _pg_up(), reason="PostgreSQL not on 5432")
def test_pg_pg_incremental_append_copy_delta_and_watermark():
    psycopg2 = pytest.importorskip("psycopg2")
    suffix = uuid.uuid4().hex[:8]
    src = f"inc_pgs_{suffix}"
    dst = f"inc_pgd_{suffix}"
    conn = psycopg2.connect(
        host="127.0.0.1", port=5432, dbname="dataflow", user="dataflow", password="dataflow"
    )
    conn.autocommit = True
    t1 = datetime(2024, 2, 1, 8, 0, 0)
    t2 = datetime(2024, 2, 2, 8, 0, 0)
    try:
        with conn.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{src}", "{dst}"')
            cur.execute(
                f'CREATE TABLE "{src}" ('
                "id integer PRIMARY KEY, "
                "name varchar(64) NOT NULL, "
                "updated_at timestamp NOT NULL)"
            )
            cur.execute(
                f'INSERT INTO "{src}" (id, name, updated_at) VALUES '
                f"(1, 'a', %s), (2, 'b', %s)",
                (t1, t1),
            )
        first, _ddl1, summary1, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=False,
            sync_mode="incremental_append",
            job_id=f"inc-pg-a-{suffix}",
        )
        assert first == 2
        assert summary1.get("copy_fast_path") == "used"
        assert "incremental_append" in str(summary1.get("load_method") or "")
        with conn.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            assert int(cur.fetchone()[0]) == 2
            cur.execute(
                f'INSERT INTO "{src}" (id, name, updated_at) VALUES (3, %s, %s)',
                ("c", t2),
            )
        second, _ddl2, summary2, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=False,
            sync_mode="incremental_append",
            job_id=f"inc-pg-b-{suffix}",
        )
        assert second == 1, summary2
        with conn.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            assert int(cur.fetchone()[0]) == 3
            cur.execute(f'SELECT name FROM "{dst}" ORDER BY id')
            names = [r[0] for r in cur.fetchall()]
        assert names == ["a", "b", "c"]
        assert int((summary2.get("source_snapshot") or {}).get("dest_count") or 0) == 3
        assert get_watermark(str(summary2.get("cursor_key") or ""))
    finally:
        with conn.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{src}", "{dst}"')
        conn.close()


@pytest.mark.skipif(not _pg_mysql_up(), reason="PostgreSQL/MySQL not on 5432/3306")
def test_mysql_pg_incremental_deduped_copy_delta_and_watermark():
    """MySQL DATETIME is COPY-safe; TIMESTAMP is not. Delta then no-op."""
    psycopg2 = pytest.importorskip("psycopg2")
    pymysql = pytest.importorskip("pymysql")
    suffix = uuid.uuid4().hex[:8]
    src = f"inc_msrc_{suffix}"
    dst = f"inc_mpgd_{suffix}"
    pg = psycopg2.connect(
        host="127.0.0.1", port=5432, dbname="dataflow", user="dataflow", password="dataflow"
    )
    pg.autocommit = True
    my = pymysql.connect(
        host="127.0.0.1",
        port=3306,
        user="dataflow",
        password="dataflow",
        database="dataflow",
        autocommit=True,
    )
    t1 = datetime(2024, 3, 1, 12, 0, 0)
    t2 = datetime(2024, 3, 2, 12, 0, 0)
    t3 = datetime(2024, 3, 3, 12, 0, 0)
    try:
        with my.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{src}`")
            cur.execute(
                f"CREATE TABLE `{src}` ("
                "id INT PRIMARY KEY, "
                "name VARCHAR(64) NOT NULL, "
                "updated_at DATETIME NOT NULL)"
            )
            cur.execute(
                f"INSERT INTO `{src}` (id, name, updated_at) VALUES "
                "(%s, %s, %s), (%s, %s, %s), (%s, %s, %s)",
                (1, "one", t1, 2, "two", t1, 3, "three", t2),
            )
        first, ddl1, summary1, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=False,
            src_mysql=True,
            cursor_type="DATETIME",
            sync_mode="incremental_deduped",
            job_id=f"inc-mysql-pg-a-{suffix}",
        )
        assert first == 3, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        assert "incremental_deduped" in str(summary1.get("load_method") or "")
        assert summary1.get("sync_mode") == "incremental_deduped"
        wm1 = str(summary1.get("watermark") or summary1.get("incremental_watermark") or "")
        assert wm1
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            assert int(cur.fetchone()[0]) == 3
            cur.execute(f'SELECT name FROM "{dst}" WHERE id = 1')
            assert cur.fetchone()[0] == "one"
        with my.cursor() as cur:
            cur.execute(
                f"UPDATE `{src}` SET name = 'ONE', updated_at = %s WHERE id = 1",
                (t3,),
            )
            cur.execute(
                f"INSERT INTO `{src}` (id, name, updated_at) VALUES (4, %s, %s)",
                ("four", t3),
            )
        second, ddl2, summary2, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=False,
            src_mysql=True,
            cursor_type="DATETIME",
            sync_mode="incremental_deduped",
            job_id=f"inc-mysql-pg-b-{suffix}",
        )
        assert second == 3, (second, ddl2, summary2)
        assert summary2.get("copy_fast_path") == "used"
        assert int((summary2.get("source_snapshot") or {}).get("staging_count") or 0) == 3
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            dest_count = int(cur.fetchone()[0])
            cur.execute(f'SELECT name FROM "{dst}" WHERE id = 1')
            name = cur.fetchone()[0]
            cur.execute(
                "SELECT to_regclass(%s)",
                (f"public._df_stg_{dst}",),
            )
            staging_left = cur.fetchone()[0]
        assert dest_count == 4
        assert name == "ONE"
        assert staging_left is None
        cursor_key = str(summary2.get("cursor_key") or "")
        assert cursor_key
        stored = get_watermark(cursor_key)
        assert stored
        assert stored != wm1
        third, _ddl3, summary3, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=False,
            src_mysql=True,
            cursor_type="DATETIME",
            sync_mode="incremental_deduped",
            job_id=f"inc-mysql-pg-c-{suffix}",
        )
        assert third == 2
        assert summary3.get("source_row_count") == 2
        assert get_watermark(str(summary2.get("cursor_key") or "")) == stored
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            assert int(cur.fetchone()[0]) == 4
    finally:
        with my.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{src}`")
        with pg.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{dst}"')
        pg.close()
        my.close()


@pytest.mark.skipif(not _pg_mysql_up(), reason="PostgreSQL/MySQL not on 5432/3306")
def test_mysql_mysql_incremental_append_copy_delta_and_watermark():
    pymysql = pytest.importorskip("pymysql")
    suffix = uuid.uuid4().hex[:8]
    src = f"inc_mms_{suffix}"
    dst = f"inc_mmd_{suffix}"
    conn = pymysql.connect(
        host="127.0.0.1",
        port=3306,
        user="dataflow",
        password="dataflow",
        database="dataflow",
        autocommit=True,
    )
    t1 = datetime(2024, 4, 1, 8, 0, 0)
    t2 = datetime(2024, 4, 2, 8, 0, 0)
    try:
        with conn.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{src}`, `{dst}`")
            cur.execute(
                f"CREATE TABLE `{src}` ("
                "id INT PRIMARY KEY, "
                "name VARCHAR(64) NOT NULL, "
                "updated_at DATETIME NOT NULL)"
            )
            cur.execute(
                f"INSERT INTO `{src}` (id, name, updated_at) VALUES "
                "(%s, %s, %s), (%s, %s, %s)",
                (1, "a", t1, 2, "b", t1),
            )
        first, _ddl1, summary1, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=True,
            src_mysql=True,
            cursor_type="DATETIME",
            sync_mode="incremental_append",
            job_id=f"inc-mysql-mysql-a-{suffix}",
        )
        assert first == 2
        assert summary1.get("copy_fast_path") == "used"
        assert "incremental_append" in str(summary1.get("load_method") or "")
        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            assert int(cur.fetchone()[0]) == 2
            cur.execute(
                f"INSERT INTO `{src}` (id, name, updated_at) VALUES (%s, %s, %s)",
                (3, "c", t2),
            )
        second, _ddl2, summary2, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=True,
            src_mysql=True,
            cursor_type="DATETIME",
            sync_mode="incremental_append",
            job_id=f"inc-mysql-mysql-b-{suffix}",
        )
        assert second == 1, summary2
        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            dest_count = int(cur.fetchone()[0])
            cur.execute(f"SELECT name FROM `{dst}` ORDER BY id")
            names = [r[0] for r in cur.fetchall()]
            cur.execute(
                "SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = DATABASE() AND table_name = %s",
                (f"_df_stg_{dst}",),
            )
            staging_left = cur.fetchone()
        assert dest_count == 3
        assert names == ["a", "b", "c"]
        assert staging_left is None
        assert int((summary2.get("source_snapshot") or {}).get("dest_count") or 0) == 3
        stored = get_watermark(str(summary2.get("cursor_key") or ""))
        assert stored
        third, _ddl3, summary3, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=True,
            src_mysql=True,
            cursor_type="DATETIME",
            sync_mode="incremental_append",
            job_id=f"inc-mysql-mysql-c-{suffix}",
        )
        assert third == 0
        assert summary3.get("source_row_count") == 0
        assert get_watermark(str(summary2.get("cursor_key") or "")) == stored
        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            assert int(cur.fetchone()[0]) == 3
    finally:
        with conn.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{src}`, `{dst}`")
        conn.close()


def _bookmark(cursor: str, key: int) -> str:
    from services.keyset_pagination import KEYSET_SEP

    return f"{cursor}{KEYSET_SEP}{key}"


def _assert_version_and_key_index(kind: str, conn, table: str, key: str = "id") -> None:
    """Owner decision R6: id 1 is stored twice, and ``key`` is indexed, not enforced."""
    if kind == "sqlite":
        db = sqlite3.connect(conn)
        try:
            versions = db.execute(f'SELECT COUNT(*) FROM "{table}" WHERE "{key}" = 1').fetchone()[0]
            pk = [r[1] for r in db.execute(f'PRAGMA table_info("{table}")') if r[5]]
            indexes = [
                (bool(r[2]), [c[2] for c in db.execute(f'PRAGMA index_info("{r[1]}")')])
                for r in db.execute(f'PRAGMA index_list("{table}")')
            ]
        finally:
            db.close()
    elif kind == "mysql":
        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{table}` WHERE `{key}` = 1")
            versions = cur.fetchone()[0]
            cur.execute(f"SHOW INDEX FROM `{table}`")
            rows = cur.fetchall()
        pk = [r[4] for r in rows if r[2] == "PRIMARY"]
        by_name: dict = {}
        for r in rows:
            if r[2] != "PRIMARY":
                by_name.setdefault(r[2], (not int(r[1]), []))[1].append(r[4])
        indexes = list(by_name.values())
    else:
        with conn.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{table}" WHERE "{key}" = 1')
            versions = cur.fetchone()[0]
            cur.execute(
                "SELECT i.indisprimary, i.indisunique, array_agg(a.attname ORDER BY a.attnum) "
                "FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid "
                "AND a.attnum = ANY(i.indkey) WHERE i.indrelid = %s::regclass "
                "GROUP BY i.indexrelid, i.indisprimary, i.indisunique",
                (f'"{table}"',),
            )
            rows = cur.fetchall()
        pk = [c for r in rows if r[0] for c in r[2]]
        indexes = [(bool(r[1]), list(r[2])) for r in rows if not r[0]]
    assert int(versions) == 2, versions
    assert not pk, pk
    assert (False, [key]) in [(u, list(c)) for u, c in indexes], indexes
    assert not [c for u, c in indexes if u and key in c], indexes


def _run_inc_sqlite(
    *,
    src_path: Path,
    dst_path: Path,
    src: str,
    dst: str,
    sync_mode: str,
    job_id: str,
    cursor_field: str = "updated_at",
    cursor_type: str = "TEXT",
):
    from services.million_row_proof import ensure_memory_job_store_if_mongo_down
    from src.transfer.models import EndpointConfig
    from src.transfer.stream import stream_database_transfer

    ensure_memory_job_store_if_mongo_down()
    source = EndpointConfig.from_dict(
        "database",
        {"format": "sqlite", "database": str(src_path), "table": src},
    )
    destination = EndpointConfig.from_dict(
        "database",
        {"format": "sqlite", "database": str(dst_path), "table": dst},
    )
    mappings = [
        {"source": "id", "target": "id", "type": "INTEGER", "transform": "none"},
        {"source": "name", "target": "name", "type": "TEXT", "transform": "none"},
        {
            "source": cursor_field,
            "target": cursor_field,
            "type": cursor_type,
            "transform": "none",
        },
    ]
    schema = {"id": "INTEGER", "name": "TEXT", cursor_field: cursor_type}
    contracts = [
        {
            "name": "stream",
            "selected": True,
            "sync_mode": sync_mode,
            "cursor_field": cursor_field,
            "primary_key": "id",
        }
    ]
    return stream_database_transfer(
        source,
        destination,
        mappings,
        schema,
        sync_mode=sync_mode,
        stream_contracts=contracts,
        job_id=job_id,
    )


def _run_inc_from_sqlite(
    *,
    src_path: Path,
    src: str,
    dst: str,
    sync_mode: str,
    job_id: str,
    dest_mysql: bool = False,
    cursor_type: str = "TEXT",
    cursor_field: str = "updated_at",
):
    from services.million_row_proof import ensure_memory_job_store_if_mongo_down
    from src.transfer.models import EndpointConfig
    from src.transfer.stream import stream_database_transfer

    ensure_memory_job_store_if_mongo_down()
    source = EndpointConfig.from_dict(
        "database",
        {"format": "sqlite", "database": str(src_path), "table": src},
    )
    destination = EndpointConfig.from_dict("database", _cfg(dst, mysql=dest_mysql))
    mappings = [
        {"source": "id", "target": "id", "type": "INTEGER", "transform": "none"},
        {"source": "name", "target": "name", "type": "TEXT", "transform": "none"},
        {
            "source": cursor_field,
            "target": cursor_field,
            "type": cursor_type,
            "transform": "none",
        },
    ]
    schema = {"id": "INTEGER", "name": "TEXT", cursor_field: cursor_type}
    contracts = [
        {
            "name": "stream",
            "selected": True,
            "sync_mode": sync_mode,
            "cursor_field": cursor_field,
            "primary_key": "id",
        }
    ]
    return stream_database_transfer(
        source,
        destination,
        mappings,
        schema,
        sync_mode=sync_mode,
        stream_contracts=contracts,
        job_id=job_id,
    )


def test_sqlite_sqlite_incremental_deduped_copy_delta_and_watermark(tmp_path):
    suffix = uuid.uuid4().hex[:8]
    src_path = tmp_path / f"inc_ss_{suffix}.db"
    dst_path = tmp_path / f"inc_sd_{suffix}.db"
    src = "inc_src"
    dst = "inc_dst"
    t1 = "2024-05-01 12:00:00"
    t2 = "2024-05-02 12:00:00"
    t3 = "2024-05-03 12:00:00"
    conn = sqlite3.connect(src_path)
    try:
        conn.execute(
            f'CREATE TABLE "{src}" ('
            "id INTEGER PRIMARY KEY, "
            "name TEXT NOT NULL, "
            "updated_at TEXT NOT NULL)"
        )
        conn.execute(
            f'INSERT INTO "{src}" (id, name, updated_at) VALUES '
            "(1, 'one', ?), (2, 'two', ?), (3, 'three', ?)",
            (t1, t1, t2),
        )
        conn.commit()
        first, ddl1, summary1, _ = _run_inc_sqlite(
            src_path=src_path,
            dst_path=dst_path,
            src=src,
            dst=dst,
            sync_mode="incremental_deduped",
            job_id=f"inc-sqlite-a-{suffix}",
        )
        assert first == 3, (first, ddl1, summary1)
        # M3: keyed incremental declines the COPY fast path so
        # Gate-8 can independently re-read the bounded window on the row path.
        assert summary1.get("copy_fast_path") == "declined"
        assert str(summary1.get("sync_mode")) == "incremental_deduped"
        wm1 = str(summary1.get("watermark") or summary1.get("incremental_watermark") or "")
        assert wm1
        dest = sqlite3.connect(dst_path)
        try:
            n = int(dest.execute(f'SELECT COUNT(*) FROM "{dst}"').fetchone()[0])
            name = dest.execute(f'SELECT name FROM "{dst}" WHERE id = 1').fetchone()[0]
        finally:
            dest.close()
        assert n == 3
        assert name == "one"
        conn.execute(
            f'UPDATE "{src}" SET name = ?, updated_at = ? WHERE id = 1',
            ("ONE", t3),
        )
        conn.execute(
            f'INSERT INTO "{src}" (id, name, updated_at) VALUES (4, ?, ?)',
            ("four", t3),
        )
        conn.commit()
        second, ddl2, summary2, _ = _run_inc_sqlite(
            src_path=src_path,
            dst_path=dst_path,
            src=src,
            dst=dst,
            sync_mode="incremental_deduped",
            job_id=f"inc-sqlite-b-{suffix}",
        )
        # The keyed resume seeks strictly after the committed (cursor, pk)
        # bookmark: the t2 boundary row was committed by key in run 1, so only
        # the two t3 rows are read and upserted.
        assert second == 2, (second, ddl2, summary2)
        # M3: keyed incremental declines the COPY fast path so
        # Gate-8 can independently re-read the bounded window on the row path.
        assert summary2.get("copy_fast_path") == "declined"
        dest = sqlite3.connect(dst_path)
        try:
            dest_count = int(dest.execute(f'SELECT COUNT(*) FROM "{dst}"').fetchone()[0])
            name = dest.execute(f'SELECT name FROM "{dst}" WHERE id = 1').fetchone()[0]
            staging_left = dest.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
                (f"_df_stg_{dst}",),
            ).fetchone()
        finally:
            dest.close()
        assert dest_count == 4
        assert name == "ONE"
        assert staging_left is None
        stored = str(summary2.get("watermark") or "")
        assert stored
        assert stored != wm1
        third, _ddl3, summary3, _ = _run_inc_sqlite(
            src_path=src_path,
            dst_path=dst_path,
            src=src,
            dst=dst,
            sync_mode="incremental_deduped",
            job_id=f"inc-sqlite-c-{suffix}",
        )
        # Strict keyset resume: both t3 rows sit at/under the bookmark, so
        # this poll is a no-op; dest data is unchanged (still 4).
        assert third == 0
        assert not summary3.get("source_row_count")
        assert summary3.get("watermark") in (None, stored)
        dest = sqlite3.connect(dst_path)
        try:
            assert int(dest.execute(f'SELECT COUNT(*) FROM "{dst}"').fetchone()[0]) == 4
        finally:
            dest.close()
    finally:
        conn.close()


@pytest.mark.skipif(not _mysql_up(), reason="MySQL not on 3306")
def test_mysql_sqlite_incremental_deduped_copy_delta_and_watermark(tmp_path):
    """MySQL DATETIME → SQLite: delta then no-op. TIMESTAMP stays COPY-unsafe."""
    pymysql = pytest.importorskip("pymysql")
    suffix = uuid.uuid4().hex[:8]
    src = f"inc_msql_{suffix}"
    dst = "inc_dst"
    dst_path = tmp_path / f"inc_mysql_sqlite_{suffix}.db"
    my = pymysql.connect(
        host="127.0.0.1",
        port=3306,
        user="dataflow",
        password="dataflow",
        database="dataflow",
        autocommit=True,
    )
    t1 = datetime(2024, 6, 1, 12, 0, 0)
    t2 = datetime(2024, 6, 2, 12, 0, 0)
    t3 = datetime(2024, 6, 3, 12, 0, 0)
    try:
        with my.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{src}`")
            cur.execute(
                f"CREATE TABLE `{src}` ("
                "id INT PRIMARY KEY, "
                "name VARCHAR(64) NOT NULL, "
                "updated_at DATETIME NOT NULL)"
            )
            cur.execute(
                f"INSERT INTO `{src}` (id, name, updated_at) VALUES "
                "(%s, %s, %s), (%s, %s, %s), (%s, %s, %s)",
                (1, "one", t1, 2, "two", t1, 3, "three", t2),
            )
        first, ddl1, summary1, _ = _run_inc_into_sqlite(
            src=src,
            dst_path=dst_path,
            dst=dst,
            src_mysql=True,
            cursor_type="DATETIME",
            sync_mode="incremental_deduped",
            job_id=f"inc-mysql-sqlite-a-{suffix}",
        )
        assert first == 3, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        assert "incremental_deduped" in str(summary1.get("load_method") or "")
        assert "sqlite" in str(summary1.get("load_method") or "")
        wm1 = str(summary1.get("watermark") or summary1.get("incremental_watermark") or "")
        assert wm1
        dest = sqlite3.connect(dst_path)
        try:
            n = int(dest.execute(f'SELECT COUNT(*) FROM "{dst}"').fetchone()[0])
            name = dest.execute(f'SELECT name FROM "{dst}" WHERE id = 1').fetchone()[0]
        finally:
            dest.close()
        assert n == 3
        assert name == "one"
        with my.cursor() as cur:
            cur.execute(
                f"UPDATE `{src}` SET name = 'ONE', updated_at = %s WHERE id = 1",
                (t3,),
            )
            cur.execute(
                f"INSERT INTO `{src}` (id, name, updated_at) VALUES (4, %s, %s)",
                ("four", t3),
            )
        second, ddl2, summary2, _ = _run_inc_into_sqlite(
            src=src,
            dst_path=dst_path,
            dst=dst,
            src_mysql=True,
            cursor_type="DATETIME",
            sync_mode="incremental_deduped",
            job_id=f"inc-mysql-sqlite-b-{suffix}",
        )
        assert second == 3, (second, ddl2, summary2)
        assert summary2.get("copy_fast_path") == "used"
        assert int((summary2.get("source_snapshot") or {}).get("staging_count") or 0) == 3
        dest = sqlite3.connect(dst_path)
        try:
            dest_count = int(dest.execute(f'SELECT COUNT(*) FROM "{dst}"').fetchone()[0])
            name = dest.execute(f'SELECT name FROM "{dst}" WHERE id = 1').fetchone()[0]
            staging_left = dest.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
                (f"_df_stg_{dst}",),
            ).fetchone()
        finally:
            dest.close()
        assert dest_count == 4
        assert name == "ONE"
        assert staging_left is None
        stored = str(summary2.get("watermark") or "")
        assert stored
        assert stored != wm1
        third, _ddl3, summary3, _ = _run_inc_into_sqlite(
            src=src,
            dst_path=dst_path,
            dst=dst,
            src_mysql=True,
            cursor_type="DATETIME",
            sync_mode="incremental_deduped",
            job_id=f"inc-mysql-sqlite-c-{suffix}",
        )
        assert third == 2
        assert summary3.get("source_row_count") == 2
        assert get_watermark(str(summary2.get("cursor_key") or "")) == stored
        dest = sqlite3.connect(dst_path)
        try:
            assert int(dest.execute(f'SELECT COUNT(*) FROM "{dst}"').fetchone()[0]) == 4
        finally:
            dest.close()
    finally:
        with my.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{src}`")
        my.close()


@pytest.mark.skipif(not _pg_up(), reason="PostgreSQL not on 5432")
def test_pg_sqlite_incremental_append_copy_delta_and_watermark(tmp_path):
    """PG DATE → SQLite: TIMESTAMP is COPY-unsafe; DATE lands as TEXT."""
    psycopg2 = pytest.importorskip("psycopg2")
    suffix = uuid.uuid4().hex[:8]
    src = f"inc_pgsql_{suffix}"
    dst = "inc_dst"
    dst_path = tmp_path / f"inc_pg_sqlite_{suffix}.db"
    conn = psycopg2.connect(
        host="127.0.0.1", port=5432, dbname="dataflow", user="dataflow", password="dataflow"
    )
    conn.autocommit = True
    d1 = date(2024, 7, 1)
    d2 = date(2024, 7, 2)
    try:
        with conn.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{src}"')
            cur.execute(
                f'CREATE TABLE "{src}" ('
                "id integer PRIMARY KEY, "
                "name varchar(64) NOT NULL, "
                "updated_at date NOT NULL)"
            )
            cur.execute(
                f'INSERT INTO "{src}" (id, name, updated_at) VALUES '
                f"(1, 'a', %s), (2, 'b', %s)",
                (d1, d1),
            )
        first, ddl1, summary1, _ = _run_inc_into_sqlite(
            src=src,
            dst_path=dst_path,
            dst=dst,
            src_mysql=False,
            cursor_type="DATE",
            sync_mode="incremental_append",
            job_id=f"inc-pg-sqlite-a-{suffix}",
        )
        assert first == 2, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        assert "incremental_append" in str(summary1.get("load_method") or "")
        dest = sqlite3.connect(dst_path)
        try:
            n = int(dest.execute(f'SELECT COUNT(*) FROM "{dst}"').fetchone()[0])
        finally:
            dest.close()
        assert n == 2
        with conn.cursor() as cur:
            cur.execute(
                f'INSERT INTO "{src}" (id, name, updated_at) VALUES (3, %s, %s)',
                ("c", d2),
            )
        second, ddl2, summary2, _ = _run_inc_into_sqlite(
            src=src,
            dst_path=dst_path,
            dst=dst,
            src_mysql=False,
            cursor_type="DATE",
            sync_mode="incremental_append",
            job_id=f"inc-pg-sqlite-b-{suffix}",
        )
        assert second == 1, (second, ddl2, summary2)
        dest = sqlite3.connect(dst_path)
        try:
            dest_count = int(dest.execute(f'SELECT COUNT(*) FROM "{dst}"').fetchone()[0])
            names = [
                r[0]
                for r in dest.execute(f'SELECT name FROM "{dst}" ORDER BY id').fetchall()
            ]
            staging_left = dest.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
                (f"_df_stg_{dst}",),
            ).fetchone()
        finally:
            dest.close()
        assert dest_count == 3
        assert names == ["a", "b", "c"]
        assert staging_left is None
        assert int((summary2.get("source_snapshot") or {}).get("dest_count") or 0) == 3
        assert get_watermark(str(summary2.get("cursor_key") or ""))
    finally:
        with conn.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{src}"')
        conn.close()


@pytest.mark.skipif(not _pg_up(), reason="PostgreSQL not on 5432")
def test_pg_sqlite_incremental_deduped_copy_delta_and_watermark(tmp_path):
    """PG DATE → SQLite upsert: 3 → 2 dest COUNT 4 → no-op."""
    psycopg2 = pytest.importorskip("psycopg2")
    suffix = uuid.uuid4().hex[:8]
    src = f"inc_pgsd_{suffix}"
    dst = "inc_dst"
    dst_path = tmp_path / f"inc_pg_sqlite_dedupe_{suffix}.db"
    conn = psycopg2.connect(
        host="127.0.0.1", port=5432, dbname="dataflow", user="dataflow", password="dataflow"
    )
    conn.autocommit = True
    d1 = date(2024, 8, 1)
    d2 = date(2024, 8, 2)
    d3 = date(2024, 8, 3)
    try:
        with conn.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{src}"')
            cur.execute(
                f'CREATE TABLE "{src}" ('
                "id integer PRIMARY KEY, "
                "name varchar(64) NOT NULL, "
                "updated_at date NOT NULL)"
            )
            cur.execute(
                f'INSERT INTO "{src}" (id, name, updated_at) VALUES '
                f"(1, 'one', %s), (2, 'two', %s), (3, 'three', %s)",
                (d1, d1, d2),
            )
        first, ddl1, summary1, _ = _run_inc_into_sqlite(
            src=src,
            dst_path=dst_path,
            dst=dst,
            src_mysql=False,
            cursor_type="DATE",
            sync_mode="incremental_deduped",
            job_id=f"inc-pg-sqlite-d-a-{suffix}",
        )
        assert first == 3, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        assert "incremental_deduped" in str(summary1.get("load_method") or "")
        dest = sqlite3.connect(dst_path)
        try:
            n = int(dest.execute(f'SELECT COUNT(*) FROM "{dst}"').fetchone()[0])
            name = dest.execute(f'SELECT name FROM "{dst}" WHERE id = 1').fetchone()[0]
        finally:
            dest.close()
        assert n == 3
        assert name == "one"
        wm1 = str(summary1.get("watermark") or summary1.get("incremental_watermark") or "")
        with conn.cursor() as cur:
            cur.execute(
                f'UPDATE "{src}" SET name = %s, updated_at = %s WHERE id = 1',
                ("ONE", d3),
            )
            cur.execute(
                f'INSERT INTO "{src}" (id, name, updated_at) VALUES (4, %s, %s)',
                ("four", d3),
            )
        second, ddl2, summary2, _ = _run_inc_into_sqlite(
            src=src,
            dst_path=dst_path,
            dst=dst,
            src_mysql=False,
            cursor_type="DATE",
            sync_mode="incremental_deduped",
            job_id=f"inc-pg-sqlite-d-b-{suffix}",
        )
        # >= seeds re-read the boundary row; it merges back by key, so 3
        # staged rows cover the 2 genuinely new ones (at-least-once).
        assert second == 3, (second, ddl2, summary2)
        dest = sqlite3.connect(dst_path)
        try:
            dest_count = int(dest.execute(f'SELECT COUNT(*) FROM "{dst}"').fetchone()[0])
            name = dest.execute(f'SELECT name FROM "{dst}" WHERE id = 1').fetchone()[0]
            staging_left = dest.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
                (f"_df_stg_{dst}",),
            ).fetchone()
        finally:
            dest.close()
        assert dest_count == 4
        assert name == "ONE"
        assert staging_left is None
        cursor_key = str(summary2.get("cursor_key") or "")
        stored = get_watermark(cursor_key)
        assert stored and stored != wm1
        third, _ddl3, summary3, _ = _run_inc_into_sqlite(
            src=src,
            dst_path=dst_path,
            dst=dst,
            src_mysql=False,
            cursor_type="DATE",
            sync_mode="incremental_deduped",
            job_id=f"inc-pg-sqlite-d-c-{suffix}",
        )
        # Run 3 re-reads the 2 boundary rows at the max watermark (>= seed);
        # they merge back by key as no-ops — nothing new is written.
        assert third == 2
        assert summary3.get("source_row_count") == 2
        assert get_watermark(str(summary2.get("cursor_key") or "")) == stored
        dest = sqlite3.connect(dst_path)
        try:
            assert int(dest.execute(f'SELECT COUNT(*) FROM "{dst}"').fetchone()[0]) == 4
        finally:
            dest.close()
    finally:
        with conn.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{src}"')
        conn.close()


@pytest.mark.skipif(not _mysql_up(), reason="MySQL not on 3306")
def test_mysql_sqlite_incremental_append_copy_delta_and_watermark(tmp_path):
    """MySQL DATETIME → SQLite append: 2 → 1 dest COUNT 3. Duplicate PK fails closed."""
    pymysql = pytest.importorskip("pymysql")
    suffix = uuid.uuid4().hex[:8]
    src = f"inc_msqla_{suffix}"
    dst = "inc_dst"
    dst_path = tmp_path / f"inc_mysql_sqlite_append_{suffix}.db"
    my = pymysql.connect(
        host="127.0.0.1",
        port=3306,
        user="dataflow",
        password="dataflow",
        database="dataflow",
        autocommit=True,
    )
    t1 = datetime(2024, 9, 1, 8, 0, 0)
    t2 = datetime(2024, 9, 2, 8, 0, 0)
    try:
        with my.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{src}`")
            cur.execute(
                f"CREATE TABLE `{src}` ("
                "id INT PRIMARY KEY, "
                "name VARCHAR(64) NOT NULL, "
                "updated_at DATETIME NOT NULL)"
            )
            cur.execute(
                f"INSERT INTO `{src}` (id, name, updated_at) VALUES "
                "(%s, %s, %s), (%s, %s, %s)",
                (1, "a", t1, 2, "b", t1),
            )
        first, ddl1, summary1, _ = _run_inc_into_sqlite(
            src=src,
            dst_path=dst_path,
            dst=dst,
            src_mysql=True,
            cursor_type="DATETIME",
            sync_mode="incremental_append",
            job_id=f"inc-mysql-sqlite-ap-a-{suffix}",
        )
        assert first == 2, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        assert "incremental_append" in str(summary1.get("load_method") or "")
        dest = sqlite3.connect(dst_path)
        try:
            n = int(dest.execute(f'SELECT COUNT(*) FROM "{dst}"').fetchone()[0])
        finally:
            dest.close()
        assert n == 2
        with my.cursor() as cur:
            cur.execute(
                f"INSERT INTO `{src}` (id, name, updated_at) VALUES (3, %s, %s)",
                ("c", t2),
            )
        second, ddl2, summary2, _ = _run_inc_into_sqlite(
            src=src,
            dst_path=dst_path,
            dst=dst,
            src_mysql=True,
            cursor_type="DATETIME",
            sync_mode="incremental_append",
            job_id=f"inc-mysql-sqlite-ap-b-{suffix}",
        )
        assert second == 1, (second, ddl2, summary2)
        dest = sqlite3.connect(dst_path)
        try:
            dest_count = int(dest.execute(f'SELECT COUNT(*) FROM "{dst}"').fetchone()[0])
            names = [
                r[0]
                for r in dest.execute(f'SELECT name FROM "{dst}" ORDER BY id').fetchall()
            ]
            staging_left = dest.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
                (f"_df_stg_{dst}",),
            ).fetchone()
        finally:
            dest.close()
        assert dest_count == 3
        assert names == ["a", "b", "c"]
        assert staging_left is None
        assert int((summary2.get("source_snapshot") or {}).get("dest_count") or 0) == 3
        assert get_watermark(str(summary2.get("cursor_key") or ""))
    finally:
        with my.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{src}`")
        my.close()


@pytest.mark.skipif(not _pg_up(), reason="PostgreSQL not on 5432")
def test_sqlite_pg_incremental_deduped_copy_delta_and_watermark(tmp_path):
    """SQLite TEXT → PostgreSQL: delta then no-op. DATETIME has a sibling test."""
    psycopg2 = pytest.importorskip("psycopg2")
    suffix = uuid.uuid4().hex[:8]
    src_path = tmp_path / f"inc_sqlite_pg_{suffix}.db"
    src = "inc_src"
    dst = f"inc_spg_{suffix}"
    t1 = "2024-10-01 12:00:00"
    t2 = "2024-10-02 12:00:00"
    t3 = "2024-10-03 12:00:00"
    conn = sqlite3.connect(src_path)
    pg = psycopg2.connect(
        host="127.0.0.1", port=5432, dbname="dataflow", user="dataflow", password="dataflow"
    )
    pg.autocommit = True
    try:
        conn.execute(
            f'CREATE TABLE "{src}" ('
            "id INTEGER PRIMARY KEY, "
            "name TEXT NOT NULL, "
            "updated_at TEXT NOT NULL)"
        )
        conn.execute(
            f'INSERT INTO "{src}" (id, name, updated_at) VALUES '
            "(1, 'one', ?), (2, 'two', ?), (3, 'three', ?)",
            (t1, t1, t2),
        )
        conn.commit()
        first, ddl1, summary1, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            sync_mode="incremental_deduped",
            job_id=f"inc-sqlite-pg-a-{suffix}",
        )
        assert first == 3, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        assert str(summary1.get("sync_mode")) == "incremental_deduped"
        wm1 = str(summary1.get("watermark") or summary1.get("incremental_watermark") or "")
        assert wm1
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            assert int(cur.fetchone()[0]) == 3
            cur.execute(f'SELECT name FROM "{dst}" WHERE id = 1')
            assert cur.fetchone()[0] == "one"
        conn.execute(
            f'UPDATE "{src}" SET name = ?, updated_at = ? WHERE id = 1',
            ("ONE", t3),
        )
        conn.execute(
            f'INSERT INTO "{src}" (id, name, updated_at) VALUES (4, ?, ?)',
            ("four", t3),
        )
        conn.commit()
        second, ddl2, summary2, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            sync_mode="incremental_deduped",
            job_id=f"inc-sqlite-pg-b-{suffix}",
        )
        # >= seeds re-read the boundary row; it merges back by key, so 3
        # staged rows cover the 2 genuinely new ones (at-least-once).
        assert second == 3, (second, ddl2, summary2)
        assert summary2.get("copy_fast_path") == "used"
        assert int((summary2.get("source_snapshot") or {}).get("staging_count") or 0) == 3
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            dest_count = int(cur.fetchone()[0])
            cur.execute(f'SELECT name FROM "{dst}" WHERE id = 1')
            name = cur.fetchone()[0]
            cur.execute(
                "SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = 'public' AND table_name = %s",
                (f"_df_stg_{dst}",),
            )
            staging_left = cur.fetchone()
        assert dest_count == 4
        assert name == "ONE"
        assert staging_left is None
        cursor_key = str(summary2.get("cursor_key") or "")
        stored = get_watermark(cursor_key)
        assert stored and stored != wm1
        third, _ddl3, summary3, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            sync_mode="incremental_deduped",
            job_id=f"inc-sqlite-pg-c-{suffix}",
        )
        # Run 3 re-reads the 2 boundary rows at the max watermark (>= seed);
        # they merge back by key as no-ops — nothing new is written.
        assert third == 2
        assert summary3.get("source_row_count") == 2
        assert get_watermark(str(summary2.get("cursor_key") or "")) == stored
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            assert int(cur.fetchone()[0]) == 4
    finally:
        conn.close()
        with pg.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{dst}"')
        pg.close()


@pytest.mark.skipif(not _mysql_up(), reason="MySQL not on 3306")
def test_sqlite_mysql_incremental_append_copy_delta_and_watermark(tmp_path):
    """SQLite TEXT → MySQL: 2 → 1 dest COUNT 3. DATETIME has a sibling test."""
    pymysql = pytest.importorskip("pymysql")
    suffix = uuid.uuid4().hex[:8]
    src_path = tmp_path / f"inc_sqlite_mysql_{suffix}.db"
    src = "inc_src"
    dst = f"inc_smy_{suffix}"
    t1 = "2024-11-01 08:00:00"
    t2 = "2024-11-02 08:00:00"
    conn = sqlite3.connect(src_path)
    my = pymysql.connect(
        host="127.0.0.1",
        port=3306,
        user="dataflow",
        password="dataflow",
        database="dataflow",
        autocommit=True,
    )
    try:
        conn.execute(
            f'CREATE TABLE "{src}" ('
            "id INTEGER PRIMARY KEY, "
            "name TEXT NOT NULL, "
            "updated_at TEXT NOT NULL)"
        )
        conn.execute(
            f'INSERT INTO "{src}" (id, name, updated_at) VALUES (1, ?, ?), (2, ?, ?)',
            ("a", t1, "b", t1),
        )
        conn.commit()
        first, ddl1, summary1, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_append",
            job_id=f"inc-sqlite-mysql-a-{suffix}",
        )
        assert first == 2, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        assert "incremental_append" in str(summary1.get("load_method") or "")
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            assert int(cur.fetchone()[0]) == 2
        conn.execute(
            f'INSERT INTO "{src}" (id, name, updated_at) VALUES (3, ?, ?)',
            ("c", t2),
        )
        conn.commit()
        second, ddl2, summary2, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_append",
            job_id=f"inc-sqlite-mysql-b-{suffix}",
        )
        assert second == 1, (second, ddl2, summary2)
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            dest_count = int(cur.fetchone()[0])
            cur.execute(f"SELECT name FROM `{dst}` ORDER BY id")
            names = [r[0] for r in cur.fetchall()]
            cur.execute(
                "SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = DATABASE() AND table_name = %s",
                (f"_df_stg_{dst}",),
            )
            staging_left = cur.fetchone()
        assert dest_count == 3
        assert names == ["a", "b", "c"]
        assert staging_left is None
        assert int((summary2.get("source_snapshot") or {}).get("dest_count") or 0) == 3
        assert get_watermark(str(summary2.get("cursor_key") or ""))
    finally:
        conn.close()
        with my.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{dst}`")
        my.close()


@pytest.mark.skipif(not _pg_up(), reason="PostgreSQL not on 5432")
def test_sqlite_pg_datetime_incremental_deduped_copy_delta_and_watermark(tmp_path):
    """SQLite naive ISO DATETIME → PG TIMESTAMP. Same-day later clock must not skip."""
    psycopg2 = pytest.importorskip("psycopg2")
    suffix = uuid.uuid4().hex[:8]
    src_path = tmp_path / f"inc_sqlite_pg_dt_{suffix}.db"
    src = "inc_src"
    dst = f"inc_spg_dt_{suffix}"
    t1 = "2024-10-01 12:00:00"
    t2 = "2024-10-01 15:00:00"
    t3 = "2024-10-01 18:00:00"
    conn = sqlite3.connect(src_path)
    pg = psycopg2.connect(
        host="127.0.0.1", port=5432, dbname="dataflow", user="dataflow", password="dataflow"
    )
    pg.autocommit = True
    try:
        conn.execute(
            f'CREATE TABLE "{src}" ('
            "id INTEGER PRIMARY KEY, "
            "name TEXT NOT NULL, "
            "updated_at DATETIME NOT NULL)"
        )
        conn.execute(
            f'INSERT INTO "{src}" (id, name, updated_at) VALUES '
            "(1, 'one', ?), (2, 'two', ?), (3, 'three', ?)",
            (t1, t1, t2),
        )
        conn.commit()
        first, ddl1, summary1, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            sync_mode="incremental_deduped",
            job_id=f"inc-sqlite-pg-dt-a-{suffix}",
            cursor_type="DATETIME",
        )
        assert first == 3, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        assert "incremental_deduped" in str(summary1.get("load_method") or "")
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            assert int(cur.fetchone()[0]) == 3
            cur.execute(f'SELECT updated_at FROM "{dst}" WHERE id = 3')
            clock = cur.fetchone()[0]
            assert clock == datetime(2024, 10, 1, 15, 0, 0)
        conn.execute(
            f'UPDATE "{src}" SET name = ?, updated_at = ? WHERE id = 1',
            ("ONE", t3),
        )
        conn.execute(
            f'INSERT INTO "{src}" (id, name, updated_at) VALUES (4, ?, ?)',
            ("four", t3),
        )
        conn.commit()
        second, ddl2, summary2, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            sync_mode="incremental_deduped",
            job_id=f"inc-sqlite-pg-dt-b-{suffix}",
            cursor_type="DATETIME",
        )
        # >= seeds re-read the boundary row; it merges back by key, so 3
        # staged rows cover the 2 genuinely new ones (at-least-once).
        assert second == 3, (second, ddl2, summary2)
        assert summary2.get("copy_fast_path") == "used"
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            assert int(cur.fetchone()[0]) == 4
            cur.execute(f'SELECT name FROM "{dst}" WHERE id = 1')
            assert cur.fetchone()[0] == "ONE"
        third, ddl3, summary3, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            sync_mode="incremental_deduped",
            job_id=f"inc-sqlite-pg-dt-c-{suffix}",
            cursor_type="DATETIME",
        )
        # Run 3 re-reads the 2 boundary rows at the max watermark (>= seed);
        # they merge back by key as no-ops — nothing new is written.
        assert third == 2, (third, ddl3, summary3)
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            assert int(cur.fetchone()[0]) == 4
            cur.execute(
                "SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = 'public' AND table_name = %s",
                (f"_df_stg_{dst}",),
            )
            assert cur.fetchone() is None
        assert get_watermark(str(summary2.get("cursor_key") or ""))
    finally:
        conn.close()
        with pg.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{dst}"')
        pg.close()


@pytest.mark.skipif(not _mysql_up(), reason="MySQL not on 3306")
def test_sqlite_mysql_datetime_incremental_append_copy_delta_and_watermark(tmp_path):
    """SQLite naive ISO DATETIME → MySQL DATETIME. Same-day later clock; dest COUNT 3."""
    pymysql = pytest.importorskip("pymysql")
    suffix = uuid.uuid4().hex[:8]
    src_path = tmp_path / f"inc_sqlite_mysql_dt_{suffix}.db"
    src = "inc_src"
    dst = f"inc_smy_dt_{suffix}"
    t1 = "2024-11-01 08:00:00"
    t2 = "2024-11-01 18:00:00"
    conn = sqlite3.connect(src_path)
    my = pymysql.connect(
        host="127.0.0.1",
        port=3306,
        user="dataflow",
        password="dataflow",
        database="dataflow",
        autocommit=True,
    )
    try:
        conn.execute(
            f'CREATE TABLE "{src}" ('
            "id INTEGER PRIMARY KEY, "
            "name TEXT NOT NULL, "
            "updated_at DATETIME NOT NULL)"
        )
        conn.execute(
            f'INSERT INTO "{src}" (id, name, updated_at) VALUES (1, ?, ?), (2, ?, ?)',
            ("a", t1, "b", t1),
        )
        conn.commit()
        first, ddl1, summary1, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_append",
            job_id=f"inc-sqlite-mysql-dt-a-{suffix}",
            cursor_type="DATETIME",
        )
        assert first == 2, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            assert int(cur.fetchone()[0]) == 2
        conn.execute(
            f'INSERT INTO "{src}" (id, name, updated_at) VALUES (3, ?, ?)',
            ("c", t2),
        )
        conn.commit()
        second, ddl2, summary2, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_append",
            job_id=f"inc-sqlite-mysql-dt-b-{suffix}",
            cursor_type="DATETIME",
        )
        assert second == 1, (second, ddl2, summary2)
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            dest_count = int(cur.fetchone()[0])
            cur.execute(f"SELECT name FROM `{dst}` ORDER BY id")
            names = [r[0] for r in cur.fetchall()]
            cur.execute(f"SELECT updated_at FROM `{dst}` WHERE id = 3")
            clock = cur.fetchone()[0]
            cur.execute(
                "SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = DATABASE() AND table_name = %s",
                (f"_df_stg_{dst}",),
            )
            staging_left = cur.fetchone()
        assert dest_count == 3
        assert names == ["a", "b", "c"]
        assert clock == datetime(2024, 11, 1, 18, 0, 0)
        assert staging_left is None
        assert int((summary2.get("source_snapshot") or {}).get("dest_count") or 0) == 3
        assert get_watermark(str(summary2.get("cursor_key") or ""))
        third, ddl3, summary3, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_append",
            job_id=f"inc-sqlite-mysql-dt-c-{suffix}",
            cursor_type="DATETIME",
        )
        assert third == 0, (third, ddl3, summary3)
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            assert int(cur.fetchone()[0]) == 3
    finally:
        conn.close()
        with my.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{dst}`")
        my.close()


@pytest.mark.skipif(not _pg_up(), reason="PostgreSQL not on 5432")
def test_sqlite_pg_datetime_incremental_append_copy_delta_and_watermark(tmp_path):
    """SQLite naive ISO DATETIME → PG TIMESTAMP append. Same-day later clock; dest COUNT 3.

    Owner decision R6: append keeps every version. The changed key lands as a
    second version (was: duplicate PK fails closed); the created table has no
    PRIMARY KEY, only a non-unique index on id.
    """
    psycopg2 = pytest.importorskip("psycopg2")
    suffix = uuid.uuid4().hex[:8]
    src_path = tmp_path / f"inc_sqlite_pg_dt_ap_{suffix}.db"
    src = "inc_src"
    dst = f"inc_spg_dtap_{suffix}"
    t1 = "2024-10-01 12:00:00"
    t2 = "2024-10-01 18:00:00"
    conn = sqlite3.connect(src_path)
    pg = psycopg2.connect(
        host="127.0.0.1", port=5432, dbname="dataflow", user="dataflow", password="dataflow"
    )
    pg.autocommit = True
    try:
        conn.execute(
            f'CREATE TABLE "{src}" ('
            "id INTEGER PRIMARY KEY, "
            "name TEXT NOT NULL, "
            "updated_at DATETIME NOT NULL)"
        )
        conn.execute(
            f'INSERT INTO "{src}" (id, name, updated_at) VALUES (1, ?, ?), (2, ?, ?)',
            ("a", t1, "b", t1),
        )
        conn.commit()
        first, ddl1, summary1, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            sync_mode="incremental_append",
            job_id=f"inc-sqlite-pg-dtap-a-{suffix}",
            cursor_type="DATETIME",
        )
        assert first == 2, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        assert "incremental_append" in str(summary1.get("load_method") or "")
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            assert int(cur.fetchone()[0]) == 2
        conn.execute(
            f'INSERT INTO "{src}" (id, name, updated_at) VALUES (3, ?, ?)',
            ("c", t2),
        )
        conn.commit()
        second, ddl2, summary2, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            sync_mode="incremental_append",
            job_id=f"inc-sqlite-pg-dtap-b-{suffix}",
            cursor_type="DATETIME",
        )
        assert second == 1, (second, ddl2, summary2)
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            dest_count = int(cur.fetchone()[0])
            cur.execute(f'SELECT name FROM "{dst}" ORDER BY id')
            names = [r[0] for r in cur.fetchall()]
            cur.execute(f'SELECT updated_at FROM "{dst}" WHERE id = 3')
            clock = cur.fetchone()[0]
            cur.execute(
                "SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = 'public' AND table_name = %s",
                (f"_df_stg_{dst}",),
            )
            staging_left = cur.fetchone()
        assert dest_count == 3
        assert names == ["a", "b", "c"]
        assert clock == datetime(2024, 10, 1, 18, 0, 0)
        assert staging_left is None
        stored = get_watermark(str(summary2.get("cursor_key") or ""))
        assert stored
        third, ddl3, summary3, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            sync_mode="incremental_append",
            job_id=f"inc-sqlite-pg-dtap-c-{suffix}",
            cursor_type="DATETIME",
        )
        assert third == 0, (third, ddl3, summary3)
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            assert int(cur.fetchone()[0]) == 3
        conn.execute(
            f'UPDATE "{src}" SET updated_at = ? WHERE id = 1',
            ("2024-10-01 20:00:00",),
        )
        conn.commit()
        # Owner decision R6: append keeps every version. The table this route
        # created has no PRIMARY KEY (a non-unique index on id instead), so the
        # changed key lands as its second version. Was: duplicate PK fails closed.
        dup, ddl_dup, summary_dup, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            sync_mode="incremental_append",
            job_id=f"inc-sqlite-pg-dtap-dup-{suffix}",
            cursor_type="DATETIME",
        )
        assert dup == 1, (dup, ddl_dup, summary_dup)
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            assert int(cur.fetchone()[0]) == 4
        # The watermark advances to the new version (cursor 2024-10-01T20:00:00, tie-break key 1).
        assert get_watermark(str(summary2.get("cursor_key") or "")) == _bookmark("2024-10-01T20:00:00", 1)
        _assert_version_and_key_index("postgresql", pg, dst)
    finally:
        conn.close()
        with pg.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{dst}"')
        pg.close()


@pytest.mark.skipif(not _mysql_up(), reason="MySQL not on 3306")
def test_sqlite_mysql_datetime_incremental_deduped_copy_delta_and_watermark(tmp_path):
    """SQLite naive ISO DATETIME → MySQL DATETIME upsert. Same-day later clock."""
    pymysql = pytest.importorskip("pymysql")
    suffix = uuid.uuid4().hex[:8]
    src_path = tmp_path / f"inc_sqlite_mysql_dt_dd_{suffix}.db"
    src = "inc_src"
    dst = f"inc_smy_dtdd_{suffix}"
    t1 = "2024-11-01 08:00:00"
    t2 = "2024-11-01 12:00:00"
    t3 = "2024-11-01 18:00:00"
    conn = sqlite3.connect(src_path)
    my = pymysql.connect(
        host="127.0.0.1",
        port=3306,
        user="dataflow",
        password="dataflow",
        database="dataflow",
        autocommit=True,
    )
    try:
        conn.execute(
            f'CREATE TABLE "{src}" ('
            "id INTEGER PRIMARY KEY, "
            "name TEXT NOT NULL, "
            "updated_at DATETIME NOT NULL)"
        )
        conn.execute(
            f'INSERT INTO "{src}" (id, name, updated_at) VALUES '
            "(1, 'one', ?), (2, 'two', ?), (3, 'three', ?)",
            (t1, t1, t2),
        )
        conn.commit()
        first, ddl1, summary1, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_deduped",
            job_id=f"inc-sqlite-mysql-dtdd-a-{suffix}",
            cursor_type="DATETIME",
        )
        assert first == 3, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        assert "incremental_deduped" in str(summary1.get("load_method") or "")
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            assert int(cur.fetchone()[0]) == 3
        conn.execute(
            f'UPDATE "{src}" SET name = ?, updated_at = ? WHERE id = 1',
            ("ONE", t3),
        )
        conn.execute(
            f'INSERT INTO "{src}" (id, name, updated_at) VALUES (4, ?, ?)',
            ("four", t3),
        )
        conn.commit()
        second, ddl2, summary2, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_deduped",
            job_id=f"inc-sqlite-mysql-dtdd-b-{suffix}",
            cursor_type="DATETIME",
        )
        assert second == 3, (second, ddl2, summary2)
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            dest_count = int(cur.fetchone()[0])
            cur.execute(f"SELECT name FROM `{dst}` WHERE id = 1")
            name = cur.fetchone()[0]
            cur.execute(
                "SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = DATABASE() AND table_name = %s",
                (f"_df_stg_{dst}",),
            )
            staging_left = cur.fetchone()
        assert dest_count == 4
        assert name == "ONE"
        assert staging_left is None
        third, ddl3, summary3, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_deduped",
            job_id=f"inc-sqlite-mysql-dtdd-c-{suffix}",
            cursor_type="DATETIME",
        )
        assert third == 2, (third, ddl3, summary3)
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            assert int(cur.fetchone()[0]) == 4
        assert get_watermark(str(summary2.get("cursor_key") or ""))
    finally:
        conn.close()
        with my.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{dst}`")
        my.close()


def test_sqlite_cursor_predicate_date_watermark_is_calendar_day():
    """DATE high-water is YYYY-MM-DD. Do not rewrite it into a DATETIME clock."""
    sql = sqlite_cursor_predicate_sql(
        cursor_column="updated_at",
        watermark="2026-03-02\x1f4",
        pk_column="id",
    )
    assert "'2026-03-02'" in sql
    assert "T" not in sql
    assert "00:00:00" not in sql
    assert sqlite_normalize_cursor_watermark("2026-03-02") == "2026-03-02"


@pytest.mark.skipif(not _pg_up(), reason="PostgreSQL not on 5432")
def test_pg_pg_incremental_deduped_copy_delta_and_watermark():
    """PG→PG complementary mode: upsert delta then no-op. Append is the sibling."""
    psycopg2 = pytest.importorskip("psycopg2")
    suffix = uuid.uuid4().hex[:8]
    src = f"inc_pgpgs_{suffix}"
    dst = f"inc_pgpgd_{suffix}"
    conn = psycopg2.connect(
        host="127.0.0.1", port=5432, dbname="dataflow", user="dataflow", password="dataflow"
    )
    conn.autocommit = True
    t1 = datetime(2024, 12, 1, 12, 0, 0)
    t2 = datetime(2024, 12, 2, 12, 0, 0)
    t3 = datetime(2024, 12, 3, 12, 0, 0)
    try:
        with conn.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{src}", "{dst}"')
            cur.execute(
                f'CREATE TABLE "{src}" ('
                "id integer PRIMARY KEY, "
                "name varchar(64) NOT NULL, "
                "updated_at timestamp NOT NULL)"
            )
            cur.execute(
                f'INSERT INTO "{src}" (id, name, updated_at) VALUES '
                f"(1, 'one', %s), (2, 'two', %s), (3, 'three', %s)",
                (t1, t1, t2),
            )
        first, ddl1, summary1, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=False,
            sync_mode="incremental_deduped",
            job_id=f"inc-pg-pg-dd-a-{suffix}",
        )
        assert first == 3, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        assert "incremental_deduped" in str(summary1.get("load_method") or "")
        assert summary1.get("sync_mode") == "incremental_deduped"
        wm1 = str(summary1.get("watermark") or summary1.get("incremental_watermark") or "")
        assert wm1
        with conn.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            assert int(cur.fetchone()[0]) == 3
            cur.execute(f'SELECT name FROM "{dst}" WHERE id = 1')
            assert cur.fetchone()[0] == "one"
            cur.execute(
                f"UPDATE \"{src}\" SET name = 'ONE', updated_at = %s WHERE id = 1",
                (t3,),
            )
            cur.execute(
                f'INSERT INTO "{src}" (id, name, updated_at) VALUES (4, %s, %s)',
                ("four", t3),
            )
        second, ddl2, summary2, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=False,
            sync_mode="incremental_deduped",
            job_id=f"inc-pg-pg-dd-b-{suffix}",
        )
        # >= seeds re-read the boundary row; it merges back by key, so 3
        # staged rows cover the 2 genuinely new ones (at-least-once).
        assert second == 3, (second, ddl2, summary2)
        assert summary2.get("copy_fast_path") == "used"
        assert int((summary2.get("source_snapshot") or {}).get("staging_count") or 0) == 3
        with conn.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            dest_count = int(cur.fetchone()[0])
            cur.execute(f'SELECT name FROM "{dst}" WHERE id = 1')
            name = cur.fetchone()[0]
            cur.execute(
                "SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = 'public' AND table_name = %s",
                (f"_df_stg_{dst}",),
            )
            staging_left = cur.fetchone()
        assert dest_count == 4
        assert name == "ONE"
        assert staging_left is None
        stored = str(summary2.get("watermark") or "")
        assert stored
        assert stored != wm1
        third, _ddl3, summary3, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=False,
            sync_mode="incremental_deduped",
            job_id=f"inc-pg-pg-dd-c-{suffix}",
        )
        # Run 3 re-reads the 2 boundary rows at the max watermark (>= seed);
        # they merge back by key as no-ops — nothing new is written.
        assert third == 2
        assert summary3.get("source_row_count") == 2
        assert get_watermark(str(summary2.get("cursor_key") or "")) == stored
        with conn.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            assert int(cur.fetchone()[0]) == 4
    finally:
        with conn.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{src}", "{dst}"')
        conn.close()


@pytest.mark.skipif(not _mysql_up(), reason="MySQL not on 3306")
def test_mysql_mysql_incremental_deduped_copy_delta_and_watermark():
    """MySQL→MySQL complementary mode: upsert delta then no-op. Append is the sibling."""
    pymysql = pytest.importorskip("pymysql")
    suffix = uuid.uuid4().hex[:8]
    src = f"inc_mymys_{suffix}"
    dst = f"inc_mymyd_{suffix}"
    conn = pymysql.connect(
        host="127.0.0.1",
        port=3306,
        user="dataflow",
        password="dataflow",
        database="dataflow",
        autocommit=True,
    )
    t1 = datetime(2024, 12, 1, 8, 0, 0)
    t2 = datetime(2024, 12, 2, 8, 0, 0)
    t3 = datetime(2024, 12, 3, 8, 0, 0)
    try:
        with conn.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{src}`, `{dst}`")
            cur.execute(
                f"CREATE TABLE `{src}` ("
                "id INT PRIMARY KEY, "
                "name VARCHAR(64) NOT NULL, "
                "updated_at DATETIME NOT NULL)"
            )
            cur.execute(
                f"INSERT INTO `{src}` (id, name, updated_at) VALUES "
                "(%s, %s, %s), (%s, %s, %s), (%s, %s, %s)",
                (1, "one", t1, 2, "two", t1, 3, "three", t2),
            )
        first, ddl1, summary1, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=True,
            src_mysql=True,
            cursor_type="DATETIME",
            sync_mode="incremental_deduped",
            job_id=f"inc-mysql-mysql-dd-a-{suffix}",
        )
        assert first == 3, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        assert str(summary1.get("sync_mode")) == "incremental_deduped"
        wm1 = str(summary1.get("watermark") or summary1.get("incremental_watermark") or "")
        assert wm1
        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            assert int(cur.fetchone()[0]) == 3
            cur.execute(f"SELECT name FROM `{dst}` WHERE id = 1")
            assert cur.fetchone()[0] == "one"
            cur.execute(
                f"UPDATE `{src}` SET name = 'ONE', updated_at = %s WHERE id = 1",
                (t3,),
            )
            cur.execute(
                f"INSERT INTO `{src}` (id, name, updated_at) VALUES (4, %s, %s)",
                ("four", t3),
            )
        second, ddl2, summary2, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=True,
            src_mysql=True,
            cursor_type="DATETIME",
            sync_mode="incremental_deduped",
            job_id=f"inc-mysql-mysql-dd-b-{suffix}",
        )
        assert second == 3, (second, ddl2, summary2)
        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            dest_count = int(cur.fetchone()[0])
            cur.execute(f"SELECT name FROM `{dst}` WHERE id = 1")
            name = cur.fetchone()[0]
            cur.execute(
                "SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = DATABASE() AND table_name = %s",
                (f"_df_stg_{dst}",),
            )
            staging_left = cur.fetchone()
        assert dest_count == 4
        assert name == "ONE"
        assert staging_left is None
        stored = str(summary2.get("watermark") or "")
        assert stored
        assert stored != wm1
        third, _ddl3, summary3, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=True,
            src_mysql=True,
            cursor_type="DATETIME",
            sync_mode="incremental_deduped",
            job_id=f"inc-mysql-mysql-dd-c-{suffix}",
        )
        assert third == 2
        assert summary3.get("source_row_count") == 2
        assert get_watermark(str(summary2.get("cursor_key") or "")) == stored
        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            assert int(cur.fetchone()[0]) == 4
    finally:
        with conn.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{src}`, `{dst}`")
        conn.close()


@pytest.mark.skipif(not _pg_mysql_up(), reason="PostgreSQL/MySQL not on 5432/3306")
def test_pg_mysql_incremental_append_copy_delta_and_watermark():
    """PG→MySQL complementary mode: append delta then no-op. Deduped is the sibling."""
    psycopg2 = pytest.importorskip("psycopg2")
    pymysql = pytest.importorskip("pymysql")
    suffix = uuid.uuid4().hex[:8]
    src = f"inc_pgmys_{suffix}"
    dst = f"inc_pgmyd_{suffix}"
    pg = psycopg2.connect(
        host="127.0.0.1", port=5432, dbname="dataflow", user="dataflow", password="dataflow"
    )
    pg.autocommit = True
    my = pymysql.connect(
        host="127.0.0.1",
        port=3306,
        user="dataflow",
        password="dataflow",
        database="dataflow",
        autocommit=True,
    )
    t1 = datetime(2025, 1, 1, 8, 0, 0)
    t2 = datetime(2025, 1, 2, 8, 0, 0)
    try:
        with pg.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{src}"')
            cur.execute(
                f'CREATE TABLE "{src}" ('
                "id integer PRIMARY KEY, "
                "name varchar(64) NOT NULL, "
                "updated_at timestamp NOT NULL)"
            )
            cur.execute(
                f'INSERT INTO "{src}" (id, name, updated_at) VALUES '
                f"(1, 'a', %s), (2, 'b', %s)",
                (t1, t1),
            )
        first, ddl1, summary1, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_append",
            job_id=f"inc-pg-mysql-ap-a-{suffix}",
        )
        assert first == 2, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        assert "incremental_append" in str(summary1.get("load_method") or "")
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            assert int(cur.fetchone()[0]) == 2
        with pg.cursor() as cur:
            cur.execute(
                f'INSERT INTO "{src}" (id, name, updated_at) VALUES (3, %s, %s)',
                ("c", t2),
            )
        second, ddl2, summary2, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_append",
            job_id=f"inc-pg-mysql-ap-b-{suffix}",
        )
        assert second == 1, (second, ddl2, summary2)
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            dest_count = int(cur.fetchone()[0])
            cur.execute(f"SELECT name FROM `{dst}` ORDER BY id")
            names = [r[0] for r in cur.fetchall()]
            cur.execute(
                "SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = DATABASE() AND table_name = %s",
                (f"_df_stg_{dst}",),
            )
            staging_left = cur.fetchone()
        assert dest_count == 3
        assert names == ["a", "b", "c"]
        assert staging_left is None
        assert int((summary2.get("source_snapshot") or {}).get("dest_count") or 0) == 3
        stored = get_watermark(str(summary2.get("cursor_key") or ""))
        assert stored
        third, _ddl3, summary3, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_append",
            job_id=f"inc-pg-mysql-ap-c-{suffix}",
        )
        assert third == 0
        assert summary3.get("source_row_count") == 0
        assert get_watermark(str(summary2.get("cursor_key") or "")) == stored
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            assert int(cur.fetchone()[0]) == 3
    finally:
        with pg.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{src}"')
        with my.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{dst}`")
        pg.close()
        my.close()


@pytest.mark.skipif(not _pg_mysql_up(), reason="PostgreSQL/MySQL not on 5432/3306")
def test_mysql_pg_incremental_append_copy_delta_and_watermark():
    """MySQL→PG complementary mode: append delta then no-op. Deduped is the sibling."""
    psycopg2 = pytest.importorskip("psycopg2")
    pymysql = pytest.importorskip("pymysql")
    suffix = uuid.uuid4().hex[:8]
    src = f"inc_mypgs_{suffix}"
    dst = f"inc_mypgd_{suffix}"
    pg = psycopg2.connect(
        host="127.0.0.1", port=5432, dbname="dataflow", user="dataflow", password="dataflow"
    )
    pg.autocommit = True
    my = pymysql.connect(
        host="127.0.0.1",
        port=3306,
        user="dataflow",
        password="dataflow",
        database="dataflow",
        autocommit=True,
    )
    t1 = datetime(2025, 2, 1, 8, 0, 0)
    t2 = datetime(2025, 2, 2, 8, 0, 0)
    try:
        with my.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{src}`")
            cur.execute(
                f"CREATE TABLE `{src}` ("
                "id INT PRIMARY KEY, "
                "name VARCHAR(64) NOT NULL, "
                "updated_at DATETIME NOT NULL)"
            )
            cur.execute(
                f"INSERT INTO `{src}` (id, name, updated_at) VALUES "
                "(%s, %s, %s), (%s, %s, %s)",
                (1, "a", t1, 2, "b", t1),
            )
        first, ddl1, summary1, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=False,
            src_mysql=True,
            cursor_type="DATETIME",
            sync_mode="incremental_append",
            job_id=f"inc-mysql-pg-ap-a-{suffix}",
        )
        assert first == 2, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        assert "incremental_append" in str(summary1.get("load_method") or "")
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            assert int(cur.fetchone()[0]) == 2
        with my.cursor() as cur:
            cur.execute(
                f"INSERT INTO `{src}` (id, name, updated_at) VALUES (3, %s, %s)",
                ("c", t2),
            )
        second, ddl2, summary2, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=False,
            src_mysql=True,
            cursor_type="DATETIME",
            sync_mode="incremental_append",
            job_id=f"inc-mysql-pg-ap-b-{suffix}",
        )
        assert second == 1, (second, ddl2, summary2)
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            dest_count = int(cur.fetchone()[0])
            cur.execute(f'SELECT name FROM "{dst}" ORDER BY id')
            names = [r[0] for r in cur.fetchall()]
            cur.execute(
                "SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = 'public' AND table_name = %s",
                (f"_df_stg_{dst}",),
            )
            staging_left = cur.fetchone()
        assert dest_count == 3
        assert names == ["a", "b", "c"]
        assert staging_left is None
        assert int((summary2.get("source_snapshot") or {}).get("dest_count") or 0) == 3
        stored = get_watermark(str(summary2.get("cursor_key") or ""))
        assert stored
        third, _ddl3, summary3, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=False,
            src_mysql=True,
            cursor_type="DATETIME",
            sync_mode="incremental_append",
            job_id=f"inc-mysql-pg-ap-c-{suffix}",
        )
        assert third == 0
        assert summary3.get("source_row_count") == 0
        assert get_watermark(str(summary2.get("cursor_key") or "")) == stored
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            assert int(cur.fetchone()[0]) == 3
    finally:
        with my.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{src}`")
        with pg.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{dst}"')
        my.close()
        pg.close()


def test_sqlite_sqlite_incremental_append_copy_delta_and_watermark(tmp_path):
    """SQLite→SQLite complementary mode: append delta, no-op.

    Owner decision R6: append keeps every version. The changed key lands as a
    second version (was: duplicate PK fails closed); the created table has no
    PRIMARY KEY, only a non-unique index on id.
    """
    suffix = uuid.uuid4().hex[:8]
    src_path = tmp_path / f"inc_ssa_{suffix}.db"
    dst_path = tmp_path / f"inc_sda_{suffix}.db"
    src = "inc_src"
    dst = "inc_dst"
    t1 = "2025-03-01 08:00:00"
    t2 = "2025-03-02 08:00:00"
    conn = sqlite3.connect(src_path)
    try:
        conn.execute(
            f'CREATE TABLE "{src}" ('
            "id INTEGER PRIMARY KEY, "
            "name TEXT NOT NULL, "
            "updated_at TEXT NOT NULL)"
        )
        conn.execute(
            f'INSERT INTO "{src}" (id, name, updated_at) VALUES '
            "(1, 'a', ?), (2, 'b', ?)",
            (t1, t1),
        )
        conn.commit()
        first, ddl1, summary1, _ = _run_inc_sqlite(
            src_path=src_path,
            dst_path=dst_path,
            src=src,
            dst=dst,
            sync_mode="incremental_append",
            job_id=f"inc-sqlite-ap-a-{suffix}",
        )
        assert first == 2, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        assert "incremental_append" in str(summary1.get("load_method") or "")
        dest = sqlite3.connect(dst_path)
        try:
            n = int(dest.execute(f'SELECT COUNT(*) FROM "{dst}"').fetchone()[0])
        finally:
            dest.close()
        assert n == 2
        conn.execute(
            f'INSERT INTO "{src}" (id, name, updated_at) VALUES (3, ?, ?)',
            ("c", t2),
        )
        conn.commit()
        second, ddl2, summary2, _ = _run_inc_sqlite(
            src_path=src_path,
            dst_path=dst_path,
            src=src,
            dst=dst,
            sync_mode="incremental_append",
            job_id=f"inc-sqlite-ap-b-{suffix}",
        )
        assert second == 1, (second, ddl2, summary2)
        dest = sqlite3.connect(dst_path)
        try:
            dest_count = int(dest.execute(f'SELECT COUNT(*) FROM "{dst}"').fetchone()[0])
            names = [
                r[0]
                for r in dest.execute(f'SELECT name FROM "{dst}" ORDER BY id').fetchall()
            ]
            staging_left = dest.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
                (f"_df_stg_{dst}",),
            ).fetchone()
        finally:
            dest.close()
        assert dest_count == 3
        assert names == ["a", "b", "c"]
        assert staging_left is None
        stored = get_watermark(str(summary2.get("cursor_key") or ""))
        assert stored
        third, _ddl3, summary3, _ = _run_inc_sqlite(
            src_path=src_path,
            dst_path=dst_path,
            src=src,
            dst=dst,
            sync_mode="incremental_append",
            job_id=f"inc-sqlite-ap-c-{suffix}",
        )
        assert third == 0
        assert summary3.get("source_row_count") == 0
        conn.execute(
            f'UPDATE "{src}" SET updated_at = ? WHERE id = 1',
            ("2025-03-02 20:00:00",),
        )
        conn.commit()
        # Owner decision R6: append keeps every version. The table this route
        # created has no PRIMARY KEY (a non-unique index on id instead), so the
        # changed key lands as its second version. Was: duplicate PK fails closed.
        dup, ddl_dup, summary_dup, _ = _run_inc_sqlite(
            src_path=src_path,
            dst_path=dst_path,
            src=src,
            dst=dst,
            sync_mode="incremental_append",
            job_id=f"inc-sqlite-ap-dup-{suffix}",
        )
        assert dup == 1, (dup, ddl_dup, summary_dup)
        dest = sqlite3.connect(dst_path)
        try:
            assert int(dest.execute(f'SELECT COUNT(*) FROM "{dst}"').fetchone()[0]) == 4
        finally:
            dest.close()
        # The watermark advances to the new version (cursor 2025-03-02 20:00:00, tie-break key 1).
        assert get_watermark(str(summary2.get("cursor_key") or "")) == _bookmark("2025-03-02 20:00:00", 1)
        _assert_version_and_key_index("sqlite", dst_path, dst)
    finally:
        conn.close()


@pytest.mark.skipif(not _pg_up(), reason="PostgreSQL not on 5432")
def test_sqlite_pg_date_incremental_deduped_copy_delta_and_watermark(tmp_path):
    """SQLite DATE ISO calendar-day → PG DATE upsert. Later day 2 → dest COUNT 4."""
    psycopg2 = pytest.importorskip("psycopg2")
    suffix = uuid.uuid4().hex[:8]
    src_path = tmp_path / f"inc_sqlite_pg_date_{suffix}.db"
    src = "inc_src"
    dst = f"inc_spg_date_{suffix}"
    d1 = "2026-03-01"
    d2 = "2026-03-02"
    d3 = "2026-03-03"
    conn = sqlite3.connect(src_path)
    pg = psycopg2.connect(
        host="127.0.0.1", port=5432, dbname="dataflow", user="dataflow", password="dataflow"
    )
    pg.autocommit = True
    try:
        conn.execute(
            f'CREATE TABLE "{src}" ('
            "id INTEGER PRIMARY KEY, "
            "name TEXT NOT NULL, "
            "updated_at DATE NOT NULL)"
        )
        conn.execute(
            f'INSERT INTO "{src}" (id, name, updated_at) VALUES '
            "(1, 'one', ?), (2, 'two', ?), (3, 'three', ?)",
            (d1, d1, d2),
        )
        conn.commit()
        first, ddl1, summary1, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            sync_mode="incremental_deduped",
            job_id=f"inc-sqlite-pg-date-a-{suffix}",
            cursor_type="DATE",
        )
        assert first == 3, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        assert str(summary1.get("sync_mode")) == "incremental_deduped"
        wm1 = str(summary1.get("watermark") or summary1.get("incremental_watermark") or "")
        assert wm1
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            assert int(cur.fetchone()[0]) == 3
            cur.execute(f'SELECT updated_at FROM "{dst}" WHERE id = 1')
            assert cur.fetchone()[0] == date(2026, 3, 1)
            cur.execute(f'SELECT name FROM "{dst}" WHERE id = 1')
            assert cur.fetchone()[0] == "one"
        conn.execute(
            f'UPDATE "{src}" SET name = ?, updated_at = ? WHERE id = 1',
            ("ONE", d3),
        )
        conn.execute(
            f'INSERT INTO "{src}" (id, name, updated_at) VALUES (4, ?, ?)',
            ("four", d3),
        )
        conn.commit()
        second, ddl2, summary2, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            sync_mode="incremental_deduped",
            job_id=f"inc-sqlite-pg-date-b-{suffix}",
            cursor_type="DATE",
        )
        # >= seeds re-read the boundary row; it merges back by key, so 3
        # staged rows cover the 2 genuinely new ones (at-least-once).
        assert second == 3, (second, ddl2, summary2)
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            dest_count = int(cur.fetchone()[0])
            cur.execute(f'SELECT name FROM "{dst}" WHERE id = 1')
            name = cur.fetchone()[0]
            cur.execute(f'SELECT updated_at FROM "{dst}" WHERE id = 1')
            clock = cur.fetchone()[0]
            cur.execute(
                "SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = 'public' AND table_name = %s",
                (f"_df_stg_{dst}",),
            )
            staging_left = cur.fetchone()
        assert dest_count == 4
        assert name == "ONE"
        assert clock == date(2026, 3, 3)
        assert staging_left is None
        stored = get_watermark(str(summary2.get("cursor_key") or ""))
        assert stored
        assert stored != wm1
        assert "2026-03-03" in stored
        assert "T" not in stored.split("\x1f")[0]
        third, ddl3, summary3, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            sync_mode="incremental_deduped",
            job_id=f"inc-sqlite-pg-date-c-{suffix}",
            cursor_type="DATE",
        )
        # Run 3 re-reads the 2 boundary rows at the max watermark (>= seed);
        # they merge back by key as no-ops — nothing new is written.
        assert third == 2, (third, ddl3, summary3)
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            assert int(cur.fetchone()[0]) == 4
        assert get_watermark(str(summary2.get("cursor_key") or "")) == stored
    finally:
        conn.close()
        with pg.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{dst}"')
        pg.close()


@pytest.mark.skipif(not _mysql_up(), reason="MySQL not on 3306")
def test_sqlite_mysql_date_incremental_append_copy_delta_and_watermark(tmp_path):
    """SQLite DATE ISO calendar-day → MySQL DATE append. Later day 1 → dest COUNT 3.

    Owner decision R6: append keeps every version. The changed key lands as a
    second version (was: duplicate PK fails closed); the created table has no
    PRIMARY KEY, only a non-unique index on id.
    """
    pymysql = pytest.importorskip("pymysql")
    suffix = uuid.uuid4().hex[:8]
    src_path = tmp_path / f"inc_sqlite_mysql_date_{suffix}.db"
    src = "inc_src"
    dst = f"inc_smy_date_{suffix}"
    d1 = "2026-04-01"
    d2 = "2026-04-02"
    conn = sqlite3.connect(src_path)
    my = pymysql.connect(
        host="127.0.0.1",
        port=3306,
        user="dataflow",
        password="dataflow",
        database="dataflow",
        autocommit=True,
    )
    try:
        conn.execute(
            f'CREATE TABLE "{src}" ('
            "id INTEGER PRIMARY KEY, "
            "name TEXT NOT NULL, "
            "updated_at DATE NOT NULL)"
        )
        conn.execute(
            f'INSERT INTO "{src}" (id, name, updated_at) VALUES '
            "(1, 'a', ?), (2, 'b', ?)",
            (d1, d1),
        )
        conn.commit()
        first, ddl1, summary1, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_append",
            job_id=f"inc-sqlite-mysql-date-a-{suffix}",
            cursor_type="DATE",
        )
        assert first == 2, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        assert "incremental_append" in str(summary1.get("load_method") or "")
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            assert int(cur.fetchone()[0]) == 2
            cur.execute(f"SELECT updated_at FROM `{dst}` WHERE id = 1")
            assert cur.fetchone()[0] == date(2026, 4, 1)
        conn.execute(
            f'INSERT INTO "{src}" (id, name, updated_at) VALUES (3, ?, ?)',
            ("c", d2),
        )
        conn.commit()
        second, ddl2, summary2, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_append",
            job_id=f"inc-sqlite-mysql-date-b-{suffix}",
            cursor_type="DATE",
        )
        assert second == 1, (second, ddl2, summary2)
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            dest_count = int(cur.fetchone()[0])
            cur.execute(f"SELECT name FROM `{dst}` ORDER BY id")
            names = [r[0] for r in cur.fetchall()]
            cur.execute(f"SELECT updated_at FROM `{dst}` WHERE id = 3")
            clock = cur.fetchone()[0]
            cur.execute(
                "SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = DATABASE() AND table_name = %s",
                (f"_df_stg_{dst}",),
            )
            staging_left = cur.fetchone()
        assert dest_count == 3
        assert names == ["a", "b", "c"]
        assert clock == date(2026, 4, 2)
        assert staging_left is None
        stored = get_watermark(str(summary2.get("cursor_key") or ""))
        assert stored
        assert "2026-04-02" in stored
        assert "T" not in stored.split("\x1f")[0]
        third, ddl3, summary3, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_append",
            job_id=f"inc-sqlite-mysql-date-c-{suffix}",
            cursor_type="DATE",
        )
        assert third == 0, (third, ddl3, summary3)
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            assert int(cur.fetchone()[0]) == 3
        conn.execute(
            f'UPDATE "{src}" SET updated_at = ? WHERE id = 1',
            ("2026-04-03",),
        )
        conn.commit()
        # Owner decision R6: append keeps every version. The table this route
        # created has no PRIMARY KEY (a non-unique index on id instead), so the
        # changed key lands as its second version. Was: duplicate PK fails closed.
        dup, ddl_dup, summary_dup, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_append",
            job_id=f"inc-sqlite-mysql-date-dup-{suffix}",
            cursor_type="DATE",
        )
        assert dup == 1, (dup, ddl_dup, summary_dup)
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            assert int(cur.fetchone()[0]) == 4
        # The watermark advances to the new version (cursor 2026-04-03, tie-break key 1).
        assert get_watermark(str(summary2.get("cursor_key") or "")) == _bookmark("2026-04-03", 1)
        _assert_version_and_key_index("mysql", my, dst)
    finally:
        conn.close()
        with my.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{dst}`")
        my.close()


@pytest.mark.skipif(not _pg_up(), reason="PostgreSQL not on 5432")
def test_sqlite_pg_date_incremental_append_copy_delta_and_watermark(tmp_path):
    """SQLite DATE ISO calendar-day → PG DATE append. Later day 1 → dest COUNT 3.

    Owner decision R6: append keeps every version. The changed key lands as a
    second version (was: duplicate PK fails closed); the created table has no
    PRIMARY KEY, only a non-unique index on id.
    """
    psycopg2 = pytest.importorskip("psycopg2")
    suffix = uuid.uuid4().hex[:8]
    src_path = tmp_path / f"inc_sqlite_pg_date_ap_{suffix}.db"
    src = "inc_src"
    dst = f"inc_spg_date_ap_{suffix}"
    d1 = "2026-05-01"
    d2 = "2026-05-02"
    conn = sqlite3.connect(src_path)
    pg = psycopg2.connect(
        host="127.0.0.1", port=5432, dbname="dataflow", user="dataflow", password="dataflow"
    )
    pg.autocommit = True
    try:
        conn.execute(
            f'CREATE TABLE "{src}" ('
            "id INTEGER PRIMARY KEY, "
            "name TEXT NOT NULL, "
            "updated_at DATE NOT NULL)"
        )
        conn.execute(
            f'INSERT INTO "{src}" (id, name, updated_at) VALUES '
            "(1, 'a', ?), (2, 'b', ?)",
            (d1, d1),
        )
        conn.commit()
        first, ddl1, summary1, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            sync_mode="incremental_append",
            job_id=f"inc-sqlite-pg-date-ap-a-{suffix}",
            cursor_type="DATE",
        )
        assert first == 2, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        assert "incremental_append" in str(summary1.get("load_method") or "")
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            assert int(cur.fetchone()[0]) == 2
            cur.execute(f'SELECT updated_at FROM "{dst}" WHERE id = 1')
            assert cur.fetchone()[0] == date(2026, 5, 1)
        conn.execute(
            f'INSERT INTO "{src}" (id, name, updated_at) VALUES (3, ?, ?)',
            ("c", d2),
        )
        conn.commit()
        second, ddl2, summary2, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            sync_mode="incremental_append",
            job_id=f"inc-sqlite-pg-date-ap-b-{suffix}",
            cursor_type="DATE",
        )
        assert second == 1, (second, ddl2, summary2)
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            dest_count = int(cur.fetchone()[0])
            cur.execute(f'SELECT name FROM "{dst}" ORDER BY id')
            names = [r[0] for r in cur.fetchall()]
            cur.execute(f'SELECT updated_at FROM "{dst}" WHERE id = 3')
            clock = cur.fetchone()[0]
            cur.execute(
                "SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = 'public' AND table_name = %s",
                (f"_df_stg_{dst}",),
            )
            staging_left = cur.fetchone()
        assert dest_count == 3
        assert names == ["a", "b", "c"]
        assert clock == date(2026, 5, 2)
        assert staging_left is None
        stored = get_watermark(str(summary2.get("cursor_key") or ""))
        assert stored
        assert "2026-05-02" in stored
        assert "T" not in stored.split("\x1f")[0]
        third, ddl3, summary3, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            sync_mode="incremental_append",
            job_id=f"inc-sqlite-pg-date-ap-c-{suffix}",
            cursor_type="DATE",
        )
        assert third == 0, (third, ddl3, summary3)
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            assert int(cur.fetchone()[0]) == 3
        conn.execute(
            f'UPDATE "{src}" SET updated_at = ? WHERE id = 1',
            ("2026-05-03",),
        )
        conn.commit()
        # Owner decision R6: append keeps every version. The table this route
        # created has no PRIMARY KEY (a non-unique index on id instead), so the
        # changed key lands as its second version. Was: duplicate PK fails closed.
        dup, ddl_dup, summary_dup, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            sync_mode="incremental_append",
            job_id=f"inc-sqlite-pg-date-ap-dup-{suffix}",
            cursor_type="DATE",
        )
        assert dup == 1, (dup, ddl_dup, summary_dup)
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            assert int(cur.fetchone()[0]) == 4
        # The watermark advances to the new version (cursor 2026-05-03, tie-break key 1).
        assert get_watermark(str(summary2.get("cursor_key") or "")) == _bookmark("2026-05-03", 1)
        _assert_version_and_key_index("postgresql", pg, dst)
    finally:
        conn.close()
        with pg.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{dst}"')
        pg.close()


@pytest.mark.skipif(not _mysql_up(), reason="MySQL not on 3306")
def test_sqlite_mysql_date_incremental_deduped_copy_delta_and_watermark(tmp_path):
    """SQLite DATE ISO calendar-day → MySQL DATE upsert. Later day 2 → dest COUNT 4."""
    pymysql = pytest.importorskip("pymysql")
    suffix = uuid.uuid4().hex[:8]
    src_path = tmp_path / f"inc_sqlite_mysql_date_dd_{suffix}.db"
    src = "inc_src"
    dst = f"inc_smy_date_dd_{suffix}"
    d1 = "2026-06-01"
    d2 = "2026-06-02"
    d3 = "2026-06-03"
    conn = sqlite3.connect(src_path)
    my = pymysql.connect(
        host="127.0.0.1",
        port=3306,
        user="dataflow",
        password="dataflow",
        database="dataflow",
        autocommit=True,
    )
    try:
        conn.execute(
            f'CREATE TABLE "{src}" ('
            "id INTEGER PRIMARY KEY, "
            "name TEXT NOT NULL, "
            "updated_at DATE NOT NULL)"
        )
        conn.execute(
            f'INSERT INTO "{src}" (id, name, updated_at) VALUES '
            "(1, 'one', ?), (2, 'two', ?), (3, 'three', ?)",
            (d1, d1, d2),
        )
        conn.commit()
        first, ddl1, summary1, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_deduped",
            job_id=f"inc-sqlite-mysql-date-dd-a-{suffix}",
            cursor_type="DATE",
        )
        assert first == 3, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        assert str(summary1.get("sync_mode")) == "incremental_deduped"
        wm1 = str(summary1.get("watermark") or summary1.get("incremental_watermark") or "")
        assert wm1
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            assert int(cur.fetchone()[0]) == 3
            cur.execute(f"SELECT updated_at FROM `{dst}` WHERE id = 1")
            assert cur.fetchone()[0] == date(2026, 6, 1)
            cur.execute(f"SELECT name FROM `{dst}` WHERE id = 1")
            assert cur.fetchone()[0] == "one"
        conn.execute(
            f'UPDATE "{src}" SET name = ?, updated_at = ? WHERE id = 1',
            ("ONE", d3),
        )
        conn.execute(
            f'INSERT INTO "{src}" (id, name, updated_at) VALUES (4, ?, ?)',
            ("four", d3),
        )
        conn.commit()
        second, ddl2, summary2, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_deduped",
            job_id=f"inc-sqlite-mysql-date-dd-b-{suffix}",
            cursor_type="DATE",
        )
        assert second == 3, (second, ddl2, summary2)
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            dest_count = int(cur.fetchone()[0])
            cur.execute(f"SELECT name FROM `{dst}` WHERE id = 1")
            name = cur.fetchone()[0]
            cur.execute(f"SELECT updated_at FROM `{dst}` WHERE id = 1")
            clock = cur.fetchone()[0]
            cur.execute(
                "SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = DATABASE() AND table_name = %s",
                (f"_df_stg_{dst}",),
            )
            staging_left = cur.fetchone()
        assert dest_count == 4
        assert name == "ONE"
        assert clock == date(2026, 6, 3)
        assert staging_left is None
        stored = get_watermark(str(summary2.get("cursor_key") or ""))
        assert stored
        assert stored != wm1
        assert "2026-06-03" in stored
        assert "T" not in stored.split("\x1f")[0]
        third, ddl3, summary3, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_deduped",
            job_id=f"inc-sqlite-mysql-date-dd-c-{suffix}",
            cursor_type="DATE",
        )
        assert third == 2, (third, ddl3, summary3)
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            assert int(cur.fetchone()[0]) == 4
        assert get_watermark(str(summary2.get("cursor_key") or "")) == stored
    finally:
        conn.close()
        with my.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{dst}`")
        my.close()


@pytest.mark.skipif(not _pg_up(), reason="PostgreSQL not on 5432")
def test_sqlite_pg_integer_incremental_append_copy_nine_then_ten(tmp_path):
    """INTEGER cursor must compare numerically: watermark 9 then version 10.

    Owner decision R6: append keeps every version. The changed key lands as a
    second version (was: duplicate PK fails closed); the created table has no
    PRIMARY KEY, only a non-unique index on id.
    """
    psycopg2 = pytest.importorskip("psycopg2")
    suffix = uuid.uuid4().hex[:8]
    src_path = tmp_path / f"inc_sqlite_pg_int_{suffix}.db"
    src = "inc_src"
    dst = f"inc_spg_int_{suffix}"
    conn = sqlite3.connect(src_path)
    pg = psycopg2.connect(
        host="127.0.0.1", port=5432, dbname="dataflow", user="dataflow", password="dataflow"
    )
    pg.autocommit = True
    try:
        conn.execute(
            f'CREATE TABLE "{src}" ('
            "id INTEGER PRIMARY KEY, "
            "name TEXT NOT NULL, "
            "version INTEGER NOT NULL)"
        )
        conn.execute(
            f'INSERT INTO "{src}" (id, name, version) VALUES '
            "(1, 'a', 8), (2, 'b', 9)"
        )
        conn.commit()
        first, ddl1, summary1, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            sync_mode="incremental_append",
            job_id=f"inc-sqlite-pg-int-a-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        assert first == 2, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        assert "incremental_append" in str(summary1.get("load_method") or "")
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            assert int(cur.fetchone()[0]) == 2
            cur.execute(f'SELECT version FROM "{dst}" WHERE id = 2')
            assert int(cur.fetchone()[0]) == 9
        conn.execute(
            f'INSERT INTO "{src}" (id, name, version) VALUES (3, ?, ?)',
            ("c", 10),
        )
        conn.commit()
        second, ddl2, summary2, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            sync_mode="incremental_append",
            job_id=f"inc-sqlite-pg-int-b-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        assert second == 1, (second, ddl2, summary2)
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            dest_count = int(cur.fetchone()[0])
            cur.execute(f'SELECT name FROM "{dst}" ORDER BY id')
            names = [r[0] for r in cur.fetchall()]
            cur.execute(f'SELECT version FROM "{dst}" WHERE id = 3')
            ver = int(cur.fetchone()[0])
        assert dest_count == 3
        assert names == ["a", "b", "c"]
        assert ver == 10
        stored = str(summary2.get("watermark") or "")
        assert stored
        assert stored.split("\x1f")[0] == "10"
        third, ddl3, summary3, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            sync_mode="incremental_append",
            job_id=f"inc-sqlite-pg-int-c-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        assert third == 0, (third, ddl3, summary3)
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            assert int(cur.fetchone()[0]) == 3
        conn.execute(f'UPDATE "{src}" SET version = 11 WHERE id = 1')
        conn.commit()
        # Owner decision R6: append keeps every version. The table this route
        # created has no PRIMARY KEY (a non-unique index on id instead), so the
        # changed key lands as its second version. Was: duplicate PK fails closed.
        dup, ddl_dup, summary_dup, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            sync_mode="incremental_append",
            job_id=f"inc-sqlite-pg-int-dup-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        assert dup == 1, (dup, ddl_dup, summary_dup)
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            assert int(cur.fetchone()[0]) == 4
        # The watermark advances to the new version (cursor 11, tie-break key 1).
        assert get_watermark(str(summary2.get("cursor_key") or "")) == _bookmark("11", 1)
        _assert_version_and_key_index("postgresql", pg, dst)
    finally:
        conn.close()
        with pg.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{dst}"')
        pg.close()


@pytest.mark.skipif(not _mysql_up(), reason="MySQL not on 3306")
def test_sqlite_mysql_integer_incremental_deduped_copy_nine_then_ten(tmp_path):
    """INTEGER cursor upsert: watermark 9 then versions 10 must not skip."""
    pymysql = pytest.importorskip("pymysql")
    suffix = uuid.uuid4().hex[:8]
    src_path = tmp_path / f"inc_sqlite_mysql_int_{suffix}.db"
    src = "inc_src"
    dst = f"inc_smy_int_{suffix}"
    conn = sqlite3.connect(src_path)
    my = pymysql.connect(
        host="127.0.0.1",
        port=3306,
        user="dataflow",
        password="dataflow",
        database="dataflow",
        autocommit=True,
    )
    try:
        conn.execute(
            f'CREATE TABLE "{src}" ('
            "id INTEGER PRIMARY KEY, "
            "name TEXT NOT NULL, "
            "version INTEGER NOT NULL)"
        )
        conn.execute(
            f'INSERT INTO "{src}" (id, name, version) VALUES '
            "(1, 'one', 8), (2, 'two', 8), (3, 'three', 9)"
        )
        conn.commit()
        first, ddl1, summary1, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_deduped",
            job_id=f"inc-sqlite-mysql-int-a-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        assert first == 3, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        assert "incremental_deduped" in str(summary1.get("load_method") or "")
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            assert int(cur.fetchone()[0]) == 3
        conn.execute(
            f'UPDATE "{src}" SET name = ?, version = ? WHERE id = 1',
            ("ONE", 10),
        )
        conn.execute(
            f'INSERT INTO "{src}" (id, name, version) VALUES (4, ?, ?)',
            ("four", 10),
        )
        conn.commit()
        second, ddl2, summary2, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_deduped",
            job_id=f"inc-sqlite-mysql-int-b-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        assert second == 3, (second, ddl2, summary2)
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            dest_count = int(cur.fetchone()[0])
            cur.execute(f"SELECT name FROM `{dst}` WHERE id = 1")
            name = cur.fetchone()[0]
            cur.execute(f"SELECT version FROM `{dst}` WHERE id = 4")
            ver = int(cur.fetchone()[0])
            cur.execute(
                "SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = DATABASE() AND table_name = %s",
                (f"_df_stg_{dst}",),
            )
            staging_left = cur.fetchone()
        assert dest_count == 4
        assert name == "ONE"
        assert ver == 10
        assert staging_left is None
        stored = str(summary2.get("watermark") or "")
        assert stored
        assert stored.split("\x1f")[0] == "10"
        third, ddl3, summary3, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_deduped",
            job_id=f"inc-sqlite-mysql-int-c-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        assert third == 2, (third, ddl3, summary3)
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            assert int(cur.fetchone()[0]) == 4
        assert get_watermark(str(summary2.get("cursor_key") or "")) == stored
    finally:
        conn.close()
        with my.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{dst}`")
        my.close()


def test_sqlite_sqlite_integer_incremental_append_copy_nine_then_ten(tmp_path):
    """SQLite INTEGER affinity: quoted watermark '9' must still select version 10."""
    suffix = uuid.uuid4().hex[:8]
    src_path = tmp_path / f"inc_ssi_{suffix}.db"
    dst_path = tmp_path / f"inc_sdi_{suffix}.db"
    src = "inc_src"
    dst = "inc_dst"
    conn = sqlite3.connect(src_path)
    try:
        conn.execute(
            f'CREATE TABLE "{src}" ('
            "id INTEGER PRIMARY KEY, "
            "name TEXT NOT NULL, "
            "version INTEGER NOT NULL)"
        )
        conn.execute(
            f'INSERT INTO "{src}" (id, name, version) VALUES '
            "(1, 'a', 8), (2, 'b', 9)"
        )
        conn.commit()
        first, ddl1, summary1, _ = _run_inc_sqlite(
            src_path=src_path,
            dst_path=dst_path,
            src=src,
            dst=dst,
            sync_mode="incremental_append",
            job_id=f"inc-sqlite-int-a-{suffix}",
            cursor_field="version",
            cursor_type="INTEGER",
        )
        assert first == 2, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        dest = sqlite3.connect(dst_path)
        try:
            n = int(dest.execute(f'SELECT COUNT(*) FROM "{dst}"').fetchone()[0])
        finally:
            dest.close()
        assert n == 2
        conn.execute(
            f'INSERT INTO "{src}" (id, name, version) VALUES (3, ?, ?)',
            ("c", 10),
        )
        conn.commit()
        second, ddl2, summary2, _ = _run_inc_sqlite(
            src_path=src_path,
            dst_path=dst_path,
            src=src,
            dst=dst,
            sync_mode="incremental_append",
            job_id=f"inc-sqlite-int-b-{suffix}",
            cursor_field="version",
            cursor_type="INTEGER",
        )
        assert second == 1, (second, ddl2, summary2)
        dest = sqlite3.connect(dst_path)
        try:
            dest_count = int(dest.execute(f'SELECT COUNT(*) FROM "{dst}"').fetchone()[0])
            names = [
                r[0]
                for r in dest.execute(f'SELECT name FROM "{dst}" ORDER BY id').fetchall()
            ]
            ver = int(
                dest.execute(f'SELECT version FROM "{dst}" WHERE id = 3').fetchone()[0]
            )
        finally:
            dest.close()
        assert dest_count == 3
        assert names == ["a", "b", "c"]
        assert ver == 10
        stored = str(summary2.get("watermark") or "")
        assert stored
        assert stored.split("\x1f")[0] == "10"
        third, _ddl3, summary3, _ = _run_inc_sqlite(
            src_path=src_path,
            dst_path=dst_path,
            src=src,
            dst=dst,
            sync_mode="incremental_append",
            job_id=f"inc-sqlite-int-c-{suffix}",
            cursor_field="version",
            cursor_type="INTEGER",
        )
        assert third == 0
        assert summary3.get("source_row_count") == 0
        dest = sqlite3.connect(dst_path)
        try:
            assert int(dest.execute(f'SELECT COUNT(*) FROM "{dst}"').fetchone()[0]) == 3
        finally:
            dest.close()
        assert get_watermark(str(summary2.get("cursor_key") or "")) == stored
    finally:
        conn.close()


@pytest.mark.skipif(not _pg_up(), reason="PostgreSQL not on 5432")
def test_sqlite_pg_integer_incremental_deduped_copy_nine_then_ten(tmp_path):
    """INTEGER cursor upsert into PG: watermark 9 then versions 10."""
    psycopg2 = pytest.importorskip("psycopg2")
    suffix = uuid.uuid4().hex[:8]
    src_path = tmp_path / f"inc_sqlite_pg_int_dd_{suffix}.db"
    src = "inc_src"
    dst = f"inc_spg_intdd_{suffix}"
    conn = sqlite3.connect(src_path)
    pg = psycopg2.connect(
        host="127.0.0.1", port=5432, dbname="dataflow", user="dataflow", password="dataflow"
    )
    pg.autocommit = True
    try:
        conn.execute(
            f'CREATE TABLE "{src}" ('
            "id INTEGER PRIMARY KEY, "
            "name TEXT NOT NULL, "
            "version INTEGER NOT NULL)"
        )
        conn.execute(
            f'INSERT INTO "{src}" (id, name, version) VALUES '
            "(1, 'one', 8), (2, 'two', 8), (3, 'three', 9)"
        )
        conn.commit()
        first, ddl1, summary1, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            sync_mode="incremental_deduped",
            job_id=f"inc-sqlite-pg-intdd-a-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        assert first == 3, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        assert "incremental_deduped" in str(summary1.get("load_method") or "")
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            assert int(cur.fetchone()[0]) == 3
        conn.execute(
            f'UPDATE "{src}" SET name = ?, version = ? WHERE id = 1',
            ("ONE", 10),
        )
        conn.execute(
            f'INSERT INTO "{src}" (id, name, version) VALUES (4, ?, ?)',
            ("four", 10),
        )
        conn.commit()
        second, ddl2, summary2, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            sync_mode="incremental_deduped",
            job_id=f"inc-sqlite-pg-intdd-b-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        # >= seeds re-read the boundary row; it merges back by key, so 3
        # staged rows cover the 2 genuinely new ones (at-least-once).
        assert second == 3, (second, ddl2, summary2)
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            dest_count = int(cur.fetchone()[0])
            cur.execute(f'SELECT name FROM "{dst}" WHERE id = 1')
            name = cur.fetchone()[0]
            cur.execute(f'SELECT version FROM "{dst}" WHERE id = 4')
            ver = int(cur.fetchone()[0])
        assert dest_count == 4
        assert name == "ONE"
        assert ver == 10
        stored = str(summary2.get("watermark") or "")
        assert stored
        assert stored.split("\x1f")[0] == "10"
        third, ddl3, summary3, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            sync_mode="incremental_deduped",
            job_id=f"inc-sqlite-pg-intdd-c-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        # Run 3 re-reads the 2 boundary rows at the max watermark (>= seed);
        # they merge back by key as no-ops — nothing new is written.
        assert third == 2, (third, ddl3, summary3)
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            assert int(cur.fetchone()[0]) == 4
        assert get_watermark(str(summary2.get("cursor_key") or "")) == stored
    finally:
        conn.close()
        with pg.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{dst}"')
        pg.close()


@pytest.mark.skipif(not _mysql_up(), reason="MySQL not on 3306")
def test_sqlite_mysql_integer_incremental_append_copy_nine_then_ten(tmp_path):
    """INTEGER cursor append into MySQL: watermark 9 then version 10.

    Owner decision R6: append keeps every version. The changed key lands as a
    second version (was: duplicate PK fails closed); the created table has no
    PRIMARY KEY, only a non-unique index on id.
    """
    pymysql = pytest.importorskip("pymysql")
    suffix = uuid.uuid4().hex[:8]
    src_path = tmp_path / f"inc_sqlite_mysql_int_ap_{suffix}.db"
    src = "inc_src"
    dst = f"inc_smy_intap_{suffix}"
    conn = sqlite3.connect(src_path)
    my = pymysql.connect(
        host="127.0.0.1",
        port=3306,
        user="dataflow",
        password="dataflow",
        database="dataflow",
        autocommit=True,
    )
    try:
        conn.execute(
            f'CREATE TABLE "{src}" ('
            "id INTEGER PRIMARY KEY, "
            "name TEXT NOT NULL, "
            "version INTEGER NOT NULL)"
        )
        conn.execute(
            f'INSERT INTO "{src}" (id, name, version) VALUES '
            "(1, 'a', 8), (2, 'b', 9)"
        )
        conn.commit()
        first, ddl1, summary1, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_append",
            job_id=f"inc-sqlite-mysql-intap-a-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        assert first == 2, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        assert "incremental_append" in str(summary1.get("load_method") or "")
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            assert int(cur.fetchone()[0]) == 2
        conn.execute(
            f'INSERT INTO "{src}" (id, name, version) VALUES (3, ?, ?)',
            ("c", 10),
        )
        conn.commit()
        second, ddl2, summary2, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_append",
            job_id=f"inc-sqlite-mysql-intap-b-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        assert second == 1, (second, ddl2, summary2)
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            dest_count = int(cur.fetchone()[0])
            cur.execute(f"SELECT version FROM `{dst}` WHERE id = 3")
            ver = int(cur.fetchone()[0])
        assert dest_count == 3
        assert ver == 10
        stored = str(summary2.get("watermark") or "")
        assert stored
        assert stored.split("\x1f")[0] == "10"
        third, ddl3, summary3, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_append",
            job_id=f"inc-sqlite-mysql-intap-c-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        assert third == 0, (third, ddl3, summary3)
        conn.execute(f'UPDATE "{src}" SET version = 11 WHERE id = 1')
        conn.commit()
        # Owner decision R6: append keeps every version. The table this route
        # created has no PRIMARY KEY (a non-unique index on id instead), so the
        # changed key lands as its second version. Was: duplicate PK fails closed.
        dup, ddl_dup, summary_dup, _ = _run_inc_from_sqlite(
            src_path=src_path,
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_append",
            job_id=f"inc-sqlite-mysql-intap-dup-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        assert dup == 1, (dup, ddl_dup, summary_dup)
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            assert int(cur.fetchone()[0]) == 4
        # The watermark advances to the new version (cursor 11, tie-break key 1).
        assert get_watermark(str(summary2.get("cursor_key") or "")) == _bookmark("11", 1)
        _assert_version_and_key_index("mysql", my, dst)
    finally:
        conn.close()
        with my.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{dst}`")
        my.close()


def test_sqlite_sqlite_integer_incremental_deduped_copy_nine_then_ten(tmp_path):
    """SQLite INTEGER upsert: watermark 9 then versions 10."""
    suffix = uuid.uuid4().hex[:8]
    src_path = tmp_path / f"inc_ssidd_{suffix}.db"
    dst_path = tmp_path / f"inc_sdidd_{suffix}.db"
    src = "inc_src"
    dst = "inc_dst"
    conn = sqlite3.connect(src_path)
    try:
        conn.execute(
            f'CREATE TABLE "{src}" ('
            "id INTEGER PRIMARY KEY, "
            "name TEXT NOT NULL, "
            "version INTEGER NOT NULL)"
        )
        conn.execute(
            f'INSERT INTO "{src}" (id, name, version) VALUES '
            "(1, 'one', 8), (2, 'two', 8), (3, 'three', 9)"
        )
        conn.commit()
        first, ddl1, summary1, _ = _run_inc_sqlite(
            src_path=src_path,
            dst_path=dst_path,
            src=src,
            dst=dst,
            sync_mode="incremental_deduped",
            job_id=f"inc-sqlite-intdd-a-{suffix}",
            cursor_field="version",
            cursor_type="INTEGER",
        )
        assert first == 3, (first, ddl1, summary1)
        # M3: keyed incremental declines the COPY fast path so
        # Gate-8 can independently re-read the bounded window on the row path.
        assert summary1.get("copy_fast_path") == "declined"
        dest = sqlite3.connect(dst_path)
        try:
            n = int(dest.execute(f'SELECT COUNT(*) FROM "{dst}"').fetchone()[0])
        finally:
            dest.close()
        assert n == 3
        conn.execute(
            f'UPDATE "{src}" SET name = ?, version = ? WHERE id = 1',
            ("ONE", 10),
        )
        conn.execute(
            f'INSERT INTO "{src}" (id, name, version) VALUES (4, ?, ?)',
            ("four", 10),
        )
        conn.commit()
        second, ddl2, summary2, _ = _run_inc_sqlite(
            src_path=src_path,
            dst_path=dst_path,
            src=src,
            dst=dst,
            sync_mode="incremental_deduped",
            job_id=f"inc-sqlite-intdd-b-{suffix}",
            cursor_field="version",
            cursor_type="INTEGER",
        )
        # The keyed resume seeks strictly after the committed (cursor, pk)
        # bookmark: the v9 boundary row was committed by key in run 1, so only
        # the two v10 rows are read and upserted.
        assert second == 2, (second, ddl2, summary2)
        dest = sqlite3.connect(dst_path)
        try:
            dest_count = int(dest.execute(f'SELECT COUNT(*) FROM "{dst}"').fetchone()[0])
            name = dest.execute(f'SELECT name FROM "{dst}" WHERE id = 1').fetchone()[0]
            ver = int(
                dest.execute(f'SELECT version FROM "{dst}" WHERE id = 4').fetchone()[0]
            )
        finally:
            dest.close()
        assert dest_count == 4
        assert name == "ONE"
        assert ver == 10
        stored = str(summary2.get("watermark") or "")
        assert stored
        assert stored.split("\x1f")[0] == "10"
        third, _ddl3, summary3, _ = _run_inc_sqlite(
            src_path=src_path,
            dst_path=dst_path,
            src=src,
            dst=dst,
            sync_mode="incremental_deduped",
            job_id=f"inc-sqlite-intdd-c-{suffix}",
            cursor_field="version",
            cursor_type="INTEGER",
        )
        # Strict keyset resume: the v10 tie group sits at/under the bookmark,
        # so this poll is a no-op.
        assert third == 0
        dest = sqlite3.connect(dst_path)
        try:
            assert int(dest.execute(f'SELECT COUNT(*) FROM "{dst}"').fetchone()[0]) == 4
        finally:
            dest.close()
        assert summary3.get("watermark") in (None, stored)
    finally:
        conn.close()


@pytest.mark.skipif(not _pg_mysql_up(), reason="PostgreSQL/MySQL not on 5432/3306")
def test_pg_mysql_integer_incremental_append_copy_nine_then_ten():
    """PG INTEGER → MySQL: watermark 9 then version 10 (numeric, not lex)."""
    psycopg2 = pytest.importorskip("psycopg2")
    pymysql = pytest.importorskip("pymysql")
    suffix = uuid.uuid4().hex[:8]
    src = f"inc_pgint_{suffix}"
    dst = f"inc_myint_{suffix}"
    pg = psycopg2.connect(
        host="127.0.0.1", port=5432, dbname="dataflow", user="dataflow", password="dataflow"
    )
    pg.autocommit = True
    my = pymysql.connect(
        host="127.0.0.1",
        port=3306,
        user="dataflow",
        password="dataflow",
        database="dataflow",
        autocommit=True,
    )
    try:
        with pg.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{src}"')
            cur.execute(
                f'CREATE TABLE "{src}" ('
                "id integer PRIMARY KEY, "
                "name varchar(64) NOT NULL, "
                "version integer NOT NULL)"
            )
            cur.execute(
                f'INSERT INTO "{src}" (id, name, version) VALUES '
                "(1, 'a', 8), (2, 'b', 9)"
            )
        first, ddl1, summary1, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_append",
            job_id=f"inc-pg-mysql-int-a-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        assert first == 2, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            assert int(cur.fetchone()[0]) == 2
        with pg.cursor() as cur:
            cur.execute(
                f'INSERT INTO "{src}" (id, name, version) VALUES (3, %s, %s)',
                ("c", 10),
            )
        second, ddl2, summary2, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_append",
            job_id=f"inc-pg-mysql-int-b-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        assert second == 1, (second, ddl2, summary2)
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            dest_count = int(cur.fetchone()[0])
            cur.execute(f"SELECT version FROM `{dst}` WHERE id = 3")
            ver = int(cur.fetchone()[0])
        assert dest_count == 3
        assert ver == 10
        stored = str(summary2.get("watermark") or "")
        assert stored
        assert stored.split("\x1f")[0] == "10"
        third, _ddl3, summary3, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_append",
            job_id=f"inc-pg-mysql-int-c-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        assert third == 0
        assert summary3.get("source_row_count") == 0
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            assert int(cur.fetchone()[0]) == 3
    finally:
        with pg.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{src}"')
        with my.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{dst}`")
        pg.close()
        my.close()


@pytest.mark.skipif(not _pg_mysql_up(), reason="PostgreSQL/MySQL not on 5432/3306")
def test_mysql_pg_integer_incremental_deduped_copy_nine_then_ten():
    """MySQL INTEGER → PG upsert: watermark 9 then versions 10."""
    psycopg2 = pytest.importorskip("psycopg2")
    pymysql = pytest.importorskip("pymysql")
    suffix = uuid.uuid4().hex[:8]
    src = f"inc_myints_{suffix}"
    dst = f"inc_pgintd_{suffix}"
    pg = psycopg2.connect(
        host="127.0.0.1", port=5432, dbname="dataflow", user="dataflow", password="dataflow"
    )
    pg.autocommit = True
    my = pymysql.connect(
        host="127.0.0.1",
        port=3306,
        user="dataflow",
        password="dataflow",
        database="dataflow",
        autocommit=True,
    )
    try:
        with my.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{src}`")
            cur.execute(
                f"CREATE TABLE `{src}` ("
                "id INT PRIMARY KEY, "
                "name VARCHAR(64) NOT NULL, "
                "version INT NOT NULL)"
            )
            cur.execute(
                f"INSERT INTO `{src}` (id, name, version) VALUES "
                "(%s, %s, %s), (%s, %s, %s), (%s, %s, %s)",
                (1, "one", 8, 2, "two", 8, 3, "three", 9),
            )
        first, ddl1, summary1, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=False,
            src_mysql=True,
            sync_mode="incremental_deduped",
            job_id=f"inc-mysql-pg-int-a-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        assert first == 3, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        assert "incremental_deduped" in str(summary1.get("load_method") or "")
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            assert int(cur.fetchone()[0]) == 3
        with my.cursor() as cur:
            cur.execute(
                f"UPDATE `{src}` SET name = 'ONE', version = %s WHERE id = 1",
                (10,),
            )
            cur.execute(
                f"INSERT INTO `{src}` (id, name, version) VALUES (4, %s, %s)",
                ("four", 10),
            )
        second, ddl2, summary2, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=False,
            src_mysql=True,
            sync_mode="incremental_deduped",
            job_id=f"inc-mysql-pg-int-b-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        assert second == 3, (second, ddl2, summary2)
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            dest_count = int(cur.fetchone()[0])
            cur.execute(f'SELECT name FROM "{dst}" WHERE id = 1')
            name = cur.fetchone()[0]
            cur.execute(f'SELECT version FROM "{dst}" WHERE id = 4')
            ver = int(cur.fetchone()[0])
        assert dest_count == 4
        assert name == "ONE"
        assert ver == 10
        stored = str(summary2.get("watermark") or "")
        assert stored
        assert stored.split("\x1f")[0] == "10"
        third, _ddl3, summary3, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=False,
            src_mysql=True,
            sync_mode="incremental_deduped",
            job_id=f"inc-mysql-pg-int-c-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        assert third == 2
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            assert int(cur.fetchone()[0]) == 4
        assert get_watermark(str(summary2.get("cursor_key") or "")) == stored
    finally:
        with my.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{src}`")
        with pg.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{dst}"')
        my.close()
        pg.close()


@pytest.mark.skipif(not _pg_mysql_up(), reason="PostgreSQL/MySQL not on 5432/3306")
def test_pg_mysql_integer_incremental_deduped_copy_nine_then_ten():
    """PG INTEGER → MySQL upsert complementary: watermark 9 then versions 10."""
    psycopg2 = pytest.importorskip("psycopg2")
    pymysql = pytest.importorskip("pymysql")
    suffix = uuid.uuid4().hex[:8]
    src = f"inc_pgint_dd_{suffix}"
    dst = f"inc_myint_dd_{suffix}"
    pg = psycopg2.connect(
        host="127.0.0.1", port=5432, dbname="dataflow", user="dataflow", password="dataflow"
    )
    pg.autocommit = True
    my = pymysql.connect(
        host="127.0.0.1",
        port=3306,
        user="dataflow",
        password="dataflow",
        database="dataflow",
        autocommit=True,
    )
    try:
        with pg.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{src}"')
            cur.execute(
                f'CREATE TABLE "{src}" ('
                "id integer PRIMARY KEY, "
                "name varchar(64) NOT NULL, "
                "version integer NOT NULL)"
            )
            cur.execute(
                f'INSERT INTO "{src}" (id, name, version) VALUES '
                "(1, 'one', 8), (2, 'two', 8), (3, 'three', 9)"
            )
        first, ddl1, summary1, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_deduped",
            job_id=f"inc-pg-mysql-intdd-a-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        assert first == 3, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            assert int(cur.fetchone()[0]) == 3
        with pg.cursor() as cur:
            cur.execute(
                f"UPDATE \"{src}\" SET name = 'ONE', version = %s WHERE id = 1",
                (10,),
            )
            cur.execute(
                f'INSERT INTO "{src}" (id, name, version) VALUES (4, %s, %s)',
                ("four", 10),
            )
        second, ddl2, summary2, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_deduped",
            job_id=f"inc-pg-mysql-intdd-b-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        assert second == 3, (second, ddl2, summary2)
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            dest_count = int(cur.fetchone()[0])
            cur.execute(f"SELECT name FROM `{dst}` WHERE id = 1")
            name = cur.fetchone()[0]
            cur.execute(f"SELECT version FROM `{dst}` WHERE id = 4")
            ver = int(cur.fetchone()[0])
        assert dest_count == 4
        assert name == "ONE"
        assert ver == 10
        stored = str(summary2.get("watermark") or "")
        assert stored
        assert stored.split("\x1f")[0] == "10"
        third, _ddl3, summary3, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=True,
            sync_mode="incremental_deduped",
            job_id=f"inc-pg-mysql-intdd-c-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        assert third == 2
        with my.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            assert int(cur.fetchone()[0]) == 4
        assert get_watermark(str(summary2.get("cursor_key") or "")) == stored
    finally:
        with pg.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{src}"')
        with my.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{dst}`")
        pg.close()
        my.close()


@pytest.mark.skipif(not _pg_mysql_up(), reason="PostgreSQL/MySQL not on 5432/3306")
def test_mysql_pg_integer_incremental_append_copy_nine_then_ten():
    """MySQL INTEGER → PG append complementary: watermark 9 then version 10.

    Owner decision R6: append keeps every version. The changed key lands as a
    second version (was: duplicate PK fails closed); the created table has no
    PRIMARY KEY, only a non-unique index on id.
    """
    psycopg2 = pytest.importorskip("psycopg2")
    pymysql = pytest.importorskip("pymysql")
    suffix = uuid.uuid4().hex[:8]
    src = f"inc_myint_ap_{suffix}"
    dst = f"inc_pgint_ap_{suffix}"
    pg = psycopg2.connect(
        host="127.0.0.1", port=5432, dbname="dataflow", user="dataflow", password="dataflow"
    )
    pg.autocommit = True
    my = pymysql.connect(
        host="127.0.0.1",
        port=3306,
        user="dataflow",
        password="dataflow",
        database="dataflow",
        autocommit=True,
    )
    try:
        with my.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{src}`")
            cur.execute(
                f"CREATE TABLE `{src}` ("
                "id INT PRIMARY KEY, "
                "name VARCHAR(64) NOT NULL, "
                "version INT NOT NULL)"
            )
            cur.execute(
                f"INSERT INTO `{src}` (id, name, version) VALUES "
                "(%s, %s, %s), (%s, %s, %s)",
                (1, "a", 8, 2, "b", 9),
            )
        first, ddl1, summary1, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=False,
            src_mysql=True,
            sync_mode="incremental_append",
            job_id=f"inc-mysql-pg-intap-a-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        assert first == 2, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            assert int(cur.fetchone()[0]) == 2
        with my.cursor() as cur:
            cur.execute(
                f"INSERT INTO `{src}` (id, name, version) VALUES (3, %s, %s)",
                ("c", 10),
            )
        second, ddl2, summary2, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=False,
            src_mysql=True,
            sync_mode="incremental_append",
            job_id=f"inc-mysql-pg-intap-b-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        assert second == 1, (second, ddl2, summary2)
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            dest_count = int(cur.fetchone()[0])
            cur.execute(f'SELECT version FROM "{dst}" WHERE id = 3')
            ver = int(cur.fetchone()[0])
        assert dest_count == 3
        assert ver == 10
        stored = str(summary2.get("watermark") or "")
        assert stored
        assert stored.split("\x1f")[0] == "10"
        third, _ddl3, summary3, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=False,
            src_mysql=True,
            sync_mode="incremental_append",
            job_id=f"inc-mysql-pg-intap-c-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        assert third == 0
        with my.cursor() as cur:
            cur.execute(f"UPDATE `{src}` SET version = 11 WHERE id = 1")
        # Owner decision R6: append keeps every version. The table this route
        # created has no PRIMARY KEY (a non-unique index on id instead), so the
        # changed key lands as its second version. Was: duplicate PK fails closed.
        dup, ddl_dup, summary_dup, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=False,
            src_mysql=True,
            sync_mode="incremental_append",
            job_id=f"inc-mysql-pg-intap-dup-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        assert dup == 1, (dup, ddl_dup, summary_dup)
        with pg.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            assert int(cur.fetchone()[0]) == 4
        # The watermark advances to the new version (cursor 11, tie-break key 1).
        assert get_watermark(str(summary2.get("cursor_key") or "")) == _bookmark("11", 1)
        _assert_version_and_key_index("postgresql", pg, dst)
    finally:
        with my.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{src}`")
        with pg.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{dst}"')
        my.close()
        pg.close()


@pytest.mark.skipif(not _pg_up(), reason="PostgreSQL not on 5432")
def test_pg_pg_integer_incremental_append_copy_nine_then_ten():
    """PG→PG INTEGER cursor: watermark 9 then version 10."""
    psycopg2 = pytest.importorskip("psycopg2")
    suffix = uuid.uuid4().hex[:8]
    src = f"inc_pgpg_ints_{suffix}"
    dst = f"inc_pgpg_intd_{suffix}"
    conn = psycopg2.connect(
        host="127.0.0.1", port=5432, dbname="dataflow", user="dataflow", password="dataflow"
    )
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{src}", "{dst}"')
            cur.execute(
                f'CREATE TABLE "{src}" ('
                "id integer PRIMARY KEY, "
                "name varchar(64) NOT NULL, "
                "version integer NOT NULL)"
            )
            cur.execute(
                f'INSERT INTO "{src}" (id, name, version) VALUES '
                "(1, 'a', 8), (2, 'b', 9)"
            )
        first, ddl1, summary1, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=False,
            sync_mode="incremental_append",
            job_id=f"inc-pg-pg-int-a-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        assert first == 2, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        with conn.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            assert int(cur.fetchone()[0]) == 2
            cur.execute(
                f'INSERT INTO "{src}" (id, name, version) VALUES (3, %s, %s)',
                ("c", 10),
            )
        second, ddl2, summary2, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=False,
            sync_mode="incremental_append",
            job_id=f"inc-pg-pg-int-b-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        assert second == 1, (second, ddl2, summary2)
        with conn.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            dest_count = int(cur.fetchone()[0])
            cur.execute(f'SELECT version FROM "{dst}" WHERE id = 3')
            ver = int(cur.fetchone()[0])
        assert dest_count == 3
        assert ver == 10
        stored = str(summary2.get("watermark") or "")
        assert stored
        assert stored.split("\x1f")[0] == "10"
        third, _ddl3, summary3, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=False,
            sync_mode="incremental_append",
            job_id=f"inc-pg-pg-int-c-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        assert third == 0
        with conn.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{dst}"')
            assert int(cur.fetchone()[0]) == 3
    finally:
        with conn.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{src}", "{dst}"')
        conn.close()


@pytest.mark.skipif(not _mysql_up(), reason="MySQL not on 3306")
def test_mysql_mysql_integer_incremental_deduped_copy_nine_then_ten():
    """MySQL→MySQL INTEGER upsert: watermark 9 then versions 10."""
    pymysql = pytest.importorskip("pymysql")
    suffix = uuid.uuid4().hex[:8]
    src = f"inc_mm_ints_{suffix}"
    dst = f"inc_mm_intd_{suffix}"
    conn = pymysql.connect(
        host="127.0.0.1",
        port=3306,
        user="dataflow",
        password="dataflow",
        database="dataflow",
        autocommit=True,
    )
    try:
        with conn.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{src}`, `{dst}`")
            cur.execute(
                f"CREATE TABLE `{src}` ("
                "id INT PRIMARY KEY, "
                "name VARCHAR(64) NOT NULL, "
                "version INT NOT NULL)"
            )
            cur.execute(
                f"INSERT INTO `{src}` (id, name, version) VALUES "
                "(%s, %s, %s), (%s, %s, %s), (%s, %s, %s)",
                (1, "one", 8, 2, "two", 8, 3, "three", 9),
            )
        first, ddl1, summary1, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=True,
            src_mysql=True,
            sync_mode="incremental_deduped",
            job_id=f"inc-mysql-mysql-int-a-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        assert first == 3, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            assert int(cur.fetchone()[0]) == 3
            cur.execute(
                f"UPDATE `{src}` SET name = 'ONE', version = %s WHERE id = 1",
                (10,),
            )
            cur.execute(
                f"INSERT INTO `{src}` (id, name, version) VALUES (4, %s, %s)",
                ("four", 10),
            )
        second, ddl2, summary2, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=True,
            src_mysql=True,
            sync_mode="incremental_deduped",
            job_id=f"inc-mysql-mysql-int-b-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        assert second == 3, (second, ddl2, summary2)
        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            dest_count = int(cur.fetchone()[0])
            cur.execute(f"SELECT name FROM `{dst}` WHERE id = 1")
            name = cur.fetchone()[0]
            cur.execute(f"SELECT version FROM `{dst}` WHERE id = 4")
            ver = int(cur.fetchone()[0])
        assert dest_count == 4
        assert name == "ONE"
        assert ver == 10
        stored = str(summary2.get("watermark") or "")
        assert stored
        assert stored.split("\x1f")[0] == "10"
        third, _ddl3, summary3, _ = _run_inc(
            src=src,
            dst=dst,
            dest_mysql=True,
            src_mysql=True,
            sync_mode="incremental_deduped",
            job_id=f"inc-mysql-mysql-int-c-{suffix}",
            cursor_type="INTEGER",
            cursor_field="version",
        )
        assert third == 2
        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{dst}`")
            assert int(cur.fetchone()[0]) == 4
        assert get_watermark(str(summary2.get("cursor_key") or "")) == stored
    finally:
        with conn.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{src}`, `{dst}`")
        conn.close()


@pytest.mark.skipif(not _pg_up(), reason="PostgreSQL not on 5432")
def test_pg_sqlite_integer_incremental_append_copy_nine_then_ten(tmp_path):
    """PG INTEGER → SQLite: TIMESTAMP is COPY-unsafe; INTEGER is the monotonic cursor."""
    psycopg2 = pytest.importorskip("psycopg2")
    suffix = uuid.uuid4().hex[:8]
    src = f"inc_pgsql_int_{suffix}"
    dst = "inc_dst"
    dst_path = tmp_path / f"inc_pg_sqlite_int_{suffix}.db"
    conn = psycopg2.connect(
        host="127.0.0.1", port=5432, dbname="dataflow", user="dataflow", password="dataflow"
    )
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{src}"')
            cur.execute(
                f'CREATE TABLE "{src}" ('
                "id integer PRIMARY KEY, "
                "name varchar(64) NOT NULL, "
                "version integer NOT NULL)"
            )
            cur.execute(
                f'INSERT INTO "{src}" (id, name, version) VALUES '
                "(1, 'a', 8), (2, 'b', 9)"
            )
        first, ddl1, summary1, _ = _run_inc_into_sqlite(
            src=src,
            dst_path=dst_path,
            dst=dst,
            src_mysql=False,
            cursor_type="INTEGER",
            cursor_field="version",
            sync_mode="incremental_append",
            job_id=f"inc-pg-sqlite-int-a-{suffix}",
        )
        assert first == 2, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        dest = sqlite3.connect(dst_path)
        try:
            n = int(dest.execute(f'SELECT COUNT(*) FROM "{dst}"').fetchone()[0])
            ver9 = int(dest.execute(f'SELECT version FROM "{dst}" WHERE id = 2').fetchone()[0])
        finally:
            dest.close()
        assert n == 2
        assert ver9 == 9
        with conn.cursor() as cur:
            cur.execute(
                f'INSERT INTO "{src}" (id, name, version) VALUES (3, %s, %s)',
                ("c", 10),
            )
        second, ddl2, summary2, _ = _run_inc_into_sqlite(
            src=src,
            dst_path=dst_path,
            dst=dst,
            src_mysql=False,
            cursor_type="INTEGER",
            cursor_field="version",
            sync_mode="incremental_append",
            job_id=f"inc-pg-sqlite-int-b-{suffix}",
        )
        assert second == 1, (second, ddl2, summary2)
        dest = sqlite3.connect(dst_path)
        try:
            dest_count = int(dest.execute(f'SELECT COUNT(*) FROM "{dst}"').fetchone()[0])
            ver = int(dest.execute(f'SELECT version FROM "{dst}" WHERE id = 3').fetchone()[0])
        finally:
            dest.close()
        assert dest_count == 3
        assert ver == 10
        stored = str(summary2.get("watermark") or "")
        assert stored
        assert stored.split("\x1f")[0] == "10"
        third, _ddl3, summary3, _ = _run_inc_into_sqlite(
            src=src,
            dst_path=dst_path,
            dst=dst,
            src_mysql=False,
            cursor_type="INTEGER",
            cursor_field="version",
            sync_mode="incremental_append",
            job_id=f"inc-pg-sqlite-int-c-{suffix}",
        )
        assert third == 0
        dest = sqlite3.connect(dst_path)
        try:
            assert int(dest.execute(f'SELECT COUNT(*) FROM "{dst}"').fetchone()[0]) == 3
        finally:
            dest.close()
    finally:
        with conn.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{src}"')
        conn.close()


@pytest.mark.skipif(not _mysql_up(), reason="MySQL not on 3306")
def test_mysql_sqlite_integer_incremental_deduped_copy_nine_then_ten(tmp_path):
    """MySQL INTEGER → SQLite upsert: TIMESTAMP is COPY-unsafe; INTEGER cursor 9 then 10."""
    pymysql = pytest.importorskip("pymysql")
    suffix = uuid.uuid4().hex[:8]
    src = f"inc_msql_int_{suffix}"
    dst = "inc_dst"
    dst_path = tmp_path / f"inc_mysql_sqlite_int_{suffix}.db"
    my = pymysql.connect(
        host="127.0.0.1",
        port=3306,
        user="dataflow",
        password="dataflow",
        database="dataflow",
        autocommit=True,
    )
    try:
        with my.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{src}`")
            cur.execute(
                f"CREATE TABLE `{src}` ("
                "id INT PRIMARY KEY, "
                "name VARCHAR(64) NOT NULL, "
                "version INT NOT NULL)"
            )
            cur.execute(
                f"INSERT INTO `{src}` (id, name, version) VALUES "
                "(%s, %s, %s), (%s, %s, %s), (%s, %s, %s)",
                (1, "one", 8, 2, "two", 8, 3, "three", 9),
            )
        first, ddl1, summary1, _ = _run_inc_into_sqlite(
            src=src,
            dst_path=dst_path,
            dst=dst,
            src_mysql=True,
            cursor_type="INTEGER",
            cursor_field="version",
            sync_mode="incremental_deduped",
            job_id=f"inc-mysql-sqlite-int-a-{suffix}",
        )
        assert first == 3, (first, ddl1, summary1)
        assert summary1.get("copy_fast_path") == "used"
        dest = sqlite3.connect(dst_path)
        try:
            n = int(dest.execute(f'SELECT COUNT(*) FROM "{dst}"').fetchone()[0])
        finally:
            dest.close()
        assert n == 3
        with my.cursor() as cur:
            cur.execute(
                f"UPDATE `{src}` SET name = 'ONE', version = %s WHERE id = 1",
                (10,),
            )
            cur.execute(
                f"INSERT INTO `{src}` (id, name, version) VALUES (4, %s, %s)",
                ("four", 10),
            )
        second, ddl2, summary2, _ = _run_inc_into_sqlite(
            src=src,
            dst_path=dst_path,
            dst=dst,
            src_mysql=True,
            cursor_type="INTEGER",
            cursor_field="version",
            sync_mode="incremental_deduped",
            job_id=f"inc-mysql-sqlite-int-b-{suffix}",
        )
        assert second == 3, (second, ddl2, summary2)
        dest = sqlite3.connect(dst_path)
        try:
            dest_count = int(dest.execute(f'SELECT COUNT(*) FROM "{dst}"').fetchone()[0])
            name = dest.execute(f'SELECT name FROM "{dst}" WHERE id = 1').fetchone()[0]
            ver = int(dest.execute(f'SELECT version FROM "{dst}" WHERE id = 4').fetchone()[0])
        finally:
            dest.close()
        assert dest_count == 4
        assert name == "ONE"
        assert ver == 10
        stored = str(summary2.get("watermark") or "")
        assert stored
        assert stored.split("\x1f")[0] == "10"
        third, _ddl3, summary3, _ = _run_inc_into_sqlite(
            src=src,
            dst_path=dst_path,
            dst=dst,
            src_mysql=True,
            cursor_type="INTEGER",
            cursor_field="version",
            sync_mode="incremental_deduped",
            job_id=f"inc-mysql-sqlite-int-c-{suffix}",
        )
        assert third == 2
        dest = sqlite3.connect(dst_path)
        try:
            assert int(dest.execute(f'SELECT COUNT(*) FROM "{dst}"').fetchone()[0]) == 4
        finally:
            dest.close()
        assert summary3.get("watermark") in (None, stored)
    finally:
        with my.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{src}`")
        my.close()


