"""LOW-1 — the append INSERT with no stored mark is bound like every other statement.

``boundary_append_insert_stmt`` returned ``(sql, ())`` unbound when there was
no watermark. The callers run ``cursor.execute(*stmt)``: pymysql and psycopg2
interpolate any params tuple, empty or not, so a ``%`` in a column name raised
("not enough arguments for format string" / IndexError) on the first COPY
append. The no-mark branch now goes through ``bind_statement`` as the marked
branch, the replay prune and the tie group do. One leg per paramstyle: SQLite
(qmark, in memory), live MariaDB (pymysql) and live PostgreSQL (psycopg2).
"""

from __future__ import annotations

import sqlite3
import uuid

import pytest

from services.copy_incremental import boundary_append_insert_stmt, replay_prune_sql

COLS = ["id", "pct%", "pct%s", "a%%b"]
ROWS = [(1, "x", "y", "z"), (2, "p", "q", "r")]


def _quote(ch: str):
    return lambda name: f"{ch}{name.replace(ch, ch * 2)}{ch}"


def _stmts(dialect: str, dest: str, staging: str, q) -> list[tuple[str, tuple]]:
    """The append INSERT without a mark, and with one (the bound shape it now shares)."""
    common = dict(dialect=dialect, cursor_col="id", pk_col="id")
    return [
        boundary_append_insert_stmt(q(dest), q(staging), COLS, q, watermark=None, **common),
        boundary_append_insert_stmt(q(dest), q(staging), COLS, q, watermark="2", **common),
    ]


@pytest.mark.parametrize("dialect", ["mysql", "postgresql"])
def test_the_format_paramstyles_get_back_the_statement_they_were_meant_to_run(dialect):
    """``sql % params`` is what pymysql / psycopg2 run: it must be the statement itself."""
    q = _quote("`" if dialect == "mysql" else '"')
    sql, params = boundary_append_insert_stmt(
        q("d"), q("s"), COLS, q, dialect=dialect, cursor_col="id", watermark=None
    )
    assert params == ()
    expected = f"INSERT INTO {q('d')} ({', '.join(q(c) for c in COLS)}) SELECT {', '.join(q(c) for c in COLS)} FROM {q('s')}"
    assert sql % params == expected


def test_sqlite_runs_the_no_mark_insert_with_a_percent_column():
    conn = sqlite3.connect(":memory:")
    q = _quote('"')
    ddl = ", ".join(f"{q(c)} {'INTEGER' if c == 'id' else 'TEXT'}" for c in COLS)
    conn.execute(f"CREATE TABLE s ({ddl})")
    conn.execute(f"CREATE TABLE d ({ddl})")
    conn.executemany(f"INSERT INTO s VALUES ({', '.join('?' * len(COLS))})", ROWS)
    no_mark, at_mark = _stmts("sqlite", "d", "s", q)
    conn.execute(*no_mark)
    conn.execute("DELETE FROM s WHERE id = 1")
    conn.execute(*at_mark)  # the tie row (id 2) is held: nothing new
    assert sorted(conn.execute("SELECT * FROM d").fetchall()) == ROWS


def test_mariadb_runs_the_no_mark_insert_with_a_percent_column():
    from tests.helpers.live_env import mysql_creds, mysql_up

    if not mysql_up():
        pytest.skip("live MariaDB not available")
    import pymysql

    c = mysql_creds()
    conn = pymysql.connect(host=c["host"], port=int(c["port"]), user=c["username"], password=c["password"],
                           database=c["database"], autocommit=True)
    tag = uuid.uuid4().hex[:10]
    src, dst = f"low1_s_{tag}", f"low1_d_{tag}"
    q = _quote("`")
    ddl = ", ".join(f"{q(col)} {'INT PRIMARY KEY' if col == 'id' else 'VARCHAR(8)'}" for col in COLS)
    try:
        with conn.cursor() as cur:
            cur.execute(f"CREATE TABLE {q(src)} ({ddl})")
            cur.execute(f"CREATE TABLE {q(dst)} ({ddl})")
            cur.executemany(f"INSERT INTO {q(src)} VALUES ({', '.join(['%s'] * len(COLS))})", ROWS)
            no_mark, at_mark = _stmts("mysql", dst, src, q)
            cur.execute(*no_mark)
            cur.execute(f"DELETE FROM {q(src)} WHERE id = 1")
            cur.execute(*at_mark)
            cur.execute(f"SELECT * FROM {q(dst)} ORDER BY id")
            assert [tuple(r) for r in cur.fetchall()] == ROWS
    finally:
        with conn.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS {q(src)}")
            cur.execute(f"DROP TABLE IF EXISTS {q(dst)}")
        conn.close()


def test_postgresql_runs_the_no_mark_insert_with_a_percent_column():
    from tests.helpers.live_env import pg_creds, pg_up

    if not pg_up():
        pytest.skip("live PostgreSQL not available")
    import psycopg2

    c = pg_creds()
    conn = psycopg2.connect(host=c["host"], port=c["port"], dbname=c["database"], user=c["username"],
                            password=c["password"])
    conn.autocommit = True
    tag = uuid.uuid4().hex[:10]
    src, dst = f"low1_s_{tag}", f"low1_d_{tag}"
    q = _quote('"')
    ddl = ", ".join(f"{q(col)} {'INT PRIMARY KEY' if col == 'id' else 'TEXT'}" for col in COLS)
    try:
        with conn.cursor() as cur:
            cur.execute(f"CREATE TABLE public.{q(src)} ({ddl})")
            cur.execute(f"CREATE TABLE public.{q(dst)} ({ddl})")
            cur.executemany(f"INSERT INTO public.{q(src)} VALUES ({', '.join(['%s'] * len(COLS))})", ROWS)
            no_mark, at_mark = _stmts("postgresql", dst, src, q)
            cur.execute(*no_mark)
            cur.execute(f"DELETE FROM public.{q(src)} WHERE id = 1")
            cur.execute(*at_mark)
            # The replay prune on the same names binds too.
            count_stmt, _delete = replay_prune_sql(
                dialect="postgresql", dest_ref=q(dst), staging_ref=q(src), quote=q,
                cursor_col="pct%s", match_cols=["id"], through="zz",
            )
            cur.execute(*count_stmt)
            assert cur.fetchone()[0] == 1
            cur.execute(f"SELECT * FROM public.{q(dst)} ORDER BY id")
            assert [tuple(r) for r in cur.fetchall()] == ROWS
    finally:
        with conn.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS public.{q(src)}")
            cur.execute(f"DROP TABLE IF EXISTS public.{q(dst)}")
        conn.close()
