"""D423 — the NULL-cursor probe is bounded, index-friendly and honest (live PG + MariaDB).

QA: PostgreSQL-source incremental_append plans timed out at "counting NULL
values in cursor column updated_at". The probe was one
``COUNT(*) ... WHERE updated_at IS NULL`` with no budget of its own: a full
scan (5M rows, 510 MB, no index on the cursor: 0.30 s locally, seconds to
minutes on a loaded or remote server) that spent whatever the plan had left,
and on MariaDB nothing bounded the statement at all (``MAX_EXECUTION_TIME`` is
MySQL-only, so ``statement_budget`` sent a statement MariaDB refused).

Now: a column the catalog declares NOT NULL is proven without reading a row;
otherwise ``SELECT 1 ... IS NULL LIMIT 1`` decides "none" (from an index when
there is one) and only a table that has a NULL is counted; the probe has its
own step budget (``NULL_CURSOR_STEP_SECONDS``) enforced on the server
(PostgreSQL ``statement_timeout``, MariaDB ``max_statement_time``). What it
cannot prove in that budget is reported as unmeasured (a warn gate), never as
0 and never as a refusal; a NULL found whose count did not finish is "at
least 1" (a true refusal under strict).
"""

from __future__ import annotations

import contextlib
import threading
import time
import uuid
from typing import Any, Callable

import pytest
import sqlalchemy as sa

_SLOW_ROW_SECONDS = 0.25
_ROWS = 40  # a full read of a slow view takes 10 s
_STEP = 1.5  # the step budget under test (lowered from 10 s, never raised)


class _Statements:
    def __init__(self, marker: str) -> None:
        self.marker = marker.lower()
        self.seen: list[str] = []
        self._lock = threading.Lock()

    def _on(self, _conn, _cursor, statement, *_a, **_k) -> None:
        if self.marker in str(statement).lower():
            with self._lock:
                self.seen.append(" ".join(str(statement).split()))

    def __enter__(self) -> "_Statements":
        sa.event.listen(sa.engine.Engine, "before_cursor_execute", self._on)
        return self

    def __exit__(self, *_exc) -> None:
        sa.event.remove(sa.engine.Engine, "before_cursor_execute", self._on)

    @property
    def probes(self) -> list[str]:
        return [s for s in self.seen if "is null" in s.lower()]

    @property
    def counts(self) -> list[str]:
        return [s for s in self.probes if "count(" in s.lower()]


# --------------------------------------------------------------------------- #
# Engines
# --------------------------------------------------------------------------- #


def _pg() -> tuple[dict[str, Any], Callable[[str], Any], Callable[[str], int]]:
    from tests.helpers.live_env import pg_creds, pg_up

    if not pg_up():
        pytest.skip("PostgreSQL is not reachable")
    c = pg_creds()
    import psycopg2

    def run(sql: str) -> Any:
        conn = psycopg2.connect(host=c["host"], port=int(c["port"]), dbname=c["database"],
                                user=c["username"], password=c["password"])
        conn.autocommit = True
        try:
            with conn.cursor() as cur:
                cur.execute(sql)
                return cur.fetchall() if cur.description else None
        finally:
            conn.close()

    def running(marker: str) -> int:
        rows = run(
            "SELECT count(*) FROM pg_stat_activity WHERE state = 'active' "
            f"AND query ILIKE '%{marker}%' AND query NOT ILIKE '%pg_stat_activity%'"
        )
        return int(rows[0][0])

    cfg = {"type": "postgresql", "host": c["host"], "port": int(c["port"]), "database": c["database"],
           "username": c["username"], "password": c["password"], "schema": "public"}
    return cfg, run, running


def _maria() -> tuple[dict[str, Any], Callable[[str], Any], Callable[[str], int]]:
    from tests.helpers.live_env import mysql_creds, mysql_up

    if not mysql_up():
        pytest.skip("MariaDB/MySQL is not reachable")
    c = mysql_creds()
    import pymysql

    def run(sql: str) -> Any:
        conn = pymysql.connect(host=c["host"], port=int(c["port"]), user=c["username"],
                               password=c["password"], database=c["database"], autocommit=True)
        try:
            with conn.cursor() as cur:
                cur.execute(sql)
                return cur.fetchall() if cur.description else None
        finally:
            conn.close()

    version = str(run("SELECT VERSION()")[0][0])
    if "mariadb" not in version.lower():
        pytest.skip(f"not MariaDB ({version})")

    def running(marker: str) -> int:
        rows = run(
            "SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE COMMAND = 'Query' "
            f"AND INFO LIKE '%{marker}%' AND INFO NOT LIKE '%PROCESSLIST%'"
        )
        return int(rows[0][0])

    cfg = {"type": "mysql", "host": c["host"], "port": int(c["port"]), "database": c["database"],
           "username": c["username"], "password": c["password"], "ssl": False}
    return cfg, run, running


_ENGINES = {"postgresql": _pg, "mariadb": _maria}
_TS = {"postgresql": "timestamp", "mariadb": "DATETIME"}


def _seed(kind: str, run: Callable[[str], Any], table: str, *, not_null: bool, nulls: int) -> None:
    ts = _TS[kind]
    run(f"CREATE TABLE {table} (id int PRIMARY KEY, note varchar(20), "
        f"updated_at {ts}{' NOT NULL' if not_null else ''})")
    values = ", ".join(
        f"({i}, 'n{i}', {'NULL' if i <= nulls else repr(f'2026-01-01 00:00:{i % 60:02d}')})"
        for i in range(1, _ROWS + 1)
    )
    run(f"INSERT INTO {table} VALUES {values}")


def _probe(cfg: dict[str, Any], table: str):
    from services.null_cursor_probe import probe_null_cursor_count

    return probe_null_cursor_count(source_config=dict(cfg), source_table=table,
                                   cursor_column="updated_at")


def _gate(cfg: dict[str, Any], table: str, *, nullable: bool = True):
    from services.null_cursor_probe import build_cursor_value_gates

    class _Scope:
        cursor_column = "updated_at"

    return build_cursor_value_gates(
        read_scope=_Scope(), sync_mode="incremental_append", validation_mode="strict",
        column_nullability={"updated_at": nullable}, column_types={"updated_at": "TIMESTAMP"},
        source_connector_id="", source_config=dict(cfg), source_table=table,
    )


@pytest.fixture(params=["postgresql", "mariadb"])
def engine(request):
    cfg, run, running = _ENGINES[request.param]()
    made: list[str] = []
    yield request.param, cfg, run, running, made
    for stmt in reversed(made):
        with contextlib.suppress(Exception):  # best-effort scratch cleanup
            run(stmt)


def _table(made: list[str], *, view: bool = False) -> str:
    name = f"d423p_{uuid.uuid4().hex[:8]}"
    made.append(f"DROP {'VIEW' if view else 'TABLE'} IF EXISTS {name}")
    return name


# --------------------------------------------------------------------------- #
# Proofs that read no more than they must
# --------------------------------------------------------------------------- #


def test_a_declared_not_null_cursor_is_proven_without_reading_a_row(engine):
    kind, cfg, run, _running, made = engine
    table = _table(made)
    _seed(kind, run, table, not_null=True, nulls=0)
    _probe(cfg, table)  # warm the pool: only the probe's own statements count
    with _Statements(table) as seen:
        res = _probe(cfg, table)
    assert seen.probes == [], seen.seen  # before: a full COUNT(*) ... IS NULL
    assert res.ran and res.null_count == 0 and res.exact, res
    assert "declared NOT NULL" in res.message


def test_no_null_is_decided_by_one_limit_1_probe_not_a_count(engine):
    kind, cfg, run, _running, made = engine
    table = _table(made)
    _seed(kind, run, table, not_null=False, nulls=0)
    with _Statements(table) as seen:
        res = _probe(cfg, table)
    assert len(seen.probes) == 1 and seen.counts == [], seen.seen  # before: a COUNT
    assert "limit" in seen.probes[0].lower(), seen.probes
    assert res.ran and res.null_count == 0 and res.exact, res


def test_nulls_are_still_counted_exactly(engine):
    kind, cfg, run, _running, made = engine
    table = _table(made)
    _seed(kind, run, table, not_null=False, nulls=3)
    with _Statements(table) as seen:
        res = _probe(cfg, table)
    assert res.ran and res.null_count == 3 and res.exact, res
    assert len(seen.counts) == 1, seen.seen
    gate, blockers = _gate(cfg, table)
    assert gate["status"] == "block" and gate["details"]["null_count"] == 3
    assert gate["details"]["null_count_exact"] is True
    assert blockers


# --------------------------------------------------------------------------- #
# A probe that cannot finish in its budget
# --------------------------------------------------------------------------- #


def _slow_view(kind: str, run: Callable[[str], Any], made: list[str], *, first_null: bool) -> str:
    base = _table(made)
    _seed(kind, run, base, not_null=False, nulls=1 if first_null else 0)
    view = _table(made, view=True)  # dropped before its base table (reverse order)
    if kind == "postgresql":
        # OFFSET 0 keeps the probe's IS NULL filter out of the subquery, so
        # every row the probe reads pays the sleep (row 1 is free); the sleep
        # names the row, or it would be evaluated once for the whole query.
        run(
            f"CREATE VIEW {view} AS SELECT id, note, updated_at FROM ("
            f"SELECT id, note, updated_at FROM {base} WHERE CASE WHEN id = 1 THEN true "
            f"ELSE (SELECT true FROM pg_sleep({_SLOW_ROW_SECONDS} + id * 0)) END ORDER BY id OFFSET 0) s"
        )
    else:
        run(
            f"CREATE ALGORITHM=TEMPTABLE VIEW {view} AS SELECT id, note, updated_at FROM {base} "
            f"WHERE SLEEP({_SLOW_ROW_SECONDS} + id * 0) = 0"
        )
    return view


def _wait_until_no_statement(running: Callable[[str], int], marker: str, within: float) -> bool:
    ends = time.monotonic() + within
    while time.monotonic() < ends:
        if running(marker) == 0:
            return True
        time.sleep(0.2)
    return running(marker) == 0


def test_a_probe_that_cannot_finish_is_unmeasured_and_stopped_on_the_server(engine, monkeypatch):
    import services.null_cursor_probe as ncp
    from src.ai.copilot.tool_deadline import deadline_scope

    kind, cfg, run, running, made = engine
    view = _slow_view(kind, run, made, first_null=False)
    monkeypatch.setattr(ncp, "NULL_CURSOR_STEP_SECONDS", _STEP, raising=False)
    started = time.monotonic()
    with deadline_scope(60.0):
        res = _probe(cfg, view)
    took = time.monotonic() - started
    # Never a silent pass (0) and never a refusal: unmeasured, and said so.
    assert res.status == "timed_out" and not res.ran, res
    assert "unmeasured" in res.message and "not zero" in res.message
    assert took < _STEP + 4.0, took  # the full read takes _ROWS * 0.25 s = 10 s
    # The server stopped the statement at the budget: nothing keeps scanning.
    assert _wait_until_no_statement(running, view, within=3.0), f"{kind} probe still running"
    with deadline_scope(60.0):
        gate, blockers = _gate(cfg, view)
    assert gate["status"] == "warn" and blockers == [], gate
    assert "unmeasured" in gate["message"]


def test_a_null_found_whose_count_cannot_finish_is_at_least_one(monkeypatch):
    """PostgreSQL: row 1 is NULL and free; every other row is slow."""
    import services.null_cursor_probe as ncp
    from src.ai.copilot.tool_deadline import deadline_scope

    cfg, run, running = _pg()
    made: list[str] = []
    try:
        view = _slow_view("postgresql", run, made, first_null=True)
        monkeypatch.setattr(ncp, "NULL_CURSOR_STEP_SECONDS", _STEP, raising=False)
        started = time.monotonic()
        with deadline_scope(60.0):
            res = _probe(cfg, view)
        took = time.monotonic() - started
        assert res.ran and res.null_count == 1 and res.exact is False, res
        assert "at least 1" in res.message
        assert took < _STEP + 4.0, took
        assert _wait_until_no_statement(running, view, within=3.0)
        with deadline_scope(60.0):
            gate, blockers = _gate(cfg, view)
        # A NULL exists: refusing under strict is true even with the count open.
        assert gate["status"] == "block" and blockers, gate
        assert gate["message"].startswith("At least 1 ")
        assert gate["details"]["null_count_exact"] is False
    finally:
        for stmt in reversed(made):
            run(stmt)
