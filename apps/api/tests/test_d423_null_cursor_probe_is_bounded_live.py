"""D423 — the NULL-cursor probe is bounded, index-friendly and honest (live PG + MariaDB).

QA: PostgreSQL-source incremental_append plans timed out at "counting NULL
values in cursor column updated_at". The probe was one
``COUNT(*) ... WHERE updated_at IS NULL`` with no budget of its own: a full
scan (5M rows, 510 MB, no index on the cursor: 0.30 s locally, seconds to
minutes on a loaded or remote server) that spent whatever the plan had left,
and on MariaDB nothing bounded the statement at all (``MAX_EXECUTION_TIME`` is
MySQL-only, so ``statement_budget`` sent a statement MariaDB refused).

Now: no catalog shortcut. A declared NOT NULL proves nothing: MariaDB's
``IS NULL`` matches zero dates in a ``NOT NULL DATETIME`` column (rows that
``ADD COLUMN ... NOT NULL`` gave an existing table), and a PostgreSQL
inheritance child may ``DROP NOT NULL`` under a parent that keeps it.
``SELECT 1 ... IS NULL LIMIT 1`` decides "none" (from an index when there is
one) and only a table that has a NULL is counted; the probe has its own step
budget enforced on the server (PostgreSQL ``statement_timeout``, MariaDB
``SET STATEMENT max_statement_time ... FOR SELECT``): ``NULL_CURSOR_STEP_SECONDS``
inside a tool call, a bounded larger share of what is left in the Execute
preflight. What it cannot measure in that budget is unmeasured, never 0: a
warning in lenient mode, a block in strict mode naming the step and advice that
fits the source (an index for a table, a base table for a view), and a
non-green job status when the run's own count is inexact. A NULL found whose
count did not finish is "at least 1"; a count that failed says why.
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

    def run(sql: str | list[str]) -> Any:
        conn = psycopg2.connect(host=c["host"], port=int(c["port"]), dbname=c["database"],
                                user=c["username"], password=c["password"])
        conn.autocommit = True
        try:
            with conn.cursor() as cur:
                for stmt in [sql] if isinstance(sql, str) else sql:
                    cur.execute(stmt)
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
    """MariaDB only: the zero-date leg, whose IS NULL behaviour was measured on MariaDB."""
    return _mysql_family(require_mariadb=True)


def _mysql_family(
    *, require_mariadb: bool = False
) -> tuple[dict[str, Any], Callable[[str], Any], Callable[[str], int]]:
    """A MySQL-family source: MySQL 8 in CI, MariaDB locally. The probe's bound
    is the server's own (MAX_EXECUTION_TIME on MySQL, max_statement_time on
    MariaDB), so both must pass the same legs."""
    from tests.helpers.live_env import mysql_creds, mysql_up

    if not mysql_up():
        pytest.skip("MariaDB/MySQL is not reachable")
    c = mysql_creds()
    import pymysql

    def run(sql: str | list[str]) -> Any:
        conn = pymysql.connect(host=c["host"], port=int(c["port"]), user=c["username"],
                               password=c["password"], database=c["database"], autocommit=True)
        try:
            with conn.cursor() as cur:
                for stmt in [sql] if isinstance(sql, str) else sql:
                    cur.execute(stmt)
                return cur.fetchall() if cur.description else None
        finally:
            conn.close()

    version = str(run("SELECT VERSION()")[0][0])
    if require_mariadb and "mariadb" not in version.lower():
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


_ENGINES = {"postgresql": _pg, "mysql": _mysql_family}
_TS = {"postgresql": "timestamp", "mysql": "DATETIME"}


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


def _gate(cfg: dict[str, Any], table: str, *, nullable: bool = True, mode: str = "strict"):
    from services.null_cursor_probe import build_cursor_value_gates

    class _Scope:
        cursor_column = "updated_at"

    return build_cursor_value_gates(
        read_scope=_Scope(), sync_mode="incremental_append", validation_mode=mode,
        column_nullability={"updated_at": nullable}, column_types={"updated_at": "TIMESTAMP"},
        source_connector_id="", source_config=dict(cfg), source_table=table,
    )


@pytest.fixture(params=["postgresql", "mysql"])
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


def _in_plan(fn: Callable[[], Any]) -> Any:
    """Run ``fn`` the way plan_transfer runs it: inside a tool call's deadline."""
    from src.ai.copilot.tool_deadline import run_with_deadline

    return run_with_deadline("plan_transfer", fn, lambda m: pytest.fail(m), seconds=60.0)


def _skipped_rows_stamp(cfg: dict[str, Any], table: str) -> dict[str, Any]:
    """What a run stamps on its job for this table (``stream._null_cursor_rows_skipped``)."""
    from services.null_cursor_probe import stamp_skipped_null_cursor_rows
    from src.transfer.stream import _null_cursor_rows_skipped

    summary: dict[str, Any] = {}
    stamp_skipped_null_cursor_rows(summary, _null_cursor_rows_skipped(dict(cfg), table, "updated_at"),
                                   "updated_at")
    return summary


def test_mariadb_zero_dates_in_a_not_null_cursor_are_null_cursor_rows():
    """``ADD COLUMN ... DATETIME NOT NULL`` under a non-strict sql_mode fills the
    existing rows with 0000-00-00: they match ``IS NULL`` and no ``> watermark``
    read ever returns them. The catalog says NOT NULL; the rows say otherwise."""
    cfg, run, _running = _maria()
    table = f"d423z_{uuid.uuid4().hex[:8]}"
    try:
        run(f"CREATE TABLE {table} (id int PRIMARY KEY, note varchar(20))")
        run(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        run(["SET SESSION sql_mode = ''", f"ALTER TABLE {table} ADD COLUMN updated_at DATETIME NOT NULL"])
        run(f"INSERT INTO {table} VALUES (4, 'd', '2026-01-01 00:00:00')")
        res = _probe(cfg, table)
        assert res.ran and res.null_count == 3 and res.exact, res  # head said 0
        gate, blockers = _gate(cfg, table, nullable=False)
        assert gate["status"] == "block" and gate["details"]["null_count"] == 3, gate
        assert blockers
        stamp = _skipped_rows_stamp(cfg, table)
        assert stamp.get("skipped_null_cursor_rows") == 3, stamp
        assert "null_cursor_unmeasured" not in stamp
    finally:
        run(f"DROP TABLE IF EXISTS {table}")


def test_postgresql_inheritance_child_rows_with_a_null_cursor_are_counted():
    """The parent declares NOT NULL; a legacy-inheritance child dropped it."""
    cfg, run, _running = _pg()
    tag = uuid.uuid4().hex[:8]
    parent, child = f"d423ip_{tag}", f"d423ic_{tag}"
    try:
        run([f"CREATE TABLE {parent} (id int, note text, updated_at timestamp NOT NULL)",
             f"CREATE TABLE {child} () INHERITS ({parent})",
             f"ALTER TABLE {child} ALTER COLUMN updated_at DROP NOT NULL",
             f"INSERT INTO {child} VALUES (1, 'a', NULL), (2, 'b', NULL)",
             f"INSERT INTO {parent} VALUES (3, 'c', timestamp '2026-01-01')"])
        res = _probe(cfg, parent)
        assert res.ran and res.null_count == 2 and res.exact, res
        gate, blockers = _gate(cfg, parent, nullable=False)
        assert gate["status"] == "block" and blockers, gate
        assert _skipped_rows_stamp(cfg, parent).get("skipped_null_cursor_rows") == 2
    finally:
        run(f"DROP TABLE IF EXISTS {child}")
        run(f"DROP TABLE IF EXISTS {parent}")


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


def test_a_plan_probe_that_cannot_finish_is_unmeasured_and_stopped_on_the_server(engine, monkeypatch):
    import services.null_cursor_probe as ncp

    kind, cfg, run, running, made = engine
    view = _slow_view(kind, run, made, first_null=False)
    monkeypatch.setattr(ncp, "NULL_CURSOR_STEP_SECONDS", _STEP, raising=False)
    started = time.monotonic()
    res = _in_plan(lambda: _probe(cfg, view))
    took = time.monotonic() - started
    # Never a silent pass (0): unmeasured, and said so.
    assert res.status == "timed_out" and not res.ran, res
    assert "unmeasured" in res.message and "not zero" in res.message
    assert took < _STEP + 6.0, took  # the full read takes _ROWS * 0.25 s = 10 s
    # The server stopped the statement at the budget: nothing keeps scanning.
    assert _wait_until_no_statement(running, view, within=3.0), f"{kind} probe still running"
    # Lenient: starts with a warning that says so.
    gate, blockers = _in_plan(lambda: _gate(cfg, view, mode="lenient"))
    assert gate["status"] == "warn" and blockers == [], gate
    assert "unmeasured" in gate["message"]


def test_strict_refuses_an_unmeasured_probe_and_names_the_step(monkeypatch):
    """AC-2: a refusal that names the slow step, with advice that fits a view."""
    import services.null_cursor_probe as ncp

    cfg, run, _running = _pg()
    made: list[str] = []
    try:
        view = _slow_view("postgresql", run, made, first_null=False)
        monkeypatch.setattr(ncp, "NULL_CURSOR_STEP_SECONDS", _STEP, raising=False)
        gate, blockers = _in_plan(lambda: _gate(cfg, view))
        assert gate["status"] == "block" and blockers, gate
        message = blockers[0]["message"]
        assert f"looking for a NULL in cursor column updated_at on source table {view}" in message
        assert "unmeasured" in message and f"({_STEP:g}s)" in message
        assert f"{view} is a view" in message and "indexed base table" in message
        assert "An index on" not in message  # a view cannot be indexed
    finally:
        for stmt in reversed(made):
            run(stmt)


def test_unmeasured_advice_for_a_table_is_an_index_on_its_cursor():
    from connectors.generic_sql import _engine
    from services.null_cursor_probe import _unmeasured_advice

    cfg, run, _running = _pg()
    made: list[str] = []
    try:
        table = _table(made)
        _seed("postgresql", run, table, not_null=False, nulls=0)
        advice = _unmeasured_advice(_engine(dict(cfg)), "public", table, "updated_at")
        assert advice.startswith(f"An index on {table}(updated_at)"), advice
        assert "lenient" in advice
    finally:
        for stmt in reversed(made):
            run(stmt)


def test_execute_preflight_gives_the_probe_room_the_plan_did_not_have(monkeypatch):
    """Under Execute's preflight deadline (no tool call) the same slow view is measured."""
    import services.null_cursor_probe as ncp
    from src.ai.copilot.tool_deadline import deadline_scope

    cfg, run, _running = _pg()
    made: list[str] = []
    try:
        view = _slow_view("postgresql", run, made, first_null=False)
        monkeypatch.setattr(ncp, "NULL_CURSOR_STEP_SECONDS", _STEP, raising=False)
        assert _in_plan(lambda: _probe(cfg, view)).status == "timed_out"
        with deadline_scope(60.0):
            assert ncp._probe_budget_seconds() == pytest.approx(30.0, abs=1.0)
            res = _probe(cfg, view)
        assert res.ran and res.null_count == 0 and res.exact, res
    finally:
        for stmt in reversed(made):
            run(stmt)


def test_a_null_found_whose_count_cannot_finish_is_at_least_one(monkeypatch):
    """PostgreSQL: row 1 is NULL and free; every other row is slow."""
    import services.null_cursor_probe as ncp

    cfg, run, running = _pg()
    made: list[str] = []
    try:
        view = _slow_view("postgresql", run, made, first_null=True)
        monkeypatch.setattr(ncp, "NULL_CURSOR_STEP_SECONDS", _STEP, raising=False)
        started = time.monotonic()
        res = _in_plan(lambda: _probe(cfg, view))
        took = time.monotonic() - started
        assert res.ran and res.null_count == 1 and res.exact is False, res
        assert "at least 1" in res.message and "step budget" in res.message
        assert took < _STEP + 6.0, took
        assert _wait_until_no_statement(running, view, within=3.0)
        gate, blockers = _in_plan(lambda: _gate(cfg, view))
        # A NULL exists: refusing under strict is true even with the count open.
        assert gate["status"] == "block" and blockers, gate
        assert gate["message"].startswith("At least 1 ")
        assert gate["details"]["null_count_exact"] is False
    finally:
        for stmt in reversed(made):
            run(stmt)


def test_a_count_that_fails_says_why_not_that_it_ran_out_of_time():
    """A NULL is found (row 1), then the count fails on row 5: not a budget."""
    cfg, run, _running = _pg()
    made: list[str] = []
    try:
        base = _table(made)
        _seed("postgresql", run, base, not_null=False, nulls=1)
        view = _table(made, view=True)
        run(f"CREATE VIEW {view} AS SELECT id, note, updated_at FROM (SELECT id, note, updated_at "
            f"FROM {base} WHERE CASE WHEN id = 1 THEN true ELSE 1 / (id - 5) > -100 END "
            "ORDER BY id OFFSET 0) s")
        res = _in_plan(lambda: _probe(cfg, view))
        assert res.ran and res.null_count == 1 and res.exact is False, res
        assert "the exact count failed" in res.message and "step budget" not in res.message, res
    finally:
        for stmt in reversed(made):
            run(stmt)


def test_an_unmeasured_count_reaches_the_job_status_as_not_green(monkeypatch):
    from services.null_cursor_probe import TIMED_OUT, NullCursorProbeResult, stamp_skipped_null_cursor_rows
    from src.transfer import engine_finish

    summary: dict[str, Any] = {}
    probe = NullCursorProbeResult(status=TIMED_OUT, message="the step ... did not finish", cursor_column="u")
    stamp_skipped_null_cursor_rows(summary, probe, "u")
    assert "skipped_null_cursor_rows" not in summary
    assert "not measured" in summary["null_cursor_unmeasured"]

    written: dict[str, Any] = {}

    class _Mongo:
        def update_job_status(self, job_id, status, **fields):
            written.update(status=status, **fields)
            return True

        def __getattr__(self, _name):
            return lambda *a, **k: None

    monkeypatch.setattr("services.reversibility_enforce.record_on_success", lambda *a, **k: None)
    monkeypatch.setattr("services.append_continuity.record_before_success_status", lambda *a, **k: None)
    engine_finish._write_success_status(_Mongo(), "job-d423", "completed",
                                        destination_summary=summary, records_processed=3)
    assert written["status"] == "completed_with_warnings", written
    assert "not measured" in written["message"]
