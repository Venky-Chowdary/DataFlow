"""D359 / D370 — the run after ``ADD COLUMN ... DEFAULT`` stays green, and so does the next.

QA S3z / S3zc (R77-R80, build 4871b969941b): PG -> SQL Server / Oracle
``incremental_append`` with ``propagate_columns`` and a recipe on ``name`` and
``note``. Runs 1-2 exact. The source then gains ``tier INT DEFAULT 1``; run 3
FAILED "Transform-applied proof failed ... step 1 (trim on 'name'), step 2
(case on 'name') did not apply as declared" while the box held exactly the
recipe output, and runs 4-5 were refused "the destination changed since the
last verified run" for run 3's own rows (D370). Reproduced here on PG -> PG.

Root cause (D359): run 3 re-reads the watermark's tie group (``cursor >=
watermark``). The boundary dedupe rightly drops the watermark row (key 31): run
2 already appended it. The transform proof still graded that row on both
sides: the source re-read now carries ``tier = 1`` from the DEFAULT, the stored
copy (written before the column existed) holds NULL, and key 31 is not in the
write's raw-pin ledger, so the destination copy counted as a foreign row and
every declared step was blamed. The proof now leaves out, on both sides, the
tie peers at the inclusive seed that this run did not write (and only those
keys). A key this run wrote is graded as before (AC-4).

Legs: SQLite (engine e2e, no services), live PostgreSQL, PG -> MariaDB.
"""

from __future__ import annotations

import os
import sqlite3
import uuid
from collections import Counter
from pathlib import Path
from typing import Any, Callable

import pytest

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")

import src.transfer.engine as engine_mod  # noqa: E402
from src.transfer.models import EndpointConfig  # noqa: E402
from tests.helpers.d359_ia_chain_scenario import request, ts  # noqa: E402

pytestmark = pytest.mark.timeout(900)


@pytest.fixture()
def store(tmp_path: Path, monkeypatch):
    from tests.test_property2_golden_path_never_blocked import _FakeMongo

    import services.sync_cursor as sc

    fake = _FakeMongo()
    monkeypatch.setattr(engine_mod, "get_mongodb_service", lambda: fake)
    monkeypatch.setattr(sc, "STORE_PATH", tmp_path / "sync_cursors.json")
    monkeypatch.setattr(sc, "_mongo_cursors", lambda: None)
    return fake


def _shaped(i: int, name: Any, note: Any, tier: Any) -> tuple:
    return (i, None if name is None else str(name).strip().lower(),
            None if note is None else str(note).upper(), tier)


def _run_chain(
    store: Any,
    *,
    src_exec: Callable[..., Any],
    src_endpoint: Callable[[str], Any],
    dest_endpoint: Callable[[str], Any],
    dest_rows: Callable[[str], list[tuple]],
    drop_dest: Callable[[str], None],
    cursor_type: str,
    before_run3: Callable[[str], None] | None = None,
) -> list[Any]:
    """QA S3z: 30 rows; run 2 edits and inserts; ADD COLUMN DEFAULT; run 3; idle run 4.

    ``dest_rows(table)`` returns ``(id, name, note, tier)`` tuples.
    """
    from src.transfer.engine import UniversalTransferEngine

    src, dst = f"d359a_{uuid.uuid4().hex[:8]}", f"d359ad_{uuid.uuid4().hex[:8]}"
    model: Counter = Counter()
    results: list[Any] = []

    def _run(n: int) -> Any:
        job_id = f"d359a{n}" + uuid.uuid4().hex[:12]
        store.update_job_status(job_id, "pending", transfer_request={})
        out = UniversalTransferEngine().execute_tracked(
            request(src_endpoint(src), dest_endpoint(dst), src), job_id
        )
        results.append(out)
        return out

    def _check(n: int, result: Any) -> None:
        assert result.success, f"run {n} failed: {result.error}"
        got = Counter(tuple(r) for r in dest_rows(dst))
        assert got == model, (
            f"run {n}: destination differs from the model; missing "
            f"{sorted((model - got).items(), key=str)}, extra {sorted((got - model).items(), key=str)}"
        )

    try:
        src_exec(
            f"CREATE TABLE {src} (id INT PRIMARY KEY, name VARCHAR(40), note VARCHAR(40), "
            f"updated_at {cursor_type} NOT NULL)"
        )
        for i in range(1, 31):
            src_exec(f"INSERT INTO {src} (id, name, note, updated_at) VALUES (%s, %s, %s, %s)",
                     (i, f"  Name{i} ", f"note {i}", ts(i)))
            model[_shaped(i, f"  Name{i} ", f"note {i}", None)] += 1
        _check(1, _run(1))

        src_exec(f"UPDATE {src} SET name = %s, updated_at = %s WHERE id = 3", ("  EDIT3 ", ts(3, 11)))
        # The latest cursor: run 2's watermark row, which run 3 re-reads.
        src_exec(f"INSERT INTO {src} (id, name, note, updated_at) VALUES (%s, %s, %s, %s)",
                 (31, " New31 ", "n31", ts(31, 11)))
        model[_shaped(3, "  EDIT3 ", "note 3", None)] += 1
        model[_shaped(31, " New31 ", "n31", None)] += 1
        _check(2, _run(2))

        # Every existing source row, the watermark row included, now reads tier = 1.
        src_exec(f"ALTER TABLE {src} ADD tier INT DEFAULT 1")
        src_exec(f"UPDATE {src} SET note = %s, updated_at = %s WHERE id = 9", ("z", ts(9, 12)))
        src_exec(f"INSERT INTO {src} (id, name, note, updated_at, tier) VALUES (%s, %s, %s, %s, %s)",
                 (32, "N32", "n32", ts(32, 12), 7))
        model[_shaped(9, "  Name9 ", "z", 1)] += 1
        model[_shaped(32, "N32", "n32", 7)] += 1
        if before_run3 is not None:
            before_run3(dst)
            return [*results, _run(3)]
        _check(3, _run(3))
        # D370: the next run is not refused for run 3's own rows.
        _check(4, _run(4))
        return results
    finally:
        try:
            src_exec(f"DROP TABLE {src}")
        finally:
            drop_dest(dst)


def _proved_run_three(results: list[Any]) -> None:
    proof = (results[2].reconciliation or {}).get("transform_applied") or {}
    assert proof.get("status") == "verified", proof
    # Run 3 wrote ids 9 and 32; key 31 is run 2's copy, not graded again.
    assert proof.get("rows") == 2, proof
    assert proof.get("earlier_boundary_keys_not_graded") == ["31"], proof


# --- SQLite -------------------------------------------------------------------


def _sqlite_exec(path: Path):
    def _exec(sql: str, params: tuple = ()) -> None:
        conn = sqlite3.connect(path)
        try:
            conn.execute(sql.replace("%s", "?"), params)
            conn.commit()
        finally:
            conn.close()

    return _exec


def _sqlite_rows(path: Path):
    def _rows(table: str) -> list[tuple]:
        conn = sqlite3.connect(path)
        try:
            cols = [r[1] for r in conn.execute(f'PRAGMA table_info("{table}")')]
            tier = "tier" if "tier" in cols else "NULL"
            return [tuple(r) for r in conn.execute(
                f'SELECT id, name, note, {tier} FROM "{table}"'  # nosec B608 - test-owned name
            )]
        except sqlite3.OperationalError:
            return []
        finally:
            conn.close()

    return _rows


def _sqlite_legs(tmp_path: Path):
    src, dst = tmp_path / "src.sqlite", tmp_path / "dst.sqlite"
    return dict(
        src_exec=_sqlite_exec(src),
        src_endpoint=lambda t: EndpointConfig(kind="database", format="sqlite", database=str(src), table=t),
        dest_endpoint=lambda t: EndpointConfig(kind="database", format="sqlite", database=str(dst), table=t),
        dest_rows=_sqlite_rows(dst),
        drop_dest=lambda t: _sqlite_exec(dst)(f'DROP TABLE IF EXISTS "{t}"'),
        cursor_type="TEXT",
    ), dst


def test_sqlite_run_after_add_column_default_is_green_and_exact(tmp_path, store):
    legs, _dst = _sqlite_legs(tmp_path)
    _proved_run_three(_run_chain(store, **legs))


def test_a_wrong_write_after_add_column_default_still_fails_and_names_the_key(tmp_path, store):
    """AC-4: the scoping never hides this run's own wrong rows."""
    legs, dst = _sqlite_legs(tmp_path)

    def _corrupt(table: str) -> None:
        conn = sqlite3.connect(dst)
        conn.execute(
            f'CREATE TRIGGER wrong_name AFTER INSERT ON "{table}" BEGIN '
            f"UPDATE \"{table}\" SET name = 'WRONG' WHERE rowid = NEW.rowid; END"
        )
        conn.commit()
        conn.close()

    third = _run_chain(store, before_run3=_corrupt, **legs)[-1]
    assert not third.success, "a destination that does not hold the recipe output passed"
    text = f"{third.error} {(third.reconciliation or {}).get('message') or ''}"
    assert "name" in text.lower(), text
    assert "9" in text and "32" in text, text


# --- live PostgreSQL / MariaDB -----------------------------------------------


def _pg_rows(table: str) -> list[tuple]:
    from tests.c3_live_helpers import pg_sql

    if not pg_sql("SELECT to_regclass(%s)", (f"public.{table}",), fetch=True)[0][0]:
        return []
    cols = {r[0] for r in pg_sql(
        "SELECT column_name FROM information_schema.columns WHERE table_name = %s", (table,), fetch=True
    )}
    tier = "tier" if "tier" in cols else "NULL"
    return [tuple(r) for r in pg_sql(
        f'SELECT id, name, note, {tier} FROM public."{table}"', fetch=True  # nosec B608 - test-owned name
    )]


def test_pg_to_pg_run_after_add_column_default_is_green_and_exact(store):
    from tests.c3_live_helpers import pg_endpoint, pg_sql
    from tests.helpers.live_env import pg_up

    if not pg_up():
        pytest.skip("live PostgreSQL not available")
    _proved_run_three(_run_chain(
        store, src_exec=pg_sql, src_endpoint=pg_endpoint, dest_endpoint=pg_endpoint,
        dest_rows=_pg_rows, drop_dest=lambda t: pg_sql(f'DROP TABLE IF EXISTS public."{t}"'),
        cursor_type="TIMESTAMP",
    ))


def test_pg_to_mariadb_run_after_add_column_default_is_green_and_exact(store):
    from tests.c3_live_helpers import mysql_endpoint, mysql_sql, pg_endpoint, pg_sql
    from tests.helpers.live_env import mysql_up, pg_up

    if not (pg_up() and mysql_up()):
        pytest.skip("live PostgreSQL and MySQL/MariaDB not available")

    def _rows(table: str) -> list[tuple]:
        import pymysql

        from tests.helpers.live_env import mysql_creds

        c = mysql_creds()
        conn = pymysql.connect(host=c["host"], port=int(c["port"]), user=c["username"],
                               password=c["password"], database=c["database"])
        try:
            with conn.cursor() as cur:
                cur.execute("SHOW TABLES LIKE %s", (table,))
                if not cur.fetchall():
                    return []
                cur.execute(f"SHOW COLUMNS FROM `{table}` LIKE 'tier'")  # nosec B608 - test-owned name
                tier = "tier" if cur.fetchall() else "NULL"
                cur.execute(f"SELECT id, name, note, {tier} FROM `{table}`")  # nosec B608
                return [(int(r[0]), r[1], r[2], None if r[3] is None else int(r[3])) for r in cur.fetchall()]
        finally:
            conn.close()

    _proved_run_three(_run_chain(
        store, src_exec=pg_sql, src_endpoint=pg_endpoint, dest_endpoint=mysql_endpoint,
        dest_rows=_rows, drop_dest=lambda t: mysql_sql(f"DROP TABLE IF EXISTS `{t}`"),
        cursor_type="TIMESTAMP",
    ))
