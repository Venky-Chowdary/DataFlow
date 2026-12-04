"""F1 round 2 — text compares exactly, and a pushed-down literal binds as its column's type.

HIGH-2: the typed text comparison read every cell through ``present_cell_text``,
which strips, so ``'Name5 '`` and ``' Name5'`` equalled ``'Name5'`` on every
engine. PostgreSQL ``varchar``/``text``, SQLite and a MySQL ``NO PAD``
collation keep both blanks; only a PAD SPACE collation or ``CHAR(n)`` ignores
trailing ones (and nothing ignores leading ones). A SQLite source has no WHERE
pushdown, so the evaluator was both writer and verifier: ids [1, 2, 3] landed
where SQL keeps [1], green twice.

MED-1: the verification re-read pushed the literal down as an untyped string;
MariaDB reads ``b = 'true'`` as ``b = 0`` and a 25-digit DECIMAL literal as a
double, so the source's WHERE kept other rows than the writer did. Literals
now bind as booleans and exact decimals.

LOWs: a timestamp literal with more than 6 fractional digits (engines round
it differently), a number on a text column (MySQL casts, PostgreSQL refuses)
and an integer on a PostgreSQL boolean are refused with a message.
"""

from __future__ import annotations

import sqlite3
import uuid
from typing import Any

import pytest

from tests import w2dat_live as live

pytestmark = pytest.mark.timeout(600)

SPACED = ["Name5", "Name5 ", " Name5", "name5", "Name5  x", "x"]

TEXT_CASES = [
    {"column": "v", "op": "eq", "value": "Name5"},
    {"column": "v", "op": "eq", "value": "Name5 "},
    {"column": "v", "op": "ne", "value": "Name5"},
    {"column": "v", "op": "gt", "value": "Name5"},
    {"column": "v", "op": "lte", "value": "Name5"},
    {"column": "v", "op": "in", "value": ["Name5", "x"]},
    {"column": "v", "op": "not_in", "value": ["Name5"]},
    {"column": "v", "op": "startswith", "value": "Name5 "},
    {"column": "v", "op": "endswith", "value": "5"},
    {"column": "v", "op": "contains", "value": " Name"},
]


def _sql_ids(dialect: str, table: str, spec: dict[str, Any]) -> list[int]:
    from services.cdc_snapshot_filter import compile_snapshot_filter_sql, normalize_snapshot_filter

    quote = '"' if dialect == "postgresql" else "`"
    where, params = compile_snapshot_filter_sql(normalize_snapshot_filter(spec), dialect=dialect, quote_char=quote)
    if dialect == "postgresql":
        rows = live.pg(f'SELECT id FROM public."{table}" WHERE {where} ORDER BY id', tuple(params))
    else:
        rows = live.my(f"SELECT id FROM `{table}` WHERE {where} ORDER BY id", tuple(params))
    return [int(r[0]) for r in rows]


def _evaluated(ep: Any, spec: dict[str, Any], engine: str) -> tuple[list[int], list[int]]:
    from services.execute_shape_route import peek_declared_source
    from services.row_filter import apply_row_filter
    from tests.test_f1_source_filter_typed_parity import _wire

    _cols, schema, _n, sample = peek_declared_source(ep, None)
    return tuple(
        sorted(int(r["id"]) for r in apply_row_filter(rows, spec, engine=engine, column_types=schema))
        for rows in (sample, _wire(sample))
    )


@pytest.mark.parametrize("ddl", ["varchar(40)", "text", "char(9)"])
def test_postgres_text_parity_keeps_the_blanks_sql_keeps(ddl):
    live.need_pg()
    t = f"f6p_{live.uid()}"
    live.pg(f'CREATE TABLE public."{t}" (id int PRIMARY KEY, v {ddl})')
    try:
        for i, v in enumerate(SPACED, start=1):
            live.pg(f'INSERT INTO public."{t}" VALUES (%s, %s)', (i, v))
        bad = []
        for spec in TEXT_CASES:
            want = _sql_ids("postgresql", t, spec)
            got = _evaluated(live.ep_pg(t), spec, "postgresql")
            if got != (want, want):
                bad.append((spec, want, got))
        assert not bad, "\n".join(map(str, bad))
    finally:
        live.drop_pg(t)


@pytest.mark.parametrize("ddl", [
    "VARCHAR(40) COLLATE utf8mb4_general_ci",
    "VARCHAR(40) COLLATE utf8mb4_bin",
    "VARCHAR(40) COLLATE utf8mb4_nopad_bin",
    "CHAR(9) COLLATE utf8mb4_bin",
])
def test_mariadb_text_parity_pads_only_where_the_collation_pads(ddl):
    live.need_mysql()
    t = f"f6m_{live.uid()}"
    live.my(f"CREATE TABLE `{t}` (id INT PRIMARY KEY, v {ddl})")
    try:
        for i, v in enumerate(SPACED, start=1):
            live.my(f"INSERT INTO `{t}` VALUES (%s, %s)", (i, v))
        bad = []
        for spec in TEXT_CASES:
            want = _sql_ids("mysql", t, spec)
            got = _evaluated(live.ep_my(t), spec, "mysql")
            if got != (want, want):
                bad.append((spec, want, got))
        assert not bad, "\n".join(map(str, bad))
    finally:
        live.my(f"DROP TABLE IF EXISTS `{t}`")


def test_a_sqlite_source_writes_only_the_rows_sql_keeps(tmp_path, monkeypatch):
    """No pushdown: the evaluator is writer and verifier, so it must equal SQL."""
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import EndpointConfig, TransferRequest
    from tests.r4_route_harness import isolate

    isolate(tmp_path, monkeypatch)
    db = tmp_path / "s.sqlite"
    conn = sqlite3.connect(db)
    conn.execute("CREATE TABLE src (id INTEGER PRIMARY KEY, name VARCHAR(40))")
    conn.executemany("INSERT INTO src VALUES (?,?)", [(1, "Name5"), (2, "Name5 "), (3, " Name5"), (4, "x")])
    conn.commit()
    want = [r[0] for r in conn.execute("SELECT id FROM src WHERE name = 'Name5' ORDER BY id")]
    conn.close()
    assert want == [1]

    def ep(table: str) -> Any:
        return EndpointConfig(kind="database", format="sqlite", database=str(db), table=table)

    for n in (1, 2):
        req = TransferRequest(
            source=ep("src"), destination=ep("dst"),
            mappings=[{"source": c, "target": c, "approved": True, "confidence": 0.99} for c in ("id", "name")],
            sync_mode="upsert", validation_mode="strict",
            source_filter={"column": "name", "op": "eq", "value": "Name5"},
            stream_contracts=[{"name": "src", "primary_key": ["id"], "sync_mode": "upsert", "selected": True}],
        )
        r = UniversalTransferEngine().execute_tracked(req, "f6s" + uuid.uuid4().hex[:12])
        assert r.success, (n, r.error)
        conn = sqlite3.connect(db)
        ids = [x[0] for x in conn.execute("SELECT id FROM dst ORDER BY id")]
        conn.close()
        assert ids == want, (n, ids)


# --- MED-1: the pushed-down WHERE binds typed literals ---------------------------------

MY_BIND_CASES = [
    {"column": "b", "op": "eq", "value": "true"},
    {"column": "b", "op": "eq", "value": "false"},
    {"column": "b", "op": "in", "value": ["true"]},
    {"column": "n", "op": "eq", "value": "5.4999999999999999999999999"},
    {"column": "n", "op": "gt", "value": "5.4999999999999999999999998"},
]


def test_mariadb_pushdown_binds_booleans_and_decimals_as_their_type():
    from services.execute_shape_route import peek_declared_source
    from services.row_filter import apply_row_filter
    from src.transfer.proof_source_reader import source_where
    from src.transfer.reconcile_step import _read_verify_rows

    live.need_mysql()
    t = f"f6b_{live.uid()}"
    live.my(f"CREATE TABLE `{t}` (id INT PRIMARY KEY, b BOOLEAN, n DECIMAL(30,25))")
    try:
        for row in ((1, 1, "5.4999999999999999999999999"), (2, 0, "5.5"), (3, None, "5.4999999999999999999999998")):
            live.my(f"INSERT INTO `{t}` VALUES (%s, %s, %s)", row)
        ep = live.ep_my(t)
        _cols, schema, _n, sample = peek_declared_source(ep, None)
        cfg = {"host": ep.host, "port": ep.port, "database": ep.database, "username": ep.username,
               "password": ep.password, "schema": ep.schema or ""}
        bad = []
        for spec in MY_BIND_CASES:
            kept = sorted(int(r["id"]) for r in apply_row_filter(sample, spec, engine="mysql", column_types=schema))
            where = source_where({"source_filter": spec, "source_filter_types": schema}, "mysql")
            pushed = sorted(int(r["id"]) for r in _read_verify_rows("mysql", cfg, table=t, columns=["id"], where=where))
            if pushed != kept:
                bad.append((spec, kept, pushed))
        assert not bad, "\n".join(map(str, bad))
        assert sorted(int(r["id"]) for r in apply_row_filter(
            sample, MY_BIND_CASES[0], engine="mysql", column_types=schema)) == [1]
    finally:
        live.my(f"DROP TABLE IF EXISTS `{t}`")


def test_a_mariadb_boolean_filter_written_as_text_runs_green(tmp_path, monkeypatch):
    """MariaDB -> PostgreSQL ``b eq 'true'``: the writer and the source's WHERE agree."""
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import TransferRequest
    from tests.r4_route_harness import isolate

    live.need_mysql()
    live.need_pg()
    isolate(tmp_path, monkeypatch)
    u = live.uid()
    src, dst = f"f6e_s_{u}", f"f6e_d_{u}"
    live.my(f"CREATE TABLE `{src}` (id INT PRIMARY KEY, b BOOLEAN, name VARCHAR(20))")
    try:
        for row in ((1, 1, "a"), (2, 0, "b"), (3, 1, "c"), (4, None, "d")):
            live.my(f"INSERT INTO `{src}` VALUES (%s, %s, %s)", row)
        for n in (1, 2):
            req = TransferRequest(
                source=live.ep_my(src), destination=live.ep_pg(dst),
                mappings=[{"source": c, "target": c, "approved": True, "confidence": 0.99} for c in ("id", "b", "name")],
                sync_mode="upsert", validation_mode="strict", source_filter={"column": "b", "op": "eq", "value": "true"},
                stream_contracts=[{"name": src, "primary_key": ["id"], "sync_mode": "upsert", "selected": True}],
            )
            r = UniversalTransferEngine().execute_tracked(req, "f6e" + uuid.uuid4().hex[:12])
            assert r.success, (n, r.error)
            assert (r.reconciliation or {}).get("verification_verdict") == "verified", r.reconciliation
            assert [x[0] for x in live.pg(f'SELECT id FROM public."{dst}" ORDER BY id')] == [1, 3]
    finally:
        live.my(f"DROP TABLE IF EXISTS `{src}`")
        live.drop_pg(dst)


# --- LOWs: literals the engines read differently are refused ----------------------------


@pytest.mark.parametrize("spec, ddl, engine, says", [
    ({"column": "ts", "op": "gt", "value": "2026-01-01 10:05:00.1234565"}, "TIMESTAMP_NTZ(6)", "postgresql",
     "7 fractional-second digits"),
    ({"column": "tz", "op": "gte", "value": "2026-11-01T05:30:00.0000001Z"}, "TIMESTAMPTZ", "postgresql",
     "7 fractional-second digits"),
    ({"column": "code", "op": "eq", "value": 1}, "VARCHAR(10)", "postgresql", "is a number, but the column holds text"),
    ({"column": "code", "op": "in", "value": ["1", 2]}, "VARCHAR(10) COLLATE utf8mb4_general_ci", "mysql",
     "is a number, but the column holds text"),
    ({"column": "b", "op": "eq", "value": 1}, "BOOLEAN", "postgresql", "is a number, but the column is a boolean"),
], ids=["ts_7_digits", "tstz_7_digits", "number_on_text_pg", "number_on_text_mysql", "int_on_pg_boolean"])
def test_a_literal_the_engines_read_differently_is_refused(spec, ddl, engine, says):
    from services.row_filter import apply_row_filter

    column = spec["column"]
    with pytest.raises(ValueError, match=says):
        apply_row_filter([{column: "1", "id": 1}], spec, engine=engine, column_types={column: ddl})


def test_mariadb_reads_a_boolean_as_tinyint_so_an_integer_literal_is_kept():
    from services.row_filter import apply_row_filter

    rows = [{"id": 1, "b": "1"}, {"id": 2, "b": "0"}]
    kept = apply_row_filter(rows, {"column": "b", "op": "eq", "value": 1}, engine="mysql",
                            column_types={"b": "BOOLEAN"})
    assert [r["id"] for r in kept] == [1]
