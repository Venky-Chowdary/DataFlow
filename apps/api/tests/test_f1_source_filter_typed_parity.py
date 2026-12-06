"""F1 — a source filter keeps exactly the rows the source's own WHERE keeps.

The row filter compared a cell's canonical text with the operator's literal.
A timestamp cell is ``2026-01-01T10:05:00.123456`` and the literal
``2026-01-01 10:05:00.123456``; ``'T'`` sorts after ``' '``, so ``ts > bound``
kept the bound row and ``ts <= bound`` kept none, and every run said
"verified". Now each literal is parsed to its column's declared type and
compared as the source database compares it, and a literal the type cannot
hold is refused.

Parity is measured against the database itself: for every case the ids the
evaluator keeps (over the rows and declared types the run reads) equal the ids
``SELECT id ... WHERE <the same filter>`` returns, on live PostgreSQL and
MariaDB, over boundary values: equal-to-bound, microseconds, UTC offsets and a
DST change, numeric scale, NULLs, and text under case-insensitive and binary
collations with trailing blanks. The verification re-read pushes the filter
down as that same WHERE, so it is checked too.
"""

from __future__ import annotations

import uuid
from typing import Any

import pytest

from tests import w2dat_live as live

pytestmark = pytest.mark.timeout(600)

U = [str(uuid.UUID(int=i)) for i in range(0, 10)]

PG_DDL = (
    "id int PRIMARY KEY, ts timestamp(6), tstz timestamptz, d date, t time(6), "
    "n numeric(12,3), f float8, b boolean, u uuid, ip inet, name varchar(40), c char(6)"
)
PG_ROWS = [
    (1, "2026-01-01 10:05:00.123455", "2026-01-01 10:04:59+00", "2026-01-01", "10:00:03.4", "5.499", 0.3, True,
     U[1], "10.0.0.3", "Name1", "ab"),
    (2, "2026-01-01 10:05:00.123456", "2026-01-01 10:05:00+00", "2026-01-02", "10:00:03.5", "5.500", 0.30000001,
     False, U[2], "10.0.0.4", "name2", "ab "),
    (3, "2026-01-01 10:05:00.123457", "2026-01-01 12:05:00+02", "2026-01-03", "10:00:03.6", "5.5", 7.0, True,
     U[4], "10.0.0.4/24", "NAME3", "AB"),
    (4, "2026-01-02 00:00:00", "2026-03-08 01:30:00-05", "2026-01-04", "23:59:59.999999", "7", -1.5, None,
     U[5], "10.0.0.5", "Name5 ", "abc"),
    (5, "2026-01-02 00:00:00.000001", "2026-03-08 03:30:00-04", "2026-01-05", "00:00:00", "-0.001", None, False,
     U[9], "::1", "name10", None),
    (6, None, None, None, None, None, None, None, None, None, None, None),
]
MY_DDL = (
    "id INT PRIMARY KEY, ts DATETIME(6), tstz TIMESTAMP(6) NULL, d DATE, t TIME(6), n DECIMAL(12,3), "
    "f DOUBLE, b BOOLEAN, u CHAR(36), ip VARCHAR(40), name VARCHAR(40) COLLATE utf8mb4_general_ci, "
    "c CHAR(6), nb VARCHAR(40) COLLATE utf8mb4_bin"
)
MY_ROWS = [
    (1, "2026-01-01 10:05:00.123455", "2026-01-01 10:04:59", "2026-01-01", "10:00:03.4", "5.499", 0.3, 1, U[1],
     "10.0.0.3", "Name1", "ab", "Name1"),
    (2, "2026-01-01 10:05:00.123456", "2026-01-01 10:05:00", "2026-01-02", "10:00:03.5", "5.500", 0.30000001, 0,
     U[2], "10.0.0.4", "name2", "ab ", "name2"),
    (3, "2026-01-01 10:05:00.123457", "2026-01-01 10:05:00", "2026-01-03", "10:00:03.6", "5.5", 7.0, 1, U[4],
     "10.0.0.4/24", "NAME3", "AB", "NAME3"),
    (4, "2026-01-02 00:00:00", "2026-03-08 06:30:00", "2026-01-04", "23:59:59.999999", "7", -1.5, None, U[5],
     "10.0.0.5", "Name5 ", "abc", "Name5 "),
    (5, "2026-01-02 00:00:00.000001", "2026-03-08 07:30:00", "2026-01-05", "00:00:00", "-0.001", None, 0, U[9],
     "::1", "name10", None, "name10"),
    (6, None, None, None, None, None, None, None, None, None, None, None, None),
]

COMMON = [
    {"column": "ts", "op": "gt", "value": "2026-01-01 10:05:00.123456"},
    {"column": "ts", "op": "gte", "value": "2026-01-01 10:05:00.123456"},
    {"column": "ts", "op": "lte", "value": "2026-01-01 10:05:00.123456"},
    {"column": "ts", "op": "eq", "value": "2026-01-01 10:05:00.123456"},
    {"column": "ts", "op": "ne", "value": "2026-01-01 10:05:00.123456"},
    {"column": "ts", "op": "gt", "value": "2026-01-02 00:00:00"},
    {"column": "ts", "op": "lt", "value": "2026-01-02"},
    {"column": "ts", "op": "in", "value": ["2026-01-02 00:00:00", "2026-01-01 10:05:00.123455"]},
    {"column": "ts", "op": "not_in", "value": ["2026-01-02 00:00:00"]},
    {"and": [{"column": "ts", "op": "gte", "value": "2026-01-01 10:05:00.123456"},
             {"column": "ts", "op": "lte", "value": "2026-01-02 00:00:00"}]},
    {"column": "ts", "op": "is_null"},
    {"column": "ts", "op": "is_not_null"},
    {"column": "d", "op": "lte", "value": "2026-01-03"},
    {"column": "d", "op": "gt", "value": "2026-01-03"},
    {"column": "t", "op": "gt", "value": "10:00:03.5"},
    {"column": "t", "op": "lte", "value": "10:00:03.5"},
    {"column": "n", "op": "eq", "value": "5.5"},
    {"column": "n", "op": "gt", "value": "5.499"},
    {"column": "n", "op": "lt", "value": "0"},
    {"column": "n", "op": "in", "value": ["5.50", "7"]},
    {"column": "f", "op": "gt", "value": "0.3"},
    {"column": "f", "op": "lte", "value": 0.3},
    {"column": "b", "op": "eq", "value": True},
    {"column": "b", "op": "ne", "value": True},
    {"column": "name", "op": "eq", "value": "Name1"},
    {"column": "name", "op": "startswith", "value": "Na"},
    {"column": "name", "op": "contains", "value": "me1"},
    {"column": "name", "op": "ne", "value": "Name1"},
    {"column": "c", "op": "eq", "value": "ab"},
    {"column": "c", "op": "gt", "value": "ab"},
]
PG_ONLY = [
    {"column": "tstz", "op": "gte", "value": "2026-01-01 10:05:00+00"},
    {"column": "tstz", "op": "eq", "value": "2026-01-01 10:05:00Z"},
    {"column": "tstz", "op": "lt", "value": "2026-03-08 03:00:00-04"},
    {"column": "tstz", "op": "eq", "value": "2026-03-08 02:30:00-05"},
    {"column": "u", "op": "gt", "value": U[4]},
    {"column": "u", "op": "eq", "value": U[2].upper()},
    {"column": "ip", "op": "eq", "value": "10.0.0.4/32"},
    {"column": "ip", "op": "gt", "value": "10.0.0.4"},
    {"column": "ip", "op": "lt", "value": "10.0.0.4/24"},
    {"column": "name", "op": "gt", "value": "name2"},
]
MY_ONLY = [
    {"column": "tstz", "op": "gte", "value": "2026-01-01 10:05:00"},
    {"column": "tstz", "op": "lt", "value": "2026-03-08 07:00:00"},
    {"column": "name", "op": "eq", "value": "name1"},
    {"column": "name", "op": "eq", "value": "NAME5"},
    {"column": "name", "op": "in", "value": ["NAME1", "name3"]},
    {"column": "name", "op": "gt", "value": "name2"},
    {"column": "nb", "op": "eq", "value": "name1"},
    {"column": "nb", "op": "eq", "value": "Name5"},
    {"column": "nb", "op": "startswith", "value": "na"},
    {"column": "u", "op": "eq", "value": U[2]},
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


def _wire(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The page the writer filters: each cell as the reader puts it on the wire."""
    from services.value_serializer import cell_to_string

    return [{k: (v if v is None else cell_to_string(v)) for k, v in r.items()} for r in rows]


def _parity(dialect: str, table: str, ep: Any, cases: list[dict[str, Any]]) -> None:
    from services.execute_shape_route import peek_declared_source
    from services.row_filter import apply_row_filter
    from src.transfer.proof_source_reader import source_where
    from src.transfer.reconcile_step import _read_verify_rows

    _cols, schema, _n, sample = peek_declared_source(ep, None)
    assert len(sample) == 6, sample
    src_cfg = {"host": ep.host, "port": ep.port, "database": ep.database, "username": ep.username,
               "password": ep.password, "schema": ep.schema or ""}
    diverged = []
    for spec in cases:
        want = _sql_ids(dialect, table, spec)
        for label, rows in (("sample", sample), ("wire", _wire(sample))):
            got = sorted(int(r["id"]) for r in apply_row_filter(rows, spec, column_types=schema))
            if got != want:
                diverged.append((label, spec, want, got))
        pushed = _read_verify_rows(dialect, src_cfg, table=table, columns=["id"],
                                   where=source_where({"source_filter": spec}, dialect))
        if sorted(int(r["id"]) for r in pushed) != want:
            diverged.append(("pushdown", spec, want, pushed))
    assert not diverged, "\n".join(map(str, diverged))


def test_postgres_filter_parity_with_sql_where():
    live.need_pg()
    table = f"f1p_{live.uid()}"
    live.pg(f'CREATE TABLE public."{table}" ({PG_DDL})')
    try:
        for row in PG_ROWS:
            live.pg(f'INSERT INTO public."{table}" VALUES ({", ".join(["%s"] * len(row))})', row)
        _parity("postgresql", table, live.ep_pg(table), COMMON + PG_ONLY)
    finally:
        live.drop_pg(table)


def test_mariadb_filter_parity_with_sql_where():
    live.need_mysql()
    table = f"f1m_{live.uid()}"
    live.my(f"CREATE TABLE `{table}` ({MY_DDL})")
    try:
        for row in MY_ROWS:
            live.my(f"INSERT INTO `{table}` VALUES ({', '.join(['%s'] * len(row))})", row)
        _parity("mysql", table, live.ep_my(table), COMMON + MY_ONLY)
    finally:
        live.my(f"DROP TABLE IF EXISTS `{table}`")


@pytest.mark.parametrize(
    "spec, ddl",
    [
        ({"column": "ts", "op": "gt", "value": "yesterday"}, "TIMESTAMP_NTZ"),
        ({"column": "ts", "op": "gt", "value": "2026-01-01 10:00:00+02"}, "TIMESTAMP_NTZ"),
        ({"column": "d", "op": "gt", "value": "2026-01-01 05:00"}, "DATE"),
        ({"column": "n", "op": "gt", "value": "five"}, "DECIMAL(12,2)"),
        ({"column": "u", "op": "eq", "value": "not-a-uuid"}, "UUID"),
        ({"column": "ip", "op": "eq", "value": "10.0.0.300"}, "INET"),
        ({"column": "t", "op": "in", "value": ["10:00", "noon"]}, "TIME"),
    ],
)
def test_a_literal_the_column_type_cannot_hold_is_refused(spec, ddl):
    """Never a text compare in its place: that kept rows SQL never returns."""
    from services.row_filter import apply_row_filter

    rows = [{spec["column"]: "2026-01-01T10:00:00", "id": 1}]
    with pytest.raises(ValueError, match="Filter on"):
        apply_row_filter(rows, spec, column_types={spec["column"]: ddl})


def test_typed_driver_values_compare_as_their_type_without_a_declaration():
    """A decoded datetime is an instant even where no declared type was passed."""
    import datetime as dt

    from services.row_filter import apply_row_filter

    rows = [{"id": i, "ts": dt.datetime(2026, 1, 2) + dt.timedelta(microseconds=i - 1)} for i in (1, 2)]
    kept = apply_row_filter(rows, {"column": "ts", "op": "gt", "value": "2026-01-02 00:00:00"})
    assert [r["id"] for r in kept] == [2]


def test_filter_column_is_matched_case_insensitively_when_unique():
    from services.row_filter import apply_row_filter

    rows = [{"id": 1, "qty": None}, {"id": 2, "qty": "3"}]
    assert [r["id"] for r in apply_row_filter(rows, {"column": "QTY", "op": "is_not_null"})] == [2]
    both = [{"id": 1, "qty": None, "QTY": "1"}]
    assert apply_row_filter(both, {"column": "QTY", "op": "is_not_null"}) == both  # exact name wins
