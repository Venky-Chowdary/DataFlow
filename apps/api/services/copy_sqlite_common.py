"""Shared SQLite identity-COPY helpers.

Dest COUNT is ``SELECT COUNT(*)`` via ``destination_row_count`` — never
an estimate. ``:memory:`` declines (cannot prove ATTACH identity across
processes). Same resolved filesystem path **and** same table declines.
Same file + different tables uses ``INSERT SELECT`` on one connection
(no ATTACH). BLOB declines.

DATE cells must be an ISO calendar day (Python ``date``, or TEXT
``YYYY-MM-DD`` / midnight). DATETIME cells must be a naive wall-clock
(Python ``datetime`` without ``tzinfo``, or TEXT ISO with a time
component and no ``Z`` / offset). INTEGER unix and REAL julian decline
— those would invent a destination clock. BOOLEAN cells must be
SQL-boolean 0/1 (Python ``bool``, INTEGER 0/1, or TEXT ``'0'``/``'1'``).
``true``/``yes``/``t`` synonyms decline (would invent a boolean). JSON /
BYTEA / TIMESTAMPTZ dest DDL stay COPY-unsafe. A text cell that is not the
declared numeric carrier (``'false'``, ``'1,234'``) declines too: the row
path owns locale parsing and the validation policy that quarantines it.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Callable
from datetime import date, datetime, time
from pathlib import Path
from typing import Any

from connectors.sql_identifiers import quote_sql_identifier
from connectors.sqlite_common import sqlite_file_path
from services.copy_fast_path import (
    CANONICAL_DECIMAL_TEXT,
    FastPathUnavailable,
    plan_fast_path_create,
)

_UNSAFE_SQLITE_BASES = frozenset({
    "BLOB",
    "BINARY",
    "VARBINARY",
    "BYTEA",
})

_UNSAFE_SQLITE_PG_BASES = _UNSAFE_SQLITE_BASES | frozenset({
    "TIMESTAMPTZ",
    "TIMETZ",
    "JSON",
    "JSONB",
})

_INTEGER_BASES = frozenset({
    "BIGINT", "INT", "INTEGER", "SMALLINT", "TINYINT", "INT2", "INT4", "INT8",
})
_FLOAT_BASES = frozenset({"FLOAT", "REAL", "FLOAT4", "FLOAT8", "DOUBLE", "DOUBLEPRECISION"})
_BOOL_BASES = frozenset({"BOOLEAN", "BOOL"})

_DATE_MIDNIGHT_CLOCKS = frozenset({
    "00:00:00",
    "00:00:00.000",
    "00:00:00.000000",
})


def sqlite_ident(name: str) -> str:
    return quote_sql_identifier(name, '"')


def sqlite_resolved_path(cfg: dict[str, Any]) -> str:
    path = sqlite_file_path(
        str(cfg.get("database") or ""),
        str(cfg.get("connection_string") or ""),
        str(cfg.get("host") or ""),
    )
    if not path:
        raise FastPathUnavailable("SQLite database path required")
    if path == ":memory:" or path.lower().startswith("file:memory:"):
        raise FastPathUnavailable("SQLite :memory: stays on the row path")
    return path


def sqlite_same_file(src_cfg: dict[str, Any], dest_cfg: dict[str, Any]) -> bool:
    src = Path(sqlite_resolved_path(src_cfg)).expanduser().resolve(strict=False)
    dest = Path(sqlite_resolved_path(dest_cfg)).expanduser().resolve(strict=False)
    return src == dest


def sqlite_bind_from_text(ddl: str, declared: str = "") -> Callable[[str | None], Any]:
    """Bind a CSV/COPY-text cell to a SQLite value. NULL stays None.

    ``declared`` is the logical type the mapping asked for, which SQLite
    rematerializes as TEXT for the DECIMAL family — so the physical carrier
    alone cannot tell a money column from free text, and a grouped or
    currency-marked cell would land verbatim.
    """
    base = sqlite_ddl_base(ddl)
    if base in _INTEGER_BASES:
        return _bind_int
    if base in _FLOAT_BASES or base.startswith("DOUBLE"):
        return _bind_float
    if base in _NAIVE_TEMPORAL_BASES:
        return _bind_naive_temporal_text
    if declared:
        from services.decision_kernel import normalize_logical_type

        if normalize_logical_type(declared) == "decimal":
            return _bind_decimal_text
    return _bind_text


def _bind_int(value: str | None) -> int | None:
    if value is None:
        return None
    from services.schema_inference import leading_zero_identifier

    # int('007') is 7. A leading-zero identifier is not a number the bulk
    # load may store (D467); the row path quarantines it.
    if leading_zero_identifier(value):
        raise FastPathUnavailable(
            f"INTEGER cell {value!r} keeps a leading zero and is not COPY-safe"
        )
    try:
        return int(value)
    except (TypeError, ValueError) as exc:
        raise FastPathUnavailable(
            f"INTEGER cell {value!r} is not COPY-safe"
        ) from exc


def _bind_float(value: str | None) -> float | None:
    if value is None:
        return None
    from services.schema_inference import leading_zero_identifier

    if leading_zero_identifier(value):
        raise FastPathUnavailable(
            f"REAL cell {value!r} keeps a leading zero and is not COPY-safe"
        )
    try:
        return float(value)
    except (TypeError, ValueError) as exc:
        raise FastPathUnavailable(
            f"REAL cell {value!r} is not COPY-safe"
        ) from exc


def _bind_decimal_text(value: str | None) -> str | None:
    """Keep the exact digits of a canonical decimal; anything else declines."""
    if value is None:
        return None
    from services.schema_inference import leading_zero_identifier

    token = value.strip()
    if leading_zero_identifier(token):
        raise FastPathUnavailable(
            f"DECIMAL cell {value!r} keeps a leading zero and is not COPY-safe"
        )
    if CANONICAL_DECIMAL_TEXT.match(token):
        return value
    raise FastPathUnavailable(f"DECIMAL cell {value!r} is not COPY-safe")


def _bind_text(value: str | None) -> str | None:
    return value


_NAIVE_TEMPORAL_BASES = frozenset({
    "DATETIME", "TIMESTAMP", "TIMESTAMP_NTZ", "DATE", "TIME",
})


def _bind_naive_temporal_text(value: str | None) -> str | None:
    """Canonical SQL wall-clock text for naive temporal carriers.

    The COPY path binds strings verbatim, so a serializer that emits RFC 3339
    ``2025-01-02T03:04:05`` landed the 'T' into a TIMESTAMP column while the
    row writer stores the space-separated SQL form — reads comparing the two
    spellings drifted (M6). Normalize to the space form; refuse tz-aware and
    unparseable cells so the row path owns quarantine.
    """
    if value is None:
        return None
    text = value.strip()
    if not text:
        return value
    probe = text.replace(" ", "T", 1)
    try:
        if "T" in probe:
            parsed: object = datetime.fromisoformat(probe)
        elif "-" in probe:
            parsed = date.fromisoformat(probe)
        else:
            parsed = time.fromisoformat(probe)
    except ValueError as exc:
        raise FastPathUnavailable(
            f"temporal cell {value!r} is not ISO COPY-safe"
        ) from exc
    if getattr(parsed, "tzinfo", None) is not None:
        raise FastPathUnavailable(
            f"tz-aware temporal cell {value!r} is not COPY-safe on a naive carrier"
        )
    return text.replace("T", " ", 1)


def sqlite_temporal_text(value: Any, *, source_label: str) -> Any:
    """SQLite TEXT for a driver temporal at the precision the source carries.

    SQLite has no temporal storage class, so the text IS the value (QA D224).
    A naive ``datetime`` keeps every microsecond and its clock: midnight stays
    ``YYYY-MM-DD 00:00:00`` (a DATETIME column is not a DATE). Only a Python
    ``date`` lands as a calendar day. ``time`` / MySQL ``timedelta`` TIME keep
    six fractional digits when they have any — the same spelling the source
    digest reads. tz-aware values decline to the row path. Other values pass
    through unchanged.
    """
    from datetime import timedelta

    if isinstance(value, datetime):
        if value.tzinfo is not None:
            raise FastPathUnavailable(
                f"timestamptz {source_label} value is not SQLite COPY-safe"
            )
        # SQL Server DATETIME2(7) keeps its seventh digit in the text.
        from connectors.sqlserver_tick import temporal_iso_text

        return temporal_iso_text(value, " ")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, time):
        if value.tzinfo is not None:
            raise FastPathUnavailable(
                f"timetz {source_label} value is not SQLite COPY-safe"
            )
        return value.isoformat()
    if isinstance(value, timedelta):
        from services.mysql_time_text import mysql_time_text

        return mysql_time_text(value, None)
    return value


def sqlite_type_is_copy_safe(declared: str) -> bool:
    raw = (declared or "").strip().upper().replace(" ", "")
    if not raw:
        return True
    base = raw.split("(", 1)[0]
    if base in _UNSAFE_SQLITE_BASES:
        return False
    return True


def sqlite_ddl_base(declared: str) -> str:
    return (declared or "").split("(")[0].strip().upper().replace(" ", "")


def sqlite_pg_type_is_copy_safe(declared: str) -> bool:
    raw = (declared or "").strip().upper().replace(" ", "")
    if not raw:
        return True
    if "WITHTIMEZONE" in raw and "WITHOUT" not in raw:
        return False
    if raw.startswith("TIMESTAMPTZ") or raw.startswith("TIMETZ"):
        return False
    base = raw.split("(", 1)[0]
    if base in _UNSAFE_SQLITE_PG_BASES:
        return False
    return True


def sqlite_copy_date_value(value: Any) -> date | None:
    """Prove a SQLite cell is an ISO calendar day. Unix/julian/clock decline."""
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            raise FastPathUnavailable("tz-aware SQLite DATE is not COPY-safe")
        if value.hour or value.minute or value.second or value.microsecond:
            raise FastPathUnavailable(
                "DATETIME SQLite value is not DATE COPY-safe"
            )
        return date(value.year, value.month, value.day)
    if isinstance(value, date):
        return value
    if isinstance(value, (int, float, bytes, bytearray, memoryview, bool)):
        raise FastPathUnavailable(
            f"DATE cell {value!r} is not ISO calendar-day COPY-safe"
        )
    if isinstance(value, str):
        text = value.strip().replace("T", " ", 1)
        if " " in text:
            day, clock = text.split(" ", 1)
            if clock and clock not in _DATE_MIDNIGHT_CLOCKS:
                raise FastPathUnavailable(
                    "DATETIME SQLite value is not DATE COPY-safe"
                )
            text = day
        try:
            return date.fromisoformat(text)
        except ValueError as exc:
            raise FastPathUnavailable(
                f"DATE cell {value!r} is not ISO calendar-day COPY-safe"
            ) from exc
    raise FastPathUnavailable(
        f"DATE cell {value!r} is not ISO calendar-day COPY-safe"
    )


def sqlite_copy_naive_datetime_value(value: Any) -> datetime | None:
    """Prove a SQLite cell is a naive wall-clock. Unix/tz/date-only decline."""
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            raise FastPathUnavailable(
                "tz-aware SQLite DATETIME is not COPY-safe"
            )
        return value
    if isinstance(value, date):
        raise FastPathUnavailable(
            "DATE cell is not DATETIME COPY-safe (would invent 00:00:00)"
        )
    if isinstance(value, (int, float, bytes, bytearray, memoryview, bool)):
        raise FastPathUnavailable(
            "unix/julian SQLite DATETIME is not COPY-safe"
        )
    if isinstance(value, str):
        text = value.strip()
        if not text:
            raise FastPathUnavailable("empty DATETIME cell is not COPY-safe")
        if text.endswith("Z") or text.endswith("z"):
            raise FastPathUnavailable(
                "tz-aware SQLite DATETIME is not COPY-safe"
            )
        normalized = text.replace("T", " ", 1)
        if " " not in normalized:
            raise FastPathUnavailable(
                "date-only cell is not DATETIME COPY-safe (would invent 00:00:00)"
            )
        try:
            parsed = datetime.fromisoformat(text.replace(" ", "T", 1))
        except ValueError as exc:
            raise FastPathUnavailable(
                f"DATETIME cell {value!r} is not naive ISO COPY-safe"
            ) from exc
        if parsed.tzinfo is not None:
            raise FastPathUnavailable(
                "tz-aware SQLite DATETIME is not COPY-safe"
            )
        return parsed
    raise FastPathUnavailable(
        f"DATETIME cell {value!r} is not naive ISO COPY-safe"
    )


def sqlite_copy_bool_value(value: Any) -> bool | None:
    """Prove a SQLite cell is SQL-boolean 0/1. Synonyms and other ints decline."""
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        if value in (0, 1):
            return bool(value)
        raise FastPathUnavailable(
            f"BOOLEAN cell {value!r} is not 0/1 COPY-safe"
        )
    if isinstance(value, str):
        text = value.strip()
        if text == "0":
            return False
        if text == "1":
            return True
        raise FastPathUnavailable(
            f"BOOLEAN cell {value!r} is not 0/1 COPY-safe"
        )
    raise FastPathUnavailable(
        f"BOOLEAN cell {value!r} is not 0/1 COPY-safe"
    )


def sqlite_dest_count(cfg: dict[str, Any], table: str) -> int:
    from services.dest_precount import destination_row_count

    path = sqlite_resolved_path(cfg)
    n = destination_row_count(
        "sqlite",
        {**cfg, "database": path},
        schema="",
        table_name=table,
    )
    if n is None:
        raise ValueError(f"SQLite dest COUNT unmeasured for {table}")
    return int(n)


def sqlite_connect(cfg: dict[str, Any]) -> sqlite3.Connection:
    path = sqlite_resolved_path(cfg)
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    conn.execute("PRAGMA busy_timeout = 5000")
    return conn


def _sqlite_census_predicate(column_sql: str, ddl: str) -> str | None:
    """SQL that is true for a stored cell the declared carrier cannot hold.

    SQLite does not enforce a column's declared type: an INTEGER column keeps
    ``'abc'`` as text and a NUMERIC one keeps ``'not-a-number'``. An identity
    COPY moves bytes, so the engine itself must prove every cell fits the
    carrier the destination declares — otherwise the row path, which owns the
    validation policy and quarantine, has to see the population.
    """
    base = sqlite_ddl_base(ddl)
    if base in _INTEGER_BASES:
        return f"typeof({column_sql}) NOT IN ('null', 'integer')"
    if base in _FLOAT_BASES or base.startswith("DOUBLE"):
        return f"typeof({column_sql}) NOT IN ('null', 'integer', 'real')"
    if base in _BOOL_BASES:
        return (
            f"NOT (typeof({column_sql}) = 'null'"
            f" OR (typeof({column_sql}) = 'integer' AND {column_sql} IN (0, 1))"
            f" OR (typeof({column_sql}) = 'text' AND {column_sql} IN ('0', '1')))"
        )
    from services.decision_kernel import normalize_logical_type

    if ddl and normalize_logical_type(ddl) == "decimal":
        return (
            f"NOT (typeof({column_sql}) IN ('null', 'integer', 'real')"
            f" OR (typeof({column_sql}) = 'text'"
            f" AND df_canonical_decimal({column_sql})))"
        )
    return None


def _canonical_decimal_sql(value: Any) -> int:
    return 1 if isinstance(value, str) and CANONICAL_DECIMAL_TEXT.match(value.strip()) else 0


def sqlite_source_carrier_census(
    conn: sqlite3.Connection,
    src_ref: str,
    source_cols: list[str],
    dest_ddls: list[str],
    where_sql: str = "",
) -> None:
    """Refuse an identity COPY whose source holds a cell the dest carrier cannot.

    Runs one engine-side ``COUNT`` per numeric / boolean column over the same
    population the COPY would move and raises ``FastPathUnavailable`` naming
    the column, the count and one offending value, so the decline is recorded
    and the row path quarantines those cells instead of landing them verbatim.
    """
    conn.create_function("df_canonical_decimal", 1, _canonical_decimal_sql, deterministic=True)
    for col, ddl in zip(source_cols, dest_ddls, strict=True):
        column_sql = sqlite_ident(col)
        predicate = _sqlite_census_predicate(column_sql, ddl)
        if predicate is None:
            continue
        glue = " AND " if where_sql.strip() else " WHERE "
        row = conn.execute(
            f"SELECT COUNT(*), MIN({column_sql}) FROM {src_ref}{where_sql}{glue}({predicate})"  # nosec B608
        ).fetchone()
        bad = int(row[0] or 0)
        if bad:
            raise FastPathUnavailable(
                f"source column {col!r} holds {bad} cell(s) that are not "
                f"{ddl or 'the declared carrier'} (e.g. {row[1]!r}); the row path "
                "owns their validation and quarantine"
            )


def sqlite_table_exists(conn: sqlite3.Connection, table: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=? LIMIT 1",
        (table,),
    ).fetchone()
    return row is not None


def sqlite_pragma_types(conn: sqlite3.Connection, table: str) -> dict[str, str]:
    rows = conn.execute(f"PRAGMA table_info({sqlite_ident(table)})").fetchall()
    return {str(r[1]): str(r[2] or "TEXT") for r in rows}


def sqlite_table_pk_columns(conn: sqlite3.Connection, table: str) -> list[str]:
    rows = conn.execute(f"PRAGMA table_info({sqlite_ident(table)})").fetchall()
    ranked = sorted(
        (int(r[5] or 0), str(r[1])) for r in rows if int(r[5] or 0) > 0
    )
    return [name for _ord, name in ranked]


def sqlite_create_sql(
    table: str,
    pairs: list[tuple[str, str]],
    sqlite_ddls: list[str],
    primary_key: list[str] | None = None,
) -> str:
    from connectors.sqlite_writer import sqlite_type

    create = plan_fast_path_create(
        dest_dialect="sqlite", pairs=pairs, ddls=sqlite_ddls, primary_key=primary_key,
        dest_table=table,
    )
    cols = []
    for (_src, target), ddl in zip(pairs, sqlite_ddls, strict=True):
        cols.append(
            f"{sqlite_ident(target)} {sqlite_type(ddl or 'TEXT')}"
            f"{create.column_suffix(target)}"
        )
    if create.plan is not None:
        cols.extend(create.table_constraints)
    elif create.primary_key:
        pk_sql = ", ".join(sqlite_ident(c) for c in create.primary_key)
        cols.append(f"PRIMARY KEY ({pk_sql})")
    return f"CREATE TABLE {sqlite_ident(table)} ({', '.join(cols)})"
