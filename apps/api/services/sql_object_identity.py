"""Canonical destination-object identity for case-folding SQL engines.

Oracle, Snowflake and DB2 fold *unquoted* identifiers to a single case but keep
quoted ones verbatim, so ``users`` and ``"users"`` can both exist and are
different physical tables. Every step that touches a destination object —
existence probe, CREATE decision, write, read-back, reconcile — must agree on
which one it means.

They did not. A dialect fold in one place and a verbatim spelling in another let
an Oracle append create a *second* table under the folded name while the
operator's table sat beside it: rows landed in the wrong object and Gate-8 still
passed, because both sides were self-consistent within a single run.

This module is the single resolver: ask the catalog which objects exist, prefer
the exact spelling the caller asked for, fall back to a unique case-insensitive
match, and report ``exists=False`` only when the catalog really has no such
object. Nothing here invents a name — an unreadable catalog returns the caller's
own spelling with ``resolved=False`` so callers can fail closed.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class ObjectIdentity:
    """Stored spelling of a destination object."""

    schema: str | None
    table: str
    exists: bool
    #: False when the catalog could not be read — never treat as "absent".
    resolved: bool = True
    #: Requested column name -> stored column name (only for existing objects).
    columns: dict[str, str] = field(default_factory=dict)
    #: Stored column name -> the dialect's reflected type (SQLAlchemy reflection
    #: only; empty where the catalog read did not return types).
    column_types: dict[str, Any] = field(default_factory=dict)

    @property
    def known_missing(self) -> bool:
        """The catalog answered and has no such object (never "could not ask")."""
        return self.resolved and not self.exists

    @property
    def known_present(self) -> bool:
        return self.resolved and self.exists

    @property
    def catalog_unreadable(self) -> bool:
        """The catalog did not answer; ``exists`` says nothing (D266)."""
        return not self.resolved


#: Driver codes that mean "no such relation" — nothing else does. A privilege
#: refusal (MySQL 1142, SQL Server 229, PG 42501) or a dropped connection is
#: "could not ask", never "absent" (D266).
_MISSING_RELATION_SQLSTATES = frozenset({"42P01", "3F000", "42S02"})
_MISSING_RELATION_CODES = frozenset({1146, 208})


def is_missing_relation_error(exc: BaseException) -> bool:
    """True only when the server said the table (or its schema) does not exist."""
    orig = getattr(exc, "orig", None) or exc
    for attr in ("pgcode", "sqlstate"):
        if str(getattr(orig, attr, "") or "").upper() in _MISSING_RELATION_SQLSTATES:
            return True
    args = getattr(orig, "args", ()) or ()
    if args:
        head = args[0]
        if isinstance(head, int) and head in _MISSING_RELATION_CODES:
            return True
        if str(head).upper() in _MISSING_RELATION_SQLSTATES:
            return True
    text = str(orig).lower()
    return "no such table" in text and "permission" not in text


def confirm_absent(engine: Any, table: str, schema: str | None = None) -> bool | None:
    """Re-ask the server directly after the catalog listed no such object.

    Catalog listings are filtered by privilege on SQL Server (metadata
    visibility) and MySQL (``SHOW TABLES``), so a login that lost its grant
    sees an existing table as absent. A zero-row SELECT tells them apart:
    ``True`` only for a missing-relation error, ``False`` when the object
    answers, ``None`` for anything else (D266).
    """
    import sqlalchemy as sa

    stmt = sa.select(sa.literal_column("1")).select_from(sa.table(table, schema=schema)).where(sa.false())
    try:
        with _connection(engine) as conn:
            conn.execute(stmt).fetchall()
    except Exception as exc:  # noqa: BLE001 — classified below
        return True if is_missing_relation_error(exc) else None
    return False


def _pick(candidates: list[str], wanted: str) -> str | None:
    """Exact spelling first, then a unique case-insensitive match."""
    if wanted in candidates:
        # The catalog's own object: it may carry the dialect's quote flag.
        return candidates[candidates.index(wanted)]
    matches = [c for c in candidates if c.lower() == wanted.lower()]
    if len(matches) == 1:
        return matches[0]
    return None


def _dialect_name(engine: Any) -> str:
    return str(getattr(getattr(engine, "dialect", None), "name", "") or "").lower()


def _oracle_identity(
    engine: Any,
    want_table: str,
    want_schema: str | None,
    columns: list[str] | None,
) -> ObjectIdentity:
    """Read Oracle's catalog directly.

    SQLAlchemy's Oracle inspector *denormalizes* names: an all-upper stored name
    comes back lower-cased, so ``USERS`` and a quoted ``users`` are both
    reported as ``users`` and the two objects become indistinguishable. The
    catalog keeps the real spelling.
    """
    import sqlalchemy as sa

    sql = (
        "SELECT owner, table_name FROM all_tables WHERE UPPER(table_name) = :t"
        " AND (:s IS NULL OR UPPER(owner) = :s)"
        " UNION ALL "
        "SELECT owner, view_name FROM all_views WHERE UPPER(view_name) = :t"
        " AND (:s IS NULL OR UPPER(owner) = :s)"
    )
    params = {
        "t": want_table.upper(),
        "s": want_schema.upper() if want_schema else None,
    }
    try:
        with _connection(engine) as conn:
            rows = conn.execute(sa.text(sql), params).fetchall()
            found = [(str(r[0]), str(r[1])) for r in rows]
            if not found:
                return ObjectIdentity(want_schema, want_table, False)
            exact = [f for f in found if f[1] == want_table]
            owner, stored_table = exact[0] if exact else found[0]
            col_map: dict[str, str] = {}
            col_types: dict[str, Any] = {}
            if columns:
                reflected = conn.execute(
                    sa.text(
                        "SELECT column_name, data_type, data_precision, data_scale "
                        "FROM all_tab_columns "
                        "WHERE table_name = :t AND owner = :o"
                    ),
                    {"t": stored_table, "o": owner},
                ).fetchall()
                stored_cols = [str(r[0]) for r in reflected]
                by_name = {str(r[0]): r for r in reflected}
                for want in columns:
                    hit = _pick(stored_cols, str(want or ""))
                    if hit:
                        col_map[str(want)] = hit
                        row = by_name.get(hit)
                        # Name-only catalog rows still resolve the column. Types
                        # are read only when the row carries them.
                        if row is not None and len(row) > 3:
                            col_types[hit] = _oracle_reflected_type(row[1], row[2], row[3])
            return ObjectIdentity(
                owner, stored_table, True, columns=col_map, column_types=col_types
            )
    except Exception:
        return ObjectIdentity(want_schema, want_table, False, resolved=False)


def _oracle_reflected_type(data_type: Any, precision: Any, scale: Any) -> Any:
    """A SQLAlchemy type for one Oracle catalog row, so a cursor bind is typed.

    The stale-row count binds the watermark against this type. A missing type
    became ``CAST(:seed AS NULL)``, which the Oracle dialect cannot compile.
    """
    import sqlalchemy as sa
    from sqlalchemy.dialects import oracle

    name = str(data_type or "").strip().upper()
    if "WITH LOCAL TIME ZONE" in name:
        return oracle.TIMESTAMP(local_timezone=True)
    if "WITH TIME ZONE" in name:
        return oracle.TIMESTAMP(timezone=True)
    if name.startswith("TIMESTAMP"):
        return oracle.TIMESTAMP()
    if name == "DATE":
        return oracle.DATE()
    if name in {"NUMBER", "FLOAT", "BINARY_FLOAT", "BINARY_DOUBLE"}:
        if precision is None and scale is None:
            return oracle.NUMBER()
        return oracle.NUMBER(
            int(precision) if precision is not None else None,
            int(scale) if scale is not None else None,
        )
    if name in {"VARCHAR2", "NVARCHAR2", "CHAR", "NCHAR", "VARCHAR", "CLOB", "NCLOB"}:
        return sa.String()
    return sa.String()


def _connection(engine: Any) -> Any:
    """Context manager yielding a connection for an Engine or Connection."""
    from contextlib import nullcontext

    # An Engine opens a session; a live Connection is reused as-is.
    if hasattr(engine, "connect"):
        return engine.connect()
    return nullcontext(engine)


def resolve_object_identity(
    engine: Any,
    table: str,
    schema: str | None = None,
    *,
    columns: list[str] | None = None,
    dialect: str = "",
) -> ObjectIdentity:
    """Resolve ``schema.table`` (and optionally columns) against the catalog.

    ``dialect`` names the engine when the caller knows it. A connection that
    does not expose ``.dialect`` (a pooled proxy, a driver-level connection)
    otherwise sniffs as unknown and goes to the SQLAlchemy inspector, which
    cannot inspect it — a readable catalog then read as "unreadable".
    """
    from connectors.sql_identifiers import split_qualified_table

    want_schema, want_table = split_qualified_table(str(table or ""), schema)
    if not want_table:
        return ObjectIdentity(want_schema, want_table, False)
    if not _is_engine(engine):
        return _resolve_identity(engine, want_table, want_schema, columns, dialect)
    from services.introspect_memo import memoized_plan_read

    # Inside one read-only plan the same object is resolved by several checks
    # (NULL cursor, text cursor order, ...): one catalog read serves them (D423).
    return memoized_plan_read(
        ("object_identity", str(engine.url), dialect, want_schema, want_table, tuple(columns or ())),
        lambda: _resolve_identity(engine, want_table, want_schema, columns, dialect),
    )


def _is_engine(engine: Any) -> bool:
    """A real SQLAlchemy Engine (a Connection or a driver handle is used as given)."""
    try:
        import sqlalchemy as sa
    except ImportError:  # pragma: no cover - SQLAlchemy is a hard dependency
        return False
    return isinstance(engine, sa.engine.Engine)


def _resolve_identity(
    engine: Any,
    want_table: str,
    want_schema: str | None,
    columns: list[str] | None,
    dialect: str,
) -> ObjectIdentity:
    import sqlalchemy as sa

    if (dialect or "").strip().lower() == "oracle" or _dialect_name(engine) == "oracle":
        return _oracle_identity(engine, want_table, want_schema, columns)
    if _is_engine(engine):
        # One pooled connection for every catalog question below: an inspector
        # bound to the Engine checks a connection out (and pings it) per call,
        # four round trips more per object on a tunnelled host (D423).
        try:
            with engine.connect() as conn:
                return _resolve_identity(conn, want_table, want_schema, columns, dialect)
        except Exception:
            return ObjectIdentity(want_schema, want_table, False, resolved=False)

    try:
        insp = sa.inspect(engine)
    except Exception:
        return ObjectIdentity(want_schema, want_table, False, resolved=False)

    stored_schema = want_schema
    if want_schema:
        try:
            stored_schema = _pick(list(insp.get_schema_names()), want_schema) or want_schema
        except Exception:
            stored_schema = want_schema

    try:
        names = list(insp.get_table_names(schema=stored_schema))
        try:
            names += list(insp.get_view_names(schema=stored_schema))
        except Exception:
            pass
    except Exception:
        return ObjectIdentity(stored_schema, want_table, False, resolved=False)

    stored_table = _pick(names, want_table)
    if not stored_table:
        return ObjectIdentity(stored_schema, want_table, False)

    col_map: dict[str, str] = {}
    col_types: dict[str, Any] = {}
    if columns:
        try:
            reflected = list(insp.get_columns(stored_table, schema=stored_schema))
        except Exception:
            reflected = []
        stored_cols = [c.get("name") for c in reflected if c.get("name") is not None]
        for want in columns:
            hit = _pick(stored_cols, str(want or ""))
            if hit:
                col_map[str(want)] = hit
        col_types = {
            c.get("name"): c.get("type")
            for c in reflected
            if str(c.get("name")) in col_map.values() and c.get("type") is not None
        }

    if _dialect_name(engine) == "snowflake":
        # SQLAlchemy's Snowflake inspector reports a stored ``ID`` as ``id``;
        # callers force-quote these names, so a probe sent ``"public"."t"`` /
        # ``"id"`` — objects Snowflake does not have (QA r12 D8 family).
        stored_schema = _snowflake_stored(engine, stored_schema)
        stored_table = _snowflake_stored(engine, stored_table)
        col_types = {_snowflake_stored(engine, k): v for k, v in col_types.items()}
        col_map = {k: _snowflake_stored(engine, v) for k, v in col_map.items()}
    return ObjectIdentity(
        stored_schema, stored_table, True, columns=col_map, column_types=col_types
    )


def _snowflake_stored(engine: Any, name: Any) -> Any:
    """The catalog spelling of a name the Snowflake inspector normalized."""
    if name is None or getattr(name, "quote", None) is True:
        return None if name is None else str(name)
    try:
        return str(engine.dialect.denormalize_name(str(name)))
    except Exception:
        return str(name)
