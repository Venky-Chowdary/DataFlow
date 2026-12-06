"""A CALL / SELECT stream's result columns, learnt without running it (DW-D442 round 9).

The multi-stream row-filter check (:func:`services.filter_column_presence.multi_stream_filter_refusal`)
needs each stream's columns before any stream writes. On PostgreSQL that used
to be a one-row peek executed under a rollback — but a rollback does not undo
everything (``nextval``, ``dblink``, ``pg_notify``), so a filtered run
executed a stream's function one extra time, and a run refused before
reading had still executed it once.

A SELECT stream on PostgreSQL (``SELECT * FROM f()`` included) is described,
not run: ``SELECT * FROM (<query>) AS _h LIMIT 0`` returns its columns and the
executor never pulls a row from a zero-row LIMIT, so a volatile function in it
is not called. A SELECT stream on another engine keeps its one-row peek.

A procedure stream's columns come from what the source declares, never from
a call:

* a declared ``procedure_result_schema`` (as staging uses);
* on PostgreSQL, the catalog: the OUT / INOUT / TABLE parameters
  (``pg_proc.proargmodes`` / ``proargnames``), else the attributes of a
  composite return type (through any domains over it), else the function's
  own name for a base / array / enum / range / multirange return (what
  ``SELECT * FROM f()`` calls that column).

When neither can tell — ``RETURNS SETOF record`` with no column list, a
pseudo-type, a domain over a scalar, an unnamed OUT parameter, overloads that
disagree, a procedure with no OUT parameter, another engine — :class:`services.procedure_source.ProcedureSourceError`
is raised; the caller maps it to ``StreamHeaderUnknown`` and the stream is
judged by the backstop at its own (single, real) read.
"""

from __future__ import annotations

import logging
from typing import Any, Mapping

logger = logging.getLogger(__name__)

_OUT_MODES = frozenset({"o", "b", "t"})
_CATALOG_TIMEOUT_S = 15.0

_FUNCTIONS_SQL = """
SELECT p.proname, p.prokind, t.typtype, t.typrelid, t.typbasetype, p.prorettype::regtype::text AS rettype,
       p.proargnames, p.proargmodes::text[] AS argmodes
  FROM pg_catalog.pg_proc p
  JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
  JOIN pg_catalog.pg_type t ON t.oid = p.prorettype
 WHERE p.proname = :name
   AND CASE WHEN :schema = '' THEN pg_catalog.pg_function_is_visible(p.oid) ELSE n.nspname = :schema END
"""
_BASE_SQL = "SELECT typtype, typrelid, typbasetype FROM pg_catalog.pg_type WHERE oid = :oid"
_SCALAR_KINDS = frozenset({"b", "e", "r", "m"})  # base (arrays too), enum, range, multirange
_ATTRS_SQL = """
SELECT attname FROM pg_catalog.pg_attribute
 WHERE attrelid = :rel AND attnum > 0 AND NOT attisdropped ORDER BY attnum
"""


def _columns_of(conn: Any, row: Mapping[str, Any]) -> tuple[str, ...] | None:
    """One ``pg_proc`` row's result columns, or ``None`` when the catalog cannot tell."""
    import sqlalchemy as sa

    modes = list(row["argmodes"] or [])
    names = list(row["proargnames"] or [])
    if any(m in _OUT_MODES for m in modes):
        out = [names[i] if i < len(names) else "" for i, m in enumerate(modes) if m in _OUT_MODES]
        return tuple(out) if all(out) else None  # an unnamed OUT column: unknown
    if row["prokind"] == "p":
        return None  # a procedure without OUT parameters returns no row
    kind, rel, base = row["typtype"], row["typrelid"], row["typbasetype"]
    for _ in range(16):  # a domain (over a domain ...) is read as the type it is over
        if kind != "d":
            break
        found = conn.execute(sa.text(_BASE_SQL), {"oid": base}).mappings().first()
        if found is None:
            return None
        kind, rel, base = found["typtype"], found["typrelid"], found["typbasetype"]
        if kind != "c" and kind != "d":
            return None  # a domain over a scalar: left to the stream's own read (round 10)
    if kind == "c":
        attrs = conn.execute(sa.text(_ATTRS_SQL), {"rel": rel}).scalars().all()
        return tuple(str(a) for a in attrs) or None
    if row["typtype"] in _SCALAR_KINDS:
        # ``SELECT * FROM f()`` names a scalar result after the function (checked on
        # PostgreSQL 16 for a base type, an array (of a composite too), an enum,
        # a range and a multirange).
        return (str(row["proname"]),)
    return None  # a pseudo-type (SETOF record, void, ...), or a kind not described here


def _pg_catalog_columns(cfg: Mapping[str, Any], identifier: str) -> tuple[str, ...] | None:
    import sqlalchemy as sa

    from connectors.generic_sql import _engine
    from services.engine_pool import release_engine
    from services.null_marker_probe import statement_timeout

    parts = [p.lower() for p in identifier.split(".")]  # unquoted: PostgreSQL folds to lower case
    params = {"name": parts[-1], "schema": parts[-2] if len(parts) > 1 else ""}
    engine = _engine(dict(cfg))
    try:
        with engine.connect() as conn, statement_timeout(conn, "postgresql", _CATALOG_TIMEOUT_S):
            rows = conn.execute(sa.text(_FUNCTIONS_SQL), params).mappings().all()
            found = {_columns_of(conn, row) for row in rows}
            conn.rollback()
    finally:
        release_engine(engine)
    if len(found) != 1:
        return None  # no such function, or overloads with different results
    return next(iter(found))


def _pg_query_columns(cfg: Mapping[str, Any], sql: str, params: Mapping[str, Any]) -> list[str]:
    import sqlalchemy as sa

    from connectors.generic_sql import _engine
    from services.engine_pool import release_engine
    from services.null_marker_probe import statement_timeout
    from services.sql_literals import escape_sqlalchemy_literal_colons

    # The stream's own text is the subquery, as its real read runs it; the
    # wrapper around it is composed by SQLAlchemy, never formatted. The newline
    # ends a trailing ``-- comment`` before the compiler's closing parenthesis.
    body = escape_sqlalchemy_literal_colons(sql).strip().rstrip(";") + "\n"
    header = (
        sa.select(sa.literal_column("*"))
        .select_from(sa.text(body).columns().subquery("_df_header"))
        .limit(sa.literal_column("0"))  # a literal LIMIT 0: no bind a stream's ``:param_1`` could set
    )
    engine = _engine(dict(cfg))
    try:
        with engine.connect() as conn, statement_timeout(conn, "postgresql", _CATALOG_TIMEOUT_S):
            result = conn.execute(header, dict(params))
            columns = [str(k) for k in result.keys()]
            result.close()
            conn.rollback()
    finally:
        release_engine(engine)
    return columns


def callable_columns_without_executing(cfg: Mapping[str, Any]) -> list[str] | None:
    """The columns CALL / SELECT stream ``cfg`` returns, learnt without executing it.

    ``None`` for a SELECT stream on an engine that is not PostgreSQL (the
    caller peeks one row, as before). For a procedure stream,
    :class:`ProcedureSourceError` when the declaration and the catalog cannot
    tell (the caller leaves the stream to its own read).
    """
    from services.procedure_source import (
        MODE_QUERY,
        ProcedureSourceError,
        parse_callable_source,
        procedure_params_of,
        procedure_result_schema_of,
        procedure_text_of,
        source_read_mode_of,
    )
    from src.transfer.engine_family import engine_flavour

    mode = source_read_mode_of(cfg)
    dialect = str(cfg.get("type") or cfg.get("format") or "").strip().lower()
    on_pg = engine_flavour(dialect) == "postgresql"
    if mode == MODE_QUERY and not on_pg:
        return None
    declared = procedure_result_schema_of(cfg) if mode != MODE_QUERY else {}
    if declared:
        return [str(k) for k in declared]
    spec = parse_callable_source(procedure_text_of(cfg), dialect=dialect, mode=mode,
                                 params=procedure_params_of(cfg))
    if mode == MODE_QUERY:
        return _pg_query_columns(cfg, spec.sql, spec.params)
    columns = _pg_catalog_columns(cfg, spec.identifier) if on_pg else None
    if not columns:
        raise ProcedureSourceError(
            f"The result columns of `{spec.identifier}` are not declared and cannot be read from the "
            "catalog without running it; they are judged at the stream's own read."
        )
    logger.info("procedure %s columns read from the catalog (not executed): %s", spec.identifier, columns)
    return list(columns)


__all__ = ["callable_columns_without_executing"]
