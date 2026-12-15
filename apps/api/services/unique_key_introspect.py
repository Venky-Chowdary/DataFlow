"""Unique and primary key introspection, per engine catalog.

Uniqueness is a physical guarantee, not a naming convention: a destination that
silently loses ``UNIQUE (lower(email))`` will happily accept ``Abc`` next to
``abc``. Each dialect hides part of that truth in a different catalog
(``pg_index`` expressions, ``ALL_IND_EXPRESSIONS``, ``sys.computed_columns``),
so the reads live together here rather than inside the introspection walk.
"""

from __future__ import annotations

import logging
import re
import time
from typing import Any

from connectors.sql_identifiers import quote_sql_identifier

logger = logging.getLogger(__name__)


# One short pause, then one fresh connection. A dead cursor cannot succeed.
_CATALOG_RETRY_BACKOFF_SECONDS = 0.05

# Phrases use word boundaries so ``dbo.timeout_settings`` is not a timeout.
_TRANSIENT_CATALOG_PHRASES = (
    "timeout",
    "timed out",
    "login timeout",
    "server has gone away",
    "lost connection",
    "deadlock",
    "deadlocked",
    "connection reset",
    "connection was reset",
    "communication link failure",
    "forcibly closed",
    "broken pipe",
    "brokenpipeerror",
    "serializationfailure",
)
_TRANSIENT_CATALOG_CODES = frozenset({
    "2006", "2013", "2003", "1205", "3960", "40001", "08s01", "10054",
})
# A dead session cannot run the plain STATISTICS fallback. A statement timeout can.
_DEAD_CONNECTION_PHRASES = (
    "server has gone away",
    "lost connection",
    "connection reset",
    "connection was reset",
)
_DEAD_CONNECTION_CODES = frozenset({"2006", "2013"})
# Real permission errors only. A bare "denied" also matches a refused connection.
# 229 is SQL Server "permission was denied", which does not contain "permission denied".
_PERMISSION_CATALOG_PHRASES = (
    "permission denied",
    "permission was denied",
    "access denied",
    "not authorized",
    "command denied",
    "view definition",
)
_PERMISSION_CATALOG_CODES = frozenset({"1142", "1044", "1045", "229"})
# The driver's own code, not a number later in the sentence.
# ``(1205,`` / ``('08S01',`` after the class, ``[08S01] [`` from ODBC, args[0].
_HEAD_DRIVER_CODE = re.compile(
    r"(?i)(?:^|:\s*)\(\s*['\"]?([0-9A-Za-z]{3,5})['\"]?\s*,"
)
_ODBC_SQLSTATE = re.compile(r"(?i)\[([0-9A-Za-z]{5})\]\s*\[")
_SQLSTATE_ARG = re.compile(r"(?i)^[0-9A-Za-z]{3,5}$")


def _catalog_text(exc: BaseException) -> str:
    return f"{type(exc).__name__}: {exc}".lower()


def _phrase_hit(text: str, phrases: tuple[str, ...]) -> bool:
    return any(re.search(rf"(?i)\b{re.escape(phrase)}\b", text) for phrase in phrases)


def _driver_codes(exc: BaseException) -> set[str]:
    """Codes from the driver position only.

    A Process ID, a quoted object name, and ``near 2003`` are not that position.
    """
    found: set[str] = set()
    args = getattr(exc, "args", ()) or ()
    if args:
        head = args[0]
        if isinstance(head, int) and not isinstance(head, bool):
            found.add(str(head))
        elif isinstance(head, str) and _SQLSTATE_ARG.fullmatch(head.strip(" '\"")):
            found.add(head.strip(" '\""))
    blob = f"{type(exc).__name__}: {exc}"
    for source in (str(exc), blob):
        match = _HEAD_DRIVER_CODE.search(source)
        if match:
            found.add(match.group(1))
        for state in _ODBC_SQLSTATE.finditer(source):
            found.add(state.group(1))
    return {code.lower() for code in found}


def catalog_connection_is_dead(exc: BaseException) -> bool:
    """MySQL 2006/2013 and a connection reset. The cursor cannot be reused."""
    text = _catalog_text(exc)
    if _phrase_hit(text, _DEAD_CONNECTION_PHRASES):
        return True
    return bool(_driver_codes(exc) & _DEAD_CONNECTION_CODES)


def catalog_failure_kind(exc: BaseException) -> str:
    """Transient failures are retried once. A permission error is the cause, not a missing key.

    A real transient code wins over a permission phrase in the same sentence.
    """
    text = _catalog_text(exc)
    codes = _driver_codes(exc)
    if codes & _TRANSIENT_CATALOG_CODES or _phrase_hit(text, _TRANSIENT_CATALOG_PHRASES):
        return "timeout"
    if codes & _PERMISSION_CATALOG_CODES or _phrase_hit(text, _PERMISSION_CATALOG_PHRASES):
        return "permission"
    return "catalog"


def catalog_log_text(exc: BaseException) -> str:
    """What a log line may say: the class, the code, and no host or login."""
    from services.error_taxonomy import scrub_catalog_cause

    return scrub_catalog_cause(f"{type(exc).__name__}: {exc}")


def catalog_key_failure(exc: BaseException, **identity: Any) -> dict[str, Any]:
    """The catalog did not answer. The key is not observed, and the cause is kept."""
    from services.error_taxonomy import scrub_catalog_cause

    return {
        "primary_key_columns": [],
        "unique_keys": [],
        "primary_key_observed": False,
        "primary_key_error": scrub_catalog_cause(
            f"{type(exc).__name__}: {exc}", **identity
        )[:500],
        "primary_key_error_kind": catalog_failure_kind(exc),
    }


def primary_key_unavailable_message(cause: BaseException | str | None) -> str:
    """The schedule sentence, plus the catalog's own words when we have them."""
    from services.error_taxonomy import scrub_catalog_cause

    base = (
        "Source primary-key metadata is unavailable; the previously observed key "
        "cannot be verified. No key change has been inferred."
    )
    text = scrub_catalog_cause(str(cause or ""))
    if text:
        return f"{base} Cause: {text[:500]}"
    return base


def _pg_fetch_unique_keys(cur: Any, schema: str, table: str) -> dict[str, Any]:
    """Return PRIMARY KEY + UNIQUE constraints and unique indexes (incl. expressions).

    ``UNIQUE (lower(email))`` is invisible in ``information_schema`` alone — we
    also read ``pg_index`` / ``pg_get_expr`` so Validate casefolds like the engine.
    An invalid or not-ready unique index stays in the list. Filtering it out
    would look like the destination has no key.
    """
    from services.type_system import parse_case_insensitive_index_expression

    pk: list[str] = []
    unique_keys: list[dict[str, Any]] = []
    by_name: dict[str, dict[str, Any]] = {}
    try:
        cur.execute(
            """
            SELECT tc.constraint_name,
                   tc.constraint_type,
                   kcu.column_name,
                   kcu.ordinal_position
            FROM information_schema.table_constraints tc
            JOIN information_schema.key_column_usage kcu
              ON tc.constraint_schema = kcu.constraint_schema
             AND tc.constraint_name = kcu.constraint_name
             AND tc.table_schema = kcu.table_schema
             AND tc.table_name = kcu.table_name
            WHERE tc.table_schema = %s
              AND tc.table_name = %s
              AND tc.constraint_type IN ('PRIMARY KEY', 'UNIQUE')
            ORDER BY tc.constraint_type,
                     tc.constraint_name,
                     kcu.ordinal_position
            """,
            (schema, table),
        )
        for name, ctype, col, _ord in cur.fetchall() or []:
            key = str(name)
            bucket = by_name.setdefault(
                key,
                {
                    "name": key,
                    "columns": [],
                    "primary": str(ctype).upper() == "PRIMARY KEY",
                    "expression": "",
                    "expression_columns": [],
                    "case_insensitive": False,
                },
            )
            bucket["columns"].append(str(col))
    except Exception as exc:
        logger.warning("PostgreSQL constraint catalog unavailable for %s.%s: %s", schema, table, catalog_log_text(exc))
        return {"primary_key_columns": [], "unique_keys": [], "primary_key_observed": False}

    # Unique indexes (including expression / functional indexes).
    index_catalog_read = False
    seen_primary_indexes: set[str] = set()
    try:
        cur.execute(
            """
            SELECT a.attnum, a.attname
            FROM pg_catalog.pg_attribute a
            JOIN pg_catalog.pg_class t ON t.oid = a.attrelid
            JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
            WHERE n.nspname = %s
              AND t.relname = %s
              AND a.attnum > 0
              AND NOT a.attisdropped
            """,
            (schema, table),
        )
        attmap = {int(num): str(name) for num, name in (cur.fetchall() or [])}

        try:
            cur.execute(
                """
                SELECT ic.relname AS index_name,
                       i.indisprimary AS is_primary,
                       COALESCE(pg_get_expr(i.indexprs, i.indrelid), '') AS exprs,
                       COALESCE(pg_get_expr(i.indpred, i.indrelid), '') AS pred,
                       pg_get_indexdef(i.indexrelid) AS indexdef,
                       i.indkey,
                       COALESCE(i.indnullsnotdistinct, false) AS nulls_not_distinct,
                       i.indisvalid,
                       i.indisready
                FROM pg_catalog.pg_index i
                JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid
                JOIN pg_catalog.pg_class t ON t.oid = i.indrelid
                JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
                WHERE n.nspname = %s
                  AND t.relname = %s
                  AND i.indisunique
                """,
                (schema, table),
            )
        except Exception:
            # PG < 15 lacks indnullsnotdistinct.
            cur.execute(
                """
                SELECT ic.relname AS index_name,
                       i.indisprimary AS is_primary,
                       COALESCE(pg_get_expr(i.indexprs, i.indrelid), '') AS exprs,
                       COALESCE(pg_get_expr(i.indpred, i.indrelid), '') AS pred,
                       pg_get_indexdef(i.indexrelid) AS indexdef,
                       i.indkey,
                       false AS nulls_not_distinct,
                       i.indisvalid,
                       i.indisready
                FROM pg_catalog.pg_index i
                JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid
                JOIN pg_catalog.pg_class t ON t.oid = i.indrelid
                JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
                WHERE n.nspname = %s
                  AND t.relname = %s
                  AND i.indisunique
                """,
                (schema, table),
            )
        index_rows = cur.fetchall() or []
        index_catalog_read = True
        for row in index_rows:
            fields = tuple(row)
            if len(fields) < 7:
                index_catalog_read = False
                continue
            (
                idx_name,
                is_primary,
                exprs,
                pred,
                indexdef,
                indkey,
                nulls_not_distinct,
            ) = fields[:7]
            if is_primary:
                seen_primary_indexes.add(str(idx_name))
                parts = str(indkey or "").split()
                if (
                    not parts
                    or any(not part.isdigit() or int(part) <= 0 or int(part) not in attmap
                           for part in parts)
                ):
                    index_catalog_read = False
                else:
                    constraint = by_name.get(str(idx_name)) or {}
                    index_columns = [attmap[int(part)] for part in parts]
                    if not constraint.get("primary") or constraint.get("columns") != index_columns:
                        index_catalog_read = False
            key = str(idx_name)
            bucket = by_name.setdefault(
                key,
                {
                    "name": key,
                    "columns": [],
                    "primary": bool(is_primary),
                    "expression": "",
                    "expression_columns": [],
                    "case_insensitive": False,
                    "filter_predicate": "",
                    "nulls_not_distinct": False,
                },
            )
            bucket["primary"] = bool(is_primary) or bool(bucket.get("primary"))
            bucket["nulls_not_distinct"] = bool(nulls_not_distinct)
            # A seven-column fixture did not ask. Do not invent the bits.
            if len(fields) > 7 and _pg_index_bool(fields[7]) is False:
                bucket["index_valid"] = False
            if len(fields) > 8 and _pg_index_bool(fields[8]) is False:
                bucket["index_ready"] = False
                bucket["enforced"] = False
            if pred:
                bucket["filter_predicate"] = str(pred).strip()
            expr_text = str(exprs or "").strip() or str(indexdef or "")
            if exprs:
                bucket["expression"] = str(exprs).strip()
            ci_cols = parse_case_insensitive_index_expression(expr_text)
            if ci_cols:
                bucket["case_insensitive"] = True
                for c in ci_cols:
                    if c not in bucket["expression_columns"]:
                        bucket["expression_columns"].append(c)
            # Resolve simple column attnums when constraints did not already list them.
            if not bucket["columns"] and indkey is not None:
                try:
                    attnums = [
                        int(x)
                        for x in str(indkey).split()
                        if str(x).lstrip("-").isdigit() and int(x) > 0
                    ]
                except Exception:
                    attnums = []
                for attnum in attnums:
                    attname = attmap.get(attnum)
                    if attname and attname not in bucket["columns"]:
                        bucket["columns"].append(attname)
    except Exception as exc:
        # Constraints alone are still useful when pg_index probe fails.
        index_catalog_read = False
        logger.warning("PostgreSQL index catalog unavailable for %s.%s: %s", schema, table, catalog_log_text(exc))

    for bucket in by_name.values():
        if bucket.get("primary"):
            pk = list(bucket.get("columns") or [])
        unique_keys.append(bucket)
    observed = index_catalog_read and not any(
        bucket.get("primary")
        and (not bucket.get("columns") or str(name) not in seen_primary_indexes)
        for name, bucket in by_name.items()
    )
    return {"primary_key_columns": pk, "unique_keys": unique_keys, "primary_key_observed": observed}


def _pg_index_bool(value: Any) -> bool | None:
    """``pg_index`` boolean. None when this cell did not say.

    A raw cursor may return ``t`` / ``f``. A driver may return a real bool.
    """
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)) and value in (0, 1):
        return bool(value)
    text = str(value).strip().lower()
    if text in {"1", "true", "yes", "t", "y"}:
        return True
    if text in {"0", "false", "no", "f", "n"}:
        return False
    return None


def postgres_uniqueness_proof(rows: Any) -> dict[frozenset[str], str]:
    """Column set to existing-row gap from ``pg_index`` bits and ``indpred``.

    Columns are folded. A valid index with no predicate on the same columns
    keeps the proof: a partial or invalid sibling does not cancel it.
    ``partial`` means ``indpred`` is set. A four-column row did not ask.
    ``not_ready`` is the only gap that is also not a new-write rule. A row
    that omits the validity cells is ``unreported`` for that index.
    """
    from services.foreign_key_metadata import postgres_unique_index_gap

    by_name: dict[str, dict[str, Any]] = {}
    for row in rows or []:
        fields = tuple(row)
        if len(fields) < 2 or not fields[0] or not fields[1]:
            continue
        name = str(fields[0])
        bucket = by_name.setdefault(
            name, {"columns": [], "valid": None, "ready": None, "partial": None}
        )
        bucket["columns"].append(str(fields[1]).strip().casefold())
        if len(fields) > 2:
            valid = _pg_index_bool(fields[2])
            if valid is False:
                bucket["valid"] = False
            elif valid is True and bucket["valid"] is not False:
                bucket["valid"] = True
        if len(fields) > 3:
            ready = _pg_index_bool(fields[3])
            if ready is False:
                bucket["ready"] = False
            elif ready is True and bucket["ready"] is not False:
                bucket["ready"] = True
        if len(fields) > 4:
            predicate = str(fields[4] or "").strip()
            if predicate:
                bucket["partial"] = True
            elif bucket["partial"] is not True:
                bucket["partial"] = False
    proof: dict[frozenset[str], str] = {}
    rank = {"": 4, "not_checked": 3, "partial": 2, "not_ready": 1, "unreported": 0}
    for bucket in by_name.values():
        columns = frozenset(col for col in bucket["columns"] if col)
        if not columns:
            continue
        gap = postgres_unique_index_gap(
            bucket["valid"], bucket["ready"], bucket["partial"]
        )
        if columns not in proof or rank[gap] > rank[proof[columns]]:
            proof[columns] = gap
    return proof


def read_postgres_uniqueness_rows(
    conn: Any, schema: str, table: str
) -> list[Any] | None:
    """Unique-index rows, or None when ``indisvalid`` was not read.

    An empty list is a successful read of no unique index. Invalid indexes
    stay in the result. The schema default is ``public`` when the caller
    did not name one.
    """
    import sqlalchemy as sa

    schema_name = (schema or "").strip() or "public"
    try:
        return list(
            conn.execute(
                sa.text(
                    """
                    SELECT ic.relname AS index_name,
                           a.attname AS column_name,
                           i.indisvalid,
                           i.indisready,
                           pg_get_expr(i.indpred, i.indrelid) AS pred
                    FROM pg_catalog.pg_index i
                    JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid
                    JOIN pg_catalog.pg_class t ON t.oid = i.indrelid
                    JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
                    JOIN pg_catalog.pg_attribute a
                      ON a.attrelid = t.oid
                     AND a.attnum = ANY (i.indkey)
                    WHERE n.nspname = :schema
                      AND t.relname = :table
                      AND i.indisunique
                      AND a.attnum > 0
                      AND NOT a.attisdropped
                    ORDER BY ic.relname, a.attnum
                    """
                ),
                {"schema": schema_name, "table": table},
            ).fetchall()
        )
    except Exception:
        return None


def _sqlserver_flag(value: Any) -> bool | None:
    """A SQL Server bit. None when this cell did not say."""
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)) and value in (0, 1):
        return bool(value)
    text = str(value).strip().lower()
    if text in {"1", "true", "yes"}:
        return True
    if text in {"0", "false", "no"}:
        return False
    return None


def _sqlserver_index_disabled(value: Any) -> bool | None:
    """``sys.indexes.is_disabled``. None when this cell did not say."""
    return _sqlserver_flag(value)


def sqlserver_uniqueness_proof(rows: Any) -> dict[frozenset[str], str]:
    """Column set to existing-row gap from disabled and filter bits.

    Columns are folded. Disabled wins across the column rows of one index.
    A non-empty ``filter_definition`` on an enabled index is ``partial``.
    Across two indexes on the same columns, an enabled unfiltered index
    keeps the proof. A six-column row did not ask for ``is_disabled``.
    """
    from services.foreign_key_metadata import sqlserver_disabled_unique_gap

    by_name: dict[str, dict[str, Any]] = {}
    for row in rows or []:
        fields = tuple(row)
        if len(fields) < 3 or not fields[0] or not fields[2]:
            continue
        name = str(fields[0])
        bucket = by_name.setdefault(
            name, {"columns": [], "disabled": None, "filtered": None}
        )
        bucket["columns"].append(str(fields[2]).strip().casefold())
        if len(fields) > 5:
            predicate = str(fields[5] or "").strip()
            if predicate:
                bucket["filtered"] = True
            elif bucket["filtered"] is not True:
                bucket["filtered"] = False
        if len(fields) > 6:
            disabled = _sqlserver_index_disabled(fields[6])
            if disabled is True:
                bucket["disabled"] = True
            elif disabled is False and bucket["disabled"] is not True:
                bucket["disabled"] = False
    proof: dict[frozenset[str], str] = {}
    # An enabled unfiltered index is the check. A filtered or disabled
    # sibling on the same columns does not erase it.
    rank = {"": 3, "partial": 2, "unreported": 1, "not_checked": 0}
    for bucket in by_name.values():
        columns = frozenset(col for col in bucket["columns"] if col)
        if not columns:
            continue
        gap = sqlserver_disabled_unique_gap(bucket["disabled"], bucket["filtered"])
        if columns not in proof or rank[gap] > rank[proof[columns]]:
            proof[columns] = gap
    return proof


def read_sqlserver_uniqueness_rows(
    conn: Any, schema: str, table: str, errors: list[BaseException] | None = None
) -> list[Any] | None:
    """Unique-index rows, or None when the catalog did not answer.

    ``is_disabled`` and ``ignore_dup_key`` are on the row. An empty list
    is a successful read of no unique index. A shorter fixture does not
    invent either bit.
    """
    import sqlalchemy as sa

    try:
        return list(
            conn.execute(
                sa.text(
                    """
                    SELECT
                      i.name AS index_name,
                      i.is_primary_key,
                      c.name AS column_name,
                      ic.key_ordinal,
                      CONVERT(nvarchar(4000), cc.definition) AS computed_def,
                      CONVERT(nvarchar(4000), i.filter_definition) AS filter_def,
                      i.is_disabled,
                      i.ignore_dup_key
                    FROM sys.indexes i
                    JOIN sys.index_columns ic
                      ON i.object_id = ic.object_id AND i.index_id = ic.index_id
                    JOIN sys.columns c
                      ON ic.object_id = c.object_id AND ic.column_id = c.column_id
                    LEFT JOIN sys.computed_columns cc
                      ON cc.object_id = c.object_id AND cc.column_id = c.column_id
                    JOIN sys.tables t ON t.object_id = i.object_id
                    JOIN sys.schemas s ON s.schema_id = t.schema_id
                    WHERE s.name = :schema
                      AND t.name = :table
                      AND i.is_unique = 1
                      AND ic.is_included_column = 0
                      AND i.is_hypothetical = 0
                    ORDER BY i.name, ic.key_ordinal
                    """
                ),
                {"schema": schema, "table": table},
            ).fetchall()
        )
    except Exception as exc:  # noqa: BLE001 - the catalog error is the cause we report
        if errors is not None:
            errors.append(exc)
        return None


def _sqlserver_fetch_unique_keys(
    conn: Any, schema: str, table: str, *, reconnect: Any = None
) -> dict[str, Any]:
    """Return PRIMARY KEY + UNIQUE indexes from ``sys.indexes``.

    Also resolves computed-column definitions (``LOWER(email)``) so Validate
    casefolds like the engine when uniqueness is on a computed CI column.
    """
    from services.type_system import parse_case_insensitive_index_expression

    pk: list[str] = []
    unique_keys: list[dict[str, Any]] = []
    errors: list[BaseException] = []
    rows = read_sqlserver_uniqueness_rows(conn, schema, table, errors)
    if (
        rows is None
        and errors
        and reconnect is not None
        and catalog_failure_kind(errors[-1]) == "timeout"
    ):
        time.sleep(_CATALOG_RETRY_BACKOFF_SECONDS)
        try:
            fresh = reconnect()
        except Exception as exc:  # noqa: BLE001 - the reconnect error is the cause
            logger.warning(
                "SQL Server unique-key catalog reconnect failed for %s.%s: %s",
                schema, table, catalog_log_text(exc),
            )
            return catalog_key_failure(exc)
        errors.clear()
        rows = read_sqlserver_uniqueness_rows(fresh, schema, table, errors)
    if rows is None:
        exc = errors[-1] if errors else RuntimeError("SQL Server unique-key catalog did not answer")
        logger.warning(
            "SQL Server unique-key catalog unavailable for %s.%s: %s", schema, table, catalog_log_text(exc)
        )
        return catalog_key_failure(exc)

    grouped: dict[str, dict[str, Any]] = {}
    observed = True
    primary_name = ""
    primary_columns: list[str] = []
    for row in rows or []:
        fields = tuple(row)
        if len(fields) < 6 or not fields[0]:
            observed = False
            continue
        idx_name, is_pk, col, ordinal, computed_def, filter_def = fields[:6]
        primary_flag = _sqlserver_flag(is_pk)
        if primary_flag is None:
            observed = False
        elif primary_flag:
            if (
                (primary_name and primary_name != str(idx_name))
                or not isinstance(col, str)
                or not col.strip()
                or col.casefold() in primary_columns
                or isinstance(ordinal, bool)
                or str(ordinal) != str(len(primary_columns) + 1)
            ):
                observed = False
            primary_name = str(idx_name)
            if isinstance(col, str):
                primary_columns.append(col.casefold())
        key = str(idx_name)
        bucket = grouped.setdefault(
            key,
            {
                "name": key,
                "columns": [],
                "primary": primary_flag is True,
                "expression": "",
                "expression_columns": [],
                "case_insensitive": False,
                "filter_predicate": "",
            },
        )
        bucket["primary"] = primary_flag is True or bool(bucket.get("primary"))
        bucket["columns"].append(str(col))
        # A six-column fixture did not ask. Do not invent is_disabled.
        if len(fields) > 6 and _sqlserver_index_disabled(fields[6]) is True:
            bucket["disabled"] = True
            bucket["enforced"] = False
        # A seven-column row asked for is_disabled only. Do not invent
        # IGNORE_DUP_KEY. ON drops a duplicate insert instead of failing
        # the statement. The index still rejects through the probe, and
        # stored rows stay unique, so enforced stays true.
        if len(fields) > 7 and _sqlserver_flag(fields[7]) is True:
            bucket["ignore_dup_key"] = True
        if filter_def and not bucket.get("filter_predicate"):
            bucket["filter_predicate"] = str(filter_def).strip()
        expr = str(computed_def or "").strip()
        if expr:
            bucket["expression"] = (
                f"{bucket['expression']}; {expr}" if bucket["expression"] else expr
            )
            # SQL Server brackets: LOWER([email]) → LOWER(email)
            normalized = expr.replace("[", "").replace("]", "")
            ci_cols = parse_case_insensitive_index_expression(normalized)
            if ci_cols:
                bucket["case_insensitive"] = True
                for c in ci_cols:
                    if c not in bucket["expression_columns"]:
                        bucket["expression_columns"].append(c)
    for bucket in grouped.values():
        if bucket.get("primary"):
            pk = list(bucket.get("columns") or [])
        unique_keys.append(bucket)
    return {
        "primary_key_columns": pk,
        "unique_keys": unique_keys,
        "primary_key_observed": observed,
    }


def _oracle_unique_constraint_rows(conn: Any, owner: str, table: str) -> list[Any]:
    """PRIMARY/UNIQUE constraint columns for one exact owner/table spelling."""
    import sqlalchemy as sa

    return list(
        conn.execute(
            sa.text(
                """
                SELECT
                  ac.constraint_name,
                  ac.constraint_type,
                  acc.column_name,
                  acc.position,
                  ac.validated,
                  ac.status
                FROM all_constraints ac
                JOIN all_cons_columns acc
                  ON ac.owner = acc.owner
                 AND ac.constraint_name = acc.constraint_name
                 AND ac.table_name = acc.table_name
                WHERE ac.owner = :owner
                  AND ac.table_name = :table
                  AND ac.constraint_type IN ('P', 'U')
                ORDER BY ac.constraint_name, acc.position
                """
            ),
            {"owner": owner, "table": table},
        ).fetchall()
    )


def oracle_uniqueness_proof(rows: Any) -> dict[frozenset[str], str]:
    """Column set to existing-row gap from ``STATUS`` and ``VALIDATED``.

    Columns are folded. ``NOT VALIDATED`` wins across the column rows of
    one constraint. ``DISABLED`` wins inside that constraint. Across two
    constraints on the same columns, an enabled constraint keeps the
    proof: a disabled sibling does not cancel it. A five-column row did
    not ask for ``STATUS``.
    """
    from services.foreign_key_metadata import (
        coerce_validated,
        oracle_constraint_enabled,
        oracle_uniqueness_status_gap,
    )

    by_name: dict[str, dict[str, Any]] = {}
    for row in rows or []:
        fields = tuple(row)
        if len(fields) < 4 or not fields[0] or not fields[2]:
            continue
        name = str(fields[0])
        bucket = by_name.setdefault(
            name, {"columns": [], "validated": None, "enabled": None}
        )
        bucket["columns"].append(str(fields[2]).strip().casefold())
        if len(fields) > 4:
            checked = coerce_validated(fields[4])
            if checked is False:
                bucket["validated"] = False
            elif checked is True and bucket["validated"] is not False:
                bucket["validated"] = True
        if len(fields) > 5:
            enabled = oracle_constraint_enabled(fields[5])
            if enabled is False:
                bucket["enabled"] = False
            elif enabled is True and bucket["enabled"] is not False:
                bucket["enabled"] = True
    proof: dict[frozenset[str], str] = {}
    # An enabled constraint is the check. A disabled constraint on the
    # same columns does not erase it.
    best = {"": 3, "not_checked": 2, "unreported": 1, "disabled": 0}
    for bucket in by_name.values():
        columns = frozenset(col for col in bucket["columns"] if col)
        if not columns:
            continue
        gap = oracle_uniqueness_status_gap(bucket["enabled"], bucket["validated"])
        current = proof.get(columns)
        if current is None or best[gap] > best[current]:
            proof[columns] = gap
    return proof


def read_oracle_uniqueness_rows(conn: Any, owner: str, table: str) -> list[Any] | None:
    """PRIMARY/UNIQUE rows, or None when the catalog did not answer.

    ``DISABLED`` stays in the list. An empty list is a successful read of
    no constraint. It is not a failed read. The exact owner/table spelling
    is tried before upper case.
    """
    owner_u = (owner or "").upper()
    table_u = (table or "").upper()
    attempts = [(str(owner or ""), str(table or ""))]
    if (owner_u, table_u) != attempts[0]:
        attempts.append((owner_u, table_u))
    try:
        rows: list[Any] = []
        for owner_try, table_try in attempts:
            rows = _oracle_unique_constraint_rows(conn, owner_try, table_try)
            if rows:
                return list(rows)
        return []
    except Exception:
        return None


def _oracle_fetch_unique_keys(
    conn: Any, owner: str, table: str, *, exact_identity: bool = False
) -> dict[str, Any]:
    """Return PRIMARY/UNIQUE constraints + function-based unique indexes.

    ``CREATE UNIQUE INDEX … (UPPER(email))`` lives in ``ALL_IND_EXPRESSIONS``,
    not ``ALL_CONSTRAINTS`` — must be read or Validate false-greens Abc/abc.
    """
    import sqlalchemy as sa
    from services.type_system import parse_case_insensitive_index_expression

    pk: list[str] = []
    unique_keys: list[dict[str, Any]] = []
    by_name: dict[str, dict[str, Any]] = {}
    # Oracle keeps quoted identifiers verbatim, so folding the spelling the
    # caller already resolved found no constraints on a lower-case table:
    # Validate then saw "no destination PK" and skipped the duplicate gate.
    # Try the exact spelling first, upper case only as the fallback.
    owner_u = (owner or "").upper()
    table_u = (table or "").upper()
    attempts = [(str(owner or ""), str(table or ""))]
    if not exact_identity and (owner_u, table_u) != attempts[0]:
        attempts.append((owner_u, table_u))
    if exact_identity:
        owner_u, table_u = attempts[0]
    try:
        rows: list[Any] = []
        for owner_try, table_try in attempts:
            rows = _oracle_unique_constraint_rows(conn, owner_try, table_try)
            if rows:
                owner_u, table_u = owner_try, table_try
                break
    except Exception as exc:
        logger.warning("Oracle constraint catalog unavailable for %s.%s: %s", owner, table, catalog_log_text(exc))
        return {"primary_key_columns": [], "unique_keys": [], "primary_key_observed": False}

    from services.foreign_key_metadata import (
        coerce_validated,
        oracle_constraint_enabled,
    )

    observed = True
    primary_name = ""
    primary_columns: list[str] = []
    for row in rows or []:
        fields = tuple(row)
        if len(fields) < 4 or not fields[0] or fields[1] not in ("P", "U"):
            observed = False
            continue
        name, ctype, col, pos = fields[:4]
        if ctype == "P":
            if (
                (primary_name and primary_name != str(name))
                or not isinstance(col, str)
                or not col.strip()
                or col in primary_columns
                or isinstance(pos, bool)
                or str(pos) != str(len(primary_columns) + 1)
            ):
                observed = False
            primary_name = str(name)
            if isinstance(col, str):
                primary_columns.append(col)
        key = str(name)
        bucket = by_name.setdefault(
            key,
            {
                "name": key,
                "columns": [],
                "primary": str(ctype).upper() == "P",
                "expression": "",
                "expression_columns": [],
                "case_insensitive": False,
                "filter_predicate": "",
            },
        )
        bucket["columns"].append(str(col))
        # A four-column fixture did not ask. Do not invent VALIDATED.
        if len(fields) > 4:
            checked = coerce_validated(fields[4])
            if checked is False:
                bucket["validated"] = False
            elif checked is True and bucket.get("validated") is not False:
                bucket["validated"] = True
        # A five-column fixture did not ask. Do not invent STATUS.
        if len(fields) > 5 and oracle_constraint_enabled(fields[5]) is False:
            bucket["disabled"] = True
            bucket["enforced"] = False
    # Unique function-based indexes (UPPER/LOWER) — not constraint-backed.
    try:
        fbi_rows = conn.execute(
            sa.text(
                """
                SELECT
                  ai.index_name,
                  TO_CHAR(aie.column_expression) AS column_expression,
                  aie.column_position
                FROM all_indexes ai
                JOIN all_ind_expressions aie
                  ON ai.owner = aie.index_owner
                 AND ai.index_name = aie.index_name
                WHERE ai.table_owner = :owner
                  AND ai.table_name = :table
                  AND ai.uniqueness = 'UNIQUE'
                ORDER BY ai.index_name, aie.column_position
                """
            ),
            {"owner": owner_u, "table": table_u},
        ).fetchall()
        for idx_name, expr, _pos in fbi_rows or []:
            key = str(idx_name)
            bucket = by_name.setdefault(
                key,
                {
                    "name": key,
                    "columns": [],
                    "primary": False,
                    "expression": "",
                    "expression_columns": [],
                    "case_insensitive": False,
                    "filter_predicate": "",
                },
            )
            expr_text = str(expr or "").strip()
            if expr_text:
                bucket["expression"] = (
                    f"{bucket['expression']}; {expr_text}"
                    if bucket["expression"]
                    else expr_text
                )
                # Oracle quotes identifiers: UPPER("EMAIL")
                normalized = expr_text.replace('"', "")
                ci_cols = parse_case_insensitive_index_expression(normalized)
                if ci_cols:
                    bucket["case_insensitive"] = True
                    for c in ci_cols:
                        if c not in bucket["expression_columns"]:
                            bucket["expression_columns"].append(c)
    except Exception:
        pass

    for bucket in by_name.values():
        if bucket.get("primary"):
            pk = list(bucket.get("columns") or [])
        unique_keys.append(bucket)
    return {
        "primary_key_columns": pk,
        "unique_keys": unique_keys,
        "primary_key_observed": observed,
    }


def _snowflake_fetch_unique_keys(cur: Any, schema: str, table: str) -> dict[str, Any]:
    """Return PRIMARY KEY / UNIQUE from Snowflake INFORMATION_SCHEMA.

    Hybrid tables enforce these at write time; standard tables often declare
    ``NOT ENFORCED`` constraints — surface ``enforced`` so Validate does not
    invent blockers for advisory-only keys. ``table_kind`` is
    ``INFORMATION_SCHEMA.TABLES.IS_HYBRID`` (``YES`` or ``NO``). An unread
    kind stays empty, so a stamped ``enforced`` flag is not a hybrid table.
    """
    pk: list[str] = []
    unique_keys: list[dict[str, Any]] = []
    by_name: dict[str, dict[str, Any]] = {}
    row_has_rely = False
    observed = True
    primary_name = ""
    primary_columns: list[str] = []
    try:
        try:
            cur.execute(
                """
                SELECT tc.constraint_name,
                       tc.constraint_type,
                       kcu.column_name,
                       kcu.ordinal_position,
                       COALESCE(tc.enforced, 'YES') AS enforced,
                       tc.rely
                FROM information_schema.table_constraints tc
                JOIN information_schema.key_column_usage kcu
                  ON tc.constraint_catalog = kcu.constraint_catalog
                 AND tc.constraint_schema = kcu.constraint_schema
                 AND tc.constraint_name = kcu.constraint_name
                 AND tc.table_schema = kcu.table_schema
                 AND tc.table_name = kcu.table_name
                WHERE tc.table_schema = %s
                  AND tc.table_name = %s
                  AND tc.constraint_type IN ('PRIMARY KEY', 'UNIQUE')
                ORDER BY tc.constraint_type, tc.constraint_name, kcu.ordinal_position
                """,
                (schema, table),
            )
            row_has_rely = True
        except Exception:
            try:
                cur.execute(
                    """
                    SELECT tc.constraint_name,
                           tc.constraint_type,
                           kcu.column_name,
                           kcu.ordinal_position,
                           COALESCE(tc.enforced, 'YES') AS enforced
                    FROM information_schema.table_constraints tc
                    JOIN information_schema.key_column_usage kcu
                      ON tc.constraint_catalog = kcu.constraint_catalog
                     AND tc.constraint_schema = kcu.constraint_schema
                     AND tc.constraint_name = kcu.constraint_name
                     AND tc.table_schema = kcu.table_schema
                     AND tc.table_name = kcu.table_name
                    WHERE tc.table_schema = %s
                      AND tc.table_name = %s
                      AND tc.constraint_type IN ('PRIMARY KEY', 'UNIQUE')
                    ORDER BY tc.constraint_type, tc.constraint_name, kcu.ordinal_position
                    """,
                    (schema, table),
                )
            except Exception:
                # Older SF builds may lack ENFORCED — treat as YES (fail-closed).
                cur.execute(
                """
                SELECT tc.constraint_name,
                       tc.constraint_type,
                       kcu.column_name,
                       kcu.ordinal_position,
                       'YES' AS enforced
                FROM information_schema.table_constraints tc
                JOIN information_schema.key_column_usage kcu
                  ON tc.constraint_catalog = kcu.constraint_catalog
                 AND tc.constraint_schema = kcu.constraint_schema
                 AND tc.constraint_name = kcu.constraint_name
                 AND tc.table_schema = kcu.table_schema
                 AND tc.table_name = kcu.table_name
                WHERE tc.table_schema = %s
                  AND tc.table_name = %s
                  AND tc.constraint_type IN ('PRIMARY KEY', 'UNIQUE')
                ORDER BY tc.constraint_type, tc.constraint_name, kcu.ordinal_position
                """,
                (schema, table),
            )
        for raw in cur.fetchall() or []:
            fields = tuple(raw)
            if len(fields) < 5:
                observed = False
                continue
            name, ctype, col, ordinal, enforced = fields[:5]
            if not name or ctype not in ("PRIMARY KEY", "UNIQUE"):
                observed = False
                continue
            rely = _snowflake_rely(fields[5]) if row_has_rely and len(fields) > 5 else None
            key = str(name)
            is_primary = str(ctype).upper() == "PRIMARY KEY"
            if is_primary:
                if (
                    (primary_name and primary_name != key)
                    or not isinstance(col, str)
                    or not col.strip()
                    or col in primary_columns
                    or isinstance(ordinal, bool)
                    or str(ordinal) != str(len(primary_columns) + 1)
                ):
                    observed = False
                primary_name = key
                if isinstance(col, str):
                    primary_columns.append(col)
            bucket = by_name.setdefault(
                key,
                {
                    "name": key,
                    "columns": [],
                    "primary": is_primary,
                    "expression": "",
                    "expression_columns": [],
                    "case_insensitive": False,
                    "filter_predicate": "",
                    "enforced": str(enforced or "YES").upper() != "NO",
                },
            )
            bucket["primary"] = is_primary or bool(bucket.get("primary"))
            if str(enforced or "YES").upper() == "NO":
                bucket["enforced"] = False
            if rely is True:
                bucket["rely"] = True
            elif rely is False and bucket.get("rely") is not True:
                bucket["rely"] = False
            if col:
                bucket["columns"].append(str(col))
    except Exception as exc:
        logger.warning("Snowflake constraint catalog unavailable for %s.%s: %s", schema, table, catalog_log_text(exc))
        return {
            "primary_key_columns": [], "unique_keys": [], "table_kind": "",
            "primary_key_observed": False,
        }

    table_kind = _snowflake_table_kind(cur, schema, table)
    for bucket in by_name.values():
        if bucket.get("primary"):
            pk = list(bucket.get("columns") or [])
        if table_kind:
            bucket["table_kind"] = table_kind
        unique_keys.append(bucket)
    return {
        "primary_key_columns": pk,
        "unique_keys": unique_keys,
        "table_kind": table_kind,
        "primary_key_observed": observed,
    }


def _snowflake_rely(value: Any) -> bool | None:
    """``TABLE_CONSTRAINTS.RELY``. None when this row did not say.

    RELY lets the optimizer assume the constraint. It is not ``ENFORCED``.
    """
    if value is None:
        return None
    text = str(value).strip().upper()
    if text in {"YES", "Y", "TRUE", "1"}:
        return True
    if text in {"NO", "N", "FALSE", "0"}:
        return False
    return None


def _snowflake_table_kind(cur: Any, schema: str, table: str) -> str:
    """Measured table kind. Empty when the catalog did not answer."""
    from services.foreign_key_metadata import read_snowflake_table_kind

    return read_snowflake_table_kind(cur, schema, table)


def _mysql_fetch_unique_keys(
    cur: Any, schema: str, table: str, *, _retry: bool = True, reconnect: Any = None
) -> dict[str, Any]:
    """Return PRIMARY / UNIQUE indexes from ``STATISTICS`` (incl. functional exprs)."""
    from services.type_system import parse_case_insensitive_index_expression

    pk: list[str] = []
    unique_keys: list[dict[str, Any]] = []
    primary_parts: list[tuple[Any, Any, Any, Any]] = []
    try:
        # MySQL 8.0.13+ exposes EXPRESSION for functional indexes; older builds
        # lack the column — fall back to COLUMN_NAME only.
        try:
            cur.execute(
                """
                SELECT INDEX_NAME, COLUMN_NAME, SEQ_IN_INDEX, NON_UNIQUE, EXPRESSION
                FROM information_schema.STATISTICS
                WHERE TABLE_SCHEMA = %s
                  AND TABLE_NAME = %s
                  AND NON_UNIQUE = 0
                ORDER BY INDEX_NAME, SEQ_IN_INDEX
                """,
                (schema, table),
            )
            rows = cur.fetchall() or []
            has_expr = True
        except Exception as exc:  # noqa: BLE001 - a lost connection must not use this cursor
            # A dead connection cannot answer the plain query. A statement
            # timeout still can: older MySQL has no EXPRESSION column, and a
            # timeout of that probe is not a missing key (D469).
            if catalog_connection_is_dead(exc):
                raise
            cur.execute(
                """
                SELECT INDEX_NAME, COLUMN_NAME, SEQ_IN_INDEX, NON_UNIQUE
                FROM information_schema.STATISTICS
                WHERE TABLE_SCHEMA = %s
                  AND TABLE_NAME = %s
                  AND NON_UNIQUE = 0
                ORDER BY INDEX_NAME, SEQ_IN_INDEX
                """,
                (schema, table),
            )
            rows = [(*r, None) for r in (cur.fetchall() or [])]
            has_expr = False
        grouped: dict[str, dict[str, Any]] = {}
        for row in rows:
            idx_name, col, seq, non_unique = row[0], row[1], row[2], row[3]
            expr = row[4] if has_expr and len(row) > 4 else None
            key = str(idx_name)
            if key.upper() == "PRIMARY":
                primary_parts.append((col, seq, non_unique, expr))
            bucket = grouped.setdefault(
                key,
                {
                    "name": key,
                    "columns": [],
                    "primary": key.upper() == "PRIMARY",
                    "expression": "",
                    "expression_columns": [],
                    "case_insensitive": False,
                    "filter_predicate": "",
                },
            )
            if col:
                bucket["columns"].append(str(col))
            expr_text = str(expr or "").strip()
            if expr_text:
                bucket["expression"] = (
                    f"{bucket['expression']}; {expr_text}"
                    if bucket["expression"]
                    else expr_text
                )
                ci_cols = parse_case_insensitive_index_expression(expr_text)
                if ci_cols:
                    bucket["case_insensitive"] = True
                    for c in ci_cols:
                        if c not in bucket["expression_columns"]:
                            bucket["expression_columns"].append(c)
        for bucket in grouped.values():
            if bucket["primary"]:
                pk = list(bucket["columns"])
            unique_keys.append(bucket)
    except Exception as exc:  # noqa: BLE001 - the catalog error is the cause we report
        if _retry and reconnect is not None and catalog_failure_kind(exc) == "timeout":
            time.sleep(_CATALOG_RETRY_BACKOFF_SECONDS)
            try:
                fresh = reconnect()
            except Exception as again:  # noqa: BLE001 - the reconnect error is the cause
                logger.warning(
                    "MySQL unique-key catalog reconnect failed for %s.%s: %s",
                    schema, table, catalog_log_text(again),
                )
                return catalog_key_failure(again)
            return _mysql_fetch_unique_keys(fresh, schema, table, _retry=False)
        logger.warning("MySQL unique-key catalog unavailable for %s.%s: %s", schema, table, catalog_log_text(exc))
        return catalog_key_failure(exc)
    names = [col for col, _seq, _non_unique, _expr in primary_parts]
    primary_observed = all(
        isinstance(col, str)
        and bool(col.strip())
        and not isinstance(seq, bool)
        and str(seq) == str(index)
        and not isinstance(non_unique, bool)
        and str(non_unique) == "0"
        and not expr
        for index, (col, seq, non_unique, expr) in enumerate(primary_parts, 1)
    ) and len({name.lower() for name in names if isinstance(name, str)}) == len(names)
    return {
        "primary_key_columns": pk,
        "unique_keys": unique_keys,
        "primary_key_observed": primary_observed,
    }


def _sqlite_index_is_partial(row: Any) -> bool | None:
    """PRAGMA index_list partial bit. None when that column was not returned.

    A four-column row is an older or trimmed read. It is not proof the index
    is partial, and it is not proof the index is whole.
    """
    try:
        if len(row) < 5:
            return None
    except TypeError:
        return None
    raw = row[4]
    if raw is None:
        return None
    if isinstance(raw, bool):
        return raw
    try:
        return int(raw) == 1
    except (TypeError, ValueError):
        text = str(raw).strip().lower()
    if text in {"1", "true", "t", "yes", "y"}:
        return True
    if text in {"0", "false", "f", "no", "n"}:
        return False
    return None


def _sqlite_index_where(sql: str) -> str:
    """WHERE expression on a CREATE INDEX statement, or empty when absent.

    ``sqlite_master.sql`` is the statement SQLite stored. PRAGMA index_list
    only says the index is partial. The predicate is the WHERE at parenthesis
    depth 0, after the column list. A WHERE inside a quote or inside the
    indexed expression is not that clause.
    """
    text = (sql or "").strip()
    if text.endswith(";"):
        text = text[:-1].rstrip()
    if not text:
        return ""
    depth = 0
    in_squote = False
    in_dquote = False
    in_bracket = False
    where_at: int | None = None
    i = 0
    n = len(text)
    while i < n:
        ch = text[i]
        if in_squote:
            if ch == "'":
                if i + 1 < n and text[i + 1] == "'":
                    i += 2
                    continue
                in_squote = False
            i += 1
            continue
        if in_dquote:
            if ch == '"':
                if i + 1 < n and text[i + 1] == '"':
                    i += 2
                    continue
                in_dquote = False
            i += 1
            continue
        if in_bracket:
            if ch == "]":
                in_bracket = False
            i += 1
            continue
        if ch == "'":
            in_squote = True
        elif ch == '"':
            in_dquote = True
        elif ch == "[":
            in_bracket = True
        elif ch == "(":
            depth += 1
        elif ch == ")":
            if depth:
                depth -= 1
        elif (
            depth == 0
            and text[i : i + 5].upper() == "WHERE"
            and (i == 0 or not (text[i - 1].isalnum() or text[i - 1] == "_"))
        ):
            end = i + 5
            if end >= n or not (text[end].isalnum() or text[end] == "_"):
                where_at = end
        i += 1
    if where_at is None:
        return ""
    return text[where_at:].strip()


def _sqlite_index_sql(cur: Any, index_name: str) -> str:
    """CREATE INDEX text from sqlite_master, or empty when it was not read."""
    try:
        cur.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'index' AND name = ?",
            (index_name,),
        )
        row = cur.fetchone()
    except Exception as exc:  # noqa: BLE001 - log the scrubbed cause, not the raw traceback
        logger.debug("sqlite index sql unread: %s", catalog_log_text(exc))
        return ""
    if not row:
        return ""
    try:
        sql = row[0]
    except Exception:
        sql = None
    return str(sql or "")


_SQLITE_INDEX_SUFFIX_RE = re.compile(
    r"\s+(?:COLLATE\s+(?:\"(?:[^\"]|\"\")+\"|[A-Za-z_][\w$]*)|(?:ASC|DESC))\s*$",
    re.I,
)
_SQLITE_PLAIN_IDENT_RE = re.compile(
    r'^("(?:[^"]|"")+"|\[[^\]]+\]|`[^`]+`|[A-Za-z_][\w$]*)$'
)
_SQLITE_PURE_FOLD_RE = re.compile(
    r'^(?:lower|upper|casefold)\s*\(\s*"?[A-Za-z_][\w$]*"?\s*\)$',
    re.I,
)


def _sqlite_scan_quote(text: str, i: int, n: int, quote: str) -> int:
    """Index after a quoted span that starts at ``i``. ``quote`` is the opener."""
    i += 1
    while i < n:
        ch = text[i]
        if quote == '"' and ch == '"':
            if i + 1 < n and text[i + 1] == '"':
                i += 2
                continue
            return i + 1
        if quote == "'" and ch == "'":
            if i + 1 < n and text[i + 1] == "'":
                i += 2
                continue
            return i + 1
        if quote == "[" and ch == "]":
            return i + 1
        if quote == "`" and ch == "`":
            return i + 1
        i += 1
    return n


def _sqlite_index_key_parts(sql: str) -> list[str]:
    """Indexed expressions inside the first parenthesis list of CREATE INDEX.

    Empty when that list was not in the statement. A comma inside ``lower(a)``
    or inside a quote does not split the list.
    """
    text = (sql or "").strip()
    if text.endswith(";"):
        text = text[:-1].rstrip()
    if not text:
        return []
    depth = 0
    start: int | None = None
    i = 0
    n = len(text)
    while i < n:
        ch = text[i]
        if ch in {"'", '"', "[", "`"}:
            i = _sqlite_scan_quote(text, i, n, ch)
            continue
        if ch == "(":
            if depth == 0:
                start = i + 1
            depth += 1
        elif ch == ")":
            if depth == 1 and start is not None:
                return _sqlite_split_key_list(text[start:i])
            if depth:
                depth -= 1
        i += 1
    return []


def _sqlite_split_key_list(inner: str) -> list[str]:
    parts: list[str] = []
    buf: list[str] = []
    depth = 0
    i = 0
    n = len(inner)
    while i < n:
        ch = inner[i]
        if ch in {"'", '"', "[", "`"}:
            end = _sqlite_scan_quote(inner, i, n, ch)
            buf.append(inner[i:end])
            i = end
            continue
        if ch == "(":
            depth += 1
        elif ch == ")" and depth:
            depth -= 1
        elif ch == "," and depth == 0:
            part = "".join(buf).strip()
            if part:
                parts.append(part)
            buf = []
            i += 1
            continue
        buf.append(ch)
        i += 1
    part = "".join(buf).strip()
    if part:
        parts.append(part)
    return parts


def _sqlite_strip_index_suffix(part: str) -> str:
    text = (part or "").strip()
    while True:
        nxt = _SQLITE_INDEX_SUFFIX_RE.sub("", text).strip()
        if nxt == text:
            return text
        text = nxt


def _sqlite_plain_column(part: str) -> str | None:
    """Bare indexed column, or None when the part is an expression."""
    match = _SQLITE_PLAIN_IDENT_RE.match(_sqlite_strip_index_suffix(part))
    if not match:
        return None
    ident = match.group(1)
    if ident.startswith('"') and ident.endswith('"'):
        return ident[1:-1].replace('""', '"')
    if ident.startswith("[") and ident.endswith("]"):
        return ident[1:-1]
    if ident.startswith("`") and ident.endswith("`"):
        return ident[1:-1]
    return ident


def _sqlite_classify_key_parts(
    parts: list[str],
) -> tuple[list[str], list[str], str, bool] | None:
    """Split a key list into columns and pure ``lower``/``upper`` folds.

    None when a part is an expression this probe cannot evaluate. The caller
    must not publish the plain columns as if they were the whole unique key.
    """
    from services.type_system import parse_case_insensitive_index_expression

    if not parts:
        return None
    columns: list[str] = []
    expr_cols: list[str] = []
    exprs: list[str] = []
    folded = False
    for part in parts:
        core = _sqlite_strip_index_suffix(part)
        plain = _sqlite_plain_column(core)
        if plain:
            columns.append(plain)
            continue
        if _SQLITE_PURE_FOLD_RE.match(core):
            folded = True
            exprs.append(core)
            for col in parse_case_insensitive_index_expression(core):
                if col not in expr_cols:
                    expr_cols.append(col)
            continue
        return None
    return columns, expr_cols, "; ".join(exprs), folded


def _sqlite_xinfo_keys(rows: list[Any]) -> tuple[list[str], bool, bool]:
    """Plain columns, whether an expression key is present, and NOCASE.

    ``PRAGMA index_xinfo`` field 5 is 0 for the rowid companion. A shorter
    ``index_info`` row did not measure that bit or the collation, so a name
    stays a key column and NOCASE is not invented.
    """
    plain: list[str] = []
    has_expr = False
    nocase = False
    for info in rows or []:
        try:
            name = info[2]
        except Exception:
            continue
        is_key = True
        coll = ""
        if len(info) > 5 and info[5] is not None:
            try:
                is_key = int(info[5] or 0) == 1
            except (TypeError, ValueError):
                is_key = True
        if len(info) > 4 and info[4] is not None:
            coll = str(info[4]).strip().upper()
        if not is_key:
            continue
        if name is None or str(name).strip() == "":
            has_expr = True
            continue
        plain.append(str(name))
        if coll == "NOCASE":
            nocase = True
    return plain, has_expr, nocase


def _sqlite_fetch_unique_keys(
    cur: Any, table_quoted: str, info_rows: list[Any]
) -> dict[str, Any]:
    """Return SQLite PRIMARY KEY + UNIQUE indexes (enforced at write).

    A partial unique index still rejects a new duplicate, but only for rows
    that match its WHERE. The predicate comes from ``sqlite_master.sql`` when
    PRAGMA index_list says the index is partial. ``lower(email)`` and
    ``COLLATE NOCASE`` casefold like the engine. An expression this probe
    cannot evaluate stays on the key and is not reduced to its plain columns.
    The key stays enforced.
    """
    pk_ord: list[tuple[int, str]] = []
    observed = bool(info_rows)
    for row in info_rows or []:
        # PRAGMA table_info: cid, name, type, notnull, dflt_value, pk
        try:
            name, raw_flag = row[1], row[5]
            if (
                not isinstance(name, str)
                or not name.strip()
                or isinstance(raw_flag, bool)
                or not (
                    isinstance(raw_flag, int)
                    or (isinstance(raw_flag, str) and raw_flag.isdecimal())
                )
            ):
                observed = False
                continue
            pk_flag = int(raw_flag)
        except (IndexError, TypeError, ValueError, OverflowError):
            observed = False
            continue
        if pk_flag < 0:
            observed = False
            continue
        if pk_flag > 0:
            pk_ord.append((pk_flag, name))
    pk_ord.sort(key=lambda x: x[0])
    observed = (
        observed
        and [ordinal for ordinal, _name in pk_ord] == list(range(1, len(pk_ord) + 1))
        and len({name.casefold() for _ordinal, name in pk_ord}) == len(pk_ord)
    )
    pk_cols = [name for _, name in pk_ord]

    unique_keys: list[dict[str, Any]] = []
    if pk_cols:
        unique_keys.append(
            {
                "name": "PRIMARY",
                "columns": list(pk_cols),
                "primary": True,
                "expression": "",
                "expression_columns": [],
                "case_insensitive": False,
                "filter_predicate": "",
                "enforced": True,
            }
        )
    try:
        cur.execute(f"PRAGMA index_list({table_quoted})")
        for idx in cur.fetchall() or []:
            # seq, name, unique, origin, partial
            try:
                idx_name = str(idx[1])
                is_unique = int(idx[2] or 0) == 1
                origin = str(idx[3] or "").lower() if len(idx) > 3 else ""
                partial = _sqlite_index_is_partial(idx)
            except Exception:
                continue
            if not is_unique:
                continue
            # PK already covered via table_info.
            if origin == "pk":
                continue
            cur.execute(f"PRAGMA index_xinfo({quote_sql_identifier(idx_name)})")
            plain, has_expr, nocase = _sqlite_xinfo_keys(cur.fetchall() or [])
            if not plain and not has_expr:
                continue
            # partial is True only when PRAGMA measured it. The statement is
            # read once when the WHERE or an expression key has to be parsed.
            sql = ""
            if partial is True or has_expr:
                sql = _sqlite_index_sql(cur, idx_name)
            predicate = _sqlite_index_where(sql) if partial is True else ""
            cols = list(plain)
            expr_cols: list[str] = []
            expression = ""
            case_insensitive = nocase
            if has_expr:
                classified = _sqlite_classify_key_parts(_sqlite_index_key_parts(sql))
                if classified is None:
                    cols = []
                    case_insensitive = False
                    expression = " ".join(_sqlite_index_key_parts(sql))
                else:
                    cols, expr_cols, expression, folded = classified
                    case_insensitive = nocase or folded
            if not cols and not expr_cols and not has_expr:
                continue
            unique_keys.append(
                {
                    "name": idx_name,
                    "columns": cols,
                    "primary": False,
                    "expression": expression,
                    "expression_columns": expr_cols,
                    "case_insensitive": case_insensitive,
                    "filter_predicate": predicate,
                    "enforced": True,
                }
            )
    except Exception as exc:  # noqa: BLE001 - log the scrubbed cause, not the raw traceback
        logger.debug("sqlite unique index introspect failed: %s", catalog_log_text(exc))
    return {
        "primary_key_columns": pk_cols,
        "unique_keys": unique_keys,
        "primary_key_observed": observed,
    }
