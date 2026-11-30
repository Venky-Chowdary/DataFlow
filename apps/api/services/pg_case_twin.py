"""A PostgreSQL destination named in another letter case than an existing table.

PostgreSQL folds an unquoted name to lower case, and DataFlow addresses its
tables quoted and case-exact (``connectors.sql_identifiers.quote_table_ref``,
QA D359). So a destination named ``RVUD_X`` when the schema already holds
``rvud_x`` (created unquoted, by hand or by another tool) is another relation:
the run would create a case-exact twin next to the table the operator meant,
land its rows there and go green. Before the case-exact change it failed with
"already exists".

Plan and Execute ask the same question here (one policy gate, R8) and refuse
before any write, naming both tables and the fix.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from typing import Any

logger = logging.getLogger(__name__)

GATE_ID = "g_destination_case_twin"
_PG = frozenset({"postgresql", "postgres", "timescaledb", "cockroachdb"})


def find_case_twin(cfg: Mapping[str, Any], table: str) -> tuple[str, str] | None:
    """``(schema, existing_name)`` when ``table`` is absent but differs only in case from one.

    ``None`` when the exact name exists, nothing matches, or more than one
    spelling exists (the operator's exact name then already picks one).
    """
    import sqlalchemy as sa

    from connectors.generic_sql import _engine
    from connectors.sql_identifiers import split_qualified_table

    schema, name = split_qualified_table(table, str(cfg.get("schema") or "").strip() or None)
    if not name:
        return None
    schema = schema or "public"
    stmt = sa.text(
        "SELECT c.relname FROM pg_catalog.pg_class c "
        "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = :s AND lower(c.relname) = lower(:t) "
        "AND c.relkind IN ('r', 'p', 'v', 'm', 'f')"
    )
    with _engine(dict(cfg)).connect() as conn:
        found = [str(r[0]) for r in conn.execute(stmt, {"s": schema, "t": name}).fetchall()]
    if name in found or len(found) != 1:
        return None
    return schema, found[0]


def refusal(table: str, schema: str, existing: str) -> str:
    return (
        f"Destination table '{table}' does not exist in schema '{schema}', but "
        f"'{existing}' does. PostgreSQL treats them as two tables here (Datawrap "
        f"addresses table names case-exact), so this run would create a second table "
        f"'{table}' next to '{existing}'. Nothing was written. To write into the existing "
        f"table, name it exactly '{existing}'; to create a separate table, choose a name "
        "that differs by more than letter case."
    )


def case_twin_gate(
    dest_type: str, table: str, cfg: Any, *, block_status: str
) -> dict[str, Any] | None:
    """The refusal as a policy gate, or ``None`` (not PostgreSQL, no twin, unreadable)."""
    if str(dest_type or "").strip().lower() not in _PG or not str(table or "").strip():
        return None
    if not isinstance(cfg, Mapping) or not (cfg.get("host") or cfg.get("connection_string")):
        return None
    try:
        twin = find_case_twin(cfg, str(table))
    except Exception:  # noqa: BLE001 - the destination probe reports reachability itself
        logger.warning("case-twin probe skipped for %s", table, exc_info=True)
        return None
    if twin is None:
        return None
    schema, existing = twin
    return {
        "id": GATE_ID,
        "status": block_status,
        "severity": "block",
        "message": refusal(str(table), schema, existing),
        "duration_ms": 0,
        "details": {"table": str(table), "existing_table": existing, "schema": schema,
                    "rule_id": "destination.case_twin"},
    }
