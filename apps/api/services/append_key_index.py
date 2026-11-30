"""Owner decision R6: an append's new table indexes its key without enforcing it.

Append keeps every version of a key (Airbyte incremental append, Fivetran
history-style loads). A table that ``incremental_append`` or
``full_refresh_append`` creates therefore gets no PRIMARY KEY or UNIQUE
constraint on its declared or catalog key, but a plain non-unique index on
those columns, so key lookups (Gate-8 read-back, the boundary-peer drop, an
operator's query) stay fast. A destination without secondary indexes gets
nothing, and the create certificate says so. Users who want one row per key
choose ``incremental_upsert``.

Only a create-new: an existing table is never altered (its CREATE plan has no
post-create statements), and one created earlier with a key keeps it.
"""

from __future__ import annotations

from typing import Any

#: Destinations that have secondary indexes (``services.secondary_indexes``).
INDEXED_DIALECTS = frozenset({"postgresql", "mysql", "sqlserver", "oracle", "sqlite"})
_NO_INDEX_RAW = frozenset({"redshift"})
INDEX_SUFFIX = "append_key_ix"

REASON_INDEXED = (
    "Owner decision R6: append keeps every version of a key, so the key ({cols}) is a "
    "plain non-unique index, not a PRIMARY KEY or UNIQUE constraint; key lookups stay "
    "fast. Use incremental_upsert to keep one row per key."
)
REASON_NO_INDEXES = (
    "Owner decision R6: append keeps every version of a key, so the key ({cols}) is not "
    "enforced. {dest} has no secondary indexes, so no index was created on it. Use "
    "incremental_upsert to keep one row per key."
)


def add_append_key_index(
    plan: Any,
    key_columns: list[str] | None,
    *,
    dest_dialect: str,
    raw_dialect: str = "",
    dest_table: str,
    dest_schema: str = "",
) -> Any:
    """Append the non-unique key index (or the reason there is none) to ``plan``."""
    from services.schema_fidelity import SchemaFidelityItem, _q
    from services.secondary_indexes import (
        IndexColumn,
        SourceIndex,
        SourceIndexes,
        canonical_dialect,
        plan_index_carry,
    )

    folded = {str(c).casefold(): str(c) for c in plan.dest_columns or []}
    cols: list[str] = []
    for raw in key_columns or []:
        name = folded.get(str(raw or "").strip().casefold()) if folded else str(raw or "").strip()
        if name and name not in cols:
            cols.append(name)
    if not cols or not dest_table:
        return plan
    shown = ", ".join(cols)
    dest = canonical_dialect(dest_dialect)
    if dest not in INDEXED_DIALECTS or str(raw_dialect or "").strip().lower() in _NO_INDEX_RAW:
        plan.report.items.append(SchemaFidelityItem(
            aspect="index", name=INDEX_SUFFIX, status="skipped",
            reason=REASON_NO_INDEXES.format(cols=shown, dest=raw_dialect or dest_dialect),
            source_detail=shown,
        ))
        return plan
    decisions = plan_index_carry(
        SourceIndexes(dialect=dest, status="measured", items=(
            SourceIndex(name=INDEX_SUFFIX, columns=tuple(IndexColumn(c) for c in cols)),
        )),
        dest_dialect=dest, dest_table=dest_table, dest_schema=dest_schema,
        column_map={c: c for c in cols}, quote=lambda ident: _q(ident, dest),
    )
    decision = decisions[0] if decisions else None
    if decision is None or not decision.carried:
        plan.report.items.append(SchemaFidelityItem(
            aspect="index", name=INDEX_SUFFIX, status="unsupported",
            reason=(decision.reason if decision else "No index decision was made.")
            + " " + REASON_NO_INDEXES.format(cols=shown, dest=dest),
            source_detail=shown,
        ))
        return plan
    plan.post_create_sql = [*plan.post_create_sql, decision.dest_sql]
    plan.report.items.append(SchemaFidelityItem(
        aspect="index", name=INDEX_SUFFIX, status="carried",
        reason=REASON_INDEXED.format(cols=shown), source_detail=shown,
        dest_ddl=decision.dest_sql,
    ))
    return plan
