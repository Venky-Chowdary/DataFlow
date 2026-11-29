"""Owner decision R6 read-back: a destination's PRIMARY KEY and its indexes.

An append's new table must enforce no key and carry a plain non-unique index
on it; tests read that back from the destination catalog (SQLAlchemy
inspector), the same way on every engine.
"""

from __future__ import annotations

from typing import Any


def key_state(endpoint: Any) -> tuple[list[str], list[tuple[bool, list[str]]]]:
    """``(primary key columns, [(unique, columns), ...])``, lower-cased."""
    import sqlalchemy as sa

    from connectors.generic_sql import _engine
    from src.transfer.adapters import resolve_connector_config

    cfg = dict(resolve_connector_config(endpoint))
    engine = _engine(cfg)
    try:
        insp = sa.inspect(engine)
        table, schema = str(endpoint.table), (cfg.get("schema") or None)
        if insp.dialect.name == "sqlite":
            schema = None
        if insp.dialect.name == "oracle" and table.upper() in insp.get_table_names(schema=schema):
            table = table.upper()
        pk = [
            str(c).lower()
            for c in (insp.get_pk_constraint(table, schema=schema) or {}).get("constrained_columns")
            or []
        ]
        indexes = [
            (bool(i.get("unique")), [str(c).lower() for c in i.get("column_names") or []])
            for i in insp.get_indexes(table, schema=schema)
        ]
    finally:
        engine.dispose()
    return pk, indexes


def assert_key_indexed_not_enforced(endpoint: Any, key: list[str]) -> None:
    pk, indexes = key_state(endpoint)
    assert not pk, pk
    assert (False, [k.lower() for k in key]) in indexes, indexes
    assert not [c for unique, c in indexes if unique], indexes
