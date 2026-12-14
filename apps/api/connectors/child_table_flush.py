"""CREATE + INSERT of normalize/hybrid child tables after the parent rows land.

Split out of ``writer_common`` under the Phase F8 module size freeze;
``writer_common`` re-exports :func:`flush_normalized_child_batches`.
"""

from __future__ import annotations

from typing import Any

from connectors.sql_identifiers import quote_sql_identifier, require_safe_identifier


def _forces_primary_key(cursor: Any) -> bool:
    from services.dest_require_primary_key import server_forces_primary_key_on

    return server_forces_primary_key_on(cursor)[0]


def _child_savepoint(cursor: Any, name: str) -> bool:
    """Open ``name``; False on an engine without savepoints (the old path)."""
    try:
        cursor.execute(f"SAVEPOINT {name}")
    except Exception:  # noqa: BLE001 - no savepoints: degrade to the unguarded insert
        return False
    return True


def _child_savepoint_end(cursor: Any, name: str, opened: bool, *, undo: bool = False) -> None:
    if not opened:
        return
    if undo:
        cursor.execute(f"ROLLBACK TO SAVEPOINT {name}")
    cursor.execute(f"RELEASE SAVEPOINT {name}")


def flush_normalized_child_batches(
    *,
    headers: list[str],
    data_rows: list[list[Any]],
    mappings: list[dict[str, Any]] | None,
    dest_db: str,
    create_table: bool = True,
    cursor: Any = None,
    sa_conn: Any = None,
    quote: str = "`",
    placeholder: str = "%s",
    schema: str | None = None,
    parent_rows_written: int | None = None,
) -> dict[str, Any]:
    """CREATE + INSERT child tables for normalize/hybrid array Map policies.

    Parent rows are written separately (JSON retained). Fail-closed when the
    operator chose normalize/hybrid without a valid ``child_table_spec``.

    Every caller commits the child rows only after this returns ok, so a cancel
    raised here discards them; it is polled before each per-row insert (D299)
    and labelled with ``parent_rows_written``. ``rows_written`` counts inserts
    that landed, never duplicates the replay skipped.
    """
    from connectors.salvage_cancel import RowCancelPoll
    from services.error_handling import TransferCancelled
    from services.structural_array import (
        array_strategy_gate_issues,
        build_normalized_child_batches,
    )

    known = set(headers or [])
    gate = array_strategy_gate_issues(mappings, known_source_columns=known)
    if gate:
        return {
            "ok": False,
            "rows_written": 0,
            "tables": [],
            "errors": gate,
        }
    batches, build_errors = build_normalized_child_batches(
        headers, data_rows, mappings, dest_db=dest_db
    )
    if build_errors:
        return {
            "ok": False,
            "rows_written": 0,
            "tables": [],
            "errors": build_errors,
        }
    if not batches:
        return {"ok": True, "rows_written": 0, "tables": [], "errors": []}

    written = 0
    tables: list[str] = []
    errors: list[str] = []
    cancel_poll = RowCancelPoll(parent_rows_written)

    def _qualified(name: str) -> str:
        safe = require_safe_identifier(name)
        qname = quote_sql_identifier(safe, quote)
        if schema:
            return f"{quote_sql_identifier(require_safe_identifier(schema), quote)}.{qname}"
        return qname

    for batch in batches:
        child = str(batch.get("child_table") or "")
        cols = list(batch.get("columns") or [])
        types = list(batch.get("ddl_types") or [])
        rows = list(batch.get("rows") or [])
        if not child or not cols or not rows:
            continue
        try:
            table_q = _qualified(child)
            col_q = ", ".join(quote_sql_identifier(c, quote) for c in cols)
            if create_table:
                # parent keys + ordinal: UNIQUE, or the PRIMARY KEY a forced-key
                # MySQL-family server demands (structural_array.child_table_key_ddl).
                from services.structural_array import child_table_key_ddl

                pk_n = max(1, int(batch.get("parent_key_count") or 1))
                forced = quote == "`" and cursor is not None and _forces_primary_key(cursor)
                body, width = child_table_key_ddl(cols, types, pk_n, quote=quote, forced_primary_key=forced)
                too_long = sum(1 for r in rows if width and any(len(str(v)) > width for v in r[:pk_n]))
                if too_long:
                    errors.append(f"child table {child!r}: {too_long} row(s) have a parent key longer than {width} characters, the widest PRIMARY KEY column this server allows")
                    return {"ok": False, "rows_written": written, "tables": tables, "errors": errors}
                ddl = f"CREATE TABLE IF NOT EXISTS {table_q} ({body})"
                if cursor is not None:
                    cursor.execute(ddl)
                elif sa_conn is not None:
                    import sqlalchemy as sa

                    sa_conn.execute(sa.text(ddl))
                else:
                    errors.append("no cursor/connection for child DDL")
                    return {"ok": False, "rows_written": written, "tables": tables, "errors": errors}

            ph = ", ".join([placeholder] * len(cols))
            insert_sql = f"INSERT INTO {table_q} ({col_q}) VALUES ({ph})"  # nosec B608
            from services.shape_contract import require_name_addressed_insert

            insert_sql = require_name_addressed_insert(insert_sql)
            cancel_poll.check()
            landed = 0
            if cursor is not None:
                batch_sp = _child_savepoint(cursor, "df_child_batch")
                try:
                    cursor.executemany(insert_sql, rows)
                    landed = len(rows)
                except Exception:  # noqa: BLE001 - any driver's batch error falls to the per-row salvage
                    # Fallback: ignore duplicate on at-least-once replay. The
                    # failed batch is undone first: some drivers keep the rows
                    # before the failure (and PostgreSQL aborts the transaction).
                    _child_savepoint_end(cursor, "df_child_batch", batch_sp, undo=True)
                    for row in rows:
                        cancel_poll.check()
                        row_sp = _child_savepoint(cursor, "df_child_row")
                        try:
                            cursor.execute(insert_sql, row)
                        except Exception as row_exc:
                            _child_savepoint_end(cursor, "df_child_row", row_sp, undo=True)
                            msg = str(row_exc).lower()
                            if "duplicate" in msg or "unique" in msg:
                                continue
                            raise
                        _child_savepoint_end(cursor, "df_child_row", row_sp)
                        landed += 1
                    batch_sp = False
                _child_savepoint_end(cursor, "df_child_batch", batch_sp)
            else:
                import sqlalchemy as sa

                named_ph = ", ".join(f":p{i}" for i in range(len(cols)))
                sql = f"INSERT INTO {table_q} ({col_q}) VALUES ({named_ph})"  # nosec B608
                sql = require_name_addressed_insert(sql)
                for row in rows:
                    cancel_poll.check()
                    params = {f"p{i}": v for i, v in enumerate(row)}
                    try:
                        sa_conn.execute(sa.text(sql), params)
                    except Exception as row_exc:
                        msg = str(row_exc).lower()
                        if "duplicate" in msg or "unique" in msg:
                            continue
                        raise
                    landed += 1
            written += landed
            tables.append(child)
        except TransferCancelled:
            raise
        except Exception as exc:  # noqa: BLE001 - returned as the writer's failure, caller rolls back
            errors.append(f"child table {child!r}: {exc}")
            return {
                "ok": False,
                "rows_written": written,
                "tables": tables,
                "errors": errors,
            }

    return {"ok": True, "rows_written": written, "tables": tables, "errors": errors}
