"""Live query / sample / result-analysis tools for Datawrap Pilot.

Never invent SQL results. Paths:
  saved connector → read-only check → query_router._run_query → result_store
  follow-ups → result_store.resolve → real profile / filter algorithms
"""

from __future__ import annotations

import logging
import math
import re
from collections import Counter
from datetime import date
from decimal import Decimal
from typing import Any

from .schema_tools import AmbiguousConnectorError, _safe_connector, list_connector_objects

_SAFE_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){0,2}$")
_DEFAULT_SAMPLE = 25
_MAX_SAMPLE = 100
_MAX_QUERY_ROWS = 10_000
# Name resolution reads the inventory to decide whether a table exists, so it
# asks for far more than a chat reply would ever print. Enterprise schemas with
# thousands of objects are ordinary.
_RESOLVE_INVENTORY_LIMIT = 100_000
_MISSING_TABLE_RE = re.compile(
    r"(?:undefinedtable|does not exist|doesn't exist|unknown relation|"
    r"no such table|invalid object name|relation\s+[\"'].+[\"']\s+does not exist|"
    r"table .+ (?:doesn't|does not) exist)",
    re.I,
)


def _object_names_from_list(listed: Any) -> list[str]:
    objs = []
    if getattr(listed, "success", False) and isinstance(listed.output, dict):
        objs = listed.output.get("objects") or listed.output.get("tables") or []
    names: list[str] = []
    for o in objs:
        if isinstance(o, dict):
            n = o.get("name") or o.get("table") or o.get("id")
            if n:
                names.append(str(n))
        elif isinstance(o, str):
            names.append(o)
    return names


def _listing_failure(listed: Any) -> str:
    """The classified reason a catalog listing failed, or ``""``."""
    output = getattr(listed, "output", None)
    if getattr(listed, "success", True) or not isinstance(output, dict):
        return ""
    if output.get("connected") is not False:
        return ""
    return str(output.get("message") or getattr(listed, "error", "") or "")


def _relations_not_listed(hints: list[str], listed: list[str]) -> list[str]:
    """FROM/JOIN relations absent from the role's own catalog listing."""
    known = {n.lower() for n in listed} | {n.lower().split(".")[-1] for n in listed}
    return [h for h in hints if h and h.lower() not in known and h.lower().split(".")[-1] not in known]


def _is_relational_connector(conn: dict[str, Any]) -> bool:
    """True for SQL connectors, where a dot separates schema from table.

    File, search and stream connectors name objects like ``orders.csv``.
    """
    from src.transfer.connector_capabilities import resolve_driver_type

    ctype = str(conn.get("type") or conn.get("format") or "").lower()
    return bool(ctype) and resolve_driver_type(ctype) not in _BATCH_SAMPLE_DRIVERS


def resolve_table_name(
    conn: dict[str, Any],
    table: str,
    *,
    connector_name: str = "",
) -> tuple[str | None, str | None, list[str]]:
    """Exact / case-insensitive / fuzzy table resolve against live inventory.

    Returns ``(resolved_name, note, candidates)``.
    ``resolved_name`` None means ask the operator (candidates listed).
    """
    import difflib

    wanted = (table or "").strip()
    if not wanted:
        return None, None, []
    # ``file.xlsx#Data`` names a sheet. Fuzzy-matching the whole string to
    # ``file.xlsx`` dropped the sheet and read a different object.
    sheet = ""
    if "#" in wanted:
        wanted, sheet = wanted.split("#", 1)
        wanted = wanted.strip()
        sheet = sheet.strip()
        if not wanted:
            return None, None, []
    # Resolution is not a display concern: ask for the whole inventory rather
    # than the page size a chat reply would render.
    listed = list_connector_objects(
        connector_id=str(conn.get("id") or conn.get("_id") or ""),
        connector_name=str(conn.get("name") or connector_name or ""),
        limit=_RESOLVE_INVENTORY_LIMIT,
    )
    names = _object_names_from_list(listed)
    if not names:
        shown = f"{wanted}#{sheet}" if sheet else wanted
        return shown, None, []
    truncated = bool((getattr(listed, "output", None) or {}).get("truncated"))
    lower_map = {n.lower(): n for n in names}
    def _with_sheet(name: str) -> str:
        return f"{name}#{sheet}" if sheet else name

    if wanted in names:
        return _with_sheet(wanted), None, names
    if wanted.lower() in lower_map:
        resolved = lower_map[wanted.lower()]
        note = f"Using `{resolved}` (matched case-insensitively)." if resolved != wanted else None
        return _with_sheet(resolved), note, names
    if "." in wanted and not sheet and _is_relational_connector(conn):
        # D92 — ``schema.table`` is an exact address. Matching its bare table
        # (or a fuzzy neighbour) to a same-named object in another schema
        # sampled a decoy; an inventory that lists only the default schema is
        # not evidence the qualified table is absent, so the read decides.
        return wanted, None, names
    # Unqualified vs schema.table
    bare = wanted.split(".")[-1].lower()
    bare_hits = [n for n in names if n.split(".")[-1].lower() == bare]
    if len(bare_hits) == 1:
        return _with_sheet(bare_hits[0]), f"Using `{bare_hits[0]}`.", names
    # A named sheet that did not match a real object is not a typo of another
    # file. Substituting the closest workbook would drop the sheet.
    if sheet:
        return None, None, names[:12]
    close = difflib.get_close_matches(wanted.lower(), list(lower_map.keys()), n=5, cutoff=0.72)
    if len(close) == 1:
        resolved = lower_map[close[0]]
        return resolved, f"Using `{resolved}` (closest match to `{wanted}`).", names
    if close:
        return None, None, [lower_map[c] for c in close]
    if truncated:
        # An incomplete inventory is not evidence of absence. Hand the operator's
        # name straight through and let the read itself be the authority, the
        # same way an unlistable connector is treated above.
        return wanted, None, []
    return None, None, names[:12]


def _tool_result(name: str, *, success: bool, output: Any = None, error: str = ""):
    from .tools import ToolResult

    return ToolResult(name=name, success=success, output=output, error=error)


def _is_sqlserver_family(dialect: str) -> bool:
    from src.transfer.connector_capabilities import resolve_driver_type

    return bool(dialect) and resolve_driver_type(dialect) == "sqlserver"


def _quote_ident(name: str, dialect: str) -> str:
    parts = name.split(".")
    d = (dialect or "").lower()
    if d in {"mysql", "mariadb", "tidb"}:
        return ".".join(f"`{p}`" for p in parts)
    if d in {"mssql", "sqlserver"} or _is_sqlserver_family(d):
        # Every SQL Server spelling (azure_sql, sql_server): brackets read the
        # same under any QUOTED_IDENTIFIER, and the plan sample's DATETIME2(7)
        # projection recognises them (D372).
        return ".".join(f"[{p}]" for p in parts)
    return ".".join(f'"{p}"' for p in parts)


# Document / object engines. Their readers live in batch_readers. Sending them
# through ``SELECT … LIMIT`` makes preflight report "no source sample" for
# every transfer that starts there.
_BATCH_SAMPLE_DRIVERS = frozenset({
    "elasticsearch",
    "opensearch",
    "qdrant",
    "kafka",
    "neo4j",
    "redis",
    "s3",
    "gcs",
    "adls",
    # The same object payload over another transport. It fell through to the
    # SQL path and failed "SQLAlchemy dialect for 'sftp'" (D62 sibling).
    "sftp",
    "dynamodb",
    # Sampled by its engine reader on the BigQuery API client test_connector
    # and list use. The SQL path needs a SQLAlchemy dialect the image does not
    # ship and failed "driver not installed" on a connector that tested (D314).
    "bigquery",
})


def _samples_through_reader(driver: str) -> bool:
    """A sample of a non-SQL source is one bounded page from its engine reader.

    SaaS and SDK sources (HubSpot, Stripe, Airtable ...) have no SQL dialect.
    Their sample went through the query console's extract, which pages the
    whole object (up to 50,000 rows with every described property) before
    keeping ``limit`` rows, so a HubSpot contacts sample ran past the tool's
    45 s deadline and blamed the host (D270). The reader takes the limit.
    """
    if driver in _BATCH_SAMPLE_DRIVERS:
        return True
    from services.query_extract import connector_queryable_via_extract

    return connector_queryable_via_extract(driver)


def _object_name_ok(table: str, *, batch: bool) -> bool:
    """SQL idents stay strict. Object keys may contain ``-`` and ``/``."""
    if not table or len(table) > 1024:
        return False
    if batch:
        return not any(ord(ch) < 32 or ch in "\"';" for ch in table)
    return bool(_SAFE_IDENT.match(table))


def _sample_sql(table: str, dialect: str, limit: int) -> str:
    from services.dialect_profiles import sample_select_sql

    return sample_select_sql(dialect, _quote_ident(table, dialect), limit)


def _sample_batch_source(
    conn: dict[str, Any],
    table: str,
    limit: int,
) -> tuple[list[dict[str, Any]], list[str], dict[str, str]]:
    """One page from the engine reader. Empty is an empty sample, not a SQL error."""
    from src.transfer.adapters import resolve_connector_config
    from src.transfer.connector_capabilities import resolve_driver_type
    from src.transfer.stream import _read_batch, _source_name, _unwrap_read

    from .schema_tools import _endpoint_from_connector

    endpoint = _endpoint_from_connector(conn, table)
    src_type = resolve_driver_type(str(endpoint.format or ""))
    cfg = resolve_connector_config(endpoint)
    name = _source_name(endpoint) or table
    if src_type == "kafka":
        # The transfer reader joins the pipeline group. After a load that
        # offset is the end of the topic, so a sample came back with 0 rows.
        from connectors.kafka_reader import sample_topic_batch

        probe = sample_topic_batch(cfg=cfg, topic=name, limit=limit)
    else:
        probe, _cursor = _unwrap_read(
            _read_batch(
                src_type,
                cfg,
                name,
                None,
                0,
                limit,
                database=str(cfg.get("database") or ""),
            )
        )
    from services.value_serializer import operator_cell

    columns = [str(h) for h in (probe.headers or [])]
    # Reader rows are wire cells. Shown as-is the operator read NULL as the
    # literal ``__DF_SQL_NULL__`` (D62); the SQL sample path returns JSON null.
    rows = [
        {c: operator_cell(v) for c, v in zip(columns, row)}
        for row in (probe.rows or [])[:limit]
    ]
    native = {}
    meta = getattr(probe, "meta", None) or {}
    if isinstance(meta, dict):
        raw = meta.get("native_types") or meta.get("schema") or {}
        if isinstance(raw, dict):
            native = raw
    schema = {c: str(native.get(c) or "string") for c in columns}
    return rows, columns, schema


def _is_nullish(v: Any) -> bool:
    """SQL NULL / absent only. ``''``, whitespace, ``0`` and ``False`` are values.

    ``__DF_SQL_NULL__`` used to look like a value, so a column with seven
    SQL NULLs profiled at null_rate 0.0. Counting ``''`` as NULL was the
    opposite error: a column holding empty strings reported a null rate it
    does not have (D62). Blank cells are counted on their own (``empty``).
    """
    from services.value_serializer import is_missing_sentinel, is_reader_null_cell

    return v is None or is_missing_sentinel(v) or is_reader_null_cell(v)


def _is_blank(v: Any) -> bool:
    return isinstance(v, str) and not v.strip()


def _try_float(v: Any) -> Decimal | None:
    """Same decimal the write path would bind — never ``replace(",", "")``.

    Locale money keeps exact scale. Auto ``1,234`` / ``1.234`` return None.
    IEEE ``float(dec)`` collapsed 2**53+1 against 2**53 in Pilot compare.
    """
    from services.transform_engine import decimal_wire_value

    return decimal_wire_value(v)


def _try_bool(v: Any) -> bool | None:
    """True/False when the write path would bind this cell as a boolean.

    Informal ``yes``/``on``/``y`` invent truth the boolean transform refuses.
    Native 0/1 integers stay numbers — they are not a boolean wire.
    """
    if isinstance(v, bool):
        return v
    if not isinstance(v, str):
        return None
    from services.transform_engine import apply_transform

    parsed, err = apply_transform(v.strip(), "boolean")
    if err or parsed is None:
        return None
    return bool(parsed)


def _try_datetime(v: Any) -> bool:
    """True when the write path would bind this cell as a date/datetime.

    Dual MDY+DMY strptime used to call ``01/02/2024`` a date. Auto cannot
    bind that cell, so a Pilot profile that labeled the column datetime
    invented a calendar the write refuses.
    """
    if isinstance(v, date):
        return True
    if not isinstance(v, str):
        return False
    s = v.strip()
    if len(s) < 8:
        return False
    from services.transform_engine import apply_transform

    parsed, err = apply_transform(s, "datetime")
    return parsed is not None and not err


def _infer_kind(non_null: list[Any]) -> str:
    if not non_null:
        return "empty"
    n = len(non_null)
    floats = sum(1 for v in non_null if _try_float(v) is not None)
    ints = sum(
        1
        for v in non_null
        if (f := _try_float(v)) is not None and f == f.to_integral_value()
    )
    bools = sum(1 for v in non_null if _try_bool(v) is not None)
    dates = sum(1 for v in non_null if _try_datetime(v))
    threshold = max(1, int(math.ceil(n * 0.8)))
    if bools >= threshold and floats < threshold:
        return "boolean"
    if ints >= threshold:
        return "integer"
    if floats >= threshold:
        return "number"
    if dates >= threshold:
        return "datetime"
    return "string"


def _numeric_stats(vals: list[Decimal]) -> dict[str, Any]:
    if not vals:
        return {}
    n = len(vals)
    s = sum(vals)
    mean = s / n
    var = sum((x - mean) ** 2 for x in vals) / n
    ordered = sorted(vals)
    mid = n // 2
    if n % 2:
        p50 = ordered[mid]
    else:
        p50 = (ordered[mid - 1] + ordered[mid]) / 2
    stdev = var.sqrt() if isinstance(var, Decimal) else math.sqrt(var)
    return {
        "min": ordered[0],
        "max": ordered[-1],
        "mean": round(mean, 6),
        "stdev": round(stdev, 6),
        "p50": p50,
    }


def _analyze_rows(rows: list[dict[str, Any]], columns: list[str]) -> dict[str, Any]:
    """Column profile from real sampled values — no invented cells."""
    profiles: list[dict[str, Any]] = []
    n_rows = len(rows)
    for col in columns[:40]:
        vals = [r.get(col) for r in rows]
        present = [v for v in vals if not _is_nullish(v)]
        nulls = n_rows - len(present)
        empties = sum(1 for v in present if _is_blank(v))
        # Type, distinct and top values read the cells that carry a value.
        non_null = [v for v in present if not _is_blank(v)]
        kind = _infer_kind(non_null)
        distinct = len({str(v) for v in non_null})
        # Top values by frequency
        top: list[dict[str, Any]] = []
        if non_null:
            counts = Counter(str(v) if not isinstance(v, (int, float, bool)) else v for v in non_null)
            for val, cnt in counts.most_common(5):
                s = str(val)
                if len(s) > 80:
                    s = s[:77] + "…"
                top.append({"value": s, "count": cnt})
        # Examples (first distinct)
        sample: list[str] = []
        seen: set[str] = set()
        for v in non_null:
            s = str(v)
            if len(s) > 80:
                s = s[:77] + "…"
            if s in seen:
                continue
            seen.add(s)
            sample.append(s)
            if len(sample) >= 3:
                break

        col_prof: dict[str, Any] = {
            "column": col,
            "non_null": len(present),
            "nulls": nulls,
            "empty_strings": empties,
            "null_rate": round(nulls / n_rows, 4) if n_rows else 0.0,
            "distinct_in_sample": distinct,
            "cardinality_ratio": round(distinct / len(non_null), 4) if non_null else 0.0,
            "inferred_kind": kind,
            "examples": sample,
            "top_values": top,
        }
        if kind in {"integer", "number"}:
            nums = [f for v in non_null if (f := _try_float(v)) is not None]
            col_prof["numeric"] = _numeric_stats(nums)
        if kind == "string":
            lengths = [len(str(v)) for v in non_null]
            if lengths:
                col_prof["string"] = {
                    "min_len": min(lengths),
                    "max_len": max(lengths),
                    "avg_len": round(sum(lengths) / len(lengths), 2),
                }
        if kind == "boolean":
            truths = sum(1 for v in non_null if _try_bool(v) is True)
            col_prof["boolean"] = {
                "true": truths,
                "false": len(non_null) - truths,
            }
        profiles.append(col_prof)

    null_heavy = [p["column"] for p in profiles if p["null_rate"] >= 0.25]
    high_card = [
        p["column"]
        for p in profiles
        if p["cardinality_ratio"] >= 0.9 and p["non_null"] >= 5
    ]
    return {
        "row_count_sampled": n_rows,
        "column_count": len(columns),
        "columns": profiles,
        "signals": {
            "null_heavy_columns": null_heavy[:12],
            "high_cardinality_columns": high_card[:12],
        },
    }


def _store_result(
    *,
    rows: list[dict[str, Any]],
    columns: list[str],
    column_schema: Any,
    meta: dict[str, Any],
    session_id: str = "",
    source: str = "",
) -> str:
    from .result_store import get_result_store

    schema = column_schema if isinstance(column_schema, dict) else {}
    return get_result_store().put(
        rows=rows,
        columns=columns,
        column_schema=schema,
        meta=meta,
        session_id=session_id,
        source=source,
    )


def sample_connector_object(
    connector_id: str = "",
    connector_name: str = "",
    table: str = "",
    limit: int = _DEFAULT_SAMPLE,
    analyze: bool = True,
    session_id: str = "",
    full_rows: bool = False,
):
    """Sample rows from a saved-connector table/collection (read-only).

    ``rows`` is a display preview of at most 25 rows. ``full_rows=True``
    returns every sampled row up to ``limit`` instead: the plan's gates judge
    the rows they asked for, and a 25-row preview silently hid a bad value in
    rows 26..limit from them (D189).
    """
    tool = "sample_connector_object"
    table = (table or "").strip()
    if not table:
        return _tool_result(
            tool,
            success=False,
            error=(
                "Provide a table, collection, topic, index, or object name."
            ),
        )
    limit = max(1, min(int(limit or _DEFAULT_SAMPLE), _MAX_SAMPLE))
    conn, err = _safe_connector(connector_id, connector_name, tool)
    if err:
        return err

    from src.transfer.connector_capabilities import resolve_driver_type

    ctype = str(conn.get("type") or conn.get("format") or "").lower()
    driver = resolve_driver_type(ctype)
    from src.transfer.connector_capabilities import get_capabilities

    caps = get_capabilities(driver)
    if caps.get("dest_only") and not caps.get("read"):
        # No reader exists, so the SQL query path would fail with a missing
        # dialect instead of the real limit (D242).
        return _tool_result(
            tool,
            success=False,
            error=(
                f"**{conn.get('name') or driver}** is a {driver} connector, which "
                "Datawrap supports as destination-only: it has no reader, so there "
                f'are no rows to sample. Its object count works: "count {table} on '
                f'{conn.get("name") or "this connector"}".'
            ),
        )
    batch_source = _samples_through_reader(driver)
    if not _object_name_ok(table, batch=batch_source):
        return _tool_result(
            tool,
            success=False,
            error=(
                "Provide a simple table/collection name "
                "(letters, numbers, underscore, optional schema.table)."
                if not batch_source
                else "That object name has quotes, a semicolon, or a control character."
            ),
        )
    cid = str(conn.get("id") or conn.get("_id") or "")
    resolve_note = None
    try:
        from services.connector_access import caller_workspace_id
        from services.connector_store import get_connector
        from src.routers.query_router import QueryExecuteRequest, _run_query

        saved = get_connector(cid, workspace_id=caller_workspace_id() or None)
        if not saved:
            return _tool_result(tool, success=False, error="Connector not found in store.")

        resolved, resolve_note, candidates = resolve_table_name(
            conn, table, connector_name=str(conn.get("name") or connector_name or ""),
        )
        if resolved is None:
            shown = ", ".join(f"`{n}`" for n in (candidates or [])[:12])
            more = f" (+{len(candidates) - 12} more)" if candidates and len(candidates) > 12 else ""
            label = conn.get("name") or "this connector"
            if candidates:
                return _tool_result(
                    tool,
                    success=False,
                    error=(
                        f"No table `{table}` on **{label}**. "
                        f"Did you mean {shown}{more}? "
                        f'Example: "sample {candidates[0]} on {label}".'
                    ),
                )
            return _tool_result(
                tool,
                success=False,
                error=(
                    f"No table `{table}` on **{label}**, and I could not list objects. "
                    f'Ask "list tables on {label}".'
                ),
            )
        table = resolved

        if batch_source:
            rows, columns, schema = _sample_batch_source(conn, table, limit)
            preview_rows = rows if full_rows else rows[: min(limit, 25)]
            meta = {
                "connector_id": cid,
                "connector_name": conn.get("name"),
                "type": ctype,
                "table": table,
                "limit": limit,
                "truncated": len(rows) >= limit or len(preview_rows) < len(rows),
                "column_type_source": "reader",
            }
            if resolve_note:
                meta["resolve_note"] = resolve_note
            result_id = _store_result(
                rows=rows,
                columns=columns,
                column_schema=schema,
                meta=meta,
                session_id=session_id,
                source=tool,
            )
            out = {
                **meta,
                "result_id": result_id,
                "columns": columns,
                "column_schema": schema,
                "row_count": len(rows),
                "rows": preview_rows,
                "read_only": True,
            }
            if analyze and rows:
                out["analysis"] = _analyze_rows(rows, columns)
            return _tool_result(tool, success=True, output=out)

        if ctype == "mongodb":
            body = QueryExecuteRequest(
                connector_id=cid,
                query="{}",
                collection=table,
                limit=limit,
            )
        else:
            body = QueryExecuteRequest(
                connector_id=cid,
                query=_sample_sql(table, ctype, limit),
                limit=limit,
            )
        # The sample feeds Map and the preflight gates: JSON cells as their
        # document text, as the Execute reader carries them (D207).
        rows, columns, schema, truncated = _run_query(
            saved, body, json_engine_text=True, plan_sample=True
        )
        preview_rows = rows if full_rows else rows[: min(limit, 25)]
        meta = {
            "connector_id": cid,
            "connector_name": conn.get("name"),
            "type": ctype,
            "table": table,
            "limit": limit,
            "truncated": truncated or len(rows) >= limit,
        }
        if resolve_note:
            meta["resolve_note"] = resolve_note
        result_id = _store_result(
            rows=rows,
            columns=columns,
            column_schema=schema,
            meta=meta,
            session_id=session_id,
            source=tool,
        )
        out: dict[str, Any] = {
            **meta,
            "result_id": result_id,
            "columns": columns,
            "column_schema": schema,
            "row_count": len(rows),
            "rows": preview_rows,
            "read_only": True,
        }
        if analyze and rows:
            out["analysis"] = _analyze_rows(rows, columns)
        return _tool_result(tool, success=True, output=out)
    except AmbiguousConnectorError as exc:
        return _tool_result(tool, success=False, error=exc.message)
    except Exception as exc:
        logging.getLogger(__name__).warning("sample_connector_object failed: %s", exc, exc_info=True)
        msg = str(exc)
        if _MISSING_TABLE_RE.search(msg):
            try:
                _, _, candidates = resolve_table_name(
                    conn, table, connector_name=str(conn.get("name") or connector_name or ""),
                )
            except Exception:
                candidates = []
            label = conn.get("name") or "this connector"
            if candidates:
                shown = ", ".join(f"`{n}`" for n in candidates[:12])
                return _tool_result(
                    tool,
                    success=False,
                    error=(
                        f"No table `{table}` on **{label}**. "
                        f"Which table? {shown}. "
                        f'Example: "sample {candidates[0]} on {label}".'
                    ),
                )
            return _tool_result(
                tool,
                success=False,
                error=(
                    f"No table `{table}` on **{label}**. "
                    f'Ask "list tables on {label}" to see what is available.'
                ),
            )
        from services.excel_parser import explain_unreadable_file

        explained = explain_unreadable_file(exc)
        if explained != str(exc) or explained.startswith("This "):
            return _tool_result(tool, success=False, error=explained)
        return _tool_result(tool, success=False, error=f"Sample failed: {exc}")


def run_connector_query(
    connector_id: str = "",
    connector_name: str = "",
    query: str = "",
    collection: str = "",
    limit: int = _MAX_QUERY_ROWS,
    analyze: bool = False,
    session_id: str = "",
):
    """Execute a read-only SQL / Mongo query on a saved connector."""
    tool = "run_query"
    sql = (query or "").strip()
    if not sql:
        return _tool_result(tool, success=False, error="Provide a read-only SQL SELECT (or Mongo JSON filter).")

    conn, err = _safe_connector(connector_id, connector_name, tool)
    if err:
        return err

    ctype = str(conn.get("type") or conn.get("format") or "").lower()
    cid = str(conn.get("id") or conn.get("_id") or "")
    requested = int(limit or 1000)
    limit = max(1, min(requested, _MAX_QUERY_ROWS))
    clipped = requested > limit

    try:
        from services.connector_access import caller_workspace_id
        from services.connector_store import get_connector
        from src.routers.query_router import (
            QueryExecuteRequest,
            _is_safe_sql,
            _run_query,
            sql_refusal_message,
        )

        saved = get_connector(cid, workspace_id=caller_workspace_id() or None)
        if not saved:
            return _tool_result(tool, success=False, error="Connector not found in store.")

        if ctype == "mongodb":
            body = QueryExecuteRequest(
                connector_id=cid,
                query=sql,
                collection=(collection or "").strip(),
                limit=limit,
            )
        else:
            if not _is_safe_sql(sql):
                return _tool_result(
                    tool,
                    success=False,
                    error=sql_refusal_message(sql),
                )
            # Phase D6 — refuse invented identifiers (LLM cannot probe arbitrary columns).
            head = sql.lstrip().split(None, 1)[0].lower() if sql.strip() else ""
            if head in ("select", "with"):
                try:
                    from services.copilot_sql_guard import (
                        assert_identifiers_allowed,
                        schema_allowlist,
                    )
                    from .schema_tools import introspect_connector_table

                    listed = list_connector_objects(connector_id=cid, connector_name="")
                    failed_listing = _listing_failure(listed)
                    if failed_listing:
                        # ERR-22: a refused login is reported as the login, not
                        # as "Schema allow-list unavailable".
                        return _tool_result(tool, success=False, error=failed_listing)
                    table_names = _object_names_from_list(listed)
                    columns: list[Any] = []
                    # Introspect every FROM/JOIN relation, not just the first:
                    # joins and post-introspect queries (R24) need columns from
                    # each referenced table in the allow-list. The collection
                    # hint still wins when the operator names one.
                    table_hints: list[str] = []
                    hint = (collection or "").strip()
                    if hint:
                        table_hints.append(hint)
                    table_hints.extend(
                        m.group(1)
                        for m in re.finditer(
                            r"\b(?:from|join)\s+([A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)?)",
                            sql,
                            re.I,
                        )
                    )
                    seen_hints: set[str] = set()
                    for table_hint in table_hints:
                        key = table_hint.lower()
                        if key in seen_hints:
                            continue
                        seen_hints.add(key)
                        try:
                            sch = introspect_connector_table(
                                conn, table_hint, purpose="source"
                            )
                            columns.extend(list(sch.get("columns") or []))
                        except Exception as exc:
                            _LOG = logging.getLogger(__name__)
                            _LOG.info(
                                "copilot sql guard introspect skipped for %s: %s",
                                table_hint,
                                exc,
                            )
                    allowed = schema_allowlist(columns, table_names)
                    try:
                        assert_identifiers_allowed(sql, allowed=allowed, dialect=ctype)
                    except ValueError as refused:
                        quoted = re.findall(r'\b(?:from|join)\s+[`"\[]([^`"\]]+)[`"\]]', sql, re.I)
                        # With nothing listed at all (a role that can read no
                        # table) every relation the SQL names is unseen.
                        unseen = [
                            t for t in _relations_not_listed(table_hints + quoted, table_names)
                            if not allowed or t.lower().split(".")[-1] in str(refused).lower()
                        ]
                        if not unseen:
                            raise
                        # ERR-22: a table the role cannot see is named as such,
                        # not as "identifiers not in introspected schema".
                        from services.error_taxonomy import DatawrapError, classify

                        named = classify(
                            DatawrapError("object.table_not_visible", object={"table": unseen[0]}),
                            side="query", engine=ctype,
                        )
                        return _tool_result(tool, success=False, error=named.text if named else str(refused))
                except ValueError as exc:
                    return _tool_result(tool, success=False, error=str(exc))
            body = QueryExecuteRequest(connector_id=cid, query=sql, limit=limit)

        rows, columns, schema, truncated = _run_query(saved, body)
        preview_rows = rows[: min(25, len(rows))]
        meta = {
            "connector_id": cid,
            "connector_name": conn.get("name"),
            "type": ctype,
            "query": sql,
            "collection": collection or None,
            "limit": limit,
            "truncated": bool(truncated) or len(rows) >= limit or clipped,
        }
        result_id = _store_result(
            rows=rows,
            columns=columns,
            column_schema=schema,
            meta=meta,
            session_id=session_id,
            source=tool,
        )
        out: dict[str, Any] = {
            **meta,
            "result_id": result_id,
            "columns": columns,
            "column_schema": schema,
            "row_count": len(rows),
            "rows": preview_rows,
            "read_only": True,
        }
        if analyze and rows:
            out["analysis"] = _analyze_rows(rows, columns)
        return _tool_result(tool, success=True, output=out)
    except AmbiguousConnectorError as exc:
        return _tool_result(tool, success=False, error=exc.message)
    except Exception as exc:
        logging.getLogger(__name__).warning("run_query failed: %s", exc, exc_info=True)
        detail = str(exc)
        if hasattr(exc, "detail"):
            detail = str(getattr(exc, "detail"))
        if getattr(exc, "envelope", None):
            # Classified (services.error_taxonomy): the same words as the Query page.
            return _tool_result(tool, success=False, error=detail)
        return _tool_result(tool, success=False, error=f"Query failed: {detail}")


def analyze_stored_result(
    result_id: str = "",
    session_id: str = "",
    column: str = "",
):
    """Re-profile a stored sample/query result (follow-up without re-query)."""
    tool = "analyze_result"
    from .result_store import get_result_store

    store = get_result_store()
    doc = store.resolve(result_id=result_id, session_id=session_id)
    if not doc:
        return _tool_result(
            tool,
            success=False,
            error=store.explain_miss(result_id=result_id, session_id=session_id),
        )
    rows = list(doc.get("rows") or [])
    columns = list(doc.get("columns") or [])
    if column:
        col = column.strip()
        # Case-insensitive column match
        match = next((c for c in columns if c.lower() == col.lower()), None)
        if not match:
            return _tool_result(
                tool,
                success=False,
                error=f"Column '{col}' not in stored result. Available: {', '.join(columns[:20])}",
            )
        columns = [match]
    analysis = _analyze_rows(rows, columns)
    meta = doc.get("meta") or {}
    return _tool_result(
        tool,
        success=True,
        output={
            "result_id": doc.get("result_id"),
            "source": doc.get("source"),
            "connector_name": meta.get("connector_name"),
            "table": meta.get("table"),
            "query": meta.get("query"),
            "row_count": doc.get("row_count"),
            "analysis": analysis,
            "from_store": True,
        },
    )


def _cmp(a: Any, b: Any, op: str) -> bool:
    fa, fb = _try_float(a), _try_float(b)
    if fa is not None and fb is not None:
        if op == "gt":
            return fa > fb
        if op == "gte":
            return fa >= fb
        if op == "lt":
            return fa < fb
        if op == "lte":
            return fa <= fb
        if op == "eq":
            return fa == fb
        if op == "ne":
            return fa != fb
    sa, sb = str(a), str(b)
    if op == "eq":
        return sa == sb
    if op == "ne":
        return sa != sb
    if op == "gt":
        return sa > sb
    if op == "gte":
        return sa >= sb
    if op == "lt":
        return sa < sb
    if op == "lte":
        return sa <= sb
    return False


def filter_stored_result(
    result_id: str = "",
    session_id: str = "",
    column: str = "",
    op: str = "eq",
    value: str = "",
    limit: int = 25,
):
    """Filter rows in a stored result — real predicate over stored cells."""
    tool = "filter_result"
    from .result_store import get_result_store

    store = get_result_store()
    doc = store.resolve(result_id=result_id, session_id=session_id)
    if not doc:
        return _tool_result(
            tool,
            success=False,
            error=store.explain_miss(result_id=result_id, session_id=session_id),
        )
    columns = list(doc.get("columns") or [])
    col = (column or "").strip()
    if not col:
        return _tool_result(tool, success=False, error="Provide a column to filter on.")
    match = next((c for c in columns if c.lower() == col.lower()), None)
    if not match:
        return _tool_result(
            tool,
            success=False,
            error=f"Column '{col}' not found. Available: {', '.join(columns[:20])}",
        )
    op_n = (op or "eq").strip().lower().replace(" ", "_")
    aliases = {
        "equals": "eq",
        "=": "eq",
        "==": "eq",
        "!=": "ne",
        "<>": "ne",
        "not_equals": "ne",
        "greater_than": "gt",
        ">": "gt",
        ">=": "gte",
        "less_than": "lt",
        "<": "lt",
        "<=": "lte",
        "isnull": "is_null",
        "null": "is_null",
        "notnull": "not_null",
        "like": "contains",
        "includes": "contains",
    }
    op_n = aliases.get(op_n, op_n)
    allowed = {"eq", "ne", "contains", "gt", "gte", "lt", "lte", "is_null", "not_null", "in"}
    if op_n not in allowed:
        return _tool_result(
            tool,
            success=False,
            error=f"Unsupported op '{op}'. Use: {', '.join(sorted(allowed))}",
        )

    rows = list(doc.get("rows") or [])
    matched: list[dict[str, Any]] = []
    for r in rows:
        cell = r.get(match)
        ok = False
        if op_n == "is_null":
            ok = _is_nullish(cell)
        elif op_n == "not_null":
            ok = not _is_nullish(cell)
        elif op_n == "contains":
            ok = str(value).lower() in str(cell if cell is not None else "").lower()
        elif op_n == "in":
            parts = [p.strip() for p in str(value).split(",") if p.strip()]
            ok = str(cell) in parts
            if not ok:
                bound = _try_float(cell)
                if bound is not None:
                    ok = any(
                        (p_bound := _try_float(p)) is not None and p_bound == bound
                        for p in parts
                    )
        else:
            ok = _cmp(cell, value, op_n)
        if ok:
            matched.append(r)

    limit = max(1, min(int(limit or 25), 100))
    # Persist filtered view as a new result for further follow-ups
    meta = dict(doc.get("meta") or {})
    meta["filter"] = {"column": match, "op": op_n, "value": value}
    meta["parent_result_id"] = doc.get("result_id")
    new_id = _store_result(
        rows=matched,
        columns=columns,
        column_schema=doc.get("column_schema") or {},
        meta=meta,
        session_id=session_id or str(doc.get("session_id") or ""),
        source=tool,
    )
    return _tool_result(
        tool,
        success=True,
        output={
            "result_id": new_id,
            "parent_result_id": doc.get("result_id"),
            "filter": {"column": match, "op": op_n, "value": value},
            "match_count": len(matched),
            "source_row_count": len(rows),
            "columns": columns,
            "rows": matched[:limit],
            "connector_name": meta.get("connector_name"),
            "table": meta.get("table"),
            "from_store": True,
        },
    )
