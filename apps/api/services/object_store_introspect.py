"""Object store schema inference — S3/GCS/Redis via statistical profiling.

Prefix introspect samples multiple objects (bounded) and unions schemas so
late columns / type widening are not missed when the first key is atypical.
"""

from __future__ import annotations

from typing import Any

from services.data_profiler import profile_dataset

# Bound network + parse cost for prefix schema union (Airbyte often samples one key).
_MAX_PREFIX_OBJECTS = 5
_ROWS_PER_OBJECT = 200


def rows_from_matrix(headers: list[str], rows: list[list[str]]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for row in rows:
        out.append({headers[i]: row[i] if i < len(row) else None for i in range(len(headers))})
    return out


def profile_object_batch(headers: list[str], rows: list[list[str]]) -> dict[str, Any]:
    """Infer column types from parsed object rows."""
    if not headers:
        return {"ok": False, "error": "No columns detected", "columns": [], "schema": {}}
    records = rows_from_matrix(headers, rows)
    profile = profile_dataset(headers, records, invalid_calendar_votes=True)
    return {
        "ok": True,
        "columns": headers,
        "schema": profile.get("schema", {}),
        "row_estimate": len(records),
        "quality_score": profile.get("quality_score", 0),
        "profiles": profile.get("columns", {}),
    }


def profile_schemaless_source_schema(
    headers: list[str],
    rows: list[Any],
    *,
    source_format: str,
) -> dict[str, str]:
    """Source carriers for a schemaless page — same owner as Validate.

    Redis (and other keyspace/document probes) flatten values through
    ``cell_to_string``, so the transfer wire is text. Peek used to stamp every
    header ``string`` while Validate re-inferred INTEGER/DECIMAL from the same
    digit samples, so Execute invented TEXT and the proof_bundle hashed
    NUMERIC — Map stamp / materialize diverged on redis→SQL create-new.

    A bare ``string`` per header is a placeholder, not a declaration
    (``_schema_from_batch``). Profiling fills the placeholder; sampled numeric
    width is unbound so the page cannot size the destination column.
    """
    from services.data_profiler import merge_profiler_schema
    from services.type_system import destination_carriers_are_inferred

    if not headers:
        return {}
    records: list[dict[str, Any]] = []
    for row in rows or []:
        if isinstance(row, dict):
            records.append(row)
        else:
            records.append(
                {
                    headers[i]: row[i] if i < len(row) else None
                    for i in range(len(headers))
                }
            )
    if not records:
        return {c: "string" for c in headers}
    profiled = profile_dataset(headers, records).get("schema") or {}
    return merge_profiler_schema(
        {c: "string" for c in headers},
        {c: profiled[c] for c in headers if c in profiled},
        authoritative_existing=False,
        source_carriers_sampled=destination_carriers_are_inferred(source_format),
    )


def _widen_type(a: str, b: str) -> str:
    """Least-lossy merge of two inferred carriers."""
    from services.type_system import normalize_logical_type

    if not a:
        return b
    if not b:
        return a
    if a == b:
        return a
    la = normalize_logical_type(a)
    lb = normalize_logical_type(b)
    if la == lb:
        # Prefer parametric DECIMAL(p,s) with more digits when both decimal.
        if la == "decimal":
            return a if len(a) >= len(b) else b
        return a
    rank = {
        "boolean": 1,
        "integer": 2,
        "decimal": 3,
        "float": 3,
        "date": 4,
        "time": 4,
        "datetime": 5,
        "uuid": 5,
        "binary": 6,
        "array": 7,
        "json": 8,
        "text": 9,
        "string": 9,
    }
    ra = rank.get(la, 9)
    rb = rank.get(lb, 9)
    if ra != rb:
        return a if ra > rb else b
    # Same rank, different family → text (lossless string carrier).
    return "TEXT"


def merge_object_schemas(batches: list[dict[str, Any]]) -> dict[str, Any]:
    """Union columns and widen types across multiple object samples."""
    if not batches:
        return {"ok": False, "error": "No objects sampled", "columns": [], "schema": {}}
    ok_batches = [b for b in batches if b.get("ok")]
    if not ok_batches:
        return batches[0]

    col_order: list[str] = []
    seen: set[str] = set()
    schema: dict[str, str] = {}
    total_rows = 0
    for batch in ok_batches:
        total_rows += int(batch.get("row_estimate") or batch.get("total_rows") or 0)
        for col in batch.get("columns") or []:
            name = str(col)
            if name not in seen:
                seen.add(name)
                col_order.append(name)
        for col, typ in (batch.get("schema") or {}).items():
            name = str(col)
            schema[name] = _widen_type(schema.get(name, ""), str(typ))

    return {
        "ok": True,
        "columns": col_order,
        "schema": schema,
        "row_estimate": total_rows,
        "objects_sampled": len(ok_batches),
        "quality_score": min(float(b.get("quality_score") or 0) for b in ok_batches),
        "profiles": {},
    }


def _sample_prefix_keys(keys: list[str], *, max_objects: int = _MAX_PREFIX_OBJECTS) -> list[str]:
    data_keys = [k for k in keys if not str(k).endswith("/")]
    if not data_keys:
        return []
    # Prefer first + last + evenly spaced middle keys (schema drift across partitions).
    if len(data_keys) <= max_objects:
        return data_keys
    picks = {0, len(data_keys) - 1}
    step = max(1, (len(data_keys) - 1) // (max_objects - 1))
    for i in range(0, len(data_keys), step):
        picks.add(i)
        if len(picks) >= max_objects:
            break
    return [data_keys[i] for i in sorted(picks)[:max_objects]]


_OBJECT_LIST_SOFT_CAP = 2000


def _list_truncation_meta(keys: list[str]) -> dict[str, Any]:
    """Surface when listing hit the soft cap — never imply complete prefix coverage."""
    listed = len(keys)
    truncated = listed >= _OBJECT_LIST_SOFT_CAP
    return {
        "listed_count": listed,
        "list_truncated": truncated,
        "list_cap": _OBJECT_LIST_SOFT_CAP,
    }


def introspect_s3_object(
    cfg: dict[str, Any],
    *,
    bucket: str,
    key: str | None = None,
    prefix: str = "",
    sample_limit: int = 500,
) -> dict[str, Any]:
    from connectors.s3_reader import list_objects, read_object

    if not bucket:
        return {"ok": False, "error": "S3 bucket required", "columns": [], "schema": {}}

    object_key = key or ""
    sampled_keys: list[str] = []
    list_meta: dict[str, Any] = {}
    if object_key:
        sampled_keys = [object_key]
    else:
        keys = list_objects(cfg, bucket, prefix=prefix)
        list_meta = _list_truncation_meta(keys)
        sampled_keys = _sample_prefix_keys(keys)
        if not sampled_keys:
            return {
                "ok": False,
                "error": "No objects found under prefix",
                "columns": [],
                "schema": {},
                "objects": keys,
                **list_meta,
            }

    per_object_limit = max(50, min(sample_limit, _ROWS_PER_OBJECT))
    batches: list[dict[str, Any]] = []
    total_rows = 0
    for ok_key in sampled_keys:
        batch = read_object(cfg=cfg, bucket=bucket, key=ok_key, offset=0, limit=per_object_limit)
        profiled = profile_object_batch(batch.headers, batch.rows)
        profiled["total_rows"] = batch.total_rows
        batches.append(profiled)
        total_rows += int(batch.total_rows or 0)

    merged = merge_object_schemas(batches)
    return {
        **merged,
        **list_meta,
        "object_key": sampled_keys[0],
        "object_keys": sampled_keys,
        "total_rows": total_rows,
        "tables": sampled_keys,
    }


def introspect_gcs_object(
    cfg: dict[str, Any],
    *,
    bucket: str,
    key: str | None = None,
    prefix: str = "",
    sample_limit: int = 500,
) -> dict[str, Any]:
    from connectors.gcs_reader import list_objects, read_object

    if not bucket:
        return {"ok": False, "error": "GCS bucket required", "columns": [], "schema": {}}

    object_key = key or ""
    sampled_keys: list[str] = []
    list_meta: dict[str, Any] = {}
    if object_key:
        sampled_keys = [object_key]
    else:
        keys = list_objects(cfg, bucket, prefix=prefix)
        list_meta = _list_truncation_meta(keys)
        sampled_keys = _sample_prefix_keys(keys)
        if not sampled_keys:
            return {
                "ok": False,
                "error": "No objects found under prefix",
                "columns": [],
                "schema": {},
                "objects": keys,
                **list_meta,
            }

    per_object_limit = max(50, min(sample_limit, _ROWS_PER_OBJECT))
    batches: list[dict[str, Any]] = []
    total_rows = 0
    for ok_key in sampled_keys:
        batch = read_object(cfg=cfg, bucket=bucket, key=ok_key, offset=0, limit=per_object_limit)
        profiled = profile_object_batch(batch.headers, batch.rows)
        profiled["total_rows"] = batch.total_rows
        batches.append(profiled)
        total_rows += int(batch.total_rows or 0)

    merged = merge_object_schemas(batches)
    return {
        **merged,
        **list_meta,
        "object_key": sampled_keys[0],
        "object_keys": sampled_keys,
        "total_rows": total_rows,
        "tables": sampled_keys,
    }


def introspect_adls_object(
    cfg: dict[str, Any],
    *,
    bucket: str,
    key: str | None = None,
    prefix: str = "",
    sample_limit: int = 500,
) -> dict[str, Any]:
    from connectors.adls_reader import list_objects, read_object

    if not bucket:
        return {"ok": False, "error": "ADLS container required", "columns": [], "schema": {}}

    object_key = key or ""
    sampled_keys: list[str] = []
    list_meta: dict[str, Any] = {}
    if object_key:
        sampled_keys = [object_key]
    else:
        keys = list_objects(cfg, bucket, prefix=prefix)
        list_meta = _list_truncation_meta(keys)
        sampled_keys = _sample_prefix_keys(keys)
        if not sampled_keys:
            return {
                "ok": False,
                "error": "No objects found under prefix",
                "columns": [],
                "schema": {},
                "objects": keys,
                **list_meta,
            }

    per_object_limit = max(50, min(sample_limit, _ROWS_PER_OBJECT))
    batches: list[dict[str, Any]] = []
    total_rows = 0
    for ok_key in sampled_keys:
        batch = read_object(cfg=cfg, bucket=bucket, key=ok_key, offset=0, limit=per_object_limit)
        profiled = profile_object_batch(batch.headers, batch.rows)
        profiled["total_rows"] = batch.total_rows
        batches.append(profiled)
        total_rows += int(batch.total_rows or 0)

    merged = merge_object_schemas(batches)
    return {
        **merged,
        **list_meta,
        "object_key": sampled_keys[0],
        "object_keys": sampled_keys,
        "total_rows": total_rows,
        "tables": sampled_keys,
    }


def introspect_redis_keys(
    cfg: dict[str, Any],
    *,
    pattern: str = "*",
    sample_limit: int = 200,
) -> dict[str, Any]:
    from connectors.redis_reader import read_keys_batch

    result = read_keys_batch(cfg=cfg, pattern=pattern or "*", offset=0, limit=sample_limit)
    # read_keys_batch returns (ReadBatch, RedisScanState). Treating that
    # tuple as the batch raised 'tuple' object has no attribute 'headers'
    # on every Redis source introspect.
    batch = result[0] if isinstance(result, tuple) else result
    profiled = profile_object_batch(batch.headers, batch.rows)
    meta = getattr(batch, "meta", None)
    native = meta.get("native_types") if isinstance(meta, dict) else None
    if isinstance(native, dict) and native:
        from services.type_lattice import apply_document_number_carriers

        profiled["schema"] = apply_document_number_carriers(
            profiled.get("schema") or {}, native
        )
    return {
        **profiled,
        "pattern": pattern,
        "total_rows": batch.total_rows,
        "tables": [pattern],
    }
