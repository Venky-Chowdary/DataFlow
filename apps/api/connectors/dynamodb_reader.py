"""DynamoDB table reader — paginated Scan with zero silent attribute loss.

Contract (honest vs Airbyte/Fivetran document sources)
----------------------------------------------------
1. **Union keys** across describe + every Scan page — sparse attrs never vanish.
2. **Binary sets (BS)** serialize as base64 lists — never crash the batch.
3. **Explicit Dynamo NULL** vs missing attribute stay distinguishable on the wire
   (``__DF_DDB_NULL__`` sentinel → SQL NULL; missing stays empty until mapped).
4. Nested **M/L** stay as JSON blobs by default; Map STRUCT policy / flatten can
   expand them (same path as Mongo). Sets keep a typed envelope when possible.
"""

from __future__ import annotations

import base64
import json
import logging
import sys
from decimal import Decimal
from pathlib import Path
from typing import Any

from connectors.aws_common import boto3_client
from connectors.base import ReadBatch
from connectors.header_union import union_attribute_keys

_api_root = Path(__file__).resolve().parents[1]

logger = logging.getLogger(__name__)
if str(_api_root) not in sys.path:
    sys.path.insert(0, str(_api_root))

from services.value_serializer import EXPLICIT_NULL, cell_to_string

# Explicit DynamoDB NULL AttributeValue — not the same as a missing attribute.
# One object shared with the verifiers (services.value_serializer).
DDB_EXPLICIT_NULL = EXPLICIT_NULL
DDB_NULL_SENTINEL = "__DF_DDB_NULL__"
# Typed set envelopes so SS/NS/BS are not silently equated with L.
_SET_KIND_KEY = "_df_ddb_set"
SET_KIND_KEY = _SET_KIND_KEY  # public alias for json_intelligence


def is_ddb_null_sentinel(value: Any) -> bool:
    return value is DDB_EXPLICIT_NULL or value == DDB_NULL_SENTINEL


def list_tables(cfg: dict[str, Any]) -> list[str]:
    client = boto3_client("dynamodb", cfg)
    tables: list[str] = []
    token = None
    while True:
        kwargs: dict[str, Any] = {}
        if token:
            kwargs["ExclusiveStartTableName"] = token
        resp = client.list_tables(**kwargs)
        tables.extend(resp.get("TableNames") or [])
        token = resp.get("LastEvaluatedTableName")
        if not token:
            break
    return tables


def _ddb_attr_type(attr_type: str) -> str:
    mapping = {
        "S": "VARCHAR",
        "N": "DECIMAL",
        "B": "BINARY",
    }
    return mapping.get((attr_type or "S").upper(), "VARCHAR")


def _encode_binaryish(value: Any) -> str:
    if isinstance(value, (bytes, bytearray, memoryview)):
        return base64.b64encode(bytes(value)).decode("ascii")
    cls = value.__class__.__name__
    if cls == "Binary":
        raw = getattr(value, "value", None)
        if raw is None:
            raw = bytes(value)
        return base64.b64encode(bytes(raw)).decode("ascii")
    return cell_to_string(value)


def _deserialize(value: Any, *, set_kind: str | None = None) -> Any:
    """Recursively deserialize DynamoDB values; never crash on Binary sets."""
    if value is DDB_EXPLICIT_NULL:
        return DDB_EXPLICIT_NULL
    if isinstance(value, set):
        items: list[Any] = []
        for v in value:
            items.append(_deserialize(v))
        # Sort only when comparable; Binary/base64 → stable string sort.
        try:
            items_sorted = sorted(items, key=lambda x: json.dumps(x, default=str, sort_keys=True))
        except TypeError:
            items_sorted = [_encode_binaryish(x) if not isinstance(x, (str, int, float, bool, type(None))) else x for x in items]
            items_sorted = sorted(items_sorted, key=lambda x: str(x))
        if set_kind:
            return {_SET_KIND_KEY: set_kind, "v": items_sorted}
        return items_sorted
    if isinstance(value, dict):
        if _SET_KIND_KEY in value:
            return value
        return {k: _deserialize(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_deserialize(v) for v in value]
    cls = value.__class__.__name__
    if cls == "Binary":
        return _encode_binaryish(value)
    return value


class DynamoN(Decimal):
    """A DynamoDB ``N`` literal. The type is exact decimal, never a binary float.

    Up to 38 significant digits. ``1.5`` and ``19.99`` stay the text Dynamo
    stored; a double is not the carrier (product ruling, superseding the
    earlier "N with a fraction is FLOAT" line).
    """

    literal: str

    def __new__(cls, text: str) -> "DynamoN":
        obj = Decimal.__new__(cls, text)
        obj.literal = str(text)
        return obj


def _av_to_python(av: Any) -> Any:
    """One AttributeValue, including N inside M, L and NS, as DynamoN."""
    if not isinstance(av, dict) or not av:
        return av
    if "NULL" in av:
        return DDB_EXPLICIT_NULL
    if "N" in av and len(av) == 1:
        return DynamoN(str(av["N"]))
    if "M" in av and len(av) == 1:
        raw_map = av["M"] if isinstance(av["M"], dict) else {}
        return {str(k): _av_to_python(v) for k, v in raw_map.items()}
    if "L" in av and len(av) == 1:
        raw_list = av["L"] if isinstance(av["L"], list) else []
        return [_av_to_python(v) for v in raw_list]
    if "NS" in av and len(av) == 1:
        members = [DynamoN(str(x)) for x in (av["NS"] or [])]
        return _deserialize(set(members), set_kind="NS")
    from boto3.dynamodb.types import TypeDeserializer

    set_kind = "SS" if "SS" in av else "BS" if "BS" in av else None
    try:
        raw = TypeDeserializer().deserialize(av)
    except Exception:
        return json.dumps({"_df_ddb_error": True, "raw": str(av)}, separators=(",", ":"))
    if set_kind == "BS":
        encoded = [_encode_binaryish(v) for v in (raw if isinstance(raw, (set, list)) else [raw])]
        return {_SET_KIND_KEY: "BS", "v": sorted(encoded)}
    return _deserialize(raw, set_kind=set_kind)


def _item_to_record(item: dict) -> dict[str, Any]:
    """Typed AttributeValue → Python, preserving explicit NULL vs nested structure.

    Every ``N``, including one nested in a map, a list, or an NS set, is a
    :class:`DynamoN`. A plain ``Decimal`` from the deserializer would follow
    the binary-float rule and type ``1.5`` as FLOAT.
    """
    out: dict[str, Any] = {}
    for key, av in item.items():
        if not isinstance(av, dict):
            out[key] = av
            continue
        out[key] = _av_to_python(av)
    return out


def infer_logical_from_native(value: Any) -> str | None:
    """Classify a deserialized Dynamo value before stringification.

    Explicit NULL / missing Python None do not cast a vote — returning ``None``
    keeps null-only attributes from inventing VARCHAR.
    """
    if value is DDB_EXPLICIT_NULL or value is None:
        return None
    if isinstance(value, bool):
        return "BOOLEAN"
    if type(value).__name__ == "DynamoN":
        return "DECIMAL"
    from services.type_lattice import observed_number_carrier

    number = observed_number_carrier(value)
    if number:
        return number
    if isinstance(value, (bytes, bytearray)) or value.__class__.__name__ == "Binary":
        return "BINARY"
    if isinstance(value, dict):
        if _SET_KIND_KEY in value:
            kind = value.get(_SET_KIND_KEY)
            if kind == "BS":
                return "BINARY"
            return "ARRAY"
        return "JSON"
    if isinstance(value, list):
        return "ARRAY"
    if isinstance(value, str):
        return "VARCHAR" if len(value) <= 255 else "TEXT"
    return "VARCHAR"


def widen_logical_votes(votes: dict[str, int]) -> str:
    """Resolve one column type from the per-value types observed in a page.

    DynamoDB is schemaless past its keys, so a column's type is whatever its
    items happen to hold, and that answer has to hold *every* value rather than
    the most common one. The lattice in :mod:`services.type_lattice` owns that
    rule for every schemaless source; this only supplies what Dynamo saw and
    names the fallback for an attribute whose values were all null.
    """
    from services.type_lattice import resolve_observed_types

    return resolve_observed_types(votes) or "VARCHAR"


def _cell(value: Any) -> str:
    if value is DDB_EXPLICIT_NULL:
        return DDB_NULL_SENTINEL
    if value is None:
        # Python None is SQL/Dynamo NULL polarity — never invent empty string.
        from services.value_serializer import SQL_NULL_SENTINEL

        return SQL_NULL_SENTINEL
    return cell_to_string(value)


def estimate_item_count(cfg: dict[str, Any], table: str) -> int:
    """Approximate row count from DescribeTable (updated ~6h)."""
    client = boto3_client("dynamodb", cfg)
    resp = client.describe_table(TableName=table)
    return int(resp.get("Table", {}).get("ItemCount", 0) or 0)


def describe_key_schema(cfg: dict[str, Any], table: str) -> list[dict[str, str]]:
    """Return Dynamo HASH/RANGE keys with logical and native scalar types."""
    return describe_table_key_contract(cfg, table)[0]


def describe_table_key_contract(
    cfg: dict[str, Any], table: str
) -> tuple[list[dict[str, str]], dict[str, str]]:
    """Return parsed table keys and secondary-index scalar constraints."""
    client = boto3_client("dynamodb", cfg)
    resp = client.describe_table(TableName=table)
    table_info = resp.get("Table") or {}
    from connectors.dynamodb_schema import parse_table_description

    schema = parse_table_description(table_info)
    keys = [
        {
            "name": key.name,
            "key_type": key.key_type,
            "attr_type": _ddb_attr_type(key.attr_type),
            "scalar": key.attr_type,
        }
        for key in schema.keys
    ]
    return keys, dict(schema.index_attributes)


def describe_table_key_contract_or_empty(
    cfg: dict[str, Any], table: str
) -> tuple[list[dict[str, str]], dict[str, str]]:
    """Describe HASH/RANGE and index contracts, failing closed when unavailable."""
    try:
        return describe_table_key_contract(cfg, table)
    except Exception:
        logger.warning(
            "DynamoDB key contract describe failed for table %s",
            table,
            exc_info=True,
        )
        return [], {}


def describe_table_schema(cfg: dict[str, Any], table: str) -> tuple[list[str], dict[str, str]]:
    """Return column names and types from KeySchema + AttrDefs + **sample union**."""
    client = boto3_client("dynamodb", cfg)
    resp = client.describe_table(TableName=table)
    table_info = resp.get("Table") or {}
    columns: list[str] = []
    types: dict[str, str] = {}

    for key in table_info.get("KeySchema") or []:
        name = key.get("AttributeName")
        if name and name not in columns:
            columns.append(name)
            types[name] = "VARCHAR"

    attr_defs = {
        a.get("AttributeName"): a.get("AttributeType", "S")
        for a in (table_info.get("AttributeDefinitions") or [])
        if a.get("AttributeName")
    }
    for name, attr_type in attr_defs.items():
        if name not in columns:
            columns.append(name)
        types[name] = _ddb_attr_type(attr_type)

    # Always sample — Dynamo is schemaless beyond keys; sparse attrs must surface.
    try:
        sample, _ = read_table_batch(cfg=cfg, table=table, limit=50, columns=None)
        for header in sample.headers:
            if header not in columns:
                columns.append(header)
        # Native-type majority from the same sample batch (typed records path).
        typed = getattr(sample, "meta", None) or {}
        native_types = typed.get("native_types") if isinstance(typed, dict) else None
        if isinstance(native_types, dict):
            for name, lt in native_types.items():
                if name in types and types[name] in {"VARCHAR", "TEXT"}:
                    types[name] = str(lt)
                else:
                    types.setdefault(name, str(lt))
        else:
            for header in sample.headers:
                types.setdefault(header, "VARCHAR")
    except Exception as exc:
        logger.warning("Exception suppressed: %s", exc, exc_info=exc)

    return columns, types


def read_table_batch(
    *,
    cfg: dict[str, Any],
    table: str,
    columns: list[str] | None = None,
    offset: int = 0,
    limit: int = 500,
    exclusive_start_key: dict | None = None,
    total_rows: int | None = None,
    expand_nested: bool | None = None,
) -> tuple[ReadBatch, dict | None]:
    """Scan one page. When ``columns`` is set, still **union** any new keys found
    on this page into headers so sparse attributes are never silently dropped.
    """
    from services.json_intelligence import (
        FLATTEN_RECORD_KEY,
        document_flatten_record,
        expand_dynamo_documents,
        mongo_flatten_enabled,
    )

    client = boto3_client("dynamodb", cfg)
    # Snapshot accuracy: AWS documents ConsistentRead=true for backup /
    # replication Scans. Eventual reads can omit a just-written item and
    # silently under-count. CDC is a separate Streams path (at-least-once).
    consistent = cfg.get("consistent_read")
    if consistent is None:
        consistent = True
    scan_kwargs: dict[str, Any] = {
        "TableName": table,
        "Limit": limit,
        "ConsistentRead": bool(consistent),
    }
    if exclusive_start_key:
        scan_kwargs["ExclusiveStartKey"] = exclusive_start_key

    resp = client.scan(**scan_kwargs)
    items = resp.get("Items") or []
    records = [_item_to_record(it) for it in items]

    do_expand = mongo_flatten_enabled(cfg) if expand_nested is None else bool(expand_nested)
    flatten_record = None
    if do_expand and records:
        # Flatten nested M leaves (keep parent blob) — same contract as Mongo.
        fields = {k for rec in records for k in rec}
        lineage: dict[str, str] = {}
        records = expand_dynamo_documents(records, cfg=cfg, lineage=lineage)
        flatten_record = document_flatten_record(fields, lineage)

    page_keys: list[str] = []
    seen_page: set[str] = set()
    for rec in records:
        for k in rec.keys():
            if k not in seen_page:
                seen_page.add(k)
                page_keys.append(k)

    if columns:
        headers = union_attribute_keys(columns, page_keys)
    else:
        headers = page_keys

    # Types for this page. A numeric column is sized from the values, so a
    # float beside ``1000.00`` is a DECIMAL wide enough for both, not the
    # bare DECIMAL floor (BR-05).
    from services.type_lattice import bool_mix_decision, envelope_for, observed_number_carrier

    native_votes: dict[str, dict[str, int]] = {h: {} for h in headers}
    value_lists: dict[str, list[Any]] = {h: [] for h in headers}
    for rec in records:
        for h in headers:
            if h not in rec:
                continue
            value_lists[h].append(rec[h])
            lt = infer_logical_from_native(rec[h])
            if not lt:
                continue
            native_votes[h][lt] = native_votes[h].get(lt, 0) + 1
    native_types: dict[str, str] = {}
    numeric_envelopes: dict[str, dict[str, Any]] = {}
    numeric_notes: dict[str, str] = {}
    number_counts: dict[str, int] = {}
    bool_counts: dict[str, int] = {}
    other_counts: dict[str, int] = {}
    overflow_text: list[str] = []
    for h, votes in native_votes.items():
        vals = value_lists[h]
        # Explicit NULL does not vote. BOOL must not drag N down to the bare
        # DECIMAL floor: the numbers keep a sized envelope, and the note says
        # the booleans quarantine (BR-05).
        voting = [v for v in vals if v is not None and v is not DDB_EXPLICIT_NULL]
        nums: list[Any] = []
        bools = 0
        others = 0
        for value in voting:
            if isinstance(value, bool):
                bools += 1
            elif observed_number_carrier(value):
                nums.append(value)
            else:
                others += 1
        widened = widen_logical_votes(votes)
        number_counts[h] = len(nums)
        bool_counts[h] = bools
        other_counts[h] = others
        mix = bool_mix_decision(len(nums), bools) if others == 0 else None
        if mix and mix[0] == "TEXT":
            native_types[h] = "TEXT"
            numeric_notes[h] = mix[1]
            # Keep the envelope so a later page can re-decide the share.
            # The multi-page merge must not treat this TEXT as a final type.
            if nums:
                numeric_envelopes[h] = envelope_for(nums).to_dict()
        elif nums and others == 0:
            env = envelope_for(nums)
            carrier = env.carrier() or widened
            if carrier == "DECIMAL":
                carrier = "TEXT"
            native_types[h] = carrier
            numeric_envelopes[h] = env.to_dict()
            if carrier == "TEXT" and env.overflows():
                overflow_text.append(h)
            if mix:
                numeric_notes[h] = mix[1]
            elif env.note():
                numeric_notes[h] = env.note()
        elif nums and widened == "DECIMAL":
            env = envelope_for(nums)
            carrier = env.carrier() or "TEXT"
            native_types[h] = carrier if carrier != "DECIMAL" else "TEXT"
            numeric_envelopes[h] = env.to_dict()
            if env.note():
                numeric_notes[h] = env.note()
        else:
            native_types[h] = widened

    rows = []
    for rec in records:
        row: list[str] = []
        for h in headers:
            if h not in rec:
                from services.value_serializer import DF_MISSING_SENTINEL

                row.append(DF_MISSING_SENTINEL)
            else:
                row.append(_cell(rec[h]))
        rows.append(row)

    if total_rows is None:
        try:
            approx = estimate_item_count(cfg, table)
        except Exception:
            approx = None
    else:
        approx = total_rows
    next_key = resp.get("LastEvaluatedKey")
    # DescribeTable.ItemCount is approximate — never use it as a hard Scan bound.
    # LastEvaluatedKey is the sole completion authority for multi-page reads.
    meta: dict[str, Any] = {
        "native_types": native_types,
        "document_number_carriers": True,
        "numeric_envelopes": numeric_envelopes,
        "number_counts": number_counts,
        "bool_counts": bool_counts,
        "other_counts": other_counts,
        "overflow_text": overflow_text,
    }
    if numeric_notes:
        meta["numeric_type_notes"] = numeric_notes
    if flatten_record is not None:
        meta[FLATTEN_RECORD_KEY] = flatten_record
    if approx is not None:
        meta["approx_item_count"] = int(approx)
    batch = ReadBatch(
        headers=headers,
        rows=rows,
        offset=offset,
        total_rows=None,
        meta=meta,
    )
    return batch, next_key


def read_all_paginated(cfg: dict[str, Any], table: str, limit: int = 100_000) -> ReadBatch:
    """Full table read up to limit — headers grow as sparse attrs appear."""
    all_rows: list[list[str]] = []
    headers: list[str] = []
    next_key = None
    offset = 0
    total_estimate: int | None = None
    native_acc: dict[str, dict[str, int]] = {}
    from services.type_lattice import (
        BOOL_QUARANTINE_NOTE,
        BOOL_TEXT_NOTE,
        TEXT_OVERFLOW_NOTE,
        NumericEnvelope,
        bool_mix_decision,
    )

    envelope_acc: dict[str, NumericEnvelope] = {}
    note_acc: dict[str, str] = {}
    number_acc: dict[str, int] = {}
    bool_acc: dict[str, int] = {}
    other_acc: dict[str, int] = {}
    overflow_acc: set[str] = set()
    flatten_records: list[Any] = []

    while len(all_rows) < limit:
        batch, next_key = read_table_batch(
            cfg=cfg,
            table=table,
            columns=headers or None,
            offset=offset,
            limit=min(500, limit - len(all_rows)),
            exclusive_start_key=next_key,
            total_rows=total_estimate,
        )
        if total_estimate is None:
            total_estimate = batch.total_rows

        # Grow header union; backfill prior rows with "" for new columns (no data loss).
        if batch.headers:
            new_headers = union_attribute_keys(headers, batch.headers)
            if new_headers != headers:
                old_index = {h: i for i, h in enumerate(headers)}
                rebuilt: list[list[str]] = []
                for row in all_rows:
                    rebuilt.append([row[old_index[h]] if h in old_index and old_index[h] < len(row) else "" for h in new_headers])
                all_rows = rebuilt
                headers = new_headers

            batch_index = {h: i for i, h in enumerate(batch.headers)}
            for row in batch.rows:
                all_rows.append([row[batch_index[h]] if h in batch_index and batch_index[h] < len(row) else "" for h in headers])

            meta = getattr(batch, "meta", None) or {}
            flatten_records.append(meta.get("flatten_record"))
            for name, lt in (meta.get("native_types") or {}).items():
                votes = native_acc.setdefault(name, {})
                votes[lt] = votes.get(lt, 0) + 1
            for name, raw in (meta.get("numeric_envelopes") or {}).items():
                env = NumericEnvelope.from_dict(raw if isinstance(raw, dict) else None)
                envelope_acc[name] = envelope_acc.get(name, NumericEnvelope()).merge(env)
            for name, note in (meta.get("numeric_type_notes") or {}).items():
                note_acc[name] = str(note)
            for name, count in (meta.get("number_counts") or {}).items():
                number_acc[name] = number_acc.get(name, 0) + int(count)
            for name, count in (meta.get("bool_counts") or {}).items():
                bool_acc[name] = bool_acc.get(name, 0) + int(count)
            for name, count in (meta.get("other_counts") or {}).items():
                other_acc[name] = other_acc.get(name, 0) + int(count)
            overflow_acc.update(str(name) for name in (meta.get("overflow_text") or []))

        offset += len(batch.rows)
        if not next_key or not batch.rows:
            break

    native_types = {}
    for h, votes in native_acc.items():
        env = envelope_acc.get(h)
        widened = widen_logical_votes(votes)
        # A string, map, list, or binary on any page is not a number and not
        # a BOOL. The numeric envelope from another page must not replace
        # the widened vote, or those rows quarantine against DECIMAL.
        # TEXT is not in this set: a page can be TEXT from a BOOL mix or
        # from overflow, and those decisions are re-applied below.
        saw_other = other_acc.get(h, 0) > 0 or any(
            name in {"VARCHAR", "JSON", "BINARY", "ARRAY"} for name in votes
        )
        if saw_other:
            native_types[h] = widened
            note_acc.pop(h, None)
            continue
        if h in overflow_acc or (env and env.seen and env.carrier() == "TEXT" and env.overflows()):
            # A page that overflowed stays TEXT. Another page's envelope
            # must not put a sized DECIMAL back on top of it.
            native_types[h] = "TEXT"
            note_acc[h] = TEXT_OVERFLOW_NOTE
            continue
        mix = bool_mix_decision(number_acc.get(h, 0), bool_acc.get(h, 0))
        if mix and mix[0] == "TEXT":
            native_types[h] = "TEXT"
            note_acc[h] = BOOL_TEXT_NOTE
            continue
        native_types[h] = env.carrier() if env and env.seen else widened
        if mix:
            note_acc[h] = BOOL_QUARANTINE_NOTE
        elif env and env.note():
            note_acc[h] = env.note() or note_acc.get(h, "")
    from services.json_intelligence import merge_flatten_records

    out_meta: dict[str, Any] = {
        "native_types": native_types,
        "document_number_carriers": True,
        "numeric_envelopes": {n: e.to_dict() for n, e in envelope_acc.items()},
    }
    if note_acc:
        out_meta["numeric_type_notes"] = note_acc
    merged = merge_flatten_records(*flatten_records)
    if merged is not None:
        out_meta["flatten_record"] = merged
    out = ReadBatch(
        headers=headers,
        rows=all_rows,
        offset=0,
        total_rows=max(len(all_rows), total_estimate or len(all_rows)),
        meta=out_meta,
    )
    return out
