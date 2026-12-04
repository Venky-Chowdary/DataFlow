"""DynamoDB table writer — BatchWriteItem loads."""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any, NamedTuple, Callable

from connectors.aws_common import boto3_client
from connectors.writer_common import WriteResult as _WriteResult
from connectors.writer_common import (
    build_mapped_rows_with_details,
    _coerced_null_row_count,
    gate8_writer_meta,
    identity_marker,
    resolve_target_columns,
    row_checksum,
    transform_error_policy,
)

logger = logging.getLogger(__name__)


class DynamoLiveTypes(NamedTuple):
    """What a live Dynamo table told us about its own carriers.

    ``sample_ok`` is False when a non-key sample was required and Scan failed —
    callers must fail closed on populated tables rather than Map-VARCHAR bind
    inventing empty→NULL on live N/BOOL.

    ``items_seen`` is the direct evidence of whether the table holds anything,
    and ``scanned`` says whether that evidence was gathered at all — no Scan runs
    when every mapped column is already a declared key attribute, and zero items
    seen without a Scan proves nothing.

    ``ItemCount`` cannot answer the question in either direction on its own: AWS
    documents it as refreshed roughly every six hours, so a table loaded minutes
    ago reports zero while full, and one emptied minutes ago reports full while
    empty. An unfiltered Scan that came back with nothing outranks it.
    """

    physical: dict[str, str]
    sample_ok: bool
    items_seen: int
    scanned: bool


def _fetch_dynamo_physical_types(
    client: Any,
    table: str,
    target_cols: list[str],
    *,
    sample_limit: int = 50,
) -> DynamoLiveTypes:
    """Live carriers from AttributeDefinitions + an item sample."""
    from connectors.dynamodb_reader import (
        _ddb_attr_type,
        infer_logical_from_native,
        widen_logical_votes,
    )
    from services.schema_introspect import _sample_logical_type

    wanted = {str(c) for c in target_cols if c}
    if not wanted:
        # Nothing to probe, so nothing was scanned: emptiness stays unproven.
        return DynamoLiveTypes({}, True, 0, False)
    physical: dict[str, str] = {}
    try:
        info = client.describe_table(TableName=table)["Table"]
    except Exception:
        logger.debug("Dynamo describe_table failed for physical types", exc_info=True)
        return DynamoLiveTypes({}, False, 0, False)

    for attr in info.get("AttributeDefinitions") or []:
        name = str(attr.get("AttributeName") or "")
        if not name or name not in wanted:
            continue
        carrier = _ddb_attr_type(str(attr.get("AttributeType") or "S"))
        physical[name] = carrier
        physical.setdefault(name.lower(), carrier)
        physical.setdefault(name.upper(), carrier)

    type_counts: dict[str, dict[str, int]] = {
        c: {} for c in wanted if c not in physical
    }
    sample_ok = True
    items_seen = 0
    scanned = False
    if type_counts:
        try:
            from boto3.dynamodb.types import TypeDeserializer

            deser = TypeDeserializer()
            resp = client.scan(TableName=table, Limit=int(sample_limit))
            # An unfiltered Scan that completed is the observation; whether it
            # returned rows is what ``items_seen`` then records.
            scanned = True
            for raw in resp.get("Items") or []:
                if not isinstance(raw, dict):
                    continue
                items_seen += 1
                for key, wire in raw.items():
                    if key not in type_counts:
                        continue
                    try:
                        val = deser.deserialize(wire)
                    except Exception:  # nosec B112
                        logger.debug(
                            "Dynamo sample deserialize skipped for %s",
                            key,
                            exc_info=True,
                        )
                        continue
                    if val is None:
                        continue
                    if isinstance(val, set):
                        inferred = "ARRAY"
                    else:
                        # Same classifier the reader uses, so one value cannot be
                        # a DECIMAL to the writer and an INTEGER to the reader on
                        # a Dynamo-to-Dynamo route.
                        inferred = infer_logical_from_native(val) or _sample_logical_type(
                            val, key
                        )
                    if not inferred:
                        continue
                    tc = type_counts[key]
                    tc[inferred] = int(tc.get(inferred, 0)) + 1
        except Exception:
            logger.debug("Dynamo physical type sample failed", exc_info=True)
            sample_ok = False

    for col, counts in type_counts.items():
        if not counts:
            continue
        # Widen to cover every sampled value rather than taking the majority:
        # 90 integers and 10 floats resolved to INTEGER, a narrower carrier than
        # the reader emits for the same items, so a populated table probed by
        # scan bound writes against a type its own data does not fit.
        carrier = widen_logical_votes(counts)
        if carrier:
            physical[col] = carrier
            physical.setdefault(col.lower(), carrier)
            physical.setdefault(col.upper(), carrier)
    return DynamoLiveTypes(physical, sample_ok, items_seen, scanned)


def _dynamo_rematerialize_if_physical_differs(
    *,
    physical: dict[str, str],
    dest_types: dict[str, str],
    target_cols: list[str],
    headers: list[str],
    data_rows: list,
    mappings: list,
    column_types: dict[str, str] | None,
    logical_types: list[str],
    policy: Any,
    conflict_columns: list[str] | None = None,
    destination_column_nullability: Any = None,
    force_remap: bool = False,
    accepted_source_rows: list[int] | None = None,
) -> tuple[list[tuple], list[str], list[dict], dict[str, str]] | None:
    """Rebuild mapped rows when live Dynamo carriers differ from Map stamps.

    ``force_remap`` covers deferred Map under partial Studio (invent risk).
    """
    from connectors.writer_common import rematerialize_live_dest_types

    live_dest_types = rematerialize_live_dest_types(
        physical, list(target_cols or []), product="DynamoDB"
    )
    if live_dest_types is None:
        return None
    carriers_differ = any(
        str(dest_types.get(c) or "").strip().upper()
        != str(live_dest_types.get(c) or "").strip().upper()
        for c in target_cols
    )
    if not carriers_differ and not force_remap:
        return None
    mapped_rows, transform_errors, rejected_details = build_mapped_rows_with_details(
        headers=headers,
        data_rows=data_rows,
        mappings=mappings,
        target_cols=target_cols,
        column_types=column_types,
        dest_types=live_dest_types,
        preserve_case=True,
        error_policy=policy,
        dest_kind="dynamodb",
        destination_pk_columns=list(conflict_columns or []) or None,
        destination_column_nullability=destination_column_nullability,
        accepted_source_rows=accepted_source_rows,
    )
    return (
        mapped_rows,
        list(transform_errors or []),
        rejected_details,
        live_dest_types,
    )


def _preserve_numeric_s_key_objects(
    mapped_rows: list[tuple],
    *,
    source_row_numbers: list[int],
    data_rows: list,
    headers: list[str],
    mappings: list[dict],
    target_cols: list[str],
    key_schema: Any,
) -> list[list[Any]]:
    """Keep direct numeric source objects intact until Dynamo S-key encoding."""
    from services.mapping_constraints import write_mappings

    active_mappings = write_mappings(mappings)
    source_indexes = {str(name).casefold(): i for i, name in enumerate(headers)}
    target_indexes = {str(name).casefold(): i for i, name in enumerate(target_cols)}
    out = [list(row) for row in mapped_rows]
    for key in key_schema.keys:
        if key.attr_type != "S":
            continue
        target_index = target_indexes.get(key.name.casefold())
        if target_index is None:
            continue
        key_mappings = [
            mapping
            for mapping in active_mappings
            if str(mapping.get("target") or "").strip().casefold()
            == key.name.casefold()
            and str(mapping.get("transform") or "").strip().lower()
            in {"", "none", "identity"}
        ]
        if len(key_mappings) != 1:
            continue
        source = str(
            key_mappings[0].get("source")
            or key_mappings[0].get("source_column")
            or ""
        ).strip()
        source_index = source_indexes.get(source.casefold())
        if source_index is None:
            continue
        for mapped_index, source_row in enumerate(source_row_numbers):
            row_index = source_row - 1
            if (
                mapped_index >= len(out)
                or row_index < 0
                or row_index >= len(data_rows)
                or source_index >= len(data_rows[row_index])
            ):
                continue
            value = data_rows[row_index][source_index]
            if isinstance(value, (int, float, Decimal)) and not isinstance(value, bool):
                out[mapped_index][target_index] = value
    return out


@dataclass
class WriteResult(_WriteResult):
    driver: str = "boto3"


def _pick_hash_key(columns: list[str], mappings: list[dict]) -> str:
    """Choose a DynamoDB hash key from column names or mapping targets.

    Prefers explicit identity names, then ``*_id`` columns, then identity-like
    mapping targets.  This is a deterministic helper used by tests and the writer
    when no explicit conflict_columns are supplied.
    """
    preferred = {"id", "_id", "uuid", "key", "pk", "sk"}
    lower_map = {c.lower(): c for c in columns}
    for name in preferred:
        if name in lower_map:
            return lower_map[name]
    for c in columns:
        if c.lower().endswith("_id"):
            return c
    for m in mappings:
        target = m.get("target") or m.get("source", "")
        if target and (target.lower() in preferred or target.lower().endswith("_id")):
            return target
    return columns[0] if columns else "id"


#: DynamoDB Number (AWS developer guide, "Naming rules and data types" →
#: Number): up to 38 significant digits; a magnitude from 1E-130 to
#: 9.9999999999999999999999999999999999999E+125, or zero. Nothing else can be
#: held as N, and storing it as S under a numeric column is a type change.
_DYNAMO_N_MAX_DIGITS = 38
_DYNAMO_N_MIN_ADJUSTED = -130
_DYNAMO_N_MAX_ADJUSTED = 125
#: Wire types that are a number on DynamoDB. ``N`` is the live carrier Map
#: stamps from the destination; the rest are SQL spellings of a Map logical.
_DYNAMO_NUMERIC_WIRE = frozenset({
    "N", "DECIMAL", "NUMERIC", "NUMBER", "INTEGER", "BIGINT", "SMALLINT",
    "TINYINT", "FLOAT", "DOUBLE", "REAL", "INT", "INT64", "FLOAT64",
})


class DynamoNumberRangeError(ValueError):
    """A number DynamoDB's N cannot hold exactly (range or 38-digit precision)."""


def dynamo_number(value: Decimal) -> Decimal:
    """``value`` exactly as DynamoDB N holds it, else :class:`DynamoNumberRangeError`.

    Only trailing zeros are dropped (``-2.5e100`` arrives as 101 plain digits;
    boto3's serializer refused it as ``Rounded``). Nothing is rounded.
    """
    from decimal import Context

    if not value.is_finite():
        raise DynamoNumberRangeError(f"DynamoDB Number refused non-finite {value}")
    if value.is_zero():
        return Decimal(0)
    if len(value.as_tuple().digits) > _DYNAMO_N_MAX_DIGITS:
        value = value.normalize(Context(prec=len(value.as_tuple().digits)))
    if len(value.as_tuple().digits) > _DYNAMO_N_MAX_DIGITS:
        raise DynamoNumberRangeError(
            f"DynamoDB Number refused {value}: more than {_DYNAMO_N_MAX_DIGITS} "
            "significant digits (refuse rounding)"
        )
    if not _DYNAMO_N_MIN_ADJUSTED <= value.adjusted() <= _DYNAMO_N_MAX_ADJUSTED:
        raise DynamoNumberRangeError(
            f"DynamoDB Number refused {value}: outside the Number range "
            "(magnitude 1E-130 to 9.99…E+125) — refuse storing it as text"
        )
    return value


def is_dynamo_numeric_wire(wire_type: str) -> bool:
    """True when a column's wire type is a DynamoDB number (N)."""
    upper = str(wire_type or "").strip().upper()
    if upper in _DYNAMO_NUMERIC_WIRE:
        return True
    base = upper.split("(", 1)[0].strip()
    return base in _DYNAMO_NUMERIC_WIRE or base in {"DOUBLE PRECISION", "FLOAT4", "FLOAT8"}


def dynamo_attr_off_type(attr: Any, column_type: str | None) -> bool:
    """True when a stored attribute is not the type the writer must store.

    A column the writer encodes as N (see ``_to_dynamo_value``) holds N or
    NULL. Gate-8 compared deserialized values, so ``{'S': '1e+300'}`` under a
    DOUBLE column read back equal to the source number and verified green.
    """
    if not isinstance(attr, dict) or len(attr) != 1:
        return False
    # The numeric family, not the exact spellings: S under NUMERIC(12,6) or
    # DOUBLE PRECISION is as off-type as S under DOUBLE.
    if not is_dynamo_numeric_wire(str(column_type or "")):
        return False
    return next(iter(attr)) not in {"N", "NULL"}


def _to_dynamo_number(value: Any, ddl_type: str) -> Any:
    from connectors.sql_bind import coerce_decimal_wire

    parsed = coerce_decimal_wire(value, ddl_type=ddl_type)
    return dynamo_number(parsed) if isinstance(parsed, Decimal) else parsed


def _to_dynamo_value(value: Any, source_type: str) -> Any:
    """Convert transform-engine values to DynamoDB-serializable native types."""
    from services.value_serializer import absent_sql_bind

    handled, bound = absent_sql_bind(value)
    if handled:
        return bound
    from services.value_serializer import document_bind_value

    value = document_bind_value(value)
    # Reader envelopes: {"_df_ddb_set": "SS"|"NS"|"BS", "v": [...]} (also accept "items").
    if isinstance(value, dict) and value.get("_df_ddb_set") in {"SS", "NS", "BS"}:
        kind = value["_df_ddb_set"]
        items = value.get("v")
        if items is None:
            items = value.get("items") or []
        if kind == "SS":
            return {str(x) for x in items}
        if kind == "NS":
            from connectors.sql_bind import coerce_decimal_wire

            out = set()
            for x in items:
                parsed = coerce_decimal_wire(x, ddl_type="DECIMAL")
                if parsed is None:
                    raise ValueError(
                        f"DynamoDB NS refused {x!r} — refuse silent Decimal invent"
                    )
                out.add(dynamo_number(parsed))
            return out
        if kind == "BS":
            from connectors.sql_bind import coerce_binary_wire

            return {coerce_binary_wire(x) if not isinstance(x, (bytes, bytearray)) else bytes(x) for x in items}
    if isinstance(value, str) and value.startswith("{") and "_df_ddb_set" in value:
        # Only a failed *parse* falls through to scalar handling. A member the
        # write path refuses must raise, or the envelope lands as a map and the
        # destination silently holds a document where a set was declared.
        try:
            parsed = json.loads(value, parse_float=Decimal)
        except Exception:
            parsed = None
        if isinstance(parsed, dict) and parsed.get("_df_ddb_set"):
            return _to_dynamo_value(parsed, source_type)
    upper = source_type.upper()
    if upper in {"BOOLEAN", "BOOL", "BIT"}:
        from connectors.sql_bind import coerce_boolean_wire

        coerced = coerce_boolean_wire(value)
        if coerced is not None and not isinstance(coerced, bool):
            raise ValueError(
                f"DynamoDB BOOLEAN refused unrecognized value {value!r} "
                "(would invent True from non-empty string)"
            )
        return coerced
    # Advertise numeric DDL as DynamoDB N — never silently store typed numbers as S.
    # ``N`` is the live carrier: the transform hands an extreme-exponent double
    # over as short scientific text ('1e+300'), which fell through to S (D139).
    if upper in _DYNAMO_NUMERIC_WIRE:
        return _to_dynamo_number(value, upper)
    if upper in {"JSON", "OBJECT", "ARRAY", "VARIANT", "SET"}:
        if isinstance(value, (dict, list, set)):
            return value
        if isinstance(value, str):
            try:
                def _reject(name: str) -> None:
                    raise ValueError(f"non-finite JSON constant: {name}")

                return json.loads(
                    value, parse_float=Decimal, parse_constant=_reject
                )
            except (json.JSONDecodeError, ValueError) as exc:
                raise ValueError(
                    f"DynamoDB JSON refused {value!r} "
                    "(refuse silent string invent)"
                ) from exc
        raise ValueError(
            f"DynamoDB JSON refused {value!r} "
            "(refuse silent pass-through invent)"
        )
    if upper in {
        "DATE",
        "TIME",
        "DATETIME",
        "TIMESTAMP",
        "TIMESTAMPTZ",
        "DATETIMEOFFSET",
        "TIMESTAMP_NTZ",
        "TIMESTAMP_LTZ",
        "TIMESTAMP_TZ",
    }:
        from connectors.sql_temporal import coerce_sql_temporal

        if isinstance(value, str) and not str(value).strip():
            raise ValueError(
                f"DynamoDB {upper} refused empty string {value!r} "
                "(refuse silent null invent / attribute wipe)"
            )
        parsed = coerce_sql_temporal(value, upper)
        # DynamoDB AttributeValue has no datetime. TypeSerializer rejects a
        # datetime object, so the S wire is RFC 3339 text. coerce_sql_temporal
        # UTC-normalizes TIMESTAMPTZ when no offset-storing engine is named,
        # which would rewrite +05:30 as +00:00. The text carrier can keep the
        # originating offset, so put that label back before isoformat.
        if isinstance(parsed, datetime):
            from services.offset_label import attach_offset_label, extract_offset_label

            label = extract_offset_label(value)
            if label is not None:
                parsed = attach_offset_label(parsed, label)
        if hasattr(parsed, "isoformat"):
            return parsed.isoformat()
        return parsed
    if upper in {"BINARY", "BLOB", "BYTEA", "VARBINARY"}:
        if isinstance(value, bytes):
            return value
        from connectors.sql_bind import coerce_binary_wire

        # Fail-closed — never UTF-8-invent bytes (Airbyte/Fivetran class).
        return coerce_binary_wire(value)
    if is_dynamo_numeric_wire(upper):
        # A parameterized numeric spelling (NUMERIC(12,6), DOUBLE PRECISION,
        # FLOAT8) is a number too. A float or Decimal skipped the range check
        # and boto3 raised Overflow/TypeError mid-write (D139 review); numeric
        # text is still a number, never an S attribute.
        if not isinstance(value, str):
            return _to_dynamo_number(value, upper)
        from services.transform_engine import decimal_wire_value

        if decimal_wire_value(value.strip()) is not None:
            return _to_dynamo_number(value, upper)
    return value


def _quarantine_unfit_dynamo_numbers(
    mapped_rows: list,
    target_cols: list[str],
    target_types: list[str],
    rejected_details: list[dict],
    policy: str,
    *,
    key_cols: set[str],
) -> list:
    """Hold out rows whose numeric cell DynamoDB's N cannot hold (D139).

    Runs before the strict check, like the decimal-fit matrix, so ``fail``
    aborts before any item is written and ``quarantine`` holds the row out.
    """
    from connectors.writer_common import append_write_quarantine_detail
    from services.value_serializer import is_missing_sentinel, is_reader_null_cell

    cols = [
        i for i, c in enumerate(target_cols)
        if c not in key_cols and i < len(target_types) and is_dynamo_numeric_wire(target_types[i])
    ]
    if not cols:
        return mapped_rows
    out = []
    for row_idx, row in enumerate(mapped_rows):
        cells = list(row)
        refused = None
        for i in cols:
            value = cells[i] if i < len(cells) else None
            if value is None or is_missing_sentinel(value) or is_reader_null_cell(value):
                continue
            try:
                _to_dynamo_value(value, target_types[i])
            except ValueError as exc:
                # DynamoNumberRangeError, or a value the declared numeric type
                # refuses (NUMERIC(12,6) fit, a bool): held out before the
                # first item is written, never raised from the middle of it.
                refused = (i, value, str(exc))
                break
        if refused is None:
            out.append(row)
            continue
        i, value, reason = refused
        append_write_quarantine_detail(
            rejected_details,
            {
                "row": row_idx + 1,
                "column": target_cols[i],
                "target": target_cols[i],
                "value": str(value)[:120],
                "reason": f"{reason} — quarantined",
                "policy": "write_quarantine",
                "chars": [],
            },
            mapped_row=cells,
            target_cols=target_cols,
        )
    return out


def _to_attr(value: Any, source_type: str) -> dict:
    from boto3.dynamodb.types import TypeSerializer

    ser = TypeSerializer()
    native = _to_dynamo_value(value, source_type)
    # TypeSerializer turns set[str] → SS, set[Decimal] → NS, set[bytes] → BS.
    return ser.serialize(native)


def _coerce_dynamo_cell(
    value: Any,
    *,
    col: str,
    logical_type: str,
    key_types: dict[str, str],
) -> Any:
    """Coerce Dynamo keys, collapsing numeric objects to numeric S-key identity.

    Numeric objects serialize to canonical numeric text so values equal under
    DynamoDB's N comparison share an S key; source strings retain their existing
    text identity, including formatting such as ``"1.00"``.
    """
    attr_type = key_types.get(col)
    if attr_type in {"S", "N", "B"}:
        from services.value_serializer import (
            is_missing_sentinel,
            is_reader_null_cell,
        )

        def refuse(reason: str) -> ValueError:
            return ValueError(
                f"DynamoDB key type {attr_type} refused {value!r} for {col!r} — {reason}"
            )

        from decimal import Decimal
        import math

        if isinstance(value, Decimal) and not value.is_finite():
            raise refuse("refuse non-finite key identity")
        if isinstance(value, float) and not math.isfinite(value):
            raise refuse("refuse non-finite key identity")
        if isinstance(value, (dict, list, tuple, set, frozenset)):
            raise refuse("refuse container key identity")
        if value is None or is_missing_sentinel(value) or is_reader_null_cell(value):
            reason = (
                "refuse silent empty-string invent (HASH/RANGE identity)"
                if attr_type == "S"
                else "refuse null or missing key identity"
            )
            raise refuse(reason)
        if isinstance(value, str) and "_df_ddb_set" in value:
            try:
                envelope = json.loads(value, parse_float=Decimal)
            except Exception:
                envelope = None
            if isinstance(envelope, dict) and envelope.get("_df_ddb_set"):
                raise refuse("refuse set envelope as scalar key identity")

    if attr_type == "S":
        from services.value_serializer import (
            canonical_numeric_key_text,
            is_reader_null_cell,
            present_cell_text,
        )

        if is_reader_null_cell(value) or (
            isinstance(value, str) and value.strip() == ""
        ) or isinstance(value, (bytes, bytearray, memoryview)):
            raise ValueError(
                f"DynamoDB key type S refused {value!r} for {col!r} — "
                "refuse silent empty-string invent (HASH/RANGE identity)"
            )
        if isinstance(value, (int, float, Decimal)) and not isinstance(value, bool):
            token = canonical_numeric_key_text(value)
        else:
            token = present_cell_text(value)
        if token is None or not str(token).strip():
            raise ValueError(
                f"DynamoDB key type S refused {value!r} for {col!r} — "
                "refuse silent empty-string invent (HASH/RANGE identity)"
            )
        return token
    if attr_type == "N":
        from services.value_serializer import is_reader_null_cell

        if isinstance(value, bool) or is_reader_null_cell(value) or (
            isinstance(value, str) and value.strip() == ""
        ):
            raise ValueError(
                f"DynamoDB key type N refused {value!r} for {col!r} — "
                "refuse silent null invent (HASH/RANGE identity)"
            )
        from connectors.sql_bind import coerce_decimal_wire

        try:
            parsed = coerce_decimal_wire(value, ddl_type="DECIMAL")
        except Exception as exc:
            raise ValueError(
                f"DynamoDB key type N refused {value!r} "
                "(refuse silent pass-through invent)"
            ) from exc
        if not isinstance(parsed, Decimal) or not parsed.is_finite():
            raise ValueError(
                f"DynamoDB key type N refused {value!r} "
                "(refuse silent pass-through invent)"
            )
        return parsed
    if attr_type == "B":
        from connectors.sql_bind import coerce_binary_wire

        if isinstance(value, bool) or (
            isinstance(value, str) and not value.strip()
        ):
            raise ValueError(
                f"DynamoDB key type B refused {value!r} for {col!r} — "
                "refuse empty or boolean key identity"
            )
        if not isinstance(value, (str, bytes, bytearray, memoryview)):
            raise ValueError(
                f"DynamoDB key type B refused {value!r} for {col!r} — "
                "refuse non-binary key identity"
            )
        try:
            binary = (
                coerce_binary_wire(value)
                if not isinstance(value, (bytes, bytearray, memoryview))
                else bytes(value)
            )
        except Exception as exc:
            raise ValueError(
                f"DynamoDB key type B refused {value!r} "
                "(refuse invalid binary key encoding)"
            ) from exc
        if not binary:
            raise ValueError(
                f"DynamoDB key type B refused {value!r} — refuse empty key identity"
            )
        return binary
    return value


def _sparse_update_item(
    client: Any,
    table: str,
    *,
    key_attrs: dict[str, Any],
    set_attrs: dict[str, Any],
) -> None:
    """UpdateItem SET present attrs only — PutItem would wipe omitted fields."""
    if not set_attrs:
        # Key-only sparse image: ensure the item exists without clearing attrs.
        # UpdateItem needs an expression, and inventing one wrote a synthetic
        # ``__df_touch`` attribute onto the customer's item that no mapping asked
        # for and nothing removes. A conditional PutItem of the key alone creates
        # the row when it is missing and fails its own condition when it is not,
        # which is exactly the no-op wanted for an existing row.
        from botocore.exceptions import ClientError

        names = {f"#k{i}": name for i, name in enumerate(key_attrs)}
        condition = " AND ".join(f"attribute_not_exists({alias})" for alias in names)
        try:
            client.put_item(
                TableName=table,
                Item=dict(key_attrs),
                ConditionExpression=condition,
                ExpressionAttributeNames=names,
            )
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") != "ConditionalCheckFailedException":
                raise
        return
    names: dict[str, str] = {}
    values: dict[str, Any] = {}
    parts: list[str] = []
    for i, (col, attr) in enumerate(set_attrs.items()):
        nk = f"#c{i}"
        vk = f":v{i}"
        names[nk] = col
        values[vk] = attr
        parts.append(f"{nk} = {vk}")
    client.update_item(
        TableName=table,
        Key=key_attrs,
        UpdateExpression="SET " + ", ".join(parts),
        ExpressionAttributeNames=names,
        ExpressionAttributeValues=values,
    )


# Bounded fan-out for per-item writes (UpdateItem / conditional PutItem).
_ITEM_WRITE_WORKERS = 8


#: ``_put_if_absent`` outcome: the key is stored with this row's content already.
PRESENT = "present"


def _put_if_absent(
    client: Any, table: str, key_attrs: dict[str, Any], item: dict
) -> bool | str:
    """PutItem only when no item holds this key.

    ``True`` written; :data:`PRESENT` when the stored item already holds this
    row (an unchanged source re-run into a key-addressed table); ``False`` when
    the key is stored with different content.
    """
    from botocore.exceptions import ClientError

    names = {f"#k{i}": name for i, name in enumerate(key_attrs)}
    try:
        client.put_item(
            TableName=table,
            Item=item,
            ConditionExpression=" AND ".join(f"attribute_not_exists({a})" for a in names),
            ExpressionAttributeNames=names,
            ReturnValuesOnConditionCheckFailure="ALL_OLD",
        )
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") != "ConditionalCheckFailedException":
            raise
        old = exc.response.get("Item")
        if old is None:
            old = client.get_item(TableName=table, Key=key_attrs, ConsistentRead=True).get("Item")
        return PRESENT if _same_item(old or {}, item) else False
    return True


def _same_item(stored: dict[str, Any], item: dict[str, Any]) -> bool:
    """Every attribute of ``item`` is stored with the same typed value
    (numbers compared as numbers: ``1.50`` is ``1.5``)."""
    from decimal import Decimal, InvalidOperation

    def same(a: Any, b: Any) -> bool:
        if isinstance(a, dict) and isinstance(b, dict) and set(a) == set(b) == {"N"}:
            try:
                return Decimal(str(a["N"])) == Decimal(str(b["N"]))
            except (InvalidOperation, ValueError):
                return a == b
        return a == b

    return all(name in stored and same(stored[name], value) for name, value in item.items())


def _apply_item_writes(
    client: Any, table: str, ops: list[tuple[dict, dict]], *, new_keys_only: bool
) -> tuple[list[bool | str | None], list[BaseException]]:
    """Per-item writes BatchWriteItem cannot express; an outcome per position.

    ``True`` applied, ``False`` key already stored with other content
    (conditional put), :data:`PRESENT` already stored with this content,
    ``None`` not applied because a write for that key raised. Every error is returned,
    not raised: a throttled key must not hide the items the other workers
    already stored, so the caller counts what was applied and then fails.

    BatchWriteItem carries only whole-item PutRequest / DeleteRequest — no
    UpdateItem and no ConditionExpression. TransactWriteItems is all-or-nothing
    (one stored key cancels up to 100 rows) at twice the write capacity. So
    each row is its own UpdateItem SET (upsert) or conditional PutItem (append),
    on at most ``_ITEM_WRITE_WORKERS`` threads; rows sharing a key run in
    order on one worker so the last image wins deterministically.
    """
    from concurrent.futures import ThreadPoolExecutor

    groups: dict[str, list[int]] = {}
    for pos, (key_attrs, _item) in enumerate(ops):
        ident = json.dumps(key_attrs, sort_keys=True, default=str)
        groups.setdefault(ident, []).append(pos)
    applied: list[bool | str | None] = [None] * len(ops)
    errors: list[BaseException] = []

    def _run(positions: list[int]) -> None:
        for pos in positions:
            key_attrs, item = ops[pos]
            try:
                if new_keys_only:
                    applied[pos] = _put_if_absent(client, table, key_attrs, item)
                    continue
                set_attrs = {k: v for k, v in item.items() if k not in key_attrs}
                _sparse_update_item(client, table, key_attrs=key_attrs, set_attrs=set_attrs)
                applied[pos] = True
            except Exception as exc:  # noqa: BLE001 — returned to the caller, which fails the write
                errors.append(exc)
                return  # later images of this key stay unapplied (order per key)

    if not ops:
        return applied, errors
    with ThreadPoolExecutor(max_workers=min(_ITEM_WRITE_WORKERS, len(groups))) as pool:
        for fut in [pool.submit(_run, positions) for positions in groups.values()]:
            fut.result()
    return applied, errors


def dynamodb_client_cfg(dest: dict[str, Any]) -> dict[str, Any]:
    """The client config the writer dials, from a resolved destination config.

    One derivation for the write and Gate-8's read-back (security follow-up 5):
    the listen port as the engine hands it to the writer, and ``ssl``, so the
    endpoint is the one ``egress_guard.aws_sdk_endpoint`` judged (a TLS
    endpoint used to be written over plain http). The destination's
    workspace, when the config has one, so the pre-dial check reads that
    workspace's egress allowlist (follow-up review 1, L4). The signing region
    is ``aws_common.resolve_region``'s: the region label in ``host`` (or in an
    ``amazonaws.com`` endpoint), else us-east-1.
    """
    from src.transfer.connector_capabilities import effective_port

    return {
        "host": dest.get("host") or "",
        "port": effective_port("dynamodb", dest.get("port")),
        "username": dest.get("username") or "",
        "password": dest.get("password") or "",
        "connection_string": dest.get("connection_string") or "",
        "endpoint_url": dest.get("endpoint_url") or "",
        "ssl": bool(dest.get("ssl")),
        "workspace_id": str(dest.get("workspace_id") or ""),
    }


def write_mapped_rows(
    *,
    host: str,
    port: int,
    database: str,
    username: str,
    password: str,
    schema: str,
    connection_string: str,
    ssl: bool,
    table_name: str,
    headers: list[str],
    data_rows: list[list[str]],
    mappings: list[dict],
    column_types: dict[str, str],
    on_checkpoint: Callable[[int, int, int], None] | None = None,
    create_table: bool = True,
    error_policy: str | None = None,
    backfill_new_fields: bool = False,
    endpoint_url: str = "",
    conflict_columns: list[str] | None = None,
    write_mode: str = "upsert",
    **_kwargs: Any,
) -> WriteResult:
    del schema, backfill_new_fields
    policy = transform_error_policy(error_policy)
    from services.sync_cursor import is_overwrite_sync

    # overwrite: whole-item PutItem (BatchWriteItem). upsert: UpdateItem SET of
    # the mapped attributes — PutItem deleted every attribute the mapping does
    # not write. append/insert: PutItem only where the key is absent; a stored
    # key is a rejected row, never a silent overwrite.
    mode = str(write_mode or "upsert").strip().lower()
    item_mode = (
        "put"
        if is_overwrite_sync(str(_kwargs.get("sync_mode") or ""))
        or mode in {"overwrite", "replace", "truncate"}
        else ("update" if mode in {"upsert", "merge"} else "new_only")
    )
    from services.duplicate_policy import current_match_action

    # skip_duplicates (dedupe_skip): only absent keys insert; a stored key is
    # rows_skipped with a Gate-8 marker — neither written nor rejected.
    skip_stored = item_mode == "update" and current_match_action() == "skip"
    if skip_stored:
        item_mode = "new_only"
    kept_markers: list[str] = []
    table = table_name or database
    cfg = dynamodb_client_cfg({
        "host": host,
        "port": port,
        "username": username,
        "password": password,
        "connection_string": connection_string,
        "endpoint_url": endpoint_url,
        "ssl": ssl,
    })
    # G11: dynamodb stores field / attribute names exactly as mapped.
    from connectors.destination_naming import writer_identifier

    # Map names resolve before any network call (G11); a refused mapping never
    # dials the table.
    target_cols, logical_types = resolve_target_columns(
        mappings, column_types, preserve_case=True,
        identifier=writer_identifier("dynamodb"), dest_db="dynamodb",
    )
    # Connect + describe before the write: AttributeDefinitions / sample must
    # win over Studio VARCHAR stamps (empty→NULL invent on live N/BOOL attrs).
    client = boto3_client("dynamodb", cfg)
    creating = bool(create_table) and not _table_exists(client, table)
    if creating:
        # Pending Map rows are skipped while table existence is unknown. A
        # confirmed create-new (the table is absent) resolves them, so the HASH
        # key and the mapped columns are what CREATE TABLE receives (D298).
        target_cols, logical_types = resolve_target_columns(
            mappings, column_types, preserve_case=True,
            identifier=writer_identifier("dynamodb"), dest_db="dynamodb",
            table_exists=False,
        )
    live_dest = _kwargs.get("destination_column_types")

    if creating:
        refusal = dynamodb_create_refusal(
            mappings,
            conflict_columns=conflict_columns or _kwargs.get("conflict_columns"),
        )
        if refusal:
            raise ValueError(refusal)
        _ensure_table(
            client,
            table,
            target_cols,
            mappings,
            logical_types,
            conflict_columns=conflict_columns or _kwargs.get("conflict_columns"),
        )

    from connectors.dynamodb_schema import (
        DynamoTableSchema,
        key_contract_violations,
        log_key_refusal,
        parse_table_description,
    )

    try:
        key_types = _table_key_types(client, table)
    except Exception as exc:
        logger.warning(
            "DynamoDB describe_table/key-schema parse failed table=%s error_class=%s",
            table,
            type(exc).__name__,
        )
        key_types = {}

    table_schema = getattr(key_types, "table_schema", None)
    if not isinstance(table_schema, DynamoTableSchema):
        try:
            description = client.describe_table(TableName=table)["Table"]
            table_schema = parse_table_description(description)
        except Exception as exc:
            logger.warning(
                "DynamoDB describe_table/key-schema parse failed table=%s error_class=%s",
                table,
                type(exc).__name__,
            )
            return WriteResult(
                ok=False,
                rows_written=0,
                table_name=table,
                target_schema=host or "",
                checksum="",
                chunks_completed=0,
                error=(
                    f"DynamoDB table {table!r} key schema could not be read "
                    f"({type(exc).__name__}) — refuse PutItem without a canonical "
                    "HASH/RANGE contract; check table name, region and "
                    "describe_table permission."
                ),
                rejected_details=[],
            )
    if not isinstance(table_schema, DynamoTableSchema):
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=table,
            target_schema=host or "",
            checksum="",
            chunks_completed=0,
            error=(
                f"DynamoDB table {table!r} key schema could not be read "
                "(invalid) — refuse PutItem without a canonical HASH/RANGE "
                "contract; check table name, region and describe_table permission."
            ),
            rejected_details=[],
        )
    key_types = table_schema.key_types

    requested_identity = (
        conflict_columns
        if conflict_columns is not None
        else _kwargs.get("conflict_columns")
    )
    key_violations = key_contract_violations(
        table_schema,
        mappings=mappings,
        column_types=column_types,
        conflict_columns=requested_identity,
    )
    if key_violations:
        for violation in key_violations:
            log_key_refusal(
                phase="execute",
                table=table,
                column=violation.column,
                key_role=violation.key_role,
                expected_scalar=violation.expected_scalar,
                reason=violation.reason,
            )
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=table,
            target_schema=host or "",
            checksum="",
            chunks_completed=0,
            error="; ".join(str(violation) for violation in key_violations),
        )

    # Always probe live carriers after KeySchema is confirmed (do not gate on a
    # prior describe blip — create-new still rematerializes from AttrDefs).
    physical, sample_ok, items_seen, scanned = _fetch_dynamo_physical_types(
        client, table, target_cols
    )
    try:
        item_count = int(
            client.describe_table(TableName=table)["Table"].get("ItemCount", 0) or 0
        )
    except Exception:
        item_count = -1
    # Emptiness is known only from an unfiltered Scan that ran and came back
    # with nothing. ``sample_ok`` alone does not say that: no Scan runs when every
    # mapped column is already a declared key attribute.
    emptiness_proven = scanned and sample_ok and items_seen == 0
    # A table is proven populated by *seeing* an item, or by a positive ItemCount
    # when nothing was observed directly. ItemCount cannot overrule the Scan in
    # either direction: AWS refreshes it roughly every six hours, so it reads
    # zero for a table loaded minutes ago and stays positive for one emptied
    # minutes ago — which forced live-DDL proof on an empty table and rejected a
    # legitimate Map-only first load.
    holds_data = items_seen > 0 or (item_count > 0 and not emptiness_proven)

    from connectors.writer_common import resolve_studio_or_map_dest_types

    dest_types, studio_err = resolve_studio_or_map_dest_types(
        target_cols,
        mappings,
        column_types,
        logical_types=logical_types,
        studio_types=live_dest if isinstance(live_dest, dict) else None,
        product="DynamoDB",
    )
    if studio_err and emptiness_proven and isinstance(live_dest, dict):
        from connectors.dynamodb_schema import nonkey_attribute_gaps

        gaps = nonkey_attribute_gaps(table_schema, target_cols, live_dest)
        if gaps and all(table_schema.is_unconstrained(column) for column in gaps):
            map_types, map_error = resolve_studio_or_map_dest_types(
                target_cols,
                mappings,
                column_types,
                logical_types=logical_types,
                studio_types=None,
                product="DynamoDB",
            )
            if not map_error:
                dest_types = dict(map_types or {})
                live_by_folded_name = {
                    str(name).casefold(): carrier
                    for name, carrier in live_dest.items()
                    if str(carrier or "").strip()
                }
                for column in target_cols:
                    carrier = live_by_folded_name.get(str(column).casefold())
                    if carrier:
                        dest_types[column] = carrier
                studio_err = None

    mapped_data_cols = [c for c in target_cols if c]
    studio_live = isinstance(live_dest, dict) and all(
        str(live_dest.get(c) or "").strip() for c in mapped_data_cols
    )
    # No live AttrDefs/sample: partial Studio must not soft-bind Map VARCHAR
    # (empty table / failed introspect — parity with Mongo/Redis empty sinks).
    if studio_err and not physical:
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=table,
            target_schema=host or "",
            checksum="",
            chunks_completed=0,
            error=studio_err,
        )
    # Populated, or emptiness unproven, plus a failed non-key sample → refuse
    # Map-only bind.
    if (
        (holds_data or not emptiness_proven)
        and mapped_data_cols
        and not studio_live
        and (not sample_ok or not physical)
    ):
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=table,
            target_schema=host or "",
            checksum="",
            chunks_completed=0,
            error=(
                f"DynamoDB table {table!r} exists but live attribute types were "
                "unavailable — refuse Map VARCHAR bind (empty→NULL invent risk). "
                "Re-run destination schema introspect and retry."
            ),
        )

    # Partial AttrDef/sample coverage: Studio may fill gaps; else require_physical.
    # A table proven empty by a successful scan is the one case that may skip
    # this, so Map-only create-new is not refused against key-only AttrDefs.
    if mapped_data_cols and (
        holds_data or not emptiness_proven or (bool(studio_err) and bool(physical))
    ):
        from connectors.writer_common import require_physical_types_for_existing_table

        effective_physical = dict(physical)
        if isinstance(live_dest, dict):
            for c in mapped_data_cols:
                if (
                    effective_physical.get(c)
                    or effective_physical.get(str(c).lower())
                    or effective_physical.get(str(c).upper())
                ):
                    continue
                st = str(live_dest.get(c) or "").strip()
                if st:
                    effective_physical[c] = st
        phys_err = require_physical_types_for_existing_table(
            table_existed=True,
            physical=effective_physical,
            dialect_label="DynamoDB",
            target_cols=mapped_data_cols,
        )
        if phys_err:
            return WriteResult(
                ok=False,
                rows_written=0,
                table_name=table,
                target_schema=host or "",
                checksum="",
                chunks_completed=0,
                error=studio_err or phys_err,
            )
        physical = effective_physical

    errors: list[str] = []
    rejected_details: list[dict] = []
    _force_remap = bool(studio_err)
    accepted_source_rows: list[int] = []
    remat = _dynamo_rematerialize_if_physical_differs(
        physical=physical,
        dest_types=dest_types,
        target_cols=target_cols,
        headers=headers,
        data_rows=data_rows,
        mappings=mappings,
        column_types=column_types,
        logical_types=logical_types,
        policy=policy,
        conflict_columns=conflict_columns,
        destination_column_nullability=_kwargs.get("destination_column_nullability"),
        force_remap=_force_remap,
        accepted_source_rows=accepted_source_rows,
    )
    if remat is not None:
        mapped_rows, errors, rejected_details, dest_types = remat
    elif _force_remap:
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=table,
            target_schema=host or "",
            checksum="",
            chunks_completed=0,
            error=(
                "DynamoDB live attribute types incomplete for mapped fields — "
                "refuse Map VARCHAR rematerialize invent. Re-run "
                "destination schema introspect and retry."
            ),
            rejected_details=[],
        )
    else:
        mapped_rows, errors, rejected_details = build_mapped_rows_with_details(
            headers=headers,
            data_rows=data_rows,
            mappings=mappings,
            target_cols=target_cols,
            column_types=column_types,
            dest_types=dest_types,
            preserve_case=True,
            error_policy=policy,
            dest_kind="dynamodb",
            destination_pk_columns=list(conflict_columns or []) or None,
            destination_column_nullability=_kwargs.get(
                "destination_column_nullability"
            ),
            accepted_source_rows=accepted_source_rows,
        )

    from connectors.writer_common import apply_write_quarantine_matrix, reject_on_strict_policy

    mapped_rows = _preserve_numeric_s_key_objects(
        mapped_rows,
        source_row_numbers=accepted_source_rows,
        data_rows=data_rows,
        headers=headers,
        mappings=mappings,
        target_cols=target_cols,
        key_schema=table_schema,
    )
    # Partial Studio: never soft-fill quarantine carriers from Map logicals
    # (empty→NULL invent on typed key/attr schemas) — ES/Redis parity.
    if studio_err:
        missing = [
            c
            for c in target_cols
            if c and not str(dest_types.get(c) or "").strip()
        ]
        if missing:
            sample = ", ".join(repr(c) for c in missing[:12])
            return WriteResult(
                ok=False,
                rows_written=0,
                table_name=table,
                target_schema=host or "",
                checksum="",
                chunks_completed=0,
                error=(
                    f"DynamoDB mapped attribute(s) {sample} lack live carriers "
                    "under partial Studio — refuse Map logical quarantine invent. "
                    "Re-run destination schema introspect and retry."
                ),
                rejected_details=[],
            )
        tgt_types = [str(dest_types.get(c) or "").strip() for c in target_cols]
    else:
        tgt_types = [
            str(
                dest_types.get(c)
                or (logical_types[i] if i < len(logical_types) else "")
                or ""
            )
            for i, c in enumerate(target_cols)
        ]

    mapped_rows = apply_write_quarantine_matrix(
        mapped_rows,
        target_cols,
        tgt_types,
        rejected_details,
        policy,
        dialect_label="DynamoDB",
        mappings=mappings,
    )
    mapped_rows = _quarantine_unfit_dynamo_numbers(
        mapped_rows, target_cols, tgt_types, rejected_details, policy, key_cols=set(key_types),
    )
    _map_abort = reject_on_strict_policy(policy, rejected_details, "DynamoDB", errors)
    if _map_abort:
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=table,
            target_schema=host or "",
            checksum="",
            chunks_completed=0,
            error=_map_abort or f"Transform errors: {'; '.join(errors[:3])}",
            warnings=errors[:10],
            rejected_rows=len({d["row"] for d in rejected_details}),
            rejected_details=list(rejected_details),
        )

    written = 0
    batch_size = 25
    # Filter out rows with incomplete Dynamo key components before BatchWrite.
    from services.value_serializer import is_missing_sentinel

    valid_rows: list[list[Any]] = []
    valid_row_numbers: list[int] = []
    for row_idx, row in enumerate(mapped_rows):
        key_ok = True
        for key_col, attr_type in key_types.items():
            if key_col not in target_cols:
                key_ok = False
                key_role = next(
                    key.key_type for key in table_schema.keys if key.name == key_col
                )
                log_key_refusal(
                    phase="execute",
                    table=table,
                    column=key_col,
                    key_role=key_role,
                    expected_scalar=attr_type,
                    reason="key_not_mapped",
                )
                detail = {
                    "row": row_idx + 1,
                    "column": key_col,
                    "target": key_col,
                    "value": "",
                    "reason": (
                        f"DynamoDB key attribute `{key_col}` is not mapped — "
                        "refuse silent PutItem without HASH/RANGE identity"
                    ),
                    "policy": "write_fail" if policy == "fail" else "write_quarantine",
                    "chars": [],
                }
                rejected_details.append(detail)
                if policy == "fail":
                    return WriteResult(
                        ok=False,
                        rows_written=0,
                        table_name=table,
                        target_schema=host or "",
                        checksum="",
                        chunks_completed=0,
                        error=detail["reason"],
                        rejected_rows=len({d["row"] for d in rejected_details}),
                        rejected_details=list(rejected_details),
                    )
                break
            i = target_cols.index(key_col)
            value = row[i] if i < len(row) else None
            from services.cdc_identity import is_present_cdc_row_key

            if not is_present_cdc_row_key(value) or (
                attr_type == "S" and isinstance(value, str) and value.strip() == ""
            ):
                key_ok = False
                key_role = next(
                    key.key_type for key in table_schema.keys if key.name == key_col
                )
                log_key_refusal(
                    phase="execute",
                    table=table,
                    column=key_col,
                    key_role=key_role,
                    expected_scalar=attr_type,
                    reason="missing_or_empty_key",
                    value=value,
                )
                detail = {
                    "row": row_idx + 1,
                    "column": key_col,
                    "target": key_col,
                    "value": "" if value is None else str(value)[:120],
                    "reason": (
                        f"DynamoDB key attribute `{key_col}` missing/empty — "
                        "refuse silent empty-string identity collapse"
                    ),
                    "policy": "write_fail" if policy == "fail" else "write_quarantine",
                    "chars": [],
                }
                rejected_details.append(detail)
                if policy == "fail":
                    return WriteResult(
                        ok=False,
                        rows_written=0,
                        table_name=table,
                        target_schema=host or "",
                        checksum="",
                        chunks_completed=0,
                        error=detail["reason"],
                        rejected_rows=len({d["row"] for d in rejected_details}),
                        rejected_details=list(rejected_details),
                    )
                break
            wire_type = (
                tgt_types[i]
                if i < len(tgt_types) and str(tgt_types[i] or "").strip()
                else (logical_types[i] if i < len(logical_types) else "")
            )
            try:
                _coerce_dynamo_cell(
                    value,
                    col=key_col,
                    logical_type=wire_type,
                    key_types=key_types,
                )
            except ValueError as exc:
                key_ok = False
                key_role = next(
                    key.key_type for key in table_schema.keys if key.name == key_col
                )
                log_key_refusal(
                    phase="execute",
                    table=table,
                    column=key_col,
                    key_role=key_role,
                    expected_scalar=attr_type,
                    reason="key_value_refused",
                    value=value,
                )
                detail = {
                    "row": row_idx + 1,
                    "column": key_col,
                    "target": key_col,
                    "value": "" if value is None else str(value)[:120],
                    "reason": str(exc),
                    "policy": "write_fail" if policy == "fail" else "write_quarantine",
                    "chars": [],
                }
                rejected_details.append(detail)
                if policy == "fail":
                    return WriteResult(
                        ok=False,
                        rows_written=0,
                        table_name=table,
                        target_schema=host or "",
                        checksum="",
                        chunks_completed=0,
                        error=detail["reason"],
                        rejected_rows=len({d["row"] for d in rejected_details}),
                        rejected_details=list(rejected_details),
                    )
                break
        if key_ok:
            valid_rows.append(row)
            valid_row_numbers.append(row_idx + 1)

    chunks = max(1, (len(valid_rows) + batch_size - 1) // batch_size) if valid_rows else 1
    from connectors.writer_common import row_has_missing_sentinel

    applied_rows: list[list[Any]] = []
    try:
        for chunk_idx in range(0 if not valid_rows else chunks):
            if not valid_rows:
                break
            slice_rows = valid_rows[chunk_idx * batch_size : (chunk_idx + 1) * batch_size]
            slice_numbers = valid_row_numbers[chunk_idx * batch_size : (chunk_idx + 1) * batch_size]
            request_items = []
            item_ops: list[tuple[dict, dict]] = []
            item_rows: list[tuple[int, list[Any]]] = []
            chunk_written = 0
            for row_number, row in zip(slice_numbers, slice_rows):
                sparse = row_has_missing_sentinel(row)
                item: dict[str, Any] = {}
                for i, col in enumerate(target_cols):
                    value = row[i]
                    # STOP_COLUMN / coerce_null omit — never PutItem the sentinel string.
                    if is_missing_sentinel(value):
                        continue
                    # Wire coerce must use live dest_types (tgt_types), never Map-only
                    # logical_types — VARCHAR stamp + live INTEGER invents empty strings.
                    wire_type = (
                        tgt_types[i]
                        if i < len(tgt_types) and str(tgt_types[i] or "").strip()
                        else (
                            ""
                            if studio_err
                            else (
                                logical_types[i] if i < len(logical_types) else ""
                            )
                        )
                    )
                    if studio_err and not str(wire_type or "").strip():
                        raise ValueError(
                            f"DynamoDB attribute {target_cols[i]!r} lacks live "
                            "carrier under partial Studio — refuse Map logical "
                            "wire invent"
                        )
                    value = _coerce_dynamo_cell(
                        value, col=col, logical_type=wire_type, key_types=key_types
                    )
                    # HASH/RANGE encode type must match KeySchema S/N/B — never let a
                    # live INTEGER stamp re-serialize a string key as AttributeValue N.
                    if col in key_types:
                        encode_type = {
                            "S": "VARCHAR",
                            "N": "DECIMAL",
                            "B": "BINARY",
                        }.get(key_types[col], wire_type)
                    else:
                        encode_type = wire_type
                    item[col] = _to_attr(value, encode_type)

                if item_mode != "put":
                    item_ops.append(({k: item[k] for k in key_types if k in item}, item))
                    item_rows.append((row_number, row))
                    continue
                if sparse:
                    # BatchWrite PutItem replaces the whole item — sparse CDC /
                    # STOP_COLUMN must UpdateItem SET present attrs only.
                    key_attrs = {k: item[k] for k in key_types if k in item}
                    if len(key_attrs) != len(key_types):
                        # Defense-in-depth: key preflight should have held these out.
                        rejected_details.append(
                            {
                                "row": "",
                                "column": ",".join(key_types),
                                "target": table,
                                "value": "",
                                "reason": (
                                    "DynamoDB sparse UpdateItem skipped — incomplete "
                                    "HASH/RANGE key after DF_MISSING omit"
                                ),
                                "policy": "write_quarantine",
                                "chars": [],
                            }
                        )
                        continue
                    set_attrs = {k: v for k, v in item.items() if k not in key_types}
                    _sparse_update_item(
                        client, table, key_attrs=key_attrs, set_attrs=set_attrs
                    )
                    chunk_written += 1
                    applied_rows.append(row)
                else:
                    request_items.append({"PutRequest": {"Item": item}})
                    chunk_written += 1
                    applied_rows.append(row)
            if request_items:
                _batch_write_with_retry(client, table, request_items)
            outcomes, item_errors = _apply_item_writes(
                client, table, item_ops, new_keys_only=item_mode == "new_only"
            )
            for (row_number, row), applied in zip(item_rows, outcomes):
                if applied is True:
                    chunk_written += 1
                    applied_rows.append(row)
                    continue
                if applied is None:
                    continue  # its write raised: reported by the error below
                if skip_stored or applied == PRESENT:
                    marker_cols = [
                        c for c in (conflict_columns or list(key_types)) if c in target_cols
                    ] or list(key_types)
                    kept_markers.append(
                        identity_marker(tuple(row[target_cols.index(c)] for c in marker_cols))
                    )
                    continue
                key_names = ",".join(key_types)
                rejected_details.append(
                    {
                        "row": row_number,
                        "column": key_names,
                        "target": table,
                        "value": "",
                        "reason": (
                            f"DynamoDB key ({key_names}) already stored — append never "
                            "overwrites an existing item; use upsert to update it"
                        ),
                        "policy": "write_fail" if policy == "fail" else "write_quarantine",
                        "chars": [],
                    }
                )
            written += chunk_written
            if item_errors:
                # Count what the other workers stored, then fail the write.
                raise item_errors[0]
            if policy == "fail" and not skip_stored and not all(outcomes):
                break
            if on_checkpoint:
                on_checkpoint(chunk_idx + 1, chunks, written)

        from connectors.aws_common import resolve_endpoint_url, resolve_region

        region = resolve_region(cfg)
        endpoint = resolve_endpoint_url(cfg)
        _final_abort = reject_on_strict_policy(policy, rejected_details, "DynamoDB")
        if _final_abort:
            return WriteResult(
                ok=False,
                rows_written=written,
                table_name=table,
                target_schema=endpoint or region,
                checksum="",
                chunks_completed=chunks if valid_rows else 0,
                error=_final_abort,
                warnings=errors[:10],
                rejected_rows=len({d["row"] for d in rejected_details}),
                rejected_details=list(rejected_details),
            )
        return WriteResult(
            ok=True,
            rows_written=written,
            table_name=table,
            target_schema=endpoint or region,
            checksum=row_checksum(
                applied_rows,
                target_cols,
                dest_db_type="dynamodb",
                dest_types=dest_types,
            ),
            chunks_completed=chunks if valid_rows else 0,
            # G11: the operator's legacy_field_policy=write_new, on the run.
            warnings=([str(a) for a in (_kwargs.get("legacy_field_ack") or [])] + errors)[:10],
            rejected_rows=len({d["row"] for d in rejected_details}),
            rejected_details=list(rejected_details),
            coerced_null_rows=_coerced_null_row_count(rejected_details, policy),
            rows_skipped=len(kept_markers),
            meta={
                **gate8_writer_meta(applied_rows, target_cols),
                **({"skipped_identity_keys": kept_markers} if kept_markers else {}),
            },
        )
    except Exception as exc:
        return WriteResult(
            ok=False, rows_written=written, table_name=table, target_schema=host or "",
            checksum="", chunks_completed=0, error=str(exc),
            rejected_details=list(rejected_details) if "rejected_details" in locals() else [],
            rejected_rows=len(rejected_details) if "rejected_details" in locals() else 0,
        )


def _table_key_types(client, table: str) -> dict[str, str]:
    """Return key attribute names -> DynamoDB type ('S', 'N', 'B') for an existing table."""
    from botocore.exceptions import ClientError

    try:
        from connectors.dynamodb_schema import parse_table_description

        info = client.describe_table(TableName=table)["Table"]
        return _ParsedDynamoKeyTypes(parse_table_description(info))
    except (ClientError, KeyError, TypeError, ValueError) as exc:
        logger.warning(
            "DynamoDB key schema read failed table=%s error_class=%s",
            table,
            type(exc).__name__,
        )
        return {}


class _ParsedDynamoKeyTypes(dict[str, str]):
    def __init__(self, schema: Any) -> None:
        super().__init__(schema.key_types)
        self.table_schema = schema


def _attr_type_for_logical(logical: str) -> str:
    """Key ``AttributeType`` for a column's declared type.

    Callers resolve types through Map, which stamps DynamoDB's own carriers
    (``N`` / ``S`` / ``B`` / ``BOOL``) — reading only SQL spellings created the
    key as ``S`` for a numeric identity, so an INTEGER id landed as text and the
    read-back collapsed VARCHAR → BIGINT. ``BOOL`` is deliberately not a key
    carrier: DynamoDB keys are S, N or B only.
    """
    upper = (logical or "").upper().replace(" ", "")
    if upper in {"N", "S", "B"}:
        return upper
    if upper.startswith("DECIMAL") or upper in {
        "INTEGER", "NUMERIC", "FLOAT", "DOUBLE", "LONG", "BIGINT", "NUMBER",
    }:
        return "N"
    if upper in {"BINARY", "BLOB", "BYTEA", "VARBINARY"}:
        return "B"
    return "S"


def _mapped_create_columns(mappings: list[dict] | None) -> list[str]:
    """Target names a create-new table can be built from, pending rows included."""
    from services.mapping_constraints import is_intentional_omit

    cols: list[str] = []
    for raw in mappings or []:
        # An omitted column is not created; a malformed row is not a column.
        if not isinstance(raw, dict) or is_intentional_omit(raw):
            continue
        name = str(raw.get("target") or raw.get("target_column") or "").strip()
        if name and name not in cols:
            cols.append(name)
    return cols


def dynamodb_create_refusal(
    mappings: list[dict] | None,
    *,
    conflict_columns: list[str] | None = None,
) -> str:
    """Empty when a missing DynamoDB table can be created. Else the refusal.

    Validate and the writer ask the same question (D298): a create-new table
    needs mapped columns and a HASH key from the upsert key, the source
    primary key, or an identity column. Neither side invents a key.
    """
    cols = _mapped_create_columns(mappings)
    keys = [str(c).strip() for c in (conflict_columns or []) if str(c).strip()]
    if not cols and not keys:
        return (
            "DynamoDB table does not exist and no columns were provided to "
            "create it. Map the columns and declare a HASH key (the upsert "
            "key or the source primary key) before Confirm."
        )
    try:
        _resolve_key_schema(
            cols or keys,
            list(mappings or []),
            conflict_columns=keys or None,
            source_types=None,
        )
    except ValueError as exc:
        return str(exc)
    return ""


def _table_exists(client, table: str) -> bool:
    from botocore.exceptions import ClientError

    try:
        client.describe_table(TableName=table)
        return True
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") != "ResourceNotFoundException":
            raise
        return False


def _resolve_key_schema(
    target_cols: list[str],
    mappings: list[dict],
    *,
    conflict_columns: list[str] | None,
    source_types: list[str] | None,
) -> list[tuple[str, str, str]]:
    """Return [(name, KeyType, AttrType), ...] for create-table.

    Prefer explicit conflict_columns (HASH, optional RANGE). Refuse inventing a
    key from an arbitrary first column when no identity metadata is available.
    """
    if conflict_columns:
        from connectors.writer_common import resolve_conflict_targets

        conflict = resolve_conflict_targets(conflict_columns, target_cols, strict=True)
    else:
        conflict = []
    if not conflict:
        # Legacy soft path only when a clear identity name exists.
        preferred = {"id", "_id", "pk", "sk", "uuid", "key"}
        lower_map = {c.lower(): c for c in target_cols}
        for name in preferred:
            if name in lower_map:
                conflict = [lower_map[name]]
                break
        if not conflict:
            for c in target_cols:
                if c.lower().endswith("_id"):
                    conflict = [c]
                    break
    if not conflict:
        raise ValueError(
            "DynamoDB create-table requires conflict_columns (HASH[, RANGE]) "
            "or a clear identity column (id/_id/*_id); refusing to invent a key "
            "from the first mapped column"
        )
    keys: list[tuple[str, str, str]] = []
    for i, col in enumerate(conflict[:2]):
        logical = ""
        if source_types and col in target_cols:
            logical = source_types[target_cols.index(col)] or ""
        keys.append((col, "HASH" if i == 0 else "RANGE", _attr_type_for_logical(logical)))
    return keys


def _ensure_table(
    client,
    table: str,
    target_cols: list[str],
    mappings: list[dict],
    source_types: list[str] | None = None,
    *,
    conflict_columns: list[str] | None = None,
) -> None:
    from botocore.exceptions import ClientError

    try:
        client.describe_table(TableName=table)
        return
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") != "ResourceNotFoundException":
            raise
    if not target_cols:
        raise ValueError(f"DynamoDB table `{table}` does not exist and no columns were provided to create it.")
    key_schema = _resolve_key_schema(
        target_cols,
        mappings,
        conflict_columns=conflict_columns,
        source_types=source_types,
    )
    # Deduplicate attribute definitions (HASH/RANGE may share names only once).
    attr_defs = []
    seen: set[str] = set()
    for name, _kt, at in key_schema:
        if name in seen:
            continue
        seen.add(name)
        attr_defs.append({"AttributeName": name, "AttributeType": at})
    client.create_table(
        TableName=table,
        AttributeDefinitions=attr_defs,
        KeySchema=[{"AttributeName": name, "KeyType": kt} for name, kt, _at in key_schema],
        BillingMode="PAY_PER_REQUEST",
    )
    waiter = client.get_waiter("table_exists")
    waiter.wait(TableName=table)


def _batch_write_with_retry(client, table: str, request_items: list[dict], retries: int = 5) -> None:
    pending = {table: request_items}
    for _ in range(retries):
        if not pending.get(table):
            return
        resp = client.batch_write_item(RequestItems=pending)
        pending = resp.get("UnprocessedItems") or {}
    if pending.get(table):
        raise RuntimeError(f"DynamoDB batch write left {len(pending[table])} unprocessed items")
