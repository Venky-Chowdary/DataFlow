"""Weaviate vector destination writer — turns rows into upserted objects.

Uses the Weaviate REST API (``/v1``) so no extra Python client is required.
Classes use ``vectorizer: none`` — Datawrap supplies embeddings via
``services/vectorization.py``. Delivery is at-least-once upsert by object id.
"""

from __future__ import annotations

import importlib.util
import json
import math
import re
import uuid
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Callable

from services.value_serializer import (
    cell_to_string,
    json_dumps_exact_text,
    load_http_json,
    sanitize_json_value,
)

from connectors.writer_common import reject_on_strict_policy, WriteResult as _WriteResult
from services.connector_auth import resolve_api_key


_RESERVED_PROPERTIES = ("id", "_id", "vector", "_additional", "class")


def _requests_session() -> Any:
    import requests
    from requests.adapters import HTTPAdapter
    from urllib3.util.retry import Retry

    session = requests.Session()
    retry = Retry(
        total=3,
        backoff_factor=0.5,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("HEAD", "GET", "PUT", "POST"),
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    from services.egress_guard import redirect_guard_hook

    session.hooks["response"].append(redirect_guard_hook())
    return session


def _base_url(host: str, port: int, ssl: bool, connection_string: str = "") -> str:
    from connectors.url_authority import http_service_base_url
    from services.egress_guard import assert_connector_dial_allowed

    if connection_string.strip():
        url = connection_string.rstrip("/")
    else:
        url = http_service_base_url(host, port, ssl, 8080)
    assert_connector_dial_allowed(url, point="http_client")
    return url


def _headers(api_key: str) -> dict[str, str]:
    headers = {"Content-Type": "application/json"}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    return headers


def _class_name(name: str) -> str:
    """Weaviate class names must start with uppercase letter."""
    cleaned = re.sub(r"[^a-zA-Z0-9_]", "_", (name or "DataflowChunk").strip()) or "DataflowChunk"
    if cleaned[0].isdigit():
        cleaned = f"C_{cleaned}"
    return cleaned[0].upper() + cleaned[1:]


def _object_uuid(raw: str) -> str:
    """Weaviate object ids must be UUID strings; map stable hashes deterministically.

    Empty input raises — never uuid4(), which would duplicate under at-least-once retry.
    """
    text = (raw or "").strip()
    if not text:
        raise ValueError("missing id — refuse random UUID (non-idempotent)")
    try:
        return str(uuid.UUID(text))
    except ValueError:
        pass
    if len(text) == 32 and all(c in "0123456789abcdef" for c in text.lower()):
        return str(uuid.UUID(hex=text))
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"dataflow:weaviate:{text}"))


@dataclass
class WriteResult(_WriteResult):
    driver: str = "requests"
    load_method: str = "weaviate_upsert"


def list_classes(
    *,
    host: str = "",
    port: int = 8080,
    api_key: str = "",
    ssl: bool = False,
    connection_string: str = "",
    **_kwargs: Any,
) -> list[str]:
    """Class names from ``GET /v1/schema``. An empty list is an empty cluster.

    A non-200 response raises. Listing classes does not make Weaviate a
    supported source.
    """
    session = _requests_session()
    resp = session.get(
        f"{_base_url(host, port, ssl, connection_string)}/v1/schema",
        headers=_headers(api_key),
        timeout=10,
    )
    if resp.status_code != 200:
        raise RuntimeError(f"Weaviate schema list returned {resp.status_code}")
    body = resp.json() if resp.content else {}
    classes = body.get("classes") if isinstance(body, dict) else None
    names = [
        str(row.get("class")).strip()
        for row in (classes or [])
        if isinstance(row, dict) and str(row.get("class") or "").strip()
    ]
    return sorted(set(names))


def test_weaviate(
    *,
    host: str = "",
    port: int = 8080,
    api_key: str = "",
    ssl: bool = False,
    connection_string: str = "",
    **_kwargs: Any,
) -> tuple[bool, str]:
    """Quick connectivity check for Weaviate."""
    try:
        session = _requests_session()
        resp = session.get(
            f"{_base_url(host, port, ssl, connection_string)}/v1/meta",
            headers=_headers(api_key),
            timeout=10,
        )
        if resp.status_code in {200, 401}:
            return True, "Weaviate reachable"
        return False, f"Weaviate returned {resp.status_code}"
    except Exception as exc:
        return False, str(exc)


# Properties the writer itself stores on every object.
_WRITER_PROPERTIES = frozenset({
    "content", "source_id", "chunk_index", "filename", "page", "heading", "element_type",
})


def weaviate_property_name(name: str, live_names: Any = ()) -> str:
    """The Weaviate property a mapped column is stored as.

    Weaviate lower-cases a property's first letter, so Oracle's NAME was stored
    as ``nAME`` and ID as ``iD`` (D251). A folded all-upper-case identifier is
    stored lower-case; any other name follows Weaviate's own rule. A property
    the class already has under the same name in any case keeps its spelling,
    and a lower-cased name never takes over a property the writer owns.
    """
    text = str(name or "")
    if not text:
        return text
    folded = text.lower()
    for existing in live_names or ():
        if str(existing).lower() == folded:
            return str(existing)
    weaviate_rule = text[:1].lower() + text[1:]
    if text.isupper() and folded not in _WRITER_PROPERTIES:
        return folded
    return weaviate_rule


def _weaviate_property_keys(keys: Any, live_names: Any = ()) -> dict[str, str]:
    """Stored property per metadata key; two keys never share one property."""
    out: dict[str, str] = {}
    taken: set[str] = set()
    ordered = sorted(keys, key=lambda k: weaviate_property_name(k, live_names) != k)
    for key in ordered:
        name = weaviate_property_name(key, live_names)
        if name in taken:
            name = key[:1].lower() + key[1:]
        if name in taken:
            name = key
        out[key] = name
        taken.add(name)
    return out


def _live_property_names(schema_doc: Any) -> list[str]:
    if not isinstance(schema_doc, dict):
        return []
    return [
        str(p["name"])
        for p in schema_doc.get("properties") or []
        if isinstance(p, dict) and p.get("name")
    ]


def build_weaviate_objects(
    vector_rows: list[dict[str, Any]],
    *,
    class_name: str,
    dimension: int,
    live_property_names: Any = (),
    text_properties: Any = (),
    native_properties: Mapping[str, str] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Map Datawrap vector rows to Weaviate batch objects (testable, no I/O).

    Returns ``(objects, rejected)``. Missing embeddings are rejected — never
    fabricated as zero vectors. Missing ids → deterministic UUID over
    source_id+chunk+content (retry-safe), else quarantine.
    ``text_properties`` (stored names) hold the exact text of the cell: a
    boolean, number, list or object bound there is sent as its canonical
    text, as the plan says (D293).
    """
    from services.vector_embedding import (
        coerce_chunk_index,
        coerce_embedding,
        embedding_reject_reason,
        vector_cell_token,
        vector_fallback_material,
        vector_reject_row_label,
    )

    objects: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []
    for row in vector_rows:
        from connectors.writer_common import vector_prepare_metadata

        meta = vector_prepare_metadata(row.get("metadata") or {})
        stored = _weaviate_property_keys(list(meta), live_property_names)
        props = {stored[k]: v for k, v in meta.items()}
        for name in text_properties:
            if name in props and not isinstance(props[name], str):
                props[name] = cell_to_string(props[name])
        for name, kind in (native_properties or {}).items():
            if name in props:
                props[name] = _weaviate_native_cell(props[name], kind)
        props["content"] = vector_cell_token(row.get("content"))
        props["source_id"] = vector_cell_token(row.get("source_id"))
        try:
            chunk = coerce_chunk_index(row.get("chunk_index"))
        except ValueError as exc:
            rejected.append({
                "row": vector_reject_row_label(row),
                "column": "chunk_index",
                "target": "chunk_index",
                "value": cell_to_string(row.get("chunk_index")),
                "reason": str(exc),
                "policy": "quarantine",
            })
            continue
        props["chunk_index"] = chunk
        for reserved in _RESERVED_PROPERTIES:
            props.pop(reserved, None)
        vector, err = coerce_embedding(row.get("embedding"), expected_dimension=dimension)
        if err or vector is None:
            rejected.append({
                "row": vector_reject_row_label(row),
                "column": "embedding",
                "target": "vector",
                "value": "",
                "reason": embedding_reject_reason(row, err),
                "policy": "quarantine",
            })
            continue
        from services.cdc_identity import is_present_cdc_row_key

        raw_id_val = row.get("id")
        if is_present_cdc_row_key(raw_id_val):
            raw_id = cell_to_string(raw_id_val)
        else:
            raw_id = ""
        if not raw_id:
            material = vector_fallback_material(row.get("source_id"), chunk, row.get("content"))
            if material is None:
                rejected.append({
                    "row": "",
                    "column": "id",
                    "target": "id",
                    "value": "",
                    "reason": "missing id — refuse random UUID (non-idempotent)",
                    "policy": "quarantine",
                })
                continue
            raw_id = material
        objects.append({
            "class": class_name,
            "id": _object_uuid(raw_id),
            "properties": props,
            "vector": sanitize_json_value(vector),
        })
    return objects, rejected


_JSON_NUMBER = re.compile(r"-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?")


def _weaviate_native_cell(value: Any, kind: str) -> Any:
    """A cell as the JSON type of its ``boolean`` / ``number`` / ``int`` property (D293).

    Stream pages are text, so ``"true"`` / ``"1.5"`` must be sent as the JSON
    bool / number the property holds. ``number`` is float64 and is declared
    only for an IEEE float source, whose text is a float's own round-trip
    spelling, so ``float(text)`` is that value. Anything else (a non-finite
    or non-numeric text) is sent unchanged and Weaviate's per-object refusal
    names it (D304).
    """
    if isinstance(value, Decimal) and kind == "number" and value.is_finite():
        # The exact-text dump writes a Decimal as a JSON string.
        return float(value)
    if not isinstance(value, str):
        return value
    text = value.strip()
    if kind == "boolean" and text.lower() in ("true", "false"):
        return text.lower() == "true"
    if kind == "number" and _JSON_NUMBER.fullmatch(text):
        number = float(text)
        return number if math.isfinite(number) else value
    if kind == "int" and re.fullmatch(r"-?(?:0|[1-9][0-9]*)", text):
        return int(text)
    return value


def _weaviate_native_property_names(schema_doc: Any) -> dict[str, str]:
    """Live properties typed ``boolean`` / ``number`` / ``int`` (GET /v1/schema/{class})."""
    if not isinstance(schema_doc, dict):
        return {}
    out: dict[str, str] = {}
    for prop in schema_doc.get("properties") or []:
        if isinstance(prop, dict) and prop.get("name") and isinstance(prop.get("dataType"), list):
            kind = str((prop["dataType"] or [""])[0]).lower()
            if kind in _WEAVIATE_NATIVE:
                out[str(prop["name"])] = kind
    return out


# The payload stores an integer as a JSON int, a boolean as a JSON bool and an
# IEEE float as a JSON number; every other cell is the exact text the plan
# names (``DDL_TYPES["weaviate"]``), so the class, the plan and the stored
# value agree. A decimal is never ``number`` (float64 rounds it, R3).
_WEAVIATE_DATA_TYPE_FOR_LOGICAL = {
    "integer": "int",
    "boolean": "boolean",
    "float": "number",
}
#: Weaviate dataType names a plan can carry as a mapping's target type.
_WEAVIATE_NATIVE = frozenset({"int", "boolean", "number"})


def weaviate_mapped_property_types(
    mappings: list[dict] | None,
    column_types: dict[str, str] | None,
    dest_types: dict[str, str] | None = None,
) -> dict[str, str]:
    """Weaviate ``dataType`` per mapped target, from the plan's carriers.

    A class the writer creates used to declare only its own properties and let
    Weaviate's auto-schema type every mapped column from the first object:
    a DECIMAL the plan carried as TEXT became ``number`` (float64) and
    ``99999999999.999999`` was stored as ``100000000000`` (D265/D285). The
    declaration follows the same rule the payload follows
    (``vector_payload_declared_type``): integer -> ``int``; decimal, IEEE
    float, boolean, temporal, UUID, JSON and text are ``text``, the exact JSON
    text the plan names (``DDL_TYPES["weaviate"]``).
    """
    from connectors.writer_common import vector_payload_declared_type
    from services.type_system import normalize_logical_type

    source_types = {
        str(k).lower(): str(v) for k, v in (column_types or {}).items() if k and v
    }
    dest_type_map = {str(k).lower(): str(v) for k, v in (dest_types or {}).items() if k}
    out: dict[str, str] = {}
    for m in mappings or []:
        if not isinstance(m, dict):
            continue
        target = str(m.get("target") or m.get("source") or "").strip()
        source = str(m.get("source") or target).strip()
        if not target or target in _RESERVED_PROPERTIES:
            continue
        planned = dest_type_map.get(target.lower(), "") or str(m.get("target_type") or "")
        source_type = source_types.get(source.lower(), "") or str(m.get("source_type") or "")
        # A native type the plan chose wins (R8): Weaviate's "number" is not
        # Oracle's NUMBER. A "text" stamp follows the payload rule below.
        if planned.strip().lower() in _WEAVIATE_NATIVE:
            out[target] = _weaviate_planned_type(planned, source_type)
            continue
        declared = vector_payload_declared_type(planned, source_type)
        logical = normalize_logical_type(declared) if declared else ""
        if planned and logical != "integer" and normalize_logical_type(planned) in (
            "string", "text"
        ):
            # A plan that names text stores text; only an integer keeps the
            # schemaless-stamp rule (``vector_payload_declared_type``).
            out[target] = "text"
            continue
        out[target] = _WEAVIATE_DATA_TYPE_FOR_LOGICAL.get(logical, "text")
    return out


def _weaviate_planned_type(planned: str, source_type: str) -> str:
    """A plan's Weaviate type, never ``number`` for an exact decimal (R3)."""
    from services.type_system import normalize_logical_type

    kind = planned.strip().lower()
    if kind == "number" and normalize_logical_type(source_type) not in ("float", "integer"):
        return "text"
    return kind


def weaviate_decimal_into_number_columns(
    mappings: list[dict],
    column_types: dict[str, str] | None,
    live_types: dict[str, str] | None,
) -> list[tuple[str, str, str]]:
    """``(source, target, source_type)`` for each DECIMAL mapped onto a ``number``.

    Weaviate's ``number`` is IEEE float64 and it has no exact decimal type:
    ``NUMBER(18,6)`` 99999999999.999999 cannot be held, and the exact text the
    plan carries is refused per object, so a run landed only the NULL rows
    before strict stopped it (D265). Checked against the live class before
    anything is written.
    """
    from services.type_system import normalize_logical_type

    live = {str(k): str(v) for k, v in (live_types or {}).items() if k}
    live_lower = {k.lower(): v for k, v in live.items()}
    source_types = {str(k).lower(): str(v) for k, v in (column_types or {}).items() if k}
    out: list[tuple[str, str, str]] = []
    for m in mappings or []:
        if not isinstance(m, dict):
            continue
        target = str(m.get("target") or m.get("source") or "").strip()
        source = str(m.get("source") or target).strip()
        stored = weaviate_property_name(target, list(live))
        if not target or stored in _RESERVED_PROPERTIES:
            continue
        carrier = live.get(stored) or live_lower.get(target.lower()) or ""
        if carrier.upper() != "FLOAT":
            continue
        src_type = source_types.get(source.lower(), "") or str(m.get("source_type") or "")
        if normalize_logical_type(src_type) == "decimal":
            out.append((source, target, src_type))
    return out


def weaviate_decimal_number_refusal(
    class_name: str, lossy: list[tuple[str, str, str]]
) -> str:
    cols = ", ".join(f"{src} {src_type} -> {tgt} number" for src, tgt, src_type in lossy)
    return (
        f"Weaviate class {class_name!r} stores {cols}: number is float64 and "
        "cannot hold these decimals exactly; nothing was written. Choose: write "
        "to a new class (Datawrap declares the column text and keeps every "
        "digit), or drop and recreate this class so the property is text."
    )


def _weaviate_text_property_names(schema_doc: Any) -> set[str]:
    """Properties a live class declares ``text``/``string`` (GET /v1/schema/{class})."""
    if not isinstance(schema_doc, dict):
        return set()
    return {
        str(p["name"])
        for p in schema_doc.get("properties") or []
        if isinstance(p, dict)
        and p.get("name")
        and isinstance(p.get("dataType"), list)
        and str((p["dataType"] or [""])[0]).lower() in {"text", "string"}
    }


def _ensure_class(
    session: Any,
    base_url: str,
    class_name: str,
    headers: dict[str, str],
    property_types: dict[str, str] | None = None,
) -> None:
    resp = session.get(f"{base_url}/v1/schema/{class_name}", headers=headers, timeout=10)
    if resp.status_code == 200:
        return
    properties = [
        {"name": "content", "dataType": ["text"]},
        {"name": "source_id", "dataType": ["text"]},
        {"name": "chunk_index", "dataType": ["int"]},
        {"name": "filename", "dataType": ["text"]},
        {"name": "page", "dataType": ["text"]},
        {"name": "heading", "dataType": ["text"]},
        {"name": "element_type", "dataType": ["text"]},
    ]
    declared = {str(p["name"]) for p in properties}
    stored_names = _weaviate_property_keys(list(property_types or {}))
    for key, data_type in (property_types or {}).items():
        name = stored_names.get(key, key)
        # Oracle's ID folds to ``id``: the object identity, never a property.
        # Declaring it made Weaviate refuse the class (D265).
        if name in declared or name in _WRITER_PROPERTIES or name in _RESERVED_PROPERTIES:
            continue
        declared.add(name)
        properties.append({"name": name, "dataType": [data_type]})
    payload = {
        "class": class_name,
        "vectorizer": "none",
        "properties": properties,
    }
    resp = session.post(
        f"{base_url}/v1/schema",
        data=json_dumps_exact_text(payload),
        headers=headers,
        timeout=15,
    )
    if resp.status_code not in {200, 201}:
        raise RuntimeError(f"Weaviate create class failed: {resp.status_code} {resp.text[:200]}")


def _weaviate_property_to_carrier(data_types: Any) -> str:
    """Map Weaviate property ``dataType`` list to a Datawrap logical carrier."""
    if isinstance(data_types, str):
        types = [data_types.lower()]
    elif isinstance(data_types, list):
        types = [str(t).lower() for t in data_types if t]
    else:
        return "TEXT"
    if not types:
        return "TEXT"
    primary = types[0]
    return {
        "text": "TEXT",
        "string": "TEXT",
        "int": "INTEGER",
        "number": "FLOAT",
        "boolean": "BOOLEAN",
        "date": "TIMESTAMPTZ",
        "uuid": "UUID",
        "blob": "BINARY",
        "geoCoordinates": "JSON",
        "phoneNumber": "JSON",
        "object": "JSON",
        "text[]": "ARRAY",
        "int[]": "ARRAY",
        "number[]": "ARRAY",
        "boolean[]": "ARRAY",
        "date[]": "ARRAY",
        "uuid[]": "ARRAY",
    }.get(primary, "TEXT")


def _weaviate_live_property_types(schema_doc: dict[str, Any] | None) -> dict[str, str]:
    """Extract property carriers from GET /v1/schema/{class} JSON."""
    if not isinstance(schema_doc, dict):
        return {}
    props = schema_doc.get("properties")
    if not isinstance(props, list):
        return {}
    out: dict[str, str] = {}
    for prop in props:
        if not isinstance(prop, dict):
            continue
        name = str(prop.get("name") or "").strip()
        if not name:
            continue
        carrier = _weaviate_property_to_carrier(prop.get("dataType"))
        out[name] = carrier
        out.setdefault(name.lower(), carrier)
        out.setdefault(name.upper(), carrier)
    return out


def weaviate_destination_schema(cfg: dict[str, Any], class_name: str) -> dict[str, str]:
    """Carriers of an existing class as the plan's destination schema (D285 side note).

    The destination probe answered ``table_exists`` with no column types, so
    every append into a class Datawrap had created was refused at plan as
    "schema could not be read" and "fidelity collapse" on columns the class
    stores exactly (a decimal in its ``text`` carrier). The writer reads the
    same document before it binds. A reserved name (``id``) is the object
    identity, carried by ``source_id``; engine bookkeeping (``_df_*``) is not
    a mapped column. Raises when the class cannot be read.
    """
    base = _base_url(
        str(cfg.get("host") or ""),
        int(cfg.get("port") or 8080),
        bool(cfg.get("ssl")),
        str(cfg.get("connection_string") or ""),
    )
    session = _requests_session()
    try:
        resp = session.get(
            f"{base}/v1/schema/{_class_name(class_name)}",
            headers=_headers(resolve_api_key(dict(cfg))),
            timeout=10,
        )
        if resp.status_code != 200:
            raise RuntimeError(f"Weaviate class schema read returned {resp.status_code}")
        doc = resp.json() if resp.content else {}
    finally:
        session.close()
    out: dict[str, str] = {}
    for prop in (doc.get("properties") if isinstance(doc, dict) else None) or []:
        name = str(prop.get("name") or "").strip() if isinstance(prop, dict) else ""
        if name and not name.startswith("_df_"):
            out[name] = _weaviate_property_to_carrier(prop.get("dataType"))
    if "source_id" in out:
        for reserved in ("id",):
            out.setdefault(reserved, out["source_id"])
    return out


_WEAVIATE_OBJECT_PAGE = 100
# Offset list is capped by QUERY_MAXIMUM_RESULTS (~10_000). Cursor ``after``
# is the identity-COPY / census path and is not bound by that window.
_WEAVIATE_QUERY_MAXIMUM_RESULTS = 10_000


def weaviate_cursor_list_params(
    *,
    class_name: str,
    limit: int,
    after: str | None = None,
    include: str = "",
) -> dict[str, Any]:
    """GET /v1/objects params. Never combine ``after`` with ``offset``."""
    params: dict[str, Any] = {
        "class": class_name,
        "limit": int(limit),
    }
    if include:
        params["include"] = include
    if after:
        params["after"] = after
    return params


def iter_weaviate_objects_after(
    *,
    session: Any,
    base_url: str,
    headers: dict[str, str],
    class_name: str,
    page_size: int = _WEAVIATE_OBJECT_PAGE,
    include: str = "vector",
) -> Iterator[list[dict[str, Any]]]:
    """Yield object pages via UUID ``after`` cursor (not offset).

    Weaviate docs: ``after`` walks a whole class past QUERY_MAXIMUM_RESULTS.
    Incompatible with filters/sort — identity COPY lists the class as-is.
    """
    after: str | None = None
    seen: set[str] = set()
    page = max(1, int(page_size))
    while True:
        params = weaviate_cursor_list_params(
            class_name=class_name,
            limit=page,
            after=after,
            include=include,
        )
        listed = session.get(
            f"{base_url}/v1/objects",
            headers=headers,
            params=params,
            timeout=60,
        )
        if listed.status_code != 200:
            raise ValueError(
                f"Weaviate list objects failed: {listed.status_code} {listed.text[:200]}"
            )
        body = load_http_json(listed) if listed.content else {}
        objects = body.get("objects") if isinstance(body, dict) else None
        if not isinstance(objects, list):
            raise ValueError("Weaviate list returned no objects")
        if not objects:
            break
        typed = [obj for obj in objects if isinstance(obj, dict)]
        for obj in typed:
            oid = str(obj.get("id") or "").strip()
            if not oid:
                raise ValueError("Weaviate object missing id; refuse cursor")
            if oid in seen:
                raise ValueError(
                    "Weaviate cursor returned duplicate id; refuse silent dup"
                )
            seen.add(oid)
        yield typed
        if len(typed) < page:
            break
        nxt = str(typed[-1].get("id") or "").strip()
        if not nxt or nxt == after:
            raise ValueError("Weaviate cursor did not advance")
        after = nxt


def _weaviate_object_source_id(obj: Any) -> Any:
    if not isinstance(obj, dict):
        return None
    props = obj.get("properties")
    if not isinstance(props, dict):
        return None
    if "source_id" in props:
        return props.get("source_id")
    return props.get("sourceId")


def _weaviate_aggregate_count(
    session: Any,
    base_url: str,
    hdrs: dict[str, str],
    class_name: str,
) -> int | None:
    """Physical object COUNT — truncation bound only, never dest identity."""
    query = f"{{ Aggregate {{ {class_name} {{ meta {{ count }} }} }} }}"
    resp = session.post(
        f"{base_url}/v1/graphql",
        data=json.dumps({"query": query}),
        headers=hdrs,
        timeout=30,
    )
    if resp.status_code != 200:
        return None
    try:
        body = resp.json()
    except Exception:
        return None
    if not isinstance(body, dict) or body.get("errors"):
        return None
    data = body.get("data")
    if not isinstance(data, dict):
        return None
    agg = data.get("Aggregate")
    if not isinstance(agg, dict):
        return None
    rows = agg.get(class_name)
    if not isinstance(rows, list) or not rows:
        return 0
    meta = rows[0].get("meta") if isinstance(rows[0], dict) else None
    if not isinstance(meta, dict):
        return None
    raw = meta.get("count")
    try:
        n = int(raw)
    except (TypeError, ValueError):
        return None
    return n if n >= 0 else None


def scan_source_ids(
    cfg: Mapping[str, Any],
    *,
    table_name: str,
    max_entities: int = 20_000,
) -> tuple[str, list[Any]]:
    """Dest-engine property ``source_id`` values. Never Aggregate ``meta.count``.

    Weaviate ``Aggregate { meta { count } }`` is physical objects (chunks).
    Identity is DISTINCT ``source_id`` from a complete object listing of the
    class the writer filled. A truncated offset window is never DISTINCT of
    a prefix. Missing class is 0 (create-on-first-write).

    Returns ``(state, values)`` matching Milvus/Qdrant/Pinecone.
    """
    table = str(table_name or "").strip()
    if not table:
        return "unmeasured", []
    try:
        session = _requests_session()
        api_key = resolve_api_key(cfg)
        base_url = _base_url(
            str(cfg.get("host") or ""),
            int(cfg.get("port") or 8080),
            bool(cfg.get("ssl", False)),
            str(cfg.get("connection_string") or ""),
        )
        hdrs = _headers(api_key)
        class_name = _class_name(table)
        schema_resp = session.get(
            f"{base_url}/v1/schema/{class_name}", headers=hdrs, timeout=10
        )
        if schema_resp.status_code == 404:
            return "missing", []
        if schema_resp.status_code != 200:
            return "unmeasured", []
        try:
            schema_doc = schema_resp.json()
        except Exception:
            return "unmeasured", []
        props = _weaviate_live_property_types(
            schema_doc if isinstance(schema_doc, dict) else None
        )
        if "source_id" not in {str(k).lower() for k in props}:
            return "no_field", []
        cap = int(max_entities)
        physical = _weaviate_aggregate_count(session, base_url, hdrs, class_name)
        if physical is None:
            return "unmeasured", []
        if physical == 0:
            return "complete", []
        if physical > cap:
            return "truncated", []
        values: list[Any] = []
        for objects in iter_weaviate_objects_after(
            session=session,
            base_url=base_url,
            headers=hdrs,
            class_name=class_name,
            page_size=_WEAVIATE_OBJECT_PAGE,
            include="",
        ):
            for obj in objects:
                values.append(_weaviate_object_source_id(obj))
                if len(values) > cap:
                    return "truncated", []
        if len(values) != physical:
            return "truncated", []
        return "complete", values
    except Exception:
        return "unmeasured", []


def read_document_properties(
    cfg: Mapping[str, Any],
    *,
    table_name: str,
) -> tuple[list[dict[str, Any]], dict[str, str]]:
    """One property map per source document, read back from the class (D231).

    Each map is the document's lowest chunk with ``_df_object_count`` (objects
    stored for that ``source_id``). A class property the object leaves unset
    is null (Weaviate stores no null). A mapped reserved target (``id``) is the
    object identity, carried as ``source_id``. Also returns each property's
    Weaviate ``dataType``. Raises when the class cannot be listed completely.
    """
    session = _requests_session()
    api_key = resolve_api_key(cfg)
    base_url = _base_url(
        str(cfg.get("host") or ""),
        int(cfg.get("port") or 8080),
        bool(cfg.get("ssl", False)),
        str(cfg.get("connection_string") or ""),
    )
    hdrs = _headers(api_key)
    class_name = _class_name(str(table_name or ""))
    schema_resp = session.get(f"{base_url}/v1/schema/{class_name}", headers=hdrs, timeout=10)
    if schema_resp.status_code != 200:
        raise ValueError(f"Weaviate schema read failed: {schema_resp.status_code}")
    schema_doc = schema_resp.json() if schema_resp.content else {}
    data_types: dict[str, str] = {}
    for prop in (schema_doc or {}).get("properties") or []:
        if isinstance(prop, dict) and prop.get("name"):
            kinds = prop.get("dataType") or [""]
            data_types[str(prop["name"])] = str(kinds[0] if kinds else "")
    firsts: dict[str, dict[str, Any]] = {}
    counts: dict[str, int] = {}
    for page in iter_weaviate_objects_after(
        session=session,
        base_url=base_url,
        headers=hdrs,
        class_name=class_name,
        include="",
    ):
        for obj in page:
            props = dict(obj.get("properties") or {})
            sid = cell_to_string(props.get("source_id"))
            counts[sid] = counts.get(sid, 0) + 1
            best = firsts.get(sid)
            if best is None or (props.get("chunk_index") or 0) < (best.get("chunk_index") or 0):
                firsts[sid] = props
    docs: list[dict[str, Any]] = []
    for sid, props in firsts.items():
        # Weaviate keeps no null: an unset property of the class reads as null.
        for name in data_types:
            props.setdefault(name, None)
        for reserved in _RESERVED_PROPERTIES:
            props.setdefault(reserved, props.get("source_id"))
        props["_df_object_count"] = counts[sid]
        docs.append(props)
    return docs, data_types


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
    content_column: str | None = None,
    embedding_column: str | None = None,
    metadata_columns: list[str] | None = None,
    exclude_pii_columns: list[str] | None = None,
    embedding_model: str | None = None,
    chunk_size: int = 512,
    chunk_overlap: int = 50,
    skip_chunking: bool = False,
    durable_embedding_cache: bool | None = None,
    api_key: str = "",
    **_kwargs: Any,
) -> WriteResult:
    """Write text rows as embedded objects into a Weaviate class."""
    if importlib.util.find_spec("requests") is None:
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=table_name,
            target_schema=schema or "",
            checksum="",
            chunks_completed=0,
            error="requests is required for Weaviate writes",
            driver="none",
        )

    from connectors.writer_common import prepare_records_for_vector_write

    pk_cols = list(
        _kwargs.get("destination_pk_columns")
        or _kwargs.get("conflict_columns")
        or []
    ) or None
    class_name = _class_name(table_name or database or "DataflowChunk")
    key = resolve_api_key(
        {
            "api_key": api_key,
            "password": password,
            "username": username,
            "auth_mode": _kwargs.get("auth_mode", ""),
        }
    )
    base_url = _base_url(host, port, ssl, connection_string)

    # Probe live class properties before Map bind so text≠int invent is closed.
    live_prop_types: dict[str, str] = {}
    live_names: list[str] = []
    studio_live = _kwargs.get("destination_column_types")
    if isinstance(studio_live, dict):
        live_prop_types.update(
            {str(k): str(v) for k, v in studio_live.items() if k and v}
        )
    mapped_targets = [
        str(m.get("target") or m.get("source") or "").strip()
        for m in (mappings or [])
        if str(m.get("target") or m.get("source") or "").strip()
    ]
    if not mapped_targets:
        mapped_targets = [str(h) for h in (headers or []) if h]
    studio_typed_all = (
        isinstance(studio_live, dict)
        and bool(mapped_targets)
        and all(str(studio_live.get(c) or "").strip() for c in mapped_targets)
    )

    session = _requests_session()
    hdrs = _headers(key)
    class_existed = False
    text_properties: set[str] = set()
    native_properties: dict[str, str] = {}
    try:
        class_resp = session.get(
            f"{base_url}/v1/schema/{class_name}", headers=hdrs, timeout=10
        )
        status = int(class_resp.status_code)
        if status in {401, 403}:
            return WriteResult(
                ok=False,
                rows_written=0,
                table_name=class_name,
                target_schema=schema or "",
                checksum="",
                chunks_completed=0,
                error=(
                    f"Weaviate schema probe auth failed ({status}) — "
                    "refuse Map VARCHAR bind (empty→null invent risk)."
                ),
            )
        if status == 200:
            class_existed = True
            try:
                schema_types = _weaviate_live_property_types(class_resp.json())
                live_names = _live_property_names(class_resp.json())
                text_properties = _weaviate_text_property_names(class_resp.json())
                native_properties = _weaviate_native_property_names(class_resp.json())
            except Exception:
                schema_types = {}
            if not schema_types and not studio_typed_all:
                return WriteResult(
                    ok=False,
                    rows_written=0,
                    table_name=class_name,
                    target_schema=schema or "",
                    checksum="",
                    chunks_completed=0,
                    error=(
                        f"Weaviate class {class_name!r} exists but live property "
                        "types were unavailable — refuse Map VARCHAR bind "
                        "(empty→null invent risk). Re-run schema introspect."
                    ),
                )
            # Live schema wins over Studio stamps for overlapping properties.
            live_prop_types.update(schema_types)
            # Partial class properties: Studio may fill gaps (ES/Mongo bar —
            # intentional Studio stamps beat Map VARCHAR invent on missing
            # props / dynamic schema). Else require_physical refuses.
            from connectors.writer_common import require_physical_types_for_existing_table

            effective = dict(live_prop_types)
            # A mapped ``id`` is the object identity, carried by the
            # ``source_id`` text property, never a class property of its own.
            identity_carrier = effective.get("source_id")
            for c in mapped_targets:
                if (
                    weaviate_property_name(c) in _RESERVED_PROPERTIES
                    and identity_carrier
                    and not effective.get(c)
                ):
                    effective[c] = identity_carrier
            if isinstance(studio_live, dict):
                for c in mapped_targets:
                    if (
                        effective.get(c)
                        or effective.get(str(c).lower())
                        or effective.get(str(c).upper())
                    ):
                        continue
                    st = str(studio_live.get(c) or "").strip()
                    if st:
                        effective[c] = st
            phys_err = require_physical_types_for_existing_table(
                table_existed=True,
                physical=effective,
                dialect_label="Weaviate",
                target_cols=mapped_targets,
            )
            if phys_err:
                return WriteResult(
                    ok=False,
                    rows_written=0,
                    table_name=class_name,
                    target_schema=schema or "",
                    checksum="",
                    chunks_completed=0,
                    error=phys_err,
                )
            live_prop_types = effective
            lossy = weaviate_decimal_into_number_columns(
                mappings or [], column_types, schema_types
            )
            if lossy:
                return WriteResult(
                    ok=False,
                    rows_written=0,
                    table_name=class_name,
                    target_schema=schema or "",
                    checksum="",
                    chunks_completed=0,
                    error=weaviate_decimal_number_refusal(class_name, lossy),
                    rejected_details=[
                        {
                            "row": "",
                            "column": src,
                            "target": tgt,
                            "value": "",
                            "reason": f"{src_type} into Weaviate number (float64) loses precision",
                            "policy": "fail",
                        }
                        for src, tgt, src_type in lossy
                    ],
                    rejected_rows=0,
                )
        elif status == 404:
            if not create_table:
                return WriteResult(
                    ok=False,
                    rows_written=0,
                    table_name=class_name,
                    target_schema=schema or "",
                    checksum="",
                    chunks_completed=0,
                    error=(
                        f"Weaviate class '{class_name}' is missing and "
                        "create_table is disabled"
                    ),
                )
        else:
            if not studio_typed_all:
                return WriteResult(
                    ok=False,
                    rows_written=0,
                    table_name=class_name,
                    target_schema=schema or "",
                    checksum="",
                    chunks_completed=0,
                    error=(
                        f"Weaviate schema probe failed ({status}) — "
                        "refuse Map VARCHAR bind without live property types."
                    ),
                )
    except Exception as exc:
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=class_name,
            target_schema=schema or "",
            checksum="",
            chunks_completed=0,
            error=f"Weaviate schema probe failed: {exc}",
        )

    records, map_rejected, map_abort = prepare_records_for_vector_write(
        headers=headers,
        data_rows=data_rows,
        mappings=mappings,
        column_types=column_types,
        error_policy=error_policy,
        dest_kind="weaviate",
        destination_pk_columns=pk_cols,
        stream_contracts=_kwargs.get("stream_contracts"),
        contract_primary_key=_kwargs.get("contract_primary_key"),
        label="weaviate",
        destination_column_nullability=_kwargs.get("destination_column_nullability"),
        # Pass Studio/live whenever present — partial Studio fail-closes in
        # prepare_records (never soft-bind Map invent on create-new).
        destination_column_types=(
            live_prop_types if live_prop_types else None
        ),
    )
    if map_abort:
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=table_name,
            target_schema=schema or "",
            checksum="",
            chunks_completed=0,
            error=map_abort,
            rejected_details=map_rejected,
            rejected_rows=len(map_rejected),
        )
    from services.embedding_providers import (
        EmbeddingProviderError,
        create_embedding_usage,
    )
    from services.vectorization import vector_identity_columns
    from services.vector_sync import prepare_vector_sync_write

    sync_cfg = {
        "host": host,
        "port": port,
        "database": database,
        "username": username,
        "password": password,
        "schema": schema,
        "ssl": ssl,
        "connection_string": connection_string,
        "api_key": key,
    }
    usage = create_embedding_usage(embedding_model, _kwargs, embedding_column)
    try:
        sync_context = prepare_vector_sync_write(
            "weaviate",
            sync_cfg,
            class_name,
            records,
            identity_columns=(identity_cols := vector_identity_columns(pk_cols, mappings, records)),
            model=embedding_model,
            content_column=content_column,
            embedding_column=embedding_column,
            metadata_columns=metadata_columns,
            exclude_pii_columns=exclude_pii_columns,
            chunk_size=chunk_size,
            chunk_overlap=chunk_overlap,
            skip_chunking=skip_chunking,
            durable_embedding_cache=durable_embedding_cache,
            options=_kwargs,
            usage=usage,
        )
        vector_rows = sync_context["rows"]
    except EmbeddingProviderError as exc:
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=class_name,
            target_schema=schema or "",
            checksum="",
            chunks_completed=0,
            error=f"Embedding provider {usage.provider} model {usage.model} failed ({type(exc).__name__}): {exc}",
            rejected_details=list(map_rejected),
            rejected_rows=len(map_rejected),
            meta={"embedding_usage": usage.to_dict()},
        )
    except Exception as exc:
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=class_name,
            target_schema=schema or "",
            checksum="",
            chunks_completed=0,
            error=f"Vector synchronization preparation failed ({type(exc).__name__})",
            rejected_details=list(map_rejected),
            rejected_rows=len(map_rejected),
            meta={"embedding_usage": usage.to_dict()},
        )

    if not vector_rows:
        if sync_context["unchanged_skipped"]:
            try:
                if sync_context["fingerprint"] is not None:
                    from services.vector_fingerprint import enforce_fingerprint

                    enforce_fingerprint(
                        "weaviate",
                        sync_cfg,
                        class_name,
                        sync_context["fingerprint"],
                    )
            except Exception as exc:
                return WriteResult(
                    ok=False,
                    rows_written=0,
                    table_name=class_name,
                    target_schema=schema or "",
                    checksum="",
                    chunks_completed=0,
                    error=f"Weaviate fingerprint enforcement failed ({type(exc).__name__})",
                    meta={"embedding_usage": usage.to_dict()},
                )
            return WriteResult(
                ok=True,
                rows_written=0,
                table_name=class_name,
                target_schema=schema or "",
                checksum="",
                chunks_completed=0,
                rejected_details=list(map_rejected),
                rejected_rows=len(map_rejected),
                meta={
                    "embedding_usage": usage.to_dict(),
                    **_census_meta(None, sync_context["unchanged_source_ids"], wrote=False,
                                   row_keys=_row_keys(records, identity_cols)),
                    "vector_docs_unchanged_skipped": sync_context["unchanged_skipped"],
                    "vector_docs_embedded": 0,
                    "stale_chunks_deleted": 0,
                    "vector_stale_cleanup_skipped_docs": 0,
                },
            )
        from connectors.writer_common import refuse_empty_vectorization

        empty_err = refuse_empty_vectorization(records=records, data_rows=data_rows)
        if empty_err:
            return WriteResult(
                ok=False,
                rows_written=0,
                table_name=class_name,
                target_schema=schema or "",
                checksum="",
                chunks_completed=0,
                error=empty_err,
                rejected_details=list(map_rejected),
                rejected_rows=len(map_rejected),
                meta={"embedding_usage": usage.to_dict()},
            )
        return WriteResult(
            ok=True,
            rows_written=0,
            table_name=class_name,
            target_schema=schema or "",
            checksum="",
            chunks_completed=0,
            rejected_details=list(map_rejected),
            rejected_rows=len(map_rejected),
            warnings=[r.get("reason") or "" for r in map_rejected[:10] if r.get("reason")],
            meta={"embedding_usage": usage.to_dict()},
        )

    from services.vector_embedding import resolve_embedding_dimension

    dimension, dim_err = resolve_embedding_dimension(vector_rows, default=None)
    if dimension is None:
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=class_name,
            target_schema=schema or "",
            checksum="",
            chunks_completed=0,
            error=dim_err or "embedding dimension unknown — refuse fabricated defaults",
            rejected_details=list(map_rejected) + [{
                "row": "",
                "column": "embedding",
                "target": "vector",
                "value": "",
                "reason": dim_err or "no embeddings",
                "policy": "fail",
            }],
            rejected_rows=len(map_rejected) + 1,
            meta={"embedding_usage": usage.to_dict()},
        )

    declared_types: dict[str, str] = {}
    if not class_existed:
        # The class this run creates declares these carriers; the payload
        # must send what they hold (a boolean as ``"true"``, D293).
        declared_types = weaviate_mapped_property_types(
            mappings, column_types, live_prop_types
        )
        declared_names = _weaviate_property_keys(list(declared_types))
        text_properties = {
            declared_names.get(k, k) for k, v in declared_types.items() if v == "text"
        }
        native_properties = {
            declared_names.get(k, k): v for k, v in declared_types.items() if v in _WEAVIATE_NATIVE
        }
    objects, embed_rejected = build_weaviate_objects(
        vector_rows,
        class_name=class_name,
        dimension=dimension,
        live_property_names=live_names,
        text_properties=text_properties,
        native_properties=native_properties,
    )
    rejected = list(map_rejected) + list(embed_rejected)
    if not objects and rejected:
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=class_name,
            target_schema=schema or "",
            checksum="",
            chunks_completed=0,
            error=(embed_rejected[0].get("reason") if embed_rejected else None)
            or "all embeddings rejected",
            rejected_details=rejected,
            rejected_rows=len(rejected),
            meta={"embedding_usage": usage.to_dict()},
        )
    from connectors.writer_common import transform_error_policy

    policy = transform_error_policy(error_policy)
    strict_error = reject_on_strict_policy(policy, rejected, "Weaviate")
    if strict_error:
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=class_name,
            target_schema=schema or "",
            checksum="",
            chunks_completed=0,
            error=strict_error,
            rejected_details=rejected,
            rejected_rows=len(rejected),
            meta={"embedding_usage": usage.to_dict()},
        )

    inserted = 0
    fingerprint_status = "unknown"
    stale_chunks_deleted = 0
    stale_cleanup_skipped = 0
    rejected_source_ids: set[str] = set()
    from connectors.weaviate_write_journal import (
        WeaviateWriteJournal,
        fingerprint_object_id,
        rolled_back_result,
    )

    # D285: this call is all or nothing; batches committed before it stay (D134).
    journal: WeaviateWriteJournal | None = None
    try:
        if class_existed:
            journal = WeaviateWriteJournal(session, base_url, hdrs, class_name, sync_cfg)
            journal.capture(objects, fingerprint_object_id(class_name), _row_keys(records, identity_cols))
        if not class_existed:
            _ensure_class(
                session,
                base_url,
                class_name,
                hdrs,
                property_types=declared_types,
            )
        incoming_fingerprint = sync_context["fingerprint"]
        if incoming_fingerprint is None:
            from services.vector_fingerprint import fingerprint_for_write

            incoming_fingerprint = fingerprint_for_write(
                model=embedding_model,
                dimension=dimension,
                distance="cosine",
                chunk_size=chunk_size,
                chunk_overlap=chunk_overlap,
                skip_chunking=skip_chunking,
                embedding_column=embedding_column,
                chunk_strategy=str(_kwargs.get("chunk_strategy") or "recursive"),
                chunk_unit=str(_kwargs.get("chunk_unit") or "chars"),
                chunk_tokenizer=(
                    _kwargs.get("chunk_tokenizer")
                    if isinstance(_kwargs.get("chunk_tokenizer"), str)
                    else None
                ),
                text_template=(
                    _kwargs.get("text_template")
                    if isinstance(_kwargs.get("text_template"), str)
                    else None
                ),
            )
        from services.vector_fingerprint import enforce_fingerprint

        fingerprint_status = enforce_fingerprint(
            "weaviate", sync_cfg, class_name, incoming_fingerprint
        )

        batch_size = 100
        total = len(objects)
        for i in range(0, total, batch_size):
            batch = objects[i : i + batch_size]
            resp = session.post(
                f"{base_url}/v1/batch/objects",
                data=json_dumps_exact_text({"objects": batch}),
                headers=hdrs,
                timeout=60,
            )
            if resp.status_code not in {200, 201}:
                raise RuntimeError(f"Weaviate batch upsert failed: {resp.status_code} {resp.text[:200]}")
            response_items = resp.json() if getattr(resp, "content", None) else []
            if not isinstance(response_items, list) or len(response_items) != len(batch):
                raise RuntimeError(
                    "Weaviate returned incomplete per-object batch acknowledgement"
                )
            from connectors.weaviate_batch_result import weaviate_batch_rejects

            # Weaviate stores the rest of a batch it partly refuses (D304):
            # count what it kept before a strict stop, and keep its reasons.
            stored, failures = weaviate_batch_rejects(
                response_items, batch, class_name=class_name, policy=policy
            )
            rejected.extend(failures)
            inserted += stored
            if failures and policy == "fail":
                raise RuntimeError(
                    f"Weaviate rejected {len(failures)} batch object(s) of {len(batch)} "
                    f"in batch {(i // batch_size) + 1} ({failures[0]['reason']}); "
                    "strict error policy blocks partial activation"
                )
            if on_checkpoint:
                on_checkpoint((i // batch_size) + 1, (total + batch_size - 1) // batch_size, inserted)
        # Re-check FAIL_JOB / strict after mid-write per-object rejects.
        _final_abort = reject_on_strict_policy(policy, rejected, "Weaviate")
        if _final_abort:
            return WriteResult(
                ok=False,
                table_name=class_name,
                target_schema=schema or "",
                checksum="",
                rejected_details=rejected,
                rejected_rows=len(rejected),
                warnings=[r.get("reason") or "" for r in rejected[:10] if r.get("reason")],
                **rolled_back_result(
                    journal, _final_abort, rows_written=inserted,
                    chunks_completed=(inserted + 99) // 100,
                    meta={"embedding_usage": usage.to_dict()},
                ),
            )
        keep: dict[str, set[str]] = {}
        for obj in objects:
            props = obj.get("properties") or {}
            source_id = str(props.get("source_id") or "")
            if source_id:
                keep.setdefault(source_id, set()).add(str(obj.get("id") or ""))
        from services.vector_sync import (
            _rejected_doc_keys,
            vector_engine_delete_stale_chunks,
        )

        rejected_source_ids = _rejected_doc_keys(
            headers, data_rows, pk_cols, mappings, rejected
        )
        for source_id in rejected_source_ids | sync_context["unchanged_source_ids"]:
            keep.pop(source_id, None)
        if rejected:
            stale_cleanup_skipped = len(keep)
        else:
            stale_chunks_deleted = vector_engine_delete_stale_chunks(
                "weaviate", sync_cfg, class_name, keep
            )
    except Exception as exc:
        return WriteResult(
            ok=False,
            table_name=class_name,
            target_schema=schema or "",
            checksum="",
            rejected_details=rejected,
            rejected_rows=len(rejected),
            **rolled_back_result(
                journal, str(exc), rows_written=inserted,
                chunks_completed=(inserted + 99) // 100,
                meta={"embedding_usage": usage.to_dict()},
            ),
        )

    return WriteResult(
        ok=True,
        rows_written=inserted,
        table_name=class_name,
        target_schema=schema or "",
        checksum="",
        chunks_completed=(inserted + 99) // 100,
        rejected_details=rejected,
        rejected_rows=len(rejected),
        warnings=[r.get("reason") or "" for r in rejected[:10] if r.get("reason")],
        meta={
            **_weaviate_gate8_meta(objects),
            "embedding_usage": usage.to_dict(),
            **_census_meta(journal, sync_context["unchanged_source_ids"], rejected_source_ids,
                           row_keys=_row_keys(records, identity_cols)),
            "vector_docs_unchanged_skipped": sync_context["unchanged_skipped"],
            "vector_docs_embedded": sync_context["embedded_docs"],
            "vector_fingerprint_status": fingerprint_status,
            "stale_chunks_deleted": stale_chunks_deleted,
            "vector_stale_cleanup_skipped_docs": stale_cleanup_skipped,
        },
    )


def _row_keys(records: Any, identity_cols: Any) -> list[str]:
    """The document key of every row the call read (as the vectorizer derives it)."""
    from services.vector_sync import vector_record_key

    return [vector_record_key(r, identity_cols) for r in records or ()]


def _census_meta(journal: Any, unchanged: Any, rejected: Any = (), *, wrote: bool = True,
                 row_keys: Any = ()) -> dict[str, int]:
    """The call's identity census for the row ledger (D285).

    ``wrote=False``: the call wrote nothing, every document was unchanged
    (a row whose document is not among them stays unaccounted).
    A call into a class this run created has no journal and no census: the
    ledger counts that class from zero.
    """
    from connectors.weaviate_write_journal import (
        IDENTITIES_ADDED_KEY,
        IDENTITIES_PRESENT_KEY,
        identity_census,
    )

    if not wrote:
        same = {str(s) for s in unchanged or ()}
        keys = [str(k) for k in row_keys or ()] or sorted(same)
        return {IDENTITIES_ADDED_KEY: 0, IDENTITIES_PRESENT_KEY: sum(1 for k in keys if k in same)}
    return identity_census(journal, unchanged or (), rejected or (), row_keys or ())


def _weaviate_gate8_meta(objects: list[dict[str, Any]]) -> dict[str, Any]:
    from connectors.writer_common import vector_gate8_meta

    rows = []
    for obj in objects:
        props = dict(obj.get("properties") or {}) if isinstance(obj.get("properties"), dict) else {}
        rows.append({"id": obj.get("id"), **props})
    return vector_gate8_meta(rows)
