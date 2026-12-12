"""Qdrant vector destination writer — turns rows into upserted points.

Uses the Qdrant REST API (v1.x) so no extra Python client is required.
Points use string UUIDs to avoid integer collisions and support upsert
idempotency. All network calls retry on transient 5xx / 429 errors.
"""

from __future__ import annotations

import importlib.util
import json
import logging
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Callable

from services.value_serializer import (
    cell_to_string,
    json_dumps_exact_text,
    load_http_json,
    sanitize_json_value,
)
from services.vectorization import vectorize_records
from services.connector_auth import resolve_api_key

from connectors.writer_common import WriteResult as _WriteResult

logger = logging.getLogger(__name__)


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


def _base_url(host: str, port: int, ssl: bool) -> str:
    from connectors.url_authority import http_service_base_url
    from services.egress_guard import assert_connector_dial_allowed

    url = http_service_base_url(host, port, ssl, 6333)
    assert_connector_dial_allowed(url, point="http_client")
    return url


def _headers(api_key: str) -> dict[str, str]:
    headers = {"Content-Type": "application/json"}
    if api_key:
        headers["api-key"] = api_key
    return headers


def qdrant_rest(cfg: Mapping[str, Any]) -> tuple[Any, str, dict[str, str]]:
    """Session, base URL, and headers for one Qdrant REST call."""
    session = _requests_session()
    api_key = resolve_api_key(cfg)
    connection_string = str(cfg.get("connection_string") or "").strip()
    base_url = (
        connection_string.rstrip("/")
        if connection_string
        else _base_url(
            str(cfg.get("host") or ""),
            int(cfg.get("port") or 6333),
            bool(cfg.get("ssl", False)),
        )
    )
    return session, base_url, _headers(api_key)


def _qdrant_live_vector_size(collection_info: dict[str, Any]) -> int | None:
    """Extract configured vector size from GET /collections/{name} JSON."""
    result = collection_info.get("result") if isinstance(collection_info, dict) else None
    if not isinstance(result, dict):
        result = collection_info if isinstance(collection_info, dict) else {}
    config = result.get("config") if isinstance(result, dict) else None
    params = (config or {}).get("params") if isinstance(config, dict) else None
    vectors = (params or {}).get("vectors") if isinstance(params, dict) else None
    if isinstance(vectors, dict):
        # Named vectors: take first size; unnamed: {"size": N, "distance": ...}.
        if "size" in vectors:
            try:
                return int(vectors["size"])
            except (TypeError, ValueError):
                return None
        for _name, spec in vectors.items():
            if isinstance(spec, dict) and "size" in spec:
                try:
                    return int(spec["size"])
                except (TypeError, ValueError):
                    continue
    return None


def _qdrant_live_vector_distance(collection_info: dict[str, Any]) -> str | None:
    """Extract the configured distance from GET /collections/{name} JSON."""
    result = collection_info.get("result") if isinstance(collection_info, dict) else None
    if not isinstance(result, dict):
        result = collection_info if isinstance(collection_info, dict) else {}
    config = result.get("config") if isinstance(result, dict) else None
    params = (config or {}).get("params") if isinstance(config, dict) else None
    vectors = (params or {}).get("vectors") if isinstance(params, dict) else None
    if not isinstance(vectors, dict):
        return None
    if vectors.get("distance"):
        return str(vectors["distance"])
    for spec in vectors.values():
        if isinstance(spec, dict) and spec.get("distance"):
            return str(spec["distance"])
    return None


def _qdrant_payload_data_type_to_carrier(data_type: Any) -> str:
    """Map Qdrant payload_schema ``data_type`` to a Datawrap logical carrier."""
    raw = str(data_type or "").strip().lower()
    if not raw:
        return ""
    mapping = {
        "integer": "INTEGER",
        "int": "INTEGER",
        "float": "FLOAT",
        "bool": "BOOLEAN",
        "boolean": "BOOLEAN",
        "keyword": "TEXT",
        "text": "TEXT",
        "datetime": "TIMESTAMPTZ",
        "uuid": "UUID",
        "geo": "JSON",
    }
    return mapping.get(raw, raw.upper())


def _qdrant_live_payload_types(collection_info: dict[str, Any] | None) -> dict[str, str]:
    """Extract payload_schema field carriers from GET /collections/{name} JSON."""
    if not isinstance(collection_info, dict):
        return {}
    result = collection_info.get("result")
    if not isinstance(result, dict):
        result = collection_info
    schema = result.get("payload_schema") if isinstance(result, dict) else None
    if not isinstance(schema, dict):
        return {}
    out: dict[str, str] = {}
    for name, spec in schema.items():
        key = str(name or "").strip()
        if not key:
            continue
        if isinstance(spec, dict):
            carrier = _qdrant_payload_data_type_to_carrier(
                spec.get("data_type") or spec.get("dataType")
            )
        else:
            carrier = _qdrant_payload_data_type_to_carrier(spec)
        # Keep empty carriers so require_physical can refuse incomplete schema.
        out[key] = carrier
        out.setdefault(key.lower(), carrier)
        out.setdefault(key.upper(), carrier)
    return out


@dataclass
class WriteResult(_WriteResult):
    driver: str = "requests"
    load_method: str = "qdrant_upsert"


def list_collections(
    *,
    host: str = "",
    port: int = 6333,
    api_key: str = "",
    ssl: bool = False,
    **_kwargs: Any,
) -> list[str]:
    """Collection names. An empty list is an empty cluster.

    A non-200 response raises so the caller can say the list failed
    instead of reporting a silent empty inventory.
    """
    session = _requests_session()
    resp = session.get(
        f"{_base_url(host, port, ssl)}/collections",
        headers=_headers(api_key),
        timeout=10,
    )
    if resp.status_code != 200:
        raise RuntimeError(f"Qdrant collection list returned {resp.status_code}")
    body = resp.json() if resp.content else {}
    result = body.get("result") if isinstance(body, dict) else None
    rows = (result or {}).get("collections") if isinstance(result, dict) else None
    names = [
        str(row.get("name")).strip()
        for row in (rows or [])
        if isinstance(row, dict) and str(row.get("name") or "").strip()
    ]
    return sorted(set(names))


def test_qdrant(
    *,
    host: str = "",
    port: int = 6333,
    api_key: str = "",
    ssl: bool = False,
    **_kwargs: Any,
) -> tuple[bool, str]:
    """Quick connectivity check for Qdrant."""
    try:
        session = _requests_session()
        resp = session.get(
            f"{_base_url(host, port, ssl)}/collections",
            headers=_headers(api_key),
            timeout=10,
        )
        if resp.status_code in {200, 401}:
            return True, "Qdrant reachable"
        return False, f"Qdrant returned {resp.status_code}"
    except Exception as exc:
        return False, str(exc)


def _qdrant_jwt_claims(api_key: str) -> dict[str, Any] | None:
    """Claims of a Qdrant JWT (RBAC) key, read without verifying the signature.

    Only the server verifies; this reads what access the key *declares* so a
    read-only token is refused at Validate instead of at the first upsert.
    """
    import base64

    parts = api_key.split(".")
    if len(parts) != 3:
        return None
    try:
        raw = parts[1] + "=" * (-len(parts[1]) % 4)
        claims = json.loads(base64.urlsafe_b64decode(raw.encode("ascii")))
    except (ValueError, UnicodeError):
        return None
    return claims if isinstance(claims, dict) else None


def _jwt_write_verdict(
    claims: dict[str, Any], collection: str, exists: bool | None
) -> tuple[bool | None, str]:
    access = claims.get("access")
    if isinstance(access, str):
        if access.strip().lower() == "m":
            return True, "JWT key declares manage access"
        return False, "the Qdrant JWT key declares read-only access (access: r)"
    if isinstance(access, list):
        for entry in access:
            if not isinstance(entry, dict) or str(entry.get("collection") or "") != collection:
                continue
            if "w" in str(entry.get("access") or "").lower() and exists is not False:
                return True, f"JWT key grants rw on collection {collection}"
        if exists is False:
            return False, (
                f"the Qdrant JWT key grants collection-level access only; creating "
                f"collection {collection} needs a key with manage access (access: m)"
            )
        return False, f"the Qdrant JWT key grants no write (rw) access on collection {collection}"
    return None, "the Qdrant JWT key declares no access claim"


def _reply_note(resp: Any) -> str:
    text = str(getattr(resp, "text", "") or "").strip().replace("\n", " ")
    return f": {text[:120]}" if text else ""


def _qdrant_refusal(resp: Any) -> bool:
    """A 401/403 Qdrant itself sent, not a proxy's page.

    Qdrant answers an auth refusal with its JSON envelope (``{"status":
    {"error": …}}``) or a short plain-text reason; a WAF or proxy usually
    answers with an HTML page or nothing. Only Qdrant's own refusal is a
    verdict on the key — anything else is not measured.
    """
    text = str(getattr(resp, "text", "") or "").strip()
    if not text or text.startswith("<") or len(text) > 2000:
        return False
    try:
        body = json.loads(text)
    except ValueError:
        return True  # Qdrant's middleware refuses in plain text
    return isinstance(body, dict) and isinstance(body.get("status"), dict)


def qdrant_write_access(
    cfg: Mapping[str, Any], collection: str, *, collection_exists: bool | None = None
) -> tuple[bool | None, str]:
    """Can this key write points (and create the collection)? No data changes.

    * a JWT (RBAC) key: its declared ``access`` claim;
    * a static key, existing collection: a zero-point upsert on it. Every
      Qdrant version refuses it to a read-only key (403: point operations
      need write access); a writable key gets 200 and nothing is written.
    * a static key, new collection: creating one needs global manage access,
      so the check is an empty alias batch (also manage-only; no change).
    * unknown existence: one read (``GET /collections/{name}``) decides which.

    An upsert into a collection that does not exist proves nothing — from
    v1.12 Qdrant looks the collection up (404) after a read-level access
    check, so a read-only key gets the same 404 as a full one. Never used.
    A 401/403 that is not Qdrant's own reply, and any other status, is
    ``(None, "not measured")`` — never "verified".
    """
    from urllib.parse import quote

    api_key = resolve_api_key(cfg)
    claims = _qdrant_jwt_claims(api_key) if api_key else None
    if claims is not None:
        return _jwt_write_verdict(claims, collection, collection_exists)
    session, base_url, headers = qdrant_rest(cfg)
    path = f"{base_url}/collections/{quote(collection, safe='')}"
    exists = collection_exists
    if exists is None:
        looked = session.get(path, headers=headers, timeout=10)
        if looked.status_code in (401, 403) and _qdrant_refusal(looked):
            # 401, or 403 for a wrong key on Qdrant ≤1.7: it cannot even read.
            return False, f"Qdrant refused the API key (HTTP {looked.status_code}{_reply_note(looked)})"
        if looked.status_code not in (200, 404):
            return None, f"write access not measured (collection lookup returned HTTP {looked.status_code})"
        exists = looked.status_code == 200
    if exists:
        resp = session.put(
            f"{path}/points", data=json_dumps_exact_text({"points": []}), headers=headers, timeout=10
        )
        if resp.status_code == 200:
            return True, f"API key can write points to collection `{collection}`"
        action = f"write points to collection `{collection}`"
    else:
        resp = session.post(
            f"{base_url}/collections/aliases",
            data=json_dumps_exact_text({"actions": []}),
            headers=headers,
            timeout=10,
        )
        if resp.status_code == 200:
            return True, "API key has the manage access that creating a collection needs"
        action = f"create collection `{collection}` (needs manage access)"
    if resp.status_code == 401 and _qdrant_refusal(resp):
        return False, "Qdrant rejected the API key (HTTP 401)"
    if resp.status_code == 403 and _qdrant_refusal(resp):
        return False, f"the key cannot {action} (HTTP 403{_reply_note(resp)})"
    return None, f"write access not measured (HTTP {resp.status_code} when checking it can {action})"


def _ensure_collection(
    session: Any,
    base_url: str,
    collection: str,
    dimension: int,
    headers: dict[str, str],
    distance: str = "Cosine",
) -> None:
    resp = session.get(f"{base_url}/collections/{collection}", headers=headers, timeout=10)
    if resp.status_code == 200:
        return

    create_payload = {
        "vectors": {
            "size": dimension,
            "distance": distance,
        }
    }
    resp = session.put(
        f"{base_url}/collections/{collection}",
        data=json_dumps_exact_text(create_payload),
        headers=headers,
        timeout=10,
    )
    if resp.status_code not in {200, 201}:
        raise RuntimeError(f"Qdrant create collection failed: {resp.status_code} {resp.text}")


def qdrant_point_id(raw: str) -> str | int:
    """Qdrant REST accepts an unsigned int or a UUID — never a numeric string.

    ``cell_to_string(1)`` yields ``\"1\"``, which Qdrant rejects as
    ``value 1 is not a valid point ID``. Integers that fit unsigned 64-bit stay
    ints (idempotent with the source PK). Anything else is a deterministic UUID5
    — same contract as Weaviate ``_object_uuid``, never uuid4().
    """
    import uuid as uuid_mod

    text = (raw or "").strip()
    if text.isdigit() and 1 <= len(text) <= 20:
        n = int(text)
        if 0 <= n <= (2**64 - 1):
            return n
    try:
        return str(uuid_mod.UUID(text))
    except ValueError:
        pass
    if len(text) == 32 and all(c in "0123456789abcdef" for c in text.lower()):
        return str(uuid_mod.UUID(hex=text))
    return str(uuid_mod.uuid5(uuid_mod.NAMESPACE_URL, f"dataflow:qdrant:{text}"))


def build_qdrant_points(
    vector_rows: list[dict[str, Any]],
    *,
    dimension: int,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Map vector rows to Qdrant points. Returns ``(points, rejected)``.

    Missing embeddings → quarantine (never zero vectors). Missing ids →
    deterministic UUID over source_id+chunk+content (retry-safe), else reject.
    """
    import hashlib
    import uuid as uuid_mod

    from services.vector_embedding import (
        coerce_chunk_index,
        coerce_embedding,
        embedding_reject_reason,
        vector_cell_token,
        vector_fallback_material,
        vector_reject_row_label,
    )

    points: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []
    for row in vector_rows:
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
        values, err = coerce_embedding(row.get("embedding"), expected_dimension=dimension)
        if err or values is None:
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

        raw_id = row.get("id")
        raw_id_text = (
            cell_to_string(raw_id).strip() if is_present_cdc_row_key(raw_id) else ""
        )
        point_id: str | int | None = None
        if raw_id_text:
            point_id = qdrant_point_id(raw_id_text)
        if point_id is None:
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
            digest = hashlib.sha256(material.encode("utf-8")).hexdigest()
            point_id = str(uuid_mod.UUID(digest[:32]))
        from connectors.writer_common import vector_prepare_metadata

        payload = vector_prepare_metadata(row.get("metadata") or {})
        if not isinstance(payload, dict):
            payload = {"_meta": payload}
        payload["content"] = vector_cell_token(row.get("content"))
        payload["source_id"] = vector_cell_token(row.get("source_id"))
        payload["chunk_index"] = chunk
        points.append({
            "id": point_id,
            "vector": sanitize_json_value(values),
            "payload": payload,
        })
    return points, rejected


def _qdrant_points_count(info: dict[str, Any] | None) -> int | None:
    """Physical points, never identity. Used only as a census bound gate."""
    if not isinstance(info, dict):
        return None
    result = info.get("result") if isinstance(info.get("result"), dict) else info
    if not isinstance(result, dict):
        return None
    raw = result.get("points_count")
    if raw is None:
        raw = result.get("pointsCount")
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
    """Dest-engine payload ``source_id`` values. Never ``points_count``.

    Facet aggregation requires a keyword index this writer does not create;
    mutating dest to index during COUNT is forbidden. Scroll + DISTINCT is
    the dest-engine analogue of SQL COUNT(DISTINCT). A truncated scroll is
    never complete.
    """
    table = str(table_name or "").strip()
    if not table:
        return "unmeasured", []
    try:
        session = _requests_session()
        api_key = resolve_api_key(cfg)
        connection_string = str(cfg.get("connection_string") or "").strip()
        base_url = connection_string.rstrip("/") if connection_string else _base_url(
            str(cfg.get("host") or ""),
            int(cfg.get("port") or 6333),
            bool(cfg.get("ssl", False)),
        )
        hdrs = _headers(api_key)
        collection = table or "dataflow_vectors"
        exists = session.get(
            f"{base_url}/collections/{collection}", headers=hdrs, timeout=10
        )
        if exists.status_code == 404:
            return "missing", []
        if exists.status_code != 200:
            return "unmeasured", []
        try:
            info = exists.json()
        except Exception:
            return "unmeasured", []
        physical = _qdrant_points_count(info if isinstance(info, dict) else None)
        cap = int(max_entities)
        if physical is not None and physical > cap:
            return "truncated", []
        if physical == 0:
            return "complete", []
        values: list[Any] = []
        offset: Any = None
        scanned = 0
        page = 256
        while True:
            body: dict[str, Any] = {
                "limit": page,
                "with_payload": ["source_id"],
                "with_vector": False,
            }
            if offset is not None:
                body["offset"] = offset
            resp = session.post(
                f"{base_url}/collections/{collection}/points/scroll",
                data=json_dumps_exact_text(body),
                headers=hdrs,
                timeout=30,
            )
            if resp.status_code != 200:
                return "unmeasured", []
            payload = load_http_json(resp) if resp.content else {}
            result = payload.get("result") if isinstance(payload, dict) else None
            if not isinstance(result, dict):
                return "unmeasured", []
            points = result.get("points") or []
            if not isinstance(points, list):
                return "unmeasured", []
            for point in points:
                scanned += 1
                if scanned > cap:
                    return "truncated", []
                row_payload = point.get("payload") if isinstance(point, dict) else None
                if isinstance(row_payload, dict):
                    values.append(row_payload.get("source_id"))
                else:
                    values.append(None)
            nxt = result.get("next_page_offset")
            if nxt is None:
                return "complete", values
            offset = nxt
    except Exception:
        return "unmeasured", []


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
    chunk_strategy: str = "recursive",
    chunk_unit: str = "chars",
    chunk_tokenizer: Any = None,
    text_template: str | None = None,
    durable_embedding_cache: bool | None = None,
    **_kwargs: Any,
) -> WriteResult:
    """Write text rows as embedded points into a Qdrant collection."""
    logger.info(
        "Vector write target=%s strategy=%s size=%s overlap=%s unit=%s template=%s",
        table_name or "dataflow_vectors",
        chunk_strategy,
        chunk_size,
        chunk_overlap,
        chunk_unit,
        "on" if text_template is not None else "off",
    )
    if text_template is not None:
        from services.vector_template import (
            TemplateConfigError,
            _mapped_excluded_fields,
            _mapped_template_fields,
            validate_template,
        )

        try:
            validate_template(
                text_template,
                available_fields=_mapped_template_fields(headers, mappings),
                excluded_fields=_mapped_excluded_fields(
                    exclude_pii_columns or (), mappings
                ),
            )
        except TemplateConfigError as exc:
            return WriteResult(
                ok=False,
                rows_written=0,
                table_name=table_name,
                target_schema=schema or "",
                checksum="",
                chunks_completed=0,
                error=f"Invalid vector text template: {exc}",
            )
    if importlib.util.find_spec("requests") is None:
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=table_name,
            target_schema=schema or "",
            checksum="",
            chunks_completed=0,
            error="requests is required for Qdrant writes",
            driver="none",
        )

    from services.vector_sync import (
        MAPPING_REJECTION_CLEANUP_WARNING,
        defer_stale_cleanup_for_mapping_rejections,
        log_stale_cleanup_skipped,
        stale_cleanup_meta,
        stale_cleanup_skipped_docs,
    )
    from connectors.writer_common import (
        prepare_records_for_vector_write,
        require_physical_types_for_existing_table,
    )

    pk_cols = list(
        _kwargs.get("destination_pk_columns")
        or _kwargs.get("conflict_columns")
        or []
    ) or None
    collection = table_name or "dataflow_vectors"
    api_key = resolve_api_key(
        {
            "api_key": _kwargs.get("api_key", ""),
            "password": password,
            "username": username,
            "auth_mode": _kwargs.get("auth_mode", ""),
        }
    )
    base_url = connection_string if connection_string else _base_url(host, port, ssl)

    studio_live = _kwargs.get("destination_column_types")
    live_payload_types: dict[str, str] = {}
    if isinstance(studio_live, dict):
        live_payload_types.update(
            {str(k): str(v) for k, v in studio_live.items() if k and v}
        )
    mapped_targets = [
        str(m.get("target") or m.get("source") or "").strip()
        for m in (mappings or [])
        if str(m.get("target") or m.get("source") or "").strip()
    ]
    if not mapped_targets:
        mapped_targets = [str(h) for h in (headers or []) if h]

    collection_existed = False
    cached_live_dim: int | None = None
    cached_live_distance: str | None = None
    try:
        session = _requests_session()
        hdrs = _headers(api_key)
        exists = session.get(
            f"{base_url}/collections/{collection}", headers=hdrs, timeout=10
        )
        status = int(exists.status_code)
        if status in {401, 403}:
            return WriteResult(
                ok=False,
                rows_written=0,
                table_name=collection,
                target_schema=schema or "",
                checksum="",
                chunks_completed=0,
                error=(
                    f"Qdrant schema probe auth failed ({status}) — "
                    "refuse Map VARCHAR bind (empty→null invent risk)."
                ),
            )
        if status == 200:
            collection_existed = True
            try:
                info = exists.json()
            except Exception:
                info = {}
            cached_live_dim = _qdrant_live_vector_size(
                info if isinstance(info, dict) else {}
            )
            cached_live_distance = _qdrant_live_vector_distance(
                info if isinstance(info, dict) else {}
            )
            schema_types = _qdrant_live_payload_types(
                info if isinstance(info, dict) else {}
            )
            # Schemaless collections stay Map-tolerant. Typed payload_schema is
            # the invent cliff — Studio may fill; else require_physical.
            if schema_types:
                mapped_existing = [
                    c
                    for c in mapped_targets
                    if c
                    and (
                        c in schema_types
                        or str(c).lower() in schema_types
                        or str(c).upper() in schema_types
                    )
                ]
                if mapped_existing:
                    effective = {**schema_types, **live_payload_types}
                    phys_err = require_physical_types_for_existing_table(
                        table_existed=True,
                        physical=effective,
                        dialect_label="Qdrant",
                        target_cols=mapped_existing,
                    )
                    if phys_err:
                        return WriteResult(
                            ok=False,
                            rows_written=0,
                            table_name=collection,
                            target_schema=schema or "",
                            checksum="",
                            chunks_completed=0,
                            error=phys_err,
                        )
        elif status == 404:
            if not create_table:
                return WriteResult(
                    ok=False,
                    rows_written=0,
                    table_name=collection,
                    target_schema=schema or "",
                    checksum="",
                    chunks_completed=0,
                    error=(
                        f"Qdrant collection '{collection}' is missing and "
                        "create_table is disabled"
                    ),
                )
        else:
            # Unexpected status — never soft-skip dim/existence gates via Studio.
            return WriteResult(
                ok=False,
                rows_written=0,
                table_name=collection,
                target_schema=schema or "",
                checksum="",
                chunks_completed=0,
                error=(
                    f"Qdrant schema probe failed ({status}) — "
                    "refuse Map VARCHAR bind without live collection config."
                ),
            )
    except Exception as exc:
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=collection,
            target_schema=schema or "",
            checksum="",
            chunks_completed=0,
            error=f"Qdrant schema probe failed: {exc}",
        )

    records, map_rejected, map_abort = prepare_records_for_vector_write(
        headers=headers,
        data_rows=data_rows,
        mappings=mappings,
        column_types=column_types,
        error_policy=error_policy,
        dest_kind="qdrant",
        destination_pk_columns=pk_cols,
        stream_contracts=_kwargs.get("stream_contracts"),
        contract_primary_key=_kwargs.get("contract_primary_key"),
        label="qdrant",
        destination_column_nullability=_kwargs.get("destination_column_nullability"),
        # Qdrant's live payload_schema lists indexed fields, not a complete
        # destination row schema. Only explicit Studio types constrain mapping.
        destination_column_types=(
            live_payload_types if live_payload_types else None
        ),
    )
    if map_abort:
        from services.vector_sync import _rejected_doc_keys

        skipped_docs = stale_cleanup_skipped_docs(
            _rejected_doc_keys(headers, data_rows, pk_cols, mappings, map_rejected),
            map_rejected,
        )
        if skipped_docs:
            log_stale_cleanup_skipped(
                "Qdrant",
                f"collection {table_name or 'dataflow_vectors'}",
                skipped_docs,
                "row mapping was rejected",
            )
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
            meta=stale_cleanup_meta(0, skipped_docs),
        )
    from services.vectorization import vector_identity_columns
    from services.vector_sync import (
        qdrant_read_document_states,
        vector_dimension_hint,
        vector_record_key,
    )

    from services.embedding_providers import (
        EmbeddingProviderError,
        EmbeddingUsage,
        create_embedding_usage,
        provider_extra_from_options,
    )

    embedding_extra = provider_extra_from_options(_kwargs)
    usage = EmbeddingUsage(
        provider=(embedding_model or "unknown").split("/", 1)[0],
        model=embedding_model or "unknown",
    )
    skip_setting = _kwargs.get("vector_skip_unchanged", True)
    vector_skip_unchanged = str(skip_setting).strip().lower() not in {
        "0", "false", "no", "off",
    }
    vector_doc_states: dict[str, dict[str, Any]] = {}
    skip_fingerprint = None
    identity_columns = vector_identity_columns(pk_cols, mappings, records)
    if vector_skip_unchanged:
        source_ids = sorted(
            {
                vector_record_key(record, identity_columns)
                for record in records
                if vector_record_key(record, identity_columns)
            }
        )
        try:
            if collection_existed and source_ids:
                vector_doc_states = qdrant_read_document_states(
                    {
                        "host": host,
                        "port": port,
                        "ssl": ssl,
                        "connection_string": connection_string,
                        "api_key": api_key,
                    },
                    collection,
                    source_ids,
                )
            dimension_hint = vector_dimension_hint(
                embedding_model,
                embedding_extra,
                records=records,
                embedding_column=embedding_column,
            ) or cached_live_dim
            distance_hint = cached_live_distance or "Cosine"
            if dimension_hint:
                from services.vector_fingerprint import fingerprint_for_write

                skip_fingerprint = fingerprint_for_write(
                    model=embedding_model,
                    dimension=int(dimension_hint),
                    distance=distance_hint,
                    chunk_size=chunk_size,
                    chunk_overlap=chunk_overlap,
                    skip_chunking=skip_chunking,
                    embedding_column=embedding_column,
                    chunk_strategy=chunk_strategy,
                    chunk_unit=chunk_unit,
                    chunk_tokenizer=(
                        chunk_tokenizer if isinstance(chunk_tokenizer, str) else None
                    ),
                    text_template=text_template,
                )
        except Exception as exc:
            return WriteResult(
                ok=False,
                rows_written=0,
                table_name=collection,
                target_schema=schema or "",
                checksum="",
                chunks_completed=0,
                error=(
                    "Qdrant unchanged-document lookup failed before embedding "
                    f"({type(exc).__name__})"
                ),
                meta={"embedding_usage": usage.to_dict()},
            )
    try:
        usage = create_embedding_usage(
            embedding_model, embedding_extra, embedding_column
        )
        vector_rows = vectorize_records(
            records,
            content_column=content_column,
            embedding_column=embedding_column,
            metadata_columns=metadata_columns,
            exclude_pii_columns=exclude_pii_columns,
            model=embedding_model,
            chunk_size=chunk_size,
            chunk_overlap=chunk_overlap,
            skip_chunking=skip_chunking,
            chunk_strategy=chunk_strategy,
            chunk_unit=chunk_unit,
            chunk_tokenizer=chunk_tokenizer,
            text_template=text_template,
            durable_embedding_cache=durable_embedding_cache,
            identity_columns=vector_identity_columns(pk_cols, mappings, records),
            usage=usage,
            embedding_extra=embedding_extra,
            existing_vector_docs=vector_doc_states,
            doc_fingerprint_digest=(
                skip_fingerprint.digest if skip_fingerprint is not None else None
            ),
            skip_unchanged=vector_skip_unchanged,
        )
    except EmbeddingProviderError as exc:
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=table_name,
            target_schema=schema or "",
            checksum="",
            chunks_completed=0,
            error=(
                f"Embedding provider {usage.provider} model {usage.model} "
                f"failed ({type(exc).__name__}): {exc}"
            ),
            rejected_details=list(map_rejected),
            rejected_rows=len(map_rejected),
            meta={"embedding_usage": usage.to_dict()},
        )
    except Exception as exc:
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=table_name,
            target_schema=schema or "",
            checksum="",
            chunks_completed=0,
            error=f"Vectorization failed ({type(exc).__name__})",
            rejected_details=list(map_rejected),
            rejected_rows=len(map_rejected),
            meta={"embedding_usage": usage.to_dict()},
        )

    from services.vector_sync import _rejected_doc_keys

    rejected_source_ids = _rejected_doc_keys(
        headers, data_rows, pk_cols, mappings, map_rejected
    )
    skipped_source_ids = {
        str(row.get("source_id") or "")
        for row in vector_rows
        if row.get("_df_unchanged_skipped") and row.get("source_id")
    }
    vector_rows = [
        row for row in vector_rows if not row.get("_df_unchanged_skipped")
    ]
    vector_skip_meta = {
        "vector_docs_unchanged_skipped": len(skipped_source_ids),
        "vector_docs_embedded": len(
            {
                str(row.get("source_id") or "")
                for row in vector_rows
                if row.get("source_id") and row.get("embedding") is not None
            }
        ),
    }
    if not vector_rows and skipped_source_ids:
        from services.vector_fingerprint import (
            VectorFingerprintMismatchError,
            enforce_fingerprint,
        )

        verify_session = _requests_session()
        try:
            fingerprint_status = enforce_fingerprint(
                "qdrant",
                {},
                collection,
                skip_fingerprint,
                session=verify_session,
                base_url=base_url,
                headers=_headers(api_key),
            )
        except VectorFingerprintMismatchError as exc:
            return WriteResult(
                ok=False,
                rows_written=0,
                table_name=collection,
                target_schema=schema or "",
                checksum="",
                chunks_completed=0,
                error=str(exc),
                meta={
                    **vector_skip_meta,
                    "vector_fingerprint_status": "mismatch",
                    "vector_fingerprint_digest": skip_fingerprint.digest,
                    "embedding_usage": usage.to_dict(),
                },
            )
        finally:
            verify_session.close()
        return WriteResult(
            ok=True,
            rows_written=0,
            table_name=collection,
            target_schema=schema or "",
            checksum="",
            chunks_completed=0,
            rejected_details=list(map_rejected),
            rejected_rows=len(map_rejected),
            meta={
                **stale_cleanup_meta(0, 0),
                **vector_skip_meta,
                "vector_fingerprint_status": fingerprint_status,
                "vector_fingerprint_digest": skip_fingerprint.digest,
                "embedding_usage": usage.to_dict(),
            },
        )
    if not vector_rows:
        from connectors.writer_common import refuse_empty_vectorization

        empty_err = refuse_empty_vectorization(records=records, data_rows=data_rows)
        if empty_err:
            skipped_docs = stale_cleanup_skipped_docs(
                rejected_source_ids, map_rejected
            )
            if skipped_docs:
                log_stale_cleanup_skipped(
                    "Qdrant",
                    f"collection {table_name or 'dataflow_vectors'}",
                    skipped_docs,
                    "row mapping was rejected",
                )
            return WriteResult(
                ok=False,
                rows_written=0,
                table_name=table_name,
                target_schema=schema or "",
                checksum="",
                chunks_completed=0,
                error=empty_err,
                rejected_details=list(map_rejected),
                rejected_rows=len(map_rejected),
                meta={
                    **stale_cleanup_meta(0, skipped_docs),
                    "embedding_usage": usage.to_dict(),
                },
            )
        skipped_docs = stale_cleanup_skipped_docs(
            rejected_source_ids, map_rejected
        )
        if skipped_docs:
            log_stale_cleanup_skipped(
                "Qdrant",
                f"collection {table_name or 'dataflow_vectors'}",
                skipped_docs,
                "row mapping was rejected",
            )
        return WriteResult(
            ok=True,
            rows_written=0,
            table_name=table_name,
            target_schema=schema or "",
            checksum="",
            chunks_completed=0,
            rejected_details=list(map_rejected),
            rejected_rows=len(map_rejected),
            warnings=[r.get("reason") or "" for r in map_rejected[:10] if r.get("reason")],
            meta={
                **stale_cleanup_meta(0, skipped_docs),
                "embedding_usage": usage.to_dict(),
            },
        )

    from services.vector_embedding import coerce_embedding, resolve_embedding_dimension

    dimension, dim_err = resolve_embedding_dimension(vector_rows, default=None)
    if dimension is None:
        rejected_source_ids.update(
            str(row.get("source_id") or "")
            for row in vector_rows
            if row.get("source_id")
            and coerce_embedding(row.get("embedding"))[1]
        )
        skipped_docs = stale_cleanup_skipped_docs(
            rejected_source_ids,
            (),
            has_identityless=any(
                not str(row.get("source_id") or "") for row in vector_rows
            ),
        )
        if skipped_docs:
            log_stale_cleanup_skipped(
                "Qdrant",
                f"collection {table_name or 'dataflow_vectors'}",
                skipped_docs,
                "embeddings were rejected",
            )
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=table_name or "dataflow_vectors",
            target_schema=schema or "",
            checksum="",
            chunks_completed=0,
            error=dim_err or "embedding dimension unknown — refuse fabricated defaults",
            rejected_details=list(map_rejected)
            + [
                {
                    "row": "",
                    "column": "embedding",
                    "target": "vector",
                    "value": "",
                    "reason": dim_err or "no embeddings",
                    "policy": "fail",
                }
            ],
            rejected_rows=len(map_rejected) + 1,
            meta={
                **stale_cleanup_meta(0, skipped_docs),
                "embedding_usage": usage.to_dict(),
            },
        )

    points, embed_rejected = build_qdrant_points(vector_rows, dimension=dimension)
    rejected = list(map_rejected) + list(embed_rejected)
    point_ids = {str(point.get("id")) for point in points}
    for row in vector_rows:
        source_id = str(row.get("source_id") or "")
        if not source_id:
            continue
        raw_id = str(row.get("id") or "")
        if not raw_id or str(qdrant_point_id(raw_id)) not in point_ids:
            rejected_source_ids.add(source_id)
    skipped_docs = stale_cleanup_skipped_docs(
        rejected_source_ids,
        (),
        has_identityless=any(
            not str(row.get("source_id") or "") for row in vector_rows
        ),
    )
    if not points and rejected:
        skipped_docs = stale_cleanup_skipped_docs(rejected_source_ids, rejected)
        log_stale_cleanup_skipped(
            "Qdrant",
            f"collection {collection}",
            skipped_docs,
            "all chunks were rejected",
        )
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=table_name or "dataflow_vectors",
            target_schema=schema or "",
            checksum="",
            chunks_completed=0,
            error=(embed_rejected[0].get("reason") if embed_rejected else None)
            or "all embeddings rejected",
            rejected_details=rejected,
            rejected_rows=len(rejected),
            meta={
                **stale_cleanup_meta(0, skipped_docs),
                "embedding_usage": usage.to_dict(),
            },
        )
    from connectors.writer_common import reject_on_strict_policy

    strict_error = reject_on_strict_policy(error_policy, rejected, "Qdrant")
    if strict_error:
        if skipped_docs:
            log_stale_cleanup_skipped(
                "Qdrant",
                f"collection {collection}",
                skipped_docs,
                "a chunk was rejected",
            )
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=table_name or "dataflow_vectors",
            target_schema=schema or "",
            checksum="",
            chunks_completed=0,
            error=strict_error,
            rejected_details=rejected,
            rejected_rows=len(rejected),
            meta={
                **stale_cleanup_meta(0, skipped_docs),
                "embedding_usage": usage.to_dict(),
            },
        )

    collection = table_name or "dataflow_vectors"
    # api_key / base_url already resolved for schema probe above.
    inserted = 0
    stale_chunks_deleted = 0
    skipped_docs = 0
    fingerprint_meta: dict[str, Any] = {"embedding_usage": usage.to_dict()}
    session = None
    try:
        session = _requests_session()
        hdrs = _headers(api_key)
        qdrant_distance = "Cosine"
        if collection_existed:
            live_dim = cached_live_dim
            live_distance = cached_live_distance
            if live_dim is None or live_distance is None:
                exists = session.get(
                    f"{base_url}/collections/{collection}", headers=hdrs, timeout=10
                )
                if exists.status_code == 200:
                    live_info = exists.json()
                    if live_dim is None:
                        live_dim = _qdrant_live_vector_size(live_info)
                    if live_distance is None:
                        live_distance = _qdrant_live_vector_distance(live_info)
            if live_dim is None:
                return WriteResult(
                    ok=False,
                    rows_written=0,
                    table_name=collection,
                    target_schema=schema or "",
                    checksum="",
                    chunks_completed=0,
                    error=(
                        f"Qdrant collection {collection!r} exists but live vector "
                        "size was unavailable — refuse upsert with source-only "
                        "dimension (silent dim invent / reject risk). Re-check "
                        "collection config and retry."
                    ),
                    rejected_details=list(rejected),
                    rejected_rows=len(rejected),
                )
            if int(live_dim) != int(dimension):
                return WriteResult(
                    ok=False,
                    rows_written=0,
                    table_name=collection,
                    target_schema=schema or "",
                    checksum="",
                    chunks_completed=0,
                    error=(
                        f"Qdrant collection {collection!r} vector size is "
                        f"{live_dim}, but embeddings are dimension {dimension} — "
                        "refuse silent truncate/pad invent. Use a matching model "
                        "or a new collection."
                    ),
                    rejected_details=list(rejected)
                    + [
                        {
                            "row": "",
                            "column": "embedding",
                            "target": "vector",
                            "value": f"source={dimension} live={live_dim}",
                            "reason": "vector dimension mismatch",
                            "policy": "fail",
                        }
                    ],
                    rejected_rows=len(rejected) + 1,
                )
            if live_distance is None:
                return WriteResult(
                    ok=False,
                    rows_written=0,
                    table_name=collection,
                    target_schema=schema or "",
                    checksum="",
                    chunks_completed=0,
                    error=(
                        f"Qdrant collection {collection!r} exists but live vector "
                        "distance was unavailable — refuse to fingerprint an "
                        "assumed distance. Re-check collection config and retry."
                    ),
                    rejected_details=list(rejected),
                    rejected_rows=len(rejected),
                )
            qdrant_distance = live_distance
        elif not create_table:
            raise RuntimeError(
                f"Qdrant collection '{collection}' is missing and "
                "create_table is disabled"
            )
        else:
            _ensure_collection(session, base_url, collection, dimension, hdrs)

        from services.vector_fingerprint import (
            VectorFingerprintMismatchError,
            enforce_fingerprint,
            fingerprint_for_write,
        )

        incoming_fingerprint = fingerprint_for_write(
            model=embedding_model,
            dimension=dimension,
            distance=qdrant_distance,
            chunk_size=chunk_size,
            chunk_overlap=chunk_overlap,
            skip_chunking=skip_chunking,
            embedding_column=embedding_column,
            chunk_strategy=chunk_strategy,
            chunk_unit=chunk_unit,
            chunk_tokenizer=(
                chunk_tokenizer if isinstance(chunk_tokenizer, str) else None
            ),
            text_template=text_template,
        )
        try:
            fingerprint_status = enforce_fingerprint(
                "qdrant",
                {},
                collection,
                incoming_fingerprint,
                session=session,
                base_url=base_url,
                headers=hdrs,
            )
        except VectorFingerprintMismatchError as exc:
            try:
                session.close()
            except Exception as close_exc:
                logger.warning(
                    "Failed to close Qdrant session after fingerprint mismatch: %s",
                    close_exc,
                )
            return WriteResult(
                ok=False,
                rows_written=0,
                table_name=collection,
                target_schema=schema or "",
                checksum="",
                chunks_completed=0,
                error=str(exc),
                rejected_details=rejected,
                rejected_rows=len(rejected),
                meta={
                    "vector_fingerprint_status": "mismatch",
                    "vector_fingerprint_digest": incoming_fingerprint.digest,
                    "embedding_usage": usage.to_dict(),
                },
            )
        fingerprint_meta.update({
            "vector_fingerprint_status": fingerprint_status,
            "vector_fingerprint_digest": incoming_fingerprint.digest,
        })
        from services.vector_sync import stamp_vector_document_metadata

        stamp_vector_document_metadata(vector_rows, incoming_fingerprint.digest)
        points, embed_rejected = build_qdrant_points(vector_rows, dimension=dimension)
        rejected = list(map_rejected) + list(embed_rejected)

        from services.vector_sync import _ensure_qdrant_source_id_index

        _ensure_qdrant_source_id_index(session, base_url, hdrs, collection)
        batch_size = 100
        total = len(points)
        for i in range(0, total, batch_size):
            batch = points[i : i + batch_size]
            resp = session.put(
                f"{base_url}/collections/{collection}/points?wait=true",
                data=json_dumps_exact_text({"points": batch}),
                headers=hdrs,
                timeout=30,
            )
            if resp.status_code not in {200, 201}:
                raise RuntimeError(f"Qdrant upsert failed: {resp.status_code} {resp.text}")
            inserted += len(batch)
            if on_checkpoint:
                on_checkpoint((i // batch_size) + 1, (total + batch_size - 1) // batch_size, inserted)
    except Exception as exc:
        if session is not None:
            try:
                session.close()
            except Exception as close_exc:
                logger.warning(
                    "Failed to close Qdrant session after an upsert error: %s",
                    close_exc,
                )
        return WriteResult(
            ok=False,
            rows_written=inserted,
            table_name=collection,
            target_schema=schema or "",
            checksum="",
            chunks_completed=(inserted + 99) // 100,
            error=str(exc),
            rejected_details=rejected,
            rejected_rows=len(rejected),
            meta=fingerprint_meta,
        )

    cleanup_keep: dict[str, set[Any]] = {}
    for point in points:
        payload = point.get("payload") if isinstance(point.get("payload"), dict) else {}
        source_id = str(payload.get("source_id") or "")
        if source_id and source_id not in rejected_source_ids:
            cleanup_keep.setdefault(source_id, set()).add(point["id"])
    skipped_docs = stale_cleanup_skipped_docs(
        rejected_source_ids,
        map_rejected,
        has_identityless=any(
            not str((point.get("payload") or {}).get("source_id") or "")
            for point in points
        ),
    )
    if map_rejected:
        skipped_docs = max(skipped_docs, len(cleanup_keep))
        cleanup_keep = defer_stale_cleanup_for_mapping_rejections(cleanup_keep, map_rejected)
    if skipped_docs:
        log_stale_cleanup_skipped(
            "Qdrant",
            f"collection {collection}",
            skipped_docs,
            "mapping was rejected or a source identity or chunk was unavailable",
        )
    try:
        from services.vector_sync import qdrant_delete_stale_chunks

        stale_chunks_deleted = qdrant_delete_stale_chunks(
            session, base_url, hdrs, collection, cleanup_keep
        )
    except Exception as exc:
        logger.error(
            "Qdrant upsert landed for %s but stale cleanup failed; rerun to converge: %s",
            collection,
            exc,
        )
        return WriteResult(
            ok=False,
            rows_written=inserted,
            table_name=collection,
            target_schema=schema or "",
            checksum="",
            chunks_completed=(inserted + 99) // 100,
            error=(
                f"Qdrant upsert landed, but stale cleanup failed; "
                f"a rerun converges: {exc}"
            ),
            rejected_details=rejected,
            rejected_rows=len(rejected),
            meta={
                **stale_cleanup_meta(stale_chunks_deleted, skipped_docs),
                **vector_skip_meta,
                **fingerprint_meta,
            },
        )
    finally:
        session.close()

    _final_abort = reject_on_strict_policy(error_policy, rejected, "Qdrant")
    if _final_abort:
        return WriteResult(
            ok=False,
            rows_written=inserted,
            table_name=collection,
            target_schema=schema or "",
            checksum="",
            chunks_completed=(inserted + 99) // 100,
            error=_final_abort,
            rejected_details=rejected,
            rejected_rows=len(rejected),
            warnings=[r.get("reason") or "" for r in rejected[:10] if r.get("reason")],
            meta=fingerprint_meta,
        )

    meta = _qdrant_gate8_meta(points)
    meta.update(stale_cleanup_meta(stale_chunks_deleted, skipped_docs))
    meta.update(vector_skip_meta)
    meta.update(fingerprint_meta)
    warnings = [r.get("reason") or "" for r in rejected[:10] if r.get("reason")]
    if map_rejected:
        warnings.append(MAPPING_REJECTION_CLEANUP_WARNING)
    return WriteResult(
        ok=True,
        rows_written=inserted,
        table_name=collection,
        target_schema=schema or "",
        checksum="",
        chunks_completed=(inserted + 99) // 100,
        rejected_details=rejected,
        rejected_rows=len(rejected),
        warnings=warnings,
        meta=meta,
    )


def _qdrant_gate8_meta(points: list[dict[str, Any]]) -> dict[str, Any]:
    from connectors.writer_common import vector_gate8_meta

    rows = []
    for p in points:
        payload = dict(p.get("payload") or {}) if isinstance(p.get("payload"), dict) else {}
        rows.append({"id": p.get("id"), **payload})
    return vector_gate8_meta(rows)
