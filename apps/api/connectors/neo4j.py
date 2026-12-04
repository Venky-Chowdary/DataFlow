"""Neo4j source connector (HTTP Cypher endpoint).

Reads from Neo4j 4.x/5.x via the transactional Cypher HTTP endpoint.
Configuration uses host, port, username/password, and database.

Nodes are projected with stable identity (elementId + labels + properties) —
never collapse a graph node into an anonymous property bag (Airbyte-class gap).
"""

from __future__ import annotations

import json
from typing import Any

import requests
from services.value_serializer import (
    DF_MISSING_SENTINEL,
    SQL_NULL_SENTINEL,
    cell_to_string,
    json_default,
    load_http_json,
)

from connectors.saas_common import ReadBatch, humanize_http_error


# Bolt is Neo4j's binary protocol; this reader speaks the HTTP Cypher API on
# the same server. Default listeners: Bolt 7687, HTTP 7474, HTTPS 7473.
_BOLT_SCHEMES = frozenset({"bolt", "bolt+s", "bolt+ssc", "neo4j", "neo4j+s", "neo4j+ssc"})
_BOLT_PORT = 7687
_HTTP_PORT = 7474
_HTTPS_PORT = 7473


def _url(host: str, port: int, ssl: bool, database: str) -> str:
    """HTTP Cypher endpoint for a host, URL or pasted Bolt URI.

    A Bolt URI (``neo4j+s://…``, ``bolt://…:7687``) or the Bolt port used to be
    dialed as HTTP, and the Bolt listener drops an HTTP request without a reply
    — "RemoteDisconnected" (D143). The Bolt scheme names the server and its TLS
    posture; the HTTP API is that server's 7474 (7473 over TLS).
    """
    from urllib.parse import urlparse

    h = (host or "localhost").strip().rstrip("/")
    if not h:
        h = "localhost"
    if "://" not in h:
        scheme = "https" if ssl else "http"
        h = f"{scheme}://{h}"
    parsed = urlparse(h)
    scheme = parsed.scheme.lower()
    if scheme in _BOLT_SCHEMES:
        scheme = "https" if ssl or scheme.endswith(("+s", "+ssc")) else "http"
    chosen = parsed.port or (int(port) if port else 0)
    if chosen == _BOLT_PORT:
        chosen = _HTTPS_PORT if scheme == "https" else _HTTP_PORT
    netloc = (parsed.hostname or "localhost") + (f":{chosen}" if chosen else "")
    db = (database or "neo4j").strip()
    return f"{scheme}://{netloc}/db/{db}/tx/commit"


def _http_api_unreachable_message(url: str, exc: Exception) -> str:
    """Why the HTTP Cypher API did not answer, naming Bolt when that is the cause.

    This connector speaks Neo4j's HTTP API. A Bolt port (7687, or a tunnel
    forwarded to Bolt) drops the HTTP request — "RemoteDisconnected" (D143).
    """
    from urllib.parse import urlparse

    from services.brand import PRODUCT_NAME
    from services.wire_protocol_sniff import speaks_bolt

    parsed = urlparse(url)
    host = parsed.hostname or ""
    port = parsed.port or (_HTTPS_PORT if parsed.scheme == "https" else 80)
    http_ports = "7474, or 7473 with TLS"
    if speaks_bolt(host, port):
        return (
            f"{host}:{port} is a Neo4j Bolt port. {PRODUCT_NAME}'s Neo4j connector uses "
            f"Neo4j's HTTP API, not Bolt: set the port to the HTTP port ({http_ports})."
        )
    return (
        f"Could not reach Neo4j's HTTP API at {host}:{port} ({type(exc).__name__}). "
        f"{PRODUCT_NAME}'s Neo4j connector uses the HTTP API ({http_ports}), not the Bolt "
        "port 7687: make sure the HTTP port is reachable and set it as the port."
    )


def _run_cypher(url: str, username: str, password: str, statement: str, timeout: float = 30.0) -> Any:
    payload = {"statements": [{"statement": statement, "resultDataContents": ["row"]}]}
    auth = (username, password) if username and password else None
    resp = requests.post(url, json=payload, auth=auth, timeout=timeout)
    resp.raise_for_status()
    body = load_http_json(resp)
    errors = body.get("errors") or []
    if errors:
        raise RuntimeError(errors[0].get("message", "Neo4j Cypher error"))
    return body


def _node_record_from_row(row: list[Any]) -> dict[str, Any]:
    """Map ``[elementId, labels, properties]`` (or legacy node dict) to a flat record."""
    if len(row) >= 3 and isinstance(row[2], dict) and not (
        isinstance(row[0], dict) and "properties" in row[0]
    ):
        element_id, labels, props = row[0], row[1], row[2]
        record = dict(props) if isinstance(props, dict) else {"value": props}
        record["_neo4j_element_id"] = element_id
        if isinstance(labels, list):
            record["_neo4j_labels"] = json.dumps(labels, default=json_default)
        else:
            record["_neo4j_labels"] = cell_to_string(labels)
        return record

    # Legacy / ad-hoc: single node dict from RETURN n (REST graph or properties map).
    if len(row) == 1 and isinstance(row[0], dict):
        value = row[0]
        if "properties" in value:
            record = dict(value.get("properties") or {})
            meta = value.get("meta") or {}
            if value.get("elementId") is not None:
                record["_neo4j_element_id"] = value.get("elementId")
            elif meta.get("id") is not None:
                record["_neo4j_element_id"] = meta.get("id")
            elif value.get("id") is not None:
                record["_neo4j_element_id"] = value.get("id")
            labels = value.get("labels") or meta.get("labels")
            if labels is not None:
                record["_neo4j_labels"] = (
                    json.dumps(labels, default=json_default)
                    if isinstance(labels, list)
                    else cell_to_string(labels)
                )
            return record
        return dict(value)

    # Scalar / multi-column projection — preserve column values as-is via caller.
    return {}


def _node_cell(record: dict[str, Any], header: str) -> str:
    """One node's cell — a property the node does not carry is SQL NULL, not "".

    Neo4j stores no NULL properties: ``SET n.p = null`` removes the property,
    so absence *is* Neo4j's NULL. Spelling it ``""`` made Validate refuse it as
    an empty value ("Empty value cannot coerce to json", D446). The reader
    always returns whole nodes, so an absent property is a known NULL — not a
    "not read" pad: an upsert must clear the stored value when the property is
    removed, which the missing sentinel (skip on sparse upsert) would not do.
    A real empty string stays ``""``.
    """
    if header not in record:
        return SQL_NULL_SENTINEL
    value = record[header]
    if value is None:
        return SQL_NULL_SENTINEL
    return cell_to_string(value)


def _extract_rows(body: Any) -> tuple[list[str], list[list[str]]]:
    results = (body or {}).get("results") or []
    if not results:
        return [], []
    result = results[0]
    columns = [str(c) for c in (result.get("columns") or [])]
    data = result.get("data") or []

    # Identity-aware projection: elementId / labels / properties.
    if columns == ["_neo4j_element_id", "_neo4j_labels", "props"] or (
        len(columns) == 3
        and columns[0] in {"_neo4j_element_id", "elementId(n)", "elementId"}
    ):
        records: list[dict[str, Any]] = []
        for item in data:
            row = item.get("row") or []
            records.append(_node_record_from_row(row))
        headers: list[str] = []
        seen: set[str] = set()
        for preferred in ("_neo4j_element_id", "_neo4j_labels"):
            if any(preferred in r for r in records):
                seen.add(preferred)
                headers.append(preferred)
        for rec in records:
            for k in rec.keys():
                if k not in seen:
                    seen.add(k)
                    headers.append(k)
        matrix = [[_node_cell(rec, h) for h in headers] for rec in records]
        return headers, matrix

    # Generic column projection (custom Cypher).
    rows: list[list[str]] = []
    for item in data:
        row = item.get("row") or []
        flat_row = []
        for value in row:
            if isinstance(value, dict) and "properties" in value:
                # Honest: serialize full node envelope including identity when present.
                envelope = {
                    "_neo4j_element_id": value.get("elementId") or (value.get("meta") or {}).get("id"),
                    "_neo4j_labels": value.get("labels") or (value.get("meta") or {}).get("labels"),
                    **(value.get("properties") or {}),
                }
                flat_row.append(json.dumps(envelope, default=json_default))
            elif value is None:
                # Cypher null (a property the node lacks) is SQL NULL, not "".
                flat_row.append(SQL_NULL_SENTINEL)
            else:
                flat_row.append(cell_to_string(value))
        rows.append(flat_row)
    return columns, rows


def list_labels(
    *,
    host: str = "",
    port: int = 7474,
    database: str = "neo4j",
    username: str = "",
    password: str = "",
    ssl: bool = False,
) -> list[str]:
    """Node labels in the database. Empty means the graph has no labels."""
    url = _url(host, port, ssl, database)
    body = _run_cypher(url, username, password, "CALL db.labels() YIELD label RETURN label")
    _columns, rows = _extract_rows(body)
    labels = [row[0] for row in rows if row and str(row[0]).strip()]
    return sorted(set(labels))


def test_connection(
    *,
    host: str = "",
    port: int = 7474,
    database: str = "neo4j",
    username: str = "",
    password: str = "",
    connection_string: str = "",
    ssl: bool = False,
    **kwargs: Any,
) -> tuple[bool, str]:
    cfg = {
        **kwargs, "host": host or connection_string, "port": port, "database": database,
        "username": username, "password": password,
    }
    url = _url(cfg.get("host", ""), cfg.get("port", 7474), cfg.get("ssl", False), cfg.get("database", "neo4j"))
    try:
        _run_cypher(url, username, password, "MATCH (n) RETURN count(n) AS count LIMIT 1")
        return True, "Neo4j reachable"
    except requests.exceptions.Timeout:
        return False, "Neo4j connection timed out. Check the host/port and network."
    except requests.exceptions.ConnectionError as exc:
        return False, _http_api_unreachable_message(url, exc)
    except requests.exceptions.HTTPError as exc:
        code = exc.response.status_code if exc.response else 0
        if code in (401, 403):
            return False, "Neo4j authentication failed. Check the username/password."
        return False, f"Neo4j probe failed: {exc}"
    except Exception as exc:
        return False, humanize_http_error(exc, "neo4j")


def read_object(
    *,
    cfg: dict[str, Any],
    object: str = "",
    limit: int = 100,
    offset: int = 0,
    **kwargs: Any,
) -> ReadBatch:
    merged = {**cfg, **kwargs}
    url = _url(
        merged.get("host") or merged.get("connection_string") or "",
        merged.get("port", 7474),
        merged.get("ssl", False),
        merged.get("database", "neo4j"),
    )
    username = merged.get("username") or ""
    password = merged.get("password") or ""
    label = (object or "").strip()
    # Deterministic order + identity columns — SKIP/LIMIT alone is not resume-safe.
    if label:
        quoted = label.replace("`", "\\`")
        statement = (
            f"MATCH (n:`{quoted}`) "
            f"RETURN elementId(n) AS _neo4j_element_id, labels(n) AS _neo4j_labels, properties(n) AS props "
            f"ORDER BY elementId(n) "
            f"SKIP {int(offset)} LIMIT {int(limit)}"
        )
    else:
        statement = (
            "MATCH (n) "
            "RETURN elementId(n) AS _neo4j_element_id, labels(n) AS _neo4j_labels, properties(n) AS props "
            "ORDER BY elementId(n) "
            f"SKIP {int(offset)} LIMIT {int(limit)}"
        )
    body = _run_cypher(url, username, password, statement)
    headers, rows = _extract_rows(body)
    # A page size is not a table total — keep continuation open until a short
    # or empty page establishes end-of-source (same honesty as Influx).
    return ReadBatch(headers=headers, rows=rows, offset=offset, total_rows=None)
