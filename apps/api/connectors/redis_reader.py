"""Redis key-value reader — incremental SCAN without materializing full keyspace."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Any

from services.value_serializer import json_default, json_loads_exact

from connectors.base import ReadBatch


@dataclass
class RedisScanState:
    cursor: int = 0
    exhausted: bool = False
    keys_seen: int = 0
    # Keys returned by SCAN but not yet emitted (COUNT is a hint — never drop the tail).
    pending_keys: list[str] | None = None
    scan_complete: bool = False
    # Redis SCAN may return the same key more than once — dedupe across the scan.
    emitted_keys: set[str] | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "cursor": self.cursor,
            "exhausted": self.exhausted,
            "keys_seen": self.keys_seen,
            "pending_keys": list(self.pending_keys or []),
            "scan_complete": self.scan_complete,
            "emitted_keys": list(self.emitted_keys or []),
        }

    @classmethod
    def from_any(cls, value: Any) -> "RedisScanState":
        if value is None:
            state = cls()
            state.pending_keys = []
            state.emitted_keys = set()
            return state
        if isinstance(value, cls):
            if value.pending_keys is None:
                value.pending_keys = []
            if value.emitted_keys is None:
                value.emitted_keys = set()
            elif not isinstance(value.emitted_keys, set):
                value.emitted_keys = set(value.emitted_keys)
            return value
        if isinstance(value, dict):
            return cls(
                cursor=int(value.get("cursor") or 0),
                exhausted=bool(value.get("exhausted")),
                keys_seen=int(value.get("keys_seen") or 0),
                pending_keys=list(value.get("pending_keys") or []),
                scan_complete=bool(value.get("scan_complete")),
                emitted_keys=set(value.get("emitted_keys") or []),
            )
        return cls()


def redis_dial_endpoint(host: str, port: int | None) -> tuple[str, int]:
    """Host and port for ``redis.Redis``.

    A connector form stores the tunnel as ``http://bore.pub:20988`` in host
    and the driver default ``443`` in port. Passing that string as the Redis
    host never dials the tunnel.
    """
    from urllib.parse import urlparse

    text = (host or "").strip()
    fallback = int(port or 6379)
    if "://" in text:
        from connectors.aws_common import normalize_service_endpoint

        normalized = normalize_service_endpoint(text, port=port)
        parsed = urlparse(normalized)
        return parsed.hostname or "localhost", int(parsed.port or fallback)
    if text.count(":") == 1:
        name, _, raw_port = text.partition(":")
        if raw_port.isdigit():
            return name or "localhost", int(raw_port)
    return text or "localhost", fallback


# A TLS handshake against a plaintext server never completes. redis-py 8
# retries a timed-out connect ten times with backoff, so one PING held a
# staging call for ~90 s (MX2-09). Connect is bounded and retried once.
REDIS_CONNECT_TIMEOUT_SEC = 5.0
REDIS_CONNECT_RETRIES = 1


def _redis_client(cfg: dict[str, Any], *, socket_timeout: float = 30):
    import redis
    from redis.backoff import NoBackoff
    from redis.retry import Retry

    from services.egress_guard import assert_cfg_dial_allowed

    assert_cfg_dial_allowed(cfg, db_type="redis", point="redis_client")
    bounded = {
        "socket_timeout": socket_timeout,
        "socket_connect_timeout": min(REDIS_CONNECT_TIMEOUT_SEC, float(socket_timeout)),
        "retry": Retry(NoBackoff(), REDIS_CONNECT_RETRIES),
    }

    if cfg.get("connection_string"):
        from connectors.url_authority import parse_url_authority, rebuild_url

        raw = str(cfg["connection_string"]).strip()
        parsed = parse_url_authority(raw)
        if parsed.host and (cfg.get("username") or cfg.get("password")):
            raw = rebuild_url(
                parsed,
                user=str(cfg.get("username") or parsed.user),
                password=str(cfg.get("password") or parsed.password),
            )
        return redis.from_url(raw, **bounded)
    host, port = redis_dial_endpoint(
        str(cfg.get("host") or ""),
        int(cfg.get("port") or 6379),
    )
    return redis.Redis(
        host=host,
        port=port,
        db=int(cfg.get("database") or 0) if str(cfg.get("database") or "0").isdigit() else 0,
        username=cfg.get("username") or None,
        password=cfg.get("password") or None,
        ssl=bool(cfg.get("ssl")),
        **bounded,
    )


def redis_zset_score_carrier(score: Any) -> float:
    """Bind a Redis zset score through the write-path float carrier.

    Redis scores are IEEE doubles. ``float(text)`` invented Auto ``1.234``
    and collapsed ``2**53+1``. Native Python floats pass through (already
    IEEE). Locale money the write path stores still binds.
    """
    from connectors.sql_bind import coerce_float_wire

    try:
        bound = coerce_float_wire(score, ddl_type="FLOAT")
    except (ValueError, TypeError) as exc:
        raise ValueError(
            f"Redis zset score cannot bind {score!r} — refuse invent"
        ) from exc
    if not isinstance(bound, float):
        raise ValueError(
            f"Redis zset score cannot bind {score!r} — refuse invent"
        )
    return bound


def redis_json_row(raw: Any) -> dict[str, Any]:
    """One Redis value as a sample / Gate-8 row.

    JSON objects keep ``json_loads_exact`` numbers. Invalid or non-object
    values stay under ``value`` — never invent an empty object.
    """
    parsed = load_redis_json_doc(raw)
    if isinstance(parsed, dict):
        return parsed
    if isinstance(raw, (bytes, bytearray)):
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError:
            text = _decode(raw)
    else:
        text = "" if raw is None else str(raw)
    if parsed is None:
        return {"value": text}
    return {"value": parsed}


def load_redis_json_doc(raw: Any) -> Any:
    """Parse a Redis JSON document. Numbers match ``json_loads_exact``.

    Invalid UTF-8, non-JSON, or non-text payloads return ``None`` — callers
    must not invent an empty object.
    """
    try:
        if isinstance(raw, (bytes, bytearray)):
            raw = raw.decode("utf-8")
        if not isinstance(raw, str):
            return None
        # keep_literals so ``1000.00`` is not demoted to float 1000.0 before
        # the scale is classified (BR-06).
        return json_loads_exact(raw, keep_literals=True)
    except (TypeError, ValueError, UnicodeDecodeError, json.JSONDecodeError):
        return None


def _decode(value: Any) -> str:
    """Decode Redis bytes — binary payloads become a typed base64 envelope."""
    from services.value_serializer import json_default

    if value is None:
        return ""
    if isinstance(value, bytes):
        try:
            text = value.decode("utf-8")
            # Round-trip check — non-UTF8 or replacement means binary.
            if text.encode("utf-8") == value and "\ufffd" not in text:
                return text
        except UnicodeDecodeError:
            pass
        import base64

        return json.dumps(
            {"_df_redis_binary": True, "encoding": "base64", "data": base64.b64encode(value).decode("ascii")},
            default=json_default,
        )
    if isinstance(value, str):
        return value
    return json.dumps(value, default=json_default)


# Cap large Redis collections — overflow fails closed (never silent truncate).
_REDIS_COLLECTION_CAP = 10_000


#: Fields the reader adds around every key. They describe the key, not the
#: stored document, so nothing a write maps is ever expected to fill them.
REDIS_ENVELOPE_COLUMNS: tuple[str, ...] = ("redis_key", "redis_value", "redis_type")


#: Connector option ``key_format``. ``raw``: the key is ``prefix:<id text>``
#: (Redis keys are binary safe, nothing is escaped). ``legacy``: the id is
#: sanitized like a SQL identifier (``1`` -> ``col_1``, ``ann@acme.com`` and
#: ``ann.acme@com`` -> ``ann_acme_com``, cut at 63 characters) — kept for
#: connectors saved before the option existed so their keys do not move; the
#: writer refuses the collisions it causes. New Redis connectors save ``raw``.
REDIS_KEY_FORMATS = ("raw", "legacy")


def redis_key_format(cfg: Any, dest_extra: Any = None) -> str:
    """The connector's key layout; anything but ``raw`` is ``legacy``."""
    cfg = cfg if isinstance(cfg, dict) else {}
    nested = cfg.get("extra") if isinstance(cfg.get("extra"), dict) else {}
    dest = dest_extra if isinstance(dest_extra, dict) else {}
    raw = cfg.get("key_format") or nested.get("key_format") or dest.get("key_format") or ""
    return "raw" if str(raw).strip().lower() == "raw" else "legacy"


def redis_key_for(prefix: str, identity: Any, key_format: str = "legacy") -> str:
    """Canonical ``prefix:identity`` key layout shared by write and read-back.

    Under ``legacy`` the identity is sanitized, so a row keyed ``1`` is stored at
    ``prefix:col_1`` rather than ``prefix:1``; under ``raw`` it is the id text.
    Gate-8 has to rebuild the exact same key to re-read a batch, and a second
    copy of this rule would silently stop matching the moment either side
    changed.
    """
    from connectors.sql_identifiers import sanitize_identifier
    from services.value_serializer import present_cell_text

    text = present_cell_text(identity) or ""
    if key_format == "raw":
        return f"{prefix}:{text}"
    return f"{prefix}:{sanitize_identifier(text, preserve_case=True)}"


_DB_INDEX_RE = re.compile(r"^db\d+$", re.I)


def resolve_key_pattern(name: str | None) -> str:
    """Turn a configured keyspace name into a SCAN MATCH pattern.

    A Redis "table" is a key prefix, and the keys under it are
    ``prefix:something`` — so scanning for the bare prefix matches only a key of
    exactly that name, which is almost never what exists. Callers that skipped
    this saw an empty keyspace and concluded the destination had no fields.

    ``db0`` / ``db12`` is the INFO keyspace label, not a key prefix. Scanning
    ``db0:*`` reads nothing while the hashes in that database sit under other
    names. That label means the whole selected database.
    """
    pattern = (name or "").strip() or "*"
    if _DB_INDEX_RE.match(pattern):
        return "*"
    if pattern != "*" and "*" not in pattern and "?" not in pattern:
        return f"{pattern}:*"
    return pattern


def keys_for_prefix(keys: list[str], prefix: str) -> list[str]:
    """Keys this destination owns. Other prefixes in the same database are not rows.

    SCAN MATCH is a hint the server may not apply the way a caller assumes.
    A count of every key in db0 reported pre-existing hashes as rows of an
    empty prefix. The writer's address is ``prefix:identity``; nothing else counts.
    """
    head = f"{(prefix or '').strip()}:"
    if head == ":":
        return []
    return [key for key in keys if key.startswith(head)]


def redis_prefix_inventory(client: Any, *, limit: int = 2000, max_prefixes: int = 100) -> list[str]:
    """Distinct key prefixes in this database, in scan order.

    INFO keyspace only names ``db0``. Operators then sampled ``db0`` and read
    zero rows. The objects they can open are the prefixes the keys actually use.
    A key with no colon is its own object name.
    """
    prefixes: list[str] = []
    seen: set[str] = set()
    cursor = 0
    scanned = 0
    cap = max(int(limit or 0), 1)
    while scanned < cap and len(prefixes) < max_prefixes:
        cursor, batch = client.scan(cursor=cursor, count=min(500, cap))
        for raw in batch:
            key = raw.decode() if isinstance(raw, bytes) else str(raw)
            scanned += 1
            prefix = key.split(":", 1)[0] if ":" in key else key
            if prefix and prefix not in seen:
                seen.add(prefix)
                prefixes.append(prefix)
            if scanned >= cap or len(prefixes) >= max_prefixes:
                break
        if cursor == 0:
            break
    return prefixes


def scan_all_keys(client: Any, pattern: str, *, page: int = 1000) -> list[str]:
    """Every key matching ``pattern`` — one full SCAN, deduped.

    Redis SCAN gives no cardinality and may repeat a key across pages, so the
    only honest population figure is the deduped walk. One owner for it: the
    reader's page total, introspection's row estimate and reconcile's key list
    must agree or an operator sees three different Redis row counts.
    """
    keys: list[str] = []
    seen: set[str] = set()
    cursor = 0
    while True:
        cursor, batch = client.scan(cursor=cursor, match=pattern or "*", count=page)
        for raw in batch:
            key = raw.decode() if isinstance(raw, bytes) else str(raw)
            if key not in seen:
                seen.add(key)
                keys.append(key)
        if cursor == 0:
            return keys


_REDIS_SIZE_CMD = {"list": "llen", "zset": "zcard", "stream": "xlen"}
_REDIS_WHOLE_CMD = {"hash": "hgetall", "set": "smembers"}
_REDIS_CAP_NOUN = {"list": "elements", "set": "members", "zset": "members", "stream": "entries"}


def _run_redis_commands(client: Any, specs: list[tuple[str, tuple, dict]]) -> list[Any]:
    """Run commands in one round trip on a real client; one by one otherwise.

    D244: a per-key TYPE + value read cost two round trips per key, so 30 hashes
    over a ~300 ms tunnel spent ~70 s of a 45 s preflight budget.
    """
    if not specs:
        return []
    import redis

    if isinstance(client, redis.Redis):
        pipe = client.pipeline(transaction=False)
        for cmd, args, kwargs in specs:
            getattr(pipe, cmd)(*args, **kwargs)
        return list(pipe.execute())
    return [getattr(client, cmd)(*args, **kwargs) for cmd, args, kwargs in specs]


def _refuse_over_cap(key: str, ktype: str, size: int) -> None:
    if size > _REDIS_COLLECTION_CAP:
        raise RuntimeError(
            f"Redis {ktype} {key!r} has {size} {_REDIS_CAP_NOUN[ktype]} exceeding "
            f"{_REDIS_COLLECTION_CAP} cap; refuse silent truncation"
        )


def _range_spec(key: str, ktype: str) -> tuple[str, tuple, dict]:
    if ktype == "list":
        return "lrange", (key, 0, _REDIS_COLLECTION_CAP - 1), {}
    if ktype == "zset":
        return "zrange", (key, 0, _REDIS_COLLECTION_CAP - 1), {"withscores": True}
    return "xrange", (key,), {"count": _REDIS_COLLECTION_CAP}


def _format_redis_value(ktype: str, raw: Any) -> str:
    if ktype == "hash":
        return json.dumps(
            {(_decode(f)): _decode(v) for f, v in (raw or {}).items()},
            default=json_default,
        )
    if ktype in {"list", "set"}:
        return json.dumps([_decode(v) for v in raw or []], default=json_default)
    if ktype == "zset":
        vals = [[_decode(m), redis_zset_score_carrier(sc)] for m, sc in raw or []]
        return json.dumps(vals, default=json_default)
    if ktype == "stream":
        vals = [
            {"id": _decode(eid), "fields": {(_decode(f)): _decode(v) for f, v in fields.items()}}
            for eid, fields in raw or []
        ]
        return json.dumps(vals, default=json_default)
    # string / unknown — GET (or empty on miss).
    return _decode(raw)


def _read_redis_values(client: Any, typed_keys: list[tuple[str, str]]) -> list[str]:
    """Typed values for many keys in at most two round trips; refuse truncation."""
    first = _run_redis_commands(
        client,
        [
            (_REDIS_SIZE_CMD.get(t) or _REDIS_WHOLE_CMD.get(t) or "get", (k,), {})
            for k, t in typed_keys
        ],
    )
    ranged: list[int] = []
    for i, ((key, ktype), raw) in enumerate(zip(typed_keys, first)):
        if ktype in _REDIS_SIZE_CMD:
            _refuse_over_cap(key, ktype, int(raw or 0))
            ranged.append(i)
        elif ktype == "set":
            first[i] = list(raw or [])
            _refuse_over_cap(key, ktype, len(first[i]))
    for i, raw in zip(
        ranged,
        _run_redis_commands(client, [_range_spec(*typed_keys[i]) for i in ranged]),
    ):
        first[i] = raw
    return [_format_redis_value(t, raw) for (_k, t), raw in zip(typed_keys, first)]


def _read_redis_value(client: Any, key: str, ktype: str) -> str:
    """Typed Redis value read — never WRONGTYPE on set/zset/stream; refuse truncation."""
    return _read_redis_values(client, [(key, ktype)])[0]


def _read_redis_rows(client: Any, keys: list[str]) -> list[list[str]]:
    types = [_decode(t) for t in _run_redis_commands(client, [("type", (k,), {}) for k in keys])]
    values = _read_redis_values(client, list(zip(keys, types)))
    return [[k, v, t] for k, v, t in zip(keys, values, types)]


def read_keys_batch(
    *,
    cfg: dict[str, Any],
    pattern: str = "*",
    offset: int = 0,
    limit: int = 500,
    known_total_rows: int | None = None,
    scan_state: RedisScanState | None = None,
) -> tuple[ReadBatch, RedisScanState]:
    del offset
    from connectors.header_union import union_attribute_keys

    state = RedisScanState.from_any(scan_state)
    first_page = not state.keys_seen and not state.cursor and not state.pending_keys
    client = _redis_client(cfg)
    try:
        identity_headers = list(REDIS_ENVELOPE_COLUMNS)
        rows: list[list[str]] = []

        while len(rows) < limit and not state.exhausted:
            # Drain buffered keys before issuing another SCAN.
            take: list[str] = []
            while state.pending_keys and len(rows) + len(take) < limit:
                key = state.pending_keys.pop(0)
                if key in state.emitted_keys:
                    continue
                state.emitted_keys.add(key)
                state.keys_seen += 1
                take.append(key)
            rows.extend(_read_redis_rows(client, take))

            if len(rows) >= limit:
                break
            if state.scan_complete:
                state.exhausted = True
                break

            state.cursor, batch = client.scan(
                cursor=state.cursor,
                match=pattern or "*",
                count=max(limit, 100),
            )
            for raw_key in batch:
                key = raw_key.decode() if isinstance(raw_key, bytes) else str(raw_key)
                if key not in state.emitted_keys and key not in state.pending_keys:
                    state.pending_keys.append(key)
            if state.cursor == 0:
                state.scan_complete = True

        # If every stored value is a JSON object, flatten keys BUT keep redis_key /
        # redis_type so upsert identity is never silently dropped.
        object_values: list[dict] = []
        for row in rows:
            parsed = load_redis_json_doc(row[1])
            if not isinstance(parsed, dict):
                object_values = []
                break
            object_values.append(parsed)

        if object_values and len(object_values) == len(rows):
            fieldnames: list[str] = []
            seen: set[str] = set()
            for obj in object_values:
                for key in obj.keys():
                    if key in {"redis_key", "redis_type", "redis_value"}:
                        continue
                    if key not in seen:
                        seen.add(key)
                        fieldnames.append(key)
            headers = union_attribute_keys(["redis_key", "redis_type"], fieldnames)
            flat_rows: list[list[str]] = []
            from services.value_serializer import (
                DF_MISSING_SENTINEL,
                SQL_NULL_SENTINEL,
                cell_to_string,
            )

            for row, obj in zip(rows, object_values):
                cells: list[str] = [row[0], row[2]]
                for field in fieldnames:
                    if field not in obj:
                        cells.append(DF_MISSING_SENTINEL)
                    elif obj[field] is None:
                        cells.append(SQL_NULL_SENTINEL)
                    else:
                        cells.append(
                            cell_to_string(obj[field], preserve_sql_null=True)
                        )
                flat_rows.append(cells)
            rows = flat_rows
        else:
            headers = identity_headers

        # ``keys_seen`` is how far this scan has walked, not how many keys exist.
        # Reported as the total it told the stream engine "source drained" at the
        # end of the first page: a 100k-key namespace landed 20k rows and the run
        # still reported success. The population is counted once, on the first
        # page, and carried by the caller as ``known_total_rows`` after that.
        if known_total_rows is not None:
            total = known_total_rows
        elif first_page:
            total = len(scan_all_keys(client, pattern or "*"))
        else:
            total = None
        # Flattened JSON numbers are ``cell_to_string`` text. Stamp sampled
        # native_types so endpoint introspect cannot pose the string placeholder
        # as a Redis declaration (that overlay made Execute invent TEXT while
        # Validate hashed NUMERIC/BIGINT).
        meta: dict[str, Any] = {}
        if headers and rows:
            try:
                from services.dest_schema_authority import CARRIER_SAMPLED
                from services.object_store_introspect import (
                    profile_schemaless_source_schema,
                )

                types = profile_schemaless_source_schema(
                    headers, rows, source_format="redis"
                )
                # JSON numbers are still typed on ``object_values``. Their
                # cell text infers a fixed decimal and then quarantines the
                # expansion (DW-D451).
                from services.type_lattice import (
                    apply_document_number_carriers,
                    document_field_carriers,
                    document_field_notes,
                )

                types = apply_document_number_carriers(
                    types, document_field_carriers(object_values)
                )
                notes = document_field_notes(object_values)
                if types:
                    meta = {
                        "native_types": types,
                        "document_number_carriers": True,
                        "native_types_authority": {
                            name: CARRIER_SAMPLED for name in types
                        },
                    }
                    if notes:
                        meta["numeric_type_notes"] = notes
            except Exception:
                meta = {}
        return ReadBatch(
            headers=headers,
            rows=rows,
            offset=state.keys_seen,
            total_rows=total,
            meta=meta or None,
        ), state
    finally:
        client.close()
