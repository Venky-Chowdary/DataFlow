"""Shared SQL bind normalization — Mongo/quarantine wire → driver-safe values.

MySQL, Postgres, and generic_sql writers must share one algorithm for:
- boolean string wire (``cell_to_string`` → ``"true"``/``"false"``)
- JSON empty / scalar / nested bind (MySQL 3140 class, JSONB dict bind)

Callers choose representation via ``bool_as_int`` / ``json_as_text``.
"""

from __future__ import annotations

import base64
import json
import math
import re
import sys
from typing import Any

# Bind normalize runs once per cell — a 10M-row load resolves these names ~60M
# times, and a function-local import pays a module lookup and a failed
# ``__path__`` attribute hook on each one. Neither module imports connectors,
# so there is no cycle to avoid here.
from connectors.sql_bind_route import BindRoute, bind_route
from connectors.sql_temporal import coerce_sql_temporal
from services.value_serializer import absent_sql_bind as _absent_sql_bind
from services.value_serializer import unescape_wire_text
from services import cell_fastpath as _cell_fastpath

# Canonical boolean wire only — SSOT with type_system / transform_engine.
# Informal yes/on/y/no/n invents truth; quarantine or operator transform owns those.
_TRUE_TOKENS = frozenset({"true", "t", "1"})
_FALSE_TOKENS = frozenset({"false", "f", "0"})


def _refuse_empty_specialty(text: str, label: str) -> str:
    """Fail-closed empty wire for typed specialty DDL (never invent SQL NULL).

    Explicit ``None`` / DF_MISSING stay caller-owned. Empty ``\"\"`` on upsert
    would wipe a present destination cell — quarantine or remap instead.
    """
    if not text:
        raise ValueError(
            f"empty string cannot coerce to {label} — "
            "refuse silent NULL invent (quarantine or remap upstream)"
        )
    return text


def coerce_inet_wire(value: Any) -> Any:
    """Normalize PostgreSQL ``INET`` wire (host or host/prefix).

    Prefer ``ipaddress`` objects for psycopg adaptation; validate strings
    fail-closed (Postgres network types — never invent from ints/floats).
    """
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    from ipaddress import (
        IPv4Address,
        IPv4Interface,
        IPv6Address,
        IPv6Interface,
        ip_address,
        ip_interface,
    )

    if isinstance(value, (IPv4Address, IPv4Interface, IPv6Address, IPv6Interface)):
        return value
    if isinstance(value, (bool, int, float, list, dict, bytes, bytearray, memoryview)):
        raise ValueError(
            f"inet wire cannot bind {type(value).__name__} — refuse invent into INET"
        )
    text = str(value).strip()
    if not text:
        raise ValueError(
            "empty string cannot coerce to INET — "
            "refuse silent NULL invent (quarantine or remap upstream)"
        )
    try:
        if "/" in text:
            return ip_interface(text)
        return ip_address(text)
    except ValueError as exc:
        raise ValueError(
            "inet wire is not a valid IPv4/IPv6 address — refuse invent into INET"
        ) from exc


def coerce_cidr_wire(value: Any) -> Any:
    """Normalize PostgreSQL ``CIDR`` wire (network only).

    Host bits outside the prefix must not silently pass — ``ip_network`` with
    ``strict=True`` matches Postgres CIDR input checking.
    """
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    from ipaddress import IPv4Network, IPv6Network, ip_network

    if isinstance(value, (IPv4Network, IPv6Network)):
        return value
    if isinstance(value, (bool, int, float, list, dict, bytes, bytearray, memoryview)):
        raise ValueError(
            f"cidr wire cannot bind {type(value).__name__} — refuse invent into CIDR"
        )
    text = str(value).strip()
    if not text:
        raise ValueError(
            "empty string cannot coerce to CIDR — "
            "refuse silent NULL invent (quarantine or remap upstream)"
        )
    try:
        return ip_network(text, strict=True)
    except ValueError as exc:
        raise ValueError(
            "cidr wire is not a valid network — refuse invent into CIDR"
        ) from exc


_MAC_RE = re.compile(
    r"^(?:"
    r"(?:[0-9A-Fa-f]{2}([-:]))(?:[0-9A-Fa-f]{2}\1){4}[0-9A-Fa-f]{2}"  # aa:bb:… or aa-bb-…
    r"|"
    r"(?:[0-9A-Fa-f]{4}\.){2}[0-9A-Fa-f]{4}"  # aabb.ccdd.eeff
    r"|"
    r"[0-9A-Fa-f]{12}"  # aabbccddeeff
    r"|"
    r"(?:[0-9A-Fa-f]{2}([-:]))(?:[0-9A-Fa-f]{2}\1){6}[0-9A-Fa-f]{2}"  # macaddr8
    r"|"
    r"[0-9A-Fa-f]{16}"  # 8-byte hex
    r")$"
)


def coerce_macaddr_wire(value: Any, *, eui64: bool = False) -> Any:
    """Normalize PostgreSQL ``MACADDR`` / ``MACADDR8`` wire fail-closed."""
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    if isinstance(value, (bool, int, float, list, dict)):
        raise ValueError(
            f"macaddr wire cannot bind {type(value).__name__} — refuse invent"
        )
    if isinstance(value, (bytes, bytearray, memoryview)):
        raw = bytes(value)
        need = 8 if eui64 else 6
        if len(raw) not in {6, 8} and len(raw) != need:
            raise ValueError("macaddr wire bytes length invalid — refuse invent")
        return ":".join(f"{b:02x}" for b in raw)
    text = str(value).strip()
    text = _refuse_empty_specialty(text, 'MACADDR')
    if not _MAC_RE.match(text):
        raise ValueError(
            "macaddr wire is not a valid MAC address — refuse invent into MACADDR"
        )
    return text


def coerce_hstore_wire(value: Any) -> Any:
    """Normalize PostgreSQL ``HSTORE`` wire (Fivetran extension-type class).

    Accepts ``dict`` (→ compact JSON object for document sinks / psycopg) or the
    classic ``"k"=>"v"`` text form. Refuse invent from scalars/lists that are not
    key/value pair records.
    """
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    from services.value_serializer import json_default

    if isinstance(value, dict):
        # Stringify keys; null values stay JSON null (hstore NULL).
        normalized = {str(k): v for k, v in value.items()}
        return json.dumps(
            normalized, ensure_ascii=False, separators=(",", ":"), default=json_default
        )
    if isinstance(value, list):
        if value and all(
            isinstance(item, dict) and set(item.keys()) >= {"key", "value"}
            for item in value
        ):
            as_obj = {str(item["key"]): item["value"] for item in value}
            return json.dumps(
                as_obj, ensure_ascii=False, separators=(",", ":"), default=json_default
            )
        raise ValueError(
            "hstore wire cannot bind arbitrary array — refuse invent into HSTORE"
        )
    if isinstance(value, (bool, int, float, bytes, bytearray, memoryview)):
        raise ValueError(
            f"hstore wire cannot bind {type(value).__name__} — refuse invent into HSTORE"
        )
    text = str(value).strip()
    text = _refuse_empty_specialty(text, 'HSTORE')
    # Already JSON object?
    if text.startswith("{") and text.endswith("}"):
        try:
            parsed = json.loads(text)
        except Exception as exc:
            raise ValueError(
                "hstore wire JSON parse failed — refuse invent into HSTORE"
            ) from exc
        if not isinstance(parsed, dict):
            raise ValueError(
                "hstore wire JSON must be an object — refuse invent into HSTORE"
            )
        return text
    # Classic hstore literal: "k"=>"v", "k2"=>NULL
    if "=>" not in text:
        raise ValueError(
            "hstore wire is not JSON object or hstore literal — refuse invent"
        )
    out: dict[str, Any] = {}
    # Split on "," that are outside quotes — simplified tokenizer.
    parts: list[str] = []
    buf: list[str] = []
    in_q = False
    i = 0
    while i < len(text):
        ch = text[i]
        if ch == '"' and (i == 0 or text[i - 1] != "\\"):
            in_q = not in_q
            buf.append(ch)
        elif ch == "," and not in_q:
            parts.append("".join(buf).strip())
            buf = []
        else:
            buf.append(ch)
        i += 1
    if buf:
        parts.append("".join(buf).strip())
    pair_re = re.compile(
        r'^"((?:\\.|[^"\\])*)"\s*=>\s*(NULL|"((?:\\.|[^"\\])*)")$',
        re.IGNORECASE,
    )
    for part in parts:
        if not part:
            continue
        m = pair_re.match(part)
        if not m:
            raise ValueError(
                f"hstore literal pair invalid: {part!r} — refuse invent into HSTORE"
            )
        key = m.group(1).replace('\\"', '"').replace("\\\\", "\\")
        if m.group(2).upper() == "NULL":
            out[key] = None
        else:
            out[key] = m.group(3).replace('\\"', '"').replace("\\\\", "\\")
    return json.dumps(out, ensure_ascii=False, separators=(",", ":"))


def _is_range_literal(text: str) -> bool:
    """True for Postgres range input forms (empty / [lo,hi) family)."""
    s = text.strip()
    if not s:
        return False
    if s.lower() == "empty":
        return True
    if len(s) < 3 or s[0] not in "[(" or s[-1] not in "])":
        return False
    # Find the comma that separates bounds (respect quoted segments).
    in_q = False
    for i, ch in enumerate(s[1:-1], start=1):
        if ch == '"' and s[i - 1] != "\\":
            in_q = not in_q
        elif ch == "," and not in_q:
            return True
    return False


def _is_multirange_literal(text: str) -> bool:
    s = text.strip()
    if not (s.startswith("{") and s.endswith("}")):
        return False
    body = s[1:-1].strip()
    if not body:
        return True
    # Split top-level commas between range literals.
    parts: list[str] = []
    buf: list[str] = []
    depth = 0
    in_q = False
    for i, ch in enumerate(body):
        if ch == '"' and (i == 0 or body[i - 1] != "\\"):
            in_q = not in_q
            buf.append(ch)
            continue
        if not in_q:
            if ch in "[(":
                depth += 1
            elif ch in "])":
                depth = max(0, depth - 1)
            elif ch == "," and depth == 0:
                parts.append("".join(buf).strip())
                buf = []
                continue
        buf.append(ch)
    if buf:
        parts.append("".join(buf).strip())
    return all(_is_range_literal(p) for p in parts if p)


def coerce_range_wire(value: Any, *, multi: bool = False) -> Any:
    """Normalize PostgreSQL range / multirange wire (Postgres 8.17 class).

    Accepts canonical literals (``[1,10)``, ``empty``, ``{[1,2),[5,6)}``) or a
    dict ``{lower, upper, bounds}``. Refuse invent from bare scalars.
    """
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    if isinstance(value, (bool, int, float)):
        raise ValueError(
            f"range wire cannot bind {type(value).__name__} — refuse invent into RANGE"
        )
    if isinstance(value, dict):
        lower = value.get("lower", value.get("start"))
        upper = value.get("upper", value.get("end"))
        bounds = str(value.get("bounds") or "[)").strip()
        if bounds not in {"[]", "[)", "(]", "()"}:
            raise ValueError(
                f"range bounds {bounds!r} invalid — refuse invent into RANGE"
            )
        lo = "" if lower is None else str(lower)
        hi = "" if upper is None else str(upper)

        def _q(bound: str) -> str:
            if bound == "":
                return ""
            if any(c in bound for c in '[],()"\\'):
                return '"' + bound.replace("\\", "\\\\").replace('"', '\\"') + '"'
            return bound

        literal = f"{bounds[0]}{_q(lo)},{_q(hi)}{bounds[1]}"
        if multi:
            return "{" + literal + "}"
        return literal
    if isinstance(value, list):
        if multi:
            parts = [coerce_range_wire(item, multi=False) for item in value]
            return "{" + ",".join(str(p) for p in parts) + "}"
        raise ValueError(
            "range wire cannot bind list — use multirange or refuse invent"
        )
    text = str(value).strip()
    text = _refuse_empty_specialty(text, 'RANGE')
    if multi:
        if not _is_multirange_literal(text):
            raise ValueError(
                "multirange wire literal invalid — refuse invent into MULTIRANGE"
            )
        return text
    if not _is_range_literal(text):
        raise ValueError("range wire literal invalid — refuse invent into RANGE")
    return text


def coerce_jsonpath_wire(value: Any) -> str | None:
    """Normalize PostgreSQL ``jsonpath`` wire — path expression text.

    Refuse invent from bool/number/object (jsonpath is not JSON document invent).
    """
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    if isinstance(value, (bool, int, float, dict, list)):
        raise ValueError(
            f"jsonpath wire cannot bind {type(value).__name__} — refuse invent into JSONPATH"
        )
    text = str(value).strip()
    text = _refuse_empty_specialty(text, 'JSONPATH')
    return text


def coerce_xml_wire(value: Any) -> Any:
    """Normalize PostgreSQL / Oracle ``XML`` wire — well-formed document/content.

    Postgres accepts documents and content fragments (xmloption). Refuse invent
    from dict/list/scalars (Fivetran/HVR class: XML is not opaque VARCHAR invent).
    """
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    if isinstance(value, (bytes, bytearray, memoryview)):
        try:
            text = bytes(value).decode("utf-8")
        except Exception as exc:
            raise ValueError(
                "xml wire bytes are not UTF-8 — refuse invent into XML"
            ) from exc
        return coerce_xml_wire(text)
    if isinstance(value, (dict, list)):
        raise ValueError(
            "xml wire cannot bind object/array — refuse invent into XML "
            "(serialize to well-formed XML first)"
        )
    if isinstance(value, (bool, int, float)):
        raise ValueError(
            f"xml wire cannot bind {type(value).__name__} — refuse invent into XML"
        )
    text = str(value).strip()
    text = _refuse_empty_specialty(text, 'XML')
    if not (text.startswith("<") and ">" in text):
        raise ValueError(
            "xml wire is not well-formed markup — refuse invent into XML"
        )
    try:
        from defusedxml import ElementTree as ET
    except ImportError:  # pragma: no cover - venv missing the requirements pin
        import xml.etree.ElementTree as ET  # nosec B405 — well-formedness only
    try:
        ET.fromstring(text)  # nosec B314 — defusedxml when installed
    except ET.ParseError:
        try:
            # Content fragment (multiple top-level nodes) — PG xmloption=content.
            ET.fromstring(  # nosec B314
                f"<df_xml_root>{text}</df_xml_root>"
            )
        except Exception as exc:
            raise ValueError(
                "xml wire failed parse — refuse invent into XML"
            ) from exc
    return text


def coerce_citext_wire(value: Any) -> Any:
    """Normalize PostgreSQL ``CITEXT`` — case-insensitive text carrier.

    Store the original casing (Postgres citext compares case-insensitively but
    preserves input). Refuse invent from bytes/objects.
    """
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    if isinstance(value, (bytes, bytearray, memoryview, dict, list, bool)):
        raise ValueError(
            f"citext wire cannot bind {type(value).__name__} — refuse invent into CITEXT"
        )
    if isinstance(value, (int, float)):
        # Numeric → text is lossless for display but loses typed numeric meaning;
        # allow only via explicit string wire from transforms.
        raise ValueError(
            "citext wire cannot bind number — refuse invent into CITEXT"
        )
    text = str(value)
    # CITEXT stores '' — never invent NULL (VARCHAR-class carrier).
    return text


def coerce_ltree_wire(value: Any) -> Any:
    """Normalize PostgreSQL ``LTREE`` path (Fivetran extension-type class).

    Labels: ``A-Za-z0-9_-`` separated by ``.`` (C-locale subset — refuse invent
    of spaces/dots inside labels). SQL Server ``hierarchyid`` slash paths
    (``/1/2/3/``) are converted to ltree polarity (AWS DMS migration class).
    """
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    if isinstance(value, (bool, int, float, dict, list, bytes, bytearray, memoryview)):
        raise ValueError(
            f"ltree wire cannot bind {type(value).__name__} — refuse invent into LTREE"
        )
    text = str(value).strip()
    text = _refuse_empty_specialty(text, 'LTREE')
    if "/" in text:
        from services.type_system import hierarchyid_to_ltree_path

        text = hierarchyid_to_ltree_path(text)
        text = _refuse_empty_specialty(text, 'LTREE')
    labels = text.split(".")
    if not labels or any(not lab for lab in labels):
        raise ValueError("ltree path has empty label — refuse invent into LTREE")
    if len(labels) > 65535:
        raise ValueError("ltree path exceeds label limit — refuse invent into LTREE")
    label_re = re.compile(r"^[A-Za-z0-9_-]{1,1000}$")
    for lab in labels:
        if not label_re.match(lab):
            raise ValueError(
                f"ltree label {lab!r} invalid — refuse invent into LTREE"
            )
    return text


def coerce_hierarchyid_wire(value: Any, *, as_ltree: bool = False) -> Any:
    """Normalize SQL Server ``hierarchyid`` path wire (``/1/2/3/``).

    ``as_ltree=True`` emits PostgreSQL ltree polarity (dot labels). Invalid
    paths refuse invent — never silently stringify binary hierarchyids.
    """
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    from services.type_system import hierarchyid_to_ltree_path
    if isinstance(value, (bool, int, float, dict, list)):
        raise ValueError(
            f"hierarchyid cannot bind {type(value).__name__} — refuse invent"
        )
    if isinstance(value, (bytes, bytearray, memoryview)):
        raise ValueError(
            "hierarchyid binary wire unsupported — use ToString() path "
            "(/1/2/) — refuse invent"
        )
    text = str(value).strip()
    text = _refuse_empty_specialty(text, 'HIERARCHYID')
    if as_ltree:
        out = hierarchyid_to_ltree_path(text)
        return _refuse_empty_specialty(out, 'HIERARCHYID')
    # Canonical slash form for SQL Server HIERARCHYID / NVARCHAR sinks.
    if text == "/":
        return "/"
    if "/" in text:
        parts = [p for p in text.strip("/").split("/") if p]
        if not parts:
            return "/"
        for lab in parts:
            if not re.fullmatch(r"[A-Za-z0-9_]+", lab):
                raise ValueError(
                    f"hierarchyid label {lab!r} invalid — refuse invent"
                )
        return "/" + "/".join(parts) + "/"
    # Dot path → slash (reverse-ETL from LTREE).
    if re.fullmatch(r"[A-Za-z0-9_]+(?:\.[A-Za-z0-9_]+)*", text):
        return "/" + text.replace(".", "/") + "/"
    raise ValueError(
        f"hierarchyid path invalid — refuse invent: {text[:64]!r}"
    )


def coerce_tsvector_wire(value: Any) -> Any:
    """Normalize PostgreSQL ``TSVECTOR`` / ``TSQUERY`` text wire.

    Accept lexeme strings; refuse invent from objects/numbers (Airbyte string
    carrier for full-text types).
    """
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    if isinstance(value, (bool, int, float, dict, bytes, bytearray, memoryview)):
        raise ValueError(
            f"tsvector wire cannot bind {type(value).__name__} — refuse invent"
        )
    if isinstance(value, list):
        # Lexeme list → space-joined tsvector-ish text (operator may to_tsvector).
        parts = []
        for item in value:
            if not isinstance(item, str) or not item.strip():
                raise ValueError(
                    "tsvector list items must be non-empty strings — refuse invent"
                )
            parts.append(item.strip())
        return " ".join(parts)
    text = str(value).strip()
    return text  # empty tsvector is valid — never invent NULL


def geo_coord_carrier(value: Any) -> float:
    """One IEEE coordinate for POINT/BOX/CIRCLE/LINE/LSEG/PATH/POLYGON.

    Write-path decimal first. Locale money binds. Auto ``1,234`` refuses.
    Dest-canonical ``1.234`` stays identity. ``2**53+1`` refuses.
    Native bool is not a magnitude.
    """
    from decimal import Decimal, InvalidOperation

    from services.transform_engine import decimal_wire_value, float_carrier_or_refuse

    if isinstance(value, bool):
        raise ValueError("geo coord cannot bind bool — refuse invent")
    if isinstance(value, Decimal):
        try:
            return float_carrier_or_refuse(value)
        except ValueError as exc:
            raise ValueError(
                f"refuse invent geo coord from decimal {value!r}"
            ) from exc
    if isinstance(value, int):
        try:
            return float_carrier_or_refuse(Decimal(value))
        except ValueError as exc:
            raise ValueError(
                f"refuse invent geo coord from {value!r}"
            ) from exc
    if isinstance(value, float):
        if value != value or value in (float("inf"), float("-inf")):
            raise ValueError("geo coord cannot bind non-finite — refuse invent")
        return value
    text = str(value).strip()
    if not text:
        raise ValueError("geo coord empty — refuse invent")
    parsed: Decimal | None = None
    try:
        dest = Decimal(text)
        if dest.is_finite():
            parsed = dest
    except (InvalidOperation, ValueError, ArithmeticError):
        parsed = None
    if parsed is None:
        parsed = decimal_wire_value(text)
    if parsed is None or not parsed.is_finite():
        raise ValueError(f"refuse invent geo coord from {value!r}")
    try:
        return float_carrier_or_refuse(parsed)
    except ValueError as exc:
        raise ValueError(f"refuse invent geo coord from {value!r}") from exc


def coerce_point_wire(value: Any) -> Any:
    """Normalize PostgreSQL ``POINT`` wire (Fivetran JSON / PG literal class).

    Accepts ``(x,y)``, ``x,y``, or ``{"x":..,"y":..}``. Refuse invent from
    scalars/3-tuples.
    """
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    if isinstance(value, (bool, int, float, bytes, bytearray, memoryview)):
        raise ValueError(
            f"point wire cannot bind {type(value).__name__} — refuse invent into POINT"
        )
    if isinstance(value, dict):
        if "x" not in value or "y" not in value:
            raise ValueError(
                "point object requires x and y — refuse invent into POINT"
            )
        try:
            x = geo_coord_carrier(value["x"])
            y = geo_coord_carrier(value["y"])
        except (TypeError, ValueError) as exc:
            raise ValueError(
                "point x/y must be numeric — refuse invent into POINT"
            ) from exc
        return f"({x},{y})"
    if isinstance(value, (list, tuple)):
        if len(value) != 2:
            raise ValueError(
                "point sequence must have length 2 — refuse invent into POINT"
            )
        try:
            x = geo_coord_carrier(value[0])
            y = geo_coord_carrier(value[1])
        except (TypeError, ValueError) as exc:
            raise ValueError(
                "point sequence values must be numeric — refuse invent into POINT"
            ) from exc
        return f"({x},{y})"
    text = str(value).strip()
    text = _refuse_empty_specialty(text, 'POINT')
    m = re.match(
        r"^\(?\s*([+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?)\s*,\s*"
        r"([+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?)\s*\)?$",
        text,
    )
    if not m:
        raise ValueError(
            "point wire is not (x,y) literal — refuse invent into POINT"
        )
    try:
        geo_coord_carrier(m.group(1))
        geo_coord_carrier(m.group(2))
    except ValueError as exc:
        raise ValueError(
            "point wire is not (x,y) literal — refuse invent into POINT"
        ) from exc
    return f"({m.group(1)},{m.group(2)})"


def coerce_box_wire(value: Any) -> Any:
    """Normalize PostgreSQL ``BOX`` wire — two opposite corners.

    Accepts ``((x1,y1),(x2,y2))``, corner dicts, or a list of two points.
    """
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    if isinstance(value, (bool, int, float, bytes, bytearray, memoryview)):
        raise ValueError(
            f"box wire cannot bind {type(value).__name__} — refuse invent into BOX"
        )
    if isinstance(value, dict):
        # Fivetran-style or corner keys.
        if {"x1", "y1", "x2", "y2"} <= set(value.keys()):
            try:
                return (
                    f"(({geo_coord_carrier(value['x1'])},{geo_coord_carrier(value['y1'])}),"
                    f"({geo_coord_carrier(value['x2'])},{geo_coord_carrier(value['y2'])}))"
                )
            except (TypeError, ValueError) as exc:
                raise ValueError(
                    "box corners must be numeric — refuse invent into BOX"
                ) from exc
        raise ValueError(
            "box object requires x1,y1,x2,y2 — refuse invent into BOX"
        )
    if isinstance(value, (list, tuple)):
        if len(value) != 2:
            raise ValueError(
                "box sequence must be two points — refuse invent into BOX"
            )
        p1 = coerce_point_wire(value[0])
        p2 = coerce_point_wire(value[1])
        return f"({p1},{p2})"
    text = str(value).strip()
    text = _refuse_empty_specialty(text, 'BOX')
    # Extract four floats in order.
    nums = re.findall(
        r"[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?",
        text,
    )
    if len(nums) != 4:
        raise ValueError(
            "box wire must contain four coordinates — refuse invent into BOX"
        )
    try:
        for n in nums:
            geo_coord_carrier(n)
    except ValueError as exc:
        raise ValueError(
            "box corners must be numeric — refuse invent into BOX"
        ) from exc
    return f"(({nums[0]},{nums[1]}),({nums[2]},{nums[3]}))"


def coerce_circle_wire(value: Any) -> Any:
    """Normalize PostgreSQL ``CIRCLE`` wire — center + radius.

    Canonical output ``<(x,y),r>`` (Postgres default display form).
    """
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    if isinstance(value, (bool, int, float, bytes, bytearray, memoryview)):
        raise ValueError(
            f"circle wire cannot bind {type(value).__name__} — refuse invent into CIRCLE"
        )
    if isinstance(value, dict):
        center = value.get("center") or value.get("point")
        if center is None and "x" in value and "y" in value:
            center = {"x": value["x"], "y": value["y"]}
        if center is None or "r" not in value and "radius" not in value:
            raise ValueError(
                "circle object requires center/x,y and r/radius — refuse invent"
            )
        try:
            pt = coerce_point_wire(center)
            r = geo_coord_carrier(value.get("r", value.get("radius")))
        except (TypeError, ValueError) as exc:
            raise ValueError(
                "circle center/radius must be numeric — refuse invent into CIRCLE"
            ) from exc
        if r < 0:
            raise ValueError("circle radius cannot be negative — refuse invent")
        return f"<{pt},{r}>"
    if isinstance(value, (list, tuple)):
        if len(value) != 2:
            raise ValueError(
                "circle sequence must be [center, radius] — refuse invent"
            )
        pt = coerce_point_wire(value[0])
        try:
            r = geo_coord_carrier(value[1])
        except (TypeError, ValueError) as exc:
            raise ValueError(
                "circle radius must be numeric — refuse invent into CIRCLE"
            ) from exc
        if r < 0:
            raise ValueError("circle radius cannot be negative — refuse invent")
        return f"<{pt},{r}>"
    text = str(value).strip()
    text = _refuse_empty_specialty(text, 'CIRCLE')
    nums = re.findall(
        r"[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?",
        text,
    )
    if len(nums) != 3:
        raise ValueError(
            "circle wire must contain x,y,r — refuse invent into CIRCLE"
        )
    try:
        geo_coord_carrier(nums[0])
        geo_coord_carrier(nums[1])
        r = geo_coord_carrier(nums[2])
    except ValueError as exc:
        raise ValueError(
            "circle center/radius must be numeric — refuse invent into CIRCLE"
        ) from exc
    if r < 0:
        raise ValueError("circle radius cannot be negative — refuse invent")
    return f"<({nums[0]},{nums[1]}),{nums[2]}>"


def _extract_coord_pairs(text: str) -> list[tuple[str, str]]:
    """Pull ordered (x,y) numeric pairs from a geometric literal."""
    nums = re.findall(
        r"[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?",
        text,
    )
    if len(nums) < 2 or len(nums) % 2 != 0:
        return []
    try:
        for n in nums:
            geo_coord_carrier(n)
    except ValueError:
        return []
    return [(nums[i], nums[i + 1]) for i in range(0, len(nums), 2)]


def coerce_lseg_wire(value: Any) -> Any:
    """Normalize PostgreSQL ``LSEG`` — two endpoints ``[(x1,y1),(x2,y2)]``."""
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    if isinstance(value, (bool, int, float, bytes, bytearray, memoryview)):
        raise ValueError(
            f"lseg wire cannot bind {type(value).__name__} — refuse invent into LSEG"
        )
    if isinstance(value, dict):
        if {"x1", "y1", "x2", "y2"} <= set(value.keys()):
            try:
                return (
                    f"[({geo_coord_carrier(value['x1'])},{geo_coord_carrier(value['y1'])}),"
                    f"({geo_coord_carrier(value['x2'])},{geo_coord_carrier(value['y2'])})]"
                )
            except (TypeError, ValueError) as exc:
                raise ValueError(
                    "lseg endpoints must be numeric — refuse invent into LSEG"
                ) from exc
        raise ValueError("lseg object requires x1,y1,x2,y2 — refuse invent")
    if isinstance(value, (list, tuple)):
        if len(value) != 2:
            raise ValueError("lseg sequence must be two points — refuse invent")
        p1 = coerce_point_wire(value[0])
        p2 = coerce_point_wire(value[1])
        return f"[{p1},{p2}]"
    text = str(value).strip()
    text = _refuse_empty_specialty(text, 'LSEG')
    pairs = _extract_coord_pairs(text)
    if len(pairs) != 2:
        raise ValueError("lseg wire needs two points — refuse invent into LSEG")
    (x1, y1), (x2, y2) = pairs
    return f"[({x1},{y1}),({x2},{y2})]"


def coerce_line_wire(value: Any) -> Any:
    """Normalize PostgreSQL ``LINE`` — ``{A,B,C}`` or two distinct points."""
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    if isinstance(value, (bool, bytes, bytearray, memoryview)):
        raise ValueError(
            f"line wire cannot bind {type(value).__name__} — refuse invent into LINE"
        )
    if isinstance(value, dict):
        if {"a", "b", "c"} <= {k.lower() for k in value.keys()}:
            # Case-insensitive key pick.
            kv = {str(k).lower(): v for k, v in value.items()}
            try:
                a, b, c = (
                    geo_coord_carrier(kv["a"]),
                    geo_coord_carrier(kv["b"]),
                    geo_coord_carrier(kv["c"]),
                )
            except (TypeError, ValueError) as exc:
                raise ValueError(
                    "line a,b,c must be numeric — refuse invent into LINE"
                ) from exc
            if a == 0 and b == 0:
                raise ValueError("line A and B cannot both be zero — refuse invent")
            return f"{{{a},{b},{c}}}"
        if {"x1", "y1", "x2", "y2"} <= set(value.keys()):
            # Two-point LINE input — same canonical as text path below.
            lit = coerce_lseg_wire(value)  # [(x1,y1),(x2,y2)]
            return f"({lit[1:-1]})"
        raise ValueError("line object requires a,b,c or two points — refuse invent")
    if isinstance(value, (list, tuple)):
        if len(value) == 3:
            try:
                a, b, c = (
                    geo_coord_carrier(value[0]),
                    geo_coord_carrier(value[1]),
                    geo_coord_carrier(value[2]),
                )
            except (TypeError, ValueError) as exc:
                raise ValueError(
                    "line coefficients must be numeric — refuse invent into LINE"
                ) from exc
            if a == 0 and b == 0:
                raise ValueError("line A and B cannot both be zero — refuse invent")
            return f"{{{a},{b},{c}}}"
        if len(value) == 2:
            lit = coerce_lseg_wire(value)
            return f"({lit[1:-1]})"  # ((x1,y1),(x2,y2))
        raise ValueError("line sequence must be 2 points or 3 coeffs — refuse invent")
    text = str(value).strip()
    text = _refuse_empty_specialty(text, 'LINE')
    if text.startswith("{") and text.endswith("}"):
        nums = re.findall(
            r"[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?",
            text,
        )
        if len(nums) != 3:
            raise ValueError("line {A,B,C} needs three coeffs — refuse invent")
        a, b = geo_coord_carrier(nums[0]), geo_coord_carrier(nums[1])
        geo_coord_carrier(nums[2])
        if a == 0 and b == 0:
            raise ValueError("line A and B cannot both be zero — refuse invent")
        return f"{{{nums[0]},{nums[1]},{nums[2]}}}"
    pairs = _extract_coord_pairs(text)
    if len(pairs) != 2:
        raise ValueError("line wire needs two points or {{A,B,C}} — refuse invent")
    (x1, y1), (x2, y2) = pairs
    if x1 == x2 and y1 == y2:
        raise ValueError("line points must be distinct — refuse invent")
    return f"(({x1},{y1}),({x2},{y2}))"


def coerce_path_wire(value: Any, *, closed: bool | None = None) -> Any:
    """Normalize PostgreSQL ``PATH`` — open ``[…]`` or closed ``(…)`` point lists."""
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    if isinstance(value, (bool, int, float, bytes, bytearray, memoryview)):
        raise ValueError(
            f"path wire cannot bind {type(value).__name__} — refuse invent into PATH"
        )
    is_closed = closed
    points: list[str] = []
    if isinstance(value, dict):
        pts = value.get("points") or value.get("vertices")
        if not isinstance(pts, (list, tuple)) or len(pts) < 1:
            raise ValueError("path object requires points list — refuse invent")
        is_closed = bool(value.get("closed", True if closed is None else closed))
        points = [coerce_point_wire(p) for p in pts]
    elif isinstance(value, (list, tuple)):
        if len(value) < 1:
            raise ValueError("path needs at least one point — refuse invent")
        points = [coerce_point_wire(p) for p in value]
        is_closed = True if closed is None else closed
    else:
        text = str(value).strip()
        text = _refuse_empty_specialty(text, 'PATH')
        if is_closed is None:
            is_closed = not (text.startswith("[") and text.endswith("]"))
        pairs = _extract_coord_pairs(text)
        if len(pairs) < 1:
            raise ValueError("path wire has no points — refuse invent into PATH")
        points = [f"({x},{y})" for x, y in pairs]
    body = ",".join(points)
    return f"({body})" if is_closed else f"[{body}]"


def coerce_polygon_wire(value: Any) -> Any:
    """Normalize PostgreSQL ``POLYGON`` — closed vertex list ``((x,y),…)``."""
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    if isinstance(value, (bool, int, float, bytes, bytearray, memoryview)):
        raise ValueError(
            f"polygon wire cannot bind {type(value).__name__} — refuse invent into POLYGON"
        )
    if isinstance(value, dict):
        pts = value.get("points") or value.get("vertices")
        if not isinstance(pts, (list, tuple)) or len(pts) < 3:
            raise ValueError(
                "polygon requires ≥3 vertices — refuse invent into POLYGON"
            )
        points = [coerce_point_wire(p) for p in pts]
        return "(" + ",".join(points) + ")"
    if isinstance(value, (list, tuple)):
        if len(value) < 3:
            raise ValueError(
                "polygon requires ≥3 vertices — refuse invent into POLYGON"
            )
        points = [coerce_point_wire(p) for p in value]
        return "(" + ",".join(points) + ")"
    text = str(value).strip()
    text = _refuse_empty_specialty(text, 'POLYGON')
    pairs = _extract_coord_pairs(text)
    if len(pairs) < 3:
        raise ValueError(
            "polygon wire needs ≥3 vertices — refuse invent into POLYGON"
        )
    return "(" + ",".join(f"({x},{y})" for x, y in pairs) + ")"


def coerce_pg_lsn_wire(value: Any) -> str | None:
    """Normalize PostgreSQL ``pg_lsn`` to canonical ``%X/%08X`` (Debezium/WAL class).

    Accepts ``16/B374D848``, lower-case hex, and unsigned 64-bit integers
    (``(hi << 32) | lo``). Never invent an LSN from bool/float/garbage —
    CDC at-least-once guards depend on exact watermark fidelity.
    """
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    if isinstance(value, bool):
        raise ValueError("pg_lsn cannot bind bool — refuse invent")
    if isinstance(value, float):
        if not value.is_integer():
            raise ValueError("pg_lsn float must be integral — refuse invent")
        value = int(value)
    if isinstance(value, int):
        if value < 0 or value > 0xFFFFFFFFFFFFFFFF:
            raise ValueError("pg_lsn out of uint64 range — refuse invent")
        hi = (value >> 32) & 0xFFFFFFFF
        lo = value & 0xFFFFFFFF
        return f"{hi:X}/{lo:08X}"
    if isinstance(value, (bytes, bytearray, memoryview)):
        raise ValueError(
            f"pg_lsn cannot bind {type(value).__name__} — refuse invent"
        )
    text = str(value).strip()
    text = _refuse_empty_specialty(text, 'PG_LSN')
    if "/" not in text:
        # Decimal uint64 string (some CDC serializers).
        if text.isdigit():
            return coerce_pg_lsn_wire(int(text))
        raise ValueError("pg_lsn wire needs hi/lo hex — refuse invent")
    hi_s, _, lo_s = text.partition("/")
    hi_s, lo_s = hi_s.strip(), lo_s.strip()
    if (
        not hi_s
        or not lo_s
        or len(hi_s) > 8
        or len(lo_s) > 8
        or any(c not in "0123456789abcdefABCDEF" for c in hi_s + lo_s)
    ):
        raise ValueError("pg_lsn wire is not valid hex/hex — refuse invent")
    hi = int(hi_s, 16)
    lo = int(lo_s, 16)
    return f"{hi:X}/{lo:08X}"


def coerce_oid_wire(value: Any) -> int | None:
    """Normalize PostgreSQL ``oid`` to unsigned 32-bit int (system catalog class).

    Refuse invent from bool, fractional float, or out-of-range values.
    """
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    if isinstance(value, bool):
        raise ValueError("oid cannot bind bool — refuse invent")
    if isinstance(value, float):
        if not value.is_integer():
            raise ValueError("oid float must be integral — refuse invent")
        value = int(value)
    if isinstance(value, int):
        if value < 0 or value > 0xFFFFFFFF:
            raise ValueError("oid out of uint32 range — refuse invent")
        return value
    if isinstance(value, (bytes, bytearray, memoryview, dict, list, tuple)):
        raise ValueError(
            f"oid cannot bind {type(value).__name__} — refuse invent"
        )
    text = str(value).strip()
    text = _refuse_empty_specialty(text, 'OID')
    if not text.isdigit():
        raise ValueError("oid wire must be unsigned decimal — refuse invent")
    n = int(text)
    if n > 0xFFFFFFFF:
        raise ValueError("oid out of uint32 range — refuse invent")
    return n


def coerce_tid_wire(value: Any) -> str | None:
    """Normalize PostgreSQL ``tid`` / ``ctid`` to ``(block,offset)``.

    Block is uint32; offset is uint16 (Npgsql / Postgres ItemPointer class).
    """
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    if isinstance(value, bool):
        raise ValueError("tid cannot bind bool — refuse invent")
    if isinstance(value, dict):
        block = value.get("block", value.get("block_number"))
        offset = value.get("offset", value.get("tuple_index", value.get("pos")))
        if block is None or offset is None:
            raise ValueError("tid object needs block+offset — refuse invent")
        return coerce_tid_wire((block, offset))
    if isinstance(value, (list, tuple)):
        if len(value) != 2:
            raise ValueError("tid sequence must be (block, offset) — refuse invent")
        try:
            block_i = int(value[0])
            offset_i = int(value[1])
        except (TypeError, ValueError) as exc:
            raise ValueError("tid block/offset must be integers — refuse invent") from exc
        if block_i < 0 or block_i > 0xFFFFFFFF:
            raise ValueError("tid block out of uint32 range — refuse invent")
        if offset_i < 0 or offset_i > 0xFFFF:
            raise ValueError("tid offset out of uint16 range — refuse invent")
        return f"({block_i},{offset_i})"
    if isinstance(value, (bytes, bytearray, memoryview, int, float)):
        raise ValueError(
            f"tid cannot bind {type(value).__name__} — refuse invent"
        )
    text = str(value).strip()
    text = _refuse_empty_specialty(text, 'TID')
    m = re.fullmatch(
        r"\(\s*(\d+)\s*,\s*(\d+)\s*\)",
        text,
    )
    if not m:
        raise ValueError("tid wire must be (block,offset) — refuse invent")
    return coerce_tid_wire((int(m.group(1)), int(m.group(2))))


def coerce_xid_wire(value: Any, *, width64: bool = False) -> int | None:
    """Normalize PostgreSQL ``xid`` (uint32) or ``xid8`` (uint64) transaction ids."""
    label = "xid8" if width64 else "xid"
    max_v = 0xFFFFFFFFFFFFFFFF if width64 else 0xFFFFFFFF
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    if isinstance(value, bool):
        raise ValueError(f"{label} cannot bind bool — refuse invent")
    if isinstance(value, float):
        if not value.is_integer():
            raise ValueError(f"{label} float must be integral — refuse invent")
        value = int(value)
    if isinstance(value, int):
        if value < 0 or value > max_v:
            raise ValueError(f"{label} out of range — refuse invent")
        return value
    if isinstance(value, (bytes, bytearray, memoryview, dict, list, tuple)):
        raise ValueError(
            f"{label} cannot bind {type(value).__name__} — refuse invent"
        )
    text = str(value).strip()
    text = _refuse_empty_specialty(text, 'XID')
    if not text.isdigit():
        raise ValueError(f"{label} wire must be unsigned decimal — refuse invent")
    n = int(text)
    if n > max_v:
        raise ValueError(f"{label} out of range — refuse invent")
    return n


def coerce_cid_wire(value: Any) -> int | None:
    """Normalize PostgreSQL ``cid`` (command identifier) as uint32."""
    # Same wire rules as oid/xid — reuse oid path with a clearer error label.
    try:
        return coerce_oid_wire(value)
    except ValueError as exc:
        raise ValueError(str(exc).replace("oid", "cid")) from exc


def coerce_txid_snapshot_wire(value: Any) -> str | None:
    """Normalize PostgreSQL ``txid_snapshot`` / ``pg_snapshot`` wire.

    Canonical text form is ``xmin:xmax:xip_list`` (InterDB / Postgres docs),
    e.g. ``10:20:10,14,15`` or ``100:100:`` (empty xip). Fail-closed — never
    invent a snapshot from bools or unstructured text (MVCC visibility class).
    """
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    if isinstance(value, bool):
        raise ValueError("txid_snapshot cannot bind bool — refuse invent")
    if isinstance(value, dict):
        xmin = value.get("xmin")
        xmax = value.get("xmax")
        xip = value.get("xip") or value.get("xip_list") or []
        if xmin is None or xmax is None:
            raise ValueError(
                "txid_snapshot object needs xmin+xmax — refuse invent"
            )
        if not isinstance(xip, (list, tuple)):
            raise ValueError("txid_snapshot xip must be a list — refuse invent")
        return coerce_txid_snapshot_wire(f"{xmin}:{xmax}:{','.join(str(x) for x in xip)}")
    if isinstance(value, (bytes, bytearray, memoryview, int, float, list, tuple)):
        raise ValueError(
            f"txid_snapshot cannot bind {type(value).__name__} — refuse invent"
        )
    text = str(value).strip()
    text = _refuse_empty_specialty(text, 'TXID_SNAPSHOT')
    parts = text.split(":")
    if len(parts) != 3:
        raise ValueError(
            "txid_snapshot wire must be xmin:xmax:xip_list — refuse invent"
        )
    xmin_s, xmax_s, xip_s = (p.strip() for p in parts)
    if not xmin_s.isdigit() or not xmax_s.isdigit():
        raise ValueError(
            "txid_snapshot xmin/xmax must be unsigned decimals — refuse invent"
        )
    xmin_i, xmax_i = int(xmin_s), int(xmax_s)
    if xmin_i > xmax_i:
        raise ValueError("txid_snapshot xmin cannot exceed xmax — refuse invent")
    xips: list[int] = []
    if xip_s:
        for tok in xip_s.split(","):
            tok = tok.strip()
            if not tok:
                continue
            if not tok.isdigit():
                raise ValueError(
                    "txid_snapshot xip entries must be unsigned decimals — refuse invent"
                )
            x = int(tok)
            if x < xmin_i or x >= xmax_i:
                raise ValueError(
                    "txid_snapshot xip must satisfy xmin <= xip < xmax — refuse invent"
                )
            xips.append(x)
    # Canonical: sorted unique xip (Postgres stores unique; order for Gate-8).
    xips = sorted(set(xips))
    xip_out = ",".join(str(x) for x in xips)
    return f"{xmin_i}:{xmax_i}:{xip_out}"


def coerce_enum_wire(value: Any, *, ddl_type: str) -> str | None:
    """Normalize MySQL ``ENUM`` wire — member string or 1-based ordinal (CDC).

    Index ``0`` / empty string is the MySQL error member — refuse invent (strict
    mode would reject; non-strict stores '' silently). Debezium often emits ints.
    """
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    from services.type_system import parse_enum_or_set_ordered_members
    parsed = parse_enum_or_set_ordered_members(ddl_type)
    if parsed is None or parsed[0] != "ENUM":
        raise ValueError("coerce_enum_wire requires ENUM(...) ddl — refuse invent")
    _kind, members = parsed
    if not members:
        raise ValueError("ENUM domain is empty — refuse invent")
    member_set = frozenset(members)
    if isinstance(value, bool):
        raise ValueError("ENUM cannot bind bool — refuse invent")
    if isinstance(value, float):
        if not value.is_integer():
            raise ValueError("ENUM float must be integral ordinal — refuse invent")
        value = int(value)
    if isinstance(value, int):
        if value == 0:
            raise ValueError("ENUM index 0 is error member — refuse invent")
        if value < 1 or value > len(members):
            raise ValueError(
                f"ENUM ordinal {value} out of 1..{len(members)} — refuse invent"
            )
        return members[value - 1]
    if isinstance(value, (bytes, bytearray, memoryview, dict, list, tuple)):
        raise ValueError(
            f"ENUM cannot bind {type(value).__name__} — refuse invent"
        )
    text = str(value).strip()
    if not text:
        raise ValueError("ENUM empty string is error member — refuse invent")
    if text in member_set:
        return text
    # Quoted numeric without matching member → ordinal (MySQL ENUM literal rules).
    if text.isdigit():
        return coerce_enum_wire(int(text), ddl_type=ddl_type)
    raise ValueError(f"value not in ENUM domain — refuse invent: {text[:64]!r}")


def coerce_set_wire(
    value: Any,
    *,
    ddl_type: str,
    as_list: bool = False,
    joiner: str = ",",
) -> str | list[str] | None:
    """Normalize MySQL ``SET`` / SaaS multi-select wire.

    Canonical members are in definition order (Gate-8 stable). Invalid members
    refuse invent — MySQL IGNORE would drop them silently.

    ``as_list=True`` returns a Python list for PostgreSQL ``TEXT[]`` sinks
    (create-new SET→array polarity). MySQL keeps CSV string wire; HubSpot /
    Salesforce multipicklist use ``joiner=';'``.
    """
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    from services.type_system import parse_enum_or_set_ordered_members
    parsed = parse_enum_or_set_ordered_members(ddl_type)
    if parsed is None or parsed[0] != "SET":
        raise ValueError("coerce_set_wire requires SET(...) ddl — refuse invent")
    _kind, members = parsed
    if not members:
        raise ValueError("SET domain is empty — refuse invent")
    member_set = frozenset(members)
    sep = joiner if joiner in {",", ";"} else ","

    def _emit(parts: list[str]) -> str | list[str]:
        return list(parts) if as_list else sep.join(parts)

    if isinstance(value, bool):
        raise ValueError("SET cannot bind bool — refuse invent")
    if isinstance(value, float):
        if not value.is_integer():
            raise ValueError("SET float must be integral bitmask — refuse invent")
        value = int(value)
    if isinstance(value, int):
        if value < 0:
            raise ValueError("SET bitmask cannot be negative — refuse invent")
        max_mask = (1 << len(members)) - 1
        if value > max_mask:
            raise ValueError(
                f"SET bitmask {value} exceeds domain mask {max_mask} — refuse invent"
            )
        parts = [m for i, m in enumerate(members) if value & (1 << i)]
        return _emit(parts)
    if isinstance(value, (list, tuple)):
        parts = [str(p).strip() for p in value if str(p).strip()]
        bad = [p for p in parts if p not in member_set]
        if bad:
            raise ValueError(
                f"SET members not in domain — refuse invent: {bad[:3]!r}"
            )
        # Canonical definition order, unique.
        return _emit([m for m in members if m in parts])
    if isinstance(value, (bytes, bytearray, memoryview, dict)):
        raise ValueError(
            f"SET cannot bind {type(value).__name__} — refuse invent"
        )
    text = str(value).strip()
    if not text:
        return _emit([])  # empty SET is valid
    if text.isdigit() and text not in member_set:
        return coerce_set_wire(
            int(text), ddl_type=ddl_type, as_list=as_list, joiner=joiner
        )
    # Accept both MySQL CSV and HubSpot/Salesforce semicolon multi-select.
    import re

    parts = [p.strip() for p in re.split(r"[,;]", text) if p.strip()]
    bad = [p for p in parts if p not in member_set]
    if bad:
        raise ValueError(
            f"SET members not in domain — refuse invent: {bad[:3]!r}"
        )
    return _emit([m for m in members if m in parts])


def coerce_year_wire(value: Any) -> int | None:
    """Normalize MySQL ``YEAR`` to int 0 or 1901–2155 (string ``'0'`` → 2000)."""
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    from services.type_system import expand_mysql_year
    if isinstance(value, str) and not value.strip():
        raise ValueError(
            "empty string cannot coerce to YEAR — "
            "refuse silent NULL invent (quarantine or remap upstream)"
        )
    n = expand_mysql_year(value)
    if n is None:
        raise ValueError(
            f"cannot coerce {value!r} to YEAR — refuse silent NULL invent"
        )
    if not (n == 0 or 1901 <= n <= 2155):
        raise ValueError(
            f"YEAR {n} outside 0 or 1901–2155 — refuse invent (MySQL would store 0000)"
        )
    return n


def coerce_boolean_wire(value: Any, *, as_int: bool = False) -> Any:
    """Normalize Mongo/CSV boolean wire. Unrecognized values pass through.

    Empty string refuses NULL invent on boolean sinks (upsert wipe). Informal
    ``yes``/``no`` pass through for quarantine — never invent True/False.
    """
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    if isinstance(value, bool):
        return (1 if value else 0) if as_int else value
    if isinstance(value, (int, float)) and value in (0, 1):
        bit = int(value)
        return bit if as_int else bool(bit)
    if isinstance(value, str):
        token = value.strip().lower()
        if not token:
            raise ValueError(
                "empty string cannot coerce to boolean — "
                "refuse silent NULL invent (quarantine or remap upstream)"
            )
        if token in _TRUE_TOKENS:
            return 1 if as_int else True
        if token in _FALSE_TOKENS:
            return 0 if as_int else False
    return value


def coerce_integer_wire(
    value: Any,
    *,
    ddl_type: str | None = None,
    engine: str = "",
) -> Any:
    """Normalize integer-family bind (TINYINT…BIGINT) via the write-path parser.

    Auto ``1,234`` / ``1.000`` refuse (``Decimal(text)`` invented ``1.000`` →
    ``1``). Locale money the write path stores still binds. Wordy boolean
    tokens refuse. SQL Server ``TINYINT`` is unsigned 0–255.
    """
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    from decimal import Decimal, InvalidOperation

    upper = (ddl_type or "INTEGER").upper().split("(", 1)[0].strip()
    eng = (engine or "").strip().lower()

    def _range_check(n: int) -> int:
        if upper == "TINYINT":
            # SQL Server / Azure SQL TINYINT is unsigned 0–255 (Microsoft docs /
            # pyodbc). MySQL signed TINYINT usually hits boolean wire first.
            unsigned = "unsigned" in (ddl_type or "").lower()
            if eng in {"sqlserver", "mssql", "azure_sql", "synapse"} or unsigned:
                lo, hi = 0, 255
            else:
                lo, hi = -128, 127
            if n < lo or n > hi:
                raise ValueError(
                    f"integer out of range for {ddl_type or upper}: {n} "
                    f"(refuse invent; expected {lo}..{hi})"
                )
        elif upper == "SMALLINT":
            if n < -32768 or n > 32767:
                raise ValueError(
                    f"integer out of range for {ddl_type or upper}: {n}"
                )
        elif upper == "MEDIUMINT":
            if n < -8388608 or n > 8388607:
                raise ValueError(
                    f"integer out of range for {ddl_type or upper}: {n}"
                )
        elif upper == "INT4":
            if n < -2147483648 or n > 2147483647:
                raise ValueError(
                    f"integer out of range for {ddl_type or upper}: {n}"
                )
        elif upper in {"INT", "INTEGER"}:
            # Bare INT/INTEGER is dialect-defined (SQLite holds 8 bytes,
            # BigQuery INT64, Snowflake/Oracle a decimal carrier). Ask the
            # storage-bounds SSOT instead of assuming the SQL-standard int4 —
            # a wrong bound refuses rows the destination stores natively.
            from services.numeric_fit import integer_storage_bounds

            bounds = integer_storage_bounds(upper, dest_db=eng)
            if bounds is not None and not (bounds[0] <= n <= bounds[1]):
                raise ValueError(
                    f"integer out of range for {ddl_type or upper}: {n}"
                )
        return n

    if isinstance(value, bool):
        # bool ⊂ int — map explicitly so True is never a silent 1 without intent
        # for boolean columns (those use coerce_boolean_wire). Integer sinks
        # accept 0/1 as the only safe bool→int polarity.
        return _range_check(1 if value else 0)
    if isinstance(value, int):
        return _range_check(value)
    if isinstance(value, float):
        if value != value or value in {float("inf"), float("-inf")}:
            raise ValueError("refuse invent integer from non-finite float")
        if not value.is_integer():
            raise ValueError(
                f"refuse invent integer from fractional float {value!r}"
            )
        return _range_check(int(value))
    if isinstance(value, Decimal):
        try:
            if value != value.to_integral_value():
                raise ValueError(
                    f"refuse invent integer from fractional decimal {value!r}"
                )
            return _range_check(int(value))
        except (InvalidOperation, ValueError):
            raise
    if isinstance(value, str):
        token = value.strip()
        if not token:
            # Iceberg parity — never invent SQL NULL from "" on upsert wipe paths.
            # Quarantine / Risk Contract CAST_AND_CONTINUE is the only NULL invent.
            raise ValueError(
                f"empty string cannot coerce to integer for {ddl_type or upper} — "
                "refuse silent NULL invent (quarantine or remap upstream)"
            )
        low = token.lower()
        # Digits 0/1 are valid integers — only refuse wordy bool tokens.
        if low in (_TRUE_TOKENS | _FALSE_TOKENS) - {"0", "1"}:
            raise ValueError(
                f"refuse invent integer from boolean token {value!r} "
                f"for {ddl_type or upper}"
            )
        from services.transform_engine import integer_wire_value

        parsed = integer_wire_value(token)
        if parsed is None:
            raise ValueError(
                f"refuse invent integer from {value!r} for {ddl_type or upper}"
            )
        return _range_check(parsed)
    raise ValueError(
        f"refuse invent integer from {type(value).__name__} {value!r} "
        f"for {ddl_type or upper}"
    )


def coerce_sql_variant_wire(value: Any, *, as_json_envelope: bool = False) -> Any:
    """Normalize SQL Server ``sql_variant`` for create-new sinks.

    Native SQL Server keeps the scalar. PostgreSQL JSONB / Snowflake VARIANT
    get a typed envelope ``{"sql_variant_base": "...", "value": ...}`` so the
    base type is not silently wiped (AWS SCT VARCHAR-only gap).
    """
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    from decimal import Decimal

    def _base_and_value(v: Any) -> tuple[str, Any]:
        if isinstance(v, bool):
            return "bit", v
        if isinstance(v, int):
            return "bigint", v
        if isinstance(v, float):
            return "float", v
        if isinstance(v, Decimal):
            return "decimal", str(v)
        if isinstance(v, (bytes, bytearray, memoryview)):
            return "varbinary", base64.b64encode(bytes(v)).decode("ascii")
        if isinstance(v, dict) and "sql_variant_base" in v and "value" in v:
            return str(v["sql_variant_base"]), v["value"]
        if isinstance(v, (list, tuple)):
            raise ValueError(
                "sql_variant cannot bind array — refuse invent"
            )
        text = str(v)
        return "nvarchar", text

    base, payload = _base_and_value(value)
    if not as_json_envelope:
        # SQL Server native / VARCHAR sinks — scalar wire only.
        if base == "varbinary":
            return base64.b64decode(payload) if isinstance(payload, str) else payload
        return payload
    # Native dict for JSONB/VARIANT adapters (psycopg / Snowflake).
    return {"sql_variant_base": base, "value": payload}


def coerce_rowid_wire(value: Any) -> str | None:
    """Normalize Oracle ``ROWID`` / ``UROWID`` to canonical string (18-char class)."""
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    if isinstance(value, (bool, int, float, dict, list, bytes, bytearray, memoryview)):
        raise ValueError(
            f"ROWID cannot bind {type(value).__name__} — refuse invent"
        )
    text = str(value).strip()
    text = _refuse_empty_specialty(text, 'ROWID')
    # Oracle extended ROWID is typically 18 chars; UROWID may be longer.
    if len(text) > 4000:
        raise ValueError("ROWID exceeds max length — refuse invent")
    if not re.fullmatch(r"[A-Za-z0-9+/=]+", text):
        raise ValueError(f"ROWID wire invalid — refuse invent: {text[:32]!r}")
    return text


_IEEE_NONFINITE_TOKENS = frozenset({
    "nan",
    "+nan",
    "-nan",
    "inf",
    "+inf",
    "-inf",
    "infinity",
    "+infinity",
    "-infinity",
})


# Exact IEEE-754 limits (D157/D66). The rounded 3.40e38 / 1.79e308 windows
# refused legal values: SQL Server FLOAT(53) rejected DBL_MAX, PostgreSQL REAL
# rejected FLT_MAX. A float32 carrier rounds to nearest, so every double below
# the FLT_MAX/infinity midpoint (FLT_MAX + 2**103) stores as a finite REAL.
_FLOAT32_MIN_NORMAL = 2.0**-126
_FLOAT32_MAX = (2.0 - 2.0**-23) * 2.0**127
_FLOAT32_MAX_ROUNDING = math.nextafter(_FLOAT32_MAX + 2.0**103, 0.0)


def _float_magnitude_bounds(
    ddl_type: str | None, engine: str
) -> tuple[float, float] | None:
    """Inclusive magnitude window the carrier can store, or None when IEEE fits.

    SQL Server FLOAT(53) rejects subnormals (the documented floor is about
    2.23e-308). ``5e-324`` then aborts the whole executemany instead of
    quarantining that row. PostgreSQL and SQL Server REAL, plus FLOAT4 /
    FLOAT32 / FLOAT(n≤24), are the 4-byte window. SQLite REAL is an 8-byte
    double and MySQL/MariaDB REAL is DOUBLE (unless REAL_AS_FLOAT, which
    this carrier check cannot see). Those stay IEEE-64 so 1e308 is not
    quarantined after preflight accepted it. MySQL DOUBLE stores subnormals,
    so a bare DOUBLE is not refused.
    """
    ddl = (ddl_type or "").strip().lower()
    base = ddl.split("(", 1)[0].strip()
    width: int | None = None
    if "(" in ddl and ")" in ddl:
        inside = ddl[ddl.find("(") + 1 : ddl.find(")")]
        token = inside.split(",", 1)[0].strip()
        if token.isdigit():
            width = int(token)
    eng = (engine or "").strip().lower().replace(" ", "_")
    from services.type_system import REAL_IS_DOUBLE_DIALECTS, _normalize_dest_db

    dialect = _normalize_dest_db(eng) if eng else ""
    if base == "real" and dialect in REAL_IS_DOUBLE_DIALECTS:
        return None
    if base in {"float4", "float32", "real"} or (
        base == "float" and width is not None and width <= 24
    ):
        return (_FLOAT32_MIN_NORMAL, _FLOAT32_MAX_ROUNDING)
    sqlserver = eng in {
        "sqlserver",
        "mssql",
        "sql_server",
        "microsoft_sql_server",
        "azure_sql",
        "azure_sql_database",
        "amazon_rds_sql_server",
        "google_cloud_sql_sql_server",
        "synapse",
        "synapse_analytics",
        "azure_synapse_dedicated",
        "azure_synapse_serverless",
    } or eng.startswith("mssql")
    if sqlserver:
        return (sys.float_info.min, sys.float_info.max)
    return None


def _refuse_nonfinite_float(num: float, engine: str, ddl_type: str | None) -> None:
    """Quarantine NaN and Infinity where the destination cannot store them.

    The decision is :func:`connectors.writer_common.engine_stores_nonfinite_float`,
    the same helper the unfit-row quarantine uses. Tile ids fold through
    ``_normalize_dest_db`` / ``family_or_kind``, so ``azure_database_for_mysql``
    refuses with MySQL. An unnamed engine keeps the historical token bind.
    """
    eng = str(engine or "").strip()
    if not eng:
        return
    from connectors.writer_common import engine_stores_nonfinite_float

    if engine_stores_nonfinite_float(eng, ddl_type):
        return
    label = "NaN" if num != num else "Infinity"
    # The bind wrapper appends the single "quarantined" suffix. Saying it
    # here doubled it and dropped the word the quarantine contract matches.
    raise ValueError(
        f"non-finite {ddl_type or 'FLOAT'} on {engine or 'destination'} "
        f"cannot store {label}"
    )


def coerce_float_wire(
    value: Any, *, ddl_type: str | None = None, engine: str = ""
) -> Any:
    """Normalize IEEE FLOAT/REAL/DOUBLE bind — write-path digit strings → float.

    Auto ``1,234`` / ``1.234`` refuse (``float(token)`` invented 1.234). Locale
    money the write path binds still lands. Non-finite Python floats are kept;
    string ``NaN``/``Infinity`` stay explicit IEEE wire. Boolean tokens refuse.
    A finite value outside the destination carrier raises so that one row is
    quarantined. SQL Server otherwise aborts the whole batch on ``5e-324``.
    """
    def _within_carrier(num: float) -> Any:
        if num == 0.0 and str(value).strip().startswith("-") and str(engine or "").lower() in {"postgresql", "postgres"}:
            # DATA-19: psycopg2 renders -0.0 as the numeric literal -0.0, which
            # PostgreSQL negates as numeric 0 before the float8 cast. Text keeps
            # the sign ('-0'::float8 is -0).
            return "-0"
        if num != num or num in {float("inf"), float("-inf")}:
            _refuse_nonfinite_float(num, engine, ddl_type)
            return num
        if num == 0.0:
            return num
        bounds = _float_magnitude_bounds(ddl_type, engine)
        if bounds is None:
            return num
        lo, hi = bounds
        mag = abs(num)
        if mag < lo or mag > hi:
            raise ValueError(
                f"float {num!r} is outside {ddl_type or 'FLOAT'} on "
                f"{engine or 'destination'} (carrier magnitude {lo!r}..{hi!r}) "
                "— refused: a quarantine policy holds this row out, strict "
                "validation fails the load"
            )
        return num

    if ddl_type:
        # A plain double of a planned DOUBLE column (services.cell_fastpath).
        fast = _cell_fastpath.fast_float(value, ddl_type, engine)
        if fast is not _cell_fastpath.MISS:
            return fast
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    from decimal import Decimal
    if isinstance(value, bool):
        raise ValueError(
            f"float cannot bind bool — refuse invent into {ddl_type or 'FLOAT'}"
        )
    if isinstance(value, float):
        return _within_carrier(value)
    from services.transform_engine import float_carrier_or_refuse

    if isinstance(value, int):
        try:
            num = float_carrier_or_refuse(Decimal(value))
        except ValueError as exc:
            raise ValueError(
                f"refuse invent float from {value!r} for {ddl_type or 'FLOAT'}"
            ) from exc
        return _within_carrier(num)
    if isinstance(value, Decimal):
        if not value.is_finite():
            # Oracle BINARY_DOUBLE and PostgreSQL store NaN and Infinity.
            # MySQL, MariaDB and SQL Server quarantine them (BR-05).
            num = float(value)
            _refuse_nonfinite_float(num, engine, ddl_type)
            return num
        try:
            num = float_carrier_or_refuse(value)
        except ValueError as exc:
            raise ValueError(
                f"refuse invent float from decimal {value!r}"
            ) from exc
        return _within_carrier(num)
    if isinstance(value, str):
        token = value.strip()
        if not token:
            raise ValueError(
                f"empty string cannot coerce to float for {ddl_type or 'FLOAT'} — "
                "refuse silent NULL invent (quarantine or remap upstream)"
            )
        low = token.lower()
        if low in (_TRUE_TOKENS | _FALSE_TOKENS) - {"0", "1"}:
            raise ValueError(
                f"refuse invent float from boolean token {value!r}"
            )
        if low in _IEEE_NONFINITE_TOKENS:
            num = float(token)
            _refuse_nonfinite_float(num, engine, ddl_type)
            return num
        from services.transform_engine import decimal_wire_value

        parsed = decimal_wire_value(token)
        if parsed is None:
            from services.transform_engine import strict_decimal_comma_reason

            raise ValueError(
                strict_decimal_comma_reason(token)
                or f"refuse invent float from {value!r} for {ddl_type or 'FLOAT'}"
            )
        try:
            num = float_carrier_or_refuse(parsed)
        except ValueError as exc:
            raise ValueError(
                f"refuse invent float from {value!r} for {ddl_type or 'FLOAT'}"
            ) from exc
        return _within_carrier(num)
    raise ValueError(
        f"unsupported float wire type: {type(value).__name__}"
    )


def coerce_json_wire(value: Any, *, as_text: bool = True) -> Any:
    """Normalize JSON/JSONB bind. Empty refuses NULL invent; invalid scalars wrap as JSON text."""
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    from services.value_serializer import json_default, json_document_text

    if isinstance(value, (dict, list, tuple)):
        if as_text:
            # Document leaves stay numbers — the DECIMAL string-wire policy
            # must not rewrite ``{"pi": 3.14}`` as ``{"pi": "3.14"}`` (D74).
            return json_document_text(value)
        return list(value) if isinstance(value, tuple) else value
    if isinstance(value, (bool, int, float)):
        return json.dumps(value, allow_nan=False) if as_text else value
    text = str(value).strip()
    if not text:
        # Never invent SQL NULL from "" on upsert wipe (MySQL 3140 avoidance is
        # quarantine/remap — not silent clear of a present JSON document).
        raise ValueError(
            "empty string cannot coerce to JSON — "
            "refuse silent NULL invent (quarantine or remap upstream)"
        )
    try:
        from services.value_serializer import json_loads_exact

        parsed = json_loads_exact(text)
    except Exception:
        # Lossless wrap so scalars still load into JSON columns.
        return json.dumps(text, ensure_ascii=False) if as_text else text
    if as_text:
        # Keep the original JSON text — json.dumps after loads would not
        # change polarity, but would rewrite whitespace/key order. The
        # engine text from col::text is the authority.
        return text
    return parsed


def coerce_binary_wire(value: Any) -> Any:
    """Normalize BYTEA/BLOB wire (base64 string → bytes).

    Invalid base64 must not silently UTF-8-encode into the blob — that invents
    bytes the operator never intended (Airbyte/Fivetran-class fail-closed).
    """
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value)
    if isinstance(value, str):
        try:
            return base64.b64decode(value, validate=True)
        except Exception as exc:
            raise ValueError(
                "binary wire is not valid base64 — refuse silent UTF-8 encode"
            ) from exc
    raise ValueError(
        f"unsupported binary wire type: {type(value).__name__}"
    )


def coerce_uuid_wire(value: Any, *, as_uuid: bool = False) -> Any:
    """Canonical UUID (lowercase hyphenated RFC 4122 string, or native UUID).

    Accepts ``uuid.UUID``, braced ``{…}``, ``urn:uuid:…``, and 32-hex forms
    (Fivetran HVR Compare / SQL Server UNIQUEIDENTIFIER class). Invalid wire
    raises ``ValueError`` — never invent a random UUID.

    ``as_uuid=True`` returns ``uuid.UUID`` for pyodbc SQL Server
    ``UNIQUEIDENTIFIER`` binds (string params often raise ODBC 8169).
    """
    import uuid as _uuid

    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    if isinstance(value, _uuid.UUID):
        return value if as_uuid else str(value).lower()
    text = str(value).strip()
    if not text:
        raise ValueError("empty UUID wire")
    if text.startswith("{") and text.endswith("}"):
        text = text[1:-1]
    low = text.lower()
    if low.startswith("urn:uuid:"):
        text = text[9:]
    try:
        parsed = _uuid.UUID(text)
    except (ValueError, AttributeError, TypeError) as exc:
        raise ValueError(f"invalid UUID wire: {text[:64]!r}") from exc
    return parsed if as_uuid else str(parsed).lower()


def coerce_rowversion_wire(value: Any) -> bytes | None:
    """Normalize SQL Server ``ROWVERSION`` / ``TIMESTAMP`` to exactly 8 bytes.

    Not a datetime — refuse ISO clock strings (Estuary/HVR BYTEA class).
    Accepts bytes, ``0x`` hex, 16-hex digits, or base64 encoding of 8 bytes.
    """
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    if isinstance(value, (bytes, bytearray, memoryview)):
        raw = bytes(value)
        if len(raw) != 8:
            raise ValueError(
                f"ROWVERSION requires 8 bytes, got {len(raw)} — refuse invent"
            )
        return raw
    if isinstance(value, bool):
        raise ValueError("ROWVERSION cannot bind bool — refuse invent")
    if isinstance(value, int):
        if value < 0 or value > 0xFFFFFFFFFFFFFFFF:
            raise ValueError(
                f"ROWVERSION integer out of uint64 range — refuse invent: {value}"
            )
        return int(value).to_bytes(8, byteorder="big")
    if isinstance(value, (dict, list, tuple)):
        raise ValueError(
            f"ROWVERSION cannot bind {type(value).__name__} — refuse invent"
        )
    text = str(value).strip()
    if not text:
        raise ValueError("empty ROWVERSION wire — refuse invent")
    # Classic footgun: clock-looking strings must not become binary invent.
    if re.match(r"^\d{4}-\d{2}-\d{2}", text) or (
        "T" in text and re.search(r"\dT\d", text)
    ):
        raise ValueError(
            "ROWVERSION cannot bind datetime string — refuse invent "
            "(SQL Server TIMESTAMP is not a clock type)"
        )
    if text[:2].lower() == "0x":
        hexpart = text[2:]
        if len(hexpart) != 16 or not re.fullmatch(r"[0-9a-fA-F]{16}", hexpart):
            raise ValueError(
                f"ROWVERSION hex must be 16 digits — refuse invent: {text[:32]!r}"
            )
        return bytes.fromhex(hexpart)
    if re.fullmatch(r"[0-9a-fA-F]{16}", text):
        return bytes.fromhex(text)
    try:
        decoded = base64.b64decode(text, validate=True)
    except Exception as exc:
        raise ValueError(
            f"invalid ROWVERSION wire — refuse invent: {text[:32]!r}"
        ) from exc
    if len(decoded) != 8:
        raise ValueError(
            f"ROWVERSION base64 must decode to 8 bytes, got {len(decoded)}"
        )
    return decoded


def coerce_bitstring_wire(
    value: Any,
    *,
    width: int | None = None,
    varying: bool = False,
) -> str | None:
    """Normalize BIT/VARBIT wire to a ``0``/``1`` digit string.

    PostgreSQL bit strings are not opaque bytes — refuse base64 invent into
    ``BIT(n)``. Accepts ``1010``, ``B'1010'``, or raw bytes (MSB-first bits).
    """
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    bits: str
    if isinstance(value, (bytes, bytearray, memoryview)):
        # Raw bytes are MSB-first bits. ASCII ``b'01'`` is the integer 12337
        # (or 49 for one byte), not the bit text ``"01"``. PostgreSQL bit/varbit
        # arrives as a str of 0/1 digits; only that form is bit text.
        bits = "".join(f"{b:08b}" for b in bytes(value))
    else:
        text = str(value).strip()
        text = _refuse_empty_specialty(text, 'BIT')
        if (text.startswith("B'") or text.startswith("b'")) and text.endswith("'"):
            text = text[2:-1]
        elif text.upper().startswith("0B"):
            text = text[2:]
        if not re.fullmatch(r"[01]+", text):
            raise ValueError(
                "bitstring wire must be 0/1 digits — refuse base64/UTF-8 invent into BIT"
            )
        bits = text
    if width is not None:
        if varying:
            if len(bits) > width:
                raise ValueError(
                    f"bitstring length {len(bits)} exceeds BIT VARYING({width})"
                )
        elif len(bits) != width:
            # Never left-pad a short value into a fixed BIT(n) (MySQL included):
            # '1010' and '001010' are different bit strings. A varying source
            # lands in MySQL as 0/1 digit text instead (D320, type_ddl_specialty).
            raise ValueError(
                f"bitstring length {len(bits)} does not match BIT({width})"
            )
    return bits


# MySQL BIT(n) is n bits. The 0/1 digit string is n characters, and MySQL
# rejects it with "Data too long" (PostgreSQL BIT(8) '10101010' → MySQL BIT(8)).
_MYSQL_BIT_ENGINES = frozenset({"mysql", "mariadb", "tidb"})


def bind_bitstring_wire(value: Any, route: BindRoute) -> Any:
    """BIT/VARBIT wire for the destination engine.

    PostgreSQL binds the 0/1 digit string. MySQL (and MariaDB / TiDB) bind the
    integer value of those bits: BIT(8) stores one byte, not eight characters.
    NULL stays NULL. A value that is not a bit string still raises.
    """
    bits = coerce_bitstring_wire(
        value, width=route.bit_width, varying=route.bit_varying
    )
    if bits is None or route.eng not in _MYSQL_BIT_ENGINES:
        return bits
    return int(bits, 2)


def coerce_array_wire(value: Any, *, engine: str = "", ddl_type: str = "") -> Any:
    """Normalize ARRAY / list wire for SQL bind.

    Postgres/Greenplum/Cockroach adapt Python ``list`` → ``ARRAY`` (psycopg).
    Dumping a JSON *string* into a typed ``text[]`` invents a one-element array
    of JSON text — fail-closed parse JSON arrays; refuse dict/object invent.
    Engines that map logical ARRAY → JSON/VARIANT keep ``coerce_json_wire``.

    When ``ddl_type`` is ``ARRAY<T>`` / ``T[]``, each element is normalized with
    the shared specialty SSOT (INET, UUID, …) — HVR-class typed array fidelity.
    """
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    eng = (engine or "").strip().lower()
    pg_native = eng in {
        "",
        "postgresql",
        "postgres",
        "pg",
        "greenplum",
        "cockroach",
        "cockroachdb",
        "timescaledb",
        "alloydb",
        "yugabytedb",
        "citus",
    } or eng.startswith("postgres")
    if not pg_native:
        return coerce_json_wire(value, as_text=True)

    def _elem_carrier() -> str:
        raw = (ddl_type or "").strip()
        if not raw:
            return ""
        upper = raw.upper()
        if upper.startswith("ARRAY<") and upper.endswith(">"):
            return raw[6:-1].strip()
        if upper.endswith("[]"):
            return raw[:-2].strip()
        return ""

    def _normalize_elems(items: list[Any]) -> list[Any]:
        carrier = _elem_carrier()
        if not carrier:
            return items
        out: list[Any] = []
        for item in items:
            if item is None:
                out.append(None)
            else:
                out.append(normalize_sql_bind_value(item, carrier, engine=eng))
        return out

    if isinstance(value, tuple):
        return _normalize_elems(list(value))
    if isinstance(value, list):
        return _normalize_elems(value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        raise ValueError("array wire cannot bind raw bytes — refuse invent")
    if isinstance(value, dict):
        raise ValueError(
            "array wire cannot bind object/dict — refuse invent into ARRAY"
        )
    if isinstance(value, str):
        text = value.strip()
        if not text:
            raise ValueError(
                "empty string cannot coerce to ARRAY — "
                "refuse silent NULL invent (quarantine or remap upstream)"
            )
        if text.startswith("[") and text.endswith("]"):
            from connectors.array_wire import parse_array_wire_elements

            parsed, parse_error = parse_array_wire_elements(text)
            if parse_error or parsed is None:
                raise ValueError(
                    "array wire JSON parse failed — refuse invent into ARRAY"
                )
            return _normalize_elems(parsed)
        # Postgres literal form {a,b,c} is driver-specific; pass through only
        # when it already looks like an array literal (operator can cast).
        if text.startswith("{") and text.endswith("}"):
            return text
        raise ValueError(
            "array wire string is not a JSON list or PG literal — refuse invent"
        )
    # Scalars must not silently become one-element arrays (Airbyte honesty).
    raise ValueError(
        f"unsupported array wire type: {type(value).__name__} — refuse invent"
    )


def coerce_struct_wire(value: Any, *, engine: str = "", ddl_type: str = "") -> Any:
    """Normalize STRUCT/RECORD wire for SQL bind (Airbyte Destinations V2 class).

    Fielded objects bind as JSON text into JSON/VARIANT/SUPER document sinks.
    Lakehouse engines that declare ``STRUCT<a:T>`` still receive a JSON object
    string unless the driver registers a native struct adapter — never invent
    a STRUCT from a scalar or array.
    """
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    from services.value_serializer import json_default

    if isinstance(value, list):
        raise ValueError(
            "struct wire cannot bind array/list — refuse invent into STRUCT"
        )
    if isinstance(value, (bool, int, float)):
        raise ValueError(
            f"struct wire cannot bind {type(value).__name__} — refuse invent into STRUCT"
        )
    if isinstance(value, (bytes, bytearray, memoryview)):
        raise ValueError("struct wire cannot bind raw bytes — refuse invent")
    if isinstance(value, str):
        text = value.strip()
        if not text:
            raise ValueError(
                "empty string cannot coerce to STRUCT — "
                "refuse silent NULL invent (quarantine or remap upstream)"
            )
        if text.startswith("{") and text.endswith("}"):
            try:
                parsed = json.loads(text)
            except Exception as exc:
                raise ValueError(
                    "struct wire JSON parse failed — refuse invent into STRUCT"
                ) from exc
            if not isinstance(parsed, dict):
                raise ValueError(
                    "struct wire JSON must be an object — refuse invent into STRUCT"
                )
            return text
        raise ValueError(
            "struct wire string is not a JSON object — refuse invent into STRUCT"
        )
    if isinstance(value, dict):
        return json.dumps(
            value, ensure_ascii=False, separators=(",", ":"), default=json_default
        )
    raise ValueError(
        f"unsupported struct wire type: {type(value).__name__} — refuse invent"
    )


def coerce_map_wire(value: Any, *, engine: str = "", ddl_type: str = "") -> Any:
    """Normalize MAP wire for SQL bind.

    Maps are string-keyed objects (Spark/Airbyte). Lists/scalars refuse invent.
    Document sinks get compact JSON text — same Destinations V2 pattern as STRUCT.
    """
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    from services.value_serializer import json_default

    if isinstance(value, list):
        # Some warehouses encode MAP as list of {key,value} pairs — accept only
        # that explicit shape; refuse inventing from arbitrary arrays.
        if value and all(
            isinstance(item, dict) and set(item.keys()) >= {"key", "value"}
            for item in value
        ):
            as_obj = {str(item["key"]): item["value"] for item in value}
            return json.dumps(
                as_obj, ensure_ascii=False, separators=(",", ":"), default=json_default
            )
        raise ValueError(
            "map wire cannot bind arbitrary array — refuse invent into MAP"
        )
    if isinstance(value, (bool, int, float)):
        raise ValueError(
            f"map wire cannot bind {type(value).__name__} — refuse invent into MAP"
        )
    if isinstance(value, str):
        text = value.strip()
        if not text:
            raise ValueError(
                "empty string cannot coerce to MAP — "
                "refuse silent NULL invent (quarantine or remap upstream)"
            )
        if text.startswith("{") and text.endswith("}"):
            try:
                parsed = json.loads(text)
            except Exception as exc:
                raise ValueError(
                    "map wire JSON parse failed — refuse invent into MAP"
                ) from exc
            if not isinstance(parsed, dict):
                raise ValueError(
                    "map wire JSON must be an object — refuse invent into MAP"
                )
            return text
        raise ValueError(
            "map wire string is not a JSON object — refuse invent into MAP"
        )
    if isinstance(value, dict):
        return json.dumps(
            value, ensure_ascii=False, separators=(",", ":"), default=json_default
        )
    raise ValueError(
        f"unsupported map wire type: {type(value).__name__} — refuse invent"
    )



#: Engines whose NUMERIC stores NaN (Infinity does not fit a declared (p,s)).
_PG_NAN_ENGINES = frozenset({"postgresql", "postgres", "pg", "timescaledb", "alloydb", "supabase"})


def _is_nan_cell(value: Any) -> bool:
    from decimal import Decimal

    if isinstance(value, Decimal):
        return value.is_nan()
    if isinstance(value, float):
        return value != value  # noqa: PLR0124 — the IEEE NaN test
    return isinstance(value, str) and value.strip().lower() == "nan"


def coerce_decimal_wire(value: Any, *, ddl_type: str = "", engine: str = "") -> Any:
    """Exact ``Decimal`` bind — write-path parse, never float64 invent.

    Strings go through ``decimal_wire_value``. Auto ``1,234`` / ``1.234``
    refuse; locale money the write path stores still binds. Values that
    cannot fit ``DECIMAL|NUMERIC|NUMBER(p,s)`` raise. Identity maps never
    round or strip currency — match ``fits_decimal`` so quarantine and bind
    agree on every engine. Bare DECIMAL without (p,s) still returns an
    exact ``Decimal``.
    """
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    from decimal import (
        Decimal,
        InvalidOperation,
        Overflow,
    )

    from connectors.writer_common import fits_decimal
    from services.type_system import parse_numeric_precision_scale
    from services.transform_engine import boolean_carrier_numeric_value

    _p, _s = parse_numeric_precision_scale(ddl_type)
    carrier_bool = boolean_carrier_numeric_value(value, _p, _s)
    if carrier_bool is not None:
        # NUMBER(1)/DECIMAL(1,0) is the boolean carrier on engines without a
        # native boolean — binding 1/0 there is total, not an invented number.
        return Decimal(carrier_bool)
    if _is_nan_cell(value) and str(engine or "").strip().lower() in _PG_NAN_ENGINES:
        # PostgreSQL NUMERIC(p,s) stores NaN (DATA-8; ``fits_decimal`` agrees):
        # writing it is faithful, holding it out or NULLing it loses a value.
        return Decimal("NaN")
    try:
        if isinstance(value, Decimal):
            d = value
        elif isinstance(value, bool):
            # bool is int subclass — refuse inventing 0/1 money from True/False.
            raise ValueError("boolean cannot bind to decimal — refuse invent")
        elif isinstance(value, int):
            d = Decimal(value)
        elif isinstance(value, float):
            if value != value or value in (float("inf"), float("-inf")):  # noqa: PLR0124
                raise ValueError("decimal wire refuses NaN/Inf")
            # str() avoids binary float expansion into spurious digits.
            d = Decimal(str(value))
        elif isinstance(value, str):
            text = value.strip()
            if not text:
                raise ValueError(
                    f"empty string cannot coerce to decimal for {ddl_type or 'DECIMAL'} — "
                    "refuse silent NULL invent (quarantine or remap upstream)"
                )
            if text.lower() in {"true", "false"}:
                raise ValueError(
                    "boolean cannot bind to decimal — refuse invent"
                )
            from services.type_system import has_currency_marker

            if has_currency_marker(text):
                raise ValueError(
                    "currency marker on identity decimal — refuse invent "
                    "(apply an operator currency transform or quarantine)"
                )
            from services.transform_engine import decimal_wire_value

            parsed = decimal_wire_value(text)
            if parsed is None:
                raise ValueError(
                    f"decimal wire parse failed — refuse invent into {ddl_type or 'DECIMAL'}"
                )
            d = parsed
        else:
            raise ValueError(
                f"unsupported decimal wire type: {type(value).__name__}"
            )
        if not d.is_finite():
            raise ValueError("decimal wire refuses non-finite Decimal")
    except (InvalidOperation, Overflow, ValueError) as exc:
        msg = str(exc)
        # Preserve honest empty / bool / NaN refusals — do not wrap into generic parse.
        if "refuse" in msg.lower() or "empty string cannot coerce" in msg.lower():
            raise
        raise ValueError(
            f"decimal wire parse failed — refuse invent into {ddl_type or 'DECIMAL'}"
        ) from exc

    eng = (engine or "").strip().lower()
    dest_db = eng
    if eng in {"postgres", "pg", "postgresql+psycopg2"}:
        dest_db = "postgresql"
    precision, scale = parse_numeric_precision_scale(ddl_type)
    if precision is not None:
        s = 0 if scale is None else int(scale)
        if not fits_decimal(d, int(precision), s, dest_db=dest_db):
            raise ValueError(
                f"decimal overflow: value does not fit {ddl_type or f'DECIMAL({precision},{s})'} "
                "— refuse silent quantize"
            )
    return d


def coerce_interval_wire(
    value: Any,
    *,
    ddl_type: str = "",
    engine: str = "",
) -> Any:
    """Normalize INTERVAL wire (ISO-8601 / SQL / timedelta) fail-closed.

    Family polarity (YM vs DS) must match destination DDL — never invent a cast
    across ANSI/Oracle/Snowflake families (Fivetran HVR Compare write-location).
    """
    from services.schema_inference import (
        interval_wire_family,
        is_interval_wire,
        is_zero_duration_interval_bind,
    )
    from services.type_system import interval_family
    from services.value_serializer import format_bigquery_interval

    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    if is_zero_duration_interval_bind(value):
        from datetime import timedelta

        return timedelta(0)
    if not is_interval_wire(value):
        raise ValueError(
            "interval wire is not ISO-8601/SQL duration — refuse invent into INTERVAL"
        )
    fam = interval_family(ddl_type)
    wire_fam = interval_wire_family(value)
    if fam and wire_fam and fam != wire_fam:
        raise ValueError(
            f"interval family mismatch: wire {wire_fam} cannot bind to {ddl_type}"
        )
    eng = (engine or "").strip().lower()
    if eng in {"bigquery", "bq"}:
        return format_bigquery_interval(value)
    try:
        from datetime import timedelta

        if isinstance(value, timedelta):
            return value
    except Exception:
        pass
    return str(value).strip()


def coerce_geography_wire(
    value: Any,
    *,
    ddl_type: str = "",
    engine: str = "",
) -> Any:
    """Normalize GEOGRAPHY/GEOMETRY wire (WKT/EWKT/GeoJSON/EWKB) fail-closed.

    SRID / polarity mismatches raise — never invent a reproject or cast.
    """
    import json

    from services.schema_inference import geography_wire_srid, is_geography_wire
    from services.type_system import parse_geography_srid

    del engine  # reserved for future engine-native EWKB objects
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound
    if not is_geography_wire(value):
        raise ValueError(
            "geography wire is not WKT/EWKT/GeoJSON/EWKB — refuse invent into GEOGRAPHY"
        )
    expected = parse_geography_srid(ddl_type)
    wire_srid = geography_wire_srid(value)
    if expected is not None and wire_srid is not None and int(expected) != int(wire_srid):
        raise ValueError(
            f"geography SRID mismatch: wire {wire_srid} cannot bind to {ddl_type}"
        )
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value)
    if isinstance(value, dict):
        return json.dumps(value, separators=(",", ":"), ensure_ascii=False)
    return str(value).strip()



def _bind_sql_variant(value: Any, route: BindRoute) -> Any:
    """SQL_VARIANT envelope — a typed envelope still reaches the driver as JSON."""
    envelope = coerce_sql_variant_wire(value, as_json_envelope=route.json_envelope)
    if isinstance(envelope, (dict, list)):
        return coerce_json_wire(envelope, as_text=True)
    return envelope


# One entry per bind route. The route is compiled per (ddl_type, engine) in
# ``sql_bind_route``, so a cell pays one dict lookup instead of replaying a
# 40-branch carrier chain.
_BIND_DISPATCH: dict[str, Any] = {
    "enum": lambda v, r: coerce_enum_wire(v, ddl_type=r.ddl_arg),
    "set": lambda v, r: coerce_set_wire(v, ddl_type=r.ddl_arg, as_list=r.pg_list),
    "year": lambda v, r: coerce_year_wire(v),
    "bitstring": lambda v, r: bind_bitstring_wire(v, r),
    "boolean": lambda v, r: coerce_boolean_wire(v, as_int=r.as_int),
    "rowversion": lambda v, r: coerce_rowversion_wire(v),
    "sql_variant": _bind_sql_variant,
    "rowid": lambda v, r: coerce_rowid_wire(v),
    "hierarchyid": lambda v, r: coerce_hierarchyid_wire(v, as_ltree=r.pg_list),
    "binary": lambda v, r: coerce_binary_wire(v),
    "uuid": lambda v, r: coerce_uuid_wire(v, as_uuid=r.as_uuid),
    "pg_lsn": lambda v, r: coerce_pg_lsn_wire(v),
    "oid": lambda v, r: coerce_oid_wire(v),
    "tid": lambda v, r: coerce_tid_wire(v),
    "xid": lambda v, r: coerce_xid_wire(v, width64=r.as_int),
    "cid": lambda v, r: coerce_cid_wire(v),
    "txid_snapshot": lambda v, r: coerce_txid_snapshot_wire(v),
    "inet": lambda v, r: coerce_inet_wire(v),
    "cidr": lambda v, r: coerce_cidr_wire(v),
    "macaddr": lambda v, r: coerce_macaddr_wire(v, eui64=r.eui64),
    "xml": lambda v, r: coerce_xml_wire(v),
    "jsonpath": lambda v, r: coerce_jsonpath_wire(v),
    "citext": lambda v, r: coerce_citext_wire(v),
    "ltree": lambda v, r: coerce_ltree_wire(v),
    "tsvector": lambda v, r: coerce_tsvector_wire(v),
    "point": lambda v, r: coerce_point_wire(v),
    "box": lambda v, r: coerce_box_wire(v),
    "circle": lambda v, r: coerce_circle_wire(v),
    "lseg": lambda v, r: coerce_lseg_wire(v),
    "line": lambda v, r: coerce_line_wire(v),
    "path": lambda v, r: coerce_path_wire(v),
    "polygon": lambda v, r: coerce_polygon_wire(v),
    "hstore": lambda v, r: coerce_hstore_wire(v),
    "range": lambda v, r: coerce_range_wire(v, multi=r.multi_range),
    "array": lambda v, r: coerce_array_wire(v, engine=r.eng, ddl_type=r.ddl_arg),
    "struct": lambda v, r: coerce_struct_wire(v, engine=r.eng, ddl_type=r.ddl_arg),
    "map": lambda v, r: coerce_map_wire(v, engine=r.eng, ddl_type=r.ddl_arg),
    # JSON text is the portable wire for every engine here. Handing psycopg2 a
    # native dict/list raises "can't adapt type 'dict'" and aborted the whole
    # transfer (only psycopg3 adapts dicts), while Postgres casts an
    # unknown-typed text parameter straight into json/jsonb. Read-back is
    # unaffected — psycopg2 still parses jsonb into native dict/list.
    "json": lambda v, r: coerce_json_wire(v, as_text=True),
    "integer": lambda v, r: coerce_integer_wire(v, ddl_type=r.ddl_arg, engine=r.eng),
    # The engine decides whether bare REAL is 4 or 8 bytes (SQLite / MySQL REAL
    # is a double). Without it SQLite refused 5e-324 and 1.8e308 as "outside
    # REAL" at write time after a green preflight (D59).
    "float": lambda v, r: coerce_float_wire(v, ddl_type=r.ddl_arg, engine=r.eng),
    "decimal": lambda v, r: coerce_decimal_wire(v, ddl_type=r.ddl_arg, engine=r.eng),
    "interval": lambda v, r: coerce_interval_wire(v, ddl_type=r.ddl_arg, engine=r.eng),
    "geography": lambda v, r: coerce_geography_wire(v, ddl_type=r.ddl_arg, engine=r.eng),
}


def normalize_sql_bind_value(
    value: Any,
    ddl_type: str,
    *,
    engine: str = "",
) -> Any:
    """Bind ``value`` for ``ddl_type`` (see ``_normalize_sql_bind_value_full``).

    An ordinary cell of a planned column is answered by
    ``services.cell_fastpath.fast_bind``: the same value the full bind returns
    for it, without the generic dispatch. Everything else — every refusal and
    every coercion — takes the full path.
    """
    if isinstance(value, str) and ddl_type and value:
        head = value[0]
        if head in "0+-" or head.isspace():
            from services.schema_inference import leading_zero_identifier
            from services.type_system import normalize_logical_type

            logical = normalize_logical_type(ddl_type)
            # YEAR '00' is the year 2000, not a code (MySQL two-digit year).
            if (
                logical in {"integer", "decimal"}
                and "YEAR" not in str(ddl_type).upper()
                and leading_zero_identifier(value)
            ):
                # '007' bound to a numeric column would store 7 (D467).
                token = value.strip()
                kind = "integer" if logical == "integer" else "decimal"
                raise ValueError(
                    f"Invalid {kind}: {token!r} keeps a leading zero; "
                    f"a {kind} column would drop it"
                )
    if ddl_type:
        fast = _cell_fastpath.fast_bind(value, ddl_type, engine)
        if fast is not _cell_fastpath.MISS:
            return fast
    return _normalize_sql_bind_value_full(value, ddl_type, engine=engine)


def _normalize_sql_bind_value_full(
    value: Any,
    ddl_type: str,
    *,
    engine: str = "",
) -> Any:
    """Route value through shared boolean/JSON/binary bind for ``ddl_type``.

    Temporal coercion stays in ``sql_temporal.coerce_sql_temporal`` — callers
    should apply that first (or via writer-specific helpers).

    Which coercion a column needs depends only on its DDL type and the
    destination engine, so that decision is compiled once per column by
    ``sql_bind_route.bind_route``. Only the two value-dependent rules stay here:
    temporal coercion and Oracle's zero-length-string-is-NULL storage rule.
    """
    handled, bound = _absent_sql_bind(value)
    if handled:
        return bound

    route = bind_route(ddl_type or "", engine)
    kind = route.kind
    # ENUM/SET bind on their member domain, ahead of any temporal read.
    if kind == "enum":
        return coerce_enum_wire(value, ddl_type=route.ddl_arg)
    if kind == "set":
        return coerce_set_wire(value, ddl_type=route.ddl_arg, as_list=route.pg_list)

    if route.is_temporal_candidate:
        temporal = coerce_sql_temporal(
            value,
            ddl_type,
            engine=route.eng,
        )
        if temporal is not value:
            return temporal

    # MySQL YEAR before the INTEGER collapse — string '0' → 2000 polarity.
    if kind == "year":
        return coerce_year_wire(value)
    # Oracle VARCHAR2/CHAR: a zero-length string is stored as NULL.
    if route.oracle_empty_is_null and isinstance(value, str) and value == "":
        return None

    handler = _BIND_DISPATCH.get(kind)
    if handler is None:
        # A text column has no temporal caster. An aware datetime bound as a
        # driver object is formatted without its offset, so the VARCHAR(64)
        # create-new stamp would store a wall clock (DEF-B-016). isoformat
        # keeps the offset. Naive values stay driver objects.
        if (
            type(value).__name__ == "datetime"
            and getattr(value, "tzinfo", None) is not None
        ):
            return value.isoformat()
        return unescape_wire_text(value)
    bound = handler(value, route)
    if kind in _JSON_DOCUMENT_KINDS:
        # D206: a native JSON type that re-encodes numbers (MySQL JSON doubles,
        # Snowflake VARIANT) must not store a different number than the source
        # wrote. Refused here, Validate's bind probe and the writer agree.
        from services.json_number_capacity import json_number_refusal

        refusal = json_number_refusal(bound, engine=route.eng, ddl_type=ddl_type)
        if refusal:
            raise ValueError(refusal)
    return unescape_wire_text(bound)


_JSON_DOCUMENT_KINDS = frozenset({"json", "array", "struct", "map"})


#: Engines whose binary floats store IEEE NaN and ±Infinity (DATA-8). MySQL,
#: SQL Server and SQLite (NaN becomes NULL) do not: there the bind refuses.
_NONFINITE_FLOAT_ENGINES = frozenset({"postgresql", "postgres", "oracle"})
