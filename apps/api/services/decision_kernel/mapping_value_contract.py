"""Digest the value-rewriting portions of an operator's mapping contract."""

from __future__ import annotations

import hashlib
import json
from typing import Any

_VALUE_FIELDS = (
    "transform", "transformation", "transforms", "engine_transform",
    "engineTransform", "transform_override", "suggested_transform",
    "llm_invented_transform", "user_override", "intentional_omit", "intentionalOmit",
    "code_crosswalk", "code_crosswalk_system",
)


def mapping_value_hash(mappings: list[Any] | None) -> str:
    def rows(items: list[Any]) -> list[dict[str, Any]]:
        result = []
        for item in items:
            if not isinstance(item, dict):
                raise ValueError("Decision mapping must be an object")
            row: dict[str, Any] = {
                "source": str(item.get("source") or "").strip(),
                "target": str(item.get("target") or "").strip(),
            }
            for name in _VALUE_FIELDS:
                if name in item and item[name] is not None:
                    row[name] = item[name]
            result.append(row)
        return sorted(result, key=lambda row: json.dumps(
            row, sort_keys=True, separators=(",", ":"), allow_nan=False,
        ))

    streams = getattr(mappings, "stream_value_maps", ())
    body = {
        "version": 1,
        "mappings": rows(list(mappings or [])),
        "streams": [
            {"name": name, "mappings": rows(stream_rows)}
            for name, stream_rows in streams
        ],
    }
    encoded = json.dumps(body, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()
