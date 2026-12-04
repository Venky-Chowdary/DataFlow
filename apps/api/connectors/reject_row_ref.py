"""How a job error names a rejected record: by position or id, never content."""

from __future__ import annotations

import hashlib
import re
from typing import Any

#: Record identifiers an error may name, in preference order.
_REJECT_ROW_ID_FIELDS = ("_id", "id", "object_id", "row_id", "pk", "key")
_REJECT_ROW_REF_MAX = 64
#: A surrogate key shown as it is: an integer, which names no one (unless a
#: PII detector says it is a card number).
_NUMERIC_ID = re.compile(r"-?\d{1,19}")
#: A quoted cell value inside a writer's reason (``Invalid integer: '...'``).
_QUOTED = re.compile(r"""(['"])([^'"\n]{1,200})\1""")
#: Raw reason text read before masking; the summary keeps 180 characters.
_REASON_SCAN_MAX = 2000


def _pii_category(text: str) -> str:
    from services.compliance_guard import pii_value_category

    try:
        return pii_value_category(text, bare_digit_phones=False)
    except Exception:  # noqa: BLE001 - masking must not hide the refusal
        return "value"


def mask_value(value: Any) -> str:
    """A record id or cell value fit for a job error (D286 review).

    An integer surrogate key stays as it is. An email keeps its first letters
    and top-level domain (``a***@e***.com``); anything else keeps its first
    character and a short hash, so two errors about the same value still match
    without either showing it (``4***#1b4f0e``, ``O***#c2a9d1``).
    """
    text = str(value)
    probe = text.rstrip("…").rstrip(".").strip()
    category = _pii_category(probe)
    if not category and _NUMERIC_ID.fullmatch(probe):
        return text
    if category == "email":
        local, _, domain = probe.partition("@")
        host, _, tld = domain.rpartition(".")
        return f"{local[:1]}***@{host[:1]}***.{tld}"
    return f"{probe[:1]}***#{hashlib.sha256(probe.encode('utf-8')).hexdigest()[:6]}"


def mask_reason(reason: Any) -> str:
    """A writer's reason with every quoted value a PII detector recognises
    (email, card number, SSN, phone, IP) masked. Type names, column names and
    other quoted text stay readable: a reason cannot tell them from a value."""

    def _one(match: re.Match[str]) -> str:
        inner = match.group(2)
        if not _pii_category(inner.rstrip("…").rstrip(".").strip()):
            return match.group(0)
        return f"{match.group(1)}{mask_value(inner)}{match.group(1)}"

    return _QUOTED.sub(_one, str(reason or "")[:_REASON_SCAN_MAX])


def reject_row_ref(row: Any) -> Any:
    """Where a rejected record is, never what it holds.

    Readers (Kafka poison, CDC, preflight quarantine, shaping) put the whole
    record in ``row`` so the quarantine ledger can store it. Printed into a
    job error it leaked the record (a 1 MB poison payload into the error,
    notifications and logs) and made the error unbounded (D286 review). The
    error names the broker position, the row number, or the record's id —
    masked unless it is an integer surrogate key (``key=a***@e***.com``,
    ``id=4***#1b4f0e`` for a card number). The ledger keeps the content.
    """
    if row is None or row == "":
        return None
    if isinstance(row, dict):
        if row.get("_kafka_offset") not in (None, ""):
            # Words, not "topic[0]@7": the job-error scrubber reads "[0]" as an
            # IPv6 literal and printed "topicthe host@7".
            topic = str(row.get("_kafka_topic") or "?")[:_REJECT_ROW_REF_MAX]
            return (f"topic {topic} partition {row.get('_kafka_partition') or 0} "
                    f"offset {row.get('_kafka_offset')}")
        for field in _REJECT_ROW_ID_FIELDS:
            value = row.get(field)
            if value not in (None, "") and not isinstance(value, (dict, list)):
                return f"{field}={mask_value(str(value)[:_REJECT_ROW_REF_MAX])}"
        return "in the quarantine ledger"
    if isinstance(row, (list, tuple, set)):
        return "in the quarantine ledger"
    return mask_value(str(row)[:_REJECT_ROW_REF_MAX])
