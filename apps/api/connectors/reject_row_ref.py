"""How a job error names a rejected record: by position or id, never content."""

from __future__ import annotations

from typing import Any

#: Record identifiers an error may name, in preference order.
_REJECT_ROW_ID_FIELDS = ("_id", "id", "object_id", "row_id", "pk", "key")
_REJECT_ROW_REF_MAX = 64


def reject_row_ref(row: Any) -> Any:
    """Where a rejected record is, never what it holds.

    Readers (Kafka poison, CDC, preflight quarantine, shaping) put the whole
    record in ``row`` so the quarantine ledger can store it. Printed into a
    job error it leaked the record (a 1 MB poison payload into the error,
    notifications and logs) and made the error unbounded (D286 review). The
    error names the broker position or the record's id; the ledger keeps the
    content.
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
                return f"{field}={str(value)[:_REJECT_ROW_REF_MAX]}"
        return "in the quarantine ledger"
    text = str(row)
    return text if len(text) <= _REJECT_ROW_REF_MAX else text[:_REJECT_ROW_REF_MAX] + "…"
