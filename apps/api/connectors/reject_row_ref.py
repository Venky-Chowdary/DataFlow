"""How a job error names a rejected record: by position or id, never content.

Masking rule (D286 review, N2):

* A row number (an ``int`` row reference, a ``row_id`` field) is a position,
  shown as it is at any length.
* A record id is shown as it is only when it is an integer of up to 8 digits
  (a short surrogate key) or of 16-19 digits that fails the card check (a
  snowflake-style key). 9-15 digits can be an SSN (9), a national phone (10)
  or an E.164 number (up to 15): masked. A value any PII detector recognises
  (email, SSN, card, IP, phone) and every non-integer id are masked.
* A writer's reason is scanned as a whole for emails, SSNs, Luhn-valid card
  numbers, IPv4/IPv6 addresses, formatted phones and bare 9-15 digit runs
  (unless a position word names them: ``row 123456789``), quoted or not. Type
  and column names and other text stay readable.

A masked value keeps a hint and a keyed hash: an email its first letters and
top-level domain (``a***@e***.com``), anything else its first character
(``4***#1b4f0e``). The hash is an HMAC under a per-deployment key derived from
the secret vault's master key (``DATAFLOW_SECRETS_KEY``, HKDF, its own
purpose label), so the same value masks the same way across the deployment's
workers and restarts, and the short hash of a 9-digit SSN cannot be reversed
by hashing all 10^9 candidates without that key. Where the vault has no key
material the process uses a random key (stable for the process; a warning).
"""

from __future__ import annotations

import functools
import hashlib
import hmac
import logging
import re
import secrets
from typing import Any

_logger = logging.getLogger(__name__)

#: Record identifiers an error may name, in preference order.
_REJECT_ROW_ID_FIELDS = ("_id", "id", "object_id", "row_id", "pk", "key")
#: Fields that hold a row number (a position), never a value.
_ROW_NUMBER_FIELDS = frozenset({"row_id"})
_REJECT_ROW_REF_MAX = 64
_INTEGER = re.compile(r"-?\d{1,19}")
#: Raw reason text scanned; the summary keeps 180 characters of the result.
_REASON_SCAN_MAX = 2000
#: Bare digit runs that may be an SSN, a phone or an E.164 number.
_BARE_DIGITS = re.compile(r"(?<![\w.])\d{9,15}(?![\w]|\.\d)")
_IPV6 = re.compile(r"(?<![\w:.])[0-9A-Fa-f]{0,4}(?::[0-9A-Fa-f]{0,4}){2,7}(?![\w:])")
#: Words before a number that make it a position, not a value.
_POSITION_BEFORE = re.compile(
    r"(?:row|rows|line|offset|position|index|partition|page|batch|chunk|column)\s*[#:=]?\s*$",
    re.IGNORECASE,
)
_MASK_KEY_INFO = b"datawrap-reject-value-mask/v1"


@functools.lru_cache(maxsize=1)
def _mask_key() -> bytes:
    """The deployment's masking key (see the module docstring)."""
    try:
        from services.secret_vault import derive_subkey

        return derive_subkey(_MASK_KEY_INFO)
    except Exception as exc:  # noqa: BLE001 - masking must not hide the refusal
        _logger.warning("reject value mask: no vault key (%s); using a per-process key", exc)
        return secrets.token_bytes(32)


def _digest(text: str) -> str:
    return hmac.new(_mask_key(), text.encode("utf-8"), hashlib.sha256).hexdigest()[:6]


def _pii_category(text: str) -> str:
    from services.compliance_guard import pii_value_category

    try:
        return pii_value_category(text, bare_digit_phones=False)
    except Exception:  # noqa: BLE001 - masking must not hide the refusal
        return "value"


def _identifier_digits(text: str) -> bool:
    """9-15 digits: an SSN, a phone or an E.164 number may look like this."""
    return 9 <= len(text.lstrip("-")) <= 15


def mask_value(value: Any, *, row_number: bool = False) -> str:
    """A record id or cell value fit for a job error (D286 review).

    ``row_number``: the value is a position, shown as it is when it is an
    integer. Otherwise see the module docstring for what is shown.
    """
    text = str(value)
    probe = text.rstrip("…").rstrip(".").strip()
    category = _pii_category(probe)
    if not category and _INTEGER.fullmatch(probe) and (row_number or not _identifier_digits(probe)):
        return text
    if category == "email":
        local, _, domain = probe.partition("@")
        host, _, tld = domain.rpartition(".")
        return f"{local[:1]}***@{host[:1]}***.{tld}"
    return f"{probe[:1]}***#{_digest(probe)}"


def _reason_window(text: str) -> str:
    """The first ``_REASON_SCAN_MAX`` characters, never ending inside a token
    (a value cut in two would no longer match its pattern)."""
    if len(text) <= _REASON_SCAN_MAX:
        return text
    head = text[:_REASON_SCAN_MAX]
    cut = max(head.rfind(c) for c in " \t\n'\"`‘’“”,;")
    return head[:cut] + " …" if cut > 0 else "…"


def _sensitive_spans(text: str) -> list[tuple[int, int]]:
    """Spans of ``text`` that hold a PII value (validated, not just shaped)."""
    from services.pii_guard import PII_PATTERNS, _inside_decimal_literal

    spans: list[tuple[int, int]] = []
    for label, pattern in PII_PATTERNS.items():
        for match in pattern.finditer(text):
            if label != "email" and _inside_decimal_literal(match):
                continue
            if _pii_category(match.group(0)):
                spans.append(match.span())
    for match in _IPV6.finditer(text):
        if match.group(0).count(":") >= 2 and _pii_category(match.group(0)) == "ip_address":
            spans.append(match.span())
    for match in _BARE_DIGITS.finditer(text):
        if not _POSITION_BEFORE.search(text[max(0, match.start() - 16):match.start()]):
            spans.append(match.span())
    spans.sort(key=lambda s: (s[0], -s[1]))
    merged: list[tuple[int, int]] = []
    for start, end in spans:
        if merged and start < merged[-1][1]:
            merged[-1] = (merged[-1][0], max(end, merged[-1][1]))
        else:
            merged.append((start, end))
    return merged


def mask_reason(reason: Any) -> str:
    """A writer's reason with every PII value in it masked, quoted or not
    (see the module docstring). Bounded: at most ``_REASON_SCAN_MAX``
    characters are scanned, so a megabyte reason costs what 2 KB does."""
    text = _reason_window(str(reason or ""))
    if not any(ch.isdigit() or ch == "@" or ch == ":" for ch in text):
        return text
    out: list[str] = []
    last = 0
    for start, end in _sensitive_spans(text):
        out.append(text[last:start])
        out.append(mask_value(text[start:end]))
        last = end
    out.append(text[last:])
    return "".join(out)


def reject_row_ref(row: Any) -> Any:
    """Where a rejected record is, never what it holds.

    Readers (Kafka poison, CDC, preflight quarantine, shaping) put the whole
    record in ``row`` so the quarantine ledger can store it. Printed into a
    job error it leaked the record (a 1 MB poison payload into the error,
    notifications and logs) and made the error unbounded (D286 review). The
    error names the broker position, the row number, or the record's id,
    masked by the rule in the module docstring (``key=a***@e***.com``,
    ``id=1***#1b4f0e`` for a 9-digit id). The ledger keeps the content.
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
                shown = mask_value(str(value)[:_REJECT_ROW_REF_MAX], row_number=field in _ROW_NUMBER_FIELDS)
                return f"{field}={shown}"
        return "in the quarantine ledger"
    if isinstance(row, (list, tuple, set)):
        return "in the quarantine ledger"
    # An int row reference is the row's number; text is whatever the reader had.
    is_position = isinstance(row, int) and not isinstance(row, bool)
    return mask_value(str(row)[:_REJECT_ROW_REF_MAX], row_number=is_position)
