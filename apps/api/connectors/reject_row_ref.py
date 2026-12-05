"""How a job error names a rejected record: by position or id, never content.

Masking rule (D286 review, N2):

* A row number (an ``int`` row reference, a ``row_id`` field) is a position,
  shown as it is at any length.
* A record id is shown as it is only when it is an integer of up to 8 digits
  (a short surrogate key) or of 16-19 digits that fails the card check (a
  snowflake-style key). 9-15 digits can be an SSN (9), a national phone (10)
  or an E.164 number (up to 15): masked. A value any PII detector recognises
  (email, SSN, card, IP, phone) and every non-integer id are masked.
* A writer's reason is scanned as a whole for emails (any script: ``用户@例子.广告``),
  SSNs (``123-45-6789``, ``123 45 6789``), Luhn-valid card numbers, IBANs
  (country code + check digits that pass mod-97), IPv4/IPv6 addresses,
  formatted phones and bare 9-15 digit runs (unless a position word names
  them: ``row 123456789``), quoted or not. Type and column names and other
  text stay readable. The scan is linear in the text and reads at most
  ``_REASON_SCAN_MAX`` characters of it.

So a 9-15 digit key (an order id, an epoch in milliseconds) reads as masked in
a reason and an id; the hash is the same for the same value everywhere in a
deployment, so messages about one row still match, and the real value stays in
the quarantine ledger (docs/use/verification.md, "Masked values in reject
messages").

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
#: SSN printed with spaces (``123 45 6789``); the dashed form is a PII pattern.
_SSN_SPACED = re.compile(r"(?<![\w.])\d{3} \d{2} \d{4}(?![\w]|\.\d)")
#: IBAN candidate: country code, check digits, 11-30 alphanumerics (spaces
#: between groups allowed). Only a candidate that passes mod-97 is masked.
_IBAN = re.compile(r"(?<![A-Za-z0-9])[A-Z]{2}\d{2}(?: ?[A-Z0-9]){11,30}(?![A-Za-z0-9])")
#: Characters around an ``@``: a local part (``\w`` is any script) and a domain.
_LOCAL_CHARS = frozenset(".%+-")
_DOMAIN_CHARS = frozenset(".-")
_IPV6 = re.compile(r"(?<![\w:.])[0-9A-Fa-f]{0,4}(?::[0-9A-Fa-f]{0,4}){2,7}(?![\w:])")
#: Words before a number that make it a position, not a value.
_POSITION_BEFORE = re.compile(
    r"(?:row|rows|line|offset|position|index|partition|page|batch|chunk)\s*[#:=]?\s*$",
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
    if category == "email" or _is_email(probe):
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


def _is_email(text: str) -> bool:
    """``local@domain.tld`` in any script: a unicode local part and domain, and
    a top-level domain of two or more letters (``ann@bücher.de``, ``用户@例子.广告``)."""
    local, at, domain = text.partition("@")
    host, dot, tld = domain.rpartition(".")
    return bool(at and local and host and dot and len(tld) >= 2 and tld.isalpha()
                and all(c.isalnum() or c == "_" or c in _LOCAL_CHARS for c in local)
                and all(c.isalnum() or c == "_" or c in _DOMAIN_CHARS for c in host))


def _email_spans(text: str) -> list[tuple[int, int]]:
    """Every email in ``text``, found from its ``@`` outwards: linear (a regex
    that starts a local part at every word boundary is quadratic on ``a.a.a…``)."""
    spans: list[tuple[int, int]] = []
    floor = 0
    at = text.find("@")
    while at != -1:
        start = at
        while start > floor and (text[start - 1].isalnum() or text[start - 1] in "_.%+-"):
            start -= 1
        end = at + 1
        while end < len(text) and (text[end].isalnum() or text[end] in "_.-"):
            end += 1
        token = text[start:end].strip(".-")
        lead = start + text[start:end].index(token) if token else start
        if token and _is_email(token):
            spans.append((lead, lead + len(token)))
        floor = at + 1
        at = text.find("@", at + 1)
    return spans


def _iban_valid(compact: str) -> bool:
    if not 15 <= len(compact) <= 34:
        return False
    moved = compact[4:] + compact[:4]
    return int("".join(str(int(c, 36)) for c in moved)) % 97 == 1


def _iban_span(match: re.Match[str]) -> tuple[int, int] | None:
    """The longest prefix of the candidate that is a valid IBAN (a greedy match
    can run into the next word: ``DE89 3704 0044 0532 0130 00 AND``)."""
    raw = match.group(0)
    for cut in range(len(raw), 14, -1):
        if raw[cut - 1] != " " and _iban_valid(raw[:cut].replace(" ", "")):
            return match.start(), match.start() + cut
    return None


def _decimal_context(text: str, start: int, end: int) -> bool:
    """The match is only the digits of a decimal literal (``12345.6789``);
    bounded look-around keeps the scan linear."""
    from services.pii_guard import _is_decimal_literal

    lo, hi = max(0, start - 32), min(len(text), end + 32)
    while start > lo and (text[start - 1].isdigit() or text[start - 1] in ".-+"):
        start -= 1
    while end < hi and (text[end].isdigit() or text[end] in ".eE-+"):
        end += 1
    token = text[start:end].strip(".-+")
    return "." in token and _is_decimal_literal(token)


def _sensitive_spans(text: str) -> list[tuple[int, int]]:
    """Spans of ``text`` that hold a PII value (validated, not just shaped)."""
    from services.pii_guard import PII_PATTERNS

    spans = _email_spans(text)
    for label, pattern in PII_PATTERNS.items():
        if label == "email":
            continue  # _email_spans: any script, and linear
        for match in pattern.finditer(text):
            if label != "ip_address" and _decimal_context(text, *match.span()):
                continue
            if _pii_category(match.group(0)):
                spans.append(match.span())
    for match in _IPV6.finditer(text):
        if match.group(0).count(":") >= 2 and _pii_category(match.group(0)) == "ip_address":
            spans.append(match.span())
    spans.extend(m.span() for m in _SSN_SPACED.finditer(text))
    spans.extend(span for span in map(_iban_span, _IBAN.finditer(text)) if span)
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
    if not any(ch.isdigit() or ch == "@" for ch in text):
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
