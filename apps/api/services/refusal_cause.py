"""A refusal's envelope names its real cause and the action that helps (D424).

Every 4xx used to render as ``platform.request_refused`` / "Request refused" /
"Check the values on the form, then try again." / ``retriable: false``, with
the cause only in ``detail.error``: a plan that timed out in preflight, a DNS
refusal, a Resume refused because the checkpoint is not safe (where Retry is
the remedy) and a tool error from ``/mcp/tools/call`` all told the operator to
re-edit a form that was already valid.

:func:`refusal_message` reads the cause out of a dict ``detail`` (``message``,
``error``, ``detail``, ``reason`` and any ``reasons``); :func:`refusal_envelope_fields`
picks the envelope's code from it: a known driver/connection cause by the
error taxonomy, a timeout (retriable), a 409 whose remedy is Retry, any other
409 (state, not input), else the generic refusal. A validation 422's list
``detail`` names each invalid field (:func:`field_errors_message`), so a signup
without a password says ``password is required``, not "Request refused".
"""

from __future__ import annotations

import re
from typing import Any

_TEXT_KEYS = ("message", "error", "detail", "reason")
_TIMED_OUT = re.compile(
    r"did not (?:finish|answer) within|timed out|took longer than|deadline exceeded|\btime limit\b", re.I
)
_USE_RETRY = re.compile(r"\buse retry\b|\bretry from (?:the )?start\b", re.I)


#: Fields one validation 422 names before "…and N more".
MAX_NAMED_FIELDS = 10
#: pydantic's prefix on a custom validator's text ("Value error, Invalid interval").
_RULE_PREFIX = re.compile(r"^\s*(?:Value error|Assertion failed),\s*", re.I)

#: Request parts FastAPI names first in a validation error's ``loc``.
_LOC_PARTS = frozenset({"body", "query", "path", "header", "cookie"})


def _field_name(loc: Any) -> str:
    """``["body", "mappings", 0, "source"]`` -> ``mappings[0].source``."""
    parts = list(loc) if isinstance(loc, (list, tuple)) else [loc]
    if parts and str(parts[0]) in _LOC_PARTS:
        parts = parts[1:]
    name = ""
    for part in parts:
        if isinstance(part, int):
            name += f"[{part}]"
        else:
            name += f".{part}" if name else str(part)
    return name


def without_submitted_value(msg: str, value: Any) -> str:
    """``msg`` with the submitted string ``value`` cut out where it is quoted (SEC-8).

    pydantic's own rule texts never quote the input ("String should have at
    least 12 characters", "Input should be 'hourly', 'daily' or 'weekly'").
    A custom validator's text ("Value error, Invalid interval '<value>'") can,
    so only those texts are touched, and only the quoted copy (its ``repr``):
    a word or a bound of the rule that matches the value is left alone.
    """
    if not isinstance(value, str) or not value.strip() or not msg:
        return msg
    if not _RULE_PREFIX.match(msg):
        return msg
    for quoted in dict.fromkeys((repr(value), f"'{value}'", f'"{value}"')):
        msg = msg.replace(quoted, "the submitted value")
    return msg


def field_errors_message(errors: Any) -> str:
    """One sentence naming each invalid field of a validation 422, missing ones first.

    Each item is a FastAPI/pydantic error (``loc``, ``msg``, ``type``): the
    field and the rule are named, the first :data:`MAX_NAMED_FIELDS` of them,
    then how many more. The app's validation handler has already cut the
    submitted value from each rule's text (SEC-8). ``""`` when ``errors`` is
    not such a list.
    """
    if not isinstance(errors, list):
        return ""
    missing: list[str] = []
    invalid: list[str] = []
    for err in errors:
        if not isinstance(err, dict) or "loc" not in err:
            continue
        field = _field_name(err.get("loc")) or "the request body"
        if str(err.get("type") or "") == "missing":
            phrase = f"{field} is required"
            if phrase not in missing:
                missing.append(phrase)
            continue
        rule = _RULE_PREFIX.sub("", str(err.get("msg") or "")).strip().rstrip(".")
        phrase = f"{field}: {rule or 'is not valid'}"
        if phrase not in invalid:
            invalid.append(phrase)
    phrases = missing + invalid
    if not phrases:
        return ""
    # 5,000 bad rows named every one (294K characters in one message).
    shown = phrases[:MAX_NAMED_FIELDS]
    more = len(phrases) - len(shown)
    tail = f"; …and {more} more" if more else ""
    return f"The request was not accepted: {'; '.join(shown)}{tail}."


def refusal_message(raw: Any, status: int) -> str:
    """The cause text of an HTTP error ``detail`` (str, a dict carrying one, or field errors)."""
    if isinstance(raw, str) and raw.strip():
        return raw
    named = field_errors_message(raw)
    if named:
        return named
    if isinstance(raw, dict):
        texts = [str(raw.get(k)).strip() for k in _TEXT_KEYS if isinstance(raw.get(k), str) and raw.get(k).strip()]
        # A sentence beats a code-like token ("error": "data_residency").
        text = next((t for t in texts if " " in t), texts[0] if texts else str(raw.get("code") or ""))
        reasons = raw.get("reasons")
        if isinstance(reasons, list):
            extra = [str(r).strip() for r in reasons if isinstance(r, str) and r.strip() and str(r).strip() not in text]
            if extra:
                text = f"{text.rstrip('.')}: {'; '.join(extra)}" if text else "; ".join(extra)
        if text:
            return text
    return "Request refused" if status < 500 else "Something went wrong"


def refusal_envelope_fields(status: int, message: str) -> dict[str, Any]:
    """``code``, ``title``, ``action`` and ``retriable`` for a 4xx (not 404) refusal of ``message``."""
    from services.error_taxonomy import TEMPLATES, classify

    text = str(message or "")
    if status not in (401, 403):
        found = classify(text, fallback=False)
        if found is not None and found.code in TEMPLATES and found.code != "unclassified":
            return {"code": found.code, "title": found.title, "action": dict(found.action),
                    "retriable": found.retriable}
    if _TIMED_OUT.search(text):
        code = "platform.step_timed_out"
    elif status == 409:
        code = "platform.use_retry" if _USE_RETRY.search(text) else "platform.state_conflict"
    else:
        code = "platform.request_refused"
    tpl = TEMPLATES[code]
    return {"code": code, "title": tpl.title, "action": {"label": tpl.action, "ui": tpl.ui, "api": tpl.api},
            "retriable": tpl.retriable}
