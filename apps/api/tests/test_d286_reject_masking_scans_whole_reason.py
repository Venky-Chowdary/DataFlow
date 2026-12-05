"""D286 review r4 (N2 hardening) — reject text masks PII wherever it sits.

bb2345703 masked a reason's value only when the whole of one ``'...'`` or
``"..."`` segment of at most 200 characters was PII. Reviewer probe leaks: an
unquoted value (``value 123-45-6789 does not match``), a value inside text in
quotes (``'contact ann.lee@example.com now'``), an apostrophe inside the value
(``'O'Brien ann.lee@...'``), backtick and curly quotes, a quoted value over 200
characters, two addresses in one quote, JSON, Elasticsearch's ``Preview of
field's value: '...'`` (the apostrophe in "field's" shifted the pairing), and a
quoted bare 10-digit phone. Ids: a bare 9-digit (SSN) or 10-digit (phone) id
was printed as an integer key. The hash was a plain SHA-256: the six hex
characters of a 9-digit SSN could be reversed by hashing all 10^9 candidates.

Now the reason is scanned as a whole, ids follow a documented digit-count rule
(``connectors.reject_row_ref`` docstring), and the hash is an HMAC under a
per-deployment key derived from the secret vault's master key.
"""

from __future__ import annotations

import hashlib
import time

import pytest

import connectors.reject_row_ref as ref_mod
from connectors.reject_row_ref import mask_reason, mask_value, reject_row_ref
from connectors.writer_common import summarize_reject_findings

_SECRETS = ("ann.lee@example.com", "ANN.LEE@EXAMPLE.COM", "bob@example.com", "123-45-6789",
            "4111111111111111", "4155550100", "10.1.2.3", "2001:db8::1", "415) 555-0100")


@pytest.mark.parametrize("reason", [
    "Incorrect integer value: 'contact ann.lee@example.com now' for column `id` at row 1",
    "Data too long for column 'note' at row 1: value ann.lee@example.com",
    "value 123-45-6789 does not match type INT",
    "Invalid integer: 'O'Brien ann.lee@example.com'",
    "Invalid integer: '" + "ann.lee@example.com " + "x" * 210 + "'",
    "failed to parse field [age] of type [long]; Preview of field's value: 'ann.lee@example.com'",
    "Invalid integer: '4155550100'",
    "Invalid integer: `ann.lee@example.com`",
    "Invalid integer: ‘ann.lee@example.com’",
    "Invalid integer: 'ANN.LEE@EXAMPLE.COM'",
    "Invalid integer: 'ann.lee@example.com, bob@example.com'",
    "Invalid JSON: '{\"email\": \"ann.lee@example.com\"}'",
    "Invalid integer: '4111111111111111'",
    "invalid input syntax for type inet: host 10.1.2.3 and 2001:db8::1",
    "phone (415) 555-0100 too long",
    "Invalid integer: 'O'Brien" + " x" * 1200 + " ann.lee@example.com'",  # past the scan window
])
def test_a_reason_masks_every_pii_value_in_it(reason):
    text = summarize_reject_findings([{"column": "c", "row": 5, "reason": reason}])
    leaked = [s for s in _SECRETS if s in text]
    assert not leaked, text


@pytest.mark.parametrize("reason,kept", [
    ("Invalid integer: 'abc' for 'INTEGER'", "Invalid integer: 'abc' for 'INTEGER'"),
    ("Invalid date: '1980-01-02'", "Invalid date: '1980-01-02'"),
    ("Out of range value for column 'qty' at row 123456789", "at row 123456789"),
    ("Data too long for column 'note' at row 7", "Data too long for column 'note' at row 7"),
    ("numeric field overflow: 12345.6789 needs precision 8", "12345.6789"),
])
def test_a_reason_keeps_what_is_not_pii(reason, kept):
    """Type names, column names, dates, positions and amounts stay readable."""
    assert kept in mask_reason(reason)


@pytest.mark.parametrize("row,shown", [
    ({"id": 42}, "id=42"),
    ({"id": "12345678"}, "id=12345678"),  # up to 8 digits: a short surrogate key
    ({"id": "9999999999999999999"}, "id=9999999999999999999"),  # 19 digits, not a card
    ({"row_id": 123456789}, "row_id=123456789"),  # a row number at any length
    (1234567890, "1234567890"),  # an int row reference is the row's number
])
def test_short_keys_and_row_numbers_stay_readable(row, shown):
    assert reject_row_ref(row) == shown


@pytest.mark.parametrize("row,value", [
    ({"id": "123456789"}, "123456789"),  # 9 digits: an SSN without dashes
    ({"id": 123456789}, "123456789"),
    ({"key": "4155550100"}, "4155550100"),  # 10 digits: a national phone
    ({"pk": "14155550100"}, "14155550100"),  # E.164
    ({"_id": "441234567890123"}, "441234567890123"),  # 15 digits
    ("123456789", "123456789"),  # text, not a row number
    ({"id": "2001:db8::1"}, "2001:db8::1"),
])
def test_identifier_shaped_ids_are_masked(row, value):
    ref = reject_row_ref(row)
    assert value not in ref and "***#" in ref, ref
    assert reject_row_ref(row) == ref  # stable


def test_the_mask_hash_is_keyed_per_deployment(monkeypatch):
    """Not a bare SHA-256 of the value, the same under one deployment key, and
    different under another."""
    monkeypatch.setenv("DATAFLOW_SECRETS_KEY", "deployment-one-passphrase")
    monkeypatch.delenv("DATAWRAP_SECRETS_KEY", raising=False)
    ref_mod._mask_key.cache_clear()
    try:
        first = mask_value("123-45-6789")
        assert first == mask_value("123-45-6789")
        assert first[-6:] != hashlib.sha256(b"123-45-6789").hexdigest()[:6]
        monkeypatch.setenv("DATAFLOW_SECRETS_KEY", "deployment-two-passphrase")
        ref_mod._mask_key.cache_clear()
        assert mask_value("123-45-6789") != first
        monkeypatch.setenv("DATAFLOW_SECRETS_KEY", "deployment-one-passphrase")
        ref_mod._mask_key.cache_clear()
        assert mask_value("123-45-6789") == first
    finally:
        ref_mod._mask_key.cache_clear()


@pytest.mark.parametrize("shape", ["a.", "1 ", "1-", "a@", "a:", "1.1.1.1 ", "123-45-6789 ",
                                   "ann.lee@example.com ", "'x' "])
def test_masking_a_megabyte_reason_is_bounded(shape):
    text = shape * (1_000_000 // len(shape))
    start = time.perf_counter()
    out = mask_reason(text)
    assert time.perf_counter() - start < 1.0
    assert len(out) <= 3 * ref_mod._REASON_SCAN_MAX  # a mask can be longer than its value
    assert "123-45-6789" not in out and "ann.lee" not in out


# ------------------------------------------------------------- r6 low items


@pytest.mark.parametrize("reason,secret", [
    ("Out of range value for column 123456789", "123456789"),  # (a) "column" names no position
    ("value 123 45 6789 does not match type INT", "123 45 6789"),  # (b) spaced SSN
    ("Invalid integer: 'DE89370400440532013000'", "DE89370400440532013000"),  # (c) IBAN, compact
    ("account DE89 3704 0044 0532 0130 00 AND more", "DE89 3704 0044 0532 0130 00"),  # (c) grouped
    ("Invalid integer: GB82WEST12345698765432", "GB82WEST12345698765432"),  # (c) letters inside
    ("Invalid integer: '用户@例子.广告'", "用户@例子.广告"),  # (d) non-Latin email
    ("value ann@bücher.de rejected", "ann@bücher.de"),  # (d)
    ("Invalid integer: 'ünal.öz@örnek.com.tr'", "ünal.öz@örnek.com.tr"),  # (d)
])
def test_r6_reason_gaps_are_masked(reason, secret):
    out = mask_reason(reason)
    assert secret not in out, out


def test_r6_a_masked_non_latin_email_keeps_the_email_shape():
    assert mask_reason("value 用户@例子.广告 rejected") == "value 用***@例***.广告 rejected"


@pytest.mark.parametrize("text", [
    "Invalid integer: 'DE00370400440532013000'",  # IBAN shape, mod-97 fails: a code
    "Invalid value 'AB12CDEFGHIJKLMNOP' for 'sku'",
    "Invalid integer: 'SKU-2024-000123'",
    "batch GB82 3 of 4",
    "Out of range value for column 'qty' at row 123456789",
])
def test_r6_ordinary_codes_and_positions_stay_readable(text):
    assert mask_reason(text) == text


@pytest.mark.parametrize("shape", ["a.", "a@", "@a.", "1 ", "1.", "DE89 ", "123 45 ", "a.b@"])
def test_r6_the_span_scan_is_linear(shape):
    """Not just bounded by the window: the scan itself grows linearly."""
    small = shape * (20_000 // len(shape))
    large = shape * (200_000 // len(shape))
    t_small = min(_timed(ref_mod._sensitive_spans, small) for _ in range(3))
    t_large = _timed(ref_mod._sensitive_spans, large)
    assert t_large < 30 * t_small + 0.05, (shape, t_small, t_large)


def _timed(fn, arg):
    start = time.perf_counter()
    fn(arg)
    return time.perf_counter() - start
