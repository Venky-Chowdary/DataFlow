"""D94 — value-only PII detection finds passport numbers, with few false positives.

Verify sweep (4871b9699): a table with neutral column names (c_a..c_h) whose
values were emails, phones, IPs, passport numbers (``K1234567``), card numbers
and SSNs was held for review, but ``c_d`` (passport numbers) was not named:
a bare passport number was judged per value, where it is indistinguishable
from a SKU, so only the column name or an MRZ line could flag it.

A column is passport-shaped by value when 80% of its sampled values are 1-2
letters + 6-8 digits, distinct, and not a near-consecutive run. With people's
identifiers by content in the table (email/phone/IP/SSN/card), three such
values from two letter series are a medium "possible passport" advisory (QA's
table above has three: the second review found 5 values / 3 series had stopped
flagging it). High risk needs at least five values from three series and a
travel-document column name (``doc_no``) or a passport MRZ in the table
(review of 720560bc4: booking refs, ticket codes, plates and member codes were
held as high-risk passports). Random IDs, SKUs and order
numbers stay clean, also beside an email column.

Cosmetic: ``ip_address`` is no longer also tagged a postal ``address``; the
direct-identifier hold names SSN / passport / card columns too (they already
force review on their own; the count and its label now include them).
"""

from __future__ import annotations

import sqlite3
import uuid

import pytest

import services.config  # noqa: F401 - built before the harness blanks DATAFLOW_SEED_DEMO
from services.compliance_guard import detect_pii_fields, score_compliance_risk
from tests import r4_route_harness as h

_COLS = ["id", "c_a", "c_b", "c_c", "c_d", "c_e", "c_f", "c_g", "c_h"]
_ROWS = [  # QA's original table: three passports, three series (D94 review)
    (1, "alice@example.com", "+1 415 555 0100", "192.168.1.20", "K1234567",
     "call me on +1 415 555 0100 or mail alice@example.com", "4111111111111111", "123-45-6789",
     "2001:db8::1"),
    (2, "bob@example.org", "(212) 555-0199", "10.0.0.7", "X9876543",
     "reach bob@example.org", "5500005555555559", "078-05-1120", "fe80::1"),
    (3, "carol@example.net", "+44 20 7946 0958", "8.8.8.8", "P1234567",
     "ip was 8.8.8.8", "340000000000009", "219-09-9999", "2001:4860:4860::8888"),
    (4, None, None, None, None, None, None, None, None),
]


def _rows(cols, rows):
    return [dict(zip(cols, r)) for r in rows]


def test_passport_numbers_under_a_neutral_name_are_a_possible_passport():
    """Values only (review of 720560bc4): a medium "possible passport"
    finding and a non-blocking advisory, never high risk on the shape."""
    report = detect_pii_fields(_COLS, _rows(_COLS, _ROWS))
    assert report["field_risk"]["c_d"] == ["possible_passport"], report["field_risk"]
    assert "c_d" not in report["high_risk_fields"]
    (evidence,) = report["field_evidence"]["c_d"]
    assert evidence["rule"] == "sample_value" and evidence["shape"] == "passport_number"
    (advisory,) = [a for a in report["advisories"] if a.get("column") == "c_d"]
    assert advisory["category"] == "possible_passport" and advisory["risk"] == "medium"
    assert advisory["blocking"] is False
    # Every other neutral column is flagged by its values as before.
    expect = {"c_a": "email", "c_b": "phone", "c_c": "ip_address", "c_f": "pci_pan",
              "c_g": "ssn", "c_h": "ip_address"}
    for col, cat in expect.items():
        assert cat in report["field_risk"][col], (col, report["field_risk"].get(col))


_PEOPLE = ["ann@example.com", "ben@example.org", "cid@example.net", "dee@example.io",
           "eve@example.com", "fay@example.org"]


@pytest.mark.parametrize("codes", [
    # random alphanumeric IDs
    ["K7F3Q9Z2", "A1B2C3D4", "9QX7ZK21", "ZZ19AB77", "Q0W9E8R7", "M3N4B5V6"],
    [uuid.UUID(int=i * 7919).hex[:8].upper() for i in range(1, 7)],
    # SKUs: one series, or repeated across order lines
    ["SK100234", "SK100977", "SK204511", "SK309812", "SK410023", "SK511876"],
    ["AB123456", "AB123456", "CD654321", "CD654321", "AB123456", "CD654321"],
    ["SKU-1002", "SKU-1003", "SKU-2001", "SKU-2002", "SKU-3001", "SKU-3002"],
    # order / invoice numbers: a near-consecutive run, even across two series
    ["SO100001", "SO100002", "SO100003", "SO100004", "SO100005", "SO100006"],
    ["A1000101", "B1000102", "A1000103", "B1000104", "A1000105", "B1000106"],
    ["ORD-2024-0001", "ORD-2024-0002", "ORD-2024-0003", "ORD-2024-0004", "ORD-2024-0005", "ORD-2024-0006"],
    # too few values to judge a column
    ["K1234567", "X9876543", None, None, None, None],
    # only half the column has the shape
    ["K1234567", "X9876543", "P1234567", "pending", "n/a", "unknown"],
])
def test_codes_beside_an_email_column_are_not_passports(codes):
    cols = ["id", "contact", "c_x"]
    rows = [{"id": i, "contact": e, "c_x": c} for i, (e, c) in enumerate(zip(_PEOPLE, codes))]
    report = detect_pii_fields(cols, rows)
    cats = report["field_risk"].get("c_x", [])
    assert "passport" not in cats and "possible_passport" not in cats, (codes, report["field_risk"])


def test_passport_shaped_codes_without_identifier_context_are_not_flagged():
    cols = ["id", "product", "ref"]
    rows = [{"id": 1, "product": "Widget", "ref": "K1234567"},
            {"id": 2, "product": "Gadget", "ref": "X9876543"},
            {"id": 3, "product": "Gizmo", "ref": "P1234567"}]
    assert detect_pii_fields(cols, rows)["field_risk"] == {}


def test_ip_address_column_is_not_a_postal_address():
    for name in ("ip_address", "ipaddress", "remote_address", "client_ip_address"):
        cats = detect_pii_fields([name], [])["field_risk"].get(name, [])
        assert "address" not in cats and "ip_address" in cats, (name, cats)
    for name in ("address", "home_address", "billing_address_line1", "street"):
        assert "address" in detect_pii_fields([name], [])["field_risk"][name], name


def test_direct_identifier_hold_counts_ssn_passport_and_card_columns():
    out = score_compliance_risk(_COLS, _rows(_COLS, _ROWS))
    assert out["requires_review"] is True
    # c_d is a possible passport by values only: not a direct identifier.
    assert out["direct_identifier_columns"] == ["c_a", "c_b", "c_c", "c_e", "c_f", "c_g", "c_h"]
    assert out["review_reason"].startswith(
        "direct identifiers (email/phone/IP/SSN/card number) in 7 of 9 column(s): "
    ), out["review_reason"]
    corroborated = [c if c != "c_d" else "doc_no" for c in _COLS]
    # Three values are advisory evidence only, whatever the name says.
    out = score_compliance_risk(corroborated, _rows(corroborated, _ROWS))
    assert "doc_no" not in out["direct_identifier_columns"]
    # Five values from five series under a travel-document name: a passport.
    five = _ROWS[:3] + [
        (5, "dave@example.io", "+1 646 555 0123", "172.16.4.9", "M4455667",
         "dave@example.io", "4012888888881881", "321-54-9876", "2001:db8::2"),
        (6, "erin@example.com", "+1 312 555 0144", "10.1.2.3", "Z8899001",
         "erin@example.com", "6011111111111117", "456-12-7890", "2001:db8::3"),
    ]
    out = score_compliance_risk(corroborated, _rows(corroborated, five))
    assert "doc_no" in out["direct_identifier_columns"]
    assert out["review_reason"].startswith(
        "direct identifiers (email/phone/IP/SSN/passport/card number) in 8 of 9 column(s): "
    ), out["review_reason"]


@pytest.fixture
def client(tmp_path, monkeypatch):
    h.isolate(tmp_path, monkeypatch)
    root = tmp_path / "sqlite"
    root.mkdir()
    monkeypatch.setenv("DATAFLOW_SQLITE_ROOT", str(root))
    from fastapi.testclient import TestClient
    from src.main import app

    with TestClient(app) as c:
        c.sqlite_root = root  # type: ignore[attr-defined]
        yield c


def test_strict_plan_names_the_passport_column_found_by_value(client):
    """QA's route: MCP start_transfer (plan + strict preflight), SQLite -> SQLite."""
    from services.connector_store import create_connector

    token = uuid.uuid4().hex[:8]
    src_db, dst_db = str(client.sqlite_root / "src.db"), str(client.sqlite_root / "dst.db")
    table = f"cc94v_{token}"
    with sqlite3.connect(src_db) as conn:
        conn.execute(f'CREATE TABLE "{table}" (id INTEGER PRIMARY KEY, '  # nosec B608
                     + ", ".join(f"{c} TEXT" for c in _COLS[1:]) + ")")
        conn.executemany(f'INSERT INTO "{table}" VALUES ({", ".join("?" * len(_COLS))})', _ROWS)  # nosec B608
    src = create_connector({"name": f"d94-s-{token}", "type": "sqlite", "role": "source",
                            "workspace_id": "", "ssl": False, "database": src_db})
    dst = create_connector({"name": f"d94-d-{token}", "type": "sqlite", "role": "destination",
                            "workspace_id": "", "ssl": False, "database": dst_db})
    ok, staged = h.mcp_call(client, "start_transfer", {
        "source_connector_id": src.id, "source_table": table,
        "dest_connector_id": dst.id, "dest_table": table + "_out",
        "sync_mode": "full_refresh_overwrite", "validation_mode": "strict", "primary_key": "id"})
    text = " ".join(str(b) for b in h.blockers_of(staged)) + " " + str(staged)
    assert "PII/compliance review required" in text, text[:2000]
    assert "c_d (possible_passport by sample value)" in text, text[:3000]
    assert "c_f (pci_pan by sample value)" in text, text[:3000]
