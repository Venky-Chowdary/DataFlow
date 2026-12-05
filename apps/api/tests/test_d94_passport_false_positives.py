"""D94 review (720560bc4) — passport-shaped codes are not passports by shape.

The reviewer's probe (``probe_d94.py``) flagged as high-risk passports, each
forcing a PII review hold: airline booking references (``LH482913``) beside an
email, neutral-named ticket codes (``TK482913``), vehicle plates
(``MH120934``) and membership codes (``GM482913``) beside a phone.

Now:
* a values-only match is a medium ``possible_passport`` finding plus a
  non-blocking advisory, never a hold by itself;
* high risk needs a travel-document column name (``doc_no``) or a passport
  MRZ in the table in addition to the values;
* columns named like ref / booking / order / ticket / plate / sku / member /
  invoice are never passport candidates;
* evidence floor: the advisory needs at least 3 passport-shaped values from
  at least 2 issuing-series prefixes (QA's original 3-value table, second
  review); high risk needs at least 5 values from at least 3 prefixes.

Stated limits (docs/migration-rules.md): US 9-digit and single-series
passports are not detected by value, lowercase values are not matched, and a
values-only match needs people's identifiers by content in the same table.
"""

from __future__ import annotations

import random

import pytest

from services.compliance_guard import detect_pii_fields, score_compliance_risk

_PEOPLE = ["ann@example.com", "ben@example.org", "cid@example.net", "dee@example.io",
           "eve@example.com", "fay@example.org"]
_PHONES = ["+1 415 555 0100", "(212) 555-0199", "+44 20 7946 0958", "+1 646 555 0123",
           "+1 312 555 0144", "+1 202 555 0175"]
_PASSPORTS = ["K1234567", "X9876543", "P1234567", "M4455667", "Z8899001", "J3141592"]
#: ICAO 9303 specimen, line 1 per person (TD3).
_MRZ1 = [f"P<UTO{s}<<{g}<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<"[:44] for s, g in
         [("ERIKSSON", "ANNA"), ("LEE", "BEN"), ("RUIZ", "CID"), ("OLA", "DEE"), ("KIM", "EVE"),
          ("MOE", "FAY")]]


def _table(cols, columns):
    return [dict(zip(cols, vals)) for vals in zip(*columns)]


def _verdict(cols, columns):
    rows = _table(cols, columns)
    return detect_pii_fields(cols, rows), score_compliance_risk(cols, rows)


@pytest.mark.parametrize("cols, columns, code_col", [
    (["id", "contact", "booking_ref"],
     [range(6), _PEOPLE, ["LH482913", "BA193847", "AF572910", "KL230498", "UA781203", "DL904512"]],
     "booking_ref"),
    (["id", "owner_email", "plate"],
     [range(6), _PEOPLE, ["MH120934", "DL458812", "KA039921", "TN775501", "GJ610248", "UP903317"]],
     "plate"),
    (["id", "phone", "member_no"],
     [range(6), _PHONES, ["GM482913", "SL193847", "GM572910", "BR230498", "SL781203", "GM904512"]],
     "member_no"),
    (["id", "contact", "ticketNumber"],
     [range(6), _PEOPLE, ["TK482913", "QR193847", "EK572910", "TK230498", "QR781203", "EK904512"]],
     "ticketNumber"),
    (["id", "contact", "order_code"],
     [range(6), _PEOPLE, _PASSPORTS], "order_code"),
    (["id", "contact", "invoice_id"],
     [range(6), _PEOPLE, _PASSPORTS], "invoice_id"),
    (["id", "contact", "sku"],
     [range(6), _PEOPLE, _PASSPORTS], "sku"),
    (["id", "contact", "reference"],
     [range(6), _PEOPLE, _PASSPORTS], "reference"),
], ids=["booking_ref", "plate", "member_no", "ticket", "order", "invoice", "sku", "reference"])
def test_lookalike_code_columns_are_not_passports(cols, columns, code_col):
    report, score = _verdict(cols, columns)
    assert code_col not in report["field_risk"], report["field_risk"]
    assert not report["high_risk_fields"], report["high_risk_fields"]
    assert score["requires_review"] is False, score
    assert not [a for a in report["advisories"] if a.get("column") == code_col]


def test_neutral_ticket_codes_are_a_medium_advisory_not_a_hold():
    cols = ["id", "c_a", "c_b"]
    columns = [range(6), _PEOPLE,
               ["TK482913", "QR193847", "EK572910", "TK230498", "QR781203", "EK904512"]]
    report, score = _verdict(cols, columns)
    assert report["field_risk"]["c_b"] == ["possible_passport"]
    assert report["high_risk_fields"] == []
    assert report["risk_level"] == "medium"
    (advisory,) = report["advisories"]
    assert advisory == {**advisory, "column": "c_b", "category": "possible_passport",
                        "risk": "medium", "blocking": False}
    assert "booking reference, ticket, plate or member code" in advisory["note"]
    assert score["requires_review"] is False
    assert score["direct_identifier_columns"] == ["c_a"]
    assert score["advisories"] == report["advisories"]


@pytest.mark.parametrize("name", ["doc_no", "travel_no", "pp_number", "idDocNumber"])
def test_a_travel_document_name_makes_the_values_a_passport(name):
    cols = ["id", "contact", name]
    report, score = _verdict(cols, [range(6), _PEOPLE, _PASSPORTS])
    assert report["field_risk"][name] == ["passport"], report["field_risk"]
    assert name in report["high_risk_fields"]
    (evidence,) = report["field_evidence"][name]
    assert evidence["corroborated_by"] == "column_name"
    assert score["requires_review"] is True


def test_an_mrz_in_the_table_makes_the_values_a_passport():
    cols = ["id", "c_m", "c_d"]
    report, score = _verdict(cols, [range(6), _MRZ1, _PASSPORTS])
    assert "passport" in report["field_risk"]["c_m"], report["field_risk"]
    assert report["field_risk"]["c_d"] == ["passport"], report["field_risk"]
    (evidence,) = report["field_evidence"]["c_d"]
    assert evidence["corroborated_by"] == "mrz_in_table"
    assert "c_d" in report["high_risk_fields"]
    assert score["requires_review"] is True


@pytest.mark.parametrize("codes", [
    _PASSPORTS[:2],  # 2 values: under the advisory floor of 3
    ["K1234567", "K9876543", "K5647382"],  # 3 values, 1 prefix
], ids=["two_values", "one_prefix"])
def test_evidence_floor(codes):
    cols = ["id", "contact", "c_d"]
    report, _score = _verdict(cols, [range(len(codes)), _PEOPLE, codes])
    assert "c_d" not in report["field_risk"], report["field_risk"]


@pytest.mark.parametrize("codes", [
    _PASSPORTS[:3],  # QA's three values, three series
    ["K1234567", "X9876543", "K7654321"],  # 3 values, 2 prefixes
    _PASSPORTS[:4],  # 4 values: under the high-risk floor of 5
    ["K1234567", "X9876543", "K7654321", "X1928374", "K5647382", "X8273645"],  # 2 prefixes
], ids=["qa_three", "three_two_prefixes", "four_values", "two_prefixes"])
@pytest.mark.parametrize("name", ["c_d", "doc_no"])
def test_advisory_floor_is_never_high_risk(codes, name):
    """At the advisory floor the values are a possible passport beside people's
    identifiers, never high risk: not with a travel-document name, not with an
    MRZ in the table."""
    cols = ["id", "contact", name]
    report, score = _verdict(cols, [range(len(codes)), _PEOPLE, codes])
    assert report["field_risk"][name] == ["possible_passport"], report["field_risk"]
    assert report["high_risk_fields"] == [] and score["requires_review"] is False
    (advisory,) = [a for a in report["advisories"] if a.get("column") == name]
    assert advisory["blocking"] is False
    with_mrz = ["id", "c_m", "contact", "c_d"]
    report, _ = _verdict(with_mrz, [range(len(codes)), _MRZ1, _PEOPLE, codes])
    assert report["field_risk"]["c_d"] == ["possible_passport"], report["field_risk"]
    assert "c_d" not in report["high_risk_fields"]


def test_advisory_floor_still_needs_person_context():
    report, _ = _verdict(["id", "product", "c_d"], [range(3), ["Widget", "Gadget", "Gizmo"], _PASSPORTS[:3]])
    assert "c_d" not in report["field_risk"], report["field_risk"]


def test_advisory_floor_still_refuses_a_near_consecutive_run():
    report, _ = _verdict(["id", "contact", "c_d"], [range(3), _PEOPLE, ["A1000101", "B1000102", "A1000103"]])
    assert "c_d" not in report["field_risk"], report["field_risk"]


# -- stated limits (docs/migration-rules.md), pinned so a change is deliberate --


def test_limit_us_nine_digit_and_single_series_passports_are_not_detected_by_value():
    rnd = random.Random(7)
    nine = [str(rnd.randint(100000000, 999999999)) for _ in range(6)]
    single = ["A" + str(rnd.randint(10000000, 99999999)) for _ in range(6)]
    for codes in (nine, single):
        report, _ = _verdict(["id", "contact", "c_d"], [range(6), _PEOPLE, codes])
        assert "passport" not in report["field_risk"].get("c_d", [])
        assert "possible_passport" not in report["field_risk"].get("c_d", [])


def test_limit_lowercase_values_are_not_matched():
    report, _ = _verdict(["id", "contact", "c_d"], [range(6), _PEOPLE, [p.lower() for p in _PASSPORTS]])
    assert "c_d" not in report["field_risk"], report["field_risk"]


def test_limit_values_only_needs_a_contextual_identifier():
    """Beside names and a date of birth only (no email/phone/IP/SSN/card by
    content), passport-shaped values under a neutral name are not flagged."""
    cols = ["id", "first_name", "c_d"]
    report, _ = _verdict(cols, [range(6), ["Ann", "Ben", "Cid", "Dee", "Eve", "Fay"], _PASSPORTS])
    assert "c_d" not in report["field_risk"], report["field_risk"]
