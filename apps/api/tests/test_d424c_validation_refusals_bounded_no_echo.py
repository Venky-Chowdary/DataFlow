"""D424 follow-up review: a validation 422 is bounded and does not quote the value it refused.

The first fix (16f95bda5) named every invalid field: 5,000 bad mapping rows
made one 294K-character ``error.message``. A custom validator's text also
quoted the submitted value ("Value error, Invalid interval '<value>'") into
both ``error.message`` and ``detail``. The message now names the first ten
fields and how many more, without pydantic's "Value error," prefix, and the
validation handler cuts the submitted value from each rule's text.
"""

from __future__ import annotations

import pytest

from tests.test_u1_d425_connector_save_refusals_http import client  # noqa: F401  (fixture)

SECRET = "Rev-Sux-S3cret-Pw-9917"


@pytest.fixture()
def signup_client(client, monkeypatch):  # noqa: F811
    monkeypatch.setenv("DATAFLOW_SIGNUP_ENABLED", "1")
    monkeypatch.setenv("DATAWRAP_SIGNUP_ENABLED", "1")
    return client


def _message(response) -> str:
    return str(response.json().get("error", {}).get("message", ""))


def test_schedule_interval_is_named_without_its_value(client):  # noqa: F811
    r = client.post("/api/v1/schedules/", json={
        "name": "x", "source_connector_id": "a", "source_table": "t",
        "dest_connector_id": "b", "dest_table": "t", "interval": SECRET,
    })
    assert r.status_code == 422, r.text
    msg = _message(r)
    assert SECRET not in r.text, r.text  # neither error.message nor detail
    assert msg.startswith("The request was not accepted: interval: "), msg
    assert "Value error" not in msg, msg
    assert "the submitted value" in msg, msg


@pytest.mark.parametrize("path,body", [
    ("/api/v1/auth/signup", {"email": "x", "password": 12345678901234567890, "name": SECRET * 10}),
    ("/api/v1/auth/signup", {"email": SECRET, "password": {"nested": SECRET}}),
    ("/api/v1/auth/login", {"email": SECRET}),
    ("/api/v1/auth/login", [SECRET]),
])
def test_validation_422_never_echoes_values(signup_client, path, body):
    r = signup_client.post(path, json=body)
    assert r.status_code == 422, r.text
    assert SECRET not in r.text, r.text
    msg = _message(r)
    assert msg and msg != "Request refused"


def test_validation_422_query_and_header_never_echo(client):  # noqa: F811
    r = client.get(f"/api/v1/jobs?limit={SECRET}&offset={SECRET}",
                   headers={"X-Workspace-Id": SECRET})
    assert SECRET not in r.text, r.text


def test_connector_nested_password_never_echoes(client):  # noqa: F811
    r = client.post("/api/v1/connectors/", json={
        "name": "x", "type": "postgresql", "port": SECRET, "password": SECRET,
        "extra": {"password": SECRET, "port": SECRET},
    })
    assert SECRET not in r.text, r.text


def test_huge_422_message_is_bounded():
    from services.refusal_cause import MAX_NAMED_FIELDS, refusal_message

    detail = [{"type": "float_parsing", "loc": ["body", "mappings", i, "confidence"],
               "msg": "Input should be a valid number"} for i in range(5000)]
    msg = refusal_message(detail, 422)
    assert len(msg) < 4000, f"error.message is {len(msg)} chars"
    assert msg.count("Input should be a valid number") == MAX_NAMED_FIELDS
    assert msg.startswith("The request was not accepted: mappings[0].confidence: ")
    assert msg.endswith("; …and 4990 more."), msg[-80:]


def test_value_error_prefix_is_not_shown():
    from services.refusal_cause import field_errors_message

    msg = field_errors_message([{"type": "value_error", "loc": ["body", "interval"],
                                 "msg": "Value error, Invalid interval 'the submitted value'"}])
    assert msg == "The request was not accepted: interval: Invalid interval 'the submitted value'."


@pytest.mark.parametrize("msg,value,expected", [
    ("Value error, Invalid interval 'abc'", "abc", "Value error, Invalid interval the submitted value"),
    ('Value error, bad "q1"', "q1", "Value error, bad the submitted value"),
    # Only a validator's quoted copy is cut; a bare value may be a word of the rule.
    ("Value error, cron 0 0 * * 9 is not valid", "0 0 * * 9", "Value error, cron 0 0 * * 9 is not valid"),
    # pydantic's own rule texts never quote the input: a word or bound is not the value.
    ("String should have at least 12 characters", "characters", "String should have at least 12 characters"),
    ("Input should be 'hourly', 'daily' or 'weekly'", "daily", "Input should be 'hourly', 'daily' or 'weekly'"),
    ("Value should be greater than 100000000", 100000000, "Value should be greater than 100000000"),
    ("Input should be a valid integer", {"nested": "x"}, "Input should be a valid integer"),
])
def test_submitted_value_is_cut_from_the_rule(msg, value, expected):
    from services.refusal_cause import without_submitted_value

    assert without_submitted_value(msg, value) == expected


def test_a_policy_word_field_never_echoes_an_object(client):  # noqa: F811
    """PolicyValueError named any value with repr(): a pasted object came back whole."""
    from services.transfer_policy_values import PolicyValueError

    assert SECRET not in str(PolicyValueError("validation_mode", {"note": SECRET}))
    assert "'strictt'" in str(PolicyValueError("validation_mode", "strictt"))
    r = client.post("/api/v1/schedules/", json={
        "name": "x", "source_connector_id": "a", "source_table": "t",
        "dest_connector_id": "b", "dest_table": "t", "validation_mode": {"note": SECRET},
    })
    assert r.status_code == 422, r.text
    assert SECRET not in r.text, r.text
