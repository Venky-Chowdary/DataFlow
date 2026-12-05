"""D424 (message half, rounds 77-83): a request that fails validation names the field.

QA: ``POST /api/v1/auth/signup`` without a password answered 422 with the
generic envelope, ``error.message`` "Request refused". 7f159a1bb taught the
envelope to read a cause out of a dict ``detail``; a validation 422's
``detail`` is a list of field errors, which still read as "Request refused".
The envelope now names each field and what is wrong with it, missing fields
first, without echoing any submitted value (SEC-8).

Driven through the real app (TestClient) on the route QA used.
"""

from __future__ import annotations

import pytest

from tests.test_u1_d425_connector_save_refusals_http import client  # noqa: F401  (fixture)

PW = "d424b-secret-value-Zq9"


@pytest.fixture()
def signup_client(client, monkeypatch):  # noqa: F811
    monkeypatch.setenv("DATAFLOW_SIGNUP_ENABLED", "1")
    monkeypatch.setenv("DATAWRAP_SIGNUP_ENABLED", "1")
    return client


def _error(response) -> dict:
    body = response.json()
    assert isinstance(body.get("error"), dict), body
    return body["error"]


def test_signup_without_a_password_names_the_missing_field(signup_client):
    r = signup_client.post("/api/v1/auth/signup", json={"email": "qa@example.com"})
    assert r.status_code == 422, r.text
    err = _error(r)
    assert err["message"] != "Request refused", err
    assert err["message"] == "The request was not accepted: password is required.", err
    assert err["code"] == "platform.request_refused" and err["retriable"] is False, err
    assert err["action"]["ui"] == "edit", err
    # The field list stays for clients (SEC-8 shape), with no submitted value.
    assert r.json()["detail"][0]["loc"][-1] == "password"
    assert err["reference"]


def test_several_invalid_fields_are_each_named_missing_first_and_never_echoed(signup_client):
    r = signup_client.post("/api/v1/auth/signup", json={"email": "x", "name": PW * 20})
    assert r.status_code == 422, r.text
    err = _error(r)
    msg = err["message"]
    assert msg.startswith("The request was not accepted: password is required; "), msg
    assert "email: String should have at least 3 characters" in msg, msg
    assert "name: String should have at most 128 characters" in msg, msg
    assert PW not in r.text, "a 422 never echoes the input (SEC-8)"


@pytest.mark.parametrize("detail,expected", [
    ([{"type": "missing", "loc": ["body"], "msg": "Field required"}],
     "The request was not accepted: the request body is required."),
    ([{"type": "int_parsing", "loc": ["body", "mappings", 0, "confidence"],
       "msg": "Input should be a valid number"}],
     "The request was not accepted: mappings[0].confidence: Input should be a valid number."),
    ([{"type": "missing", "loc": ["query", "limit"], "msg": "Field required"}],
     "The request was not accepted: limit is required."),
])
def test_refusal_message_reads_a_field_error_list(detail, expected):
    from services.refusal_cause import refusal_message

    assert refusal_message(detail, 422) == expected
