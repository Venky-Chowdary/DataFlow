"""D308: the staged-preflight fingerprint covers everything Execute acts on.

Confirm reuses a staged preflight when the request it executes hashes to the
request staging checked. The fingerprint was an explicit list of fields, and
the list had gaps: the document-model and set-graph approvals, the priority
order, the create-new DDL declaration, the reversibility exemption, lineage,
the uploaded file's bytes, and on each endpoint the Snowflake role, the
output path and three credentials. A change to any of them reused a check of
the old request.

Every field of ``TransferRequest`` and ``EndpointConfig`` is now an input
unless it is one of the few listed below with a reason; a field added later
is covered by default. A staged run also belongs to the first job that binds
it: a retry, re-run or later job carrying the same ``preflight_run_id`` runs
the gates again instead of reusing the check staged before the first attempt.
"""

from __future__ import annotations

import dataclasses
import uuid

import pytest

from src.transfer.models import EndpointConfig, TransferRequest

#: Not inputs of the check, each for a stated reason (services.staged_preflight).
NOT_INPUTS = {
    "source", "destination",  # hashed as resolved endpoints, field by field below
    "preflight_run_id",  # the reuse key itself
    "skip_preflight",  # nothing is checked
    "triggered_by",  # audit
    "idempotency_key",  # submission identity
    "delivery_guarantee",  # hashed as the operator's pinned request
    "decision_artifact",  # hashed as approved_decision_artifact_hash
    "_g11_adoption",  # written by Execute during the run
}


def _request() -> TransferRequest:
    return TransferRequest(
        source=EndpointConfig(
            kind="database", format="postgresql", host="src.example", port=5432,
            database="sales", username="reader", table="orders",
        ),
        destination=EndpointConfig(
            kind="database", format="snowflake", host="acct.example", database="DW",
            username="loader", table="ORDERS", warehouse="WH",
        ),
        mappings=[{"source": "id", "target": "ID"}],
        sync_mode="upsert",
        preflight_run_id="pf_d308_fields",
    )


def _changed(value: object, name: str) -> object:
    if isinstance(value, bool):
        return not value
    if isinstance(value, int):
        return int(value) + 7
    if isinstance(value, (bytes, bytearray)):
        return b"other bytes for " + name.encode()
    if isinstance(value, dict):
        return {**value, "d308_changed": name}
    if isinstance(value, list):
        return [*value, {"d308_changed": name}]
    if value is None:
        return {"d308_changed": name}
    return f"{value}-changed-{name}"


def _fingerprint(request: TransferRequest) -> str:
    from services.staged_preflight import request_preflight_fingerprint

    return request_preflight_fingerprint(request)


def test_every_request_field_that_is_an_input_changes_the_fingerprint():
    base = _fingerprint(_request())
    blind = []
    for f in dataclasses.fields(TransferRequest):
        if f.name in NOT_INPUTS or not f.init:
            continue
        req = _request()
        setattr(req, f.name, _changed(getattr(req, f.name), f.name))
        if _fingerprint(req) == base:
            blind.append(f.name)
    assert blind == [], f"a change to these request fields reuses the old check: {blind}"


@pytest.mark.parametrize("side", ["source", "destination"])
def test_every_endpoint_field_changes_the_fingerprint(side):
    base = _fingerprint(_request())
    blind = []
    for f in dataclasses.fields(EndpointConfig):
        req = _request()
        endpoint = getattr(req, side)
        setattr(endpoint, f.name, _changed(getattr(endpoint, f.name), f.name))
        if _fingerprint(req) == base:
            blind.append(f.name)
    assert blind == [], f"a change to these {side} fields reuses the old check: {blind}"


def test_secrets_change_the_fingerprint_without_appearing_in_it():
    import json

    from services import staged_preflight as sp

    req = _request()
    req.destination.private_key = "-----BEGIN PRIVATE KEY-----d308secret"
    req.source_content = b"id,qty\n1,d308secretbytes\n"
    payload = json.dumps(
        {
            "endpoint": sp._endpoint_canonical(req.destination),
            "inputs": sp._every_request_input(req),
        },
        default=str,
    )
    assert "d308secret" not in payload


def test_the_documented_non_inputs_do_not_change_the_fingerprint():
    """The listed fields really are not hashed (they differ between Confirm and the run)."""
    base = _fingerprint(_request())
    for name in ("triggered_by", "idempotency_key", "decision_artifact"):
        req = _request()
        setattr(req, name, _changed(getattr(req, name), name))
        assert _fingerprint(req) == base, name


def _bound(request: TransferRequest, job_id: str) -> bool:
    import services.staged_preflight as staged
    from src.transfer.job_scope import tracked_job_scope

    with tracked_job_scope(request, job_id, store=lambda: None):
        return staged.staged_preflight_for_bound() is not None


def test_a_retry_of_the_job_runs_the_gates_instead_of_reusing_the_staged_check(monkeypatch):
    """Retry from zero copies the saved request, preflight_run_id included."""
    import services.staged_preflight as staged

    monkeypatch.setattr(staged, "bounded_destination_schema_version", lambda _dest: "shape-1")
    request = _request()
    request.preflight_run_id = "pf_d308_" + uuid.uuid4().hex[:8]
    staged.remember_staged_preflight(
        request.preflight_run_id,
        staged.request_preflight_fingerprint(request),
        {"passed": True, "gates": [], "blockers": []},
        schema_version="shape-1",
    )
    first = "job-" + uuid.uuid4().hex[:8]
    assert _bound(request, first) is True
    # The same job binding again (a lease retry of the same attempt) still reuses.
    assert _bound(request, first) is True
    # A retry is a new job with the same request: it runs the gates.
    assert _bound(request, "retry-" + uuid.uuid4().hex[:8]) is False


def _stage_run(request: TransferRequest) -> str:
    import services.staged_preflight as staged

    request.preflight_run_id = "pf_d308_" + uuid.uuid4().hex[:8]
    staged.remember_staged_preflight(
        request.preflight_run_id,
        staged.request_preflight_fingerprint(request),
        {"passed": True, "gates": [], "blockers": []},
        schema_version="shape-1",
    )
    return request.preflight_run_id


def _bind(run_id: str, fingerprint: str, version, job_id: str) -> bool:
    import services.staged_preflight as staged

    with staged.bind_staged_preflight(run_id, fingerprint, version, job_id=job_id):
        return staged.staged_preflight_for_bound() is not None


def test_a_job_that_does_not_match_never_claims_the_staged_run():
    """Only a full match (fingerprint, age, schema) claims the run."""
    import services.staged_preflight as staged

    request = _request()
    run_id = _stage_run(request)
    fp = staged.request_preflight_fingerprint(request)
    assert _bind(run_id, fp, "shape-2", "job-schema-moved") is False
    assert _bind(run_id, "other-fingerprint", "shape-1", "job-other-request") is False
    assert _bind(run_id, fp, "shape-1", "job-match") is True
    assert _bind(run_id, fp, "shape-1", "job-later") is False


def test_two_jobs_matching_at_once_reuse_the_staged_run_only_once():
    import threading

    import services.staged_preflight as staged

    request = _request()
    run_id = _stage_run(request)
    fp = staged.request_preflight_fingerprint(request)
    both_checked = threading.Barrier(2, timeout=10)

    def version() -> str:
        both_checked.wait()  # both jobs pass every check before either claims
        return "shape-1"

    results: dict[str, bool] = {}
    threads = [
        threading.Thread(target=lambda j=j: results.__setitem__(j, _bind(run_id, fp, version, j)))
        for j in ("job-a", "job-b")
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join(15)
    assert sorted(results.values()) == [False, True], results
