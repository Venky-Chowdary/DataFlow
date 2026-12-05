"""The cell preview scores the same rows the write will carry.

Validate's per-cell evidence is read as "this is what the writer will refuse".
While `/preflight/preview-cells` scanned the raw source, an approved
`round_number(places=0)` recipe produced a screen full of
`Invalid integer: '22.43'` findings for values the writer never binds — the
operator had already rounded them. The recipe travels with the request for the
same reason it travels with the gates.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

_API_ROOT = Path(__file__).resolve().parents[1]
if str(_API_ROOT) not in sys.path:
    sys.path.insert(0, str(_API_ROOT))

from src.routers.preflight_router import router  # noqa: E402

_ROUND = {
    "steps": [{"op": "round_number", "column": "arr_time", "options": {"places": 0}}]
}

_BODY = {
    "headers": ["arr_time"],
    "sample_rows": [["22.433332"], ["21.833334"]],
    "mappings": [{"source": "arr_time", "target": "arr_time", "target_type": "INTEGER"}],
    "column_types": {"arr_time": "DECIMAL(12,9)"},
}


@pytest.fixture(scope="module")
def client() -> TestClient:
    app = FastAPI()
    app.include_router(router, prefix="/api/v1")
    return TestClient(app)


def _findings(body: dict) -> list[dict]:
    return [c for c in (body.get("cells") or []) if c.get("status") == "quarantine"]


def test_the_raw_decimal_is_a_finding_when_no_recipe_is_approved(client) -> None:
    res = client.post("/api/v1/preflight/preview-cells", json=_BODY)
    assert res.status_code == 200, res.text
    body = res.json()
    assert _findings(body), "a fractional value into INTEGER is a real refusal"
    assert "transform_image" not in body


def test_a_rounded_value_is_not_reported_as_a_writer_refusal(client) -> None:
    res = client.post(
        "/api/v1/preflight/preview-cells", json={**_BODY, "shape_recipe": _ROUND}
    )
    assert res.status_code == 200, res.text
    body = res.json()
    assert _findings(body) == []
    # And the evidence names the image it scored, never silently.
    image = body["transform_image"]
    assert image["recipe_hash"]
    assert image["sample_rows_in"] == 2
    assert image["sample_rows_out"] == 2
    assert "22.43" not in res.text


def test_a_recipe_that_cannot_run_refuses_rather_than_previewing_raw(client) -> None:
    res = client.post(
        "/api/v1/preflight/preview-cells",
        json={
            **_BODY,
            "shape_recipe": {
                "steps": [
                    {
                        "op": "round_number",
                        "column": "no_such_column",
                        "options": {"places": 0},
                    }
                ]
            },
        },
    )
    assert res.status_code == 400, res.text


_DECIMAL_BODY = {
    "headers": ["amount"],
    "sample_rows": [["1.337"], ["2.674"], ["1.3370"], ["12,3x"]],
    "mappings": [{"source": "amount", "target": "amount", "target_type": "DECIMAL(12,3)"}],
    "column_types": {"amount": "DECIMAL(12,3)"},
}


def test_typed_database_decimals_read_on_the_wire_like_validate_and_execute(client) -> None:
    """A PostgreSQL ``numeric(12,3)`` value ``1.337`` is a canonical wire number,
    not a US/EU-ambiguous text cell; the preview must resolve the same WIRE
    locale as ``/preflight/run`` and Execute, or Validate shows a refusal the
    writer never issues (menu sweep P0)."""
    res = client.post(
        "/api/v1/preflight/preview-cells",
        json={**_DECIMAL_BODY, "source_kind": "database", "source_type": "postgresql"},
    )
    assert res.status_code == 200, res.text
    raws = sorted(c["raw"] for c in _findings(res.json()))
    assert raws == ["12,3x"], raws  # only the unparsable cell


def test_file_decimal_with_one_three_digit_group_stays_ambiguous_under_auto(client) -> None:
    """Untyped text keeps the honest Auto rule: ``1.337`` may be 1337 (EU) —
    the operator picks a locale instead of the preview guessing."""
    res = client.post(
        "/api/v1/preflight/preview-cells", json={**_DECIMAL_BODY, "source_kind": "file"}
    )
    assert res.status_code == 200, res.text
    raws = sorted(c["raw"] for c in _findings(res.json()))
    assert "1.337" in raws and "2.674" in raws
    res = client.post(
        "/api/v1/preflight/preview-cells",
        json={**_DECIMAL_BODY, "source_kind": "file", "number_locale": "US"},
    )
    raws = sorted(c["raw"] for c in _findings(res.json()))
    assert raws == ["12,3x"], raws


# ── D443: the drop lineage is read from the named source, after authorization ──

_DROP = {"steps": [{"op": "drop_column", "column": "payload"}]}
_DOC_BODY = {
    "headers": ["_id", "payload", "payload_k"],
    "sample_rows": [["1", '{"k": "x"}', "x"]],
    "mappings": [
        {"source": "_id", "target": "_id"},
        {"source": "payload_k", "target": "payload_k", "target_type": "INTEGER"},
    ],
    "shape_recipe": _DROP,
    "source_kind": "database",
    "source_type": "mongodb",
    "source_table": "orders",
}


class _Scope:
    def allows(self, workspace_id: str) -> bool:
        return workspace_id == "ws-mine"

    def can_write(self, workspace_id: str) -> bool:
        return workspace_id == "ws-mine"


@pytest.fixture
def source_world(monkeypatch):
    import services.connector_store as connector_store
    import services.preflight_sample as preflight_sample

    owners = {"conn-mine": "ws-mine", "conn-theirs": "ws-theirs"}
    monkeypatch.setattr("services.workspace_access.resolve_tenant_scope", lambda _req: _Scope())
    monkeypatch.setattr(
        connector_store, "connector_owner_workspace", lambda cid: (cid in owners, owners.get(cid, ""))
    )
    reads: list[dict] = []

    def _record(recipe, **kwargs):
        reads.append(kwargs)
        if not (kwargs["source_connector_id"] or kwargs["source_config"]):
            return None  # as the real reader: no source named, nothing read
        return {"lineage": {"payload_k": "payload"}, "fields": ["_id", "payload"]}

    monkeypatch.setattr(preflight_sample, "source_flatten_record", _record)
    return reads


def test_another_workspaces_source_connector_is_not_read(client, source_world) -> None:
    """Review round 3: preview-cells reads the saved source with its stored
    credentials, so it is authorized like /preflight/run — 404, nothing read."""
    res = client.post(
        "/api/v1/preflight/preview-cells", json={**_DOC_BODY, "source_connector_id": "conn-theirs"}
    )
    assert res.status_code == 404, res.text
    assert source_world == []


def test_the_named_source_lineage_drops_the_flattened_children(client, source_world) -> None:
    res = client.post(
        "/api/v1/preflight/preview-cells", json={**_DOC_BODY, "source_connector_id": "conn-mine"}
    )
    assert res.status_code == 200, res.text
    assert source_world[0] == {
        "source_format": "mongodb",
        "source_connector_id": "conn-mine",
        "source_config": None,
        "source_table": "orders",
    }
    # payload_k was flattened out of the dropped sub-document: Execute never
    # writes it, so its 'x' is no INTEGER finding. Without the source named,
    # nothing tells the preview so and the raw cell is scored.
    assert not [c for c in _findings(res.json()) if c.get("source") == "payload_k"], res.json()
    unnamed = client.post("/api/v1/preflight/preview-cells", json=_DOC_BODY)
    assert [c for c in _findings(unnamed.json()) if c.get("source") == "payload_k"], unnamed.json()
