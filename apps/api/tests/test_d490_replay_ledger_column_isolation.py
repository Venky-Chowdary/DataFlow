"""DW-D490 — a failed replay must not copy one column's value onto another.

Two open findings on the same source row share a row identity so the landed
row can close together. Edit binding and ledger restore used that same key,
so the later column's rejected ``value`` overwrote the earlier column's
ledger entry. The next replay of that entry then wrote the wrong column.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

from fastapi.testclient import TestClient


def _client() -> TestClient:
    from src.main import app

    return TestClient(app)


def _finding(column: str, value: str, cells: dict) -> dict:
    return {
        "row": 15,
        "column": column,
        "value": value,
        "values": dict(cells),
        "source_values": dict(cells),
        "pk_value": {"id": "15"},
        "source_pk": "15",
        "source_pk_proven": True,
        "retry_status": "open",
    }


def test_overlay_and_restore_keep_each_columns_own_value():
    from services.quarantine_dlq import (
        overlay_cell_edit,
        restore_replay_source_cells,
        snapshot_quarantine_cells,
    )

    cells = {"id": "15", "qty": "NOTANUMBER", "d": "2024-13-45", "name": "n15"}
    durable = [_finding("qty", "NOTANUMBER", cells), _finding("d", "2024-13-45", cells)]
    posted = []
    for detail in durable:
        item = dict(detail)
        item["values"] = {"id": "15", "qty": "150", "d": "2024-01-16", "name": "n15"}
        item["source_values"] = dict(item["values"])
        posted.append(item)

    overlaid = [overlay_cell_edit(item, durable) for item in posted]
    assert overlaid[0]["column"] == "qty"
    assert overlaid[0]["value"] == "150"
    assert overlaid[1]["column"] == "d"
    assert overlaid[1]["value"] == "2024-01-16"
    assert overlaid[1]["values"]["d"] == "2024-01-16"

    snaps = snapshot_quarantine_cells(durable)
    restored = restore_replay_source_cells(durable, snaps, [])
    by_col = {row["column"]: row for row in restored}
    assert by_col["qty"]["value"] == "NOTANUMBER"
    assert by_col["d"]["value"] == "2024-13-45"
    assert by_col["qty"]["values"]["qty"] == "NOTANUMBER"


def test_values_edit_with_stale_echoed_value_still_applies():
    from services.quarantine_dlq import overlay_cell_edit

    cells = {"id": "3", "qty": "NOTANUMBER", "name": "c"}
    stored = _finding("qty", "NOTANUMBER", cells)
    stored["row"] = 3
    posted = {**stored, "values": {**cells, "qty": "30"}}
    merged = overlay_cell_edit(posted, [stored])
    assert merged["value"] == "30"
    assert merged["values"]["qty"] == "30"


def test_conflicting_value_and_values_are_refused():
    from services.quarantine_dlq import ConflictingQuarantineReplayError, overlay_cell_edit

    cells = {"id": "15", "qty": "NOTANUMBER"}
    stored = _finding("qty", "NOTANUMBER", cells)
    posted = {
        **stored,
        "value": "150",
        "values": {**cells, "qty": "999"},
    }
    try:
        overlay_cell_edit(posted, [stored])
    except ConflictingQuarantineReplayError as exc:
        message = str(exc)
    else:
        raise AssertionError("conflicting value and values[column] must be refused")
    assert "qty" in message
    assert "150" in message and "999" in message
    assert "ledger stays open" in message


def _parent_two_bad_columns(tmp_path: Path, a_type: str, b_type: str):
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import EndpointConfig, TransferRequest

    dest = tmp_path / "d490.db"
    request = TransferRequest(
        source=EndpointConfig(kind="file", format="csv"),
        destination=EndpointConfig(
            kind="database",
            format="sqlite",
            table="items",
            connection_string=f"sqlite:///{dest}",
            database=str(dest),
        ),
        source_filename="d490.csv",
        source_content=b"id,a,b\n1,10,20\n15,NOT_A,NOT_B\n",
        sync_mode="upsert",
        skip_preflight=True,
        validation_mode="balanced",
        stream_contracts=[{"primary_key": "id"}],
        mappings=[
            {"source": "id", "target": "id", "target_type": "integer"},
            {"source": "a", "target": "a", "target_type": a_type},
            {"source": "b", "target": "b", "target_type": b_type},
        ],
        column_types={"id": "string", "a": "string", "b": "string"},
    )
    result = UniversalTransferEngine().execute(request)
    return dest, result


def _ledger(client: TestClient, job_id: str) -> list[dict]:
    body = client.get(f"/api/v1/connectors/jobs/{job_id}/quarantine").json()
    return list(body.get("quarantine") or [])


def test_failed_replay_does_not_copy_the_other_columns_value(tmp_path: Path):
    dest, result = _parent_two_bad_columns(tmp_path, "integer", "integer")
    assert result.success is True, result.error
    client = _client()
    findings = _ledger(client, result.job_id)
    cols = {str(item.get("column")) for item in findings}
    assert cols == {"a", "b"}, findings

    edited = []
    for item in findings:
        row = dict(item)
        values = dict(row.get("values") or {})
        values["a"] = "10"
        # Leave b invalid so the replay fails, and leave top-level value stale.
        row["values"] = values
        row["source_values"] = dict(values)
        edited.append(row)

    replay = client.post(
        f"/api/v1/connectors/jobs/{result.job_id}/quarantine/replay",
        json={"rows": edited},
    )
    assert replay.status_code == 200, replay.text
    body = replay.json()
    assert body.get("success") is False or int(body.get("rejected") or 0) > 0, body

    after = {str(item.get("column")): item for item in _ledger(client, result.job_id)}
    assert after["a"]["value"] != "NOT_B", after["a"]
    assert after["a"]["value"] in {"NOT_A", "10"}
    assert str((after["a"].get("values") or {}).get("a")) != "NOT_B"
    assert after["b"]["value"] == "NOT_B"

    qty_only = dict(after["a"])
    qty_only["values"] = {"id": "15", "a": "10", "b": "20"}
    qty_only["source_values"] = dict(qty_only["values"])
    second = client.post(
        f"/api/v1/connectors/jobs/{result.job_id}/quarantine/replay",
        json={"rows": [qty_only]},
    )
    assert second.status_code == 200, second.text
    with sqlite3.connect(dest) as db:
        landed = db.execute("SELECT a, b FROM items WHERE id = 15").fetchone()
    assert landed is not None
    assert str(landed[0]) == "10", landed
    assert str(landed[0]) != "NOT_B"


def test_replay_endpoint_refuses_conflicting_value_and_values(tmp_path: Path):
    _dest, result = _parent_two_bad_columns(tmp_path, "integer", "integer")
    client = _client()
    findings = _ledger(client, result.job_id)
    target = next(item for item in findings if item.get("column") == "a")
    posted = dict(target)
    posted["value"] = "10"
    posted["values"] = {**(target.get("values") or {}), "a": "11"}
    resp = client.post(
        f"/api/v1/connectors/jobs/{result.job_id}/quarantine/replay",
        json={"rows": [posted]},
    )
    assert resp.status_code == 400, resp.text
    detail = str(resp.json().get("detail") or "")
    assert "ledger stays open" in detail
    assert "10" in detail and "11" in detail
