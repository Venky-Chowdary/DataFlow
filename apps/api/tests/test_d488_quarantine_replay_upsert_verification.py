"""DW-D488 — quarantine replay into an occupied upsert table.

The parent lands some rows and quarantines the rest. Replay writes the
edited rows, but Gate-8 must digest those replayed keys against what they
now hold. An empty source digest, or a compare against the parent rows
already on the destination, is a false failure: the ledger stays open and
the same keys can be replayed again.
"""

from __future__ import annotations

import os
import sqlite3
import uuid
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

_EMPTY_SHA = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"


def _client() -> TestClient:
    from src.main import app

    return TestClient(app)


def _sqlite_upsert_parent(tmp_path: Path):
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import EndpointConfig, TransferRequest

    dest_path = tmp_path / "d488_upsert.db"
    conn = sqlite3.connect(dest_path)
    conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, qty INTEGER, note TEXT)")
    conn.commit()
    conn.close()

    lines = ["id,qty,note"]
    for i in range(1, 31):
        qty = str(i * 10) if i <= 11 else f"bad{i}"
        lines.append(f"{i},{qty},n{i}")
    request = TransferRequest(
        source=EndpointConfig(kind="file", format="csv"),
        destination=EndpointConfig(
            kind="database",
            format="sqlite",
            table="items",
            connection_string=f"sqlite:///{dest_path}",
            database=str(dest_path),
        ),
        source_filename="d488.csv",
        source_content=("\n".join(lines) + "\n").encode(),
        sync_mode="upsert",
        skip_preflight=True,
        validation_mode="balanced",
        stream_contracts=[{"primary_key": "id"}],
        mappings=[
            {"source": "id", "target": "id", "confidence": 0.95, "target_type": "integer"},
            {"source": "qty", "target": "qty", "confidence": 0.95, "target_type": "integer"},
            {"source": "note", "target": "note", "confidence": 0.95},
        ],
        column_types={"id": "string", "qty": "string", "note": "string"},
    )
    result = UniversalTransferEngine().execute(request)
    return dest_path, result


def _edit_qty(details: list[dict], qty: str = "99") -> list[dict]:
    edited = []
    for detail in details:
        item = dict(detail)
        values = dict(item.get("values") or {})
        source_values = dict(item.get("source_values") or {})
        if values:
            values["qty"] = qty
            item["values"] = values
        if source_values:
            source_values["qty"] = qty
            item["source_values"] = source_values
        item["value"] = qty
        edited.append(item)
    return edited


def test_sqlite_upsert_replay_closes_ledger_and_refuses_a_second_replay(tmp_path: Path):
    dest_path, result = _sqlite_upsert_parent(tmp_path)
    assert result.success is True, result.error
    assert int((result.destination_summary or {}).get("rows_written") or 0) == 11
    assert int((result.destination_summary or {}).get("rejected_rows") or 0) == 19

    client = _client()
    quarantine = client.get(f"/api/v1/connectors/jobs/{result.job_id}/quarantine").json()
    details = list(quarantine.get("quarantine") or [])
    assert len(details) == 19

    replay = client.post(
        f"/api/v1/connectors/jobs/{result.job_id}/quarantine/replay",
        json={"rows": _edit_qty(details)},
    )
    assert replay.status_code == 200, replay.text
    body = replay.json()
    recon = body.get("reconciliation") or {}
    assert body.get("success") is True, recon.get("message")
    assert body.get("status") == "completed", body
    assert int(body.get("rows_written") or 0) == 19
    assert int(body.get("rejected") or 0) == 0
    assert recon.get("passed") is True, recon.get("message")
    assert recon.get("source_checksum")
    assert recon.get("source_checksum") != _EMPTY_SHA
    assert (body.get("quarantine_closure") or {}).get("verdict") == "closed"
    assert int((body.get("quarantine_closure") or {}).get("open_count") or 0) == 0

    with sqlite3.connect(dest_path) as db:
        assert db.execute("SELECT COUNT(*) FROM items").fetchone()[0] == 30
        assert db.execute("SELECT qty FROM items WHERE id = 1").fetchone()[0] == 10
        assert db.execute("SELECT qty FROM items WHERE id = 12").fetchone()[0] == 99

    again = client.post(
        f"/api/v1/connectors/jobs/{result.job_id}/quarantine/replay",
        json={"rows": _edit_qty(details)},
    )
    assert again.status_code == 400, again.text
    assert "Quarantine ledger is closed" in str(again.json().get("detail") or "")

    payload_again = client.post(
        f"/api/v1/connectors/jobs/{result.job_id}/quarantine/replay",
        json={"rows": [{"id": "12", "qty": "99", "note": "n12"}]},
    )
    assert payload_again.status_code == 400, payload_again.text
    assert "Quarantine ledger is closed" in str(payload_again.json().get("detail") or "")


def _mysql_cfg() -> dict | None:
    try:
        import pymysql

        conn = pymysql.connect(
            host="127.0.0.1",
            port=3306,
            user=os.environ.get("MYSQL_USER", "dataflow"),
            password=os.environ.get("MYSQL_PASSWORD", "dataflow"),
            database=os.environ.get("MYSQL_DATABASE", "dataflow"),
            connect_timeout=3,
        )
        conn.close()
        return {
            "host": "127.0.0.1",
            "port": 3306,
            "database": os.environ.get("MYSQL_DATABASE", "dataflow"),
            "username": os.environ.get("MYSQL_USER", "dataflow"),
            "password": os.environ.get("MYSQL_PASSWORD", "dataflow"),
        }
    except (OSError, ImportError):
        return None
    except Exception as exc:
        # pymysql.err.Error is the driver failure; anything else is a skip too.
        if exc.__class__.__module__.startswith("pymysql"):
            return None
        raise


def _mysql_exec(cfg: dict, sql: str):
    import pymysql

    conn = pymysql.connect(
        host=cfg["host"],
        port=int(cfg["port"]),
        user=cfg["username"],
        password=cfg["password"],
        database=cfg["database"],
        autocommit=True,
        connect_timeout=5,
    )
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            try:
                return cur.fetchall()
            except Exception as exc:
                if exc.__class__.__module__.startswith("pymysql"):
                    return None
                raise
    finally:
        conn.close()


def _qdrant_up() -> bool:
    try:
        import socket

        with socket.create_connection(("127.0.0.1", 6333), timeout=1):
            return True
    except OSError:
        return False


def _seed_qdrant(collection: str) -> None:
    import requests

    requests.delete(f"http://127.0.0.1:6333/collections/{collection}", timeout=15)
    created = requests.put(
        f"http://127.0.0.1:6333/collections/{collection}",
        json={"vectors": {"size": 4, "distance": "Cosine"}},
        timeout=15,
    )
    assert created.status_code in {200, 201}, created.text
    points = []
    for i in range(1, 31):
        payload = {"id": i, "qty": i if i <= 11 else f"bad{i}"}
        for col in range(2, 12):
            payload[f"c{col}"] = f"v{i}_{col}"
        points.append({"id": i, "vector": [0.1, 0.2, 0.3, 0.4], "payload": payload})
    uploaded = requests.put(
        f"http://127.0.0.1:6333/collections/{collection}/points?wait=true",
        json={"points": points},
        timeout=15,
    )
    assert uploaded.status_code in {200, 201}, uploaded.text


def _mysql_stale_parent(cfg: dict, table: str, collection: str):
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import EndpointConfig, TransferRequest

    _mysql_exec(cfg, f"DROP TABLE IF EXISTS `{table}_df_quarantine`")
    _mysql_exec(cfg, f"DROP TABLE IF EXISTS `{table}`")
    cols = ", ".join(
        ["id INT PRIMARY KEY", "qty DOUBLE"] + [f"c{n} VARCHAR(40)" for n in range(2, 12)]
    )
    _mysql_exec(cfg, f"CREATE TABLE `{table}` ({cols})")
    _seed_qdrant(collection)
    mappings = [
        {"source": "id", "target": "id", "target_type": "INT"},
        {"source": "qty", "target": "qty", "target_type": "INT", "transform": "integer"},
    ] + [{"source": f"c{n}", "target": f"c{n}"} for n in range(2, 12)]
    result = UniversalTransferEngine().execute(
        TransferRequest(
            source=EndpointConfig(
                kind="database",
                format="qdrant",
                host="127.0.0.1",
                port=6333,
                table=collection,
                database=collection,
            ),
            destination=EndpointConfig(
                kind="database",
                format="mysql",
                host=cfg["host"],
                port=int(cfg["port"]),
                database=cfg["database"],
                username=cfg["username"],
                password=cfg["password"],
                table=table,
            ),
            sync_mode="upsert",
            skip_preflight=True,
            validation_mode="balanced",
            stream_contracts=[{"primary_key": "id"}],
            mappings=mappings,
        )
    )
    return result


def _fractional_payloads(details: list[dict]) -> list[dict]:
    rows = []
    for detail in details:
        cells = dict(detail.get("source_values") or detail.get("values") or {})
        cells["qty"] = f"{cells.get('id')}.5"
        rows.append({"row": detail.get("row"), **cells})
    return rows


@pytest.mark.skipif(_mysql_cfg() is None or not _qdrant_up(), reason="MySQL and Qdrant required")
def test_replay_into_occupied_upsert_table_digests_replayed_keys(monkeypatch):
    """Stale INT plan + live DOUBLE: writer lands 19 rows, Gate-8 must agree.

    Refresh is disabled so the parent plan type stays INT, matching a catalog
    probe that cannot answer. The live column is DOUBLE, so 12.5 lands. Gate-8
    must digest those 19 keys, not hash nothing and not fail because the
    parent already landed ids 1..11.
    """
    import services.dest_physical_types as dpt

    cfg = _mysql_cfg()
    assert cfg is not None
    table = f"d488_{uuid.uuid4().hex[:8]}"
    collection = f"d488{uuid.uuid4().hex[:8]}"
    monkeypatch.setattr(dpt, "refresh_mapping_target_types", lambda mappings, *a, **k: mappings)
    result = None
    try:
        result = _mysql_stale_parent(cfg, table, collection)
        assert result.success is True, result.error
        assert int((result.destination_summary or {}).get("rows_written") or 0) == 11
        assert int((result.destination_summary or {}).get("rejected_rows") or 0) == 19
        assert int(_mysql_exec(cfg, f"SELECT COUNT(*) FROM `{table}`")[0][0]) == 11

        client = _client()
        details = list(
            client.get(f"/api/v1/connectors/jobs/{result.job_id}/quarantine").json().get("quarantine")
            or []
        )
        assert len(details) == 19
        replay = client.post(
            f"/api/v1/connectors/jobs/{result.job_id}/quarantine/replay",
            json={"rows": _fractional_payloads(details)},
        )
        assert replay.status_code == 200, replay.text
        body = replay.json()
        recon = body.get("reconciliation") or {}
        assert int(body.get("rows_written") or 0) == 19, body
        assert int(body.get("rejected") or 0) == 0, body
        assert recon.get("source_checksum") != _EMPTY_SHA, recon
        assert recon.get("source_checksum"), recon
        assert body.get("success") is True, recon.get("message")
        assert body.get("status") == "completed", recon.get("message")
        assert recon.get("passed") is True, recon.get("message")
        assert int(recon.get("source_rows") or 0) == 19
        assert (body.get("quarantine_closure") or {}).get("verdict") == "closed"
        assert int(_mysql_exec(cfg, f"SELECT COUNT(*) FROM `{table}`")[0][0]) == 30
        landed = _mysql_exec(cfg, f"SELECT id, qty FROM `{table}` WHERE id IN (1, 12, 30) ORDER BY id")
        assert landed[0] == (1, 1.0) or landed[0][0] == 1
        assert float(landed[1][1]) == 12.5
        assert float(landed[2][1]) == 30.5

        again = client.post(
            f"/api/v1/connectors/jobs/{result.job_id}/quarantine/replay",
            json={"rows": _fractional_payloads(details)},
        )
        assert again.status_code == 400, again.text
        assert "Quarantine ledger is closed" in str(again.json().get("detail") or "")
    finally:
        import requests

        requests.delete(f"http://127.0.0.1:6333/collections/{collection}", timeout=10)
        _mysql_exec(cfg, f"DROP TABLE IF EXISTS `{table}_df_quarantine`")
        _mysql_exec(cfg, f"DROP TABLE IF EXISTS `{table}`")


@pytest.mark.skipif(_mysql_cfg() is None or not _qdrant_up(), reason="MySQL and Qdrant required")
def test_replay_value_mismatch_fails_and_keeps_ledger_open(monkeypatch):
    """A replayed key whose destination value differs must not close the ledger."""
    import services.dest_physical_types as dpt
    import src.transfer.adapters as adapters

    cfg = _mysql_cfg()
    assert cfg is not None
    table = f"d488m_{uuid.uuid4().hex[:8]}"
    collection = f"d488m{uuid.uuid4().hex[:8]}"
    monkeypatch.setattr(dpt, "refresh_mapping_target_types", lambda mappings, *a, **k: mappings)
    real_write = adapters.write_destination_database

    def _write_then_corrupt(*args, **kwargs):
        written = real_write(*args, **kwargs)
        _mysql_exec(cfg, f"UPDATE `{table}` SET qty = 0 WHERE id = 12")
        return written

    monkeypatch.setattr(adapters, "write_destination_database", _write_then_corrupt)
    try:
        result = _mysql_stale_parent(cfg, table, collection)
        assert result.success is True, result.error
        client = _client()
        details = list(
            client.get(f"/api/v1/connectors/jobs/{result.job_id}/quarantine").json().get("quarantine")
            or []
        )
        replay = client.post(
            f"/api/v1/connectors/jobs/{result.job_id}/quarantine/replay",
            json={"rows": _fractional_payloads(details)},
        )
        assert replay.status_code == 200, replay.text
        body = replay.json()
        recon = body.get("reconciliation") or {}
        assert body.get("success") is False, body
        assert body.get("status") == "failed", body
        assert recon.get("passed") is not True, recon
        closure = body.get("quarantine_closure") or {}
        assert closure.get("verdict") != "closed", closure
        assert int(closure.get("open_count") or 0) > 0, closure
    finally:
        import requests

        requests.delete(f"http://127.0.0.1:6333/collections/{collection}", timeout=10)
        _mysql_exec(cfg, f"DROP TABLE IF EXISTS `{table}_df_quarantine`")
        _mysql_exec(cfg, f"DROP TABLE IF EXISTS `{table}`")


def test_stamp_live_replay_types_overlays_widened_carrier(monkeypatch):
    from src.transfer.replay_reconcile import stamp_live_replay_types

    monkeypatch.setattr(
        "services.dest_physical_types.physical_column_types",
        lambda *_a, **_k: {"id": "INT", "qty": "DOUBLE"},
    )
    summary: dict = {}
    mappings = [
        {"source": "id", "target": "id", "target_type": "INT"},
        {"source": "qty", "target": "qty", "target_type": "INT", "transform": "integer"},
    ]
    out = stamp_live_replay_types(summary, mappings, "mysql", {}, table="items")
    assert summary["column_types"]["qty"] == "DOUBLE"
    assert out[1]["target_type"] == "DOUBLE"
    assert mappings[1]["target_type"] == "INT"
