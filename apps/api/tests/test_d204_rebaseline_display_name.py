"""D204: Pilot rebaseline resolves a connector by its display name and stages Confirm."""

from __future__ import annotations

from src.ai.copilot.lifecycle_tools import stage_rebaseline_transfer


class _Saved:
    def __init__(self) -> None:
        self.id = "conn-analytics"
        self.name = "analytics_pg_internal"
        self.display_name = "Analytics Postgres"
        self.type = "postgresql"
        self.role = "destination"
        self.host = "db.example"
        self.port = 5432
        self.database = "analytics"
        self.workspace_id = ""

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "name": self.name,
            "display_name": self.display_name,
            "type": self.type,
            "role": self.role,
            "host": self.host,
            "port": self.port,
            "database": self.database,
        }


def test_display_name_stages_confirm_with_the_connector_id(monkeypatch):
    saved = _Saved()
    monkeypatch.setattr(
        "services.connector_store.list_connectors", lambda workspace_id=None: [saved],
    )
    monkeypatch.setattr(
        "services.connector_store.get_connector", lambda cid, workspace_id=None: saved if cid == saved.id else None,
    )
    monkeypatch.setattr(
        "services.connector_access.caller_workspace_id", lambda: "",
    )
    result = stage_rebaseline_transfer(
        name="Analytics Postgres", table="late_out", reason="the hand-added rows are wanted",
    )
    assert result.success, result.error
    out = result.output or {}
    assert out.get("requires_confirm") is True
    assert out.get("connector_id") == "conn-analytics"
    assert (out.get("preview") or {}).get("table") == "late_out"


def test_an_unknown_display_name_does_not_stage_confirm(monkeypatch):
    monkeypatch.setattr("services.connector_store.list_connectors", lambda workspace_id=None: [])
    monkeypatch.setattr("services.connector_store.get_connector", lambda cid, workspace_id=None: None)
    monkeypatch.setattr("services.connector_access.caller_workspace_id", lambda: "")
    result = stage_rebaseline_transfer(name="Analytics Postgres", reason="because")
    assert result.success is False
    assert "No connector matched" in str(result.error or "")


def test_a_near_miss_name_does_not_pick_a_connector_to_rebaseline(monkeypatch):
    """Accepting a baseline turns off the continuity guard for that table, so
    the connector is matched exactly (id, saved name or display name)."""
    saved = _Saved()
    monkeypatch.setattr(
        "services.connector_store.list_connectors", lambda workspace_id=None: [saved],
    )
    monkeypatch.setattr("services.connector_store.get_connector", lambda cid, workspace_id=None: None)
    monkeypatch.setattr("services.connector_access.caller_workspace_id", lambda: "")
    result = stage_rebaseline_transfer(name="analytics pg", table="late_out", reason="checked")
    assert result.success is False, result.output


def test_the_preview_names_the_connector_confirm_acts_on(monkeypatch):
    saved = _Saved()
    monkeypatch.setattr(
        "services.connector_store.list_connectors", lambda workspace_id=None: [saved],
    )
    monkeypatch.setattr(
        "services.connector_store.get_connector",
        lambda cid, workspace_id=None: saved if cid == saved.id else None,
    )
    monkeypatch.setattr("services.connector_access.caller_workspace_id", lambda: "")
    result = stage_rebaseline_transfer(
        connector_id="conn-analytics", table="late_out", reason="checked",
    )
    assert result.success, result.error
    assert result.output["preview"]["connector"] == "Analytics Postgres"
    assert result.output["name"] == "analytics_pg_internal"


def test_a_name_passed_as_the_id_never_resolves_another_workspace(monkeypatch):
    """Review LOW-4: the id-as-name fallback listed every workspace's connectors."""
    other = _Saved()
    other.workspace_id = "ws-b"

    def _list(role=None, workspace_id=None):
        return [c for c in (other,) if workspace_id in (None, c.workspace_id)]

    monkeypatch.setattr("services.connector_store.list_connectors", _list)
    monkeypatch.setattr("services.connector_store.get_connector", lambda cid, workspace_id=None: None)
    monkeypatch.setattr("services.connector_access.caller_workspace_id", lambda: "ws-a")
    result = stage_rebaseline_transfer(
        connector_id="Analytics Postgres", table="late_out", reason="checked",
    )
    assert result.success is False, result.output
    assert "conn-analytics" not in str(result.error or ""), result.error
