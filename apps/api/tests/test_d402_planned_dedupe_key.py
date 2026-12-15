"""DW-D402: a start that omits dedupe_key still uses the plan's key."""

from __future__ import annotations

from services.planned_dedupe import dedupe_for_start, remember_planned_dedupe


def test_a_start_without_a_key_uses_the_plan(monkeypatch, tmp_path):
    import services.planned_dedupe as mem

    monkeypatch.setattr(mem, "STORE_PATH", tmp_path / "planned.json")
    remember_planned_dedupe(
        source_connector_id="src",
        source_table="dups.csv",
        dest_connector_id="dst",
        dest_table="orders",
        sync_mode="full_refresh_overwrite",
        dedupe_key="id",
        dedupe_key_equality="exact",
    )
    key, equality, mode = dedupe_for_start(
        source_connector_id="src",
        source_table="dups.csv",
        dest_connector_id="dst",
        dest_table="orders",
        sync_mode="full_refresh_overwrite",
    )
    assert key == "id"
    assert equality == "exact"
    assert mode == ""


def test_an_explicit_key_is_not_replaced(monkeypatch, tmp_path):
    import services.planned_dedupe as mem

    monkeypatch.setattr(mem, "STORE_PATH", tmp_path / "planned.json")
    remember_planned_dedupe(
        source_connector_id="src", source_table="dups.csv",
        dest_connector_id="dst", dest_table="orders",
        sync_mode="full_refresh_overwrite", dedupe_key="id",
    )
    key, _eq, _mode = dedupe_for_start(
        source_connector_id="src", source_table="dups.csv",
        dest_connector_id="dst", dest_table="orders",
        sync_mode="full_refresh_overwrite", dedupe_key="sku",
    )
    assert key == "sku"


def test_a_different_mode_does_not_inherit_the_key(monkeypatch, tmp_path):
    import services.planned_dedupe as mem

    monkeypatch.setattr(mem, "STORE_PATH", tmp_path / "planned.json")
    remember_planned_dedupe(
        source_connector_id="src", source_table="dups.csv",
        dest_connector_id="dst", dest_table="orders",
        sync_mode="full_refresh_overwrite", dedupe_key="id",
    )
    key, _eq, _mode = dedupe_for_start(
        source_connector_id="src", source_table="dups.csv",
        dest_connector_id="dst", dest_table="orders",
        sync_mode="full_refresh_append",
    )
    assert key == ""


def test_a_later_plan_without_a_key_clears_it(monkeypatch, tmp_path):
    import services.planned_dedupe as mem

    monkeypatch.setattr(mem, "STORE_PATH", tmp_path / "planned.json")
    remember_planned_dedupe(
        source_connector_id="src", source_table="dups.csv",
        dest_connector_id="dst", dest_table="orders",
        sync_mode="full_refresh_overwrite", dedupe_key="id",
    )
    remember_planned_dedupe(
        source_connector_id="src", source_table="dups.csv",
        dest_connector_id="dst", dest_table="orders",
        sync_mode="full_refresh_overwrite", dedupe_key="",
    )
    key, _eq, _mode = dedupe_for_start(
        source_connector_id="src", source_table="dups.csv",
        dest_connector_id="dst", dest_table="orders",
        sync_mode="full_refresh_overwrite",
    )
    assert key == ""


def test_a_blank_mode_keeps_the_plans_mode(monkeypatch, tmp_path):
    import services.planned_dedupe as mem

    monkeypatch.setattr(mem, "STORE_PATH", tmp_path / "planned.json")
    remember_planned_dedupe(
        source_connector_id="src", source_table="dups.csv",
        dest_connector_id="dst", dest_table="orders",
        sync_mode="full_refresh_overwrite", dedupe_key="id",
    )
    key, _eq, mode = dedupe_for_start(
        source_connector_id="src", source_table="dups.csv",
        dest_connector_id="dst", dest_table="orders",
    )
    assert key == "id"
    assert mode == "full_refresh_overwrite"


def test_start_transfer_forwards_the_plans_key(monkeypatch, tmp_path):
    """The regression: start_transfer used to re-plan with an empty key."""
    import services.planned_dedupe as mem
    from src.ai.copilot.query_tools import _tool_result
    from src.ai.copilot.transfer_tools import start_transfer

    monkeypatch.setattr(mem, "STORE_PATH", tmp_path / "planned.json")
    remember_planned_dedupe(
        source_connector_id="src", source_table="dups.csv",
        dest_connector_id="dst", dest_table="orders",
        sync_mode="full_refresh_overwrite", dedupe_key="id",
    )
    seen: dict = {}

    def _plan(**kwargs):
        seen.update(kwargs)
        return _tool_result("plan_transfer", success=False, error="stop after args")

    monkeypatch.setattr("src.ai.copilot.transfer_tools.plan_transfer", _plan)
    result = start_transfer(
        source_connector_id="src", source_table="dups.csv",
        dest_connector_id="dst", dest_table="orders",
        sync_mode="full_refresh_overwrite",
    )
    assert seen["dedupe_key"] == "id"
    assert result.success is False
    assert "stop after args" in (result.error or "")
