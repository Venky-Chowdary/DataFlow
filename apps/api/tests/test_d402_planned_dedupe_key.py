"""DW-D402: a start that omits dedupe_key still uses the plan's key."""

from __future__ import annotations

import pytest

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


def test_table_case_and_composite_separators_match(monkeypatch, tmp_path):
    import services.planned_dedupe as mem

    monkeypatch.setattr(mem, "STORE_PATH", tmp_path / "planned.json")
    remember_planned_dedupe(
        source_connector_id="src", source_table="Dups.CSV",
        dest_connector_id="dst", dest_table="R93R_DUP_OW",
        sync_mode="full_refresh_overwrite", dedupe_key="id; name",
    )
    key, _eq, _mode = dedupe_for_start(
        source_connector_id="SRC", source_table="dups.csv",
        dest_connector_id="dst", dest_table="r93r_dup_ow",
        sync_mode="full_refresh_overwrite",
    )
    assert key == "id,name"


def test_source_id_and_destination_name_are_the_same_connector(monkeypatch, tmp_path):
    import services.planned_dedupe as mem

    monkeypatch.setattr(mem, "STORE_PATH", tmp_path / "planned.json")
    monkeypatch.setattr(
        mem, "_resolve_connector",
        lambda ref: {"src": "src", "Dest": "dst-1", "dst-1": "dst-1"}.get(str(ref), ""),
    )
    remember_planned_dedupe(
        source_connector_id="src", source_table="dups.csv",
        dest_connector_name="Dest", dest_table="orders",
        sync_mode="full_refresh_overwrite", dedupe_key="id",
    )
    key, _eq, _mode = dedupe_for_start(
        source_connector_id="src", source_table="dups.csv",
        dest_connector_id="dst-1", dest_table="orders",
        sync_mode="full_refresh_overwrite",
    )
    assert key == "id"


def test_a_different_connector_pair_with_the_same_tables_does_not_inherit(monkeypatch, tmp_path):
    """Staging and prod can share table names. Only the planned pair collapses."""
    import services.planned_dedupe as mem

    monkeypatch.setattr(mem, "STORE_PATH", tmp_path / "planned.json")
    monkeypatch.setattr(mem, "_resolve_connector", lambda ref: str(ref or ""))
    remember_planned_dedupe(
        source_connector_id="s3-a", source_table="data.csv",
        dest_connector_id="pg-a", dest_table="orders",
        sync_mode="full_refresh_overwrite", dedupe_key="id",
    )
    planned = dedupe_for_start(
        source_connector_id="s3-a", source_table="data.csv",
        dest_connector_id="pg-a", dest_table="orders",
        sync_mode="full_refresh_overwrite",
    )
    other_dest = dedupe_for_start(
        source_connector_id="s3-a", source_table="data.csv",
        dest_connector_id="pg-b", dest_table="orders",
        sync_mode="full_refresh_overwrite",
    )
    other_source = dedupe_for_start(
        source_connector_id="s3-b", source_table="data.csv",
        dest_connector_id="pg-a", dest_table="orders",
        sync_mode="full_refresh_overwrite",
    )
    neither = dedupe_for_start(
        source_connector_id="s3-b", source_table="data.csv",
        dest_connector_id="pg-b", dest_table="orders",
        sync_mode="full_refresh_overwrite",
    )
    assert planned[0] == "id"
    assert other_dest[0] == ""
    assert other_source[0] == ""
    assert neither[0] == ""


def test_an_unresolved_spelling_matches_only_that_raw_ref(monkeypatch, tmp_path):
    import services.planned_dedupe as mem

    monkeypatch.setattr(mem, "STORE_PATH", tmp_path / "planned.json")
    monkeypatch.setattr(mem, "_resolve_connector", lambda _ref: "")
    remember_planned_dedupe(
        source_connector_id="bucket-a", source_table="data.csv",
        dest_connector_id="pg-a", dest_table="orders",
        sync_mode="full_refresh_overwrite", dedupe_key="id",
    )
    same = dedupe_for_start(
        source_connector_id="Bucket-A", source_table="data.csv",
        dest_connector_id="PG-A", dest_table="orders",
        sync_mode="full_refresh_overwrite",
    )
    other = dedupe_for_start(
        source_connector_id="bucket-b", source_table="data.csv",
        dest_connector_id="pg-b", dest_table="orders",
        sync_mode="full_refresh_overwrite",
    )
    assert same[0] == "id"
    assert other[0] == ""


def test_a_corrupt_store_refuses_only_a_known_file_source(monkeypatch, tmp_path):
    import services.planned_dedupe as mem
    from services.planned_dedupe import PlannedDedupeUnresolved

    path = tmp_path / "planned.json"
    path.write_text("{", encoding="utf-8")
    monkeypatch.setattr(mem, "STORE_PATH", path)
    with pytest.raises(PlannedDedupeUnresolved, match="could not be read"):
        dedupe_for_start(
            source_connector_id="src", source_table="dups.csv",
            dest_connector_id="dst", dest_table="orders",
            sync_mode="full_refresh_overwrite", source_kind="file", source_format="csv",
        )
    key, _eq, _mode = dedupe_for_start(
        source_connector_id="src", source_table="dups.csv",
        dest_connector_id="dst", dest_table="orders",
        sync_mode="full_refresh_overwrite",
    )
    assert key == ""


def test_a_plan_is_not_saved_when_there_is_no_route(monkeypatch, tmp_path):
    import services.planned_dedupe as mem

    missing = tmp_path / "absent" / "planned.json"
    monkeypatch.setattr(mem, "STORE_PATH", missing)
    remember_planned_dedupe(dedupe_key="")
    assert not missing.exists()


def test_an_unwritable_store_does_not_raise(monkeypatch, tmp_path):
    import services.planned_dedupe as mem

    blocker = tmp_path / "not-a-directory"
    blocker.write_text("x")
    monkeypatch.setattr(mem, "STORE_PATH", blocker / "planned.json")
    remember_planned_dedupe(
        source_connector_id="src", source_table="dups.csv",
        dest_connector_id="dst", dest_table="orders",
        sync_mode="full_refresh_overwrite", dedupe_key="id",
    )


def test_a_corrupt_store_is_not_overwritten_and_a_file_overwrite_refuses(monkeypatch, tmp_path):
    import services.planned_dedupe as mem
    from services.planned_dedupe import PlannedDedupeUnresolved

    path = tmp_path / "planned.json"
    path.write_text("{", encoding="utf-8")
    monkeypatch.setattr(mem, "STORE_PATH", path)
    remember_planned_dedupe(
        source_connector_id="src", source_table="dups.csv",
        dest_connector_id="dst", dest_table="orders",
        sync_mode="full_refresh_overwrite", dedupe_key="id",
    )
    assert path.read_text(encoding="utf-8") == "{"
    with pytest.raises(PlannedDedupeUnresolved, match="could not be read"):
        dedupe_for_start(
            source_connector_id="src", source_table="dups.csv",
            dest_connector_id="dst", dest_table="orders",
            sync_mode="full_refresh_overwrite", source_format="csv",
        )


def test_an_expired_plan_is_not_applied(monkeypatch, tmp_path):
    import services.planned_dedupe as mem

    monkeypatch.setattr(mem, "STORE_PATH", tmp_path / "planned.json")
    remember_planned_dedupe(
        source_connector_id="src", source_table="dups.csv",
        dest_connector_id="dst", dest_table="orders",
        sync_mode="full_refresh_overwrite", dedupe_key="id",
    )
    import json
    path = tmp_path / "planned.json"
    stored = json.loads(path.read_text(encoding="utf-8"))
    for record in stored.values():
        record["expires_at"] = 1
    path.write_text(json.dumps(stored), encoding="utf-8")
    key, _eq, _mode = dedupe_for_start(
        source_connector_id="src", source_table="dups.csv",
        dest_connector_id="dst", dest_table="orders",
        sync_mode="full_refresh_overwrite",
    )
    assert key == ""
    remember_planned_dedupe(
        source_connector_id="other", source_table="dups.csv",
        dest_connector_id="dst", dest_table="orders",
        sync_mode="full_refresh_overwrite", dedupe_key="sku",
    )
    kept = json.loads(path.read_text(encoding="utf-8"))
    assert len(kept) == 1
    assert next(iter(kept.values()))["dedupe_key"] == "sku"


def test_mcp_and_rest_share_the_workspace_and_actor(monkeypatch, tmp_path):
    """TenantScopeMiddleware binds both. The token is that stamp and actor."""
    import services.planned_dedupe as mem
    from services.workspace_filter import bound_workspace_filter

    monkeypatch.setattr(mem, "STORE_PATH", tmp_path / "planned.json")
    with bound_workspace_filter(None, "ws-1", "qa@example.com"):
        remember_planned_dedupe(
            source_connector_id="src", source_table="dups.csv",
            dest_connector_id="dst", dest_table="orders",
            sync_mode="full_refresh_overwrite", dedupe_key="id",
        )
    with bound_workspace_filter(None, "ws-1", "qa@example.com"):
        key, _eq, _mode = dedupe_for_start(
            source_connector_id="src", source_table="dups.csv",
            dest_connector_id="dst", dest_table="orders",
            sync_mode="full_refresh_overwrite",
        )
    assert key == "id"
    with bound_workspace_filter(None, "ws-2", "qa@example.com"):
        key, _eq, _mode = dedupe_for_start(
            source_connector_id="src", source_table="dups.csv",
            dest_connector_id="dst", dest_table="orders",
            sync_mode="full_refresh_overwrite",
        )
    assert key == ""


def test_remember_failure_does_not_fail_the_plan(monkeypatch):
    from src.ai.copilot.transfer_tools import _remember_plan_dedupe

    def _boom(**_kwargs):
        raise PermissionError("read-only volume")

    monkeypatch.setattr("services.planned_dedupe.remember_planned_dedupe", _boom)
    _remember_plan_dedupe(
        source_connector_id="src", source_table="dups.csv",
        dest_connector_id="dst", dest_table="orders", dedupe_key="id",
    )


def test_a_saved_plan_policy_is_not_replaced_by_memory(monkeypatch, tmp_path):
    import services.planned_dedupe as mem
    from services.planned_dedupe import inherit_omitted_dedupe

    monkeypatch.setattr(mem, "STORE_PATH", tmp_path / "planned.json")
    remember_planned_dedupe(
        source_connector_id="src", source_table="dups.csv",
        dest_connector_id="dst", dest_table="orders",
        sync_mode="full_refresh_overwrite", dedupe_key="id",
    )
    key, _eq, _mode = inherit_omitted_dedupe(
        source_connector_id="src", source_table="dups.csv",
        dest_connector_id="dst", dest_table="orders",
        sync_mode="full_refresh_overwrite",
        plan_policies={"dedupe_key": "sku"},
    )
    assert key == ""
