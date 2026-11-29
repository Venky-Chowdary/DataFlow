"""DW-D400: a pinned library recipe that preview compiled must execute.

Map sees the recipe output (note renamed to memo). Execute used to compile
the saved recipe against those mapping names and refuse with
"column 'note' is not available", after preview and Validate had already
passed. The pinned version is the program preview ran. A recipe that names
a column the source does not have is still refused, at Validate (both the
plan-scoped call Studio makes and /preflight/run), with that column named.

Carried from PR #436 onto the current base; the plan-scoped Validate, the
pinned-version identity and the stored-upload cases were added here.
"""

from __future__ import annotations

import os
import sqlite3
import uuid
from pathlib import Path

import pytest

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")

_SOURCE = ["id", "name", "note", "qty", "updated_at"]


def _library(tmp_path, monkeypatch):
    monkeypatch.setenv("DATAFLOW_TRANSFORM_LIBRARY_PATH", str(tmp_path / "lib.json"))
    from services import transform_library
    from services.transform_library import FileTransformLibraryStore

    store = FileTransformLibraryStore(tmp_path / "lib.json")
    monkeypatch.setattr(transform_library, "_store", store)
    return store


def _save(store, steps):
    from services.transform_recipe import TransformRecipe

    return store.save(TransformRecipe(name="mahi_qa_20261121_d400_recipe", steps=steps))


def _steps():
    from services.transform_recipe import RecipeStep

    return [
        RecipeStep(column="name", op="trim"),
        RecipeStep(column="note", op="rename_column", output_column="memo"),
        RecipeStep(column="", op="filter_rows", options={"condition": "[id] <> 10", "keep": True}),
    ]


def _shaped_mappings() -> list[dict]:
    """What Map stores after the recipe: memo, not note."""
    return [
        {"source": name, "target": name, "user_override": True, "confidence": 1}
        for name in ("id", "name", "memo", "qty", "updated_at")
    ]


def test_pinned_recipe_compiles_against_the_source_not_the_mapped_image(tmp_path, monkeypatch):
    from services.transform_binding import compile_preflight_recipe, compile_transfer_recipe
    from services.transform_recipe import RecipeStep, compile_recipe
    from src.routers.preflight_router import PreflightRequest
    from types import SimpleNamespace

    store = _library(tmp_path, monkeypatch)
    saved = _save(store, _steps())
    payload, shape = compile_recipe(saved, source_columns=_SOURCE)
    request = SimpleNamespace(
        transform_recipe_id=saved.id,
        transform_recipe_version=saved.version,
        transform_recipe_version_mode="pin",
        transform_recipe_params=None,
        mappings=_shaped_mappings(),
        workspace_id="",
        shape_recipe=payload,
        approved_shape_recipe_hash=shape.recipe_hash,
    )
    assert compile_transfer_recipe(request) is False
    assert request.shape_recipe["steps"][1]["column"] == "note"
    assert request.approved_shape_recipe_hash == shape.recipe_hash

    body = PreflightRequest(
        columns=_SOURCE,
        mappings=_shaped_mappings(),
        shape_recipe=payload,
        transform_recipe_id=saved.id,
        transform_recipe_version=saved.version,
        transform_recipe_version_mode="pin",
    )
    compile_preflight_recipe(body)
    assert body.shape_recipe["steps"][0]["op"] == "trim"

    missing = _save(store, [RecipeStep(column="b", op="trim")])
    refused = PreflightRequest(
        columns=_SOURCE,
        mappings=_shaped_mappings(),
        transform_recipe_id=missing.id,
        transform_recipe_version=missing.version,
        transform_recipe_version_mode="pin",
    )
    with pytest.raises(ValueError, match="column 'b' is not available"):
        compile_preflight_recipe(refused)


def test_pinned_recipe_executes_on_the_engine(tmp_path, monkeypatch):
    """Save, pin, and run through UniversalTransferEngine.execute_tracked."""
    monkeypatch.setenv("DATAFLOW_JOB_STORE", "memory")
    monkeypatch.setenv("DATAFLOW_DISABLE_OBJECT_STORE", "1")
    import src.transfer.engine as engine_mod
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import EndpointConfig, TransferRequest
    from services.transform_recipe import compile_recipe
    from tests.test_property2_golden_path_never_blocked import _FakeMongo

    store = _library(tmp_path, monkeypatch)
    saved = _save(store, _steps())
    payload, shape = compile_recipe(saved, source_columns=_SOURCE)

    src = tmp_path / "src.sqlite"
    dst = tmp_path / "dst.sqlite"
    conn = sqlite3.connect(src)
    conn.execute(
        "CREATE TABLE mahi_qa_20261121_late ("
        "id INTEGER PRIMARY KEY, name TEXT, note TEXT, qty INTEGER, updated_at TEXT)"
    )
    conn.executemany(
        "INSERT INTO mahi_qa_20261121_late VALUES (?, ?, ?, ?, ?)",
        [(i, f"  n{i}  ", f"note-{i}", i, "2026-11-21") for i in range(1, 11)],
    )
    conn.commit()
    conn.close()
    sqlite3.connect(dst).close()

    request = TransferRequest(
        source=EndpointConfig(
            kind="database", format="sqlite", database=str(src), table="mahi_qa_20261121_late",
        ),
        destination=EndpointConfig(
            kind="database", format="sqlite", database=str(dst), table="mahi_qa_20261121_recipe2_pp",
        ),
        mappings=_shaped_mappings(),
        shape_recipe=payload,
        approved_shape_recipe_hash=shape.recipe_hash,
        transform_recipe_id=saved.id,
        transform_recipe_version=saved.version,
        transform_recipe_version_mode="pin",
        sync_mode="full_refresh_overwrite",
        skip_preflight=True,
        validation_mode="off",
        stream_contracts=[{
            "name": "mahi_qa_20261121_late",
            "primary_key": ["id"],
            "selected": True,
        }],
    )
    fake = _FakeMongo()
    monkeypatch.setattr(engine_mod, "get_mongodb_service", lambda: fake)
    job_id = "d400" + uuid.uuid4().hex[:12]
    fake.update_job_status(job_id, "pending", transfer_request={})
    result = UniversalTransferEngine().execute_tracked(request, job_id)
    assert result.success, result.error
    assert request.transform_recipe_version == saved.version

    with sqlite3.connect(dst) as out:
        cols = [row[1] for row in out.execute("PRAGMA table_info(mahi_qa_20261121_recipe2_pp)")]
        rows = out.execute(
            "SELECT id, name, memo FROM mahi_qa_20261121_recipe2_pp ORDER BY id"
        ).fetchall()
    assert "note" not in cols
    assert "memo" in cols
    assert len(rows) == 9
    assert rows[0] == (1, "n1", "note-1")
    assert all(row[0] != 10 for row in rows)


def test_execute_runs_the_pinned_version_preview_compiled(tmp_path, monkeypatch):
    """A library edit after preview never reaches a run pinned to the old version."""
    from types import SimpleNamespace

    from services.transform_binding import compile_preflight_recipe, compile_transfer_recipe
    from services.transform_recipe import RecipeStep, TransformRecipe, compile_recipe
    from src.routers.preflight_router import PreflightRequest

    store = _library(tmp_path, monkeypatch)
    v1 = _save(store, _steps())
    v1_payload, v1_shape = compile_recipe(v1, source_columns=_SOURCE)
    v2 = store.save(TransformRecipe(
        id=v1.id, name=v1.name, steps=[*_steps(), RecipeStep(column="name", op="upper")],
    ))
    assert v2.version == v1.version + 1
    v2_payload, v2_shape = compile_recipe(v2, source_columns=_SOURCE)
    assert v2_shape.recipe_hash != v1_shape.recipe_hash

    def execute(shape_recipe, approved):
        return SimpleNamespace(
            transform_recipe_id=v1.id, transform_recipe_version=v1.version,
            transform_recipe_version_mode="pin", transform_recipe_params=None,
            mappings=_shaped_mappings(), workspace_id="",
            shape_recipe=shape_recipe, approved_shape_recipe_hash=approved,
        )

    # Validate compiles the pinned version, not the library's latest.
    body = PreflightRequest(
        columns=_SOURCE, mappings=_shaped_mappings(), transform_recipe_id=v1.id,
        transform_recipe_version=v1.version, transform_recipe_version_mode="pin",
    )
    compile_preflight_recipe(body)
    assert body.shape_recipe == v1_payload

    # Execute keeps preview's steps and stamps the version and hash they are.
    staged = execute(v1_payload, "")
    assert compile_transfer_recipe(staged) is False
    assert staged.shape_recipe == v1_payload
    assert staged.transform_recipe_version == v1.version
    assert staged.approved_shape_recipe_hash == v1_shape.recipe_hash

    # Nothing staged: Execute compiles the pinned version itself.
    fresh = execute({}, "")
    assert compile_transfer_recipe(fresh) is True
    assert fresh.shape_recipe == v1_payload
    assert fresh.approved_shape_recipe_hash == v1_shape.recipe_hash

    # Steps that are not the pinned version are refused, never run under its name.
    with pytest.raises(ValueError, match="not the same compiled recipe"):
        compile_transfer_recipe(execute(v2_payload, ""))
    with pytest.raises(ValueError, match="was not applied"):
        compile_transfer_recipe(execute(v1_payload, v2_shape.recipe_hash))


def _plan_store(tmp_path, monkeypatch, source: dict | None = None) -> str:
    monkeypatch.setattr("services.transfer_plan_store.STORE_PATH", tmp_path / "plans.json")
    monkeypatch.setattr("services.audit_log.STORE_PATH", tmp_path / "audit.jsonl")
    from services.transfer_plan_service import sync_plan_mappings
    from services.transfer_plan_store import create_plan

    plan = create_plan({
        "name": "d400",
        "source": source or {"kind": "database", "format": "sqlite", "table": "mahi_qa_20261121_late"},
        "destination": {"kind": "database", "format": "postgresql", "connector_id": "dst", "table": "t"},
        "source_columns": list(_SOURCE),
        "source_schema": {c: "TEXT" for c in _SOURCE},
        "target_columns": ["id", "name", "memo", "qty", "updated_at"],
        "target_schema": {c: "TEXT" for c in ("id", "name", "memo", "qty", "updated_at")},
        "sample_rows": [
            {"id": "1", "name": "  n1  ", "note": "note-1", "qty": "1", "updated_at": "2026-11-21"},
        ],
        "policies": {"validation_mode": "strict"},
    })
    sync_plan_mappings(plan.id, _shaped_mappings())
    return plan.id


def test_plan_validate_compiles_the_pinned_recipe_against_the_plan_source(tmp_path, monkeypatch):
    """Studio validates through the plan route; it judges the pinned version too."""
    from unittest.mock import patch

    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from services.transform_recipe import RecipeStep, compile_recipe
    from src.routers import transfer_router

    store = _library(tmp_path, monkeypatch)
    saved = _save(store, _steps())
    payload, _shape = compile_recipe(saved, source_columns=_SOURCE)
    missing = _save(store, [RecipeStep(column="b", op="trim")])
    plan_id = _plan_store(tmp_path, monkeypatch)

    app = FastAPI()
    app.include_router(transfer_router.router, prefix="/api/v1")
    client = TestClient(app)
    seen: dict = {}

    def fake_run(pid, *, acknowledgments=None, shape_recipe=None):
        seen["shape_recipe"] = shape_recipe
        return {"passed": True, "run_id": "pf_d400"}

    def validate(recipe, staged=None):
        return client.post(f"/api/v1/transfer/plans/{plan_id}/preflight", json={
            "shape_recipe": staged,
            "transform_recipe_id": recipe.id,
            "transform_recipe_version": recipe.version,
            "transform_recipe_version_mode": "pin",
        })

    with patch("services.transfer_plan_service.run_plan_preflight", side_effect=fake_run):
        # Map's rows say memo; the plan's source has note. The rename runs.
        ok = validate(saved, staged=payload)
        assert ok.status_code == 200, ok.text
        assert seen["shape_recipe"] == payload
        seen.clear()
        compiled = validate(saved)
        assert compiled.status_code == 200, compiled.text
        assert seen["shape_recipe"] == payload
        seen.clear()
        refused = validate(missing)
    assert refused.status_code == 422, refused.text
    detail = refused.json()["detail"]
    assert "column 'b' is not available" in detail
    assert "run Validate again" in detail
    assert seen == {}, "a recipe that cannot run on the source never reaches the gates"


def test_plan_validate_shapes_a_stored_upload_from_its_own_columns(tmp_path, monkeypatch):
    """The stored upload is the raw file: the recipe reads note, not memo."""
    from unittest.mock import patch

    from services.transform_recipe import compile_recipe
    from services.transfer_plan_service import run_plan_preflight

    store = _library(tmp_path, monkeypatch)
    payload, _shape = compile_recipe(_save(store, _steps()), source_columns=_SOURCE)
    plan_id = _plan_store(
        tmp_path, monkeypatch, source={"kind": "file", "format": "csv", "file_id": "up_d400"},
    )
    upload = [
        {"id": str(i), "name": f"  n{i}  ", "note": f"note-{i}", "qty": str(i), "updated_at": "2026-11-21"}
        for i in range(1, 11)
    ]
    monkeypatch.setattr(
        "services.transfer_plan_service.iter_stored_upload_rows",
        lambda file_id: iter(upload) if file_id == "up_d400" else None,
    )
    captured: dict = {}

    def fake_run_file_preflight(**kw):
        captured["population"] = list(kw.get("population_rows") or [])
        return {"passed": True, "gates": [], "blockers": []}

    with patch("services.transfer_plan_service._preflight") as mock_pf:
        mock_pf.return_value = (
            lambda pf, *_a, **_k: pf,
            lambda mode: 0.85,
            lambda **_k: {
                "connected": True, "table_exists": True, "can_create_table": True,
                "db_type": "postgresql", "column_types": {}, "message": "ok",
            },
            fake_run_file_preflight,
            lambda **_k: [],
        )
        run_plan_preflight(plan_id, shape_recipe=payload)
    population = captured["population"]
    assert len(population) == 9
    assert all("note" not in row and row["memo"].startswith("note-") for row in population)
    assert population[0]["name"] == "n1"


def test_execute_refuses_a_recipe_whose_input_column_the_source_lacks(tmp_path, monkeypatch):
    """The declared input contract is checked against the live read, before any write."""
    monkeypatch.setenv("DATAFLOW_JOB_STORE", "memory")
    monkeypatch.setenv("DATAFLOW_DISABLE_OBJECT_STORE", "1")
    import src.transfer.engine as engine_mod
    from services.transform_recipe import RecipeStep, TransformRecipe, compile_recipe
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import EndpointConfig, TransferRequest
    from tests.test_property2_golden_path_never_blocked import _FakeMongo

    store = _library(tmp_path, monkeypatch)
    saved = store.save(TransformRecipe(
        name="mahi_qa_20261121_d400_contract",
        steps=[RecipeStep(column="name", op="trim")],
        input_columns=["id", "name", "region"],
    ))
    assert saved.status == "active", saved.issues
    # Staged without a source (as a schedule or an API caller can): Execute must still check.
    payload, shape = compile_recipe(saved, source_columns=None)
    assert payload.get("input_columns") == ["id", "name", "region"]

    src = tmp_path / "src.sqlite"
    dst = tmp_path / "dst.sqlite"
    with sqlite3.connect(src) as conn:
        conn.execute("CREATE TABLE mahi_qa_20261121_late (id INTEGER PRIMARY KEY, name TEXT, qty INTEGER)")
        conn.executemany(
            "INSERT INTO mahi_qa_20261121_late VALUES (?, ?, ?)",
            [(i, f"  n{i}  ", i) for i in range(1, 6)],
        )
    sqlite3.connect(dst).close()
    mappings = [
        {"source": name, "target": name, "user_override": True, "confidence": 1}
        for name in ("id", "name", "qty")
    ]
    request = TransferRequest(
        source=EndpointConfig(kind="database", format="sqlite", database=str(src), table="mahi_qa_20261121_late"),
        destination=EndpointConfig(kind="database", format="sqlite", database=str(dst), table="mahi_qa_20261121_contract"),
        mappings=mappings,
        shape_recipe=payload,
        approved_shape_recipe_hash=shape.recipe_hash,
        transform_recipe_id=saved.id,
        transform_recipe_version=saved.version,
        transform_recipe_version_mode="pin",
        sync_mode="full_refresh_overwrite",
        skip_preflight=True,
        validation_mode="off",
        stream_contracts=[{"name": "mahi_qa_20261121_late", "primary_key": ["id"], "selected": True}],
    )
    fake = _FakeMongo()
    monkeypatch.setattr(engine_mod, "get_mongodb_service", lambda: fake)
    job_id = "d400c" + uuid.uuid4().hex[:11]
    fake.update_job_status(job_id, "pending", transfer_request={})
    result = UniversalTransferEngine().execute_tracked(request, job_id)

    assert not result.success
    assert "region" in (result.error or ""), result.error
    assert "Library" in (result.error or ""), result.error
    with sqlite3.connect(dst) as out:
        tables = [row[0] for row in out.execute("SELECT name FROM sqlite_master WHERE type='table'")]
    assert "mahi_qa_20261121_contract" not in tables, "nothing is created or written"


def test_the_recipe_lookup_never_spans_workspaces(tmp_path, monkeypatch):
    """An unstamped request finds unassigned recipes only, as the Library route does."""
    from types import SimpleNamespace

    from services.transform_binding import compile_transfer_recipe
    from services.transform_recipe import RecipeStep, TransformRecipe

    store = _library(tmp_path, monkeypatch)
    owned = store.save(TransformRecipe(
        name="ws_a_recipe", steps=[RecipeStep(column="name", op="trim")], workspace_id="ws_a",
    ))
    unassigned = store.save(TransformRecipe(name="shared", steps=[RecipeStep(column="name", op="trim")]))

    def execute(recipe_id, workspace_id):
        return SimpleNamespace(
            transform_recipe_id=recipe_id, transform_recipe_version=0,
            transform_recipe_version_mode="pin", transform_recipe_params=None,
            mappings=[], workspace_id=workspace_id, shape_recipe={}, approved_shape_recipe_hash="",
        )

    with pytest.raises(ValueError, match="not found"):
        compile_transfer_recipe(execute(owned.id, ""))
    with pytest.raises(ValueError, match="not found"):
        compile_transfer_recipe(execute(owned.id, "ws_b"))
    assert compile_transfer_recipe(execute(owned.id, "ws_a")) is True
    assert compile_transfer_recipe(execute(unassigned.id, "")) is True
    # The Library route answers the same for an unstamped (All view) read.
    assert store.get(owned.id, workspace_id="") is None
