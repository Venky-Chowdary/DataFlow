"""D416 — a string transform on a SQL Server NVARCHAR column keeps it national.

QA r56-r75: SQL Server → SQL Server ``incremental_upsert`` with ``name``
[strip_controls, trim, lower] and ``note`` [trim, default:NA] failed at 0 rows
"2 mapping(s) require review before Execute: name → name; note → note". The
plan typed both as ``VARCHAR → NVARCHAR(MAX) COLLATE Latin1_General_CI_AS``
(confidence 0.7, lossy_cast), even with user_override on every mapping. The
same transforms from PostgreSQL, SFTP or MongoDB planned lossless, and the
route without transforms ran 30/30.

Root cause: the shaped image re-inferred each transformed column from its
values and spelled it bare ``VARCHAR``. Under a SQL Server source that token
is a code-page declaration, so the column's own ``NVARCHAR`` read as a
national-charset invent. A text step keeps the source's Unicode repertoire.
The live route runs in CI: ``test_d416_sqlserver_string_transform_live.py``.
"""

from __future__ import annotations

import pytest

_TRANSFORMS = {"name": ["strip_controls", "trim", "lower"], "note": ["trim", "default:NA"]}
_COLUMNS = ["id", "name", "note"]
_SAMPLE = [
    {"id": 1, "name": "  Zoë\x07 ÅSA ", "note": None},
    {"id": 2, "name": "東京 😀", "note": "  keep  "},
]


def _shaped(column_types: dict[str, str]) -> tuple[dict, list[dict], dict[str, list[str]]]:
    from services.column_transform_chain import split_column_transforms
    from src.ai.copilot.transfer_tools import _shape_plan_image

    _scalar, pipelines = split_column_transforms(dict(_TRANSFORMS))
    rows = [
        {"name": c, "inferred_type": column_types[c], "nullable": True, "samples": []}
        for c in _COLUMNS
    ]
    shaped = _shape_plan_image(pipelines, list(_COLUMNS), rows, list(_SAMPLE), "sqlserver")
    assert not isinstance(shaped, str), shaped
    recipe, src_rows, _shaped_rows, samples = shaped
    return recipe, src_rows, samples


def _plan(column_types: dict[str, str], *, sync_mode: str = "incremental_upsert") -> list[dict]:
    from services.mapping_pipeline import run_mapping_pipeline

    _recipe, src_rows, samples = _shaped(column_types)
    out = run_mapping_pipeline(
        [r["name"] for r in src_rows],
        [],
        source_schemas=src_rows,
        target_schemas=[],
        source_samples=samples,
        validation_mode="strict",
        destination_db_type="sqlserver",
        source_db_type="sqlserver",
        sync_mode=sync_mode,
        destination_table_exists=False,
        source_types_authoritative=True,
        use_llm=False,
    )
    return list(out["mappings"])


@pytest.mark.parametrize("sync_mode", ["incremental_upsert", "full_refresh_overwrite"])
@pytest.mark.parametrize("declared", ["NVARCHAR(100)", "NVARCHAR(MAX)", "NCHAR(40)"])
def test_transformed_nvarchar_plans_lossless_nvarchar_with_no_review(declared, sync_mode) -> None:
    from preflight.risk_contract import mapping_review_cleared

    from services.mapping_pipeline import assert_mappings_executable

    mappings = _plan({"id": "INT", "name": declared, "note": declared}, sync_mode=sync_mode)
    by_source = {m["source"]: m for m in mappings}
    for column in ("name", "note"):
        m = by_source[column]
        target = str(m.get("target_type") or "").upper()
        assert target.startswith("NVARCHAR"), m
        assert m.get("conversion_class") == "lossless", m
        assert m.get("fidelity") != "lossy_cast", m
        assert not m.get("requires_review") or mapping_review_cleared(m), m
        assert float(m.get("confidence") or 0) >= 0.85, m
    assert_mappings_executable(mappings)


def test_the_shaped_carrier_is_the_one_execute_creates() -> None:
    """Validate and Execute read one rule (recipe_output_schema via shaped_schema)."""
    from services.shape_apply import build_shape_runner, shaped_schema

    declared = {"id": "INT", "name": "NVARCHAR(100)", "note": "NVARCHAR(200)"}
    recipe, src_rows, _samples = _shaped(declared)
    plan_types = {r["name"]: r["inferred_type"] for r in src_rows}
    runner = build_shape_runner(
        recipe, source_columns=list(_COLUMNS), source_types=declared, typed_values=True
    )
    assert runner is not None
    shaped = runner.records([dict(r) for r in _SAMPLE])
    shaped.extend(runner.drain())
    execute_types = shaped_schema(runner, shaped, declared)
    assert plan_types["name"] == execute_types["name"] == "NVARCHAR(MAX)"
    assert plan_types["note"] == execute_types["note"] == "NVARCHAR(MAX)"
    assert plan_types["id"] == execute_types["id"] == "INT"


def test_a_code_page_text_column_is_not_promoted_to_national() -> None:
    """Only a national source keeps a national carrier; VARCHAR stays text."""
    _recipe, src_rows, _samples = _shaped({"id": "INT", "name": "VARCHAR(40)", "note": "TEXT"})
    types = {r["name"]: r["inferred_type"] for r in src_rows}
    assert not types["name"].upper().startswith("N"), types
    assert not types["note"].upper().startswith("N"), types


def test_a_typed_step_still_retypes_a_national_column() -> None:
    """``trim, int`` makes a number: the national rule only covers text output."""
    from services.column_transform_chain import compile_column_chains
    from services.shape_preflight import shaped_preflight_image

    recipe, refusal = compile_column_chains({"name": ["trim", "integer"]}, ["id", "name"])
    if refusal:
        pytest.skip(f"chain vocabulary differs: {refusal}")
    image = shaped_preflight_image(
        recipe,
        columns=["id", "name"],
        column_types={"id": "INT", "name": "NVARCHAR(10)"},
        sample_rows=[{"id": 1, "name": " 42 "}, {"id": 2, "name": "7"}],
        typed_values=True,
    )
    assert not str(image.column_types["name"]).upper().startswith("NVARCHAR"), image.column_types


def _lossy(**extra) -> dict:
    mapping = {
        "source": "name",
        "target": "name",
        "source_type": "NVARCHAR(100)",
        "target_type": "VARCHAR(10)",
        "transform": "none",
        "fidelity": "lossy_cast",
        "type_narrowing": True,
        "requires_review": True,
        "confidence": 0.7,
    }
    mapping.update(extra)
    return mapping


def test_a_genuine_fidelity_review_names_the_override_that_clears_it() -> None:
    """AC-2: R6c sent user_override on every mapping and got the same bare refusal.

    user_override clears an ambiguous match; a lossy one clears with a signed
    Migration Risk Contract. The refusal says so instead of leaving the
    operator to retry an override that cannot apply.
    """
    from services.mapping_pipeline import assert_mappings_executable

    with pytest.raises(ValueError) as refused:
        assert_mappings_executable([_lossy(user_override=True)])
    text = str(refused.value)
    assert "1 mapping(s) require review before Execute: name → name" in text
    assert "risk_acceptance" in text and "not by user_override alone" in text, text


def test_the_documented_override_clears_its_own_review() -> None:
    from preflight.risk_contract import make_clearing_risk_contract

    from services.mapping_pipeline import assert_mappings_executable

    mapping = _lossy()
    mapping["risk_contract"] = make_clearing_risk_contract(
        column="name",
        source_type="NVARCHAR(100)",
        destination_type="VARCHAR(10)",
        execution_policy="QUARANTINE_ROW",
        approved_by="operator@example.com",
        reason="D416 override",
    )
    assert_mappings_executable([mapping])


def test_an_ambiguous_review_keeps_its_plain_refusal() -> None:
    from services.mapping_pipeline import assert_mappings_executable

    ambiguous = {
        "source": "amount", "target": "amt", "source_type": "DECIMAL(10,2)",
        "target_type": "DECIMAL(10,2)", "requires_review": True, "confidence": 0.8,
    }
    with pytest.raises(ValueError) as refused:
        assert_mappings_executable([ambiguous])
    assert "risk_acceptance" not in str(refused.value)
