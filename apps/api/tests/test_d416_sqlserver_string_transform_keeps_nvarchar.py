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
    assert plan_types["name"] == execute_types["name"] == "NVARCHAR(100)"  # sql_lower is 1:1
    assert plan_types["note"] == execute_types["note"] == "NVARCHAR(200)"  # default:NA keeps 200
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


# ------------------------------------------------- widths: run 2, existing tables, lengthening


def _image(chains: dict, types: dict[str, str]) -> dict[str, str]:
    from services.column_transform_chain import compile_column_chains
    from services.shape_preflight import shaped_preflight_image

    recipe, refusal = compile_column_chains(chains, list(types))
    assert not refusal, refusal
    return dict(shaped_preflight_image(
        recipe, columns=list(types), column_types=types,
        sample_rows=[{c: "x" for c in types}], typed_values=True,
    ).column_types)


def _into_existing(chains: dict, source: dict[str, str], dest: dict[str, str],
                   key: str = "") -> list[dict]:
    from services.mapping_pipeline import run_mapping_pipeline

    shaped = _image(chains, source)
    out = run_mapping_pipeline(
        list(shaped), list(dest),
        source_schemas=[{"name": c, "inferred_type": t, "samples": ["x"]} for c, t in shaped.items()],
        target_schemas=[{"name": c, "inferred_type": t, "samples": [],
                         **({"is_primary_key": True} if c == key else {})} for c, t in dest.items()],
        source_samples={c: ["x"] for c in shaped},
        validation_mode="strict", destination_db_type="sqlserver", source_db_type="sqlserver",
        sync_mode="full_refresh_overwrite", destination_table_exists=True,
        source_types_authoritative=True, use_llm=False,
    )
    return list(out["mappings"])


def _no_review(mappings: list[dict]) -> None:
    from services.mapping_pipeline import assert_mappings_executable

    for m in mappings:
        assert not m.get("requires_review"), m
        assert m.get("fidelity") != "lossy_cast", m
    assert_mappings_executable(mappings)


def _created(mapping: dict) -> str:
    return str(mapping["target_type"]).split(" COLLATE ")[0]


@pytest.mark.parametrize("key", ["", "code"])
def test_run_two_into_the_table_run_one_created_is_not_reviewed(key) -> None:
    """Run 1 creates the carrier from the shaped type; run 2 plans onto exactly that."""
    chains = {"code": ["trim", "upper"], "note": ["trim", "default:NA"]}
    source = {"code": "NVARCHAR(40)", "note": "NVARCHAR(200)"}
    first = {m["source"]: _created(m) for m in _plan_create(chains, source)}
    assert first == {"code": "NVARCHAR(40)", "note": "NVARCHAR(200)"}, first
    _no_review(_into_existing(chains, source, first, key=key))


def _plan_create(chains: dict, source: dict[str, str]) -> list[dict]:
    from services.mapping_pipeline import run_mapping_pipeline

    shaped = _image(chains, source)
    return list(run_mapping_pipeline(
        list(shaped), [],
        source_schemas=[{"name": c, "inferred_type": t, "samples": ["x"]} for c, t in shaped.items()],
        target_schemas=[], source_samples={c: ["x"] for c in shaped},
        validation_mode="strict", destination_db_type="sqlserver", source_db_type="sqlserver",
        sync_mode="full_refresh_overwrite", destination_table_exists=False,
        source_types_authoritative=True, use_llm=False,
    )["mappings"])


def test_trim_into_an_operators_existing_nvarchar_50_keeps_the_width() -> None:
    assert _image({"name": ["strip_controls", "trim"]}, {"name": "NVARCHAR(50)"}) == {
        "name": "NVARCHAR(50)"
    }
    _no_review(_into_existing({"name": ["strip_controls", "trim"]},
                              {"name": "NVARCHAR(50)"}, {"name": "NVARCHAR(50)"}))


def test_trim_lower_into_an_existing_nvarchar_100_is_not_reviewed() -> None:
    """The QA chain itself: sql_lower maps one code point to one, so (trim, lower)
    on NVARCHAR(100) stays NVARCHAR(100) and the operator's table is not reviewed."""
    assert _image({"name": ["trim", "lower"]}, {"name": "NVARCHAR(100)"}) == {
        "name": "NVARCHAR(100)"
    }
    _no_review(_into_existing({"name": ["trim", "lower"]},
                              {"name": "NVARCHAR(100)"}, {"name": "NVARCHAR(100)"}))
    _no_review(_into_existing({"name": ["strip_controls", "trim", "upper"]},
                              {"name": "NVARCHAR(100)"}, {"name": "NVARCHAR(100)"}))


def test_a_key_column_keeps_its_width_so_the_key_rule_is_unchanged() -> None:
    """trim on a NVARCHAR(450) key stays 450: the key is never re-opened to MAX."""
    assert _image({"code": ["trim"]}, {"code": "NVARCHAR(450)"}) == {"code": "NVARCHAR(450)"}
    _no_review(_into_existing({"code": ["trim"]}, {"code": "NVARCHAR(450)"},
                              {"code": "NVARCHAR(450)"}, key="code"))


@pytest.mark.parametrize(
    ("chain", "declared", "expected"),
    [
        (["trim", "default:a much longer default literal"], "NVARCHAR(2)", "NVARCHAR(29)"),
        (["trim", "lower"], "NVARCHAR(100)", "NVARCHAR(100)"),   # sql_lower: 'İ' → 'i'
        (["trim", "upper"], "NVARCHAR(10)", "NVARCHAR(10)"),     # sql_upper: one to one
        (["trim", "lower"], "NVARCHAR(600)", "NVARCHAR(600)"),   # not lengthened: kept
        (["trim"], "NCHAR(40)", "NVARCHAR(40)"),                 # never re-padded
        (["trim", "upper"], "NVARCHAR(MAX)", "NVARCHAR(MAX)"),
    ],
)
def test_a_lengthening_step_widens_to_its_bound(chain, declared, expected) -> None:
    assert _image({"c": chain}, {"c": declared}) == {"c": expected}


def test_the_lengthened_value_fits_the_widened_carrier() -> None:
    """The bound is real: the worst-case values land within it."""
    from services.shape_apply import build_shape_runner

    recipe_types = {"lo": "NVARCHAR(3)", "up": "NVARCHAR(2)", "df": "NVARCHAR(2)"}
    from services.column_transform_chain import compile_column_chains

    recipe, _ = compile_column_chains(
        {"lo": ["lower"], "up": ["upper"], "df": ["default:a much longer default literal"]},
        list(recipe_types),
    )
    widths = {c: int(t[len("NVARCHAR("):-1]) for c, t in _image(
        {"lo": ["lower"], "up": ["upper"], "df": ["default:a much longer default literal"]},
        recipe_types).items()}
    runner = build_shape_runner(recipe, source_columns=list(recipe_types),
                                source_types=recipe_types, typed_values=True)
    rows = runner.records([{"lo": "İİİ", "up": "ΐΐ", "df": None}])
    for col, value in rows[0].items():
        assert len(value.encode("utf-16-le")) // 2 <= widths[col], (col, value, widths)
