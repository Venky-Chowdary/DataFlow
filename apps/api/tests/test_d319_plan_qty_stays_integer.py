"""DW-D319: a file plan must not map a numeric column to TEXT because of one stray.

29 integers and ``NOTANUMBER`` in ``qty``. The plan used to call the column
text, the destination was created as text, and the one bad row was quarantined
while 29 text values were written. The column stays an integer. The stray is
quarantined at write. A declared database sample is not re-voted.
"""

from __future__ import annotations


def _qty_rows() -> list[dict[str, str]]:
    rows = [{"qty": str(i * 10)} for i in range(1, 30)]
    rows.append({"qty": "NOTANUMBER"})
    return rows


def test_object_plan_keeps_qty_integer():
    from services.object_store_introspect import profile_object_batch

    rows = _qty_rows()
    profiled = profile_object_batch(["qty"], [[row["qty"]] for row in rows])
    assert profiled["schema"]["qty"] in {"INTEGER", "BIGINT"}, profiled["schema"]


def test_file_mapping_plan_targets_integer_not_text():
    from services.mapping_pipeline import run_mapping_pipeline
    from services.type_system import normalize_logical_type

    rows = _qty_rows()
    result = run_mapping_pipeline(
        ["qty"],
        [],
        source_schemas=[{"name": "qty", "inferred_type": "VARCHAR"}],
        source_samples={"qty": [row["qty"] for row in rows]},
        file_format="csv",
        destination_db_type="sqlite",
        destination_table_exists=False,
        source_types_authoritative=False,
        use_llm=False,
    )
    mapping = result["mappings"][0]
    assert normalize_logical_type(str(mapping.get("target_type") or "")) == "integer", mapping
    assert normalize_logical_type(str(mapping.get("source_type") or "")) == "integer", mapping


def test_database_sample_with_one_stray_stays_text():
    from services.data_profiler import profile_dataset

    schema = profile_dataset(["qty"], _qty_rows())["schema"]
    assert schema["qty"] in {"VARCHAR", "TEXT"}, schema


def test_numeric_promotion_needs_twenty_numbers_and_under_one_fifth_strays():
    """1 stray in 6 (16.7%) is not enough. 19 numbers stay text; 20 promote."""
    from services.schema_inference import infer_column

    def kind(n_numbers: int, strays: list[str]) -> str:
        values = [str(i) for i in range(1, n_numbers + 1)] + strays
        return infer_column(values, field_name="qty", invalid_calendar_votes=True)["logical_type"]

    assert kind(5, ["NOTANUMBER"]) == "VARCHAR"  # 1 of 6
    assert kind(19, ["NOTANUMBER"]) == "VARCHAR"
    assert kind(20, ["NOTANUMBER"]) == "INTEGER"
    assert kind(20, ["a", "b", "c", "d", "e"]) == "VARCHAR"  # 5 of 25 is exactly one fifth
    assert kind(20, ["a", "b", "c", "d"]) == "INTEGER"  # 4 of 24 is under one fifth


def test_signed_leading_zero_is_an_identifier_not_a_quarantine_stray():
    """'+007' and '-007' stay text. '0', '-0' and '0.5' stay numbers."""
    from services.schema_inference import infer_column, leading_zero_identifier

    assert leading_zero_identifier("+007") and leading_zero_identifier("-007")
    assert leading_zero_identifier("007")
    assert leading_zero_identifier("00")
    assert leading_zero_identifier("0042")
    assert leading_zero_identifier(" 007 ")
    assert not leading_zero_identifier("0")
    assert not leading_zero_identifier("-0")
    assert not leading_zero_identifier("0.5")
    # A fraction, a decimal comma, and an exponent are numbers (D467).
    for number in ("0,5", "0,07", "0,500", "00.5", "00,5", "01e3", "0e5", "0E0", "12,50"):
        assert not leading_zero_identifier(number), number
    # A 2+ digit integer part that starts with 0 and is not all zeros is
    # padding. '01,5' and '007.5' would store 1.5 and 7.5 and drop the zero,
    # so they stay identifiers. '0,5' and '00.5' are the number zero (D467).
    assert leading_zero_identifier("01,5")
    assert leading_zero_identifier("007.5")
    assert leading_zero_identifier("+01.50")
    from services.transform_engine import apply_transform

    for number in ("0,5", "0,07", "00.5", "0e5", "01e3"):
        value, err = apply_transform(number, "decimal")
        assert err is None, (number, err)
        assert value is not None
    values = [str(i) for i in range(1, 30)] + ["+007"]
    intel = infer_column(values, field_name="qty", invalid_calendar_votes=True)
    assert intel["logical_type"] == "VARCHAR", intel


def test_declared_integer_file_schema_loses_to_a_leading_zero():
    """The file declaration must not keep INTEGER once a sample has 007."""
    from services.mapping_pipeline import run_mapping_pipeline
    from services.preflight_service import run_file_preflight
    from services.type_system import normalize_logical_type

    values = [str(i) for i in range(1, 30)] + ["007", "0042"]
    for declared, name in (("INTEGER", "qty"), ("BIGINT", "code"), ("INTEGER", "qty")):
        planned = run_mapping_pipeline(
            [name], [],
            source_schemas=[{"name": name, "inferred_type": declared}],
            source_samples={name: values},
            file_format="csv",
            destination_db_type="postgresql",
            source_db_type="s3",
            destination_table_exists=False,
            source_types_authoritative=False,
            use_llm=False,
        )
        mapping = planned["mappings"][0]
        assert normalize_logical_type(str(mapping.get("target_type") or "")) in {"string", "text"}, (
            declared, name, mapping,
        )
        assert normalize_logical_type(str(mapping.get("source_type") or "")) in {"string", "text"}, mapping
    rows = [{"qty": v} for v in values]
    preflight = run_file_preflight(
        columns=["qty"],
        column_types={"qty": "VARCHAR"},
        row_count=len(rows),
        mappings=[planned["mappings"][0]],
        destination_connected=True,
        sample_rows=rows,
        source_kind="database",
        source_format="s3",
        destination_db_type="postgresql",
        destination_table_exists=False,
        destination_can_create=True,
        destination_can_write=True,
        sync_mode="full_refresh_overwrite",
    )
    kept = [w for w in preflight.get("warnings") or [] if w.get("id") == "mixed_type_text"]
    assert kept and "007" in kept[0]["message"] and "leading zero" in kept[0]["message"], kept
    blockers = " ".join(str(b) for b in (preflight.get("blockers") or []))
    assert "VARCHAR → BIGINT" not in blockers and "VARCHAR -> BIGINT" not in blockers, blockers


def test_plan_sample_keeps_a_leading_zero_past_the_first_twenty():
    """plan_transfer profiles 20 values. Row 29's 007 still has to be one of them."""
    from src.ai.copilot.transfer_tools import _column_samples

    rows = [{"qty": str(i)} for i in range(1, 30)]
    rows.append({"qty": "007"})
    rows.append({"qty": "0042"})
    sampled = _column_samples(rows, ["qty"])["qty"]
    assert "007" in sampled, sampled
    from services.mapping_pipeline import run_mapping_pipeline
    from services.type_system import normalize_logical_type

    planned = run_mapping_pipeline(
        ["qty"], [],
        source_schemas=[{"name": "qty", "inferred_type": "VARCHAR"}],
        source_samples={"qty": sampled},
        file_format="csv",
        destination_db_type="postgresql",
        source_db_type="s3",
        destination_table_exists=False,
        source_types_authoritative=False,
        use_llm=False,
    )
    mapping = planned["mappings"][0]
    assert normalize_logical_type(str(mapping.get("target_type") or "")) in {"string", "text"}, mapping


def test_database_integer_declaration_is_not_demoted_by_a_leading_zero():
    from services.mapping_pipeline import run_mapping_pipeline
    from services.type_system import normalize_logical_type

    planned = run_mapping_pipeline(
        ["qty"], [],
        source_schemas=[{"name": "qty", "inferred_type": "INTEGER"}],
        source_samples={"qty": [str(i) for i in range(1, 10)] + ["007"]},
        file_format="",
        destination_db_type="postgresql",
        source_db_type="postgresql",
        destination_table_exists=False,
        source_types_authoritative=True,
        use_llm=False,
    )
    mapping = planned["mappings"][0]
    assert normalize_logical_type(str(mapping.get("target_type") or "")) == "integer", mapping


def test_leading_zero_identifier_keeps_the_column_text():
    """29 integers plus 007 and 0042 are codes. 0 and 0.5 stay numbers."""
    from services.schema_inference import infer_column

    codes = [str(i) for i in range(1, 30)] + ["007", "0042"]
    intel = infer_column(codes, field_name="qty", invalid_calendar_votes=True)
    assert intel["logical_type"] == "VARCHAR", intel
    assert any("leading zero" in note for note in intel.get("notes") or []), intel
    plain = [str(i) for i in range(1, 29)] + ["0"]
    assert infer_column(plain, field_name="qty", invalid_calendar_votes=True)["logical_type"] == "INTEGER"
    tenths = [f"{i}.5" for i in range(1, 20)] + ["0.5"]
    tenths_type = infer_column(tenths, field_name="amount", invalid_calendar_votes=True)["logical_type"]
    assert str(tenths_type).startswith("DECIMAL"), tenths_type
    from services.mapping_pipeline import run_mapping_pipeline
    from services.preflight_service import run_file_preflight
    from services.type_system import normalize_logical_type

    rows = [{"qty": v} for v in codes]
    planned = run_mapping_pipeline(
        ["qty"], [],
        source_schemas=[{"name": "qty", "inferred_type": "VARCHAR"}],
        source_samples={"qty": codes},
        file_format="csv", destination_db_type="sqlite",
        destination_table_exists=False, source_types_authoritative=False, use_llm=False,
    )
    mapping = planned["mappings"][0]
    assert normalize_logical_type(str(mapping.get("target_type") or "")) in {"string", "text"}, mapping
    preflight = run_file_preflight(
        columns=["qty"], column_types={"qty": "VARCHAR"}, row_count=len(rows),
        mappings=[mapping], destination_connected=True, sample_rows=rows,
        source_kind="file", source_format="csv", destination_db_type="sqlite",
        destination_table_exists=False, destination_can_create=True,
        destination_can_write=True, sync_mode="full_refresh_overwrite",
    )
    kept = [w for w in preflight.get("warnings") or [] if w.get("id") == "mixed_type_text"]
    assert kept and "007" in kept[0]["message"] and "leading zero" in kept[0]["message"], kept
    assert not [w for w in preflight.get("warnings") or [] if w.get("id") == "numeric_stray_quarantine"]


def test_plan_discloses_the_stray_that_will_be_quarantined():
    """BR-15: the plan names NOTANUMBER before the run quarantines that row."""
    from services.mapping_pipeline import run_mapping_pipeline
    from services.preflight_service import run_file_preflight

    rows = _qty_rows()
    planned = run_mapping_pipeline(
        ["qty"],
        [],
        source_schemas=[{"name": "qty", "inferred_type": "VARCHAR"}],
        source_samples={"qty": [row["qty"] for row in rows]},
        file_format="csv",
        destination_db_type="sqlite",
        destination_table_exists=False,
        source_types_authoritative=False,
        use_llm=False,
    )
    mapping = planned["mappings"][0]
    preflight = run_file_preflight(
        columns=["qty"],
        column_types={"qty": str(mapping.get("source_type") or "INTEGER")},
        row_count=len(rows),
        mappings=[mapping],
        destination_connected=True,
        sample_rows=rows,
        source_kind="file",
        source_format="csv",
        destination_db_type="sqlite",
        destination_table_exists=False,
        destination_can_create=True,
        destination_can_write=True,
        sync_mode="full_refresh_overwrite",
    )
    named = [
        w for w in preflight.get("warnings") or []
        if w.get("id") == "numeric_stray_quarantine"
    ]
    assert len(named) == 1, preflight.get("warnings")
    text = named[0]["message"]
    assert text.startswith("qty:"), text
    assert "1 of 30" in text and "'NOTANUMBER'" in text and "quarantined" in text, text


def test_na_and_null_strays_get_the_same_quarantine_warning():
    from services.mixed_type_disclosure import numeric_stray_quarantine_warnings

    mapping = [{"source": "qty", "target": "qty", "source_type": "INTEGER", "target_type": "BIGINT"}]
    for stray in ("N/A", "NULL", "NOTANUMBER"):
        rows = [{"qty": str(i)} for i in range(1, 30)] + [{"qty": stray}]
        found = numeric_stray_quarantine_warnings(mapping, rows)
        assert len(found) == 1 and stray in found[0]["message"], (stray, found)


def test_dash_and_nan_among_decimals_are_named_for_quarantine():
    from services.mixed_type_disclosure import numeric_stray_quarantine_warnings
    from services.schema_inference import infer_column

    values = [f"{i}.25" for i in range(1, 21)] + ["-", "nan"]
    intel = infer_column(values, field_name="amount", invalid_calendar_votes=True)
    assert str(intel["logical_type"]).startswith("DECIMAL"), intel
    found = numeric_stray_quarantine_warnings(
        [{"source": "amount", "target": "amount", "source_type": "DECIMAL", "target_type": "DECIMAL"}],
        [{"amount": v} for v in values],
    )
    assert len(found) == 1, found
    text = found[0]["message"]
    assert "'-'" in text and "quarantined" in text, text
    assert "'nan'" in text and "written as NaN" in text, text


def test_column_samples_keep_a_leading_zero_through_row_500_and_do_not_parse_plain_cells():
    """Row 500's 007 is kept. Row 501's is not. Plain cells are not parsed."""
    from services.value_serializer import evidence_text
    from src.ai.copilot.transfer_tools import (
        _COLUMN_SAMPLE_SCAN_ROWS,
        _column_samples,
    )

    kept = [{"qty": str(i)} for i in range(1, _COLUMN_SAMPLE_SCAN_ROWS)]
    kept.append({"qty": "007"})
    assert "007" in _column_samples(kept, ["qty"])["qty"]

    missed = [{"qty": str(i)} for i in range(1, _COLUMN_SAMPLE_SCAN_ROWS + 1)]
    missed.append({"qty": "007"})
    assert "007" not in _column_samples(missed, ["qty"])["qty"]

    calls = {"n": 0}
    real = evidence_text

    def counting(value):
        calls["n"] += 1
        return real(value)

    import services.value_serializer as serializer
    serializer.evidence_text = counting
    try:
        wide = [{f"c{i}": "1" for i in range(40)} for _ in range(2000)]
        _column_samples(wide, [f"c{i}" for i in range(40)])
    finally:
        serializer.evidence_text = real
    # The profile window only. The rest of the 2000 rows are rejected by the
    # first character, so they never reach the identifier check.
    assert calls["n"] == 20 * 40, calls["n"]
