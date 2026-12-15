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
