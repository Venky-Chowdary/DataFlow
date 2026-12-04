"""D55: a column Datawrap generated for the source is its name identity.

The destination name is ``create_new_target_name``: a diacritic becomes its
letter, a space or dash becomes an underscore, and a long name is the 63-char
identifier the writer keeps. On a later run onto that table the *name* (the
semantic axis) scores 1.0 instead of the 0.85 every other exact-name pair
carried. Only the name: the pair's type path still decides the overall
confidence, so

* a same-type pair lands in the exact band (0.99, above the 0.85 floor);
* a lossy pair onto its own generated name is still held for review;
* a create-new projection keeps its 0.93 identity cap;
* a different rename is not the generated identifier.
"""

from __future__ import annotations

import pytest

from services.mapping_pipeline import run_mapping_pipeline
from services.mapping_quality import (
    IDENTITY_PASSTHROUGH_CONF_CAP,
    classify_mapping_confidence,
    own_generated_identifier,
    refine_mappings_with_quality,
)
from services.semantic_mapper import create_new_target_name

_LONG = "Customer Lifetime Value Including Returns And Exchanges And More Detail"
_SOURCES = ["Order ID", "naïve col", "col-with-dash", "Updated At", _LONG]


def _rerun(source_type: str, dest_type: str, samples: list[str]) -> list[dict]:
    """Run 2: map the source onto the table run 1 created from it."""
    targets = [create_new_target_name(s) for s in _SOURCES]
    out = run_mapping_pipeline(
        _SOURCES,
        targets,
        source_schemas=[
            {"name": s, "inferred_type": source_type, "samples": samples} for s in _SOURCES
        ],
        target_schemas=[{"name": t, "inferred_type": dest_type} for t in targets],
        destination_db_type="postgresql",
        destination_table_exists=True,
        use_llm=False,
        source_db_type="postgresql",
    )
    rows = out["mappings"]
    assert [r["target"] for r in rows] == targets
    return rows


def test_the_generated_names_are_the_normalizer_output():
    assert len(create_new_target_name(_LONG)) == 63
    assert create_new_target_name("naïve col") == "naive_col"
    for source in _SOURCES:
        assert own_generated_identifier(source, create_new_target_name(source)), source


@pytest.mark.parametrize(
    ("source_type", "dest_type", "samples"),
    [("TEXT", "TEXT", ["a", "b", "c"]), ("INTEGER", "INTEGER", ["1", "2", "3"])],
)
def test_a_rerun_onto_its_own_names_scores_the_name_at_one(source_type, dest_type, samples):
    for row in _rerun(source_type, dest_type, samples):
        assert row["confidence_axes"]["semantic"] == 1.0, row
        # The overall score is the exact same-type band, not a new 1.0 claim.
        assert row["confidence"] == pytest.approx(0.99), row
        assert not row["requires_review"], row


@pytest.mark.parametrize(
    ("source_type", "dest_type", "samples"),
    [
        ("DECIMAL(5,2)", "INT4", ["1.50", "22.25", "3.00"]),
        ("TIMESTAMP", "DATE", ["2024-01-01 10:00:00", "2024-02-02 11:00:00", "2024-03-03 12:00:00"]),
    ],
)
def test_a_lossy_pair_onto_its_own_name_is_still_held(source_type, dest_type, samples):
    for row in _rerun(source_type, dest_type, samples):
        assert row["confidence_axes"]["semantic"] == 1.0, row
        assert row["requires_review"], row
        assert float(row["confidence"]) < 0.85, row


def test_create_new_onto_the_generated_name_keeps_its_cap():
    for source in _SOURCES:
        out = refine_mappings_with_quality(
            [{
                "source": source,
                "target": create_new_target_name(source),
                "source_type": "TEXT",
                "target_type": "TEXT",
                "confidence": 0.99,
                "transform": "none",
                "create_new": True,
            }],
            source_schemas=[{"name": source, "inferred_type": "TEXT", "samples": ["a", "b", "c"]}],
            destination_db_type="postgresql",
        )
        assert out[0]["confidence"] <= IDENTITY_PASSTHROUGH_CONF_CAP, out[0]


def test_a_different_rename_is_not_the_generated_identifier():
    assert not own_generated_identifier("Order ID", "orderid")
    classification = classify_mapping_confidence({
        "source": "Order ID", "target": "orderid", "source_type": "TEXT",
        "target_type": "TEXT", "confidence": 0.95, "transform": "none",
    })
    assert classification["axes"]["semantic"] < 1.0
