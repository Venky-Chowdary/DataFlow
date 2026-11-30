"""D55: a column Datawrap generated for the source scores 1.0 on a later run.

The destination name is ``create_new_target_name``: a diacritic becomes its
letter, a space or dash becomes an underscore, and a long name is the 63-char
identifier the writer keeps. Semantic and overall confidence are 1.0. A
different rename is not that identity. Create-new proof does not call 1.0 an
overclaim.
"""

from __future__ import annotations

from services.mapping_proof import build_mapping_proof
from services.mapping_quality import (
    apply_confidence_class,
    classify_mapping_confidence,
    own_generated_identifier,
)
from services.semantic_mapper import create_new_target_name

_LONG = "Customer Lifetime Value Including Returns And Exchanges And More Detail"


def _pair(source: str, target: str | None = None) -> dict:
    return {
        "source": source,
        "target": target if target is not None else create_new_target_name(source),
        "source_type": "TEXT",
        "target_type": "TEXT",
        "confidence": 0.95,
        "transform": "none",
    }


def test_generated_names_score_one_on_semantic_and_overall():
    sources = ["naïve col", "col-with-dash", "Order ID", _LONG]
    assert len(create_new_target_name(_LONG)) == 63
    for source in sources:
        target = create_new_target_name(source)
        assert own_generated_identifier(source, target)
        classification = classify_mapping_confidence(_pair(source, target))
        assert classification["axes"]["semantic"] == 1.0, source
        assert apply_confidence_class(0.95, classification) == 1.0, source
        for exists in (False, True):
            proof = build_mapping_proof(
                [_pair(source, target)], destination_table_exists=exists,
            )
            row = proof["mappings"][0]
            assert row["confidence"] == 1.0, (source, exists)
            assert not any(
                r.get("code") == "confidence_overclaim" for r in row.get("risks") or []
            ), (source, exists)


def test_a_different_rename_is_not_the_generated_identifier():
    assert not own_generated_identifier("Order ID", "orderid")
    classification = classify_mapping_confidence(_pair("Order ID", "orderid"))
    assert classification["axes"]["semantic"] != 1.0
    assert apply_confidence_class(0.95, classification) != 1.0
