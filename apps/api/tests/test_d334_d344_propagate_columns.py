"""DW-D334 and DW-D344: propagate columns must alter, not refuse.

D334: a schedule stamp that echoes ``VARCHAR(10)`` while MySQL reports
``VARCHAR(10) COLLATE UTF8MB4_BIN`` is the same carrier. On a table Datawrap
created, propagate widens it to ``VARCHAR(30)`` and keeps the collation.
A narrower source or a different type family stays a ceiling.

D344: CDC propagate after the source adds a column. The destination still
matches the stamp, so the execute gate must not call that dest drift.
A live column that is not the planned carrier still refuses.
"""

from __future__ import annotations

from services.decision_kernel.execute_gate import (
    build_artifact_from_mappings,
    enforce_decision_artifact,
    planned_ddl_matches_live,
)
from services.managed_table import destination_ownership
from services.schema_drift import plan_destination_evolution
from services.schema_fingerprint import live_dest_schema_fingerprint

_LIVE = "VARCHAR(10) COLLATE UTF8MB4_BIN"
_WIDE = "VARCHAR(30) COLLATE UTF8MB4_BIN"


def _status_map(**over):
    row = {
        "source": "status",
        "target": "status",
        "source_type": "VARCHAR(30)",
        "target_type": "VARCHAR(10)",
        "user_override": True,
        "confidence": 0.99,
    }
    row.update(over)
    return row


def _evolve(source_type: str, *, owned: bool):
    def _plan():
        return plan_destination_evolution(
            [_status_map(source_type=source_type)],
            source_columns=["status"],
            source_schema={"status": source_type},
            dest_types={"status": _LIVE},
            dest_db="mysql",
            adopt_unmapped=False,
        )

    with destination_ownership(lambda: owned):
        return _plan()


def test_d334_owned_echo_widens_and_keeps_collation():
    _planned, types, applied = _evolve("VARCHAR(30)", owned=True)
    assert types["status"] == _WIDE
    assert any(a.get("propagate_reason") == "widen_type" for a in applied)


def test_d334_unowned_echo_stays_a_ceiling():
    _planned, types, applied = _evolve("VARCHAR(30)", owned=False)
    assert types["status"] == _LIVE
    assert not any(a.get("propagate_reason") == "widen_type" for a in applied)


def test_d334_narrower_source_does_not_shrink_the_destination():
    _planned, types, applied = _evolve("VARCHAR(5)", owned=True)
    assert types["status"] == _LIVE
    assert not any(a.get("propagate_reason") == "widen_type" for a in applied)


def test_d334_type_family_change_does_not_widen():
    _planned, types, applied = _evolve("INTEGER", owned=True)
    assert types["status"] == _LIVE
    assert not any(a.get("propagate_reason") == "widen_type" for a in applied)


_CDC = [
    {"source": "id", "target": "id", "source_type": "BIGINT", "target_type": "BIGINT", "create_new": True},
    {"source": "qty", "target": "qty", "source_type": "BIGINT", "target_type": "BIGINT", "create_new": True},
    {"source": "status", "target": "status", "source_type": "VARCHAR(10)", "target_type": "VARCHAR(10)",
     "create_new": True},
]


def _validate_dest_fingerprint(types: dict[str, str] | None, *, exists: bool) -> str:
    """The dest fingerprint Validate stamps: live_dest_schema_fingerprint."""
    return live_dest_schema_fingerprint(
        types, destination_table_exists=exists, sync_mode="cdc",
    )


def _cdc_stamp(dest_fingerprint: str):
    return build_artifact_from_mappings(
        _CDC, dest_db="mysql", source_db="postgresql", source_fingerprint="src-before",
        dest_fingerprint=dest_fingerprint, sync_mode="cdc", route_id="validate:mysql",
        artifact_id="da_inline", created_at="1970-01-01T00:00:00+00:00",
    )


def _cdc_gate(*, validate_existed: bool = True, **over):
    live = {"id": "bigint", "qty": "bigint", "status": _LIVE}
    if "live_column_types" in over:
        live = over["live_column_types"]
    # Validate saw this destination (or none, when the table did not exist yet).
    stamped_fp = _validate_dest_fingerprint(
        {"id": "bigint", "qty": "bigint", "status": _LIVE} if validate_existed else None,
        exists=validate_existed,
    )
    art = _cdc_stamp(stamped_fp)
    execute_fp = _validate_dest_fingerprint(live, exists=True)
    args = dict(
        mappings=_CDC, dest_db="mysql", source_db="postgresql",
        approved_content_hash=art.content_hash, artifact_payload=art.to_dict(),
        source_fingerprint="src-after-tier", dest_fingerprint=execute_fp,
        destination_table_exists=True, dest_column_names=list(live),
        source_column_names=["id", "qty", "status", "tier"],
        live_column_types=live, sync_mode="cdc", error_policy="quarantine",
        schema_policy="propagate_columns", plan_created_destination=True,
    )
    args.update(over)
    return enforce_decision_artifact(**args)


def test_d344_source_add_column_under_propagate_is_not_dest_drift():
    err, art = _cdc_gate()
    assert err is None, err
    assert art is not None


def test_d344_manual_review_still_refuses_the_added_column():
    err, art = _cdc_gate(schema_policy="manual_review")
    assert err and "drift" in err.lower(), err
    assert art is None


def test_d344_a_changed_live_carrier_still_drifts_under_propagate():
    live = {"id": "bigint", "qty": "bigint", "status": "VARCHAR(5) COLLATE UTF8MB4_BIN"}
    err, art = _cdc_gate(
        live_column_types=live,
        dest_column_names=list(live),
    )
    assert err and "drifted" in err.lower(), err
    assert art is None


def test_d344_a_dropped_mapped_source_column_is_refused():
    err, art = _cdc_gate(source_column_names=["id", "status", "tier"])
    assert err and "drift" in err.lower(), err
    assert art is None


def test_latin1_charset_is_not_the_planned_varchar():
    planned = {"id": "BIGINT", "qty": "BIGINT", "status": "VARCHAR(10)"}
    assert planned_ddl_matches_live(
        planned,
        {"id": "bigint", "qty": "bigint", "status": "VARCHAR(10) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin"},
        dest_db="mysql",
    )
    assert not planned_ddl_matches_live(
        planned,
        {"id": "bigint", "qty": "bigint", "status": "VARCHAR(10) CHARACTER SET latin1"},
        dest_db="mysql",
    )
    # Create-new Validate stamps an empty dest fingerprint. Execute then sees
    # the live table; a latin1 column is dest drift even under propagate.
    live = {"id": "bigint", "qty": "bigint", "status": "VARCHAR(10) CHARACTER SET latin1"}
    err, art = _cdc_gate(
        validate_existed=False,
        live_column_types=live,
        dest_column_names=list(live),
        source_column_names=["id", "qty", "status"],
        source_fingerprint="src-before",
    )
    assert err and "drifted" in err.lower(), err
    assert art is None
