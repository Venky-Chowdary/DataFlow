"""PR #448 review: the propagate / D407 Execute gate must refuse real changes.

Findings (each test here passed the gate on the PR head e90dc2263):

* HIGH 1 — ``_catalog_token`` stripped every COLLATE, so a destination moved
  to another charset or to a case/accent-folding collation compared equal to
  the plan. Real MySQL/MariaDB introspection spells a non-default column
  ``VARCHAR(10) COLLATE latin1_swedish_ci`` (no CHARACTER SET).
* HIGH 2 — the propagate bypass only checked mapped source names, so a mapped
  column retyped (``bigint`` → ``numeric(20,6)``) passed; it also opened with
  no column added at all.
* MED 3 — the bypass opened when the live destination types were unknown.
* MED 4 — production's "dest schema drifted" (DW-D344) is the schedule path:
  a beat sends the approved hash alone, the source fingerprint moved with
  ``tier``, and MySQL's ``VARCHAR(10) COLLATE utf8mb4_bin`` read back as
  ``TEXT``, unlike the planned ``VARCHAR(10)``. The PR left that path refusing
  ("content_hash mismatch").
* LOW 5 — a widen to TEXT dropped ``utf8mb4_bin``; a PostgreSQL ICU name was
  upper-cased; a charset in a stamp stopped being a ceiling.
"""

from __future__ import annotations

import pytest

from services.decision_kernel.execute_gate import (
    build_artifact_from_mappings,
    enforce_decision_artifact,
    live_widened_columns,
    planned_ddl_matches_live,
)
from services.schema_fingerprint import (
    live_dest_schema_fingerprint,
    live_source_schema_fingerprint,
)

_CDC = [
    {"source": "id", "target": "id", "source_type": "BIGINT", "target_type": "BIGINT",
     "create_new": True},
    {"source": "qty", "target": "qty", "source_type": "BIGINT", "target_type": "BIGINT",
     "create_new": True},
    {"source": "status", "target": "status", "source_type": "VARCHAR(10)",
     "target_type": "VARCHAR(10)", "create_new": True},
]
# What MariaDB introspection reports for Datawrap's own column (utf8mb4_bin is
# not the database default, so it reads back as COLLATE only).
_STAMP_LIVE = {"id": "bigint", "qty": "bigint", "status": "VARCHAR(10) COLLATE UTF8MB4_BIN"}
_SRC_BEFORE = {"id": "bigint", "qty": "bigint", "status": "character varying(10)"}
_TIER = {**_SRC_BEFORE, "tier": "integer"}


def _fp(types):
    return live_dest_schema_fingerprint(types, destination_table_exists=True, sync_mode="cdc")


def _sfp(types):
    return live_source_schema_fingerprint(types, authoritative=True)


def _payload_gate(*, live, src_types=None, stamp_live=None, policy="propagate_columns",
                  maps=None, dest_db="mysql", pass_live_types=True, create_new=False):
    """The Studio path: Validate's artifact payload is supplied with the hash."""
    maps = maps or _CDC
    src_types = src_types or _SRC_BEFORE
    art = build_artifact_from_mappings(
        maps, dest_db=dest_db, source_db="postgresql",
        source_fingerprint=_sfp(_SRC_BEFORE),
        dest_fingerprint="" if create_new else _fp(stamp_live or _STAMP_LIVE),
        sync_mode="cdc", route_id=f"validate:{dest_db}",
        artifact_id="da_inline", created_at="1970-01-01T00:00:00+00:00",
    )
    return enforce_decision_artifact(
        mappings=maps, dest_db=dest_db, source_db="postgresql",
        approved_content_hash=art.content_hash, artifact_payload=art.to_dict(),
        source_fingerprint=_sfp(src_types), dest_fingerprint=_fp(live),
        destination_table_exists=True, dest_column_names=list(live),
        source_column_names=list(src_types), source_column_types=dict(src_types),
        live_column_types=live if pass_live_types else None,
        sync_mode="cdc", error_policy="quarantine",
        schema_policy=policy, plan_created_destination=True,
    )


# --- HIGH 1: charset and collation are the column, not spelling -------------

@pytest.mark.parametrize("live", [
    "VARCHAR(10)",
    "VARCHAR(10) CHARACTER SET utf8mb4",                          # database default
    "VARCHAR(10) COLLATE utf8mb4_bin",                            # Datawrap's own stamp
    "VARCHAR(10) COLLATE UTF8MB4_BIN",
    "VARCHAR(10) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin",      # key at the default
])
def test_planned_varchar_matches_its_own_mysql_spellings(live):
    assert planned_ddl_matches_live({"s": "VARCHAR(10)"}, {"s": live}, dest_db="mysql")


@pytest.mark.parametrize("planned,live,dest_db", [
    ("VARCHAR(10)", "VARCHAR(10) COLLATE latin1_swedish_ci", "mysql"),
    ("VARCHAR(10)", "VARCHAR(10) COLLATE utf8mb3_general_ci", "mysql"),
    ("VARCHAR(10)", "VARCHAR(10) COLLATE utf8mb3_bin", "mysql"),
    ("VARCHAR(10)", "VARCHAR(10) COLLATE ascii_bin", "mysql"),
    ("VARCHAR(10)", "VARCHAR(10) COLLATE ascii_general_ci", "mysql"),
    ("VARCHAR(10)", "VARCHAR(10) COLLATE utf8mb4_general_ci", "mysql"),
    ("VARCHAR(10)", "VARCHAR(10) COLLATE utf8mb4_unicode_ci", "mysql"),
    ("VARCHAR(10)", "VARCHAR(10) CHARACTER SET utf8mb3", "mysql"),
    ("VARCHAR(10)", "VARCHAR(10) CHARACTER SET latin1", "mysql"),
    ("VARCHAR(10) COLLATE utf8mb4_bin", "VARCHAR(10) COLLATE utf8mb4_general_ci", "mysql"),
    ("VARCHAR(10) COLLATE utf8mb4_bin", "VARCHAR(10) CHARACTER SET utf8mb4", "mysql"),
    ("TEXT", "TEXT COLLATE latin1_swedish_ci", "mysql"),
    ("VARCHAR2(10 CHAR)", "VARCHAR2(10 CHAR) COLLATE BINARY_CI", "oracle"),
    ("TEXT", "TEXT COLLATE und-x-icu NONDETERMINISTIC", "postgresql"),
    ("NVARCHAR(10)", "NVARCHAR(10) COLLATE Latin1_General_CI_AS", "sqlserver"),
])
def test_other_charset_or_folding_collation_is_not_the_plan(planned, live, dest_db):
    assert not planned_ddl_matches_live({"s": planned}, {"s": live}, dest_db=dest_db)


def test_a_wider_column_in_another_charset_is_not_a_widening():
    assert live_widened_columns(
        {"s": "VARCHAR(10)"}, {"s": "VARCHAR(30) COLLATE latin1_swedish_ci"}, dest_db="mysql",
    ) is None
    assert live_widened_columns(
        {"s": "VARCHAR(10)"}, {"s": "VARCHAR(30) COLLATE utf8mb4_bin"}, dest_db="mysql",
    ) == {"s"}


@pytest.mark.parametrize("policy", ["propagate_columns", "manual_review"])
@pytest.mark.parametrize("live_status", [
    "VARCHAR(10) COLLATE latin1_swedish_ci",
    "VARCHAR(10) COLLATE utf8mb3_general_ci",
    "VARCHAR(10) COLLATE utf8mb4_general_ci",
    "VARCHAR(10) COLLATE ascii_general_ci",
])
def test_create_new_stamp_refuses_an_outside_charset_or_collation_change(live_status, policy):
    live = {"id": "bigint", "qty": "bigint", "status": live_status}
    err, art = _payload_gate(live=live, policy=policy, create_new=True)
    assert err and "drift" in err.lower(), f"{policy}: create-new stamp held over {live_status!r}"
    assert art is None


def test_create_new_stamp_still_holds_over_datawraps_own_collation():
    err, art = _payload_gate(live=dict(_STAMP_LIVE), create_new=True)
    assert err is None, err
    assert art is not None


def test_real_mariadb_spellings_are_judged_by_charset_and_equality():
    """The spellings above, read back by the real MySQL introspection."""
    from tests import r13_mapping_harness as h

    cfg = h.mysql_cfg()
    table = f"pr448_coll_{h.token()}"
    cols = {
        "s_default": ("VARCHAR(10)", True),
        "s_bin": ("VARCHAR(10) COLLATE utf8mb4_bin", True),
        "s_gci": ("VARCHAR(10) COLLATE utf8mb4_general_ci", None),  # default on MariaDB
        "s_uci": ("VARCHAR(10) COLLATE utf8mb4_unicode_ci", False),
        "s_latin1": ("VARCHAR(10) CHARACTER SET latin1", False),
        "s_utf8": ("VARCHAR(10) CHARACTER SET utf8mb3", False),
        "s_ascii": ("VARCHAR(10) COLLATE ascii_bin", False),
    }
    ddl = ", ".join(f"`{name}` {typ}" for name, (typ, _) in cols.items())
    h.run_sql("mysql", f"CREATE TABLE `{table}` (id BIGINT PRIMARY KEY, {ddl})")
    try:
        from services.schema_introspect import _introspect_mysql

        out = _introspect_mysql(
            **cfg, table=table, ssl=False, introspect_purpose="destination",
        )
        assert out.get("ok"), out
        live = {c["name"]: c["inferred_type"] for c in out["columns"]}
        default = str(h.run_sql("mysql", "SELECT @@collation_database")[0][0]).lower()
        for name, (_typ, expect) in cols.items():
            if expect is None:
                # Case-folding unless it is the database default spelling.
                expect = default == "utf8mb4_general_ci"
            got = planned_ddl_matches_live(
                {name: "VARCHAR(10)"}, {name: live[name]}, dest_db="mysql",
            )
            assert got is expect, (name, live[name], got)
    finally:
        h.drop("mysql", table)


# --- HIGH 2 / MED 3: only an actual add of unmapped columns is additive ------

@pytest.mark.parametrize("qty_type", ["numeric(20,6)", "double precision", "boolean"])
def test_a_retyped_mapped_source_column_is_source_drift(qty_type):
    src = {**_SRC_BEFORE, "qty": qty_type}
    err, art = _payload_gate(live=dict(_STAMP_LIVE), src_types=src)
    assert err and "source schema drifted" in err.lower(), f"qty -> {qty_type} passed: {err}"


def test_a_retyped_mapped_source_column_is_source_drift_without_an_add():
    src = {**_SRC_BEFORE, "status": "integer"}
    err, _ = _payload_gate(live=dict(_STAMP_LIVE), src_types=src)
    assert err and "source schema drifted" in err.lower(), err


def test_a_retype_hidden_behind_an_added_column_is_source_drift():
    src = {**_TIER, "qty": "numeric(20,6)"}
    err, art = _payload_gate(live=dict(_STAMP_LIVE), src_types=src)
    assert err and "drift" in err.lower(), "qty type change hidden behind an add column"
    assert art is None


@pytest.mark.parametrize("src", [
    {**_TIER, "qty": "integer"},
    {**_TIER, "qty": "int4"},
    {**_TIER, "status": "character varying(1)"},
])
def test_additive_proof_refuses_hidden_physical_type_changes(src):
    err, art = _payload_gate(live=dict(_STAMP_LIVE), src_types=src)
    assert err and "drift" in err.lower()
    assert art is None


def test_additive_candidates_refuse_ambiguous_source_column_case():
    from services.decision_kernel.additive_source import additive_source_candidates

    source = {**_SRC_BEFORE, "tier": "integer", "TIER": "bigint"}
    assert additive_source_candidates(
        mappings=_CDC, source_column_types=source,
        source_fingerprint=_sfp(source), schema_policy="propagate_columns",
        source_db="postgresql",
    ) == []


def test_the_bypass_never_opens_without_live_destination_types():
    live = {"id": "bigint", "qty": "bigint", "status": "INT"}
    err, art = _payload_gate(live=live, pass_live_types=False)
    assert err and "drift" in err.lower(), "dest status VARCHAR->INT passed with no live types"
    err, art = _payload_gate(live=dict(_STAMP_LIVE), src_types=_TIER, pass_live_types=False)
    assert err and "drift" in err.lower(), "source add passed with no live types"


def test_an_added_source_column_under_propagate_passes():
    err, art = _payload_gate(live=dict(_STAMP_LIVE), src_types=_TIER)
    assert err is None, err
    assert art is not None


def test_an_added_source_column_needs_the_source_types():
    """Names alone cannot prove the change is additive (HIGH 2)."""
    art = build_artifact_from_mappings(
        _CDC, dest_db="mysql", source_db="postgresql", source_fingerprint=_sfp(_SRC_BEFORE),
        dest_fingerprint=_fp(_STAMP_LIVE), sync_mode="cdc", route_id="validate:mysql",
        artifact_id="da_inline", created_at="1970-01-01T00:00:00+00:00",
    )
    err, _ = enforce_decision_artifact(
        mappings=_CDC, dest_db="mysql", source_db="postgresql",
        approved_content_hash=art.content_hash, artifact_payload=art.to_dict(),
        source_fingerprint=_sfp(_TIER), dest_fingerprint=_fp(_STAMP_LIVE),
        destination_table_exists=True, dest_column_names=list(_STAMP_LIVE),
        source_column_names=list(_TIER), live_column_types=dict(_STAMP_LIVE),
        sync_mode="cdc", error_policy="quarantine", schema_policy="propagate_columns",
    )
    assert err and "source schema drifted" in err.lower(), err


# --- MED 4: the production path — a schedule beat sends the hash alone -------

_MAPS = [
    {"source": "id", "target": "id", "source_type": "BIGINT", "target_type": "BIGINT"},
    {"source": "qty", "target": "qty", "source_type": "BIGINT", "target_type": "BIGINT"},
    {"source": "status", "target": "status", "source_type": "VARCHAR(10)",
     "target_type": "VARCHAR(10) COLLATE utf8mb4_bin"},
]
# MariaDB/MySQL introspection of the table Datawrap created for _MAPS.
_LIVE = {"id": "BIGINT", "qty": "BIGINT", "status": "VARCHAR(10) COLLATE utf8mb4_bin"}
# PostgreSQL introspection of the source before and after ADD COLUMN tier.
_SRC = {"id": "BIGINT", "qty": "BIGINT", "status": "VARCHAR(10)"}
_SRC_TIER = {**_SRC, "tier": "INTEGER"}


def _schedule_beat(*, src, live=None, policy="propagate_columns", validate_existed=True,
                   stamp_live=None, pass_live_types=True):
    """``engine_identity._enforce_decision_artifact_once`` as a schedule beat calls it."""
    from src.transfer.engine_identity import _enforce_decision_artifact_once

    live = dict(live or _LIVE)
    stamp = build_artifact_from_mappings(
        _MAPS, dest_db="mysql", source_db="postgresql", tenant_id="anonymous",
        route_id="validate:mysql", source_fingerprint=_sfp(_SRC),
        dest_fingerprint=_fp(stamp_live or _LIVE) if validate_existed else "",
        sync_mode="cdc", error_policy="quarantine",
        artifact_id="da_1", created_at="2026-11-10T00:00:00+00:00",
    )
    err, _art = _enforce_decision_artifact_once(
        None, list(_MAPS), dest_db="mysql",
        approved_decision_artifact_hash=stamp.content_hash,
        sync_mode="cdc", error_policy="quarantine",
        destination_column_types=live if pass_live_types else None,
        destination_table_exists=True,
        source_column_types=dict(src), source_kind="database", source_format="postgresql",
        schema_policy=policy, plan_created_destination=True,
    )
    return err


@pytest.mark.parametrize("validate_existed", [True, False])
def test_d344_schedule_beat_after_source_add_column_runs(validate_existed):
    """origin/feature/Cleanup: 'dest schema drifted'; PR head: 'content_hash mismatch'."""
    assert _schedule_beat(src=_SRC, validate_existed=validate_existed) is None
    assert _schedule_beat(src=_SRC_TIER, validate_existed=validate_existed) is None


@pytest.mark.parametrize("src", [
    {**_SRC_TIER, "qty": "integer"},
    {**_SRC_TIER, "status": "VARCHAR(1)"},
])
def test_hash_only_schedule_refuses_hidden_physical_type_changes(src):
    err = _schedule_beat(src=src)
    assert err and "decision artifact" in err.lower()


@pytest.mark.parametrize(("policy", "backfill", "src", "allowed"), [
    ("manual_review", True, _SRC_TIER, True),
    ("manual_review", False, _SRC_TIER, False),
    ("type_locked", True, _SRC_TIER, False),
    ("manual_review", True, {**_SRC_TIER, "qty": "NUMERIC(20,6)"}, False),
])
def test_decision_gate_uses_effective_backfill_policy(monkeypatch, policy, backfill, src, allowed):
    from types import SimpleNamespace

    import src.transfer.engine_identity as identity

    stamp = build_artifact_from_mappings(
        _MAPS, dest_db="mysql", source_db="postgresql", tenant_id="anonymous",
        route_id="validate:mysql", source_fingerprint=_sfp(_SRC),
        dest_fingerprint=live_dest_schema_fingerprint(
            _LIVE, destination_table_exists=True, sync_mode="incremental_append"
        ),
        sync_mode="incremental_append", error_policy="quarantine",
        artifact_id="da_1", created_at="2026-11-10T00:00:00+00:00",
    )
    monkeypatch.setattr(identity, "_stamp_key_record", lambda *_: frozenset())
    request = SimpleNamespace(schema_policy=policy, backfill_new_fields=backfill)
    err, _ = identity._enforce_decision_artifact_once(
        None, list(_MAPS), dest_db="mysql", approved_decision_artifact_hash=stamp.content_hash,
        sync_mode="incremental_append", error_policy="quarantine", destination_column_types=dict(_LIVE),
        destination_table_exists=True, source_column_types=dict(src), source_kind="database",
        source_format="postgresql", request=request, plan_created_destination=True,
    )
    assert (err is None) is allowed, err


@pytest.mark.parametrize("validate_existed", [True, False])
def test_d344_next_beat_after_tier_was_propagated_runs(validate_existed):
    live = {**_LIVE, "tier": "INT"}
    assert _schedule_beat(src=_SRC_TIER, live=live, validate_existed=validate_existed) is None


@pytest.mark.parametrize("src", [
    {**_SRC_TIER, "qty": "NUMERIC(20,6)"},          # retyped behind the add
    {"id": "BIGINT", "status": "VARCHAR(10)", "tier": "INTEGER"},   # mapped qty dropped
    {**_SRC, "qty": "BOOLEAN"},                     # retyped, nothing added
])
def test_d344_schedule_beat_refuses_a_change_that_is_not_an_add(src):
    err = _schedule_beat(src=src)
    assert err and "decision artifact" in err.lower(), err


def test_d344_schedule_beat_refuses_the_add_under_manual_review():
    assert _schedule_beat(src=_SRC_TIER, policy="manual_review")


def test_d344_schedule_beat_refuses_the_add_without_live_destination_types():
    assert _schedule_beat(src=_SRC_TIER, pass_live_types=False)


@pytest.mark.parametrize("validate_existed", [True, False])
@pytest.mark.parametrize("status", [
    "VARCHAR(10) COLLATE latin1_swedish_ci",
    "VARCHAR(10) COLLATE utf8mb4_general_ci",
    "VARCHAR(5) COLLATE utf8mb4_bin",
])
def test_d344_schedule_beat_refuses_the_add_over_a_changed_destination(status, validate_existed):
    live = {**_LIVE, "status": status}
    err = _schedule_beat(src=_SRC_TIER, live=live, validate_existed=validate_existed)
    assert err and "drift" in err.lower(), err


def test_d344_schedule_beat_on_the_real_mariadb_spelling():
    """The table as Datawrap creates it, read back by the real introspection."""
    from tests import r13_mapping_harness as h

    cfg = h.mysql_cfg()
    table = f"pr448_d344_{h.token()}"
    h.run_sql("mysql", f"CREATE TABLE `{table}` (id BIGINT PRIMARY KEY, qty BIGINT, "
                       "status VARCHAR(10) COLLATE utf8mb4_bin)")
    try:
        from services.schema_introspect import _introspect_mysql

        out = _introspect_mysql(**cfg, table=table, ssl=False, introspect_purpose="destination")
        assert out.get("ok"), out
        live = {c["name"]: c["inferred_type"] for c in out["columns"]}
        assert live["status"].upper() == "VARCHAR(10) COLLATE UTF8MB4_BIN", live
        assert _schedule_beat(src=_SRC_TIER, live=live, stamp_live=live) is None
        assert _schedule_beat(src=_SRC_TIER, live=live, validate_existed=False) is None
        h.run_sql("mysql", f"ALTER TABLE `{table}` MODIFY status VARCHAR(10) "
                           "CHARACTER SET latin1 COLLATE latin1_swedish_ci")
        out = _introspect_mysql(**cfg, table=table, ssl=False, introspect_purpose="destination")
        moved = {c["name"]: c["inferred_type"] for c in out["columns"]}
        err = _schedule_beat(src=_SRC_TIER, live=moved, validate_existed=False)
        assert err and "drift" in err.lower(), (moved, err)
    finally:
        h.drop("mysql", table)


# --- Re-review MED 1: an added column counts as propagated only on its carrier --
# A live destination column named like an added source column was trusted with
# no type check, and the trust was permanent. It now counts only when its live
# type is the carrier propagate would create (or a same-family widening of it,
# in the same charset/folding), re-checked on every beat.

_OUTSIDER_TIER = [
    "DATE",
    "VARCHAR(1) COLLATE latin1_swedish_ci",
    "TINYINT",
]


def _payload_beat(*, src, live, create_new=False, policy="propagate_columns"):
    art = build_artifact_from_mappings(
        _MAPS, dest_db="mysql", source_db="postgresql", source_fingerprint=_sfp(_SRC),
        dest_fingerprint="" if create_new else _fp(_LIVE), sync_mode="cdc",
        route_id="validate:mysql", artifact_id="da_inline",
        created_at="1970-01-01T00:00:00+00:00",
    )
    err, _ = enforce_decision_artifact(
        mappings=_MAPS, dest_db="mysql", source_db="postgresql",
        approved_content_hash=art.content_hash, artifact_payload=art.to_dict(),
        source_fingerprint=_sfp(src), dest_fingerprint=_fp(live),
        destination_table_exists=True, dest_column_names=list(live),
        source_column_names=list(src), source_column_types=dict(src),
        live_column_types=dict(live), sync_mode="cdc", error_policy="quarantine",
        schema_policy=policy, plan_created_destination=True,
    )
    return err


_GATE_PATHS = {
    "beat": lambda **k: _schedule_beat(**k),
    "beat_create_new": lambda **k: _schedule_beat(validate_existed=False, **k),
    "payload": lambda **k: _payload_beat(**k),
    "payload_create_new": lambda **k: _payload_beat(create_new=True, **k),
}


@pytest.mark.parametrize("path", sorted(_GATE_PATHS))
@pytest.mark.parametrize("tier", _OUTSIDER_TIER)
def test_dest_outsider_tier_plus_add_refuses(tier, path):
    """An outsider created dest ``tier`` in another type as the source added it."""
    err = _GATE_PATHS[path](src=_SRC_TIER, live={**_LIVE, "tier": tier})
    assert err and "drift" in err.lower(), err


@pytest.mark.parametrize("path", sorted(_GATE_PATHS))
@pytest.mark.parametrize("tier", ["INT", "BIGINT", "INT(11)"])
def test_dest_propagated_tier_on_its_carrier_passes(tier, path):
    """Control: a plain ``tier`` add, then the next beat over the column it made."""
    assert _GATE_PATHS[path](src=_SRC_TIER, live=_LIVE) is None
    assert _GATE_PATHS[path](src=_SRC_TIER, live={**_LIVE, "tier": tier}) is None


@pytest.mark.parametrize("path", sorted(_GATE_PATHS))
@pytest.mark.parametrize("retyped", _OUTSIDER_TIER)
def test_a_propagated_column_retyped_later_refuses(retyped, path):
    """The trust is not permanent: each beat re-checks the propagated column."""
    gate = _GATE_PATHS[path]
    assert gate(src=_SRC_TIER, live={**_LIVE, "tier": "INT"}) is None
    err = gate(src=_SRC_TIER, live={**_LIVE, "tier": retyped})
    assert err and "drift" in err.lower(), err


# --- Delta review D-1: the source spelling is not read by the dest catalog ----
# The destination's mappers do not know source spellings and read them back as
# TEXT (MySQL also reads TIMESTAMP_NTZ as TIMESTAMPTZ), so an outsider's column
# in another family passed as propagated. The source spelling now matches only
# by its dialect-neutral token; the dest catalog reads only the create-new
# carrier. Source spellings are the real ones ``_pg_to_logical`` emits.

_D1_OUTSIDER = [
    ("INT4", "TEXT"),
    ("INT4", "TEXT CHARACTER SET utf8mb4"),
    ("BYTEA", "TEXT CHARACTER SET utf8mb4"),
    ("INTERVAL", "TEXT"),
    ("TIMESTAMP_NTZ", "TIMESTAMPTZ"),
]
_D1_CONTROL = [
    ("INT4", "INT"),
    ("INT4", "INT(11)"),
    ("INT4", "BIGINT"),
    ("TIMESTAMP_NTZ", "TIMESTAMP_NTZ(6)"),
]


@pytest.mark.parametrize("path", sorted(_GATE_PATHS))
@pytest.mark.parametrize("src_t,live_t", _D1_OUTSIDER, ids=[f"{a}->{b}" for a, b in _D1_OUTSIDER])
def test_d1_outsider_column_in_another_family_refuses(src_t, live_t, path):
    err = _GATE_PATHS[path](src={**_SRC, "tier": src_t}, live={**_LIVE, "tier": live_t})
    assert err and "drift" in err.lower(), err


@pytest.mark.parametrize("path", sorted(_GATE_PATHS))
@pytest.mark.parametrize("src_t,live_t", _D1_CONTROL, ids=[f"{a}->{b}" for a, b in _D1_CONTROL])
def test_d1_propagated_column_on_its_carrier_passes(src_t, live_t, path):
    assert _GATE_PATHS[path](src={**_SRC, "tier": src_t}, live={**_LIVE, "tier": live_t}) is None


@pytest.mark.parametrize("source_type,live_type,dest_db", [
    ("INT4", "VARCHAR(MAX)", "sqlserver"),
    ("INTERVAL", "NVARCHAR(MAX)", "sqlserver"),
    ("INT4", "CLOB", "oracle"),
    ("BYTEA", "CLOB", "oracle"),
    ("INT4", "TEXT", "snowflake"),
    ("BYTEA", "TEXT", "snowflake"),
    ("NUMERIC", "DECIMAL", "mysql"),          # bare: DECIMAL(10,0) on MySQL
    ("NUMERIC(10,2)", "NUMBER(10)", "oracle"),  # scale 2 -> 0
])
def test_d1_carrier_is_not_read_through_the_dest_catalog(source_type, live_type, dest_db):
    from services.decision_kernel.execute_gate import _propagated_carrier_holds

    assert not _propagated_carrier_holds(source_type, live_type, dest_db, "postgresql")


@pytest.mark.parametrize("source_type,live_type,dest_db", [
    ("INT4", "INT", "mysql"),
    ("INTEGER", "INT", "mysql"),
    ("INT4", "BIGINT", "mysql"),
    ("NUMERIC(12,2)", "DECIMAL(12,2)", "mysql"),
    ("NUMERIC(12,2)", "DECIMAL(14,2)", "mysql"),
    ("NUMERIC(10,2)", "NUMBER(10,2)", "oracle"),
    ("VARCHAR(10)", "VARCHAR(10)", "mysql"),
])
def test_d1_carrier_controls_hold(source_type, live_type, dest_db):
    from services.decision_kernel.execute_gate import _propagated_carrier_holds

    assert _propagated_carrier_holds(source_type, live_type, dest_db, "postgresql")


# --- Round-3 review: realistic spellings on both sides -----------------------
# Sources exactly as ``_pg_to_logical`` emits them; destinations exactly as
# live MariaDB introspection reports them (``DATETIME(6)`` is
# ``TIMESTAMP_NTZ(6)``, ``INT`` is ``INT4``, MySQL ``TIMESTAMP`` is
# ``TIMESTAMPTZ``, ``DATETIME`` is ``TIMESTAMP_NTZ``).

_R3_OWN = [  # HIGH 1: the column propagate created, on the next beat
    ("TIMESTAMP_NTZ", "TIMESTAMP_NTZ(6)"),
    ("TIMESTAMPTZ", "TIMESTAMP_NTZ(6)"),
    ("DECIMAL", "DECIMAL(38,15)"),
    ("DECIMAL(12,2)", "DECIMAL(12,2)"),
    ("INT4", "INT4"),
    ("BIGINT", "BIGINT"),
    ("TEXT", "LONGTEXT COLLATE utf8mb4_bin"),
]
_R3_OUTSIDER = [  # MED 2: an outsider's lossy temporal column of that name
    ("TIMESTAMP_NTZ", "TIMESTAMP_NTZ"),      # DATETIME fsp 0 rounds microseconds
    ("TIMESTAMPTZ", "TIMESTAMP_NTZ"),
    ("TIMESTAMPTZ", "TIMESTAMP_NTZ(3)"),
    ("TIMESTAMPTZ", "TIMESTAMPTZ"),          # MySQL TIMESTAMP: session time zone
    ("TIMESTAMPTZ", "TIMESTAMPTZ(6)"),
]


@pytest.mark.parametrize("path", sorted(_GATE_PATHS))
@pytest.mark.parametrize("src_t,live_t", _R3_OWN, ids=[f"{a}->{b}" for a, b in _R3_OWN])
def test_r3_own_propagated_column_passes_the_next_beat(src_t, live_t, path):
    assert _GATE_PATHS[path](src={**_SRC, "ts": src_t}, live={**_LIVE, "ts": live_t}) is None


@pytest.mark.parametrize("path", sorted(_GATE_PATHS))
@pytest.mark.parametrize("src_t,live_t", _R3_OUTSIDER,
                         ids=[f"{a}->{b}" for a, b in _R3_OUTSIDER])
def test_r3_outsider_lossy_temporal_column_refuses(src_t, live_t, path):
    err = _GATE_PATHS[path](src={**_SRC, "ts": src_t}, live={**_LIVE, "ts": live_t})
    assert err and "drift" in err.lower(), err


_PG_TYPES = [
    "integer", "bigint", "smallint", "numeric", "numeric(12,2)", "numeric(10)", "real",
    "double precision", "boolean", "text", "character varying(10)", "character(5)", "date",
    "timestamp without time zone", "timestamp with time zone", "time without time zone",
    "uuid", "bytea", "jsonb", "json", "interval", "money", "inet",
]


def _oracle_catalog_row(ddl: str) -> tuple[str, int | None, int | None]:
    """ALL_TAB_COLUMNS (DATA_TYPE, DATA_PRECISION, DATA_SCALE) for a declared column."""
    import re

    text = re.sub(r"\s+", " ", ddl).strip().upper()
    m = re.fullmatch(r"NUMBER\((\d+)(?:,(\d+))?\)", text.replace(" ", ""))
    if m:
        return "NUMBER", int(m.group(1)), int(m.group(2) or 0)
    m = re.fullmatch(r"TIMESTAMP(?:\((\d)\))?( WITH (?:LOCAL )?TIME ZONE)?", text)
    if m:
        fsp = int(m.group(1) or 6)
        return f"TIMESTAMP({fsp}){m.group(2) or ''}", None, fsp
    return text, None, None


def _oracle_introspected(ddl: str) -> str:
    """The reader's own stitching (``schema_introspect_enterprise``) over the catalog row."""
    import re

    from services.schema_introspect_enterprise import (
        _oracle_apply_timestamp_scale,
        _oracle_to_logical,
    )

    dtype, precision, scale = _oracle_catalog_row(ddl)
    if dtype == "NUMBER" and precision is not None:
        dtype = f"NUMBER({precision},{scale})"
    m = re.fullmatch(r"(VARCHAR2|NVARCHAR2|CHAR|NCHAR)\((\d+)(?: (BYTE|CHAR))?\)", dtype)
    if m:
        dtype = f"{m.group(1)}({m.group(2)} {m.group(3) or 'BYTE'})"
    return _oracle_to_logical(_oracle_apply_timestamp_scale(dtype, scale))


def _as_introspected(dest_db: str, carrier: str) -> str:
    """``carrier`` as live introspection reports it: the catalog spelling plus its collation.

    Each reader stitches the catalog's precision and scale columns on: Oracle
    via ``_oracle_apply_timestamp_scale`` and NUMBER(p,s); SQL Server's
    DATETIME_PRECISION (7 for a bare DATETIME2); Snowflake's (9 for a bare
    TIMESTAMP_NTZ).
    """
    import re

    from services.decision_kernel.carrier_equality import split_text_attributes
    from services.schema_introspect import _sf_to_logical, catalog_read_back

    attrs = split_text_attributes(carrier)
    if dest_db == "oracle":
        base = _oracle_introspected(attrs.base)
    elif dest_db == "sqlserver" and re.fullmatch(r"(?i)DATETIME2|DATETIMEOFFSET|TIME", attrs.base):
        base = catalog_read_back(dest_db, f"{attrs.base}(7)")
    elif dest_db == "snowflake" and re.fullmatch(r"(?i)TIMESTAMP_(?:NTZ|LTZ|TZ)", attrs.base):
        base = _sf_to_logical(attrs.base.upper(), datetime_precision=9)
    else:
        base = catalog_read_back(dest_db, attrs.base) or attrs.base
    if attrs.collation:
        return f"{base} COLLATE {attrs.collation}"
    return f"{base} CHARACTER SET {attrs.charset}" if attrs.charset else base


def _as_catalog_ddl(dest_db: str, carrier: str) -> str:
    """``carrier`` as the catalog's own DDL states it, implicit precision and scale included."""
    import re

    from services.decision_kernel.carrier_equality import split_text_attributes

    attrs = split_text_attributes(carrier)
    base = attrs.base
    if dest_db == "oracle":
        dtype, precision, scale = _oracle_catalog_row(base)
        base = f"NUMBER({precision},{scale})" if dtype == "NUMBER" and precision else dtype
    elif dest_db == "sqlserver" and re.fullmatch(r"(?i)DATETIME2|DATETIMEOFFSET|TIME", base):
        base = f"{base}(7)"
    elif dest_db == "snowflake" and re.fullmatch(r"(?i)TIMESTAMP_(?:NTZ|LTZ|TZ)", base):
        base = f"{base}(9)"
    return carrier.replace(attrs.base, base, 1)


@pytest.mark.parametrize("spelled", ["introspected", "catalog_ddl"])
@pytest.mark.parametrize("dest_db", ["mysql", "mariadb", "postgresql", "oracle", "sqlserver",
                                     "snowflake"])
@pytest.mark.parametrize("pg_type", _PG_TYPES)
def test_r3_own_column_matrix_every_dialect_and_type(pg_type, dest_db, spelled):
    """Each logical type's create-new carrier, introspected or as DDL, is propagate's own."""
    from services.decision_kernel.execute_gate import _propagated_carrier_holds
    from services.decision_kernel.type_invent import create_new_mapping_target_type
    from services.schema_introspect import _pg_to_logical

    source = _pg_to_logical(pg_type)
    carrier = create_new_mapping_target_type(source, dest_db, source_db="postgresql")
    if not carrier:
        pytest.skip(f"no create-new carrier for {source} on {dest_db}")
    live = (_as_introspected(dest_db, carrier) if spelled == "introspected"
            else _as_catalog_ddl(dest_db, carrier))
    assert _propagated_carrier_holds(source, live, dest_db, "postgresql"), (carrier, live)


# MED 3: an existing introspected TIMESTAMP_NTZ(6) column is the plan's DATETIME(6).
_TS_MAPS = [
    {"source": "id", "target": "id", "source_type": "INT4", "target_type": "BIGINT"},
    {"source": "status", "target": "status", "source_type": "VARCHAR(10)",
     "target_type": "VARCHAR(10) COLLATE utf8mb4_bin"},
    {"source": "updated_at", "target": "updated_at", "source_type": "TIMESTAMP_NTZ",
     "target_type": "DATETIME(6)"},
]
_TS_LIVE = {"id": "BIGINT", "status": "VARCHAR(10) COLLATE utf8mb4_bin",
            "updated_at": "TIMESTAMP_NTZ(6)"}
_TS_SRC = {"id": "INT4", "status": "VARCHAR(10)", "updated_at": "TIMESTAMP_NTZ"}


@pytest.mark.parametrize("src,live", [
    (_TS_SRC, _TS_LIVE),
    ({**_TS_SRC, "tier": "INT4"}, _TS_LIVE),
    ({**_TS_SRC, "tier": "INT4"}, {**_TS_LIVE, "tier": "INT4"}),
], ids=["no-change", "add-before-propagate", "add-after-propagate"])
def test_r3_beat_over_a_table_with_a_datetime6_column(src, live):
    from src.transfer.engine_identity import _enforce_decision_artifact_once

    stamp = build_artifact_from_mappings(
        _TS_MAPS, dest_db="mysql", source_db="postgresql", tenant_id="anonymous",
        route_id="validate:mysql", source_fingerprint=_sfp(_TS_SRC),
        dest_fingerprint=_fp(_TS_LIVE), sync_mode="cdc", error_policy="quarantine",
        artifact_id="da_1", created_at="2026-11-10T00:00:00+00:00",
    )
    err, _ = _enforce_decision_artifact_once(
        None, list(_TS_MAPS), dest_db="mysql", approved_decision_artifact_hash=stamp.content_hash,
        sync_mode="cdc", error_policy="quarantine", destination_column_types=dict(live),
        destination_table_exists=True, source_column_types=dict(src), source_kind="database",
        source_format="postgresql", schema_policy="propagate_columns",
        plan_created_destination=True,
    )
    assert err is None, err


@pytest.mark.parametrize("dest_db", ["mysql", "mariadb"])
def test_r3_planned_ddl_reads_back_once_and_live_never(dest_db):
    from services.decision_kernel.execute_gate import planned_ddl_matches_live

    assert planned_ddl_matches_live({"a": "DATETIME(6)"}, {"a": "TIMESTAMP_NTZ(6)"}, dest_db=dest_db)
    assert planned_ddl_matches_live({"a": "INT"}, {"a": "INT4"}, dest_db=dest_db)
    # A second read-back made these equal: DATETIME fsp 0, and a session-zone TIMESTAMP.
    assert not planned_ddl_matches_live({"a": "DATETIME(6)"}, {"a": "TIMESTAMP_NTZ"}, dest_db=dest_db)
    assert not planned_ddl_matches_live({"a": "TIMESTAMP"}, {"a": "TIMESTAMP_NTZ(6)"}, dest_db=dest_db)


@pytest.mark.parametrize("dest_db,planned,live", [
    ("mysql", "DATETIME(6)", "TIMESTAMP_NTZ(6)"),        # introspected
    ("mysql", "DATETIME(6)", "datetime(6)"),             # catalog DDL spelling
    ("mysql", "TIMESTAMP", "TIMESTAMPTZ"),
    ("mysql", "TIMESTAMP", "timestamp"),
    ("postgresql", "TIMESTAMPTZ", "timestamp with time zone"),
    ("postgresql", "NUMERIC(10,2)", "numeric(10, 2)"),
    ("oracle", "TIMESTAMP", "TIMESTAMP_NTZ(6)"),         # DATA_SCALE stitched on
    ("oracle", "TIMESTAMP(6)", "TIMESTAMP_NTZ(6)"),
    ("oracle", "TIMESTAMP WITH LOCAL TIME ZONE", "TIMESTAMP_LTZ(6)"),
    ("oracle", "NUMBER(10)", "BIGINT"),                   # NUMBER(10,0)
    ("oracle", "DATE", "TIMESTAMP"),
    ("sqlserver", "DATETIME2", "TIMESTAMP_NTZ(7)"),
    ("snowflake", "TIMESTAMP_NTZ", "TIMESTAMP_NTZ(9)"),
    ("sqlserver", "DATETIME2(7)", "TIMESTAMP_NTZ(7)"),
])
def test_r3_live_reads_as_introspected_or_as_catalog_ddl(dest_db, planned, live):
    from services.decision_kernel.execute_gate import planned_ddl_matches_live

    assert planned_ddl_matches_live({"a": planned}, {"a": live}, dest_db=dest_db)


# --- Round-4 review: Oracle, SQL Server and Snowflake spell precision ------
# Live types are what each reader reports: Oracle stitches DATA_SCALE onto a
# TIMESTAMP (``TIMESTAMP_NTZ(6)``) and NUMBER(p) is NUMBER(p,0) (``BIGINT``),
# so a bare ``TIMESTAMP`` is only ever a DATE.

_ORA_MAPS = [
    {"source": "id", "target": "ID", "source_type": "INT4", "target_type": "NUMBER(10)"},
    {"source": "updated_at", "target": "UPDATED_AT", "source_type": "TIMESTAMP_NTZ",
     "target_type": "TIMESTAMP"},
]
_ORA_SRC = {"id": "INT4", "updated_at": "TIMESTAMP_NTZ"}


def _ora_live(**extra: str) -> dict[str, str]:
    live = {"ID": _oracle_introspected("NUMBER(10)"), "UPDATED_AT": _oracle_introspected("TIMESTAMP")}
    return {**live, **{k.upper(): _oracle_introspected(v) for k, v in extra.items()}}


def _ora_gate(src, live, *, path, maps=None, base_src=None, stamp_live=None):
    maps = maps or _ORA_MAPS
    base_src = base_src or _ORA_SRC
    stamp_live = stamp_live or _ora_live()
    create_new = path.endswith("create_new")
    if path.startswith("beat"):
        from src.transfer.engine_identity import _enforce_decision_artifact_once

        stamp = build_artifact_from_mappings(
            maps, dest_db="oracle", source_db="postgresql", tenant_id="anonymous",
            route_id="validate:oracle", source_fingerprint=_sfp(base_src),
            dest_fingerprint="" if create_new else _fp(stamp_live), sync_mode="cdc",
            error_policy="quarantine", artifact_id="da_1", created_at="2026-11-10T00:00:00+00:00",
        )
        err, _ = _enforce_decision_artifact_once(
            None, list(maps), dest_db="oracle",
            approved_decision_artifact_hash=stamp.content_hash, sync_mode="cdc",
            error_policy="quarantine", destination_column_types=dict(live),
            destination_table_exists=True, source_column_types=dict(src),
            source_kind="database", source_format="postgresql",
            schema_policy="propagate_columns", plan_created_destination=True,
        )
        return err
    art = build_artifact_from_mappings(
        maps, dest_db="oracle", source_db="postgresql", source_fingerprint=_sfp(base_src),
        dest_fingerprint="" if create_new else _fp(stamp_live), sync_mode="cdc",
        route_id="validate:oracle", artifact_id="da_inline", created_at="1970-01-01T00:00:00+00:00",
    )
    err, _ = enforce_decision_artifact(
        mappings=maps, dest_db="oracle", source_db="postgresql",
        approved_content_hash=art.content_hash, artifact_payload=art.to_dict(),
        source_fingerprint=_sfp(src), dest_fingerprint=_fp(live), destination_table_exists=True,
        dest_column_names=list(live), source_column_names=list(src), source_column_types=dict(src),
        live_column_types=dict(live), sync_mode="cdc", error_policy="quarantine",
        schema_policy="propagate_columns", plan_created_destination=True,
    )
    return err


_ORA_PATHS = ["beat", "beat_create_new", "payload", "payload_create_new"]


def test_r4_oracle_introspection_spellings_are_the_readers_own():
    assert _ora_live() == {"ID": "BIGINT", "UPDATED_AT": "TIMESTAMP_NTZ(6)"}
    assert _oracle_introspected("DATE") == "TIMESTAMP"
    assert _oracle_introspected("TIMESTAMP WITH LOCAL TIME ZONE") == "TIMESTAMP_LTZ(6)"


@pytest.mark.parametrize("path", _ORA_PATHS)
@pytest.mark.parametrize("src,extra", [
    (_ORA_SRC, {}),
    ({**_ORA_SRC, "tier": "INT4"}, {}),                                   # add, before propagate
    ({**_ORA_SRC, "ts2": "TIMESTAMP_NTZ"}, {"ts2": "TIMESTAMP"}),          # own TIMESTAMP(6)
    ({**_ORA_SRC, "tz2": "TIMESTAMPTZ"}, {"tz2": "TIMESTAMP WITH LOCAL TIME ZONE"}),
    ({**_ORA_SRC, "n2": "INT4"}, {"n2": "NUMBER(10)"}),
], ids=["no-change", "add-before-propagate", "own-timestamp", "own-ltz", "own-number"])
def test_r4_oracle_own_columns_pass_the_next_beat(src, extra, path):
    assert _ora_gate(src, _ora_live(**extra), path=path) is None


_ORA_CLOB_MAPS = [{"source": "id", "target": "ID", "source_type": "TEXT", "target_type": "CLOB"}]


@pytest.mark.parametrize("path", _ORA_PATHS)
@pytest.mark.parametrize("table", ["number_key", "clob_only"])
def test_r4_oracle_outsider_date_is_not_the_timestamp_carrier(path, table):
    if table == "number_key":
        err = _ora_gate({**_ORA_SRC, "ts2": "TIMESTAMP_NTZ"}, _ora_live(ts2="DATE"), path=path)
    else:
        live = {"ID": _oracle_introspected("CLOB")}
        err = _ora_gate({"id": "TEXT", "ts2": "TIMESTAMP_NTZ"},
                        {**live, "TS2": _oracle_introspected("DATE")}, path=path,
                        maps=_ORA_CLOB_MAPS, base_src={"id": "TEXT"}, stamp_live=live)
    assert err and "drift" in err.lower(), err


@pytest.mark.parametrize("path", _ORA_PATHS)
def test_r4_oracle_clob_table_own_timestamp_passes(path):
    live = {"ID": _oracle_introspected("CLOB")}
    err = _ora_gate({"id": "TEXT", "ts2": "TIMESTAMP_NTZ"},
                    {**live, "TS2": _oracle_introspected("TIMESTAMP")}, path=path,
                    maps=_ORA_CLOB_MAPS, base_src={"id": "TEXT"}, stamp_live=live)
    assert err is None, err


@pytest.mark.parametrize("planned,live,dest_db,want", [
    ("TIMESTAMP", "TIMESTAMP_NTZ(6)", "oracle", True),          # MED 1
    ("TIMESTAMP WITH LOCAL TIME ZONE", "TIMESTAMP_LTZ(6)", "oracle", True),
    ("TIMESTAMP", "TIMESTAMP", "oracle", False),                # MED 2: an outsider DATE
    ("DATE", "TIMESTAMP", "oracle", True),
    ("NUMBER(10)", "BIGINT", "oracle", True),                   # 3: NUMBER(10,0)
    ("DATETIME2", "TIMESTAMP_NTZ", "sqlserver", False),         # LOW 4: DATETIME (3.33 ms)
    ("DATETIME2", "TIMESTAMP_NTZ(7)", "sqlserver", True),
    ("DATETIME2", "datetime2(7)", "sqlserver", True),
    ("DATETIME", "TIMESTAMP_NTZ", "sqlserver", True),
    ("TIMESTAMP_NTZ", "TIMESTAMP_NTZ(9)", "snowflake", True),
    ("TIMESTAMP_NTZ", "TIMESTAMP_NTZ(3)", "snowflake", False),  # LOW 3: truncates
    ("TIMESTAMP_NTZ", "TIMESTAMP_NTZ", "snowflake", False),     # introspected fsp 0
])
def test_r4_carrier_precision_is_what_the_catalog_reports(planned, live, dest_db, want):
    from services.decision_kernel.execute_gate import planned_ddl_matches_live

    assert planned_ddl_matches_live({"a": planned}, {"a": live}, dest_db=dest_db) is want


@pytest.mark.parametrize("source,live,dest_db,want", [
    ("TIMESTAMP_NTZ", "TIMESTAMP_NTZ(6)", "oracle", True),
    ("TIMESTAMPTZ", "TIMESTAMP_LTZ(6)", "oracle", True),
    ("TIMESTAMP_NTZ", "TIMESTAMP", "oracle", False),
    ("TIMESTAMP_NTZ", "TIMESTAMP_NTZ(7)", "sqlserver", True),
    ("TIMESTAMP_NTZ", "TIMESTAMP_NTZ", "sqlserver", False),
    ("TIMESTAMP_NTZ", "TIMESTAMP_NTZ(9)", "snowflake", True),
    ("TIMESTAMP_NTZ", "TIMESTAMP_NTZ(3)", "snowflake", False),
    ("TIMESTAMP_NTZ", "TIMESTAMP_NTZ", "snowflake", False),
])
def test_r4_propagated_temporal_carrier_keeps_its_precision(source, live, dest_db, want):
    from services.decision_kernel.execute_gate import _propagated_carrier_holds

    assert _propagated_carrier_holds(source, live, dest_db, "postgresql") is want


# --- Delta review LOW: a lower decimal scale is never a widening -------------

@pytest.mark.parametrize("dest_db", ["mysql", "postgresql", "oracle", "sqlserver", "snowflake"])
@pytest.mark.parametrize("have,want", [
    ("DECIMAL(10,2)", "DECIMAL(10)"),
    ("DECIMAL(10,2)", "DECIMAL(12,1)"),
    ("DECIMAL(10,2)", "DECIMAL(10,0)"),
    ("NUMBER(10,2)", "NUMBER(10)"),
    ("DECIMAL(12,2)", "DECIMAL(11,2)"),
])
def test_a_lower_decimal_scale_is_never_a_widening(have, want, dest_db):
    from services.create_width_adopt import _is_widening

    assert not _is_widening(have, want, dest_db)


@pytest.mark.parametrize("dest_db", ["mysql", "mariadb", "sqlserver"])
def test_a_bare_decimal_is_a_fixed_scale_0_carrier(dest_db):
    from services.create_width_adopt import _is_widening

    assert not _is_widening("DECIMAL(10,2)", "DECIMAL", dest_db)
    assert not _is_widening("DECIMAL(38,15)", "DECIMAL", dest_db)


@pytest.mark.parametrize("dest_db", ["mysql", "postgresql", "oracle"])
def test_a_real_decimal_widening_still_is_one(dest_db):
    from services.create_width_adopt import _is_widening

    assert _is_widening("DECIMAL(10,2)", "DECIMAL(12,2)", dest_db)
    assert _is_widening("DECIMAL(10,2)", "DECIMAL(13,4)", dest_db)


@pytest.mark.parametrize("have,want,dest_db", [
    ("DECIMAL", "DECIMAL(12,2)", "mysql"),        # bare is (10,0)
    ("DECIMAL(10)", "DECIMAL(12,2)", "mysql"),
    ("DECIMAL", "DECIMAL(20,2)", "sqlserver"),    # bare is (18,0)
    ("DECIMAL(10)", "DECIMAL(12,2)", "postgresql"),
])
def test_a_fixed_decimal_gaining_digits_is_a_widening(have, want, dest_db):
    from services.create_width_adopt import _is_widening

    assert _is_widening(have, want, dest_db)


@pytest.mark.parametrize("have,want,dest_db", [
    ("DECIMAL(10)", "DECIMAL", "mysql"),          # the same (10,0)
    ("DECIMAL(38,0)", "NUMBER", "snowflake"),     # the same (38,0)
    ("NUMBER", "NUMBER(38,2)", "snowflake"),
    ("NUMERIC", "NUMERIC(38,10)", "postgresql"),  # unbounded into fixed
])
def test_the_same_or_a_smaller_decimal_is_not_a_widening(have, want, dest_db):
    from services.create_width_adopt import _is_widening

    assert not _is_widening(have, want, dest_db)


def test_live_widened_columns_refuses_a_dropped_scale():
    from services.decision_kernel.execute_gate import live_widened_columns

    planned = {"amt": "DECIMAL(10,2)"}
    assert live_widened_columns(planned, {"amt": "DECIMAL(10)"}, dest_db="mysql") is None
    assert live_widened_columns(planned, {"amt": "DECIMAL"}, dest_db="mysql") is None
    assert live_widened_columns(planned, {"amt": "DECIMAL(12,2)"}, dest_db="mysql") == {"amt"}


# --- LOW 5: a widen keeps the column's charset and collation ----------------

def _widen(stamp, live, src, *, dest_db="mysql", owned=True):
    from services.managed_table import destination_ownership
    from services.schema_drift import plan_destination_evolution

    row = {"source": "status", "target": "status", "source_type": src, "target_type": stamp,
           "user_override": True, "confidence": 0.99}
    with destination_ownership(lambda: owned):
        _planned, types, applied = plan_destination_evolution(
            [row], source_columns=["status"], source_schema={"status": src},
            dest_types={"status": live}, dest_db=dest_db, adopt_unmapped=False,
        )
    return types["status"], any(a.get("propagate_reason") == "widen_type" for a in applied)


def test_widen_to_text_keeps_the_binary_collation():
    assert _widen("VARCHAR(10)", "VARCHAR(10) COLLATE utf8mb4_bin", "TEXT") == (
        "TEXT COLLATE utf8mb4_bin", True,
    )


def test_widen_keeps_a_postgresql_icu_collation_spelling():
    assert _widen("VARCHAR(10)", "VARCHAR(10) COLLATE en-x-icu", "VARCHAR(30)",
                  dest_db="postgresql") == ('VARCHAR(30) COLLATE "en-x-icu"', True)


@pytest.mark.parametrize("dialect", ["postgresql", "postgres"])
def test_postgresql_widen_ddl_keeps_a_quoted_icu_collation(dialect):
    from connectors.schema_drift import _build_widen_ddl

    ddl = _build_widen_ddl(dialect, "public", "orders", "s",
                           'VARCHAR(30) COLLATE "en-x-icu"', "VARCHAR(10)")
    assert 'TYPE VARCHAR(30) COLLATE "en-x-icu"' in ddl, ddl


def test_postgresql_widen_ddl_refuses_an_unsafe_collation_name():
    from connectors.schema_drift import _build_widen_ddl

    with pytest.raises(ValueError):
        _build_widen_ddl("postgresql", "public", "orders", "s",
                         'VARCHAR(30) COLLATE "x"; DROP TABLE t; --"', "VARCHAR(10)")


def test_postgresql_restore_restates_a_quoted_icu_collation():
    from connectors.column_widen_restore import column_null_and_collation, restate_column_ddl

    nullable, collation = column_null_and_collation({"nullable": False, "collation": "en-x-icu"})
    assert collation == "en-x-icu"
    sql = restate_column_ddl("postgresql", "public", "orders", "s", "VARCHAR(30)",
                             nullable=nullable, collation=collation, existing_type="VARCHAR(10)")
    assert 'COLLATE "en-x-icu"' in sql and "SET NOT NULL" in sql, sql
    mysql = restate_column_ddl("mysql", None, "orders", "s", "VARCHAR(30)",
                               nullable=None, collation="en-x-icu", existing_type="VARCHAR(10)")
    assert "en-x-icu" not in mysql, mysql


@pytest.mark.parametrize("stamp,live", [
    ("VARCHAR(10) CHARACTER SET utf8mb3", "VARCHAR(10) COLLATE utf8mb4_bin"),
    ("VARCHAR(10) CHARACTER SET latin1", "VARCHAR(10) COLLATE latin1_swedish_ci"),
    ("VARCHAR(10)", "VARCHAR(10) COLLATE latin1_swedish_ci"),
    ("VARCHAR(10)", "VARCHAR(10) COLLATE utf8mb4_general_ci"),
])
def test_a_charset_or_folding_collation_stays_a_ceiling(stamp, live):
    assert _widen(stamp, live, "VARCHAR(30)") == (live, False)


# --- Pre-existing on origin/feature/Cleanup (not opened by PR #448) ----------
# The fingerprints are family-level by design (fingerprint_type_token: no
# width, charset or collation), and the stamp records nothing finer, so when
# neither fingerprint moves this gate has nothing to compare. Each of these
# passes identically on origin/feature/Cleanup 4871b9699. Closing them needs a
# fingerprint that carries charset/collation class (a stamp format change).

_FP_BLIND = (
    "pre-existing: dest fingerprint is charset/collation/width-blind. Planned "
    "close (reviewer's design): an optional per-column text-attributes digest "
    "in the Decision Artifact, outside the content hash or under a new stamp "
    "format version, compared when present and skipped on legacy stamps; "
    "fingerprint_type_token stays family-level"
)


@pytest.mark.xfail(strict=True, reason=_FP_BLIND)
@pytest.mark.parametrize("live_status", [
    "VARCHAR(10) COLLATE utf8mb4_general_ci",
    "VARCHAR(10) COLLATE latin1_swedish_ci",
    "VARCHAR(10) COLLATE utf8mb3_general_ci",
    "VARCHAR(10) COLLATE utf8mb3_bin",
    "VARCHAR(10) COLLATE ascii_bin",
])
@pytest.mark.parametrize("policy", ["propagate_columns", "manual_review"])
def test_gap_dest_collation_change_with_unchanged_fingerprint(live_status, policy):
    live = {"id": "bigint", "qty": "bigint", "status": live_status}
    err, _ = _payload_gate(live=live, policy=policy)
    assert err and "drift" in err.lower()


@pytest.mark.xfail(strict=True, reason=_FP_BLIND)
def test_gap_dest_width_change_with_unchanged_fingerprint_and_no_live_types():
    live = {"id": "bigint", "qty": "bigint", "status": "VARCHAR(5) COLLATE UTF8MB4_BIN"}
    err, _ = _payload_gate(live=live, pass_live_types=False)
    assert err and "drift" in err.lower()


@pytest.mark.xfail(strict=True, reason=_FP_BLIND)
def test_gap_sqlserver_cs_to_ci_with_unchanged_fingerprint():
    maps = [dict(m, target_type=("NVARCHAR(10)" if m["source"] == "status" else m["target_type"]))
            for m in _CDC]
    stamp = {"id": "bigint", "qty": "bigint", "status": "NVARCHAR(10) COLLATE Latin1_General_CS_AS"}
    live = {"id": "bigint", "qty": "bigint", "status": "NVARCHAR(10) COLLATE Latin1_General_CI_AS"}
    err, _ = _payload_gate(live=live, stamp_live=stamp, maps=maps, dest_db="sqlserver")
    assert err and "drift" in err.lower()


@pytest.mark.parametrize("src", [
    {**_SRC_BEFORE, "status": "character varying(5)"},
    {**_SRC_BEFORE, "status": "text"},
    {**_SRC_BEFORE, "qty": "integer"},
])
def test_a_width_change_inside_the_fingerprint_family_reaches_the_planner(src):
    """Not this gate's call: DW-D334 needs a source widening to reach the widen
    planner (``dest_widen_proposal``), which widens an owned column and never
    shrinks one; a narrower source fits the column it lands in."""
    err, art = _payload_gate(live=dict(_STAMP_LIVE), src_types=src)
    assert err is None, err
