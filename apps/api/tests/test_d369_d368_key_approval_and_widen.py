"""Reproduction tests for DW-D369 and DW-D368 (still open after PR #433).

Each test asserts the behaviour the acceptance criteria require. A failing test
is a reproduction; a passing one is evidence the criterion holds at unit level.
"""

from __future__ import annotations

import os
import re
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

_API = Path(__file__).resolve().parents[1]
if str(_API) not in sys.path:
    sys.path.insert(0, str(_API))


# --------------------------------------------------------------------------
# DW-D369: _id and primary keys are never fuzzy-mapped
# --------------------------------------------------------------------------

_PG_SOURCE = [
    {"name": "id", "inferred_type": "INTEGER", "samples": ["1", "2", "3"]},
    {"name": "d", "inferred_type": "DATE", "samples": ["2026-01-01", "2026-02-02"]},
    {"name": "name", "inferred_type": "TEXT", "samples": ["ada", "Zoë"]},
]


def _mongo_targets(names: list[str]) -> list[dict]:
    types = {"_id": "OBJECTID", "id": "INTEGER", "d": "DATE", "name": "VARCHAR"}
    return [{"name": n, "inferred_type": types.get(n, "VARCHAR")} for n in names]


@pytest.mark.parametrize(
    "targets",
    [["_id", "id", "d", "name"], ["_id", "name"], ["_id", "d", "name"], ["_id"]],
    ids=["all", "no_id_no_d", "no_id", "only_id"],
)
def test_d369_ac1_map_columns_never_proposes_onto_mongo_id(targets) -> None:
    from services.semantic_mapper import map_columns

    out = map_columns(
        ["id", "d", "name"],
        targets,
        source_schemas=_PG_SOURCE,
        target_schemas=_mongo_targets(targets),
        destination_db_type="mongodb",
        destination_table_exists=True,
        source_db_type="postgresql",
    )
    assert [m for m in out if m.get("target") == "_id"] == []


@pytest.mark.parametrize("targets", [["_id", "id", "d", "name"], ["_id", "name"]])
def test_d369_ac1_pipeline_never_proposes_onto_mongo_id(targets) -> None:
    from services.mapping_pipeline import run_mapping_pipeline

    result = run_mapping_pipeline(
        ["id", "d", "name"],
        targets,
        source_schemas=_PG_SOURCE,
        target_schemas=_mongo_targets(targets),
        destination_db_type="mongodb",
        source_db_type="postgresql",
        destination_table_exists=True,
        sync_mode="upsert",
        use_llm=False,
        confidence_threshold=0.5,
    )
    assert all(m.get("target") != "_id" for m in result["mappings"])


@pytest.mark.parametrize("col", ["id", "d", "name"])
def test_d369_llm_refine_cannot_put_date_int_or_text_onto_id(monkeypatch, col) -> None:
    from services.mapping_pipeline import run_mapping_pipeline

    def _refine(_mappings, *_a, **_k):
        return ([{"source": col, "target": "_id", "confidence": 0.99}], {"used": True})

    monkeypatch.setattr("services.llm_mapping.refine_mappings_with_llm", _refine)
    result = run_mapping_pipeline(
        ["id", "d", "name"],
        ["_id", "name"],
        source_schemas=_PG_SOURCE,
        target_schemas=_mongo_targets(["_id", "name"]),
        destination_db_type="mongodb",
        source_db_type="postgresql",
        destination_table_exists=True,
        use_llm=True,
        confidence_threshold=0.5,
    )
    assert all(m.get("target") != "_id" for m in result["mappings"])


def test_d369_ac3_operator_locked_id_to_mongo_id_survives_pipeline() -> None:
    from services.mapping_pipeline import run_mapping_pipeline

    result = run_mapping_pipeline(
        ["id", "d", "name"],
        ["_id", "name"],
        source_schemas=_PG_SOURCE,
        target_schemas=_mongo_targets(["_id", "name"]),
        destination_db_type="mongodb",
        source_db_type="postgresql",
        destination_table_exists=True,
        use_llm=False,
        confidence_threshold=0.5,
        prior_mappings=[{"source": "id", "target": "_id", "user_override": True,
                         "confidence": 1.0, "reasoning": "operator mapped"}],
    )
    pairs = {(m.get("source"), m.get("target")) for m in result["mappings"]}
    assert ("id", "_id") in pairs


@pytest.mark.parametrize(
    "flag",
    [
        {"empty_as_null_contract": {"columns": ["d"]}},
        {"risk_contract": {"kind": "lossy"}},
        {"risk_acknowledged": True},
    ],
    ids=["empty_as_null_contract", "risk_contract", "risk_acknowledged"],
)
def test_d369_bypass_unrelated_contract_counts_as_key_lock(flag) -> None:
    """A contract on another axis is not an operator key mapping (R4)."""
    from services.mapping_constraints import enforce_destination_constraints

    kept, dropped, _ = enforce_destination_constraints(
        [{"source": "d", "target": "_id", "confidence": 0.99, **flag}],
        ["_id", "name"],
        target_schemas=_mongo_targets(["_id", "name"]),
    )
    assert ("d", "_id") not in {(m["source"], m["target"]) for m in kept}


def test_d369_bypass_prior_mapping_with_contract_reenters_pipeline() -> None:
    """A stored (pre-fix) d -> _id row carrying any lock flag is replayed on re-plan."""
    from services.mapping_pipeline import run_mapping_pipeline

    result = run_mapping_pipeline(
        ["id", "d", "name"],
        ["_id", "name"],
        source_schemas=_PG_SOURCE,
        target_schemas=_mongo_targets(["_id", "name"]),
        destination_db_type="mongodb",
        source_db_type="postgresql",
        destination_table_exists=True,
        use_llm=False,
        confidence_threshold=0.5,
        prior_mappings=[{"source": "d", "target": "_id", "risk_acknowledged": True,
                         "confidence": 0.9, "reasoning": "stored plan"}],
    )
    assert ("d", "_id") not in {(m.get("source"), m.get("target")) for m in result["mappings"]}


def test_d369_prior_mapping_without_reasoning_does_not_crash_the_pipeline() -> None:
    from services.mapping_pipeline import run_mapping_pipeline

    result = run_mapping_pipeline(
        ["id", "d", "name"],
        ["_id", "name"],
        source_schemas=_PG_SOURCE,
        target_schemas=_mongo_targets(["_id", "name"]),
        destination_db_type="mongodb",
        source_db_type="postgresql",
        destination_table_exists=True,
        use_llm=False,
        prior_mappings=[{"source": "id", "target": "_id", "user_override": True}],
    )
    assert ("id", "_id") in {(m.get("source"), m.get("target")) for m in result["mappings"]}


def _replayed_request(key_row: dict, *, extra: dict | None = None) -> SimpleNamespace:
    return SimpleNamespace(
        mappings=[
            {"source": "id", "target": "id", "confidence": 1.0},
            key_row,
            {"source": "name", "target": "name", "confidence": 1.0},
        ],
        source=SimpleNamespace(format="postgresql", kind="database", extra={}),
        destination=SimpleNamespace(format="mongodb", kind="database", extra=extra or {}),
        source_timezone="",
        sync_mode="upsert",
        validation_mode="strict",
        schema_policy="manual_review",
    )


_STORED_PROPOSAL = {"source": "d", "target": "_id", "confidence": 0.9, "reasoning": "fuzzy match"}


def test_d369_execute_refuses_a_replayed_unapproved_proposal_onto_id() -> None:
    """A plan stored before the guard (schedule, API, MCP) replays the mapper's d -> _id."""
    from src.transfer.engine_automap import _auto_map

    with pytest.raises(ValueError, match=r"d -> _id"):
        _auto_map(_replayed_request(dict(_STORED_PROPOSAL)), ["id", "d", "name"],
                  {"id": "INTEGER", "d": "DATE", "name": "TEXT"})


def test_d369_execute_refuses_a_proposal_onto_a_probed_primary_key() -> None:
    from services.key_column_guard import unapproved_key_mappings

    rows = [{"source": "customer_id", "target": "id", "confidence": 0.8,
             "reasoning": "fuzzy match"}]
    assert unapproved_key_mappings(rows, {"primary_key_columns": ["id"]}) == [("customer_id", "id")]
    assert unapproved_key_mappings(rows, {}) == []


@pytest.mark.parametrize("row", [
    {"source": "id", "target": "_id"},
    {"source": "id", "target": "_id", "confidence": 0.99},
    {"source": "d", "target": "_id", "confidence": 0.9, "user_override": True},
    {"source": "d", "target": "_id", "confidence": 0.9, "omitted": True},
], ids=["declared", "studio_confidence", "approved", "omitted"])
def test_d369_execute_keeps_a_declared_or_approved_key_mapping(row) -> None:
    from services.key_column_guard import unapproved_key_mappings

    assert unapproved_key_mappings([row], {}) == []


def test_d369_every_execute_route_refuses_the_replayed_proposal() -> None:
    from services.plan_execute_blockers import KEY_RULE_GATE_ID, execute_plan_refusal

    refusal = execute_plan_refusal(_replayed_request(dict(_STORED_PROPOSAL)))
    assert "d -> _id" in refusal and refusal.gate_id == KEY_RULE_GATE_ID
    contracts = SimpleNamespace(**{**vars(_replayed_request({"source": "d", "target": "d"})),
                                   "stream_contracts": [
                                       {"name": "a", "mappings": [{"source": "id", "target": "id"}]},
                                       {"name": "b", "mappings": [dict(_STORED_PROPOSAL)]},
                                   ]})
    assert "d -> _id" in execute_plan_refusal(contracts)


def test_d369_schedule_save_refuses_the_replayed_proposal() -> None:
    """R8: the schedule's save asks Execute's function, so it never stores a run-time refusal."""
    from services.plan_execute_blockers import schedule_plan_refusal

    payload = {"sync_mode": "upsert", "source_table": "t", "mappings": [
        {"source": "id", "target": "id", "confidence": 1.0}, dict(_STORED_PROPOSAL)]}
    assert "d -> _id" in schedule_plan_refusal(payload)
    approved = {**_STORED_PROPOSAL, "user_override": True}
    assert schedule_plan_refusal({**payload, "mappings": [approved]}) == ""


_OMIT_VARIANTS = [
    {"omit": True},
    {"omitted": True},
    {"intentional_omit": True},
    {"intentionalOmit": True},
    {"transform": "omit"},
]
_OMIT_IDS = ["omit", "omitted", "intentional_omit", "intentionalOmit", "transform_omit"]


@pytest.mark.parametrize("flag", _OMIT_VARIANTS, ids=_OMIT_IDS)
def test_d369_ac2_omitted_column_is_not_in_the_write_map(flag) -> None:
    from services.mapping_constraints import verify_write_pairs, write_mappings

    maps = [
        {"source": "id", "target": "id"},
        {"source": "d", "target": "_id", **flag},
        {"source": "name", "target": "name"},
    ]
    assert [m["source"] for m in write_mappings(maps)] == ["id", "name"]
    assert ("d", "_id") not in verify_write_pairs(maps, key_target="id", key_source="id")


@pytest.mark.parametrize("flag", _OMIT_VARIANTS, ids=_OMIT_IDS)
def test_d369_ac2_writer_does_not_bind_an_omitted_column_into_id(flag) -> None:
    from connectors.writer_common import build_mapped_rows_with_details

    rows, _errors, _rejected = build_mapped_rows_with_details(
        headers=["id", "d", "name"],
        data_rows=[["1", "2026-01-01", "ada"]],
        mappings=[
            {"source": "id", "target": "id"},
            {"source": "d", "target": "_id", **flag},
            {"source": "name", "target": "name"},
        ],
        target_cols=["id", "_id", "name"],
        dest_kind="mongodb",
        preserve_case=True,
    )
    assert rows, "row must be bound"
    id_cell = rows[0][1]
    assert id_cell in (None, "") or "2026" not in str(id_cell), (
        f"omitted d was written into _id: {rows[0]!r}"
    )


@pytest.mark.parametrize("flag", _OMIT_VARIANTS, ids=_OMIT_IDS)
def test_d369_ac4_omitted_column_is_not_compared_on_read_back(flag) -> None:
    from services.reconciliation import sample_compare_rows

    result = sample_compare_rows(
        [{"id": "1", "d": "2026-01-01", "name": "ada"}],
        [{"id": "1", "_id": "6afb9c4272091f51d66bf9e5", "name": "ada"}],
        [
            {"source": "id", "target": "id"},
            {"source": "d", "target": "_id", **flag},
            {"source": "name", "target": "name"},
        ],
        sort_key="id",
    )
    assert result["passed"] is True
    assert result["mismatches"] == []


# --------------------------------------------------------------------------
# DW-D368: a widen never narrows or damages a destination column
# --------------------------------------------------------------------------

_DIALECTS = ["sqlserver", "postgresql", "mysql", "oracle"]
_UNSIZED = ["VARCHAR", "NVARCHAR", "CHAR", "NCHAR", "CHARACTER VARYING", "VARCHAR2", "NVARCHAR2"]
_UNSIZED_IN_DDL = re.compile(
    r"(?<![\w])(?<!\d\s)(?:NATIONAL\s+)?(CHARACTER\s+VARYING|NVARCHAR2|VARCHAR2|NVARCHAR|VARCHAR|NCHAR|CHAR)"
    r"(?!\s*\()(?=\s|\)|$)",
    re.IGNORECASE,
)


def _type_clause(ddl: str) -> str:
    """The part of an ALTER after the column name (drops table/column identifiers)."""
    return re.split(r"(?:ALTER COLUMN|MODIFY COLUMN|MODIFY \()\s*\S+\s*(?:TYPE\s+)?", ddl, maxsplit=1)[-1]


@pytest.mark.parametrize("dialect", _DIALECTS)
@pytest.mark.parametrize("token", _UNSIZED)
@pytest.mark.parametrize("existing", ["NVARCHAR(400)", "VARCHAR(400)", None])
def test_d368_ac2_alter_builder_never_emits_unsized_character(dialect, token, existing) -> None:
    from connectors.schema_drift import _build_widen_ddl

    try:
        ddl = _build_widen_ddl(dialect, "dbo", "q3_ms_up", "name", token, existing)
    except ValueError:
        return
    assert not _UNSIZED_IN_DDL.search(_type_clause(ddl)), ddl


@pytest.mark.parametrize("dialect", _DIALECTS)
def test_d368_alter_builder_refuses_a_length_narrowing(dialect) -> None:
    from connectors.schema_drift import _build_widen_ddl

    with pytest.raises(ValueError):
        _build_widen_ddl(dialect, "dbo", "q3_ms_up", "name", "NVARCHAR(100)", "NVARCHAR(400)")


@pytest.mark.parametrize("dialect", ["sqlserver", "mysql", "oracle", ""])
def test_d368_widen_classifier_calls_nvarchar_to_varchar_a_narrowing(dialect) -> None:
    """A code-page VARCHAR does not hold a national column, however long it is."""
    from connectors.schema_drift import is_wider_type

    assert is_wider_type("NVARCHAR(400)", "VARCHAR(800)", dest_db=dialect) is False


def test_d368_widen_classifier_on_a_unicode_only_engine_compares_length() -> None:
    """PostgreSQL VARCHAR is Unicode; there is no national type to lose."""
    from connectors.schema_drift import is_wider_type

    assert is_wider_type("NVARCHAR(400)", "VARCHAR(800)", dest_db="postgresql") is True


def test_d368_family_widen_never_returns_a_narrower_or_code_page_carrier() -> None:
    from services.schema_drift import family_widen

    assert family_widen("NVARCHAR(400)", "VARCHAR(800)", dest_db="sqlserver").upper() == "NVARCHAR(800)"
    assert family_widen("NVARCHAR(400)", "VARCHAR(200)", dest_db="sqlserver") == ""
    assert family_widen("INT", "INTEGER", dest_db="sqlserver") == ""
    assert family_widen("INT", "", dest_db="sqlserver") == ""


@pytest.mark.parametrize(
    "source",
    ["TEXT", "text", "VARCHAR", "CHARACTER VARYING", "VARCHAR(800)", "VARCHAR(5000)",
     "VARCHAR(MAX)", "NVARCHAR(MAX)", "NVARCHAR(5000)", "VARCHAR(200)",
     "VARCHAR(500) COLLATE Latin1_General_BIN"],
)
def test_d368_ac1_plan_widen_keeps_nvarchar_family_and_width(source) -> None:
    from services.schema_drift import dest_widen_proposal, widened_dest_carrier

    ok = re.compile(r"^NVARCHAR\((MAX|\d+)\)", re.I)
    carrier = widened_dest_carrier("NVARCHAR(400)", source)
    assert ok.match(carrier), carrier
    prop = dest_widen_proposal({}, "name", "name", source, "NVARCHAR(400)", dest_db="sqlserver")
    if prop:
        m = ok.match(prop["new_type"])
        assert m and (m.group(1).upper() == "MAX" or int(m.group(1)) > 400), prop


def test_d368_ac4_plan_does_not_propose_bigint_for_an_int_source() -> None:
    from services.schema_drift import dest_widen_proposal

    for src in ("INTEGER", "INT", "INT4", "int"):
        assert dest_widen_proposal({}, "qty", "qty", src, "INT", dest_db="sqlserver") is None


class _Type:
    def __init__(self, spelling: str, collation: str | None = None) -> None:
        self.spelling = spelling
        self.collation = collation

    def compile(self, dialect=None):  # noqa: ARG002
        return self.spelling


def _sa_widen(monkeypatch, dialect, columns, target_types, source_types):
    from connectors import generic_sql as gs

    executed: list[str] = []

    class _Conn:
        def execute(self, stmt):
            executed.append(str(stmt))
            return MagicMock()

        def commit(self):
            return None

    class _Inspector:
        def get_columns(self, table_name, schema=None):  # noqa: ARG002
            return columns

    monkeypatch.setattr("connectors.column_widen_restore.sa.inspect", lambda _c: _Inspector())
    restore: list[str] = []
    log = gs._widen_existing_columns_sa(
        _Conn(),
        SimpleNamespace(dialect=SimpleNamespace(name=dialect)),
        dialect,
        "dbo",
        "q3_ms_up",
        [c["name"] for c in columns],
        target_types,
        source_types=source_types,
        restore_out=restore,
    )
    return log, executed, restore


@pytest.mark.parametrize(
    "src", ["TEXT", "VARCHAR(MAX)", "VARCHAR(5000)", "VARCHAR", "NVARCHAR(MAX)", "VARCHAR(800)"]
)
def test_d368_ac1_sqlserver_sa_widen_never_narrows_or_double_collates(monkeypatch, src) -> None:
    cols = [
        {"name": "name", "type": _Type("NVARCHAR(400) COLLATE Latin1_General_CI_AS",
                                       "Latin1_General_CI_AS"), "nullable": False},
        {"name": "qty", "type": _Type("INT"), "nullable": False},
    ]
    log, executed, restore = _sa_widen(
        monkeypatch, "mssql", cols,
        {"name": src, "qty": "BIGINT"},
        {"name": src, "qty": "INTEGER"},
    )
    for stmt in executed + restore:
        assert stmt.upper().count("COLLATE") <= 1, stmt
        assert "BIGINT" not in stmt.upper(), stmt
        clause = _type_clause(stmt)
        assert re.match(r"\s*NVARCHAR\((MAX|\d+)\)", clause, re.I), stmt
        n = re.match(r"\s*NVARCHAR\((MAX|\d+)\)", clause, re.I).group(1)
        assert n.upper() == "MAX" or int(n) >= 400, stmt
    for stmt in executed:
        assert "NOT NULL" in stmt.upper(), f"nullability lost: {stmt}"


def test_d368_ac4_int_widened_to_bigint_when_query_source_type_unknown(monkeypatch) -> None:
    """Query mode with no declared source type: nothing proves a value exceeds INT."""
    cols = [{"name": "qty", "type": _Type("INT"), "nullable": False}]
    log, executed, _ = _sa_widen(monkeypatch, "mssql", cols, {"qty": "BIGINT"}, {})
    assert executed == [], executed


@pytest.mark.parametrize(
    "dialect,spelling,collation",
    [
        ("mysql", "VARCHAR(400) COLLATE utf8mb4_bin", "utf8mb4_bin"),
        ("sqlserver", "NVARCHAR(400) COLLATE Latin1_General_CI_AS", "Latin1_General_CI_AS"),
        ("postgresql", 'VARCHAR(400) COLLATE "C"', "C"),
    ],
)
def test_d368_restore_and_widen_ddl_never_double_collate(dialect, spelling, collation) -> None:
    from connectors.column_widen_restore import restate_column_ddl

    wider = re.sub(r"\(400\)", "(800)", spelling)
    for type_sql in (spelling, wider):
        sql = restate_column_ddl(
            dialect, "dbo", "orders", "name", type_sql,
            nullable=False, collation=collation, existing_type=spelling,
        )
        assert sql.upper().count("COLLATE") == 1, sql


def _sqlite_cfg(tmp_path) -> dict:
    db = os.path.join(tmp_path, "dest.db")
    return {
        "host": "", "port": 0, "database": db, "username": "", "password": "",
        "schema": "", "connection_string": f"sqlite:///{db}", "ssl": False, "type": "sqlite",
    }


def _generic_sql_write_with_widen(monkeypatch, tmp_path, *, rows, raise_after=False):
    """generic_sql (SQL Server/Oracle writer) on SQLite with the widen step simulated."""
    import sqlalchemy as sa

    from connectors import generic_sql as gs

    cfg = _sqlite_cfg(tmp_path)
    eng = sa.create_engine(cfg["connection_string"])
    with eng.begin() as c:
        c.execute(sa.text("CREATE TABLE q3_ms_up (id INTEGER PRIMARY KEY, qty INTEGER)"))
    eng.dispose()

    restored: list[list[str]] = []

    def _fake_widen(*_a, restore_out=None, **_k):
        if restore_out is not None:
            restore_out.append("ALTER TABLE [dbo].[q3_ms_up] ALTER COLUMN [qty] INT NOT NULL")
        return ["ALTER TABLE [dbo].[q3_ms_up] ALTER COLUMN [qty] BIGINT NOT NULL"]

    monkeypatch.setattr(gs, "_widen_existing_columns_sa", _fake_widen)
    monkeypatch.setattr(gs, "_apply_widen_restore", lambda _e, stmts: restored.append(list(stmts)))
    if raise_after:
        def _boom(*_a, **_k):
            raise RuntimeError("driver error after DDL")

        monkeypatch.setattr(gs, "reject_on_strict_policy", _boom)
    res = gs.write_mapped_rows(
        **cfg,
        table_name="q3_ms_up",
        headers=["id", "qty"],
        data_rows=rows,
        mappings=[{"source": "id", "target": "id"}, {"source": "qty", "target": "qty"}],
        column_types={"id": "integer", "qty": "integer"},
        error_policy="quarantine",
        write_mode="insert",
        backfill_new_fields=True,
    )
    return res, restored


def test_d368_ac3_generic_sql_restores_widen_on_driver_error(monkeypatch, tmp_path) -> None:
    res, restored = _generic_sql_write_with_widen(
        monkeypatch, tmp_path, rows=[["1", "bad"], ["2", "worse"]], raise_after=True
    )
    assert res.rows_written == 0
    assert restored, "restore must run when the run fails after DDL"


def test_d368_ac3_generic_sql_restores_widen_when_every_row_quarantined(monkeypatch, tmp_path) -> None:
    """SQL Server quarantine-all: nothing committed, so the widen must be undone."""
    res, restored = _generic_sql_write_with_widen(
        monkeypatch, tmp_path, rows=[["1", "bad"], ["2", "worse"]]
    )
    assert res.rows_written == 0
    assert res.rejected_details, "every row should be quarantined"
    assert restored, f"widen kept on a quarantine-all run (ok={res.ok})"


def test_d368_ac3_pg_mysql_quarantine_all_restores_before_close() -> None:
    from connectors.column_widen_restore import (
        note_restore,
        settle_widen_restore,
        widen_restore_pending,
        writer_restore_guard,
    )

    calls: list[str] = []

    class _Cur:
        def execute(self, sql):
            calls.append(sql)

        def close(self):
            calls.append("cursor.close")

    class _Conn:
        def rollback(self):
            calls.append("rollback")

        def commit(self):
            calls.append("commit")

        def cursor(self):
            return _Cur()

    @writer_restore_guard
    def _writer():
        note_restore("ALTER TABLE t ALTER COLUMN c TYPE VARCHAR(400)")
        written = 0
        restore_empty = written == 0 and widen_restore_pending()
        settle_widen_restore(_Conn(), rows_written=written, failed=restore_empty)
        calls.append("close")

    _writer()
    assert calls.index("ALTER TABLE t ALTER COLUMN c TYPE VARCHAR(400)") < calls.index("close")
    for mod in ("postgresql_writer", "mysql_writer"):
        src = (_API / "connectors" / f"{mod}.py").read_text(encoding="utf-8")
        i = src.index("restore_empty_widen = int(written or 0) == 0 and widen_restore_pending()")
        assert src.index("settle_widen_restore(", i) < src.index("close_quietly(conn)", i), mod
