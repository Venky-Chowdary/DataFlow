"""A refused run must come with a way to resolve it.

Blocking a scheduled run on source drift is only half a feature. The message
asks the operator to review the change, and until there is a control that
performs that review the refusal is the same dead end this product exists to
remove — a failure whose only offered action cannot succeed.

Two exits exist and both are deliberate: open the mapping, or record the
source's current shape as the new baseline. Re-baselining is the operator
asserting the change is understood, so it is never something a retry does on
their behalf.
"""

from __future__ import annotations

import sqlite3
from types import SimpleNamespace
from typing import Any

import pytest

from services.source_schema_memory import evaluate_source_drift, fingerprint_source

BASE = {"id": "BIGINT", "currency": "VARCHAR(3)", "amount": "DECIMAL(12,2)"}
DRIFTED = {**BASE, "currency": "INTEGER"}
MAPPINGS = [{"source": c, "target": c} for c in BASE]


class _Sched:
    """Minimal stand-in for the fields the guard reads."""

    def __init__(self, schema: dict[str, str] | None, policy: str = "manual_review"):
        self.id = "sched-1"
        self.source_schema = dict(schema or {})
        self.source_schema_fingerprint = (
            fingerprint_source(list(schema or {}), schema) if schema else ""
        )
        self.schema_policy = policy


class _Endpoint:
    format = "postgresql"


class _Request:
    def __init__(self):
        self.source = _Endpoint()
        self.destination = _Endpoint()
        self.mappings = MAPPINGS


def _guard(monkeypatch, sched, introspected: dict[str, Any] | None, recorded: list):
    import services.schedule_runner as runner

    def fake_introspect(_endpoint):
        if introspected is None:
            raise RuntimeError("probe unavailable")
        return introspected

    monkeypatch.setattr(
        "src.transfer.endpoint_intelligence.introspect_endpoint",
        fake_introspect,
        raising=False,
    )
    observed = {}
    runner._guard_source_schema_drift(sched, _Request(), observed=observed)
    if observed:
        recorded.append((observed["schema"], observed["fingerprint"]))


def test_a_read_column_changing_type_refuses_the_run(monkeypatch):
    recorded: list = []
    with pytest.raises(ValueError) as excinfo:
        _guard(monkeypatch, _Sched(BASE), {"schema": DRIFTED}, recorded)
    message = str(excinfo.value)
    assert "currency" in message
    # The refusal has to name an exit, or it is the dead end it replaced.
    assert "schema_policy" in message or "Review" in message
    assert recorded == [], "a refused run must not move the baseline"


def test_underscored_source_columns_remain_in_baseline_and_drift_checks(tmp_path, monkeypatch):
    import services.schedule_runner as runner
    from src.transfer.models import EndpointConfig

    path = tmp_path / "source.sqlite"
    with sqlite3.connect(path) as connection:
        connection.execute("CREATE TABLE orders (_id INTEGER PRIMARY KEY, _value TEXT, name TEXT)")
    endpoint = EndpointConfig(kind="database", format="sqlite", database=str(path), table="orders")
    probe = runner.probe_schedule_source_schema(endpoint)
    schema = runner._schema_types_from_probe(probe)
    assert set(schema) == {"_id", "_value", "name"}

    sched = _Sched(schema)
    sched.source_primary_key = ["_id"]
    request = SimpleNamespace(
        source=endpoint, mappings=[{"source": name, "target": name} for name in schema],
    )
    observed = {}
    assert runner._guard_source_schema_drift(sched, request, observed=observed) is False
    assert observed["schema"] == schema
    assert observed["primary_key"] == ["_id"]
    monkeypatch.setattr(runner, "probe_schedule_source_schema", lambda _: {
        "schema": {**schema, "_value": "INTEGER"},
        "columns": list(schema), "primary_key_columns": ["_id"], "primary_key_observed": True,
    })
    with pytest.raises(ValueError) as excinfo:
        runner._guard_source_schema_drift(sched, request, observed={})
    assert excinfo.value.code == "SOURCE_SCHEMA_DRIFT"
    assert "_value" in str(excinfo.value)


def test_an_unchanged_source_runs_and_keeps_its_baseline(monkeypatch):
    recorded: list = []
    _guard(monkeypatch, _Sched(BASE), {"schema": dict(BASE)}, recorded)
    assert recorded, "the observed shape is recorded so the next run can compare"


def test_a_first_run_records_a_baseline_rather_than_refusing(monkeypatch):
    recorded: list = []
    _guard(monkeypatch, _Sched(None), {"schema": dict(BASE)}, recorded)
    assert recorded and recorded[0][0] == BASE


def test_an_unreadable_source_cannot_bypass_a_type_baseline(monkeypatch):
    recorded: list = []
    with pytest.raises(ValueError) as excinfo:
        _guard(monkeypatch, _Sched(BASE), None, recorded)
    assert excinfo.value.code == "SOURCE_SCHEMA_UNAVAILABLE"
    assert excinfo.value.scopes == ()
    assert recorded == []


def test_an_empty_schema_is_not_read_as_every_column_dropped(monkeypatch):
    recorded: list = []
    with pytest.raises(ValueError) as excinfo:
        _guard(monkeypatch, _Sched(BASE), {"schema": {}}, recorded)
    assert excinfo.value.code == "SOURCE_SCHEMA_UNAVAILABLE"
    assert excinfo.value.scopes == ()
    assert recorded == []


@pytest.mark.parametrize("schema", [{"id": "BIGINT"}, {}])
def test_partial_schema_probe_does_not_replace_complete_baseline(monkeypatch, schema):
    import services.schedule_runner as runner

    sched = _Sched({"id": "BIGINT", "amount": "VARCHAR"})
    request = SimpleNamespace(
        source=SimpleNamespace(format="postgresql"),
        mappings=[{"source": "id", "target": "id"}, {"source": "amount", "target": "amount"}],
    )
    monkeypatch.setattr(runner, "probe_schedule_source_schema", lambda _: {
        "schema": schema, "columns": ["id", "amount"],
    })
    observed = {}
    with pytest.raises(ValueError) as excinfo:
        runner._guard_source_schema_drift(sched, request, observed=observed)
    assert excinfo.value.code == "SOURCE_SCHEMA_UNAVAILABLE"
    assert observed == {}


def test_partial_schema_cannot_establish_first_baseline(monkeypatch):
    import services.schedule_runner as runner

    sched = _Sched(None)
    monkeypatch.setattr(runner, "probe_schedule_source_schema", lambda _: {
        "schema": {"id": "BIGINT"}, "columns": ["id", "amount"],
    })
    observed = {}
    with pytest.raises(ValueError) as excinfo:
        runner._guard_source_schema_drift(sched, _Request(), observed=observed)
    assert excinfo.value.code == "SOURCE_SCHEMA_UNAVAILABLE"
    assert observed == {}


@pytest.mark.parametrize("invalid", [None, "", " ", {}, {"type": None}, []])
@pytest.mark.parametrize("include_columns", [True, False])
@pytest.mark.parametrize("first_run", [True, False])
def test_missing_column_type_does_not_replace_baseline(monkeypatch, invalid, include_columns, first_run):
    import services.schedule_runner as runner

    sched = _Sched(None if first_run else {"id": "BIGINT", "amount": "VARCHAR"})
    request = SimpleNamespace(
        source=SimpleNamespace(format="postgresql"),
        mappings=[{"source": "id", "target": "id"}, {"source": "amount", "target": "amount"}],
    )
    probe = {"schema": {"id": "BIGINT", "amount": invalid}}
    if include_columns:
        probe["columns"] = ["id", "amount"]
    monkeypatch.setattr(runner, "probe_schedule_source_schema", lambda _: probe)
    observed = {}
    with pytest.raises(ValueError) as excinfo:
        runner._guard_source_schema_drift(sched, request, observed=observed)
    assert excinfo.value.code == "SOURCE_SCHEMA_UNAVAILABLE"
    assert observed == {}


@pytest.mark.parametrize("invalid", [[], ["id"], "", "invalid", 1])
def test_malformed_schema_container_refused_even_on_first_run(monkeypatch, invalid):
    import services.schedule_runner as runner

    monkeypatch.setattr(runner, "probe_schedule_source_schema", lambda _: {
        "schema": invalid, "columns": ["id"],
    })
    observed = {}
    with pytest.raises(ValueError) as excinfo:
        runner._guard_source_schema_drift(_Sched(None), _Request(), observed=observed)
    assert excinfo.value.code == "SOURCE_SCHEMA_UNAVAILABLE"
    assert observed == {}


def test_nested_source_type_evidence_is_preserved(monkeypatch):
    import services.schedule_runner as runner

    sched = _Sched({"id": "BIGINT", "amount": "VARCHAR"})
    monkeypatch.setattr(runner, "probe_schedule_source_schema", lambda _: {
        "schema": {"id": {"type": "BIGINT"}, "amount": {"data_type": "VARCHAR"}},
        "columns": ["id", "amount"],
    })
    observed = {}
    assert runner._guard_source_schema_drift(sched, _Request(), observed=observed) is False
    assert observed["schema"] == {"id": "BIGINT", "amount": "VARCHAR"}


def test_first_header_only_observation_can_record_unknown_types(monkeypatch):
    import services.schedule_runner as runner

    sched = _Sched(None)
    monkeypatch.setattr(runner, "probe_schedule_source_schema", lambda _: {
        "schema": {}, "columns": ["id", "name"],
    })
    observed = {}
    assert runner._guard_source_schema_drift(sched, _Request(), observed=observed) is False
    assert observed["schema"] == {"id": "VARCHAR", "name": "VARCHAR"}


def test_unreadable_first_run_does_not_invent_a_baseline(monkeypatch):
    recorded: list = []
    _guard(monkeypatch, _Sched(None), None, recorded)
    assert recorded == []


def test_unavailable_schema_parks_with_a_non_delegable_remedy(monkeypatch):
    import services.schedule_runner as runner
    from services.schedule_store import PipelineSchedule

    sched = PipelineSchedule(
        id="schema-unavailable", name="orders", source_connector_id="source",
        source_table="orders", dest_connector_id="destination", dest_table="orders",
        interval="daily", source_schema=dict(BASE), mappings=MAPPINGS,
    )
    monkeypatch.setattr(runner, "probe_schedule_source_schema", lambda _: {})
    with pytest.raises(ValueError) as excinfo:
        runner._guard_source_schema_drift(sched, _Request(), observed={})

    patch = runner._finding_patch(sched, excinfo.value, attempt=0)
    assert patch is not None
    finding = patch["approval_request"]
    assert finding["code"] == "SOURCE_SCHEMA_UNAVAILABLE"
    assert finding["approvable"] is False
    assert finding["requested_scopes"] == []
    assert "Restore source schema access" in finding["corrective_action"]
    assert "resume" in finding["corrective_action"]


@pytest.mark.parametrize("probe", [None, {}, {"schema": {}}])
def test_unreadable_source_cannot_bypass_previously_observed_key(monkeypatch, probe):
    import services.schedule_runner as runner

    sched = _Sched(BASE)
    sched.source_primary_key = ["id"]

    def failing_probe(_):
        if probe is None:
            raise RuntimeError("source unavailable")
        return probe

    monkeypatch.setattr(runner, "probe_schedule_source_schema", failing_probe)
    observed = {}
    with pytest.raises(ValueError) as excinfo:
        runner._guard_source_schema_drift(sched, _Request(), observed=observed)
    assert excinfo.value.code == "SOURCE_PRIMARY_KEY_UNAVAILABLE"
    assert excinfo.value.scopes == ()
    assert observed == {}


@pytest.mark.parametrize("key_metadata", [
    {}, {"primary_key_columns": None},
    {"primary_key_columns": [], "primary_key_observed": False},
    {"primary_key_columns": [], "primary_key_observed": "false"},
    {"primary_key_columns": [], "primary_key_observed": None},
    {"primary_key_columns": [], "primary_key_observed": 1},
])
def test_missing_primary_key_metadata_refuses_without_inventing_a_removal(monkeypatch, key_metadata):
    import services.schedule_runner as runner

    sched = _Sched(BASE)
    sched.source_primary_key = ["id"]
    monkeypatch.setattr(
        runner, "probe_schedule_source_schema",
        lambda _: {"schema": dict(BASE), "columns": list(BASE), **key_metadata},
    )
    observed = {}
    with pytest.raises(ValueError) as excinfo:
        runner._guard_source_schema_drift(sched, _Request(), observed=observed)
    assert "primary-key metadata" in str(excinfo.value)
    assert excinfo.value.code == "SOURCE_PRIMARY_KEY_UNAVAILABLE"
    assert "current_primary_key" not in excinfo.value.evidence
    assert excinfo.value.scopes == ()
    assert observed == {}


@pytest.mark.parametrize("metadata", [
    {},
    {"primary_key_columns": []},
    {"primary_key_columns": ["id"]},
])
def test_generic_schema_without_key_observation_is_not_trusted(monkeypatch, metadata):
    import services.schedule_runner as runner
    from src.transfer.adapters_introspect import _introspect_table_schema_rich

    info = {
        "ok": True,
        "columns": [{"name": "id", "type": "BIGINT"}],
        **metadata,
    }
    monkeypatch.setattr("connectors.generic_sql.introspect_table_schema", lambda *_: info)
    schema, _, keys = _introspect_table_schema_rich("generic_sql", {}, "orders", [])
    assert keys["primary_key_observed"] is False
    sched = _Sched({"id": "BIGINT"})
    sched.source_primary_key = ["id"]
    monkeypatch.setattr(
        runner, "probe_schedule_source_schema", lambda _: {"schema": schema, **keys}
    )
    observed = {}
    with pytest.raises(ValueError) as excinfo:
        runner._guard_source_schema_drift(sched, _Request(), observed=observed)
    assert excinfo.value.code == "SOURCE_PRIMARY_KEY_UNAVAILABLE"
    assert observed == {}


@pytest.mark.parametrize("key_columns", [[], ["id"]])
def test_generic_schema_preserves_explicit_key_observation(monkeypatch, key_columns):
    from src.transfer.adapters_introspect import _introspect_table_schema_rich

    monkeypatch.setattr(
        "connectors.generic_sql.introspect_table_schema",
        lambda *_: {
            "ok": True,
            "columns": [{"name": "id", "type": "BIGINT"}],
            "primary_key_columns": key_columns,
            "primary_key_observed": True,
        },
    )
    _, _, keys = _introspect_table_schema_rich("generic_sql", {}, "orders", [])
    assert keys["primary_key_observed"] is True
    assert keys["primary_key_columns"] == key_columns


def test_inferred_schema_does_not_claim_primary_key_observation(monkeypatch):
    from src.transfer.adapters_introspect import _introspect_table_schema_rich

    monkeypatch.setattr(
        "services.schema_introspect.introspect_schema",
        lambda *_args, **_kwargs: {"ok": False, "error": "catalog unavailable"},
    )
    schema, _, keys = _introspect_table_schema_rich("redis", {}, "orders", ["id"])
    assert schema == {"id": "TEXT"}
    assert keys["primary_key_observed"] is False
    assert keys["probe_error"] == "catalog unavailable"


@pytest.mark.parametrize(("ddl", "expected"), [
    ("id INTEGER PRIMARY KEY, name TEXT", ["id"]),
    ("tenant TEXT, id INTEGER, PRIMARY KEY (id, tenant)", ["id", "tenant"]),
    ("id INTEGER, name TEXT", []),
])
def test_generic_sqlite_key_observation_uses_real_catalog(tmp_path, monkeypatch, ddl, expected):
    import sqlalchemy
    import connectors.generic_sql as generic
    from src.transfer.adapters_introspect import _introspect_table_schema_rich

    path = tmp_path / "source.sqlite"
    with sqlite3.connect(path) as conn:
        conn.execute(f"CREATE TABLE orders ({ddl})")
    engine = sqlalchemy.create_engine(f"sqlite:///{path.as_posix()}")
    monkeypatch.setattr(generic, "_engine", lambda _cfg: engine)
    monkeypatch.setattr(generic, "release_engine", lambda _engine: None)
    try:
        schema, _, keys = _introspect_table_schema_rich(
            "generic_sql", {"type": "sqlite"}, "orders", []
        )
        assert schema
        assert keys["primary_key_observed"] is True
        assert keys["primary_key_columns"] == expected
    finally:
        engine.dispose()


@pytest.mark.parametrize("constraint", [
    None, {}, {"constrained_columns": None}, {"constrained_columns": "id"},
    {"constrained_columns": ["id", "ID"]}, {"constrained_columns": ["missing"]},
    {"constrained_columns": [None]},
])
def test_generic_sqlite_rejects_malformed_reflected_key(constraint):
    from connectors.generic_sql import _sqlite_reflected_primary_key

    inspector = SimpleNamespace(get_pk_constraint=lambda *_args, **_kwargs: constraint)
    result = _sqlite_reflected_primary_key(inspector, "orders", None, [{"name": "id"}])
    assert result == {"primary_key_columns": [], "primary_key_observed": False}


def test_generic_sqlite_failed_key_reflection_is_unknown():
    from connectors.generic_sql import _sqlite_reflected_primary_key

    def fail(*_args, **_kwargs):
        raise RuntimeError("catalog unavailable")

    result = _sqlite_reflected_primary_key(
        SimpleNamespace(get_pk_constraint=fail), "orders", None, [{"name": "id"}]
    )
    assert result == {"primary_key_columns": [], "primary_key_observed": False}


def test_generic_sqlite_key_removal_holds_next_schedule(tmp_path, monkeypatch):
    import sqlalchemy
    import connectors.generic_sql as generic
    import services.schedule_runner as runner
    from src.transfer.adapters_introspect import _introspect_table_schema_rich

    path = tmp_path / "source.sqlite"
    with sqlite3.connect(path) as conn:
        conn.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, name TEXT)")
    engine = sqlalchemy.create_engine(f"sqlite:///{path.as_posix()}")
    monkeypatch.setattr(generic, "_engine", lambda _cfg: engine)
    monkeypatch.setattr(generic, "release_engine", lambda _engine: None)

    def probe(_endpoint):
        schema, _, keys = _introspect_table_schema_rich(
            "generic_sql", {"type": "sqlite"}, "orders", []
        )
        return {"schema": schema, "columns": list(schema), **keys}

    try:
        before = probe(None)
        sched = _Sched(before["schema"])
        sched.source_primary_key = before["primary_key_columns"]
        monkeypatch.setattr(runner, "probe_schedule_source_schema", probe)
        with sqlite3.connect(path) as conn:
            conn.execute("DROP TABLE orders")
            conn.execute("CREATE TABLE orders (id INTEGER, name TEXT)")
        with pytest.raises(ValueError) as excinfo:
            runner._guard_source_schema_drift(sched, _Request(), observed={})
        assert any(e["kind"] == "primary_key_change" for e in excinfo.value.evidence["breaking"])
    finally:
        engine.dispose()


@pytest.mark.parametrize("key_metadata", [
    "id", [None], [""], [1], ["id", "ID"], ["id", "missing"], ["missing"],
])
def test_invalid_primary_key_metadata_refuses_without_recording_it(monkeypatch, key_metadata):
    import services.schedule_runner as runner

    sched = _Sched(BASE)
    monkeypatch.setattr(
        runner, "probe_schedule_source_schema",
        lambda _: {"schema": dict(BASE), "primary_key_columns": key_metadata},
    )
    observed = {}
    with pytest.raises(ValueError) as excinfo:
        runner._guard_source_schema_drift(sched, _Request(), observed=observed)
    assert excinfo.value.code == "SOURCE_PRIMARY_KEY_UNAVAILABLE"
    assert excinfo.value.scopes == ()
    assert observed == {}


@pytest.mark.parametrize(("schema", "keys", "valid"), [
    ({"ID": "INTEGER", "tenant": "TEXT"}, ["id", "TENANT"], True),
    ({"ID": "INTEGER", "id": "INTEGER"}, ["id"], False),
    ({"id": "INTEGER"}, [], True),
])
def test_source_key_evidence_matches_schema_unambiguously(schema, keys, valid):
    from services.source_schema_memory import valid_source_primary_key_evidence

    assert valid_source_primary_key_evidence(keys, schema) is valid


def test_observed_empty_primary_key_still_refuses_key_removal(monkeypatch):
    import services.schedule_runner as runner

    sched = _Sched(BASE)
    sched.source_primary_key = ["id"]
    monkeypatch.setattr(
        runner, "probe_schedule_source_schema",
        lambda _: {"schema": dict(BASE), "columns": list(BASE), "primary_key_columns": []},
    )
    observed = {}
    with pytest.raises(ValueError) as excinfo:
        runner._guard_source_schema_drift(sched, _Request(), observed=observed)
    assert any(e["kind"] == "primary_key_change" for e in excinfo.value.evidence["breaking"])
    assert observed == {}


@pytest.mark.parametrize("primary_key", ["id", "tenant, id"])
def test_sqlite_live_key_removal_holds_schedule(tmp_path, primary_key):
    import services.schedule_runner as runner
    from src.transfer.models import EndpointConfig

    path = tmp_path / "source.db"
    with sqlite3.connect(path) as conn:
        conn.execute(
            f"CREATE TABLE orders (id INTEGER, tenant INTEGER, PRIMARY KEY ({primary_key}))"
        )
    endpoint = EndpointConfig(kind="database", format="sqlite", database=str(path), table="orders")
    first = runner.probe_schedule_source_schema(endpoint)
    assert first["primary_key_observed"] is True
    assert first["primary_key_columns"] == [part.strip() for part in primary_key.split(",")]
    sched = SimpleNamespace(
        id="sqlite-live", source_schema=first["schema"], source_primary_key=first["primary_key_columns"],
        schema_policy="manual_review", backfill_new_fields=False, cursor_column="", workspace_id="",
    )
    request = SimpleNamespace(
        source=endpoint, mappings=[{"source": "id", "target": "id"},
                                   {"source": "tenant", "target": "tenant"}],
    )
    with sqlite3.connect(path) as conn:
        conn.execute("DROP TABLE orders")
        conn.execute("CREATE TABLE orders (id INTEGER, tenant INTEGER)")
    with pytest.raises(ValueError) as error:
        runner._guard_source_schema_drift(sched, request)
    assert error.value.code == "SOURCE_SCHEMA_DRIFT"
    assert any(item["kind"] == "primary_key_change" for item in error.value.evidence["breaking"])


def test_accepting_the_new_shape_clears_the_finding():
    """After re-baselining, the same shape no longer blocks."""
    assert evaluate_source_drift(
        previous_schema=BASE, current_schema=DRIFTED, mappings=MAPPINGS
    ).blocks
    assert not evaluate_source_drift(
        previous_schema=DRIFTED, current_schema=DRIFTED, mappings=MAPPINGS
    ).blocks


def test_callable_drift_peeks_and_never_introspects_a_table(monkeypatch):
    """A colliding physical table must not become the CALL baseline."""
    import services.schedule_runner as runner

    from src.transfer.models import EndpointConfig

    class _CallableRequest:
        source = EndpointConfig(
            kind="database",
            format="postgresql",
            table="get_orders",
            extra={
                "source_read_mode": "procedure",
                "procedure_call": "CALL get_orders()",
            },
        )
        destination = _Endpoint()
        mappings = [{"source": "order_id", "target": "order_id"}]

    def _boom(_endpoint):
        raise AssertionError("callable drift must not introspect a table")

    class _Batch:
        headers = ["order_id", "amount"]
        meta = {"native_types": {"order_id": "INTEGER", "amount": "NUMERIC"}}

    monkeypatch.setattr(
        "src.transfer.endpoint_intelligence.introspect_endpoint",
        _boom,
        raising=False,
    )
    monkeypatch.setattr(
        "services.procedure_source.read_callable_batch",
        lambda *_a, **_k: _Batch(),
    )
    monkeypatch.setattr("services.procedure_source.close_callable_spool", lambda *a, **k: None)

    recorded: list = []
    observed = {}
    runner._guard_source_schema_drift(_Sched(None), _CallableRequest(), observed=observed)
    if observed:
        recorded.append(observed["schema"])
    assert recorded
    assert recorded[0]["order_id"] == "INTEGER"
    assert "amount" in recorded[0]

    sched = _Sched({"order_id": "INTEGER", "amount": "NUMERIC"})
    sched.source_primary_key = ["order_id"]
    with pytest.raises(ValueError) as excinfo:
        runner._guard_source_schema_drift(sched, _CallableRequest(), observed={})
    assert excinfo.value.code == "SOURCE_PRIMARY_KEY_UNAVAILABLE"


def test_the_accept_endpoint_is_registered():
    """The control the refusal points at has to exist."""
    from src.routers.schedules_router import router

    paths = {getattr(r, "path", "") for r in router.routes}
    assert any("accept-source-schema" in p for p in paths)


def test_dest_mysql_does_not_invent_source_ntz_narrow(monkeypatch):
    """Snowflake → MySQL must not park joining_date: TIMESTAMP_NTZ → TIMESTAMP_NTZ."""
    ntz = {"joining_date": "TIMESTAMP_NTZ", "emp_id": "NUMBER"}

    class _Src:
        format = "snowflake"

    class _Dst:
        format = "mysql"

    class _Cross:
        source = _Src()
        destination = _Dst()
        mappings = [{"source": c, "target": c} for c in ntz]

    recorded: list = []
    import services.schedule_runner as runner

    monkeypatch.setattr(
        "src.transfer.endpoint_intelligence.introspect_endpoint",
        lambda _e: {"schema": dict(ntz), "columns": list(ntz)},
        raising=False,
    )
    observed = {}
    runner._guard_source_schema_drift(_Sched(ntz), _Cross(), observed=observed)
    if observed:
        recorded.append((observed["schema"], observed["fingerprint"]))
    assert recorded, "unchanged source must record the baseline, not park"


def test_same_declaration_narrow_helper_names_the_venky_finding():
    from services.schema_drift import is_same_declaration_narrow

    assert is_same_declaration_narrow([
        {
            "kind": "narrow_type",
            "column": "joining_date",
            "old_type": "TIMESTAMP_NTZ",
            "new_type": "TIMESTAMP_NTZ",
        }
    ])
    assert not is_same_declaration_narrow([
        {
            "kind": "narrow_type",
            "column": "amount",
            "old_type": "DECIMAL(12,2)",
            "new_type": "DECIMAL(6,2)",
        }
    ])
    assert not is_same_declaration_narrow([
        {"kind": "drop", "column": "region", "old_type": "VARCHAR"},
    ])
