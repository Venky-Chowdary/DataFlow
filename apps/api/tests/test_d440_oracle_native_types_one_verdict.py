"""D440: an Oracle-source plan classifies the same column the same way every time.

QA R78-R80 (Oracle ``RATIO BINARY_DOUBLE`` / ``TSTZ TIMESTAMP(6) WITH TIME
ZONE`` into MySQL / PostgreSQL / SFTP): some plans typed RATIO ``FLOAT``
(confidence 0.7, needs_user_approval, a Risk Contract demanded, the job then
failed "1 mapping(s) require review"), others ``BINARY_DOUBLE`` (lossless,
safe_to_start, 30/30 exact). The generic plans lined up with slow Oracle reads.

Root cause: ``_introspect_oracle`` answered any failure of its catalog read
(a dropped tunnel, ORA-01013 at the plan budget) with SQLAlchemy reflection,
whose types are generic: BINARY_DOUBLE -> FLOAT, TIMESTAMP WITH TIME ZONE ->
timestamptz. The plan then classified columns from those, silently.

Now a failed native read is re-read once (not after a cancel / timeout or a
slow failure, and only inside the caller's remaining budget) and otherwise
refused with its cause ("could not be read natively"); the plan adds "retry
the plan", a run its own remedy. A refused sign-in is never re-read and names
the credential. No column is ever classified from generic fallback types
(AC-1). Unit tests use the repo's
Oracle catalog fakes; the live leg runs in the CI Oracle job.
"""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

pytestmark = pytest.mark.timeout(900)

# (column_name, data_type, precision, scale, nullable, char_length, char_used,
#  virtual, identity, generation, default) as ALL_TAB_COLS returns them.
_CATALOG = [
    ("ID", "NUMBER", 10, 0, "N", None, None, "NO", "NO", None, None),
    ("RATIO", "BINARY_DOUBLE", None, None, "Y", None, None, "NO", "NO", None, None),
    ("TSTZ", "TIMESTAMP(6) WITH TIME ZONE", None, 6, "Y", None, None, "NO", "NO", None, None),
]


class _Result:
    def __init__(self, rows):
        self._rows = rows

    def fetchall(self):
        return self._rows


def _engine(failures: list[str]) -> MagicMock:
    """A fake Oracle engine whose column reads raise ``failures`` (one per connect)."""
    state = {"connects": 0}

    def connect():
        state["connects"] += 1
        failure = failures[state["connects"] - 1] if state["connects"] <= len(failures) else ""

        def execute(stmt, params=None):
            sql = str(stmt).upper()
            if "FROM ALL_TAB_COL" in sql:
                if failure:
                    raise RuntimeError(failure)
                return _Result(list(_CATALOG))
            return _Result([])

        conn = MagicMock()
        conn.execute.side_effect = execute
        cm = MagicMock()
        cm.__enter__.return_value = conn
        cm.__exit__.return_value = False
        return cm

    engine = MagicMock()
    engine.connect.side_effect = connect
    engine.state = state
    return engine


def _generic_reflection(calls: list[str]):
    """What the old fallback returned: SQLAlchemy's generic Oracle types."""

    def reflect(cfg, table):
        calls.append(table)
        return {
            "ok": True,
            "columns": [
                {"name": "ID", "inferred_type": "integer"},
                {"name": "RATIO", "inferred_type": "float"},
                {"name": "TSTZ", "inferred_type": "timestamptz"},
            ],
        }

    return reflect


def _introspect(failures: list[str]):
    from services.schema_introspect_enterprise import _introspect_oracle

    engine = _engine(failures)
    reflected: list[str] = []
    with patch("connectors.generic_sql._engine", return_value=engine), patch(
        "connectors.generic_sql.introspect_table_schema", _generic_reflection(reflected)
    ), patch(
        "services.sql_object_identity.resolve_object_identity",
        return_value=SimpleNamespace(exists=True, table="R78_ORA", schema="QA"),
    ):
        info = _introspect_oracle(
            host="h", port=1521, database="ORCL", username="qa", password="p",
            schema="QA", connection_string="", table="R78_ORA",
        )
    return info, reflected, engine.state["connects"]


def _types(info: dict) -> dict[str, str]:
    return {c["name"]: c["data_type"] for c in info.get("columns") or []}


def test_native_read_gives_native_types() -> None:
    info, reflected, _ = _introspect([])
    assert info["ok"] is True
    assert _types(info)["RATIO"] == "BINARY_DOUBLE"
    assert "WITH TIME ZONE" in _types(info)["TSTZ"]
    assert reflected == []


def test_a_transient_failure_is_re_read_natively_never_reflected() -> None:
    """AC-1/AC-2: the slow / dropped read re-reads; RATIO stays BINARY_DOUBLE."""
    info, reflected, connects = _introspect(["ORA-03113: end-of-file on communication channel"])
    assert reflected == [], "generic reflection must never type an Oracle column"
    assert info["ok"] is True, info
    assert _types(info)["RATIO"] == "BINARY_DOUBLE"
    assert connects == 2


@pytest.mark.parametrize(
    "failure",
    [
        "ORA-01013: user requested cancel of current operation",
        "DPY-4024: call timeout of 45000 ms exceeded",
    ],
)
def test_a_read_cancelled_at_the_budget_is_refused_by_name(failure: str, monkeypatch) -> None:
    """AC-1: say "could not be read natively", retriable, and classify nothing."""
    import src.ai.copilot.tool_deadline as tool_deadline

    monkeypatch.setattr(tool_deadline, "remaining_seconds", lambda: 40.0)  # inside a plan
    info, reflected, connects = _introspect([failure])
    assert reflected == []
    assert connects == 1, "a cancelled read is not re-read inside the spent budget"
    assert info["ok"] is False
    assert info["columns"] == []
    assert info["native_types_unavailable"] is True and info["retriable"] is True
    assert "could not be read natively" in info["error"]
    assert "retry the plan" not in info["error"].lower(), "the remedy is the caller's"
    assert failure.split(":")[0] in info["error"]


def test_a_read_failing_twice_is_refused_not_reflected() -> None:
    info, reflected, connects = _introspect(["ORA-03113: eof", "ORA-03113: eof"])
    assert reflected == [] and connects == 2
    assert info["ok"] is False and info["native_types_unavailable"] is True


def test_a_slow_first_failure_is_not_re_read(monkeypatch) -> None:
    """An ORA-03113 after a long wait: a second read would wait as long again."""
    import services.schema_introspect_enterprise as ent

    import src.ai.copilot.tool_deadline as tool_deadline

    monkeypatch.setattr(ent, "_ORACLE_SLOW_FAILURE_SECONDS", 0.0)
    monkeypatch.setattr(tool_deadline, "remaining_seconds", lambda: 40.0)  # inside a plan
    info, reflected, connects = _introspect(["ORA-03113: end-of-file on communication channel"])
    assert reflected == [] and connects == 1
    assert info["ok"] is False and info["native_types_unavailable"] is True


@pytest.mark.parametrize(
    "failure",
    [
        "DPY-4011: the database or network closed the connection",
        "ORA-01013: user requested cancel of current operation",
        "DPY-4024: call timeout of 45000 ms exceeded",
        "ORA-03113: end-of-file on communication channel",
    ],
)
def test_a_run_without_a_deadline_always_re_reads_once(failure: str, monkeypatch) -> None:
    """Delta review: Execute / a scheduled run has no plan budget to protect.

    A firewall-dropped idle session, a timeout or a slow first failure is read
    again once (after a short pause) and the run types natively, as production
    went ahead after the same blip.
    """
    import services.schema_introspect_enterprise as ent

    monkeypatch.setattr(ent, "_ORACLE_SLOW_FAILURE_SECONDS", 0.0)
    info, reflected, connects = _introspect([failure])
    assert reflected == [] and connects == 2
    assert info["ok"] is True and _types(info)["RATIO"] == "BINARY_DOUBLE"


def test_the_re_read_waits_for_the_tool_budget(monkeypatch) -> None:
    """Inside a plan the re-read runs only when the remaining budget holds it."""
    import src.ai.copilot.tool_deadline as tool_deadline

    monkeypatch.setattr(tool_deadline, "remaining_seconds", lambda: 2.0)
    info, reflected, connects = _introspect(["ORA-03113: eof"])
    assert reflected == [] and connects == 1
    assert info["native_types_unavailable"] is True
    monkeypatch.setattr(tool_deadline, "remaining_seconds", lambda: 40.0)
    info, _reflected, connects = _introspect(["ORA-03113: eof"])
    assert connects == 2 and info["ok"] is True


@pytest.mark.parametrize(
    "failure",
    [
        "ORA-01017: invalid username/password; logon denied",
        "ORA-28000: The account is locked.",
        "ORA-12541: TNS:no listener",
        "DPY-6005: cannot connect to database",
    ],
)
def test_a_refused_sign_in_is_not_re_read_or_called_types_unread(failure: str) -> None:
    """Base's finding: the credential (or listener), never "retry the plan"."""
    from src.ai.copilot.transfer_tools import _source_read_error

    for engine_side in ("connect", "catalog"):
        if engine_side == "connect":
            from services.schema_introspect_enterprise import _introspect_oracle

            engine = MagicMock()
            engine.connect.side_effect = RuntimeError(failure)
            with patch("connectors.generic_sql._engine", return_value=engine):
                info = _introspect_oracle(
                    host="h", port=1521, database="ORCL", username="qa", password="p",
                    schema="QA", connection_string="", table="R78_ORA",
                )
            connects = engine.connect.call_count
        else:
            info, _reflected, connects = _introspect([failure])
        assert connects == 1, (engine_side, failure)
        assert info["ok"] is False and not info.get("native_types_unavailable"), info
        assert info["error"] == f"RuntimeError: {failure}"
        message = _source_read_error(
            {"name": "QAR78-ORA", "type": "oracle"}, "R78_ORA", info["error"],
            types_unread=bool(info.get("native_types_unavailable")),
        )
        assert "retry the plan" not in message.lower()
        if "ORA-01017" in failure:
            assert "Oracle rejected the sign-in" in message
            assert "Update the username and password" in message


def test_the_plan_refusal_names_the_cause_and_the_retry() -> None:
    """The plan says why (types unread) and the remedy, not "list tables"."""
    from services.schema_introspect_enterprise import oracle_native_types_unavailable
    from src.ai.copilot.transfer_tools import _source_read_error

    detail = oracle_native_types_unavailable(
        RuntimeError("ORA-01013: user requested cancel of current operation"), "R78_ORA"
    )["error"]
    message = _source_read_error({"name": "QAR78-ORA", "type": "oracle"}, "R78_ORA", detail, types_unread=True)
    assert "could not be read natively" in message and "retry the plan" in message.lower()
    assert "list tables" not in message
    assert "Nothing was staged" in message


@pytest.mark.parametrize(("dest", "carrier"), [("mysql", "DOUBLE"), ("postgresql", "DOUBLE PRECISION")])
def test_native_binary_double_is_lossless_every_plan_and_narrowing_still_reviews(dest, carrier) -> None:
    """AC-2: the native verdict is stable; AC-4: a real narrowing is still flagged."""
    from services.mapping_pipeline import run_mapping_pipeline

    def plan(source_type: str, target_type: str | None) -> dict:
        out = run_mapping_pipeline(
            ["RATIO"], ["RATIO"] if target_type else [],
            source_schemas=[{"name": "RATIO", "inferred_type": source_type, "native_type": source_type}],
            target_schemas=[{"name": "RATIO", "inferred_type": target_type}] if target_type else None,
            use_llm=False, source_samples={"RATIO": ["0.5", "0.14285714285714285"]},
            destination_db_type=dest, source_db_type="oracle", sync_mode="full_refresh_overwrite",
            destination_table_exists=bool(target_type), source_types_authoritative=True,
        )
        return out["mappings"][0]

    verdicts = {
        (m.get("conversion_class"), bool(m.get("requires_review")))
        for m in (plan("BINARY_DOUBLE", carrier) for _ in range(5))
    }
    assert verdicts == {("lossless", False)}, verdicts
    narrowing = plan("NUMBER(12,4)", "DECIMAL(6,2)")
    assert narrowing.get("requires_review") is True, narrowing


def test_cross_owner_lookup_runs_on_oracle_11g() -> None:
    """11g has no FETCH FIRST (ORA-00933): that refusal is now a native-types refusal."""
    from services.schema_introspect_enterprise import _introspect_oracle

    seen: list[str] = []

    def execute(stmt, params=None):
        sql = " ".join(str(stmt).upper().split())
        seen.append(sql)
        if "FROM ALL_TAB_COL" in sql:
            return _Result(list(_CATALOG) if (params or {}).get("owner") == "OTHER" else [])
        if "FROM ALL_TABLES" in sql:
            if "FETCH FIRST" in sql:
                raise RuntimeError("ORA-00933: SQL command not properly ended")
            return _Result([("OTHER", "R78_ORA")])
        return _Result([])

    conn = MagicMock()
    conn.execute.side_effect = execute
    cm = MagicMock()
    cm.__enter__.return_value = conn
    cm.__exit__.return_value = False
    engine = MagicMock()
    engine.connect.return_value = cm
    with patch("connectors.generic_sql._engine", return_value=engine), patch(
        "services.sql_object_identity.resolve_object_identity",
        return_value=SimpleNamespace(exists=False, table="R78_ORA", schema=""),
    ):
        info = _introspect_oracle(
            host="h", port=1521, database="ORCL", username="qa", password="p",
            schema="QA", connection_string="", table="R78_ORA",
        )
    assert info["ok"] is True, info
    assert _types(info)["RATIO"] == "BINARY_DOUBLE"
    lookup = [q for q in seen if "UPPER(TABLE_NAME) = UPPER(:TABLE)" in q]
    assert lookup and all("ROWNUM <= 5" in q for q in lookup)


# --- Execute: a run never types an Oracle column from its values ---


_RUN_CFG = {"type": "oracle", "host": "h", "port": 1521, "database": "ORCL",
            "username": "qa", "password": "p", "schema": "QA"}
_RUN_RECORDS = [{"ID": 1, "RATIO": 0.14285714285714285}, {"ID": 2, "RATIO": 0.5}]


def _run_schema(failures: list[str], *, rich: bool = True):
    from src.transfer.adapters_introspect import (
        _introspect_table_schema,
        _introspect_table_schema_rich,
    )

    engine = _engine(failures)
    reflected: list[str] = []
    with patch("connectors.generic_sql._engine", return_value=engine), patch(
        "connectors.generic_sql.introspect_table_schema", _generic_reflection(reflected)
    ), patch(
        "services.sql_object_identity.resolve_object_identity",
        return_value=SimpleNamespace(exists=True, table="R78_ORA", schema="QA"),
    ):
        if rich:
            out = _introspect_table_schema_rich(
                "oracle", dict(_RUN_CFG), "R78_ORA", ["ID", "RATIO"], records=list(_RUN_RECORDS)
            )
        else:
            out = _introspect_table_schema(
                "oracle", dict(_RUN_CFG), "R78_ORA", ["ID", "RATIO"], records=list(_RUN_RECORDS)
            )
    return out, reflected, engine.state["connects"]


def test_execute_re_reads_then_types_natively() -> None:
    (types, _nulls, keys), reflected, connects = _run_schema(["ORA-03113: eof"])
    assert reflected == [] and connects == 2
    assert types["RATIO"] == "BINARY_DOUBLE" and not keys.get("probe_error")


def test_execute_refuses_rather_than_infer_from_sample_values() -> None:
    """Review of D440: Execute typed BINARY_DOUBLE as DECIMAL(17,17) from two values."""
    (types, _nulls, keys), reflected, connects = _run_schema(["ORA-03113: eof", "ORA-03113: eof"])
    assert reflected == [] and connects == 2
    assert types == {}, "no column is typed from sample values or reflection"
    assert keys["native_types_unavailable"] is True
    detail = keys["probe_error"]
    assert "could not be read natively" in detail and "ORA-03113" in detail
    assert "retry the plan" not in detail.lower(), "a run has no plan to retry"
    assert "run the transfer again" in detail and "scheduled run" in detail
    # True on a multi-stream run too, where earlier streams may have landed.
    assert "nothing was written" not in detail
    assert "no row of R78_ORA was written from this read" in detail


def test_execute_reader_refuses_the_run() -> None:
    """The reader's schema call raises, so the run stops before any write."""
    with pytest.raises(RuntimeError) as refused:
        _run_schema(["DPY-4024: call timeout of 45000 ms exceeded"] * 2, rich=False)
    text = str(refused.value)
    assert "DPY-4024" in text and "retry the plan" not in text.lower()


def test_execute_refuses_on_a_refused_sign_in_too() -> None:
    """A failed sign-in during the run's schema read is not value-inferred either."""
    (types, _nulls, keys), reflected, connects = _run_schema(
        ["ORA-01017: invalid username/password; logon denied"]
    )
    assert types == {} and reflected == [] and connects == 1
    assert "ORA-01017" in keys["probe_error"]


# --- live (CI Oracle job): the QA route, planned repeatedly and with a slow read ---


@pytest.fixture
def client(tmp_path, monkeypatch):
    from tests import r4_route_harness as h

    h.isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("DATAFLOW_SEED_DEMO", "false")
    monkeypatch.setenv("DATAFLOW_TRAINING", "off")
    from fastapi.testclient import TestClient

    from src.main import app

    with TestClient(app) as c:
        yield c


def _oracle_exec(cfg: dict, statements: list[str]) -> None:
    import oracledb

    conn = oracledb.connect(
        user=cfg["username"], password=cfg["password"],
        dsn=f"{cfg['host']}:{cfg['port']}/{cfg['database']}",
    )
    try:
        cur = conn.cursor()
        for stmt in statements:
            cur.execute(stmt)
        conn.commit()
    finally:
        conn.close()


def test_live_oracle_binary_double_plans_one_verdict_and_lands(client, monkeypatch):
    """Oracle -> PostgreSQL overwrite of RATIO BINARY_DOUBLE / TSTZ, as QA ran it."""
    import services.schema_introspect_enterprise as ent
    from services.connector_store import create_connector
    from tests import r4_route_harness as h
    from tests.test_d357_oracle_plan_type_matches_created_column import _oracle_cfg

    ora = _oracle_cfg()
    table = f"D440_{uuid.uuid4().hex[:8].upper()}"
    owner = str(ora["schema"]).upper()
    _oracle_exec(ora, [
        f'CREATE TABLE "{owner}"."{table}" (ID NUMBER(10) PRIMARY KEY, RATIO BINARY_DOUBLE, '
        "TSTZ TIMESTAMP(6) WITH TIME ZONE)",
        *[
            f'INSERT INTO "{owner}"."{table}" VALUES ({i}, {i}/7, '  # nosec B608
            f"TIMESTAMP '2026-01-0{1 + i % 8} 10:00:00.{i:06d} +02:00')"
            for i in range(1, 31)
        ],
    ])
    dest_table = table.lower()
    h.drop_table("postgresql", dest_table)
    try:
        src = create_connector({"name": f"d440-ora-{table}", "role": "source", "workspace_id": "", "ssl": False, **ora}).id
        dst = create_connector({"name": f"d440-pg-{table}", "role": "destination", "workspace_id": "", "ssl": False,
                                **h.dest_config("postgresql")}).id
        args = {"source_connector_id": src, "source_table": table, "dest_connector_id": dst,
                "dest_table": dest_table, "sync_mode": "full_refresh_overwrite"}

        def ratio_verdict() -> tuple:
            # The plan publishes each column's type verdict in
            # ``type_conversions`` (from_type, fidelity); its preview
            # ``mappings`` carry only source/target/confidence/transform.
            ok, plan = h.mcp_call(client, "plan_transfer", args)
            assert ok, plan
            ratio = next(
                (c for c in plan.get("type_conversions") or []
                 if str(c.get("source_column")).upper() == "RATIO"),
                None,
            )
            assert ratio is not None, plan.get("type_conversions")
            risky = {str(c.get("source_column")).upper() for c in plan.get("lossy_conversions") or []}
            return (str(ratio.get("from_type")).upper(), ratio.get("fidelity"),
                    ratio.get("confidence"), "RATIO" in risky, plan.get("safe_to_start"))

        first = ratio_verdict()
        # QA's bad plans read RATIO as generic FLOAT, conf 0.7, needing approval.
        assert first[0] == "BINARY_DOUBLE" and first[1] == "preserve" and first[3] is False, first

        # A slow / dropped first read: the native read is repeated, same verdict.
        real_once = ent._introspect_oracle_once
        faults = {"left": 1}

        def flaky(**kw):
            if kw.get("table") and faults["left"]:
                faults["left"] -= 1
                return ent.oracle_native_types_unavailable(
                    RuntimeError("ORA-03113: end-of-file on communication channel"), kw["table"]
                )
            return real_once(**kw)

        monkeypatch.setattr(ent, "_introspect_oracle_once", flaky)
        assert ratio_verdict() == first
        assert ratio_verdict() == first

        # Cancelled at the budget: an explicit retriable refusal, never a Risk Contract.
        def cancelled(**kw):
            if kw.get("table"):
                return ent.oracle_native_types_unavailable(
                    RuntimeError("ORA-01013: user requested cancel of current operation"), kw["table"]
                )
            return real_once(**kw)

        monkeypatch.setattr(ent, "_introspect_oracle_once", cancelled)
        ok, refused = h.mcp_call(client, "plan_transfer", args)
        text = str(refused)
        assert not ok, refused
        assert "could not be read natively" in text and "retry the plan" in text.lower(), refused
        assert "Risk Contract" not in text
        monkeypatch.setattr(ent, "_introspect_oracle_once", real_once)

        assert ratio_verdict() == first
        h.stage_and_run(client, "start_transfer", args)
        # The created column follows the source's case (D226): an Oracle RATIO
        # lands as "RATIO" unless a case mapping says otherwise.
        cols = {str(r[0]).lower(): str(r[0]) for r in h.query(
            "postgresql",
            f"SELECT column_name FROM information_schema.columns WHERE table_name = '{dest_table}'",  # nosec B608
        )}
        assert "ratio" in cols, cols
        got = h.query("postgresql", f'SELECT count(*), sum("{cols["ratio"]}") FROM "{dest_table}"')  # nosec B608
        assert got[0][0] == 30
        assert abs(float(got[0][1]) - sum(i / 7 for i in range(1, 31))) < 1e-9
    finally:
        h.drop_table("postgresql", dest_table)
        _oracle_exec(ora, [f'DROP TABLE "{owner}"."{table}" PURGE'])
