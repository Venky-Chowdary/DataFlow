"""D418 — a column declared omit is not mapped, reviewed or blocked on.

QA r57-r75: SQL Server → Kafka ``full_refresh_append`` with ``tstz`` declared
omit (and every mapping overridden) failed at 0 rows "1 mapping(s) require
review before Execute: tstz → tstz". Oracle TSTZ → Kafka the same: the
documented workaround (omit the column the destination cannot hold
losslessly) did not clear its own review.

The QA route on engines this job runs: PostgreSQL → Kafka (the in-memory
broker the engine's real reader/writer run against) with a ``TIMETZ`` column,
which Kafka cannot hold losslessly, declared omit through ``start_transfer``
→ confirm → job. Every message is read back from the topic.
"""

from __future__ import annotations

import json
import uuid

import pytest

from tests.test_upsert_infile_duplicate_start_transfer_e2e import (  # noqa: F401
    PG,
    _require_postgres,
    _wait_job,
    transfer_client,
)

pytestmark = pytest.mark.timeout(600)


@pytest.fixture
def broker(monkeypatch):
    import kafka.admin

    from tests.helpers.fake_kafka import FakeBroker

    fake = FakeBroker().install(monkeypatch)
    base = fake.classes()["KafkaAdminClient"]

    class _Admin(base):  # type: ignore[misc,valid-type]
        """The privilege probe lists topics to prove the cluster (create-on-produce)."""

        def list_topics(self):
            return sorted(fake.logs)

    # The destination privilege probe imports the admin client from its module.
    monkeypatch.setattr(kafka.admin, "KafkaAdminClient", _Admin)
    return fake


def _seed(table: str) -> None:
    pg = _require_postgres()
    try:
        with pg.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS public.{table}")
            cur.execute(
                f"CREATE TABLE public.{table} (id integer PRIMARY KEY, name text NOT NULL, "
                "ttz timetz, amount numeric(10,2))"
            )
            for i in range(1, 6):
                cur.execute(
                    f"INSERT INTO public.{table} VALUES (%s, %s, %s, %s)",
                    (i, f"row {i}", f"10:0{i}:00+02", f"{i}.25"),
                )
    finally:
        pg.close()


def _drop(table: str) -> None:
    pg = _require_postgres()
    try:
        with pg.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS public.{table}")
    finally:
        pg.close()


def _connectors(token: str) -> tuple[str, str]:
    from services.connector_store import create_connector

    src = create_connector({
        "name": f"d418-pg-{token}", "type": "postgresql", "role": "source",
        "host": PG["host"], "port": PG["port"], "database": PG["dbname"],
        "username": PG["user"], "password": PG["password"], "schema": "public", "ssl": False,
    })
    dst = create_connector({
        "name": f"d418-kafka-{token}", "type": "kafka", "role": "destination",
        "host": "127.0.0.1", "port": 9092, "database": "", "ssl": False,
    })
    return src.id, dst.id


def _mentions(payload: object, column: str) -> list[str]:
    """Every review, blocker or lossy entry in the plan that names ``column``."""
    found: list[str] = []
    plan = payload if isinstance(payload, dict) else {}
    for m in plan.get("mappings") or []:
        if isinstance(m, dict) and column in {m.get("source"), m.get("target")}:
            if m.get("requires_review") and not m.get("intentional_omit"):
                found.append(f"review: {m}")
    for row in plan.get("lossy_conversions") or []:
        if column in json.dumps(row, default=str):
            found.append(f"lossy: {row}")
    preflight = plan.get("preflight") or {}
    for b in preflight.get("blockers") or []:
        if column in json.dumps(b, default=str):
            found.append(f"blocker: {b}")
    return found


def test_omitted_lossy_column_is_not_reviewed_and_never_reaches_the_topic(
    transfer_client, broker
) -> None:
    from src.ai.copilot.transfer_tools import start_transfer

    token = uuid.uuid4().hex[:8]
    table = f"d418_src_{token}"
    topic = f"d418_topic_{token}"
    _seed(table)
    try:
        source_id, dest_id = _connectors(token)
        staged = start_transfer(
            source_connector_id=source_id,
            source_table=f"public.{table}",
            dest_connector_id=dest_id,
            dest_table=topic,
            sync_mode="full_refresh_append",
            column_transforms={"ttz": "omit"},
            validation_mode="strict",
        )
        assert staged.success, staged.error
        assert not _mentions(staged.output, "ttz"), _mentions(staged.output, "ttz")
        confirmed = transfer_client.post(
            "/api/v1/copilot/confirm",
            json={"ack_id": staged.output["ack_id"], "reason": "d418"},
        )
        assert confirmed.status_code == 200, confirmed.text
        job = _wait_job(str(confirmed.json().get("job_id") or ""))
        assert str(job.get("status") or "") == "completed", {
            "status": job.get("status"), "error": job.get("error") or job.get("message"),
        }
        messages = [
            json.loads(m.value.decode("utf-8"))
            for part in broker.logs.get(topic) or []
            for m in part
        ]
        assert len(messages) == 5, messages
        by_id = {int(m["id"]): m for m in messages}
        assert sorted(by_id) == [1, 2, 3, 4, 5]
        for i, m in by_id.items():
            assert "ttz" not in m, m
            assert m["name"] == f"row {i}"
            assert str(m["amount"]) == f"{i}.25"
    finally:
        _drop(table)


def test_the_same_column_not_omitted_still_needs_its_review(transfer_client, broker) -> None:
    """The omit is what clears it: a lossy TIMETZ → Kafka mapping is still reviewed."""
    from src.ai.copilot.transfer_tools import start_transfer

    token = uuid.uuid4().hex[:8]
    table = f"d418_src_{token}"
    _seed(table)
    try:
        source_id, dest_id = _connectors(token)
        staged = start_transfer(
            source_connector_id=source_id,
            source_table=f"public.{table}",
            dest_connector_id=dest_id,
            dest_table=f"d418_topic_{token}",
            sync_mode="full_refresh_append",
            validation_mode="strict",
        )
        assert not staged.success
        assert "ttz" in str(staged.error), staged.error
    finally:
        _drop(table)


def test_a_signed_override_clears_the_lossy_review_and_the_column_lands(
    transfer_client, broker
) -> None:
    """AC-3: the documented override (a signed Risk Contract) clears its own review."""
    from src.ai.copilot.transfer_tools import start_transfer

    token = uuid.uuid4().hex[:8]
    table = f"d418_src_{token}"
    topic = f"d418_topic_{token}"
    _seed(table)
    try:
        source_id, dest_id = _connectors(token)
        staged = start_transfer(
            source_connector_id=source_id,
            source_table=f"public.{table}",
            dest_connector_id=dest_id,
            dest_table=topic,
            sync_mode="full_refresh_append",
            validation_mode="strict",
            risk_acceptance={
                "approved_by": "operator@example.com",
                "reason": "TIMETZ lands as its text form",
                "execution_policy": "QUARANTINE_ROW",
            },
        )
        assert staged.success, staged.error
        confirmed = transfer_client.post(
            "/api/v1/copilot/confirm",
            json={"ack_id": staged.output["ack_id"], "reason": "d418-override"},
        )
        assert confirmed.status_code == 200, confirmed.text
        job = _wait_job(str(confirmed.json().get("job_id") or ""))
        assert str(job.get("status") or "").startswith("completed"), {
            "status": job.get("status"), "error": job.get("error") or job.get("message"),
        }
        messages = [
            json.loads(m.value.decode("utf-8"))
            for part in broker.logs.get(topic) or []
            for m in part
        ]
        assert sorted(int(m["id"]) for m in messages) == [1, 2, 3, 4, 5]
        assert all(m.get("ttz") for m in messages), messages
    finally:
        _drop(table)


def test_omit_on_the_key_column_is_refused_by_name(transfer_client, broker) -> None:
    from src.ai.copilot.transfer_tools import start_transfer

    token = uuid.uuid4().hex[:8]
    table = f"d418_src_{token}"
    _seed(table)
    try:
        source_id, dest_id = _connectors(token)
        staged = start_transfer(
            source_connector_id=source_id,
            source_table=f"public.{table}",
            dest_connector_id=dest_id,
            dest_table=f"d418_topic_{token}",
            sync_mode="full_refresh_append",
            primary_key="id",
            column_transforms={"id": "omit", "ttz": "omit"},
            validation_mode="strict",
        )
        assert not staged.success
        assert "id is declared omit" in str(staged.error), staged.error
        # Execute asks the same function before any write (R8).
        from services.plan_execute_blockers import execute_plan_refusal
        from src.transfer.models import EndpointConfig, TransferRequest

        refusal = execute_plan_refusal(
            TransferRequest(
                source=EndpointConfig(kind="database", format="postgresql", table=table),
                destination=EndpointConfig(kind="database", format="kafka", table="t"),
                sync_mode="full_refresh_append",
                mappings=[{"source": "id", "target": "id", "transform": "omit"},
                          {"source": "name", "target": "name"}],
                stream_contracts=[{"name": table, "primary_key": "id", "selected": True}],
            )
        )
        assert getattr(refusal, "gate_id", "") == "g_omitted_key", refusal
    finally:
        _drop(table)


@pytest.mark.parametrize("omit", [{"transform": "omit"}, {"transform": "drop"}, {"intentional_omit": True}])
def test_every_review_owner_reads_an_omit_the_same_way(omit) -> None:
    """Execute's review gate and the proof bundle's contract list skip an omit, as G4 does."""
    from services.mapping_pipeline import assert_mappings_executable
    from services.migration_risk_contract import lossy_mappings_missing_risk_contracts

    tstz = {
        "source": "tstz", "target": "tstz", "source_type": "DATETIMEOFFSET(7)",
        "target_type": "timestamptz", "fidelity": "lossy_cast", "requires_review": True,
        "confidence": 0.7, **omit,
    }
    kept = {"source": "id", "target": "id", "source_type": "INT", "target_type": "integer",
            "confidence": 0.95}
    assert lossy_mappings_missing_risk_contracts([tstz, kept]) == []
    assert_mappings_executable([tstz, kept])


# ---------------------------------------------------------------- g_omitted_key rules

def _request(mappings, contracts, *, sync_mode="full_refresh_append", dest="kafka"):
    from src.transfer.models import EndpointConfig, TransferRequest

    return TransferRequest(
        source=EndpointConfig(kind="database", format="postgresql", table="orders"),
        destination=EndpointConfig(
            kind="file_export" if dest in {"csv", "parquet"} else "database", format=dest, table="t"
        ),
        sync_mode=sync_mode,
        mappings=list(mappings),
        stream_contracts=list(contracts),
    )


def test_each_stream_is_judged_on_its_own_contract_by_plan_and_execute() -> None:
    """Stream A (keyed on order_id) omits id; stream B is keyed on id and writes it."""
    from services.plan_execute_blockers import execute_plan_refusal, omitted_key_gate

    contracts = [
        {"name": "orders", "primary_key": "order_id", "selected": True,
         "mappings": [{"source": "order_id", "target": "order_id"},
                      {"source": "id", "target": "id", "transform": "omit"}]},
        {"name": "customers", "primary_key": "id", "selected": True,
         "mappings": [{"source": "id", "target": "id"}, {"source": "name", "target": "name"}]},
    ]
    assert omitted_key_gate([], contracts, "full_refresh_append", "kafka") is None
    assert execute_plan_refusal(_request([], contracts)) == ""
    # The same omit on the stream that keys on it is refused by both.
    contracts[1]["mappings"][0]["transform"] = "omit"
    gate = omitted_key_gate([], contracts, "full_refresh_append", "kafka")
    assert gate is not None and gate["details"]["columns"] == ["id"]
    assert getattr(execute_plan_refusal(_request([], contracts)), "gate_id", "") == "g_omitted_key"


def test_a_cursor_a_full_refresh_never_reads_may_be_omitted() -> None:
    from services.plan_execute_blockers import omitted_key_columns

    rows = [{"source": "id", "target": "id"}, {"source": "updated_at", "target": "updated_at",
                                              "transform": "omit"}]
    contract = {"name": "t", "cursor_field": "updated_at", "selected": True}
    assert omitted_key_columns(rows, [contract], "full_refresh_overwrite") == []
    assert omitted_key_columns(rows, [contract], "incremental_append") == ["updated_at"]


@pytest.mark.parametrize("where", ["request", "contract"])
def test_an_scd2_stream_omitting_its_cursor_is_refused_by_plan_and_execute(where) -> None:
    """scd2 reads from a watermark (sync_cursor.INCREMENTAL_MODES): its cursor is protected."""
    from services.plan_execute_blockers import execute_plan_refusal, omitted_key_gate

    rows = [{"source": "id", "target": "id"},
            {"source": "updated_at", "target": "updated_at", "transform": "omit"}]
    contract = {"name": "t", "primary_key": "id", "cursor_field": "updated_at", "selected": True}
    request_mode = "scd2"
    if where == "contract":
        contract["sync_mode"], request_mode = "scd2", "full_refresh_append"
    gate = omitted_key_gate(rows, [contract], request_mode, "postgresql")
    assert gate is not None and gate["details"]["columns"] == ["updated_at"], gate
    refusal = execute_plan_refusal(_request(rows, [contract], sync_mode=request_mode,
                                            dest="postgresql"))
    assert getattr(refusal, "gate_id", "") == "g_omitted_key"
    assert str(refusal) == gate["message"]


def test_a_composite_key_cursor_or_dedupe_key_is_split() -> None:
    from services.plan_execute_blockers import omitted_key_columns

    rows = [{"source": c, "target": c, **({"transform": "omit"} if c in {"b", "d", "f"} else {})}
            for c in "abcdef"]
    contract = {"name": "t", "primary_key": "a,b", "dedupe_key": "c, d",
                "cursor_field": "e,f", "selected": True}
    assert omitted_key_columns(rows, [contract], "incremental_append") == ["b", "d", "f"]


@pytest.mark.parametrize(("dest", "label"), [("kafka", "Kafka"), ("sqlserver", "SQL Server"),
                                             ("postgresql", "PostgreSQL"),
                                             ("csv", "the CSV file gets rows"),
                                             ("parquet", "the Parquet file gets rows")])
def test_the_refusal_names_the_actual_destination(dest, label) -> None:
    from services.plan_execute_blockers import execute_plan_refusal, omitted_key_refusal

    rows = [{"source": "id", "target": "id", "transform": "omit"}, {"source": "n", "target": "n"}]
    contract = [{"name": "t", "primary_key": "id", "selected": True}]
    text = omitted_key_refusal(rows, contract, "incremental_upsert", dest)
    assert label in text and (dest == "kafka" or "Kafka" not in text), text
    assert str(execute_plan_refusal(_request(rows, contract, sync_mode="incremental_upsert",
                                             dest=dest))) == text
