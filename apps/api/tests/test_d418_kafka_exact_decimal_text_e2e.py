"""D418 (widened family): a CSV ``ratio`` into Kafka needs no review it cannot use.

QA R73-R81: S3 / SFTP CSV -> Kafka ``full_refresh_append`` failed at 0 rows
"1 mapping(s) require review before Execute: ratio -> ratio"; with
user_override the same routes landed 30/30 exact, so the review was spurious.

The CSV column holds doubles spelled in full (``0.14285714285714285``), which
the file profiler types ``DECIMAL(18,17)`` and flags as binary-float output.
Kafka's create-new carrier for it is ``decimal``, which the writer puts on the
JSON wire as the cell's exact text (D203) — but the IEEE chip only knew
fixed-point columns and Mongo/DynamoDB natives as exact, so it held the
mapping (run 1). The reader then samples that text field back as ``VARCHAR``,
and DECIMAL -> VARCHAR was graded a fixed-point collapse at low confidence,
so the append into the topic run 1 wrote was held again (run 2).

Route: an uploaded CSV through MCP ``start_dataset_transfer`` -> confirm ->
job into Kafka (the in-memory broker the engine's real writer produces to),
twice; every message is read back. A real narrowing (DECIMAL into a topic
field of JSON numbers) is still reviewed.
"""

from __future__ import annotations

import csv
import json
import uuid

import pytest

from tests import r4_route_harness as h

pytestmark = pytest.mark.timeout(300)

_ROWS = [["id", "ratio"], *[[str(i), repr(i / 7)] for i in range(1, 31)]]


@pytest.fixture
def broker(monkeypatch):
    import kafka.admin

    from tests.helpers.fake_kafka import FakeBroker

    fake = FakeBroker().install(monkeypatch)
    base = fake.classes()["KafkaAdminClient"]

    class _Admin(base):  # type: ignore[misc,valid-type]
        def list_topics(self):
            return sorted(fake.logs)

    monkeypatch.setattr(kafka.admin, "KafkaAdminClient", _Admin)
    return fake


@pytest.fixture
def client(tmp_path, monkeypatch, broker):
    h.isolate(tmp_path, monkeypatch)
    uploads = tmp_path / "uploads"
    uploads.mkdir()
    h.use_upload_dir(monkeypatch, uploads)
    from fastapi.testclient import TestClient

    from src.main import app

    with TestClient(app) as c:
        yield c, uploads


def _messages(broker, topic: str) -> list[dict]:
    return [
        json.loads(m.value.decode("utf-8"))
        for part in broker.logs.get(topic) or []
        for m in part
    ]


def _ratio_reviews(staged: object) -> list[dict]:
    plan = staged if isinstance(staged, dict) else {}
    plan = plan.get("plan") or plan
    return [
        m for m in plan.get("mappings") or []
        if isinstance(m, dict) and m.get("source") == "ratio" and m.get("requires_review")
    ]


def test_csv_ratio_into_kafka_runs_twice_without_review_and_exact(client, broker) -> None:
    from services.connector_store import create_connector

    c, uploads = client
    token = uuid.uuid4().hex[:8]
    dataset, topic = f"r81_ratio_{token}", f"d418_ratio_{token}"
    with open(uploads / f"{dataset}.csv", "w", newline="", encoding="utf-8") as f:
        csv.writer(f).writerows(_ROWS)
    dst = create_connector({
        "name": f"d418-kafka-{token}", "type": "kafka", "role": "destination",
        "host": "127.0.0.1", "port": 9092, "database": "", "ssl": False, "workspace_id": "",
    })
    args = {"dataset_name": dataset, "dest_connector_id": dst.id, "dest_table": topic,
            "sync_mode": "full_refresh_append"}
    want = {int(r[0]): r[1] for r in _ROWS[1:]}
    for run in (1, 2):
        ok, staged = h.mcp_call(c, "start_dataset_transfer", args)
        assert ok, {"run": run, "error": staged}
        assert not _ratio_reviews(staged), (run, _ratio_reviews(staged))
        assert not h.blockers_of(staged), (run, h.blockers_of(staged))
        h.confirm(c, staged["ack_id"], reason=f"d418-{run}")
        messages = _messages(broker, topic)
        assert len(messages) == 30 * run, (run, len(messages))
        # Every message carries the cell's exact text: nothing rounded.
        for m in messages:
            assert m["ratio"] == want[int(m["id"])], m


def test_decimal_into_a_topic_of_json_numbers_is_still_reviewed() -> None:
    """Fail-closed: DECIMAL -> a Kafka field holding doubles still needs review."""
    from services.mapping_pipeline import run_mapping_pipeline

    out = run_mapping_pipeline(
        ["ratio"], ["ratio"],
        source_schemas=[{"name": "ratio", "inferred_type": "DECIMAL(18,17)"}],
        target_schemas=[{"name": "ratio", "inferred_type": "DOUBLE"}],
        use_llm=False, source_samples={"ratio": [r[1] for r in _ROWS[1:]]},
        destination_db_type="kafka", file_format="csv",
        sync_mode="full_refresh_append", destination_table_exists=True,
    )
    assert out["mappings"][0].get("requires_review") is True


def test_engines_with_a_fixed_point_column_keep_the_text_collapse() -> None:
    """Only a wire whose decimal *is* text is exempt; PostgreSQL TEXT is not."""
    from services.type_coercion import is_lossy_coercion

    assert not is_lossy_coercion("DECIMAL(18,17)", "VARCHAR", dest_db="kafka", dest_table_exists=True)
    for db in ("postgresql", "mysql", "sqlserver", "oracle"):
        assert is_lossy_coercion("DECIMAL(18,17)", "VARCHAR(100)", dest_db=db, dest_table_exists=True), db


def test_every_kafka_family_spelling_is_the_exact_text_wire() -> None:
    """Delta review: confluent / redpanda / msk normalise to themselves, not kafka."""
    from services.copy_kafka_common import _KAFKA_FAMILY
    from services.numeric_fit import _EXACT_TEXT_DECIMAL_WIRES
    from services.type_system import _normalize_dest_db

    assert {_normalize_dest_db(n) for n in _KAFKA_FAMILY} <= _EXACT_TEXT_DECIMAL_WIRES


@pytest.mark.parametrize("db", ["confluent", "redpanda", "msk"])
def test_kafka_family_existing_text_field_takes_the_decimal_without_review(db) -> None:
    from services.mapping_pipeline import run_mapping_pipeline

    out = run_mapping_pipeline(
        ["amount"], ["amount"],
        source_schemas=[{"name": "amount", "inferred_type": "DECIMAL(12,2)"}],
        target_schemas=[{"name": "amount", "inferred_type": "VARCHAR"}],
        use_llm=False, source_samples={"amount": ["1.10", "22.05"]},
        destination_db_type=db, sync_mode="full_refresh_append", destination_table_exists=True,
    )
    assert not out["mappings"][0].get("requires_review"), out["mappings"][0]
