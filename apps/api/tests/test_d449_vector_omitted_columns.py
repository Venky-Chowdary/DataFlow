"""D449: excluded source values must not enter vector metadata or content."""

import json
import sqlite3
import uuid

import pytest

from connectors.qdrant_writer import build_qdrant_points
from connectors.writer_common import prepare_records_for_vector_write
from services.vectorization import vectorize_records


@pytest.mark.parametrize("dest", ["qdrant", "pgvector", "weaviate", "pinecone", "milvus"])
@pytest.mark.parametrize("keep_null", [False, True])
def test_omitted_source_is_absent_from_vector_records_and_points(dest, keep_null):
    mappings = [
        {"source": "id", "target": "id"},
        {"source": "title", "target": "title"},
        {"source": "long_txt", "target": "long_txt", "transform": "omit"},
    ]
    records, rejected, error = prepare_records_for_vector_write(
        headers=["id", "title", "LONG_TXT"],
        data_rows=[["1", "safe", "private text that must not be embedded"]],
        mappings=mappings,
        column_types={"id": "text", "title": "text", "LONG_TXT": "text"},
        dest_kind=dest,
        keep_null=keep_null,
    )
    assert error is None
    assert not rejected
    assert records == [{"id": "1", "title": "safe"}]

    vector_rows = vectorize_records(records, model="hash/8", chunk_size=16, chunk_overlap=0)
    points, rejected = build_qdrant_points(vector_rows, dimension=8)
    assert points and not rejected
    serialized = json.dumps(points)
    assert "private text" not in serialized
    assert "LONG_TXT" not in serialized


def test_all_omitted_mappings_do_not_fall_back_to_raw_headers():
    records, _rejected, error = prepare_records_for_vector_write(
        headers=["secret"],
        data_rows=[["private"]],
        mappings=[{"source": "secret", "transform": "omit"}],
        dest_kind="qdrant",
    )
    assert records == []
    assert error


@pytest.mark.parametrize("flag", ["intentional_omit", "intentionalOmit"])
def test_plain_copy_refuses_flagged_omissions(flag):
    from services.copy_pg_mysql import mapping_is_plain_carry

    plain, reason = mapping_is_plain_carry([
        {"source": "id", "target": "id"},
        {"source": "long_txt", "target": "long_txt", flag: True},
    ])
    assert not plain
    assert "omit" in reason.lower()


def test_cdc_headers_accept_an_omission_without_a_target():
    from src.transfer.cdc_transfer import _source_headers

    headers, targets = _source_headers(
        ["id", "long_txt"],
        [
            {"source": "id", "target": "id"},
            {"source": "long_txt", "target": None, "transform": "omit"},
        ],
    )
    assert headers == ["id", "long_txt"]
    assert targets == ["id"]


@pytest.mark.parametrize(
    "headers,mappings",
    [
        (["id", "profile"], [
            {"source": "id", "target": "id"},
            {"source": "profile.secret", "transform": "omit"},
        ]),
        (["id", "secret"], [
            {"source": "id", "target": "secret"},
            {"source": "secret", "transform": "omit"},
        ]),
        (["id", "secret"], [
            {"source": "id", "target": "id"},
            {"source": "secret", "target": "other"},
            {"source": "secret", "transform": "omit"},
        ]),
        (["id", "profile.secret"], [
            {"source": "id", "target": "id"},
            {"source": "profile.secret", "target": "other"},
            {"source": "profile", "transform": "omit"},
        ]),
    ],
)
def test_unsafe_omission_conflicts_are_refused(headers, mappings):
    records, _, error = prepare_records_for_vector_write(
        headers=headers,
        data_rows=[["1", "private"]],
        mappings=mappings,
        dest_kind="qdrant",
    )
    assert not records
    assert error


def test_omitting_a_document_column_removes_flattened_children():
    records, _, error = prepare_records_for_vector_write(
        headers=["id", "profile.secret", "profile.name"],
        data_rows=[["1", "private", "private too"]],
        mappings=[
            {"source": "id", "target": "id"},
            {"source": "profile", "transform": "omit"},
        ],
        dest_kind="qdrant",
    )
    assert error is None
    assert records == [{"id": "1"}]


def test_qdrant_upsert_replaces_existing_payload_when_omission_changes(monkeypatch, tmp_path):
    from connectors import qdrant_writer
    from tests.test_d285_vector_overwrite_all_or_nothing import QD, VecQdrant, _seed_qdrant

    qdrant = VecQdrant()
    _seed_qdrant(monkeypatch, tmp_path, qdrant)
    options = dict(
        host="127.0.0.1", port=6333, database="", username="", password="",
        schema="", connection_string="", ssl=False, table_name=QD,
        headers=["id", "title", "long_txt"],
        data_rows=[["new-id", "safe", "private text"]],
        column_types={}, destination_pk_columns=["id"],
        embedding_model="hash/32", create_table=False, skip_chunking=True,
    )
    mappings = [{"source": name, "target": name} for name in options["headers"]]
    first = qdrant_writer.write_mapped_rows(mappings=mappings, **options)
    assert first.ok, first.error
    first_points = [p for p in qdrant.points[QD].values() if p["payload"]["source_id"] == "new-id"]
    assert first_points and "private text" in json.dumps(first_points)

    mappings[-1] = {"source": "long_txt", "transform": "omit"}
    second = qdrant_writer.write_mapped_rows(mappings=mappings, **options)
    assert second.ok, second.error
    updated = [p for p in qdrant.points[QD].values() if p["payload"]["source_id"] == "new-id"]
    assert updated
    assert "private text" not in json.dumps(updated)
    assert all("long_txt" not in point["payload"] for point in updated)


def test_sqlite_to_qdrant_engine_does_not_store_omitted_column(monkeypatch, tmp_path):
    from connectors import qdrant_writer
    import src.transfer.engine as engine_mod
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import EndpointConfig, TransferRequest
    from tests.test_d285_vector_overwrite_all_or_nothing import QD, VecQdrant
    from tests.test_property2_golden_path_never_blocked import _FakeMongo

    class FakeMongo(_FakeMongo):
        def update_job_fields(self, *args, **kwargs):
            return None

    src = tmp_path / "source.sqlite"
    with sqlite3.connect(src) as conn:
        conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, title TEXT, long_txt TEXT)")
        conn.execute("INSERT INTO items VALUES (1, 'safe', 'private text')")
    qdrant = VecQdrant()
    monkeypatch.setenv("DATAFLOW_EGRESS_ALLOWLIST", "127.0.0.0/8,::1/128")
    monkeypatch.setattr(engine_mod, "get_mongodb_service", lambda: FakeMongo())
    monkeypatch.setattr(qdrant_writer, "_requests_session", lambda: qdrant)
    original_write = qdrant_writer.write_mapped_rows
    observed_mappings = []

    def observe_write(**kwargs):
        observed_mappings.extend(kwargs["mappings"])
        return original_write(**kwargs)

    monkeypatch.setattr(qdrant_writer, "write_mapped_rows", observe_write)
    request = TransferRequest(
        source=EndpointConfig(kind="database", format="sqlite", database=str(src), table="items"),
        destination=EndpointConfig(
            kind="database", format="qdrant", host="127.0.0.1", port=6333,
            table=QD, extra={"embedding_model": "hash/32"},
        ),
        mappings=[
            {"source": "id", "target": "id"},
            {"source": "title", "target": "title"},
            {"source": "long_txt", "transform": "omit"},
        ],
        sync_mode="full_refresh_overwrite",
        validation_mode="strict",
        skip_preflight=True,
    )
    result = UniversalTransferEngine().execute_tracked(request, "job" + uuid.uuid4().hex[:8])
    assert result.success, result.error
    assert any(mapping.get("transform") == "omit" for mapping in observed_mappings), observed_mappings
    assert qdrant.points[QD]
    assert "private text" not in json.dumps(qdrant.points[QD])
    assert all("long_txt" not in point["payload"] for point in qdrant.points[QD].values())


def test_csv_to_qdrant_engine_does_not_store_omitted_column(monkeypatch):
    from connectors import qdrant_writer
    import src.transfer.engine as engine_mod
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import EndpointConfig, TransferRequest
    from tests.test_d285_vector_overwrite_all_or_nothing import QD, VecQdrant
    from tests.test_property2_golden_path_never_blocked import _FakeMongo

    class FakeMongo(_FakeMongo):
        def update_job_fields(self, *args, **kwargs):
            return None

    qdrant = VecQdrant()
    monkeypatch.setenv("DATAFLOW_EGRESS_ALLOWLIST", "127.0.0.0/8,::1/128")
    monkeypatch.setattr(engine_mod, "get_mongodb_service", lambda: FakeMongo())
    monkeypatch.setattr(qdrant_writer, "_requests_session", lambda: qdrant)
    request = TransferRequest(
        source=EndpointConfig(kind="file", format="csv"),
        destination=EndpointConfig(
            kind="database", format="qdrant", host="127.0.0.1", port=6333,
            table=QD, extra={"embedding_model": "hash/32"},
        ),
        source_filename="items.csv",
        source_content=b"id,title,long_txt\n1,safe,private text\n",
        mappings=[
            {"source": "id", "target": "id"},
            {"source": "title", "target": "title"},
            {"source": "long_txt", "transform": "omit"},
        ],
        sync_mode="full_refresh_overwrite",
        validation_mode="strict",
        skip_preflight=True,
    )
    result = UniversalTransferEngine().execute_tracked(request, "job" + uuid.uuid4().hex[:8])
    assert result.success, result.error
    assert qdrant.points[QD]
    assert "private text" not in json.dumps(qdrant.points[QD])
    assert all("long_txt" not in point["payload"] for point in qdrant.points[QD].values())
