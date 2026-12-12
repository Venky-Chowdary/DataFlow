"""D461: check the comparator separately from the live Elasticsearch route."""

from decimal import Decimal

import pytest

from services.reconciliation import sample_compare_rows
from tests._r4_temporal_harness import fake_es  # noqa: F401


@pytest.mark.parametrize(
    "source,target",
    [
        ("-1.5e-10", "-0.00000000015"),
        ("1e-300", "1.000e-300"),
        ("1e300", "+1.000e300"),
        ("-0", "0.0"),
        ("+1.5000", "1.5"),
    ],
)
def test_numeric_readback_accepts_equivalent_notation(source, target):
    result = sample_compare_rows(
        [{"ratio": source}],
        [{"ratio": target}],
        [{"source": "ratio", "target": "ratio", "target_type": "DOUBLE"}],
        dest_db_type="elasticsearch",
        dest_types={"ratio": "DOUBLE"},
        rows_are_paired=True,
    )
    assert result["passed"]
    assert result["compared"] == 1


@pytest.mark.parametrize(
    "carrier,source,target",
    [
        ("DOUBLE", "-1.5e-10", "-0.00000000016"),
        ("DOUBLE", "1.0000000000000001", "1.0000000000000002"),
        ("keyword", "-1.5e-10", "-0.00000000015"),
        ("keyword", "001", "1"),
    ],
)
def test_numeric_readback_does_not_hide_changed_values_or_text(carrier, source, target):
    result = sample_compare_rows(
        [{"ratio": source}],
        [{"ratio": target}],
        [{"source": "ratio", "target": "ratio", "target_type": carrier}],
        dest_db_type="elasticsearch",
        dest_types={"ratio": carrier},
        rows_are_paired=True,
    )
    assert not result["passed"]
    assert result["compared"] == 1
    assert result["mismatches"][0]["target"] == "ratio"


@pytest.mark.parametrize("explicit_type", [False, True])
@pytest.mark.parametrize(
    "scenario,batch_size",
    [("normal", 1), ("normal", 50), ("corrupt", 1), ("corrupt", 50), ("changed_type", 1)],
)
def test_csv_first_and_repeat_upsert_with_scientific_notation(
    fake_es, monkeypatch, explicit_type, scenario, batch_size
):
    import uuid

    import src.transfer.engine as engine_mod
    import src.transfer.file_stream as file_stream
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import EndpointConfig, TransferRequest
    from tests.test_property2_golden_path_never_blocked import _FakeMongo

    fake_mongo = _FakeMongo()
    monkeypatch.setattr(engine_mod, "get_mongodb_service", lambda: fake_mongo)
    monkeypatch.setattr(file_stream, "file_dest_batch_size", lambda *args, **kwargs: batch_size)
    if scenario == "corrupt":
        import elasticsearch.helpers
        from tests._r4_temporal_harness import fake_bulk

        def altered_bulk(client, actions, **kwargs):
            written, errors = fake_bulk(client, actions, **kwargs)
            fake_es["d461-ratios"]["docs"]["1"]["ratio"] = "-0.00000000016"
            return written, errors

        monkeypatch.setattr(elasticsearch.helpers, "bulk", altered_bulk)
    if scenario == "changed_type":
        original_write = file_stream._write_batch

        def changed_carrier(*args, **kwargs):
            written, checksum, summary = original_write(*args, **kwargs)
            if kwargs["chunk_idx"] > 1:
                summary["writer_dest_types"]["ratio"] = "keyword"
            return written, checksum, summary

        monkeypatch.setattr(file_stream, "_write_batch", changed_carrier)
    request = TransferRequest(
        source=EndpointConfig(kind="file", format="csv"),
        source_filename="ratios.csv",
        source_content=b"id,ratio\n1,-1.5e-10\n2,0.5\n",
        destination=EndpointConfig(
            kind="database", format="elasticsearch", host="127.0.0.1",
            port=9200, table="d461-ratios",
        ),
        mappings=[
            {"source": "id", "target": "id", "target_type": "INTEGER"},
            {"source": "ratio", "target": "ratio", "target_type": "DOUBLE"},
        ] if explicit_type else [],
        sync_mode="upsert",
        stream_contracts=[{
            "name": "ratios", "sync_mode": "upsert",
            "primary_key": "id", "selected": True,
        }],
        skip_preflight=True,
    )
    for _ in range(2):
        result = UniversalTransferEngine().execute_tracked(request, uuid.uuid4().hex[:24])
        if scenario == "corrupt":
            assert not result.success
            assert "ratio" in str(result.error)
            assert "verification failed" in str(result.error).lower()
            return
        if scenario == "changed_type":
            assert not result.success
            assert "types changed between file batches" in str(result.error)
            return
        assert result.success, result.error
        assert result.reconciliation.get("passed") is True
        assert result.reconciliation.get("checksum_match") is True
        assert result.reconciliation["sample_compare"]["compared"] >= 2
        assert len(fake_es["d461-ratios"]["docs"]) == 2
        values = {Decimal(str(doc["ratio"])) for doc in fake_es["d461-ratios"]["docs"].values()}
        assert values == {Decimal("-1.5e-10"), Decimal("0.5")}


@pytest.mark.parametrize("corrupt", [False, True])
def test_keyword_readback_keeps_leading_zeroes(fake_es, monkeypatch, corrupt):
    import uuid

    import src.transfer.engine as engine_mod
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import EndpointConfig, TransferRequest
    from tests.test_property2_golden_path_never_blocked import _FakeMongo

    monkeypatch.setattr(engine_mod, "get_mongodb_service", lambda: _FakeMongo())
    if corrupt:
        import elasticsearch.helpers
        from tests._r4_temporal_harness import fake_bulk

        def altered_bulk(client, actions, **kwargs):
            written, errors = fake_bulk(client, actions, **kwargs)
            fake_es["d461-text"]["docs"]["1"]["code"] = "1"
            return written, errors

        monkeypatch.setattr(elasticsearch.helpers, "bulk", altered_bulk)
    request = TransferRequest(
        source=EndpointConfig(kind="file", format="csv"),
        source_filename="codes.csv",
        source_content=b"id,code\n1,001\n",
        destination=EndpointConfig(
            kind="database", format="elasticsearch", host="127.0.0.1",
            port=9200, table="d461-text",
        ),
        mappings=[
            {"source": "id", "target": "id", "target_type": "INTEGER"},
            {"source": "code", "target": "code", "source_type": "TEXT", "target_type": "keyword"},
        ],
        sync_mode="upsert",
        stream_contracts=[{
            "name": "codes", "sync_mode": "upsert",
            "primary_key": "id", "selected": True,
        }],
        skip_preflight=True,
    )
    result = UniversalTransferEngine().execute_tracked(request, uuid.uuid4().hex[:24])
    if corrupt:
        assert not result.success
        assert "verification failed" in str(result.error).lower()
        assert "code" in str(result.error)
    else:
        assert result.success, result.error
        assert fake_es["d461-text"]["docs"]["1"]["code"] == "001"


@pytest.mark.parametrize(
    "property_def,source_type,source_value,corrupt_value",
    [
        ({"type": "keyword"}, "TEXT", "001", "1"),
        (
            {"type": "keyword", "meta": {"df_carrier": "DECIMAL(30,11)"}},
            "DECIMAL(30,11)", "-1.5e-10", "-0.00000000016",
        ),
        (
            {
                "type": "scaled_float", "scaling_factor": 100000000000,
                "meta": {"df_carrier": "DECIMAL(11,11)"},
            },
            "DECIMAL(11,11)", "-1.5e-10", "-0.00000000016",
        ),
    ],
)
@pytest.mark.parametrize("corrupt", [False, True])
def test_existing_index_uses_its_physical_carrier(
    fake_es, monkeypatch, property_def, source_type, source_value, corrupt_value, corrupt
):
    import uuid

    import src.transfer.engine as engine_mod
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import EndpointConfig, TransferRequest
    from tests.test_property2_golden_path_never_blocked import _FakeMongo

    monkeypatch.setattr(engine_mod, "get_mongodb_service", lambda: _FakeMongo())
    fake_es["d461-existing"] = {
        "props": {"id": {"type": "long"}, "value": property_def},
        "docs": {},
    }
    if corrupt:
        import elasticsearch.helpers
        from tests._r4_temporal_harness import fake_bulk

        def altered_bulk(client, actions, **kwargs):
            written, errors = fake_bulk(client, actions, **kwargs)
            fake_es["d461-existing"]["docs"]["1"]["value"] = corrupt_value
            return written, errors

        monkeypatch.setattr(elasticsearch.helpers, "bulk", altered_bulk)
    request = TransferRequest(
        source=EndpointConfig(kind="file", format="csv"),
        source_filename="existing.csv",
        source_content=f"id,value\n1,{source_value}\n".encode(),
        destination=EndpointConfig(
            kind="database", format="elasticsearch", host="127.0.0.1",
            port=9200, table="d461-existing",
        ),
        mappings=[
            {"source": "id", "target": "id", "target_type": "INTEGER"},
            {
                "source": "value", "target": "value",
                "source_type": source_type, "target_type": "keyword",
            },
        ],
        sync_mode="upsert",
        stream_contracts=[{
            "name": "existing", "sync_mode": "upsert",
            "primary_key": "id", "selected": True,
        }],
        skip_preflight=True,
    )
    result = UniversalTransferEngine().execute_tracked(request, uuid.uuid4().hex[:24])
    if corrupt:
        assert not result.success
        assert "verification failed" in str(result.error).lower()
        assert "value" in str(result.error)
    else:
        assert result.success, result.error
        assert result.reconciliation["passed"] is True
        assert result.reconciliation.get("checksum_match") is True
        if source_type == "TEXT":
            assert fake_es["d461-existing"]["docs"]["1"]["value"] == source_value
        else:
            assert Decimal(str(fake_es["d461-existing"]["docs"]["1"]["value"])) == Decimal(
                source_value
            )


def test_strict_digest_rejects_changed_row_outside_sample(fake_es, monkeypatch):
    import uuid

    import elasticsearch.helpers
    import src.transfer.engine as engine_mod
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import EndpointConfig, TransferRequest
    from tests._r4_temporal_harness import fake_bulk
    from tests.test_property2_golden_path_never_blocked import _FakeMongo

    monkeypatch.setattr(engine_mod, "get_mongodb_service", lambda: _FakeMongo())

    def altered_bulk(client, actions, **kwargs):
        written, errors = fake_bulk(client, actions, **kwargs)
        fake_es["d461-digest"]["docs"]["51"]["ratio"] = "-0.00000000016"
        return written, errors

    monkeypatch.setattr(elasticsearch.helpers, "bulk", altered_bulk)
    content = "id,ratio\n" + "".join(f"{i},-1.5e-10\n" for i in range(1, 52))
    request = TransferRequest(
        source=EndpointConfig(kind="file", format="csv"),
        source_filename="digest.csv",
        source_content=content.encode(),
        destination=EndpointConfig(
            kind="database", format="elasticsearch", host="127.0.0.1",
            port=9200, table="d461-digest",
        ),
        mappings=[
            {"source": "id", "target": "id", "target_type": "INTEGER"},
            {"source": "ratio", "target": "ratio", "target_type": "DOUBLE"},
        ],
        sync_mode="upsert",
        validation_mode="strict",
        stream_contracts=[{
            "name": "digest", "sync_mode": "upsert",
            "primary_key": "id", "selected": True,
        }],
        skip_preflight=True,
    )
    result = UniversalTransferEngine().execute_tracked(request, uuid.uuid4().hex[:24])
    assert not result.success
    assert "checksum mismatch" in str(result.error).lower()
