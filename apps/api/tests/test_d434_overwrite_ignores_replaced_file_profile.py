"""D434 — the plan for an overwrite never grades the source against the file it replaces.

The live routes (SFTP, S3, a saved SFTP schedule): ``test_d434_file_overwrite_rerun_e2e.py``.
These pin the shared rules every route reads:

* ``overwrite_replaces_sampled_profile`` — an overwrite into a CSV/Parquet
  object (or a collection renamed aside) replaces what the probe sampled; a
  Kafka topic, Redis keyspace or DynamoDB table keeps it.
* ``run_mapping_pipeline`` types a replaced column from the source, exactly as
  run 1 did into the missing file, so no lossy_cast review is raised (AC-1,
  and AC-3: a foreign typed file is replaced the same way).
* ``dest_declares_column_ddl`` answers the same for SFTP/FTP as for S3, so an
  append/upsert into an existing file is reviewed identically (AC-4), and G19
  never calls a sampled profile a declared carrier.
"""

from __future__ import annotations

import pytest

_SOURCE = [
    {"name": "id", "inferred_type": "INT4", "native_type": "INT4", "samples": ["1", "2"]},
    {"name": "amount", "inferred_type": "NUMERIC(12,2)", "native_type": "NUMERIC(12,2)", "samples": ["3.01", "6.02"]},
    {"name": "ratio", "inferred_type": "DOUBLE PRECISION", "native_type": "DOUBLE PRECISION", "samples": ["0.142857142857", "0.285714285714"]},
    {"name": "ts", "inferred_type": "TIMESTAMP", "native_type": "TIMESTAMP", "samples": ["2026-11-02 10:01:00"]},
    {"name": "tstz", "inferred_type": "TIMESTAMPTZ", "native_type": "TIMESTAMPTZ", "samples": ["2026-11-02 10:01:00+02:00"]},
    {"name": "payload", "inferred_type": "JSONB", "native_type": "JSONB", "samples": ['{"k": 1}']},
]
# What a reread of run 1's own CSV infers (QA: DECIMAL(4,2), DECIMAL(18,17), TIMESTAMP …).
_SAMPLED_FILE = {
    "id": "INTEGER",
    "amount": "DECIMAL(4,2)",
    "ratio": "DECIMAL(18,17)",
    "ts": "TIMESTAMP",
    "tstz": "VARCHAR",
    "payload": "VARCHAR",
}


def _plan(dest: str, sync_mode: str, sampled: dict[str, str] | None = None) -> list[dict]:
    from services.mapping_pipeline import run_mapping_pipeline

    schema = dict(sampled or _SAMPLED_FILE)
    out = run_mapping_pipeline(
        [c["name"] for c in _SOURCE],
        list(schema),
        source_schemas=[dict(c) for c in _SOURCE],
        target_schemas=[{"name": k, "inferred_type": v, "samples": []} for k, v in schema.items()],
        source_samples={c["name"]: list(c["samples"]) for c in _SOURCE},
        validation_mode="strict",
        destination_db_type=dest,
        source_db_type="postgresql",
        sync_mode=sync_mode,
        destination_table_exists=True,
        source_types_authoritative=True,
        target_type_authority={k: "sampled" for k in schema},
        use_llm=False,
    )
    return list(out["mappings"])


@pytest.mark.parametrize("dest", ["sftp", "s3", "minio", "gcs", "ftp"])
def test_overwrite_into_a_profiled_file_raises_no_review(dest) -> None:
    from services.mapping_pipeline import assert_mappings_executable

    mappings = _plan(dest, "full_refresh_overwrite")
    assert {m["source"] for m in mappings} == {c["name"] for c in _SOURCE}
    for m in mappings:
        assert not m.get("requires_review"), m
        assert m.get("fidelity") != "lossy_cast", m
        assert float(m.get("confidence") or 0) >= 0.85, m
    by = {m["source"]: m for m in mappings}
    # Typed from the source, never from the replaced file's sample.
    assert by["ratio"]["target_type"].upper() != "DECIMAL(18,17)", by["ratio"]
    assert by["amount"]["target_type"].upper() != "DECIMAL(4,2)", by["amount"]
    assert_mappings_executable(mappings)


def test_overwrite_plans_like_the_first_run_into_a_missing_file() -> None:
    from services.mapping_pipeline import run_mapping_pipeline

    first = run_mapping_pipeline(
        [c["name"] for c in _SOURCE],
        [],
        source_schemas=[dict(c) for c in _SOURCE],
        target_schemas=None,
        source_samples={c["name"]: list(c["samples"]) for c in _SOURCE},
        validation_mode="strict",
        destination_db_type="s3",
        source_db_type="postgresql",
        sync_mode="full_refresh_overwrite",
        destination_table_exists=False,
        source_types_authoritative=True,
        use_llm=False,
    )["mappings"]
    again = _plan("s3", "full_refresh_overwrite")
    assert {m["source"]: m["target_type"] for m in first} == {
        m["source"]: m["target_type"] for m in again
    }


def test_a_foreign_typed_file_is_replaced_the_same_way() -> None:
    """AC-3: the file is someone else's typed dataset; overwrite still replaces it."""
    foreign = {"id": "VARCHAR", "amount": "INTEGER", "ratio": "DATE", "ts": "BOOLEAN",
               "tstz": "INTEGER", "payload": "DECIMAL(3,1)"}
    for m in _plan("sftp", "full_refresh_overwrite", foreign):
        assert not m.get("requires_review"), m


def test_append_into_an_existing_file_reviews_identically_on_sftp_and_s3() -> None:
    """AC-4: append keeps the file, so its profile still matters — the same way per connector."""
    def verdicts(dest: str) -> dict[str, tuple]:
        return {
            m["source"]: (m.get("target_type"), bool(m.get("requires_review")), m.get("fidelity"))
            for m in _plan(dest, "full_refresh_append")
        }

    assert verdicts("sftp") == verdicts("s3")


@pytest.mark.parametrize(
    ("dest", "replaced"),
    [("s3", True), ("sftp", True), ("ftp", True), ("csv", True), ("documentdb", True),
     ("kafka", False), ("redis", False), ("dynamodb", False), ("elasticsearch", False),
     ("postgresql", False)],
)
def test_which_overwrites_replace_the_profiled_object(dest, replaced) -> None:
    from services.dest_schema_authority import overwrite_replaces_sampled_profile

    assert overwrite_replaces_sampled_profile(dest, "full_refresh_overwrite") is replaced
    assert overwrite_replaces_sampled_profile(dest, "full_refresh_append") is False
    assert overwrite_replaces_sampled_profile(dest, "incremental_upsert") is False


@pytest.mark.parametrize("dest", ["sftp", "ftp", "s3", "gcs", "azure_blob"])
def test_file_destinations_declare_no_column_ddl(dest) -> None:
    from services.db_type_utils import dest_declares_column_ddl

    assert dest_declares_column_ddl(dest) is False


def test_g19_never_reads_a_file_profile_as_a_declared_carrier() -> None:
    from services.dest_schema_replacement import build_dest_schema_replacement_gate

    gate = build_dest_schema_replacement_gate(
        mappings=[{"source": "amount", "target": "amount"}, {"source": "ts", "target": "ts"}],
        source_column_types={"amount": "DECIMAL(12,2)", "ts": "TIMESTAMP_NTZ"},
        destination_column_types={"amount": "DECIMAL(4,2)", "ts": "TIMESTAMP"},
        destination_table_exists=True,
        dest_recreated=True,
        destination_db_type="sftp",
        source_db_type="postgresql",
    )
    assert gate["status"] == "skip", gate


def test_gate8_read_back_of_an_s3_compatible_object_dials_its_endpoint(monkeypatch) -> None:
    """The Gate-8 digest of a MinIO / custom-endpoint export read the object at
    ``http://<region label>:<port>``: the listing failed, checksum_match read false.
    The read-back takes the connector's endpoint_url / path_style, like the writer."""
    import services.dest_precount as dest_precount
    from services.reconciliation import verify_target

    seen: dict = {}

    def _checksum(kind, cfg, **_kw):
        seen.update(cfg)
        return 3, "digest"

    monkeypatch.setattr(dest_precount, "checksum_object_store", _checksum)
    dest = {
        "type": "s3", "host": "us-east-1", "port": 9100, "database": "bucket",
        "username": "k", "password": "s", "ssl": False,
        "endpoint_url": "http://localhost:9100", "path_style": True,
    }
    rows, digest = verify_target(
        "s3", dest, schema="", table_name="exports/a.csv", fallback_rows=-1,
        fallback_checksum="", target_columns=["id"],
    )
    assert (rows, digest) == (3, "digest")
    assert seen.get("endpoint_url") == "http://localhost:9100", seen
    assert seen.get("path_style") is True, seen
