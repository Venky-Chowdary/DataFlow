"""D452: pgvector proof rereads must use the PostgreSQL writer's source wire."""

from contextlib import contextmanager
import hashlib
import hmac

import pytest

from src.transfer.models import EndpointConfig


@pytest.mark.parametrize(
    "source_type", [pytest.param("postgresql", id="postgres"), pytest.param("pgvector", id="vector")]
)
@pytest.mark.parametrize(
    "wire",
    ['{"k": 1, "s": "q\\"uote", "nested": {"a": [1, 2, 1]}}', '{"a": "Zoë"}', "{}", None],
)
def test_jsonb_proof_reread_uses_postgres_text_projection(monkeypatch, source_type, wire):
    import connectors.postgresql_reader as reader
    import services.dest_precount as precount
    import services.reconciliation as reconciliation
    from src.transfer.reconcile_step import _proof_source_batches, _shaped_rows_as_written

    class Cursor:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

    class Connection:
        connection = None

        def __init__(self):
            self.connection = self

        def connect(self):
            return self

        def cursor(self):
            return Cursor()

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

    @contextmanager
    def engine(*_args):
        yield Connection()

    projections = []
    queries = []
    monkeypatch.setenv("DATAFLOW_PII_HASH_KEY", "d452-test-key")
    monkeypatch.setattr(precount, "warehouse_sql_engine", engine)
    monkeypatch.setattr(precount, "warehouse_sql_table_ref", lambda *_args: '"public"."t"')

    def projection(_cur, schema, table, cols):
        projections.append((schema, table, cols))
        return '"id", "payload"::text AS "payload"'

    def read(_conn, sql, _cols):
        queries.append(str(sql))
        yield [{"id": 1, "payload": wire if "::text" in str(sql) else {"k": 1}}]

    monkeypatch.setattr(reader, "text_carry_select_sql", projection)
    monkeypatch.setattr(reconciliation, "iter_select_row_dicts", read)
    endpoint = EndpointConfig(kind="database", format=source_type, table="t", schema="public")
    batches = list(_proof_source_batches(
        source_endpoint=endpoint, src_type=source_type, src_cfg={"schema": "public"},
        read_cols=["id", "payload"],
    ))
    assert projections == [("public", "t", ["id", "payload"])]
    assert '"payload"::text AS "payload"' in queries[0]
    assert batches[0][0]["payload"] == wire
    mapped = _shaped_rows_as_written(
        batches[0],
        mappings=[
            {"source": "id", "target": "id"},
            {"source": "payload", "target": "payload", "transform": "hash_pii"},
        ],
        target_cols=["id", "payload"],
        dest_types={"id": "INTEGER", "payload": "TEXT"},
        dest_type="sqlite",
        validation_mode="strict",
    )
    expected = None if wire is None else hmac.new(
        b"d452-test-key", wire.encode(), hashlib.sha256
    ).hexdigest()[:32]
    assert mapped[0]["payload"] == expected


@pytest.mark.parametrize("tampered", [False, True])
def test_pgvector_jsonb_transform_proof_detects_destination_drift(monkeypatch, tampered):
    import connectors.postgresql_reader as reader
    import services.dest_precount as precount
    import services.reconciliation as reconciliation
    from src.transfer.reconcile_step import _transform_applied_proof
    from src.transfer.stream_pin_ledger import _StepRawLedger

    wire = '{"a": "Zoë", "nested": [1, 2]}'
    digest = hmac.new(b"d452-test-key", wire.encode(), hashlib.sha256).hexdigest()[:32]
    source = EndpointConfig(kind="database", format="pgvector", schema="public", table="source")
    destination = EndpointConfig(kind="database", format="sqlite", database="unused", table="dest")

    class Connection:
        def __init__(self, driver):
            self.driver = driver
            self.connection = self

        def connect(self):
            return self

        def cursor(self):
            return self

        def rollback(self):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

    @contextmanager
    def engine(driver, _cfg):
        yield Connection(driver)

    def read(conn, sql, _cols):
        if conn.driver == "pgvector":
            yield [{"id": 1, "payload": wire if "::text" in str(sql) else {"a": "Zoë"}}]
        else:
            yield [{"id": 1, "payload": "tampered" if tampered else digest}]

    monkeypatch.setenv("DATAFLOW_PII_HASH_KEY", "d452-test-key")
    monkeypatch.setattr(precount, "warehouse_sql_engine", engine)
    monkeypatch.setattr(precount, "warehouse_sql_table_ref", lambda *_args: '"t"')
    monkeypatch.setattr(
        reader, "text_carry_select_sql",
        lambda *_args: '"id", "payload"::text AS "payload"',
    )
    monkeypatch.setattr(reconciliation, "iter_select_row_dicts", read)
    ledger = _StepRawLedger(["id"], {"id": "INTEGER", "payload": "JSONB"})
    ledger.add_page(["id", "payload"], [[1, wire]])
    proof = _transform_applied_proof(
        shape_recipe={"version": 1, "steps": [{"op": "hash_pii", "column": "payload"}]},
        dest_summary={
            "shape_recipe_hash": "h", "sync_mode": "full_refresh_overwrite",
            "shape_raw_ledger": ledger.summary(),
        },
        source_endpoint=source,
        endpoint=destination,
        columns=["id", "payload"],
        mappings=[{"source": col, "target": col} for col in ("id", "payload")],
        source_schema={"id": "INTEGER", "payload": "JSONB"},
        recon={},
    )
    assert proof["status"] == ("failed" if tampered else "verified"), proof
    if tampered:
        assert "payload" in proof["culprit_columns"]
