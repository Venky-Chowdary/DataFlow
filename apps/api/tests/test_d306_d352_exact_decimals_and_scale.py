"""Reproduction for P0 DW-D306 (JSONL exact decimals) and DW-D352 (pgvector metadata).

Every test drives the product's own code path (no live servers): the shared
object-store materializer used by the S3/MinIO and SFTP writers, the Gate-8
artifact read-back checksum, the vector write prep, ``vectorize_records``,
``vector_prepare_metadata`` + ``json_dumps_exact_numbers`` (pgvector metadata
bind) and the D209/D216 document value proof (``read_document_metadata`` over
a fake psycopg2 cursor that returns ``metadata::text``).

Assertions state the R3/R9 requirement, so a failing test is a reproduction.
"""

from __future__ import annotations

import io
import json
import os
import re
from decimal import Decimal

import pytest

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")

BIG = "99999999999.999999"
TINY = "-0.000001"
SCALED = "1.500000"
HIGH_SCALE = "0.123456789012345678901234567890"
WIDE = "12345678901234567890.123456"

COLS = ["id", "amount", "hi"]
SOURCE_TYPES = {"id": "int", "amount": "decimal(18,6)", "hi": "decimal(38,30)"}
DEST_TYPES = {"id": "BIGINT", "amount": "DECIMAL(38,6)", "hi": "DECIMAL(38,30)"}
ROWS = [
    ["9", BIG, HIGH_SCALE],
    ["10", TINY, "-0.000000000000000000000000000001"],
    ["11", SCALED, "0.100000000000000000000000000000"],
    ["12", WIDE, "1"],
]


def _mappings() -> list[dict]:
    return [
        {"source": c, "target": c, "source_type": SOURCE_TYPES[c], "target_type": DEST_TYPES[c]}
        for c in COLS
    ]


def _exact_obj(line: str) -> dict:
    return json.loads(line, parse_float=Decimal, parse_int=Decimal)


def _same_digits(a: Decimal, b: Decimal) -> bool:
    """Value *and* scale: ``1.500000`` is not ``1.5`` (R3 scale preserved)."""
    return a.as_tuple() == b.as_tuple()


# ----------------------------------------------------------------- D306 writer


def _materialize(dest_kind: str, *, native: bool = False):
    from connectors.object_store_materialize import materialize_object_store_export

    rows = [[r[0], Decimal(r[1]), Decimal(r[2])] for r in ROWS] if native else [list(r) for r in ROWS]
    return materialize_object_store_export(
        key="out.jsonl",
        headers=list(COLS),
        data_rows=rows,
        mappings=_mappings(),
        target_cols=list(COLS),
        column_types=dict(SOURCE_TYPES),
        dest_types=dict(DEST_TYPES),
        error_policy="quarantine",
        dest_kind=dest_kind,
        dialect_label=dest_kind.upper(),
        spill_max_size=1 << 20,
        dest_db_type=dest_kind,
    )


def _export_bytes(mat) -> bytes:
    assert mat.abort_error is None, mat.abort_error
    spool = mat.export._spool
    spool.seek(0)
    return spool.read()


@pytest.mark.parametrize("native", [False, True], ids=["wire_text_cells", "driver_decimal_cells"])
@pytest.mark.parametrize("dest_kind", ["s3", "sftp"])
def test_d306_jsonl_export_keeps_every_digit_and_scale(dest_kind, native):
    data = _export_bytes(_materialize(dest_kind, native=native)).decode("utf-8")
    lines = data.splitlines()
    assert len(lines) == len(ROWS)
    for raw, line in zip(ROWS, lines):
        obj = _exact_obj(line)
        for col, expected in zip(COLS[1:], raw[1:]):
            got = obj[col]
            assert isinstance(got, Decimal), (col, line)  # a raw JSON number, never quoted
            assert _same_digits(got, Decimal(expected)), (col, expected, line)
            # The literal on disk is the source's own digits (no 1e-06, no 1.5).
            assert re.search(rf'"{col}": {re.escape(expected)}[,}}]', line), (col, expected, line)


@pytest.mark.parametrize("dest_kind", ["s3", "sftp"])
def test_d306_gate8_readback_of_exact_file_matches_source_fingerprint(dest_kind):
    from services.dest_precount import checksum_artifact_stream

    mat = _materialize(dest_kind)
    data = _export_bytes(mat)
    n, digest = checksum_artifact_stream(
        io.BytesIO(data), name="out.jsonl", columns=list(COLS),
        dest_db_type=dest_kind, dest_types=dict(DEST_TYPES),
    )
    assert n == len(ROWS)
    assert mat.checksum and digest == mat.checksum


ROUNDINGS = {
    "float64_of_big": (BIG, "100000000000.0"),
    "one_digit_dropped": (BIG, "99999999999.99999"),
    "tiny_to_zero": (TINY, "0.0"),
    "high_scale_float64": (HIGH_SCALE, repr(float(HIGH_SCALE))),
    "wide_float64": (WIDE, repr(float(WIDE))),
}


@pytest.mark.parametrize("case", sorted(ROUNDINGS))
@pytest.mark.parametrize("dest_kind", ["s3", "sftp"])
def test_d306_gate8_fails_a_rounded_jsonl_value(dest_kind, case):
    from services.dest_precount import checksum_artifact_stream

    exact, rounded = ROUNDINGS[case]
    mat = _materialize(dest_kind)
    data = _export_bytes(mat).decode("utf-8")
    assert f": {exact}" in data
    tampered = data.replace(f": {exact},", f": {rounded},").replace(f": {exact}}}", f": {rounded}}}")
    assert tampered != data
    _n, digest = checksum_artifact_stream(
        io.BytesIO(tampered.encode()), name="out.jsonl", columns=list(COLS),
        dest_db_type=dest_kind, dest_types=dict(DEST_TYPES),
    )
    assert digest != mat.checksum, f"{case}: rounded file fingerprinted equal to the source"


def test_d306_float_routing_writer_is_caught_by_source_fingerprint(monkeypatch):
    """Swap the JSONL encoder for a float() serializer: the source digest must not follow it."""
    import connectors.object_store_materialize as osm
    from services.dest_precount import checksum_artifact_stream

    honest = _materialize("s3")

    def float_dumps(value, **kwargs):
        return json.dumps(value, default=float, **kwargs)

    monkeypatch.setattr(osm, "json_dumps_exact_numbers", float_dumps)
    lossy = _materialize("s3")
    data = _export_bytes(lossy)
    assert b"100000000000.0" in data  # the loss really landed
    assert lossy.checksum == honest.checksum  # writer fingerprints the source value
    _n, digest = checksum_artifact_stream(
        io.BytesIO(data), name="out.jsonl", columns=list(COLS),
        dest_db_type="s3", dest_types=dict(DEST_TYPES),
    )
    assert digest != lossy.checksum


@pytest.mark.xfail(
    strict=True,
    reason=(
        "Open product decision: the Gate-8 fingerprint is value-based across engines "
        "(9.5 == 9.5000). Catching 1.500000 -> 1.5 on a file read-back needs a "
        "scale-keeping fingerprint for file sinks and a FINGERPRINT_VERSION bump. "
        "The writer itself keeps scale (test_d306_jsonl_export_keeps_every_digit_and_scale)."
    ),
)
def test_d306_scale_only_change_is_detected_by_readback():
    """R3 'scale preserved': 1.500000 written as 1.5 is a representation loss."""
    from services.dest_precount import checksum_artifact_stream

    mat = _materialize("s3")
    data = _export_bytes(mat).decode("utf-8")
    tampered = data.replace(f": {SCALED},", ": 1.5,")
    assert tampered != data
    _n, digest = checksum_artifact_stream(
        io.BytesIO(tampered.encode()), name="out.jsonl", columns=list(COLS),
        dest_db_type="s3", dest_types=dict(DEST_TYPES),
    )
    assert digest != mat.checksum


def test_d306_json_column_nested_decimals_never_pass_through_float():
    """A JSON-typed column's nested numbers: 1.10 / -0.000001 keep their text (R3)."""
    from connectors.object_store_materialize import ObjectStoreEncoder

    enc = ObjectStoreEncoder(
        key="out.jsonl", target_cols=["id", "payload"],
        dest_types={"id": "BIGINT", "payload": "JSON"},
    )
    enc.append_rows([(1, '{"amt": 1.10, "neg": -0.000001, "big": 99999999999.999999}')])
    exp = enc.finish()
    exp._spool.seek(0)
    line = exp._spool.read().decode()
    assert '"amt": 1.10' in line, line
    assert '"neg": -0.000001' in line, line
    assert '"big": 99999999999.999999' in line, line


@pytest.mark.parametrize("declared", ["double", "float"])
def test_d306_to_json_value_float_declared_decimal_keeps_digits(declared):
    """A DECIMAL cell under a float-declared file column still must not be float-routed."""
    from connectors.writer_common import to_json_value
    from services.value_serializer import json_dumps_exact_numbers

    for text in (TINY, SCALED):
        out = to_json_value(Decimal(text), "a", {"a": declared}, exact_decimal=True)
        assert json_dumps_exact_numbers({"a": out}) == f'{{"a": {text}}}', (declared, text, out)


# ------------------------------------------------------------------ D352 write


def test_d352_vector_write_prep_keeps_exact_decimals():
    from connectors.vector_write_prep import prepare_records_for_vector_write

    records, rejected, abort = prepare_records_for_vector_write(
        headers=list(COLS),
        data_rows=[list(r) for r in ROWS],
        mappings=_mappings(),
        column_types=dict(SOURCE_TYPES),
        dest_kind="pgvector",
        label="pgvector",
        keep_null=True,
    )
    assert abort is None and not rejected, (abort, rejected)
    for raw, rec in zip(ROWS, records):
        for col, expected in zip(COLS[1:], raw[1:]):
            assert isinstance(rec[col], Decimal), (col, rec)
            assert _same_digits(rec[col], Decimal(expected)), (col, rec[col])


def _document_rows(monkeypatch):
    from connectors.vector_write_prep import prepare_records_for_vector_write
    from services.vectorization import vectorize_records

    monkeypatch.setenv("DATAFLOW_EMBEDDING_MODEL", "hash/32")
    records, _rej, abort = prepare_records_for_vector_write(
        headers=list(COLS), data_rows=[list(r) for r in ROWS], mappings=_mappings(),
        column_types=dict(SOURCE_TYPES), dest_kind="pgvector", label="pgvector", keep_null=True,
    )
    assert abort is None
    return vectorize_records(
        records, model="hash/32", skip_chunking=True, document_contract=True,
        identity_columns=["id"], skip_unchanged=False,
    )


def test_d352_document_metadata_json_bound_by_pgvector_is_exact(monkeypatch):
    from connectors.writer_common import vector_prepare_metadata
    from services.value_serializer import json_dumps_exact_numbers

    docs = _document_rows(monkeypatch)
    assert len(docs) == len(ROWS)
    by_id = {}
    for doc in docs:
        text = json_dumps_exact_numbers(vector_prepare_metadata(doc["metadata"], keep_null=True))
        by_id[str(_exact_obj(text)["id"])] = text
    for raw in ROWS:
        text = by_id[raw[0]]
        obj = _exact_obj(text)
        for col, expected in zip(COLS[1:], raw[1:]):
            assert _same_digits(obj[col], Decimal(expected)), (col, expected, text)


# ------------------------------------------------------------------ D352 proof


class _FakeCursor:
    def __init__(self, rows):
        self._rows = rows

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, query, params=None):
        self.query = query

    def fetchall(self):
        return [(text,) for text in self._rows]


class _FakeConn:
    def __init__(self, rows):
        self._rows = rows

    def cursor(self):
        return _FakeCursor(self._rows)

    def close(self):
        pass


def _proof(monkeypatch, metadata_texts: list[str]):
    pytest.importorskip("psycopg2")
    import connectors.postgresql_conn as pgc
    from services.pgvector_document_verify import gate8_document_report

    monkeypatch.setattr(pgc, "get_connection", lambda **_kw: _FakeConn(metadata_texts))
    run_records = [dict(zip(COLS, r)) for r in ROWS]
    return gate8_document_report(
        cfg={"host": "h", "database": "d", "extra": {"vector_layout": "document"}},
        schema="public",
        table_name="docs",
        mappings=_mappings(),
        source_rows=len(ROWS),
        source_endpoint=None,
        read_sample=lambda *a, **k: [],
        run_records=run_records,
        base={},
        source_schema=dict(SOURCE_TYPES),
        target_rows=len(ROWS),
        target_checksum="x",
    )


def _metadata_texts(monkeypatch, mutate=None) -> list[str]:
    from connectors.writer_common import vector_prepare_metadata
    from services.value_serializer import json_dumps_exact_numbers

    out = []
    for doc in _document_rows(monkeypatch):
        meta = vector_prepare_metadata(doc["metadata"], keep_null=True)
        text = json_dumps_exact_numbers(meta)
        out.append(mutate(text) if mutate else text)
    return out


def test_d352_proof_passes_exact_metadata(monkeypatch):
    report = _proof(monkeypatch, _metadata_texts(monkeypatch))
    assert report is not None
    assert report["passed"] is True, report
    assert "holds every source value" in report["message"]


@pytest.mark.parametrize("case", sorted(ROUNDINGS))
def test_d352_proof_fails_rounded_metadata(monkeypatch, case):
    exact, rounded = ROUNDINGS[case]

    def mutate(text: str) -> str:
        return re.sub(rf"(: ){re.escape(exact)}([,}}])", rf"\g<1>{rounded}\g<2>", text)

    texts = _metadata_texts(monkeypatch, mutate)
    assert any(rounded in t for t in texts)
    report = _proof(monkeypatch, texts)
    assert report is not None and report["passed"] is False, report
    assert "holds every source value" not in report["message"]
    assert set(report["document_value_proof"]["differing_fields"]) & {"amount", "hi"}


def test_d352_proof_fails_float_routed_writer(monkeypatch):
    """The shipped D352 e2e mutation (float() in vector_prepare_metadata), without PostgreSQL."""
    import connectors.writer_common as wc

    real = wc.vector_prepare_metadata

    def float64_round_trip(meta, *, keep_null=False):
        out = real(meta, keep_null=keep_null)
        return {k: float(v) if isinstance(v, Decimal) else v for k, v in out.items()}

    monkeypatch.setattr(wc, "vector_prepare_metadata", float64_round_trip)
    texts = _metadata_texts(monkeypatch)
    assert any("100000000000.0" in t for t in texts)
    report = _proof(monkeypatch, texts)
    assert report is not None and report["passed"] is False, report


def test_d352_proof_scale_only_change(monkeypatch):
    """1.500000 stored as 1.5: equal value; the proof compares value (documents behaviour)."""
    texts = _metadata_texts(monkeypatch, lambda t: t.replace(f": {SCALED},", ": 1.5,").replace(f": {SCALED}}}", ": 1.5}"))
    assert any(": 1.5" in t for t in texts)
    report = _proof(monkeypatch, texts)
    assert report is not None and report["passed"] is False, report
