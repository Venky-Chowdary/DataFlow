"""P0 reproduction: DW-D318 (quoted CRLF byte for byte) and DW-D371 (one delimited dialect).

Every test drives the product's own writer / reader / fast-path function and
encodes the story's acceptance criteria and rule R12 / R2:

* NULL is an empty unquoted field, '' is ``""``;
* a field holding the delimiter, a quote, CR or LF is quoted with doubled quotes;
* a CRLF inside quotes is data; one documented row terminator;
* exported files round-trip through the product reader and Python ``csv``;
* appending onto an old-dialect (pre-D371) TSV is refused;
* the S3 -> PostgreSQL COPY path accepts quoted TSV.

No live database servers: SQLite destinations, fake S3 / PostgreSQL / MySQL
cursors that capture exactly what the bulk loader would receive.
"""

from __future__ import annotations

import csv
import gzip
import io
import sqlite3
import sys
import uuid
from pathlib import Path

import pytest

_API = Path(__file__).resolve().parents[1]
for _p in (_API, _API / "src"):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

# The AC-1 cell set (DW-D371): '', NULL, ", tab, LF, CRLF, spaces, literal NULL, \N.
AC_CELLS: list[str | None] = ["", None, 'q"uote', "a\tb", "l\nf", "multi\r\nline", "  sp  ", "NULL", "\\N"]
D318_BODY_CRLF = b'id,note\r\n1,"multi\r\nline"\r\n2,plain\r\n3,""\r\n4,\r\n'
D318_BODY_LF = b'id,note\n1,"multi\r\nline"\n2,plain\n3,""\n4,\n'
D318_EXPECT = [("1", "multi\r\nline"), ("2", "plain"), ("3", ""), ("4", None)]


def _expected_cell_bytes(value: str | None, delimiter: str) -> str:
    """R12 spelling of one cell."""
    if value is None:
        return ""
    if value == "":
        return '""'
    if value == "\\N":
        return '"\\N"'  # product rule: a text \N is quoted so it is never read as NULL
    if any(c in value for c in (delimiter, '"', "\r", "\n")):
        return '"' + value.replace('"', '""') + '"'
    return value


def _rows_ac() -> list[tuple[str, str | None]]:
    return [(str(i + 1), v) for i, v in enumerate(AC_CELLS)]


def _product_read(body: bytes, delimiter: str) -> list[list[str | None]]:
    from services.csv_codec import iter_csv_records

    return list(iter_csv_records(io.StringIO(body.decode("utf-8"), newline=""), delimiter))


def _python_read(body: bytes, delimiter: str) -> list[list[str]]:
    # Python's csv has no NULL (3.12's reader returns '' for QUOTE_NOTNULL too): NULL reads as ''.
    reader = csv.reader(io.StringIO(body.decode("utf-8"), newline=""), delimiter=delimiter)
    return [list(r) for r in reader]


def _rfc4180_parse(text: str, delimiter: str) -> list[list[str | None]]:
    """Independent RFC 4180 parser: unquoted empty -> None, quoted "" -> '', quoted CR/LF data.

    Mirrors PostgreSQL ``COPY (FORMAT csv, NULL '')`` for well-formed input.
    """
    rows: list[list[str | None]] = []
    row: list[str | None] = []
    i, n = 0, len(text)
    while i < n:
        if text[i] == '"':
            i += 1
            buf = []
            while True:
                if i >= n:
                    raise ValueError("unterminated quote")
                if text[i] == '"':
                    if i + 1 < n and text[i + 1] == '"':
                        buf.append('"')
                        i += 2
                        continue
                    i += 1
                    break
                buf.append(text[i])
                i += 1
            row.append("".join(buf))
        else:
            j = i
            while j < n and text[j] not in (delimiter, "\r", "\n"):
                j += 1
            row.append(text[i:j] if j > i else None)
            i = j
        if i < n and text[i] == delimiter:
            i += 1
            if i == n:
                row.append(None)
            continue
        if text.startswith("\r\n", i):
            i += 2
        elif i < n:
            i += 1
        rows.append(row)
        row = []
    if row:
        rows.append(row)
    return rows


def _assert_ac1_ac2(body: bytes, delimiter: str, terminator: bytes, label: str) -> None:
    lines = [b"id" + delimiter.encode() + b"note"]
    for rid, value in _rows_ac():
        lines.append((rid + delimiter + _expected_cell_bytes(value, delimiter)).encode())
    expected = terminator.join(lines) + terminator
    assert body == expected, f"{label}: AC-1 bytes differ\n got={body!r}\nwant={expected!r}"
    want_rows = [["id", "note"]] + [[rid, v] for rid, v in _rows_ac()]
    assert _product_read(body, delimiter) == want_rows, f"{label}: product reader round-trip"
    assert _rfc4180_parse(body.decode("utf-8"), delimiter) == want_rows, f"{label}: RFC 4180 round-trip"
    python_rows = [["" if c is None else c for c in r] for r in want_rows]
    assert _python_read(body, delimiter) == python_rows, f"{label}: Python csv round-trip"


class _FakeMongo:
    def __init__(self):
        self.jobs: dict[str, dict] = {}

    def get_job(self, job_id):
        return self.jobs.get(job_id)

    def update_job_status(self, job_id, status, **kwargs):
        self.jobs.setdefault(job_id, {}).update(kwargs, status=status)
        return True


@pytest.fixture()
def engine(monkeypatch):
    import src.transfer.engine as engine_mod

    monkeypatch.setattr(engine_mod, "get_mongodb_service", lambda: _FakeMongo())
    return engine_mod.UniversalTransferEngine()


def _ingest_to_sqlite(engine, tmp_path: Path, body: bytes, filename: str, *, overwrite_existing: bool = True):
    from src.transfer.models import EndpointConfig, TransferRequest

    db = tmp_path / f"dst_{uuid.uuid4().hex[:6]}.db"
    if overwrite_existing:
        con = sqlite3.connect(db)
        con.execute("CREATE TABLE t (id TEXT, note TEXT)")
        con.execute("INSERT INTO t VALUES ('old', 'stale')")
        con.commit()
        con.close()
    request = TransferRequest(
        source=EndpointConfig(kind="file", format=filename.rsplit(".", 1)[-1]),
        source_filename=filename,
        source_content=body,
        destination=EndpointConfig(kind="database", format="sqlite", database=str(db), table="t"),
        sync_mode="full_refresh_overwrite",
        skip_preflight=True,
    )
    result = engine.execute_tracked(request, uuid.uuid4().hex[:24])
    con = sqlite3.connect(db)
    try:
        rows = con.execute("SELECT CAST(id AS TEXT), note FROM t ORDER BY CAST(id AS INTEGER)").fetchall()
    finally:
        con.close()
    return result, rows


# ════════════════════════════════════════════════════════════════════════════
# DW-D318 — quoted CRLF byte for byte
# ════════════════════════════════════════════════════════════════════════════


@pytest.mark.parametrize("body", [D318_BODY_CRLF, D318_BODY_LF], ids=["crlf_terminated", "lf_terminated"])
def test_d318_codec_reader_on_disk_keeps_quoted_crlf(tmp_path, body):
    from services.csv_codec import iter_csv_records, open_delimited_text

    path = tmp_path / "in.csv"
    path.write_bytes(body)
    with open_delimited_text(path) as fh:
        rows = list(iter_csv_records(fh, ","))
    assert [tuple(r) for r in rows[1:]] == D318_EXPECT


@pytest.mark.parametrize("body", [D318_BODY_CRLF, D318_BODY_LF], ids=["crlf_terminated", "lf_terminated"])
@pytest.mark.parametrize("carrier", ["bytes", "path", "gzip_path"])
def test_d318_streaming_reader_peek_and_batches_keep_quoted_crlf(tmp_path, body, carrier):
    """file_stream: the path S3 / SFTP spills and uploads take (row/streaming path)."""
    from src.transfer.file_stream import _iter_csv_batches, peek_file_source

    if carrier == "bytes":
        content = body
    elif carrier == "path":
        content = tmp_path / "spill.csv"
        content.write_bytes(body)
    else:
        content = tmp_path / "spill.csv.gz"
        content.write_bytes(gzip.compress(body))
    _h, _s, total, sample = peek_file_source(content, "in.csv")
    assert total == 4
    batches = [r for b in _iter_csv_batches(content, 100) for r in b]
    got = [(str(r["id"]), r["note"]) for r in batches]
    assert got == D318_EXPECT
    assert sample[0]["note"] == "multi\r\nline"


def test_d318_legacy_chunk_reader_keeps_quoted_crlf(tmp_path, monkeypatch):
    from services import file_parser

    path = tmp_path / "up.csv"
    path.write_bytes(D318_BODY_CRLF)
    record = {"path": str(path), "format": "csv", "encoding": "utf-8", "delimiter": ",",
              "columns": [{"name": "id", "inferred_type": "TEXT"}, {"name": "note", "inferred_type": "TEXT"}]}
    monkeypatch.setattr(file_parser, "get_file", lambda _fid: record)
    rows = [tuple(r) for _h, chunk in file_parser.get_file_chunks("f1") for r in chunk]
    assert rows == D318_EXPECT


@pytest.mark.parametrize("body", [D318_BODY_CRLF, D318_BODY_LF], ids=["crlf_terminated", "lf_terminated"])
def test_d318_csv_to_sqlite_overwrite_end_to_end(engine, tmp_path, body):
    """SFTP/S3 CSV -> DB overwrite, via the engine (SQLite stands in for PG/MySQL)."""
    result, rows = _ingest_to_sqlite(engine, tmp_path, body, "d318.csv")
    assert result.success is True, result.error
    assert rows == D318_EXPECT


class _FakeS3:
    def __init__(self, body: bytes):
        self.body = body

    def download_file(self, _bucket, _key, path):
        Path(path).write_bytes(self.body)


class _FakePgCursor:
    def __init__(self, sink: dict):
        self.sink = sink
        self._rows: list = []

    def execute(self, sql, params=None):
        self.sink.setdefault("sql", []).append(sql)
        if "information_schema.tables" in sql:
            self._rows = [None]
        elif sql.startswith("SELECT COUNT(*)"):
            self._rows = [(self.sink.get("loaded", 0),)]
        else:
            self._rows = []

    def fetchone(self):
        return self._rows[0] if self._rows else None


class _FakePgConn:
    def __init__(self, sink: dict):
        self.sink = sink

    def cursor(self):
        return _FakePgCursor(self.sink)

    def commit(self):
        self.sink["committed"] = True

    def rollback(self):
        self.sink["rolled_back"] = True

    def close(self):
        pass


def _s3_pg_fast_path(monkeypatch, body: bytes, key: str, rows: int) -> dict:
    """Run copy_s3_to_postgres up to the COPY; capture the SQL and the exact bytes COPY reads."""
    from services import cancel_check, copy_s3_pg

    sink: dict = {}
    monkeypatch.setattr(copy_s3_pg, "s3_list_keys", lambda *_a, **_k: [key])
    monkeypatch.setattr(copy_s3_pg, "s3_dest_count", lambda *_a, **_k: rows)
    monkeypatch.setattr(copy_s3_pg, "s3_client", lambda *_a, **_k: _FakeS3(body))
    monkeypatch.setattr(copy_s3_pg, "s3_bucket", lambda *_a, **_k: "bucket")
    monkeypatch.setattr(copy_s3_pg, "_pg_connect", lambda _cfg: _FakePgConn(sink))

    def _copy(cur, sql, handle):
        sink["copy_sql"] = sql
        sink["copy_text"] = handle.read()
        sink["loaded"] = rows

    monkeypatch.setattr(cancel_check, "copy_expert_keeping_cancel", _copy)
    copy_s3_pg.copy_s3_to_postgres(
        source_cfg={"type": "s3"}, source_table=key, dest_cfg={"host": "10.0.0.5"}, dest_schema="public",
        dest_table="t", pairs=[("id", "id"), ("note", "note")], pg_ddls=["TEXT", "TEXT"],
        replace_destination=False,
    )
    return sink


def _pg_csv_parse(text: str, delimiter: str) -> list[list[str | None]]:
    """PostgreSQL COPY (FORMAT csv, NULL '') semantics: unquoted empty NULL, quoted CRLF data."""
    return _rfc4180_parse(text, delimiter)[1:]


@pytest.mark.parametrize("body", [D318_BODY_CRLF, D318_BODY_LF], ids=["crlf_terminated", "lf_terminated"])
def test_d318_s3_to_postgres_fast_path_streams_quoted_crlf(monkeypatch, body):
    sink = _s3_pg_fast_path(monkeypatch, body, "src.csv", 4)
    assert "FORMAT csv" in sink["copy_sql"] and "NULL ''" in sink["copy_sql"]
    assert sink["copy_text"].encode("utf-8") == body, "COPY must read the object byte for byte"
    assert [tuple(r) for r in _pg_csv_parse(sink["copy_text"], ",")] == D318_EXPECT


@pytest.mark.parametrize(
    "body, expect_terminator",
    [(D318_BODY_CRLF, "\r\n"), (D318_BODY_LF, None)],
    ids=["crlf_terminated_loads", "lf_with_quoted_crlf_declines"],
)
def test_d318_s3_to_mysql_fast_path_terminator_vs_embedded_crlf(monkeypatch, tmp_path, body, expect_terminator):
    """LOAD DATA gets one LINES TERMINATED BY; an embedded CRLF must stay data or decline (never split)."""
    import connectors.mysql_load_data as mld
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_s3_mysql import _load_delimited_into_mysql

    path = tmp_path / "src.csv"
    path.write_bytes(body)
    captured: dict = {}
    monkeypatch.setattr(mld, "mysql_load_data_session_ready", lambda *_a, **_k: (True, ""))
    monkeypatch.setattr(mld, "fetch_load_data_warnings", lambda *_a, **_k: [])
    monkeypatch.setattr(mld, "execute_load_data_local", lambda _cur, **kw: captured.update(kw))
    if expect_terminator is None:
        with pytest.raises(FastPathUnavailable):
            _load_delimited_into_mysql(None, None, path=str(path), table_q="`t`", columns=["id", "note"], ext="csv")
        return
    _load_delimited_into_mysql(None, None, path=str(path), table_q="`t`", columns=["id", "note"], ext="csv")
    assert captured["line_terminator"] == expect_terminator
    assert captured["optionally_enclosed"] is True
    assert Path(captured["path"]).read_bytes() == body


# ════════════════════════════════════════════════════════════════════════════
# DW-D371 — one delimited dialect for CSV and TSV, every writer
# ════════════════════════════════════════════════════════════════════════════

DELIMS = {"csv": ",", "tsv": "\t"}


@pytest.mark.parametrize("fmt", ["csv", "tsv"])
def test_d371_file_export_writer_ac1_ac2(fmt):
    from src.transfer.adapters import write_destination_file
    from src.transfer.models import EndpointConfig

    records = [{"id": rid, "note": v} for rid, v in _rows_ac()]
    content, _n, _s = write_destination_file(
        EndpointConfig(kind="file_export", format=fmt), records, ["id", "note"], source_format="csv"
    )
    _assert_ac1_ac2(content, DELIMS[fmt], b"\r\n", f"file_export {fmt}")


@pytest.mark.parametrize("fmt", ["csv", "tsv"])
def test_d371_object_store_writer_sftp_s3_ac1_ac2(fmt):
    """S3 / GCS / ADLS / SFTP / Email all encode through ObjectStoreEncoder."""
    from connectors.object_store_common import serialize_object_store_export

    export = serialize_object_store_export(
        key=f"out/data.{fmt}", mapped_rows=_rows_ac(), target_cols=["id", "note"],
        dest_types={"id": "TEXT", "note": "TEXT"},
    )
    try:
        body = export.read_all()
    finally:
        export.close()
    _assert_ac1_ac2(body, DELIMS[fmt], b"\n", f"object-store {fmt}")


@pytest.mark.parametrize("fmt", ["csv", "tsv"])
def test_d371_db_to_s3_fast_path_writer_ac1_ac2(tmp_path, fmt):
    from services.copy_s3_common import s3_write_delimited

    path = tmp_path / f"out.{fmt}"
    s3_write_delimited(str(path), ["id", "note"], _rows_ac(), DELIMS[fmt])
    _assert_ac1_ac2(path.read_bytes(), DELIMS[fmt], b"\n", f"S3 fast path {fmt}")


@pytest.mark.parametrize("fmt", ["csv", "tsv"])
def test_d371_format_converter_ac1_ac2(fmt):
    from services.format_converter import convert_rows

    body, _ = convert_rows(["id", "note"], [list(r) for r in _rows_ac()], source_format="csv", target_format=fmt)
    _assert_ac1_ac2(body, DELIMS[fmt], b"\n", f"format_converter {fmt}")


@pytest.fixture()
def console(monkeypatch, tmp_path):
    from fastapi.testclient import TestClient

    from services import connector_store
    from src.main import app

    monkeypatch.setenv("DATAFLOW_CONNECTOR_STORE", str(tmp_path / "connectors.json"))
    monkeypatch.setenv("DATAFLOW_CONNECTOR_STORE_BACKEND", "file")
    monkeypatch.setenv("DATAFLOW_EXPORTS_DIR", str(tmp_path / "exports"))
    connector_store._backend_choice = None
    db = tmp_path / "q.db"
    con = sqlite3.connect(db)
    con.execute("CREATE TABLE src (id TEXT, note TEXT)")
    con.executemany("INSERT INTO src VALUES (?, ?)", _rows_ac())
    con.commit()
    con.close()
    saved = connector_store.create_connector({
        "name": "D371 SQLite", "type": "sqlite", "role": "both",
        "connection_string": f"sqlite:///{db}", "workspace_id": "",
    })
    return TestClient(app), saved.id


@pytest.mark.parametrize("fmt", ["csv", "tsv"])
@pytest.mark.parametrize("full_population", [False, True], ids=["preview_export", "full_population_export"])
def test_d371_query_console_export_route_ac1_ac2(console, fmt, full_population):
    """POST /api/v1/query/export — the database -> file export a user downloads."""
    client, cid = console
    resp = client.post("/api/v1/query/export", json={
        "connector_id": cid, "query": "SELECT id, note FROM src ORDER BY CAST(id AS INTEGER)",
        "format": fmt, "full_population": full_population, "formula_protection": "off",
    })
    assert resp.status_code == 200, resp.text
    data = resp.json()
    assert data["success"] is True, data
    _assert_ac1_ac2(Path(data["path"]).read_bytes(), DELIMS[fmt], b"\r\n", f"query export {fmt} full={full_population}")


def test_d371_combine_file_set_keeps_tsv_dialect(tmp_path):
    """Multi-file overwrite pickup combines TSVs; comma-heavy TSV must not be re-sniffed as CSV."""
    from src.transfer.file_stream import combine_file_set

    a = tmp_path / "a.tsv"
    b = tmp_path / "b.tsv"
    a.write_bytes(b'id\tnote\n1\t"a,b,c"\n2\t""\n')
    b.write_bytes(b'id\tnote\n3\tx,y,z\n4\t\n')
    target = tmp_path / "combined"
    _name, counts = combine_file_set([(a, "a.tsv"), (b, "b.tsv")], target)
    assert counts == [2, 2]
    rows = _product_read(target.read_bytes(), ",")
    assert rows == [["id", "note"], ["1", "a,b,c"], ["2", ""], ["3", "x,y,z"], ["4", None]]


@pytest.mark.parametrize("fmt", ["csv", "tsv"])
@pytest.mark.parametrize("writer", ["file_export", "object_store"])
def test_d371_export_reingests_exactly_via_engine(engine, tmp_path, fmt, writer):
    """AC-2 with the product reader end to end: export -> ingest the file -> same values."""
    if writer == "file_export":
        from src.transfer.adapters import write_destination_file
        from src.transfer.models import EndpointConfig

        body, _n, _s = write_destination_file(
            EndpointConfig(kind="file_export", format=fmt),
            [{"id": rid, "note": v} for rid, v in _rows_ac()], ["id", "note"], source_format="csv",
        )
    else:
        from connectors.object_store_common import serialize_object_store_export

        export = serialize_object_store_export(
            key=f"o.{fmt}", mapped_rows=_rows_ac(), target_cols=["id", "note"],
            dest_types={"id": "TEXT", "note": "TEXT"},
        )
        body = export.read_all()
        export.close()
    result, rows = _ingest_to_sqlite(engine, tmp_path, body, f"rt.{fmt}")
    assert result.success is True, result.error
    assert rows == _rows_ac()


def test_d371_each_writer_ends_rows_with_its_documented_terminator(tmp_path):
    """R12: each writer ends rows with the terminator ``docs/migration-rules.md`` documents.

    Downloads (file_export, query export) are RFC 4180 CRLF; object-store
    destinations and the database-to-S3 fast paths are LF, as shipped. Changing
    a shipped terminator would break downstream loaders without fixing a value.
    """
    from connectors.object_store_common import serialize_object_store_export
    from services.copy_s3_common import s3_write_delimited
    from src.transfer.adapters import write_destination_file
    from src.transfer.models import EndpointConfig

    fe, _n, _s = write_destination_file(EndpointConfig(kind="file_export", format="tsv"),
                                        [{"id": "1", "note": "x"}], ["id", "note"], source_format="csv")
    ex = serialize_object_store_export(key="o.tsv", mapped_rows=[("1", "x")], target_cols=["id", "note"])
    ob = ex.read_all()
    ex.close()
    p = tmp_path / "f.tsv"
    s3_write_delimited(str(p), ["id", "note"], [("1", "x")], "\t")
    def term(body: bytes) -> bytes:
        return b"\r\n" if body.endswith(b"\r\n") else b"\n"

    got = {"file_export": term(fe), "object_store": term(ob), "s3_fast_path": term(p.read_bytes())}
    assert got == {"file_export": b"\r\n", "object_store": b"\n", "s3_fast_path": b"\n"}, got
    rules = (_API.parents[1] / "docs" / "migration-rules.md").read_text(encoding="utf-8")
    assert "end rows with LF" in rules and "end rows with CRLF" in rules


@pytest.mark.parametrize(
    "existing",
    [
        b'id\tnote\n1\t5" pipe\n2\t\n',          # pre-D371: raw mid-field quote, '' written bare
        b'id\tnote\n1\t"lead\n2\tplain\n',        # pre-D371 never-closed leading quote
    ],
    ids=["raw_mid_field_quote", "unbalanced_quote"],
)
def test_d371_append_onto_old_dialect_tsv_is_refused(existing):
    from connectors.object_store_common import ObjectStoreExport
    from connectors.object_store_incremental import ObjectMergeRefused, merge_object_bytes

    incoming = b'id\tnote\n3\t"q""uote"\n4\t""\n'

    class _Export:
        content_type = "text/tab-separated-values"

        def read_all(self):
            return incoming

        def close(self):
            pass

    with pytest.raises(ObjectMergeRefused):
        merged = merge_object_bytes(
            key="out/data.tsv", existing=existing, new_export=_Export(), target_cols=["id", "note"],
            dest_types=None, conflict_columns=None, strategy="concat", spill_max_size=1 << 20,
        )
        merged.close()
    del ObjectStoreExport


def test_d371_append_onto_old_dialect_tsv_reads_back_every_row():
    """Consequence check: if the append is not refused, the merged object must still read back exactly."""
    from connectors.object_store_incremental import ObjectMergeRefused, _delimited_concat

    existing = b'id\tnote\n1\t"lead\n2\tplain\n'   # pre-D371 writer: a leading-quote cell written raw
    incoming = b'id\tnote\n3\t"q""uote"\n4\t""\n'
    try:
        merged = _delimited_concat(existing, incoming, fmt="tsv")
    except ObjectMergeRefused:
        return
    rows = _product_read(merged, "\t")
    assert rows == [["id", "note"], ["1", '"lead'], ["2", "plain"], ["3", 'q"uote'], ["4", ""]], rows


def test_d371_s3_to_postgres_copy_accepts_product_quoted_tsv(monkeypatch):
    """Edge case: S3 -> PG COPY path accepts quoted TSV (no decline) and lands every AC value."""
    from connectors.object_store_common import serialize_object_store_export

    # \N text is quoted by the writer, but the fast path declines any \N byte (legacy NULL); drop it here
    # so this test isolates "quoted TSV is accepted" — the \N decline is a separate, documented rule.
    rows = [r for r in _rows_ac() if r[1] != "\\N"]
    export = serialize_object_store_export(key="o.tsv", mapped_rows=rows, target_cols=["id", "note"],
                                           dest_types={"id": "TEXT", "note": "TEXT"})
    body = export.read_all()
    export.close()
    sink = _s3_pg_fast_path(monkeypatch, body, "src.tsv", len(rows))
    assert "DELIMITER E'\\t'" in sink["copy_sql"] and "FORMAT csv" in sink["copy_sql"]
    assert sink["copy_text"].encode("utf-8") == body
    assert [tuple(r) for r in _pg_csv_parse(sink["copy_text"], "\t")] == rows
