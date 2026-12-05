"""Streaming file → database transfer for CSV, TSV, JSONL, NDJSON, JSON arrays,
Excel, Parquet, Avro, ORC, XML, YAML, and fixed-width.  Supports in-memory
``bytes`` as well as on-disk paths so billion-row files can be processed without
loading the whole payload into RAM.
"""

from __future__ import annotations

import csv
import gzip
import io
import itertools
import json
import logging
import os
import time
from services.brand_env import getenv_brand
import sys
import tempfile
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from functools import partial
from pathlib import Path
from typing import Any

from .job_quarantine import rebase_batch_rejects
from .models import EndpointConfig
from .type_mapper import ddl_carrier_type, ddl_type


def unique_preserve_warnings(items: list[str], *, limit: int = 10) -> list[str]:
    """Dedupe batch integrity warnings (identity / nearly-constant repeat every 20k)."""
    seen: set[str] = set()
    out: list[str] = []
    for raw in items:
        key = str(raw).strip()
        if not key or key in seen:
            continue
        seen.add(key)
        out.append(key)
        if len(out) >= limit:
            break
    return out

try:
    from services.checkpoint_service import Checkpoint, CheckpointService
    from services.error_handling import RetryBudget, with_retry
    from services.parallel_chunks import OrderedChunkRunner, shares_one_destination_connection
    from services.replay_safety import classify_replay_safety
    from services.resilience import adaptive_chunk_size
    from services.row_filter import apply_row_filter
    from services.transform_engine import (
        assumed_number_locale,
        date_locale_scoped,
        infer_date_locale,
        infer_number_locale,
        set_active_date_locale,
        set_active_number_locale,
    )
except ImportError:  # pragma: no cover - tests with api root on path
    from src.services.checkpoint_service import Checkpoint, CheckpointService
    from src.services.error_handling import RetryBudget, with_retry
    from src.services.parallel_chunks import OrderedChunkRunner, shares_one_destination_connection
    from src.services.replay_safety import classify_replay_safety
    from src.services.resilience import adaptive_chunk_size
    from src.services.row_filter import apply_row_filter
    from src.services.transform_engine import (
        assumed_number_locale,
        date_locale_scoped,
        infer_date_locale,
        infer_number_locale,
        set_active_date_locale,
        set_active_number_locale,
    )

_api_root = Path(__file__).resolve().parents[2]
if str(_api_root) not in sys.path:
    sys.path.insert(0, str(_api_root))

from connectors.writer_common import (
    CHUNK_SIZE,
    map_rows_for_fingerprint,
    resolve_target_columns,
    row_fingerprints,
    transform_error_policy_for_validation_mode,
)

from services.dest_precount import (
    PRECOUNT_KEY,
    begin_overwrite_source_keys,
    records_to_key_tuples,
    precount_table,
    stamp_overwrite_source_keys,
)
from services.dialect_profiles import schema_from_cfg
from services.primary_key import dest_is_key_addressed
from services.row_conservation import (
    CENSUS_KEY,
    census_for_duplicate_policy,
    KEY_ADDRESSED_KEY,
    KeyCensusAccumulator,
    observe_keyed_batch,
)
from services.excel_parser import (
    count_excel_rows,
    iter_excel_batches,
    parse_excel_preview,
    require_xlsx,
)
from services.read_options import ReadOptions
from services.reconciliation import (
    _TEXT_FAMILY_DDL_RE,
    FingerprintAccumulator,
)
from services.tabular_window import header_and_rows, row_to_record
from services.upload_limits import read_all_bounded
from services.value_serializer import payload_record_wire

try:
    from services.csv_profiler import (
        csv_header_names,
        detect_delimiter,
        detect_encoding,
    )
except ImportError:  # pragma: no cover - compatibility for tests with api root on PYTHONPATH
    from src.services.csv_profiler import (
        csv_header_names,
        detect_delimiter,
        detect_encoding,
    )

from .adapters import (
    WriteBatchBlocked,
    records_to_matrix,
    resolve_connector_config,
    resolve_dest_table,
)
from .stream import _declared_destination_key_columns, _write_batch

_EMPTY_INPUT_SHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"


def _checksum_without_fingerprints(
    *,
    source_rows: int,
    fingerprint_rows: int,
    writer_checksum: str,
) -> tuple[str, str]:
    if fingerprint_rows:
        return str(writer_checksum or ""), "inline_write_pass"
    if source_rows > 0 or writer_checksum == _EMPTY_INPUT_SHA256:
        return "", "source_reread_unavailable"
    if writer_checksum:
        return str(writer_checksum), "writer_last_batch"
    return "", "source_reread_unavailable"


def _resolve_file_stream_target_columns(
    dest_type: str, mappings: list[dict[str, Any]], column_types: dict[str, str]
) -> tuple[list[str], list[str]]:
    from connectors.destination_naming import writer_identifier

    return resolve_target_columns(
        mappings,
        column_types,
        preserve_case=True,
        table_exists=False if dest_type in ("s3", "gcs", "adls") else None,
        identifier=writer_identifier(dest_type, preserve_case=True),
        dest_db=dest_type,
    )


STREAMABLE_TYPES = {
    "csv", "tsv", "jsonl", "ndjson", "json", "excel", "parquet", "avro", "orc", "xml",
    "yaml", "fixed_width",
}
STREAM_THRESHOLD = int(getenv_brand("STREAM_FILE_ROWS", "1"))
FILE_SPILL_THRESHOLD = int(getenv_brand("FILE_SPILL_THRESHOLD", str(50 * 1024 * 1024)))
SPILL_DIR = getenv_brand("SPILL_DIR") or None
# File→Snowflake was 50× 20k reconnect+PUT cycles on a 1M CSV (~1 min/batch).
# COPY INTO wants fewer larger files; DB stream already reuses one session.
SNOWFLAKE_FILE_CHUNK_SIZE = int(getenv_brand("SNOWFLAKE_FILE_CHUNK_SIZE", "100000"))
SNOWFLAKE_FILE_BATCH_MEMORY = 32 * 1024 * 1024


def file_dest_batch_size(
    dest_type: str,
    *,
    avg_row_size: int,
    dest_host: str = "",
    dest_connection_string: str = "",
) -> int:
    """Rows per file-stream write. Snowflake COPY is not a 20k INSERT bind."""
    dest = (dest_type or "").strip().lower()
    row_bytes = max(1, int(avg_row_size or 100))
    if dest == "snowflake":
        cap = max(1, int(SNOWFLAKE_FILE_CHUNK_SIZE or 100_000))
        return adaptive_chunk_size(
            cap,
            row_bytes,
            max_size=cap,
            target_memory_bytes=SNOWFLAKE_FILE_BATCH_MEMORY,
        )
    target_memory_bytes = 64 * 1024 * 1024 if dest == "mongodb" else 8 * 1024 * 1024
    batch_size = adaptive_chunk_size(
        CHUNK_SIZE,
        row_bytes,
        max_size=CHUNK_SIZE,
        target_memory_bytes=target_memory_bytes,
    )
    try:
        from connectors.write_resilience import proxy_stream_batch_size
    except ImportError:
        proxy_stream_batch_size = None  # type: ignore
    if proxy_stream_batch_size is not None and dest not in {"snowflake"}:
        batch_size = proxy_stream_batch_size(
            dest_host,
            connection_string=dest_connection_string,
            default=batch_size,
        )
    return max(1, int(batch_size))


_JSONL_SCALAR_ERROR = (
    "JSONL record must be a JSON object; scalar records require an explicit "
    "normalization step to avoid silent data loss."
)


def _is_path(value: Any) -> bool:
    return isinstance(value, (str, os.PathLike))


def _xml_source(content: bytes | str | os.PathLike) -> bytes | Path:
    """XML readers take bytes or ``Path``; to them a ``str`` is document text.

    ``content`` here is either an in-memory payload or a filesystem path, and a
    path arrives as ``str`` (see ``prepare_stream_content``). Handed on
    unconverted it would be counted as though the path itself were the document.
    """
    return Path(os.fspath(content)) if _is_path(content) else bytes(content)


def _source_suffix(filename: str) -> str:
    name = os.path.basename(filename or "upload")
    _, ext = os.path.splitext(name)
    return ext or ".tmp"


def prepare_stream_content(
    content: bytes = b"",
    filename: str = "upload.csv",
    source_path: str = "",
) -> bytes | str:
    """Return the most efficient source reference for streaming.

    If an explicit ``source_path`` is provided and exists, it is used. It must
    resolve inside the upload/staging roots; anything else raises ``ValueError``.
    If ``content`` is larger than ``FILE_SPILL_THRESHOLD`` bytes, it is written
    to a temporary file and that path is returned so iteration can stream from
    disk.  Otherwise the original ``bytes`` payload is returned.
    """
    if source_path:
        from services.dataset_file import confine_source_path

        confined = confine_source_path(source_path)
        if confined.is_file():
            return str(confined)
    if not content:
        return content
    if len(content) <= FILE_SPILL_THRESHOLD:
        return content

    suffix = _source_suffix(filename)
    fd, path = tempfile.mkstemp(suffix=suffix, prefix="dataflow_spill_", dir=SPILL_DIR)
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(content)
    except Exception:
        os.close(fd)
        raise
    return path


def _is_gzip_bytes(sample: bytes) -> bool:
    return bool(sample) and sample[:2] == b"\x1f\x8b"


def _is_gzip_path(path: str | os.PathLike) -> bool:
    try:
        with open(path, "rb") as f:
            return f.read(2) == b"\x1f\x8b"
    except Exception:
        return False


def _first_bytes(content: bytes | str | os.PathLike, size: int = 8192) -> bytes:
    """Return a decompressed prefix for sniffing."""
    if _is_path(content):
        if _is_gzip_path(content):
            with gzip.open(content, "rb") as f:
                return f.read(size)
        with open(content, "rb") as f:
            return f.read(size)
    if isinstance(content, (bytes, bytearray)) and _is_gzip_bytes(content):
        with gzip.GzipFile(fileobj=io.BytesIO(content)) as f:
            return f.read(size)
    return bytes(content[:size])


def _open_binary(content: bytes | str | os.PathLike) -> Any:
    """Open a binary stream, transparently decompressing gzip payloads."""
    if _is_path(content):
        if _is_gzip_path(content):
            return gzip.open(content, "rb")
        return open(content, "rb")
    if isinstance(content, (bytes, bytearray)) and _is_gzip_bytes(content):
        return gzip.GzipFile(fileobj=io.BytesIO(content))
    return io.BytesIO(content)


@contextmanager
def _text_reader(content: bytes | str | os.PathLike, encoding: str | None = None, newline: str = ""):
    binary = _open_binary(content)
    text = None
    try:
        if encoding is None:
            encoding = detect_encoding(_first_bytes(content))
        text = io.TextIOWrapper(binary, encoding=encoding, errors="strict", newline=newline)
        yield text
    finally:
        if text is not None:
            try:
                text.close()
            except Exception as exc:
                logging.getLogger(__name__).debug("Exception suppressed: %s", exc, exc_info=exc)
        else:
            binary.close()


def _excel_preview(
    content: bytes | str | os.PathLike,
    preview_rows: int = 100,
    read_options: ReadOptions | None = None,
    declared_name: str | None = None,
) -> tuple[list[str], list[list[str]], int]:
    require_xlsx(declared_name or (content if _is_path(content) else None))
    return parse_excel_preview(content, preview_rows=preview_rows, options=read_options)


def _excel_batches(
    content: bytes | str | os.PathLike,
    chunk_size: int,
    read_options: ReadOptions | None = None,
    declared_name: str | None = None,
):
    require_xlsx(declared_name or (content if _is_path(content) else None))
    return iter_excel_batches(content, chunk_size, options=read_options)


def _excel_count(
    content: bytes | str | os.PathLike,
    read_options: ReadOptions | None = None,
    declared_name: str | None = None,
) -> int:
    require_xlsx(declared_name or (content if _is_path(content) else None))
    return count_excel_rows(content, options=read_options)


def supports_file_streaming(source_kind: str, filename: str, destination: EndpointConfig) -> bool:
    if source_kind != "file" or destination.kind != "database":
        return False
    try:
        from services.file_parser import FileParser
    except ImportError:  # pragma: no cover - compatibility for tests with api root on PYTHONPATH
        from src.services.file_parser import FileParser

    return FileParser.detect_file_type(filename) in STREAMABLE_TYPES


def peek_file_source(
    content: bytes | str | os.PathLike,
    filename: str,
    read_options: ReadOptions | None = None,
) -> tuple[list[str], dict[str, str], int, list[dict]]:
    """Return headers, inferred schema, total row count, and a sample of <=100 rows.

    Accepts either an in-memory ``bytes`` payload or an on-disk path so the
    whole file never has to be loaded at once.  Gzip-compressed payloads are
    decompressed on the fly.  ``read_options`` narrows the source window and
    must be the same window the batch iterator uses, or the profiled schema
    describes rows the writer never sends.

    The sample is on the transfer wire, like the batches: it is the Gate-8
    reconcile sample and the preflight sample of the rows the writer sends.
    """
    headers, schema, total, sample = _peek_parsed_file_source(
        content, filename, read_options
    )
    return headers, schema, total, [
        payload_record_wire(row) if isinstance(row, dict) else row for row in sample
    ]


def _peek_parsed_file_source(
    content: bytes | str | os.PathLike,
    filename: str,
    read_options: ReadOptions | None = None,
) -> tuple[list[str], dict[str, str], int, list[dict]]:
    try:
        from services.file_parser import FileParser
    except ImportError:  # pragma: no cover - compatibility for tests with api root on PYTHONPATH
        from src.services.file_parser import FileParser

    raw_bytes = content if isinstance(content, bytes) else b""
    file_type = FileParser.detect_file_type(filename, raw_bytes or None)

    if file_type in ("csv", "tsv"):
        # One codec pass for in-memory bytes and on-disk paths alike: a plain
        # ``csv.reader`` preview landed an unquoted empty (NULL) as '' in the
        # Gate-8 reconcile sample (CR-D125). Only the preview rows are kept.
        opts = read_options or ReadOptions()
        sample_bytes = _first_bytes(content)
        enc = opts.encoding or detect_encoding(sample_bytes)
        delim = opts.delimiter or detect_delimiter(
            sample_bytes.decode(enc, errors="replace")
        )
        preview_rows: list[list[str]] = []
        total = 0
        headers: list[str] = []
        with _text_reader(content, encoding=enc) as reader_file:
            # C04: preview sees the codec's cells — unquoted empty is None,
            # quoted "" is '' — so inferred schema and the write pass agree.
            from services.csv_codec import iter_csv_records

            headers, rows = header_and_rows(
                iter_csv_records(
                    reader_file,
                    delim,
                    empty_cell=str(getattr(opts, "empty_cell", "null") or "null"),
                    null_marker=str(getattr(opts, "null_marker", "") or ""),
                ),
                opts,
                header_names=csv_header_names,
                source_label="CSV",
            )
            if not headers:
                raise ValueError("CSV file has no header row")
            for row in rows:
                total += 1
                if len(preview_rows) < 100:
                    preview_rows.append(list(row))
        sample = [dict(zip(headers, row)) for row in preview_rows]
        schema = FileParser.infer_schema(sample, invalid_calendar_votes=True)
        return headers, schema, total, sample

    if file_type in ("jsonl", "ndjson"):
        sample_objs: list[dict] = []
        # Ordered union across the *entire* file — keys after sample window must not vanish.
        columns: dict[str, None] = {}
        total = 0
        with _text_reader(content) as reader_file:
            for line in reader_file:
                line = line.strip()
                if not line:
                    continue
                total += 1
                obj = _parse_jsonl_object(line, total)
                for k in obj.keys():
                    name = str(k).strip()
                    if name and name not in columns:
                        columns[name] = None
                if len(sample_objs) < 100:
                    sample_objs.append(obj)
        if total == 0:
            raise ValueError("JSONL file is empty")
        headers = list(columns.keys())
        schema = FileParser.infer_schema(sample_objs, invalid_calendar_votes=True, json_kinds=True)
        return headers, schema, total, sample_objs[:100]

    if file_type == "excel":
        headers, rows, total = _excel_preview(
            content,
            preview_rows=100,
            read_options=read_options,
            declared_name=filename,
        )
        if not headers:
            raise ValueError("Excel file has no header row")
        sample = [dict(zip(headers, row)) for row in rows[:100]]
        schema = FileParser.infer_schema(sample, invalid_calendar_votes=True)
        return headers, schema, total, sample

    if file_type == "parquet":
        import pyarrow.parquet as pq
        from services.arrow_schema import schema_from_arrow

        pf = pq.ParquetFile(content) if _is_path(content) else pq.ParquetFile(io.BytesIO(content))
        try:
            total = pf.metadata.num_rows
            headers = [str(c) for c in pf.schema_arrow.names]
            # Prefer writer schema over pandas sample inference (decimals, TZ, nested).
            schema = schema_from_arrow(pf.schema_arrow)
            # to_pylist keeps nested list/struct fidelity — never pandas (ndarray compare lies).
            sample: list[dict] = []
            for batch in pf.iter_batches(batch_size=100):
                sample.extend(batch.to_pylist())
                if len(sample) >= 100:
                    break
            sample = sample[:100]
        finally:
            pf.close()
        return headers, schema, total, sample

    if file_type == "orc":
        from pyarrow import orc
        from services.arrow_schema import schema_from_arrow

        if _is_path(content):
            table = orc.ORCFile(content).read()
        else:
            table = orc.read_table(io.BytesIO(content))
        headers = [str(name) for name in table.column_names]
        schema = schema_from_arrow(table.schema)
        total = int(table.num_rows)
        sample = table.slice(0, min(100, total)).to_pylist()
        return headers, schema, total, sample

    if file_type == "avro":
        import fastavro
        from services.avro_schema import schema_map_from_avro

        opener = open(content, "rb") if _is_path(content) else io.BytesIO(content)  # type: ignore[arg-type]
        try:
            reader = fastavro.reader(opener)
            writer_schema = getattr(reader, "writer_schema", None) or getattr(reader, "schema", None)
            schema = schema_map_from_avro(writer_schema) if writer_schema else {}
            sample: list[dict] = []
            total = 0
            for record in reader:
                total += 1
                if not isinstance(record, dict):
                    record = {"value": record}
                if len(sample) < 100:
                    sample.append(record)
                    for k in record.keys():
                        schema.setdefault(str(k), "TEXT")
            headers = list(schema.keys()) if schema else (
                sorted(sample[0].keys()) if sample else []
            )
        finally:
            opener.close()
        return headers, schema, total, sample

    if file_type == "json":
        from services.json_tabular import detect_ijson_records_prefix, load_json_records

        sample_objs: list[dict] = []
        columns: set[str] = set()
        total = 0
        head = _first_bytes(content, 65536)
        prefix = detect_ijson_records_prefix(head)
        if prefix:
            try:
                import ijson  # noqa: F401  # optional dependency availability check
            except ImportError:
                prefix = None
        if prefix:
            with _open_binary(content) as bio:
                from services.json_tabular import ijson_items_exact

                for obj in ijson_items_exact(bio, prefix):
                    if not isinstance(obj, dict):
                        continue
                    total += 1
                    columns.update(obj.keys())
                    if len(sample_objs) < 100:
                        sample_objs.append(obj)
        else:
            raw = content if isinstance(content, (bytes, bytearray)) else None
            if raw is None:
                with _open_binary(content) as bio:
                    raw = read_all_bounded(bio)
            records = load_json_records(bytes(raw))
            total = len(records)
            sample_objs = [r for r in records[:100] if isinstance(r, dict)]
            for obj in records:
                if isinstance(obj, dict):
                    columns.update(obj.keys())
        if total == 0:
            raise ValueError(
                "JSON file has no object rows. Use an array of objects "
                '[{...}], a wrapper like {"data":[{...}]}, or a single object record.'
            )
        headers = sorted(columns)
        schema = FileParser.infer_schema(sample_objs, invalid_calendar_votes=True, json_kinds=True)
        return headers, schema, total, sample_objs[:100]

    if file_type == "xml":
        from services.dest_precount import UnmeasuredArtifact
        from services.file_parser import count_xml_records, iter_xml_dicts

        xml_src = _xml_source(content)
        total = count_xml_records(xml_src)
        if total is None:
            raise ValueError(
                "XML document is unmeasured — sibling collections or document XML "
                "cannot be streamed. Use a unique repeating list-of-object."
            )
        sample_objs: list[dict] = []
        columns: dict[str, None] = {}
        try:
            for rec in iter_xml_dicts(xml_src):
                if not isinstance(rec, dict):
                    continue
                for key in rec:
                    name = str(key).strip()
                    if name and name not in columns:
                        columns[name] = None
                if len(sample_objs) < 100:
                    sample_objs.append(rec)
                if len(sample_objs) >= 100:
                    break
        except UnmeasuredArtifact as exc:
            raise ValueError(f"XML document is unmeasured ({exc})") from exc
        if total == 0:
            raise ValueError("XML file has no record rows")
        headers = list(columns.keys())
        schema = FileParser.infer_schema(sample_objs, invalid_calendar_votes=True)
        return headers, schema, int(total), sample_objs[:100]

    if file_type == "yaml":
        from services.yaml_tabular import YAMLTabularError, count_yaml_records, iter_yaml_dicts

        enc = (read_options.encoding if read_options else "") or "utf-8"
        src = _xml_source(content)
        total = count_yaml_records(src, encoding=enc)
        if total is None:
            raise ValueError(
                "YAML document is unmeasured — use a sequence of flat mappings "
                "(or a single-list wrapper). Nested cells and aliases are refused."
            )
        sample_objs = []
        columns: dict[str, None] = {}
        try:
            for rec in iter_yaml_dicts(src, encoding=enc):
                if not isinstance(rec, dict):
                    continue
                for key in rec:
                    name = str(key).strip()
                    if name and name not in columns:
                        columns[name] = None
                if len(sample_objs) < 100:
                    sample_objs.append(rec)
                if len(sample_objs) >= 100:
                    break
        except YAMLTabularError as exc:
            raise ValueError(str(exc)) from exc
        if total == 0:
            raise ValueError("YAML file has no record rows")
        headers = list(columns.keys())
        schema = FileParser.infer_schema(sample_objs, invalid_calendar_votes=True)
        return headers, schema, int(total), sample_objs[:100]

    if file_type == "fixed_width":
        from services.fixed_width_layout import (
            FixedWidthError,
            count_fixed_width_records,
            iter_fixed_width_dicts,
        )

        enc = (read_options.encoding if read_options else "") or "utf-8"
        layout = read_options.fixed_width_layout if read_options else ()
        src = _xml_source(content)
        total = count_fixed_width_records(src, layout, encoding=enc)
        if total is None:
            raise ValueError(
                "Fixed-width file is unmeasured — declare read_options."
                "fixed_width_layout, a sidecar .layout.json, or a #layout: header"
            )
        sample_objs = []
        columns: dict[str, None] = {}
        try:
            for rec in iter_fixed_width_dicts(src, layout, encoding=enc):
                if not isinstance(rec, dict):
                    continue
                for key in rec:
                    name = str(key).strip()
                    if name and name not in columns:
                        columns[name] = None
                if len(sample_objs) < 100:
                    sample_objs.append(rec)
                if len(sample_objs) >= 100:
                    break
        except FixedWidthError as exc:
            raise ValueError(str(exc)) from exc
        if total == 0:
            raise ValueError("Fixed-width file has no record rows")
        headers = list(columns.keys())
        schema = FileParser.infer_schema(sample_objs, invalid_calendar_votes=True)
        return headers, schema, int(total), sample_objs[:100]

    raise ValueError(f"File type '{file_type}' does not support streaming ingest")


def _parse_jsonl_object(line: str, line_no: int) -> dict:
    """One JSONL object. Numbers use json_loads_exact, not stdlib float()."""
    from services.value_serializer import json_loads_exact

    try:
        obj = json_loads_exact(line)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Invalid JSONL on line {line_no}: {exc}") from exc
    if not isinstance(obj, dict):
        raise ValueError(_JSONL_SCALAR_ERROR)
    return obj


def _iter_csv_batches(
    content: bytes | str | os.PathLike,
    chunk_size: int,
    read_options: ReadOptions | None = None,
    *,
    nulled: list[int] | None = None,
):
    opts = read_options or ReadOptions()
    sample_bytes = _first_bytes(content)
    enc = opts.encoding or detect_encoding(sample_bytes)
    sample = sample_bytes.decode(enc, errors="replace")
    delim = opts.delimiter or detect_delimiter(sample)
    with _text_reader(content, encoding=enc, newline="") as reader_file:
        # Header, preamble, blank-line and head/tail rules live in one place, so
        # the rows streamed here are exactly the rows count_csv_rows counted.
        # C04: the codec decodes cells — an unquoted empty field is already
        # None (SQL NULL) and a quoted "" is '' here, on every engine.
        from services.csv_codec import iter_csv_records

        headers, rows = header_and_rows(
            iter_csv_records(
                reader_file,
                delim,
                empty_cell=str(getattr(opts, "empty_cell", "null") or "null"),
                nulled=nulled,
                null_marker=str(getattr(opts, "null_marker", "") or ""),
            ),
            opts,
            header_names=csv_header_names,
            source_label="CSV",
        )
        if not headers:
            return
        batch: list[dict] = []
        for row in rows:
            record = row_to_record(
                headers, row, source_label="CSV row", missing=None
            )
            batch.append(record)
            if len(batch) >= chunk_size:
                yield batch
                batch = []
        if batch:
            yield batch


def _iter_jsonl_batches(
    content: bytes | str | os.PathLike,
    chunk_size: int,
):
    with _text_reader(content) as reader_file:
        batch: list[dict] = []
        line_no = 0
        for line in reader_file:
            line = line.strip()
            if not line:
                continue
            line_no += 1
            obj = _parse_jsonl_object(line, line_no)
            batch.append(obj)
            if len(batch) >= chunk_size:
                yield batch
                batch = []
        if batch:
            yield batch


def _iter_json_array_batches(
    content: bytes | str | os.PathLike,
    chunk_size: int,
):
    from services.json_tabular import iter_json_record_dicts

    for batch in iter_json_record_dicts(_open_binary, content, chunk_size=chunk_size):
        yield list(batch)


def _batch_iterator_for_type(
    file_type: str,
    content: bytes | str | os.PathLike,
    batch_size: int,
    read_options: ReadOptions | None = None,
    declared_name: str | None = None,
    *,
    nulled: list[int] | None = None,
):
    """Return a fresh batch iterator for the given file type.

    Used to re-scan a file from the beginning (e.g. on resume) without mutating
    the primary streaming iterator.  Accepts either ``bytes`` or an on-disk path.
    ``declared_name`` is the operator/remote filename — object-store spill is
    ``.tmp``. Excel reads the bytes, so a BIFF workbook and a renamed
    ``.xlsx`` both load; the cache suffix does not choose the format.

    Records come out on the transfer wire: parsed text that spells a wire
    sentinel is escaped here, once, as the SQL readers do (D121).
    """
    batches = _parsed_batches_for_type(
        file_type,
        content,
        batch_size,
        read_options,
        declared_name,
        nulled=nulled,
    )
    return (
        [payload_record_wire(r) if isinstance(r, dict) else r for r in batch]
        for batch in batches
    )


def _parsed_batches_for_type(
    file_type: str,
    content: bytes | str | os.PathLike,
    batch_size: int,
    read_options: ReadOptions | None = None,
    declared_name: str | None = None,
    *,
    nulled: list[int] | None = None,
):
    if file_type in ("csv", "tsv"):
        return _iter_csv_batches(
            content, batch_size, read_options=read_options, nulled=nulled
        )
    if file_type == "json":
        return _iter_json_array_batches(content, batch_size)
    if file_type == "jsonl" or file_type == "ndjson":
        return _iter_jsonl_batches(content, batch_size)
    if file_type == "excel":
        return _excel_batches(
            content,
            batch_size,
            read_options=read_options,
            declared_name=declared_name,
        )
    if file_type == "parquet":
        import pyarrow.parquet as pq

        pf = pq.ParquetFile(content) if _is_path(content) else pq.ParquetFile(io.BytesIO(content))

        def _parquet_batches():
            batch: list[dict] = []
            try:
                for record_batch in pf.iter_batches(batch_size=batch_size):
                    # Arrow → pylist preserves nested types; pandas path fails on arrays.
                    for record in record_batch.to_pylist():
                        batch.append(record)
                        if len(batch) >= batch_size:
                            yield batch
                            batch = []
                if batch:
                    yield batch
            finally:
                pf.close()

        return _parquet_batches()
    if file_type == "orc":
        from pyarrow import orc

        if _is_path(content):
            table = orc.ORCFile(content).read()
        else:
            table = orc.read_table(io.BytesIO(content))

        def _orc_batches():
            batch: list[dict] = []
            for start in range(0, table.num_rows, batch_size):
                chunk = table.slice(start, min(batch_size, table.num_rows - start)).to_pylist()
                batch.extend(chunk)
                while len(batch) >= batch_size:
                    yield batch[:batch_size]
                    batch = batch[batch_size:]
            if batch:
                yield batch

        return _orc_batches()
    if file_type == "avro":
        import fastavro

        def _avro_batches():
            opener = open(content, "rb") if _is_path(content) else io.BytesIO(content)  # type: ignore[arg-type]
            try:
                reader = fastavro.reader(opener)
                batch: list[dict] = []
                for record in reader:
                    if not isinstance(record, dict):
                        record = {"value": record}
                    batch.append(record)
                    if len(batch) >= batch_size:
                        yield batch
                        batch = []
                if batch:
                    yield batch
            finally:
                opener.close()

        return _avro_batches()
    if file_type == "xml":
        from services.file_parser import iter_xml_dicts

        def _xml_batches():
            batch: list[dict] = []
            for rec in iter_xml_dicts(_xml_source(content)):
                if not isinstance(rec, dict):
                    continue
                batch.append(rec)
                if len(batch) >= batch_size:
                    yield batch
                    batch = []
            if batch:
                yield batch

        return _xml_batches()
    if file_type == "yaml":
        from services.yaml_tabular import iter_yaml_dicts

        enc = (read_options.encoding if read_options else "") or "utf-8"

        def _yaml_batches():
            batch: list[dict] = []
            for rec in iter_yaml_dicts(_xml_source(content), encoding=enc):
                if not isinstance(rec, dict):
                    continue
                batch.append(rec)
                if len(batch) >= batch_size:
                    yield batch
                    batch = []
            if batch:
                yield batch

        return _yaml_batches()
    if file_type == "fixed_width":
        from services.fixed_width_layout import iter_fixed_width_dicts

        enc = (read_options.encoding if read_options else "") or "utf-8"
        layout = read_options.fixed_width_layout if read_options else ()

        def _fwf_batches():
            batch: list[dict] = []
            for rec in iter_fixed_width_dicts(
                _xml_source(content), layout, encoding=enc
            ):
                if not isinstance(rec, dict):
                    continue
                batch.append(rec)
                if len(batch) >= batch_size:
                    yield batch
                    batch = []
            if batch:
                yield batch

        return _fwf_batches()
    raise ValueError(f"File type '{file_type}' does not support streaming ingest")


def file_empty_cell_bind(value: Any, carrier: str, *, empty_cell: str = "null") -> Any:
    """C04/X-87/X-88: one empty-file-cell rule for every engine and column.

    The CSV codec already lands an *unquoted* empty field as ``None`` and a
    quoted ``""`` as ``''`` (with ``empty_cell='keep'`` an unquoted empty is
    ``''`` too). What reaches this bind is therefore a real empty string or a
    non-CSV ``''`` (JSON/Excel): a text-family carrier keeps ``''``; a
    non-text column still lands NULL — ``''`` is never a number.
    """
    if value is None or value != "":
        return value
    carrier_text = str(carrier or "").strip()
    if _TEXT_FAMILY_DDL_RE.match(carrier_text):
        return ""
    # SQL Server JSON is an NVARCHAR. A quoted ``""`` stays an empty string;
    # the unquoted empty field is already None (D297). A number still cannot
    # store ``''``.
    folded = carrier_text.lower()
    if folded.startswith("nvarchar") or folded == "json":
        return ""
    return None


def _apply_empty_cell_rule(
    batch: list, carriers: dict, counter: list[int]
) -> list:
    """Rewrite ``''`` → ``None`` on non-text carriers, counting the cells."""
    for row in batch:
        if not isinstance(row, dict):
            continue
        for name, value in row.items():
            bound = file_empty_cell_bind(value, str(carriers.get(name) or ""))
            if bound is not value:
                row[name] = bound
                counter[0] += 1
    return batch


_COMBINABLE_FILE_TYPES = frozenset({"csv", "tsv", "jsonl", "ndjson"})


def combine_file_set(
    sources: list[tuple[Path, str]], target: Path
) -> tuple[str, list[int]]:
    """Write several picked files as one source file.

    Returns the name the combined file reads as and each source's row count.

    A multi-file overwrite is one logical source. Loading it as one file is
    what makes the run atomic: one staged write, one swap, one Gate-8
    population. Per-file loads each re-ran the overwrite, so only the last
    file survived (D34). CSV/TSV cells pass through the C04 codec (NULL vs
    ``''`` intact) under one header; JSONL lines are concatenated. A
    format that cannot be joined refuses rather than loading a fraction.
    """
    try:
        from services.file_parser import FileParser
    except ImportError:  # pragma: no cover - api root on PYTHONPATH in tests
        from src.services.file_parser import FileParser

    types = {FileParser.detect_file_type(name) for _path, name in sources}
    file_type = types.pop() if len(types) == 1 else ""
    if file_type not in _COMBINABLE_FILE_TYPES:
        names = ", ".join(name for _path, name in sources)
        raise ValueError(
            f"A full-refresh overwrite of several files ({names}) loads them as "
            "one source, which needs CSV, TSV or JSONL files of one format. "
            "Narrow the pattern to one file, or use an append sync mode."
        )
    first_name = sources[0][1]
    stem = first_name.rsplit("/", 1)[-1].split(".", 1)[0] or "pickup"
    counts: list[int] = []
    if file_type in ("jsonl", "ndjson"):
        with open(target, "w", encoding="utf-8", newline="\n") as out:
            for path, _name in sources:
                count = 0
                with _text_reader(path) as reader_file:
                    for line in reader_file:
                        if line.strip():
                            out.write(line.rstrip("\r\n") + "\n")
                            count += 1
                counts.append(count)
        return f"{stem}.jsonl", counts

    from services.csv_codec import (
        RECORD_TERMINATOR,
        csv_cell_encode,
        format_csv_row,
        iter_csv_records,
    )

    header: list[str] | None = None
    with open(target, "w", encoding="utf-8", newline="") as out:
        for path, name in sources:
            sample = _first_bytes(path)
            enc = detect_encoding(sample)
            delim = detect_delimiter(sample.decode(enc, errors="replace"))
            with _text_reader(path, encoding=enc, newline="") as reader_file:
                headers, rows = header_and_rows(
                    iter_csv_records(reader_file, delim),
                    ReadOptions(),
                    header_names=csv_header_names,
                    source_label="CSV",
                )
                if header is None:
                    header = list(headers)
                    out.write(format_csv_row(header) + RECORD_TERMINATOR)
                elif list(headers) != header:
                    raise ValueError(
                        f"{name} has columns {list(headers)} but {first_name} has "
                        f"{header}; files loaded as one overwrite source need one "
                        "header."
                    )
                count = 0
                for row in rows:
                    out.write(format_csv_row([csv_cell_encode(c) for c in row]) + RECORD_TERMINATOR)
                    count += 1
                counts.append(count)
    return f"{stem}.csv", counts


def iter_source_rows(
    content: bytes | str | os.PathLike,
    filename: str,
    batch_size: int = 50_000,
    read_options: ReadOptions | None = None,
) -> Iterator[dict]:
    """Yield every source row of a streamable file as a dict.

    A second read-only pass over the same bytes/path the write path streams, so
    a pre-write check (population fit, for example) can decide the whole source
    without materializing it. Raises for a file type that does not support
    streaming ingest — the caller decides whether that is fatal.
    """
    try:
        from services.file_parser import FileParser
    except ImportError:  # pragma: no cover - api root on PYTHONPATH in tests
        from src.services.file_parser import FileParser

    raw_bytes = content if isinstance(content, bytes) else b""
    file_type = FileParser.detect_file_type(filename, raw_bytes or None)
    for batch in _batch_iterator_for_type(
        file_type, content, batch_size, read_options, declared_name=filename
    ):
        for row in batch:
            if isinstance(row, dict):
                yield row


def should_stream_file(
    content: bytes | str | os.PathLike,
    filename: str,
    destination: EndpointConfig,
    read_options: ReadOptions | None = None,
) -> bool:
    if not supports_file_streaming("file", filename, destination):
        return False
    if _is_path(content):
        return True
    if STREAM_THRESHOLD <= 1 and content:
        return True
    if not content:
        return False
    try:
        _, _, total, _ = peek_file_source(content, filename, read_options)
        return total >= STREAM_THRESHOLD
    except Exception:
        return False


def _stamp_reconcile_sample_locale(
    dest_summary: dict[str, Any], number_locale: str
) -> None:
    """Name the number locale the writer bound the Gate-8 sample's cells under.

    The file route's ``reconcile_sample`` is the reader's parse output: raw
    CSV text such as ``"1,234"``, not the writer's canonical ``1234`` (the
    writer's target-space sample is dropped, D184). Gate-8 replays each
    mapping's transform on those cells, so it must replay it under the locale
    the writer used; under WIRE a lone group is ambiguous, ``decimal`` refuses
    it, and the source side fingerprints NULL against a faithful ``1234``.
    """
    if number_locale and dest_summary.get("reconcile_sample"):
        dest_summary["number_locale"] = str(number_locale)


def _stash_file_reconcile_sample(
    dest_summary: dict[str, Any],
    sample_rows: list[dict],
    *,
    source_filter: dict[str, Any] | None,
    incremental: bool,
    cursor_key: str,
    cursor_source_col: str,
    watermark: str | None,
    cursor_pk_source: str,
    pk_target_cols: list[str],
    cursor_type: str = "",
    tie_rescue: Any = None,
    delta_sample: list[dict] | None = None,
) -> None:
    """Stash a bounded sample so append/incremental Gate-8 can key-align.

    ``delta_sample``: the first rows the write's own bound kept. The peek is
    the file's first rows; when the delta is all further down (a large file
    that grew at its end) the bounded peek is empty, and Gate-8 refused a
    correct append as "no source sample" (round 12).

    Incremental COPY returns count tokens, not a value digest. Without this
    stash Gate-8 refuses a correct load as ``no reconcile_sample``. The row
    path and the COPY fast path must share this helper.
    """
    if dest_summary.get("reconcile_sample") or not (sample_rows or delta_sample):
        return
    from services.sync_cursor import cursor_value_coercer, records_after_watermark, watermark_tie_rescue

    from .file_tie_rescue import replay_tie_rescue

    filtered_sample = sample_rows
    if source_filter:
        filtered_sample = apply_row_filter(sample_rows, source_filter)
    if incremental and cursor_key:
        with watermark_tie_rescue(replay_tie_rescue(tie_rescue)):
            filtered_sample = records_after_watermark(
                list(filtered_sample or []),
                cursor_source_col,
                watermark,
                primary_key=cursor_pk_source,
                coerce=cursor_value_coercer(cursor_type),
            )[0]
    if not filtered_sample and delta_sample:
        filtered_sample = list(delta_sample)
    dest_summary["reconcile_sample"] = (filtered_sample or [])[:50]
    if (
        len(pk_target_cols) == 1
        and not dest_summary.get("written_ids")
        and filtered_sample
    ):
        from connectors.writer_common import written_ids_from_mapped_rows

        dest_summary["written_ids"] = written_ids_from_mapped_rows(
            list(filtered_sample),
            list(filtered_sample[0].keys()) if filtered_sample else [],
            pk_target_cols,
        )


def fingerprint_parsed_file(
    *,
    file_type: str,
    content: bytes | str | os.PathLike,
    filename: str,
    batch_size: int,
    read_options: ReadOptions | None,
    columns: list[str],
    mappings: list[dict],
    target_cols: list[str],
    column_types: dict[str, str],
    fingerprint_dest_types: dict[str, str],
    dest_type: str,
    error_policy: str,
    pk_target_cols: list[str] | None,
    source_filter: dict[str, Any] | None = None,
    incremental: bool = False,
    cursor_source_col: str = "",
    watermark: str | None = None,
    cursor_pk_source: str = "",
    shape_recipe: Any = None,
    use_source_spool: bool = False,
    dest_extra: dict[str, Any] | None = None,
    duplicate_policy: str = "",
    workspace_id: str = "",
    keep_last_key: list[str] | None = None,
    destination: Any = None,
    tie_rescue: Any = None,
) -> tuple[FingerprintAccumulator, int]:
    """Second parse of a file the writer already consumed.

    Same filter, watermark, recipe, and remap as the write. The accumulator
    is not digested here — the caller aligns identity, then digests.
    """
    full_iter = _batch_iterator_for_type(
        file_type, content, batch_size, read_options, declared_name=filename
    )
    if source_filter:
        full_iter = (apply_row_filter(batch, source_filter) for batch in full_iter)
    if keep_last_key:
        # The write collapsed in-file copies to the last per key; so does the re-read.
        from services.duplicate_policy import iter_keep_last

        from services.dedupe_equality import DESTINATION, equality_choice

        # Under dedupe_key_equality=destination the re-read merges the same keys (D402).
        route = dict(getattr(destination, "extra", None) or dest_extra or {})
        merged = equality_choice(route) == DESTINATION
        full_iter = iter_keep_last(
            full_iter, list(keep_last_key), destination=destination if merged else None,
            mappings=mappings, extras=(route,),
        )
    if incremental and cursor_source_col:
        from services.sync_cursor import cursor_value_coercer, records_after_watermark, watermark_tie_rescue

        from .file_tie_rescue import replay_tie_rescue

        # The same reading of a cell as the write's bound (review H-1), and the
        # same held rows at the mark's tie (round 11: replayed, not asked again).
        coerce = cursor_value_coercer(column_types.get(cursor_source_col))
        replay = replay_tie_rescue(tie_rescue)

        def _bounded(batches: Any) -> Any:
            for batch in batches:
                with watermark_tie_rescue(replay):
                    out = records_after_watermark(
                        list(batch or []), cursor_source_col, watermark, primary_key=cursor_pk_source, coerce=coerce,
                    )[0]
                yield out

        full_iter = _bounded(full_iter)
    if shape_recipe is not None:
        from services.shape_apply import ShapeRunner

        shape_runner = ShapeRunner(shape_recipe, workspace_id=workspace_id)
        shaped_iter = shape_runner.batches(full_iter)

        def _with_shape_drain():
            yield from shaped_iter
            # Buffering steps (dedupe keep-last, aggregate, sort, rank) emit
            # only once the population is read — the file's last batch is it.
            tail = shape_runner.drain()
            if tail:
                yield tail

        full_iter = _with_shape_drain()

    accumulator = FingerprintAccumulator()
    from services.policy_verification import PolicyFingerprintBook

    fingerprint_book = PolicyFingerprintBook(duplicate_policy, list(pk_target_cols or []))
    source_rows = 0
    pk_cols = list(pk_target_cols or [])
    for batch in full_iter:
        if not batch:
            continue
        if use_source_spool:
            from connectors.engine_record_spill import (
                spill_engine_write_records,
            )

            headers = columns or (list(batch[0].keys()) if batch else [])
            spill = spill_engine_write_records(
                batch,
                headers,
                mappings,
                extra=dest_extra or {},
                clear_records=True,
            )
            try:
                source_rows += spill.unexpanded_row_count
                from connectors.engine_record_spill import iter_mapped_fingerprints_from_spool

                paired = list(
                    iter_mapped_fingerprints_from_spool(
                        spill.spool,
                        mappings,
                        target_cols,
                        headers=list(getattr(spill.spool, "headers", None) or columns or []),
                        column_types=column_types,
                        dest_db_type=dest_type,
                        dest_types=fingerprint_dest_types,
                        error_policy=error_policy,
                        destination_pk_columns=pk_cols or None,
                        empty_cells_as_null=True,
                    )
                )
                if paired:
                    fingerprint_book.add(
                        [row for row, _fp in paired],
                        [fp for _row, fp in paired],
                        columns=target_cols,
                    )
            finally:
                spill.close()
        else:
            headers, data_rows = records_to_matrix(batch, columns)
            source_rows += len(data_rows)
            mapped_rows, _rejected = map_rows_for_fingerprint(
                headers=headers,
                data_rows=data_rows,
                mappings=mappings,
                target_cols=target_cols,
                column_types=column_types,
                error_policy=error_policy,
                dest_types=fingerprint_dest_types,
                preserve_case=True,
                dest_kind=dest_type,
                destination_pk_columns=pk_cols or None,
                empty_cells_as_null=True,
            )
            if mapped_rows:
                fingerprint_book.add(
                    mapped_rows,
                    row_fingerprints(
                        mapped_rows,
                        target_cols,
                        dest_db_type=dest_type,
                        dest_types=fingerprint_dest_types,
                    ),
                    columns=target_cols,
                )
    fingerprint_book.flush(accumulator)
    return accumulator, source_rows


def _file_route_versions(
    *,
    file_type: str,
    dest_type: str,
    dest_server: str = "",
) -> dict[str, str]:
    from services.connector_versions import capture_route_versions

    return capture_route_versions(
        source_file_type=file_type,
        dest_type=dest_type,
        dest_server=dest_server,
    )


def _maybe_upgrade_copy_reread(dest_summary: dict[str, Any], **scan_kwargs: Any) -> None:
    """Second parse for the CSV COPY fast path.

    COPY already fingerprinted mapped rows and closed that accumulator. The
    identity digest rides on ``source_snapshot``. Upgrade to ``source_reread``
    only when the second parse's identity and value digests match. A
    disagreement leaves the write-pass digest in place so Gate-8 still
    compares the bytes COPY hashed, and records why alignment failed.
    """
    from services.source_reread import align_identity_digests, should_reread_file_source

    if not should_reread_file_source(
        file_type=str(scan_kwargs.get("file_type") or ""),
        dest_type=str(scan_kwargs.get("dest_type") or ""),
        incremental=bool(scan_kwargs.get("incremental")),
        partial_write_pass=False,
    ):
        dest_summary["source_independently_reread"] = False
        dest_summary["identity_hash_aligned"] = False
        return
    snapshot = dest_summary.get("source_snapshot")
    snapshot = snapshot if isinstance(snapshot, dict) else {}
    stored_identity = str(snapshot.get("write_pass_identity_digest") or "")
    stored_rows = int(snapshot.get("write_pass_fingerprint_rows") or 0)
    write_pass_value = str(dest_summary.get("checksum") or "")
    if not stored_identity or stored_rows <= 0 or not write_pass_value:
        dest_summary["identity_hash_aligned"] = False
        dest_summary["identity_alignment"] = {"reason": "identity_digest_missing"}
        return
    try:
        reread, _rows = fingerprint_parsed_file(**scan_kwargs)
    except Exception as exc:
        logging.getLogger(__name__).warning(
            "CSV COPY source re-read failed: %s", exc, exc_info=exc
        )
        dest_summary["identity_hash_aligned"] = False
        dest_summary["identity_alignment"] = {"reason": "reread_failed"}
        return
    reread_identity = reread.identity_digest()
    reread_rows = int(reread.total)
    reread_value = reread.digest() if reread.total else ""
    alignment = align_identity_digests(
        write_pass_identity_digest=stored_identity,
        reread_identity_digest=reread_identity,
        write_pass_rows=stored_rows,
        reread_rows=reread_rows,
        write_pass_value_digest=write_pass_value,
        reread_value_digest=reread_value,
    )
    dest_summary["identity_alignment"] = alignment
    dest_summary["identity_hash_aligned"] = bool(alignment["identity_hash_aligned"])
    if alignment["identity_hash_aligned"] and reread_value:
        dest_summary["checksum"] = reread_value
        dest_summary["checksum_mode"] = "source_reread"
        dest_summary["source_independently_reread"] = True
        dest_summary["checksum_note"] = (
            "Independent file re-read after CSV COPY. "
            "Identity and value digests match the write-pass fingerprints."
        )
        return
    dest_summary["source_independently_reread"] = False
    dest_summary["checksum_note"] = (
        "File re-read did not align with the COPY write-pass fingerprints "
        f"({alignment.get('reason')}). Write-pass digest kept."
    )


def _kept_table_carriers(
    live_dest_types: dict[str, str] | None,
    target_cols: list[str],
    dest_type: str,
    sync_mode: str,
    widened: set[str] | frozenset[str] = frozenset(),
) -> dict[str, str]:
    """Live column types of a table the run writes into and keeps.

    The writer binds every row against the column that is there (PostgreSQL
    overwrite empties the table, it does not recreate it), so Gate-8 has to
    hash on that carrier too. A plan type inferred from the file ('VARCHAR' for
    a column with one 'abc') hashed '1' against the stored NUMERIC(10,2) '1.00'
    and failed a correct load after the overwrite (QA C2-neighbour review).
    A recreating engine's table is replaced, so its live types are not used,
    and a column with an approved ``dest_widen`` stamp (``widened``) is ALTERed
    to its stamped type before rows bind, so that type is the carrier.
    """
    if not live_dest_types:
        return {}
    from services.db_type_utils import dest_schema_is_recreated_on_overwrite
    from services.sync_cursor import is_overwrite_sync

    if is_overwrite_sync(sync_mode) and dest_schema_is_recreated_on_overwrite(dest_type):
        return {}
    lowered = {str(k).lower(): str(v) for k, v in live_dest_types.items() if v}
    skip = {str(c).lower() for c in widened}
    return {
        c: lowered[c.lower()]
        for c in target_cols
        if c.lower() in lowered and c.lower() not in skip
    }


#: What the run knows about the file it loaded (``services.file_load_ledger``).
_FILE_IDENTITY_KEYS = (
    "file_digest", "file_route_key", "file_checksum_changed", "file_change_reread", "file_change_reread_declined",
)


def _keep_file_identity(dest_summary: dict[str, Any], identity: dict[str, Any]) -> None:
    for key, value in identity.items():
        dest_summary.setdefault(key, value)


@date_locale_scoped  # the order this file's dates settle is this load's, never the caller's next read
def stream_file_to_database(
    content: bytes | str | os.PathLike,
    filename: str,
    destination: EndpointConfig,
    mappings: list[dict],
    schema: dict[str, str],
    on_checkpoint: Callable[..., None] | None = None,
    *,
    sync_mode: str = "full_refresh_append",
    stream_contracts: list[dict] | None = None,
    job_id: str | None = None,
    checkpoint: Checkpoint | None = None,
    checkpoint_service: CheckpointService | None = None,
    retry_budget: RetryBudget | None = None,
    backfill_new_fields: bool = False,
    validation_mode: str = "strict",
    source_filter: dict[str, Any] | None = None,
    skip_preflight: bool = False,
    date_locale: str = "",
    number_locale: str = "",
    read_options: ReadOptions | None = None,
    shape_runner: Any = None,
    duplicate_policy: str = "",
    file_identity: dict[str, Any] | None = None,
    fingerprint_sink: Any = None,
    live_dest_types: dict[str, str] | None = None,
) -> tuple[int, list[str], dict[str, Any], list[str]]:
    try:
        from services.file_parser import FileParser
    except ImportError:  # pragma: no cover - compatibility for tests with api root on PYTHONPATH
        from src.services.file_parser import FileParser

    file_type = FileParser.detect_file_type(filename)
    columns, probe_schema, total_rows, sample_rows = peek_file_source(
        content, filename, read_options
    )
    if not schema:
        schema = probe_schema

    # Settle how this file's text reads before anything parses it — the recipe
    # below shapes the sample, and its own numeric steps need the contract.
    # Re-settled here rather than inherited: a chunk runs on a worker thread,
    # which starts with none of the caller's contextvars.
    if not date_locale and sample_rows and columns:
        date_locale = infer_date_locale(sample_rows, columns) or ""
    if date_locale:
        set_active_date_locale(date_locale)
    if not number_locale and sample_rows and columns:
        number_locale = (
            infer_number_locale(sample_rows, columns)
            or assumed_number_locale(sample_rows, columns)
            or ""
        )
    if number_locale:
        set_active_number_locale(number_locale)

    if shape_runner is not None:
        # The recipe can add, drop and rename columns, so everything downstream —
        # mapping fallbacks, fingerprints, DDL, the sample used for chunk sizing —
        # must describe the shaped rows the writer will actually receive, not the
        # ones the file holds. The caller's runner is stateful and carries this
        # job's population counts; the sample is shaped by a throwaway one so a
        # peeked row is never counted as a written row.
        from services.shape_apply import shaped_schema

        probe = shape_runner.fork()
        sample_rows = probe.records(sample_rows)
        columns = list(probe.output_columns or columns)
        schema = shaped_schema(probe, sample_rows, schema)

    if not mappings:
        mappings = [{"source": c, "target": c, "confidence": 0.95} for c in columns]
    # Recipe-declared identity is not a second mapper — the operator named the
    # column on Transform. Write it and use it as the Gate-8 align key.
    if shape_runner is not None:
        for col in getattr(shape_runner.recipe, "identity_columns", ()) or ():
            name = str(col or "").strip()
            if not name:
                continue
            if not any(
                str(m.get("source") or "") == name or str(m.get("target") or "") == name
                for m in mappings
            ):
                mappings.append({
                    "source": name,
                    "target": name,
                    "transform": "none",
                    "confidence": 1.0,
                })

    try:
        from .connector_capabilities import resolve_driver_type
    except ImportError:
        from transfer.connector_capabilities import resolve_driver_type
    dest_type = resolve_driver_type(destination.format)
    manifest_identity = dict(file_identity) if isinstance(file_identity, dict) else {}
    if manifest_identity and not str(manifest_identity.get("sha256") or "").strip():
        from services.file_load_ledger import file_bytes_digest

        manifest_identity["sha256"] = file_bytes_digest(content)
    hold_manifest = (
        bool(str(manifest_identity.get("sha256") or "").strip())
        and dest_type == "postgresql"
    )
    manifest_claim = ""
    dest_cfg = resolve_connector_config(destination)

    from services.value_serializer import json_default

    avg_row_size = 100
    if sample_rows:
        avg_row_size = max(1, int(sum(len(json.dumps(row, default=json_default)) for row in sample_rows) / len(sample_rows)))
    batch_size = file_dest_batch_size(
        dest_type,
        avg_row_size=avg_row_size,
        dest_host=str(dest_cfg.get("host") or ""),
        dest_connection_string=str(
            dest_cfg.get("connection_string")
            or dest_cfg.get("uri")
            or dest_cfg.get("url")
            or ""
        ),
    )
    # Object-store writers (S3/GCS/ADLS) emit a single destination object per call.
    # Writing multiple batches would overwrite the same key and silently lose data,
    # so force a single batch — never gate on truthy total_rows (None fails open).
    if dest_type in ("s3", "gcs", "adls"):
        batch_size = max(1, int(total_rows or 10_000_000))
    chunks = max(1, (total_rows + batch_size - 1) // batch_size)
    dest_table = resolve_dest_table(dest_type, destination, "import")
    manifest_dest_table = str(manifest_identity.get("dest_table") or dest_table or "")
    manifest_schedule_id = str(manifest_identity.get("schedule_id") or "")

    ddl_log: list[str] = [
        f"STREAM FILE {filename} → {dest_type}.{dest_table} ({total_rows:,} rows, {chunks} batches)",
    ]
    for col in columns:
        ddl_log.append(f"{dest_type.upper()} COLUMN {col} {ddl_type(dest_type, schema.get(col, 'string'))}")

    # C04/X-87/X-88: one empty-cell rule on every engine. The codec lands an
    # unquoted empty field as NULL and a quoted "" as ''; a '' on a non-text
    # carrier is still not a number — bound to NULL once at the source edge so
    # writers, Gate-8 and the digest see the same cells. The run summary names
    # the rule and counts the NULL-landed cells.
    empty_cell_nulls: list[int] = [0]
    batch_iter = _batch_iterator_for_type(
        file_type, content, batch_size, read_options, declared_name=filename,
        nulled=empty_cell_nulls,
    )
    dest_summary_extra_cells: dict[str, Any] = {
        "file_empty_cell_rule": str(
            getattr(read_options, "empty_cell", "null") or "null"
        ),
    }

    column_types = {c: ddl_carrier_type(schema.get(c, "string")) for c in columns}
    batch_iter = (
        _apply_empty_cell_rule(b, column_types, empty_cell_nulls)
        for b in batch_iter
    )
    target_cols, logical_types = _resolve_file_stream_target_columns(
        dest_type, mappings, column_types
    )
    fingerprint_dest_types = {
        target_cols[i]: logical_types[i] for i in range(len(target_cols))
    }
    # Digest-basis alignment: the logical target type falls back to the TEXT
    # carrier for untyped file columns, but the write pass and the source
    # digest hash on the declared schema type (CSV-inferred DECIMAL etc.).
    # A non-text schema declaration must override the text carrier here or
    # the two sides of Gate-8 hash the same value on different bases.
    _schema_decl_types: dict[str, str] = {}
    # A column whose Map stamp names a target_type is an approved carrier, even
    # when that carrier is TEXT (a SQLite/DuckDB DECIMAL rematerialised to
    # TEXT): the destination stores the stamped type, so the source digest has
    # to hash on it, not on the sample-inferred DECIMAL(17,2).
    _stamped_targets: set[str] = set()
    _widened_targets: set[str] = set()
    for _m in mappings or []:
        if not isinstance(_m, dict):
            continue
        _t = str(_m.get("target") or _m.get("source") or "")
        if _t and _m.get("dest_widen"):
            _widened_targets.add(_t)
        if _t and _m.get("target_type"):
            _stamped_targets.add(_t)
            continue
        _s = str(_m.get("source") or _t)
        if _t and schema.get(_s):
            _schema_decl_types[_t] = str(schema[_s])
    for _tc in target_cols:
        if (
            _tc not in _schema_decl_types
            and _tc not in _stamped_targets
            and schema.get(_tc)
        ):
            _schema_decl_types[_tc] = str(schema[_tc])
    # Inferred schema types fill ONLY a text carrier — an approved mapping
    # type (DECIMAL(38,10)) always wins over a sample-inferred declaration
    # (DECIMAL(17,2)); letting inference override would reject real values as
    # scale violations during fingerprinting.
    for _tc, _st in _schema_decl_types.items():
        _prior = str(fingerprint_dest_types.get(_tc) or "")
        if (
            _st
            and not _TEXT_FAMILY_DDL_RE.match(str(_st).strip())
            and (not _prior or _TEXT_FAMILY_DDL_RE.match(_prior.strip()))
        ):
            fingerprint_dest_types[_tc] = str(_st)
    fingerprint_dest_types.update(
        _kept_table_carriers(
            live_dest_types, target_cols, dest_type, sync_mode, _widened_targets
        )
    )

    try:
        from services.sync_cursor import (
            compare_cursor_values,
            map_source_to_target,
            max_cursor_value,
            records_after_watermark,
            requires_incremental,
            requires_upsert,
            resolve_effective_sync_mode,
            resolve_incremental_read_scope,
            resolve_sync_contract,
        )
    except ImportError:
        from src.services.sync_cursor import (  # type: ignore[no-redef]
            compare_cursor_values,
            map_source_to_target,
            max_cursor_value,
            records_after_watermark,
            requires_incremental,
            requires_upsert,
            resolve_effective_sync_mode,
            resolve_incremental_read_scope,
            resolve_sync_contract,
        )
    contract = resolve_sync_contract(stream_contracts)
    effective_sync = resolve_effective_sync_mode(
        sync_mode,
        contract.sync_mode if contract else None,
    )
    pk_target_cols: list[str] = []
    if contract and contract.primary_key:
        pk_target_cols = [
            map_source_to_target(col, mappings) for col in contract.primary_key_columns()
        ]
    from services.duplicate_policy import normalize_duplicate_policy

    if not str(duplicate_policy or "").strip():
        duplicate_policy = str(
            (getattr(destination, "extra", None) or {}).get("duplicate_policy") or ""
        )
    if not pk_target_cols:
        if normalize_duplicate_policy(duplicate_policy) in {"upsert", "dedupe_skip"}:
            extra_pk = str(
                (getattr(destination, "extra", None) or {}).get("primary_key") or ""
            )
            pk_target_cols = [
                map_source_to_target(part.strip(), mappings)
                for part in extra_pk.split(",")
                if part.strip()
            ]
            pk_target_cols = [col for col in pk_target_cols if col]
    if not pk_target_cols and shape_runner is not None:
        pk_target_cols = [
            map_source_to_target(col, mappings)
            for col in (getattr(shape_runner.recipe, "identity_columns", ()) or ())
            if col
        ]
        pk_target_cols = [c for c in pk_target_cols if c]
    if resolve_driver_type(dest_type) == "elasticsearch":
        from services.primary_key import bind_explicit_elasticsearch_identity

        pk_target_cols = bind_explicit_elasticsearch_identity(
            dest_type,
            mappings,
            pk_target_cols,
            stream_contracts=stream_contracts,
            destination_extra=getattr(destination, "extra", None),
        )
    # Object-store destinations (S3/GCS/ADLS) write a single object per call, so
    # row-level upsert keys are not required and the object is overwritten.
    object_store = dest_type in ("s3", "gcs", "adls")
    if requires_upsert(effective_sync) and not pk_target_cols and not object_store:
        # Same rule as the database stream: the destination's declared key is
        # catalog evidence the upsert can key on when the contract carries none.
        _pk_src, pk_target_cols = _declared_destination_key_columns(
            dest_type, dest_cfg, dest_table, mappings
        )
    if object_store and requires_upsert(effective_sync):
        write_mode = "upsert"
    else:
        write_mode = "upsert" if requires_upsert(effective_sync) and pk_target_cols else "insert"
    from services.duplicate_policy import (
        DuplicatePolicyError,
        enforce_dedupe_skip_destination,
        resolve_duplicate_policy,
    )

    enforce_dedupe_skip_destination(
        duplicate_policy, dest_type, connection_string=str(dest_cfg.get("connection_string") or "")
    )
    try:
        decision = resolve_duplicate_policy(
            duplicate_policy=duplicate_policy,
            sync_mode=effective_sync,
            business_key=bool(pk_target_cols),
            write_mode=write_mode,
        )
    except DuplicatePolicyError:
        raise
    if decision.explicit or decision.policy == "upsert" and write_mode == "insert":
        write_mode = decision.write_mode
    if decision.explicit:
        dest_extra_now = dict(getattr(destination, "extra", None) or {})
        if not str(dest_extra_now.get("duplicate_policy") or "").strip():
            dest_extra_now["duplicate_policy"] = decision.policy
            destination.extra = dest_extra_now
    if requires_upsert(effective_sync) and not pk_target_cols and not object_store:
        raise ValueError(
            f"Sync mode `{effective_sync}` requires primary_key for upsert; "
            "refuse silent insert fallback (set primary_key on the stream contract)"
        )
    # Parallel/chunked resume is only safe with idempotent writes (parity with
    # db stream). Without this, re-processed file chunks append duplicates.
    resuming = bool(checkpoint and getattr(checkpoint, "chunk_index", 0) > 0)
    if resuming and write_mode == "insert" and not object_store:
        from .stream_resume_append import ledger_only_resume

        if pk_target_cols and not ledger_only_resume(  # R6: never merge an append's versions
            effective_sync=effective_sync, dest_type=dest_type, dest_cfg=dest_cfg,
            table=dest_table, key_cols=pk_target_cols, job_id=job_id, checkpoint=checkpoint,
        ):
            write_mode = "upsert"
        elif not pk_target_cols:
            raise ValueError(
                "Cannot resume a streaming insert without a primary key. "
                "Re-run this transfer with Full refresh · Overwrite to reload it "
                "safely, or set a primary key to make the replay idempotent."
            )

    checkpoint_service = checkpoint_service or CheckpointService()
    checkpoint = checkpoint or Checkpoint(job_id=job_id or "")
    checkpoint.source_type = "file"
    checkpoint.dest_type = dest_type
    checkpoint.write_mode = write_mode
    checkpoint.conflict_columns = pk_target_cols or []
    # Snowflake DDL cannot join the row transaction. Stage the file, then
    # MERGE (or INSERT) it with the manifest claim in one COMMIT.
    _file_sha = str(manifest_identity.get("sha256") or "").strip().lower()
    snowflake_stage = ""
    if dest_type == "snowflake" and _file_sha:
        snowflake_stage = "DF_FILE_STAGE_" + _file_sha[:16].upper()
    checkpoint.chunk_total = chunks
    retry = retry_budget or RetryBudget()
    # File loads are the classic duplicate case: an insert-mode CSV replayed after
    # an ambiguous failure appends the batch a second time. Object-store writes
    # replace the whole object per call, so they are idempotent by construction.
    replay_safety = (
        classify_replay_safety(
            dest_type=dest_type,
            write_mode="replace",
            conflict_columns=["__object__"],
            job_id=job_id,
        )
        if object_store
        else classify_replay_safety(
            dest_type=dest_type,
            write_mode=write_mode,
            conflict_columns=pk_target_cols or None,
            job_id=job_id,
            has_primary_key=bool(pk_target_cols),
        )
    )

    written = checkpoint.rows_processed or 0
    # Rows an earlier attempt committed: the written count starts at them (review 6).
    resumed_from_rows = int(written)
    chunk_idx = checkpoint.chunk_index or 0
    resumed = chunk_idx > 0 or written > 0
    dest_summary: dict[str, Any] = {
        "duplicate_policy": decision.policy,
        "duplicate_policy_reason": decision.reason,
    }
    overwrite_keys_acc = begin_overwrite_source_keys(
        effective_sync, pk_target_cols, resumed=resumed
    )
    # Gate-8 append proof needs the cardinality from before the first batch. On a
    # resume the destination already holds rows this job wrote, so the count is
    # no longer a "before" and the delta stays unproven rather than wrong.
    pinned_before = (getattr(destination, "extra", None) or {}).get("overwrite_rows_before")
    if isinstance(pinned_before, int):
        rows_before = int(pinned_before)
    elif not resumed:
        rows_before = precount_table(dest_type, dest_cfg, dest_table)
    else:
        rows_before = None
    if rows_before is not None:
        dest_summary[PRECOUNT_KEY] = int(rows_before)
        # Worker-path failures reach the failed-batch undo through the
        # engine's job summary, not this dict — ride destination.extra too.
        dest_extra = getattr(destination, "extra", None)
        if isinstance(dest_extra, dict):
            dest_extra["dest_rows_before"] = int(rows_before)
    if not resumed:
        # X-9: a failed run must restore byte-identical state. A precount of 0
        # cannot tell "created this run" from "emptied existing" — the undo
        # needs existence to DROP (create-new) vs DELETE (existing-empty).
        # None is not stamped: unknown must never justify a drop.
        from services.dest_precount import destination_table_exists

        _existed = destination_table_exists(
            dest_type,
            dest_cfg,
            schema=schema_from_cfg(dest_type, dest_cfg),
            table_name=dest_table,
        )
        if _existed is not None:
            dest_summary["dest_table_existed_before"] = bool(_existed)
            dest_extra = getattr(destination, "extra", None)
            if isinstance(dest_extra, dict):
                dest_extra["dest_table_existed_before"] = bool(_existed)
    if isinstance(pinned_before, int) or not resumed:
        from services.file_load_ledger import (
            file_already_loaded,
            note_file_identity,
            stored_file_digest,
        )
        from services.sync_cursor import is_overwrite_sync

        note_file_identity(
            dest_summary,
            content,
            filename=filename,
            dest_type=dest_type,
            dest_database=destination.database or dest_cfg.get("database", ""),
            dest_object=dest_table,
            destination=destination,
        )
        # The ledger outlives the table and its key does not name a SQLite
        # file: an identical file is a no-op only where its rows still are.
        if (
            not is_overwrite_sync(effective_sync)
            and dest_summary.get("dest_table_existed_before") is not False
            and (rows_before or 0) > 0
            and dest_summary.get("file_digest")
            and file_already_loaded(
                str(dest_summary.get("file_route_key") or ""),
                str(dest_summary.get("file_digest") or ""),
            )
        ):
            dest_summary["file_already_loaded"] = True
            dest_summary["sync_mode"] = effective_sync
            dest_summary["source_row_count"] = 0
            dest_summary["source_row_count_source"] = "file_already_loaded"
            dest_summary["rejected_rows"] = 0
            dest_summary["rows_written"] = 0
            return 0, ddl_log, dest_summary, columns
        prior_digest = stored_file_digest(str(dest_summary.get("file_route_key") or ""))
        current_digest = str(dest_summary.get("file_digest") or "")
        dest_summary["file_checksum_changed"] = bool(
            prior_digest and current_digest and prior_digest != current_digest
        )
    # A keyed write into an occupied destination grows it by the keys it
    # inserted, not by the batch, and a key-addressed destination replaces the
    # value at the key on every write. Gate-8 needs the dest-engine key census
    # (new keys vs held keys) for the cardinality identity — the same owner the
    # database stream uses; without it a correct upsert that touched existing
    # keys is graded as an append that lost rows.
    dest_key_addressed = (
        not object_store and dest_is_key_addressed(dest_type, pk_target_cols)
    )
    if dest_key_addressed:
        dest_summary[KEY_ADDRESSED_KEY] = True
    keyed_census_acc = (
        KeyCensusAccumulator()
        if pk_target_cols
        and not object_store
        and (write_mode == "upsert" or dest_key_addressed)
        else None
    )
    census_schema = schema_from_cfg(dest_type, dest_cfg)
    last_checksum = ""
    # Restore cumulative quarantine counts on resume — Gate-8 conservation is
    # source - (rejected - coerced_null) - skipped, so a resumed pass that starts
    # these at 0 forgets first-pass hold-outs and fails a correct load.
    rejected_total = int(getattr(checkpoint, "rejected_rows", 0) or 0) if resumed else 0
    coerced_null_total = (
        int(getattr(checkpoint, "coerced_null_rows", 0) or 0) if resumed else 0
    )
    # Strict/maximum FAIL-FAST on coercion errors; balanced quarantines them.
    stream_error_policy = transform_error_policy_for_validation_mode(validation_mode)
    warning_samples: list[str] = []
    rejected_details: list[dict] = []

    if source_filter:
        batch_iter = (apply_row_filter(batch, source_filter) for batch in batch_iter)

    try:
        from .stream_row_accounting import stamp_incremental_no_op
    except ImportError:
        from transfer.stream_row_accounting import stamp_incremental_no_op  # type: ignore

    # An incremental sync of a file source is bounded after the parse — the file
    # arrives whole, so without this the mode appends every row it still holds
    # and the second run duplicates the first. Same resolver, same watermark key
    # and same refusals as the database reader, so Validate judges the delta this
    # run will actually write.
    incremental = requires_incremental(effective_sync)
    cursor_source_col = (contract.cursor_field if contract else "").strip()
    cursor_key = ""
    watermark: str | None = None
    cursor_pk_source = ""
    running_cursor: str | None = None
    stored_mark: str | None = None
    if incremental and cursor_source_col:
        scope = resolve_incremental_read_scope(
            sync_mode=effective_sync,
            stream_contracts=stream_contracts,
            source_type="file",
            source_database="",
            source_object=filename,
            dest_type=dest_type,
            dest_database=destination.database or dest_cfg.get("database", ""),
            dest_object=dest_table,
            destination=destination,
        )
        cursor_key = scope.cursor_key
        watermark = scope.read_watermark
        stored_mark = scope.watermark
        cursor_pk_source = next(
            (
                c
                for c in (contract.primary_key_columns() if contract else [])
                if c and c != cursor_source_col
            ),
            "",
        )
        from services.sync_cursor import reconcile_cursor_tiebreak

        cursor_pk_source = reconcile_cursor_tiebreak(scope, cursor_pk_source)
        if scope.cursor_column_changed:
            from services.preflight_cursor_gate import cursor_identity_issue

            raise ValueError(cursor_identity_issue(scope))
        if scope.bounded:
            from services.preflight_cursor_gate import (
            cursor_destination_reset_issue,
            dest_object_missing,
        )

            reset_issue = cursor_destination_reset_issue(
                scope,
                precount_table(dest_type, dest_cfg, dest_table),
                dest_missing=dest_object_missing(dest_type, dest_cfg, dest_table),
                destination=destination,
            )
            if reset_issue:
                raise ValueError(reset_issue)

    from services.file_pickup import file_upsert_rereads

    checksum_changed = bool(dest_summary.get("file_checksum_changed"))
    rereads = checksum_changed or file_upsert_rereads(
        sync_mode=effective_sync,
        duplicate_policy=decision.policy,
        already_loaded=bool(dest_summary.get("file_already_loaded")),
        has_key=bool(pk_target_cols),
        checksum_changed=checksum_changed,
    )
    if rereads and incremental and watermark and not (write_mode == "upsert" or dest_key_addressed):
        # Round 12: a grown file under an incremental write that inserts is the
        # route's normal next run, not a correction to merge. Dropping the bound
        # here re-appended every row the file still held after a no-op re-upload
        # (the no-op recorded the file's digest), under a green "partial". An
        # inserting write keeps its stored watermark, always.
        rereads = False
        dest_summary["file_change_reread"] = False
        dest_summary["file_change_reread_declined"] = (
            "the file changed since its last load, but this incremental write appends; it stays "
            "bounded by the stored watermark so the rows already delivered are not appended again"
        )
    if rereads:
        # A corrected file keeps its name. The bookmark would report
        # completed / 0 rows. Re-read the bytes. Keyed upsert MERGEs them;
        # an explicit append inserts them. The first incremental load is
        # not this branch — it stays cursor-bounded so COPY still has a cursor.
        watermark = None
        incremental = False
        dest_summary["file_change_reread"] = True
    # Round 14: the COPY result and each row batch replace the summary. The
    # file's identity outlives them, so every verified load records its digest
    # (a changed file is then seen on the next run, whatever path loaded it).
    file_identity = {k: dest_summary[k] for k in _FILE_IDENTITY_KEYS if k in dest_summary}
    # Rounds 11, 12: the rows at the stored mark's own cursor value are judged
    # by the exact key tuples the watermark record keeps (else the destination
    # is asked), never by the mark's one-column, stripped tie part; the keys
    # this run delivers there are kept for the next run.
    tie_seen: dict[str, Any] = {}
    tie_rescue = None
    if incremental and cursor_pk_source:
        from .file_tie_rescue import destination_tie_judge

        tie_rescue = destination_tie_judge(
            dest_type=dest_type, dest_cfg=dest_cfg, dest_table=dest_table,
            mappings=mappings, dest_types=fingerprint_dest_types, seen=tie_seen, cursor_key=cursor_key,
            key_columns=list(contract.primary_key_columns() if contract else []), cursor_column=cursor_source_col,
        )

    pk_for_copy = ""
    if contract:
        pks = [c for c in (contract.primary_key_columns() or []) if c]
        if len(pks) == 1:
            pk_for_copy = pks[0]
    try:
        from services.copy_csv_local import try_copy_local_csv
    except ImportError:
        from src.services.copy_csv_local import try_copy_local_csv  # type: ignore
    from services.phase_profile import (
        PHASE_BULK_COPY,
        PHASE_CHECKSUM,
        PHASE_TRANSFORM_WRITE,
        PhaseProfile,
    )

    phase_profile = PhaseProfile()
    copy_started = time.perf_counter()
    from services.copy_fast_path import (
        begin_copy_decline_capture,
        reset_copy_decline_capture,
    )

    copy_declines: list[str] = []
    copy_decline_token, _ = begin_copy_decline_capture(copy_declines)
    copy_sync = effective_sync
    if dest_summary.get("file_change_reread") and str(effective_sync).startswith("incremental"):
        # Identity COPY refuses an incremental sync with no cursor column.
        # The reread is a full file, so the fast path uses a non-incremental mode.
        copy_sync = "upsert" if write_mode == "upsert" else "full_refresh_append"
    in_file_dedupe = str(
        getattr(destination, "extra", None)
        and (getattr(destination, "extra", None) or {}).get("in_file_dedupe")
        or ""
    ).strip().lower().replace("-", "_")
    from services.sync_cursor import begin_watermark_tie_rescue, end_watermark_tie_rescue

    tie_token = begin_watermark_tie_rescue(tie_rescue)
    try:
        # An insert-mode COPY lands every source row. Incremental deduped COPY
        # already merges on the key, so only a keyed policy on an insert sync
        # mode has to take the row writer.
        keyed_insert_copy = write_mode == "upsert" and not requires_upsert(copy_sync)
        # Identity COPY creates the table without a key. A key the operator
        # declared ("Use sku as the key") must land in that CREATE TABLE, and
        # only the row path's fidelity planner renders it.
        csv_fast = None if (
            in_file_dedupe == "keep_last" or hold_manifest or keyed_insert_copy
        ) else try_copy_local_csv(
            content=content,
            filename=filename,
            file_type=file_type,
            dest_type=dest_type,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            dest_schema=str(
                getattr(destination, "schema", "") or dest_cfg.get("schema") or "public"
            ),
            mappings=mappings,
            schema=schema,
            effective_sync=copy_sync,
            cursor_column=cursor_source_col if incremental else "",
            watermark=watermark if incremental else None,
            pk_column=pk_for_copy if incremental else "",
            source_filter=source_filter,
            shape_runner=shape_runner,
            resumed=resumed,
            read_options=read_options,
            # "Use sku as the key": a table this COPY creates declares it.
            # duplicate_policy=append keeps every copy, so no key is declared.
            create_key_columns=[]
            if incremental or normalize_duplicate_policy(duplicate_policy) == "append"
            else list(pk_target_cols or []),
        )
    finally:
        reset_copy_decline_capture(copy_decline_token)
        end_watermark_tie_rescue(tie_token)
    if csv_fast is None and tie_rescue is not None:
        # A COPY that declined wrote nothing: the row path asks again from scratch.
        tie_seen.clear()
        tie_rescue.reset()
    if csv_fast is not None:
        rows_before_copy = dest_summary.get(PRECOUNT_KEY)
        rows_copied, copy_ddl, dest_summary, columns = csv_fast
        dest_summary.update(tie_seen)
        dest_summary["copy_fast_path"] = "used"
        if rows_before_copy is not None:
            dest_summary.setdefault(PRECOUNT_KEY, int(rows_before_copy))
        dest_summary["connector_versions"] = _file_route_versions(
            file_type=file_type,
            dest_type=dest_type,
        )
        phase_profile.add(
            PHASE_BULK_COPY,
            time.perf_counter() - copy_started,
            rows=int(rows_copied or 0),
        )
        reread_started = time.perf_counter()
        _maybe_upgrade_copy_reread(
            dest_summary,
            file_type=file_type,
            content=content,
            filename=filename,
            batch_size=batch_size,
            read_options=read_options,
            columns=columns,
            mappings=mappings,
            target_cols=target_cols,
            column_types=column_types,
            fingerprint_dest_types=fingerprint_dest_types,
            dest_type=dest_type,
            error_policy=stream_error_policy,
            pk_target_cols=list(pk_target_cols or []),
            source_filter=source_filter,
            incremental=incremental,
            cursor_source_col=cursor_source_col,
            watermark=watermark,
            cursor_pk_source=cursor_pk_source,
            shape_recipe=getattr(shape_runner, "recipe", None) if shape_runner is not None else None,
            workspace_id=getattr(shape_runner, "workspace_id", ""),
            tie_rescue=tie_rescue,
        )
        if dest_summary.get("source_independently_reread") is True or isinstance(
            dest_summary.get("identity_alignment"), dict
        ):
            phase_profile.add(
                PHASE_CHECKSUM,
                time.perf_counter() - reread_started,
                rows=int(
                    (dest_summary.get("identity_alignment") or {}).get("reread_rows")
                    or rows_copied
                    or 0
                ),
            )
        dest_summary["phase_profile"] = phase_profile.snapshot()
        if incremental:
            dest_summary["sync_mode"] = effective_sync
            dest_summary["cursor_key"] = cursor_key
            wm = str(dest_summary.get("incremental_watermark") or "").strip()
            if int(rows_copied or 0) == 0:
                stamp_incremental_no_op(dest_summary)
                dest_summary["watermark"] = watermark or ""
            elif cursor_key and (wm or tie_rescue is not None):
                from services.watermark_tie_keys import mark_to_store

                # A delta of NULL-keyed rows at the mark's cursor value has no
                # COPY high mark; its keys still rewrite the stored one.
                mark, tie_meta = mark_to_store(tie_rescue, stored_mark, wm or None)
                if mark:
                    from services.watermark_unsaved import save_after_rows

                    # Round 14: a refused save is recorded; the run verifies what landed.
                    save_after_rows(
                        dest_summary,
                        cursor_key,
                        mark,
                        before=stored_mark,
                        metadata={
                            "job_id": job_id,
                            "sync_mode": effective_sync,
                            "cursor_column": cursor_source_col,
                            # The column a composite watermark is decodable on (QA ACC-02).
                            "tiebreak_column": cursor_pk_source,
                            **tie_meta,
                        },
                    )
                dest_summary["watermark"] = mark or wm
        # COPY returns count tokens, not a value digest. Gate-8 refuses a
        # streaming append when no reconcile_sample was stashed. Overwrite
        # proves the whole table and must not switch to that sample: an empty
        # CSV cell and a SQL NULL then disagree and the load is rolled back.
        from services.sync_cursor import is_overwrite_sync

        if not is_overwrite_sync(effective_sync):
            _stash_file_reconcile_sample(
                dest_summary,
                sample_rows,
                source_filter=source_filter,
                incremental=incremental,
                cursor_key=cursor_key,
                cursor_source_col=cursor_source_col,
                watermark=watermark,
                cursor_pk_source=cursor_pk_source,
                pk_target_cols=[pk_for_copy] if pk_for_copy else [],
                cursor_type=column_types.get(cursor_source_col, ""),
                tie_rescue=tie_rescue,
            )
        # Same digest-basis stamp as the write loop — the copy path's write
        # pass fingerprinted on this basis and Gate-8 must read back on it.
        dest_summary.setdefault("gate8_digest_types", dict(fingerprint_dest_types))
        _stamp_reconcile_sample_locale(dest_summary, number_locale)
        _keep_file_identity(dest_summary, file_identity)
        return rows_copied, copy_ddl, dest_summary, columns

    keep_last_key: list[str] = []
    if in_file_dedupe == "keep_last":
        from services.duplicate_policy import declared_dedupe_columns, iter_keep_last

        # The operator's dedupe_key first, as keep_last_key_columns (D402).
        keep_last_key = declared_dedupe_columns(
            dict(getattr(destination, "extra", None) or {}),
            dict(dest_cfg or {}),
        ) or (list(contract.primary_key_columns()) if contract else [])
        if not keep_last_key:
            raise ValueError(
                "in_file_dedupe=keep_last was set but no dedupe key is declared, "
                "so both copies of a repeated key would be written. Name dedupe_key, "
                "or remove keep_last."
            )
        from services.duplicate_policy import _keys_are_contract_key

        # Collapsed now, before the table is touched: an ambiguous file under
        # the destination's key equality is refused with nothing written (D402).
        batch_iter = iter(list(iter_keep_last(
            batch_iter, keep_last_key, destination=destination, mappings=mappings,
            extras=(dict(getattr(destination, "extra", None) or {}),),
            created_key=_keys_are_contract_key(keep_last_key, contract),
        )))
        dest_summary["in_file_dedupe"] = "keep_last"

    # The first rows the bound keeps (round 12): the reconcile sample when the
    # peek's rows are all behind the watermark. Raw parsed rows, as the peek's
    # are; a recipe's rows are not these, so a shaped route keeps the peek.
    delta_sample: list[dict] = []
    if incremental and cursor_source_col:
        from services.sync_cursor import cursor_value_coercer, watermark_tie_rescue
        from services.value_serializer import present_cell_text

        # The watermark keeps the cell as its column's type reads it (a COPY's
        # comes from the parsed staging rows), so the bound compares that same
        # value, and the high mark is taken on it (review H-1).
        cursor_coerce = cursor_value_coercer(column_types.get(cursor_source_col))

        def _mark_cell(rec: dict, col: str) -> str:
            text = str(rec.get(col, ""))
            if cursor_coerce is not None and col == cursor_source_col:
                cell = present_cell_text(rec.get(col))
                return cursor_coerce(cell) if cell is not None else text
            return text

        def _bounded_batches(batches):
            nonlocal running_cursor
            for raw in batches:
                with watermark_tie_rescue(tie_rescue):
                    delta, unbounded = records_after_watermark(
                        list(raw or []),
                        cursor_source_col,
                        watermark,
                        primary_key=cursor_pk_source,
                        coerce=cursor_coerce,
                        text_calendar_refusal=True,
                    )
                if unbounded:
                    # A row with no cursor value cannot be proven new or already
                    # at rest. Skipping it loses data and sending it duplicates
                    # data, so the run refuses instead of choosing silently.
                    raise ValueError(
                        f"{unbounded} row(s) carry no value for cursor "
                        f"'{cursor_source_col}' — an incremental read cannot "
                        "prove whether they already landed. Fill the cursor "
                        "column at the source, or run this sync as full "
                        "refresh."
                    )
                if not delta:
                    continue
                if len(delta_sample) < 50:
                    delta_sample.extend(delta[: 50 - len(delta_sample)])
                cursor_headers = [
                    c for c in (cursor_source_col, cursor_pk_source) if c
                ]
                batch_mark = max_cursor_value(
                    [
                        [_mark_cell(r, c) for c in cursor_headers]
                        for r in delta
                    ],
                    cursor_headers,
                    cursor_source_col,
                    cursor_pk_source or None,
                )
                if batch_mark and (
                    running_cursor is None
                    or compare_cursor_values(batch_mark, running_cursor) > 0
                ):
                    running_cursor = batch_mark
                yield delta

        batch_iter = _bounded_batches(batch_iter)

    # Resume: skip chunks that were already committed. The cursor bound is
    # applied first and is deterministic for a given watermark (which only moves
    # on success), so a chunk index means the same batch on the retry.
    if chunk_idx > 0:
        batch_iter = itertools.islice(batch_iter, chunk_idx, None)

    # Rows the file handed over before the recipe removed any of them. Gate-8
    # counts the read population, so a filtered row has to be counted here and
    # declared as a shaping effect — counting only the survivors would make the
    # recipe's own arithmetic disappear from conservation.
    shape_raw_rows_read = 0

    def _persist_file_shape_diverts() -> None:
        """Shape-diverted rows are quarantine — persist them to the job's DLQ."""
        diverted = shape_runner.take_diverted() if shape_runner is not None else []
        if not diverted or not job_id:
            return
        from services.quarantine_dlq import persist_rejected_rows

        persist_rejected_rows(
            job_id=str(job_id),
            rejected_details=shape_runner.divert_details(diverted),
            source="shape_divert",
            connector=str(
                getattr(destination, "format", None)
                or getattr(destination, "kind", None)
                or ""
            ),
        )

    if shape_runner is not None:
        # One runner for the whole file, applied on the read: every batch is
        # shaped before it is mapped, fingerprinted, counted or written, so a
        # chunk boundary cannot change what a row becomes and the effect counts
        # cover the population rather than one batch.
        def _count_rows_read(batches):
            nonlocal shape_raw_rows_read
            for raw in batches:
                shape_raw_rows_read += len(raw or [])
                yield raw

        shaped_iter = shape_runner.batches(_count_rows_read(batch_iter))

        def _with_shape_drain():
            for batch in shaped_iter:
                _persist_file_shape_diverts()
                yield batch
            # Buffering steps emit at end-of-stream — the file's last batch.
            tail = shape_runner.drain()
            if tail:
                _persist_file_shape_diverts()
                yield tail

        batch_iter = _with_shape_drain()

    fp_accumulator = FingerprintAccumulator()
    from services.carrier_instant import FractionalDigitsObserver

    fraction_observer = FractionalDigitsObserver(schema)
    # Independent reader cardinality for Gate-8 — never invent from written+held_out.
    source_rows_seen = 0
    batch_quality_enabled = validation_mode in ("strict", "maximum")
    try:
        from services.data_quality import (
            BatchDriftDetector,
            run_integrity_audit,
        )
    except ImportError:  # pragma: no cover - compatibility for tests with api root on PYTHONPATH
        from src.services.data_quality import (
            BatchDriftDetector,
            run_integrity_audit,
        )
    drift_detector = BatchDriftDetector()

    # Phase F6 — align with stream.py (min(4, CPUs); was 2).
    max_workers = int(
        getenv_brand("PARALLEL_WORKERS", str(min(4, os.cpu_count() or 1)))
    )
    # SQLite handles concurrency poorly with a single shared file, so keep it sequential.
    # Snowflake file loads reuse one warehouse session (same as DB stream) — serial.
    # PostgreSQL overwrite is one transaction: TRUNCATE and every insert commit
    # together (R4-D06). A worker pool opens a connection per batch, and each
    # of those connections truncates then commits its own slice, so the last
    # batch is the only one a reader still sees. The database stream already
    # forces one connection; file chunks must do the same or a shaped CSV
    # lands as the last page only.
    pg_overwrite_one_txn = dest_type in ("postgresql", "redshift") and bool(
        (getattr(destination, "extra", None) or {}).get("pg_overwrite_in_transaction")
    )
    # Public TCP proxies (Railway, Neon, etc.) drop when multiple bulk writers share
    # the same host — force a single writer connection for those destinations.
    if dest_type in ("sqlite", "snowflake") or pg_overwrite_one_txn or hold_manifest:
        max_workers = 1
    else:
        try:
            from connectors.write_resilience import is_public_proxy_host
        except ImportError:  # pragma: no cover
            from write_resilience import is_public_proxy_host  # type: ignore
        proxy_host = str(dest_cfg.get("host") or "")
        proxy_cs = str(
            dest_cfg.get("connection_string")
            or dest_cfg.get("uri")
            or dest_cfg.get("url")
            or ""
        )
        if is_public_proxy_host(proxy_host) or is_public_proxy_host(proxy_cs):
            max_workers = 1

    pg_conn_state: dict[str, Any] = {"conn": None}
    dest_server_version = ""
    sf_conn_state: dict[str, Any] = {"conn": None, "session_ready": False}

    def _ensure_snowflake_conn() -> Any:
        existing = sf_conn_state.get("conn")
        if existing is not None:
            return existing
        from connectors.snowflake_conn import get_connection, normalize_account
        from services.connector_auth import engine_login_role

        pem = str(dest_cfg.get("private_key") or "")
        sf_conn_state["conn"] = get_connection(
            account=normalize_account(dest_cfg.get("host", "")),
            username=dest_cfg.get("username", ""),
            password=dest_cfg.get("password", ""),
            database=dest_cfg.get("database", ""),
            schema=dest_cfg.get("schema", "PUBLIC"),
            warehouse=dest_cfg.get("warehouse", ""),
            connection_string=dest_cfg.get("connection_string", ""),
            role=engine_login_role(dest_cfg.get("auth_role"), dest_cfg.get("role")),
            private_key=pem,
            private_key_passphrase=str(dest_cfg.get("password") or "") if pem else "",
        )
        return sf_conn_state["conn"]

    def _ensure_pg_conn() -> Any:
        existing = pg_conn_state.get("conn")
        if existing is not None:
            try:
                if getattr(existing, "closed", 0) == 0:
                    return existing
            except Exception:
                pass
            pg_conn_state["conn"] = None
        from connectors.postgresql_conn import get_connection as pg_get_connection

        pg_port = int(
            dest_cfg.get("port")
            or (5439 if dest_type == "redshift" else 5432)
        )
        conn = pg_get_connection(
            host=dest_cfg.get("host", ""),
            port=pg_port,
            database=dest_cfg.get("database", ""),
            username=dest_cfg.get("username", ""),
            password=dest_cfg.get("password", ""),
            connection_string=dest_cfg.get("connection_string", ""),
            ssl=dest_cfg.get("ssl", False),
        )
        try:
            conn.autocommit = False
        except Exception:
            pass
        pg_conn_state["conn"] = conn
        return conn

    from connectors.engine_record_spill import (
        fingerprints_from_spool,
        spill_engine_write_records,
        spool_write_kinds,
    )

    dest_extra = dest_cfg.get("extra") if isinstance(dest_cfg.get("extra"), dict) else {}
    use_source_spool = dest_type in spool_write_kinds()

    def _apply_batch_audit(
        idx: int,
        headers: list[str],
        *,
        rows=None,
        records=None,
    ) -> list[str]:
        local_warnings: list[str] = []
        if not batch_quality_enabled:
            return local_warnings
        # Upsert and skip-duplicates collapse a repeated key in the writer.
        # Auditing them as a unique-identity sync mode refused the file before
        # that collapse, so a full-refresh keyed policy never got to write.
        if decision.policy in {"upsert", "dedupe_skip"}:
            audit_sync = effective_sync
        else:
            audit_sync = "upsert" if write_mode == "upsert" else effective_sync
        from services.primary_key import identity_source_columns

        audit_pk = identity_source_columns(pk_target_cols, mappings)
        audit = run_integrity_audit(
            headers=headers,
            rows=rows,
            records=records,
            column_types=column_types,
            mappings=mappings,
            validation_mode=validation_mode,
            dest_kind=dest_type,
            sync_mode=audit_sync,
            # Audit cells are source-header keyed; the key is the mapped source.
            primary_key=audit_pk[0] if audit_pk else None,
            primary_key_columns=audit_pk,
        )
        if audit.issues:
            local_warnings.extend(audit.issues[:10])
        if audit.warnings:
            local_warnings.extend(audit.warnings[:10])
        if not audit.passed:
            raise ValueError(
                f"Batch {idx} failed data-quality audit: {'; '.join(audit.issues[:5])}"
            )
        drift_warnings = drift_detector.check(audit.stats or {})
        if drift_warnings:
            if validation_mode == "maximum":
                raise ValueError(
                    f"Batch {idx} drift detected: {'; '.join(drift_warnings[:3])}"
                )
            local_warnings.extend(drift_warnings[:3])
        return local_warnings

    def _without_skipped(mapped_rows: list, skipped: set[str]) -> list:
        from services.duplicate_policy import rows_without_kept_keys

        return rows_without_kept_keys(
            mapped_rows, list(target_cols or []), list(pk_target_cols or []), skipped
        )

    def _spool_aligned(
        spool: Any, skipped: set[str] | None = None
    ) -> tuple[list[tuple[str, str]], list[tuple | None]]:
        from connectors.engine_record_spill import iter_mapped_fingerprints_from_spool

        fingerprints: list[tuple[str, str]] = []
        identities: list[tuple | None] = []
        for row, fingerprint in iter_mapped_fingerprints_from_spool(
            spool,
            mappings,
            target_cols,
            headers=list(getattr(spool, "headers", None) or columns or []),
            column_types=column_types,
            dest_db_type=dest_type,
            dest_types=fingerprint_dest_types,
            error_policy=stream_error_policy,
            destination_pk_columns=list(pk_target_cols or []) or None,
            empty_cells_as_null=True,
            exclude_identity_keys=skipped or None,
            identity_columns=list(pk_target_cols or []) or None,
        ):
            fingerprints.append(fingerprint)
            identities.append(_identity(row, list(pk_target_cols or []), target_cols))
        return fingerprints, identities

    def _spool_fingerprints(spool: Any, skipped: set[str] | None = None) -> list[tuple[str, str]]:
        return fingerprints_from_spool(
            spool,
            mappings,
            target_cols,
            headers=list(getattr(spool, "headers", None) or columns or []),
            column_types=column_types,
            dest_db_type=dest_type,
            dest_types=fingerprint_dest_types,
            error_policy=stream_error_policy,
            destination_pk_columns=list(pk_target_cols or []) or None,
            empty_cells_as_null=True,
            exclude_identity_keys=skipped or None,
            identity_columns=list(pk_target_cols or []) or None,
        )

    def _matrix_fingerprints(
        headers: list[str],
        data_rows: list[list[Any]],
        skipped: set[str] | None = None,
    ) -> list[tuple[str, str]]:
        mapped_rows, _ = map_rows_for_fingerprint(
            headers=headers,
            data_rows=data_rows,
            mappings=mappings,
            target_cols=target_cols,
            column_types=column_types,
            error_policy=stream_error_policy,
            dest_types=fingerprint_dest_types,
            preserve_case=True,
            dest_kind=dest_type,
            destination_pk_columns=list(pk_target_cols or []) or None,
            empty_cells_as_null=True,
        )
        if skipped:
            mapped_rows = _without_skipped(mapped_rows, skipped)
        fingerprints = (
            row_fingerprints(
                mapped_rows,
                target_cols,
                dest_db_type=dest_type,
                dest_types=fingerprint_dest_types,
            )
            if mapped_rows
            else []
        )
        return fingerprints

    def _matrix_aligned(
        headers: list[str],
        data_rows: list[list[Any]],
        skipped: set[str] | None = None,
    ) -> tuple[list[tuple[str, str]], list[tuple | None]]:
        mapped_rows, _ = map_rows_for_fingerprint(
            headers=headers,
            data_rows=data_rows,
            mappings=mappings,
            target_cols=target_cols,
            column_types=column_types,
            error_policy=stream_error_policy,
            dest_types=fingerprint_dest_types,
            preserve_case=True,
            dest_kind=dest_type,
            destination_pk_columns=list(pk_target_cols or []) or None,
            empty_cells_as_null=True,
        )
        if skipped:
            mapped_rows = _without_skipped(mapped_rows, skipped)
        fingerprints = (
            row_fingerprints(
                mapped_rows,
                target_cols,
                dest_db_type=dest_type,
                dest_types=fingerprint_dest_types,
            )
            if mapped_rows
            else []
        )
        identities = [
            _identity(row, list(pk_target_cols or []), target_cols) for row in mapped_rows
        ]
        return fingerprints, identities

    def _run_file_write(
        idx: int,
        headers: list[str],
        data_rows: list[list[Any]],
        *,
        source_spool: Any = None,
    ) -> tuple[int, str, dict]:
        write_op = partial(
            _write_batch,
            dest_type,
            destination,
            dest_cfg,
            snowflake_stage or dest_table,
            headers,
            data_rows,
            mappings,
            column_types,
            create_table=(idx == first_index),
            on_checkpoint=None,
            chunk_idx=idx,
            total_chunks=chunks,
            rows_so_far=0,
            write_mode="insert" if snowflake_stage else write_mode,
            conflict_columns=pk_target_cols,
            backfill_new_fields=backfill_new_fields,
            error_policy=stream_error_policy,
            job_id=job_id,
            skip_preflight=skip_preflight,
            # Spreadsheet/CSV blank cells → SQL NULL on nullable typed columns
            # (ITEM 25). DB→DB empty strings still require a Risk Contract.
            empty_cells_as_null=True,
            # Object-store purge vs append-run isolation keys off this. Omitting
            # it left overwrite jobs on the append path so stale part-* objects
            # survived and Gate-8 aggregated mixed generations.
            sync_mode=effective_sync,
            source_spool=source_spool,
            **(
                {
                    "connection": _ensure_snowflake_conn(),
                    "close_connection": False,
                    "skip_session_setup": bool(sf_conn_state.get("session_ready")),
                }
                if dest_type == "snowflake"
                else {
                    "connection": _ensure_pg_conn(),
                    "close_connection": False,
                    "connection_holder": pg_conn_state,
                }
                if dest_type in ("postgresql", "redshift") and max_workers == 1
                else {}
            ),
        )
        try:
            return with_retry(
                write_op,
                budget=RetryBudget(
                    max_attempts=retry.max_attempts,
                    base_delay_seconds=retry.base_delay_seconds,
                    max_delay_seconds=retry.max_delay_seconds,
                    exponential_base=retry.exponential_base,
                    jitter=retry.jitter,
                ),
                replay_safety=replay_safety,
            )
        except WriteBatchBlocked as blocked:
            details = list(blocked.rejected_details or [])
            if details and job_id:
                from services.quarantine_dlq import persist_rejected_rows

                persist_rejected_rows(
                    job_id=str(job_id),
                    rejected_details=details,
                    source="file_stream_batch_abort",
                    connector=str(
                        getattr(destination, "format", None)
                        or getattr(destination, "kind", None)
                        or ""
                    ),
                )
            raise

    key_source_fields: list[str] = []
    for _target in pk_target_cols:
        _field = _target
        for _m in mappings or []:
            if str(_m.get("target") or "").lower() == _target.lower() and _m.get("source"):
                _field = str(_m["source"])
                break
        key_source_fields.append(_field)

    from services.policy_verification import PolicyFingerprintBook, PolicySampleBook, _identity

    sample_book = PolicySampleBook(key_source_fields, decision.policy)
    fp_book = PolicyFingerprintBook(decision.policy, list(pk_target_cols or []))

    def _key_projection(batch: list[dict]) -> list[list[Any]]:
        """Target-named key cells per record; duplicates stay (census dedupes)."""
        out: list[list[Any]] = []
        for rec in batch:
            row: list[Any] = []
            for field, target in zip(key_source_fields, pk_target_cols):
                raw = rec.get(field)
                if raw is None and field != target:
                    raw = rec.get(target)
                row.append(raw)
            out.append(row)
        return out

    def _process_file_chunk(idx: int, batch: list[dict]) -> dict[str, Any]:
        # Worker threads do not inherit the caller's contextvars, so each chunk
        # must re-apply the resolved locales before any coercion runs. Auto
        # ("") is applied too: a pooled thread may still hold a prior run's pin.
        set_active_date_locale(date_locale)
        if number_locale:
            set_active_number_locale(number_locale)
        empty = {
            "batch_written": 0,
            "last_checksum": "",
            "dest_summary": {},
            "fingerprints": [],
            "rejected": 0,
            "coerced_null": 0,
            "warnings": [],
            "rejected_details": [],
            "batch_rows": 0,
            "overwrite_keys": [],
        }
        if not batch:
            return empty
        policy_sample: list[dict] = []
        if sample_book.active:
            # Uncapped inside the chunk so a later image of an early key is
            # not dropped before the parent applies the fifty-row cap.
            chunk_sample = PolicySampleBook(key_source_fields, decision.policy)
            chunk_sample.add_batch(batch, limit=None)
            policy_sample = chunk_sample.export()
        headers = columns or (list(batch[0].keys()) if batch else [])
        # Overwrite keys need the dict rows — collect before spill clears them.
        overwrite_keys = (
            records_to_key_tuples(batch, pk_target_cols, mappings)
            if overwrite_keys_acc is not None
            else None
        )
        if keyed_census_acc is not None:
            # Probe dest key hits before this batch writes (its own inserts
            # would otherwise read back as pre-existing). Key tuples only, so
            # the spooled path keeps its memory bound.
            observe_keyed_batch(
                keyed_census_acc,
                headers=list(pk_target_cols),
                rows=_key_projection(batch),
                mappings=None,
                key_columns=pk_target_cols,
                db_type=dest_type,
                cfg=dest_cfg,
                schema=census_schema,
                table_name=dest_table,
            )
        try:
            if use_source_spool:
                local_warnings = _apply_batch_audit(idx, headers, records=batch)
                fraction_observer.observe_records(batch)
                spill = spill_engine_write_records(
                    batch,
                    headers,
                    mappings,
                    extra=dest_extra,
                    clear_records=True,
                )
                try:
                    batch_written, last_checksum, dest_summary = _run_file_write(
                        idx, headers, [], source_spool=spill.spool
                    )
                    skipped_keys = {
                        str(key)
                        for key in ((dest_summary or {}).get("skipped_identity_keys") or [])
                    }
                    if fp_book.active:
                        fingerprints, fingerprint_identities = _spool_aligned(
                            spill.spool, skipped_keys
                        )
                    else:
                        fingerprints = _spool_fingerprints(spill.spool, skipped_keys)
                        fingerprint_identities = None
                    batch_rows = spill.unexpanded_row_count
                finally:
                    spill.close()
            else:
                headers, data_rows = records_to_matrix(batch, columns)
                local_warnings = _apply_batch_audit(idx, headers, rows=data_rows)
                fraction_observer.observe_matrix(headers, data_rows)
                batch_written, last_checksum, dest_summary = _run_file_write(
                    idx, headers, data_rows
                )
                skipped_keys = {
                    str(key)
                    for key in ((dest_summary or {}).get("skipped_identity_keys") or [])
                }
                if fp_book.active:
                    fingerprints, fingerprint_identities = _matrix_aligned(
                        headers, data_rows, skipped_keys
                    )
                else:
                    fingerprints = _matrix_fingerprints(headers, data_rows, skipped_keys)
                    fingerprint_identities = None
                batch_rows = len(data_rows)
        except Exception:
            if keyed_census_acc is not None:
                keyed_census_acc.reverse_last_live_batch()
            raise
        if keyed_census_acc is not None:
            if int(batch_written or 0) == 0:
                keyed_census_acc.reverse_last_live_batch()
            else:
                keyed_census_acc.keep_last_live_batch()
        return {
            "batch_written": batch_written,
            "last_checksum": last_checksum,
            "dest_summary": dest_summary,
            "fingerprints": fingerprints,
            "fingerprint_identities": fingerprint_identities,
            "policy_sample": policy_sample,
            "rejected": int(dest_summary.get("rejected_rows", 0) or 0),
            "coerced_null": int(dest_summary.get("coerced_null_rows", 0) or 0),
            "warnings": (dest_summary.get("warnings") or [])[:10] + local_warnings,
            # Full rejected_details for DLQ — never truncate before persist.
            "rejected_details": list(dest_summary.get("rejected_details") or []),
            "batch_rows": batch_rows,
            "overwrite_keys": overwrite_keys,
        }

    first_index = chunk_idx + 1
    batch_enum = enumerate(batch_iter, start=first_index)

    def _apply_file_result(idx: int, result: dict[str, Any]) -> None:
        nonlocal written, rejected_total, coerced_null_total, last_checksum, dest_summary, source_rows_seen
        if overwrite_keys_acc is not None:
            if "overwrite_keys" in result:
                overwrite_keys_acc.observe_tuples(result.get("overwrite_keys"))
            elif result.get("batch_rows"):
                overwrite_keys_acc.observe_tuples(None)
        if fp_book.active:
            fp_book.add_aligned(
                list(result.get("fingerprint_identities") or []),
                list(result.get("fingerprints") or []),
            )
        elif result["fingerprints"]:
            fp_accumulator.add_many(result["fingerprints"])
            if fingerprint_sink is not None:
                fingerprint_sink.add_many(result["fingerprints"])
        if sample_book.active and result.get("policy_sample"):
            sample_book.add_batch(list(result.get("policy_sample") or []), limit=50)
        # Batches a resumed run skipped were full-size, so they sit before this one.
        batch_start = (chunk_idx * batch_size if resumed else 0) + source_rows_seen
        source_rows_seen += int(result.get("batch_rows") or 0)
        written += result["batch_written"]
        rejected_total += result["rejected"]
        coerced_null_total += result.get("coerced_null", 0)
        warning_samples.extend(result["warnings"])
        new_details = rebase_batch_rejects(
            result.get("rejected_details"),
            batch_start=batch_start,
            row_basis="shaped_read" if shape_runner is not None else "",
        )
        rejected_details.extend(new_details)
        last_checksum = result["last_checksum"] or last_checksum
        batch_summary = result.get("dest_summary")
        if isinstance(batch_summary, dict) and batch_summary:
            # Merge batch writer meta; accumulate written_ids across chunks.
            prior_ids = list(dest_summary.get("written_ids") or [])
            # The pre-write count belongs to the FIRST batch: later batches see
            # rows this job already appended, which would hide the delta.
            prior_precount = dest_summary.get(PRECOUNT_KEY)
            prior_key_addressed = dest_summary.get(KEY_ADDRESSED_KEY)
            prior_skipped = int(dest_summary.get("rows_skipped") or 0)
            from services.millisecond_fit import merge_truncations

            # Values a millisecond carrier truncated under the ack, run total (D148).
            ms_truncated = merge_truncations(dest_summary, batch_summary)
            dest_summary = dict(batch_summary)
            dest_summary.update(ms_truncated)
            # A SQL/document writer stamps the rows it *wrote* (target-named,
            # already transformed) as ``reconcile_sample``. Gate-8 reads that
            # key as SOURCE rows and applies each mapping's transform again,
            # so a non-idempotent transform (hash_pii, mask_pii) compared
            # hash(hash(x)) with hash(x) and rolled a correct load back (D184).
            # The file route's Gate-8 sample is the reader's parse output,
            # stashed below — the same rule stream.py follows.
            dest_summary.pop("reconcile_sample", None)
            dest_summary["duplicate_policy"] = decision.policy
            dest_summary["duplicate_policy_reason"] = decision.reason
            if keep_last_key:
                # Gate-8 collapses its digest on this stamp; a batch summary drops it.
                dest_summary["in_file_dedupe"] = "keep_last"
            dest_summary["rows_skipped"] = prior_skipped + int(
                batch_summary.get("rows_skipped") or 0
            )
            if copy_declines:
                dest_summary["copy_fast_path"] = "declined"
                dest_summary["copy_decline_reason"] = copy_declines[0]
                dest_summary["copy_decline_reasons"] = copy_declines[:8]
            if prior_precount is not None:
                dest_summary[PRECOUNT_KEY] = prior_precount
            if prior_key_addressed:
                dest_summary[KEY_ADDRESSED_KEY] = True
            batch_ids = list(batch_summary.get("written_ids") or [])
            if prior_ids or batch_ids:
                merged: list[str] = []
                seen: set[str] = set()
                for x in prior_ids + batch_ids:
                    s = str(x)
                    if not s or s in seen:
                        continue
                    seen.add(s)
                    merged.append(s)
                    if len(merged) >= 500:
                        break
                dest_summary["written_ids"] = merged

        # Persist batch quarantine before continuing — crash must not lose DLQ.
        if new_details and job_id:
            from services.quarantine_dlq import persist_rejected_rows

            persist_rejected_rows(
                job_id=str(job_id),
                rejected_details=new_details,
                source="file_stream_batch",
                connector=str(
                    getattr(destination, "format", None)
                    or getattr(destination, "kind", None)
                    or ""
                ),
            )

        checkpoint.chunk_index = idx
        checkpoint.rows_processed = written
        # Persist cumulative quarantine counts so a resume after a crash restores
        # them and Gate-8 conservation still balances across passes.
        checkpoint.rejected_rows = rejected_total
        checkpoint.coerced_null_rows = coerced_null_total
        checkpoint.checksum = last_checksum
        checkpoint.phase = "writing"
        checkpoint.status = "running"
        # Durable resume requires a real job id. Path / ad-hoc streams with an
        # empty job_id must not hard-fail on job-store reject (no resume contract).
        durable_job = str(job_id or getattr(checkpoint, "job_id", "") or "").strip()
        if durable_job:
            checkpoint.job_id = durable_job
            checkpoint_service.require_save(checkpoint)
        if dest_type == "snowflake":
            sf_conn_state["session_ready"] = True
        if on_checkpoint:
            on_checkpoint(idx, chunks, written, checkpoint.to_dict())

    if snowflake_stage:
        from services.snowflake_file_manifest import drop_stage, snowflake_file_status

        manifest_conn = _ensure_snowflake_conn()
        drop_stage(manifest_conn, snowflake_stage)
        if snowflake_file_status(
            manifest_conn,
            database=str(dest_cfg.get("database") or ""),
            schema=str(getattr(destination, "schema", "") or dest_cfg.get("schema") or "PUBLIC"),
            connector=str(manifest_identity.get("connector") or ""),
            path=str(manifest_identity.get("path") or filename or ""),
            sha256=_file_sha,
            dest_table=manifest_dest_table,
            schedule_id=manifest_schedule_id,
        ) == "loaded":
            try:
                manifest_conn.close()
            except Exception:
                pass
            sf_conn_state["conn"] = None
            dest_summary["file_manifest_status"] = "loaded"
            dest_summary["sync_mode"] = effective_sync
            dest_summary["source_row_count"] = 0
            dest_summary["source_row_count_source"] = "file_manifest"
            dest_summary["rejected_rows"] = 0
            dest_summary["rows_written"] = 0
            return 0, ddl_log, dest_summary, columns

    if hold_manifest:
        from services.file_manifest import claim_file

        manifest_conn = _ensure_pg_conn()
        manifest_schema = str(getattr(destination, "schema", "") or dest_cfg.get("schema") or "public")
        manifest_claim = claim_file(
            manifest_conn,
            dialect="postgresql",
            schema=manifest_schema,
            connector=str(manifest_identity.get("connector") or ""),
            path=str(manifest_identity.get("path") or filename or ""),
            size=int(manifest_identity.get("size") or 0),
            mtime=str(manifest_identity.get("mtime") or ""),
            sha256=str(manifest_identity.get("sha256") or ""),
            job_id=str(manifest_identity.get("job_id") or job_id or ""),
            dest_table=manifest_dest_table,
            schedule_id=manifest_schedule_id,
        )
        if manifest_claim == "skip":
            try:
                manifest_conn.rollback()
            except Exception:
                pass
            try:
                manifest_conn.close()
            except Exception:
                pass
            pg_conn_state["conn"] = None
            dest_summary["file_manifest_status"] = "loaded"
            dest_summary["sync_mode"] = effective_sync
            dest_summary["source_row_count"] = 0
            dest_summary["source_row_count_source"] = "file_manifest"
            dest_summary["rejected_rows"] = 0
            dest_summary["rows_written"] = 0
            return 0, ddl_log, dest_summary, columns
        from connectors.write_resilience import PgOverwriteTransaction, bind_overwrite_transaction

        held_manifest = PgOverwriteTransaction()
        bind_overwrite_transaction(manifest_conn, held_manifest)
        held_manifest.begin(job_id=str(job_id or ""))

    def _release_manifest_claim(success: bool, rows: int) -> None:
        nonlocal manifest_claim
        conn = pg_conn_state.get("conn")
        if conn is None or manifest_claim != "load":
            return
        if success:
            from services.file_manifest import complete_file

            complete_file(
                conn,
                dialect="postgresql",
                schema=str(getattr(destination, "schema", "") or dest_cfg.get("schema") or "public"),
                connector=str(manifest_identity.get("connector") or ""),
                path=str(manifest_identity.get("path") or filename or ""),
                sha256=str(manifest_identity.get("sha256") or ""),
                rows=int(rows or 0),
                dest_table=manifest_dest_table,
                schedule_id=manifest_schedule_id,
            )
            dest_summary["file_manifest_status"] = "loaded"
        from connectors.write_resilience import finish_held_overwrite

        finish_held_overwrite(conn, success=success)
        manifest_claim = ""

    write_started = time.perf_counter()
    try:
        first_idx, first_batch = next(batch_enum)
    except StopIteration:
        if manifest_claim == "load":
            _release_manifest_claim(success=bool(columns), rows=0)
            conn = pg_conn_state.get("conn")
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass
                pg_conn_state["conn"] = None
        if snowflake_stage:
            conn = sf_conn_state.get("conn")
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass
                sf_conn_state["conn"] = None
        if incremental and cursor_key:
            # An incremental sync whose cursor bound left nothing is a correct
            # no-op, not an empty file: the rows are already at rest and the
            # watermark stays where it is.
            dest_summary["sync_mode"] = effective_sync
            dest_summary["source_row_count"] = 0
            dest_summary["source_row_count_source"] = "incremental_no_new_rows"
            dest_summary["rejected_rows"] = 0
            dest_summary["incremental_watermark"] = watermark or ""
            return 0, ddl_log, dest_summary, columns
        if columns:
            # A readable file that has headers and no data rows is an empty
            # load, not a broken file. Gate-8 treats it as a quiet poll when
            # the pre-write count was measured.
            dest_summary["sync_mode"] = effective_sync
            dest_summary["source_row_count"] = 0
            dest_summary["source_row_count_source"] = "headers_only"
            dest_summary["rejected_rows"] = 0
            dest_summary["rows_written"] = 0
            return 0, ddl_log, dest_summary, columns
        raise ValueError("No records found in file")

    try:
        # Process the first batch synchronously so DDL (table/index creation) is
        # committed before any parallel workers try to insert into the new table.
        _apply_file_result(first_idx, _process_file_chunk(first_idx, first_batch))

        if shares_one_destination_connection(max_workers):
            # The shared Postgres/Snowflake handle was opened on this thread.
            # OrderedChunkRunner would write the tail from a pool thread and
            # stall the load after the first committed pages.
            for idx, item in batch_enum:
                _apply_file_result(idx, _process_file_chunk(idx, item))
        else:
            with OrderedChunkRunner(max_workers=max_workers) as runner:
                for idx, result in runner.run(batch_enum, _process_file_chunk):
                    _apply_file_result(idx, result)
        if not written and rejected_total and not dest_summary.get("skipped_identity_keys"):
            # Every row was held out: refused inside the write so the undo
            # below runs and a held overwrite rolls back instead of
            # publishing an empty destination.
            from .engine_destination import all_rows_quarantined_blocked

            dest_summary["all_rows_held_out"] = True
            if job_id:  # each batch's findings are already on the DLQ
                dest_summary["quarantine_dlq_persisted_count"] = len(rejected_details)
            raise all_rows_quarantined_blocked(
                rejected_details, rejected_total, dest_summary, rows=rejected_total
            )
        if snowflake_stage:
            from services.snowflake_file_manifest import commit_staged_snowflake_file

            outcome = commit_staged_snowflake_file(
                _ensure_snowflake_conn(),
                database=str(dest_cfg.get("database") or ""),
                schema=str(
                    getattr(destination, "schema", "")
                    or dest_cfg.get("schema")
                    or "PUBLIC"
                ),
                stage_table=snowflake_stage,
                target_table=dest_table,
                columns=list(target_cols),
                conflict_columns=list(pk_target_cols or []),
                write_mode=write_mode,
                connector=str(manifest_identity.get("connector") or ""),
                path=str(manifest_identity.get("path") or filename or ""),
                size=int(manifest_identity.get("size") or 0),
                mtime=str(manifest_identity.get("mtime") or ""),
                sha256=_file_sha,
                job_id=str(manifest_identity.get("job_id") or job_id or ""),
                rows=int(written or 0),
                dest_table=manifest_dest_table,
                schedule_id=manifest_schedule_id,
            )
            dest_summary["file_manifest_status"] = "loaded"
            if outcome == "skip":
                written = 0
                dest_summary["rows_written"] = 0
                dest_summary["source_row_count"] = 0
                dest_summary["source_row_count_source"] = "file_manifest"
    except BaseException as _write_exc:
        # X-9: undo ran only on reconcile-verification failures, so a transform
        # refusal / writer reject left committed batches in the destination.
        # Run the same undo here (empty-dest cleanup, table drop on create-new)
        # and carry the note on the exception so the engine's failure message
        # reports it.
        # D102: a user cancel is NOT a failed batch — the committed prefix
        # stays in the destination and cancel_outcome reports it verbatim.
        from services.error_handling import TransferCancelled

        if isinstance(_write_exc, TransferCancelled) and not getattr(
            _write_exc, "superseded", False
        ):
            # D199 — writers have stopped; the destination's count is the
            # number the cancel message states.
            from services.job_status import measure_cancel_landing

            measure_cancel_landing(
                _write_exc,
                dest_type=dest_type,
                dest_cfg=dest_cfg,
                table=str(dest_table),
                sync_mode=str(effective_sync or ""),
                rows_before=dest_summary.get(PRECOUNT_KEY),
                table_existed_before=dest_summary.get("dest_table_existed_before"),
                write_mode=str(write_mode or ""),
                atomic_overwrite=bool(pg_overwrite_one_txn),
            )
        if not isinstance(_write_exc, TransferCancelled):
            try:
                from services.batch_undo import (
                    undo_failed_batch_if_dest_was_empty,
                )

                _undo_note = undo_failed_batch_if_dest_was_empty(
                    destination=destination,
                    dest_summary=dest_summary,
                    sync_mode=effective_sync,
                )
                if _undo_note:
                    setattr(_write_exc, "failed_batch_undo_note", _undo_note)
            except Exception:  # noqa: BLE001 - undo must not hide the write failure
                pass
        raise
    finally:
        if snowflake_stage:
            staged = sf_conn_state.get("conn")
            if staged is not None:
                from services.snowflake_file_manifest import drop_stage

                drop_stage(staged, snowflake_stage)
        for state in (sf_conn_state, pg_conn_state):
            conn = state.get("conn")
            if conn is not None:
                if state is pg_conn_state and not dest_server_version:
                    from services.connector_versions import server_version_from_connection

                    dest_server_version = server_version_from_connection(conn)
                if state is pg_conn_state:
                    import sys

                    from connectors.write_resilience import finish_held_overwrite

                    manifest_ok = sys.exc_info()[0] is None
                    if manifest_claim == "load":
                        _release_manifest_claim(success=manifest_ok, rows=int(written or 0))
                    else:
                        finish_held_overwrite(conn, success=manifest_ok)
                try:
                    conn.close()
                except Exception as exc:
                    logging.getLogger(__name__).debug(
                        "Exception suppressed: %s", exc, exc_info=exc
                    )
                state["conn"] = None

    phase_profile.add(
        PHASE_TRANSFORM_WRITE,
        time.perf_counter() - write_started,
        rows=int(written or 0),
    )
    if written == 0 and rejected_total == 0 and coerced_null_total == 0:
        raise ValueError("No records found in file")
    # A run that held every row out was refused inside the write above.

    if fp_book.active:
        fp_book.flush(fp_accumulator)
        if fingerprint_sink is not None:
            fingerprint_sink.add_many(fp_book.survivors.values())
            if fp_book.loose:
                fingerprint_sink.add_many(fp_book.loose)
        if fp_book.dropped:
            dropped = int(fp_book.dropped)
            dest_summary["rows_skipped"] = int(dest_summary.get("rows_skipped") or 0) + dropped
            dest_summary["collapsed_duplicate_rows"] = int(
                dest_summary.get("collapsed_duplicate_rows") or 0
            ) + dropped
            # The writer floor already charged these images as quarantine
            # when it knew the source population. They are skipped, once.
            from connectors.sql_write_materialize import release_collapsed_from_quarantine

            rejected_total = release_collapsed_from_quarantine(
                rejected_total,
                rejected_details,
                dropped,
            )
    # Write-pass fingerprints hash the rows just sent. A second parse is a
    # different read: identity alignment is that parse's (key, hash) multiset
    # matching the write pass. Resume still re-scans when this process only
    # fingerprinted the tail — a tail digest against a full destination is a
    # false mismatch. ``RECONCILE_SOURCE_REREAD=0`` cannot suppress that rescan.
    from services.source_reread import align_source_populations, should_reread_file_source

    partial_write_pass = bool(resumed and int(fp_accumulator.total) < int(total_rows or 0))
    want_reread = should_reread_file_source(
        file_type=file_type,
        dest_type=dest_type,
        incremental=incremental,
        partial_write_pass=partial_write_pass,
    )
    full_source_rows = 0
    final_checksum = ""
    checksum_started = time.perf_counter()
    if want_reread:
        try:
            reread_acc, full_source_rows = fingerprint_parsed_file(
                file_type=file_type,
                content=content,
                filename=filename,
                batch_size=batch_size,
                read_options=read_options,
                columns=columns,
                mappings=mappings,
                target_cols=target_cols,
                column_types=column_types,
                fingerprint_dest_types=fingerprint_dest_types,
                dest_type=dest_type,
                error_policy=stream_error_policy,
                pk_target_cols=list(pk_target_cols or []),
                source_filter=source_filter,
                incremental=bool(incremental and cursor_key),
                cursor_source_col=cursor_source_col,
                watermark=watermark,
                cursor_pk_source=cursor_pk_source,
                shape_recipe=(
                    getattr(shape_runner, "recipe", None) if shape_runner is not None else None
                ),
                use_source_spool=use_source_spool,
                dest_extra=dest_extra,
                duplicate_policy=decision.policy,
                workspace_id=getattr(shape_runner, "workspace_id", ""),
                keep_last_key=keep_last_key,
                destination=destination,
                tie_rescue=tie_rescue,
            )
        except Exception:
            if partial_write_pass:
                raise
            logging.getLogger(__name__).warning(
                "independent file re-read failed", exc_info=True
            )
            reread_acc = None
        if reread_acc is not None and reread_acc.total:
            if fp_accumulator.total:
                alignment = align_source_populations(fp_accumulator, reread_acc)
                write_pass_checksum = fp_accumulator.digest()
            else:
                alignment = {
                    "identity_hash_aligned": False,
                    "write_pass_rows": 0,
                    "reread_rows": int(reread_acc.total),
                    "reason": "write_pass_empty",
                }
                write_pass_checksum = ""
            final_checksum = reread_acc.digest()
            dest_summary["identity_alignment"] = alignment
            dest_summary["identity_hash_aligned"] = bool(
                alignment.get("identity_hash_aligned")
            )
            dest_summary["write_pass_checksum"] = write_pass_checksum
            dest_summary["checksum_mode"] = "source_reread"
            dest_summary["source_independently_reread"] = True
            dest_summary["checksum_note"] = (
                "Independent file re-read after the write. "
                f"Identity alignment: {alignment.get('reason')}."
            )
        else:
            final_checksum = (
                fp_accumulator.digest() if fp_accumulator.total else last_checksum
            )
            dest_summary["source_independently_reread"] = False
            dest_summary["identity_hash_aligned"] = False
            dest_summary["checksum_mode"] = (
                "inline_write_pass" if final_checksum else "source_reread_unavailable"
            )
            dest_summary["checksum_note"] = (
                "Independent file re-read produced no fingerprints. "
                "Write-pass digest kept; source was not independently re-read."
            )
    else:
        final_checksum = fp_accumulator.digest() if fp_accumulator.total else last_checksum
        dest_summary["source_independently_reread"] = False
        dest_summary["identity_hash_aligned"] = False
        if final_checksum:
            dest_summary["checksum_mode"] = "inline_write_pass"
    if not fp_accumulator.total and (
        not final_checksum
        or final_checksum == _EMPTY_INPUT_SHA256
        or (
            source_rows_seen > 0
            and dest_summary.get("checksum_mode") != "source_reread"
        )
    ):
        final_checksum, fallback_mode = _checksum_without_fingerprints(
            source_rows=source_rows_seen,
            fingerprint_rows=0,
            writer_checksum=last_checksum,
        )
        last_checksum = final_checksum
        dest_summary["checksum_mode"] = fallback_mode
    phase_profile.add(
        PHASE_CHECKSUM,
        time.perf_counter() - checksum_started,
        rows=int(full_source_rows or getattr(fp_accumulator, "total", 0) or 0),
    )
    dest_summary["phase_profile"] = phase_profile.snapshot()

    from services.watermark_tie_keys import mark_to_store

    mark, tie_meta = mark_to_store(tie_rescue, stored_mark, running_cursor) if incremental else (None, {})
    if cursor_key and mark:
        from services.watermark_unsaved import save_after_rows

        # Round 14: a refused save is recorded; the run verifies what landed.
        save_after_rows(
            dest_summary,
            cursor_key,
            mark,
            before=stored_mark,
            metadata={
                "job_id": job_id,
                "sync_mode": effective_sync,
                # A watermark is a value of one column; record which one so a
                # later run on a different cursor cannot inherit it.
                "cursor_column": cursor_source_col,
                # The column a composite watermark is decodable on (QA ACC-02).
                "tiebreak_column": cursor_pk_source,
                # Round 12: the exact keys delivered at the mark's cursor value.
                **tie_meta,
            },
        )
        dest_summary["incremental_watermark"] = running_cursor or mark
    dest_summary.update(tie_seen)

    dest_summary["checksum"] = final_checksum or last_checksum
    # A checksum with no mode is the write-pass digest. Do not overwrite
    # source_reread — that stamp is what Gate-8 uses to leave writer-ack.
    if dest_summary.get("checksum") and not dest_summary.get("checksum_mode"):
        dest_summary["checksum_mode"] = "inline_write_pass"
    dest_summary["connector_versions"] = _file_route_versions(
        file_type=file_type,
        dest_type=dest_type,
        dest_server=dest_server_version,
    )
    dest_summary["rejected_rows"] = rejected_total
    dest_summary["coerced_null_rows"] = coerced_null_total
    dest_summary["rejected_details"] = list(rejected_details)
    dest_summary["rejected_details_sample"] = list(rejected_details)[:200]
    dest_summary["warnings"] = unique_preserve_warnings(warning_samples, limit=10)
    dest_summary["warnings_suppressed"] = max(
        0, len({str(w).strip() for w in warning_samples if str(w).strip()}) - len(dest_summary["warnings"])
    )
    dest_summary["error_policy"] = "quarantine" if (rejected_total or coerced_null_total) else "none"
    dest_summary["sync_mode"] = effective_sync
    stamp_overwrite_source_keys(dest_summary, overwrite_keys_acc)
    if keyed_census_acc is not None:
        census = keyed_census_acc.to_census()
        if census is not None:
            census = census_for_duplicate_policy(census, dest_summary.get("duplicate_policy"))
            dest_summary[CENSUS_KEY] = census.to_dict()
    if pk_target_cols:
        dest_summary["conflict_columns"] = list(pk_target_cols)
        dest_summary["primary_key_columns"] = list(pk_target_cols)
    if sample_book.active:
        policy_rows = sample_book.sample()
        if policy_rows:
            # Source-keyed survivors. The peek is the first rows and would
            # compare 183.95 against the 184.95 the upsert kept.
            dest_summary["reconcile_sample"] = policy_rows
    _stash_file_reconcile_sample(
        dest_summary,
        sample_rows,
        source_filter=source_filter,
        incremental=incremental,
        cursor_key=cursor_key,
        cursor_source_col=cursor_source_col,
        watermark=watermark,
        cursor_pk_source=cursor_pk_source,
        pk_target_cols=list(pk_target_cols or []),
        cursor_type=column_types.get(cursor_source_col, ""),
        tie_rescue=tie_rescue,
        delta_sample=None if shape_runner is not None else delta_sample,
    )
    # Reader-side population for Gate-8. Never invent from written + held_out —
    # that circularly balances short reads and hides silent under-delivery. On a
    # resumed run ``source_rows_seen`` counts only the tail after the checkpoint,
    # so the full-file re-scan count (all source rows read) is preferred; using
    # the tail while ``written`` includes prior progress mis-accounts Gate-8.
    measured_digits = fraction_observer.digits()
    if measured_digits:
        dest_summary["source_fractional_digits"] = measured_digits
    if resumed and full_source_rows > 0:
        dest_summary["source_row_count"] = int(full_source_rows)
        dest_summary["source_row_count_source"] = "full_rescan_rows"
    elif shape_runner is not None and shape_raw_rows_read > 0:
        # The batches were counted after shaping, so they exclude the rows the
        # recipe removed. Those rows were read, and the ledger states them as
        # ``rows_shaped_out`` — the read population must include them.
        dest_summary["source_row_count"] = int(shape_raw_rows_read)
        dest_summary["source_row_count_source"] = "shape_read_rows"
    elif source_rows_seen > 0:
        dest_summary["source_row_count"] = int(source_rows_seen)
        dest_summary["source_row_count_source"] = "batch_rows"
    elif int(getattr(fp_accumulator, "total", 0) or 0) > 0:
        dest_summary["source_row_count"] = int(fp_accumulator.total)
        dest_summary["source_row_count_source"] = "fingerprint_accumulator"
    else:
        dest_summary["source_row_count_source"] = "unmeasured"
        dest_summary.pop("source_row_count", None)

    if dest_type in ("postgresql", "mysql", "redshift") and job_id:
        try:
            from connectors.write_resilience import cleanup_write_ledger
        except ImportError:
            cleanup_write_ledger = None  # type: ignore
        if cleanup_write_ledger is not None:
            cleanup_write_ledger(dest_type=dest_type, cfg=dest_cfg, job_id=job_id)

    dest_summary["rows_written"] = int(written or 0)
    if resumed:
        # The reversibility backstop compares only the rows this attempt wrote.
        from services.reversibility_enforce import RESUMED_KEY

        dest_summary[RESUMED_KEY] = resumed_from_rows
    # The exact type basis this stream fingerprinted on — Gate-8's dest
    # read-back must hash against it (SQLite TEXT degrade; see stream.py).
    dest_summary.setdefault("gate8_digest_types", dict(fingerprint_dest_types))
    # C04/X-87/X-88: name the empty-cell rule applied and how many cells it
    # NULL-landed (codec unquoted-empty + carrier bind on non-text '').
    dest_summary.update(dest_summary_extra_cells)
    dest_summary["empty_string_as_null_cells"] = int(empty_cell_nulls[0])
    _stamp_reconcile_sample_locale(dest_summary, number_locale)
    _keep_file_identity(dest_summary, file_identity)
    return written, ddl_log, dest_summary, columns
