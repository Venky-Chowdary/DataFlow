"""Source-side duplicate-key probe for preflight.

Database sources can be larger than the sample used by G9, so a 100-row sample
may miss duplicates that later cause a write-batch failure. This module runs a
cheap source-side query (SQL GROUP BY or MongoDB aggregation) to find repeated
values for the resolved identity key before the transfer is approved.

Honesty contract:
- ``status="ran"`` means the probe query completed (findings may be empty = clean).
- ``skipped_unsupported`` / ``error`` must NEVER be stamped as full-selected coverage.
- Callers fail-closed when uniqueness is required but the probe did not run.
- Composite identity uses ``GROUP BY c1, c2, …`` — never invent single-column
  uniqueness from the first composite column alone.
"""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass, field
from typing import Any, Literal

from services.value_serializer import cell_to_string

logger = logging.getLogger(__name__)

ProbeStatus = Literal[
    "ran",
    "skipped_no_pk",
    "skipped_no_source",
    "skipped_unsupported",
    "skipped_callable",
    "error",
]

# SQL path: the duplex SQL families plus the SQLAlchemy dialects the generic
# driver serves. Keyed on engine family — a hosted tile (``alloydb``,
# ``amazon_rds_mysql``, ``sql_server``, ``amazon_rds_oracle``, ``pgvector``)
# is its family through :func:`is_sqlish_source`, never a spelling listed here.
SQLISH_SOURCE_TYPES = frozenset({
    "postgresql", "mysql", "sqlserver", "oracle", "redshift",
    "synapse", "db2", "sqlite", "duckdb", "generic_sql", "h2",
    "snowflake", "bigquery", "databricks", "clickhouse", "trino", "presto", "questdb",
})


def is_sqlish_source(kind: str | None) -> bool:
    """True when a GROUP BY / catalog probe can address this engine."""
    from src.transfer.engine_family import family_or_kind

    return family_or_kind(kind) in SQLISH_SOURCE_TYPES


# Sources whose whole payload is readable, so uniqueness is proven by scanning
# it rather than by asking the engine to GROUP BY. These have no query language
# to push the aggregation into, and skipping them failed every uniqueness-required
# sync closed — a file the platform can read end to end is the one case where
# population proof is always available.
OBJECT_PAYLOAD_SOURCE_TYPES = frozenset({
    "s3", "minio", "s3_compatible", "aws_s3",
    "gcs", "google_cloud_storage",
    "adls", "azure_blob_storage", "azure_data_lake", "azure_data_lake_storage",
    "sftp",
})

# Keyspace / document / log sources with no identity aggregate to push down,
# whose whole population is still readable through the batch reader the
# transfer uses. Same proof as an object payload: scan and count, cap-aware.
# Kafka uniqueness is a topic payload scan (watermarks bound the log), not
# SQL GROUP BY.
READER_PAGED_SOURCE_TYPES = frozenset(
    {"redis", "elasticsearch", "opensearch", "kafka", "qdrant"}
)

# Warehouse emulators (fakesnow is DuckDB; goccy BQ has no INFORMATION_SCHEMA
# the SQLAlchemy inspector can see) still expose every seeded row through the
# transfer reader. SQL GROUP BY that cannot address the catalog object must
# not fail-close uniqueness — scan the readable population instead.
_SQL_INSPECT_FALLBACK_TYPES = frozenset({"snowflake", "bigquery"})

# Lakehouse snapshot (filesystem CoW or catalog files): no SQL GROUP BY to
# push down. The transfer reader already pages the current snapshot, so
# uniqueness is the same payload scan as Redis / object stores.
ICEBERG_SOURCE_TYPES = frozenset({"iceberg", "apache_iceberg"})
REST_API_SOURCE_TYPES = frozenset({"rest_api", "rest"})

#: Sources whose population the payload scan can page through.
PAYLOAD_SCANNED_SOURCE_TYPES = (
    OBJECT_PAYLOAD_SOURCE_TYPES
    | READER_PAGED_SOURCE_TYPES
    | ICEBERG_SOURCE_TYPES
    | REST_API_SOURCE_TYPES
)

PROBED_SOURCE_TYPES = (
    SQLISH_SOURCE_TYPES
    | frozenset(
        {
            "mongodb",
            "mongodb_atlas",
            "dynamodb",
            "amazon_dynamodb",
            "redis",
            "salesforce",
            "stripe",
        }
    )
    | PAYLOAD_SCANNED_SOURCE_TYPES
)

#: Paged readers (Redis, Kafka) still stop here and report partial coverage.
#: Object files do not use this cap: they stream once through hash partitions.
_PAYLOAD_SCAN_CAP = 10_000_000
_PAYLOAD_PAGE = 10_000

_OBJECT_STORE_FOR_DB = {
    "s3": "s3",
    "minio": "s3",
    "s3_compatible": "s3",
    "aws_s3": "s3",
    "gcs": "gcs",
    "google_cloud_storage": "gcs",
    "adls": "adls",
    "azure_blob_storage": "adls",
    "azure_data_lake": "adls",
    "azure_data_lake_storage": "adls",
}


@dataclass
class SourceDuplicateProbeResult:
    """Structured probe outcome — never invent population proof from a skip."""

    findings: list[dict[str, Any]] = field(default_factory=list)
    status: ProbeStatus = "skipped_no_source"
    message: str = ""
    db_type: str = ""
    primary_key_columns: list[str] = field(default_factory=list)
    #: Source rows with a NULL in any key column, counted on the population
    #: (``None`` when this source kind was not counted). GROUP BY folds NULL
    #: keys into one group, so a single NULL never shows up as a duplicate.
    null_key_rows: int | None = None

    @property
    def ran(self) -> bool:
        return self.status == "ran"


def _normalize_pk_columns(
    primary_key: str = "",
    primary_key_columns: list[str] | None = None,
) -> list[str]:
    cols = [str(c).strip() for c in (primary_key_columns or []) if str(c or "").strip()]
    if cols:
        return cols
    raw = str(primary_key or "").strip()
    if not raw:
        return []
    if "," in raw:
        return [p.strip() for p in raw.split(",") if p.strip()]
    return [raw]


def _identity_cell(value: Any) -> str:
    """One identity cell on the transfer wire.

    ``str(value)`` invented ``True`` / ``1E+2`` / a Python ``b'...'`` repr and
    a space timestamp. ``None`` used a private ``\\x00NULL`` token, then
    findings collapsed it to ``""`` so Validate could not tell NULL from empty.
    """
    return cell_to_string(value, preserve_sql_null=True)


def _finding_value(columns: list[str], values: tuple[Any, ...]) -> Any:
    """Scalar for single-col (backward compat); joined label for composite."""
    if len(columns) == 1:
        return values[0] if values else None
    parts = [str(v) for v in values]
    return "(" + ", ".join(parts) + ")"


def _pk_header_indexes(
    pk_columns: list[str], headers: list[str]
) -> tuple[list[int], list[str]]:
    """(positions, missing) of each pk in the payload headers.

    Exact match first; a case-folded match only when unambiguous — a
    case-folding engine (Snowflake, Oracle) stores unquoted identifiers
    uppercased while the declared mapping keeps the typed name. Two headers
    that fold equal (``ID`` and ``"id"``) stay ambiguous and count missing:
    resolving there would guess at which column is the key.
    """
    idx: list[int] = []
    missing: list[str] = []
    for c in pk_columns:
        if c in headers:
            idx.append(headers.index(c))
            continue
        folded = [i for i, h in enumerate(headers) if h.casefold() == c.casefold()]
        if len(folded) == 1:
            idx.append(folded[0])
        else:
            missing.append(c)
    return idx, missing


def _sql_duplicates(
    cfg: dict[str, Any],
    table: str,
    pk_columns: list[str],
    limit: int = 5,
    *,
    null_counts: dict[str, int] | None = None,
    source_filter: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Duplicate key groups; fills ``null_counts["rows"]`` when a dict is passed.

    ``source_filter`` is the run's own filter: the NULL-key count is the rows
    the run will read (R3, D420), so a filter that removes them leaves 0.
    """
    import sqlalchemy as sa

    from connectors.generic_sql import _engine
    from connectors.sql_identifiers import split_qualified_table
    from services.sql_object_identity import resolve_object_identity

    engine = _engine(cfg)
    schema, table = split_qualified_table(table, (cfg.get("schema") or "").strip() or None)
    # Case-folding engines and Studio ``schema.table`` spellings must address
    # the catalog object, not ``public."public.case_a_src"``.
    from services.row_filter import filter_columns

    filter_cols = filter_columns(source_filter) if source_filter else []
    ident = resolve_object_identity(
        engine, table, schema, columns=list(dict.fromkeys([*pk_columns, *filter_cols]))
    )
    filter_stored = list(filter_cols)
    if ident.exists:
        table = sa.sql.quoted_name(ident.table, True)
        schema = sa.sql.quoted_name(ident.schema, True) if ident.schema else None
        pk_columns = [ident.columns.get(c, c) for c in pk_columns]
        filter_stored = [ident.columns.get(c, c) for c in filter_cols]

    # Build a dialect-agnostic query so SQLAlchemy emits the right LIMIT/TOP/FETCH
    # syntax for SQL Server, Oracle, etc.
    # Quote PK columns the same way as the table: Oracle folds unquoted `id` to
    # ID while create-new SQLAlchemy tables keep lowercase `"id"`.
    tbl = sa.table(table, schema=schema)
    pk_cols = [sa.column(sa.sql.quoted_name(str(c), True)) for c in pk_columns]
    cnt = sa.func.count().label("_cnt")
    stmt = (
        sa.select(*pk_cols, cnt)
        .select_from(tbl)
        .group_by(*pk_cols)
        .having(cnt > 1)
        .limit(limit)
    )

    with engine.connect() as conn:
        if source_filter:
            # The repeats the run reads (R3): re-judge each candidate group with
            # the run's own filter, as the NULL-key count does (D420).
            rows = _filtered_duplicate_groups(
                conn, tbl, pk_cols, filter_cols, filter_stored, source_filter,
                stmt=stmt.limit(None), limit=limit, engine=str(cfg.get("type") or ""),
            )
        else:
            rows = conn.execute(stmt).fetchall()
        if null_counts is not None:
            # D46: a NULL key passed this probe (one NULL is no duplicate) and
            # then failed the keyed write with a misleading error.
            null_stmt = (
                sa.select(sa.func.count())
                .select_from(tbl)
                .where(sa.or_(*[c.is_(None) for c in pk_cols]))
            )
            null_counts["rows"] = int(conn.execute(null_stmt).scalar() or 0)
            if source_filter and null_counts["rows"]:
                null_counts["rows"] = _filtered_null_key_rows(
                    conn, tbl, pk_cols, filter_cols, filter_stored, source_filter,
                    engine=str(cfg.get("type") or ""),
                )

    out: list[dict[str, Any]] = []
    n = len(pk_columns)
    for row in rows:
        vals = tuple(
            _identity_cell(row[i] if i < len(row) else None) for i in range(n)
        )
        count = int(row[n]) if len(row) > n else 1
        out.append(
            {
                "value": _finding_value(pk_columns, vals),
                "values": {pk_columns[i]: vals[i] for i in range(n)},
                "columns": list(pk_columns),
                "count": count,
            }
        )
    return out


def _filtered_duplicate_groups(
    conn: Any,
    tbl: Any,
    pk_cols: list[Any],
    filter_cols: list[str],
    filter_stored: list[str],
    source_filter: dict[str, Any],
    *,
    stmt: Any,
    limit: int,
    engine: str,
    batch: int = 200,
) -> list[tuple]:
    """Key groups that still repeat among the rows the run's source filter keeps.

    ``stmt`` is the unfiltered ``GROUP BY key HAVING count(*) > 1`` (no limit):
    a group whose copies the filter removes is not a repeat the run reads, and
    a ``LIMIT`` on the unfiltered groups could hide every real one behind them.
    Each batch of candidate groups is read back with the filter's columns and
    passed through the reader's predicate (``row_filter`` on wire cells).
    Returns ``(key..., count)`` rows like the unfiltered query.
    """
    import sqlalchemy as sa

    from services.row_filter import iter_filtered_rows
    from services.value_serializer import driver_cell_to_string

    n = len(pk_cols)
    found: list[tuple] = []
    result = conn.execute(stmt)
    while len(found) < limit:
        groups = [tuple(r[:n]) for r in result.fetchmany(batch)]
        if not groups:
            break

        def _match(vals: tuple) -> Any:
            return sa.and_(*[c.is_(None) if v is None else c == v for c, v in zip(pk_cols, vals)])

        cols = [*pk_cols, *[sa.column(sa.sql.quoted_name(str(c), True)) for c in filter_stored]]

        def _kept_rows(where: Any) -> list[tuple]:
            out = []
            for row in conn.execute(sa.select(*cols).select_from(tbl).where(where)).fetchall():
                record = {name: driver_cell_to_string(row[n + i]) for i, name in enumerate(filter_cols)}
                if any(True for _ in iter_filtered_rows([record], source_filter, engine=engine)):
                    out.append(tuple(row[:n]))
            return out

        kept: dict[tuple, int] = {}
        rows = _kept_rows(sa.or_(*[_match(g) for g in groups]))
        group_set = set(groups)
        if any(key not in group_set for key in rows):
            # The engine's key equality (case / pad insensitive collation) put
            # another spelling in a group: count each group on its own.
            kept = {g: len(_kept_rows(_match(g))) for g in groups}
        else:
            for key in rows:
                kept[key] = kept.get(key, 0) + 1
        for group in groups:
            count = kept.get(group, 0)
            if count > 1 and len(found) < limit:
                found.append((*group, count))
    result.close()
    return found


def _filtered_null_key_rows(
    conn: Any,
    tbl: Any,
    pk_cols: list[Any],
    filter_cols: list[str],
    filter_stored: list[str],
    source_filter: dict[str, Any],
    *,
    engine: str,
) -> int:
    """NULL-key rows the run's source filter keeps, judged as the read judges them.

    The filter runs on the reader's wire cells (``row_filter``), so only the
    NULL-key rows are read back, with the columns the filter names, and passed
    through the same predicate.
    """
    import sqlalchemy as sa

    from services.row_filter import iter_filtered_rows
    from services.value_serializer import driver_cell_to_string

    cols = [sa.column(sa.sql.quoted_name(str(c), True)) for c in filter_stored]
    stmt = sa.select(*cols).select_from(tbl).where(sa.or_(*[c.is_(None) for c in pk_cols]))
    kept = 0
    result = conn.execute(stmt)
    while True:
        chunk = result.fetchmany(5000)
        if not chunk:
            return kept
        records = [
            {name: driver_cell_to_string(row[i]) for i, name in enumerate(filter_cols)}
            for row in chunk
        ]
        kept += sum(1 for _ in iter_filtered_rows(records, source_filter, engine=engine))


def _mongo_duplicates(
    cfg: dict[str, Any],
    collection: str,
    pk_columns: list[str],
    limit: int = 5,
) -> list[dict[str, Any]]:
    from pymongo import MongoClient
    from connectors.mongodb_common import guarded_mongo_client

    from connectors.mongodb_common import normalize_mongodb_connection_string

    uri = normalize_mongodb_connection_string(
        cfg.get("connection_string", ""),
        database=cfg.get("database", ""),
        host=cfg.get("host", ""),
        port=int(cfg.get("port") or 0),
        username=cfg.get("username", ""),
        password=cfg.get("password", ""),
        ssl=bool(cfg.get("ssl")),
        auth_source=cfg.get("auth_source", ""),
    )
    client: MongoClient = guarded_mongo_client(uri, serverSelectionTimeoutMS=5000)
    db_name = cfg.get("database") or cfg.get("auth_source") or "test"
    db = client[db_name]
    coll = db[collection]

    try:
        if len(pk_columns) == 1:
            group_id: Any = f"${pk_columns[0]}"
        else:
            group_id = {c: f"${c}" for c in pk_columns}
        pipeline = [
            {"$group": {"_id": group_id, "count": {"$sum": 1}}},
            {"$match": {"count": {"$gt": 1}}},
            {"$limit": limit},
        ]
        rows = list(coll.aggregate(pipeline, maxTimeMS=5000))
    finally:
        client.close()

    out: list[dict[str, Any]] = []
    for r in rows:
        rid = r.get("_id")
        count = int(r.get("count", 1))
        if len(pk_columns) == 1:
            vals = (_identity_cell(rid),)
            values = {pk_columns[0]: vals[0]}
        elif isinstance(rid, dict):
            vals = tuple(_identity_cell(rid.get(c)) for c in pk_columns)
            values = {c: vals[i] for i, c in enumerate(pk_columns)}
        else:
            vals = (_identity_cell(rid),)
            values = {pk_columns[0]: vals[0]}
        out.append(
            {
                "value": _finding_value(pk_columns, vals),
                "values": values,
                "columns": list(pk_columns),
                "count": count,
            }
        )
    return out


def _spill_object(cfg: dict[str, Any], db_type: str, key: str) -> tuple[Any, str] | None:
    """Local spill plus the filename the parser should trust, or None."""
    store = _OBJECT_STORE_FOR_DB.get(db_type)
    bucket = str(cfg.get("database") or cfg.get("bucket") or "")
    if store and bucket and key:
        from connectors.object_store_common import materialize_store_spill

        return materialize_store_spill(store, cfg, bucket, key), key
    if db_type == "sftp":
        from connectors.sftp_reader import materialize_spill

        return materialize_spill(cfg=cfg, bucket=bucket, key=key)
    return None


def _object_payload_duplicates(
    cfg: dict[str, Any],
    db_type: str,
    key: str,
    pk_columns: list[str],
    *,
    limit: int = 5,
) -> tuple[list[dict[str, Any]], int, bool]:
    """Count identity keys across an object payload.

    File and object sources are streamed once from the spill. Paging them
    re-parsed every prefix, so a 2M-row file spent minutes inside one gate
    and then stopped at 1M rows without a proof.
    """
    spilled = _spill_object(cfg, db_type, key)
    if spilled is not None:
        from services.identity_uniqueness import scan_identity_file

        path, filename = spilled
        return scan_identity_file(
            path,
            filename,
            pk_columns,
            limit=limit,
            normalize_key=_normalize_key_cell,
            identity_cell=_identity_cell,
            finding_value=_finding_value,
        )

    return _paged_payload_duplicates(
        cfg, db_type, key, pk_columns, limit=limit
    )


def _kafka_run_start(cfg: dict[str, Any], topic: str) -> dict[str, Any] | None:
    """Where an incremental Kafka run starts reading, as a reader continuation.

    ``None`` reads from the log start: a full refresh (it re-reads the topic),
    a read with no group, or a group that has committed nothing yet (the first
    run reads the whole topic, so the whole topic is its population).
    """
    from connectors.kafka_reader import (
        KAFKA_START_KEY,
        configured_kafka_group_id,
        group_committed_offsets,
    )

    # Only where the engine stamped this run's start (``stamp_kafka_source``):
    # a plan or preview that names no run keeps reading the whole topic.
    extra = cfg.get("extra") if isinstance(cfg.get("extra"), dict) else {}
    stamped = str(cfg.get(KAFKA_START_KEY) or extra.get(KAFKA_START_KEY) or "").strip()
    group = configured_kafka_group_id(cfg)
    if stamped != "committed" or not group:
        return None
    offsets = group_committed_offsets(cfg, topic, group)
    if not offsets:
        return None
    return {"topic": topic, "pending_offsets": offsets, "start_position": "committed"}


def _paged_payload_duplicates(
    cfg: dict[str, Any],
    db_type: str,
    key: str,
    pk_columns: list[str],
    *,
    limit: int = 5,
) -> tuple[list[dict[str, Any]], int, bool]:
    """Count identity keys across an object payload.

    Returns ``(findings, rows_scanned, complete)``. ``complete`` is False when
    the scan hit :data:`_PAYLOAD_SCAN_CAP` — the caller must then refuse to
    claim population coverage, because an unscanned tail can still hold the
    duplicate that a uniqueness-required sync would collide on.

    The object is paged through the same reader the transfer uses, so the probe
    and the load agree on parsing, encoding and column order rather than
    reaching two different answers about the same bytes.
    """
    from services.identity_uniqueness import PartitionedUniqueness
    from src.transfer.batch_readers import CONTINUATION_KWARG, _read_batch_impl
    from src.transfer.connector_capabilities import resolve_driver_type

    # Kafka schema sampling already uses an ephemeral group so it never
    # advances the transfer cursor. Uniqueness is the same contract: a
    # read-only proof scan must not join the job consumer group. Sharing
    # group_id kicks the transfer member out on commit (kafka-python:
    # "consumer was kicked out of the group") after dest apply — fail-closed
    # on a unique payload.
    first_token: Any = None
    if db_type == "kafka":
        # R3 / D396: an incremental run reads only the messages past its
        # group's committed offsets, so its uniqueness is judged there too.
        # Scanning from the log start counted every earlier version of a key
        # as a duplicate ("5x2, 3x2") and refused runs 2-3 of a changelog.
        first_token = _kafka_run_start(cfg, key)
        cfg = dict(cfg)
        gid = f"dataflow-kafka-uniqueness-{uuid.uuid4().hex[:12]}"
        cfg["group_id"] = gid
        cfg["auto_offset_reset"] = cfg.get("auto_offset_reset") or "earliest"
        extra = dict(cfg.get("extra") or {})
        extra["group_id"] = gid
        extra["auto_offset_reset"] = cfg["auto_offset_reset"]
        cfg["extra"] = extra

    scanner = PartitionedUniqueness()
    scanned = 0
    offset = 0
    total: int | None = None
    # SCAN / search_after sources ignore ``offset``: page two only exists if the
    # token page one returned is handed back. Paged by offset instead, the probe
    # re-read page one and reported its own re-reads as source duplicate keys —
    # a fail-closed gate on a unique keyspace.
    token_kwarg = CONTINUATION_KWARG.get(resolve_driver_type(db_type), "")
    token: Any = first_token
    if token is not None:
        token = {**token, "group_id": cfg["group_id"]}
    complete = True
    try:
        while True:
            result = _read_batch_impl(
                db_type,
                cfg,
                key,
                None,
                offset,
                _PAYLOAD_PAGE,
                known_total_rows=total,
                **({token_kwarg: token} if token_kwarg and token is not None else {}),
            )
            batch = result[0] if isinstance(result, tuple) else result
            if token_kwarg:
                token = result[1] if isinstance(result, tuple) and len(result) == 2 else None
            headers = [str(h) for h in (getattr(batch, "headers", None) or [])]
            rows = list(getattr(batch, "rows", None) or [])
            if total is None:
                total = getattr(batch, "total_rows", None)
            if not rows:
                break
            idx, missing = _pk_header_indexes(pk_columns, headers)
            if missing:
                # The key is not in the payload at all: that is a mapping question,
                # not a duplicate one, and inventing "unique" here would green a
                # column the file never carried.
                raise ValueError(
                    f"identity column(s) {', '.join(missing)} are not present in {key}"
                )
            for row in rows:
                if isinstance(row, dict):
                    vals = tuple(
                        _normalize_key_cell(row.get(headers[i])) for i in idx
                    )
                else:
                    vals = tuple(
                        _normalize_key_cell(row[i] if i < len(row) else None) for i in idx
                    )
                scanner.add(vals)
            scanned += len(rows)
            offset += len(rows)
            if scanned >= _PAYLOAD_SCAN_CAP:
                complete = False
                break
            if total is not None and offset >= int(total):
                break
            if len(rows) < _PAYLOAD_PAGE:
                break
            if token_kwarg and token is None:
                # Reader handed back no continuation: it cannot be resumed, and
                # re-reading from the top would count its own re-reads as duplicates.
                break
        from services.identity_uniqueness import annotate_identity_findings

        findings = annotate_identity_findings(
            scanner.findings(
                pk_columns,
                limit,
                identity_cell=_identity_cell,
                finding_value=_finding_value,
            ),
            scanner,
            complete=complete,
        )
        return findings, scanned, complete
    finally:
        scanner.close()


def _salesforce_duplicates(
    cfg: dict[str, Any],
    sobject: str,
    pk_columns: list[str],
    *,
    limit: int = 5,
) -> tuple[list[dict[str, Any]], ProbeStatus, str]:
    """Prove identity uniqueness for a Salesforce object.

    ``Id`` is assigned by the platform and is unique by construction, so an
    identity of ``Id`` needs no query — that is stronger evidence than any
    sample, which is why it is reported as having run rather than skipped.

    Any other field, including one flagged ``externalId``, can repeat, so it is
    counted with a SOQL aggregate. Aggregating in the org rather than reading
    the object back is what keeps this usable against a real tenant, where the
    object may hold millions of rows and OFFSET is capped at 2000.
    """
    from connectors.salesforce import API_VERSION, _access, _validate_api_name
    from connectors.saas_common import request

    if [c.strip().lower() for c in pk_columns] == ["id"]:
        return [], "ran", "Salesforce assigns Id; uniqueness is guaranteed by the platform"

    if len(pk_columns) != 1:
        # SOQL GROUP BY takes multiple fields, but COUNT() over a composite key
        # cannot be read back to a single value without ambiguity here. Say so
        # rather than approve a key this probe did not check.
        return (
            [],
            "skipped_unsupported",
            "Composite identity uniqueness is not probed against Salesforce — "
            f"({', '.join(pk_columns)}) is unproven",
        )

    field = _validate_api_name(pk_columns[0].strip(), "field")
    obj = _validate_api_name(sobject.strip(), "object")
    access_token, url_base = _access(cfg)
    soql = (
        f"SELECT {field}, COUNT(Id) dupes FROM {obj} "  # nosec B608 — identifiers validated above
        f"GROUP BY {field} HAVING COUNT(Id) > 1"
    )
    response = request(
        method="GET",
        url=f"{url_base}/services/data/{API_VERSION}/query",
        token=access_token,
        params={"q": soql},
        timeout=60,
    )
    response.raise_for_status()
    from services.value_serializer import load_http_json

    # Identity cells live in ``records``. Response.json() is stdlib
    # json.loads — a long fraction in an External Id collapses to IEEE
    # before Validate shows the duplicate key.
    body = load_http_json(response)
    records = body.get("records") if isinstance(body, dict) else None
    findings: list[dict[str, Any]] = []
    for record in (records or [])[: max(1, int(limit))]:
        if not isinstance(record, dict):
            continue
        value = _identity_cell(record.get(field))
        findings.append(
            {
                "value": _finding_value(pk_columns, (value,)),
                "values": [value],
                "columns": list(pk_columns),
                "count": int(record.get("dupes") or 0),
            }
        )
    return (
        findings,
        "ran",
        f"Salesforce aggregate uniqueness probe on {obj}.({field})",
    )


def _stripe_duplicates(
    cfg: dict[str, Any],
    object_name: str,
    pk_columns: list[str],
    *,
    limit: int = 5,
) -> tuple[list[dict[str, Any]], ProbeStatus, str]:
    """Prove identity uniqueness for a Stripe object.

    Stripe assigns ``id`` (``cus_…``, ``ch_…``) and the platform guarantees it
    is unique. That is the same class of evidence as Salesforce ``Id`` — stronger
    than a sample, so the probe reports ``ran`` rather than skipped.

    Any other identity is unproven: Stripe list APIs have no GROUP BY.
    """
    wanted = [c.strip().lower() for c in pk_columns]
    if wanted == ["id"]:
        return (
            [],
            "ran",
            (
                f"Stripe assigns id on {object_name or 'object'}; "
                "uniqueness is guaranteed by the platform"
            ),
        )
    return (
        [],
        "skipped_unsupported",
        (
            "Stripe uniqueness is proven only for platform id — "
            f"({', '.join(pk_columns)}) is unproven"
        ),
    )


def _dynamodb_duplicates(
    cfg: dict[str, Any],
    table: str,
    pk_columns: list[str],
    *,
    limit: int = 5,
) -> tuple[list[dict[str, Any]], ProbeStatus, str]:
    """Prove identity uniqueness for a DynamoDB source.

    When the identity is the table's own key, DynamoDB has already enforced it:
    two items cannot share a primary key, so the answer is structural and needs
    no scan. That is stronger evidence than any sample, and it is why this is
    reported as ``ran`` rather than skipped.

    A non-key identity carries no such guarantee — a GSI does not enforce
    uniqueness either — so those are counted across a real scan.
    """
    from collections import Counter

    from connectors.dynamodb_reader import describe_key_schema, read_all_paginated

    key_names = [
        str(k.get("name") or "")
        for k in describe_key_schema(cfg, table)
        if k.get("name")
    ]
    wanted = [c.strip().lower() for c in pk_columns]
    if key_names and wanted == [k.lower() for k in key_names]:
        return (
            [],
            "ran",
            f"DynamoDB enforces uniqueness on the table key ({', '.join(key_names)})",
        )

    batch = read_all_paginated(cfg, table, limit=_PAYLOAD_SCAN_CAP)
    headers = [str(h) for h in (batch.headers or [])]
    idx, missing = _pk_header_indexes(pk_columns, headers)
    if missing:
        raise ValueError(
            f"identity column(s) {', '.join(missing)} are not present in {table}"
        )
    counts: Counter[tuple[str, ...]] = Counter()
    for row in batch.rows or []:
        counts[
            tuple(_normalize_key_cell(row[i] if i < len(row) else None) for i in idx)
        ] += 1
    scanned = len(batch.rows or [])
    return (
        _counter_findings(counts, pk_columns, limit),
        "ran",
        f"DynamoDB scan uniqueness probe on {table}.({','.join(pk_columns)}) "
        f"over {scanned:,} item(s)",
    )


def _redis_duplicates(
    cfg: dict[str, Any],
    keyspace: str,
    pk_columns: list[str],
    *,
    limit: int = 5,
) -> tuple[list[dict[str, Any]], ProbeStatus, str]:
    """Prove identity uniqueness for a Redis keyspace source.

    ``redis_key`` is unique by construction — one value per key — so an identity
    that is the key itself is answered structurally, like a DynamoDB table key.
    An identity read out of the stored document carries no such guarantee (two
    keys may hold the same ``id``), so those are counted across a real SCAN of
    the keyspace. Skipping the engine entirely failed every uniqueness-required
    Redis route closed for a probe the keyspace can actually answer.
    """
    from collections import Counter

    from connectors.redis_reader import RedisScanState, read_keys_batch, resolve_key_pattern

    wanted = [c.strip().lower() for c in pk_columns]
    if wanted == ["redis_key"]:
        return (
            [],
            "ran",
            "Redis enforces uniqueness on the key itself (redis_key)",
        )

    pattern = resolve_key_pattern(keyspace)
    state = RedisScanState.from_any(None)
    counts: Counter[tuple[str, ...]] = Counter()
    scanned = 0
    idx: list[int] = []
    while scanned < _PAYLOAD_SCAN_CAP:
        batch, state = read_keys_batch(
            cfg=cfg, pattern=pattern, limit=_PAYLOAD_PAGE, scan_state=state
        )
        rows = list(batch.rows or [])
        if rows and not idx:
            headers = [str(h) for h in (batch.headers or [])]
            idx, missing = _pk_header_indexes(pk_columns, headers)
            if missing:
                raise ValueError(
                    f"identity column(s) {', '.join(missing)} are not present "
                    f"in Redis keyspace {pattern}"
                )
        for row in rows:
            counts[
                tuple(_normalize_key_cell(row[i] if i < len(row) else None) for i in idx)
            ] += 1
        scanned += len(rows)
        if not rows or state.exhausted:
            break
    if scanned >= _PAYLOAD_SCAN_CAP and not state.exhausted:
        return (
            _counter_findings(counts, pk_columns, limit),
            "skipped_unsupported",
            (
                f"Redis keyspace exceeds the {_PAYLOAD_SCAN_CAP:,}-key uniqueness "
                f"scan cap ({scanned:,} read); uniqueness on "
                f"({','.join(pk_columns)}) is unproven for the remainder"
            ),
        )
    return (
        _counter_findings(counts, pk_columns, limit),
        "ran",
        f"Redis keyspace uniqueness scan on {pattern}.({','.join(pk_columns)}) "
        f"over {scanned:,} key(s)",
    )


def _normalize_key_cell(value: Any) -> str:
    """Render one identity cell the way the destination key would compare it."""
    return _identity_cell(value)


def _counter_findings(
    counts: Any, pk_columns: list[str], limit: int
) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for vals, count in counts.most_common():
        if count < 2:
            break
        if len(out) >= max(1, int(limit)):
            break
        # vals are already identity cells from _normalize_key_cell — passing
        # them through cell_to_string again would escape the SQL-NULL sentinel
        # a second time (NULL must stay distinct from "" in findings).
        values = [str(v) for v in vals]
        out.append(
            {
                "value": _finding_value(pk_columns, values),
                "values": values,
                "columns": list(pk_columns),
                "count": int(count),
            }
        )
    return out


def probe_source_duplicate_keys_result(
    *,
    source_connector_id: str = "",
    source_config: dict[str, Any] | None = None,
    source_table: str = "",
    source_collection: str = "",
    primary_key: str = "",
    primary_key_columns: list[str] | None = None,
    workspace_id: str | None = None,
    limit: int = 5,
    source_filter: dict[str, Any] | None = None,
) -> SourceDuplicateProbeResult:
    """Run the source duplicate probe and return an honest status + findings.

    ``source_filter`` scopes the NULL-key count of a SQL source to the rows the
    run reads (D420).
    """
    try:
        from services.procedure_source import callable_skip_note, is_callable_source

        if is_callable_source(source_config):
            return SourceDuplicateProbeResult(
                status="skipped_callable",
                message=callable_skip_note(source_config, "uniqueness GROUP BY"),
                primary_key_columns=_normalize_pk_columns(primary_key, primary_key_columns),
            )
    except Exception:
        pass
    pk_columns = _normalize_pk_columns(primary_key, primary_key_columns)
    if not pk_columns:
        return SourceDuplicateProbeResult(
            status="skipped_no_pk",
            message="No primary key resolved for uniqueness probe",
        )
    if not source_table and not source_collection:
        return SourceDuplicateProbeResult(
            status="skipped_no_source",
            message="No source table/collection for uniqueness probe",
            primary_key_columns=pk_columns,
        )
    if not source_connector_id and not source_config:
        return SourceDuplicateProbeResult(
            status="skipped_no_source",
            message="No source connector id or inline config for uniqueness probe",
            primary_key_columns=pk_columns,
        )

    cfg: dict[str, Any] | None = None
    db_type = ""
    pk_label = ",".join(pk_columns)
    try:
        if source_connector_id:
            from services.connector_store import get_connector

            conn = get_connector(source_connector_id, workspace_id=workspace_id)
            if conn:
                from services.connector_probe import probe_cfg_from_saved

                cfg = probe_cfg_from_saved(conn)
                db_type = (conn.type or "").lower()
                # D91 — the run's endpoint names the schema it reads; the saved
                # connector only carries its default (``public``), so probing
                # with it alone checked a different table, or none.
                run_schema = str((source_config or {}).get("schema") or "").strip()
                if cfg is not None and run_schema:
                    cfg = {**cfg, "schema": run_schema}

        if cfg is None and source_config:
            cfg = dict(source_config)
            db_type = (
                cfg.get("type")
                or cfg.get("db_type")
                or cfg.get("format")
                or ""
            ).lower()

        # One resolver for the engine family; the catalog id stays on cfg.
        from src.transfer.engine_family import family_or_kind

        db_type = family_or_kind(db_type)
        if db_type not in PROBED_SOURCE_TYPES:
            from services.preflight_source_kind import object_store_driver

            db_type = object_store_driver(db_type) or db_type  # D402: wasabi reads as s3
        if not cfg:
            return SourceDuplicateProbeResult(
                status="skipped_no_source",
                message="Source connector could not be loaded for uniqueness probe",
                db_type=db_type,
                primary_key_columns=pk_columns,
            )

        # Inline endpoint configs use "format" for the database type; normalize to
        # "type" so the generic_sql engine builder can build a URL.
        if db_type:
            cfg = dict(cfg)
            cfg.setdefault("type", db_type)

        # Connector-specific settings arrive nested under "extra" from
        # endpoint_to_dict, while connector readers take them as top-level keys.
        # SFTP host-key trust lives there, and without it this probe opened an
        # unverified connection to the source it is meant to vouch for.
        nested_extra = cfg.get("extra")
        if isinstance(nested_extra, dict) and nested_extra:
            cfg = dict(cfg)
            for extra_key, extra_value in nested_extra.items():
                cfg.setdefault(extra_key, extra_value)

        if db_type in ("mongodb", "mongodb_atlas"):
            coll = source_collection or source_table
            if not coll:
                return SourceDuplicateProbeResult(
                    status="skipped_no_source",
                    message="Mongo source missing collection for uniqueness probe",
                    db_type=db_type,
                    primary_key_columns=pk_columns,
                )
            findings = _mongo_duplicates(cfg, coll, pk_columns, limit=limit)
            return SourceDuplicateProbeResult(
                findings=findings,
                status="ran",
                message=f"Mongo uniqueness probe on {coll}.({pk_label})",
                db_type=db_type,
                primary_key_columns=pk_columns,
            )

        if db_type == "salesforce":
            sobject = source_table or source_collection
            if not sobject:
                return SourceDuplicateProbeResult(
                    status="skipped_no_source",
                    message="Salesforce source missing object for uniqueness probe",
                    db_type=db_type,
                    primary_key_columns=pk_columns,
                )
            findings, status, message = _salesforce_duplicates(
                cfg, sobject, pk_columns, limit=limit
            )
            return SourceDuplicateProbeResult(
                findings=findings,
                status=status,
                message=message,
                db_type=db_type,
                primary_key_columns=pk_columns,
            )

        if db_type == "stripe":
            obj = source_table or source_collection
            if not obj:
                return SourceDuplicateProbeResult(
                    status="skipped_no_source",
                    message="Stripe source missing object for uniqueness probe",
                    db_type=db_type,
                    primary_key_columns=pk_columns,
                )
            findings, status, message = _stripe_duplicates(
                cfg, obj, pk_columns, limit=limit
            )
            return SourceDuplicateProbeResult(
                findings=findings,
                status=status,
                message=message,
                db_type=db_type,
                primary_key_columns=pk_columns,
            )

        if db_type in ("dynamodb", "amazon_dynamodb"):
            tbl = source_table or source_collection
            if not tbl:
                return SourceDuplicateProbeResult(
                    status="skipped_no_source",
                    message="DynamoDB source missing table for uniqueness probe",
                    db_type=db_type,
                    primary_key_columns=pk_columns,
                )
            findings, status, message = _dynamodb_duplicates(
                cfg, tbl, pk_columns, limit=limit
            )
            return SourceDuplicateProbeResult(
                findings=findings,
                status=status,
                message=message,
                db_type=db_type,
                primary_key_columns=pk_columns,
            )

        # Redis answers its own keyspace: a ``redis_key`` identity is unique by
        # construction, which the generic payload scan below cannot know. Any
        # other identity still falls through to a real SCAN inside the probe.
        if db_type == "redis":
            keyspace = source_table or source_collection
            if not keyspace:
                return SourceDuplicateProbeResult(
                    status="skipped_no_source",
                    message="Redis source missing keyspace for uniqueness probe",
                    db_type=db_type,
                    primary_key_columns=pk_columns,
                )
            findings, status, message = _redis_duplicates(
                cfg, keyspace, pk_columns, limit=limit
            )
            return SourceDuplicateProbeResult(
                findings=findings,
                status=status,
                message=message,
                db_type=db_type,
                primary_key_columns=pk_columns,
            )

        if db_type in PAYLOAD_SCANNED_SOURCE_TYPES:
            obj = source_table or source_collection
            if not obj:
                return SourceDuplicateProbeResult(
                    status="skipped_no_source",
                    message="Object source missing key for uniqueness probe",
                    db_type=db_type,
                    primary_key_columns=pk_columns,
                )
            findings, scanned, complete = _object_payload_duplicates(
                cfg, db_type, obj, pk_columns, limit=limit
            )
            # A file or object payload is one batch. Duplicate keys in it are
            # in-file copies the upsert writer collapses, not a SQL table that
            # is itself non-unique. Stamp them so G9 can tell the two apart.
            # A Kafka topic is a changelog: a repeated key is a later version
            # of the record, and upsert keeps the last one in log order (D89).
            if db_type in OBJECT_PAYLOAD_SOURCE_TYPES or db_type == "kafka":
                for finding in findings:
                    if isinstance(finding, dict):
                        finding["in_file"] = True
            if not complete:
                # A truncated scan proves the duplicates it found but cannot
                # prove their absence, so it must not be stamped as population
                # coverage.
                return SourceDuplicateProbeResult(
                    findings=findings,
                    status="skipped_unsupported",
                    message=(
                        f"{db_type} payload exceeds the {_PAYLOAD_SCAN_CAP:,}-row "
                        f"uniqueness scan cap ({scanned:,} read); uniqueness on "
                        f"({pk_label}) is unproven for the remainder"
                    ),
                    db_type=db_type,
                    primary_key_columns=pk_columns,
                )
            return SourceDuplicateProbeResult(
                findings=findings,
                status="ran",
                message=(
                    f"{db_type} payload uniqueness scan on {obj}.({pk_label}) "
                    f"over {scanned:,} row(s)"
                ),
                db_type=db_type,
                primary_key_columns=pk_columns,
            )

        if not is_sqlish_source(db_type):
            msg = f"Duplicate-key probe not implemented for source type {db_type or 'unknown'}"
            logger.debug(msg)
            return SourceDuplicateProbeResult(
                status="skipped_unsupported",
                message=msg,
                db_type=db_type,
                primary_key_columns=pk_columns,
            )

        table = source_table or source_collection
        if not table:
            return SourceDuplicateProbeResult(
                status="skipped_no_source",
                message="SQL source missing table for uniqueness probe",
                db_type=db_type,
                primary_key_columns=pk_columns,
            )
        proven = _enforced_key_proves_unique(cfg, db_type, table, pk_columns)
        if proven:
            return SourceDuplicateProbeResult(
                status="ran",
                message=proven,
                db_type=db_type,
                primary_key_columns=pk_columns,
                null_key_rows=0,
            )
        null_counts: dict[str, int] = {}
        try:
            from src.ai.copilot.tool_deadline import bounded_step

            scan = bounded_step(
                f"checking key uniqueness on source table {table}",
                lambda: _sql_duplicates(
                    cfg, table, pk_columns, limit=limit, null_counts=null_counts,
                    source_filter=dict(source_filter or {}) or None,
                ),
                seconds=DUPLICATE_SCAN_STEP_SECONDS,
                conn=cfg,
                role="source",
            )
            if scan.timed_out:
                return SourceDuplicateProbeResult(
                    status="error",
                    message=(
                        f"the uniqueness scan of {table}.({pk_label}) did not finish "
                        f"within the plan's step budget ({DUPLICATE_SCAN_STEP_SECONDS:g}s "
                        "at most); uniqueness is unproven. An enforced PRIMARY KEY on "
                        "these columns proves it without a scan"
                    ),
                    db_type=db_type,
                    primary_key_columns=pk_columns,
                )
            if scan.error is not None:
                raise scan.error
            findings = scan.value
        except Exception as sql_exc:
            if db_type not in _SQL_INSPECT_FALLBACK_TYPES:
                raise
            # fakesnow / goccy: inspector ``exists=False`` or a quoting miss.
            # The transfer reader still sees the seeded rows — count those.
            findings, scanned, complete = _object_payload_duplicates(
                cfg, db_type, table, pk_columns, limit=limit
            )
            if not complete:
                from services.error_taxonomy import driver_sentence

                return SourceDuplicateProbeResult(
                    findings=findings,
                    status="skipped_unsupported",
                    message=(
                        f"{db_type} SQL uniqueness probe failed ({driver_sentence(sql_exc)}); "
                        f"payload exceeds the {_PAYLOAD_SCAN_CAP:,}-row "
                        f"scan cap ({scanned:,} read); uniqueness on "
                        f"({pk_label}) is unproven for the remainder"
                    )[:400],
                    db_type=db_type,
                    primary_key_columns=pk_columns,
                )
            return SourceDuplicateProbeResult(
                findings=findings,
                status="ran",
                message=(
                    f"{db_type} payload uniqueness scan on {table}.({pk_label}) "
                    f"over {scanned:,} row(s) after SQL inspect could not "
                    f"address the source table"
                ),
                db_type=db_type,
                primary_key_columns=pk_columns,
            )
        return SourceDuplicateProbeResult(
            findings=findings,
            status="ran",
            message=f"SQL uniqueness probe on {table}.({pk_label})",
            db_type=db_type,
            primary_key_columns=pk_columns,
            null_key_rows=null_counts.get("rows"),
        )
    except Exception as exc:
        logger.warning("Source duplicate-key probe failed: %s", exc, exc_info=exc)
        from services.error_taxonomy import driver_sentence

        return SourceDuplicateProbeResult(
            status="error",
            # The driver's sentence only: never the SQL sent (D308 rewrites a
            # bounded MariaDB read) or a host.
            message=f"Source uniqueness probe failed: {driver_sentence(exc)}"[:400],
            db_type=db_type,
            primary_key_columns=pk_columns,
        )


#: Longest a planning tool spends on the GROUP BY uniqueness scan (D187).
DUPLICATE_SCAN_STEP_SECONDS = 10.0

#: Engines that enforce PRIMARY KEY constraints: a declared key there IS the
#: population's uniqueness and non-NULL-ness. Snowflake, Redshift, BigQuery,
#: Databricks and friends accept a PRIMARY KEY they never enforce: scanned.
_ENFORCED_KEY_TYPES = frozenset({
    "postgresql", "postgres", "timescaledb", "supabase", "pgvector", "cockroachdb",
    "mysql", "mariadb", "sqlserver", "mssql", "azure_sql_database", "oracle", "sqlite",
})


def _enforced_key_proves_unique(
    cfg: dict[str, Any], db_type: str, table: str, pk_columns: list[str]
) -> str:
    """A message when the source's enforced primary key is exactly these columns.

    The probe ran two full-table aggregates (GROUP BY key HAVING count > 1, and
    COUNT of NULL keys) on every plan. On a large PostgreSQL table they ran past
    the 45s tool deadline (D187), while the catalog already said the database
    itself refuses a duplicate or NULL key. Reading the constraint is the proof;
    a key the engine does not enforce, or any other column set, is still scanned.
    """
    if db_type not in _ENFORCED_KEY_TYPES or not pk_columns:
        return ""
    try:
        import sqlalchemy as sa

        from connectors.generic_sql import _engine
        from connectors.sql_identifiers import split_qualified_table

        engine = _engine(cfg)
        schema, name = split_qualified_table(table, (cfg.get("schema") or "").strip() or None)
        # One checkout for both catalog questions: an Engine-bound inspector
        # pings a fresh connection per call (D423, tunnelled hosts).
        with engine.connect() as conn:
            inspector = sa.inspect(conn)
            if not inspector.has_table(name, schema=schema):
                return ""
            declared = inspector.get_pk_constraint(name, schema=schema) or {}
        key = [str(c) for c in (declared.get("constrained_columns") or [])]
    except Exception as exc:  # noqa: BLE001 - fall back to the scan
        logger.debug("enforced-key lookup failed for %s: %s", table, exc)
        return ""
    if not key or {c.lower() for c in key} != {str(c).lower() for c in pk_columns}:
        return ""
    label = ", ".join(key)
    return (
        f"{db_type} enforces PRIMARY KEY ({label}) on {table}: every key is unique "
        "and non-NULL (proven by the constraint; no table scan)"
    )


def probe_source_duplicate_keys(
    *,
    source_connector_id: str = "",
    source_config: dict[str, Any] | None = None,
    source_table: str = "",
    source_collection: str = "",
    primary_key: str = "",
    primary_key_columns: list[str] | None = None,
    workspace_id: str | None = None,
    limit: int = 5,
) -> list[dict[str, Any]]:
    """Return findings only — prefer :func:`probe_source_duplicate_keys_result` for SSOT.

    Empty list is ambiguous (clean vs skipped). New callers must use the result API.
    """
    return probe_source_duplicate_keys_result(
        source_connector_id=source_connector_id,
        source_config=source_config,
        source_table=source_table,
        source_collection=source_collection,
        primary_key=primary_key,
        primary_key_columns=primary_key_columns,
        workspace_id=workspace_id,
        limit=limit,
    ).findings
