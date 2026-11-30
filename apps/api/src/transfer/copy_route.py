"""Choosing the server-to-server COPY path, and shaping what it reports.

Split out of ``src.transfer.stream`` (a module at its size budget). The decision
is deliberately conservative: it returns ``None`` for every route it cannot
prove identical, because a route this path cannot verify belongs on the row
path, which knows how to reconcile the differences it refuses to guess at.
"""

from __future__ import annotations

import logging
from typing import Any

from services.checkpoint_service import Checkpoint
from services.copy_fast_path import (
    copy_create_carrier,
    declared_copy_carrier,
    note_copy_decline,
)
from services.tombstone import detect_tombstone_column

from .models import EndpointConfig

logger = logging.getLogger(__name__)


def _stamp_vector_identity_honesty(
    dest_summary: dict[str, Any],
    *,
    engine: str,
    dest_cfg: dict[str, Any],
    proof_line: str,
) -> str:
    """Identity COPY is TRANSFER_READY, never a customer-tenant PRODUCTION_SKU."""
    from services.vector_copy_honesty import (
        vector_identity_cdc_proof_clause,
        vector_identity_copy_honesty,
    )

    dest_summary.update(vector_identity_copy_honesty(engine=engine, cfg=dest_cfg))
    clause = vector_identity_cdc_proof_clause()
    if clause not in proof_line:
        proof_line = f"{proof_line.rstrip('.')} {clause}"
    return proof_line


_JSON_CAST_TRANSFORMS = frozenset({"json", "jsonb"})


def _jsonb_carry_mappings(
    mappings: list[dict],
    declared: dict[str, str],
    dest_types: dict[str, str] | None = None,
) -> list[dict]:
    """PostgreSQL→PostgreSQL: a ``json`` cast on a ``jsonb`` column is a plain carry.

    The mapper stamps ``json`` on every JSON column, which made
    ``comparable_column_pairs`` send any table with a ``jsonb`` column down the
    row path. Between two PostgreSQL ``jsonb`` columns a binary COPY moves the
    datum itself — key order, duplicate keys and number scale are what the
    source stored, and the digest compares ``jsonb::text`` on both sides.

    Only when the destination column is ``jsonb`` too or does not exist yet
    (``dest_types``: the live destination's lower-cased column → type, or
    ``None`` when the table is absent). Into an existing ``text`` / ``json``
    column the cast is what decides the stored text (the row path writes the
    compact document; ``jsonb::text`` is spaced), so the cast stays and the
    route stays on the row path. A ``json`` (text) source column always does.
    """
    lowered = {str(k).lower(): str(v or "").strip().lower() for k, v in (declared or {}).items()}
    # Exact column names: a destination may hold both "Doc" and "doc".
    live = None if dest_types is None else {
        str(k): str(v or "").strip().lower() for k, v in dest_types.items()
    }
    out: list[dict] = []
    for mapping in mappings or []:
        transform = str(mapping.get("transform") or "").strip().lower()
        source = str(mapping.get("source") or "").strip().lower()
        target = str(mapping.get("target") or mapping.get("source") or "").strip()
        if (
            transform in _JSON_CAST_TRANSFORMS
            and lowered.get(source) == "jsonb"
            and (live is None or live.get(target) == "jsonb")
        ):
            mapping = dict(mapping, transform="")
        out.append(mapping)
    return out


def _pg_live_column_types(cfg: dict[str, Any], schema: str, table: str) -> dict[str, str] | None:
    """``column → format_type`` of an existing PostgreSQL table, ``None`` when absent."""
    from connectors.sql_identifiers import pg_regclass_literal

    conn = _pg_connect_for_probe(cfg)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass(%s)", (pg_regclass_literal(schema or "public", table),))
            reg = cur.fetchone()[0]
            if reg is None:
                return None
            cur.execute(
                "SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute "
                "WHERE attrelid = to_regclass(%s) AND attnum > 0 AND NOT attisdropped",
                (pg_regclass_literal(schema or "public", table),),
            )
            return {str(name): str(typ) for name, typ in cur.fetchall()}
    finally:
        try:
            conn.close()
        except Exception:  # noqa: BLE001 - probe connection only
            logger.debug("live column probe close skipped", exc_info=True)


def _try_copy_fast_path(
    *,
    source: EndpointConfig,
    destination: EndpointConfig,
    mappings: list[dict],
    schema: dict[str, str],
    src_type: str,
    dest_type: str,
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    effective_sync: str,
    incremental: bool,
    source_filter: dict[str, Any] | None,
    limit: int,
    checkpoint: Checkpoint | None,
    incremental_cursor: str = "",
    incremental_watermark: str | None = None,
    incremental_pk: str = "",
    incremental_key: str = "",
    job_id: str | None = None,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Move the whole table server-to-server, or return ``None`` to stream rows.

    ``incremental_key`` is the run's whole declared key, comma-separated (a
    route only asks whether it is set; the append-upsert MERGE compares it).

    PostgreSQL→PostgreSQL: binary COPY when types are identical. Append and
    overwrite both qualify; a non-empty destination on append stays on the
    row path. Proof is the mapped-column digest plus dest ``COUNT(*)``.

    PostgreSQL→MySQL identity append/overwrite: text COPY + STRICT
    ``LOAD DATA LOCAL INFILE`` when every mapping is a no-op carry and every
    type is LOAD-DATA-safe. Proof is dest ``COUNT(*)`` vs the source snapshot.

    MySQL→PostgreSQL identity append/overwrite: unbuffered SELECT + FIFO TSV
    into ``COPY FROM STDIN``. One InnoDB consistent snapshot. Proof is dest
    ``COUNT(*)`` vs that snapshot.

    MySQL→MySQL identity append/overwrite: same-instance ``INSERT SELECT``
    under a consistent snapshot, or cross-host STRICT ``LOAD DATA LOCAL
    INFILE``. Proof is dest ``COUNT(*)`` vs that snapshot.

    PostgreSQL→SQL Server identity append/overwrite: text COPY decoded
    into pyodbc ``fast_executemany`` batches. Not BCP / ``BULK INSERT``
    CSV (quoted empty string collapses to NULL on this engine). Proof
    is dest ``COUNT(*)`` vs the source snapshot.

    SQL Server→PostgreSQL identity append/overwrite: HOLDLOCK SELECT
    encoded as COPY text into ``COPY FROM STDIN``. Proof is dest
    ``COUNT(*)`` vs that snapshot.

    SQL Server→SQL Server identity append/overwrite: same-instance
    ``INSERT SELECT`` (SNAPSHOT when the database allows it, else
    ``HOLDLOCK, TABLOCK``). Proof is dest ``COUNT(*)`` vs that snapshot.
    Cross-host declines to the row path (no BCP yet).

    Oracle→Oracle identity append/overwrite: same-instance ``INSERT
    SELECT`` after ``LOCK TABLE src IN SHARE MODE``. Proof is dest
    ``COUNT(*)`` vs that snapshot. Cross-host declines to the row path
    (no Data Pump / DB link yet).

    PostgreSQL→Oracle identity append/overwrite: text COPY decoded
    into ``oracledb.executemany`` batches. Oracle VARCHAR2 stores
    ``''`` as NULL (engine law, counted in
    ``empty_string_as_null_cells``). Proof is dest ``COUNT(*)`` vs the
    source snapshot.

    Oracle→PostgreSQL identity append/overwrite: SHARE-lock SELECT
    encoded as COPY text into ``COPY FROM STDIN``. Proof is dest
    ``COUNT(*)`` vs that snapshot.

    MySQL→SQL Server identity append/overwrite: consistent-snapshot
    SELECT bound with pyodbc ``fast_executemany``. Not BCP / CSV
    ``BULK INSERT``. Proof is dest ``COUNT(*)`` vs that snapshot.

    SQL Server→MySQL identity append/overwrite: HOLDLOCK SELECT encoded
    as LOAD DATA TSV into a tempfile, then STRICT ``LOAD DATA LOCAL
    INFILE`` (no pyodbc FIFO). Proof is dest ``COUNT(*)`` vs that
    snapshot.

    MySQL→Oracle identity append/overwrite: consistent-snapshot SELECT
    bound with ``oracledb.executemany``. Oracle VARCHAR2 stores ``''``
    as NULL (engine law, counted in ``empty_string_as_null_cells``).
    Proof is dest ``COUNT(*)`` vs the source snapshot.

    Oracle→MySQL identity append/overwrite: SHARE-lock SELECT encoded
    as LOAD DATA TSV into a tempfile, then STRICT ``LOAD DATA LOCAL
    INFILE``. Proof is dest ``COUNT(*)`` vs that snapshot.

    SQL Server→Oracle identity append/overwrite: HOLDLOCK SELECT bound
    with ``oracledb.executemany``. Oracle VARCHAR2 stores ``''`` as
    NULL (engine law, counted in ``empty_string_as_null_cells``). Proof
    is dest ``COUNT(*)`` vs the source snapshot.

    Oracle→SQL Server identity append/overwrite: SHARE-lock SELECT
    bound with pyodbc ``fast_executemany``. Not BCP / CSV
    ``BULK INSERT``. Proof is dest ``COUNT(*)`` vs that snapshot.

    PostgreSQL→Iceberg identity append/overwrite: COPY CSV into one
    Arrow table and one catalog snapshot commit (CoW append, or
    snapshot replace on overwrite). Dest COUNT is file footers, never
    ``scan().count()``. Occupied dest with a different COUNT declines
    (leftover MERGE stays on the row path). Filesystem CoW declines.

    Iceberg→PostgreSQL identity append/overwrite: current-snapshot
    Parquet files encoded as COPY text into ``COPY FROM STDIN``. Source
    COUNT is file footers, never ``scan().count()``. Occupied dest with
    a different COUNT declines. MoR snapshots decline.

    Iceberg→MySQL identity append/overwrite: current-snapshot Parquet
    files encoded as LOAD DATA TSV into a tempfile, then STRICT
    ``LOAD DATA LOCAL INFILE``. Source COUNT is file footers, never
    ``scan().count()``. Occupied dest with a different COUNT declines.
    MoR snapshots decline.

    Iceberg→SQL Server identity append/overwrite: current-snapshot
    Parquet files bound with pyodbc ``fast_executemany``. Not BCP /
    ``BULK INSERT`` CSV. Source COUNT is file footers, never
    ``scan().count()``. Occupied dest with a different COUNT declines.
    MoR snapshots decline.

    SQL Server→MongoDB identity append/overwrite: HOLDLOCK SELECT bound
    with ``insert_many``. Not ``mongoimport`` / BCP. Dest COUNT is
    ``count_documents({})``, never ``estimatedDocumentCount``. Empty dest
    is insert, not upsert. Occupied dest with a different COUNT declines.
    DATE is BSON Date at UTC midnight. DATETIME / DATETIME2 decline.

    MongoDB→SQL Server identity append/overwrite: replica-set snapshot
    ``find()`` bound with pyodbc ``fast_executemany``. Not BCP / CSV
    ``BULK INSERT``. Source COUNT is ``count_documents`` in that
    snapshot. Occupied dest with a different COUNT declines.

    Oracle→MongoDB identity append/overwrite: SHARE-lock SELECT bound
    with ``insert_many``. Not ``mongoimport`` / sqlldr. Dest COUNT is
    ``count_documents({})``, never ``estimatedDocumentCount``. Empty dest
    is insert, not upsert. Occupied dest with a different COUNT declines.
    DATE at midnight is BSON Date at UTC midnight. TIMESTAMP declines.
    VARCHAR2 ``''`` is NULL (engine law) and lands as BSON null.

    MongoDB→Oracle identity append/overwrite: replica-set snapshot
    ``find()`` bound with ``oracledb.executemany``. Not sqlldr / Data
    Pump. VARCHAR2 stores ``''`` as NULL (engine law, counted in
    ``empty_string_as_null_cells``). Source COUNT is ``count_documents``
    in that snapshot. Occupied dest with a different COUNT declines.
    Nested documents decline.

    MongoDB→MongoDB identity append/overwrite: replica-set snapshot
    ``find()`` bound with ``insert_many`` on a separate dest session
    (not ``$out`` in a transaction). Nested BSON is identity-safe.
    Same collection declines. Dest COUNT is ``count_documents({})``.
    Empty dest is insert, not upsert.

    Iceberg→MongoDB identity append/overwrite: current-snapshot Parquet
    files bound with ``insert_many``. Not ``mongoimport`` / ``scan().count()``.
    Dest COUNT is ``count_documents({})``. DATE is BSON Date at UTC
    midnight. TIMESTAMP declines. Empty dest is insert, not upsert /
    ``MERGE INTO``. Occupied dest with a different COUNT declines. MoR
    snapshots decline.

    Iceberg→Iceberg identity append/overwrite: current-snapshot Parquet
    files committed as a dest CoW snapshot (append or overwrite). Dest
    writes new data files — source files are not shared. Same table
    declines. Source and dest COUNT are file footers, never
    ``scan().count()``. Empty dest is CoW append, not ``MERGE INTO``.
    Occupied dest with a different COUNT declines. MoR snapshots
    decline. Nested list/map/struct decline.

    SQLite→SQLite identity append/overwrite: ``ATTACH DATABASE`` then
    ``INSERT INTO dest SELECT … FROM src``. Dest ``COUNT(*)`` is the
    proof. Same file + same table declines. Empty dest is INSERT SELECT,
    not upsert. Occupied dest with a different COUNT declines.
    ``:memory:`` declines. Not ``.dump`` / ``.import``.

    DuckDB→DuckDB identity append/overwrite: ``ATTACH … (READ_ONLY)``
    then ``INSERT INTO dest SELECT … FROM srcdb.main.src``. Dest
    ``COUNT(*)`` is the proof, never ``duckdb_tables()`` metadata. The
    read-only attach is the snapshot: DuckDB's lock admits many readers
    or one writer, so no other process can write the source mid-copy.
    Dest DDL is rebuilt from the **source catalog** (exact type text,
    NOT NULL, DEFAULT, PRIMARY KEY, UNIQUE), so this path does not widen
    ``INTEGER`` to ``BIGINT`` or enforce fewer rules than the source.
    Same file + same table declines. ``:memory:`` and MotherDuck
    decline. A ``CHECK`` / ``FOREIGN KEY`` source declines, as does a key
    over an unmapped column. Occupied dest with a different COUNT
    declines. Not ``EXPORT DATABASE`` / ``IMPORT DATABASE``, not
    ``read_parquet`` staging, not a pandas / Arrow round trip.

    Qdrant→Qdrant identity append/overwrite: scroll raw
    id/vector/payload and upsert to the dest collection. Dest COUNT is
    collection ``points_count``, never ``scan_source_ids`` DISTINCT
    source_id, never upsert ack, never writer ``rows_written``. Same
    host+port+collection declines. Cross-endpoint declines. Empty dest
    is scroll+upsert, not vectorize / re-embed / snapshot restore /
    qdrant-migration CLI. Occupied dest with a different COUNT declines.
    Occupancy is counted **before** delete. Desktop-lab Qdrant on
    ``:6333`` is not a customer-tenant PRODUCTION_SKU.

    Milvus→Milvus identity append/overwrite: query raw entity fields
    and upsert to the dest collection. Dest COUNT is ``count(*)`` from
    entities/query, never ``scan_source_ids`` DISTINCT source_id, never
    upsert ack, never writer ``rows_written``. Same host+port+collection
    declines. Cross-endpoint declines. Empty dest is query+upsert, not
    vectorize / re-embed / backup restore. Occupied dest with a different
    COUNT declines. Occupancy is counted **before** delete. Desktop-lab
    Milvus on ``:19530`` is not a customer-tenant PRODUCTION_SKU.
    Collections ≥16,384 use PK-segmented query (offset stays 0).

    Weaviate→Weaviate identity append/overwrite: list raw
    id/properties/vector and batch-upsert to the dest class. Dest COUNT
    is Aggregate ``meta.count`` via GraphQL, never ``scan_source_ids``
    DISTINCT source_id, never batch ack, never writer ``rows_written``.
    Same host+port+class declines. Cross-endpoint declines. Empty dest is
    list+batch, not vectorize / re-embed / backup restore. Occupied dest
    with a different COUNT declines. Occupancy is counted **before**
    delete. Desktop-lab Weaviate on ``:8080`` is not a customer-tenant
    PRODUCTION_SKU. Classes >10,000 use UUID ``after`` cursor list
    (not offset).

    PostgreSQL→SQLite identity append/overwrite: text COPY decoded into
    ``executemany``. DATE lands as SQLite TEXT (ISO calendar day —
    SQLite has no DATE affinity). TIMESTAMP / BYTEA / JSONB decline.
    Dest ``COUNT(*)`` is the proof.

    SQLite→PostgreSQL identity append/overwrite: ``SELECT`` encoded as
    COPY text into ``COPY FROM STDIN``. DATE ISO calendar-day lands as
    PostgreSQL DATE. Naive ISO DATETIME lands as ``TIMESTAMP`` (not
    ``TIMESTAMPTZ``). BOOLEAN 0/1 lands as PostgreSQL BOOLEAN.
    BLOB/unix DATETIME/boolean synonyms decline. Dest
    ``COUNT(*)`` is the proof.

    S3→S3 identity append/overwrite: server-side ``CopyObject`` /
    ``UploadPartCopy``. Dest COUNT is object-store artifact COUNT (GET
    streams / Parquet footers), never ListObjects length, never writer
    PUT ack. Same endpoint+bucket+key declines. Cross-endpoint declines.
    Empty dest is CopyObject, not GET+PUT / ``aws s3 cp`` / ``aws s3
    sync``. Occupied dest with a different COUNT declines.

    GCS→GCS identity append/overwrite: server-side ``copy_blob`` /
    rewrite. Dest COUNT is object-store artifact COUNT (GET streams /
    Parquet footers), never ListObjects length, never writer rewrite
    ack. Same endpoint+bucket+object declines. Cross-endpoint declines.
    Empty dest is copy_blob, not GET+PUT / ``gsutil cp``. Occupied dest
    with a different COUNT declines. This host's proof is fake-gcs
    (``127.0.0.1:4443``), not a customer-tenant PRODUCTION_SKU.

    ADLS→ADLS identity append/overwrite: server-side
    ``start_copy_from_url`` (requires_sync). Dest COUNT is object-store
    artifact COUNT (GET streams / Parquet footers), never ListBlobs
    length, never copy ack. Same endpoint+container+blob declines.
    Cross-endpoint declines. Empty dest is start_copy_from_url, not
    GET+PUT / ``azcopy``. Occupied dest with a different COUNT declines.
    This host's proof is Azurite (``127.0.0.1:10000``), not a
    customer-tenant PRODUCTION_SKU.

    DynamoDB→DynamoDB identity append/overwrite: ``Scan`` of raw
    AttributeValue maps plus ``BatchWriteItem``. Dest COUNT is
    ``Scan Select=COUNT``, never ``DescribeTable.ItemCount``, never
    ListTables length, never write ack. Same endpoint+table declines.
    Empty dest is BatchWriteItem, not export-table / ImportTable /
    PutItem one-by-one. Occupied dest with a different COUNT declines.
    This host's proof is DynamoDB Local (``127.0.0.1:8000``), not a
    customer-tenant PRODUCTION_SKU.

    Snowflake→Snowflake identity append/overwrite: same-account
    ``CREATE TABLE dest AS SELECT mapped_cols FROM src`` (missing dest)
    or ``INSERT INTO dest SELECT mapped_cols FROM src`` (empty dest).
    Dest COUNT is ``COUNT(*)`` via ``destination_row_count``, never writer
    ack, never ``COPY INTO`` stage ack, never leftover MERGE, never
    ``CLONE`` (CLONE would copy unmapped columns). Same
    account+database+schema+table declines. Cross-account declines.
    Occupied dest with a different COUNT declines. This host's proof is
    fakesnow (``account=localhost``), not a customer-tenant
    PRODUCTION_SKU.

    BigQuery→BigQuery identity append/overwrite: same-project
    ``CREATE TABLE dest AS SELECT mapped_cols FROM src`` (missing dest)
    or ``INSERT INTO dest SELECT mapped_cols FROM src`` (empty dest).
    Dest COUNT is ``COUNT(*)`` via ``destination_row_count``, never
    ``Table.num_rows``, never ``insert_rows_json`` ack, never leftover
    MERGE, never ``CLONE``. Same project+dataset+table declines.
    Cross-project declines. Occupied dest with a different COUNT
    declines. This host's proof is goccy/bigquery-emulator
    (``127.0.0.1:9050``), not a customer-tenant PRODUCTION_SKU.

    Redis→Redis identity append/overwrite: server-side ``COPY`` of each
    ``prefix:identity`` key. Dest COUNT is prefix SCAN cardinality via
    ``destination_row_count``, never ``DBSIZE`` / ``INFO keyspace``,
    never COPY ack. Same host+port+db+prefix declines. Cross-endpoint
    declines. Empty dest is ``COPY``, not GET+SET / DUMP+RESTORE.
    Occupied dest with a different COUNT declines. Occupancy is counted
    **before** delete. This host's proof is desktop-lab Redis
    (``127.0.0.1:6379``), not a customer-tenant PRODUCTION_SKU.

    Elasticsearch→Elasticsearch identity append/overwrite: cluster
    ``_reindex`` of the source index onto the dest index. Dest COUNT is
    ``_count`` after refresh via ``destination_row_count``, never
    ``_cat/indices`` ``docs.count``, never reindex ``created`` ack,
    never scroll+bulk. Same host+port+index declines. Cross-endpoint
    declines. Empty dest is ``_reindex``, not ``helpers.bulk``. Occupied
    dest with a different COUNT declines. Occupancy is counted
    **before** delete. This host's proof is desktop-lab Elasticsearch
    (``127.0.0.1:9200``), not a customer-tenant PRODUCTION_SKU.

    Kafka→Kafka identity append/overwrite: consume raw bytes (no
    deserializer / no ``json.loads``) and produce identical
    key/value/headers/timestamp. Dest COUNT is log-end minus log-start
    watermarks, never producer ack, never poll count. Same
    bootstrap+topic declines. Cross-endpoint declines (not MirrorMaker 2
    / Cluster Linking). Empty dest is consume+produce of bytes, not
    ``kafka_json_payload``. Occupied dest with a different COUNT
    declines. Occupancy is counted **before** delete. Desktop-lab Kafka
    on ``:9092`` is not a customer-tenant PRODUCTION_SKU.

    PostgreSQL→S3 identity append/overwrite: text COPY CSV (HEADER) into
    a tempfile, then ``upload_file``. Dest key must be ``.csv`` /
    ``.tsv``. Dest COUNT is artifact COUNT of that CSV (header skipped).
    JSON dest keys decline (row path keeps JSON export).

    S3→PostgreSQL identity append/overwrite: GET CSV/TSV into
    ``COPY FROM STDIN`` (HEADER). JSON/JSONL/Parquet decline. Dest
    ``COUNT(*)`` is the proof.

    MySQL→S3 identity append/overwrite: consistent-snapshot SELECT into
    a CSV tempfile (HEADER, ``\\N`` = NULL), then ``upload_file``. Dest
    key must be ``.csv`` / ``.tsv``. Dest COUNT is artifact COUNT of
    that CSV (header skipped). JSON dest keys decline.

    S3→MySQL identity append/overwrite: GET CSV/TSV into STRICT
    ``LOAD DATA LOCAL INFILE`` (HEADER skipped). JSON/JSONL/Parquet
    decline. Dest ``COUNT(*)`` runs before commit.

    SQLite→S3 identity append/overwrite: ``BEGIN`` + ``SELECT`` into a
    CSV tempfile (HEADER, ``\\N`` = NULL), then ``upload_file``. Dest
    key must be ``.csv`` / ``.tsv``. Dest COUNT is artifact COUNT of
    that CSV (header skipped). DATE affinity is allowed (stored TEXT).
    JSON dest keys decline. ``:memory:`` / BLOB decline. Not ``.dump``
    / ``aws s3 cp``.

    S3→SQLite identity append/overwrite: GET CSV/TSV into
    ``executemany`` INSERT. JSON/JSONL/Parquet decline. Dest
    ``COUNT(*)`` runs before commit. Not sqlite3 ``.import``.
    ``:memory:`` / BLOB decline.

    S3→Iceberg identity append/overwrite: GET CSV/TSV re-encoded into
    one Arrow table and one catalog snapshot. Source COUNT is object-
    store artifact COUNT (header skipped), never ListObjects length.
    Dest COUNT is file footers, never ``scan().count()``. JSON/JSONL/
    Parquet decline. Occupied dest with a different COUNT declines.
    Empty dest is CoW snapshot append, not ``MERGE INTO``. Filesystem
    CoW declines. Not ``aws s3 cp``.

    Iceberg→S3 identity append/overwrite: current-snapshot Parquet
    encoded as CSV (HEADER, ``\\N`` = NULL), then ``upload_file``.
    Source COUNT is file footers, never ``scan().count()``. Dest COUNT
    is artifact COUNT (header skipped), never PUT ack. Dest key must
    be ``.csv`` / ``.tsv``. Nested list/map/struct / MoR / binary /
    uuid / timestamptz decline. JSON dest keys decline. Occupied dest
    with a different COUNT declines. Empty dest is PUT, not ``MERGE
    INTO`` / ``aws s3 cp``.

    SQL Server→S3 identity append/overwrite: HOLDLOCK ``SELECT`` into
    a CSV tempfile (HEADER, ``\\N`` = NULL), then ``upload_file``. Dest
    key must be ``.csv`` / ``.tsv``. Dest COUNT is artifact COUNT
    (header skipped). DATETIMEOFFSET / varbinary / xml / rowversion
    decline. JSON dest keys decline. Occupied dest with a different
    COUNT declines. Empty dest is PUT, not BCP / ``aws s3 cp``.

    S3→SQL Server identity append/overwrite: GET CSV/TSV into
    ``fast_executemany`` INSERT. Dest ``COUNT(*)`` runs **before
    commit**. JSON/JSONL/Parquet decline. DATE ISO binds as SQL Server
    DATE when mapped DATE. Occupied dest with a different COUNT
    declines. Empty dest is INSERT, not upsert / BCP / ``BULK INSERT``
    / ``aws s3 cp``.

    Oracle→S3 identity append/overwrite: SHARE-lock ``SELECT`` into a
    CSV tempfile (HEADER, ``\\N`` = NULL), then ``upload_file``. Dest
    key must be ``.csv`` / ``.tsv``. Dest COUNT is artifact COUNT
    (header skipped). BLOB/RAW/XMLTYPE/CLOB/JSON decline. JSON dest
    keys decline. Occupied dest with a different COUNT declines. Empty
    dest is PUT, not sqlldr / Data Pump / ``aws s3 cp``. Oracle
    ``VARCHAR2`` ``''`` already arrives as NULL and CSV ``\\N``.

    S3→Oracle identity append/overwrite: GET CSV/TSV into
    ``executemany`` INSERT. Dest ``COUNT(*)`` runs **before commit**.
    JSON/JSONL/Parquet decline. DATE ISO binds as Oracle DATE when
    mapped DATE. SQLite TEXT identity lands as VARCHAR2(4000), not
    CLOB. Occupied dest with a different COUNT declines. Empty dest is
    INSERT, not upsert / sqlldr / Data Pump / ``aws s3 cp``. Oracle
    VARCHAR2 stores ``''`` as NULL (engine law,
    ``empty_string_as_null_cells``).

    MongoDB→S3 identity append/overwrite: replica-set snapshot
    ``find()`` into a CSV tempfile (HEADER, ``\\N`` = NULL), then
    ``upload_file``. Source COUNT is ``count_documents({})``, never
    ``estimatedDocumentCount``. Dest key must be ``.csv`` / ``.tsv``.
    Dest COUNT is artifact COUNT (header skipped). Nested documents
    decline. JSON dest keys decline. Not ``mongoexport`` / ``aws s3 cp``.

    S3→MongoDB identity append/overwrite: GET CSV/TSV into
    ``insert_many``. Dest COUNT is ``count_documents({})``.
    JSON/JSONL/Parquet decline. Empty dest is insert, not upsert /
    ``mongoimport``. DATE CSV cells become BSON Date at UTC midnight.

    SQLite→MongoDB identity append/overwrite: ``BEGIN`` + ``SELECT``
    ``fetchmany`` into ``insert_many``. Dest COUNT is
    ``count_documents({})``, never ``estimatedDocumentCount``. DATE ISO
    text or a calendar day becomes BSON Date at UTC midnight when the
    mapping/pragma is DATE; TEXT ISO stays a string (identity of SQLite
    TEXT storage). DATETIME / TIMESTAMP / BLOB decline. Occupied dest
    with a different COUNT declines. Empty dest is insert, not upsert /
    ``mongoimport`` / sqlite3 ``.dump``. ``:memory:`` declines. ``_id``
    is not invented from row bytes.

    MongoDB→SQLite identity append/overwrite: replica-set snapshot
    ``find()`` bound with ``executemany`` INSERT. Source COUNT is
    ``count_documents`` in that snapshot. Dest ``COUNT(*)`` runs
    **before commit**. Nested documents / binary decline. DATE lands as
    SQLite TEXT (ISO calendar day — SQLite has no DATE affinity).
    Occupied dest with a different COUNT declines. Empty dest is INSERT,
    not upsert / sqlite3 ``.import`` / ``mongoexport``. ``:memory:`` /
    BLOB dest DDL decline.

    SQLite→MySQL identity append/overwrite: ``BEGIN`` + ``SELECT``
    encoded as LOAD DATA TSV into a tempfile, then STRICT
    ``LOAD DATA LOCAL INFILE``. Dest ``COUNT(*)`` runs **before commit**.
    DATE ISO/calendar day loads as MySQL DATE when mapped DATE; TEXT ISO
    stays a string. Naive ISO DATETIME loads as MySQL ``DATETIME(6)``.
    BOOLEAN 0/1 loads as MySQL BOOLEAN. TIMESTAMP / BLOB / JSON / unix
    DATETIME / boolean synonyms decline. Occupied
    dest with a different COUNT declines. Empty dest is LOAD DATA, not
    upsert / sqlite3 ``.dump`` / sqlldr. ``:memory:`` declines.

    MySQL→SQLite identity append/overwrite: consistent-snapshot SELECT
    bound with ``executemany`` INSERT. Dest ``COUNT(*)`` runs **before
    commit**. DATE/DATETIME land as SQLite TEXT (no DATE affinity).
    TIMESTAMP / BLOB / JSON decline. Occupied dest with a different
    COUNT declines. Empty dest is INSERT, not upsert / sqlite3
    ``.import`` / mysqldump. ``:memory:`` declines.

    SQLite→Iceberg identity append/overwrite: ``BEGIN`` + ``SELECT``
    encoded as CSV into one Arrow table and one catalog snapshot. Dest
    COUNT is file footers, never ``scan().count()``. DATE ISO/calendar
    day is COPY-safe; DATETIME / TIMESTAMP / BLOB / JSON decline.
    Occupied dest with a different COUNT declines. Empty dest is CoW
    snapshot append, not ``MERGE INTO``. ``:memory:`` / filesystem CoW
    decline.

    Iceberg→SQLite identity append/overwrite: current-snapshot Parquet
    bound with ``executemany`` INSERT. Source COUNT is file footers,
    never ``scan().count()``. Dest ``COUNT(*)`` runs **before commit**.
    DATE/DATETIME-NTZ land as SQLite TEXT (no DATE affinity). Nested
    list/map/struct / MoR / binary / uuid / timestamptz decline.
    Occupied dest with a different COUNT declines. Empty dest is INSERT,
    not upsert / sqlite3 ``.import`` / ``MERGE INTO``. ``:memory:`` /
    BLOB dest DDL decline.

    SQLite→SQL Server identity append/overwrite: ``BEGIN`` + ``SELECT``
    bound with pyodbc ``fast_executemany``. Dest ``COUNT(*)`` is the
    proof. DATE ISO/calendar day binds as SQL Server DATE when mapped
    DATE; TEXT ISO stays a string. DATETIME / TIMESTAMP / BLOB / JSON
    decline. Occupied dest with a different COUNT declines. Empty dest
    is INSERT, not upsert / BCP / ``BULK INSERT`` CSV / sqlite3
    ``.dump``. ``:memory:`` declines.

    SQL Server→SQLite identity append/overwrite: HOLDLOCK ``SELECT``
    bound with ``executemany`` INSERT. Dest ``COUNT(*)`` runs **before
    commit**. DATE/DATETIME-NTZ land as SQLite TEXT (no DATE affinity).
    DATETIMEOFFSET / varbinary / xml / rowversion decline. Occupied dest
    with a different COUNT declines. Empty dest is INSERT, not upsert /
    sqlite3 ``.import`` / BCP. ``:memory:`` / BLOB dest DDL decline.

    SQLite→Oracle identity append/overwrite: ``BEGIN`` + ``SELECT``
    bound with ``oracledb.executemany``. Dest ``COUNT(*)`` is the proof.
    DATE ISO/calendar day binds as Oracle DATE when mapped DATE; TEXT
    ISO stays a string. DATETIME / TIMESTAMP / BLOB / JSON decline.
    VARCHAR2 stores ``''`` as NULL (engine law, counted in
    ``empty_string_as_null_cells``). Occupied dest with a different
    COUNT declines. Empty dest is INSERT, not upsert / sqlldr / Data
    Pump / sqlite3 ``.dump``. ``:memory:`` declines.

    Oracle→SQLite identity append/overwrite: SHARE-lock ``SELECT``
    bound with ``executemany`` INSERT. Dest ``COUNT(*)`` runs **before
    commit**. DATE/DATETIME-NTZ land as SQLite TEXT (no DATE affinity).
    Oracle VARCHAR2 empty strings already arrive as ``None`` (engine
    law) — SQLite stores NULL. BLOB/RAW/XMLTYPE decline. Occupied dest
    with a different COUNT declines. Empty dest is INSERT, not upsert /
    sqlite3 ``.import`` / sqlldr. ``:memory:`` / BLOB dest DDL decline.

    MongoDB→Iceberg identity append/overwrite: replica-set snapshot
    ``find()`` encoded as CSV into one Arrow table and one catalog
    snapshot. Source COUNT is ``count_documents``. Dest COUNT is file
    footers, never ``scan().count()``. Nested documents decline. Empty
    dest is CoW snapshot append, not ``MERGE INTO``.

    Iceberg→Oracle identity append/overwrite: current-snapshot Parquet
    files bound with ``oracledb.executemany``. Not sqlldr / Data Pump.
    VARCHAR2 stores ``''`` as NULL (engine law, counted in
    ``empty_string_as_null_cells``). Source COUNT is file footers, never
    ``scan().count()``. Occupied dest with a different COUNT declines.
    MoR snapshots decline.

    MySQL→Iceberg identity append/overwrite: consistent-snapshot SELECT
    encoded as CSV into one Arrow table and one catalog snapshot. Dest
    COUNT is file footers, never ``scan().count()``. Occupied dest with
    a different COUNT declines. Empty dest is CoW snapshot append, not
    ``MERGE INTO``.

    SQL Server→Iceberg identity append/overwrite: HOLDLOCK SELECT
    encoded as CSV into one Arrow table and one catalog snapshot. Dest
    COUNT is file footers, never ``scan().count()``. Occupied dest with
    a different COUNT declines. Empty dest is CoW snapshot append, not
    ``MERGE INTO``.

    Oracle→Iceberg identity append/overwrite: SHARE-lock SELECT encoded
    as CSV into one Arrow table and one catalog snapshot. Dest COUNT is
    file footers, never ``scan().count()``. VARCHAR2 ``''`` → NULL is
    source-side engine law (Iceberg string can store ``''``, Oracle
    never emits it). Occupied dest with a different COUNT declines.
    Empty dest is CoW snapshot append, not ``MERGE INTO``.

    PostgreSQL→MongoDB identity append/overwrite: text COPY decoded into
    ``insert_many`` batches. Not ``mongoimport``. Dest COUNT is
    ``count_documents({})``, never ``estimatedDocumentCount``. Empty dest
    is insert, not upsert. Occupied dest with a different COUNT declines.
    DATE is BSON Date at UTC midnight (Mongo has no date-only type).
    ``_id`` is not invented from row bytes.

    MongoDB→PostgreSQL identity append/overwrite: replica-set snapshot
    ``find()`` encoded as COPY text into ``COPY FROM STDIN``. Source COUNT
    is ``count_documents`` in that snapshot. Occupied dest with a
    different COUNT declines. Nested documents decline.

    MySQL→MongoDB identity append/overwrite: consistent-snapshot SELECT
    bound with ``insert_many``. Not ``mongoimport``. Dest COUNT is
    ``count_documents({})``, never ``estimatedDocumentCount``. Empty dest
    is insert, not upsert. Occupied dest with a different COUNT declines.
    DATE is BSON Date at UTC midnight. ``_id`` is not invented from row
    bytes. DATETIME / TIME decline.

    MongoDB→MySQL identity append/overwrite: replica-set snapshot
    ``find()`` encoded as LOAD DATA TSV into a tempfile, then STRICT
    ``LOAD DATA LOCAL INFILE``. Source COUNT is ``count_documents`` in
    that snapshot. Occupied dest with a different COUNT declines.
    Nested documents decline.

    Returning ``None`` rather than raising is deliberate — every route this
    cannot prove belongs on the row path, which knows how to reconcile the
    differences this one refuses to guess at.
    """
    from services.target_name_collision import refuse_target_collisions

    # The COPY routes build their own DDL: two targets landing in one column are
    # refused here by name, not by the engine's "duplicate column name".
    refuse_target_collisions(mappings, dest_type=dest_type)
    from services.transfer_journal import active_journal

    if active_journal(job_id) is not None:
        # A capture-once run must see every row it moves; server-to-server
        # copies never surface rows, so the journal takes the row path.
        return None
    from services.copy_fast_path import note_copy_decline as _note_decline
    from services.reversibility_enforce import enforced_columns

    # G11: every COPY route names targets as the row writer does, so both
    # paths create (and Gate-8 reads) the same column.
    from connectors.destination_naming import name_copy_targets

    mappings = name_copy_targets(dest_type, mappings)
    held_to = enforced_columns(mappings)
    if held_to:
        # A run that must be reversible checks these columns value by value as it
        # writes; a server-to-server copy never surfaces a value to check.
        _note_decline("reversibility is required: " + ", ".join(held_to[:6])
                          + " must be checked row by row while writing")
        return None

    # Studio may set source.table to the procedure stream name (e.g. get_orders).
    # COPY of a colliding real table would move the wrong population — refuse.
    from services.copy_fast_path import note_copy_decline
    from services.copy_incremental import (
        COPY_INCREMENTAL_MODES,
        identity_incremental_cursor_reason,
        identity_incremental_route,
        mapped_cursor_declared_type,
    )
    from services.procedure_source import is_callable_source
    from services.sync_cursor import is_append_sync, is_overwrite_sync, normalize_sync_mode

    if is_callable_source(source) or is_callable_source(src_cfg):
        note_copy_decline("callable source is a result set, not a table")
        return None
    if (dest_cfg or {}).get("vector_layout") == "table":
        note_copy_decline("pgvector typed table embeds each row on the row path")
        return None

    # D107: an approved destination widen must ALTER the live carrier before
    # rows land — the row path owns that. Server-to-server COPY binds into
    # the pre-ALTER types and would just fail ("value too long") or, worse,
    # be attempted without ever widening.
    from services.batch_progress import mappings_require_dest_widen

    if mappings_require_dest_widen(mappings):
        note_copy_decline(
            "approved destination widen is armed — row path must ALTER first"
        )
        return None

    src_n = (src_type or "").strip().lower()
    dest_n = (dest_type or "").strip().lower()
    mode = normalize_sync_mode(effective_sync, default="")
    resumed = bool(checkpoint and getattr(checkpoint, "chunk_index", 0) > 0)
    if source_filter or limit or resumed:
        note_copy_decline(
            "source filter, LIMIT, or resumed checkpoint stays on the row path"
        )
        return None

    incremental_copy = False
    if incremental:
        if mode not in COPY_INCREMENTAL_MODES:
            note_copy_decline(
                f"sync mode {effective_sync!r} is not identity incremental COPY "
                "(CDC/SCD2/mirror stay on the row path)"
            )
            return None
        if not (incremental_cursor or "").strip():
            note_copy_decline("incremental COPY requires a mapped cursor_field")
            return None
        if not identity_incremental_route(src_n, dest_n):
            note_copy_decline(
                "incremental COPY is proven for PostgreSQL/MySQL/SQLite identity routes only"
            )
            return None
        cursor_reason = identity_incremental_cursor_reason(
            mapped_cursor_declared_type(mappings, schema, incremental_cursor)
        )
        if cursor_reason:
            note_copy_decline(cursor_reason)
            return None
        incremental_copy = True

    merge_upsert = mode == "upsert"
    insert_copy = is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)
    declared_policy = str(
        (getattr(destination, "extra", None) or {}).get("duplicate_policy")
        or (dest_cfg or {}).get("duplicate_policy") or ""
    ).strip().lower()
    if is_append_sync(effective_sync) and declared_policy == "upsert":
        # An append with duplicate_policy upsert keeps one row per key (the remedy
        # the R6 refusal names; grandfathered schedules). A plain insert COPY
        # would collide on a changed key: an incremental one runs as the staged
        # MERGE of incremental_deduped when the destination enforces that key
        # (or is created by it); anything else goes to the row path, which merges.
        from services.append_upsert_copy import append_upsert_merge_mode

        merged_mode = append_upsert_merge_mode(
            src_type=src_n, mode=mode, incremental_copy=incremental_copy,
            incremental_key=incremental_key, src_cfg=src_cfg,
            mappings=mappings, dest_type=dest_type, dest_cfg=dest_cfg, destination=destination,
            source=source,
        )
        if not merged_mode:
            note_copy_decline("duplicate_policy upsert merges on the key; the row path owns it")
            return None
        mode, insert_copy = merged_mode, False
    if not insert_copy and not merge_upsert and not incremental_copy:
        note_copy_decline(
            f"sync mode {effective_sync!r} is not identity COPY (append/overwrite/upsert/incremental)"
        )
        return None
    if merge_upsert:
        # A staged server-side MERGE cannot tell a CDC envelope delete from a
        # business flag. The row path owns that split: __deleted / __op hard-
        # DELETE, and a business is_deleted column is data.
        tombstone = detect_tombstone_column(
            None, [str(m.get("target") or m.get("source") or "") for m in mappings or []]
        )
        if tombstone:
            note_copy_decline(
                f"upsert batch carries soft-delete column {tombstone!r}; tombstone "
                "hard-DELETEs stay on the row path"
            )
            return None

    source_table = source.table or source.collection or ""
    from .stream import _source_name, resolve_dest_table

    dest_table = resolve_dest_table(dest_type, destination, _source_name(source))
    if not source_table or not dest_table:
        note_copy_decline("source or destination table name is missing")
        return None

    src_n = (src_type or "").strip().lower()
    dest_n = (dest_type or "").strip().lower()
    # pgvector reads through the PostgreSQL wire driver, so the stream passes
    # src_type=postgresql. Identity COPY still has to see the product family:
    # otherwise pgvector→pgvector never matches and the load becomes an
    # embedding upsert (load_method pgvector_upsert) instead of binary COPY.
    if (getattr(source, "format", "") or "").strip().lower() == "pgvector":
        src_n = "pgvector"
    if (getattr(destination, "format", "") or "").strip().lower() == "pgvector":
        dest_n = "pgvector"
    # X-41 pre-run snapshot before ANY engine-copy DDL on this pair: every
    # route below creates the dest table inside its service call, so this is
    # the last point where "did the table exist before the run?" is still
    # answerable. A failed run's undo drops a run-created table and says so;
    # without this stamp it was misread as "was empty before" and left behind.
    # ``None`` from the probe is never recorded — unknown stays do-not-drop.
    try:
        from services.dest_precount import count_dialect, destination_table_exists
        from services.dialect_profiles import schema_from_cfg

        _probe_dialect = count_dialect(dest_n or dest_type)
        _dest_existed = destination_table_exists(
            _probe_dialect,
            dest_cfg,
            schema=schema_from_cfg(_probe_dialect, dest_cfg),
            table_name=dest_table,
        )
        if _dest_existed is not None:
            _dextra = getattr(destination, "extra", None)
            if isinstance(_dextra, dict):
                _dextra.setdefault(
                    "dest_table_existed_before", bool(_dest_existed)
                )
    except Exception:
        logger.debug("engine-copy existence probe skipped", exc_info=True)
    if src_n in {"postgresql", "postgres"} and dest_n in {"mysql", "mariadb"}:
        mysql_fast = _try_pg_mysql_copy_fast_path(
            source=source,
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            replace_destination=is_overwrite_sync(effective_sync) and not merge_upsert and not incremental_copy,
            merge_upsert=merge_upsert,
            incremental_mode=mode if incremental_copy else "",
            incremental_cursor=incremental_cursor,
            incremental_watermark=incremental_watermark,
            incremental_pk=incremental_pk,
        )
        if mysql_fast is not None:
            return mysql_fast
        return None

    from services.copy_sqlserver_sqlserver import sqlserver_family_name

    if (
        src_n in {"postgresql", "postgres"}
        and sqlserver_family_name(dest_n) == "sqlserver"
    ):
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        pg_ss = _try_pg_sqlserver_copy_fast_path(
            source=source,
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            dest_schema=destination.schema or dest_cfg.get("schema") or "dbo",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if pg_ss is not None:
            return pg_ss
        return None

    from services.copy_oracle_oracle import oracle_family_name
    from services.copy_pg_mongo import mongo_family_name
    from services.copy_s3_common import s3_family_name
    from services.copy_gcs_common import gcs_family_name
    from services.copy_adls_common import adls_family_name
    from services.copy_duckdb_common import duckdb_family_name
    from services.copy_qdrant_common import qdrant_family_name
    from services.copy_milvus_common import milvus_family_name
    from services.copy_weaviate_common import weaviate_family_name
    from services.copy_pinecone_common import pinecone_family_name
    from services.copy_pgvector_common import pgvector_family_name
    from services.copy_kafka_common import kafka_family_name
    from services.copy_elasticsearch_common import elasticsearch_family_name
    from services.copy_redis_common import redis_family_name
    from services.copy_bigquery_common import bigquery_family_name
    from services.copy_snowflake_common import snowflake_family_name
    from services.copy_dynamodb_common import dynamodb_family_name

    if (
        src_n in {"postgresql", "postgres"}
        and oracle_family_name(dest_n) == "oracle"
    ):
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        pg_ora = _try_pg_oracle_copy_fast_path(
            source=source,
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            dest_schema=destination.schema or dest_cfg.get("schema") or dest_cfg.get("username") or "DATAFLOW",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if pg_ora is not None:
            return pg_ora
        return None

    if src_n in {"postgresql", "postgres"} and dest_n in {"iceberg", "apache_iceberg"}:
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        pg_ice = _try_pg_iceberg_copy_fast_path(
            source=source,
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            dest_schema=destination.schema or dest_cfg.get("schema") or "default",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if pg_ice is not None:
            return pg_ice
        return None

    if src_n in {"postgresql", "postgres"} and mongo_family_name(dest_n) == "mongodb":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        pg_mongo = _try_pg_mongo_copy_fast_path(
            source=source,
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if pg_mongo is not None:
            return pg_mongo
        return None

    if src_n in {"postgresql", "postgres"} and dest_n == "sqlite":
        if incremental_copy or is_overwrite_sync(effective_sync) or is_append_sync(effective_sync):
            pg_sqlite = _try_pg_sqlite_copy_fast_path(
                source_table=source_table,
                dest_table=dest_table,
                mappings=mappings,
                schema=schema,
                src_cfg=src_cfg,
                dest_cfg=dest_cfg,
                dest_type=dest_n,
                source_schema=source.schema or src_cfg.get("schema") or "public",
                replace_destination=is_overwrite_sync(effective_sync) and not incremental_copy,
                incremental_mode=mode if incremental_copy else "",
                incremental_cursor=incremental_cursor,
                incremental_watermark=incremental_watermark,
                incremental_pk=incremental_pk,
            )
            if pg_sqlite is not None:
                return pg_sqlite
            return None
        return None

    if src_n in {"postgresql", "postgres"} and s3_family_name(dest_n) == "s3":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        pg_s3 = _try_pg_s3_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            source_schema=source.schema or src_cfg.get("schema") or "public",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if pg_s3 is not None:
            return pg_s3
        return None

    if src_n in {"iceberg", "apache_iceberg"} and dest_n in {"postgresql", "postgres"}:
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        ice_pg = _try_iceberg_pg_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            source_schema=source.schema or src_cfg.get("schema") or "default",
            dest_schema=destination.schema or dest_cfg.get("schema") or "public",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if ice_pg is not None:
            return ice_pg
        return None

    if src_n in {"iceberg", "apache_iceberg"} and dest_n in {"mysql", "mariadb"}:
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        ice_mysql = _try_iceberg_mysql_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            source_schema=source.schema or src_cfg.get("schema") or "default",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if ice_mysql is not None:
            return ice_mysql
        return None

    if src_n in {"iceberg", "apache_iceberg"} and sqlserver_family_name(dest_n) == "sqlserver":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        ice_ss = _try_iceberg_sqlserver_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            source_schema=source.schema or src_cfg.get("schema") or "default",
            dest_schema=destination.schema or dest_cfg.get("schema") or "dbo",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if ice_ss is not None:
            return ice_ss
        return None

    if src_n in {"iceberg", "apache_iceberg"} and oracle_family_name(dest_n) == "oracle":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        ice_ora = _try_iceberg_oracle_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            source_schema=source.schema or src_cfg.get("schema") or "default",
            dest_schema=destination.schema or dest_cfg.get("schema") or dest_cfg.get("username") or "DATAFLOW",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if ice_ora is not None:
            return ice_ora
        return None

    if src_n in {"iceberg", "apache_iceberg"} and mongo_family_name(dest_n) == "mongodb":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        ice_mongo = _try_iceberg_mongo_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            source_schema=source.schema or src_cfg.get("schema") or "default",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if ice_mongo is not None:
            return ice_mongo
        return None

    if src_n in {"iceberg", "apache_iceberg"} and dest_n == "sqlite":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        ice_sqlite = _try_iceberg_sqlite_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            source_schema=source.schema or src_cfg.get("schema") or "default",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if ice_sqlite is not None:
            return ice_sqlite
        return None

    if src_n in {"iceberg", "apache_iceberg"} and s3_family_name(dest_n) == "s3":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        ice_s3 = _try_iceberg_s3_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            source_schema=source.schema or src_cfg.get("schema") or "default",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if ice_s3 is not None:
            return ice_s3
        return None

    if src_n in {"iceberg", "apache_iceberg"} and dest_n in {"iceberg", "apache_iceberg"}:
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        ice_ice = _try_iceberg_iceberg_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            source_schema=source.schema or src_cfg.get("schema") or "default",
            dest_schema=destination.schema or dest_cfg.get("schema") or "default",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if ice_ice is not None:
            return ice_ice
        return None

    if src_n == "sqlite" and dest_n == "sqlite":
        if incremental_copy or is_overwrite_sync(effective_sync) or is_append_sync(effective_sync):
            sqlite_sqlite = _try_sqlite_sqlite_copy_fast_path(
                source_table=source_table,
                dest_table=dest_table,
                mappings=mappings,
                schema=schema,
                src_cfg=src_cfg,
                dest_cfg=dest_cfg,
                dest_type=dest_n,
                replace_destination=is_overwrite_sync(effective_sync) and not incremental_copy,
                incremental_mode=mode if incremental_copy else "",
                incremental_cursor=incremental_cursor,
                incremental_watermark=incremental_watermark,
                incremental_pk=incremental_pk,
                incremental_key=incremental_key,
                job_id=job_id,
            )
            if sqlite_sqlite is not None:
                return sqlite_sqlite
            return None
        return None

    if src_n == "sqlite" and dest_n in {"postgresql", "postgres"}:
        if incremental_copy or is_overwrite_sync(effective_sync) or is_append_sync(effective_sync):
            sqlite_pg = _try_sqlite_pg_copy_fast_path(
                source_table=source_table,
                dest_table=dest_table,
                mappings=mappings,
                schema=schema,
                src_cfg=src_cfg,
                dest_cfg=dest_cfg,
                dest_type=dest_n,
                dest_schema=destination.schema or dest_cfg.get("schema") or "public",
                replace_destination=is_overwrite_sync(effective_sync) and not incremental_copy,
                incremental_mode=mode if incremental_copy else "",
                incremental_cursor=incremental_cursor,
                incremental_watermark=incremental_watermark,
                incremental_pk=incremental_pk,
            )
            if sqlite_pg is not None:
                return sqlite_pg
            return None
        return None

    if src_n == "sqlite" and s3_family_name(dest_n) == "s3":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        sqlite_s3 = _try_sqlite_s3_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if sqlite_s3 is not None:
            return sqlite_s3
        return None

    if src_n == "sqlite" and mongo_family_name(dest_n) == "mongodb":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        sqlite_mongo = _try_sqlite_mongo_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if sqlite_mongo is not None:
            return sqlite_mongo
        return None

    if src_n == "sqlite" and dest_n in {"mysql", "mariadb"}:
        if incremental_copy or is_overwrite_sync(effective_sync) or is_append_sync(effective_sync):
            sqlite_mysql = _try_sqlite_mysql_copy_fast_path(
                source_table=source_table,
                dest_table=dest_table,
                mappings=mappings,
                schema=schema,
                src_cfg=src_cfg,
                dest_cfg=dest_cfg,
                dest_type=dest_n,
                replace_destination=is_overwrite_sync(effective_sync) and not incremental_copy,
                incremental_mode=mode if incremental_copy else "",
                incremental_cursor=incremental_cursor,
                incremental_watermark=incremental_watermark,
                incremental_pk=incremental_pk,
            )
            if sqlite_mysql is not None:
                return sqlite_mysql
            return None
        return None

    if src_n == "sqlite" and dest_n in {"iceberg", "apache_iceberg"}:
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        sqlite_ice = _try_sqlite_iceberg_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            dest_schema=destination.schema or dest_cfg.get("schema") or "default",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if sqlite_ice is not None:
            return sqlite_ice
        return None

    if src_n == "sqlite" and sqlserver_family_name(dest_n) == "sqlserver":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        sqlite_ss = _try_sqlite_sqlserver_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            dest_schema=destination.schema or dest_cfg.get("schema") or "dbo",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if sqlite_ss is not None:
            return sqlite_ss
        return None

    if src_n == "sqlite" and oracle_family_name(dest_n) == "oracle":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        sqlite_ora = _try_sqlite_oracle_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            dest_schema=destination.schema or dest_cfg.get("schema") or dest_cfg.get("username") or "DATAFLOW",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if sqlite_ora is not None:
            return sqlite_ora
        return None

    if s3_family_name(src_n) == "s3" and s3_family_name(dest_n) == "s3":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        s3_s3 = _try_s3_s3_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if s3_s3 is not None:
            return s3_s3
        return None

    if gcs_family_name(src_n) == "gcs" and gcs_family_name(dest_n) == "gcs":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        gcs_gcs = _try_gcs_gcs_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if gcs_gcs is not None:
            return gcs_gcs
        return None

    if adls_family_name(src_n) == "adls" and adls_family_name(dest_n) == "adls":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        adls_adls = _try_adls_adls_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if adls_adls is not None:
            return adls_adls
        return None

    if dynamodb_family_name(src_n) == "dynamodb" and dynamodb_family_name(dest_n) == "dynamodb":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        ddb_ddb = _try_dynamodb_dynamodb_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if ddb_ddb is not None:
            return ddb_ddb
        return None

    if (
        snowflake_family_name(src_n) == "snowflake"
        and snowflake_family_name(dest_n) == "snowflake"
    ):
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        sf_sf = _try_snowflake_snowflake_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if sf_sf is not None:
            return sf_sf
        return None

    if (
        bigquery_family_name(src_n) == "bigquery"
        and bigquery_family_name(dest_n) == "bigquery"
    ):
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        bq_bq = _try_bigquery_bigquery_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if bq_bq is not None:
            return bq_bq
        return None

    if redis_family_name(src_n) == "redis" and redis_family_name(dest_n) == "redis":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        redis_redis = _try_redis_redis_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if redis_redis is not None:
            return redis_redis
        return None

    if (
        elasticsearch_family_name(src_n) == "elasticsearch"
        and elasticsearch_family_name(dest_n) == "elasticsearch"
    ):
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        es_es = _try_elasticsearch_elasticsearch_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if es_es is not None:
            return es_es
        return None

    if kafka_family_name(src_n) == "kafka" and kafka_family_name(dest_n) == "kafka":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        kafka_kafka = _try_kafka_kafka_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if kafka_kafka is not None:
            return kafka_kafka
        return None

    if (
        duckdb_family_name(src_n, src_cfg) == "duckdb"
        and duckdb_family_name(dest_n, dest_cfg) == "duckdb"
    ):
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        duckdb_duckdb = _try_duckdb_duckdb_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            source_schema=source.schema or src_cfg.get("schema") or "",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if duckdb_duckdb is not None:
            return duckdb_duckdb
        return None

    if (
        qdrant_family_name(src_n) == "qdrant"
        and qdrant_family_name(dest_n) == "qdrant"
    ):
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        qdrant_qdrant = _try_qdrant_qdrant_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if qdrant_qdrant is not None:
            return qdrant_qdrant
        return None

    if (
        milvus_family_name(src_n) == "milvus"
        and milvus_family_name(dest_n) == "milvus"
    ):
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        milvus_milvus = _try_milvus_milvus_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if milvus_milvus is not None:
            return milvus_milvus
        return None

    if (
        weaviate_family_name(src_n) == "weaviate"
        and weaviate_family_name(dest_n) == "weaviate"
    ):
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        weaviate_weaviate = _try_weaviate_weaviate_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if weaviate_weaviate is not None:
            return weaviate_weaviate
        return None

    if (
        pinecone_family_name(src_n) == "pinecone"
        and pinecone_family_name(dest_n) == "pinecone"
    ):
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        pinecone_pinecone = _try_pinecone_pinecone_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if pinecone_pinecone is not None:
            return pinecone_pinecone
        return None

    if (
        pgvector_family_name(src_n) == "pgvector"
        and pgvector_family_name(dest_n) == "pgvector"
    ):
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        pgvector_pgvector = _try_pgvector_pgvector_copy_fast_path(
            source=source,
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if pgvector_pgvector is not None:
            return pgvector_pgvector
        return None

    if s3_family_name(src_n) == "s3" and dest_n in {"postgresql", "postgres"}:
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        s3_pg = _try_s3_pg_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            dest_schema=destination.schema or dest_cfg.get("schema") or "public",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if s3_pg is not None:
            return s3_pg
        return None

    if s3_family_name(src_n) == "s3" and dest_n in {"mysql", "mariadb"}:
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        s3_mysql = _try_s3_mysql_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if s3_mysql is not None:
            return s3_mysql
        return None

    if s3_family_name(src_n) == "s3" and dest_n == "sqlite":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        s3_sqlite = _try_s3_sqlite_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if s3_sqlite is not None:
            return s3_sqlite
        return None

    if s3_family_name(src_n) == "s3" and mongo_family_name(dest_n) == "mongodb":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        s3_mongo = _try_s3_mongo_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if s3_mongo is not None:
            return s3_mongo
        return None

    if s3_family_name(src_n) == "s3" and dest_n in {"iceberg", "apache_iceberg"}:
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        s3_ice = _try_s3_iceberg_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            dest_schema=destination.schema or dest_cfg.get("schema") or "default",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if s3_ice is not None:
            return s3_ice
        return None

    if s3_family_name(src_n) == "s3" and sqlserver_family_name(dest_n) == "sqlserver":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        s3_ss = _try_s3_sqlserver_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            dest_schema=destination.schema or dest_cfg.get("schema") or "dbo",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if s3_ss is not None:
            return s3_ss
        return None

    if s3_family_name(src_n) == "s3" and oracle_family_name(dest_n) == "oracle":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        s3_ora = _try_s3_oracle_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            dest_schema=destination.schema or dest_cfg.get("schema") or dest_cfg.get("username") or "DATAFLOW",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if s3_ora is not None:
            return s3_ora
        return None

    if mongo_family_name(src_n) == "mongodb" and mongo_family_name(dest_n) == "mongodb":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        mongo_mongo = _try_mongo_mongo_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if mongo_mongo is not None:
            return mongo_mongo
        return None

    if mongo_family_name(src_n) == "mongodb" and dest_n in {"postgresql", "postgres"}:
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        mongo_pg = _try_mongo_pg_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            dest_schema=destination.schema or dest_cfg.get("schema") or "public",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if mongo_pg is not None:
            return mongo_pg
        return None

    if mongo_family_name(src_n) == "mongodb" and dest_n in {"mysql", "mariadb"}:
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        mongo_mysql = _try_mongo_mysql_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if mongo_mysql is not None:
            return mongo_mysql
        return None

    if mongo_family_name(src_n) == "mongodb" and sqlserver_family_name(dest_n) == "sqlserver":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        mongo_ss = _try_mongo_sqlserver_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            dest_schema=destination.schema or dest_cfg.get("schema") or "dbo",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if mongo_ss is not None:
            return mongo_ss
        return None

    if mongo_family_name(src_n) == "mongodb" and oracle_family_name(dest_n) == "oracle":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        mongo_ora = _try_mongo_oracle_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            dest_schema=destination.schema or dest_cfg.get("schema") or dest_cfg.get("username") or "DATAFLOW",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if mongo_ora is not None:
            return mongo_ora
        return None

    if mongo_family_name(src_n) == "mongodb" and dest_n in {"iceberg", "apache_iceberg"}:
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        mongo_ice = _try_mongo_iceberg_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            dest_schema=destination.schema or dest_cfg.get("schema") or "default",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if mongo_ice is not None:
            return mongo_ice
        return None

    if mongo_family_name(src_n) == "mongodb" and s3_family_name(dest_n) == "s3":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        mongo_s3 = _try_mongo_s3_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if mongo_s3 is not None:
            return mongo_s3
        return None

    if mongo_family_name(src_n) == "mongodb" and dest_n == "sqlite":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        mongo_sqlite = _try_mongo_sqlite_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if mongo_sqlite is not None:
            return mongo_sqlite
        return None

    if src_n in {"mysql", "mariadb"} and dest_n in {"postgresql", "postgres"}:
        if incremental_copy or is_overwrite_sync(effective_sync) or is_append_sync(effective_sync):
            pg_fast = _try_mysql_pg_copy_fast_path(
                source=source,
                source_table=source_table,
                dest_table=dest_table,
                mappings=mappings,
                schema=schema,
                src_cfg=src_cfg,
                dest_cfg=dest_cfg,
                dest_type=dest_n,
                dest_schema=destination.schema or "public",
                replace_destination=is_overwrite_sync(effective_sync) and not incremental_copy,
                incremental_mode=mode if incremental_copy else "",
                incremental_cursor=incremental_cursor,
                incremental_watermark=incremental_watermark,
                incremental_pk=incremental_pk,
            )
            if pg_fast is not None:
                return pg_fast
            return None
        return None

    if src_n in {"mysql", "mariadb"} and dest_n in {"mysql", "mariadb"}:
        if incremental_copy or is_overwrite_sync(effective_sync) or is_append_sync(effective_sync):
            mysql_mysql = _try_mysql_mysql_copy_fast_path(
                source_table=source_table,
                dest_table=dest_table,
                mappings=mappings,
                schema=schema,
                src_cfg=src_cfg,
                dest_cfg=dest_cfg,
                dest_type=dest_n,
                replace_destination=is_overwrite_sync(effective_sync) and not incremental_copy,
                incremental_mode=mode if incremental_copy else "",
                incremental_cursor=incremental_cursor,
                incremental_watermark=incremental_watermark,
                incremental_pk=incremental_pk,
            )
            if mysql_mysql is not None:
                return mysql_mysql
            return None
        return None

    if (
        src_n in {"mysql", "mariadb"}
        and sqlserver_family_name(dest_n) == "sqlserver"
    ):
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        mysql_ss = _try_mysql_sqlserver_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            dest_schema=destination.schema or dest_cfg.get("schema") or "dbo",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if mysql_ss is not None:
            return mysql_ss
        return None

    if (
        src_n in {"mysql", "mariadb"}
        and oracle_family_name(dest_n) == "oracle"
    ):
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        mysql_ora = _try_mysql_oracle_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            dest_schema=destination.schema or dest_cfg.get("schema") or dest_cfg.get("username") or "DATAFLOW",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if mysql_ora is not None:
            return mysql_ora
        return None

    if src_n in {"mysql", "mariadb"} and dest_n in {"iceberg", "apache_iceberg"}:
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        mysql_ice = _try_mysql_iceberg_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            dest_schema=destination.schema or dest_cfg.get("schema") or "default",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if mysql_ice is not None:
            return mysql_ice
        return None

    if src_n in {"mysql", "mariadb"} and mongo_family_name(dest_n) == "mongodb":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        mysql_mongo = _try_mysql_mongo_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if mysql_mongo is not None:
            return mysql_mongo
        return None

    if src_n in {"mysql", "mariadb"} and s3_family_name(dest_n) == "s3":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        mysql_s3 = _try_mysql_s3_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if mysql_s3 is not None:
            return mysql_s3
        return None

    if src_n in {"mysql", "mariadb"} and dest_n == "sqlite":
        if incremental_copy or is_overwrite_sync(effective_sync) or is_append_sync(effective_sync):
            mysql_sqlite = _try_mysql_sqlite_copy_fast_path(
                source_table=source_table,
                dest_table=dest_table,
                mappings=mappings,
                schema=schema,
                src_cfg=src_cfg,
                dest_cfg=dest_cfg,
                dest_type=dest_n,
                replace_destination=is_overwrite_sync(effective_sync) and not incremental_copy,
                incremental_mode=mode if incremental_copy else "",
                incremental_cursor=incremental_cursor,
                incremental_watermark=incremental_watermark,
                incremental_pk=incremental_pk,
            )
            if mysql_sqlite is not None:
                return mysql_sqlite
            return None
        return None

    if (
        sqlserver_family_name(src_n) == "sqlserver"
        and sqlserver_family_name(dest_n) == "sqlserver"
    ):
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        ss_fast = _try_sqlserver_sqlserver_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            source_schema=source.schema or src_cfg.get("schema") or "dbo",
            dest_schema=destination.schema or dest_cfg.get("schema") or "dbo",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if ss_fast is not None:
            return ss_fast
        return None

    if (
        sqlserver_family_name(src_n) == "sqlserver"
        and dest_n in {"postgresql", "postgres"}
    ):
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        ss_pg = _try_sqlserver_pg_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            source_schema=source.schema or src_cfg.get("schema") or "dbo",
            dest_schema=destination.schema or dest_cfg.get("schema") or "public",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if ss_pg is not None:
            return ss_pg
        return None

    if (
        sqlserver_family_name(src_n) == "sqlserver"
        and dest_n in {"mysql", "mariadb"}
    ):
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        ss_mysql = _try_sqlserver_mysql_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            source_schema=source.schema or src_cfg.get("schema") or "dbo",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if ss_mysql is not None:
            return ss_mysql
        return None

    if sqlserver_family_name(src_n) == "sqlserver" and dest_n == "sqlite":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        ss_sqlite = _try_sqlserver_sqlite_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            source_schema=source.schema or src_cfg.get("schema") or "dbo",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if ss_sqlite is not None:
            return ss_sqlite
        return None

    if sqlserver_family_name(src_n) == "sqlserver" and s3_family_name(dest_n) == "s3":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        ss_s3 = _try_sqlserver_s3_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            source_schema=source.schema or src_cfg.get("schema") or "dbo",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if ss_s3 is not None:
            return ss_s3
        return None

    if (
        sqlserver_family_name(src_n) == "sqlserver"
        and oracle_family_name(dest_n) == "oracle"
    ):
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        ss_ora = _try_sqlserver_oracle_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            source_schema=source.schema or src_cfg.get("schema") or "dbo",
            dest_schema=destination.schema or dest_cfg.get("schema") or dest_cfg.get("username") or "DATAFLOW",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if ss_ora is not None:
            return ss_ora
        return None

    if (
        sqlserver_family_name(src_n) == "sqlserver"
        and dest_n in {"iceberg", "apache_iceberg"}
    ):
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        ss_ice = _try_sqlserver_iceberg_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            source_schema=source.schema or src_cfg.get("schema") or "dbo",
            dest_schema=destination.schema or dest_cfg.get("schema") or "default",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if ss_ice is not None:
            return ss_ice
        return None

    if (
        sqlserver_family_name(src_n) == "sqlserver"
        and mongo_family_name(dest_n) == "mongodb"
    ):
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        ss_mongo = _try_sqlserver_mongo_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            source_schema=source.schema or src_cfg.get("schema") or "dbo",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if ss_mongo is not None:
            return ss_mongo
        return None

    if oracle_family_name(src_n) == "oracle" and oracle_family_name(dest_n) == "oracle":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        ora_fast = _try_oracle_oracle_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            source_schema=source.schema or src_cfg.get("schema") or src_cfg.get("username") or "",
            dest_schema=destination.schema or dest_cfg.get("schema") or dest_cfg.get("username") or "",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if ora_fast is not None:
            return ora_fast
        return None

    if (
        oracle_family_name(src_n) == "oracle"
        and dest_n in {"postgresql", "postgres"}
    ):
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        ora_pg = _try_oracle_pg_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            source_schema=source.schema or src_cfg.get("schema") or src_cfg.get("username") or "",
            dest_schema=destination.schema or dest_cfg.get("schema") or "public",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if ora_pg is not None:
            return ora_pg
        return None

    if (
        oracle_family_name(src_n) == "oracle"
        and dest_n in {"mysql", "mariadb"}
    ):
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        ora_mysql = _try_oracle_mysql_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            source_schema=source.schema or src_cfg.get("schema") or src_cfg.get("username") or "",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if ora_mysql is not None:
            return ora_mysql
        return None

    if oracle_family_name(src_n) == "oracle" and dest_n == "sqlite":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        ora_sqlite = _try_oracle_sqlite_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            source_schema=source.schema or src_cfg.get("schema") or src_cfg.get("username") or "",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if ora_sqlite is not None:
            return ora_sqlite
        return None

    if oracle_family_name(src_n) == "oracle" and s3_family_name(dest_n) == "s3":
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        ora_s3 = _try_oracle_s3_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            source_schema=source.schema or src_cfg.get("schema") or src_cfg.get("username") or "",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if ora_s3 is not None:
            return ora_s3
        return None

    if (
        oracle_family_name(src_n) == "oracle"
        and sqlserver_family_name(dest_n) == "sqlserver"
    ):
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        ora_ss = _try_oracle_sqlserver_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            source_schema=source.schema or src_cfg.get("schema") or src_cfg.get("username") or "",
            dest_schema=destination.schema or dest_cfg.get("schema") or "dbo",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if ora_ss is not None:
            return ora_ss
        return None

    if (
        oracle_family_name(src_n) == "oracle"
        and dest_n in {"iceberg", "apache_iceberg"}
    ):
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        ora_ice = _try_oracle_iceberg_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            source_schema=source.schema or src_cfg.get("schema") or src_cfg.get("username") or "",
            dest_schema=destination.schema or dest_cfg.get("schema") or "default",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if ora_ice is not None:
            return ora_ice
        return None

    if (
        oracle_family_name(src_n) == "oracle"
        and mongo_family_name(dest_n) == "mongodb"
    ):
        if not (is_overwrite_sync(effective_sync) or is_append_sync(effective_sync)):
            return None
        ora_mongo = _try_oracle_mongo_copy_fast_path(
            source_table=source_table,
            dest_table=dest_table,
            mappings=mappings,
            schema=schema,
            src_cfg=src_cfg,
            dest_cfg=dest_cfg,
            dest_type=dest_n,
            source_schema=source.schema or src_cfg.get("schema") or src_cfg.get("username") or "",
            replace_destination=is_overwrite_sync(effective_sync),
        )
        if ora_mongo is not None:
            return ora_mongo
        return None

    if not (
        is_overwrite_sync(effective_sync)
        or is_append_sync(effective_sync)
        or merge_upsert
        or incremental_copy
    ):
        note_copy_decline(
            f"sync mode {effective_sync!r} is not identity COPY (append/overwrite/upsert)"
        )
        return None

    from services.engine_checksum import comparable_column_pairs, engines_comparable

    if not engines_comparable(src_type, dest_type):
        return None

    from services.copy_fast_path import (
        FastPathUnavailable,
        copy_between_postgres,
        pg_pg_copy_enabled,
        source_column_types,
    )

    if not pg_pg_copy_enabled():
        note_copy_decline("PostgreSQL→PostgreSQL COPY disabled (PG_PG_COPY)")
        return None

    # Both sides are described by the source catalog: the destination is created
    # from the source's own declarations, so "identical" is true by construction
    # rather than by comparing two independently resolved spellings.
    try:
        conn = _pg_connect_for_probe(src_cfg)
    except Exception as exc:
        note_copy_decline(f"COPY fast path declined (source probe): {exc}")
        return None
    try:
        with conn.cursor() as cur:
            declared = source_column_types(
                cur,
                source.schema or "public",
                source_table,
                [str(m.get("source") or "") for m in mappings if m.get("source")],
            )
    except Exception as exc:
        note_copy_decline(f"COPY fast path declined (source catalog): {exc}")
        return None
    finally:
        try:
            conn.close()
        except Exception:  # nosec B110 — probe connection only
            pass

    carried = mappings
    if any(
        str(m.get("transform") or "").strip().lower() in _JSON_CAST_TRANSFORMS for m in mappings
    ):
        try:
            live_types = _pg_live_column_types(
                dest_cfg, destination.schema or "public", dest_table
            )
        except Exception as exc:  # noqa: BLE001 - unknown destination keeps the row path
            note_copy_decline(f"COPY fast path declined (destination catalog): {exc}")
            return None
        carried = _jsonb_carry_mappings(mappings, declared, live_types)
    pairs = comparable_column_pairs(carried, declared, declared, engine=src_type)
    if not pairs:
        return None
    # ``comparable_column_pairs`` compared the source against itself above, which
    # proves the mapping is a plain carry but not that the *destination* agrees.
    # The destination is created from these same declarations, so it does.
    try:
        from services.copy_upsert import copy_between_postgres_upsert
        from services.copy_incremental import copy_between_postgres_incremental

        if incremental_copy:
            result = copy_between_postgres_incremental(
                source_cfg=src_cfg,
                source_schema=source.schema or "public",
                source_table=source_table,
                dest_cfg=dest_cfg,
                dest_schema=destination.schema or "public",
                dest_table=dest_table,
                pairs=pairs,
                sync_mode=mode,
                cursor_column=incremental_cursor,
                watermark=incremental_watermark,
                pk_column=incremental_pk,
            )
        else:
            result = (
                copy_between_postgres_upsert(
                    source_cfg=src_cfg,
                    source_schema=source.schema or "public",
                    source_table=source_table,
                    dest_cfg=dest_cfg,
                    dest_schema=destination.schema or "public",
                    dest_table=dest_table,
                    pairs=pairs,
                )
                if merge_upsert
                else copy_between_postgres(
                    source_cfg=src_cfg,
                    source_schema=source.schema or "public",
                    source_table=source_table,
                    dest_cfg=dest_cfg,
                    dest_schema=destination.schema or "public",
                    dest_table=dest_table,
                    pairs=pairs,
                    replace_destination=is_overwrite_sync(effective_sync),
                )
            )
    except FastPathUnavailable as exc:
        note_copy_decline(f"COPY fast path declined: {exc}")
        return None
    except Exception as exc:
        # A refusal here means the copy ran and did not verify, which is a real
        # finding — never silently retry it on the row path and report success.
        logger.warning("COPY fast path failed: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    inc_wm = str((result.source_snapshot or {}).get("incremental_watermark") or "")
    if incremental_copy:
        load_method = (
            "copy_binary_server_to_server_incremental_deduped"
            if mode == "incremental_deduped"
            else "copy_binary_server_to_server_incremental_append"
        )
        sync_label = mode
    elif merge_upsert:
        load_method = "copy_binary_server_to_server_upsert"
        sync_label = "upsert"
    else:
        load_method = "copy_binary_server_to_server"
        sync_label = (
            "full_refresh_overwrite"
            if is_overwrite_sync(effective_sync)
            else "full_refresh_append"
        )
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": load_method,
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "engine_source_checksum": result.source_checksum,
        "engine_target_checksum": result.target_checksum,
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": sync_label,
        # The digest is only comparable because it was read in the same snapshot
        # as the rows, so the snapshot claim travels with the result.
        "source_snapshot": dict(result.source_snapshot or {}),
        # Secondary indexes reproduced after the load — carried, not dropped, so
        # the destination enforces the same rules and reads at the same cost.
        "indexes_carried": list(result.indexes_carried or ()),
        "copy_split": (result.source_snapshot or {}).get("copy_split") or "binary",
        "shard_mode": (result.source_snapshot or {}).get("shard_mode") or "serial",
        "copy_partitions": (result.source_snapshot or {}).get("copy_partitions"),
        "partitions_skipped": (result.source_snapshot or {}).get("partitions_skipped"),
        "partition_proof": list(
            (result.source_snapshot or {}).get("partition_proof") or []
        ),
        "proof_scope": result.proof_scope,
    }
    if insert_copy is False and declared_policy == "upsert" and is_append_sync(effective_sync):
        # Gate-8 judges the staged MERGE by key, as it does the row path's upsert.
        dest_summary["duplicate_policy"] = "upsert"
    if incremental_copy:
        dest_summary["incremental_watermark"] = inc_wm
    proof_line = (
        "Proof: staging COUNT(*) equals filtered source snapshot; dest PK ⋈ staging "
        "equals staging; dest COUNT(*) independently reread."
        if incremental_copy and mode == "incremental_deduped"
        else (
            "Proof: staging COUNT(*) equals filtered source snapshot; dest COUNT(*) "
            "equals dest_before + inserted (watermark boundary rows deduped; non-boundary duplicate PK fails closed)."
            if incremental_copy
            else (
                "Proof: staging COUNT(*) equals source snapshot; dest PK ⋈ staging "
                "equals staging; dest COUNT(*) independently reread."
                if merge_upsert
                else (
                    "Proof: mapped-column checksum inside the source snapshot; "
                    "destination COUNT(*) equals that snapshot."
                )
            )
        )
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if (
        not merge_upsert
        and not incremental_copy
        and dest_summary.get("shard_mode") == "pk"
        and dest_summary.get("partition_proof")
    ):
        proof_line = (
            "Proof: destination COUNT(*) equals source snapshot count; "
            "each PK range dest COUNT matched its source range."
        )
        if skipped == len(dest_summary["partition_proof"]):
            proof_line += f" Resume skipped {skipped} complete range(s) (COUNT only)."
        elif skipped:
            proof_line += f" Resume skipped {skipped} complete range(s)."
    ddl_log = [
        f"COPY {source_table} → {dest_table} "
        f"({result.source_rows:,} rows, binary, server-to-server)",
        proof_line,
    ]
    if result.indexes_carried:
        ddl_log.append(
            f"Carried {len(result.indexes_carried)} secondary index(es) "
            f"after load: {', '.join(result.indexes_carried)}"
        )
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_pg_mysql_copy_fast_path(
    *,
    source: EndpointConfig,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    replace_destination: bool,
    merge_upsert: bool = False,
    incremental_mode: str = "",
    incremental_cursor: str = "",
    incremental_watermark: str | None = None,
    incremental_pk: str = "",
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity PG→MySQL: COPY text + STRICT LOAD DATA. Dest COUNT is the proof."""
    from connectors.mysql_writer import mysql_type
    from services.copy_fast_path import FastPathUnavailable, note_copy_decline
    from services.copy_incremental import COPY_INCREMENTAL_MODES, copy_postgres_to_mysql_incremental
    from services.copy_pg_mysql import (
        copy_postgres_to_mysql,
        mapping_is_plain_carry,
        pg_type_is_load_safe,
    )
    from services.copy_upsert import copy_postgres_to_mysql_upsert

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"PG→MySQL COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    mysql_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if not pg_type_is_load_safe(declared):
            note_copy_decline(
                f"PG→MySQL COPY declined: {source_col} type {declared} is not LOAD DATA safe"
            )
            return None
        pairs.append((source_col, target_col))
        mysql_ddls.append(mysql_type(declared))

    inc_mode = (incremental_mode or "").strip().lower()
    try:
        if inc_mode in COPY_INCREMENTAL_MODES:
            result = copy_postgres_to_mysql_incremental(
                source_cfg=src_cfg,
                source_schema=source.schema or "public",
                source_table=source_table,
                dest_cfg=dest_cfg,
                dest_table=dest_table,
                pairs=pairs,
                mysql_ddls=mysql_ddls,
                sync_mode=inc_mode,
                cursor_column=incremental_cursor,
                watermark=incremental_watermark,
                pk_column=incremental_pk,
            )
        elif merge_upsert:
            result = copy_postgres_to_mysql_upsert(
                source_cfg=src_cfg,
                source_schema=source.schema or "public",
                source_table=source_table,
                dest_cfg=dest_cfg,
                dest_table=dest_table,
                pairs=pairs,
                mysql_ddls=mysql_ddls,
            )
        else:
            result = copy_postgres_to_mysql(
                source_cfg=src_cfg,
                source_schema=source.schema or "public",
                source_table=source_table,
                dest_cfg=dest_cfg,
                dest_table=dest_table,
                pairs=pairs,
                mysql_ddls=mysql_ddls,
                replace_destination=replace_destination,
            )
    except FastPathUnavailable as exc:
        note_copy_decline(f"PG→MySQL COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("PG→MySQL COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    inc_wm = str((result.source_snapshot or {}).get("incremental_watermark") or "")
    if inc_mode in COPY_INCREMENTAL_MODES:
        load_method = (
            "copy_text_pg_to_mysql_load_data_incremental_deduped"
            if inc_mode == "incremental_deduped"
            else "copy_text_pg_to_mysql_load_data_incremental_append"
        )
        sync_label = inc_mode
    elif merge_upsert:
        load_method = "copy_text_pg_to_mysql_load_data_upsert"
        sync_label = "upsert"
    else:
        load_method = "copy_text_pg_to_mysql_load_data"
        sync_label = (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        )
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": load_method,
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": sync_label,
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": dict(result.source_snapshot or {}),
        "copy_workers": int((result.source_snapshot or {}).get("copy_workers") or 1),
        "copy_partitions": (result.source_snapshot or {}).get("copy_partitions"),
        "partitions_skipped": (result.source_snapshot or {}).get("partitions_skipped"),
        "shard_mode": (result.source_snapshot or {}).get("shard_mode"),
        "copy_split": (result.source_snapshot or {}).get("copy_split"),
        "partition_proof": list(
            (result.source_snapshot or {}).get("partition_proof") or []
        ),
    }
    if inc_mode in COPY_INCREMENTAL_MODES:
        dest_summary["incremental_watermark"] = inc_wm
    workers = int((result.source_snapshot or {}).get("copy_workers") or 1)
    shard_mode = (result.source_snapshot or {}).get("shard_mode") or "ctid"
    copy_split = (result.source_snapshot or {}).get("copy_split") or shard_mode
    if inc_mode == "incremental_deduped":
        proof_line = (
            "Proof: staging COUNT(*) equals filtered source snapshot; dest PK ⋈ staging "
            "equals staging; dest COUNT(*) independently reread."
        )
    elif inc_mode == "incremental_append":
        proof_line = (
            "Proof: staging COUNT(*) equals filtered source snapshot; dest COUNT(*) "
            "equals dest_before + inserted (watermark boundary rows deduped; non-boundary duplicate PK fails closed)."
        )
    elif merge_upsert:
        proof_line = (
            "Proof: staging COUNT(*) equals source snapshot; dest PK ⋈ staging "
            "equals staging; dest COUNT(*) independently reread."
        )
    else:
        proof_line = "Proof: destination COUNT(*) equals source snapshot count."
    if (
        not merge_upsert
        and inc_mode not in COPY_INCREMENTAL_MODES
        and shard_mode == "pk"
        and dest_summary.get("partition_proof")
    ):
        skipped = int(dest_summary.get("partitions_skipped") or 0)
        proof_line = (
            "Proof: destination COUNT(*) equals source snapshot count; "
            "each PK range dest COUNT matched its source range."
        )
        if skipped:
            proof_line += f" Resume skipped {skipped} complete range(s)."
    if inc_mode in COPY_INCREMENTAL_MODES:
        load_verb = f"COPY+{inc_mode}"
    elif merge_upsert:
        load_verb = "COPY+upsert"
    else:
        load_verb = "text COPY + STRICT LOAD DATA"
    ddl_log = [
        f"COPY {source_table} → MySQL {dest_table} "
        f"({result.source_rows:,} rows, {load_verb}, "
        f"{workers} worker(s), copy_split={copy_split}, proof={shard_mode})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_pg_sqlserver_copy_fast_path(
    *,
    source: EndpointConfig,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    dest_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity PG→SQL Server: COPY text + fast_executemany. Dest COUNT is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_pg_mysql import mapping_is_plain_carry, pg_type_is_load_safe
    from services.copy_pg_sqlserver import copy_postgres_to_sqlserver
    from services.type_system import ddl_type

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"PG→SQL Server COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    sqlserver_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if not pg_type_is_load_safe(declared):
            note_copy_decline(f"PG→SQL Server COPY declined: {source_col} type {declared} is not COPY-text safe")
            return None
        pairs.append((source_col, target_col))
        sqlserver_ddls.append(
            ddl_type("sqlserver", declared) if declared else "NVARCHAR(MAX)"
        )

    try:
        result = copy_postgres_to_sqlserver(
            source_cfg=src_cfg,
            source_schema=source.schema or "public",
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            sqlserver_ddls=sqlserver_ddls,
            replace_destination=replace_destination,
            dest_schema=dest_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"PG→SQL Server COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("PG→SQL Server COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "copy_text_pg_to_sqlserver_fast_executemany",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": dict(result.source_snapshot or {}),
        "copy_workers": int((result.source_snapshot or {}).get("copy_workers") or 1),
        "copy_partitions": (result.source_snapshot or {}).get("copy_partitions"),
        "partitions_skipped": (result.source_snapshot or {}).get("partitions_skipped"),
        "shard_mode": (result.source_snapshot or {}).get("shard_mode"),
        "copy_split": (result.source_snapshot or {}).get("copy_split"),
        "partition_proof": list(
            (result.source_snapshot or {}).get("partition_proof") or []
        ),
    }
    proof_line = "Proof: destination COUNT(*) equals source snapshot count."
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if dest_summary.get("shard_mode") == "pk" and dest_summary.get("partition_proof"):
        proof_line = (
            "Proof: destination COUNT(*) equals source snapshot count; "
            "each PK range dest COUNT matched its source range."
        )
        if skipped == len(dest_summary["partition_proof"]):
            proof_line += f" Resume skipped {skipped} complete range(s) (COUNT only)."
        elif skipped:
            proof_line += f" Resume skipped {skipped} complete range(s)."
    split = dest_summary.get("copy_split") or "serial"
    ddl_log = [
        f"COPY PostgreSQL {source_table} → SQL Server {dest_table} "
        f"({result.source_rows:,} rows, COPY text + fast_executemany, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_pg_oracle_copy_fast_path(
    *,
    source: EndpointConfig,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    dest_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity PG→Oracle: COPY text + executemany. Dest COUNT is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_pg_mysql import mapping_is_plain_carry, pg_type_is_load_safe
    from services.copy_pg_oracle import copy_postgres_to_oracle
    from services.type_system import ddl_type

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"PG→Oracle COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    oracle_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if not pg_type_is_load_safe(declared):
            note_copy_decline(f"PG→Oracle COPY declined: {source_col} type {declared} is not COPY-text safe")
            return None
        pairs.append((source_col, target_col))
        oracle_ddls.append(
            ddl_type("oracle", declared) if declared else "VARCHAR2(4000)"
        )

    try:
        result = copy_postgres_to_oracle(
            source_cfg=src_cfg,
            source_schema=source.schema or "public",
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            oracle_ddls=oracle_ddls,
            replace_destination=replace_destination,
            dest_schema=dest_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"PG→Oracle COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("PG→Oracle COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "copy_text_pg_to_oracle_executemany",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "empty_string_as_null_cells": snapshot.get("empty_string_as_null_cells") or 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    proof_line = (
        "Proof: destination COUNT(*) equals source snapshot count. "
        "Oracle VARCHAR2 stores empty string as NULL (engine law)."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if dest_summary.get("shard_mode") == "pk" and dest_summary.get("partition_proof"):
        proof_line = (
            "Proof: destination COUNT(*) equals source snapshot count; "
            "each PK range dest COUNT matched its source range. "
            "Oracle VARCHAR2 stores empty string as NULL (engine law)."
        )
        if skipped == len(dest_summary["partition_proof"]):
            proof_line += f" Resume skipped {skipped} complete range(s) (COUNT only)."
        elif skipped:
            proof_line += f" Resume skipped {skipped} complete range(s)."
    split = dest_summary.get("copy_split") or "serial"
    ddl_log = [
        f"COPY PostgreSQL {source_table} → Oracle {dest_table} "
        f"({result.source_rows:,} rows, COPY text + executemany, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_pg_iceberg_copy_fast_path(
    *,
    source: EndpointConfig,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    dest_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity PG→Iceberg: COPY CSV + one snapshot. Dest COUNT is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_pg_iceberg import copy_postgres_to_iceberg
    from services.copy_pg_mysql import mapping_is_plain_carry, pg_type_is_load_safe
    from services.type_system import ddl_type

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"PG→Iceberg COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    iceberg_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if not pg_type_is_load_safe(declared):
            note_copy_decline(f"PG→Iceberg COPY declined: {source_col} type {declared} is not Iceberg COPY-safe")
            return None
        pairs.append((source_col, target_col))
        iceberg_ddls.append(ddl_type("iceberg", declared) if declared else "string")

    try:
        result = copy_postgres_to_iceberg(
            source_cfg=src_cfg,
            source_schema=source.schema or src_cfg.get("schema") or "public",
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            iceberg_ddls=iceberg_ddls,
            replace_destination=replace_destination,
            dest_schema=dest_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"PG→Iceberg COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("PG→Iceberg COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "copy_csv_pg_to_iceberg_snapshot",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "iceberg_write": snapshot.get("iceberg_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("iceberg_write") or "append"
    proof_line = (
        "Proof: Iceberg dest COUNT (file footers) equals source snapshot count. "
        "Not scan().count(). Empty dest is CoW snapshot append, not MERGE INTO."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY {source_table} → Iceberg {dest_table} "
        f"({result.source_rows:,} rows, COPY CSV + {write} snapshot, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_pg_mongo_copy_fast_path(
    *,
    source: EndpointConfig,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity PG→Mongo: COPY text + insert_many. Dest count_documents is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_pg_mongo import copy_postgres_to_mongo, pg_mongo_type_is_copy_safe
    from services.copy_pg_mysql import mapping_is_plain_carry

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"PG→Mongo COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    mongo_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not pg_mongo_type_is_copy_safe(declared):
            note_copy_decline(f"PG→Mongo COPY declined: {source_col} type {declared} is not Mongo COPY-safe")
            return None
        pairs.append((source_col, target_col))
        mongo_ddls.append(declared or "TEXT")

    try:
        result = copy_postgres_to_mongo(
            source_cfg=src_cfg,
            source_schema=source.schema or src_cfg.get("schema") or "public",
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            mongo_ddls=mongo_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"PG→Mongo COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("PG→Mongo COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "copy_text_pg_insert_many_mongo",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "mongo_write": snapshot.get("mongo_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("mongo_write") or "insert"
    proof_line = (
        "Proof: Mongo dest count_documents equals source snapshot count. "
        "Not estimatedDocumentCount. Empty dest is insert_many, not upsert."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY {source_table} → MongoDB {dest_table} "
        f"({result.source_rows:,} rows, COPY text + {write} insert_many, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_pg_sqlite_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    source_schema: str,
    replace_destination: bool,
    incremental_mode: str = "",
    incremental_cursor: str = "",
    incremental_watermark: str | None = None,
    incremental_pk: str = "",
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity PG→SQLite: COPY text + executemany. Dest COUNT is the proof."""
    from services.copy_fast_path import FastPathUnavailable, note_copy_decline
    from services.copy_incremental import (
        COPY_INCREMENTAL_MODES,
        copy_postgres_to_sqlite_incremental,
    )
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_pg_sqlite import copy_postgres_to_sqlite, pg_sqlite_type_is_copy_safe
    from services.copy_sqlite_common import sqlite_type_is_copy_safe

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"PostgreSQL→SQLite COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    sqlite_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not pg_sqlite_type_is_copy_safe(declared):
            note_copy_decline(
                f"PostgreSQL→SQLite COPY declined: {source_col} type {declared} is not COPY-safe"
            )
            return None
        sqlite_ddl = declared or "TEXT"
        if not sqlite_type_is_copy_safe(sqlite_ddl):
            note_copy_decline(
                f"PostgreSQL→SQLite COPY declined: dest {target_col} type {sqlite_ddl} is not SQLite COPY-safe"
            )
            return None
        pairs.append((source_col, target_col))
        sqlite_ddls.append(sqlite_ddl)

    inc_mode = (incremental_mode or "").strip().lower()
    try:
        if inc_mode in COPY_INCREMENTAL_MODES:
            result = copy_postgres_to_sqlite_incremental(
                source_cfg=src_cfg,
                source_schema=source_schema,
                source_table=source_table,
                dest_cfg=dest_cfg,
                dest_table=dest_table,
                pairs=pairs,
                sqlite_ddls=sqlite_ddls,
                sync_mode=inc_mode,
                cursor_column=incremental_cursor,
                watermark=incremental_watermark,
                pk_column=incremental_pk,
            )
        else:
            result = copy_postgres_to_sqlite(
                source_cfg=src_cfg,
                source_schema=source_schema,
                source_table=source_table,
                dest_cfg=dest_cfg,
                dest_table=dest_table,
                pairs=pairs,
                sqlite_ddls=sqlite_ddls,
                replace_destination=replace_destination,
            )
    except FastPathUnavailable as exc:
        note_copy_decline(f"PostgreSQL→SQLite COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("PostgreSQL→SQLite COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    inc_wm = str(snapshot.get("incremental_watermark") or "")
    if inc_mode in COPY_INCREMENTAL_MODES:
        load_method = (
            "copy_text_pg_executemany_sqlite_incremental_deduped"
            if inc_mode == "incremental_deduped"
            else "copy_text_pg_executemany_sqlite_incremental_append"
        )
        sync_label = inc_mode
    else:
        load_method = "copy_text_pg_executemany_sqlite"
        sync_label = (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        )
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": load_method,
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": sync_label,
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "sqlite_write": snapshot.get("sqlite_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    if inc_mode in COPY_INCREMENTAL_MODES:
        dest_summary["incremental_watermark"] = inc_wm
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("sqlite_write") or "insert"
    if inc_mode == "incremental_deduped":
        proof_line = (
            "Proof: staging COUNT(*) equals filtered source snapshot; dest PK ⋈ staging "
            "equals staging; dest COUNT(*) independently reread. DATE lands as TEXT."
        )
    elif inc_mode == "incremental_append":
        proof_line = (
            "Proof: staging COUNT(*) equals filtered source snapshot; dest COUNT(*) "
            "equals dest_before + inserted (watermark boundary rows deduped; non-boundary duplicate PK fails closed). DATE lands as TEXT."
        )
    else:
        proof_line = (
            "Proof: SQLite dest COUNT(*) equals source snapshot COUNT(*). "
            "Not .import. Empty dest is insert, not upsert. DATE lands as TEXT."
        )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if inc_mode not in COPY_INCREMENTAL_MODES and split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    load_verb = (
        f"COPY+{inc_mode}"
        if inc_mode in COPY_INCREMENTAL_MODES
        else f"COPY text + {write} executemany"
    )
    ddl_log = [
        f"COPY PostgreSQL {source_table} → SQLite {dest_table} "
        f"({result.source_rows:,} rows, {load_verb}, copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_pg_s3_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    source_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity PG→S3: COPY CSV + upload_file. Dest artifact COUNT is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_pg_s3 import copy_postgres_to_s3, pg_s3_type_is_copy_safe

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"PostgreSQL→S3 COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    s3_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not pg_s3_type_is_copy_safe(declared):
            note_copy_decline(f"PostgreSQL→S3 COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        s3_ddls.append(declared or "TEXT")

    try:
        result = copy_postgres_to_s3(
            source_cfg=src_cfg,
            source_schema=source_schema,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            s3_ddls=s3_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"PostgreSQL→S3 COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("PostgreSQL→S3 COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": snapshot.get("s3_key") or dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "copy_csv_pg_upload_s3",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "s3_write": snapshot.get("s3_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("s3_write") or "insert"
    proof_line = (
        "Proof: S3 dest artifact COUNT equals source snapshot COUNT(*). "
        "Not aws s3 cp. Empty dest is PUT, not upsert. CSV HEADER is not a dest row."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY PostgreSQL {source_table} → S3 {dest_table} "
        f"({result.source_rows:,} rows, COPY CSV + {write} upload, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_iceberg_pg_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    source_schema: str,
    dest_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity Iceberg→PG: snapshot Parquet + COPY FROM STDIN. Dest COUNT is the proof."""
    from connectors.postgresql_writer import pg_type
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_iceberg_pg import copy_iceberg_to_postgres, iceberg_type_is_copy_safe
    from services.copy_pg_mysql import mapping_is_plain_carry, pg_type_is_load_safe

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"Iceberg→PG COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    pg_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not (
            pg_type_is_load_safe(declared) or iceberg_type_is_copy_safe(declared)
        ):
            note_copy_decline(f"Iceberg→PG COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        pg_ddls.append(pg_type(declared) if declared else "TEXT")

    try:
        result = copy_iceberg_to_postgres(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_schema=dest_schema or "public",
            dest_table=dest_table,
            pairs=pairs,
            pg_ddls=pg_ddls,
            replace_destination=replace_destination,
            source_schema=source_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"Iceberg→PG COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("Iceberg→PG COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "iceberg_parquet_copy_from_stdin_pg",
        "source_row_count": result.source_rows,
        "source_row_count_source": "iceberg_file_footers",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "iceberg_read": snapshot.get("iceberg_read"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    proof_line = (
        "Proof: destination COUNT(*) equals Iceberg source footer COUNT. "
        "Not scan().count()."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY Iceberg {source_table} → PostgreSQL {dest_table} "
        f"({result.source_rows:,} rows, snapshot Parquet + COPY FROM STDIN, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_iceberg_mysql_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    source_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity Iceberg→MySQL: snapshot Parquet + STRICT LOAD DATA. Dest COUNT is the proof."""
    from connectors.mysql_writer import mysql_type
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_iceberg_mysql import copy_iceberg_to_mysql
    from services.copy_iceberg_pg import iceberg_type_is_copy_safe
    from services.copy_mysql_pg import mysql_type_is_copy_safe
    from services.copy_pg_mysql import mapping_is_plain_carry

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"Iceberg→MySQL COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    mysql_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not (
            mysql_type_is_copy_safe(declared) or iceberg_type_is_copy_safe(declared)
        ):
            note_copy_decline(f"Iceberg→MySQL COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        mysql_ddls.append(mysql_type(declared) if declared else "TEXT")

    try:
        result = copy_iceberg_to_mysql(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            mysql_ddls=mysql_ddls,
            replace_destination=replace_destination,
            source_schema=source_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"Iceberg→MySQL COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("Iceberg→MySQL COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "iceberg_parquet_load_data_mysql",
        "source_row_count": result.source_rows,
        "source_row_count_source": "iceberg_file_footers",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "iceberg_read": snapshot.get("iceberg_read"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    proof_line = (
        "Proof: destination COUNT(*) equals Iceberg source footer COUNT. "
        "Not scan().count()."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY Iceberg {source_table} → MySQL {dest_table} "
        f"({result.source_rows:,} rows, snapshot Parquet + STRICT LOAD DATA, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_iceberg_sqlserver_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    source_schema: str,
    dest_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity Iceberg→SQL Server: snapshot Parquet + fast_executemany. Dest COUNT is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_iceberg_pg import iceberg_type_is_copy_safe
    from services.copy_iceberg_sqlserver import copy_iceberg_to_sqlserver
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_sqlserver_pg import sqlserver_type_is_copy_safe
    from services.type_system import ddl_type

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"Iceberg→SQL Server COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    sqlserver_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not (
            sqlserver_type_is_copy_safe(declared) or iceberg_type_is_copy_safe(declared)
        ):
            note_copy_decline(f"Iceberg→SQL Server COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        sqlserver_ddls.append(
            ddl_type("sqlserver", declared) if declared else "NVARCHAR(MAX)"
        )

    try:
        result = copy_iceberg_to_sqlserver(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            sqlserver_ddls=sqlserver_ddls,
            replace_destination=replace_destination,
            source_schema=source_schema,
            dest_schema=dest_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"Iceberg→SQL Server COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("Iceberg→SQL Server COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "iceberg_parquet_fast_executemany_sqlserver",
        "source_row_count": result.source_rows,
        "source_row_count_source": "iceberg_file_footers",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "iceberg_read": snapshot.get("iceberg_read"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    proof_line = (
        "Proof: destination COUNT(*) equals Iceberg source footer COUNT. "
        "Not scan().count()."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY Iceberg {source_table} → SQL Server {dest_table} "
        f"({result.source_rows:,} rows, snapshot Parquet + fast_executemany, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_iceberg_oracle_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    source_schema: str,
    dest_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity Iceberg→Oracle: snapshot Parquet + executemany. Dest COUNT is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_iceberg_oracle import copy_iceberg_to_oracle
    from services.copy_iceberg_pg import iceberg_type_is_copy_safe
    from services.copy_oracle_pg import oracle_type_is_copy_safe
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.type_system import ddl_type

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"Iceberg→Oracle COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    oracle_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not (
            iceberg_type_is_copy_safe(declared) or oracle_type_is_copy_safe(declared)
        ):
            note_copy_decline(f"Iceberg→Oracle COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        oracle_ddls.append(
            ddl_type("oracle", declared) if declared else "VARCHAR2(4000)"
        )

    try:
        result = copy_iceberg_to_oracle(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            oracle_ddls=oracle_ddls,
            replace_destination=replace_destination,
            source_schema=source_schema,
            dest_schema=dest_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"Iceberg→Oracle COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("Iceberg→Oracle COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "iceberg_parquet_executemany_oracle",
        "source_row_count": result.source_rows,
        "source_row_count_source": "iceberg_file_footers",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "empty_string_as_null_cells": snapshot.get("empty_string_as_null_cells") or 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "iceberg_read": snapshot.get("iceberg_read"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    proof_line = (
        "Proof: destination COUNT(*) equals Iceberg source footer COUNT. "
        "Not scan().count()."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    empty_cells = int(dest_summary.get("empty_string_as_null_cells") or 0)
    if empty_cells:
        proof_line += (
            f" Oracle VARCHAR2 stored {empty_cells} empty string(s) as NULL "
            "(engine law, not a row drop)."
        )
    ddl_log = [
        f"COPY Iceberg {source_table} → Oracle {dest_table} "
        f"({result.source_rows:,} rows, snapshot Parquet + executemany, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_iceberg_mongo_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    source_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity Iceberg→Mongo: snapshot Parquet + insert_many. Dest count_documents is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_iceberg_mongo import (
        copy_iceberg_to_mongo,
        iceberg_mongo_type_is_copy_safe,
    )
    from services.copy_pg_mysql import mapping_is_plain_carry

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"Iceberg→Mongo COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    mongo_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not iceberg_mongo_type_is_copy_safe(declared):
            note_copy_decline(f"Iceberg→Mongo COPY declined: {source_col} type {declared} is not Mongo COPY-safe")
            return None
        pairs.append((source_col, target_col))
        mongo_ddls.append(declared or "string")

    try:
        result = copy_iceberg_to_mongo(
            source_cfg=src_cfg,
            source_schema=source_schema,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            mongo_ddls=mongo_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"Iceberg→Mongo COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("Iceberg→Mongo COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "iceberg_parquet_insert_many_mongo",
        "source_row_count": result.source_rows,
        "source_row_count_source": "iceberg_file_footers",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "iceberg_read": snapshot.get("iceberg_read"),
        "mongo_write": snapshot.get("mongo_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("mongo_write") or "insert"
    proof_line = (
        "Proof: Mongo dest count_documents equals Iceberg source footer COUNT. "
        "Not scan().count(). Not estimatedDocumentCount. Empty dest is insert_many, not upsert."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY Iceberg {source_table} → MongoDB {dest_table} "
        f"({result.source_rows:,} rows, snapshot Parquet + {write} insert_many, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_iceberg_sqlite_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    source_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity Iceberg→SQLite: snapshot Parquet + executemany. Dest COUNT(*) before commit is the proof."""
    from connectors.sqlite_writer import sqlite_type
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_iceberg_pg import iceberg_type_is_copy_safe
    from services.copy_iceberg_sqlite import copy_iceberg_to_sqlite
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_sqlite_common import sqlite_type_is_copy_safe

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"Iceberg→SQLite COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    sqlite_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not iceberg_type_is_copy_safe(declared):
            note_copy_decline(f"Iceberg→SQLite COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        dest_ddl = sqlite_type(declared) if declared else "TEXT"
        if not sqlite_type_is_copy_safe(dest_ddl):
            note_copy_decline(f"Iceberg→SQLite COPY declined: dest {target_col} type {dest_ddl} is not SQLite COPY-safe")
            return None
        pairs.append((source_col, target_col))
        sqlite_ddls.append(dest_ddl)

    try:
        result = copy_iceberg_to_sqlite(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            sqlite_ddls=sqlite_ddls,
            replace_destination=replace_destination,
            source_schema=source_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"Iceberg→SQLite COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("Iceberg→SQLite COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "iceberg_parquet_executemany_sqlite",
        "source_row_count": result.source_rows,
        "source_row_count_source": "iceberg_file_footers",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "iceberg_read": snapshot.get("iceberg_read"),
        "sqlite_write": snapshot.get("sqlite_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("sqlite_write") or "insert"
    proof_line = (
        "Proof: SQLite dest COUNT(*) equals Iceberg source footer COUNT. "
        "Not scan().count(). Empty dest is INSERT, not upsert / .import / MERGE INTO."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY Iceberg {source_table} → SQLite {dest_table} "
        f"({result.source_rows:,} rows, snapshot Parquet + {write} executemany, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_iceberg_s3_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    source_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity Iceberg→S3: snapshot Parquet + CSV upload. Dest artifact COUNT is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_iceberg_pg import iceberg_type_is_copy_safe
    from services.copy_iceberg_s3 import copy_iceberg_to_s3
    from services.copy_pg_mysql import mapping_is_plain_carry

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"Iceberg→S3 COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    s3_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not iceberg_type_is_copy_safe(declared):
            note_copy_decline(f"Iceberg→S3 COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        s3_ddls.append(declared or "string")

    try:
        result = copy_iceberg_to_s3(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            s3_ddls=s3_ddls,
            replace_destination=replace_destination,
            source_schema=source_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"Iceberg→S3 COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("Iceberg→S3 COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "iceberg_parquet_upload_s3",
        "source_row_count": result.source_rows,
        "source_row_count_source": "iceberg_file_footers",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "iceberg_read": snapshot.get("iceberg_read"),
        "s3_write": snapshot.get("s3_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("s3_write") or "insert"
    proof_line = (
        "Proof: S3 dest artifact COUNT equals Iceberg source footer COUNT. "
        "Not scan().count() / ListObjects / PUT ack. Empty dest is upload, not aws s3 cp / MERGE INTO."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY Iceberg {source_table} → S3 {dest_table} "
        f"({result.source_rows:,} rows, snapshot Parquet + {write} CSV upload, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_iceberg_iceberg_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    source_schema: str,
    dest_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity Iceberg→Iceberg: snapshot Parquet + CoW snapshot. Dest footer COUNT is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_iceberg_iceberg import copy_iceberg_to_iceberg
    from services.copy_iceberg_pg import iceberg_type_is_copy_safe
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.type_system import ddl_type

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"Iceberg→Iceberg COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    iceberg_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not iceberg_type_is_copy_safe(declared):
            note_copy_decline(f"Iceberg→Iceberg COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        iceberg_ddls.append(ddl_type("iceberg", declared) if declared else "string")

    try:
        result = copy_iceberg_to_iceberg(
            source_cfg=src_cfg,
            source_schema=source_schema,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            dest_schema=dest_schema,
            pairs=pairs,
            iceberg_ddls=iceberg_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"Iceberg→Iceberg COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("Iceberg→Iceberg COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "iceberg_snapshot_parquet_cow_iceberg",
        "source_row_count": result.source_rows,
        "source_row_count_source": "iceberg_file_footers",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "iceberg_read": snapshot.get("iceberg_read"),
        "iceberg_write": snapshot.get("iceberg_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("iceberg_write") or "append"
    proof_line = (
        "Proof: Iceberg dest footer COUNT equals Iceberg source footer COUNT. "
        "Not scan().count(). Not MERGE INTO. Empty dest is CoW append. "
        "Source files are not shared with dest."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY Iceberg {source_table} → Iceberg {dest_table} "
        f"({result.source_rows:,} rows, snapshot Parquet + {write} snapshot, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_sqlite_sqlite_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    replace_destination: bool,
    incremental_mode: str = "",
    incremental_cursor: str = "",
    incremental_watermark: str | None = None,
    incremental_pk: str = "",
    incremental_key: str = "",
    job_id: str | None = None,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity SQLite→SQLite: ATTACH + INSERT SELECT. Dest COUNT is the proof."""
    from services.copy_fast_path import (
        FastPathUnavailable,
        copy_ledger_key,
        note_copy_decline,
    )
    from services.copy_incremental import COPY_INCREMENTAL_MODES, copy_sqlite_to_sqlite_incremental
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_sqlite_common import sqlite_type_is_copy_safe
    from services.copy_sqlite_sqlite import copy_sqlite_to_sqlite
    from services.source_reread import should_reread_source

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"SQLite→SQLite COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    sqlite_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not sqlite_type_is_copy_safe(declared):
            note_copy_decline(
                f"SQLite→SQLite COPY declined: {source_col} type {declared} is not COPY-safe"
            )
            return None
        pairs.append((source_col, target_col))
        sqlite_ddls.append(declared or "TEXT")

    inc_mode = (incremental_mode or "").strip().lower()
    if (
        inc_mode == "incremental_deduped"
        and incremental_key
        and incremental_cursor
        and should_reread_source(
            src_type="sqlite", dest_type="sqlite", incremental=True
        )
    ):
        # M3 — a keyed incremental can earn an independent bounded-window
        # source re-read and a key-scoped destination digest on the row path
        # (verified / full_checksum). This COPY's proof is a key-existence
        # join (pk_join_count) — cardinality only, so its verdict can never
        # pass 'partial'. Take the row path where real verification exists.
        note_copy_decline(
            "SQLite→SQLite COPY declined: keyed incremental takes the row "
            "path so Gate-8 can independently re-read the bounded window"
        )
        return None
    try:
        if inc_mode in COPY_INCREMENTAL_MODES:
            result = copy_sqlite_to_sqlite_incremental(
                source_cfg=src_cfg,
                source_table=source_table,
                dest_cfg=dest_cfg,
                dest_table=dest_table,
                pairs=pairs,
                sqlite_ddls=sqlite_ddls,
                sync_mode=inc_mode,
                cursor_column=incremental_cursor,
                watermark=incremental_watermark,
                pk_column=incremental_pk,
            )
        else:
            result = copy_sqlite_to_sqlite(
                source_cfg=src_cfg,
                source_table=source_table,
                dest_cfg=dest_cfg,
                dest_table=dest_table,
                pairs=pairs,
                sqlite_ddls=sqlite_ddls,
                replace_destination=replace_destination,
                ledger=copy_ledger_key(job_id, dest_table),
            )
    except FastPathUnavailable as exc:
        note_copy_decline(f"SQLite→SQLite COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("SQLite→SQLite COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    inc_wm = str(snapshot.get("incremental_watermark") or "")
    if inc_mode in COPY_INCREMENTAL_MODES:
        load_method = (
            "attach_insert_select_sqlite_incremental_deduped"
            if inc_mode == "incremental_deduped"
            else "attach_insert_select_sqlite_incremental_append"
        )
        sync_label = inc_mode
    else:
        load_method = "attach_insert_select_sqlite"
        sync_label = (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        )
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": load_method,
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": sync_label,
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "sqlite_read": snapshot.get("sqlite_read"),
        "sqlite_write": snapshot.get("sqlite_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    if inc_mode in COPY_INCREMENTAL_MODES:
        dest_summary["incremental_watermark"] = inc_wm
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("sqlite_write") or "insert"
    if inc_mode == "incremental_deduped":
        proof_line = (
            "Proof: staging COUNT(*) equals filtered source snapshot; dest PK ⋈ staging "
            "equals staging; dest COUNT(*) independently reread."
        )
    elif inc_mode == "incremental_append":
        proof_line = (
            "Proof: staging COUNT(*) equals filtered source snapshot; dest COUNT(*) "
            "equals dest_before + inserted (watermark boundary rows deduped; non-boundary duplicate PK fails closed)."
        )
    else:
        proof_line = (
            "Proof: SQLite dest COUNT(*) equals source COUNT(*). "
            "Not .dump / .import. Empty dest is INSERT SELECT, not upsert."
        )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if (
        inc_mode not in COPY_INCREMENTAL_MODES
        and split == "skip"
        and skipped
    ):
        proof_line += " Resume skipped complete dest (COUNT only)."
    load_verb = (
        f"COPY+{inc_mode}" if inc_mode in COPY_INCREMENTAL_MODES else f"ATTACH + {write} INSERT SELECT"
    )
    ddl_log = [
        f"COPY SQLite {source_table} → SQLite {dest_table} "
        f"({result.source_rows:,} rows, {load_verb}, copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_sqlite_pg_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    dest_schema: str,
    replace_destination: bool,
    incremental_mode: str = "",
    incremental_cursor: str = "",
    incremental_watermark: str | None = None,
    incremental_pk: str = "",
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity SQLite→PG: SELECT + COPY FROM STDIN. Dest COUNT is the proof."""
    from connectors.postgresql_writer import pg_type
    from services.copy_fast_path import FastPathUnavailable, note_copy_decline
    from services.copy_incremental import (
        COPY_INCREMENTAL_MODES,
        copy_sqlite_to_postgres_incremental,
    )
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_sqlite_common import sqlite_pg_type_is_copy_safe
    from services.copy_sqlite_pg import copy_sqlite_to_postgres

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"SQLite→PG COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    pg_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not sqlite_pg_type_is_copy_safe(declared):
            note_copy_decline(
                f"SQLite→PG COPY declined: {source_col} type {declared} is not COPY-safe"
            )
            return None
        pairs.append((source_col, target_col))
        pg_ddls.append(pg_type(copy_create_carrier(item, declared)) if declared else "TEXT")

    inc_mode = (incremental_mode or "").strip().lower()
    try:
        if inc_mode in COPY_INCREMENTAL_MODES:
            result = copy_sqlite_to_postgres_incremental(
                source_cfg=src_cfg,
                source_table=source_table,
                dest_cfg=dest_cfg,
                dest_schema=dest_schema,
                dest_table=dest_table,
                pairs=pairs,
                pg_ddls=pg_ddls,
                sync_mode=inc_mode,
                cursor_column=incremental_cursor,
                watermark=incremental_watermark,
                pk_column=incremental_pk,
            )
        else:
            result = copy_sqlite_to_postgres(
                source_cfg=src_cfg,
                source_table=source_table,
                dest_cfg=dest_cfg,
                dest_schema=dest_schema,
                dest_table=dest_table,
                pairs=pairs,
                pg_ddls=pg_ddls,
                replace_destination=replace_destination,
            )
    except FastPathUnavailable as exc:
        note_copy_decline(f"SQLite→PG COPY declined: {exc}")
        note_copy_decline(f"SQLite→PG COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("SQLite→PG COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    inc_wm = str(snapshot.get("incremental_watermark") or "")
    if inc_mode in COPY_INCREMENTAL_MODES:
        load_method = (
            "select_sqlite_copy_from_stdin_pg_incremental_deduped"
            if inc_mode == "incremental_deduped"
            else "select_sqlite_copy_from_stdin_pg_incremental_append"
        )
        sync_label = inc_mode
    else:
        load_method = "select_sqlite_copy_from_stdin_pg"
        sync_label = (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        )
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": load_method,
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": sync_label,
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "sqlite_read": snapshot.get("sqlite_read"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    if inc_mode in COPY_INCREMENTAL_MODES:
        dest_summary["incremental_watermark"] = inc_wm
    split = dest_summary.get("copy_split") or "serial"
    if inc_mode == "incremental_deduped":
        proof_line = (
            "Proof: staging COUNT(*) equals filtered source snapshot; dest PK ⋈ staging "
            "equals staging; dest COUNT(*) independently reread. Naive ISO DATETIME "
            "is COPY-safe; unix-epoch, tz-aware, and date-only cells decline."
        )
    elif inc_mode == "incremental_append":
        proof_line = (
            "Proof: staging COUNT(*) equals filtered source snapshot; dest COUNT(*) "
            "equals dest_before + inserted (watermark boundary rows deduped; non-boundary duplicate PK fails closed). Naive ISO DATETIME "
            "is COPY-safe; unix-epoch, tz-aware, and date-only cells decline."
        )
    else:
        proof_line = (
            "Proof: PostgreSQL dest COUNT(*) equals SQLite source COUNT(*). "
            "Not .dump. Empty dest is COPY FROM STDIN, not upsert."
        )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if inc_mode not in COPY_INCREMENTAL_MODES and split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    load_verb = (
        f"COPY+{inc_mode}" if inc_mode in COPY_INCREMENTAL_MODES else "SELECT + COPY FROM STDIN"
    )
    ddl_log = [
        f"COPY SQLite {source_table} → PostgreSQL {dest_table} "
        f"({result.source_rows:,} rows, {load_verb}, copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_sqlite_s3_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity SQLite→S3: SELECT CSV + upload_file. Dest artifact COUNT is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_sqlite_s3 import copy_sqlite_to_s3, sqlite_s3_type_is_copy_safe

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"SQLite→S3 COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    s3_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not sqlite_s3_type_is_copy_safe(declared):
            note_copy_decline(f"SQLite→S3 COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        s3_ddls.append(declared or "TEXT")

    try:
        result = copy_sqlite_to_s3(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            s3_ddls=s3_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"SQLite→S3 COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("SQLite→S3 COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": snapshot.get("s3_key") or dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "select_sqlite_upload_s3",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "sqlite_read": snapshot.get("sqlite_read"),
        "s3_write": snapshot.get("s3_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("s3_write") or "insert"
    proof_line = (
        "Proof: S3 dest artifact COUNT equals SQLite source COUNT(*). "
        "Not aws s3 cp / .dump. Empty dest is PUT, not upsert. CSV HEADER is not a dest row."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY SQLite {source_table} → S3 {dest_table} "
        f"({result.source_rows:,} rows, SELECT CSV + {write} upload, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_sqlite_mongo_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity SQLite→Mongo: SELECT fetchmany + insert_many. Dest count_documents is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_sqlite_mongo import copy_sqlite_to_mongo, sqlite_mongo_type_is_copy_safe

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"SQLite→Mongo COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    mongo_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not sqlite_mongo_type_is_copy_safe(declared):
            note_copy_decline(f"SQLite→Mongo COPY declined: {source_col} type {declared} is not Mongo COPY-safe")
            return None
        pairs.append((source_col, target_col))
        mongo_ddls.append(declared or "TEXT")

    try:
        result = copy_sqlite_to_mongo(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            mongo_ddls=mongo_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"SQLite→Mongo COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("SQLite→Mongo COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "select_sqlite_insert_many_mongo",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "sqlite_read": snapshot.get("sqlite_read"),
        "mongo_write": snapshot.get("mongo_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("mongo_write") or "insert"
    proof_line = (
        "Proof: Mongo dest count_documents equals SQLite source COUNT(*). "
        "Not estimatedDocumentCount. Not mongoimport / .dump. Empty dest is insert_many, not upsert."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY SQLite {source_table} → MongoDB {dest_table} "
        f"({result.source_rows:,} rows, SELECT + {write} insert_many, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_sqlite_mysql_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    replace_destination: bool,
    incremental_mode: str = "",
    incremental_cursor: str = "",
    incremental_watermark: str | None = None,
    incremental_pk: str = "",
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity SQLite→MySQL: SELECT TSV + STRICT LOAD DATA. Dest COUNT(*) before commit is the proof."""
    from connectors.mysql_writer import mysql_type
    from services.copy_fast_path import FastPathUnavailable, note_copy_decline
    from services.copy_incremental import (
        COPY_INCREMENTAL_MODES,
        copy_sqlite_to_mysql_incremental,
    )
    from services.copy_mysql_pg import mysql_type_is_copy_safe
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_sqlite_mysql import copy_sqlite_to_mysql, sqlite_mysql_type_is_copy_safe

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"SQLite→MySQL COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    mysql_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not sqlite_mysql_type_is_copy_safe(declared):
            note_copy_decline(
                f"SQLite→MySQL COPY declined: {source_col} type {declared} is not MySQL COPY-safe"
            )
            return None
        dest_ddl = mysql_type(declared) if declared else "TEXT"
        if not mysql_type_is_copy_safe(dest_ddl):
            note_copy_decline(
                f"SQLite→MySQL COPY declined: dest {target_col} type {dest_ddl} is not LOAD DATA safe"
            )
            return None
        pairs.append((source_col, target_col))
        mysql_ddls.append(dest_ddl)

    inc_mode = (incremental_mode or "").strip().lower()
    try:
        if inc_mode in COPY_INCREMENTAL_MODES:
            result = copy_sqlite_to_mysql_incremental(
                source_cfg=src_cfg,
                source_table=source_table,
                dest_cfg=dest_cfg,
                dest_table=dest_table,
                pairs=pairs,
                mysql_ddls=mysql_ddls,
                sync_mode=inc_mode,
                cursor_column=incremental_cursor,
                watermark=incremental_watermark,
                pk_column=incremental_pk,
            )
        else:
            result = copy_sqlite_to_mysql(
                source_cfg=src_cfg,
                source_table=source_table,
                dest_cfg=dest_cfg,
                dest_table=dest_table,
                pairs=pairs,
                mysql_ddls=mysql_ddls,
                replace_destination=replace_destination,
            )
    except FastPathUnavailable as exc:
        note_copy_decline(f"SQLite→MySQL COPY declined: {exc}")
        note_copy_decline(f"SQLite→MySQL COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("SQLite→MySQL COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    inc_wm = str(snapshot.get("incremental_watermark") or "")
    if inc_mode in COPY_INCREMENTAL_MODES:
        load_method = (
            "select_sqlite_load_data_mysql_incremental_deduped"
            if inc_mode == "incremental_deduped"
            else "select_sqlite_load_data_mysql_incremental_append"
        )
        sync_label = inc_mode
    else:
        load_method = "select_sqlite_load_data_mysql"
        sync_label = (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        )
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": load_method,
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": sync_label,
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "sqlite_read": snapshot.get("sqlite_read"),
        "load_data": snapshot.get("load_data"),
        "mysql_write": snapshot.get("mysql_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    if inc_mode in COPY_INCREMENTAL_MODES:
        dest_summary["incremental_watermark"] = inc_wm
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("mysql_write") or "insert"
    if inc_mode == "incremental_deduped":
        proof_line = (
            "Proof: staging COUNT(*) equals filtered source snapshot; dest PK ⋈ staging "
            "equals staging; dest COUNT(*) independently reread. Naive ISO DATETIME "
            "is COPY-safe; unix-epoch, tz-aware, and date-only cells decline."
        )
    elif inc_mode == "incremental_append":
        proof_line = (
            "Proof: staging COUNT(*) equals filtered source snapshot; dest COUNT(*) "
            "equals dest_before + inserted (watermark boundary rows deduped; non-boundary duplicate PK fails closed). Naive ISO DATETIME "
            "is COPY-safe; unix-epoch, tz-aware, and date-only cells decline."
        )
    else:
        proof_line = (
            "Proof: MySQL dest COUNT(*) equals SQLite source COUNT(*). "
            "Not .dump / sqlldr. Empty dest is STRICT LOAD DATA, not upsert."
        )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if inc_mode not in COPY_INCREMENTAL_MODES and split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    load_verb = (
        f"COPY+{inc_mode}"
        if inc_mode in COPY_INCREMENTAL_MODES
        else f"SELECT TSV + {write} LOAD DATA"
    )
    ddl_log = [
        f"COPY SQLite {source_table} → MySQL {dest_table} "
        f"({result.source_rows:,} rows, {load_verb}, copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_sqlite_iceberg_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    dest_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity SQLite→Iceberg: SELECT CSV + snapshot. Dest footer COUNT is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_iceberg_pg import iceberg_type_is_copy_safe
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_sqlite_iceberg import (
        copy_sqlite_to_iceberg,
        sqlite_iceberg_type_is_copy_safe,
    )
    from services.type_system import ddl_type

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"SQLite→Iceberg COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    iceberg_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not sqlite_iceberg_type_is_copy_safe(declared):
            note_copy_decline(f"SQLite→Iceberg COPY declined: {source_col} type {declared} is not Iceberg COPY-safe")
            return None
        iceberg_ddl = ddl_type("iceberg", declared) if declared else "string"
        if iceberg_ddl and not iceberg_type_is_copy_safe(iceberg_ddl):
            note_copy_decline(f"SQLite→Iceberg COPY declined: dest {target_col} type {iceberg_ddl} is not Iceberg COPY-safe")
            return None
        pairs.append((source_col, target_col))
        iceberg_ddls.append(iceberg_ddl)

    try:
        result = copy_sqlite_to_iceberg(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            iceberg_ddls=iceberg_ddls,
            replace_destination=replace_destination,
            dest_schema=dest_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"SQLite→Iceberg COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("SQLite→Iceberg COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "select_sqlite_csv_iceberg_snapshot",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "sqlite_read": snapshot.get("sqlite_read"),
        "iceberg_write": snapshot.get("iceberg_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("iceberg_write") or "append"
    proof_line = (
        "Proof: Iceberg dest COUNT (file footers) equals SQLite source COUNT(*). "
        "Not scan().count(). Empty dest is CoW snapshot append, not MERGE INTO."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY SQLite {source_table} → Iceberg {dest_table} "
        f"({result.source_rows:,} rows, SELECT CSV + {write} snapshot, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_sqlite_sqlserver_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    dest_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity SQLite→SQL Server: SELECT + fast_executemany. Dest COUNT(*) is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_sqlserver_pg import sqlserver_type_is_copy_safe
    from services.copy_sqlite_sqlserver import (
        copy_sqlite_to_sqlserver,
        sqlite_sqlserver_type_is_copy_safe,
    )
    from services.type_system import ddl_type

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"SQLite→SQL Server COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    sqlserver_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not sqlite_sqlserver_type_is_copy_safe(declared):
            note_copy_decline(f"SQLite→SQL Server COPY declined: {source_col} type {declared} is not SQL Server COPY-safe")
            return None
        dest_ddl = ddl_type("sqlserver", declared) if declared else "NVARCHAR(MAX)"
        if dest_ddl and not sqlserver_type_is_copy_safe(dest_ddl):
            note_copy_decline(f"SQLite→SQL Server COPY declined: dest {target_col} type {dest_ddl} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        sqlserver_ddls.append(dest_ddl)

    try:
        result = copy_sqlite_to_sqlserver(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            sqlserver_ddls=sqlserver_ddls,
            replace_destination=replace_destination,
            dest_schema=dest_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"SQLite→SQL Server COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("SQLite→SQL Server COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "select_sqlite_fast_executemany_sqlserver",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "sqlite_read": snapshot.get("sqlite_read"),
        "sqlserver_write": snapshot.get("sqlserver_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("sqlserver_write") or "insert"
    proof_line = (
        "Proof: SQL Server dest COUNT(*) equals SQLite source COUNT(*). "
        "Not BCP / BULK INSERT CSV. Empty dest is INSERT, not upsert."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY SQLite {source_table} → SQL Server {dest_table} "
        f"({result.source_rows:,} rows, SELECT + {write} fast_executemany, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_sqlite_oracle_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    dest_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity SQLite→Oracle: SELECT + executemany. Dest COUNT(*) is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_oracle_pg import oracle_type_is_copy_safe
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_sqlite_oracle import (
        copy_sqlite_to_oracle,
        sqlite_declared_to_oracle_ddl,
        sqlite_oracle_type_is_copy_safe,
    )

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"SQLite→Oracle COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    oracle_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not sqlite_oracle_type_is_copy_safe(declared):
            note_copy_decline(f"SQLite→Oracle COPY declined: {source_col} type {declared} is not Oracle COPY-safe")
            return None
        dest_ddl = sqlite_declared_to_oracle_ddl(declared)
        if dest_ddl and not oracle_type_is_copy_safe(dest_ddl):
            note_copy_decline(f"SQLite→Oracle COPY declined: dest {target_col} type {dest_ddl} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        oracle_ddls.append(dest_ddl)

    try:
        result = copy_sqlite_to_oracle(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            oracle_ddls=oracle_ddls,
            replace_destination=replace_destination,
            dest_schema=dest_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"SQLite→Oracle COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("SQLite→Oracle COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "select_sqlite_executemany_oracle",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "empty_string_as_null_cells": snapshot.get("empty_string_as_null_cells") or 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "sqlite_read": snapshot.get("sqlite_read"),
        "oracle_write": snapshot.get("oracle_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("oracle_write") or "insert"
    proof_line = (
        "Proof: Oracle dest COUNT(*) equals SQLite source COUNT(*). "
        "Not sqlldr / Data Pump / .dump. Empty dest is INSERT, not upsert."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    empty_cells = int(dest_summary.get("empty_string_as_null_cells") or 0)
    if empty_cells:
        proof_line += (
            f" Oracle VARCHAR2 stored {empty_cells} empty string(s) as NULL "
            "(engine law, not a row drop)."
        )
    ddl_log = [
        f"COPY SQLite {source_table} → Oracle {dest_table} "
        f"({result.source_rows:,} rows, SELECT + {write} executemany, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_s3_s3_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity S3→S3: CopyObject. Dest artifact COUNT is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_s3_s3 import copy_s3_to_s3

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"S3→S3 COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    s3_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        pairs.append((source_col, target_col))
        s3_ddls.append(declared or "string")

    try:
        result = copy_s3_to_s3(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            s3_ddls=s3_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"S3→S3 COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("S3→S3 COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": snapshot.get("s3_key") or dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "copy_object_s3_s3",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "s3_read": snapshot.get("s3_read"),
        "s3_write": snapshot.get("s3_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("s3_write") or "insert"
    proof_line = (
        "Proof: S3 dest artifact COUNT equals source artifact COUNT. "
        "Not aws s3 cp / aws s3 sync / GET+PUT. Empty dest is CopyObject."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY S3 {source_table} → S3 {dest_table} "
        f"({result.source_rows:,} rows, CopyObject {write}, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_gcs_gcs_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity GCS→GCS: copy_blob / rewrite. Dest artifact COUNT is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_gcs_gcs import copy_gcs_to_gcs
    from services.copy_pg_mysql import mapping_is_plain_carry

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"GCS→GCS COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    gcs_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        pairs.append((source_col, target_col))
        gcs_ddls.append(declared or "string")

    try:
        result = copy_gcs_to_gcs(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            gcs_ddls=gcs_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"GCS→GCS COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("GCS→GCS COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": snapshot.get("gcs_key") or dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "copy_blob_gcs_gcs",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "gcs_read": snapshot.get("gcs_read"),
        "gcs_write": snapshot.get("gcs_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("gcs_write") or "insert"
    proof_line = (
        "Proof: GCS dest artifact COUNT equals source artifact COUNT. "
        "Not gsutil cp / GET+PUT. Empty dest is copy_blob. fake-gcs is not "
        "a customer-tenant PRODUCTION_SKU."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY GCS {source_table} → GCS {dest_table} "
        f"({result.source_rows:,} rows, copy_blob {write}, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_adls_adls_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity ADLS→ADLS: start_copy_from_url. Dest artifact COUNT is the proof."""
    from services.copy_adls_adls import copy_adls_to_adls
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_pg_mysql import mapping_is_plain_carry

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"ADLS→ADLS COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    adls_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        pairs.append((source_col, target_col))
        adls_ddls.append(declared or "string")

    try:
        result = copy_adls_to_adls(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            adls_ddls=adls_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"ADLS→ADLS COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("ADLS→ADLS COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": snapshot.get("adls_key") or dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "start_copy_from_url_adls_adls",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "adls_read": snapshot.get("adls_read"),
        "adls_write": snapshot.get("adls_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("adls_write") or "insert"
    proof_line = (
        "Proof: ADLS dest artifact COUNT equals source artifact COUNT. "
        "Not azcopy / GET+PUT. Empty dest is start_copy_from_url. Azurite is not "
        "a customer-tenant PRODUCTION_SKU."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY ADLS {source_table} → ADLS {dest_table} "
        f"({result.source_rows:,} rows, start_copy_from_url {write}, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_dynamodb_dynamodb_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity DynamoDB→DynamoDB: Scan + BatchWriteItem. Dest Scan COUNT is the proof."""
    from services.copy_dynamodb_dynamodb import (
        copy_dynamodb_to_dynamodb,
        dynamodb_type_is_copy_safe,
    )
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_pg_mysql import mapping_is_plain_carry

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"DynamoDB→DynamoDB COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    dynamodb_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not dynamodb_type_is_copy_safe(declared):
            note_copy_decline(f"DynamoDB→DynamoDB COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        dynamodb_ddls.append(declared or "string")

    try:
        result = copy_dynamodb_to_dynamodb(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            dynamodb_ddls=dynamodb_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"DynamoDB→DynamoDB COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("DynamoDB→DynamoDB COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": snapshot.get("dynamodb_table") or dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "scan_batch_write_dynamodb_dynamodb",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "dynamodb_read": snapshot.get("dynamodb_read"),
        "dynamodb_write": snapshot.get("dynamodb_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("dynamodb_write") or "insert"
    proof_line = (
        "Proof: DynamoDB dest Scan COUNT equals source Scan COUNT. "
        "Not DescribeTable.ItemCount / ListTables / export-table / PutItem. "
        "Empty dest is BatchWriteItem. DynamoDB Local is not a customer-tenant "
        "PRODUCTION_SKU."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY DynamoDB {source_table} → DynamoDB {dest_table} "
        f"({result.source_rows:,} rows, BatchWriteItem {write}, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_snowflake_snowflake_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity Snowflake→Snowflake: CTAS / INSERT SELECT. Dest COUNT(*) is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_snowflake_common import snowflake_type_is_copy_safe
    from services.copy_snowflake_snowflake import copy_snowflake_to_snowflake

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"Snowflake→Snowflake COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    snowflake_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if source_col != target_col:
            note_copy_decline("Snowflake→Snowflake COPY declined: column rename")
            return None
        if declared and not snowflake_type_is_copy_safe(declared):
            note_copy_decline(f"Snowflake→Snowflake COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        snowflake_ddls.append(declared or "VARCHAR")

    try:
        result = copy_snowflake_to_snowflake(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            snowflake_ddls=snowflake_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"Snowflake→Snowflake COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("Snowflake→Snowflake COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "insert_select_snowflake_snowflake",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "snowflake_read": snapshot.get("snowflake_read"),
        "snowflake_write": snapshot.get("snowflake_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("snowflake_write") or "insert"
    proof_line = (
        "Proof: Snowflake dest COUNT(*) equals source COUNT(*). "
        "Not COPY INTO / CLONE / leftover MERGE. Empty dest is INSERT SELECT. "
        "fakesnow is not a customer-tenant PRODUCTION_SKU."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY Snowflake {source_table} → Snowflake {dest_table} "
        f"({result.source_rows:,} rows, INSERT SELECT {write}, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_bigquery_bigquery_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity BigQuery→BigQuery: CTAS / INSERT SELECT. Dest COUNT(*) is the proof."""
    from services.copy_bigquery_bigquery import copy_bigquery_to_bigquery
    from services.copy_bigquery_common import bigquery_type_is_copy_safe
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_pg_mysql import mapping_is_plain_carry

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"BigQuery→BigQuery COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    bigquery_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if source_col != target_col:
            note_copy_decline("BigQuery→BigQuery COPY declined: column rename")
            return None
        if declared and not bigquery_type_is_copy_safe(declared):
            note_copy_decline(f"BigQuery→BigQuery COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        bigquery_ddls.append(declared or "STRING")

    try:
        result = copy_bigquery_to_bigquery(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            bigquery_ddls=bigquery_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"BigQuery→BigQuery COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("BigQuery→BigQuery COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "insert_select_bigquery_bigquery",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "bigquery_read": snapshot.get("bigquery_read"),
        "bigquery_write": snapshot.get("bigquery_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("bigquery_write") or "insert"
    proof_line = (
        "Proof: BigQuery dest COUNT(*) equals source COUNT(*). "
        "Not insert_rows_json / CLONE / leftover MERGE. Never Table.num_rows. "
        "Empty dest is INSERT SELECT. goccy is not a customer-tenant "
        "PRODUCTION_SKU."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY BigQuery {source_table} → BigQuery {dest_table} "
        f"({result.source_rows:,} rows, INSERT SELECT {write}, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_redis_redis_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity Redis→Redis: COPY. Dest prefix COUNT is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_redis_redis import copy_redis_to_redis

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"Redis→Redis COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    redis_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if source_col != target_col:
            note_copy_decline("Redis→Redis COPY declined: column rename")
            return None
        pairs.append((source_col, target_col))
        redis_ddls.append(declared or "string")

    try:
        result = copy_redis_to_redis(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            redis_ddls=redis_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"Redis→Redis COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("Redis→Redis COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": snapshot.get("redis_prefix") or dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "copy_redis_redis",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "redis_read": snapshot.get("redis_read"),
        "redis_write": snapshot.get("redis_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("redis_write") or "insert"
    proof_line = (
        "Proof: Redis dest prefix COUNT equals source prefix COUNT. "
        "Not GET+SET / DUMP+RESTORE / DBSIZE. Empty dest is COPY. Desktop-lab "
        "Redis is not a customer-tenant PRODUCTION_SKU."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY Redis {source_table} → Redis {dest_table} "
        f"({result.source_rows:,} rows, COPY {write}, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_elasticsearch_elasticsearch_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity ES→ES: ``_reindex``. Dest ``_count`` is the proof."""
    from services.copy_elasticsearch_elasticsearch import (
        copy_elasticsearch_to_elasticsearch,
    )
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_pg_mysql import mapping_is_plain_carry

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"Elasticsearch→Elasticsearch COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    elasticsearch_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if source_col != target_col:
            note_copy_decline("Elasticsearch→Elasticsearch COPY declined: column rename")
            return None
        pairs.append((source_col, target_col))
        elasticsearch_ddls.append(declared or "keyword")

    try:
        result = copy_elasticsearch_to_elasticsearch(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            elasticsearch_ddls=elasticsearch_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"Elasticsearch→Elasticsearch COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("Elasticsearch→Elasticsearch COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": snapshot.get("elasticsearch_index") or dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "reindex_elasticsearch_elasticsearch",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "elasticsearch_read": snapshot.get("elasticsearch_read"),
        "elasticsearch_write": snapshot.get("elasticsearch_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("elasticsearch_write") or "insert"
    proof_line = (
        "Proof: Elasticsearch dest _count equals source _count. "
        "Not scroll+bulk / helpers.reindex / _cat docs.count. Empty dest is "
        "_reindex. Desktop-lab Elasticsearch is not a customer-tenant "
        "PRODUCTION_SKU."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY Elasticsearch {source_table} → Elasticsearch {dest_table} "
        f"({result.source_rows:,} rows, _reindex {write}, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_kafka_kafka_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity Kafka→Kafka: consume+produce bytes. Dest watermark COUNT is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_kafka_kafka import copy_kafka_to_kafka
    from services.copy_pg_mysql import mapping_is_plain_carry

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"Kafka→Kafka COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    kafka_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if source_col != target_col:
            note_copy_decline("Kafka→Kafka COPY declined: column rename")
            return None
        pairs.append((source_col, target_col))
        kafka_ddls.append(declared or "json")

    try:
        result = copy_kafka_to_kafka(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            kafka_ddls=kafka_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"Kafka→Kafka COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("Kafka→Kafka COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": snapshot.get("kafka_topic") or dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "consume_produce_bytes_kafka_kafka",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "kafka_read": snapshot.get("kafka_read"),
        "kafka_write": snapshot.get("kafka_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("kafka_write") or "insert"
    proof_line = (
        "Proof: Kafka dest watermark COUNT (log-end minus log-start) equals "
        "source snapshot COUNT. Not producer ack / poll count / MirrorMaker 2 "
        "/ Cluster Linking / kafka_json_payload. Empty dest is consume+produce "
        "of bytes. Desktop-lab Kafka is not a customer-tenant PRODUCTION_SKU."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY Kafka {source_table} → Kafka {dest_table} "
        f"({result.source_rows:,} rows, consume-produce bytes {write}, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_duckdb_duckdb_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    source_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity DuckDB→DuckDB: ATTACH + INSERT SELECT. Dest COUNT(*) is the proof."""
    from services.copy_duckdb_common import duckdb_type_is_copy_safe
    from services.copy_duckdb_duckdb import copy_duckdb_to_duckdb
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_pg_mysql import mapping_is_plain_carry

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"DuckDB→DuckDB COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    duckdb_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if source_col != target_col:
            note_copy_decline("DuckDB→DuckDB COPY declined: column rename")
            return None
        if declared and not duckdb_type_is_copy_safe(declared):
            note_copy_decline(f"DuckDB→DuckDB COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        duckdb_ddls.append(declared or "VARCHAR")

    try:
        result = copy_duckdb_to_duckdb(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            duckdb_ddls=duckdb_ddls,
            replace_destination=replace_destination,
            source_schema=source_schema or None,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"DuckDB→DuckDB COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("DuckDB→DuckDB COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": snapshot.get("duckdb_table") or dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "attach_insert_select_duckdb_duckdb",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "duckdb_read": snapshot.get("duckdb_read"),
        "duckdb_write": snapshot.get("duckdb_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("duckdb_write") or "insert"
    read = dest_summary.get("duckdb_read") or "attach_select"
    proof_line = (
        "Proof: DuckDB dest COUNT(*) equals source COUNT(*) under a READ_ONLY "
        "attach that no other writer can hold. Not EXPORT/IMPORT DATABASE, not "
        "read_parquet staging, not a pandas round trip. Dest DDL is the source "
        "catalog's types and keys, not widened mapping stamps."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY DuckDB {source_table} → DuckDB {dest_table} "
        f"({result.source_rows:,} rows, {read} + INSERT SELECT {write}, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_qdrant_qdrant_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity Qdrant→Qdrant: scroll+upsert points. Dest points_count is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_qdrant_common import qdrant_type_is_copy_safe
    from services.copy_qdrant_qdrant import copy_qdrant_to_qdrant

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"Qdrant→Qdrant COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    qdrant_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if source_col != target_col:
            note_copy_decline("Qdrant→Qdrant COPY declined: column rename")
            return None
        if declared and not qdrant_type_is_copy_safe(declared):
            note_copy_decline(f"Qdrant→Qdrant COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        qdrant_ddls.append(declared or "keyword")

    try:
        result = copy_qdrant_to_qdrant(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            qdrant_ddls=qdrant_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"Qdrant→Qdrant COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("Qdrant→Qdrant COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": snapshot.get("qdrant_collection") or dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "scroll_upsert_points_qdrant_qdrant",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "qdrant_read": snapshot.get("qdrant_read"),
        "qdrant_write": snapshot.get("qdrant_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("qdrant_write") or "insert"
    read = dest_summary.get("qdrant_read") or "scroll"
    proof_line = (
        "Proof: Qdrant dest points_count equals source points_count. "
        "Not scan_source_ids DISTINCT source_id / upsert ack / writer "
        "rows_written / vectorize re-embed / snapshot restore. Empty dest "
        "is scroll+upsert of raw id/vector/payload. Desktop-lab Qdrant is "
        "not a customer-tenant PRODUCTION_SKU."
    )
    proof_line = _stamp_vector_identity_honesty(
        dest_summary, engine="qdrant", dest_cfg=dest_cfg, proof_line=proof_line
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY Qdrant {source_table} → Qdrant {dest_table} "
        f"({result.source_rows:,} rows, {read} + upsert {write}, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_milvus_milvus_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity Milvus→Milvus: query+upsert entities. Dest count(*) is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_milvus_common import milvus_type_is_copy_safe
    from services.copy_milvus_milvus import copy_milvus_to_milvus
    from services.copy_pg_mysql import mapping_is_plain_carry

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"Milvus→Milvus COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    milvus_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if source_col != target_col:
            note_copy_decline("Milvus→Milvus COPY declined: column rename")
            return None
        if declared and not milvus_type_is_copy_safe(declared):
            note_copy_decline(f"Milvus→Milvus COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        milvus_ddls.append(declared or "varchar")

    try:
        result = copy_milvus_to_milvus(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            milvus_ddls=milvus_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"Milvus→Milvus COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("Milvus→Milvus COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": snapshot.get("milvus_collection") or dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "query_upsert_entities_milvus_milvus",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "milvus_read": snapshot.get("milvus_read"),
        "milvus_write": snapshot.get("milvus_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("milvus_write") or "insert"
    read = dest_summary.get("milvus_read") or "pk_query"
    proof_line = (
        "Proof: Milvus dest count(*) equals source count(*). "
        "Not scan_source_ids DISTINCT source_id / upsert ack / writer "
        "rows_written / vectorize re-embed / backup restore. Empty dest "
        "is PK-segmented query+upsert of raw entity fields (offset stays 0; "
        "collections >=16,384 do not fall to the row path). Desktop-lab "
        "Milvus is not a customer-tenant PRODUCTION_SKU."
    )
    proof_line = _stamp_vector_identity_honesty(
        dest_summary, engine="milvus", dest_cfg=dest_cfg, proof_line=proof_line
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY Milvus {source_table} → Milvus {dest_table} "
        f"({result.source_rows:,} rows, {read} + upsert {write}, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_weaviate_weaviate_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity Weaviate→Weaviate: list+batch upsert. Dest meta.count is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_weaviate_common import weaviate_type_is_copy_safe
    from services.copy_weaviate_weaviate import copy_weaviate_to_weaviate

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"Weaviate→Weaviate COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    weaviate_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if source_col != target_col:
            note_copy_decline("Weaviate→Weaviate COPY declined: column rename")
            return None
        if declared and not weaviate_type_is_copy_safe(declared):
            note_copy_decline(f"Weaviate→Weaviate COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        weaviate_ddls.append(declared or "text")

    try:
        result = copy_weaviate_to_weaviate(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            weaviate_ddls=weaviate_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"Weaviate→Weaviate COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("Weaviate→Weaviate COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": snapshot.get("weaviate_class") or dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "list_batch_upsert_weaviate_weaviate",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "weaviate_read": snapshot.get("weaviate_read"),
        "weaviate_write": snapshot.get("weaviate_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("weaviate_write") or "insert"
    read = dest_summary.get("weaviate_read") or "cursor_list"
    proof_line = (
        "Proof: Weaviate dest Aggregate meta.count equals source meta.count. "
        "Not scan_source_ids DISTINCT source_id / batch ack / writer "
        "rows_written / vectorize re-embed / backup restore. Empty dest "
        "is UUID-cursor list+batch of raw id/properties/vector (after=, not "
        "offset; classes >10,000 do not fall to the row path). Desktop-lab "
        "Weaviate is not a customer-tenant PRODUCTION_SKU."
    )
    proof_line = _stamp_vector_identity_honesty(
        dest_summary, engine="weaviate", dest_cfg=dest_cfg, proof_line=proof_line
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY Weaviate {source_table} → Weaviate {dest_table} "
        f"({result.source_rows:,} rows, {read} + batch {write}, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_pinecone_pinecone_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity Pinecone→Pinecone: list+fetch+upsert. Dest vectorCount is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_pinecone_common import pinecone_type_is_copy_safe
    from services.copy_pinecone_pinecone import copy_pinecone_to_pinecone

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"Pinecone→Pinecone COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    pinecone_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if source_col != target_col:
            note_copy_decline("Pinecone→Pinecone COPY declined: column rename")
            return None
        if declared and not pinecone_type_is_copy_safe(declared):
            note_copy_decline(f"Pinecone→Pinecone COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        pinecone_ddls.append(declared or "text")

    try:
        result = copy_pinecone_to_pinecone(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            pinecone_ddls=pinecone_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"Pinecone→Pinecone COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("Pinecone→Pinecone COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": snapshot.get("pinecone_namespace") or dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "list_fetch_upsert_pinecone_pinecone",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "pinecone_read": snapshot.get("pinecone_read"),
        "pinecone_write": snapshot.get("pinecone_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("pinecone_write") or "insert"
    read = dest_summary.get("pinecone_read") or "list_fetch"
    proof_line = (
        "Proof: Pinecone dest describe_index_stats vectorCount equals source "
        "vectorCount. Not scan_source_ids DISTINCT source_id / upsert ack / "
        "writer rows_written / vectorize re-embed / backup restore. Empty dest "
        "is list+fetch+upsert of raw id/values/metadata. Pod indexes without "
        "list API decline. Fetch misses fail closed. Desktop-lab Pinecone is "
        "not a customer-tenant PRODUCTION_SKU."
    )
    proof_line = _stamp_vector_identity_honesty(
        dest_summary, engine="pinecone", dest_cfg=dest_cfg, proof_line=proof_line
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY Pinecone {source_table} → Pinecone {dest_table} "
        f"({result.source_rows:,} rows, {read} + upsert {write}, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns




def _try_pgvector_pgvector_copy_fast_path(
    *,
    source: EndpointConfig,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity pgvector→pgvector: binary COPY. Dest COUNT(*) is the proof."""
    from services.copy_fast_path import FastPathUnavailable, source_column_types
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_pgvector_common import pgvector_type_is_copy_safe
    from services.copy_pgvector_pgvector import copy_pgvector_to_pgvector
    from services.engine_checksum import comparable_column_pairs

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"pgvector→pgvector COPY declined: {reason}")
        return None

    pgvector_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if source_col != target_col:
            note_copy_decline("pgvector→pgvector COPY declined: column rename")
            return None
        if declared and not pgvector_type_is_copy_safe(declared):
            note_copy_decline(f"pgvector→pgvector COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pgvector_ddls.append(declared or "text")

    try:
        conn = _pg_connect_for_probe(src_cfg)
    except Exception as exc:
        note_copy_decline(f"pgvector→pgvector COPY declined (source probe): {exc}")
        return None
    try:
        with conn.cursor() as cur:
            declared = source_column_types(
                cur,
                source.schema or "public",
                source_table,
                [str(m.get("source") or "") for m in mappings if m.get("source")],
            )
    except Exception as exc:
        note_copy_decline(f"pgvector→pgvector COPY declined (source catalog): {exc}")
        return None
    finally:
        try:
            conn.close()
        except Exception:  # nosec B110
            pass

    pairs = comparable_column_pairs(
        mappings, declared, declared, engine="postgresql"
    )
    if not pairs:
        note_copy_decline("pgvector→pgvector COPY declined: columns not comparable")
        return None

    try:
        result = copy_pgvector_to_pgvector(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            pgvector_ddls=pgvector_ddls,
            replace_destination=replace_destination,
            source_schema=source.schema or "public",
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"pgvector→pgvector COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("pgvector→pgvector COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": snapshot.get("pgvector_table") or dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "copy_binary_pgvector_pgvector",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "engine_source_checksum": result.source_checksum,
        "engine_target_checksum": result.target_checksum,
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "pgvector_read": snapshot.get("pgvector_read"),
        "pgvector_write": snapshot.get("pgvector_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
        "indexes_carried": list(result.indexes_carried or ()),
    }
    split = dest_summary.get("copy_split") or "binary"
    write = dest_summary.get("pgvector_write") or "insert"
    read = dest_summary.get("pgvector_read") or "binary_copy"
    proof_line = (
        "Proof: pgvector dest COUNT(*) equals source COUNT(*) inside the "
        "PostgreSQL snapshot. Not scan_source_ids DISTINCT source_id / upsert "
        "ack / writer rows_written / vectorize re-embed. Empty dest is binary "
        "COPY of raw columns including vector payloads. Identity COPY requires "
        "the full source column set (unmapped columns decline). Desktop-lab "
        "pgvector is not a customer-tenant PRODUCTION_SKU."
    )
    proof_line = _stamp_vector_identity_honesty(
        dest_summary, engine="pgvector", dest_cfg=dest_cfg, proof_line=proof_line
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY pgvector {source_table} → pgvector {dest_table} "
        f"({result.source_rows:,} rows, {read} + {write}, copy_split={split})",
        proof_line,
    ]
    if result.indexes_carried:
        ddl_log.append(
            f"Carried {len(result.indexes_carried)} secondary index(es) "
            f"after load: {', '.join(result.indexes_carried)}"
        )
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_s3_pg_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    dest_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity S3→PG: GET CSV + COPY FROM STDIN. Dest COUNT is the proof."""
    from connectors.postgresql_writer import pg_type
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_pg_mysql import mapping_is_plain_carry, pg_type_is_load_safe
    from services.copy_s3_pg import copy_s3_to_postgres

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"S3→PG COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    pg_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not pg_type_is_load_safe(declared):
            note_copy_decline(f"S3→PG COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        pg_ddls.append(pg_type(declared) if declared else "TEXT")

    try:
        result = copy_s3_to_postgres(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_schema=dest_schema,
            dest_table=dest_table,
            pairs=pairs,
            pg_ddls=pg_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"S3→PG COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("S3→PG COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "get_csv_s3_copy_from_stdin_pg",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "s3_read": snapshot.get("s3_read"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    proof_line = (
        "Proof: PostgreSQL dest COUNT(*) equals S3 source artifact COUNT. "
        "Not aws s3 cp. Empty dest is COPY FROM STDIN, not upsert."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY S3 {source_table} → PostgreSQL {dest_table} "
        f"({result.source_rows:,} rows, GET CSV + COPY FROM STDIN, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_s3_mysql_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity S3→MySQL: GET CSV + STRICT LOAD DATA. Dest COUNT is the proof."""
    from connectors.mysql_writer import mysql_type
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_mysql_pg import mysql_type_is_copy_safe
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_s3_mysql import copy_s3_to_mysql

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"S3→MySQL COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    mysql_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not mysql_type_is_copy_safe(declared):
            note_copy_decline(f"S3→MySQL COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        mysql_ddls.append(mysql_type(declared) if declared else "TEXT")

    try:
        result = copy_s3_to_mysql(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            mysql_ddls=mysql_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"S3→MySQL COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("S3→MySQL COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "get_csv_s3_load_data_mysql",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "s3_read": snapshot.get("s3_read"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    proof_line = (
        "Proof: MySQL dest COUNT(*) equals S3 source artifact COUNT. "
        "Not aws s3 cp. Empty dest is STRICT LOAD DATA, not upsert."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY S3 {source_table} → MySQL {dest_table} "
        f"({result.source_rows:,} rows, GET CSV + STRICT LOAD DATA, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_s3_sqlite_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity S3→SQLite: GET CSV + executemany. Dest COUNT(*) is the proof."""
    from connectors.sqlite_writer import sqlite_type
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_s3_sqlite import copy_s3_to_sqlite
    from services.copy_sqlite_common import sqlite_type_is_copy_safe

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"S3→SQLite COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    sqlite_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not sqlite_type_is_copy_safe(declared):
            note_copy_decline(f"S3→SQLite COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        sqlite_ddls.append(sqlite_type(declared) if declared else "TEXT")

    try:
        result = copy_s3_to_sqlite(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            sqlite_ddls=sqlite_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"S3→SQLite COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("S3→SQLite COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "get_csv_s3_executemany_sqlite",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "s3_read": snapshot.get("s3_read"),
        "sqlite_write": snapshot.get("sqlite_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("sqlite_write") or "insert"
    proof_line = (
        "Proof: SQLite dest COUNT(*) equals S3 source artifact COUNT. "
        "Not aws s3 cp / .import. Empty dest is executemany insert, not upsert."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY S3 {source_table} → SQLite {dest_table} "
        f"({result.source_rows:,} rows, GET CSV + {write} executemany, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_s3_mongo_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity S3→Mongo: GET CSV + insert_many. Dest count_documents is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_mongo_pg import mongo_type_is_copy_safe
    from services.copy_pg_mongo import pg_mongo_type_is_copy_safe
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_s3_mongo import copy_s3_to_mongo

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"S3→Mongo COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    mongo_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not (
            mongo_type_is_copy_safe(declared) or pg_mongo_type_is_copy_safe(declared)
        ):
            note_copy_decline(f"S3→Mongo COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        mongo_ddls.append(declared or "TEXT")

    try:
        result = copy_s3_to_mongo(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            mongo_ddls=mongo_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"S3→Mongo COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("S3→Mongo COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "get_csv_s3_insert_many_mongo",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "s3_read": snapshot.get("s3_read"),
        "mongo_write": snapshot.get("mongo_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("mongo_write") or "insert"
    proof_line = (
        "Proof: Mongo dest count_documents equals S3 source artifact COUNT. "
        "Not estimatedDocumentCount. Not aws s3 cp / mongoimport. Empty dest is insert, not upsert."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY S3 {source_table} → MongoDB {dest_table} "
        f"({result.source_rows:,} rows, GET CSV + {write} insert_many, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_s3_iceberg_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    dest_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity S3→Iceberg: GET CSV + snapshot. Dest footer COUNT is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_iceberg_pg import iceberg_type_is_copy_safe
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_s3_iceberg import copy_s3_to_iceberg
    from services.type_system import ddl_type

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"S3→Iceberg COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    iceberg_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        dest_ddl = ddl_type("iceberg", declared) if declared else "string"
        if declared and not iceberg_type_is_copy_safe(declared) and not iceberg_type_is_copy_safe(dest_ddl):
            note_copy_decline(f"S3→Iceberg COPY declined: {source_col} type {declared} is not Iceberg COPY-safe")
            return None
        if dest_ddl and not iceberg_type_is_copy_safe(dest_ddl):
            note_copy_decline(f"S3→Iceberg COPY declined: dest {target_col} type {dest_ddl} is not Iceberg COPY-safe")
            return None
        pairs.append((source_col, target_col))
        iceberg_ddls.append(dest_ddl)

    try:
        result = copy_s3_to_iceberg(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            iceberg_ddls=iceberg_ddls,
            replace_destination=replace_destination,
            dest_schema=dest_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"S3→Iceberg COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("S3→Iceberg COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "get_csv_s3_iceberg_snapshot",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "s3_read": snapshot.get("s3_read"),
        "iceberg_write": snapshot.get("iceberg_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("iceberg_write") or "append"
    proof_line = (
        "Proof: Iceberg dest COUNT (file footers) equals S3 source artifact COUNT. "
        "Not scan().count() / ListObjects. Empty dest is CoW snapshot append, not MERGE INTO."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY S3 {source_table} → Iceberg {dest_table} "
        f"({result.source_rows:,} rows, GET CSV + {write} snapshot, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_s3_sqlserver_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    dest_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity S3→SQL Server: GET CSV + fast_executemany. Dest COUNT(*) before commit is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_s3_sqlserver import copy_s3_to_sqlserver
    from services.copy_sqlserver_pg import sqlserver_type_is_copy_safe
    from services.copy_sqlite_sqlserver import sqlite_sqlserver_type_is_copy_safe
    from services.type_system import ddl_type

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"S3→SQL Server COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    sqlserver_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        dest_ddl = ddl_type("sqlserver", declared) if declared else "NVARCHAR(MAX)"
        if declared and not sqlserver_type_is_copy_safe(declared) and not sqlite_sqlserver_type_is_copy_safe(declared):
            note_copy_decline(f"S3→SQL Server COPY declined: {source_col} type {declared} is not SQL Server COPY-safe")
            return None
        if dest_ddl and not sqlserver_type_is_copy_safe(dest_ddl):
            note_copy_decline(f"S3→SQL Server COPY declined: dest {target_col} type {dest_ddl} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        sqlserver_ddls.append(dest_ddl)

    try:
        result = copy_s3_to_sqlserver(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            sqlserver_ddls=sqlserver_ddls,
            replace_destination=replace_destination,
            dest_schema=dest_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"S3→SQL Server COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("S3→SQL Server COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "get_csv_s3_fast_executemany_sqlserver",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "s3_read": snapshot.get("s3_read"),
        "sqlserver_write": snapshot.get("sqlserver_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("sqlserver_write") or "insert"
    proof_line = (
        "Proof: SQL Server dest COUNT(*) equals S3 source artifact COUNT. "
        "Not BCP / BULK INSERT / aws s3 cp. Empty dest is INSERT, not upsert."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY S3 {source_table} → SQL Server {dest_table} "
        f"({result.source_rows:,} rows, GET CSV + {write} fast_executemany, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_s3_oracle_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    dest_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity S3→Oracle: GET CSV + executemany. Dest COUNT(*) before commit is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_oracle_pg import oracle_type_is_copy_safe
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_s3_oracle import copy_s3_to_oracle
    from services.copy_sqlite_oracle import (
        sqlite_declared_to_oracle_ddl,
        sqlite_oracle_type_is_copy_safe,
    )

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"S3→Oracle COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    oracle_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not (
            sqlite_oracle_type_is_copy_safe(declared) or oracle_type_is_copy_safe(declared)
        ):
            note_copy_decline(f"S3→Oracle COPY declined: {source_col} type {declared} is not Oracle COPY-safe")
            return None
        dest_ddl = sqlite_declared_to_oracle_ddl(declared)
        if dest_ddl and not oracle_type_is_copy_safe(dest_ddl):
            note_copy_decline(f"S3→Oracle COPY declined: dest {target_col} type {dest_ddl} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        oracle_ddls.append(dest_ddl)

    try:
        result = copy_s3_to_oracle(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            oracle_ddls=oracle_ddls,
            replace_destination=replace_destination,
            dest_schema=dest_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"S3→Oracle COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("S3→Oracle COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "get_csv_s3_executemany_oracle",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "empty_string_as_null_cells": snapshot.get("empty_string_as_null_cells") or 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "s3_read": snapshot.get("s3_read"),
        "oracle_write": snapshot.get("oracle_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("oracle_write") or "insert"
    proof_line = (
        "Proof: Oracle dest COUNT(*) equals S3 source artifact COUNT. "
        "Not sqlldr / Data Pump / aws s3 cp. Empty dest is INSERT, not upsert."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    empty_cells = int(dest_summary.get("empty_string_as_null_cells") or 0)
    if empty_cells:
        proof_line += (
            f" Oracle VARCHAR2 stored {empty_cells} empty string(s) as NULL "
            "(engine law, not a row drop)."
        )
    ddl_log = [
        f"COPY S3 {source_table} → Oracle {dest_table} "
        f"({result.source_rows:,} rows, GET CSV + {write} executemany, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_mongo_pg_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    dest_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity Mongo→PG: snapshot find + COPY FROM STDIN. Dest COUNT is the proof."""
    from connectors.postgresql_writer import pg_type
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_mongo_pg import copy_mongo_to_postgres, mongo_type_is_copy_safe
    from services.copy_pg_mongo import pg_mongo_type_is_copy_safe
    from services.copy_pg_mysql import mapping_is_plain_carry

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"Mongo→PG COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    pg_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not (
            mongo_type_is_copy_safe(declared) or pg_mongo_type_is_copy_safe(declared)
        ):
            note_copy_decline(f"Mongo→PG COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        pg_ddls.append(pg_type(declared) if declared else "TEXT")

    try:
        result = copy_mongo_to_postgres(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_schema=dest_schema,
            dest_table=dest_table,
            pairs=pairs,
            pg_ddls=pg_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"Mongo→PG COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("Mongo→PG COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "mongo_snapshot_find_copy_from_stdin_pg",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "mongo_read": snapshot.get("mongo_read"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    proof_line = (
        "Proof: destination COUNT(*) equals Mongo source snapshot count_documents. "
        "Not estimatedDocumentCount."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY MongoDB {source_table} → PostgreSQL {dest_table} "
        f"({result.source_rows:,} rows, snapshot find + COPY FROM STDIN, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_mongo_mysql_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity Mongo→MySQL: snapshot find + STRICT LOAD DATA. Dest COUNT is the proof."""
    from connectors.mysql_writer import mysql_type
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_mongo_mysql import copy_mongo_to_mysql
    from services.copy_mongo_pg import mongo_type_is_copy_safe
    from services.copy_mysql_mongo import mysql_mongo_type_is_copy_safe
    from services.copy_pg_mysql import mapping_is_plain_carry

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"Mongo→MySQL COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    mysql_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not (
            mongo_type_is_copy_safe(declared) or mysql_mongo_type_is_copy_safe(declared)
        ):
            note_copy_decline(f"Mongo→MySQL COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        mysql_ddls.append(mysql_type(declared) if declared else "TEXT")

    try:
        result = copy_mongo_to_mysql(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            mysql_ddls=mysql_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"Mongo→MySQL COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("Mongo→MySQL COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "mongo_snapshot_find_load_data_mysql",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "mongo_read": snapshot.get("mongo_read"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    proof_line = (
        "Proof: destination COUNT(*) equals Mongo source snapshot count_documents. "
        "Not estimatedDocumentCount."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY MongoDB {source_table} → MySQL {dest_table} "
        f"({result.source_rows:,} rows, snapshot find + STRICT LOAD DATA, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_mongo_sqlserver_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    dest_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity Mongo→SQL Server: snapshot find + fast_executemany. Dest COUNT is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_mongo_pg import mongo_type_is_copy_safe
    from services.copy_mongo_sqlserver import copy_mongo_to_sqlserver
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_sqlserver_mongo import sqlserver_mongo_type_is_copy_safe
    from services.type_system import ddl_type

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"Mongo→SQL Server COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    sqlserver_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not (
            mongo_type_is_copy_safe(declared) or sqlserver_mongo_type_is_copy_safe(declared)
        ):
            note_copy_decline(f"Mongo→SQL Server COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        sqlserver_ddls.append(
            ddl_type("sqlserver", declared) if declared else "NVARCHAR(MAX)"
        )

    try:
        result = copy_mongo_to_sqlserver(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_schema=dest_schema or "dbo",
            dest_table=dest_table,
            pairs=pairs,
            sqlserver_ddls=sqlserver_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"Mongo→SQL Server COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("Mongo→SQL Server COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "mongo_snapshot_find_fast_executemany_sqlserver",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "mongo_read": snapshot.get("mongo_read"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    proof_line = (
        "Proof: destination COUNT(*) equals Mongo source snapshot count_documents. "
        "Not estimatedDocumentCount. Not BCP / BULK INSERT CSV."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY MongoDB {source_table} → SQL Server {dest_table} "
        f"({result.source_rows:,} rows, snapshot find + fast_executemany, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_mongo_oracle_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    dest_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity Mongo→Oracle: snapshot find + executemany. Dest COUNT is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_mongo_oracle import copy_mongo_to_oracle
    from services.copy_mongo_pg import mongo_type_is_copy_safe
    from services.copy_oracle_mongo import oracle_mongo_type_is_copy_safe
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.type_system import ddl_type

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"Mongo→Oracle COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    oracle_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not (
            mongo_type_is_copy_safe(declared) or oracle_mongo_type_is_copy_safe(declared)
        ):
            note_copy_decline(f"Mongo→Oracle COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        oracle_ddls.append(
            ddl_type("oracle", declared) if declared else "VARCHAR2(4000)"
        )

    try:
        result = copy_mongo_to_oracle(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_schema=dest_schema or "DATAFLOW",
            dest_table=dest_table,
            pairs=pairs,
            oracle_ddls=oracle_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"Mongo→Oracle COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("Mongo→Oracle COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "mongo_snapshot_find_executemany_oracle",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "empty_string_as_null_cells": snapshot.get("empty_string_as_null_cells") or 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "mongo_read": snapshot.get("mongo_read"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    proof_line = (
        "Proof: destination COUNT(*) equals Mongo source snapshot count_documents. "
        "Not estimatedDocumentCount. Not sqlldr / Data Pump."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    empty_cells = int(dest_summary.get("empty_string_as_null_cells") or 0)
    if empty_cells:
        proof_line += (
            f" Oracle VARCHAR2 stored {empty_cells:,} empty-string cell(s) as NULL "
            "(engine law, not a row drop)."
        )
    ddl_log = [
        f"COPY MongoDB {source_table} → Oracle {dest_table} "
        f"({result.source_rows:,} rows, snapshot find + executemany, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_mongo_mongo_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity Mongo→Mongo: snapshot find + insert_many. Dest count_documents is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_mongo_mongo import copy_mongo_to_mongo, mongo_mongo_type_is_copy_safe
    from services.copy_pg_mysql import mapping_is_plain_carry

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"Mongo→Mongo COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    mongo_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not mongo_mongo_type_is_copy_safe(declared):
            note_copy_decline(f"Mongo→Mongo COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        mongo_ddls.append(declared or "string")

    try:
        result = copy_mongo_to_mongo(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            mongo_ddls=mongo_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"Mongo→Mongo COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("Mongo→Mongo COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "mongo_snapshot_find_insert_many_mongo",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "mongo_read": snapshot.get("mongo_read"),
        "mongo_write": snapshot.get("mongo_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("mongo_write") or "insert"
    proof_line = (
        "Proof: Mongo dest count_documents equals source snapshot count_documents. "
        "Not estimatedDocumentCount. Empty dest is insert_many, not upsert / $out."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY MongoDB {source_table} → MongoDB {dest_table} "
        f"({result.source_rows:,} rows, snapshot find + {write} insert_many, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_mongo_iceberg_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    dest_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity Mongo→Iceberg: snapshot find + CSV + snapshot. Dest COUNT is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_iceberg_mongo import iceberg_mongo_type_is_copy_safe
    from services.copy_mongo_iceberg import copy_mongo_to_iceberg
    from services.copy_mongo_pg import mongo_type_is_copy_safe
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.type_system import ddl_type

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"Mongo→Iceberg COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    iceberg_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not (
            mongo_type_is_copy_safe(declared) or iceberg_mongo_type_is_copy_safe(declared)
        ):
            note_copy_decline(f"Mongo→Iceberg COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        iceberg_ddls.append(ddl_type("iceberg", declared) if declared else "string")

    try:
        result = copy_mongo_to_iceberg(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            iceberg_ddls=iceberg_ddls,
            replace_destination=replace_destination,
            dest_schema=dest_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"Mongo→Iceberg COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("Mongo→Iceberg COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "mongo_snapshot_find_csv_iceberg_snapshot",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "mongo_read": snapshot.get("mongo_read"),
        "iceberg_write": snapshot.get("iceberg_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("iceberg_write") or "append"
    proof_line = (
        "Proof: Iceberg dest footer COUNT equals Mongo source snapshot count_documents. "
        "Not scan().count(). Not estimatedDocumentCount. Empty dest is CoW append, not MERGE."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY MongoDB {source_table} → Iceberg {dest_table} "
        f"({result.source_rows:,} rows, snapshot find + CSV + {write} snapshot, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_mongo_s3_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity Mongo→S3: snapshot find CSV + upload_file. Dest artifact COUNT is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_mongo_s3 import copy_mongo_to_s3, mongo_s3_type_is_copy_safe
    from services.copy_pg_mongo import pg_mongo_type_is_copy_safe
    from services.copy_pg_mysql import mapping_is_plain_carry

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"Mongo→S3 COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    s3_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not (
            mongo_s3_type_is_copy_safe(declared) or pg_mongo_type_is_copy_safe(declared)
        ):
            note_copy_decline(f"Mongo→S3 COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        s3_ddls.append(declared or "TEXT")

    try:
        result = copy_mongo_to_s3(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            s3_ddls=s3_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"Mongo→S3 COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("Mongo→S3 COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": snapshot.get("s3_key") or dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "snapshot_find_mongo_upload_s3",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "mongo_read": snapshot.get("mongo_read"),
        "s3_write": snapshot.get("s3_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("s3_write") or "insert"
    proof_line = (
        "Proof: S3 dest artifact COUNT equals Mongo source snapshot count_documents. "
        "Not estimatedDocumentCount. Not mongoexport / aws s3 cp. Empty dest is PUT, not upsert. "
        "CSV HEADER is not a dest row."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY MongoDB {source_table} → S3 {dest_table} "
        f"({result.source_rows:,} rows, snapshot find CSV + {write} upload, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_mongo_sqlite_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity Mongo→SQLite: snapshot find + executemany. Dest COUNT(*) before commit is the proof."""
    from connectors.sqlite_writer import sqlite_type
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_mongo_pg import mongo_type_is_copy_safe
    from services.copy_mongo_sqlite import copy_mongo_to_sqlite
    from services.copy_pg_mongo import pg_mongo_type_is_copy_safe
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_sqlite_common import sqlite_type_is_copy_safe

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"Mongo→SQLite COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    sqlite_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not (
            mongo_type_is_copy_safe(declared) or pg_mongo_type_is_copy_safe(declared)
        ):
            note_copy_decline(f"Mongo→SQLite COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        dest_ddl = sqlite_type(declared) if declared else "TEXT"
        if not sqlite_type_is_copy_safe(dest_ddl):
            note_copy_decline(f"Mongo→SQLite COPY declined: dest {target_col} type {dest_ddl} is not SQLite COPY-safe")
            return None
        pairs.append((source_col, target_col))
        sqlite_ddls.append(dest_ddl)

    try:
        result = copy_mongo_to_sqlite(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            sqlite_ddls=sqlite_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"Mongo→SQLite COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("Mongo→SQLite COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "snapshot_find_mongo_executemany_sqlite",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "mongo_read": snapshot.get("mongo_read"),
        "sqlite_write": snapshot.get("sqlite_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("sqlite_write") or "insert"
    proof_line = (
        "Proof: SQLite dest COUNT(*) equals Mongo source snapshot count_documents. "
        "Not estimatedDocumentCount. Not mongoexport / .import. Empty dest is executemany insert, not upsert."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY MongoDB {source_table} → SQLite {dest_table} "
        f"({result.source_rows:,} rows, snapshot find + {write} executemany, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_sqlserver_pg_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    source_schema: str,
    dest_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity SQL Server→PG: SELECT + COPY FROM STDIN. Dest COUNT is the proof."""
    from connectors.postgresql_writer import pg_type
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_sqlserver_pg import (
        copy_sqlserver_to_postgres,
        sqlserver_type_is_copy_safe,
    )

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"SQL Server→PG COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    pg_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if not sqlserver_type_is_copy_safe(declared):
            note_copy_decline(f"SQL Server→PG COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        pg_ddls.append(pg_type(copy_create_carrier(item, declared)) if declared else "TEXT")

    try:
        result = copy_sqlserver_to_postgres(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_schema=dest_schema or "public",
            dest_table=dest_table,
            pairs=pairs,
            pg_ddls=pg_ddls,
            replace_destination=replace_destination,
            source_schema=source_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"SQL Server→PG COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("SQL Server→PG COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "select_sqlserver_copy_from_stdin_pg",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": dict(result.source_snapshot or {}),
        "copy_workers": int((result.source_snapshot or {}).get("copy_workers") or 1),
        "copy_partitions": (result.source_snapshot or {}).get("copy_partitions"),
        "partitions_skipped": (result.source_snapshot or {}).get("partitions_skipped"),
        "shard_mode": (result.source_snapshot or {}).get("shard_mode"),
        "copy_split": (result.source_snapshot or {}).get("copy_split"),
        "sqlserver_isolation": (result.source_snapshot or {}).get("sqlserver_isolation"),
        "partition_proof": list(
            (result.source_snapshot or {}).get("partition_proof") or []
        ),
    }
    proof_line = "Proof: destination COUNT(*) equals source snapshot count."
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if dest_summary.get("shard_mode") == "pk" and dest_summary.get("partition_proof"):
        proof_line = (
            "Proof: destination COUNT(*) equals source snapshot count; "
            "each PK range dest COUNT matched its source range."
        )
        if skipped == len(dest_summary["partition_proof"]):
            proof_line += f" Resume skipped {skipped} complete range(s) (COUNT only)."
        elif skipped:
            proof_line += f" Resume skipped {skipped} complete range(s)."
    isolation = dest_summary.get("sqlserver_isolation") or "holdlock"
    ddl_log = [
        f"COPY SQL Server {source_table} → PostgreSQL {dest_table} "
        f"({result.source_rows:,} rows, SELECT + COPY FROM STDIN, {isolation})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_mysql_pg_copy_fast_path(
    *,
    source: EndpointConfig,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    dest_schema: str,
    replace_destination: bool,
    incremental_mode: str = "",
    incremental_cursor: str = "",
    incremental_watermark: str | None = None,
    incremental_pk: str = "",
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity MySQL→PG: SELECT + COPY FROM STDIN. Dest COUNT is the proof."""
    from connectors.postgresql_writer import pg_type
    from services.copy_fast_path import FastPathUnavailable, note_copy_decline
    from services.copy_incremental import (
        COPY_INCREMENTAL_MODES,
        copy_mysql_to_postgres_incremental,
    )
    from services.copy_mysql_pg import copy_mysql_to_postgres, mysql_type_is_copy_safe
    from services.copy_pg_mysql import mapping_is_plain_carry

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"MySQL→PG COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    pg_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if not mysql_type_is_copy_safe(declared):
            note_copy_decline(
                f"MySQL→PG COPY declined: {source_col} type {declared} is not COPY-safe"
            )
            return None
        pairs.append((source_col, target_col))
        pg_ddls.append(pg_type(copy_create_carrier(item, declared)))

    inc_mode = (incremental_mode or "").strip().lower()
    try:
        if inc_mode in COPY_INCREMENTAL_MODES:
            result = copy_mysql_to_postgres_incremental(
                source_cfg=src_cfg,
                source_table=source_table,
                dest_cfg=dest_cfg,
                dest_schema=dest_schema or "public",
                dest_table=dest_table,
                pairs=pairs,
                pg_ddls=pg_ddls,
                sync_mode=inc_mode,
                cursor_column=incremental_cursor,
                watermark=incremental_watermark,
                pk_column=incremental_pk,
            )
        else:
            result = copy_mysql_to_postgres(
                source_cfg=src_cfg,
                source_table=source_table,
                dest_cfg=dest_cfg,
                dest_schema=dest_schema or "public",
                dest_table=dest_table,
                pairs=pairs,
                pg_ddls=pg_ddls,
                replace_destination=replace_destination,
            )
    except FastPathUnavailable as exc:
        note_copy_decline(f"MySQL→PG COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("MySQL→PG COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    inc_wm = str((result.source_snapshot or {}).get("incremental_watermark") or "")
    if inc_mode in COPY_INCREMENTAL_MODES:
        load_method = (
            "copy_text_mysql_to_pg_stdin_incremental_deduped"
            if inc_mode == "incremental_deduped"
            else "copy_text_mysql_to_pg_stdin_incremental_append"
        )
        sync_label = inc_mode
    else:
        load_method = "copy_text_mysql_to_pg_stdin"
        sync_label = (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        )
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": load_method,
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": sync_label,
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": dict(result.source_snapshot or {}),
        "copy_workers": int((result.source_snapshot or {}).get("copy_workers") or 1),
        "copy_partitions": (result.source_snapshot or {}).get("copy_partitions"),
        "partitions_skipped": (result.source_snapshot or {}).get("partitions_skipped"),
        "shard_mode": (result.source_snapshot or {}).get("shard_mode"),
        "copy_split": (result.source_snapshot or {}).get("copy_split"),
        "tsv_encoder": (result.source_snapshot or {}).get("tsv_encoder"),
        "partition_proof": list(
            (result.source_snapshot or {}).get("partition_proof") or []
        ),
    }
    if inc_mode in COPY_INCREMENTAL_MODES:
        dest_summary["incremental_watermark"] = inc_wm
    if inc_mode == "incremental_deduped":
        proof_line = (
            "Proof: staging COUNT(*) equals filtered source snapshot; dest PK ⋈ staging "
            "equals staging; dest COUNT(*) independently reread."
        )
    elif inc_mode == "incremental_append":
        proof_line = (
            "Proof: staging COUNT(*) equals filtered source snapshot; dest COUNT(*) "
            "equals dest_before + inserted (watermark boundary rows deduped; non-boundary duplicate PK fails closed)."
        )
    else:
        proof_line = "Proof: destination COUNT(*) equals source snapshot count."
    if (
        inc_mode not in COPY_INCREMENTAL_MODES
        and dest_summary.get("shard_mode") == "pk"
        and dest_summary.get("partition_proof")
    ):
        proof_line = (
            "Proof: destination COUNT(*) equals source snapshot count; "
            "each PK range dest COUNT matched its source range."
        )
    load_verb = (
        f"COPY+{inc_mode}" if inc_mode in COPY_INCREMENTAL_MODES else "SELECT + COPY FROM STDIN"
    )
    ddl_log = [
        f"COPY MySQL {source_table} → PostgreSQL {dest_table} "
        f"({result.source_rows:,} rows, {load_verb})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_mysql_mysql_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    replace_destination: bool,
    incremental_mode: str = "",
    incremental_cursor: str = "",
    incremental_watermark: str | None = None,
    incremental_pk: str = "",
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity MySQL→MySQL: INSERT SELECT or STRICT LOAD DATA. Dest COUNT is the proof."""
    from connectors.mysql_writer import mysql_type
    from services.copy_fast_path import FastPathUnavailable, note_copy_decline
    from services.copy_incremental import (
        COPY_INCREMENTAL_MODES,
        copy_mysql_to_mysql_incremental,
    )
    from services.copy_mysql_mysql import copy_mysql_to_mysql
    from services.copy_pg_mysql import mapping_is_plain_carry

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"MySQL→MySQL copy declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    mysql_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        pairs.append((source_col, target_col))
        mysql_ddls.append(mysql_type(declared) if declared else "TEXT")

    inc_mode = (incremental_mode or "").strip().lower()
    try:
        if inc_mode in COPY_INCREMENTAL_MODES:
            result = copy_mysql_to_mysql_incremental(
                source_cfg=src_cfg,
                source_table=source_table,
                dest_cfg=dest_cfg,
                dest_table=dest_table,
                pairs=pairs,
                mysql_ddls=mysql_ddls,
                sync_mode=inc_mode,
                cursor_column=incremental_cursor,
                watermark=incremental_watermark,
                pk_column=incremental_pk,
            )
        else:
            result = copy_mysql_to_mysql(
                source_cfg=src_cfg,
                source_table=source_table,
                dest_cfg=dest_cfg,
                dest_table=dest_table,
                pairs=pairs,
                mysql_ddls=mysql_ddls,
                replace_destination=replace_destination,
            )
    except FastPathUnavailable as exc:
        note_copy_decline(f"MySQL→MySQL copy declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("MySQL→MySQL copy failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    split = str((result.source_snapshot or {}).get("copy_split") or "")
    inc_wm = str((result.source_snapshot or {}).get("incremental_watermark") or "")
    base_method = (
        "insert_select_mysql_same_instance"
        if split == "insert_select"
        else "copy_text_mysql_to_mysql_load_data"
    )
    if inc_mode in COPY_INCREMENTAL_MODES:
        load_method = (
            f"{base_method}_incremental_deduped"
            if inc_mode == "incremental_deduped"
            else f"{base_method}_incremental_append"
        )
        sync_label = inc_mode
    else:
        load_method = base_method
        sync_label = (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        )
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": load_method,
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": sync_label,
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": dict(result.source_snapshot or {}),
        "copy_workers": int((result.source_snapshot or {}).get("copy_workers") or 1),
        "copy_partitions": (result.source_snapshot or {}).get("copy_partitions"),
        "partitions_skipped": (result.source_snapshot or {}).get("partitions_skipped"),
        "shard_mode": (result.source_snapshot or {}).get("shard_mode"),
        "copy_split": (result.source_snapshot or {}).get("copy_split"),
        "partition_proof": list(
            (result.source_snapshot or {}).get("partition_proof") or []
        ),
    }
    if inc_mode in COPY_INCREMENTAL_MODES:
        dest_summary["incremental_watermark"] = inc_wm
    if inc_mode == "incremental_deduped":
        proof_line = (
            "Proof: staging COUNT(*) equals filtered source snapshot; dest PK ⋈ staging "
            "equals staging; dest COUNT(*) independently reread."
        )
    elif inc_mode == "incremental_append":
        proof_line = (
            "Proof: staging COUNT(*) equals filtered source snapshot; dest COUNT(*) "
            "equals dest_before + inserted (watermark boundary rows deduped; non-boundary duplicate PK fails closed)."
        )
    else:
        proof_line = "Proof: destination COUNT(*) equals source snapshot count."
    if (
        inc_mode not in COPY_INCREMENTAL_MODES
        and dest_summary.get("shard_mode") == "pk"
        and dest_summary.get("partition_proof")
    ):
        proof_line = (
            "Proof: destination COUNT(*) equals source snapshot count; "
            "each PK range dest COUNT matched its source range."
        )
    how = (
        f"COPY+{inc_mode}"
        if inc_mode in COPY_INCREMENTAL_MODES
        else (
            "INSERT SELECT (same instance)"
            if split == "insert_select"
            else "SELECT + STRICT LOAD DATA"
        )
    )
    ddl_log = [
        f"COPY MySQL {source_table} → MySQL {dest_table} "
        f"({result.source_rows:,} rows, {how})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_mysql_sqlserver_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    dest_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity MySQL→SQL Server: SELECT + fast_executemany. Dest COUNT is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_mysql_pg import mysql_type_is_copy_safe
    from services.copy_mysql_sqlserver import copy_mysql_to_sqlserver
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.type_system import ddl_type

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"MySQL→SQL Server COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    sqlserver_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if not mysql_type_is_copy_safe(declared):
            note_copy_decline(f"MySQL→SQL Server COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        sqlserver_ddls.append(
            ddl_type("sqlserver", declared) if declared else "NVARCHAR(MAX)"
        )

    try:
        result = copy_mysql_to_sqlserver(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            sqlserver_ddls=sqlserver_ddls,
            replace_destination=replace_destination,
            dest_schema=dest_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"MySQL→SQL Server COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("MySQL→SQL Server COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "select_mysql_fast_executemany_sqlserver",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    proof_line = "Proof: destination COUNT(*) equals source snapshot count."
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if dest_summary.get("shard_mode") == "pk" and dest_summary.get("partition_proof"):
        proof_line = (
            "Proof: destination COUNT(*) equals source snapshot count; "
            "each PK range dest COUNT matched its source range."
        )
        if skipped == len(dest_summary["partition_proof"]):
            proof_line += f" Resume skipped {skipped} complete range(s) (COUNT only)."
        elif skipped:
            proof_line += f" Resume skipped {skipped} complete range(s)."
    split = dest_summary.get("copy_split") or "serial"
    ddl_log = [
        f"COPY MySQL {source_table} → SQL Server {dest_table} "
        f"({result.source_rows:,} rows, SELECT + fast_executemany, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_sqlserver_mysql_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    source_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity SQL Server→MySQL: SELECT + STRICT LOAD DATA. Dest COUNT is the proof."""
    from connectors.mysql_writer import mysql_type
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_sqlserver_mysql import copy_sqlserver_to_mysql
    from services.copy_sqlserver_pg import sqlserver_type_is_copy_safe

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"SQL Server→MySQL COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    mysql_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if not sqlserver_type_is_copy_safe(declared):
            note_copy_decline(f"SQL Server→MySQL COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        mysql_ddls.append(mysql_type(declared) if declared else "TEXT")

    try:
        result = copy_sqlserver_to_mysql(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            mysql_ddls=mysql_ddls,
            replace_destination=replace_destination,
            source_schema=source_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"SQL Server→MySQL COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("SQL Server→MySQL COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "select_sqlserver_load_data_mysql",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "sqlserver_isolation": snapshot.get("sqlserver_isolation"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    proof_line = "Proof: destination COUNT(*) equals source snapshot count."
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if dest_summary.get("shard_mode") == "pk" and dest_summary.get("partition_proof"):
        proof_line = (
            "Proof: destination COUNT(*) equals source snapshot count; "
            "each PK range dest COUNT matched its source range."
        )
        if skipped == len(dest_summary["partition_proof"]):
            proof_line += f" Resume skipped {skipped} complete range(s) (COUNT only)."
        elif skipped:
            proof_line += f" Resume skipped {skipped} complete range(s)."
    ddl_log = [
        f"COPY SQL Server {source_table} → MySQL {dest_table} "
        f"({result.source_rows:,} rows, SELECT + STRICT LOAD DATA, tempfile)",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_sqlserver_sqlite_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    source_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity SQL Server→SQLite: HOLDLOCK SELECT + executemany. Dest COUNT(*) before commit is the proof."""
    from connectors.sqlite_writer import sqlite_type
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_sqlserver_pg import sqlserver_type_is_copy_safe
    from services.copy_sqlserver_sqlite import copy_sqlserver_to_sqlite
    from services.copy_sqlite_common import sqlite_type_is_copy_safe

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"SQL Server→SQLite COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    sqlite_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not sqlserver_type_is_copy_safe(declared):
            note_copy_decline(f"SQL Server→SQLite COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        dest_ddl = sqlite_type(declared) if declared else "TEXT"
        if not sqlite_type_is_copy_safe(dest_ddl):
            note_copy_decline(f"SQL Server→SQLite COPY declined: dest {target_col} type {dest_ddl} is not SQLite COPY-safe")
            return None
        pairs.append((source_col, target_col))
        sqlite_ddls.append(dest_ddl)

    try:
        result = copy_sqlserver_to_sqlite(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            sqlite_ddls=sqlite_ddls,
            replace_destination=replace_destination,
            source_schema=source_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"SQL Server→SQLite COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("SQL Server→SQLite COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "select_sqlserver_executemany_sqlite",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "sqlserver_read": snapshot.get("sqlserver_read"),
        "sqlite_write": snapshot.get("sqlite_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("sqlite_write") or "insert"
    proof_line = (
        "Proof: SQLite dest COUNT(*) equals SQL Server source snapshot COUNT. "
        "Not BCP / .import. Empty dest is INSERT, not upsert."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY SQL Server {source_table} → SQLite {dest_table} "
        f"({result.source_rows:,} rows, HOLDLOCK SELECT + {write} executemany, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_sqlserver_s3_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    source_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity SQL Server→S3: HOLDLOCK SELECT CSV + upload. Dest artifact COUNT is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_sqlserver_pg import sqlserver_type_is_copy_safe
    from services.copy_sqlserver_s3 import copy_sqlserver_to_s3

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"SQL Server→S3 COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    s3_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not sqlserver_type_is_copy_safe(declared):
            note_copy_decline(f"SQL Server→S3 COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        s3_ddls.append(declared or "NVARCHAR(MAX)")

    try:
        result = copy_sqlserver_to_s3(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            s3_ddls=s3_ddls,
            replace_destination=replace_destination,
            source_schema=source_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"SQL Server→S3 COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("SQL Server→S3 COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": snapshot.get("s3_key") or dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "select_sqlserver_upload_s3",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "sqlserver_read": snapshot.get("sqlserver_read"),
        "s3_write": snapshot.get("s3_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("s3_write") or "insert"
    proof_line = (
        "Proof: S3 dest artifact COUNT equals SQL Server source snapshot COUNT. "
        "Not BCP / aws s3 cp. Empty dest is PUT, not upsert. CSV HEADER is not a dest row."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY SQL Server {source_table} → S3 {dest_table} "
        f"({result.source_rows:,} rows, HOLDLOCK SELECT CSV + {write} upload, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_mysql_oracle_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    dest_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity MySQL→Oracle: SELECT + executemany. Dest COUNT is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_mysql_oracle import copy_mysql_to_oracle
    from services.copy_mysql_pg import mysql_type_is_copy_safe
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.type_system import ddl_type

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"MySQL→Oracle COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    oracle_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if not mysql_type_is_copy_safe(declared):
            note_copy_decline(f"MySQL→Oracle COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        oracle_ddls.append(
            ddl_type("oracle", declared) if declared else "VARCHAR2(4000)"
        )

    try:
        result = copy_mysql_to_oracle(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            oracle_ddls=oracle_ddls,
            replace_destination=replace_destination,
            dest_schema=dest_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"MySQL→Oracle COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("MySQL→Oracle COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "select_mysql_executemany_oracle",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "empty_string_as_null_cells": snapshot.get("empty_string_as_null_cells") or 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    proof_line = "Proof: destination COUNT(*) equals source snapshot count."
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if dest_summary.get("shard_mode") == "pk" and dest_summary.get("partition_proof"):
        proof_line = (
            "Proof: destination COUNT(*) equals source snapshot count; "
            "each PK range dest COUNT matched its source range."
        )
        if skipped == len(dest_summary["partition_proof"]):
            proof_line += f" Resume skipped {skipped} complete range(s) (COUNT only)."
        elif skipped:
            proof_line += f" Resume skipped {skipped} complete range(s)."
    empty_cells = int(dest_summary.get("empty_string_as_null_cells") or 0)
    if empty_cells:
        proof_line += (
            f" Oracle VARCHAR2 stored {empty_cells} empty string(s) as NULL "
            "(engine law, not a row drop)."
        )
    split = dest_summary.get("copy_split") or "serial"
    ddl_log = [
        f"COPY MySQL {source_table} → Oracle {dest_table} "
        f"({result.source_rows:,} rows, SELECT + executemany, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_mysql_iceberg_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    dest_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity MySQL→Iceberg: SELECT + CSV + snapshot. Dest COUNT is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_mysql_iceberg import copy_mysql_to_iceberg
    from services.copy_mysql_pg import mysql_type_is_copy_safe
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.type_system import ddl_type

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"MySQL→Iceberg COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    iceberg_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if not mysql_type_is_copy_safe(declared):
            note_copy_decline(f"MySQL→Iceberg COPY declined: {source_col} type {declared} is not Iceberg COPY-safe")
            return None
        pairs.append((source_col, target_col))
        iceberg_ddls.append(ddl_type("iceberg", declared) if declared else "string")

    try:
        result = copy_mysql_to_iceberg(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            iceberg_ddls=iceberg_ddls,
            replace_destination=replace_destination,
            dest_schema=dest_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"MySQL→Iceberg COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("MySQL→Iceberg COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "select_mysql_csv_iceberg_snapshot",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "iceberg_write": snapshot.get("iceberg_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("iceberg_write") or "append"
    proof_line = (
        "Proof: Iceberg dest COUNT (file footers) equals source snapshot count. "
        "Not scan().count(). Empty dest is CoW snapshot append, not MERGE INTO."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY MySQL {source_table} → Iceberg {dest_table} "
        f"({result.source_rows:,} rows, SELECT + CSV + {write} snapshot, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_mysql_mongo_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity MySQL→Mongo: SELECT + insert_many. Dest count_documents is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_mysql_mongo import copy_mysql_to_mongo, mysql_mongo_type_is_copy_safe
    from services.copy_pg_mysql import mapping_is_plain_carry

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"MySQL→Mongo COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    mongo_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not mysql_mongo_type_is_copy_safe(declared):
            note_copy_decline(f"MySQL→Mongo COPY declined: {source_col} type {declared} is not Mongo COPY-safe")
            return None
        pairs.append((source_col, target_col))
        mongo_ddls.append(declared or "TEXT")

    try:
        result = copy_mysql_to_mongo(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            mongo_ddls=mongo_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"MySQL→Mongo COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("MySQL→Mongo COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "select_mysql_insert_many_mongo",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "mongo_write": snapshot.get("mongo_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("mongo_write") or "insert"
    proof_line = (
        "Proof: Mongo dest count_documents equals source snapshot count. "
        "Not estimatedDocumentCount. Empty dest is insert_many, not upsert."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY MySQL {source_table} → MongoDB {dest_table} "
        f"({result.source_rows:,} rows, SELECT + {write} insert_many, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_mysql_s3_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity MySQL→S3: SELECT CSV + upload_file. Dest artifact COUNT is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_mysql_s3 import copy_mysql_to_s3, mysql_s3_type_is_copy_safe
    from services.copy_pg_mysql import mapping_is_plain_carry

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"MySQL→S3 COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    s3_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not mysql_s3_type_is_copy_safe(declared):
            note_copy_decline(f"MySQL→S3 COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        s3_ddls.append(declared or "TEXT")

    try:
        result = copy_mysql_to_s3(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            s3_ddls=s3_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"MySQL→S3 COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("MySQL→S3 COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": snapshot.get("s3_key") or dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "select_mysql_upload_s3",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "s3_write": snapshot.get("s3_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("s3_write") or "insert"
    proof_line = (
        "Proof: S3 dest artifact COUNT equals source snapshot COUNT(*). "
        "Not aws s3 cp. Empty dest is PUT, not upsert. CSV HEADER is not a dest row."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY MySQL {source_table} → S3 {dest_table} "
        f"({result.source_rows:,} rows, SELECT CSV + {write} upload, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_mysql_sqlite_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    replace_destination: bool,
    incremental_mode: str = "",
    incremental_cursor: str = "",
    incremental_watermark: str | None = None,
    incremental_pk: str = "",
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity MySQL→SQLite: snapshot SELECT + executemany. Dest COUNT(*) before commit is the proof."""
    from connectors.sqlite_writer import sqlite_type
    from services.copy_fast_path import FastPathUnavailable, note_copy_decline
    from services.copy_incremental import (
        COPY_INCREMENTAL_MODES,
        copy_mysql_to_sqlite_incremental,
    )
    from services.copy_mysql_pg import mysql_type_is_copy_safe
    from services.copy_mysql_sqlite import copy_mysql_to_sqlite
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_sqlite_common import sqlite_type_is_copy_safe

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"MySQL→SQLite COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    sqlite_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not mysql_type_is_copy_safe(declared):
            note_copy_decline(
                f"MySQL→SQLite COPY declined: {source_col} type {declared} is not COPY-safe"
            )
            return None
        dest_ddl = sqlite_type(declared) if declared else "TEXT"
        if not sqlite_type_is_copy_safe(dest_ddl):
            note_copy_decline(
                f"MySQL→SQLite COPY declined: dest {target_col} type {dest_ddl} is not SQLite COPY-safe"
            )
            return None
        pairs.append((source_col, target_col))
        sqlite_ddls.append(dest_ddl)

    inc_mode = (incremental_mode or "").strip().lower()
    try:
        if inc_mode in COPY_INCREMENTAL_MODES:
            result = copy_mysql_to_sqlite_incremental(
                source_cfg=src_cfg,
                source_table=source_table,
                dest_cfg=dest_cfg,
                dest_table=dest_table,
                pairs=pairs,
                sqlite_ddls=sqlite_ddls,
                sync_mode=inc_mode,
                cursor_column=incremental_cursor,
                watermark=incremental_watermark,
                pk_column=incremental_pk,
            )
        else:
            result = copy_mysql_to_sqlite(
                source_cfg=src_cfg,
                source_table=source_table,
                dest_cfg=dest_cfg,
                dest_table=dest_table,
                pairs=pairs,
                sqlite_ddls=sqlite_ddls,
                replace_destination=replace_destination,
            )
    except FastPathUnavailable as exc:
        note_copy_decline(f"MySQL→SQLite COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("MySQL→SQLite COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    inc_wm = str(snapshot.get("incremental_watermark") or "")
    if inc_mode in COPY_INCREMENTAL_MODES:
        load_method = (
            "select_mysql_executemany_sqlite_incremental_deduped"
            if inc_mode == "incremental_deduped"
            else "select_mysql_executemany_sqlite_incremental_append"
        )
        sync_label = inc_mode
    else:
        load_method = "select_mysql_executemany_sqlite"
        sync_label = (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        )
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": load_method,
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": sync_label,
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "mysql_read": snapshot.get("mysql_read"),
        "sqlite_write": snapshot.get("sqlite_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    if inc_mode in COPY_INCREMENTAL_MODES:
        dest_summary["incremental_watermark"] = inc_wm
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("sqlite_write") or "insert"
    if inc_mode == "incremental_deduped":
        proof_line = (
            "Proof: staging COUNT(*) equals filtered source snapshot; dest PK ⋈ staging "
            "equals staging; dest COUNT(*) independently reread."
        )
    elif inc_mode == "incremental_append":
        proof_line = (
            "Proof: staging COUNT(*) equals filtered source snapshot; dest COUNT(*) "
            "equals dest_before + inserted (watermark boundary rows deduped; non-boundary duplicate PK fails closed)."
        )
    else:
        proof_line = (
            "Proof: SQLite dest COUNT(*) equals MySQL source snapshot COUNT(*). "
            "Not mysqldump / .import. Empty dest is executemany insert, not upsert."
        )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if inc_mode not in COPY_INCREMENTAL_MODES and split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    load_verb = (
        f"COPY+{inc_mode}"
        if inc_mode in COPY_INCREMENTAL_MODES
        else f"snapshot SELECT + {write} executemany"
    )
    ddl_log = [
        f"COPY MySQL {source_table} → SQLite {dest_table} "
        f"({result.source_rows:,} rows, {load_verb}, copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_sqlserver_mongo_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    source_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity SQL Server→Mongo: SELECT + insert_many. Dest count_documents is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_sqlserver_mongo import (
        copy_sqlserver_to_mongo,
        sqlserver_mongo_type_is_copy_safe,
    )

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"SQL Server→Mongo COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    mongo_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not sqlserver_mongo_type_is_copy_safe(declared):
            note_copy_decline(f"SQL Server→Mongo COPY declined: {source_col} type {declared} is not Mongo COPY-safe")
            return None
        pairs.append((source_col, target_col))
        mongo_ddls.append(declared or "NVARCHAR(MAX)")

    try:
        result = copy_sqlserver_to_mongo(
            source_cfg=src_cfg,
            source_schema=source_schema,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            mongo_ddls=mongo_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"SQL Server→Mongo COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("SQL Server→Mongo COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "select_sqlserver_insert_many_mongo",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "mongo_write": snapshot.get("mongo_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("mongo_write") or "insert"
    proof_line = (
        "Proof: Mongo dest count_documents equals source snapshot count. "
        "Not estimatedDocumentCount. Empty dest is insert_many, not upsert. Not BCP."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY SQL Server {source_table} → MongoDB {dest_table} "
        f"({result.source_rows:,} rows, SELECT + {write} insert_many, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_sqlserver_iceberg_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    source_schema: str,
    dest_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity SQL Server→Iceberg: SELECT + CSV + snapshot. Dest COUNT is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_sqlserver_iceberg import copy_sqlserver_to_iceberg
    from services.copy_sqlserver_pg import sqlserver_type_is_copy_safe
    from services.type_system import ddl_type

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"SQL Server→Iceberg COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    iceberg_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if not sqlserver_type_is_copy_safe(declared):
            note_copy_decline(f"SQL Server→Iceberg COPY declined: {source_col} type {declared} is not Iceberg COPY-safe")
            return None
        pairs.append((source_col, target_col))
        iceberg_ddls.append(ddl_type("iceberg", declared) if declared else "string")

    try:
        result = copy_sqlserver_to_iceberg(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            iceberg_ddls=iceberg_ddls,
            replace_destination=replace_destination,
            source_schema=source_schema,
            dest_schema=dest_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"SQL Server→Iceberg COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("SQL Server→Iceberg COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "select_sqlserver_csv_iceberg_snapshot",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "iceberg_write": snapshot.get("iceberg_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("iceberg_write") or "append"
    proof_line = (
        "Proof: Iceberg dest COUNT (file footers) equals source snapshot count. "
        "Not scan().count(). Empty dest is CoW snapshot append, not MERGE INTO."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY SQL Server {source_table} → Iceberg {dest_table} "
        f"({result.source_rows:,} rows, SELECT + CSV + {write} snapshot, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_oracle_iceberg_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    source_schema: str,
    dest_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity Oracle→Iceberg: SELECT + CSV + snapshot. Dest COUNT is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_iceberg_pg import iceberg_type_is_copy_safe
    from services.copy_oracle_iceberg import copy_oracle_to_iceberg
    from services.copy_oracle_pg import oracle_type_is_copy_safe
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.type_system import ddl_type

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"Oracle→Iceberg COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    iceberg_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not (
            oracle_type_is_copy_safe(declared) or iceberg_type_is_copy_safe(declared)
        ):
            note_copy_decline(f"Oracle→Iceberg COPY declined: {source_col} type {declared} is not Iceberg COPY-safe")
            return None
        pairs.append((source_col, target_col))
        iceberg_ddls.append(ddl_type("iceberg", declared) if declared else "string")

    try:
        result = copy_oracle_to_iceberg(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            iceberg_ddls=iceberg_ddls,
            replace_destination=replace_destination,
            source_schema=source_schema,
            dest_schema=dest_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"Oracle→Iceberg COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("Oracle→Iceberg COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "select_oracle_csv_iceberg_snapshot",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "iceberg_write": snapshot.get("iceberg_write"),
        "oracle_lock": snapshot.get("oracle_lock"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("iceberg_write") or "append"
    proof_line = (
        "Proof: Iceberg dest COUNT (file footers) equals source snapshot count. "
        "Not scan().count(). Empty dest is CoW snapshot append, not MERGE INTO."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY Oracle {source_table} → Iceberg {dest_table} "
        f"({result.source_rows:,} rows, SELECT + CSV + {write} snapshot, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_oracle_mongo_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    source_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity Oracle→Mongo: SELECT + insert_many. Dest count_documents is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_oracle_mongo import copy_oracle_to_mongo, oracle_mongo_type_is_copy_safe
    from services.copy_pg_mysql import mapping_is_plain_carry

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"Oracle→Mongo COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    mongo_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not oracle_mongo_type_is_copy_safe(declared):
            note_copy_decline(f"Oracle→Mongo COPY declined: {source_col} type {declared} is not Mongo COPY-safe")
            return None
        pairs.append((source_col, target_col))
        mongo_ddls.append(declared or "VARCHAR2(4000)")

    try:
        result = copy_oracle_to_mongo(
            source_cfg=src_cfg,
            source_schema=source_schema,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            mongo_ddls=mongo_ddls,
            replace_destination=replace_destination,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"Oracle→Mongo COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("Oracle→Mongo COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "select_oracle_insert_many_mongo",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "mongo_write": snapshot.get("mongo_write"),
        "oracle_lock": snapshot.get("oracle_lock"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("mongo_write") or "insert"
    proof_line = (
        "Proof: Mongo dest count_documents equals source snapshot count. "
        "Not estimatedDocumentCount. Empty dest is insert_many, not upsert. Not sqlldr."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY Oracle {source_table} → MongoDB {dest_table} "
        f"({result.source_rows:,} rows, SHARE-lock SELECT + {write} insert_many, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_oracle_mysql_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    source_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity Oracle→MySQL: SELECT + STRICT LOAD DATA. Dest COUNT is the proof."""
    from connectors.mysql_writer import mysql_type
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_oracle_mysql import copy_oracle_to_mysql
    from services.copy_oracle_pg import oracle_type_is_copy_safe
    from services.copy_pg_mysql import mapping_is_plain_carry

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"Oracle→MySQL COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    mysql_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if not oracle_type_is_copy_safe(declared):
            note_copy_decline(f"Oracle→MySQL COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        mysql_ddls.append(mysql_type(declared) if declared else "TEXT")

    try:
        result = copy_oracle_to_mysql(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            mysql_ddls=mysql_ddls,
            replace_destination=replace_destination,
            source_schema=source_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"Oracle→MySQL COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("Oracle→MySQL COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "select_oracle_load_data_mysql",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "oracle_lock": snapshot.get("oracle_lock"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    proof_line = "Proof: destination COUNT(*) equals source snapshot count."
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if dest_summary.get("shard_mode") == "pk" and dest_summary.get("partition_proof"):
        proof_line = (
            "Proof: destination COUNT(*) equals source snapshot count; "
            "each PK range dest COUNT matched its source range."
        )
        if skipped == len(dest_summary["partition_proof"]):
            proof_line += f" Resume skipped {skipped} complete range(s) (COUNT only)."
        elif skipped:
            proof_line += f" Resume skipped {skipped} complete range(s)."
    ddl_log = [
        f"COPY Oracle {source_table} → MySQL {dest_table} "
        f"({result.source_rows:,} rows, SELECT + STRICT LOAD DATA, tempfile, SHARE lock)",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_oracle_sqlite_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    source_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity Oracle→SQLite: SHARE-lock SELECT + executemany. Dest COUNT(*) before commit is the proof."""
    from connectors.sqlite_writer import sqlite_type
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_oracle_pg import oracle_type_is_copy_safe
    from services.copy_oracle_sqlite import copy_oracle_to_sqlite
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_sqlite_common import sqlite_type_is_copy_safe

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"Oracle→SQLite COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    sqlite_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not oracle_type_is_copy_safe(declared):
            note_copy_decline(f"Oracle→SQLite COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        dest_ddl = sqlite_type(declared) if declared else "TEXT"
        if not sqlite_type_is_copy_safe(dest_ddl):
            note_copy_decline(f"Oracle→SQLite COPY declined: dest {target_col} type {dest_ddl} is not SQLite COPY-safe")
            return None
        pairs.append((source_col, target_col))
        sqlite_ddls.append(dest_ddl)

    try:
        result = copy_oracle_to_sqlite(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            sqlite_ddls=sqlite_ddls,
            replace_destination=replace_destination,
            source_schema=source_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"Oracle→SQLite COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("Oracle→SQLite COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "select_oracle_executemany_sqlite",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "oracle_lock": snapshot.get("oracle_lock"),
        "oracle_read": snapshot.get("oracle_read"),
        "sqlite_write": snapshot.get("sqlite_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("sqlite_write") or "insert"
    proof_line = (
        "Proof: SQLite dest COUNT(*) equals Oracle source snapshot COUNT. "
        "Not sqlldr / .import. Empty dest is INSERT, not upsert."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY Oracle {source_table} → SQLite {dest_table} "
        f"({result.source_rows:,} rows, SHARE-lock SELECT + {write} executemany, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_oracle_s3_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    source_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity Oracle→S3: SHARE-lock SELECT CSV + upload. Dest artifact COUNT is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_oracle_pg import oracle_type_is_copy_safe
    from services.copy_oracle_s3 import copy_oracle_to_s3
    from services.copy_pg_mysql import mapping_is_plain_carry

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"Oracle→S3 COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    s3_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if declared and not oracle_type_is_copy_safe(declared):
            note_copy_decline(f"Oracle→S3 COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        s3_ddls.append(declared or "VARCHAR2(4000)")

    try:
        result = copy_oracle_to_s3(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            s3_ddls=s3_ddls,
            replace_destination=replace_destination,
            source_schema=source_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"Oracle→S3 COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("Oracle→S3 COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": snapshot.get("s3_key") or dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "select_oracle_upload_s3",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "oracle_lock": snapshot.get("oracle_lock"),
        "oracle_read": snapshot.get("oracle_read"),
        "s3_write": snapshot.get("s3_write"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    split = dest_summary.get("copy_split") or "serial"
    write = dest_summary.get("s3_write") or "insert"
    proof_line = (
        "Proof: S3 dest artifact COUNT equals Oracle source snapshot COUNT. "
        "Not sqlldr / Data Pump / aws s3 cp. Empty dest is PUT, not upsert. "
        "CSV HEADER is not a dest row."
    )
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if split == "skip" and skipped:
        proof_line += " Resume skipped complete dest (COUNT only)."
    ddl_log = [
        f"COPY Oracle {source_table} → S3 {dest_table} "
        f"({result.source_rows:,} rows, SHARE-lock SELECT CSV + {write} upload, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_sqlserver_oracle_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    source_schema: str,
    dest_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity SQL Server→Oracle: SELECT + executemany. Dest COUNT is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_sqlserver_oracle import copy_sqlserver_to_oracle
    from services.copy_sqlserver_pg import sqlserver_type_is_copy_safe
    from services.type_system import ddl_type

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"SQL Server→Oracle COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    oracle_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if not sqlserver_type_is_copy_safe(declared):
            note_copy_decline(f"SQL Server→Oracle COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        oracle_ddls.append(
            ddl_type("oracle", declared) if declared else "VARCHAR2(4000)"
        )

    try:
        result = copy_sqlserver_to_oracle(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            oracle_ddls=oracle_ddls,
            replace_destination=replace_destination,
            source_schema=source_schema,
            dest_schema=dest_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"SQL Server→Oracle COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("SQL Server→Oracle COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "select_sqlserver_executemany_oracle",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "empty_string_as_null_cells": snapshot.get("empty_string_as_null_cells") or 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "sqlserver_isolation": snapshot.get("sqlserver_isolation"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    proof_line = "Proof: destination COUNT(*) equals source snapshot count."
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if dest_summary.get("shard_mode") == "pk" and dest_summary.get("partition_proof"):
        proof_line = (
            "Proof: destination COUNT(*) equals source snapshot count; "
            "each PK range dest COUNT matched its source range."
        )
        if skipped == len(dest_summary["partition_proof"]):
            proof_line += f" Resume skipped {skipped} complete range(s) (COUNT only)."
        elif skipped:
            proof_line += f" Resume skipped {skipped} complete range(s)."
    empty_cells = int(dest_summary.get("empty_string_as_null_cells") or 0)
    if empty_cells:
        proof_line += (
            f" Oracle VARCHAR2 stored {empty_cells} empty string(s) as NULL "
            "(engine law, not a row drop)."
        )
    split = dest_summary.get("copy_split") or "serial"
    ddl_log = [
        f"COPY SQL Server {source_table} → Oracle {dest_table} "
        f"({result.source_rows:,} rows, SELECT + executemany, "
        f"copy_split={split})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_oracle_sqlserver_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    source_schema: str,
    dest_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity Oracle→SQL Server: SELECT + fast_executemany. Dest COUNT is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_oracle_pg import oracle_type_is_copy_safe
    from services.copy_oracle_sqlserver import copy_oracle_to_sqlserver
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.type_system import ddl_type

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"Oracle→SQL Server COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    sqlserver_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if not oracle_type_is_copy_safe(declared):
            note_copy_decline(f"Oracle→SQL Server COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        sqlserver_ddls.append(
            ddl_type("sqlserver", declared) if declared else "NVARCHAR(MAX)"
        )

    try:
        result = copy_oracle_to_sqlserver(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            sqlserver_ddls=sqlserver_ddls,
            replace_destination=replace_destination,
            source_schema=source_schema,
            dest_schema=dest_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"Oracle→SQL Server COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("Oracle→SQL Server COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "select_oracle_fast_executemany_sqlserver",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "oracle_lock": snapshot.get("oracle_lock"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    proof_line = "Proof: destination COUNT(*) equals source snapshot count."
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if dest_summary.get("shard_mode") == "pk" and dest_summary.get("partition_proof"):
        proof_line = (
            "Proof: destination COUNT(*) equals source snapshot count; "
            "each PK range dest COUNT matched its source range."
        )
        if skipped == len(dest_summary["partition_proof"]):
            proof_line += f" Resume skipped {skipped} complete range(s) (COUNT only)."
        elif skipped:
            proof_line += f" Resume skipped {skipped} complete range(s)."
    split = dest_summary.get("copy_split") or "serial"
    ddl_log = [
        f"COPY Oracle {source_table} → SQL Server {dest_table} "
        f"({result.source_rows:,} rows, SELECT + fast_executemany, "
        f"copy_split={split}, SHARE lock)",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_sqlserver_sqlserver_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    source_schema: str,
    dest_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity SQL Server→SQL Server: INSERT SELECT. Dest COUNT is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.copy_sqlserver_sqlserver import copy_sqlserver_to_sqlserver
    from services.type_system import ddl_type

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"SQL Server→SQL Server copy declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    sqlserver_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        pairs.append((source_col, target_col))
        sqlserver_ddls.append(
            ddl_type("sqlserver", declared) if declared else "NVARCHAR(MAX)"
        )

    try:
        result = copy_sqlserver_to_sqlserver(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            sqlserver_ddls=sqlserver_ddls,
            replace_destination=replace_destination,
            source_schema=source_schema,
            dest_schema=dest_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"SQL Server→SQL Server copy declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("SQL Server→SQL Server copy failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "insert_select_sqlserver_same_instance",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": dict(result.source_snapshot or {}),
        "copy_workers": int((result.source_snapshot or {}).get("copy_workers") or 1),
        "copy_partitions": (result.source_snapshot or {}).get("copy_partitions"),
        "partitions_skipped": (result.source_snapshot or {}).get("partitions_skipped"),
        "shard_mode": (result.source_snapshot or {}).get("shard_mode"),
        "copy_split": (result.source_snapshot or {}).get("copy_split"),
        "sqlserver_isolation": (result.source_snapshot or {}).get("sqlserver_isolation"),
        "partition_proof": list(
            (result.source_snapshot or {}).get("partition_proof") or []
        ),
    }
    proof_line = "Proof: destination COUNT(*) equals source snapshot count."
    if dest_summary.get("shard_mode") == "pk" and dest_summary.get("partition_proof"):
        proof_line = (
            "Proof: destination COUNT(*) equals source snapshot count; "
            "each PK range dest COUNT matched its source range."
        )
        skipped = int(dest_summary.get("partitions_skipped") or 0)
        if skipped == len(dest_summary["partition_proof"]):
            proof_line += f" Resume skipped {skipped} complete range(s) (COUNT only)."
        elif skipped:
            proof_line += f" Resume skipped {skipped} complete range(s)."
    isolation = dest_summary.get("sqlserver_isolation") or "holdlock"
    ddl_log = [
        f"COPY SQL Server {source_table} → SQL Server {dest_table} "
        f"({result.source_rows:,} rows, INSERT SELECT, {isolation})",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_oracle_oracle_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    source_schema: str,
    dest_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity Oracle→Oracle: INSERT SELECT. Dest COUNT is the proof."""
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_oracle_oracle import copy_oracle_to_oracle
    from services.copy_pg_mysql import mapping_is_plain_carry
    from services.type_system import ddl_type

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"Oracle→Oracle copy declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    oracle_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        pairs.append((source_col, target_col))
        oracle_ddls.append(
            ddl_type("oracle", declared) if declared else "VARCHAR2(4000)"
        )

    try:
        result = copy_oracle_to_oracle(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=dest_table,
            pairs=pairs,
            oracle_ddls=oracle_ddls,
            replace_destination=replace_destination,
            source_schema=source_schema,
            dest_schema=dest_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"Oracle→Oracle copy declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("Oracle→Oracle copy failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "insert_select_oracle_same_instance",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": dict(result.source_snapshot or {}),
        "copy_workers": int((result.source_snapshot or {}).get("copy_workers") or 1),
        "copy_partitions": (result.source_snapshot or {}).get("copy_partitions"),
        "partitions_skipped": (result.source_snapshot or {}).get("partitions_skipped"),
        "shard_mode": (result.source_snapshot or {}).get("shard_mode"),
        "copy_split": (result.source_snapshot or {}).get("copy_split"),
        "oracle_lock": (result.source_snapshot or {}).get("oracle_lock"),
        "partition_proof": list(
            (result.source_snapshot or {}).get("partition_proof") or []
        ),
    }
    proof_line = "Proof: destination COUNT(*) equals source snapshot count."
    if dest_summary.get("shard_mode") == "pk" and dest_summary.get("partition_proof"):
        proof_line = (
            "Proof: destination COUNT(*) equals source snapshot count; "
            "each PK range dest COUNT matched its source range."
        )
        skipped = int(dest_summary.get("partitions_skipped") or 0)
        if skipped == len(dest_summary["partition_proof"]):
            proof_line += f" Resume skipped {skipped} complete range(s) (COUNT only)."
        elif skipped:
            proof_line += f" Resume skipped {skipped} complete range(s)."
    ddl_log = [
        f"COPY Oracle {source_table} → Oracle {dest_table} "
        f"({result.source_rows:,} rows, INSERT SELECT, SHARE lock)",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _try_oracle_pg_copy_fast_path(
    *,
    source_table: str,
    dest_table: str,
    mappings: list[dict],
    schema: dict[str, str],
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    dest_type: str,
    source_schema: str,
    dest_schema: str,
    replace_destination: bool,
) -> tuple[int, list[str], dict[str, Any], list[str]] | None:
    """Identity Oracle→PG: SELECT + COPY FROM STDIN. Dest COUNT is the proof."""
    from connectors.postgresql_writer import pg_type
    from services.copy_fast_path import FastPathUnavailable
    from services.copy_oracle_pg import copy_oracle_to_postgres, oracle_type_is_copy_safe
    from services.copy_pg_mysql import mapping_is_plain_carry

    ok, reason = mapping_is_plain_carry(mappings)
    if not ok:
        note_copy_decline(f"Oracle→PG COPY declined: {reason}")
        return None

    pairs: list[tuple[str, str]] = []
    pg_ddls: list[str] = []
    for item in mappings:
        source_col = str(item.get("source") or "").strip()
        target_col = str(item.get("target") or "").strip()
        declared = declared_copy_carrier(item, schema, source_col, target_col)
        if not oracle_type_is_copy_safe(declared):
            note_copy_decline(f"Oracle→PG COPY declined: {source_col} type {declared} is not COPY-safe")
            return None
        pairs.append((source_col, target_col))
        pg_ddls.append(pg_type(copy_create_carrier(item, declared)) if declared else "TEXT")

    try:
        result = copy_oracle_to_postgres(
            source_cfg=src_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_schema=dest_schema or "public",
            dest_table=dest_table,
            pairs=pairs,
            pg_ddls=pg_ddls,
            replace_destination=replace_destination,
            source_schema=source_schema,
        )
    except FastPathUnavailable as exc:
        note_copy_decline(f"Oracle→PG COPY declined: {exc}")
        return None
    except Exception as exc:
        logger.warning("Oracle→PG COPY failed after starting: %s", exc)
        raise

    columns = [p[1] for p in pairs]
    snapshot = dict(result.source_snapshot or {})
    dest_summary: dict[str, Any] = {
        "type": dest_type,
        "table": dest_table,
        "rows_written": result.source_rows,
        "checksum": result.target_checksum,
        "load_method": "select_oracle_copy_from_stdin_pg",
        "source_row_count": result.source_rows,
        "source_row_count_source": "engine_population_in_snapshot",
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "sync_mode": (
            "full_refresh_append" if not replace_destination else "full_refresh_overwrite"
        ),
        "proof_scope": result.proof_scope,
        "dest_table_existed_before": result.dest_table_existed_before,
        "source_snapshot": snapshot,
        "copy_workers": int(snapshot.get("copy_workers") or 1),
        "copy_partitions": snapshot.get("copy_partitions"),
        "partitions_skipped": snapshot.get("partitions_skipped"),
        "shard_mode": snapshot.get("shard_mode"),
        "copy_split": snapshot.get("copy_split"),
        "oracle_lock": snapshot.get("oracle_lock"),
        "partition_proof": list(snapshot.get("partition_proof") or []),
    }
    proof_line = "Proof: destination COUNT(*) equals source snapshot count."
    skipped = int(dest_summary.get("partitions_skipped") or 0)
    if dest_summary.get("shard_mode") == "pk" and dest_summary.get("partition_proof"):
        proof_line = (
            "Proof: destination COUNT(*) equals source snapshot count; "
            "each PK range dest COUNT matched its source range."
        )
        if skipped == len(dest_summary["partition_proof"]):
            proof_line += f" Resume skipped {skipped} complete range(s) (COUNT only)."
        elif skipped:
            proof_line += f" Resume skipped {skipped} complete range(s)."
    ddl_log = [
        f"COPY Oracle {source_table} → PostgreSQL {dest_table} "
        f"({result.source_rows:,} rows, SELECT + COPY FROM STDIN, SHARE lock)",
        proof_line,
    ]
    return result.rows_copied, ddl_log, dest_summary, columns


def _pg_connect_for_probe(cfg: dict[str, Any]) -> Any:
    from connectors.postgresql_conn import get_connection

    return get_connection(
        host=cfg.get("host", ""),
        port=int(cfg.get("port") or 5432),
        database=cfg.get("database", ""),
        username=cfg.get("username", ""),
        password=cfg.get("password", ""),
        connection_string=cfg.get("connection_string", ""),
        ssl=bool(cfg.get("ssl", False)),
    )
