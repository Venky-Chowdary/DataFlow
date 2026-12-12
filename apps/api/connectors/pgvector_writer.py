"""pgvector destination writer — turns rows into embedded vector chunks.

This writer is the first vector-DB destination in Datawrap. It reuses the
semantic chunking and embedding service in `services/vectorization.py` so that
any source row with textual content can be indexed for RAG without manual
field mapping.
"""

from __future__ import annotations

import importlib.util
import hashlib
import logging
import re
from dataclasses import dataclass
from typing import Any, Callable

from services.value_serializer import json_dumps_exact_numbers
from services.vectorization import vectorize_records

from connectors.postgresql_conn import get_connection
from connectors.writer_common import WriteResult as _WriteResult

logger = logging.getLogger(__name__)


@dataclass
class WriteResult(_WriteResult):
    driver: str = "psycopg2"
    load_method: str = "pgvector_upsert"


def _vector_literal(vector: list[float] | None) -> str | None:
    if not vector:
        return None
    return "[" + ",".join(str(v) for v in vector) + "]"


def _pgvector_live_embedding_dim(
    cur: Any,
    schema: str,
    table_name: str,
    *,
    column: str = "embedding",
) -> int | None:
    """Read live ``vector(n)`` typmod for the embedding column.

    Uses ``format_type`` so we never guess atttypmod encoding across pgvector
    versions. Missing table/column → ``None`` (caller fail-closed).
    """
    from psycopg2 import sql

    cur.execute(
        sql.SQL(
            """
            SELECT format_type(a.atttypid, a.atttypmod)
            FROM pg_attribute a
            JOIN pg_class c ON c.oid = a.attrelid
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = %s
              AND c.relname = %s
              AND a.attname = %s
              AND a.attnum > 0
              AND NOT a.attisdropped
            """
        ),
        (schema, table_name, column),
    )
    row = cur.fetchone()
    if not row or not row[0]:
        return None
    formatted = str(row[0]).lower().replace(" ", "")
    match = re.fullmatch(r"(?:vector|halfvec)\((\d+)\)", formatted)
    if not match:
        # Unbounded vector / non-vector type — refuse invent.
        return None
    try:
        dim = int(match.group(1))
    except (TypeError, ValueError):
        return None
    return dim if dim > 0 else None


def _pgvector_live_embedding_storage(
    cur: Any,
    schema: str,
    table_name: str,
    *,
    column: str = "embedding",
) -> str | None:
    from psycopg2 import sql

    cur.execute(
        sql.SQL(
            """
            SELECT format_type(a.atttypid, a.atttypmod)
            FROM pg_attribute a
            JOIN pg_class c ON c.oid = a.attrelid
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = %s
              AND c.relname = %s
              AND a.attname = %s
              AND a.attnum > 0
              AND NOT a.attisdropped
            """
        ),
        (schema, table_name, column),
    )
    row = cur.fetchone()
    if not row or not row[0]:
        return None
    match = re.fullmatch(r"(vector|halfvec)\(\d+\)", str(row[0]).lower().replace(" ", ""))
    return match.group(1) if match else None


def _pgvector_extension_version(cur: Any) -> tuple[int, int, int] | None:
    cur.execute("SELECT extversion FROM pg_extension WHERE extname = 'vector'")
    row = cur.fetchone()
    if not row or not row[0]:
        return None
    match = re.match(r"^(\d+)\.(\d+)(?:\.(\d+))?", str(row[0]).strip())
    return (
        (int(match.group(1)), int(match.group(2)), int(match.group(3) or 0))
        if match
        else None
    )


def _pgvector_storage_version_error(cur: Any, storage: str) -> str | None:
    if storage != "halfvec":
        return None
    version = _pgvector_extension_version(cur)
    if version is None:
        return "Could not determine the installed pgvector extension version."
    if version < (0, 7, 0):
        return (
            f"halfvec storage requires pgvector 0.7.0 or newer; found "
            f"{'.'.join(map(str, version))}. Upgrade pgvector or use vector storage."
        )
    return None


def _pgvector_integer_option(
    value: Any,
    *,
    name: str,
    default: int,
    minimum: int,
    maximum: int,
) -> int:
    if value is None:
        parsed = default
    elif isinstance(value, bool):
        raise ValueError(f"{name} must be an integer from {minimum} to {maximum}")
    elif isinstance(value, int):
        parsed = value
    elif isinstance(value, str) and re.fullmatch(r"[0-9]+", value.strip()):
        parsed = int(value.strip())
    else:
        raise ValueError(f"{name} must be an integer from {minimum} to {maximum}")
    if not minimum <= parsed <= maximum:
        raise ValueError(f"{name} must be an integer from {minimum} to {maximum}")
    return parsed


def _pgvector_index_name(schema: str, table_name: str, kind: str) -> str:
    digest = hashlib.sha256(f"{schema}\x1f{table_name}\x1f{kind}".encode()).hexdigest()[:10]
    prefix = re.sub(r"[^A-Za-z0-9_]", "_", f"dfv_{kind}_{table_name}")[:50]
    return f"{prefix}_{digest}"


def _pgvector_ensure_source_index(cur: Any, schema: str, table_name: str) -> None:
    from psycopg2 import sql

    schema_id = sql.Identifier(schema)
    table_id = sql.Identifier(table_name)
    cur.execute(
        sql.SQL("ALTER TABLE {}.{} ADD COLUMN IF NOT EXISTS source_id TEXT").format(
            schema_id, table_id
        )
    )
    cur.execute(
        sql.SQL("CREATE INDEX IF NOT EXISTS {} ON {}.{} USING btree (source_id)").format(
            sql.Identifier(_pgvector_index_name(schema, table_name, "source")),
            schema_id,
            table_id,
        )
    )


def _pgvector_ensure_hnsw_index(
    cur: Any,
    schema: str,
    table_name: str,
    *,
    storage: str,
    m: int,
    ef_construction: int,
) -> str | None:
    from psycopg2 import sql

    version = _pgvector_extension_version(cur)
    if version is None or version < (0, 5, 0):
        found = ".".join(map(str, version)) if version else "unknown"
        return (
            f"HNSW indexing requires pgvector 0.5.0 or newer; found {found}. "
            "Upgrade pgvector or set vector_index to none."
        )
    live_storage = _pgvector_live_embedding_storage(cur, schema, table_name)
    if live_storage != storage:
        return (
            f"pgvector embedding column uses {live_storage or 'an unsupported type'}, "
            f"but vector_storage is {storage}. Use a new table or restore the "
            "stored vector_storage setting."
        )
    operator_class = "halfvec_cosine_ops" if storage == "halfvec" else "vector_cosine_ops"
    cur.execute(
        sql.SQL(
            "CREATE INDEX IF NOT EXISTS {} ON {}.{} USING hnsw "
            "(embedding {}) WITH (m = {}, ef_construction = {})"
        ).format(
            sql.Identifier(_pgvector_index_name(schema, table_name, "hnsw")),
            sql.Identifier(schema),
            sql.Identifier(table_name),
            sql.SQL(operator_class),
            sql.Literal(m),
            sql.Literal(ef_construction),
        )
    )
    return None


def pgvector_extension_unavailable_reason(exc: BaseException) -> str | None:
    """Named operator error when the host has no usable ``vector`` type.

    A listening :5432 is not proof pgvector is installed. Tests skip on
    capability; a live write must not dump a raw ``vector.control`` traceback
    as if the transfer algorithm failed.
    """
    text = str(exc).lower()
    host_miss = "vector.control" in text or (
        "vector" in text
        and (
            "is not available" in text
            or 'type "vector" does not exist' in text
            or "type 'vector' does not exist" in text
            or "permission denied to create extension" in text
        )
    )
    if not host_miss:
        return None
    return (
        "PostgreSQL has no usable pgvector extension on this host "
        "(vector.control missing, or the role cannot CREATE EXTENSION vector). "
        "Install pgvector or pick a different destination. "
        "A listening :5432 is not proof the vector type exists."
    )


_PGVECTOR_RESERVED = frozenset(
    {
        "id",
        "content",
        "embedding",
        "metadata",
        "source_id",
        "chunk_index",
        "created_at",
    }
)
_PG_DDL_TOKEN = re.compile(
    r"^[A-Za-z][A-Za-z0-9_ ]*(\(\d+(,\s*\d+)?\))?$"
)


def _pgvector_typed_extras(
    mappings: list[dict] | None,
    column_types: dict[str, str] | None,
) -> list[tuple[str, str]]:
    """Mapped scalars that must be real Postgres columns, not only JSON text.

    The skeleton table keeps id/content/embedding/metadata. A price mapped as
    DECIMAL used to survive only as text inside ``content`` / ``metadata``
    because the unknown-dialect DDL path stamped TEXT. ``ddl_type`` now
    returns NUMERIC; this adds that column and the writer binds it by name.
    """
    from services.type_system import ddl_type

    out: list[tuple[str, str]] = []
    seen: set[str] = set()
    for mapping in mappings or []:
        source = str(mapping.get("source") or "").strip()
        target = str(mapping.get("target") or source).strip()
        folded = target.casefold()
        if not target or folded in _PGVECTOR_RESERVED or folded in seen:
            continue
        declared = str(
            mapping.get("target_type") or mapping.get("dest_type") or ""
        ).strip()
        if not declared and column_types:
            declared = str(
                column_types.get(target) or column_types.get(source) or ""
            ).strip()
        if not declared:
            continue
        try:
            token = str(ddl_type("pgvector", declared) or "").strip()
        except (TypeError, ValueError):
            continue
        if not token or not _PG_DDL_TOKEN.fullmatch(token):
            continue
        # Strings and JSON already live in content / metadata. A JSONB extra
        # would bind a dict the adapter cannot send, and a TEXT extra would
        # recreate the defect this function exists to avoid.
        base = token.split("(", 1)[0].strip().upper()
        if base in {
            "TEXT",
            "VARCHAR",
            "CHAR",
            "CHARACTER",
            "CHARACTER VARYING",
            "JSON",
            "JSONB",
        }:
            continue
        seen.add(folded)
        out.append((target, token))
    return out


def _nest_declared_json(
    records: list[dict[str, Any]], value_types: dict[str, str]
) -> None:
    """Parse each declared-JSON cell's object/array text into the value itself.

    JSON / JSONB columns never become typed extras (see above): they live in
    ``metadata`` only, so the document should hold the nested value. Numbers
    are decoded exactly (``json_loads_exact``); text that is not a JSON object
    or array stays as it was.
    """
    from services.type_system import normalize_logical_type
    from services.value_serializer import json_loads_exact

    json_keys = {
        key for key, declared in (value_types or {}).items()
        if normalize_logical_type(str(declared or "")) == "json"
    }
    if not json_keys:
        return
    for record in records or []:
        if not isinstance(record, dict):
            continue
        for key in json_keys & set(record):
            value = record[key]
            if not isinstance(value, str) or value.strip()[:1] not in {"{", "["}:
                continue
            try:
                parsed = json_loads_exact(value)
            except ValueError:
                continue
            if isinstance(parsed, (dict, list)):
                record[key] = parsed


def _pgvector_extra_cells(
    metadata: dict[str, Any] | None,
    extras: list[tuple[str, str]],
) -> list[Any]:
    """Bind each typed extra by destination column name.

    Vector metadata is keyed by the mapped target (and the source header).
    Oracle-style case fold is unambiguous only: two different casings of the
    same name do not pick a value.
    """
    from services.column_case import lookup_row_value

    return [lookup_row_value(metadata, name) for name, _ddl in extras]


def _exec_schema_table(
    cur: Any,
    schema: str,
    table_name: str,
    dimension: int,
    extras: list[tuple[str, str]] | None = None,
    *,
    vector_storage: str = "vector",
) -> None:
    from psycopg2 import sql

    schema_id = sql.Identifier(schema)
    table_id = sql.Identifier(table_name)
    try:
        cur.execute("CREATE EXTENSION IF NOT EXISTS vector;")
    except Exception as exc:
        named = pgvector_extension_unavailable_reason(exc)
        if named:
            raise RuntimeError(named) from exc
        raise
    if vector_storage not in {"vector", "halfvec"}:
        raise ValueError("vector_storage must be 'vector' or 'halfvec'")
    storage_error = _pgvector_storage_version_error(cur, vector_storage)
    if storage_error:
        raise RuntimeError(storage_error)
    cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(schema_id))
    # Literal double braces in SQL so psycopg2.sql does not treat '{}' as a format placeholder.
    cur.execute(
        sql.SQL(
            """
            CREATE TABLE IF NOT EXISTS {}.{} (
                id TEXT PRIMARY KEY,
                content TEXT,
                embedding {}(%s),
                metadata JSONB DEFAULT '{{}}',
                source_id TEXT,
                chunk_index INT DEFAULT 0,
                created_at TIMESTAMP DEFAULT now()
            )
            """
        ).format(schema_id, table_id, sql.SQL(vector_storage)),
        (dimension,),
    )
    for name, ddl in extras or []:
        cur.execute(
            sql.SQL("ALTER TABLE {}.{} ADD COLUMN IF NOT EXISTS {} {}").format(
                schema_id,
                table_id,
                sql.Identifier(name),
                sql.SQL(ddl),
            )
        )


def _pgvector_gate_existing_physical(
    *,
    host: str,
    port: int,
    database: str,
    username: str,
    password: str,
    connection_string: str,
    ssl: bool,
    schema: str,
    table_name: str,
    mapped_targets: list[str],
    mapped_value_types: dict[str, str] | None,
    studio_live: dict[str, Any] | None,
    studio_typed_all: bool,
) -> tuple[bool, dict[str, str] | None, str | None]:
    """Probe the existing table and resolve write-time field types.

    Returns ``(table_existed, write_types|None, error|None)``.
    """
    from connectors.postgresql_writer import _fetch_pg_column_types
    from connectors.writer_common import require_physical_types_for_existing_table

    sch = schema or "public"
    live: dict[str, str] = {}
    if isinstance(studio_live, dict):
        live.update({str(k): str(v) for k, v in studio_live.items() if k and v})

    conn = get_connection(
        host=host,
        port=port,
        database=database,
        username=username,
        password=password,
        connection_string=connection_string,
        ssl=ssl,
    )
    try:
        with conn.cursor() as cur:
            from connectors.sql_identifiers import pg_regclass_literal

            cur.execute(
                "SELECT to_regclass(%s)",
                (pg_regclass_literal(sch, table_name),),
            )
            existed = cur.fetchone()[0] is not None
            if not existed:
                # Create-new: any Studio (incl. partial) → prepare fail-closes;
                # no Studio → Map bind.
                return False, (live if live else None), None
            physical = _fetch_pg_column_types(cur, sch, table_name)
            if not physical and not studio_typed_all:
                return True, None, (
                    f"pgvector table {sch}.{table_name} exists but live column "
                    "types were unavailable — refuse Map VARCHAR bind "
                    "(empty→NULL invent risk). Re-check grants."
                )
            live.update(physical)
            # Gate only real table scalars (id/content/source_id/chunk_index/…)
            # — other mapped fields land in JSONB metadata and must not trip
            # require_physical. Known scalars still gate when information_schema
            # is partial (invent cliff).
            _scalar = {
                "id",
                "content",
                "source_id",
                "chunk_index",
                "created_at",
            }
            mapped_existing = [
                c
                for c in mapped_targets
                if c
                and str(c).lower() != "embedding"
                and (
                    str(c).lower() in _scalar
                    or c in physical
                    or str(c).lower() in physical
                    or str(c).upper() in physical
                )
            ]
            effective = dict(live)
            if isinstance(studio_live, dict):
                for c in mapped_existing:
                    if (
                        effective.get(c)
                        or effective.get(str(c).lower())
                        or effective.get(str(c).upper())
                    ):
                        continue
                    st = str(studio_live.get(c) or "").strip()
                    if st:
                        effective[c] = st
            if mapped_existing:
                phys_err = require_physical_types_for_existing_table(
                    table_existed=True,
                    physical=effective,
                    dialect_label="pgvector",
                    target_cols=mapped_existing,
                )
                if phys_err:
                    return True, None, phys_err
            # Remaining mapped fields are JSONB payload members, but the JSONB
            # carrier type is not the member's logical type. Preserve the Map/
            # source type so text members stay text instead of being JSON-quoted.
            mapped_value_types = mapped_value_types or {}
            for col in mapped_targets:
                if not col or str(col).lower() == "embedding":
                    continue
                if (
                    effective.get(col)
                    or effective.get(str(col).lower())
                    or effective.get(str(col).upper())
                ):
                    continue
                effective[col] = str(
                    mapped_value_types.get(col)
                    or mapped_value_types.get(str(col).lower())
                    or "TEXT"
                )
            return True, effective, None
    finally:
        conn.close()


def write_mapped_rows(
    *,
    host: str,
    port: int,
    database: str,
    username: str,
    password: str,
    schema: str,
    connection_string: str,
    ssl: bool,
    table_name: str,
    headers: list[str],
    data_rows: list[list[str]],
    mappings: list[dict],
    column_types: dict[str, str],
    on_checkpoint: Callable[[int, int, int], None] | None = None,
    create_table: bool = True,
    error_policy: str | None = None,
    content_column: str | None = None,
    embedding_column: str | None = None,
    metadata_columns: list[str] | None = None,
    exclude_pii_columns: list[str] | None = None,
    embedding_model: str | None = None,
    chunk_size: int = 512,
    chunk_overlap: int = 50,
    skip_chunking: bool = False,
    chunk_strategy: str = "recursive",
    chunk_unit: str = "chars",
    chunk_tokenizer: Any = None,
    text_template: str | None = None,
    durable_embedding_cache: bool | None = None,
    **_kwargs: Any,
) -> WriteResult:
    """Write text rows as embedded chunks into a PostgreSQL pgvector table."""
    vector_storage = str(_kwargs.get("vector_storage") or "vector").strip().lower()
    vector_index = str(_kwargs.get("vector_index") or "none").strip().lower()
    if vector_storage not in {"vector", "halfvec"}:
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=table_name,
            target_schema=schema or "public",
            checksum="",
            chunks_completed=0,
            error="vector_storage must be 'vector' or 'halfvec'.",
        )
    if vector_index not in {"none", "hnsw"}:
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=table_name,
            target_schema=schema or "public",
            checksum="",
            chunks_completed=0,
            error="vector_index must be 'none' or 'hnsw'.",
        )
    hnsw_m = 16
    hnsw_ef_construction = 64
    if vector_index == "hnsw":
        try:
            hnsw_m = _pgvector_integer_option(
                _kwargs.get("vector_hnsw_m"),
                name="vector_hnsw_m",
                default=16,
                minimum=2,
                maximum=100,
            )
            hnsw_ef_construction = _pgvector_integer_option(
                _kwargs.get("vector_hnsw_ef_construction"),
                name="vector_hnsw_ef_construction",
                default=64,
                minimum=4,
                maximum=1000,
            )
        except ValueError as exc:
            return WriteResult(
                ok=False,
                rows_written=0,
                table_name=table_name,
                target_schema=schema or "public",
                checksum="",
                chunks_completed=0,
                error=str(exc),
            )
    logger.info(
        "Vector write target=%s.%s strategy=%s size=%s overlap=%s unit=%s template=%s",
        schema or "public",
        table_name,
        chunk_strategy,
        chunk_size,
        chunk_overlap,
        chunk_unit,
        "on" if text_template is not None else "off",
    )
    if text_template is not None:
        from services.vector_template import (
            TemplateConfigError,
            _mapped_excluded_fields,
            _mapped_template_fields,
            validate_template,
        )

        try:
            validate_template(
                text_template,
                available_fields=_mapped_template_fields(headers, mappings),
                excluded_fields=_mapped_excluded_fields(
                    exclude_pii_columns or (), mappings
                ),
            )
        except TemplateConfigError as exc:
            return WriteResult(
                ok=False,
                rows_written=0,
                table_name=table_name,
                target_schema=schema or "public",
                checksum="",
                chunks_completed=0,
                error=f"Invalid vector text template: {exc}",
            )
    if importlib.util.find_spec("psycopg2") is None:
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=table_name,
            target_schema=schema or "public",
            checksum="",
            chunks_completed=0,
            error="psycopg2 is required for pgvector writes",
            driver="none",
        )

    from services.vector_sync import (
        MAPPING_REJECTION_CLEANUP_WARNING,
        defer_stale_cleanup_for_mapping_rejections,
        log_stale_cleanup_skipped,
        stale_cleanup_meta,
        stale_cleanup_skipped_docs,
        vector_dimension_hint,
    )
    from connectors.writer_common import prepare_records_for_vector_write
    from services.embedding_providers import (
        EmbeddingProviderError,
        EmbeddingUsage,
        create_embedding_usage,
        provider_extra_from_options,
    )
    from services.type_ddl_specialty import pgvector_dimension_limit_error

    pk_cols = list(
        _kwargs.get("destination_pk_columns")
        or _kwargs.get("conflict_columns")
        or []
    ) or None
    studio_live = _kwargs.get("destination_column_types")
    embedding_extra = provider_extra_from_options(_kwargs)
    usage = EmbeddingUsage(
        provider=(embedding_model or "unknown").split("/", 1)[0],
        model=embedding_model or "unknown",
    )
    if embedding_column:
        dimension_hint_records, _, _ = prepare_records_for_vector_write(
            headers=headers,
            data_rows=data_rows,
            mappings=mappings,
            column_types=column_types,
            error_policy=error_policy,
            dest_kind="pgvector",
            destination_pk_columns=pk_cols,
            stream_contracts=_kwargs.get("stream_contracts"),
            contract_primary_key=_kwargs.get("contract_primary_key"),
            label="pgvector",
            destination_column_nullability=_kwargs.get(
                "destination_column_nullability"
            ),
            destination_column_types=(
                studio_live if isinstance(studio_live, dict) else None
            ),
        )
    else:
        dimension_hint_records = ()
    dimension_hint = vector_dimension_hint(
        embedding_model,
        embedding_extra,
        records=dimension_hint_records,
        embedding_column=embedding_column,
    )
    if dimension_hint is not None:
        dimension_error = pgvector_dimension_limit_error(
            dimension_hint,
            storage=vector_storage,
            index=vector_index,
        )
        if dimension_error:
            return WriteResult(
                ok=False,
                rows_written=0,
                table_name=table_name,
                target_schema=schema or "public",
                checksum="",
                chunks_completed=0,
                error=dimension_error,
                meta={"embedding_usage": usage.to_dict()},
            )

    mapped_targets = [
        str(m.get("target") or m.get("source") or "").strip()
        for m in (mappings or [])
        if str(m.get("target") or m.get("source") or "").strip()
    ]
    if not mapped_targets:
        mapped_targets = [str(h) for h in (headers or []) if h]
    studio_typed_all = (
        isinstance(studio_live, dict)
        and bool(mapped_targets)
        and all(str(studio_live.get(c) or "").strip() for c in mapped_targets)
    )
    mapped_value_types = {}
    for mapping in mappings or []:
        target = str(mapping.get("target") or mapping.get("source") or "").strip()
        source = str(mapping.get("source") or "").strip()
        value_type = (
            mapping.get("target_type")
            or column_types.get(source)
            or column_types.get(target)
        )
        if target and value_type:
            mapped_value_types[target] = str(value_type)
    _existed, gated_types, gate_err = _pgvector_gate_existing_physical(
        host=host,
        port=port,
        database=database,
        username=username,
        password=password,
        connection_string=connection_string,
        ssl=ssl,
        schema=schema or "public",
        table_name=table_name,
        mapped_targets=mapped_targets,
        mapped_value_types=mapped_value_types,
        studio_live=studio_live if isinstance(studio_live, dict) else None,
        studio_typed_all=studio_typed_all,
    )
    if gate_err:
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=table_name,
            target_schema=schema or "public",
            checksum="",
            chunks_completed=0,
            error=gate_err,
        )
    records, map_rejected, map_abort = prepare_records_for_vector_write(
        headers=headers,
        data_rows=data_rows,
        mappings=mappings,
        column_types=column_types,
        error_policy=error_policy,
        dest_kind="pgvector",
        destination_pk_columns=pk_cols,
        stream_contracts=_kwargs.get("stream_contracts"),
        contract_primary_key=_kwargs.get("contract_primary_key"),
        label="pgvector",
        destination_column_nullability=_kwargs.get("destination_column_nullability"),
        destination_column_types=gated_types,
        keep_null=True,
    )
    if map_abort:
        from services.vector_sync import _rejected_doc_keys

        skipped_docs = stale_cleanup_skipped_docs(
            _rejected_doc_keys(headers, data_rows, pk_cols, mappings, map_rejected),
            map_rejected,
        )
        if skipped_docs:
            log_stale_cleanup_skipped(
                "pgvector",
                f"{schema or 'public'}.{table_name}",
                skipped_docs,
                "row mapping was rejected",
            )
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=table_name,
            target_schema=schema or "public",
            checksum="",
            chunks_completed=0,
            error=map_abort,
            rejected_details=map_rejected,
            rejected_rows=len(map_rejected),
            meta=stale_cleanup_meta(0, skipped_docs),
        )
    # D216: a JSON source column is a JSON value in the document, not its
    # escaped text — ``{"k": 1}``, never ``"{\"k\":1}"``.
    _nest_declared_json(records, mapped_value_types)
    # Document identity must come from the contract PK, not just a column
    # literally named ``id`` (QA MX2-17 — see vector_identity_columns).
    from services.vectorization import vector_identity_columns

    identity_columns = vector_identity_columns(pk_cols, mappings, records)
    from services.vector_sync import (
        pgvector_read_document_states,
        vector_record_key,
    )

    skip_setting = _kwargs.get("vector_skip_unchanged", True)
    vector_skip_unchanged = str(skip_setting).strip().lower() not in {
        "0", "false", "no", "off",
    }
    vector_doc_states: dict[str, dict[str, Any]] = {}
    skip_fingerprint = None
    if vector_skip_unchanged:
        source_ids = sorted(
            {
                vector_record_key(record, identity_columns)
                for record in records
                if vector_record_key(record, identity_columns)
            }
        )
        try:
            if source_ids:
                state_conn = get_connection(
                    host=host,
                    port=port,
                    database=database,
                    username=username,
                    password=password,
                    connection_string=connection_string,
                    ssl=ssl,
                )
                try:
                    with state_conn.cursor() as state_cur:
                        vector_doc_states = pgvector_read_document_states(
                            state_cur, schema or "public", table_name, source_ids
                        )
                finally:
                    state_conn.close()
            dimension_hint = vector_dimension_hint(
                embedding_model,
                embedding_extra,
                records=records,
                embedding_column=embedding_column,
            )
            if dimension_hint:
                from services.vector_fingerprint import fingerprint_for_write

                skip_fingerprint = fingerprint_for_write(
                    model=embedding_model,
                    dimension=dimension_hint,
                    distance="cosine",
                    chunk_size=chunk_size,
                    chunk_overlap=chunk_overlap,
                    skip_chunking=skip_chunking,
                    embedding_column=embedding_column,
                    chunk_strategy=chunk_strategy,
                    chunk_unit=chunk_unit,
                    chunk_tokenizer=(
                        chunk_tokenizer if isinstance(chunk_tokenizer, str) else None
                    ),
                    text_template=text_template,
                    vector_storage=vector_storage,
                )
        except Exception as exc:
            return WriteResult(
                ok=False,
                rows_written=0,
                table_name=table_name,
                target_schema=schema or "public",
                checksum="",
                chunks_completed=0,
                error=(
                    "pgvector unchanged-document lookup failed before embedding "
                    f"({type(exc).__name__})"
                ),
                meta={"embedding_usage": usage.to_dict()},
            )
    try:
        usage = create_embedding_usage(
            embedding_model, embedding_extra, embedding_column
        )
        vector_rows = vectorize_records(
            records,
            content_column=content_column,
            embedding_column=embedding_column,
            metadata_columns=metadata_columns,
            exclude_pii_columns=exclude_pii_columns,
            model=embedding_model,
            chunk_size=chunk_size,
            chunk_overlap=chunk_overlap,
            skip_chunking=skip_chunking,
            chunk_strategy=chunk_strategy,
            chunk_unit=chunk_unit,
            chunk_tokenizer=chunk_tokenizer,
            text_template=text_template,
            durable_embedding_cache=durable_embedding_cache,
            identity_columns=identity_columns or None,
            usage=usage,
            embedding_extra=embedding_extra,
            existing_vector_docs=vector_doc_states,
            doc_fingerprint_digest=(
                skip_fingerprint.digest if skip_fingerprint is not None else None
            ),
            skip_unchanged=vector_skip_unchanged,
            # D209: one embedded-text rule per table, NULL kept in metadata.
            document_contract=True,
            document_fields=mapped_targets,
        )
    except EmbeddingProviderError as exc:
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=table_name,
            target_schema=schema or "public",
            checksum="",
            chunks_completed=0,
            error=(
                f"Embedding provider {usage.provider} model {usage.model} "
                f"failed ({type(exc).__name__}): {exc}"
            ),
            rejected_details=list(map_rejected),
            rejected_rows=len(map_rejected),
            meta={"embedding_usage": usage.to_dict()},
        )
    except Exception as exc:
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=table_name,
            target_schema=schema or "public",
            checksum="",
            chunks_completed=0,
            error=f"Vectorization failed ({type(exc).__name__})",
            rejected_details=list(map_rejected),
            rejected_rows=len(map_rejected),
            meta={"embedding_usage": usage.to_dict()},
        )

    from services.vector_sync import _rejected_doc_keys

    rejected_source_ids = _rejected_doc_keys(
        headers, data_rows, pk_cols, mappings, map_rejected
    )
    skipped_source_ids = {
        str(row.get("source_id") or "")
        for row in vector_rows
        if row.get("_df_unchanged_skipped") and row.get("source_id")
    }
    vector_rows = [
        row for row in vector_rows if not row.get("_df_unchanged_skipped")
    ]
    vector_skip_meta = {
        "vector_docs_unchanged_skipped": len(skipped_source_ids),
        "vector_docs_embedded": len(
            {
                str(row.get("source_id") or "")
                for row in vector_rows
                if row.get("source_id") and row.get("embedding") is not None
            }
        ),
    }
    if not vector_rows and skipped_source_ids:
        index_conn = get_connection(
            host=host,
            port=port,
            database=database,
            username=username,
            password=password,
            connection_string=connection_string,
            ssl=ssl,
        )
        try:
            with index_conn.cursor() as index_cur:
                _pgvector_ensure_source_index(
                    index_cur, schema or "public", table_name
                )
            index_conn.commit()
        except Exception as exc:
            index_conn.rollback()
            return WriteResult(
                ok=False,
                rows_written=0,
                table_name=table_name,
                target_schema=schema or "public",
                checksum="",
                chunks_completed=0,
                error=f"pgvector source-id index setup failed: {exc}",
                meta={**vector_skip_meta, "embedding_usage": usage.to_dict()},
            )
        finally:
            index_conn.close()
        if skip_fingerprint is not None:
            from services.vector_fingerprint import (
                VectorFingerprintMismatchError,
                enforce_fingerprint,
            )

            verify_conn = get_connection(
                host=host,
                port=port,
                database=database,
                username=username,
                password=password,
                connection_string=connection_string,
                ssl=ssl,
            )
            try:
                with verify_conn.cursor() as verify_cur:
                    fingerprint_status = enforce_fingerprint(
                        "pgvector",
                        {},
                        table_name,
                        skip_fingerprint,
                        schema=schema or "public",
                        cursor=verify_cur,
                    )
                    if vector_index == "hnsw":
                        storage_error = _pgvector_storage_version_error(
                            verify_cur, vector_storage
                        )
                        if storage_error:
                            verify_conn.rollback()
                            return WriteResult(
                                ok=False,
                                rows_written=0,
                                table_name=table_name,
                                target_schema=schema or "public",
                                checksum="",
                                chunks_completed=0,
                                error=storage_error,
                                meta={
                                    **vector_skip_meta,
                                    "embedding_usage": usage.to_dict(),
                                },
                            )
                        index_error = _pgvector_ensure_hnsw_index(
                            verify_cur,
                            schema or "public",
                            table_name,
                            storage=vector_storage,
                            m=hnsw_m,
                            ef_construction=hnsw_ef_construction,
                        )
                        if index_error:
                            verify_conn.rollback()
                            return WriteResult(
                                ok=False,
                                rows_written=0,
                                table_name=table_name,
                                target_schema=schema or "public",
                                checksum="",
                                chunks_completed=0,
                                error=index_error,
                                meta={
                                    **vector_skip_meta,
                                    "embedding_usage": usage.to_dict(),
                                },
                            )
                verify_conn.commit()
            except VectorFingerprintMismatchError as exc:
                verify_conn.rollback()
                return WriteResult(
                    ok=False,
                    rows_written=0,
                    table_name=table_name,
                    target_schema=schema or "public",
                    checksum="",
                    chunks_completed=0,
                    error=str(exc),
                    meta={
                        **vector_skip_meta,
                        "vector_fingerprint_status": "mismatch",
                        "vector_fingerprint_digest": skip_fingerprint.digest,
                        "embedding_usage": usage.to_dict(),
                    },
                )
            finally:
                verify_conn.close()
        else:
            fingerprint_status = "verified"
        return WriteResult(
            ok=True,
            rows_written=0,
            table_name=table_name,
            target_schema=schema or "public",
            checksum="",
            chunks_completed=0,
            rejected_details=list(map_rejected),
            rejected_rows=len(map_rejected),
            meta={
                **stale_cleanup_meta(0, 0),
                **vector_skip_meta,
                **(
                    {
                        "vector_fingerprint_status": fingerprint_status,
                        "vector_fingerprint_digest": skip_fingerprint.digest,
                    }
                    if skip_fingerprint is not None
                    else {}
                ),
                "embedding_usage": usage.to_dict(),
            },
        )
    if not vector_rows:
        skipped_docs = stale_cleanup_skipped_docs(
            rejected_source_ids, map_rejected
        )
        if skipped_docs:
            log_stale_cleanup_skipped(
                "pgvector",
                f"{schema or 'public'}.{table_name}",
                skipped_docs,
                "row mapping was rejected",
            )
        return WriteResult(
            ok=True,
            rows_written=0,
            table_name=table_name,
            target_schema=schema or "public",
            checksum="",
            chunks_completed=0,
            rejected_details=list(map_rejected),
            rejected_rows=len(map_rejected),
            warnings=[r.get("reason") or "" for r in map_rejected[:10] if r.get("reason")],
            meta={
                **stale_cleanup_meta(0, skipped_docs),
                "embedding_usage": usage.to_dict(),
            },
        )

    # Determine dimension from valid embeddings only — never invent 384.
    from services.vector_embedding import coerce_embedding, resolve_embedding_dimension

    dimension, dim_err = resolve_embedding_dimension(vector_rows, default=None)
    if dimension is None:
        rejected_source_ids.update(
            str(row.get("source_id") or "")
            for row in vector_rows
            if row.get("source_id")
            and coerce_embedding(row.get("embedding"))[1]
        )
        skipped_docs = stale_cleanup_skipped_docs(
            rejected_source_ids,
            map_rejected,
            has_identityless=any(
                not str(row.get("source_id") or "") for row in vector_rows
            ),
        )
        if map_rejected:
            skipped_docs = max(skipped_docs, len(cleanup_keep))
            cleanup_keep = defer_stale_cleanup_for_mapping_rejections(
                cleanup_keep, map_rejected
            )
        if skipped_docs:
            log_stale_cleanup_skipped(
                "pgvector",
                f"{schema or 'public'}.{table_name}",
                skipped_docs,
                "embeddings were rejected",
            )
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=table_name,
            target_schema=schema or "public",
            checksum="",
            chunks_completed=0,
            error=dim_err or "embedding dimension unknown — refuse fabricated defaults",
            rejected_details=list(map_rejected),
            rejected_rows=len(map_rejected),
            meta={
                **stale_cleanup_meta(0, skipped_docs),
                "embedding_usage": usage.to_dict(),
            },
        )

    dimension_error = pgvector_dimension_limit_error(
        dimension,
        storage=vector_storage,
        index=vector_index,
    )
    if dimension_error:
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=table_name,
            target_schema=schema or "public",
            checksum="",
            chunks_completed=0,
            error=dimension_error,
            meta={"embedding_usage": usage.to_dict()},
        )

    inserted = 0
    committed = False
    rejected_details: list[dict[str, Any]] = list(map_rejected)
    fingerprint_meta: dict[str, Any] = {"embedding_usage": usage.to_dict()}
    from services.vector_sync import pgvector_delete_stale_chunks
    stale_chunks_deleted = 0
    skipped_docs = 0
    valid_rows: list[dict[str, Any]] = []
    conn = get_connection(
        host=host,
        port=port,
        database=database,
        username=username,
        password=password,
        connection_string=connection_string,
        ssl=ssl,
    )
    try:
        with conn.cursor() as cur:
            from psycopg2 import sql

            typed_extras = (
                _pgvector_typed_extras(mappings, column_types) if create_table else []
            )
            if create_table:
                _exec_schema_table(
                    cur,
                    schema or "public",
                    table_name,
                    dimension,
                    typed_extras,
                    vector_storage=vector_storage,
                )
            else:
                # Respect create_table=False — never contradict preflight deny-create.
                from connectors.sql_identifiers import pg_regclass_literal

                cur.execute(
                    "SELECT to_regclass(%s)",
                    (pg_regclass_literal(schema or "public", table_name),),
                )
                if cur.fetchone()[0] is None:
                    return WriteResult(
                        ok=False,
                        rows_written=0,
                        table_name=table_name,
                        target_schema=schema or "public",
                        checksum="",
                        chunks_completed=0,
                        error=(
                            f"pgvector destination {schema or 'public'}.{table_name} "
                            "is missing and create_table is disabled"
                        ),
                        rejected_details=list(map_rejected),
                        rejected_rows=len(map_rejected),
                    )

            storage_error = _pgvector_storage_version_error(cur, vector_storage)
            if storage_error:
                return WriteResult(
                    ok=False,
                    rows_written=0,
                    table_name=table_name,
                    target_schema=schema or "public",
                    checksum="",
                    chunks_completed=0,
                    error=storage_error,
                    rejected_details=list(map_rejected),
                    rejected_rows=len(map_rejected),
                    meta={"embedding_usage": usage.to_dict()},
                )
            _pgvector_ensure_source_index(cur, schema or "public", table_name)

            # CREATE TABLE IF NOT EXISTS does not alter an existing vector(n) —
            # always probe live typmod and refuse dim invent / silent truncate.
            live_dim = _pgvector_live_embedding_dim(
                cur, schema or "public", table_name
            )
            if live_dim is None:
                return WriteResult(
                    ok=False,
                    rows_written=0,
                    table_name=table_name,
                    target_schema=schema or "public",
                    checksum="",
                    chunks_completed=0,
                    error=(
                        f"pgvector table {schema or 'public'}.{table_name} "
                        "embedding vector(n) typmod unavailable — refuse upsert "
                        "with source-only dimension (silent dim invent risk)."
                    ),
                    rejected_details=list(map_rejected),
                    rejected_rows=len(map_rejected),
                )
            if int(live_dim) != int(dimension):
                return WriteResult(
                    ok=False,
                    rows_written=0,
                    table_name=table_name,
                    target_schema=schema or "public",
                    checksum="",
                    chunks_completed=0,
                    error=(
                        f"pgvector column embedding is vector({live_dim}), but "
                        f"embeddings are dimension {dimension} — refuse silent "
                        "truncate/pad invent. Use a matching model or a new table."
                    ),
                    rejected_details=list(map_rejected)
                    + [
                        {
                            "row": "",
                            "column": "embedding",
                            "target": "embedding",
                            "value": f"source={dimension} live={live_dim}",
                            "reason": "vector dimension mismatch",
                            "policy": "fail",
                        }
                    ],
                    rejected_rows=len(map_rejected) + 1,
                )

            schema_id = sql.Identifier(schema or "public")
            table_id = sql.Identifier(table_name)

            batch_size = 1000
            inserted = 0
            written_rows: list[dict[str, Any]] = []
            # Filter to rows with valid embeddings matching dimension.
            valid_rows = []
            for row in vector_rows:
                if row.get("_df_empty_text") and row.get("embedding") is None:
                    # D209: the declared text rule gave no text — NULL vector.
                    valid_rows.append(dict(row))
                    continue
                emb, err = coerce_embedding(row.get("embedding"), expected_dimension=dimension)
                if err or emb is None:
                    from services.vector_embedding import (
                        embedding_reject_reason,
                        vector_reject_row_label,
                    )

                    rejected_details.append({
                        "row": vector_reject_row_label(row, "id", "source_id") or "?",
                        "column": "embedding",
                        "target": "embedding",
                        "value": "",
                        "reason": embedding_reject_reason(row, err),
                        "policy": "quarantine",
                    })
                    source_id = str(row.get("source_id") or "")
                    if source_id:
                        rejected_source_ids.add(source_id)
                    continue
                row = dict(row)
                row["embedding"] = emb
                valid_rows.append(row)
            from connectors.writer_common import reject_on_strict_policy

            strict_error = reject_on_strict_policy(error_policy, rejected_details, "pgvector")
            if strict_error:
                return WriteResult(
                    ok=False,
                    rows_written=0,
                    table_name=table_name,
                    target_schema=schema or "public",
                    checksum="",
                    chunks_completed=0,
                    error=strict_error,
                    rejected_details=rejected_details,
                    rejected_rows=len(rejected_details),
                )
            if not valid_rows and rejected_details:
                skipped_docs = stale_cleanup_skipped_docs(
                    rejected_source_ids, rejected_details
                )
                log_stale_cleanup_skipped(
                    "pgvector",
                    f"{schema or 'public'}.{table_name}",
                    skipped_docs,
                    "all chunks were rejected",
                )
                return WriteResult(
                    ok=False,
                    rows_written=0,
                    table_name=table_name,
                    target_schema=schema or "public",
                    checksum="",
                    chunks_completed=0,
                    error=(
                        rejected_details[-1].get("reason")
                        if rejected_details
                        else None
                    )
                    or "all embeddings rejected",
                    rejected_details=rejected_details,
                    rejected_rows=len(rejected_details),
                    meta=stale_cleanup_meta(0, skipped_docs),
                )
            from services.vector_fingerprint import (
                VectorFingerprintMismatchError,
                enforce_fingerprint,
                fingerprint_for_write,
            )

            incoming_fingerprint = fingerprint_for_write(
                model=embedding_model,
                dimension=dimension,
                distance="cosine",
                chunk_size=chunk_size,
                chunk_overlap=chunk_overlap,
                skip_chunking=skip_chunking,
                embedding_column=embedding_column,
                chunk_strategy=chunk_strategy,
                chunk_unit=chunk_unit,
                chunk_tokenizer=(
                    chunk_tokenizer if isinstance(chunk_tokenizer, str) else None
                ),
                text_template=text_template,
                vector_storage=vector_storage,
            )
            try:
                fingerprint_status = enforce_fingerprint(
                    "pgvector",
                    {},
                    table_name,
                    incoming_fingerprint,
                    schema=schema or "public",
                    cursor=cur,
                )
            except VectorFingerprintMismatchError as exc:
                return WriteResult(
                    ok=False,
                    rows_written=0,
                    table_name=table_name,
                    target_schema=schema or "public",
                    checksum="",
                    chunks_completed=0,
                    error=str(exc),
                    rejected_details=rejected_details,
                    rejected_rows=len(rejected_details),
                        meta={
                            "vector_fingerprint_status": "mismatch",
                            "vector_fingerprint_digest": incoming_fingerprint.digest,
                            "embedding_usage": usage.to_dict(),
                        },
                )
            from services.vector_sync import stamp_vector_document_metadata

            live_storage = _pgvector_live_embedding_storage(
                cur, schema or "public", table_name
            )
            if live_storage != vector_storage:
                return WriteResult(
                    ok=False,
                    rows_written=0,
                    table_name=table_name,
                    target_schema=schema or "public",
                    checksum="",
                    chunks_completed=0,
                    error=(
                        f"pgvector embedding column uses "
                        f"{live_storage or 'an unsupported type'}, but vector_storage "
                        f"is {vector_storage}. Use a new table or restore the stored "
                        "vector_storage setting."
                    ),
                    rejected_details=rejected_details,
                    rejected_rows=len(rejected_details),
                    meta={
                        **fingerprint_meta,
                        "vector_fingerprint_status": fingerprint_status,
                    },
                )
            if vector_index == "hnsw":
                index_error = _pgvector_ensure_hnsw_index(
                    cur,
                    schema or "public",
                    table_name,
                    storage=vector_storage,
                    m=hnsw_m,
                    ef_construction=hnsw_ef_construction,
                )
                if index_error:
                    return WriteResult(
                        ok=False,
                        rows_written=0,
                        table_name=table_name,
                        target_schema=schema or "public",
                        checksum="",
                        chunks_completed=0,
                        error=index_error,
                        rejected_details=rejected_details,
                        rejected_rows=len(rejected_details),
                        meta={
                            **fingerprint_meta,
                            "vector_fingerprint_status": fingerprint_status,
                        },
                    )

            stamp_vector_document_metadata(valid_rows, incoming_fingerprint.digest)
            fingerprint_meta.update({
                "vector_fingerprint_status": fingerprint_status,
                "vector_fingerprint_digest": incoming_fingerprint.digest,
            })
            total = len(valid_rows)
            for i in range(0, total, batch_size):
                batch = valid_rows[i : i + batch_size]
                values = []
                batch_written: list[dict[str, Any]] = []
                for row in batch:
                    from services.vector_embedding import (
                        coerce_chunk_index,
                        vector_cell_token,
                        vector_reject_row_label,
                    )

                    vector = _vector_literal(row.get("embedding"))
                    from connectors.writer_common import vector_prepare_metadata

                    metadata = vector_prepare_metadata(row.get("metadata") or {}, keep_null=True)
                    try:
                        chunk_idx = coerce_chunk_index(row.get("chunk_index"))
                    except ValueError as exc:
                        rejected_details.append({
                            "row": vector_reject_row_label(row, "id", "source_id") or "?",
                            "column": "chunk_index",
                            "target": "chunk_index",
                            "value": str(row.get("chunk_index"))[:120],
                            "reason": str(exc),
                            "policy": "write_quarantine",
                        })
                        source_id = str(row.get("source_id") or "")
                        if source_id:
                            rejected_source_ids.add(source_id)
                        continue
                    values.append((
                        row["id"],
                        vector_cell_token(row.get("content")),
                        vector,
                        json_dumps_exact_numbers(metadata),
                        vector_cell_token(row.get("source_id")),
                        chunk_idx,
                        *_pgvector_extra_cells(metadata, typed_extras),
                    ))
                    batch_written.append(row)

                if not values:
                    continue
                placeholders = (
                    f"(%s, %s, %s::{vector_storage}, %s::jsonb, %s, %s"
                    + "".join(", %s" for _ in typed_extras)
                    + ")"
                )
                args_str = ",".join(
                    cur.mogrify(
                        placeholders,
                        (
                            row[0],
                            row[1],
                            row[2] if row[2] is not None else None,
                            row[3],
                            row[4],
                            row[5],
                            *row[6:],
                        ),
                    ).decode("utf-8")
                    for row in values
                )
                insert_cols = sql.SQL(", ").join(
                    sql.Identifier(name)
                    for name in (
                        "id",
                        "content",
                        "embedding",
                        "metadata",
                        "source_id",
                        "chunk_index",
                        *[name for name, _ddl in typed_extras],
                    )
                )
                assignments = [
                    sql.SQL("content = EXCLUDED.content"),
                    sql.SQL("embedding = EXCLUDED.embedding"),
                    sql.SQL("metadata = EXCLUDED.metadata"),
                    sql.SQL("source_id = EXCLUDED.source_id"),
                    sql.SQL("chunk_index = EXCLUDED.chunk_index"),
                    *[
                        sql.SQL("{} = EXCLUDED.{}").format(
                            sql.Identifier(name), sql.Identifier(name)
                        )
                        for name, _ddl in typed_extras
                    ],
                    sql.SQL("created_at = now()"),
                ]
                insert_sql = sql.SQL(
                    "INSERT INTO {}.{} ({}) VALUES {} ON CONFLICT (id) DO UPDATE SET {}"
                ).format(
                    schema_id,
                    table_id,
                    insert_cols,
                    sql.SQL(args_str),
                    sql.SQL(", ").join(assignments),
                )
                cur.execute(insert_sql)
                inserted += len(values)
                written_rows.extend(batch_written)
                if on_checkpoint:
                    on_checkpoint(
                        (i // batch_size) + 1,
                        (total + batch_size - 1) // batch_size,
                        inserted,
                    )

            cleanup_keep: dict[str, set[str]] = {}
            for row in written_rows:
                source_id = str(row.get("source_id") or "")
                if source_id and source_id not in rejected_source_ids:
                    cleanup_keep.setdefault(source_id, set()).add(str(row["id"]))
            skipped_docs = stale_cleanup_skipped_docs(
                rejected_source_ids,
                (),
                has_identityless=any(
                    not str(row.get("source_id") or "") for row in vector_rows
                ),
            )
            if skipped_docs:
                log_stale_cleanup_skipped(
                    "pgvector",
                    f"{schema or 'public'}.{table_name}",
                    skipped_docs,
                    "mapping was rejected or a source identity or chunk was unavailable",
                )
            stale_chunks_deleted = pgvector_delete_stale_chunks(
                cur, schema or "public", table_name, cleanup_keep
            )
            conn.commit()
            committed = True
    except Exception as exc:
        try:
            if conn is not None and not committed:
                conn.rollback()
        except Exception:
            pass
        named = pgvector_extension_unavailable_reason(exc)
        return WriteResult(
            ok=False,
            # Only report durable rows — uncommitted inserts are not written.
            rows_written=inserted if committed else 0,
            table_name=table_name,
            target_schema=schema or "public",
            checksum="",
            chunks_completed=(inserted + 999) // 1000 if committed else 0,
            error=(
                named
                or f"pgvector upsert or stale cleanup failed before commit: {exc}"
            ),
            rejected_details=rejected_details,
            rejected_rows=len(rejected_details),
            meta={
                **stale_cleanup_meta(stale_chunks_deleted, skipped_docs),
                **fingerprint_meta,
            },
        )
    finally:
        conn.close()

    meta = _pgvector_gate8_meta(written_rows)
    meta.update(stale_cleanup_meta(stale_chunks_deleted, skipped_docs))
    meta.update(vector_skip_meta)
    meta.update(fingerprint_meta)
    warnings = [
        r.get("reason") or "" for r in rejected_details[:10] if r.get("reason")
    ]
    if map_rejected:
        warnings.append(MAPPING_REJECTION_CLEANUP_WARNING)
    from connectors.writer_common import reject_on_strict_policy as _reject_final

    _final_abort = _reject_final(error_policy, rejected_details, "pgvector")
    if _final_abort:
        return WriteResult(
            ok=False,
            rows_written=inserted,
            table_name=table_name,
            target_schema=schema or "public",
            checksum="",
            chunks_completed=(inserted + 999) // 1000,
            error=_final_abort,
            rejected_details=rejected_details,
            rejected_rows=len(rejected_details),
            warnings=warnings,
            meta=meta,
        )

    return WriteResult(
        ok=True,
        rows_written=inserted,
        table_name=table_name,
        target_schema=schema or "public",
        checksum="",
        chunks_completed=(inserted + 999) // 1000,
        rejected_details=rejected_details,
        rejected_rows=len(rejected_details),
        warnings=warnings,
        meta=meta,
    )


def _pgvector_gate8_meta(valid_rows: list[dict[str, Any]]) -> dict[str, Any]:
    from connectors.writer_common import vector_gate8_meta

    rows = []
    for row in valid_rows:
        from connectors.writer_common import vector_prepare_metadata

        meta = vector_prepare_metadata(row.get("metadata") or {}, keep_null=True)
        rows.append({
            "id": row.get("id"),
            "source_id": row.get("source_id"),
            "content": row.get("content"),
            "chunk_index": row.get("chunk_index"),
            **meta,
        })
    return vector_gate8_meta(rows)
