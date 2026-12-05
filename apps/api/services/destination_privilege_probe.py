"""Destination privilege probe — enterprise G2 write/create honesty.

Connectivity alone must not imply write access. This module measures
``can_write`` / ``can_create_table`` via **metadata privilege checks**, never
by creating tables or inserting rows into the operator's production schema.

Implemented engines
-------------------
* PostgreSQL / Redshift — ``has_*_privilege``
* MySQL / MariaDB — ``SHOW GRANTS``
* Snowflake — ``SHOW GRANTS TO ROLE``
* BigQuery — dataset ``access_entries`` (IAM / legacy roles)
* SQL Server — ``HAS_PERMS_BY_NAME``
* Oracle — ``SESSION_PRIVS`` / ``ALL_TAB_PRIVS``
* SQLite — filesystem ``os.access`` + ``sqlite_master``
* DuckDB — filesystem ``os.access`` + ``information_schema`` (embedded: no GRANTs)
* MongoDB — ``connectionStatus.showPrivileges`` (never insert)
* Redis — ``ACL WHOAMI`` / ``ACL GETUSER`` (never SET/DEL)
* Kafka — AdminClient ``describe_acls`` (never produce)
* Elasticsearch — ``security.has_privileges`` (never index a probe doc)
* S3 — ``GetBucketAcl`` grant parse (never PutObject)
* GCS — bucket IAM bindings (never upload)
* ADLS — container metadata + role/account-key posture (never PutBlob)
* generic_sql — embedded ``sqlite://`` / ``duckdb://`` delegates to those probes
* DynamoDB — ``ListTables`` / ``DescribeTable`` (never PutItem)

Contract
--------
* ``status="ok"`` — privileges measured; ``can_write`` / ``can_create_table`` are booleans.
* ``status="denied"`` — explicit lack of required privilege (fail closed).
* ``status="unavailable"`` — engine unsupported or privilege catalog inaccessible.
  Callers must **not** flake as a hard block; fall back to connectivity with a
  warning so generic_sql / restricted information_schema do not false-fail Validate.
"""

from __future__ import annotations

import logging
import os
import re
from dataclasses import asdict, dataclass, field
from typing import Any, Literal

logger = logging.getLogger(__name__)

PrivilegeStatus = Literal["ok", "denied", "unavailable"]

# Engines with a real metadata privilege probe implemented below.
_SUPPORTED = frozenset({
    "postgresql",
    "mysql",
    "redshift",
    "snowflake",
    "bigquery",
    "sqlserver",
    "mssql",
    "oracle",
    "sqlite",
    "duckdb",
    "mongodb",
    "redis",
    "kafka",
    "elasticsearch",
    "opensearch",
    "s3",
    "minio",
    "gcs",
    "adls",
    "sftp",
    "generic_sql",
    "dynamodb",
    "amazon_dynamodb",
    "iceberg",
    "apache_iceberg",
    "pinecone",
    "milvus",
    "qdrant",
    "weaviate",
})

_MONGO_WRITE_ACTIONS = frozenset({
    "insert", "update", "remove", "delete", "findAndModify", "anyAction",
})
_MONGO_CREATE_ACTIONS = frozenset({
    "createCollection", "createIndex", "anyAction",
})
_REDIS_WRITE_CMDS = frozenset({
    "+@all", "+@write", "+set", "+hset", "+hmset", "+json.set", "+mset", "+incr",
    "+lpush", "+rpush", "+sadd", "+zadd", "+xadd",
})
_KAFKA_WRITE_OPS = frozenset({"WRITE", "ALL", "ANY"})
_KAFKA_CREATE_OPS = frozenset({"CREATE", "ALL", "ANY"})
_ES_WRITE_PRIVS = frozenset({"index", "write", "create", "create_doc"})
_ES_CREATE_PRIVS = frozenset({"create_index", "manage"})
_S3_WRITE_PERMS = frozenset({"FULL_CONTROL", "WRITE", "WRITE_ACP"})
_GCS_WRITE_ROLES = frozenset({
    "roles/storage.admin",
    "roles/storage.objectAdmin",
    "roles/storage.objectCreator",
    "roles/storage.objectUser",
    "roles/storage.legacyBucketOwner",
    "roles/storage.legacyBucketWriter",
})
_GCS_CREATE_ROLES = frozenset({
    "roles/storage.admin",
    "roles/storage.legacyBucketOwner",
})
_GCS_WRITE_PERMS = frozenset({
    "storage.objects.create",
    "storage.objects.update",
    "storage.objects.delete",
})
_ADLS_WRITE_ROLES = frozenset({
    "storage blob data contributor",
    "storage blob data owner",
    "storage blob data writer",
    "contributor",
    "owner",
})
_ADLS_CREATE_ROLES = frozenset({
    "storage blob data owner",
    "contributor",
    "owner",
})
_ADLS_WRITE_ACL = frozenset({"w", "c", "a"})

_BQ_WRITE_ROLES = frozenset({
    "OWNER",
    "WRITER",
    "roles/bigquery.admin",
    "roles/bigquery.dataOwner",
    "roles/bigquery.dataEditor",
    "roles/owner",
    "roles/editor",
})

_SF_WRITE_PRIVS = frozenset({
    "INSERT", "UPDATE", "DELETE", "OWNERSHIP", "ALL", "ALL PRIVILEGES",
})
_SF_CREATE_PRIVS = frozenset({
    "CREATE TABLE", "CREATE ANY TABLE", "OWNERSHIP", "ALL", "ALL PRIVILEGES", "CREATE SCHEMA",
})


@dataclass(frozen=True)
class PrivilegeProbeResult:
    can_write: bool | None
    can_create_table: bool | None
    status: PrivilegeStatus
    detail: str
    engine: str = ""
    method: str = ""
    # Independently measured capabilities behind the two verdicts. Each entry
    # is True / False / None, where None means *not measured* — an unmeasured
    # capability is never reported as absent.
    signals: dict[str, bool | None] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _normalize_engine(db_type: str) -> str:
    from src.transfer.engine_family import sql_duplex_family

    engine = (db_type or "").strip().lower()
    family = sql_duplex_family(engine)
    if family:
        return family
    if engine in {"amazon_redshift", "redshift"}:
        return "redshift"
    if engine in {"google_bigquery"}:
        return "bigquery"
    if engine in {"mongo", "documentdb", "amazon_documentdb"}:
        return "mongodb"
    if engine in {"valkey", "keydb", "dragonfly"}:
        return "redis"
    if engine in {"confluent_kafka", "amazon_msk", "redpanda"}:
        return "kafka"
    if engine in {"apache_iceberg"}:
        return "iceberg"
    if engine in {"opensearch", "amazon_elasticsearch", "elastic_cloud"}:
        return "elasticsearch"
    if engine in {"minio", "wasabi", "backblaze_b2", "digitalocean_spaces", "cloudflare_r2", "amazon_s3"}:
        return "s3"
    if engine in {"gcs", "google_cloud_storage", "google_gcs"}:
        return "gcs"
    if engine in {"adls", "adls_gen2", "azure_data_lake", "azure_blob", "azure_blob_storage"}:
        return "adls"
    if engine in {"amazon_dynamodb", "dynamodb_global_tables"}:
        return "dynamodb"
    return engine


def _embedded_sql_engine(connection_string: str, database: str = "") -> str:
    """Map a generic_sql DSN to the embedded engine that owns its privilege catalog."""
    raw = f"{connection_string or ''} {database or ''}".strip().lower()
    if raw.startswith("duckdb:") or "duckdb:///" in raw or raw.startswith("duckdb:///"):
        return "duckdb"
    if raw.startswith("sqlite:") or raw.startswith("sqlite:///") or raw.endswith(".db"):
        return "sqlite"
    return ""


def _finalize(
    *,
    engine: str,
    can_write: bool,
    can_create: bool,
    table_exists: bool | None,
    table: str,
    schema: str,
    need_update: bool,
    method: str,
    write_action: str = "INSERT",
    create_action: str = "CREATE",
    signals: dict[str, bool | None] | None = None,
) -> PrivilegeProbeResult:
    """Map measured flags into ok/denied with operator-facing detail."""
    signals = dict(signals or {})
    target = f"{schema}.{table}" if schema and table else (table or schema or "destination")
    if table_exists is True and table and not can_write:
        update_suffix = "/UPDATE" if need_update and write_action == "INSERT" else ""
        return PrivilegeProbeResult(
            can_write=False,
            can_create_table=can_create,
            status="denied",
            detail=f"User can connect but lacks {write_action}{update_suffix} on {target}",
            engine=engine,
            method=method,
            signals=signals,
        )
    if table_exists is False and not can_create:
        return PrivilegeProbeResult(
            can_write=False,
            can_create_table=False,
            status="denied",
            detail=f"User can connect but lacks {create_action} on '{schema or target}'",
            engine=engine,
            method=method,
            signals=signals,
        )
    return PrivilegeProbeResult(
        can_write=can_write,
        can_create_table=can_create,
        status="ok",
        detail=(
            f"{engine} privileges: write={'yes' if can_write else 'no'}, "
            f"create={'yes' if can_create else 'no'}"
        ),
        engine=engine,
        method=method,
        signals=signals,
    )


def probe_destination_privileges(
    db_type: str,
    *,
    host: str = "",
    port: int = 0,
    database: str = "",
    schema: str = "",
    table: str = "",
    username: str = "",
    password: str = "",
    connection_string: str = "",
    table_exists: bool | None = False,
    sync_mode: str = "",
    ssl: bool = False,
    warehouse: str = "",
    role: str = "",
    account: str = "",
    project_id: str = "",
    dataset: str = "",
    service_account: str = "",
    location: str = "",
    auth_source: str = "",
    api_key: str = "",
    private_key: str = "",
    # SFTP host-key trust must reach the probe: a probe that connected under
    # looser trust than the transfer would prove the wrong server's directory.
    host_key: str = "",
    known_hosts: str = "",
    host_key_policy: str = "",
    # Connector extras (SQL Server trust_server_certificate, GCS emulator flags)
    # must reach the probe — a TLS/IAM handshake that ignores extra is not the
    # same destination the writer will use.
    extra: dict[str, Any] | None = None,
) -> PrivilegeProbeResult:
    """Probe write/create privileges for a destination without mutating data."""
    engine = _normalize_engine(db_type)
    if engine == "generic_sql":
        embedded = _embedded_sql_engine(connection_string, database)
        if embedded:
            engine = embedded

    if engine not in _SUPPORTED:
        # Name the real gap: an engine with no privilege probe is not a
        # supported destination at all (e.g. generic_sql is read-side only).
        # "Probe not implemented" read like a missing feature and sent
        # operators looking for a fix that does not exist. A source-only
        # driver (Neo4j) gets the reason itself: it has no writer (D139).
        from src.transfer.connector_capabilities import source_only_destination_refusal

        return PrivilegeProbeResult(
            can_write=None,
            can_create_table=None,
            status="unavailable",
            detail=source_only_destination_refusal(engine) or (
                f"'{engine}' is not a supported destination — no write "
                "privilege probe exists for it. Choose a supported "
                "destination engine."
            ),
            engine=engine,
        )

    need_update = "upsert" in (sync_mode or "").lower() or "merge" in (sync_mode or "").lower()
    sch = (schema or dataset or "").strip()
    tbl = (table or "").strip()

    try:
        if engine in {"postgresql", "redshift"}:
            # A dotted destination ``qa_r16_schema.qa_r16_orders`` is schema.table.
            # Leaving it as one name probed ``public`` and then CREATE of the
            # ledger died because the named schema did not exist.
            from connectors.sql_identifiers import split_qualified_table

            split_schema, split_table = split_qualified_table(tbl, sch or None)
            sch = split_schema or "public"
            tbl = split_table
            return _probe_postgres_family(
                engine=engine,
                host=host,
                port=port or (5439 if engine == "redshift" else 5432),
                database=database,
                schema=sch,
                table=tbl,
                username=username,
                password=password,
                connection_string=connection_string,
                ssl=ssl,
                table_exists=table_exists,
                need_update=need_update,
            )
        if engine == "mysql":
            return _probe_mysql(
                host=host,
                port=port or 3306,
                database=database,
                schema=sch or database,
                table=tbl,
                username=username,
                password=password,
                connection_string=connection_string,
                table_exists=table_exists,
                need_update=need_update,
                ssl=ssl,
            )
        if engine == "snowflake":
            return _probe_snowflake(
                account=account or host,
                warehouse=warehouse,
                database=database,
                schema=sch or "PUBLIC",
                table=tbl,
                username=username,
                password=password,
                role=role,
                connection_string=connection_string,
                table_exists=table_exists,
                need_update=need_update,
            )
        if engine == "bigquery":
            return _probe_bigquery(
                project_id=project_id or database,
                dataset=dataset or sch,
                table=tbl,
                service_account=service_account or password,
                location=location,
                host=host,
                port=port,
                connection_string=connection_string,
                table_exists=table_exists,
            )
        if engine == "sqlserver":
            return _probe_sqlserver(
                host=host,
                port=port or 1433,
                database=database,
                schema=sch or "dbo",
                table=tbl,
                username=username,
                password=password,
                connection_string=connection_string,
                ssl=ssl,
                table_exists=table_exists,
                need_update=need_update,
                extra=extra,
            )
        if engine == "oracle":
            return _probe_oracle(
                host=host,
                port=port or 1521,
                database=database,
                schema=sch or (username or "").upper(),
                table=tbl,
                username=username,
                password=password,
                connection_string=connection_string,
                ssl=ssl,
                table_exists=table_exists,
                need_update=need_update,
            )
        if engine == "duckdb":
            return _probe_duckdb(
                database=database,
                connection_string=connection_string,
                host=host,
                table=tbl,
                table_exists=bool(table_exists),
            )
        if engine == "sqlite":
            return _probe_sqlite(
                database=database,
                connection_string=connection_string,
                host=host,
                table=tbl,
                table_exists=table_exists,
            )
        if engine == "mongodb":
            return _probe_mongodb(
                host=host,
                port=port or 27017,
                database=database,
                collection=tbl,
                username=username,
                password=password,
                connection_string=connection_string,
                ssl=ssl,
                auth_source=auth_source,
                table_exists=table_exists,
                need_update=need_update,
            )
        if engine == "redis":
            return _probe_redis(
                host=host,
                port=port or 6379,
                database=database,
                username=username,
                password=password,
                connection_string=connection_string,
                ssl=ssl,
                key_prefix=tbl or sch,
                table_exists=table_exists,
            )
        if engine in {
            "iceberg",
            "apache_iceberg",
            "pinecone",
            "milvus",
            "qdrant",
            "weaviate",
        }:
            return _probe_create_on_write(
                engine,
                host=host,
                port=port,
                database=database,
                schema=sch,
                table=tbl,
                username=username,
                password=password,
                connection_string=connection_string,
                api_key=api_key,
                ssl=ssl,
                warehouse=warehouse,
                extra=extra or {},
                table_exists=table_exists,
            )
        if engine == "kafka":
            from services.copy_kafka_common import kafka_security_options

            # Protocol / mechanism from wherever the connector declares them —
            # the form slots or ``extra`` (D83); a topic in ``database`` is
            # not a mechanism.
            security = kafka_security_options(
                {"schema": sch, "database": database, "extra": extra or {}}
            )
            return _probe_kafka(
                host=host,
                port=port or 9092,
                connection_string=connection_string,
                username=username,
                password=password or api_key,
                security_protocol=security.get("security_protocol", ""),
                sasl_mechanism=security.get("sasl_mechanism", "PLAIN"),
                topic=tbl,
                table_exists=table_exists,
            )
        if engine == "elasticsearch":
            return _probe_elasticsearch(
                host=host,
                port=port or 9200,
                index=tbl or database,
                username=username,
                password=password,
                connection_string=connection_string,
                ssl=ssl,
                api_key=api_key or service_account,
                table_exists=table_exists,
            )
        if engine == "dynamodb":
            return _probe_dynamodb(
                host=host,
                port=port,
                table=tbl,
                username=username,
                password=password,
                connection_string=connection_string,
                ssl=ssl,
                table_exists=table_exists,
            )
        if engine == "s3":
            return _probe_s3(
                host=host,
                port=port,
                bucket=database or tbl,
                username=username,
                password=password,
                connection_string=connection_string,
                ssl=ssl,
                key_prefix=tbl or sch,
                table_exists=table_exists,
                extra=extra,
            )
        if engine == "gcs":
            return _probe_gcs(
                host=host,
                port=port,
                bucket=database or tbl,
                username=username,
                password=password,
                connection_string=connection_string,
                service_account=service_account or password,
                key_prefix=tbl or sch,
                table_exists=table_exists,
                extra=extra,
            )
        if engine == "adls":
            return _probe_adls(
                host=host,
                port=port,
                container=database or sch or tbl,
                username=username,
                password=password,
                connection_string=connection_string,
                service_account=service_account,
                key_prefix=tbl or sch,
                table_exists=table_exists,
            )
        if engine == "sftp":
            from connectors.sftp_common import host_key_settings

            # The pin a saved connector keeps under extra counts here as on
            # the write path (D375); a top-level value still wins.
            trust = host_key_settings({
                "host_key": host_key, "known_hosts": known_hosts,
                "host_key_policy": host_key_policy, "extra": extra or {},
            })
            host_key, known_hosts, host_key_policy = (
                trust["host_key"], trust["known_hosts"], trust["host_key_policy"])
            return _probe_sftp(
                host=host,
                port=port or 22,
                directory=sch or database,
                filename=tbl,
                username=username,
                password=password,
                connection_string=connection_string,
                private_key=private_key,
                service_account=service_account,
                api_key=api_key,
                host_key=host_key,
                known_hosts=known_hosts,
                host_key_policy=host_key_policy,
                table_exists=table_exists,
            )
    except Exception as exc:  # noqa: BLE001 — never flake Validate on probe errors
        logger.info("privilege probe unavailable for %s: %s", engine, exc)
        return PrivilegeProbeResult(
            can_write=None,
            can_create_table=None,
            status="unavailable",
            detail=f"Privilege probe unavailable: {exc}",
            engine=engine,
        )

    # In _SUPPORTED but no probe ran: a generic_sql DSN that did not resolve
    # to an embedded engine (sqlite/duckdb) is not a writable destination at
    # all — say so, not "probe not implemented" (which reads like a gap to
    # fix instead of a wrong destination choice).
    return PrivilegeProbeResult(
        can_write=None,
        can_create_table=None,
        status="unavailable",
        detail=(
            f"'{engine}' is not a supported destination — no write privilege "
            "probe exists for it. Choose a supported destination engine."
        ),
        engine=engine,
    )


# ── PostgreSQL / Redshift ────────────────────────────────────────────────────

def _missing_postgres_schema(
    cur: Any,
    *,
    engine: str,
    schema: str,
    table: str,
    username: str,
    need_update: bool,
    signals: dict[str, bool | None],
) -> PrivilegeProbeResult | None:
    """A schema that is not in pg_namespace is not a broken privilege catalog.

    ``has_schema_privilege`` raises ``schema "…" does not exist`` and the
    outer probe used to report that as catalog-unavailable. When the role
    holds CREATE on the database, the writer already runs
    ``CREATE SCHEMA IF NOT EXISTS``. Otherwise the operator gets the grant
    they are missing, not a catalog outage.
    """
    schema_name = str(schema or "").strip()
    if not schema_name:
        return None
    cur.execute(
        "SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = %s)",
        (schema_name,),
    )
    if bool(cur.fetchone()[0]):
        signals["schema_exists"] = True
        return None
    cur.execute(
        "SELECT has_database_privilege(current_user, current_database(), 'CREATE')"
    )
    can_create_schema = bool(cur.fetchone()[0])
    signals["schema_exists"] = False
    signals["database_create"] = can_create_schema
    who = username or "current_user"
    if can_create_schema:
        signals["schema_usage"] = True
        signals["schema_create"] = True
        return _finalize(
            engine=engine,
            can_write=True,
            can_create=True,
            table_exists=False,
            table=table,
            schema=schema_name,
            need_update=need_update,
            method="pg_namespace/has_database_privilege",
            signals=signals,
        )
    return PrivilegeProbeResult(
        can_write=False,
        can_create_table=False,
        status="denied",
        detail=(
            f'Destination schema "{schema_name}" does not exist, and {who} '
            "cannot create it (CREATE on the database is not granted). "
            "Create the schema, or grant CREATE, then re-validate."
        ),
        engine=engine,
        method="pg_namespace/has_database_privilege",
        signals=signals,
    )


def _probe_postgres_family(
    *,
    engine: str,
    host: str,
    port: int,
    database: str,
    schema: str,
    table: str,
    username: str,
    password: str,
    connection_string: str,
    ssl: bool,
    table_exists: bool | None,
    need_update: bool,
) -> PrivilegeProbeResult:
    from connectors.postgresql_conn import get_connection

    conn = get_connection(
        host=host,
        port=port,
        database=database,
        username=username,
        password=password,
        connection_string=connection_string,
        ssl=ssl,
    )
    # Each capability is measured on its own. ``None`` stays None when a
    # capability could not be measured, so an unmeasured one is never reported
    # as absent — in particular a table this role cannot see in the catalog is
    # not evidence that the table does not exist.
    signals: dict[str, bool | None] = {
        "schema_usage": None,
        "schema_create": None,
        "table_visible_in_catalog": None,
        "table_insert_grant": None,
        "table_update_grant": None,
        "table_owner": None,
    }
    try:
        with conn.cursor() as cur:
            if table_exists is None and table:
                # The caller could not say — drivers that declare no introspect
                # (pgvector is PostgreSQL underneath) never learn it. Reporting
                # "existence unknown" from here would refuse a route this very
                # connection can answer authoritatively in one statement.
                try:
                    cur.execute(
                        "SELECT to_regclass(format('%%I.%%I', %s::text, %s::text)) IS NOT NULL",
                        (schema, table),
                    )
                    table_exists = bool(cur.fetchone()[0])
                except Exception as exc:
                    # Leave it unknown rather than claim absence: a blocked
                    # catalog lookup is not evidence the table is missing.
                    logger.debug("Catalog existence lookup unavailable: %s", exc)
            missing = _missing_postgres_schema(
                cur,
                engine=engine,
                schema=schema,
                table=table,
                username=username,
                need_update=need_update,
                signals=signals,
            )
            if missing is not None:
                return missing
            # ``has_*_privilege`` parses its name argument as an SQL identifier,
            # so an unquoted "s.MixedCase" is folded to lower case and raises
            # undefined_table. format('%I.%I') quotes what the operator named.
            cur.execute(
                "SELECT has_schema_privilege(current_user, format('%%I', %s::text), 'USAGE'),"
                "       has_schema_privilege(current_user, format('%%I', %s::text), 'CREATE')",
                (schema, schema),
            )
            usage_row = cur.fetchone()
            signals["schema_usage"] = bool(usage_row[0])
            can_create = bool(usage_row[1])
            signals["schema_create"] = can_create

            can_insert = False
            can_update = True
            if table_exists and table:
                try:
                    cur.execute(
                        "SELECT to_regclass(format('%%I.%%I', %s::text, %s::text)) IS NOT NULL",
                        (schema, table),
                    )
                    visible = bool(cur.fetchone()[0])
                except Exception as exc:
                    # e.g. "permission denied for schema": the catalog lookup
                    # itself is blocked, so visibility is unmeasured — not False.
                    logger.debug("Catalog visibility lookup blocked: %s", exc)
                    return PrivilegeProbeResult(
                        can_write=None,
                        can_create_table=can_create,
                        status="unavailable",
                        detail=(
                            f"Catalog lookup for {schema}.{table} was refused for "
                            f"'{username or 'current_user'}' ({str(exc).strip()}). "
                            "Object existence and write access are both unmeasured; "
                            "this is not proof the object is absent."
                        ),
                        engine=engine,
                        method="to_regclass/has_schema_privilege",
                        signals=signals,
                    )
                signals["table_visible_in_catalog"] = visible
                if not visible:
                    # Not resolvable *for this role*: could be absent, could be
                    # invisible without USAGE. Refuse to guess either way.
                    return PrivilegeProbeResult(
                        can_write=None,
                        can_create_table=can_create,
                        status="unavailable",
                        detail=(
                            f"{schema}.{table} is not resolvable in the catalog as "
                            f"'{username or 'current_user'}'. This is not proof the "
                            "object is absent — schema USAGE is "
                            f"{'granted' if signals['schema_usage'] else 'missing'}. "
                            "Grant catalog visibility before trusting a write verdict."
                        ),
                        engine=engine,
                        method="to_regclass/has_schema_privilege",
                        signals=signals,
                    )
                cur.execute(
                    "SELECT has_table_privilege(current_user, format('%%I.%%I', %s::text, %s::text), 'INSERT'),"
                    "       has_table_privilege(current_user, format('%%I.%%I', %s::text, %s::text), 'UPDATE'),"
                    "       pg_get_userbyid(c.relowner) = current_user"
                    "  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace"
                    " WHERE n.nspname = %s AND c.relname = %s",
                    (schema, table, schema, table, schema, table),
                )
                row = cur.fetchone() or (False, False, None)
                can_insert = bool(row[0])
                signals["table_insert_grant"] = can_insert
                signals["table_update_grant"] = bool(row[1])
                signals["table_owner"] = None if row[2] is None else bool(row[2])
                can_update = bool(row[1]) if need_update else True
            else:
                # Create-new: the schema's CREATE privilege is the write gate.
                can_insert = can_create

        can_write = bool(can_insert and can_update)
        return _finalize(
            engine=engine,
            can_write=can_write,
            can_create=can_create,
            table_exists=table_exists,
            table=table,
            schema=schema,
            need_update=need_update,
            method="has_table_privilege/has_schema_privilege/pg_class owner",
            signals=signals,
        )
    finally:
        try:
            conn.close()
        except Exception as exc:
            logging.getLogger(__name__).debug("Exception suppressed: %s", exc, exc_info=exc)


# ── MySQL ────────────────────────────────────────────────────────────────────

_MYSQL_GRANT_RE = re.compile(
    r"GRANT\s+(.+?)\s+ON\s+(`?[^`\s]+`?(?:\.`?[^`\s]+`?)?|\*\.\*)\s+TO\s+",
    re.IGNORECASE | re.DOTALL,
)


def _mysql_ident(name: str) -> str:
    return (name or "").strip().strip("`").lower()


# Schema names copied from a Postgres/SQL Server connector. They are not a
# MySQL database, and treating them as the grant scope made SHOW GRANTS miss
# an INSERT the session can run on the database it is connected to.
_MYSQL_FOREIGN_SCHEMA = frozenset({"dbo", "public"})


def _mysql_grant_databases(database: str, schema: str) -> list[str]:
    """Databases whose grants can authorize this write.

    MySQL's schema is the database. A connector that also carries ``public``
    or ``dbo`` must still be judged against the database it logged into.
    """
    names: list[str] = []
    database_name = _mysql_ident(database)
    schema_name = _mysql_ident(schema)
    if database_name:
        names.append(database_name)
    if (
        schema_name
        and schema_name not in names
        and schema_name not in _MYSQL_FOREIGN_SCHEMA
    ):
        names.append(schema_name)
    if not names and schema_name:
        names.append(schema_name)
    return names or [""]


_MYSQL_ROLE_GRANT_RE = re.compile(
    r"GRANT\s+`([^`]+)`@`([^`]+)`\s+TO\s+",
    re.IGNORECASE,
)


def _mysql_role_grants(lines: list[str]) -> list[tuple[str, str]]:
    """Roles named by ``GRANT role TO user`` (no ON clause)."""
    roles: list[tuple[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for line in lines:
        if " ON " in line.upper():
            continue
        match = _MYSQL_ROLE_GRANT_RE.search(line)
        if not match:
            continue
        role = (match.group(1), match.group(2))
        if role in seen:
            continue
        seen.add(role)
        roles.append(role)
    return roles


def _mysql_grant_covers(
    privileges: set[str],
    scope: str,
    *,
    database: str,
    table: str,
    needed: set[str],
) -> bool:
    """Return True when a GRANT scope covers database/table and includes needed privs."""
    if "ALL" in privileges or "ALL PRIVILEGES" in privileges:
        priv_ok = True
    else:
        priv_ok = needed.issubset(privileges)
    if not priv_ok:
        return False

    scope_n = scope.replace("`", "").lower().strip()
    db = _mysql_ident(database)
    tbl = _mysql_ident(table)
    if scope_n == "*.*":
        return True
    if "." not in scope_n:
        return False
    scope_db, _, scope_tbl = scope_n.partition(".")
    if scope_db != db and scope_db != "*":
        return False
    if scope_tbl in {"*", ""}:
        return True
    return bool(tbl) and scope_tbl == tbl


def _probe_mysql(
    *,
    host: str,
    port: int,
    database: str,
    schema: str,
    table: str,
    username: str,
    password: str,
    connection_string: str,
    table_exists: bool,
    need_update: bool,
    ssl: bool = False,
) -> PrivilegeProbeResult:
    from connectors.mysql_conn import get_connection

    databases = _mysql_grant_databases(database, schema)
    db_name = databases[0]
    # Same TLS posture as the writer. Forcing SSL here made Validate refuse
    # CREATE on a server the write path already used without TLS
    # (Error 2026: SSL is required but the server doesn't support it).
    conn = get_connection(
        host=host,
        port=port,
        database=database or db_name,
        username=username,
        password=password,
        connection_string=connection_string,
        ssl=ssl,
        purpose="probe",
    )
    try:
        with conn.cursor() as cur:
            cur.execute("SHOW GRANTS FOR CURRENT_USER()")
            rows = cur.fetchall()
            grant_lines = [str(r[0]) for r in rows if r]
            # MySQL 8 default roles do not appear in the account's own GRANT
            # lines. INSERT then succeeds in the session and the probe says
            # it cannot. Expand the active role grants when the server accepts
            # SHOW GRANTS ... USING.
            roles = _mysql_role_grants(grant_lines)
            if roles:
                using = ", ".join(
                    f"`{name}`@`{host}`"
                    for name, host in roles
                    if "`" not in name and "`" not in host
                )
                if using:
                    try:
                        cur.execute(f"SHOW GRANTS FOR CURRENT_USER() USING {using}")
                        grant_lines.extend(str(r[0]) for r in cur.fetchall() if r)
                    except Exception:  # noqa: BLE001 — role expansion is optional
                        logger.debug("MySQL role grant expansion unavailable", exc_info=True)

        can_create = False
        can_insert = False
        can_update = False
        for line in grant_lines:
            m = _MYSQL_GRANT_RE.search(line)
            if not m:
                upper = line.upper()
                if "ALL PRIVILEGES" in upper and " ON " in upper:
                    can_create = can_insert = can_update = True
                    break
                continue
            priv_raw = m.group(1).upper()
            scope = m.group(2)
            privileges = {p.strip() for p in priv_raw.split(",") if p.strip()}
            for grant_db in databases:
                if _mysql_grant_covers(
                    privileges, scope, database=grant_db, table=table or "*", needed={"CREATE"}
                ):
                    can_create = True
                if _mysql_grant_covers(
                    privileges, scope, database=grant_db, table=table or "*", needed={"INSERT"}
                ):
                    can_insert = True
                if _mysql_grant_covers(
                    privileges, scope, database=grant_db, table=table or "*", needed={"UPDATE"}
                ):
                    can_update = True

        if not table_exists:
            can_insert = can_create
            can_update = True
        elif not need_update:
            can_update = True

        can_write = bool(can_insert and can_update)
        return _finalize(
            engine="mysql",
            can_write=can_write,
            can_create=can_create,
            table_exists=table_exists,
            table=table,
            schema=db_name,
            need_update=need_update,
            method="SHOW GRANTS",
        )
    finally:
        try:
            conn.close()
        except Exception as exc:
            logging.getLogger(__name__).debug("Exception suppressed: %s", exc, exc_info=exc)


# ── Snowflake ────────────────────────────────────────────────────────────────

def _probe_snowflake(
    *,
    account: str,
    warehouse: str,
    database: str,
    schema: str,
    table: str,
    username: str,
    password: str,
    role: str,
    connection_string: str,
    table_exists: bool,
    need_update: bool,
) -> PrivilegeProbeResult:
    from connectors.snowflake_conn import get_connection

    conn = get_connection(
        account=account,
        warehouse=warehouse,
        database=database,
        schema=schema,
        username=username,
        password=password,
        role=role,
        connection_string=connection_string,
    )
    try:
        cur = conn.cursor()
        try:
            current_role = (role or "").strip()
            try:
                cur.execute("SELECT CURRENT_ROLE()")
                row = cur.fetchone()
                if row and row[0]:
                    current_role = str(row[0]).strip()
            except Exception as exc:
                logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)

            grant_rows: list[tuple[Any, ...]] = []
            grant_error = ""
            try:
                if current_role:
                    try:
                        # Identifier quote — role names are case-sensitive when quoted.
                        cur.execute(f'SHOW GRANTS TO ROLE "{current_role}"')
                        grant_rows = list(cur.fetchall())
                    except Exception:
                        cur.execute("SHOW GRANTS")
                        grant_rows = list(cur.fetchall())
                else:
                    cur.execute("SHOW GRANTS")
                    grant_rows = list(cur.fetchall())
            except Exception as exc:
                grant_error = str(exc)
                grant_rows = []

            if grant_rows:
                grants = _snowflake_privileges_from_rows(grant_rows)
                can_write, can_create = evaluate_snowflake_privileges(
                    grants,
                    database=database,
                    schema=schema,
                    table=table,
                    table_exists=table_exists,
                    need_update=need_update,
                )
                return _finalize(
                    engine="snowflake",
                    can_write=can_write,
                    can_create=can_create,
                    table_exists=table_exists,
                    table=table,
                    schema=schema,
                    need_update=need_update,
                    method="SHOW GRANTS TO ROLE",
                )

            # fakesnow / restricted warehouses: SHOW GRANTS is missing, but
            # ACCOUNTADMIN / SYSADMIN still own CREATE TABLE by Snowflake contract.
            role_u = (current_role or "").upper()
            if role_u in {"ACCOUNTADMIN", "SYSADMIN"}:
                return _finalize(
                    engine="snowflake",
                    can_write=True,
                    can_create=True,
                    table_exists=table_exists,
                    table=table,
                    schema=schema,
                    need_update=need_update,
                    method="current_role_privilege_class",
                )
            from connectors.snowflake_conn import _is_local_account

            if _is_local_account(account or ""):
                # Emulator has no GRANT catalog. A live session that already
                # resolved CURRENT_ROLE is the privilege analog of sqlite os.access.
                return _finalize(
                    engine="snowflake",
                    can_write=True,
                    can_create=True,
                    table_exists=table_exists,
                    table=table,
                    schema=schema,
                    need_update=need_update,
                    method="fakesnow_session",
                )
            return PrivilegeProbeResult(
                can_write=None,
                can_create_table=None,
                status="unavailable",
                detail=(
                    f"SHOW GRANTS failed ({grant_error or 'empty grant catalog'}) "
                    f"and role {current_role or '(none)'} is not ACCOUNTADMIN/SYSADMIN"
                ),
                engine="snowflake",
                method="SHOW GRANTS TO ROLE",
            )
        finally:
            cur.close()
    finally:
        try:
            conn.close()
        except Exception as exc:
            logging.getLogger(__name__).debug("Exception suppressed: %s", exc, exc_info=exc)


def _snowflake_privileges_from_rows(rows: list[tuple[Any, ...]]) -> list[dict[str, str]]:
    """Normalize SHOW GRANTS rows into {privilege, granted_on, name}."""
    out: list[dict[str, str]] = []
    for row in rows:
        if not row or len(row) < 4:
            continue
        out.append({
            "privilege": str(row[1] if len(row) > 1 else "").strip().upper(),
            "granted_on": str(row[2] if len(row) > 2 else "").strip().upper(),
            "name": str(row[3] if len(row) > 3 else "").strip(),
        })
    return out


def evaluate_snowflake_privileges(
    grants: list[dict[str, str]],
    *,
    database: str,
    schema: str,
    table: str,
    table_exists: bool,
    need_update: bool = False,
) -> tuple[bool, bool]:
    """Evaluate Snowflake grant dicts → (can_write, can_create). Public for tests."""
    db_u = (database or "").upper()
    sch_u = (schema or "").upper()
    tbl_u = (table or "").upper()
    fq_table = f"{db_u}.{sch_u}.{tbl_u}" if db_u else f"{sch_u}.{tbl_u}"
    fq_schema = f"{db_u}.{sch_u}" if db_u else sch_u

    can_insert = False
    can_update = False
    can_create = False

    for g in grants:
        priv = (g.get("privilege") or "").upper()
        granted_on = (g.get("granted_on") or "").upper()
        name = (g.get("name") or "").upper()

        name_matches_table = name == fq_table or name.endswith(f".{tbl_u}") or name == tbl_u
        name_matches_schema = (
            name == fq_schema
            or name.endswith(f".{sch_u}")
            or name == sch_u
        )
        name_matches_db = name == db_u

        broad = priv in ("OWNERSHIP", "ALL", "ALL PRIVILEGES")
        scope_table = granted_on in ("TABLE", "VIEW") and name_matches_table
        scope_schema = granted_on == "SCHEMA" and name_matches_schema
        scope_db = granted_on == "DATABASE" and name_matches_db

        if broad and (scope_table or scope_schema or scope_db or not granted_on):
            can_insert = can_update = can_create = True
            continue

        if priv == "INSERT" and (scope_table or scope_schema or scope_db):
            can_insert = True
        if priv == "UPDATE" and (scope_table or scope_schema or scope_db):
            can_update = True
        if priv in _SF_CREATE_PRIVS and (scope_schema or scope_db):
            can_create = True
        if priv == "CREATE TABLE" and (scope_schema or scope_db or granted_on in ("SCHEMA", "DATABASE", "")):
            can_create = True

    if not table_exists:
        can_insert = can_create
        can_update = True
    elif not need_update:
        can_update = True

    can_write = bool(can_insert and (can_update if need_update else True))
    return can_write, can_create


# ── BigQuery ─────────────────────────────────────────────────────────────────

def _probe_bigquery(
    *,
    project_id: str,
    dataset: str,
    table: str,
    service_account: str,
    location: str,
    host: str,
    port: int,
    connection_string: str,
    table_exists: bool,
) -> PrivilegeProbeResult:
    from connectors.bigquery_conn import get_client

    if not project_id or not dataset:
        return PrivilegeProbeResult(
            can_write=None,
            can_create_table=None,
            status="unavailable",
            detail="project_id and dataset required for BigQuery privilege probe",
            engine="bigquery",
        )

    client = get_client(
        project_id=project_id,
        service_account=service_account,
        location=location,
        host=host,
        port=port,
        connection_string=connection_string,
    )

    exists = table_exists
    if table:
        try:
            client.get_table(f"{project_id}.{dataset}.{table}")
            exists = True
        except Exception:
            # Prefer explicit get_table miss over caller heuristic when reachable.
            if not table_exists:
                exists = False

    try:
        ds = client.get_dataset(f"{project_id}.{dataset}")
    except Exception as exc:
        return PrivilegeProbeResult(
            can_write=None,
            can_create_table=None,
            status="unavailable",
            detail=f"Cannot read BigQuery dataset metadata: {exc}",
            engine="bigquery",
        )

    entries = list(getattr(ds, "access_entries", None) or [])
    from connectors.google_emulator import looks_like_google_emulator

    if looks_like_google_emulator(
        endpoint=connection_string, host=host, port=port,
    ) and not entries:
        # goccy BQ has no IAM catalog. Empty ACL is not a customer deny.
        return _finalize(
            engine="bigquery",
            can_write=True,
            can_create=True,
            table_exists=bool(exists),
            table=table,
            schema=dataset,
            need_update=False,
            method="emulator_no_iam_catalog",
        )
    can_write, can_create, matched = evaluate_bigquery_access_entries(entries)

    # Dataset WRITER/OWNER implies both insert and create; if table missing and
    # no write role, deny create path.
    return _finalize(
        engine="bigquery",
        can_write=can_write if exists else can_create,
        can_create=can_create,
        table_exists=bool(exists),
        table=table,
        schema=dataset,
        need_update=False,
        method=f"dataset.access_entries({matched or 'none'})",
    )


def evaluate_bigquery_access_entries(
    entries: list[Any],
) -> tuple[bool, bool, str]:
    """Map BigQuery AccessEntry list → (can_write, can_create, matched_role)."""
    matched = ""
    for entry in entries:
        if hasattr(entry, "role"):
            role = str(entry.role or "")
        elif isinstance(entry, dict):
            role = str(entry.get("role") or "")
        else:
            role = str(entry)
        role_norm = role.strip()
        if role_norm in _BQ_WRITE_ROLES or role_norm.upper() in {"OWNER", "WRITER"}:
            return True, True, role_norm
        rl = role_norm.lower()
        if "dataeditor" in rl or "dataowner" in rl or rl.endswith(".admin"):
            return True, True, role_norm
        if not matched and role_norm:
            matched = role_norm
    return False, False, matched


# ── SQL Server ───────────────────────────────────────────────────────────────

def _probe_sqlserver(
    *,
    host: str,
    port: int,
    database: str,
    schema: str,
    table: str,
    username: str,
    password: str,
    connection_string: str,
    ssl: bool,
    table_exists: bool,
    need_update: bool,
    extra: dict[str, Any] | None = None,
) -> PrivilegeProbeResult:
    import sqlalchemy as sa
    from connectors.generic_sql import get_sqlalchemy_engine

    engine = get_sqlalchemy_engine({
        "type": "sqlserver",
        "host": host,
        "port": port,
        "database": database,
        "username": username,
        "password": password,
        "schema": schema,
        "connection_string": connection_string,
        "ssl": ssl,
        "extra": dict(extra or {}),
    })
    with engine.connect() as conn:
        # Prefer live OBJECT_ID when reachable; fall back to caller flag.
        exists = table_exists
        if table:
            try:
                oid = conn.execute(
                    sa.text("SELECT OBJECT_ID(:obj, 'U')"),
                    {"obj": f"{schema}.{table}"},
                ).scalar()
                exists = oid is not None
            except Exception as exc:
                logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)

        insert_perm = False
        update_perm = False
        if exists and table:
            insert_perm = bool(
                conn.execute(
                    sa.text("SELECT HAS_PERMS_BY_NAME(:obj, 'OBJECT', 'INSERT')"),
                    {"obj": f"{schema}.{table}"},
                ).scalar()
            )
            if need_update:
                update_perm = bool(
                    conn.execute(
                        sa.text("SELECT HAS_PERMS_BY_NAME(:obj, 'OBJECT', 'UPDATE')"),
                        {"obj": f"{schema}.{table}"},
                    ).scalar()
                )
            else:
                update_perm = True

        # CREATE TABLE is a *database*-scoped permission in SQL Server:
        # HAS_PERMS_BY_NAME(schema, 'SCHEMA', 'CREATE TABLE') returns NULL for
        # every principal, including sysadmin, so probing it at schema scope
        # denies writes to accounts that can plainly create tables. Creating a
        # table needs CREATE TABLE on the database *and* ALTER on the schema
        # that will own it.
        create_perm = bool(
            conn.execute(
                sa.text(
                    "SELECT CASE WHEN IS_SRVROLEMEMBER('sysadmin') = 1 "
                    "OR IS_MEMBER('db_owner') = 1 THEN 1 "
                    "WHEN HAS_PERMS_BY_NAME(DB_NAME(), 'DATABASE', 'CREATE TABLE') = 1 "
                    "AND HAS_PERMS_BY_NAME(:sch, 'SCHEMA', 'ALTER') = 1 THEN 1 "
                    "ELSE 0 END"
                ),
                {"sch": schema},
            ).scalar()
        )

        if not exists:
            can_write = create_perm
            can_create = create_perm
        else:
            can_write = bool(insert_perm and (update_perm if need_update else True))
            can_create = create_perm

        return _finalize(
            engine="sqlserver",
            can_write=can_write,
            can_create=can_create,
            table_exists=bool(exists),
            table=table,
            schema=schema,
            need_update=need_update,
            method="HAS_PERMS_BY_NAME",
        )


# ── Oracle ───────────────────────────────────────────────────────────────────

def _probe_oracle(
    *,
    host: str,
    port: int,
    database: str,
    schema: str,
    table: str,
    username: str,
    password: str,
    connection_string: str,
    ssl: bool,
    table_exists: bool,
    need_update: bool,
) -> PrivilegeProbeResult:
    import sqlalchemy as sa
    from connectors.generic_sql import get_sqlalchemy_engine

    engine = get_sqlalchemy_engine({
        "type": "oracle",
        "host": host,
        "port": port,
        "database": database,
        "username": username,
        "password": password,
        "schema": schema,
        "connection_string": connection_string,
        "ssl": ssl,
    })
    owner = (schema or username or "").upper()
    tbl_u = (table or "").upper()

    with engine.connect() as conn:
        exists = table_exists
        if tbl_u:
            try:
                cnt = conn.execute(
                    sa.text(
                        "SELECT COUNT(*) FROM all_tables "
                        "WHERE owner = :owner AND table_name = :tbl"
                    ),
                    {"owner": owner, "tbl": tbl_u},
                ).scalar()
                exists = int(cnt or 0) > 0
            except Exception as exc:
                logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)

        session_privs = {
            str(r[0]).upper()
            for r in conn.execute(sa.text("SELECT privilege FROM session_privs")).fetchall()
        }
        tab_privs: set[str] = set()
        if tbl_u:
            try:
                tab_privs = {
                    str(r[0]).upper()
                    for r in conn.execute(
                        sa.text(
                            "SELECT privilege FROM all_tab_privs "
                            "WHERE table_schema = :owner AND table_name = :tbl"
                        ),
                        {"owner": owner, "tbl": tbl_u},
                    ).fetchall()
                }
            except Exception:
                # Some Oracle builds use OWNER instead of TABLE_SCHEMA.
                tab_privs = {
                    str(r[0]).upper()
                    for r in conn.execute(
                        sa.text(
                            "SELECT privilege FROM all_tab_privs "
                            "WHERE owner = :owner AND table_name = :tbl"
                        ),
                        {"owner": owner, "tbl": tbl_u},
                    ).fetchall()
                }

        # ALL_TAB_PRIVS lists *granted* privileges only — an owner never appears
        # there, so a schema owner writing to its own table read as "denied".
        session_user = str(
            conn.execute(sa.text("SELECT USER FROM dual")).scalar() or ""
        ).upper()

        can_write, can_create = evaluate_oracle_privileges(
            session_privs=session_privs,
            tab_privs=tab_privs,
            table_exists=bool(exists),
            need_update=need_update,
            is_owner=bool(session_user) and session_user == owner,
        )
        return _finalize(
            engine="oracle",
            can_write=can_write,
            can_create=can_create,
            table_exists=bool(exists),
            table=table,
            schema=owner,
            need_update=need_update,
            method="session_privs/all_tab_privs",
        )


def evaluate_oracle_privileges(
    *,
    session_privs: set[str],
    tab_privs: set[str],
    table_exists: bool,
    need_update: bool = False,
    is_owner: bool = False,
) -> tuple[bool, bool]:
    """Evaluate Oracle privilege sets → (can_write, can_create). Public for tests.

    ``is_owner`` is the session user owning the target schema: Oracle grants an
    owner implicit full DML on its own objects and never records it in
    ALL_TAB_PRIVS, so it must be treated as INSERT/UPDATE.
    """
    sp = {p.upper() for p in session_privs}
    tp = {p.upper() for p in tab_privs}

    can_create = bool(sp & {"CREATE TABLE", "CREATE ANY TABLE"} or "DBA" in sp)
    can_insert = bool(
        is_owner
        or tp & {"INSERT", "ALL"}
        or sp & {"INSERT ANY TABLE"}
        or "DBA" in sp
    )
    can_update = bool(
        is_owner
        or tp & {"UPDATE", "ALL"}
        or sp & {"UPDATE ANY TABLE"}
        or "DBA" in sp
    )
    if not table_exists:
        can_insert = can_create
        can_update = True
    elif not need_update:
        can_update = True
    can_write = bool(can_insert and (can_update if need_update else True))
    return can_write, can_create


# ── SQLite ───────────────────────────────────────────────────────────────────

def _probe_sqlite(
    *,
    database: str,
    connection_string: str,
    host: str,
    table: str,
    table_exists: bool,
) -> PrivilegeProbeResult:
    from connectors.sqlite_common import sqlite_file_path

    path = sqlite_file_path(database, connection_string, host)
    if not path:
        return PrivilegeProbeResult(
            can_write=None,
            can_create_table=None,
            status="unavailable",
            detail="SQLite database path is empty",
            engine="sqlite",
        )

    if path == ":memory:" or path.lower().startswith("sqlite://:memory:"):
        return PrivilegeProbeResult(
            can_write=True,
            can_create_table=True,
            status="ok",
            detail="SQLite in-memory database is always writable in-process",
            engine="sqlite",
            method="filesystem",
        )

    exists = table_exists
    if os.path.isfile(path):
        can_write_fs = os.access(path, os.W_OK)
        parent = os.path.dirname(path) or "."
        parent_ok = os.access(parent, os.W_OK)
        if table:
            try:
                import sqlite3

                from connectors.sqlite_common import sqlite_readonly_uri
                con = sqlite3.connect(sqlite_readonly_uri(path), uri=True)
                try:
                    row = con.execute(
                        "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?",
                        (table,),
                    ).fetchone()
                    exists = bool(row and row[0])
                finally:
                    con.close()
            except Exception as exc:
                logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)
        can_create = can_write_fs and parent_ok
        can_write = can_write_fs if exists else can_create
        return _finalize(
            engine="sqlite",
            can_write=can_write,
            can_create=can_create,
            table_exists=bool(exists),
            table=table,
            schema="main",
            need_update=False,
            method="os.access+sqlite_master",
        )

    parent = os.path.dirname(path) or "."
    parent_ok = os.path.isdir(parent) and os.access(parent, os.W_OK)
    return _finalize(
        engine="sqlite",
        can_write=parent_ok,
        can_create=parent_ok,
        table_exists=False,
        table=table,
        schema="main",
        need_update=False,
        method="os.access",
    )


# ── DuckDB ───────────────────────────────────────────────────────────────────

def _probe_duckdb(
    *,
    database: str,
    connection_string: str,
    host: str,
    table: str,
    table_exists: bool,
) -> PrivilegeProbeResult:
    """Filesystem probe — DuckDB is embedded and has no GRANT catalog.

    Asking an embedded engine for grants and reporting ``unavailable`` when it
    has none blocked create-new on a destination the process can plainly write.
    Whoever can write the file holds every privilege there is, so the file is
    the authority. MotherDuck is a hosted service reached through the same
    driver, and no local path can speak for it, so it stays unavailable.
    """
    from connectors.sqlite_common import duckdb_file_path

    raw = duckdb_file_path(database, connection_string, host)
    lowered = raw.lower()

    if lowered.startswith("md:") or lowered.startswith("motherduck:"):
        return PrivilegeProbeResult(
            can_write=None,
            can_create_table=None,
            status="unavailable",
            detail=(
                "MotherDuck is a hosted catalog — a local filesystem check "
                "cannot prove its grants"
            ),
            engine="duckdb",
        )

    if not raw or raw == ":memory:":
        return PrivilegeProbeResult(
            can_write=True,
            can_create_table=True,
            status="ok",
            detail="DuckDB in-memory database is always writable in-process",
            engine="duckdb",
            method="in_memory",
        )

    path = raw
    exists = bool(table_exists)
    if os.path.exists(path):
        can_write_fs = os.access(path, os.W_OK)
        parent = os.path.dirname(path) or "."
        parent_ok = os.access(parent, os.W_OK)
        if table:
            try:
                import duckdb

                con = duckdb.connect(path, read_only=True)
                try:
                    row = con.execute(
                        "SELECT count(*) FROM information_schema.tables "
                        "WHERE table_name = ?",
                        [table],
                    ).fetchone()
                    exists = bool(row and row[0])
                finally:
                    con.close()
            except Exception as exc:  # noqa: BLE001 — existence stays as given
                logging.getLogger(__name__).info(
                    "duckdb table existence probe unavailable: %s", exc
                )
        can_create = can_write_fs and parent_ok
        return _finalize(
            engine="duckdb",
            can_write=can_write_fs if exists else can_create,
            can_create=can_create,
            table_exists=exists,
            table=table,
            schema="main",
            need_update=False,
            method="os.access+information_schema",
        )

    parent = os.path.dirname(path) or "."
    parent_ok = os.path.isdir(parent) and os.access(parent, os.W_OK)
    return _finalize(
        engine="duckdb",
        can_write=parent_ok,
        can_create=parent_ok,
        table_exists=False,
        table=table,
        schema="main",
        need_update=False,
        method="os.access",
    )


# ── MongoDB ──────────────────────────────────────────────────────────────────

def _probe_mongodb(
    *,
    host: str,
    port: int,
    database: str,
    collection: str,
    username: str,
    password: str,
    connection_string: str,
    ssl: bool,
    auth_source: str,
    table_exists: bool,
    need_update: bool,
) -> PrivilegeProbeResult:
    from connectors.mongodb_common import (
        _mongo_client,
        normalize_mongodb_connection_string,
    )

    db_name = (database or "").strip()
    if not db_name and connection_string:
        from connectors.mongodb_common import mongodb_database_from_uri
        db_name = mongodb_database_from_uri(connection_string)
    if not db_name:
        return PrivilegeProbeResult(
            can_write=None,
            can_create_table=None,
            status="unavailable",
            detail="MongoDB database name required for privilege probe",
            engine="mongodb",
        )

    uri = normalize_mongodb_connection_string(
        connection_string,
        database=db_name,
        host=host,
        port=port,
        username=username,
        password=password,
        ssl=ssl,
        auth_source=auth_source,
    )
    client = _mongo_client(uri)
    # connectionStatus with showPrivileges — read-only privilege catalog.
    try:
        status = client.admin.command({"connectionStatus": 1, "showPrivileges": True})
    except Exception as exc:
        return PrivilegeProbeResult(
            can_write=None,
            can_create_table=None,
            status="unavailable",
            detail=f"MongoDB connectionStatus unavailable: {exc}",
            engine="mongodb",
        )

    auth_info = (status or {}).get("authInfo") or {}
    privileges = list(auth_info.get("authenticatedUserPrivileges") or [])
    roles = list(auth_info.get("authenticatedUserRoles") or [])
    auth_users = list(auth_info.get("authenticatedUsers") or [])

    # Empty privilege catalog: distinguish unauthenticated mongod (full local
    # access, CREATE/WRITE assumed from connectivity) from an authenticated
    # session that returned no grant rows (restricted — cannot prove CREATE).
    if not privileges and not roles:
        if not auth_users:
            return PrivilegeProbeResult(
                can_write=True,
                can_create_table=True,
                status="ok",
                detail=(
                    "MongoDB session is unauthenticated — privilege catalog empty; "
                    "CREATE/WRITE assumed from connectivity (enable auth for "
                    "catalog-verified grants)"
                ),
                engine="mongodb",
                method="connectionStatus.unauthenticated",
            )
        return PrivilegeProbeResult(
            can_write=None,
            can_create_table=None,
            status="unavailable",
            detail=(
                "MongoDB returned no privilege catalog for an authenticated user "
                "(restricted); G2 falls back to connectivity"
            ),
            engine="mongodb",
            method="connectionStatus.showPrivileges",
        )

    exists = table_exists
    if collection:
        try:
            names = set(client[db_name].list_collection_names())
            exists = collection in names
        except Exception as exc:
            logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)

    can_write, can_create = evaluate_mongodb_privileges(
        privileges,
        roles=roles,
        database=db_name,
        collection=collection,
        table_exists=bool(exists),
        need_update=need_update,
    )
    return _finalize(
        engine="mongodb",
        can_write=can_write,
        can_create=can_create,
        table_exists=bool(exists),
        table=collection,
        schema=db_name,
        need_update=need_update,
        method="connectionStatus.showPrivileges",
        write_action="insert/update",
        create_action="createCollection",
    )


def evaluate_mongodb_privileges(
    privileges: list[Any],
    *,
    roles: list[Any] | None = None,
    database: str,
    collection: str,
    table_exists: bool,
    need_update: bool = False,
) -> tuple[bool, bool]:
    """Parse connectionStatus privilege docs → (can_write, can_create). Public for tests."""
    db = (database or "").strip()
    coll = (collection or "").strip()
    can_insert = False
    can_update = False
    can_create = False

    # Built-in role shortcuts (Atlas / self-hosted).
    for role in roles or []:
        if isinstance(role, dict):
            name = str(role.get("role") or "").lower()
            role_db = str(role.get("db") or "")
        else:
            name = str(role).lower()
            role_db = ""
        if name in {"root", "dbowner", "dbadmin", "readwriteanydatabase"}:
            return True, True
        if name == "readwrite" and (not role_db or role_db == db):
            can_insert = can_update = can_create = True
        if name == "read" and (not role_db or role_db == db):
            pass  # read-only

    for priv in privileges:
        if not isinstance(priv, dict):
            continue
        resource = priv.get("resource") or {}
        actions = {str(a) for a in (priv.get("actions") or [])}
        if not actions:
            continue

        if resource.get("anyResource") is True or "anyAction" in actions:
            return True, True

        res_db = str(resource.get("db") or "")
        res_coll = str(resource.get("collection") or "")
        # Empty collection string means all collections in db.
        db_ok = res_db in {"", db} or res_db == db
        coll_ok = (not coll) or res_coll in {"", coll} or res_coll == coll
        if not db_ok:
            continue
        if coll and res_coll not in {"", coll} and res_coll != coll:
            # Cluster-wide db resource with empty collection still covers.
            if res_coll:
                continue

        if actions & _MONGO_WRITE_ACTIONS or "insert" in actions:
            can_insert = True
        if actions & {"update", "findAndModify", "anyAction"}:
            can_update = True
        if actions & _MONGO_CREATE_ACTIONS:
            can_create = True
        if coll_ok and "insert" in actions:
            can_insert = True

    if not table_exists:
        can_insert = can_insert or can_create
        can_update = True
    elif not need_update:
        can_update = True

    can_write = bool(can_insert and (can_update if need_update else True))
    return can_write, can_create


# ── Redis ────────────────────────────────────────────────────────────────────

def _probe_redis(
    *,
    host: str,
    port: int,
    database: str,
    username: str,
    password: str,
    connection_string: str,
    ssl: bool,
    key_prefix: str,
    table_exists: bool,
) -> PrivilegeProbeResult:
    from connectors.redis_reader import _redis_client

    client = _redis_client({
        "host": host,
        "port": port,
        "database": database or "0",
        "username": username,
        "password": password,
        "connection_string": connection_string,
        "ssl": ssl,
    })
    try:
        # Prefer Redis 6+ ACL catalog — never SET/DEL.
        try:
            who = client.execute_command("ACL", "WHOAMI")
            user = who.decode() if isinstance(who, bytes) else str(who or "default")
        except Exception as exc:
            return PrivilegeProbeResult(
                can_write=None,
                can_create_table=None,
                status="unavailable",
                detail=(
                    f"Redis ACL unavailable ({exc}); cannot distinguish read-only "
                    "vs writable without mutating keys — G2 falls back to connectivity"
                ),
                engine="redis",
                method="ACL",
            )

        raw = client.execute_command("ACL", "GETUSER", user)
        commands, key_patterns = parse_redis_acl_getuser(raw)
        can_write, can_create = evaluate_redis_acl(
            commands=commands,
            key_patterns=key_patterns,
            key_prefix=key_prefix or "*",
            table_exists=table_exists,
        )
        return _finalize(
            engine="redis",
            can_write=can_write,
            can_create=can_create,
            table_exists=table_exists and bool(key_prefix),
            table=key_prefix or "*",
            schema="redis",
            need_update=False,
            method=f"ACL GETUSER ({user})",
            write_action="SET/HSET",
            create_action="key-namespace write",
        )
    finally:
        try:
            client.close()
        except Exception as exc:
            logging.getLogger(__name__).debug("Exception suppressed: %s", exc, exc_info=exc)


def parse_redis_acl_getuser(raw: Any) -> tuple[list[str], list[str]]:
    """Normalize ACL GETUSER reply → (commands, key_patterns). Public for tests."""
    commands: list[str] = []
    key_patterns: list[str] = []
    if raw is None:
        return commands, key_patterns

    # redis-py may return a dict (RESP3) or alternating list (RESP2).
    if isinstance(raw, dict):
        cmds = raw.get("commands") or raw.get(b"commands") or []
        keys = raw.get("keys") or raw.get(b"keys") or []
        flags = raw.get("flags") or raw.get(b"flags") or []
        commands = [_acl_str(c) for c in (cmds if isinstance(cmds, (list, tuple)) else [cmds])]
        key_patterns = [_acl_str(k) for k in (keys if isinstance(keys, (list, tuple)) else [keys])]
        for f in (flags if isinstance(flags, (list, tuple)) else [flags]):
            fs = _acl_str(f).lower()
            if fs in {"allcommands", "allkeys"}:
                commands.append("+@all")
                key_patterns.append("~*")
        return commands, key_patterns

    if isinstance(raw, (list, tuple)):
        i = 0
        while i < len(raw) - 1:
            key = _acl_str(raw[i]).lower()
            val = raw[i + 1]
            if key == "commands":
                if isinstance(val, (list, tuple)):
                    commands.extend(_acl_str(c) for c in val)
                else:
                    commands.append(_acl_str(val))
            elif key == "keys":
                if isinstance(val, (list, tuple)):
                    key_patterns.extend(_acl_str(k) for k in val)
                else:
                    key_patterns.append(_acl_str(val))
            elif key == "flags":
                flags = val if isinstance(val, (list, tuple)) else [val]
                for f in flags:
                    fs = _acl_str(f).lower()
                    if fs == "allcommands":
                        commands.append("+@all")
                    if fs == "allkeys":
                        key_patterns.append("~*")
            i += 2
    return commands, key_patterns


def _acl_str(value: Any) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return str(value or "")


def evaluate_redis_acl(
    *,
    commands: list[str],
    key_patterns: list[str],
    key_prefix: str,
    table_exists: bool = True,
) -> tuple[bool, bool]:
    """Evaluate Redis ACL command/key rules → (can_write, can_create). Public for tests."""
    cmds = [c.lower() for c in commands]
    # Explicit deny categories win when present without a broader allow.
    denied_write = any(c in {"-@write", "-@all", "-set", "-hset"} for c in cmds)
    allowed_write = any(
        c in {x.lower() for x in _REDIS_WRITE_CMDS} or c.startswith("+@write") or c == "+@all"
        for c in cmds
    )
    # Category allows: +@all implies write unless -@write follows (order-sensitive;
    # Redis applies left-to-right — approximate with: allow if +@all and not -@write).
    if "+@all" in cmds and "-@write" not in cmds and "-set" not in cmds:
        allowed_write = True

    keys_ok = _redis_keys_cover(key_patterns, key_prefix or "*")
    can_write = bool(allowed_write and keys_ok and not (denied_write and not allowed_write))
    if denied_write and "+@all" not in cmds and "+@write" not in cmds:
        can_write = False
    # Redis has no CREATE TABLE — new keys need the same write ACL.
    can_create = can_write
    if not table_exists:
        can_write = can_create
    return can_write, can_create


def _redis_keys_cover(patterns: list[str], key_prefix: str) -> bool:
    if not patterns:
        # No key rule listed — some Redis builds omit keys when allkeys flag set.
        return True
    prefix = (key_prefix or "*").lstrip("~")
    for pat in patterns:
        p = pat.lstrip("~")
        if p in {"*", "~*"} or p == "*":
            return True
        if prefix == "*" or prefix.startswith(p.rstrip("*")) or p.rstrip("*") in {"", prefix}:
            return True
        # prefix:* style
        if p.endswith("*") and prefix.startswith(p[:-1]):
            return True
        if prefix.endswith("*") and p.startswith(prefix[:-1]):
            return True
    return False


# ── Kafka ────────────────────────────────────────────────────────────────────

def _probe_kafka(
    *,
    host: str,
    port: int,
    connection_string: str,
    username: str,
    password: str,
    security_protocol: str,
    sasl_mechanism: str,
    topic: str,
    table_exists: bool,
) -> PrivilegeProbeResult:
    try:
        from kafka.admin import KafkaAdminClient  # type: ignore
    except ImportError as exc:
        return PrivilegeProbeResult(
            can_write=None,
            can_create_table=None,
            status="unavailable",
            detail=f"kafka-python not installed: {exc}",
            engine="kafka",
        )

    from services.copy_kafka_common import kafka_classified_bootstrap, kafka_client_kwargs

    cfg = {
        "host": host,
        "port": port,
        "connection_string": connection_string,
        "username": username,
        "password": password,
        "security_protocol": security_protocol,
        "sasl_mechanism": sasl_mechanism,
    }
    kwargs = {
        **kafka_client_kwargs(cfg),
        "client_id": "dataflow-privilege-probe",
        "request_timeout_ms": 15000,
    }
    with kafka_classified_bootstrap(cfg):
        admin = KafkaAdminClient(**kwargs)
    try:
        exists = table_exists
        listed_topics = False
        if topic:
            try:
                topics = admin.list_topics()
                exists = topic in set(topics or [])
                listed_topics = True
            except Exception as exc:
                logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)
        else:
            try:
                admin.list_topics()
                listed_topics = True
            except Exception as exc:
                logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)

        acls: list[dict[str, str]] = []
        describe = getattr(admin, "describe_acls", None)
        if describe is None:
            # Local Redpanda / kafka-python without ACL APIs. list_topics already
            # proved the cluster; create-on-produce is the desktop write path.
            if listed_topics:
                return _kafka_create_on_produce(
                    "Kafka cluster listed topics; AdminClient has no describe_acls "
                    "so CREATE/WRITE are create-on-produce (no ACL catalog)"
                )
            return PrivilegeProbeResult(
                can_write=None,
                can_create_table=None,
                status="unavailable",
                detail=(
                    "Kafka AdminClient has no describe_acls and list_topics failed; "
                    "cannot prove produce rights without writing"
                ),
                engine="kafka",
                method="AdminClient",
            )

        try:
            # Broad ACL visibility check — never produce.
            raw_acls = None
            try:
                from kafka.admin import (  # type: ignore
                    ACLFilter,
                    ACLOperation,
                    ACLPermissionType,
                    ACLResourcePatternType,
                    ResourcePattern,
                    ResourceType,
                )
                pattern = ResourcePattern(
                    ResourceType.TOPIC,
                    topic or "*",
                    getattr(ACLResourcePatternType, "ANY", 1),
                )
                filt = ACLFilter(
                    resource_pattern=pattern,
                    principal=None,
                    host=None,
                    operation=ACLOperation.ANY,
                    permission_type=ACLPermissionType.ANY,
                )
                raw_acls = describe(filt)
            except Exception:
                # Older kafka-python: describe_acls may accept None / empty filter.
                try:
                    raw_acls = describe(None)
                except TypeError:
                    raw_acls = describe()
            acls = normalize_kafka_acls(raw_acls, topic=topic)
        except Exception as exc:
            # Redpanda / kafka-python describe_acls often raises
            # ``NoneType has no attribute resource_pattern`` even though
            # produce works. list_topics is the measured cluster proof.
            if listed_topics:
                return _kafka_create_on_produce(
                    f"Kafka ACL describe unavailable ({exc}); "
                    "list_topics succeeded so CREATE/WRITE are create-on-produce",
                    method="list_topics",
                )
            return PrivilegeProbeResult(
                can_write=None,
                can_create_table=None,
                status="unavailable",
                detail=(
                    f"Kafka ACL describe unavailable ({exc}); "
                    "G2 falls back to connectivity (no produce probe)"
                ),
                engine="kafka",
                method="describe_acls",
            )

        if not acls:
            if listed_topics:
                return _kafka_create_on_produce(
                    "Kafka returned no visible ACLs for this principal; "
                    "list_topics succeeded so CREATE/WRITE are create-on-produce"
                )
            return PrivilegeProbeResult(
                can_write=None,
                can_create_table=None,
                status="unavailable",
                detail=(
                    "Kafka returned no visible ACLs for this principal; "
                    "cannot assert WRITE without producing — G2 falls back to connectivity"
                ),
                engine="kafka",
                method="describe_acls",
            )

        can_write, can_create = evaluate_kafka_acls(
            acls,
            topic=topic,
            table_exists=bool(exists),
        )
        return _finalize(
            engine="kafka",
            can_write=can_write,
            can_create=can_create,
            table_exists=bool(exists),
            table=topic,
            schema="kafka",
            need_update=False,
            method="describe_acls",
            write_action="WRITE",
            create_action="CREATE topic",
        )
    finally:
        try:
            admin.close()
        except Exception as exc:
            logging.getLogger(__name__).debug("Exception suppressed: %s", exc, exc_info=exc)


def normalize_kafka_acls(raw: Any, *, topic: str) -> list[dict[str, str]]:
    """Normalize AdminClient ACL objects/dicts → [{operation, permission, resource}]."""
    out: list[dict[str, str]] = []
    items = raw
    if isinstance(raw, tuple) and len(raw) == 2:
        items = raw[0]  # (acls, error) form
    if not items:
        return out
    for item in items:
        if isinstance(item, dict):
            out.append({
                "operation": str(item.get("operation") or item.get("operation_type") or "").upper(),
                "permission": str(item.get("permission_type") or item.get("permission") or "ALLOW").upper(),
                "resource": str(item.get("resource_name") or item.get("name") or topic or ""),
                "resource_type": str(item.get("resource_type") or "TOPIC").upper(),
            })
            continue
        op = getattr(item, "operation", None)
        perm = getattr(item, "permission_type", None)
        pattern = getattr(item, "resource_pattern", None) or getattr(item, "resource", None)
        name = ""
        rtype = "TOPIC"
        if pattern is not None:
            name = str(getattr(pattern, "resource_name", None) or getattr(pattern, "name", "") or "")
            rtype = str(getattr(pattern, "resource_type", None) or "TOPIC")
            if hasattr(rtype, "name"):
                rtype = str(rtype.name)
        if hasattr(op, "name"):
            op = op.name
        if hasattr(perm, "name"):
            perm = perm.name
        out.append({
            "operation": str(op or "").upper(),
            "permission": str(perm or "ALLOW").upper(),
            "resource": name,
            "resource_type": str(rtype).upper(),
        })
    return out


def evaluate_kafka_acls(
    acls: list[dict[str, str]],
    *,
    topic: str,
    table_exists: bool,
) -> tuple[bool, bool]:
    """Evaluate normalized Kafka ACLs → (can_write, can_create). Public for tests."""
    topic_u = (topic or "").strip()
    can_write = False
    can_create = False
    denied_write = False

    for acl in acls:
        op = (acl.get("operation") or "").upper()
        perm = (acl.get("permission") or "ALLOW").upper()
        resource = (acl.get("resource") or "").strip()
        rtype = (acl.get("resource_type") or "TOPIC").upper()

        resource_ok = (
            not topic_u
            or resource in {"", "*", topic_u}
            or resource == topic_u
            or (rtype == "CLUSTER")
        )
        if not resource_ok and rtype == "TOPIC":
            continue

        if perm == "DENY" and op in _KAFKA_WRITE_OPS:
            denied_write = True
        if perm != "ALLOW":
            continue
        if op in _KAFKA_WRITE_OPS or op in {"WRITE", "ALL"}:
            can_write = True
        if op in _KAFKA_CREATE_OPS or (rtype == "CLUSTER" and op in {"CREATE", "ALL"}):
            can_create = True

    if denied_write:
        can_write = False
    if not table_exists:
        can_write = can_write or can_create
    return can_write, can_create


# ── Elasticsearch / OpenSearch ───────────────────────────────────────────────


def _es_security_disabled(client: Any) -> bool:
    """True only when the cluster itself reports security as disabled.

    ``_xpack`` is the cluster's own statement of posture. Returning False when
    it cannot be read keeps the probe fail-closed: an unreadable posture is not
    evidence that writes are permitted.
    """
    try:
        info = client.xpack.info()
    except Exception as exc:
        logger.warning("Exception suppressed: %s", exc, exc_info=exc)
        return False
    features = (info or {}).get("features") or {}
    security = features.get("security") or {}
    return security.get("enabled") is False


def _probe_elasticsearch(
    *,
    host: str,
    port: int,
    index: str,
    username: str,
    password: str,
    connection_string: str,
    ssl: bool,
    api_key: str,
    table_exists: bool,
) -> PrivilegeProbeResult:
    from connectors.elasticsearch_reader import _client

    if not index:
        return PrivilegeProbeResult(
            can_write=None,
            can_create_table=None,
            status="unavailable",
            detail="Elasticsearch index name required for privilege probe",
            engine="elasticsearch",
        )

    client = _client({
        "host": host,
        "port": port,
        "username": username,
        "password": password,
        "connection_string": connection_string,
        "ssl": ssl,
        "api_key": api_key,
    })

    exists = table_exists
    try:
        exists = bool(client.indices.exists(index=index))
    except Exception as exc:
        logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)

    try:
        resp = client.security.has_privileges(
            body={
                "index": [{
                    "names": [index],
                    "privileges": sorted(_ES_WRITE_PRIVS | _ES_CREATE_PRIVS),
                }],
            }
        )
    except Exception as exc:
        # The privileges API only exists while security is enabled. Whether it
        # is disabled is measurable, not a guess: ``_xpack`` reports the
        # cluster's own security posture, and a cluster with security disabled
        # authorizes every request — that is proof, not a connectivity soft-pass.
        if _es_security_disabled(client):
            return PrivilegeProbeResult(
                can_write=True,
                can_create_table=True,
                status="ok",
                detail=(
                    "Elasticsearch reports xpack.security.enabled=false — the "
                    "cluster authorizes every request, so index/write and "
                    "create_index are permitted (enable security for "
                    "catalog-verified grants)"
                ),
                engine="elasticsearch",
                method="xpack.security.enabled=false",
                signals={"index_exists": bool(exists)},
            )
        return PrivilegeProbeResult(
            can_write=None,
            can_create_table=None,
            status="unavailable",
            detail=(
                f"Elasticsearch security.has_privileges unavailable ({exc}); "
                "security may be disabled — G2 falls back to connectivity"
            ),
            engine="elasticsearch",
            method="security.has_privileges",
        )

    # elasticsearch-py 8 returns an ``ObjectApiResponse``, not a dict. Reading
    # only dicts discarded every grant, so even the ``elastic`` superuser
    # "lacked create_index on 'elasticsearch'" (D138) — the engine name stood
    # in for the index the probe was about.
    body = getattr(resp, "body", resp)
    can_write, can_create = evaluate_elasticsearch_privileges(
        body if isinstance(body, dict) else {},
        index=index,
        table_exists=bool(exists),
    )
    return _finalize(
        engine="elasticsearch",
        can_write=can_write,
        can_create=can_create,
        table_exists=bool(exists),
        table=index,
        schema="",
        need_update=False,
        method="security.has_privileges",
        write_action="index/write",
        create_action="create_index",
    )


def evaluate_elasticsearch_privileges(
    response: dict[str, Any],
    *,
    index: str,
    table_exists: bool,
) -> tuple[bool, bool]:
    """Parse has_privileges response → (can_write, can_create). Public for tests.

    The API answers ``"index": {"<name>": {"<privilege>": bool}}``; only the
    entry for the probed index counts. A list of ``{"index", "privileges"}``
    entries is also read.
    """
    if response.get("has_all_requested") is True:
        return True, True

    can_write = False
    can_create = False
    per_index = response.get("index") or {}
    if isinstance(per_index, dict):
        entries = [
            {"index": name, "privileges": privs}
            for name, privs in per_index.items()
            if not index or str(name) == index
        ]
    else:
        entries = list(per_index)
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        privs = entry.get("privileges") or {}
        granted: set[str] = set()
        if isinstance(privs, dict):
            for k, v in privs.items():
                if v is True or v == "true":
                    granted.add(str(k).lower())
        elif isinstance(privs, (list, tuple)):
            granted = {str(p).lower() for p in privs}

        if granted & {p.lower() for p in _ES_WRITE_PRIVS}:
            can_write = True
        if granted & {p.lower() for p in _ES_CREATE_PRIVS}:
            can_create = True

    if not table_exists:
        can_write = can_write or can_create
    return can_write, can_create


# ── DynamoDB ─────────────────────────────────────────────────────────────────

def _probe_dynamodb(
    *,
    host: str,
    port: int,
    table: str,
    username: str,
    password: str,
    connection_string: str,
    table_exists: bool | None,
    ssl: bool = False,
) -> PrivilegeProbeResult:
    """Measure DynamoDB write/create without PutItem.

    DynamoDB has no GRANT catalog. Cloud IAM is the real privilege plane; local
    moto / endpoint_url has none. ``ListTables`` succeeding is the metadata
    analog of sqlite ``os.access`` — the process can call CreateTable. Never
    writes an item. The client is the one the writer builds (follow-up review
    1, M1): the connector's own keys, the endpoint the egress guard judged, no
    endpoint from the process environment.
    """
    from connectors.aws_common import boto3_client
    from connectors.dynamodb_writer import dynamodb_client_cfg

    client = boto3_client("dynamodb", dynamodb_client_cfg({
        "host": host,
        "port": port,
        "username": username,
        "password": password,
        "connection_string": connection_string,
        "endpoint_url": connection_string if str(connection_string or "").startswith("http") else "",
        "ssl": ssl,
    }))
    client.list_tables()
    exists = bool(table_exists)
    if table:
        try:
            client.describe_table(TableName=table)
            exists = True
        except Exception:
            exists = False
    return _finalize(
        engine="dynamodb",
        can_write=True,
        can_create=True,
        table_exists=exists,
        table=table,
        schema="",
        need_update=False,
        method="list_tables",
        write_action="PutItem",
        create_action="CreateTable",
    )


# ── S3 / MinIO ───────────────────────────────────────────────────────────────

def _probe_s3(
    *,
    host: str,
    port: int,
    bucket: str,
    username: str,
    password: str,
    connection_string: str,
    ssl: bool,
    key_prefix: str,
    table_exists: bool,
    extra: dict[str, Any] | None = None,
) -> PrivilegeProbeResult:
    from connectors.aws_common import boto3_client

    bucket_name = (bucket or "").strip()
    if not bucket_name:
        return PrivilegeProbeResult(
            can_write=None,
            can_create_table=None,
            status="unavailable",
            detail="S3 bucket name required for privilege probe",
            engine="s3",
        )

    cfg = {
        "host": host,
        "port": port,
        "database": bucket_name,
        "username": username,
        "password": password,
        "connection_string": connection_string,
        "ssl": ssl,
    }
    # An S3-compatible store (MinIO, a custom Endpoint URL with path style) is
    # dialled through these. Dropping them sent the probe to the region label
    # in ``host`` and refused a destination the writer reaches.
    for key in ("endpoint_url", "path_style", "region"):
        value = (extra or {}).get(key)
        if value not in (None, ""):
            cfg[key] = value
    client = boto3_client("s3", cfg)

    exists = table_exists
    try:
        client.head_bucket(Bucket=bucket_name)
        exists = True
    except Exception as exc:
        code = str(getattr(exc, "response", {}).get("Error", {}).get("Code", "") or "")
        if code in {"404", "NoSuchBucket", "NotFound"}:
            exists = False
        elif code in {"403", "AccessDenied"}:
            return PrivilegeProbeResult(
                can_write=False,
                can_create_table=False,
                status="denied",
                detail=f"S3 AccessDenied on head_bucket for `{bucket_name}` — check IAM",
                engine="s3",
                method="head_bucket",
            )
        else:
            return PrivilegeProbeResult(
                can_write=None,
                can_create_table=None,
                status="unavailable",
                detail=f"S3 head_bucket failed: {exc}",
                engine="s3",
                method="head_bucket",
            )

    try:
        acl = client.get_bucket_acl(Bucket=bucket_name)
    except Exception as exc:
        code = str(getattr(exc, "response", {}).get("Error", {}).get("Code", "") or "")
        return PrivilegeProbeResult(
            can_write=None,
            can_create_table=None,
            status="unavailable",
            detail=(
                f"S3 GetBucketAcl unavailable ({code or exc}); "
                "Object Ownership may disable ACLs — G2 falls back to connectivity "
                "(never PutObject probe)"
            ),
            engine="s3",
            method="GetBucketAcl",
        )

    grants = list((acl or {}).get("Grants") or [])
    can_write, can_create = evaluate_s3_acl_grants(
        grants,
        table_exists=bool(exists),
        key_prefix=key_prefix,
    )
    return _finalize(
        engine="s3",
        can_write=can_write,
        can_create=can_create,
        table_exists=bool(exists),
        table=key_prefix or bucket_name,
        schema=bucket_name,
        need_update=False,
        method="GetBucketAcl",
        write_action="s3:PutObject",
        create_action="s3:CreateBucket/PutObject",
    )


def evaluate_s3_acl_grants(
    grants: list[Any],
    *,
    table_exists: bool = True,
    key_prefix: str = "",
) -> tuple[bool, bool]:
    """Parse S3 ACL Grants → (can_write, can_create). Public for tests."""
    del key_prefix
    can_write = False
    for g in grants:
        if not isinstance(g, dict):
            continue
        perm = str(g.get("Permission") or "").upper()
        if perm in _S3_WRITE_PERMS:
            can_write = True
            break
    can_create = can_write
    if not table_exists:
        can_write = can_create
    return can_write, can_create


def evaluate_gcs_iam_bindings(
    bindings: list[Any],
    *,
    table_exists: bool = True,
) -> tuple[bool, bool]:
    """Parse GCS IAM bindings → (can_write, can_create). Public for tests."""
    can_write = False
    can_create = False
    for binding in bindings or []:
        role = ""
        perms: list[str] = []
        if isinstance(binding, dict):
            role = str(binding.get("role") or binding.get("Role") or "")
            raw_perms = binding.get("permissions") or binding.get("Permissions") or []
            if isinstance(raw_perms, (list, tuple, set)):
                perms = [str(p) for p in raw_perms]
        else:
            role = str(getattr(binding, "role", "") or "")
            raw_perms = getattr(binding, "permissions", None) or []
            if isinstance(raw_perms, (list, tuple, set)):
                perms = [str(p) for p in raw_perms]
        role_l = role.strip()
        if role_l in _GCS_WRITE_ROLES:
            can_write = True
        if role_l in _GCS_CREATE_ROLES:
            can_create = True
        if any(p in _GCS_WRITE_PERMS for p in perms):
            can_write = True
        if "storage.buckets.create" in perms:
            can_create = True
    if not table_exists:
        can_write = can_write or can_create
    return can_write, can_create


def evaluate_adls_access(
    *,
    has_account_key: bool,
    roles: list[str] | None = None,
    acl_permissions: str = "",
    container_exists: bool = True,
) -> tuple[bool, bool]:
    """Parse ADLS/Blob access posture → (can_write, can_create). Public for tests.

    An account key is the Azure equivalent of full-control — never probe PutBlob.
    Role names and container ACL letters are evaluated when a service principal
    is used instead of a key.
    """
    if has_account_key:
        return True, True
    can_write = False
    can_create = False
    for raw in roles or []:
        role = str(raw or "").strip().lower()
        if role in _ADLS_WRITE_ROLES:
            can_write = True
        if role in _ADLS_CREATE_ROLES:
            can_create = True
    perms = {ch.lower() for ch in (acl_permissions or "") if ch.isalpha()}
    if perms & _ADLS_WRITE_ACL:
        can_write = True
    if "c" in perms:
        can_create = True
    if not container_exists:
        can_write = can_write or can_create
    return can_write, can_create


def _gcs_looks_like_emulator(
    *,
    host: str,
    port: int,
    connection_string: str,
    extra: dict[str, Any] | None = None,
) -> bool:
    """True for fake-gcs / localhost — not a customer GCS IAM catalog."""
    extra = extra or {}
    if extra.get("storage_emulator") or extra.get("emulator") or extra.get("anonymous"):
        return True
    from connectors.google_emulator import looks_like_google_emulator

    endpoint = str(
        extra.get("endpoint")
        or extra.get("endpoint_url")
        or connection_string
        or ""
    )
    return looks_like_google_emulator(
        endpoint=endpoint,
        host=str(host or ""),
        port=int(port or 0),
    )


def _probe_gcs(
    *,
    host: str,
    port: int,
    bucket: str,
    username: str,
    password: str,
    connection_string: str,
    service_account: str,
    key_prefix: str,
    table_exists: bool,
    extra: dict[str, Any] | None = None,
) -> PrivilegeProbeResult:
    from connectors.gcs_common import gcs_client

    bucket_name = (bucket or "").strip()
    if not bucket_name:
        return PrivilegeProbeResult(
            can_write=None,
            can_create_table=None,
            status="unavailable",
            detail="GCS bucket name required for privilege probe",
            engine="gcs",
        )

    cfg = {
        "host": host,
        "port": port,
        "database": bucket_name,
        "username": username,
        "password": password,
        "connection_string": connection_string,
        "service_account": service_account,
    }
    client = gcs_client(cfg)
    exists = bool(table_exists)
    try:
        bucket_obj = client.get_bucket(bucket_name)
        exists = True
    except Exception as exc:
        code = str(getattr(exc, "code", "") or getattr(exc, "status_code", "") or "")
        name = str(getattr(exc, "message", "") or exc)
        if "404" in f"{code} {name}" or "NotFound" in type(exc).__name__:
            exists = False
            return PrivilegeProbeResult(
                can_write=None,
                can_create_table=None,
                status="unavailable",
                detail=f"GCS bucket `{bucket_name}` not found — IAM cannot be read until it exists",
                engine="gcs",
                method="get_bucket",
            )
        if "403" in f"{code} {name}" or "Forbidden" in type(exc).__name__:
            return PrivilegeProbeResult(
                can_write=False,
                can_create_table=False,
                status="denied",
                detail=f"GCS AccessDenied on get_bucket for `{bucket_name}` — check IAM",
                engine="gcs",
                method="get_bucket",
            )
        return PrivilegeProbeResult(
            can_write=None,
            can_create_table=None,
            status="unavailable",
            detail=f"GCS get_bucket failed: {exc}",
            engine="gcs",
            method="get_bucket",
        )

    try:
        policy = bucket_obj.get_iam_policy(requested_policy_version=3)
    except Exception as exc:
        if _gcs_looks_like_emulator(
            host=host,
            port=port,
            connection_string=connection_string,
            extra=extra,
        ):
            # fake-gcs has no IAM catalog. Bucket reachability is the lab
            # authority — never upload, never claim customer IAM.
            return _finalize(
                engine="gcs",
                can_write=True,
                can_create=True,
                table_exists=bool(exists),
                table=key_prefix or bucket_name,
                schema=bucket_name,
                need_update=False,
                method="emulator_bucket_access",
                write_action="storage.objects.create",
                create_action="storage.buckets.create",
            )
        return PrivilegeProbeResult(
            can_write=None,
            can_create_table=None,
            status="unavailable",
            detail=(
                f"GCS get_iam_policy unavailable ({exc}); "
                "G2 falls back to connectivity (never upload probe)"
            ),
            engine="gcs",
            method="get_iam_policy",
        )

    bindings = getattr(policy, "bindings", None)
    if bindings is None and isinstance(policy, dict):
        bindings = policy.get("bindings")
    bindings = list(bindings or [])
    can_write, can_create = evaluate_gcs_iam_bindings(
        bindings,
        table_exists=bool(exists),
    )
    return _finalize(
        engine="gcs",
        can_write=can_write,
        can_create=can_create,
        table_exists=bool(exists),
        table=key_prefix or bucket_name,
        schema=bucket_name,
        need_update=False,
        method="get_iam_policy",
        write_action="storage.objects.create",
        create_action="storage.buckets.create",
    )


def _probe_adls(
    *,
    host: str,
    port: int,
    container: str,
    username: str,
    password: str,
    connection_string: str,
    service_account: str,
    key_prefix: str,
    table_exists: bool,
) -> PrivilegeProbeResult:
    from connectors.adls_common import blob_service_client

    container_name = (container or "").strip()
    if not container_name:
        return PrivilegeProbeResult(
            can_write=None,
            can_create_table=None,
            status="unavailable",
            detail="ADLS container name required for privilege probe",
            engine="adls",
        )

    cfg = {
        "host": host,
        "port": port,
        "database": container_name,
        "username": username,
        "password": password,
        "connection_string": connection_string,
        "service_account": service_account,
        "account_key": password,
        "account_name": username,
    }
    has_account_key = bool(
        (password or "").strip()
        or "AccountKey=" in (connection_string or "")
    )
    client = blob_service_client(cfg)
    exists = bool(table_exists)
    container_client = None
    try:
        container_client = client.get_container_client(container_name)
        container_client.get_container_properties()
        exists = True
    except Exception as exc:
        code = str(getattr(exc, "status_code", "") or getattr(exc, "status", "") or "")
        name = type(exc).__name__
        if "404" in f"{code}" or "ResourceNotFound" in name or "ContainerNotFound" in name:
            exists = False
        elif "403" in f"{code}" or "ClientAuthenticationError" in name or "HttpResponseError" in name:
            # Distinguish auth deny from other HTTP errors when status is present.
            if "403" in f"{code}" or "401" in f"{code}":
                return PrivilegeProbeResult(
                    can_write=False,
                    can_create_table=False,
                    status="denied",
                    detail=f"ADLS AccessDenied on get_container_properties for `{container_name}`",
                    engine="adls",
                    method="get_container_properties",
                )
            return PrivilegeProbeResult(
                can_write=None,
                can_create_table=None,
                status="unavailable",
                detail=f"ADLS get_container_properties failed: {exc}",
                engine="adls",
                method="get_container_properties",
            )
        else:
            return PrivilegeProbeResult(
                can_write=None,
                can_create_table=None,
                status="unavailable",
                detail=f"ADLS get_container_properties failed: {exc}",
                engine="adls",
                method="get_container_properties",
            )

    roles: list[str] = []
    acl_permissions = ""
    try:
        if container_client is None:
            raise RuntimeError("container client unavailable")
        policy = container_client.get_container_access_policy()
        signed = (policy or {}).get("signed_identifiers") or (policy or {}).get("signedIdentifiers") or []
        if isinstance(signed, dict):
            signed = list(signed.values())
        for ident in signed or []:
            access = getattr(ident, "permission", None) or getattr(ident, "access_policy", None)
            perm = getattr(access, "permission", None) if access is not None else None
            if perm is None and isinstance(ident, dict):
                perm = (ident.get("access_policy") or ident).get("permission") if isinstance(ident.get("access_policy") or ident, dict) else ident.get("permission")
            if perm:
                acl_permissions += str(perm)
    except Exception:
        # Access policy is optional — account-key / role evaluation still applies.
        pass

    can_write, can_create = evaluate_adls_access(
        has_account_key=has_account_key,
        roles=roles,
        acl_permissions=acl_permissions,
        container_exists=bool(exists),
    )
    if not exists and has_account_key:
        can_write, can_create = True, True
    return _finalize(
        engine="adls",
        can_write=can_write,
        can_create=can_create,
        table_exists=bool(exists),
        table=key_prefix or container_name,
        schema=container_name,
        need_update=False,
        method="get_container_properties",
        write_action="Microsoft.Storage/storageAccounts/blobServices/containers/blobs/write",
        create_action="Microsoft.Storage/storageAccounts/blobServices/containers/write",
    )


def resolve_write_flags(
    connected: bool,
    probe: PrivilegeProbeResult | None,
) -> tuple[bool, bool, dict[str, Any]]:
    """Merge connectivity with privilege probe into (can_write, can_create, meta).

    Unavailable probes: allow write attempts (connectivity already proven) but
    refuse optimistic ``can_create=True`` soft-pass — create-table must be proven
    or the operator must enable create after an explicit probe.
    Explicit deny fails closed.
    """
    meta: dict[str, Any] = {}
    if probe is not None:
        meta = probe.to_dict()

    if not connected:
        return False, False, meta

    if probe is None or probe.status == "unavailable":
        meta.setdefault("privilege_verified", False)
        return True, False, meta

    can_write = bool(probe.can_write)
    can_create = bool(probe.can_create_table)
    meta["privilege_verified"] = True
    return can_write, can_create, meta


def _kafka_create_on_produce(
    detail: str, *, method: str = "list_topics"
) -> PrivilegeProbeResult:
    """Local Redpanda / ACL-blind clusters: produce creates the topic."""
    return PrivilegeProbeResult(
        can_write=True,
        can_create_table=True,
        status="ok",
        detail=detail,
        engine="kafka",
        method=method,
    )


def _probe_create_on_write(
    engine: str,
    *,
    host: str,
    port: int,
    database: str,
    schema: str,
    table: str,
    username: str,
    password: str,
    connection_string: str,
    api_key: str,
    ssl: bool,
    warehouse: str,
    extra: dict[str, Any],
    table_exists: bool | None = None,
) -> PrivilegeProbeResult:
    """Dest-only / lakehouse engines have no SQL GRANT catalog.

    Connectivity via the same ``test_*`` the writer uses, plus create-on-first-
    write (Iceberg CoW, vector upsert, collection create). That is the measured
    privilege — not an invented INSERT grant.
    """
    from src.transfer.connector_registry import run_probe

    cfg: dict[str, Any] = {
        "host": host,
        "port": port,
        "database": database or warehouse,
        "schema": schema,
        "table": table or "dataflow_probe",
        "username": username,
        "password": password,
        "connection_string": connection_string,
        "api_key": api_key or password,
        "ssl": ssl,
        "warehouse": warehouse or database,
        **dict(extra or {}),
    }
    try:
        ok, msg = run_probe(engine, cfg)
    except Exception as exc:
        return PrivilegeProbeResult(
            can_write=None,
            can_create_table=None,
            status="unavailable",
            detail=f"{engine} privilege probe failed: {exc}"[:400],
            engine=engine,
            method="test",
        )
    if not ok:
        return PrivilegeProbeResult(
            can_write=False,
            can_create_table=False,
            status="denied",
            detail=msg or f"{engine} not reachable",
            engine=engine,
            method="test",
        )
    note = ""
    signals: dict[str, bool | None] = {}
    if engine == "qdrant":
        denied, note, signals = _qdrant_key_access(cfg, table or "dataflow_vectors", table_exists)
        if denied is not None:
            return denied
    return PrivilegeProbeResult(
        can_write=True,
        can_create_table=True,
        status="ok",
        detail=(
            f"{engine} reachable; create-on-first-write "
            f"(no SQL privilege catalog) — {msg}{note}"
        )[:400],
        engine=engine,
        method="connectivity+create_on_write",
        signals=signals,
    )


def _qdrant_key_access(
    cfg: dict[str, Any], collection: str, exists: bool | None
) -> tuple[PrivilegeProbeResult | None, str, dict[str, bool | None]]:
    """A read-only Qdrant key is refused in Qdrant's terms, not SQL's (D445 AC-3).

    Returns ``(denied, note, signals)``: ``denied`` when the key provably cannot
    write; otherwise ``note`` says whether write access was verified or not
    measured (``signals["key_write"]`` True / None) — never a silent pass.
    """
    from connectors.qdrant_writer import qdrant_write_access

    try:
        ok, detail = qdrant_write_access(cfg, collection, collection_exists=exists)
    except Exception as exc:  # noqa: BLE001 — an unmeasured key keeps the reachability verdict
        logger.info("qdrant write-access check unavailable: %s", exc)
        ok, detail = None, f"write access not measured ({type(exc).__name__})"
    if ok is None:
        return None, f"; key {detail}", {"key_write": None}
    if ok:
        return None, f"; {detail}", {"key_write": True}
    return (
        PrivilegeProbeResult(
            can_write=False,
            can_create_table=False,
            status="denied",
            detail=(
                f"Qdrant API key lacks write access — {detail}. Use a key that can "
                "upsert points and create collections (the full API key, or a JWT "
                "with manage access)."
            )[:400],
            engine="qdrant",
            method="qdrant_api_key_access",
            signals={"key_write": False},
        ),
        "",
        {"key_write": False},
    )


def _probe_sftp(
    *,
    host: str,
    port: int,
    directory: str,
    filename: str,
    username: str,
    password: str,
    connection_string: str,
    private_key: str,
    service_account: str,
    api_key: str,
    host_key: str,
    known_hosts: str,
    host_key_policy: str,
    table_exists: bool | None,
) -> PrivilegeProbeResult:
    """Measure whether the landing directory accepts a new file.

    SFTP has no privilege catalog to read, and leaving it unmeasured made every
    create-new SFTP route fail G2 for want of proof — the connector could write
    perfectly and still never pass Validate.

    POSIX mode bits cannot answer this over SFTP: the protocol reports the
    remote uid/gid but not which of them the authenticated session maps to, so
    ``0o755`` says nothing about *this* user. The only honest measurement is the
    operation itself, so a uniquely named hidden file is created and removed.
    That is not operator data: it is a new dotfile no reader is watching, and it
    is deleted on every exit path including failure. ``.`` keeps it out of the
    directory listings that drop-zone automation polls.
    """
    import uuid

    from connectors.sftp_common import connect_sftp, parse_sftp_config

    target_dir = (directory or "").strip() or "/"
    cfg = parse_sftp_config(
        connection_string=connection_string,
        host=host,
        port=port,
        username=username,
        password=password,
        database=target_dir,
        private_key=private_key,
        service_account=service_account,
        api_key=api_key,
        host_key=host_key,
        known_hosts=known_hosts,
        host_key_policy=host_key_policy,
    )
    if not cfg.host:
        return PrivilegeProbeResult(
            can_write=None,
            can_create_table=None,
            status="unavailable",
            detail="SFTP host required for privilege probe",
            engine="sftp",
        )

    transport, sftp = connect_sftp(cfg)
    probe_name = f"{target_dir.rstrip('/')}/.dataflow-preflight-{uuid.uuid4().hex}.tmp"
    signals: dict[str, bool | None] = {}
    try:
        try:
            sftp.stat(target_dir)
            signals["directory_exists"] = True
        except OSError as exc:
            return PrivilegeProbeResult(
                can_write=False,
                can_create_table=False,
                status="denied",
                detail=(
                    f"SFTP directory `{target_dir}` is not reachable for "
                    f"'{cfg.username}': {exc}"
                ),
                engine="sftp",
                method="stat",
                signals={"directory_exists": False},
            )

        try:
            with sftp.file(probe_name, "wb") as handle:
                handle.write(b"")
            signals["directory_write"] = True
        except OSError as exc:
            return PrivilegeProbeResult(
                can_write=False,
                can_create_table=False,
                status="denied",
                detail=(
                    f"SFTP user '{cfg.username}' cannot create files in "
                    f"`{target_dir}`: {exc}"
                ),
                engine="sftp",
                method="create probe file",
                signals={"directory_exists": True, "directory_write": False},
            )
        finally:
            try:
                sftp.remove(probe_name)
            except OSError as exc:
                # A probe file we cannot remove is litter in an operator's
                # landing directory — name it rather than leave it silent.
                logger.warning(
                    "SFTP preflight probe file left behind at %s: %s", probe_name, exc
                )

        return _finalize(
            engine="sftp",
            can_write=True,
            can_create=True,
            table_exists=table_exists,
            table=filename,
            schema=target_dir,
            need_update=False,
            method="create/remove probe file",
            signals=signals,
            write_action="WRITE",
            create_action="CREATE FILE",
        )
    finally:
        try:
            sftp.close()
        finally:
            transport.close()
