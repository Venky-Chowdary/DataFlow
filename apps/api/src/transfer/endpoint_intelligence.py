"""Understand source and destination endpoints — probe, list objects, plan DDL."""

from __future__ import annotations

from services.brand import bigquery_dataset_of
from services.connector_auth import resolve_api_key
import logging
from typing import Any

logger = logging.getLogger(__name__)

from connectors.mongodb_common import _mongo_client
from services.schema_introspect import split_object_namespace
from services.value_serializer import cell_to_string

from .adapters import (
    _introspect_table_schema_rich,
    mongodb_connection_string,
    parse_file_content,
    resolve_connector_config,
)
from .connector_capabilities import CATALOG_ID_ALIASES, get_capabilities, resolve_driver_type
from .engine_family import family_or_kind
from .models import EndpointConfig
from .type_mapper import ddl_type
from services.procedure_source import is_callable_source
from services.connector_telemetry import connector_operation, driver_family


def _list_sqlalchemy_tables(
    endpoint: EndpointConfig, fmt: str
) -> tuple[bool, list[str], str, dict[str, str]]:
    """``(ok, names, error, kinds)`` for engines that list through introspect_schema.

    ``kinds`` maps name -> ``table`` / ``view`` where the engine reports it (M18).

    A failed catalog read is not an empty inventory. Callers must not report
    "connected, no tables" when the connection itself failed.
    """
    from connectors.generic_sql import connection_options
    from services.dialect_profiles import normalize_schema
    from services.schema_introspect import introspect_schema

    try:
        cfg = resolve_connector_config(endpoint)
        db_type = resolve_driver_type(cfg.get("type") or fmt or "")
        info = introspect_schema(
            db_type,
            host=str(cfg.get("host") or ""),
            port=int(cfg.get("port") or 0),
            database=str(cfg.get("database") or ""),
            username=str(cfg.get("username") or ""),
            password=str(cfg.get("password") or ""),
            schema=normalize_schema(
                db_type, cfg.get("schema"), username=cfg.get("username")
            )
            or "",
            connection_string=str(cfg.get("connection_string") or ""),
            ssl=bool(cfg.get("ssl")),
            # ``db_type`` is the shared SQLAlchemy driver (duckdb, clickhouse
            # and trino all resolve to generic_sql); the catalog type is what
            # tells the engine builder a DuckDB ``host`` is a label, not a
            # dial target (D4).
            catalog_type=str(cfg.get("type") or fmt or ""),
            table="",
            # TLS trust / service name / driver keywords the writer dials with.
            **connection_options(cfg),
        )
    except (OSError, RuntimeError, ValueError, TypeError) as exc:
        logger.warning(
            "SQL object list failed for %s (%s)", fmt, type(exc).__name__
        )
        from .connector_registry import humanize_connection_error

        return False, [], humanize_connection_error(fmt, exc), {}
    if not isinstance(info, dict) or not info.get("ok"):
        from .connector_registry import humanize_connection_error

        return False, [], humanize_connection_error(fmt, str((info or {}).get("error") or "object list failed"), phase="introspect"), {}
    names: list[str] = []
    seen: set[str] = set()
    for raw in info.get("tables") or []:
        name = str(raw or "").strip()
        if not name or name in seen:
            continue
        seen.add(name)
        names.append(name)
    return True, names, "", dict(info.get("table_types") or {})


def _dest_table_schema_only(endpoint: EndpointConfig) -> bool:
    """Dest Map already has a table name — skip SHOW TABLES / second warehouse login."""
    purpose = str((endpoint.extra or {}).get("introspect_purpose") or "").lower()
    return purpose == "destination" and bool(
        str(endpoint.table or endpoint.collection or "").strip()
    )


def _joined_object_key(endpoint: Any, cfg: dict[str, Any], raw: str) -> str:
    """Same key the object-store writer will put, including the schema prefix."""
    from connectors.object_store_common import normalize_object_base_key

    key = str(raw or "").strip()
    if not key:
        return ""
    from .object_path import source_pattern_sample_key

    picked = source_pattern_sample_key(endpoint, cfg, key, _s3_family_format)
    if picked:
        return picked
    schema = str(cfg.get("schema") or getattr(endpoint, "schema", "") or "")
    return normalize_object_base_key(key, schema, str(cfg.get("file_format") or ""))


def _is_absent_object_error(message: str) -> bool:
    """True only when the catalog said the *table* is missing — not a login failure."""
    low = (message or "").lower()
    if any(
        tok in low
        for tok in (
            "account does not exist",
            "user does not exist",
            "role does not exist",
            "warehouse does not exist",
            "database does not exist",
            "incorrect username",
            "250001",
            "290404",
            "390195",
            "authentication",
            "password",
            "private key",
            "jwt",
        )
    ):
        return False
    return any(
        tok in low
        for tok in (
            "does not exist",
            "not found",
            "no such table",
            "unknown table",
            "002043",
            "no columns for table",
            "nosuchkey",
            "404",
            "blobnotfound",
            "resourcenotfound",
        )
    )


#: Scratch objects this product creates for its own mirror/SCD2 bookkeeping.
#: They are not the operator's data: showing them wastes the object picker and,
#: because the listing is bounded, can push a real table out of the page.
_INTERNAL_OBJECT_PREFIXES = ("_df_mirrorkeys_", "_dataflow_stg_", "_df_dlq_")


def _object_name_filter(endpoint: EndpointConfig) -> str:
    """The browser's "name contains" search, when it sent one (UX-9)."""
    return str((endpoint.extra or {}).get("object_name_filter") or "").strip()[:200]


def _operator_visible_objects(names, type_label: str, type_map: dict | None = None) -> list[dict]:
    """Listing entries for objects the operator owns, in probe order.

    ``type_map`` (probe ``table_types``) overrides ``type_label`` per name —
    the PG listing now reports views as views (M18).
    """
    out: list[dict] = []
    for raw in names or []:
        name = str(raw)
        if not name or name.startswith("("):
            continue
        # Case-insensitive: Snowflake stores these spools UPPER-cased.
        if name.lower().startswith(_INTERNAL_OBJECT_PREFIXES):
            continue
        out.append({"name": name, "type": (type_map or {}).get(name) or type_label})
    return out


def _attach_create_on_write_dest(
    out: dict, endpoint: EndpointConfig, cfg: dict, fmt: str
) -> dict:
    """Measure dest-only engines: reachable, object missing ⇒ create-new."""
    from .connector_registry import run_probe

    ok, msg = run_probe(fmt, cfg)
    out["connected"] = bool(ok)
    out["message"] = msg
    if not ok:
        return out
    name = endpoint.table or endpoint.collection or ""
    exists = False
    listed = _specialty_object_list(fmt, cfg)
    if listed is not None:
        connected, names, kind, list_message = listed
        out["objects"] = [{"name": item, "type": kind} for item in names]
        if not connected:
            # A failed list is not an empty cluster and not create-new.
            out["connected"] = False
            out["message"] = list_message
            out["table_exists"] = None
            return out
        if name:
            folded = {item.lower() for item in names}
            exists = name in names or name.lower() in folded
        out["message"] = list_message
    if fmt in {"iceberg", "apache_iceberg"} and name:
        try:
            from connectors.iceberg_writer import _resolve_iceberg_table_dir

            table_dir = _resolve_iceberg_table_dir(
                cfg, name, endpoint.schema or cfg.get("schema")
            )
            meta = table_dir / "metadata"
            exists = meta.is_dir() and any(meta.glob("v*.metadata.json"))
        except Exception:
            exists = False
    out["table_exists"] = bool(exists)
    if exists and name and fmt == "weaviate":
        try:
            from connectors.weaviate_writer import weaviate_destination_schema

            out["schema"] = weaviate_destination_schema(cfg, name)
            out["columns"] = list(out["schema"])
        except Exception as exc:  # noqa: BLE001 - unread stays unread (the plan says so)
            logger.debug("Weaviate class schema not read for %s: %s", name, exc)
    if not exists and name:
        out["auto_create"] = list(out.get("auto_create") or []) + [
            f"Create `{name}` on first write"
        ]
        out["message"] = (
            f"{msg} — `{name}` will be created on first write"
            if msg
            else f"`{name}` will be created on first write"
        )
    return out


def _attach_dest_table_schema(out: dict, endpoint: EndpointConfig) -> dict:
    """One metadata session for dest+table. Connect failure is not create-new."""
    _attach_db_sample(out, endpoint)
    exists = out.get("table_exists")
    if out.get("columns") or exists in (True, False):
        out["connected"] = True
    else:
        out["connected"] = False
        if not out.get("message"):
            out["message"] = "Destination schema probe failed"
    return out


def _specialty_object_list(
    fmt: str, cfg: dict
) -> tuple[bool, list[str], str, str] | None:
    """Object names for engines that are not SQL catalogs.

    ``None`` means this helper does not own ``fmt``. A successful call with
    an empty name list is an empty cluster. Connection and import errors
    are a failed list, not a silent empty one.
    """
    kind = (fmt or "").strip().lower()
    try:
        if kind == "kafka":
            from connectors.kafka_reader import list_topics

            names = list_topics(cfg)
            return True, names, "topic", f"Kafka connected — {len(names)} topic(s)"
        if kind == "neo4j":
            from connectors.neo4j import list_labels

            names = list_labels(
                host=str(cfg.get("host") or ""),
                port=int(cfg.get("port") or 7474),
                database=str(cfg.get("database") or "neo4j"),
                username=str(cfg.get("username") or ""),
                password=str(cfg.get("password") or ""),
                ssl=bool(cfg.get("ssl")),
            )
            return True, names, "label", f"Neo4j connected — {len(names)} label(s)"
        if kind == "qdrant":
            from connectors.qdrant_writer import list_collections

            names = list_collections(
                host=str(cfg.get("host") or ""),
                port=int(cfg.get("port") or 6333),
                api_key=resolve_api_key(cfg),
                ssl=bool(cfg.get("ssl")),
            )
            return (
                True,
                names,
                "collection",
                f"Qdrant connected — {len(names)} collection(s)",
            )
        if kind == "pinecone":
            from connectors.pinecone_writer import list_namespaces

            names = list_namespaces(cfg)
            return True, names, "namespace", f"Pinecone connected — {len(names)} namespace(s)"
        if kind == "weaviate":
            from connectors.weaviate_writer import list_classes

            names = list_classes(
                host=str(cfg.get("host") or ""),
                port=int(cfg.get("port") or 8080),
                api_key=resolve_api_key(cfg),
                ssl=bool(cfg.get("ssl")),
                connection_string=str(cfg.get("connection_string") or ""),
            )
            return True, names, "class", f"Weaviate connected — {len(names)} class(es)"
    except Exception as exc:
        label = {
            "kafka": "Kafka topic",
            "neo4j": "Neo4j label",
            "qdrant": "Qdrant collection",
            "weaviate": "Weaviate class",
            "pinecone": "Pinecone namespace",
        }.get(kind, kind)
        return False, [], "object", f"{label} list failed: {exc}"
    return None


def _s3_family_format(fmt: str) -> str:
    """The format this module dispatches on, resolved once.

    MinIO, Wasabi, B2, Spaces, and R2 list through the S3 probe. A duplex SQL
    tile (``alloydb``, ``amazon_rds_mysql``, ``pgvector``, ``sql_server``) is
    its engine family, from the resolver execution uses.
    """
    key = (fmt or "").lower().strip()
    if key == "s3" or CATALOG_ID_ALIASES.get(key) == "s3":
        return "s3"
    return family_or_kind(key)


def _introspect_endpoint_guarded(
    endpoint: EndpointConfig, sample_content: bytes | None, filename: str
) -> dict:
    from services.egress_guard import EgressRefused, connector_dial_scope

    if endpoint.kind == "file" and sample_content:
        return _introspect_endpoint_impl(endpoint, sample_content, filename)
    from services.local_file_policy import sqlite_hosted_refusal

    # A SQLite connector saved before Cloud refused SQLite still listed "0
    # tables": the list and sample opened a server path. One refusal, before
    # any path is resolved (D276).
    hosted = sqlite_hosted_refusal(
        str(endpoint.format or endpoint.kind or ""), str(endpoint.connection_string or "")
    )
    if hosted:
        return {"connected": False, "error": hosted, "message": hosted, "objects": [], "columns": []}
    scope_cfg = {
        "host": str(endpoint.host or ""),
        "connection_string": str(endpoint.connection_string or ""),
        "endpoint_url": str(
            endpoint.endpoint_url or (endpoint.extra or {}).get("endpoint_url") or ""
        ),
        "type": str(endpoint.format or endpoint.kind or ""),
        "workspace_id": str((endpoint.extra or {}).get("workspace_id") or ""),
    }
    try:
        with connector_dial_scope(scope_cfg, point="introspect"):
            return _introspect_endpoint_impl(endpoint, sample_content, filename)
    except EgressRefused as exc:
        return {
            "connected": False,
            "error": str(exc),
            "objects": [],
            "columns": [],
        }


def introspect_endpoint(
    endpoint: EndpointConfig,
    sample_content: bytes | None = None,
    filename: str = "",
) -> dict:
    raw_role = str((endpoint.extra or {}).get("introspect_purpose") or "")
    role = raw_role if raw_role in {"source", "destination"} else ""
    # Validate describes the table as it is now (D165); see reflection_cache.
    from services.reflection_cache import invalidate_named_tables

    invalidate_named_tables(endpoint.table, endpoint.collection)
    with connector_operation(
        "introspect",
        driver_family=driver_family(endpoint.format or endpoint.kind),
        role=role,
        surface="introspect",
        connector_id=endpoint.connector_id,
    ) as op:
        out = _introspect_endpoint_guarded(endpoint, sample_content, filename)
        _hide_internal_objects(out)
        _classify_failure_message(out, str(endpoint.format or endpoint.kind or ""))
        if role == "source" and out.get("connected") and out.get("table_exists") is False:
            # The page titles a missing source object by this code, not by its text.
            out.setdefault("error_code", "object.table_not_found")
        if out.get("connected"):
            op.succeeded(
                object_count=len(out.get("objects") or []),
                column_count=len(out.get("columns") or []),
            )
        elif endpoint.kind == "file" and not sample_content:
            op.skipped(category="no_input")
        else:
            op.failed(category="not_connected")
        return out


def _classify_failure_message(out: dict, fmt: str) -> None:
    """A failed introspect speaks the shared taxonomy, never raw driver text (ERR-10).

    Studio, the Query schema browser and Pilot show ``message``/``error`` as-is,
    so a driver reply is classified here once. Datawrap's own wording (an
    ``OperatorCopy`` or text the taxonomy does not recognise) is left alone.
    """
    if not isinstance(out, dict):
        return
    from services.error_taxonomy import (
        PRODUCT_COPY_CODES,
        OperatorCopy,
        classify,
        scrub_catalog_cause,
    )

    # These two ride next to the schema and used to skip the sanitiser, so a
    # catalog failure showed the server's host, address, login or connection
    # string in Studio and in the schedule refusal. The class and the code stay.
    for key in ("primary_key_error", "probe_error"):
        text = out.get(key)
        if isinstance(text, str) and text.strip():
            out[key] = scrub_catalog_cause(text)

    from .connector_registry import _DRIVER_DUMP, humanize_connection_error

    for key in ("message", "error"):
        text = out.get(key)
        if not isinstance(text, str) or not text or isinstance(text, OperatorCopy):
            continue
        if out.get("connected") and key == "message" and not _DRIVER_DUMP.search(text):
            continue
        classified = classify(text, side="connection", phase="introspect", engine=fmt, fallback=False)
        if classified is not None and classified.code in PRODUCT_COPY_CODES:
            out.setdefault("error_code", classified.code)
            continue
        if classified is not None:
            out[key] = OperatorCopy(classified.text)
            out.setdefault("error_code", classified.code)
            if not out.get("connected"):
                from services.error_taxonomy import new_reference

                out.setdefault("reference", new_reference())  # ERR-40
        elif _DRIVER_DUMP.search(text):
            out[key] = humanize_connection_error(fmt, text, side="connection", phase="introspect")


def _hide_internal_objects(out: dict) -> None:
    """Every listing this returns is operator-facing: drop the product's own objects.

    ``services.brand.ARTIFACTS`` is the inventory (CDC ``dataflow_signal``,
    staging spools, quarantine and backup tables, both brand spellings).
    """
    objects = out.get("objects") if isinstance(out, dict) else None
    if not isinstance(objects, list) or not objects:
        return
    from services.brand import is_internal_object_name

    out["objects"] = [
        o for o in objects
        if not (isinstance(o, dict) and is_internal_object_name(o.get("name")))
    ]


def _introspect_endpoint_impl(
    endpoint: EndpointConfig,
    sample_content: bytes | None = None,
    filename: str = "",
) -> dict:
    """
    Probe an endpoint: connection health, available tables/collections,
    column schema, and what will be auto-created on write.
    """
    fmt = _s3_family_format(endpoint.format or "")
    out: dict = {
        "kind": endpoint.kind,
        "format": endpoint.format,
        "connected": False,
        "objects": [],
        "columns": [],
        "schema": {},
        "row_estimate": 0,
        "auto_create": [],
        "message": "",
    }

    if endpoint.kind == "file":
        if not sample_content:
            out["message"] = "Upload a file to analyze source schema"
            return out
        _, columns, schema = parse_file_content(sample_content, filename or "upload.csv")
        out["connected"] = True
        out["columns"] = columns
        out["schema"] = schema
        out["message"] = f"File parsed — {len(columns)} columns"
        return out

    if endpoint.kind == "file_export":
        out["connected"] = True
        out["format"] = fmt or "json"
        out["message"] = f"Export destination — {out['format'].upper()} file will be generated"
        out["auto_create"].append(f"Write export.{out['format']} to exports folder")
        return out

    if endpoint.kind != "database":
        out["message"] = f"Unknown endpoint kind: {endpoint.kind}"
        return out

    cfg = resolve_connector_config(endpoint)
    # When a saved connector is used, its stored driver type is authoritative;
    # ignore an inline format string that may have been sent as a placeholder.
    resolved_fmt = cfg.get("type") or endpoint.format
    fmt = _s3_family_format(resolved_fmt or "")
    out["format"] = resolved_fmt

    # Dest-only / lakehouse: no information_schema. Connectivity + missing
    # object is create-on-first-write, not table_exists=None (that blocked G2
    # and overwrite DDL even when the writer could create the object).
    if fmt in {
        "iceberg",
        "apache_iceberg",
        "kafka",
        "pinecone",
        "milvus",
        "qdrant",
        "weaviate",
    }:
        return _attach_create_on_write_dest(out, endpoint, cfg, fmt)

    # Every PostgreSQL-family tile (pgvector, TimescaleDB, AlloyDB, RDS, Azure,
    # Cloud SQL, Aurora ...) is an ordinary PostgreSQL catalog reached through
    # the same connection config; ``fmt`` is already the family.
    if fmt == "postgresql":
        if _dest_table_schema_only(endpoint):
            return _attach_dest_table_schema(out, endpoint)
        from connectors.postgresql import test_postgresql

        probe = test_postgresql(
            host=cfg["host"],
            port=cfg["port"] or 5432,
            database=cfg["database"],
            username=cfg.get("username", ""),
            password=cfg.get("password", ""),
            schema=cfg.get("schema", "public"),
            connection_string=cfg.get("connection_string", ""),
            ssl=cfg.get("ssl", False),
            name_filter=_object_name_filter(endpoint),
        )
        out["connected"] = probe.ok
        out["objects"] = _operator_visible_objects(
            probe.tables, "table", getattr(probe, "table_types", None)
        )
        out["objects_truncated"] = bool(getattr(probe, "tables_truncated", False))
        out["objects_total"] = getattr(probe, "tables_total", None)
        out["message"] = probe.message if probe.ok else (probe.error or "Connection failed")
        if probe.ok and (endpoint.table or is_callable_source(endpoint)):
            if endpoint.table and not _mark_table_listed_if_present(out, endpoint.table):
                # Absence from a bounded page is a hint, not proof. The SQL path
                # below re-checks the specific table and is what Validate trusts;
                # create-on-write is CREATE IF NOT EXISTS, so guessing "new" here
                # is recoverable where refusing to answer would strand the run —
                # but only when the page was complete (M7).
                out["table_exists"] = None if out.get("objects_truncated") else False
            _attach_db_sample(out, endpoint)
        return out

    if fmt == "mongodb":
        try:
            from pymongo.errors import PyMongoError
        except ImportError:
            out["message"] = "pymongo is not installed"
            return out
        try:
            from .connector_registry import humanize_connection_error, run_probe

            ok, msg = run_probe(fmt, cfg)
            if not ok:
                out["message"] = msg
                return out
            # Carry the resolved auth_source into the endpoint so subsequent
            # sample reads use the same authentication database.
            endpoint.auth_source = cfg.get("auth_source", "") or endpoint.auth_source
            client = _mongo_client(mongodb_connection_string(cfg))
            db_name = endpoint.database or cfg["database"] or "test"
            db = client[db_name]
            # When the caller already supplied a collection/table, target it
            # directly instead of listing every collection. This avoids slow
            # namespace scans on large MongoDB deployments and makes the source
            # preview load in one round-trip.
            requested_coll = endpoint.collection or endpoint.table
            if requested_coll:
                out["connected"] = True
                # find_one on a missing collection does NOT fail — it returns None
                # and Mongo creates the collection on first write. Use the real
                # name list so Transfer Studio can create-new for typed names.
                try:
                    colls = db.list_collection_names()
                except PyMongoError as list_err:
                    from .connector_registry import humanize_connection_error

                    out["message"] = (
                        f"Could not list collections in `{db_name}`: "
                        f"{humanize_connection_error('mongodb', list_err)}"
                    )
                    return out
                out["objects"] = [{"name": c, "type": "collection"} for c in colls[:200]]
                listed = _object_name_match(colls, requested_coll)
                if not listed:
                    out["table_exists"] = False
                    out["columns"] = []
                    out["schema"] = {}
                    purpose = str((endpoint.extra or {}).get("introspect_purpose") or "").lower()
                    if purpose == "source":
                        out["message"] = (
                            f"Collection `{requested_coll}` was not found in `{db_name}`. "
                            f"Check the name."
                        )
                    else:
                        out["auto_create"] = list(out.get("auto_create") or []) + [
                            f"Create collection `{requested_coll}` on first write"
                        ]
                        out["message"] = (
                            f"Collection `{requested_coll}` not found in `{db_name}` — "
                            f"it will be created automatically on first write"
                        )
                    return out
                # Canonical name from the server list (case / alias match).
                endpoint.collection = listed
                out["objects"] = [{"name": listed, "type": "collection"}] + [
                    o for o in out["objects"] if o.get("name") != listed
                ]
                out["table_exists"] = True
                out["message"] = f"MongoDB connected — reading `{listed}` in `{db_name}`"
                _attach_db_sample(out, endpoint)
                if str((endpoint.extra or {}).get("introspect_purpose") or "").lower() == "destination":
                    # The Map picker lists nested fields (address.city) with
                    # their stored BSON types, not only top-level names.
                    from services.mongo_nested_fields import collection_field_types

                    out["field_paths"] = collection_field_types(db[listed])
            else:
                colls = db.list_collection_names()
                out["connected"] = True
                out["objects"] = [{"name": c, "type": "collection"} for c in colls[:50]]
                out["message"] = f"MongoDB connected — {len(colls)} collections in `{db_name}`"
        except PyMongoError as e:
            out["message"] = humanize_connection_error("mongodb", e)
        return out

    if fmt == "snowflake":
        if _dest_table_schema_only(endpoint):
            return _attach_dest_table_schema(out, endpoint)
        from connectors.snowflake import test_snowflake
        from services.connector_auth import snowflake_session_kwargs

        purpose = str((endpoint.extra or {}).get("introspect_purpose") or "").lower()
        probe = test_snowflake(
            host=cfg["host"],
            port=cfg["port"] or 443,
            database=cfg["database"],
            username=cfg.get("username", ""),
            password=cfg.get("password", ""),
            schema=cfg.get("schema", "PUBLIC"),
            connection_string=cfg.get("connection_string", ""),
            ssl=cfg.get("ssl", False),
            warehouse=cfg.get("warehouse", ""),
            list_tables=not (purpose == "destination" and bool(endpoint.table)),
            **snowflake_session_kwargs(cfg),
        )
        out["connected"] = probe.ok
        out["objects"] = _operator_visible_objects(
            probe.tables, "table", getattr(probe, "table_types", None)
        )
        out["message"] = probe.message if probe.ok else (probe.error or "Connection failed")
        if probe.ok and (endpoint.table or is_callable_source(endpoint)):
            if endpoint.table and not _mark_table_listed_if_present(out, endpoint.table):
                # Absence from a bounded page is a hint, not proof: a truncated
                # object list must say unknown, not "new table" (M7 — G15
                # labeled an existing table CREATE-NEW).
                out["table_exists"] = None if out.get("objects_truncated") else False
            _attach_db_sample(out, endpoint)
        return out

    if fmt == "mysql":
        if _dest_table_schema_only(endpoint):
            return _attach_dest_table_schema(out, endpoint)
        from connectors.mysql import test_mysql

        probe = test_mysql(
            host=cfg["host"],
            port=cfg["port"] or 3306,
            database=cfg["database"],
            username=cfg.get("username", ""),
            password=cfg.get("password", ""),
            schema=cfg.get("schema", ""),
            connection_string=cfg.get("connection_string", ""),
            ssl=cfg.get("ssl", False),
            name_filter=_object_name_filter(endpoint),
        )
        out["connected"] = probe.ok
        out["objects"] = _operator_visible_objects(
            probe.tables, "table", getattr(probe, "table_types", None)
        )
        out["objects_truncated"] = bool(getattr(probe, "tables_truncated", False))
        out["objects_total"] = getattr(probe, "tables_total", None)
        out["message"] = probe.message if probe.ok else (probe.error or "Connection failed")
        if probe.ok and (endpoint.table or is_callable_source(endpoint)):
            if endpoint.table and not _mark_table_listed_if_present(out, endpoint.table):
                # Absence from a bounded page is a hint, not proof: a truncated
                # object list must say unknown, not "new table" (M7 — G15
                # labeled an existing table CREATE-NEW).
                out["table_exists"] = None if out.get("objects_truncated") else False
            _attach_db_sample(out, endpoint)
        return out

    if fmt == "bigquery":
        if _dest_table_schema_only(endpoint):
            return _attach_dest_table_schema(out, endpoint)
        from connectors.bigquery import test_bigquery

        probe = test_bigquery(
            host=cfg["host"],
            port=cfg["port"] or 443,
            database=cfg["database"],
            username=cfg.get("username", ""),
            password=cfg.get("password", ""),
            schema=bigquery_dataset_of(cfg),
            connection_string=cfg.get("connection_string", ""),
            ssl=cfg.get("ssl", False),
            warehouse=cfg.get("warehouse", ""),
            service_account=cfg.get("service_account", ""),
        )
        out["connected"] = probe.ok
        out["objects"] = _operator_visible_objects(
            probe.tables, "table", getattr(probe, "table_types", None)
        )
        out["message"] = probe.message if probe.ok else (probe.error or "Connection failed")
        if probe.ok and (endpoint.table or is_callable_source(endpoint)):
            if endpoint.table and not _mark_table_listed_if_present(out, endpoint.table):
                # Absence from a bounded page is a hint, not proof: a truncated
                # object list must say unknown, not "new table" (M7 — G15
                # labeled an existing table CREATE-NEW).
                out["table_exists"] = None if out.get("objects_truncated") else False
            _attach_db_sample(out, endpoint)
        return out

    if fmt == "redshift":
        if _dest_table_schema_only(endpoint):
            return _attach_dest_table_schema(out, endpoint)
        from connectors.redshift import test_redshift

        probe = test_redshift(
            host=cfg["host"], port=cfg["port"] or 5439, database=cfg["database"],
            username=cfg.get("username", ""), password=cfg.get("password", ""),
            schema=cfg.get("schema", "public"), connection_string=cfg.get("connection_string", ""),
            ssl=cfg.get("ssl", False),
        )
        out["connected"] = probe.ok
        out["objects"] = _operator_visible_objects(
            probe.tables, "table", getattr(probe, "table_types", None)
        )
        out["message"] = probe.message if probe.ok else (probe.error or "Connection failed")
        if probe.ok and (endpoint.table or is_callable_source(endpoint)):
            if endpoint.table and not _mark_table_listed_if_present(out, endpoint.table):
                # Absence from a bounded page is a hint, not proof: a truncated
                # object list must say unknown, not "new table" (M7 — G15
                # labeled an existing table CREATE-NEW).
                out["table_exists"] = None if out.get("objects_truncated") else False
            _attach_db_sample(out, endpoint)
        return out

    if fmt == "s3":
        from connectors.s3 import test_s3

        probe = test_s3(
            host=cfg["host"], port=cfg["port"] or 443, database=cfg["database"],
            username=cfg.get("username", ""), password=cfg.get("password", ""),
            schema=cfg.get("schema", ""), connection_string=cfg.get("connection_string", ""),
            ssl=cfg.get("ssl", False),
            # The S3-compatible endpoint the read dials; dropped, Studio's
            # probe signed for AWS and said "Access denied" (QA demo 1030).
            endpoint_url=str(cfg.get("endpoint_url") or ""),
            path_style=bool(cfg.get("path_style")),
        )
        out["connected"] = probe.ok
        out["objects"] = [{"name": t, "type": "object"} for t in probe.tables]
        out["message"] = probe.message if probe.ok else (probe.error or "Connection failed")
        key = endpoint.table or endpoint.collection
        if key and probe.ok:
            from connectors.s3 import s3_object_exists

            exists = s3_object_exists(
                cfg,
                str(cfg.get("database") or ""),
                _joined_object_key(endpoint, cfg, str(key)),
            )
            if exists is not None:
                out["table_exists"] = exists
            _attach_db_sample(out, endpoint)
        return out

    if fmt == "gcs":
        from connectors.gcs import test_gcs

        probe = test_gcs(
            host=cfg["host"], port=cfg["port"] or 443, database=cfg["database"],
            username=cfg.get("username", ""), password=cfg.get("password", ""),
            schema=cfg.get("schema", ""), connection_string=cfg.get("connection_string", ""),
            ssl=cfg.get("ssl", False),
            service_account=cfg.get("service_account", ""),
        )
        out["connected"] = probe.ok
        out["objects"] = [{"name": t, "type": "object"} for t in probe.tables]
        out["message"] = probe.message if probe.ok else (probe.error or "Connection failed")
        key = endpoint.table or endpoint.collection
        if key and probe.ok:
            from connectors.gcs import gcs_blob_exists

            exists = gcs_blob_exists(
                cfg,
                str(cfg.get("database") or ""),
                _joined_object_key(endpoint, cfg, str(key)),
            )
            if exists is not None:
                out["table_exists"] = exists
            _attach_db_sample(out, endpoint)
        return out

    if fmt == "adls":
        from connectors.adls import test_adls

        probe = test_adls(
            host=cfg["host"], port=cfg["port"] or 443, database=cfg["database"],
            username=cfg.get("username", ""), password=cfg.get("password", ""),
            schema=cfg.get("schema", ""), connection_string=cfg.get("connection_string", ""),
            ssl=cfg.get("ssl", False),
            service_account=cfg.get("service_account", ""),
        )
        out["connected"] = probe.ok
        out["objects"] = [{"name": t, "type": "object"} for t in probe.tables]
        out["message"] = probe.message if probe.ok else (probe.error or "Connection failed")
        key = endpoint.table or endpoint.collection
        if key and probe.ok:
            _attach_db_sample(out, endpoint)
        return out

    if fmt == "sftp":
        from connectors.sftp_common import test_sftp
        from connectors.sftp_reader import list_files

        # Existence is answered below from the directory listing; the probe only
        # answers "can we reach the server". Conflating the two reported a
        # reachable server as disconnected whenever the path was absent.
        ok, message = test_sftp(**{**cfg, "require_object": False})
        out["connected"] = ok
        out["message"] = message
        if not ok:
            return out
        directory = str(cfg.get("database") or "") or "/"
        key = endpoint.table or endpoint.collection or ""
        try:
            names = list_files(cfg=cfg, directory=directory)
        except Exception as exc:
            # A directory we cannot list is unknown, never "the file is absent"
            # — that answer would flip Map into create-new over a live file and
            # overwrite it.
            out["objects"] = []
            out["sample_error"] = f"SFTP directory listing unavailable: {exc}"
            return out
        out["objects"] = [{"name": n, "type": "object"} for n in names[:200]]
        if key:
            # Existence is decided against the whole listing, not the 200 shown.
            out["table_exists"] = key in set(names)
            if out["table_exists"]:
                _attach_db_sample(out, endpoint)
        return out

    if fmt == "dynamodb":
        from connectors.dynamodb import test_dynamodb

        probe = test_dynamodb(
            host=cfg["host"], port=cfg["port"] or 443, database=cfg["database"],
            username=cfg.get("username", ""), password=cfg.get("password", ""),
            schema=cfg.get("schema", ""), connection_string=cfg.get("connection_string", ""),
            ssl=cfg.get("ssl", False),
            # The table is the object, not the database field (often the
            # region). Probing database-only refused every destination whose
            # table sat in ``table`` — existence unknown, every column a
            # "collapse" (D139). The sample branch already prefers it.
            table=endpoint.table or endpoint.collection or "",
        )
        out["connected"] = probe.ok
        out["objects"] = [{"name": t, "type": "table"} for t in probe.tables]
        out["message"] = probe.message if probe.ok else (probe.error or "Connection failed")
        if probe.ok:
            _attach_db_sample(out, endpoint)
        return out

    if fmt == "redis":
        from connectors.redis_kv import test_redis

        probe = test_redis(
            host=cfg["host"], port=cfg["port"] or 6379, database=cfg["database"],
            username=cfg.get("username", ""), password=cfg.get("password", ""),
            schema=cfg.get("schema", ""), connection_string=cfg.get("connection_string", ""),
            ssl=cfg.get("ssl", False),
        )
        out["connected"] = probe.ok
        out["objects"] = [{"name": t, "type": "keyspace"} for t in probe.tables]
        out["message"] = probe.message if probe.ok else (probe.error or "Connection failed")
        if probe.ok and (endpoint.table or endpoint.collection):
            # Sample the prefix for its document fields, as Mongo and
            # Elasticsearch already do. Without this the auto-mapper saw a
            # destination with no columns, mapped every source name to itself,
            # and the write then failed on fields the keyspace does not have —
            # even though the writer reads exactly these fields to type its bind.
            _attach_db_sample(out, endpoint)
        return out

    if fmt == "elasticsearch":
        from connectors.elasticsearch import test_elasticsearch

        probe = test_elasticsearch(
            host=cfg["host"], port=cfg["port"] or 9200, database=cfg["database"],
            username=cfg.get("username", ""), password=cfg.get("password", ""),
            schema=cfg.get("schema", ""), connection_string=cfg.get("connection_string", ""),
            ssl=cfg.get("ssl", False),
            api_key=cfg.get("api_key", ""),
        )
        out["connected"] = probe.ok
        out["objects"] = _operator_visible_objects(probe.tables, "index")
        out["message"] = probe.message if probe.ok else (probe.error or "Connection failed")
        # The index is the destination table (the writer resolves table ->
        # collection -> database); sampling only when ``database`` was set left
        # an existing index schemaless, so append/upsert were refused (D300).
        if (endpoint.table or endpoint.collection or endpoint.database) and probe.ok:
            _attach_db_sample(out, endpoint)
        return out

    # SQLAlchemy-backed engines (sqlite, generic_sql, sqlserver, oracle, duckdb):
    # prove existence via information_schema / reflection — never leave sticky None
    # when the driver is live (Validate overwrite needs True/False, not unknown).
    _sql_driver = resolve_driver_type(fmt)
    if fmt == "sqlite" or _sql_driver in {
        "generic_sql",
        "sqlserver",
        "oracle",
        "duckdb",
    }:
        out["connected"] = True
        out["message"] = f"{fmt.title()} connected — introspecting table schema"
        if endpoint.table or is_callable_source(endpoint):
            # Do NOT pre-seed objects with the typed name — that forced
            # table_exists=True for missing tables via _mark_table_listed_if_present.
            out["table_exists"] = False
            _attach_db_sample(out, endpoint)
            return out
        # No table typed — list objects so Pilot / Destination pickers can choose.
        if fmt == "sqlite":
            try:
                from connectors.sqlite import test_sqlite

                cfg = resolve_connector_config(endpoint)
                probe = test_sqlite(
                    host=str(cfg.get("host") or ""),
                    port=int(cfg.get("port") or 0),
                    database=str(cfg.get("database") or ""),
                    username=str(cfg.get("username") or ""),
                    password=str(cfg.get("password") or ""),
                    schema=str(cfg.get("schema") or ""),
                    connection_string=str(cfg.get("connection_string") or ""),
                    ssl=bool(cfg.get("ssl")),
                )
                tables = [
                    t for t in (probe.tables or [])
                    if t and not str(t).startswith("(")
                ]
                out["objects"] = _operator_visible_objects(
                    tables, "table", getattr(probe, "table_types", None)
                )
                out["message"] = probe.message or f"SQLite connected — {len(tables)} tables"
                out["connected"] = bool(probe.ok)
                if not probe.ok and probe.error:
                    out["message"] = probe.error
            except Exception as exc:
                from .connector_registry import humanize_connection_error

                out["message"] = humanize_connection_error("sqlite", exc, phase="introspect")
            return out
        # No table typed — list the catalog. _attach_db_sample returns immediately
        # without a table name, which left SQL Server (and the other engines on
        # this branch) connected with an empty object list while a named table
        # still sampled and transferred.
        listed_ok, tables, list_error, kinds = _list_sqlalchemy_tables(endpoint, fmt)
        if listed_ok:
            out["objects"] = _operator_visible_objects(tables, "table", kinds)
            out["connected"] = True
            out["message"] = f"{fmt.title()} connected — {len(tables)} table(s)"
        else:
            out["connected"] = False
            out["objects"] = []
            out["message"] = list_error or f"{fmt.title()} object list failed"
        return out

    # SDK manifest connectors: streams are declared in the manifest, so the
    # object picker works without credentials or network. check() still runs
    # so the tile reports honest connectivity.
    try:
        from connectors.sdk import get_sdk_connector

        _sdk_cls = get_sdk_connector(fmt)
    except Exception:  # noqa: BLE001
        _sdk_cls = None
    if _sdk_cls is not None:
        return _sdk_introspect(out, endpoint, cfg, fmt, _sdk_cls)

    if fmt == "rest_api":
        # Reachability + field names come from the canonical describe; typing
        # stays with the sampled read Map already uses. Stamping the describe's
        # carriers here made Validate disagree with Map (NUMERIC(6,2) vs TEXT).
        described = _saas_introspect(out, endpoint, cfg, fmt)
        described["schema"] = {}
        described.pop("column_nullability", None)
        return described

    specialty = _specialty_object_list(fmt, cfg)
    if specialty is not None:
        connected, names, kind, message = specialty
        out["connected"] = connected
        out["objects"] = [{"name": name, "type": kind} for name in names]
        out["message"] = message
        return out

    if get_capabilities(fmt).get("introspect"):
        # The capability row is the one statement that a driver introspects:
        # get_transfer_capabilities advertised InfluxDB / Couchbase as live
        # sources while this dispatch still answered "not yet implemented",
        # so list_connector_objects showed 0 objects and start_transfer had no
        # source schema (D236). Every such driver reads through the canonical
        # services.schema_introspect helper.
        return _saas_introspect(out, endpoint, cfg, fmt)

    out["message"] = f"Introspection for `{fmt}` not yet implemented"
    return out


def _object_name_match(names: list[str] | None, target: str | None) -> str | None:
    """Return the canonical listed name for ``target`` (case-insensitive), else None.

    Accepts bare ``jobs`` vs listed ``public.jobs`` / ``db.schema.jobs`` when the
    match is unambiguous — operators often type the table leaf while SHOW TABLES
    returns a qualified name (and vice versa).
    """
    want = (target or "").strip()
    if not want:
        return None
    want_l = want.lower()
    want_leaf = want_l.split(".")[-1]
    exact: list[str] = []
    qualified: list[str] = []
    leaf_only: list[str] = []
    for name in names or []:
        raw = (name or "").strip()
        if not raw or raw.startswith("("):
            continue
        raw_l = raw.lower()
        if raw_l == want_l:
            exact.append(raw)
            continue
        raw_leaf = raw_l.split(".")[-1]
        if raw_l.endswith("." + want_l) or want_l.endswith("." + raw_l):
            qualified.append(raw)
        elif raw_leaf == want_leaf:
            leaf_only.append(raw)
    if exact:
        return exact[0]
    if len(qualified) == 1:
        return qualified[0]
    if len(leaf_only) == 1:
        return leaf_only[0]
    return None


def _listed_object_names(out: dict) -> list[str]:
    return [str(o.get("name") or "") for o in (out.get("objects") or []) if isinstance(o, dict)]


def _mark_table_listed_if_present(out: dict, table: str | None) -> str | None:
    """If probe already listed ``table``, mark exists=True before schema sample."""
    canonical = _object_name_match(_listed_object_names(out), table)
    if canonical:
        out["table_exists"] = True
        out["message"] = out.get("message") or f"Found existing table `{canonical}`"
    return canonical


def _attach_db_sample(out: dict, endpoint: EndpointConfig, sample_limit: int = 100) -> None:
    """Bounded schema discovery — safe for million-row tables."""
    # Keep the raw format outside the try block so the error log can name the
    # driver even if connector resolution itself fails.
    fmt = (endpoint.format or "").lower()
    try:
        cfg = resolve_connector_config(endpoint)
        # Use the resolved saved-connector driver type if available, otherwise
        # fall back to the inline format string.
        fmt = _s3_family_format(cfg.get("type") or endpoint.format or "")

        if is_callable_source(endpoint) or is_callable_source(cfg):
            _attach_callable_source_sample(out, endpoint, cfg, fmt, sample_limit)
            return

        if fmt == "mongodb":
            from services.schema_inference import infer_schema_map

            coll_name = endpoint.collection
            if not coll_name:
                return
            try:
                from pymongo.errors import PyMongoError

                # Reuse the cached MongoClient to avoid repeated connection handshakes
                # when the UI polls/retries introspection for the same connector.
                client = _mongo_client(mongodb_connection_string(cfg))
                db = client[endpoint.database or cfg["database"] or "test"]
                coll = db[coll_name]
                cursor = coll.find().max_time_ms(5000).limit(sample_limit)
                records = list(cursor)
            except PyMongoError as exc:
                from .connector_registry import humanize_connection_error

                out["message"] = humanize_connection_error("mongodb", exc, phase="introspect")
                return
            # Read the BSON carriers before the docs are stringified/expanded —
            # once ``10.01`` is text the stored ``double`` is unrecoverable.
            from services.schema_introspect import (
                mongodb_bson_column_types,
                mongodb_bson_homogeneous_date_fields,
                prefer_bson_source_carrier,
            )

            # Match Execute path (mongodb_reader): expand nested docs + string
            # matrix via cell_to_string so Map/Validate columns ≡ write headers.
            # Expansion keeps the BSON leaves, so the carriers are read from the
            # expanded documents: a nested date (``customer.since``) is a BSON
            # date like a top-level one, and read from the unexpanded sample it
            # was typed from its stringified, zoneless text (TIMESTAMP against
            # the top-level TIMESTAMPTZ).
            from services.json_intelligence import expand_mongo_documents
            from services.value_serializer import DF_MISSING_SENTINEL, SQL_NULL_SENTINEL

            # A destination is described as stored. The reader's expansion is
            # the shape a *read* emits: on a collection DataFlow wrote, the
            # leaves of a document column (``j`` -> ``j_a``, ``j_a_b``) are no
            # fields of their own, and reporting them made run 2 overwrite
            # "empty" columns that do not exist (Family B, D182/D198).
            purpose = str((endpoint.extra or {}).get("introspect_purpose") or "")
            if purpose != "destination":
                records = expand_mongo_documents(records, cfg=cfg)
            bson_types = mongodb_bson_column_types(records)
            homogeneous_date_fields = mongodb_bson_homogeneous_date_fields(records)
            for doc in records:
                if isinstance(doc, dict) and "_id" in doc:
                    doc["_id"] = str(doc["_id"])

            # Union keys across the sample (sparse nested fields mid-batch).
            columns: list[str] = []
            seen_cols: set[str] = set()
            for doc in records:
                if not isinstance(doc, dict):
                    continue
                for k in doc.keys():
                    if k not in seen_cols:
                        seen_cols.add(k)
                        columns.append(k)

            safe_records: list[dict[str, Any]] = []
            for doc in records:
                if not isinstance(doc, dict):
                    continue
                row: dict[str, Any] = {}
                for col in columns:
                    if col not in doc:
                        row[col] = DF_MISSING_SENTINEL
                    elif doc[col] is None:
                        row[col] = SQL_NULL_SENTINEL
                    else:
                        row[col] = cell_to_string(doc[col], preserve_sql_null=True)
                safe_records.append(row)

            # Canonical schema intelligence choke point (type + semantic_role).
            samples_by_field = {
                col: [
                    r[col]
                    for r in safe_records[:100]
                    if r.get(col) not in (None, "", DF_MISSING_SENTINEL, SQL_NULL_SENTINEL)
                ]
                for col in columns
            }
            schema, intel = infer_schema_map(samples_by_field)
            schema = prefer_bson_source_carrier(
                schema,
                bson_types,
                homogeneous_date_fields=homogeneous_date_fields,
            )
            # BSON string fields are declared text: the stringified sample may
            # not re-type them as numbers / booleans / digit dates (D190/D194).
            from services.schema_inference import honor_declared_strings

            schema = honor_declared_strings(schema, bson_types, samples_by_field, "mongodb")
            for col in columns:
                if col not in schema:
                    schema[col] = "VARCHAR"
            out["columns"] = columns
            out["schema"] = schema
            from services.dest_schema_authority import CARRIER_SAMPLED

            out["schema_authority"] = {col: CARRIER_SAMPLED for col in schema}
            out["schema_intelligence"] = {
                k: {
                    "logical_type": v.get("logical_type"),
                    "semantic_role": v.get("semantic_role"),
                    "confidence": v.get("confidence"),
                    "notes": v.get("notes") or [],
                }
                for k, v in intel.items()
            }
            # Keep Validate sample depth aligned with Execute preflight
            # (engine uses records[:100] for encoding / integrity). Truncating
            # to 10 here let Mongo→warehouse routes APPROVE on a clean preview
            # while Execute failed on U+200B / format-control rows later in the set.
            preview_n = max(1, min(int(sample_limit or 100), len(safe_records) or 1))
            out["sample_data"] = safe_records[:preview_n]
            out["data"] = safe_records[:preview_n]
            out["sample_row_count"] = len(records)
            try:
                from pymongo.errors import PyMongoError

                estimate = int(coll.estimated_document_count(maxTimeMS=5000)) if columns else 0
                out["row_estimate"] = estimate
                # Never treat the introspection sample size as the collection size.
                if estimate <= 0 and len(records) >= sample_limit:
                    out["row_estimate_uncertain"] = True
                    out["message"] = (
                        f"{out.get('message', '')} · row estimate unavailable "
                        f"(showing {len(records)}-row sample)"
                    ).strip(" ·")
            except PyMongoError:
                # Prefer unknown over lying that a 100-row sample is the full table.
                out["row_estimate"] = 0
                out["row_estimate_uncertain"] = True
                out["message"] = (
                    f"{out.get('message', '')} · estimated_document_count failed "
                    f"(showing {len(records)}-row sample)"
                ).strip(" ·")
            # Empty collections still exist — never treat "no sample docs" as create-new.
            out["table_exists"] = True
            # Unique-index catalog — every Mongo collection carries the unique
            # `_id_` index, and DataFlow-created upsert targets get a unique
            # index on the conflict key. The D101 upsert-DDL gate reads these;
            # without it the gate saw Mongo destinations as keyless heaps and
            # blocked second-run upserts with a SQL-shaped remediation.
            try:
                unique_keys: list[dict[str, Any]] = []
                pk_cols: list[str] = []
                for idx_name, idx in (coll.index_information() or {}).items():
                    if not isinstance(idx, dict) or not idx.get("unique"):
                        continue
                    key_spec = idx.get("key")
                    idx_cols = (
                        [str(k) for k in key_spec.keys()]
                        if hasattr(key_spec, "keys")
                        else [str(k) for k, _dir in (key_spec or [])]
                    )
                    unique_keys.append(
                        {"name": str(idx_name), "columns": idx_cols, "unique": True}
                    )
                    if idx_name == "_id_":
                        pk_cols = idx_cols
                out["unique_keys"] = unique_keys
                if pk_cols:
                    out["primary_key_columns"] = pk_cols
            except PyMongoError as exc:
                logger.debug(
                    "mongodb index_information failed for %s: %s", coll_name, exc
                )
            if not columns:
                out["message"] = (
                    f"{out.get('message', '')} · collection `{coll_name}` exists "
                    f"but has no documents yet (schema pending until first write or sample)."
                ).strip(" ·")
            return

        if fmt == "redis":
            from connectors.redis_reader import read_keys_batch, resolve_key_pattern

            pattern = resolve_key_pattern(
                endpoint.table or endpoint.collection or endpoint.schema
            )
            result = read_keys_batch(cfg=cfg, pattern=pattern, offset=0, limit=sample_limit)
            batch = result[0] if isinstance(result, tuple) else result
            keys_matched = int(batch.total_rows or 0) or len(batch.rows or [])
            if keys_matched > 0:
                out["columns"] = batch.headers
                _stamp_batch_schema(out, batch, "redis")
            else:
                # The reader's ``redis_key``/``redis_value``/``redis_type``
                # envelope is not a live schema. Stamping it on an empty prefix
                # made writers bind against three phantom fields and refuse
                # every mapped column as "missing" instead of create-new.
                out["columns"] = []
                out["schema"] = {}
                out["schema_authority"] = {}
            out["row_estimate"] = keys_matched
            # Redis namespaces are logical key prefixes — an empty SCAN is not
            # proof the destination is missing (would falsely flip Map create-new).
            out["table_exists"] = True
            if not keys_matched:
                out["message"] = (
                    f"{out.get('message', '')} · no keys match `{pattern}`; "
                    "Redis namespaces are logical prefixes, not tables."
                ).strip(" ·")
            _attach_batch_sample_rows(out, batch)
            return

        if fmt == "s3":
            from connectors.s3_reader import read_object

            bucket = cfg["database"]
            key = _joined_object_key(
                endpoint, cfg, endpoint.table or endpoint.collection or ""
            )
            if bucket and key:
                try:
                    batch = read_object(
                        cfg=cfg, bucket=bucket, key=key, offset=0, limit=sample_limit
                    )
                except Exception as exc:
                    # NoSuchKey / 404 is unread, never an invented compatible schema (D1).
                    # A proven-absent key is create-new (False), not unknown — unknown
                    # fail-closes overwrite of a unique SKU prefix that is simply new.
                    out["columns"] = []
                    out["schema"] = {}
                    out["schema_authority"] = {}
                    out["sample_error"] = str(exc)
                    out["table_exists"] = (
                        False if _is_absent_object_error(str(exc)) else None
                    )
                    out["message"] = (
                        f"{out.get('message', '')} · object probe: {exc}"
                    ).strip(" ·")
                    return
                out["columns"] = batch.headers
                _stamp_batch_schema(out, batch, "s3")
                out["row_estimate"] = (batch.total_rows or 0)
                out["table_exists"] = True
                _attach_batch_sample_rows(out, batch)
            return

        if fmt == "gcs":
            from connectors.gcs_reader import read_object

            bucket = cfg["database"]
            key = _joined_object_key(
                endpoint, cfg, endpoint.table or endpoint.collection or ""
            )
            if bucket and key:
                try:
                    batch = read_object(cfg=cfg, bucket=bucket, key=key, offset=0, limit=sample_limit)
                except Exception as exc:
                    # Absent-object errors stay create-new False, not invented schema (D1).
                    out["table_exists"] = (
                        False if _is_absent_object_error(str(exc)) else None
                    )
                    out["schema"] = {}
                    out["schema_authority"] = {}
                    out["columns"] = []
                    out["sample_error"] = str(exc)
                    out["message"] = (
                        f"{out.get('message', '')} · object probe: {exc}"
                    ).strip(" ·")
                    return
                out["columns"] = batch.headers
                _stamp_batch_schema(out, batch, "gcs")
                out["row_estimate"] = (batch.total_rows or 0)
                out["table_exists"] = True
                _attach_batch_sample_rows(out, batch)
            return

        if fmt == "adls":
            from connectors.adls_reader import read_object

            bucket = cfg["database"]
            key = _joined_object_key(
                endpoint, cfg, endpoint.table or endpoint.collection or ""
            )
            if bucket and key:
                try:
                    batch = read_object(
                        cfg=cfg, bucket=bucket, key=key, offset=0, limit=sample_limit
                    )
                except Exception as exc:
                    out["columns"] = []
                    out["schema"] = {}
                    out["schema_authority"] = {}
                    out["sample_error"] = str(exc)
                    out["table_exists"] = (
                        False if _is_absent_object_error(str(exc)) else None
                    )
                    out["message"] = (
                        f"{out.get('message', '')} · object probe: {exc}"
                    ).strip(" ·")
                    return
                out["columns"] = batch.headers
                _stamp_batch_schema(out, batch, "adls")
                out["row_estimate"] = (batch.total_rows or 0)
                out["table_exists"] = True
                _attach_batch_sample_rows(out, batch)
            return

        if fmt == "sftp":
            from connectors.sftp_reader import read_object

            directory = str(cfg.get("database") or "") or "/"
            key = endpoint.table or endpoint.collection or ""
            if key:
                try:
                    batch = read_object(
                        cfg=cfg, bucket=directory, key=key, offset=0, limit=sample_limit
                    )
                except Exception as exc:
                    # Missing / unreadable remote file is unread, never an
                    # invented compatible schema (D1, same as S3/GCS NoSuchKey).
                    out["columns"] = []
                    out["schema"] = {}
                    out["schema_authority"] = {}
                    out["sample_error"] = str(exc)
                    if out.get("table_exists") not in (True, False):
                        out["table_exists"] = None
                    out["message"] = (
                        f"{out.get('message', '')} · object probe: {exc}"
                    ).strip(" ·")
                    return
                out["columns"] = batch.headers
                _stamp_batch_schema(out, batch, "sftp")
                out["row_estimate"] = batch.total_rows or 0
                out["table_exists"] = True
                _attach_batch_sample_rows(out, batch)
            return

        if fmt == "dynamodb":
            from connectors.dynamodb_reader import (
                describe_table_key_contract_or_empty,
                describe_table_schema,
                estimate_item_count,
                read_all_paginated,
            )

            # Prefer table (object name) over database (often the AWS region).
            # Using database-first made Map/Validate sample the wrong Dynamo
            # table whenever operators put region in the database field.
            table = endpoint.table or endpoint.collection or endpoint.database
            if table:
                try:
                    names, schema_map = describe_table_schema(cfg, table)
                    key_schema, index_attributes = (
                        describe_table_key_contract_or_empty(cfg, table)
                    )
                    out["columns"] = names
                    out["schema"] = schema_map
                    out["dynamo_key_schema"] = key_schema
                    out["dynamo_index_attributes"] = index_attributes
                    out["row_estimate"] = estimate_item_count(cfg, table)
                    out["table_exists"] = True
                except Exception as exc:
                    out["columns"] = []
                    out["schema"] = {}
                    # Only ResourceNotFound means create-new; auth/throttle/outage → unknown.
                    err_code = ""
                    resp = getattr(exc, "response", None)
                    if isinstance(resp, dict):
                        err_code = str((resp.get("Error") or {}).get("Code") or "")
                    if err_code == "ResourceNotFoundException" or "ResourceNotFoundException" in type(exc).__name__:
                        out["table_exists"] = False
                    else:
                        out["table_exists"] = None
                        out["sample_error"] = f"DynamoDB existence unknown: {exc}"
                        out["message"] = (
                            f"{out.get('message', '')} · DynamoDB describe failed: {exc}"
                        ).strip(" ·")
                # Always load a bounded item sample for Validate dry-run
                # (describe_table alone previously left sample_data empty).
                try:
                    batch = read_all_paginated(cfg, table, limit=sample_limit)
                    if batch.headers:
                        out["columns"] = out.get("columns") or batch.headers
                        if not out.get("schema"):
                            _stamp_batch_schema(out, batch, "dynamodb")
                        out["table_exists"] = True
                        if not out.get("row_estimate"):
                            out["row_estimate"] = batch.total_rows or len(batch.rows)
                        _attach_batch_sample_rows(out, batch)
                except Exception as sample_exc:
                    out["sample_error"] = str(sample_exc)
                    out["message"] = (
                        f"{out.get('message', '')} · DynamoDB sample failed: {sample_exc}"
                    ).strip(" ·")
            return

        if fmt == "elasticsearch":
            from connectors.elasticsearch_reader import _client, read_index_batch

            # Same index the writer and the source reader use (D300): the
            # chosen table, never a connector-level default index first.
            index = endpoint.table or endpoint.collection or endpoint.database
            if index:
                exists: bool | None = None
                client = None
                try:
                    client = _client(cfg)
                    exists = bool(client.indices.exists(index=index))
                except Exception as exists_exc:
                    out["message"] = (
                        f"{out.get('message', '')} · Elasticsearch exists probe: {exists_exc}"
                    ).strip(" ·")
                    exists = None
                finally:
                    if client is not None:
                        try:
                            client.close()
                        except Exception as exc:
                            logging.getLogger(__name__).debug("Exception suppressed: %s", exc, exc_info=exc)
                if exists is False:
                    # ``indices.exists`` already proved the index absent, and the
                    # sample read would raise 404 — letting that escape discarded
                    # the proof and left existence unknown, which fail-closes a
                    # create-new destination that is simply not there yet.
                    out["columns"] = []
                    out["schema"] = {}
                    out["row_estimate"] = 0
                    out["table_exists"] = False
                    return
                result = read_index_batch(cfg=cfg, index=index, offset=0, limit=sample_limit)
                batch = result[0] if isinstance(result, tuple) else result
                out["columns"] = batch.headers
                _stamp_batch_schema(out, batch, "elasticsearch")
                out["row_estimate"] = (batch.total_rows or 0)
                # Empty indexes still exist — row count must not drive create-new.
                if exists is True or (batch.headers and exists is not False):
                    out["table_exists"] = True
                elif exists is False and not batch.headers:
                    out["table_exists"] = False
                else:
                    out["table_exists"] = exists
                if exists is True and not (batch.total_rows or 0):
                    out["message"] = (
                        f"{out.get('message', '')} · index `{index}` exists but has no documents yet"
                    ).strip(" ·")
                _attach_batch_sample_rows(out, batch)
            return

        table = endpoint.table or endpoint.collection
        if not table:
            out["table_exists"] = False
            return
        # A qualified name carries a namespace and an object, and every reader
        # below re-qualifies what it is given: passing `public.vt_src` straight
        # through produced a catalog lookup for a table of that literal name and
        # a sample SELECT from `public.public.vt_src`.
        ns_schema, ns_database, ns_table = split_object_namespace(
            fmt,
            table,
            schema=str(cfg.get("schema") or endpoint.schema or ""),
            database=str(cfg.get("database") or endpoint.database or ""),
        )
        if ns_table and ns_table != table:
            table = ns_table
            cfg = {**cfg, "schema": ns_schema, "database": ns_database}
            endpoint.schema = ns_schema
            endpoint.database = ns_database
            endpoint.table = ns_table
        listed = _mark_table_listed_if_present(out, table) or _object_name_match(
            _listed_object_names(out), table
        )
        # Prefer the case-correct name from SHOW TABLES / information_schema list.
        resolve_table = listed or table
        purpose = str((endpoint.extra or {}).get("introspect_purpose") or "").lower()
        # Destination: stay in the operator-chosen DB/schema. Cross-namespace
        # "heal" invents Existing table when another DB on the host has the name.
        # D91/D92: a transfer staging read (introspect_strict) resolves the
        # canonical qualified name the operator named — fuzzy cross-schema
        # search is reserved for interactive browsing.
        strict_namespace = purpose == "destination" or bool(
            (endpoint.extra or {}).get("introspect_strict")
        )
        # Same role, different question: a destination is described by the
        # carrier its DDL declares, not by the shape of the rows already in it.
        physical_carriers = purpose == "destination"
        # Always attempt column introspect — even when the schema-scoped probe list
        # missed the name (LIMIT 50, wrong default schema, cross-schema table).
        # Short-circuiting on table_exists=False falsely flipped Map into create-new
        # while writers still appended into the real table (e.g. railway.airports).
        # For destination, same-namespace-only (strict) — LIMIT miss still works.
        schema_map, schema_nulls, schema_keys = _introspect_table_schema_rich(
            fmt,
            cfg,
            resolve_table,
            [],
            strict_namespace=strict_namespace,
            physical_carriers=physical_carriers,
        )
        if not schema_map and listed and listed != table:
            schema_map, schema_nulls, schema_keys = _introspect_table_schema_rich(
                fmt,
                cfg,
                table,
                [],
                strict_namespace=strict_namespace,
                physical_carriers=physical_carriers,
            )
        if not schema_map and not listed:
            # Last chance: bare leaf name may live outside the connector schema
            # for *source* discovery only. Destination stays strict above.
            schema_map, schema_nulls, schema_keys = _introspect_table_schema_rich(
                fmt,
                cfg,
                table,
                [],
                strict_namespace=strict_namespace,
                physical_carriers=physical_carriers,
            )
        from services.error_taxonomy import scrub_catalog_cause

        host = str(cfg.get("host") or "")
        identity = {
            "host": host,
            "port": cfg.get("port") or "",
            "user": str(cfg.get("username") or cfg.get("user") or ""),
            "database": str(cfg.get("database") or ""),
            "instance": str(cfg.get("instance") or ""),
        }
        probe_error = scrub_catalog_cause(
            str((schema_keys or {}).get("probe_error") or ""), **identity
        )
        if probe_error:
            out["probe_error"] = probe_error
        pk_err = scrub_catalog_cause(
            str((schema_keys or {}).get("primary_key_error") or ""), **identity
        )
        if pk_err:
            out["primary_key_error"] = pk_err
        if not schema_map and probe_error and not _is_absent_object_error(probe_error):
            # Login / warehouse / role failure is not "table missing → create-new".
            raise RuntimeError(probe_error)
        if schema_map:
            out["columns"] = list(schema_map.keys())
            out["schema"] = schema_map
            out["schema_nullability"] = schema_nulls
            # Who fills a NOT NULL column when no mapping does — G14 refuses to
            # call a required column safe without this.
            out["schema_defaults"] = dict((schema_keys or {}).get("defaults") or {})
            out["identity_columns"] = list(
                (schema_keys or {}).get("identity_columns") or []
            )
            out["generated_columns"] = list(
                (schema_keys or {}).get("generated_columns") or []
            )
            out["primary_key_columns"] = list(
                (schema_keys or {}).get("primary_key_columns") or []
            )
            if "primary_key_observed" in (schema_keys or {}):
                out["primary_key_observed"] = schema_keys["primary_key_observed"]
            out["unique_keys"] = list((schema_keys or {}).get("unique_keys") or [])
            # Every index, plain ones included: a keyed column widens by the
            # key budget (schema_drift.dest_key_groups).
            out["indexes_meta"] = (schema_keys or {}).get("indexes_meta")
            out["unconstrained_decimals"] = list(
                (schema_keys or {}).get("unconstrained_decimals") or []
            )
            schema_warnings = [
                str(w) for w in ((schema_keys or {}).get("warnings") or []) if w
            ]
            if schema_warnings:
                # Preserve introspect honesty (BQ/Redshift/SF NOT ENFORCED) for
                # Validate — never drop advisory-key warnings at the adapter edge.
                existing = [str(w) for w in (out.get("warnings") or []) if w]
                for w in schema_warnings:
                    if w not in existing:
                        existing.append(w)
                out["warnings"] = existing
            out["table_exists"] = True
            if not listed:
                # Heal the objects list so Destination/Map pickers see the table.
                leaf = str(table).split(".")[-1]
                out["objects"] = [{"name": leaf, "type": "table"}] + [
                    o for o in (out.get("objects") or []) if isinstance(o, dict) and o.get("name") != leaf
                ]
            # Prefer advisory catalog message when present; else table-found note.
            if schema_warnings and not out.get("message"):
                out["message"] = schema_warnings[0]
            else:
                out["message"] = out.get("message") or f"Found existing table `{resolve_table}`"
            # Schema-only is not enough for Validate dry-run — fetch a bounded
            # sample so Transfer Studio can run transform integrity checks.
            _attach_sql_sample_rows(out, endpoint, cfg, fmt, resolve_table, sample_limit)
        elif listed or out.get("table_exists") is True:
            # Table is on the probe list but column metadata failed (permissions,
            # transient error, case fold). Do NOT tell the operator it is missing.
            out["table_exists"] = True
            out["columns"] = out.get("columns") or []
            out["schema"] = out.get("schema") or {}
            out["message"] = (
                f"Table `{resolve_table}` exists on the destination, but column "
                f"metadata could not be loaded — retrying via sample SELECT."
            )
            # Recover columns from a bounded SELECT — same path writers use.
            _attach_sql_sample_rows(out, endpoint, cfg, fmt, resolve_table, sample_limit)
            if out.get("columns"):
                out["message"] = (
                    f"Found existing table `{resolve_table}` "
                    f"({len(out['columns'])} columns via sample read)"
                )
            else:
                out["message"] = (
                    f"Table `{resolve_table}` exists on the destination, but column "
                    f"metadata could not be loaded — mapping will use source types until retry."
                )
        else:
            # Missing object: wording depends on whether this endpoint is a source
            # (Transfer Studio introspect) or a destination (create-on-write is OK).
            out["columns"] = []
            out["schema"] = {}
            out["table_exists"] = False
            purpose = str((endpoint.extra or {}).get("introspect_purpose") or "").lower()
            if purpose == "source":
                # Never imply the source will be written / auto-created.
                out["message"] = (
                    f"Table `{table}` was not found on this source. "
                    f"Check the name (and schema/database)."
                )
            else:
                # Destination (or legacy callers): CREATE IF NOT EXISTS on first write.
                out["auto_create"] = list(out.get("auto_create") or []) + [
                    f'CREATE TABLE IF NOT EXISTS "{table}" (from source schema on first write)'
                ]
                out["message"] = (
                    f"Table `{table}` not found — it will be created automatically on first write"
                )
    except Exception as e:
        # Soft-fail sample/schema read. Never wipe an explicit False (new table →
        # create-on-write) or True (listed) into null — that left Map stuck on
        # "Destination schema unavailable" for brand-new tables.
        if out.get("table_exists") not in (True, False):
            out["table_exists"] = None
        out["columns"] = out.get("columns") or []
        out["schema"] = out.get("schema") or {}
        out["message"] = f"{out.get('message', '')} · schema probe: {e}".strip(" ·")
        logger.warning(
            "schema probe failed for %s table=%s: %s", fmt, endpoint.table, e, exc_info=e
        )


def _saas_introspect(
    out: dict, endpoint: EndpointConfig, cfg: dict, fmt: str
) -> dict:
    """Describe-backed introspect for SaaS objects, via the canonical helper."""
    from services.schema_introspect import introspect_schema

    obj = endpoint.table or endpoint.collection or endpoint.database or ""
    try:
        info = introspect_schema(
            fmt,
            host=str(cfg.get("host") or ""),
            port=int(cfg.get("port") or 443),
            database=str(cfg.get("database") or ""),
            username=str(cfg.get("username") or ""),
            password=str(cfg.get("password") or ""),
            connection_string=str(cfg.get("connection_string") or ""),
            api_key=str(cfg.get("api_key") or ""),
            ssl=bool(cfg.get("ssl")),
            table=obj,
        )
    except Exception as exc:
        out["message"] = f"{fmt.title()} introspect failed: {exc}"
        return out

    objects = [str(t) for t in (info.get("tables") or []) if t]
    if not info.get("ok"):
        error = str(info.get("error") or f"{fmt.title()} introspect failed")
        # Describe failing because the object is absent is a different answer
        # from Describe failing because the session cannot read it. Only the
        # first is proof, and neither means "create it" — a SaaS object cannot
        # be created by a transfer.
        if objects and obj and obj not in set(objects):
            out["connected"] = True
            out["table_exists"] = False
            out["objects"] = [{"name": name, "type": "object"} for name in objects[:200]]
            out["message"] = (
                f"`{obj}` is not an object on this {fmt.title()} org. "
                "Check the API name — objects cannot be created by a transfer."
            )
            return out
        out["connected"] = bool(objects)
        out["message"] = error
        return out

    out["connected"] = True
    out["objects"] = [{"name": name, "type": "object"} for name in objects[:200]]
    out["message"] = f"{fmt.title()} connected — {len(objects)} object(s)"
    if info.get("warning"):
        # e.g. HubSpot custom objects unavailable without their scope (D270).
        out["message"] += f". {info['warning']}"
        out["warning"] = str(info["warning"])
    if info.get("custom_objects_unavailable"):
        out["custom_objects_unavailable"] = True
    if not obj:
        return out

    columns = [c for c in (info.get("columns") or []) if c.get("name")]
    # Existence is decided by the object list, not by whether Describe returned
    # columns: an object that exists but describes empty is still not create-new.
    out["table_exists"] = bool(columns) or obj in set(objects)
    out["columns"] = [str(c["name"]) for c in columns]
    out["schema"] = {
        str(c["name"]): str(c.get("inferred_type") or "VARCHAR") for c in columns
    }
    out["column_nullability"] = {
        str(c["name"]): bool(c.get("nullable", True)) for c in columns
    }
    for key in ("primary_key_columns", "unique_keys"):
        if info.get(key):
            out[key] = info[key]
    return out


def _sdk_introspect(
    out: dict, endpoint: EndpointConfig, cfg: dict, fmt: str, sdk_cls: Any
) -> dict:
    """Manifest-declared introspection for SDK connectors.

    Streams are declared in the connector manifest — the object picker lists
    them without credentials or network. Connectivity is still probed through
    ``check()`` when instantiation succeeds, so the tile reports honestly.
    """
    from connectors.sdk.transfer_bridge import sdk_manifest_streams

    streams = sdk_manifest_streams(fmt)
    if not streams:
        out["message"] = f"Introspection for `{fmt}` not yet implemented"
        return out

    obj = (endpoint.table or endpoint.collection or "").strip()
    names = [s["name"] for s in streams]
    out["objects"] = _operator_visible_objects(names, "table")
    if obj and obj not in set(names):
        # check() needs credentials; a wrong stream name is a different failure
        # than a bad key — name it for the operator either way.
        out["message"] = (
            f"`{obj}` is not a declared {fmt} stream — pick from {len(names)}: "
            + ", ".join(names[:10])
            + ("…" if len(names) > 10 else "")
        )
        return out

    try:
        instance = sdk_cls({**cfg, "type": fmt})
        ok, message = instance.check()
        out["connected"] = bool(ok)
        out["message"] = message or (
            f"{fmt} connected — {len(names)} stream(s)" if ok else f"{fmt} probe failed"
        )
    except Exception as exc:  # noqa: BLE001 — bad creds/config, streams still list
        out["connected"] = False
        out["message"] = f"{fmt} probe failed: {exc}"

    if obj:
        spec = next((s for s in streams if s["name"] == obj), None)
        if spec:
            out["table_exists"] = True
            out["columns"] = list(spec["columns"])
            out["schema"] = dict(spec["schema"])
            if spec.get("primary_key"):
                out["primary_key_columns"] = list(spec["primary_key"])
    return out


def _schema_from_batch(batch: Any) -> dict[str, str]:
    """Column types for a source that has no catalog to declare them.

    Object stores, Redis and index sinks answer "what columns are here" from the
    payload itself, so a bare ``string`` per header is a placeholder, not a
    declaration. It was treated as one downstream: ``endpoint_source_column_types``
    hands this to ``reconcile_source_types`` as the *declared* schema, which
    outranks the reader's own inference by design — right for a relational
    catalog, wrong here, and the result was that an S3 CSV landed three ``text``
    columns where the identical upload landed ``bigint``/``numeric``/``date``.

    Readers that can type their rows report it through ``meta['native_types']``.
    Where a reader cannot, the placeholder stands and nothing changes.

    Types present in ``native_types`` keep their spelling; headers the catalog
    left dynamic keep the placeholder rather than acquire an invented carrier
    (D16). Authority (sampled vs declared) is a separate stamp — see
    ``_authority_from_batch``.
    """
    headers = list(getattr(batch, "headers", None) or [])
    meta = getattr(batch, "meta", None)
    native = meta.get("native_types") if isinstance(meta, dict) else None
    if isinstance(native, dict) and native:
        out: dict[str, str] = {}
        for col in headers:
            raw = native.get(col)
            if raw is not None and str(raw).strip():
                out[col] = str(raw)
            else:
                out[col] = "string"
        return out
    return {c: "string" for c in headers}


def _authority_from_batch(batch: Any, db_type: str = "") -> dict[str, str]:
    """Per-column sampled/declared/unknown stamp carried out of the probe."""
    from services.dest_schema_authority import authority_from_batch_meta

    headers = list(getattr(batch, "headers", None) or [])
    meta = getattr(batch, "meta", None)
    payload = meta if isinstance(meta, dict) else {}
    return authority_from_batch_meta(headers, payload, db_type)


def _stamp_batch_schema(out: dict, batch: Any, db_type: str) -> None:
    """Attach types *and* provenance so a sampled shape cannot pose as DDL."""
    out["schema"] = _schema_from_batch(batch)
    out["schema_authority"] = _authority_from_batch(batch, db_type)


def _attach_batch_sample_rows(out: dict, batch: Any, *, preview: int = 100) -> None:
    """Attach JSON-safe sample rows from a ReadBatch for Validate dry-run.

    Default 100 matches Execute's preflight integrity window so encoding /
    format-control findings cannot hide behind a 10-row preview.
    """
    headers = list(batch.headers or [])
    rows = list(batch.rows or [])
    safe: list[dict] = []
    for row in rows[:preview]:
        if isinstance(row, dict):
            safe.append({h: cell_to_string(row.get(h, "")) for h in headers})
        else:
            safe.append({
                h: cell_to_string(row[i] if i < len(row) else "")
                for i, h in enumerate(headers)
            })
    out["sample_data"] = safe
    out["data"] = safe
    if safe:
        out["message"] = (
            f"{out.get('message', '')} · {len(safe)} sample row(s) loaded"
        ).strip(" ·")
    elif headers:
        out["message"] = (
            f"{out.get('message', '')} · source returned 0 sample rows (empty)"
        ).strip(" ·")


def _attach_callable_source_sample(
    out: dict,
    endpoint: EndpointConfig,
    cfg: dict,
    fmt: str,
    sample_limit: int,
) -> None:
    """Peek a CALL/EXEC/SELECT extract — columns come from the result set, not information_schema."""
    from services.procedure_source import (
        ProcedureSourceError,
        parse_callable_source,
        peek_callable_schema,
        procedure_params_of,
        procedure_text_of,
        read_callable_batch,
        source_read_mode_of,
        stream_name_for_callable,
    )

    try:
        spec = parse_callable_source(
            procedure_text_of(endpoint) or procedure_text_of(cfg),
            dialect=fmt or str(cfg.get("type") or ""),
            mode=source_read_mode_of(endpoint) or source_read_mode_of(cfg),
            params=procedure_params_of(endpoint) or procedure_params_of(cfg),
        )
        limit = max(1, min(int(sample_limit or 100), 100))
        batch = read_callable_batch(cfg, offset=0, limit=limit, peek=True)
        headers = list(batch.headers or [])
        out["connected"] = True
        out["table_exists"] = True
        out["source_read_mode"] = spec.mode
        out["procedure"] = spec.identifier
        out["columns"] = headers
        native = (batch.meta or {}).get("native_types") if isinstance(batch.meta, dict) else {}
        if isinstance(native, dict) and native:
            out["schema"] = {c: str(native.get(c) or "VARCHAR") for c in headers}
        else:
            schema, _intel = peek_callable_schema(headers, list(batch.rows or []))
            out["schema"] = schema
        out["objects"] = [{"name": spec.identifier, "type": spec.mode}]
        out["row_estimate"] = int(batch.total_rows or len(batch.rows or []))
        out["row_estimate_uncertain"] = True
        out["message"] = (
            f"{spec.verb} `{spec.identifier}` returned {len(headers)} column(s) "
            f"(result-set snapshot — not CDC). Extra source columns stay visible on Map."
        )
        _attach_batch_sample_rows(out, batch)
        if not endpoint.table:
            endpoint.table = stream_name_for_callable(spec)
    except ProcedureSourceError as exc:
        out["connected"] = True
        out["table_exists"] = False
        out["columns"] = []
        out["schema"] = {}
        out["sample_error"] = str(exc)
        out["message"] = str(exc)
    except Exception as exc:
        out["connected"] = True
        out["table_exists"] = None
        out["columns"] = out.get("columns") or []
        out["schema"] = out.get("schema") or {}
        out["sample_error"] = str(exc)
        from services.procedure_source import _operator_extract_error

        out["message"] = _operator_extract_error(exc)
        logger.warning("callable source peek failed for %s: %s", fmt, exc, exc_info=exc)


def apply_measured_row_estimate(
    out: dict, total_rows: int | None, sample_len: int
) -> None:
    """Stamp population separately from the preview window.

    A 100-row SELECT is not a 100-row table. When COUNT(*) (or equivalent)
    measured the table, that number is the wizard volume. When it did not,
    leave the estimate unknown — never publish ``len(sample)`` as population.
    """
    out["sample_row_count"] = int(sample_len)
    if total_rows is not None and int(total_rows) >= 0:
        out["row_estimate"] = int(total_rows)
        out.pop("row_estimate_uncertain", None)
        return
    if out.get("row_estimate") in (None, 0):
        out["row_estimate"] = 0
        out["row_estimate_uncertain"] = True


def _attach_sql_sample_rows(
    out: dict,
    endpoint: EndpointConfig,
    cfg: dict,
    fmt: str,
    table: str,
    sample_limit: int,
) -> None:
    """Read up to ``sample_limit`` rows for SQL/warehouse sources (Snowflake, PG, …).

    Introspection historically returned columns only; dry-run then blocked with
    \"No sample rows available\". This attaches ``data`` / ``sample_data`` for
    the Validate step without scanning the full table.
    """
    try:
        from .adapters import read_source_database

        sample_ep = EndpointConfig(
            kind="database",
            format=fmt,
            connector_id=endpoint.connector_id,
            host=endpoint.host or cfg.get("host", ""),
            port=int(endpoint.port or cfg.get("port") or 0),
            database=endpoint.database or cfg.get("database", ""),
            schema=endpoint.schema or cfg.get("schema", ""),
            table=table,
            collection=endpoint.collection,
            username=endpoint.username or cfg.get("username", ""),
            password=endpoint.password or cfg.get("password", ""),
            connection_string=endpoint.connection_string or cfg.get("connection_string", ""),
            warehouse=endpoint.warehouse or cfg.get("warehouse", ""),
            ssl=bool(endpoint.ssl if endpoint.ssl is not None else cfg.get("ssl", False)),
            api_key=endpoint.api_key or cfg.get("api_key", ""),
            service_account=endpoint.service_account or cfg.get("service_account", ""),
            auth_source=endpoint.auth_source or cfg.get("auth_source", ""),
            auth_role=endpoint.auth_role or cfg.get("role", "") or cfg.get("auth_role", ""),
            extra=dict(endpoint.extra or {}),
        )
        # Cap preview reads to the same window Execute uses for preflight integrity.
        limit = max(1, min(int(sample_limit or 100), 100))
        purpose = str((endpoint.extra or {}).get("introspect_purpose") or "").lower()
        # Destination Map/Validate need columns and keys, not dest population
        # and not a dest 100-row peek. That peek opened extra Snowflake logins
        # and COUNT(*)'d the dest table — the "analyzing destination schema"
        # hang and the preflight timeout.
        if purpose == "destination" and out.get("columns"):
            return
        if purpose == "destination":
            sample_ep.extra = {**(sample_ep.extra or {}), "skip_population_count": True}
        stamp: dict[str, Any] = {}
        records, headers, inferred = read_source_database(
            sample_ep, limit=limit, raise_on_truncate=False, stamp_total=stamp
        )
        if headers and not out.get("columns"):
            out["columns"] = list(headers)
        if inferred:
            # Prefer live samples for type hints when information_schema was sparse.
            merged = dict(out.get("schema") or {})
            for col, typ in inferred.items():
                merged.setdefault(col, typ)
            out["schema"] = merged
        safe_records: list[dict] = []
        for row in records[:limit]:
            safe_records.append({k: cell_to_string(row.get(k, "")) for k in (headers or out.get("columns") or [])})
        out["sample_data"] = safe_records
        out["data"] = safe_records
        apply_measured_row_estimate(out, stamp.get("total_rows"), len(safe_records))
        if not records:
            out["message"] = (
                f"{out.get('message', '')} · table `{table}` is empty "
                f"(0 sample rows) — dry-run will treat this as an empty source"
            ).strip(" ·")
        else:
            out["message"] = (
                f"{out.get('message', '')} · {len(safe_records)} sample row(s) loaded"
            ).strip(" ·")
    except Exception as exc:
        # Keep schema; surface sample failure so UI can explain dry-run blocks.
        out["sample_error"] = str(exc)
        out["message"] = (
            f"{out.get('message', '')} · sample read failed: {exc}"
        ).strip(" ·")


def build_transfer_plan(source: EndpointConfig, destination: EndpointConfig, source_info: dict) -> dict:
    """Plan auto-creation and type mappings for a source → destination transfer."""
    from .adapters import resolve_connector_config
    from .registry import validate_transfer

    # When a saved connector is referenced, use its stored driver type as the
    # canonical format so the UI cannot accidentally pass an unrelated format.
    def _resolved_fmt(endpoint: EndpointConfig, fallback: str) -> str:
        if endpoint.connector_id:
            try:
                cfg = resolve_connector_config(endpoint)
                return cfg.get("type") or endpoint.format or fallback
            except Exception as exc:
                logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)
        return endpoint.format or fallback

    src_fmt = _resolved_fmt(source, "csv" if source.kind == "file" else source.format or "json")
    dst_fmt = _resolved_fmt(destination, "mongodb" if destination.kind == "database" else "json")
    ok, msg = validate_transfer(source.kind, src_fmt, destination.kind, dst_fmt)

    plan: dict = {
        "supported": ok,
        "message": msg,
        "operation": _operation(source.kind, destination.kind),
        "auto_create": [],
        "type_mappings": [],
        "source": source_info,
        "destination": {},
    }

    if not ok:
        return plan

    columns = source_info.get("columns") or []
    schema = source_info.get("schema") or {}

    if destination.kind == "database":
        db = dst_fmt.lower()
        target = destination.table or destination.collection or "imported_data"
        dest_info = introspect_endpoint(destination)
        plan["destination"] = dest_info
        if db == "mongodb":
            plan["auto_create"].append(f"MongoDB collection `{destination.database or 'test_db'}.{target}`")
        else:
            from services.dialect_profiles import default_schema_for, uses_schema

            # MySQL/MariaDB: database is the namespace — never show empty `.jobs`.
            if uses_schema(db):
                sch = destination.schema or default_schema_for(db) or ""
                qual = f"{sch}.{target}" if sch else target
            else:
                db_name = destination.database or dest_info.get("schema") or ""
                qual = f"{db_name}.{target}" if db_name else target
            # Only advertise CREATE when the destination table is actually missing.
            if dest_info.get("table_exists"):
                plan["auto_create"].append(f"{db} table `{qual}` (existing — append/map to current columns)")
            else:
                plan["auto_create"].append(
                    f"{db} table `{qual}` with typed columns (CREATE IF NOT EXISTS)"
                )
        for col in columns:
            plan["type_mappings"].append({
                "column": col,
                "source_type": schema.get(col, "string"),
                "dest_type": ddl_type(db, schema.get(col, "string")),
            })
    elif destination.kind == "file_export":
        plan["destination"] = introspect_endpoint(destination)
        plan["auto_create"].append(f"Export file as `{dst_fmt}` in server exports folder")
        try:
            from services.format_converter import can_convert
            from services.universal_router import analyze_route

            route = analyze_route(source.kind, src_fmt, destination.kind, dst_fmt)
            plan["route"] = route
            if route.get("conversion_needed"):
                plan["format_conversion"] = {
                    "from": src_fmt,
                    "to": dst_fmt,
                    "supported": can_convert(src_fmt, dst_fmt),
                }
        except Exception as exc:
            logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)

    if columns:
        try:
            from services.mapping_pipeline import run_mapping_pipeline

            dest_cols = plan.get("destination", {}).get("columns") or []
            from services.data_profiler import source_types_are_authoritative
            from services.key_column_guard import with_key_flags

            preview = run_mapping_pipeline(
                columns,
                dest_cols,
                source_schemas=[
                    {"name": c, "inferred_type": schema.get(c, "VARCHAR"), "samples": []}
                    for c in columns
                ],
                target_schemas=with_key_flags(
                    [
                        {"name": c, "inferred_type": plan.get("destination", {}).get("schema", {}).get(c, "VARCHAR"), "samples": []}
                        for c in dest_cols
                    ],
                    plan.get("destination"),
                ) if dest_cols else None,
                file_format=src_fmt if source.kind == "file" else None,
                source_db_type=str(src_fmt or ""),  # D204: bind the source engine
                confidence_threshold=0.75,
                source_types_authoritative=source_types_are_authoritative(
                    source.kind or "", src_fmt or ""
                ),
            )
            plan["mapping_preview"] = preview["mappings"][:20]
            plan["mapping_agents"] = preview.get("agents_used", [])
        except Exception as exc:
            logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)

    return plan


def _operation(source_kind: str, dest_kind: str) -> str:
    if source_kind == "file" and dest_kind == "database":
        return "upload"
    if source_kind == "database" and dest_kind == "database":
        return "migration"
    if source_kind == "file" and dest_kind == "file_export":
        return "convert"
    if source_kind == "database" and dest_kind == "file_export":
        return "dump"
    return "transfer"
