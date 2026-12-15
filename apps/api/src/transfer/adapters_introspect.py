"""Destination/source schema introspection for the transfer adapters.

Extracted from ``src.transfer.adapters`` (Phase F8 size freeze) with no
behaviour change: the shape of a table is read from the destination catalog
first and only falls back to inference when the catalog cannot answer, so a
destination that exists is never described from source guesses. ``adapters``
re-exports these names, so no call site changes.
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)

def _columns_type_and_nullability(
    columns: list[dict[str, Any]],
) -> tuple[dict[str, str], dict[str, bool]]:
    """Split introspect column dicts into type map + nullable map."""
    types, nulls, _defaults, _ident, _gen, _coll = _columns_schema_meta(columns)
    return types, nulls


def _columns_schema_meta(
    columns: list[dict[str, Any]],
    *,
    physical_carriers: bool = False,
) -> tuple[
    dict[str, str],
    dict[str, bool],
    dict[str, str],
    list[str],
    list[str],
    dict[str, str],
]:
    """Type / nullability / defaults / identity / generated / collation maps."""
    types: dict[str, str] = {}
    nulls: dict[str, bool] = {}
    defaults: dict[str, str] = {}
    identity: list[str] = []
    generated: list[str] = []
    collations: dict[str, str] = {}
    for col in columns:
        name = col.get("name")
        if not name:
            continue
        key = str(name)
        types[key] = str(col.get("inferred_type") or "TEXT")
        # A destination is judged by what its DDL accepts. Sample-derived
        # narrowing (bare ``numeric`` measured as DECIMAL(7,6), ``text`` read
        # back as DATETIME/JSON) is evidence about the rows already there, and
        # presenting it as the sink's carrier makes Validate refuse a write the
        # column would take. The declared type is restored for that role.
        # ``logical_translated`` is the same problem from the other side: a
        # dialect whose catalog carrier was rewritten into DataFlow's neutral
        # vocabulary (BigQuery ``DATETIME`` → ``TIMESTAMP_NTZ``) reads as a
        # foreign spelling when graded against that dialect's own rules.
        if physical_carriers and (
            col.get("sample_refined")
            or col.get("decimal_capacity_measured")
            or col.get("logical_translated")
        ):
            declared = str(
                col.get("declared_type") or col.get("native_type") or ""
            ).strip()
            if declared:
                types[key] = declared
        if "nullable" in col:
            nulls[key] = bool(col["nullable"])
        dflt = col.get("default")
        if dflt is not None and str(dflt).strip() != "":
            defaults[key] = str(dflt)
        if col.get("is_identity"):
            identity.append(key)
        inferred_u = str(col.get("inferred_type") or "").upper()
        if "GENERATED ALWAYS" in inferred_u or str(col.get("generation") or "").lower() == "always":
            if key not in generated:
                generated.append(key)
        coll = str(col.get("collation") or "").strip()
        if coll:
            collations[key] = coll
    return types, nulls, defaults, identity, generated, collations


def _introspect_table_schema_rich(
    db_type: str,
    cfg: dict[str, Any],
    table: str,
    headers: list[str],
    records: list[dict] | None = None,
    *,
    strict_namespace: bool = False,
    physical_carriers: bool = False,
) -> tuple[dict[str, str], dict[str, bool], dict[str, Any]]:
    """Load column types + nullability + unique keys from INFORMATION_SCHEMA.

    ``physical_carriers`` asks for the catalog's declared carrier instead of the
    sample-narrowed logical type — the destination role, where the question is
    what the column will accept rather than what it currently holds.

    ``strict_namespace`` is required for destination probes so missing tables in
    the chosen DB/schema are not "healed" from another namespace on the host.
    Nullability feeds G3 NOT NULL contracts — never invent nullable=True when
    the catalog says otherwise.
    Third return value carries ``primary_key_columns`` / ``unique_keys`` when the
    catalog exposes them (PG/MySQL today), plus Property 6 defaults/identity.
    """
    empty_keys: dict[str, Any] = {
        "primary_key_columns": [],
        "primary_key_observed": False,
        "primary_key_error": "",
        "unique_keys": [],
        "defaults": {},
        "identity_columns": [],
        "generated_columns": [],
        "collations": {},
        "charsets": {},
        "physical_storage": None,
        "check_constraints_meta": None,
        "indexes_meta": None,
        "warnings": [],
    }

    def _keys_from_info(
        payload: dict[str, Any],
        *,
        defaults: dict[str, str] | None = None,
        identity_columns: list[str] | None = None,
        generated_columns: list[str] | None = None,
        collations: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        warnings = [str(w) for w in (payload.get("warnings") or []) if w]
        # Catalog message often carries the advisory-key honesty note when
        # ``warnings`` was folded into ``message`` by introspect.
        msg = str(payload.get("message") or "").strip()
        if msg and any(
            token in msg.lower()
            for token in ("not enforced", "informational", "advisory")
        ):
            if msg not in warnings:
                warnings.append(msg)
        charsets: dict[str, str] = {}
        unconstrained: list[str] = []
        for col in payload.get("columns") or []:
            if not isinstance(col, dict):
                continue
            if col.get("decimal_capacity_measured") and col.get("name"):
                unconstrained.append(str(col["name"]))
            name = str(col.get("name") or "").strip()
            cs = str(col.get("charset") or "").strip()
            if name and cs:
                charsets[name] = cs
        return {
            "primary_key_columns": list(payload.get("primary_key_columns") or []),
            "primary_key_observed": payload.get("primary_key_observed") is True,
            "primary_key_error": str(payload.get("primary_key_error") or ""),
            "unique_keys": list(payload.get("unique_keys") or []),
            "defaults": dict(defaults or {}),
            "identity_columns": list(identity_columns or []),
            "generated_columns": list(generated_columns or []),
            "collations": dict(collations or {}),
            "charsets": charsets,
            # Bare ``numeric`` columns whose type above is a measurement of
            # the rows present, not a declaration (D68).
            "unconstrained_decimals": unconstrained,
            "foreign_keys": list(payload.get("foreign_keys") or []),
            "check_constraints": list(payload.get("check_constraints") or []),
            # None when the dialect/probe never measured placement — the
            # certificate reports "unknown", never "no partitioning".
            "physical_storage": payload.get("physical_storage"),
            # None when the CHECK catalog was never read — the certificate says
            # "unmeasured", never "no CHECK constraints".
            "check_constraints_meta": payload.get("check_constraints_meta"),
            # None when the index catalog was never read — the certificate says
            # "unmeasured", never "no secondary indexes".
            "indexes_meta": payload.get("indexes_meta"),
            "warnings": warnings,
        }

    if db_type == "generic_sql":
        try:
            from connectors.generic_sql import introspect_table_schema

            info = introspect_table_schema(cfg, table)
            if info.get("ok") and info.get("columns"):
                types, nulls, defaults, ident, gen, coll = _columns_schema_meta(
                    info["columns"], physical_carriers=physical_carriers
                )
                return types, nulls, _keys_from_info(
                    info,
                    defaults=defaults,
                    identity_columns=ident,
                    generated_columns=gen,
                    collations=coll,
                )
        except Exception as exc:
            logger.debug("table schema introspection failed: %s", exc, exc_info=exc)

    from connectors.generic_sql import connection_options
    from services.dialect_profiles import schema_from_cfg
    from services.schema_introspect import introspect_schema, is_object_store_type

    info = introspect_schema(
        db_type,
        host=cfg.get("host", ""),
        port=int(
            cfg.get("port")
            or (
                3306
                if db_type == "mysql"
                else 1433
                if db_type == "sqlserver"
                else 1521
                if db_type == "oracle"
                else 5439
                if db_type == "redshift"
                else 5432
            )
        ),
        database=cfg.get("database", ""),
        username=cfg.get("username", ""),
        password=cfg.get("password", ""),
        schema=schema_from_cfg(db_type, cfg),
        connection_string=cfg.get("connection_string", ""),
        # Prefer connector ssl exactly as list/probe use it. Do not default True
        # when the key is missing — that caused managed vs local mismatch where
        # SHOW TABLES succeeded (ssl=False) but INFORMATION_SCHEMA failed (ssl=True),
        # leaving Map with "destination schema unavailable" for an existing table.
        ssl=bool(cfg.get("ssl", False)),
        warehouse=cfg.get("warehouse", ""),
        table=table,
        catalog_type=cfg.get("type", ""),
        auth_source=cfg.get("auth_source", ""),
        api_key=cfg.get("api_key", ""),
        role=str(cfg.get("role") or ""),
        auth_role=str(cfg.get("auth_role") or ""),
        private_key=str(cfg.get("private_key") or ""),
        strict_namespace=strict_namespace,
        introspect_purpose="destination" if physical_carriers else "",
        # Object stores dial the connector's endpoint/port from it (D142).
        reader_cfg=cfg if is_object_store_type(db_type) else None,
        # TLS / service-name / driver keywords the writer will use, and a
        # Kafka connector's SASL listener (D83).
        **connection_options(cfg),
    )
    if info.get("ok") and info.get("columns"):
        types, nulls, defaults, ident, gen, coll = _columns_schema_meta(
            info["columns"], physical_carriers=physical_carriers
        )
        return types, nulls, _keys_from_info(
            info,
            defaults=defaults,
            identity_columns=ident,
            generated_columns=gen,
            collations=coll,
        )

    if info.get("native_types_unavailable") or (db_type == "oracle" and not info.get("ok")):
        # D440: the Oracle catalog read did not finish (re-read once, within
        # budget, by the introspect) or never signed in. A run never types a
        # column from its values or from reflection in its place: it refuses,
        # in words that fit a run or a scheduled run (no plan to retry here).
        # Scoped to this table: on a multi-stream run, earlier streams may
        # already have landed (and are undone or kept by the run, not here).
        keys = dict(empty_keys)
        keys["probe_error"] = (
            f"{str(info.get('error') or 'Oracle column types were not read.').strip()} "
            f"No column was typed from sample values and no row of {table or 'this table'} "
            "was written from this read; run the transfer again once Oracle answers "
            "(a scheduled run tries again at its next run)."
        )
        keys["native_types_unavailable"] = True
        return {}, {}, keys

    # Retry once with flipped SSL when the first probe failed (common when the
    # connector ssl flag does not match the host's TLS requirement).
    if not info.get("ok") and db_type in (
        "postgresql",
        "redshift",
        "mysql",
        "sqlserver",
    ):
        flipped = not bool(cfg.get("ssl", False))
        info_retry = introspect_schema(
            db_type,
            host=cfg.get("host", ""),
            port=int(
                cfg.get("port")
                or (
                    3306
                    if db_type == "mysql"
                    else 1433
                    if db_type == "sqlserver"
                    else 1521
                    if db_type == "oracle"
                    else 5439
                    if db_type == "redshift"
                    else 5432
                )
            ),
            database=cfg.get("database", ""),
            username=cfg.get("username", ""),
            password=cfg.get("password", ""),
            schema=schema_from_cfg(db_type, cfg),
            connection_string=cfg.get("connection_string", ""),
            ssl=flipped,
            warehouse=cfg.get("warehouse", ""),
            table=table,
            catalog_type=cfg.get("type", ""),
            auth_source=cfg.get("auth_source", ""),
            api_key=cfg.get("api_key", ""),
            strict_namespace=strict_namespace,
            introspect_purpose="destination" if physical_carriers else "",
            **connection_options(cfg),
        )
        if info_retry.get("ok") and info_retry.get("columns"):
            types, nulls, defaults, ident, gen, coll = _columns_schema_meta(
                info_retry["columns"], physical_carriers=physical_carriers
            )
            return types, nulls, _keys_from_info(
                info_retry,
                defaults=defaults,
                identity_columns=ident,
                generated_columns=gen,
                collations=coll,
            )

    # Fallback: infer logical types from the sample records we already have in hand.
    # This is essential for schemaless sources (MongoDB, DynamoDB, Redis) whose
    # stored values may be strings but whose content is numeric, boolean, JSON, etc.
    keys = dict(empty_keys)
    if not info.get("ok"):
        err = str(info.get("error") or "").strip()
        if err:
            keys["probe_error"] = err
    if records:
        try:
            from services.file_parser import FileParser

            inferred = FileParser.infer_schema(records)
            if inferred:
                return {h: inferred.get(h, "TEXT") for h in headers}, {}, keys
        except Exception as exc:
            logger.debug("record schema inference failed: %s", exc, exc_info=exc)
    if headers:
        return {h: "TEXT" for h in headers}, {}, keys
    return {}, {}, keys


def source_schema_catalog_payload(
    db_type: str,
    columns: list[str],
    rich: tuple[dict[str, str], dict[str, bool], dict[str, Any]],
    *,
    fallback_types: dict[str, str] | None = None,
) -> dict[str, Any] | None:
    """Create-new fidelity catalog for one introspected source table.

    Every path that may CREATE the destination hands this to the writer, so
    keys, nullability and collation equality are planned by one owner. A
    path that omits it gets a types-only CREATE on the server default
    collation (D252: SQL Server CI_AS landed as MySQL utf8mb4_0900_ai_ci).
    """
    types, nulls, keys = rich
    if not (types or nulls or keys):
        return None
    from services.schema_fidelity import (
        build_catalog_from_introspect,
        catalog_to_payload,
    )

    return catalog_to_payload(
        build_catalog_from_introspect(
            dialect=db_type,
            columns=list(columns or []),
            column_types=types or dict(fallback_types or {}),
            nullable=nulls,
            keys=keys,
        )
    )


def _introspect_table_schema(
    db_type: str,
    cfg: dict[str, Any],
    table: str,
    headers: list[str],
    records: list[dict] | None = None,
    *,
    strict_namespace: bool = False,
) -> dict[str, str]:
    """Load column types from INFORMATION_SCHEMA or infer from sample records.

    A source whose native column types could not be read (D440) raises: the
    reader's caller refuses the run rather than classify from sample values.
    """
    types, _nulls, keys = _introspect_table_schema_rich(
        db_type,
        cfg,
        table,
        headers,
        records=records,
        strict_namespace=strict_namespace,
    )
    if keys.get("native_types_unavailable"):
        raise RuntimeError(str(keys.get("probe_error") or "native column types unread"))
    return types


def source_schema_catalog_for_endpoint(
    source: Any, columns: list[str], *, fallback_types: dict[str, str] | None = None
) -> dict[str, Any] | None:
    """The create-new fidelity catalog for a source endpoint, or None.

    The streaming path introspects the source once and hands the catalog to
    the writer; the buffered path (mirror / SCD2 since D250, and every
    non-streaming write) handed it nothing, so its CREATE TABLE took the
    destination's server default collation. Run 1 then passed and run 2
    refused DataFlow's own table as a collation collapse (D275).
    """
    from .connector_capabilities import resolve_driver_type, source_read_driver

    read_type = source_read_driver(resolve_driver_type(getattr(source, "format", "") or ""))
    table = str(getattr(source, "table", "") or "")
    try:
        from .adapters import resolve_connector_config

        cfg = resolve_connector_config(source) if table else {}
    except Exception as exc:  # noqa: BLE001 - a catalog is advisory; CREATE still runs
        logger.debug("source connector config for catalog failed: %s", exc, exc_info=exc)
        return None
    return source_schema_catalog_for_table(
        read_type, cfg, table, list(columns or []), fallback_types=fallback_types
    )


def source_schema_catalog_for_table(
    read_type: str,
    cfg: dict[str, Any],
    table: str,
    columns: list[str],
    *,
    fallback_types: dict[str, str] | None = None,
) -> dict[str, Any] | None:
    """The create-new fidelity catalog for one SQL source table, or None.

    One owner for every path that may CREATE the destination (streaming,
    buffered, CDC): a source that is not a SQL catalog, or cannot be
    introspected, yields None and the writer reports a types-only CREATE.
    """
    if read_type not in _CATALOG_SOURCE_TYPES or not (table or "").strip():
        return None
    try:
        rich = _introspect_table_schema_rich(read_type, cfg, table, list(columns or []))
        return source_schema_catalog_payload(
            read_type, list(columns or []), rich, fallback_types=fallback_types
        )
    except Exception as exc:  # noqa: BLE001 - a catalog is advisory; CREATE still runs
        logger.debug("source schema catalog failed: %s", exc, exc_info=exc)
        return None


#: Sources whose catalog the rich introspection reads (the streaming path's set).
_CATALOG_SOURCE_TYPES: frozenset[str] = frozenset({
    "postgresql", "redshift", "mysql", "snowflake", "sqlserver", "oracle",
    "sqlite", "generic_sql", "bigquery", "databricks",
})
