"""Shared preflight constants."""

from __future__ import annotations

# Canonical schemaless engines (after alias normalize).
SCHEMALESS_DESTS: frozenset[str] = frozenset({"mongodb", "dynamodb", "redis"})

# Product catalog / vendor aliases that must resolve to SCHEMALESS_DESTS.
# Kept local so package-only preflight does not soft-miss documentdb/firestore.
_SCHEMALESS_ALIAS_TO_CANON: dict[str, str] = {
    "mongo": "mongodb",
    "mongodb": "mongodb",
    "documentdb": "mongodb",
    "document_db": "mongodb",
    "cosmos": "mongodb",
    "cosmos-mongodb": "mongodb",
    "cosmos_mongodb": "mongodb",
    "cosmosdb": "mongodb",
    "firestore": "mongodb",
    "dynamodb": "dynamodb",
    "amazon_dynamodb": "dynamodb",
    "redis": "redis",
    "redis-kv": "redis",
    "redis_kv": "redis",
}


def schemaless_dest_canonical(db_type: str | None) -> str:
    """Normalize destination kind for schemaless membership checks."""
    db = (db_type or "").strip().lower()
    if not db:
        return ""
    if db in _SCHEMALESS_ALIAS_TO_CANON:
        return _SCHEMALESS_ALIAS_TO_CANON[db]
    # Prefer type_system SSOT when hosted (covers future aliases).
    try:
        from services.type_system import _normalize_dest_db

        return _normalize_dest_db(db)
    except ImportError:
        return db


def is_schemaless_dest(db_type: str | None) -> bool:
    """True when destination is a document/KV store without relational DDL contract."""
    return schemaless_dest_canonical(db_type) in SCHEMALESS_DESTS


# Object stores create a missing key with PutObject / storage.objects.create.
# ``can_create_table`` on these engines is bucket or container CREATE, which a
# writer does not need when the bucket already exists and object write is proven.
_OBJECT_STORE_PUT_KINDS: frozenset[str] = frozenset(
    {
        "s3",
        "amazon_s3",
        "aws_s3",
        "minio",
        "wasabi",
        "backblaze_b2",
        "digitalocean_spaces",
        "cloudflare_r2",
        "alibaba_oss",
        "alibaba_cloud_object_storage",
        "s3_compatible",
        "gcs",
        "google_cloud_storage",
        "google_gcs",
        "adls",
        "adls_gen2",
        "azure_blob",
        "azure_blob_storage",
        "azure_data_lake",
        "azure_data_lake_storage",
        "object_store",
    }
)


def object_store_put_creates_key(db_type: str | None) -> bool:
    """True when a missing destination object is created by PUT, not CREATE TABLE."""
    kind = (db_type or "").strip().lower().replace("-", "_").replace(" ", "_")
    return kind in _OBJECT_STORE_PUT_KINDS


# Destinations whose write permission is not an SQL INSERT grant: their G2
# remediation must name their own permission model (API key, ACL, role), never
# "INSERT privilege" (DW-D445).
_NON_SQL_WRITE_KINDS: frozenset[str] = frozenset(
    {
        "mongodb", "mongo", "documentdb", "cosmosdb", "firestore",
        "dynamodb", "amazon_dynamodb", "redis", "valkey", "keydb", "dragonfly",
        "elasticsearch", "opensearch", "kafka", "confluent_kafka", "amazon_msk",
        "redpanda", "neo4j", "sftp", "iceberg", "apache_iceberg",
        "qdrant", "weaviate", "pinecone", "milvus",
    }
)


def non_sql_write_kind(db_type: str | None) -> bool:
    """True when the destination's write permission is not an SQL grant."""
    kind = (db_type or "").strip().lower().replace("-", "_").replace(" ", "_")
    return kind in _NON_SQL_WRITE_KINDS or kind in _OBJECT_STORE_PUT_KINDS
