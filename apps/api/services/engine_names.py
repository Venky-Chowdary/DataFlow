"""Engine names as people read them ("PostgreSQL", not "postgresql").

Text an operator reads (progress lines, event logs) names the engine and the
database, never a host and port: the address is infrastructure detail, and an
event log is often pasted into tickets and screen shares (UX-34).
"""

from __future__ import annotations

_NAMES = {
    "postgresql": "PostgreSQL",
    "postgres": "PostgreSQL",
    "mysql": "MySQL",
    "mariadb": "MariaDB",
    "sqlserver": "SQL Server",
    "mssql": "SQL Server",
    "oracle": "Oracle",
    "mongodb": "MongoDB",
    "snowflake": "Snowflake",
    "bigquery": "BigQuery",
    "redshift": "Amazon Redshift",
    "sqlite": "SQLite",
    "duckdb": "DuckDB",
    "databricks": "Databricks",
    "clickhouse": "ClickHouse",
    "dynamodb": "DynamoDB",
    "elasticsearch": "Elasticsearch",
    "kafka": "Kafka",
    "redis": "Redis",
    "s3": "Amazon S3",
    "gcs": "Google Cloud Storage",
    "adls": "Azure Data Lake Storage",
}


def engine_display_name(engine: str | None) -> str:
    """The engine's product name; an unknown id is returned as given."""
    key = str(engine or "").strip().lower()
    return _NAMES.get(key, str(engine or "").strip())


#: File formats a destination writes, named as the thing that is written.
_FILE_FORMAT_NAMES = {
    "csv": "CSV file",
    "tsv": "TSV file",
    "json": "JSON file",
    "jsonl": "JSON Lines file",
    "ndjson": "JSON Lines file",
    "parquet": "Parquet file",
    "avro": "Avro file",
    "orc": "ORC file",
    "xlsx": "Excel workbook",
    "xls": "Excel workbook",
    "excel": "Excel workbook",
    "xml": "XML file",
    "yaml": "YAML file",
    "yml": "YAML file",
}


def destination_phrase(engine: str | None) -> str:
    """The destination as a sentence names it: "PostgreSQL", "the CSV file".

    A file destination's id is its format ("csv"), which no one reads as a
    place. An id that is neither a known engine nor a file format is "the
    destination", never the raw id.
    """
    key = str(engine or "").strip().lower()
    if key in _FILE_FORMAT_NAMES:
        return f"the {_FILE_FORMAT_NAMES[key]}"
    return _NAMES.get(key) or "the destination"
