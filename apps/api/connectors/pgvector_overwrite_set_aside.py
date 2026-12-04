"""All-or-nothing pgvector overwrite for the document layout (D285 AC-2).

A pgvector overwrite empties the live table in place (``TRUNCATE`` on an
autocommit connection, ``table_manager.empty_existing_for_overwrite``) and the
document-layout writer (``connectors.pgvector_writer``) then commits once per
call. A run that failed on a later call left the earlier calls' documents in
the table and every previous one was gone. (The typed layout is driven as
PostgreSQL and already empties and loads in one transaction.)

The pgvector writer cannot hold one transaction across calls, so the previous
rows are kept aside in the same transaction that empties the table: one
transaction copies the rows server-side into ``<live>__df_bak``
(``CREATE TABLE ... AS TABLE``), records the table's embedding fingerprint row
(``_df_vector_collections``) and the row count in the backup table's comment,
and empties the live table. The live table itself stays — its indexes,
constraints, grants, comment and owner are untouched, as the in-place
overwrite always kept them.

* restore (any failure, a failed verification included), in one transaction:
  the live table is emptied, the backup's rows are inserted back (identity
  values kept, generated columns recomputed), the count is checked, the
  fingerprint row is put back and the backup is dropped.
* discard (the run committed): the backup is dropped.

The copy doubles the table on disk while the run lasts, so it is bounded like
the Weaviate / Qdrant copies (``DATAFLOW_VECTOR_OVERWRITE_BACKUP_MAX_OBJECTS``):
a larger table is refused before anything changes. A backup left by a run that
died before settling is restored before a new overwrite starts; a table that
already has the backup name but carries no record is not ours, and the
overwrite is refused before anything changes.
"""

from __future__ import annotations

import hashlib
import json
import logging
from typing import Any

from connectors.table_manager import TableDropError

logger = logging.getLogger(__name__)

_SUFFIX = "__df_bak"
_RECORD_PREFIX = "dataflow:overwrite-backup:"
_SIDECAR = "_df_vector_collections"
_PG_IDENT_MAX = 63


def pgvector_backup_name(live: str) -> str:
    """``<live>__df_bak``, hashed down to PostgreSQL's 63-byte identifier limit."""
    name = f"{live}{_SUFFIX}"
    if len(name.encode()) <= _PG_IDENT_MAX:
        return name
    digest = hashlib.sha256(live.encode()).hexdigest()[:10]
    return f"{live.encode()[:40].decode(errors='ignore')}_{digest}{_SUFFIX}"


def _ref(schema: str, name: str) -> Any:
    from psycopg2 import sql

    return sql.SQL("{}.{}").format(sql.Identifier(schema), sql.Identifier(name))


class _Pgvector:
    @staticmethod
    def _connect(cfg: dict[str, Any]) -> Any:
        from connectors.postgresql_conn import get_connection

        conn = get_connection(
            host=cfg.get("host", "") or "127.0.0.1",
            port=int(cfg.get("port") or 5432),
            database=cfg.get("database", ""),
            username=cfg.get("username", ""),
            password=cfg.get("password", ""),
            connection_string=cfg.get("connection_string", ""),
            ssl=bool(cfg.get("ssl")),
        )
        conn.autocommit = False
        return conn

    @staticmethod
    def _schema(cfg: dict[str, Any], schema: str | None) -> str:
        return str(schema or cfg.get("schema") or "public")

    @staticmethod
    def _bound_lock_wait(cur: Any) -> None:
        from connectors.write_resilience import destination_lock_wait_seconds

        cur.execute("SELECT set_config('lock_timeout', %s, true)",
                    (f"{max(1, int(destination_lock_wait_seconds()))}s",))

    @staticmethod
    def _exists(cur: Any, schema: str, name: str) -> bool:
        cur.execute("SELECT to_regclass(format('%%I.%%I', %s::text, %s::text)) IS NOT NULL",
                    (schema, name))
        return bool(cur.fetchone()[0])

    def _record(self, cur: Any, schema: str, backup: str) -> dict[str, Any] | None:
        cur.execute("SELECT obj_description(format('%%I.%%I', %s::text, %s::text)::regclass, 'pg_class')",
                    (schema, backup))
        row = cur.fetchone()
        text = (row[0] if row else None) or ""
        if not text.startswith(_RECORD_PREFIX):
            return None
        try:
            record = json.loads(text[len(_RECORD_PREFIX):])
        except ValueError:
            return None
        return record if isinstance(record, dict) and record.get("live") else None

    @staticmethod
    def _count(cur: Any, schema: str, name: str) -> int:
        from psycopg2 import sql

        cur.execute(sql.SQL("SELECT count(*) FROM {}").format(_ref(schema, name)))
        return int(cur.fetchone()[0])

    @staticmethod
    def _empty(cur: Any, schema: str, name: str) -> None:
        """TRUNCATE, or DELETE where a foreign key refuses it (as the in-place overwrite does)."""
        from psycopg2 import sql

        cur.execute("SAVEPOINT df_overwrite_empty")
        try:
            cur.execute(sql.SQL("TRUNCATE TABLE {} RESTART IDENTITY").format(_ref(schema, name)))
        except Exception:  # noqa: BLE001 - a referencing foreign key: delete instead
            cur.execute("ROLLBACK TO SAVEPOINT df_overwrite_empty")
            cur.execute(sql.SQL("DELETE FROM {}").format(_ref(schema, name)))
        cur.execute("RELEASE SAVEPOINT df_overwrite_empty")

    def _fingerprint(self, cur: Any, schema: str, live: str) -> list[Any] | None:
        from psycopg2 import sql

        if not self._exists(cur, schema, _SIDECAR):
            return None
        cur.execute(sql.SQL("SELECT fingerprint::text, digest, status FROM {} WHERE table_name = %s")
                    .format(_ref(schema, _SIDECAR)), (live,))
        row = cur.fetchone()
        return list(row) if row else None

    def _put_fingerprint(self, cur: Any, schema: str, live: str, saved: list[Any] | None) -> None:
        from psycopg2 import sql

        if not self._exists(cur, schema, _SIDECAR):
            return
        sidecar = _ref(schema, _SIDECAR)
        cur.execute(sql.SQL("DELETE FROM {} WHERE table_name = %s").format(sidecar), (live,))
        if saved:
            cur.execute(sql.SQL("INSERT INTO {} (table_name, fingerprint, digest, status) "
                                "VALUES (%s, %s::jsonb, %s, %s)").format(sidecar), (live, *saved))

    def _put_back(self, cur: Any, schema: str, backup: str, record: dict[str, Any]) -> None:
        from psycopg2 import sql

        live = str(record["live"])
        if not self._exists(cur, schema, live):
            raise TableDropError(live, RuntimeError(
                f"the live table is missing; the backup {backup} was left in place"))
        cur.execute(
            "SELECT a.attname, a.attidentity <> '' FROM pg_attribute a "
            "WHERE a.attrelid = format('%%I.%%I', %s::text, %s::text)::regclass "
            "AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = '' "
            "AND a.attname IN (SELECT attname FROM pg_attribute WHERE attnum > 0 AND NOT attisdropped "
            "AND attrelid = format('%%I.%%I', %s::text, %s::text)::regclass) ORDER BY a.attnum",
            (schema, live, schema, backup))
        found = cur.fetchall()
        columns = sql.SQL(", ").join(sql.Identifier(str(r[0])) for r in found)
        override = sql.SQL(" OVERRIDING SYSTEM VALUE") if any(r[1] for r in found) else sql.SQL("")
        self._empty(cur, schema, live)  # this run's partial replacement
        cur.execute(sql.SQL("INSERT INTO {} ({}){} SELECT {} FROM {}").format(
            _ref(schema, live), columns, override, columns, _ref(schema, backup)))
        want, got = int(record.get("count") or 0), self._count(cur, schema, live)
        if got != want:
            raise TableDropError(live, RuntimeError(
                f"restore put back {got} of {want} row(s); the backup {backup} was kept"))
        self._put_fingerprint(cur, schema, live, record.get("fingerprint"))
        cur.execute(sql.SQL("DROP TABLE {}").format(_ref(schema, backup)))

    def _transaction(self, cfg: dict[str, Any], work: Any) -> Any:
        conn = self._connect(cfg)
        try:
            with conn.cursor() as cur:
                self._bound_lock_wait(cur)
                out = work(cur)
            conn.commit()
            return out
        except Exception:
            conn.rollback()  # nothing of this step stays
            raise
        finally:
            conn.close()

    def retire(
        self, cfg: dict[str, Any], table_name: str, schema: str | None, *, approved: bool = False
    ) -> str | None:
        from psycopg2 import sql

        from connectors.vector_overwrite_set_aside import _refuse_too_large, backup_max_objects

        schema_name = self._schema(cfg, schema)
        backup = pgvector_backup_name(table_name)

        def work(cur: Any) -> str | None:
            if self._exists(cur, schema_name, backup):
                record = self._record(cur, schema_name, backup)
                if record is None:
                    raise TableDropError(table_name, RuntimeError(
                        f"overwrite refused before anything was changed: a table named "
                        f"{backup!r} already exists and is not an overwrite backup"))
                self._put_back(cur, schema_name, backup, record)  # that run never committed
            if not self._exists(cur, schema_name, table_name):
                return None
            count, limit = self._count(cur, schema_name, table_name), backup_max_objects()
            if count > limit:
                raise _refuse_too_large("pgvector table", table_name, count, limit)
            cur.execute(sql.SQL("CREATE TABLE {} AS TABLE {}").format(
                _ref(schema_name, backup), _ref(schema_name, table_name)))
            record = {"live": table_name, "count": count,
                      "fingerprint": self._fingerprint(cur, schema_name, table_name)}
            cur.execute(sql.SQL("COMMENT ON TABLE {} IS %s").format(_ref(schema_name, backup)),
                        (_RECORD_PREFIX + json.dumps(record),))
            self._empty(cur, schema_name, table_name)
            return backup

        return self._transaction(cfg, work)

    def restore(self, cfg: dict[str, Any], table_name: str, backup: str, schema: str | None) -> None:
        schema_name = self._schema(cfg, schema)

        def work(cur: Any) -> None:
            if not self._exists(cur, schema_name, backup):
                raise TableDropError(table_name, RuntimeError(f"backup table {backup} is missing"))
            record = self._record(cur, schema_name, backup)
            if record is None:
                raise TableDropError(table_name, RuntimeError(
                    f"backup table {backup} has no overwrite record; it was left in place"))
            self._put_back(cur, schema_name, backup, record)

        self._transaction(cfg, work)

    def discard(self, cfg: dict[str, Any], table_name: str, backup: str, schema: str | None) -> None:
        from psycopg2 import sql

        schema_name = self._schema(cfg, schema)

        def work(cur: Any) -> None:
            if self._exists(cur, schema_name, backup) and self._record(cur, schema_name, backup):
                cur.execute(sql.SQL("DROP TABLE {}").format(_ref(schema_name, backup)))

        self._transaction(cfg, work)
