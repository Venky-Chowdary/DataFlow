"""All-or-nothing pgvector overwrite for the document layout (D285 AC-2).

A pgvector overwrite empties the live table in place (``TRUNCATE`` on an
autocommit connection, ``table_manager.empty_existing_for_overwrite``) and the
document-layout writer (``connectors.pgvector_writer``) then commits once per
call. A run that failed on a later call left the earlier calls' documents in
the table and every previous one was gone. (The typed layout is driven as
PostgreSQL and already empties and loads in one transaction.)

The document-layout writer cannot share one transaction across calls: each
call creates its indexes on a connection of its own and verifies what it wrote
from another session, which only sees committed rows. So the previous rows are
kept aside in the same transaction that empties the table: one transaction
copies the rows server-side into ``<live>__df_bak`` (``CREATE TABLE ... AS
TABLE``), records in the backup table's comment the row count, a digest of the
rows, the owning job, the table's sequence positions and its embedding
fingerprint row (``_df_vector_collections``), and empties the live table with
``TRUNCATE`` (sequences continue: no ``RESTART IDENTITY``). The live table
itself stays — its indexes, constraints, grants, policies, triggers, comment
and owner are untouched, as the in-place overwrite always kept them. Readers
see the table empty, then filling call by call, until the run ends.

* restore (any failure, a failed verification included), in one transaction:
  the backup's rows are checked against the digest, the table's user triggers
  are suspended (the rows are put back, not inserted anew), the live table is
  emptied, the backup's rows are inserted back (identity values kept,
  generated columns recomputed), the count is checked, the sequences are set
  back to where they were, the fingerprint row is put back, the triggers are
  enabled again and the backup is dropped.
* discard (the run committed): the backup is dropped.

Refused before anything changes: a table larger than the copy limit (the
Weaviate / Qdrant limit), a login without CREATE on the schema (the copy is a
new table), a table whose row-level security hides rows from this login (the
copy would hold only the visible rows while TRUNCATE removes them all), and a
table with enabled user triggers this login cannot suspend (it does not own
it). Each suspended trigger is enabled again in the firing mode it had
(``ENABLE``, ``ENABLE ALWAYS``, ``ENABLE REPLICA``). A table under the backup
name without a record is not ours and is left alone; one whose owning job
still runs (or cannot be confirmed finished) is another run's; a complete one
is never settled automatically, whether next to the live table or without it
(the user may have dropped it on purpose): the error says what to run.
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
#: ``pg_trigger.tgenabled`` -> the ENABLE clause that sets it back.
_ENABLE_MODE = {"O": "", "A": "ALWAYS ", "R": "REPLICA "}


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
        """TRUNCATE, or DELETE where a foreign key refuses it; sequences continue."""
        from psycopg2 import sql

        cur.execute("SAVEPOINT df_overwrite_empty")
        try:
            cur.execute(sql.SQL("TRUNCATE TABLE {}").format(_ref(schema, name)))
        except Exception:  # noqa: BLE001 - a referencing foreign key: delete instead
            cur.execute("ROLLBACK TO SAVEPOINT df_overwrite_empty")
            cur.execute(sql.SQL("DELETE FROM {}").format(_ref(schema, name)))
        cur.execute("RELEASE SAVEPOINT df_overwrite_empty")

    @staticmethod
    def _digest(cur: Any, schema: str, name: str) -> str:
        """Row count and an order-independent digest of every row's text."""
        from psycopg2 import sql

        cur.execute(sql.SQL(
            "SELECT count(*), md5(coalesce(string_agg(h, '' ORDER BY h), '')) "
            "FROM (SELECT md5(t::text) AS h FROM {} t) d").format(_ref(schema, name)))
        count, digest = cur.fetchone()
        return f"{int(count)}:{digest}"

    @staticmethod
    def _sequences(cur: Any, schema: str, live: str) -> dict[str, list[Any]]:
        """``{sequence: [value, is_called]}`` for the table's serial / identity columns."""
        cur.execute(
            "SELECT q.seq, pg_sequence_last_value(q.seq::regclass), s.seqstart FROM ("
            "SELECT DISTINCT pg_get_serial_sequence(format('%%I.%%I', %s::text, %s::text), attname) AS seq "
            "FROM pg_attribute WHERE attrelid = format('%%I.%%I', %s::text, %s::text)::regclass "
            "AND attnum > 0 AND NOT attisdropped) q "
            "JOIN pg_sequence s ON s.seqrelid = q.seq::regclass WHERE q.seq IS NOT NULL",
            (schema, live, schema, live))
        return {str(seq): [int(start if last is None else last), last is not None]
                for seq, last, start in cur.fetchall()}

    @staticmethod
    def _user_triggers(cur: Any, schema: str, live: str) -> dict[str, str]:
        """``{trigger: firing mode}`` of the enabled user triggers (``O`` / ``A`` / ``R``)."""
        cur.execute(
            "SELECT tgname, tgenabled FROM pg_trigger WHERE tgrelid = format('%%I.%%I', %s::text, %s::text)::regclass "
            "AND NOT tgisinternal AND tgenabled <> 'D' ORDER BY tgname", (schema, live))
        return {str(r[0]): str(r[1]) for r in cur.fetchall()}

    def _refusal(self, cur: Any, schema: str, live: str) -> str:
        """Why this login cannot keep an exact copy of ``live`` aside ('' when it can)."""
        cur.execute(
            "SELECT has_schema_privilege(%s, 'CREATE'), c.relrowsecurity, c.relforcerowsecurity, "
            "pg_has_role(c.relowner, 'USAGE'), r.rolsuper OR r.rolbypassrls "
            "FROM pg_class c, pg_roles r WHERE c.oid = format('%%I.%%I', %s::text, %s::text)::regclass "
            "AND r.rolname = current_user", (schema, schema, live))
        can_create, rls, forced, owner, exempt = cur.fetchone()
        if not can_create:
            return (f"this login has no CREATE privilege on schema {schema!r}, and the overwrite "
                    "keeps the previous rows in a new table there until the run ends")
        if rls and not exempt and (forced or not owner):
            return ("row-level security on the table hides rows from this login, so a copy kept "
                    "aside would hold only the rows it can see while the overwrite removes them all")
        if self._user_triggers(cur, schema, live) and not (owner or exempt):
            return ("the table has triggers this login cannot suspend (it does not own the table), "
                    "so a failed run could not put the previous rows back without firing them")
        return ""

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
        if record.get("digest") and self._digest(cur, schema, backup) != record["digest"]:
            raise TableDropError(live, RuntimeError(
                f"the backup {backup} no longer matches the rows recorded when it was taken; "
                "it was not restored and was left in place for inspection"))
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
        # The rows go back as they were: the table's own triggers do not fire
        # on them (an audit trigger would log the restore as new inserts).
        triggers = self._user_triggers(cur, schema, live)
        for name in triggers:
            cur.execute(sql.SQL("ALTER TABLE {} DISABLE TRIGGER {}").format(
                _ref(schema, live), sql.Identifier(name)))
        self._empty(cur, schema, live)  # this run's partial replacement
        cur.execute(sql.SQL("INSERT INTO {} ({}){} SELECT {} FROM {}").format(
            _ref(schema, live), columns, override, columns, _ref(schema, backup)))
        for name, mode in triggers.items():  # each in the firing mode it had (F3)
            cur.execute(sql.SQL("ALTER TABLE {} ENABLE {}TRIGGER {}").format(
                _ref(schema, live), sql.SQL(_ENABLE_MODE.get(mode, "")), sql.Identifier(name)))
        want, got = int(record.get("count") or 0), self._count(cur, schema, live)
        if got != want:
            raise TableDropError(live, RuntimeError(
                f"restore put back {got} of {want} row(s); the backup {backup} was kept"))
        for seq, (last, called) in dict(record.get("sequences") or {}).items():
            cur.execute("SELECT setval(%s::regclass, %s, %s)", (seq, int(last), bool(called)))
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

        from connectors.table_manager import OverwriteRefused
        from connectors.vector_overwrite_set_aside import (
            _ambiguous,
            _current_job,
            _orphaned,
            _refuse_if_leased,
            _refuse_too_large,
            backup_max_objects,
        )

        schema_name = self._schema(cfg, schema)
        backup = pgvector_backup_name(table_name)

        def work(cur: Any) -> str | None:
            live_exists = self._exists(cur, schema_name, table_name)
            if self._exists(cur, schema_name, backup):
                record = self._record(cur, schema_name, backup)
                if record is None:
                    raise OverwriteRefused(table_name, (
                        f"Overwrite of {table_name!r} refused before anything was changed: a "
                        f"table named {backup!r} already exists and is not an overwrite backup. "
                        "Rename or drop it (after checking it holds nothing you need), then run again."))
                _refuse_if_leased(table_name, backup, [str(record.get("owner") or "")])
                if not live_exists:
                    raise _orphaned("pgvector", table_name, backup)
                raise _ambiguous("pgvector", table_name, backup)
            if not live_exists:
                return None
            why = self._refusal(cur, schema_name, table_name)
            if why:
                raise OverwriteRefused(table_name, (
                    f"Overwrite of {table_name!r} refused before anything was changed: {why}."))
            count, limit = self._count(cur, schema_name, table_name), backup_max_objects()
            if count > limit:
                raise _refuse_too_large("pgvector", table_name, count, limit)
            cur.execute(sql.SQL("CREATE TABLE {} AS TABLE {}").format(
                _ref(schema_name, backup), _ref(schema_name, table_name)))
            record = {"live": table_name, "count": count, "owner": _current_job()[1],
                      "digest": self._digest(cur, schema_name, backup),
                      "sequences": self._sequences(cur, schema_name, table_name),
                      "fingerprint": self._fingerprint(cur, schema_name, table_name)}
            cur.execute(sql.SQL("COMMENT ON TABLE {} IS %s").format(_ref(schema_name, backup)),
                        (_RECORD_PREFIX + json.dumps(record),))
            self._empty(cur, schema_name, table_name)
            return backup

        return self._transaction(cfg, work)

    def count(self, cfg: dict[str, Any], table_name: str) -> int | None:
        """Rows in the live table (``None``: no such table). Validate's cap check."""
        schema_name = self._schema(cfg, None)

        def work(cur: Any) -> int | None:
            if not self._exists(cur, schema_name, table_name):
                return None
            return self._count(cur, schema_name, table_name)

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
