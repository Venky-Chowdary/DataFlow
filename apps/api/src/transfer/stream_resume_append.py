"""How a resumed append re-applies the rows it committed past its checkpoint.

A pass killed after a batch committed and before its checkpoint saved leaves
rows the checkpoint does not name; the resume re-reads them. On a destination
that enforces the key, the resume re-applies them by key (an upsert converges
on the stored copy). That is wrong on a table that does not enforce the key,
which is what an append creates (owner decision R6: append keeps every
version): the upsert needs a UNIQUE index, so the writer either failed
creating one over a key that already repeats, leaving the batch half-loaded,
or created it silently — reversing R6 for that table — and collapsed earlier
versions of the re-applied keys into one row (QA re-review: 20 rows became 10).

There, the resume stays an insert and never merges: each chunk this job
already committed is skipped through the job's own write ledger
(``connectors.write_resilience``: the ledger row commits in the same
transaction as the chunk's rows), and the ledger also records the identity
digest of the rows each chunk held, so a re-read chunk is skipped only when it
is the same rows. A chunk whose rows changed since (the source moved under the
resume) refuses before anything is written. A destination whose key cannot be
read refuses as well, with the remedy, and the table is left untouched.
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger("src.transfer.stream")

RESUME_REFUSED = (
    "This resumed append cannot prove which rows its interrupted pass already "
    "committed{why}, so it stops before writing anything; the destination is "
    "unchanged. To finish the load: rebuild the table with full_refresh_overwrite, "
    "or remove the rows this job wrote and run it again as a new job. An append keeps "
    "every version of a key, so it never merges them to make a replay idempotent."
)


def destination_enforces_key(dest_type: str, dest_cfg: Any, table: str, key_cols: Any) -> bool | None:
    """Whether the destination has a PRIMARY KEY or UNIQUE key on exactly ``key_cols``."""
    from .adapters import _introspect_table_schema_rich

    want = {str(c).lower() for c in (key_cols or [])}
    if not want:
        return False
    try:
        _types, _nulls, keys = _introspect_table_schema_rich(
            dest_type, dict(dest_cfg or {}), table, [], strict_namespace=True
        )
    except Exception:  # noqa: BLE001 - unknown is not "enforced"
        logger.warning("resume: destination key unread for %s", table, exc_info=True)
        return None
    if {str(c).lower() for c in keys.get("primary_key_columns") or []} == want:
        return True
    for uk in keys.get("unique_keys") or []:
        cols = uk.get("columns") if isinstance(uk, dict) else uk
        if {str(c).lower() for c in cols or []} == want and not (
            isinstance(uk, dict) and (uk.get("expression") or uk.get("filter_predicate"))
        ):
            return True
    return False


def ledger_only_resume(
    *, effective_sync: str, dest_type: str, dest_cfg: Any, table: str, key_cols: Any, job_id: Any,
    checkpoint: Any = None,
) -> bool:
    """True: a resumed keyed append re-applies through the write ledger as an insert.

    Only for an append into a destination that does not enforce the key (an
    upsert there would need a UNIQUE index and would collapse versions). Raises
    with the remedy when that cannot be done safely.
    """
    from services.replay_safety import destination_has_chunk_ledger
    from services.sync_cursor import is_append_sync

    if not key_cols or not is_append_sync(str(effective_sync or "")):
        return False
    enforced = destination_enforces_key(dest_type, dest_cfg, table, key_cols)
    if enforced is None:
        raise ValueError(RESUME_REFUSED.format(why=" (the destination's key could not be read)"))
    if enforced:
        return False
    if not str(job_id or "").strip() or not destination_has_chunk_ledger(dest_type):
        raise ValueError(RESUME_REFUSED.format(why=" (this destination keeps no write ledger)"))
    prove_ledger_covers_resume(dest_type, dest_cfg, table, str(job_id), checkpoint)
    mark_ledger_only(str(job_id))
    return True


def prove_ledger_covers_resume(
    dest_type: str, dest_cfg: Any, table: str, job_id: str, checkpoint: Any
) -> None:
    """The ledger can vouch for every chunk the interrupted pass committed, or refuse.

    An absent ledger is not "nothing committed": a generic SQL writer that could
    not create it writes on without one (``ledger_unavailable``), and its
    committed chunks would be inserted again. So the resume needs the first
    pass's own record that every chunk was ledgered (the checkpoint), this job's
    rows in the ledger, and, on MySQL, a transactional table (the ledger row
    commits with the chunk's rows only in one transaction).
    """
    if checkpoint is not None and getattr(checkpoint, "write_ledger_unavailable", False):
        raise ValueError(RESUME_REFUSED.format(
            why=" (the destination could not keep its write ledger while it wrote)"))
    if str(dest_type or "").lower() in {"mysql", "mariadb"}:
        engine = mysql_table_engine(dict(dest_cfg or {}), table)
        if engine is None or engine.lower() not in _TRANSACTIONAL_MYSQL:
            raise ValueError(RESUME_REFUSED.format(
                why=f" (table '{table}' uses the {engine or 'unknown'} storage engine, which "
                    "cannot commit the write ledger in the same transaction as the rows)"))
    keys = ledger_batch_keys(dest_type, dict(dest_cfg or {}), job_id, "")
    if keys is None:
        raise ValueError(RESUME_REFUSED.format(why=" (its write ledger could not be read)"))
    if not keys:
        raise ValueError(RESUME_REFUSED.format(
            why=" (its write ledger holds no record of the chunks it committed)"))


_TRANSACTIONAL_MYSQL = frozenset({"innodb", "xtradb", "rocksdb", "tokudb"})


def mysql_table_engine(cfg: dict[str, Any], table: str) -> str | None:
    """The MySQL / MariaDB storage engine of ``table``, or ``None`` when unread."""
    try:
        from connectors.mysql_conn import get_connection
        from connectors.write_resilience import close_quietly

        conn = get_connection(
            host=cfg.get("host", ""), port=int(cfg.get("port") or 3306),
            database=cfg.get("database", ""), username=cfg.get("username", ""),
            password=cfg.get("password", ""), connection_string=cfg.get("connection_string", ""),
            ssl=bool(cfg.get("ssl", False)),
        )
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT engine FROM information_schema.tables "
                    "WHERE table_schema = DATABASE() AND table_name = %s", (table,))
                row = cur.fetchone()
            return str(row[0]) if row and row[0] else None
        finally:
            close_quietly(conn)
    except Exception:  # noqa: BLE001 - unread refuses the resume
        logger.warning("resume: storage engine of %s unread", table, exc_info=True)
        return None


def refuse_buffered_append_resume(
    *, effective_sync: str, dest_type: str, dest_cfg: Any, table: str, key_cols: Any,
) -> None:
    """The buffered path re-applies the whole population: never on a keyless-unique append."""
    from services.sync_cursor import is_append_sync

    if not key_cols or not is_append_sync(str(effective_sync or "")):
        return
    enforced = destination_enforces_key(dest_type, dest_cfg, table, key_cols)
    if enforced is not True:
        raise ValueError(RESUME_REFUSED.format(
            why=" (the destination does not enforce the key, so re-applying the rows would "
                "store them again or merge versions)"))


def resume_insert_keeps_versions(run: Any, table: str, checkpoint: Any = None) -> bool:
    """The streaming database path's call of :func:`ledger_only_resume`."""
    if not ledger_only_resume(
        effective_sync=str(run.cfg.effective_sync or ""), dest_type=run.cfg.dest_type,
        dest_cfg=run.cfg.dest_cfg, table=table, key_cols=run.cfg.pk_target_cols,
        job_id=run.cfg.job_id, checkpoint=checkpoint,
    ):
        return False
    run.cfg.resume_ledger_only = True  # resume_state caps the commit-safe replay the same way
    return True


#: Jobs whose resumed pass re-applies through the ledger only (no upsert), and
#: whether a chunk with no ledger entry has been seen yet (past that, the
#: interrupted pass committed nothing more, so the lookup stops).
_LEDGER_ONLY: dict[str, bool] = {}


def mark_ledger_only(job_id: str) -> None:
    if len(_LEDGER_ONLY) > 512:
        _LEDGER_ONLY.pop(next(iter(_LEDGER_ONLY)))
    _LEDGER_ONLY[str(job_id)] = False


def append_batch_digest(write_mode: str, sync_mode: str, headers: Any, rows: Any) -> str | None:
    """A short digest of the rows an append insert batch holds, for its ledger key.

    Computed on every append insert batch, not only on a resume: the resume can
    only compare a re-read chunk with the digest the first pass recorded. The
    cost is one SHA-256 pass over the batch's cell text (the stream already
    fingerprints each written row for Gate-8, of the same order).
    """
    from services.sync_cursor import is_append_sync

    if str(write_mode or "") != "insert" or not is_append_sync(str(sync_mode or "")):
        return None
    import hashlib

    h = hashlib.sha256()
    h.update("\x1f".join(str(c) for c in headers or []).encode("utf-8", "surrogatepass"))
    for row in rows or []:
        h.update(b"\x1e")
        h.update("\x1f".join("\x00" if v is None else str(v) for v in row).encode(
            "utf-8", "surrogatepass"))
    return "r" + h.hexdigest()[:16]


def refuse_changed_committed_chunk(
    dest_type: str, cfg: dict[str, Any], job_id: Any, table: str, chunk_idx: int,
    digest: str | None,
) -> None:
    """In a ledger-only resume: a chunk committed with other rows refuses before writing."""
    job = str(job_id or "")
    if job not in _LEDGER_ONLY or _LEDGER_ONLY[job] or digest is None:
        return
    from connectors.write_resilience import build_write_batch_key

    mine = build_write_batch_key(table_name=table, file_batch_idx=chunk_idx, extra=digest)
    prefix = build_write_batch_key(table_name=table, file_batch_idx=chunk_idx) + ":"
    keys = ledger_batch_keys(dest_type, cfg, job, prefix)
    if keys is None:
        raise ValueError(RESUME_REFUSED.format(why=" (its write ledger could not be read)"))
    if not keys:
        _LEDGER_ONLY[job] = True  # past the rows the interrupted pass committed
        return
    if mine not in keys:
        raise ValueError(RESUME_REFUSED.format(
            why=f" (chunk {chunk_idx} now holds other rows than the ones it committed: "
                "the source changed under the resume)"))


def ledger_batch_keys(dest_type: str, cfg: dict[str, Any], job_id: str, prefix: str) -> set[str] | None:
    """Ledger batch keys of ``job_id`` starting with ``prefix``; ``None`` when unreadable."""
    from connectors.write_resilience import LEDGER_TABLE

    dest = str(dest_type or "").lower()
    like = prefix.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
    try:
        if dest in {"postgresql", "redshift", "mysql"}:
            if dest == "mysql":
                from connectors.mysql_conn import get_connection
            else:
                from connectors.postgresql_conn import get_connection
            conn = get_connection(
                host=cfg.get("host", ""),
                port=int(cfg.get("port") or (3306 if dest == "mysql" else 5432)),
                database=cfg.get("database", ""), username=cfg.get("username", ""),
                password=cfg.get("password", ""),
                connection_string=cfg.get("connection_string", ""),
                ssl=bool(cfg.get("ssl", False)),
            )
            try:
                with conn.cursor() as cur:
                    if dest == "mysql":
                        cur.execute(
                            "SELECT COUNT(*) FROM information_schema.tables "
                            "WHERE table_schema = DATABASE() AND table_name = %s", (LEDGER_TABLE,))
                        if not int(cur.fetchone()[0]):
                            return set()
                        from connectors.sql_identifiers import quote_sql_identifier

                        cur.execute(
                            "SELECT batch_key FROM " + quote_sql_identifier(LEDGER_TABLE, "`")
                            + " WHERE job_id = %s AND batch_key LIKE %s", (job_id, like))
                    else:
                        from services.dialect_profiles import default_schema_for

                        schema = cfg.get("schema") or default_schema_for(dest) or "public"
                        from connectors.sql_identifiers import pg_regclass_literal

                        cur.execute("SELECT to_regclass(%s)",
                                    (pg_regclass_literal(str(schema), LEDGER_TABLE),))
                        if cur.fetchone()[0] is None:
                            return set()
                        from psycopg2 import sql

                        cur.execute(
                            sql.SQL("SELECT batch_key FROM {}.{} WHERE job_id = %s AND batch_key LIKE %s")
                            .format(sql.Identifier(str(schema)), sql.Identifier(LEDGER_TABLE)),
                            (job_id, like))
                    return {str(r[0]) for r in cur.fetchall()}
            finally:
                from connectors.write_resilience import close_quietly

                close_quietly(conn)
        import sqlalchemy as sa

        from connectors.generic_sql import _engine, _schema_name
        from connectors.write_resilience import sqlalchemy_ledger_table
        from services.engine_pool import release_engine

        if dest == "sqlite":
            url = str(cfg.get("connection_string") or "")
            if not url.startswith("sqlite"):
                url = f"sqlite:///{cfg.get('database') or cfg.get('path') or ''}"
            engine = sa.create_engine(url)
            schema = None
        else:
            engine = _engine({**cfg, "type": dest})
            schema = _schema_name({**cfg, "type": dest}) or None
        try:
            table = sqlalchemy_ledger_table(sa.MetaData(), schema)
            with engine.connect() as conn:
                if not sa.inspect(conn).has_table(LEDGER_TABLE, schema=schema):
                    return set()
                rows = conn.execute(
                    sa.select(table.c.batch_key).where(
                        table.c.job_id == job_id, table.c.batch_key.like(like, escape="\\"))
                ).fetchall()
            return {str(r[0]) for r in rows}
        finally:
            if dest == "sqlite":
                engine.dispose()
            else:
                release_engine(engine)
    except Exception:  # noqa: BLE001 - an unread ledger refuses the resume
        logger.warning("resume: write ledger unread for job %s", job_id, exc_info=True)
        return None


def resume_append_guard(request: Any, effective_sync: str, key_cols: Any) -> None:
    """The buffered engine path's call of :func:`refuse_buffered_append_resume`."""
    from services.sync_cursor import is_append_sync

    if not is_append_sync(str(effective_sync or "")):
        return
    from .adapters import resolve_connector_config
    from .stream import _source_name, resolve_dest_table

    dest = request.destination
    cfg = dict(resolve_connector_config(dest) or {})
    dest_type = str(cfg.get("type") or getattr(dest, "format", "") or "")
    refuse_buffered_append_resume(
        effective_sync=effective_sync, dest_type=dest_type, dest_cfg=cfg,
        table=resolve_dest_table(dest_type, dest, _source_name(request.source)), key_cols=key_cols,
    )
