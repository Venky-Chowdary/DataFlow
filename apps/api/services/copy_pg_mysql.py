"""PostgreSQL COPY text → MySQL STRICT LOAD DATA (cross-engine bulk).

Same-engine PG→PG already uses binary COPY in ``copy_fast_path``. Cross-engine
cannot use that wire. This path streams ``COPY (SELECT …) TO STDOUT`` text
(tab / ``\\N``) into ``LOAD DATA LOCAL INFILE`` under STRICT sql_mode.

Python never materializes a row. Dest ``COUNT(*)`` in the same operator
proof must equal the source snapshot count. Warning/Error from LOAD DATA
rolls the destination back and raises — never silent coerce.

Large tables overlap COPY and LOAD DATA on a FIFO where the host has one,
and spill to a file where it does not (Windows).
A mapped single PK is the dest-COUNT proof (integer: Spark-style min/max
cuts; else ``percentile_disc``). An **empty** dest COPYs by ``ctid`` heap
page ranges (sequential I/O). A **non-empty** dest resumes by PK range
(skip a complete range; append declines a partial range; overwrite may DELETE+reload). No mapped single PK: ctid COPY
and total dest COUNT only. Workers share ``pg_export_snapshot()``. A
missed PK range fails dest COUNT.

PK partitions are a restartable job: a range whose dest COUNT already
equals the source snapshot is skipped; a partial range is deleted and
reloaded; a disjoint range may LOAD into a dest that already holds other
keys. ctid shards still refuse non-empty append (cannot COUNT dest by
ctid). Failure in PK mode leaves dest for resume — it does not TRUNCATE
completed ranges.

Declines (row path keeps quarantine): transforms that change values, jsonb,
bytea, timestamptz, arrays, non-empty ctid append, missing local_infile.
"""

from __future__ import annotations

import logging
import os
import threading
from typing import Any, Callable

from services.brand_env import getenv_brand
from services.code_crosswalk import declared_crosswalk
from services.mapping_constraints import is_intentional_omit
from services.copy_fast_path import (
    occupied_pk_range_action,
    FastPathResult,
    FastPathUnavailable,
    plan_fast_path_create,
    settle_fast_path_create_on,
    _quote,
    _table_ref,
    stream_between_cursors,
)
from services.engine_checksum import _NO_OP_TYPE_TRANSFORMS

from services.copy_range_proof import range_keys_match
from services.tracing import thread_in_context
from services.copy_sql_pairs import (
    integer_pk_cuts,
    key_ranges_from_cuts,
    mysql_pk_range_clause,
    mysql_ident as _mysql_ident,
    mysql_write_conn as _mysql_connect,
    pg_write_conn as _pg_connect,
    pk_range_predicate,
    plan_pk_range_partitions,
)  # noqa: E402

logger = logging.getLogger(__name__)

_SAFE_PG_BASES = frozenset({
    "SMALLINT",
    "INT2",
    "INTEGER",
    "INT",
    "INT4",
    "BIGINT",
    "INT8",
    "NUMERIC",
    "DECIMAL",
    "REAL",
    "FLOAT4",
    "DOUBLE",
    "FLOAT8",
    "FLOAT",
    "VARCHAR",
    "CHARACTER VARYING",
    "CHAR",
    "CHARACTER",
    "BPCHAR",
    "TEXT",
    "CITEXT",
    "DATE",
    "TIMESTAMP",
    "DATETIME",
    "BOOLEAN",
    "BOOL",
})

_PIPE_CHUNK = 1 << 22
_MAX_WORKERS = 32
_MAX_PARTITIONS = 32
_AUTO_PARALLEL_ROWS = 50_000
_PARALLEL_8_ROWS = 1_000_000
_TARGET_ROWS_PER_PARTITION = 1_000_000
_INTEGER_PK_BASES = frozenset({
    "SMALLINT",
    "INT2",
    "INTEGER",
    "INT",
    "INT4",
    "BIGINT",
    "INT8",
})


def _pg_base(declared: str) -> str:
    from connectors.sql_temporal import sql_base_type

    return sql_base_type(declared)


def mapping_is_plain_carry(mappings: list[dict]) -> tuple[bool, str]:
    if not mappings:
        return False, "no mappings"
    for item in mappings:
        if is_intentional_omit(item):
            return False, "mapping explicitly omits a source column"
        transform = str(item.get("transform") or "none").strip().lower()
        if transform not in _NO_OP_TYPE_TRANSFORMS:
            return False, f"transform {transform!r} changes values"
        if declared_crosswalk(item):
            return False, "code crosswalk rewrites values"
        if item.get("rule_contracts"):
            return False, "rule contracts quarantine rows"
        source = str(item.get("source") or "").strip()
        target = str(item.get("target") or "").strip()
        if not source or not target:
            return False, "mapping missing source/target"
    return True, ""


def pg_type_is_load_safe(declared: str) -> bool:
    raw = (declared or "").strip().upper()
    if not raw or "[" in raw or raw.endswith("[]"):
        return False
    base = _pg_base(declared)
    if base in {"BYTEA", "JSON", "JSONB", "TIMESTAMPTZ", "VECTOR", "UUID", "XML"}:
        return False
    if "TIME ZONE" in raw and "WITHOUT" not in raw:
        return False
    return base in _SAFE_PG_BASES or raw.split("(")[0].strip() in _SAFE_PG_BASES


def heap_page_ranges(relpages: int, workers: int) -> list[tuple[int, int | None]]:
    """Disjoint ``[lo, hi)`` heap page ranges. Last shard is unbounded (``hi=None``)."""
    pages = max(int(relpages or 0), 0)
    n = max(1, min(int(workers or 1), _MAX_WORKERS))
    if pages <= 1:
        return [(0, None)]
    n = min(n, pages)
    size = max(pages // n, 1)
    ranges: list[tuple[int, int | None]] = []
    lo = 0
    for i in range(n):
        if i == n - 1:
            ranges.append((lo, None))
            break
        hi = lo + size
        ranges.append((lo, hi))
        lo = hi
    return ranges


def ctid_predicate(lo_page: int, hi_page: int | None) -> str:
    """Heap-page filter. Empty string means the whole table (one worker)."""
    if lo_page <= 0 and hi_page is None:
        return ""
    if hi_page is None:
        return f"ctid >= '({int(lo_page)},1)'::tid"
    if lo_page <= 0:
        return f"ctid < '({int(hi_page)},1)'::tid"
    return (
        f"ctid >= '({int(lo_page)},1)'::tid AND ctid < '({int(hi_page)},1)'::tid"
    )


def mapped_single_pk(
    source_pk_columns: list[str],
    pairs: list[tuple[str, str]],
) -> tuple[str, str] | None:
    """``(source_pk, dest_pk)`` when exactly one source PK column is mapped."""
    pks = [str(c) for c in (source_pk_columns or []) if str(c).strip()]
    if len(pks) != 1:
        return None
    want = pks[0].lower()
    for source_col, dest_col in pairs:
        if source_col.lower() == want:
            return source_col, dest_col
    return None


def pg_mysql_copy_workers(source_count: int) -> int:
    """Operator cap. ``auto`` uses 4 workers at ≥50k and 8 at ≥1M."""
    raw = (getenv_brand("PG_MYSQL_COPY_WORKERS", "auto") or "auto").strip().lower()
    cpus = os.cpu_count() or 4
    if raw in {"auto", ""}:
        n = int(source_count or 0)
        if n >= _PARALLEL_8_ROWS:
            return min(8, cpus)
        if n >= _AUTO_PARALLEL_ROWS:
            return min(4, cpus)
        return 1
    try:
        return max(1, min(int(raw), _MAX_WORKERS))
    except ValueError:
        return 1


def pg_mysql_copy_partitions(source_count: int, workers: int) -> int:
    """How many PK ranges to plan. At ≥1M, ~1M rows each, capped at 32.

    Waves of ``workers`` run those ranges. More partitions than CPUs is how a
    200M table becomes a resume-granular job on a 4-core box.
    """
    w = max(1, int(workers or 1))
    n = int(source_count or 0)
    if w <= 1:
        return 1
    if n >= _TARGET_ROWS_PER_PARTITION:
        aimed = max(w, n // _TARGET_ROWS_PER_PARTITION)
        return max(1, min(_MAX_PARTITIONS, aimed))
    return min(w, _MAX_PARTITIONS)


def fetch_integer_pk_cuts(
    cur: Any, source_ref: str, pk_ident: str, workers: int
) -> list[int]:
    n = max(int(workers or 1), 1)
    if n <= 1:
        return []
    cur.execute(
        f"SELECT min({pk_ident}), max({pk_ident}) "  # nosec B608
        f"FROM {source_ref} WHERE {pk_ident} IS NOT NULL"
    )
    row = cur.fetchone()
    if not row or row[0] is None or row[1] is None:
        return []
    return integer_pk_cuts(int(row[0]), int(row[1]), n)


def _pg_quoted_literal(cur: Any, value: Any) -> str:
    quoted = cur.mogrify("%s", (value,))
    if isinstance(quoted, bytes):
        return quoted.decode()
    return str(quoted)


def _mysql_range_count(
    cur: Any,
    table_q: str,
    dest_ident: str,
    part: dict[str, Any],
) -> int:
    clause, params = mysql_pk_range_clause(
        dest_ident,
        part.get("lo"),
        part.get("hi"),
        null_shard=bool(part.get("null_shard")),
    )
    cur.execute(
        f"SELECT COUNT(*) FROM {table_q} WHERE {clause}",  # nosec B608
        params,
    )
    return int(cur.fetchone()[0])


def _delete_mysql_range(
    cur: Any,
    table_q: str,
    dest_ident: str,
    part: dict[str, Any],
) -> None:
    clause, params = mysql_pk_range_clause(
        dest_ident,
        part.get("lo"),
        part.get("hi"),
        null_shard=bool(part.get("null_shard")),
    )
    cur.execute(
        f"DELETE FROM {table_q} WHERE {clause}",  # nosec B608
        params,
    )


def fetch_pk_interior_cuts(
    cur: Any, source_ref: str, pk_ident: str, workers: int
) -> list[Any]:
    n = max(int(workers or 1), 1)
    if n <= 1:
        return []
    # Fractions are computed from worker count, not user input.
    frac_sql = ",".join(f"{i / n:.10g}" for i in range(1, n))
    cur.execute(
        f"SELECT percentile_disc(ARRAY[{frac_sql}]::double precision[]) "  # nosec B608
        f"WITHIN GROUP (ORDER BY {pk_ident}) FROM {source_ref}"  # nosec B608
    )
    row = cur.fetchone()
    raw = row[0] if row else None
    if raw is None:
        return []
    if isinstance(raw, (list, tuple)):
        return list(raw)
    text = str(raw).strip()
    if text.startswith("{") and text.endswith("}"):
        inner = text[1:-1]
        if not inner:
            return []
        return [part.strip() for part in inner.split(",") if part.strip()]
    return [raw]


def _jsonable_bound(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    return str(value)


def _pg_copy_select_expr(column: str, declared: str) -> str:
    """Project a PG column as MySQL LOAD DATA text (bool → 0/1)."""
    ident = _quote(column)
    base = _pg_base(declared)
    if base in {"BOOLEAN", "BOOL"}:
        return f"CASE WHEN {ident} THEN 1 WHEN NOT {ident} THEN 0 ELSE NULL END"
    return ident


def _mysql_create_sql(
    table: str,
    pairs: list[tuple[str, str]],
    mysql_ddls: list[str],
    primary_key: list[str],
) -> str:
    # DATA-17: every MySQL fast path (PG, MySQL, Mongo, S3, ...) creates its
    # table here. A CREATE MySQL would refuse (1117/1118) goes to the row
    # writer, which refuses it in plain words before any DDL runs.
    from services.mysql_row_limits import mysql_create_limit_refusal

    if mysql_create_limit_refusal(
        [target for _source, target in pairs], mysql_ddls, key_cols=primary_key, table=table
    ):
        raise FastPathUnavailable(
            "MySQL would refuse this CREATE TABLE (row size or column count); "
            "the row writer refuses it before any DDL"
        )
    create = plan_fast_path_create(
        dest_dialect="mysql", pairs=pairs, ddls=mysql_ddls, primary_key=primary_key,
        dest_table=table,
    )
    cols: list[str] = []
    for (_source, target), ddl in zip(pairs, mysql_ddls):
        cols.append(f"{_mysql_ident(target)} {ddl}{create.column_suffix(target)}")
    if create.plan is not None:
        cols.extend(create.table_constraints)
    elif create.primary_key:
        pk_sql = ", ".join(_mysql_ident(c) for c in create.primary_key)
        cols.append(f"PRIMARY KEY ({pk_sql})")
    suffix = f" {create.create_suffix}" if create.create_suffix else ""
    # 'dataflow:managed' matches the row-writer's marker on tables it creates
    # (connectors/mysql_writer.py): the D101 upsert gate uses it to tell a
    # DataFlow-created table — where index DDL is already disclosed — from an
    # operator-owned one. COPY-path creates must stamp it too or a later
    # keyed upsert/quarantine replay on a table we made fails the gate.
    from services.brand import new_marker_comment

    return (
        f"CREATE TABLE {_mysql_ident(table)} ({', '.join(cols)}){suffix} "
        f"COMMENT='{new_marker_comment(table)}'"
    )


def _copy_select_sql(select_list: str, source_ref: str, predicate: str) -> str:
    where = f" WHERE {predicate}" if predicate else ""
    return (
        f"COPY (SELECT {select_list} FROM {source_ref}{where}) "  # nosec B608
        "TO STDOUT WITH (FORMAT text, DELIMITER E'\\t', NULL '\\N')"
    )


def _fifo_copy_into_mysql(
    src_cur: Any,
    dst_cur: Any,
    *,
    copy_sql: str,
    table_q: str,
    columns: list[str],
) -> None:
    """Overlap PG COPY writes with MySQL LOCAL INFILE reads. No full tempfile."""
    from connectors.mysql_load_data import (
        apply_mysql_bulk_load_session,
        fetch_load_data_warnings,
        execute_load_data_local,
        restore_mysql_bulk_load_session,
    )

    def _produce(path: str) -> None:
        from services.cancel_check import copy_expert_keeping_cancel

        with open(path, "wb", buffering=_PIPE_CHUNK) as writer:
            # D102: poll the job's cancel probe on every COPY write block.
            copy_expert_keeping_cancel(src_cur, copy_sql, writer, poll=True)

    def _consume(path: str) -> None:
        # MySQL: unique/FK checks off. MariaDB 10.6+: both stay on, because
        # off+off into this new empty table starts InnoDB's bulk insert mode,
        # which hangs the server when anyone counts the table meanwhile.
        apply_mysql_bulk_load_session(dst_cur)
        try:
            # D102: refuse to start the one-statement LOAD after a cancel.
            from services.cancel_check import cancel_checkpoint

            cancel_checkpoint()
            execute_load_data_local(
                dst_cur,
                path=path,
                table_q=table_q,
                columns=columns,
            )
            # Read before the session restore below: its SET statements
            # replace this cursor's result set (E1-018).
            blocked = fetch_load_data_warnings(dst_cur)
        finally:
            restore_mysql_bulk_load_session(dst_cur)
        if blocked:
            raise FastPathUnavailable(f"LOAD DATA warnings: {blocked[0]}")
        # D302: the caller commits right after this returns. A cancel that
        # landed while the LOAD sat behind a destination lock (the producer
        # blocked on the pipe, polling nothing) is the run's outcome, not a
        # load to commit.
        from services.cancel_check import poll_cancel

        poll_cancel()

    src_conn = getattr(src_cur, "connection", None)

    def _stop_source_copy() -> None:
        # PQcancel is thread-safe: a COPY waiting inside libpq for the next
        # source rows returns (and leaves libpq) instead of holding the pump.
        # Never at the same moment as the D302 watch's close (one lock).
        if src_conn is not None:
            from services.source_read_cancel import cancel_connection

            cancel_connection(src_conn)

    stream_between_cursors(
        prefix="df_pg_mysql_",
        producer=_produce,
        consumer=_consume,
        abort_producer=_stop_source_copy,
    )


def _heap_relpages(cur: Any, schema: str, table: str) -> int:
    cur.execute(
        """
        SELECT c.relpages
        FROM pg_catalog.pg_class c
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = %s AND c.relname = %s
        """,
        (schema or "public", table),
    )
    row = cur.fetchone()
    return int(row[0] or 0) if row else 0


def _run_shard(
    *,
    source_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    snapshot_id: str,
    copy_sql: str,
    table_q: str,
    columns: list[str],
) -> None:
    from connectors.mysql_load_data import mysql_load_data_session_ready

    from services.source_read_cancel import (
        as_cancel,
        close_connection,
        settle_watch,
        start_watch,
    )

    src = _pg_connect(source_cfg)
    dst = _mysql_connect(dest_cfg)
    # D302: a cancel ends this shard's snapshot session even while its LOAD
    # is stalled on the destination and nothing on this thread can poll.
    watch = start_watch(src)
    try:
        src.autocommit = False
        with src.cursor() as src_cur, dst.cursor() as dst_cur:
            src_cur.execute(
                "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"
            )
            src_cur.execute("SET TRANSACTION SNAPSHOT %s", (snapshot_id,))
            ready, why = mysql_load_data_session_ready(dst_cur, dst)
            if not ready:
                raise FastPathUnavailable(why)
            _fifo_copy_into_mysql(
                src_cur,
                dst_cur,
                copy_sql=copy_sql,
                table_q=table_q,
                columns=columns,
            )
            # No abort may start once the destination commits (D302).
            settle_watch(watch)
            dst.commit()
            # The rows have landed; ending the read-only snapshot cannot undo
            # them, so a failure here is not this shard's outcome.
            _end_source_read(src)
    except Exception as exc:
        try:
            dst.rollback()
        except Exception:
            logger.debug("shard mysql rollback skipped", exc_info=True)
        err = as_cancel(watch, exc)
        if err is not exc:
            raise err from exc
        raise
    finally:
        if watch is not None:
            watch.stop()
        # Through the libpq gate: after a destination failure the pump may
        # still be inside PQgetCopyData on this session.
        close_connection(src)
        try:
            dst.close()
        except Exception:
            logger.debug("shard mysql close skipped", exc_info=True)


def _launch_copy_shards(
    *,
    copy_sqls: list[str],
    src_cur: Any,
    dst_cur: Any,
    dest_conn: Any,
    source_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    snapshot_id: str,
    table_q: str,
    target_cols: list[str],
    max_parallel: int = 1,
    before_commit: Callable[[], None] | None = None,
) -> None:
    """Run the COPY shards; the one-COPY path commits ``dest_conn`` itself.

    ``before_commit`` runs right before that commit (the coordinator settles
    its D302 cancel watch there). Shard waves each settle their own.
    """
    from services.cancel_check import poll_cancel

    if not copy_sqls:
        return
    if len(copy_sqls) == 1:
        _fifo_copy_into_mysql(
            src_cur,
            dst_cur,
            copy_sql=copy_sqls[0],
            table_q=table_q,
            columns=target_cols,
        )
        if before_commit is not None:
            before_commit()
        dest_conn.commit()
        return
    parallel = max(1, min(int(max_parallel or len(copy_sqls)), _MAX_WORKERS))
    errors: list[BaseException] = []
    for offset in range(0, len(copy_sqls), parallel):
        # A cancel between waves starts no further shard (each would open a
        # session, import the snapshot and begin a LOAD only to be cancelled).
        poll_cancel()
        batch = copy_sqls[offset:offset + parallel]
        threads: list[threading.Thread] = []
        for sql in batch:
            # Each shard's FIFO producer polls the job's cancel probe (D168).
            t = thread_in_context(
                _shard_thread,
                kwargs={
                    "source_cfg": source_cfg,
                    "dest_cfg": dest_cfg,
                    "snapshot_id": snapshot_id,
                    "copy_sql": sql,
                    "table_q": table_q,
                    "columns": target_cols,
                    "errors": errors,
                },
                daemon=True,
            )
            threads.append(t)
            t.start()
        for t in threads:
            t.join()
        if errors:
            raise errors[0]


def _drop_run_table(dest_conn: Any, table_q: str, *, staged: bool) -> bool:
    """Drop a table this run created (a stage or a new destination) after a failure.

    A DROP that fails leaves a table nothing else will remove (a stage's name
    is random per run): say so at warning and record its name on the job, so
    it can be cleaned up. Returns whether it was dropped.
    """
    from services.cancel_check import note_on_job

    try:
        with dest_conn.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS {table_q}")  # nosec B608
        dest_conn.commit()
        return True
    except Exception as exc:  # noqa: BLE001 - the run's own failure is the outcome
        name = table_q.strip("`").replace("``", "`")
        kind = "staging table" if staged else "destination table created by this run"
        logger.warning("could not drop the %s %s after the copy failed: %s", kind, name, exc)
        note_on_job(
            {"orphaned_tables_note": (
                f"The {kind} {name} could not be dropped after this run stopped; "
                "it is left in the destination database and can be dropped by hand."
            )},
            append={"orphaned_tables": name},
        )
        return False


def _end_source_read(conn: Any) -> None:
    """Commit the read-only source snapshot after the rows landed; never raises."""
    if conn is None or getattr(conn, "closed", 0):
        return  # a D302 cancel already ended it on the server
    try:
        conn.commit()
    except Exception as exc:  # noqa: BLE001 - the write is committed already
        logger.warning("ending the source snapshot after the load failed: %s", exc)


def copy_postgres_to_mysql(
    *,
    source_cfg: dict[str, Any],
    source_schema: str,
    source_table: str,
    dest_cfg: dict[str, Any],
    dest_table: str,
    pairs: list[tuple[str, str]],
    mysql_ddls: list[str],
    replace_destination: bool,
    source_where: str = "",
) -> FastPathResult:
    """COPY text from PostgreSQL into MySQL LOAD DATA. Dest COUNT is the proof.

    ``source_where`` is a pre-quoted SQL fragment (incremental cursor predicate).
    When set, COUNT and COPY use that filter, dest-occupied PK skip is disabled,
    and the load is a single shard — PK-ranging a filtered subset would miss
    rows whose keys sit outside the planned ranges.
    """
    if not pairs or len(pairs) != len(mysql_ddls):
        raise FastPathUnavailable("column list / DDL mismatch")

    from connectors.mysql_load_data import mysql_load_data_session_ready
    from connectors.write_resilience import is_public_proxy_host
    from services.copy_fast_path import source_column_types, source_table_shape

    if is_public_proxy_host(dest_cfg.get("host") or "") or is_public_proxy_host(
        dest_cfg.get("connection_string") or ""
    ):
        raise FastPathUnavailable("public proxy: LOCAL INFILE not assumed")

    source_cols = [p[0] for p in pairs]
    target_cols = [p[1] for p in pairs]
    source_ref = _table_ref(source_schema, source_table)
    table_q = _mysql_ident(dest_table)

    from services.cancel_check import poll_cancel
    from services.source_read_cancel import (
        as_cancel,
        close_connection,
        settle_watch,
        start_watch,
        stop_watch,
    )

    source_conn = _pg_connect(source_cfg)
    dest_conn = _mysql_connect(dest_cfg)
    # D302: the run's snapshot session holds AccessShareLock on the source and
    # pins its xmin until the read is over. A cancel must end it within the
    # 5 s budget even while a LOAD is stalled on the destination (the FIFO
    # producer is then blocked on the pipe and polls nothing).
    watch = start_watch(source_conn)
    #: The watch whose abort means "this run was cancelled". Cleared once the
    #: rows have landed: a later error is not a cancel, and a later cancel is
    #: the engine's "cancel landed after the write" with the exact count.
    cancel_watch = watch
    swap_at_end = False
    swapped = False
    created_here = False
    existed_before = False
    reset_empty_dest_on_failure = False
    preserve_dest_on_failure = False
    try:
        source_conn.autocommit = False
        with source_conn.cursor() as src_cur, dest_conn.cursor() as dst_cur:
            src_cur.execute(
                "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"
            )
            live = source_column_types(
                src_cur, source_schema, source_table, source_cols
            )
            live_l = {k.lower(): v for k, v in live.items()}
            for col in source_cols:
                declared = live_l.get(col.lower())
                if not declared:
                    raise FastPathUnavailable(f"source column {col!r} absent")
                if not pg_type_is_load_safe(declared):
                    raise FastPathUnavailable(
                        f"source column {col!r} type {declared} is not LOAD DATA safe"
                    )
            shape = source_table_shape(
                src_cur, source_schema, source_table, source_cols
            )
            pk_map = mapped_single_pk(list(shape.primary_key or []), pairs)
            ready, why = mysql_load_data_session_ready(dst_cur, dest_conn)
            if not ready:
                raise FastPathUnavailable(why)

            dst_cur.execute(
                "SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = DATABASE() AND table_name = %s LIMIT 1",
                (dest_table,),
            )
            exists = dst_cur.fetchone() is not None
            existed_before = bool(exists)
            dest_occupied = False
            swap_at_end = False
            swap_dest_q = table_q
            if replace_destination and exists:
                # C03/X-OW2 — stage the overwrite, one atomic RENAME swap at
                # the commit boundary; a DROP-first left the destination
                # absent for the whole run (MySQL auto-commits DDL).
                from services.dest_overwrite_swap import (
                mysql_overwrite_trash_name,
                mysql_staged_overwrite_name,
            )

                stage_table = mysql_staged_overwrite_name(dest_table)
                swap_trash_table = mysql_overwrite_trash_name(dest_table)
                table_q = _mysql_ident(stage_table)
                dest_table = stage_table
                swap_at_end = True
                exists = False
            if exists:
                dst_cur.execute(f"SELECT COUNT(*) FROM {table_q}")  # nosec B608
                dest_occupied = int(dst_cur.fetchone()[0]) > 0
                reset_empty_dest_on_failure = not dest_occupied
                if dest_occupied and pk_map is None:
                    raise FastPathUnavailable(
                        "append into non-empty MySQL dest stays on the row path "
                        "(ctid shards cannot prove dest COUNT per range)"
                    )
            else:
                pk = [
                    rename
                    for src_pk in shape.primary_key
                    for src_col, rename in pairs
                    if src_col.lower() == src_pk.lower()
                ]
                create_sql = _mysql_create_sql(dest_table, pairs, mysql_ddls, pk)
                dst_cur.execute(create_sql)  # nosec B608
                settle_fast_path_create_on(
                    dst_cur, dest_dialect="mysql", dest_table=dest_table
                )
                created_here = True
                dest_conn.commit()

            cursor_where = (source_where or "").strip()
            where_sql = f" WHERE {cursor_where}" if cursor_where else ""
            src_cur.execute(f"SELECT COUNT(*) FROM {source_ref}{where_sql}")  # nosec B608
            source_count = int(src_cur.fetchone()[0])
            src_cur.execute("SELECT pg_export_snapshot()")
            snapshot_id = str(src_cur.fetchone()[0])
            workers = 1 if cursor_where else pg_mysql_copy_workers(source_count)
            n_parts = 1 if cursor_where else pg_mysql_copy_partitions(source_count, workers)
            select_list = ", ".join(
                _pg_copy_select_expr(col, live_l[col.lower()]) for col in source_cols
            )
            copy_sqls: list[str] = []
            partitions: list[dict[str, Any]] = []
            shard_mode = "ctid"
            copy_split = "ctid"

            if cursor_where:
                if dest_occupied:
                    raise FastPathUnavailable(
                        "filtered COPY into occupied dest stays on the incremental staging path"
                    )
                shard_mode = "cursor"
                copy_split = "cursor"
                copy_sqls = [
                    _copy_select_sql(select_list, source_ref, cursor_where)
                ]
                partitions = [{
                    "lo": None,
                    "hi": None,
                    "null_shard": False,
                    "source_count": source_count,
                    "predicate": cursor_where,
                    "action": "load",
                }]
            elif pk_map is not None:
                src_pk, dest_pk = pk_map
                src_ident = _quote(src_pk)
                shard_mode = "pk"
                preserve_dest_on_failure = True
                if n_parts <= 1:
                    cuts: list[Any] = []
                else:
                    pk_declared = live_l.get(src_pk.lower()) or ""
                    if _pg_base(pk_declared) in _INTEGER_PK_BASES:
                        cuts = fetch_integer_pk_cuts(
                            src_cur, source_ref, src_ident, n_parts
                        )
                    else:
                        cuts = fetch_pk_interior_cuts(
                            src_cur, source_ref, src_ident, n_parts
                        )

                def _pg_pred(lo: Any, hi: Any) -> str:
                    lo_sql = (
                        _pg_quoted_literal(src_cur, lo) if lo is not None else None
                    )
                    hi_sql = (
                        _pg_quoted_literal(src_cur, hi) if hi is not None else None
                    )
                    return pk_range_predicate(src_ident, lo_sql, hi_sql)

                partitions = plan_pk_range_partitions(
                    src_cur, source_ref, src_ident, cuts, source_count, _pg_pred
                )
                for part in partitions:
                    part["dest_pk"] = dest_pk
                dest_ident = _mysql_ident(dest_pk)
                if dest_occupied:
                    copy_split = "pk"
                    dest_conn.commit()
                    for part in partitions:
                        already = _mysql_range_count(
                            dst_cur, table_q, dest_ident, part
                        )
                        expected = int(part["source_count"])
                        # A count is not identity: skip only a range that holds this
                        # source range's keys (append of N new keys into N rows).
                        if already == expected and range_keys_match(
                            src_dialect="postgresql", src_cur=src_cur, src_ref=source_ref, src_ident=src_ident,
                            dst_dialect="mysql", dst_cur=dst_cur, dst_ref=table_q, dst_ident=dest_ident,
                            part=part,
                        ):
                            part["action"] = "skip"
                            part["dest_count"] = already
                        elif already == 0:
                            part["action"] = "load"
                        else:
                            occupied_pk_range_action(
                                already, expected, replace_destination=replace_destination,
                                keys_proven=False,
                            )
                            _delete_mysql_range(
                                dst_cur, table_q, dest_ident, part
                            )
                            part["action"] = "reload"
                    dest_conn.commit()
                    copy_sqls = [
                        _copy_select_sql(
                            select_list, source_ref, str(p.get("predicate") or "")
                        )
                        for p in partitions
                        if p.get("action") in {"load", "reload"}
                    ]
                else:
                    # Sequential heap COPY; PK ranges are dest-COUNT proof only.
                    copy_split = "ctid"
                    relpages = _heap_relpages(src_cur, source_schema, source_table)
                    page_ranges = heap_page_ranges(relpages, workers)
                    copy_sqls = [
                        _copy_select_sql(
                            select_list, source_ref, ctid_predicate(*lo_hi)
                        )
                        for lo_hi in page_ranges
                    ]
            else:
                if dest_occupied:
                    raise FastPathUnavailable(
                        "append into non-empty MySQL dest stays on the row path"
                    )
                relpages = _heap_relpages(src_cur, source_schema, source_table)
                page_ranges = heap_page_ranges(relpages, workers)
                copy_sqls = [
                    _copy_select_sql(
                        select_list, source_ref, ctid_predicate(*lo_hi)
                    )
                    for lo_hi in page_ranges
                ]

            _launch_copy_shards(
                copy_sqls=copy_sqls,
                src_cur=src_cur,
                dst_cur=dst_cur,
                dest_conn=dest_conn,
                source_cfg=source_cfg,
                dest_cfg=dest_cfg,
                snapshot_id=snapshot_id,
                table_q=table_q,
                target_cols=target_cols,
                max_parallel=workers,
                # One COPY: settle right before its destination commit.
                before_commit=lambda: settle_watch(watch),
            )
            # Every shard has committed (or the one COPY has, after settling):
            # the read is over. Stop the watch without raising (a cancel that
            # ended only the coordinator's idle snapshot after the shards
            # landed is a cancel after the write) and end the snapshot now,
            # before the destination-side proofs.
            stop_watch(watch)
            cancel_watch = None
            _end_source_read(source_conn)

            def _stage_cancel_point() -> None:
                # Overwrite: the rows are still only in the run's private
                # stage; the live table is untouched until the publish below.
                # A cancel here drops the stage (except branch) and nothing
                # lands. Without a stage the rows are live already: a cancel
                # from here on is the engine's "landed before the cancel".
                if swap_at_end:
                    poll_cancel()

            _stage_cancel_point()
            dst_cur.execute(f"SELECT COUNT(*) FROM {table_q}")  # nosec B608
            dest_count = int(dst_cur.fetchone()[0])
            if dest_count != source_count:
                raise ValueError(
                    "PG→MySQL COPY refused: dest COUNT(*) "
                    f"{dest_count} != source snapshot {source_count}"
                )
            if shard_mode == "pk" and pk_map is not None:
                dest_ident = _mysql_ident(pk_map[1])
                dest_conn.commit()
                for part in partitions:
                    _stage_cancel_point()
                    dest_part = _mysql_range_count(
                        dst_cur, table_q, dest_ident, part
                    )
                    part["dest_count"] = dest_part
                    if dest_part != int(part["source_count"]):
                        raise ValueError(
                            "PK range dest COUNT "
                            f"{dest_part} != source {part['source_count']} "
                            f"(lo={part['lo']!r} hi={part['hi']!r})"
                        )
            if swap_at_end:
                from services.dest_overwrite_swap import mysql_swap_staged_dest

                # Last point a cancel keeps the live table as it was. The
                # publish is one transaction (DELETE + INSERT ... SELECT, then
                # COMMIT): once it starts it lands whole or rolls back whole.
                _stage_cancel_point()
                mysql_swap_staged_dest(
                    dst_cur,
                    dest_q=swap_dest_q,
                    staging_q=table_q,
                    trash_q=_mysql_ident(swap_trash_table),
                )
                swapped = True
            dest_conn.commit()
            proof = f"dest_count:{dest_count}"
            partition_proof = [
                {
                    "lo": _jsonable_bound(p.get("lo")),
                    "hi": _jsonable_bound(p.get("hi")),
                    "null_shard": bool(p.get("null_shard")),
                    "source_count": int(p["source_count"]),
                    "dest_count": int(p.get("dest_count") or 0),
                    "action": str(p.get("action") or "load"),
                }
                for p in partitions
            ]
            skipped = sum(1 for p in partitions if p.get("action") == "skip")
            proof_scope = (
                "filtered_dest_count_equals_source_snapshot"
                if cursor_where
                else (
                    "partition_dest_count_equals_source_snapshot"
                    if partition_proof
                    else "dest_count_equals_source_snapshot_count"
                )
            )
            return FastPathResult(
                rows_copied=dest_count,
                source_rows=source_count,
                source_checksum=proof,
                target_rows=dest_count,
                target_checksum=proof,
                source_snapshot={
                    "pg_snapshot": snapshot_id,
                    "copy_workers": workers,
                    "copy_partitions": max(len(partitions), len(copy_sqls)),
                    "partitions_skipped": skipped,
                    "partitions_loaded": len(copy_sqls),
                    "shard_mode": shard_mode,
                    "copy_split": copy_split,
                    "partition_proof": partition_proof,
                    "source_where": bool(cursor_where),
                },
                proof_scope=proof_scope,
            )
    except Exception as exc:
        err = as_cancel(cancel_watch, exc)
        # A staged overwrite's table is run-scoped (random name) and never
        # resumed: keeping it "for resume" only orphaned a df_ow_* copy of the
        # whole load beside the untouched destination.
        staged = swap_at_end and not swapped
        if preserve_dest_on_failure and not staged:
            if err is not exc:
                raise err from exc
            raise
        if created_here:
            _drop_run_table(dest_conn, table_q, staged=staged)
        elif existed_before and reset_empty_dest_on_failure:
            try:
                with dest_conn.cursor() as cur:
                    cur.execute(f"TRUNCATE TABLE {table_q}")  # nosec B608
                dest_conn.commit()
            except Exception:
                logger.debug("dest truncate after copy failure skipped", exc_info=True)
        if err is not exc:
            raise err from exc
        raise
    finally:
        if watch is not None:
            watch.stop()
        close_connection(source_conn)
        try:
            dest_conn.close()
        except Exception:
            logger.debug("mysql dest close skipped", exc_info=True)


def _shard_thread(
    *,
    source_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    snapshot_id: str,
    copy_sql: str,
    table_q: str,
    columns: list[str],
    errors: list[BaseException],
) -> None:
    try:
        _run_shard(
            source_cfg=source_cfg,
            dest_cfg=dest_cfg,
            snapshot_id=snapshot_id,
            copy_sql=copy_sql,
            table_q=table_q,
            columns=columns,
        )
    except BaseException as exc:  # noqa: BLE001 — collected; coordinator fails closed
        errors.append(exc)
