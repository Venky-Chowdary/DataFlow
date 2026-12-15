"""Server-to-server COPY for routes whose types are proven identical.

The per-row Python path costs about 3,200 rows/sec on a box where a raw
``COPY`` between two PostgreSQL tables sustains 553,000. A 50M-row table — an
ordinary first customer table for a migration — is the difference between four
hours and three minutes. Profiling put the cost in per-cell work: mapping,
transform resolution, quarantine checks and fingerprinting, all of which exist
to reconcile two *different* type systems.

When the two sides declare the same type for every mapped column, none of that
work can change a value, so none of it needs to run. This path streams
``COPY (SELECT …) TO STDOUT (FORMAT binary)`` straight into
``COPY … FROM STDIN (FORMAT binary)`` and the rows never become Python objects.

Binary format is deliberate: it is PostgreSQL's own on-the-wire representation,
so an identical type on both ends round-trips without a text rendering in
between. Text format would reintroduce exactly the parse-and-render step this
path exists to remove, and with it every locale, precision and escaping question
that step brings.

**Proof.** Skipping per-row work also skips per-row fingerprints, so the run
would have no evidence at all unless the proof moves with it. The source digest
is therefore computed *inside the same transaction* that feeds the COPY. That is
not an optimization but the correctness argument: a digest taken afterwards on a
fresh connection sees rows written after the snapshot began and reports a
mismatch on a transfer that was right. Under ``REPEATABLE READ`` the digest and
the copied rows are the same population by construction.

The path declines rather than guesses. Anything it cannot prove — a differing
type, a transform, a filter, a non-PostgreSQL end — falls back to the row path,
which knows how to reconcile those cases.

**Structure travels too.** A copy that moved only values would hand back a table
that enforces fewer rules than its source. The primary key, nullability and
defaults are applied at CREATE; secondary indexes — including the UNIQUE ones
that are data-integrity guarantees, not optimisations — are reproduced after the
bulk load, when building each index once over the finished population is both
faster and safer than maintaining it per COPYed row. An index this path cannot
reproduce identically (an expression index, a filtered predicate it cannot
prove equivalent) declines the whole route rather than shipping a destination
that quietly enforces a different rule.
"""

from __future__ import annotations

import logging
import os
import re
import tempfile
import threading
import time
from collections.abc import Callable
from contextvars import ContextVar, Token
from typing import Any, NamedTuple

from services.brand_env import getenv_brand
from services.tracing import thread_in_context

from services.copy_range_proof import range_keys_match  # noqa: E402

logger = logging.getLogger(__name__)

#: Pipe buffer between the two COPY cursors. Large enough that the reader is not
#: woken per row, small enough that a stalled destination applies backpressure to
#: the source instead of buffering a whole table in memory.
_PIPE_CHUNK = 1 << 22
_COPY_DECLINE: ContextVar[list[str] | None] = ContextVar("df_copy_decline", default=None)


class FastPathResult(NamedTuple):
    """What the copy moved, and the evidence that it arrived intact."""

    rows_copied: int
    source_rows: int
    source_checksum: str
    target_rows: int
    target_checksum: str
    #: Evidence for the snapshot the read ran under. The digest is only
    #: comparable because the rows came from this snapshot, so the claim travels
    #: with the result rather than being asserted about it.
    source_snapshot: dict[str, Any] = {}
    #: Secondary indexes reproduced on the destination after the bulk load. A
    #: value copy that left these behind would hand back a table that enforces
    #: fewer rules and reads more slowly than its source, so they travel with the
    #: result the same way the primary key and defaults do.
    indexes_carried: tuple[str, ...] = ()
    #: What the checksum proves. Mapped column values, not triggers, RLS,
    #: unmapped columns, or destination objects this path declined.
    proof_scope: str = "mapped_columns"
    #: Whether the destination table existed before this run. Server-to-server
    #: copies create the dest themselves, so the reconcile/undo layer cannot
    #: learn the fact from the row writer's own census — it has to travel with
    #: the result or a created-this-run table survives a failed run (X-36).
    dest_table_existed_before: bool | None = None

    @property
    def verified(self) -> bool:
        return (
            self.source_rows == self.target_rows
            and bool(self.source_checksum)
            and self.source_checksum == self.target_checksum
        )


def begin_copy_decline_capture(sink: list[str] | None = None) -> tuple[Token, list[str]]:
    """Record FastPathUnavailable reasons for the operator dest_summary."""
    bucket = sink if sink is not None else []
    token = _COPY_DECLINE.set(bucket)
    return token, bucket


def reset_copy_decline_capture(token: Token) -> None:
    _COPY_DECLINE.reset(token)


def shape_copy_decline_reason(shape_runner: Any = None, shape_steps: list[dict] | None = None) -> str:
    """Explain why a recipe needs the row path without exposing step options."""
    recipe = getattr(shape_runner, "recipe", None)
    if recipe is not None:
        names = [str(step.op) for step in recipe.enabled_steps]
    else:
        names = [
            str(step.get("op") or "")
            for step in (shape_steps or [])
            if isinstance(step, dict) and step.get("enabled", True)
        ]
    operations = ", ".join(dict.fromkeys(name for name in names if name))
    detail = f" ({operations})" if operations else ""
    return f"COPY fast path declined: transform recipe{detail} requires the row path"


def note_copy_decline(reason: str, *, log: bool = True) -> None:
    """Append a COPY decline reason. Duplicate text in one capture is skipped."""
    text = str(reason or "").strip()
    if not text:
        return
    if log:
        logger.info("COPY fast path declined: %s", text)
    sink = _COPY_DECLINE.get()
    if sink is not None and text not in sink:
        sink.append(text)


class FastPathUnavailable(Exception):
    """Raised when the route cannot be proven identical — caller falls back."""

    def __init__(self, message: str = "") -> None:
        super().__init__(message)
        note_copy_decline(str(message), log=False)


def append_repeat_of_stored_snapshot(
    actions: list[str], *, replace_destination: bool
) -> bool:
    """True when every source key is already stored on an append.

    A resume has an empty range, so at least one action is ``load``. When
    every range is ``skip``, the previous append is the whole snapshot and a
    second run must insert another copy (or refuse, when the destination
    enforces a key). Overwrite reloads instead (D395).
    """
    return (
        not replace_destination
        and bool(actions)
        and all(str(action) == "skip" for action in actions)
    )


def occupied_pk_range_action(
    already: int, expected: int, *, replace_destination: bool, keys_proven: bool = True
) -> str:
    """How an occupied primary-key range may be loaded.

    ``skip`` — dest already holds this range's source count.
    ``load`` — the range is empty, so rows can be inserted.
    ``reload`` — overwrite may delete the partial range and load it again.

    Append never returns ``reload``. A count that is neither empty nor
    complete is not proof the rows are a crashed shard of this run. Deleting
    them drops rows this run did not write, the delete is committed, and the
    append conservation proof then fails on the missing growth
    (E3-001: dest 50 → 54, growth 4, 50 source rows unaccounted).

    ``keys_proven=False``: the counts may match, but the range does not hold
    this source range's keys (:func:`services.copy_range_proof.range_keys_match`)
    — a count alone is never a skip (append of N new keys into N rows).
    """
    if int(already) == int(expected) and (keys_proven or int(expected) == 0):
        return "skip"
    if int(already) == 0:
        return "load"
    if not replace_destination:
        raise FastPathUnavailable(
            "append into an occupied destination whose key range is only partly "
            "present stays on the row path — deleting that range would drop rows "
            "this run did not write"
        )
    return "reload"


class _CreateScope:
    """Source catalog handed to a fast path, and the certificate it earned."""

    __slots__ = (
        "catalog", "mappings", "dest_table", "pending", "report", "sync_mode", "withhold_keys",
        "declared_key",
    )

    def __init__(
        self,
        catalog: Any,
        mappings: list[dict[str, Any]] | None,
        dest_table: str = "",
        sync_mode: str = "",
        destination: Any = None,
        declared_key: Any = None,
    ) -> None:
        self.catalog = catalog
        #: The run's declared key (target names): an append create indexes it (R6).
        self.declared_key = [str(c) for c in (declared_key or []) if str(c or "").strip()]
        self.mappings = list(mappings or [])
        self.dest_table = str(dest_table or "")
        self.sync_mode = str(sync_mode or "")
        self.pending: FastPathCreate | None = None
        self.report: dict[str, Any] | None = None
        self.withhold_keys = create_withholds_keys(self.sync_mode, destination)

    def owns(self, table: str) -> bool:
        """Whether ``table`` is the destination this scope certifies.

        A COPY upsert stages into ``_df_stg_<dest>`` with the same builder; a
        staging CREATE must neither plan nor settle the destination's
        certificate.
        """
        if not self.dest_table or not table:
            return True
        return table.strip().lower() == self.dest_table.strip().lower()

    def certificate(self) -> dict[str, Any] | None:
        """The settled certificate, or the pending plan downgraded to ``unknown``.

        A CREATE that was planned but never read back from the destination
        catalog emitted its clauses as claims; nothing verified them.
        """
        if self.report is not None or self.pending is None or self.pending.plan is None:
            return self.report
        for item in self.pending.plan.report.items:
            if item.status == "carried":
                item.status = "unknown"
                item.reason = (
                    "Emitted by the fast path but not read back from the destination "
                    f"catalog. Would have: {item.reason}"
                )
        return self.pending.plan.report.to_dict()


def create_withholds_keys(sync_mode: str, destination: Any = None) -> bool:
    """Whether a create-new for this run leaves the key unenforced — the row path's rule.

    Owner decision R6: every append (full_refresh_append and incremental_append)
    keeps each version of a key, so neither the source key nor the declared one
    is enforced; the create gets a non-unique index on it instead
    (``services.append_key_index``). An explicit merge policy keeps the key, and
    so does a MySQL server that requires a PRIMARY KEY
    (``duplicate_policy.create_allows_repeated_keys``).
    """
    from services.duplicate_policy import create_allows_repeated_keys, resolve_duplicate_policy

    extra = dict(getattr(destination, "extra", None) or {})
    cfg: dict[str, Any] = {}
    dest_type = str(getattr(destination, "format", "") or "")
    if destination is not None:
        try:
            from src.transfer.adapters import resolve_connector_config

            cfg = dict(resolve_connector_config(destination) or {})
            dest_type = str(cfg.get("type") or dest_type)
        except Exception:  # noqa: BLE001 - an unresolved config keeps the mode's own rule
            cfg = {}
    try:
        decided = resolve_duplicate_policy(
            duplicate_policy=str(extra.get("duplicate_policy") or ""),
            allow_duplicates=bool(extra.get("allow_duplicates")),
            sync_mode=sync_mode,
            business_key=True,
            write_mode="insert",
        )
    except Exception:  # noqa: BLE001 - an unknown policy is refused by the row path
        return False
    return create_allows_repeated_keys(decided, dest_type, cfg)


_CREATE_SCOPE: ContextVar[_CreateScope | None] = ContextVar(
    "df_copy_create_scope", default=None
)

class FastPathCreate(NamedTuple):
    """A fast-path CREATE resolved against the schema fidelity planner.

    ``column_suffixes`` / ``table_constraints`` / ``create_suffix`` are the
    planner's own fragments (NOT NULL, DEFAULT, COLLATE, PRIMARY KEY, UNIQUE,
    CHECK, placement) for a dialect whose quoting matches the builder's.
    ``primary_key`` / ``not_null`` are the same facts for a builder that renders
    those two aspects with its own identifiers and declines the rest.
    """

    plan: Any = None
    primary_key: tuple[str, ...] = ()
    not_null: frozenset[str] = frozenset()
    column_suffixes: dict[str, tuple[str, ...]] = {}
    table_constraints: tuple[str, ...] = ()
    create_suffix: str = ""

    def column_suffix(self, target: str) -> str:
        frags = self.column_suffixes.get(target)
        if frags is not None:
            return "".join(f" {f}" for f in frags)
        return " NOT NULL" if target in self.not_null else ""


#: Dialects whose fast-path builders quote identifiers exactly as the planner
#: does, so its DDL fragments can be rendered verbatim.
PLANNER_QUOTED_DIALECTS: frozenset[str] = frozenset(
    {"postgresql", "redshift", "mysql", "mariadb", "sqlite"}
)


def begin_fast_path_create_scope(
    source_schema_catalog: Any,
    mappings: list[dict[str, Any]] | None,
    dest_table: str = "",
    sync_mode: str = "",
    destination: Any = None,
    declared_key: Any = None,
) -> tuple[Token, _CreateScope]:
    """Make the source catalog visible to any CREATE a fast path renders.

    The row path plans create-new DDL through ``schema_fidelity`` and settles
    the certificate from the destination catalog; a fast path that renders its
    own CREATE must answer to the same planner or hand the load back. The scope
    carries the catalog in and the settled certificate out, so ``stream``
    stamps it on the summary.
    """
    scope = _CreateScope(
        source_schema_catalog, mappings, dest_table, sync_mode, destination, declared_key
    )
    return _CREATE_SCOPE.set(scope), scope


def reset_fast_path_create_scope(token: Token) -> None:
    _CREATE_SCOPE.reset(token)


_LOB_DDL = re.compile(
    r"\b(?:N?VARCHAR|VARBINARY)\s*\(\s*MAX\s*\)|\b(?:N?TEXT|IMAGE|XML|N?CLOB|BLOB|LONG)\b",
    re.IGNORECASE,
)
#: Engines that refuse a LOB in a key (SQL Server 1919, ORA-02329).
_LOB_KEY_REFUSING = frozenset({"sqlserver", "mssql", "sql_server", "oracle"})


def key_ddl_is_unbounded(ddl: str) -> bool:
    """Whether ``ddl`` is a LOB type that cannot be (part of) a key."""
    return bool(_LOB_DDL.search(str(ddl or "")))


def plan_fast_path_create(
    *,
    dest_dialect: str,
    pairs: list[tuple[str, str]],
    ddls: list[str],
    primary_key: list[str] | None,
    dest_table: str = "",
    dest_schema: str = "",
) -> FastPathCreate:
    """Resolve what a fast-path CREATE must render, or decline the fast path.

    Outside a create scope the builder's own primary key is returned unchanged
    (direct callers own their proof). In scope the plan is left pending until
    ``settle_fast_path_create`` reads the destination back; the planner decides: a dialect
    in ``PLANNER_QUOTED_DIALECTS`` gets every fragment the row path would
    render. SQL Server's builder quotes with brackets and already appends
    ``column_suffix``, so it also receives COLLATE / NOT NULL and still
    declines DEFAULT, UNIQUE, CHECK, identity, CHARACTER SET, and placement
    (those live in table constraints this builder does not render). Any other
    builder gets PRIMARY KEY / NOT NULL and declines when the plan carries
    anything more. A planned PRIMARY KEY that contradicts the one the builder
    was given always declines.
    """
    scope = _CREATE_SCOPE.get()
    targets = [t for _s, t in pairs]
    given = tuple(c for c in (primary_key or []) if c in targets)
    if scope is None or not scope.owns(dest_table):
        return FastPathCreate(primary_key=given)
    append_key = [c for c in (list(given) or scope.declared_key) if c in targets]
    if scope.catalog is None and not (scope.withhold_keys and (given or append_key)):
        return FastPathCreate(primary_key=given)
    from services.schema_fidelity import (
        resolve_create_fidelity_plan,
        withhold_append_key_constraints,
    )

    # Append create-new does not enforce the key: a second run of the same ids
    # inserts another version (owner decision R6), indexed, not unique.
    append_create = bool(getattr(scope, "withhold_keys", False))
    mappings = scope.mappings or [{"source": s, "target": t} for s, t in pairs]
    plan = resolve_create_fidelity_plan(
        source_schema_catalog=scope.catalog,
        mappings=mappings,
        target_columns=targets,
        target_types=list(ddls),
        dest_dialect=dest_dialect,
        dest_table=dest_table,
        dest_schema=dest_schema,
        carry_keys=not append_create,
        # carry_keys=False withholds PK / UNIQUE / generators and adds the
        # non-unique key index; withholding again below keeps that guarantee
        # whatever plan came back.
        append_index_columns=append_key if append_create else None,
    )
    if append_create:
        plan = withhold_append_key_constraints(plan)
    planned_pk = sorted(c.lower() for c in plan.primary_key)
    given_pk = sorted(c.lower() for c in given)
    if (not append_create) and planned_pk and given_pk and planned_pk != given_pk:
        raise FastPathUnavailable(
            f"create-new must carry PRIMARY KEY ({', '.join(plan.primary_key)}) "
            f"but the fast path was given ({', '.join(given)}) — the row path "
            "creates and certifies the destination"
        )
    pk = tuple(plan.primary_key) if append_create else (tuple(plan.primary_key) or given)
    dialect = dest_dialect.lower()
    if dialect in _LOB_KEY_REFUSING:
        ddl_of = dict(zip(targets, ddls))
        lob_keys = [c for c in pk if key_ddl_is_unbounded(ddl_of.get(c, ""))]
        if lob_keys:
            # The row path sizes an unbounded text key to the widest full-value
            # carrier (upsert_identity.unbounded_key_widths); a fast path CREATE
            # would put the key on the LOB itself (SQL Server 1919).
            raise FastPathUnavailable(
                f"create-new must carry PRIMARY KEY ({', '.join(pk)}) but "
                f"{', '.join(lob_keys)} would be an unbounded type the engine refuses "
                "in a key; the row path sizes the key column"
            )
    if dialect in PLANNER_QUOTED_DIALECTS:
        constraints = tuple(plan.table_constraints)
        if not plan.primary_key and pk:
            from connectors.sql_identifiers import quote_sql_identifier

            quote = "`" if dialect in {"mysql", "mariadb"} else '"'
            constraints += (
                "PRIMARY KEY ("
                + ", ".join(quote_sql_identifier(c, quote) for c in pk)
                + ")",
            )
        scope.pending = FastPathCreate(
            plan=plan,
            primary_key=pk,
            not_null=frozenset(plan.not_null_columns),
            column_suffixes={
                c: tuple(frags) for c, frags in plan.column_suffixes.items()
            },
            table_constraints=constraints,
            create_suffix=(plan.create_suffix or "").strip(),
        )
        return scope.pending
    # SQL Server CREATE quotes identifiers itself and appends column_suffix.
    # COLLATE Latin1_General_* is a bare fragment, safe after the bracketed
    # name. Table-level DEFAULT / UNIQUE / CHECK / placement are not rendered
    # here, so those still hand the load back to the row path.
    sqlserver_dest = dialect in {"sqlserver", "mssql", "sql_server"}
    missing: list[str] = []
    if plan.column_defaults:
        missing.append(f"DEFAULT on {', '.join(plan.column_defaults)}")
    if plan.unique_constraints:
        missing.append(
            "UNIQUE "
            + ", ".join("(" + ", ".join(u) + ")" for u in plan.unique_constraints)
        )
    if plan.check_predicates:
        missing.append(f"{len(plan.check_predicates)} CHECK constraint(s)")
    if plan.identity_columns:
        missing.append(f"identity on {', '.join(plan.identity_columns)}")
    if plan.create_suffix:
        missing.append("physical placement clause")
    if any(
        "CHARACTER SET" in frag.upper()
        or (not sqlserver_dest and "COLLATE" in frag.upper())
        for frags in plan.column_suffixes.values()
        for frag in frags
    ):
        missing.append("column collation")
    if missing:
        raise FastPathUnavailable(
            "create-new must carry "
            + "; ".join(missing)
            + " — the schema fidelity planner owns that DDL, so the row path "
            "creates and certifies the destination"
        )
    scope.pending = FastPathCreate(
        plan=plan,
        primary_key=pk,
        not_null=frozenset(plan.not_null_columns),
        column_suffixes=(
            {c: tuple(frags) for c, frags in plan.column_suffixes.items()}
            if sqlserver_dest
            else {}
        ),
    )
    return scope.pending


def settle_fast_path_create(
    *,
    dest_dialect: str,
    dest_schema: str,
    dest_table: str,
    execute: Callable[[str], Any],
    fetchall: Callable[[str, tuple[Any, ...]], Any],
    cursor: Any | None = None,
) -> None:
    """Run the plan's post-CREATE DDL and certify it from the destination catalog.

    An emitted clause is a claim; the certificate the scope hands back to the
    run summary is the one the destination catalog settled, exactly as on the
    row path.
    """
    scope = _CREATE_SCOPE.get()
    if scope is None or scope.pending is None or scope.pending.plan is None:
        return
    if not scope.owns(dest_table):
        return
    from services.schema_fidelity import settle_create_new_on_destination

    create, scope.pending = scope.pending, None
    scope.report = settle_create_new_on_destination(
        create.plan,
        dest_dialect=dest_dialect,
        dest_schema=dest_schema,
        dest_table=dest_table,
        table_already_exists=False,
        execute=execute,
        fetchall=fetchall,
        cursor=cursor,
    )


def settle_fast_path_create_on(
    cursor: Any, *, dest_dialect: str, dest_table: str, dest_schema: str = ""
) -> None:
    """``settle_fast_path_create`` over a DB-API cursor (or sqlite3 connection)."""
    dialect = dest_dialect.lower()
    if dialect in {"postgresql", "redshift", "mysql", "mariadb"}:
        from services.identity_carry import dbapi_percent_fetchall

        fetchall: Callable[[str, tuple[Any, ...]], Any] = dbapi_percent_fetchall(cursor)
    elif dialect == "oracle":

        def fetchall(sql: str, params: tuple[Any, ...]) -> Any:
            bound = sql
            for idx in range(1, len(params) + 1):
                bound = bound.replace("?", f":{idx}", 1)
            cursor.execute(bound, params)
            return cursor.fetchall()

    elif dialect in {"sqlserver", "mssql", "sql_server"}:
        # Catalog probes are written with ``?``. pyodbc (and the qmark wrapper)
        # binds that. pymssql binds ``%s`` and aborts the batch on a marker
        # mismatch, so the style is chosen before the first execute.
        driver = f"{type(cursor).__module__}.{type(cursor).__name__}".lower()
        placeholder = "%s" if "pymssql" in driver else "?"

        def fetchall(sql: str, params: tuple[Any, ...]) -> Any:
            bound = sql if placeholder == "?" else sql.replace("?", placeholder)
            ran = cursor.execute(bound, params)
            return (ran if ran is not None else cursor).fetchall()

    else:

        def fetchall(sql: str, params: tuple[Any, ...]) -> Any:
            ran = cursor.execute(sql, params)
            return (ran if ran is not None else cursor).fetchall()

    settle_fast_path_create(
        dest_dialect=dest_dialect,
        dest_schema=dest_schema,
        dest_table=dest_table,
        execute=cursor.execute,
        fetchall=fetchall,
        cursor=cursor,
    )


class CopyLedgerKey(NamedTuple):
    """Identity of a whole-table COPY shard in ``_dataflow_write_ledger``.

    A COPY commits one shard in one transaction; stamping it in the same
    ledger the chunked writers use lets a retry of the same job find that
    the shard already landed instead of appending it again (or declining to
    the row path, which would then chunk-append a second copy).
    """

    job_id: str
    batch_key: str
    chunk_idx: int = 0


def copy_ledger_key(job_id: str | None, dest_table: str) -> CopyLedgerKey | None:
    if not job_id:
        return None
    from connectors.write_resilience import build_write_batch_key

    return CopyLedgerKey(
        job_id=str(job_id),
        batch_key=build_write_batch_key(table_name=dest_table, extra="copy_shard"),
    )


def fast_path_create_certificate() -> dict[str, Any] | None:
    """Certificate earned by the CREATE inside the current scope, if any."""
    scope = _CREATE_SCOPE.get()
    return None if scope is None else scope.certificate()


def declared_copy_carrier(
    item: dict[str, Any],
    schema: dict[str, str],
    source_col: str,
    target_col: str,
) -> str:
    """The carrier a fast-path CREATE declares for one mapped column.

    A Map mapping states the destination carrier as ``target_type`` and the
    source's as ``source_type``; only a schema-derived mapping carries ``type``.
    Consulting ``type`` and the introspected schema alone meant a caller that
    passes no schema — the multi-stream contract route passes an empty one and
    re-introspects inside each stream — fell through to the ``TEXT`` default for
    every column, so a declared BIGINT key landed as SQLite ``TEXT`` and its
    values were stored as text.
    """
    return str(
        item.get("type")
        or item.get("target_type")
        or item.get("source_type")
        or schema.get(source_col)
        or schema.get(target_col)
        or ""
    )


def copy_create_carrier(item: dict[str, Any], declared: str) -> str:
    """The carrier a fast-path CREATE declares: the mapping's target first.

    ``declared_copy_carrier`` answers what the *source* holds, which is what the
    COPY-safety checks need. The CREATE must instead declare what the row path
    would create (Map ≡ CREATE): the source stamp of a MySQL table
    (``int(10) unsigned``) is not a destination type, and building the CREATE
    from it produced a PostgreSQL syntax error (QA round 11). A mapping without
    a target type keeps the source carrier, legalised by ``materialize_dest_ddl``.
    """
    return str(item.get("target_type") or declared or "")


#: Mapping transforms that bind a text cell *as* a typed value on the row path.
_TYPED_PARSE_TRANSFORMS = frozenset(
    {"integer", "decimal", "boolean", "date", "datetime", "time"}
)


def census_logical_type(item: dict[str, Any], declared: str) -> str:
    """The logical type the fast-path cell census must grade a column under.

    A file cell is text; the row path binds it through the mapping's typed
    transform (``decimal`` reads ``1,234`` as 1.234 under EU), so a census that
    grades only the declared carrier lets an exact-decimal column that SQLite
    spells ``TEXT`` pass ``1,234`` verbatim — the fast path and the row path
    would then store different values for the same cell. When the carrier is
    text (or unknown) and the transform names a parse, the census grades the
    cell under the transform's kind and declines anything non-canonical.
    """
    transform = str(item.get("transform") or "").strip().lower()
    if transform not in _TYPED_PARSE_TRANSFORMS:
        return declared
    from services.decision_kernel import normalize_logical_type

    kind = normalize_logical_type(declared) if declared else ""
    if kind in {"", "string", "text"}:
        return transform
    return declared


#: Digits the destination engine's own text→number parser accepts verbatim.
CANONICAL_DECIMAL_TEXT = re.compile(r"^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$")
_CANONICAL_INTEGER_TEXT = re.compile(r"^[+-]?\d+$")
_ISO_DATE_TEXT = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_ISO_TIME_TEXT = re.compile(r"^\d{2}:\d{2}(?::\d{2}(?:\.\d{1,9})?)?$")
_ISO_DATETIME_TEXT = re.compile(
    r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d{1,9})?)?"
    r"(?:Z|[+-]\d{2}(?::?\d{2})?)?$"
)
#: Boolean spellings every COPY-family loader (PostgreSQL COPY, MySQL strict
#: LOAD DATA into TINYINT(1), SQLite) accepts without a cast the row path owns.
_COPY_BOOLEAN_TEXT = frozenset({"0", "1"})


def text_cell_copy_safe(
    value: str | None,
    logical: str,
    *,
    physical: str = "",
    dest_db: str = "",
) -> bool:
    """Would the destination engine's bulk loader accept this text cell as-is?

    An identity file COPY hands raw text to ``COPY FROM STDIN`` / ``LOAD DATA``
    / ``executemany``, so the *engine* parses the cell. That parse is
    all-or-nothing: one ``not-a-number`` fails the whole load and no cell is
    quarantined. The census therefore runs over every cell before the
    destination is touched, and a cell the carrier cannot hold declines the
    fast path so the row path validates and quarantines it. Text carriers hold
    anything up to a bounded width; unknown logical types are left to the row
    path's own contract.

    Syntax alone is not the carrier: ``99999999999999999999`` is an integer the
    engine's BIGINT parser rejects at load, and ``0.016666668`` is a decimal
    NUMBER(11,8) would round. When the ``physical`` destination type is known
    the cell is also graded against the same range / precision-scale owners the
    row path binds through (``fits_integer`` / ``fits_decimal``), so the census
    and the writer agree on what fits.
    """
    if value is None:
        return True
    from services.decision_kernel import normalize_logical_type

    kind = normalize_logical_type(logical) if logical else ""
    if kind in {"integer", "decimal", "float"}:
        from services.schema_inference import leading_zero_identifier

        # '007' is a legal integer spelling for every bulk loader, and each
        # one stores 7. That is silent data loss, so the row path quarantines
        # it (D467). '0' and '0.5' stay numbers.
        if leading_zero_identifier(value):
            return False
    if kind == "integer":
        if not _CANONICAL_INTEGER_TEXT.match(value):
            return False
        if not physical:
            return True
        from connectors.writer_common import fits_integer

        return fits_integer(value, physical, dest_db=dest_db)
    if kind in {"decimal", "float"}:
        if not CANONICAL_DECIMAL_TEXT.match(value):
            return False
        if not physical or kind != "decimal":
            return True
        from connectors.writer_common import (
            fits_decimal,
            parse_decimal_precision_scale,
        )

        params = parse_decimal_precision_scale(physical, dest_db=dest_db)
        if params is None:
            return True
        return fits_decimal(value, params[0], params[1], dest_db=dest_db)
    if kind == "boolean":
        return value in _COPY_BOOLEAN_TEXT
    if kind in {"string", "text"}:
        # A bounded character carrier does not hold anything: a bulk load
        # into VARCHAR(3) either fails the whole load on 'abcdef' or (MySQL
        # non-strict) truncates it. The row path owns the holdout.
        if not physical:
            return True
        from services.ddl_compatibility import parse_varchar_width

        width = parse_varchar_width(physical)
        if width is None:
            return True
        from connectors.writer_common import fits_varchar

        return fits_varchar(value, width, physical, dialect_label=dest_db)
    if kind in {"date", "datetime", "time"}:
        shape = {"date": _ISO_DATE_TEXT, "datetime": _ISO_DATETIME_TEXT}.get(kind, _ISO_TIME_TEXT)
        if not shape.match(value):
            return False
        # Shape is not the calendar: '2024-02-30' / '0000-00-00' are ISO-shaped
        # and the engine's bulk parse fails the whole load on them. The cell is
        # graded by the row path's own temporal rules (calendar, carrier range,
        # FSP / zone polarity) so census and writer hold out the same cell.
        from connectors.sql_temporal import (
            logical_to_temporal_ddl,
            temporal_text_unfit_reason,
        )
        from connectors.writer_quarantine_unfit import temporal_cell_unfit_reason

        ddl = physical or logical_to_temporal_ddl(kind) or logical
        if temporal_text_unfit_reason(value, ddl, engine=dest_db):
            return False
        if not physical:
            return True
        return not temporal_cell_unfit_reason(value, physical, dest_db=dest_db)
    return True


def fifo_streaming_supported() -> bool:
    """Does this host have named pipes the COPY routes stream through?"""
    return hasattr(os, "mkfifo")


def copy_spill_dir() -> str | None:
    """Directory for the COPY spill file, when the operator names one.

    A whole table lands here on a host without named pipes, and the default
    temp directory is on the system volume. ``DATAFLOW_COPY_SPILL_DIR`` moves
    it to a volume sized for the migration.
    """
    return (getenv_brand("DATAFLOW_COPY_SPILL_DIR") or "").strip() or None


def stream_between_cursors(
    *,
    prefix: str,
    producer: Callable[[str], None],
    consumer: Callable[[str], None],
    join_timeout: float = 120.0,
    abort_producer: Callable[[], None] | None = None,
    failure_wait: float = 15.0,
) -> str:
    """Move a COPY payload from ``producer`` to ``consumer`` through a path.

    When the consumer fails, ``abort_producer`` (e.g. the source session's
    thread-safe ``cancel``) stops a producer still waiting on its source, and
    the whole wait for the producer is bounded by ``failure_wait`` seconds.

    The two engines never speak to each other: one writes a TSV/binary stream,
    the other reads it, and the only thing they share is a filesystem path.
    Where the host has named pipes that path is a FIFO, so nothing is ever
    fully materialised and a slow destination backpressures the source.

    Windows has no ``os.mkfifo``, and every named-pipe route used to decline
    there — a Windows-hosted DataFlow silently lost the server-side copy on
    PG→MySQL, MySQL→PG and cross-instance MySQL→MySQL and fell back to the
    3,200-row/sec Python writer. The payload is spilled to a real file
    instead and read once the producer has finished: the same bytes in the
    same order, sequential instead of overlapped, at the cost of the table's
    text size on disk (see :func:`copy_spill_dir`).

    Returns ``"fifo"`` or ``"spill"`` so the route can record which handoff
    produced its rows; the proof is unaffected either way.
    """
    if not fifo_streaming_supported():
        tmp = tempfile.mkdtemp(prefix=prefix, dir=copy_spill_dir())
        path = os.path.join(tmp, "stream.tsv")
        try:
            producer(path)
            consumer(path)
        finally:
            _discard_stream_path(path, tmp)
        return "spill"

    tmp = tempfile.mkdtemp(prefix=prefix)
    path = os.path.join(tmp, "stream.tsv")
    os.mkfifo(path, 0o600)  # type: ignore[attr-defined]  # guarded above
    failure: list[BaseException] = []

    def _pump() -> None:
        try:
            producer(path)
        except BaseException as exc:  # noqa: BLE001 — re-raised on the caller
            failure.append(exc)

    # The producer polls the job's cancel probe and feeds its progress meter
    # (ContextVars): it must run in the job's context (D168).
    pump = thread_in_context(_pump, name=f"{prefix}fifo")
    pump.start()
    consumer_failed = False
    try:
        consumer(path)
    except BaseException:
        consumer_failed = True
        # The producer may be waiting on its source (a silent scan: inside
        # the driver, polling nothing) — stop it there first.
        if abort_producer is not None:
            try:
                abort_producer()
            except Exception:  # noqa: BLE001 - the consumer's error is the outcome
                logger.warning("stopping the COPY producer failed", exc_info=True)
        # Opening a FIFO for writing blocks until a reader opens it. A consumer
        # that failed before opening it (a cancel caught before the LOAD, a
        # refused session) left the producer parked in open() for good: the
        # joins ran out (30 s + 120 s) and the thread leaked. Open the read end
        # ourselves and drop it: the producer's open() returns and its next
        # write fails on the closed pipe, so it stops at once.
        _release_fifo_writer(path, pump, budget=failure_wait)
        raise
    finally:
        # A failed handoff waits only what _release_fifo_writer already spent.
        pump.join(timeout=0 if consumer_failed else join_timeout)
        if pump.is_alive():
            logger.warning("COPY producer %s still running after the handoff ended", pump.name)
        _discard_stream_path(path, tmp)
    if failure:
        raise failure[0]
    return "fifo"


def _release_fifo_writer(path: str, pump: threading.Thread, budget: float = 30.0) -> None:
    """Let ``pump``, a writer on the FIFO at ``path`` with no reader, stop.

    Opens the read end (non-blocking) and closes it again, repeatedly, while
    the writer lives: a writer parked in ``open()`` returns, and its next
    write fails with a broken pipe. Repeated because the writer may reach
    ``open()`` only after a first release.
    """
    deadline = time.monotonic() + budget
    while pump.is_alive() and time.monotonic() < deadline:
        try:
            fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK)
        except OSError:
            logger.debug("copy stream reader release skipped", exc_info=True)
            pump.join(timeout=max(0.0, deadline - time.monotonic()))
            return
        try:
            pump.join(timeout=0.05)
        finally:
            os.close(fd)
        pump.join(timeout=0.05)


def _discard_stream_path(path: str, directory: str) -> None:
    try:
        os.unlink(path)
    except OSError:
        logger.debug("copy stream unlink skipped", exc_info=True)
    try:
        os.rmdir(directory)
    except OSError:
        logger.debug("copy stream rmdir skipped", exc_info=True)


def skip_complete_identity_copy(
    *,
    source_count: int,
    dest_count: int,
    shard_mode: str,
    extra_snapshot: dict[str, Any] | None = None,
) -> FastPathResult:
    """Occupied key-addressed dest whose COUNT equals source COUNT — skip write.

    Only for destinations where a re-run rewrites the same keys or objects
    (Redis keys, vector ids, object-store objects, Kafka compacted keys), so an
    equal COUNT *is* the complete state. Row-addressed stores — SQL tables,
    MongoDB collections, warehouse tables, Iceberg — must never call this:
    ``full_refresh_append`` accumulates (two runs of N rows hold 2N), and an
    equal COUNT is not proof the load already happened — the source may have
    changed under the same cardinality. Those routes decline into an occupied
    dest and the row path appends with a measured ``target_rows_before``.
    Proof remains dest COUNT, never upsert ack.
    """
    proof = f"dest_count:{dest_count}"
    snapshot = {
        "copy_workers": 1,
        "copy_split": "skip",
        "copy_partitions": 1,
        "partitions_skipped": 1,
        "partitions_loaded": 0,
        "shard_mode": shard_mode,
        **(extra_snapshot or {}),
    }
    return FastPathResult(
        rows_copied=source_count,
        source_rows=source_count,
        source_checksum=proof,
        target_rows=dest_count,
        target_checksum=proof,
        source_snapshot=snapshot,
        proof_scope="dest_count_equals_source_snapshot_count",
    )


def _quote(name: str) -> str:
    from connectors.sql_identifiers import quote_sql_identifier, require_safe_identifier

    return quote_sql_identifier(require_safe_identifier(name, preserve_case=True))


def _table_ref(schema: str, table: str) -> str:
    from connectors.sql_identifiers import quote_table_ref

    return quote_table_ref(table, schema or "public", dialect="postgresql")


def source_column_types(
    cur: Any, schema: str, table: str, columns: list[str]
) -> dict[str, str]:
    """Declared type of each column, as PostgreSQL itself spells it.

    ``format_type`` is used rather than ``information_schema`` so a type modifier
    survives: ``numeric(12,2)`` and unconstrained ``numeric`` are different
    carriers and must not be reported as one.
    """
    cur.execute(
        """
        SELECT a.attname, format_type(a.atttypid, a.atttypmod)
        FROM pg_catalog.pg_attribute a
        JOIN pg_catalog.pg_class c ON a.attrelid = c.oid
        JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid
        WHERE n.nspname = %s AND c.relname = %s
          AND a.attnum > 0 AND NOT a.attisdropped
        """,
        (schema or "public", table),
    )
    live = {str(name): str(typ) for name, typ in cur.fetchall()}
    wanted = {c.lower() for c in columns}
    return {k: v for k, v in live.items() if k.lower() in wanted}


class SourceShape(NamedTuple):
    """The source table's columns and the structure attached to them."""

    types: dict[str, str]
    not_null: set[str]
    defaults: dict[str, str]
    primary_key: list[str]
    #: Non-default collations, keyed by column, already quoted for ``COLLATE``.
    #: A column whose collation is the type default is absent — carrying the
    #: default would pin dest to a collation the source did not declare.
    collations: dict[str, str]


def source_table_shape(cur: Any, schema: str, table: str, columns: list[str]) -> SourceShape:
    """Read the columns *and* the structure that must travel with them.

    A copy that moved only values would leave the destination without its keys,
    nullability or defaults — structure the row path carries and Property 6
    re-reads from the destination catalog. Losing it quietly is worse than being
    slow, so it is read here and applied at CREATE.
    """
    cur.execute(
        """
        SELECT a.attname,
               format_type(a.atttypid, a.atttypmod),
               a.attnotnull,
               pg_get_expr(ad.adbin, ad.adrelid),
               CASE
                 WHEN a.attcollation <> 0
                  AND a.attcollation <> t.typcollation
                 THEN quote_ident(nc.nspname) || '.' || quote_ident(col.collname)
                 ELSE NULL
               END
        FROM pg_catalog.pg_attribute a
        JOIN pg_catalog.pg_class c ON a.attrelid = c.oid
        JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid
        JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
        LEFT JOIN pg_catalog.pg_collation col ON col.oid = a.attcollation
        LEFT JOIN pg_catalog.pg_namespace nc ON nc.oid = col.collnamespace
        LEFT JOIN pg_catalog.pg_attrdef ad
          ON a.attrelid = ad.adrelid AND a.attnum = ad.adnum
        WHERE n.nspname = %s AND c.relname = %s
          AND a.attnum > 0 AND NOT a.attisdropped
        ORDER BY a.attnum
        """,
        (schema or "public", table),
    )
    wanted = {c.lower() for c in columns}
    types: dict[str, str] = {}
    not_null: set[str] = set()
    defaults: dict[str, str] = {}
    collations: dict[str, str] = {}
    for name, declared, notnull, default, collation in cur.fetchall():
        if str(name).lower() not in wanted:
            continue
        types[str(name)] = str(declared)
        if notnull:
            not_null.add(str(name))
        if default:
            defaults[str(name)] = str(default)
        if collation:
            collations[str(name)] = str(collation)

    cur.execute(
        """
        SELECT a.attname
        FROM pg_catalog.pg_index i
        JOIN pg_catalog.pg_class c ON c.oid = i.indrelid
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_catalog.pg_attribute a
          ON a.attrelid = c.oid AND a.attnum = ANY(i.indkey)
        WHERE n.nspname = %s AND c.relname = %s AND i.indisprimary
        ORDER BY array_position(i.indkey, a.attnum)
        """,
        (schema or "public", table),
    )
    primary_key = [str(r[0]) for r in cur.fetchall()]
    return SourceShape(types, not_null, defaults, primary_key, collations)


def unsupported_structure(cur: Any, schema: str, table: str) -> str:
    """Name any structure this path cannot carry, so it can decline instead.

    Unique and check constraints, foreign keys, identity and generated columns
    all change what the destination table *is*. Carrying values without them
    would hand back a table that looks right and behaves differently, so a
    source that has them belongs on the row path, which knows how to reproduce
    them.
    """
    cur.execute(
        """
        SELECT DISTINCT con.contype
        FROM pg_catalog.pg_constraint con
        JOIN pg_catalog.pg_class c ON c.oid = con.conrelid
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = %s AND c.relname = %s AND con.contype <> 'p'
        """,
        (schema or "public", table),
    )
    kinds = {
        "u": "unique constraint",
        "c": "check constraint",
        "f": "foreign key",
        "x": "exclusion constraint",
    }
    found = [kinds.get(str(r[0]), str(r[0])) for r in cur.fetchall()]
    cur.execute(
        """
        SELECT count(*)
        FROM pg_catalog.pg_attribute a
        JOIN pg_catalog.pg_class c ON a.attrelid = c.oid
        JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid
        WHERE n.nspname = %s AND c.relname = %s AND a.attnum > 0
          AND NOT a.attisdropped
          AND (a.attidentity <> '' OR a.attgenerated <> '')
        """,
        (schema or "public", table),
    )
    if int(cur.fetchone()[0] or 0):
        found.append("identity or generated column")
    cur.execute(
        """
        SELECT count(*)
        FROM pg_catalog.pg_trigger t
        JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = %s AND c.relname = %s AND NOT t.tgisinternal
        """,
        (schema or "public", table),
    )
    if int(cur.fetchone()[0] or 0):
        found.append("trigger")
    cur.execute(
        """
        SELECT c.relrowsecurity
        FROM pg_catalog.pg_class c
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = %s AND c.relname = %s
        """,
        (schema or "public", table),
    )
    row = cur.fetchone()
    if row and bool(row[0]):
        found.append("row level security")
    return ", ".join(sorted(set(found)))


def create_destination_like_source(
    cur: Any,
    schema: str,
    table: str,
    pairs: list[tuple[str, str]],
    shape: SourceShape,
) -> None:
    """Create the destination with the source's types, keys, nullability and defaults.

    Built from the source's own declarations rather than an invented mapping,
    which is what makes "identical" true by construction. ``format_type`` and
    ``pg_get_expr`` both return valid SQL expressions; identifiers are quoted.
    """
    lowered = {k.lower(): v for k, v in shape.types.items()}
    not_null = {c.lower() for c in shape.not_null}
    defaults = {k.lower(): v for k, v in shape.defaults.items()}
    collations = {k.lower(): v for k, v in shape.collations.items()}
    rename = {s.lower(): t for s, t in pairs}

    declared_types: list[str] = []
    for source_col, _target in pairs:
        declared = lowered.get(source_col.lower())
        if not declared:
            raise FastPathUnavailable(
                f"source column {source_col!r} has no declared type"
            )
        declared_types.append(declared)
    # The key only carries when every one of its columns is being copied; a
    # partial key is not the same constraint and must not be invented.
    pk_targets = [rename.get(c.lower()) for c in shape.primary_key]
    given_pk = [c for c in pk_targets if c] if shape.primary_key and all(pk_targets) else []
    create = plan_fast_path_create(
        dest_dialect="postgresql",
        pairs=pairs,
        ddls=declared_types,
        primary_key=given_pk,
        dest_table=table,
        dest_schema=schema,
    )

    cols: list[str] = []
    for (source_col, target_col), declared in zip(pairs, declared_types, strict=True):
        piece = f"{_quote(target_col)} {declared}"
        if create.plan is not None:
            piece += create.column_suffix(target_col)
            cols.append(piece)
            continue
        collation = collations.get(source_col.lower())
        if collation:
            piece += f" COLLATE {collation}"
        default = defaults.get(source_col.lower())
        if default:
            if "nextval(" in default.lower():
                raise FastPathUnavailable(
                    f"source column {source_col!r} DEFAULT references a sequence "
                    "that cannot be proven present on the destination"
                )
            piece += f" DEFAULT {default}"
        if source_col.lower() in not_null:
            piece += " NOT NULL"
        cols.append(piece)

    if create.plan is not None:
        cols.extend(create.table_constraints)
        suffix = f" {create.create_suffix}" if create.create_suffix else ""
    else:
        suffix = ""
        if create.primary_key:
            cols.append(
                "PRIMARY KEY (" + ", ".join(_quote(c) for c in create.primary_key) + ")"
            )
    cur.execute(
        f"CREATE TABLE {_table_ref(schema, table)} ({', '.join(cols)}){suffix}"  # nosec B608
    )
    settle_fast_path_create_on(
        cur, dest_dialect="postgresql", dest_table=table, dest_schema=schema or "public"
    )


def plan_secondary_index_carry(
    cur: Any,
    *,
    source_schema: str,
    source_table: str,
    dest_schema: str,
    dest_table: str,
    pairs: list[tuple[str, str]],
) -> list[tuple[str, str]]:
    """Portable ``(index_name, CREATE INDEX …)`` for every source secondary index.

    A secondary index is not only a read optimisation: a UNIQUE index is a
    data-integrity guarantee and a partial index scopes that guarantee to a
    subset of rows. Copying the values without it hands back a table that
    *looks* right and enforces a different rule — the same silent structure loss
    the primary key, nullability and defaults are carried here to avoid.

    The plan is built from the shared ``services.secondary_indexes`` planner so
    the fast path and the row path decide index carry the same way. It is read
    under the caller's snapshot cursor, so the catalog it sees is the one that
    describes the rows being copied.

    Raises :class:`FastPathUnavailable` — sending the whole route to the row
    path — whenever an index cannot be reproduced faithfully (an unreadable
    catalog, an expression index, an unrenderable partial predicate). Declining
    is deliberate: a fast copy that quietly dropped a UNIQUE guarantee would be
    worse than a slower one that kept it.
    """
    from dataclasses import replace

    from services.secondary_indexes import plan_index_carry, probe_secondary_indexes

    indexes = probe_secondary_indexes(
        "postgresql", cur, source_schema or "public", source_table
    )
    if indexes.status != "measured":
        # An unreadable catalog is not proof the table has no indexes, so it is
        # not safe to certify "identical" — hand the route to the row path.
        raise FastPathUnavailable(
            f"source index catalog unreadable ({indexes.detail or 'no detail'}); "
            "cannot prove the destination would carry every index"
        )
    if not indexes.items:
        return []

    column_map = {s: t for s, t in pairs}
    copied = {s.lower() for s, _ in pairs}

    # Two kinds of index are handled elsewhere and must not reach the planner:
    #
    # * A PRIMARY KEY / UNIQUE constraint's backing index — the primary key is
    #   emitted at CREATE and a unique *constraint* already declined the route in
    #   ``unsupported_structure``. Carrying it here would either duplicate the
    #   key or, for a partial key whose columns were not all copied, wrongly
    #   decline a route the create step deliberately allows without the key.
    # * A plain-column index over a column the transfer intentionally drops — the
    #   rule it enforced cannot exist once its column is gone, exactly as a
    #   partial primary key is not reinvented. Skip it rather than decline.
    #
    # An expression index has no plain key columns to check against ``copied``;
    # it is deliberately *not* filtered out here so the planner sees it and
    # refuses, which declines the route. Silently skipping it would drop a
    # case-insensitive UNIQUE guarantee — the very loss this carry exists to
    # prevent.
    def _skip(item: Any) -> bool:
        if item.constraint_backed:
            return True
        if item.expression:
            return False
        return any(c.name.lower() not in copied for c in item.columns)

    carryable = tuple(item for item in indexes.items if not _skip(item))
    if not carryable:
        return []

    decisions = plan_index_carry(
        replace(indexes, items=carryable),
        dest_dialect="postgresql",
        dest_table=dest_table,
        dest_schema=dest_schema or "public",
        column_map=column_map,
        quote=_quote,
    )
    carried: list[tuple[str, str]] = []
    for decision in decisions:
        if decision.carried and decision.dest_sql:
            carried.append((decision.dest_name, decision.dest_sql))
        elif decision.skipped:
            # Backs the PRIMARY KEY already emitted at CREATE — not carried
            # twice, and not a reason to decline.
            continue
        else:
            # A refused index means the destination would enforce a different
            # rule than the source. Decline rather than ship the difference.
            raise FastPathUnavailable(
                f"source index cannot be carried identically: {decision.reason}"
            )
    return carried


def _snapshot_evidence(cur: Any) -> dict[str, Any]:
    """Record which snapshot the read ran under, in the shared shape.

    Taking the WAL position is also what forces the transaction snapshot to be
    established here rather than at some later statement, so the evidence and
    the rows it describes cannot drift apart.
    """
    lsn = ""
    try:
        cur.execute("SELECT pg_current_wal_lsn()::text")
        row = cur.fetchone()
        lsn = str(row[0]) if row and row[0] else ""
    except Exception as exc:
        logger.debug("snapshot lsn unavailable: %s", exc)
    return {
        "engine": "postgresql",
        "isolation": "repeatable_read",
        "guarantee": "mvcc_repeatable_read",
        "snapshot_lsn": lsn,
        "export_snapshot": "",
        "note": (
            "Rows and the source digest were both read under this MVCC "
            "snapshot, so the digest describes exactly what was copied."
        ),
    }


def _connect(cfg: dict[str, Any]) -> Any:
    from connectors.postgresql_conn import get_connection

    return get_connection(
        host=cfg.get("host", ""),
        port=int(cfg.get("port") or 5432),
        database=cfg.get("database", ""),
        username=cfg.get("username", ""),
        password=cfg.get("password", ""),
        connection_string=cfg.get("connection_string", ""),
        ssl=bool(cfg.get("ssl", False)),
    )


def _stream_copy(
    source_cur: Any,
    dest_cur: Any,
    source_sql: str,
    dest_sql: str,
) -> None:
    """Pipe one COPY into the other without holding the table in memory.

    The source runs on a thread writing into an OS pipe while the destination
    reads from it, so a slow destination blocks the source through the pipe
    rather than accumulating rows. Both ends are closed on every exit path: an
    unclosed write end leaves the reader waiting for EOF that never comes.
    """
    from services.cancel_check import copy_expert_keeping_cancel

    read_fd, write_fd = os.pipe()
    failure: list[BaseException] = []

    def _pump() -> None:
        try:
            with os.fdopen(write_fd, "wb", _PIPE_CHUNK) as writer:
                copy_expert_keeping_cancel(source_cur, source_sql, writer)
        except BaseException as exc:  # noqa: BLE001 — re-raised on the main thread
            failure.append(exc)

    pump = thread_in_context(_pump, name="copy-fast-path")
    pump.start()
    try:
        with os.fdopen(read_fd, "rb", _PIPE_CHUNK) as reader:
            # D102: poll the job's cancel probe on every COPY read block; C16:
            # a cancel raised there leaves as TransferCancelled.
            copy_expert_keeping_cancel(dest_cur, dest_sql, reader, poll=True)
    except BaseException:
        # Drain so the writer's blocked write() returns and the thread can exit
        # instead of holding the source transaction open.
        try:
            os.close(read_fd)
        except OSError:
            pass
        pump.join(timeout=30)
        raise
    finally:
        pump.join(timeout=30)
    if failure:
        raise failure[0]


def _norm_pg_host(host: str) -> str:
    h = (host or "").strip().lower()
    if h in {"localhost", "127.0.0.1", "::1", "0.0.0.0"}:
        return "127.0.0.1"
    return h


def postgres_same_relation(
    src_cfg: dict[str, Any],
    dest_cfg: dict[str, Any],
    source_schema: str,
    source_table: str,
    dest_schema: str,
    dest_table: str,
) -> bool:
    """True when COPY would read and write the same PostgreSQL table."""
    src_host = _norm_pg_host(str(src_cfg.get("host") or ""))
    dest_host = _norm_pg_host(str(dest_cfg.get("host") or ""))
    if src_host != dest_host:
        return False
    if int(src_cfg.get("port") or 5432) != int(dest_cfg.get("port") or 5432):
        return False
    src_db = str(src_cfg.get("database") or src_cfg.get("dbname") or "").lower()
    dest_db = str(dest_cfg.get("database") or dest_cfg.get("dbname") or "").lower()
    if src_db and dest_db and src_db != dest_db:
        return False
    return (
        (source_schema or "public").lower() == (dest_schema or "public").lower()
        and source_table.lower() == dest_table.lower()
    )


def _pg_dest_range_count(
    cur: Any, dest_ref: str, dest_ident: str, part: dict[str, Any]
) -> int:
    from services.copy_pg_mysql import _pg_quoted_literal, pk_range_predicate

    if part.get("null_shard"):
        pred = f"{dest_ident} IS NULL"
    else:
        lo_sql = (
            _pg_quoted_literal(cur, part["lo"]) if part.get("lo") is not None else None
        )
        hi_sql = (
            _pg_quoted_literal(cur, part["hi"]) if part.get("hi") is not None else None
        )
        pred = pk_range_predicate(dest_ident, lo_sql, hi_sql)
    if not pred:
        cur.execute(f"SELECT COUNT(*) FROM {dest_ref}")  # nosec B608
    else:
        cur.execute(f"SELECT COUNT(*) FROM {dest_ref} WHERE {pred}")  # nosec B608
    return int(cur.fetchone()[0])


def _plan_pg_pk_partitions(
    src_cur: Any,
    source_ref: str,
    src_ident: str,
    pk_declared: str,
    n_parts: int,
    source_count: int,
) -> list[dict[str, Any]]:
    from services.copy_pg_mysql import (
        _INTEGER_PK_BASES,
        _pg_base,
        _pg_quoted_literal,
        fetch_integer_pk_cuts,
        fetch_pk_interior_cuts,
        key_ranges_from_cuts,
        pk_range_predicate,
    )

    if n_parts <= 1:
        key_ranges: list[tuple[Any | None, Any | None]] = [(None, None)]
    elif _pg_base(pk_declared) in _INTEGER_PK_BASES:
        cuts = fetch_integer_pk_cuts(src_cur, source_ref, src_ident, n_parts)
        key_ranges = key_ranges_from_cuts(cuts)
    else:
        cuts = fetch_pk_interior_cuts(src_cur, source_ref, src_ident, n_parts)
        key_ranges = key_ranges_from_cuts(cuts)
    src_cur.execute(
        f"SELECT COUNT(*) FROM {source_ref} WHERE {src_ident} IS NULL"  # nosec B608
    )
    nulls = int(src_cur.fetchone()[0])
    unbounded = len(key_ranges) == 1 and key_ranges[0] == (None, None)
    plan: list[tuple[str, Any, Any, bool]] = []
    if nulls and not unbounded:
        plan.append((f"{src_ident} IS NULL", None, None, True))
    for lo, hi in key_ranges:
        lo_sql = _pg_quoted_literal(src_cur, lo) if lo is not None else None
        hi_sql = _pg_quoted_literal(src_cur, hi) if hi is not None else None
        pred = pk_range_predicate(src_ident, lo_sql, hi_sql)
        plan.append((pred, lo, hi, False))
    partitions: list[dict[str, Any]] = []
    for pred, lo, hi, is_null in plan:
        if pred:
            src_cur.execute(
                f"SELECT COUNT(*) FROM {source_ref} WHERE {pred}"  # nosec B608
            )
        else:
            src_cur.execute(f"SELECT COUNT(*) FROM {source_ref}")  # nosec B608
        expected = int(src_cur.fetchone()[0])
        partitions.append({
            "lo": lo,
            "hi": hi,
            "null_shard": is_null,
            "source_count": expected,
            "predicate": pred,
            "action": "load",
        })
    accounted = sum(int(p["source_count"]) for p in partitions)
    if accounted != source_count:
        raise ValueError(
            f"PK range source COUNTs {accounted} != snapshot {source_count}"
        )
    return partitions


def pg_pg_copy_enabled() -> bool:
    raw = (getenv_brand("PG_PG_COPY", "1") or "1").strip().lower()
    return raw not in {"0", "false", "no", "off"}


_PG_INT_RANK = {"smallint": 1, "integer": 2, "bigint": 3}
_PG_VARCHAR_RE = re.compile(r"^character varying(?:\((\d+)\))?$")
_PG_NUMERIC_RE = re.compile(r"^numeric(?:\((\d+),(\d+)\))?$")
_PG_TEMPORAL_RE = re.compile(
    r"^(timestamp|time)(?:\((\d)\))? (with|without) time zone$"
)


def pg_assignment_safe(source_type: str, live_type: str) -> bool:
    """True when ``INSERT INTO live SELECT <source_type value>`` stores the same value.

    Identical types, and only the widenings whose assignment cast cannot change
    a value: int2 -> int4 -> int8; varchar(n) -> varchar(m >= n) / varchar /
    text; numeric(p,s) -> numeric(p' >= p, s) / numeric; timestamp(p) /
    time(p) -> the same with p' >= p (same zone kind). Everything else — json,
    jsonb, arrays, domains, enums, char(n), text -> varchar, any scale change —
    must match exactly (``format_type`` spelling).
    """
    src = str(source_type or "").strip().lower()
    live = str(live_type or "").strip().lower()
    if src == live:
        return True
    if src in _PG_INT_RANK and live in _PG_INT_RANK:
        return _PG_INT_RANK[live] >= _PG_INT_RANK[src]
    s_vc, l_vc = _PG_VARCHAR_RE.match(src), _PG_VARCHAR_RE.match(live)
    if s_vc and (live == "text" or l_vc):
        if live == "text" or l_vc.group(1) is None:
            return True
        return s_vc.group(1) is not None and int(l_vc.group(1)) >= int(s_vc.group(1))
    s_num, l_num = _PG_NUMERIC_RE.match(src), _PG_NUMERIC_RE.match(live)
    if s_num and l_num and s_num.group(1) is not None:
        if l_num.group(1) is None:
            return True
        return int(l_num.group(2)) == int(s_num.group(2)) and int(l_num.group(1)) >= int(
            s_num.group(1)
        )
    s_t, l_t = _PG_TEMPORAL_RE.match(src), _PG_TEMPORAL_RE.match(live)
    if s_t and l_t and s_t.group(1) == l_t.group(1) and s_t.group(3) == l_t.group(3):
        return int(l_t.group(2) or 6) >= int(s_t.group(2) or 6)
    return False


_PG_LOCK_SQL = {
    "ROW EXCLUSIVE": "LOCK TABLE {}.{} IN ROW EXCLUSIVE MODE",
    "ACCESS EXCLUSIVE": "LOCK TABLE {}.{} IN ACCESS EXCLUSIVE MODE",
}


def pg_lock_ordinary_table(
    cur: Any, dest_schema: str, dest_table: str, mode: str = "ROW EXCLUSIVE"
) -> None:
    """``LOCK TABLE ... IN <mode> MODE`` (default ROW EXCLUSIVE) on an ordinary or
    partitioned table. Both modes conflict with ``ALTER TABLE``.

    Any other relation (foreign table, view, materialized view) cannot be
    locked that way — and is not a target this copy path proves — so the
    route declines to the row path instead of failing the job.
    """
    from psycopg2 import sql

    from connectors.sql_identifiers import pg_regclass_literal

    cur.execute(
        "SELECT relkind FROM pg_class WHERE oid = to_regclass(%s)",
        (pg_regclass_literal(dest_schema or "public", dest_table),),
    )
    row = cur.fetchone()
    kind = str(row[0]) if row else ""
    if kind not in {"r", "p"}:
        raise FastPathUnavailable(
            f"destination relation kind {kind or 'missing'!r} is not an ordinary table; "
            "the row path writes it"
        )
    cur.execute(
        sql.SQL(_PG_LOCK_SQL[mode]).format(
            sql.Identifier(dest_schema or "public"), sql.Identifier(dest_table)
        )
    )


def pg_lock_and_check_live_types(
    cur: Any, dest_schema: str, dest_table: str, column_types: dict[str, str]
) -> None:
    """Inside the merge transaction: lock the destination, then decline on type drift.

    The route's pre-flight probe runs on another connection; an ALTER (or a
    concurrent create) between it and the merge would change what the merge's
    INSERT ... SELECT casts into. ``ROW EXCLUSIVE`` (what the INSERT takes
    anyway) is taken first so no ALTER can land between this check and the
    merge. Column names match exactly — ``"Doc"`` and ``"doc"`` are two columns.
    The merge is an INSERT ... SELECT from a staging table of the source's types,
    so a live column only has to accept them unchanged (``pg_assignment_safe``).
    """
    from connectors.sql_identifiers import pg_regclass_literal

    pg_lock_ordinary_table(cur, dest_schema, dest_table)
    cur.execute(
        "SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute "
        "WHERE attrelid = to_regclass(%s) AND attnum > 0 AND NOT attisdropped",
        (pg_regclass_literal(dest_schema or "public", dest_table),),
    )
    live = {str(name): str(typ) for name, typ in cur.fetchall()}
    differs = [
        col for col, typ in column_types.items()
        if live.get(col) is None or (typ and not pg_assignment_safe(typ, live[col]))
    ]
    if differs:
        raise FastPathUnavailable(
            f"live destination column(s) {', '.join(differs)} are absent or typed "
            "differently from the source at merge time; the row path casts per cell"
        )


def _pair_source_types(pairs: Any, types: dict[str, str]) -> dict[str, str]:
    """Target column -> the source's declared type, matched by case."""
    return {
        tgt: str(types.get(src) or next(
            (v for k, v in types.items() if k.lower() == src.lower()), ""
        ))
        for src, tgt in pairs
    }


def copy_between_postgres(
    *,
    source_cfg: dict[str, Any],
    source_schema: str,
    source_table: str,
    dest_cfg: dict[str, Any],
    dest_schema: str,
    dest_table: str,
    pairs: list[tuple[str, str]],
    replace_destination: bool = True,
    source_where: str = "",
) -> FastPathResult:
    """Copy a population between two PostgreSQL tables and prove it arrived.

    ``pairs`` are ordered ``(source_column, target_column)``; the caller has
    already established that each pair shares a declared type. Renames are free
    because both sides project their own names in the same order.
    """
    if not pairs:
        raise FastPathUnavailable("no comparable columns")
    if postgres_same_relation(
        source_cfg, dest_cfg, source_schema, source_table, dest_schema, dest_table
    ):
        raise FastPathUnavailable("refusing COPY onto the same PostgreSQL table")
    from services.engine_checksum import postgresql_engine_checksum

    source_cols = [p[0] for p in pairs]
    target_cols = [p[1] for p in pairs]
    source_ref = _table_ref(source_schema, source_table)
    dest_ref = _table_ref(dest_schema, dest_table)
    source_list = ", ".join(_quote(c) for c in source_cols)
    target_list = ", ".join(_quote(c) for c in target_cols)

    source_conn = _connect(source_cfg)
    dest_conn = _connect(dest_cfg)
    dest_committed = False
    try:
        source_conn.autocommit = False
        dest_conn.autocommit = False
        with source_conn.cursor() as src_cur, dest_conn.cursor() as dst_cur:
            # One snapshot for the whole read: the digest below and the rows the
            # COPY emits have to be the same population, or the proof describes
            # something other than what was copied.
            src_cur.execute(
                "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"
            )
            # Dest WAL flush per COPY row is the 10M-row tax. LOCAL lasts this
            # transaction; commit still writes the catalog + heap, just not
            # fsync-per-record. Crash between commit and OS flush can lose the
            # dest table — the source snapshot is still the proof, and the
            # operator re-runs overwrite.
            dst_cur.execute("SET LOCAL synchronous_commit = off")
            snapshot = _snapshot_evidence(src_cur)
            blocked = unsupported_structure(src_cur, source_schema, source_table)
            if blocked:
                # Values without the structure that governs them is a different
                # table. Decline so the row path reproduces it properly.
                raise FastPathUnavailable(
                    f"source carries structure this path cannot: {blocked}"
                )
            shape = source_table_shape(
                src_cur, source_schema, source_table, source_cols
            )
            missing = [
                c for c in source_cols
                if c.lower() not in {k.lower() for k in shape.types}
            ]
            if missing:
                raise FastPathUnavailable(
                    f"source columns absent from catalog: {', '.join(missing)}"
                )
            # Decide index carry before the load so an index this path cannot
            # reproduce declines the whole route while the destination is still
            # empty, rather than after a full table has been copied.
            index_plan = plan_secondary_index_carry(
                src_cur,
                source_schema=source_schema,
                source_table=source_table,
                dest_schema=dest_schema,
                dest_table=dest_table,
                pairs=pairs,
            )
            constraints_before = None
            if replace_destination:
                # D195: DROP + CREATE rebuilt an existing destination from the
                # source's shape and dropped its CHECK / FK / DEFAULT / indexes
                # / comment. An existing table is emptied in place inside this
                # transaction instead; one whose column types differ from the
                # source declines to the row path rather than surviving as a
                # stale shell.
                from services.dest_overwrite_swap import (
                    pg_constraint_fingerprint,
                    pg_empty_live_for_overwrite,
                )

                existed = pg_empty_live_for_overwrite(
                    dst_cur,
                    schema=dest_schema or "public",
                    table=dest_table,
                    quote=_quote,
                    column_types=_pair_source_types(pairs, shape.types),
                )
                create = not existed
                if existed:
                    constraints_before = pg_constraint_fingerprint(
                        dst_cur, dest_schema or "public", dest_table, _quote
                    )
            else:
                from connectors.sql_identifiers import pg_regclass_literal
                from services.dest_overwrite_swap import pg_decline_live_type_drift

                dst_cur.execute(
                    "SELECT to_regclass(%s)",
                    (pg_regclass_literal(dest_schema or "public", dest_table),),
                )
                create = dst_cur.fetchone()[0] is None
                if not create:
                    # Under the same lock as the merge paths: no ALTER can land
                    # between this check and the COPY (a foreign table or view
                    # declines to the row path).
                    pg_lock_ordinary_table(dst_cur, dest_schema, dest_table)
                    pg_decline_live_type_drift(
                        dst_cur,
                        f"{_quote(dest_schema or 'public')}.{_quote(dest_table)}",
                        _pair_source_types(pairs, shape.types),
                        action="append",
                    )
            if create:
                try:
                    create_destination_like_source(
                        dst_cur, dest_schema, dest_table, pairs, shape
                    )
                except FastPathUnavailable:
                    raise
                except Exception as exc:  # noqa: BLE001 — CREATE failure is a catalog/lock condition
                    raise FastPathUnavailable(
                        f"cannot create destination like source: {exc}"
                    ) from exc

            dest_occupied = False
            if not create:
                dst_cur.execute(f"SELECT COUNT(*) FROM {dest_ref}")  # nosec B608
                dest_occupied = int(dst_cur.fetchone()[0]) > 0

            from services.copy_pg_mysql import (
                _jsonable_bound,
                mapped_single_pk,
                pg_mysql_copy_partitions,
                pg_mysql_copy_workers,
                pk_range_predicate,
            )

            pk_map = mapped_single_pk(list(shape.primary_key or []), pairs)
            cursor_where = (source_where or "").strip()
            if dest_occupied and pk_map is None and not cursor_where:
                raise FastPathUnavailable(
                    "append into non-empty PostgreSQL dest stays on the row path"
                )
            if cursor_where and dest_occupied:
                raise FastPathUnavailable(
                    "filtered COPY into occupied dest stays on the incremental staging path"
                )

            where_sql = f" WHERE {cursor_where}" if cursor_where else ""
            src_cur.execute(f"SELECT COUNT(*) FROM {source_ref}{where_sql}")  # nosec B608
            source_count = int(src_cur.fetchone()[0])
            workers = 1 if cursor_where else pg_mysql_copy_workers(source_count)
            n_parts = 1 if cursor_where else pg_mysql_copy_partitions(source_count, workers)
            partitions: list[dict[str, Any]] = []
            shard_mode = "serial"
            copy_split = "binary"
            predicates: list[str] = [""]
            skip_all = False

            if cursor_where:
                shard_mode = "cursor"
                copy_split = "cursor"
                predicates = [cursor_where]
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
                dest_ident = _quote(dest_pk)
                shard_mode = "pk"
                pk_declared = shape.types.get(src_pk) or ""
                if not pk_declared:
                    live_l = {k.lower(): v for k, v in shape.types.items()}
                    pk_declared = live_l.get(src_pk.lower()) or ""
                partitions = _plan_pg_pk_partitions(
                    src_cur, source_ref, src_ident, pk_declared, n_parts, source_count
                )
                if dest_occupied:
                    copy_split = "pk"
                    for part in partitions:
                        already = _pg_dest_range_count(
                            dst_cur, dest_ref, dest_ident, part
                        )
                        expected = int(part["source_count"])
                        # A count is not identity: skip only a range that holds this
                        # source range's keys (append of N new keys into N rows).
                        if already == expected and range_keys_match(
                            src_dialect="postgresql", src_cur=src_cur, src_ref=source_ref, src_ident=src_ident,
                            dst_dialect="postgresql", dst_cur=dst_cur, dst_ref=dest_ref, dst_ident=dest_ident,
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
                            from services.copy_pg_mysql import _pg_quoted_literal

                            pred = pk_range_predicate(
                                dest_ident,
                                _pg_quoted_literal(dst_cur, part["lo"])
                                if part.get("lo") is not None
                                else None,
                                _pg_quoted_literal(dst_cur, part["hi"])
                                if part.get("hi") is not None
                                else None,
                                null_shard=bool(part.get("null_shard")),
                            )
                            if not pred:
                                raise FastPathUnavailable(
                                    "refusing unbounded dest DELETE on resume"
                                )
                            dst_cur.execute(
                                f"DELETE FROM {dest_ref} WHERE {pred}"  # nosec B608
                            )
                            part["action"] = "reload"
                    predicates = [
                        str(p.get("predicate") or "")
                        for p in partitions
                        if p.get("action") in {"load", "reload"}
                    ]
                    skip_all = not predicates
                else:
                    predicates = [""]

            need_checksum = not skip_all
            source_digest = None
            if need_checksum:
                source_digest = postgresql_engine_checksum(
                    src_cur, source_ref, source_cols, where=cursor_where
                )
                if source_digest is None:
                    raise FastPathUnavailable("source digest unavailable")
                if int(source_digest.row_count) != source_count:
                    raise ValueError(
                        "COPY fast path refused: digest count "
                        f"{source_digest.row_count} != snapshot {source_count}"
                    )

            dest_copy_sql = (
                f"COPY {dest_ref} ({target_list}) FROM STDIN (FORMAT binary)"  # nosec B608
            )
            copied_any = False
            for pred in predicates:
                where = f" WHERE {pred}" if pred else ""
                _stream_copy(
                    src_cur,
                    dst_cur,
                    f"COPY (SELECT {source_list} FROM {source_ref}{where}) "  # nosec B608
                    "TO STDOUT (FORMAT binary)",
                    dest_copy_sql,
                )
                copied_any = True
            if copied_any:
                driver_rows = int(dst_cur.rowcount or 0)
                if driver_rows > 0 and len(predicates) == 1 and not predicates[0]:
                    if driver_rows != source_count:
                        raise ValueError(
                            "COPY fast path refused: driver rowcount "
                            f"{driver_rows} disagrees with the source snapshot "
                            f"({source_count} rows)"
                        )

            rows_copied = source_count

            # Build indexes after the bulk load, not before: on an empty table
            # each COPYed row would pay index maintenance, and building once over
            # the finished population is both faster and how a bulk restore does
            # it. A UNIQUE index that the source satisfied cannot fail here on
            # rows copied verbatim; if one somehow did, the surrounding
            # transaction rolls the whole load back rather than half-applying it.
            indexes_carried: list[str] = []
            if create:
                from connectors.sql_identifiers import pg_regclass_literal

                for index_name, index_sql in index_plan:
                    # Schema-fidelity settle emits the same CREATE INDEX at
                    # CREATE time. Building it again aborts the load with
                    # DuplicateTable after the rows are already in the
                    # transaction (pgvector source_id btree is the case that
                    # always has one).
                    dst_cur.execute(
                        "SELECT to_regclass(%s)",
                        (pg_regclass_literal(dest_schema or "public", index_name),),
                    )
                    if dst_cur.fetchone()[0] is not None:
                        indexes_carried.append(index_name)
                        continue
                    dst_cur.execute(index_sql)  # nosec B608 — identifiers quoted by planner
                    indexes_carried.append(index_name)

            dest_digest = None
            if need_checksum:
                dest_digest = postgresql_engine_checksum(dst_cur, dest_ref, target_cols)
                if dest_digest is None:
                    raise FastPathUnavailable("destination digest unavailable")
            dst_cur.execute(f"SELECT COUNT(*) FROM {dest_ref}")  # nosec B608
            dest_count = int(dst_cur.fetchone()[0])
            if dest_count != source_count:
                raise ValueError(
                    "COPY fast path refused: dest COUNT(*) "
                    f"{dest_count} != source snapshot {source_count}"
                )
            if shard_mode == "pk" and pk_map is not None:
                dest_ident = _quote(pk_map[1])
                for part in partitions:
                    dest_part = _pg_dest_range_count(
                        dst_cur, dest_ref, dest_ident, part
                    )
                    part["dest_count"] = dest_part
                    if dest_part != int(part["source_count"]):
                        raise ValueError(
                            "PK range dest COUNT "
                            f"{dest_part} != source {part['source_count']} "
                            f"(lo={part['lo']!r} hi={part['hi']!r})"
                        )

        proof_count = f"dest_count:{dest_count}"
        source_checksum = (
            source_digest.checksum if source_digest is not None else proof_count
        )
        target_checksum = (
            dest_digest.checksum if dest_digest is not None else proof_count
        )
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
        snapshot["copy_split"] = copy_split
        snapshot["engine_digest_target_columns"] = list(target_cols)
        snapshot["shard_mode"] = shard_mode if partitions else "serial"
        snapshot["copy_workers"] = 1
        snapshot["copy_partitions"] = len(partitions) or 1
        snapshot["partitions_skipped"] = sum(
            1 for p in partitions if p.get("action") == "skip"
        )
        snapshot["partition_proof"] = partition_proof
        proof_scope = (
            "partition_dest_count_equals_source_snapshot"
            if skip_all
            else (
                "mapped_column_checksum_and_dest_count_equals_source_snapshot"
                if not partition_proof
                else "mapped_column_checksum_and_partition_dest_count"
            )
        )
        result = FastPathResult(
            rows_copied=rows_copied,
            source_rows=source_count,
            source_checksum=source_checksum,
            target_rows=dest_count,
            target_checksum=target_checksum,
            source_snapshot=snapshot,
            indexes_carried=tuple(indexes_carried),
            proof_scope=proof_scope,
        )
        if constraints_before is not None:
            from services.dest_overwrite_swap import (
                pg_constraint_fingerprint,
                verify_constraint_set,
            )

            with dest_conn.cursor() as check_cur:
                verify_constraint_set(
                    constraints_before,
                    pg_constraint_fingerprint(
                        check_cur, dest_schema or "public", dest_table, _quote
                    ),
                    table=dest_ref,
                )
        if not result.verified:
            # The destination transaction has not committed, so refusing here
            # leaves the table as it was rather than half-replaced.
            dest_conn.rollback()
            source_conn.rollback()
            raise ValueError(
                "COPY fast path refused: destination does not match the source "
                f"snapshot (source {result.source_rows} rows / "
                f"{result.source_checksum}, destination {result.target_rows} rows / "
                f"{result.target_checksum})"
            )
        dest_conn.commit()
        dest_committed = True
        source_conn.commit()
        return result
    except Exception as failure:
        # A rollback after the destination committed is a no-op, not evidence.
        rolled_back = not dest_committed
        for conn in (dest_conn, source_conn):
            try:
                conn.rollback()
            except Exception as exc:
                rolled_back = False
                logger.debug("rollback after fast-path failure: %s", exc)
        from services.error_handling import TransferCancelled

        if isinstance(failure, TransferCancelled) and rolled_back:
            # C16: the whole copy (DDL, clear and rows) was one uncommitted
            # transaction and it rolled back — the route's evidence, not a
            # row-count guess.
            from services.job_status import mark_write_rolled_back

            mark_write_rolled_back(failure)
        raise
    finally:
        for conn in (dest_conn, source_conn):
            try:
                conn.close()
            except Exception as exc:
                logger.debug("close after fast path: %s", exc)
