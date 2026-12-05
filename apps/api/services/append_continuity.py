"""Destination continuity between verified runs (X-97).

Gate-8 proves the rows *this* append wrote, so the rows a prior run already
proved sit outside its scope. A tampered prior population (changed value,
deleted row, stray row) therefore passed every append check.

After each successful run we store an engine-side fingerprint of the whole
destination table (row count + canonical digest). Before the next append
writes anything, the destination is re-read and must match that fingerprint.
A mismatch fails the run before any write, so the destination is left in
exactly its pre-run state. Overwrite/upsert runs re-baseline; other modes drop
the baseline so a later append never compares against a stale state.
"""

from __future__ import annotations

import logging
import os
import threading
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from services.atomic_file import write_json_atomic
from services.fingerprint_rules import FINGERPRINT_VERSION, VERSION_KEY
from services.platform_config import data_dir

logger = logging.getLogger(__name__)

STORE_FILENAME = "append_continuity.json"
REBASELINE_ENDPOINT = "POST /api/v1/transfer/continuity/rebaseline"
#: Both doors to the same audited action — the Pilot/MCP tool and the REST
#: route. Naming only the route left MCP operators hand-crafting HTTP (D100).
REBASELINE_REMEDY = f"MCP tool rebaseline_transfer, or {REBASELINE_ENDPOINT}"
RECOVERY_HINT = (
    "To recover: investigate the change. If the current destination is "
    f"correct, accept it as the new baseline ({REBASELINE_REMEDY}) "
    "(audited; a reason is required), or re-run with full_refresh_overwrite "
    "to rebuild it from the source."
)


MISSING_RECOVERY_HINT = (
    "To recover: if the table was removed on purpose, accept the removal "
    f"({REBASELINE_REMEDY}; audited, a reason is required) so the next append "
    "starts a new verified history, or re-run with full_refresh_overwrite to "
    "rebuild it from the source."
)

#: Stable code on every continuity refusal (error_details.error_code, and the
#: job's error_code): the retry policy and the schedule park read this, never
#: the refusal's wording (QA C9 review).
CONTINUITY_ERROR_CODE = "DESTINATION_CONTINUITY"
#: The one mismatch a later attempt can change: the catalog did not answer
#: (a blip is not a drop, D266). Every other mismatch is deterministic.
TRANSIENT_CONTINUITY_MISMATCHES = frozenset({"unreadable", "unsaved_watermark"})

_FILE_ENGINES = frozenset({"sqlite", "duckdb"})
#: Engines whose catalog the shared SQLAlchemy object-identity probe can read.
_SQL_PROBE_ENGINES = frozenset({"sqlite", "postgresql", "mysql", "mariadb", "sqlserver", "mssql"})


def store_path() -> Path:
    """Baseline file under the shared ``DATAFLOW_DATA_DIR`` resolver."""
    return data_dir() / STORE_FILENAME
COLLECTION = "append_continuity"

CONTINUITY_ENGINES = frozenset(
    {
        "sqlite",
        "postgresql",
        "mysql",
        "mariadb",
        "mongodb",
        "sqlserver",
        "mssql",
        "azure_sql",
        "duckdb",
        "sftp",
        "s3",
    }
)

_lock = threading.Lock()


@dataclass(frozen=True)
class ContinuityTarget:
    db_type: str
    cfg: dict[str, Any]
    schema: str
    table: str
    key: str
    path: str = ""
    #: The same physical table under its other identity spelling. A job
    #: started from a saved connector keys on ``id:<connector_id>``; an
    #: endpoint rebuilt from that connector's host keys on ``host:<h>:<p>``.
    #: Both name one table, so an audited rebaseline covers both (D204).
    alt_keys: tuple[str, ...] = ()

    @property
    def all_keys(self) -> tuple[str, ...]:
        return (self.key, *self.alt_keys)


class ContinuityStoreCorrupt(RuntimeError):
    """The baseline store exists but cannot be read as a baseline map."""


@dataclass(frozen=True)
class ContinuityViolation:
    message: str
    details: dict[str, Any] = field(default_factory=dict)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _dsn_identity(connection_string: str) -> str:
    """Host/port/path of a DSN — never its credentials."""
    raw = (connection_string or "").strip()
    if not raw:
        return ""
    try:
        parts = urlsplit(raw)
        host = parts.hostname or ""
        port = parts.port or ""
        return f"{parts.scheme}://{host}:{port}{parts.path}"
    except ValueError:
        return ""


def resolve_target(endpoint: Any) -> ContinuityTarget | None:
    """Destination identity + read config, or ``None`` when not covered."""
    if endpoint is None:
        return None
    table = str(
        getattr(endpoint, "table", "") or getattr(endpoint, "collection", "") or ""
    ).strip()
    if not table:
        return None
    from services.dialect_profiles import schema_from_cfg
    from services.sync_cursor import route_endpoint_identity
    from src.transfer.adapters import resolve_connector_config
    from src.transfer.connector_capabilities import resolve_driver_type

    cfg = resolve_connector_config(endpoint)
    declared = str(cfg.get("type") or getattr(endpoint, "format", "") or "").lower()
    # The declared engine wins when covered: the driver resolver folds some
    # covered engines (duckdb -> generic_sql) into families that are not.
    db_type = (
        declared
        if declared in CONTINUITY_ENGINES
        else resolve_driver_type(declared).lower()
    )
    if db_type not in CONTINUITY_ENGINES:
        return None
    schema = str(schema_from_cfg(db_type, cfg) or "")
    database = str(cfg.get("database") or "")
    if db_type == "sqlite":
        from connectors.sqlite_common import sqlite_file_path

        database = sqlite_file_path(
            database,
            str(cfg.get("connection_string") or ""),
            str(cfg.get("host") or ""),
        )
        if not database or database == ":memory:":
            return None
    elif db_type == "duckdb":
        database = os.path.abspath(os.path.expanduser(database)) if database else ""
        if not database or database == ":memory:":
            return None
    # File engines are identified by their path alone: the engine fills a
    # placeholder host during a run, which must not change the key.
    ident = "" if db_type in _FILE_ENGINES else route_endpoint_identity(endpoint)
    dsn = _dsn_identity(str(cfg.get("connection_string") or ""))

    def _key(identity: str) -> str:
        return "|".join([db_type, identity, dsn, database, schema, table])

    alt_keys: tuple[str, ...] = ()
    if ident.startswith("id:") and cfg.get("host"):
        host_ident = route_endpoint_identity(
            {
                "host": cfg.get("host"),
                "port": cfg.get("port"),
                "format": getattr(endpoint, "format", "") or cfg.get("type"),
            }
        )
        if host_ident and host_ident != ident:
            alt_keys = (_key(host_ident),)
    return ContinuityTarget(
        db_type,
        cfg,
        schema,
        table,
        _key(ident),
        database if db_type in _FILE_ENGINES else "",
        alt_keys,
    )


#: Gate-8 Python fingerprint under rules version 1. Retired: those rules are
#: gone, so a baseline carrying this name (or no name — it predates the field)
#: can no longer be recomputed and is never compared with a fresh digest.
LEGACY_ALGO = "gate8_python_v0"
#: Gate-8 Python fingerprint under the current rules; the name carries the
#: fingerprint version so a rule change retires it the same way.
GATE8_ALGO = f"gate8_python_fp{FINGERPRINT_VERSION}"


def is_retired_algo(algo: str | None) -> bool:
    """A Gate-8 Python algorithm of an older fingerprint version."""
    name = str(algo or LEGACY_ALGO)
    return name.startswith("gate8_python_") and name != GATE8_ALGO


def preferred_algo(db_type: str) -> str:
    from services.continuity_digest import ALGO, SUPPORTED

    return ALGO if db_type in SUPPORTED else GATE8_ALGO


def fingerprint(
    target: ContinuityTarget, algo: str | None = None
) -> dict[str, Any] | None:
    """Full-table ``{rows, checksum, algo[, columns]}`` with the given algorithm."""
    from services import continuity_digest

    algo = algo or preferred_algo(target.db_type)
    if algo == continuity_digest.ALGO:
        if target.db_type not in continuity_digest.SUPPORTED:
            return None
        return continuity_digest.digest(
            target.db_type,
            target.cfg,
            schema=target.schema,
            table=target.table,
            path=target.path,
        )
    if algo != GATE8_ALGO:
        # A retired algorithm cannot be recomputed (see ``_rebaseline_retired``).
        return None
    fp = _gate8_fingerprint(target)
    if fp is not None:
        fp["algo"] = GATE8_ALGO
        fp[VERSION_KEY] = FINGERPRINT_VERSION
    return fp


def _gate8_fingerprint(target: ContinuityTarget) -> dict[str, Any] | None:
    """Gate-8 Python fingerprint, for engines without an in-engine digest."""
    from services.reconciliation import EMPTY_POPULATION_DIGEST, verify_target

    rows, checksum = verify_target(
        target.db_type,
        target.cfg,
        schema=target.schema,
        table_name=target.table,
        fallback_rows=-1,
        fallback_checksum="",
        target_columns=None,
        limit=0,
    )
    if rows is None or int(rows) < 0:
        from services.dest_precount import destination_row_count

        counted = destination_row_count(
            target.db_type, target.cfg, schema=target.schema, table_name=target.table
        )
        if counted == 0:
            return {"rows": 0, "checksum": EMPTY_POPULATION_DIGEST}
        return None
    if int(rows) == 0:
        return {"rows": 0, "checksum": EMPTY_POPULATION_DIGEST}
    if not checksum:
        return None
    return {"rows": int(rows), "checksum": str(checksum)}


def _collection():  # type: ignore[no-untyped-def]
    try:
        from services.mongodb_service import get_mongodb_service

        mongo = get_mongodb_service()
        if not mongo or type(mongo).__name__ == "MemoryMongoDBService":
            return None
        if getattr(mongo, "client", None):
            db = mongo.get_database()
            if db is not None:
                return db[COLLECTION]
    except Exception as exc:  # noqa: BLE001
        logger.warning("append continuity store: Mongo unavailable: %s", exc)
    return None


def _load_file() -> dict[str, Any]:
    import json

    path = store_path()
    if not path.exists():
        return {}
    # A store that exists but cannot be read is not "no baselines": reading it
    # as empty would pass every covered append unchecked, and saving over it
    # would silently drop every other table's baseline.
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:  # noqa: BLE001
        raise ContinuityStoreCorrupt(
            f"append continuity store {path} is unreadable: {exc}"
        ) from exc
    if not isinstance(data, dict):
        raise ContinuityStoreCorrupt(
            f"append continuity store {path} is not a baseline map "
            f"(found {type(data).__name__})"
        )
    return data


def load_baseline(key: str) -> dict[str, Any] | None:
    coll = _collection()
    if coll is not None:
        doc = coll.find_one({"key": key}, {"_id": 0})
        return dict(doc) if doc else None
    with _lock:
        entry = _load_file().get(key)
    return dict(entry) if isinstance(entry, dict) else None


def save_baseline(
    key: str, fp: dict[str, Any], job_id: str, *, extra: dict[str, Any] | None = None
) -> None:
    entry = {
        **(extra or {}),
        "key": key,
        "rows": int(fp["rows"]),
        "checksum": str(fp["checksum"]),
        "algo": str(fp.get("algo") or LEGACY_ALGO),
        VERSION_KEY: fp.get(VERSION_KEY),
        "columns": fp.get("columns"),
        "unreadable": bool(fp.get("unreadable")),
        "job_id": job_id,
        "recorded_at": _now(),
    }
    coll = _collection()
    if coll is not None:
        coll.replace_one({"key": key}, entry, upsert=True)
        return
    with _lock:
        # A corrupt store must never be silently overwritten — the only
        # sanctioned recovery is the audited rebaseline() path, which
        # removes the file explicitly after its audit event is durable.
        data = _load_file()
        data[key] = entry
        write_json_atomic(store_path(), data, indent=2)


def clear_baseline(key: str) -> None:
    coll = _collection()
    if coll is not None:
        coll.delete_one({"key": key})
        return
    with _lock:
        data = _load_file()
        if data.pop(key, None) is not None:
            write_json_atomic(store_path(), data, indent=2)


def effective_sync_mode(request: Any) -> str | None:
    """The route's sync mode, or ``None`` for multi-stream requests."""
    from services.sync_cursor import (
        resolve_effective_sync_mode,
        resolve_selected_sync_contracts,
    )

    contracts = resolve_selected_sync_contracts(
        getattr(request, "stream_contracts", None)
    )
    if len(contracts) > 1:
        return None
    contract = contracts[0] if contracts else None
    return resolve_effective_sync_mode(
        getattr(request, "sync_mode", "") or "",
        contract.sync_mode if contract else None,
    )


def compare(
    table: str,
    baseline: dict[str, Any],
    current: dict[str, Any] | None,
    *,
    dest_missing: bool | None = None,
) -> ContinuityViolation | None:
    """Verifier: ``None`` when ``current`` equals the stored ``baseline``."""
    exp_rows = int(baseline.get("rows") or 0)
    exp_chk = str(baseline.get("checksum") or "")
    details: dict[str, Any] = {
        "reason": "destination_continuity_mismatch",
        "error_code": CONTINUITY_ERROR_CODE,
        "verification_status": "failed",
        "table": table,
        "expected_rows": exp_rows,
        "expected_checksum": exp_chk,
        "baseline_job_id": baseline.get("job_id"),
        "baseline_recorded_at": baseline.get("recorded_at"),
        "recovery": RECOVERY_HINT,
    }
    if baseline.get("unreadable"):
        details.update(found_rows=None, found_checksum=None, mismatch="no_baseline_fingerprint")
        return ContinuityViolation(
            f"Verification failed for table '{table}': the destination could not "
            "be fingerprinted after the last run "
            f"({baseline.get('job_id')}), so there is no verified baseline to "
            "prove it is unchanged. Nothing was written; the destination is "
            f"unchanged. {RECOVERY_HINT}",
            details,
        )
    base_algo = str(baseline.get("algo") or LEGACY_ALGO)
    if current is not None and str(current.get("algo") or LEGACY_ALGO) != base_algo:
        # Digests from different algorithms are never comparable: fail closed.
        current = None
    if current is not None:
        schema_violation = _schema_drift(table, baseline, current, details)
        if schema_violation is not None:
            return schema_violation
    if current is None and dest_missing is True:
        details.update(
            found_rows=None,
            found_checksum=None,
            mismatch="destination_missing",
            recovery=MISSING_RECOVERY_HINT,
        )
        return ContinuityViolation(
            f"Verification failed for table '{table}': the table no longer "
            f"exists, but the last verified run ({baseline.get('job_id')}) left "
            f"{exp_rows} row{'s' if exp_rows != 1 else ''} in it. It was dropped, "
            "or this run points at a different database. An append would "
            "recreate it without that history and still report success. "
            f"Nothing was written. {MISSING_RECOVERY_HINT}",
            details,
        )
    if current is None:
        details.update(found_rows=None, found_checksum=None, mismatch="unreadable")
        return ContinuityViolation(
            f"Verification failed for table '{table}': the destination could "
            "not be re-read to prove it is unchanged since the last verified "
            f"run ({baseline.get('job_id')}). Nothing was written; the "
            f"destination is unchanged. {RECOVERY_HINT}",
            details,
        )
    got_rows = int(current["rows"])
    got_chk = str(current["checksum"])
    if got_rows == exp_rows and got_chk == exp_chk:
        return None
    if got_rows != exp_rows:
        delta = got_rows - exp_rows
        mismatch = "row_count"
        what = (
            f"row count {exp_rows} → {got_rows} "
            f"({abs(delta)} row{'s' if abs(delta) != 1 else ''} "
            f"{'added' if delta > 0 else 'removed'})"
        )
        if got_chk != exp_chk:
            what += " and the value digest differs"
    else:
        mismatch = "checksum"
        what = (
            f"value digest differs at the same row count ({got_rows}) — rows "
            "were changed, or deleted and replaced"
        )
    details.update(found_rows=got_rows, found_checksum=got_chk, mismatch=mismatch)
    return ContinuityViolation(
        f"Verification failed for table '{table}': the destination changed "
        f"since the last verified run ({baseline.get('job_id')}): {what}. "
        f"Expected digest {exp_chk[:12]}…, found {got_chk[:12]}…. Rows were "
        "modified, deleted or added outside this pipeline, so an append "
        "cannot be proven on top of them. Nothing was written; the "
        f"destination is unchanged. {RECOVERY_HINT}",
        details,
    )


def _schema_drift(
    table: str,
    baseline: dict[str, Any],
    current: dict[str, Any],
    details: dict[str, Any],
) -> ContinuityViolation | None:
    old, new = baseline.get("columns"), current.get("columns")
    if old is None or new is None:
        return None
    old_t = {str(c[0]): str(c[1]) for c in old}
    new_t = {str(c[0]): str(c[1]) for c in new}
    if old_t == new_t:
        return None
    added = sorted(set(new_t) - set(old_t))
    dropped = sorted(set(old_t) - set(new_t))
    retyped = sorted(c for c in set(old_t) & set(new_t) if old_t[c] != new_t[c])
    parts = []
    if added:
        parts.append(f"added {added}")
    if dropped:
        parts.append(f"dropped {dropped}")
    if retyped:
        parts.append(
            "retyped " + ", ".join(f"{c} {old_t[c]} → {new_t[c]}" for c in retyped)
        )
    details.update(
        mismatch="schema",
        reason="destination_schema_changed",
        columns_added=added,
        columns_dropped=dropped,
        columns_retyped=retyped,
        found_rows=current.get("rows"),
    )
    return ContinuityViolation(
        f"Verification failed for table '{table}': the destination schema "
        f"changed since the last verified run ({baseline.get('job_id')}): "
        f"{'; '.join(parts)} (a rename shows as one dropped and one added "
        "column). This is a schema change, not a data mismatch; the data was "
        "not compared. Nothing was written; the destination is unchanged. "
        f"{RECOVERY_HINT}",
        details,
    )


def _upgrade_algo(target: ContinuityTarget, baseline: dict[str, Any]) -> None:
    """After a pass under an older algorithm, re-baseline with the preferred one (audited)."""
    new_algo = preferred_algo(target.db_type)
    old_algo = str(baseline.get("algo") or LEGACY_ALGO)
    if new_algo == old_algo:
        return
    fp = fingerprint(target, new_algo)
    if fp is None:
        return
    from services.audit_log import append_audit_event

    append_audit_event(
        action="append_continuity.algo_upgraded",
        resource=f"table:{target.table}",
        actor="system",
        level="info",
        outcome="success",
        details={
            "db_type": target.db_type,
            "table": target.table,
            "from_algo": old_algo,
            "to_algo": new_algo,
            "verified_rows": baseline.get("rows"),
            "baseline_job_id": baseline.get("job_id"),
        },
    )
    save_baseline(target.key, fp, str(baseline.get("job_id") or "algo-upgrade"))


def _rebaseline_retired(
    target: ContinuityTarget, baseline: dict[str, Any]
) -> ContinuityViolation | None:
    """Carry a baseline of a retired fingerprint version over to the current one.

    Its digest was computed under rules that no longer exist, so comparing it
    with a fresh digest would report every such table as "changed since the
    last verified run". The row count is version-independent and is still
    enforced; the value digest is re-read and recorded under the current
    version, with an audit event saying the values were not re-proven.
    """
    old_algo = str(baseline.get("algo") or LEGACY_ALGO)
    try:
        current = fingerprint(target)
    except Exception:  # noqa: BLE001 — unreadable is decided by compare()
        logger.warning("continuity re-read failed for %s", target.table, exc_info=True)
        current = None
    if current is None:
        missing = None
        try:
            missing = destination_missing(target)
        except Exception:  # noqa: BLE001 — unknown stays unknown
            missing = None
        return compare(target.table, baseline, None, dest_missing=missing)
    if int(current.get("rows") or 0) != int(baseline.get("rows") or 0):
        return compare(
            target.table,
            baseline,
            {"rows": int(current.get("rows") or 0), "checksum": "", "algo": old_algo},
        )
    from services.audit_log import append_audit_event

    append_audit_event(
        action="append_continuity.fingerprint_version_rebaselined",
        resource=f"table:{target.table}",
        actor="system",
        level="warning",
        outcome="success",
        details={
            "db_type": target.db_type,
            "table": target.table,
            "from_algo": old_algo,
            "to_algo": str(current.get("algo") or ""),
            "to_fingerprint_version": FINGERPRINT_VERSION,
            "verified_rows": baseline.get("rows"),
            "baseline_job_id": baseline.get("job_id"),
            "values_reproven": False,
            "note": (
                "The stored value digest was computed under retired fingerprint "
                "rules and cannot be compared. The row count matched; the digest "
                "was re-read and recorded under the current rules."
            ),
        },
    )
    save_baseline(target.key, current, str(baseline.get("job_id") or "fingerprint-upgrade"))
    return None


def destination_missing(target: ContinuityTarget) -> bool | None:
    """Whether the baselined table is gone — ``None`` when it cannot be decided.

    File engines are checked on disk first: opening a missing SQLite path would
    create an empty database, a write the caller has promised not to make.
    """
    if target.path:
        if not os.path.exists(target.path):
            return True
        if target.db_type == "duckdb":
            return None
    if target.db_type not in _SQL_PROBE_ENGINES:
        return None
    from services.preflight_cursor_gate import dest_object_missing

    cfg = dict(target.cfg)
    if target.path:
        cfg["database"] = target.path
    return dest_object_missing(target.db_type, cfg, target.table)


def _router_tables(request: Any) -> list[str]:
    """The route tables a shape-router run writes (``targets`` or ``{dest}__{route}``).

    The same naming as ``src.transfer.stream_routes._split_routed_batch``. A
    routed run never writes the request's destination table itself, so that
    table cannot be the continuity target.
    """
    raw = getattr(request, "shape_recipe", None)
    if not raw:
        return []
    try:
        from services.shape_models import ShapeRecipe

        recipe = raw if isinstance(raw, ShapeRecipe) else ShapeRecipe.parse(raw)
    except Exception:  # noqa: BLE001 - an unparseable recipe is refused elsewhere
        return []
    step = recipe.router_step
    if step is None:
        return []
    dest_table = str(getattr(getattr(request, "destination", None), "table", "") or "")
    targets = dict(step.options.get("targets") or {})
    names = [str(r.get("name") or "") for r in step.options.get("routes") or []]
    return list(dict.fromkeys(str(targets.get(n) or f"{dest_table}__{n}") for n in names if n))


def resolve_targets(request: Any) -> list[ContinuityTarget]:
    """Every table this run's continuity covers: the route tables of a routed
    run, else the destination table."""
    import dataclasses

    endpoint = getattr(request, "destination", None)
    tables = _router_tables(request)
    if tables and dataclasses.is_dataclass(endpoint) and not isinstance(endpoint, type):
        out = []
        for table in tables:
            target = resolve_target(dataclasses.replace(endpoint, table=table))
            if target is not None:
                out.append(target)
        return out
    target = resolve_target(endpoint)
    return [target] if target is not None else []


def check_before_write(
    request: Any, *, resume: bool = False, job_id: str = ""
) -> ContinuityViolation | None:
    """Fail an append whose destination drifted since the last verified run.

    ``job_id`` is the run asking: a new job may adopt the rows a failed run
    kept as its baseline, a retry of that same job never (D370).
    """
    if resume:
        return None
    from services.sync_cursor import is_append_sync

    mode = effective_sync_mode(request)
    if mode is None or not is_append_sync(mode):
        return None
    from services.watermark_unsaved import complete_pending

    for target in resolve_targets(request):
        violation = _check_target(target, job_id=job_id)
        if violation is None:
            # The destination is what the last verified run left: save the
            # mark that run could not (round 14) before this one reads.
            violation = complete_pending(target, load_baseline(target.key))
        if violation is not None:
            return violation
    return None


def _check_target(target: ContinuityTarget, *, job_id: str = "") -> ContinuityViolation | None:
    try:
        pending = unfinished_append(target)
        baseline = load_baseline(target.key)
    except ContinuityStoreCorrupt as exc:
        logger.error("append continuity: %s", exc)
        return ContinuityViolation(
            f"Verification failed for table '{target.table}': the append "
            "continuity baseline store could not be read, so there is no way to "
            "prove the destination is unchanged since the last verified run. "
            "Nothing was written; the destination is unchanged. To recover: "
            "restore the baseline store from backup, or repair it; then re-run.",
            {
                "table": target.table,
                "mismatch": "baseline_store_unreadable",
                "store_error": str(exc),
            },
        )
    if pending:
        # A failed append left rows here (audit H3): say that, rather than
        # "changed outside this pipeline", and never append on top of them.
        return _unfinished_violation(target, pending)
    if not baseline:
        return None
    from services import continuity_kept_write as kept

    own = kept.own_adopted_baseline(target, baseline, job_id=job_id)
    if own is not None:
        return own
    if is_retired_algo(baseline.get("algo")) and not baseline.get("unreadable"):
        return _rebaseline_retired(target, baseline)
    try:
        current = fingerprint(target, str(baseline.get("algo") or LEGACY_ALGO))
    except Exception:  # noqa: BLE001
        logger.warning("continuity re-read failed for %s", target.table, exc_info=True)
        current = None
    missing = None
    if current is None and not baseline.get("unreadable"):
        try:
            missing = destination_missing(target)
        except Exception:  # noqa: BLE001 — unknown stays unknown
            missing = None
    violation = compare(target.table, baseline, current, dest_missing=missing)
    if violation is not None and current is not None:
        # The difference may be the rows this pipeline's own failed run kept (D370).
        adopt, refusal = kept.judge(target, baseline, current, job_id=job_id)
        if adopt:
            kept.adopt(target, baseline, current, job_id=job_id)
            return None
        violation = refusal or violation
    if violation is None:
        try:
            _upgrade_algo(target, baseline)
        except Exception:  # noqa: BLE001
            logger.warning("continuity algo upgrade skipped for %s", target.table, exc_info=True)
    return violation


#: The run whose baseline is still to be recorded, bound around the engine body
#: so the terminal success write can record it first (see
#: ``record_before_success_status``).
_PENDING_BASELINE: ContextVar[dict[str, Any] | None] = ContextVar(
    "append_continuity_pending_baseline", default=None
)


@contextmanager
def baseline_before_success(request: Any, job_id: str) -> Iterator[dict[str, Any]]:
    """Bind this run so its baseline is recorded before ``completed`` is visible.

    The success status used to be stored first and the baseline after, still
    on the job's worker: an append started in between (a schedule, an
    operator, the next tool call) compared the destination, which already
    held this run's rows, with the previous run's baseline and was refused as
    a destination changed outside the pipeline. On a large table that window
    is the whole fingerprint read.
    """
    pending: dict[str, Any] = {"request": request, "job_id": job_id, "done": False}
    token = _PENDING_BASELINE.set(pending)
    try:
        yield pending
    finally:
        _PENDING_BASELINE.reset(token)


def _record_once(pending: dict[str, Any], result: Any) -> None:
    if pending.get("done"):
        return
    pending["done"] = True
    try:
        record_after_run(pending["request"], pending["job_id"], result)
    except Exception:  # noqa: BLE001 - a baseline failure never fails the run
        logger.warning(
            "Continuity baseline not recorded for %s", pending["job_id"], exc_info=True
        )


@dataclass(frozen=True)
class _Succeeded:
    success: bool = True
    destination_summary: Any = None


def record_before_success_status(summary: Any = None) -> None:
    """Record the bound run's baseline; called just before the success write."""
    pending = _PENDING_BASELINE.get()
    if pending is not None:
        _record_once(pending, _Succeeded(destination_summary=summary))


def record_after_run_once(pending: dict[str, Any], result: Any) -> None:
    """After the engine body: record the baseline unless the success write did."""
    _record_once(pending, result)


def record_after_run(request: Any, job_id: str, result: Any) -> None:
    """Re-baseline after a successful run; drop the baseline otherwise unknown."""
    if not getattr(result, "success", False):
        return
    mode = effective_sync_mode(request)
    summary = getattr(result, "destination_summary", None)
    for target in resolve_targets(request):
        _record_target(target, mode, job_id, summary=summary)


def _record_target(target: ContinuityTarget, mode: str | None, job_id: str, *, summary: Any = None) -> None:
    from services.sync_cursor import is_append_sync, is_overwrite_sync, requires_upsert

    _clear_accepted_reset(target)
    from services.continuity_kept_write import clear_kept_write

    clear_kept_write(target)  # this verified run's baseline supersedes it
    if mode is not None and is_overwrite_sync(mode):
        # Only a rebuild settles a failed append's leftover rows. Any other
        # success (a one-row upsert) proved its own rows, not that the table
        # no longer holds the batch the next append would write again (M1).
        _settle_unfinished_append(target, job_id=job_id, sync_mode=mode)
    if mode is None or not (
        is_append_sync(mode) or is_overwrite_sync(mode) or requires_upsert(mode)
    ):
        clear_baseline(target.key)
        return
    try:
        fp = fingerprint(target)
    except Exception:  # noqa: BLE001
        logger.warning("continuity baseline read failed for %s", target.table, exc_info=True)
        fp = None
    if fp is None:
        # Never drop to "no baseline": that would pass the next append unchecked.
        logger.error(
            "append continuity: %s table '%s' could not be fingerprinted after "
            "job %s; the next append will fail until it is re-baselined",
            target.db_type,
            target.table,
            job_id,
        )
        fp = {
            "rows": -1,
            "checksum": "",
            "algo": preferred_algo(target.db_type),
            "unreadable": True,
        }
    save_baseline(target.key, fp, job_id)
    if is_append_sync(mode):
        _record_unsaved_watermark(target, job_id, summary)


def _record_unsaved_watermark(target: ContinuityTarget, job_id: str, summary: Any) -> None:
    """This verified append's refused mark, for the next append to save first (round 14)."""
    from services.watermark_unsaved import PENDING_PREFIX, pending_from

    entry = pending_from(summary)
    if entry is None:
        clear_baseline(PENDING_PREFIX + target.key)
        return
    save_baseline(
        PENDING_PREFIX + target.key,
        {"rows": 0, "checksum": "unsaved-watermark", "algo": "marker"},
        job_id,
        extra={k: entry.get(k) for k in ("cursor_key", "watermark", "metadata", "stored")},
    )
    entry["next_run"] = "completes"


#: An audited rebaseline that accepted a dropped or emptied destination. The
#: incremental cursor still claims its history is at rest there, so the cursor
#: reset gate (D100) reads this marker as the operator's decision and lets the
#: next append start a new history from the watermark. One-shot: the next
#: verified run's baseline clears it (QA C9).
ACCEPTED_RESET_PREFIX = "accepted_reset:"


#: A full-refresh append that failed after committing rows into a table that
#: already held some. The rows cannot be removed (no key list is the batch),
#: so the next append would write them a second time. The marker makes that
#: next append a refusal until the state is settled: an audited rebaseline, or
#: a full-refresh overwrite that succeeds (it rebuilds the table; audited too).
UNFINISHED_APPEND_PREFIX = "unfinished_append:"
_UNFINISHED_CHECKSUM = "unfinished-append:rows_before="
UNFINISHED_RECOVERY_HINT = (
    "To recover: remove the failed run's rows and accept the destination "
    f"({REBASELINE_REMEDY}; audited, a reason is required), accept it as it is "
    "the same way if those rows should stay, or re-run with "
    "full_refresh_overwrite to rebuild the table from the source."
)


def record_unfinished_append(
    endpoint: Any, *, job_id: str, rows_before: int, rows_committed: int
) -> bool:
    """Remember that ``job_id`` left ``rows_committed`` rows behind when it failed."""
    if int(rows_committed or 0) <= 0:
        return False
    target = resolve_target(endpoint)
    if target is None:
        return False
    save_baseline(
        UNFINISHED_APPEND_PREFIX + target.key,
        {
            "rows": int(rows_committed),
            "checksum": f"{_UNFINISHED_CHECKSUM}{int(rows_before)}",
            "algo": "marker",
        },
        str(job_id or ""),
    )
    return True


def unfinished_append(target: ContinuityTarget | None) -> dict[str, Any] | None:
    """The unsettled failed append on this table, or ``None``."""
    if target is None:
        return None
    entry = load_baseline(UNFINISHED_APPEND_PREFIX + target.key)
    checksum = str((entry or {}).get("checksum") or "")
    if not entry or not checksum.startswith(_UNFINISHED_CHECKSUM):
        return None
    try:
        rows_before = int(checksum[len(_UNFINISHED_CHECKSUM):])
    except ValueError:
        rows_before = 0
    return {
        "job_id": str(entry.get("job_id") or ""),
        "rows_committed": int(entry.get("rows") or 0),
        "rows_before": rows_before,
        "recorded_at": entry.get("recorded_at"),
    }


def clear_unfinished_append(target: ContinuityTarget | None) -> dict[str, Any] | None:
    """Drop the marker; returns what it held. Never raises."""
    try:
        pending = unfinished_append(target)
        if pending:
            clear_baseline(UNFINISHED_APPEND_PREFIX + target.key)  # type: ignore[union-attr]
        return pending
    except Exception:  # noqa: BLE001
        logger.warning("unfinished-append marker not cleared", exc_info=True)
        return None


def _settle_unfinished_append(target: ContinuityTarget, *, job_id: str, sync_mode: str) -> None:
    """A verified overwrite rebuilt the table: drop the marker, audited first."""
    pending = unfinished_append(target)
    if not pending:
        return
    from services.audit_log import append_audit_event

    append_audit_event(
        action="append_continuity.unfinished_append_settled",
        resource=f"table:{target.table}",
        actor="system",
        level="info",
        outcome="success",
        details={
            "db_type": target.db_type,
            "table": target.table,
            "unfinished_job_id": pending["job_id"],
            "rows_committed": pending["rows_committed"],
            "rows_before": pending["rows_before"],
            "settled_by_job_id": str(job_id or ""),
            "sync_mode": sync_mode,
        },
    )
    clear_unfinished_append(target)


def _unfinished_violation(
    target: ContinuityTarget, pending: dict[str, Any]
) -> ContinuityViolation:
    committed, before = int(pending["rows_committed"]), int(pending["rows_before"])
    return ContinuityViolation(
        f"Verification failed for table '{target.table}': an earlier append "
        f"(job {pending['job_id'] or 'unknown'}) failed after committing "
        f"{committed:,} row(s) to it and those rows were left in place (the table "
        f"held {before:,} row(s) before that run). Appending the source again "
        "would write them a second time. Nothing was written; the destination "
        f"is unchanged. {UNFINISHED_RECOVERY_HINT}",
        {
            "reason": "destination_continuity_mismatch",
            "error_code": CONTINUITY_ERROR_CODE,
            "verification_status": "failed",
            "table": target.table,
            "mismatch": "unfinished_append",
            "unfinished_job_id": pending["job_id"],
            "rows_committed": committed,
            "rows_before": before,
            "recorded_at": pending.get("recorded_at"),
            "recovery": UNFINISHED_RECOVERY_HINT,
        },
    )


def _accepted_reset_key(target: ContinuityTarget) -> str:
    """The marker's key: the saved connector's own identity, never a shared one.

    Two workspaces' connectors can name one physical table, and both then
    carry the same ``host:<h>:<p>`` alt key. Acceptance is one workspace's
    decision about its own route, so it is keyed only on ``id:<connector>``
    (or a file engine's own path). An inline host endpoint records none.
    """
    if target.db_type in _FILE_ENGINES or "|id:" in target.key:
        return ACCEPTED_RESET_PREFIX + target.key
    return ""


def destination_reset_accepted(endpoint: Any) -> bool:
    """True when an audited rebaseline accepted this destination's removal or emptying."""
    try:
        target = resolve_target(endpoint)
        if target is None:
            return False
        key = _accepted_reset_key(target)
        return bool(key) and bool(load_baseline(key))
    except Exception:  # noqa: BLE001 - an unreadable marker accepts nothing
        return False


def _clear_accepted_reset(target: ContinuityTarget) -> None:
    for key in [k for k in (_accepted_reset_key(target),) if k]:
        try:
            if load_baseline(key):
                clear_baseline(key)
        except Exception:  # noqa: BLE001
            logger.warning("accepted-reset marker not cleared for %s", key, exc_info=True)


def _keys_this_rebaseline_owns(target: ContinuityTarget, endpoint: Any) -> tuple[str, ...]:
    """The keys an audited rebaseline may move (QA C9 review 2).

    The connector's own ``id:<connector>`` key always. The ``host:<h>:<p>`` alt
    key (D204: a job rebuilt from the host reads it) only when no other
    workspace's connector resolves to the same physical table — otherwise
    workspace A's rebaseline would move workspace B's baseline. When that
    cannot be decided, the alt key is treated as shared and left alone.
    """
    if not target.alt_keys:
        return (target.key,)
    connector_id = str(getattr(endpoint, "connector_id", "") or "").strip()
    try:
        from services.connector_store import _load_all
        from src.transfer.models import EndpointConfig

        connectors = list(_load_all())
    except Exception:  # noqa: BLE001
        return (target.key,)
    owner = next((c for c in connectors if c.id == connector_id), None)
    if owner is None:
        try:
            from services.connector_store import get_connector

            owner = get_connector(connector_id)  # the caller's own connector
        except Exception:  # noqa: BLE001
            owner = None
    if owner is None:
        return (target.key,)
    owner_ws = str(getattr(owner, "workspace_id", "") or "")
    host = str(target.cfg.get("host") or "").strip().lower()
    shared: set[str] = set()
    for other in connectors:
        if other.id == connector_id or str(getattr(other, "workspace_id", "") or "") == owner_ws:
            continue
        if str(getattr(other, "host", "") or "").strip().lower() != host:
            continue
        try:
            other_target = resolve_target(
                EndpointConfig(kind="database", format=other.type, connector_id=other.id,
                               table=target.table)
            )
        except Exception as exc:  # noqa: BLE001 - undecidable: every alt key stays shared
            logger.warning(
                "append continuity: cannot resolve connector %s against %s (%s); "
                "its host keys are treated as shared and left alone",
                other.id, target.key, type(exc).__name__,
            )
            return (target.key,)
        if other_target is not None:
            shared.update(set(other_target.all_keys) & set(target.alt_keys))
    return (target.key, *(k for k in target.alt_keys if k not in shared))


class RebaselineError(ValueError):
    """The destination cannot be accepted as a new baseline."""


def rebaseline(
    endpoint: Any,
    *,
    actor: str,
    reason: str,
    release_schedules: bool = True,
    workspace_id: str | None = None,
) -> dict[str, Any]:
    """Operator accepts the current destination as the verified baseline.

    Explicit and audited: the audit event is written before the baseline
    moves, so an audit failure leaves the old baseline in force. With
    ``release_schedules`` the caller's own schedules (``workspace_id``) parked
    on a continuity finding for this connector's table are re-armed too (QA
    C9): accepting the destination at the route is the decision they were
    waiting for. Another workspace's schedule is never touched.
    """
    reason = (reason or "").strip()
    if not reason:
        raise RebaselineError("A reason is required to accept the current destination.")
    target = resolve_target(endpoint)
    if target is None:
        raise RebaselineError(
            "This destination is not covered by append continuity verification."
        )
    try:
        current = fingerprint(target)
    except Exception:  # noqa: BLE001 — decided below: missing vs unreadable
        logger.warning("rebaseline re-read failed for %s", target.table, exc_info=True)
        current = None
    removal = False
    if current is None:
        if destination_missing(target) is not True:
            raise RebaselineError(
                f"Table '{target.table}' could not be re-read; the baseline was not changed."
            )
        # The operator accepts that the verified table is gone: the next append
        # starts a new history. Same audit path; the baseline is cleared, not
        # replaced with an invented fingerprint.
        removal = True
    # Only keys this rebaseline owns are read and moved: a host key another
    # workspace's connector also resolves to is that workspace's baseline.
    owned_keys = _keys_this_rebaseline_owns(target, endpoint)
    skipped_shared_keys = [k for k in target.all_keys if k not in owned_keys]
    store_error = ""
    try:
        previous = next(
            (b for b in (load_baseline(k) for k in owned_keys) if b), None
        )
    except ContinuityStoreCorrupt as exc:
        # The whole point of rebaseline is recovery — a corrupt store is not a
        # reason to refuse it. The audit record must carry that the previous
        # baseline was unreadable so the reset is traceable (X-CS).
        previous = None
        store_error = str(exc)
    rebaseline_id = f"rebaseline-{uuid.uuid4().hex[:12]}"
    try:
        settled = unfinished_append(target)
    except ContinuityStoreCorrupt:
        settled = None
    prev_view = (
        {
            "rows": previous.get("rows"),
            "checksum": previous.get("checksum"),
            "job_id": previous.get("job_id"),
        }
        if previous
        else None
    )
    from services.audit_log import append_audit_event

    append_audit_event(
        action="append_continuity.rebaselined",
        resource=f"table:{target.table}",
        actor=actor or "anonymous",
        level="warn",
        outcome="success",
        details={
            "rebaseline_id": rebaseline_id,
            "db_type": target.db_type,
            "table": target.table,
            "reason": reason,
            "previous": prev_view,
            "previous_store_unreadable": bool(store_error),
            "store_error": store_error,
            "current": dict(current) if current else None,
            "destination_missing": removal,
            # A failed append's leftover rows the operator accepts with this.
            "unfinished_append_settled": (
                {k: settled[k] for k in ("job_id", "rows_committed", "rows_before")}
                if settled
                else None
            ),
            # Shared keys left alone: runs that key on them (an endpoint built
            # from the inline host) keep the old baseline.
            "skipped_shared_keys": skipped_shared_keys,
        },
    )
    if store_error:
        # The audit event above is durable, so the corrupt store may now be
        # reset explicitly. A blind save_baseline() still refuses to
        # overwrite a corrupt store — only this audited path may reset it.
        try:
            store_path().unlink(missing_ok=True)
        except OSError as exc:
            raise RebaselineError(
                f"Continuity store could not be reset after audit: {exc}"
            ) from exc
    # Every spelling of this table's key moves together: the next append reads
    # whichever one its door builds, and must find the accepted state (D204).
    for key in owned_keys:
        if removal:
            clear_baseline(key)
        else:
            save_baseline(key, current, rebaseline_id)
    clear_unfinished_append(target)
    from services.continuity_kept_write import clear_kept_write

    clear_kept_write(target)
    reset_key = _accepted_reset_key(target)
    if reset_key and (removal or int((current or {}).get("rows") or 0) == 0):
        # The entry's presence is the marker; job_id names the audited
        # rebaseline that accepted the reset.
        save_baseline(reset_key, {"rows": 0, "checksum": "accepted-reset"}, rebaseline_id)
    logger.warning(
        "append continuity re-baselined %s.%s by %s (%s): %s -> %s rows",
        target.db_type,
        target.table,
        actor,
        rebaseline_id,
        prev_view and prev_view.get("rows"),
        "table removed" if removal else current.get("rows"),
    )
    released: list[str] = []
    if release_schedules:
        from services.schedule_recovery import release_continuity_parks

        released = release_continuity_parks(
            endpoint, actor=actor, reason=reason, workspace_id=workspace_id
        )
    return {
        "rebaseline_id": rebaseline_id,
        "released_schedules": released,
        "table": target.table,
        "previous": prev_view,
        "current": dict(current) if current else None,
        "destination_missing": removal,
        "skipped_shared_keys": skipped_shared_keys,
    }


CONTINUITY_GATE_ID = "g24_append_continuity"


def continuity_preflight_gate(
    destination_endpoint: Any,
    *,
    sync: str,
    contracts: list[dict[str, Any]] | None,
    pass_status: str,
    block_status: str,
) -> dict[str, Any] | None:
    """Validate-time view of the check Execute runs before an append writes.

    Without it Validate reported execute-ready and the run then failed on a
    dropped or edited destination. This is the cheap half: table existence and
    row count against the baseline. The full value digest stays at Execute
    (``check_before_write``) — a matching count is never reported as proof.
    ``None`` when the route is not an append onto a baselined table.
    """
    from services.sync_cursor import is_append_sync

    if len([c for c in contracts or [] if c.get("selected", True)]) > 1:
        return None
    if not sync or not is_append_sync(sync) or destination_endpoint is None:
        return None
    endpoint = destination_endpoint
    if isinstance(endpoint, dict):
        from src.transfer.models import EndpointConfig

        endpoint = EndpointConfig.from_dict(str(endpoint.get("kind") or "database"), endpoint)
    target = resolve_target(endpoint)
    if target is None:
        return None
    gate: dict[str, Any] = {"id": CONTINUITY_GATE_ID, "duration_ms": 0}
    try:
        baseline = load_baseline(target.key)
    except ContinuityStoreCorrupt:
        return {
            **gate,
            "status": block_status,
            "message": (
                f"The append continuity store could not be read, so '{target.table}' "
                "cannot be proven unchanged since its last verified run."
            ),
            "details": {"table": target.table, "mismatch": "baseline_store_unreadable"},
        }
    if not baseline:
        return None
    missing = destination_missing(target)
    violation: ContinuityViolation | None = None
    found: int | None = None
    if baseline.get("unreadable") or missing is True:
        violation = compare(target.table, baseline, None, dest_missing=missing)
    else:
        from services.dest_precount import precount_table

        try:
            found = precount_table(target.db_type, target.cfg, target.table)
        except Exception:  # noqa: BLE001 — an unknown count is not drift
            found = None
        expected = int(baseline.get("rows") or 0)
        from services.continuity_kept_write import preflight_view

        view = preflight_view(target, baseline, found) if found != expected else None
        if view is not None:
            return {
                **gate,
                "status": pass_status if view[0] == "pass" else block_status,
                "message": view[1],
                "details": {"table": target.table, "expected_rows": expected,
                            "found_rows": found, "scope": "row_count_only",
                            "baseline_job_id": baseline.get("job_id")},
            }
        if found is not None and found != expected:
            violation = compare(
                target.table,
                baseline,
                {"rows": found, "checksum": "", "algo": baseline.get("algo") or LEGACY_ALGO},
            )
    if violation is not None:
        return {
            **gate,
            "status": block_status,
            "message": violation.message,
            "details": dict(violation.details),
        }
    rows = int(baseline.get("rows") or 0)
    held = (
        f"still holds the {rows} row{'s' if rows != 1 else ''} its last verified run left"
        if found is not None
        else "has a verified baseline"
    )
    return {
        **gate,
        "status": pass_status,
        "message": (
            f"'{target.table}' {held}. Execute re-verifies the full value digest "
            "before the append writes."
        ),
        "details": {
            "table": target.table,
            "expected_rows": rows,
            "found_rows": found,
            "baseline_job_id": baseline.get("job_id"),
            "scope": "row_count_only",
        },
    }
