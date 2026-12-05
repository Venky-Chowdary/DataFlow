"""Error handling for the universal transfer orchestrator.

Implements retriable vs non-retriable classification, bounded exponential
backoff with jitter, retry budgets, quarantine rules, and partial-failure
policies.  The design follows the universal transfer prompt: bounded retries,
quarantine for malformed records, and resume/replay support.
"""

from __future__ import annotations

import logging
import os
import random
import re
import time
from dataclasses import dataclass, field
from typing import Any, Callable

from services.brand import PRODUCT_NAME
from services.brand_env import getenv_brand
from services.cdc_capability import CAUSE_SLOT_QUOTA, SLOT_QUOTA_SIGNALS
from services.cdc_capability import _remedy as _cdc_remedy


class TransferCancelled(Exception):
    """Raised when a user cancels a running transfer job.

    ``rows_written`` is the count already committed when the writer noticed
    the cancel. Leaving it off made the job report 0 while the destination
    held the table.
    """

    def __init__(
        self,
        message: str = "Transfer cancelled by user",
        *,
        rows_written: int | None = None,
        superseded: bool = False,
    ) -> None:
        #: True when a newer run attempt of the same job took over (resume /
        #: rerun-in-place): this attempt must stop without touching the job.
        self.superseded = superseded
        text = message
        if rows_written is not None:
            try:
                count = max(0, int(rows_written))
            except (TypeError, ValueError):
                count = 0
            self.rows_written = count
            if count:
                text = (
                    f"{message}. {count} row(s) were already written "
                    "and were not removed."
                )
        super().__init__(text)


class HeldScanInterrupted(Exception):
    """A held snapshot scan failed after it had already served pages.

    The scan is one server cursor (``find().sort(_id)`` + getMore, or one
    ``SELECT`` + ``fetchmany``). Once it has handed pages to the writer, a
    retry can neither resume that cursor nor reopen it at the top without
    re-sending the rows already written. Deliberately non-retriable: the job
    fails and resumes from its checkpoint. Retrying used to re-enter the dead
    cursor, which pymongo reports as exhausted — a silent truncation, or on
    the first page "Source table has no columns or is empty" (QA r12 D1).
    """

    def __init__(self, pages_served: int, cause: BaseException) -> None:
        self.pages_served = int(pages_served)
        self.cause_class = type(cause).__name__
        super().__init__(
            f"The source scan stopped after {self.pages_served} page(s) and "
            "cannot continue in place; resume the job to continue from its "
            "last committed checkpoint."
        )


class FullRefreshDropFailed(Exception):
    """A ``full_refresh`` could not clear the destination before loading.

    Deliberately non-retriable and fatal. Continuing would silently convert an
    overwrite into an append: the previous rows survive, the new rows land on
    top, and the job reports success against a destination that now holds two
    generations of data. Failing the job keeps the destination in a state the
    operator can reason about.
    """

    def __init__(
        self, table_name: str, reason: str, remedy: str | None = None, *, refused: bool = False
    ) -> None:
        self.table_name = table_name
        self.reason = reason
        if refused:
            # The overwrite was refused before anything changed, for a reason
            # the message states in full (D285): no "grant DROP" advice.
            super().__init__(reason)
            return
        # A cause that names its own remedy (a leftover overwrite backup, D441)
        # must not be followed by one that would not help.
        tail = (
            "Refusing to append onto rows that should have been replaced. "
            "Grant DROP/DELETE on the destination, or switch the sync mode to append."
            if remedy is None else remedy
        )
        super().__init__(
            f"full_refresh could not clear destination table '{table_name}': {reason}. {tail}".rstrip()
        )


# Retriable exceptions are transient: network, rate limit, lock, timeout, etc.
RETRIABLE_EXCEPTIONS: set[str] = {
    "connectionerror",
    "connectionfailure",
    "connectionrefusederror",
    "newconnectionerror",
    "operationalerror",
    "interfaceerror",
    "autoreconnect",
    "serverselectiontimeouterror",
    "readtimeout",
    "connecttimeout",
    "timeouterror",
    "timeout",
    "transienterror",
    "temporarily unavailable",
    "too many requests",
    "rate limit",
    "deadlock",
    # Lock-wait is NOT retriable here: a metadata/row lock that already
    # exhausted session lock_wait_timeout will not clear on a quick retry, and
    # outer with_retry × long lock waits is what made 5-row demos hang minutes.
    "unable to acquire lock",
    "503",
    "502",
    "504",
    "429",
    "408",
    "500",  # some 500s are transient; service specific below
    "throttlingexception",
    "provisionedthroughputexceeded",
    "slowdown",
    "internalservererror",
    "serviceunavailable",
    "busy",
    "quota exceeded",
    "try again",
    "temporary failure in name resolution",
    "network",
    "unreachable",
    "refused",
    # Public proxy / TLS drops wrapped as RuntimeError by writers
    "server closed the connection",
    "connection reset",
    "broken pipe",
    "ssl syscall error",
    "ssl connection has been closed",
    "eof detected",
    "connection already closed",
    "lost connection",
    "server has gone away",
    "terminating connection",
    # pymssql/FreeTDS: the TDS session dropped (tunnel rotation, failover).
    "dbprocess is dead",
}

# Non-retriable errors indicate a data or contract problem that will not fix itself.
NON_RETRIABLE_PATTERNS: set[str] = {
    "constraint",
    "duplicate",
    "unique",
    "foreign key",
    "not null",
    "violat",
    "invalid",
    "parse",
    "datatype",
    "data type",
    "value too long",
    "width overflow",
    "lossy",
    "cannot coerce",
    "access denied",
    "permission denied",
    "unauthorized",
    "forbidden",
    "authentication",
    "credential",
    "not found",
    "nosuch",
    "does not exist",
    "already exists",
    "exist",
    "unknown host",
    "name or service not known",
    "invalid bucket",
    "invalid database",
    "malformed",
    "serialization",
    "schema",
    "partial write",
    "blocks partial write",
    "migration risk contract",
    "writebatchblocked",
    "refuse concurrent consumer",
    "cdc lease",
    "cdc_lease_conflict",
    # Destination capacity — OperationalError-class but will not self-heal on retry.
    "table is full",
    "er_record_file_full",
    "1114",
    "disk full",
    "no space left",
    "enospc",
    "tablespace is full",
    # Contended DDL/DML — fail closed so operators see the lock, not a spinner.
    "lock wait timeout",
    "lock wait timeout exceeded",
    "1205",  # InnoDB lock wait timeout
    "metadata lock",
    # MongoDB Atlas free / Flex tiers refuse noTimeout cursors (AtlasError
    # 8000). The word "timeout" inside "noTimeout" matched the retriable
    # signal, so every read retried a refusal that never clears (QA r12 D1).
    "notimeout cursors are disallowed",
    # Source format — will not self-heal on retry without a new file.
    "json file must be an array",
    "json must be an array of objects",
    "json array must contain objects",
    "json file has no object rows",
    "invalid json",
}


# Operator-facing failure catalog. Only patterns we can map accurately.
# `fix` must list *likely checks* — never a single guaranteed remedy.
#: The generic tail of a classified failure. A run that dropped the table it
#: created kept no rows, so the job record removes this claim (D315).
ROWS_STAY_NOTE = "Rows already written stay on the destination until you address capacity."

_OPERATOR_FAILURE_RULES: tuple[tuple[tuple[str, ...], dict[str, str]], ...] = (
    (
        # The append boundary refusal (D335/D359) carries its own remedy, and
        # names a recipe step: without this rule "recipe" sent it to the
        # recipe-refusal rule and its remedy was cut off.
        ("accept possible boundary duplicates",),
        {
            "code": "boundary_duplicates_unchecked",
            "category": "data_quality",
            "confidence": "high",
            "title": "The rows at the stored watermark cannot be checked for duplicates",
            "fix": (
                "Nothing past the watermark was written. Follow the remedy in the message: "
                "change the step or route it names, or record the route's acknowledgement "
                "'accept possible boundary duplicates'."
            ),
            "primary_action": "open_shape",
        },
    ),
    (
        # First: the reasons quoted after this sentence name columns, and the
        # driver-text rules below would title it a missing destination column.
        ("were quarantined, so nothing was written",),
        {
            "code": "all_rows_quarantined",
            "category": "data_quality",
            "confidence": "high",
            "title": "Every row was held in quarantine, so nothing was written",
            "fix": (
                "Open the job's quarantine to see each row's reason. Fix the mapping, the "
                "transform or the source values it names, then run Validate and start a new "
                "transfer — Resume would hold out the same rows again."
            ),
        },
    ),
    (
        # First, because a transform refusal names a column and would otherwise be
        # read as a destination-column error by the driver-text rules below —
        # sending the operator to Map for a decision that belongs to Transform,
        # and inviting a Resume that cannot help.
        ("transform step", "shaping step"),
        {
            "code": "shape_refused_row",
            "category": "data_quality",
            "confidence": "high",
            "title": "A transform step refused a row rather than guess at its value",
            "fix": (
                "The recipe's error policy for that step is Refuse, so the run stopped at the "
                "named source row instead of writing a value it could not compute. Open Transform "
                "and either fix the step for that shape of value, or change the step's policy "
                "to Divert (quarantine the row, keep the load) or Null (write null, counted as "
                "information loss). Re-run Validate afterwards: a changed recipe is a different "
                "approved recipe."
            ),
            "primary_action": "open_shape",
        },
    ),
    (
        # A recipe-validation refusal raised before any write — a tracked /
        # key / option column the recipe names but the recipe cannot see.
        # It is not a missing destination column and not a capacity problem;
        # without this rule the `column '` needle below sends the operator to
        # Map and invents written rows that never happened.
        (
            "point in the recipe",
            "is not a transform operation",
            "shape recipe",
            "transform recipe",
        ),
        {
            "code": "shape_recipe_refusal",
            "category": "data_quality",
            "confidence": "high",
            "title": "The transform recipe was refused before any write",
            "fix": (
                "The recipe named a column or option it cannot use (for example an "
                "scd2 tracked column that is not in the source). Open Transform, fix "
                "the named step, and re-run Validate: a changed recipe is a different "
                "approved recipe. Nothing was written to the destination."
            ),
            "primary_action": "open_shape",
        },
    ),
    (
        # A source cell the Map transform could not convert (D315). Its text
        # names the column, so the `column '` needle below titled it a missing
        # destination column and claimed rows stay "until you address capacity".
        ("value could not be converted", "cannot coerce to"),
        {
            "code": "value_conversion_refused",
            "category": "data_quality",
            "confidence": "high",
            "title": "A source value could not be converted to its column's type",
            "fix": (
                "The named column's mapped type cannot hold that source value. Fix the "
                "value at the source, or change the column's type or transform in Map, "
                "then run Validate again."
            ),
            "primary_action": "open_map",
        },
    ),
    (
        ("cdc_lease_conflict", "cdc lease conflict", "refuse concurrent consumer", "cdc resource"),
        {
            "code": "cdc_lease_conflict",
            "category": "cdc_ops",
            "confidence": "high",
            "title": "CDC lease conflict",
            "fix": (
                "Another worker holds this CDC resource. Stop the holder, wait for TTL expiry, "
                "or Force-release the lease in Job Theater (fencing generation advances), then "
                "Resume / re-run. Never run two consumers on the same slot or server_id."
            ),
        },
    ),
    (
        # Before the cursor-gap rule: its "replication slot" needle also matches
        # "all replication slots are in use", which is a quota, not lost history.
        SLOT_QUOTA_SIGNALS,
        {
            "code": CAUSE_SLOT_QUOTA,
            "category": "source_cdc",
            "confidence": "high",
            "title": "Replication slot quota reached",
            "fix": _cdc_remedy("postgresql", CAUSE_SLOT_QUOTA),
        },
    ),
    (
        (
            "cdc_lsn_gap",
            "cdc_scn_gap",
            "cdc_binlog_gap",
            "cdc_slot_gap",
            "cdc_ct_gap",
            "cdc_oplog_gap",
            "cdc_cursor_gap",
            "before capture retention",
            "before available redo",
            "min_lsn",
            "min_valid_version",
            "last_sync_version",
            "change tracking",
            "oldest_available",
            "gtid_purged",
            "binary log",
            "binlog",
            "wal_status",
            "replication slot",
            "changestreamhistorylost",
            "resume point may no longer be in the oplog",
            "ora-01291",
            "ora-01292",
        ),
        {
            "code": "cdc_cursor_gap",
            "category": "cdc_ops",
            "confidence": "high",
            "title": "CDC cursor gap (retention / failover)",
            "fix": (
                "If snapshot_mode=when_needed, Resume — the engine snapshots current "
                "source keys then streams from the new tip. initial/never stay fail-closed "
                "until you change mode or reset the watermark. Purged-window events are gone. "
                "Not continuous CDC, not migration_proven."
            ),
        },
    ),
    (
        ("allow_append_only", "append-only (or missing pk", "cdc destination"),
        {
            "code": "cdc_append_only_sink",
            "category": "cdc_ops",
            "confidence": "high",
            "title": "Append-only CDC sink blocked",
            "fix": (
                "Use a PK upsert destination, or enable Allow append-only CDC in Destination Advanced."
            ),
        },
    ),
    (
        (
            "incorrect datetime value",
            "(1292,",
            " 1292,",
            "error 1292",
            "er_truncated_value",
        ),
        {
            "code": "mysql_incorrect_datetime",
            "category": "data_type",
            "confidence": "high",
            "title": "MySQL rejected a datetime literal (1292)",
            "fix": (
                "MySQL DATETIME/TIMESTAMP does not accept ISO-8601 with 'T'/'Z' "
                "(e.g. 2026-07-04T06:57:37Z). Datawrap should normalize to a Python "
                "datetime before bind using the destination column type. Confirm the "
                "Map target for that column is DATETIME (not TEXT), then Resume. If this "
                "persists after upgrade, open Validate → review that column's wire form."
            ),
        },
    ),
    (
        (
            "nosuchkey",
            "no such key",
            "object store has no object",
        ),
        {
            "code": "object_missing",
            "category": "source",
            "confidence": "high",
            "title": "The file is not in the object store",
            "fix": (
                "The named object is not in the bucket. Check the path and that "
                "the file has finished uploading, then run the load again."
            ),
            "primary_action": "open_source",
        },
    ),
    (
        (
            "keyerror: 'primary_key'",
            'keyerror: "primary_key"',
        ),
        {
            "code": "missing_primary_key",
            "category": "mapping",
            "confidence": "high",
            "title": "This run needs an identity column",
            "fix": (
                "Open Map and set the stream contract primary_key to the column "
                "that identifies a row. The load did not guess one."
            ),
            "primary_action": "open_map",
        },
    ),
    (
        (
            "duplicate redis key",
            "duplicate primary key",
            "keys repeat",
            "duplicate key values",
            "failed data-quality audit: duplicate",
        ),
        {
            "code": "duplicate_primary_key",
            "category": "data_quality",
            "confidence": "high",
            "title": "Duplicate identity-key values in a write batch",
            "fix": (
                "Datawrap blocked the write because the mapped identity / primary-key column "
                "has duplicate values in the source batch (or a non-unique column was chosen as the key). "
                "This is a source-data check — it happens even when the destination table does not exist yet. "
                "Next step: (1) Open Map and set Primary key to a column that is unique in the source "
                "(`code`, `email`, composite key, … — not a repeating `id`/`capital`); "
                "(2) Or set stream-contract primary_key to that unique column; "
                "(3) If the source truly duplicates that key and you need every row, use append sync "
                "without declaring that column as destination PK, or dedupe upstream. "
                "No rows from the failed batch were committed as a completed transfer."
            ),
            "primary_action": "open_map_primary_key",
        },
    ),
    (
        (
            "json file must be an array of objects",
            "json must be an array of objects",
            "json array must contain objects",
            "json file has no object rows",
            "json must be an array of objects — each record",
        ),
        {
            "code": "json_shape_unsupported",
            "category": "source_format",
            "confidence": "high",
            "title": "JSON source shape is not tabular",
            "fix": (
                "Datawrap needs object rows. Accepted shapes: [{...}, ...], a wrapper like "
                '{"data":[{...}]} / {"countries":[{...}]} / GeoJSON {"features":[...]}, or one '
                "object as a single row. Arrays of strings/numbers, empty files, and invalid JSON "
                "are rejected. Re-export the file in one of those shapes, re-upload, then re-run "
                "from Source (Resume will not help if extract never started)."
            ),
        },
    ),
    (
        (
            "decimal.overflow",
            "[<class 'decimal.Overflow'>]",
            "[<class 'decimal.Overflow'>",
            "exceeded safe decimal capacity",
            "would raise decimal.Overflow",
        ),
        {
            "code": "decimal_overflow",
            "category": "data_type",
            "confidence": "high",
            "title": "Numeric value overflowed decimal capacity",
            "fix": (
                "A number was too large (or had too many digits) for the decimal path used on "
                "this transfer — common with extreme scientific notation or oversized Decimal128. "
                "Open Quarantine / the event log for the column, map overflow fields to string, "
                "or coerce null under a quarantine policy, then Resume from checkpoint. "
                "This is not a Redis/Snowflake-only issue; the same rule applies on every dest."
            ),
        },
    ),
    (
        (
            "replication client",
            "replication slave",
            "(1227,",
            "error 1227",
        ),
        {
            "code": "cdc_log_privilege",
            "category": "source_cdc",
            "confidence": "high",
            "title": "MySQL CDC cannot read the binary log",
            "fix": (
                "GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO the source "
                "user. Privileges on one schema do not include them, and that user "
                "cannot grant them to itself. gtid_mode and enforce_gtid_consistency "
                "are separate server settings; file and position CDC does not invent "
                "a GTID. After the grant, re-run."
            ),
        },
    ),
    (
        (
            "wal_level",
        ),
        {
            "code": "cdc_wal_level",
            "category": "source_cdc",
            "confidence": "high",
            "title": "Postgres CDC needs wal_level=logical",
            "fix": (
                "Set wal_level=logical (max_replication_slots and max_wal_senders "
                "above 0) and restart PostgreSQL. A reload does not apply wal_level. "
                "Until that restart, logical decoding cannot write a resume LSN, so "
                "dest-owned watermarks stay empty and delivery stays at-least-once upsert."
            ),
        },
    ),
    (
        (
            "no module named expat",
            "pyexpat",
            "xml_setalloctrackeractivationthreshold",
            "simplexmltreebuilder",
        ),
        {
            "code": "python_xml_runtime_broken",
            "category": "runtime",
            "confidence": "high",
            "title": "Python XML runtime (pyexpat) cannot load",
            "fix": (
                "S3/GCS/ADLS clients need a working pyexpat (botocore parses XML). "
                "On macOS Homebrew Python, a libexpat mismatch is common — reinstall "
                "python@3.12 + expat, or run with DYLD_LIBRARY_PATH pointing at "
                "Homebrew's libexpat before starting the API. This is an environment "
                "gap, not a Datawrap mapping/schema failure."
            ),
        },
    ),
)


def format_exception_message(error: Exception | str) -> str:
    """Stable operator-facing raw text — never empty or bare ``[<class '...'>]``."""
    if isinstance(error, str):
        text = error.strip()
        if text and not text.startswith("[<class"):
            return text
        if "Overflow" in text or "overflow" in text.lower():
            return (
                "decimal.Overflow: a numeric value exceeded safe decimal capacity "
                "(extreme scientific notation or oversized Decimal128)"
            )
        return text or "unknown error"
    name = type(error).__name__
    module = getattr(type(error), "__module__", "") or ""
    msg = str(error).strip()
    if name == "Overflow" or (module == "decimal" and name == "Overflow"):
        if not msg or msg.startswith("[<class"):
            return (
                "decimal.Overflow: a numeric value exceeded safe decimal capacity "
                "(extreme scientific notation or oversized Decimal128)"
            )
        return f"decimal.Overflow: {msg}"
    if not msg or msg.startswith("[<class"):
        return f"{module}.{name}" if module else name
    return msg


_PARAMETERS = re.compile(r"\[parameters:.*?\](?=\s*(?:\(Background|$))", re.S)
_SQL_TEXT = re.compile(r"\[SQL:.*?\](?=\s*(?:\[parameters:|\(Background|$))", re.S)
_RAW_CAP = 2000


def format_raw_failure(error: Exception | str) -> str:
    """Raw driver text for ``error_details.raw``: no bound row values, bounded.

    SQLAlchemy appends every bound parameter of the failed batch, which put
    customer rows (DATA-16, ~120 kB) on the job record and the API response.
    """
    raw = _SQL_TEXT.sub("[SQL: withheld]", format_exception_message(error))
    raw = _PARAMETERS.sub("[parameters: withheld]", raw)
    if len(raw) > _RAW_CAP:
        raw = raw[:_RAW_CAP] + " …"
    return raw


def _cursor_gap_fix(error: Any) -> str:
    """Operator next step from the snapshot plan, not a generic reset slogan."""
    plan = getattr(error, "snapshot_plan", None) or {}
    action = str(plan.get("next_action") or "")
    mode = str(plan.get("snapshot_mode") or "")
    if action == "set_when_needed" or mode == "never":
        return (
            "Set snapshot_mode=when_needed, then Resume. The engine will snapshot "
            "current source keys and stream from the new tip. snapshot_mode=never "
            "forbids a recovery snapshot. Purged-window events are gone — not "
            "continuous CDC, not migration_proven."
        )
    if mode in {"when_needed", "always", "initial_only"}:
        return (
            "Resume — engine will snapshot current source keys, then stream from "
            "the new tip. Purged-window events are gone. At-least-once upsert, not "
            "continuous CDC, not migration_proven."
        )
    if mode == "initial" or action == "set_when_needed":
        return (
            "snapshot_mode=initial will not snapshot again. Reset the CDC watermark "
            "or set when_needed, then Resume. Purged-window events are gone."
        )
    return (
        "If snapshot_mode=when_needed, Resume — the engine snapshots current source "
        "keys then streams from the new tip. Otherwise reset the watermark or set "
        "when_needed. Purged-window events are gone. Not continuous CDC, not "
        "migration_proven."
    )


def humanize_transfer_failure(
    error: Exception | str,
    *,
    side: str = "",
    phase: str = "",
    engine: str = "",
    object: dict[str, Any] | None = None,  # noqa: A002 — the envelope's field name
) -> dict[str, Any]:
    """Turn a raw driver exception into an operator-facing failure summary.

    Honesty rules
    -------------
    - Only attach a concrete ``fix`` when the pattern is a known driver signal.
    - Phrase fixes as *likely checks*, never as a guaranteed one-click remedy.
    - Unknown errors keep the raw message and a neutral next-step — no invented root cause.

    ``side`` (source / destination) and ``phase`` (read / write / ddl) say
    which end failed; a tagged exception supplies them when the caller does
    not. Driver failures are classified by :mod:`services.error_taxonomy`.

    Returns keys: code, category, title, message, fix, raw, retriable, confidence.
    """
    raw = format_raw_failure(error)
    text = raw.lower()
    from services.platform_capacity import resource_failure

    if resource_failure(error):
        # D447: Datawrap's own process ran out of threads / memory / files.
        # Decided before every driver rule: never "The database said".
        from services.error_taxonomy import classify as _classify

        return _taxonomy_failure(_classify(error, side=side, phase=phase, engine=engine), raw)
    # X-49: a SQL Server self-signed cert failure can arrive wrapped in any
    # error type (e.g. FullRefreshDropFailed) — classify it before the
    # generic branches so the user gets the cert fix, not a lock/grant guess
    # or raw ODBC text.
    if re.search(r"certificate verify failed|self.signed certificate", text) and re.search(
        r"ssl provider|08001|sql server|sqlserver|mssql", text
    ):
        return {
            "code": "tls_certificate_untrusted",
            "category": "destination",
            "title": "SQL Server's certificate isn't trusted",
            "message": (
                "SQL Server's certificate isn't trusted (self-signed). "
                "Turn on 'Trust server certificate' for this connector or "
                "install a trusted certificate on the server."
            ),
            "fix": (
                "Open the connector settings and enable 'Trust server "
                "certificate' (extra option trust_server_certificate), or "
                "install a CA-signed certificate on the SQL Server host, "
                "then re-run."
            ),
            "raw": raw,
            "retriable": False,
            "confidence": "high",
        }
    if "expected file not arrived" in text or type(error).__name__ == "FileNotArrived":
        return {
            "code": "expected_file_not_arrived",
            "category": "source",
            "title": "Expected file not arrived",
            "message": raw,
            "fix": (
                "Put the file where this schedule reads it, or widen "
                "file_wait_seconds, then run the schedule again."
            ),
            "raw": raw,
            "retriable": bool(getattr(error, "retryable", False)),
            "confidence": "high",
        }
    # KeyError('primary_key') renders as the quoted token alone. Matching that
    # token as a substring rewrote unrelated errors. Only the KeyError itself
    # is an identity-column failure.
    if isinstance(error, KeyError) and "primary_key" in text:
        text = "keyerror: 'primary_key'"
    elif text.strip() in {"'primary_key'", '"primary_key"'}:
        text = "keyerror: 'primary_key'"
    # Type-aware match when str(exc) is empty (decimal.Overflow).
    if isinstance(error, Exception) and type(error).__name__ == "Overflow":
        text = f"decimal.overflow {text}"
    if isinstance(error, FullRefreshDropFailed):
        lockish = any(
            tok in raw.lower()
            for tok in ("lock wait", "1205", "metadata lock", "try restarting transaction")
        )
        return {
            "code": "full_refresh_drop_failed",
            "category": "destination",
            "title": (
                "Destination table is locked — could not clear for full refresh"
                if lockish
                else "Could not clear the destination for full refresh"
            ),
            "message": raw,
            "fix": (
                (
                    f"Another session is holding a lock on '{error.table_name}' "
                    "(common: an open Validate probe, MySQL Workbench, or a stuck "
                    "prior job). Close those connections, then re-run. Datawrap "
                    "refused to append onto uncleared rows — that would silently "
                    "double the destination."
                )
                if lockish
                else (
                    f"Grant DROP (or DELETE) on destination table '{error.table_name}', "
                    "confirm no competing lock is holding it, then re-run. "
                    "Datawrap refused to append onto rows that should have been replaced — "
                    "continuing would have silently doubled the destination."
                )
            ),
            "raw": raw,
            "retriable": False,
            "confidence": "high",
            "table": error.table_name,
        }

    if isinstance(error, AmbiguousWriteOutcome):
        return {
            "code": "ambiguous_write_outcome",
            "category": "destination",
            "title": "Write interrupted with an unknown outcome",
            "message": raw,
            "fix": (
                "Resume this job to continue from the last committed chunk. "
                "Datawrap stopped instead of re-sending the batch because this "
                "destination cannot deduplicate a replay, and retrying could "
                "have written a second copy of those rows. To make retries "
                "automatic, switch the sync mode to upsert with a primary key."
            ),
            "raw": raw,
            "retriable": False,
            "confidence": "high",
            "replay_safety": (
                error.safety.to_dict() if hasattr(error.safety, "to_dict") else {}
            ),
        }

    if (
        "no durable checkpoint to resume" in text
        or "restart-from-zero would duplicate" in text
    ):
        return {
            "code": "resume_without_checkpoint",
            "category": "execution",
            "title": "Resume needs a committed checkpoint",
            "message": raw,
            "fix": (
                "This job has no durable progress (typically 0 rows written). "
                "Re-run from Validate or start a new transfer — do not Resume. "
                "After a deploy/restart, workers restart zero-progress jobs from "
                "the beginning instead of false-failing Resume on append/Excel."
            ),
            "raw": raw,
            "retriable": False,
            "confidence": "high",
        }

    try:
        from services.cdc_catchup import CdcStreamBehind

        if isinstance(error, CdcStreamBehind):
            return {
                "code": "cdc_stream_behind",
                "category": "cdc_ops",
                "title": "CDC catch-up still has an unread change",
                "message": raw,
                "fix": (
                    "Resume this job. The replication slot was kept so the "
                    "unread change can be applied. A row-count check cannot "
                    "see an UPDATE that is still in the log. Delivery stays "
                    "at-least-once."
                ),
                "raw": raw,
                "retriable": True,
                "confidence": "high",
                "slot_name": error.slot_name,
            }
    except Exception as exc:
        logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)

    try:
        from services.cdc_lease import CdcLeaseConflict

        if isinstance(error, CdcLeaseConflict):
            holder = error.holder_id or "another worker"
            resource = error.resource or "CDC resource"
            return {
                "code": "cdc_lease_conflict",
                "category": "cdc_ops",
                "title": "CDC lease conflict",
                "message": (
                    f"Another worker holds {resource!r} (holder {holder}). "
                    "Datawrap refuses concurrent consumers — delivery stays at-least-once."
                ),
                "fix": (
                    "Stop or wait for the holder job, or Force-release the lease in Job Theater "
                    "(fencing generation advances). Then Resume / re-run — do not run two "
                    "consumers on the same slot or server_id."
                ),
                "raw": raw,
                "retriable": False,
                "confidence": "high",
                "holder_id": error.holder_id,
                "resource": error.resource,
                "cursor_key": error.cursor_key,
            }
    except Exception as exc:
        logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)
    try:
        from services.cdc_cursor_gap import CdcCursorGapError

        if isinstance(error, CdcCursorGapError):
            dialect = error.dialect or "source"
            return {
                "code": error.code or "cdc_cursor_gap",
                "category": "cdc_ops",
                "title": "CDC cursor gap (retention / failover)",
                "message": (
                    f"{dialect} CDC resume is before retained log history "
                    f"(resume={error.resume or '?'}, retained={error.retained or '?'}). "
                    "Continuous CDC across the gap is not possible."
                ),
                "fix": _cursor_gap_fix(error),
                "raw": raw,
                "retriable": False,
                "confidence": "high",
                "cursor_key": error.cursor_key,
                "resume": error.resume,
                "retained": error.retained,
                "dialect": error.dialect,
            }
    except Exception as exc:
        logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)
    try:
        from services.cdc_effectively_once import CdcAppendOnlySinkError

        if isinstance(error, CdcAppendOnlySinkError):
            return {
                "code": "cdc_append_only_sink",
                "category": "cdc_ops",
                "title": "Append-only CDC sink blocked",
                "message": str(error),
                "fix": (
                    "Choose a destination that supports PK upsert, or enable "
                    "Allow append-only CDC in Destination Advanced (acknowledges "
                    "duplicate rows on redelivery). Exactly-once is not claimed."
                ),
                "raw": raw,
                "retriable": False,
                "confidence": "high",
            }
    except Exception as exc:
        logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)
    from services.error_taxonomy import classify, driver_code

    lost = _connection_lost_failure(error, raw, side=side, phase=phase, engine=engine, object=object)
    if lost is not None:
        return lost
    # ERR-2: a driver's structured code (SQLSTATE, MySQL number, Mongo code)
    # decides before any text rule, so a NOT NULL or type error that names a
    # column is never read as a missing column.
    if driver_code(error)[1]:
        classified = classify(
            error, side=side, phase=phase, engine=engine, object=object, fallback=False
        )
        if classified is not None and classified.matched_by in {"typed", "structured"}:
            return _taxonomy_failure(classified, raw)
    matched: dict[str, str] | None = None
    for needles, payload in _OPERATOR_FAILURE_RULES:
        if any(n in text for n in needles):
            matched = dict(payload)
            break
    if matched:
        title = matched["title"]
        fix = matched["fix"]
        confidence = matched.get("confidence", "medium")
        sentence = _driver_sentence(error)
        if matched.get("code") == "decimal_overflow":
            message = (
                f"{title}. Driver reported: {sentence}. "
                f"Rows already written remain; fix the overflow column then Resume."
            )
        elif matched.get("code") == "cdc_lease_conflict":
            message = (
                f"{title}. {sentence}. "
                "Concurrent CDC consumers are blocked — release or wait for the holder, then retry."
            )
        elif matched.get("code") == "mysql_incorrect_datetime":
            message = (
                f"{title}. Driver reported: {sentence}. "
                "ISO 'T'/'Z' literals must be normalized before MySQL DATETIME bind."
            )
        elif matched.get("code") == "duplicate_primary_key":
            message = (
                f"{title}. Driver reported: {sentence}. "
                "Open Map and set Primary key to a column that is unique in the source "
                "(or use append without that PK / dedupe upstream) before Resume."
            )
        elif matched.get("code") == "boundary_duplicates_unchecked":
            # The refusal is whole sentences ending in its remedy: no second period.
            message = f"{title}. {raw.rstrip().rstrip('.')}."
        elif matched.get("code") in {"all_rows_quarantined", "value_conversion_refused"}:
            message = f"{title}. {raw}."
        elif matched.get("code") == "shape_refused_row":
            message = (
                f"{title}. Driver reported: {sentence}. "
                "Open Transform and fix that step, or change its error policy, "
                "then re-run Validate."
            )
        elif matched.get("code") == "shape_recipe_refusal":
            message = (
                f"{title}. Driver reported: {sentence}. "
                "Open Transform and fix the recipe, then re-run Validate — "
                "nothing was written to the destination."
            )
        else:
            # ERR-5: no "until you address capacity" tail. What the run left on
            # the destination is stated from the job's own row count.
            message = f"{title}. Driver reported: {sentence}."
        return {
            "code": matched["code"],
            "category": matched["category"],
            "title": title,
            "message": message,
            "fix": fix,
            "raw": raw,
            "retriable": False,
            "confidence": confidence,
        }
    classified = classify(error, side=side, phase=phase, engine=engine, object=object, fallback=False)
    if classified is not None:
        return _taxonomy_failure(classified, raw)
    if "circuit_breaker_open" in text or (
        "circuit breaker" in text and "is open" in text
    ):
        return {
            "code": "circuit_breaker_open",
            "category": "contract",
            "title": "Contract circuit breaker is OPEN",
            "message": raw,
            "fix": (
                "Reset the breaker after you fix the contract violation "
                "(Contracts or Validate bind), then re-run. "
                "Do not enqueue while the breaker is OPEN."
            ),
            "raw": raw,
            "retriable": False,
            "confidence": "high",
        }

    if _is_product_refusal(error):
        # Datawrap's own exception: its text already names the cause and the
        # step (e.g. CdcAddedColumnRefused). Kept whole, sanitised, never
        # reworded as "cause not identified".
        from services.error_taxonomy import driver_sentence

        return {
            "code": "run_refused",
            "category": "contract",
            "title": "Transfer stopped",
            "message": driver_sentence(error, limit=4000),
            "fix": "",
            "raw": raw,
            "retriable": bool(classify_error(error).get("retriable")),
            "confidence": "high",
        }

    # Unknown — never invent a specific root cause or fake remediation path (ERR-7).
    unknown = classify(error, side=side, phase=phase, engine=engine, object=object)
    assert unknown is not None
    result = _taxonomy_failure(unknown, raw)
    result["retriable"] = bool(classify_error(error).get("retriable"))
    return result


_CONFIDENCE = {"typed": "high", "structured": "high", "pattern": "medium", "fallback": "low"}
_PRODUCT_MODULES = ("services.", "src.", "connectors.", "dataflow.")


_PRODUCT_SOURCE_DIRS = tuple(
    os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), sub) + os.sep
    for sub in ("services", "src", "connectors")
)


def _raised_in_product_code(error: BaseException) -> bool:
    """A builtin ValueError/RuntimeError that Datawrap's own code raised.

    Many refusals (a text cursor that cannot bound an incremental read, a
    key widen that needs approval, ...) are plain ``ValueError`` texts written
    for the operator. The innermost frame names who raised it: Datawrap's own
    package, or a driver under site-packages.
    """
    if type(error) not in (ValueError, RuntimeError):
        return False
    tb = error.__traceback__
    if tb is None:
        return False
    while tb.tb_next is not None:
        tb = tb.tb_next
    filename = os.path.abspath(tb.tb_frame.f_code.co_filename)
    return "site-packages" not in filename and filename.startswith(_PRODUCT_SOURCE_DIRS)


def _is_product_refusal(error: Any) -> bool:
    """An exception Datawrap raised itself (its own class, or its own ValueError text)."""
    if not isinstance(error, BaseException):
        return False
    if getattr(error, "orig", None) is not None:
        return False
    module = type(error).__module__ or ""
    return module.startswith(_PRODUCT_MODULES) or _raised_in_product_code(error)


def _connection_lost_failure(
    error: Any, raw: str, *, side: str, phase: str, engine: str, object: Any  # noqa: A002
) -> dict[str, Any] | None:
    """D427: a driver code that means the connection dropped decides first.

    The text rules below match words such as "change tracking" or "binlog" and
    reported a dropped SQL Server session (DB-Library 20047) as a CDC cursor
    gap. A connection problem is said as one, with its code, and is retriable;
    a cursor gap is reported only by ``CdcCursorGapError``, raised when the
    position check proves it.
    """
    from services.connection_lost_codes import connection_lost_code
    from services.error_taxonomy import classify, legacy_code

    if _is_product_refusal(error):
        # Datawrap's own refusal keeps its words and its verdict; only a wrapper
        # that names a dropped connection as its cause (``raise ... from``,
        # e.g. SqlServerCdcReadError) is that connection problem.
        cause = getattr(error, "__cause__", None)
        if not (isinstance(cause, BaseException) and connection_lost_code(cause)):
            return None
    code = connection_lost_code(error)
    if not code:
        return None
    classified = classify(error, side=side, phase=phase, engine=engine, object=object, fallback=False)
    if classified is not None and classified.code.startswith("network."):
        out = _taxonomy_failure(classified, raw)
        out["retriable"] = True
        return out
    where = f"the {side} " if side in {"source", "destination"} else "the "
    return {
        "legacy_code": legacy_code("network.connection_lost"),
        "code": "network.connection_lost",
        "category": "network",
        "title": "Connection lost",
        "message": (
            f"Connection lost: {where}database connection dropped while "
            f"{PRODUCT_NAME} was using it ({code}). Run again once the connection "
            "is back."
        ),
        "fix": "Run again. If it repeats, check the network path and the database server's logs.",
        "raw": raw,
        "retriable": True,
        "confidence": "high",
    }


def _driver_sentence(error: Any) -> str:
    from services.error_taxonomy import driver_sentence

    return driver_sentence(error)


def _taxonomy_failure(classified: Any, raw: str) -> dict[str, Any]:
    """Job-failure fields from one :class:`services.error_taxonomy.ClassifiedError`."""
    from services.error_taxonomy import PRODUCT_COPY_CODES, legacy_code

    if classified.code in PRODUCT_COPY_CODES and str(raw or "").strip():
        # Datawrap's own refusal already names the target and the fix (the
        # egress host the user typed, a confined path, a missed deadline).
        message = " ".join(str(raw).split())
    else:
        message = classified.message
    return {
        # Deprecated, one release: the pre-taxonomy code API / MCP clients key on.
        "legacy_code": legacy_code(classified.code),
        "code": classified.code,
        "category": classified.code.split(".", 1)[0],
        "title": classified.title,
        "message": message,
        "fix": classified.action.get("label", ""),
        "action": dict(classified.action),
        "object": dict(classified.object),
        "driver": dict(classified.driver),
        "side": classified.side,
        "phase": classified.phase,
        "raw": raw,
        "retriable": bool(classified.retriable),
        "confidence": _CONFIDENCE.get(classified.matched_by, "medium"),
    }


@dataclass
class RetryBudget:
    max_attempts: int = field(default_factory=lambda: int(getenv_brand("RETRY_MAX_ATTEMPTS", "3")))
    base_delay_seconds: float = field(default_factory=lambda: float(getenv_brand("RETRY_BASE_DELAY_SECONDS", "1.0")))
    max_delay_seconds: float = field(default_factory=lambda: float(getenv_brand("RETRY_MAX_DELAY_SECONDS", "60.0")))
    exponential_base: float = field(default_factory=lambda: float(getenv_brand("RETRY_EXPONENTIAL_BASE", "2.0")))
    jitter: bool = field(default_factory=lambda: getenv_brand("RETRY_JITTER", "true").lower() in ("1", "true", "yes"))
    budget_used: float = 0.0
    attempts_made: int = 0

    def next_delay(self) -> float:
        """Return the next delay, updating internal state."""
        delay = self.base_delay_seconds * (self.exponential_base ** self.attempts_made)
        delay = min(delay, self.max_delay_seconds)
        if self.jitter:
            delay = delay * (0.5 + random.random() * 0.5)  # nosec B311
        self.attempts_made += 1
        self.budget_used += delay
        return delay

    def has_budget(self) -> bool:
        return self.attempts_made < self.max_attempts


# Server-directed backoff cap. Salesforce/HubSpot/Graph can ask for minutes;
# honour that, but never let one header park a worker indefinitely.
_RETRY_AFTER_CAP_SECONDS = float(getenv_brand("RETRY_AFTER_MAX_SECONDS", "300.0"))


def retry_after_seconds(error: Exception) -> float | None:
    """Server-directed wait from a throttled HTTP response, in seconds.

    Salesforce (REQUEST_LIMIT_EXCEEDED), HubSpot, and Microsoft Graph all answer
    429/503 with ``Retry-After``. Ignoring it and using our own exponential
    backoff re-sends inside the penalty window, which is what turns a throttle
    into a multi-hour stall on large SaaS migrations. Supports both the
    delta-seconds and HTTP-date forms of RFC 9110 ``Retry-After``.
    """
    response = getattr(error, "response", None)
    headers = getattr(response, "headers", None)
    if not headers:
        return None
    try:
        items = list(headers.items())
    except (AttributeError, TypeError, ValueError):
        return None
    retry_after = next(
        (value for key, value in items if str(key).lower() == "retry-after"),
        None,
    )
    has_retry_after = any(str(key).lower() == "retry-after" for key, _ in items)
    if has_retry_after:
        text = str(retry_after or "").strip()
        if not text:
            return None
        try:
            return max(0.0, min(float(text), _RETRY_AFTER_CAP_SECONDS))
        except ValueError:
            pass
        try:
            from email.utils import parsedate_to_datetime

            when = parsedate_to_datetime(text)
        except (TypeError, ValueError, OverflowError):
            return None
        if when is None:
            return None
        from datetime import datetime, timezone

        if when.tzinfo is None:
            when = when.replace(tzinfo=timezone.utc)
        delta = (when - datetime.now(timezone.utc)).total_seconds()
        if delta <= 0:
            return 0.0
        return min(delta, _RETRY_AFTER_CAP_SECONDS)

    status = getattr(response, "status_code", None)
    if status not in {429, 403}:
        return None
    remaining = next(
        (value for key, value in items if str(key).lower() == "x-ratelimit-remaining"),
        None,
    )
    if status == 403 and str(remaining).strip() != "0":
        return None
    reset = next(
        (value for key, value in items if str(key).lower() == "x-ratelimit-reset"),
        None,
    )
    try:
        delta = float(reset) - time.time()
    except (TypeError, ValueError, OverflowError):
        return None
    return max(0.0, min(delta, _RETRY_AFTER_CAP_SECONDS))


@dataclass
class QuarantineRecord:
    row_index: int = 0
    source_record: dict[str, Any] = field(default_factory=dict)
    reason: str = ""
    stage: str = ""
    error: str = ""
    timestamp: str = ""


def classify_error(error: Exception | str) -> dict[str, Any]:
    """Classify an error as retriable or non-retriable with evidence."""
    text = str(error).lower()
    if isinstance(error, Exception):
        exc_name = type(error).__name__.lower()
    else:
        exc_name = ""
    retriable = False
    evidence: list[str] = []

    # A full_refresh that could not clear the destination must never be retried
    # by the generic write wrapper: attempt two would append onto the rows
    # attempt one failed to remove. Fail the job and let the operator fix the
    # grant or change the sync mode.
    if isinstance(error, FullRefreshDropFailed):
        return {
            "retriable": False,
            "evidence": ["full_refresh_drop_failed"],
            "message": text,
            "class": exc_name,
            "table": error.table_name,
        }

    # A held scan that already served pages cannot be retried in place.
    if isinstance(error, HeldScanInterrupted):
        return {
            "retriable": False,
            "evidence": ["held_scan_interrupted"],
            "message": text,
            "class": exc_name,
        }

    # Already refused a replay once; an outer wrapper must not undo that call.
    if isinstance(error, AmbiguousWriteOutcome):
        return {
            "retriable": False,
            "evidence": ["ambiguous_write_outcome"],
            "message": text,
            "class": exc_name,
        }

    # The slot still has the change. Resume is safe; the slot was kept.
    try:
        from services.cdc_catchup import CdcStreamBehind

        if isinstance(error, CdcStreamBehind):
            return {
                "retriable": True,
                "evidence": ["cdc_stream_behind"],
                "message": text,
                "class": exc_name,
                "code": "cdc_stream_behind",
                "slot_name": error.slot_name,
            }
    except Exception as exc:
        logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)

    # Structured CDC lease conflict — never auto-retry into a live holder.
    try:
        from services.cdc_lease import CdcLeaseConflict

        if isinstance(error, CdcLeaseConflict):
            return {
                "retriable": False,
                "evidence": ["cdc_lease_conflict"],
                "message": text,
                "class": exc_name,
                **error.to_dict(),
            }
    except Exception as exc:
        logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)

    for sig in RETRIABLE_EXCEPTIONS:
        if sig in text or sig in exc_name:
            retriable = True
            evidence.append(f"matched retriable signal: {sig}")

    for pattern in NON_RETRIABLE_PATTERNS:
        if pattern in text:
            retriable = False
            evidence.append(f"matched non-retriable pattern: {pattern}")

    # HTTP status code heuristics
    status_match = re.search(r"\b(4\d\d|5\d\d)\b", text)
    if status_match:
        code = int(status_match.group(1))
        response = getattr(error, "response", None)
        headers = getattr(response, "headers", None)
        try:
            remaining = next(
                (
                    value
                    for key, value in headers.items()
                    if str(key).lower() == "x-ratelimit-remaining"
                ),
                None,
            )
        except (AttributeError, TypeError, ValueError):
            remaining = None
        github_rate_limit = code == 403 and str(remaining).strip() == "0"
        if github_rate_limit:
            retriable = True
            evidence.append("HTTP 403 GitHub rate limit has zero remaining requests")
        elif code in {408, 429} or 500 <= code <= 599:
            # 500 is retriable only if no contract violation evidence is present
            if code == 500 and any(p in text for p in NON_RETRIABLE_PATTERNS):
                retriable = False
                evidence.append("500 but non-retriable pattern present")
            else:
                retriable = True
                evidence.append(f"HTTP {code} is retriable")
        else:
            retriable = False
            evidence.append(f"HTTP {code} is non-retriable")

    return {
        "retriable": retriable,
        "evidence": evidence,
        "message": text,
        "class": exc_name,
    }


class AmbiguousWriteOutcome(Exception):
    """A write failed in a way that may have partially landed, and cannot be replayed.

    Raised instead of retrying when the destination has no way to deduplicate a
    replayed batch. Failing here is deliberate: the job resumes from the durable
    chunk checkpoint, which restarts at a known boundary, rather than re-sending
    a batch that may already be in the destination.
    """

    def __init__(self, cause: BaseException, safety: Any) -> None:
        self.cause = cause
        self.safety = safety
        reason = getattr(safety, "reason", "") or ""
        super().__init__(
            f"Write failed with an unknown outcome and cannot be safely retried: "
            f"{cause}. {reason} Resume the job to continue from the last "
            f"committed chunk."
        )


_DEFAULT_RETRY_SLEEP = time.sleep


def with_retry(
    fn: Callable[[], Any],
    *,
    budget: RetryBudget | None = None,
    on_transient: Callable[[Exception, float], None] | None = None,
    replay_safety: Any | None = None,
    on_replay_blocked: Callable[[Exception, Any], None] | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> Any:
    """Run a function with bounded retry and backoff.

    ``replay_safety`` is a ``services.replay_safety.ReplaySafety`` verdict for a
    destination write. When it reports that a replay could duplicate rows, an
    ambiguous failure stops the retry loop instead of re-sending the batch. A
    failed job that resumes cleanly is recoverable; a job that reports success
    with duplicated rows is not.

    Reads and other side-effect-free work pass no verdict and retry as before.
    """
    budget = budget or RetryBudget()
    if sleep is _DEFAULT_RETRY_SLEEP and time.sleep is not _DEFAULT_RETRY_SLEEP:
        sleep = time.sleep
    last_error: Exception | None = None
    while budget.has_budget():
        try:
            return fn()
        except Exception as exc:  # noqa: BLE001
            last_error = exc
            classification = classify_error(exc)
            if not classification["retriable"]:
                raise
            if replay_safety is not None and not replay_safety.allows_retry(exc):
                if on_replay_blocked:
                    try:
                        on_replay_blocked(exc, replay_safety)
                    except Exception as hook_exc:  # noqa: BLE001
                        logging.getLogger(__name__).warning(
                            "replay-blocked hook failed: %s", hook_exc
                        )
                raise AmbiguousWriteOutcome(exc, replay_safety) from exc
            delay = budget.next_delay()
            server_hint = retry_after_seconds(exc)
            if server_hint is not None:
                delay = max(delay, server_hint)
            if on_transient:
                on_transient(exc, delay)
            sleep(delay)
    raise last_error or RuntimeError("Retry budget exhausted")


def quarantine_record(
    record: dict[str, Any],
    reason: str,
    stage: str,
    error: str | None = None,
    row_index: int = 0,
) -> QuarantineRecord:
    """Create a quarantine record for a malformed/invalid row."""
    from datetime import datetime, timezone
    return QuarantineRecord(
        row_index=row_index,
        source_record=record,
        reason=reason,
        stage=stage,
        error=error or "",
        timestamp=datetime.now(timezone.utc).isoformat(),
    )


def should_quarantine(
    *,
    error: Exception | str,
    row_index: int,
    max_quarantine: int | None = None,
    current_quarantine_count: int = 0,
) -> bool:
    """Return True if the row should be routed to the quarantine bucket."""
    if max_quarantine is not None and current_quarantine_count >= max_quarantine:
        return False
    classification = classify_error(error)
    return not classification["retriable"]


def build_error_report(
    errors: list[dict[str, Any]],
    quarantine: list[QuarantineRecord] | None = None,
) -> dict[str, Any]:
    """Summarize errors for the observability and UI layer."""
    retriable = [e for e in errors if e.get("retriable")]
    non_retriable = [e for e in errors if not e.get("retriable")]
    return {
        "retriable_count": len(retriable),
        "non_retriable_count": len(non_retriable),
        "quarantine_count": len(quarantine or []),
        "retriable_examples": retriable[:3],
        "non_retriable_examples": non_retriable[:3],
        "quarantine_examples": [q.__dict__ for q in (quarantine or [])[:3]],
    }
