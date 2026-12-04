"""S3 overwrite set-aside: a leased, owned backup prefix (D441).

An S3 overwrite copies every object of the export (the single object and any
part objects) to ``<base>.__df_bak/<key>`` before the writer replaces them; a
failed run puts them back and a committed run drops them.

A run cut off before it settled left that prefix next to the live export, and
every later run refused: nothing said whether the backup or the live export
held the data to keep. A marker inside the prefix (``__df_set_aside.json``)
now answers it, and doubles as the lease on the key:

- it is created with a conditional put (``If-None-Match: *``) before anything
  is copied, so a second overwrite of the same key refuses up front instead
  of copying a half-written export over the first run's backup;
- it names the owning job, a run token, the state (``setting_aside``,
  ``set_aside``, ``committed``, ``restored``) and the exact objects it holds.
  Only those objects are ever copied back or deleted; anything else a person
  put under the prefix stays.
- every later change is a conditional put on the marker's ETag, so two runs
  can never both take over the same leftover.

A leftover with no live export next to it is the only copy of the data. It
is adopted as this run's backup unless its owner is still running (or the
job store cannot be read), and no refusal ever suggests deleting it.

A leftover is settled by its owning job's state in the job store:

- ``committed`` / ``restored``, a ``setting_aside`` whose run is over, or an
  owner that completed: the live export is the truth, so the backup is dropped;
- ``set_aside`` whose owner failed or was cancelled: the backup is the truth,
  so it becomes this run's backup (put back if this run fails);
- an owner still running, unknown, or a marker that is not ours: refused,
  naming the job, with both kept.

A prefix with no marker predates this release (this release writes the
marker before it copies anything). It is dropped only when every object in it
is byte-identical to a live export object, under a freshly taken lease;
otherwise it is refused, as before.

A committed run writes ``committed`` before the job reports success; when that
write fails the job is not reported as plain success (``uncommitted``).

The lease is only as good as the store's conditional writes. Support is
decided by a live probe, once per endpoint, bucket and client (a second
``If-None-Match: *`` put and a stale ``If-Match`` put must both answer 412),
not by vendor name, so every S3-compatible store we connect to (AWS S3,
MinIO, Wasabi, R2, B2, Spaces, GCS interop) is covered by one rule. AWS S3
documents both conditions; the test store (moto) enforces them. Where the
probe passes the marker is the lease. Where it fails, or a put
answers 501, the marker is written plainly and read back, and runs take
turns through a job-store claim keyed on the endpoint, bucket and export
(``claim_job_idempotency``: an atomic insert in MongoDB), which blocks while
the holding job is unfinished. Without a job store such a store is
unprotected against two runs listing the prefix at the same instant; that
is logged on every run. Every run also reads the marker before taking an
empty prefix, so a run that started second still finds the first one's.

An owner the job store has no record of (purged, or another installation)
cannot say which copy holds the data to keep, and a marker's age cannot
either: a run that committed but failed to write ``committed`` looks the
same as one that failed. That leftover is refused with the operator's
release step (which prefix to delete, or which objects to copy back).
"""

from __future__ import annotations

import hashlib
import json
import logging
import threading
import time
import uuid
from typing import Any, Callable

from connectors.table_manager import TableDropError

logger = logging.getLogger(__name__)

SUFFIX = "__df_bak"
MARKER = "__df_set_aside.json"
_CREATED_BY = "datawrap"
_LOST = {"PreconditionFailed", "ConditionalRequestConflict", "412", "409"}
_UNSUPPORTED = {"NotImplemented", "501"}
_LIVE_IS_TRUTH = {"committed", "restored"}
_COMPLETED = {"completed", "completed_with_quarantine", "completed_with_warnings"}
_ENDED_UNCOMMITTED = {"failed", "cancelled"}
#: What a job-status reader answers for a job the store has no record of.
OWNER_MISSING = "missing"
_CLAIM_TTL_SECONDS = 24 * 3600
_PROBE_TTL_SECONDS = 3600.0  # a store's settings can change; probe again after an hour
_PROBED: dict[tuple[str, str, str], tuple[bool, float]] = {}
_PROBE_LOCK = threading.Lock()

JobStatus = Callable[[str], str]


def _code(exc: BaseException) -> str:
    err = (getattr(exc, "response", None) or {}).get("Error", {}) or {}
    status = (getattr(exc, "response", None) or {}).get("ResponseMetadata", {}) or {}
    return str(err.get("Code") or status.get("HTTPStatusCode") or "")


def _refuse(base: str, message: str) -> TableDropError:
    refused = TableDropError(base, message)
    refused.remedy = ""  # the message is the remedy; grant / append advice would not help
    return refused


class S3SetAside:
    """Copy the export's objects aside under a leased, owned prefix."""

    # ------------------------------------------------------------ plumbing

    @staticmethod
    def _client(cfg: dict[str, Any]) -> Any:
        from connectors.aws_common import boto3_client

        return boto3_client("s3", cfg)

    @staticmethod
    def _base(cfg: dict[str, Any], table_name: str, schema: str | None) -> str:
        from connectors.object_store_common import normalize_object_base_key
        from services.dialect_profiles import schema_from_cfg

        # The writer's own prefix rule, so the backup covers the key it replaces.
        prefix = schema_from_cfg("s3", cfg, schema=schema)
        return normalize_object_base_key(
            table_name, str(prefix or ""), str(cfg.get("file_format") or "")
        )

    @staticmethod
    def _bucket(cfg: dict[str, Any]) -> str:
        bucket = str(cfg.get("database") or "").strip()
        if not bucket:
            raise ValueError("S3 overwrite needs a bucket")
        return bucket

    @staticmethod
    def _list(client: Any, bucket: str, prefix: str) -> list[str]:
        keys: list[str] = []
        paginator = client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            keys.extend(str(item["Key"]) for item in page.get("Contents") or [])
        return keys

    def _export_keys(self, client: Any, bucket: str, base: str) -> list[str]:
        from connectors.object_store_common import object_parts_prefix

        keys = [base] if self._present(client, bucket, base) else []
        for key in self._list(client, bucket, object_parts_prefix(base)):
            if key not in keys:
                keys.append(key)
        return keys

    @staticmethod
    def _missing(exc: BaseException, codes: set[str]) -> bool:
        return _code(exc) in codes

    def _present(self, client: Any, bucket: str, key: str) -> bool:
        try:
            client.head_object(Bucket=bucket, Key=key)
            return True
        except Exception as exc:  # noqa: BLE001 - 404 is absent, anything else is real
            if self._missing(exc, {"404", "NoSuchKey", "NotFound"}):
                return False
            raise

    def _bucket_exists(self, client: Any, bucket: str) -> bool:
        try:
            client.head_bucket(Bucket=bucket)
            return True
        except Exception as exc:  # noqa: BLE001 - a missing bucket has nothing to keep
            if self._missing(exc, {"404", "NoSuchBucket", "NotFound"}):
                return False
            raise

    @staticmethod
    def _copy(client: Any, bucket: str, src: str, dst: str) -> None:
        # Managed copy: multipart for objects over 5 GB.
        client.copy({"Bucket": bucket, "Key": src}, bucket, dst)

    @staticmethod
    def _backup_prefix(base: str) -> str:
        return f"{base}.{SUFFIX}/"

    # ------------------------------------------------------ conditional writes

    @staticmethod
    def _where(cfg: dict[str, Any]) -> str:
        return str(cfg.get("connection_string") or cfg.get("endpoint_url") or cfg.get("region") or "aws")

    def _conditional(self, client: Any, cfg: dict[str, Any], bucket: str, base: str) -> bool:
        """Whether this store enforces If-None-Match / If-Match on put (probed once, cached)."""
        cache = (self._where(cfg), bucket, type(client).__qualname__)
        with _PROBE_LOCK:
            held = _PROBED.get(cache)
            if held is not None and time.monotonic() - held[1] < _PROBE_TTL_SECONDS:
                return held[0]
        probe = f"{base}.{SUFFIX}.probe-{uuid.uuid4().hex[:12]}"
        enforced = False
        try:
            client.put_object(Bucket=bucket, Key=probe, Body=b"1", IfNoneMatch="*")
            enforced = all(self._refused(client, bucket, probe, cond)
                           for cond in ({"IfNoneMatch": "*"}, {"IfMatch": '"00000000000000000000000000000000"'}))
        except Exception as exc:  # noqa: BLE001 - a store that cannot be probed is treated as unenforced
            logger.warning("S3 conditional-write probe failed on %s: %s", bucket, _code(exc) or type(exc).__name__)
        finally:
            self._delete_probe(client, bucket, probe)
        with _PROBE_LOCK:
            _PROBED[cache] = (enforced, time.monotonic())
        if not enforced:
            logger.warning("S3 store at %s does not enforce conditional writes; overwrite leases "
                           "fall back to the job store", bucket)
        return enforced

    @staticmethod
    def _delete_probe(client: Any, bucket: str, probe: str) -> None:
        """Delete the probe object, retrying once. File pickups skip it if it stays."""
        for attempt in (1, 2):
            try:
                client.delete_object(Bucket=bucket, Key=probe)
                return
            except Exception as exc:  # noqa: BLE001 - a leftover probe object holds no data
                logger.warning("S3 probe object %s not deleted (attempt %d): %s",
                               probe, attempt, _code(exc) or type(exc).__name__)

    @staticmethod
    def _refused(client: Any, bucket: str, key: str, cond: dict[str, str]) -> bool:
        try:
            client.put_object(Bucket=bucket, Key=key, Body=b"2", **cond)
        except Exception as exc:  # noqa: BLE001 - only a precondition refusal proves enforcement
            return _code(exc) in _LOST
        return False

    def _claim(self, job_claims: Any, cfg: dict[str, Any], bucket: str, base: str, job_id: str) -> None:
        """Where the store cannot hold the lease: one run per export, through the job store."""
        claim = getattr(job_claims, "claim_job_idempotency", None)
        if claim is None or not job_id:
            logger.warning("S3 overwrite of %s runs without a lease: the store does not enforce "
                           "conditional writes and no job store is at hand", base)
            return
        key = "s3-set-aside:" + hashlib.sha256(f"{self._where(cfg)}|{bucket}|{base}".encode()).hexdigest()[:40]
        acquired, holder, status = claim(key=key, job_id=job_id, ttl_seconds=_CLAIM_TTL_SECONDS)
        if acquired or holder == job_id:
            return
        raise _refuse(base, (
            f"another overwrite of {base} (job {holder or 'unknown'}, {status or 'running'}) is running, "
            "and this store does not enforce conditional writes, so overwrites of one export take "
            "turns. Run again once that job has finished."))

    # -------------------------------------------------------------- marker

    def _read_marker(self, client: Any, bucket: str, prefix: str) -> tuple[dict[str, Any] | None, str]:
        """``(doc, etag)``; ``({}, etag)`` for a marker that is not provably ours; ``(None, "")`` if absent."""
        try:
            got = client.get_object(Bucket=bucket, Key=prefix + MARKER)
        except Exception as exc:  # noqa: BLE001 - 404 is absent, anything else is real
            if self._missing(exc, {"404", "NoSuchKey", "NotFound"}):
                return None, ""
            raise
        etag = str(got.get("ETag") or "")
        try:
            doc = json.loads(got["Body"].read().decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            return {}, etag
        valid = (
            isinstance(doc, dict) and doc.get("created_by") == _CREATED_BY and doc.get("token")
            and isinstance(doc.get("objects"), list) and "job_id" in doc
        )
        return (doc if valid else {}), etag

    def _write_marker(
        self, client: Any, bucket: str, base: str, prefix: str, doc: dict[str, Any], *, etag: str = "",
        conditional: bool = True,
    ) -> str:
        """Create (no ``etag``) or replace (``etag``) the marker atomically; the new ETag.

        A lost race refuses. On a store without conditional writes the put is
        plain, then read back: it must carry this run's token.
        """
        body = json.dumps(doc, sort_keys=True).encode("utf-8")
        cond = {"IfMatch": etag} if etag else {"IfNoneMatch": "*"}
        try:
            if conditional:
                return str(client.put_object(Bucket=bucket, Key=prefix + MARKER, Body=body, **cond).get("ETag") or "")
        except Exception as exc:  # noqa: BLE001 - classified below, never swallowed
            code = _code(exc)
            if code in _LOST:
                held, _ = self._read_marker(client, bucket, prefix)
                raise _refuse(base, (
                    f"another overwrite of {base} holds its backup {prefix} "
                    f"(job {(held or {}).get('job_id') or 'unknown'}). Run again once that job has finished."
                )) from exc
            if code not in _UNSUPPORTED:
                raise
            logger.warning("S3 store has no conditional writes; marker for %s written unconditionally", base)
        put = client.put_object(Bucket=bucket, Key=prefix + MARKER, Body=body)
        held, _ = self._read_marker(client, bucket, prefix)
        if (held or {}).get("token") != doc.get("token"):
            raise _refuse(base, f"another overwrite of {base} took its backup {prefix}. Run again.")
        return str(put.get("ETag") or "")

    @staticmethod
    def _doc(job_id: str, state: str, objects: list[str]) -> dict[str, Any]:
        return {"created_by": _CREATED_BY, "job_id": str(job_id or ""), "token": uuid.uuid4().hex,
                "state": state, "objects": list(objects)}

    # ---------------------------------------------------------- leftovers

    def _same_bytes(self, client: Any, bucket: str, a: str, b: str) -> bool:
        ha, hb = client.head_object(Bucket=bucket, Key=a), client.head_object(Bucket=bucket, Key=b)
        if int(ha.get("ContentLength") or 0) != int(hb.get("ContentLength") or 0):
            return False
        if ha.get("ETag") and ha.get("ETag") == hb.get("ETag"):
            return True
        import hashlib

        def digest(key: str) -> str:
            h = hashlib.sha256()
            for chunk in client.get_object(Bucket=bucket, Key=key)["Body"].iter_chunks(1 << 20):
                h.update(chunk)
            return h.hexdigest()

        return digest(a) == digest(b)

    def _mirrors_live(self, client: Any, bucket: str, prefix: str, names: list[str], live: list[str]) -> bool:
        """Every unmarked backup object is a live export object, byte for byte."""
        return bool(names) and set(names) <= set(live) and all(
            self._same_bytes(client, bucket, name, prefix + name) for name in names)

    @staticmethod
    def _owner_status(owner: str, job_status: JobStatus | None) -> str:
        if not owner or job_status is None:
            return ""
        try:
            return str(job_status(owner) or "")
        except Exception as exc:  # noqa: BLE001 - an unreadable owner is an unknown owner: refuse
            logger.warning("Could not read job %s for an S3 overwrite backup: %s", owner, exc)
            return ""

    def _verdict(self, base: str, prefix: str, doc: dict[str, Any], has_live: bool,
                 job_id: str, job_status: JobStatus | None) -> str:
        """``drop`` (live is the truth) or ``adopt`` (the backup is); refuses otherwise."""
        if not doc and not has_live:
            raise _refuse(base, (
                f"backup {prefix} holds the only copy of {base} (there is no live export), and its "
                f"marker is not one this product wrote. Copy its objects back to their keys without "
                f"the {prefix} prefix, then run again. Do not delete {prefix} before that."))
        if not doc:
            raise _refuse(base, (
                f"backup {prefix} from an earlier overwrite is still present next to {base}, and "
                f"its marker is not one this product wrote. Check which holds the data to keep, "
                f"delete the other (or the whole {prefix} prefix), then run again."))
        state, owner = str(doc.get("state") or ""), str(doc.get("job_id") or "")
        if not has_live:
            verdict = "adopt"  # the backup is the only copy left
        elif state in _LIVE_IS_TRUTH:
            return "drop"
        else:
            verdict = "adopt" if state == "set_aside" else "drop"
        if owner and owner == job_id:
            return verdict  # this job's own earlier attempt
        status = self._owner_status(owner, job_status)
        if status in _COMPLETED:
            return verdict if not has_live else "drop"
        if status in _ENDED_UNCOMMITTED:
            return verdict
        if not has_live and (not owner or status == OWNER_MISSING):
            # No live export and no job to ask: the backup is the only copy.
            # It becomes this run's backup, put back if this run fails.
            return "adopt"
        if owner and status and status != OWNER_MISSING:
            raise _refuse(base, (
                f"backup {prefix} next to {base} belongs to job {owner}, which is still {status}. "
                "Wait for that job to finish (or cancel it), then run again."))
        who = f"job {owner}, which the job store has no record of" if owner else "a run with no recorded job"
        if status != OWNER_MISSING and owner:
            raise _refuse(base, (
                f"backup {prefix} next to {base} belongs to job {owner}, whose state could not be read "
                "from the job store. Run again once the job store answers."))
        # Reached only with a live export: both copies exist, so either may be released.
        objects = ", ".join(str(o) for o in doc.get("objects") or []) or base
        raise _refuse(base, (
            f"backup {prefix} next to {base} belongs to {who}, so which copy holds the data to keep "
            f"cannot be told. To keep the live export, delete the {prefix} prefix. To keep the backup, "
            f"copy {prefix}<key> back over each of {objects}, then delete the {prefix} prefix. Then run again."))

    def _settle_leftover(self, client: Any, bucket: str, base: str, prefix: str, live: list[str],
                         stale: list[str], job_id: str, job_status: JobStatus | None,
                         conditional: bool = True) -> tuple[bool, str]:
        """Take over the leftover: ``(adopted, marker etag)``. Dropped, the marker stays held."""
        doc, etag = self._read_marker(client, bucket, prefix)
        if doc is None:  # data with no marker: an earlier release's backup, or not ours
            names = [k[len(prefix):] for k in stale]
            if live and self._mirrors_live(client, bucket, prefix, names, live):
                # Every object equals a live one (a run cut off before it wrote): lossless to drop.
                etag = self._write_marker(client, bucket, base, prefix, self._doc(job_id, "settling", names),
                                          conditional=conditional)
                for name in names:
                    client.delete_object(Bucket=bucket, Key=prefix + name)
                return False, etag
            if live:
                from connectors.overwrite_set_aside import _refuse_ambiguous

                raise _refuse_ambiguous(base, prefix, "s3")
            return True, self._write_marker(client, bucket, base, prefix, self._doc(job_id, "set_aside", names),
                                            conditional=conditional)
        verdict = self._verdict(base, prefix, doc, bool(live), job_id, job_status)
        objects = self._own_objects(base, prefix, doc)
        claimed = self._doc(job_id, "set_aside" if verdict == "adopt" else "settling", objects)
        etag = self._write_marker(client, bucket, base, prefix, claimed, etag=etag, conditional=conditional)
        if verdict == "adopt":
            return True, etag
        for name in objects:
            client.delete_object(Bucket=bucket, Key=prefix + name)
        return False, etag

    # ----------------------------------------------------------- lifecycle

    def retire(self, cfg: dict[str, Any], table_name: str, schema: str | None, *,
               job_id: str = "", job_status: JobStatus | None = None, job_claims: Any = None) -> str | None:
        client = self._client(cfg)
        bucket = self._bucket(cfg)
        base = self._base(cfg, table_name, schema)
        if not self._bucket_exists(client, bucket):
            # The writer creates the bucket; there is no previous export.
            return None
        conditional = self._conditional(client, cfg, bucket, base)
        if not conditional:
            self._claim(job_claims, cfg, bucket, base, job_id)
        prefix = self._backup_prefix(base)
        live = self._export_keys(client, bucket, base)
        stale = self._list(client, bucket, prefix)
        if not stale and self._read_marker(client, bucket, prefix)[0] is not None:
            stale = [prefix + MARKER]  # written since the listing: another run holds the key
        etag = ""
        if stale:
            adopted, etag = self._settle_leftover(client, bucket, base, prefix, live, stale, job_id, job_status,
                                                  conditional)
            if adopted:
                return prefix
        if not live:
            if etag:
                client.delete_object(Bucket=bucket, Key=prefix + MARKER)
            return None
        foreign = set(self._list(client, bucket, prefix)) & {prefix + k for k in live}
        if foreign:
            raise _refuse(base, (
                f"{sorted(foreign)[0]} under backup {prefix} was not written by this product; "
                f"move it out of {prefix}, then run again."))
        doc = self._doc(job_id, "setting_aside", live)
        etag = self._write_marker(client, bucket, base, prefix, doc, etag=etag, conditional=conditional)
        for key in live:
            self._copy(client, bucket, key, prefix + key)
        # set_aside only once every object is copied: a copy cut short is dropped next run.
        self._write_marker(client, bucket, base, prefix, {**doc, "state": "set_aside"}, etag=etag,
                           conditional=conditional)
        return prefix

    @staticmethod
    def _own_objects(base: str, backup: str, doc: dict[str, Any]) -> list[str]:
        """The marker's objects, each the export key or one of its parts; refuses any other."""
        from connectors.object_store_common import object_parts_prefix

        parts = object_parts_prefix(base)
        objects = [str(o) for o in doc.get("objects") or []]
        stray = [o for o in objects if o != base and not (o.startswith(parts) and len(o) > len(parts))]
        if stray:
            raise _refuse(base, (
                f"backup {backup} lists {stray[0]!r}, which is not {base} or one of its parts; "
                f"the marker was changed outside this product. Nothing was copied or deleted."))
        return objects

    def _held(self, client: Any, bucket: str, base: str, backup: str) -> tuple[dict[str, Any], str]:
        doc, etag = self._read_marker(client, bucket, backup)
        if not doc:
            raise TableDropError(base, f"backup {backup} has no marker this product wrote; left in place")
        return doc, etag

    def restore(self, cfg: dict[str, Any], table_name: str, backup: str, schema: str | None) -> None:
        from connectors.overwrite_set_aside import _live_name_from_backup

        client = self._client(cfg)
        bucket = self._bucket(cfg)
        base = _live_name_from_backup(backup, "") or self._base(cfg, table_name, schema)
        doc, etag = self._held(client, bucket, base, backup)
        objects = self._own_objects(base, backup, doc)
        present = set(self._list(client, bucket, backup))
        if not objects or any(backup + name not in present for name in objects):
            raise TableDropError(base, f"backup {backup} is missing")
        for key in self._export_keys(client, bucket, base):
            client.delete_object(Bucket=bucket, Key=key)
        for name in objects:
            self._copy(client, bucket, backup + name, name)
        # Put back before anything is deleted: a restore cut short now leaves live as the truth.
        self._write_marker(client, bucket, base, backup, {**doc, "state": "restored"}, etag=etag,
                           conditional=self._conditional(client, cfg, bucket, base))
        for name in objects:
            client.delete_object(Bucket=bucket, Key=backup + name)
        client.delete_object(Bucket=bucket, Key=backup + MARKER)

    def discard(self, cfg: dict[str, Any], table_name: str, backup: str, schema: str | None) -> None:
        client = self._client(cfg)
        bucket = self._bucket(cfg)
        base = self._base(cfg, table_name, schema)
        try:
            doc, etag = self._held(client, bucket, base, backup)
            objects = self._own_objects(base, backup, doc)
            # Committed before the job reports success: a drop cut short is dropped next run.
            self._write_marker(client, bucket, base, backup, {**doc, "state": "committed"}, etag=etag,
                               conditional=self._conditional(client, cfg, bucket, base))
        except Exception as exc:  # noqa: BLE001 - re-raised: the job must not read plain success
            exc.uncommitted = True  # type: ignore[attr-defined]
            raise
        try:
            for name in objects:
                client.delete_object(Bucket=bucket, Key=backup + name)
            client.delete_object(Bucket=bucket, Key=backup + MARKER)
        except Exception as exc:  # noqa: BLE001 - re-raised: committed, the next run drops the rest
            exc.uncommitted = False  # type: ignore[attr-defined]
            raise
