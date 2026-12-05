"""A job's file export in a bucket its workspace picked (D384).

On Datawrap Cloud a file export cannot land on one server's own disk: it goes
to the deployment's export bucket (``services.export_object_store``), and with
none configured nothing can be exported, so an exit rehearsal could not run.
A rehearsal may instead name a saved S3-compatible connection of its own
workspace (S3, MinIO, Cloudflare R2, ...). Each extract is then written exactly
as a file export (the same bytes, the same dialect the verifier reads back),
uploaded to that connection's bucket under a prefix while it is hashed, and
read back from there to be verified. The objects stay in the workspace's own
bucket: Datawrap's export retention never deletes them.

The target rides on the file-export destination's ``extra``
(``export_target_connector_id`` and ``export_target_prefix``). It is resolved
inside the job's workspace and bound for the whole tracked job
(:func:`bind_export_target`), so every check that asks "may a file export run
here" (:func:`services.local_file_policy.local_destination_refusal`) sees it.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any

TARGET_KEY = "export_target_connector_id"
PREFIX_KEY = "export_target_prefix"
DEFAULT_PREFIX = "datawrap-exit"
_SEGMENT = re.compile(r"[^A-Za-z0-9._-]+")


@dataclass(frozen=True)
class ExportTarget:
    connector_id: str
    connector_name: str
    workspace_id: str
    bucket: str
    prefix: str
    cfg: dict[str, Any] = field(repr=False, compare=False)

    def describe(self) -> dict[str, str]:
        """What a job summary and a stored part record: never a credential."""
        return {"connector_id": self.connector_id, "connector_name": self.connector_name,
                "bucket": self.bucket, "prefix": self.prefix}


def clean_prefix(raw: Any) -> str:
    parts = [_SEGMENT.sub("_", p) for p in str(raw or "").strip().strip("/").split("/") if p not in ("", ".", "..")]
    return "/".join(parts)[:200] or DEFAULT_PREFIX


def _s3_settings(connector_id: str, workspace_id: str) -> tuple[dict[str, Any], str, str]:
    """(resolved connection settings, connector name, engine) of a saved connection in ``workspace_id``."""
    from types import SimpleNamespace

    from services.schedule_runner import _resolve_connector_for_schedule
    from src.transfer.adapters import resolve_connector_config
    from src.transfer.models import EndpointConfig

    conn = _resolve_connector_for_schedule(connector_id, SimpleNamespace(workspace_id=workspace_id))
    if not conn:
        return {}, "", ""
    kind = str(conn.get("type") or "").lower()
    cfg = resolve_connector_config(
        EndpointConfig(kind="database", format=kind, connector_id=connector_id), workspace_id=workspace_id or None
    )
    return dict(cfg), str(conn.get("name") or ""), kind


def resolve_export_target(connector_id: str, workspace_id: str, prefix: Any = "") -> ExportTarget:
    """The picked bucket, checked; ``ValueError`` names what is wrong and the fix."""
    from src.transfer.connector_capabilities import resolve_driver_type

    cid = str(connector_id or "").strip()
    if not cid:
        raise ValueError("Choose the saved S3-compatible connection to write the extracts to.")
    cfg, name, kind = _s3_settings(cid, str(workspace_id or ""))
    if not kind:
        raise ValueError("The extract destination connection was not found in this workspace.")
    if resolve_driver_type(kind) != "s3":
        raise ValueError(
            f"The extract destination must be an S3-compatible bucket connection (S3, MinIO, R2); "
            f"{name or cid} is a {kind} connection."
        )
    bucket = str(cfg.get("database") or "").strip()
    if not bucket:
        raise ValueError(f"The connection {name or cid} names no bucket. Set its bucket (the Database field).")
    cfg["workspace_id"] = str(workspace_id or "")
    return ExportTarget(connector_id=cid, connector_name=name, workspace_id=str(workspace_id or ""),
                        bucket=bucket, prefix=clean_prefix(prefix), cfg=cfg)


#: How long a rehearsal waits for the picked bucket to answer before it starts.
PROBE_TIMEOUT_SECONDS = 15.0


def probe_bucket(target: ExportTarget, *, timeout: float = PROBE_TIMEOUT_SECONDS) -> str:
    """Check the picked bucket answers before any row is read; ``ValueError`` in plain words.

    One ``HeadBucket``, bounded in time: a deleted bucket, revoked credentials
    or an endpoint that does not answer refuse the rehearsal up front instead
    of failing every table after its source was read.

    Returns ``""`` when the bucket was checked, or a warning when Datawrap had
    no slot to check it (earlier checks of slow systems still running, possibly
    other tenants'): the rehearsal is not refused for that, it is unchecked.
    """
    from services.platform_capacity import BUSY, busy_reason, raise_unless_finished, run_bounded

    name = target.connector_name or target.connector_id
    try:
        # A pool per call left a thread behind for every silent endpoint (D447
        # review); an abandoned probe is bounded per workspace instead.
        result = run_bounded(
            "export-target-probe", lambda: target_client(target).head_bucket(Bucket=target.bucket),
            seconds=timeout, limit=2, scope=str(target.workspace_id or ""),
        )
        if result.why in BUSY:
            return (
                busy_reason(result.why, f"the check of bucket {target.bucket}")
                .replace(" Try again in a minute.", "")
                + " The rehearsal started without it; a bucket that does not answer fails its first table."
            )
        raise_unless_finished(
            result,
            what=f"the check of bucket {target.bucket}",
            slow=(
                f"The bucket {target.bucket} of {name} did not answer within {timeout:.0f} seconds. "
                "Check the connection's endpoint, or pick another extract destination."
            ),
        )
    except TimeoutError as exc:
        raise ValueError(str(exc)) from exc
    except ValueError:
        raise
    except Exception as exc:  # noqa: BLE001 - the reason is named by its code, never a raw dump
        from services.platform_capacity import PlatformCapacityExhausted

        if isinstance(exc, PlatformCapacityExhausted):
            raise ValueError(str(exc)) from exc
        code = str(getattr(exc, "response", {}).get("Error", {}).get("Code", "") or "")
        if code in {"404", "NoSuchBucket", "NotFound"}:
            raise ValueError(
                f"The bucket {target.bucket} of {name} was not found. Create it, or pick another "
                "extract destination."
            ) from exc
        if code in {"403", "AccessDenied", "Forbidden"}:
            raise ValueError(
                f"{name} may not use the bucket {target.bucket} (access denied). Check the "
                "connection's credentials, or pick another extract destination."
            ) from exc
        raise ValueError(
            f"The bucket {target.bucket} of {name} could not be reached ({type(exc).__name__}). "
            "Check the connection, or pick another extract destination."
        ) from exc
    return ""


def destination_target_fields(destination: Any) -> tuple[str, str]:
    """(connector id, prefix) a file-export destination names, or ``("", "")``."""
    extra = getattr(destination, "extra", None)
    if isinstance(destination, dict):
        extra = destination.get("extra")
    if not isinstance(extra, dict):
        return "", ""
    return str(extra.get(TARGET_KEY) or "").strip(), str(extra.get(PREFIX_KEY) or "")


_bound: ContextVar[ExportTarget | None] = ContextVar("export_target", default=None)


@contextmanager
def bind_export_target(destination: Any, workspace_id: str) -> Iterator[ExportTarget | None]:
    """Bind the destination's picked bucket for a tracked job; nothing when it names none.

    A target that no longer resolves (deleted, moved, not S3) binds nothing:
    :func:`export_target_refusal` (``job_scope.start_refusal``) then fails the
    run with that sentence before it reads a row, never falling back to a disk
    or a bucket nobody chose.
    """
    connector_id, prefix = destination_target_fields(destination)
    target = None
    if connector_id:
        try:
            target = resolve_export_target(connector_id, workspace_id, prefix)
        except ValueError:
            target = None
    token = _bound.set(target)
    try:
        yield target
    finally:
        _bound.reset(token)


#: Said when a run names a bucket but none is bound for it (a lookup failed while the job started).
UNBOUND_TARGET = (
    "The extract destination could not be bound to this run, so nothing was written. "
    "Start the run again; if it repeats, check the destination connection."
)


def export_target_refusal(request: Any) -> str | None:
    """Why the bucket this run's file export picked cannot be written, or ``None``.

    Asked inside the tracked job (``job_scope.start_refusal``): a destination
    that names a bucket but has none bound is refused even when a second
    lookup now succeeds, so the export can never fall back to the
    deployment's bucket or disk.
    """
    connector_id, prefix = destination_target_fields(getattr(request, "destination", None))
    if not connector_id:
        return None
    try:
        resolve_export_target(connector_id, str(getattr(request, "workspace_id", "") or ""), prefix)
    except ValueError as exc:
        return str(exc)
    if bound_export_target() is None:
        return UNBOUND_TARGET
    return None


def unbound_target_refusal(destination: Any) -> str | None:
    """The last door before an export lands: a destination naming a bucket with none bound is refused."""
    connector_id, _prefix = destination_target_fields(destination)
    return UNBOUND_TARGET if connector_id and bound_export_target() is None else None


def bound_export_target() -> ExportTarget | None:
    return _bound.get()


def target_client(target: ExportTarget) -> Any:
    """An S3 client for the picked bucket (the connection's own endpoint, credentials and egress rules)."""
    from connectors.aws_common import boto3_client

    return boto3_client("s3", dict(target.cfg), workspace_id=target.workspace_id)


def target_object_key(target: ExportTarget, job_id: str, filename: str) -> str:
    seg = lambda value, fallback: _SEGMENT.sub("_", str(value or "")).strip("._") or fallback  # noqa: E731
    return f"{target.prefix}/{seg(target.workspace_id, '_unscoped')}/{seg(job_id, 'job')}/{seg(filename, 'export')}"


def open_target_object(part: dict[str, Any]) -> Any:
    """The stored bytes of a part written to a picked bucket (re-resolved in its workspace)."""
    where = part.get("export_target") or {}
    target = resolve_export_target(str(where.get("connector_id") or ""), str(where.get("workspace_id") or ""),
                                   where.get("prefix"))
    # The bucket it was written to, with the connection's current credentials.
    bucket = str(where.get("bucket") or "") or target.bucket
    return target_client(target).get_object(Bucket=bucket, Key=part["object_key"])["Body"]
