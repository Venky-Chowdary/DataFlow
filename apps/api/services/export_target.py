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


def export_target_refusal(request: Any) -> str | None:
    """Why the bucket this run's file export picked cannot be written, or ``None``."""
    connector_id, prefix = destination_target_fields(getattr(request, "destination", None))
    if not connector_id:
        return None
    try:
        resolve_export_target(connector_id, str(getattr(request, "workspace_id", "") or ""), prefix)
    except ValueError as exc:
        return str(exc)
    return None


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
