"""Seed the job record of a CDC run that is still running.

Freshness counts only live CDC pipelines (``services.cdc_pipeline_liveness``,
D411): a poll whose job the job store does not know is inactive. A test that
reads freshness for a poll it stamped seeds that poll's running job here (the
in-memory job store the suite uses), removed again when the test ends.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any


def seed_running_cdc_job(monkeypatch: Any, job_id: str, *, workspace_id: str = "", status: str = "running") -> None:
    from services.mongodb_service import get_mongodb_service

    store = get_mongodb_service()
    monkeypatch.setitem(store._jobs, job_id, {
        "_id": job_id, "status": status, "workspace_id": workspace_id, "sync_mode": "cdc",
        "created_at": datetime.now(timezone.utc).isoformat(),
    })
