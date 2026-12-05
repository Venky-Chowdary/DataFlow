"""D447 AC-2 / AC-4: a platform resource failure is Datawrap's, and says what landed.

Round 82: every transfer failed "Datawrap couldn't identify the cause of this
failure. The database said: can't start new thread", and a Qdrant ->
PostgreSQL run that had written all 29 rows reported failed without them.
Reproduced here on the real engine (SQLite -> SQLite, in process): the
pre-fix job error was exactly that sentence, and with the failure raised
after the write (Gate-8) the job held 200 committed rows while its message
never mentioned them.
"""

from __future__ import annotations

import errno
import os
import re
import sqlite3
import threading
import uuid
from pathlib import Path

import pytest

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")

import src.transfer.engine as engine_mod  # noqa: E402
from src.transfer.engine import UniversalTransferEngine  # noqa: E402
from src.transfer.models import EndpointConfig, TransferRequest  # noqa: E402


@pytest.fixture()
def run(tmp_path: Path, monkeypatch):
    from tests.test_property2_golden_path_never_blocked import _FakeMongo

    import services.sync_cursor as sc
    from services import platform_capacity

    platform_capacity.reset_for_tests()
    monkeypatch.setenv("DATAFLOW_CONFINE_LOCAL_FILES", "0")
    fake = _FakeMongo()
    monkeypatch.setattr(engine_mod, "get_mongodb_service", lambda: fake)
    monkeypatch.setattr(sc, "STORE_PATH", tmp_path / "sync_cursors.json")
    monkeypatch.setattr(sc, "_mongo_cursors", lambda: None)
    src = tmp_path / "src.sqlite"
    conn = sqlite3.connect(str(src))
    with conn:
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
        conn.executemany("INSERT INTO t VALUES (?, ?)", [(i, f"v{i}") for i in range(200)])
    conn.close()

    def _go():
        dst = tmp_path / f"dst_{uuid.uuid4().hex[:6]}.sqlite"
        job_id = "d447" + uuid.uuid4().hex[:16]
        fake.update_job_status(job_id, "pending", transfer_request={})
        request = TransferRequest(
            source=EndpointConfig(kind="database", format="sqlite", database=str(src), table="t"),
            destination=EndpointConfig(kind="database", format="sqlite", database=str(dst), table="t"),
            sync_mode="overwrite",
            skip_preflight=True,
            validation_mode="strict",
        )
        result = UniversalTransferEngine().execute_tracked(request, job_id)
        return result, fake.get_job(job_id) or {}, dst

    return _go


def _no_new_threads(monkeypatch):
    real_start = threading.Thread.start

    def no_thread(self, *a, **k):
        raise RuntimeError("can't start new thread")

    monkeypatch.setattr(threading.Thread, "start", no_thread)
    return real_start


def _assert_platform_message(text: str) -> None:
    assert "The database said" not in text, text
    assert "couldn't identify the cause" not in text, text
    assert "Datawrap platform failure" in text, text
    assert "worker threads" in text, text
    assert re.search(r"Reference: [0-9a-f-]{16,}", text), text


def test_a_thread_exhaustion_job_failure_names_datawrap_with_a_reference(run, monkeypatch):
    _no_new_threads(monkeypatch)
    result, job, _dst = run()
    assert result.success is False
    assert job["status"] == "failed"
    assert job["error_code"] == "platform.resource_exhausted"
    _assert_platform_message(job["error"])
    _assert_platform_message(str(result.error))


def test_a_platform_failure_after_the_write_states_the_committed_rows(run, monkeypatch):
    def gate8_without_a_thread(*_a, **_k):
        raise RuntimeError("can't start new thread")

    monkeypatch.setattr(engine_mod, "run_reconciliation", gate8_without_a_thread)
    result, job, dst = run()
    assert result.success is False
    landed = sqlite3.connect(str(dst)).execute("SELECT COUNT(*) FROM t").fetchone()[0]
    assert landed == 200
    _assert_platform_message(job["error"])
    assert "200 row(s)" in job["error"], job["error"]
    assert "destination t (sqlite)" in job["error"], job["error"]


def test_the_job_succeeds_again_once_threads_are_free(run, monkeypatch):
    """AC-5: nothing about the earlier failure sticks; no restart."""
    real_start = _no_new_threads(monkeypatch)
    failed, _job, _ = run()
    assert failed.success is False
    monkeypatch.setattr(threading.Thread, "start", real_start)
    ok, job, dst = run()
    assert ok.success, ok.error
    assert sqlite3.connect(str(dst)).execute("SELECT COUNT(*) FROM t").fetchone()[0] == 200


@pytest.mark.parametrize(
    "exc, resource",
    [
        (RuntimeError("can't start new thread"), "worker threads"),
        (MemoryError(), "memory"),
        (OSError(errno.EMFILE, "Too many open files"), "open files"),
    ],
)
def test_platform_resource_errors_classify_as_datawraps(exc, resource):
    from services.error_handling import humanize_transfer_failure
    from services.error_taxonomy import classify

    found = classify(exc)
    assert found.code == "platform.resource_exhausted"
    assert resource in found.message and "Datawrap platform failure" in found.message
    assert found.retriable is True
    human = humanize_transfer_failure(exc, side="source")
    assert human["code"] == "platform.resource_exhausted"
    assert "The database said" not in human["message"]


def test_a_databases_own_resource_errors_stay_the_databases():
    """MySQL "Out of resources" / "Too many connections" are the server's."""
    from services.error_taxonomy import classify

    for text in (
        "(1040, 'Too many connections')",
        "(23, 'Out of resources when opening file (Errcode: 24 - Too many open files)')",
    ):
        assert classify(text).code != "platform.resource_exhausted", text


def test_an_interrupted_job_that_cannot_be_resubmitted_for_want_of_a_thread_waits():
    """Round 82: "Interrupted ... resubmitting it failed (can't start new
    thread)" failed the job for good and told the user to start it again. A
    platform capacity failure keeps it queued, says it is Datawrap's, does not
    spend an automatic resume, and the next sweep resubmits it (AC-5)."""
    from datetime import datetime, timedelta, timezone

    from services.mongodb_service import MemoryMongoDBService
    from services.orphan_jobs import settle_orphan

    store = MemoryMongoDBService()
    stale = (datetime.now(timezone.utc) - timedelta(minutes=30)).isoformat()
    store.create_transfer_job({
        "_id": "j447", "status": "running", "phase": "load", "records_processed": 40,
        "updated_at": stale,
        "transfer_request": {
            "source": {"kind": "database", "format": "postgresql", "table": "orders"},
            "destination": {"kind": "database", "format": "mysql", "table": "orders"},
            "sync_mode": "full_refresh_append",
        },
    })

    def no_thread(*_a):
        raise RuntimeError("can't start new thread")

    out = settle_orphan(store, store.get_job("j447"), max_reclaims=2, resubmit=no_thread)
    job = store.get_job("j447")
    assert job["status"] == "pending", job
    assert int(job.get("orphan_reclaims") or 0) == 0
    text = str(job.get("message") or "")
    assert "Datawrap platform failure" in text and "Reference:" in text, text
    assert "can't start new thread" not in text and "Start the transfer again" not in text
    assert out.action == "deferred"

    resubmitted: list[str] = []
    out = settle_orphan(store, store.get_job("j447"), max_reclaims=2,
                        resubmit=lambda jid, _req, _resume: resubmitted.append(jid))
    assert out.action == "resumed" and resubmitted == ["j447"]
