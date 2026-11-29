"""D407: while the destination is taking the first batch, the job says so.

QA (PG 40k -> SQL Server, upsert, retry after a cancel): the retry sat at 0
rows for minutes reading "Reading from the source ... waiting for it to
answer" while the only source session was idle in transaction after closing
its scan cursor. The source had answered: the first page was read and the
engine was writing it to the destination. The first-page message stayed on
the job until a batch committed, so a slow destination read as a silent
source and the operator was sent to the wrong system.

End to end through ``UniversalTransferEngine().execute_tracked`` on local
PostgreSQL -> MySQL upsert: another session holds a gap lock on the empty
destination, so the first batch waits. Once the writer is provably in that
lock wait (polled, never assumed), the source session is idle in transaction
(it is waiting on us) and the job names the destination wait, not the source.
Then the lock is released and every row lands.
"""

from __future__ import annotations

import threading
import uuid

import pytest

from tests.test_d302_cancel_releases_pg_source_txn_e2e import (
    _dest_count,
    _endpoint,
    _engine,
    _setup,
    _source_lock_holders,
    _teardown,
    _wait_writer_blocked,
)


def test_a_destination_slow_to_take_the_first_batch_is_named_not_the_source(monkeypatch):
    import pymysql

    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import TransferRequest

    rows = 3000
    store = _engine(monkeypatch)
    p, c, pg, my, src_t, dst_t = _setup(rows)
    with my.cursor() as cur:
        cur.execute(f"CREATE TABLE `{dst_t}` (id INT PRIMARY KEY, a VARCHAR(40), n INT)")
    blocker = pymysql.connect(
        host=c["host"], port=int(c["port"]), user=c["username"],
        password=c["password"], database=c["database"], autocommit=False,
    )
    with blocker.cursor() as cur:
        # A gap lock over the empty table: every insert waits behind it.
        cur.execute(f"SELECT * FROM `{dst_t}` FOR UPDATE")  # nosec B608
    locked = True
    request = TransferRequest(
        source=_endpoint("postgresql", p, src_t),
        destination=_endpoint("mysql", c, dst_t),
        sync_mode="upsert",
        validation_mode="balanced",
        source_filter={"column": "id", "op": "gt", "value": 0},
        skip_preflight=True,
    )
    job_id = uuid.uuid4().hex[:24]
    store.update_job_status(job_id, "pending", transfer_request={})
    result: dict = {}
    worker = threading.Thread(
        target=lambda: result.setdefault(
            "r", UniversalTransferEngine().execute_tracked(request, job_id)
        )
    )
    try:
        worker.start()
        _wait_writer_blocked(my, dst_t, blocker.thread_id(), worker, 60.0)
        job = store.get_job(job_id) or {}
        message = str(job.get("message") or "")
        # The source is not what the run waits on: its session is idle in
        # transaction, holding the snapshot while the destination stalls.
        states = {state for _pid, state, _q in _source_lock_holders(pg, src_t)}
        assert states == {"idle in transaction"}, states
        assert int(job.get("records_processed") or 0) == 0, job.get("records_processed")
        assert not message.startswith("Reading from the source"), message
        assert "waiting for it to answer" not in message, message
        assert "destination (MySQL" in message, message
        assert "127.0.0.1" not in message and str(c["port"]) not in message, message
        blocker.rollback()
        locked = False
        worker.join(180)
        assert not worker.is_alive(), "the run did not finish after the lock was released"
        r = result.get("r")
        assert r is not None and r.success, (r, store.get_job(job_id))
        assert _dest_count(my, dst_t) == rows
    finally:
        if locked:
            blocker.rollback()
        blocker.close()
        worker.join(120)
        _teardown(pg, my, src_t, dst_t)


def test_the_destination_wait_is_not_named_once_a_batch_committed(monkeypatch):
    """``then`` replaces only a wait that ended with nothing committed."""
    import services.cancel_check as cc

    writes: list[str] = []

    class _Store:
        def get_job(self, _job_id):
            return {"status": "running"}

        def update_job_status(self, _job_id, _status, **kwargs):
            writes.append(str(kwargs.get("message") or ""))
            return True

        def update_job_fields(self, *_a, **_k):
            return True

    meter = cc.ProgressMeter(_Store(), "d407unit")
    cc.set_progress_meter(meter)
    try:
        with cc.blocking_step("Reading from the source (x)", then="writing to the destination (y)"):
            pass
        assert writes[-1] == "writing to the destination (y)", writes
        writes.clear()
        with cc.blocking_step("Reading from the source (x)", then="writing to the destination (y)"):
            meter.add(5)
        assert writes == ["Reading from the source (x)"], writes
        writes.clear()
        with pytest.raises(RuntimeError):
            with cc.blocking_step("Reading from the source (x)", then="writing to the destination (y)"):
                raise RuntimeError("source failed")
        assert writes == ["Reading from the source (x)"], writes
    finally:
        cc.set_progress_meter(None)
