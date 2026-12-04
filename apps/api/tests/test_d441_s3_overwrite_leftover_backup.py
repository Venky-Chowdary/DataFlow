"""D441 — an S3 overwrite schedule recovers from its own interrupted run's backup.

QA: a scheduled S3 overwrite whose run was cut off left
``<key>.__df_bak/<key>`` next to the live object. Every later run refused
("backup ... is still present") and named a remedy that cannot help: "Grant
DROP/DELETE on the destination, or switch the sync mode to append".

The backup prefix carries a leased marker naming its owning job; the job
store's verdict on that job settles a leftover (connectors.overwrite_set_aside_s3).

* AC-1: a backup whose run failed is this run's backup (restored if this run
  fails); one whose run completed or committed is dropped.
* AC-2: a leftover byte-identical to the live export is dropped.
* AC-3: a refusal names only the real remedy.
* AC-4: a backup that is not provably ours, or whose owner is still running
  or unknown, refuses with everything kept.

Review round (fix of 83a748ce2): a committed run whose drop failed is never
rolled back; two concurrent overwrites of one key never lose the export; an
object Datawrap did not record is never deleted.
"""

from __future__ import annotations

import json
import uuid
from typing import Any

import pytest

from connectors.overwrite_set_aside import (
    discard_set_aside,
    restore_set_aside,
    retire_set_aside,
)
from connectors.table_manager import TableDropError
from tests.test_overwrite_all_quarantined_keeps_set_aside_destination import (  # noqa: F401
    _S3_PRIOR,
    _assert_quarantine_failure,
    _aws_client,
    _aws_destination,
    _run,
    _s3_keys,
    fake_mongo,
)

_MARKER = "__df_set_aside.json"
_WRONG_REMEDY = ("grant drop", "switch the sync mode to append")


@pytest.fixture()
def s3(local_object_store):
    if not local_object_store:
        pytest.fail("moto is required for the S3 set-aside tests")
    from tests.conftest import LOCAL_OBJECT_STORE_BUCKET as bucket

    cfg = {
        "database": bucket, "connection_string": local_object_store,
        "username": "test", "password": "test", "schema": "",
    }
    stem = f"d441/{uuid.uuid4().hex[:8]}"
    return cfg, _aws_client("s3", local_object_store), bucket, stem, local_object_store


def _body(client: Any, bucket: str, key: str) -> bytes:
    return client.get_object(Bucket=bucket, Key=key)["Body"].read()


def _marker(client: Any, bucket: str, backup: str, state: str, *, job_id: str,
            objects: list[str], by: str = "datawrap") -> None:
    doc = {"created_by": by, "job_id": job_id, "token": uuid.uuid4().hex,
           "state": state, "objects": objects}
    client.put_object(Bucket=bucket, Key=backup + _MARKER, Body=json.dumps(doc).encode())


def _statuses(**jobs: str):
    return lambda job_id: jobs.get(job_id, "")


def _leftover(client, bucket, key, *, live: bytes, backup_body: bytes, state: str, owner: str) -> str:
    backup = f"{key}.__df_bak/"
    client.put_object(Bucket=bucket, Key=key, Body=live)
    client.put_object(Bucket=bucket, Key=backup + key, Body=backup_body)
    _marker(client, bucket, backup, state, job_id=owner, objects=[key])
    return backup


# ------------------------------------------------------------ AC-1 / AC-2


def test_interrupted_run_is_recovered_by_the_next_scheduled_run(s3, fake_mongo, tmp_path):
    """Run 1 set the export aside, wrote part of its replacement and died (marked failed)."""
    cfg, client, bucket, stem, endpoint = s3
    key = f"{stem}/orders.json"
    client.put_object(Bucket=bucket, Key=key, Body=_S3_PRIOR)
    backup = retire_set_aside("s3", cfg, key, job_id="run1")
    client.put_object(Bucket=bucket, Key=key, Body=b'[{"id": 1, "name": "half')  # cut off
    fake_mongo.update_job_status("run1", "failed")

    result = _run(fake_mongo, tmp_path,
                  _aws_destination("s3", endpoint, database=bucket, table=key), valid=True)

    assert result.success is True, result.error
    assert b"new 5" in _body(client, bucket, key)
    assert _s3_keys(client, bucket, stem) == [key], "the leftover backup was not settled"
    assert backup == f"{key}.__df_bak/"


def test_interrupted_runs_backup_is_put_back_when_the_next_run_fails(s3, fake_mongo, tmp_path):
    cfg, client, bucket, stem, endpoint = s3
    key = f"{stem}/orders.json"
    client.put_object(Bucket=bucket, Key=key, Body=_S3_PRIOR)
    retire_set_aside("s3", cfg, key, job_id="run1")
    client.put_object(Bucket=bucket, Key=key, Body=b"partial")
    fake_mongo.update_job_status("run1", "cancelled")

    result = _run(fake_mongo, tmp_path,
                  _aws_destination("s3", endpoint, database=bucket, table=key), valid=False)

    _assert_quarantine_failure(result)
    assert _body(client, bucket, key) == _S3_PRIOR, "the pre-run export was not restored"
    assert _s3_keys(client, bucket, stem) == [key]


def test_failed_owners_backup_is_adopted_and_restore_puts_it_back(s3):
    cfg, client, bucket, stem, _ = s3
    key = f"{stem}/orders.json"
    backup = _leftover(client, bucket, key, live=b"[9 partial", backup_body=b"[1]",
                       state="set_aside", owner="j-failed")

    assert retire_set_aside("s3", cfg, key, job_id="j2", job_status=_statuses(**{"j-failed": "failed"})) == backup
    assert _body(client, bucket, backup + key) == b"[1]", "the only pre-run copy was replaced"
    restore_set_aside("s3", cfg, key, backup)

    assert _s3_keys(client, bucket, stem) == [key]
    assert _body(client, bucket, key) == b"[1]"


@pytest.mark.parametrize("state,owner_status", [
    ("committed", ""), ("restored", ""), ("set_aside", "completed"),
    ("set_aside", "completed_with_warnings"), ("setting_aside", "failed"),
])
def test_leftover_whose_live_export_is_the_truth_is_dropped(s3, state, owner_status):
    cfg, client, bucket, stem, _ = s3
    key = f"{stem}/orders.json"
    backup = _leftover(client, bucket, key, live=b"[2]", backup_body=b"[1]", state=state, owner="j1")

    assert retire_set_aside("s3", cfg, key, job_id="j2", job_status=_statuses(j1=owner_status)) == backup
    assert _body(client, bucket, backup + key) == b"[2]", "the fresh backup is not the live export"
    discard_set_aside("s3", cfg, key, backup)

    assert _s3_keys(client, bucket, stem) == [key]
    assert _body(client, bucket, key) == b"[2]"


def test_identical_unmarked_leftover_is_removed_and_the_overwrite_runs(s3, fake_mongo, tmp_path):
    """AC-2: a leftover from before this release (no marker) equals the live export byte for byte."""
    _, client, bucket, stem, endpoint = s3
    key = f"{stem}/orders.json"
    client.put_object(Bucket=bucket, Key=key, Body=_S3_PRIOR)
    client.put_object(Bucket=bucket, Key=f"{key}.__df_bak/{key}", Body=_S3_PRIOR)

    result = _run(fake_mongo, tmp_path,
                  _aws_destination("s3", endpoint, database=bucket, table=key), valid=True)

    assert result.success is True, result.error
    assert b"new 5" in _body(client, bucket, key)
    assert _s3_keys(client, bucket, stem) == [key]


# ------------------------------------------------ H1: commit before success


def test_committed_run_whose_discard_failed_is_not_rolled_back_by_next_failing_run(
    s3, fake_mongo, tmp_path, monkeypatch
):
    """Run 1 commits gen2 but its backup drop hits a network blip; run 2 then fails."""
    _, client, bucket, stem, endpoint = s3
    key = f"{stem}/orders.json"
    client.put_object(Bucket=bucket, Key=key, Body=_S3_PRIOR)
    dest = lambda: _aws_destination("s3", endpoint, database=bucket, table=key)  # noqa: E731

    import connectors.overwrite_set_aside as osa

    real = osa._S3.discard

    def blip(self, *a, **k):
        raise ConnectionError("endpoint unreachable")

    monkeypatch.setattr(osa._S3, "discard", blip)
    first = _run(fake_mongo, tmp_path, dest(), valid=True)
    assert first.success is True, first.error
    assert [j.get("status") for j in fake_mongo.jobs.values()] == ["completed_with_warnings"], (
        "a run whose commit record was not written reported plain success")
    gen2 = _body(client, bucket, key)
    assert b"new 5" in gen2
    monkeypatch.setattr(osa._S3, "discard", real)

    second = _run(fake_mongo, tmp_path, dest(), valid=False)
    assert second.success is False
    live = _body(client, bucket, key)
    assert live == gen2, ("the last successful export was rolled back", live[:60], second.error)


def test_discard_writes_committed_before_it_deletes(s3, monkeypatch):
    """A drop cut off after the commit leaves a backup the next run drops."""
    cfg, client, bucket, stem, _ = s3
    key = f"{stem}/orders.json"
    client.put_object(Bucket=bucket, Key=key, Body=b"[1]")
    backup = retire_set_aside("s3", cfg, key, job_id="j1")
    client.put_object(Bucket=bucket, Key=key, Body=b"[2]")
    from connectors.overwrite_set_aside_s3 import S3SetAside

    real_client = S3SetAside._client

    class _Flaky:
        def __init__(self, inner):
            self._inner = inner

        def __getattr__(self, name):
            return getattr(self._inner, name)

        def delete_object(self, **kw):
            raise ConnectionError("blip")

    monkeypatch.setattr(S3SetAside, "_client", staticmethod(lambda c: _Flaky(real_client(c))))
    with pytest.raises(TableDropError):
        discard_set_aside("s3", cfg, key, backup)
    monkeypatch.setattr(S3SetAside, "_client", staticmethod(real_client))
    assert json.loads(_body(client, bucket, backup + _MARKER))["state"] == "committed"

    # j1 still reads "running" to the next run: committed alone says the live export stands.
    assert retire_set_aside("s3", cfg, key, job_id="j2", job_status=_statuses(j1="running")) == backup
    assert _body(client, bucket, backup + key) == b"[2]"


# --------------------------------------------- H2/H3: concurrent overwrites


def test_concurrent_overwrites_mirror_case_never_lose_the_export(s3):
    """A sets aside; B starts before A writes; A fails; B fails."""
    cfg, client, bucket, stem, _ = s3
    key = f"{stem}/orders.json"
    client.put_object(Bucket=bucket, Key=key, Body=b"ORIGINAL")
    running = _statuses(A="running")
    a = retire_set_aside("s3", cfg, key, job_id="A", job_status=running)
    try:
        b = retire_set_aside("s3", cfg, key, job_id="B", job_status=running)
    except TableDropError as refused:
        assert "job A" in str(refused) and "still running" in str(refused), str(refused)
        b = None
    client.put_object(Bucket=bucket, Key=key, Body=b"A-partial")
    restore_set_aside("s3", cfg, key, a)  # A fails
    if b is not None:
        client.put_object(Bucket=bucket, Key=key, Body=b"B-partial")
        try:
            restore_set_aside("s3", cfg, key, b)  # B fails
        except TableDropError:
            pass
    assert _body(client, bucket, key) == b"ORIGINAL", _body(client, bucket, key)


def test_concurrent_overwrites_adopt_case_never_lose_the_committed_export(s3):
    """A sets aside and writes; B tries to adopt A's backup; A commits; B fails."""
    cfg, client, bucket, stem, _ = s3
    key = f"{stem}/orders.json"
    client.put_object(Bucket=bucket, Key=key, Body=b"ORIGINAL")
    a = retire_set_aside("s3", cfg, key, job_id="A")
    client.put_object(Bucket=bucket, Key=key, Body=b"A-half")
    try:
        b = retire_set_aside("s3", cfg, key, job_id="B", job_status=_statuses(A="running"))
    except TableDropError:
        b = None
    client.put_object(Bucket=bucket, Key=key, Body=b"A-COMMITTED")
    discard_set_aside("s3", cfg, key, a)  # A succeeded
    if b is not None:
        client.put_object(Bucket=bucket, Key=key, Body=b"B-partial")
        try:
            restore_set_aside("s3", cfg, key, b)  # B fails
        except TableDropError:
            pass
    assert _body(client, bucket, key) in {b"A-COMMITTED", b"ORIGINAL"}, _body(client, bucket, key)


def test_two_runs_cannot_both_take_over_one_leftover(s3):
    """The marker is replaced on its ETag: the second take-over of the same leftover refuses."""
    cfg, client, bucket, stem, _ = s3
    key = f"{stem}/orders.json"
    backup = _leftover(client, bucket, key, live=b"[2]", backup_body=b"[1]", state="committed", owner="j1")
    from connectors.overwrite_set_aside_s3 import S3SetAside

    handler = S3SetAside()
    stale_doc, stale_etag = handler._read_marker(client, bucket, backup)
    assert retire_set_aside("s3", cfg, key, job_id="B") == backup  # B took it over
    with pytest.raises(TableDropError, match="another overwrite"):
        handler._write_marker(client, bucket, key, backup, {**stale_doc, "job_id": "C"}, etag=stale_etag)
    assert json.loads(_body(client, bucket, backup + _MARKER))["job_id"] == "B"


# ------------------------------------------------------------ AC-3 / AC-4


@pytest.mark.parametrize("marker", [None, "someone-else", "garbage", "no-objects", "unknown-owner"])
def test_backup_not_provably_settled_refuses_naming_only_the_real_remedy(
    s3, fake_mongo, tmp_path, marker
):
    _, client, bucket, stem, endpoint = s3
    key = f"{stem}/orders.json"
    backup = f"{key}.__df_bak/"
    client.put_object(Bucket=bucket, Key=key, Body=_S3_PRIOR)
    client.put_object(Bucket=bucket, Key=backup + key, Body=b"[1]")
    if marker == "someone-else":
        _marker(client, bucket, backup, "set_aside", job_id="x", objects=[key], by="someone-else")
    elif marker == "garbage":
        client.put_object(Bucket=bucket, Key=backup + _MARKER, Body=b"\xff\xfenot json")
    elif marker == "no-objects":
        client.put_object(Bucket=bucket, Key=backup + _MARKER,
                          Body=json.dumps({"created_by": "datawrap", "state": "committed"}).encode())
    elif marker == "unknown-owner":
        _marker(client, bucket, backup, "set_aside", job_id="never-seen", objects=[key])
    before = {k: _body(client, bucket, k) for k in _s3_keys(client, bucket, stem)}

    result = _run(fake_mongo, tmp_path,
                  _aws_destination("s3", endpoint, database=bucket, table=key), valid=True)

    assert result.success is False
    error = str(result.error or "")
    assert backup in error, error
    assert not any(w in error.lower() for w in _WRONG_REMEDY), error
    assert {k: _body(client, bucket, k) for k in _s3_keys(client, bucket, stem)} == before
    if marker == "unknown-owner":
        # Delta review LOW-3: no "wait for that job" for a job that does not exist.
        assert "never-seen" in error and "no record" in error, error
        assert f"delete the {backup} prefix" in error and "wait for" not in error.lower(), error


def test_backup_owned_by_a_running_job_refuses_naming_it(s3):
    cfg, client, bucket, stem, _ = s3
    key = f"{stem}/orders.json"
    _leftover(client, bucket, key, live=b"[2]", backup_body=b"[1]", state="set_aside", owner="job-7")
    with pytest.raises(TableDropError) as refused:
        retire_set_aside("s3", cfg, key, job_id="job-8", job_status=_statuses(**{"job-7": "running"}))
    assert "job-7" in str(refused.value) and "still running" in str(refused.value)
    assert getattr(refused.value, "remedy", None) == ""


def test_backup_with_extra_foreign_object_keeps_it(s3):
    """Only objects the marker records are dropped, copied back or deleted."""
    cfg, client, bucket, stem, _ = s3
    key = f"{stem}/orders.json"
    backup = _leftover(client, bucket, key, live=b"[2]", backup_body=b"[1]", state="committed", owner="j1")
    client.put_object(Bucket=bucket, Key=backup + "manual-copy.json", Body=b"[0] hand-made")

    retire_set_aside("s3", cfg, key, job_id="j2")
    assert backup + "manual-copy.json" in _s3_keys(client, bucket, stem)
    restore_set_aside("s3", cfg, key, backup)

    keys = _s3_keys(client, bucket, stem)
    assert backup + "manual-copy.json" in keys, "an object Datawrap did not create was deleted"
    assert "manual-copy.json" not in keys and _body(client, bucket, key) == b"[2]"


def test_backup_with_extra_foreign_object_and_legacy_committed_marker(s3):
    """Reviewer's case: a marker without an object list is not ours; nothing is deleted."""
    cfg, client, bucket, stem, _ = s3
    key = f"{stem}/orders.json"
    backup = f"{key}.__df_bak/"
    client.put_object(Bucket=bucket, Key=key, Body=b"[2]")
    client.put_object(Bucket=bucket, Key=backup + key, Body=b"[1]")
    client.put_object(Bucket=bucket, Key=backup + "manual-copy.json", Body=b"[0] hand-made")
    client.put_object(Bucket=bucket, Key=backup + _MARKER,
                      Body=json.dumps({"created_by": "datawrap", "state": "committed"}).encode())
    try:
        retire_set_aside("s3", cfg, key)
    except TableDropError:
        pass
    keys = _s3_keys(client, bucket, stem)
    assert backup + "manual-copy.json" in keys, "an object Datawrap did not create was deleted"
    assert _body(client, bucket, backup + key) == b"[1]"


def test_module_refusal_carries_no_generic_remedy(s3):
    cfg, client, bucket, stem, _ = s3
    key = f"{stem}/orders.json"
    client.put_object(Bucket=bucket, Key=key, Body=b"[2]")
    client.put_object(Bucket=bucket, Key=f"{key}.__df_bak/{key}", Body=b"[1]")

    with pytest.raises(TableDropError) as refused:
        retire_set_aside("s3", cfg, key)
    assert getattr(refused.value, "remedy", None) == ""

    from services.error_handling import FullRefreshDropFailed

    assert "Grant DROP/DELETE" in str(FullRefreshDropFailed("t", "r"))  # other causes unchanged
    assert "Grant DROP/DELETE" not in str(FullRefreshDropFailed("t", "r", refused.value.remedy))


# ------------------------------------------------- delta review (a462fc883)


class _IgnoresConditions:
    """An S3-compatible client that silently ignores If-Match / If-None-Match."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner

    def put_object(self, **kw: Any) -> Any:
        kw.pop("IfMatch", None)
        kw.pop("IfNoneMatch", None)
        return self._inner.put_object(**kw)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


class _Claims:
    """The job store's claim, as MongoDB answers it (one holder while unfinished)."""

    def __init__(self, statuses: dict[str, str]) -> None:
        self.statuses, self.held = statuses, {}

    def claim_job_idempotency(self, *, key: str, job_id: str, ttl_seconds: int = 0):
        holder = self.held.get(key)
        if holder and holder != job_id and self.statuses.get(holder) == "running":
            return False, holder, "running"
        self.held[key] = job_id
        return True, "", ""


def test_conditional_write_probe_tells_an_enforcing_store_from_one_that_ignores(s3, monkeypatch):
    from connectors.overwrite_set_aside_s3 import S3SetAside

    cfg, client, bucket, stem, _ = s3
    handler = S3SetAside()
    assert handler._conditional(client, cfg, bucket, f"{stem}/a.json") is True
    assert handler._conditional(_IgnoresConditions(client), cfg, bucket, f"{stem}/a.json") is False
    assert not [k for k in _s3_keys(client, bucket, stem) if ".probe-" in k], "probe objects left behind"


def test_store_that_ignores_conditions_takes_turns_through_the_job_store(s3, monkeypatch):
    """Delta review MED-2: B lists an empty prefix before A's marker lands; the job-store claim refuses B."""
    from connectors.overwrite_set_aside_s3 import S3SetAside

    cfg, client, bucket, stem, _ = s3
    key = f"{stem}/orders.json"
    client.put_object(Bucket=bucket, Key=key, Body=b"ORIGINAL")
    real_client, real_read = S3SetAside._client, S3SetAside._read_marker
    monkeypatch.setattr(S3SetAside, "_client", staticmethod(lambda c: _IgnoresConditions(real_client(c))))
    claims = _Claims({"A": "running", "B": "running"})
    status = _statuses(A="running", B="running")
    a = retire_set_aside("s3", cfg, key, job_id="A", job_status=status, job_claims=claims)
    # B saw neither A's objects nor A's marker (the same instant): only the claim stands between them.
    monkeypatch.setattr(S3SetAside, "_list", staticmethod(lambda *_a: []))
    monkeypatch.setattr(S3SetAside, "_read_marker", lambda self, *_a: (None, ""))
    with pytest.raises(TableDropError) as refused:
        retire_set_aside("s3", cfg, key, job_id="B", job_status=status, job_claims=claims)
    assert "job A" in str(refused.value) and "take turns" in str(refused.value)
    monkeypatch.setattr(S3SetAside, "_read_marker", real_read)
    client.put_object(Bucket=bucket, Key=key, Body=b"A-COMMITTED")
    discard_set_aside("s3", cfg, key, a)
    assert _body(client, bucket, key) == b"A-COMMITTED"


def test_restore_refuses_a_marker_that_lists_an_object_outside_the_export(s3):
    """Delta review LOW-4: a tampered marker never copies over an unrelated object."""
    cfg, client, bucket, stem, _ = s3
    key = f"{stem}/orders.json"
    other = f"{stem}/payroll.json"
    client.put_object(Bucket=bucket, Key=key, Body=b"[1]")
    client.put_object(Bucket=bucket, Key=other, Body=b"KEEP")
    backup = retire_set_aside("s3", cfg, key, job_id="j1")
    client.put_object(Bucket=bucket, Key=backup + other, Body=b"EVIL")
    _marker(client, bucket, backup, "set_aside", job_id="j1", objects=[key, other])
    client.put_object(Bucket=bucket, Key=key, Body=b"[2] partial")

    with pytest.raises(TableDropError) as refused:
        restore_set_aside("s3", cfg, key, backup)
    assert other in str(refused.value)
    assert _body(client, bucket, other) == b"KEEP"
    with pytest.raises(TableDropError):
        discard_set_aside("s3", cfg, key, backup)
    assert _body(client, bucket, backup + other) == b"EVIL", "nothing is deleted on a tampered marker"
