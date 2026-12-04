"""D441 — an S3 overwrite schedule recovers from its own interrupted run's backup.

QA: a scheduled S3 overwrite whose run was cut off left
``<key>.__df_bak/<key>`` next to the live object. Every later run refused
("backup ... is still present") and named a remedy that cannot help: "Grant
DROP/DELETE on the destination, or switch the sync mode to append". The
schedule never recovered without someone deleting objects by hand.

* AC-1: a backup this product set aside is settled by the next run: one whose
  run never committed becomes this run's backup (restored on failure, dropped
  on success); one whose run committed is dropped.
* AC-2: a leftover byte-identical to the live export (a run cut off before it
  wrote) is dropped and the overwrite proceeds.
* AC-3: a refusal names only the real remedy (no grant / append advice).
* AC-4: a backup that is not provably ours and differs from the live export
  still refuses, with both kept.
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


def _marker(client: Any, bucket: str, backup: str, state: str, by: str = "datawrap") -> None:
    client.put_object(Bucket=bucket, Key=backup + _MARKER,
                      Body=json.dumps({"created_by": by, "state": state}).encode())


# ------------------------------------------------------------- AC-1 / AC-2


def test_interrupted_run_is_recovered_by_the_next_scheduled_run(s3, fake_mongo, tmp_path):
    """Run 1 set the export aside, wrote part of its replacement and died."""
    cfg, client, bucket, stem, endpoint = s3
    key = f"{stem}/orders.json"
    client.put_object(Bucket=bucket, Key=key, Body=_S3_PRIOR)
    backup = retire_set_aside("s3", cfg, key)
    client.put_object(Bucket=bucket, Key=key, Body=b'[{"id": 1, "name": "half')  # cut off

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
    retire_set_aside("s3", cfg, key)
    client.put_object(Bucket=bucket, Key=key, Body=b"partial")

    result = _run(fake_mongo, tmp_path,
                  _aws_destination("s3", endpoint, database=bucket, table=key), valid=False)

    _assert_quarantine_failure(result)
    assert _body(client, bucket, key) == _S3_PRIOR, "the pre-run export was not restored"
    assert _s3_keys(client, bucket, stem) == [key]


def test_uncommitted_leftover_is_adopted_and_restore_puts_it_back(s3):
    cfg, client, bucket, stem, _ = s3
    key = f"{stem}/orders.json"
    backup = f"{key}.__df_bak/"
    client.put_object(Bucket=bucket, Key=backup + key, Body=b"[1]")
    _marker(client, bucket, backup, "set_aside")
    client.put_object(Bucket=bucket, Key=key, Body=b"[9 partial")

    assert retire_set_aside("s3", cfg, key) == backup
    assert _body(client, bucket, backup + key) == b"[1]", "the only pre-run copy was replaced"
    restore_set_aside("s3", cfg, key, backup)

    assert _s3_keys(client, bucket, stem) == [key]
    assert _body(client, bucket, key) == b"[1]"


def test_committed_leftover_is_dropped_and_a_fresh_backup_taken(s3):
    """A discard cut off after its run committed: the live export is the truth."""
    cfg, client, bucket, stem, _ = s3
    key = f"{stem}/orders.json"
    backup = f"{key}.__df_bak/"
    client.put_object(Bucket=bucket, Key=key, Body=b"[2]")
    client.put_object(Bucket=bucket, Key=backup + key, Body=b"[1]")
    _marker(client, bucket, backup, "committed")

    assert retire_set_aside("s3", cfg, key) == backup
    assert _body(client, bucket, backup + key) == b"[2]"
    discard_set_aside("s3", cfg, key, backup)

    assert _s3_keys(client, bucket, stem) == [key]
    assert _body(client, bucket, key) == b"[2]"


def test_identical_leftover_backup_is_removed_and_the_overwrite_runs(s3, fake_mongo, tmp_path):
    """AC-2: the leftover (no marker) equals the live export byte for byte."""
    _, client, bucket, stem, endpoint = s3
    key = f"{stem}/orders.json"
    client.put_object(Bucket=bucket, Key=key, Body=_S3_PRIOR)
    client.put_object(Bucket=bucket, Key=f"{key}.__df_bak/{key}", Body=_S3_PRIOR)

    result = _run(fake_mongo, tmp_path,
                  _aws_destination("s3", endpoint, database=bucket, table=key), valid=True)

    assert result.success is True, result.error
    assert b"new 5" in _body(client, bucket, key)
    assert _s3_keys(client, bucket, stem) == [key]


# ------------------------------------------------------------- AC-3 / AC-4

_WRONG_REMEDY = ("grant drop", "switch the sync mode to append")


@pytest.mark.parametrize("marker_by", [None, "someone-else"], ids=["no-marker", "foreign-marker"])
def test_foreign_differing_backup_refuses_naming_only_the_real_remedy(
    s3, fake_mongo, tmp_path, marker_by
):
    _, client, bucket, stem, endpoint = s3
    key = f"{stem}/orders.json"
    backup = f"{key}.__df_bak/"
    client.put_object(Bucket=bucket, Key=key, Body=_S3_PRIOR)
    client.put_object(Bucket=bucket, Key=backup + key, Body=b"[1]")
    if marker_by:
        _marker(client, bucket, backup, "set_aside", by=marker_by)
    before = _s3_keys(client, bucket, stem)

    result = _run(fake_mongo, tmp_path,
                  _aws_destination("s3", endpoint, database=bucket, table=key), valid=True)

    assert result.success is False
    error = str(result.error or "")
    assert "still present" in error, error
    assert not any(w in error.lower() for w in _WRONG_REMEDY), error
    assert _s3_keys(client, bucket, stem) == before
    assert _body(client, bucket, key) == _S3_PRIOR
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
