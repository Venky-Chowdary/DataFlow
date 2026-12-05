"""Round 14 item 4 — every verified CSV load records its digest, so a corrected file is seen.

The digest of a loaded file was recorded only by a row-path no-op run: the
COPY result and each written row batch replaced the run's summary, and the
digest went with it. A corrected file (same name, one value fixed at the same
cursor value) was then not seen as changed: ``incremental_deduped`` stayed
bounded by the watermark and dropped the correction, green — on COPY always,
on the row path unless a no-op run had happened to record the digest. The
note and the docs told users to use ``incremental_deduped`` for corrections.

Every verified load now records the digest on both paths. A changed file is
re-read by the keyed modes (``upsert``, ``incremental_deduped``) and reloaded
by ``full_refresh_overwrite``; an inserting incremental write says it was not
re-read (the note names exactly those modes), on COPY too.
"""

from __future__ import annotations

import uuid

import pytest

from tests import w2dat_live as live

pytestmark = pytest.mark.timeout(900)

H = "k,ts,x"
L = [H, "a,2026-11-01 10:01:00,1", "c,2026-11-01 10:02:00,2"]
FIXED = [H, "a,2026-11-01 10:01:00,10", "c,2026-11-01 10:02:00,2"]  # a corrected at its own cursor value
NOTE = "The file changed since it was last loaded"


def _go(dst, lines, mode):
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import EndpointConfig, TransferRequest

    req = TransferRequest(
        source=EndpointConfig(kind="file", format="csv"), source_content="\n".join(lines).encode(),
        source_filename="fix14.csv", destination=live.ep_pg(dst), sync_mode=mode, validation_mode="strict",
        skip_preflight=True,
        mappings=[{"source": c, "target": c, "approved": True, "confidence": 0.99} for c in ("k", "ts", "x")],
        stream_contracts=[{"name": "fix14", "primary_key": ["k"], "cursor_field": "ts",
                           "cursor_semantics": "modification_timestamp", "sync_mode": mode, "selected": True}],
    )
    return UniversalTransferEngine().execute_tracked(req, "r14f" + uuid.uuid4().hex[:12])


def _rows(dst):
    return sorted((str(k), int(x)) for k, x in live.pg(f'SELECT k, x FROM public."{dst}"'))


@pytest.fixture()
def dst(tmp_path, monkeypatch):
    from tests.r4_route_harness import isolate

    live.need_pg()
    isolate(tmp_path, monkeypatch)
    name = f"r14f_{live.uid()}"
    yield name
    live.drop_pg(name)


def _copy_path_used(result) -> bool:
    return (result.destination_summary or {}).get("copy_fast_path") == "used"


@pytest.mark.parametrize("noop", [False, True], ids=["no_prior_noop", "after_a_noop"])
@pytest.mark.parametrize("fast", ["0", "1"], ids=["rows", "copy"])
@pytest.mark.parametrize("mode", ["incremental_deduped", "upsert", "full_refresh_overwrite"])
def test_a_corrected_file_is_picked_up_by_the_modes_the_note_names(dst, monkeypatch, mode, fast, noop):
    monkeypatch.setenv("DATAFLOW_CSV_LOCAL_COPY", fast)
    r1 = _go(dst, L, mode)
    assert r1.success, r1.error
    if mode != "upsert":  # the COPY fast path takes no upsert: that load is the row path either way
        assert (fast == "1") == _copy_path_used(r1), (r1.destination_summary or {}).get("copy_fast_path")
    if noop:
        assert _go(dst, L, mode).success
    r3 = _go(dst, FIXED, mode)
    assert r3.success, r3.error
    assert _rows(dst) == [("a", 10), ("c", 2)], (r3.destination_summary or {}).get("file_change_reread")
    assert NOTE not in str((r3.reconciliation or {}).get("message"))


@pytest.mark.parametrize("fast", ["0", "1"], ids=["rows", "copy"])
@pytest.mark.parametrize("grown", [False, True], ids=["edit_only", "edit_and_a_new_row"])
def test_an_inserting_write_says_a_changed_file_was_not_read_again(dst, monkeypatch, fast, grown):
    monkeypatch.setenv("DATAFLOW_CSV_LOCAL_COPY", fast)
    r1 = _go(dst, L, "incremental_append")
    assert r1.success and (fast == "1") == _copy_path_used(r1), r1.error
    third = FIXED + (["n,2026-11-01 10:03:00,4"] if grown else [])
    r2 = _go(dst, third, "incremental_append")  # no no-op run in between
    assert r2.success, r2.error
    rec = r2.reconciliation or {}
    msg = str(rec.get("message"))
    assert rec.get("file_change_reread_declined") is True, msg
    assert NOTE in msg and "upsert or incremental_deduped (with a primary key)" in msg, msg
    assert "full_refresh_overwrite, which reloads it" in msg, msg
    assert _rows(dst) == [("a", 1), ("c", 2)] + ([("n", 4)] if grown else [])  # inserted once, never re-appended
