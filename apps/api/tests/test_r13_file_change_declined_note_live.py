"""Round 13 item 3 — a changed file that an inserting write does not re-read says so in plain words.

CSV -> database, ``incremental_append``, row path. Round 12 kept the stored
watermark when a file changed under an incremental write that inserts (a
grown file after a no-op re-upload re-appended every row). The run recorded
``file_change_reread_declined`` but said nothing: an edit or a removal below
the stored mark was silently not applied. The verdict now says the file
changed, that rows at or below the mark were not read again, and how to pick
up corrections.
"""

from __future__ import annotations

import uuid

import pytest

from tests import w2dat_live as live

pytestmark = pytest.mark.timeout(600)

H = "k,ts,x"
L = [H, "a,2026-11-01 10:01:00,1", "c,2026-11-01 10:02:00,2"]
THIRD = {
    "edit_below_the_mark": [H, "a,2026-11-01 10:01:00,10", "c,2026-11-01 10:02:00,2"],
    "truncated": [H, "a,2026-11-01 10:01:00,1"],
}


def _go(dst, lines, dest):
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import EndpointConfig, TransferRequest

    req = TransferRequest(
        source=EndpointConfig(kind="file", format="csv"), source_content="\n".join(lines).encode(),
        source_filename="decl13.csv", destination=live.ep_my(dst) if dest == "my" else live.ep_pg(dst),
        sync_mode="incremental_append", validation_mode="strict", skip_preflight=True,
        mappings=[{"source": c, "target": c, "approved": True, "confidence": 0.99} for c in ("k", "ts", "x")],
        stream_contracts=[{"name": "decl13", "primary_key": ["k"], "cursor_field": "ts",
                           "cursor_semantics": "modification_timestamp", "sync_mode": "incremental_append",
                           "selected": True}],
    )
    return UniversalTransferEngine().execute_tracked(req, "r13n" + uuid.uuid4().hex[:12])


def _rows(dst, dest):
    if dest == "my":
        return [(str(k), int(x)) for k, x in live.my(f"SELECT k, x FROM `{dst}` ORDER BY k")]
    return [(str(k), int(x)) for k, x in live.pg(f'SELECT k, x FROM public."{dst}" ORDER BY k')]


@pytest.mark.parametrize("case", sorted(THIRD))
@pytest.mark.parametrize("dest", ["pg", "my"])
def test_a_changed_file_after_a_no_op_names_what_was_not_read_again(tmp_path, monkeypatch, case, dest):
    from tests.r4_route_harness import isolate

    live.need_pg()
    if dest == "my":
        live.need_mysql()
    isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("DATAFLOW_CSV_LOCAL_COPY", "0")
    dst = f"r13n_{live.uid()}"
    try:
        assert _go(dst, L, dest).success
        r2 = _go(dst, L, dest)  # the no-op re-upload records the file's digest
        assert r2.success, r2.error
        r3 = _go(dst, THIRD[case], dest)
        assert r3.success, r3.error
        rec = r3.reconciliation or {}
        msg = str(rec.get("message"))
        assert rec.get("file_change_reread_declined") is True, msg
        assert "The file changed since it was last loaded" in msg, msg
        assert "rows at or below the stored watermark were not read again" in msg, msg
        assert "upsert or incremental_deduped (with a primary key)" in msg and "full_refresh_overwrite" in msg, msg
        assert _rows(dst, dest) == [("a", 1), ("c", 2)]  # nothing appended twice, nothing re-loaded
        r4 = _go(dst, THIRD[case], dest)  # the same file again: unchanged, nothing to say
        assert "The file changed since it was last loaded" not in str((r4.reconciliation or {}).get("message"))
    finally:
        (live.drop_my if dest == "my" else live.drop_pg)(dst)
