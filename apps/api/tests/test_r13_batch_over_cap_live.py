"""Round 13 item 2 — a file export above the 10k tie cap keeps running.

PostgreSQL -> file export, ``incremental_append``, 10,001 rows at one cursor
value: the watermark keeps their count and digest instead of the keys. Round
12 refused the next run once a row joined that value, and every run after it
refused too, even once rows at a higher cursor value arrived: the stream was
stuck for good. A changed population above the cap is now delivered again
(at least once, named on the run), and the mark moves on as usual.
"""

from __future__ import annotations

import uuid

import pytest

from tests import w2dat_live as live

pytestmark = pytest.mark.timeout(1200)

V, V2 = "2026-11-01 10:02:00", "2026-11-01 10:03:00"


def _go(src, out):
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import EndpointConfig, TransferRequest

    req = TransferRequest(
        source=live.ep_pg(src), destination=EndpointConfig(kind="file_export", format="csv", output_path=out),
        sync_mode="incremental_append", validation_mode="strict", skip_preflight=True,
        mappings=[{"source": c, "target": c, "approved": True, "confidence": 0.99} for c in ("k", "ts", "x")],
        stream_contracts=[{"name": src, "primary_key": ["k"], "cursor_field": "ts",
                           "cursor_semantics": "modification_timestamp", "sync_mode": "incremental_append",
                           "selected": True}],
    )
    return UniversalTransferEngine().execute_tracked(req, "r13c" + uuid.uuid4().hex[:12])


@pytest.fixture()
def src(tmp_path, monkeypatch):
    import services.batch_incremental as bi
    from tests.r4_route_harness import isolate

    live.need_pg()
    isolate(tmp_path, monkeypatch)
    name = f"r13cs_{live.uid()}"
    delivered: list = []
    real = bi.BatchIncrementalBound.bound

    def spy(self, records, *a, **k):
        out = real(self, records, *a, **k)
        delivered.append(sorted(str(r.get("k")) for r in out))
        return out

    monkeypatch.setattr(bi.BatchIncrementalBound, "bound", spy)
    yield name, delivered
    live.drop_pg(name)


def test_a_changed_population_above_the_cap_does_not_stop_the_stream(src):
    name, delivered = src
    n = 10_001
    live.pg(f'CREATE TABLE public."{name}" (k varchar(10), ts timestamp NOT NULL, x int)')
    live.pg(f"INSERT INTO public.\"{name}\" SELECT 'k' || lpad(g::text, 6, '0'), %s, g FROM generate_series(1, {n}) g", (V,))
    out = f"{name}.csv"
    r1 = _go(name, out)
    assert r1.success and len(delivered[-1]) == n, r1.error

    live.pg(f'INSERT INTO public."{name}" VALUES (%s,%s,%s)', ("zz", V, 0))
    r2 = _go(name, out)
    assert r2.success, r2.error
    assert len(delivered[-1]) == n + 1 and "zz" in delivered[-1]  # at least once: all of them again
    rec2 = r2.reconciliation or {}
    tie = rec2.get("watermark_tie") or {}
    assert tie.get("by") == "redelivered" and tie.get("reason") == "over_cap" and tie.get("redelivered") == n + 1, tie
    assert "were delivered again" in str(rec2.get("message")), rec2.get("message")

    r3 = _go(name, out)  # the same population again: nothing new
    assert r3.success and delivered[-1] == [], (r3.error, delivered[-1][:5])

    live.pg(f'INSERT INTO public."{name}" VALUES (%s,%s,%s)', ("zzz", V2, 0))
    r4 = _go(name, out)  # a higher cursor value: delivered, and the mark moves on
    assert r4.success and delivered[-1] == ["zzz"], (r4.error, delivered[-1][:5])
    r5 = _go(name, out)
    assert r5.success and delivered[-1] == [], (r5.error, delivered[-1][:5])
