"""Round 14 item 1 — the source judges a written instant in UTC, whatever zone its role sets.

PostgreSQL ``timestamptz`` filter column. The source is read as a scratch role
whose ``timezone`` is set (``ALTER ROLE ... SET timezone``). The writer stores
an instant as UTC on a destination without zones (MariaDB/MySQL ``DATETIME``)
and the typed filter reads a zone-less bound as UTC. Round 13's judge cast the
zone-less written copy under the role's zone: in Tokyo a legitimate drift
("left the filter after the write") failed as a writer leak; west of UTC the
shift excused a real leak. The judge's own session is now UTC and a zone-less
cell of a zoned column carries ``+00:00``.
"""

from __future__ import annotations

import secrets
import uuid

import pytest

from tests import w2dat_live as live
from tests.helpers.r10_live_pair import pair, q, x  # noqa: F401

pytestmark = pytest.mark.timeout(900)

BOUND = "2026-01-02 00:00:00+00"
ROWS = ((1, "2026-01-01 12:00:00+00"), (2, BOUND), (3, "2026-01-02 05:00:00+00"), (4, "2026-01-03 00:00:00+00"))
MOVED_TO = "2026-01-01 21:00:00+00"


@pytest.fixture()
def zoned_role(request):
    """A scratch login role with its own ``timezone``; dropped by its exact name."""
    made: list[str] = []

    def make(zone: str) -> dict:
        role = f"r14tz_{live.uid()}"
        secret = secrets.token_hex(16)
        live.pg(f'CREATE ROLE "{role}" LOGIN PASSWORD %s', (secret,))
        made.append(role)
        live.pg(f'ALTER ROLE "{role}" SET timezone = %s', (zone,))
        live.pg(f'GRANT USAGE ON SCHEMA public TO "{role}"')
        return {"username": role, "password": secret}

    yield make
    for role in made:
        live.pg("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = %s", (role,))
        live.pg(f'DROP OWNED BY "{role}"')
        live.pg(f'DROP ROLE IF EXISTS "{role}"')


def _run(creds, d, src, dst):
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import TransferRequest
    from tests.helpers.r10_live_pair import ep

    source = live.ep_pg(src)
    source.username, source.password = creds["username"], creds["password"]
    maps = [{"source": c, "target": c, "approved": True, "confidence": 0.99} for c in ("id", "name", "ts", "upd")]
    sc = {"name": src, "primary_key": ["id"], "sync_mode": "full_refresh_overwrite", "selected": True}
    r = TransferRequest(source=source, destination=ep(d, dst), mappings=maps, sync_mode="full_refresh_overwrite",
                        validation_mode="strict", source_filter={"column": "ts", "op": "gt", "value": BOUND},
                        stream_contracts=[sc])
    return UniversalTransferEngine().execute_tracked(r, "r14z" + uuid.uuid4().hex[:12])


def _writer_keeps_the_boundary_row(monkeypatch):
    """A writer leak: ``ts > bound`` evaluated as ``ts >= bound`` keeps row 2."""
    import services.row_filter as rf
    import services.row_filter_typed as typed

    real = typed.typed_compare

    def leaky(row_value, filter_value, op, **k):
        return real(row_value, filter_value, "gte" if op == "gt" else op, **k)

    monkeypatch.setattr(typed, "typed_compare", leaky)
    if hasattr(rf, "typed_compare"):
        monkeypatch.setattr(rf, "typed_compare", leaky)


def _moves_after_the_write(monkeypatch, src, row_id):
    import src.transfer.reconcile_step as rs

    real = rs._read_verify_rows
    moved: list[bool] = []

    def after_the_write(*a, **k):
        if not moved:
            live.pg(f'UPDATE public."{src}" SET ts = %s WHERE id = %s', (MOVED_TO, row_id))
            moved.append(True)
        return real(*a, **k)

    monkeypatch.setattr(rs, "_read_verify_rows", after_the_write)
    return moved


@pytest.mark.parametrize("case", ["drift", "leak"])
@pytest.mark.parametrize("d", ["pg", "my"])
@pytest.mark.parametrize("zone", ["Asia/Tokyo", "America/Los_Angeles"])
def test_the_judge_reads_written_instants_in_utc(pair, zoned_role, monkeypatch, zone, d, case):  # noqa: F811
    u = live.uid()
    src, dst = f"r14zs_{u}", f"r14zd_{u}"
    pair["drop"] += [("pg", src), (d, dst)]
    creds = zoned_role(zone)
    live.pg(f'CREATE TABLE public."{src}" (id int PRIMARY KEY, name varchar(40), ts timestamptz, upd timestamp NOT NULL)')
    live.pg(f'GRANT SELECT ON public."{src}" TO "{creds["username"]}"')
    for i, t in ROWS:
        live.pg(f'INSERT INTO public."{src}" VALUES (%s,%s,%s,%s)', (i, f"n{i}", t, f"2026-11-01 10:0{i}:00"))
    assert live.pg("SELECT rolconfig FROM pg_roles WHERE rolname = %s", (creds["username"],))[0][0] == [f"TimeZone={zone}"]
    if case == "leak":
        _writer_keeps_the_boundary_row(monkeypatch)
    moved = _moves_after_the_write(monkeypatch, src, 2 if case == "leak" else 3)
    try:
        res = _run(creds, d, src, dst)
        rec = res.reconciliation or {}
        try:
            ids = [int(r[0]) for r in x(d, f"SELECT id FROM {q(d, dst)} ORDER BY id")]
        except Exception:  # noqa: BLE001 - a failed load may drop its table
            ids = []
        shown = (f"ok={res.success} v={rec.get('verification_verdict')} ids={ids} "
                 f"drift={rec.get('filtered_reread_drift')} err={str(res.error)[:300]}")
        assert moved, shown
        if case == "drift":  # row 3 legitimately left the filter after it was written
            assert res.success and rec.get("verification_verdict") == "verified", shown
            assert ids == [3, 4], shown
            drift = rec.get("filtered_reread_drift") or {}
            assert drift.get("left_filter") == 1 and drift.get("left_filter_judged_by") == "source_sql", shown
        else:  # row 2 sits on the bound: `ts > bound` never kept it, whatever it became
            assert res.success is False and rec.get("unproven") is not True, shown
            assert "Source filter not honoured" in str(res.error or rec.get("message")), shown
    finally:
        live.drop_pg(src)
