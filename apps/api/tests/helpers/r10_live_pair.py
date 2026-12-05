"""Shared PostgreSQL / MariaDB pair harness for the round 10 live tests.

A run between two live tables through the real engine (``execute_tracked``),
with the COPY fast path observed and every table the test creates dropped by
its exact name afterwards.
"""

from __future__ import annotations

import uuid

import pytest

from tests import w2dat_live as live
from tests.helpers.d359_ia_chain_scenario import request

COLS = ["k", "name", "updated_at", "x"]


def q(side: str, t: str) -> str:
    return f'public."{t}"' if side == "pg" else f"`{t}`"


def x(side: str, sql: str, p=None):
    return (live.pg if side == "pg" else live.my)(sql, p)


def ep(side: str, t: str):
    return live.ep_pg(t) if side == "pg" else live.ep_my(t)


def req(s: str, d: str, src: str, dst: str, *, mode: str = "", source_filter: dict | None = None, cols=COLS):
    r = request(ep(s, src), ep(d, dst), src, mappings_cols=list(cols))
    r.stream_contracts[0]["primary_key"] = ["k"]
    r.schema_policy = "manual_review"
    r.shape_recipe = None
    r.approved_shape_recipe_hash = None
    for m in r.mappings:
        m.pop("transform", None)
        m.pop("transform_override", None)
    if mode:
        r.sync_mode = mode
        r.stream_contracts[0]["sync_mode"] = mode
    if source_filter is not None:
        r.source_filter = source_filter
    return r


def run(r):
    from src.transfer.engine import UniversalTransferEngine

    return UniversalTransferEngine().execute_tracked(r, "r10" + uuid.uuid4().hex[:16])


@pytest.fixture()
def pair(tmp_path, monkeypatch):
    """``{"copy": [...], "drop": [(side, table), ...]}``; drops each table by name."""
    import src.transfer.stream as stream_mod
    from tests.r4_route_harness import isolate

    live.need_pg()
    live.need_mysql()
    isolate(tmp_path, monkeypatch)
    log: dict[str, list] = {"copy": [], "drop": []}
    real = stream_mod._try_copy_fast_path

    def spy(*a, **k):
        out = real(*a, **k)
        log["copy"].append("declined" if out is None else "used")
        return out

    monkeypatch.setattr(stream_mod, "_try_copy_fast_path", spy)
    yield log
    for side, name in log["drop"]:
        (live.drop_pg if side == "pg" else live.drop_my)(name)
