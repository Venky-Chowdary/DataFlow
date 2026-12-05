"""Round 11 item 1 — a writer leak never verifies green, whatever the mapping does to the filter column.

Round 10 explained a landed row the source's filter drops as "it left the
filter after the write" whenever its filter cell on the destination differed
from the source's. A cell the destination does not carry (``omit``) read as
NULL and so as "changed", and a rewritten one (``upper``, ``mask_pii``) never
equals the source's: a real writer leak verified green with
``filtered_reread_drift {"left_filter": 1}`` in every mode. An explanation now
needs positive evidence — the destination carries every filter cell as read,
one of them changed, and the written copy passes the filter — and "cannot
tell" is never an explanation.

Two leaks are forced: the typed comparison is switched off, so the boundary
row ``ts = bound`` passes ``ts > bound`` (F1); and the page filter is skipped
entirely, so every ``us`` row lands under ``name = 'eu'``.
"""

from __future__ import annotations

import uuid

import pytest

from tests import w2dat_live as live
from tests.helpers.r10_live_pair import pair, q, x  # noqa: F401

pytestmark = pytest.mark.timeout(900)

MODES = ["upsert", "full_refresh_overwrite", "incremental_append"]
DRIFT_EXCUSE = "left_filter"


def _run(s, d, src, dst, mode, cols, filt, mapping):
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import TransferRequest
    from tests.helpers.r10_live_pair import ep

    maps = []
    for c in cols:
        m = {"source": c, "target": c, "approved": True, "confidence": 0.99}
        m.update(mapping.get(c) or {})
        maps.append(m)
    sc = {"name": src, "primary_key": ["id"], "sync_mode": mode, "selected": True}
    if mode == "incremental_append":
        sc.update(cursor_field="upd", cursor_semantics="modification_timestamp")
    r = TransferRequest(source=ep(s, src), destination=ep(d, dst), mappings=maps, sync_mode=mode,
                        validation_mode="strict", source_filter=filt, stream_contracts=[sc])
    return UniversalTransferEngine().execute_tracked(r, "r11l" + uuid.uuid4().hex[:12])


def _ids(d, dst):
    try:
        return [int(r[0]) for r in x(d, f"SELECT id FROM {q(d, dst)} ORDER BY id")]
    except Exception:  # noqa: BLE001 - no table: nothing landed
        return []


def _never_green(res, ids, leaked, *, positively_shown):
    rec = res.reconciliation or {}
    shown = f"success={res.success} verdict={rec.get('verification_verdict')} ids={ids} err={str(res.error)[:300]}"
    # A failed first load drops the table it created, so ``ids`` may be empty;
    # the run is never a success either way.
    assert res.success is False, shown
    assert not ids or set(leaked) <= set(ids), shown  # the leak is what is under test
    assert rec.get("verification_verdict") != "verified", shown
    assert not (rec.get("filtered_reread_drift") or {}).get(DRIFT_EXCUSE), (rec.get("filtered_reread_drift"), shown)
    if positively_shown:  # the filter cell is on the destination as read: the leak is shown, not just unproven
        assert rec.get("verification_verdict") == "failed" and not rec.get("unproven"), shown


TS = {"omit": {"transform": "omit", "transform_override": True}, "keep": None}


@pytest.mark.parametrize("tsmap", sorted(TS))
@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("pair_name,tstype", [("pg-pg", "timestamp"), ("pg-pg", "timestamptz"), ("pg-my", "timestamptz")])
def test_a_boundary_row_the_writer_kept_never_verifies(pair, monkeypatch, pair_name, tstype, mode, tsmap):  # noqa: F811
    import services.row_filter_typed as typed

    s, d = pair_name.split("-")
    u = live.uid()
    src, dst = f"r11bs_{u}", f"r11bd_{u}"
    pair["drop"] += [(s, src), (d, dst)]
    tz = "+00" if tstype == "timestamptz" else ""
    x(s, f"CREATE TABLE {q(s, src)} (id int PRIMARY KEY, name varchar(40), ts {tstype}, upd timestamp NOT NULL)")
    for i, t in ((1, "2026-01-01 12:00:00"), (2, "2026-01-02 00:00:00"), (3, "2026-01-02 05:00:00"),
                 (4, "2026-01-03 00:00:00")):
        x(s, f"INSERT INTO {q(s, src)} VALUES (%s,%s,%s,%s)", (i, f"n{i}", t + tz, f"2026-11-01 10:0{i}:00"))
    monkeypatch.setattr(typed, "typed_compare", lambda *a, **k: None)
    res = _run(s, d, src, dst, mode, ("id", "name", "ts", "upd"),
               {"column": "ts", "op": "gt", "value": "2026-01-02 00:00:00" + tz}, {"ts": TS[tsmap]})
    _never_green(res, _ids(d, dst), [2], positively_shown=tsmap == "keep")


NAME = {
    "keep": None,
    "omit": {"transform": "omit", "transform_override": True},
    "upper": {"transform": "upper", "transform_override": True},
    "mask_pii": {"transform": "mask_pii", "transform_override": True},
}


@pytest.mark.parametrize("regions", [["eu", "us", "eu", "eu", "us"], ["eu", "us", "eu", "eu"]], ids=["us_last", "eu_last"])
@pytest.mark.parametrize("nm", sorted(NAME))
@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("pair_name", ["pg-pg", "pg-my"])
def test_a_writer_that_ignores_the_filter_never_verifies(pair, monkeypatch, pair_name, mode, nm, regions):  # noqa: F811
    import src.transfer.stream_db_page as sdp

    s, d = pair_name.split("-")
    u = live.uid()
    src, dst = f"r11ws_{u}", f"r11wd_{u}"
    pair["drop"] += [(s, src), (d, dst)]
    x(s, f"CREATE TABLE {q(s, src)} (id int PRIMARY KEY, name varchar(20), upd timestamp NOT NULL)")
    for i, n in enumerate(regions, 1):
        x(s, f"INSERT INTO {q(s, src)} VALUES (%s,%s,%s)", (i, n, f"2026-11-01 10:0{i}:00"))
    monkeypatch.setattr(sdp, "apply_row_filter_to_matrix", lambda h, rows, spec, **k: rows)
    res = _run(s, d, src, dst, mode, ("id", "name", "upd"), {"column": "name", "op": "eq", "value": "eu"},
               {"name": NAME[nm]})
    leaked = [i for i, n in enumerate(regions, 1) if n == "us"]
    _never_green(res, _ids(d, dst), leaked, positively_shown=nm == "keep")
