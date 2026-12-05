"""Round 10 item 1 — the filtered re-read check compares keys as the destination stores them.

MED-2 compared the filtered source re-read's keys with the destination's by
exact text. A PostgreSQL ``CHAR(5)`` key reads back ``'a    '`` and its
MariaDB copy ``'a'`` (and the reverse): every correct pg→my and my→pg run with
a ``CHAR(5)`` key and a source filter failed run 1 "keeps 4 key(s) the
destination does not hold". Keys are compared by the destination-typed
fingerprint Gate-8 uses now. The other key shapes (padded varchar, timestamp,
decimal) and the same-engine pairs stay green.
"""

from __future__ import annotations

import pytest

from tests import w2dat_live as live
from tests.helpers.r10_live_pair import pair, q, req, run, x  # noqa: F401

pytestmark = pytest.mark.timeout(900)

KEYS = {
    "char5": ({"pg": "char(5)", "my": "char(5)"}, ["a", "b", "c", "dd", "e", "f"]),
    "pad_varchar": ({"pg": "varchar(20)", "my": "varchar(20)"}, ["a", "b", "c ", "d", "e", "f"]),
    "ts_key": ({"pg": "timestamp", "my": "datetime"}, [f"2026-01-01 00:00:0{i}" for i in range(1, 7)]),
    "dec_key": ({"pg": "numeric(10,2)", "my": "decimal(10,2)"}, ["1.10", "2.00", "3.50", "4.25", "5.00", "6.75"]),
}
REG = ["eu", "us", "eu", "eu", "us", "eu"]
CUR = [f"2026-11-01 10:0{i}:00" for i in range(1, 7)]
CASES = [(p, k) for p in ("pg-my", "my-pg") for k in sorted(KEYS)] + [("pg-pg", "char5"), ("my-my", "char5")]


@pytest.mark.parametrize("mode", ["full_refresh_overwrite", "incremental_append", "upsert"])
@pytest.mark.parametrize("pair_name,kn", CASES, ids=[f"{p}-{k}" for p, k in CASES])
def test_a_correct_filtered_run_with_a_typed_key_is_green(pair, pair_name, kn, mode):  # noqa: F811
    s, d = pair_name.split("-")
    ddls, keys = KEYS[kn]
    u = live.uid()
    src, dst = f"r10k_{u}", f"r10l_{u}"
    pair["drop"] += [(s, src), (d, dst)]
    cddl = "datetime" if s == "my" else "timestamp"
    x(s, f"CREATE TABLE {q(s, src)} (k {ddls[s]} PRIMARY KEY, name varchar(20), updated_at {cddl} NOT NULL, x int)")
    for i in range(6):
        x(s, f"INSERT INTO {q(s, src)} VALUES (%s,%s,%s,%s)", (keys[i], REG[i], CUR[i], i))
    for n in (1, 2):
        res = run(req(s, d, src, dst, mode=mode, source_filter={"column": "name", "op": "eq", "value": "eu"}))
        rec = res.reconciliation or {}
        assert res.success, (n, res.error)
        assert not rec.get("filtered_reread_disagrees") and not rec.get("filtered_reread_unaccounted"), rec
    assert int(x(d, f"SELECT count(*) FROM {q(d, dst)}")[0][0]) == 4
