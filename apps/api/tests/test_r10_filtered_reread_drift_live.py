"""Round 10 item 2 — a source that changes between the write and the proof re-read.

MED-2 failed correct filtered runs whenever the source moved on before the
ladder re-read it ("keeps 3 row(s) where this run landed 4"), and its message
said the filter was misapplied. The disagreeing keys, and only those, are
now looked up at the source:

* a landed row deleted since, moved past the run's window, or whose filter
  cells changed (it left the filter) is drift, explained, and the run stays
  green;
* a key that cannot be explained (a row inserted inside the window after the
  write) leaves the run unproven — never green — with wording that says the
  source changed or the filter column read differently, not that the filter
  was misapplied.

A re-read that really did misapply the filter still fails closed:
``test_med2_filtered_reread_fails_closed``. The unfiltered path is unchanged.
"""

from __future__ import annotations

import pytest

from tests import w2dat_live as live
from tests.helpers.r10_live_pair import pair, q, req, run, x  # noqa: F401

pytestmark = pytest.mark.timeout(900)

CUR = [f"2026-11-01 10:0{i}:00" for i in range(1, 7)]
REG = ["eu", "us", "eu", "eu", "us", "eu"]
MUT = {
    "none": None,
    "bump_cursor": "UPDATE {t} SET updated_at = '2026-11-01 11:00:00' WHERE k = 1",
    "leave_filter": "UPDATE {t} SET name = 'us' WHERE k = 3",
    "delete": "DELETE FROM {t} WHERE k = 4",
    "edit_value": "UPDATE {t} SET x = 99 WHERE k = 6",
    "late_insert": "INSERT INTO {t} VALUES (9, 'eu', '2026-11-01 10:03:30', 9)",
}
EXPLAINED = {"none", "bump_cursor", "leave_filter", "delete", "edit_value"}
MISAPPLIED = ("did not apply the filter as declared", "Source filter not honoured")


@pytest.mark.parametrize("mode", ["incremental_append", "full_refresh_overwrite", "upsert"])
@pytest.mark.parametrize("mut", sorted(MUT))
@pytest.mark.parametrize("pair_name", ["pg-pg", "my-my"])
def test_source_drift_during_the_filtered_proof(pair, monkeypatch, pair_name, mut, mode):  # noqa: F811
    import src.transfer.proof_source_reader as psr

    s, d = pair_name.split("-")
    u = live.uid()
    src, dst = f"r10s_{u}", f"r10d_{u}"
    pair["drop"] += [(s, src), (d, dst)]
    cddl = "datetime" if s == "my" else "timestamp"
    x(s, f"CREATE TABLE {q(s, src)} (k int PRIMARY KEY, name varchar(20), updated_at {cddl} NOT NULL, x int)")
    for i in range(6):
        x(s, f"INSERT INTO {q(s, src)} VALUES (%s,%s,%s,%s)", (i + 1, REG[i], CUR[i], i))
    done: list[int] = []
    real = psr.filtered_source_reread

    def after_the_write(*a, **k):
        # The write is done; the source changes just before the proof reads it.
        if MUT[mut] and not done:
            done.append(1)
            x(s, MUT[mut].format(t=q(s, src)))
        return real(*a, **k)

    monkeypatch.setattr(psr, "filtered_source_reread", after_the_write)
    res = run(req(s, d, src, dst, mode=mode, source_filter={"column": "name", "op": "eq", "value": "eu"}))
    rec = res.reconciliation or {}
    assert bool(done) == bool(MUT[mut])
    assert not any(m in str(res.error) for m in MISAPPLIED), res.error
    if mut in EXPLAINED:
        assert res.success, res.error
        assert not rec.get("filtered_reread_unaccounted") and not rec.get("filtered_reread_disagrees"), rec
    else:
        assert res.success is False and rec.get("unproven") is True, (res.success, res.error)
        assert "could not be accounted for (k = 9)" in str(res.error), res.error
        assert "The source changed after the write, or the filter column read differently" in str(res.error)
