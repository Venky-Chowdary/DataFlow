"""D423 review 5: a failed NULL-cursor probe says what failed, never the SQL it sent.

Two paths put the driver's whole text, ``[SQL: SELECT count(*) FROM ... WHERE
... IS NULL]`` and its parameters included, into what the user reads:

* the exact count after a NULL was found ("the exact count failed (...)"),
  shown in the plan's ``g_nullable_cursor`` gate;
* a run's own probe (``stream._null_cursor_rows_skipped``) that raised, stamped
  on the job as ``null_cursor_unmeasured``.

Both now carry the driver's sentence only (``error_taxonomy.driver_sentence``).
The errors here are real: SQLAlchemy running a statement SQLite refuses.
"""

from __future__ import annotations

import sqlite3
from typing import Any

import pytest

_RAW = ("[SQL:", "[parameters:", "sqlalche.me", "OperationalError", "SELECT count(*)")


def _source(tmp_path) -> str:
    path = str(tmp_path / "src.db")
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE e (id INTEGER PRIMARY KEY, v INTEGER)")
    conn.executemany("INSERT INTO e VALUES (?, ?)", [(1, 10), (2, None), (3, None)])
    conn.commit()
    conn.close()
    return path


def _real_error(path: str) -> Exception:
    """What SQLAlchemy raises when the server refuses the count statement."""
    import sqlalchemy as sa

    engine = sa.create_engine(f"sqlite:///{path}")
    try:
        with engine.connect() as conn:
            conn.execute(sa.text("SELECT count(*) FROM e_gone WHERE v IS NULL AND id > :n"), {"n": 7})
    except sa.exc.OperationalError as exc:
        return exc
    finally:
        engine.dispose()
    raise AssertionError("the statement was expected to fail")


def test_an_exact_count_that_failed_shows_the_drivers_sentence(tmp_path, monkeypatch):
    import services.null_cursor_probe as ncp

    path = _source(tmp_path)
    error = _real_error(path)
    assert "[SQL:" in str(error)  # the raw text the message must not carry
    real_bounded = ncp._bounded

    def bounded(label: str, fn: Any, ends: float, cfg: dict[str, Any]) -> Any:
        if label.startswith("counting NULL values"):
            def fails() -> Any:
                raise error
            return real_bounded(label, fails, ends, cfg)
        return real_bounded(label, fn, ends, cfg)

    monkeypatch.setattr(ncp, "_bounded", bounded)
    res = ncp.probe_null_cursor_count(
        source_config={"type": "sqlite", "database": path}, source_table="e", cursor_column="v",
    )
    assert res.ran and res.exact is False and res.null_count == 1, res
    assert "the exact count failed (" in res.message and "no such table" in res.message, res.message
    assert not [t for t in _RAW if t in res.message], res.message


@pytest.mark.parametrize("surface", ["probe", "job"])
def test_a_runs_probe_that_raised_shows_the_drivers_sentence(tmp_path, monkeypatch, surface):
    import services.null_cursor_probe as ncp
    from src.transfer.stream import _null_cursor_rows_skipped

    path = _source(tmp_path)
    error = _real_error(path)

    def probe(**_kwargs: Any) -> Any:
        raise error

    monkeypatch.setattr(ncp, "probe_null_cursor_count", probe)
    res = _null_cursor_rows_skipped({"type": "sqlite", "database": path}, "e", "v")
    assert res.status == "error", res
    text = res.message
    if surface == "job":
        summary: dict[str, Any] = {}
        ncp.stamp_skipped_null_cursor_rows(summary, res, "v")
        text = summary["null_cursor_unmeasured"]
    assert "no such table" in text, text
    assert not [t for t in _RAW if t in text], text
