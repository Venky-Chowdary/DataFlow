"""DW-D442 round 11: the stream-header probe composes no SQL by f-string.

``services/callable_stream_columns.py`` set its PostgreSQL timeout with
``text(f"SET LOCAL statement_timeout = ...")`` and wrapped a SELECT stream as
``text(f"SELECT * FROM ({body}) AS _df_header LIMIT 0")``. The timeout is now
the bound, transaction-local ``set_config`` of
:func:`services.null_marker_probe.statement_timeout`, and the wrapper is a
SQLAlchemy ``select`` over the stream's text as a subquery with a literal
``LIMIT 0``. These pin what the rewrite must keep: the stream's columns, its
own binds (a ``:param_1`` included), a trailing ``-- comment``, nothing
executed, and a timeout that binds the probe and ends with it.
"""

from __future__ import annotations

import uuid

import pytest


def _live():
    from tests.conftest import pg_test_cfg
    from tests.test_d442_schedule_source_filter_live import _pg, _pg_ready

    cfg = _pg_ready()
    pgc = pg_test_cfg()
    base = {"type": "postgresql", "host": pgc["host"], "port": pgc["port"], "database": pgc["database"],
            "username": pgc["username"], "password": pgc["password"]}
    return _pg, cfg, base


def _query(base, text, **params):
    from services.callable_stream_columns import callable_columns_without_executing

    cfg = {**base, "source_read_mode": "query", "source_query": text}
    if params:
        cfg["procedure_params"] = params
    return callable_columns_without_executing(cfg)


def test_a_select_stream_is_described_with_its_binds_and_comment_and_never_run():
    _pg, cfg, base = _live()
    seq = f"r11_seq_{uuid.uuid4().hex[:6]}"
    _pg(cfg, f"CREATE SEQUENCE {seq}")
    try:
        cols = _query(
            base,
            f"SELECT nextval('{seq}') AS n, CAST(:param_1 AS int) AS p, '12:30' AS t -- trailing note",
            param_1=7,
        )
        assert cols == ["n", "p", "t"]
        assert _pg(cfg, f"SELECT is_called FROM {seq}")[0][0] is False  # nextval never ran
    finally:
        _pg(cfg, f"DROP SEQUENCE IF EXISTS {seq}")


def test_the_header_probe_is_bounded_by_a_transaction_local_timeout(monkeypatch):
    import sqlalchemy as sa

    import services.callable_stream_columns as columns

    _pg, cfg, base = _live()
    slow = f"r11_slow_{uuid.uuid4().hex[:6]}"
    # IMMUTABLE: PostgreSQL folds it while planning, so LIMIT 0 cannot skip it.
    _pg(cfg, f"CREATE FUNCTION {slow}() RETURNS int LANGUAGE plpgsql IMMUTABLE AS "
             "$$ BEGIN PERFORM pg_sleep(5); RETURN 1; END $$")
    from connectors.generic_sql import _engine
    from services.engine_pool import release_engine

    def session_timeout() -> str:
        engine = _engine(dict(base))
        try:
            with engine.connect() as conn:
                return str(conn.execute(sa.text("SHOW statement_timeout")).scalar())
        finally:
            release_engine(engine)

    before = session_timeout()
    monkeypatch.setattr(columns, "_CATALOG_TIMEOUT_S", 0.3)
    try:
        with pytest.raises(sa.exc.OperationalError, match="statement timeout"):
            _query(base, f"SELECT {slow}() AS v")
        assert session_timeout() == before  # set_config(..., true): gone with the probe's transaction
    finally:
        _pg(cfg, f"DROP FUNCTION IF EXISTS {slow}()")
