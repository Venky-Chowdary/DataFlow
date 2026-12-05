"""PR #448 round 3, live: the column propagate adds passes the next beat.

PostgreSQL -> MariaDB/MySQL under ``propagate_columns``: run 1 creates the
table, the source gains columns, run 2 propagates them, and the next beat's
Execute gate (hash only, as a schedule sends it) must accept the columns
Datawrap created, as live introspection really reports them
(``DATETIME(6)`` reads back as ``TIMESTAMP_NTZ(6)``, ``INT`` as ``INT4``).
Before the fix the gate re-read that introspected spelling through the
catalog (``TIMESTAMP_NTZ(6)`` -> ``TIMESTAMPTZ``) and refused Datawrap's
own column as "dest schema drifted".
"""
from __future__ import annotations

import os
import uuid

import pytest

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")

from tests.test_d335_append_boundary_after_add_column import (  # noqa: E402
    _live_request,
    _my_conn,
    _pg_conn,
    _run,
    _ts,
    isolated,  # noqa: F401 - fixture
)

ADDED = {"ts": "TIMESTAMP", "tstz": "TIMESTAMPTZ", "amt2": "NUMERIC(12,2)", "n": "INT"}


def _introspect(kind: str, table: str) -> dict[str, str]:
    from services.schema_introspect import introspect_schema
    from tests.helpers.live_env import mysql_creds, pg_creds

    c = pg_creds() if kind == "postgresql" else mysql_creds()
    kw = dict(host=c["host"], port=int(c["port"]), database=c["database"],
              username=c["username"], password=c["password"], table=table, ssl=False)
    if kind == "postgresql":
        kw["schema"] = "public"
    else:
        kw["introspect_purpose"] = "destination"
    r = introspect_schema(kind, **kw)
    cols = r.get("columns") or (r.get("tables") or [{}])[0].get("columns") or []
    return {c["name"]: c["inferred_type"] for c in cols}


def test_live_propagated_columns_pass_the_next_beat(isolated):  # noqa: F811
    from tests.helpers.live_env import mysql_up, pg_up

    if not (pg_up() and mysql_up()):
        pytest.skip("live PostgreSQL and MySQL not available")
    from services.decision_kernel.execute_gate import (
        _propagated_carrier_holds,
        build_artifact_from_mappings,
    )
    from services.schema_fingerprint import (
        live_dest_schema_fingerprint,
        live_source_schema_fingerprint,
    )
    from src.transfer.engine_identity import _enforce_decision_artifact_once

    sfx = uuid.uuid4().hex[:8]
    st, dt = f"pr448s_{sfx}", f"pr448d_{sfx}"
    pg, my = _pg_conn(), _my_conn()
    try:
        with pg.cursor() as cur:
            cur.execute(f"CREATE TABLE public.{st} (id INT PRIMARY KEY, name TEXT, "
                        "updated_at TIMESTAMP NOT NULL)")
            cur.executemany(f"INSERT INTO public.{st} VALUES (%s,%s,%s)",
                            [(i, f"n{i}", _ts(i)) for i in range(1, 4)])
        first = _run(isolated, _live_request(st, dt))
        assert first.success, first.error
        src_before, dest_before = _introspect("postgresql", st), _introspect("mysql", dt)
        assert dest_before["updated_at"] == "TIMESTAMP_NTZ(6)", dest_before

        with pg.cursor() as cur:
            for col, typ in ADDED.items():
                cur.execute(f"ALTER TABLE public.{st} ADD COLUMN {col} {typ}")
            cur.execute(
                f"INSERT INTO public.{st} (id, name, updated_at, ts, tstz, amt2, n) VALUES "
                f"(4, 'n4', '{_ts(4)}', '2024-01-02 03:04:05.123456', "
                "'2024-01-02 03:04:05.123456+00', 2.25, 7)"
            )
        second = _run(isolated, _live_request(st, dt))
        assert second.success, second.error
        src_after, dest_after = _introspect("postgresql", st), _introspect("mysql", dt)
        assert set(ADDED) <= set(dest_after), dest_after

        verdicts = {c: _propagated_carrier_holds(src_after[c], dest_after[c], "mysql", "postgresql")
                    for c in ADDED}
        assert all(verdicts.values()), (verdicts, src_after, dest_after)

        maps = [{"source": k, "target": k, "source_type": src_before[k],
                 "target_type": dest_before[k]} for k in src_before]
        stamp = build_artifact_from_mappings(
            maps, dest_db="mysql", source_db="postgresql", tenant_id="anonymous",
            route_id="validate:mysql",
            source_fingerprint=live_source_schema_fingerprint(src_before, authoritative=True),
            dest_fingerprint=live_dest_schema_fingerprint(
                dest_before, destination_table_exists=True, sync_mode="incremental_append"),
            sync_mode="incremental_append", error_policy="quarantine",
            artifact_id="da_1", created_at="2026-11-10T00:00:00+00:00",
        )
        err, _ = _enforce_decision_artifact_once(
            None, list(maps), dest_db="mysql", approved_decision_artifact_hash=stamp.content_hash,
            sync_mode="incremental_append", error_policy="quarantine",
            destination_column_types=dict(dest_after), destination_table_exists=True,
            source_column_types=dict(src_after), source_kind="database",
            source_format="postgresql", schema_policy="propagate_columns",
            plan_created_destination=True,
        )
        assert err is None, (err, dest_after)

        third = _run(isolated, _live_request(st, dt))
        assert third.success, third.error
    finally:
        with pg.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS public.{st}")
        with my.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{dt}`")
        pg.close()
        my.close()
