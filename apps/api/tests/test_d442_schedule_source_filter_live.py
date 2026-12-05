"""DW-D442 live — a REST schedule with a row filter, run to completion on real engines.

QA's routes: PostgreSQL -> SQL Server upsert, SQL Server -> PostgreSQL and
PostgreSQL -> MySQL / SQL Server incremental_upsert, each created through
POST /schedules with ``source_filter`` ``id ne 7`` on a 30-row seed; every run
wrote id 7. Here: PostgreSQL -> PostgreSQL (upsert and incremental_upsert) and
PostgreSQL -> MariaDB/MySQL (incremental_upsert), through the REST router, the
file-backed schedule and connector stores and the real runner. SQL Server is
not on this workstation (CI ``cdc-sqlserver``); the filter is applied on the
read, before any writer, so the writer engine does not change what is read.
"""

from __future__ import annotations

import os
import uuid

import pytest

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")

from tests.conftest import pg_test_cfg  # noqa: E402
from tests.helpers.live_env import mysql_creds, mysql_up, pg_up  # noqa: E402
from tests.test_d422_schedule_save_enforces_plan_blockers import _client  # noqa: E402
from tests.test_mx324_parked_schedule_releases_claim import _isolate, _wait  # noqa: E402

pytestmark = pytest.mark.timeout(900)

ID_NE_7 = {"column": "id", "op": "ne", "value": 7}
ID_NE_8 = {"column": "id", "op": "ne", "value": 8}


def _pg_ready() -> dict:
    cfg = pg_test_cfg()
    import psycopg2

    try:
        psycopg2.connect(host=cfg["host"], port=cfg["port"], dbname=cfg["database"],
                         user=cfg["username"], password=cfg["password"], connect_timeout=3).close()
    except Exception as exc:  # noqa: BLE001
        if pg_up():
            raise
        pytest.skip(f"live PostgreSQL not available: {exc}")
    return cfg


def _pg(cfg: dict, sql: str, params=None) -> list[tuple]:
    import psycopg2

    conn = psycopg2.connect(host=cfg["host"], port=cfg["port"], dbname=cfg["database"],
                            user=cfg["username"], password=cfg["password"])
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            if params is not None:
                cur.executemany(sql, params)
            else:
                cur.execute(sql)
            return [tuple(r) for r in cur.fetchall()] if cur.description else []
    finally:
        conn.close()


def _my(sql: str) -> list[tuple]:
    import pymysql

    c = mysql_creds()
    conn = pymysql.connect(host=c["host"], port=c["port"], user=c["username"],
                           password=c["password"], database=c["database"], autocommit=True)
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            return [tuple(r) for r in cur.fetchall()] if cur.description else []
    finally:
        conn.close()


@pytest.fixture
def world(tmp_path, monkeypatch):
    cfg = _pg_ready()
    _isolate(tmp_path, monkeypatch)
    from services.million_row_proof import ensure_memory_job_store_if_mongo_down

    ensure_memory_job_store_if_mongo_down()
    tag = uuid.uuid4().hex[:8]
    src_table = f"d442_src_{tag}"
    _pg(cfg, f'CREATE TABLE "{src_table}" (id INTEGER PRIMARY KEY, name TEXT NOT NULL, '
             "updated_at TIMESTAMP NOT NULL)")
    _pg(cfg, f'INSERT INTO "{src_table}" VALUES (%s, %s, %s)',
        [(i, f"n{i}", f"2026-12-01 00:00:{i:02d}") for i in range(1, 31)])
    dropped: list[tuple[str, str]] = [("pg", src_table)]
    yield cfg, tag, src_table, dropped
    for engine, table in dropped:
        try:
            if engine == "pg":
                _pg(cfg, f'DROP TABLE IF EXISTS "{table}"')
            else:
                _my(f"DROP TABLE IF EXISTS `{table}`")
        except Exception:  # noqa: BLE001 - best-effort cleanup of test-owned tables
            pass


def _connector(name: str, kind: str):
    from services.connector_store import create_connector

    if kind == "pg":
        cfg = pg_test_cfg()
        conf = {"type": "postgresql", "host": cfg["host"], "port": cfg["port"],
                "database": cfg["database"], "username": cfg["username"],
                "password": cfg["password"], "schema": "public"}
    else:
        c = mysql_creds()
        # The workstation MariaDB is plaintext; TLS is not what this test is about.
        conf = {"type": "mysql", "host": c["host"], "port": c["port"], "database": c["database"],
                "username": c["username"], "password": c["password"], "ssl": False}
    return create_connector({"name": name, "role": "source", "workspace_id": "", **conf})


def _mappings(dest: str) -> list[dict]:
    types = {"id": "INTEGER", "name": "TEXT", "updated_at": "TIMESTAMP"}
    if dest == "my":
        types = {"id": "INT", "name": "TEXT", "updated_at": "DATETIME"}
    return [{"source": c, "target": c, "confidence": 1.0, "target_type": t,
             "assignment_strategy": "identity_passthrough"} for c, t in types.items()]


def _create(client, src, dst, src_table, dest_table, sync_mode, dest_kind, source_filter=ID_NE_7) -> str:
    body = {
        "name": f"d442 {dest_table}", "source_connector_id": src.id, "source_table": src_table,
        "dest_connector_id": dst.id, "dest_table": dest_table, "interval": "daily",
        "sync_mode": sync_mode, "primary_key": "id", "enabled": True,
        "mappings": _mappings(dest_kind), "source_filter": source_filter,
        **({"cursor_column": "updated_at", "cursor_semantics": "modification_timestamp"}
           if sync_mode.startswith("incremental") else {}),
    }
    resp = client.post("/schedules/", json=body)
    assert resp.status_code == 201, resp.text
    sid = resp.json()["id"]
    got = client.get(f"/schedules/{sid}").json()
    assert got["source_filter"] == source_filter, "AC-1: GET returns the saved filter"
    return sid


def _run(sid: str) -> dict:
    from services import schedule_runner

    doc = _wait(schedule_runner._run_schedule(sid, manual=True))
    assert doc.get("status") == "completed", doc.get("error")
    return doc


def _assert_filtered_run(doc: dict, spec: dict) -> None:
    assert doc["transfer_request"]["source_filter"] == spec
    assert doc["row_accounting"]["rows_source_filtered"] == 1, doc["row_accounting"]


@pytest.mark.parametrize("sync_mode", ["upsert", "incremental_upsert"])
def test_pg_to_pg_schedule_applies_the_filter_on_every_run(world, sync_mode):
    cfg, tag, src_table, dropped = world
    dest_table = f"d442_dst_{sync_mode[:4]}_{tag}"
    dropped.append(("pg", dest_table))
    client = _client()
    src, dst = _connector("D442 PG S", "pg"), _connector("D442 PG D", "pg")
    sid = _create(client, src, dst, src_table, dest_table, sync_mode, "pg")

    _assert_filtered_run(_run(sid), ID_NE_7)
    ids = {r[0] for r in _pg(cfg, f'SELECT id FROM "{dest_table}"')}
    assert 7 not in ids and len(ids) == 29, "AC-2: the filtered-out row never lands"

    patched = client.patch(f"/schedules/{sid}", json={"source_filter": ID_NE_8})
    assert patched.status_code == 200 and patched.json()["source_filter"] == ID_NE_8
    # A new row past the watermark, and id 8 touched, so both modes read rows again.
    _pg(cfg, f'INSERT INTO "{src_table}" VALUES (31, \'n31\', \'2026-12-02 00:00:00\')')
    _pg(cfg, f'UPDATE "{src_table}" SET name = \'n8b\', updated_at = \'2026-12-02 00:00:01\' '
             "WHERE id = 8")
    doc = _run(sid)
    assert doc["transfer_request"]["source_filter"] == ID_NE_8
    rows = dict(_pg(cfg, f'SELECT id, name FROM "{dest_table}"'))
    assert 31 in rows and rows.get(8) == "n8", "the edited filter keeps the new id 8 out"


def test_pg_to_mariadb_incremental_upsert_schedule_applies_the_filter(world):
    if not mysql_up():
        pytest.skip("live MySQL/MariaDB not available")
    cfg, tag, src_table, dropped = world
    dest_table = f"d442_my_{tag}"
    dropped.append(("my", dest_table))
    client = _client()
    src, dst = _connector("D442 PG S", "pg"), _connector("D442 MY D", "my")
    sid = _create(client, src, dst, src_table, dest_table, "incremental_upsert", "my")

    _assert_filtered_run(_run(sid), ID_NE_7)
    ids = {int(r[0]) for r in _my(f"SELECT id FROM `{dest_table}`")}
    assert 7 not in ids and len(ids) == 29


# --- DW-D442 review round 2 (HIGH 2): editing the filter of an incremental schedule ---


def test_incremental_filter_widened_backfills_the_newly_matching_row(world):
    """Widen ``id ne 7`` to no filter with nothing else changed at the source: the
    watermark is past id 7, so only a full pass of the filtered source lands it."""
    cfg, tag, src_table, dropped = world
    dest_table = f"d442_w_{tag}"
    dropped.append(("pg", dest_table))
    client = _client()
    src, dst = _connector("D442 PG S", "pg"), _connector("D442 PG D", "pg")
    sid = _create(client, src, dst, src_table, dest_table, "incremental_upsert", "pg")
    _run(sid)
    assert 7 not in {r[0] for r in _pg(cfg, f'SELECT id FROM "{dest_table}"')}
    resp = client.patch(f"/schedules/{sid}", json={"source_filter": {}})
    assert resp.status_code == 200, resp.text
    assert any("next run is a full pass" in w for w in resp.json()["warnings"]), resp.json()["warnings"]
    doc = _run(sid)
    assert (doc.get("read_scope") or {}).get("action") == "filter_change", doc.get("read_scope")
    ids = {r[0] for r in _pg(cfg, f'SELECT id FROM "{dest_table}"')}
    assert 7 in ids and len(ids) == 30, "the widened filter's row 7 never reached the destination"
    # The full pass recorded the filter it read under: the next beat is incremental again.
    from services.schedule_store import get_schedule
    from services.schedule_request_fields import source_filter_digest

    assert get_schedule(sid).source_filter_run_digest == source_filter_digest({})
    assert not (_run(sid).get("read_scope") or {}).get("action")


def test_incremental_filter_narrowed_reports_the_rows_it_leaves(world):
    """Narrow no filter to ``id ne 7``: an upsert never deletes, so id 7 stays —
    the PATCH says so, and the next run is green with a finding that counts it."""
    cfg, tag, src_table, dropped = world
    dest_table = f"d442_n_{tag}"
    dropped.append(("pg", dest_table))
    client = _client()
    src, dst = _connector("D442 PG S", "pg"), _connector("D442 PG D", "pg")
    sid = _create(client, src, dst, src_table, dest_table, "incremental_upsert", "pg", source_filter={})
    _run(sid)
    assert 7 in {r[0] for r in _pg(cfg, f'SELECT id FROM "{dest_table}"')}
    resp = client.patch(f"/schedules/{sid}", json={"source_filter": ID_NE_7})
    assert resp.status_code == 200, resp.text
    assert any("stay at the destination" in w for w in resp.json()["warnings"]), resp.json()["warnings"]
    doc = _run(sid)
    rec = doc.get("reconciliation") or {}
    audit = rec.get("source_filter_audit") or {}
    assert audit.get("rows_outside_filter") == 1 and audit.get("written_by_this_run") == 0, audit
    assert str(rec.get("message") or "").startswith("Finding: the destination holds 1 row(s)")
    assert 7 in {r[0] for r in _pg(cfg, f'SELECT id FROM "{dest_table}"')}


@pytest.mark.parametrize("dest", ["pg", "my", "sqlite"])
@pytest.mark.parametrize("op, expected", [("lt", 9), ("gte", 21)])
def test_timestamp_filter_writes_what_sql_selects_and_the_audit_agrees(world, tmp_path, dest, op, expected):
    """Review round 3 (pre-existing, F1): ``updated_at gte '2026-12-01 00:00:10'``
    compared the timestamp as ISO text ('T' > ' ') and wrote all 30 rows on a
    green run. Typed, it writes the 21 rows PostgreSQL's WHERE selects (9 for
    ``lt``), and the destination audit — on PostgreSQL, MariaDB and a SQLite
    TEXT carrier — finds none outside the filter."""
    from services import schedule_runner
    from services.connector_store import create_connector

    if dest == "my" and not mysql_up():
        pytest.skip("MySQL/MariaDB is not reachable")
    cfg, tag, src_table, dropped = world
    dest_table = f"d442_ts_{dest}_{op}_{tag}"
    src = _connector("TS S", "pg")
    if dest == "sqlite":
        dst = create_connector({"name": "TS D", "type": "sqlite", "role": "destination",
                                "connection_string": f"sqlite:///{tmp_path}/d.sqlite", "workspace_id": ""})
        types = {"id": "INTEGER", "name": "TEXT", "updated_at": "TEXT"}
    else:
        dst = _connector("TS D", dest)
        dropped.append(("pg" if dest == "pg" else "my", dest_table))
        types = {"id": "INTEGER", "name": "TEXT", "updated_at": "TIMESTAMP"} if dest == "pg" else \
            {"id": "INT", "name": "TEXT", "updated_at": "DATETIME"}
    maps = [{"source": c, "target": c, "confidence": 1.0, "target_type": t,
             "assignment_strategy": "identity_passthrough"} for c, t in types.items()]
    spec = {"column": "updated_at", "op": op, "value": "2026-12-01 00:00:10"}
    body = {"name": f"ts {dest_table}", "source_connector_id": src.id, "source_table": src_table,
            "dest_connector_id": dst.id, "dest_table": dest_table, "interval": "daily",
            "sync_mode": "full_refresh_overwrite", "primary_key": "id", "enabled": True,
            "mappings": maps, "source_filter": spec}
    resp = _client().post("/schedules/", json=body)
    assert resp.status_code == 201, resp.text
    doc = _wait(schedule_runner._run_schedule(resp.json()["id"], manual=True))
    assert doc.get("status") == "completed", doc.get("error")
    assert doc["row_accounting"]["rows_written"] == expected, doc["row_accounting"]
    assert doc["row_accounting"]["rows_source_filtered"] == 30 - expected
    audit = (doc.get("reconciliation") or {}).get("source_filter_audit") or {}
    assert audit.get("measured") is True, audit
    assert audit.get("rows_checked") == expected and audit.get("rows_outside_filter") == 0, audit


# ------------------------------------------------- review round 4: PostgreSQL case twins, tstz


def _twin_table(cfg, tag, dropped) -> tuple[str, str]:
    src_t, dst_t = f"d442_cs_src_{tag}", f"d442_cs_dst_{tag}"
    dropped += [("pg", src_t), ("pg", dst_t)]
    _pg(cfg, f'CREATE TABLE "{src_t}" (id INTEGER PRIMARY KEY, code TEXT, "CODE" TEXT)')
    # code = 'x' on ids 1-5; "CODE" = 'x' on ids 6-10.
    _pg(cfg, f'INSERT INTO "{src_t}" VALUES (%s, %s, %s)',
        [(i, "x" if i <= 5 else "y", "x" if 6 <= i <= 10 else "y") for i in range(1, 21)])
    return src_t, dst_t


def _twin_body(src, dst, src_t, dst_t, column: str) -> dict:
    maps = [{"source": c, "target": c, "confidence": 1.0, "target_type": t,
             "assignment_strategy": "identity_passthrough"} for c, t in (("id", "INTEGER"), ("code", "TEXT"))]
    return {"name": f"cs {dst_t}", "source_connector_id": src.id, "source_table": src_t,
            "dest_connector_id": dst.id, "dest_table": dst_t, "interval": "daily",
            "sync_mode": "full_refresh_overwrite", "primary_key": "id", "enabled": True,
            "mappings": maps, "source_filter": {"column": column, "op": "eq", "value": "x"}}


@pytest.mark.parametrize("binder", ["rest", "unbound_store"])
def test_a_filter_on_an_unmapped_upper_case_twin_reads_that_column(world, monkeypatch, binder):
    """Review round 4 BLOCKER: ``CODE eq 'x'`` beside a mapped ``code`` was saved as
    ``code`` and copied ids 1-5, green. It is kept as ``CODE`` and copies 6-10; a
    filter saved without the binder runs the same, and the audit does not judge
    ``CODE`` on the copied ``code`` (it says the filter column is not copied)."""
    cfg, tag, _src_table, dropped = world
    src_t, dst_t = _twin_table(cfg, tag, dropped)
    src, dst = _connector("CS S", "pg"), _connector("CS D", "pg")
    if binder == "unbound_store":
        import services.schedule_filter_binding as binding

        monkeypatch.setattr(binding, "bind_schedule_filter", lambda payload: None)
    resp = _client().post("/schedules/", json=_twin_body(src, dst, src_t, dst_t, "CODE"))
    assert resp.status_code == 201, resp.text
    assert resp.json()["source_filter"]["column"] == "CODE"
    doc = _run(resp.json()["id"])
    assert sorted(r[0] for r in _pg(cfg, f'SELECT id FROM "{dst_t}"')) == [6, 7, 8, 9, 10]
    audit = (doc.get("reconciliation") or {}).get("source_filter_audit") or {}
    assert audit == {**audit, "measured": False, "reason": "filter_column_not_copied",
                     "unmapped_columns": ["CODE"]}


def test_a_filter_name_two_case_twins_match_is_refused_at_save(world):
    cfg, tag, _src_table, dropped = world
    src_t, dst_t = _twin_table(cfg, tag, dropped)
    src, dst = _connector("CS S", "pg"), _connector("CS D", "pg")
    resp = _client().post("/schedules/", json=_twin_body(src, dst, src_t, dst_t, "Code"))
    assert resp.status_code == 422, resp.text
    assert "Code (matches CODE, code)" in resp.text


@pytest.mark.parametrize("catalog", ["answered", "unanswered"])
def test_mariadb_mappings_saved_in_another_case_than_the_ddl_bind_the_filter(world, monkeypatch, catalog):
    """Review round 5: mappings ``ID``/``CODE`` over a MariaDB table declared ``id``/``code``
    made ``Code`` look like two twin columns (422). One column spelled twice is one
    column: the filter binds to the DDL's ``code`` and the run copies its rows.

    Which spelling is saved depends on whether the save's catalog probe answered
    within ``PROBE_SECONDS`` (8 s): bound to ``code`` when it did, kept as ``Code``
    when it did not, and the run then binds it by its unique fold. The live
    MariaDB schema is shared (10k+ tables on the workstation's ``dataflow``),
    where MariaDB's information_schema key and check reads alone took ~4 s idle and
    over 8 s under a loaded suite, so each outcome is pinned rather than raced:
    ``answered`` gives the probe the time a crowded schema takes; ``unanswered``
    is a source that did not answer."""
    import services.upsert_key_door as door

    if not mysql_up():
        pytest.skip("live MySQL/MariaDB not available")
    if catalog == "answered":
        monkeypatch.setattr(door, "PROBE_SECONDS", 120.0)
    else:
        monkeypatch.setattr(door, "read_source_catalog", lambda *a, **k: None)
    cfg, tag, _src_table, dropped = world
    src_t, dst_t = f"d442_myc_src_{tag}", f"d442_myc_dst_{tag}"
    dropped += [("my", src_t), ("pg", dst_t)]
    _my(f"CREATE TABLE `{src_t}` (id INT PRIMARY KEY, code VARCHAR(8))")
    _my(f"INSERT INTO `{src_t}` VALUES " + ", ".join(
        f"({i}, '{'x' if i <= 4 else 'y'}')" for i in range(1, 13)))
    src, dst = _connector("MYC S", "my"), _connector("MYC D", "pg")
    maps = [{"source": s, "target": t, "confidence": 1.0, "target_type": ty,
             "assignment_strategy": "identity_passthrough"}
            for s, t, ty in (("ID", "id", "INTEGER"), ("CODE", "code", "TEXT"))]
    body = {"name": f"myc {dst_t}", "source_connector_id": src.id, "source_table": src_t,
            "dest_connector_id": dst.id, "dest_table": dst_t, "interval": "daily",
            "sync_mode": "full_refresh_overwrite", "primary_key": "id", "enabled": True,
            "mappings": maps, "source_filter": {"column": "Code", "op": "eq", "value": "x"}}
    resp = _client().post("/schedules/", json=body)
    assert resp.status_code == 201, resp.text
    saved = "code" if catalog == "answered" else "Code"
    assert resp.json()["source_filter"] == {"column": saved, "op": "eq", "value": "x"}
    doc = _run(resp.json()["id"])
    assert sorted(r[0] for r in _pg(cfg, f'SELECT id FROM "{dst_t}"')) == [1, 2, 3, 4]
    audit = (doc.get("reconciliation") or {}).get("source_filter_audit") or {}
    assert audit.get("measured") is True and audit.get("rows_outside_filter") == 0, audit


@pytest.mark.parametrize("literal", ["2026-12-01 00:00:10", "2026-12-01T02:00:10+02:00"])
def test_a_timestamptz_filter_writes_what_postgres_selects(world, literal):
    """Review round 4 (tstz): the audit compares instants, whatever offset the literal carries."""
    cfg, tag, _src_table, dropped = world
    src_t, dst_t = f"d442_tz_src_{tag}", f"d442_tz_dst_{tag}"
    dropped += [("pg", src_t), ("pg", dst_t)]
    _pg(cfg, f'CREATE TABLE "{src_t}" (id INTEGER PRIMARY KEY, ts TIMESTAMPTZ NOT NULL)')
    _pg(cfg, f'INSERT INTO "{src_t}" VALUES (%s, %s)', [(i, f"2026-12-01 00:00:{i:02d}+00") for i in range(1, 31)])
    expected = _pg(cfg, f"""SELECT count(*) FROM "{src_t}" WHERE ts >= '{literal}'""")[0][0]
    src, dst = _connector("TZ S", "pg"), _connector("TZ D", "pg")
    maps = [{"source": "id", "target": "id", "confidence": 1.0, "target_type": "INTEGER",
             "assignment_strategy": "identity_passthrough"},
            {"source": "ts", "target": "ts", "confidence": 1.0, "target_type": "TIMESTAMPTZ",
             "assignment_strategy": "identity_passthrough"}]
    body = {"name": f"tz {dst_t}", "source_connector_id": src.id, "source_table": src_t,
            "dest_connector_id": dst.id, "dest_table": dst_t, "interval": "daily",
            "sync_mode": "upsert", "primary_key": "id", "enabled": True,
            "mappings": maps, "source_filter": {"column": "ts", "op": "gte", "value": literal}}
    resp = _client().post("/schedules/", json=body)
    assert resp.status_code == 201, resp.text
    doc = _run(resp.json()["id"])
    assert _pg(cfg, f'SELECT count(*) FROM "{dst_t}"')[0][0] == expected == 21
    audit = (doc.get("reconciliation") or {}).get("source_filter_audit") or {}
    assert audit.get("measured") is True and audit.get("rows_outside_filter") == 0, audit


@pytest.mark.parametrize("op", ["is_null", "eq"])
def test_a_pg_run_whose_filter_names_a_missing_column_is_refused_by_name(world, monkeypatch, op):
    """Review round 6: ``regoin`` (a typo of ``region``) saved while the catalog was
    unreachable compared every row against NULL; ``is_null`` copied the whole table,
    "Row fidelity verified". The run is refused by name before anything is written."""
    import services.upsert_key_door as door
    from services import schedule_runner

    cfg, tag, src_table, dropped = world
    dest_table = f"d442_typo_{tag}"
    dropped.append(("pg", dest_table))
    monkeypatch.setattr(door, "read_source_catalog", lambda *a, **k: None)
    spec = {"column": "regoin", "op": op, **({"value": "x"} if op == "eq" else {})}
    src, dst = _connector("TY S", "pg"), _connector("TY D", "pg")
    resp = _client().post("/schedules/", json={
        "name": f"typo {dest_table}", "source_connector_id": src.id, "source_table": src_table,
        "dest_connector_id": dst.id, "dest_table": dest_table, "interval": "daily",
        "sync_mode": "upsert", "primary_key": "id", "enabled": True,
        "mappings": _mappings("pg"), "source_filter": spec,
    })
    assert resp.status_code == 201, resp.text
    doc = _wait(schedule_runner._run_schedule(resp.json()["id"], manual=True))
    error = str(doc.get("error") or "")
    assert doc.get("status") == "failed" and "Filter column 'regoin' does not exist in the source" in error, error
    assert "Nothing was written" in error
    assert not _pg(cfg, f"SELECT 1 FROM information_schema.tables WHERE table_name = '{dest_table}'")


def test_a_pg_run_whose_filter_folds_onto_two_case_twins_names_both(world, monkeypatch):
    """Review round 7 LOW: ``Code`` saved while the catalog was unreachable, on a table
    with ``code`` and ``"CODE"``, was refused at run time as "does not exist"."""
    import services.upsert_key_door as door
    from services import schedule_runner

    cfg, tag, _src_table, dropped = world
    src_t, dst_t = _twin_table(cfg, tag, dropped)
    monkeypatch.setattr(door, "read_source_catalog", lambda *a, **k: None)
    src, dst = _connector("CS S", "pg"), _connector("CS D", "pg")
    resp = _client().post("/schedules/", json=_twin_body(src, dst, src_t, dst_t, "Code"))
    assert resp.status_code == 201, resp.text
    doc = _wait(schedule_runner._run_schedule(resp.json()["id"], manual=True))
    error = str(doc.get("error") or "")
    assert doc.get("status") == "failed", doc.get("status")
    assert "Filter column 'Code' matches 2 columns of the source that differ only in letter case" in error, error
    assert "(code, CODE)" in error and "does not exist" not in error and "Nothing was written" in error
    assert not _pg(cfg, f"SELECT 1 FROM information_schema.tables WHERE table_name = '{dst_t}'")


@pytest.mark.parametrize("catalog", ["read", "unreachable"])
def test_a_pg_multi_stream_schedule_whose_second_stream_lacks_the_filter_column(world, monkeypatch, catalog):
    """Review round 7 BLOCKER: one filter, two streams, ``city`` only on the first.
    Saved with the catalog read: 422 naming the stream. Saved without it: the run
    is refused naming the stream before either stream writes."""
    import services.upsert_key_door as door
    from services import schedule_runner

    cfg, tag, src_table, dropped = world
    other = f"d442_oth_{tag}"
    dropped += [("pg", other), ("pg", src_table + "_m")]
    _pg(cfg, f'ALTER TABLE "{src_table}" ADD COLUMN city TEXT')
    _pg(cfg, f'CREATE TABLE "{other}" (id INTEGER PRIMARY KEY, name TEXT NOT NULL)')
    _pg(cfg, f"INSERT INTO \"{other}\" VALUES (1, 'o1'), (2, 'o2'), (3, 'o3')")
    if catalog == "unreachable":
        monkeypatch.setattr(door, "read_source_catalog", lambda *a, **k: None)
    maps = [{"source": c, "target": c, "confidence": 1.0, "target_type": "TEXT",
             "assignment_strategy": "identity_passthrough"} for c in ("id", "name")]
    with_city = _mappings("pg") + [{**maps[1], "source": "city", "target": "city"}]
    src, dst = _connector("MS S", "pg"), _connector("MS D", "pg")
    resp = _client().post("/schedules/", json={
        "name": f"multi {tag}", "source_connector_id": src.id, "source_table": src_table,
        "dest_connector_id": dst.id, "dest_table": src_table + "_m", "interval": "daily",
        "sync_mode": "full_refresh_overwrite", "primary_key": "id", "enabled": True,
        "mappings": with_city, "source_filter": {"column": "city", "op": "is_null"},
        "stream_contracts": [
            {"name": src_table, "primary_key": ["id"], "selected": True, "mappings": with_city},
            {"name": other, "primary_key": ["id"], "selected": True, "mappings": maps},
        ],
    })
    if catalog == "read":
        assert resp.status_code == 422, resp.text
        assert f"stream '{other}' has no column 'city' (columns it has: id, name)" in resp.text
        return
    assert resp.status_code == 201, resp.text
    doc = _wait(schedule_runner._run_schedule(resp.json()["id"], manual=True))
    error = str(doc.get("error") or "")
    assert doc.get("status") == "failed", doc.get("status")
    assert f"Filter column 'city' does not exist in stream '{other}'" in error, error
    assert "Nothing was written to any stream" in error
    # Each stream lands in its own name on the destination (here the same database):
    # nothing was dropped or rewritten.
    assert _pg(cfg, f'SELECT count(*) FROM "{src_table}"')[0][0] == 30
    assert _pg(cfg, f'SELECT count(*) FROM "{other}"')[0][0] == 3
    assert not _pg(cfg, f"SELECT 1 FROM information_schema.tables WHERE table_name = '{src_table}_m'")
