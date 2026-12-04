"""D422 (round 79 variant): a CDC schedule whose source emits no change log is not saved.

QA rounds 79-80: SQL Server table with CDC off, planned ``cdc_incremental`` into
PostgreSQL. ``plan_transfer`` returned ``safe_to_start=false`` with the single
blocker ``g9c_cdc_log_capture``, yet ``POST /schedules`` saved the schedule
and run 1 failed on that same blocker. The save guard (6e92818c0) judged only
what the stored definition shows (Kafka cursor, recipe, unread destination);
whether the source server emits a change log was never asked at save.

The save now asks the plan's own g9c function on the request the schedule
replays. Live engines here: PostgreSQL with ``wal_level=replica`` and MariaDB
with the binlog off are both "change log off" sources, exactly as the plan
sees them. The SQL Server leg (not running locally) answers through the run's
own reader classes with their availability probe stubbed.
"""

from __future__ import annotations

import os

import pytest

from tests.test_d422_schedule_save_enforces_plan_blockers import _blocked, _client, _world

# The CI test login (the harness's variables); each leg skips where its engine
# is absent or its change log is on (then there is no blocker to refuse).
PG = {"host": os.environ.get("PG_HOST") or "127.0.0.1", "port": int(os.environ.get("PG_PORT") or 5432),
      "database": os.environ.get("PG_DB") or "dataflow", "username": os.environ.get("PG_USER") or "dataflow",
      "password": os.environ.get("PG_PASSWORD") or "dataflow"}
MY = {"host": os.environ.get("DATAFLOW_TEST_MYSQL_HOST") or "127.0.0.1",
      "port": int(os.environ.get("DATAFLOW_TEST_MYSQL_PORT") or 3306),
      "database": os.environ.get("DATAFLOW_TEST_MYSQL_DB") or "dataflow",
      "username": os.environ.get("DATAFLOW_TEST_MYSQL_USER") or "dataflow",
      "password": os.environ.get("DATAFLOW_TEST_MYSQL_PASSWORD") or "dataflow"}
_COLS = ("id", "name")


def _pg_wal_level() -> str:
    try:
        import psycopg2

        with psycopg2.connect(host=PG["host"], port=PG["port"], dbname=PG["database"],
                              user=PG["username"], password=PG["password"],
                              connect_timeout=3) as conn, conn.cursor() as cur:
            cur.execute("CREATE TABLE IF NOT EXISTS d422c_src (id int primary key, name text)")
            cur.execute("INSERT INTO d422c_src VALUES (1, 'a') ON CONFLICT DO NOTHING")
            cur.execute("SHOW wal_level")
            return str(cur.fetchone()[0])
    except Exception:  # noqa: BLE001 - no local PostgreSQL: the leg skips
        return ""


def _mysql_log_bin() -> str:
    try:
        import pymysql

        conn = pymysql.connect(host=MY["host"], port=MY["port"], user=MY["username"],
                               password=MY["password"], database=MY["database"],
                               connect_timeout=3, autocommit=True)
        try:
            with conn.cursor() as cur:
                cur.execute("CREATE TABLE IF NOT EXISTS d422c_src (id int primary key, name varchar(20))")
                cur.execute("INSERT IGNORE INTO d422c_src VALUES (1, 'a')")
                cur.execute("SELECT @@log_bin")
                return str(cur.fetchone()[0])
        finally:
            conn.close()
    except Exception:  # noqa: BLE001 - no local MariaDB/MySQL: the leg skips
        return ""


def _maps():
    return [{"source": c, "target": c, "confidence": 1.0, "target_type": "TEXT",
             "assignment_strategy": "identity_passthrough"} for c in _COLS]


def _connector(name: str, kind: str, cfg: dict):
    from services.connector_store import create_connector

    return create_connector({"name": name, "type": kind, "role": "source", "workspace_id": "",
                             **cfg})


def _cdc_body(src, dst, dest_table: str, **extra):
    return {
        "name": f"d422c {dest_table}", "source_connector_id": src.id,
        "source_table": "d422c_src", "dest_connector_id": dst.id, "dest_table": dest_table,
        "interval": "daily", "sync_mode": "cdc_incremental", "primary_key": "id",
        "enabled": True, "mappings": _maps(), **extra,
    }


def _plan_g9c_message(source_type: str, cfg: dict, table: str = "d422c_src") -> str:
    """What plan_transfer's g9c gate says for this source (the one function)."""
    from services.preflight_population import _cdc_log_capture_gates

    gates = _cdc_log_capture_gates(
        [{"name": table, "sync_mode": "cdc", "primary_key": "id", "selected": True}],
        source_type=source_type, source_config={"type": source_type, **cfg},
        source_table=table, catalog_primary_key_columns=None, mappings=_maps(),
    )
    assert gates and gates[0]["status"] == "block", gates
    return gates[0]["message"]


def test_pg_wal_replica_cdc_schedule_is_refused_naming_the_blocker(tmp_path, monkeypatch):
    if _pg_wal_level() != "replica":
        pytest.skip("needs a local PostgreSQL with wal_level=replica")
    _, dst, _ = _world(tmp_path, monkeypatch)
    from services.schedule_store import list_schedules

    pg = _connector("D422C PG", "postgresql", PG)
    before = len(list_schedules())
    err = _blocked(_client().post("/schedules/", json=_cdc_body(pg, dst, "pg_cdc")),
                   "g9c_cdc_log_capture")
    # The plan's own sentence, remedy included, so one reason reads everywhere.
    assert _plan_g9c_message("postgresql", PG) in err["message"]
    assert "wal_level" in err["message"] and "logical" in err["message"]
    assert err["message"].startswith("This schedule was not saved")
    assert len(list_schedules()) == before, "nothing may be saved"


def test_mariadb_binlog_off_cdc_schedule_is_refused(tmp_path, monkeypatch):
    if _mysql_log_bin() != "0":
        pytest.skip("needs a local MariaDB/MySQL with the binlog off")
    _, dst, _ = _world(tmp_path, monkeypatch)
    my = _connector("D422C MY", "mariadb", {**MY, "ssl": False})
    err = _blocked(_client().post("/schedules/", json=_cdc_body(my, dst, "my_cdc")),
                   "g9c_cdc_log_capture")
    assert _plan_g9c_message("mariadb", MY) in err["message"]


def test_editing_a_saved_schedule_into_cdc_on_a_log_off_source_is_refused(tmp_path, monkeypatch):
    if _pg_wal_level() != "replica":
        pytest.skip("needs a local PostgreSQL with wal_level=replica")
    _, dst, _ = _world(tmp_path, monkeypatch)
    from services.schedule_store import get_schedule

    pg = _connector("D422C PG2", "postgresql", PG)
    client = _client()
    body = _cdc_body(pg, dst, "pg_edit", sync_mode="full_refresh_overwrite")
    created = client.post("/schedules/", json=body)
    assert created.status_code == 201, created.text  # not CDC: no change log needed
    sid = created.json()["id"]
    _blocked(client.patch(f"/schedules/{sid}", json={"sync_mode": "cdc_incremental"}),
             "g9c_cdc_log_capture")
    assert get_schedule(sid).sync_mode == "full_refresh_overwrite"
    # A cadence-only edit is not refused, and does not dial the source.
    assert client.patch(f"/schedules/{sid}", json={"interval": "hourly"}).status_code == 200


def test_unreachable_source_is_a_condition_of_the_moment_and_saves(tmp_path, monkeypatch):
    """AC-2: an undecided probe (host down) never refuses; the run re-checks."""
    _, dst, _ = _world(tmp_path, monkeypatch)
    down = _connector("D422C DOWN", "postgresql", {**PG, "port": 1})
    resp = _client().post("/schedules/", json=_cdc_body(down, dst, "down_cdc"))
    assert resp.status_code == 201, resp.text


class SignedIn:
    """A SQL Server session that signed in and answers its own CDC question (CDC off)."""

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def cursor(self):
        return self

    def execute(self, sql, *args):
        self.sql = sql

    def fetchone(self):
        return (0,)

    def close(self):
        pass


def _sqlserver(monkeypatch, *, native, tracking=False, session=SignedIn):
    """Stub the run's readers' answers; ``session`` is the login they would get.

    The guard keeps a SQL Server "off" only when the server answered signed
    in (review M2), so a refusal needs ``session`` to open.
    """
    from connectors import sqlserver_cdc_native, sqlserver_change_stream

    def _login(self):
        if isinstance(session, BaseException):
            raise session
        return session()

    monkeypatch.setattr(sqlserver_cdc_native.SqlServerNativeCdc, "_conn", _login)

    def _answer(value):
        def _is_available(self):
            if isinstance(value, BaseException):
                raise value
            return value
        return _is_available

    monkeypatch.setattr(sqlserver_cdc_native.SqlServerNativeCdc, "is_available", _answer(native))
    monkeypatch.setattr(sqlserver_change_stream.SqlServerChangeTrackingCdc, "is_available",
                        _answer(tracking))
    # The catalog probe would dial SQL Server (not running here): the table exists.
    from services import schedule_source_probe

    monkeypatch.setattr(schedule_source_probe, "_bounded_exists", lambda *a, **k: True)


def test_sqlserver_cdc_off_refused_then_saved_once_cdc_is_enabled(tmp_path, monkeypatch):
    """AC-1 + AC-3 on the QA pair (SQL Server cdc_incremental -> PostgreSQL)."""
    _, dst, _ = _world(tmp_path, monkeypatch)
    from services.schedule_store import list_schedules

    ms = _connector("D422C MS", "sqlserver", {"host": "127.0.0.1", "port": 1433,
                                             "database": "qa", "username": "sa",
                                             "password": "x"})
    client = _client()
    _sqlserver(monkeypatch, native=False, tracking=False)
    before = len(list_schedules())
    err = _blocked(client.post("/schedules/", json=_cdc_body(ms, dst, "ms_cdc")),
                   "g9c_cdc_log_capture")
    assert "change log is off" in err["message"], err["message"]
    assert len(list_schedules()) == before
    # AC-3: CDC enabled on the table later -> the same save is accepted.
    _sqlserver(monkeypatch, native=True)
    ok = client.post("/schedules/", json=_cdc_body(ms, dst, "ms_cdc"))
    assert ok.status_code == 201, ok.text


def test_sqlserver_connection_lost_mid_probe_saves(tmp_path, monkeypatch):
    """AC-2 / D427: a dropped connection says nothing about the change log."""
    _, dst, _ = _world(tmp_path, monkeypatch)
    ms = _connector("D422C MS2", "sqlserver", {"host": "127.0.0.1", "port": 1433,
                                              "database": "qa", "username": "sa",
                                              "password": "x"})
    lost = ConnectionError("DB-Lib error message 20047, severity 9: DBPROCESS is dead")
    _sqlserver(monkeypatch, native=lost, tracking=lost)
    resp = _client().post("/schedules/", json=_cdc_body(ms, dst, "ms_lost"))
    assert resp.status_code == 201, resp.text


def test_mcp_and_gitops_store_path_refuses_the_same_blocker(tmp_path, monkeypatch):
    _, dst, _ = _world(tmp_path, monkeypatch)
    from services.schedule_mapping_contract import SchedulePlanBlocked
    from services.schedule_store import create_schedule

    ms = _connector("D422C MS3", "sqlserver", {"host": "127.0.0.1", "port": 1433,
                                              "database": "qa", "username": "sa",
                                              "password": "x"})
    _sqlserver(monkeypatch, native=False)
    with pytest.raises(SchedulePlanBlocked) as refused:
        create_schedule(_cdc_body(ms, dst, "ms_store"), refuse_unrunnable_mappings=True)
    assert refused.value.extra["blocker_id"] == "g9c_cdc_log_capture"
