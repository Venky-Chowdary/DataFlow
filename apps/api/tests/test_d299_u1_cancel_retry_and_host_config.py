"""Repro for P0 DW-D299 (cancel vs per-row fallback) and DW-U1 (host-config options).

D299: drives the real per-row fallback writers into SQLite with the real
job-store cancel probe (``cancel_check_for`` over ``MemoryMongoDBService``),
the normalized-child per-row fallback in ``writer_common``, and the REST
retry route while the cancelled job's writer is still alive in-process.

U1: a corpus of refused / allowed connection settings judged at save
(``connector_save_refusal``), test (``server_side_dsn_refusal`` as the /test
route calls it, plus the HTTP route with the network disabled) and dial
(``check_guarded`` on the arguments SQLAlchemy hands the driver).
"""

from __future__ import annotations

import sqlite3
from types import SimpleNamespace

import pytest

# ----------------------------------------------------------------------------- D299


def _job_probe(cancel_at_rows: int, seen: dict):
    """The product's job-store probe; 'presses cancel' once ``cancel_at_rows`` committed."""
    from services.cancel_check import cancel_check_for
    from services.mongodb_service import MemoryMongoDBService

    mongo = MemoryMongoDBService()
    job_id = mongo.create_transfer_job({"_id": "d299-repro", "status": "running"})
    real = cancel_check_for(mongo, job_id)

    def probe(rows_written=None):
        seen.setdefault("polls", []).append(rows_written)
        if rows_written is not None and rows_written >= cancel_at_rows and "cancelled_at" not in seen:
            seen["cancelled_at"] = rows_written
            mongo.request_job_cancel(job_id)
        real(rows_written)

    return probe


@pytest.mark.parametrize("write_mode", ["upsert", "insert"])
def test_d299_generic_sql_per_row_fallback_stops_within_one_row(tmp_path, monkeypatch, write_mode):
    import connectors.generic_sql as gs
    from services.cancel_check import set_cancel_probe
    from services.error_handling import TransferCancelled

    monkeypatch.setenv("DATAFLOW_CONFINE_LOCAL_FILES", "0")
    db = tmp_path / "d299.db"
    with sqlite3.connect(db) as c:
        # id 1 poisons the batch -> the writer falls back to one commit per row.
        c.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, CHECK (id <> 1))")
    seen: dict = {}
    set_cancel_probe(_job_probe(5, seen))
    try:
        with pytest.raises(TransferCancelled) as caught:
            gs.write_mapped_rows(
                host="", port=0, database=str(db), username="", password="",
                schema="", connection_string="", ssl=False, type="sqlite",
                table_name="t", headers=["id", "name"],
                data_rows=[[str(i), f"n{i}"] for i in range(1, 41)],
                mappings=[{"source": "id", "target": "id"}, {"source": "name", "target": "name"}],
                column_types={"id": "INTEGER", "name": "TEXT"},
                create_table=False, write_mode=write_mode,
                conflict_columns=["id"] if write_mode == "upsert" else None,
                error_policy="quarantine",
            )
    finally:
        set_cancel_probe(None)
    count = sqlite3.connect(db).execute("SELECT COUNT(*) FROM t").fetchone()[0]
    # AC-1: flat within one row of the cancel; AC-2 (writer level): reported == actual.
    assert seen.get("cancelled_at") == 5, seen
    assert count <= seen["cancelled_at"] + 1, (count, seen["cancelled_at"])
    assert caught.value.rows_written == count, (caught.value.rows_written, count)


def _one_child_batch(monkeypatch, rows):
    """Feed flush_normalized_child_batches one ready child batch (the write loop is under test)."""
    import services.structural_array as sa_mod

    monkeypatch.setattr(sa_mod, "array_strategy_gate_issues", lambda *a, **k: [])
    monkeypatch.setattr(
        sa_mod,
        "build_normalized_child_batches",
        lambda *a, **k: (
            [{"child_table": "kids", "columns": ["pid", "ord", "v"], "ddl_types": ["TEXT", "INTEGER", "TEXT"],
              "rows": rows, "parent_key_count": 1}],
            [],
        ),
    )


def test_d299_child_table_per_row_fallback_checks_cancel_cursor_path(tmp_path, monkeypatch):
    """writer_common.flush_normalized_child_batches: executemany fails -> per-row loop.

    The job is already cancelled when the fallback starts; the loop must stop
    before writing (AC-1), and the count it reports must equal the table (AC-2).
    """
    from connectors.writer_common import flush_normalized_child_batches
    from services.cancel_check import set_cancel_probe
    from services.error_handling import TransferCancelled

    db = sqlite3.connect(tmp_path / "kids.db")
    db.execute("CREATE TABLE kids (pid TEXT, ord INTEGER, v TEXT, UNIQUE (pid, ord))")
    rows = [("p", i, f"v{i}") for i in range(10)] + [("p", 3, "dup")]  # the dup fails executemany
    _one_child_batch(monkeypatch, rows)

    def cancelled(rows_written=None):
        raise TransferCancelled("cancelled", rows_written=rows_written)

    set_cancel_probe(cancelled)
    try:
        try:
            out = flush_normalized_child_batches(
                headers=["id"], data_rows=[["p"]], mappings=[], dest_db="sqlite",
                create_table=False, cursor=db.cursor(), quote='"', placeholder="?",
            )
        except TransferCancelled:
            out = None
    finally:
        set_cancel_probe(None)
    actual = db.execute("SELECT COUNT(*) FROM kids").fetchone()[0]
    assert out is None, f"per-row fallback ignored cancel: wrote {actual} rows, returned {out}"


def test_d299_child_table_per_row_path_reports_true_count(tmp_path, monkeypatch):
    """R9: a duplicate skipped by the per-row fallback must not be reported as written."""
    from connectors.writer_common import flush_normalized_child_batches

    db = sqlite3.connect(tmp_path / "kids.db")
    db.execute("CREATE TABLE kids (pid TEXT, ord INTEGER, v TEXT, UNIQUE (pid, ord))")
    rows = [("p", i, f"v{i}") for i in range(10)] + [("p", 3, "dup")]
    _one_child_batch(monkeypatch, rows)
    out = flush_normalized_child_batches(
        headers=["id"], data_rows=[["p"]], mappings=[], dest_db="sqlite",
        create_table=False, cursor=db.cursor(), quote='"', placeholder="?",
    )
    actual = db.execute("SELECT COUNT(*) FROM kids").fetchone()[0]
    assert out["rows_written"] == actual, (out["rows_written"], actual)


def test_d299_child_table_sa_conn_path_checks_cancel(monkeypatch):
    """The sa_conn branch generic_sql uses (SQL Server / any SQLAlchemy destination) is always per-row."""
    import sqlalchemy as sa

    from connectors.writer_common import flush_normalized_child_batches
    from services.cancel_check import set_cancel_probe
    from services.error_handling import TransferCancelled

    engine = sa.create_engine("sqlite://")
    rows = [("p", i, f"v{i}") for i in range(10)]
    _one_child_batch(monkeypatch, rows)

    def cancelled(rows_written=None):
        raise TransferCancelled("cancelled", rows_written=rows_written)

    with engine.connect() as conn:
        conn.execute(sa.text("CREATE TABLE kids (pid TEXT, ord INTEGER, v TEXT)"))
        set_cancel_probe(cancelled)
        try:
            try:
                out = flush_normalized_child_batches(
                    headers=["id"], data_rows=[["p"]], mappings=[], dest_db="sqlite",
                    create_table=False, sa_conn=conn, quote='"', placeholder="%s",
                )
            except TransferCancelled:
                out = None
        finally:
            set_cancel_probe(None)
        actual = conn.execute(sa.text("SELECT COUNT(*) FROM kids")).scalar()
    assert out is None, f"sa_conn per-row loop ignored cancel: wrote {actual} rows, returned {out}"


@pytest.fixture()
def client(tmp_path, monkeypatch):
    from tests import r4_route_harness as h

    h.isolate(tmp_path, monkeypatch)
    from fastapi.testclient import TestClient
    from src.main import app

    with TestClient(app, raise_server_exceptions=False) as c:
        yield c


def test_d299_retry_refused_while_cancelled_jobs_writer_is_alive(client, monkeypatch):
    """Edge: retry_job must not start while a writer is alive.

    cancel_job flips status to 'cancelled' at once; the worker is still in the
    per-row loop (registered in ``transfer_scheduler.local_job_ids()``).
    """
    import services.mongodb_service as mongo_mod
    import src.transfer.background as bg
    from services import transfer_scheduler

    started: list[str] = []
    monkeypatch.setattr(bg, "run_transfer_async", lambda job_id, *a, **k: started.append(job_id))
    store = mongo_mod.get_mongodb_service()
    payload = {
        "source": {"kind": "database", "format": "postgresql", "host": "pg.example.com", "port": 5432,
                   "database": "app", "username": "u", "password": "p", "table": "q23_big"},
        "destination": {"kind": "database", "format": "sqlserver", "host": "ms.example.com", "port": 1433,
                        "database": "app", "username": "u", "password": "p", "table": "q23_big"},
        "sync_mode": "incremental_upsert",
        "upsert_key": ["id"],
    }
    job_id = store.create_transfer_job({"_id": "d299-alive", "status": "running", "transfer_request": payload})
    store.update_job_status(job_id, "cancelled", records_processed=120, operator_command=True)
    transfer_scheduler.mark_local_run(job_id)  # the old writer is still running
    try:
        assert job_id in transfer_scheduler.local_job_ids()
        resp = client.post(f"/api/v1/connectors/jobs/{job_id}/retry")
    finally:
        transfer_scheduler.unmark_local_run(job_id)
    assert resp.status_code == 409 and not started, (resp.status_code, resp.text[:400], started)


# ----------------------------------------------------------------------------- U1

_BASE = {"name": "c", "host": "db.example.com", "port": 5432, "database": "app", "username": "u"}
PG = SimpleNamespace(name="postgresql", driver="psycopg2")
MS = SimpleNamespace(name="mssql", driver="pyodbc")

#: (id, connector fields, dial form) -- dial form is a SQLAlchemy URL, or (dialect, cargs, cparams).
REFUSED = [
    ("pg-url-service", {"type": "postgresql", "connection_string": "postgresql://u:p@db.example.com/app?service=prod"},
     "postgresql+psycopg2://u:p@db.example.com/app?service=prod"),
    ("pg-url-servicefile", {"type": "postgresql", "connection_string": "postgresql://u:p@db.example.com/app?servicefile=/etc/s"},
     (PG, (), {"host": "db.example.com", "servicefile": "/etc/s"})),
    ("pg-url-passfile", {"type": "postgresql", "connection_string": "postgresql://u:p@db.example.com/app?passfile=/etc/p"},
     (PG, (), {"host": "db.example.com", "passfile": "/etc/p"})),
    ("pg-url-sslkey-path", {"type": "postgresql", "connection_string": "postgresql://u:p@db.example.com/app?sslkey=/etc/k.pem"},
     (PG, (), {"host": "db.example.com", "sslkey": "/etc/k.pem"})),
    ("pg-url-pct-encoded", {"type": "postgresql", "connection_string": "postgresql://u:p@db.example.com/app?serv%69ce=prod"},
     "postgresql+psycopg2://u:p@db.example.com/app?serv%69ce=prod"),
    ("pg-kw-service", {"type": "postgresql", "connection_string": "host=db.example.com SERVICE=prod"},
     (PG, (), {"dsn": "host=db.example.com service=prod"})),
    ("pg-kw-after-escaped-quote", {"type": "postgresql", "connection_string": "host=db password='a\\\\' service=prod"},
     (PG, (), {"dsn": "host=db password='a\\\\' service=prod"})),
    ("pg-extra-service", {"type": "postgresql", "extra": {"service": "prod"}},
     (PG, (), {"host": "db.example.com", "service": "prod"})),
    ("pg-extra-connect-args", {"type": "postgresql", "extra": {"connect_args": {"service": "prod"}}},
     (PG, (), {"host": "db.example.com", "service": "prod"})),
    ("pg-generic-dsn-conninfo", {"type": "postgresql", "connection_string": "postgresql://db.example.com/app?dsn=host%3Ddb%20service%3Dprod"},
     (PG, (), {"dsn": "host=db service=prod"})),
    ("odbc-driver-path", {"type": "sqlserver", "connection_string": "Driver={/tmp/x.so};Server=db.example.com;Database=app"},
     (MS, ("Driver={/tmp/x.so};Server=db.example.com;Database=app",), {})),
    ("odbc-url-driver-path", {"type": "sqlserver", "connection_string": "mssql+pyodbc://u:p@db.example.com/app?driver=/tmp/x.so"},
     "mssql+pyodbc://u:p@db.example.com/app?driver=/tmp/x.so"),
    ("odbc-dsn", {"type": "sqlserver", "connection_string": "DSN=prod;UID=sa"}, (MS, ("DSN=prod;UID=sa",), {})),
    ("odbc-url-host-as-dsn", {"type": "sqlserver", "connection_string": "mssql+pyodbc://u:p@prod_dsn"},
     "mssql+pyodbc://u:p@prod_dsn"),
    ("odbc-filedsn", {"type": "sqlserver", "connection_string": "FILEDSN=/tmp/a.dsn"}, (MS, ("FILEDSN=/tmp/a.dsn",), {})),
    ("odbc-brace-escape-then-dsn", {"type": "sqlserver",
     "connection_string": "Driver={ODBC Driver 18 for SQL Server};Server=db;Database=app;PWD={a}}};DSN=x"},
     (MS, ("Driver={ODBC Driver 18 for SQL Server};Server=db;Database=app;PWD={a}}};DSN=x",), {})),
    ("odbc-extra-odbc-connect-pct", {"type": "sqlserver", "extra": {"odbc_connect": "DSN%3Dprod%3BUID%3Dsa"}},
     "mssql+pyodbc:///?odbc_connect=DSN%3Dprod"),
    ("odbc-extra-odbc-connect-dbl-pct", {"type": "sqlserver", "extra": {"odbc_connect": "DSN%253Dprod"}},
     "mssql+pyodbc:///?odbc_connect=DSN%253Dprod"),
]

ALLOWED = [
    ("pw-field", {"type": "postgresql", "password": "service=prod"},
     (PG, (), {"host": "db.example.com", "password": "service=prod"})),
    ("pw-libpq-quoted", {"type": "postgresql", "connection_string": "host=db.example.com password='x service=prod'"},
     (PG, (), {"dsn": "host=db.example.com password='x service=prod'"})),
    ("pw-libpq-backslash-quote", {"type": "postgresql", "connection_string": "host=db password='a\\' service=prod'"},
     (PG, (), {"dsn": "host=db password='a\\' service=prod'"})),
    ("pw-odbc-brace-escape", {"type": "sqlserver",
     "connection_string": "Driver={ODBC Driver 18 for SQL Server};Server=db;Database=app;PWD={a}};DSN=x}"},
     (MS, ("Driver={ODBC Driver 18 for SQL Server};Server=db;Database=app;PWD={a}};DSN=x}",), {})),
    ("pw-odbc-url-connect-brace-escape", {"type": "sqlserver", "extra": {"odbc_connect":
     "Driver%3D%7BODBC+Driver+18+for+SQL+Server%7D%3BServer%3Ddb%3BDatabase%3Dapp%3BPWD%3D%7Ba%7D%7D%3BDSN%3Dx%7D"}},
     "mssql+pyodbc:///?odbc_connect=Driver%3D%7BODBC+Driver+18+for+SQL+Server%7D%3BServer%3Ddb%3BDatabase%3Dapp"
     "%3BPWD%3D%7Ba%7D%7D%3BDSN%3Dx%7D"),
    ("pw-url-pct-encoded", {"type": "postgresql", "connection_string": "postgresql://u:p%3Fservice%3Dx@db.example.com/app"},
     "postgresql+psycopg2://u:p%3Fservice%3Dx@db.example.com/app"),
    ("pw-url-userinfo-raw", {"type": "postgresql", "connection_string": "postgresql://u:service=x@db.example.com/app"},
     "postgresql+psycopg2://u:service=x@db.example.com/app"),
    ("extra-description", {"type": "postgresql", "extra": {"description": "uses service=prod naming"}},
     (PG, (), {"host": "db.example.com"})),
    ("extra-notes-dsn", {"type": "postgresql", "extra": {"notes": "DSN=prod is the old name"}},
     (PG, (), {"host": "db.example.com"})),
    ("extra-sslrootcert-system", {"type": "postgresql", "extra": {"sslrootcert": "system"}},
     (PG, (), {"host": "db.example.com", "sslrootcert": "system"})),
    ("kw-sslrootcert-system", {"type": "postgresql", "connection_string": "host=db.example.com sslrootcert=system"},
     (PG, (), {"dsn": "host=db.example.com sslrootcert=system"})),
    ("extra-options-search-path", {"type": "postgresql", "extra": {"options": "-c search_path=app"}},
     (PG, (), {"host": "db.example.com", "options": "-c search_path=app"})),
    ("extra-options-mentions-service", {"type": "postgresql", "extra": {"options": "-c application_name=service=prod"}},
     (PG, (), {"host": "db.example.com", "options": "-c application_name=service=prod"})),
    ("extra-application-name", {"type": "postgresql", "extra": {"application_name": "service=prod"}},
     (PG, (), {"host": "db.example.com", "application_name": "service=prod"})),
]


@pytest.fixture(autouse=True)
def _odbc_driver_installed(monkeypatch):
    """No driver manager here: pin the installed list so only security rules decide."""
    import connectors.host_config_selectors as hcs

    monkeypatch.setattr(hcs, "installed_odbc_drivers", lambda: frozenset({"ODBC Driver 18 for SQL Server"}))


def _save(fields: dict) -> str:
    from services.connector_save_policy import connector_save_refusal

    refused = connector_save_refusal(dict(_BASE, **fields))
    return str(refused) if refused else ""


def _test(fields: dict) -> str:
    from services.connector_store import server_side_dsn_refusal

    return server_side_dsn_refusal(fields.get("connection_string"), fields.get("host", _BASE["host"]),
                                   fields.get("extra"))


def _dial(form) -> str:
    from connectors.host_config_selectors import HostConfigRefused, check_guarded

    if isinstance(form, str):
        from sqlalchemy.engine import make_url

        url = make_url(form)
        dialect = url.get_dialect()()
        cargs, cparams = dialect.create_connect_args(url)
    else:
        dialect, cargs, cparams = form
    from connectors.tls_file_options import TlsFileRefused, check_dial

    # What tls_file_options.check_guarded_dial runs for a guarded engine.
    try:
        check_dial(cparams, *cargs)
        check_guarded(dialect, cargs, cparams)
    except (HostConfigRefused, TlsFileRefused) as exc:
        return str(exc)
    return ""


@pytest.mark.parametrize("fields,dial", [pytest.param(f, d, id=i) for i, f, d in REFUSED])
def test_u1_refused_at_save_test_and_dial(fields, dial):
    assert _save(fields), "save accepted"
    assert _test(fields), "test accepted"
    assert _dial(dial), "dial accepted"


@pytest.mark.parametrize("fields,dial", [pytest.param(f, d, id=i) for i, f, d in ALLOWED])
def test_u1_allowed_at_save_test_and_dial(fields, dial):
    assert _save(fields) == "", _save(fields)[:160]
    assert _test(fields) == "", _test(fields)[:160]
    assert _dial(dial) == "", _dial(dial)[:160]


@pytest.mark.parametrize("fields", [pytest.param(f, id=i) for i, f, _ in REFUSED[:1] + REFUSED[10:11] + REFUSED[16:17]])
def test_u1_http_save_and_test_refuse_before_network(client, monkeypatch, fields):
    import socket

    import src.transfer.connector_registry as registry

    def no_network(*_a, **_k):
        raise AssertionError("network/filesystem touched before refusal")

    monkeypatch.setattr(socket, "create_connection", no_network)
    monkeypatch.setattr(socket, "getaddrinfo", no_network)
    monkeypatch.setattr(registry, "run_probe", no_network)
    body = {**_BASE, "role": "source", "password": "pw", "connection_string": "", "extra": {}, **fields}
    saved = client.post("/api/v1/connectors/saved", json=body)
    assert saved.status_code in (400, 422), (saved.status_code, saved.text[:300])
    tested = client.post("/api/v1/connectors/test", json=body)
    assert tested.status_code in (400, 422), (tested.status_code, tested.text[:300])


def test_u1_save_test_and_dial_share_one_parser(monkeypatch):
    """AC-3: every layer reaches host_config_selectors.text_refusal / mapping_refusal."""
    import connectors.host_config_selectors as hcs

    calls: list[str] = []
    real_text, real_map = hcs.text_refusal, hcs.mapping_refusal

    def text(*a, **k):
        calls.append("text")
        return real_text(*a, **k)

    def mapping(*a, **k):
        calls.append("map")
        return real_map(*a, **k)

    monkeypatch.setattr(hcs, "text_refusal", text)
    monkeypatch.setattr(hcs, "mapping_refusal", mapping)
    for layer in (lambda: _save(REFUSED[0][1]), lambda: _test(REFUSED[0][1]), lambda: _dial(REFUSED[0][2])):
        calls.clear()
        assert layer()
        assert calls, "layer did not use the shared parser"


def test_u1_legacy_second_parser_is_not_a_live_guard():
    """connector_store still carries a second hand-rolled parser (_connection_pairs);
    it must not be what any boundary consults."""
    import pathlib
    import re

    root = pathlib.Path(__file__).resolve().parents[1]
    users = []
    for path in list((root / "services").rglob("*.py")) + list((root / "src").rglob("*.py")) + list(
        (root / "connectors").rglob("*.py")
    ):
        text = path.read_text(encoding="utf-8", errors="ignore")
        for name in ("_collect_dsn_keys", "_refused_pairs", "_connection_pairs"):
            for m in re.finditer(rf"\b{name}\(", text):
                line = text[: m.start()].rsplit("\n", 1)[-1]
                if not line.lstrip().startswith("def ") and path.name != "connector_store.py":
                    users.append(f"{path.name}:{name}")
    assert users == [], users
