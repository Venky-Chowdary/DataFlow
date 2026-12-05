"""D285 AC-2 (pgvector): a failed overwrite leaves the table exactly as it was.

The pgvector overwrite dropped the live table on an autocommit connection
before the first row was judged, and the writer commits once per call: a run
that failed on its second call left the first call's rows in a new table and
the previous table was gone. The overwrite now copies the rows into
``<table>__df_bak`` and empties the live table in one transaction
(``connectors.pgvector_overwrite_set_aside``); the live table itself stays.
A failed run puts the rows back in one transaction, a committed one drops the
copy.

Real engine in process (SQLite source, ``execute_tracked``) against a real
PostgreSQL with the pgvector extension (``PGHOST``/``PGPORT``/``PGUSER``/
``PGPASSWORD``/``PGDATABASE``, as in the D209 tests); skipped without one.
"""

from __future__ import annotations

import os
import socket
import sqlite3
import uuid
from pathlib import Path

import pytest

psycopg2 = pytest.importorskip("psycopg2")

PG = {
    "host": os.environ.get("PGHOST") or "127.0.0.1",
    "port": int(os.environ.get("PGPORT") or 5432),
    "user": os.environ.get("PGUSER") or "dataflow",
    "password": os.environ.get("PGPASSWORD") or "dataflow",
    "dbname": os.environ.get("PGDATABASE") or "dataflow",
}
T = "d285_pgv_live"
BAK = f"{T}__df_bak"


def _connect():
    try:
        socket.create_connection((PG["host"], PG["port"]), timeout=1).close()
    except OSError:
        pytest.skip(f"PostgreSQL not reachable on {PG['host']}:{PG['port']}")
    try:
        conn = psycopg2.connect(connect_timeout=3, **PG)
    except psycopg2.Error as exc:  # environmental: wrong credentials on this host
        pytest.skip(f"PostgreSQL login failed: {exc}")
    conn.autocommit = True
    return conn


def _q(statement: str, params=None) -> list[tuple]:
    conn = _connect()
    try:
        with conn.cursor() as cur:
            cur.execute(statement, params)
            return cur.fetchall() if cur.description else []
    finally:
        conn.close()


LAYOUT = {"name": "table"}


@pytest.fixture(autouse=True, params=["table", "document"])
def _pgvector(monkeypatch, request):
    LAYOUT["name"] = request.param
    conn = _connect()
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_available_extensions WHERE name = 'vector'")
        if not cur.fetchone():
            conn.close()
            pytest.skip("pgvector extension is not installed on this PostgreSQL")
        cur.execute("CREATE EXTENSION IF NOT EXISTS vector")
        for name in (T, BAK, f"{T}__keep"):
            cur.execute(f'DROP TABLE IF EXISTS "{name}" CASCADE')
    conn.close()
    monkeypatch.setenv("DATAFLOW_JOB_STORE", "memory")
    monkeypatch.setenv("DATAFLOW_DISABLE_OBJECT_STORE", "1")
    monkeypatch.setenv("DATAFLOW_EGRESS_ALLOWLIST", "127.0.0.0/8,::1/128")
    # A failed typed-layout run counts the table while its writer's transaction
    # still holds the lock; keep that wait short (it ends in a logged timeout).
    monkeypatch.setenv("DATAFLOW_DEST_LOCK_WAIT_SECONDS", "5")
    import src.transfer.stream as stream_mod

    monkeypatch.setattr(stream_mod, "CHUNK_SIZE", 40)  # several writer calls, each commits
    yield
    for name in (T, BAK, f"{T}__keep"):
        _q(f'DROP TABLE IF EXISTS "{name}" CASCADE')


def _source(path: Path, ids, tag: str = "label") -> None:
    conn = sqlite3.connect(str(path))
    with conn:
        conn.execute("DROP TABLE IF EXISTS items")
        conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT, qty INTEGER)")
        conn.executemany("INSERT INTO items VALUES (?, ?, ?)", [(i, f"{tag} {i}", i * 10) for i in ids])
    conn.close()


def _run(monkeypatch, src: Path, *, sync_mode: str = "full_refresh_overwrite"):
    from tests.test_property2_golden_path_never_blocked import _FakeMongo
    import src.transfer.engine as engine_mod
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import EndpointConfig, TransferRequest

    class _Mongo(_FakeMongo):
        def update_job_fields(self, *a, **k):
            return None

    monkeypatch.setattr(engine_mod, "get_mongodb_service", lambda: _Mongo())
    req = TransferRequest(
        source=EndpointConfig(kind="database", format="sqlite", database=str(src), table="items"),
        destination=EndpointConfig(
            kind="database", format="pgvector", host=PG["host"], port=PG["port"],
            database=PG["dbname"], username=PG["user"], password=PG["password"], table=T,
            extra={"embedding_model": "hash/32", "vector_layout": LAYOUT["name"]},
        ),
        sync_mode=sync_mode, validation_mode="strict",
        # Plan-time "overwrite empties the embedding column" is a separate
        # preflight story; this file proves the write path.
        skip_preflight=True,
    )
    return UniversalTransferEngine().execute_tracked(req, "job" + uuid.uuid4().hex[:8])


def _fail_second_writer_call(monkeypatch) -> list[int]:
    """The typed layout writes through the PostgreSQL writer, the document one through pgvector's."""
    import connectors.pgvector_writer as pgvector_writer
    import connectors.postgresql_writer as postgresql_writer

    calls: list[int] = []
    for module in (pgvector_writer, postgresql_writer):
        def flaky(*args, _real=module.write_mapped_rows, **kwargs):
            calls.append(len(kwargs.get("data_rows") or []))
            if len(calls) == 2:
                raise RuntimeError("injected pgvector write failure")
            return _real(*args, **kwargs)

        monkeypatch.setattr(module, "write_mapped_rows", flaky)
    return calls


def _state() -> dict:
    return {
        "rows": _q(f'SELECT t::text FROM "{T}" t ORDER BY 1'),
        "columns": _q(
            "SELECT column_name, data_type, udt_name FROM information_schema.columns "
            "WHERE table_schema = 'public' AND table_name = %s ORDER BY ordinal_position", (T,)),
        "indexes": _q("SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = 'public' "
                      "AND tablename = %s ORDER BY 1", (T,)),
        "comment": _q("SELECT obj_description(to_regclass(%s), 'pg_class')", (f"public.{T}",)),
        "oid": _q("SELECT to_regclass(%s)::oid", (f"public.{T}",)),
    }


def _ids() -> list[int]:
    column = "id" if LAYOUT["name"] == "table" else "source_id"
    return [int(r[0]) for r in _q(f'SELECT DISTINCT {column}::text::int FROM "{T}" ORDER BY 1')]


def _seed(monkeypatch, tmp_path) -> tuple[Path, dict]:
    src = tmp_path / "src.db"
    _source(src, range(1, 6), "old")
    first = _run(monkeypatch, src)
    assert first.success, first.error
    _q(f'CREATE INDEX d285_pgv_extra ON "{T}" (id)')  # the operator's own index
    _q(f'COMMENT ON TABLE "{T}" IS %s', ("operator note",))
    before = _state()
    assert _ids() == [1, 2, 3, 4, 5] and "old 1" in before["rows"][0][0]
    return src, before


def test_pgvector_overwrite_failing_mid_run_leaves_the_table_exactly_as_it_was(monkeypatch, tmp_path):
    src, before = _seed(monkeypatch, tmp_path)
    _source(src, range(1, 151))
    calls = _fail_second_writer_call(monkeypatch)
    res = _run(monkeypatch, src)
    assert len(calls) == 2  # the first call committed 40 rows into the replacement
    assert not res.success
    assert "injected pgvector write failure" in str(res.error)
    assert _state() == before  # the same table (oid), rows, vectors, indexes and comment
    assert not _q("SELECT to_regclass(%s)", (f"public.{BAK}",))[0][0]


def test_pgvector_overwrite_success_is_exactly_the_new_data(monkeypatch, tmp_path):
    src, before = _seed(monkeypatch, tmp_path)
    _source(src, [10, 11, 12])
    res = _run(monkeypatch, src)
    assert res.success, res.error
    after = _state()
    assert _ids() == [10, 11, 12] and all("label 1" in r[0] for r in after["rows"])
    assert after["oid"] == before["oid"]  # emptied in place, as the overwrite always did
    assert after["indexes"] == before["indexes"] and after["comment"] == before["comment"]
    assert not _q("SELECT to_regclass(%s)", (f"public.{BAK}",))[0][0]


def _document_layout_only():
    if LAYOUT["name"] != "document":
        pytest.skip("the typed layout empties and loads in one PostgreSQL transaction: no backup")


def _cfg() -> dict:
    return {"host": PG["host"], "port": PG["port"], "database": PG["dbname"],
            "username": PG["user"], "password": PG["password"]}


def test_pgvector_crash_leftover_is_refused_with_both_kept_then_put_back_by_the_operator(monkeypatch, tmp_path):
    """M2: a complete backup next to the live table is never settled automatically (as SQL)."""
    _document_layout_only()
    src, before = _seed(monkeypatch, tmp_path)
    _source(src, range(1, 151))
    with monkeypatch.context() as m:
        import src.transfer.engine as engine_mod

        m.setattr(engine_mod, "_settle_overwrite_backup", lambda *a, **k: None)
        _fail_second_writer_call(m)
        crashed = _run(monkeypatch, src)
    assert not crashed.success
    assert _q("SELECT to_regclass(%s)", (f"public.{BAK}",))[0][0]  # left behind by the "crash"
    torn = _state()
    _source(src, [30, 31])
    again = _run(monkeypatch, src)
    assert not again.success
    assert f"backup {BAK} from an earlier overwrite is still present next to {T}" in str(again.error)
    assert f"DROP TABLE {BAK}" in str(again.error)
    assert _state() == torn  # refused before anything was changed
    from connectors.pgvector_overwrite_set_aside import _Pgvector

    _Pgvector().restore(_cfg(), T, BAK, "public")  # the message's "go back" path
    assert _state() == before
    ok = _run(monkeypatch, src)
    assert ok.success, ok.error
    assert _ids() == [30, 31]
    assert not _q("SELECT to_regclass(%s)", (f"public.{BAK}",))[0][0]


def test_pgvector_backup_whose_live_table_is_gone_is_refused_never_restored(monkeypatch, tmp_path):
    """F4: the user may have dropped the table on purpose; its old rows never come back unasked."""
    _document_layout_only()
    src, before = _seed(monkeypatch, tmp_path)
    from connectors.pgvector_overwrite_set_aside import _Pgvector
    from connectors.table_manager import OverwriteRefused

    assert _Pgvector().retire(_cfg(), T, "public") == BAK
    held = _q(f'SELECT t::text FROM "{BAK}" t ORDER BY 1')
    _q(f'DROP TABLE "{T}"')
    with pytest.raises(OverwriteRefused, match="is gone") as refused:
        _Pgvector().retire(_cfg(), T, "public")
    assert f"DROP TABLE {BAK}" in str(refused.value)
    assert not _q("SELECT to_regclass(%s)", (f"public.{T}",))[0][0]
    assert _q(f'SELECT t::text FROM "{BAK}" t ORDER BY 1') == held


def test_pgvector_table_with_the_backup_name_that_is_not_ours_refuses_the_overwrite(monkeypatch, tmp_path):
    _document_layout_only()
    src, before = _seed(monkeypatch, tmp_path)
    _q(f'CREATE TABLE "{BAK}" (x int)')
    _q(f'INSERT INTO "{BAK}" VALUES (7)')
    _source(src, [10])
    res = _run(monkeypatch, src)
    assert not res.success
    assert "already exists and is not an overwrite backup" in str(res.error)
    assert _state() == before and _q(f'SELECT x FROM "{BAK}"') == [(7,)]


def test_pgvector_table_above_the_backup_limit_is_refused_before_anything_changes(monkeypatch, tmp_path):
    _document_layout_only()
    src, before = _seed(monkeypatch, tmp_path)
    monkeypatch.setenv("DATAFLOW_VECTOR_OVERWRITE_BACKUP_MAX_OBJECTS", "4")
    _source(src, [10])
    res = _run(monkeypatch, src)
    assert not res.success
    assert "refused before anything was changed" in str(res.error)
    assert "holds 5 row(s), and an overwrite keeps a copy of at most 4" in str(res.error)
    assert "DATAFLOW_" not in str(res.error)
    assert _state() == before and not _q("SELECT to_regclass(%s)", (f"public.{BAK}",))[0][0]


def test_pgvector_append_is_unaffected(monkeypatch, tmp_path):
    src, before = _seed(monkeypatch, tmp_path)
    _source(src, [6, 7])
    res = _run(monkeypatch, src, sync_mode="full_refresh_append")
    assert res.success, res.error
    after = _state()
    assert _ids() == [1, 2, 3, 4, 5, 6, 7]
    assert after["oid"] == before["oid"] and set(before["rows"]) <= set(after["rows"])
    assert not _q("SELECT to_regclass(%s)", (f"public.{BAK}",))[0][0]


# ------------------------------------------------- round-2 review (M3, M2, H3)


def _role(prefix: str, *grants: str) -> dict:
    """A throwaway login role (its password is random per test)."""
    name, secret = f"{prefix}_{uuid.uuid4().hex[:6]}", uuid.uuid4().hex
    try:
        _q(f"CREATE ROLE {name} LOGIN PASSWORD %s", (secret,))
    except Exception as exc:  # noqa: BLE001 - needs a login that may create roles
        pytest.skip(f"cannot create a test role: {exc}")
    _q(f'GRANT CONNECT ON DATABASE "{PG["dbname"]}" TO {name}')
    _q(f"GRANT USAGE ON SCHEMA public TO {name}")
    _q(f'GRANT SELECT, INSERT, DELETE, TRUNCATE ON "{T}" TO {name}')
    for grant in grants:
        _q(grant.format(role=name))
    return {**_cfg(), "username": name, "password": secret, "_role": name}


def _drop_role(cfg: dict) -> None:
    _q(f"DROP OWNED BY {cfg['_role']}")
    _q(f"DROP ROLE {cfg['_role']}")


def test_pgvector_failed_overwrite_keeps_sequences_and_does_not_refire_triggers(monkeypatch, tmp_path):
    _document_layout_only()
    src, _ = _seed(monkeypatch, tmp_path)
    _q(f'ALTER TABLE "{T}" ADD COLUMN n bigserial')
    _q(f'ALTER TABLE "{T}" ADD CONSTRAINT d285_chk CHECK (chunk_index >= 0)')
    _q("CREATE TABLE IF NOT EXISTS d285_audit (label text)")
    _q("TRUNCATE d285_audit")
    _q("CREATE OR REPLACE FUNCTION d285_audit_fn() RETURNS trigger LANGUAGE plpgsql AS "
       "$$BEGIN INSERT INTO d285_audit VALUES (NEW.content); RETURN NEW; END$$")
    _q(f'CREATE TRIGGER d285_audit_trg AFTER INSERT ON "{T}" FOR EACH ROW EXECUTE FUNCTION d285_audit_fn()')
    before = _state()
    _source(src, range(1, 151))
    _fail_second_writer_call(monkeypatch)
    try:
        res = _run(monkeypatch, src)
        assert not res.success
        assert _state() == before
        # the restored rows are put back, not inserted anew: the audit trigger saw none of them
        assert _q("SELECT count(*) FROM d285_audit WHERE label LIKE 'old%%'")[0][0] == 0
        assert _q("SELECT tgenabled FROM pg_trigger WHERE tgname = 'd285_audit_trg'") == [("O",)]
        # no RESTART IDENTITY: the sequence continues past the restored rows
        assert _q(f"SELECT nextval(pg_get_serial_sequence('public.{T}', 'n'))")[0][0] == 6
    finally:
        _q(f'DROP TRIGGER IF EXISTS d285_audit_trg ON "{T}"')
        _q("DROP TABLE IF EXISTS d285_audit")


def test_pgvector_login_without_create_on_the_schema_is_refused_before_anything_changes(monkeypatch, tmp_path):
    _document_layout_only()
    _seed(monkeypatch, tmp_path)
    before = _state()
    cfg = _role("d285_nocreate", "REVOKE CREATE ON SCHEMA public FROM {role}")
    from connectors.pgvector_overwrite_set_aside import _Pgvector
    from connectors.table_manager import OverwriteRefused

    try:
        with pytest.raises(OverwriteRefused, match="no CREATE privilege on schema 'public'"):
            _Pgvector().retire(cfg, T, "public")
        assert _state() == before
    finally:
        _drop_role(cfg)


def test_pgvector_row_level_security_hiding_rows_is_refused_before_anything_changes(monkeypatch, tmp_path):
    _document_layout_only()
    _seed(monkeypatch, tmp_path)
    cfg = _role("d285_rls", "GRANT CREATE ON SCHEMA public TO {role}")
    _q(f'ALTER TABLE "{T}" ENABLE ROW LEVEL SECURITY')
    _q(f"CREATE POLICY d285_some ON \"{T}\" FOR ALL TO {cfg['_role']} USING (source_id::text < '3')")
    before = _state()
    from connectors.pgvector_overwrite_set_aside import _Pgvector
    from connectors.table_manager import OverwriteRefused

    try:
        with pytest.raises(OverwriteRefused, match="row-level security"):
            _Pgvector().retire(cfg, T, "public")
        assert _state() == before
        assert not _q("SELECT to_regclass(%s)", (f"public.{BAK}",))[0][0]
    finally:
        _drop_role(cfg)


def test_pgvector_triggers_the_login_cannot_suspend_are_refused_before_anything_changes(monkeypatch, tmp_path):
    _document_layout_only()
    _seed(monkeypatch, tmp_path)
    _q("CREATE OR REPLACE FUNCTION d285_noop() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RETURN NEW; END$$")
    _q(f'CREATE TRIGGER d285_noop_trg BEFORE INSERT ON "{T}" FOR EACH ROW EXECUTE FUNCTION d285_noop()')
    cfg = _role("d285_trg", "GRANT CREATE ON SCHEMA public TO {role}")
    before = _state()
    from connectors.pgvector_overwrite_set_aside import _Pgvector
    from connectors.table_manager import OverwriteRefused

    try:
        with pytest.raises(OverwriteRefused, match="triggers this login cannot suspend"):
            _Pgvector().retire(cfg, T, "public")
        assert _state() == before
    finally:
        _drop_role(cfg)


def test_pgvector_backup_changed_after_it_was_taken_is_never_restored(monkeypatch, tmp_path):
    _document_layout_only()
    _seed(monkeypatch, tmp_path)
    from connectors.pgvector_overwrite_set_aside import _Pgvector
    from connectors.table_manager import TableDropError

    assert _Pgvector().retire(_cfg(), T, "public") == BAK
    _q(f"UPDATE \"{BAK}\" SET content = 'TAMPERED' WHERE source_id::text = '1'")
    held = _q(f'SELECT t::text FROM "{BAK}" t ORDER BY 1')
    with pytest.raises(TableDropError, match="no longer matches the rows recorded"):
        _Pgvector().restore(_cfg(), T, BAK, "public")
    assert _q(f'SELECT t::text FROM "{BAK}" t ORDER BY 1') == held
    assert _q(f'SELECT count(*) FROM "{T}"') == [(0,)]


def test_pgvector_second_overwrite_refuses_while_the_backup_owner_runs(monkeypatch, tmp_path):
    _document_layout_only()
    _, before = _seed(monkeypatch, tmp_path)
    import services.cancel_check as cancel_check
    from connectors.pgvector_overwrite_set_aside import _Pgvector
    from connectors.table_manager import OverwriteRefused

    class _Jobs:
        def get_job(self, job_id):
            return {"status": "running"} if job_id == "job_a" else None

    monkeypatch.setattr(cancel_check, "active_job_store", lambda: (_Jobs(), "job_a"))
    assert _Pgvector().retire(_cfg(), T, "public") == BAK
    monkeypatch.setattr(cancel_check, "active_job_store", lambda: (_Jobs(), "job_b"))
    with pytest.raises(OverwriteRefused, match="job job_a is overwriting it right now"):
        _Pgvector().retire(_cfg(), T, "public")
    monkeypatch.setattr(cancel_check, "active_job_store", lambda: (_Jobs(), "job_a"))
    _Pgvector().restore(_cfg(), T, BAK, "public")
    assert _state()["rows"] == before["rows"]


@pytest.mark.parametrize("mode,flag", [("", "O"), ("ALWAYS", "A"), ("REPLICA", "R")])
def test_pgvector_restore_keeps_each_trigger_firing_mode(monkeypatch, tmp_path, mode, flag):
    """F3: ENABLE ALWAYS / ENABLE REPLICA came back as plain ENABLE ('O')."""
    _document_layout_only()
    _seed(monkeypatch, tmp_path)
    _q("CREATE OR REPLACE FUNCTION d285_noop() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RETURN NEW; END$$")
    _q(f'CREATE TRIGGER d285_mode_trg BEFORE INSERT ON "{T}" FOR EACH ROW EXECUTE FUNCTION d285_noop()')
    _q(f'ALTER TABLE "{T}" ENABLE {mode} TRIGGER d285_mode_trg')
    from connectors.pgvector_overwrite_set_aside import _Pgvector

    _Pgvector().retire(_cfg(), T, "public")
    _Pgvector().restore(_cfg(), T, BAK, "public")
    assert _q("SELECT tgenabled FROM pg_trigger WHERE tgname = 'd285_mode_trg'") == [(flag,)]


def test_pgvector_owner_unconfirmed_when_the_job_store_is_down(monkeypatch, tmp_path):
    """F5: an unreadable job store is said as such, not as a running owner."""
    _document_layout_only()
    _seed(monkeypatch, tmp_path)
    import services.cancel_check as cancel_check
    from connectors.pgvector_overwrite_set_aside import _Pgvector
    from connectors.table_manager import OverwriteRefused

    class _Down:
        def get_job(self, job_id):
            raise RuntimeError("job store down")

    monkeypatch.setattr(cancel_check, "active_job_store", lambda: (_Down(), "job_a"))
    _Pgvector().retire(_cfg(), T, "public")
    monkeypatch.setattr(cancel_check, "active_job_store", lambda: (_Down(), "job_b"))
    with pytest.raises(OverwriteRefused, match="could not be read to confirm whether job job_a"):
        _Pgvector().retire(_cfg(), T, "public")


def test_pgvector_manual_recovery_steps_put_an_identity_table_back_exactly(monkeypatch, tmp_path):
    """The refusal's "go back" steps, run as written, restore GENERATED ALWAYS identity,
    trigger modes and sequences without firing the triggers."""
    _document_layout_only()
    src, _ = _seed(monkeypatch, tmp_path)
    _q(f'ALTER TABLE "{T}" ADD COLUMN n bigint GENERATED ALWAYS AS IDENTITY')
    _q("CREATE TABLE IF NOT EXISTS d285_audit (label text)")
    _q("TRUNCATE d285_audit")
    _q("CREATE OR REPLACE FUNCTION d285_audit_fn() RETURNS trigger LANGUAGE plpgsql AS "
       "$$BEGIN INSERT INTO d285_audit VALUES (NEW.content); RETURN NEW; END$$")
    _q(f'CREATE TRIGGER d285_audit_trg AFTER INSERT ON "{T}" FOR EACH ROW EXECUTE FUNCTION d285_audit_fn()')
    _q(f'ALTER TABLE "{T}" ENABLE ALWAYS TRIGGER d285_audit_trg')
    _q(f'CREATE TRIGGER d285_off_trg AFTER INSERT ON "{T}" FOR EACH ROW EXECUTE FUNCTION d285_audit_fn()')
    _q(f'ALTER TABLE "{T}" DISABLE TRIGGER d285_off_trg')  # mode D: must stay off
    before = _state()
    seq = _q(f"SELECT pg_get_serial_sequence('public.{T}', 'n')")[0][0]
    seq_before = _q(f"SELECT last_value, is_called FROM {seq}")[0]
    from connectors.pgvector_overwrite_set_aside import _ENABLE_MODE, _Pgvector

    cols = ", ".join(f'"{c[0]}"' for c in _q(
        "SELECT column_name FROM information_schema.columns WHERE table_schema = 'public' "
        "AND table_name = %s AND is_generated = 'NEVER' ORDER BY ordinal_position", (T,)))
    loaded = ", ".join(c for c in cols.split(", ") if c != '"n"')
    _Pgvector().retire(_cfg(), T, "public")  # the run then "crashes" after loading a row
    _q(f'INSERT INTO "{T}" ({loaded}) SELECT {loaded} FROM "{BAK}" LIMIT 1')
    _q("TRUNCATE d285_audit")
    _source(src, [30])
    refused = _run(monkeypatch, src)
    err = str(refused.error)
    for step in ("DISABLE TRIGGER USER", "OVERRIDING SYSTEM VALUE", "setval(",
                 "ENABLE [ALWAYS | REPLICA] TRIGGER", "leave a trigger whose noted mode was D disabled"):
        assert step in err, step
    modes = dict(_q("SELECT tgname, tgenabled FROM pg_trigger WHERE tgrelid = %s::regclass "
                    "AND NOT tgisinternal", (f"public.{T}",)))
    assert modes == {"d285_audit_trg": "A", "d285_off_trg": "D"}
    import json as _json

    record = _json.loads(_q("SELECT obj_description(%s::regclass)", (f"public.{BAK}",))[0][0]
                         .split(":", 2)[-1])
    conn = _connect()
    conn.autocommit = False
    with conn.cursor() as cur:  # the steps, in one transaction
        cur.execute(f'ALTER TABLE "{T}" DISABLE TRIGGER USER')
        cur.execute(f'DELETE FROM "{T}"')
        cur.execute(f'INSERT INTO "{T}" ({cols}) OVERRIDING SYSTEM VALUE SELECT {cols} FROM "{BAK}"')
        for name, mode in modes.items():  # in its mode; a D trigger stays disabled
            if mode != "D":
                cur.execute(f'ALTER TABLE "{T}" ENABLE {_ENABLE_MODE[mode]}TRIGGER {name}')
        for name, (value, called) in record["sequences"].items():
            cur.execute("SELECT setval(%s, %s, %s)", (name, value, called))
        cur.execute(f'DROP TABLE "{BAK}"')
    conn.commit()
    conn.close()
    try:
        assert _state()["rows"] == before["rows"]
        assert _q(f"SELECT last_value, is_called FROM {seq}")[0] == seq_before
        assert _q("SELECT tgenabled FROM pg_trigger WHERE tgname = 'd285_audit_trg'") == [("A",)]
        assert _q("SELECT tgenabled FROM pg_trigger WHERE tgname = 'd285_off_trg'") == [("D",)]
        assert _q("SELECT count(*) FROM d285_audit") == [(0,)]
    finally:
        _q(f'DROP TRIGGER IF EXISTS d285_audit_trg ON "{T}"')
        _q(f'DROP TRIGGER IF EXISTS d285_off_trg ON "{T}"')
        _q("DROP TABLE IF EXISTS d285_audit")
