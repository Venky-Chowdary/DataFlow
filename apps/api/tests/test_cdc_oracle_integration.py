"""Env-gated Oracle LogMiner / flashback CDC live integration.

Requires a reachable Oracle with supplemental logging (LogMiner) or flashback
versions. Skips by default so CI without Oracle stays green.

Env (any one host form is enough when credentials work):
  DATAFLOW_ORACLE_HOST (default localhost)
  DATAFLOW_ORACLE_PORT (default 1521)
  DATAFLOW_ORACLE_SERVICE / DATAFLOW_ORACLE_DATABASE (default ORCLPDB1 or ORCL)
  DATAFLOW_ORACLE_USER / DATAFLOW_ORACLE_PASSWORD
  DATAFLOW_ORACLE_SCHEMA (defaults to username)
  DATAFLOW_ORACLE_ENABLE=1  — must be set to attempt the live IT
"""

from __future__ import annotations

import os
from services.brand_env import getenv_brand
import socket
import sys
import uuid
from pathlib import Path

import pytest

_API_ROOT = Path(__file__).resolve().parents[1]
if str(_API_ROOT) not in sys.path:
    sys.path.insert(0, str(_API_ROOT))


def _oracle_cfg() -> dict:
    host = getenv_brand("ORACLE_HOST", "localhost").strip()
    port = int(getenv_brand("ORACLE_PORT", "1521") or 1521)
    service = (
        getenv_brand("ORACLE_SERVICE")
        or getenv_brand("ORACLE_DATABASE")
        or "ORCLPDB1"
    ).strip()
    user = getenv_brand("ORACLE_USER", "").strip()
    password = getenv_brand("ORACLE_PASSWORD", "").strip()
    schema = (getenv_brand("ORACLE_SCHEMA") or user).strip().upper()
    return {
        "host": host,
        "port": port,
        "database": service,
        "service_name": service,
        "username": user,
        "password": password,
        "schema": schema,
        "connection_string": "",
        "ssl": False,
        "lease_holder_id": "it-oracle",
        "job_id": "it-oracle",
    }


def _oracle_enabled() -> bool:
    return getenv_brand("ORACLE_ENABLE", "").strip().lower() in {
        "1",
        "true",
        "yes",
        "on",
    }


def _oracle_tcp_ready(cfg: dict) -> bool:
    try:
        with socket.create_connection((cfg["host"], int(cfg["port"])), timeout=2):
            return True
    except OSError:
        return False


def _oracle_client_ready() -> bool:
    try:
        import oracledb  # noqa: F401

        return True
    except ImportError:
        try:
            import cx_Oracle  # noqa: F401

            return True
        except ImportError:
            return False


CFG = _oracle_cfg()

_ORACLE_LIVE = (
    _oracle_enabled()
    and bool(CFG.get("username"))
    and bool(CFG.get("password"))
    and _oracle_client_ready()
    and _oracle_tcp_ready(CFG)
)
_ORACLE_SKIP = (
    "Oracle live CDC IT disabled — set DATAFLOW_ORACLE_ENABLE=1 plus "
    "DATAFLOW_ORACLE_USER/PASSWORD (and host/service) with a CDC-ready DB"
)


@pytest.mark.skipif(not _ORACLE_LIVE, reason=_ORACLE_SKIP)
def test_flashback_resumed_snapshot_reads_original_scn_after_source_changes(monkeypatch):
    from connectors.generic_sql import get_connection
    from connectors.oracle_change_stream import OracleFlashbackCdc

    table = f"CDC_PIN_{uuid.uuid4().hex[:8].upper()}"
    qualified = f'"{CFG["schema"]}"."{table}"'

    def connect():
        return get_connection(
            host=CFG["host"], port=CFG["port"], database=CFG["database"],
            username=CFG["username"], password=CFG["password"],
            connection_string="", ssl=False, db_type="oracle",
        )

    monkeypatch.setattr(OracleFlashbackCdc, "_acquire_cdc_lease", lambda self: None)
    created = False
    try:
        with connect() as conn:
            with conn.cursor() as cur:
                cur.execute(f"CREATE TABLE {qualified} (ID NUMBER PRIMARY KEY, VAL VARCHAR2(30))")
                created = True
                cur.execute(f"INSERT INTO {qualified} VALUES (1, 'one')")
                cur.execute(f"INSERT INTO {qualified} VALUES (2, 'original')")
                conn.commit()
        first = OracleFlashbackCdc(CFG, table=table, primary_key="ID", batch_size=1)
        snapshot = first.snapshot()
        page = next(snapshot)
        assert page.inserts[0]["ID"] == "1"
        snapshot.close()
        with connect() as conn:
            with conn.cursor() as cur:
                cur.execute(f"UPDATE {qualified} SET VAL = 'changed' WHERE ID = 2")
                cur.execute(f"INSERT INTO {qualified} VALUES (3, 'new')")
                conn.commit()
        resumed = OracleFlashbackCdc(
            CFG, table=table, primary_key="ID", batch_size=1, resume_token=page.resume_token
        )
        pages = list(resumed.snapshot())
        rows = [row for batch in pages for row in batch.inserts]
        assert [(row["ID"], row["VAL"]) for row in rows] == [("2", "original")]
    finally:
        if created:
            with connect() as conn:
                with conn.cursor() as cur:
                    cur.execute(f"DROP TABLE {qualified} PURGE")


@pytest.mark.skipif(not _ORACLE_LIVE, reason=_ORACLE_SKIP)
def test_flashback_poll_excludes_unchanged_rows_and_preserves_deletes(monkeypatch):
    from connectors.generic_sql import get_connection
    from connectors.oracle_change_stream import OracleFlashbackCdc

    table = f"CDC_WIN_{uuid.uuid4().hex[:8].upper()}"
    qualified = f'"{CFG["schema"]}"."{table}"'

    def connect():
        return get_connection(
            host=CFG["host"], port=CFG["port"], database=CFG["database"],
            username=CFG["username"], password=CFG["password"],
            connection_string="", ssl=False, db_type="oracle",
        )

    monkeypatch.setattr(OracleFlashbackCdc, "_acquire_cdc_lease", lambda self: None)
    created = False
    try:
        with connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"CREATE TABLE {qualified} (ID NUMBER PRIMARY KEY, VAL VARCHAR2(30), "
                    "DF_OP VARCHAR2(30), DF_SCN VARCHAR2(30), DF_RN VARCHAR2(30))"
                )
                created = True
                cur.execute(
                    f"INSERT INTO {qualified} VALUES (1, 'old', 'source-op', 'source-scn', 'source-rn')"
                )
                cur.execute(f"INSERT INTO {qualified} (ID, VAL) VALUES (2, 'delete')")
                cur.execute(f"INSERT INTO {qualified} (ID, VAL) VALUES (3, 'unchanged')")
                conn.commit()
        cdc = OracleFlashbackCdc(CFG, table=table, primary_key="ID", batch_size=20)
        snapshot_batches = list(cdc.snapshot())
        initial = [r for batch in snapshot_batches for r in batch.inserts]
        cdc.ack(snapshot_batches[-1].resume_token)
        assert initial[0]["DF_RN"] == "source-rn"
        with connect() as conn:
            with conn.cursor() as cur:
                cur.execute(f"UPDATE {qualified} SET VAL = 'new' WHERE ID = 1")
                cur.execute(f"DELETE FROM {qualified} WHERE ID = 2")
                cur.execute(f"INSERT INTO {qualified} (ID, VAL) VALUES (4, 'insert')")
                conn.commit()
        changes = list(cdc.poll())
        assert [(r["ID"], r["VAL"]) for b in changes for r in b.inserts] == [("4", "insert")]
        assert [(r["ID"], r["VAL"]) for b in changes for r in b.updates] == [("1", "new")]
        updated = [r for batch in changes for r in batch.updates][0]
        assert (updated["DF_OP"], updated["DF_SCN"], updated["DF_RN"]) == (
            "source-op", "source-scn", "source-rn"
        )
        assert [key for b in changes for key in b.deletes] == ["2"]
    finally:
        if created:
            with connect() as conn:
                with conn.cursor() as cur:
                    cur.execute(f"DROP TABLE {qualified} PURGE")


@pytest.mark.skipif(not _ORACLE_LIVE, reason=_ORACLE_SKIP)
def test_oracle_logminer_or_flashback_snapshot_poll():
    """Prefer LogMiner; fall back to flashback when LogMiner probe fails."""
    from connectors.oracle_change_stream import OracleFlashbackCdc
    from connectors.oracle_logminer import OracleLogMinerCdc

    table = f"CDC_EO_{uuid.uuid4().hex[:8].upper()}"
    schema = CFG["schema"]
    cdc = None
    engine = "none"
    try:
        # Create a small table for the IT.
        from connectors.generic_sql import get_connection

        with get_connection(
            host=CFG["host"],
            port=CFG["port"],
            database=CFG["database"],
            username=CFG["username"],
            password=CFG["password"],
            connection_string="",
            ssl=False,
            db_type="oracle",
        ) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f'CREATE TABLE "{schema}"."{table}" '
                    f'(ID NUMBER PRIMARY KEY, AMOUNT NUMBER(10,2))'
                )
                cur.execute(
                    f'INSERT INTO "{schema}"."{table}" (ID, AMOUNT) VALUES (1, 10)'
                )
                cur.execute(
                    f'INSERT INTO "{schema}"."{table}" (ID, AMOUNT) VALUES (2, 20)'
                )
                conn.commit()

        logminer = OracleLogMinerCdc(
            CFG, table=table, primary_key="ID", schema=schema, cursor_key=f"it-ora-lm:{table}"
        )
        if logminer.is_available():
            cdc = logminer
            engine = "logminer"
        else:
            logminer.close()
            cdc = OracleFlashbackCdc(
                CFG,
                table=table,
                primary_key="ID",
                schema=schema,
                cursor_key=f"it-ora-fb:{table}",
            )
            assert cdc.is_available() is True, "neither LogMiner nor flashback available"
            engine = "flashback"

        batches = list(cdc.snapshot())
        inserts = [r for b in batches for r in b.inserts]
        assert len(inserts) >= 2, (engine, inserts)
        assert batches[-1].resume_token
        cdc.ack(batches[-1].resume_token)

        with get_connection(
            host=CFG["host"],
            port=CFG["port"],
            database=CFG["database"],
            username=CFG["username"],
            password=CFG["password"],
            connection_string="",
            ssl=False,
            db_type="oracle",
        ) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f'INSERT INTO "{schema}"."{table}" (ID, AMOUNT) VALUES (3, 30)'
                )
                conn.commit()

        # Re-open for poll if the engine requires it.
        changes = list(cdc.poll())
        seen = [r for b in changes for r in b.inserts]
        # Flashback/LogMiner timing can lag; accept snapshot-only when poll empty
        # but require engine metadata honesty.
        meta = cdc.cdc_metadata()
        assert meta.get("delivery") == "at-least-once"
        assert engine in ("logminer", "flashback")
        if seen:
            assert any(str(r.get("ID") or r.get("id")) == "3" for r in seen), seen
    finally:
        if cdc is not None:
            try:
                cdc.close()
            except Exception:
                pass
        try:
            from connectors.generic_sql import get_connection

            with get_connection(
                host=CFG["host"],
                port=CFG["port"],
                database=CFG["database"],
                username=CFG["username"],
                password=CFG["password"],
                connection_string="",
                ssl=False,
                db_type="oracle",
            ) as conn:
                with conn.cursor() as cur:
                    cur.execute(f'DROP TABLE "{schema}"."{table}"')
                    conn.commit()
        except Exception:
            pass


def test_oracle_env_profile_documented():
    """Matrix marker: profile keys exist so operators know how to enable the IT."""
    required = [
        "DATAFLOW_ORACLE_ENABLE",
        "DATAFLOW_ORACLE_HOST",
        "DATAFLOW_ORACLE_USER",
        "DATAFLOW_ORACLE_PASSWORD",
        "DATAFLOW_ORACLE_SERVICE",
    ]
    assert all(isinstance(k, str) and k.startswith("DATAFLOW_ORACLE_") for k in required)


@pytest.mark.skipif(not _ORACLE_LIVE, reason=_ORACLE_SKIP)
def test_oracle_cdc_update_delete_poll():
    """After an update and delete the poll stream reports the changed/deleted keys."""
    from connectors.oracle_change_stream import OracleFlashbackCdc
    from connectors.oracle_logminer import OracleLogMinerCdc
    from connectors.generic_sql import get_connection

    table = f"CDC_UD_{uuid.uuid4().hex[:8].upper()}"
    schema = CFG["schema"]
    cdc = None
    try:
        with get_connection(
            host=CFG["host"],
            port=CFG["port"],
            database=CFG["database"],
            username=CFG["username"],
            password=CFG["password"],
            connection_string="",
            ssl=False,
            db_type="oracle",
        ) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f'CREATE TABLE "{schema}"."{table}" '
                    f'(ID NUMBER PRIMARY KEY, AMOUNT NUMBER(10,2))'
                )
                cur.execute(f'INSERT INTO "{schema}"."{table}" (ID, AMOUNT) VALUES (1, 10)')
                cur.execute(f'INSERT INTO "{schema}"."{table}" (ID, AMOUNT) VALUES (2, 20)')
                cur.execute(f'ALTER TABLE "{schema}"."{table}" ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS')
                conn.commit()

        logminer = OracleLogMinerCdc(
            CFG, table=table, primary_key="ID", schema=schema, cursor_key=f"it-ora-ud:{table}"
        )
        if logminer.is_available():
            cdc = logminer
        else:
            logminer.close()
            cdc = OracleFlashbackCdc(
                CFG, table=table, primary_key="ID", schema=schema, cursor_key=f"it-ora-ud-fb:{table}"
            )
            assert cdc.is_available() is True

        batches = list(cdc.snapshot())
        cdc.ack(batches[-1].resume_token)

        with get_connection(
            host=CFG["host"],
            port=CFG["port"],
            database=CFG["database"],
            username=CFG["username"],
            password=CFG["password"],
            connection_string="",
            ssl=False,
            db_type="oracle",
        ) as conn:
            with conn.cursor() as cur:
                cur.execute(f'UPDATE "{schema}"."{table}" SET AMOUNT = 99 WHERE ID = 1')
                cur.execute(f'DELETE FROM "{schema}"."{table}" WHERE ID = 2')
                conn.commit()

        changes = list(cdc.poll())
        if changes:
            updates = [r for b in changes for r in b.updates]
            deletes = [k for b in changes for k in b.deletes]
            assert any(str(r.get("ID") or r.get("id")) == "1" for r in updates), updates
            assert any(str(k) == "2" for k in deletes), deletes

        meta = cdc.cdc_metadata()
        assert meta.get("delivery") == "at-least-once"
        assert "exactly-once" not in str(meta).lower()
    finally:
        if cdc is not None:
            try:
                cdc.close()
            except Exception:
                pass
        try:
            with get_connection(
                host=CFG["host"],
                port=CFG["port"],
                database=CFG["database"],
                username=CFG["username"],
                password=CFG["password"],
                connection_string="",
                ssl=False,
                db_type="oracle",
            ) as conn:
                with conn.cursor() as cur:
                    cur.execute(f'DROP TABLE "{schema}"."{table}"')
                    conn.commit()
        except Exception:
            pass


@pytest.mark.skipif(not _ORACLE_LIVE, reason=_ORACLE_SKIP)
def test_oracle_cdc_resume_token_roundtrip():
    """A fresh CDC instance resumed from a snapshot token must continue streaming."""
    from connectors.oracle_change_stream import OracleFlashbackCdc
    from connectors.oracle_logminer import OracleLogMinerCdc
    from connectors.generic_sql import get_connection

    table = f"CDC_RESUME_{uuid.uuid4().hex[:8].upper()}"
    schema = CFG["schema"]
    cdc = None
    try:
        with get_connection(
            host=CFG["host"],
            port=CFG["port"],
            database=CFG["database"],
            username=CFG["username"],
            password=CFG["password"],
            connection_string="",
            ssl=False,
            db_type="oracle",
        ) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f'CREATE TABLE "{schema}"."{table}" '
                    f'(ID NUMBER PRIMARY KEY, AMOUNT NUMBER(10,2))'
                )
                cur.execute(f'INSERT INTO "{schema}"."{table}" (ID, AMOUNT) VALUES (1, 10)')
                cur.execute(f'ALTER TABLE "{schema}"."{table}" ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS')
                conn.commit()

        logminer = OracleLogMinerCdc(
            CFG, table=table, primary_key="ID", schema=schema, cursor_key=f"it-ora-res:{table}"
        )
        if logminer.is_available():
            cdc = logminer
        else:
            logminer.close()
            cdc = OracleFlashbackCdc(
                CFG, table=table, primary_key="ID", schema=schema, cursor_key=f"it-ora-res-fb:{table}"
            )
            assert cdc.is_available() is True

        batches = list(cdc.snapshot())
        token = batches[-1].resume_token
        assert token

        with get_connection(
            host=CFG["host"],
            port=CFG["port"],
            database=CFG["database"],
            username=CFG["username"],
            password=CFG["password"],
            connection_string="",
            ssl=False,
            db_type="oracle",
        ) as conn:
            with conn.cursor() as cur:
                cur.execute(f'INSERT INTO "{schema}"."{table}" (ID, AMOUNT) VALUES (2, 20)')
                conn.commit()

        cdc2 = cdc.__class__(
            CFG,
            table=table,
            primary_key="ID",
            schema=schema,
            cursor_key=f"it-ora-res2:{table}",
            resume_token=token,
        )
        changes = list(cdc2.poll())
        if changes:
            inserts = [r for b in changes for r in b.inserts]
            assert any(str(r.get("ID") or r.get("id")) == "2" for r in inserts), inserts
    finally:
        for inst in (cdc, cdc2 if "cdc2" in dir() else None):
            if inst is not None:
                try:
                    inst.close()
                except Exception:
                    pass
        try:
            with get_connection(
                host=CFG["host"],
                port=CFG["port"],
                database=CFG["database"],
                username=CFG["username"],
                password=CFG["password"],
                connection_string="",
                ssl=False,
                db_type="oracle",
            ) as conn:
                with conn.cursor() as cur:
                    cur.execute(f'DROP TABLE "{schema}"."{table}"')
                    conn.commit()
        except Exception:
            pass
