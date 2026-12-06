"""D331 / D439 — filtered and DATE-keyed upserts are verified over the rows the plan defined.

D331 (QA W5b PG -> SQL Server, W5d PG -> PG, R77-R80 on 4871b969941b): upsert
on the composite key ``(id, d)`` with ``source_filter d is_not_null`` and a
recipe said "transform proof unverifiable - 29 of 29 keys do not hold the
recipe output ... 0 proven" over a destination the box found exact.
Root cause: the proof keyed its expected rows by the re-read's literal text.
The re-read decodes numbers and zoneless timestamps only, so a DATE key stayed
'2026-01-05' while the destination's date canonicalizes to
'2026-01-05T00:00:00' (and so does the write-time pin): no destination row
matched an expected key. Keys are now spelled by their declared type on every
side (declared text keys stay literal). The same mismatch also left a DATE-keyed
route unable to name a wrong value: a wrong write was only "unverifiable".

D439 (QA C23 SQL Server -> SQL Server, R76-R78): an upsert with
``payload hash_pii``, ``long_txt omit`` and ``source_filter qty is_not_null``
re-run into the table it wrote FAILED "L4/L5 localized: row id='30' is among
the source rows this run compared but not on the destination ... column
aggregates differ" and restored the table, over a destination that was exact.
Root cause: the verification ladder's source re-read ignored the declared
source_filter (the transform proof already applied it). The re-read now reads
the filter's columns and keeps only the rows the filter keeps, with the
writer's evaluator.

Legs: live PostgreSQL -> PostgreSQL and MariaDB -> PostgreSQL.
"""

from __future__ import annotations

import os
import uuid
from typing import Any, Callable

import pytest

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")

import src.transfer.engine as engine_mod  # noqa: E402

pytestmark = pytest.mark.timeout(900)

COLS = ["id", "d", "name", "note", "qty", "amount", "flag", "ts", "updated_at", "payload", "long_txt"]


@pytest.fixture()
def store(tmp_path, monkeypatch):
    from tests.test_property2_golden_path_never_blocked import _FakeMongo

    import services.sync_cursor as sc

    fake = _FakeMongo()
    monkeypatch.setattr(engine_mod, "get_mongodb_service", lambda: fake)
    monkeypatch.setattr(sc, "STORE_PATH", tmp_path / "sync_cursors.json")
    monkeypatch.setattr(sc, "_mongo_cursors", lambda: None)
    monkeypatch.setenv("DATAFLOW_PII_HASH_KEY", "test-pii-key")
    return fake


def _seed(exec_: Callable[..., Any], table: str, *, mysql: bool = False) -> None:
    """The QA 30-row seed: id 30 is all-NULL; ids 4 and 5 have no qty."""
    exec_(
        f"CREATE TABLE {table} (id INT NOT NULL, d DATE, name VARCHAR(40), note VARCHAR(40), qty INT, "
        f"amount DECIMAL(12,2), flag {'TINYINT(1)' if mysql else 'BOOLEAN'}, ts {'DATETIME(6)' if mysql else 'TIMESTAMP'}, "
        f"updated_at {'DATETIME' if mysql else 'TIMESTAMP'}, payload VARCHAR(200), long_txt TEXT)"
    )
    for i in range(1, 30):
        exec_(
            f"INSERT INTO {table} VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            (i, f"2026-01-{i:02d}", f"  Name{i} ", f"note {i}", None if i in (4, 5) else i * 10,
             f"{i}.25", i % 2 == 0, f"2026-01-01 10:{i:02d}:00.123456", f"2026-01-01 11:{i:02d}:00",
             f'{{"k": {i}}}', "x" * 300),
        )
    exec_(f"INSERT INTO {table} (id) VALUES (30)")


def _request(source: Any, dest: Any, *, key: list[str], source_filter: dict, recipe: bool, pii: bool) -> Any:
    from services.column_transform_chain import compile_column_chains, split_column_transforms
    from services.shape_models import ShapeRecipe
    from src.transfer.models import TransferRequest

    mappings = []
    for c in COLS:
        m = {"source": c, "target": c, "approved": True, "confidence": 0.99}
        if pii and c == "payload":
            m.update(transform="hash_pii", transform_override=True)
        if pii and c == "long_txt":
            m.update(transform="omit", transform_override=True)
        mappings.append(m)
    kw: dict[str, Any] = {}
    if recipe:
        singles, chains = split_column_transforms({"name": ["trim", "lower"], "note": "upper"})
        shape, refusal = compile_column_chains(chains, COLS)
        assert not refusal, refusal
        for m in mappings:
            if m["source"] in singles:
                m.update(transform=singles[m["source"]], transform_override=True)
        kw = dict(shape_recipe=shape, approved_shape_recipe_hash=ShapeRecipe.parse(shape).recipe_hash)
    return TransferRequest(
        source=source, destination=dest, mappings=mappings, sync_mode="upsert",
        validation_mode="strict", source_filter=source_filter,
        stream_contracts=[{"name": source.table, "primary_key": key, "sync_mode": "upsert", "selected": True}],
        **kw,
    )


def _run(store: Any, request: Any) -> Any:
    from src.transfer.engine import UniversalTransferEngine

    job_id = "d331" + uuid.uuid4().hex[:16]
    store.update_job_status(job_id, "pending", transfer_request={})
    return UniversalTransferEngine().execute_tracked(request, job_id)


def _pg_ids(table: str) -> list[int]:
    from tests.c3_live_helpers import pg_sql

    return [r[0] for r in pg_sql(f'SELECT id FROM public."{table}" ORDER BY id', fetch=True)]


def _need_pg() -> None:
    from tests.helpers.live_env import pg_up

    if not pg_up():
        pytest.skip("live PostgreSQL not available")


@pytest.fixture()
def pg_tables():
    from tests.c3_live_helpers import pg_sql

    _need_pg()
    src, dst = f"d331s_{uuid.uuid4().hex[:8]}", f"d331d_{uuid.uuid4().hex[:8]}"
    yield src, dst
    pg_sql(f'DROP TABLE IF EXISTS public."{src}"')
    pg_sql(f'DROP TABLE IF EXISTS public."{dst}"')
    pg_sql(f'DROP FUNCTION IF EXISTS public."{dst}_wrong"() CASCADE')


# --- D331 ------------------------------------------------------------------------


def _w5d(store: Any, src: str, dst: str) -> Any:
    from tests.c3_live_helpers import pg_endpoint

    return _run(store, _request(pg_endpoint(src), pg_endpoint(dst), key=["id", "d"],
                                source_filter={"column": "d", "op": "is_not_null"}, recipe=True, pii=False))


def test_pg_date_keyed_filtered_upsert_proves_its_transforms_on_every_run(store, pg_tables):
    from tests.c3_live_helpers import pg_sql

    src, dst = pg_tables
    _seed(pg_sql, src)
    for n in (1, 2):  # W5d, then its re-run W5dr2
        result = _w5d(store, src, dst)
        assert result.success, f"run {n}: {result.error}"
        proof = (result.reconciliation or {}).get("transform_applied") or {}
        assert proof.get("status") == "verified", f"run {n}: {proof}"
        assert proof.get("rows") == 29, proof
        assert "unverifiable" not in str((result.reconciliation or {}).get("message")), result.reconciliation
        assert _pg_ids(dst) == list(range(1, 30))


def test_pg_date_keyed_upsert_with_a_wrong_write_fails_and_names_the_key(store, pg_tables):
    """The same key spelling makes a wrong value provable: it fails, naming the step."""
    from tests.c3_live_helpers import pg_sql

    src, dst = pg_tables
    _seed(pg_sql, src)
    assert _w5d(store, src, dst).success
    pg_sql(
        f'CREATE FUNCTION public."{dst}_wrong"() RETURNS trigger AS $$ '
        "BEGIN IF NEW.id = 7 THEN NEW.name := 'WRONG'; END IF; RETURN NEW; END $$ LANGUAGE plpgsql"
    )
    pg_sql(f'CREATE TRIGGER wrong BEFORE INSERT OR UPDATE ON public."{dst}" FOR EACH ROW '
           f'EXECUTE FUNCTION public."{dst}_wrong"()')
    result = _w5d(store, src, dst)
    proof = (result.reconciliation or {}).get("transform_applied") or {}
    assert proof.get("status") == "failed", proof
    assert not result.success
    assert "name" in str(result.error).lower(), result.error


# --- D439 ------------------------------------------------------------------------


_QTY_NOT_NULL = {"column": "qty", "op": "is_not_null"}


def _assert_c23(result: Any, n: int, ids: list[int]) -> str:
    assert result.success, f"run {n}: {result.error}"
    assert ids == [i for i in range(1, 30) if i not in (4, 5)], ids
    return str((result.reconciliation or {}).get("verification_verdict") or "")


def test_pg_filtered_pii_upsert_rerun_stays_green(store, pg_tables):
    from tests.c3_live_helpers import pg_endpoint, pg_sql

    src, dst = pg_tables
    _seed(pg_sql, src)
    req = lambda: _request(pg_endpoint(src), pg_endpoint(dst), key=["id"],  # noqa: E731
                           source_filter=_QTY_NOT_NULL, recipe=False, pii=True)
    first = _assert_c23(_run(store, req()), 1, _pg_ids(dst))
    second = _assert_c23(_run(store, req()), 2, _pg_ids(dst))
    assert first == second == "verified"  # AC-4: the same verdict twice


def test_pg_filtered_upsert_rerun_with_a_real_divergence_still_fails_by_key(store, pg_tables):
    """AC-3: a key the filter keeps that lands wrong is still reported."""
    from tests.c3_live_helpers import pg_endpoint, pg_sql

    src, dst = pg_tables
    _seed(pg_sql, src)
    req = lambda: _request(pg_endpoint(src), pg_endpoint(dst), key=["id"],  # noqa: E731
                           source_filter=_QTY_NOT_NULL, recipe=False, pii=True)
    assert _run(store, req()).success
    pg_sql(
        f'CREATE FUNCTION public."{dst}_wrong"() RETURNS trigger AS $$ '
        "BEGIN IF NEW.id = 7 THEN NEW.note := 'WRONG'; END IF; RETURN NEW; END $$ LANGUAGE plpgsql"
    )
    pg_sql(f'CREATE TRIGGER wrong BEFORE INSERT OR UPDATE ON public."{dst}" FOR EACH ROW '
           f'EXECUTE FUNCTION public."{dst}_wrong"()')
    result = _run(store, req())
    assert not result.success, "a wrong value on a key the filter keeps passed"
    assert "7" in str(result.error) and "note" in str(result.error), result.error


def test_mariadb_to_pg_filtered_pii_upsert_rerun_stays_green(store, pg_tables):
    from tests.c3_live_helpers import mysql_endpoint, mysql_sql, pg_endpoint
    from tests.helpers.live_env import mysql_up

    if not mysql_up():
        pytest.skip("live MySQL/MariaDB not available")
    _src, dst = pg_tables
    src = f"d439m_{uuid.uuid4().hex[:8]}"
    _seed(mysql_sql, src, mysql=True)
    try:
        req = lambda: _request(mysql_endpoint(src), pg_endpoint(dst), key=["id"],  # noqa: E731
                               source_filter=_QTY_NOT_NULL, recipe=False, pii=True)
        first = _assert_c23(_run(store, req()), 1, _pg_ids(dst))
        second = _assert_c23(_run(store, req()), 2, _pg_ids(dst))
        assert first == second == "verified"
    finally:
        mysql_sql(f"DROP TABLE IF EXISTS `{src}`")
