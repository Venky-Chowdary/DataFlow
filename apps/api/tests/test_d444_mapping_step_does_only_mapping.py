"""D444 — plan_transfer's "mapping the source columns" step does only mapping.

QA: plan_transfer timed out at 45 s in its own "mapping the source columns
onto ..." step, which the deadline message bills to Datawrap's own work.

Measured (scratch harness, plans through a 200 ms round-trip tunnel and a
cProfile of ``run_mapping_pipeline``):

* For an Oracle destination the step opened an Oracle session to read the
  UTC pin (``oracle_destination_scope`` -> ``probe_oracle_utc_pin``): a login
  plus round trips at tunnel latency, inside a step that says it waits on
  neither system. The pin is now read in the parallel "reading destination
  table" step, and the mapping step binds what was read.
* ``map_columns`` scored every pair from scratch. 60 columns into 60: 3,541
  pair scores ran 6,852 ``is_lossy_coercion`` calls (60 distinct type pairs),
  ~7.5 s of a 9.0 s pipeline. The pure per-pair helpers are now memoised for
  one ``map_columns`` call: 800 calls, map_columns 2.9 s, pipeline 4.6 s,
  with byte-identical mappings.
"""

from __future__ import annotations

import traceback
import uuid
from typing import Any

import pytest

_TYPES = ["VARCHAR(40)", "INTEGER", "DECIMAL(12,2)", "TIMESTAMP", "TEXT", "BOOLEAN", "DATE", "JSON"]
_NAMES = [
    "cust_id", "customer_name", "email_addr", "phone_no", "created_at", "order_dt", "txn_amt",
    "qty", "unit_price", "discount_pct", "is_active", "zip", "country_cd", "notes", "payload",
]
_TARGETS = [
    "customer_id", "name", "email_address", "phone_number", "created", "order_date",
    "transaction_amount", "quantity", "price", "discount", "active", "postal_code", "country",
    "comment", "data",
]


def _wide(n: int = 60) -> tuple[list[dict], list[dict]]:
    src, tgt = [], []
    for i in range(n):
        base, other = _NAMES[i % len(_NAMES)], _TARGETS[i % len(_TARGETS)]
        sfx = "" if i < len(_NAMES) else f"_{i // len(_NAMES)}"
        src.append({"name": base + sfx, "type": _TYPES[i % len(_TYPES)],
                    "samples": [str(i), str(i + 1), str(i + 2)]})
        tgt.append({"name": other + sfx, "type": _TYPES[(i + 1) % len(_TYPES)]})
    return src, tgt


def _map(src: list[dict], tgt: list[dict]) -> list[dict]:
    from services.semantic_mapper import map_columns

    return map_columns([c["name"] for c in src], [c["name"] for c in tgt], source_schemas=src,
                       target_schemas=tgt, destination_db_type="postgresql",
                       destination_table_exists=True, source_db_type="mysql")


class _NoMemo:
    """Stands in for the memo's context variable: never open, so nothing is cached."""

    def get(self) -> None:
        return None

    def set(self, _value: Any) -> None:
        return None

    def reset(self, _token: Any) -> None:
        return None


def test_wide_map_scores_each_type_pair_once_not_each_column_pair(monkeypatch):
    import services.type_coercion as tc

    src, tgt = _wide(60)
    distinct_types = {(s["type"], t["type"]) for s in src for t in tgt}
    calls = {"n": 0}
    real = tc.is_lossy_coercion

    def counting(*a: Any, **k: Any) -> Any:
        calls["n"] += 1
        return real(*a, **k)

    monkeypatch.setattr(tc, "is_lossy_coercion", counting)
    import services.decision_kernel as dk

    monkeypatch.setattr(dk, "is_lossy_coercion", counting, raising=False)
    mapped = _map(src, tgt)
    assert mapped
    print(f"\nis_lossy_coercion calls={calls['n']} distinct type pairs={len(distinct_types)}")
    # Before: one call per helper per column pair (3,600 pairs -> ~7,000 calls).
    # Now: per distinct (type, type, source) question, a few hundred at most.
    assert calls["n"] <= 5 * len(distinct_types), (calls["n"], len(distinct_types))
    assert calls["n"] < len(src) * len(tgt), calls["n"]


def test_memo_changes_no_mapping(monkeypatch):
    import services.pair_score_memo as memo

    src, tgt = _wide(45)
    with_memo = _map(src, tgt)
    monkeypatch.setattr(memo, "_MEMO", _NoMemo())
    without_memo = _map(src, tgt)
    assert with_memo == without_memo
    assert memo.memo_size() == 0


def test_memo_lives_only_for_one_map_columns_call():
    import services.pair_score_memo as memo
    from services.semantic_mapper import _normalize, _type_aware_boost

    assert memo.memo_size() == 0
    src, tgt = _wide(8)
    _map(src, tgt)
    assert memo.memo_size() == 0  # closed with the call
    # Outside a call the helpers run as before.
    assert _normalize("CustomerID") == "customer_id"
    assert _type_aware_boost("INTEGER", "INTEGER") == 0.05


def _pg():
    from tests.helpers.live_env import pg_creds, pg_up

    if not pg_up():
        pytest.skip("PostgreSQL is not reachable")
    return pg_creds()


def test_oracle_destination_pin_is_read_with_the_destination_not_in_the_mapping_step(
    monkeypatch, tmp_path
):
    """Live PG plan whose destination is graded as Oracle by the pin scope.

    The pin probe is a destination login: it must run inside the "reading
    destination table" step (``_read_destination``), once, and the mapping
    step must bind that reading instead of opening a session of its own.
    """
    creds = _pg()
    import psycopg2

    from services import connector_store
    from services import oracle_session_scope as scope
    from src.ai.copilot import tools as tools_mod
    from src.ai.copilot.transfer_tools import plan_transfer

    probes: list[list[str]] = []

    def fake_probe(cfg: Any) -> tuple[bool, str]:
        probes.append([f.name for f in traceback.extract_stack()])
        return True, "read back +00:00"

    real_is_oracle = scope.is_oracle

    def graded_as_oracle(db_type: Any) -> bool:
        return real_is_oracle(db_type) or str(db_type or "").lower() == "postgresql"

    monkeypatch.setattr(scope, "probe_oracle_utc_pin", fake_probe)
    monkeypatch.setattr(scope, "is_oracle", graded_as_oracle)

    table = f"d444_{uuid.uuid4().hex[:8]}"
    conn = psycopg2.connect(host=creds["host"], port=int(creds["port"]), dbname=creds["database"],
                            user=creds["username"], password=creds["password"])
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute(f'CREATE TABLE public."{table}" (id int PRIMARY KEY, name text, amount int)')
            cur.execute(f'INSERT INTO public."{table}" SELECT g, \'n\' || g, g FROM generate_series(1, 20) g')
            cur.execute(f'CREATE TABLE public."{table}_dst" (id int PRIMARY KEY, name text, amount int)')
        monkeypatch.setenv("DATAFLOW_CONNECTOR_STORE", str(tmp_path / "connectors.json"))
        monkeypatch.setenv("DATAFLOW_CONNECTOR_STORE_BACKEND", "file")
        monkeypatch.setenv("DATAFLOW_PILOT_ENGINE", "local")
        monkeypatch.setenv("DATAFLOW_EGRESS_ALLOWLIST", "127.0.0.0/8,::1/128,10.0.0.0/8,172.16.0.0/12,192.168.0.0/16")
        connector_store._backend_choice = None
        tools_mod._tools = None
        for name in ("D444SRC", "D444DST"):
            connector_store.create_connector({
                "name": name, "type": "postgresql", "role": "both", "host": creds["host"],
                "port": int(creds["port"]), "database": creds["database"],
                "username": creds["username"], "password": creds["password"],
                "schema": "public", "workspace_id": "",
            })
        res = plan_transfer(source_connector_name="D444SRC", source_table=table,
                            dest_connector_name="D444DST", dest_table=f"{table}_dst",
                            sync_mode="full_refresh_overwrite", primary_key="id")
        assert res.success, res.error
        assert len(probes) == 1, probes
        assert "_read_destination" in probes[0], probes[0][-12:]
    finally:
        with conn.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS public."{table}"')
            cur.execute(f'DROP TABLE IF EXISTS public."{table}_dst"')
        conn.close()
