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
* ``map_columns`` scored every pair from scratch. 60 columns into 60 with
  12 real declared types (144 distinct type pairs): 6,835
  ``is_lossy_coercion`` calls. The name-free type-pair helpers and the
  one-name helpers are now memoised for one ``map_columns`` call, keyed on the
  run context they read: one lossy check per type pair per helper, 333 calls
  in all, with identical mappings.
"""

from __future__ import annotations

import traceback
import uuid
from typing import Any

import pytest

# Real, varied declared types: ``map_columns`` reads ``inferred_type``.
_TYPES = ["VARCHAR(40)", "INTEGER", "DECIMAL(12,2)", "TIMESTAMP", "TEXT", "BOOLEAN", "DATE", "JSON",
          "BIGINT", "NUMERIC(38,10)", "TIMESTAMP WITH TIME ZONE", "DOUBLE"]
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
        src.append({"name": base + sfx, "inferred_type": _TYPES[i % len(_TYPES)],
                    "samples": [str(i), str(i + 1), str(i + 2)]})
        tgt.append({"name": other + sfx, "inferred_type": _TYPES[(i * 5 + 1) % len(_TYPES)]})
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


def _count_lossy_calls(monkeypatch, src: list[dict], tgt: list[dict]) -> tuple[list[dict], dict]:
    """Map once; count ``is_lossy_coercion`` calls by the function that made them."""
    import sys

    import services.decision_kernel as dk
    import services.type_coercion as tc

    calls: dict[str, int] = {}
    real = dk.is_lossy_coercion

    def counting(*a: Any, **k: Any) -> Any:
        caller = sys._getframe(1).f_code.co_name
        calls[caller] = calls.get(caller, 0) + 1
        return real(*a, **k)

    monkeypatch.setattr(tc, "is_lossy_coercion", counting, raising=False)
    monkeypatch.setattr(dk, "is_lossy_coercion", counting)
    try:
        return _map(src, tgt), calls
    finally:
        monkeypatch.setattr(dk, "is_lossy_coercion", real)


def test_wide_map_scores_each_type_pair_once_not_each_column_pair(monkeypatch):
    import services.pair_score_memo as memo

    src, tgt = _wide(60)
    distinct_types = {(s["inferred_type"], t["inferred_type"]) for s in src for t in tgt}
    assert len(distinct_types) == 144  # the types vary: 12 source x 12 target
    mapped, calls = _count_lossy_calls(monkeypatch, src, tgt)
    monkeypatch.setattr(memo, "_MEMO", _NoMemo())
    unmemoised, calls_without = _count_lossy_calls(monkeypatch, src, tgt)
    total, total_without = sum(calls.values()), sum(calls_without.values())
    print(f"\nis_lossy_coercion calls={total} (without memo {total_without}) "
          f"distinct type pairs={len(distinct_types)} by caller={calls}")
    assert mapped and mapped == unmemoised
    # Each type-pair helper asks once per distinct type pair, not per column pair.
    type_pair_helpers = ("_type_pair_penalty", "_type_aware_boost")
    for helper in type_pair_helpers:
        assert 0 < calls.get(helper, 0) <= len(distinct_types), (helper, calls)
        assert calls_without.get(helper, 0) > len(src) * len(tgt) // 2, (helper, calls_without)
    # The per-column call sites are untouched by the memo, and stay per column.
    per_column = {k: v for k, v in calls.items() if k not in type_pair_helpers}
    assert per_column == {k: v for k, v in calls_without.items() if k not in type_pair_helpers}
    assert sum(per_column.values()) <= 2 * len(src), per_column
    assert total <= 2 * len(distinct_types) + 2 * len(src) < total_without // 10, (total, total_without)


def test_memo_keys_on_the_run_context_the_helpers_read():
    """One type pair asked under a different context is a different question."""
    import services.oracle_session_scope as oss
    import services.pair_score_memo as memo
    import services.transform_engine as te
    from services.decision_kernel.legacy_rules import legacy_plan_rules
    from services.semantic_mapper import _type_aware_boost

    switches = [
        lambda: te._DATE_LOCALE_VAR.set("DMY"),
        lambda: te._NUMBER_LOCALE_VAR.set("EU"),
        lambda: te._STRICT_NUMBER_VAR.set(True),
        lambda: oss._PIN.set((True, "pinned for the test")),
        lambda: oss._SERVER_SIDE.set(True),
    ]

    @memo.scoped
    def ask() -> list[int]:
        sizes = []
        _type_aware_boost("DECIMAL(12,2)", "INTEGER", dest_db="oracle")
        sizes.append(memo.memo_size())
        with legacy_plan_rules():
            _type_aware_boost("DECIMAL(12,2)", "INTEGER", dest_db="oracle")
            sizes.append(memo.memo_size())
        for switch in switches:
            switch()  # this scope's own context copy: reset when it closes
            _type_aware_boost("DECIMAL(12,2)", "INTEGER", dest_db="oracle")
            sizes.append(memo.memo_size())
        _type_aware_boost("DECIMAL(12,2)", "INTEGER", dest_db="oracle")
        sizes.append(memo.memo_size())  # same context again: a hit
        return sizes

    import contextvars

    sizes = contextvars.copy_context().run(ask)
    # legacy rules, date locale, number locale, strict numbers, UTC pin and
    # server-side copy each make a new entry; repeating the last context does not.
    assert sizes == [1, 2, 3, 4, 5, 6, 7, 7], sizes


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
