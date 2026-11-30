"""A PostgreSQL destination whose table name is upper case lands and verifies.

QA (D359 recipe runs): a PG destination named ``D359D_...`` failed run 1 with
"Gate-8 sample compare unavailable: ... relation "public.d359d_..." does not
exist". The row writer creates the name case-exact (quoted), but the shared
``quote_table_ref`` folded an all-upper PostgreSQL name to lower case, so the
Gate-8 sample read addressed another (missing) relation. The PG -> PG COPY
create used the same helper, so an overwrite created ``d359d_...`` while the
count and NULL-marker probe looked for ``D359D_...`` ("target 0").

Root cause: ``connectors.sql_identifiers.quote_table_ref`` applied a lower-case
fold for PostgreSQL. PostgreSQL identifiers DataFlow writes are quoted, so the
reference is now case-exact; Snowflake and Oracle keep their upper-case fold.
Real PostgreSQL through ``execute_tracked``, three runs per mode.
"""

from __future__ import annotations

import pytest

from tests import w2dat_live as live

pytestmark = pytest.mark.timeout(600)


def test_postgresql_table_reference_is_case_exact():
    from connectors.sql_identifiers import quote_table_ref

    assert quote_table_ref("D359D_ORDERS", "public", dialect="postgresql") == (
        '"public"."D359D_ORDERS"'
    )
    assert quote_table_ref("orders", "public", dialect="postgresql") == '"public"."orders"'
    # Upper-case folding engines are unchanged.
    assert quote_table_ref("jobs", "public", dialect="snowflake") == '"PUBLIC"."JOBS"'
    assert quote_table_ref("jobs", "app", dialect="oracle") == '"APP"."JOBS"'


_MODES = ["incremental_append", "full_refresh_overwrite", "upsert"]


@pytest.mark.parametrize("mode", _MODES)
def test_upper_case_postgresql_destination_lands_and_verifies(mode):
    live.need_pg()
    u = live.uid()
    src, dst = f"t1c_ucs_{u}", f"T1C_UCD_{u.upper()}"
    extra = (
        {"cursor_field": "updated_at", "cursor_semantics": "monotonic_sequence"}
        if mode.startswith("incremental") else {}
    )

    def run() -> None:
        res = live.run(live.ep_pg(src), live.ep_pg(dst), mode, key="id", contract_extra=extra)
        assert res.success, res.error

    try:
        live.pg(
            f'CREATE TABLE public."{src}" (id int PRIMARY KEY, v text, '
            "updated_at timestamp NOT NULL)"
        )
        live.pg(
            f"INSERT INTO public.\"{src}\" SELECT g, 'v' || g, "
            "timestamp '2026-01-01' + g * interval '1 minute' FROM generate_series(1, 5) g"
        )
        run()
        live.pg(f"INSERT INTO public.\"{src}\" VALUES (6, 'v6', timestamp '2026-02-01')")
        run()
        run()  # quiet
        # The run wrote the case-exact table, and no folded twin.
        names = live.pg(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = 'public' AND lower(table_name) = lower(%s)",
            (dst,),
        )
        assert names == [(dst,)], names
        rows = live.pg(f'SELECT id, v FROM public."{dst}" ORDER BY id')
        assert rows == [(i, f"v{i}") for i in range(1, 7)], rows
    finally:
        live.drop_pg(src, dst, dst.lower())


@pytest.mark.parametrize("mode", ["full_refresh_overwrite", "incremental_append"])
def test_a_case_folded_twin_is_refused_naming_both_tables(mode):
    """Review of ed8af78ed: an existing unquoted ``rvud_x`` addressed as ``RVUD_X``
    used to create a case-exact twin and go green (on base: "already exists")."""
    from services.preflight_transfer_policy import run_transfer_policy_gates
    from src.transfer.adapters import resolve_connector_config

    live.need_pg()
    u = live.uid()
    src, existing = f"t1c_tws_{u}", f"rvud_{u}"
    named = existing.upper()
    extra = (
        {"cursor_field": "updated_at", "cursor_semantics": "monotonic_sequence"}
        if mode.startswith("incremental") else {}
    )
    try:
        live.pg(f"CREATE TABLE public.\"{src}\" (id int PRIMARY KEY, v text, "
                "updated_at timestamp NOT NULL)")
        live.pg(f"INSERT INTO public.\"{src}\" VALUES (1, 'v1', timestamp '2026-01-01')")
        live.pg(f"CREATE TABLE public.{named} (id int, v text, updated_at timestamp)")  # unquoted
        live.pg(f"INSERT INTO public.{existing} VALUES (7, 'kept', timestamp '2025-01-01')")

        gates = run_transfer_policy_gates(
            sync_mode=mode, dest_type="postgresql", source_type="postgresql",
            source_kind="database", destination_table=named,
            destination_endpoint={"format": "postgresql", "table": named},
            destination_config=dict(resolve_connector_config(live.ep_pg(named))),
        )
        gate = next((g for g in gates if g.get("id") == "g_destination_case_twin"), None)
        assert gate is not None and gate["status"] == "block", [g.get("id") for g in gates]
        assert f"'{named}'" in gate["message"] and f"'{existing}'" in gate["message"], gate

        res = live.run(live.ep_pg(src), live.ep_pg(named), mode, key="id", contract_extra=extra)
        assert not res.success
        assert f"'{existing}'" in str(res.error) and f"'{named}'" in str(res.error), res.error
        names = live.pg(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = 'public' AND lower(table_name) = %s", (existing,))
        assert names == [(existing,)], names  # no twin created
        assert live.pg(f"SELECT id, v FROM public.{existing}") == [(7, "kept")]
    finally:
        live.drop_pg(src, existing, named)
