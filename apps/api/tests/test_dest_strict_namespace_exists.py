"""Destination introspect must not steal columns from another DB/schema.

Regression: MySQL host had ``users`` in a sibling database while ``railway.users``
did not exist — Studio showed "Existing table detected" + foreign columns.
"""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from src.transfer.endpoint_intelligence import _attach_db_sample
from src.transfer.models import EndpointConfig


@pytest.mark.parametrize("observed, keys, expected", [
    (True, ["id"], True),
    (True, [], True),
    (False, [], False),
    (True, ["missing"], False),
])
@pytest.mark.parametrize("case_fallback", [False, True])
def test_mysql_introspection_preserves_key_observation(observed, keys, expected, case_fallback):
    from contextlib import nullcontext
    from services.schema_introspect import _introspect_mysql

    cur = MagicMock()
    cur.fetchall.side_effect = (
        [[("orders",)], [], [("id", "int", "NO")]]
        if case_fallback else [[("orders",)], [("id", "int", "NO")]]
    )
    conn = MagicMock()
    conn.cursor.return_value.__enter__.return_value = cur
    with (
        patch("connectors.mysql_conn.get_connection", return_value=conn),
        patch("services.schema_introspect._refine_columns_by_samples",
              side_effect=lambda _conn, cols, *_args, **_kwargs: cols),
        patch("services.schema_introspect._refine_mysql_tinyint1_by_samples",
              side_effect=lambda _conn, cols, *_args, **_kwargs: cols),
        patch("services.schema_introspect._mysql_fetch_unique_keys",
              return_value={"primary_key_columns": keys, "unique_keys": [],
                            "primary_key_observed": observed}),
        patch("services.schema_introspect._fetch_foreign_keys", return_value=([], None)),
        patch("services.catalog_statement_cap.mysql_catalog_cap", return_value=nullcontext()),
        patch("services.schema_introspect.probe_physical_storage") as storage,
        patch("services.schema_introspect.probe_check_constraints") as checks,
        patch("services.schema_introspect.probe_secondary_indexes") as indexes,
        patch("services.schema_introspect.apply_identity_probe"),
    ):
        for probe in (storage, checks, indexes):
            probe.return_value.to_dict.return_value = {}
        out = _introspect_mysql(database="app", table="orders")
    assert out["ok"] is True
    assert out["primary_key_observed"] is (expected and not case_fallback)
    from services.schedule_runner import _guard_source_schema_drift
    from src.transfer.adapters_introspect import _introspect_table_schema_rich

    with patch("services.schema_introspect.introspect_schema", return_value=out):
        rich = _introspect_table_schema_rich("mysql", {"database": "app"}, "orders", [])
    endpoint = EndpointConfig(kind="database", format="mysql", database="app", table="orders")
    probe = {"kind": "database", "format": "mysql", "objects": [], "columns": [],
             "schema": {}, "message": "ok"}
    with (
        patch("src.transfer.endpoint_intelligence.resolve_connector_config",
              return_value={"type": "mysql", "database": "app"}),
        patch("src.transfer.endpoint_intelligence._introspect_table_schema_rich",
              return_value=rich),
        patch("src.transfer.endpoint_intelligence._attach_sql_sample_rows"),
    ):
        _attach_db_sample(probe, endpoint)
    sched = SimpleNamespace(
        id="mysql-guard", source_schema=probe["schema"], source_primary_key=["id"],
        schema_policy="manual_review", backfill_new_fields=False,
        cursor_column="", workspace_id="",
    )
    request = SimpleNamespace(source=endpoint, mappings=[{"source": "id", "target": "id"}])
    with patch("services.schedule_runner.probe_schedule_source_schema", return_value=probe):
        if not expected or case_fallback:
            with pytest.raises(ValueError) as error:
                _guard_source_schema_drift(sched, request)
            assert error.value.code == "SOURCE_PRIMARY_KEY_UNAVAILABLE"
        elif not keys:
            with pytest.raises(ValueError) as error:
                _guard_source_schema_drift(sched, request)
            assert error.value.code == "SOURCE_SCHEMA_DRIFT"
        else:
            assert _guard_source_schema_drift(sched, request) is False


def test_mysql_destination_does_not_cross_database_heal_users():
    """Missing railway.users must stay create-new even if another DB has users."""
    from services.schema_introspect import _introspect_mysql

    cur = MagicMock()
    # 1) list tables in railway (no users)
    # 2) columns for railway.users (exact) → empty
    # 3) columns LOWER match → empty
    # Cross-DB search must NOT run when strict_namespace=True.
    cur.fetchall.side_effect = [
        [("orders",), ("jobs",), ("sessions",), ("events",), ("audit_log",)],
        [],
        [],
    ]
    conn = MagicMock()
    conn.cursor.return_value.__enter__.return_value = cur
    conn.cursor.return_value.__exit__.return_value = False

    with patch("connectors.mysql_conn.get_connection", return_value=conn):
        out = _introspect_mysql(
            host="h",
            port=3306,
            database="railway",
            username="u",
            password="p",
            ssl=False,
            table="users",
            strict_namespace=True,
        )

    assert out["ok"] is True
    assert out["columns"] == []
    assert "users" not in [t.lower() for t in out.get("tables") or []]
    # No 4th fetchall = cross-DB search skipped
    assert cur.fetchall.call_count == 3


def test_mysql_source_no_longer_scans_other_databases():
    """Round 11: the host-wide fallback is gone for sources too (Ensembl hang)."""
    from services.schema_introspect import _introspect_mysql

    cur = MagicMock()
    cur.fetchall.side_effect = [
        [("orders",)],  # railway list
        [],  # exact columns miss
        [],  # lower columns miss
        [("other_app", "users")],  # cross-DB hit
        [("id", "int", "NO"), ("email", "varchar(255)", "YES")],
    ]
    conn = MagicMock()
    conn.cursor.return_value.__enter__.return_value = cur
    conn.cursor.return_value.__exit__.return_value = False

    with patch("connectors.mysql_conn.get_connection", return_value=conn):
        with patch("services.schema_introspect._refine_columns_by_samples", side_effect=lambda *a, **k: a[1]):
            out = _introspect_mysql(
                host="h",
                port=3306,
                database="railway",
                username="u",
                password="p",
                ssl=False,
                table="users",
                strict_namespace=False,
            )

    assert out["columns"] == []
    assert out.get("schema") == "railway"


def test_attach_db_sample_destination_purpose_passes_strict_namespace():
    out: dict = {
        "kind": "database",
        "format": "mysql",
        "connected": True,
        "objects": [{"name": "orders", "type": "table"}],
        "columns": [],
        "schema": {},
        "row_estimate": 0,
        "auto_create": [],
        "message": "MySQL connected",
    }
    endpoint = EndpointConfig(
        kind="database",
        format="mysql",
        database="railway",
        table="users",
        extra={"introspect_purpose": "destination"},
    )
    with patch(
        "src.transfer.endpoint_intelligence.resolve_connector_config",
        return_value={"type": "mysql", "database": "railway", "host": "h", "port": 3306},
    ), patch(
        "src.transfer.endpoint_intelligence._introspect_table_schema_rich",
        return_value=({}, {}, {}),
    ) as intro:
        _attach_db_sample(out, endpoint)

    assert out["table_exists"] is False
    assert out["columns"] == []
    assert intro.called
    assert intro.call_args.kwargs.get("strict_namespace") is True
