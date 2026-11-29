"""A protected flattened child keeps SQL Server's national text carrier.

cdc-sqlserver on PR #445: test_p2_d349_mongo_to_sqlserver_route[redact|hash_pii|
mask_pii] was blocked at preflight because _text_carrier rewrote the planned
NVARCHAR(MAX) COLLATE Latin1_General_BIN to bare TEXT, which is a code-page type
on SQL Server: Unicode Mongo -> cp1252 TEXT read as a fidelity collapse.
"""

from __future__ import annotations

import pytest

from services.flatten_protection import _text_carrier

_SQLSERVER_STRING = "NVARCHAR(MAX) COLLATE Latin1_General_BIN"


@pytest.mark.parametrize("target", [_SQLSERVER_STRING, "NVARCHAR(MAX)", "TEXT", "CLOB"])
def test_an_unlimited_or_text_carrier_is_kept(target: str) -> None:
    row = {"source": "payload.s", "target": "payload_s", "target_type": target}
    _text_carrier(row, {"payload.s": "VARCHAR"})
    assert row["target_type"] == target


def test_a_bounded_national_carrier_widens_but_stays_national() -> None:
    row = {"source": "payload.s", "target": "payload_s", "target_type": "NVARCHAR(40)"}
    _text_carrier(row, {"payload.s": "VARCHAR"})
    assert row["target_type"] == "NVARCHAR(MAX)"


@pytest.mark.parametrize("target", ["INTEGER", "BIGINT", "DECIMAL(10,2)", ""])
def test_a_numeric_or_missing_carrier_becomes_text(target: str) -> None:
    row = {"source": "payload.k", "target": "payload_k", "target_type": target}
    _text_carrier(row, {"payload.k": "INTEGER"})
    assert row["target_type"] == "TEXT"


def test_the_kept_carrier_is_not_a_fidelity_collapse_from_a_unicode_source() -> None:
    from services.source_engine_scope import bind_source_engine
    from services.type_coercion import is_lossy_coercion

    row = {"source": "payload.s", "target": "payload_s", "target_type": _SQLSERVER_STRING}
    _text_carrier(row, {"payload.s": "VARCHAR"})
    with bind_source_engine("mongodb"):
        assert not is_lossy_coercion("VARCHAR", row["target_type"], dest_db="sqlserver")
