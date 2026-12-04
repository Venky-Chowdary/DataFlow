"""DW-D445: G2 never contradicts its own privilege probe on non-SQL destinations.

Round 82: every Qdrant destination job was blocked at g2_destination with
"Insufficient write permissions (connected, but INSERT privilege denied on the
destination table)" while the same gate's privilege probe said ok /
can_write=true ("qdrant reachable; create-on-first-write (no SQL privilege
catalog)"). The cause was the CLM-11 embedding-provider refusal: it flipped
``can_write`` without telling the gate why, so the gate fell through to its
SQL INSERT wording. Now the refusal names itself, the gate follows the probe's
verdict, and a read-only Qdrant key is refused in Qdrant's own terms.
"""

from __future__ import annotations

import base64
import json
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from preflight.gates import gate_g2_destination
from preflight.models import DestinationConfig, GateStatus
from services import vectorization
from services.destination_privilege_probe import (
    PrivilegeProbeResult,
    probe_destination_privileges,
)

_VECTOR = ("qdrant", "weaviate", "pinecone", "milvus")
# Every non-SQL destination type the privilege probe can answer can_write=true for.
# No live Mongo here: the probe is faked, so the leg runs on every runner.
_NON_SQL = (
    pytest.param("mongodb", marks=pytest.mark.fake_mongo),
    "elasticsearch",
    "opensearch",
    "kafka",
    "redis",
    "dynamodb",
    "s3",
    "gcs",
    "adls",
    "sftp",
    "iceberg",
    *_VECTOR,
)


@pytest.fixture()
def no_minilm(monkeypatch):
    vectorization._get_embedder.cache_clear()
    monkeypatch.setitem(sys.modules, "sentence_transformers", None)
    monkeypatch.delenv("DATAFLOW_EMBEDDING_MODEL", raising=False)
    yield
    vectorization._get_embedder.cache_clear()


def _gate(meta: dict, db_type: str):
    dest = DestinationConfig(
        kind="database",
        db_type=db_type,
        connected=bool(meta.get("connected")),
        can_write=bool(meta.get("can_write")),
        can_create_table=bool(meta.get("can_create_table")),
        table_exists=meta.get("table_exists"),
        privilege_probe=meta.get("privilege_probe"),
    )
    return gate_g2_destination(SimpleNamespace(plan=SimpleNamespace(destination=dest)))


def _ok_probe(engine: str) -> PrivilegeProbeResult:
    return PrivilegeProbeResult(
        can_write=True,
        can_create_table=True,
        status="ok",
        detail=f"{engine} reachable; create-on-first-write (no SQL privilege catalog)",
        engine=engine,
        method="connectivity+create_on_write",
    )


def _inspect(
    db_type: str,
    extra: dict | None = None,
    *,
    probe: PrivilegeProbeResult | None = None,
    vector_refusal: str | None = None,
) -> dict:
    from services.preflight_destination import inspect_destination_for_preflight

    with patch(
        "src.transfer.endpoint_intelligence.introspect_endpoint",
        return_value={"connected": True, "schema": {}, "table_exists": False},
    ), patch(
        "services.destination_privilege_probe.probe_destination_privileges",
        return_value=probe or _ok_probe(db_type),
    ), patch(
        "connectors.pgvector_extension.vector_extension_refusal", return_value=vector_refusal
    ):
        return inspect_destination_for_preflight(
            dest_type=db_type,
            dest_host="dest.example.test",
            dest_port=1,
            dest_table="d445_points",
            dest_extra=dict(extra or {}),
        )


def test_qdrant_without_a_runnable_model_is_refused_for_that_reason_not_insert(no_minilm):
    """The round-82 Qdrant block, reproduced: the gate names the real reason."""
    meta = _inspect("qdrant")
    assert meta["privilege_probe"]["can_write"] is True
    result = _gate(meta, "qdrant")
    assert result.status == GateStatus.BLOCK
    assert "INSERT" not in result.message
    assert "embedding" in result.message.lower()
    # AC-4: no unexplained contradiction — the probe's privilege verdict stays
    # writable, and the gate's refusal names the check that refused.
    assert result.details["privilege_probe"]["can_write"] is True
    assert result.details["can_write"] is False
    assert [r["check"] for r in result.details["write_refusals"]] == ["embedding_provider"]


_RO_KEY = PrivilegeProbeResult(
    can_write=False,
    can_create_table=False,
    status="denied",
    detail="Qdrant API key lacks write access — the key is read-only.",
    engine="qdrant",
    method="qdrant_api_key_access",
)


def test_embedding_refusal_does_not_hide_a_read_only_qdrant_key(no_minilm):
    """Review L3: every refusal is listed, not only the first one found."""
    result = _gate(_inspect("qdrant", probe=_RO_KEY), "qdrant")
    assert result.status == GateStatus.BLOCK
    assert "Qdrant API key lacks write access" in result.message
    assert "embedding" in result.message.lower()
    checks = [r["check"] for r in result.details["write_refusals"]]
    assert checks == ["qdrant_api_key_access", "embedding_provider"]


def test_embedding_refusal_does_not_hide_a_missing_pgvector_type(no_minilm):
    reason = "The vector type is not installed and this role cannot create the extension."
    result = _gate(_inspect("pgvector", vector_refusal=reason), "pgvector")
    assert result.status == GateStatus.BLOCK
    assert reason in result.message
    assert "embedding" in result.message.lower()
    assert len(result.details["write_refusals"]) == 2


@pytest.mark.parametrize("db_type", _NON_SQL)
def test_every_non_sql_destination_whose_probe_says_writable_passes_g2(no_minilm, db_type):
    """AC-1 / AC-4 audit: nothing downstream of the probe turns ok into a block."""
    extra = {"embedding_model": "hash/32"} if db_type in _VECTOR else {}
    meta = _inspect(db_type, extra)
    result = _gate(meta, db_type)
    assert result.status == GateStatus.PASS, result.message
    assert result.details["can_write"] is True
    assert result.details["privilege_probe"]["can_write"] is True


@pytest.mark.parametrize("db_type", [*_NON_SQL, "postgresql"])
def test_a_writable_probe_never_overrides_can_write_false(db_type):
    """Review M2: fail closed. A probe saying ok/can_write=true does not turn a
    can_write=False destination into PASS; the block says the verdicts disagree
    and never invents a missing grant."""
    meta = {
        "connected": True,
        "can_write": False,
        "can_create_table": True,
        "table_exists": True,
        "privilege_probe": {**_ok_probe(db_type).to_dict(), "privilege_verified": True},
    }
    result = _gate(meta, db_type)
    assert result.status == GateStatus.BLOCK, result.message
    assert result.details["can_write"] is False
    assert "INSERT" not in result.message
    assert "without naming a reason" in result.message


@pytest.mark.parametrize("db_type", _NON_SQL)
def test_non_sql_write_denial_without_detail_never_names_an_insert_grant(db_type):
    meta = {
        "connected": True,
        "can_write": False,
        "can_create_table": True,
        "table_exists": True,
        "privilege_probe": {},
    }
    result = _gate(meta, db_type)
    assert result.status == GateStatus.BLOCK
    assert "INSERT" not in result.message
    assert db_type in result.message


def test_sql_write_denial_keeps_the_insert_wording():
    meta = {"connected": True, "can_write": False, "can_create_table": True, "table_exists": True}
    assert "INSERT privilege" in _gate(meta, "postgresql").message


# ── AC-3: a read-only Qdrant key is refused in Qdrant's terms ────────────────


def _session(status: int) -> MagicMock:
    session = MagicMock()
    session.post.return_value = SimpleNamespace(status_code=status, text="", content=b"")
    return session


def _jwt(claims: dict) -> str:
    def seg(obj: dict) -> str:
        return base64.urlsafe_b64encode(json.dumps(obj).encode()).decode().rstrip("=")

    return f"{seg({'alg': 'HS256', 'typ': 'JWT'})}.{seg(claims)}.c2ln"


def _qdrant_probe(api_key: str, session: MagicMock | None = None, *, exists: bool | None = False):
    with patch(
        "src.transfer.connector_registry.run_probe", return_value=(True, "Qdrant reachable")
    ), patch(
        "connectors.qdrant_writer._requests_session", return_value=session or _session(200)
    ):
        return probe_destination_privileges(
            "qdrant",
            connection_string="http://qdrant.example.test:6333",
            table="d445_points",
            api_key=api_key,
            table_exists=exists,
        )


@pytest.mark.parametrize(
    ("status", "phrase"),
    [(403, "read-only"), (401, "rejected the API key")],
)
def test_static_read_only_or_wrong_qdrant_key_is_denied_with_qdrant_wording(status, phrase):
    session = _session(status)
    result = _qdrant_probe("ro-key", session)
    assert result.status == "denied"
    assert result.can_write is False
    assert "Qdrant API key lacks write access" in result.detail
    assert phrase in result.detail
    # The check changes nothing: an empty alias batch on the write endpoint.
    url = session.post.call_args.args[0]
    assert url.endswith("/collections/aliases")
    assert json.loads(session.post.call_args.kwargs["data"]) == {"actions": []}
    meta = {
        "connected": True,
        "can_write": False,
        "can_create_table": False,
        "table_exists": False,
        "privilege_probe": result.to_dict(),
    }
    gate = _gate(meta, "qdrant")
    assert gate.status == GateStatus.BLOCK
    assert "Qdrant API key lacks write access" in gate.message
    assert "INSERT" not in gate.message


def test_full_static_qdrant_key_stays_writable():
    result = _qdrant_probe("full-key", _session(200))
    assert result.status == "ok" and result.can_write is True and result.can_create_table is True


def test_unmeasurable_qdrant_key_keeps_the_reachability_verdict():
    result = _qdrant_probe("key", _session(404))
    assert result.status == "ok" and result.can_write is True


@pytest.mark.parametrize(
    ("claims", "exists", "writable"),
    [
        ({"access": "r"}, False, False),
        ({"access": "m"}, False, True),
        ({"access": [{"collection": "d445_points", "access": "rw"}]}, True, True),
        ({"access": [{"collection": "d445_points", "access": "r"}]}, True, False),
        # Creating a collection needs manage access, not collection-level rw.
        ({"access": [{"collection": "d445_points", "access": "rw"}]}, False, False),
        ({"access": [{"collection": "other", "access": "rw"}]}, True, False),
        # No access claim: not measurable, the reachability verdict stands.
        ({"exp": 4102444800}, False, True),
    ],
)
def test_qdrant_jwt_rbac_key_is_judged_by_its_access_claim(claims, exists, writable):
    session = _session(500)
    result = _qdrant_probe(_jwt(claims), session, exists=exists)
    assert result.can_write is writable, result.detail
    assert result.status == ("ok" if writable else "denied")
    session.post.assert_not_called()  # a JWT is read, never exercised
