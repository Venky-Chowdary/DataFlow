"""DW-D445: G2 never contradicts its own privilege probe on non-SQL destinations.

Round 82: every Qdrant destination job was blocked at g2_destination with
"Insufficient write permissions (connected, but INSERT privilege denied on the
destination table)" while the same gate's privilege probe said ok /
can_write=true ("qdrant reachable; create-on-first-write (no SQL privilege
catalog)"). The cause was the CLM-11 embedding-provider refusal: it flipped
``can_write`` without telling the gate why, so the gate fell through to its
SQL INSERT wording. Now every refusal names itself and the gate lists them
all; the gate still fails closed — a writable probe never overrides
can_write=False — and a read-only Qdrant key is refused in Qdrant's own terms
after a write check that changes nothing.
"""

from __future__ import annotations

import base64
import json
import sys
from types import SimpleNamespace
from unittest.mock import patch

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
#
# Review M5 (round 3): Qdrant's answer to the same request differs by version,
# so the session below models each version's REST auth path explicitly:
#
# * ≤ v1.9 (1.7.4, 1.9.7): the API-key middleware runs before any handler. A
#   read-only key is refused every non-GET with 403 (plain text); a wrong key
#   gets 401 — except 1.7.x, which answers a wrong key with 403 too.
# * ≥ v1.12 (RBAC): ``upsert_points`` runs a *read*-level collection check,
#   then looks the collection up (404 when missing), and only then the
#   point-operation write check (403 for a read-only key). A read-only key
#   therefore gets 404 on a missing collection — the same as a full key — so
#   "404 on a missing collection" proves nothing. Alias changes need global
#   manage access (403 otherwise). Refusals are Qdrant's JSON envelope.
#
# An upsert never creates a collection, and a zero-point upsert on an existing
# collection writes nothing (200 for a key with write access).

_TARGET = "d445_points"
_PLAIN = "text/plain"


def _reply(status: int, text: str = "") -> SimpleNamespace:
    return SimpleNamespace(status_code=status, text=text, content=text.encode())


def _qdrant_json(status: int, error: str | None = None) -> SimpleNamespace:
    body = {"status": {"error": error} if error else "ok", "time": 0.0, "result": True}
    return _reply(status, json.dumps(body))


class _FakeQdrant:
    """A Qdrant REST session for one version, one key and a set of collections.

    ``key``: ``full`` (read-write, manage), ``ro`` (read-only), ``wrong``
    (not a key of this cluster), ``coll`` (≥1.12 only: rw on ``_TARGET``
    alone, no manage). ``waf``: a proxy in front answers writes with an HTML
    403. ``down``: every write answers that status (e.g. 500/502).
    """

    def __init__(self, version, key, *, collections=(_TARGET,), waf=False, down=None):
        self.version, self.key, self.waf, self.down = version, key, waf, down
        self.collections = set(collections)
        self.calls: list[tuple[str, str, dict | None]] = []

    # requests.Session surface used by qdrant_write_access
    def get(self, url, headers=None, timeout=None):
        return self._answer("GET", url, None)

    def put(self, url, data=None, headers=None, timeout=None):
        return self._answer("PUT", url, json.loads(data) if data else None)

    def post(self, url, data=None, headers=None, timeout=None):
        return self._answer("POST", url, json.loads(data) if data else None)

    def _answer(self, method, url, body):
        self.calls.append((method, url, body))
        tail = url.split("/collections", 1)[1]
        if self.waf and method != "GET":
            return _reply(403, "<html><body>403 Forbidden</body></html>")
        if self.down and method != "GET":
            return _reply(self.down, "")
        legacy = self.version < (1, 12)
        if self.key == "wrong":
            if self.version < (1, 9):
                return _reply(403, "Invalid api-key")
            return _reply(401, "Must provide an API key or an Authorization bearer token")
        if legacy and self.key == "ro" and method != "GET":
            return _reply(403, "Write access denied")  # middleware, before any handler
        if tail == "/aliases":
            if self.key in ("ro", "coll"):
                return _qdrant_json(403, "Forbidden: Global manage access is required")
            return _qdrant_json(200)
        name = tail.strip("/").split("/")[0]
        if not legacy and self.key == "coll" and name != _TARGET:
            return _qdrant_json(403, f"Forbidden: Access to collection {name} is required")
        if name not in self.collections:
            return _qdrant_json(404, f"Not found: Collection `{name}` doesn't exist!")
        if method == "GET":
            return _qdrant_json(200)
        if not legacy and self.key == "ro":
            return _qdrant_json(403, f"Forbidden: Write access to collection {name} is required")
        return _qdrant_json(200)

    def writes(self):
        return [(m, u, b) for m, u, b in self.calls if m != "GET"]


def _jwt(claims: dict) -> str:
    def seg(obj: dict) -> str:
        return base64.urlsafe_b64encode(json.dumps(obj).encode()).decode().rstrip("=")

    return f"{seg({'alg': 'HS256', 'typ': 'JWT'})}.{seg(claims)}.c2ln"


def _qdrant_probe(api_key: str, session, *, exists: bool | None = False):
    with patch(
        "src.transfer.connector_registry.run_probe", return_value=(True, "Qdrant reachable")
    ), patch("connectors.qdrant_writer._requests_session", return_value=session):
        return probe_destination_privileges(
            "qdrant",
            connection_string="http://qdrant.example.test:6333",
            table=_TARGET,
            api_key=api_key,
            table_exists=exists,
        )


def _assert_writes_nothing(session: _FakeQdrant) -> None:
    """Validate never upserts a point and never changes cluster metadata: the
    only writes are a zero-point upsert on the target and an empty alias batch."""
    for method, url, body in session.writes():
        if url.endswith("/collections/aliases"):
            assert (method, body) == ("POST", {"actions": []}), (method, url, body)
        else:
            assert (method, body) == ("PUT", {"points": []}), (method, url, body)
            assert url.endswith(f"/collections/{_TARGET}/points"), url


_LEGACY = [(1, 7), (1, 9)]
_RBAC = [(1, 12)]
_EXISTS = [True, False, None]  # None: Validate does not know; one GET decides


def _which_collections(exists: bool | None) -> tuple[str, ...]:
    return () if exists is False else (_TARGET,)


@pytest.mark.parametrize("version", _LEGACY + _RBAC, ids=lambda v: "v%d.%d" % v)
@pytest.mark.parametrize("exists", _EXISTS + ["missing-unknown"])
def test_read_only_static_qdrant_key_is_denied_on_every_version(version, exists):
    """The M5 hole: on ≥1.12 a read-only key reached 404 on a missing collection
    and was reported "verified writable". Every version × collection state now
    denies it — the existing collection by its zero-point upsert, a new one by
    the manage-only alias batch."""
    if exists == "missing-unknown":  # Validate does not know, the collection is new
        session, probe_exists = _FakeQdrant(version, "ro", collections=()), None
    else:
        session, probe_exists = _FakeQdrant(version, "ro", collections=_which_collections(exists)), exists
    result = _qdrant_probe("ro-key", session, exists=probe_exists)
    assert result.status == "denied" and result.can_write is False, result.detail
    assert result.signals["key_write"] is False
    assert "Qdrant API key lacks write access" in result.detail
    assert "verified" not in result.detail
    _assert_writes_nothing(session)
    meta = {
        "connected": True,
        "can_write": False,
        "can_create_table": False,
        "table_exists": bool(exists),
        "privilege_probe": result.to_dict(),
    }
    gate = _gate(meta, "qdrant")
    assert gate.status == GateStatus.BLOCK
    assert "Qdrant API key lacks write access" in gate.message
    assert "INSERT" not in gate.message


@pytest.mark.parametrize("version", _LEGACY + _RBAC, ids=lambda v: "v%d.%d" % v)
@pytest.mark.parametrize("exists", _EXISTS)
def test_full_static_qdrant_key_is_verified_without_writing(version, exists):
    session = _FakeQdrant(version, "full", collections=_which_collections(exists))
    result = _qdrant_probe("full-key", session, exists=exists)
    assert result.status == "ok" and result.can_write is True and result.can_create_table is True
    assert result.signals["key_write"] is True, result.detail
    _assert_writes_nothing(session)
    assert len(session.writes()) == 1  # one check, never a write to another collection


@pytest.mark.parametrize("version", _LEGACY + _RBAC, ids=lambda v: "v%d.%d" % v)
@pytest.mark.parametrize("exists", _EXISTS)
def test_wrong_static_qdrant_key_is_denied(version, exists):
    """1.7.x answers a wrong key with 403, later versions with 401."""
    session = _FakeQdrant(version, "wrong", collections=_which_collections(exists))
    result = _qdrant_probe("wrong-key", session, exists=exists)
    assert result.status == "denied" and result.can_write is False, result.detail
    _assert_writes_nothing(session)


def test_collection_scoped_key_can_write_its_existing_collection():
    """≥1.12: rw on the target collection without manage — writable there."""
    session = _FakeQdrant((1, 12), "coll")
    for exists in (True, None):
        result = _qdrant_probe("coll-key", session, exists=exists)
        assert result.status == "ok" and result.can_write is True, result.detail
        assert result.signals["key_write"] is True
    _assert_writes_nothing(session)


@pytest.mark.parametrize("exists", [False, None])
def test_collection_scoped_key_cannot_create_a_new_collection(exists):
    """Creating a collection needs global manage access, which a
    collection-scoped key lacks; the alias batch says so."""
    session = _FakeQdrant((1, 12), "coll", collections=())
    result = _qdrant_probe("coll-key", session, exists=exists)
    assert result.status == "denied" and result.can_write is False, result.detail
    assert "create collection" in result.detail
    _assert_writes_nothing(session)


@pytest.mark.parametrize("version", _LEGACY + _RBAC, ids=lambda v: "v%d.%d" % v)
@pytest.mark.parametrize("exists", [True, False])
@pytest.mark.parametrize("key", ["ro", "full"])
def test_a_proxy_403_is_not_measured_never_denied_or_verified(version, exists, key):
    """A WAF / proxy HTML 403 is not Qdrant's verdict on the key."""
    session = _FakeQdrant(version, key, collections=_which_collections(exists), waf=True)
    result = _qdrant_probe("key", session, exists=exists)
    assert result.status == "ok" and result.can_write is True
    assert result.signals["key_write"] is None
    assert "not measured" in result.detail
    assert "read-only" not in result.detail


@pytest.mark.parametrize("down", [500, 502, 400])
@pytest.mark.parametrize("exists", [True, False])
def test_an_odd_status_is_not_measured(down, exists):
    session = _FakeQdrant((1, 12), "ro", collections=_which_collections(exists), down=down)
    result = _qdrant_probe("key", session, exists=exists)
    assert result.status == "ok" and result.can_write is True
    assert result.signals["key_write"] is None
    assert "not measured" in result.detail


def test_a_stale_exists_flag_is_not_measured_never_verified():
    """Validate said the collection exists but it does not: the zero-point
    upsert's 404 proves nothing either way."""
    session = _FakeQdrant((1, 12), "ro", collections=())
    result = _qdrant_probe("ro-key", session, exists=True)
    assert result.signals["key_write"] is None
    assert "not measured" in result.detail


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
    session = _FakeQdrant((1, 12), "full")
    result = _qdrant_probe(_jwt(claims), session, exists=exists)
    assert result.can_write is writable, result.detail
    assert result.status == ("ok" if writable else "denied")
    assert session.calls == []  # a JWT is read, never exercised
