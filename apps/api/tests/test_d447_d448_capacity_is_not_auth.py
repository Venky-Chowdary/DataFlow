"""D448 (same window as D447): parallel connector PUTs got 503 "Tenant settings
are temporarily unavailable" and 401 "Authentication required" from a valid
session while the API process could not start threads.

* The session store swallowed every MongoDB error, including "can't start new
  thread": the session read as missing and a valid sign-in got 401
  (pre-fix: ``session_active`` returned False).
* The tenant middleware answered any failure of its thread-pool lookup as
  "Tenant settings are temporarily unavailable" (pre-fix body).

Authentication results never depend on load: Datawrap's own capacity is
answered as a retriable 503 that names Datawrap, never 401.
"""

from __future__ import annotations

import pytest


def _thread_failure(*_a, **_k):
    raise RuntimeError("can't start new thread")


def test_a_session_read_that_cannot_get_a_thread_is_not_a_missing_session(monkeypatch):
    from services import auth_sessions

    class _Coll:
        find_one = staticmethod(_thread_failure)

    monkeypatch.setattr(auth_sessions, "_collection", lambda: _Coll())
    with pytest.raises(RuntimeError) as caught:
        auth_sessions.session_active("jti-1", "a@example.com")
    assert "Datawrap" in str(caught.value)


def test_the_tenant_lookup_without_a_thread_names_datawrap_capacity(monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from src.middleware import tenant_middleware as tm

    monkeypatch.setattr(tm, "resolve_tenant_from_host", _thread_failure)
    app = FastAPI()
    app.add_middleware(tm.TenantMiddleware)

    @app.put("/api/v1/connectors/saved/{cid}")
    def put(cid: str):
        return {"id": cid}

    response = TestClient(app).put("/api/v1/connectors/saved/c1", json={})
    assert response.status_code == 503
    body = response.json()
    assert "Tenant settings" not in body["detail"]
    assert "Datawrap" in body["detail"] and "worker threads" in body["detail"]
    assert response.headers.get("Retry-After")


def test_a_valid_session_is_never_401_when_datawrap_has_no_thread(monkeypatch):
    monkeypatch.setenv("DATAFLOW_REQUIRE_AUTH", "1")
    monkeypatch.setenv("DATAFLOW_AUTH_SECRET", "test-secret-for-unit-tests")
    import src.services.auth_service as auth_mod

    monkeypatch.setattr(auth_mod, "_REQUIRE_AUTH", True, raising=False)
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from src.middleware import auth_middleware

    monkeypatch.setattr(auth_middleware, "_attach_user_reason", _thread_failure)
    app = FastAPI()
    app.add_middleware(auth_middleware.AuthMiddleware)

    @app.put("/api/v1/connectors/saved/{cid}")
    def put(cid: str):
        return {"id": cid}

    response = TestClient(app, raise_server_exceptions=False).put(
        "/api/v1/connectors/saved/c1", json={}, headers={"Authorization": "Bearer a:1:j:s"}
    )
    assert response.status_code == 503, response.text
    assert "Datawrap" in response.json()["detail"]
    assert response.headers.get("Retry-After")
