"""D103 review — the bounded mail wait must not slow the rest of the API.

Review of 720560bc4 (``d103_server.py`` + ``d103_load.py``, hung transport):
``_send_lead_mail`` polled ``asyncio.to_thread(mail_outbox.status_of)`` every
50 ms on the loop's shared default executor, and on the file store every
poll parsed ``mail_outbox.json``. 200 concurrent posts: /health p95 2.7 s
(max 4.0 s) against 9 ms idle, posts answered in 10.8-20.0 s for an 8 s wait.

Now the outbox resolves an in-process future when it records the row's
outcome and the route awaits it; the outbox is read only first and then as a
backed-off fallback (250 ms doubling to 2 s). At most
``_WAITER_SLOTS`` requests wait at once, past that a post answers 202 pending
at once. The bound runs from the request's arrival, and the lead/queue work
runs on a bounded executor of its own.

This drives N concurrent posts against a transport that never answers, in
one event loop with /health and GET /jobs sampled meanwhile, and asserts
counts (outbox reads, executor calls, concurrent waiters) as well as time.
"""
from __future__ import annotations

import asyncio
import collections
import threading
import time

import httpx
import pytest

from src.main import app
from tests.test_d103_contact_sales_truthful_delivery import _isolated  # noqa: F401

_N = 120
_WAIT_SEC = 2.0
#: Slack on top of the wait for the answer itself on a loaded machine.
_EPSILON_SEC = 2.0
_CAP = 16


@pytest.fixture
def hung_transport(monkeypatch, tmp_path, _isolated):  # noqa: F811
    from services import contact_leads, mail_outbox, signup_service
    from services.email_sender import EmailProviderError
    from src.routers import contact_router

    release = threading.Event()

    class _Hung:
        name = "hung"

        def send(self, email):
            release.wait(60)  # a transport that never answers (SMTP timeout is 30 s)
            raise EmailProviderError("SMTP send failed", retryable=True)

    monkeypatch.setattr(signup_service, "get_email_sender", lambda: _Hung())
    monkeypatch.setattr(contact_leads, "_STORE_PATH", tmp_path / "leads.jsonl")
    monkeypatch.setattr(contact_router, "_IP_CAPACITY", 1e9)
    monkeypatch.setattr(contact_router, "_EMAIL_CAPACITY", 1e9)
    monkeypatch.setenv("DATAFLOW_CONTACT_MAIL_WAIT_SEC", str(_WAIT_SEC))

    counts: collections.Counter = collections.Counter()
    real_status = mail_outbox.status_of

    def _status_of(row_id):
        counts["status_of"] += 1
        return real_status(row_id)

    monkeypatch.setattr(mail_outbox, "status_of", _status_of)
    slots = getattr(contact_router, "_WAITER_SLOTS", None)
    if slots is not None:
        live = {"now": 0}
        lock = threading.Lock()

        class _CountingSlots:
            def acquire(self, blocking=True):
                got = slots.acquire(blocking=blocking)
                with lock:
                    counts["waiters"] += int(got)
                    counts["answered_at_cap"] += int(not got)
                    live["now"] += int(got)
                    counts["max_concurrent_waiters"] = max(counts["max_concurrent_waiters"], live["now"])
                return got

            def release(self):
                with lock:
                    live["now"] -= 1
                slots.release()

        monkeypatch.setattr(contact_router, "_WAITER_SLOTS", _CountingSlots())
    real_io = getattr(contact_router, "_contact_io", None)
    if real_io is not None:
        async def _io(fn, *args):
            counts["contact_io"] += 1
            return await real_io(fn, *args)

        monkeypatch.setattr(contact_router, "_contact_io", _io)
    yield counts
    release.set()
    # Let the single mail lane drain the rows this burst queued before the
    # outbox monkeypatches are undone.
    signup_service._MAIL_LANE.submit(lambda: None).result(timeout=120)


def _post(i: int) -> dict:
    return {"first_name": "Ada", "last_name": f"L{i}", "email": f"ada{i}@example.com",
            "company": "Acme", "message": "pilot", "website": ""}


async def _burst() -> tuple[list, dict, dict]:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test", timeout=120) as c:
        for path in ("/api/v1/health", "/api/v1/jobs"):
            assert (await c.get(path)).status_code == 200, path
        lat: dict[str, list[float]] = collections.defaultdict(list)
        stop = asyncio.Event()

        async def sampler(path: str) -> None:
            while not stop.is_set():
                t = time.monotonic()
                r = await c.get(path)
                assert r.status_code == 200, (path, r.status_code)
                lat[path].append(time.monotonic() - t)
                await asyncio.sleep(0.05)

        samplers = [asyncio.create_task(sampler(p)) for p in ("/api/v1/health", "/api/v1/jobs")]
        await asyncio.sleep(0.3)
        idle = {p: sorted(v) for p, v in lat.items()}
        for v in lat.values():
            v.clear()

        async def post(i: int):
            t = time.monotonic()
            r = await c.post("/api/v1/contact-sales", json=_post(i))
            return r.status_code, time.monotonic() - t, r.json()

        results = await asyncio.gather(*(post(i) for i in range(_N)))
        stop.set()
        await asyncio.gather(*samplers)
        return results, {p: sorted(v) for p, v in lat.items()}, idle


def _p95(xs: list[float]) -> float:
    return xs[min(len(xs) - 1, int(len(xs) * 0.95))]


def test_hung_transport_burst_keeps_the_api_responsive_and_the_wait_cheap(hung_transport):
    from services import mail_outcome

    counts = hung_transport
    results, lat, idle = asyncio.run(_burst())
    durations = sorted(d for _s, d, _b in results)
    summary = {
        "codes": collections.Counter(s for s, _d, _b in results),
        "post_s": (round(durations[0], 2), round(durations[len(durations) // 2], 2), round(durations[-1], 2)),
        **{p: {"idle_p50_ms": round(idle.get(p, [0])[len(idle.get(p, [0])) // 2] * 1000),
               "p95_ms": round(_p95(v) * 1000), "max_ms": round(v[-1] * 1000), "n": len(v)}
           for p, v in lat.items()},
        **counts,
    }
    print("\nD103 load:", summary)

    # Every post is saved and answered pending (the transport never answers),
    # within the wait bound measured from its arrival plus slack.
    assert all(s == 202 and b["delivery"] == "pending" and b["lead_id"] for s, _d, b in results), summary
    assert durations[-1] <= _WAIT_SEC + _EPSILON_SEC, summary

    # Counts, not only wall-clock: the wait is a future, not a 50 ms poll.
    assert counts["max_concurrent_waiters"] <= _CAP, summary
    assert counts["waiters"] + counts["answered_at_cap"] == _N, summary
    # First read + fallback polls at 0.25/0.75/1.75 s of a 2 s wait.
    assert counts["status_of"] <= 5 * counts["waiters"], summary
    # persist + queue per post, plus the reads above, all on the contact executor.
    assert counts["contact_io"] == 2 * _N + counts["status_of"], summary
    assert mail_outcome.waiting_rows() == 0, summary

    # The rest of the API stays responsive meanwhile.
    for path, xs in lat.items():
        assert xs, path
        assert _p95(xs) < 1.0 and xs[-1] < 2.0, (path, summary)


# -- the wait itself ---------------------------------------------------------


@pytest.fixture
def slow_sender(monkeypatch, _isolated):  # noqa: F811
    """A transport that answers after 0.6 s; counts outbox reads."""
    from services import mail_outbox, signup_service

    class _Slow:
        name = "slow"

        def send(self, email):
            time.sleep(0.6)
            return {"ok": True}

    monkeypatch.setattr(signup_service, "get_email_sender", lambda: _Slow())
    reads = collections.Counter()
    real_status = mail_outbox.status_of

    def _status_of(row_id):
        reads["status_of"] += 1
        return real_status(row_id)

    monkeypatch.setattr(mail_outbox, "status_of", _status_of)
    monkeypatch.setattr("src.routers.contact_router.persist_lead",
                        lambda lead: {**lead, "lead_id": "lead-1", "created_at": "2026-12-04T00:00:00+00:00"})
    return reads


def test_the_outbox_outcome_wakes_the_wait_without_polling(slow_sender):
    from fastapi.testclient import TestClient

    t = time.monotonic()
    res = TestClient(app).post("/api/v1/contact-sales", json=_post(1))
    took = time.monotonic() - t
    assert res.status_code == 200 and res.json()["delivery"] == "sent", res.text
    # First read, then at most the 0.25 s fallback read before the 0.6 s
    # send resolves the future. The 50 ms poll read the outbox ~12 times.
    assert slow_sender["status_of"] <= 3, slow_sender
    assert took < 3.0, took


def test_an_outcome_from_another_process_is_still_seen_by_the_fallback(slow_sender, monkeypatch):
    """No in-process signal (another replica recorded it): the backed-off
    read still answers ``sent``, not ``pending``."""
    from fastapi.testclient import TestClient

    monkeypatch.setattr("services.mail_outcome.publish", lambda row_id, state: None)
    res = TestClient(app).post("/api/v1/contact-sales", json=_post(2))
    assert res.status_code == 200 and res.json()["delivery"] == "sent", res.text
    assert 2 <= slow_sender["status_of"] <= 5, slow_sender


def test_the_wait_bound_runs_from_the_request_arrival(hung_transport, monkeypatch):
    """A slow lead save eats into the bound instead of extending it."""
    from fastapi.testclient import TestClient

    from services import contact_leads

    real = contact_leads.persist_lead

    def _slow_persist(lead):
        time.sleep(1.5)
        return real(lead)

    monkeypatch.setattr("src.routers.contact_router.persist_lead", _slow_persist)
    t = time.monotonic()
    res = TestClient(app).post("/api/v1/contact-sales", json=_post(3))
    took = time.monotonic() - t
    assert res.status_code == 202 and res.json()["delivery"] == "pending", res.text
    # 2 s from arrival: 1.5 s saving + at most ~0.5 s waiting (was 1.5 + 2).
    assert took < _WAIT_SEC + 1.0, took
