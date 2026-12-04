"""D447: worker threads must never run out silently.

QA round 82/83: after a day or two of uptime every job, schedule run and
SFTP / MongoDB / Kafka connector test failed ``can't start new thread`` for
eight hours, while SQL connector tests (no driver threads) still passed. The
API process had leaked threads. Each test below counts live threads (or the
objects that own them) around N repetitions of one operation and failed on
the pre-fix code (measured, see each test).
"""

from __future__ import annotations

import socket
import threading
import time

import pytest

pytestmark = pytest.mark.timeout(180)


def _helpers(prefix: str) -> list[threading.Thread]:
    return [t for t in threading.enumerate() if t.name.startswith(prefix) or prefix in t.name]


@pytest.fixture
def hung_release():
    gate = threading.Event()
    yield gate
    gate.set()


# -- probes abandoned at their deadline -----------------------------------------


def test_upsert_key_door_bounds_abandoned_catalog_probes(monkeypatch, hung_release):
    """A source that never answers: 25 schedule saves / plans used to leave 25
    ``upsert-key-door`` threads behind (pre-fix: 25 live after 25 calls)."""
    from services import platform_capacity, upsert_key_door

    platform_capacity.reset_for_tests()
    monkeypatch.setattr(upsert_key_door, "PROBE_SECONDS", 0.01)
    monkeypatch.setattr(
        "services.source_schema_authority._saved_source_endpoint",
        lambda *a, **k: hung_release.wait(30) and None,
    )
    before = len(_helpers("upsert-key-door"))
    for _ in range(25):
        assert upsert_key_door._catalog_key("c1", "t", "", "") is None  # unknown, never "no key"
    time.sleep(0.05)
    leaked = len(_helpers("upsert-key-door")) - before
    assert leaked <= 4, f"{leaked} abandoned catalog probes still running"
    hung_release.set()
    deadline = time.monotonic() + 5
    while _helpers("upsert-key-door") and time.monotonic() < deadline:
        time.sleep(0.02)
    # Reclaimed: once the source answers the next probe runs again (AC-5).
    monkeypatch.setattr(
        "services.source_schema_authority._saved_source_endpoint", lambda *a, **k: None
    )
    monkeypatch.setattr(upsert_key_door, "PROBE_SECONDS", 2.0)
    assert upsert_key_door._catalog_key("c1", "t", "", "") is None
    assert not _helpers("upsert-key-door")


def test_schedule_source_probe_bounds_abandoned_probes(monkeypatch, hung_release):
    """Same for the schedule create / PATCH source probe (pre-fix: 25 live)."""
    from services import platform_capacity, schedule_source_probe

    platform_capacity.reset_for_tests()
    monkeypatch.setattr(schedule_source_probe, "PROBE_SECONDS", 0.01)
    monkeypatch.setattr(
        "services.dest_precount.destination_table_exists",
        lambda *a, **k: hung_release.wait(30),
    )
    before = len(_helpers("schedule-source-probe"))
    for _ in range(25):
        assert schedule_source_probe._bounded_exists("postgresql", {}, "s", "t") is None
    time.sleep(0.05)
    leaked = len(_helpers("schedule-source-probe")) - before
    assert leaked <= 4, f"{leaked} abandoned schedule source probes still running"
    hung_release.set()
    deadline = time.monotonic() + 5
    while _helpers("schedule-source-probe") and time.monotonic() < deadline:
        time.sleep(0.02)
    monkeypatch.setattr(schedule_source_probe, "PROBE_SECONDS", 2.0)
    monkeypatch.setattr("services.dest_precount.destination_table_exists", lambda *a, **k: True)
    assert schedule_source_probe._bounded_exists("postgresql", {}, "s", "t") is True
