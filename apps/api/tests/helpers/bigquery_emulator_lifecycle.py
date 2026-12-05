"""Give each BigQuery test module a fresh goccy/bigquery-emulator process in CI.

The emulator parses SQL through go-googlesql, a WebAssembly build whose bridge
keeps memory addresses as int32. Once the process's wasm memory passes 2 GiB,
every query fails with ``googlesqlite: panic runtime error: slice bounds out of
range [-2147467216:]`` (upstream goccy/go-googlesql#10, open, no fix). Memory
grows with the work one process has done, so whichever BigQuery test runs late
in a busy shard fails, whatever it tests (PR #433 CI: shard 2, after the shards
were re-balanced).

CI starts the emulator with ``--database`` (tables live in a file) and
``--restart unless-stopped``, so restarting the container drops the parser's
memory and keeps every table. This helper restarts it before the first test of
each module whose test ids name BigQuery. It is opt-in:
``DATAFLOW_CI_BIGQUERY_CONTAINER`` names the container; unset (local runs, or no
emulator), it does nothing.

A restart alone is not enough: every statement rebuilds the catalog of all the
tables in the project, so the memory a module needs grows with the tables earlier
modules left behind. Most BigQuery route tests do not drop what they write, and
once a shard held enough of them a fresh process passed 2 GiB inside one module
(PR #450 CI, api-tests 2/6: test_overwrite_all_quarantined_keeps_set_aside_destination
failed twice on a DROP TABLE after the shards were re-balanced; it passed in
shard 3 with fewer BigQuery modules before it). So after the restart the helper
also drops the tables earlier modules left in the tests' dataset: each module
starts with a fresh process and an empty catalog, and keeps its own tables
across any mid-module restart.
"""

from __future__ import annotations

import json
import os
import shutil
import socket
import subprocess
import time
import urllib.parse
import urllib.request

_ENV = "DATAFLOW_CI_BIGQUERY_CONTAINER"
_PORT = 9050
_READY_PATH = "/bigquery/v2/projects/dataflow-test/datasets/dataflow"
_TABLES_PATH = _READY_PATH + "/tables"

_last_module: str | None = None


def _wants_restart(nodeid: str) -> bool:
    return "bigquery" in nodeid.lower()


def _serving(timeout_s: float) -> bool:
    """True once the emulator answers the tests' dataset over HTTP."""
    deadline = time.monotonic() + timeout_s
    url = f"http://127.0.0.1:{_PORT}{_READY_PATH}"
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=2) as resp:  # noqa: S310 - fixed loopback URL
                if resp.status == 200:
                    return True
        except OSError:
            pass
        time.sleep(0.5)
    return False


def _port_open() -> bool:
    try:
        with socket.create_connection(("127.0.0.1", _PORT), timeout=1):
            return True
    except OSError:
        return False


def before_test(nodeid: str) -> None:
    """Restart the emulator when a new BigQuery test module starts (CI only)."""
    global _last_module
    container = os.getenv(_ENV, "").strip()
    if not container or not _wants_restart(nodeid):
        return
    module = nodeid.split("::", 1)[0]
    if module == _last_module:
        return
    _last_module = module
    if not shutil.which("docker") or not _port_open():
        return
    _restart(container)
    _drop_leftover_tables(container)


def _restart(container: str) -> None:
    proc = subprocess.run(  # noqa: S603 - fixed argv, container name from CI config
        ["docker", "restart", "--time", "5", container],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"could not restart {container}: {proc.stderr.strip()[:300]}")
    if not _serving(60):
        raise RuntimeError(f"{container} did not serve the tests' dataset within 60 s of a restart")


def _call(method: str, path: str) -> dict:
    request = urllib.request.Request(f"http://127.0.0.1:{_PORT}{path}", method=method)
    with urllib.request.urlopen(request, timeout=30) as resp:  # noqa: S310 - fixed loopback URL
        body = resp.read()
    return json.loads(body) if body else {}


def _leftover_tables() -> list[str]:
    names: list[str] = []
    token = ""
    while True:
        query = {"maxResults": "1000"}
        if token:
            query["pageToken"] = token
        page = _call("GET", _TABLES_PATH + "?" + urllib.parse.urlencode(query))
        names += [str(t["tableReference"]["tableId"]) for t in page.get("tables") or []]
        token = str(page.get("nextPageToken") or "")
        if not token:
            return names


def _drop_leftover_tables(container: str) -> None:
    """Empty the tests' dataset; one restart covers a DROP the emulator panics on."""
    last = ""
    for attempt in range(2):
        try:
            for name in _leftover_tables():
                _call("DELETE", f"{_TABLES_PATH}/{urllib.parse.quote(name, safe='')}")
            if not _leftover_tables():
                return
            last = "tables were still listed after they were dropped"
        except (OSError, ValueError, KeyError) as exc:  # HTTPError/URLError are OSErrors
            last = f"{type(exc).__name__}: {str(exc)[:200]}"
        if attempt == 0:
            _restart(container)
    raise RuntimeError(
        f"{container} kept tables from earlier test modules after a restart ({last}); "
        "the next BigQuery module would start on a grown catalog"
    )
