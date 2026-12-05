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
failed on a DROP TABLE after the shards were re-balanced). Dropping the leftover
tables over the emulator's REST API does not work either: the listing and the
DELETEs rebuild that same catalog, and once it is past the limit even a fresh
process answers every call, "get projects" included, with the panic (PR #450 CI,
f2b7ae7c0: 14 BigQuery modules errored after one cleanup hit it).

So at each BigQuery module start the helper replaces the container: it reads the
container's own image, command, ports and restart policy from ``docker inspect``,
removes it, and runs it again. A new container has a new writable layer, so the
``--database`` file starts empty and the emulator re-creates only the project and
dataset its flags name. Within a module, ``--restart unless-stopped`` and the
database file still carry the module's own tables across a crash.
"""

from __future__ import annotations

import json
import os
import shutil
import socket
import subprocess
import time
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
    """Give a new BigQuery test module a new, empty emulator (CI only)."""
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
    _replace(container)


def _docker(*argv: str) -> str:
    proc = subprocess.run(  # noqa: S603 - fixed argv, container name from CI config
        ["docker", *argv],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"docker {argv[0]} failed: {proc.stderr.strip()[:300]}")
    return proc.stdout


def run_argv(container: str, spec: dict) -> list[str]:
    """The ``docker run`` argv that starts ``spec`` (one ``docker inspect`` entry) again."""
    config = spec.get("Config") or {}
    host = spec.get("HostConfig") or {}
    argv = ["run", "-d", "--name", container]
    policy = (host.get("RestartPolicy") or {}).get("Name") or ""
    if policy and policy != "no":
        argv += ["--restart", policy]
    for port, binds in sorted((host.get("PortBindings") or {}).items()):
        for bind in binds or []:
            ip = bind.get("HostIp") or ""
            published = f"{ip}:" if ip else ""
            argv += ["-p", f"{published}{bind.get('HostPort') or ''}:{port.split('/', 1)[0]}"]
    image = config.get("Image") or ""
    if not image:
        raise RuntimeError(f"docker inspect {container} names no image")
    return [*argv, image, *(config.get("Cmd") or [])]


def _replace(container: str) -> None:
    try:
        spec = json.loads(_docker("inspect", container))[0]
        argv = run_argv(container, spec)
        _docker("rm", "-f", container)
        _docker(*argv)
    except (RuntimeError, ValueError, IndexError, KeyError, subprocess.SubprocessError) as exc:
        raise RuntimeError(f"could not replace {container}: {exc}") from exc
    if not _serving(60):
        raise RuntimeError(
            f"{container} did not serve the tests' dataset within 60 s of being replaced"
        )
    if _call("GET", _TABLES_PATH + "?maxResults=1").get("tables"):
        raise RuntimeError(
            f"{container} was replaced but its dataset still lists tables; "
            "the next BigQuery module would start on a grown catalog"
        )


def _call(method: str, path: str) -> dict:
    request = urllib.request.Request(f"http://127.0.0.1:{_PORT}{path}", method=method)
    with urllib.request.urlopen(request, timeout=30) as resp:  # noqa: S310 - fixed loopback URL
        body = resp.read()
    return json.loads(body) if body else {}
