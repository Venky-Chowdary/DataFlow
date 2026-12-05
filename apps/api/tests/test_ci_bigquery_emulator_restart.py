"""The CI BigQuery emulator gets a new, empty container per BigQuery test module.

goccy/go-googlesql#10: the emulator's wasm SQL parser fails every query once its
memory passes 2 GiB, so a long shard failed whichever BigQuery test ran last
(PR #433, shard 2). See tests/helpers/bigquery_emulator_lifecycle.py.
"""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from tests.helpers import bigquery_emulator_lifecycle as life


# One ``docker inspect`` entry of the container start_ci_databases.sh runs.
_SPEC = {
    "Config": {
        "Image": "ghcr.io/goccy/bigquery-emulator:latest",
        "Cmd": [
            "--project=dataflow-test",
            "--dataset=dataflow",
            "--log-level=error",
            "--database=/tmp/dataflow-bq.db",
        ],
        "Env": ["PATH=/usr/local/bin:/usr/bin"],
    },
    "HostConfig": {
        "RestartPolicy": {"Name": "unless-stopped", "MaximumRetryCount": 0},
        "PortBindings": {
            "9060/tcp": [{"HostIp": "", "HostPort": "9060"}],
            "9050/tcp": [{"HostIp": "", "HostPort": "9050"}],
        },
    },
}

_RUN = [
    "docker",
    "run",
    "-d",
    "--name",
    "dataflow-bigquery-emulator",
    "--restart",
    "unless-stopped",
    "-p",
    "9050:9050",
    "-p",
    "9060:9060",
    "ghcr.io/goccy/bigquery-emulator:latest",
    "--project=dataflow-test",
    "--dataset=dataflow",
    "--log-level=error",
    "--database=/tmp/dataflow-bq.db",
]
_REPLACE = [
    ["docker", "inspect", "dataflow-bigquery-emulator"],
    ["docker", "rm", "-f", "dataflow-bigquery-emulator"],
    _RUN,
]


@pytest.fixture
def docker(monkeypatch):
    calls: list[list[str]] = []

    def run(argv, **_kw):
        calls.append(list(argv))
        out = json.dumps([_SPEC]) if argv[1] == "inspect" else "abc123\n"
        return SimpleNamespace(returncode=0, stdout=out, stderr="")

    monkeypatch.setenv("DATAFLOW_CI_BIGQUERY_CONTAINER", "dataflow-bigquery-emulator")
    monkeypatch.setattr(life, "_last_module", None)
    monkeypatch.setattr(life.shutil, "which", lambda _name: "/usr/bin/docker")
    monkeypatch.setattr(life, "_port_open", lambda: True)
    monkeypatch.setattr(life, "_serving", lambda _t: True)
    monkeypatch.setattr(life.subprocess, "run", run)
    monkeypatch.setattr(life, "_call", lambda method, path: {"tables": []})
    return calls


def test_each_bigquery_module_gets_a_new_container_from_its_own_settings(docker):
    """PR #450 (f2b7ae7c0): REST drops on a grown catalog panicked; a new container starts empty."""
    life.before_test("tests/test_a.py::test_postgres_only")
    life.before_test("tests/test_a.py::test_to_bigquery[1]")
    life.before_test("tests/test_a.py::test_to_bigquery[2]")
    life.before_test("tests/test_b.py::test_bigquery_emulator_case")
    assert docker == _REPLACE + _REPLACE


def test_the_run_argv_keeps_a_bound_host_ip_and_drops_no_restart_policy():
    spec = {
        "Config": {"Image": "img:1", "Cmd": None},
        "HostConfig": {
            "RestartPolicy": {"Name": "no"},
            "PortBindings": {"9050/tcp": [{"HostIp": "127.0.0.1", "HostPort": "19050"}]},
        },
    }
    assert life.run_argv("c", spec) == [
        "run",
        "-d",
        "--name",
        "c",
        "-p",
        "127.0.0.1:19050:9050",
        "img:1",
    ]
    with pytest.raises(RuntimeError, match="names no image"):
        life.run_argv("c", {"Config": {}})


def test_a_replaced_emulator_that_still_lists_tables_fails_loudly(docker, monkeypatch):
    monkeypatch.setattr(
        life, "_call", lambda method, path: {"tables": [{"tableReference": {"tableId": "x"}}]}
    )
    with pytest.raises(RuntimeError, match="still lists tables"):
        life.before_test("tests/test_a.py::test_to_bigquery")


def test_a_failed_replace_or_an_emulator_that_never_serves_fails_loudly(docker, monkeypatch):
    monkeypatch.setattr(
        life.subprocess,
        "run",
        lambda *_a, **_k: SimpleNamespace(returncode=1, stdout="", stderr="No such container"),
    )
    with pytest.raises(
        RuntimeError,
        match="could not replace dataflow-bigquery-emulator: docker inspect failed: No such container",
    ):
        life.before_test("tests/test_a.py::test_bigquery")

    monkeypatch.setattr(
        life.subprocess,
        "run",
        lambda argv, **_k: SimpleNamespace(
            returncode=0, stdout=json.dumps([_SPEC]) if argv[1] == "inspect" else "", stderr=""
        ),
    )
    monkeypatch.setattr(life, "_serving", lambda _t: False)
    with pytest.raises(
        RuntimeError, match="did not serve the tests' dataset within 60 s of being replaced"
    ):
        life.before_test("tests/test_b.py::test_bigquery")


def test_nothing_is_replaced_unless_ci_names_the_container(docker, monkeypatch):
    monkeypatch.delenv("DATAFLOW_CI_BIGQUERY_CONTAINER", raising=False)
    life.before_test("tests/test_x.py::test_bigquery_case")
    assert docker == []


def test_no_emulator_running_means_no_replace(docker, monkeypatch):
    monkeypatch.setattr(life, "_port_open", lambda: False)
    life.before_test("tests/test_a.py::test_bigquery")
    assert docker == []


def test_the_ci_settings_name_the_container_the_start_script_runs():
    from pathlib import Path

    root = Path(__file__).resolve().parents[3]
    assert "DATAFLOW_CI_BIGQUERY_CONTAINER=dataflow-bigquery-emulator" in (
        root / ".github" / "ci-live-engines.vars"
    ).read_text(encoding="utf-8")
    script = (root / ".github" / "scripts" / "start_ci_databases.sh").read_text(encoding="utf-8")
    assert "--name dataflow-bigquery-emulator --restart unless-stopped" in script
    assert "--database=" in script
