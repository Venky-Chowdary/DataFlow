"""CI exports every connection-setting spelling the live tests read (decisions 5, 6).

The suite reads a dozen names per engine (PGHOST, PG_HOST, P2_PG_*,
DATAFLOW_PG_TEST_DSN, DATAFLOW_TEST_MYSQL_*, DATAFLOW_TEST_PGVECTOR_PORT, ...).
CI set a few, so live PostgreSQL / MySQL / Mongo tests skipped next to a
running engine. ``.github/ci-live-engines.vars`` is the one list; the jobs that
start those engines load it.
"""

from __future__ import annotations

import importlib
import json
import re
import sys
from pathlib import Path

import pytest
import yaml

API = Path(__file__).resolve().parents[1]
REPO = API.parents[1]
ENV_FILE = REPO / ".github" / "ci-live-engines.vars"
if str(API / "tests") not in sys.path:
    sys.path.insert(0, str(API / "tests"))


def _env() -> dict[str, str]:
    out = {}
    for raw in ENV_FILE.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if line and not line.startswith("#"):
            key, _, value = line.partition("=")
            out[key] = value
    return out


def test_env_file_covers_the_names_gated_tests_read() -> None:
    env = _env()
    for name in (
        "PGHOST", "DATAFLOW_PG_TEST_DSN", "DATAFLOW_TEST_PG_DSN", "PG_HOST", "P2_PG_HOST",
        "DATAFLOW_PG_HOST", "R11_PG_LOGICAL_HOST", "DATAFLOW_TEST_PGVECTOR_PORT",
        "MYSQL_PASSWORD", "DATAFLOW_TEST_MYSQL_HOST", "DATAFLOW_MYSQL_USER", "P2_MYSQL_HOST",
        "DATAFLOW_TEST_MONGO_URI", "DATAFLOW_LIVE_MONGO_URI", "MONGO_URI", "P2_MONGO_URI",
    ):
        assert env.get(name), name


def test_env_file_never_switches_product_configuration() -> None:
    # The product reads these as its own stores / lease backend / auth state;
    # setting them would change every TestClient test in the shard.
    env = _env()
    for name in ("MONGODB_URI", "REDIS_URL", "DATAFLOW_REDIS_URL", "DATAFLOW_CDC_LEASE_REDIS_URL", "DATABASE_URL"):
        assert name not in env, name
    assert not any("PASSWORD" in k and "MSSQL" in k for k in env), "SQL Server password is per-run"


def test_jobs_that_start_the_engines_load_the_env_file() -> None:
    action = (REPO / ".github" / "actions" / "ci-services" / "action.yml").read_text(encoding="utf-8")
    assert ".github/ci-live-engines.vars" in action and "GITHUB_ENV" in action
    nightly = yaml.safe_load((REPO / ".github" / "workflows" / "full-suite.yml").read_text(encoding="utf-8"))
    steps = nightly["jobs"]["engine-suite"]["steps"]
    load = [i for i, s in enumerate(steps) if ".github/ci-live-engines.vars" in str(s.get("run", ""))]
    suite = [i for i, s in enumerate(steps) if "python -m pytest tests" in str(s.get("run", ""))]
    assert load and suite and load[0] < suite[0]


@pytest.mark.parametrize(
    ("module", "attr", "env", "value"),
    [
        ("test_pgvector_m7_live", "_PG_PORT", "DATAFLOW_TEST_PGVECTOR_PORT", "5432"),
        ("test_cdc_postgres_vector_live", "PGVECTOR_PORT", "DATAFLOW_TEST_PGVECTOR_PORT", "5432"),
        ("test_mx3_20_cdc_catchup_false_failure", "_MYSQL_PORT", "DATAFLOW_TEST_MYSQL_PORT", "3306"),
    ],
)
def test_live_modules_take_the_port_from_the_environment(module, attr, env, value, monkeypatch) -> None:
    """Compose-lab ports (pgvector 5434, MySQL 3307) were hard-coded; CI serves
    pgvector and MySQL on 5432 / 3306, so these modules skipped there."""
    monkeypatch.setenv(env, value)
    sys.modules.pop(module, None)
    mod = importlib.import_module(module)
    try:
        assert getattr(mod, attr) == int(value)
    finally:
        sys.modules.pop(module, None)


# ── review 4: GITHUB_ENV outranks job-level env ────────────────────────────
# A value appended to $GITHUB_ENV replaces a job-level `env:` value for every
# later step; only a step-level `env:` outranks it. A job that loads the vars
# file must therefore not also set any of its keys at job level (that value
# would silently lose), and a step that needs another value sets it on itself.


def _workflows() -> dict[str, dict]:
    return {
        path.name: yaml.safe_load(path.read_text(encoding="utf-8"))
        for path in sorted((REPO / ".github" / "workflows").glob("*.yml"))
    }


def _loads_vars_file(job: dict) -> bool:
    for step in job.get("steps") or []:
        run = str(step.get("run", ""))
        if ".github/ci-live-engines.vars" in run and "GITHUB_ENV" in run:
            return True
        if str(step.get("uses", "")).rstrip("/") == "./.github/actions/ci-services":
            return True
    return False


def test_no_job_level_env_key_is_also_exported_from_the_vars_file() -> None:
    keys = set(_env())
    loaders = []
    for wf_name, wf in _workflows().items():
        for job_name, job in (wf.get("jobs") or {}).items():
            if not _loads_vars_file(job):
                continue
            loaders.append(f"{wf_name}:{job_name}")
            clash = sorted(keys & set((job.get("env") or {})))
            assert not clash, (
                f"{wf_name} job {job_name} sets {clash} at job level, but also loads "
                ".github/ci-live-engines.vars into GITHUB_ENV, which wins over job-level env; "
                "drop them, or set a different value at step level"
            )
    assert "full-suite.yml:engine-suite" in loaders and "ci.yml:api-tests" in loaders


def test_the_nightly_suite_gets_the_mysql_root_password_its_container_has() -> None:
    import re

    steps = _workflows()["full-suite.yml"]["jobs"]["engine-suite"]["steps"]
    start = next(s for s in steps if "MYSQL_ROOT_PASSWORD=" in str(s.get("run", "")))
    container_root = re.search(r"MYSQL_ROOT_PASSWORD=(\S+)", start["run"]).group(1)
    suite = next(s for s in steps if "python -m pytest tests" in str(s.get("run", "")))
    # Step-level env outranks the vars file's DATAFLOW_TEST_MYSQL_ROOT_PASSWORD.
    assert (suite.get("env") or {}).get("DATAFLOW_TEST_MYSQL_ROOT_PASSWORD") == container_root
    if container_root != _env()["DATAFLOW_TEST_MYSQL_ROOT_PASSWORD"]:
        assert suite["env"]["DATAFLOW_TEST_MYSQL_ROOT_PASSWORD"] == container_root


def test_workflow_comments_do_not_claim_job_level_env_beats_github_env() -> None:
    for wf_name in ("full-suite.yml", "ci.yml"):
        text = (REPO / ".github" / "workflows" / wf_name).read_text(encoding="utf-8")
        for wrong in ("would win over", "Job-level env above wins", "overrides the ci-live-engines.vars value"):
            assert wrong not in text, f"{wf_name}: {wrong!r} is wrong; GITHUB_ENV outranks job-level env"


# ── final review B2: the last two unexpected-skip families in api-tests ────


def test_streaming_readback_dials_the_postgres_the_environment_names(monkeypatch) -> None:
    """test_streaming_readback hard-coded localhost:5433 / postgres:postgres, a
    compose-lab spelling; CI's PostgreSQL is PGHOST:PGPORT as dataflow."""
    import types

    seen: dict = {}
    fake = types.SimpleNamespace(connect=lambda **kw: seen.update(kw) or object())
    monkeypatch.setitem(sys.modules, "psycopg2", fake)
    for name, value in {"PGHOST": "127.0.0.1", "PGPORT": "5432", "PGUSER": "dataflow",
                        "PGPASSWORD": "dataflow", "PGDATABASE": "dataflow"}.items():
        monkeypatch.setenv(name, value)
    sys.modules.pop("test_streaming_readback", None)
    mod = importlib.import_module("test_streaming_readback")
    mod._pg_conn()
    assert (seen["host"], int(seen["port"]), seen["user"], seen["dbname"]) == (
        "127.0.0.1", 5432, "dataflow", "dataflow"
    )
    assert _env()["PGPORT"] == "5432" and _env()["PGHOST"] == "127.0.0.1"


def test_the_mysql_ca_reaches_the_tls_tests_in_every_job_that_starts_mysql() -> None:
    """DATAFLOW_TEST_MYSQL_CA: MySQL 8 generates ca.pem on first boot; the jobs
    copy it out of the container and export it, so the TLS tests run instead
    of skipping (they were the last unexpected skips of api-tests 6/6)."""
    script = (REPO / ".github" / "scripts" / "start_ci_databases.sh").read_text(encoding="utf-8")
    start_mysql = script[script.index("start_mysql() {"):script.index("start_mongo() {")]
    assert "docker cp dataflow-ci-mysql:/var/lib/mysql/ca.pem" in start_mysql
    assert 'DATAFLOW_TEST_MYSQL_CA=' in start_mysql and "GITHUB_ENV" in start_mysql
    nightly = yaml.safe_load((REPO / ".github" / "workflows" / "full-suite.yml").read_text(encoding="utf-8"))
    runs = "\n".join(str(s.get("run", "")) for s in nightly["jobs"]["engine-suite"]["steps"])
    assert "/var/lib/mysql/ca.pem" in runs and "DATAFLOW_TEST_MYSQL_CA=" in runs
    manifest = json.loads((API / "scripts" / "live_engine_jobs.json").read_text(encoding="utf-8"))
    entries = [e for j in manifest["jobs"].values() for e in j.get("expected_skips") or []]
    assert not [e for e in entries if "DATAFLOW_TEST_MYSQL_CA" in e["reason"]], "the CA is wired, not allowlisted"


def test_the_test_jobs_install_the_versions_the_image_ships() -> None:
    """Final review L3: api-tests (ci-services action) and the nightly install
    the dev requirements under constraints-image.txt, the image's lock, so the
    suite tests the shipped versions."""
    action = (REPO / ".github" / "actions" / "ci-services" / "action.yml").read_text(encoding="utf-8")
    assert "pip install -r requirements-dev.txt -c constraints-image.txt" in action
    nightly = (REPO / ".github" / "workflows" / "full-suite.yml").read_text(encoding="utf-8")
    assert "pip install -r apps/api/requirements-dev.txt -c apps/api/constraints-image.txt" in nightly


@pytest.mark.parametrize(
    ("module", "attr", "user_key"),
    [
        ("test_privilege_probe_grant_signals", "ADMIN", "user"),
        ("test_widen_respects_existing_carrier", "PG", "username"),
        ("test_row_contract_quarantine_accounting", "PG", "username"),
        ("test_auto_create_rollback_never_drops_existing", "PG", "username"),
    ],
)
def test_shard4_live_pg_modules_take_the_postgres_from_the_environment(module, attr, user_key, monkeypatch) -> None:
    """api-tests 4/6 (run 43447695514): 5 skips "local postgres unavailable" —
    both modules hard-coded the compose lab's localhost:5433 as postgres.
    The same in 1/6 (row_contract_quarantine_accounting, auto_create_rollback)."""
    for name, value in {"PGHOST": "127.0.0.1", "PGPORT": "5432", "PGUSER": "dataflow",
                        "PGPASSWORD": "dataflow", "PGDATABASE": "dataflow"}.items():
        monkeypatch.setenv(name, value)
    sys.modules.pop(module, None)
    cfg = getattr(importlib.import_module(module), attr)
    assert (cfg["host"], cfg["port"], cfg[user_key]) == ("127.0.0.1", 5432, "dataflow")


def test_keyed_readback_live_tests_take_both_engines_from_the_environment(monkeypatch) -> None:
    """The local shard-4 reproduction: 5 skips, "local postgres unavailable" and
    "local mysql unavailable". The module hard-coded the compose lab's
    localhost:5433 (postgres) and 127.0.0.1:3307 (root), neither of which CI starts."""
    env = {"PGHOST": "127.0.0.1", "PGPORT": "5432", "PGUSER": "dataflow", "PGPASSWORD": "dataflow",
           "PGDATABASE": "dataflow", "MYSQL_HOST": "127.0.0.1", "MYSQL_PORT": "3306",
           "MYSQL_USER": "dataflow", "MYSQL_PASSWORD": "dataflow", "MYSQL_DATABASE": "dataflow"}
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    sys.modules.pop("test_keyed_readback_scope", None)
    mod = importlib.import_module("test_keyed_readback_scope")
    assert (mod.PG["host"], mod.PG["port"], mod.PG["username"]) == ("127.0.0.1", 5432, "dataflow")
    assert (mod.MYSQL["host"], mod.MYSQL["port"], mod.MYSQL["username"]) == ("127.0.0.1", 3306, "dataflow")


def test_the_rule_compiler_catalog_tests_reach_the_postgres_the_environment_names(monkeypatch) -> None:
    """PR 424 CI, api-tests 2/6 (run 43447695514): 3 skips "Postgres is not
    accepting connections". The module ran `sudo -u postgres psql` and a bare
    `pg_isready` against a host-local server; CI's PostgreSQL is the container
    at PGHOST:PGPORT."""
    env = {"PGHOST": "127.0.0.1", "PGPORT": "5432", "PGUSER": "dataflow",
           "PGPASSWORD": "dataflow", "PGDATABASE": "dataflow"}
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    seen: dict = {}

    class _Cur:
        description = [("?column?",)]

        def execute(self, sql):
            seen["sql"] = sql

        def fetchall(self):
            return [(1,)]

        def close(self):
            pass

    class _Conn:
        autocommit = False

        def cursor(self):
            return _Cur()

        def close(self):
            pass

    def _connect(**kwargs):
        seen["kwargs"] = kwargs
        return _Conn()

    import psycopg2

    monkeypatch.setattr(psycopg2, "connect", _connect)
    sys.modules.pop("test_rule_compiler_postgres_catalog", None)
    mod = importlib.import_module("test_rule_compiler_postgres_catalog")
    monkeypatch.setattr(mod.subprocess, "run", lambda *a, **k: (_ for _ in ()).throw(AssertionError(a)))
    assert mod._postgres_up()
    out = mod._psql("SELECT 1")
    assert (out.returncode, out.stdout.strip()) == (0, "1")
    assert {k: seen["kwargs"][k] for k in ("host", "port", "user", "dbname")} == {
        "host": "127.0.0.1", "port": 5432, "user": "dataflow", "dbname": "dataflow"}


# start_ci_databases.sh service → the live_engine_jobs.json engine whose tokens name it.
_STARTED_ENGINE = {
    "postgres": "postgresql", "postgres-cdc": "postgresql", "mysql": "mysql",
    "mysql-forcedpk": "mysql", "mariadb": "mysql", "mongo": "mongodb", "redis": "redis",
    "sqlserver": "sqlserver", "oracle": "oracle", "kafka": "kafka", "gcs": "gcs",
    "adls": "adls", "bigquery": "bigquery",
}


#: ``services:`` container image → engine (a job may start an engine that way).
_SERVICE_IMAGE_ENGINE = {
    "redis": "redis", "postgres": "postgresql", "pgvector/pgvector": "postgresql",
    "mysql": "mysql", "mariadb": "mysql", "mongo": "mongodb",
    "mcr.microsoft.com/mssql/server": "sqlserver", "gvenzl/oracle-free": "oracle",
    "gvenzl/oracle-xe": "oracle", "apache/kafka": "kafka", "bitnami/kafka": "kafka",
}
#: Engines a job runs inside the test process (no service to start): SQLite and
#: the file formats (in_process_engines_about), Snowflake through fakesnow.
_IN_PROCESS = {"sqlite", "files", "snowflake"}
#: A host job may start engines for suites no live-skips job judges. api-and-web
#: starts fake-gcs and Azurite (ci-services) for the web desktop-lab
#: postgresql->gcs / ->adls cells; its cdc-matrix and warehouse-sku junit files
#: hold only their own pytest selections, which never touch either emulator.
_HOST_ONLY = {"api-and-web": {"gcs", "adls"}}
_START = re.compile(r"(?:^|[\s;&|])(?:bash|sh)\s+\S*start_ci_databases\.sh((?:[ \t]+[a-z-]+)+)")


def _started_services(run: str) -> set[str]:
    """Services ``start_ci_databases.sh`` is invoked with in a run block (comments skipped)."""
    out: set[str] = set()
    for raw in run.splitlines():
        line = raw.split(" #", 1)[0]
        if line.strip().startswith("#"):
            continue
        for found in _START.finditer(line):
            out |= set(found.group(1).split())
    return out


def _engines_started_by(job: dict) -> set[str]:
    """Every engine a workflow job starts: script steps, the ci-services action, services:."""
    action = yaml.safe_load(
        (REPO / ".github" / "actions" / "ci-services" / "action.yml").read_text(encoding="utf-8")
    )
    steps = list(job.get("steps") or [])
    if any(str(st.get("uses", "")).rstrip("/") == "./.github/actions/ci-services" for st in steps):
        steps += action["runs"]["steps"]
    services: set[str] = set()
    for step in steps:
        services |= _started_services(str(step.get("run", "")))
    unknown = services - set(_STARTED_ENGINE)
    assert not unknown, f"map these start_ci_databases.sh services to an engine: {sorted(unknown)}"
    started = {_STARTED_ENGINE[svc] for svc in services}
    for name, svc in (job.get("services") or {}).items():
        image = str((svc or {}).get("image") or "").split(":", 1)[0]
        assert image in _SERVICE_IMAGE_ENGINE, f"services.{name}: map image {image!r} to an engine"
        started.add(_SERVICE_IMAGE_ENGINE[image])
    return started


def _live_job_hosts() -> dict[str, tuple[str, str]]:
    """live_engine_jobs.json job → (workflow, the workflow job that runs it).

    A job is hosted by the same-named job of its workflow, else by the job that
    runs ``check_live_skips.py --job <name>`` on its junit (cdc-matrix and
    warehouse-sku run inside api-and-web).
    """
    jobs = json.loads((API / "scripts" / "live_engine_jobs.json").read_text(encoding="utf-8"))["jobs"]
    workflows = _workflows()
    hosts: dict[str, tuple[str, str]] = {}
    for name, spec in jobs.items():
        wf_name = Path(str(spec.get("workflow") or "")).name
        wf_jobs = (workflows.get(wf_name) or {}).get("jobs") or {}
        if name in wf_jobs:
            hosts[name] = (wf_name, name)
            continue
        marker = re.compile(rf"check_live_skips\.py\s+--job\s+{re.escape(name)}(?![\w-])")
        runners = [j for j, body in wf_jobs.items()
                   if any(marker.search(str(st.get("run", ""))) for st in body.get("steps") or [])]
        assert len(runners) == 1, f"{name}: no single {wf_name} job runs it ({runners})"
        hosts[name] = (wf_name, runners[0])
    return hosts


def test_every_live_engine_job_is_found_in_its_workflow() -> None:
    hosts = _live_job_hosts()
    assert hosts["cdc-matrix"] == hosts["warehouse-sku"] == ("ci.yml", "api-and-web")
    assert hosts["engine-suite"] == ("full-suite.yml", "engine-suite")


def test_every_engine_a_strict_live_job_starts_is_one_of_its_engines() -> None:
    """A skip naming an engine the job started but did not declare is miscounted.

    cdc-sqlserver started MongoDB for the D349 Mongo -> SQL Server route while its
    entry still read [sqlserver, postgresql, mysql]: check_live_skips judges a
    skip by the job's declared engines, so a MongoDB skip there would not have
    been charged to the job that started MongoDB.

    Every job in live_engine_jobs.json is checked, in its own workflow, with
    what its host starts through script steps, the ci-services action and
    ``services:`` containers. A host that runs several junit jobs (api-and-web:
    cdc-matrix, warehouse-sku) is checked against their engines together,
    plus what it starts for suites no junit job judges (``_HOST_ONLY``); each
    hosted job must have every service engine it declares started there.
    """
    jobs = json.loads((API / "scripts" / "live_engine_jobs.json").read_text(encoding="utf-8"))["jobs"]
    workflows = _workflows()
    by_host: dict[tuple[str, str], list[str]] = {}
    for name, host in _live_job_hosts().items():
        by_host.setdefault(host, []).append(name)
    problems: dict[str, object] = {}
    for (wf_name, job_name), hosted in by_host.items():
        started = _engines_started_by(workflows[wf_name]["jobs"][job_name])
        declared = set().union(*(set(jobs[n].get("engines") or []) for n in hosted))
        extra = sorted(started - declared - _HOST_ONLY.get(job_name, set()))
        if extra:
            problems[f"{wf_name}:{job_name}"] = extra
        if hosted != [job_name]:
            for name in hosted:
                absent = sorted(set(jobs[name].get("engines") or []) - _IN_PROCESS - started)
                if absent:
                    problems[f"{name} (in {job_name}) declares, not started"] = absent
    assert not problems, problems
