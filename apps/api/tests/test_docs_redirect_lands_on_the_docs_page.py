"""https://www.datawrap.io/docs must land on the docs page, safely.

The image listens on the platform port behind a TLS-terminating proxy. nginx's
own directory redirect sent ``/docs`` to ``http://host:8080/docs/`` (port and
an http downgrade). The app's docs page is the hash route ``#/docs``; the built
``docs/`` folder holds only its images (no ``index.html``), so ``/docs/`` is a
403. Every web config (compose, the Railway template, the static shell and the
Helm config map) therefore redirects ``/docs`` and ``/docs/`` to
``/#/docs`` with a relative ``Location``, keeps the query string, and answers
the redirect with the full SPA security-header set (``add_header`` is not
inherited into a location that sets its own, so a separate redirect location
dropped them all).

The behavioural leg runs real nginx (``DATAWRAP_TEST_NGINX_BIN`` or ``nginx``
on PATH) and skips without it; the static leg runs everywhere.
"""

from __future__ import annotations

import re
import subprocess  # nosec B404 - runs the local nginx binary under test
import sys
import urllib.error
import urllib.request
from pathlib import Path

import pytest

_TESTS = Path(__file__).resolve().parent
if str(_TESTS) not in sys.path:
    sys.path.insert(0, str(_TESTS))

REPO = Path(__file__).resolve().parents[3]
TEMPLATE = REPO / "deploy" / "nginx.conf.template"
COMPOSE = REPO / "deploy" / "nginx.conf"
STATIC = REPO / "deploy" / "nginx.static.conf"
HELM = "helm web-configmap.yaml"
CONFIGS = [TEMPLATE, COMPOSE, STATIC, HELM]
IDS = ["nginx.conf.template", "nginx.conf", "nginx.static.conf", "helm"]

#: Every SPA response carries these (CSP too where the config defines one).
HEADERS = {
    "X-Frame-Options": "DENY",
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "strict-origin-when-cross-origin",
    "Permissions-Policy": "geolocation=(), microphone=(), camera=()",
    "Cross-Origin-Opener-Policy": "same-origin",
    "Cross-Origin-Resource-Policy": "same-origin",
    "Cache-Control": "no-cache",
}


def _helm_text() -> str:
    from test_helm_chart_static import _component, _kind, _lite

    objects = _lite()
    return next(c for c in _kind(objects, "ConfigMap") if _component(c) == "web")["data"]["default.conf"]


def _text(conf) -> str:
    return _helm_text() if conf == HELM else Path(conf).read_text(encoding="utf-8")


def _csp(text: str) -> str | None:
    found = re.search(r'set \$dw_csp "([^"]+)";', text)
    return found.group(1) if found else None


def _blocks_with_docs_redirect(text: str) -> list[str]:
    """Each top-level location block whose body redirects to the docs page."""
    blocks = re.findall(r"\n(\s*)location ([^{]+)\{\n(.*?)\n\1\}", text, re.S)
    return [body for _indent, _match, body in blocks if "#/docs" in body]


# ------------------------------------------------------------------ static (CI)


@pytest.mark.parametrize("conf", CONFIGS, ids=IDS)
def test_the_docs_redirect_is_relative_and_keeps_the_header_set(conf):
    text = _text(conf)
    assert "absolute_redirect off;" in text and "port_in_redirect off;" in text
    assert "return 301 /docs/;" not in text, "/docs/ has no index.html: that redirect is a 403"
    bodies = _blocks_with_docs_redirect(text)
    assert len(bodies) == 1, "exactly one location redirects to the docs page"
    body = bodies[0]
    assert re.search(r'return 301 "/\$is_args\$args#/docs";', body), body
    names = dict(HEADERS)
    if _csp(text):
        names["Content-Security-Policy"] = "$dw_csp"
    for name in names:
        assert re.search(rf"add_header {name} ", body), (name, body)


# ------------------------------------------------------------------ real nginx


def _render(conf, tmp: Path, port: int, html: Path) -> str:
    import test_r12_d11_mcp_routes_answer_json as harness

    dead = f"http://127.0.0.1:{harness._free_port()}"
    if conf == TEMPLATE:
        return harness._render(TEMPLATE, port, harness._start_nginx_values(f"{dead}/api/v1"), html)
    text = _text(conf)
    text = re.sub(r"listen \S+;", f"listen 127.0.0.1:{port};", text, count=1)
    text = re.sub(r"proxy_pass http://[^/;\s]+", f"proxy_pass {dead}", text)
    text = text.replace("root /usr/share/nginx/html;", f"root {html};")
    return text.replace("/var/log/nginx/access.log", str(tmp / "access.log"))


@pytest.fixture(params=CONFIGS, ids=IDS)
def served(request, tmp_path):
    import test_r12_d11_mcp_routes_answer_json as harness

    nginx = harness._nginx_bin()
    html = tmp_path / "html"
    (html / "docs").mkdir(parents=True)
    (html / "index.html").write_text("<!DOCTYPE html><html><body>spa</body></html>", encoding="utf-8")
    (html / "docs" / "pipeline.png").write_bytes(b"png")  # the folder the build ships
    port = harness._free_port()
    server_conf = tmp_path / "default.conf"
    text = _render(request.param, tmp_path, port, html)
    server_conf.write_text(text, encoding="utf-8")
    main = harness._main_conf(tmp_path, server_conf)
    check = subprocess.run(  # nosec B603 - local nginx -t
        [nginx, "-t", "-c", str(main), "-p", str(tmp_path)], capture_output=True, text=True
    )
    assert check.returncode == 0, check.stderr
    proc = subprocess.Popen(  # nosec B603 - local nginx under test
        [nginx, "-c", str(main), "-p", str(tmp_path)], stdout=subprocess.PIPE, stderr=subprocess.PIPE
    )
    try:
        harness._wait_port(port)
        yield port, _csp(text)
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()


def _get(port: int, path: str, proto: str = "https"):
    class _NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *args, **kwargs):  # noqa: D401
            return None

    req = urllib.request.Request(
        f"http://127.0.0.1:{port}{path}",
        headers={"Host": "www.example.test", "X-Forwarded-Proto": proto},
    )
    try:
        with urllib.request.build_opener(_NoRedirect).open(req, timeout=30) as resp:  # nosec B310
            return resp.status, resp.headers
    except urllib.error.HTTPError as err:
        return err.code, err.headers


def _assert_headers(headers, csp: str | None, where: str) -> None:
    for name, value in HEADERS.items():
        assert headers.get_all(name) == [value], (where, name, headers.get_all(name))
    if csp:
        assert headers.get_all("Content-Security-Policy") == [csp], where


@pytest.mark.parametrize(
    ("path", "location"),
    [
        ("/docs", "/#/docs"),
        ("/docs/", "/#/docs"),
        ("/docs?ref=nav&utm_source=x", "/?ref=nav&utm_source=x#/docs"),
        ("/docs/?ref=nav", "/?ref=nav#/docs"),
    ],
)
def test_real_nginx_sends_docs_to_the_docs_page(served, path, location):
    port, csp = served
    status, headers = _get(port, path)
    assert status == 301, (path, status)
    got = headers.get("Location")
    assert got == location, (path, got)
    assert not got.startswith("http") and f":{port}" not in got, got
    _assert_headers(headers, csp, f"301 {path}")
    status, headers = _get(port, got.split("#", 1)[0])
    assert status == 200, got
    _assert_headers(headers, csp, f"200 {got}")


def test_real_nginx_still_serves_the_docs_images(served):
    port, _csp_value = served
    status, _headers = _get(port, "/docs/pipeline.png")
    assert status == 200
