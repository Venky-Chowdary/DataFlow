"""https://www.datawrap.io/docs must not 301 to http://host:8080/docs/.

The image listens on the platform port. A directory redirect that includes
that port and the internal scheme exposes it. /docs redirects with a
relative Location.
"""

from __future__ import annotations

from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]


def _configs() -> list[Path]:
    return [
        ROOT / "deploy" / "nginx.conf",
        ROOT / "deploy" / "nginx.conf.template",
        # The shell served apart from the API, and the Helm web config map.
        ROOT / "deploy" / "nginx.static.conf",
        ROOT / "deploy" / "enterprise" / "helm" / "dataflow" / "templates" / "web-configmap.yaml",
    ]


def test_docs_redirect_is_relative_and_hides_the_listen_port():
    for path in _configs():
        text = path.read_text(encoding="utf-8")
        assert "absolute_redirect off;" in text, path
        assert "port_in_redirect off;" in text, path
        assert "location = /docs {" in text, path
        assert "return 301 /docs/;" in text, path
