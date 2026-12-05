"""D103 AC-2 — a Contact Sales send failure shows an error, never "sent".

Verify sweep (4871b9699): ``POST /api/v1/contact-sales`` answered
``{"ok": true, "queued": true}`` (the form's "Request received, we usually
reply within one business day") as soon as the outbox row was queued — with
``DATAWRAP_EMAIL_PROVIDER=smtp`` and no SMTP host, and when the provider
refused the mail. The send ran later on the mail lane, and a missing SMTP host
was even treated as retryable.

Now the route waits a short bound for the row's outcome. Missing
configuration fails at once (not retryable) and answers 503; a provider
refusal answers 502; both say ``mail_not_sent`` with ``lead_saved: true``
(AC-1: the lead is kept). A transient failure being retried, or a send still
in flight when the bound runs out, answers 202 ``delivery: pending``. No real
mail: SMTP and HTTP transports fail the test if called.
"""
from __future__ import annotations

import threading
import types

import pytest
from fastapi.testclient import TestClient

from src.main import app


@pytest.fixture()
def client():
    return TestClient(app)


@pytest.fixture(autouse=True)
def _isolated(monkeypatch, tmp_path):
    from services import email_quota, form_token, mail_outbox
    from services.email_sender import ConsoleEmailSender, reset_email_sender
    from src.routers import contact_router

    contact_router._RATE_STORE.clear()
    monkeypatch.setattr(form_token, "check", lambda *a, **k: {"ok": True, "reason": "ok"})
    monkeypatch.setattr(mail_outbox, "data_dir", lambda: tmp_path)
    monkeypatch.setattr(mail_outbox, "mongo_database", lambda: None)
    for name in ("TURNSTILE_SECRET", "TURNSTILE_SITE_KEY", "SALES_EMAIL", "SMTP_HOST",
                 "SMTP_USER", "SMTP_PASSWORD", "RESEND_API_KEY", "CONTACT_MAIL_WAIT_SEC"):
        monkeypatch.delenv(f"DATAWRAP_{name}", raising=False)
        monkeypatch.delenv(f"DATAFLOW_{name}", raising=False)
    import smtplib

    monkeypatch.setattr(smtplib, "SMTP", lambda *a, **k: pytest.fail("real SMTP connect attempted"))
    monkeypatch.setattr("services.notification_service._http_post",
                        lambda *a, **k: pytest.fail("real HTTP mail API call attempted"))
    # A retry is a daemon Timer; never let one outlive the test's outbox.
    timers: list = []
    proxy = types.SimpleNamespace(**{k: getattr(threading, k) for k in dir(threading) if not k.startswith("__")})
    proxy.Timer = lambda delay, fn: types.SimpleNamespace(daemon=True, start=lambda: timers.append(delay))
    monkeypatch.setattr("services.signup_service.threading", proxy)
    email_quota._reset_backends()
    reset_email_sender()
    ConsoleEmailSender.OUTBOX.clear()
    yield timers
    contact_router._RATE_STORE.clear()
    reset_email_sender()
    ConsoleEmailSender.OUTBOX.clear()


def _payload():
    return {"first_name": "Ada", "last_name": "Lovelace", "email": "ada@example.com",
            "company": "Acme Corp", "message": "pilot please", "website": ""}


def _store(monkeypatch):
    rows: list[dict] = []

    def _persist(lead):
        rec = {**lead, "lead_id": f"lead-{len(rows) + 1}", "created_at": "2026-12-04T00:00:00+00:00"}
        rows.append(rec)
        return rec

    monkeypatch.setattr("src.routers.contact_router.persist_lead", _persist)
    return rows


def _unsent(reason: str, lead_id: str = "lead-1") -> dict:
    return {"ok": False, "error": "mail_not_sent", "reason": reason, "lead_id": lead_id,
            "lead_saved": True, "queued": False, "delivery": "failed"}


def _body(res) -> dict:
    """The answer without the support reference every 5xx carries."""
    body = dict(res.json())
    assert body.pop("reference", None), "5xx answers carry a support reference"
    return body


def test_unconfigured_smtp_is_an_error_at_once_and_keeps_the_lead(client, monkeypatch, _isolated):
    from services import mail_outbox

    monkeypatch.setenv("DATAWRAP_EMAIL_PROVIDER", "smtp")
    rows = _store(monkeypatch)
    res = client.post("/api/v1/contact-sales", json=_payload())
    assert res.status_code == 503, res.text
    assert _body(res) == _unsent("mail_not_configured")
    assert rows and rows[0]["email"] == "ada@example.com"
    # Not retryable: failed on the first attempt, no backoff scheduled.
    assert mail_outbox.counts().get("failed") == 1 and not _isolated
    (failure,) = mail_outbox.recent_failures()
    assert "EmailNotConfigured" in failure["last_error"] and "SMTP host not configured" in failure["last_error"]


def test_provider_refusal_is_an_error_and_keeps_the_lead(client, monkeypatch):
    from services import mail_outbox
    from services.email_sender import EmailProviderError

    class _Refusing:
        name = "refusing"

        def send(self, email):
            raise EmailProviderError("rejected (status=403)", retryable=False, status=403)

    monkeypatch.setattr("services.signup_service.get_email_sender", lambda: _Refusing())
    rows = _store(monkeypatch)
    res = client.post("/api/v1/contact-sales", json=_payload())
    assert res.status_code == 502, res.text
    assert _body(res) == _unsent("mail_refused")
    assert rows and mail_outbox.counts().get("failed") == 1


def test_transient_failure_being_retried_is_pending_never_sent(client, monkeypatch, _isolated):
    from services.email_sender import EmailProviderError

    class _Flaky:
        name = "flaky"

        def send(self, email):
            raise EmailProviderError("Resend request failed (transport)", retryable=True)

    monkeypatch.setattr("services.signup_service.get_email_sender", lambda: _Flaky())
    rows = _store(monkeypatch)
    res = client.post("/api/v1/contact-sales", json=_payload())
    assert res.status_code == 202, res.text
    assert res.json() == {"ok": True, "lead_id": "lead-1", "queued": True, "delivery": "pending"}
    assert rows and _isolated == [30.0], "the retry is scheduled, not dropped"


def test_send_still_in_flight_at_the_bound_is_pending(client, monkeypatch):
    from tests.helpers.mail_wait import await_outbox, drain_mail_lane

    monkeypatch.setenv("DATAWRAP_EMAIL_PROVIDER", "console")
    monkeypatch.setenv("DATAFLOW_CONTACT_MAIL_WAIT_SEC", "0")
    release = threading.Event()
    from services.email_sender import ConsoleEmailSender

    class _Slow(ConsoleEmailSender):
        def send(self, email):
            release.wait(5)
            return super().send(email)

    monkeypatch.setattr("services.signup_service.get_email_sender", lambda: _Slow())
    _store(monkeypatch)
    res = client.post("/api/v1/contact-sales", json=_payload())
    release.set()
    assert res.status_code == 202, res.text
    assert res.json()["delivery"] == "pending" and res.json()["ok"] is True
    drain_mail_lane()
    assert len(await_outbox("sales@datawrap.io")) == 1


def test_delivered_lead_is_200_sent(client, monkeypatch):
    from tests.helpers.mail_wait import await_outbox

    monkeypatch.setenv("DATAWRAP_EMAIL_PROVIDER", "console")
    rows = _store(monkeypatch)
    res = client.post("/api/v1/contact-sales", json=_payload())
    assert res.status_code == 200, res.text
    assert res.json() == {"ok": True, "lead_id": "lead-1", "queued": True, "delivery": "sent"}
    assert rows and len(await_outbox("sales@datawrap.io")) == 1


@pytest.mark.parametrize("error", ["SMTP host not configured",
                                   "SMTP host is not allowed (private, loopback, or metadata)"])
def test_smtp_without_a_usable_host_is_not_retryable(monkeypatch, error):
    from services.email_sender import EmailNotConfigured, OutboundEmail, SmtpEmailSender

    monkeypatch.setattr("services.notification_service._smpt_send",
                        lambda *a, **k: {"ok": False, "error": error})
    with pytest.raises(EmailNotConfigured) as exc:
        SmtpEmailSender().send(OutboundEmail(to="sales@datawrap.io", subject="s", text="t"))
    assert exc.value.retryable is False


def test_smtp_transport_failure_stays_retryable(monkeypatch):
    from services.email_sender import EmailNotConfigured, EmailProviderError, OutboundEmail, SmtpEmailSender

    monkeypatch.setattr("services.notification_service._smpt_send",
                        lambda *a, **k: {"ok": False, "error": "timed out"})
    with pytest.raises(EmailProviderError) as exc:
        SmtpEmailSender().send(OutboundEmail(to="sales@datawrap.io", subject="s", text="t"))
    assert exc.value.retryable is True and not isinstance(exc.value, EmailNotConfigured)
