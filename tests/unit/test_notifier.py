"""Unit tests for LogNotifier, EmailStubNotifier, and WebhookNotifier."""

import uuid

import httpx
import pytest

from app.core.security import verify_webhook_signature
from app.domain.exceptions import PermanentJobError, TransientJobError
from app.services.notifier import (
    EmailStubNotifier,
    LogNotifier,
    NotificationEvent,
    WebhookNotifier,
)


def _sample_event(webhook_url: str | None = "https://hooks.example.com/cb") -> NotificationEvent:
    return NotificationEvent(
        job_id=uuid.uuid4(),
        job_type="csv_report",
        status="SUCCESS",
        correlation_id="corr-xyz",
        result_url="/jobs/123/result",
        webhook_url=webhook_url,
    )


@pytest.mark.unit
def test_log_and_email_stub_notifiers() -> None:
    event = _sample_event(webhook_url=None)
    assert LogNotifier().notify(event) is True
    assert EmailStubNotifier("ops@example.com").notify(event) is True


@pytest.mark.unit
def test_webhook_notifier_signs_payload_and_handles_responses() -> None:
    secret = "test-secret"
    captured: dict[str, bytes | str] = {}

    def ok_handler(request: httpx.Request) -> httpx.Response:
        captured["body"] = request.content
        captured["sig"] = request.headers["X-Webhook-Signature"]
        captured["corr"] = request.headers["X-Correlation-ID"]
        return httpx.Response(200, json={"received": True})

    notifier = WebhookNotifier(
        signing_secret=secret,
        transport=httpx.MockTransport(ok_handler),
    )
    event = _sample_event()
    assert notifier.notify(event) is True
    assert captured["corr"] == "corr-xyz"
    assert verify_webhook_signature(
        bytes(captured["body"]), str(captured["sig"]), secret
    )

    # 503 -> TransientJobError
    notifier_503 = WebhookNotifier(
        signing_secret=secret,
        transport=httpx.MockTransport(lambda _: httpx.Response(503)),
    )
    with pytest.raises(TransientJobError):
        notifier_503.notify(event)

    # 400 -> PermanentJobError
    notifier_400 = WebhookNotifier(
        signing_secret=secret,
        transport=httpx.MockTransport(lambda _: httpx.Response(400)),
    )
    with pytest.raises(PermanentJobError):
        notifier_400.notify(event)

    # Network error -> TransientJobError
    def net_err(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("Connection refused", request=request)

    notifier_err = WebhookNotifier(
        signing_secret=secret,
        transport=httpx.MockTransport(net_err),
    )
    with pytest.raises(TransientJobError):
        notifier_err.notify(event)
