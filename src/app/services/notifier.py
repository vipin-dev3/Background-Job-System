"""Pluggable notification interface with Webhook (HMAC + retries), Log, and Email stub."""

import json
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import httpx

from app.core.logging import get_logger
from app.core.security import sign_webhook_payload
from app.domain.exceptions import PermanentJobError, TransientJobError

logger = get_logger(__name__)


@dataclass(frozen=True)
class NotificationEvent:
    """Canonical payload delivered to all notification channels."""

    job_id: uuid.UUID
    job_type: str
    status: str
    correlation_id: str | None = None
    error_code: str | None = None
    error_message: str | None = None
    result_url: str | None = None
    webhook_url: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)
    occurred_at: datetime = field(default_factory=lambda: datetime.now(UTC))

    def to_json_bytes(self) -> bytes:
        body = {
            "job_id": str(self.job_id),
            "job_type": self.job_type,
            "status": self.status,
            "correlation_id": self.correlation_id,
            "error_code": self.error_code,
            "error_message": self.error_message,
            "result_url": self.result_url,
            "metadata": self.metadata,
            "occurred_at": self.occurred_at.isoformat(),
        }
        return json.dumps(body, separators=(",", ":"), sort_keys=True).encode("utf-8")


class Notifier(ABC):
    """Abstract notifier plugin interface."""

    name: str

    @abstractmethod
    def notify(self, event: NotificationEvent) -> bool:
        """Deliver notification for `event`. Return True if delivered/handled."""


class LogNotifier(Notifier):
    """Emits a structured JSON notification event to application logs."""

    name = "log"

    def notify(self, event: NotificationEvent) -> bool:
        logger.info(
            "job_notification_log",
            channel=self.name,
            job_id=str(event.job_id),
            status=event.status,
            job_type=event.job_type,
            error_code=event.error_code,
        )
        return True


class EmailStubNotifier(Notifier):
    """Simulated email notifier demonstrating pluggable multi-channel delivery."""

    name = "email_stub"

    def __init__(self, recipient: str = "alerts@example.com") -> None:
        self.recipient = recipient

    def notify(self, event: NotificationEvent) -> bool:
        subject = f"[AsyncJobSystem] Job {event.job_id} finished with {event.status}"
        logger.info(
            "job_notification_email_stub",
            channel=self.name,
            recipient=self.recipient,
            subject=subject,
            job_id=str(event.job_id),
            status=event.status,
        )
        return True


class WebhookNotifier(Notifier):
    """Delivers signed JSON webhook callbacks over HTTP with retry classification."""

    name = "webhook"

    def __init__(
        self,
        *,
        signing_secret: str,
        timeout_seconds: float = 10.0,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.signing_secret = signing_secret
        self.timeout_seconds = timeout_seconds
        self.transport = transport

    def notify(self, event: NotificationEvent) -> bool:
        if not event.webhook_url:
            return False

        payload_bytes = event.to_json_bytes()
        signature = sign_webhook_payload(payload_bytes, self.signing_secret)
        headers = {
            "Content-Type": "application/json",
            "X-Webhook-Signature": signature,
            "X-Job-ID": str(event.job_id),
        }
        if event.correlation_id:
            headers["X-Correlation-ID"] = event.correlation_id

        try:
            with httpx.Client(timeout=self.timeout_seconds, transport=self.transport) as client:
                response = client.post(event.webhook_url, content=payload_bytes, headers=headers)
        except httpx.RequestError as exc:
            raise TransientJobError(
                f"Webhook request failed: {exc}",
                error_code="WEBHOOK_NETWORK_ERROR",
            ) from exc

        if 200 <= response.status_code < 300:
            logger.info(
                "webhook_delivered",
                job_id=str(event.job_id),
                webhook_url=event.webhook_url,
                status_code=response.status_code,
            )
            return True

        if response.status_code == 429 or response.status_code >= 500:
            raise TransientJobError(
                f"Webhook endpoint returned retryable HTTP {response.status_code}",
                error_code=f"WEBHOOK_HTTP_{response.status_code}",
            )

        raise PermanentJobError(
            f"Webhook endpoint rejected callback with HTTP {response.status_code}",
            error_code=f"WEBHOOK_HTTP_{response.status_code}",
        )
