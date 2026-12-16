"""Celery notification task dispatching Log, Email stub, and retrying Webhooks."""

import uuid
from typing import Any

from celery.exceptions import Retry

from app.core.config import get_settings
from app.core.logging import bind_log_context, get_logger
from app.db.repositories.job_repo import SyncJobRepository
from app.db.session import get_sync_session
from app.domain.exceptions import PermanentJobError, TransientJobError
from app.domain.job_states import JobStatus
from app.services.notifier import (
    EmailStubNotifier,
    LogNotifier,
    NotificationEvent,
    Notifier,
    WebhookNotifier,
)
from app.workers.celery_app import celery_app
from app.workers.retry_policies import compute_exponential_backoff

logger = get_logger(__name__)


def build_default_notifiers() -> list[Notifier]:
    """Return non-webhook notifiers enabled for every terminal job."""
    return [LogNotifier(), EmailStubNotifier()]


@celery_app.task(
    name="app.workers.tasks.notifications.deliver_webhook_task",
    bind=True,
    acks_late=True,
)
def deliver_webhook_task(
    self: Any,
    job_id_str: str,
    *,
    correlation_id: str | None = None,
) -> dict[str, Any]:
    """Deliver pluggable notifications and retry failed webhooks with exponential backoff."""
    settings = get_settings()
    job_id = uuid.UUID(job_id_str)
    bind_log_context(job_id=job_id_str, correlation_id=correlation_id)

    with get_sync_session() as session:
        repo = SyncJobRepository(session)
        job = repo.get_by_id(job_id)
        if job is None:
            logger.warning("notification_job_missing")
            return {"status": "missing", "job_id": job_id_str}

        result_url = (
            f"/jobs/{job.id}/result"
            if job.status == JobStatus.SUCCESS and job.output_path
            else None
        )
        event = NotificationEvent(
            job_id=job.id,
            job_type=job.job_type,
            status=job.status.value,
            correlation_id=correlation_id or job.correlation_id,
            error_code=job.error_code,
            error_message=job.error_message,
            result_url=result_url,
            webhook_url=job.webhook_url,
            metadata=dict(job.result_metadata or {}),
        )

        # Emit log & email stub notifications on initial delivery attempt
        if job.webhook_attempts == 0:
            for notifier in build_default_notifiers():
                notifier.notify(event)

        if not job.webhook_url:
            return {"status": "no_webhook", "job_id": job_id_str}

        if job.webhook_status == "DELIVERED":
            return {"status": "already_delivered", "job_id": job_id_str}

        job.webhook_attempts += 1
        attempt = job.webhook_attempts
        webhook_notifier = WebhookNotifier(
            signing_secret=settings.webhook_signing_secret,
            timeout_seconds=settings.webhook_timeout_seconds,
        )

        try:
            webhook_notifier.notify(event)
            job.webhook_status = "DELIVERED"
            session.flush()
            return {"status": "DELIVERED", "job_id": job_id_str, "attempts": attempt}
        except Retry:
            raise
        except PermanentJobError as exc:
            job.webhook_status = "FAILED"
            session.flush()
            logger.error("webhook_permanent_failure", attempts=attempt, error=str(exc))
            return {"status": "FAILED", "job_id": job_id_str, "attempts": attempt}
        except TransientJobError as exc:
            retries_used = max(0, attempt - 1)
            if retries_used < settings.webhook_max_retries:
                delay = compute_exponential_backoff(
                    retries_used,
                    base_delay_seconds=settings.job_retry_base_delay_seconds,
                    max_delay_seconds=settings.job_retry_max_delay_seconds,
                )
                job.webhook_status = "RETRYING"
                session.flush()
                logger.warning(
                    "webhook_retry_scheduled",
                    attempts=attempt,
                    countdown_seconds=delay,
                    error=str(exc),
                )
            else:
                job.webhook_status = "FAILED"
                session.flush()
                logger.critical(
                    "webhook_delivery_exhausted",
                    alert=True,
                    attempts=attempt,
                    error=str(exc),
                )
                return {"status": "FAILED", "job_id": job_id_str, "attempts": attempt}

    raise self.retry(
        exc=RuntimeError("Webhook delivery transient failure"),
        countdown=delay,
        max_retries=settings.webhook_max_retries,
    )
