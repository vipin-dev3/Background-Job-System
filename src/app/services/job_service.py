"""Business logic service for submitting, querying, cancelling, and retrying jobs."""

import json
import uuid
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from fastapi import UploadFile, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.core.errors import AppError, ErrorCode
from app.core.logging import bind_log_context, get_logger
from app.db.models import Job
from app.db.repositories.job_repo import AsyncJobRepository
from app.domain.exceptions import InvalidStateTransitionError
from app.domain.job_states import (
    CANCELLABLE_STATES,
    MANUALLY_RETRYABLE_STATES,
    JobPriority,
    JobStatus,
)
from app.services.broker import BrokerUnavailableError, TaskDispatcher
from app.services.storage import StorageBackend

logger = get_logger(__name__)

SUPPORTED_JOB_TYPES: frozenset[str] = frozenset({"csv_report", "image_thumbnail"})


def _validate_webhook_url(webhook_url: str | None) -> str | None:
    if webhook_url is None or webhook_url.strip() == "":
        return None
    parsed = urlparse(webhook_url.strip())
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise AppError(
            "webhook_url must be a valid http or https URL",
            code=ErrorCode.VALIDATION_ERROR,
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
        )
    return webhook_url.strip()


def _parse_options(raw_options: str | None) -> dict[str, Any] | None:
    if raw_options is None or raw_options.strip() == "":
        return None
    try:
        parsed = json.loads(raw_options)
    except json.JSONDecodeError as exc:
        raise AppError(
            "options must be valid JSON",
            code=ErrorCode.VALIDATION_ERROR,
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            details={"reason": str(exc)},
        ) from exc
    if not isinstance(parsed, dict):
        raise AppError(
            "options must be a JSON object",
            code=ErrorCode.VALIDATION_ERROR,
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
        )
    return parsed


class JobService:
    """Orchestrates persistent job lifecycle operations and task dispatching."""

    def __init__(
        self,
        *,
        session: AsyncSession,
        storage: StorageBackend,
        dispatcher: TaskDispatcher,
        settings: Settings,
        supported_job_types: frozenset[str] = SUPPORTED_JOB_TYPES,
    ) -> None:
        self.session = session
        self.repo = AsyncJobRepository(session)
        self.storage = storage
        self.dispatcher = dispatcher
        self.settings = settings
        self.supported_job_types = supported_job_types

    async def submit_job(
        self,
        *,
        upload: UploadFile,
        job_type: str,
        priority: JobPriority,
        webhook_url: str | None = None,
        idempotency_key: str | None = None,
        correlation_id: str | None = None,
        raw_options: str | None = None,
    ) -> tuple[Job, bool]:
        """Validate upload, enforce idempotency, persist job, and enqueue to Celery."""
        if job_type not in self.supported_job_types:
            raise AppError(
                f"Unsupported job type '{job_type}'",
                code=ErrorCode.UNSUPPORTED_JOB_TYPE,
                status_code=status.HTTP_400_BAD_REQUEST,
                details={"supported_job_types": sorted(self.supported_job_types)},
            )

        cleaned_key = idempotency_key.strip() if idempotency_key else None
        if cleaned_key:
            existing = await self.repo.get_by_idempotency_key(cleaned_key)
            if existing is not None:
                bind_log_context(job_id=str(existing.id))
                logger.info(
                    "idempotent_job_reused",
                    idempotency_key=cleaned_key,
                    status=existing.status.value,
                )
                return existing, True

        validated_webhook = _validate_webhook_url(webhook_url)
        options = _parse_options(raw_options)

        job_id = uuid.uuid4()
        bind_log_context(job_id=str(job_id))
        stored = await self.storage.save_upload(
            job_id,
            upload,
            job_type=job_type,
            max_size_bytes=self.settings.max_upload_size_bytes,
        )

        job = Job(
            id=job_id,
            job_type=job_type,
            status=JobStatus.PENDING,
            priority=priority,
            progress=0,
            idempotency_key=cleaned_key,
            correlation_id=correlation_id,
            input_filename=stored.filename,
            input_content_type=stored.content_type,
            input_size_bytes=stored.size_bytes,
            input_path=stored.relative_path,
            options=options,
            webhook_url=validated_webhook,
            webhook_status="PENDING" if validated_webhook else None,
            max_retries=self.settings.job_default_max_retries,
        )
        await self.repo.create(job)
        await self.session.commit()

        try:
            celery_task_id = self.dispatcher.enqueue_job(
                job.id,
                priority=priority,
                correlation_id=correlation_id,
            )
        except BrokerUnavailableError as exc:
            # Keep job in PENDING so Beat reconciliation can enqueue once Redis recovers.
            logger.error("job_enqueue_deferred_broker_down", job_id=str(job.id))
            raise AppError(
                "Task broker is temporarily unavailable; job saved in PENDING state for recovery",
                code=ErrorCode.BROKER_UNAVAILABLE,
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                details={"job_id": str(job.id), "status": job.status.value},
            ) from exc

        await self.session.refresh(job)
        if job.status == JobStatus.PENDING:
            await self.repo.transition(job, JobStatus.QUEUED, celery_task_id=celery_task_id)
            await self.session.commit()
        logger.info(
            "job_queued",
            job_type=job_type,
            priority=priority.value,
            celery_task_id=celery_task_id,
        )
        return job, False

    async def get_job(self, job_id: uuid.UUID) -> Job:
        """Fetch job with attempt history or raise 404."""
        job = await self.repo.get_by_id(job_id, include_attempts=True)
        if job is None:
            raise AppError(
                f"Job '{job_id}' not found",
                code=ErrorCode.JOB_NOT_FOUND,
                status_code=status.HTTP_404_NOT_FOUND,
            )
        return job

    async def list_jobs(
        self,
        *,
        status_filter: JobStatus | None = None,
        job_type: str | None = None,
        limit: int = 20,
        offset: int = 0,
    ) -> tuple[list[Job], int]:
        """Return paginated jobs matching optional filters."""
        return await self.repo.list_jobs(
            status=status_filter,
            job_type=job_type,
            limit=limit,
            offset=offset,
        )

    async def cancel_job(self, job_id: uuid.UUID) -> Job:
        """Cancel a non-terminal job and request worker revocation."""
        job = await self.get_job(job_id)
        bind_log_context(job_id=str(job.id))
        if job.status not in CANCELLABLE_STATES:
            raise AppError(
                f"Cannot cancel job in state '{job.status.value}'",
                code=ErrorCode.INVALID_STATE_TRANSITION,
                status_code=status.HTTP_409_CONFLICT,
                details={"current_status": job.status.value},
            )

        try:
            await self.repo.transition(
                job,
                JobStatus.CANCELLED,
                error_code="JOB_CANCELLED",
                error_message="Cancelled by user request",
            )
        except InvalidStateTransitionError as exc:
            raise AppError(
                str(exc),
                code=ErrorCode.INVALID_STATE_TRANSITION,
                status_code=status.HTTP_409_CONFLICT,
            ) from exc

        await self.session.commit()
        if job.celery_task_id:
            self.dispatcher.revoke_task(job.celery_task_id)
        logger.info("job_cancelled")
        return job

    async def retry_job(self, job_id: uuid.UUID) -> Job:
        """Manually retry a FAILED or DEAD_LETTER job."""
        job = await self.get_job(job_id)
        bind_log_context(job_id=str(job.id))
        if job.status not in MANUALLY_RETRYABLE_STATES:
            raise AppError(
                "Only FAILED or DEAD_LETTER jobs can be manually retried "
                f"(current: '{job.status.value}')",
                code=ErrorCode.INVALID_STATE_TRANSITION,
                status_code=status.HTTP_409_CONFLICT,
                details={"current_status": job.status.value},
            )

        await self.repo.transition(job, JobStatus.PENDING, progress=0)
        job.completed_at = None
        job.dead_letter_reason = None
        job.dead_lettered_at = None
        await self.session.commit()

        try:
            celery_task_id = self.dispatcher.enqueue_job(
                job.id,
                priority=job.priority,
                correlation_id=job.correlation_id,
            )
        except BrokerUnavailableError as exc:
            raise AppError(
                "Task broker is temporarily unavailable; retry saved in PENDING state",
                code=ErrorCode.BROKER_UNAVAILABLE,
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                details={"job_id": str(job.id), "status": job.status.value},
            ) from exc

        await self.session.refresh(job)
        if job.status == JobStatus.PENDING:
            await self.repo.transition(job, JobStatus.QUEUED, celery_task_id=celery_task_id)
            await self.session.commit()
        logger.info("job_manually_retried", celery_task_id=celery_task_id)
        return job

    async def get_result_file(self, job_id: uuid.UUID) -> tuple[Path, str, str]:
        """Resolve the processed output path for a completed job."""
        job = await self.get_job(job_id)
        if job.status != JobStatus.SUCCESS or not job.output_path:
            raise AppError(
                f"Job result is not available (status: '{job.status.value}')",
                code=ErrorCode.RESULT_NOT_READY,
                status_code=status.HTTP_409_CONFLICT,
                details={"current_status": job.status.value},
            )
        resolved = self.storage.resolve_path(job.output_path)
        if not resolved.exists():
            raise AppError(
                "Job result file missing from storage",
                code=ErrorCode.RESULT_NOT_READY,
                status_code=status.HTTP_404_NOT_FOUND,
            )
        content_type = job.output_content_type or "application/octet-stream"
        return resolved, resolved.name, content_type
