"""Main Celery task executing pluggable job handlers with state tracking and retries."""

import socket
import time
import uuid
from datetime import UTC, datetime
from typing import Any

from celery.exceptions import Retry

from app.core.config import get_settings
from app.core.logging import bind_log_context, get_logger
from app.db.models import JobAttempt
from app.db.repositories.job_repo import SyncJobRepository
from app.db.session import get_sync_session
from app.domain.exceptions import JobCancelledError
from app.domain.job_states import JobStatus
from app.services.storage import LocalStorageBackend
from app.workers import signals as _signals  # noqa: F401
from app.workers.celery_app import celery_app
from app.workers.handlers.base import JobContext
from app.workers.handlers.registry import default_handler_registry
from app.workers.retry_policies import evaluate_retry_policy

logger = get_logger(__name__)


def _build_attempt(
    *,
    job_id: uuid.UUID,
    attempt_number: int,
    worker_host: str,
    celery_task_id: str | None,
    status: str,
    started_at: datetime,
    duration_ms: int,
    exc: Exception | None = None,
) -> JobAttempt:
    return JobAttempt(
        job_id=job_id,
        attempt_number=attempt_number,
        worker_hostname=worker_host,
        celery_task_id=celery_task_id,
        status=status,
        error_type=type(exc).__name__ if exc is not None else None,
        error_message=str(exc) if exc is not None else None,
        started_at=started_at,
        finished_at=datetime.now(UTC),
        duration_ms=duration_ms,
    )


def _trigger_notifications(job_id: uuid.UUID, correlation_id: str | None) -> None:
    """Enqueue notification delivery for terminal jobs without failing the main task."""
    try:
        from app.workers.tasks.notifications import deliver_webhook_task

        deliver_webhook_task.apply_async(
            args=[str(job_id)],
            kwargs={"correlation_id": correlation_id},
            queue="high",
            routing_key="high",
        )
    except Exception as exc:
        logger.warning("notification_enqueue_failed", job_id=str(job_id), error=str(exc))


@celery_app.task(
    name="app.workers.tasks.process_job.process_job_task",
    bind=True,
    acks_late=True,
    reject_on_worker_lost=True,
)
def process_job_task(
    self: Any,
    job_id_str: str,
    *,
    correlation_id: str | None = None,
) -> dict[str, Any]:
    """Execute a background job idempotently, updating Postgres status and handling retries."""
    settings = get_settings()
    storage = LocalStorageBackend(settings.storage_base_dir)
    job_id = uuid.UUID(job_id_str)
    worker_host = getattr(self.request, "hostname", None) or socket.gethostname()
    celery_task_id = getattr(self.request, "id", None)

    bind_log_context(
        job_id=job_id_str, correlation_id=correlation_id, celery_task_id=celery_task_id
    )

    attempt_started_at = datetime.now(UTC)
    start_perf = time.perf_counter()

    with get_sync_session() as session:
        repo = SyncJobRepository(session)
        job = repo.get_by_id(job_id)
        if job is None:
            logger.warning("job_not_found_in_worker")
            return {"status": "missing", "job_id": job_id_str}

        if job.status in {JobStatus.SUCCESS, JobStatus.CANCELLED}:
            logger.info("job_already_terminal_skipping", status=job.status.value)
            return {"status": job.status.value, "job_id": job_id_str, "skipped": True}

        if job.status in {JobStatus.FAILED, JobStatus.DEAD_LETTER}:
            logger.info("job_not_queued_skipping", status=job.status.value)
            return {"status": job.status.value, "job_id": job_id_str, "skipped": True}

        if job.status in {JobStatus.STARTED, JobStatus.PROCESSING}:
            logger.warning("job_redelivered_after_worker_interruption", status=job.status.value)
        elif job.status == JobStatus.PENDING:
            repo.transition(job, JobStatus.QUEUED, celery_task_id=celery_task_id)
            repo.transition(job, JobStatus.STARTED, celery_task_id=celery_task_id)
        elif job.status in {JobStatus.QUEUED, JobStatus.RETRYING}:
            repo.transition(job, JobStatus.STARTED, celery_task_id=celery_task_id)

        attempt_number = repo.increment_attempts(job)
        repo.transition(job, JobStatus.PROCESSING, progress=0)

        job_type = job.job_type
        input_rel_path = job.input_path
        options = dict(job.options or {})
        max_retries = job.max_retries
        job_corr_id = correlation_id or job.correlation_id

    def report_progress(progress: int) -> None:
        with get_sync_session() as prog_session:
            prog_repo = SyncJobRepository(prog_session)
            current = prog_repo.get_by_id(job_id)
            if current is not None and current.status == JobStatus.PROCESSING:
                prog_repo.transition(current, JobStatus.PROCESSING, progress=progress)

    def check_cancelled() -> None:
        with get_sync_session() as chk_session:
            chk_repo = SyncJobRepository(chk_session)
            current = chk_repo.get_by_id(job_id)
            if current is not None and current.status == JobStatus.CANCELLED:
                raise JobCancelledError()

    try:
        handler = default_handler_registry.get(job_type)
        input_abs_path = storage.resolve_path(input_rel_path)
        ctx = JobContext(
            job_id=job_id,
            input_path=input_abs_path,
            storage=storage,
            options=options,
            report_progress=report_progress,
            check_cancelled=check_cancelled,
        )
        result = handler.execute(ctx)
    except Retry:
        raise
    except Exception as exc:
        duration_ms = max(0, int((time.perf_counter() - start_perf) * 1000))
        retries_used = max(0, attempt_number - 1)
        decision = evaluate_retry_policy(
            exc,
            retries_used=retries_used,
            max_retries=max_retries,
            base_delay_seconds=settings.job_retry_base_delay_seconds,
            max_delay_seconds=settings.job_retry_max_delay_seconds,
        )

        with get_sync_session() as err_session:
            err_repo = SyncJobRepository(err_session)
            err_job = err_repo.get_by_id(job_id)
            if err_job is None:
                return {"status": "missing", "job_id": job_id_str}

            if err_job.status == JobStatus.CANCELLED:
                err_repo.record_attempt(
                    _build_attempt(
                        job_id=job_id,
                        attempt_number=attempt_number,
                        worker_host=worker_host,
                        celery_task_id=celery_task_id,
                        status="CANCELLED",
                        started_at=attempt_started_at,
                        duration_ms=duration_ms,
                        exc=exc,
                    )
                )
                return {"status": "CANCELLED", "job_id": job_id_str}

            if decision.should_retry:
                err_repo.transition(
                    err_job,
                    JobStatus.RETRYING,
                    error_code=decision.error_code,
                    error_message=str(exc),
                )
                attempt_status = "RETRYING"
                logger.warning(
                    "job_scheduling_retry",
                    attempt=attempt_number,
                    countdown_seconds=decision.countdown_seconds,
                    error_code=decision.error_code,
                    error=str(exc),
                )
            elif decision.is_dead_letter:
                err_repo.transition(
                    err_job,
                    JobStatus.DEAD_LETTER,
                    error_code=decision.error_code,
                    error_message=str(exc),
                    dead_letter_reason=f"Retries exhausted ({max_retries}): {exc}",
                )
                attempt_status = "DEAD_LETTER"
                logger.critical(
                    "job_dead_lettered",
                    alert=True,
                    attempts=attempt_number,
                    error_code=decision.error_code,
                    error=str(exc),
                )
            else:
                err_repo.transition(
                    err_job,
                    JobStatus.FAILED,
                    error_code=decision.error_code,
                    error_message=str(exc),
                )
                attempt_status = "FAILED"
                logger.error(
                    "job_failed_permanently",
                    attempt=attempt_number,
                    error_code=decision.error_code,
                    error=str(exc),
                )

            err_repo.record_attempt(
                _build_attempt(
                    job_id=job_id,
                    attempt_number=attempt_number,
                    worker_host=worker_host,
                    celery_task_id=celery_task_id,
                    status=attempt_status,
                    started_at=attempt_started_at,
                    duration_ms=duration_ms,
                    exc=exc,
                )
            )

        if decision.should_retry:
            raise self.retry(
                exc=exc,
                countdown=decision.countdown_seconds,
                max_retries=max_retries,
            ) from exc

        _trigger_notifications(job_id, job_corr_id)
        final_status = "DEAD_LETTER" if decision.is_dead_letter else "FAILED"
        return {"status": final_status, "job_id": job_id_str, "error_code": decision.error_code}

    # Success path
    duration_ms = max(0, int((time.perf_counter() - start_perf) * 1000))
    with get_sync_session() as ok_session:
        ok_repo = SyncJobRepository(ok_session)
        ok_job = ok_repo.get_by_id(job_id)
        if ok_job is None:
            return {"status": "missing", "job_id": job_id_str}
        if ok_job.status == JobStatus.CANCELLED:
            return {"status": "CANCELLED", "job_id": job_id_str}

        ok_repo.transition(
            ok_job,
            JobStatus.SUCCESS,
            output_path=result.output_relative_path,
            output_content_type=result.output_content_type,
            result_metadata=result.metadata,
        )
        ok_repo.record_attempt(
            _build_attempt(
                job_id=job_id,
                attempt_number=attempt_number,
                worker_host=worker_host,
                celery_task_id=celery_task_id,
                status="SUCCESS",
                started_at=attempt_started_at,
                duration_ms=duration_ms,
            )
        )

    logger.info("job_completed_successfully", duration_ms=duration_ms, attempt=attempt_number)
    _trigger_notifications(job_id, job_corr_id)
    return {"status": "SUCCESS", "job_id": job_id_str}
