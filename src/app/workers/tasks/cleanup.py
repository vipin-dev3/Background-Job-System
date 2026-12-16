"""Periodic Beat tasks for retention cleanup and Redis-outage PENDING job recovery."""

from datetime import UTC, datetime, timedelta

from app.core.config import get_settings
from app.core.logging import get_logger
from app.db.repositories.job_repo import SyncJobRepository
from app.db.session import get_sync_session
from app.domain.job_states import JobStatus
from app.services.broker import BrokerUnavailableError, CeleryTaskDispatcher
from app.services.storage import LocalStorageBackend
from app.workers.celery_app import celery_app

logger = get_logger(__name__)


@celery_app.task(name="app.workers.tasks.cleanup.cleanup_expired_jobs_task")
def cleanup_expired_jobs_task() -> dict[str, int]:
    """Delete terminal job files and records older than JOB_RETENTION_HOURS."""
    settings = get_settings()
    storage = LocalStorageBackend(settings.storage_base_dir)
    cutoff = datetime.now(UTC) - timedelta(hours=settings.job_retention_hours)
    deleted = 0

    with get_sync_session() as session:
        repo = SyncJobRepository(session)
        expired = repo.list_expired_terminal_jobs(cutoff)
        for job in expired:
            storage.delete_job_directory(job.id)
            repo.delete_job(job)
            deleted += 1

    if deleted:
        logger.info("expired_jobs_cleaned", deleted_count=deleted)
    return {"deleted": deleted}


@celery_app.task(name="app.workers.tasks.cleanup.reconcile_pending_jobs_task")
def reconcile_pending_jobs_task() -> dict[str, int]:
    """Re-enqueue PENDING jobs left behind when Redis was temporarily unavailable."""
    settings = get_settings()
    dispatcher = CeleryTaskDispatcher(settings.celery_broker_url)
    requeued = 0

    with get_sync_session() as session:
        repo = SyncJobRepository(session)
        pending_jobs = repo.list_pending_untracked()
        for job in pending_jobs:
            try:
                task_id = dispatcher.enqueue_job(
                    job.id,
                    priority=job.priority,
                    correlation_id=job.correlation_id,
                )
            except BrokerUnavailableError:
                logger.warning("reconcile_broker_still_unavailable", job_id=str(job.id))
                break
            repo.transition(job, JobStatus.QUEUED, celery_task_id=task_id)
            requeued += 1

    if requeued:
        logger.info("pending_jobs_reconciled", requeued_count=requeued)
    return {"requeued": requeued}
