"""Celery lifecycle signal handlers for structured logging and graceful shutdown."""

from typing import Any

from celery.signals import (
    task_postrun,
    task_prerun,
    worker_process_init,
    worker_shutting_down,
)

from app.core.config import get_settings
from app.core.logging import bind_log_context, clear_log_context, configure_logging, get_logger

logger = get_logger(__name__)


@worker_process_init.connect
def on_worker_process_init(**_kwargs: Any) -> None:
    """Configure structured JSON logging in each forked Celery worker process."""
    settings = get_settings()
    configure_logging(log_level=settings.log_level, log_json=settings.log_json)
    logger.info("worker_process_initialized")


@task_prerun.connect
def on_task_prerun(
    task_id: str | None = None,
    task: Any = None,
    args: tuple[Any, ...] | None = None,
    kwargs: dict[str, Any] | None = None,
    **_extra: Any,
) -> None:
    """Bind correlation_id, job_id, and celery_task_id before task execution."""
    clear_log_context()
    job_id = str(args[0]) if args else None
    correlation_id = (kwargs or {}).get("correlation_id")
    task_name = getattr(task, "name", None)
    bind_log_context(
        celery_task_id=task_id,
        job_id=job_id,
        correlation_id=correlation_id,
        task_name=task_name,
    )


@task_postrun.connect
def on_task_postrun(**_kwargs: Any) -> None:
    """Clear task-scoped logging context after execution completes."""
    clear_log_context()


@worker_shutting_down.connect
def on_worker_shutting_down(sig: str | None = None, how: str | None = None, **_kwargs: Any) -> None:
    """Log graceful worker shutdown signal."""
    logger.warning("worker_shutting_down_gracefully", signal=sig, how=how)
