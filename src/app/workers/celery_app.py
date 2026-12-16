"""Celery application configuration with priority queues and reliability settings."""

from celery import Celery
from kombu.entity import Exchange, Queue

from app.core.config import get_settings

PRIORITY_QUEUES = ("high", "default", "low")


def create_celery_app() -> Celery:
    """Create and configure the Celery application instance."""
    settings = get_settings()
    app = Celery(
        "async_job_system",
        broker=settings.celery_broker_url,
        backend=settings.celery_result_backend,
        include=[
            "app.workers.tasks.process_job",
            "app.workers.tasks.notifications",
            "app.workers.tasks.cleanup",
        ],
    )

    default_exchange = Exchange("jobs", type="direct")  # type: ignore[no-untyped-call]
    app.conf.update(
        task_default_queue="default",
        task_default_exchange="jobs",
        task_default_routing_key="default",
        task_queues=(
            Queue("high", default_exchange, routing_key="high"),  # type: ignore[no-untyped-call]
            Queue("default", default_exchange, routing_key="default"),  # type: ignore[no-untyped-call]
            Queue("low", default_exchange, routing_key="low"),  # type: ignore[no-untyped-call]
        ),
        task_routes={
            "app.workers.tasks.process_job.process_job_task": {"queue": "default"},
            "app.workers.tasks.notifications.deliver_webhook_task": {"queue": "high"},
            "app.workers.tasks.cleanup.cleanup_expired_jobs_task": {"queue": "low"},
            "app.workers.tasks.cleanup.reconcile_pending_jobs_task": {"queue": "high"},
        },
        # Reliability: ack only after completion; requeue if worker dies mid-task
        task_acks_late=True,
        task_reject_on_worker_lost=True,
        worker_prefetch_multiplier=1,
        task_track_started=True,
        # Serialization
        task_serializer="json",
        result_serializer="json",
        accept_content=["json"],
        timezone="UTC",
        enable_utc=True,
        # Time limits
        task_soft_time_limit=settings.job_soft_time_limit_seconds,
        task_time_limit=settings.job_hard_time_limit_seconds,
        # Broker resilience
        broker_connection_retry_on_startup=True,
        broker_transport_options={"visibility_timeout": 3600},
        # Eager mode (overridden in tests if configured)
        task_always_eager=settings.celery_task_always_eager,
        task_eager_propagates=False,
        # Periodic Beat tasks
        beat_schedule={
            "cleanup-expired-jobs": {
                "task": "app.workers.tasks.cleanup.cleanup_expired_jobs_task",
                "schedule": 3600.0,
            },
            "reconcile-pending-jobs": {
                "task": "app.workers.tasks.cleanup.reconcile_pending_jobs_task",
                "schedule": 30.0,
            },
        },
    )
    return app


celery_app = create_celery_app()
