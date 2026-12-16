"""Broker/queue dispatcher abstraction over Celery and Redis."""

import uuid
from typing import Protocol, cast

import redis
from kombu.exceptions import OperationalError as KombuOperationalError

from app.core.config import get_settings
from app.core.logging import get_logger
from app.domain.job_states import JobPriority
from app.workers.celery_app import PRIORITY_QUEUES, celery_app

logger = get_logger(__name__)


class BrokerUnavailableError(Exception):
    """Raised when the Redis/Celery broker cannot be reached."""


class TaskDispatcher(Protocol):
    """Abstraction for task queueing, revocation, and broker inspection."""

    def enqueue_job(
        self,
        job_id: uuid.UUID,
        *,
        priority: JobPriority,
        correlation_id: str | None = None,
    ) -> str: ...

    def revoke_task(self, celery_task_id: str) -> None: ...

    def ping_broker(self) -> bool: ...

    def get_queue_depths(self) -> dict[str, int]: ...

    def get_workers_online(self) -> int: ...


class CeleryTaskDispatcher:
    """Production TaskDispatcher backed by Celery and Redis."""

    def __init__(self, broker_url: str | None = None) -> None:
        self._broker_url = broker_url or get_settings().celery_broker_url

    def enqueue_job(
        self,
        job_id: uuid.UUID,
        *,
        priority: JobPriority,
        correlation_id: str | None = None,
    ) -> str:
        queue_name = priority.value
        try:
            async_result = celery_app.send_task(
                "app.workers.tasks.process_job.process_job_task",
                args=[str(job_id)],
                kwargs={"correlation_id": correlation_id},
                queue=queue_name,
                routing_key=queue_name,
            )
            return str(async_result.id)
        except (KombuOperationalError, redis.exceptions.RedisError, OSError) as exc:
            logger.error(
                "broker_enqueue_failed",
                job_id=str(job_id),
                queue=queue_name,
                error=str(exc),
            )
            raise BrokerUnavailableError(f"Failed to enqueue job to Redis broker: {exc}") from exc

    def revoke_task(self, celery_task_id: str) -> None:
        try:
            celery_app.control.revoke(celery_task_id, terminate=True, signal="SIGTERM")
        except (KombuOperationalError, redis.exceptions.RedisError, OSError) as exc:
            logger.warning("broker_revoke_failed", celery_task_id=celery_task_id, error=str(exc))

    def ping_broker(self) -> bool:
        client = redis.Redis.from_url(
            self._broker_url, socket_connect_timeout=1.5, socket_timeout=1.5
        )
        try:
            return bool(client.ping())
        except (redis.exceptions.RedisError, OSError):
            return False
        finally:
            client.close()

    def get_queue_depths(self) -> dict[str, int]:
        depths: dict[str, int] = {q: 0 for q in PRIORITY_QUEUES}
        client = redis.Redis.from_url(
            self._broker_url, socket_connect_timeout=1.5, socket_timeout=1.5
        )
        try:
            for queue_name in PRIORITY_QUEUES:
                depths[queue_name] = int(cast(int, client.llen(queue_name)))
        except (redis.exceptions.RedisError, OSError):
            return depths
        finally:
            client.close()
        return depths

    def get_workers_online(self) -> int:
        try:
            inspector = celery_app.control.inspect(timeout=1.0)
            reply = inspector.ping()
            return len(reply) if reply else 0
        except (KombuOperationalError, redis.exceptions.RedisError, OSError):
            return 0
