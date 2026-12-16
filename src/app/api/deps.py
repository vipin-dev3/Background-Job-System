"""FastAPI dependency providers."""

from functools import lru_cache

from fastapi import Depends, Request
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings, get_settings
from app.db.session import get_async_session
from app.services.broker import CeleryTaskDispatcher, TaskDispatcher
from app.services.job_service import JobService
from app.services.metrics_service import MetricsService
from app.services.storage import LocalStorageBackend, StorageBackend


@lru_cache
def _get_default_storage() -> LocalStorageBackend:
    settings = get_settings()
    return LocalStorageBackend(settings.storage_base_dir)


@lru_cache
def _get_default_dispatcher() -> CeleryTaskDispatcher:
    settings = get_settings()
    return CeleryTaskDispatcher(settings.celery_broker_url)


def get_storage_backend(request: Request) -> StorageBackend:
    """Resolve storage backend (overridable on app.state in tests)."""
    override: StorageBackend | None = getattr(request.app.state, "storage_backend", None)
    return override if override is not None else _get_default_storage()


def get_task_dispatcher(request: Request) -> TaskDispatcher:
    """Resolve task dispatcher (overridable on app.state in tests)."""
    override: TaskDispatcher | None = getattr(request.app.state, "task_dispatcher", None)
    return override if override is not None else _get_default_dispatcher()


def get_job_service(
    session: AsyncSession = Depends(get_async_session),
    storage: StorageBackend = Depends(get_storage_backend),
    dispatcher: TaskDispatcher = Depends(get_task_dispatcher),
    settings: Settings = Depends(get_settings),
) -> JobService:
    """Construct a request-scoped JobService."""
    return JobService(
        session=session,
        storage=storage,
        dispatcher=dispatcher,
        settings=settings,
    )


def get_metrics_service(
    session: AsyncSession = Depends(get_async_session),
    dispatcher: TaskDispatcher = Depends(get_task_dispatcher),
) -> MetricsService:
    """Construct a request-scoped MetricsService."""
    return MetricsService(session=session, dispatcher=dispatcher)
