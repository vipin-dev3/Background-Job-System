"""FastAPI application factory."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.middleware import CorrelationIdMiddleware
from app.api.routers import health, jobs
from app.core.config import Settings, get_settings
from app.core.errors import register_exception_handlers
from app.core.logging import configure_logging, get_logger

logger = get_logger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Manage application startup and shutdown lifecycle."""
    settings: Settings = app.state.settings
    configure_logging(log_level=settings.log_level, log_json=settings.log_json)
    logger.info("api_starting", app_env=settings.app_env)
    yield
    logger.info("api_stopped")


def create_app(settings: Settings | None = None) -> FastAPI:
    """Create and configure the FastAPI application instance."""
    resolved_settings = settings or get_settings()
    application = FastAPI(
        title="Async Background Job System",
        version="0.1.0",
        description=(
            "Production-style asynchronous background job platform backed by "
            "FastAPI, Celery, Redis, and PostgreSQL."
        ),
        lifespan=lifespan,
    )
    application.state.settings = resolved_settings
    application.add_middleware(CorrelationIdMiddleware)
    register_exception_handlers(application)

    application.include_router(health.router)
    application.include_router(jobs.router)

    return application


app = create_app()
