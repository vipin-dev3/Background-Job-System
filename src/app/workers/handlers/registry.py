"""Registry mapping job_type strings to JobHandler implementations."""

from app.domain.exceptions import PermanentJobError
from app.workers.handlers.base import JobHandler
from app.workers.handlers.csv_report import CsvReportHandler
from app.workers.handlers.image_thumbnail import ImageThumbnailHandler


class HandlerRegistry:
    """Thread-safe registry for pluggable job handlers."""

    def __init__(self) -> None:
        self._handlers: dict[str, JobHandler] = {}

    def register(self, handler: JobHandler) -> None:
        self._handlers[handler.job_type] = handler

    def get(self, job_type: str) -> JobHandler:
        handler = self._handlers.get(job_type)
        if handler is None:
            raise PermanentJobError(
                f"No handler registered for job_type '{job_type}'",
                error_code="UNKNOWN_JOB_TYPE",
            )
        return handler

    def supported_types(self) -> frozenset[str]:
        return frozenset(self._handlers.keys())


def build_default_registry() -> HandlerRegistry:
    """Create the default handler registry with built-in processors."""
    registry = HandlerRegistry()
    registry.register(CsvReportHandler())
    registry.register(ImageThumbnailHandler())
    return registry


default_handler_registry = build_default_registry()
