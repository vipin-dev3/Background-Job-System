"""Shared error, health, and metrics API schemas."""

from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class ErrorDetail(BaseModel):
    """Structured error body returned on all error responses."""

    code: str
    message: str
    details: dict[str, Any] = Field(default_factory=dict)
    correlation_id: str | None = None


class ErrorResponse(BaseModel):
    """Envelope for API error responses."""

    error: ErrorDetail


class DependencyHealth(BaseModel):
    """Health status for an individual infrastructure dependency."""

    healthy: bool
    detail: str | None = None


class HealthResponse(BaseModel):
    """Response schema for GET /health."""

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "status": "ok",
                "dependencies": {
                    "postgres": {"healthy": True, "detail": "reachable"},
                    "redis": {"healthy": True, "detail": "reachable"},
                    "workers": {"healthy": True, "detail": "2 online"},
                },
            }
        }
    )

    status: str
    dependencies: dict[str, DependencyHealth]


class MetricsResponse(BaseModel):
    """Response schema for GET /metrics."""

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "queue_depth": {"high": 1, "default": 4, "low": 0},
                "workers_online": 2,
                "jobs_by_status": {"QUEUED": 5, "SUCCESS": 42, "FAILED": 2},
                "success_count": 42,
                "failure_count": 2,
                "dead_letter_count": 1,
                "average_duration_ms": 184.5,
            }
        }
    )

    queue_depth: dict[str, int]
    workers_online: int
    jobs_by_status: dict[str, int]
    success_count: int
    failure_count: int
    dead_letter_count: int
    average_duration_ms: float | None = None
