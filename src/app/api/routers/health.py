"""Health and operational metrics HTTP endpoints."""

from fastapi import APIRouter, Depends, Response, status

from app.api.deps import get_metrics_service
from app.api.schemas.common import HealthResponse, MetricsResponse
from app.services.metrics_service import MetricsService

router = APIRouter(tags=["system"])


@router.get(
    "/health",
    response_model=HealthResponse,
    summary="Check PostgreSQL, Redis, and worker health",
)
async def health_check(
    response: Response,
    service: MetricsService = Depends(get_metrics_service),
) -> HealthResponse:
    """Probe system dependencies and return 200 when ready or 503 when degraded."""
    health, is_ready = await service.get_health()
    if not is_ready:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
    return health


@router.get(
    "/metrics",
    response_model=MetricsResponse,
    summary="Operational queue depths, worker count, and job statistics",
)
async def get_metrics(
    service: MetricsService = Depends(get_metrics_service),
) -> MetricsResponse:
    """Return queue depths, workers online, status counts, and average duration."""
    return await service.get_metrics()
