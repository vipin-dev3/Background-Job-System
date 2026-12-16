"""Health and runtime metrics aggregation service."""

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.schemas.common import DependencyHealth, HealthResponse, MetricsResponse
from app.db.repositories.job_repo import AsyncJobRepository
from app.services.broker import TaskDispatcher


class MetricsService:
    """Provides /health dependency probes and /metrics operational telemetry."""

    def __init__(self, *, session: AsyncSession, dispatcher: TaskDispatcher) -> None:
        self.session = session
        self.repo = AsyncJobRepository(session)
        self.dispatcher = dispatcher

    async def get_health(self) -> tuple[HealthResponse, bool]:
        """Probe PostgreSQL, Redis broker, and Celery workers."""
        pg_ok = False
        pg_detail = "unreachable"
        try:
            await self.session.execute(text("SELECT 1"))
            pg_ok = True
            pg_detail = "reachable"
        except Exception as exc:
            pg_detail = str(exc)

        redis_ok = self.dispatcher.ping_broker()
        workers_online = self.dispatcher.get_workers_online() if redis_ok else 0

        overall = "ok" if (pg_ok and redis_ok) else "degraded"
        is_ready = pg_ok and redis_ok
        response = HealthResponse(
            status=overall,
            dependencies={
                "postgres": DependencyHealth(healthy=pg_ok, detail=pg_detail),
                "redis": DependencyHealth(
                    healthy=redis_ok, detail="reachable" if redis_ok else "unreachable"
                ),
                "workers": DependencyHealth(
                    healthy=workers_online > 0, detail=f"{workers_online} online"
                ),
            },
        )
        return response, is_ready

    async def get_metrics(self) -> MetricsResponse:
        """Aggregate queue depths, online workers, status counts, and average duration."""
        summary = await self.repo.get_metrics_summary()
        counts_by_status: dict[str, int] = summary["counts_by_status"]
        queue_depth = self.dispatcher.get_queue_depths()
        workers_online = self.dispatcher.get_workers_online()

        return MetricsResponse(
            queue_depth=queue_depth,
            workers_online=workers_online,
            jobs_by_status=counts_by_status,
            success_count=counts_by_status.get("SUCCESS", 0),
            failure_count=counts_by_status.get("FAILED", 0),
            dead_letter_count=counts_by_status.get("DEAD_LETTER", 0),
            average_duration_ms=summary["average_duration_ms"],
        )
