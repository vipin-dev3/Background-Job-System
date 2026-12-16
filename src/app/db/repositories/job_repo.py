"""Repositories for persistent Job and JobAttempt access (async API + sync worker)."""

import uuid
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import Select, func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session, selectinload

from app.db.models import Job, JobAttempt
from app.domain.job_states import JobStatus
from app.domain.state_machine import JobStateMachine


def _apply_transition(
    job: Job,
    to_status: JobStatus,
    *,
    progress: int | None = None,
    celery_task_id: str | None = None,
    output_path: str | None = None,
    output_content_type: str | None = None,
    result_metadata: dict[str, Any] | None = None,
    error_code: str | None = None,
    error_message: str | None = None,
    dead_letter_reason: str | None = None,
) -> Job:
    """Validate and apply a state transition and associated lifecycle fields to a Job."""
    JobStateMachine.validate_transition(job.status, to_status)
    now = datetime.now(UTC)
    job.status = to_status
    job.updated_at = now

    if progress is not None:
        job.progress = max(0, min(100, progress))
    if celery_task_id is not None:
        job.celery_task_id = celery_task_id
    if output_path is not None:
        job.output_path = output_path
    if output_content_type is not None:
        job.output_content_type = output_content_type
    if result_metadata is not None:
        job.result_metadata = result_metadata

    if to_status == JobStatus.QUEUED:
        job.queued_at = now
        job.error_code = None
        job.error_message = None
    elif to_status == JobStatus.STARTED:
        if job.started_at is None:
            job.started_at = now
    elif to_status == JobStatus.SUCCESS:
        job.progress = 100
        job.completed_at = now
        job.error_code = None
        job.error_message = None
        if job.started_at is not None:
            started = (
                job.started_at
                if job.started_at.tzinfo is not None
                else job.started_at.replace(tzinfo=UTC)
            )
            job.duration_ms = max(0, int((now - started).total_seconds() * 1000))
    elif to_status in {JobStatus.FAILED, JobStatus.CANCELLED, JobStatus.DEAD_LETTER}:
        job.completed_at = now
        if error_code is not None:
            job.error_code = error_code
        if error_message is not None:
            job.error_message = error_message
        if to_status == JobStatus.DEAD_LETTER:
            job.dead_letter_reason = dead_letter_reason or error_message
            job.dead_lettered_at = now
        if job.started_at is not None:
            started = (
                job.started_at
                if job.started_at.tzinfo is not None
                else job.started_at.replace(tzinfo=UTC)
            )
            job.duration_ms = max(0, int((now - started).total_seconds() * 1000))
    elif to_status == JobStatus.RETRYING:
        if error_code is not None:
            job.error_code = error_code
        if error_message is not None:
            job.error_message = error_message

    return job


def _build_list_query(
    *,
    status: JobStatus | None = None,
    job_type: str | None = None,
) -> Select[Job]:
    stmt = select(Job).order_by(Job.created_at.desc())
    if status is not None:
        stmt = stmt.where(Job.status == status)
    if job_type is not None:
        stmt = stmt.where(Job.job_type == job_type)
    return stmt


class AsyncJobRepository:
    """Async repository used by FastAPI endpoints and services."""

    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def create(self, job: Job) -> Job:
        self.session.add(job)
        await self.session.flush()
        return job

    async def get_by_id(self, job_id: uuid.UUID, *, include_attempts: bool = False) -> Job | None:
        stmt = select(Job).where(Job.id == job_id)
        if include_attempts:
            stmt = stmt.options(selectinload(Job.attempt_records))
        result = await self.session.execute(stmt)
        return result.scalar_one_or_none()

    async def get_by_idempotency_key(self, key: str) -> Job | None:
        stmt = select(Job).where(Job.idempotency_key == key)
        result = await self.session.execute(stmt)
        return result.scalar_one_or_none()

    async def list_jobs(
        self,
        *,
        status: JobStatus | None = None,
        job_type: str | None = None,
        limit: int = 20,
        offset: int = 0,
    ) -> tuple[list[Job], int]:
        base = _build_list_query(status=status, job_type=job_type)
        count_stmt = select(func.count()).select_from(base.order_by(None).subquery())
        total = int((await self.session.execute(count_stmt)).scalar_one())

        paged_stmt = base.limit(limit).offset(offset)
        items = list((await self.session.execute(paged_stmt)).scalars().all())
        return items, total

    async def transition(
        self,
        job: Job,
        to_status: JobStatus,
        **kwargs: Any,
    ) -> Job:
        updated = _apply_transition(job, to_status, **kwargs)
        await self.session.flush()
        return updated

    async def get_metrics_summary(self) -> dict[str, Any]:
        counts_stmt = select(Job.status, func.count(Job.id)).group_by(Job.status)
        rows = (await self.session.execute(counts_stmt)).all()
        counts_by_status = {status.value: int(count) for status, count in rows}

        avg_stmt = select(func.avg(Job.duration_ms)).where(Job.duration_ms.is_not(None))
        avg_duration = (await self.session.execute(avg_stmt)).scalar_one_or_none()
        return {
            "counts_by_status": counts_by_status,
            "average_duration_ms": (
                round(float(avg_duration), 2) if avg_duration is not None else None
            ),
        }


class SyncJobRepository:
    """Synchronous repository used by Celery workers and Beat tasks."""

    def __init__(self, session: Session) -> None:
        self.session = session

    def get_by_id(self, job_id: uuid.UUID) -> Job | None:
        stmt = select(Job).where(Job.id == job_id)
        return self.session.execute(stmt).scalar_one_or_none()

    def transition(self, job: Job, to_status: JobStatus, **kwargs: Any) -> Job:
        updated = _apply_transition(job, to_status, **kwargs)
        self.session.flush()
        return updated

    def increment_attempts(self, job: Job) -> int:
        job.attempts += 1
        self.session.flush()
        return job.attempts

    def record_attempt(self, attempt: JobAttempt) -> JobAttempt:
        self.session.add(attempt)
        self.session.flush()
        return attempt

    def list_pending_untracked(self, limit: int = 50) -> list[Job]:
        stmt = (
            select(Job)
            .where(Job.status == JobStatus.PENDING)
            .order_by(Job.created_at.asc())
            .limit(limit)
        )
        return list(self.session.execute(stmt).scalars().all())

    def list_expired_terminal_jobs(self, cutoff: datetime, limit: int = 200) -> list[Job]:
        stmt = (
            select(Job)
            .where(
                Job.status.in_(
                    [
                        JobStatus.SUCCESS,
                        JobStatus.FAILED,
                        JobStatus.CANCELLED,
                        JobStatus.DEAD_LETTER,
                    ]
                ),
                Job.completed_at.is_not(None),
                Job.completed_at < cutoff,
            )
            .limit(limit)
        )
        return list(self.session.execute(stmt).scalars().all())

    def delete_job(self, job: Job) -> None:
        self.session.delete(job)
        self.session.flush()
