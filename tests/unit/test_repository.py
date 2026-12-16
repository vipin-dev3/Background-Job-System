"""Unit tests for AsyncJobRepository and SyncJobRepository."""

import uuid
from pathlib import Path

import pytest
from sqlalchemy import create_engine
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm import sessionmaker

from app.db.base import Base
from app.db.models import Job, JobAttempt
from app.db.repositories.job_repo import AsyncJobRepository, SyncJobRepository
from app.domain.exceptions import InvalidStateTransitionError
from app.domain.job_states import JobPriority, JobStatus


@pytest.mark.unit
async def test_async_and_sync_repositories_lifecycle(tmp_path: Path) -> None:
    db_file = tmp_path / "test_jobs.db"
    async_engine = create_async_engine(f"sqlite+aiosqlite:///{db_file}")
    async with async_engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    async_factory = async_sessionmaker(async_engine, expire_on_commit=False)
    job_id = uuid.uuid4()

    async with async_factory() as session:
        repo = AsyncJobRepository(session)
        job = Job(
            id=job_id,
            job_type="csv_report",
            status=JobStatus.PENDING,
            priority=JobPriority.HIGH,
            idempotency_key="idem-1",
            input_filename="data.csv",
            input_content_type="text/csv",
            input_size_bytes=120,
            input_path="job/input/data.csv",
        )
        await repo.create(job)
        await repo.transition(job, JobStatus.QUEUED, celery_task_id="celery-1")
        await session.commit()

        fetched = await repo.get_by_idempotency_key("idem-1")
        assert fetched is not None
        assert fetched.status == JobStatus.QUEUED

        items, total = await repo.list_jobs(status=JobStatus.QUEUED, job_type="csv_report")
        assert total == 1
        assert items[0].id == job_id

    sync_engine = create_engine(f"sqlite:///{db_file}")
    sync_factory = sessionmaker(sync_engine, expire_on_commit=False)
    with sync_factory() as sync_session:
        srepo = SyncJobRepository(sync_session)
        sjob = srepo.get_by_id(job_id)
        assert sjob is not None
        srepo.increment_attempts(sjob)
        srepo.transition(sjob, JobStatus.STARTED)
        srepo.transition(sjob, JobStatus.PROCESSING, progress=50)
        srepo.transition(
            sjob,
            JobStatus.SUCCESS,
            output_path="job/output/report.json",
            output_content_type="application/json",
            result_metadata={"rows": 10},
        )
        srepo.record_attempt(
            JobAttempt(
                job_id=job_id,
                attempt_number=1,
                worker_hostname="worker-1",
                celery_task_id="celery-1",
                status="SUCCESS",
                duration_ms=25,
            )
        )
        sync_session.commit()

    async with async_factory() as session:
        repo = AsyncJobRepository(session)
        final_job = await repo.get_by_id(job_id, include_attempts=True)
        assert final_job is not None
        assert final_job.status == JobStatus.SUCCESS
        assert final_job.progress == 100
        assert len(final_job.attempt_records) == 1
        with pytest.raises(InvalidStateTransitionError):
            await repo.transition(final_job, JobStatus.CANCELLED)

        summary = await repo.get_metrics_summary()
        assert summary["counts_by_status"]["SUCCESS"] == 1
        assert summary["average_duration_ms"] is not None

    sync_engine.dispose()
    await async_engine.dispose()
