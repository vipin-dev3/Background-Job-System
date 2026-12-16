"""Integration tests for Celery task execution in eager mode over SQLite + storage."""

import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from PIL import Image
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from app.core.config import get_settings
from app.db.base import Base
from app.db.models import Job
from app.db.repositories.job_repo import SyncJobRepository
from app.db.session import get_sync_engine, get_sync_session_factory
from app.domain.job_states import JobPriority, JobStatus
from app.services.storage import LocalStorageBackend
from app.workers.celery_app import celery_app
from app.workers.tasks.cleanup import cleanup_expired_jobs_task
from app.workers.tasks.process_job import process_job_task


@pytest.fixture
def worker_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, sessionmaker]:
    db_path = tmp_path / "worker.db"
    storage_dir = tmp_path / "storage"
    monkeypatch.setenv("SYNC_DATABASE_URL", f"sqlite:///{db_path}")
    monkeypatch.setenv("STORAGE_BASE_DIR", str(storage_dir))
    monkeypatch.setenv("CELERY_TASK_ALWAYS_EAGER", "true")
    monkeypatch.setenv("LOG_JSON", "false")

    get_settings.cache_clear()
    get_sync_engine.cache_clear()
    get_sync_session_factory.cache_clear()

    engine = create_engine(f"sqlite:///{db_path}")
    Base.metadata.create_all(engine)
    factory = sessionmaker(engine, expire_on_commit=False)

    celery_app.conf.task_always_eager = True
    yield storage_dir, factory

    celery_app.conf.task_always_eager = False
    engine.dispose()
    get_settings.cache_clear()
    get_sync_engine.cache_clear()
    get_sync_session_factory.cache_clear()


@pytest.mark.integration
def test_celery_eager_csv_and_thumbnail_execution(
    worker_env: tuple[Path, sessionmaker],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    storage_dir, factory = worker_env
    storage = LocalStorageBackend(storage_dir)
    monkeypatch.setattr(
        "app.workers.tasks.process_job._trigger_notifications",
        lambda *_args, **_kwargs: None,
    )

    # 1. CSV job end-to-end in eager Celery mode
    csv_job_id = uuid.uuid4()
    csv_in = storage_dir / str(csv_job_id) / "input" / "sales.csv"
    csv_in.parent.mkdir(parents=True, exist_ok=True)
    csv_in.write_text("item,total\nwidget,42\ngadget,58\n", encoding="utf-8")

    with factory() as session:
        session.add(
            Job(
                id=csv_job_id,
                job_type="csv_report",
                status=JobStatus.QUEUED,
                priority=JobPriority.HIGH,
                input_filename="sales.csv",
                input_size_bytes=csv_in.stat().st_size,
                input_path=f"{csv_job_id}/input/sales.csv",
            )
        )
        session.commit()

    res = process_job_task.apply(args=[str(csv_job_id)], kwargs={"correlation_id": "corr-1"}).get()
    assert res["status"] == "SUCCESS"

    with factory() as session:
        repo = SyncJobRepository(session)
        job = repo.get_by_id(csv_job_id)
        assert job is not None
        assert job.status == JobStatus.SUCCESS
        assert job.progress == 100
        assert job.attempts == 1
        assert job.output_path is not None
        assert storage.resolve_path(job.output_path).exists()

    # 2. Re-delivering an already-SUCCESS job is a no-op (idempotency guard)
    dup_res = process_job_task.apply(args=[str(csv_job_id)]).get()
    assert dup_res["skipped"] is True

    # 3. Thumbnail job
    img_job_id = uuid.uuid4()
    img_in = storage_dir / str(img_job_id) / "input" / "pic.png"
    img_in.parent.mkdir(parents=True, exist_ok=True)
    Image.new("RGB", (600, 300), color="teal").save(img_in, format="PNG")

    with factory() as session:
        session.add(
            Job(
                id=img_job_id,
                job_type="image_thumbnail",
                status=JobStatus.QUEUED,
                priority=JobPriority.DEFAULT,
                input_filename="pic.png",
                input_size_bytes=img_in.stat().st_size,
                input_path=f"{img_job_id}/input/pic.png",
                options={"max_width": 150, "max_height": 150},
            )
        )
        session.commit()

    img_res = process_job_task.apply(args=[str(img_job_id)]).get()
    assert img_res["status"] == "SUCCESS"

    # 4. Cleanup task removes expired jobs and files
    with factory() as session:
        old_job = session.get(Job, csv_job_id)
        assert old_job is not None
        old_job.completed_at = datetime.now(UTC) - timedelta(hours=200)
        session.commit()

    cleanup_res = cleanup_expired_jobs_task.apply().get()
    assert cleanup_res["deleted"] == 1
    assert not (storage_dir / str(csv_job_id)).exists()
